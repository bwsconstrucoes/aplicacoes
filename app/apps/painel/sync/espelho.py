# -*- coding: utf-8 -*-
"""
Espelho do OMIE no Postgres (schema `painel`).

Tabelas:
  - titulos          (1 linha por codigo_lancamento_omie; chave estavel)
  - rateio           (N linhas por titulo; distribuicao por departamento/obra)
  - movimentos       (data de pagamento real e valores realizados)
  - cat              (categoria -> descricao/grupo)
  - clientes         (cliente/fornecedor -> razao social/CNPJ)
  - contas_correntes (codigo -> nome da conta)
  - depto_projeto    (obra -> projeto; planilha "C. Diarios", via `projetos`)
  - sync_state       (por entidade: ultima alteracao vista, ultima sync, total)

Este e o mesmo codigo que rodava no PC contra um arquivo SQLite. O que mudou foi
so o destino: agora grava no Postgres, porque o disco do Render e apagado a cada
reinicio e o espelho (120 mil titulos) precisa sobreviver entre um dia e outro.
A regra de negocio nao foi tocada.

As datas continuam guardadas como texto dd/mm/aaaa, como o OMIE devolve; quem
converte e o modulo `fato`.
"""
import html
import os
import json
import time
import hashlib
import tempfile
import logging
import datetime as dt

from .omie_client import OmieClient, OmieAPIError, erro_definitivo

VERSAO = "2026-09-02.1"

# Nada de logging.basicConfig aqui: este modulo e importado dentro do Flask e
# reconfigurar o logging raiz mexeria no log dos outros 14 modulos do monorepo.
log = logging.getLogger("painel.espelho")

# --------------------------------------------------------------------------- 
# Progresso
# --------------------------------------------------------------------------- 
# Quem dispara a atualizacao (o modulo `tarefas`) pluga aqui uma funcao para
# receber o andamento e mostra-lo na tela. Por padrao nao faz nada, entao este
# modulo continua rodando sozinho, sem depender de quem o chama.
#
# E um gancho de modulo, e nao um parametro passado de funcao em funcao, porque
# o progresso nasce dentro de lacos aninhados em meia duzia de funcoes — enfiar
# um argumento em todas elas so para carregar o recado seria pior de ler.
_relator = None


_ultimo_andamento = ["", ""]   # (etapa, detalhe) — para a espera do OMIE dizer onde


def definir_progresso(funcao):
    """Recebe uma funcao `f(etapa, detalhe)` chamada ao longo da atualizacao.

    Liga tambem o aviso das ESPERAS pedidas pelo OMIE (06/10/2026): sem ele, a
    pagina ficava "parada" sem explicacao e a espera longa parecia morte."""
    global _relator
    _relator = funcao
    from .omie_client import definir_aviso_de_espera
    if funcao is None:
        definir_aviso_de_espera(None)
        return

    def _na_espera(texto):
        etapa, detalhe = _ultimo_andamento
        if not texto:      # só um sinal de vida: a chamada ao OMIE começou
            funcao(etapa or "esperando o OMIE", detalhe)
            return
        funcao(etapa or "esperando o OMIE",
               f"{detalhe} — {texto}" if detalhe else texto)
    definir_aviso_de_espera(_na_espera)


# ---------------------------------------------------------------------------
# Etapas concluidas — para a carga poder RETOMAR
# ---------------------------------------------------------------------------
# A carga inicial leva horas, e o servico reinicia a cada publicacao de codigo.
# Sem marcar o que ja terminou, cada interrupcao custava a carga inteira de
# novo — inclusive os 120 mil titulos, quando ela tinha morrido nos movimentos.
#
# A marca fica na propria `sync_state`, com o prefixo "carga:". E o mesmo lugar
# onde o incremental ja anota onde parou; nao vale tabela nova so para isso.
PREFIXO_ETAPA = "carga:"

ETAPAS_DA_CARGA = [
    ("contapagar", "contas a pagar"),
    ("contareceber", "contas a receber"),
    ("categorias", "plano de contas"),
    ("clientes", "clientes e fornecedores"),
    ("contas_correntes", "contas correntes"),
    ("movimentos", "pagamentos e recebimentos"),
    ("planilha", "de-para de obra e projeto"),
]


# MARCA FINA, DENTRO DA ETAPA.
#
# 20/09/2026: o dono comecou a carga inicial as 18:51 e uma publicacao de codigo
# reiniciou o servico. A marca de etapa so existia para etapa INTEIRA, e as
# contas a pagar — 118 mil titulos, a etapa mais longa das sete — nao tinham
# terminado. Resultado: horas jogadas fora e tudo do zero. Ele: *"melhor, visto
# que posso iniciar e dar outro problema"*.
#
# Agora a pagina em que cada etapa estava tambem fica gravada. Usa a mesma
# `sync_state` e o mesmo prefixo das etapas, entao "comecar do zero" continua
# sendo um lugar so (`limpar_etapas`) e nao ha tabela nova para isso.
PREFIXO_PAGINA = PREFIXO_ETAPA + "pagina:"


def etapas_concluidas(conn) -> set:
    """Quais etapas da carga inicial ja terminaram INTEIRAS.

    As marcas de pagina moram no mesmo prefixo e ficam de fora daqui: elas dizem
    onde uma etapa PAROU, que e o contrario de ter terminado."""
    try:
        cur = conn.execute(
            "SELECT entidade FROM sync_state WHERE entidade LIKE ?",
            (PREFIXO_ETAPA + "%",))
        nomes = {linha[0][len(PREFIXO_ETAPA):] for linha in cur.fetchall()}
        cur.close()
        return {n for n in nomes if ":" not in n}
    except Exception:
        conn.rollback()
        return set()


def _pagina_retomada(conn, entidade) -> int:
    """Ultima pagina CONCLUIDA daquela etapa. 0 = nunca comecou."""
    try:
        cur = conn.execute("SELECT total_registros FROM sync_state WHERE entidade=?",
                           (PREFIXO_PAGINA + entidade,))
        linha = cur.fetchone()
        cur.close()
        return int(linha[0] or 0) if linha else 0
    except Exception:
        conn.rollback()
        return 0


def _salvar_pagina(conn, entidade, pagina) -> None:
    conn.execute(
        "INSERT INTO sync_state (entidade, ultima_sync, total_registros) "
        "VALUES (?,?,?) ON CONFLICT(entidade) DO UPDATE SET "
        "ultima_sync=excluded.ultima_sync, total_registros=excluded.total_registros",
        (PREFIXO_PAGINA + entidade,
         dt.datetime.now().isoformat(timespec="seconds"), int(pagina)))
    conn.commit()


def _esquecer_pagina(conn, entidade) -> None:
    """A etapa terminou: a marca fina nao serve mais e nao pode sobrar. Se
    sobrasse, uma proxima carga comecaria no meio de uma etapa ja completa."""
    conn.execute("DELETE FROM sync_state WHERE entidade=?",
                 (PREFIXO_PAGINA + entidade,))
    conn.commit()


def _contar(conn, sql, params=()) -> int:
    cur = conn.execute(sql, params)
    linha = cur.fetchone()
    cur.close()
    return int(linha[0] or 0) if linha else 0


def _marcar_etapa(conn, nome: str) -> None:
    """Anota que a etapa terminou INTEIRA.

    Marcar antes do fim faria a retomada pular dado que nao chegou a entrar —
    e o painel mostraria numeros incompletos como se fossem completos."""
    conn.execute(
        "INSERT INTO sync_state (entidade, ultima_sync) VALUES (?,?) "
        "ON CONFLICT(entidade) DO UPDATE SET ultima_sync=excluded.ultima_sync",
        (PREFIXO_ETAPA + nome, dt.datetime.now().isoformat(timespec="seconds")))
    conn.commit()
    log.info("Etapa concluida: %s", nome)


def limpar_etapas(conn) -> None:
    """Esquece o que ja foi feito. E o que faz a proxima carga comecar do zero."""
    conn.execute("DELETE FROM sync_state WHERE entidade LIKE ?",
                 (PREFIXO_ETAPA + "%",))
    conn.commit()
    log.info("Etapas da carga esquecidas: a proxima comeca do zero.")


def _progresso(etapa, detalhe=""):
    _ultimo_andamento[0], _ultimo_andamento[1] = etapa, detalhe
    if _relator is None:
        return
    try:
        _relator(etapa, detalhe)
    except Exception:      # informar andamento nunca pode derrubar a carga
        log.exception("Painel: falha ao registrar o andamento (seguindo mesmo assim)")

# Colunas de retencao (so existem em contas a receber, mas tratamos generico).
RETENCOES = ["valor_ir", "valor_iss", "valor_inss", "valor_pis", "valor_cofins", "valor_csll"]

# Diferenca de rateio ate este valor = arredondamento (ignora). Acima = inconsistencia
# de origem (nValDep defasado). Em ambos os casos GRAVAMOS como esta; o adaptador
# (etapa 5) explode por nPerDep x valor_documento, garantindo fechamento com o bruto.
TOL_RATEIO = 0.10


# ----------------------------------------------------------------------------- 
# Schema
# ----------------------------------------------------------------------------- 
# O schema saiu daqui e virou a migracao numerada 001_espelho_omie.sql.
# Motivo: mudanca de estrutura tem de ser explicita e aplicada por quem
# decide, nao acontecer sozinha na primeira vez que alguem abre a tela.


# --------------------------------------------------------------------------- 
# Conexao
# --------------------------------------------------------------------------- 
def conectar():
    """Conexao com o schema `painel` do Postgres, com a mesma interface que este
    codigo usava no sqlite3. Quem cria as tabelas e a migracao numerada aplicada
    pela tela de Configuracoes — nunca este modulo, e nunca no start do servico."""
    from ..db import ConexaoCompat, obter_engine
    return ConexaoCompat(obter_engine().raw_connection())


def _f(v):
    """Para float seguro (a API ja manda numero; protege contra None/''/str)."""
    if v is None or v == "":
        return 0.0
    if isinstance(v, str):
        v = v.replace(".", "").replace(",", ".") if ("," in v and "." in v) else v.replace(",", ".")
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _s(v):
    """Texto do OMIE, limpo. O OMIE manda alguns nomes com o "&" escrito como
    "&amp;" (07/10/2026, o dono: "A F &amp; CIA MINERACAO LTDA") — volta a
    ser "&" na entrada."""
    if v is None:
        return ""
    texto = str(v).strip()
    return html.unescape(texto) if "&" in texto else texto


def _dalt_para_data(dalt):
    """Converte 'dd/mm/aaaa' -> datetime.date (para comparar incremental). None se invalido."""
    try:
        d, m, a = (dalt or "").split("/")
        return dt.date(int(a), int(m), int(d))
    except Exception:
        return None


def _categoria_principal(rec):
    """Categoria do titulo. Usa o campo unico 'codigo_categoria'; se vier vazio
    (acontece em titulos com rateio de categoria / multi-categoria), pega a
    categoria DOMINANTE (maior valor) do array 'categorias[]'."""
    cc = _s(rec.get("codigo_categoria"))
    if cc:
        return cc
    cats = rec.get("categorias") or []
    if not cats:
        return None
    # escolhe a de maior valor; cai no primeiro item se nao houver valor
    try:
        melhor = max(cats, key=lambda c: _f(c.get("valor")) or 0.0)
    except (ValueError, TypeError):
        melhor = cats[0]
    return _s(melhor.get("codigo_categoria")) or None


def _linhas_categorias(rec) -> list[tuple]:
    """As categorias do título quando são DUAS ou mais (migração 023):
    [(código do título, seq, categoria, percentual, valor)]. Com uma só, vazio —
    a categoria única já está em `titulos`."""
    cats = [c for c in (rec.get("categorias") or [])
            if isinstance(c, dict) and _s(c.get("codigo_categoria"))]
    if len(cats) < 2:
        return []
    cod = int(rec["codigo_lancamento_omie"])
    return [(cod, i, _s(c.get("codigo_categoria")), _f(c.get("percentual")),
             _f(c.get("valor"))) for i, c in enumerate(cats, 1)]


def _tem_titulo_categorias(conn) -> bool:
    """A migração 023 já foi aplicada? Sem ela, grava como antes."""
    try:
        return bool(conn.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = 'painel'"
            "   AND table_name = 'titulo_categorias'").fetchone())
    except Exception:  # noqa: BLE001 — conexão de teste, sem catálogo
        return False


def _observacao_titulo(rec):
    """Observacao do titulo. A Omie varia o nome do campo entre endpoints/versoes
    (e em alguns retornos ela vem aninhada em 'cabecTitulo'), entao tentamos os
    apelidos conhecidos antes de desistir."""
    v = _primeiro(rec, "observacao", "observacoes", "cObservacao", "cObsTitulo", "obs")
    if v in (None, ""):
        cab = rec.get("cabecTitulo") or {}
        if isinstance(cab, dict):
            v = _primeiro(cab, "observacao", "cObservacao", "cObsTitulo")
    return _s(v)


def _linha_titulo(rec, natureza):
    """Monta a tupla da tabela 'titulos' a partir de um cadastro do Omie."""
    info = rec.get("info") or {}
    return (
        int(rec["codigo_lancamento_omie"]),
        natureza,
        _f(rec.get("valor_documento")),
        _categoria_principal(rec),
        rec.get("codigo_cliente_fornecedor"),
        rec.get("id_conta_corrente"),
        _s(rec.get("numero_documento")),
        _s(rec.get("numero_documento_fiscal")),
        _s(rec.get("numero_pedido")),
        _s(rec.get("numero_parcela")),
        _s(rec.get("codigo_tipo_documento")),
        _s(rec.get("status_titulo")),
        _observacao_titulo(rec),
        _s(rec.get("data_emissao")),
        _s(rec.get("data_entrada")),
        _s(rec.get("data_registro")),
        _s(rec.get("data_previsao")),
        _s(rec.get("data_vencimento")),
        _f(rec.get("valor_ir")), _f(rec.get("valor_iss")), _f(rec.get("valor_inss")),
        _f(rec.get("valor_pis")), _f(rec.get("valor_cofins")), _f(rec.get("valor_csll")),
        _s(info.get("dInc")), _s(info.get("dAlt")), _s(info.get("hAlt")), _s(info.get("cImpAPI")),
        dt.datetime.now().isoformat(timespec="seconds"),
    )


_COLS_TITULO = (
    "codigo_lancamento_omie, natureza, valor_documento, codigo_categoria, "
    "codigo_cliente_fornecedor, id_conta_corrente, numero_documento, "
    "numero_documento_fiscal, numero_pedido, numero_parcela, codigo_tipo_documento, "
    "status_titulo, observacao, data_emissao, data_entrada, data_registro, data_previsao, "
    "data_vencimento, valor_ir, valor_iss, valor_inss, valor_pis, valor_cofins, "
    "valor_csll, dinc, dalt, halt, cimpapi, sync_em"
)
_PH_TITULO = ",".join(["?"] * len(_COLS_TITULO.split(", ")))


def _linhas_rateio(rec):
    """Explode distribuicao[] em linhas de rateio. Lista vazia se nao houver."""
    out = []
    for i, d in enumerate(rec.get("distribuicao") or []):
        out.append((
            int(rec["codigo_lancamento_omie"]), i,
            _s(d.get("cCodDep")), _s(d.get("cDesDep")),
            _f(d.get("nPerDep")), _f(d.get("nValDep")),
        ))
    return out


# ----------------------------------------------------------------------------- 
# Gravacao (upsert) — mesma logica para API e amostras
# ----------------------------------------------------------------------------- 
def gravar_titulos(conn, registros, natureza):
    """
    Insere/atualiza titulos + rateio para um lote de cadastros.
    Retorna (qtd_titulos, qtd_linhas_rateio, problemas[]).
    problemas: lista de (codigo, motivo) com inconsistencias de rateio.
    """
    titulos, rateios, problemas, categorias = [], [], [], []
    for rec in registros:
        if rec.get("codigo_lancamento_omie") in (None, ""):
            problemas.append((None, "registro sem codigo_lancamento_omie"))
            continue
        cod = int(rec["codigo_lancamento_omie"])
        titulos.append(_linha_titulo(rec, natureza))
        categorias.extend(_linhas_categorias(rec))
        linhas = _linhas_rateio(rec)
        rateios.extend(linhas)
        # validacao: soma do rateio deve fechar com o valor do documento
        if linhas:
            soma = sum(l[5] for l in linhas)
            vdoc = _f(rec.get("valor_documento"))
            if abs(soma - vdoc) > TOL_RATEIO:
                problemas.append((cod, f"rateio {soma:.2f} != documento {vdoc:.2f} (dif {soma - vdoc:+.2f})"))

    cur = conn.cursor()
    # A observacao NAO vem na listagem (so no ConsultarConta*), entao o excluded.
    # observacao e sempre vazio. Sobrescrever apagaria o backfill a cada sync —
    # por isso ela so e substituida quando vier valor de verdade. Mesma logica para
    # observacao_sync, que nem faz parte da listagem.
    _preservar = {"observacao"}
    _sets = []
    for c in _COLS_TITULO.split(", "):
        if c == "codigo_lancamento_omie":
            continue
        if c in _preservar:
            _sets.append(f"{c}=COALESCE(NULLIF(excluded.{c},''), titulos.{c})")
        else:
            _sets.append(f"{c}=excluded.{c}")
    cur.executemany(
        f"INSERT INTO titulos ({_COLS_TITULO}) VALUES ({_PH_TITULO}) "
        f"ON CONFLICT(codigo_lancamento_omie) DO UPDATE SET " + ", ".join(_sets),
        titulos,
    )
    # rateio: apaga o que existia desses titulos e regrava (idempotente)
    if rateios:
        cods = sorted({r[0] for r in rateios})
        cur.executemany("DELETE FROM rateio WHERE codigo_lancamento_omie=?",
                        [(c,) for c in cods])
        cur.executemany(
            "INSERT INTO rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep) "
            "VALUES (?,?,?,?,?,?)", rateios)
    # as categorias (09/10/2026): apaga as desses títulos e regrava — inclusive
    # de quem passou a ter uma categoria só
    if titulos and _tem_titulo_categorias(conn):
        cur.executemany("DELETE FROM titulo_categorias WHERE codigo_lancamento_omie=?",
                        [(t[0],) for t in titulos])
        if categorias:
            cur.executemany(
                "INSERT INTO titulo_categorias (codigo_lancamento_omie, seq,"
                " codigo_categoria, percentual, valor) VALUES (?,?,?,?,?)", categorias)
    conn.commit()
    return len(titulos), len(rateios), problemas


def _atualizar_sync_state(conn, entidade, registros, total_esperado):
    """Grava a maior data de alteracao vista, o horario e o total.

    A comparacao com o que ja estava gravado acontece AQUI, em Python, e nao no
    SQL. Duas razoes, as duas descobertas do jeito ruim:

    1. O SQL usava `MAX(a, b)` — que no SQLite e o maior de dois valores, mas no
       Postgres e uma funcao de agregacao de UM argumento. A carga inicial morria
       com "function max(text, text) does not exist" depois de ja ter baixado
       tudo. O equivalente no Postgres seria `GREATEST`.

    2. Mesmo com `GREATEST`, a comparacao seria ERRADA: a coluna e TEXTO no
       formato dd/mm/aaaa, e comparar texto poe "31/12/2024" acima de
       "01/01/2025". Errava para o lado seguro (baixar demais, nunca de menos),
       mas errava.

    Comparar como DATA, em Python, resolve os dois — e usa o mesmo interpretador
    de data que o resto do modulo ja usa.
    """
    maior = None
    for rec in registros:
        d = _dalt_para_data((rec.get("info") or {}).get("dAlt"))
        if d and (maior is None or d > maior):
            maior = d

    cur = conn.execute("SELECT ultima_dalt FROM sync_state WHERE entidade=?",
                       (entidade,))
    anterior = cur.fetchone()
    cur.close()
    guardada = _dalt_para_data(anterior[0]) if anterior else None
    if guardada and (maior is None or guardada > maior):
        maior = guardada

    maior_str = maior.strftime("%d/%m/%Y") if maior else None
    conn.execute(
        "INSERT INTO sync_state (entidade, ultima_dalt, ultima_sync, total_registros) "
        "VALUES (?,?,?,?) ON CONFLICT(entidade) DO UPDATE SET "
        "ultima_dalt=excluded.ultima_dalt, "
        "ultima_sync=excluded.ultima_sync, total_registros=excluded.total_registros",
        (entidade, maior_str, dt.datetime.now().isoformat(timespec="seconds"), total_esperado),
    )
    conn.commit()


# ----------------------------------------------------------------------------- 
# Movimentos
# ----------------------------------------------------------------------------- 
_COLS_MOV = (
    "ncodtitulo, cnatureza, cgrupo, cstatus, ccodcateg, ncodcc, ncodcliente, "
    "ddtpagamento, ddtvenc, ddtemissao, ddtregistro, cliquidado, nvalortitulo, "
    "nvalpago, nvalliquido, nvalaberto, njuros, nmulta, ndesconto, sync_em"
)
_PH_MOV = ",".join(["?"] * 20)


def _linha_movimento(mv):
    d = mv.get("detalhes") or {}
    r = mv.get("resumo") or {}
    cod = d.get("nCodTitulo") or d.get("nCodTitRepet")
    return (
        int(cod) if cod not in (None, "") else None,
        _s(d.get("cNatureza")), _s(d.get("cGrupo")), _s(d.get("cStatus")),
        _s(d.get("cCodCateg")), d.get("nCodCC"), d.get("nCodCliente"),
        _s(d.get("dDtPagamento")), _s(d.get("dDtVenc")), _s(d.get("dDtEmissao")),
        _s(d.get("dDtRegistro")), _s(r.get("cLiquidado")), _f(d.get("nValorTitulo")),
        _f(r.get("nValPago")), _f(r.get("nValLiquido")), _f(r.get("nValAberto")),
        _f(r.get("nJuros")), _f(r.get("nMulta")), _f(r.get("nDesconto")),
        dt.datetime.now().isoformat(timespec="seconds"),
    )


# As mesmas colunas, menos o ncodtitulo — que e justamente o que falta nelas.
_COLS_MST = _COLS_MOV.replace("ncodtitulo, ", "")
_PH_MST = ",".join(["?"] * 19)


def _mst_guarda_bruto(conn) -> bool:
    """A migração 021 já criou a coluna `bruto`? Sem ela, grava como antes."""
    try:
        return bool(conn.execute(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = 'painel'"
            "   AND table_name = 'movimentos_sem_titulo' AND column_name = 'bruto'"
        ).fetchone())
    except Exception:  # noqa: BLE001 — conexão de teste, sem catálogo
        return False


def gravar_movimentos(conn, registros, confirmar=True):
    """Insere um lote de movimentos. Retorna (qtd, quantos_sem_titulo).

    `confirmar=False` deixa a gravação na transação de quem chamou. É o que a
    JANELA (apaga e regrava) tem de usar: confirmar página a página fazia um
    corte no meio deixar a janela apagada e só metade regravada — 06/10/2026,
    na releitura desde 2015, cortada na página 247 de 2716.

    O MOVIMENTO SEM TITULO NAO E MAIS JOGADO FORA. Ele nao serve para o painel
    — que e montado a partir dos titulos —, mas e dinheiro que entrou ou saiu da
    conta de verdade. Descartar na hora significava nao poder nem responder
    quanto era. Agora vai para `movimentos_sem_titulo`, que nao entra em numero
    de tela nenhum e existe para poder ser olhada (migracao 012)."""
    import json
    linhas, sem_titulo = [], []
    for mv in registros:
        linha = _linha_movimento(mv)
        if linha[0] is None:
            # tudo menos o ncodtitulo, que e None — e o movimento inteiro, com a
            # apropriacao, para o fato ratear nas obras (07/10/2026)
            sem_titulo.append(linha[1:] + (json.dumps(mv, ensure_ascii=False,
                                                      default=str),))
            continue
        linhas.append(linha)
    if linhas:
        conn.executemany(
            f"INSERT INTO movimentos ({_COLS_MOV}) VALUES ({_PH_MOV})", linhas)
    if sem_titulo:
        if _mst_guarda_bruto(conn):
            conn.executemany(
                f"INSERT INTO movimentos_sem_titulo ({_COLS_MST}, bruto)"
                f" VALUES ({_PH_MST}, ?)", sem_titulo)
        else:
            conn.executemany(
                f"INSERT INTO movimentos_sem_titulo ({_COLS_MST}) VALUES ({_PH_MST})",
                [l[:-1] for l in sem_titulo])
    if confirmar:
        conn.commit()
    return len(linhas), len(sem_titulo)


def movimentos_por_titulo(conn):
    """
    Agrega movimentos por titulo (regra do adaptador):
      - data_pagamento = MAIOR dDtPagamento entre os movimentos liquidados (S)
      - total_pago     = soma de nValPago
      - total_aberto   = soma de nValAberto
      - total_desconto = soma de nDesconto (descontos reduzem o caixa realizado)
      - liquidado      = 'S' se houver ao menos um movimento liquidado
    Retorna dict: ncodtitulo -> (data_pagamento, total_pago, total_aberto, total_desconto, liquidado).
    """
    res = {}
    cur = conn.execute(
        # ::float8 desde a migracao 010: as colunas viraram NUMERIC (dinheiro
        # exato) e o banco devolveria Decimal, que nao soma com float logo
        # abaixo. Guardar exato, transportar em float de 8 bytes.
        "SELECT ncodtitulo, ddtpagamento, cliquidado, nvalpago::float8, "
        "nvalaberto::float8, ndesconto::float8, "
        "njuros::float8, nmulta::float8 FROM movimentos")
    agg = {}
    for cod, dpg, liq, vpg, vab, vdesc, vjur, vmul in cur:
        a = agg.setdefault(cod, {"dpg": None, "pago": 0.0, "aberto": 0.0, "desc": 0.0,
                                 "juros": 0.0, "multa": 0.0, "liq": "N"})
        a["aberto"] += (vab or 0.0)
        # SO conta pago/desconto/juros/multa de movimentos efetivamente LIQUIDADOS (cLiquidado=S).
        # Movimentos nao-liquidados (perna de conta corrente, previsao) tambem trazem
        # nValPago e dobrariam o caixa realizado se fossem somados.
        if liq == "S":
            a["liq"] = "S"
            a["pago"] += (vpg or 0.0)
            a["desc"] += (vdesc or 0.0)
            a["juros"] += (vjur or 0.0)
            a["multa"] += (vmul or 0.0)
            d = _dalt_para_data(dpg)  # mesmo parser dd/mm/aaaa
            if d and (a["dpg"] is None or d > a["dpg"]):
                a["dpg"] = d
    for cod, a in agg.items():
        data_str = a["dpg"].strftime("%d/%m/%Y") if a["dpg"] else None
        res[cod] = (data_str, round(a["pago"], 2), round(a["aberto"], 2),
                    round(a["desc"], 2), a["liq"], round(a["juros"], 2), round(a["multa"], 2))
    return res


def movimentos_detalhe(conn, apenas_liquidados=False):
    """
    Movimentos EM DETALHE (sem agregar), por titulo — base do 'Receita Analitico'.

    Devolve TODOS os movimentos por padrao, porque o Omie usa varias pernas para o
    mesmo titulo e quem escolhe e o adaptador:
      - perna de PREVISAO: sem data de pagamento, nValAberto = saldo, cLiquidado='N';
      - BAIXA CONSOLIDADA: cLiquidado='S', nValLiquido > 0, na conta do titulo,
        com o total recebido em UMA linha;
      - CREDITOS BANCARIOS: cLiquidado vazio, nValLiquido = 0, um por entrada real
        (e a abertura em parcelas que interessa).
    Somar tudo dobraria o caixa: a consolidada repete os creditos.

    Retorna dict: ncodtitulo -> [ {data, valor, liquido, juros, multa, desconto,
                                   conta, status, grupo, liquidado}, ... ]
    """
    res = {}
    sql = ("SELECT ncodtitulo, ddtpagamento, nvalpago::float8, nvalliquido::float8, "
           "njuros::float8, nmulta::float8, ndesconto::float8, ncodcc, cstatus, "
           "cliquidado, cgrupo, nvalaberto::float8 FROM movimentos")
    for (cod, dpg, vpg, vliq, vjur, vmul, vdesc, ncc, cst, liq, grp, vab) in conn.execute(sql):
        if apenas_liquidados and liq != "S":
            continue
        res.setdefault(cod, []).append({
            "data": dpg or "",
            "valor": float(vpg or 0.0),
            "liquido": float(vliq or 0.0),
            "aberto": float(vab or 0.0),
            "juros": float(vjur or 0.0),
            "multa": float(vmul or 0.0),
            "desconto": float(vdesc or 0.0),
            "conta": ncc,
            "status": (cst or "").strip(),
            "grupo": (grp or "").strip(),
            "liquidado": (liq or "").strip(),
        })
    for cod, lst in res.items():
        lst.sort(key=lambda m: (_dalt_para_data(m["data"]) or dt.date(1900, 1, 1)))
    return res


# ----------------------------------------------------------------------------- 
# Catalogos (categorias / clientes)
# ----------------------------------------------------------------------------- 
def gravar_categorias(conn, registros):
    """Grava categorias e resolve 'grupo' = descricao da categoria_superior."""
    linhas = []
    agora = dt.datetime.now().isoformat(timespec="seconds")
    for c in registros:
        codigo = _s(c.get("codigo") or c.get("codigo_categoria"))
        if not codigo:
            continue
        superior = _s(c.get("categoria_superior"))
        dados_dre = c.get("dadosDRE") or {}
        desc_dre = _s(dados_dre.get("descricaoDRE"))
        linhas.append((codigo, _s(c.get("descricao")), superior,
                       _s(c.get("natureza")), _s(c.get("conta_inativa")),
                       _s(c.get("codigo_dre")), _s(c.get("transferencia")),
                       desc_dre, _s(c.get("totalizadora")), agora))
    conn.executemany(
        "INSERT INTO cat (codigo, descricao, categoria_superior, natureza, conta_inativa, "
        "codigo_dre, transferencia, descricao_dre, totalizadora, sync_em) "
        "VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(codigo) DO UPDATE SET "
        "descricao=excluded.descricao, categoria_superior=excluded.categoria_superior, "
        "natureza=excluded.natureza, conta_inativa=excluded.conta_inativa, "
        "codigo_dre=excluded.codigo_dre, transferencia=excluded.transferencia, "
        "descricao_dre=excluded.descricao_dre, totalizadora=excluded.totalizadora, "
        "sync_em=excluded.sync_em",
        linhas)
    # resolve grupo a partir do mapa codigo->descricao ja gravado:
    # grupo = descricao da categoria_superior; se nao houver superior, usa a propria descricao.
    mapa = dict(conn.execute("SELECT codigo, descricao FROM cat").fetchall())
    updates = []
    for cod, desc, sup in conn.execute(
            "SELECT codigo, descricao, categoria_superior FROM cat").fetchall():
        grupo = mapa.get(sup) if sup else None
        updates.append((grupo or desc, cod))
    conn.executemany("UPDATE cat SET grupo=? WHERE codigo=?", updates)
    conn.commit()
    return len(linhas)


def _primeiro(rec, *chaves):
    """Primeiro valor nao-vazio entre varias chaves possiveis (a Omie varia o nome
    do campo entre endpoints; isso evita quebrar se o payload vier diferente)."""
    for k in chaves:
        v = rec.get(k)
        if v not in (None, ""):
            return v
    return None


def gravar_contas_correntes(conn, registros):
    """Grava o catalogo de contas correntes (nCodCC -> descricao)."""
    linhas = []
    agora = dt.datetime.now().isoformat(timespec="seconds")
    for c in registros:
        cod = _primeiro(c, "nCodCC", "codigo", "nCodCCInt")
        if cod in (None, ""):
            continue
        try:
            cod = int(cod)
        except (TypeError, ValueError):
            continue
        desc = _s(_primeiro(c, "descricao", "cDescricao", "nome", "cNome", "cCodCCInt"))
        linhas.append((
            cod, desc,
            _s(_primeiro(c, "tipo_conta", "cTipo")),
            _s(_primeiro(c, "codigo_banco", "cCodBanco", "nome_banco")),
            _s(_primeiro(c, "codigo_agencia", "cAgencia")),
            _s(_primeiro(c, "conta_corrente", "numero_conta", "cConta")),
            _s(_primeiro(c, "nao_ativo", "inativo", "cInativo")),
            agora,
        ))
    conn.executemany(
        "INSERT INTO contas_correntes (codigo, descricao, tipo_conta, codigo_banco, agencia, "
        "numero_conta, inativa, sync_em) VALUES (?,?,?,?,?,?,?,?) "
        "ON CONFLICT(codigo) DO UPDATE SET descricao=excluded.descricao, "
        "tipo_conta=excluded.tipo_conta, codigo_banco=excluded.codigo_banco, "
        "agencia=excluded.agencia, numero_conta=excluded.numero_conta, "
        "inativa=excluded.inativa, sync_em=excluded.sync_em",
        linhas)
    conn.commit()
    return len(linhas)


def sincronizar_contas_correntes(conn, cli):
    """Baixa e grava o catalogo de contas correntes. Cadastro pequeno: 1-2 paginas."""
    tot = 0
    for _pag, _tp, _tr, registros in cli.listar_contas_correntes():
        tot += gravar_contas_correntes(conn, registros)
    conn.execute(
        "INSERT INTO sync_state (entidade, ultima_sync, total_registros) "
        "VALUES ('contas_correntes',?,?) ON CONFLICT(entidade) DO UPDATE SET "
        "ultima_sync=excluded.ultima_sync, total_registros=excluded.total_registros",
        (dt.datetime.now().isoformat(timespec="seconds"), tot))
    conn.commit()
    log.info("OK contas correntes -> %d registros.", tot)
    return tot


def contas_correntes_map(conn):
    """{nCodCC: 'nome da conta'} para o adaptador resolver o codigo do titulo.
    Tolerante a banco antigo (tabela ainda inexistente) -> devolve {}."""
    try:
        cur = conn.execute("SELECT codigo, descricao FROM contas_correntes")
        linhas = cur.fetchall()
        cur.close()
    except Exception:   # tabela ainda nao migrada
        conn.rollback()
        return {}
    return {cod: (desc or "").strip() for cod, desc in linhas if (desc or "").strip()}


def gravar_clientes(conn, registros):
    linhas = []
    agora = dt.datetime.now().isoformat(timespec="seconds")
    for c in registros:
        cod = c.get("codigo_cliente_omie") or c.get("codigo")
        if cod in (None, ""):
            continue
        linhas.append((int(cod), _s(c.get("razao_social")), _s(c.get("nome_fantasia")),
                       _s(c.get("cnpj_cpf")), agora))
    conn.executemany(
        "INSERT INTO clientes (codigo, razao_social, nome_fantasia, cnpj_cpf, sync_em) "
        "VALUES (?,?,?,?,?) ON CONFLICT(codigo) DO UPDATE SET "
        "razao_social=excluded.razao_social, nome_fantasia=excluded.nome_fantasia, "
        "cnpj_cpf=excluded.cnpj_cpf, sync_em=excluded.sync_em",
        linhas)
    conn.commit()
    return len(linhas)


# ----------------------------------------------------------------------------- 
# Carga inicial real (API)
# ----------------------------------------------------------------------------- 
def _resumo(conn) -> None:
    """Conta o que ha no espelho e escreve no log.

    E o fecho de toda operacao longa: se um numero vier absurdo — zero titulos,
    zero clientes —, aparece aqui, no log, antes de chegar na tela como um
    painel silenciosamente vazio.

    Nao pode derrubar a carga: contar e informacao, nao o trabalho.
    """
    partes = []
    for tabela in ("titulos", "rateio", "movimentos", "cat", "clientes",
                   "contas_correntes", "depto_projeto"):
        try:
            cur = conn.execute(f"SELECT COUNT(*) FROM {tabela}")
            quantas = cur.fetchone()[0]
            cur.close()
            partes.append(f"{tabela}={quantas:,}".replace(",", "."))
        except Exception:
            conn.rollback()
            partes.append(f"{tabela}=?")
    log.info("Espelho: %s", "  ".join(partes))


def carga_inicial(env=".env", retomar=True):
    """Baixa a base inteira do OMIE.

    Com `retomar` (o padrao), pula as etapas que ja terminaram numa tentativa
    anterior: uma carga que morreu nos movimentos nao refaz os 120 mil titulos.
    Para comecar do zero, chame `limpar_etapas(conn)` antes — a tela oferece
    isso como um botao separado, para ser uma decisao e nao um acidente."""
    cli = OmieClient.de_ambiente(env)
    conn = conectar()
    # O que a carga terminou SEM conseguir garantir. Vai para a mensagem final
    # da tela: "concluida" com titulo faltando seria meia-verdade.
    queixas: list[str] = []
    try:
        feitas = etapas_concluidas(conn) if retomar else set()
        if feitas:
            log.info("Retomando: %d etapa(s) ja concluida(s) — %s",
                     len(feitas), ", ".join(sorted(feitas)))
        total_etapas = len(ETAPAS_DA_CARGA)

        def _posicao(nome):
            """'etapa 3 de 7' — para a tela dizer onde estamos no todo."""
            for i, (chave, _rotulo) in enumerate(ETAPAS_DA_CARGA, start=1):
                if chave == nome:
                    return "etapa %d de %d" % (i, total_etapas)
            return ""

        def _pular(nome, rotulo):
            log.info("Pulando %s: ja concluida numa tentativa anterior.", nome)
            _progresso("%s — %s" % (_posicao(nome), rotulo),
                       "já estava pronto de antes")

        for entidade, natureza, metodo in (
            ("contapagar", "P", cli.listar_contas_pagar),
            ("contareceber", "R", cli.listar_contas_receber),
        ):
            if entidade in feitas:
                _pular(entidade, "contas a pagar" if natureza == "P"
                       else "contas a receber")
                continue
            log.info("=== Carga inicial: %s ===", entidade)
            rotulo = "contas a pagar" if natureza == "P" else "contas a receber"

            def _baixar(inicial, _ent=entidade, _nat=natureza, _met=metodo,
                        _rot=rotulo):
                """Baixa a etapa a partir de uma pagina. Devolve (titulos, esperado)."""
                tot_tit = tot_rat = 0
                esperado = None
                t0 = time.time()
                _progresso(f"baixando {_rot} do OMIE",
                           f"{_posicao(_ent)} — " +
                           (f"retomando na página {inicial}" if inicial > 1
                            else "começando"))
                for pagina, total_paginas, total_registros, registros in _met(
                        pagina_inicial=inicial):
                    if esperado is None:
                        esperado = total_registros
                        log.info("%s: %s titulos em %s paginas (a partir da %d).",
                                 _ent, f"{total_registros:,}".replace(",", "."),
                                 total_paginas, inicial)
                    qt, qr, problemas = gravar_titulos(conn, registros, _nat)
                    tot_tit += qt
                    tot_rat += qr
                    # A marca d'agua do incremental vai por PAGINA. Antes, os
                    # 118 mil registros eram guardados numa lista so para isto
                    # no fim — memoria que a instancia de 2 GB nao tem de sobra
                    # (CONTEXTO 3.7). A funcao ja compara com o que esta gravado,
                    # entao chamar por pagina da o mesmo resultado.
                    _atualizar_sync_state(conn, _ent, registros,
                                          total_registros or tot_tit)
                    for cod, motivo in problemas:
                        log.warning("  [%s] rateio: %s", cod, motivo)
                    if pagina % 5 == 0 or pagina == total_paginas:
                        _salvar_pagina(conn, _ent, pagina)
                        _progresso(f"baixando {_rot} do OMIE",
                                   f"{_posicao(_ent)} — página {pagina} de "
                                   f"{total_paginas}, {tot_tit:,} títulos".replace(",", "."))
                    if pagina % 20 == 0 or pagina == total_paginas:
                        log.info("  pag %d/%d  | titulos=%s  rateio=%s  (%.0fs)",
                                 pagina, total_paginas,
                                 f"{tot_tit:,}".replace(",", "."),
                                 f"{tot_rat:,}".replace(",", "."), time.time() - t0)
                log.info("OK %s -> %s titulos, %s linhas de rateio.",
                         _ent, f"{tot_tit:,}".replace(",", "."),
                         f"{tot_rat:,}".replace(",", "."))
                return tot_tit, esperado

            # UM PASSO ATRAS de proposito. A pagina salva foi concluida, mas se o
            # OMIE tiver criado titulo entre uma tentativa e outra as paginas se
            # deslocam, e retomar exatamente na seguinte poderia PULAR alguns.
            # Regravar uma pagina nao custa nada: a gravacao de titulo e por
            # codigo (insere ou atualiza), nunca duplica.
            salva = _pagina_retomada(conn, entidade) if retomar else 0
            inicial = max(1, salva - 1) if salva else 1
            tot_tit, total_esperado = _baixar(inicial)

            # CONFERENCIA: o OMIE disse quantos sao; a base tem de ter isso.
            # Titulo novo criado durante as horas de carga faz sobrar, nunca
            # faltar — entao faltar quer dizer que a retomada pulou alguma coisa,
            # e ai a etapa e refeita do zero UMA vez.
            contados = _contar(conn,
                               "SELECT COUNT(*) FROM titulos WHERE natureza=?",
                               (natureza,))
            if total_esperado and contados < total_esperado and inicial > 1:
                log.warning("%s: a base tem %d e o OMIE diz %d — a retomada pulou "
                            "titulo. Refazendo a etapa do zero.",
                            entidade, contados, total_esperado)
                _progresso(f"refazendo {rotulo} do começo",
                           "a retomada deixou títulos para trás")
                tot_tit, total_esperado = _baixar(1)
                contados = _contar(conn,
                                   "SELECT COUNT(*) FROM titulos WHERE natureza=?",
                                   (natureza,))
            if total_esperado and contados < total_esperado:
                queixas.append(
                    f"{rotulo}: a base ficou com {contados:,} títulos e o OMIE "
                    f"diz que são {total_esperado:,}".replace(",", "."))
            _esquecer_pagina(conn, entidade)
            _marcar_etapa(conn, entidade)

        # ---- Catalogos ----
        if "categorias" in feitas:
            _pular("categorias", "plano de contas")
        else:
            log.info("=== Carga inicial: categorias ===")
            _progresso("baixando o plano de contas", _posicao("categorias"))
            tot = 0
            for pagina, total_paginas, total_registros, registros in cli.listar_categorias():
                tot += gravar_categorias(conn, registros)
                if pagina == total_paginas:
                    log.info("OK categorias -> %s registros.", f"{tot:,}".replace(",", "."))
            conn.execute(
                "INSERT INTO sync_state (entidade, ultima_sync, total_registros) VALUES ('categorias',?,?) "
                "ON CONFLICT(entidade) DO UPDATE SET ultima_sync=excluded.ultima_sync, "
                "total_registros=excluded.total_registros",
                (dt.datetime.now().isoformat(timespec="seconds"), tot))
            _marcar_etapa(conn, "categorias")

        if "clientes" in feitas:
            _pular("clientes", "clientes e fornecedores")
        else:
            log.info("=== Carga inicial: clientes/fornecedores ===")
            _progresso("baixando clientes e fornecedores", _posicao("clientes"))
            tot = 0
            for pagina, total_paginas, total_registros, registros in cli.listar_clientes():
                tot += gravar_clientes(conn, registros)
                if pagina % 20 == 0 or pagina == total_paginas:
                    _progresso("baixando clientes e fornecedores",
                               f"{_posicao('clientes')} — página {pagina} de {total_paginas}")
                    log.info("  clientes pag %d/%d -> %s", pagina, total_paginas,
                             f"{tot:,}".replace(",", "."))
            conn.execute(
                "INSERT INTO sync_state (entidade, ultima_sync, total_registros) VALUES ('clientes',?,?) "
                "ON CONFLICT(entidade) DO UPDATE SET ultima_sync=excluded.ultima_sync, "
                "total_registros=excluded.total_registros",
                (dt.datetime.now().isoformat(timespec="seconds"), tot))
            conn.commit()
            _marcar_etapa(conn, "clientes")

        if "contas_correntes" in feitas:
            _pular("contas_correntes", "contas correntes")
        else:
            log.info("=== Carga inicial: contas correntes ===")
            _progresso("baixando as contas correntes", _posicao("contas_correntes"))
            sincronizar_contas_correntes(conn, cli)
            _marcar_etapa(conn, "contas_correntes")

        # ---- Movimentos + Planilha (helpers reutilizaveis) ----
        if "movimentos" in feitas:
            _pular("movimentos", "pagamentos e recebimentos")
        else:
            queixa = carregar_movimentos_full(conn, cli, retomar=retomar)
            if queixa:
                queixas.append(queixa)
            _marcar_etapa(conn, "movimentos")

        if "planilha" in feitas:
            _pular("planilha", "de-para de obra e projeto")
        else:
            _progresso("lendo a planilha de projetos", _posicao("planilha"))
            sincronizar_planilha(conn)
            _marcar_etapa(conn, "planilha")

        # As marcas existem para sobreviver a uma interrupcao. Terminou inteira,
        # nao servem mais — e se ficassem, uma proxima "primeira carga" pularia
        # as sete etapas e nao faria nada, sem dizer por que.
        limpar_etapas(conn)
        _resumo(conn)
        return queixas
    finally:
        conn.close()


def recarregar_titulos(env=".env"):
    """Re-baixa SO contas a pagar + receber + categorias, atualizando os titulos
    no lugar (UPSERT). NAO mexe em movimentos/clientes/planilha. Use para corrigir
    titulos sem categoria (categoria que estava so no array categorias[])."""
    cli = OmieClient.de_ambiente(env)
    conn = conectar()
    try:
        antes = conn.execute(
            "SELECT COUNT(*) FROM titulos WHERE codigo_categoria IS NULL OR codigo_categoria=''").fetchone()[0]
        log.info("Titulos sem categoria ANTES: %s", f"{antes:,}".replace(",", "."))
        for entidade, natureza, metodo in (
            ("contapagar", "P", cli.listar_contas_pagar),
            ("contareceber", "R", cli.listar_contas_receber),
        ):
            log.info("=== Recarregar titulos: %s ===", entidade)
            tot_tit = 0
            t0 = time.time()
            total_esperado = None
            todos_para_state = []
            for pagina, total_paginas, total_registros, registros in metodo():
                if total_esperado is None:
                    total_esperado = total_registros
                    log.info("%s: %s titulos em %s paginas.", entidade,
                             f"{total_registros:,}".replace(",", "."), total_paginas)
                qt, _qr, _pr = gravar_titulos(conn, registros, natureza)
                tot_tit += qt
                todos_para_state.extend(registros)
                if pagina % 20 == 0 or pagina == total_paginas:
                    _progresso("baixando o que mudou no OMIE",
                               f"página {pagina} de {total_paginas}")
                    log.info("  pag %d/%d  | titulos=%s  (%.0fs)", pagina, total_paginas,
                             f"{tot_tit:,}".replace(",", "."), time.time() - t0)
            _atualizar_sync_state(conn, entidade, todos_para_state, total_esperado or tot_tit)

        log.info("=== Recarregar: categorias ===")
        tot = 0
        for pagina, total_paginas, total_registros, registros in cli.listar_categorias():
            tot += gravar_categorias(conn, registros)
        conn.execute(
            "INSERT INTO sync_state (entidade, ultima_sync, total_registros) VALUES ('categorias',?,?) "
            "ON CONFLICT(entidade) DO UPDATE SET ultima_sync=excluded.ultima_sync, "
            "total_registros=excluded.total_registros",
            (dt.datetime.now().isoformat(timespec="seconds"), tot))
        conn.commit()

        log.info("=== Recarregar: contas correntes ===")
        sincronizar_contas_correntes(conn, cli)

        depois = conn.execute(
            "SELECT COUNT(*) FROM titulos WHERE codigo_categoria IS NULL OR codigo_categoria=''").fetchone()[0]
        log.info("Titulos sem categoria DEPOIS: %s (antes era %s)",
                 f"{depois:,}".replace(",", "."), f"{antes:,}".replace(",", "."))
        _resumo(conn)
    finally:
        conn.close()


CHAVE_RELEITURA_TITULOS = "releitura_titulos_pagina"


def reler_titulos(env=".env", cli=None) -> dict:
    """Relê do OMIE TODOS os títulos, a pagar e a receber (09/10/2026).

    Para quê: a categoria dividida (migração 023) e qualquer outro dado do
    título só chegam quando o título é lido de novo — e a atualização do dia lê
    só o que MUDOU. Título antigo, parado, nunca seria relido.

    Grava página a página (cada título por inteiro, por cima do que havia: não
    há como deixar nada pela metade) e anota a página em `config`. Um corte no
    meio retoma de uma página antes da anotada, e não da primeira. NÃO mexe na
    marca da atualização do dia: ela continua de onde estava.

    Não guarda a lista inteira na memória — eram 120 mil títulos."""
    import json
    cli = cli or OmieClient.de_ambiente(env)
    conn = conectar()
    lidos = {}
    try:
        linha = conn.execute("SELECT valor FROM config WHERE chave = ?",
                             (CHAVE_RELEITURA_TITULOS,)).fetchone()
        try:
            onde = json.loads(linha[0]) if linha else {}
        except (TypeError, ValueError):
            onde = {}
        for entidade, natureza, metodo in (
                ("contapagar", "P", cli.listar_contas_pagar),
                ("contareceber", "R", cli.listar_contas_receber)):
            rotulo = "a pagar" if natureza == "P" else "a receber"
            feita = onde.get(entidade)
            if feita == "fim":
                continue
            inicio = max(1, int(feita or 0))       # uma página antes da anotada
            tot = 0
            for pagina, total_paginas, _tr, registros in metodo(pagina_inicial=inicio):
                _progresso("relendo todos os títulos no OMIE",
                           f"títulos {rotulo}: página {pagina} de {total_paginas}")
                qt, _qr, _pr = gravar_titulos(conn, registros, natureza)
                tot += qt
                onde[entidade] = pagina
                conn.execute("INSERT INTO config (chave, valor) VALUES (?, ?) "
                             "ON CONFLICT (chave) DO UPDATE SET valor = excluded.valor",
                             (CHAVE_RELEITURA_TITULOS, json.dumps(onde)))
                conn.commit()
            onde[entidade] = "fim"
            lidos[entidade] = tot
            log.info("Releitura de títulos %s: %s títulos.", rotulo, tot)
        conn.execute("DELETE FROM config WHERE chave = ?", (CHAVE_RELEITURA_TITULOS,))
        conn.commit()
        return lidos
    finally:
        conn.close()


def _total_de_movimentos(conn) -> int:
    """Quantos movimentos a base tem, contando os que nao tem titulo."""
    return (_contar(conn, "SELECT COUNT(*) FROM movimentos")
            + _contar(conn, "SELECT COUNT(*) FROM movimentos_sem_titulo"))


def carregar_movimentos_full(conn, cli, retomar=True):
    """Carga COMPLETA de movimentos. Devolve queixa (texto) ou None.

    RETOMAVEL POR PAGINA, com um cuidado que os titulos nao precisam: movimento
    NAO TEM CHAVE. Gravar duas vezes o mesmo movimento duplicaria dinheiro, em
    vez de atualizar. Por isso aqui a retomada e exata — a pagina seguinte a
    ultima concluida, sem o passo atras que os titulos usam — e a tabela so e
    zerada quando se comeca do inicio.

    Como retomada exata nao protege contra as paginas do OMIE se deslocarem, a
    conferencia no fim vale nos dois sentidos: faltando OU sobrando, a etapa e
    refeita do zero uma vez."""

    def _baixar(inicial):
        if inicial <= 1:
            conn.execute("DELETE FROM movimentos")
            conn.execute("DELETE FROM movimentos_sem_titulo")
            conn.commit()
            _esquecer_pagina(conn, "movimentos")
        tot_mov = sem_titulo = 0
        esperado = None
        t0 = time.time()
        # ListarMovimentos NAO aceita cTipoData; para baixar tudo basta paginar sem filtro.
        for pagina, total_paginas, total_registros, registros in cli.listar_movimentos(
                pagina_inicial=inicial):
            if esperado is None:
                esperado = total_registros
                log.info("movimentos: %s registros em %s paginas (a partir da %d).",
                         f"{total_registros:,}".replace(",", "."), total_paginas,
                         inicial)
            qm, qi = gravar_movimentos(conn, registros)
            tot_mov += qm
            sem_titulo += qi
            if pagina % 20 == 0 or pagina == total_paginas:
                _salvar_pagina(conn, "movimentos", pagina)
                _progresso("baixando os pagamentos e recebimentos",
                           f"página {pagina} de {total_paginas} — "
                           f"{tot_mov:,} movimentos".replace(",", "."))
                log.info("  mov pag %d/%d -> %s (%.0fs)", pagina, total_paginas,
                         f"{tot_mov:,}".replace(",", "."), time.time() - t0)
        log.info("OK movimentos -> %s gravados (%s sem titulo, guardados a parte).",
                 f"{tot_mov:,}".replace(",", "."),
                 f"{sem_titulo:,}".replace(",", "."))
        return tot_mov, esperado

    log.info("=== Movimentos (carga completa) ===")
    salva = _pagina_retomada(conn, "movimentos") if retomar else 0
    inicial = salva + 1 if salva else 1
    tot_mov, esperado = _baixar(inicial)

    queixa = None
    contados = _total_de_movimentos(conn)
    # Sobra tambem e alarme aqui, ao contrario dos titulos: sem chave, sobrar
    # quer dizer movimento contado duas vezes — dinheiro dobrado.
    fora = esperado and (contados < esperado or contados > esperado + 50)
    if fora and inicial > 1:
        log.warning("movimentos: a base tem %d e o OMIE diz %d. Refazendo do zero.",
                    contados, esperado)
        _progresso("refazendo os pagamentos e recebimentos do começo",
                   "a retomada não fechou a conta")
        tot_mov, esperado = _baixar(1)
        contados = _total_de_movimentos(conn)
        fora = esperado and (contados < esperado or contados > esperado + 50)
    if fora:
        queixa = (f"pagamentos e recebimentos: a base ficou com {contados:,} e o "
                  f"OMIE diz que são {esperado:,}".replace(",", "."))

    conn.execute(
        "INSERT INTO sync_state (entidade, ultima_sync, total_registros) VALUES ('movimentos',?,?) "
        "ON CONFLICT(entidade) DO UPDATE SET ultima_sync=excluded.ultima_sync, "
        "total_registros=excluded.total_registros",
        (dt.datetime.now().isoformat(timespec="seconds"), tot_mov))
    conn.commit()
    _esquecer_pagina(conn, "movimentos")
    return queixa


def sincronizar_planilha(conn):
    """De-para departamento->projeto via planilha C. Diarios (nao quebra se faltar credencial)."""
    try:
        from . import projetos
        n = projetos.sincronizar(conn)
        log.info("OK depto_projeto -> %s departamentos mapeados.", n)
        return n
    except Exception as e:
        # rollback obrigatorio: no Postgres a transacao fica abortada apos o erro
        # e todo comando seguinte falharia junto.
        conn.rollback()
        log.warning("De-para obra->projeto nao sincronizado (%s). Confira as variaveis "
                    "GOOGLE_CREDENTIALS_BASE64 e PAINEL_SHEET_PROJETOS.", e)
        return 0


def atualizar_projetos(env=".env") -> int:
    """Le a planilha "C. Diarios" de novo e refaz o de-para obra -> projeto.

    Ate 23/09/2026 a planilha so era lida na PRIMEIRA carga: obra nova no
    OMIE chegava sem projeto ("(sem projeto)") ate alguem rodar a carga
    inicial de novo. O dono perguntou "em qual momento os projetos sao
    puxados?" — agora e a cada atualizacao do dia, antes de refazer os
    numeros. E uma faixa de duas colunas; falhar nao derruba a atualizacao."""
    conn = conectar()
    try:
        return sincronizar_planilha(conn)
    finally:
        conn.close()


def completar(env=".env"):
    """Baixa SO o que costuma faltar apos a carga (movimentos + planilha), sem refazer
    titulos/catalogos. Use quando a carga inicial morreu no meio dos movimentos."""
    cli = OmieClient.de_ambiente(env)
    conn = conectar()
    try:
        carregar_movimentos_full(conn, cli)
        sincronizar_planilha(conn)
        _resumo(conn)
    finally:
        conn.close()


def carregar_contas_correntes(env=".env"):
    """Baixa SO o catalogo de contas correntes (nCodCC -> nome). Rapido, 1-2 chamadas.
    Use para popular o nome da conta sem refazer titulos/movimentos."""
    cli = OmieClient.de_ambiente(env)
    conn = conectar()
    try:
        sincronizar_contas_correntes(conn, cli)
        for cod, desc in conn.execute(
                "SELECT codigo, descricao FROM contas_correntes ORDER BY descricao"):
            print(f"  {cod:>10} -> {desc}")
    finally:
        conn.close()


# ----------------------------------------------------------------------------- 
# Incremental (etapa 4) — baixa so o que mudou desde a ultima sync
# ----------------------------------------------------------------------------- 
def _varrer_json(obj, prefixo=""):
    """(caminho, valor) para todas as folhas de um payload JSON."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield from _varrer_json(v, f"{prefixo}.{k}" if prefixo else k)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            yield from _varrer_json(v, f"{prefixo}[{i}]")
    else:
        yield prefixo, obj


def _extrair_observacao(payload):
    """
    Acha a observacao dentro do retorno do Consultar*, sem depender do nome exato
    do campo: procura qualquer chave com 'obs' no nome e valor de texto.
    Retorna (texto, caminho) ou (None, None).
    """
    for caminho, valor in _varrer_json(payload):
        folha = caminho.split(".")[-1].split("[")[0].lower()
        if "obs" in folha and isinstance(valor, str) and valor.strip():
            return valor.strip(), caminho
    return None, None


def backfill_observacoes(env=".env", natureza="R",
                         desde=None, limite=None, sonda=5, reconsultar=False,
                         pausa=None, forcar=False, progresso=None):
    """
    Preenche titulos.observacao consultando UM titulo por vez (ConsultarContaPagar/
    Receber), porque a listagem nao devolve esse campo.

    Custo: 1 chamada por titulo. Contas a receber (~2 mil) leva minutos; contas a
    pagar (~116 mil) leva HORAS — por isso o --desde e o --limite.

    Retomavel de verdade: cada titulo consultado marca observacao_sync, entao uma
    nova execucao pula tudo que ja foi tentado, inclusive quem voltou sem observacao
    (o que no contas a pagar costuma ser a maioria). Use --reconsultar para forcar.

    `progresso(feitos, total, com_observacao)` e chamado a cada 100 titulos. Sem
    ele isto e uma caixa preta de horas: quem esta olhando a tela nao tem como
    saber se anda ou se travou.
    """
    cli = OmieClient.de_ambiente(env)
    espera = cli.pausa if pausa is None else float(pausa)
    conn = conectar()
    try:
        sql = ("SELECT codigo_lancamento_omie FROM titulos "
               "WHERE natureza=? AND TRIM(COALESCE(observacao,''))='' "
               "AND UPPER(COALESCE(status_titulo,''))<>'CANCELADO'")
        params = [natureza]
        if not reconsultar:
            sql += " AND observacao_sync IS NULL"
        if desde:
            sql += " AND CAST(substr(data_vencimento,7,4) AS INTEGER) >= ?"
            params.append(int(desde))
        sql += " ORDER BY substr(data_vencimento,7,4) DESC, substr(data_vencimento,4,2) DESC"
        if limite:
            sql += f" LIMIT {int(limite)}"
        pendentes = [r[0] for r in conn.execute(sql, params)]
        if not pendentes:
            log.info("Nada a fazer: nenhum titulo pendente nesse filtro. "
                     "(Use --reconsultar para tentar de novo os ja consultados.)")
            return 0

        seg = len(pendentes) * (espera + 0.45)   # 0.45s = latencia tipica por chamada
        log.info("Titulos a consultar: %s (natureza=%s%s). Tempo estimado: %s.",
                 f"{len(pendentes):,}".replace(",", "."), natureza,
                 f", desde {desde}" if desde else "",
                 f"{seg/3600:.1f} h" if seg > 3600 else f"{seg/60:.0f} min")

        # --- SONDA: confere em poucos titulos se a observacao existe mesmo ---
        # Amostra ESPALHADA pela lista: pegar so os primeiros enviesa (sao os de
        # vencimento mais distante, tipicamente provisoes sem anotacao nenhuma).
        n_sonda = min(int(sonda), len(pendentes))
        passo = max(1, len(pendentes) // n_sonda)
        amostra = pendentes[::passo][:n_sonda]

        campos_obs = {}      # caminho -> [preenchidos, vistos, exemplo]
        total_campos = 0
        for cod in amostra:
            try:
                payload = cli.consultar_titulo(cod, natureza)
            except Exception as e:
                log.warning("Sonda: falha ao consultar %s: %s", cod, e)
                continue
            time.sleep(espera)
            folhas = list(_varrer_json(payload))
            total_campos = max(total_campos, len(folhas))
            for caminho, valor in folhas:
                nome = caminho.split(".")[-1].split("[")[0].lower()
                if "obs" in nome or "hist" in nome:
                    reg = campos_obs.setdefault(caminho, [0, 0, ""])
                    reg[1] += 1
                    if isinstance(valor, str) and valor.strip():
                        reg[0] += 1
                        if not reg[2]:
                            reg[2] = valor.strip()[:60]

        log.info("Sonda: %d titulos consultados, %d campos por titulo.",
                 len(amostra), total_campos)
        if not campos_obs:
            log.warning(
                "NENHUM campo de observacao existe no retorno do Consultar (natureza=%s). "
                "Rode  python sync_omie.py --dump-titulo CODIGO --natureza %s  usando um "
                "titulo que voce SABE que tem observacao preenchida no Omie, para confirmar.",
                natureza, natureza)
            return 0

        for caminho, (cheios, vistos, exemplo) in sorted(campos_obs.items()):
            log.info("  campo %s: preenchido em %d de %d  %s",
                     caminho, cheios, vistos, f"-> {exemplo!r}" if exemplo else "")
        achou_campo = sum(c[0] for c in campos_obs.values())
        if not achou_campo:
            log.warning(
                "O campo de observacao EXISTE no retorno, mas veio vazio nos %d titulos "
                "sorteados — provavelmente eles nao tem observacao preenchida no Omie. "
                "Isso NAO significa que o backfill nao funciona. Opcoes: (1) rode com "
                "--limite 200 para testar uma faixa maior; (2) rode --dump-titulo CODIGO "
                "com um titulo que voce sabe que tem observacao; (3) use --forcar para "
                "tocar o backfill mesmo assim.", len(amostra))
            if not forcar:
                return 0
        else:
            log.info("Sonda OK: observacao encontrada em %d dos %d titulos sorteados.",
                     achou_campo, len(amostra))

        # --- BACKFILL ---
        gravados, vazios, erros, inexistentes = 0, 0, 0, 0
        seguidas = 0
        t0 = time.time()
        for i, cod in enumerate(pendentes, start=1):
            agora = dt.datetime.now().isoformat(timespec="seconds")
            try:
                payload = cli.consultar_titulo(cod, natureza)
                seguidas = 0
            except Exception as e:
                # "Lancamento nao cadastrado": o titulo sumiu do Omie depois do sync.
                # Marca como consultado para nao voltar a cada nova execucao.
                if erro_definitivo(e):
                    inexistentes += 1
                    conn.execute("UPDATE titulos SET observacao_sync=? "
                                 "WHERE codigo_lancamento_omie=?", (agora, cod))
                else:
                    erros += 1
                    seguidas += 1
                    log.warning("Falha em %s: %s", cod, e)
                    if seguidas >= 50:
                        conn.commit()
                        log.error("50 falhas seguidas — abortando. Ja gravados: %d. "
                                  "Rode de novo depois; o progresso esta salvo.", gravados)
                        break
                continue
            finally:
                time.sleep(espera)   # respeita o rate limit do Omie
            texto, _c = _extrair_observacao(payload)
            if texto:
                conn.execute("UPDATE titulos SET observacao=?, observacao_sync=? "
                             "WHERE codigo_lancamento_omie=?", (texto, agora, cod))
                gravados += 1
            else:
                conn.execute("UPDATE titulos SET observacao_sync=? "
                             "WHERE codigo_lancamento_omie=?", (agora, cod))
                vazios += 1
            if i % 100 == 0:
                conn.commit()
                if progresso:
                    try:
                        progresso(i, len(pendentes), gravados)
                    except Exception:  # noqa: BLE001 — avisar nunca derruba o trabalho
                        pass
                falta = (time.time() - t0) / i * (len(pendentes) - i)
                log.info("  %s/%s — com obs: %s | sem: %s | inexistentes: %s | erros: %d "
                         "| restam ~%s",
                         f"{i:,}".replace(",", "."),
                         f"{len(pendentes):,}".replace(",", "."),
                         f"{gravados:,}".replace(",", "."),
                         f"{vazios:,}".replace(",", "."),
                         f"{inexistentes:,}".replace(",", "."), erros,
                         f"{falta/3600:.1f} h" if falta > 3600 else f"{falta/60:.0f} min")
        conn.commit()
        log.info("OK backfill: %s com observacao, %s sem, %s inexistentes no Omie, %d erros.",
                 f"{gravados:,}".replace(",", "."),
                 f"{vazios:,}".replace(",", "."),
                 f"{inexistentes:,}".replace(",", "."), erros)
        if inexistentes:
            log.info("Os %s titulos 'nao cadastrados' ficaram marcados e nao voltam nas "
                     "proximas execucoes. Eles existem no espelho mas nao no Omie — "
                     "provavelmente excluidos depois do ultimo sync.",
                     f"{inexistentes:,}".replace(",", "."))
        return gravados
    finally:
        conn.close()


def dump_titulo(env=".env", codigo=None, natureza="P",
                salvar="titulo_dump.json"):
    """
    Despeja o retorno COMPLETO do ConsultarContaPagar/Receber para UM titulo.
    Sem corte, sem filtro. E o jeito definitivo de descobrir onde (e se) a Omie
    guarda a observacao: pegue no Omie um titulo que voce SABE que tem observacao
    preenchida, anote o codigo e rode isto.
    """
    cli = OmieClient.de_ambiente(env)
    payload = cli.consultar_titulo(codigo, natureza)
    folhas = list(_varrer_json(payload))
    print(f"\nTitulo {codigo} (natureza={natureza}) — {len(folhas)} campos:\n")
    for caminho, valor in sorted(folhas):
        v = "" if valor is None else str(valor)
        marca = "  <<<" if ("obs" in caminho.split(".")[-1].lower() and v.strip()) else ""
        print(f"  {caminho:46s} = {v[:70]}{marca}")
    cands = [(c, v) for c, v in folhas
             if "obs" in c.split(".")[-1].split("[")[0].lower()]
    print("\nCampos com 'obs' no nome:")
    if cands:
        for c, v in cands:
            estado = "PREENCHIDO" if (isinstance(v, str) and v.strip()) else "vazio"
            print(f"  {c:46s} [{estado}] {str(v)[:60]}")
    else:
        print("  NENHUM — a Omie nao expoe observacao para este titulo.")
    if salvar:
        with open(salvar, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        print(f"\npayload completo salvo em: {os.path.abspath(salvar)}")
    return payload


def _ler_sync_state(conn, entidade):
    r = conn.execute("SELECT ultima_dalt, ultima_sync FROM sync_state WHERE entidade=?",
                     (entidade,)).fetchone()
    return r if r else (None, None)


def aplicar_incremental_titulos(conn, natureza, registros, cutoff_date):
    """
    Guarda client-side: ignora registros cujo info.dAlt < cutoff_date (defesa caso o
    filtro server-side nao seja respeitado). Faz upsert (idempotente) do restante.
    Retorna (qt, qr, ignorados, maior_dalt, problemas).
    """
    novos, ignorados, maior = [], 0, None
    for rec in registros:
        d = _dalt_para_data((rec.get("info") or {}).get("dAlt"))
        if cutoff_date and d and d < cutoff_date:
            ignorados += 1
            continue
        novos.append(rec)
        if d and (maior is None or d > maior):
            maior = d
    if novos:
        qt, qr, problemas = gravar_titulos(conn, novos, natureza)
    else:
        qt, qr, problemas = 0, 0, []
    return qt, qr, ignorados, maior, problemas


def _apagar_movimentos_janela(conn, ini, fim, confirmar=True):
    """Apaga movimentos com data de pagamento dentro de [ini, fim].

    ⚠️ Quem vai REGRAVAR a janela passa `confirmar=False` e confirma só no fim:
    apagar confirmado e regravar aos pedaços deixava, num corte, a janela vazia
    (06/10/2026). Ver `gravar_movimentos`.

    A versao anterior lia as 240 mil linhas para a memoria so para descobrir
    quais apagar — exatamente o que a regra de memoria do CONTEXTO 3.7 proibe
    numa instancia de 2 GB. Aqui o filtro e feito pelo banco. O `~` testa o
    formato antes de converter, senao uma data mal preenchida derruba a query."""
    cur = conn.execute(
        "DELETE FROM movimentos "
        " WHERE ddtpagamento ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$' "
        "   AND to_date(ddtpagamento, 'DD/MM/YYYY') BETWEEN ? AND ?",
        (ini, fim))
    apagados = cur.rowcount or 0
    cur.close()
    # A janela apaga nas DUAS tabelas, senao a reinsercao duplicaria os sem
    # titulo a cada atualizacao do dia — e o numero da tela cresceria sozinho.
    cur = conn.execute(
        "DELETE FROM movimentos_sem_titulo "
        " WHERE ddtpagamento ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$' "
        "   AND to_date(ddtpagamento, 'DD/MM/YYYY') BETWEEN ? AND ?",
        (ini, fim))
    apagados += cur.rowcount or 0
    cur.close()
    if confirmar:
        conn.commit()
    return apagados


# Quantos dias para tras a atualizacao RELE os pagamentos no OMIE.
#
# 23/09/2026, o dono: o SP1343985444 aparecia pago na Bradesco 7011-4, e no
# OMIE o pagamento esta na 22069. A atualizacao do dia so relia os pagamentos
# com DATA DE PAGAMENTO nos ultimos dois dias — entao uma baixa lancada com
# data antiga, ou estornada e refeita em outra conta mantendo a data original,
# nunca era relida: a baixa velha ficava no espelho, e o painel mostrava a
# conta velha. O titulo se atualizava (o OMIE marca a alteracao nele); os
# pagamentos dele, nao.
#
# A janela e apagada e relida inteira (delete + insert), entao alarga-la so
# custa paginas a mais na leitura — e corrige sozinha o que mudou la dentro.
DIAS_REVISADOS_NA_ATUALIZACAO = 30
DIAS_REVISADOS_NA_COMPLETA = 180

# "Reler todos os pagamentos" (06/10/2026). O dono ajustou lançamentos de aporte
# com baixa de mais de seis meses: a completa relê só 180 dias, e a baixa antiga
# lançada hoje nunca chegava. Esta releitura vai desde o primeiro ano possível
# da base. É a mesma janela da atualização do dia — apaga e regrava NA MESMA
# TRANSAÇÃO —, só que larga: se cair no meio, nada se perde.
PRIMEIRO_DIA_DOS_PAGAMENTOS = dt.date(2015, 1, 1)


def dias_desde_o_primeiro_pagamento(hoje=None) -> int:
    hoje = hoje or dt.date.today()
    return (hoje - PRIMEIRO_DIA_DOS_PAGAMENTOS).days


# ---------------------------------------------------------------------------
# Reler os pagamentos ANO A ANO, retomando de onde parou — 06/10/2026
# ---------------------------------------------------------------------------
# A releitura desde 2015 é ~2.700 páginas do OMIE. Numa transação só, cada
# publicação de código no meio a mandava de volta à página 1 — o dono, vendo a
# página 1 de 2717 depois de ter passado da 247: "não aproveita o que já tinha
# lido?". Agora cada ANO é a sua janela (apaga e regrava na mesma transação,
# como sempre — ano pela metade não existe) e o ano terminado fica marcado. A
# próxima tentativa, retomada ou pelo botão, pula os anos feitos. Terminados
# todos, as marcas são apagadas: a próxima releitura é uma releitura nova.
CHAVE_ANOS_RELIDOS = "releitura_pagamentos_anos"


def _anos_relidos(conn) -> list[int]:
    import json
    linha = conn.execute("SELECT valor FROM config WHERE chave = ?",
                         (CHAVE_ANOS_RELIDOS,)).fetchone()
    try:
        return sorted(int(a) for a in json.loads(linha[0] if linha else "[]"))
    except (TypeError, ValueError):
        return []


def _marcar_anos_relidos(conn, anos) -> None:
    import json
    conn.execute("INSERT INTO config (chave, valor) VALUES (?, ?) "
                 "ON CONFLICT (chave) DO UPDATE SET valor = excluded.valor",
                 (CHAVE_ANOS_RELIDOS, json.dumps(sorted(set(anos)))))


# Os meses já relidos do ano que ficou pela metade (11/11/2026).
CHAVE_MESES_RELIDOS = "releitura_pagamentos_meses"


def _meses_relidos(conn) -> dict[int, list[int]]:
    import json
    linha = conn.execute("SELECT valor FROM config WHERE chave = ?",
                         (CHAVE_MESES_RELIDOS,)).fetchone()
    try:
        bruto = json.loads(linha[0] if linha else "{}")
        return {int(a): sorted(int(m) for m in ms) for a, ms in bruto.items()}
    except (TypeError, ValueError, AttributeError):
        return {}


def _marcar_meses_relidos(conn, ano, meses) -> None:
    """Guarda os meses feitos de `ano`; `meses=None` apaga (o ano fechou)."""
    import json
    todos = _meses_relidos(conn)
    if meses is None:
        todos.pop(int(ano), None)
    else:
        todos[int(ano)] = sorted(set(meses))
    conn.execute("INSERT INTO config (chave, valor) VALUES (?, ?) "
                 "ON CONFLICT (chave) DO UPDATE SET valor = excluded.valor",
                 (CHAVE_MESES_RELIDOS, json.dumps({str(a): m for a, m in todos.items()})))


def _ultimo_dia(ano, mes) -> dt.date:
    return (dt.date(ano + (mes == 12), mes % 12 + 1, 1) - dt.timedelta(days=1))


def anos_da_releitura(hoje=None) -> list[int]:
    hoje = hoje or dt.date.today()
    return list(range(PRIMEIRO_DIA_DOS_PAGAMENTOS.year, hoje.year + 1))


def preparar_releitura(anos_escolhidos, hoje=None) -> dict:
    """Abre uma releitura SÓ dos anos escolhidos (dono, 07/10/2026: "deveria
    poder eu selecionar o ano ou fazer tudo").

    Usa a mesma marca da retomada: os anos NÃO escolhidos entram como "já
    feitos", e a releitura lê só o resto. Se já houver uma releitura pela
    metade, ela não é trocada — é terminada primeiro, senão o buraco que ela
    deixou ficaria para trás. Vazio = todos os anos."""
    todos = anos_da_releitura(hoje)
    escolhidos = sorted({int(a) for a in (anos_escolhidos or []) if int(a) in todos})
    conn = conectar()
    try:
        pendente = conn.execute("SELECT 1 FROM config WHERE chave = ?",
                                (CHAVE_ANOS_RELIDOS,)).fetchone()
        if pendente:
            faltam = sorted(set(todos) - set(_anos_relidos(conn)))
            return {"aberta_antes": True, "anos": faltam}
        if escolhidos:
            _marcar_anos_relidos(conn, set(todos) - set(escolhidos))
            conn.commit()
        return {"aberta_antes": False, "anos": escolhidos or todos}
    finally:
        conn.close()


CHAVE_PERIODO = "atualizacao_periodo"


def reler_periodo(de, ate, env=".env", cli=None) -> int:
    """Relê do OMIE os pagamentos de UM PERÍODO — um dia, um mês — numa
    transação só (dono, 07/10/2026: "uma forma de atualizar os dados de um dia
    específico ou um mês apenas, pra ser rápido no teste"). Devolve quantos
    movimentos regravou."""
    cli = cli or OmieClient.de_ambiente(env)
    ini_str, fim_str = de.strftime("%d/%m/%Y"), ate.strftime("%d/%m/%Y")
    conn = conectar()
    try:
        _apagar_movimentos_janela(conn, de, ate, confirmar=False)
        total = 0
        for pagina, total_paginas, _tr, registros in cli.listar_movimentos(
                param_extra={"dDtPagtoDe": ini_str, "dDtPagtoAte": fim_str}):
            _progresso("lendo os pagamentos do período no OMIE",
                       f"{ini_str} a {fim_str}: página {pagina} de {total_paginas}")
            qm, qs = gravar_movimentos(conn, registros, confirmar=False)
            total += qm + qs
        conn.commit()
        return total
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def reler_pagamentos_por_ano(env=".env", hoje=None, cli=None) -> dict:
    """Relê do OMIE os pagamentos de todos os anos, um ano por vez.

    Devolve {"relidos": [...anos desta rodada], "pulados": [...já feitos],
    "movimentos": n}. Cada MÊS grava e marca na mesma transação: se o serviço
    cair no meio, nada fica pela metade e a próxima tentativa segue do mês
    seguinte (até 11/11/2026 era cada ano — e um ano de 378 páginas nunca
    chegava ao fim)."""
    hoje = hoje or dt.date.today()
    cli = cli or OmieClient.de_ambiente(env)
    conn = conectar()
    try:
        feitos = set(_anos_relidos(conn))
        # A CAMPANHA FICA ABERTA desde o começo: enquanto a marca existir, toda
        # atualização termina a releitura antes de refazer os números
        # (`tarefas._releitura_pendente`).
        _marcar_anos_relidos(conn, feitos)
        conn.commit()
        anos = anos_da_releitura(hoje)
        relidos, total = [], 0
        # MÊS A MÊS, cada um gravado ao terminar (11/11/2026). Ano a ano não
        # fechava: o dono viu 2021 morrer na página 324 de 378 e recomeçar da
        # página 1 a cada tentativa — "tento, tento e nunca fecha". Um corte
        # agora custa no máximo o mês em que estava.
        meses_feitos = _meses_relidos(conn)
        for ano in anos:
            if ano in feitos:
                continue
            depois = sum(1 for a in anos if a > ano and a not in feitos)
            ja_do_ano = set(meses_feitos.get(ano, []))
            n_ano = 0
            for mes in range(1, 13):
                ini = max(dt.date(ano, mes, 1), PRIMEIRO_DIA_DOS_PAGAMENTOS)
                fim = min(_ultimo_dia(ano, mes), hoje)
                if ini > fim or mes in ja_do_ano:
                    continue
                ini_str, fim_str = ini.strftime("%d/%m/%Y"), fim.strftime("%d/%m/%Y")
                _apagar_movimentos_janela(conn, ini, fim, confirmar=False)
                for pagina, total_paginas, _tr, registros in cli.listar_movimentos(
                        param_extra={"dDtPagtoDe": ini_str, "dDtPagtoAte": fim_str}):
                    _progresso("relendo os pagamentos no OMIE, ano a ano",
                               f"{mes:02d}/{ano}: página {pagina} de {total_paginas}"
                               + (f" — depois deste ano, mais {depois} ano(s)" if depois
                                  else " — é o último ano"))
                    qm, _ = gravar_movimentos(conn, registros, confirmar=False)
                    n_ano += qm
                ja_do_ano.add(mes)
                _marcar_meses_relidos(conn, ano, ja_do_ano)
                conn.commit()                  # o mês e a marca, juntos
            feitos.add(ano)
            _marcar_anos_relidos(conn, feitos)
            _marcar_meses_relidos(conn, ano, None)
            conn.commit()                      # o ano fechado e a marca, juntos
            relidos.append(ano)
            total += n_ano
            log.info("Releitura: %d regravou %d.", ano, n_ano)
        pulados = sorted(set(anos) - set(relidos))
        # campanha completa: a proxima releitura comeca do zero
        conn.execute("DELETE FROM config WHERE chave = ?", (CHAVE_ANOS_RELIDOS,))
        conn.execute("DELETE FROM config WHERE chave = ?", (CHAVE_MESES_RELIDOS,))
        conn.execute("UPDATE sync_state SET ultima_sync=?, total_registros="
                     "(SELECT COUNT(*) FROM movimentos) WHERE entidade='movimentos'",
                     (dt.datetime.now().isoformat(timespec="seconds"),))
        conn.commit()
        return {"relidos": relidos, "pulados": pulados, "movimentos": total}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def janela_de_movimentos(hoje, ultima_sync, margem_dias=2, revisar_dias=0):
    """O primeiro dia da janela de pagamentos que a atualizacao rele.

    O mais antigo entre: `margem_dias` antes de hoje, `margem_dias` antes da
    ultima leitura (para nao deixar buraco se a atualizacao ficou dias sem
    rodar) e `revisar_dias` antes de hoje (para pegar baixa retroativa e
    estorno refeito)."""
    inicio = hoje - dt.timedelta(days=margem_dias)
    if ultima_sync:
        try:
            base = (dt.datetime.fromisoformat(ultima_sync).date()
                    - dt.timedelta(days=margem_dias))
            inicio = min(inicio, base)
        except Exception:
            pass
    if revisar_dias:
        inicio = min(inicio, hoje - dt.timedelta(days=int(revisar_dias)))
    return inicio


def _incremental_de_titulos(conn, entidade, natureza, metodo, margem_dias, hoje_str):
    """Os títulos de UMA natureza alterados no OMIE desde a última leitura.

    Era o corpo do laço de `sync_incremental`; virou função em 14/12/2026 para
    o botão "Atualizar só as receitas" ler só os títulos a receber pelo mesmo
    caminho — o mesmo filtro, a mesma guarda e o mesmo marcador de onde parou."""
    ultima_dalt, _ = _ler_sync_state(conn, entidade)
    if not ultima_dalt:
        log.warning("%s sem ultima_dalt — rode --carga-inicial antes do incremental.", entidade)
        return
    cutoff = _dalt_para_data(ultima_dalt)
    data_de = cutoff - dt.timedelta(days=margem_dias)
    data_de_str = data_de.strftime("%d/%m/%Y")
    # NOTA: nomes dos params de filtro por alteracao a confirmar no portal Omie.
    # Se nao forem respeitados, a guarda client-side garante correcao (so mais paginas).
    param = {"filtrar_por_data_de": data_de_str, "filtrar_por_data_ate": hoje_str,
             "filtrar_apenas_alteracao": "S"}
    log.info("=== Incremental %s: alterados desde %s ===", entidade, data_de_str)
    tot = rat = ign = 0
    maior = cutoff
    t0 = time.time()
    for pagina, total_paginas, total_registros, registros in metodo(param_extra=param):
        # SINAL DE VIDA a cada página (o relator só grava de 10 em 10 s).
        # Sem isto a tela dava a atualização por morta no meio da
        # leitura — 06/10/2026, "Reler todos os pagamentos".
        _progresso(f"lendo os títulos {'a pagar' if natureza == 'P' else 'a receber'} no OMIE",
                   f"página {pagina} de {total_paginas}")
        qt, qr, qi, mx, probs = aplicar_incremental_titulos(conn, natureza, registros, data_de)
        tot += qt; rat += qr; ign += qi
        if mx and (maior is None or mx > maior):
            maior = mx
        for cod, motivo in probs:
            log.warning("  [%s] rateio: %s", cod, motivo)
        if pagina % 20 == 0 or pagina == total_paginas:
            log.info("  pag %d/%d | aplicados=%d ignorados=%d (%.0fs)",
                     pagina, total_paginas, tot, ign, time.time() - t0)
    conn.execute(
        "UPDATE sync_state SET ultima_dalt=?, ultima_sync=?, total_registros="
        "(SELECT COUNT(*) FROM titulos WHERE natureza=?) WHERE entidade=?",
        (maior.strftime("%d/%m/%Y") if maior else ultima_dalt,
         dt.datetime.now().isoformat(timespec="seconds"), natureza, entidade))
    conn.commit()
    log.info("OK %s -> %d aplicados, %d ignorados, ultima_dalt=%s.",
             entidade, tot, ign, maior.strftime("%d/%m/%Y") if maior else ultima_dalt)


def sync_incremental(env=".env", margem_dias=2, com_catalogos=True,
                     revisar_dias=DIAS_REVISADOS_NA_ATUALIZACAO):
    cli = OmieClient.de_ambiente(env)
    conn = conectar()
    try:
        hoje = dt.date.today()
        hoje_str = hoje.strftime("%d/%m/%Y")

        # ---- Titulos por dAlt (filtro server-side + guarda client-side) ----
        for entidade, natureza, metodo in (
            ("contapagar", "P", cli.listar_contas_pagar),
            ("contareceber", "R", cli.listar_contas_receber),
        ):
            _incremental_de_titulos(conn, entidade, natureza, metodo, margem_dias, hoje_str)

        # ---- Movimentos por janela de data de pagamento (delete+insert idempotente) ----
        _, ult_sync_mov = _ler_sync_state(conn, "movimentos")
        inicio = janela_de_movimentos(hoje, ult_sync_mov, margem_dias, revisar_dias)
        ini_str = inicio.strftime("%d/%m/%Y")
        log.info("=== Incremental movimentos: janela %s a %s ===", ini_str, hoje_str)
        apagados = _apagar_movimentos_janela(conn, inicio, hoje, confirmar=False)
        # ListarMovimentos filtra por intervalo de data de PAGAMENTO via dDtPagtoDe/dDtPagtoAte.
        param_mov = {"dDtPagtoDe": ini_str, "dDtPagtoAte": hoje_str}
        tot_mov = 0
        for pagina, total_paginas, total_registros, registros in cli.listar_movimentos(param_extra=param_mov):
            _progresso("lendo os pagamentos no OMIE",
                       f"desde {ini_str}: página {pagina} de {total_paginas}")
            qm, _ = gravar_movimentos(conn, registros, confirmar=False)
            tot_mov += qm
        conn.execute("UPDATE sync_state SET ultima_sync=?, total_registros="
                     "(SELECT COUNT(*) FROM movimentos) WHERE entidade='movimentos'",
                     (dt.datetime.now().isoformat(timespec="seconds"),))
        conn.commit()
        log.info("OK movimentos -> janela apagou %d, reinseriu %d.", apagados, tot_mov)

        # ---- Catalogos (baratos; upsert idempotente) ----
        if com_catalogos:
            # sinal de vida a cada página (07/10/2026): a lista de fornecedores
            # tem milhares, e sem sinal a atualização foi dada por morta aqui
            cadastros = "atualizando o plano de contas e os cadastros"
            _progresso(cadastros)
            tot = 0
            for pagina, total_paginas, _, registros in cli.listar_categorias():
                _progresso(cadastros, f"plano de contas: página {pagina} de {total_paginas}")
                tot += gravar_categorias(conn, registros)
            log.info("categorias atualizadas: %d", tot)
            tot = 0
            for pagina, total_paginas, _, registros in cli.listar_clientes():
                _progresso(cadastros, f"fornecedores e clientes: página {pagina} de {total_paginas}")
                tot += gravar_clientes(conn, registros)
            log.info("clientes/fornecedores atualizados: %d", tot)
            _progresso(cadastros, "contas correntes")
            sincronizar_contas_correntes(conn, cli)
            try:
                from . import projetos
                n = projetos.sincronizar(conn)
                log.info("depto_projeto atualizado: %d", n)
            except Exception as e:
                conn.rollback()   # ver comentario em sincronizar_planilha
                log.warning("depto->projeto nao atualizado (%s).", e)

        _resumo(conn)
    finally:
        conn.close()



# ---------------------------------------------------------------------------
# SÓ AS RECEITAS (14/12/2026)
# ---------------------------------------------------------------------------
# O dono: "queria um botão que eu pudesse atualizar somente receitas, que é
# rápido." A atualização do dia lê os títulos A PAGAR (a maior parte da base),
# um mês de pagamentos das DUAS naturezas, o cadastro de fornecedores, a
# planilha de projetos, as obras dos lançamentos de conta, e refaz o fato
# inteiro (~8 min). As receitas são uma fração disso.
RECEBIMENTO = "R"


def _e_recebimento_com_titulo(mv) -> bool:
    """O movimento é de título A RECEBER? (O que não tem título — rendimento,
    tarifa, transferência lançada direto na conta — fica para a atualização do
    dia: ele tem leitura de obra própria, que este botão não faz.)"""
    d = mv.get("detalhes") or {}
    if str(d.get("cNatureza") or "").strip().upper() != RECEBIMENTO:
        return False
    return (d.get("nCodTitulo") or d.get("nCodTitRepet")) not in (None, "", 0)


def _apagar_recebimentos_janela(conn, ini, fim):
    """Apaga, na janela, SÓ os recebimentos de título — os pagamentos e os
    lançamentos sem título ficam como estão. Mesma regra de
    `_apagar_movimentos_janela`: quem chama regrava e confirma no fim."""
    cur = conn.execute(
        "DELETE FROM movimentos "
        " WHERE UPPER(TRIM(COALESCE(cnatureza, ''))) = ? "
        "   AND ddtpagamento ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$' "
        "   AND to_date(ddtpagamento, 'DD/MM/YYYY') BETWEEN ? AND ?",
        (RECEBIMENTO, ini, fim))
    apagados = cur.rowcount or 0
    cur.close()
    return apagados


def _paginas_de_recebimentos(cli, ini_str, fim_str):
    """As páginas de movimentos da janela, pedindo ao OMIE só os de receber.

    ⚠️ O filtro `cNatureza` da listagem de movimentos NÃO foi confirmado contra
    o OMIE real (a documentação não é alcançável daqui). Se o OMIE recusar o
    campo logo na primeira página, a leitura segue SEM ele — mais páginas, o
    mesmo resultado, porque quem grava filtra de novo (`_e_recebimento_com_titulo`).
    Erro depois da primeira página não é isso: sobe, como em qualquer leitura."""
    base = {"dDtPagtoDe": ini_str, "dDtPagtoAte": fim_str}
    leu_alguma = False
    try:
        for pagina in cli.listar_movimentos(param_extra=dict(base, cNatureza=RECEBIMENTO)):
            leu_alguma = True
            yield pagina
        return
    except Exception as e:  # noqa: BLE001
        if leu_alguma:
            raise
        log.warning("O OMIE recusou o filtro de natureza nos movimentos (%s) — "
                    "lendo a janela inteira e separando aqui.", e)
    yield from cli.listar_movimentos(param_extra=base)


def sync_so_receitas(env=".env", margem_dias=2, revisar_dias=DIAS_REVISADOS_NA_ATUALIZACAO,
                     cli=None) -> dict:
    """Traz do OMIE só o que muda a receita: os títulos a receber alterados e
    os recebimentos da mesma janela da atualização do dia (um mês).

    NÃO mexe no que é das outras atualizações: os títulos a pagar, os
    pagamentos, os lançamentos sem título, os cadastros e a planilha de
    projetos ficam como a última atualização do dia os deixou. Também não
    avança o marcador da janela de pagamentos — ela não foi relida inteira."""
    cli = cli or OmieClient.de_ambiente(env)
    conn = conectar()
    try:
        hoje = dt.date.today()
        hoje_str = hoje.strftime("%d/%m/%Y")
        _incremental_de_titulos(conn, "contareceber", RECEBIMENTO,
                                cli.listar_contas_receber, margem_dias, hoje_str)

        _, ult_sync_mov = _ler_sync_state(conn, "movimentos")
        inicio = janela_de_movimentos(hoje, ult_sync_mov, margem_dias, revisar_dias)
        ini_str = inicio.strftime("%d/%m/%Y")
        apagados = _apagar_recebimentos_janela(conn, inicio, hoje)
        gravados = 0
        for pagina, total_paginas, _total, registros in _paginas_de_recebimentos(
                cli, ini_str, hoje_str):
            _progresso("lendo os recebimentos no OMIE",
                       f"desde {ini_str}: página {pagina} de {total_paginas}")
            so_receber = [mv for mv in registros if _e_recebimento_com_titulo(mv)]
            if so_receber:
                qm, _ = gravar_movimentos(conn, so_receber, confirmar=False)
                gravados += qm
        conn.commit()
        log.info("OK só receitas -> janela desde %s apagou %d, regravou %d recebimentos.",
                 ini_str, apagados, gravados)
        return {"desde": inicio, "apagados": apagados, "gravados": gravados}
    finally:
        conn.close()


def _ckpt_path():
    """Onde a varredura de exclusoes anota por onde passou, para poder retomar.

    Fica na pasta temporaria. No Render essa pasta e apagada a cada reinicio, e
    tudo bem: perder o checkpoint so faz a varredura recomecar do zero, nunca
    perde dado — o dado esta no banco."""
    h = hashlib.md5(b"painel-omie").hexdigest()[:10]
    return os.path.join(tempfile.gettempdir(), f"reconcile_omie_{h}.json")


def _ckpt_carregar(caminho, caminho_legado=None):
    for c in (caminho, caminho_legado):
        if not c:
            continue
        try:
            with open(c, "r", encoding="utf-8") as f:
                d = json.load(f)
            return {"ids": set(int(x) for x in d.get("ids", [])),
                    "done": list(d.get("done", [])),
                    "atual": d.get("atual"),
                    "pagina": int(d.get("pagina", 0))}
        except (FileNotFoundError, ValueError, json.JSONDecodeError):
            continue
    return None


def _ckpt_salvar(caminho, ids, done, atual, pagina):
    """Salva o checkpoint. BEST EFFORT: se falhar (lock/permissao), apenas avisa
    e segue — nunca derruba o reconcile por causa de um save."""
    payload = {"ids": list(ids), "done": done, "atual": atual, "pagina": pagina,
               "ts": dt.datetime.now().isoformat(timespec="seconds")}
    for tentativa in range(4):
        try:
            tmp = f"{caminho}.{os.getpid()}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp, caminho)  # troca atomica
            return True
        except (PermissionError, OSError) as e:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except OSError:
                pass
            if tentativa < 3:
                time.sleep(1.0)
            else:
                log.warning("Nao consegui salvar o checkpoint (%s). Sigo sem ele "
                            "(no pior caso, recomeca a varredura).", e)
    return False


def _ckpt_remover(*caminhos):
    """Apaga os checkpoints. BEST EFFORT, e o "best effort" e para valer.

    Em 20/09/2026 a carga completa da madrugada terminou com este erro:

        remove: path should be string, bytes or os.PathLike, not NoneType

    Um dos caminhos vem `None` (o legado, que so existia no Windows), e
    `os.remove(None)` levanta TypeError — que NAO e OSError, entao passava
    direto pelo `except` daqui e derrubava o reconcile inteiro. O pior: isso
    acontece DEPOIS de todo o trabalho feito, e a explosao impedia a etapa
    seguinte, que e a que refaz os numeros das telas. A base atualizava e as
    telas continuavam mostrando o numero velho.

    O `_ckpt_carregar` logo acima ja pulava caminho vazio. Aqui faltava."""
    for c in caminhos:
        if not c:
            continue
        try:
            os.remove(c)
        except Exception:  # noqa: BLE001 — limpeza nunca derruba a carga
            pass


def reconcile(env=".env"):
    """
    Varre TODOS os ids de titulos no Omie e remove do espelho os que sumiram
    (exclusoes nao vem pelo incremental). Pesado — rodar semanal.

    RETOMAVEL: salva os ids coletados + a ultima pagina concluida num checkpoint
    (na pasta TEMP do Windows, fora do Dropbox) a cada 50 paginas. Se cair
    (internet/erro), rodar de novo RETOMA de onde parou. O save e best-effort:
    se nao conseguir gravar, ele avisa e continua a varredura mesmo assim.
    """
    SALVAR_CADA = 50
    cli = OmieClient.de_ambiente(env)
    conn = conectar()
    ckpt_file = _ckpt_path()
    ckpt_legado = None
    try:
        ck = _ckpt_carregar(ckpt_file, ckpt_legado)
        if ck:
            ids_omie = ck["ids"]
            done = ck["done"]
            log.info("Checkpoint encontrado: %s ids ja coletados, entidades concluidas=%s, "
                     "retomando '%s' da pagina %d.",
                     f"{len(ids_omie):,}".replace(",", "."), done, ck["atual"], ck["pagina"] + 1)
        else:
            ids_omie = set()
            done = []
            ck = {"atual": None, "pagina": 0}

        entidades = (("contapagar", cli.listar_contas_pagar),
                     ("contareceber", cli.listar_contas_receber))
        for entidade, metodo in entidades:
            if entidade in done:
                continue
            pag_inicial = ck["pagina"] + 1 if ck.get("atual") == entidade and ck["pagina"] else 1
            log.info("=== Reconcile: varrendo ids de %s (a partir da pag %d) ===", entidade, pag_inicial)
            for pagina, total_paginas, total_registros, registros in metodo(pagina_inicial=pag_inicial):
                # sinal de vida: a varredura passa de 10 minutos, e sem ele a
                # tela (e a retomada automática) a dariam por morta
                _progresso("procurando títulos excluídos no OMIE",
                           f"{entidade}: página {pagina} de {total_paginas}")
                for r in registros:
                    c = r.get("codigo_lancamento_omie")
                    if c not in (None, ""):
                        ids_omie.add(int(c))
                if pagina % SALVAR_CADA == 0 or pagina == total_paginas:
                    log.info("  %s pag %d/%d", entidade, pagina, total_paginas)
                    _ckpt_salvar(ckpt_file, ids_omie, done, entidade, pagina)
            done.append(entidade)
            _ckpt_salvar(ckpt_file, ids_omie, done, None, 0)

        ids_espelho = {r[0] for r in conn.execute("SELECT codigo_lancamento_omie FROM titulos")}
        excluidos = ids_espelho - ids_omie
        if excluidos:
            params = [(c,) for c in excluidos]
            conn.executemany("DELETE FROM titulos WHERE codigo_lancamento_omie=?", params)
            conn.executemany("DELETE FROM rateio WHERE codigo_lancamento_omie=?", params)
            conn.executemany("DELETE FROM movimentos WHERE ncodtitulo=?", params)
            conn.commit()
        log.info("Reconcile: %d no Omie, %d no espelho, %d excluido(s) removido(s).",
                 len(ids_omie), len(ids_espelho), len(excluidos))
        _ckpt_remover(ckpt_file, ckpt_legado)  # concluiu -> limpa os dois locais
        return len(excluidos)
    finally:
        conn.close()
