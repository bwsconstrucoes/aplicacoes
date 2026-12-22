# -*- coding: utf-8 -*-
"""
AUDITORIA DE CONCILIAÇÃO — 22/12/2026.

Reimporta do zero o histórico de extratos (OFX) das pastas do Dropbox, lê o
mesmo período no OMIE, casa os dois lados e PROVA O SALDO mês a mês, conta a
conta. A pergunta que a tela responde: **em que mês a diferença de saldo
nasceu, e quais lançamentos a explicam?**

O dono, ao pedir: *"eu quero que a informação fique gravada e que a gente saiba
que dia aquela informação foi importada (…) à medida que eu for sanando as
pendências e resolvendo os problemas, eu esqueça aquele período e não mexo mais
nele."* E: *"é muito importante a gente trabalhar com os saldos. Saldo do dia,
saldo do período, saldo do mês (…) comparar saldo a saldo."* Por isso tudo aqui
fica GUARDADO (o extrato lido, a resposta do OMIE, a data de cada leitura) e a
releitura é sempre um pedido explícito, de um período.

⚠️ REGRAS QUE NÃO SE QUEBRAM (da especificação, 21/12/2026):
  1. TABELAS PRÓPRIAS (`auditoria_*`). Nada aqui lê, grava ou altera os
     lançamentos, as marcações ou os saldos da conciliação do dia a dia. Do
     cadastro da conta só se lê quem ela é (nome, números do OFX, código OMIE).
  2. Código compartilhado, dados separados: o leitor de OFX
     (`conciliacao_ofx.ler`), a leitura do extrato do OMIE e o casamento
     (`conciliacao_comparar`) são REUSADOS, não copiados.
  3. SÓ LEITURA NO OMIE.
  4. NADA DE APROXIMAR EM SILÊNCIO: mês sem extrato não vira lista de "erros do
     OMIE"; saldo não provado aparece como não provado.
  5. Dinheiro em Decimal / NUMERIC.

⚠️ SÓ OFX NESTA VERSÃO (decisão do dono, 22/12/2026: *"vamos focar no OFX, se
for o caso peço ao banco o histórico de extratos"*). XLS, PDF e CSV da pasta são
listados como "não lido" — o mês sem OFX vai para "extratos a baixar".

⚠️ O QUE O OFX DE CADA BANCO DIZ, conferido nos arquivos reais em 22/12/2026:
  · BRADESCO: DTSTART = DTEND = o dia do DOWNLOAD (não o período), e o saldo
    (BALAMT) vem com DTASOF "00000000" — é o do dia do download, não serve de
    fechamento. O arquivo traz junto os "Últimos lançamentos" (dias DEPOIS do
    período), e entre eles pode haver um buraco invisível. E É CORTADO: o de
    outubro/2026 da 50024 tem 1.074 linhas e para no meio do dia 29/10 (13 das
    linhas do dia) — o XLS do mesmo download confirma, o saldo não emenda.
  · SICREDI: DTSTART/DTEND são o período de verdade e o saldo vem com a data do
    fim do período (30.280,02 em 28/02/2026) — cada OFX já é uma âncora.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import logging
import re
import unicodedata
from collections import defaultdict
from decimal import Decimal

logger = logging.getLogger("analisesps.auditoria_conciliacao")

ZERO = Decimal("0")
CENTAVO = Decimal("0.01")

# A raiz das pastas de extrato no Dropbox, e o vínculo inicial conta → pasta
# (configurável na tela). A chave é o NOME da conta no cadastro da conciliação.
PASTA_RAIZ = "/BWS FINANCEIRO/EXTRATOS"
PASTAS_INICIAIS = {
    "BD 50302": "BRADESCO 50302-9",
    "BD 50024": "BRADESCO 50024-0",
    "BD 7011": "BRADESCO 7011",
    "BD 22069": "BRADESCO 22069",
    "BD 2541": "BRADESCO CONS. IFPESANTACRUZ 2541-0",
    "SCI 92945": "SICREDI LC 92945-8",
    "STD 13006542": "SANTANDER",
    "SOMABWS 22005": "SOMAPAY",
}
INICIO_PADRAO = dt.date(2021, 1, 1)

# Arquivo com tantas linhas assim é suspeito de ter sido cortado pelo banco (o
# de outubro/2026 da 50024 parou em 1.011 linhas no período principal).
LINHAS_SUSPEITAS = 1000
# Num arquivo sem período declarado, um salto de mais de N dias úteis sem
# nenhuma linha separa dois trechos (o período e os "Últimos lançamentos").
DIAS_UTEIS_DE_SALTO = 5
# O casamento de um mês olha linhas do banco até N dias antes e depois dele.
FOLGA_DO_MES = 7
# "Mesmo valor, data distante" — sugestão até N dias.
DIAS_DATA_DISTANTE = 60
# Procura em OUTRA conta: até N dias de distância.
DIAS_OUTRA_CONTA = 5
# O OMIE é lido em blocos de até seis meses (o teto da consulta).
MESES_POR_BLOCO = 6

TABELAS = ("auditoria_conta", "auditoria_tarefa", "auditoria_mes")

_pronto_cache = None


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------
def _sem_acento(texto) -> str:
    cru = unicodedata.normalize("NFKD", str(texto or ""))
    return "".join(c for c in cru if not unicodedata.combining(c))


def _normal(texto) -> str:
    return " ".join(_sem_acento(texto).upper().split())


def _digitos(texto) -> str:
    return re.sub(r"\D", "", str(texto or "")).lstrip("0")


def _dec(v) -> Decimal | None:
    if v is None or v == "":
        return None
    return Decimal(str(v)).quantize(CENTAVO)


def inicio_do_mes(d: dt.date) -> dt.date:
    return d.replace(day=1)


def fim_do_mes(d: dt.date) -> dt.date:
    proximo = (d.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return proximo - dt.timedelta(days=1)


def meses_entre(de: dt.date, ate: dt.date) -> list:
    saida, m = [], inicio_do_mes(de)
    while m <= ate:
        saida.append(m)
        m = fim_do_mes(m) + dt.timedelta(days=1)
    return saida


def _hoje() -> dt.date:
    from .horario import agora
    return agora().date()


def pronto() -> bool:
    """A migração 060 já foi aplicada? Guardado depois do primeiro SIM."""
    global _pronto_cache
    if _pronto_cache:
        return True
    try:
        from .db import consultar_um
        linha = consultar_um(
            "SELECT count(*) FROM information_schema.tables "
            " WHERE table_schema = 'analisesps' AND table_name = 'auditoria_tarefa'")
        _pronto_cache = bool(linha and linha[0])
    except Exception:  # noqa: BLE001 — sem banco, a tela diz que falta atualizar
        logger.exception("Auditoria: não consegui conferir se a migração existe")
        return False
    return _pronto_cache


# ---------------------------------------------------------------------------
# 1. AS CONTAS DA AUDITORIA
# ---------------------------------------------------------------------------
def semear(quem: str = "sistema") -> int:
    """Liga à auditoria as contas da carga inicial, pelo NOME no cadastro.
    Só acrescenta: conta já configurada não é tocada."""
    from .db import conexao, consultar
    ja = {r[0] for r in consultar("SELECT conta_id FROM analisesps.auditoria_conta")}
    cadastro = consultar("SELECT id, nome FROM analisesps.conciliacao_conta")
    por_nome = {_normal(k): v for k, v in PASTAS_INICIAIS.items()}
    novas = 0
    with conexao() as conn:
        for conta_id, nome in cadastro:
            pasta = por_nome.get(_normal(nome))
            if not pasta or conta_id in ja:
                continue
            conn.execute(
                "INSERT INTO analisesps.auditoria_conta (conta_id, pasta, atualizado_por) "
                "VALUES (?, ?, ?) ON CONFLICT (conta_id) DO NOTHING",
                (conta_id, pasta, quem))
            novas += 1
        conn.commit()
    return novas


def contas(so_ativas: bool = False) -> list[dict]:
    """As contas do cadastro, com a configuração da auditoria quando houver."""
    from .db import consultar
    linhas = consultar(
        "SELECT c.id, c.nome, c.banco, c.agencia, c.numero, c.ofx_bankid, "
        "       c.ofx_acctid, c.omie_conta_corrente, a.pasta, a.auditar_desde, "
        "       a.incluir_aplicacoes, COALESCE(a.ativa, FALSE), a.atualizado_em, "
        "       (a.conta_id IS NOT NULL) "
        "  FROM analisesps.conciliacao_conta c "
        "  LEFT JOIN analisesps.auditoria_conta a ON a.conta_id = c.id "
        " ORDER BY c.ordem, c.nome")
    nomes = ["id", "nome", "banco", "agencia", "numero", "ofx_bankid", "ofx_acctid",
             "omie_conta_corrente", "pasta", "auditar_desde", "incluir_aplicacoes",
             "ativa", "atualizado_em", "configurada"]
    saida = [dict(zip(nomes, l)) for l in linhas]
    for c in saida:
        if c["incluir_aplicacoes"] is None:
            c["incluir_aplicacoes"] = True
    if so_ativas:
        saida = [c for c in saida if c["configurada"] and c["ativa"]]
    return saida


def conta(conta_id: int) -> dict | None:
    return next((c for c in contas() if c["id"] == int(conta_id)), None)


def gravar_conta(conta_id: int, dados: dict, quem: str) -> None:
    from .formatos import para_data
    from .db import conexao
    pasta = " ".join(str(dados.get("pasta") or "").split()).strip("/")
    desde = para_data(dados.get("auditar_desde") or "") if dados.get("auditar_desde") else None
    incluir = str(dados.get("incluir_aplicacoes", "1")).lower() in ("1", "true", "sim", "on")
    ativa = str(dados.get("ativa", "1")).lower() in ("1", "true", "sim", "on")
    with conexao() as conn:
        conn.execute(
            "INSERT INTO analisesps.auditoria_conta "
            "  (conta_id, pasta, auditar_desde, incluir_aplicacoes, ativa, "
            "   atualizado_em, atualizado_por) VALUES (?, ?, ?, ?, ?, now(), ?) "
            "ON CONFLICT (conta_id) DO UPDATE SET pasta = EXCLUDED.pasta, "
            "  auditar_desde = EXCLUDED.auditar_desde, "
            "  incluir_aplicacoes = EXCLUDED.incluir_aplicacoes, "
            "  ativa = EXCLUDED.ativa, atualizado_em = now(), "
            "  atualizado_por = EXCLUDED.atualizado_por",
            (int(conta_id), pasta, desde, incluir, ativa, quem))
        conn.commit()


def ancoras(conta_id: int) -> list[dict]:
    from .db import consultar
    linhas = consultar(
        "SELECT id, data, saldo, origem, quem, criada_em "
        "  FROM analisesps.auditoria_ancora WHERE conta_id = ? ORDER BY data, id",
        (int(conta_id),))
    return [dict(zip(["id", "data", "saldo", "origem", "quem", "criada_em"], l))
            for l in linhas]


def gravar_ancora(conta_id: int, data: dt.date, saldo: Decimal, origem: str,
                  quem: str) -> None:
    from .db import conexao
    with conexao() as conn:
        conn.execute(
            "INSERT INTO analisesps.auditoria_ancora (conta_id, data, saldo, origem, quem) "
            "VALUES (?, ?, ?, ?, ?)", (int(conta_id), data, saldo, origem[:300], quem))
        conn.commit()


def apagar_ancora(ancora_id: int, conta_id: int) -> None:
    from .db import conexao
    with conexao() as conn:
        conn.execute("DELETE FROM analisesps.auditoria_ancora WHERE id = ? AND conta_id = ?",
                     (int(ancora_id), int(conta_id)))
        conn.commit()


def marcar_indisponivel(conta_id: int, mes: dt.date, motivo: str, quem: str) -> None:
    from .db import conexao
    with conexao() as conn:
        if motivo:
            conn.execute(
                "INSERT INTO analisesps.auditoria_indisponivel (conta_id, mes, motivo, quem) "
                "VALUES (?, ?, ?, ?) ON CONFLICT (conta_id, mes) DO UPDATE SET "
                "motivo = EXCLUDED.motivo, quem = EXCLUDED.quem, em = now()",
                (int(conta_id), inicio_do_mes(mes), motivo[:300], quem))
        else:
            conn.execute("DELETE FROM analisesps.auditoria_indisponivel "
                         " WHERE conta_id = ? AND mes = ?", (int(conta_id), inicio_do_mes(mes)))
        conn.commit()


def indisponiveis(conta_id: int) -> dict:
    from .db import consultar
    return {r[0]: r[1] for r in consultar(
        "SELECT mes, motivo FROM analisesps.auditoria_indisponivel WHERE conta_id = ?",
        (int(conta_id),))}


# ---------------------------------------------------------------------------
# 2. A LEITURA DE UM OFX
# ---------------------------------------------------------------------------
def chave_da_linha(data: dt.date, valor: Decimal, documento: str, historico: str) -> str:
    """A identidade de uma linha do banco, SEM a ordem da repetição.

    Data + valor + documento; sem documento, o histórico normalizado. O FITID
    não entra: no Bradesco ele é um contador do arquivo, que recomeça a cada
    download (achado de 29/09/2026, `conciliacao_ofx`)."""
    doc = _digitos(documento)
    resto = f"d{doc}" if doc else "h" + re.sub(r"[^A-Z0-9]", "", _normal(historico))[:40]
    return f"{data.isoformat()}|{Decimal(valor):.2f}|{resto}"


def _data_ofx(texto: str, tag: str) -> dt.date | None:
    m = re.search(rf"<{tag}>\s*(\d{{8}})", texto, re.IGNORECASE)
    if not m or m.group(1) == "00000000":
        return None
    try:
        return dt.datetime.strptime(m.group(1), "%Y%m%d").date()
    except ValueError:
        return None


def ler_ofx(conteudo: bytes) -> dict:
    """Lê um OFX inteiro, sem gravar. Levanta `conciliacao_ofx.ErroDoExtrato`."""
    from . import conciliacao_ofx as ofx
    from app.apps.erp.core.pagamentos.ofx import _decodificar
    lido = ofx.ler(conteudo)
    texto = _decodificar(conteudo)
    dtstart, dtend = _data_ofx(texto, "DTSTART"), _data_ofx(texto, "DTEND")
    dtasof = _data_ofx(texto, "DTASOF")
    declarado = bool(dtstart and dtend and dtstart < dtend)
    linhas = [{"data": l.data, "valor": Decimal(l.valor).quantize(CENTAVO),
               "documento": ofx.documento_da_linha(l),
               "historico": ofx.descricao_da_linha(l),
               "fitid": (l.fitid or "")[:60],
               "aplicacao": ofx.e_aplicacao_automatica(l)} for l in lido.lancamentos]
    avisos = []
    if declarado:
        ini, fim = dtstart, dtend
        fora = [l for l in linhas if not (ini <= l["data"] <= fim)]
        if fora:
            avisos.append(f"{len(fora)} linha(s) fora do período declarado "
                          f"({ini:%d/%m/%Y} a {fim:%d/%m/%Y})")
    else:
        datas = [l["data"] for l in linhas]
        ini, fim = (min(datas), max(datas)) if datas else (None, None)
        if linhas:
            avisos.append("o banco não declarou o período (o cabeçalho traz o dia do "
                          "download): ele foi deduzido das datas das linhas")
    # ⚠️ O SALDO SÓ VALE COM A DATA CERTA. No Bradesco o DTASOF vem zerado e o
    # saldo é o do dia do download — não é fechamento de nada (regra 4 da seção 6).
    saldo, saldo_em = None, None
    if lido.saldo is not None and dtasof and declarado and dtstart <= dtasof <= dtend + dt.timedelta(days=1):
        saldo, saldo_em = Decimal(lido.saldo).quantize(CENTAVO), dtasof
    if len(linhas) >= LINHAS_SUSPEITAS:
        avisos.append(f"pode estar cortado: {len(linhas)} linhas, perto do limite em que "
                      "o banco corta a exportação — a prova do saldo decide")
    if lido.transacoes_no_arquivo and lido.transacoes_no_arquivo != len(linhas):
        avisos.append(f"o arquivo tem {lido.transacoes_no_arquivo} transações e "
                      f"{len(linhas)} foram lidas")
    return {"linhas": linhas, "ini": ini, "fim": fim, "declarado": declarado,
            "saldo": saldo, "saldo_em": saldo_em, "acctid": lido.acctid,
            "bankid": lido.bankid, "avisos": avisos}


def conta_confere(cad: dict, acctid: str) -> bool | None:
    """O ACCTID do arquivo é desta conta? None quando a conta não tem número."""
    d = _digitos(acctid)
    numeros = {n for n in (_digitos(cad.get("ofx_acctid")), _digitos(cad.get("numero")),
                           _digitos(cad.get("nome"))) if len(n) >= 4}
    if not numeros or not d:
        return None
    return any(n == d or n in d or d in n for n in numeros)


def guardar_arquivo(conta_id: int, caminho: str, conteudo: bytes, quem: str,
                    tamanho: int = 0, modificado_em=None, hash_externo: str = "") -> dict:
    """Lê um arquivo e guarda o que ele diz. Arquivo já lido (mesmo caminho e
    mesmo conteúdo) não é lido de novo."""
    from .db import conexao, consultar_um
    hash_ = hash_externo or hashlib.sha256(conteudo or b"").hexdigest()
    ja = consultar_um(
        "SELECT id, situacao FROM analisesps.auditoria_arquivo "
        " WHERE conta_id = ? AND caminho = ? AND hash = ?", (int(conta_id), caminho, hash_))
    if ja:
        return {"id": ja[0], "situacao": ja[1], "novo": False}

    cad = conta(conta_id) or {}
    formato = caminho.rsplit(".", 1)[-1].upper() if "." in caminho else ""
    situacao, avisos, lido = "lido", [], None
    if formato != "OFX":
        situacao = "ignorado"
        avisos.append("só OFX é lido nesta versão")
    else:
        from .conciliacao_ofx import ErroDoExtrato
        try:
            lido = ler_ofx(conteudo)
            avisos += lido["avisos"]
            confere = conta_confere(cad, lido["acctid"])
            if confere is False:
                situacao = "recusado"
                avisos.insert(0, f"o arquivo é da conta {lido['acctid']}, não da "
                                 f"{cad.get('nome', '')} — confira a pasta")
            elif confere is None:
                avisos.append("a conta não tem número no cadastro para conferir o arquivo")
        except ErroDoExtrato as e:
            situacao, lido = "erro", None
            avisos.append(str(e))
        except Exception as e:  # noqa: BLE001 — um arquivo ruim não para a pasta
            logger.exception("Auditoria: falhou ler %s", caminho)
            situacao, lido = "erro", None
            avisos.append(f"não consegui ler: {e}")

    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO analisesps.auditoria_arquivo "
            "  (conta_id, caminho, tamanho, modificado_em, hash, formato, periodo_ini, "
            "   periodo_fim, periodo_declarado, saldo_arquivo, saldo_em, situacao, "
            "   avisos, linhas, lido_por) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
            (int(conta_id), caminho, int(tamanho or len(conteudo or b"")), modificado_em,
             hash_, formato, lido["ini"] if lido else None, lido["fim"] if lido else None,
             bool(lido and lido["declarado"]), lido["saldo"] if lido else None,
             lido["saldo_em"] if lido else None, situacao, " · ".join(avisos)[:2000],
             len(lido["linhas"]) if lido else 0, quem))
        arquivo_id = cur.fetchone()[0]
        if lido and situacao == "lido":
            conn.executemany(
                "INSERT INTO analisesps.auditoria_banco_bruto "
                "  (arquivo_id, conta_id, data, valor, documento, historico, chave, fitid) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [(arquivo_id, int(conta_id), l["data"], l["valor"], l["documento"],
                  l["historico"], chave_da_linha(l["data"], l["valor"], l["documento"],
                                                 l["historico"]), l["fitid"])
                 for l in lido["linhas"]])
        conn.commit()
    return {"id": arquivo_id, "situacao": situacao, "novo": True, "avisos": avisos,
            "linhas": len(lido["linhas"]) if lido else 0}


def reler_pasta(conta_id: int, quem: str, cliente=None, avisar=None) -> dict:
    """Varre a pasta da conta no Dropbox (com subpastas) e lê o que for novo."""
    cad = conta(conta_id)
    if not cad or not cad.get("pasta"):
        raise ValueError("Esta conta não tem pasta configurada na auditoria.")
    if cliente is None:
        from app.apps.baixabradesco.storage import get_dropbox_client
        cliente = get_dropbox_client()
    raiz = f"{PASTA_RAIZ}/{cad['pasta']}"
    resposta = cliente.files_list_folder(raiz, recursive=True)
    entradas = list(resposta.entries)
    while getattr(resposta, "has_more", False):
        resposta = cliente.files_list_folder_continue(resposta.cursor)
        entradas += list(resposta.entries)
    arquivos = [e for e in entradas if getattr(e, "content_hash", None)]
    novos = lidos = 0
    for i, e in enumerate(sorted(arquivos, key=lambda x: x.path_display)):
        if avisar:
            avisar(f"arquivo {i + 1} de {len(arquivos)}: {e.name}")
        ofx = e.name.lower().endswith(".ofx")
        conteudo = b""
        if ofx:
            from .db import consultar_um
            if consultar_um("SELECT 1 FROM analisesps.auditoria_arquivo WHERE conta_id = ? "
                            "AND caminho = ? AND hash = ?",
                            (int(conta_id), e.path_display, e.content_hash)):
                continue
            if (e.size or 0) > 12 * 1024 * 1024:
                conteudo = b""
            else:
                _meta, corpo = cliente.files_download(e.path_display)
                conteudo = corpo.content
        r = guardar_arquivo(conta_id, e.path_display, conteudo, quem, tamanho=e.size,
                            modificado_em=getattr(e, "server_modified", None),
                            hash_externo=e.content_hash)
        novos += 1 if r["novo"] else 0
        lidos += 1 if (r["novo"] and r["situacao"] == "lido") else 0
    consolidar(conta_id)
    return {"arquivos": len(arquivos), "novos": novos, "lidos": lidos}


def receber_arquivo(conta_id: int, nome: str, conteudo: bytes, quem: str) -> dict:
    """O arquivo solto na tela: lido e guardado como os da pasta."""
    r = guardar_arquivo(conta_id, f"(enviado pela tela) {nome}", conteudo, quem)
    consolidar(conta_id)
    return r


def arquivos(conta_id: int) -> list[dict]:
    from .db import consultar
    nomes = ["id", "caminho", "formato", "periodo_ini", "periodo_fim", "declarado",
             "saldo", "saldo_em", "situacao", "avisos", "linhas", "lido_em", "lido_por"]
    return [dict(zip(nomes, l)) for l in consultar(
        "SELECT id, caminho, formato, periodo_ini, periodo_fim, periodo_declarado, "
        "       saldo_arquivo, saldo_em, situacao, avisos, linhas, lido_em, lido_por "
        "  FROM analisesps.auditoria_arquivo WHERE conta_id = ? "
        " ORDER BY periodo_ini NULLS LAST, caminho", (int(conta_id),))]


# ---------------------------------------------------------------------------
# 3. A CONSOLIDAÇÃO — de várias cópias sobrepostas, uma só
#
# ⚠️ POR CONTAGEM, NÃO POR EXISTÊNCIA. Para cada identidade (data, valor,
# documento), vale a MAIOR quantidade encontrada num ÚNICO arquivo. Doze DARFs
# iguais no arquivo A e os mesmos doze no B são doze — nem 24, nem 1.
# ---------------------------------------------------------------------------
def consolidar(conta_id: int) -> int:
    from .db import conexao, consultar
    cad = conta(conta_id) or {}
    brutos = consultar(
        "SELECT b.arquivo_id, b.data, b.valor, b.documento, b.historico, b.chave, b.id "
        "  FROM analisesps.auditoria_banco_bruto b "
        "  JOIN analisesps.auditoria_arquivo a ON a.id = b.arquivo_id "
        " WHERE b.conta_id = ? AND a.situacao = 'lido' ORDER BY b.arquivo_id, b.id",
        (int(conta_id),))
    from . import conciliacao_ofx as ofx
    por_chave: dict = defaultdict(lambda: defaultdict(list))
    for arq, data, valor, doc, hist, chave, _id in brutos:
        if not cad.get("incluir_aplicacoes", True) and ofx.RUBRICAS_DE_APLICACAO.search(hist or ""):
            continue
        por_chave[chave][arq].append((data, Decimal(valor), doc, hist))
    finais = []
    for chave, por_arquivo in por_chave.items():
        # O arquivo com mais cópias; empate: o mais recente (o maior id).
        arq, linhas = max(por_arquivo.items(), key=lambda t: (len(t[1]), t[0]))
        for n, (data, valor, doc, hist) in enumerate(linhas, start=1):
            finais.append((int(conta_id), data, valor, doc, hist,
                           chave if n == 1 else f"{chave}#{n}", arq))
    finais.sort(key=lambda t: (t[1], t[5]))
    with conexao() as conn:
        conn.execute("DELETE FROM analisesps.auditoria_banco WHERE conta_id = ?", (int(conta_id),))
        if finais:
            conn.executemany(
                "INSERT INTO analisesps.auditoria_banco "
                "  (conta_id, data, valor, documento, historico, chave, arquivo_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)", finais)
        conn.commit()
    return len(finais)


def linhas_do_banco(conta_id: int) -> list[dict]:
    from .db import consultar
    return [{"id": l[0], "data": l[1], "valor": Decimal(l[2]), "documento": l[3],
             "descricao": l[4], "chave": l[5], "arquivo_id": l[6]}
            for l in consultar(
                "SELECT id, data, valor, documento, historico, chave, arquivo_id "
                "  FROM analisesps.auditoria_banco WHERE conta_id = ? ORDER BY data, id",
                (int(conta_id),))]


# ---------------------------------------------------------------------------
# 4. A COBERTURA — que dias o extrato cobre
#
# ⚠️ "DIA SEM MOVIMENTO NÃO É BURACO: o que vale é a cobertura do arquivo." Com
# período declarado (Sicredi), a cobertura é o período. Sem ele (Bradesco), sai
# das datas das linhas — partida onde há um salto de mais de cinco dias úteis
# sem nada (é ali que mora o buraco entre o período e os "Últimos lançamentos").
# ---------------------------------------------------------------------------
def _dia_util(d: dt.date, feriados: set) -> bool:
    return d.weekday() < 5 and d not in feriados


def _trechos(datas: list, feriados: set) -> list:
    if not datas:
        return []
    datas = sorted(set(datas))
    trechos, ini, ant = [], datas[0], datas[0]
    for d in datas[1:]:
        uteis = sum(1 for k in range(1, (d - ant).days)
                    if _dia_util(ant + dt.timedelta(days=k), feriados))
        if uteis > DIAS_UTEIS_DE_SALTO:
            trechos.append((ini, ant))
            ini = d
        ant = d
    trechos.append((ini, ant))
    # Os dias não úteis colados nas pontas também estão cobertos (o sábado do
    # fim do mês não é buraco).
    saida = []
    for a, b in trechos:
        while not _dia_util(a - dt.timedelta(days=1), feriados) and (a - dt.timedelta(days=1)).day != 0:
            a -= dt.timedelta(days=1)
            if (b - a).days > 400:
                break
        while not _dia_util(b + dt.timedelta(days=1), feriados):
            b += dt.timedelta(days=1)
        saida.append((a, b))
    return saida


def cobertura(conta_id: int, feriados: set) -> set:
    """O conjunto de dias cobertos por algum arquivo lido da conta."""
    from .db import consultar
    dias = set()
    arquivos_ = consultar(
        "SELECT id, periodo_ini, periodo_fim, periodo_declarado "
        "  FROM analisesps.auditoria_arquivo WHERE conta_id = ? AND situacao = 'lido'",
        (int(conta_id),))
    datas_por_arquivo = defaultdict(list)
    for arq, data in consultar(
            "SELECT DISTINCT arquivo_id, data FROM analisesps.auditoria_banco_bruto "
            " WHERE conta_id = ?", (int(conta_id),)):
        datas_por_arquivo[arq].append(data)
    for arq, ini, fim, declarado in arquivos_:
        if declarado and ini and fim:
            trechos = [(ini, fim)]
        else:
            trechos = _trechos(datas_por_arquivo.get(arq, []), feriados)
        for a, b in trechos:
            d = a
            while d <= b:
                dias.add(d)
                d += dt.timedelta(days=1)
    return dias


# ---------------------------------------------------------------------------
# 5. A PROVA DO SALDO DO BANCO
#
# A corrente: saldo_fim(dia) = saldo_fim(dia anterior) + movimento(dia), a
# partir das ÂNCORAS (saldos conhecidos no fim de um dia: informados por gente,
# ou o saldo de um OFX com data certa — o Sicredi). Para trás, a mesma conta ao
# contrário. ⚠️ A corrente NÃO ATRAVESSA BURACO: dia sem cobertura zera o que se
# sabe, até a próxima âncora. E âncora que não bate com a corrente é anotada
# (é a prova falhando) e a corrente recomeça dela.
# ---------------------------------------------------------------------------
def pontos_de_saldo(conta_id: int) -> list[dict]:
    from .db import consultar
    pontos = [{"data": a["data"], "saldo": Decimal(a["saldo"]),
               "origem": f"âncora: {a['origem'] or 'informada'} ({a['quem']})"}
              for a in ancoras(conta_id)]
    for caminho, data, saldo in consultar(
            "SELECT caminho, saldo_em, saldo_arquivo FROM analisesps.auditoria_arquivo "
            " WHERE conta_id = ? AND situacao = 'lido' AND saldo_arquivo IS NOT NULL "
            "   AND saldo_em IS NOT NULL", (int(conta_id),)):
        pontos.append({"data": data, "saldo": Decimal(saldo),
                       "origem": "saldo do arquivo " + caminho.rsplit("/", 1)[-1]})
    return sorted(pontos, key=lambda p: p["data"])


def provar_saldo(movimentos: dict, coberto: set, pontos: list) -> dict:
    """`movimentos`: {dia: soma}. Devolve `{saldos: {dia: saldo_fim}, segmento:
    {dia: n}, divergencias: [...], confirmacoes: [...], pontos_por_segmento}`."""
    if not coberto:
        return {"saldos": {}, "segmento": {}, "divergencias": [], "confirmacoes": [],
                "pontos_por_segmento": {}}
    pontos_por_dia = defaultdict(list)
    for p in pontos:
        pontos_por_dia[p["data"]].append(p)
    dias = sorted(coberto | set(pontos_por_dia))
    ini, fim = dias[0], dias[-1]
    saldos, segmento, divergencias, confirmacoes = {}, {}, [], []
    pontos_por_segmento = defaultdict(int)
    seg = 0
    # Para frente.
    saldo = None
    d = ini
    while d <= fim:
        if d not in coberto and d not in pontos_por_dia:
            saldo = None
        else:
            if saldo is not None:
                saldo += movimentos.get(d, ZERO)
            for p in pontos_por_dia.get(d, []):
                if saldo is None:
                    seg += 1
                    saldo = p["saldo"]
                    pontos_por_segmento[seg] += 1
                elif saldo != p["saldo"]:
                    divergencias.append({"data": d, "calculado": saldo, "informado": p["saldo"],
                                         "diferenca": p["saldo"] - saldo, "origem": p["origem"]})
                    seg += 1
                    saldo = p["saldo"]
                    pontos_por_segmento[seg] += 1
                else:
                    confirmacoes.append({"data": d, "saldo": saldo, "origem": p["origem"]})
                    pontos_por_segmento[seg] += 1
            if saldo is not None:
                saldos[d] = saldo
                segmento[d] = seg
        d += dt.timedelta(days=1)
    # Para trás, a partir da primeira âncora de cada trecho sem saldo à esquerda.
    d = fim
    atras = None
    while d >= ini:
        if d in saldos:
            atras = (saldos[d], segmento[d])
        elif atras is not None:
            proximo = d + dt.timedelta(days=1)
            valor = atras[0] - movimentos.get(proximo, ZERO)
            # O dia ANTES do primeiro coberto também tem saldo conhecido: é a
            # abertura do trecho (o saldo do fim menos o movimento do dia). Dali
            # para trás, não — seria atravessar o buraco.
            saldos[d] = valor
            segmento[d] = atras[1]
            atras = (valor, atras[1]) if d in coberto else None
        d -= dt.timedelta(days=1)
    primeiro = ini - dt.timedelta(days=1)
    if ini in saldos and primeiro not in saldos:
        saldos[primeiro] = saldos[ini] - movimentos.get(ini, ZERO)
        segmento[primeiro] = segmento[ini]
    return {"saldos": saldos, "segmento": segmento, "divergencias": divergencias,
            "confirmacoes": confirmacoes, "pontos_por_segmento": dict(pontos_por_segmento)}


# ---------------------------------------------------------------------------
# 6. O OMIE — lido em blocos, GUARDADO, e só relido quando alguém pede
# ---------------------------------------------------------------------------
def blocos(de: dt.date, ate: dt.date) -> list:
    """Blocos de até seis meses, alinhados a janeiro e julho."""
    n = max(1, min(12, int(MESES_POR_BLOCO)))
    saida, d = [], inicio_do_mes(de)
    while d <= ate:
        primeiro_mes = ((d.month - 1) // n) * n + 1
        ultimo_mes = min(12, primeiro_mes + n - 1)
        fim_bloco = fim_do_mes(dt.date(d.year, ultimo_mes, 1))
        saida.append((max(d, de), min(fim_bloco, ate)))
        d = fim_bloco + dt.timedelta(days=1)
    return saida


def chave_omie(l: dict) -> str:
    return (f"{l['data'].isoformat()}|{Decimal(l['valor']):.2f}|"
            f"{re.sub(r'[^A-Z0-9]', '', _normal(l.get('cliente')))[:30]}|"
            f"{re.sub(r'[^A-Z0-9]', '', _normal(l.get('documento')))[:30]}")


def ler_bloco_do_omie(conta_id: int, de: dt.date, ate: dt.date, quem: str,
                      cliente=None) -> dict:
    """UMA chamada ao OMIE, guardada com a resposta crua e a data da leitura."""
    import json
    from . import conciliacao_comparar as cc
    from .db import conexao
    cad = conta(conta_id) or {}
    cru = cc.buscar_no_omie(cad.get("omie_conta_corrente"), de, ate, cliente=cliente)
    resposta = cru["resposta"]
    lido = cc.ler_resposta_do_omie(resposta, de, ate)
    linhas = lido["linhas"]
    try:
        cc.somar_acrescimos(linhas, cc.acrescimos_das_baixas(
            cad.get("omie_conta_corrente"), de, ate))
    except Exception:  # noqa: BLE001 — sem a cópia do painel, segue sem os encargos
        logger.exception("Auditoria: não consegui ler juros e multa das baixas")
    situacao = "ok" if lido["confere"] else "nao_fecha"
    vezes, registros = defaultdict(int), []
    for l in linhas:
        bruto = l.get("valor_titulo", l["valor"])
        base = chave_omie({**l, "valor": bruto})
        vezes[base] += 1
        registros.append((
            l["data"], bruto, Decimal(l.get("acrescimo") or 0),
            l.get("detalhe_acrescimo") or "", (l.get("cliente") or "")[:200],
            (l.get("documento") or "")[:80], (l.get("categoria") or "")[:120],
            (l.get("situacao") or "")[:60], l.get("saldo"),
            base if vezes[base] == 1 else f"{base}#{vezes[base]}"))
    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO analisesps.auditoria_omie_leitura "
            "  (conta_id, de, ate, resposta, lido_por, saldo_anterior, saldo_final, "
            "   situacao, avisos, linhas) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
            (int(conta_id), de, ate, json.dumps(resposta, ensure_ascii=False, default=str),
             quem, lido.get("saldo_anterior"), lido.get("saldo_final"), situacao,
             " · ".join(lido.get("avisos") or [])[:2000], len(registros)))
        leitura_id = cur.fetchone()[0]
        if registros:
            conn.executemany(
                "INSERT INTO analisesps.auditoria_omie "
                "  (leitura_id, conta_id, data, valor, acrescimo, detalhe, cliente, "
                "   documento, categoria, situacao, saldo, chave) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(leitura_id, int(conta_id)) + r for r in registros])
        conn.commit()
    return {"id": leitura_id, "situacao": situacao, "linhas": len(registros),
            "avisos": lido.get("avisos") or []}


def leituras(conta_id: int) -> list[dict]:
    from .db import consultar
    nomes = ["id", "de", "ate", "lido_em", "lido_por", "saldo_anterior", "saldo_final",
             "situacao", "avisos", "linhas"]
    return [dict(zip(nomes, l)) for l in consultar(
        "SELECT id, de, ate, lido_em, lido_por, saldo_anterior, saldo_final, situacao, "
        "       avisos, linhas FROM analisesps.auditoria_omie_leitura "
        " WHERE conta_id = ? ORDER BY lido_em DESC, id DESC", (int(conta_id),))]


def omie_por_mes(conta_id: int, meses: list) -> dict:
    """Para cada mês, a leitura VIGENTE (a mais recente que deu certo e cobre o
    mês inteiro), as linhas dela no mês, e os saldos de abertura e fecho."""
    from .db import consultar
    todas = leituras(conta_id)
    ok = [l for l in todas if l["situacao"] == "ok"]
    saida = {}
    cache_linhas: dict = {}

    def linhas_da(leitura_id):
        if leitura_id not in cache_linhas:
            cache_linhas[leitura_id] = [
                {"id": r[0], "data": r[1], "valor": Decimal(r[2]),
                 "acrescimo": Decimal(r[3]), "detalhe": r[4], "cliente": r[5],
                 "documento": r[6], "categoria": r[7], "situacao": r[8],
                 "chave": r[9], "texto": " ".join(p for p in (r[5], r[6], r[7]) if p)}
                for r in consultar(
                    "SELECT id, data, valor, acrescimo, detalhe, cliente, documento, "
                    "       categoria, situacao, chave FROM analisesps.auditoria_omie "
                    " WHERE leitura_id = ? ORDER BY data, id", (leitura_id,))]
        return cache_linhas[leitura_id]

    for m in meses:
        fim = fim_do_mes(m)
        # Mês fechado: a leitura tem de cobri-lo inteiro. O mês corrente vale
        # com o que foi lido até o dia da leitura.
        precisa_ate = fim if fim < _hoje() else m
        candidatas = [l for l in ok if l["de"] <= m and l["ate"] >= precisa_ate]
        if not candidatas:
            nao_fecha = [l for l in todas if l["de"] <= m and l["ate"] >= m]
            saida[m] = {"leitura": None, "situacao": "nao_fecha" if nao_fecha else "nao_lido",
                        "linhas": [], "lido_em": nao_fecha[0]["lido_em"] if nao_fecha else None}
            continue
        vigente = candidatas[0]
        linhas = linhas_da(vigente["id"])
        anterior = Decimal(vigente["saldo_anterior"] or 0)
        abertura = anterior + sum((l["valor"] for l in linhas if l["data"] < m), ZERO)
        do_mes = [l for l in linhas if m <= l["data"] <= fim]
        # A leitura anterior do mesmo mês, para avisar o que mudou depois.
        antes = [l for l in candidatas[1:]]
        mudou = ""
        if antes:
            velhas = {l["chave"] for l in linhas_da(antes[0]["id"]) if m <= l["data"] <= fim}
            novas = {l["chave"] for l in do_mes}
            entrou, saiu = novas - velhas, velhas - novas
            if entrou or saiu:
                mudou = (f"desde a leitura de {antes[0]['lido_em']:%d/%m/%Y %H:%M}: "
                         f"{len(entrou)} lançamento(s) novo(s) e {len(saiu)} que saiu(saíram)")
        saida[m] = {"leitura": vigente, "situacao": "ok", "linhas": do_mes,
                    "abertura": abertura,
                    "fecho": abertura + sum((l["valor"] for l in do_mes), ZERO),
                    "lido_em": vigente["lido_em"], "mudou": mudou}

    # ⚠️ O SALDO DO OMIE É ENCADEADO MÊS A MÊS. Relido só um mês (o que se
    # corrigiu), o mês seguinte ainda vem de uma leitura ANTIGA, cujo saldo de
    # abertura foi calculado com o mês velho. Sem encadear, a diferença dele
    # pularia sem lançamento nenhum que a explicasse. Encadeado, a conta fecha —
    # e a tela avisa que aquela leitura não emenda e convém reler o mês.
    anterior = None
    for m in meses:
        info = saida[m]
        if info["situacao"] == "ok" and anterior is not None and anterior.get("fecho") is not None:
            if info["abertura"] != anterior["fecho"]:
                aviso = (f"a leitura deste mês abre com {info['abertura']:.2f} e o mês anterior "
                         f"fecha com {anterior['fecho']:.2f}: releia o OMIE deste mês").replace(".", ",")
                info["mudou"] = "; ".join(x for x in (info.get("mudou"), aviso) if x)
                movimento = info["fecho"] - info["abertura"]
                info["abertura"] = anterior["fecho"]
                info["fecho"] = info["abertura"] + movimento
        anterior = info if info["situacao"] == "ok" else None
    return saida


# ---------------------------------------------------------------------------
# 7. O CASAMENTO, O DIAGNÓSTICO E A CONTA DO MÊS
# ---------------------------------------------------------------------------
REGRAS = {
    "igual": "mesmo dia e mesmo valor",
    "dia_util": "fim de semana/feriado → próximo dia útil",
    "data_diferente": "mesmo valor, data diferente",
    "com_encargos": "valor com juros, multa ou desconto",
    "soma_omie": "um no banco = soma de vários no OMIE",
    "soma_banco": "um no OMIE = soma de vários no banco",
    "valor_diferente": "mesmo dia, valor quase igual (sugestão)",
    "data_distante": "mesmo valor, data distante (sugestão)",
    "manual": "casado à mão",
}
AUTOMATICAS = ("igual", "dia_util", "data_diferente", "soma_omie", "soma_banco")

SITUACOES_DO_MES = {
    "limpo": "limpo",
    "pendencias": "com pendências",
    "nao_fecha": "saldo não fecha",
    "sem_extrato": "sem extrato",
    "parcial": "extrato parcial",
    "nao_processado": "OMIE não lido",
    "antes": "antes do início",
    "indisponivel": "extrato indisponível",
}

_TARIFA = re.compile(r"\b(TARIFA|TAR\b|IOF|RENTAB|JUROS|ENCARGO|CESTA|MANUTENC)", re.I)
_TRANSF = re.compile(r"\b(TRANSF|TED|DOC\b|PIX|BWS CONSTRUCOES)", re.I)
_APLIC = re.compile(r"INVEST\s*FACIL|APLICACAO AUTOMATICA|RESGATE DE INVEST", re.I)


def _casamentos_humanos(conta_id: int) -> list[dict]:
    from .db import consultar
    linhas = consultar(
        "SELECT c.id, c.mes, c.regra, c.situacao, c.diferenca, c.quem, c.em, "
        "       i.lado, i.chave FROM analisesps.auditoria_casamento c "
        "  JOIN analisesps.auditoria_casamento_item i ON i.casamento_id = c.id "
        " WHERE c.conta_id = ? AND c.situacao IN ('confirmado', 'manual', 'rejeitado') "
        " ORDER BY c.id", (int(conta_id),))
    por_id: dict = {}
    for cid, mes, regra, sit, dif, quem, em, lado, chave in linhas:
        c = por_id.setdefault(cid, {"id": cid, "mes": mes, "regra": regra, "situacao": sit,
                                    "diferenca": dif, "quem": quem, "em": em,
                                    "banco": [], "omie": []})
        c[lado].append(chave)
    return list(por_id.values())


def analisar(conta_id: int, avisar=None) -> dict:
    """Refaz casamentos automáticos, sugestões, pendências e a conta de cada mês.
    Não chama o OMIE: usa o que está guardado. Decisões de gente ficam."""
    from . import conciliacao_comparar as cc
    from .agenda import _todos_feriados
    from .db import conexao

    cad = conta(conta_id)
    if not cad:
        raise ValueError("Conta não encontrada.")
    hoje = _hoje()
    banco = linhas_do_banco(conta_id)
    desde = cad.get("auditar_desde") or max(
        INICIO_PADRAO, inicio_do_mes(min((l["data"] for l in banco), default=hoje)))
    meses = meses_entre(desde, hoje)
    anos = {m.year for m in meses} | {hoje.year + 1, desde.year - 1}
    feriados = _todos_feriados(anos)
    coberto = cobertura(conta_id, feriados)
    indisp = indisponiveis(conta_id)
    omie = omie_por_mes(conta_id, meses)
    if avisar:
        avisar(f"{len(banco)} linhas do banco, {sum(len(v['linhas']) for v in omie.values())} do OMIE")

    banco_por_chave = {l["chave"]: l for l in banco}
    omie_por_chave = {}
    for m, info in omie.items():
        for l in info["linhas"]:
            omie_por_chave[l["chave"]] = {**l, "mes": m}

    # As decisões de gente primeiro: tiram as linhas da fila.
    humanos = _casamentos_humanos(conta_id)
    usados_b, usados_o, rejeitados, orfaos = set(), set(), set(), []
    for h in humanos:
        if h["situacao"] == "rejeitado":
            rejeitados.add(frozenset(h["banco"] + h["omie"]))
            continue
        faltam = [c for c in h["banco"] if c not in banco_por_chave] + \
                 [c for c in h["omie"] if c not in omie_por_chave]
        if faltam:
            orfaos.append(h["id"])
            continue
        usados_b.update(h["banco"])
        usados_o.update(h["omie"])

    automaticos = []   # (mes, regra, situacao, dias, diferenca, [chaves banco], [chaves omie])
    for i, m in enumerate(meses):
        info = omie[m]
        if not info["linhas"]:
            continue
        if avisar and i % 6 == 0:
            avisar(f"casando {m:%m/%Y}")
        ini, fim = m - dt.timedelta(days=FOLGA_DO_MES), fim_do_mes(m) + dt.timedelta(days=FOLGA_DO_MES)
        janela = [l for l in banco if ini <= l["data"] <= fim and l["chave"] not in usados_b]
        do_mes = [{**l, "valor_bruto": l["valor"]} for l in info["linhas"]
                  if l["chave"] not in usados_o]
        # Valor efetivo: o título mais (ou menos) os encargos, com o sinal da linha.
        for l in do_mes:
            if l["acrescimo"]:
                sinal = -1 if l["valor_bruto"] < 0 else 1
                l["valor"] = l["valor_bruto"] + sinal * l["acrescimo"]
        res = cc.casar(janela, do_mes, feriados=feriados, de=m, ate=fim_do_mes(m))
        for g in res["grupos"]:
            if g["tipo"] in ("so_banco", "so_omie"):
                continue
            cb = [l["chave"] for l in g["banco"]]
            co = [l["chave"] for l in g["omie"]]
            if g["tipo"] in AUTOMATICAS:
                regra = g["tipo"]
                if regra in ("igual", "dia_util", "data_diferente") and any(
                        l["acrescimo"] for l in g["omie"]):
                    regra = "com_encargos"
                dif = sum((l["valor"] for l in g["banco"]), ZERO) - \
                    sum((l["valor_bruto"] for l in g["omie"]), ZERO)
                automaticos.append((m, regra, "auto", g.get("dias") or 0, dif, cb, co))
                usados_b.update(cb)
                usados_o.update(co)
            elif g["tipo"] == "valor_diferente" and frozenset(cb + co) not in rejeitados:
                automaticos.append((m, "valor_diferente", "sugestao", g.get("dias") or 0,
                                    g.get("diferenca") or ZERO, cb, co))

    # Mesmo valor, data distante — sugestão, só com candidato único.
    sugeridos_b = {c for a in automaticos if a[2] == "sugestao" for c in a[5]}
    livres_b = defaultdict(list)
    for l in banco:
        if l["chave"] not in usados_b and l["chave"] not in sugeridos_b:
            livres_b[l["valor"]].append(l)
    for chave, o in omie_por_chave.items():
        if chave in usados_o:
            continue
        valor = o["valor"]
        cands = [b for b in livres_b.get(valor, [])
                 if abs((b["data"] - o["data"]).days) <= DIAS_DATA_DISTANTE]
        if len(cands) == 1 and frozenset([cands[0]["chave"], chave]) not in rejeitados:
            b = cands[0]
            automaticos.append((o["mes"], "data_distante", "sugestao",
                                (b["data"] - o["data"]).days, ZERO, [b["chave"]], [chave]))
            livres_b[valor].remove(b)

    # As sobras, com a causa provável.
    meses_set = set(meses)
    sobras_b = [l for l in banco if l["chave"] not in usados_b
                and inicio_do_mes(l["data"]) in meses_set
                and inicio_do_mes(l["data"]) not in indisp]
    sobras_o = []
    sem_extrato_o = 0
    for chave, o in omie_por_chave.items():
        if chave in usados_o or o["mes"] in indisp:
            continue
        if o["data"] not in coberto:
            sem_extrato_o += 1     # regra 4: sem extrato no dia, não é erro do OMIE
            continue
        sobras_o.append(o)
    sugestao_de = {}
    for a in automaticos:
        if a[2] == "sugestao":
            for c in a[5] + a[6]:
                sugestao_de[c] = REGRAS[a[1]]
    pendencias = _diagnosticar(conta_id, sobras_b, sobras_o, banco, omie_por_chave,
                               sugestao_de, coberto)

    # A conta do mês e o saldo a saldo de cada dia.
    mov_b = defaultdict(lambda: ZERO)
    qtd_b = defaultdict(int)
    for l in banco:
        mov_b[l["data"]] += l["valor"]
        qtd_b[l["data"]] += 1
    prova = provar_saldo(dict(mov_b), coberto, pontos_de_saldo(conta_id))
    resultado_meses, dias = _calcular_meses(
        cad, meses, desde, banco, omie, prova, coberto, indisp, automaticos, humanos,
        orfaos, pendencias, mov_b, qtd_b, hoje)

    with conexao() as conn:
        cid = int(conta_id)
        conn.execute("DELETE FROM analisesps.auditoria_casamento WHERE conta_id = ? "
                     "  AND situacao IN ('auto', 'sugestao')", (cid,))
        if orfaos:
            conn.execute("UPDATE analisesps.auditoria_casamento SET orfao = TRUE "
                         f" WHERE id IN ({', '.join('?' for _ in orfaos)})", tuple(orfaos))
        for m, regra, sit, dias_, dif, cb, co in automaticos:
            cur = conn.execute(
                "INSERT INTO analisesps.auditoria_casamento "
                "  (conta_id, mes, regra, situacao, diferenca, dias, quem) "
                "VALUES (?, ?, ?, ?, ?, ?, 'sistema') RETURNING id",
                (cid, m, regra, sit, dif, int(dias_ or 0)))
            novo = cur.fetchone()[0]
            itens = [(novo, "banco", c, banco_por_chave[c]["data"], banco_por_chave[c]["valor"])
                     for c in cb] + \
                    [(novo, "omie", c, omie_por_chave[c]["data"], omie_por_chave[c]["valor"])
                     for c in co]
            conn.executemany(
                "INSERT INTO analisesps.auditoria_casamento_item "
                "  (casamento_id, lado, chave, data, valor) VALUES (?, ?, ?, ?, ?)", itens)
        conn.execute("UPDATE analisesps.auditoria_pendencia SET ativa = FALSE "
                     " WHERE conta_id = ?", (cid,))
        for p in pendencias:
            conn.execute(
                "INSERT INTO analisesps.auditoria_pendencia "
                "  (conta_id, mes, lado, chave, data, valor, historico, causa, evidencia, "
                "   gravidade, ativa) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE) "
                "ON CONFLICT (conta_id, lado, chave) DO UPDATE SET mes = EXCLUDED.mes, "
                "  data = EXCLUDED.data, valor = EXCLUDED.valor, "
                "  historico = EXCLUDED.historico, causa = EXCLUDED.causa, "
                "  evidencia = EXCLUDED.evidencia, gravidade = EXCLUDED.gravidade, "
                "  ativa = TRUE",
                (cid, p["mes"], p["lado"], p["chave"], p["data"], p["valor"],
                 p["historico"][:500], p["causa"][:300], p["evidencia"][:1000],
                 p["gravidade"]))
        conn.execute("DELETE FROM analisesps.auditoria_mes WHERE conta_id = ?", (cid,))
        conn.executemany(
            "INSERT INTO analisesps.auditoria_mes "
            "  (conta_id, mes, extrato, dias_descobertos, saldo_banco, prova_banco, "
            "   prova_detalhe, saldo_omie, omie, omie_lido_em, mov_banco, mov_omie, "
            "   diferenca, variacao, residuo, casados, so_banco_qtd, so_banco_valor, "
            "   so_omie_qtd, so_omie_valor, valor_dif_qtd, valor_dif_valor, sugestoes, "
            "   situacao, mudou_omie) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [(cid, r["mes"], r["extrato"], r["dias_descobertos"], r["saldo_banco"],
              r["prova_banco"], r["prova_detalhe"], r["saldo_omie"], r["omie"],
              r["omie_lido_em"], r["mov_banco"], r["mov_omie"], r["diferenca"],
              r["variacao"], r["residuo"], r["casados"], r["so_banco_qtd"],
              r["so_banco_valor"], r["so_omie_qtd"], r["so_omie_valor"],
              r["valor_dif_qtd"], r["valor_dif_valor"], r["sugestoes"], r["situacao"],
              r["mudou_omie"]) for r in resultado_meses])
        conn.execute("DELETE FROM analisesps.auditoria_dia WHERE conta_id = ?", (cid,))
        if dias:
            conn.executemany(
                "INSERT INTO analisesps.auditoria_dia "
                "  (conta_id, data, mov_banco, mov_omie, saldo_banco, saldo_omie, "
                "   qtd_banco, qtd_omie) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [(cid,) + d for d in dias])
        conn.commit()
    return {"meses": len(resultado_meses), "casamentos": len(automaticos),
            "pendencias": len(pendencias), "sem_extrato_omie": sem_extrato_o}


def _outras_contas(conta_id: int) -> tuple[dict, dict, dict]:
    """As linhas das OUTRAS contas (banco e OMIE), por valor absoluto, para o
    diagnóstico procurar "baixado na conta errada" e "transferência sem o outro
    lado". E a cobertura de cada uma, para não afirmar o que não dá para ver."""
    from .db import consultar
    banco = defaultdict(list)
    for cid, nome, data, valor in consultar(
            "SELECT b.conta_id, c.nome, b.data, b.valor FROM analisesps.auditoria_banco b "
            "  JOIN analisesps.conciliacao_conta c ON c.id = b.conta_id "
            " WHERE b.conta_id <> ?", (int(conta_id),)):
        banco[abs(Decimal(valor))].append((cid, nome, data, Decimal(valor)))
    omie = defaultdict(list)
    for cid, nome, data, valor in consultar(
            "SELECT DISTINCT o.conta_id, c.nome, o.data, o.valor "
            "  FROM analisesps.auditoria_omie o "
            "  JOIN analisesps.auditoria_omie_leitura l ON l.id = o.leitura_id "
            "  JOIN analisesps.conciliacao_conta c ON c.id = o.conta_id "
            " WHERE o.conta_id <> ? AND l.situacao = 'ok'", (int(conta_id),)):
        omie[abs(Decimal(valor))].append((cid, nome, data, Decimal(valor)))
    meses_completos = defaultdict(set)
    for cid, mes in consultar(
            "SELECT conta_id, mes FROM analisesps.auditoria_mes "
            " WHERE conta_id <> ? AND extrato = 'completo'", (int(conta_id),)):
        meses_completos[cid].add(mes)
    return banco, omie, meses_completos


def _diagnosticar(conta_id, sobras_b, sobras_o, banco, omie_por_chave, sugestao_de,
                  coberto) -> list[dict]:
    """A causa provável de cada sobra, COM A EVIDÊNCIA. É hipótese para uma
    pessoa conferir — nunca afirmação."""
    outras_b, outras_o, completos = _outras_contas(conta_id)

    def perto(lista, data, sinal=None):
        return [x for x in lista if abs((x[2] - data).days) <= DIAS_OUTRA_CONTA
                and (sinal is None or (x[3] > 0) == sinal)]

    def fmt(x):
        return f"{x[1]} em {x[2]:%d/%m/%Y} ({x[3]:.2f})".replace(".", ",")

    saida = []
    for l in sobras_b:
        valor = l["valor"]
        hist = _sem_acento(l.get("descricao"))
        causa, evid, grav = "falta lançar no OMIE", "nada parecido encontrado", 2
        if l["chave"] in sugestao_de:
            causa, evid = "sugestão de par: confirme", sugestao_de[l["chave"]]
        elif _APLIC.search(hist):
            causa, evid, grav = "aplicação ou resgate automático", "rubrica de aplicação", 1
        else:
            em_outra = perto(outras_o.get(abs(valor), []), l["data"], valor > 0)
            if em_outra:
                causa = "baixado em outra conta no OMIE?"
                evid = "no OMIE de " + "; ".join(fmt(x) for x in em_outra[:3])
            elif _TARIFA.search(hist):
                causa, evid, grav = "tarifa, IOF ou rendimento: falta lançar", "pelo histórico", 1
            elif _TRANSF.search(hist) and perto(outras_b.get(abs(valor), []), l["data"], valor < 0):
                x = perto(outras_b.get(abs(valor), []), l["data"], valor < 0)
                causa = "transferência entre contas da BWS: falta um lado no OMIE"
                evid = "o outro lado no banco: " + "; ".join(fmt(y) for y in x[:3])
        saida.append({"lado": "banco", "chave": l["chave"], "data": l["data"],
                      "mes": inicio_do_mes(l["data"]), "valor": valor,
                      "historico": l.get("descricao") or "", "causa": causa,
                      "evidencia": evid, "gravidade": grav})

    # Repetições no OMIE além do que o banco tem (mesmo dia e valor).
    banco_dia_valor = defaultdict(int)
    for l in banco:
        banco_dia_valor[(l["data"], l["valor"])] += 1
    omie_dia_valor = defaultdict(int)
    for o in omie_por_chave.values():
        omie_dia_valor[(o["data"], o["valor"])] += 1
    for o in sobras_o:
        valor = o["valor"]
        texto = _sem_acento(f"{o.get('cliente')} {o.get('categoria')}")
        conciliado = _sem_acento(o.get("situacao")).lower().startswith("conciliado")
        grav = 3 if conciliado else 2
        causa, evid = "baixa sem pagamento correspondente no banco", "nada parecido encontrado"
        n_o, n_b = omie_dia_valor[(o["data"], valor)], banco_dia_valor[(o["data"], valor)]
        if o["chave"] in sugestao_de:
            causa, evid = "sugestão de par: confirme", sugestao_de[o["chave"]]
        elif n_o > n_b and n_o > 1:
            causa = "possível duplicidade no OMIE"
            evid = f"{n_o} no OMIE com este dia e valor; {n_b} no banco"
        else:
            em_outra = perto(outras_b.get(abs(valor), []), o["data"], valor > 0)
            com_extrato = [x for x in em_outra if inicio_do_mes(x[2]) in completos.get(x[0], set())]
            if com_extrato:
                causa = "conta errada no OMIE?"
                evid = "no banco de " + "; ".join(fmt(x) for x in com_extrato[:3])
            elif em_outra:
                causa = "conta errada no OMIE? (a outra conta não tem extrato completo)"
                evid = "no banco de " + "; ".join(fmt(x) for x in em_outra[:3])
            elif "TRANSF" in texto.upper():
                causa, evid = "transferência sem o outro lado", "pela categoria"
            elif "SALDO" in texto.upper() or "AJUSTE" in texto.upper():
                causa, evid, grav = "saldo inicial ou ajuste manual", "pela descrição", 1
        if conciliado:
            causa = "CONCILIADO no OMIE e não está no extrato — " + causa
        saida.append({"lado": "omie", "chave": o["chave"], "data": o["data"],
                      "mes": inicio_do_mes(o["data"]), "valor": valor,
                      "historico": o.get("texto") or "", "causa": causa,
                      "evidencia": evid, "gravidade": grav})
    return saida


def _calcular_meses(cad, meses, desde, banco, omie, prova, coberto, indisp, automaticos,
                    humanos, orfaos, pendencias, mov_b, qtd_b, hoje):
    """A conta da seção 9 da especificação, mês a mês, e o saldo de cada dia.

        D(m)     = saldo_OMIE_fim(m) − saldo_banco_fim(m)
        VARIAÇÃO = D(m) − D(m−1)
        RESÍDUO  = VARIAÇÃO − (movimento do OMIE no mês − movimento do banco no mês)

    O resíduo diferente de zero é defeito de leitura ou de cálculo (um saldo que
    não emenda com os lançamentos): o mês não fica auditado."""
    saldos_b = prova["saldos"]
    seg_b = prova["segmento"]
    diverg_por_mes = defaultdict(list)
    for d in prova["divergencias"]:
        diverg_por_mes[inicio_do_mes(d["data"])].append(d)

    casados_por_mes = defaultdict(int)
    valor_dif = defaultdict(lambda: [0, ZERO])
    sugestoes = defaultdict(int)
    for m, regra, sit, _d, dif, cb, co in automaticos:
        if sit == "auto":
            casados_por_mes[m] += 1
            if dif:
                valor_dif[m][0] += 1
                valor_dif[m][1] += dif
        else:
            sugestoes[m] += 1
    for h in humanos:
        if h["situacao"] in ("confirmado", "manual") and h["id"] not in orfaos:
            casados_por_mes[h["mes"]] += 1
            if h["diferenca"]:
                valor_dif[h["mes"]][0] += 1
                valor_dif[h["mes"]][1] += Decimal(h["diferenca"])
    so_b = defaultdict(lambda: [0, ZERO])
    so_o = defaultdict(lambda: [0, ZERO])
    abertas = defaultdict(int)
    for p in pendencias:
        alvo = so_b if p["lado"] == "banco" else so_o
        alvo[p["mes"]][0] += 1
        alvo[p["mes"]][1] += p["valor"]
        abertas[p["mes"]] += 1

    resultado, dias = [], []
    d_anterior = None
    for m in meses:
        fim = min(fim_do_mes(m), hoje)
        dias_mes = [m + dt.timedelta(days=k) for k in range((fim - m).days + 1)]
        info = omie[m]
        mov_banco = sum((mov_b.get(d, ZERO) for d in dias_mes), ZERO)
        mov_omie = sum((l["valor"] for l in info["linhas"]), ZERO)
        # Extrato do mês.
        if m < inicio_do_mes(desde):
            extrato = "antes"
        elif m in indisp:
            extrato = "indisponivel"
        else:
            cobertos = [d for d in dias_mes if d in coberto and d >= desde]
            exigidos = [d for d in dias_mes if d >= desde and d < hoje]
            descobertos = [d for d in exigidos if d not in coberto]
            extrato = ("sem_extrato" if not cobertos else
                       "parcial" if descobertos else "completo")
        descobertos_txt = _intervalos(
            [d for d in dias_mes if d >= desde and d < hoje and d not in coberto]) \
            if extrato == "parcial" else ""
        # O saldo do banco no fim do mês, e a prova dele.
        saldo_banco = saldos_b.get(fim)
        if diverg_por_mes.get(m):
            prova_banco = "nao_fecha"
            detalhe = "; ".join(
                f"{x['data']:%d/%m}: a corrente dava {x['calculado']:.2f}, "
                f"{x['origem']} diz {x['informado']:.2f} (diferença {x['diferenca']:.2f})"
                for x in diverg_por_mes[m][:3]).replace(".", ",")
        elif saldo_banco is None:
            prova_banco, detalhe = "sem_ancora", "sem âncora alcançável para este mês"
        elif prova["pontos_por_segmento"].get(seg_b.get(fim), 0) >= 2:
            prova_banco, detalhe = "provado", "duas ou mais âncoras batem com a corrente"
        else:
            prova_banco, detalhe = "calculado", "pela soma a partir de uma âncora"
        saldo_omie = info.get("fecho")
        diferenca = (saldo_omie - saldo_banco) if (saldo_omie is not None and
                                                   saldo_banco is not None) else None
        variacao = residuo = None
        if diferenca is not None:
            if d_anterior is None:
                ab_o = info.get("abertura")
                ab_b = saldos_b.get(m - dt.timedelta(days=1))
                if ab_o is not None and ab_b is not None:
                    d_anterior = ab_o - ab_b
            if d_anterior is not None:
                variacao = diferenca - d_anterior
                residuo = variacao - (mov_omie - mov_banco)
        d_anterior = diferenca

        if extrato == "antes":
            situacao = "antes"
        elif extrato == "indisponivel":
            situacao = "indisponivel"
        elif extrato == "sem_extrato":
            situacao = "sem_extrato"
        elif info["situacao"] != "ok":
            situacao = "nao_processado" if info["situacao"] == "nao_lido" else "nao_fecha"
        elif prova_banco == "nao_fecha" or (residuo is not None and residuo != 0):
            situacao = "nao_fecha"
        elif extrato == "parcial":
            situacao = "parcial"
        elif abertas[m] or (variacao is not None and variacao != 0) or variacao is None:
            situacao = "pendencias"
        else:
            situacao = "limpo"

        resultado.append({
            "mes": m, "extrato": extrato, "dias_descobertos": descobertos_txt,
            "saldo_banco": saldo_banco, "prova_banco": prova_banco,
            "prova_detalhe": detalhe[:1000], "saldo_omie": saldo_omie,
            "omie": info["situacao"], "omie_lido_em": info.get("lido_em"),
            "mov_banco": mov_banco, "mov_omie": mov_omie, "diferenca": diferenca,
            "variacao": variacao, "residuo": residuo, "casados": casados_por_mes[m],
            "so_banco_qtd": so_b[m][0], "so_banco_valor": so_b[m][1],
            "so_omie_qtd": so_o[m][0], "so_omie_valor": so_o[m][1],
            "valor_dif_qtd": valor_dif[m][0], "valor_dif_valor": valor_dif[m][1],
            "sugestoes": sugestoes[m], "situacao": situacao,
            "mudou_omie": info.get("mudou") or ""})

        # O saldo a saldo: cada dia, dos dois lados.
        mov_o_dia = defaultdict(lambda: ZERO)
        qtd_o_dia = defaultdict(int)
        for l in info["linhas"]:
            mov_o_dia[l["data"]] += l["valor"]
            qtd_o_dia[l["data"]] += 1
        saldo_o = info.get("abertura")
        for d in dias_mes:
            if saldo_o is not None:
                saldo_o = saldo_o + mov_o_dia.get(d, ZERO)
            if (mov_b.get(d) is None and not mov_o_dia.get(d) and d not in saldos_b
                    and saldo_o is None):
                continue
            dias.append((d, mov_b.get(d, ZERO), mov_o_dia.get(d, ZERO), saldos_b.get(d),
                         saldo_o, qtd_b.get(d, 0), qtd_o_dia.get(d, 0)))
    return resultado, dias


def _intervalos(dias: list) -> str:
    if not dias:
        return ""
    dias = sorted(dias)
    partes, ini, ant = [], dias[0], dias[0]
    for d in dias[1:]:
        if (d - ant).days > 1:
            partes.append((ini, ant))
            ini = d
        ant = d
    partes.append((ini, ant))
    return ", ".join(f"{a:%d/%m}" if a == b else f"{a:%d/%m} a {b:%d/%m}" for a, b in partes)


# ---------------------------------------------------------------------------
# 8. AS DECISÕES DE GENTE — confirmar, rejeitar, casar à mão, marcar pendência
# ---------------------------------------------------------------------------
def decidir_sugestao(casamento_id: int, conta_id: int, aceitar: bool, quem: str) -> None:
    from .db import conexao
    with conexao() as conn:
        conn.execute(
            "UPDATE analisesps.auditoria_casamento SET situacao = ?, quem = ?, em = now() "
            " WHERE id = ? AND conta_id = ? AND situacao = 'sugestao'",
            ("confirmado" if aceitar else "rejeitado", quem, int(casamento_id), int(conta_id)))
        conn.commit()


def casar_a_mao(conta_id: int, chaves_banco: list, chaves_omie: list, quem: str) -> dict:
    from .db import conexao, consultar
    if not chaves_banco or not chaves_omie:
        raise ValueError("Marque pelo menos uma linha de cada lado.")
    banco = {r[0]: (r[1], Decimal(r[2])) for r in consultar(
        "SELECT chave, data, valor FROM analisesps.auditoria_banco "
        f" WHERE conta_id = ? AND chave IN ({', '.join('?' for _ in chaves_banco)})",
        tuple([int(conta_id)] + list(chaves_banco)))}
    omie = {r[0]: (r[1], Decimal(r[2])) for r in consultar(
        "SELECT DISTINCT chave, data, valor FROM analisesps.auditoria_omie "
        f" WHERE conta_id = ? AND chave IN ({', '.join('?' for _ in chaves_omie)})",
        tuple([int(conta_id)] + list(chaves_omie)))}
    if len(banco) != len(set(chaves_banco)) or len(omie) != len(set(chaves_omie)):
        raise ValueError("Alguma linha marcada não existe mais — reanalise e tente de novo.")
    dif = sum((v for _d, v in banco.values()), ZERO) - sum((v for _d, v in omie.values()), ZERO)
    mes = inicio_do_mes(min(d for d, _v in list(banco.values()) + list(omie.values())))
    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO analisesps.auditoria_casamento "
            "  (conta_id, mes, regra, situacao, diferenca, quem) "
            "VALUES (?, ?, 'manual', 'manual', ?, ?) RETURNING id",
            (int(conta_id), mes, dif, quem))
        novo = cur.fetchone()[0]
        conn.executemany(
            "INSERT INTO analisesps.auditoria_casamento_item (casamento_id, lado, chave, data, valor) "
            "VALUES (?, ?, ?, ?, ?)",
            [(novo, "banco", c, d, v) for c, (d, v) in banco.items()] +
            [(novo, "omie", c, d, v) for c, (d, v) in omie.items()])
        conn.commit()
    return {"id": novo, "diferenca": dif}


def desfazer_casamento(casamento_id: int, conta_id: int) -> None:
    """Desfaz o que uma pessoa decidiu (manual, confirmado ou rejeitado)."""
    from .db import conexao
    with conexao() as conn:
        conn.execute("DELETE FROM analisesps.auditoria_casamento WHERE id = ? AND conta_id = ? "
                     "  AND situacao IN ('manual', 'confirmado', 'rejeitado')",
                     (int(casamento_id), int(conta_id)))
        conn.commit()


SITUACOES_DA_PENDENCIA = {
    "aberta": "aberta",
    "a_corrigir": "a corrigir no OMIE",
    "corrigido": "corrigido",
    "justificado": "justificado",
}


def marcar_pendencia(pendencia_id: int, conta_id: int, situacao: str, observacao: str,
                     responsavel: str, quem: str) -> None:
    if situacao not in SITUACOES_DA_PENDENCIA:
        raise ValueError("Situação desconhecida.")
    if situacao == "justificado" and not observacao.strip():
        raise ValueError("Justificar exige o motivo.")
    from .db import conexao
    with conexao() as conn:
        conn.execute(
            "UPDATE analisesps.auditoria_pendencia SET situacao = ?, observacao = ?, "
            "  responsavel = ?, quem = ?, em = now() WHERE id = ? AND conta_id = ?",
            (situacao, observacao[:1000], responsavel[:120], quem, int(pendencia_id),
             int(conta_id)))
        conn.commit()


# ---------------------------------------------------------------------------
# 9. O QUE AS TELAS LEEM
# ---------------------------------------------------------------------------
_COLS_MES = ["mes", "extrato", "dias_descobertos", "saldo_banco", "prova_banco",
             "prova_detalhe", "saldo_omie", "omie", "omie_lido_em", "mov_banco",
             "mov_omie", "diferenca", "variacao", "residuo", "casados", "so_banco_qtd",
             "so_banco_valor", "so_omie_qtd", "so_omie_valor", "valor_dif_qtd",
             "valor_dif_valor", "sugestoes", "situacao", "mudou_omie", "calculado_em"]


def meses_da_conta(conta_id: int) -> list[dict]:
    from .db import consultar
    return [dict(zip(_COLS_MES, l)) for l in consultar(
        f"SELECT {', '.join(_COLS_MES)} FROM analisesps.auditoria_mes "
        " WHERE conta_id = ? ORDER BY mes", (int(conta_id),))]


def visao_geral() -> dict:
    """A grade contas × meses e o topo de cada conta."""
    from .db import consultar
    cs = contas(so_ativas=True)
    por_conta = defaultdict(dict)
    for cid, mes, sit, dif in consultar(
            "SELECT conta_id, mes, situacao, diferenca FROM analisesps.auditoria_mes"):
        por_conta[cid][mes] = {"situacao": sit, "diferenca": dif}
    hoje = _hoje()
    meses = meses_entre(INICIO_PADRAO, hoje)
    for c in cs:
        mm = por_conta.get(c["id"], {})
        com_dif = [mm[m]["diferenca"] for m in sorted(mm) if mm[m]["diferenca"] is not None]
        c["diferenca_atual"] = com_dif[-1] if com_dif else None
        validos = [v for v in mm.values() if v["situacao"] not in ("antes", "indisponivel")]
        c["limpos"] = sum(1 for v in validos if v["situacao"] == "limpo")
        c["total"] = len(validos)
        c["faltando"] = sum(1 for v in validos if v["situacao"] in ("sem_extrato", "parcial"))
        c["meses"] = mm
        c["analisada"] = bool(mm)
    return {"contas": cs, "meses": meses}


def extratos_a_baixar(conta_id: int) -> list[dict]:
    """O que falta baixar no banco: conta, período exato, pasta e nome sugerido."""
    cad = conta(conta_id) or {}
    saida = []
    for r in meses_da_conta(conta_id):
        if r["extrato"] not in ("sem_extrato", "parcial"):
            continue
        m = r["mes"]
        periodo = (f"{m:%d/%m/%Y} a {fim_do_mes(m):%d/%m/%Y}" if r["extrato"] == "sem_extrato"
                   else f"{m:%m/%Y}: {r['dias_descobertos']}")
        numero = _digitos(cad.get("numero") or cad.get("nome"))
        banco = (cad.get("banco") or cad.get("pasta") or "EXTRATO").split()[0].upper()
        saida.append({"mes": m, "conta": cad.get("nome", ""), "periodo": periodo,
                      "pasta": f"{PASTA_RAIZ}/{cad.get('pasta', '')}/{m.year}",
                      "nome": f"{banco} {numero} {m:%Y-%m}.OFX",
                      "situacao": r["extrato"]})
    return saida


def pendencias_do_mes(conta_id: int, mes: dt.date | None = None,
                      ativas: bool = True) -> list[dict]:
    from .db import consultar
    onde, params = "conta_id = ?", [int(conta_id)]
    if mes:
        onde += " AND mes = ?"
        params.append(mes)
    if ativas:
        onde += " AND ativa"
    nomes = ["id", "mes", "lado", "chave", "data", "valor", "historico", "causa",
             "evidencia", "gravidade", "situacao", "responsavel", "observacao", "quem",
             "em", "ativa"]
    return [dict(zip(nomes, l)) for l in consultar(
        f"SELECT {', '.join(nomes)} FROM analisesps.auditoria_pendencia WHERE {onde} "
        " ORDER BY gravidade DESC, data, valor", tuple(params))]


def casamentos_do_mes(conta_id: int, mes: dt.date) -> list[dict]:
    from .db import consultar
    linhas = consultar(
        "SELECT c.id, c.regra, c.situacao, c.diferenca, c.dias, c.quem, c.em, c.orfao, "
        "       i.lado, i.chave, i.data, i.valor "
        "  FROM analisesps.auditoria_casamento c "
        "  JOIN analisesps.auditoria_casamento_item i ON i.casamento_id = c.id "
        " WHERE c.conta_id = ? AND c.mes = ? ORDER BY c.situacao, c.id, i.lado",
        (int(conta_id), mes))
    por_id: dict = {}
    for cid, regra, sit, dif, dias, quem, em, orfao, lado, chave, data, valor in linhas:
        c = por_id.setdefault(cid, {"id": cid, "regra": regra, "rotulo": REGRAS.get(regra, regra),
                                    "situacao": sit, "diferenca": dif, "dias": dias,
                                    "quem": quem, "em": em, "orfao": orfao,
                                    "banco": [], "omie": []})
        c[lado].append({"chave": chave, "data": data, "valor": valor})
    return list(por_id.values())


def dias_da_conta(conta_id: int, de: dt.date, ate: dt.date) -> list[dict]:
    from .db import consultar
    nomes = ["data", "mov_banco", "mov_omie", "saldo_banco", "saldo_omie", "qtd_banco",
             "qtd_omie"]
    saida = [dict(zip(nomes, l)) for l in consultar(
        f"SELECT {', '.join(nomes)} FROM analisesps.auditoria_dia "
        " WHERE conta_id = ? AND data BETWEEN ? AND ? ORDER BY data",
        (int(conta_id), de, ate))]
    anterior = None
    for d in saida:
        d["diferenca"] = (d["saldo_omie"] - d["saldo_banco"]
                          if d["saldo_omie"] is not None and d["saldo_banco"] is not None else None)
        d["variacao"] = (d["diferenca"] - anterior
                         if d["diferenca"] is not None and anterior is not None else None)
        if d["diferenca"] is not None:
            anterior = d["diferenca"]
    return saida


def saldo_do_periodo(conta_id: int, de: dt.date, ate: dt.date) -> dict:
    """O saldo do período: abertura e fecho dos dois lados, e o que mudou."""
    from .db import consultar_um
    dias = dias_da_conta(conta_id, de - dt.timedelta(days=40), ate)
    antes = [d for d in dias if d["data"] < de]
    dentro = [d for d in dias if de <= d["data"] <= ate]

    def ultimo(lista, campo):
        for d in reversed(lista):
            if d[campo] is not None:
                return d[campo]
        return None
    ab_b, ab_o = ultimo(antes, "saldo_banco"), ultimo(antes, "saldo_omie")
    fe_b, fe_o = ultimo(dentro, "saldo_banco"), ultimo(dentro, "saldo_omie")
    pend = consultar_um(
        "SELECT count(*), COALESCE(sum(CASE WHEN lado = 'banco' THEN valor ELSE 0 END), 0), "
        "       COALESCE(sum(CASE WHEN lado = 'omie' THEN valor ELSE 0 END), 0) "
        "  FROM analisesps.auditoria_pendencia "
        " WHERE conta_id = ? AND ativa AND data BETWEEN ? AND ?", (int(conta_id), de, ate))
    return {"de": de, "ate": ate, "abertura_banco": ab_b, "abertura_omie": ab_o,
            "fecho_banco": fe_b, "fecho_omie": fe_o,
            "mov_banco": sum((d["mov_banco"] for d in dentro), ZERO),
            "mov_omie": sum((d["mov_omie"] for d in dentro), ZERO),
            "dif_abertura": (ab_o - ab_b) if ab_o is not None and ab_b is not None else None,
            "dif_fecho": (fe_o - fe_b) if fe_o is not None and fe_b is not None else None,
            "pendencias": int(pend[0] or 0) if pend else 0,
            "pend_banco": pend[1] if pend else ZERO, "pend_omie": pend[2] if pend else ZERO}


def linhas_do_mes(conta_id: int, mes: dt.date) -> dict:
    """As linhas livres (sem casamento) do mês, para casar à mão."""
    from .db import consultar
    usadas = {r[0] for r in consultar(
        "SELECT i.chave FROM analisesps.auditoria_casamento_item i "
        "  JOIN analisesps.auditoria_casamento c ON c.id = i.casamento_id "
        " WHERE c.conta_id = ? AND c.situacao IN ('auto', 'confirmado', 'manual') "
        "   AND NOT c.orfao", (int(conta_id),))}
    pend = {(p["lado"], p["chave"]): p for p in pendencias_do_mes(conta_id, mes)}
    banco = [p for (lado, _c), p in pend.items() if lado == "banco" and p["chave"] not in usadas]
    omie = [p for (lado, _c), p in pend.items() if lado == "omie" and p["chave"] not in usadas]
    return {"banco": banco, "omie": omie}
