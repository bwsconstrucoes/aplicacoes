# -*- coding: utf-8 -*-
"""
CONECTOR — as consultas que o balcão responde (17/12/2026).

SÓ LEITURA. Nenhuma função daqui escreve no banco, e isso é regra do módulo,
não detalhe de implementação: o balcão nasceu para CONSULTAR. Lançar título
pelo chat é outra conversa, com outro risco (errado ali é dinheiro), e será
decisão dele quando chegar a hora.

⚑ O QUE ELE PEDIU, com as palavras dele (17/12/2026):

    *"o que eu preciso muito mesmo é o quê? É nome, CPF, obra que está
    trabalhando. (…) Quando eu falo obra que ele está trabalhando, é
    importante porque tem a questão da obra que atualiza via ponto."*

    *"o que é que eu vou precisar muito da obra? O código da obra, vou
    precisar da CNO da obra."*

E o para quê, que é o que decidiu o formato das respostas:

    *"chegou aqui umas 10 guias para pagar (…) pega essa guia aqui de FGTS,
    olhar a CNO, de onde ela é, e já lança na obra correta."*
    *"pega esse relatório aqui, tem um funcionário aqui e gera um título
    financeiro para pagar isso aqui, rateia conforme as obras que esse
    pessoal está trabalhando."*

⚠️ POR ISSO A OBRA TEM **DUAS** RESPOSTAS, E AS DUAS SAEM JUNTAS:

  · a **obra de cadastro** (`colaboradores.obra_id`) — onde o DP lotou a
    pessoa;
  · a **obra do ponto** (`ponto.marcacoes.obra_id`) — onde ela BATEU, de
    verdade, no período.

As duas discordam com frequência, e é justamente a segunda que serve para
ratear encargo. Devolver só uma delas, sem dizer qual, seria o tipo de número
certo com rótulo errado que engana com cara de medição.

⚠️ E O SCHEMA `ponto` PODE NÃO EXISTIR. Ele nasce das migrações da área do
ponto. Num banco onde elas não rodaram, a consulta do ponto falha — e o
cadastro tem de responder do mesmo jeito, dizendo que a parte do ponto ficou
indisponível. Mesma proteção que o diário usa (`_consulta_opcional`).
"""
from __future__ import annotations

import logging
import re
import unicodedata
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

# Fonte: app/apps/ponto/horario.py. Fortaleza não adota horário de verão.
FUSO_DA_EMPRESA = "America/Fortaleza"

# ⚑ BATIDA VÁLIDA É "NÃO REJEITADA", e esta linha não é palpite: é a mesma
# regra que o ponto inteiro usa (qualidade, folha, espelho, arquivos fiscais).
# AJUSTADA fica DENTRO de propósito — é a batida que a pessoa esqueceu e o
# supervisor incluiu, não uma correção que substitui outra. O diário já errou
# isso uma vez, filtrando por "cancelada", palavra que não existe no ponto:
# batida REJEITADA contava como gente em obra.
BATIDA_VALIDA = "m.status <> 'REJEITADA'"

TETO_DE_LINHAS = 50


def _ate_o_teto(linhas: list, limite: int) -> tuple[list, str | None]:
    """Corta no teto e DIZ que cortou.

    ⚠️ Esta função existe por um defeito real, achado em 18/12/2026 no primeiro
    uso de verdade: pedir a lista de obras devolvia 50 linhas e `quantas: 50`,
    calado — e a empresa tinha mais que isso. Quem perguntasse "quantas obras
    ativas temos?" receberia 50 com cara de resposta certa. Número errado com
    cara de certo é pior que resposta nenhuma, porque não dá para conferir.

    Por isso a consulta pede uma linha A MAIS que o teto: se ela vier, é porque
    há mais, e aí o aviso sai junto.
    """
    if len(linhas) > limite:
        return list(linhas[:limite]), (
            f"Há MAIS resultados do que estes {limite}. Esta lista está "
            f"cortada, então não serve para contar nem para dizer 'são todos' "
            f"— refine a busca para ver o que falta.")
    return list(linhas), None

# Sem período na pergunta, o ponto é olhado nos últimos 60 dias: o bastante
# para a guia do mês e para a da competência anterior, sem varrer a tabela
# inteira — que é grande e é de outra área.
DIAS_PADRAO = 60

# Comparar nome sem depender de acento, sem depender de extensão do Postgres.
_DE = "áàâãäéèêëíìîïóòôôõöúùûüçñÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑ"
_PARA = "aaaaaeeeeiiiiooooôouuuucnAAAAAEEEEIIIIOOOOOUUUUCN"
_SEM_ACENTO_SQL = f"translate(lower({{col}}), '{_DE}', '{_PARA}')"


def _sem_acento(texto: Any) -> str:
    bruto = str(texto or "")
    return "".join(c for c in unicodedata.normalize("NFD", bruto)
                   if unicodedata.category(c) != "Mn")


def _digitos(texto: Any) -> str:
    return re.sub(r"\D", "", str(texto or ""))


def _como_termo(texto: Any) -> str:
    return "%" + _sem_acento(texto).lower().strip() + "%"


def _limpo(valor: Any) -> Any:
    """Decimal e data não atravessam JSON — e o balcão devolve JSON."""
    if isinstance(valor, Decimal):
        return float(valor)
    if isinstance(valor, (date, datetime)):
        return valor.isoformat()
    return valor


def _linhas(linhas) -> list[dict[str, Any]]:
    return [{k: _limpo(v) for k, v in dict(l).items()} for l in linhas]


def _opcional(s: Session, sql: str, **params):
    """Consulta que PODE não existir (schema `ponto`), sem levar a transação.

    Devolve `None` — e não lista vazia — quando falhou: "não consegui
    perguntar" é diferente de "perguntei e não há nada", e o balcão precisa
    poder dizer qual dos dois aconteceu.
    """
    try:
        with s.begin_nested():
            return list(s.execute(text(sql), params).mappings().all())
    except Exception as e:                                 # noqa: BLE001
        logger.warning("Conector: consulta opcional falhou — %s", e)
        return None


# ===========================================================================
# OBRAS
# ===========================================================================
def buscar_obra(s: Session, termo: str = "",
                limite: int = TETO_DE_LINHAS) -> dict[str, Any]:
    """Acha obra por código, nome, CNO ou CNPJ do cliente.

    ⚑ O CNO ESTÁ NA BUSCA DE PROPÓSITO, e é o caso de uso número um dele: a
    guia do FGTS traz o CNO, e a pergunta é "de que obra é esta guia?". Sem
    isso, ele teria de abrir a tela de obras e conferir uma a uma.

    A comparação do CNO e do CNPJ é feita **só pelos dígitos**: o cadastro
    guarda com pontuação, o papel vem com outra, e "42.123.456/0001-10"
    precisa achar "42123456000110".
    """
    termo = (termo or "").strip()
    digitos = _digitos(termo)
    teto = max(1, min(limite, TETO_DE_LINHAS))
    onde, p = [], {"limite": teto + 1}
    if termo:
        pedacos = [
            f"{_SEM_ACENTO_SQL.format(col='o.codigo')} LIKE :termo",
            f"{_SEM_ACENTO_SQL.format(col='o.nome')} LIKE :termo",
        ]
        p["termo"] = _como_termo(termo)
        # ⚑ SÓ PROCURA POR DÍGITOS QUANDO O TERMO TEM CARA DE CNO/CNPJ (31/12/2026). Antes, o "1" de
        # "CREPEFLORESTA1" virava busca por CNO contendo "1" — quase todos —, e a consulta pelo código
        # respondia "achou mais de uma obra" com obras que não tinham nada a ver.
        if len(digitos) >= 6:
            pedacos += [
                "regexp_replace(COALESCE(o.cno, ''), '\\D', '', 'g') LIKE :dig",
                "regexp_replace(COALESCE(o.cnpj_cliente, ''), '\\D', '', 'g')"
                " LIKE :dig",
            ]
            p["dig"] = f"%{digitos}%"
        onde.append("(" + " OR ".join(pedacos) + ")")
    filtro = (" WHERE " + " AND ".join(onde)) if onde else ""
    linhas = s.execute(text(f"""
        SELECT o.codigo, o.nome, o.cno, o.status,
               o.cliente, o.cnpj_cliente, o.municipio, o.uf,
               o.data_inicio, o.data_termino, o.objeto, o.contrato,
               o.valor_contrato, o.centro_custo_contabil,
               o.codigo_omie_depto
          FROM obras o
          {filtro}
         ORDER BY (upper(o.codigo) = upper(:exato)) DESC, (o.status = 'ATIVA') DESC, o.codigo
         LIMIT :limite"""), {**p, "exato": termo}).mappings().all()
    linhas, cortou = _ate_o_teto(list(linhas), teto)
    return {"obras": _linhas(linhas), "quantas": len(linhas),
            "procurado": termo or "(todas)", "aviso_de_corte": cortou}


# ===========================================================================
# COLABORADORES
# ===========================================================================
# Os campos que saem SEMPRE. O resto do cadastro (documentos, endereço,
# filiação, salário) só sai com `completo=True` — ele mesmo disse que precisa
# "raramente", e resposta curta é resposta que cabe numa conversa.
_BASICO = """c.nome, c.cpf, c.matricula, c.situacao, c.etapa, c.regime,
             c.admissao, c.demissao, c.telefone,
             cg.nome AS cargo,
             ob.codigo AS obra_cadastro_codigo,
             ob.nome AS obra_cadastro_nome,
             ob.cno AS obra_cadastro_cno"""

_COMPLETO = """c.data_nascimento, c.sexo, c.nome_mae, c.nome_pai,
               c.estado_civil, c.escolaridade, c.naturalidade,
               c.naturalidade_uf, c.rg, c.rg_orgao, c.rg_uf, c.pis,
               c.ctps_numero, c.ctps_serie, c.ctps_uf,
               c.cep, c.logradouro, c.numero_endereco, c.complemento,
               c.bairro, c.municipio, c.uf, c.email,
               c.vinculo, c.tipo_contrato, c.cnpj_admissao,
               c.salario, c.valor_diaria, c.mensalista, c.valor_mes,
               c.aux_alimentacao, c.aux_transporte,
               c.banco, c.agencia, c.conta, c.pix_tipo, c.pix_chave,
               c.observacoes"""


def buscar_colaborador(s: Session, termo: str = "", *, completo: bool = False,
                       de: Optional[date] = None, ate: Optional[date] = None,
                       so_ativos: bool = True,
                       limite: int = TETO_DE_LINHAS) -> dict[str, Any]:
    """Acha pessoa por nome (parte dele) ou CPF, com a obra dos DOIS lados.

    O CPF é comparado só pelos dígitos: o cadastro guarda pontuado e o papel
    que ele tem na mão vem de todo jeito.
    """
    termo = (termo or "").strip()
    digitos = _digitos(termo)
    teto = max(1, min(limite, TETO_DE_LINHAS))
    onde, p = [], {"limite": teto + 1}
    if termo:
        pedacos = [f"{_SEM_ACENTO_SQL.format(col='c.nome')} LIKE :termo"]
        p["termo"] = _como_termo(termo)
        if digitos:
            pedacos.append(
                "regexp_replace(c.cpf, '\\D', '', 'g') LIKE :dig")
            p["dig"] = f"%{digitos}%"
        onde.append("(" + " OR ".join(pedacos) + ")")
    if so_ativos:
        onde.append("c.situacao = 'ATIVO'")
    filtro = (" WHERE " + " AND ".join(onde)) if onde else ""
    campos = _BASICO + ("," + _COMPLETO if completo else "")
    linhas = s.execute(text(f"""
        SELECT c.id, {campos}
          FROM colaboradores c
          LEFT JOIN cargos cg ON cg.id = c.cargo_id
          LEFT JOIN obras ob ON ob.id = c.obra_id
          {filtro}
         ORDER BY (c.situacao = 'ATIVO') DESC, c.nome
         LIMIT :limite"""), p).mappings().all()
    linhas, cortou = _ate_o_teto(list(linhas), teto)
    pessoas = _linhas(linhas)

    # A OBRA DO PONTO, para todas as pessoas achadas, numa consulta só.
    ponto = _obras_batidas(s, [x["id"] for x in pessoas], de=de, ate=ate)
    for pessoa in pessoas:
        pessoa.pop("id", None)
        if ponto is None:
            pessoa["obra_do_ponto"] = None
            pessoa["aviso_do_ponto"] = (
                "Não consegui consultar as batidas (o módulo do ponto não "
                "respondeu). A obra de cadastro acima continua valendo.")
        else:
            pessoa["obra_do_ponto"] = ponto.get(pessoa["cpf"], [])
    return {"pessoas": pessoas, "quantas": len(pessoas),
            "procurado": termo or "(todos)", "aviso_de_corte": cortou,
            "periodo_do_ponto": _periodo(de, ate),
            "cadastro_completo": completo}


def _periodo(de: Optional[date], ate: Optional[date]) -> str:
    if de and ate:
        return f"{de.isoformat()} a {ate.isoformat()}"
    return f"os últimos {DIAS_PADRAO} dias (padrão)"


def _obras_batidas(s: Session, colaborador_ids: list[int], *,
                   de: Optional[date] = None,
                   ate: Optional[date] = None) -> Optional[dict[str, list]]:
    """Onde cada pessoa BATEU ponto no período, com quantos dias em cada obra.

    ⚑ É ESTA FUNÇÃO QUE SUSTENTA O RATEIO. Ele: *"rateia conforme as obras
    que esse pessoal está trabalhando."* Por isso devolve DIAS por obra, e não
    só "a obra atual": quem passou quinze dias numa e cinco em outra rateia
    75/25, e a última batida sozinha diria 0/100.

    Sem período, olha os últimos `DIAS_PADRAO` dias.
    """
    if not colaborador_ids:
        return {}
    linhas = _opcional(s, f"""
        SELECT c.cpf,
               ob.codigo, ob.nome, ob.cno,
               count(DISTINCT m.data_referencia) AS dias,
               min(m.data_referencia) AS primeiro_dia,
               max(m.data_referencia) AS ultimo_dia
          FROM ponto.marcacoes m
          JOIN colaboradores c ON c.id = m.colaborador_id
          JOIN obras ob ON ob.id = m.obra_id
         WHERE m.colaborador_id = ANY(:ids)
           AND m.data_referencia BETWEEN :de AND :ate
           AND {BATIDA_VALIDA}
         GROUP BY c.cpf, ob.codigo, ob.nome, ob.cno
         ORDER BY c.cpf, count(DISTINCT m.data_referencia) DESC""",
        ids=list(colaborador_ids),
        de=de or (date.today() - timedelta(days=DIAS_PADRAO)),
        ate=ate or date.today())
    if linhas is None:
        return None
    por_cpf: dict[str, list] = {}
    for l in _linhas(linhas):
        por_cpf.setdefault(l.pop("cpf"), []).append(l)
    return por_cpf


# ===========================================================================
# QUEM ESTÁ NA OBRA — o outro lado da mesma pergunta
# ===========================================================================
def pessoas_da_obra(s: Session, obra: str, *, de: Optional[date] = None,
                    ate: Optional[date] = None,
                    limite: int = TETO_DE_LINHAS) -> dict[str, Any]:
    """Quem trabalha nesta obra — pelo cadastro E pelo ponto, lado a lado.

    ⚠️ AS DUAS LISTAS NÃO BATEM, e é por isso que as duas saem. Quem está
    lotado na obra pelo cadastro pode não ter batido nenhum dia lá; e quem
    bateu quinze dias pode estar lotado em outra. Para ratear encargo vale a
    segunda; para saber a lotação formal, a primeira.
    """
    achadas = buscar_obra(s, obra, limite=2)["obras"]
    # o código exato decide sozinho: CREPEFLORESTA1 não é "CREPEFLORESTA1 ou CREPEFLORESTA10"
    exata = [o for o in achadas if (o["codigo"] or "").upper() == (obra or "").strip().upper()]
    if exata:
        achadas = exata[:1]
    if not achadas:
        return {"erro": f"Não achei obra com '{obra}'. Tente o código "
                        f"(ex.: CREPETRIUNFO), parte do nome ou o CNO."}
    if len(achadas) > 1:
        return {"erro": f"'{obra}' achou mais de uma obra. Qual delas?",
                "candidatas": [{"codigo": o["codigo"], "nome": o["nome"]}
                               for o in achadas]}
    alvo = achadas[0]
    teto = max(1, min(limite, TETO_DE_LINHAS))
    p = {"cod": alvo["codigo"], "limite": teto + 1}

    do_cadastro = s.execute(text("""
        SELECT c.nome, c.cpf, cg.nome AS cargo, c.situacao, c.admissao
          FROM colaboradores c
          JOIN obras ob ON ob.id = c.obra_id
          LEFT JOIN cargos cg ON cg.id = c.cargo_id
         WHERE ob.codigo = :cod AND c.situacao = 'ATIVO'
         ORDER BY c.nome
         LIMIT :limite"""), p).mappings().all()

    do_ponto = _opcional(s, f"""
        SELECT c.nome, c.cpf, cg.nome AS cargo,
               count(DISTINCT m.data_referencia) AS dias,
               max(m.data_referencia) AS ultimo_dia
          FROM ponto.marcacoes m
          JOIN colaboradores c ON c.id = m.colaborador_id
          JOIN obras ob ON ob.id = m.obra_id
          LEFT JOIN cargos cg ON cg.id = c.cargo_id
         WHERE ob.codigo = :cod
           AND m.data_referencia BETWEEN :de AND :ate
           AND {BATIDA_VALIDA}
         GROUP BY c.nome, c.cpf, cg.nome
         ORDER BY count(DISTINCT m.data_referencia) DESC, c.nome
         LIMIT :limite""", cod=alvo["codigo"],
        de=de or (date.today() - timedelta(days=DIAS_PADRAO)),
        ate=ate or date.today(), limite=p["limite"])

    cadastro_cortado, corte_cadastro = _ate_o_teto(list(do_cadastro), teto)
    ponto_cortado, corte_ponto = _ate_o_teto(list(do_ponto or []), teto)
    if do_ponto is None:
        ponto_cortado, corte_ponto = [], None

    return {
        "obra": {"codigo": alvo["codigo"], "nome": alvo["nome"],
                 "cno": alvo["cno"], "status": alvo["status"]},
        "periodo_do_ponto": _periodo(de, ate),
        "lotados_no_cadastro": _linhas(cadastro_cortado),
        "bateram_ponto_na_obra": (None if do_ponto is None
                                  else _linhas(ponto_cortado)),
        "aviso": (None if do_ponto is not None else
                  "Não consegui consultar as batidas (o módulo do ponto não "
                  "respondeu). A lista do cadastro acima continua valendo."),
        "aviso_de_corte": corte_cadastro or corte_ponto,
    }


# ===========================================================================
# A SITUAÇÃO DO PESSOAL — dado cru para o operador de IA do DP (31/12/2026)
# ===========================================================================
def situacao_do_pessoal(s: Session, *, obra: str = "", pagina: int = 1,
                        por_pagina: int = 200) -> dict[str, Any]:
    """Cada pessoa ATIVA: etapa do cadastro e desde quando, obra de cadastro, último dia de ponto e onde.

    ⚑ SEM LIMIAR NENHUM, DE PROPÓSITO. O dono, ao ser perguntado quantos dias sem ponto pedem desligamento:
    *"eu não queria precisar tomar decisão (…) isso aí às vezes varia (…) o próprio robô buscar informações,
    entender como é que as coisas estão sendo operacionalizadas"*. Então o balcão entrega o fato — o último dia
    de ponto e os dias desde então — e quem julga é o operador, cruzando com afastamento, férias, e-mail.

    Paginado (e não cortado): o operador percorre todas as páginas; nada some calado.
    """
    por_pagina = max(1, min(int(por_pagina or 200), 500))
    pagina = max(1, int(pagina or 1))
    p: dict[str, Any] = {"lim": por_pagina, "off": (pagina - 1) * por_pagina}
    filtro = ""
    if (obra or "").strip():
        filtro = " AND upper(ob.codigo) = upper(:obra)"
        p["obra"] = obra.strip()
    total = s.execute(text(f"""
        SELECT count(*) FROM colaboradores c LEFT JOIN obras ob ON ob.id = c.obra_id
         WHERE c.situacao = 'ATIVO'{filtro}"""), p).scalar() or 0
    pessoas = s.execute(text(f"""
        SELECT c.id, c.nome, c.cpf, cg.nome AS cargo, c.vinculo, c.admissao, c.etapa,
               ob.codigo AS obra_cadastro,
               (SELECT max(e.criado_em) FROM colaborador_etapas e
                 WHERE e.colaborador_id = c.id AND e.para = c.etapa) AS etapa_desde
          FROM colaboradores c
          LEFT JOIN obras ob ON ob.id = c.obra_id
          LEFT JOIN cargos cg ON cg.id = c.cargo_id
         WHERE c.situacao = 'ATIVO'{filtro}
         ORDER BY c.nome, c.id
         LIMIT :lim OFFSET :off"""), p).mappings().all()
    ids = [r["id"] for r in pessoas]
    ponto: dict[int, dict] = {}
    if ids:
        linhas = _opcional(s, f"""
            SELECT DISTINCT ON (m.colaborador_id) m.colaborador_id, m.data_referencia AS ultimo_ponto,
                   ob.codigo AS obra_do_ultimo_ponto
              FROM ponto.marcacoes m LEFT JOIN obras ob ON ob.id = m.obra_id
             WHERE m.colaborador_id = ANY(:ids) AND {BATIDA_VALIDA}
             ORDER BY m.colaborador_id, m.data_referencia DESC""", ids=ids)
        for l in (linhas or []):
            ponto[l["colaborador_id"]] = dict(l)
        sem_ponto = linhas is None
    else:
        sem_ponto = False
    hoje = date.today()
    saida = []
    for r in pessoas:
        d = dict(r)
        pt = ponto.get(d.pop("id"), {})
        d["ultimo_ponto"] = pt.get("ultimo_ponto")
        d["obra_do_ultimo_ponto"] = pt.get("obra_do_ultimo_ponto")
        d["dias_desde_o_ultimo_ponto"] = (hoje - pt["ultimo_ponto"]).days if pt.get("ultimo_ponto") else None
        saida.append(d)
    return {"pessoas": _linhas(saida), "pagina": pagina, "por_pagina": por_pagina, "total_ativos": total,
            "ultima_pagina": max(1, -(-total // por_pagina)),
            "aviso": ("Não consegui consultar as batidas (o módulo do ponto não respondeu): o último ponto saiu "
                      "vazio para todos, o que NÃO quer dizer que ninguém bateu.") if sem_ponto else None}


# ===========================================================================
# OS AVISOS TRABALHADOS × O PONTO — para reconferir rescisões (31/12/2026)
# ===========================================================================
def avisos_no_ponto(s: Session, *, dias: int = 120) -> dict[str, Any]:
    """Cada desligamento com aviso TRABALHADO (não cancelado) cujo último dia caiu nos últimos `dias` ou ainda vai
    chegar: a opção da redução (gravada ou presumida — em regra, 7 dias), a janela, e as faltas que o ponto conta
    HOJE (inteiras, meias, DSR estimado, os dias da redução) ao lado das faltas que foram ao pedido.

    ⚑ Nasceu de um achado do operador de IA do DP: os 7 dias da redução estavam indo como falta para a rescisão.
    Com o ponto corrigido, esta lista diz em quem o número enviado e o de agora divergem — a lista para pedir à
    contabilidade que refaça o termo. SÓ LEITURA.
    """
    from app.apps.erp.core import dp_analise
    from app.apps.ponto.core import aviso_previo
    dias = max(1, min(int(dias or 120), 400))
    linhas = s.execute(text("""
        SELECT s.id, s.numero, s.situacao, s.colaborador_id, c.nome, c.cpf,
               s.dados->>'reducao_jornada' AS reducao, s.dados->>'aviso_previo' AS aviso,
               COALESCE(NULLIF(s.dados->>'ultimo_dia', ''), CAST(c.ultimo_dia AS text)) AS ultimo,
               s.dados->>'data_saida' AS data_saida, s.dados->>'faltas_a_descontar' AS faltas_enviadas
          FROM dp_solicitacoes s JOIN colaboradores c ON c.id = s.colaborador_id
         WHERE s.tipo = 'DESLIGAMENTO' AND s.situacao NOT IN ('CANCELADA', 'RECUSADA')
           AND s.dados->>'forma_desligamento' = 'AVISO_TRABALHADO'
         ORDER BY s.id DESC""")).mappings().all()
    hoje = date.today()
    saida = []
    for l in linhas:
        info = aviso_previo.periodo(l["reducao"], l["aviso"], l["ultimo"])
        if not info or not info.get("ultimo") or info["ultimo"] < hoje - timedelta(days=dias):
            continue
        f = dp_analise.faltas_no_ponto(int(l["colaborador_id"]), info["ultimo"], hoje)
        enviadas = str(l["faltas_enviadas"] or "").strip()
        item = {"sdp": l["numero"], "situacao_do_pedido": l["situacao"], "nome": l["nome"], "cpf": l["cpf"],
                "opcao": info["tipo"], "opcao_presumida": info["presumida"],
                "aviso": info["aviso"], "ultimo_dia": info["ultimo"], "data_saida": l["data_saida"],
                "janela_dos_7_dias": ([info["janela"][0], info["janela"][1]] if info["tipo"] == "SETE_DIAS" else None),
                "faltas_enviadas": enviadas or None}
        if f.get("disponivel"):
            item.update({"periodo_contado": [f["inicio"], f["fim"]], "faltas_pelo_ponto": f["integrais"],
                         "dias_de_falta": f["dias"], "meias_faltas": f.get("meias", []),
                         "dsr_estimado": f.get("dsr_estimado", 0),
                         "dias_da_reducao_abonados": f.get("reducao_do_aviso", []),
                         "ultimo_dia_ainda_nao_chegou": f.get("parcial_ate_hoje", False)})
            item["diverge_do_enviado"] = bool(enviadas) and enviadas != str(f["integrais"])
        else:
            item["aviso_do_ponto"] = f.get("motivo")
        saida.append(item)
    return {"avisos": _linhas(saida), "quantos": len(saida),
            "divergem": sum(1 for x in saida if x.get("diverge_do_enviado"))}
