# -*- coding: utf-8 -*-
"""
O HISTÓRICO DE PAGAMENTOS — tudo o que a folha já pagou, por pessoa, obra e natureza
(09/12/2026).

O dono: *"Uma coisa que eu preciso é uma com histórico de pagamentos para eu poder
fazer filtro de funcionário, de obra, etc. e poder visualizar tudo que foi pago para
determinada obra, para determinado funcionário, em um determinado período, e qual a
natureza daquele pagamento (…) Se foi folha da contabilidade, se foi alimentação, se
foi transporte, se foi diarista, se foi despesa com colaborador e etc., ou pagamento
avulso, ou gratificado, ou pagamento VSP. A gente não tem esse histórico. (…) o
sidebar tem que funcionar (…) permitir exportação (…) Associar também aquelas
informações básicas de admissão (…) demissão (…) para qual obra aquele pagamento foi
feito, por conta dos rateios (…) poder fazer agrupamentos."*

⚠️ NADA AQUI É NOVO COMO DADO: o histórico já estava guardado, espalhado. A fonte de
"o que foi pago" é o LOG DE ARQUIVOS GERADOS (`folha_arquivo_gerado`, a linha
"analise" de cada geração: competência, período, verbas, quando e quem). E o "para
quem, quanto e em que obra" de cada geração mora em um de três lugares:

  · o FECHAMENTO da verba (`apropriacao` + `apropriacao_linha`) — folha da
    contabilidade e as complementares, alimentação, transporte, diárias e as
    complementares delas. A linha já vem por OBRA (o rateio aplicado);
  · o LOTE da DC (`dc_lote` + `dc_linha`), pela geração;
  · o LOTE guardado no `meta` — pagamento avulso (`pagamento_avulso_lote:<id>`),
    gratificados e pagamento via SP (`gratificados_lote:<id>`).

Geração EXCLUÍDA em Arquivos gerados some daqui também: o log e os lotes saem juntos.

O QUE CONTA COMO PAGO: o que foi GERADO (o arquivo para o banco, ou a SP do via SP).
Se o banco recusou uma linha depois, isso não está no sistema.

CUSTO, contado: 4 leituras do banco por tela (o log do período, os fechamentos do
período, os lotes da DC, os lotes do meta) + 1 do cadastro. Nada vai à internet.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import re
from decimal import Decimal

logger = logging.getLogger("analisesps.historico_pagamentos")

CENTAVO = Decimal("0.01")
ANALISE = "analise"

# A NATUREZA do pagamento — as telas de pagamento da folha, na ordem do menu.
NATUREZAS = [
    ("folha", "Folha da contabilidade"),
    ("folha_complementar", "Folha complementar"),
    ("alimentacao", "Alimentação"),
    ("alimentacao_complementar", "Alimentação complementar"),
    ("transporte", "Transporte"),
    ("transporte_complementar", "Transporte complementar"),
    ("diaria", "Diárias"),
    ("diaria_complementar", "Diárias complementar"),
    ("dc", "Despesas com colaborador"),
    ("avulso", "Pagamento avulso"),
    ("gratificacao", "Gratificados"),
    ("viasp", "Pagamento via SP"),
]
ROTULO_DA_NATUREZA = dict(NATUREZAS)
# As que vêm de LOTE (a geração guarda as linhas); as outras, do fechamento.
DE_LOTE = {"dc", "avulso", "gratificacao", "viasp"}
PERIODOS = {"quinzena": "1ª quinzena", "fim_de_mes": "fim de mês"}

AGRUPAMENTOS = [("", "Sem agrupar"), ("obra", "Obra"), ("colaborador", "Colaborador"),
                ("natureza", "Natureza"), ("competencia", "Competência"),
                ("conta", "Conta"), ("cargo", "Cargo")]

_COMPLEMENTAR_DA_FOLHA = re.compile(r"complementar\d*")
_COMPLEMENTAR_DA_DIARIA = re.compile(r"diaria_c\d+")
_COMPLEMENTAR_DO_AUXILIO = re.compile(r"(alimentacao|transporte)_c\d+")


def natureza_da_verba(verba: str) -> str:
    """PURA. "complementar2" → folha_complementar; "diaria_c1.112…" →
    diaria_complementar; "alimentacao.112…" → alimentacao."""
    base = str(verba or "").strip().lower().split(".", 1)[0]
    if _COMPLEMENTAR_DA_FOLHA.fullmatch(base):
        return "folha_complementar"
    if _COMPLEMENTAR_DA_DIARIA.fullmatch(base):
        return "diaria_complementar"
    achado = _COMPLEMENTAR_DO_AUXILIO.fullmatch(base)
    if achado:
        return f"{achado.group(1)}_complementar"
    return base


def _d(v) -> Decimal:
    try:
        return Decimal(str(v or 0)).quantize(CENTAVO)
    except Exception:  # noqa: BLE001
        return Decimal("0.00")


def _num(ano, mes) -> int:
    return int(ano) * 100 + int(mes)


def periodo_padrao(hoje: dt.date) -> tuple:
    """`((ano, mes) de, (ano, mes) até)`: os três últimos meses, o atual incluído."""
    ano, mes = hoje.year, hoje.month - 2
    while mes < 1:
        ano, mes = ano - 1, mes + 12
    return (ano, mes), (hoje.year, hoje.month)


# ---------------------------------------------------------------------------
# A leitura
# ---------------------------------------------------------------------------
def _geracoes(de: tuple, ate: tuple) -> list:
    from .db import consultar
    return [{"id": i, "ano": a, "mes": m, "tipo": t or "", "verbas": v or "",
             "criado_em": em, "criado_por": por or ""}
            for i, a, m, t, v, em, por in consultar(
                "SELECT id, ano, mes, tipo, verbas, criado_em, criado_por "
                "  FROM analisesps.folha_arquivo_gerado "
                " WHERE destino = ? AND (ano * 100 + mes) BETWEEN ? AND ? "
                " ORDER BY criado_em, id", (ANALISE, _num(*de), _num(*ate)))]


def montar_linhas(geracoes: list, fechamentos: list, lotes_dc: list, lotes_meta: dict,
                  contas: dict) -> list:
    """PURA. Uma linha por pessoa × obra × geração.

    `fechamentos`: `[(ano, mes, tipo, verba, cpf, nome, obra, dias, valor, origem)]`;
    `lotes_dc`: `[(analise_id, cpf, nome, obra, conta, tipo_despesa, valor)]`;
    `lotes_meta`: `{analise_id: lote}` (avulso, gratificados, via SP)."""
    from . import folha_geracao as geracao
    # O fechamento de uma verba é UM (gerar de novo refaz o mesmo): a geração
    # mais antiga dá o "pago em", como na complementar (`pagamentos_feitos`).
    primeira: dict = {}
    for g in geracoes:
        for verba in g["verbas"].split("+"):
            verba = verba.strip().lower()
            if verba and natureza_da_verba(verba) not in DE_LOTE:
                primeira.setdefault((g["ano"], g["mes"], g["tipo"], verba), g)
    saida = []

    def linha(g, verba, cpf, nome, obra, conta, dias, valor, origem="", detalhe=""):
        natureza = natureza_da_verba(verba)
        obra = str(obra or "").strip().upper()
        saida.append({
            "pago_em": g["criado_em"], "pago_por": g["criado_por"], "geracao": g["id"],
            "ano": int(g["ano"]), "mes": int(g["mes"]),
            "competencia": f"{int(g['mes']):02d}/{int(g['ano'])}",
            "competencia_chave": f"{int(g['ano'])}-{int(g['mes']):02d}",
            "periodo": g["tipo"], "rotulo_periodo": PERIODOS.get(g["tipo"], g["tipo"] or "mês"),
            "verba": verba, "rotulo_verba": geracao.rotulo_da_verba(verba),
            "natureza": natureza,
            "rotulo_natureza": ROTULO_DA_NATUREZA.get(natureza, geracao.rotulo_da_verba(verba)),
            "cpf": "".join(c for c in str(cpf or "") if c.isdigit()),
            "nome": str(nome or "").strip(), "obra": obra,
            "conta": str(conta or "").strip() or contas.get(obra, ""),
            "dias": dias or 0, "valor": _d(valor), "origem": origem or "",
            "detalhe": detalhe or "",
            # o cadastro entra em `ler`; aqui, vazio
            "cargo": "", "contrato": "", "admissao": None, "inicio": None,
            "desligamento": None, "situacao": ""})

    for ano, mes, tipo, verba, cpf, nome, obra, dias, valor, origem in fechamentos:
        g = primeira.get((ano, mes, tipo or "", str(verba or "").lower()))
        if g is not None:
            linha(g, str(verba).lower(), cpf, nome, obra, "", dias, valor, origem)
    por_id = {g["id"]: g for g in geracoes}
    for analise_id, cpf, nome, obra, conta, tipo_despesa, valor in lotes_dc:
        g = por_id.get(analise_id)
        if g is not None:
            linha(g, "dc", cpf, nome, obra, conta, 0, valor, "dc", tipo_despesa)
    for analise_id, lote in lotes_meta.items():
        g = por_id.get(analise_id)
        if g is None:
            continue
        verba = next((v.strip().lower() for v in g["verbas"].split("+")
                      if natureza_da_verba(v) in ("avulso", "gratificacao", "viasp")), "")
        if not verba:
            continue
        detalhe = lote.get("tipo_despesa") or lote.get("descricao") or ""
        for l in lote.get("linhas") or []:
            linha(g, verba, l.get("cpf"), l.get("nome"), l.get("obra"), l.get("conta"),
                  0, l.get("valor"), natureza_da_verba(verba), detalhe)
    return saida


def ler(de: tuple, ate: tuple) -> list:
    """As linhas pagas com competência de `de` a `ate` (inclusive), com o cadastro."""
    from . import colaboradores
    from .db import consultar
    from .folha_pagamento import conta_por_obra
    geracoes = _geracoes(de, ate)
    if not geracoes:
        return []
    fechamentos = consultar(
        "SELECT a.ano, a.mes, a.tipo, a.verba, l.cpf, l.nome, l.obra, l.dias, l.valor, "
        "       coalesce(l.origem, '') "
        "  FROM analisesps.apropriacao a "
        "  JOIN analisesps.apropriacao_linha l ON l.apropriacao_id = a.id "
        " WHERE (a.ano * 100 + a.mes) BETWEEN ? AND ?", (_num(*de), _num(*ate)))
    ids = [g["id"] for g in geracoes]
    marcas = ", ".join("?" for _ in ids)
    try:
        lotes_dc = consultar(
            "SELECT dl.analise_id, l.cpf, l.nome, l.obra, l.conta, l.tipo_despesa, l.valor "
            "  FROM analisesps.dc_lote dl JOIN analisesps.dc_linha l ON l.lote_id = dl.id "
            f" WHERE dl.analise_id IN ({marcas})", tuple(ids))
    except Exception:  # noqa: BLE001 — sem a migração 047, sem DC no histórico
        logger.exception("Histórico de pagamentos: não li os lotes da DC")
        lotes_dc = []
    chaves = {f"pagamento_avulso_lote:{i}": i for i in ids}
    chaves.update({f"gratificados_lote:{i}": i for i in ids})
    lotes_meta = {}
    nomes = list(chaves)
    for chave, valor in consultar(
            "SELECT chave, valor FROM analisesps.meta WHERE chave IN ("
            + ", ".join("?" for _ in nomes) + ")", tuple(nomes)):
        try:
            lotes_meta[chaves[chave]] = json.loads(valor) if valor else {}
        except Exception:  # noqa: BLE001 — um lote ilegível não derruba o histórico
            logger.warning("Histórico de pagamentos: lote ilegível em %s", chave)
    try:
        contas = conta_por_obra()
    except Exception:  # noqa: BLE001
        contas = {}
    linhas = montar_linhas(geracoes, fechamentos, lotes_dc, lotes_meta, contas)
    try:
        cadastros = colaboradores.resumos_cadastrais()
    except Exception:  # noqa: BLE001 — o cadastro ao lado do nome é um extra
        logger.exception("Histórico de pagamentos: não li o cadastro")
        cadastros = {}
    for l in linhas:
        c = cadastros.get(l["cpf"]) or {}
        l.update({"cargo": c.get("cargo") or "", "contrato": c.get("contrato") or "",
                  "admissao": c.get("admissao"), "inicio": c.get("inicio"),
                  "desligamento": c.get("saida"),
                  "situacao": "desligado" if c.get("saida") else ("ativo" if c else "fora do cadastro")})
    linhas.sort(key=lambda l: (l["pago_em"] or dt.datetime.min, l["nome"]), reverse=True)
    return linhas


# ---------------------------------------------------------------------------
# Os filtros da lateral, os totais e os grupos
# ---------------------------------------------------------------------------
FILTROS = [  # (chave na URL, campo da linha, título na lateral)
    ("natureza", "rotulo_natureza", "Natureza"),
    ("obra", "obra", "Obra"),
    ("colaborador", "nome", "Colaborador"),
    ("competencia", "competencia", "Competência"),
    ("periodo", "rotulo_periodo", "Período"),
    ("conta", "conta", "Conta"),
    ("cargo", "cargo", "Cargo"),
    ("situacao", "situacao", "Situação no cadastro"),
]


def filtrar(linhas: list, args) -> dict:
    """PURA (fora o `args`). A lista filtrada e as opções de cada bloco da lateral,
    com a contagem de cada opção."""
    from .folha_lista import marcados
    busca = " ".join((args.get("q") or "").split())
    alvo, digitos = busca.lower(), "".join(c for c in busca if c.isdigit())
    escolhas = {chave: marcados(args, chave) for chave, _, _ in FILTROS}
    lista = []
    for l in linhas:
        if busca and not (alvo in l["nome"].lower() or (digitos and digitos in l["cpf"])
                          or alvo in l["obra"].lower()):
            continue
        if any(vals and (l[campo] or "(vazio)") not in vals
               for (chave, campo, _), vals in zip(FILTROS, escolhas.values())):
            continue
        lista.append(l)
    opcoes = {}
    for chave, campo, _ in FILTROS:
        contagem: dict = {}
        for l in linhas:
            v = l[campo] or "(vazio)"
            contagem[v] = contagem.get(v, 0) + 1
        ordem = (sorted(contagem, reverse=True) if chave == "competencia"
                 else [r for _, r in NATUREZAS if r in contagem]
                 + sorted(v for v in contagem if v not in ROTULO_DA_NATUREZA.values())
                 if chave == "natureza" else sorted(contagem))
        opcoes[chave] = [(v, f"{v} ({contagem[v]})") for v in ordem]
    return {"linhas": lista, "filtros": {"q": busca, **escolhas},
            "filtrando": bool(busca or any(escolhas.values())), "opcoes": opcoes}


def totais(linhas: list) -> dict:
    total = sum((l["valor"] for l in linhas), Decimal("0.00"))
    por_natureza: dict = {}
    for l in linhas:
        n = por_natureza.setdefault(l["natureza"], {"natureza": l["natureza"],
                                                    "rotulo": l["rotulo_natureza"],
                                                    "total": Decimal("0.00"), "linhas": 0})
        n["total"] += l["valor"]
        n["linhas"] += 1
    ordem = [k for k, _ in NATUREZAS]
    return {"total": total, "linhas": len(linhas),
            "pessoas": len({l["cpf"] or l["nome"] for l in linhas}),
            "obras": len({l["obra"] for l in linhas if l["obra"]}),
            "por_natureza": sorted(por_natureza.values(), key=lambda n: (
                ordem.index(n["natureza"]) if n["natureza"] in ordem else 99, n["rotulo"]))}


def _rotulo(l: dict, campo: str) -> str:
    if campo == "colaborador":
        return l["nome"] or l["cpf"] or "(sem nome)"
    if campo == "natureza":
        return l["rotulo_natureza"]
    return str(l.get(campo) or "").strip() or f"(sem {campo})"


def agrupar(linhas: list, campo: str) -> list:
    """PURA. `[{rotulo, linhas, total, pessoas}]` — os grupos do maior total para o
    menor (a competência, da mais nova para a mais antiga). Sem campo, um grupo só."""
    if not campo:
        return [{"rotulo": "", "linhas": linhas,
                 "total": sum((l["valor"] for l in linhas), Decimal("0.00")),
                 "pessoas": len({l["cpf"] or l["nome"] for l in linhas})}]
    grupos: dict = {}
    for l in linhas:
        grupos.setdefault(_rotulo(l, campo), []).append(l)
    saida = [{"rotulo": r, "linhas": ls,
              "total": sum((l["valor"] for l in ls), Decimal("0.00")),
              "pessoas": len({l["cpf"] or l["nome"] for l in ls})}
             for r, ls in grupos.items()]
    if campo == "competencia":
        return sorted(saida, key=lambda g: g["linhas"][0]["competencia_chave"], reverse=True)
    return sorted(saida, key=lambda g: (-g["total"], g["rotulo"]))


# ---------------------------------------------------------------------------
# A exportação
# ---------------------------------------------------------------------------
COLUNAS_DO_EXCEL = [
    ("Pago em", 17), ("Competência", 11), ("Período", 12), ("Natureza", 24),
    ("Verba", 26), ("Colaborador", 36), ("CPF", 15), ("Cargo", 24), ("Tipo de contrato", 18),
    ("Admissão", 11), ("Início", 11), ("Desligamento", 13), ("Obra", 22), ("Conta", 12),
    ("Dias", 7), ("Valor", 13), ("Origem", 10), ("Tipo de despesa / descrição", 30),
    ("Gerado por", 18)]


MAXIMO_NO_EXCEL = 60_000


def planilha(linhas: list, agrupamento: str = "", titulo: str = "") -> bytes:
    """O Excel: "Pagamentos" (uma linha por pagamento, com os filtros da tela) e
    "Resumo" (os grupos escolhidos na tela, ou por natureza).

    ⚠️ EM MODO DE ESCRITA CORRIDA (`write_only`): a linha vai para o arquivo e sai da
    memória. Um ano inteiro são dezenas de milhares de linhas, e o modo normal guarda
    todas as células de uma vez — o caminho do estouro de julho (CONTEXTO.md §9)."""
    import io

    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.styles import Font, PatternFill

    from .folha_rateio import cpf_bonito

    if len(linhas) > MAXIMO_NO_EXCEL:
        raise ValueError(f"são {len(linhas)} linhas — acima de {MAXIMO_NO_EXCEL} por arquivo. "
                         "Filtre pela lateral ou diminua o período.")
    wb = Workbook(write_only=True)

    def cab(ws, textos):
        saida = []
        for t in textos:
            c = WriteOnlyCell(ws, value=t)
            c.font = Font(bold=True, color="FFFFFF")
            c.fill = PatternFill("solid", fgColor="1F4E79")
            saida.append(c)
        ws.append(saida)

    def celula(ws, valor, formato=None, negrito=False):
        c = WriteOnlyCell(ws, value=valor)
        if formato:
            c.number_format = formato
        if negrito:
            c.font = Font(bold=True)
        return c

    def data(v):
        return v.date() if isinstance(v, dt.datetime) else v

    ws = wb.create_sheet("Pagamentos")
    for i, (_, largura) in enumerate(COLUNAS_DO_EXCEL, start=1):
        from openpyxl.utils import get_column_letter
        ws.column_dimensions[get_column_letter(i)].width = largura
    ws.freeze_panes = "A4"
    ws.append([celula(ws, titulo or "Histórico de pagamentos", negrito=True)])
    ws.append([])
    cab(ws, [c for c, _ in COLUNAS_DO_EXCEL])
    for l in linhas:
        pago = l["pago_em"].replace(tzinfo=None) if isinstance(l["pago_em"], dt.datetime) else l["pago_em"]
        ws.append([
            celula(ws, pago, "DD/MM/YYYY HH:MM"), l["competencia"], l["rotulo_periodo"],
            l["rotulo_natureza"], l["rotulo_verba"], l["nome"],
            cpf_bonito(l["cpf"]) if l["cpf"] else "", l.get("cargo") or "",
            l.get("contrato") or "",
            celula(ws, data(l.get("admissao")), "DD/MM/YYYY"),
            celula(ws, data(l.get("inicio")), "DD/MM/YYYY"),
            celula(ws, data(l.get("desligamento")), "DD/MM/YYYY"),
            l["obra"], l["conta"], l["dias"] or None,
            celula(ws, float(l["valor"]), "#,##0.00"), l["origem"], l["detalhe"], l["pago_por"]])
    total = sum((l["valor"] for l in linhas), Decimal("0.00"))
    ws.append([])
    ws.append([celula(ws, "Total", negrito=True)] + [""] * 14
              + [celula(ws, float(total), "#,##0.00", negrito=True)])

    resumo = wb.create_sheet("Resumo")
    campo = agrupamento or "natureza"
    rotulo_do_campo = dict(AGRUPAMENTOS).get(campo, campo)
    for letra, largura in zip("ABCD", (40, 10, 10, 15)):
        resumo.column_dimensions[letra].width = largura
    resumo.append([celula(resumo, f"Resumo por {rotulo_do_campo.lower()}", negrito=True)])
    resumo.append([])
    cab(resumo, [rotulo_do_campo, "Pessoas", "Linhas", "Total"])
    for g in agrupar(linhas, campo):
        resumo.append([g["rotulo"], g["pessoas"], len(g["linhas"]),
                       celula(resumo, float(g["total"]), "#,##0.00")])
    resumo.append([celula(resumo, "Total", negrito=True), "", len(linhas),
                   celula(resumo, float(total), "#,##0.00", negrito=True)])
    saida = io.BytesIO()
    wb.save(saida)
    return saida.getvalue()
