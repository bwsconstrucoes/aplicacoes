"""A lista de Solicitações, filtrada e somada NO SERVIDOR, sobre a base inteira.

Pedido do dono em 16/12/2026, depois de comparar com o Análise de SPs: *"eu
gostaria que ficasse o mais parecido com as solicitações, porque já estou
habituado"*. O item que ele aceitou primeiro não era de aparência, era de
número: a tela antiga trazia 500 títulos e filtrava obra, credor, forma e conta
SÓ sobre o que tinha trazido. Com mais de 500 em aberto, filtrar uma obra podia
mostrar parte dela — com um total que parecia o total.

COMO FICOU, e o custo dito em voz alta:

1. Uma consulta MAGRA (só as colunas que filtram e somam) sobre o recorte de
   Status Pgt e o escopo de quem olha.
2. Cinco consultas em lote sobre os mesmos ids — parcelas, rateios, pagamentos,
   lotes abertos e boletos repetidos. Nenhuma é por título.
3. Filtros, contagens de cada caixinha, somas e ordem em memória, sobre essas
   linhas magras.
4. Só os 200 da página viram objeto completo (o mesmo `_serializar` de antes).

São 7 idas ao banco por clique, qualquer que seja o tamanho da base. O que
cresce com a base é o tamanho de cada resposta: o recorte padrão ("Pagar") é
de centenas; escolher "Pago" traz o histórico inteiro e fica mais pesado — é o
preço de o número ser o de verdade.

Os NOMES são os do Análise de SPs, de propósito: Status Pgt (Pagar, Pago
Parcial, Pago, Cancelado) e Status Agend (Agendar, Agendado). A fase de
aprovação do ERP, que lá não existia, vira "Em aprovação" no Status Pgt e
ganha a coluna "Autorização" com o detalhe.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Fornecedor, Obra, Projeto, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    Lote, LoteItem, Pagamento, Parcela, Rateio, StatusTitulo, Titulo,
)

POR_PAGINA = 200

S = StatusTitulo
STATUS_PGT: dict[str, set] = {
    "PAGAR": {S.APROVADO},
    "PAGO_PARCIAL": {S.PAGO_PARCIAL},
    "PAGO": {S.PAGO},
    "CANCELADO": {S.CANCELADO, S.ESTORNADO},
    "EM_APROVACAO": {S.RASCUNHO, S.EM_ANALISE, S.AGUARDANDO_AVAL, S.DEVOLVIDO,
                     S.AGUARDANDO_APROVACAO, S.BLOQUEADO},
}
ROTULO_PGT = {"PAGAR": "Pagar", "PAGO_PARCIAL": "Pago Parcial", "PAGO": "Pago",
              "CANCELADO": "Cancelado", "EM_APROVACAO": "Em aprovação"}
# O que a tela abre mostrando: o que falta pagar — a base de pagamentos, como
# no Análise. O parcial entra porque ainda tem parcela a pagar.
PADRAO_PGT = ["PAGAR", "PAGO_PARCIAL"]

ROTULO_AUTORIZACAO = {
    "RASCUNHO": "Rascunho", "EM_ANALISE": "Em análise", "AGUARDANDO_AVAL": "Aguardando aval",
    "DEVOLVIDO": "Devolvido", "AGUARDANDO_APROVACAO": "Aguardando autorização",
    "BLOQUEADO": "Bloqueado", "APROVADO": "Liberado", "PAGO_PARCIAL": "Liberado",
    "PAGO": "Liberado", "CANCELADO": "Cancelado", "ESTORNADO": "Estornado",
}

# Risco: uma crítica de peso (15) já acende o selo. Abaixo disso são alertas
# miúdos que o aprovador já viu — acender por eles faria o selo virar ruído.
RISCO_A_PARTIR_DE = 15

# Tipos que normalmente vêm com nota. Folha, tributo, concessionária, fundo
# fixo, adiantamento, reembolso, financiamento e exceção não acusam "Sem NF" —
# o Análise fazia a mesma exceção para salário, férias, rescisão e BeeVale.
TIPOS_COM_NOTA = {"T1_MATERIAL_NFE", "T2_SERVICO_NFSE", "T3_FRETE_CTE",
                  "T4_LOCACAO", "T5_EMPREITEIRO"}

SITUACOES = {
    "pendencias": "Pendências (a pagar)",
    "risco": "Risco (análise automática)",
    "cadastro_incompleto": "Cadastro incompleto",
    "boleto_invalido": "Boleto sem linha digitável",
    "boleto_duplicado": "Boleto duplicado",
}

# Campos de lista (caixinhas) que a tela manda, e como cada um se lê na linha.
FACETAS = ("status_pgt", "autorizacao", "agend", "forma", "contacc", "tipo", "obra",
           "projeto", "credor", "solic", "lote", "dedut")


def _txt(v) -> str:
    return v.value if hasattr(v, "value") else ("" if v is None else str(v))


def _grupo_pgt(status) -> str:
    st = _txt(status)
    for chave, conj in STATUS_PGT.items():
        if st in {x.value for x in conj}:
            return chave
    return "EM_APROVACAO"


def _universo(s: Session, usuario: Optional[Usuario], status_pgt: list[str]):
    """A consulta base: o recorte de Status Pgt e o escopo de quem olha."""
    from app.apps.erp.core.titulos.service import consulta_de_titulos
    status = sorted({st.value for g in (status_pgt or []) for st in STATUS_PGT.get(g, ())})
    return consulta_de_titulos(s, status=status or None, usuario=usuario)


def linhas_magras(s: Session, usuario: Optional[Usuario], status_pgt: list[str],
                  hoje: Optional[date] = None) -> list[dict[str, Any]]:
    """Uma linha leve por título do recorte, com tudo que filtra, soma e ordena."""
    hoje = hoje or date.today()
    base = _universo(s, usuario, status_pgt)
    ids = base.with_only_columns(Titulo.id).order_by(None).subquery()

    linhas: dict[int, dict[str, Any]] = {}
    for r in s.execute(
            select(Titulo.id, Titulo.numero_sp, Titulo.ref_pipefy, Titulo.status,
                   Titulo.valor_liquido, Titulo.forma_pagamento, Titulo.tipo,
                   Titulo.fornecedor_id, Fornecedor.razao_social, Fornecedor.cnpj_cpf,
                   Categoria.codigo, Categoria.descricao.label("cat_desc"), Titulo.dedutibilidade,
                   Titulo.solicitante_id, Titulo.score_risco, Titulo.descricao,
                   Titulo.notas_fiscais, Titulo.fornecedor_conta_id, Titulo.competencia)
            .join(ids, ids.c.id == Titulo.id)
            .join(Fornecedor, Fornecedor.id == Titulo.fornecedor_id)
            .join(Categoria, Categoria.id == Titulo.categoria_id)):
        linhas[r.id] = {
            "id": r.id, "numero_sp": r.numero_sp, "ref": r.ref_pipefy or "",
            "status": _txt(r.status), "status_pgt": _grupo_pgt(r.status),
            "valor": float(r.valor_liquido or 0), "forma": _txt(r.forma_pagamento),
            "tipo_titulo": _txt(r.tipo), "credor_id": r.fornecedor_id,
            "credor": r.razao_social or "", "cpf_cnpj": r.cnpj_cpf or "",
            "tipo": f"{r.codigo} · {r.cat_desc}", "dedut": _txt(r.dedutibilidade) or "PENDENTE",
            "solic_id": r.solicitante_id, "risco": int(r.score_risco or 0),
            "descricao": r.descricao or "", "nf": ", ".join(r.notas_fiscais or []),
            "tem_conta_credor": bool(r.fornecedor_conta_id),
            "competencia": r.competencia.isoformat() if r.competencia else None,
            # preenchidos abaixo
            "vencimento": None, "a_pagar": 0.0, "parcelas_status": set(), "linhas": [],
            "obras": [], "obra_ids": [], "contas_obra": set(), "projetos": set(),
            "pago_em": None, "conta_pg": None, "lote_meu": None, "lote_outro": None,
            "lote_conta": None,
        }
    if not linhas:
        return []

    for tid, venc, st, valor, linha in s.execute(
            select(Parcela.titulo_id, Parcela.vencimento, Parcela.status, Parcela.valor,
                   Parcela.linha_digitavel).join(ids, ids.c.id == Parcela.titulo_id)):
        l = linhas.get(tid)
        if l is None:
            continue
        stv = _txt(st)
        l["parcelas_status"].add(stv)
        if venc and (l["vencimento"] is None or venc < l["vencimento"]):
            l["vencimento"] = venc
        if stv in ("ABERTA", "AGENDADA"):
            l["a_pagar"] += float(valor or 0)
            if l["forma"] == "BOLETO":
                l["linhas"].append(linha or "")

    for tid, oid, cod, conta_id, proj in s.execute(
            select(Rateio.titulo_id, Obra.id, Obra.codigo, Obra.conta_bancaria_id, Projeto.codigo)
            .join(ids, ids.c.id == Rateio.titulo_id)
            .join(Obra, Obra.id == Rateio.obra_id)
            .outerjoin(Projeto, Projeto.id == Obra.projeto_id)):
        l = linhas.get(tid)
        if l is None:
            continue
        if cod not in l["obras"]:
            l["obras"].append(cod)
            l["obra_ids"].append(oid)
        if conta_id:
            l["contas_obra"].add(conta_id)
        if proj:
            l["projetos"].add(proj)

    for tid, data_pg, conta_id in s.execute(
            select(Parcela.titulo_id, Pagamento.data_pagamento, Pagamento.conta_bancaria_id)
            .join(Parcela, Parcela.id == Pagamento.parcela_id)
            .join(ids, ids.c.id == Parcela.titulo_id)
            .where(Pagamento.estorna_pagamento_id.is_(None))):
        l = linhas.get(tid)
        if l is not None and (l["pago_em"] is None or data_pg >= l["pago_em"]):
            l["pago_em"], l["conta_pg"] = data_pg, conta_id

    eu = usuario.id if usuario else None
    for tid, dono, conta_id, nome_dono in s.execute(
            select(Parcela.titulo_id, Lote.criado_por, Lote.conta_bancaria_id, Usuario.nome)
            .join(LoteItem, LoteItem.parcela_id == Parcela.id)
            .join(Lote, Lote.id == LoteItem.lote_id)
            .join(Usuario, Usuario.id == Lote.criado_por)
            .join(ids, ids.c.id == Parcela.titulo_id)
            .where(Lote.status == "ABERTO")):
        l = linhas.get(tid)
        if l is None:
            continue
        if dono == eu:
            l["lote_meu"] = True
            if conta_id:
                l["lote_conta"] = conta_id
        else:
            l["lote_outro"] = nome_dono
            if conta_id and not l["lote_conta"]:
                l["lote_conta"] = conta_id

    # Boleto duplicado: a mesma linha digitável em OUTRO título que não foi
    # cancelado. Uma consulta, só sobre as linhas deste recorte.
    todas = {x for l in linhas.values() for x in l["linhas"] if x}
    repetidas: set = set()
    if todas:
        repetidas = set(s.scalars(
            select(Parcela.linha_digitavel)
            .join(Titulo, Titulo.id == Parcela.titulo_id)
            .where(Parcela.linha_digitavel.in_(list(todas)),
                   Titulo.status.not_in([S.CANCELADO, S.ESTORNADO]))
            .group_by(Parcela.linha_digitavel)
            .having(func.count(func.distinct(Parcela.titulo_id)) > 1)).all())

    limpo = risco_sem_transicao(s, list(linhas))
    for tid, r in limpo.items():
        if tid in linhas:
            linhas[tid]["risco"] = r

    contas = {c.id: c.descricao for c in s.scalars(select(ContaBancaria))}
    nomes = {u.id: u.nome for u in s.scalars(select(Usuario).where(
        Usuario.id.in_({l["solic_id"] for l in linhas.values()} or {0})))}

    saida = []
    for l in linhas.values():
        # A CONTA: a que pagou; senão a do lote; senão a da obra — a mesma regra
        # da coluna Conta corrente de antes (`lista_extras`).
        if l["conta_pg"]:
            conta = contas.get(l["conta_pg"], "")
        elif l["lote_conta"]:
            conta = contas.get(l["lote_conta"], "")
        else:
            conta = " + ".join(sorted({contas.get(c, "") for c in l["contas_obra"]} - {""}))
        pgt = l["status_pgt"]
        aberto = pgt in ("PAGAR", "PAGO_PARCIAL")
        if pgt == "PAGO":
            agend = "PAGO"
        elif "AGENDADA" in l["parcelas_status"]:
            agend = "AGENDADO"
        elif aberto:
            agend = "AGENDAR"
        else:
            agend = ""
        venc = l["vencimento"]
        sem_obra = not l["obras"]
        pix_sem_chave = l["forma"] in ("PIX", "TED") and not l["tem_conta_credor"]
        boleto_sem_linha = l["forma"] == "BOLETO" and any(not x for x in l["linhas"])
        boleto_repetido = any(x in repetidas for x in l["linhas"] if x)
        sem_nf = not l["nf"] and l["tipo_titulo"] in TIPOS_COM_NOTA
        saida.append({
            "id": l["id"], "numero_sp": l["numero_sp"], "ref": l["ref"],
            "status": l["status"], "status_pgt": pgt, "agend": agend,
            "autorizacao": l["status"], "valor": l["valor"],
            "a_pagar": round(l["a_pagar"], 2) if aberto else 0.0,
            "forma": l["forma"], "conta": conta or "(sem conta definida)",
            "tipo": l["tipo"], "credor": l["credor"], "credor_id": l["credor_id"],
            "cpf_cnpj": l["cpf_cnpj"], "dedut": l["dedut"],
            "solic": nomes.get(l["solic_id"], "") or "(sem responsável)",
            "obra": " + ".join(l["obras"]) if l["obras"] else "(sem obra)",
            "obras": l["obras"],
            "projeto": " + ".join(sorted(l["projetos"])) or "(sem projeto)",
            "lote": "MEU" if l["lote_meu"] else ("OUTRO" if l["lote_outro"] else "FORA"),
            "vencimento": venc.isoformat() if venc else None,
            "vencido": bool(venc and venc < hoje and aberto),
            "vence_hoje": bool(venc and venc == hoje and aberto),
            "pago_em": l["pago_em"].isoformat() if l["pago_em"] else None,
            "descricao": l["descricao"], "nf": l["nf"], "risco": l["risco"],
            "alerta_risco": l["risco"] >= RISCO_A_PARTIR_DE,
            "sem_obra": sem_obra, "pix_sem_chave": pix_sem_chave,
            "cadastro_incompleto": sem_obra or pix_sem_chave,
            "boleto_invalido": boleto_sem_linha, "boleto_duplicado": boleto_repetido,
            "sem_nf": sem_nf, "em_aprovacao": pgt == "EM_APROVACAO",
        })
    return saida


# ---------------------------------------------------------------------------
# Filtro, contagens, somas e página
# ---------------------------------------------------------------------------
# AS PENDÊNCIAS DE TRANSIÇÃO NÃO SÃO RISCO (17/12/2026). Material lançado sem
# pedido de compra ganha "B1: exige pedido" e "A10: exige documento fiscal",
# 15 pontos cada, enquanto o suprimento não roda no ERP. Elas CONTINUAM
# contando para o bloqueio automático (a regra da análise não mudou), mas o
# selo "Risco" das telas não as conta: senão toda conta de material acendia o
# selo, e o alerta de verdade (duplicidade, conta nova) se perdia no meio.
# O dono, ao decidir migrar o financeiro antes do suprimento, concordou.
CRITICAS_DE_TRANSICAO = {"A10", "B1", "TRANS"}
_PESO_CRITICA = {"ALERTA": 5, "CRITICA": 15, "BLOQUEIA": 40}


def risco_sem_transicao(s: Session, titulo_ids) -> dict[int, int]:
    """O risco de cada título pela ÚLTIMA análise, sem as pendências de
    transição. Uma consulta para todos. Título sem análise fica de fora (a
    tela usa o número guardado no título)."""
    from app.apps.erp.db.models.financeiro import Analise
    ids = [int(i) for i in titulo_ids or []]
    if not ids:
        return {}
    ultima = (select(Analise.titulo_id, func.max(Analise.id).label("aid"))
              .where(Analise.titulo_id.in_(ids)).group_by(Analise.titulo_id).subquery())
    saida: dict[int, int] = {}
    for tid, criticas in s.execute(select(Analise.titulo_id, Analise.criticas)
                                   .join(ultima, ultima.c.aid == Analise.id)):
        soma = sum(_PESO_CRITICA.get((c or {}).get("severidade"), 0) for c in (criticas or [])
                   if (c or {}).get("codigo") not in CRITICAS_DE_TRANSICAO)
        saida[tid] = min(soma, 99)
    return saida


def _termos(busca: str) -> tuple[list[str], list[str]]:
    """Vírgula separa termos que precisam aparecer TODOS (como no Análise);
    "-palavra" tira quem tiver a palavra (como já era no ERP)."""
    dentro, fora = [], []
    for pedaco in (busca or "").lower().split(","):
        palavras = pedaco.split()
        fora += [p[1:] for p in palavras if p.startswith("-") and len(p) > 1]
        resto = " ".join(p for p in palavras if not p.startswith("-"))
        if resto:
            dentro.append(resto)
    return dentro, fora


def _valor_faceta(l: dict, f: str) -> str:
    return {"status_pgt": l["status_pgt"], "autorizacao": l["autorizacao"],
            "agend": l["agend"] or "—", "forma": l["forma"] or "—", "contacc": l["conta"],
            "tipo": l["tipo"], "obra": None, "projeto": l["projeto"], "credor": l["credor"],
            "solic": l["solic"], "lote": l["lote"], "dedut": l["dedut"]}[f]


def _passa_faceta(l: dict, f: str, marcados: set) -> bool:
    if not marcados:
        return True
    if f == "obra":
        return bool(set(l["obras"] or ["(sem obra)"]) & marcados)
    return _valor_faceta(l, f) in marcados


def _passa_resto(l: dict, filtros: dict, hoje: date) -> bool:
    dentro, fora = _termos(filtros.get("busca", ""))
    if dentro or fora:
        alvo = (f"{l['numero_sp']} {l['ref']} {l['credor']} {l['cpf_cnpj']} "
                f"{l['descricao']} {l['nf']} {l['tipo']} {l['obra']}").lower()
        if any(t not in alvo for t in dentro) or any(t in alvo for t in fora):
            return False
    for sit in filtros.get("situacoes") or []:
        ok = {"pendencias": l["status_pgt"] in ("PAGAR", "PAGO_PARCIAL"),
              "risco": l["alerta_risco"], "cadastro_incompleto": l["cadastro_incompleto"],
              "boleto_invalido": l["boleto_invalido"],
              "boleto_duplicado": l["boleto_duplicado"]}.get(sit, True)
        if not ok:
            return False
    v = l["vencimento"]
    if filtros.get("venc_de") and not (v and v >= filtros["venc_de"]):
        return False
    if filtros.get("venc_ate") and not (v and v <= filtros["venc_ate"]):
        return False
    p = l["pago_em"]
    if filtros.get("pg_de") and not (p and p >= filtros["pg_de"]):
        return False
    if filtros.get("pg_ate") and not (p and p <= filtros["pg_ate"]):
        return False
    if filtros.get("vmin") is not None and l["valor"] < filtros["vmin"]:
        return False
    if filtros.get("vmax") is not None and l["valor"] > filtros["vmax"]:
        return False
    if filtros.get("atrasados") and not l["vencido"]:
        return False
    return True


ORDENS = {
    "vencimento": lambda l: (l["vencimento"] or "9999", l["numero_sp"]),
    "valor": lambda l: l["valor"], "credor": lambda l: l["credor"].lower(),
    "numero_sp": lambda l: l["numero_sp"], "obra": lambda l: l["obra"],
    "tipo": lambda l: l["tipo"], "forma": lambda l: l["forma"], "conta": lambda l: l["conta"],
    "pago_em": lambda l: l["pago_em"] or "", "solic": lambda l: l["solic"],
    "status_pgt": lambda l: l["status_pgt"], "agend": lambda l: l["agend"],
    "projeto": lambda l: l["projeto"], "cpf_cnpj": lambda l: l["cpf_cnpj"],
    "nf": lambda l: l["nf"], "risco": lambda l: l["risco"],
    "autorizacao": lambda l: l["autorizacao"],
}


def consultar(s: Session, usuario: Optional[Usuario], filtros: dict, *,
              pagina: int = 1, ordem: str = "vencimento", asc: bool = True,
              hoje: Optional[date] = None, todas: bool = False) -> dict[str, Any]:
    """Filtra, conta, soma e devolve os ids da página pedida. Com `todas`,
    devolve também TODAS as linhas magras do filtro — é o "Relatório do
    filtro", o mesmo filtro da lista sem o corte de 200."""
    hoje = hoje or date.today()
    pgt = filtros.get("status_pgt")
    pgt = PADRAO_PGT if pgt is None else list(pgt)
    todas = linhas_magras(s, usuario, pgt, hoje)
    facetas = {f: set(filtros.get(f) or []) for f in FACETAS if f != "status_pgt"}
    # o Status Pgt já foi aplicado no banco; aqui ele só conta
    marcado_pgt = set(pgt)

    resto = [l for l in todas if _passa_resto(l, filtros, hoje)]

    def passa(l, exceto=None):
        return all(_passa_faceta(l, f, m) for f, m in facetas.items() if f != exceto)

    filtradas = [l for l in resto if passa(l)]

    # AS CONTAGENS DE CADA CAIXINHA valem sobre a base inteira, com todos os
    # OUTROS filtros aplicados — o número ao lado da opção é o que aparece se
    # você marcar ela. O Status Pgt conta à parte, porque o recorte dele é do
    # banco: precisa de uma consulta sem ele.
    contagens: dict[str, dict[str, int]] = {}
    for f in facetas:
        c: dict[str, int] = defaultdict(int)
        for l in resto:
            if not passa(l, exceto=f):
                continue
            if f == "obra":
                for o in (l["obras"] or ["(sem obra)"]):
                    c[o] += 1
            else:
                c[_valor_faceta(l, f)] += 1
        contagens[f] = dict(c)
    contagens["status_pgt"] = contar_status_pgt(s, usuario)

    chave = ORDENS.get(ordem, ORDENS["vencimento"])
    filtradas.sort(key=chave, reverse=not asc)

    total = len(filtradas)
    paginas = max(1, -(-total // POR_PAGINA))
    pagina = min(max(1, int(pagina or 1)), paginas)
    fatia = filtradas[(pagina - 1) * POR_PAGINA: pagina * POR_PAGINA]

    return {
        "todas": filtradas if todas else None,
        "ids": [l["id"] for l in fatia],
        "magras": {l["id"]: l for l in fatia},
        "resumo": resumir(filtradas),
        "contagens": contagens,
        "status_pgt_marcado": sorted(marcado_pgt),
        "pagina": {"pagina": pagina, "paginas": paginas, "total": total,
                   "tamanho": POR_PAGINA, "de": (pagina - 1) * POR_PAGINA + 1 if total else 0,
                   "ate": (pagina - 1) * POR_PAGINA + len(fatia)},
    }


def contar_status_pgt(s: Session, usuario: Optional[Usuario]) -> dict[str, int]:
    """Quantos de cada Status Pgt existem, no escopo de quem olha. Uma
    consulta agrupada — é o número das caixinhas do Status Pgt."""
    base = _universo(s, usuario, [])
    ids = base.with_only_columns(Titulo.id).order_by(None).subquery()
    saida: dict[str, int] = defaultdict(int)
    for st, n in s.execute(select(Titulo.status, func.count())
                           .join(ids, ids.c.id == Titulo.id).group_by(Titulo.status)):
        saida[_grupo_pgt(st)] += n
    return dict(saida)


def resumir(linhas: list[dict]) -> dict[str, Any]:
    """Os quadros de cima e os três de baixo — sobre o filtro inteiro."""
    def soma(f):
        return round(sum(l["valor"] for l in linhas if f(l)), 2)

    abertos = lambda l: l["status_pgt"] in ("PAGAR", "PAGO_PARCIAL")
    agend = {"AGENDAR": 0, "AGENDADO": 0, "PAGO": 0}
    por_conta: dict[str, list] = defaultdict(lambda: [0, 0.0])
    por_forma: dict[str, list] = defaultdict(lambda: [0, 0.0])
    for l in linhas:
        if l["agend"] in agend:
            agend[l["agend"]] += 1
        por_conta[l["conta"]][0] += 1
        por_conta[l["conta"]][1] += l["valor"]
        por_forma[l["forma"] or "—"][0] += 1
        por_forma[l["forma"] or "—"][1] += l["valor"]

    def tabela(m):
        return [{"nome": k, "quantidade": q, "total": round(v, 2)}
                for k, (q, v) in sorted(m.items(), key=lambda x: -x[1][1])]

    return {
        "quantidade": len(linhas), "total": soma(lambda l: True),
        "qtd_pagar": sum(1 for l in linhas if abertos(l)),
        "a_pagar": round(sum(l["a_pagar"] for l in linhas), 2),
        "qtd_atrasado": sum(1 for l in linhas if l["vencido"]),
        "atrasado": soma(lambda l: l["vencido"]),
        "agendamento": agend, "por_conta": tabela(por_conta), "por_forma": tabela(por_forma),
    }


def ler_filtros(args) -> dict[str, Any]:
    """Os filtros da barra de endereço (vários valores por vírgula)."""
    def lista(nome):
        bruto = args.get(nome)
        if bruto is None:
            return None
        return [v for v in str(bruto).split("|") if v != ""]

    def data_(nome):
        v = (args.get(nome) or "").strip()
        try:
            return date.fromisoformat(v) if v else None
        except ValueError:
            return None

    def numero(nome):
        v = (args.get(nome) or "").strip().replace(".", "").replace(",", ".")
        try:
            return float(v) if v else None
        except ValueError:
            return None

    f: dict[str, Any] = {"busca": (args.get("busca") or "").strip(),
                         "situacoes": lista("situacoes") or [],
                         "venc_de": data_("venc_de"), "venc_ate": data_("venc_ate"),
                         "pg_de": data_("pg_de"), "pg_ate": data_("pg_ate"),
                         "vmin": numero("vmin"), "vmax": numero("vmax"),
                         "atrasados": args.get("atrasados") in ("1", "true")}
    for nome in FACETAS:
        f[nome] = lista(nome)
    # sem "status_pgt" na barra = o padrão; "status_pgt=" vazio = todos
    if f["status_pgt"] is not None and not f["status_pgt"]:
        f["status_pgt"] = list(STATUS_PGT)
    # as datas comparam com o texto ISO das linhas
    for k in ("venc_de", "venc_ate", "pg_de", "pg_ate"):
        if f[k]:
            f[k] = f[k].isoformat()
    return f


# ---------------------------------------------------------------------------
# O que a página precisa além da linha: anexos e comprovante (os ícones)
# ---------------------------------------------------------------------------
def anexos_da_pagina(s: Session, ids: list[int]) -> dict[int, dict[str, Any]]:
    """Os ícones de clipe e de recibo do Análise: o anexo do título e o
    comprovante do último pagamento. Duas consultas para a página inteira."""
    from app.apps.erp.db.models.financeiro import Anexo
    if not ids:
        return {}
    saida: dict[int, dict[str, Any]] = {i: {"anexos": [], "comprovante_id": None} for i in ids}
    for aid, tid, nome in s.execute(
            select(Anexo.id, Anexo.entidade_id, Anexo.nome_arquivo)
            .where(Anexo.entidade_tipo == "titulo", Anexo.entidade_id.in_(ids))
            .order_by(Anexo.id)):
        saida[tid]["anexos"].append({"id": aid, "nome": nome})
    for tid, comp in s.execute(
            select(Parcela.titulo_id, Pagamento.comprovante_anexo_id)
            .join(Parcela, Parcela.id == Pagamento.parcela_id)
            .where(Parcela.titulo_id.in_(ids), Pagamento.estorna_pagamento_id.is_(None),
                   Pagamento.comprovante_anexo_id.is_not(None))
            .order_by(Pagamento.data_pagamento)):
        saida[tid]["comprovante_id"] = comp
    # o comprovante também é anexo do título: não repetir no clipe
    for d in saida.values():
        d["anexos"] = [a for a in d["anexos"] if a["id"] != d["comprovante_id"]]
    return saida


# ---------------------------------------------------------------------------
# Ações da barra
# ---------------------------------------------------------------------------
def _titulos_no_escopo(s: Session, usuario: Usuario, titulo_ids: list) -> list[Titulo]:
    from app.apps.erp.core.auth.permissoes import exigir_titulo_no_escopo
    from app.apps.erp.core.comum.auditoria import ErroValidacao
    ids = []
    for i in titulo_ids or []:
        try:
            ids.append(int(i))
        except (TypeError, ValueError):
            continue
    if not ids:
        raise ErroValidacao("Marque ao menos uma SP.")
    for i in ids:
        exigir_titulo_no_escopo(s, usuario, i)
    return [s.get(Titulo, i) for i in dict.fromkeys(ids)]


def agendar(s: Session, usuario: Usuario, titulo_ids: list, agendada: bool) -> dict[str, Any]:
    """Agendado / Desagendar nas Solicitações — vale com ou sem lote.

    SÓ AGENDA O QUE ESTÁ LIBERADO. No Análise havia o "Validar" com senha;
    aqui a autorização é a do próprio ERP: SP aguardando autorização volta
    com o motivo, e as liberadas seguem."""
    from app.apps.erp.core.pagamentos import meu_lote
    parcelas, recusadas = [], []
    for t in _titulos_no_escopo(s, usuario, titulo_ids):
        if agendada and _grupo_pgt(t.status) not in ("PAGAR", "PAGO_PARCIAL"):
            recusadas.append({"sp": t.numero_sp, "erro": "ainda não foi liberada para pagamento"})
            continue
        parcelas += [p.id for p in t.parcelas]
    return {"mudaram": meu_lote.agendar(s, usuario, parcelas, agendada), "recusadas": recusadas}


def marcar_pago(s: Session, usuario: Usuario, titulo_ids: list, conta_id: Any,
                data_pagamento: Any) -> dict[str, Any]:
    """O "Marcar Pago" do Análise: baixa as parcelas em aberto de cada SP
    marcada, na conta e na data escolhidas. Uma SP que não pode (não liberada,
    espelhada do OMIE) volta com o motivo, e as outras seguem."""
    from app.apps.erp.core.comum.auditoria import ErroValidacao
    from app.apps.erp.core.pagamentos import service as svc_pag
    from app.apps.erp.db.models.financeiro import StatusParcela
    if not conta_id:
        raise ErroValidacao("Escolha a conta de onde o dinheiro saiu.")
    try:
        quando = date.fromisoformat(str(data_pagamento))
    except ValueError:
        raise ErroValidacao("Data do pagamento inválida.")
    if quando > date.today():
        raise ErroValidacao("A data do pagamento não pode ser futura.")
    feitos, erros = [], []
    for t in _titulos_no_escopo(s, usuario, titulo_ids):
        abertas = sorted((p for p in t.parcelas
                          if p.status in (StatusParcela.ABERTA, StatusParcela.AGENDADA)),
                         key=lambda p: (p.vencimento, p.numero))
        if not abertas:
            erros.append({"sp": t.numero_sp, "erro": "não tem parcela em aberto"})
            continue
        ponto = s.begin_nested()
        try:
            for p in abertas:
                svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=int(conta_id),
                                            data_pagamento=quando, usuario=usuario)
            ponto.commit()
            feitos.append(t.numero_sp)
        except ErroValidacao as e:
            ponto.rollback()
            erros.append({"sp": t.numero_sp, "erro": str(e)})
    return {"pagas": feitos, "erros": erros}


def codigos(s: Session, usuario: Usuario, titulo_ids: list) -> list[dict[str, Any]]:
    """O "QR / Código" do Análise: a linha digitável do boleto, ou o Pix copia
    e cola com o QR, de cada SP marcada — para pagar no banco sem redigitar."""
    from app.apps.erp.core.titulos.aval import pode_ver_dados_pagamento
    from app.apps.erp.db.models.cadastros import FornecedorConta
    from app.apps.erp.db.models.financeiro import StatusParcela
    ver = pode_ver_dados_pagamento(usuario)
    saida = []
    for t in _titulos_no_escopo(s, usuario, titulo_ids):
        abertas = [p for p in sorted(t.parcelas, key=lambda p: (p.vencimento, p.numero))
                   if p.status in (StatusParcela.ABERTA, StatusParcela.AGENDADA)]
        valor = sum((Decimal(p.valor) for p in abertas), Decimal("0"))
        item: dict[str, Any] = {
            "id": t.id, "numero_sp": t.numero_sp, "credor": t.fornecedor.razao_social,
            "forma": _txt(t.forma_pagamento), "valor": float(valor),
            "vencimento": abertas[0].vencimento.isoformat() if abertas else None,
            "boletos": [], "pix": None, "aviso": None}
        if not ver:
            item["aviso"] = "Seu perfil não vê dados de pagamento."
        elif not abertas:
            item["aviso"] = "Nada em aberto nesta SP."
        elif item["forma"] == "BOLETO":
            item["boletos"] = [{"vencimento": p.vencimento.isoformat(), "valor": float(p.valor),
                                "linha": p.linha_digitavel or ""} for p in abertas]
            if not any(b["linha"] for b in item["boletos"]):
                item["aviso"] = "Boleto sem linha digitável — anexe o boleto ou corrija a SP."
        else:
            conta = s.get(FornecedorConta, t.fornecedor_conta_id) if t.fornecedor_conta_id else None
            if conta is None or not conta.pix_chave:
                item["aviso"] = "Credor sem chave Pix cadastrada (\"Atualizar Pix\")."
            else:
                from app.apps.analisesps import pix_brcode
                try:
                    pix = pix_brcode.gerar_para_tela(conta.pix_chave, f"{valor:.2f}",
                                                     nome=(t.fornecedor.razao_social or "")[:25])
                    item["pix"] = {"chave": conta.pix_chave, "payload": pix["payload"],
                                   "qr": pix["qr"]}
                except ValueError as e:
                    item["aviso"] = str(e)
        saida.append(item)
    return saida
