"""
CONSULTAS PARA O OPERADOR DE IA DO FINANCEIRO (31/12/2026). SÓ LEITURA.

O briefing do operador pediu telas de consulta para a análise profunda das SPs.
Antes de criar, conferido o que já existia:
- SPs em aberto com anexo e card → JÁ EXISTE: Solicitações filtradas por "Pagar"
  (o número abre o card, os ícones abrem os anexos) e a exportação CSV, que passou
  a trazer as colunas "Card" e "Anexos" no fim;
- totais por obra, tipo e credor → o Relatório soma, mas só "tudo / semana / mês";
- o que FALTAVA, e mora aqui: o histórico MÊS A MÊS (por credor, por obra, por
  tipo de despesa) — "valores e frequência dos últimos meses" — e o ÚLTIMO
  LANÇAMENTO POR OBRA, que diz se a obra está ativa, parada ou terminou.

O mês de cada SP é o do PAGAMENTO, ou do VENCIMENTO enquanto não foi paga — o mês
em que o dinheiro sai (ou vai sair). Canceladas ficam de fora. O recorte de quem
está logado (conta, portal) vale aqui como nas outras telas: a base é
`consultas._condicoes({})`.
"""
from __future__ import annotations

import datetime as dt
from decimal import Decimal

COLUNA_POR = {"credor": "credor", "obra": "centro_custo", "tipo": "tipo_despesa"}
ROTULO_POR = {"credor": "Credor", "obra": "Obra (centro de custo)", "tipo": "Tipo de despesa"}
MES_DA_SP = "date_trunc('month', coalesce(data_pagamento_d, vencimento_d))::date"
TETO_DE_MESES = 36


def _base() -> tuple[list, list]:
    from .consultas import SEM_CANCELADAS, _condicoes
    onde, params = _condicoes({})
    onde = list(onde) + [SEM_CANCELADAS, "coalesce(data_pagamento_d, vencimento_d) IS NOT NULL"]
    return onde, list(params)


def _normal(coluna: str) -> str:
    """A coluna sem acento e minúscula — para "joao" achar "JOÃO" (uma coluna
    curta só; a busca livre usa a coluna guardada, `busca_norm`)."""
    from .consultas import _COM_ACENTO, _SEM_ACENTO
    return f"lower(translate(coalesce({coluna},''), '{_COM_ACENTO}', '{_SEM_ACENTO}'))"


def _inicio(meses: int) -> dt.date:
    hoje = dt.date.today().replace(day=1)
    ano, mes = hoje.year, hoje.month - (max(1, min(meses, TETO_DE_MESES)) - 1)
    while mes <= 0:
        mes += 12
        ano -= 1
    return dt.date(ano, mes, 1)


def historico(por: str, termo: str = "", meses: int = 12, limite: int = 30) -> dict:
    """Sem termo: o ranking do período (quantas SPs, quanto, em quantos meses,
    última). Com termo: mês a mês de cada nome que casa (até 10)."""
    from .consultas import normalizar_busca
    from .db import consultar
    por = por if por in COLUNA_POR else "credor"
    coluna = COLUNA_POR[por]
    meses = max(1, min(int(meses or 12), TETO_DE_MESES))
    desde = _inicio(meses)
    onde, params = _base()
    onde.append(f"{MES_DA_SP} >= ?")
    params.append(desde)
    termo_limpo = normalizar_busca(termo)
    if termo_limpo:
        onde.append(f"{_normal(coluna)} LIKE ?")
        params.append(f"%{termo_limpo}%")
    where = " WHERE " + " AND ".join(onde)
    nome = f"coalesce(nullif(trim({coluna}),''),'(vazio)')"
    ranking = consultar(
        f"SELECT {nome}, count(*), coalesce(sum(valor_num),0), "
        f"       count(DISTINCT {MES_DA_SP}), max(coalesce(data_pagamento_d, vencimento_d)), "
        "       count(*) FILTER (WHERE lower(trim(coalesce(status_pgt,''))) = 'pagar') "
        f"  FROM analisesps.sps{where} GROUP BY 1 ORDER BY 3 DESC LIMIT ?",
        tuple(params) + (max(1, min(int(limite or 30), 200)),))
    saida = {"por": por, "rotulo": ROTULO_POR[por], "termo": termo or "", "meses": meses,
             "desde": desde,
             "ranking": [{"nome": n, "sps": q, "total": t, "meses_com_sp": m,
                          "ultima": u, "em_aberto": a} for n, q, t, m, u, a in ranking],
             "series": []}
    if termo_limpo:
        nomes = [r["nome"] for r in saida["ranking"][:10]]
        if nomes:
            linhas = consultar(
                f"SELECT {nome}, {MES_DA_SP}, count(*), coalesce(sum(valor_num),0) "
                f"  FROM analisesps.sps{where} AND {nome} IN ({','.join(['?'] * len(nomes))}) "
                " GROUP BY 1, 2 ORDER BY 1, 2", tuple(params) + tuple(nomes))
            por_nome: dict = {}
            for n, mes, q, t in linhas:
                por_nome.setdefault(n, {})[mes] = (q, t)
            todos_os_meses = []
            m = desde
            while m <= dt.date.today():
                todos_os_meses.append(m)
                m = (m.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
            saida["meses_da_serie"] = todos_os_meses
            saida["series"] = [{"nome": n, "por_mes": [
                {"mes": mm, "sps": por_nome[n].get(mm, (0, 0))[0],
                 "total": por_nome[n].get(mm, (0, Decimal("0")))[1]} for mm in todos_os_meses]}
                for n in nomes if n in por_nome]
    return saida


def ultimo_por_obra(limite: int = 300) -> dict:
    """Cada obra (centro de custo): a última SP pedida, o último vencimento, o
    último pagamento, e quanto entrou nos últimos 30 e 90 dias."""
    from .consultas import SEM_CANCELADAS, _condicoes
    from .db import consultar
    onde, params = _condicoes({})
    onde = list(onde) + [SEM_CANCELADAS]
    where = " WHERE " + " AND ".join(onde)
    hoje = dt.date.today()
    nome = "coalesce(nullif(trim(centro_custo),''),'(vazio)')"
    linhas = consultar(
        f"SELECT {nome}, count(*), max(solicitacao_d), max(vencimento_d), max(data_pagamento_d), "
        "       count(*) FILTER (WHERE solicitacao_d >= ?), "
        "       count(*) FILTER (WHERE solicitacao_d >= ?), "
        "       coalesce(sum(valor_num) FILTER (WHERE solicitacao_d >= ?), 0), "
        "       count(*) FILTER (WHERE lower(trim(coalesce(status_pgt,''))) = 'pagar') "
        f"  FROM analisesps.sps{where} GROUP BY 1 "
        " ORDER BY max(coalesce(solicitacao_d, vencimento_d)) DESC NULLS LAST LIMIT ?",
        (hoje - dt.timedelta(days=30), hoje - dt.timedelta(days=90),
         hoje - dt.timedelta(days=90)) + tuple(params) + (max(1, min(limite, 1000)),))
    obras = []
    for n, total, ult_sol, ult_venc, ult_pg, em30, em90, valor90, abertas in linhas:
        dias = (hoje - ult_sol).days if ult_sol else None
        obras.append({"obra": n, "sps": total, "ultima_solicitacao": ult_sol,
                      "ultimo_vencimento": ult_venc, "ultimo_pagamento": ult_pg,
                      "dias_desde_a_ultima": dias, "sps_30_dias": em30, "sps_90_dias": em90,
                      "valor_90_dias": valor90, "em_aberto": abertas})
    return {"hoje": hoje, "obras": obras}
