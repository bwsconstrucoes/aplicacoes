"""A gestão em cima do extrato (21/12/2026) e a taxa da Beevale.

O dono: "Olha a riqueza de informações que a tela de lá [Análise de SPs]
traz (…) Não consigo fazer gestão em cima do extrato." E, no mesmo dia, um
Pix de R$ 3.538,29 à Beevale "sem título" — com SP e baixa no OMIE de
R$ 3.486,00: a Beevale cobra 1,5% por cima.
"""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from io import BytesIO

import pytest
from conftest import como, hoje
from test_baixas_automaticas_banco import _ofx, c  # noqa: F401  (fixture)

from app.apps.erp.core.pagamentos import baixa_automatica
from app.apps.erp.core.pagamentos import conciliacao as conc
from app.apps.erp.core.pagamentos import conciliacao_gestao as g
from app.apps.erp.core.pagamentos import service as svc_pag
from app.apps.erp.db.models.financeiro import Conciliacao, Extrato, Movimentacao

pytestmark = pytest.mark.banco


def _linha(s, conta, valor, historico, dias=0):
    e = Extrato(conta_bancaria_id=conta.id, data_lancamento=hoje() - timedelta(days=dias),
                valor=Decimal(valor), historico=historico,
                hash_linha=f"t|{conta.id}|{valor}|{historico}|{dias}")
    s.add(e)
    s.flush()
    return e


def test_beevale_casa_o_valor_sem_a_taxa_e_lanca_a_taxa(c):  # noqa: F811
    s = c["s"]
    t, p = c["titulo"]("BV1", "3486.00")
    svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    e = _linha(s, c["brad"], "-3538.29",
               "PAGAMENTO PIX-PIX_DEB 31749082000103 Beevale Pagamentos e Beneficios Ltda")
    # antes de conciliar, a linha "sem título" já mostra a pista certa
    lin = [x for x in conc.extrato_detalhado(s, c["brad"].id) if x["extrato_id"] == e.id][0]
    assert lin["estado"] == "SEM_TITULO"
    assert lin["detalhe"]["pistas"][0]["numero_sp"] == "BV1"
    assert lin["detalhe"]["pistas"][0]["beevale"] is True

    r = conc.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r["beevale"] == 1
    assert s.query(Conciliacao).filter_by(extrato_id=e.id).count() == 1
    taxa = s.query(Movimentacao).filter_by(extrato_saida_id=e.id).one()
    assert taxa.tipo == "TARIFA" and Decimal(taxa.valor) == Decimal("52.29")
    lin = [x for x in conc.extrato_detalhado(s, c["brad"].id) if x["extrato_id"] == e.id][0]
    assert lin["estado"] == "CONCILIADO" and abs(lin["detalhe"]["falta"]) < 0.01


def test_linha_que_nao_e_da_beevale_nao_usa_a_taxa(c):  # noqa: F811
    s = c["s"]
    t, p = c["titulo"]("BV2", "3486.00")
    svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    _linha(s, c["brad"], "-3538.29", "PAGAMENTO PIX FULANO DE TAL")
    r = conc.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r["beevale"] == 0 and s.query(Conciliacao).count() == 0


def test_valores_sem_a_taxa():
    assert Decimal("3486.00") in conc.valores_sem_acrescimo_beevale(Decimal("3538.29"))
    assert conc.e_beevale("PIX 31749082000103 BEE-VALE PAGAMENTOS")
    assert not conc.e_beevale("PIX FULANO")


def test_resumo_recorte_observacao_e_procura(c):  # noqa: F811
    s = c["s"]
    t, p = c["titulo"]("GS1", "100")
    svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    baixa_automatica.processar_extrato(
        s, _ofx(("-100.00", "PIX DES: CASA DO CONSTRUTOR LTDA", ""),
                ("-999.00", "PIX DES: FULANO DE TAL", ""),
                ("5000.00", "TED RECEBIDA CLIENTE", "")), c["eu"])
    velha = _linha(s, c["brad"], "-77.00", "PIX ANTIGO SEM SP", dias=200)

    f = g.ler_filtros({"conta_id": str(c["brad"].id)})
    r = g.resumo(s, f)
    assert r["quantidade"] == 4 and r["conciliados"] == 1
    assert r["pendentes"] == 3 and r["sem_titulo"] == 3
    assert r["entradas"] == 5000.0 and r["saidas"] == -1176.0
    assert r["conta"]["saldo"] == pytest.approx(5000 - 1176)
    assert r["conta"]["fora"] == pytest.approx(5000 - 999 - 77)
    assert r["total_da_conta"] == 4

    # o período corta no banco, não na tela
    f2 = g.ler_filtros({"conta_id": str(c["brad"].id),
                        "data_ini": (hoje() - timedelta(days=30)).isoformat()})
    assert g.resumo(s, f2)["quantidade"] == 3
    linhas = conc.extrato_detalhado(s, c["brad"].id, filtros=f2)
    assert velha.id not in {x["extrato_id"] for x in linhas}

    # busca com vírgula = os dois termos; valor com vírgula acha pelo valor
    assert g.resumo(s, g.ler_filtros({"busca": "pix, fulano"}))["quantidade"] == 1
    assert g.resumo(s, g.ler_filtros({"busca": "999,00"}))["quantidade"] == 1
    assert g.resumo(s, g.ler_filtros({"sentido": "E"}))["quantidade"] == 1
    assert g.resumo(s, g.ler_filtros({"valor_ini": "100,00", "valor_fim": "1.000,00"}))["quantidade"] == 2

    # observação: grava, conta, apaga
    g.anotar(s, velha.id, "esperando o recibo", c["eu"].id)
    assert g.resumo(s, f)["com_observacao"] == 1
    assert g.observacoes(s, [velha.id])[velha.id]["texto"] == "esperando o recibo"
    g.anotar(s, velha.id, "", c["eu"].id)
    assert g.resumo(s, f)["com_observacao"] == 0

    # não acha? procura em todas as contas
    achados = g.procurar_em_todas(s, "77,00")
    assert [a["extrato_id"] for a in achados] == [velha.id]
    assert achados[0]["estado"] == "SEM_TITULO"

    # saldo corrido: a última linha fecha no saldo da conta
    ids = [x.id for x in s.query(Extrato).filter_by(conta_bancaria_id=c["brad"].id)]
    sal = g.saldo_corrido(s, c["brad"].id, ids)
    assert sal[velha.id] == pytest.approx(-77.0)          # a mais antiga vem primeiro
    assert sorted(sal.values())[-1] == pytest.approx(5000 - 1176) or \
        pytest.approx(5000 - 1176) in list(sal.values())

    # exportar: abre como planilha e tem as linhas do recorte
    from openpyxl import load_workbook
    wb = load_workbook(BytesIO(g.exportar_xlsx(s, f, "PENDENTES")))
    ws = wb.active
    historicos = [ws.cell(row=i, column=3).value for i in range(5, ws.max_row + 1)]
    assert "PIX ANTIGO SEM SP" in historicos and "PIX DES: CASA DO CONSTRUTOR LTDA" not in historicos


def test_panorama_acha_o_buraco_e_o_pior_vem_primeiro(c):  # noqa: F811
    s = c["s"]
    h = hoje()
    ano = h.year
    from datetime import date
    # Bradesco: linhas em jan e mar do ano, nada em fev → buraco (só se o ano
    # já passou de março; antes disso o teste usa o ano anterior)
    if h.month < 4:
        ano -= 1
    _linha(s, c["brad"], "-10.00", "A", dias=(h - date(ano, 1, 10)).days)
    _linha(s, c["brad"], "-20.00", "B", dias=(h - date(ano, 3, 10)).days)
    d = g.panorama(s, ano)
    brad = [x for x in d["contas"] if x["id"] == c["brad"].id][0]
    assert brad["buracos"] == ["fev"] and brad["recado"]["grau"] == "ruim"
    assert d["contas"][0]["recado"]["grau"] == "ruim"
    assert d["kpis"]["com_buraco"] >= 1
    assert d["kpis"]["pendentes"] == 2
    assert d["idade"]["mais_90"] + d["idade"]["de_30_a_90"] + d["idade"]["ate_30"] == 2
    assert [m["mes"] for m in d["mes_a_mes"]] == ["jan", "mar"]
    assert d["maiores"][0]["falta"] == -20.0


def test_rotas_da_gestao(c, app_real):  # noqa: F811
    s = c["s"]
    e = _linha(s, c["brad"], "-55.00", "PIX ROTA")
    cli = como(app_real, c["eu"].id)
    r = cli.get(f"/erp/api/conciliacao/extrato?conta_id={c['brad'].id}&busca=rota")
    assert r.status_code == 200 and r.json["resumo"]["quantidade"] == 1
    assert r.json["linhas"][0]["saldo"] is not None
    assert cli.get("/erp/api/conciliacao/panorama").json["ok"]
    assert cli.get("/erp/api/conciliacao/procurar?valor=55,00").json["achados"]
    assert cli.post(f"/erp/api/conciliacao/{e.id}/observacao", json={"texto": "x"}).json["ok"]
    x = cli.get(f"/erp/conciliacao/exportar?conta_id={c['brad'].id}")
    assert x.status_code == 200 and x.data[:2] == b"PK"
