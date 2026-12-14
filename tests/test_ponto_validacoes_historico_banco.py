# -*- coding: utf-8 -*-
"""Ponto — o histórico das Validações e o pedido completo (30/11/2026, o dono: "a partir do espelho do ponto, a gente
poder clicar e já visualizar com facilidade que documento é aquele e o que é que foi pedido exatamente (…) o que foi
validado eu não consigo mais ver. A gente precisa conseguir ver esse histórico na parte de validações")."""
from __future__ import annotations

import datetime as dt

import pytest

from tests.test_ponto_declaracao_banco import _declaracao
from tests.test_ponto_gestao_banco import _schema_ponto2, _segunda_passada, app, como, dia_util, mundo  # noqa: F401

pytestmark = pytest.mark.banco


def test_o_historico_mostra_o_que_foi_decidido_e_o_pedido_diz_o_abono(app, mundo):
    dp = como(app, mundo["dp"])
    seg = _segunda_passada()
    o = _declaracao(dp, mundo, seg).get_json()["ocorrencia"]
    assert dp.post(f"/erp/api/ponto/afastamentos/{o['id']}/etapa-dp", json={"aprovar": True, "abono": "HORAS",
                                                                          "abono_minutos": 90}).status_code in (200, 400)
    # o abono por período, que é o caso que o dono viu
    ter = dia_util(seg, 1)
    o2 = _declaracao(dp, mundo, ter).get_json()["ocorrencia"]
    assert dp.post(f"/erp/api/ponto/afastamentos/{o2['id']}/etapa-dp", json={"aprovar": True, "abono": "PERIODO"}).status_code == 200
    # um negado
    qua = dia_util(seg, 2)
    o3 = _declaracao(dp, mundo, qua).get_json()["ocorrencia"]
    assert dp.post(f"/erp/api/ponto/afastamentos/{o3['id']}/etapa-dp",
                   json={"aprovar": False, "motivo": "declaração sem carimbo do posto"}).status_code == 200
    # o histórico: os decididos hoje, com quem decidiu e por quê
    h = dp.get("/erp/api/ponto/validacoes/decididos").get_json()
    por = {x["id"]: x for x in h["pedidos"]}
    assert por[o2["id"]]["status"] == "APROVADA" and por[o2["id"]]["decidido_por"] == "DP"
    assert por[o3["id"]]["rotulo"] == "Declaração de comparecimento" and por[o3["id"]]["status"] == "NEGADA" and por[o3["id"]]["motivo_negativa"] == "declaração sem carimbo do posto"
    from app.apps.ponto import horario
    assert h["de"] <= horario.hoje().isoformat() <= h["ate"]     # não date.today(): a máquina é UTC
    assert dp.get("/erp/api/ponto/validacoes/decididos?busca=maria").get_json()["pedidos"]
    assert dp.get("/erp/api/ponto/validacoes/decididos?busca=ninguém assim").get_json()["pedidos"] == []
    ontem = (horario.hoje() - dt.timedelta(days=1)).isoformat()
    assert dp.get(f"/erp/api/ponto/validacoes/decididos?de={ontem}&ate={ontem}").get_json()["pedidos"] == []
    assert dp.get("/erp/api/ponto/validacoes/decididos?de=2026-01-01&ate=2026-12-31").status_code == 400   # > 186 dias
    # o pedido completo: o período da declaração e o que foi abonado
    p = dp.get(f"/erp/api/ponto/ocorrencias/{o2['id']}").get_json()["pedido"]
    assert p["declaracao_periodo"] == "08:00 às 10:00" and p["subtipo"] == "DECL_PERIODO" and "abono_minutos" in p
    # o espelho e o Quadro levam o número do pedido para o clique
    from app.apps.ponto import db
    from app.apps.ponto.core import espelho
    with db.conexao() as conn:
        d = espelho.montar(conn, mundo["maria"], ter, ter)["dias"][0]
    assert d["declaracoes"][0]["id"] == o2["id"]
    # quem não alcança a pessoa não vê o pedido dela no histórico
    sup = como(app, mundo["sup"])
    r = sup.get("/erp/api/ponto/validacoes/decididos")
    assert r.status_code in (200, 403)
    if r.status_code == 200:
        assert all(x["colaborador_id"] != mundo["maria"] for x in r.get_json()["pedidos"])
    assert dp.get("/erp/ponto/pendencias?visao=decididos").status_code == 200
