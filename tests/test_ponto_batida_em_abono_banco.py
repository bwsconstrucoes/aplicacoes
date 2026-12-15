# -*- coding: utf-8 -*-
"""Ponto — QUEM ESTÁ DE ATESTADO E BATE O PONTO (15/12/2026). O dono: "uma pessoa estava de atestado e veio
trabalhar (…) ele deveria talvez dar um alerta". A batida entra (a Portaria 671 não deixa restringir), a tela
avisa a pessoa, o responsável da obra e o DP recebem um WhatsApp UMA vez por atestado, e o DP encerra o
atestado no dia em que a pessoa voltou. Postgres de verdade; o mundo de test_ponto_gestao_banco."""
from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import text

from tests.test_ponto_gestao_banco import (  # noqa: F401
    CPF_JOAO, _schema_ponto2, _segunda_passada, app, bater_via_chave, como, dia_util, local, mundo)


def test_os_textos_dizem_o_periodo_e_nada_da_doenca():
    from app.apps.ponto.core import batida_em_abono as ba
    o = {"id": 7, "tipo": "ATESTADO", "data_inicio": dt.date(2026, 12, 7), "data_fim": dt.date(2026, 12, 15)}
    pessoa = ba.texto_para_a_pessoa(o)
    assert "de atestado até 15/12" in pessoa and "procure o encarregado" in pessoa
    gestao = ba.texto_para_a_gestao(destinatario="ANA SOUZA", pessoa="João", o=o, hora="07:03", obra="PG-A")
    assert gestao.startswith("BWS Ponto — Ana,") and "de 07/12 a 15/12" in gestao and "nº 7" in gestao
    assert "CID" not in gestao


def test_os_tipos_que_encerram_antes():
    from app.apps.ponto.core import ocorrencias as oc
    assert oc.pode_encerrar_antes({"tipo": "ATESTADO", "status": "APROVADA"})
    assert oc.pode_encerrar_antes({"tipo": "AFASTAMENTO", "status": "APROVADA"})
    assert not oc.pode_encerrar_antes({"tipo": "ATESTADO", "status": "AGUARDANDO_DP"})
    assert not oc.pode_encerrar_antes({"tipo": "ATESTADO", "status": "APROVADA", "subtipo": "DECL_TOTAL"})
    assert not oc.pode_encerrar_antes({"tipo": "FERIAS", "status": "APROVADA"})      # férias não se interrompem


def _atestado(dp, pessoa, de, ate):
    r = dp.post("/erp/api/ponto/ocorrencias", json={
        "tipo": "ATESTADO", "colaborador_id": pessoa, "data_inicio": de.isoformat(), "data_fim": ate.isoformat(),
        "descricao": "atestado de teste", "cid": "J11"})
    assert r.status_code in (200, 201), r.get_json()
    oid = (r.get_json().get("ocorrencia") or r.get_json())["id"]
    r = dp.post(f"/erp/api/ponto/afastamentos/{oid}/etapa-dp", json={"aprovar": True})
    assert r.status_code in (200, 201), r.get_json()
    return oid


def _envios(oid):
    from app.apps.ponto import db
    with db.conexao() as conn:
        return db.todos(conn, "SELECT referencia, usuario_id, texto FROM ponto.envios WHERE tipo = 'ABONADO' "
                              "AND referencia LIKE :r ORDER BY id", r=f"ABONADO:{oid}:%")


@pytest.mark.banco
def test_batida_de_quem_esta_de_atestado_avisa_a_obra_e_o_dp_uma_vez(app, mundo, banco):
    from app.apps.ponto import db
    from app.apps.ponto.core import batida_em_abono as ba
    with banco.connect() as conn:          # o supervisor responde pela obra A; os dois com celular
        conn.execute(text("UPDATE usuario_obras SET responsavel = TRUE WHERE usuario_id = :u"), {"u": mundo["sup"]})
        conn.execute(text("UPDATE usuarios SET telefone = '85991110000' WHERE id IN (:s, :d)"),
                     {"s": mundo["sup"], "d": mundo["dp"]})
        conn.commit()
    dp = como(app, mundo["dp"])
    seg = _segunda_passada()
    oid = _atestado(dp, mundo["joao"], seg, dia_util(seg, 3))
    m = bater_via_chave(app, CPF_JOAO, local(dia_util(seg, 1), 7, 3))
    with db.conexao() as conn:
        r = ba.depois_da_batida(conn, m["id"])
    assert r["pedido"] == oid and r["avisados"] == 2 and "até" in r["aviso"]
    enviados = _envios(oid)
    assert {e["usuario_id"] for e in enviados} == {mundo["sup"], mundo["dp"]}
    assert "João Obra A bateu o ponto às 07:03 na obra PG-A" in enviados[0]["texto"]
    # a batida do dia seguinte não repete o aviso
    m2 = bater_via_chave(app, CPF_JOAO, local(dia_util(seg, 2), 7, 0))
    with db.conexao() as conn:
        r2 = ba.depois_da_batida(conn, m2["id"])
    assert r2["avisados"] == 0 and r2["aviso"] and len(_envios(oid)) == 2
    # fora do atestado, nada
    m3 = bater_via_chave(app, CPF_JOAO, local(dia_util(seg, 4), 7, 0))
    with db.conexao() as conn:
        assert ba.depois_da_batida(conn, m3["id"]) is None


@pytest.mark.banco
def test_o_dp_encerra_o_atestado_no_dia_em_que_a_pessoa_voltou(app, mundo):
    from app.apps.ponto import db
    from app.apps.ponto.core import espelho
    dp = como(app, mundo["dp"])
    seg = _segunda_passada()
    qua = dia_util(seg, 2)
    oid = _atestado(dp, mundo["joao"], seg, dia_util(seg, 3))
    for d in (qua, dia_util(seg, 3)):                         # voltou na quarta: dias cheios
        for h in (7, 11, 12, 17):
            bater_via_chave(app, CPF_JOAO, local(d, h, 0))
    p = dp.get(f"/erp/api/ponto/ocorrencias/{oid}").get_json()["pedido"]
    assert p["pode_encerrar_antes"] and p["primeiro_dia_com_batida"] == qua.isoformat()
    assert como(app, mundo["fin"]).get(f"/erp/api/ponto/ocorrencias/{oid}").status_code in (403, 404) or \
        not como(app, mundo["fin"]).get(f"/erp/api/ponto/ocorrencias/{oid}").get_json()["pedido"]["pode_encerrar_antes"]

    url = f"/erp/api/ponto/ocorrencias/{oid}/encerrar-antes"
    assert como(app, mundo["sup"]).post(url, json={"voltou_em": qua.isoformat(),
                                                  "motivo": "liberado pelo médico do trabalho"}).status_code in (403, 404)
    assert dp.post(url, json={"voltou_em": qua.isoformat(), "motivo": "curto"}).status_code == 400
    fora = dia_util(seg, 5).isoformat()
    assert dp.post(url, json={"voltou_em": fora, "motivo": "liberado pelo médico do trabalho"}).status_code == 400
    r = dp.post(url, json={"voltou_em": qua.isoformat(), "motivo": "liberado pelo médico do trabalho"})
    assert r.status_code == 200, r.get_json()
    p = r.get_json()["pedido"]
    assert p["data_fim"] == dia_util(seg, 1).isoformat() and p["alteracoes"][-1]["campo"] == "período"
    with db.conexao() as conn:
        dias = {d["data"]: d for d in espelho.montar(conn, mundo["joao"], seg, dia_util(seg, 3))["dias"]}
    assert dias[seg.isoformat()]["situacao"] == "ABONADO"
    assert dias[qua.isoformat()]["situacao"] != "ABONADO" and dias[qua.isoformat()]["trabalhado"] > 0
    assert "BATIDA_EM_DIA_ABONADO" not in dias[qua.isoformat()]["alertas"]
    # voltou no primeiro dia: o pedido inteiro cai
    r = dp.post(url, json={"voltou_em": seg.isoformat(), "motivo": "o atestado foi lançado com a data errada"})
    assert r.status_code == 200 and r.get_json()["pedido"]["status"] == "CANCELADA", r.get_json()
    with db.conexao() as conn:
        assert espelho.montar(conn, mundo["joao"], seg, seg)["dias"][0]["situacao"] != "ABONADO"
