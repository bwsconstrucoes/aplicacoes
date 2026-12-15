# -*- coding: utf-8 -*-
"""Ponto — A TROCA DE ESCALA PROGRAMADA (15/12/2026). Na véspera da redução da jornada (EC 141/2026, 42 h a partir de
16/12/2026), o dono: "as escalas já cadastradas, a gente vai fazer uma espécie de migração delas a partir de uma
determinada data (…) a gente poder ligar ou desligar ela". Quem está na escala antiga passa para a nova a partir da
data; desligar devolve todos; o passado não muda. Postgres de verdade; o mundo de test_ponto_gestao_banco."""
from __future__ import annotations

import pytest

from tests.test_ponto_gestao_banco import (  # noqa: F401
    CPF_JOAO, _schema_ponto2, _segunda_passada, app, bater_via_chave, como, dia_util, local, mundo)

pytestmark = pytest.mark.banco

HORARIO_42H = {**{str(d): [["07:00", "11:00"], ["12:00", "16:30"]] for d in range(4)},
               "4": [["07:00", "11:00"], ["12:00", "16:00"]]}


def _nova_escala(dp):
    r = dp.post("/erp/api/ponto/escalas", json={"nome": "Obra 42h", "tipo": "SEMANAL", "semana": HORARIO_42H})
    assert r.status_code == 201, r.get_json()
    return r.get_json()["escala"]


def _dia(pessoa, dia):
    from app.apps.ponto import db
    from app.apps.ponto.core import espelho
    with db.conexao() as conn:
        return espelho.montar(conn, pessoa, dia, dia)["dias"][0]


def test_ligar_passa_todos_a_partir_da_data_e_desligar_devolve(app, mundo):
    dp = como(app, mundo["dp"])
    nova = _nova_escala(dp)
    assert nova["horas_semanais"] == 42
    seg = _segunda_passada()
    qua = dia_util(seg, 2)
    for h, m in ((7, 0), (11, 0), (12, 0), (16, 30)):      # já no horário novo
        bater_via_chave(app, CPF_JOAO, local(qua, h, m))
    assert _dia(mundo["joao"], qua)["debito"] == 30           # pela escala antiga (até as 17h), meia hora a menos
    # quem não configura não programa
    corpo = {"origem_id": mundo["escala"], "destino_id": nova["id"], "data": qua.isoformat()}
    assert como(app, mundo["sup"]).post("/erp/api/ponto/escalas/trocas", json=corpo).status_code == 403
    r = dp.post("/erp/api/ponto/escalas/trocas", json=corpo)
    assert r.status_code == 200, r.get_json()
    t = r.get_json()["trocas"][0]
    assert not t["ativa"] and t["faltam"] == 2 and t["destino"] == "Obra 42h"
    assert _dia(mundo["joao"], qua)["debito"] == 30           # nasce desligada: nada muda

    r = dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/ligar")
    assert r.status_code == 200 and r.get_json()["aplicadas"] == 2, r.get_json()
    d = _dia(mundo["joao"], qua)
    assert d["debito"] == 0 and d["previsto"] == 8 * 60 + 30   # o horário novo vale a partir da data
    assert _dia(mundo["joao"], seg)["previsto"] == 9 * 60      # e o passado continua pela antiga
    t = r.get_json()["trocas"][0]
    assert t["ativa"] and t["aplicadas_agora"] == 2 and t["faltam"] == 0
    # ligada, a data não muda e não se apaga
    assert dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/data", json={"data": seg.isoformat()}).status_code == 400
    assert dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/apagar").status_code == 400

    r = dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/desligar")
    assert r.status_code == 200 and r.get_json()["voltaram"] == 2
    assert _dia(mundo["joao"], qua)["debito"] == 30           # de volta à escala antiga
    assert dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/data", json={"data": dia_util(seg, 3).isoformat()}).status_code == 200
    assert dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/apagar").status_code == 200
    assert dp.get("/erp/api/ponto/escalas/trocas").get_json()["trocas"] == []


def test_quem_ja_tem_troca_no_mesmo_dia_fica_de_fora_e_nao_e_apagado(app, mundo):
    from app.apps.ponto import db
    from app.apps.ponto.core import escalas
    dp = como(app, mundo["dp"])
    nova = _nova_escala(dp)
    outra = dp.post("/erp/api/ponto/escalas", json={"nome": "Escritório 8h", "tipo": "SEMANAL",
                    "semana": {str(d): [["08:00", "12:00"], ["13:00", "17:00"]] for d in range(5)}}).get_json()["escala"]
    dia = dia_util(_segunda_passada(), 2)
    with db.conexao() as conn:                                # a Maria já tinha troca marcada para o mesmo dia
        escalas.atribuir(conn, mundo["maria"], outra["id"], dia.isoformat(), por="DP à mão")
    t = dp.post("/erp/api/ponto/escalas/trocas", json={"origem_id": mundo["escala"], "destino_id": nova["id"],
                                                       "data": dia.isoformat()}).get_json()["trocas"][0]
    assert t["faltam"] == 1 and t["de_fora"] == ["Maria Obra B"]
    r = dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/ligar").get_json()
    assert r["aplicadas"] == 1 and r["de_fora"] == ["Maria Obra B"]
    dp.post(f"/erp/api/ponto/escalas/trocas/{t['id']}/desligar")
    with db.conexao() as conn:
        assert escalas.EscalasDaPessoa(conn, mundo["maria"]).no_dia(dia)[1]["nome"] == "Escritório 8h"


def test_so_entre_escalas_semanais_e_nao_para_a_mesma(app, mundo):
    dp = como(app, mundo["dp"])
    vigia = dp.post("/erp/api/ponto/escalas", json={"nome": "Vigia noite", "tipo": "CICLO_12X36",
                    "ciclo_entrada": "19:00", "ciclo_saida": "07:00"}).get_json()["escala"]
    dia = dia_util(_segunda_passada(), 2).isoformat()
    assert dp.post("/erp/api/ponto/escalas/trocas", json={"origem_id": mundo["escala"], "destino_id": vigia["id"],
                                                         "data": dia}).status_code == 400
    assert dp.post("/erp/api/ponto/escalas/trocas", json={"origem_id": mundo["escala"], "destino_id": mundo["escala"],
                                                         "data": dia}).status_code == 400
