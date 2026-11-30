# -*- coding: utf-8 -*-
"""Ponto — a redução do aviso prévio trabalhado (30/11/2026, o dono: "a folha de ponto tem que saber interpretar a
pessoa que está com redução de jornada para não considerar as 2 horas que ela saiu mais cedo como falta parcial
(…) nem essas últimas 7 faltas"). A escolha vem do pedido de desligamento do ERP (CLT art. 488)."""
from __future__ import annotations

import datetime as dt
import json

import pytest
from sqlalchemy import text

from app.apps.ponto.core import aviso_previo as ap
from tests.test_ponto_gestao_banco import (CPF_JOAO, _schema_ponto2, app, bater_via_chave, como,  # noqa: F401
                                           dias_de_trabalho_antes, local, mundo)


def test_o_periodo_e_o_abono_do_dia():
    info = ap.periodo("DUAS_HORAS", "2026-11-02")
    assert info["inicio"] == dt.date(2026, 11, 3) and info["fim"] == dt.date(2026, 12, 2)
    assert ap.abono_do_dia(info, dt.date(2026, 11, 2), 540) == 0          # o dia do aviso não conta
    assert ap.abono_do_dia(info, dt.date(2026, 11, 10), 540) == 120
    assert ap.abono_do_dia(info, dt.date(2026, 11, 14), 0) == 0             # sem horário (sábado de folga)
    sete = ap.periodo("SETE_DIAS", "2026-11-02")
    assert ap.abono_do_dia(sete, dt.date(2026, 11, 25), 540) == 0
    assert ap.abono_do_dia(sete, dt.date(2026, 11, 26), 540) == 540         # 26/11 a 02/12: os 7 últimos
    assert ap.abono_do_dia(sete, dt.date(2026, 12, 2), 480) == 480
    assert ap.abono_do_dia(sete, dt.date(2026, 12, 3), 540) == 0
    assert ap.periodo("", "2026-11-02") is None and ap.periodo("DUAS_HORAS", "lixo") is None


def _desligamento(banco, cid, aviso, reducao):
    with banco.connect() as c:
        c.execute(text("DELETE FROM dp_solicitacoes WHERE colaborador_id = :c AND numero LIKE 'SDP-T%'"), {"c": cid})
        c.execute(text("""INSERT INTO dp_solicitacoes (numero, tipo, situacao, colaborador_id, dados)
                          VALUES ('SDP-T1', 'DESLIGAMENTO', 'ATENDIDA', :c, CAST(:d AS jsonb))"""),
                  {"c": cid, "d": json.dumps({"forma_desligamento": "AVISO_TRABALHADO", "aviso_previo": aviso.isoformat(),
                                              "reducao_jornada": reducao})})
        c.commit()


@pytest.mark.banco
def test_as_2_horas_e_os_7_dias_no_espelho(app, mundo, banco):
    from app.apps.ponto import db, horario
    from app.apps.ponto.core import espelho
    dia = dias_de_trabalho_antes(banco, horario.hoje(), quantos=1, dias_da_semana=(0, 1, 2, 3))[0]
    for h in ((7, 0), (11, 0), (12, 0), (15, 0)):                      # saiu 2 h mais cedo (a escala vai até 17h)
        bater_via_chave(app, CPF_JOAO, local(dia, *h))

    def o_dia():
        with db.conexao() as conn:
            return espelho.montar(conn, mundo["joao"], dia, dia)["dias"][0]
    sem = o_dia()
    assert sem["debito"] == 120
    try:
        _desligamento(banco, mundo["joao"], dia - dt.timedelta(days=5), "DUAS_HORAS")
        d = o_dia()
        assert d["debito"] == 0 and d["situacao"] == "OK", d
        assert any(x["subtipo"] == ap.SUBTIPO and x["minutos"] == 120 for x in d["declaracoes"])
        assert "SAIDA_ANTECIPADA" not in d["alertas"]
        # os 7 dias: o dia cai entre os 7 últimos do aviso — nem falta, nem débito (até sem batida)
        _desligamento(banco, mundo["joao"], dia - dt.timedelta(days=28), "SETE_DIAS")
        d = o_dia()
        assert d["situacao"] == "ABONADO" and d["debito"] == 0, d
        # o pedido cancelado não vale
        with banco.connect() as c:
            c.execute(text("UPDATE dp_solicitacoes SET situacao = 'CANCELADA' WHERE numero = 'SDP-T1'"))
            c.commit()
        assert o_dia()["debito"] == 120
    finally:
        with banco.connect() as c:
            c.execute(text("DELETE FROM dp_solicitacoes WHERE numero = 'SDP-T1'"))
            c.commit()


@pytest.mark.banco
def test_o_ponto_para_no_ultimo_dia_trabalhado(app, mundo, banco):
    """30/11/2026: a data de saída projeta os dias indenizados do aviso; o ponto para no ÚLTIMO DIA TRABALHADO."""
    from app.apps.ponto import db, horario
    from app.apps.ponto.core import espelho
    hoje = horario.hoje()
    ultimo = hoje - dt.timedelta(days=10)
    try:
        with banco.connect() as c:
            c.execute(text("UPDATE colaboradores SET ultimo_dia = :u, demissao = :d WHERE id = :i"),
                      {"u": ultimo, "d": hoje + dt.timedelta(days=20), "i": mundo["joao"]})
            c.commit()
        with db.conexao() as conn:
            dias = espelho.montar(conn, mundo["joao"], ultimo + dt.timedelta(days=1), ultimo + dt.timedelta(days=3))["dias"]
        assert {d["situacao"] for d in dias} == {"FORA_DO_CONTRATO"}
    finally:
        with banco.connect() as c:
            c.execute(text("UPDATE colaboradores SET ultimo_dia = NULL, demissao = NULL WHERE id = :i"), {"i": mundo["joao"]})
            c.commit()
