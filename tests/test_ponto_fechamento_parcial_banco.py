# -*- coding: utf-8 -*-
"""Fechamento parcial, automático (dia N) e liberação de 30 minutos (01/12/2026).
O dono: *"todo dia 10 fossem bloqueados novos ajustes, e se caso necessário, que
o sistema permitisse abrir pelo administrador e que o mesmo fechasse
automaticamente em 30 minutos."*"""
from __future__ import annotations

import datetime as dt

import pytest

from app.apps.ponto.erros import ErroDeValidacao
from tests.test_ponto_gestao_banco import _schema_ponto2, app, mundo  # noqa: F401

pytestmark = pytest.mark.banco


def _conn():
    from app.apps.ponto import db
    return db.conexao()


def test_o_fechamento_parcial_trava_ate_a_data_e_o_resto_segue(app, mundo):
    from app.apps.ponto.core import competencias as c
    with _conn() as conn:
        c.fechar_ate(conn, "2026-11-20", "DP")
        with pytest.raises(ErroDeValidacao, match="fechado até 20/11/2026"):
            c.exigir_aberta(conn, dt.date(2026, 11, 20))
        c.exigir_aberta(conn, dt.date(2026, 11, 21))           # depois do corte, aberto
        with pytest.raises(ErroDeValidacao):                     # compensação que usa um dia pago
            c.exigir_aberta(conn, dt.date(2026, 11, 25), dt.date(2026, 11, 25), dt.date(2026, 11, 18))
        with pytest.raises(ErroDeValidacao, match="diga por quê"):
            c.fechar_ate(conn, "2026-11-10", "DP")               # destravar dias exige motivo
        conn.rollback()


def test_a_liberacao_abre_tudo_por_30_minutos_e_fecha_sozinha(app, mundo, monkeypatch):
    from app.apps.ponto import horario
    from app.apps.ponto.core import competencias as c
    agora = horario.agora()
    with _conn() as conn:
        c.fechar_ate(conn, "2026-11-20", "DP")
        c.liberar(conn, "Administrador", "atestado entregue depois do fechamento")
        c.exigir_aberta(conn, dt.date(2026, 11, 10))             # liberado
        monkeypatch.setattr(horario, "agora", lambda: agora + dt.timedelta(minutes=31))
        with pytest.raises(ErroDeValidacao):
            c.exigir_aberta(conn, dt.date(2026, 11, 10))         # passou o prazo: fechou sozinho
        conn.rollback()


def test_o_mes_anterior_fecha_sozinho_no_dia_marcado(app, mundo, monkeypatch):
    from app.apps.ponto import horario
    from app.apps.ponto.core import competencias as c
    with _conn() as conn:
        c.definir_automatico(conn, 10, "DP")
        monkeypatch.setattr(horario, "hoje", lambda: dt.date(2026, 12, 9))
        c.exigir_aberta(conn, dt.date(2026, 11, 15))             # dia 9: novembro ainda aberto
        monkeypatch.setattr(horario, "hoje", lambda: dt.date(2026, 12, 10))
        with pytest.raises(ErroDeValidacao, match="11/2026 está fechado"):
            c.exigir_aberta(conn, dt.date(2026, 11, 15))         # dia 10: fechou sozinho
        c.exigir_aberta(conn, dt.date(2026, 12, 2))              # o mês corrente segue aberto
        c.reabrir(conn, "2026-11", "DP", "atestado que chegou depois do dia 10")
        c.exigir_aberta(conn, dt.date(2026, 11, 15))             # reaberto à mão não volta a fechar
        conn.rollback()


def test_a_trava_so_da_compensacao_deixa_o_resto_aberto(app, mundo):
    """Ele: *"mas eu preciso fechar especificamente compensação."*"""
    from app.apps.ponto.core import competencias as c
    with _conn() as conn:
        c.fechar_compensacao_ate(conn, "2026-11-20", "DP")
        with pytest.raises(ErroDeValidacao, match="compensação está fechada até 20/11/2026"):
            c.exigir_compensacao_aberta(conn, "COMPENSACAO", dt.date(2026, 11, 25), dt.date(2026, 11, 25),
                                        dt.date(2026, 11, 18))            # paga com um dia já pago
        c.exigir_compensacao_aberta(conn, "COMPENSACAO", dt.date(2026, 11, 25), dt.date(2026, 11, 25),
                                    dt.date(2026, 11, 22))                 # dias depois: pode
        c.exigir_compensacao_aberta(conn, "AJUSTE_BATIDA", dt.date(2026, 11, 10))   # ajuste: aberto
        c.exigir_aberta(conn, dt.date(2026, 11, 10))                       # nada mais travou
        c.liberar(conn, "Administrador", "compensação combinada antes do fechamento")
        c.exigir_compensacao_aberta(conn, "COMPENSACAO", dt.date(2026, 11, 10))  # liberado
        conn.rollback()


def test_lancar_compensacao_com_dia_ja_pago_e_recusado_pela_tela(app, mundo):
    from tests.test_ponto_gestao_banco import _segunda_passada, como
    dp = como(app, mundo["dp"])
    seg = _segunda_passada()
    ter, qua = seg + dt.timedelta(days=1), seg + dt.timedelta(days=2)
    assert dp.post("/erp/api/ponto/travas/compensacao", json={"ate": seg.isoformat()}).status_code == 200
    r = dp.post("/erp/api/ponto/ocorrencias", json={
        "tipo": "COMPENSACAO", "colaborador_id": mundo["joao"], "data_inicio": ter.isoformat(),
        "dia_trabalhado": seg.isoformat(), "descricao": "folga paga com a segunda"})
    assert r.status_code == 400 and "compensação está fechada" in r.get_json()["erro"], r.get_json()
    sab = seg + dt.timedelta(days=5)        # 01/12/2026: o dia de pagar é um dia de descanso (a quarta é dia normal)
    ok = dp.post("/erp/api/ponto/ocorrencias", json={                       # dias depois da trava: passa
        "tipo": "COMPENSACAO", "colaborador_id": mundo["joao"], "data_inicio": ter.isoformat(),
        "dia_trabalhado": sab.isoformat(), "descricao": "folga paga com o sábado"})
    assert ok.status_code == 201, ok.get_json()
    dp.post("/erp/api/ponto/travas/compensacao", json={"ate": "", "motivo": "fim do teste, tirando a trava"})


def test_o_mes_da_folha_vai_do_26_ao_25():
    """01/12/2026, o dono: "precisamos fechar os períodos conforme fechamento da folha. Sempre do 26 ao 25. Se fecho
    novembro, 11/2026, estou fechando do dia 26/10 ao 25/11"."""
    import datetime as dt
    from app.apps.ponto.core import competencias as c
    novembro = dt.date(2026, 11, 1)
    assert c.competencia_do_dia(None, dt.date(2026, 10, 26)) == novembro
    assert c.competencia_do_dia(None, dt.date(2026, 11, 25)) == novembro
    assert c.competencia_do_dia(None, dt.date(2026, 11, 26)) == dt.date(2026, 12, 1)
    assert c.competencia_do_dia(None, dt.date(2026, 10, 25)) == dt.date(2026, 10, 1)
    assert c.competencia_do_dia(None, "2026-11") == novembro
    assert c.periodo_da_folha(None, "2026-11") == (dt.date(2026, 10, 26), dt.date(2026, 11, 25))
    assert c.periodo_da_folha(None, "2027-01") == (dt.date(2026, 12, 26), dt.date(2027, 1, 25))
    assert c.periodo_da_folha(None, "2026-03") == (dt.date(2026, 2, 26), dt.date(2026, 3, 25))


def test_fechar_novembro_trava_de_26_10_a_25_11(app, mundo):
    from app.apps.ponto import db
    from app.apps.ponto.core import competencias as c
    with _conn() as conn:
        c.fechar(conn, "2025-11", "DP")
        try:
            for dia in (dt.date(2025, 10, 26), dt.date(2025, 11, 1), dt.date(2025, 11, 25)):
                with pytest.raises(ErroDeValidacao, match=r"11/2025 está fechado \(a folha de 26/10 a 25/11\)"):
                    c.exigir_aberta(conn, dia)
            c.exigir_aberta(conn, dt.date(2025, 10, 25))      # é da folha de outubro
            c.exigir_aberta(conn, dt.date(2025, 11, 26))      # já é da folha de dezembro
            assert c.esta_fechada(conn, dt.date(2025, 10, 27)) and not c.esta_fechada(conn, dt.date(2025, 11, 27))
            assert c.esta_fechada(conn, "2025-11")
        finally:
            db.executar(conn, "DELETE FROM ponto.competencias WHERE competencia = '2025-11-01'")


def test_a_troca_de_escala_avisa_os_dias_que_ficam_na_antiga(app, mundo):
    """02/12/2026 — a "Escritório 4 horas" ligada com "a partir de HOJE" deixava
    os dias já batidos do período em aberto pela escala antiga (dava falta). O
    aviso conta esses dias antes de gravar. Datas relativas a hoje."""
    import datetime as dt
    from tests.test_ponto_gestao_banco import CPF_JOAO, _segunda_passada, bater_via_chave, como, local
    seg = _segunda_passada()
    for h in ((8, 0), (12, 0)):
        bater_via_chave(app, CPF_JOAO, local(seg, *h))
    dp = como(app, mundo["dp"])
    hoje = dt.date.today()
    r = dp.post("/erp/api/ponto/escalas/conferir-troca",
                json={"colaboradores": [mundo["joao"]], "vigencia_inicio": hoje.isoformat()})
    assert r.status_code == 200, r.get_json()
    d = r.get_json()
    assert dt.date.fromisoformat(d["inicio_aberto"]) <= seg
    assert d["dias"] >= 1 and d["pessoas"] == 1
    # valendo desde o começo do período, não sobra nada
    r2 = dp.post("/erp/api/ponto/escalas/conferir-troca",
                 json={"colaboradores": [mundo["joao"]], "vigencia_inicio": d["inicio_aberto"]})
    assert r2.get_json()["dias"] == 0
