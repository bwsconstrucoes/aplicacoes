# -*- coding: utf-8 -*-
"""Ponto — os quatro buracos do banco de horas, fechados em 30/11/2026 (o dono: "essa parte dos buracos, você corrige
também"), e o acordo que deixou de ser obrigatório ("cobre ele, mas não deixe obrigatório"):
1. a COMPENSAÇÃO NO MÊS acerta a sobra no fechamento (antes a hora extra sumia);
2. o crédito VENCIDO é pago sozinho, e todo PAGAMENTO e DESCONTO do banco vai para o fechamento;
3. quem SAI com saldo aparece para a rescisão;
4. DOMINGO E FERIADO não entram no banco — a hora extra vai para a folha."""
from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import text

from app.apps.ponto.core import banco as bh
from tests.test_ponto_gestao_banco import (CPF_JOAO, _schema_ponto2, app, bater_via_chave, como,  # noqa: F401
                                           dias_de_trabalho_antes, local, mundo)


# ---------------------------------------------------------------------------
# As regras puras
# ---------------------------------------------------------------------------
def test_o_pagamento_consome_o_credito_mais_antigo_e_nao_o_do_mes_dele():
    lanc = [{"data": dt.date(2026, 2, 1), "minutos": -300}]
    # janeiro rendeu 5 h; fevereiro, 1h40; o pagamento de 5 h em 01/02 paga janeiro inteiro
    assert bh.creditos_que_sobram({"2026-01": 300, "2026-02": 100}, lanc) == [["2026-02", 100]]
    # o que tira sem crédito fica devendo, e o crédito seguinte paga a dívida primeiro
    assert bh.creditos_que_sobram({"2026-01": -60, "2026-02": 100}, []) == [["2026-02", 40]]
    assert bh.creditos_que_sobram({}, [{"data": dt.date(2026, 1, 5), "minutos": 90}]) == [["2026-01", 90]]


def test_domingo_e_feriado_vao_para_a_folha():
    assert bh.vai_para_a_folha({"data": "2026-11-29"})                         # domingo
    assert not bh.vai_para_a_folha({"data": "2026-11-28"})                     # sábado: banco
    assert bh.vai_para_a_folha({"data": "2026-11-20", "feriado": "Consciência Negra"})
    assert not bh.vai_para_a_folha({"data": "2026-11-20", "feriado": "x", "feriado_compensado": True})


def test_o_acordo_pendente_e_o_sinal_do_lancamento():
    assert bh.acordo_pendente({"regime_banco": "BANCO_12_MESES"})
    assert not bh.acordo_pendente({"regime_banco": "BANCO_12_MESES", "acordo_documento_id": 7})
    assert not bh.acordo_pendente({"regime_banco": "COMPENSACAO_MENSAL"})
    assert bh.tem_banco("BANCO_6_MESES") and not bh.tem_banco("COMPENSACAO_MENSAL")
    assert bh.SINAL_DO_TIPO == {"PAGAMENTO": -1, "FOLGA": -1, "DESCONTO": 1}


# ---------------------------------------------------------------------------
# Com banco de verdade
# ---------------------------------------------------------------------------
def _pedaco(d: dt.date) -> tuple[str, str]:
    """(competência da folha, "anterior" ou "corrente") — o corte é o dia 25."""
    if d.day > 25:
        prox = (d.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
        return f"{prox:%Y-%m}", "anterior"
    return f"{d:%Y-%m}", "corrente"


def _dois_dias_do_mesmo_pedaco(banco_):
    from app.apps.ponto import horario
    dias = dias_de_trabalho_antes(banco_, horario.hoje(), quantos=20, dias_da_semana=(0, 1, 2, 3))
    for a, b in zip(reversed(dias[:-1]), reversed(dias[1:])):
        if _pedaco(a) == _pedaco(b):
            return a, b
    pytest.skip("dois dias de trabalho no mesmo pedaço da folha não encontrados")


def _regime(dp, mundo, regime, inicio=None):
    r = dp.post(f"/erp/api/ponto/pessoas/{mundo['joao']}/banco",
                json={"regime_banco": regime, "banco_inicio": inicio.isoformat() if inicio else None})
    assert r.status_code == 200, r.get_json()


def _do_joao(f, chave):
    return [x for x in f[chave] if x["cpf"] == CPF_JOAO]


@pytest.mark.banco
def test_a_compensacao_no_mes_acerta_a_sobra_no_fechamento(app, mundo, banco):
    dia_extra, dia_curto = _dois_dias_do_mesmo_pedaco(banco)
    comp, pedaco = _pedaco(dia_extra)
    dp = como(app, mundo["dp"])
    for h in (7, 11, 12, 19):                    # 2 h a mais
        bater_via_chave(app, CPF_JOAO, local(dia_extra, h, 0))
    for h in (7, 11, 12, 16):                    # 1 h a menos (saiu antes)
        bater_via_chave(app, CPF_JOAO, local(dia_curto, h, 0))
    corpo = {"competencia": comp, "abater": "0", "he_minima": 0}
    sem = dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()
    extras = "ant_extras" if pedaco == "anterior" else "cor_extras_integrais"
    devendo = "ant_faltas" if pedaco == "anterior" else "cor_faltas_parciais"
    assert _do_joao(sem, devendo), "sem banco, o atraso continua para descontar"
    _regime(dp, mundo, "COMPENSACAO_MENSAL")
    f = dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()
    # a 1 h a menos saiu das 2 h a mais: sobra 1 h de extra PAGA (antes, a pessoa com compensação no mês saía
    # do fechamento e a extra sumia), e nada para descontar
    assert not [x for x in _do_joao(f, devendo) if x["data"] == dia_curto.isoformat()]
    if pedaco == "anterior":
        assert sum(x["minutos"] for x in _do_joao(f, "ant_extras")) == 60
    else:
        assert sum(x["horas"] for x in _do_joao(f, "cor_extras_integrais")) == 1
    assert any(a["minutos"] == 60 and a.get("motivo") == "compensação no mês" for a in _do_joao(f, "abatimentos"))
    assert not any("banco de horas" in c["aviso"] and "ficaram fora" in c["aviso"] for c in _do_joao(f, "conferencia"))
    # a folga do banco é só para o banco de verdade
    r = dp.post("/erp/api/ponto/ocorrencias", json={"tipo": "FOLGA_BANCO", "colaborador_id": mundo["joao"],
                                                    "data_inicio": dia_curto.isoformat(), "aprovar_ja": True})
    assert r.status_code == 400


@pytest.mark.banco
def test_domingo_vai_para_a_folha_e_o_pagamento_e_o_desconto_tambem(app, mundo, banco):
    from app.apps.ponto import horario
    hoje = horario.hoje()
    domingo = hoje - dt.timedelta(days=hoje.weekday() + 1)              # o último domingo que passou
    dp = como(app, mundo["dp"])
    _regime(dp, mundo, "BANCO_12_MESES", hoje - dt.timedelta(days=50))  # SEM o acordo: vale, e fica pendente
    for h in (8, 12):                                                   # 4 h no domingo
        bater_via_chave(app, CPF_JOAO, local(domingo, h, 0))
    s = dp.get(f"/erp/api/ponto/banco/{mundo['joao']}").get_json()
    assert s["acordo_pendente"] is True and s["domingo_e_feriado_na_folha"] == 240
    assert s["saldo"] == 0 or all(m["mes"] != f"{domingo:%Y-%m}" or m["liquido"] < 240 for m in s["meses"])
    comp, pedaco = _pedaco(domingo)
    f = dp.post("/erp/api/ponto/fechamento", json={"competencia": comp, "he_minima": 0}).get_json()
    he = [x for x in _do_joao(f, "he_dias") if x["data"] == domingo.isoformat()]
    assert he and he[0]["banco"] is False and he[0]["evento"] == "003"            # 100%, na folha
    if pedaco == "anterior":
        assert any(x["data"] == domingo.isoformat() for x in _do_joao(f, "ant_extras_dias"))
    else:
        assert any(x["evento"] == "003" for x in _do_joao(f, "cor_extras_integrais"))
    assert any(c.get("tipo") == "BANCO_SEM_ACORDO" for c in _do_joao(f, "conferencia"))
    # o pagamento (digitado sem o menos) e o desconto, na data de hoje, vão para o fechamento da folha de hoje
    for horas, tipo in (("3", "PAGAMENTO"), ("1", "DESCONTO")):
        r = dp.post(f"/erp/api/ponto/banco/{mundo['joao']}/lancamentos",
                    json={"horas": horas, "tipo": tipo, "descricao": "acerto combinado com a pessoa",
                          "data": hoje.isoformat()})
        assert r.status_code == 200, r.get_json()
    comp_h, pedaco_h = _pedaco(hoje)
    f = dp.post("/erp/api/ponto/fechamento", json={"competencia": comp_h, "he_minima": 0}).get_json()
    if pedaco_h == "anterior":
        assert any(x["minutos"] == 180 and "pagamento do banco" in x["rotulo"] for x in _do_joao(f, "ant_extras_dias"))
        descontos = _do_joao(f, "ant_faltas")
    else:
        assert sum(x["minutos_total"] for x in _do_joao(f, "cor_extras_integrais") if x["evento"] == "006") >= 180
        descontos = _do_joao(f, "cor_faltas_parciais")
    assert any(x["tipo"] == "Desconto do banco de horas" and x["minutos"] == 60 for x in descontos)
    assert any(c.get("tipo") == "BANCO_PAGAMENTO" for c in _do_joao(f, "conferencia"))


@pytest.mark.banco
def test_o_credito_vencido_e_pago_uma_vez_e_quem_sai_aparece(app, mundo, banco):
    from app.apps.ponto import db, horario
    from app.apps.ponto.core import alertas
    hoje = horario.hoje()
    inicio = (hoje.replace(day=1) - dt.timedelta(days=270)).replace(day=1)
    dp = como(app, mundo["dp"])
    _regime(dp, mundo, "BANCO_6_MESES", inicio)
    r = dp.post(f"/erp/api/ponto/banco/{mundo['joao']}/lancamentos",
                json={"horas": "5", "tipo": "SALDO_INICIAL", "descricao": "saldo trazido de antes",
                      "data": inicio.isoformat()})
    assert r.status_code == 200, r.get_json()
    with db.conexao() as conn:
        pagos = bh.pagar_vencidos(conn, mundo["joao"])
        assert [(p["tipo"], p["minutos"]) for p in pagos] == [("PAGAMENTO", -300)]
        assert "vencido" in pagos[0]["descricao"] and pagos[0]["usuario_nome"] == bh.USUARIO_DO_VENCIMENTO
        assert bh.pagar_vencidos(conn, mundo["joao"]) == []                    # não paga duas vezes
        assert all(v["mes"] != f"{inicio:%Y-%m}" for v in bh.saldo(conn, mundo["joao"])["vencimentos"])
    # quem vai sair com saldo: um alerta para acertar na rescisão
    with banco.connect() as c:
        c.execute(text("UPDATE colaboradores SET demissao = :d WHERE id = :i"),
                  {"d": hoje + dt.timedelta(days=10), "i": mundo["joao"]})
        c.commit()
    try:
        with db.conexao() as conn:
            db.executar(conn, "INSERT INTO ponto.banco_lancamentos (colaborador_id, data, minutos, tipo, descricao, "
                              "usuario_nome) VALUES (:c, :d, 120, 'CORRECAO', 'saldo para o teste', 'teste')",
                        c=mundo["joao"], d=hoje - dt.timedelta(days=1))          # o saldo conta até ontem
            alertas.gerar(conn, ate=hoje - dt.timedelta(days=1))
            codigos = {a["codigo"] for a in db.todos(conn, "SELECT codigo FROM ponto.alertas WHERE colaborador_id = :c "
                                                         "AND situacao = 'ABERTO'", c=mundo["joao"])}
        assert "BANCO_NA_RESCISAO" in codigos, codigos
        assert "BANCO_SEM_ACORDO" in codigos
    finally:
        with banco.connect() as c:
            c.execute(text("UPDATE colaboradores SET demissao = NULL WHERE id = :i"), {"i": mundo["joao"]})
            c.commit()


@pytest.mark.banco
def test_o_dp_lanca_a_folga_do_banco_no_erp(app, mundo, banco):
    """30/11/2026, o dono: "melhor lançar folga do banco" — o DP lança em Lançar afastamento, já aprovada."""
    from app.apps.ponto import db, horario
    from app.apps.ponto.core import espelho
    dia = dias_de_trabalho_antes(banco, horario.hoje(), quantos=1, dias_da_semana=(0, 1, 2, 3))[0]
    dp = como(app, mundo["dp"])
    corpo = {"tipo": "FOLGA_BANCO", "colaborador_id": mundo["joao"], "data_inicio": dia.isoformat(),
             "data_fim": dia.isoformat(), "descricao": "folga combinada", "aprovar_ja": True}
    assert dp.post("/erp/api/ponto/afastamentos", json=corpo).status_code == 400        # sem banco, não
    _regime(dp, mundo, "BANCO_12_MESES", dia - dt.timedelta(days=30))
    r = dp.post("/erp/api/ponto/afastamentos", json=corpo)
    assert r.status_code == 201, r.get_json()
    with db.conexao() as conn:
        d = espelho.montar(conn, mundo["joao"], dia, dia)["dias"][0]
        assert d["situacao"] == "ABONADO" and not d["falta"]
        lanc = db.todos(conn, "SELECT tipo, minutos FROM ponto.banco_lancamentos WHERE colaborador_id = :c",
                        c=mundo["joao"])
    assert [(l["tipo"], l["minutos"]) for l in lanc] == [("FOLGA", -540)]


def test_a_conta_do_dia_para_o_banco():
    assert bh.conta_do_dia({"data": "2026-11-24", "extra": 60, "debito": 0}) == (60, 0)
    assert bh.conta_do_dia({"data": "2026-11-24", "extra": 0, "debito": 30}) == (-30, 0)
    assert bh.conta_do_dia({"data": "2026-11-29", "extra": 240, "debito": 0}) == (0, 240)        # domingo: folha
    assert bh.conta_do_dia({"data": "2026-11-24", "falta": True, "debito": 540}) == (0, 0)       # falta: folha


@pytest.mark.banco
def test_o_espelho_diz_que_a_pessoa_tem_banco(app, mundo, banco):
    """30/11/2026, o dono: "na hora que a gente abre ele, ninguém tem informação nenhuma de que essa pessoa opta por
    banco" — o espelho leva o regime, o que o mês põe no banco e o saldo."""
    from app.apps.ponto import horario
    dp = como(app, mundo["dp"])
    assert dp.get(f"/erp/api/ponto/espelho/{mundo['joao']}").get_json()["banco"] is None
    dia = dias_de_trabalho_antes(banco, horario.hoje(), quantos=1, dias_da_semana=(0, 1, 2, 3))[0]
    _regime(dp, mundo, "BANCO_12_MESES", dia)
    for h in (7, 11, 12, 19):                                           # 2 h a mais
        bater_via_chave(app, CPF_JOAO, local(dia, h, 0))
    b = dp.get(f"/erp/api/ponto/espelho/{mundo['joao']}?competencia={dia:%Y-%m}").get_json()["banco"]
    assert b["tem_banco"] and b["regime"] == "BANCO_12_MESES" and b["acordo_pendente"] is True
    assert b["extra_banco"] == 120 and b["debito_banco"] == 0 and b["resultado_do_mes"] == 120 and b["saldo"] == 120
    _regime(dp, mundo, "COMPENSACAO_MENSAL")
    b = dp.get(f"/erp/api/ponto/espelho/{mundo['joao']}?competencia={dia:%Y-%m}").get_json()["banco"]
    assert b["tem_banco"] is False and b["regime"] == "COMPENSACAO_MENSAL"
