"""O VIGIA JÁ ENTRA CONFIGURADO NO PONTO — com banco de verdade (16/12/2026).

Pedido dele: *"o DP, por obrigatoriedade, ele vai selecionar a escala, o padrão
de batidas e se tem ronda (…) já vai colocar como escala sugerida a 12x36,
padrão de 2 batidas e noturno e ronda sim. (…) na hora que ele atender, já
atende, já configurado dessa forma."*

Cobre:
  1. as opções sugerem a 12x36 da noite (não a do dia), 2 batidas noturno, ronda sim;
  2. atender a admissão de um vigia sem mexer em nada grava o sugerido no ponto;
  3. o que o DP escolher no lugar vale;
  4. quem não é vigia não ganha nada no ponto (segue na escala padrão).
"""
from __future__ import annotations

import pytest
from sqlalchemy import text

from app.apps.erp.core import pessoal_solicitacoes as svc
from app.apps.erp.core import vigia_no_ponto
from tests.test_admissao_de_colaborador_banco import _admissao, mundo  # noqa: F401
from tests.test_ponto_gestao_banco import _schema_ponto2  # noqa: F401

pytestmark = pytest.mark.banco


@pytest.fixture
def escalas(_schema_ponto2, mundo):  # noqa: F811
    from app.apps.ponto.core import escalas as p_esc
    s = mundo["s"]
    conn = s.connection()
    # nomes únicos: o schema do ponto é da sessão inteira, mas a transação
    # deste teste é desfeita no fim — nada fica para o próximo.
    dia = p_esc.gravar(conn, {"nome": "Vigia 12x36 dia (t)", "tipo": "CICLO_12X36",
                              "ciclo_entrada": "07:00", "ciclo_saida": "19:00"})
    noite = p_esc.gravar(conn, {"nome": "Vigia 12x36 noite (t)", "tipo": "CICLO_12X36",
                                "ciclo_entrada": "19:00", "ciclo_saida": "07:00"})
    vigia = s.execute(text("INSERT INTO cargos (nome, ativo) VALUES ('Vigia (t)', TRUE) "
                           "RETURNING id")).scalar()
    return {"dia": int(dia["id"]), "noite": int(noite["id"]), "cargo_vigia": vigia}


def _ponto_da_pessoa(s, cid):
    esc = s.execute(text("""
        SELECT escala_id FROM ponto.colaborador_escalas WHERE colaborador_id = :c
         ORDER BY vigencia_inicio DESC LIMIT 1"""), {"c": cid}).scalar()
    cfg = s.execute(text("""
        SELECT tipo_jornada, faz_ronda FROM ponto.colaborador_config
         WHERE colaborador_id = :c"""), {"c": cid}).mappings().first()
    return esc, cfg


def test_as_opcoes_sugerem_a_12x36_da_noite(mundo, escalas):
    op = vigia_no_ponto.opcoes(mundo["s"])
    assert op["escala_sugerida"] == escalas["noite"], "a da noite, não a do dia"
    assert op["jornada_sugerida"] == "VIGIA_NOTURNO_2"
    assert op["ronda_sugerida"] is True
    assert {e["id"] for e in op["escalas"]} >= {escalas["dia"], escalas["noite"]}


def test_o_pedido_de_admissao_traz_as_opcoes_do_vigia(mundo, escalas):
    s = mundo["s"]
    p = svc.abrir(s, _admissao(mundo, cargo_pleiteado_id=escalas["cargo_vigia"]),
                  mundo["obra_user"])
    assert svc.ler(s, p["id"])["ponto_vigia"]["escala_sugerida"] == escalas["noite"]


def test_vigia_atendido_sem_mexer_entra_com_o_sugerido(mundo, escalas):
    s = mundo["s"]
    p = svc.abrir(s, _admissao(mundo, cargo_pleiteado_id=escalas["cargo_vigia"]),
                  mundo["obra_user"])
    r = svc.atender(s, p["id"], {}, mundo["dp"])
    s.flush()
    esc, cfg = _ponto_da_pessoa(s, r["colaborador_id"])
    assert esc == escalas["noite"]
    assert cfg["tipo_jornada"] == "VIGIA_NOTURNO_2" and cfg["faz_ronda"] is True
    trilha = s.execute(text("""
        SELECT count(*) FROM eventos WHERE entidade_tipo = 'colaborador'
           AND entidade_id = :c AND acao = 'PONTO_CONFIGURADO'"""),
        {"c": r["colaborador_id"]}).scalar()
    assert trilha == 1, "fica na trilha da ficha quem configurou e como"


def test_o_que_o_dp_escolhe_vale(mundo, escalas):
    s = mundo["s"]
    p = svc.abrir(s, _admissao(mundo, cargo_pleiteado_id=escalas["cargo_vigia"]),
                  mundo["obra_user"])
    r = svc.atender(s, p["id"], {"dados": {
        "ponto_escala_id": str(escalas["dia"]), "ponto_jornada": "VIGIA_DIURNO_2",
        "ponto_ronda": "0"}}, mundo["dp"])
    s.flush()
    esc, cfg = _ponto_da_pessoa(s, r["colaborador_id"])
    assert esc == escalas["dia"]
    assert cfg["tipo_jornada"] == "VIGIA_DIURNO_2" and cfg["faz_ronda"] is False


def test_quem_nao_e_vigia_nao_ganha_nada_no_ponto(mundo, escalas):
    s = mundo["s"]
    p = svc.abrir(s, _admissao(mundo), mundo["obra_user"])      # servente
    r = svc.atender(s, p["id"], {}, mundo["dp"])
    s.flush()
    esc, _cfg = _ponto_da_pessoa(s, r["colaborador_id"])
    assert esc is None, "segue na escala padrão, como sempre"
    assert _cfg is None or _cfg["tipo_jornada"] != "VIGIA_NOTURNO_2"
