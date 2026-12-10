"""Os alertas da fila do DP que vêm do e-mail à contabilidade (10/12/2026)."""
from datetime import date, timedelta

from app.apps.erp.core import dp_alertas as al

HOJE = date.today()


def _p(**k):
    base = {"id": 1, "numero": "SDP-000001", "marca": "SDP-000001",
            "situacao": "ENVIADO", "prazo": HOJE + timedelta(days=2),
            "cobrancas": 0, "escalado_em": None, "ultimo_envio": "ENVIADO"}
    base.update(k)
    return base


def test_email_que_nao_saiu_e_critico_e_humano():
    a = al._do_pedido(_p(ultimo_envio="FALHOU"), HOJE)
    assert a[0]["nivel"] == al.CRITICO and a[0]["humano"]
    assert "não saiu" in a[0]["texto"]


def test_dentro_do_prazo_nao_alerta():
    assert al._do_pedido(_p(), HOJE) == []


def test_passou_do_prazo_com_uma_cobranca_e_atencao_o_agente_cuida():
    a = al._do_pedido(_p(prazo=HOJE - timedelta(days=3), cobrancas=1), HOJE)
    assert a[0]["nivel"] == al.ATENCAO and not a[0]["humano"]


def test_cobrada_duas_vezes_sem_retorno_e_critico():
    a = al._do_pedido(_p(prazo=HOJE - timedelta(days=6), cobrancas=2,
                         situacao="COBRADO"), HOJE)
    assert a[0]["nivel"] == al.CRITICO and a[0]["humano"]


def test_agente_parou_de_cobrar_pede_ligacao():
    a = al._do_pedido(_p(prazo=HOJE - timedelta(days=9), cobrancas=3,
                         situacao="COBRADO", escalado_em=HOJE), HOJE)
    assert a[0]["nivel"] == al.CRITICO and "ligar" in a[0]["dica"]


def test_divergente_e_respondido_pedem_alguem():
    assert al._do_pedido(_p(situacao="DIVERGENTE"), HOJE)[0]["nivel"] == al.CRITICO
    r = al._do_pedido(_p(situacao="RESPONDIDO"), HOJE)[0]
    assert r["nivel"] == al.ATENCAO and r["humano"]
