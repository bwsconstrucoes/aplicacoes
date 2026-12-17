"""A RESCISÃO SE COBRA A PARTIR DO ÚLTIMO DIA TRABALHADO — banco de verdade.

17/12/2026 — ele: *"entrou de aviso dia 25/11, a saída vai ser 06/01, o último
dia trabalhado é 25/12. Hoje é 17 e a contabilidade já foi cobrada 2 vezes
pela documentação rescisória. A primeira cobrança a gente quer que seja no
último dia trabalhado (…) a segunda depois de 5 dias."*

Cobre:
  1. antes do último dia a rescisão não se cobra, mesmo com prazo velho vencido;
  2. no último dia, cobra — e a 1ª avisa que ele trabalhou o último dia;
  3. as cobranças feitas antes do último dia não contam no teto;
  4. a próxima vem 5 dias depois, e não antes;
  5. o prazo velho (antes do último dia) é alinhado ao último dia.
"""
from __future__ import annotations

import datetime as dt
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app.apps.erp.core import contabilidade as svc_ct
from app.apps.erp.db.models.cadastros import Colaborador
from tests.conftest import hoje

pytestmark = pytest.mark.banco


def _pedido(s, ultimo: dt.date, *, prazo: dt.date, cobrancas: int = 0,
            cobrado_em=None) -> int:
    c = Colaborador(nome="JOAO DO AVISO", cpf="52998224725", situacao="ATIVO",
                    etapa="CONCLUIDO", vinculo="CTPS",
                    admissao=hoje() - dt.timedelta(days=700))
    s.add(c)
    s.flush()
    return s.execute(text("""
        INSERT INTO dp_pedidos (numero, template, colaborador_id, situacao, prazo,
                                cobrancas, cobrado_em, dados, assunto, corpo, para)
        VALUES ('CT-09901', 'DESLIGAMENTO', :c, :sit, :pz, :cob, :em,
                CAST(:d AS jsonb), '[CT-09901] Desligamento', 'o pedido',
                ARRAY['contab@x.com'])
        RETURNING id"""),
        {"c": c.id, "sit": "COBRADO" if cobrancas else "ENVIADO", "pz": prazo,
         "cob": cobrancas, "em": cobrado_em,
         "d": json.dumps({"data_limite": ultimo.isoformat()})}).scalar_one()


def _linha(s, pid):
    return svc_ct.listar(s, colaborador_id=s.execute(text(
        "SELECT colaborador_id FROM dp_pedidos WHERE id = :i"), {"i": pid}).scalar())[0]


@pytest.fixture
def email_falso(monkeypatch):
    from app.apps.erp.core.comum import email as svc_email, email_sistema
    pegou: dict = {}
    monkeypatch.setattr(svc_email, "enviar", lambda s_, **k: pegou.update(k) or SimpleNamespace(
        situacao="ENVIADO", erro=None, copia_nos_enviados=None))
    monkeypatch.setattr(email_sistema, "conta", lambda s_, q: SimpleNamespace(id=1))
    return pegou


def test_antes_do_ultimo_dia_nao_cobra_mesmo_com_prazo_velho(sessao_real):
    ultimo = hoje() + dt.timedelta(days=8)
    pid = _pedido(sessao_real, ultimo, prazo=hoje() - dt.timedelta(days=10),
                  cobrancas=2, cobrado_em=hoje() - dt.timedelta(days=3))
    assert svc_ct.rescisao_a_cobrar(sessao_real, _linha(sessao_real, pid)) is False


def test_no_ultimo_dia_cobra_avisando_o_ultimo_dia_e_zera_a_conta(sessao_real,
                                                                  email_falso):
    pid = _pedido(sessao_real, hoje(), prazo=hoje() - dt.timedelta(days=10),
                  cobrancas=2, cobrado_em=hoje() - dt.timedelta(days=3))
    assert svc_ct.rescisao_a_cobrar(sessao_real, _linha(sessao_real, pid)) is True

    r = svc_ct.cobrar(sessao_real, pid, None, pelo_agente=True)

    assert r["cobrou"] is True and r["vez"] == 1, "as de antes não contam"
    assert "último dia trabalhado" in email_falso["corpo"]
    assert "10 dias" in email_falso["corpo"]
    assert r["proximo_prazo"] == str(hoje() + dt.timedelta(days=5))


def test_depois_da_primeira_espera_cinco_dias(sessao_real):
    ultimo = hoje() - dt.timedelta(days=2)
    pid = _pedido(sessao_real, ultimo, prazo=ultimo + dt.timedelta(days=5),
                  cobrancas=1,
                  cobrado_em=dt.datetime.combine(ultimo, dt.time(10)))
    assert svc_ct.rescisao_a_cobrar(sessao_real, _linha(sessao_real, pid)) is False
    assert svc_ct.rescisao_a_cobrar(sessao_real, _linha(sessao_real, pid),
                                    hoje() + dt.timedelta(days=3)) is True


def test_o_prazo_velho_e_alinhado_ao_ultimo_dia(sessao_real):
    ultimo = hoje() + dt.timedelta(days=8)
    pid = _pedido(sessao_real, ultimo, prazo=hoje() - dt.timedelta(days=10))
    assert svc_ct.alinhar_prazo_da_rescisao(sessao_real, pid) is True
    assert sessao_real.execute(text("SELECT prazo FROM dp_pedidos WHERE id = :i"),
                               {"i": pid}).scalar() == ultimo


def test_o_agente_nao_cobra_antes_e_cobra_no_dia(sessao_real, email_falso):
    from app.apps.erp.core import agente_dp
    # Um dia útil qualquer: o agente não cobra no fim de semana.
    dia = hoje()
    while dia.weekday() >= 5:
        dia -= dt.timedelta(days=1)
    ultimo = dia + dt.timedelta(days=3)
    pid = _pedido(sessao_real, ultimo, prazo=dia - dt.timedelta(days=10))
    agente_dp.definir(sessao_real, "cobranca", modo_novo="FAZ")
    agente_dp.rodar_cobranca(sessao_real, None, hoje=dia)
    assert email_falso == {}, "antes do último dia não sai e-mail"
    assert sessao_real.execute(text("SELECT cobrancas FROM dp_pedidos WHERE id = :i"),
                               {"i": pid}).scalar() == 0

    # No último dia, sai a 1ª cobrança.
    agente_dp.rodar_cobranca(sessao_real, None, hoje=ultimo
                             if ultimo.weekday() < 5 else dia)
    if ultimo.weekday() < 5:
        assert "último dia trabalhado" in email_falso.get("corpo", "")


def test_no_abandono_a_primeira_cobranca_fala_da_justa_causa(sessao_real, email_falso):
    """17/12/2026: no abandono a data é a da justa causa — dizer "último dia
    trabalhado" apontaria o dia em que a pessoa sumiu, semanas antes."""
    pid = _pedido(sessao_real, hoje(), prazo=hoje())
    sessao_real.execute(text("""
        UPDATE dp_pedidos SET dados = dados || '{"forma_desligamento": "ABANDONO"}'
         WHERE id = :i"""), {"i": pid})
    svc_ct.cobrar(sessao_real, pid, None, pelo_agente=True)
    assert "justa causa (abandono de emprego)" in email_falso["corpo"]
    assert "último dia trabalhado" not in email_falso["corpo"]
