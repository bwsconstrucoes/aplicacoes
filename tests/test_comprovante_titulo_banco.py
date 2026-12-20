"""Comprovante solto DENTRO do título (20/12/2026): lê, critica, e só baixa
depois da conferência — com juros quando pagou a mais e baixa parcial quando
pagou a menos. COM BANCO: a trava contra usar o comprovante duas vezes mora
em restrição única."""
from __future__ import annotations

from decimal import Decimal

import pytest
from test_baixas_automaticas_banco import _pdf, _texto, c  # noqa: F401 — a fixture

from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.pagamentos import comprovante_titulo as ct
from app.apps.erp.db.models.financeiro import Movimentacao, StatusParcela, StatusTitulo

pytestmark = pytest.mark.banco


def test_valor_igual_confere_sem_alerta_e_baixa(c):
    s = c["s"]
    t, p = c["titulo"]("T201", "100")
    arq = _pdf(_texto("100,00", "pix"))
    r = ct.conferir(s, t.id, arq, "c.pdf", c["eu"])
    assert not r["bloqueado"]
    assert [k["nivel"] for k in r["criticas"]].count("alerta") == 0
    assert r["parcelas"][0]["diferenca"] == 0
    b = ct.baixar(s, t.id, leitura_id=r["leitura_id"], parcela_id=p.id, conta_id=r["conta_id"],
                  conferido=True, usuario=c["eu"])
    assert b["valor"] == 100 and p.status == StatusParcela.PAGA and t.status == StatusTitulo.PAGO
    # o mesmo arquivo de novo é recusado
    with pytest.raises(ErroValidacao, match="já foi usado"):
        ct.conferir(s, t.id, arq, "outro-nome.pdf", c["eu"])


def test_favorecido_de_outro_cnpj_alerta(c):
    s = c["s"]
    t, _ = c["titulo"]("T202", "100")
    r = ct.conferir(s, t.id, _pdf(_texto("100,00", "pix", doc="99.888.777/0001-66")), "c.pdf", c["eu"])
    assert any(k["nivel"] == "alerta" and "CNPJ" in k["msg"] for k in r["criticas"])


def test_pagou_a_menos_baixa_parcial_e_o_resto_fica_em_aberto(c):
    s = c["s"]
    t, p = c["titulo"]("T203", "100")
    r = ct.conferir(s, t.id, _pdf(_texto("60,00", "pix")), "c.pdf", c["eu"])
    assert r["parcelas"][0]["diferenca"] == -40
    with pytest.raises(ErroValidacao, match="a menos"):
        ct.baixar(s, t.id, leitura_id=r["leitura_id"], parcela_id=p.id, conta_id=None,
                  conferido=True, usuario=c["eu"])
    b = ct.baixar(s, t.id, leitura_id=r["leitura_id"], parcela_id=p.id, conta_id=None,
                  diferenca="PARCIAL", conferido=True, usuario=c["eu"])
    assert b["resta"] == 40
    abertas = [x for x in t.parcelas if x.status == StatusParcela.ABERTA]
    assert [Decimal(x.valor) for x in abertas] == [Decimal("40.00")]
    assert t.status == StatusTitulo.PAGO_PARCIAL
    assert sum(Decimal(x.valor) for x in t.parcelas) == Decimal("100")   # o custo não muda


def test_pagou_a_mais_lanca_juros(c):
    s = c["s"]
    t, p = c["titulo"]("T204", "100")
    r = ct.conferir(s, t.id, _pdf(_texto("103,50", "pix")), "c.pdf", c["eu"])
    b = ct.baixar(s, t.id, leitura_id=r["leitura_id"], parcela_id=p.id, conta_id=None,
                  diferenca="JUROS", conferido=True, usuario=c["eu"])
    assert b["valor"] == 100 and b["juros"] == 3.5
    j = s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").all()
    assert [Decimal(m.valor) for m in j] == [Decimal("3.50")]


def test_titulo_nao_aprovado_bloqueia(c):
    s = c["s"]
    t, _ = c["titulo"]("T205", "100")
    t.status = StatusTitulo.EM_ANALISE
    s.flush()
    r = ct.conferir(s, t.id, _pdf(_texto("100,00", "pix")), "c.pdf", c["eu"])
    assert r["bloqueado"]
