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


def test_ajustar_o_valor_do_titulo_sem_lancamento_a_parte(c):
    s = c["s"]
    t, p = c["titulo"]("T206", "100")
    r = ct.conferir(s, t.id, _pdf(_texto("92,00", "pix")), "c.pdf", c["eu"])
    b = ct.baixar(s, t.id, leitura_id=r["leitura_id"], parcela_id=p.id, conta_id=None,
                  diferenca="AJUSTAR", conferido=True, usuario=c["eu"])
    assert b["ajuste"] == -8 and b["valor"] == 92
    assert Decimal(t.valor_liquido) == Decimal("92.00") and Decimal(t.valor_bruto) == Decimal("92.00")
    assert sum(Decimal(r_.valor) for r_ in t.rateios) == Decimal("92.00")   # o rateio acompanha
    assert t.status == StatusTitulo.PAGO
    assert s.query(Movimentacao).count() == 0                                 # nada de desconto à parte


# ---- a baixa automática (Conciliação) casando pelo NÚMERO do título

def test_automatico_pelo_numero_com_valor_menor_baixa_parcial(c):
    from app.apps.erp.core.pagamentos import baixa_automatica
    s = c["s"]
    t, p = c["titulo"]("T207", "1000", ref="5550001")
    r = baixa_automatica.processar_arquivos(s, [("c.pdf", _pdf(_texto("400,00", "5550001")))],
                                            usuario=c["eu"])
    assert r["resumo"] == {"BAIXADO": 1}, r
    assert "PARCIAL" in r["resultados"][0]["mensagem"]
    assert sorted(Decimal(x.valor) for x in t.parcelas) == [Decimal("400.00"), Decimal("600.00")]
    assert t.status == StatusTitulo.PAGO_PARCIAL


def test_automatico_pelo_numero_com_pouco_a_mais_sem_juros_no_comprovante_pede_confirmacao(c):
    """21/12/2026 — sem régua de 10%: o dono, "os comprovantes têm a informação
    de juros e acréscimos". Se o comprovante NÃO mostra acréscimo, a diferença
    não se presume juros, por pequena que seja."""
    from app.apps.erp.core.pagamentos import baixa_automatica
    s = c["s"]
    t, p = c["titulo"]("T207", "1000", ref="5550001")
    r = baixa_automatica.processar_arquivos(s, [("c.pdf", _pdf(_texto("1.030,00", "5550001")))],
                                            usuario=c["eu"])
    assert r["resumo"] == {"CONFIRMAR": 1}, r
    assert p.status == StatusParcela.ABERTA


def test_automatico_pelo_numero_com_juros_no_comprovante_lanca_juros(c):
    from app.apps.erp.core.pagamentos import baixa_automatica
    s = c["s"]
    t, p = c["titulo"]("T208", "1000", ref="5550002")
    texto = _texto("1.030,00", "5550002") + "\nJuros: R$ 30,00"
    r = baixa_automatica.processar_arquivos(s, [("c.pdf", _pdf(texto))], usuario=c["eu"])
    assert r["resumo"] == {"BAIXADO": 1}, r
    assert p.status == StatusParcela.PAGA
    assert [Decimal(m.valor) for m in s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO")] == [Decimal("30.00")]


def test_automatico_pelo_numero_com_muito_a_mais_pede_confirmacao(c):
    from app.apps.erp.core.pagamentos import baixa_automatica
    s = c["s"]
    t, p = c["titulo"]("T209", "1000", ref="5550003")
    r = baixa_automatica.processar_arquivos(s, [("c.pdf", _pdf(_texto("1.300,00", "5550003")))],
                                            usuario=c["eu"])
    assert r["resumo"] == {"CONFIRMAR": 1}, r
    assert p.status == StatusParcela.ABERTA
