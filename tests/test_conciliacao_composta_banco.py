"""Uma linha do extrato, vários lançamentos — e o banco × ERP lado a lado
(18/12/2026).

O dono: cinco títulos atrasados pagos num Pix só, com os juros "distribuídos
proporcionalmente a cada um"; uma entrada de um milhão que é parte receita de
obra e parte outra coisa; e a tela comparativa para fechar o que a sincronia
com o OMIE trouxe. COM BANCO DE VERDADE: a soma por linha, a trava e o saldo
moram em consulta.
"""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import pytest
from conftest import hoje
from sqlalchemy import text

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.pagamentos import conciliacao as C
from app.apps.erp.core.pagamentos import conciliacao_comparativo as cmp
from app.apps.erp.core.pagamentos import conciliacao_composta as cc
from app.apps.erp.core.pagamentos import service as svc_pag
from app.apps.erp.core.titulos.receber import criar_movimentacao
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Fornecedor, Obra, PerfilUsuario as P,
    RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    EspecieTitulo, Extrato, FormaPagamento, Movimentacao, Parcela, Rateio,
    StatusParcela, StatusTitulo, TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco


@pytest.fixture
def c(sessao_real):
    s = sessao_real
    eu = Usuario(nome="Financeiro", email="composta@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Composta Ltda", cnpj="73160455000148")
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222333000181",
                      razao_social="CONCRETEIRA DO NORTE LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    cliente = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="06981180000116",
                         razao_social="PREFEITURA DE TESTE",
                         regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.92", descricao="Material")
    s.add_all([eu, emp, forn, cliente, cat])
    s.flush()
    conta = ContaBancaria(descricao="Bradesco Composta", banco_codigo="237", agencia="1",
                          conta="9", empresa_id=emp.id)
    s.add(conta)
    s.flush()
    obras = [Obra(codigo=f"OBRC{i}", nome=f"Obra {i}", empresa_id=emp.id,
                  conta_bancaria_id=conta.id) for i in (1, 2)]
    s.add_all(obras)
    s.flush()
    n = {"sp": 0, "ext": 0}

    def titulo(valor, *, obra=None, especie=EspecieTitulo.PAGAR, vence=-20):
        n["sp"] += 1
        t = Titulo(numero_sp=f"CC{n['sp']:03d}", tipo=TipoTitulo.T1_MATERIAL_NFE,
                   fornecedor_id=(cliente if especie == EspecieTitulo.RECEBER else forn).id,
                   descricao="concreto", valor_bruto=Decimal(valor),
                   valor_liquido=Decimal(valor), competencia=hoje().replace(day=1),
                   categoria_id=cat.id, forma_pagamento=FormaPagamento.PIX,
                   status=StatusTitulo.APROVADO, especie=especie,
                   solicitante_id=eu.id, empresa_id=emp.id)
        s.add(t)
        s.flush()
        s.add(Rateio(titulo_id=t.id, obra_id=(obra or obras[0]).id, valor=Decimal(valor)))
        p = Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                    vencimento=hoje() + timedelta(days=vence), status=StatusParcela.ABERTA)
        s.add(p)
        s.flush()
        return t, p

    def linha(valor, historico="PIX ENVIADO CONCRETEIRA DO NORTE", dia=None):
        n["ext"] += 1
        e = Extrato(conta_bancaria_id=conta.id, data_lancamento=dia or hoje(),
                    valor=Decimal(valor), historico=historico,
                    nome_contraparte="CONCRETEIRA DO NORTE",
                    hash_linha=f"cc-{n['ext']}-{valor}")
        s.add(e)
        s.flush()
        return e

    return {"s": s, "eu": eu, "conta": conta, "obras": obras,
            "titulo": titulo, "linha": linha}


# --------------------------------------------------------------- o rateio
def test_ratear_e_proporcional_e_fecha_ao_centavo():
    partes = cc.ratear(Decimal("100.00"), [Decimal("1"), Decimal("1"), Decimal("1")])
    assert sum(partes) == Decimal("100.00")
    assert sorted(partes) == [Decimal("33.33"), Decimal("33.33"), Decimal("33.34")]
    assert cc.ratear(Decimal("50.00"), [Decimal("300"), Decimal("100")]) == [
        Decimal("37.50"), Decimal("12.50")]


# --------------------------------------------- 5 títulos num Pix, com juros
def test_cinco_titulos_num_pix_so_com_juros_rateados(c):
    s = c["s"]
    valores = ["1000", "2000", "3000", "1500", "2500"]          # 10.000
    parcelas = [c["titulo"](v, obra=c["obras"][i % 2])[1] for i, v in enumerate(valores)]
    ex = c["linha"]("-10250.00")                                 # 250 de juros

    previa = cc.previa_agrupado(s, ex.id, [p.id for p in parcelas])
    assert previa["juros"] == 250.0
    assert [i["juros"] for i in previa["itens"]] == [25.0, 50.0, 75.0, 37.5, 62.5]

    r = cc.pagar_agrupado(s, ex.id, [p.id for p in parcelas], c["eu"])
    assert len(r["titulos"]) == 5 and r["juros"] == 250.0
    for p in parcelas:
        s.refresh(p)
        assert p.status == StatusParcela.PAGA
    juros = s.query(Movimentacao).filter(Movimentacao.extrato_saida_id == ex.id).all()
    assert sum(Decimal(m.valor) for m in juros) == Decimal("250.00")
    assert {m.tipo for m in juros} == {"JUROS_ATRASO"}
    # a linha fechou ao centavo, e a tela mostra os cinco
    assert C.falta_na_linha(s, ex) == 0
    tela = next(l for l in C.extrato_detalhado(s, c["conta"].id) if l["extrato_id"] == ex.id)
    assert tela["estado"] == "CONCILIADO"
    assert tela["detalhe"]["titulo"] == "5 títulos"


def test_linha_menor_que_os_titulos_e_recusada(c):
    s = c["s"]
    p1 = c["titulo"]("1000")[1]
    p2 = c["titulo"]("1000")[1]
    ex = c["linha"]("-1900.00")
    with pytest.raises(ErroValidacao, match="(?i)desconto"):
        cc.pagar_agrupado(s, ex.id, [p1.id, p2.id], c["eu"])
    s.refresh(p1)
    assert p1.status == StatusParcela.ABERTA


# --------------------------------------- a entrada de um milhão, dividida
def test_entrada_dividida_em_receita_de_obra_e_nao_contabilizada(c):
    """750 mil de receita da obra + 250 mil de entrada não contabilizada (sem
    obra, fora da DRE) numa linha só — o exemplo do dono."""
    s = c["s"]
    _, receita = c["titulo"]("750000", especie=EspecieTitulo.RECEBER, vence=0)
    ex = c["linha"]("1000000.00", historico="TED RECEBIDA")

    with pytest.raises(ErroValidacao):        # não fecha: nada é gravado
        cc.dividir_linha(s, ex.id, [
            {"tipo": "RECEBIMENTO", "parcela_id": receita.id, "valor": "750000"},
            {"tipo": "MOVIMENTACAO", "mov_tipo": "RECEBIMENTO_INDEVIDO", "valor": "200000",
             "motivo": "não contabilizada: sai depois"},
        ], c["eu"])
    s.refresh(receita)
    assert receita.status == StatusParcela.ABERTA

    r = cc.dividir_linha(s, ex.id, [
        {"tipo": "RECEBIMENTO", "parcela_id": receita.id, "valor": "750.000,00"},
        {"tipo": "MOVIMENTACAO", "mov_tipo": "RECEBIMENTO_INDEVIDO", "valor": "250000",
         "motivo": "não contabilizada: sai depois"},
    ], c["eu"])
    assert len(r["partes"]) == 2
    s.refresh(receita)
    assert receita.status == StatusParcela.PAGA
    assert C.falta_na_linha(s, ex) == 0
    tela = next(l for l in C.extrato_detalhado(s, c["conta"].id) if l["extrato_id"] == ex.id)
    assert tela["estado"] == "CONCILIADO"
    assert len(tela["detalhe"]["partes"]) == 2


def test_ligar_parte_deixa_a_linha_em_parte_e_mostra_o_que_falta(c):
    s = c["s"]
    _, p = c["titulo"]("400")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["conta"].id,
                                     data_pagamento=hoje(), usuario=c["eu"])
    ex = c["linha"]("-1000.00")
    C.conciliar_manual(s, pg.id, ex.id, c["eu"])
    assert C.falta_na_linha(s, ex) == Decimal("-600.00")
    tela = next(l for l in C.extrato_detalhado(s, c["conta"].id) if l["extrato_id"] == ex.id)
    assert tela["estado"] == "PARCIAL"
    assert tela["detalhe"]["falta"] == -600.0
    # um pagamento maior que o que falta não entra
    _, p2 = c["titulo"]("700")
    pg2 = svc_pag.registrar_pagamento(s, parcela_id=p2.id, conta_bancaria_id=c["conta"].id,
                                      data_pagamento=hoje(), usuario=c["eu"])
    with pytest.raises(ErroValidacao):
        C.conciliar_manual(s, pg2.id, ex.id, c["eu"])


# ------------------------------------------------------- o automático
def test_automatico_casa_um_pix_com_varios_pagamentos_ja_baixados(c):
    """O OMIE baixou três títulos; o banco mostra um Pix só com a soma."""
    s = c["s"]
    for v in ("300", "450", "250"):
        _, p = c["titulo"](v)
        svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["conta"].id,
                                    data_pagamento=hoje(), usuario=c["eu"])
    ex = c["linha"]("-1000.00")
    r = C.conciliar_automatico(s, conta_bancaria_id=c["conta"].id, usuario=c["eu"])
    assert r["agrupados"] == 1
    assert C.falta_na_linha(s, ex) == 0


def test_tarifa_espelhada_do_omie_casa_e_nao_e_lancada_de_novo(c):
    """A sincronia trouxe a tarifa como movimentação; o extrato mostra a mesma
    tarifa. O automático liga as duas — e não lança uma segunda."""
    s = c["s"]
    criar_movimentacao(s, {"tipo": "TARIFA", "valor": "12.50",
                           "data_movimento": hoje().isoformat(),
                           "conta_origem_id": c["conta"].id,
                           "obra_id": c["obras"][0].id,
                           "descricao": "tarifa (OMIE)"}, c["eu"])
    ex = c["linha"]("-12.50", historico="TARIFA BANCARIA PIX")
    r = C.conciliar_automatico(s, conta_bancaria_id=c["conta"].id, usuario=c["eu"])
    assert r["movimentacoes"] == 1
    assert C.falta_na_linha(s, ex) == 0
    assert s.query(Movimentacao).filter(Movimentacao.tipo == "TARIFA").count() == 1


# ------------------------------------------------------- o comparativo
def test_comparativo_mostra_saldo_buraco_e_o_que_falta_de_cada_lado(c):
    s = c["s"]
    conta = c["conta"]
    ontem, hj = hoje() - timedelta(days=10), hoje()
    cmp.definir_saldo_inicial(s, conta.id, "5.000,00", ontem - timedelta(days=1), c["eu"])
    # dois arquivos com um buraco no meio
    for ini, fim in ((ontem, ontem + timedelta(days=2)), (hj - timedelta(days=2), hj)):
        s.execute(text("INSERT INTO extrato_arquivos (conta_bancaria_id, inicio, fim, "
                       "saldo_declarado, saldo_em) VALUES (:c, :i, :f, :s, :e)"),
                  {"c": conta.id, "i": ini, "f": fim, "s": Decimal("4600.00"), "e": hj})
    # banco: saiu 400 (com par no ERP) e saiu 100 (sem par)
    _, p = c["titulo"]("400")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=conta.id,
                                     data_pagamento=ontem, usuario=c["eu"])
    e1 = c["linha"]("-400.00", dia=ontem)
    C.conciliar_manual(s, pg.id, e1.id, c["eu"])
    c["linha"]("-100.00", historico="DEBITO AVULSO", dia=hj)
    # ERP: baixou 50 que o banco não mostrou
    _, p2 = c["titulo"]("50")
    svc_pag.registrar_pagamento(s, parcela_id=p2.id, conta_bancaria_id=conta.id,
                                data_pagamento=hj - timedelta(days=1), usuario=c["eu"])

    r = cmp.comparativo(s, conta.id, agrupar="dia")
    assert r["saldo_inicial"]["origem"] == "CONCILIACAO"
    assert r["saldo_banco"] == 4500.0
    assert r["saldo_erp"] == 4550.0
    assert r["diferenca"] == 50.0
    assert r["saldo_banco_conciliado"] == 4600.0
    assert r["banco_declarado"]["diferenca"] == 100.0      # declarou 4.600, extrato soma 4.500
    assert r["buracos"] and r["buracos"][0]["de"] == (ontem + timedelta(days=3)).isoformat()
    sem = cmp.erp_sem_banco(s, conta.id)
    assert [x["valor"] for x in sem] == [-50.0]
    d = cmp.detalhe_do_periodo(s, conta.id, ontem, hj)
    assert {b["situacao"] for b in d["banco"]} == {"OK", "SEM_PAR"}
