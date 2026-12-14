"""Pagamento devolvido — 13/12/2026.

Pedido do dono: quando o dinheiro de um pagamento VOLTA (o fornecedor não tinha
o material, o banco estornou), a parte devolvida sai do custo da obra e vai para
9.1.04, fora da DRE; o resto continua como custo. Total ou parcial — *"senão não
atende todas as possibilidades"*.

Com banco de verdade porque o efeito está nas linhas de rateio, que é de onde
os relatórios tiram a conta de cada real.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select, text

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.titulos.ajustes import pagamento_devolvido
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Fornecedor, Obra, PerfilUsuario as P,
    RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    FormaPagamento, Movimentacao, Pagamento, Parcela, Rateio, StatusTitulo,
    Titulo, TipoTitulo,
)

pytestmark = pytest.mark.banco


@pytest.fixture
def base(sessao_real):
    s = sessao_real
    fin = Usuario(nome="Financeiro", email="fin@teste.bws.local",
                  senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.FINANCEIRO)
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11444777000161",
                      razao_social="MATERIAIS ALFA LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    custo = Categoria(codigo="5.1.01", descricao="Materiais", natureza="RESULTADO", ativo=True)
    devol = Categoria(codigo="9.1.04", descricao="Pagamentos devolvidos", natureza="FLUXO", ativo=True)
    obra_a = Obra(codigo="OBRA-A", nome="Creche", cliente="Prefeitura", fase="EM_EXECUCAO")
    obra_b = Obra(codigo="OBRA-B", nome="Escola", cliente="Prefeitura", fase="EM_EXECUCAO")
    conta = ContaBancaria(descricao="Bradesco", banco_codigo="237", agencia="1", conta="111")
    s.add_all([fin, forn, custo, devol, obra_a, obra_b, conta])
    s.flush()
    return {"s": s, "fin": fin, "forn": forn, "custo": custo, "devol": devol,
            "obra_a": obra_a, "obra_b": obra_b, "conta": conta}


def _pago(d, sp, rateio, *, origem=None):
    """Título pago por inteiro, com o rateio pedido [(obra, valor), ...]."""
    s = d["s"]
    total = sum((Decimal(v) for _, v in rateio), Decimal("0"))
    pago_em = date.today() - timedelta(days=5)
    t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE, fornecedor_id=d["forn"].id,
               descricao=f"compra {sp}", valor_bruto=total, valor_liquido=total,
               competencia=pago_em.replace(day=1), categoria_id=d["custo"].id,
               forma_pagamento=FormaPagamento.PIX, status=StatusTitulo.PAGO,
               solicitante_id=d["fin"].id)
    if origem:
        t.origem = origem
    s.add(t)
    s.flush()
    p = Parcela(titulo_id=t.id, numero=1, vencimento=pago_em, valor=total)
    s.add(p)
    s.flush()
    s.add(Pagamento(parcela_id=p.id, conta_bancaria_id=d["conta"].id, data_pagamento=pago_em,
                    valor_pago=total, meio=FormaPagamento.PIX, executado_por=d["fin"].id))
    for obra, v in rateio:
        s.add(Rateio(titulo_id=t.id, obra_id=obra.id, valor=Decimal(v),
                     percentual=(Decimal(v) / total * 100).quantize(Decimal("0.0001"))))
    s.flush()
    return t


def _linhas(s, t):
    return {(r.obra_id, r.categoria_id): Decimal(r.valor) for r in
            s.scalars(select(Rateio).where(Rateio.titulo_id == t.id)).all()}


def _devolver(d, t, valor, motivo="fornecedor não tinha o material"):
    return pagamento_devolvido(d["s"], t.id, valor=valor, data=date.today().isoformat(),
                               conta_bancaria_id=d["conta"].id, motivo=motivo, usuario=d["fin"])


def test_devolucao_parcial_tira_do_custo_so_o_que_voltou(base):
    d, s = base, base["s"]
    t = _pago(d, "SP-1", [(d["obra_a"], "1000.00")])
    r = _devolver(d, t, "300,00")
    assert r["devolvido"] == "300.00" and r["ficou_como_custo"] == "700.00"
    linhas = _linhas(s, t)
    assert linhas[(d["obra_a"].id, None)] == Decimal("700.00"), "o resto continua como custo"
    assert linhas[(d["obra_a"].id, d["devol"].id)] == Decimal("300.00")
    mov = s.get(Movimentacao, r["movimentacao_id"])
    assert mov.tipo == "PAGAMENTO_DEVOLVIDO" and mov.valor == Decimal("300.00")
    assert mov.conta_destino_id == d["conta"].id and mov.categoria_id == d["devol"].id
    assert mov.obra_id == d["obra_a"].id
    ev = s.execute(text("SELECT count(*) FROM eventos WHERE entidade_tipo='titulo' "
                        "AND entidade_id=:i AND acao='PAGAMENTO_DEVOLVIDO'"), {"i": t.id}).scalar()
    assert ev == 1, "a devolução fica na trilha do título"


def test_devolucao_total_em_duas_vezes_e_depois_recusa(base):
    d, s = base, base["s"]
    t = _pago(d, "SP-2", [(d["obra_a"], "600.00"), (d["obra_b"], "400.00")])
    _devolver(d, t, "500")
    linhas = _linhas(s, t)
    # Repartido na proporção: 300 da A, 200 da B.
    assert linhas[(d["obra_a"].id, d["devol"].id)] == Decimal("300.00")
    assert linhas[(d["obra_b"].id, d["devol"].id)] == Decimal("200.00")
    r = _devolver(d, t, "500,00")
    assert r["devolvido_no_total"] == "1000.00" and r["ficou_como_custo"] == "0.00"
    linhas = _linhas(s, t)
    assert (d["obra_a"].id, None) not in linhas and (d["obra_b"].id, None) not in linhas, \
        "linha de custo zerada sai do rateio"
    assert sum(linhas.values()) == Decimal("1000.00"), "o rateio continua fechando no total"
    with pytest.raises(ErroValidacao, match="passa do que ainda pode"):
        _devolver(d, t, "0,01")


def test_recusa_valor_acima_do_pago_titulo_nao_pago_e_espelho_do_omie(base):
    d, s = base, base["s"]
    t = _pago(d, "SP-3", [(d["obra_a"], "100.00")])
    with pytest.raises(ErroValidacao, match="passa do que ainda pode"):
        _devolver(d, t, "100,01")
    with pytest.raises(ErroValidacao, match="Diga o que aconteceu"):
        _devolver(d, t, "10", motivo="x")
    t.status = StatusTitulo.APROVADO
    s.flush()
    with pytest.raises(ErroValidacao, match="Só título pago"):
        _devolver(d, t, "10")
    espelho = _pago(d, "SP-4", [(d["obra_a"], "100.00")], origem="OMIE_SINCRONIA")
    with pytest.raises(ErroValidacao, match="sincronia com o OMIE"):
        _devolver(d, espelho, "10")
    assert s.scalars(select(Movimentacao)).first() is None, "recusa não deixa movimento"
