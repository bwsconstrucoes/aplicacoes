"""Contas a pagar: atraso por faixa e maiores credores (16/12/2026)."""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import como, hoje

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.pagamentos import service as svc_pag
from app.apps.erp.core.relatorios import contas_a_pagar
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Fornecedor, Obra, PerfilUsuario as P,
    RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    FormaPagamento, Parcela, Rateio, StatusParcela, StatusTitulo, TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco


@pytest.fixture
def c(sessao_real):
    s = sessao_real
    eu = Usuario(nome="Marcelo Dono", email="rel1@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Rel Ltda", cnpj="73160355000111")
    # o MESMO CNPJ cadastrado duas vezes, com nomes diferentes
    f1 = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11.222.333/0001-81",
                    razao_social="CASA DO CONSTRUTOR LTDA",
                    regime_tributario=RegimeTributario.NAO_INFORMADO)
    f2 = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222333000181X",
                    razao_social="CASA DO CONSTRUTOR",
                    regime_tributario=RegimeTributario.NAO_INFORMADO)
    f3 = Fornecedor(tipo_pessoa=TipoPessoa.PF, cnpj_cpf="52998224725",
                    razao_social="JOAO PEDREIRO", regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.93", descricao="Material")
    s.add_all([eu, emp, f1, f2, f3, cat])
    s.flush()
    conta = ContaBancaria(descricao="Bradesco", banco_codigo="237", agencia="1", conta="2",
                          empresa_id=emp.id)
    s.add(conta)
    s.flush()
    obra = Obra(codigo="OBRAR1", nome="Obra", empresa_id=emp.id)
    s.add(obra)
    s.flush()

    def titulo(sp, valor, venc, forn):
        t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE, fornecedor_id=forn.id,
                   descricao="x", valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
                   competencia=hoje().replace(day=1), categoria_id=cat.id,
                   forma_pagamento=FormaPagamento.PIX, status=StatusTitulo.APROVADO,
                   solicitante_id=eu.id, empresa_id=emp.id)
        s.add(t)
        s.flush()
        s.add(Rateio(titulo_id=t.id, obra_id=obra.id, valor=Decimal(valor)))
        p = Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor), vencimento=venc,
                    status=StatusParcela.ABERTA)
        s.add(p)
        s.flush()
        return t, p

    return {"s": s, "eu": eu, "conta": conta, "f1": f1, "f2": f2, "f3": f3, "titulo": titulo}


def test_faixas_e_credores_por_documento(c):
    s = c["s"]
    c["titulo"]("R001", "100", hoje() - timedelta(days=3), c["f1"])     # 1-7
    c["titulo"]("R002", "200", hoje() - timedelta(days=40), c["f2"])    # 31-60
    c["titulo"]("R003", "50", hoje() + timedelta(days=5), c["f3"])      # a vencer em 7 dias
    c["titulo"]("R004", "30", hoje() + timedelta(days=30), c["f3"])
    r = contas_a_pagar(s, {}, c["eu"], recorte="pagar", hoje=hoje())
    k = r["kpis"]
    assert k["quantidade"] == 4 and k["total"] == 380.0 and k["ticket_medio"] == 95.0
    assert k["total_atrasado"] == 300.0 and k["atrasados"] == 2
    assert k["total_proximos_7"] == 50.0
    fx = {f["faixa"]: f["total"] for f in r["faixas"]}
    assert fx["1-7"] == 100.0 and fx["31-60"] == 200.0 and fx["em_dia"] == 80.0
    topo = r["credores"][0]
    assert topo["documento"] == "11222333000181" and topo["total"] == 300.0
    assert topo["quantidade"] == 2 and topo["atrasado"] == 300.0


def test_pagas_no_periodo_com_atraso(c):
    s = c["s"]
    _, p = c["titulo"]("R011", "100", hoje() - timedelta(days=10), c["f3"])
    svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["conta"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    r = contas_a_pagar(s, {"pago_de": (hoje() - timedelta(days=1)).isoformat(),
                           "pago_ate": hoje().isoformat()}, c["eu"], recorte="pagas", hoje=hoje())
    assert r["kpis"]["total"] == 100.0 and r["kpis"]["atrasados"] == 1
    assert {f["faixa"]: f["quantidade"] for f in r["faixas"]}["8-15"] == 1


def test_rota(c, app_real):
    cli = como(app_real, c["eu"].id)
    r = cli.post("/erp/api/relatorios", json={"tipo": "pagar", "recorte": "pagas"}).get_json()
    assert r["ok"] and r["pagar"]["recorte"] == "pagas"
    assert cli.post("/erp/api/relatorios", json={"tipo": "pagar", "recorte": "x"}).status_code == 400
