"""A lista de títulos com o jeito da tela de Solicitações (16/12/2026).

O dono: *"eu gostaria que o ERP fosse adaptado para o que já estamos
habituados. A princípio as telas de Solicitações e Lote são as principais."*

COM BANCO DE VERDADE: preferências (migração 151), as colunas que saem de
pagamentos e lotes, e o "Enviar ao lote".
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import como

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.comum import preferencias
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.pagamentos import lotes
from app.apps.erp.core.titulos import lista_extras
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Fornecedor, Obra, PerfilUsuario as P,
    Projeto, RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    FormaPagamento, Pagamento, Parcela, Rateio, StatusParcela, StatusTitulo,
    TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco


@pytest.fixture
def cenario(sessao_real):
    s = sessao_real
    eu = Usuario(nome="Marcelo Dono", email="solic1@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    outro = Usuario(nome="Ana Financeiro", email="solic2@teste.local", ativo=True,
                    senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Solic Ltda", cnpj="73160055000132")
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222333000181",
                      razao_social="CASA DO CONSTRUTOR LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.89", descricao="Material")
    proj = Projeto(codigo="PROJ-T", nome="Projeto teste")
    s.add_all([eu, outro, emp, forn, cat, proj])
    s.flush()
    obra = Obra(codigo="OBRAS1", nome="Obra solic", empresa_id=emp.id, projeto_id=proj.id)
    banco = ContaBancaria(descricao="Bradesco BWS", banco_codigo="237", agencia="1",
                          conta="2", empresa_id=emp.id)
    s.add_all([obra, banco])
    s.flush()

    def titulo(sp, valor, status=StatusTitulo.APROVADO):
        t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE, fornecedor_id=forn.id,
                   descricao="cimento", valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
                   competencia=date.today().replace(day=1), categoria_id=cat.id,
                   forma_pagamento=FormaPagamento.BOLETO, status=status,
                   solicitante_id=eu.id, empresa_id=emp.id, notas_fiscais=["123"])
        s.add(t)
        s.flush()
        s.add(Rateio(titulo_id=t.id, obra_id=obra.id, valor=Decimal(valor)))
        s.add(Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                      vencimento=date.today() + timedelta(days=3),
                      status=StatusParcela.ABERTA))
        s.flush()
        return t

    return {"s": s, "eu": eu, "outro": outro, "banco": banco, "titulo": titulo}


def _recarregar(s, ids):
    from app.apps.erp.core.titulos.service import _com_carregamentos
    from sqlalchemy import select
    s.expire_all()
    return s.scalars(_com_carregamentos(select(Titulo).where(Titulo.id.in_(ids)))).all()


def test_preferencias_por_pessoa(cenario):
    c = cenario
    s = c["s"]
    assert preferencias.ler(s, c["eu"].id, "titulos") == {}
    assert preferencias.gravar(s, c["eu"].id, "titulos", {"colunas": ["forma"]}) is True
    preferencias.gravar(s, c["eu"].id, "titulos", {"colunas": ["nf"]})
    assert preferencias.ler(s, c["eu"].id, "titulos") == {"colunas": ["nf"]}
    # a de uma pessoa não vaza para a outra
    assert preferencias.ler(s, c["outro"].id, "titulos") == {}
    with pytest.raises(ErroValidacao):
        preferencias.gravar(s, c["eu"].id, "../x", {})
    with pytest.raises(ErroValidacao):
        preferencias.gravar(s, c["eu"].id, "titulos", {"x": "a" * 30000})


def test_enviar_ao_lote_e_colunas(cenario):
    c = cenario
    s = c["s"]
    t1, t2 = c["titulo"]("SPS001", "100"), c["titulo"]("SPS002", "200")
    t3 = c["titulo"]("SPS003", "300", StatusTitulo.AGUARDANDO_APROVACAO)
    r = lotes.enviar_titulos(s, [t1.id, t2.id, t3.id], c["eu"])
    assert sorted(r["incluidas"]) == ["SPS001", "SPS002"]
    assert len(r["recusadas"]) == 1          # o não liberado volta com motivo
    assert r["lote_nome"].startswith("Lote de Marcelo")

    # do ponto de vista de quem enviou: no MEU lote; da outra pessoa: de outro
    meus = lista_extras.extras(s, _recarregar(s, [t1.id, t3.id]), c["eu"])
    assert meus[t1.id]["lote"]["meu"] is True
    assert meus[t3.id]["lote"] is None
    deles = lista_extras.extras(s, _recarregar(s, [t1.id]), c["outro"])
    assert deles[t1.id]["lote"]["meu"] is False

    e = meus[t1.id]
    assert e["forma"] == "BOLETO" and e["cpf_cnpj"] == "11222333000181"
    assert e["solicitante"] == "Marcelo Dono" and e["projeto"] == "PROJ-T"
    assert e["nf"] == "123" and e["agendamento"] == "ABERTA" and e["pago_em"] is None

    # mandar de novo para o MESMO grupo: volta (não entra duas vezes)
    r2 = lotes.enviar_titulos(s, [t1.id], c["eu"], lote_id=r["lote_id"])
    assert r2["incluidas"] == [] and len(r2["recusadas"]) == 1
    # mas a mesma SP pode estar no lote de outra pessoa (como no Análise de SPs)
    r3 = lotes.enviar_titulos(s, [t1.id], c["outro"])
    assert len(r3["incluidas"]) == 1
    s.flush()
    deles = lista_extras.extras(s, _recarregar(s, [t1.id]), c["outro"])
    assert deles[t1.id]["lote"]["meu"] is True
    assert deles[t1.id]["lote"]["outros"] == ["Marcelo Dono"]


def test_conta_e_data_do_pagamento(cenario):
    c = cenario
    s = c["s"]
    t = c["titulo"]("SPS010", "500")
    p = t.parcelas[0] if t.parcelas else s.query(Parcela).filter_by(titulo_id=t.id).one()
    s.add(Pagamento(parcela_id=p.id, conta_bancaria_id=c["banco"].id,
                    data_pagamento=date.today() - timedelta(days=1),
                    valor_pago=Decimal("500"), meio=FormaPagamento.BOLETO))
    s.flush()
    e = lista_extras.extras(s, _recarregar(s, [t.id]), c["eu"])[t.id]
    assert e["conta"] == "Bradesco BWS"
    assert e["pago_em"] == (date.today() - timedelta(days=1)).isoformat()


def test_rotas(cenario, app_real):
    c = cenario
    t = c["titulo"]("SPS020", "100")
    c["s"].flush()
    cli = como(app_real, c["eu"].id)
    r = cli.post("/erp/api/preferencias?chave=titulos", json={"valor": {"colunas": ["forma"]}})
    assert r.get_json()["gravou"] is True
    assert cli.get("/erp/api/preferencias?chave=titulos").get_json()["valor"] == {"colunas": ["forma"]}
    r = cli.post("/erp/api/titulos/enviar-ao-lote", json={"titulo_ids": [t.id]})
    assert r.get_json()["incluidas"] == ["SPS020"]
    lista = cli.get("/erp/api/titulos?status=APROVADO").get_json()["titulos"]
    linha = next(x for x in lista if x["id"] == t.id)
    assert linha["lote"]["meu"] is True and linha["forma"] == "BOLETO"
