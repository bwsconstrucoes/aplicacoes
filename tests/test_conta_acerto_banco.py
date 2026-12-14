"""Conta de acerto com o parceiro (migração 149, 14/12/2026).

O dono, depois do diagnóstico da Sicredi LC: no OMIE a conta "Distribuição"
registrava, sem dono nem regra, o que o PARCEIRO pagou de contas da obra. No
ERP isso vira uma conta de outro tipo: o que o parceiro pagou sai dela como
pagamento normal; o que a BWS devolveu entra por transferência; o saldo é o
acerto. Decisão dele: *"vai só utilizar essa conta de acerto com o parceiro em
situações bem específicas. Até porque o que ficou para trás ficou."*

COM BANCO DE VERDADE: a coluna `tipo` não está no modelo do ORM (de propósito)
e só existe depois da migração.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import como

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.cadastros import acerto_parceiro
from app.apps.erp.core.cadastros import contas as svc_contas
from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado, ErroValidacao
from app.apps.erp.core.pagamentos.service import registrar_pagamento
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Fornecedor, Obra, PerfilUsuario as P,
    RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    FormaPagamento, Movimentacao, Parcela, Rateio, StatusParcela, StatusTitulo,
    TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco


@pytest.fixture
def cenario(sessao_real):
    s = sessao_real
    quem = Usuario(nome="Financeiro", email="acerto@teste.local", ativo=True,
                   senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Acerto Ltda", cnpj="11444777000161")
    parceiro = Fornecedor(tipo_pessoa=TipoPessoa.PF, cnpj_cpf="52998224725",
                          razao_social="LEONARDO PARCEIRO DE TESTE",
                          regime_tributario=RegimeTributario.NAO_INFORMADO)
    loja = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222333000181",
                      razao_social="CASA DO CONSTRUTOR LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.88", descricao="Material")
    s.add_all([quem, emp, parceiro, loja, cat])
    s.flush()
    pe18 = Obra(codigo="PE18", nome="Escola PE-18", empresa_id=emp.id)
    suape = Obra(codigo="SUAPE", nome="Creche Suape", empresa_id=emp.id)
    banco = ContaBancaria(descricao="Sicredi LC", banco_codigo="748",
                          agencia="1", conta="2", empresa_id=emp.id)
    s.add_all([pe18, suape, banco])
    s.flush()
    return {"s": s, "quem": quem, "emp": emp, "parceiro": parceiro, "loja": loja,
            "cat": cat, "pe18": pe18, "suape": suape, "banco": banco}


def _titulo(c, sp, valor, rateio):
    s = c["s"]
    t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE,
               fornecedor_id=c["loja"].id, descricao="cimento",
               valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
               competencia=date.today().replace(day=1), categoria_id=c["cat"].id,
               forma_pagamento=FormaPagamento.PIX, status=StatusTitulo.APROVADO,
               solicitante_id=c["quem"].id, empresa_id=c["emp"].id)
    s.add(t)
    s.flush()
    for obra, v in rateio:
        s.add(Rateio(titulo_id=t.id, obra_id=obra.id, valor=Decimal(v)))
    p = Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                vencimento=date.today() + timedelta(days=5),
                status=StatusParcela.ABERTA)
    s.add(p)
    s.flush()
    return p


def _acerto(c):
    return svc_contas.criar(c["s"], {
        "tipo": "ACERTO_PARCEIRO", "descricao": "Acerto com Leonardo",
        "empresa_id": c["emp"].id,
        "parceiro_fornecedor_id": c["parceiro"].id}, c["quem"])


def test_cria_sem_banco_agencia_e_conta(cenario):
    c = cenario
    conta = _acerto(c)
    lista = {x["id"]: x for x in svc_contas.listar(c["s"])}
    assert lista[conta.id]["tipo"] == "ACERTO_PARCEIRO"
    assert lista[conta.id]["parceiro_fornecedor_id"] == c["parceiro"].id
    # não tem dado bancário: nada para copiar e mandar a cliente
    assert lista[conta.id]["texto_para_copiar"] == ""
    assert lista[c["banco"].id]["tipo"] == "BANCARIA"
    assert lista[c["banco"].id]["texto_para_copiar"]
    assert svc_contas.contas_de_acerto(c["s"]) == {conta.id}


def test_exige_descricao_e_empresa(cenario):
    c = cenario
    with pytest.raises(ErroValidacao, match="descrição"):
        svc_contas.criar(c["s"], {"tipo": "ACERTO_PARCEIRO",
                                  "empresa_id": c["emp"].id}, c["quem"])
    with pytest.raises(ErroValidacao, match="empresa"):
        svc_contas.criar(c["s"], {"tipo": "ACERTO_PARCEIRO",
                                  "descricao": "Acerto"}, c["quem"])


def test_conta_de_acerto_nao_tem_pix(cenario):
    c = cenario
    conta = _acerto(c)
    with pytest.raises(ErroValidacao, match="Pix"):
        svc_contas.acrescentar_pix(c["s"], conta.id, tipo="CPF",
                                   chave="52998224725")


def test_extrato_saldo_e_por_obra(cenario):
    c = cenario
    s = c["s"]
    conta = _acerto(c)
    # o parceiro pagou duas contas da BWS: uma de PE18, outra repartida
    p1 = _titulo(c, "SPAC0001", "1000", [(c["pe18"], "1000")])
    p2 = _titulo(c, "SPAC0002", "600", [(c["pe18"], "200"), (c["suape"], "400")])
    ontem = date.today() - timedelta(days=1)
    registrar_pagamento(s, parcela_id=p1.id, conta_bancaria_id=conta.id,
                        data_pagamento=ontem - timedelta(days=5), usuario=c["quem"])
    registrar_pagamento(s, parcela_id=p2.id, conta_bancaria_id=conta.id,
                        data_pagamento=ontem - timedelta(days=4), usuario=c["quem"])
    # a BWS devolveu 700 a partir do banco
    s.add(Movimentacao(tipo="TRANSFERENCIA", conta_origem_id=c["banco"].id,
                       conta_destino_id=conta.id, valor=Decimal("700"),
                       data_movimento=ontem, descricao="Devolução ao parceiro",
                       obra_id=c["pe18"].id))
    s.flush()

    e = acerto_parceiro.extrato(s, conta.id)
    assert e["conta"]["parceiro"] == "LEONARDO PARCEIRO DE TESTE"
    assert Decimal(e["totais"]["pago_pelo_parceiro"]) == Decimal("1600")
    assert Decimal(e["totais"]["devolvido"]) == Decimal("700")
    assert Decimal(e["totais"]["a_devolver"]) == Decimal("900")

    obras = {o["obra"]: o for o in e["por_obra"]}
    assert Decimal(obras["PE18 · Escola PE-18"]["pago_pelo_parceiro"]) == Decimal("1200")
    assert Decimal(obras["PE18 · Escola PE-18"]["devolvido"]) == Decimal("700")
    assert Decimal(obras["SUAPE · Creche Suape"]["pago_pelo_parceiro"]) == Decimal("400")

    # saldo corrido: -1000, -1600, -900
    assert [Decimal(l["saldo"]) for l in e["lancamentos"]] == [
        Decimal("-1000"), Decimal("-1600"), Decimal("-900")]
    assert e["lancamentos"][0]["contraparte"] == "CASA DO CONSTRUTOR LTDA"
    assert e["lancamentos"][-1]["contraparte"] == "Sicredi LC"


def test_conta_de_banco_nao_abre_como_acerto(cenario):
    c = cenario
    with pytest.raises(ErroNaoEncontrado):
        acerto_parceiro.extrato(c["s"], c["banco"].id)


def test_conciliacao_nao_oferece_a_conta_de_acerto(cenario, app_real):
    c = cenario
    conta = _acerto(c)
    c["s"].flush()
    cli = como(app_real, c["quem"].id)
    r = cli.get("/erp/api/conciliacao/painel")
    ids = {x["id"] for x in r.get_json()["contas"]}
    assert c["banco"].id in ids
    assert conta.id not in ids
    r = cli.get(f"/erp/api/contas/{conta.id}/acerto")
    assert r.get_json()["ok"] is True
    assert cli.get(f"/erp/api/contas/{c['banco'].id}/acerto").status_code == 404
