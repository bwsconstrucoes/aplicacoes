"""A tela de Lote com o jeito do Análise de SPs (16/12/2026).

Cada pessoa tem o seu lote, em grupos (um grupo = um lote do ERP aberto que
ela criou). COM BANCO DE VERDADE: as ações mexem em itens de lote e no estado
da parcela.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import como

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.pagamentos import lotes, meu_lote
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Fornecedor, Obra, PerfilUsuario as P,
    RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    FormaPagamento, Lote, Parcela, Rateio, StatusParcela, StatusTitulo, TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco


@pytest.fixture
def c(sessao_real):
    s = sessao_real
    eu = Usuario(nome="Marcelo Dono", email="lote1@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    ana = Usuario(nome="Ana Financeiro", email="lote2@teste.local", ativo=True,
                  senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Lote Ltda", cnpj="11444777000161")
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222333000181",
                      razao_social="CASA DO CONSTRUTOR LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.90", descricao="Material")
    s.add_all([eu, ana, emp, forn, cat])
    s.flush()
    brad = ContaBancaria(descricao="Bradesco BWS", banco_codigo="237", agencia="1", conta="2",
                         empresa_id=emp.id)
    sicr = ContaBancaria(descricao="Sicredi LC", banco_codigo="748", agencia="1", conta="3",
                         empresa_id=emp.id)
    s.add_all([brad, sicr])
    s.flush()
    o1 = Obra(codigo="OBRAL1", nome="Obra um", empresa_id=emp.id, conta_bancaria_id=brad.id)
    o2 = Obra(codigo="OBRAL2", nome="Obra dois", empresa_id=emp.id, conta_bancaria_id=sicr.id)
    s.add_all([o1, o2])
    s.flush()

    def titulo(sp, valor, obra, status=StatusTitulo.APROVADO):
        t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE, fornecedor_id=forn.id,
                   descricao="cimento", valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
                   competencia=date.today().replace(day=1), categoria_id=cat.id,
                   forma_pagamento=FormaPagamento.PIX, status=status,
                   solicitante_id=eu.id, empresa_id=emp.id)
        s.add(t)
        s.flush()
        s.add(Rateio(titulo_id=t.id, obra_id=obra.id, valor=Decimal(valor)))
        p = Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                    vencimento=date.today() + timedelta(days=2), status=StatusParcela.ABERTA)
        s.add(p)
        s.flush()
        return t, p

    return {"s": s, "eu": eu, "ana": ana, "o1": o1, "o2": o2, "titulo": titulo}


def test_grupos_totais_e_conta_da_obra(c):
    s = c["s"]
    (t1, p1), (t2, p2) = c["titulo"]("L001", "100", c["o1"]), c["titulo"]("L002", "250", c["o2"])
    c["titulo"]("L003", "75", c["o1"])          # liberada fora de lote
    lotes.enviar_titulos(s, [t1.id, t2.id], c["eu"], nome="Pagamentos de hoje")
    d = meu_lote.montar(s, c["eu"])
    assert d["meu"] and d["quantidade"] == 2 and d["total"] == 350.0
    g = d["grupos"][0]
    assert g["nome"] == "Pagamentos de hoje" and g["a_pagar"] == 350.0
    contas = {x["numero_sp"]: x["conta"] for x in g["itens"]}
    assert contas == {"L001": "Bradesco BWS", "L002": "Sicredi LC"}
    assert any(x["numero_sp"] == "L003" for x in d["fora_de_lote"]["itens"])
    # o lote da Ana está vazio, e ela vê o meu escolhendo o dono
    assert meu_lote.montar(s, c["ana"])["quantidade"] == 0
    assert meu_lote.montar(s, c["ana"], dono_id=c["eu"].id)["quantidade"] == 2


def test_agendar_mover_organizar_limpar(c):
    s = c["s"]
    (t1, p1), (t2, p2) = c["titulo"]("L011", "100", c["o1"]), c["titulo"]("L012", "250", c["o2"])
    lotes.enviar_titulos(s, [t1.id, t2.id], c["eu"])
    assert meu_lote.agendar(s, c["eu"], [p1.id], True) == 1
    assert s.get(Parcela, p1.id).status == StatusParcela.AGENDADA
    assert meu_lote.agendar(s, c["eu"], [p1.id], False) == 1

    r = meu_lote.mover(s, c["eu"], [p2.id], nome="Urgentes")
    assert r["incluidas"] == [p2.id]
    nomes = [g["nome"] for g in meu_lote.montar(s, c["eu"])["grupos"]]
    assert "Urgentes" in nomes

    org = meu_lote.organizar_por_conta(s, c["eu"])
    assert len(org["grupos"]) == 2
    grupos = meu_lote.montar(s, c["eu"])["grupos"]
    assert len(grupos) == 2                      # os vazios saíram
    assert {g["conta"] for g in grupos} == {"Bradesco BWS", "Sicredi LC"}

    # paga -> "Remover pagos" tira; cancelada -> "Remover cancelados" tira
    s.get(Parcela, p1.id).status = StatusParcela.PAGA
    s.get(Titulo, t2.id).status = StatusTitulo.CANCELADO
    s.flush()
    assert meu_lote.limpar(s, c["eu"], "pagos") == 1
    assert meu_lote.limpar(s, c["eu"], "cancelados") == 1
    assert meu_lote.montar(s, c["eu"])["quantidade"] == 0


def test_compartilhar_colar_e_lote_fechado_nao_segura(c):
    s = c["s"]
    t1, p1 = c["titulo"]("L021", "100", c["o1"])
    r = meu_lote.novo_por_texto(s, c["eu"], "Pagar as SPs L021 e 999999, obrigado")
    assert r["incluidas"] == []                  # "L021" não é número de SP
    assert r["nao_encontradas"] == ["999999"]
    t2, p2 = c["titulo"]("002345", "80", c["o1"])
    r = meu_lote.novo_por_texto(s, c["eu"], "segue: SP 2345")
    assert r["incluidas"] == ["002345"]
    # COMPARTILHAR (como no Análise de SPs): vai para o lote da Ana e continua no meu
    rc = meu_lote.compartilhar(s, c["eu"], c["ana"].id, [p2.id])
    assert rc["quantas"] == 1 and rc["tiradas"] == 0
    da_ana = meu_lote.montar(s, c["ana"])
    assert da_ana["quantidade"] == 1
    assert da_ana["grupos"][0]["nome"].startswith("Enviado por ")
    meu = meu_lote.montar(s, c["eu"])
    assert meu["quantidade"] == 1
    assert meu["grupos"][0]["itens"][0]["tambem_em"] == [c["ana"].nome]
    # agendar no meu lote não mexe no item do lote dela (a parcela é a mesma)
    assert meu_lote.agendar(s, c["ana"], [p2.id], True) == 1
    # e "tirar do meu" ao compartilhar de novo deixa só no dela
    rc = meu_lote.compartilhar(s, c["eu"], c["ana"].id, [p2.id], tirar_do_meu=True)
    assert rc["tiradas"] == 1
    assert meu_lote.montar(s, c["eu"])["quantidade"] == 0
    assert meu_lote.montar(s, c["ana"])["quantidade"] == 2       # dois grupos "Enviado por"
    with pytest.raises(ErroValidacao):
        meu_lote.compartilhar(s, c["eu"], c["eu"].id, [p2.id])
    # lote cancelado não impede a SP de entrar num lote novo
    s.get(Lote, r["lote_id"]).status = "CANCELADO"
    s.flush()
    r2 = lotes.enviar_titulos(s, [t2.id], c["eu"])
    assert r2["incluidas"] == ["002345"]


def test_rotas_e_apagar_lote(c, app_real):
    s = c["s"]
    t1, p1 = c["titulo"]("L031", "100", c["o1"])
    r = lotes.enviar_titulos(s, [t1.id], c["eu"])
    s.flush()
    cli = como(app_real, c["eu"].id)
    assert cli.get("/erp/lote").status_code == 200
    assert cli.get("/erp/api/lote").get_json()["quantidade"] == 1
    assert cli.post("/erp/api/lote/acao", json={"acao": "agendado",
                                                "parcela_ids": [p1.id]}).get_json()["mudaram"] == 1
    assert cli.post("/erp/api/lote/acao", json={"acao": "xyz"}).status_code == 400
    # apagar lote quebrava sempre (modelo com nome errado) — 16/12/2026
    assert cli.delete(f"/erp/api/lotes/{r['lote_id']}").get_json()["ok"] is True
