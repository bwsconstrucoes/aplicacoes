"""Solicitações filtradas e somadas NO SERVIDOR, como no Análise de SPs (16/12/2026).

O dono concordou com a lista: abrir em "Pagar", Status Pgt e Status Agend,
contagem em cada caixinha, somas sobre o filtro inteiro (não só sobre a
página), 200 por página, e as ações Agendado / Marcar Pago / QR-Código.

COM BANCO DE VERDADE: o recorte por status é um WHERE, e o dublê não o vê.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import como

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.titulos import solicitacoes as sol
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Fornecedor, Obra, PerfilUsuario as P,
    Projeto, RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    FormaPagamento, Parcela, Rateio, StatusParcela, StatusTitulo, TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco


@pytest.fixture
def cenario(sessao_real):
    s = sessao_real
    eu = Usuario(nome="Marcelo Servidor", email="solsrv1@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Servidor Ltda", cnpj="73160555000174")
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222666000100",
                      razao_social="AREAL DO SERTAO LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.88", descricao="Material srv")
    proj = Projeto(codigo="PROJ-SRV", nome="Projeto servidor")
    s.add_all([eu, emp, forn, cat, proj])
    s.flush()
    banco = ContaBancaria(descricao="Itau Obra SRV", banco_codigo="341", agencia="1",
                          conta="9", empresa_id=emp.id)
    s.add(banco)
    s.flush()
    obra = Obra(codigo="OBRSRV", nome="Obra servidor", empresa_id=emp.id,
                projeto_id=proj.id, conta_bancaria_id=banco.id)
    s.add(obra)
    s.flush()

    def titulo(sp, valor, status=StatusTitulo.APROVADO, venc_dias=3, descricao="cimento",
               forma=FormaPagamento.BOLETO, linha=None):
        t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE, fornecedor_id=forn.id,
                   descricao=descricao, valor_bruto=Decimal(valor),
                   valor_liquido=Decimal(valor),
                   competencia=date.today().replace(day=1), categoria_id=cat.id,
                   forma_pagamento=forma, status=status, solicitante_id=eu.id,
                   empresa_id=emp.id, notas_fiscais=["77"])
        s.add(t)
        s.flush()
        s.add(Rateio(titulo_id=t.id, obra_id=obra.id, valor=Decimal(valor)))
        s.add(Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                      vencimento=date.today() + timedelta(days=venc_dias),
                      status=StatusParcela.ABERTA, linha_digitavel=linha))
        s.flush()
        return t

    return {"s": s, "eu": eu, "banco": banco, "titulo": titulo}


def _so_meus(r, prefixo="SRV"):
    return [m for m in r["magras"].values() if m["numero_sp"].startswith(prefixo)]


def test_abre_em_pagar_e_conta_as_caixinhas(cenario):
    c = cenario
    s = c["s"]
    c["titulo"]("SRV001", "100")
    c["titulo"]("SRV002", "200", venc_dias=-2)                 # atrasada
    c["titulo"]("SRV003", "300", StatusTitulo.AGUARDANDO_APROVACAO)
    c["titulo"]("SRV004", "400", StatusTitulo.CANCELADO)

    r = sol.consultar(s, c["eu"], sol.ler_filtros({"busca": "areal do sertao"}))
    # o padrão é Pagar + Pago Parcial: a em aprovação e a cancelada ficam fora
    assert sorted(m["numero_sp"] for m in _so_meus(r)) == ["SRV001", "SRV002"]
    assert r["resumo"]["total"] == 300.0 and r["resumo"]["a_pagar"] == 300.0
    assert r["resumo"]["qtd_atrasado"] == 1 and r["resumo"]["atrasado"] == 200.0
    # a caixinha do Status Pgt conta a base toda, não só o recorte
    assert r["contagens"]["status_pgt"]["EM_APROVACAO"] >= 1
    assert r["contagens"]["status_pgt"]["CANCELADO"] >= 1

    # a conta vem da obra quando ainda não foi paga nem está em lote
    m = next(x for x in _so_meus(r) if x["numero_sp"] == "SRV001")
    assert m["conta"] == "Itau Obra SRV" and m["agend"] == "AGENDAR"
    assert m["status_pgt"] == "PAGAR" and m["projeto"] == "PROJ-SRV"

    # "status_pgt=" vazio = todos; vírgula exige os dois termos; "-" exclui
    r = sol.consultar(s, c["eu"], sol.ler_filtros({"status_pgt": "", "busca": "areal, srv00"}))
    assert len(_so_meus(r)) == 4
    r = sol.consultar(s, c["eu"], sol.ler_filtros(
        {"status_pgt": "", "busca": "areal -cimento"}))
    assert _so_meus(r) == []


def test_pagina_de_200_e_soma_do_filtro_inteiro(cenario):
    c = cenario
    s = c["s"]
    for i in range(205):
        c["titulo"](f"SRVP{i:03d}", "10", descricao="pagina teste")
    f = sol.ler_filtros({"busca": "pagina teste"})
    r1 = sol.consultar(s, c["eu"], f, pagina=1)
    assert len(r1["ids"]) == 200 and r1["pagina"]["paginas"] == 2
    assert r1["resumo"]["quantidade"] == 205 and r1["resumo"]["total"] == 2050.0
    r2 = sol.consultar(s, c["eu"], f, pagina=2)
    assert len(r2["ids"]) == 5 and r2["pagina"]["de"] == 201
    assert not set(r1["ids"]) & set(r2["ids"])


def test_agendar_marcar_pago_e_codigos(cenario):
    c = cenario
    s = c["s"]
    t1 = c["titulo"]("SRV101", "150", linha="23790000000000000000000000000000000000000000000")
    t2 = c["titulo"]("SRV102", "250", StatusTitulo.AGUARDANDO_APROVACAO)

    r = sol.agendar(s, c["eu"], [t1.id, t2.id], True)
    assert r["mudaram"] == 1                                  # a não liberada não agenda
    assert [x["sp"] for x in r["recusadas"]] == ["SRV102"]
    s.flush()
    r = sol.consultar(s, c["eu"], sol.ler_filtros({"busca": "srv101"}))
    assert _so_meus(r)[0]["agend"] == "AGENDADO"

    cod = sol.codigos(s, c["eu"], [t1.id])
    assert cod[0]["boletos"][0]["linha"].startswith("2379")

    feito = sol.marcar_pago(s, c["eu"], [t1.id, t2.id], c["banco"].id,
                            date.today().isoformat())
    assert feito["pagas"] == ["SRV101"]
    assert [e["sp"] for e in feito["erros"]] == ["SRV102"]     # não liberada volta
    s.flush()
    r = sol.consultar(s, c["eu"], sol.ler_filtros({"status_pgt": "PAGO", "busca": "srv101"}))
    m = _so_meus(r)[0]
    assert m["agend"] == "PAGO" and m["conta"] == "Itau Obra SRV"
    assert m["pago_em"] == date.today().isoformat()

    from app.apps.erp.core.comum.auditoria import ErroValidacao
    with pytest.raises(ErroValidacao):
        sol.marcar_pago(s, c["eu"], [t2.id], c["banco"].id,
                        (date.today() + timedelta(days=1)).isoformat())


def test_rotas(cenario, app_real):
    c = cenario
    t = c["titulo"]("SRV201", "90")
    c["s"].flush()
    cli = como(app_real, c["eu"].id)
    j = cli.get("/erp/api/solicitacoes?busca=srv201").get_json()
    assert j["ok"] is True
    linha = next(x for x in j["titulos"] if x["id"] == t.id)
    assert linha["status_pgt"] == "PAGAR" and linha["agend"] == "AGENDAR"
    assert "anexos" in linha and j["pagina"]["total"] >= 1
    j = cli.post("/erp/api/solicitacoes/acao",
                 json={"acao": "agendado", "titulo_ids": [t.id]}).get_json()
    assert j["ok"] is True, j
    j = cli.get(f"/erp/api/solicitacoes/codigos?ids={t.id}").get_json()
    assert j["ok"] is True and j["itens"][0]["numero_sp"] == "SRV201"
    # o relatório do filtro: todas as linhas, sem o corte da página
    j = cli.get("/erp/api/solicitacoes?busca=srv201&relatorio=1").get_json()
    assert j["ok"] is True and [l["numero_sp"] for l in j["linhas"]] == ["SRV201"]


def test_falta_de_pedido_na_transicao_nao_acende_o_selo_de_risco(cenario):
    """Migrando o financeiro antes do suprimento (17/12/2026), toda conta de
    material vem sem pedido: B1 + A10 somam 30 pontos e acendiam "Risco" em
    tudo. O selo deixa de contá-las; o alerta de verdade continua acendendo."""
    from app.apps.erp.db.models.financeiro import Analise
    c = cenario
    s = c["s"]
    t1 = c["titulo"]("SRV301", "100", descricao="transicao risco")
    t2 = c["titulo"]("SRV302", "100", descricao="transicao risco")
    trans = [{"codigo": "B1", "severidade": "CRITICA", "msg": "x"},
             {"codigo": "A10", "severidade": "CRITICA", "msg": "x"}]
    t1.score_risco = 30
    t2.score_risco = 45
    s.add(Analise(titulo_id=t1.id, motor_versao="t", resultado="APROVACAO_HUMANA",
                  score=30, criticas=trans))
    s.add(Analise(titulo_id=t2.id, motor_versao="t", resultado="APROVACAO_HUMANA", score=45,
                  criticas=trans + [{"codigo": "C7d", "severidade": "CRITICA", "msg": "dup"}]))
    s.flush()
    r = sol.consultar(s, c["eu"], sol.ler_filtros({"busca": "transicao risco"}))
    por_sp = {m["numero_sp"]: m for m in _so_meus(r)}
    assert por_sp["SRV301"]["risco"] == 0 and por_sp["SRV301"]["alerta_risco"] is False
    assert por_sp["SRV302"]["risco"] == 15 and por_sp["SRV302"]["alerta_risco"] is True
    r = sol.consultar(s, c["eu"], sol.ler_filtros({"busca": "transicao risco", "situacoes": "risco"}))
    assert [m["numero_sp"] for m in _so_meus(r)] == ["SRV302"]
