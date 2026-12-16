"""O calendário financeiro do mês (16/12/2026) — recortes, situações e grade."""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import como, hoje

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.pagamentos import service as svc_pag
from app.apps.erp.core.titulos import calendario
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
    eu = Usuario(nome="Marcelo Dono", email="cal1@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Cal Ltda", cnpj="11444777000161")
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222333000181",
                      razao_social="CASA DO CONSTRUTOR LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.92", descricao="Material")
    s.add_all([eu, emp, forn, cat])
    s.flush()
    conta = ContaBancaria(descricao="Bradesco", banco_codigo="237", agencia="1", conta="2",
                          empresa_id=emp.id)
    s.add(conta)
    s.flush()
    obra = Obra(codigo="OBRAC1", nome="Obra", empresa_id=emp.id, conta_bancaria_id=conta.id)
    s.add(obra)
    s.flush()

    def titulo(sp, valor, venc, status=StatusTitulo.APROVADO):
        t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE, fornecedor_id=forn.id,
                   descricao="cimento", valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
                   competencia=venc.replace(day=1), categoria_id=cat.id,
                   forma_pagamento=FormaPagamento.PIX, status=status,
                   solicitante_id=eu.id, empresa_id=emp.id)
        s.add(t)
        s.flush()
        s.add(Rateio(titulo_id=t.id, obra_id=obra.id, valor=Decimal(valor)))
        p = Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor), vencimento=venc,
                    status=StatusParcela.ABERTA)
        s.add(p)
        s.flush()
        return t, p

    return {"s": s, "eu": eu, "conta": conta, "titulo": titulo}


def test_situacoes_e_recortes(c):
    s = c["s"]
    # um mês inteiro no futuro: nada "vencido" por acaso do calendário
    ref = (hoje().replace(day=1) + timedelta(days=40)).replace(day=1)
    meio = ref.replace(day=10)
    c["titulo"]("C001", "100", meio)
    c["titulo"]("C002", "200", meio, status=StatusTitulo.AGUARDANDO_APROVACAO)
    t3, p3 = c["titulo"]("C003", "300", ref.replace(day=20))
    c["titulo"]("C004", "999", meio, status=StatusTitulo.CANCELADO)
    svc_pag.registrar_pagamento(s, parcela_id=p3.id, conta_bancaria_id=c["conta"].id,
                                data_pagamento=hoje(), usuario=c["eu"])

    g = calendario.montar(s, ref.year, ref.month, "geral")
    assert g["kpis"]["total"] == 600.0                 # o cancelado não entra
    assert g["kpis"]["a_vencer"] == 100.0 and g["kpis"]["outros"] == 200.0
    assert g["kpis"]["pago"] == 300.0
    dia = next(d for sem in g["semanas"] for d in sem["dias"] if d["data"] == meio.isoformat())
    assert dia["total"] == 300.0 and set(dia["faixas"]) == {"a_vencer", "outros"}
    assert all(len(sem["dias"]) == 7 for sem in g["semanas"])

    pagar = calendario.montar(s, ref.year, ref.month, "pagar")
    assert {i["numero_sp"] for i in pagar["itens"]} == {"C001", "C002"}

    # pagas: pela data em que saiu do banco (hoje), não pelo vencimento
    pagas = calendario.montar(s, hoje().year, hoje().month, "pagas")
    assert [i["numero_sp"] for i in pagas["itens"]] == ["C003"]
    assert pagas["itens"][0]["data"] == hoje().isoformat()


def test_vencido_e_agendado(c):
    s = c["s"]
    ontem = hoje() - timedelta(days=1)
    _, p1 = c["titulo"]("C011", "50", ontem)
    _, p2 = c["titulo"]("C012", "70", hoje() + timedelta(days=1))
    p2.status = StatusParcela.AGENDADA
    s.flush()
    sit = {}
    for ano, mes in {(ontem.year, ontem.month), (p2.vencimento.year, p2.vencimento.month)}:
        for i in calendario.montar(s, ano, mes, "geral", hoje=hoje())["itens"]:
            sit[i["numero_sp"]] = i["situacao"]
    assert sit == {"C011": "vencido", "C012": "agendado"}


def test_rotas(c, app_real):
    cli = como(app_real, c["eu"].id)
    assert cli.get("/erp/calendario").status_code == 200
    r = cli.get(f"/erp/api/calendario?ano={hoje().year}&mes={hoje().month}&recorte=pagar").get_json()
    assert r["ok"] and r["recorte"] == "pagar"
    assert cli.get("/erp/api/calendario?ano=2026&mes=13").status_code == 400
