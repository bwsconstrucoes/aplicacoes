"""A DRE gerencial soma também as MOVIMENTAÇÕES de resultado (20/12/2026).

Tarifa, rendimento e juros por atraso são movimentação, não título. A DRE só
lia título — ficavam de fora, calados. Transferência, aporte e a entrada não
contabilizada (FLUXO, 9.1.02) continuam fora.
"""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import pytest
from conftest import hoje

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.relatorios import dre_gerencial
from app.apps.erp.core.titulos.receber import criar_movimentacao
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Obra, PerfilUsuario as P, Usuario,
)

pytestmark = pytest.mark.banco


def test_dre_soma_movimentacao_de_resultado_e_deixa_fluxo_de_fora(sessao_real):
    s = sessao_real
    eu = Usuario(nome="Diretor", email="dre-mov@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS DRE Ltda", cnpj="73160455000148")
    s.add_all([eu, emp])
    s.flush()
    conta = ContaBancaria(descricao="Conta DRE", banco_codigo="237", agencia="1",
                          conta="7", empresa_id=emp.id)
    obra = Obra(codigo="DREM1", nome="Obra DRE", empresa_id=emp.id)
    def cat(cod, desc, nat, g, gn, sub, subn):
        return Categoria(codigo=cod, descricao=desc, natureza=nat, grupo_codigo=g,
                         grupo_nome=gn, subgrupo_codigo=sub, subgrupo_nome=subn)
    s.add_all([conta, obra,
               cat("1.3.01", "Rendimentos", "RESULTADO", "1", "Receitas",
                   "1.3", "Receitas financeiras"),
               cat("9.1.02", "Entradas e saídas não contabilizadas", "FLUXO", "9",
                   "Movimentações financeiras", "9.1", "Transferências"),
               cat("6.2.01", "Tarifas", "RESULTADO", "6", "Despesas financeiras",
                   "6.2", "Serviços bancários"),
               cat("9.3.01", "Aporte recebido", "FLUXO", "9", "Movimentações financeiras",
                   "9.3", "Aportes")])
    s.flush()
    dia = hoje() - timedelta(days=2)

    def mov(tipo, valor, **kw):
        criar_movimentacao(s, {"tipo": tipo, "valor": valor, "data_movimento": dia.isoformat(),
                               "obra_id": obra.id, **kw}, eu)
    mov("RENDIMENTO", "300", conta_destino_id=conta.id)
    mov("TARIFA", "12.50", conta_origem_id=conta.id)
    # entrada não contabilizada: sem obra, fora da DRE
    criar_movimentacao(s, {"tipo": "RECEBIMENTO_INDEVIDO", "valor": "250000",
                           "data_movimento": dia.isoformat(), "conta_destino_id": conta.id,
                           "motivo_neutra": "recurso que sai depois"}, eu)
    mov("APORTE_RECEBIDO", "99999", conta_destino_id=conta.id)
    s.flush()

    mes = dia.strftime("%Y-%m")
    r = dre_gerencial(s, {"especie": "tudo", "competencia_de": mes, "competencia_ate": mes}, eu)
    assert r["receitas"] == 300.0
    assert r["despesas"] == 12.5
    assert r["resultado_periodo"] == 287.5
    assert r["fluxo"] == [], "aporte e entrada não contabilizada são FLUXO: fora da DRE"
    # a tela de custo ("a pagar", o padrão) mostra só as saídas
    so_saidas = dre_gerencial(s, {"competencia_de": mes, "competencia_ate": mes}, eu)
    assert so_saidas["receitas"] == 0 and so_saidas["despesas"] == 12.5
    # filtro por credor não alcança movimentação
    assert dre_gerencial(s, {"especie": "tudo", "credor_id": 1}, eu)["despesas"] == 0
