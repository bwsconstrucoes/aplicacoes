"""O QUADRO DAS SOLICITAÇÕES (24/12/2026) — abas por assunto, colunas pelo
andamento. Pedido dele: a pessoa do DP vinha do Pipefy e não se achou na lista;
*"tem que manter as duas telas (…) É igual a parte de cadastro dos
colaboradores (…) Férias é pouco usado (…) pode colocar em diversas também."*
"""
from __future__ import annotations

import pytest

from app.apps.erp.core import dp_alertas
from app.apps.erp.core import pessoal_solicitacoes as svc


def test_todo_tipo_tem_um_assunto_e_so_um():
    vistos: dict[str, str] = {}
    for a, _, tipos in svc.ASSUNTOS:
        for t in tipos:
            assert t not in vistos, f"{t} está em {vistos.get(t)} e em {a}"
            vistos[t] = a
    faltam = set(svc.TIPOS) - set(vistos)
    assert not faltam, f"tipo sem aba no quadro: {faltam}"
    assert not set(vistos) - set(svc.TIPOS), "aba com tipo que não existe"


def test_ferias_fica_em_diversas():
    for t in ("FERIAS", "ALTERACAO_FERIAS", "CANCELAMENTO_FERIAS", "DIVERSOS"):
        assert svc.assunto_do_tipo(t) == "DIVERSAS"
    assert svc.assunto_do_tipo("TIPO_QUE_NAO_EXISTE") == "DIVERSAS"


def _est(*passos, pode_encerrar=False):
    return {"passos": list(passos), "pode_encerrar": pode_encerrar}


@pytest.mark.parametrize("situacao,est,coluna", [
    ("ABERTA", None, "A_ATENDER"),
    ("EM_ANALISE", None, "A_ATENDER"),
    ("ATENDIDA", None, "CONCLUIDA"),
    ("RECUSADA", None, "CONCLUIDA"),
    ("CANCELADA", None, "CONCLUIDA"),
    ("EM_ANDAMENTO", None, "DP"),
    ("EM_ANDAMENTO", _est(pode_encerrar=True), "DP"),
    # o e-mail ainda não saiu: é o DP quem tem de mandar
    ("EM_ANDAMENTO", _est({"estado": "FEITO", "quem": "DP"},
                          {"estado": "PENDENTE", "quem": "DP"}), "DP"),
    ("EM_ANDAMENTO", _est({"estado": "FEITO", "quem": "DP"},
                          {"estado": "AGUARDANDO", "quem": "Contabilidade"}), "CONTABILIDADE"),
    ("EM_ANDAMENTO", _est({"estado": "AGUARDANDO", "quem": "DP",
                           "pedido": {"situacao": "COBRADO"}}), "CONTABILIDADE"),
    ("EM_ANDAMENTO", _est({"estado": "AGUARDANDO", "quem": "obra, e o DP valida"}), "OBRA"),
    # o passo opcional (ASO) não segura a coluna
    ("EM_ANDAMENTO", _est({"estado": "AGUARDANDO", "quem": "obra", "opcional": True},
                          {"estado": "PENDENTE", "quem": "DP e Financeiro"}), "DP"),
    # esperando uma data (não é de ninguém de fora): fica com o DP
    ("EM_ANDAMENTO", _est({"estado": "AGUARDANDO", "quem": "agente levanta, DP confirma"}), "DP"),
])
def test_a_coluna_e_de_quem_esta_com_a_bola(situacao, est, coluna):
    assert dp_alertas.coluna_do_quadro(situacao, est) == coluna


def test_as_colunas_cobrem_todo_destino():
    valores = {c for c, _, _ in dp_alertas.COLUNAS_DO_QUADRO}
    assert valores == {"A_ATENDER", "DP", "OBRA", "CONTABILIDADE", "CONCLUIDA"}


@pytest.mark.banco
def test_a_fila_traz_assunto_e_coluna(sessao_real):
    from app.apps.erp.core.auth.service import gerar_hash
    from app.apps.erp.db.models.cadastros import Obra, PerfilUsuario as P, Usuario
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    s = sessao_real
    dp = Usuario(nome="dp-quadro", email="dp@quadro.teste", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-123"),
                 perfil=P.DEPARTAMENTO_PESSOAL)
    o = Obra(codigo="QD-01", nome="Obra do quadro", status="ATIVA")
    s.add_all([dp, o])
    s.flush()
    c = svc_pessoas.salvar(s, {"cpf": "52998224725", "nome": "Pessoa Do Quadro",
                               "obra_id": o.id, "vinculo": "CTPS",
                               "admissao": "2025-01-02"}, dp)
    s.flush()
    p = svc.abrir(s, {"tipo": "DIVERSOS", "colaborador_id": c.id,
                      "descricao": "um pedido qualquer"}, dp)
    fila = svc.listar(s)
    x = next(i for i in fila["solicitacoes"] if i["id"] == p["id"])
    assert x["assunto"] == "DIVERSAS"
    assert x["coluna"] == "A_ATENDER"
    assert [a["valor"] for a in fila["assuntos"]][0] == "ADMISSAO"
    assert len(fila["colunas_do_quadro"]) == 5
