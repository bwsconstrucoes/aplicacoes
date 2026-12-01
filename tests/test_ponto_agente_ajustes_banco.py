# -*- coding: utf-8 -*-
"""O agente aprova o ajuste de batida CRÍVEL (01/12/2026). O dono: *"os ajustes
críveis a gente pode deixar já pelo agente e marcar que o agente fez."*
Reusa o mundo de test_ponto_gestao_banco."""
from __future__ import annotations

import pytest
from sqlalchemy import text

from tests.test_ponto_gestao_banco import (CPF_JOAO, _entrar_no_app, _schema_ponto2,  # noqa: F401
                                           _segunda_passada, app, bater_via_chave, dia_util,
                                           local, mundo)

pytestmark = pytest.mark.banco


def test_o_agente_aprova_o_crivel_e_deixa_o_dia_inteiro_para_gente(app, mundo, banco, monkeypatch):
    from app.apps.ponto import db as ponto_db
    from app.apps.ponto.core import agente_ajustes
    seg = _segunda_passada()
    ter = dia_util(seg, 1)
    for h in ((7, 0), (11, 0), (12, 0)):                  # segunda: só faltou a saída
        bater_via_chave(app, CPF_JOAO, local(seg, *h))
    cel = _entrar_no_app(app, CPF_JOAO, monkeypatch, excecao=True)
    um = cel.post("/ponto/app/api/pedidos/ajuste-do-dia", json={
        "horarios": [f"{seg}T17:00:00"], "motivo": "ESQUECI", "obra": "PG-A"})
    assert um.status_code == 201, um.get_json()
    dia_todo = cel.post("/ponto/app/api/pedidos/ajuste-do-dia", json={   # terça: o dia inteiro
        "horarios": [f"{ter}T07:00:00", f"{ter}T11:00:00", f"{ter}T12:00:00", f"{ter}T17:00:00"],
        "motivo": "ESQUECI", "obra": "PG-A"})
    assert dia_todo.status_code == 201, dia_todo.get_json()
    id_crivel = um.get_json()["pedidos"][0]["id"]

    with ponto_db.conexao() as conn:
        assert [int(i["id"]) for i in agente_ajustes.criveis(conn)] == [id_crivel]
        r = agente_ajustes.aprovar_criveis(conn)
    assert r["aprovados"] == 1 and r["falharam"] == 0
    with banco.connect() as conn:
        linhas = {l.id: l for l in conn.execute(text(
            "SELECT id, status, dp_nome FROM ponto.ocorrencias WHERE tipo = 'AJUSTE_BATIDA'")).all()}
        assert linhas[id_crivel].status == "APROVADA"
        assert linhas[id_crivel].dp_nome == agente_ajustes.NOME, "fica marcado que foi o agente"
        assert all(l.status != "APROVADA" for i, l in linhas.items() if i != id_crivel), \
            "o dia inteiro fica para gente"
        if conn.execute(text("SELECT to_regclass('public.dp_agente_acoes')")).scalar():
            assert conn.execute(text("SELECT count(*) FROM dp_agente_acoes "
                                     "WHERE acao = 'APROVOU_AJUSTE'")).scalar() == 1
    # rodar de novo não faz nada
    with ponto_db.conexao() as conn:
        assert agente_ajustes.aprovar_criveis(conn)["aprovados"] == 0


def test_so_sugere_nao_aprova(app, mundo, banco, monkeypatch):
    from app.apps.ponto import db as ponto_db
    from app.apps.ponto.core import agente_ajustes
    seg = _segunda_passada()
    for h in ((7, 0), (11, 0), (12, 0)):
        bater_via_chave(app, CPF_JOAO, local(seg, *h))
    cel = _entrar_no_app(app, CPF_JOAO, monkeypatch, excecao=True)
    cel.post("/ponto/app/api/pedidos/ajuste-do-dia", json={
        "horarios": [f"{seg}T17:00:00"], "motivo": "ESQUECI", "obra": "PG-A"})
    with ponto_db.conexao() as conn:
        r = agente_ajustes.aprovar_criveis(conn, so_sugerir=True)
    assert r["sugeridos"] == 1 and r["aprovados"] == 0
    with banco.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM ponto.ocorrencias "
                                 "WHERE status = 'APROVADA' AND tipo = 'AJUSTE_BATIDA'")).scalar() == 0
