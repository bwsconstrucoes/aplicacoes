# -*- coding: utf-8 -*-
"""Ponto — A LENTIDÃO NO PICO DO ALMOÇO (15/12/2026). O log do Render e o Top Queries do banco mostraram:
a pergunta "esta coluna existe?" 574 mil vezes (sete lugares sem memória), o /app/api/eu listando as obras
duas vezes e consultando uma por uma, e a página do app (290 KB) indo inteira a cada abertura. Estes testes
travam o conserto no lugar. Postgres de verdade; o mundo de test_ponto_gestao_banco."""
from __future__ import annotations

import gzip

import pytest
from sqlalchemy import event, text

from tests.test_ponto_gestao_banco import (CPF_MARIA, _entrar_no_app,  # noqa: F401
                                           _schema_ponto2, app, mundo)


class _Contador:
    """Conta os comandos SQL que passam pela engine enquanto está ligado."""

    def __init__(self):
        from app.apps.ponto import db
        self.engine = db.engine()
        self.sqls: list[str] = []

    def _anotar(self, conn, cursor, sql, params, context, executemany):  # noqa: ARG002
        self.sqls.append(sql)

    def __enter__(self):
        event.listen(self.engine, "before_cursor_execute", self._anotar)
        return self

    def __exit__(self, *exc):
        event.remove(self.engine, "before_cursor_execute", self._anotar)

    def com(self, pedaco: str) -> int:
        return sum(1 for s in self.sqls if pedaco in s)


@pytest.mark.banco
def test_a_pergunta_da_coluna_e_feita_uma_vez_e_guardada(app, mundo):
    from app.apps.ponto import db
    from app.apps.ponto.core import cadastros
    db.esquecer_colunas()
    with db.conexao() as conn:
        cadastros.colaborador_por_id(conn, mundo["joao"])          # a primeira aprende
    with _Contador() as c, db.conexao() as conn:
        p = cadastros.colaborador_por_id(conn, mundo["joao"])
        cadastros.listar_colaboradores(conn)
    assert p["nome"]
    assert c.com("information_schema") == 0, [s for s in c.sqls if "information_schema" in s]


@pytest.mark.banco
def test_o_que_nao_existe_tambem_fica_guardado_por_um_minuto(app, mundo):
    from app.apps.ponto import db
    db.esquecer_colunas()
    with _Contador() as c, db.conexao() as conn:
        for _ in range(5):
            assert db.tem_coluna_em(conn, "public", "colaboradores", "coluna_que_nao_existe") is False
            assert db.tem_tabela_em(conn, "public", "tabela_que_nao_existe") is False
    assert c.com("information_schema") == 2


@pytest.mark.banco
def test_o_modo_fora_da_cerca_de_varias_obras_numa_consulta(app, mundo, banco):
    from app.apps.ponto import db
    from app.apps.ponto.core import marcacoes
    with banco.connect() as conn:
        conn.execute(text("INSERT INTO ponto.obra_config (obra_id, fora_da_cerca) VALUES (:o, 'ANALISAR') "
                          "ON CONFLICT (obra_id) DO UPDATE SET fora_da_cerca = 'ANALISAR'"), {"o": mundo["obra_b"]})
        conn.commit()
    ids = [mundo["obra_a"], mundo["obra_b"]]
    with db.conexao() as conn:
        um_a_um = {i: marcacoes.modo_fora_da_cerca(conn, i) for i in ids}
        with _Contador() as c:
            juntos = marcacoes.modos_fora_da_cerca(conn, ids)
    assert juntos == um_a_um == {mundo["obra_a"]: "BLOQUEAR", mundo["obra_b"]: "ANALISAR"}
    assert c.com("obra_config") == 1


@pytest.mark.banco
def test_o_meu_ponto_lista_as_obras_uma_vez(app, mundo, monkeypatch):
    from app.apps.ponto.core import cadastros
    cel = _entrar_no_app(app, CPF_MARIA, monkeypatch)
    chamadas = []
    original = cadastros.listar_obras
    monkeypatch.setattr(cadastros, "listar_obras", lambda *a, **k: chamadas.append(1) or original(*a, **k))
    r = cel.get("/ponto/app/api/eu").get_json()
    assert r["ok"] and len(chamadas) == 1
    assert [o["codigo"] for o in r["obras"]] == ["PG-B"]
    assert {o["fora_da_cerca"] for o in r["obras_para_escolher"]} <= {"BLOQUEAR", "ANALISAR"}
    assert {o["codigo"] for o in r["obras_cadastradas"]} >= {"PG-A", "PG-B"}


def test_a_pagina_do_app_vai_compactada_e_volta_304_quando_nao_mudou(app):
    cli = app.test_client()
    r = cli.get("/ponto/app", headers={"Accept-Encoding": "gzip, br"})
    assert r.status_code == 200 and r.headers["Content-Encoding"] == "gzip"
    etag = r.headers["ETag"]
    corpo = gzip.decompress(r.data)
    assert b"<html" in corpo.lower() and len(r.data) < len(corpo) / 3
    assert r.headers["Cache-Control"] == "no-cache"
    sem_gzip = cli.get("/ponto/app")
    assert sem_gzip.status_code == 200 and "Content-Encoding" not in sem_gzip.headers and sem_gzip.data == corpo
    de_novo = cli.get("/ponto/app", headers={"If-None-Match": etag, "Accept-Encoding": "gzip"})
    assert de_novo.status_code == 304 and de_novo.data == b""
    outra = cli.get("/ponto/app", headers={"If-None-Match": '"versao-velha"'})
    assert outra.status_code == 200
