# -*- coding: utf-8 -*-
"""
A gravação em lote do painel: o INSERT simples vira UM comando com até mil
linhas (15/12/2026).

Veio das Top Queries do Render, vistas pelo chat de Obras: 1,5 milhão de
INSERTs de uma linha no fato, ~1 ms cada, 33 minutos de banco. O "lote" de
antes juntava 500 comandos numa ida só — mas o banco ainda lia, planejava e
executava cada linha como um comando.

O que se prova: o caminho novo grava exatamente o mesmo que o antigo
(vazio, aspas, %, acento, mais de um comando), e o que ele NÃO pode pegar —
o INSERT com ON CONFLICT, que num comando de muitas linhas quebraria com a
mesma chave repetida — continua no caminho antigo.
"""
from __future__ import annotations

import datetime as dt
import os

import pytest


def test_so_o_insert_simples_vira_um_comando_de_muitas_linhas():
    from app.apps.painel import db
    simples = ("INSERT INTO fato (a, b, c) VALUES (?,?,?)",
               "INSERT INTO painel.movimentos (x,\n y) VALUES (?, ?)",
               "insert into t (a) values (?);")
    for sql in simples:
        assert db._INSERT_SIMPLES.match(sql), sql
    outros = ("INSERT INTO t (a) VALUES (?) ON CONFLICT (a) DO NOTHING",
              "INSERT INTO t (a, b) VALUES (?, CAST(? AS DATE))",
              "INSERT INTO t (a) VALUES (?) RETURNING id",
              "INSERT INTO t (a) SELECT ? FROM x",
              "DELETE FROM t WHERE a = ?",
              "UPDATE t SET a = ? WHERE b = ?")
    for sql in outros:
        assert not db._INSERT_SIMPLES.match(sql), sql


banco = pytest.mark.banco


@pytest.fixture()
def conexao_de_teste():
    from tests.conftest import VARIAVEL_BANCO_TESTE, url_de_teste_segura
    bruto = os.environ.get(VARIAVEL_BANCO_TESTE, "").strip()
    if not bruto:
        pytest.skip(f"{VARIAVEL_BANCO_TESTE} não definida — testes com banco pulados")
    os.environ["DATABASE_URL"] = url_de_teste_segura(bruto)
    from app.apps.painel import db as painel_db
    from app.apps.painel import migracoes_runner
    painel_db._engine = None
    assert not migracoes_runner.aplicar_pendentes().get("erro")
    with painel_db.conexao() as conn:
        conn.execute("CREATE TEMP TABLE _lote (n INTEGER PRIMARY KEY, texto TEXT,"
                     " valor NUMERIC(16,2), dia DATE)")
        yield conn
        conn.rollback()


@banco
def test_o_comando_de_muitas_linhas_grava_tudo_igual(conexao_de_teste):
    conn = conexao_de_teste
    estranhos = ["O'Brien & Cia", "100% pago", "ação; DROP TABLE x", "", None, "linha\nquebrada"]
    linhas = [(n, estranhos[n % len(estranhos)], (n * 1.5) if n % 7 else None,
               dt.date(2025, 1, 1) + dt.timedelta(days=n % 300) if n % 5 else None)
              for n in range(2500)]                      # três comandos: 1000 + 1000 + 500
    conn.executemany("INSERT INTO _lote (n, texto, valor, dia) VALUES (?, ?, ?, ?)", linhas)
    gravado = conn.execute("SELECT n, texto, valor::float8, dia FROM _lote ORDER BY n").fetchall()
    assert [tuple(l) for l in gravado] == [(n, t, v, d) for n, t, v, d in linhas]


@banco
def test_insert_com_on_conflict_continua_aceitando_a_mesma_chave_repetida(conexao_de_teste):
    """Uma página do OMIE pode trazer o mesmo título duas vezes. Num comando só
    de muitas linhas, o ON CONFLICT DO UPDATE recusaria — por isso ele fica no
    caminho de antes, uma linha por comando."""
    conn = conexao_de_teste
    conn.executemany(
        "INSERT INTO _lote (n, texto) VALUES (?, ?)"
        " ON CONFLICT (n) DO UPDATE SET texto = EXCLUDED.texto",
        [(1, "primeira"), (1, "segunda"), (2, "outra")])
    assert conn.execute("SELECT n, texto FROM _lote ORDER BY n").fetchall() == [
        (1, "segunda"), (2, "outra")]
