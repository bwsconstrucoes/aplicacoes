# -*- coding: utf-8 -*-
"""AS CONSULTAS PROTEGIDAS DO DIÁRIO NÃO PODEM ESCONDER DEFEITO (30/11/2026).

⚑ DE ONDE VEIO. O bloco **"Material recebido"** do diário saía vazio todo dia,
em toda obra, inclusive no papel que vai para a fiscalização — e **sem erro
nenhum na tela**. A consulta pedia `insumos.nome`, e a coluna é
`insumos.descricao`: a tabela nunca teve coluna `nome`. Achado em 30/11/2026
de passagem, lendo o registro de outro teste.

O que escondeu o defeito foi uma proteção LEGÍTIMA. `_consulta_opcional`
engole a falha de propósito, porque o diário lê de Suprimentos e do ponto, e
esses podem não ter sido usados neste banco — derrubar a tela do diário porque
Suprimentos está vazio seria pior. Só que a proteção não distingue dois casos
que não têm nada a ver um com o outro:

  · **tabela ou schema que não existe** → é o caso que a proteção existe para
    cobrir. Segue engolido, e está certo.
  · **nome de coluna errado, função inexistente, erro de sintaxe** → é
    DEFEITO DE CÓDIGO. Engolir isso é entregar um bloco que nunca vai mostrar
    nada e não avisa ninguém.

É o que este arquivo separa. Ele não testa o CONTEÚDO de cada bloco — testa
que nenhuma das consultas protegidas do diário está quebrada por engano.
"""
from __future__ import annotations

import logging

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.banco

# Falhas que a proteção existe para cobrir: o módulo vizinho não foi usado
# neste banco. Qualquer outra é defeito.
TOLERADAS = ("undefinedtable", "does not exist\nline", "invalidschemaname",
             "no schema", "relation", "schema")


class _Pega(logging.Handler):
    """Guarda as falhas que `_consulta_opcional` engoliu durante o bloco."""

    def __init__(self):
        super().__init__(level=logging.WARNING)
        self.falhas: list[str] = []

    def emit(self, registro):                               # noqa: D102
        texto = registro.getMessage()
        if "consulta opcional falhou" in texto:
            self.falhas.append(texto)


def _coluna_inexistente(falha: str) -> bool:
    """Esta falha é nome de coluna errado (defeito), e não tabela ausente?"""
    baixo = falha.lower()
    return ("undefinedcolumn" in baixo
            or "column" in baixo and "does not exist" in baixo)


@pytest.fixture
def obra_com_dia(sessao_real):
    s = sessao_real
    oid = s.execute(text(
        "INSERT INTO obras (codigo, nome) "
        "VALUES ('OPC-1', 'Obra das consultas') RETURNING id")).scalar()
    s.flush()
    return oid


def test_nenhuma_consulta_protegida_do_diario_pede_coluna_que_nao_existe(
        obra_com_dia, sessao_real):
    """O defeito do "Material recebido", travado para não voltar.

    Nome de coluna errado passa a APARECER. Tabela que não existe continua
    engolida, que é o motivo de a proteção existir.
    """
    from datetime import date

    from app.apps.erp.core import diario as svc

    pega = _Pega()
    logger = logging.getLogger("app.apps.erp.core.diario")
    logger.addHandler(pega)
    try:
        svc.abrir_dia(sessao_real, obra_com_dia, date(2026, 11, 20))
    finally:
        logger.removeHandler(pega)

    erradas = [f for f in pega.falhas if _coluna_inexistente(f)]
    assert not erradas, (
        "consulta protegida do diário pedindo coluna que não existe — o bloco "
        "sai vazio para sempre e ninguém é avisado:\n  "
        + "\n  ".join(e[:300] for e in erradas))


def test_o_material_recebido_le_a_descricao_do_insumo(sessao_real):
    """A coluna certa, dita em voz alta.

    Teste de texto, e de propósito: montar recebimento completo (fornecedor,
    pedido, item de suprimento, insumo, nota) exigiria uma dúzia de tabelas
    para provar uma palavra. O que importa é que a palavra não volte a ser
    `nome` — e `insumos` não tem coluna `nome`, o que esta consulta confirma
    no banco de verdade.
    """
    from pathlib import Path

    fonte = Path("app/apps/erp/core/diario.py").read_text(encoding="utf-8")
    assert "COALESCE(i.descricao, si.especificacao" in fonte
    assert "COALESCE(i.nome, si.especificacao" not in fonte

    colunas = {c for (c,) in sessao_real.execute(text(
        "SELECT column_name FROM information_schema.columns "
        " WHERE table_name = 'insumos'"))}
    assert "descricao" in colunas
    assert "nome" not in colunas, (
        "a tabela insumos ganhou uma coluna `nome` — se foi de propósito, "
        "decida qual das duas o diário deve mostrar")
