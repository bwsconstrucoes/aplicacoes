# -*- coding: utf-8 -*-
"""AS TELAS QUE SEGURAVAM O SISTEMA (30/11/2026).

⚑ DE ONDE VEIO. O dono: *"eu continuo achando aqui muito lento o sistema como
um todo. E principalmente nessas horas que começa a bater o ponto (…) o
financeiro trabalhando aí nas solicitações. E não é legal trabalhar no sistema
dessa forma."*

Ele mandou a tela de Saúde do sistema, e ela respondeu melhor que qualquer
palpite. As três piores, por tempo de pista:

    erp.api_dados_lancamento   234 chamadas   7,3 s de média   1.716,90 s
    erp.ponto_api_validacoes    51 chamadas  14,8 s de média     753,20 s
    erp.api_dp_caixa_acao        4 chamadas  39,7 s de média     158,70 s

As duas primeiras eram o MESMO defeito, em lugares diferentes: uma consulta ao
banco por item dentro de um laço. A terceira era a leitura inteira da caixa de
e-mail dentro do clique.

O que estes testes travam é a CONTA — não o tempo, que depende da máquina.
Contar consultas é o jeito honesto de garantir que o defeito não volta: ele
volta calado, e só aparece quando a base cresce.
"""
from __future__ import annotations

import pytest
from sqlalchemy import event, text

pytestmark = pytest.mark.banco


class _Contador:
    """Conta as idas ao banco que FALAM de uma tabela, enquanto o bloco roda.

    Conta só o que interessa de propósito: a rotina de segundo plano usa a
    mesma engine, e contar tudo faria o teste falhar por causa dela — um teste
    que falha sozinho ensina a equipe a rodar de novo em vez de investigar.
    """

    def __init__(self, engine, tabela: str):
        self.engine = engine
        self.tabela = tabela.lower()
        self.n = 0

    def __enter__(self):
        @event.listens_for(self.engine, "after_cursor_execute")
        def _conta(conn, cursor, stmt, params, ctx, many):  # noqa: ARG001
            if self.tabela in (stmt or "").lower():
                self.n += 1

        self._ouvinte = _conta
        return self

    def __exit__(self, *a):
        event.remove(self.engine, "after_cursor_execute", self._ouvinte)
        return False


def _fornecedores(s, quantos: int) -> None:
    for i in range(quantos):
        fid = s.execute(text(
            "INSERT INTO fornecedores (razao_social, cnpj_cpf, ativo, tipo_pessoa) "
            "VALUES (:n, :d, true, 'PJ') RETURNING id"),
            {"n": f"FORNECEDOR CARGA {i:04}", "d": f"{i:014}"}).scalar()
        s.execute(text(
            "INSERT INTO fornecedor_contas (fornecedor_id, forma, pix_tipo, "
            "                               pix_chave, status) "
            "VALUES (:f, 'PIX', 'EMAIL', :k, 'HOMOLOGADA')"),
            {"f": fid, "k": f"carga{fid}@pix"})


def test_lancar_nao_faz_uma_consulta_por_fornecedor(app_real, sessao_real, banco):
    """A tela de Lançar: 300 fornecedores não podem virar 300 consultas.

    Medido antes do conserto: **318 idas ao banco** numa chamada só, 1,06 por
    fornecedor. Depois: 19.
    """
    from conftest import como

    _fornecedores(sessao_real, 120)
    uid = sessao_real.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, perfil_id) "
        "VALUES ('Lançador', 'carga.lancar@teste.bws.local', 'x', 'ADMIN', true, "
        "        (SELECT id FROM perfis WHERE nome = 'Cargo ADMIN')) "
        "RETURNING id")).scalar()
    sessao_real.commit()

    with _Contador(banco, "fornecedor_contas") as c:
        r = como(app_real, uid).get("/erp/api/lancamento/dados")
    assert r.status_code == 200, r.get_data(as_text=True)[:300]
    assert c.n <= 2, (
        f"{c.n} consultas às contas para 120 fornecedores — a tela voltou a "
        f"perguntar as contas de cada um (era assim que ela levava 7,3 s)")


def test_validacoes_do_ponto_nao_perguntam_as_obras_de_cada_pessoa(sessao_real):
    """A tela de validações: uma leitura em bloco, não duas por ocorrência.

    `obras_da_pessoa` custa DUAS consultas. Dentro do laço de até mil
    ocorrências, eram até 2.000 por abertura de tela — e 14,8 s de média.
    """
    from app.apps.ponto.core import cadastros

    ids = []
    for i in range(30):
        ids.append(sessao_real.execute(text(
            "INSERT INTO colaboradores (nome, cpf, situacao) "
            "VALUES (:n, :c, 'ATIVO') RETURNING id"),
            {"n": f"PESSOA CARGA {i:03}", "c": f"{90000000000 + i:011}"}).scalar())
    sessao_real.commit()

    from app.apps.erp.db import database
    with _Contador(database.obter_engine(), "colaborador_obras") as c:
        mapa = cadastros.obras_de_varias_pessoas(sessao_real.connection(), ids)
    assert set(mapa) >= set(ids)
    assert c.n == 1, (
        f"{c.n} consultas a colaborador_obras para 30 pessoas — a leitura em "
        f"bloco deixou de ser em bloco")


def test_ler_a_caixa_do_dp_nao_segura_a_tela(app_real, sessao_real):
    """O botão "Ler agora" pede a leitura e devolve a tela.

    Antes ele fazia a rodada inteira dentro do clique: 39,7 s de média e 106 s
    no pior caso, segurando um quarto do sistema (4 pistas) por quase dois
    minutos.
    """
    from conftest import como

    uid = sessao_real.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, perfil_id) "
        "VALUES ('DP da caixa', 'carga.caixa@teste.bws.local', 'x', 'ADMIN', true, "
        "        (SELECT id FROM perfis WHERE nome = 'Cargo ADMIN')) "
        "RETURNING id")).scalar()
    sessao_real.commit()

    r = como(app_real, uid).post("/erp/api/dp/caixa/ler")
    assert r.status_code == 200, r.get_data(as_text=True)[:200]
    corpo = r.get_json()
    assert corpo["ok"] is True
    assert corpo["enfileirado"] is True, "o botão deixou de enfileirar"
    assert "recado" in corpo
    # e o trabalho ficou na fila, do tipo que já lia essa caixa de hora em hora
    na_fila = sessao_real.execute(text(
        "SELECT count(*) FROM tarefas WHERE tipo = 'agente_dp_caixa' "
        "   AND situacao IN ('PENDENTE', 'EXECUTANDO')")).scalar()
    assert na_fila >= 1
