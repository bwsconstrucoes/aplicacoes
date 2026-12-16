# -*- coding: utf-8 -*-
"""TIRAR UMA OBRA DO PROJETO (09/12/2026).

Ele: *"não consigo remover uma obra de um projeto."*

⚠️ **O DEFEITO ERA SILENCIOSO E DESTRUTIVO**, e os dois lados importam:

1. A **listagem** de projetos não traz a lista nominal das obras — de
   propósito: ela é aberta a quem entra no ERP, e quem é preso a uma obra não
   tem por que saber o nome das outras. O formulário de editar abria com o
   objeto da LISTAGEM, então `p.obras` vinha vazio.
2. Com isso, as obras DO PRÓPRIO PROJETO apareciam **desmarcadas e
   desabilitadas**, com o rótulo "já está em outro projeto" — não dava para
   desmarcar o que já estava marcado porque nada estava marcado.
3. **E o pior:** salvar dali mandava `obras: []`, o que ESVAZIA o projeto.
   Quem abrisse só para corrigir o nome perdia todas as obras dele, sem aviso.

O conserto tem duas metades: buscar o DETALHE ao abrir o formulário, e não
mandar `obras` quando a lista não veio.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.banco

TELA = (Path(__file__).resolve().parents[1]
        / "app/apps/erp/templates/erp_obras.html")


@pytest.fixture
def projeto(sessao_real):
    s = sessao_real
    pj = s.execute(text("INSERT INTO projetos (codigo, nome) "
                        "VALUES ('PJTEST', 'Projeto de teste') "
                        "RETURNING id")).scalar()
    s.execute(text("INSERT INTO obras (codigo, nome, projeto_id) "
                   "VALUES ('PJT-A', 'Obra A', :p), ('PJT-B', 'Obra B', :p)"),
              {"p": pj})
    s.flush()
    return pj


def _dono(s):
    return s.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, "
        "        ve_todas_as_obras, perfil_id) "
        "VALUES ('Dono', 'projeto@teste.bws.local', 'x', 'ADMIN', true, true, "
        "        (SELECT id FROM perfis WHERE nome = 'Cargo ADMIN')) "
        "RETURNING id")).scalar()


def _quantas(s, pj):
    return s.execute(text("SELECT count(*) FROM obras WHERE projeto_id = :p"),
                     {"p": pj}).scalar()


def test_a_listagem_NAO_traz_as_obras_e_o_detalhe_traz(sessao_real, app_real,
                                                       projeto):
    """A diferença entre as duas é a causa do defeito — e ela é de propósito:
    a listagem é aberta a quem entra no ERP."""
    from conftest import como

    c = como(app_real, _dono(sessao_real))
    lista = c.get("/erp/api/projetos").get_json()["projetos"]
    assert all("obras" not in p for p in lista), (
        "se a listagem passar a trazer, o aviso da tela deixa de fazer sentido")
    detalhe = c.get(f"/erp/api/projetos/{projeto}").get_json()["projeto"]
    assert sorted(o["codigo"] for o in detalhe["obras"]) == ["PJT-A", "PJT-B"]


def test_tirar_uma_obra_do_projeto(sessao_real, app_real, projeto):
    from conftest import como

    c = como(app_real, _dono(sessao_real))
    fica = c.get(f"/erp/api/projetos/{projeto}").get_json()["projeto"]["obras"][0]
    r = c.post(f"/erp/api/projetos/{projeto}",
               json={"codigo": "PJTEST", "nome": "Projeto de teste",
                     "obras": [fica["id"]]})
    assert r.status_code == 200
    sessao_real.expire_all()
    assert _quantas(sessao_real, projeto) == 1


def test_salvar_SEM_mandar_obras_nao_esvazia_o_projeto(sessao_real, app_real,
                                                       projeto):
    """⚠️ A trava que faltava. Quem salva só o nome não pode perder as obras."""
    from conftest import como

    c = como(app_real, _dono(sessao_real))
    r = c.post(f"/erp/api/projetos/{projeto}",
               json={"codigo": "PJTEST", "nome": "Nome corrigido"})
    assert r.status_code == 200
    sessao_real.expire_all()
    assert _quantas(sessao_real, projeto) == 2, (
        "salvar sem a lista de obras não pode mexer em quem está dentro")


def test_tirar_pelo_cadastro_da_obra_tambem(sessao_real, app_real, projeto):
    """O outro caminho: pela ficha da obra, escolhendo "— sem projeto —"."""
    from conftest import como

    obra = sessao_real.execute(text(
        "SELECT id FROM obras WHERE codigo = 'PJT-A'")).scalar()
    c = como(app_real, _dono(sessao_real))
    assert c.post(f"/erp/api/obras/{obra}",
                  json={"projeto_id": ""}).status_code == 200
    sessao_real.expire_all()
    assert _quantas(sessao_real, projeto) == 1


# ---------------------------------------------------------------------------
# A TELA
# ---------------------------------------------------------------------------
def test_a_tela_busca_o_detalhe_antes_de_abrir_o_formulario():
    tela = TELA.read_text(encoding="utf-8")
    assert "api(`/erp/api/projetos/${tr.dataset.pj}`)" in tela, (
        "o formulário voltou a abrir com o objeto da listagem, que não tem "
        "as obras — e aí não dá para desmarcar nenhuma")


def test_a_tela_so_manda_obras_se_a_lista_veio():
    tela = TELA.read_text(encoding="utf-8")
    assert 'els("pj-obras-carregadas")' in tela, (
        "sem esta trava, salvar o nome do projeto esvazia o projeto")
