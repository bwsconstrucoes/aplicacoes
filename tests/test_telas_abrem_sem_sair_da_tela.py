# -*- coding: utf-8 -*-
"""UMA TELA DO ERP ABRE POR CIMA DA OUTRA — nunca em aba nova (08/12/2026).

⚑ ELE JÁ TINHA PEDIDO ISTO EM 17/11/2026, e foi o que criou o modo embutido:

  *"Quando estou vendo o pessoal pelo ponto e coloco pra abrir o cadastro,
  ele remete pra página de pessoal, quando deveria apenas abrir o modal
  correspondente sem necessidade de ir pra outro lado."*

E voltou em 08/12/2026, com a obra:

  *"Quando eu clico abrir o cadastro desta obra, ele está abrindo uma nova
  aba para poder abrir o modal, quando ele deveria abrir o modal aqui mesmo,
  em cima da tela do diário."*

⚠️ **POR QUE ISTO É TESTE E NÃO SÓ CONSERTO:** a correção de 17/11 arrumou a
pessoa e deixou a obra para trás, e ninguém notou por três semanas. O defeito
não dá erro — a tela abre, só abre no lugar errado. Teste nenhum olhava isso.
"""
from __future__ import annotations

from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1] / "app/apps/erp/templates"


def _tela(nome: str) -> str:
    return (RAIZ / nome).read_text(encoding="utf-8")


def test_o_diario_abre_a_obra_por_cima_e_nao_em_outra_aba():
    diario = _tela("erp_diario.html")
    assert "data-abrir-obra=" in diario, (
        "o atalho do cadastro da obra tem de abrir a janela aqui mesmo")
    assert 'target="_blank" href="/erp/obras' not in diario, (
        "voltou a mandar o dono para outra aba")


def test_o_erp_base_sabe_abrir_o_cadastro_da_obra():
    base = _tela("erp_base.html")
    assert "function abrirCadastroDeObraNaJanela" in base
    # a tela de dentro é a PRÓPRIA tela de Obras, embutida — não uma cópia
    assert "/erp/obras?obra=" in base and "embutido=1" in base
    assert "[data-abrir-obra]" in base, "falta o atalho delegado"


def test_a_obra_embutida_avisa_quando_fecha():
    """Senão a janela de fora fica aberta com a tela vazia por dentro."""
    obras = _tela("erp_obras.html")
    assert '"bws-obra"' in obras and '"fechar"' in obras
    assert "{% if embutido %}" in obras


def test_a_tela_de_obras_aceita_o_modo_embutido():
    rotas = (Path(__file__).resolve().parents[1]
             / "app/apps/erp/routes.py").read_text(encoding="utf-8")
    i = rotas.index("def pagina_obras()")
    assert 'embutido=request.args.get("embutido") == "1"' in rotas[i:i + 900]


@pytest.mark.parametrize("tela,atalho", [
    ("erp_diario.html", "data-abrir-obra"),
    ("erp_dp_solicitacoes.html", "bws-sdp"),
])
def test_o_mecanismo_e_o_mesmo_em_todas(tela, atalho):
    """Três telas já abrem assim (pessoa, solicitação do DP e agora a obra).
    Quem escrever a quarta copia o mecanismo, não inventa outro."""
    assert atalho in _tela(tela)
