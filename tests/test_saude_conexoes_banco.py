# -*- coding: utf-8 -*-
"""AS LINHAS ABERTAS COM O BANCO, na tela de Saúde (15/12/2026).

⚑ POR QUE ISTO EXISTE: o dono vinha sentindo "tudo lento sem motivo", com
processador e memória tranquilos — o retrato de pedido ESPERANDO por uma
linha livre com o banco, e não de pedido trabalhando. Não havia como ver isso
sem entrar no painel do Render.

⚠️ E O NÚMERO QUE O PAINEL DO RENDER REVELOU em 15/12/2026: o banco aceitava
**100** conexões e o uso real ficava em **12 a 18** o dia inteiro — enquanto o
sistema se amarrava em **10** (`pool_size=5` mais 5 de folga). A trava era
nossa. Passou a 20, e ajustável pelo ambiente sem republicar.
"""
from __future__ import annotations

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.banco


def test_o_pool_padrao_e_de_vinte_linhas():
    """Dez fixas e dez de folga. Eram cinco e cinco."""
    from app.apps.erp.db.database import _tamanho_do_pool

    assert _tamanho_do_pool() == 10, "o padrão mudou sem registro no histórico"


def test_o_tamanho_do_pool_e_ajustavel_sem_republicar(monkeypatch):
    """O teto confortável depende do PLANO do banco, que muda sem código —
    por isso o número vem do ambiente."""
    from app.apps.erp.db import database

    monkeypatch.setenv("ERP_POOL_CONEXOES", "7")
    assert database._tamanho_do_pool() == 7


def test_numero_torto_no_ambiente_nao_derruba_o_sistema(monkeypatch):
    """Alguém digita "dez" na Environment do Render e o ERP não sobe? Não."""
    from app.apps.erp.db import database

    monkeypatch.setenv("ERP_POOL_CONEXOES", "dez")
    assert database._tamanho_do_pool() == 10
    monkeypatch.setenv("ERP_POOL_CONEXOES", "99999")
    assert database._tamanho_do_pool() == 50, "sem teto, derrubaria o BANCO"
    monkeypatch.setenv("ERP_POOL_CONEXOES", "0")
    assert database._tamanho_do_pool() == 2, "zero linha não conversa com nada"


def test_a_saude_conta_as_linhas_do_banco_e_as_nossas(sessao_real):
    """Três números: o que o banco aceita, o que está aberto nele, e o que o
    nosso pool reserva e tem ocupado."""
    from app.apps.erp.core.comum import saude

    c = saude.conexoes(sessao_real)
    assert c["teto_do_banco"] and c["teto_do_banco"] > 0
    assert c["em_uso_no_banco"] is not None and c["em_uso_no_banco"] >= 1
    assert c["reservadas"] and c["reservadas"] >= 2
    assert c["ocupadas"] is not None and c["ocupadas"] >= 0
    assert c["sobrando"] == max(0, c["reservadas"] - c["ocupadas"])


def test_a_medida_nunca_derruba_a_tela(sessao_real, monkeypatch):
    """⚠️ Medida que quebra a tela de diagnóstico é pior que medida nenhuma:
    é justamente quando algo está errado que se abre essa tela."""
    from app.apps.erp.core.comum import saude

    def _explode(*a, **k):
        raise RuntimeError("sem permissão de ver as conexões")

    monkeypatch.setattr(saude, "_consultar", _explode)
    c = saude.conexoes(sessao_real)
    assert c["teto_do_banco"] is None and c["em_uso_no_banco"] is None
    # o lado NOSSO não depende do banco e continua respondendo
    assert c["reservadas"] and c["reservadas"] >= 2


def test_o_panorama_leva_as_conexoes_para_a_tela(sessao_real):
    from app.apps.erp.core.comum import saude

    p = saude.panorama(sessao_real, dias=1)
    assert "conexoes" in p, "a tela lê d.conexoes"


def test_a_tela_mostra_as_linhas_com_o_banco():
    from pathlib import Path

    tela = (Path(__file__).resolve().parents[1]
            / "app/apps/erp/templates/erp_config.html").read_text(encoding="utf-8")
    assert "Linhas com o banco" in tela
    assert "d.conexoes" in tela
