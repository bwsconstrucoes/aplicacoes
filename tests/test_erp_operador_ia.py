# -*- coding: utf-8 -*-
"""
31/12/2026 — o operador de IA do DP: a página que o Claude do Chrome lê (manual do repositório + caderno do que
ele aprendeu). O que importa: o caderno grava, guarda a versão anterior, desfaz, tem teto — e quem é da obra não
alcança a página.
"""
from __future__ import annotations

import pytest

from tests.conftest import como

pytestmark = pytest.mark.banco


def _usuario(s, perfil, email):
    from app.apps.erp.core.auth.service import gerar_hash
    from app.apps.erp.db.models.cadastros import Usuario
    u = Usuario(nome=f"Teste {email}", email=email, ativo=True, senha_hash=gerar_hash("senha-de-teste-123"),
                perfil=perfil, telefone="55859000" + str(abs(hash(email)) % 100000).zfill(5))
    s.add(u)
    s.flush()
    return u


def test_o_caderno_grava_guarda_a_anterior_e_desfaz(sessao_real):
    from app.apps.erp.core import operador_ia as op
    assert op.caderno(sessao_real)["texto"] == ""
    op.gravar_caderno(sessao_real, "rodada 1")
    op.gravar_caderno(sessao_real, "rodada 2\r\nlinha")
    c = op.caderno(sessao_real)
    assert c["texto"] == "rodada 2\nlinha" and c["tem_anterior"]
    assert op.desfazer(sessao_real) and op.caderno(sessao_real)["texto"] == "rodada 1"
    assert op.desfazer(sessao_real) and op.caderno(sessao_real)["texto"] == "rodada 2\nlinha"   # desfazer de novo refaz
    with pytest.raises(ValueError, match="mil caracteres"):
        op.gravar_caderno(sessao_real, "x" * (op.LIMITE_CADERNO + 1))
    assert op.caderno(sessao_real)["texto"] == "rodada 2\nlinha"


def test_a_pagina_mostra_manual_e_caderno_e_so_o_dp_entra(app_real, sessao_real):
    from app.apps.erp.db.models.cadastros import PerfilUsuario
    dp = _usuario(sessao_real, PerfilUsuario.DEPARTAMENTO_PESSOAL, "dp.operador@teste")
    obra = _usuario(sessao_real, PerfilUsuario.ADMINISTRATIVO_OBRA, "adm.obra.op@teste")
    c = como(app_real, dp.id)
    html = c.get("/erp/dp/operador-ia").get_data(as_text=True)
    assert "Manual do operador" in html and "Caderno do operador" in html and "Ainda vazio" in html
    r = c.post("/erp/dp/operador-ia/caderno", data={"acao": "gravar", "caderno": "contabilidade responde em ~2 dias"})
    assert r.status_code == 302 and "salvo=1" in r.headers["Location"]
    html = c.get("/erp/dp/operador-ia").get_data(as_text=True)
    assert "contabilidade responde em ~2 dias" in html and dp.nome in html
    assert como(app_real, obra.id).get("/erp/dp/operador-ia").status_code in (403, 404)
    assert como(app_real, obra.id).post("/erp/dp/operador-ia/caderno", data={"caderno": "x"}).status_code in (403, 404)
