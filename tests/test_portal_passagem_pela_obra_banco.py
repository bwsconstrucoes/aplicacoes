# -*- coding: utf-8 -*-
"""02/12/2026 — quem bateu ponto numa obra nos últimos 30 dias também é dela no
portal. O caso: dois dias numa obra, o resto do mês noutra; no dia 1º a obra de
cadastro mudou sozinha (`obra_do_mes`) e o administrativo da primeira não achava
mais a pessoa. Decisão dele: "pode fazer a 2 com 30 dias". Datas relativas a hoje."""
from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from tests.test_ponto_gestao_banco import (CPF_JOAO, _schema_ponto2, app,  # noqa: F401
                                           bater_via_chave, local, mundo)

pytestmark = pytest.mark.banco


def test_quem_bateu_ponto_na_obra_nos_ultimos_30_dias_aparece(app, mundo, banco):
    from app.apps.erp.core import portal as svc_portal
    from app.apps.erp.db.models.cadastros import Usuario
    with banco.connect() as conn:
        adm = conn.execute(text(
            "INSERT INTO usuarios (nome, email, senha_hash, perfil, perfil_id) "
            "VALUES ('Adm B', 'adm.b@ponto.teste', 'x', 'ADMINISTRATIVO_OBRA', "
            "        (SELECT id FROM perfis WHERE nome = 'Cargo ADMINISTRATIVO_OBRA')) RETURNING id")).scalar_one()
        conn.execute(text("INSERT INTO usuario_obras (usuario_id, obra_id) VALUES (:u, :o)"),
                     {"u": adm, "o": mundo["obra_b"]})
        conn.commit()
    svc_portal._ponto.clear()
    with Session(banco) as s:
        u = s.get(Usuario, adm)
        nomes = lambda: {p["nome"] for p in svc_portal.procurar_pessoas(s, u, "obra")}  # noqa: E731
        assert "Maria Obra B" in nomes() and "João Obra A" not in nomes()
        # João bate na obra B há 10 dias: passa a aparecer para o administrativo de B
        bater_via_chave(app, CPF_JOAO, local(dt.date.today() - dt.timedelta(days=10), 8, 0), obra="PG-B")
        assert "João Obra A" in nomes()
        # e o pedido por ele é aceito (a mesma régua no envio)
        eu = svc_portal.quem_esta(s, u)
        svc_portal._pode_pela_pessoa(s, eu, mundo["joao"])
        # há 45 dias não conta mais
        s.execute(text("UPDATE ponto.marcacoes SET data_referencia = CURRENT_DATE - 45 "
                       "WHERE colaborador_id = :c"), {"c": mundo["joao"]})
        assert "João Obra A" not in nomes()
        s.rollback()
