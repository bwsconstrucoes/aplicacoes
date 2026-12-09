# -*- coding: utf-8 -*-
"""09/12/2026 — o seguro de vida usa a obra DO PONTO no mês da competência. Ele:
*"a lista do seguro precisa se basear na obra do ponto, e não na do cadastro."*
Postgres de verdade, com o mundo do ponto. Datas relativas a hoje."""
from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from tests.test_ponto_gestao_banco import (CPF_JOAO, _schema_ponto2, app,  # noqa: F401
                                           bater_via_chave, local, mundo)

pytestmark = pytest.mark.banco


def test_a_obra_do_seguro_e_a_do_ponto_no_mes(app, mundo, banco):
    from app.apps.erp.core import seguro_vida
    comp = seguro_vida.competencia_padrao()
    # João é da obra A no cadastro, mas no mês da competência bateu dois dias na B
    for n in (3, 4):
        dia = comp + dt.timedelta(days=n)
        bater_via_chave(app, CPF_JOAO, local(dia, 8, 0), obra="PG-B")
    with banco.connect() as conn:
        conn.execute(text("UPDATE colaboradores SET admissao = :a WHERE id = :i"),
                     {"a": comp - dt.timedelta(days=90), "i": mundo["joao"]})
        conn.commit()
    with Session(banco) as s:
        d = seguro_vida.montar(s, None, [mundo["joao"]], comp)
    p = d["grupos"][0]["pessoas"][0]
    assert p["obra"] == "PG-B" and p["origem"] == "PONTO" and p["dias_ponto"] == 2
    assert d["sem_ponto"] == 0
