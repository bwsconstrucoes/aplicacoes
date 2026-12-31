"""As obras que o financeiro do ERP opera (20/12/2026, migração 154): começar
com 5 obras, as outras continuam no sistema antigo."""
from __future__ import annotations

import pytest
from conftest import como, hoje
from test_baixas_automaticas_banco import c  # noqa: F401 — a fixture

from app.apps.erp.core.cadastros import obras_financeiro
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.titulos import receber
from app.apps.erp.db.models.cadastros import Obra

pytestmark = pytest.mark.banco


def _mov(c, obra):
    return {"tipo": "TARIFA", "valor": "5", "data_movimento": hoje().isoformat(),
            "conta_origem_id": c["brad"].id, "obra_id": obra.id, "descricao": "tarifa"}


def test_sem_lista_nao_restringe_e_com_lista_recusa_a_obra_de_fora(c, app_real):
    s = c["s"]
    o2 = Obra(codigo="OBRAB2", nome="Obra dois", empresa_id=c["o1"].empresa_id)
    s.add(o2)
    s.flush()
    assert obras_financeiro.liberadas(s) is None           # como era antes
    receber.criar_movimentacao(s, _mov(c, o2), c["eu"])

    obras_financeiro.definir(s, [c["o1"].id], c["eu"])
    assert obras_financeiro.liberadas(s) == {c["o1"].id}
    receber.criar_movimentacao(s, _mov(c, c["o1"]), c["eu"])
    with pytest.raises(ErroValidacao, match="OBRAB2"):
        receber.criar_movimentacao(s, _mov(c, o2), c["eu"])

    s.commit()
    cli = como(app_real, c["eu"].id)
    r = cli.get("/erp/api/financeiro/obras").get_json()
    assert r["restrito"] and {o["codigo"] for o in r["obras"] if o["liberada"]} == {"OBRAB1"}
    dados = cli.get("/erp/api/lancamento/dados").get_json()
    assert {o["codigo"] for o in dados["dados"]["obras"]} == {"OBRAB1"}

    obras_financeiro.definir(s, [], c["eu"])                  # vazia = sem restrição
    assert obras_financeiro.liberadas(s) is None
