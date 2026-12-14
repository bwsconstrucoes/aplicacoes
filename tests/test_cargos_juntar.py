"""Juntar cargos repetidos (10/12/2026): "servente", "servente de obra",
"servente de obras" eram três cargos."""
from __future__ import annotations

import pytest
from sqlalchemy import text

from app.apps.erp.core.cadastros import cargos as svc_cargos
from app.apps.erp.core.cadastros import cargos_juntar as svc
from app.apps.erp.core.cadastros import pessoas as svc_pessoas
from app.apps.erp.core.comum.auditoria import ErroValidacao

banco_ = pytest.mark.banco


def test_a_chave_junta_obra_obras_acento_e_plural():
    k = svc.chave_de_parecido
    assert k("SERVENTE") == k("Servente de Obra") == k("SERVENTE DE OBRAS") == "SERVENTE"
    assert k("ELÉTRICISTA") == k("Eletricistas")
    assert k("Ajudante de Pedreiro") != k("Pedreiro")


@pytest.fixture
def dono(sessao_real):
    from app.apps.erp.core.auth.service import gerar_hash
    from app.apps.erp.db.models.cadastros import PerfilUsuario, Usuario
    u = Usuario(nome="Admin de teste", email="admin@cargos.teste", ativo=True,
                senha_hash=gerar_hash("senha-de-teste-123"),
                perfil=PerfilUsuario.ADMIN, telefone="5585900000001")
    sessao_real.add(u)
    sessao_real.flush()
    return u


@banco_
def test_juntar_move_pessoas_pisos_e_pedidos_e_inativa_os_outros(sessao_real, dono):
    s = sessao_real
    a = svc_cargos.achar_ou_criar_cargo(s, "SERVENTE")
    b = svc_cargos.achar_ou_criar_cargo(s, "SERVENTE DE OBRA")
    c = svc_cargos.achar_ou_criar_cargo(s, "SERVENTE DE OBRAS", cbo="7170-20")
    conv1 = svc_cargos.achar_ou_criar_convencao(s, "CE-Teste Um")
    conv2 = svc_cargos.achar_ou_criar_convencao(s, "CE-Teste Dois")
    svc_cargos.cruzamento(s, a.id, conv1.id, criar=True)
    svc_cargos.cruzamento(s, b.id, conv1.id, criar=True)      # repetido: sai inativo
    cc2 = svc_cargos.cruzamento(s, c.id, conv2.id, criar=True)  # só o que sai tem: passa
    p1 = svc_pessoas.salvar(s, {"cpf": "52998224725", "nome": "Fulano Um",
                                "admissao": "2026-01-05", "cargo_id": b.id}, dono)
    p2 = svc_pessoas.salvar(s, {"cpf": "11144477735", "nome": "Fulano Dois",
                                "admissao": "2026-01-05", "cargo_id": c.id}, dono)
    s.flush()
    rep = svc.listar(s)
    g = next(x for x in rep["sugestoes"] if x["chave"] == "SERVENTE")
    assert {x["id"] for x in g["cargos"]} >= {a.id, b.id, c.id}

    r = svc.juntar(s, a.id, [b.id, c.id], dono)
    assert r["pessoas"] == 2
    s.expire_all()
    assert {p1.cargo_id, p2.cargo_id} == {a.id}
    assert s.execute(text("SELECT cargo_id FROM cargo_convencao WHERE id = :i"),
                     {"i": cc2.id}).scalar() == a.id
    ativos = s.execute(text("SELECT count(*) FROM cargo_convencao "
                            "WHERE cargo_id = :a AND ativo"), {"a": a.id}).scalar()
    assert ativos == 2
    assert s.execute(text("SELECT count(*) FROM cargos WHERE id = ANY(:i) AND ativo"),
                     {"i": [b.id, c.id]}).scalar() == 0
    assert s.execute(text("SELECT cbo FROM cargos WHERE id = :a"), {"a": a.id}).scalar()
    with pytest.raises(ErroValidacao):
        svc.juntar(s, a.id, [a.id], dono)
