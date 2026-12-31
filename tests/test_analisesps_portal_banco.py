# -*- coding: utf-8 -*-
"""
SOLICITAÇÕES PELO PORTAL DO ERP (23/12/2026), com banco de verdade.

O dono: *"dentro do Portal, um botão Solicitações de Pagamento Pipefy (…) clica
e redireciona para nova aba abrindo Solicitações (…) cruzar esse nome com o login
do ERP Portal, e entrar em Solicitações já filtrado com esse nome e bloquear o
manuseio do filtro (…) cuidado com o nome, pode ter acentuação, um espaço a mais."*

Dados INVENTADOS.
"""
import pytest

from tests.test_analisesps_banco import semear, sp
from tests.test_analisesps_conciliacao_banco import (  # noqa: F401 — fixtures
    app, banco_acesso, banco_conc)

pytestmark = pytest.mark.banco


_CRIADOS = []


@pytest.fixture(autouse=True)
def _apaga_os_usuarios_do_erp_criados():
    """O schema do ERP não é esvaziado entre os testes daqui: o que este arquivo
    cria, ele mesmo apaga — senão sobra gente para os testes do ERP."""
    yield
    if not _CRIADOS:
        return
    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        marcas = ",".join("?" for _ in _CRIADOS)
        conn.execute(f"DELETE FROM public.colaboradores WHERE usuario_id IN ({marcas})",
                     tuple(_CRIADOS))
        conn.execute(f"DELETE FROM public.usuarios WHERE id IN ({marcas})", tuple(_CRIADOS))
        conn.commit()
    _CRIADOS.clear()


def _usuario_do_erp(nome_usuario, nome_colaborador=None, ativo=True):
    import uuid
    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO public.usuarios (nome, email, senha_hash, perfil, ativo) "
            "VALUES (?, ?, 'x', 'ADMINISTRATIVO_OBRA', ?) RETURNING id",
            (nome_usuario, f"{uuid.uuid4().hex[:10]}@portal.teste", ativo))
        uid = cur.fetchone()[0]
        _CRIADOS.append(uid)
        if nome_colaborador:
            conn.execute("INSERT INTO public.colaboradores (nome, cpf, usuario_id) "
                         "VALUES (?, ?, ?)", (nome_colaborador, uuid.uuid4().hex[:11], uid))
        conn.commit()
    return uid


def _sps():
    semear([sp("2000000001", responsavel="JOÃO  DA SILVA ", credor="LOJA A",
               status_pgt="Pagar", valor="10,00", vencimento="10/10/2026"),
            sp("2000000002", responsavel="joao da silva", credor="LOJA B",
               status_pgt="Pago", valor="20,00", vencimento="11/10/2026",
               comprovante="https://www.dropbox.com/s/abc/comprovante.pdf"),
            sp("2000000003", responsavel="MARIA SOUZA", credor="LOJA OUTRA",
               status_pgt="Pagar", valor="30,00", vencimento="12/10/2026")])


def test_entra_pelo_login_do_erp_e_ve_so_as_SPs_em_que_e_o_responsavel(banco_conc, app):
    _sps()
    uid = _usuario_do_erp("Joao", "João da Silva")
    with app.test_client() as cliente:
        with cliente.session_transaction() as sessao:
            sessao["erp_usuario_id"] = uid
        r = cliente.get("/analisesps/portal")
        assert r.status_code == 302 and r.headers["Location"].endswith("/analisesps/solicitacoes")
        html = cliente.get("/analisesps/solicitacoes").get_data(as_text=True)
        # Acento, maiúscula e espaço sobrando não atrapalham; o de outra pessoa não vem.
        assert "2000000001" in html and "2000000002" in html
        assert "2000000003" not in html and "LOJA OUTRA" not in html
        assert "só acompanhamento" in html and "(fixo)" in html
        assert "registradas por você" in html
        assert "comprovante.pdf" in html, "o comprovante abre direto da lista"
        # O filtro de responsável na URL não abre nada além do que é dele.
        html = cliente.get("/analisesps/solicitacoes?f=1&responsavel=MARIA+SOUZA"
                           ).get_data(as_text=True)
        assert "2000000003" not in html


def test_quem_entrou_pelo_portal_nao_alcanca_nenhuma_outra_tela_nem_altera(banco_conc, app):
    _sps()
    uid = _usuario_do_erp("Joao", "João da Silva")
    with app.test_client() as cliente:
        with cliente.session_transaction() as sessao:
            sessao["erp_usuario_id"] = uid
        cliente.get("/analisesps/portal")
        for url in ("/analisesps/sp/2000000001", "/analisesps/lote", "/analisesps/relatorio",
                    "/analisesps/conciliacao", "/analisesps/configuracoes"):
            assert cliente.get(url).status_code == 404, url
        r = cliente.post("/analisesps/api/alterar", json={
            "ids": ["2000000001"], "coluna": "status_pgt", "valor": "Pago"})
        assert r.status_code in (403, 404)


def test_saiu_do_ERP_saiu_daqui(banco_conc, app):
    _sps()
    uid = _usuario_do_erp("Joao", "João da Silva")
    with app.test_client() as cliente:
        with cliente.session_transaction() as sessao:
            sessao["erp_usuario_id"] = uid
        cliente.get("/analisesps/portal")
        with cliente.session_transaction() as sessao:
            sessao.pop("erp_usuario_id")
        r = cliente.get("/analisesps/solicitacoes")
        assert r.status_code == 302 and "/analisesps/portal" in r.headers["Location"]
        r = cliente.get("/analisesps/portal")
        assert "/erp/entrar" in r.headers["Location"]


def test_sem_SP_com_o_nome_dele_a_lista_vem_vazia_e_diz_o_que_fazer(banco_conc, app):
    _sps()
    uid = _usuario_do_erp("Pedro Ninguem")
    with app.test_client() as cliente:
        with cliente.session_transaction() as sessao:
            sessao["erp_usuario_id"] = uid
        cliente.get("/analisesps/portal")
        html = cliente.get("/analisesps/solicitacoes").get_data(as_text=True)
    assert "2000000001" not in html and "2000000003" not in html
    assert "Nenhuma SP com o seu nome como responsável" in html


def test_usuario_inativo_no_ERP_nao_entra(banco_conc, app):
    uid = _usuario_do_erp("Joao Inativo", ativo=False)
    with app.test_client() as cliente:
        with cliente.session_transaction() as sessao:
            sessao["erp_usuario_id"] = uid
        assert cliente.get("/analisesps/portal").status_code == 403


def test_o_portal_tem_o_botao_que_abre_numa_aba_nova():
    from app.apps.erp.core import portal
    area = next(a for a in portal.AREAS if a["chave"] == "sps_pipefy")
    assert area["nome"] == "Solicitações de Pagamento Pipefy"
    assert area["tela"] == "/analisesps/portal" and area["nova_aba"] and area["so_tela"]
