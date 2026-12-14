# -*- coding: utf-8 -*-
"""As funcionalidades novas para quem NÃO é administrador (08/12/2026).

O dono: *"As últimas funcionalidades criadas, aquela de compartilhar o grupo, o
WhatsApp e etc., outros usuários que não são admin, eles não estão conseguindo
fazer. Aproveita e vê se aquele negócio de conectar ao Telegram também está
compartilhado para a pessoa que tem acesso à parte de solicitações e lote."*

Cada teste entra com um cadastro comum (Solicitações e Lote, operador, sem a tela
Comprovantes) e percorre o caminho que a pessoa percorre."""
import pytest

from tests.test_analisesps_banco import semear, sp
from tests.test_analisesps_usuarios_banco import (  # noqa: F401 — fixtures
    app, banco_acesso, criar, entrar_como)

pytestmark = pytest.mark.banco


def _equipe():
    criar(login="ana", senha="senha-da-ana", nome="ANA",
          telas=("solicitacoes", "lote"), pode_operar=True)
    criar(login="bia", senha="senha-da-bia", nome="BIA",
          telas=("solicitacoes", "lote"), pode_operar=True)


def test_no_lote_aparecem_compartilhar_whatsapp_telegram_e_o_campo_dos_comprovantes(app):
    from app.apps.analisesps import lote
    _equipe()
    semear([sp("1400000001", credor="FULANO", valor="100,00")])
    lote.salvar("Pagar hoje\n1400000001", "ANA", "ana")
    with app.test_client() as c:
        entrar_como(c, "ana", "senha-da-ana")
        html = c.get("/analisesps/lote").get_data(as_text=True)
        assert "Compartilhar</button>" in html and '<option value="bia">BIA</option>' in html
        assert "rc-enviar-abrir" in html            # o relatório pelo WhatsApp
        assert 'data-telegram="ligar"' in html      # ligar ao Telegram
        assert "form-comprovantes" in html and "ba-gerar-pix" in html
        assert c.get("/analisesps/lote/relatorio-completo/destinos").get_json()["ok"]
        r = c.post("/analisesps/lote/telegram", json={"acao": "ligar"})
        assert r.status_code == 200 and "start=" in r.get_json()["link"]
        r = c.post("/analisesps/lote", data={"acao": "enviar_a_usuario", "ids": "",
                                             "para": "bia"})
        assert r.status_code == 302
    assert "1400000001" in lote.ler("bia")["conteudo"]


def test_soltar_comprovantes_SEM_a_tela_comprovantes_entra_na_fila_e_volta(app, monkeypatch):
    """O defeito de 08/12/2026: o campo aparecia no Lote e nas Solicitações, mas o
    envio só abria para quem tinha a tela Comprovantes — os outros levavam 404."""
    import io

    from app.apps.analisesps import comprovantes, tarefas
    guardados = []
    monkeypatch.setattr(comprovantes, "guardar", lambda *a, **k: guardados.append(a))
    monkeypatch.setattr(tarefas, "disparar", lambda *a, **k: None)
    _equipe()
    semear([sp("1400000001", credor="FULANO", valor="100,00")])
    with app.test_client() as c:
        entrar_como(c, "ana", "senha-da-ana")
        for volta in ("/analisesps/lote", "/analisesps/solicitacoes?status=Agendar"):
            r = c.post("/analisesps/comprovantes/enviar", data={
                "voltar": volta, "arquivos": (io.BytesIO(b"%PDF-1.4"), "c.pdf")},
                content_type="multipart/form-data")
            assert r.status_code == 302, r.status_code
            destino = r.headers["Location"]
            assert destino.startswith(volta.split("?")[0])
            assert "quem+cuida+da+baixa" in destino   # sem a tela, não manda para ela
        # e a tela Comprovantes continua fechada para ela
        assert c.get("/analisesps/comprovantes").status_code == 404
        html = c.get("/analisesps/lote?comprovantes_aviso=ok").get_data(as_text=True)
        assert "form-comprovantes" in html and "ver em Comprovantes" not in html
    assert len(guardados) == 2


def test_quem_TEM_a_tela_comprovantes_continua_com_o_link(app, monkeypatch):
    import io

    from app.apps.analisesps import comprovantes, tarefas
    monkeypatch.setattr(comprovantes, "guardar", lambda *a, **k: None)
    monkeypatch.setattr(tarefas, "disparar", lambda *a, **k: None)
    criar(login="caio", senha="senha-do-caio", nome="CAIO",
          telas=("lote", "comprovantes"), pode_operar=True)
    semear([sp("1400000001", credor="FULANO", valor="100,00")])
    with app.test_client() as c:
        entrar_como(c, "caio", "senha-do-caio")
        r = c.post("/analisesps/comprovantes/enviar", data={
            "voltar": "/analisesps/lote", "arquivos": (io.BytesIO(b"%PDF-1.4"), "c.pdf")},
            content_type="multipart/form-data")
        assert "na+tela+Comprovantes" in r.headers["Location"]
        assert "quem+cuida" not in r.headers["Location"]
        html = c.get("/analisesps/lote?comprovantes_aviso=ok").get_data(as_text=True)
        assert "ver em Comprovantes" in html


def test_quem_so_tem_a_tela_de_PAGAR_nao_solta_comprovante(app):
    """Abrir o envio para Lote e Solicitações não o abre para qualquer tela."""
    criar(login="davi", senha="senha-do-davi", nome="DAVI", telas=("relatorio",),
          pode_operar=True)
    with app.test_client() as c:
        entrar_como(c, "davi", "senha-do-davi")
        assert c.post("/analisesps/comprovantes/enviar").status_code == 404
