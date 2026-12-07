# -*- coding: utf-8 -*-
"""Mandar SPs do meu lote para o lote de outra pessoa (03/12/2026).

O dono: *"quando eu estivesse no lote, eu queria encaminhar o lote para um outro
usuário do sistema (…) selecionaria o lote, aí um botão para encaminhar para outro
usuário, aí listaria os usuários e selecionaria e enviaria."*"""
import pytest

from tests.test_analisesps_banco import semear, sp
from tests.test_analisesps_usuarios_banco import (  # noqa: F401 — fixtures
    app, banco_acesso, criar, entrar_como)

pytestmark = pytest.mark.banco


def _pessoas():
    criar(login="marcelo", senha="senha-do-marcelo", nome="MARCELO", telas=("lote",),
          pode_operar=True)
    criar(login="ana", senha="senha-da-ana", nome="ANA", telas=("lote",), pode_operar=True)
    criar(login="bia", senha="senha-da-bia", nome="BIA", telas=("solicitacoes",))


def test_so_quem_tem_o_LOTE_recebe_e_eu_nao_entro_na_lista(app):
    from app.apps.analisesps import lote
    _pessoas()
    assert [d["nome"] for d in lote.destinatarios("marcelo")] == ["ANA"]


def test_as_marcadas_vao_para_o_TOPO_do_lote_dela_e_o_meu_fica(app):
    from app.apps.analisesps import lote
    _pessoas()
    lote.salvar("Pagar hoje\n1400000001\n1400000002\n1400000003", "MARCELO", "marcelo")
    lote.salvar("Dela\n1400000009", "ANA", "ana")
    feito = lote.enviar_a_outro(["1400000001", "1400000003"], "ana", "MARCELO", "marcelo")
    assert feito["para"] == "ANA" and feito["quantas"] == 2 and feito["tirados"] == 0
    dela = lote.ler("ana")["conteudo"].splitlines()
    assert dela[0].startswith("Enviado por MARCELO em ")
    assert dela[1:3] == ["1400000001", "1400000003"] and "1400000009" in dela
    assert "1400000001" in lote.ler("marcelo")["conteudo"], "é cópia: o meu fica"


def test_tirar_do_meu_e_quem_nao_esta_na_lista_e_recusado(app):
    from app.apps.analisesps import lote
    _pessoas()
    lote.salvar("Pagar hoje\n1400000001\n1400000002", "MARCELO", "marcelo")
    feito = lote.enviar_a_outro(["1400000001"], "ana", "MARCELO", "marcelo", tirar_do_meu=True)
    assert feito["tirados"] == 1 and "1400000001" not in lote.ler("marcelo")["conteudo"]
    with pytest.raises(ValueError):
        lote.enviar_a_outro(["1400000002"], "bia", "MARCELO", "marcelo")
    lote.salvar("", "MARCELO", "marcelo")
    with pytest.raises(ValueError, match="vazio"):
        lote.enviar_a_outro([], "ana", "MARCELO", "marcelo")


def test_sem_nada_marcado_vai_o_LOTE_INTEIRO_com_os_grupos(app):
    """07/12/2026, o dono: *"às vezes eu tenho um lote e eu quero compartilhar com outro
    usuário. Aí um botão compartilhar (…) a pessoa recebe aquelas informações."*"""
    from app.apps.analisesps import lote
    _pessoas()
    lote.salvar("Pagar hoje\n1400000001\n1400000002\n\nAmanhã\n1400000003",
                "MARCELO", "marcelo")
    lote.salvar("Dela\n1400000009", "ANA", "ana")
    feito = lote.enviar_a_outro([], "ana", "MARCELO", "marcelo")
    assert feito["quantas"] == 3 and feito["grupos"] == 2
    grupos = lote.separar_grupos(lote.ler("ana")["conteudo"])
    assert grupos[0]["titulo"].startswith("Pagar hoje (de MARCELO, ")
    assert grupos[0]["ids"] == ["1400000001", "1400000002"]
    assert grupos[1]["titulo"].startswith("Amanhã (de MARCELO, ") and grupos[1]["ids"] == ["1400000003"]
    assert grupos[2] == {"titulo": "Dela", "ids": ["1400000009"]}
    assert "1400000003" in lote.ler("marcelo")["conteudo"], "é cópia: o meu fica"


def test_pela_TELA_o_botao_aparece_e_o_envio_chega(app):
    from app.apps.analisesps import lote
    _pessoas()
    semear([sp("1400000001", credor="FULANO", valor="100,00")])
    lote.salvar("Pagar hoje\n1400000001", "MARCELO", "marcelo")
    with app.test_client() as cliente:
        entrar_como(cliente, "marcelo", "senha-do-marcelo")
        html = cliente.get("/analisesps/lote").get_data(as_text=True)
        assert ">\n            Compartilhar</button>" in html and '<option value="ana">ANA</option>' in html
        r = cliente.post("/analisesps/lote", data={
            "acao": "enviar_a_usuario", "ids": "1400000001", "para": "ana"})
        assert r.status_code == 302 and "ANA" in r.headers["Location"].replace("%20", " ")
    assert "1400000001" in lote.ler("ana")["conteudo"]
    assert "1400000001" in lote.ler("marcelo")["conteudo"]
