# -*- coding: utf-8 -*-
"""Mandar o relatório completo do lote direto a um grupo/contato do WhatsApp
(07/12/2026). A Mensageria e o Z-API são dublados — nada sai daqui."""
import contextlib
import types

import pytest


@pytest.fixture
def mundo(monkeypatch, tmp_path):
    from app.apps import notificador
    from app.apps.analisesps import encaminhar, enviar_relatorio as er
    from app.apps.mensageria import core, db as mdb, telegram_cadastro as tc
    monkeypatch.setattr(er, "_da_mensageria", lambda: [
        {"id": "m1", "nome": "Grupo Obra X", "tipo": "Grupo", "destino": "120363000000000001-group",
         "grupo": True, "telefone": ""},
        {"id": "m2", "nome": "FULANO", "tipo": "Pessoa", "destino": "5585999990001",
         "grupo": False, "telefone": "5585999990001"}])
    monkeypatch.setattr(encaminhar, "listar_contatos", lambda: [
        {"nome": "Fulano (repetido)", "telefone": "5585999990001"},
        {"nome": "BELTRANA", "telefone": "5585988880002"}])
    monkeypatch.setattr(mdb, "disponivel", lambda: True)
    monkeypatch.setattr(mdb, "conexao", lambda: contextlib.nullcontext(None))
    estado = {"canais": ("whatsapp",), "teto": (True, ""), "enviados": [], "registro": []}
    monkeypatch.setattr(core, "decidir", lambda conn, tipo: types.SimpleNamespace(
        canais=estado["canais"], motivo=""))
    monkeypatch.setattr(core, "cabe_no_teto", lambda conn: estado["teto"])
    monkeypatch.setattr(core, "registrar", lambda conn, **k: estado["registro"].append(k))
    monkeypatch.setattr(tc, "motivo_do_bloqueio", lambda conn, **k: None)
    monkeypatch.setattr(notificador, "_wa_enviar_arquivo",
                        lambda destino, tipo, **k: estado["enviados"].append((destino, k)) or {"ok": True})
    pdf = tmp_path / "rel.pdf"
    pdf.write_bytes(b"%PDF-1.4 teste")
    estado["pdf"] = str(pdf)
    return estado


def test_a_LISTA_junta_grupos_da_mensageria_e_contatos_sem_repetir(mundo):
    from app.apps.analisesps import enviar_relatorio as er
    lista = er.destinos()
    assert [(d["nome"], d["tipo"]) for d in lista] == [
        ("Grupo Obra X", "Grupo"), ("BELTRANA", "Contato"), ("FULANO", "Pessoa")]


def test_ENVIA_o_PDF_inteiro_ao_grupo_com_o_ID_intacto_e_registra(mundo):
    from app.apps.analisesps import enviar_relatorio as er
    feito = er.enviar(mundo["pdf"], "Relatório.pdf", ["m1", "c5585988880002"], legenda="Pagamentos 07/12")
    assert [d["status"] for d in feito["destinos"]] == ["ENVIADO", "ENVIADO"]
    destino, k = mundo["enviados"][0]
    assert destino == "120363000000000001-group" and k["nome_arquivo"] == "Relatório.pdf"
    assert k["arquivo_base64"] and k["legenda"] == "Pagamentos 07/12"
    assert len(mundo["registro"]) == 2 and mundo["registro"][0]["tipo"] == "analisesps.encaminhar"


def test_DESLIGADO_e_TETO_nao_enviam_e_destino_de_fora_e_recusado(mundo):
    from app.apps.analisesps import enviar_relatorio as er
    mundo["canais"] = ("telegram",)
    assert er.enviar(mundo["pdf"], "r.pdf", ["m1"])["destinos"][0]["status"] == "DESLIGADO"
    mundo["canais"], mundo["teto"] = ("whatsapp",), (False, "teto de 20 por hora")
    assert er.enviar(mundo["pdf"], "r.pdf", ["m1"])["destinos"][0]["status"] == "LIMITE"
    assert mundo["enviados"] == []
    with pytest.raises(ValueError):
        er.enviar(mundo["pdf"], "r.pdf", ["c5511900000000"])     # não está na lista
    with pytest.raises(ValueError):
        er.enviar(mundo["pdf"], "r.pdf", [])
