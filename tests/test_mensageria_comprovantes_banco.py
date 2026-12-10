# -*- coding: utf-8 -*-
"""Encaminhar comprovantes (02/12/2026) com banco de verdade (migração 135):
o cadastro, do centro de custo à obra, a cópia, a trava de repetição e o
interruptor do tipo. Nenhum teste fala com o Telegram nem com o Z-API."""
from __future__ import annotations

import contextlib

import pytest
from sqlalchemy import text

from app.apps import notificador as n
from app.apps.mensageria import comprovantes as cp, core, db as mdb

pytestmark = pytest.mark.banco


@pytest.fixture
def conn(banco, monkeypatch):
    with banco.connect() as c:
        trans = c.begin()
        for t in ("comprovante_copias", "comprovante_destinos", "telegram_cadastros", "envios", "parametros"):
            c.execute(text(f"DELETE FROM mensageria.{t}"))

        @contextlib.contextmanager
        def _mesma():
            yield c
        monkeypatch.setattr(mdb, "conexao", _mesma)
        monkeypatch.setattr(mdb, "disponivel", lambda: True)
        core.gravar_parametro(c, core.WHATSAPP_LIGADO, "1", "teste")
        yield c
        trans.rollback()


@pytest.fixture
def envios(monkeypatch):
    """Os envios de verdade viram anotação."""
    feitos = []
    monkeypatch.setattr(n, "_wa_enviar_arquivo", lambda dest, tipo, **kw:
                        feitos.append(("whatsapp", dest, kw.get("legenda"), kw.get("arquivo_url"))) or
                        {"ok": True, "detalhe": "ok"})
    monkeypatch.setattr(n, "_wa_enviar_texto", lambda dest, msg:
                        feitos.append(("whatsapp", dest, msg, None)) or {"ok": True, "detalhe": "ok"})
    monkeypatch.setattr(n, "_tg_notificar", lambda **kw:
                        feitos.append(("telegram", kw.get("chat_id"), kw.get("mensagem"), kw.get("arquivo_url")))
                        or {"ok": True, "chat_id": kw.get("chat_id"), "detalhe": "ok"})
    return feitos


def _obra(conn, codigo, nome):
    return conn.execute(text("INSERT INTO obras (codigo, nome) VALUES (:c, :n) RETURNING id"),
                        {"c": codigo, "n": nome}).scalar()


def _colab(conn, nome, cpf, telefone, situacao="ATIVO"):
    return conn.execute(text("""INSERT INTO colaboradores (nome, cpf, telefone, situacao)
                                VALUES (:n, :c, :t, :s) RETURNING id"""),
                        {"n": nome, "c": cpf, "t": telefone, "s": situacao}).scalar()


@pytest.fixture
def cena(conn):
    return {"alfredao": _obra(conn, "ESCALFREDAO", "Escola Alfredão"),
            "creche": _obra(conn, "CRECHE01", "Creche Municipal do Centro"),
            "outra": _obra(conn, "OUTRA", "Outra obra qualquer"),
            "ana": _colab(conn, "ANA LIMA", "11111111111", "(85) 99999-0001"),
            "dan": _colab(conn, "DAN SEM DDD", "44444444444", "99999-0004")}


def test_a_migracao_135_criou_as_tabelas(conn):
    assert cp.instalado(conn)


def test_os_tres_jeitos_de_receber(conn, cena):
    g = cp.salvar(conn, {"tipo": "GRUPO", "nome": "Grupo Alfredão", "destino": "120363012345678901-group",
                         "obras": [cena["alfredao"]]}, "Marcelo")
    p = cp.salvar(conn, {"tipo": "PESSOA", "nome": "Fiscal da prefeitura", "telefone": "(85) 98888-0000",
                         "obras": [cena["alfredao"], cena["creche"]]}, "Marcelo")
    c = cp.salvar(conn, {"tipo": "COLABORADOR", "colaborador_id": cena["ana"], "canal": "TELEGRAM",
                         "obras": [cena["creche"]]}, "Marcelo")
    assert (g["canal"], g["destino"]) == ("WHATSAPP", "120363012345678901-group")
    assert (p["canal"], p["destino"]) == ("WHATSAPP", "5585988880000")
    assert (c["canal"], c["nome"]) == ("TELEGRAM", "ANA LIMA")
    assert [o["id"] for o in p["obras_rotulo"]] == sorted([cena["alfredao"], cena["creche"]])
    assert all(o["rotulo"] for o in p["obras_rotulo"])


def test_quem_recebe_de_uma_obra(conn, cena):
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G1", "destino": "120363000000000001-group",
                     "obras": [cena["alfredao"]]})
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G2", "destino": "120363000000000002-group",
                     "obras": [cena["creche"]]})
    assert [d["nome"] for d in cp.listar(conn, obra_id=cena["creche"])] == ["G2"]


@pytest.mark.parametrize("dados, frase", [
    ({"tipo": "GRUPO", "nome": "G", "destino": "120363000000000001-group", "obras": []}, "pelo menos uma obra"),
    ({"tipo": "GRUPO", "nome": "", "destino": "120363000000000001-group"}, "nome do grupo"),
    ({"tipo": "PESSOA", "nome": "X", "telefone": "9999-0000"}, "DDD"),
    ({"tipo": "COLABORADOR", "canal": "TELEGRAM"}, "colaborador na lista"),
    ({"tipo": "FAX"}, "escolha"),
])
def test_cadastro_torto_e_recusado(conn, cena, dados, frase):
    dados = {"obras": [cena["alfredao"]], **dados}
    with pytest.raises(ValueError, match=frase):
        cp.salvar(conn, dados)


def test_colaborador_sem_ddd_nao_entra_por_whatsapp(conn, cena):
    with pytest.raises(ValueError, match="sem DDD"):
        cp.salvar(conn, {"tipo": "COLABORADOR", "colaborador_id": cena["dan"], "canal": "WHATSAPP",
                         "obras": [cena["alfredao"]]})


def test_do_centro_de_custo_a_obra(conn, cena):
    assert cp.obras_dos_centros(conn, ["ESCALFREDAO"]) == [cena["alfredao"]]
    assert cp.obras_dos_centros(conn, ['["creche01"]']) == [cena["creche"]]
    assert cp.obras_dos_centros(conn, ["Escola Alfredão"]) == [cena["alfredao"]]
    assert cp.obras_dos_centros(conn, ["123 - ESCALFREDAO"]) == [cena["alfredao"]]
    assert cp.obras_dos_centros(conn, ["Municipal do Centro"]) == [cena["creche"]]   # pedaço do nome, uma obra só
    assert cp.obras_dos_centros(conn, ["obra"]) == []                                # curto demais
    _obra(conn, "CRECHE02", "Creche Municipal do Centro Sul")
    assert cp.obras_dos_centros(conn, ["Municipal do Centro"]) == []                 # casa com duas: nenhuma
    assert cp.obras_dos_centros(conn, ["ADM", ""]) == []
    # a célula da SPsBD com várias obras (o separador do Análise de SPs)
    assert cp.obras_dos_centros(conn, ["ESCALFREDAO, CRECHE01"]) == [cena["alfredao"], cena["creche"]]
    assert cp.obras_dos_centros(conn, ["escalfredao/creche01"]) == [cena["alfredao"], cena["creche"]]


def test_a_copia_vai_para_quem_acompanha_a_obra_e_so_para_ele(conn, cena, envios):
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "Grupo Alfredão", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "Grupo Creche", "destino": "120363000000000009-group",
                     "obras": [cena["creche"]]})
    r = cp._encaminhar_agora(sp="1483033813", centros=["ESCALFREDAO"], mensagem="*Informação de Pagamento*",
                             arquivo_url="https://x/y.pdf?dl=1")
    assert r["enviadas"] == 1
    assert envios == [("whatsapp", "120363012345678901-group", "*Informação de Pagamento*", "https://x/y.pdf?dl=1")]
    reg = conn.execute(text("SELECT tipo, destinatario, status FROM mensageria.envios")).mappings().all()
    assert [dict(x) for x in reg] == [{"tipo": "baixa.comprovante_copia",
                                       "destinatario": "120363012345678901-group", "status": "ENVIADO"}]


def test_o_mesmo_comprovante_de_novo_nao_manda_de_novo(conn, cena, envios):
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    r = cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert len(envios) == 1 and r["puladas"] == 1


def test_colaborador_pelo_telegram(conn, cena, envios):
    from app.apps.mensageria import telegram_cadastro as tc
    tc.gravar_cadastro(conn, chat_id=4321, cpf="11111111111", telefone="5585999990001")
    cp.salvar(conn, {"tipo": "COLABORADOR", "colaborador_id": cena["ana"], "canal": "TELEGRAM",
                     "obras": [cena["alfredao"]]})
    cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert envios == [("telegram", "4321", "m", "u")]


def test_colaborador_sem_telegram_fica_anotado_sem_destino(conn, cena, envios):
    d = cp.salvar(conn, {"tipo": "COLABORADOR", "colaborador_id": cena["ana"], "canal": "TELEGRAM",
                         "obras": [cena["alfredao"]]})
    assert d["sem_destino"] is True
    r = cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert envios == [] and r["falhas"] == 1
    st = conn.execute(text("SELECT status FROM mensageria.comprovante_copias")).scalar()
    assert st == "SEM_DESTINO"


def test_tipo_desligado_na_tela_para_tudo(conn, cena, envios):
    core.semear_tipos(conn)                 # a tela cria a linha do tipo ao abrir
    core.gravar_politica(conn, cp.TIPO, core.DESLIGADO, "Marcelo")
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert envios == []
    assert conn.execute(text("SELECT status FROM mensageria.envios")).scalar() == "DESLIGADO"


def test_whatsapp_desligado_nao_impede_o_telegram(conn, cena, envios):
    from app.apps.mensageria import telegram_cadastro as tc
    core.gravar_parametro(conn, core.WHATSAPP_LIGADO, "0", "teste")
    tc.gravar_cadastro(conn, chat_id=4321, cpf="11111111111", telefone="5585999990001")
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    cp.salvar(conn, {"tipo": "COLABORADOR", "colaborador_id": cena["ana"], "canal": "TELEGRAM",
                     "obras": [cena["alfredao"]]})
    cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert [e[0] for e in envios] == ["telegram"]


def test_o_teto_do_whatsapp_vale_para_a_copia(conn, cena, envios, monkeypatch):
    monkeypatch.setattr(core, "cabe_no_teto", lambda c, momento=None: (False, "teto de 40 por hora atingido"))
    monkeypatch.setattr(n, "_avisar_admins_do_teto", lambda *a, **k: None)
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert envios == []
    assert conn.execute(text("SELECT status FROM mensageria.comprovante_copias")).scalar() == "LIMITE"


def test_pausado_nao_recebe(conn, cena, envios):
    d = cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                         "obras": [cena["alfredao"]]})
    cp.salvar(conn, {**d, "id": d["id"], "ativo": False, "obras": d["obras"]})
    cp._encaminhar_agora(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert envios == []


def test_o_teste_da_tela_manda_pelo_mesmo_caminho(conn, cena, envios):
    d = cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                         "obras": [cena["alfredao"]]})
    r = cp.testar(d["id"], "Marcelo")
    assert r["status"] == "ENVIADO" and envios[0][1] == "120363012345678901-group"
    assert "Marcelo" in envios[0][2] and envios[0][3] is None          # sem arquivo: só o texto
    assert cp.testar(10 ** 9) is None


def test_remover(conn, cena):
    d = cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                         "obras": [cena["alfredao"]]})
    cp.remover(conn, d["id"])
    assert cp.listar(conn) == []
    with pytest.raises(LookupError):
        cp.remover(conn, d["id"])


# ---------------------------------------------------------------------------
# "Enviar ao grupo" do registro pago (para o Análise de SPs chamar)
# ---------------------------------------------------------------------------
def test_quem_recebe_diz_se_o_botao_aparece(conn, cena):
    assert cp.quem_recebe(["ESCALFREDAO"]) == []
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "Grupo Alfredão", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    assert [d["nome"] for d in cp.quem_recebe(["ESCALFREDAO"])] == ["Grupo Alfredão"]
    assert cp.quem_recebe(["CRECHE01"]) == []


def test_enviar_agora_manda_mesmo_quem_ja_recebeu(conn, cena, envios):
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    cp._encaminhar_agora(sp="9", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    r = cp.enviar_agora(sp="9", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u", por="Marcelo")
    assert len(envios) == 2
    assert r["destinos"] == [{"nome": "G", "status": "ENVIADO", "detalhe": "ok"}]
    assert "Marcelo" in conn.execute(text("SELECT detalhe FROM mensageria.comprovante_copias")).scalar()


def test_enviar_agora_sem_destinatario_nao_manda_nada(conn, cena, envios):
    r = cp.enviar_agora(sp="9", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert r["destinos"] == [] and envios == []
    with pytest.raises(ValueError, match="SP"):
        cp.enviar_agora(sp="", centros=["ESCALFREDAO"], mensagem="m")



# ---------------------------------------------------------------------------
# 10/12/2026 — "uns chegam, outros não": a cópia sai NA HORA, por comprovante,
# e o centro de custo sem obra fica à vista
# ---------------------------------------------------------------------------
def test_a_copia_sai_na_hora_sem_thread(conn, cena, envios, monkeypatch):
    import threading
    monkeypatch.setattr(threading, "Thread", lambda *a, **k: (_ for _ in ()).throw(AssertionError("thread!")))
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    r = cp.encaminhar(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert r["enviadas"] == 1 and len(envios) == 1        # quando encaminhar() volta, já saiu


def test_sp_paga_em_dois_comprovantes_manda_as_duas_copias(conn, cena, envios):
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "G", "destino": "120363012345678901-group",
                     "obras": [cena["alfredao"]]})
    cp.encaminhar(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u1", comprovante="aaaa1111")
    cp.encaminhar(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u2", comprovante="bbbb2222")
    cp.encaminhar(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u2", comprovante="bbbb2222")
    assert [e[3] for e in envios] == ["u1", "u2"]          # o mesmo PDF de novo não repete


def test_centro_de_custo_sem_obra_fica_anotado(conn, cena, envios):
    cp.encaminhar(sp="7", centros=["OBRA QUE NAO EXISTE"], mensagem="m")
    cp.encaminhar(sp="8", centros=["OBRA QUE NAO EXISTE"], mensagem="m")
    lista = cp.centros_sem_obra(conn)
    assert lista[0]["centro"] == "OBRA QUE NAO EXISTE" and lista[0]["vezes"] == 2 and lista[0]["sp"] == "8"
    assert envios == []


def test_um_destinatario_com_erro_nao_impede_os_outros(conn, cena, envios, monkeypatch):
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "A Primeiro", "destino": "120363000000000001-group",
                     "obras": [cena["alfredao"]]})
    cp.salvar(conn, {"tipo": "GRUPO", "nome": "B Segundo", "destino": "120363000000000002-group",
                     "obras": [cena["alfredao"]]})
    original = n._wa_enviar_arquivo

    def _falha_no_primeiro(dest, tipo, **kw):
        if dest.endswith("1-group"):
            raise RuntimeError("Z-API caiu")
        return original(dest, tipo, **kw)
    monkeypatch.setattr(n, "_wa_enviar_arquivo", _falha_no_primeiro)
    r = cp.encaminhar(sp="1", centros=["ESCALFREDAO"], mensagem="m", arquivo_url="u")
    assert (r["enviadas"], r["falhas"]) == (1, 1)
    assert [e[1] for e in envios] == ["120363000000000002-group"]
