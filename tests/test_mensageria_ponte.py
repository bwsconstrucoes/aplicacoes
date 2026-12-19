# -*- coding: utf-8 -*-
"""A PONTE DO WHATSAPP (13/12/2026) — sem WhatsApp, sem banco: tudo dublado.

O que estes testes travam:
  · o endereço do Z-API só muda com ZAPI_BASE_URL, e sem ela é IDÊNTICO ao de antes;
  · a tradução do que chega do WhatsApp para o formato do sistema (telefone, "-group");
  · a ponte só sobe com PONTE_WHATSAPP=1, e só conecta quem segura a trava;
  · o endereço que imita o Z-API: 404 para senha errada, 503 desconectado,
    texto, imagem e documento chegando à conexão certa;
  · a aba "Números do WhatsApp" só abre para quem configura as mensagens.

O que NÃO dá para testar aqui: a conversa de verdade com o WhatsApp (o QR Code,
o pareamento, a entrega). Isso só se vê com um número real, no Render.
"""
from __future__ import annotations

import base64
import contextlib
import datetime as dt
import types

import pytest
from flask import Flask

from app.apps import zapi_base
from app.apps.erp import routes
from app.apps.erp.db.models.cadastros import PerfilUsuario as P
from app.apps.mensageria import gestao  # noqa: F401 — pendura as rotas no ERP
from app.apps.mensageria.ponte import api_zapi, gerente, motor

from conftest import SessaoFalsa, novo_usuario


# ---------------------------------------------------------------------------
# O endereço: Z-API ou ponte
# ---------------------------------------------------------------------------
def test_sem_variavel_o_endereco_e_o_do_zapi_com_as_credenciais_de_quem_chama(monkeypatch):
    monkeypatch.delenv("ZAPI_BASE_URL", raising=False)
    monkeypatch.setenv("ZAPI_INSTANCE_ID", "DO-RENDER")
    monkeypatch.setenv("ZAPI_API_TOKEN", "tok-render")
    # O Make manda as próprias credenciais: sem a ponte, elas valem, como sempre valeram
    assert zapi_base.url_da_instancia("DO-MAKE", "tok-make") == \
        "https://api.z-api.io/instances/DO-MAKE/token/tok-make"
    assert zapi_base.url_da_instancia() == "https://api.z-api.io/instances/DO-RENDER/token/tok-render"


def test_com_a_ponte_valem_sempre_as_credenciais_do_render(monkeypatch):
    monkeypatch.setenv("ZAPI_BASE_URL", "https://bws.onrender.com/ponte/")
    monkeypatch.setenv("ZAPI_INSTANCE_ID", "PONTE1")
    monkeypatch.delenv("ZAPI_API_TOKEN", raising=False)
    monkeypatch.setenv("ZAPI_INSTANCE_TOKEN", "tok-ponte")          # o apelido antigo também vale
    assert zapi_base.usando_ponte()
    assert zapi_base.url_da_instancia("DO-MAKE", "tok-make") == \
        "https://bws.onrender.com/ponte/instances/PONTE1/token/tok-ponte"


def test_os_cinco_clientes_do_zapi_perguntam_o_endereco_no_mesmo_lugar(monkeypatch):
    monkeypatch.setenv("ZAPI_BASE_URL", "https://x/ponte")
    monkeypatch.setenv("ZAPI_INSTANCE_ID", "I")
    monkeypatch.setenv("ZAPI_API_TOKEN", "T")
    from app.apps import notificador
    from app.apps.chatbot import zapi_sender
    from app.apps.emissaonf import zapi as nf
    from app.apps.validasp import zapi as vs
    assert notificador._wa_url("send-text") == "https://x/ponte/instances/I/token/T/send-text"
    assert zapi_sender._url("send-text") == "https://x/ponte/instances/I/token/T/send-text"
    assert nf._base({"ZAPI_INSTANCE_ID": "a", "ZAPI_API_TOKEN": "b"}) == "https://x/ponte/instances/I/token/T"
    assert vs._base_url({"instance_id": "a", "api_token": "b"}) == "https://x/ponte/instances/I/token/T"


# ---------------------------------------------------------------------------
# Tradução
# ---------------------------------------------------------------------------
def J(user, server="s.whatsapp.net", device=0):
    return types.SimpleNamespace(User=user, Server=server, Device=device)


def test_conversa_no_formato_do_sistema():
    assert motor.conversa_de(J("5585999990000")) == "5585999990000"
    assert motor.conversa_de(J("120363012345678901", "g.us")) == "120363012345678901-group"
    assert motor.conversa_de(J("123456789", "lid")) == "123456789@lid"       # não vira telefone falso
    assert motor.conversa_de(None) == ""
    assert motor.jid_em_texto(J("5585999990000", device=12)) == "5585999990000:12@s.whatsapp.net"


@pytest.mark.parametrize("destino,esperado", [
    ("5585999990000", ("5585999990000", "s.whatsapp.net")),
    ("+55 (85) 99999-0000", ("5585999990000", "s.whatsapp.net")),
    ("120363012345678901-group", ("120363012345678901", "g.us")),
    ("120363012345678901@g.us", ("120363012345678901", "g.us")),
    ("558599990000-1612345678", ("558599990000-1612345678", "g.us")),
])
def test_destino_vira_jid(destino, esperado):
    assert motor.jid_do_destino(destino) == esperado


def test_destino_invalido_e_recusado():
    for d in ("", "123", "abc"):
        with pytest.raises(ValueError):
            motor.jid_do_destino(d)


class Msg:
    """Imita a mensagem do protobuf: só os campos preenchidos 'existem'."""
    def __init__(self, **campos):
        self.conversation = ""
        self.__dict__.update(campos)

    def HasField(self, nome):
        return nome in self.__dict__ and nome != "conversation"


def _evento(msg, chat=None, sender=None, grupo=False, de_mim=False, ts=1765630000):
    fonte = types.SimpleNamespace(Chat=chat or J("5585999990000"), Sender=sender or J("5585999990000"),
                                  IsGroup=grupo, IsFromMe=de_mim, SenderAlt=J(""))
    info = types.SimpleNamespace(MessageSource=fonte, ID="ABC123", Pushname="Fulano", Timestamp=ts)
    return types.SimpleNamespace(Info=info, Message=msg)


def test_traduz_texto_imagem_documento():
    m = motor.traduzir_mensagem(_evento(Msg(conversation="oi")))
    assert m["tipo"] == "texto" and m["texto"] == "oi" and m["conversa"] == "5585999990000"
    assert m["momento"] == dt.datetime.fromtimestamp(1765630000, dt.timezone.utc)
    m = motor.traduzir_mensagem(_evento(Msg(imageMessage=types.SimpleNamespace(caption="foto"))))
    assert (m["tipo"], m["texto"]) == ("imagem", "foto")
    m = motor.traduzir_mensagem(_evento(Msg(documentMessage=types.SimpleNamespace(caption="", fileName="nf.pdf")),
                                        chat=J("1203", "g.us"), grupo=True))
    assert (m["tipo"], m["nome_arquivo"], m["conversa"], m["eh_grupo"]) == ("documento", "nf.pdf", "1203-group", True)


def test_mensagem_temporaria_e_desembrulhada_e_recibo_e_ignorado():
    dentro = Msg(extendedTextMessage=types.SimpleNamespace(text="some em 7 dias"))
    m = motor.traduzir_mensagem(_evento(Msg(ephemeralMessage=types.SimpleNamespace(message=dentro))))
    assert m["texto"] == "some em 7 dias"
    assert motor.traduzir_mensagem(_evento(Msg())) is None
    assert motor.traduzir_mensagem(types.SimpleNamespace(Info=None)) is None


def test_remetente_lid_em_grupo_usa_o_telefone_quando_vem():
    ev = _evento(Msg(conversation="x"), chat=J("1203", "g.us"), sender=J("999", "lid"), grupo=True)
    ev.Info.MessageSource.SenderAlt = J("5585988887777")
    assert motor.traduzir_mensagem(ev)["remetente"] == "5585988887777"


def test_timestamp_em_milissegundos():
    m = motor.traduzir_mensagem(_evento(Msg(conversation="x"), ts=1765630000123))
    assert m["momento"].year == dt.datetime.fromtimestamp(1765630000, dt.timezone.utc).year


def test_url_das_sessoes_vai_para_o_schema_proprio(monkeypatch):
    # Só parâmetros que o PostgreSQL conhece: o driver repassa tudo ao banco, e o
    # "pool_max_conns" derrubou a primeira subida no Render (13/12/2026).
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:s@h:5432/erp")
    assert motor.url_das_sessoes() == "postgres://u:s@h:5432/erp?search_path=ponte_sessoes"
    monkeypatch.setenv("DATABASE_URL", "postgres://u:s@h/erp?sslmode=require")
    assert motor.url_das_sessoes() == "postgres://u:s@h/erp?sslmode=require&search_path=ponte_sessoes"


def test_formato_zapi_do_repasse_e_o_que_o_chatbot_le():
    msg = {"mensagem_id": "M1", "conversa": "5585999990000", "eh_grupo": False, "de_mim": False,
           "remetente": "5585999990000", "remetente_nome": "Fulano", "tipo": "texto", "texto": "123.456.789-00",
           "momento": dt.datetime(2026, 12, 13, tzinfo=dt.timezone.utc)}
    p = gerente.no_formato_zapi("INST", msg)
    # Os campos que app/apps/chatbot/routes.py lê
    assert p["messageId"] == "M1" and p["phone"] == "5585999990000"
    assert p["fromMe"] is False and p["isGroup"] is False and p["text"] == {"message": "123.456.789-00"}


# ---------------------------------------------------------------------------
# O gerente: ligado só com a variável, e só quem tem a trava conecta
# ---------------------------------------------------------------------------
class ClienteFalso:
    def __init__(self, *a, **kw):
        self.parado = False
        self.enviados = []
        import threading
        self._fim = threading.Event()

    def connect(self):
        self._fim.wait(5)

    def stop(self):
        self.parado = True
        self._fim.set()

    def logout(self):
        pass

    def send_message(self, jid, texto):
        self.enviados.append(("texto", jid, texto))
        return types.SimpleNamespace(ID="SAIU1", Timestamp=0)


def test_sem_a_variavel_a_ponte_nao_sobe(monkeypatch):
    monkeypatch.delenv("PONTE_WHATSAPP", raising=False)
    chamou = []
    monkeypatch.setattr(gerente.GERENTE, "iniciar", lambda: chamou.append(1))
    gerente.iniciar_se_ligada()
    assert chamou == []
    monkeypatch.setenv("PONTE_WHATSAPP", "1")
    gerente.iniciar_se_ligada()
    assert chamou == [1]


def test_quem_nao_tem_a_trava_nao_conecta_nem_aceita_comando(monkeypatch):
    g = gerente.Gerente(fabrica=ClienteFalso, abrir_trava=lambda: None, trava_viva=lambda c: True, nome_banco="x")
    monkeypatch.setattr(gerente, "ESPERA_TRAVA_S", 0.05)
    g.iniciar()
    import time
    time.sleep(0.2)
    assert g.ativo is False and g.conexoes == {}
    with pytest.raises(ValueError, match="não está ativa"):
        g.ligar({"id": 1, "instancia": "A"})
    g.parar_tudo()


def test_com_a_trava_conecta_os_ligados_e_solta_tudo_na_saida(monkeypatch):
    situacoes = []
    monkeypatch.setattr(gerente.armazem, "numeros_ligados", lambda conn: [{"id": 7, "instancia": "A", "sessao_jid": ""}])
    monkeypatch.setattr(gerente.armazem, "anotar_situacao",
                        lambda conn, nid, sit, det="", **kw: situacoes.append((nid, sit)))
    monkeypatch.setattr(gerente.db, "conexao", contextlib.nullcontext)
    monkeypatch.setattr(motor.Conexao, "_ligar_eventos", lambda self, cli: None)
    trava = types.SimpleNamespace(close=lambda: None)
    g = gerente.Gerente(fabrica=ClienteFalso, abrir_trava=lambda: trava, trava_viva=lambda c: True, nome_banco="x")
    g.iniciar()
    import time
    for _ in range(50):
        if g.conexao(7) is not None and g.conexao(7).cliente is not None:
            break
        time.sleep(0.02)
    assert g.ativo is True and g.conexao(7).viva()
    assert (7, "AGUARDANDO_QR") in situacoes                 # sem pareamento: pede QR Code
    cli = g.conexao(7).cliente
    g.parar_tudo()
    assert cli.parado is True and g.ativo is False and g.conexoes == {}


def test_mensagem_recebida_e_guardada_e_repassada_so_se_configurado(monkeypatch):
    guardadas, repasses = [], []
    monkeypatch.setattr(gerente.db, "conexao", contextlib.nullcontext)
    monkeypatch.setattr(gerente.armazem, "guardar_mensagem", lambda conn, nid, m: guardadas.append(m) or True)
    monkeypatch.setattr(gerente, "repassar", lambda url, inst, m: repasses.append(url))
    monkeypatch.setattr(gerente.threading, "Thread",
                        lambda target, args, **kw: types.SimpleNamespace(start=lambda: target(*args)))
    g = gerente.Gerente()
    g.config[1] = {"instancia": "A", "guardar_mensagens": True, "webhook_recebidas": ""}
    g.mensagem(1, {"mensagem_id": "1", "texto": "oi"})
    assert len(guardadas) == 1 and repasses == []
    g.config[1]["webhook_recebidas"] = "https://exemplo/webhook"
    g.mensagem(1, {"mensagem_id": "2", "texto": "oi"})
    g.mensagem(1, {"mensagem_id": "3", "texto": "eu mesmo", "de_mim": True})   # a própria não volta
    assert repasses == ["https://exemplo/webhook"]
    g.config[1]["guardar_mensagens"] = False
    g.mensagem(1, {"mensagem_id": "4", "texto": "oi"})
    assert len(guardadas) == 3                                                   # a 4 não foi guardada


# ---------------------------------------------------------------------------
# O endereço que imita o Z-API
# ---------------------------------------------------------------------------
class ConexaoFalsa:
    def __init__(self, conectado=True):
        self.conectado = conectado
        self.feito = []

    def viva(self):
        return True

    def enviar_texto(self, destino, texto):
        self.feito.append(("texto", destino, texto)); return "M1"

    def enviar_imagem(self, destino, dados, legenda=""):
        self.feito.append(("imagem", destino, dados, legenda)); return "M2"

    def enviar_documento(self, destino, dados, nome, legenda="", mimetype=None):
        self.feito.append(("documento", destino, dados, nome, legenda)); return "M3"

    def enviar_audio(self, destino, dados, gravado=False):
        self.feito.append(("audio", destino, dados, gravado)); return "M4"

    def enviar_video(self, destino, dados, legenda=""):
        self.feito.append(("video", destino, dados, legenda)); return "M5"

    def grupos(self):
        return [{"id": "1203-group", "nome": "Obra X"}]


@pytest.fixture
def ponte(monkeypatch):
    a = Flask(__name__)
    a.register_blueprint(api_zapi.bp)
    conexao = ConexaoFalsa()
    numero = {"id": 1, "apelido": "BWS", "sessao_jid": "x", "situacao": "CONECTADO", "detalhe": ""}
    monkeypatch.setattr(api_zapi, "_numero",
                        lambda inst, tok: numero if (inst, tok) == ("INST", "TOK") else None)
    monkeypatch.setattr(api_zapi.GERENTE, "conexao", lambda nid: conexao if nid == 1 else None)
    monkeypatch.setattr(api_zapi.db, "conexao", contextlib.nullcontext)
    monkeypatch.setattr(api_zapi.armazem, "conversas", lambda conn, nid, limite: [
        {"conversa": "5585999990000", "eh_grupo": False, "ultimo_nome": "Fulano"}])
    return a.test_client(), conexao


B = "/ponte/instances/INST/token/TOK"


def test_senha_errada_responde_como_inexistente(ponte):
    c, _ = ponte
    r = c.post("/ponte/instances/INST/token/ERRADO/send-text", json={"phone": "5585999990000", "message": "oi"})
    assert r.status_code == 404


def test_texto_imagem_documento_audio_video(ponte):
    c, cx = ponte
    r = c.post(f"{B}/send-text", json={"phone": "5585999990000", "message": "oi"})
    assert r.status_code == 200 and r.get_json()["messageId"] == "M1"
    png = base64.b64encode(b"\x89PNG-de-mentira").decode()
    assert c.post(f"{B}/send-image", json={"phone": "5585999990000", "image": f"data:image/png;base64,{png}",
                                           "caption": "foto"}).status_code == 200
    pdf = base64.b64encode(b"%PDF-1.4 de mentira").decode()
    # Exatamente o corpo que o notificador monta (app/apps/notificador.py, _wa_enviar_arquivo)
    assert c.post(f"{B}/send-document/pdf", json={"phone": "1203-group", "document":
                  f"data:application/pdf;base64,{pdf}", "fileName": "comprovante.pdf",
                  "caption": "pago"}).status_code == 200
    assert c.post(f"{B}/send-audio", json={"phone": "5585999990000", "audio": png}).status_code == 200
    assert c.post(f"{B}/send-video", json={"phone": "5585999990000", "video": png}).status_code == 200
    tipos = [f[0] for f in cx.feito]
    assert tipos == ["texto", "imagem", "documento", "audio", "video"]
    assert cx.feito[1][2] == b"\x89PNG-de-mentira" and cx.feito[1][3] == "foto"
    assert cx.feito[2][1:] == ("1203-group", b"%PDF-1.4 de mentira", "comprovante.pdf", "pago")


def test_pedido_mal_feito_e_400(ponte):
    c, cx = ponte
    assert c.post(f"{B}/send-text", json={"phone": "", "message": "oi"}).status_code == 400
    assert c.post(f"{B}/send-text", json={"phone": "5585999990000", "message": "  "}).status_code == 400
    assert c.post(f"{B}/send-image", json={"phone": "5585999990000", "image": "isto não é arquivo"}).status_code == 400
    assert cx.feito == []


def test_desconectado_responde_503_para_quem_chama_tentar_de_novo(ponte):
    c, cx = ponte
    cx.conectado = False
    r = c.post(f"{B}/send-text", json={"phone": "5585999990000", "message": "oi"})
    assert r.status_code == 503 and "não está conectado" in r.get_json()["message"]
    assert c.get(f"{B}/status").get_json()["connected"] is False


def test_status_e_chats_no_formato_do_zapi(ponte):
    c, _ = ponte
    assert c.get(f"{B}/status").get_json()["connected"] is True
    itens = c.get(f"{B}/chats").get_json()
    assert {"phone": "1203-group", "name": "Obra X", "isGroup": True} in itens
    assert {"phone": "5585999990000", "name": "Fulano", "isGroup": False} in itens


# ---------------------------------------------------------------------------
# A aba dentro do ERP
# ---------------------------------------------------------------------------
@pytest.fixture
def app_erp():
    a = Flask(__name__)
    a.secret_key = "teste"
    a.register_blueprint(routes.bp)
    return a


def _como(app, monkeypatch, perfil):
    @contextlib.contextmanager
    def _fake():
        yield SessaoFalsa(novo_usuario(1, perfil, nome="Marcelo"))
    monkeypatch.setattr(routes, "get_session", _fake)
    c = app.test_client()
    with c.session_transaction() as s:
        s["erp_usuario_id"] = 1
    return c


def test_a_aba_entrou_no_menu_e_toda_rota_exige_configurar():
    assert any(a[0] == "msg_ponte" for a in gestao.ABAS)
    rotas = [e for e in routes._REGISTRO_PERMISSOES if e.startswith("erp.mensagens_api_ponte")
             or e == "erp.mensagens_pagina_ponte"]
    assert len(rotas) >= 11
    for e in rotas:
        assert set(routes._REGISTRO_PERMISSOES[e].values()) == {"configurar_mensagens"}, e


@pytest.mark.parametrize("perfil", [P.DIRETOR_FINANCEIRO, P.DEPARTAMENTO_PESSOAL, P.CONSULTA])
def test_quem_so_acompanha_os_envios_nao_ve_os_numeros(app_erp, monkeypatch, perfil):
    c = _como(app_erp, monkeypatch, perfil)
    assert c.get("/erp/mensagens/ponte").status_code == 403
    assert c.get("/erp/api/mensagens/ponte").status_code == 403


def test_a_aba_abre_para_o_admin(app_erp, monkeypatch):
    c = _como(app_erp, monkeypatch, P.ADMIN)
    r = c.get("/erp/mensagens/ponte")
    assert r.status_code == 200 and "Números do WhatsApp" in r.get_data(as_text=True)


def test_sem_a_migracao_a_api_explica(app_erp, monkeypatch):
    from app.apps.mensageria.ponte import tela
    monkeypatch.setattr(tela.db, "conexao", contextlib.nullcontext)
    monkeypatch.setattr(tela.armazem, "instalado", lambda conn: False)
    d = _como(app_erp, monkeypatch, P.ADMIN).get("/erp/api/mensagens/ponte").get_json()
    assert d["ok"] is True and d["nao_instalada"] is True and "147" in d["erro"]


def test_ver_por_numero_mostra_o_nome_do_grupo_e_exige_numero(app_erp, monkeypatch):
    from app.apps.mensageria.ponte import tela
    monkeypatch.setattr(tela.db, "conexao", contextlib.nullcontext)
    monkeypatch.setattr(tela.armazem, "instalado", lambda conn: True)
    monkeypatch.setattr(tela.armazem, "numero", lambda conn, nid: {"id": 1} if nid == 1 else None)
    agora = dt.datetime.now(dt.timezone.utc)
    monkeypatch.setattr(tela.armazem, "conversas", lambda conn, nid, limite: [
        {"conversa": "1203-group", "eh_grupo": True, "ultima": agora, "mensagens": 4, "ultimo_nome": "Beltrano"},
        {"conversa": "5585999990000", "eh_grupo": False, "ultima": agora, "mensagens": 1, "ultimo_nome": "Fulano"}])
    cx = types.SimpleNamespace(conectado=True, nomes_dos_grupos=lambda: {"1203-group": "Obra X"})
    monkeypatch.setattr(tela.GERENTE, "conexao", lambda nid: cx)
    c = _como(app_erp, monkeypatch, P.ADMIN)
    d = c.get("/erp/api/mensagens/ponte/conversas?id=1").get_json()
    assert [(v["conversa"], v["nome"]) for v in d["conversas"]] == [("1203-group", "Obra X"),
                                                                    ("5585999990000", "Fulano")]
    r = c.get("/erp/api/mensagens/ponte/conversas?id=99")
    assert r.status_code == 400 and "escolha um número" in r.get_json()["erro"]
    pedidos = []
    monkeypatch.setattr(tela.armazem, "mensagens", lambda conn, nid, **kw: pedidos.append((nid, kw)) or [])
    c.get("/erp/api/mensagens/ponte/mensagens?id=1&conversa=1203-group&busca=boleto")
    assert pedidos == [(1, {"conversa": "1203-group", "busca": "boleto", "limite": 200})]


def test_nomes_dos_grupos_nao_vai_ao_whatsapp_toda_vez():
    idas = []
    cx = motor.Conexao({"id": 1, "instancia": "A"}, ouvinte=None)
    cx.grupos = lambda: idas.append(1) or [{"id": "1203-group", "nome": "Obra X"}]
    assert cx.nomes_dos_grupos() == {"1203-group": "Obra X"}
    cx.nomes_dos_grupos(); cx.nomes_dos_grupos()
    assert idas == [1]
    cx.nomes_dos_grupos(validade_s=0)
    assert idas == [1, 1]


# ---------------------------------------------------------------------------
# 16/12/2026 — "no LID found": linha antiga está no WhatsApp SEM o nono dígito
# ---------------------------------------------------------------------------
def test_variantes_do_telefone_cobre_o_nono_digito():
    assert motor.variantes_do_telefone("5585988429542") == ["5585988429542", "558588429542"]
    assert motor.variantes_do_telefone("558588429542") == ["558588429542", "5585988429542"]
    assert motor.variantes_do_telefone("558532221234") == ["558532221234"]      # fixo: não mexe
    assert motor.variantes_do_telefone("14155550123") == ["14155550123"]        # fora do Brasil


def _resp(user, esta):
    return types.SimpleNamespace(IsIn=esta, JID=types.SimpleNamespace(User=user, Server="s.whatsapp.net"))


def test_envio_usa_a_grafia_registrada_e_pergunta_uma_vez_so():
    class Cli(ClienteFalso):
        perguntas = []

        def is_on_whatsapp(self, *numeros):
            self.perguntas.append(numeros)
            return [_resp("5585988429542", False), _resp("558588429542", True)]

    guardadas = []
    ouvinte = types.SimpleNamespace(mensagem=lambda nid, m: guardadas.append(m), situacao=lambda *a, **k: None)
    c = motor.Conexao({"id": 1, "instancia": "A"}, ouvinte)
    c.cliente, c.conectado = Cli(), True
    c.enviar_texto("5585988429542", "oi")
    c.enviar_texto("5585988429542", "de novo")
    assert [e[1].User for e in c.cliente.enviados] == ["558588429542", "558588429542"]
    assert Cli.perguntas == [("+5585988429542", "+558588429542")]            # uma ida, não duas
    assert guardadas[0]["conversa"] == "558588429542"                         # casa com as recebidas


def test_envio_para_quem_nao_tem_whatsapp_diz_isso_em_portugues():
    class Cli(ClienteFalso):
        def is_on_whatsapp(self, *numeros):
            return [_resp("", False) for _ in numeros]

    c = motor.Conexao({"id": 1, "instancia": "A"},
                      types.SimpleNamespace(mensagem=lambda *a: None, situacao=lambda *a, **k: None))
    c.cliente, c.conectado = Cli(), True
    with pytest.raises(ValueError, match="não tem WhatsApp"):
        c.enviar_texto("5585988429542", "oi")
    assert c.cliente.enviados == []


# ---------------------------------------------------------------------------
# 16/12/2026 — O CONECTOR DO CLAUDE: vários chats usando o mesmo WhatsApp
# ---------------------------------------------------------------------------
from app.apps.mensageria.ponte import conector  # noqa: E402

M = "/ponte/mcp/INST/TOK"


def _rpc(c, metodo, params=None, id_=1):
    corpo = {"jsonrpc": "2.0", "method": metodo, "params": params or {}}
    if id_ is not None:
        corpo["id"] = id_
    return c.post(M, json=corpo)


def _chamar(c, ferramenta, **args):
    r = _rpc(c, "tools/call", {"name": ferramenta, "arguments": args})
    assert r.status_code == 200
    res = r.get_json()["result"]
    return res["content"][0]["text"], res["isError"]


@pytest.fixture
def mcp(ponte, monkeypatch):
    c, cx = ponte
    cx.contatos = lambda: [{"destino": "558588429542", "nome": "João Silva PRF"},
                           {"destino": "5585977776666", "nome": "Maria Obra"}]
    cx.grupos_guardados = lambda: [{"id": "1203-group", "nome": "Gestão Regional da Frota"}]
    guardadas = {"558588429542": [
        {"id": 2, "momento": dt.datetime(2026, 12, 16, 15, 0, tzinfo=dt.timezone.utc), "de_mim": False,
         "remetente_nome": "João", "tipo": "texto", "texto": "o processo saiu?", "nome_arquivo": ""},
        {"id": 3, "momento": dt.datetime(2026, 12, 16, 15, 5, tzinfo=dt.timezone.utc), "de_mim": True,
         "remetente_nome": "", "tipo": "texto", "texto": "saiu sim", "nome_arquivo": ""}]}
    monkeypatch.setattr(api_zapi.armazem, "mensagens",
                        lambda conn, nid, conversa="", limite=200, busca="": list(guardadas.get(conversa, []))[:limite])
    return c, cx


def test_conector_com_senha_errada_e_404(mcp):
    c, _ = mcp
    assert c.post("/ponte/mcp/INST/ERRADA", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}).status_code == 404


def test_conector_inicia_e_lista_as_ferramentas(mcp):
    c, _ = mcp
    r = _rpc(c, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                               "clientInfo": {"name": "claude", "version": "1"}}).get_json()["result"]
    assert r["protocolVersion"] == "2025-06-18" and "tools" in r["capabilities"]
    assert "OK" in r["instructions"]                                    # pede confirmação antes de enviar
    assert _rpc(c, "notifications/initialized", id_=None).status_code == 202
    nomes = [f["name"] for f in _rpc(c, "tools/list").get_json()["result"]["tools"]]
    assert nomes == ["buscar_contato", "enviar_mensagem", "enviar_arquivo", "ler_conversa", "conversas_recentes"]
    assert c.get(M).status_code == 405                                  # sem fluxo contínuo


def test_conector_versao_desconhecida_responde_a_mais_nova():
    r = conector.atender({"apelido": "x"}, {"jsonrpc": "2.0", "id": 9, "method": "initialize",
                                            "params": {"protocolVersion": "1999-01-01"}})
    assert r["result"]["protocolVersion"] == conector.VERSOES[0]
    assert conector.atender({}, {"jsonrpc": "2.0", "id": 1, "method": "xyz"})["error"]["code"] == -32601


def test_buscar_contato_sem_acento_e_em_qualquer_ordem(mcp):
    c, _ = mcp
    texto, erro = _chamar(c, "buscar_contato", nome="prf joao")
    assert not erro and "João Silva PRF" in texto and "558588429542" in texto and "Maria" not in texto
    texto, _ = _chamar(c, "buscar_contato", nome="frota")
    assert "Gestão Regional da Frota (grupo)" in texto and "1203-group" in texto
    texto, _ = _chamar(c, "buscar_contato", nome="fulano")                 # das conversas guardadas
    assert "5585999990000" in texto
    texto, _ = _chamar(c, "buscar_contato", nome="ninguém")
    assert texto.startswith("Nenhum")


def test_enviar_mensagem_poe_o_55_e_respeita_o_grupo(mcp):
    c, cx = mcp
    texto, erro = _chamar(c, "enviar_mensagem", destino="(85) 98842-9542", texto="processo saiu")
    assert not erro and cx.feito[-1][:2] == ("texto", "5585988429542")
    _chamar(c, "enviar_mensagem", destino="1203-group", texto="bom dia")
    assert cx.feito[-1][1] == "1203-group"
    texto, erro = _chamar(c, "enviar_mensagem", destino="5585988429542", texto="  ")
    assert erro and "vazia" in texto


def test_enviar_com_o_whatsapp_desconectado_explica(mcp, monkeypatch):
    c, _ = mcp
    monkeypatch.setattr(api_zapi.GERENTE, "conexao", lambda nid: None)
    texto, erro = _chamar(c, "enviar_mensagem", destino="5585988429542", texto="oi")
    assert erro and "não está conectado" in texto


def test_enviar_arquivo_imagem_vira_foto_e_pdf_vira_documento(mcp):
    c, cx = mcp
    png = base64.b64encode(b"\x89PNG").decode()
    _, erro = _chamar(c, "enviar_arquivo", destino="5585988429542",
                      endereco=f"data:image/png;base64,{png}", legenda="olha")
    assert not erro and cx.feito[-1][0] == "imagem"
    pdf = base64.b64encode(b"%PDF").decode()
    _, erro = _chamar(c, "enviar_arquivo", destino="5585988429542",
                      endereco=f"data:application/pdf;base64,{pdf}", nome_arquivo="orcamento.pdf")
    assert not erro and cx.feito[-1][0] == "documento" and cx.feito[-1][3] == "orcamento.pdf"


def test_ler_conversa_acha_pela_grafia_com_o_nove_e_poe_em_ordem(mcp):
    c, _ = mcp
    texto, erro = _chamar(c, "ler_conversa", destino="85988429542")       # sem 55 e com o 9
    assert not erro
    linhas = texto.splitlines()
    assert linhas == ["16/12 12:00 — João: o processo saiu?", "16/12 12:05 — Você: saiu sim"]
    texto, _ = _chamar(c, "ler_conversa", destino="5585911112222")
    assert texto.startswith("Nenhuma mensagem")


def test_conversas_recentes(mcp):
    c, _ = mcp
    texto, erro = _chamar(c, "conversas_recentes")
    assert not erro and "Fulano (conversa, destino 5585999990000)" in texto


def test_conversas_do_destino():
    assert conector.conversas_do_destino("85988429542") == ["5585988429542", "558588429542"]
    assert conector.conversas_do_destino("1203@g.us") == ["1203-group"]
    assert conector.conversas_do_destino("abc@lid") == ["abc@lid"]


# ---------------------------------------------------------------------------
# 16/12/2026 — O CARTEIRO: grupo → Apps Script → resposta no grupo
# ---------------------------------------------------------------------------
from app.apps.mensageria.ponte import carteiro  # noqa: E402

ROTA = {"id": 5, "numero_id": 1, "grupo": "1203-group", "grupo_nome": "Comprovantes", "url": "https://x/exec",
        "token": "TK", "citar": True, "ativo": True}


def _msg(**kw):
    base = {"mensagem_id": "M1", "conversa": "1203-group", "eh_grupo": True, "remetente": "5585999990000",
            "remetente_nome": "Fulano", "de_mim": False, "tipo": "texto", "texto": "OK", "nome_arquivo": "",
            "mime": "", "momento": dt.datetime(2026, 12, 16, 15, 0, tzinfo=dt.timezone.utc), "_evento": "EV"}
    base.update(kw)
    return base


def test_o_que_o_carteiro_leva():
    assert carteiro.o_que_levar(_msg()) == "texto"
    assert carteiro.o_que_levar(_msg(tipo="documento", mime="application/pdf")) == "comprovante"
    assert carteiro.o_que_levar(_msg(tipo="imagem", mime="image/jpeg", texto="")) == "comprovante"
    assert carteiro.o_que_levar(_msg(tipo="documento", mime="application/zip")) is None
    assert carteiro.o_que_levar(_msg(tipo="audio", texto="")) is None
    assert carteiro.o_que_levar(_msg(texto="   ")) is None
    assert carteiro.o_que_levar(_msg(pela_ponte=True)) is None          # a resposta do Apps Script não volta
    assert carteiro.o_que_levar(_msg(de_mim=True)) == "texto"           # o dono mandando do celular vai


def test_envio_do_comprovante_segue_o_contrato():
    c = carteiro.montar_envio(ROTA, _msg(tipo="imagem", mime="image/png", texto="pago"), "comprovante", b"PNG")
    assert c["token"] == "TK" and c["tipo"] == "comprovante" and c["versao"] == 1
    assert base64.b64decode(c["arquivoB64"]) == b"PNG" and c["mime"] == "image/png"
    assert c["nomeArquivo"] == "M1.png" and c["texto"] == "pago"
    assert c["remetenteJid"] == "5585999990000" and c["remetenteNome"] == "Fulano" and c["deMim"] is False
    assert c["grupo"] == "1203-group" and c["msgId"] == "M1" and c["momento"].startswith("2026-12-16T15:00")
    t = carteiro.montar_envio(ROTA, _msg(), "texto")
    assert "arquivoB64" not in t and t["texto"] == "OK"


class _Resp:
    def __init__(self, status, dados=None, json_ok=True):
        self.status_code, self._d, self._ok = status, dados, json_ok

    def json(self):
        if not self._ok:
            raise ValueError("sem json")
        return self._d


def test_entregar_repete_uma_vez_so_em_5xx():
    chamadas = []

    def post(url, **kw):
        chamadas.append(kw["timeout"])
        return _Resp(500) if len(chamadas) == 1 else _Resp(200, {"mensagens": ["a", "", "b"]})
    msgs, resumo = carteiro.entregar("https://x", {}, post=post, pausa=0)
    assert msgs == ["a", "b"] and resumo.startswith("ok") and chamadas == [60, 60]

    chamadas.clear()
    msgs, resumo = carteiro.entregar("https://x", {}, post=lambda u, **k: chamadas.append(1) or _Resp(403), pausa=0)
    assert msgs == [] and "recusou" in resumo and chamadas == [1]               # 4xx não repete

    msgs, resumo = carteiro.entregar("https://x", {}, post=lambda u, **k: _Resp(502), pausa=0)
    assert msgs == [] and "duas tentativas" in resumo

    msgs, resumo = carteiro.entregar("https://x", {}, post=lambda u, **k: _Resp(200, json_ok=False), pausa=0)
    assert msgs == [] and "sem JSON" in resumo


def test_entregar_corta_resposta_que_inundaria_o_grupo():
    msgs, _ = carteiro.entregar("https://x", {}, post=lambda u, **k: _Resp(200, {"mensagens": list("abcdefghijklmn")}),
                                pausa=0)
    assert len(msgs) == carteiro.MAX_RESPOSTAS


class _ConexaoDoGrupo:
    def __init__(self):
        self.respostas = []

    def baixar(self, ev):
        return b"%PDF"

    def responder(self, ev, texto, citar=False):
        self.respostas.append((texto, citar))
        return "R"


def test_processar_baixa_entrega_e_posta_citando_so_a_primeira(monkeypatch):
    enviados, anotado = [], []
    monkeypatch.setattr(carteiro, "entregar", lambda url, corpo: (enviados.append(corpo) or
                                                                   (["Confirma? 1 ou 2", "Valor R$ 10"], "ok, 2 resposta(s)")))
    cx = _ConexaoDoGrupo()
    carteiro.processar(cx, ROTA, _msg(tipo="documento", mime="application/pdf", nome_arquivo="c.pdf"),
                       lambda cid, r: anotado.append((cid, r)))
    assert base64.b64decode(enviados[0]["arquivoB64"]) == b"%PDF" and enviados[0]["nomeArquivo"] == "c.pdf"
    assert cx.respostas == [("Confirma? 1 ou 2", True), ("Valor R$ 10", False)]
    assert anotado == [(5, "comprovante: ok, 2 resposta(s)")]


def test_processar_que_falha_anota_e_nao_levanta(monkeypatch):
    anotado = []

    class Quebrada(_ConexaoDoGrupo):
        def baixar(self, ev):
            raise RuntimeError("o WhatsApp não entregou o arquivo")
    carteiro.processar(Quebrada(), ROTA, _msg(tipo="imagem", mime="image/jpeg"), lambda c, r: anotado.append(r))
    assert "falhou" in anotado[0] and "não entregou" in anotado[0]


def test_gerente_leva_ao_carteiro_so_o_grupo_ligado(monkeypatch):
    levados = []
    monkeypatch.setattr(gerente.db, "conexao", contextlib.nullcontext)
    monkeypatch.setattr(gerente.armazem, "guardar_mensagem", lambda conn, nid, m: True)
    monkeypatch.setattr(gerente.armazem, "carteiros", lambda conn: [ROTA, {**ROTA, "id": 6, "grupo": "999-group",
                                                                           "ativo": False}])
    monkeypatch.setattr(gerente.carteiro, "processar", lambda c, rota, m, anotar: levados.append((rota["id"], m["texto"])))
    monkeypatch.setattr(gerente.threading, "Thread",
                        lambda target, args, **kw: types.SimpleNamespace(start=lambda: target(*args)))
    g = gerente.Gerente()
    g.config[1] = {"instancia": "A", "guardar_mensagens": True, "webhook_recebidas": ""}
    g.conexoes[1] = object()
    g.mensagem(1, _msg(texto="OK"))
    g.mensagem(1, _msg(mensagem_id="M2", texto="resposta do script", pela_ponte=True))   # eco da ponte: não
    g.mensagem(1, _msg(mensagem_id="M3", conversa="999-group", texto="grupo parado"))   # carteiro parado: não
    g.mensagem(1, _msg(mensagem_id="M4", conversa="777-group", texto="outro grupo"))    # sem carteiro: não
    g.mensagem(1, _msg(mensagem_id="M5", texto="eu mesmo", de_mim=True))                # o dono: sim
    assert levados == [(5, "OK"), (5, "eu mesmo")]


def test_motor_marca_o_que_a_ponte_mandou():
    ouvidas = []
    ouvinte = types.SimpleNamespace(mensagem=lambda nid, m: ouvidas.append(m), situacao=lambda *a, **k: None)
    c = motor.Conexao({"id": 1, "instancia": "A"}, ouvinte)

    class Cli(ClienteFalso):
        def send_message(self, jid, texto):
            return types.SimpleNamespace(ID="SAIU9", Timestamp=0)
    c.cliente, c.conectado = Cli(), True
    c.enviar_texto("1203-group", "oi")
    assert ouvidas[-1]["pela_ponte"] is True and "SAIU9" in c._enviadas


def test_jid_da_sessao_tem_todos_os_campos_obrigatorios():
    """16/12/2026: faltava o RawAgent e o número não religava depois da publicação."""
    jid = motor.jid_da_sessao("5585988429542:12@s.whatsapp.net")
    jid.SerializeToString()                                  # levantava EncodeError
    assert (jid.User, jid.Device, jid.Server) == ("5585988429542", 12, "s.whatsapp.net")
    assert motor.jid_da_sessao("") is None and motor.jid_da_sessao("sem-arroba") is None


def test_atualizar_grupos_vai_ao_whatsapp_de_novo():
    c = motor.Conexao({"id": 1, "instancia": "A"},
                      types.SimpleNamespace(mensagem=lambda *a: None, situacao=lambda *a, **k: None))
    idas = []
    c.grupos = lambda: idas.append(1) or [{"id": "1-group", "nome": "Novo"}]
    c.nomes_dos_grupos(); c.nomes_dos_grupos()
    assert len(idas) == 1                                    # guardado por 10 minutos
    c.esquecer_grupos(); c.nomes_dos_grupos()
    assert len(idas) == 2                                    # o botão força a ida


def test_grupo_aparece_pelo_nome_do_grupo_e_nao_de_quem_falou(mcp, monkeypatch):
    """17/12/2026: um grupo aparecia como "Lucius", quem mandou a última mensagem."""
    c, cx = mcp
    cx.nomes_dos_grupos = lambda: {"1203-group": "Pedal de domingo"}
    monkeypatch.setattr(api_zapi.armazem, "conversas", lambda conn, nid, limite: [
        {"conversa": "1203-group", "eh_grupo": True, "ultimo_nome": "Lucius"},
        {"conversa": "5585999990000", "eh_grupo": False, "ultimo_nome": "Fulano"}])
    texto, _ = _chamar(c, "conversas_recentes")
    assert "Pedal de domingo (grupo" in texto and "Lucius (grupo" not in texto and "Fulano (conversa" in texto
    texto, _ = _chamar(c, "buscar_contato", nome="lucius")
    assert texto.startswith("Nenhum")                         # o grupo não se acha pelo nome de quem falou


# ---------------------------------------------------------------------------
# 18/12/2026 — destino "Baixa Bradesco": PDF do grupo vira baixa, resultado no grupo
# ---------------------------------------------------------------------------
ROTA_BAIXA = {**ROTA, "url": carteiro.DESTINO_BAIXA}


def _fila_falsa(monkeypatch, situacoes):
    """A aba Comprovantes de mentira: guarda o que entrou e devolve as situações em ordem."""
    postos = []
    monkeypatch.setattr(carteiro, "_por_na_fila",
                        lambda conteudo, nome, quem: postos.append((conteudo, nome, quem)) or 77)
    seq = iter(situacoes)
    monkeypatch.setattr(carteiro, "_situacao_do_envio", lambda lote_id: next(seq))
    monkeypatch.setattr(carteiro.time, "sleep", lambda s: None)
    return postos


def test_pdf_do_grupo_entra_na_aba_comprovantes_e_o_resultado_volta(monkeypatch):
    """18/12/2026: o que vem pelo grupo aparece na aba Comprovantes (gestão e histórico)."""
    itens = [{"pagina": 2, "situacao": "NAO_LOCALIZADO", "rotulo": "Não achei a SP", "valor": "R$ 50,00",
              "motivo_explicado": "nenhuma SP com este valor"},
             {"pagina": 1, "situacao": "BAIXADO", "rotulo": "Baixado", "sp_id": "1234", "valor": "R$ 10,00"}]
    postos = _fila_falsa(monkeypatch, [("ESPERANDO", [], ""), ("RODANDO", [], ""), ("PRONTO", itens, "")])
    cx, anotado = _ConexaoDoGrupo(), []
    rota = {**ROTA_BAIXA, "grupo_nome": "Comprovantes BWS"}
    carteiro.processar(cx, rota, _msg(tipo="documento", mime="application/pdf", nome_arquivo="pix.pdf",
                                      remetente_nome="Ana"), lambda c, r: anotado.append(r))
    [(conteudo, nome, quem)] = postos
    assert conteudo == b"%PDF" and nome == "pix.pdf" and quem == "WhatsApp · Comprovantes BWS · Ana"
    assert "envio nº 77" in cx.respostas[0][0] and "aba Comprovantes" in cx.respostas[0][0]
    final = cx.respostas[1][0]
    assert "✅ pág. 1 · Baixado · SP 1234" in final and "⚠️ pág. 2 · Não achei a SP" in final
    assert "nenhuma SP com este valor" in final
    assert anotado[0] == "baixa nº 77: na fila" and anotado[1].startswith("baixa nº 77: pronto")


def test_grupo_da_baixa_ignora_texto_e_recusa_foto(monkeypatch):
    monkeypatch.setattr(carteiro, "_por_na_fila", lambda *a: pytest.fail("não podia entrar na fila"))
    cx = _ConexaoDoGrupo()
    carteiro.processar(cx, ROTA_BAIXA, _msg(texto="ok"), lambda c, r: None)
    assert cx.respostas == []                                            # texto: silêncio
    carteiro.processar(cx, ROTA_BAIXA, _msg(tipo="imagem", mime="image/jpeg"), lambda c, r: None)
    assert "PDF do banco" in cx.respostas[0][0]


def test_envio_que_parou_avisa_e_aponta_a_aba(monkeypatch):
    _fila_falsa(monkeypatch, [("FALHOU", [{"pagina": 1, "situacao": "ERRO", "rotulo": "Deu erro"}],
                               "o Google limitou as leituras")])
    cx = _ConexaoDoGrupo()
    carteiro.processar(cx, ROTA_BAIXA, _msg(tipo="documento", mime="application/pdf"), lambda c, r: None)
    assert cx.respostas[-1][0].startswith("❌ O envio nº 77 parou: o Google limitou")
    assert "processar de novo" in cx.respostas[-1][0]


def test_envio_que_demora_nao_prende_a_linha_para_sempre(monkeypatch):
    _fila_falsa(monkeypatch, [("ESPERANDO", [], "")] * 1000)
    cx = _ConexaoDoGrupo()
    carteiro.processar(cx, ROTA_BAIXA, _msg(tipo="documento", mime="application/pdf"), lambda c, r: None)
    assert cx.respostas[-1][0].startswith("⏳ O envio nº 77 ainda está na fila")


def test_pdf_recusado_pela_aba_avisa_no_grupo(monkeypatch):
    def recusa(*a):
        raise ValueError("pix.pdf: não consegui ler este PDF")
    monkeypatch.setattr(carteiro, "_por_na_fila", recusa)
    cx, anotado = _ConexaoDoGrupo(), []
    carteiro.processar(cx, ROTA_BAIXA, _msg(tipo="documento", mime="application/pdf"), lambda c, r: anotado.append(r))
    assert cx.respostas[-1][0].startswith("❌") and "falhou" in anotado[0]


def test_testar_o_destino_baixa_nao_da_baixa():
    msgs, resumo = carteiro.testar(ROTA_BAIXA, post=lambda *a, **k: pytest.fail("não chama a internet"))
    assert resumo.startswith("ok") and msgs == []
