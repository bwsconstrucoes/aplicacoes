# -*- coding: utf-8 -*-
"""
O MOTOR da ponte: uma conexão com o WhatsApp por número.

Quem fala o protocolo do WhatsApp é a biblioteca `neonize` (um invólucro em
Python do `whatsmeow`, o mesmo motor que muitos serviços do tipo Z-API usam por
baixo). Ela é importada SÓ aqui, e só quando uma conexão nasce: sem ela
instalada, o resto do sistema sobe igual e a tela diz o que faltou.

O que este arquivo faz:
  * mantém UMA conexão por número, numa thread própria, religando sozinho se
    cair (com espera crescente, para não martelar o WhatsApp);
  * guarda o QR Code da vez, para a tela mostrar na hora do pareamento;
  * traduz o que chega (mensagem, conectou, saiu, bloqueio) para o formato do
    armazém, e avisa o `Ouvinte` — quem grava é o gerente;
  * manda texto, imagem, documento, áudio e vídeo.

As funções de tradução (`conversa_de`, `jid_do_destino`, `traduzir_mensagem`)
não dependem da biblioteca e são testadas sem ela.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import re
import threading
import time
from collections import deque
from typing import Any, Callable, Optional, Protocol

logger = logging.getLogger("mensageria.ponte.motor")

SCHEMA_SESSOES = "ponte_sessoes"
# Espera entre religadas quando a conexão cai por erro (segundos): 30 s, 1 min,
# 2 min, 5 min… e fica em 5 min. O whatsmeow já religa sozinho as quedas
# comuns de rede; isto aqui é para quando a própria conexão estoura.
ESPERAS = (30, 60, 120, 300)


class Ouvinte(Protocol):
    def situacao(self, numero_id: int, situacao: str, detalhe: str = "", *,
                 telefone: str | None = None, nome: str | None = None,
                 sessao_jid: str | None = None) -> None: ...

    def mensagem(self, numero_id: int, msg: dict) -> None: ...


# ---------------------------------------------------------------------------
# Tradução (sem biblioteca)
# ---------------------------------------------------------------------------
def _txt(v: Any) -> str:
    return str(v or "").strip()


def jid_em_texto(jid: Any) -> str:
    """JID do WhatsApp como texto: "5585999990000:12@s.whatsapp.net"."""
    if jid is None:
        return ""
    user, server = _txt(getattr(jid, "User", "")), _txt(getattr(jid, "Server", ""))
    if not user:
        return ""
    device = int(getattr(jid, "Device", 0) or 0)
    return f"{user}{f':{device}' if device else ''}@{server or 's.whatsapp.net'}"


def conversa_de(jid: Any) -> str:
    """A conversa no formato que o resto do sistema já usa (o do Z-API):
    telefone só com algarismos, ou "<id>-group" para grupo. Endereço que não é
    telefone (o "@lid" que o WhatsApp usa para esconder número em grupo grande)
    fica como veio, para não virar um telefone falso."""
    user, server = _txt(getattr(jid, "User", "")), _txt(getattr(jid, "Server", ""))
    if not user:
        return ""
    if server == "g.us":
        return f"{user}-group"
    if server in ("", "s.whatsapp.net", "c.us"):
        return re.sub(r"\D", "", user)
    return f"{user}@{server}"


def jid_do_destino(destino: str) -> tuple[str, str]:
    """O destino como o Z-API recebe ("5585999990000", "120363…-group",
    "…@g.us") → (usuário, servidor) do JID."""
    d = _txt(destino)
    if not d:
        raise ValueError("destino vazio")
    if "@" in d:
        user, server = d.split("@", 1)
        return user, server
    if d.endswith("-group"):
        return d[: -len("-group")], "g.us"
    if re.fullmatch(r"\d{10,15}-\d{6,12}", d):          # grupo no formato antigo
        return d, "g.us"
    digitos = re.sub(r"\D", "", d)
    if not 10 <= len(digitos) <= 15:
        raise ValueError(f"destino inválido: {d[:40]}")
    return digitos, "s.whatsapp.net"


def variantes_do_telefone(digitos: str) -> list[str]:
    """As grafias em que um celular brasileiro pode estar no WhatsApp.

    Linha antiga costuma estar registrada SEM o nono dígito (55 85 8842-9542),
    mesmo que a pessoa disque com ele (55 85 98842-9542). O Z-API resolve isso
    sozinho; aqui perguntamos ao WhatsApp pelas duas grafias de uma vez."""
    v = [digitos]
    if digitos.startswith("55"):
        if len(digitos) == 13 and digitos[4] == "9":        # com o nono dígito
            v.append(digitos[:4] + digitos[5:])
        elif len(digitos) == 12 and digitos[4] in "6789":   # celular sem o nono
            v.append(digitos[:4] + "9" + digitos[4:])
    return v


def escolher_registrado(respostas: Any) -> Any:
    """Da resposta do "está no WhatsApp?", o JID da primeira grafia que está."""
    for r in respostas or []:
        if getattr(r, "IsIn", False) and getattr(getattr(r, "JID", None), "User", ""):
            return r.JID
    return None


def _momento(ts: Any) -> dt.datetime:
    try:
        n = float(ts or 0)
    except (TypeError, ValueError):
        n = 0
    if n <= 0:
        return dt.datetime.now(dt.timezone.utc)
    if n > 1e12:                                          # veio em milissegundos
        n /= 1000
    return dt.datetime.fromtimestamp(n, dt.timezone.utc)


def _tem(obj: Any, campo: str) -> bool:
    """`HasField` do protobuf, tolerante a objetos de teste."""
    try:
        return obj.HasField(campo)
    except (AttributeError, ValueError):
        return getattr(obj, campo, None) is not None


def _conteudo(msg: Any) -> tuple[str, str, str]:
    """(tipo, texto, nome_arquivo) de uma mensagem do WhatsApp."""
    if msg is None:
        return "outro", "", ""
    # Mensagens embrulhadas (temporárias, de visualização única, documento com legenda)
    for embrulho in ("ephemeralMessage", "viewOnceMessage", "viewOnceMessageV2", "documentWithCaptionMessage"):
        if _tem(msg, embrulho):
            return _conteudo(getattr(getattr(msg, embrulho), "message", None))
    if _txt(getattr(msg, "conversation", "")):
        return "texto", _txt(msg.conversation), ""
    if _tem(msg, "extendedTextMessage"):
        return "texto", _txt(msg.extendedTextMessage.text), ""
    if _tem(msg, "imageMessage"):
        return "imagem", _txt(msg.imageMessage.caption), ""
    if _tem(msg, "documentMessage"):
        d = msg.documentMessage
        return "documento", _txt(getattr(d, "caption", "")), _txt(getattr(d, "fileName", ""))
    if _tem(msg, "audioMessage"):
        return "audio", "", ""
    if _tem(msg, "videoMessage"):
        return "video", _txt(msg.videoMessage.caption), ""
    if _tem(msg, "stickerMessage"):
        return "figurinha", "", ""
    return "outro", "", ""


def _mime(msg: Any) -> str:
    """O tipo do arquivo (application/pdf, image/jpeg…) de imagem ou documento."""
    if msg is None:
        return ""
    for embrulho in ("ephemeralMessage", "viewOnceMessage", "viewOnceMessageV2", "documentWithCaptionMessage"):
        if _tem(msg, embrulho):
            return _mime(getattr(getattr(msg, embrulho), "message", None))
    for campo in ("imageMessage", "documentMessage"):
        if _tem(msg, campo):
            return _txt(getattr(getattr(msg, campo), "mimetype", "")).split(";")[0].strip().lower()
    return ""


def traduzir_mensagem(ev: Any) -> Optional[dict]:
    """O evento de mensagem da biblioteca → dicionário do armazém. Devolve None
    para o que não é conversa (recibos, sincronização interna, reações)."""
    info = getattr(ev, "Info", None)
    fonte = getattr(info, "MessageSource", None)
    if info is None or fonte is None:
        return None
    tipo, texto, arquivo = _conteudo(getattr(ev, "Message", None))
    if tipo == "outro" and not texto:
        return None
    chat = getattr(fonte, "Chat", None)
    remetente = getattr(fonte, "Sender", None)
    # Em grupo, o WhatsApp pode mandar o remetente como "@lid" (sem telefone) e o
    # telefone de verdade no "SenderAlt". Preferimos o telefone quando ele vem.
    alt = getattr(fonte, "SenderAlt", None)
    if _txt(getattr(remetente, "Server", "")) == "lid" and _txt(getattr(alt, "User", "")):
        remetente = alt
    return {
        "mensagem_id": _txt(getattr(info, "ID", "")),
        "conversa": conversa_de(chat),
        "eh_grupo": bool(getattr(fonte, "IsGroup", False)),
        "remetente": conversa_de(remetente),
        "remetente_nome": _txt(getattr(info, "Pushname", "")),
        "de_mim": bool(getattr(fonte, "IsFromMe", False)),
        "tipo": tipo,
        "texto": texto,
        "nome_arquivo": arquivo,
        "mime": _mime(getattr(ev, "Message", None)),
        "momento": _momento(getattr(info, "Timestamp", 0)),
    }


def url_das_sessoes() -> str:
    """O endereço do banco para a biblioteca guardar as sessões: o mesmo Postgres
    do ERP, mas no schema `ponte_sessoes` (migração 147), separado do resto."""
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError("DATABASE_URL não definida: a ponte precisa do banco para guardar as sessões")
    url = re.sub(r"^postgres(ql)?(\+\w+)?://", "postgres://", url)
    # ⚠️ NADA DE `pool_max_conns` AQUI (defeito de 13/12/2026, primeira subida no
    # Render): o motor fala com o Postgres pelo driver `lib/pq`, que manda todo
    # parâmetro desconhecido do endereço ao banco como configuração — e o
    # Postgres recusou ("unrecognized configuration parameter pool_max_conns").
    # O `search_path` passa porque É uma configuração do Postgres.
    return f"{url}{'&' if '?' in url else '?'}search_path={SCHEMA_SESSOES}"


# ---------------------------------------------------------------------------
# A conexão
# ---------------------------------------------------------------------------
def biblioteca_disponivel() -> tuple[bool, str]:
    """A biblioteca do WhatsApp carrega neste servidor? (ela precisa da
    `libmagic` do sistema; se faltar, a resposta diz)."""
    try:
        import neonize.client  # noqa: F401
        return True, ""
    except Exception as e:  # noqa: BLE001
        return False, f"{type(e).__name__}: {str(e)[:200]}"


def _fabrica_neonize(nome_banco: str, uuid: str, sessao_jid: str):
    """Cria o cliente da biblioteca. Separado para os testes trocarem por um dublê."""
    from neonize.client import NewClient

    logging.getLogger("whatsmeow").setLevel(logging.WARNING)
    logging.getLogger("neonize").setLevel(logging.WARNING)
    jid = jid_da_sessao(sessao_jid)
    return NewClient(nome_banco, jid=jid, uuid=uuid, new_device=jid is None)


def jid_da_sessao(sessao_jid: str):
    """O aparelho já pareado ("5585…:12@s.whatsapp.net") como a biblioteca
    quer. TODOS os campos obrigatórios vão preenchidos: em 16/12/2026 faltou o
    `RawAgent`, e o número não religava depois da publicação ("Message
    neonize.JID is missing required fields: RawAgent") — só no SEGUNDO
    arranque, porque o primeiro é pareamento novo e não monta este JID."""
    from neonize.proto.Neonize_pb2 import JID

    if not sessao_jid or "@" not in sessao_jid:
        return None
    usuario, servidor = sessao_jid.split("@", 1)
    user, _, device = usuario.partition(":")
    return JID(User=user, Device=int(device or 0), Server=servidor, Integrator=0, IsEmpty=False, RawAgent=0)


class Conexao:
    """Um número conectado. `iniciar()` sobe a thread; `parar()` derruba."""

    def __init__(self, numero: dict, ouvinte: Ouvinte, *,
                 fabrica: Callable[..., Any] | None = None, nome_banco: str | None = None):
        self.numero_id = int(numero["id"])
        self.instancia = str(numero["instancia"])
        self.sessao_jid = str(numero.get("sessao_jid") or "")
        self.ouvinte = ouvinte
        self._fabrica = fabrica or _fabrica_neonize
        self._nome_banco = nome_banco
        self.cliente: Any = None
        self.qr: str = ""
        self.qr_em: float = 0.0
        self.conectado = False
        self._registrados: dict[str, Any] = {}   # telefone discado → JID no WhatsApp
        # As últimas mensagens que a PRÓPRIA ponte mandou. Num grupo com
        # carteiro, a resposta do Apps Script sai pelo mesmo número de quem
        # manda os comprovantes; sem isto, a resposta voltaria ao carteiro e
        # viraria conversa infinita.
        self._enviadas: deque[str] = deque(maxlen=500)
        self._parando = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # -- ciclo de vida ------------------------------------------------------
    def iniciar(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._parando.clear()
        self._thread = threading.Thread(target=self._rodar, name=f"ponte-{self.instancia}", daemon=True)
        self._thread.start()

    def viva(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def parar(self, esperar: float = 5.0) -> None:
        self._parando.set()
        cli = self.cliente
        if cli is not None:
            try:
                cli.stop()
            except Exception:  # noqa: BLE001
                logger.warning("Ponte %s: erro ao parar", self.instancia, exc_info=True)
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=esperar)

    def sair(self) -> None:
        """Desconecta o aparelho do WhatsApp (some de "Aparelhos conectados" no
        celular). Para voltar, só lendo o QR Code de novo."""
        cli = self.cliente
        if cli is not None:
            try:
                cli.logout()
            except Exception:  # noqa: BLE001
                logger.warning("Ponte %s: erro ao sair", self.instancia, exc_info=True)
        self.sessao_jid = ""
        self.ouvinte.situacao(self.numero_id, "SAIU", "desconectado pela tela", sessao_jid="")
        self.parar()

    def _rodar(self) -> None:
        tentativa = 0
        while not self._parando.is_set():
            inicio = time.time()
            try:
                self.cliente = self._fabrica(self._nome_banco or url_das_sessoes(),
                                             f"ponte-{self.instancia}", self.sessao_jid)
                self._ligar_eventos(self.cliente)
                self.ouvinte.situacao(self.numero_id,
                                      "DESCONECTADO" if self.sessao_jid else "AGUARDANDO_QR",
                                      "conectando…" if self.sessao_jid else "leia o QR Code no celular")
                self.cliente.connect()            # bloqueia enquanto a conexão vive
            except Exception as e:  # noqa: BLE001
                logger.exception("Ponte %s: a conexão estourou", self.instancia)
                self.ouvinte.situacao(self.numero_id, "ERRO", f"{type(e).__name__}: {str(e)[:200]}")
            finally:
                self.conectado = False
            if self._parando.is_set():
                break
            # Durou bastante? Foi queda, não defeito: recomeça a contagem de espera.
            tentativa = 0 if time.time() - inicio > 600 else tentativa + 1
            espera = ESPERAS[min(tentativa, len(ESPERAS) - 1)]
            logger.warning("Ponte %s: conexão encerrou; nova tentativa em %s s", self.instancia, espera)
            self._parando.wait(espera)

    # -- eventos ------------------------------------------------------------
    def _ligar_eventos(self, cli: Any) -> None:
        from neonize.events import (ConnectedEv, ConnectFailureEv, LoggedOutEv, MessageEv,
                                    PairStatusEv, StreamReplacedEv, TemporaryBanEv)

        cli.qr(lambda _c, dados: self.ao_qr(dados))
        cli.event(ConnectedEv)(lambda c, _ev: self.ao_conectar(c))
        cli.event(PairStatusEv)(lambda _c, ev: self.ao_parear(ev))
        cli.event(MessageEv)(lambda _c, ev: self.ao_mensagem(ev))
        cli.event(LoggedOutEv)(lambda _c, ev: self.ao_sair(f"o WhatsApp encerrou a sessão (motivo {getattr(ev, 'Reason', '?')})"))
        cli.event(TemporaryBanEv)(lambda _c, ev: self.ao_banir(ev))
        cli.event(StreamReplacedEv)(lambda _c, _ev: self.ao_substituir())
        cli.event(ConnectFailureEv)(lambda _c, ev: self.ouvinte.situacao(
            self.numero_id, "ERRO", f"falha ao conectar: {_txt(getattr(ev, 'Message', ''))[:200]}"))

    def ao_qr(self, dados: bytes | str) -> None:
        self.qr = dados.decode("utf-8", "replace") if isinstance(dados, bytes) else str(dados)
        self.qr_em = time.time()
        self.ouvinte.situacao(self.numero_id, "AGUARDANDO_QR", "leia o QR Code no celular")

    def ao_parear(self, ev: Any) -> None:
        jid = jid_em_texto(getattr(ev, "ID", None))
        if jid:
            self.sessao_jid = jid
        self.qr = ""
        self.ouvinte.situacao(self.numero_id, "CONECTADO", "pareado agora", sessao_jid=jid or None,
                              telefone=conversa_de(getattr(ev, "ID", None)) or None)

    def ao_conectar(self, cli: Any) -> None:
        self.conectado = True
        self.qr = ""
        telefone = nome = jid = None
        try:
            eu = cli.get_me()
            jid = jid_em_texto(eu.JID) or None
            telefone = conversa_de(eu.JID) or None
            nome = _txt(getattr(eu, "PushName", "")) or None
        except Exception:  # noqa: BLE001
            logger.warning("Ponte %s: não consegui ler quem sou eu", self.instancia, exc_info=True)
        if jid:
            self.sessao_jid = jid
        self.ouvinte.situacao(self.numero_id, "CONECTADO", "", telefone=telefone, nome=nome, sessao_jid=jid)

    def ao_mensagem(self, ev: Any) -> None:
        try:
            m = traduzir_mensagem(ev)
            if m and m["mensagem_id"]:
                m["pela_ponte"] = m["mensagem_id"] in self._enviadas
                m["_evento"] = ev                      # para o carteiro baixar o arquivo e citar
                self.ouvinte.mensagem(self.numero_id, m)
        except Exception:  # noqa: BLE001 — uma mensagem estranha não derruba a conexão
            logger.exception("Ponte %s: erro ao tratar mensagem", self.instancia)

    def ao_sair(self, detalhe: str) -> None:
        self.sessao_jid = ""
        self.conectado = False
        self.ouvinte.situacao(self.numero_id, "SAIU", detalhe, sessao_jid="")
        threading.Thread(target=self.parar, daemon=True).start()

    def ao_banir(self, ev: Any) -> None:
        self.ouvinte.situacao(self.numero_id, "BANIDO",
                              f"o WhatsApp suspendeu o número (código {getattr(ev, 'Code', '?')}, "
                              f"por {getattr(ev, 'Expire', '?')} s)")
        threading.Thread(target=self.parar, daemon=True).start()

    def ao_substituir(self) -> None:
        """Outro lugar abriu a MESMA sessão (dois processos com o mesmo número).
        Brigar pela conexão faz o WhatsApp desconfiar; este lado desiste."""
        self.ouvinte.situacao(self.numero_id, "DESCONECTADO",
                              "a sessão foi aberta em outro lugar; esta conexão parou")
        threading.Thread(target=self.parar, daemon=True).start()

    # -- envio --------------------------------------------------------------
    def _jid(self, destino: str):
        """Grupo vai direto. Telefone passa ANTES por "está no WhatsApp?",
        que devolve a grafia registrada (com ou sem o nono dígito) — sem isso
        o envio para linha antiga falha com "no LID found". A resposta fica
        guardada: é UMA ida ao WhatsApp por destino novo, não por mensagem."""
        from neonize.utils.jid import build_jid
        user, server = jid_do_destino(destino)
        if server != "s.whatsapp.net":
            return build_jid(user, server)
        if user not in self._registrados:
            respostas = self._pronto().is_on_whatsapp(
                *[f"+{v}" for v in variantes_do_telefone(user)])
            jid = escolher_registrado(respostas)
            if jid is None:
                raise ValueError(f"o número {user} não tem WhatsApp")
            self._registrados[user] = jid
        return self._registrados[user]

    def _pronto(self) -> Any:
        if self.cliente is None or not self.conectado:
            raise RuntimeError("o número não está conectado")
        return self.cliente

    def _registrar_saida(self, resposta: Any, destino: str, tipo: str, texto: str = "",
                         arquivo: str = "") -> str:
        mid = _txt(getattr(resposta, "ID", ""))
        if mid:
            self._enviadas.append(mid)
        try:
            user, server = jid_do_destino(destino)
            if user in self._registrados:
                user = _txt(getattr(self._registrados[user], "User", "")) or user
            self.ouvinte.mensagem(self.numero_id, {
                "mensagem_id": mid or f"saida-{time.time_ns()}", "conversa": conversa_de(
                    type("J", (), {"User": user, "Server": server})()),
                "eh_grupo": server == "g.us", "de_mim": True, "pela_ponte": True, "tipo": tipo, "texto": texto,
                "nome_arquivo": arquivo, "momento": _momento(getattr(resposta, "Timestamp", 0))})
        except Exception:  # noqa: BLE001 — guardar é bom; não guardar não desfaz o envio
            logger.warning("Ponte %s: enviada, mas não guardada", self.instancia, exc_info=True)
        return mid

    def enviar_texto(self, destino: str, texto: str) -> str:
        r = self._pronto().send_message(self._jid(destino), texto)
        return self._registrar_saida(r, destino, "texto", texto)

    def enviar_imagem(self, destino: str, dados: bytes, legenda: str = "") -> str:
        r = self._pronto().send_image(self._jid(destino), dados, caption=legenda or None)
        return self._registrar_saida(r, destino, "imagem", legenda)

    def enviar_documento(self, destino: str, dados: bytes, nome_arquivo: str, legenda: str = "",
                         mimetype: str | None = None) -> str:
        r = self._pronto().send_document(self._jid(destino), dados, caption=legenda or None,
                                         filename=nome_arquivo, title=nome_arquivo, mimetype=mimetype)
        return self._registrar_saida(r, destino, "documento", legenda, nome_arquivo)

    def enviar_audio(self, destino: str, dados: bytes, gravado: bool = False) -> str:
        r = self._pronto().send_audio(self._jid(destino), dados, ptt=gravado)
        return self._registrar_saida(r, destino, "audio")

    def enviar_video(self, destino: str, dados: bytes, legenda: str = "") -> str:
        r = self._pronto().send_video(self._jid(destino), dados, caption=legenda or None)
        return self._registrar_saida(r, destino, "video", legenda)

    def baixar(self, ev: Any) -> bytes:
        """O arquivo de uma mensagem recebida (uma ida ao servidor de arquivos do WhatsApp)."""
        dados = self._pronto().download_any(ev.Message)
        if not dados:
            raise RuntimeError("o WhatsApp não entregou o arquivo")
        return bytes(dados)

    def responder(self, ev: Any, texto: str, citar: bool = False) -> str:
        """Responde na conversa de onde a mensagem veio; com `citar`, como
        resposta àquela mensagem (o balão com a original em cima)."""
        cli = self._pronto()
        conversa = conversa_de(ev.Info.MessageSource.Chat)
        if citar:
            r = cli.reply_message(texto, quoted=ev)
        else:
            r = cli.send_message(self._jid(conversa), texto)
        return self._registrar_saida(r, conversa, "texto", texto)

    def esquecer_grupos(self) -> None:
        """O botão "atualizar grupos": a próxima consulta vai ao WhatsApp."""
        self._grupos_em = 0

    def nomes_dos_grupos(self, validade_s: float = 600) -> dict[str, str]:
        """{"120363…-group": "Obra X"}, guardado por 10 minutos. Cada pedido de
        lista de grupos é uma ida ao WhatsApp; a tela pede a cada abertura, e
        não faz sentido ir lá toda vez para nomes que quase nunca mudam."""
        agora = time.time()
        if agora - getattr(self, "_grupos_em", 0) > validade_s or not hasattr(self, "_grupos_nomes"):
            self._grupos_nomes = {g["id"]: g["nome"] for g in self.grupos()}
            self._grupos_em = agora
        return self._grupos_nomes

    def grupos_guardados(self) -> list[dict]:
        """Os grupos, pela mesma lista de 10 minutos dos nomes (uma ida ao
        WhatsApp a cada 10 minutos, não uma por busca)."""
        return [{"id": k, "nome": v} for k, v in self.nomes_dos_grupos().items()]

    def contatos(self) -> list[dict]:
        """A agenda que o celular passou ao parear, lida do banco da sessão
        (sem ida ao WhatsApp). Nome da agenda; se não houver, o nome curto."""
        saida = []
        for k in self._pronto().contact.get_all_contacts():
            nome = _txt(getattr(k, "FullName", "")) or _txt(getattr(k, "FirstName", ""))
            jid = getattr(k, "JID", None)
            if nome and jid is not None and _txt(getattr(jid, "Server", "")) in ("s.whatsapp.net", "lid"):
                saida.append({"destino": conversa_de(jid), "nome": nome})
        return saida

    def grupos(self) -> list[dict]:
        saida = []
        for g in self._pronto().get_joined_groups():
            nome = _txt(getattr(getattr(g, "GroupName", None), "Name", ""))
            saida.append({"id": conversa_de(getattr(g, "JID", None)), "nome": nome or "(grupo sem nome)"})
        return saida
