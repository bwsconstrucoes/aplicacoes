# -*- coding: utf-8 -*-
"""
O GERENTE da ponte: liga e desliga as conexões dentro do serviço.

Duas regras moldam este arquivo:

1. **Só UM processo conecta os números.** Na publicação, o Render sobe o
   serviço novo ANTES de derrubar o antigo; por alguns segundos há dois. Se os
   dois conectassem o mesmo número, o WhatsApp derrubaria um e outro sem parar
   (e desconfiaria). Quem conecta é quem segura a TRAVA no Postgres
   (`pg_try_advisory_lock`), numa conexão própria, fora do pool do ERP. O
   processo novo fica tentando a cada 10 s; quando o antigo morre, a conexão
   dele cai, a trava se solta e o novo assume. Processos que não são o
   serviço web (os lotes do Análise de SPs, por exemplo) nunca chamam
   `iniciar()`.

2. **A ponte nasce desligada.** Sem `PONTE_WHATSAPP=1` no Render, `iniciar()`
   não faz nada. Quem liga é o gancho `post_worker_init` do `gunicorn.conf.py`,
   e quem desliga na saída é o `worker_exit` do mesmo arquivo.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from typing import Callable, Optional

import requests

from .. import db
from . import armazem, carteiro
from .motor import Conexao

logger = logging.getLogger("mensageria.ponte.gerente")

CHAVE_DA_TRAVA = 7_504_726_854  # número qualquer, fixo: "a ponte do WhatsApp"
ESPERA_TRAVA_S = 10
CONFERE_TRAVA_S = 60
CARTEIROS_VALIDADE_S = 60        # a lista de carteiros é relida do banco no máximo uma vez por minuto


def ligada_no_ambiente() -> bool:
    return os.environ.get("PONTE_WHATSAPP", "").strip() in ("1", "sim", "true", "on")


def _abrir_trava():
    """Conexão própria (fora do pool) que tenta pegar a trava. Devolve a conexão
    se pegou, None se outro processo está com ela."""
    import psycopg2
    url = os.environ.get("DATABASE_URL", "").strip()
    url = url.replace("postgresql+psycopg2://", "postgresql://", 1)
    conn = psycopg2.connect(url, connect_timeout=10, application_name="ponte-whatsapp")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (CHAVE_DA_TRAVA,))
        pegou = bool(cur.fetchone()[0])
    if not pegou:
        conn.close()
        return None
    return conn


def _trava_viva(conn) -> bool:
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        return True
    except Exception:  # noqa: BLE001
        return False


class Gerente:
    def __init__(self, *, fabrica: Callable | None = None, abrir_trava: Callable = _abrir_trava,
                 trava_viva: Callable = _trava_viva, nome_banco: str | None = None):
        self.conexoes: dict[int, Conexao] = {}
        self.config: dict[int, dict] = {}
        self.ativo = False                       # este processo segura a trava
        self.iniciado_em: float = 0.0
        self.motivo_inativo = "a ponte não foi ligada neste servidor (PONTE_WHATSAPP)"
        self._fabrica = fabrica
        self._abrir_trava = abrir_trava
        self._trava_viva = trava_viva
        self._nome_banco = nome_banco
        self._trava = None
        self._parar = threading.Event()
        self._lock = threading.RLock()
        self._thread: Optional[threading.Thread] = None
        self._carteiros: dict[tuple[int, str], dict] = {}
        self._carteiros_em = 0.0

    # -- vida do gerente ----------------------------------------------------
    def iniciar(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._parar.clear()
        self.motivo_inativo = "aguardando a vez de conectar (outro processo pode estar com os números)"
        self._thread = threading.Thread(target=self._vigiar, name="ponte-gerente", daemon=True)
        self._thread.start()

    def _vigiar(self) -> None:
        while not self._parar.is_set():
            if self._trava is None:
                try:
                    self._trava = self._abrir_trava()
                except Exception as e:  # noqa: BLE001
                    self.motivo_inativo = f"sem banco para a trava: {str(e)[:120]}"
                    logger.warning("Ponte: não consegui pedir a trava (%s)", str(e)[:200])
                if self._trava is not None:
                    self.ativo = True
                    self.iniciado_em = time.time()
                    self.motivo_inativo = ""
                    logger.info("Ponte: este processo assumiu os números do WhatsApp")
                    self._abrir_ligados()
                self._parar.wait(ESPERA_TRAVA_S if self._trava is None else CONFERE_TRAVA_S)
                continue
            if not self._trava_viva(self._trava):
                # Perdemos o banco da trava: outro processo pode assumir. Paramos
                # tudo antes, para nunca haver dois conectando o mesmo número.
                logger.warning("Ponte: a trava caiu; desligando as conexões deste processo")
                self._soltar()
                continue
            self._reabrir_mortas()
            self._parar.wait(CONFERE_TRAVA_S)

    def _abrir_ligados(self) -> None:
        try:
            with db.conexao() as conn:
                numeros = armazem.numeros_ligados(conn)
        except Exception:  # noqa: BLE001
            logger.exception("Ponte: não consegui ler os números (a migração 147 foi aplicada?)")
            return
        for n in numeros:
            self._abrir(n)

    def _reabrir_mortas(self) -> None:
        with self._lock:
            mortas = [c for c in self.conexoes.values() if not c.viva()]
        for c in mortas:
            with self._lock:
                self.conexoes.pop(c.numero_id, None)

    def _abrir(self, numero: dict) -> Conexao:
        with self._lock:
            atual = self.conexoes.get(numero["id"])
            if atual and atual.viva():
                return atual
            self.config[numero["id"]] = {k: numero.get(k) for k in
                                         ("instancia", "guardar_mensagens", "webhook_recebidas", "apelido")}
            c = Conexao(numero, self, fabrica=self._fabrica, nome_banco=self._nome_banco)
            self.conexoes[numero["id"]] = c
        c.iniciar()
        return c

    def _soltar(self) -> None:
        with self._lock:
            conexoes = list(self.conexoes.values())
            self.conexoes.clear()
            self.ativo = False
        for c in conexoes:
            c.parar(esperar=3)
        if self._trava is not None:
            try:
                self._trava.close()
            except Exception:  # noqa: BLE001
                pass
        self._trava = None

    def parar_tudo(self) -> None:
        """Saída do serviço: derruba as conexões (sem sair do WhatsApp) e solta a trava."""
        self._parar.set()
        self._soltar()
        self.motivo_inativo = "o serviço está encerrando"

    # -- comandos da tela ---------------------------------------------------
    def _exigir_ativo(self) -> None:
        if not self.ativo:
            raise ValueError(f"a ponte não está ativa neste servidor: {self.motivo_inativo}")

    def ligar(self, numero: dict) -> Conexao:
        self._exigir_ativo()
        return self._abrir(numero)

    def desligar(self, numero_id: int) -> None:
        with self._lock:
            c = self.conexoes.pop(numero_id, None)
        if c:
            c.parar()

    def sair(self, numero_id: int) -> None:
        with self._lock:
            c = self.conexoes.pop(numero_id, None)
        if c:
            c.sair()

    def conexao(self, numero_id: int) -> Optional[Conexao]:
        with self._lock:
            return self.conexoes.get(numero_id)

    def atualizar_config(self, numero: dict) -> None:
        with self._lock:
            if numero["id"] in self.config:
                self.config[numero["id"]].update({k: numero.get(k) for k in
                                                  ("guardar_mensagens", "webhook_recebidas", "apelido")})

    # -- Ouvinte (chamado pelas conexões) -----------------------------------
    def situacao(self, numero_id: int, situacao: str, detalhe: str = "", *, telefone: str | None = None,
                 nome: str | None = None, sessao_jid: str | None = None) -> None:
        try:
            with db.conexao() as conn:
                armazem.anotar_situacao(conn, numero_id, situacao, detalhe, telefone=telefone,
                                        nome=nome, sessao_jid=sessao_jid)
        except Exception:  # noqa: BLE001
            logger.exception("Ponte: não consegui anotar a situação do número %s", numero_id)

    def mensagem(self, numero_id: int, msg: dict) -> None:
        cfg = self.config.get(numero_id, {})
        nova = True
        if cfg.get("guardar_mensagens", True):
            try:
                with db.conexao() as conn:
                    nova = armazem.guardar_mensagem(conn, numero_id, msg)
            except Exception:  # noqa: BLE001
                logger.exception("Ponte: não consegui guardar a mensagem do número %s", numero_id)
        destino = (cfg.get("webhook_recebidas") or "").strip()
        if destino and nova and not msg.get("de_mim"):
            threading.Thread(target=repassar, args=(destino, cfg.get("instancia", ""), msg),
                             name="ponte-repasse", daemon=True).start()
        # O carteiro (16/12/2026): grupo com Apps Script. Vale também para o que
        # o PRÓPRIO dono manda do celular no grupo — o número da ponte é o dele —,
        # mas nunca para o que a ponte mandou (a resposta do Apps Script).
        if nova and msg.get("eh_grupo") and not msg.get("pela_ponte"):
            rota = self.carteiro_do_grupo(numero_id, msg.get("conversa", ""))
            c = self.conexoes.get(numero_id)
            if rota and c is not None and carteiro.o_que_levar(msg):
                threading.Thread(target=carteiro.processar, args=(c, rota, msg, self._anotar_carteiro),
                                 name="ponte-carteiro", daemon=True).start()

    def carteiro_do_grupo(self, numero_id: int, grupo: str) -> Optional[dict]:
        if time.time() - self._carteiros_em > CARTEIROS_VALIDADE_S:
            try:
                with db.conexao() as conn:
                    self._carteiros = {(r["numero_id"], r["grupo"]): r
                                       for r in armazem.carteiros(conn) if r["ativo"]}
                self._carteiros_em = time.time()
            except Exception:  # noqa: BLE001 — sem a tabela (migração 152 pendente), sem carteiro
                logger.warning("Ponte: não consegui ler os carteiros", exc_info=True)
                self._carteiros_em = time.time()
        return self._carteiros.get((numero_id, grupo))

    def esquecer_carteiros(self) -> None:
        """A tela mudou um carteiro: a próxima mensagem relê a lista."""
        self._carteiros_em = 0.0

    @staticmethod
    def _anotar_carteiro(carteiro_id: int, resultado: str) -> None:
        try:
            with db.conexao() as conn:
                armazem.anotar_carteiro(conn, carteiro_id, resultado)
        except Exception:  # noqa: BLE001
            logger.warning("Ponte: não consegui anotar o carteiro %s", carteiro_id, exc_info=True)


def no_formato_zapi(instancia: str, msg: dict) -> dict:
    """A mensagem recebida no formato do aviso do Z-API ("ReceivedCallback"),
    para quem hoje recebe do Z-API (o chatbot do contracheque) não perceber a
    troca."""
    momento = msg.get("momento")
    payload = {
        "type": "ReceivedCallback", "instanceId": instancia, "messageId": msg.get("mensagem_id", ""),
        "phone": msg.get("conversa", ""), "fromMe": bool(msg.get("de_mim")), "isGroup": bool(msg.get("eh_grupo")),
        "momment": int(momento.timestamp() * 1000) if momento else int(time.time() * 1000),
        "senderName": msg.get("remetente_nome", ""), "chatName": msg.get("remetente_nome", ""),
        "participantPhone": msg.get("remetente", "") if msg.get("eh_grupo") else None,
    }
    tipo, texto = msg.get("tipo"), msg.get("texto", "")
    if tipo == "texto":
        payload["text"] = {"message": texto}
    elif tipo == "imagem":
        payload["image"] = {"caption": texto}
    elif tipo == "documento":
        payload["document"] = {"caption": texto, "fileName": msg.get("nome_arquivo", "")}
    elif tipo in ("audio", "video"):
        payload[tipo] = {"caption": texto} if tipo == "video" else {}
    return payload


def repassar(url: str, instancia: str, msg: dict) -> bool:
    try:
        r = requests.post(url, json=no_formato_zapi(instancia, msg), timeout=20)
        if r.status_code >= 400:
            logger.warning("Ponte: o repasse para %s respondeu %s", url.split("?")[0], r.status_code)
        return r.status_code < 400
    except requests.RequestException as e:
        logger.warning("Ponte: repasse falhou (%s)", str(e)[:160])
        return False


# O gerente do processo. Um só por processo; quem conecta de fato é quem tem a trava.
GERENTE = Gerente()


def iniciar_se_ligada() -> None:
    """Chamado pelo gancho `post_worker_init` do gunicorn. Protegido: nada que
    aconteça aqui pode impedir o serviço de subir."""
    try:
        if not ligada_no_ambiente():
            logger.info("Ponte do WhatsApp desligada (PONTE_WHATSAPP ausente)")
            return
        GERENTE.iniciar()
    except Exception:  # noqa: BLE001
        logger.exception("Ponte do WhatsApp não iniciou; o resto do serviço segue")


def parar_se_ligada() -> None:
    try:
        if GERENTE.ativo or (GERENTE._thread and GERENTE._thread.is_alive()):
            GERENTE.parar_tudo()
    except Exception:  # noqa: BLE001
        logger.exception("Ponte do WhatsApp: erro ao encerrar")
