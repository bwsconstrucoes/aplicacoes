# -*- coding: utf-8 -*-
"""
O ENDEREÇO DA PONTE, no formato do Z-API.

Todo o sistema fala com o Z-API por cinco caminhos: `send-text`,
`send-image`, `send-document/<ext>`, `status` e `chats`. A ponte responde
nos mesmos caminhos, com os mesmos campos, debaixo de
`https://<serviço>/ponte/instances/<instancia>/token/<token>/…`.

Por isso trocar o Z-API pela ponte é trocar o endereço-base (variável
`ZAPI_BASE_URL`, lida por `app/apps/zapi_base.py`) e as credenciais
(`ZAPI_INSTANCE_ID` e `ZAPI_API_TOKEN` passam a ser os da ponte). Voltar ao
Z-API é desfazer as mesmas três variáveis.

Além dos caminhos do Z-API que o sistema já usa, a ponte aceita
`send-audio` e `send-video`, que o Z-API também tem (para o que vier).

Quem não apresenta instância + token válidos recebe 404, igual a endereço
inexistente: não se confirma que o número existe.
"""
from __future__ import annotations

import base64
import binascii
import logging
import re

import requests
from flask import Blueprint, jsonify, request

from .. import db
from . import armazem
from .gerente import GERENTE

logger = logging.getLogger("mensageria.ponte.api")

bp = Blueprint("ponte_whatsapp", __name__, url_prefix="/ponte")

LIMITE_ARQUIVO = 50 * 1024 * 1024          # 50 MB, o teto prático do WhatsApp para documento


def _nao_encontrado():
    return jsonify({"error": "not found", "message": "instância ou token inválido"}), 404


def _numero(instancia: str, token: str):
    try:
        with db.conexao() as conn:
            return armazem.numero_pela_instancia(conn, instancia, token)
    except Exception:  # noqa: BLE001 — sem banco ou sem migração, responde como inexistente
        logger.warning("Ponte: não consegui conferir a instância", exc_info=True)
        return None


def _conexao_pronta(numero: dict):
    c = GERENTE.conexao(numero["id"])
    if c is None or not c.conectado:
        return None
    return c


def _baixar(origem: str) -> bytes:
    """O arquivo como o Z-API recebe: endereço https ou "data:…;base64,…"."""
    origem = (origem or "").strip()
    if not origem:
        raise ValueError("arquivo vazio")
    if origem.startswith("data:"):
        _, _, dados = origem.partition(",")
        try:
            conteudo = base64.b64decode(dados, validate=False)
        except (binascii.Error, ValueError):
            raise ValueError("o base64 do arquivo não é válido")
    elif origem.startswith(("https://", "http://")):
        try:
            r = requests.get(origem, timeout=60, stream=True)
            r.raise_for_status()
            conteudo = b""
            for parte in r.iter_content(256 * 1024):
                conteudo += parte
                if len(conteudo) > LIMITE_ARQUIVO:
                    raise ValueError("o arquivo passa de 50 MB")
        except requests.RequestException as e:
            raise ValueError(f"não consegui baixar o arquivo: {str(e)[:120]}")
    else:
        # Base64 puro, sem o "data:" na frente
        try:
            conteudo = base64.b64decode(origem, validate=True)
        except (binascii.Error, ValueError):
            raise ValueError("o arquivo precisa vir como endereço https ou base64")
    if len(conteudo) > LIMITE_ARQUIVO:
        raise ValueError("o arquivo passa de 50 MB")
    if not conteudo:
        raise ValueError("arquivo vazio")
    return conteudo


def _resposta_envio(mid: str):
    return jsonify({"zaapId": mid, "messageId": mid, "id": mid}), 200


def _enviar(instancia: str, token: str, fazer):
    numero = _numero(instancia, token)
    if numero is None:
        return _nao_encontrado()
    c = _conexao_pronta(numero)
    if c is None:
        # 503 de propósito: quem chama (notificador, baixa) tenta de novo em
        # erro 5xx — cobre a troca de processo na publicação.
        return jsonify({"error": "disconnected",
                        "message": f"o número “{numero['apelido']}” não está conectado na ponte"}), 503
    d = request.get_json(silent=True)
    d = d if isinstance(d, dict) else {}
    try:
        destino = str(d.get("phone") or "").strip()
        if not destino:
            raise ValueError("informe o destino em “phone”")
        return _resposta_envio(fazer(c, destino, d))
    except ValueError as e:
        return jsonify({"error": "invalid", "message": str(e)}), 400
    except Exception as e:  # noqa: BLE001
        logger.exception("Ponte: envio falhou (%s)", numero["apelido"])
        return jsonify({"error": "send_failed", "message": f"{type(e).__name__}: {str(e)[:200]}"}), 502


_BASE = "/instances/<instancia>/token/<token>"


@bp.route(f"{_BASE}/send-text", methods=["POST"])
def enviar_texto(instancia, token):
    def fazer(c, destino, d):
        texto = str(d.get("message") or "")
        if not texto.strip():
            raise ValueError("mensagem vazia")
        return c.enviar_texto(destino, texto)
    return _enviar(instancia, token, fazer)


@bp.route(f"{_BASE}/send-image", methods=["POST"])
def enviar_imagem(instancia, token):
    return _enviar(instancia, token, lambda c, destino, d: c.enviar_imagem(
        destino, _baixar(str(d.get("image") or "")), str(d.get("caption") or "")))


@bp.route(f"{_BASE}/send-document/<ext>", methods=["POST"])
def enviar_documento(instancia, token, ext):
    ext = re.sub(r"[^a-z0-9]", "", (ext or "").lower())[:10] or "pdf"

    def fazer(c, destino, d):
        nome = str(d.get("fileName") or f"arquivo.{ext}").strip()[:200]
        if "." not in nome:
            nome = f"{nome}.{ext}"
        return c.enviar_documento(destino, _baixar(str(d.get("document") or "")), nome,
                                  str(d.get("caption") or ""))
    return _enviar(instancia, token, fazer)


@bp.route(f"{_BASE}/send-audio", methods=["POST"])
def enviar_audio(instancia, token):
    return _enviar(instancia, token, lambda c, destino, d: c.enviar_audio(
        destino, _baixar(str(d.get("audio") or "")), gravado=bool(d.get("waveform", True))))


@bp.route(f"{_BASE}/send-video", methods=["POST"])
def enviar_video(instancia, token):
    return _enviar(instancia, token, lambda c, destino, d: c.enviar_video(
        destino, _baixar(str(d.get("video") or "")), str(d.get("caption") or "")))


@bp.route(f"{_BASE}/status", methods=["GET"])
def status(instancia, token):
    numero = _numero(instancia, token)
    if numero is None:
        return _nao_encontrado()
    c = _conexao_pronta(numero)
    return jsonify({"connected": c is not None, "session": bool(numero.get("sessao_jid")),
                    "smartphoneConnected": c is not None,
                    "error": "" if c else (numero.get("detalhe") or numero.get("situacao") or "")}), 200


@bp.route(f"{_BASE}/chats", methods=["GET"])
def chats(instancia, token):
    """As conversas, no formato do Z-API: os grupos em que o número está (pela
    conexão) mais as conversas que a ponte já viu passar (pelo banco)."""
    numero = _numero(instancia, token)
    if numero is None:
        return _nao_encontrado()
    pagina = max(1, request.args.get("page", 1, type=int))
    tamanho = max(1, min(request.args.get("pageSize", 100, type=int), 500))
    itens, vistos = [], set()
    c = _conexao_pronta(numero)
    if c is not None:
        try:
            for g in c.grupos():
                if g["id"] and g["id"] not in vistos:
                    vistos.add(g["id"])
                    itens.append({"phone": g["id"], "name": g["nome"], "isGroup": True})
        except Exception:  # noqa: BLE001
            logger.warning("Ponte: não consegui listar os grupos", exc_info=True)
    try:
        with db.conexao() as conn:
            for conv in armazem.conversas(conn, numero["id"], limite=1000):
                if conv["conversa"] not in vistos:
                    vistos.add(conv["conversa"])
                    itens.append({"phone": conv["conversa"], "name": conv.get("ultimo_nome") or "",
                                  "isGroup": bool(conv["eh_grupo"])})
    except Exception:  # noqa: BLE001
        logger.warning("Ponte: não consegui ler as conversas guardadas", exc_info=True)
    inicio = (pagina - 1) * tamanho
    return jsonify(itens[inicio:inicio + tamanho]), 200


# O conector do Claude mora no mesmo endereço /ponte (ver conector.py).
from . import conector  # noqa: E402,F401
