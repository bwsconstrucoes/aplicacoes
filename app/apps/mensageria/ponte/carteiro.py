# -*- coding: utf-8 -*-
"""
O CARTEIRO (16/12/2026): leva o que chega num grupo até um Apps Script e
posta de volta no grupo o que ele responder.

Pedido do dono, para o app de gestão de obra em Google Apps Script: "a lógica
toda fica no Apps Script; aqui no conector só entra um carteiro." Então aqui
não há regra de negócio nem estado — só buscar, entregar e devolver. O
contrato (o que vai e o que volta) está em `app/apps/mensageria/CARTEIRO.md`,
e é ele que o Apps Script segue.

Por mensagem do grupo: 1 envio ao Apps Script (+1 se ele der erro 5xx), e,
se for arquivo, 1 ida ao WhatsApp para baixá-lo. As respostas são 1 envio ao
WhatsApp cada.

Roda fora da linha da conexão (uma linha por mensagem), para um Apps Script
lento — a IA leva alguns segundos — não segurar o WhatsApp. Mensagens do MESMO
grupo são entregues uma de cada vez e na ordem: "OK" depois do comprovante tem
de chegar depois do comprovante.
"""
from __future__ import annotations

import base64
import logging
import threading
import time
from typing import Any, Callable

import requests

logger = logging.getLogger("mensageria.ponte.carteiro")

VERSAO = 1
ESPERA_S = 60                     # a IA do Apps Script leva alguns segundos; 60 dá folga
PAUSA_ANTES_DE_REPETIR_S = 3
LIMITE_ARQUIVO = 20 * 1024 * 1024  # comprovante é coisa de 100–500 KB; 20 MB é teto de sobra
MAX_RESPOSTAS = 10                 # o Apps Script com defeito não inunda o grupo
TIPOS_DE_ARQUIVO = ("application/pdf", "image/jpeg", "image/png", "image/webp")

_filas: dict[str, threading.Lock] = {}
_filas_trava = threading.Lock()


def _fila_do_grupo(chave: str) -> threading.Lock:
    with _filas_trava:
        return _filas.setdefault(chave, threading.Lock())


def o_que_levar(msg: dict) -> str | None:
    """"comprovante", "texto" ou None (o carteiro não leva: áudio, figurinha,
    vídeo, documento que não é PDF nem imagem, ou o que a própria ponte mandou)."""
    if msg.get("pela_ponte"):
        return None
    if msg.get("tipo") in ("imagem", "documento"):
        return "comprovante" if (msg.get("mime") or "") in TIPOS_DE_ARQUIVO else None
    if msg.get("tipo") == "texto" and str(msg.get("texto") or "").strip():
        return "texto"
    return None


def montar_envio(rota: dict, msg: dict, tipo: str, arquivo: bytes | None = None) -> dict:
    momento = msg.get("momento")
    corpo = {
        "versao": VERSAO,
        "token": rota["token"],
        "tipo": tipo,
        "msgId": msg.get("mensagem_id", ""),
        "grupo": msg.get("conversa", ""),
        "grupoNome": rota.get("grupo_nome", ""),
        "remetenteJid": msg.get("remetente", ""),
        "remetenteNome": msg.get("remetente_nome", ""),
        "deMim": bool(msg.get("de_mim")),
        "momento": momento.isoformat() if hasattr(momento, "isoformat") else str(momento or ""),
        "texto": str(msg.get("texto") or ""),
    }
    if tipo == "comprovante":
        mime = msg.get("mime") or ""
        nome = msg.get("nome_arquivo") or ""
        if not nome:
            ext = {"application/pdf": "pdf", "image/jpeg": "jpg", "image/png": "png",
                   "image/webp": "webp"}.get(mime, "bin")
            nome = f"{msg.get('mensagem_id') or 'arquivo'}.{ext}"
        corpo.update({"arquivoB64": base64.b64encode(arquivo or b"").decode(), "mime": mime,
                      "nomeArquivo": nome})
    return corpo


def entregar(url: str, corpo: dict, *, post: Callable = requests.post,
             pausa: float = PAUSA_ANTES_DE_REPETIR_S) -> tuple[list[str], str]:
    """Manda ao Apps Script e devolve (mensagens para o grupo, resumo do que
    aconteceu). Uma nova tentativa só em 5xx ou falha de rede — e o Apps
    Script deve ignorar `msgId` repetido, porque a primeira pode ter chegado."""
    ultimo = ""
    for tentativa in (1, 2):
        try:
            # O Apps Script responde com um redirecionamento para outro
            # endereço do Google, onde está a resposta; requests segue sozinho.
            r = post(url, json=corpo, timeout=ESPERA_S, allow_redirects=True)
        except requests.RequestException as e:
            ultimo = f"falha de rede: {str(e)[:120]}"
        else:
            if r.status_code >= 500:
                ultimo = f"o Apps Script respondeu {r.status_code}"
            elif r.status_code >= 400:
                return [], f"o Apps Script recusou ({r.status_code})"
            else:
                try:
                    dados = r.json()
                except ValueError:
                    return [], "o Apps Script respondeu sem JSON (confira se a implantação é a atual)"
                msgs = dados.get("mensagens") if isinstance(dados, dict) else None
                msgs = [str(m) for m in (msgs or []) if str(m or "").strip()][:MAX_RESPOSTAS]
                return msgs, f"ok, {len(msgs)} resposta(s)"
        if tentativa == 1:
            time.sleep(pausa)
    return [], ultimo + " (duas tentativas)"


def processar(conexao: Any, rota: dict, msg: dict, anotar: Callable[[int, str], None]) -> None:
    """Uma mensagem do grupo, do começo ao fim. Nunca levanta: o carteiro que
    falha anota o motivo na tela e deixa o resto seguir."""
    tipo = o_que_levar(msg)
    if tipo is None:
        return
    with _fila_do_grupo(f"{rota['numero_id']}:{rota['grupo']}"):
        ev = msg.get("_evento")
        try:
            arquivo = None
            if tipo == "comprovante":
                arquivo = conexao.baixar(ev)
                if len(arquivo) > LIMITE_ARQUIVO:
                    anotar(rota["id"], f"arquivo de {len(arquivo) // 1024 // 1024} MB ignorado (teto de 20 MB)")
                    return
            respostas, resumo = entregar(rota["url"], montar_envio(rota, msg, tipo, arquivo))
            for i, texto in enumerate(respostas):
                conexao.responder(ev, texto, citar=bool(rota.get("citar")) and i == 0)
            anotar(rota["id"], f"{tipo}: {resumo}")
        except Exception as e:  # noqa: BLE001
            logger.exception("Carteiro %s: falhou", rota.get("grupo"))
            anotar(rota["id"], f"{tipo}: falhou ({type(e).__name__}: {str(e)[:120]})")


def testar(rota: dict, *, post: Callable = requests.post) -> tuple[list[str], str]:
    """O botão "testar" da tela: manda um envio do tipo "teste" e mostra a
    resposta, SEM postar nada no grupo."""
    corpo = {"versao": VERSAO, "token": rota["token"], "tipo": "teste", "msgId": f"teste-{int(time.time())}",
             "grupo": rota["grupo"], "grupoNome": rota.get("grupo_nome", ""), "texto": "teste da ponte"}
    return entregar(rota["url"], corpo, post=post, pausa=0)
