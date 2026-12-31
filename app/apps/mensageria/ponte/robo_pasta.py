# -*- coding: utf-8 -*-
"""
ROBÔ POR PASTA DO DROPBOX (22/12/2026) — o destino de grupo que o dono liga
SOZINHO, pela tela, para qualquer robô.

Pedido dele, depois da ponte do Robô Bradesco: *"eu quero criar outra, Robô
Ticket (…) como faço pra criar essa conexão no mensageria, sem necessidade do
claude code? (…) Eu quero poder criar essas conexões a partir do mensageria."*

A ponte do Robô Bradesco (`robo_bradesco.py`) foi escrita PARA aquele robô: os
comandos dele estão no código, e cada robô novo pediria código novo. Este
destino é o contrário: não entende comando nenhum — leva a mensagem do grupo,
como veio, para a pasta do robô, e devolve ao grupo o que o robô responder. Quem
entende o pedido é o robô. O contrato está em `mensageria/ROBO_POR_PASTA.md`.

NA TELA: Mensagens › números › grupos › "+ Ligar um grupo" › destino "Robô por
pasta do Dropbox" › a pasta (ex.: /MARCELO/MARCELO/Python/Ticket_VM).

COMO FICA GUARDADO: no campo do endereço, como `dropbox:<pasta>` — o mesmo jeito
da Baixa e do Robô Bradesco (`interno://…`), sem migração.

CUSTO, contado: por mensagem do grupo, 1 envio ao Dropbox (o pedido) — +1 se
tiver arquivo; enquanto espera a resposta, 1 leitura a cada 10 s nos 2
primeiros minutos e a cada 30 s até 15 min (no máximo ~38 leituras, e a
primeira resposta para a espera); +1 leitura por imagem da resposta.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import posixpath
import re
import secrets
import time
from typing import Any, Callable

logger = logging.getLogger("mensageria.ponte.robo_pasta")

PREFIXO = "dropbox:"
VERSAO = 1
MAX_RESPOSTAS = 10
LIMITE_ARQUIVO = 20 * 1024 * 1024
ESPERA_TOTAL_S = 15 * 60
# Mensagem que o PRÓPRIO robô posta no grupo (por um número dele) começa com 🤖
# e não volta para ele como pedido — senão o aviso dele viraria pedido dele.
MARCA_DO_ROBO = "🤖"


# ---------------------------------------------------------------------------
# A pasta
# ---------------------------------------------------------------------------
def eh_destino(url: str) -> bool:
    return str(url or "").startswith(PREFIXO)


def normalizar_pasta(bruto: str) -> str:
    """"/MARCELO/Python/Ticket_VM/" → "/MARCELO/Python/Ticket_VM". Recusa o
    que não é caminho de pasta do Dropbox."""
    p = str(bruto or "").strip()
    if p.startswith(PREFIXO):
        p = p[len(PREFIXO):]
    p = p.replace("\\", "/").strip()
    # Quem copia do Windows traz "C:/Users/…/Dropbox/…": vale o que vem depois de /Dropbox.
    m = re.search(r"/dropbox(/.*)$", p, re.IGNORECASE)
    if m and not p.startswith("/"):
        p = m.group(1)
    if not p.startswith("/"):
        p = "/" + p
    p = re.sub(r"/+", "/", p).rstrip("/")
    if len(p) < 2 or ".." in p.split("/") or len(p) > 400 or re.search(r"[\x00-\x1f]", p):
        raise ValueError("informe a pasta do robô no Dropbox, ex.: /MARCELO/Python/Robo_Ticket")
    return p


def destino(pasta: str) -> str:
    return PREFIXO + normalizar_pasta(pasta)


def pasta_de(url: str) -> str:
    return normalizar_pasta(str(url)[len(PREFIXO):])


# ---------------------------------------------------------------------------
# Dropbox (a mesma conta e o mesmo cliente da Baixa Bradesco e do Robô Bradesco)
# ---------------------------------------------------------------------------
def _cliente():
    from app.apps.baixabradesco.storage import get_dropbox_client
    return get_dropbox_client()


def _subir(conteudo: bytes, caminho: str) -> None:
    import dropbox
    _cliente().files_upload(conteudo, caminho, mode=dropbox.files.WriteMode.overwrite)


def _ler(caminho: str) -> bytes | None:
    """O arquivo, ou None se (ainda) não existe."""
    import dropbox
    try:
        _, resp = _cliente().files_download(caminho)
    except dropbox.exceptions.ApiError as e:
        erro = getattr(e, "error", None)
        if erro is not None and erro.is_path() and erro.get_path().is_not_found():
            return None
        raise
    return resp.content


def _existe(caminho: str) -> bool:
    import dropbox
    try:
        _cliente().files_get_metadata(caminho)
        return True
    except dropbox.exceptions.ApiError as e:
        erro = getattr(e, "error", None)
        if erro is not None and erro.is_path() and erro.get_path().is_not_found():
            return False
        raise


# ---------------------------------------------------------------------------
# O pedido
# ---------------------------------------------------------------------------
def nome_do_pedido(agora: dt.datetime) -> str:
    return f"wpp_{agora:%Y%m%d_%H%M%S}_{secrets.token_hex(3)}"


def _extensao(mime: str) -> str:
    return {"application/pdf": "pdf", "image/jpeg": "jpg", "image/png": "png",
            "image/webp": "webp"}.get(mime or "", "bin")


def montar_pedido(rota: dict, msg: dict, nome: str, tipo: str, arquivo_rel: str = "") -> dict:
    momento = msg.get("momento")
    corpo = {
        "versao": VERSAO,
        "origem": "whatsapp",
        "id": nome,
        "tipo": "arquivo" if tipo == "comprovante" else "mensagem",
        "texto": str(msg.get("texto") or ""),
        "remetente": msg.get("remetente_nome") or "",
        "remetente_jid": msg.get("remetente") or "",
        "de_mim": bool(msg.get("de_mim")),
        "grupo": msg.get("conversa") or rota.get("grupo") or "",
        "grupo_nome": rota.get("grupo_nome") or "",
        "msg_id": msg.get("mensagem_id") or "",
        "momento": momento.isoformat() if hasattr(momento, "isoformat") else str(momento or ""),
    }
    if arquivo_rel:
        corpo.update({"arquivo": arquivo_rel, "mime": msg.get("mime") or "",
                      "nome_arquivo": msg.get("nome_arquivo") or posixpath.basename(arquivo_rel)})
    return corpo


def mandar_pedido(conexao: Any, rota: dict, msg: dict, tipo: str, *, agora: dt.datetime | None = None,
                  subir: Callable | None = None) -> str:
    """Grava `<pasta>/fila/<nome>.json` (e o arquivo, se houver, em
    `<pasta>/entrada/`). Devolve o nome — o do resultado também."""
    subir = subir or _subir
    pasta = pasta_de(rota["url"])
    nome = nome_do_pedido(agora or dt.datetime.now())
    arquivo_rel = ""
    if tipo == "comprovante":
        conteudo = conexao.baixar(msg.get("_evento"))
        if len(conteudo) > LIMITE_ARQUIVO:
            raise ValueError(f"arquivo de {len(conteudo) // 1024 // 1024} MB (o teto é 20 MB)")
        arquivo_rel = f"entrada/{nome}.{_extensao(msg.get('mime'))}"
        subir(conteudo, f"{pasta}/{arquivo_rel}")
    corpo = montar_pedido(rota, msg, nome, tipo, arquivo_rel)
    subir(json.dumps(corpo, ensure_ascii=False).encode("utf-8"), f"{pasta}/fila/{nome}.json")
    return nome


# ---------------------------------------------------------------------------
# A resposta
# ---------------------------------------------------------------------------
def ler_resposta(bruto: bytes) -> tuple[list[str], list[str]]:
    """(textos, imagens) do `resultados/<nome>.json`. Aceita
    {"mensagens": [...]}, {"mensagem": "..."}, {"resposta": "..."} ou
    {"texto": "..."}; imagens em {"imagens": ["prints/x.png"]} (caminhos
    dentro da pasta do robô)."""
    try:
        res = json.loads(bruto.decode("utf-8-sig"))
    except (ValueError, UnicodeDecodeError):
        return ["⚠️ O robô deixou uma resposta que não é JSON."], []
    if not isinstance(res, dict):
        return ["⚠️ O robô deixou uma resposta em formato inesperado."], []
    textos = res.get("mensagens")
    if not isinstance(textos, list):
        unica = res.get("mensagem") or res.get("resposta") or res.get("texto")
        textos = [unica] if unica else []
    textos = [str(t)[:4000] for t in textos if str(t or "").strip()][:MAX_RESPOSTAS]
    imagens = []
    for rel in (res.get("imagens") or [])[:MAX_RESPOSTAS]:
        rel = str(rel or "").replace("\\", "/").lstrip("/")
        if rel and ".." not in rel.split("/"):
            imagens.append(rel)
    return textos, imagens


def _intervalo(passado_s: float) -> int:
    return 10 if passado_s < 120 else 30


def acompanhar(conexao: Any, rota: dict, msg: dict, nome: str, anotar: Callable, *,
               ler: Callable | None = None, dormir: Callable = time.sleep,
               espera_s: int = ESPERA_TOTAL_S) -> str:
    """Espera `<pasta>/resultados/<nome>.json` e posta no grupo. Se o serviço
    daqui reiniciar no meio, a resposta não vem — mas o pedido segue no robô."""
    ler = ler or _ler
    pasta = pasta_de(rota["url"])
    ev = msg.get("_evento")
    conversa = msg.get("conversa") or rota["grupo"]
    passado = 0
    while passado <= espera_s:
        bruto = ler(f"{pasta}/resultados/{nome}.json")
        if bruto:
            textos, imagens = ler_resposta(bruto)
            for i, rel in enumerate(imagens):
                try:
                    img = ler(f"{pasta}/{rel}")
                except Exception:  # noqa: BLE001 — sem a imagem, segue o texto
                    logger.warning("Robô por pasta: não baixei a imagem %s", rel, exc_info=True)
                    img = None
                if img:
                    legenda = textos.pop(0)[:1000] if (i == 0 and textos) else ""
                    conexao.enviar_imagem(conversa, img, legenda)
            for i, texto in enumerate(textos):
                conexao.responder(ev, texto, citar=bool(rota.get("citar")) and i == 0)
            resumo = f"respondido: {len(textos)} texto(s), {len(imagens)} imagem(ns)"
            anotar(rota["id"], resumo)
            return resumo
        espera = _intervalo(passado)
        dormir(espera)
        passado += espera
    conexao.responder(ev, f"⏳ O robô ainda não respondeu ({espera_s // 60} min). O pedido continua "
                          "na fila dele.", citar=False)
    anotar(rota["id"], f"sem resposta em {espera_s // 60} min ({nome})")
    return "sem resposta"


# ---------------------------------------------------------------------------
# O que o carteiro chama
# ---------------------------------------------------------------------------
def processar(conexao: Any, rota: dict, msg: dict, tipo: str, anotar: Callable, **kw) -> None:
    """Uma mensagem do grupo, do começo ao fim. Nunca levanta."""
    if tipo == "texto" and str(msg.get("texto") or "").lstrip().startswith(MARCA_DO_ROBO):
        return                                       # aviso do próprio robô no grupo
    try:
        nome = mandar_pedido(conexao, rota, msg, tipo, subir=kw.get("subir"))
    except ValueError as e:
        anotar(rota["id"], f"não mandei ao robô: {e}")
        return
    except Exception as e:  # noqa: BLE001
        logger.exception("Robô por pasta %s: falhou ao gravar o pedido", rota.get("grupo"))
        anotar(rota["id"], f"falhou ao gravar no Dropbox ({type(e).__name__}: {str(e)[:120]})")
        try:
            conexao.responder(msg.get("_evento"), "⚠️ Não consegui entregar ao robô agora (Dropbox). "
                                                  "Mande de novo em instantes.", citar=False)
        except Exception:  # noqa: BLE001
            pass
        return
    anotar(rota["id"], f"pedido {nome} na fila do robô")
    try:
        acompanhar(conexao, rota, msg, nome, anotar, ler=kw.get("ler"), dormir=kw.get("dormir", time.sleep),
                   espera_s=kw.get("espera_s", ESPERA_TOTAL_S))
    except Exception as e:  # noqa: BLE001 — o pedido segue no robô; só a resposta se perde
        logger.exception("Robô por pasta %s: falhou ao acompanhar %s", rota.get("grupo"), nome)
        anotar(rota["id"], f"falhou ao esperar a resposta ({type(e).__name__})")


def testar(rota: dict, *, existe: Callable | None = None, ler: Callable | None = None) -> tuple[list[str], str]:
    """O botão "testar" da tela: a pasta existe? tem fila/? o robô publica
    `estado/status.json`? Não grava nada e não posta no grupo."""
    existe, ler = existe or _existe, ler or _ler
    try:
        pasta = pasta_de(rota["url"])
        if not existe(pasta):
            return [], f"a pasta {pasta} não existe no Dropbox da empresa (confira o caminho)"
        if not existe(f"{pasta}/fila"):
            return [], (f"a pasta existe, mas não tem a subpasta fila/ — o robô lê os pedidos de "
                        f"{pasta}/fila (ver ROBO_POR_PASTA.md)")
        status = ler(f"{pasta}/estado/status.json")
    except Exception as e:  # noqa: BLE001
        return [], f"não consegui falar com o Dropbox: {str(e)[:150]}"
    if not status:
        return [], "ok: a pasta e a fila/ existem (o robô não publica estado/status.json, e tudo bem)"
    try:
        s = json.loads(status.decode("utf-8-sig"))
        resumo = s.get("resumo") or s.get("status") or s.get("estado") or ""
    except (ValueError, UnicodeDecodeError, AttributeError):
        resumo = ""
    return ([f"Estado do robô: {resumo}"] if resumo else []), "ok: a pasta, a fila/ e o estado do robô respondem"
