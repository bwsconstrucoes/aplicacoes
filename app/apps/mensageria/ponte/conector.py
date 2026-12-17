# -*- coding: utf-8 -*-
"""
O CONECTOR DO CLAUDE (16/12/2026).

Pedido do dono: usar o WhatsApp dele a partir de VÁRIOS chats do Claude ao
mesmo tempo, sem a aba do WhatsApp Web aberta no Chrome. A ponte já mantém o
número conectado no servidor; este arquivo é a porta pela qual o Claude chega
nela — um servidor MCP (o protocolo dos "conectores" do Claude), falando
JSON-RPC por HTTP, no endereço

    https://<serviço>/ponte/mcp/<instancia>/<senha>

A senha vai embutida no endereço, por decisão do dono: ele cola o endereço
UMA vez nas configurações de conectores do Claude, e todos os chats passam a
ter as ferramentas. Quem tem o endereço manda mensagem pelo número — trate
como senha. Trocar a senha na tela da ponte invalida o endereço antigo.

Sem dependência nova: o protocolo, no tamanho que o conector usa (iniciar,
listar ferramentas, chamar ferramenta), cabe em poucas linhas. Não há fluxo
contínuo (SSE): toda resposta é um JSON, o que a especificação permite.

O CUSTO, contado: enviar é uma ida ao WhatsApp (mais uma na primeira vez para
cada telefone, para achar a grafia registrada). Buscar contato lê a agenda
que a ponte guarda no banco — sem ida ao WhatsApp — e a lista de grupos, que
fica guardada por 10 minutos. Ler conversa e ver as recentes são só banco.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import mimetypes
import re
import unicodedata
from typing import Any
from urllib.parse import urlparse

from flask import Response, jsonify, request

from .. import db
from . import api_zapi, armazem
from .api_zapi import bp
from .motor import variantes_do_telefone

logger = logging.getLogger("mensageria.ponte.conector")

VERSOES = ("2025-06-18", "2025-03-26", "2024-11-05")

INSTRUCOES = (
    "Este conector usa o WhatsApp do próprio usuário (o número dele). "
    "Para mandar a alguém pelo nome, chame primeiro buscar_contato e use o 'destino' que ela devolve. "
    "ANTES de enviar, mostre ao usuário o destinatário e o texto exato e só envie depois do OK dele — "
    "a mensagem sai em nome dele e não se apaga. Se a busca achar mais de um contato, pergunte qual."
)

FERRAMENTAS = [
    {
        "name": "buscar_contato",
        "description": ("Procura contatos e grupos do WhatsApp do usuário pelo nome (ou parte dele, sem "
                        "diferenciar maiúscula nem acento). Devolve nome, tipo e o 'destino' para usar ao "
                        "enviar ou ler. Vale para a agenda do celular, os grupos e quem já conversou."),
        "inputSchema": {"type": "object", "properties": {
            "nome": {"type": "string", "description": "O nome ou parte dele. Ex.: 'João PRF', 'obra Aquiraz'."}},
            "required": ["nome"]},
    },
    {
        "name": "enviar_mensagem",
        "description": ("Envia uma mensagem de texto pelo WhatsApp do usuário. 'destino' é um telefone com DDD "
                        "(com ou sem o 9, com ou sem 55) ou o 'destino' devolvido por buscar_contato (grupo "
                        "inclusive). Mostre destinatário e texto ao usuário e espere o OK antes de chamar."),
        "inputSchema": {"type": "object", "properties": {
            "destino": {"type": "string"},
            "texto": {"type": "string", "description": "O texto da mensagem. Aceita *negrito* e _itálico_."}},
            "required": ["destino", "texto"]},
    },
    {
        "name": "enviar_arquivo",
        "description": ("Envia uma imagem ou documento que esteja num endereço https público (ou em base64 "
                        "'data:…'). Imagem (jpg, png, webp) vai como foto; o resto, como documento. "
                        "Peça o OK do usuário antes."),
        "inputSchema": {"type": "object", "properties": {
            "destino": {"type": "string"},
            "endereco": {"type": "string", "description": "https://… ou data:…;base64,…"},
            "nome_arquivo": {"type": "string", "description": "Ex.: 'orcamento.pdf'. Opcional."},
            "legenda": {"type": "string", "description": "Texto junto do arquivo. Opcional."}},
            "required": ["destino", "endereco"]},
    },
    {
        "name": "ler_conversa",
        "description": ("As últimas mensagens de uma conversa (enviadas e recebidas desde que o número está "
                        "na ponte), da mais antiga para a mais nova. 'destino' como em enviar_mensagem."),
        "inputSchema": {"type": "object", "properties": {
            "destino": {"type": "string"},
            "quantidade": {"type": "integer", "minimum": 1, "maximum": 100, "default": 20}},
            "required": ["destino"]},
    },
    {
        "name": "conversas_recentes",
        "description": "As conversas com movimento mais recente: nome, destino, quando e a última mensagem.",
        "inputSchema": {"type": "object", "properties": {
            "quantidade": {"type": "integer", "minimum": 1, "maximum": 50, "default": 15}}},
    },
]

IMAGENS = {".jpg", ".jpeg", ".png", ".webp"}


class ErroDaFerramenta(Exception):
    """Erro que o Claude deve ler e explicar ao usuário (não é defeito do conector)."""


# ---------------------------------------------------------------------------
# Peças puras (testadas sem WhatsApp)
# ---------------------------------------------------------------------------
def sem_acento(texto: str) -> str:
    t = unicodedata.normalize("NFKD", str(texto or "")).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", t).strip().lower()


def casa_nome(busca: str, nome: str) -> bool:
    """Todas as palavras da busca aparecem no nome, em qualquer ordem."""
    alvo = sem_acento(nome)
    return bool(alvo) and all(p in alvo for p in sem_acento(busca).split())


def conversas_do_destino(destino: str) -> list[str]:
    """As chaves de conversa em que um destino pode estar guardado: telefone
    nas duas grafias (com e sem o nono dígito), grupo e LID como vieram."""
    d = str(destino or "").strip()
    if d.endswith("@g.us"):
        return [d[: -len("@g.us")] + "-group"]
    if "@" in d or d.endswith("-group"):
        return [d]
    digitos = re.sub(r"\D", "", d)
    if 10 <= len(digitos) <= 11:
        digitos = "55" + digitos
    return variantes_do_telefone(digitos) if digitos else []


def telefone_com_pais(destino: str) -> str:
    """Telefone digitado sem o 55 ganha o 55 (o conector é de um número brasileiro)."""
    d = str(destino or "").strip()
    if "@" in d or d.endswith("-group"):
        return d
    digitos = re.sub(r"\D", "", d)
    return "55" + digitos if 10 <= len(digitos) <= 11 else (digitos or d)


def _hora(momento: Any) -> str:
    if isinstance(momento, dt.datetime):
        local = momento.astimezone(dt.timezone(dt.timedelta(hours=-3)))   # Fortaleza, sem horário de verão
        return local.strftime("%d/%m %H:%M")
    return str(momento or "")


def _linha_da_mensagem(m: dict) -> str:
    quem = "Você" if m.get("de_mim") else (m.get("remetente_nome") or m.get("remetente") or "?")
    corpo = m.get("texto") or ""
    if m.get("tipo") and m["tipo"] != "texto":
        anexo = f"[{m['tipo']}{': ' + m['nome_arquivo'] if m.get('nome_arquivo') else ''}]"
        corpo = f"{anexo} {corpo}".strip()
    return f"{_hora(m.get('momento'))} — {quem}: {corpo}"


# ---------------------------------------------------------------------------
# As ferramentas
# ---------------------------------------------------------------------------
def _conectado(numero: dict):
    c = api_zapi._conexao_pronta(numero)
    if c is None:
        raise ErroDaFerramenta(
            "O WhatsApp não está conectado na ponte agora "
            f"({numero.get('detalhe') or numero.get('situacao') or 'sem detalhe'}). "
            "Peça ao usuário para conferir em ERP › Mensagens › Números do WhatsApp.")
    return c


def _nomes_dos_grupos(numero: dict) -> dict[str, str]:
    """{"1203…-group": "Nome do grupo"}, da lista guardada por 10 minutos.
    Vazio se o WhatsApp estiver desconectado."""
    c = api_zapi._conexao_pronta(numero)
    if c is None:
        return {}
    try:
        return c.nomes_dos_grupos()
    except Exception:  # noqa: BLE001
        logger.warning("Conector: não consegui os nomes dos grupos", exc_info=True)
        return {}


def _nome_da_conversa(conv: dict, grupos: dict[str, str]) -> str:
    """Grupo pelo NOME DO GRUPO (17/12/2026: aparecia o nome de quem mandou
    a última mensagem, e um grupo virava "Lucius"); conversa, pelo contato."""
    if conv.get("eh_grupo"):
        return grupos.get(conv["conversa"]) or f"grupo sem nome conhecido ({conv['conversa']})"
    return conv.get("ultimo_nome") or conv["conversa"]


def buscar_contato(numero: dict, args: dict) -> str:
    nome = str(args.get("nome") or "").strip()
    if not nome:
        raise ErroDaFerramenta("informe o nome a procurar")
    achados: dict[str, dict] = {}
    c = api_zapi._conexao_pronta(numero)
    if c is not None:
        try:
            for k in c.contatos():
                if casa_nome(nome, k["nome"]):
                    achados.setdefault(k["destino"], {**k, "tipo": "contato"})
        except Exception:  # noqa: BLE001 — sem agenda, ainda há grupos e conversas
            logger.warning("Conector: não consegui ler a agenda", exc_info=True)
        try:
            for g in c.grupos_guardados():
                if casa_nome(nome, g["nome"]):
                    achados.setdefault(g["id"], {"destino": g["id"], "nome": g["nome"], "tipo": "grupo"})
        except Exception:  # noqa: BLE001
            logger.warning("Conector: não consegui listar os grupos", exc_info=True)
    with db.conexao() as conn:
        grupos = _nomes_dos_grupos(numero)
        for conv in armazem.conversas(conn, numero["id"], limite=1000):
            nome_conv = _nome_da_conversa(conv, grupos)
            if casa_nome(nome, nome_conv):
                achados.setdefault(conv["conversa"], {
                    "destino": conv["conversa"], "nome": nome_conv,
                    "tipo": "grupo" if conv["eh_grupo"] else "conversa"})
    if not achados:
        aviso = "" if c is not None else " (o WhatsApp está desconectado: só procurei nas conversas guardadas)"
        return f"Nenhum contato ou grupo com “{nome}”{aviso}."
    linhas = [f"- {a['nome']} ({a['tipo']}) → destino: {a['destino']}"
              for a in sorted(achados.values(), key=lambda a: sem_acento(a["nome"]))[:25]]
    extra = f"\n(mostrando 25 de {len(achados)}; refine o nome)" if len(achados) > 25 else ""
    return f"Achei {len(achados)}:\n" + "\n".join(linhas) + extra


def enviar_mensagem(numero: dict, args: dict) -> str:
    destino, texto = telefone_com_pais(args.get("destino")), str(args.get("texto") or "")
    if not destino:
        raise ErroDaFerramenta("informe o destino")
    if not texto.strip():
        raise ErroDaFerramenta("a mensagem está vazia")
    c = _conectado(numero)
    try:
        mid = c.enviar_texto(destino, texto)
    except ValueError as e:
        raise ErroDaFerramenta(str(e))
    return f"Enviada para {destino} (id {mid})."


def enviar_arquivo(numero: dict, args: dict) -> str:
    destino = telefone_com_pais(args.get("destino"))
    endereco = str(args.get("endereco") or "").strip()
    if not destino or not endereco:
        raise ErroDaFerramenta("informe o destino e o endereço do arquivo")
    nome = str(args.get("nome_arquivo") or "").strip()[:200]
    if not nome and endereco.startswith("http"):
        nome = (urlparse(endereco).path.rsplit("/", 1)[-1] or "")[:200]
    if not nome and endereco.startswith("data:"):
        tipo = endereco[5:].split(";", 1)[0]
        nome = "arquivo" + (mimetypes.guess_extension(tipo) or "")
    nome = nome or "arquivo"
    legenda = str(args.get("legenda") or "")
    c = _conectado(numero)
    try:
        dados = api_zapi._baixar(endereco)
        ext = ("." + nome.rsplit(".", 1)[-1].lower()) if "." in nome else ""
        if ext in IMAGENS:
            mid = c.enviar_imagem(destino, dados, legenda)
        else:
            mid = c.enviar_documento(destino, dados, nome, legenda)
    except ValueError as e:
        raise ErroDaFerramenta(str(e))
    return f"Arquivo “{nome}” enviado para {destino} (id {mid})."


def ler_conversa(numero: dict, args: dict) -> str:
    chaves = conversas_do_destino(args.get("destino"))
    if not chaves:
        raise ErroDaFerramenta("informe o destino")
    qtd = max(1, min(int(args.get("quantidade") or 20), 100))
    msgs: list[dict] = []
    with db.conexao() as conn:
        for chave in chaves:
            msgs += armazem.mensagens(conn, numero["id"], conversa=chave, limite=qtd)
    if not msgs:
        aviso = ("" if numero.get("guardar_mensagens", True)
                 else " Atenção: este número está com “guardar mensagens” DESLIGADO na tela da ponte.")
        return ("Nenhuma mensagem guardada com esse destino. A ponte só tem o que passou por ela "
                "desde que o número foi conectado." + aviso)
    msgs = sorted(msgs, key=lambda m: (m["momento"], m["id"]))[-qtd:]
    return "\n".join(_linha_da_mensagem(m) for m in msgs)


def conversas_recentes(numero: dict, args: dict) -> str:
    qtd = max(1, min(int(args.get("quantidade") or 15), 50))
    grupos = _nomes_dos_grupos(numero)
    with db.conexao() as conn:
        convs = armazem.conversas(conn, numero["id"], limite=qtd)
        linhas = []
        for conv in convs:
            ultima = armazem.mensagens(conn, numero["id"], conversa=conv["conversa"], limite=1)
            resumo = _linha_da_mensagem(ultima[0]) if ultima else ""
            nome = _nome_da_conversa(conv, grupos)
            tipo = "grupo" if conv["eh_grupo"] else "conversa"
            linhas.append(f"- {nome} ({tipo}, destino {conv['conversa']}): {resumo[:200]}")
    return "\n".join(linhas) if linhas else "Nenhuma conversa guardada ainda."


EXECUTORES = {"buscar_contato": buscar_contato, "enviar_mensagem": enviar_mensagem,
              "enviar_arquivo": enviar_arquivo, "ler_conversa": ler_conversa,
              "conversas_recentes": conversas_recentes}


# ---------------------------------------------------------------------------
# O protocolo
# ---------------------------------------------------------------------------
def _resultado(id_, resultado: dict) -> dict:
    return {"jsonrpc": "2.0", "id": id_, "result": resultado}


def _erro(id_, codigo: int, mensagem: str) -> dict:
    return {"jsonrpc": "2.0", "id": id_, "error": {"code": codigo, "message": mensagem}}


def atender(numero: dict, msg: Any) -> dict | None:
    """Uma mensagem JSON-RPC → a resposta (ou None, se for notificação)."""
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
        return _erro(msg.get("id") if isinstance(msg, dict) else None, -32600, "pedido inválido")
    metodo, id_, params = msg["method"], msg.get("id"), msg.get("params") or {}
    if "id" not in msg:                                   # notificação: não tem resposta
        return None
    if metodo == "initialize":
        pedida = str(params.get("protocolVersion") or "")
        return _resultado(id_, {
            "protocolVersion": pedida if pedida in VERSOES else VERSOES[0],
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "whatsapp-ponte-bws", "title": f"WhatsApp · {numero['apelido']}",
                           "version": "1.0"},
            "instructions": INSTRUCOES})
    if metodo == "ping":
        return _resultado(id_, {})
    if metodo == "tools/list":
        return _resultado(id_, {"tools": FERRAMENTAS})
    if metodo == "tools/call":
        nome = str(params.get("name") or "")
        executor = EXECUTORES.get(nome)
        if executor is None:
            return _erro(id_, -32602, f"ferramenta desconhecida: {nome}")
        args = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
        try:
            texto, falhou = executor(numero, args), False
        except ErroDaFerramenta as e:
            texto, falhou = str(e), True
        except Exception as e:  # noqa: BLE001
            logger.exception("Conector: a ferramenta %s falhou (%s)", nome, numero.get("apelido"))
            texto, falhou = f"Falhou: {type(e).__name__}: {str(e)[:200]}", True
        return _resultado(id_, {"content": [{"type": "text", "text": texto}], "isError": falhou})
    return _erro(id_, -32601, f"método não suportado: {metodo}")


@bp.route("/mcp/<instancia>/<token>", methods=["POST", "GET", "DELETE"])
def conector(instancia, token):
    numero = api_zapi._numero(instancia, token)
    if numero is None:
        return jsonify({"error": "not found"}), 404
    if request.method != "POST":
        # Sem fluxo contínuo nem sessão: o cliente segue só com POST.
        return Response(status=405, headers={"Allow": "POST"})
    try:
        corpo = json.loads(request.get_data(as_text=True) or "null")
    except ValueError:
        return jsonify(_erro(None, -32700, "JSON inválido")), 400
    if isinstance(corpo, list):
        respostas = [r for r in (atender(numero, m) for m in corpo) if r is not None]
        return (jsonify(respostas), 200) if respostas else Response(status=202)
    resposta = atender(numero, corpo)
    return (jsonify(resposta), 200) if resposta is not None else Response(status=202)
