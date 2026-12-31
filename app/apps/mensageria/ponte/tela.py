# -*- coding: utf-8 -*-
"""
A aba "Números do WhatsApp" em ERP › Mensagens — a gestão da ponte.

Penduradas no blueprint do ERP (como o resto da mensageria): login, guarda de
permissão e menu vêm de lá. TUDO aqui exige `configurar_mensagens`, inclusive
ABRIR a aba: um número pessoal passa por aqui, e quem só acompanha os envios
(`ver_mensagens`, que o DP tem) não tem por que ver os números conectados. O
menu esconde a aba de quem não pode.

"Ver o número" (13/12/2026) mostra as conversas e as mensagens de UM número de
cada vez — pedido do dono. Por isso a aba inteira continua presa a
`configurar_mensagens`.
"""
from __future__ import annotations

import base64
import io
import logging
import os
import re

from flask import jsonify, render_template_string, request

from app.apps.erp import routes as R
from app.apps.erp.routes import bp, login_obrigatorio, permissao

from .. import db
from ..gestao import _corpo, _quem
from . import armazem, motor
from .gerente import GERENTE, ligada_no_ambiente

logger = logging.getLogger("mensageria.ponte.tela")

ABA = ("msg_ponte", "Números do WhatsApp", "erp.mensagens_pagina_ponte")
NAO_INSTALADA = ("A ponte do WhatsApp ainda não está instalada no banco. Um administrador precisa abrir "
                 "Configurações › Manutenção do banco e apertar “Aplicar atualizações do banco” "
                 "(atualização 147).")

_PASTA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "templates")


def registrar_aba(abas: list, modulo_da_aba: dict) -> None:
    if not any(a[0] == ABA[0] for a in abas):
        abas.append(ABA)
    modulo_da_aba[ABA[0]] = "mensagens"


def _api(fn):
    from functools import wraps

    @wraps(fn)
    def _envolta(*a, **kw):
        try:
            with db.conexao() as conn:
                if not armazem.instalado(conn):
                    return jsonify({"ok": True, "nao_instalada": True, "erro": NAO_INSTALADA}), 200
            return fn(*a, **kw)
        except ValueError as e:
            return jsonify({"ok": False, "erro": str(e)}), 400
        except Exception:  # noqa: BLE001
            logger.exception("Ponte: erro em %s", request.path)
            return jsonify({"ok": False, "erro": "erro interno; o detalhe está no log"}), 500
    return _envolta


def _id(d: dict) -> int:
    try:
        return int(d.get("id"))
    except (TypeError, ValueError):
        raise ValueError("número não informado")


def _qr_em_imagem(texto: str) -> str:
    import qrcode
    img = qrcode.make(texto, box_size=7, border=2)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()


def _endereco_base() -> str:
    # No Render o pedido chega ao serviço como http (o https termina no
    # balanceador, que avisa no X-Forwarded-Proto). O endereço mostrado na tela
    # vai para a variável ZAPI_BASE_URL, então tem de sair com o https.
    base = request.host_url.rstrip("/")
    if request.headers.get("X-Forwarded-Proto", "").split(",")[0].strip() == "https":
        base = "https://" + base.split("://", 1)[-1]
    return base + "/ponte"


# ---------------------------------------------------------------------------
@bp.route("/erp/mensagens/ponte")
@login_obrigatorio
@permissao("configurar_mensagens")
def mensagens_pagina_ponte():
    from ..gestao import ACOES_DA_TELA
    ctx = R._contexto(ABA[0])
    ctx["pode"] = {**ctx.get("pode", {}), **R._pode_agora(*ACOES_DA_TELA)}
    with open(os.path.join(_PASTA, "ponte.html"), encoding="utf-8") as f:
        return render_template_string(f.read(), aba_msg=ABA[0], **ctx)


@bp.route("/erp/api/mensagens/ponte")
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte():
    with db.conexao() as conn:
        numeros = armazem.listar_numeros(conn)
        contagem = armazem.contar_mensagens(conn)
        areas = armazem.areas(conn)
    saida = []
    for n in numeros:
        c = GERENTE.conexao(n["id"])
        saida.append({
            **{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in n.items() if k != "sessao_jid"},
            "pareado": bool(n["sessao_jid"]),
            "conexao_viva": bool(c and c.viva()),
            "conectado_agora": bool(c and c.conectado),
            "tem_qr": bool(c and c.qr),
            "mensagens": contagem.get(n["id"], 0),
        })
    biblioteca, erro_biblioteca = motor.biblioteca_disponivel() if GERENTE.ativo else (None, "")
    return jsonify({"ok": True, "numeros": saida, "areas": areas,
                    "ponte": {"ligada_no_ambiente": ligada_no_ambiente(), "ativa": GERENTE.ativo,
                              "motivo": GERENTE.motivo_inativo, "biblioteca": biblioteca,
                              "erro_biblioteca": erro_biblioteca, "endereco": _endereco_base()}})


@bp.route("/erp/api/mensagens/ponte/numero", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_novo():
    d = _corpo()
    with db.conexao() as conn:
        numero, token = armazem.criar_numero(conn, str(d.get("apelido") or ""), _quem(), str(d.get("area") or ""))
    return jsonify({"ok": True, "numero": {"id": numero["id"], "apelido": numero["apelido"],
                                           "instancia": numero["instancia"]},
                    "token": token, "endereco": _endereco_base()})


@bp.route("/erp/api/mensagens/ponte/alterar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_alterar():
    d = _corpo()
    nid = _id(d)
    campos = {"apelido": d.get("apelido"), "area": d.get("area"), "webhook_recebidas": d.get("webhook_recebidas")}
    for chave in ("ligado", "guardar_mensagens"):
        if chave in d:
            campos[chave] = str(d[chave]) in ("1", "true", "True", "sim")
    with db.conexao() as conn:
        armazem.alterar(conn, nid, **campos)
        numero = armazem.numero(conn, nid)
    GERENTE.atualizar_config(numero)
    if numero and not numero["ligado"]:
        GERENTE.desligar(nid)
    return jsonify({"ok": True})


@bp.route("/erp/api/mensagens/ponte/conectar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_conectar():
    nid = _id(_corpo())
    with db.conexao() as conn:
        numero = armazem.numero(conn, nid)
        if not numero:
            raise ValueError("número não encontrado")
        if not numero["ligado"]:
            armazem.alterar(conn, nid, ligado=True)
            numero["ligado"] = True
    ok, erro = motor.biblioteca_disponivel()
    if not ok:
        raise ValueError(f"a biblioteca do WhatsApp não carregou neste servidor: {erro}")
    GERENTE.ligar(numero)
    return jsonify({"ok": True})


@bp.route("/erp/api/mensagens/ponte/qr")
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_qr():
    nid = request.args.get("id", type=int)
    c = GERENTE.conexao(nid) if nid else None
    if c is None:
        return jsonify({"ok": True, "qr": None, "conectado": False})
    return jsonify({"ok": True, "conectado": c.conectado,
                    "qr": _qr_em_imagem(c.qr) if c.qr else None})


@bp.route("/erp/api/mensagens/ponte/desligar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_desligar():
    nid = _id(_corpo())
    with db.conexao() as conn:
        armazem.alterar(conn, nid, ligado=False)
        armazem.anotar_situacao(conn, nid, "DESCONECTADO", "desligado pela tela")
    GERENTE.desligar(nid)
    return jsonify({"ok": True})


@bp.route("/erp/api/mensagens/ponte/sair", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_sair():
    nid = _id(_corpo())
    if GERENTE.conexao(nid) is not None:
        GERENTE.sair(nid)
    else:
        with db.conexao() as conn:
            armazem.anotar_situacao(conn, nid, "SAIU", "desconectado pela tela (a ponte não estava com ele)",
                                    sessao_jid="")
    return jsonify({"ok": True})


@bp.route("/erp/api/mensagens/ponte/token", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_token():
    nid = _id(_corpo())
    with db.conexao() as conn:
        token = armazem.trocar_token(conn, nid)
        numero = armazem.numero(conn, nid)
    return jsonify({"ok": True, "token": token, "instancia": numero["instancia"], "endereco": _endereco_base()})


@bp.route("/erp/api/mensagens/ponte/apagar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_apagar():
    nid = _id(_corpo())
    if GERENTE.conexao(nid) is not None:
        GERENTE.sair(nid)
    with db.conexao() as conn:
        armazem.apagar_numero(conn, nid)
    return jsonify({"ok": True})


@bp.route("/erp/api/mensagens/ponte/teste", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_teste():
    d = _corpo()
    nid = _id(d)
    destino = re.sub(r"\D", "", str(d.get("telefone") or ""))
    if 10 <= len(destino) <= 11:
        destino = "55" + destino
    if not 12 <= len(destino) <= 13:
        raise ValueError("informe o telefone com DDD")
    c = GERENTE.conexao(nid)
    if c is None or not c.conectado:
        raise ValueError("este número não está conectado agora")
    texto = str(d.get("texto") or "").strip() or "Teste da ponte do WhatsApp do sistema BWS."
    try:
        mid = c.enviar_texto(destino, texto[:1000])
    except Exception as e:  # noqa: BLE001
        raise ValueError(f"o envio falhou: {type(e).__name__}: {str(e)[:160]}")
    return jsonify({"ok": True, "mensagem_id": mid})


# ---------------------------------------------------------------------------
# VER POR NÚMERO (13/12/2026) — pedido do dono: *"eu tenho que cadastrar um
# número e definir qual é o número que eu quero analisar, até para poder ver."*
# As conversas e as mensagens de UM número de cada vez; nunca de todos juntos.
# ---------------------------------------------------------------------------
def _numero_ou_erro(conn, nid) -> dict:
    numero = armazem.numero(conn, nid) if nid else None
    if not numero:
        raise ValueError("escolha um número")
    return numero


@bp.route("/erp/api/mensagens/ponte/conversas")
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_conversas():
    nid = request.args.get("id", type=int)
    with db.conexao() as conn:
        _numero_ou_erro(conn, nid)
        conversas = armazem.conversas(conn, nid, limite=300)
    nomes = {}
    c = GERENTE.conexao(nid)
    if c is not None and c.conectado:
        try:
            nomes = c.nomes_dos_grupos()
        except Exception:  # noqa: BLE001 — sem o nome, a tela mostra o número do grupo
            logger.warning("Ponte: não consegui os nomes dos grupos", exc_info=True)
    saida = [{"conversa": v["conversa"], "eh_grupo": bool(v["eh_grupo"]), "mensagens": v["mensagens"],
              "ultima": v["ultima"].isoformat() if v["ultima"] else None,
              "nome": nomes.get(v["conversa"]) or ("" if v["eh_grupo"] else (v.get("ultimo_nome") or ""))}
             for v in conversas]
    return jsonify({"ok": True, "conversas": saida})


@bp.route("/erp/api/mensagens/ponte/mensagens")
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_mensagens():
    a = request.args
    nid = a.get("id", type=int)
    with db.conexao() as conn:
        _numero_ou_erro(conn, nid)
        linhas = armazem.mensagens(conn, nid, conversa=(a.get("conversa") or "").strip(),
                                   busca=(a.get("busca") or "").strip(), limite=a.get("limite", 200, type=int))
    for m in linhas:
        m["momento"] = m["momento"].isoformat() if m["momento"] else None
    return jsonify({"ok": True, "mensagens": linhas})


@bp.route("/erp/api/mensagens/ponte/mensagens/zerar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_mensagens_zerar():
    """Apaga TODAS as mensagens guardadas de um número (22/12/2026, pedido do
    dono: "coloco um botão também para zerar"). O que já chegou fica sem volta;
    o que o WhatsApp reenviar com hora anterior é ignorado (ver armazem)."""
    d = request.get_json(silent=True) or {}
    try:
        nid = int(d.get("id"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "erro": "não encontrado"}), 404
    quem = _quem()
    with db.conexao() as conn:
        _numero_ou_erro(conn, nid)
        n = armazem.zerar_mensagens(conn, nid, quem)
    logger.info("Ponte: %d mensagem(ns) do número %s apagadas por %s", n, nid, quem)
    return jsonify({"ok": True, "apagadas": n})


# ---------------------------------------------------------------------------
# CARTEIROS (16/12/2026): grupo → Apps Script. O contrato está em
# app/apps/mensageria/CARTEIRO.md.
# ---------------------------------------------------------------------------
CARTEIRO_NAO_INSTALADO = ("Os carteiros ainda não estão instalados no banco: um administrador precisa apertar "
                          "“Aplicar atualizações do banco” em Configurações (atualização 152).")


def _carteiro_id(d: dict) -> int:
    try:
        return int(d.get("carteiro_id"))
    except (TypeError, ValueError):
        raise ValueError("carteiro não informado")


def _sem_tabela(e: Exception) -> bool:
    return "ponte_carteiros" in str(e)


@bp.route("/erp/api/mensagens/ponte/carteiros")
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_carteiros():
    nid = request.args.get("id", type=int)
    try:
        with db.conexao() as conn:
            _numero_ou_erro(conn, nid)
            lista = armazem.carteiros(conn, nid)
    except ValueError:
        raise
    except Exception as e:  # noqa: BLE001
        if _sem_tabela(e):
            return jsonify({"ok": True, "carteiros": [], "grupos": [], "erro": CARTEIRO_NAO_INSTALADO})
        raise
    grupos = []
    c = GERENTE.conexao(nid)
    if c is not None and c.conectado:
        try:
            if request.args.get("atualizar") == "1":
                c.esquecer_grupos()
            grupos = sorted(c.grupos_guardados(), key=lambda g: g["nome"].lower())
        except Exception:  # noqa: BLE001
            logger.warning("Ponte: não consegui listar os grupos", exc_info=True)
    for r in lista:
        r["ultimo_envio_em"] = r["ultimo_envio_em"].isoformat() if r["ultimo_envio_em"] else None
        r["criado_em"] = r["criado_em"].isoformat() if r["criado_em"] else None
    return jsonify({"ok": True, "carteiros": lista, "grupos": grupos})


@bp.route("/erp/api/mensagens/ponte/carteiros/novo", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_carteiro_novo():
    d = _corpo()
    nid = _id(d)
    with db.conexao() as conn:
        _numero_ou_erro(conn, nid)
        r = armazem.criar_carteiro(conn, nid, str(d.get("grupo") or ""), str(d.get("grupo_nome") or ""),
                                   str(d.get("url") or ""), _quem())
    GERENTE.esquecer_carteiros()
    return jsonify({"ok": True, "carteiro": {"id": r["id"], "token": r["token"]}})


@bp.route("/erp/api/mensagens/ponte/carteiros/alterar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_carteiro_alterar():
    d = _corpo()
    campos = {"url": d.get("url"), "novo_token": bool(d.get("novo_token"))}
    for chave in ("citar", "ativo"):
        if chave in d:
            campos[chave] = str(d[chave]) in ("1", "true", "True", "sim")
    with db.conexao() as conn:
        armazem.alterar_carteiro(conn, _carteiro_id(d), **campos)
    GERENTE.esquecer_carteiros()
    return jsonify({"ok": True})


@bp.route("/erp/api/mensagens/ponte/carteiros/apagar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_carteiro_apagar():
    with db.conexao() as conn:
        armazem.apagar_carteiro(conn, _carteiro_id(_corpo()))
    GERENTE.esquecer_carteiros()
    return jsonify({"ok": True})


@bp.route("/erp/api/mensagens/ponte/carteiros/testar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_mensagens")
@_api
def mensagens_api_ponte_carteiro_testar():
    """Manda um envio "teste" ao Apps Script e mostra a resposta — sem postar no grupo."""
    from . import carteiro
    cid = _carteiro_id(_corpo())
    with db.conexao() as conn:
        rota = next((r for r in armazem.carteiros(conn) if r["id"] == cid), None)
    if rota is None:
        raise ValueError("carteiro não encontrado")
    mensagens, resumo = carteiro.testar(rota)
    return jsonify({"ok": True, "resumo": resumo, "mensagens": mensagens})
