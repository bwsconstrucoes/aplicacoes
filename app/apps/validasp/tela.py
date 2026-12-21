# -*- coding: utf-8 -*-
"""
A tela "Fila de validação", dentro do ERP (Administração) — pedido do dono em
21/12/2026: "eu quero limpar (…) vou poder visualizar elas? numa tela, numa
lista?". Até aqui a fila só se via pelo log do Render ou por um endereço com a
senha do validasp.

Entra no ERP do mesmo jeito que a tela de Mensagens: as rotas são penduradas no
BLUEPRINT DO ERP, herdando login, guarda de permissão e menu, com uma linha só
e protegida no fim de `erp/routes.py` — se este arquivo falhar, o ERP sobe sem
a aba.

Ação exigida: `configurar` (só Administrador), para ver e para limpar. Limpar
apaga registro sem volta, e a fila é coisa de administração, não da operação.
"""
from __future__ import annotations

import logging
import os

from flask import jsonify, render_template_string, request

from app.apps.erp import routes as R
from app.apps.erp.routes import bp, login_obrigatorio, permissao

from . import fila

logger = logging.getLogger("validasp.tela")

ABA = ("validasp_fila", "Fila de validação", "erp.validasp_pagina_fila")

BANCO_ATRASADO = ("A fila de validação ainda não está instalada no banco. Um administrador precisa "
                  "abrir Configurações e apertar “Aplicar atualizações do banco” (atualização 084).")


def _registrar_no_menu() -> None:
    admin = next((m for m in R.MODULOS if m["chave"] == "admin"), None)
    if admin is None or any(a[0] == ABA[0] for a in admin["abas"]):
        return
    admin["abas"].append(ABA)
    R._MODULO_DA_ABA[ABA[0]] = "admin"


_PASTA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates")


@bp.route("/erp/validasp/fila")
@login_obrigatorio
@permissao("configurar")
def validasp_pagina_fila():
    with open(os.path.join(_PASTA, "validasp_fila.html"), encoding="utf-8") as f:
        return render_template_string(f.read(), **R._contexto(ABA[0]))


@bp.route("/erp/api/validasp/fila")
@login_obrigatorio
@permissao("configurar")
def validasp_api_fila():
    if not fila.banco_disponivel():
        return jsonify({"ok": True, "banco_atrasado": True, "erro": BANCO_ATRASADO,
                        "disco": len(fila._disco_listar()), "itens": []})
    try:
        return jsonify({"ok": True, **fila.listar()})
    except Exception:  # noqa: BLE001
        logger.exception("ValidaSP: erro ao listar a fila")
        return jsonify({"ok": False, "erro": "erro interno; o detalhe está no log"}), 500


@bp.route("/erp/api/validasp/fila/limpar", methods=["POST"])
@login_obrigatorio
@permissao("configurar")
def validasp_api_fila_limpar():
    d = request.get_json(silent=True) or {}
    try:
        r = fila.limpar(incluir_pendentes=d.get("incluir_pendentes") is True)
    except Exception:  # noqa: BLE001
        logger.exception("ValidaSP: erro ao limpar a fila pela tela")
        return jsonify({"ok": False, "erro": "erro interno; o detalhe está no log"}), 500
    logger.warning("ValidaSP: fila limpa pela tela do ERP (incluir_pendentes=%s)",
                   d.get("incluir_pendentes") is True)
    return jsonify(r)


_registrar_no_menu()
