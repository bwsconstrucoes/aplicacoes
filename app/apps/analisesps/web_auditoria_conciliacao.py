# -*- coding: utf-8 -*-
"""
As telas da AUDITORIA DE CONCILIAÇÃO (22/12/2026) — Conciliação › Auditoria.

Três níveis: a grade de todas as contas × meses; a conta, mês a mês; e o mês,
dia a dia e lançamento a lançamento. A regra de negócio mora em
`auditoria_conciliacao`; o trabalho longo, na fila (`auditoria_conciliacao_fila`).

Os nomes de rota começam com `conciliacao_`, e é isso que dá a eles a mesma
permissão da tela da Conciliação (`auth.TELA_POR_PREFIXO`) — decisão do dono
na especificação: "mesmo perfil que hoje acessa a Conciliação". Consultar é de
qualquer perfil que entra na Conciliação; tudo que muda algo é de Operador.
"""
from __future__ import annotations

import datetime as dt
import logging

from flask import Response, jsonify, redirect, render_template, request, url_for

from . import auth
from .auth import exige_consulta, exige_operador
from .web import bp

logger = logging.getLogger("analisesps.auditoria_conciliacao")


def _base(**extra) -> dict:
    return dict(aba="conciliacao", pode_operar=auth.pode_operar(),
                perfil=auth.ROTULOS.get(auth.perfil_atual(), ""),
                nome=auth.nome_atual(), **extra)


def _mes_do_texto(texto: str) -> dt.date | None:
    try:
        ano, mes = str(texto or "").split("-")[:2]
        return dt.date(int(ano), int(mes), 1)
    except (ValueError, TypeError):
        return None


def _conta_id() -> int:
    try:
        return int(request.values.get("conta_id") or 0)
    except ValueError:
        return 0


@bp.route("/conciliacao/auditoria")
@exige_consulta
def conciliacao_auditoria():
    from . import auditoria_conciliacao as aud
    from . import auditoria_conciliacao_fila as fila
    if not aud.pronto():
        return render_template("analisesps_conciliacao_auditoria.html", **_base(
            pronto=False))
    if not any(c["configurada"] for c in aud.contas()):
        aud.semear(auth.nome_atual())
    fila.acordar()
    return render_template("analisesps_conciliacao_auditoria.html", **_base(
        pronto=True, visao=aud.visao_geral(), contas=aud.contas(),
        tarefas=fila.estado(), rotulos=fila.ROTULOS, situacoes=aud.SITUACOES_DO_MES,
        pasta_raiz=aud.PASTA_RAIZ))


@bp.route("/conciliacao/auditoria/conta")
@exige_consulta
def conciliacao_auditoria_conta():
    from . import auditoria_conciliacao as aud
    from . import auditoria_conciliacao_fila as fila
    from .formatos import para_data
    if not aud.pronto():
        return redirect(url_for("analisesps.conciliacao_auditoria"))
    cad = aud.conta(_conta_id())
    if not cad:
        return redirect(url_for("analisesps.conciliacao_auditoria"))
    fila.acordar()
    meses = aud.meses_da_conta(cad["id"])
    analisados = [m for m in meses if m["situacao"] not in ("antes",)]
    # Onde a diferença nasceu: os meses de maior variação, em valor absoluto.
    nasceu = sorted([m for m in meses if m["variacao"]],
                    key=lambda m: -abs(m["variacao"]))[:12]
    abertura = None
    primeiro = next((m for m in meses if m["variacao"] is not None), None)
    if primeiro is not None:
        abertura = {"mes": primeiro["mes"],
                    "valor": primeiro["diferenca"] - primeiro["variacao"]}
    # O SALDO DE ABERTURA (o dono, 22/12/2026: "será necessário, porque não
    # teremos os dados desde o nascimento"): o saldo do banco no fim do dia
    # ANTERIOR ao início da auditoria. É uma âncora como as outras, com a data
    # já sugerida.
    inicio = cad.get("auditar_desde") or (meses[0]["mes"] if meses else None)
    abertura_sugerida = (inicio - dt.timedelta(days=1)) if inicio else None
    periodo = None
    de, ate = para_data(request.args.get("de") or ""), para_data(request.args.get("ate") or "")
    if de and ate and de <= ate:
        periodo = aud.saldo_do_periodo(cad["id"], de, ate)
    return render_template("analisesps_conciliacao_auditoria_conta.html", **_base(
        conta=cad, meses=meses, analisados=analisados, nasceu=nasceu, abertura=abertura,
        arquivos=aud.arquivos(cad["id"]), leituras=aud.leituras(cad["id"]),
        ancoras=aud.ancoras(cad["id"]), baixar=aud.extratos_a_baixar(cad["id"]),
        indisponiveis=aud.indisponiveis(cad["id"]), tarefas=fila.estado(cad["id"], 6),
        rotulos=fila.ROTULOS, situacoes=aud.SITUACOES_DO_MES, periodo=periodo,
        pasta_raiz=aud.PASTA_RAIZ, abertura_sugerida=abertura_sugerida))


@bp.route("/conciliacao/auditoria/mes")
@exige_consulta
def conciliacao_auditoria_mes():
    from . import auditoria_conciliacao as aud
    if not aud.pronto():
        return redirect(url_for("analisesps.conciliacao_auditoria"))
    cad = aud.conta(_conta_id())
    mes = _mes_do_texto(request.args.get("mes"))
    if not cad or not mes:
        return redirect(url_for("analisesps.conciliacao_auditoria"))
    linha = next((m for m in aud.meses_da_conta(cad["id"]) if m["mes"] == mes), None)
    dias = aud.dias_da_conta(cad["id"], mes, aud.fim_do_mes(mes))
    filtro = request.args.get("causa") or ""
    pend = aud.pendencias_do_mes(cad["id"], mes)
    causas = sorted({p["causa"] for p in pend})
    if filtro:
        pend = [p for p in pend if p["causa"] == filtro]
    anterior = (mes - dt.timedelta(days=1)).replace(day=1)
    seguinte = aud.fim_do_mes(mes) + dt.timedelta(days=1)
    return render_template("analisesps_conciliacao_auditoria_mes.html", **_base(
        conta=cad, mes=mes, linha=linha, dias=dias, pendencias=pend, causas=causas,
        filtro=filtro, casamentos=aud.casamentos_do_mes(cad["id"], mes),
        situacoes=aud.SITUACOES_DO_MES, situacoes_pend=aud.SITUACOES_DA_PENDENCIA,
        anterior=anterior, seguinte=seguinte,
        todos_os_dias=request.args.get("dias") == "todos"))


@bp.route("/conciliacao/auditoria/tarefas")
@exige_consulta
def conciliacao_auditoria_tarefas():
    from . import auditoria_conciliacao_fila as fila
    fila.acordar()
    tarefas = fila.estado(_conta_id() or None)
    return jsonify({"ok": True, "tarefas": [
        {"id": t["id"], "tipo": fila.ROTULOS.get(t["tipo"], t["tipo"]), "conta": t["conta"],
         "situacao": t["situacao"], "progresso": t["progresso"], "erro": t["erro"]}
        for t in tarefas]})


@bp.route("/conciliacao/auditoria/pedir", methods=["POST"])
@exige_operador
def conciliacao_auditoria_pedir():
    """Reler pasta, Reler OMIE (de um período) ou Reanalisar — vai para a fila."""
    from . import auditoria_conciliacao as aud
    from . import auditoria_conciliacao_fila as fila
    dados = request.get_json(silent=True) or request.form
    tipo = str(dados.get("tipo") or "")
    if tipo not in fila.ROTULOS:
        return jsonify({"ok": False, "erro": "Pedido desconhecido."}), 400
    ids = []
    if str(dados.get("conta_id") or "") == "todas":
        ids = [c["id"] for c in aud.contas(so_ativas=True)]
    else:
        try:
            ids = [int(dados.get("conta_id") or 0)]
        except ValueError:
            ids = []
    ids = [i for i in ids if aud.conta(i)]
    if not ids:
        return jsonify({"ok": False, "erro": "Escolha a conta."}), 400
    parametros = {}
    if tipo == "omie":
        if dados.get("de"):
            parametros["de"] = str(dados.get("de"))
        if dados.get("ate"):
            parametros["ate"] = str(dados.get("ate"))
        sem_codigo = [aud.conta(i)["nome"] for i in ids
                      if not aud.conta(i).get("omie_conta_corrente")]
        if sem_codigo:
            return jsonify({"ok": False, "erro": (
                "Sem o código da conta corrente no OMIE: " + ", ".join(sem_codigo) +
                ". Ele se põe em Conciliação › Contas.")}), 400
    for i in ids:
        fila.pedir(tipo, i, auth.nome_atual(), parametros)
    return jsonify({"ok": True, "pedidos": len(ids)})


@bp.route("/conciliacao/auditoria/configurar", methods=["POST"])
@exige_operador
def conciliacao_auditoria_configurar():
    from . import auditoria_conciliacao as aud
    dados = request.get_json(silent=True) or request.form
    cid = _conta_id() or int(dados.get("conta_id") or 0)
    if not aud.conta(cid):
        return jsonify({"ok": False, "erro": "Conta não encontrada."}), 404
    aud.gravar_conta(cid, dict(dados), auth.nome_atual())
    return jsonify({"ok": True})


@bp.route("/conciliacao/auditoria/ancora", methods=["POST"])
@exige_operador
def conciliacao_auditoria_ancora():
    from decimal import Decimal
    from . import auditoria_conciliacao as aud
    from .conciliacao_comparar import numero_br
    from .formatos import para_data
    dados = request.get_json(silent=True) or request.form
    cid = int(dados.get("conta_id") or 0)
    if not aud.conta(cid):
        return jsonify({"ok": False, "erro": "Conta não encontrada."}), 404
    if dados.get("apagar"):
        aud.apagar_ancora(int(dados.get("apagar")), cid)
        return jsonify({"ok": True})
    data = para_data(str(dados.get("data") or ""))
    try:
        saldo = Decimal(numero_br(str(dados.get("saldo") or ""))).quantize(Decimal("0.01"))
    except Exception:  # noqa: BLE001
        saldo = None
    if not data or saldo is None:
        return jsonify({"ok": False, "erro": "Informe a data e o saldo do fim do dia."}), 400
    aud.gravar_ancora(cid, data, saldo, str(dados.get("origem") or ""), auth.nome_atual())
    return jsonify({"ok": True})


@bp.route("/conciliacao/auditoria/indisponivel", methods=["POST"])
@exige_operador
def conciliacao_auditoria_indisponivel():
    from . import auditoria_conciliacao as aud
    dados = request.get_json(silent=True) or request.form
    cid = int(dados.get("conta_id") or 0)
    mes = _mes_do_texto(dados.get("mes"))
    if not aud.conta(cid) or not mes:
        return jsonify({"ok": False, "erro": "Conta ou mês inválido."}), 400
    aud.marcar_indisponivel(cid, mes, str(dados.get("motivo") or "").strip(), auth.nome_atual())
    return jsonify({"ok": True})


@bp.route("/conciliacao/auditoria/arquivo", methods=["POST"])
@exige_operador
def conciliacao_auditoria_arquivo():
    """O OFX solto direto na tela — lido e guardado como os da pasta."""
    from . import auditoria_conciliacao as aud
    from . import auditoria_conciliacao_fila as fila
    cid = _conta_id()
    arquivo = request.files.get("arquivo")
    if not aud.conta(cid) or not arquivo or not arquivo.filename:
        return jsonify({"ok": False, "erro": "Escolha a conta e o arquivo."}), 400
    conteudo = arquivo.read(12 * 1024 * 1024 + 1)
    if len(conteudo) > 12 * 1024 * 1024:
        return jsonify({"ok": False, "erro": "Arquivo maior que 12 MB."}), 400
    r = aud.receber_arquivo(cid, arquivo.filename, conteudo, auth.nome_atual())
    fila.pedir("analise", cid, auth.nome_atual())
    return jsonify({"ok": r["situacao"] == "lido", "situacao": r["situacao"],
                    "novo": r["novo"], "avisos": r.get("avisos") or [],
                    "erro": "" if r["situacao"] == "lido" else
                    "; ".join(r.get("avisos") or []) or "Arquivo já lido."})


@bp.route("/conciliacao/auditoria/decidir", methods=["POST"])
@exige_operador
def conciliacao_auditoria_decidir():
    """Confirmar ou rejeitar sugestão, casar à mão, desfazer, marcar pendência."""
    from . import auditoria_conciliacao as aud
    dados = request.get_json(silent=True) or {}
    cid = int(dados.get("conta_id") or 0)
    if not aud.conta(cid):
        return jsonify({"ok": False, "erro": "Conta não encontrada."}), 404
    acao = dados.get("acao")
    quem = auth.nome_atual()
    try:
        if acao in ("confirmar", "rejeitar"):
            aud.decidir_sugestao(int(dados.get("casamento_id") or 0), cid, acao == "confirmar", quem)
        elif acao == "casar":
            r = aud.casar_a_mao(cid, list(dados.get("banco") or []), list(dados.get("omie") or []), quem)
            return jsonify({"ok": True, "diferenca": str(r["diferenca"])})
        elif acao == "desfazer":
            aud.desfazer_casamento(int(dados.get("casamento_id") or 0), cid)
        elif acao == "pendencia":
            aud.marcar_pendencia(int(dados.get("pendencia_id") or 0), cid,
                                 str(dados.get("situacao") or ""),
                                 str(dados.get("observacao") or ""),
                                 str(dados.get("responsavel") or ""), quem)
        else:
            return jsonify({"ok": False, "erro": "Ação desconhecida."}), 400
    except ValueError as e:
        return jsonify({"ok": False, "erro": str(e)}), 400
    return jsonify({"ok": True})


@bp.route("/conciliacao/auditoria/exportar")
@exige_consulta
def conciliacao_auditoria_exportar():
    from . import auditoria_conciliacao as aud
    from . import auditoria_conciliacao_excel as excel
    if not aud.pronto():
        return redirect(url_for("analisesps.conciliacao_auditoria"))
    cid = _conta_id()
    ids = [cid] if cid and aud.conta(cid) else [c["id"] for c in aud.contas(so_ativas=True)]
    conteudo = excel.planilha(ids)
    nome = ("auditoria_conciliacao" + (f"_{aud.conta(cid)['nome']}" if cid else "_todas")
            ).replace(" ", "_") + f"_{dt.date.today():%Y-%m-%d}.xlsx"
    return Response(conteudo, mimetype=(
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        headers={"Content-Disposition": f'attachment; filename="{nome}"'})


@bp.route("/conciliacao/auditoria/leitura")
@exige_consulta
def conciliacao_auditoria_leitura():
    """A resposta crua do OMIE de uma leitura guardada, para conferir."""
    import json
    from .db import consultar_um
    try:
        leitura_id = int(request.args.get("leitura_id") or 0)
    except ValueError:
        leitura_id = 0
    linha = consultar_um(
        "SELECT resposta, conta_id, de, ate FROM analisesps.auditoria_omie_leitura "
        " WHERE id = ?", (leitura_id,))
    if not linha:
        return jsonify({"ok": False, "erro": "não encontrado"}), 404
    resposta = linha[0] if not isinstance(linha[0], str) else json.loads(linha[0])
    return Response(json.dumps(resposta, ensure_ascii=False, indent=1, default=str),
                    mimetype="application/json",
                    headers={"Content-Disposition":
                             f'attachment; filename="omie_{linha[1]}_{linha[2]}_{linha[3]}.json"'})
