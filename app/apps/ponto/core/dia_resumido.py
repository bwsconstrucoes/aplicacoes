# -*- coding: utf-8 -*-
"""
O DIA RESUMIDO, PARA O QUADRINHO DO CALENDÁRIO (01/12/2026). O dono, no calendário do fechamento: *"é simples de ser
visualizado as batidas do dia ao pousar o mouse sobre o dia? Assim não precisamos abrir o espelho toda vez"* — e,
vendo o exemplo, *"pode colocar a escala também"*.

É o dia do espelho em poucas linhas: as batidas (com o ajuste, a análise e a riscada), a escala, o trabalhado e o
resultado (extra com o percentual, falta parcial com o período e o provável esquecimento), a justificativa, o pedido
esperando ou negado e o alerta. Lido por pessoa, quando o mouse passa nela pela primeira vez — o calendário não engorda.
"""
from __future__ import annotations

import datetime as dt
from typing import Optional

from sqlalchemy.engine import Connection

from . import alertas, cadastros, espelho, fechamento, hora_extra

MAX_DIAS = 62
# o que a linha do resultado já diz não se repete como alerta
_ALERTAS_JA_DITOS = {"FALTA", "FALTA_PARCIAL", "ATRASO", "SAIDA_ANTECIPADA", "TRABALHO_EM_DESCANSO",
                     "TRABALHO_EM_FERIADO", "EXTRA_ACIMA_DE_2H"}


def _hm(m: int) -> str:
    m = int(m or 0)
    return f"{m // 60}:{m % 60:02d}"


def _escala(d: dict) -> str:
    previstas = [p["hora"] for p in d.get("previstas") or []]
    if len(previstas) >= 2:
        return " · ".join(f"{previstas[i]}–{previstas[i + 1]}" for i in range(0, len(previstas) - 1, 2))
    if d.get("feriado"):
        return "feriado — sem horário"
    return "folga — sem horário"


def resumir(d: dict, pct_extra: Optional[int] = None) -> dict:
    """PURA. O dia do espelho → {data, dia_semana, obra, feriado, escala, batidas, linhas}."""
    obra = d.get("obra_do_dia") or ""
    batidas = []
    for b in d.get("batidas") or []:
        tipo, dica = "", ""
        if b.get("desconsiderada"):
            tipo, dica = "risc", f"não conta: {b['desconsiderada']}"
        elif b.get("status") == "REJEITADA":
            tipo, dica = "risc", "rejeitada na conferência"
        elif b.get("status") == "AJUSTADA":
            tipo, dica = "aj", "incluída por ajuste aprovado"
        elif b.get("status") == "EM_ANALISE":
            tipo, dica = "an", "em análise"
        outra = b.get("obra") if b.get("obra") and b.get("obra") != obra else ""
        batidas.append({"hora": b.get("hora"), "tipo": tipo, "dica": dica, "obra": outra})
    linhas: list[dict] = []
    trab = d.get("trabalhado") or 0
    if d.get("situacao") == "ANTES_DO_PONTO":
        linhas.append({"texto": "antes do ponto valer para a pessoa", "cor": ""})
    f = fechamento.falta_do_dia(d)
    resultado = []
    if (d.get("extra") or 0) > 0:
        resultado.append({"texto": f"+{_hm(d['extra'])} extra" + (f" {pct_extra}%" if pct_extra else ""), "cor": "mais"})
    if (d.get("extra_negada") or 0) > 0:
        neg = d.get("he_negada") or {}
        resultado.append({"texto": f"hora extra negada: {_hm(d['extra_negada'])}"
                                   + (f" — {neg.get('motivo')}" if neg.get("motivo") else "")
                                   + (f" ({neg.get('por')})" if neg.get("por") else ""), "cor": ""})
    if f and f["tipo"] == "INTEGRAL":
        resultado.append({"texto": "Falta (dia inteiro)", "cor": "menos"})
    elif f and f["tipo"] == "PARCIAL":
        resultado.append({"texto": f"-{_hm(f['minutos'])} {f['rotulo'][0].lower()}{f['rotulo'][1:]}", "cor": "menos"})
    elif f:
        resultado.append({"texto": f"-{_hm(f['minutos'])} atraso ou saída antes da hora", "cor": "menos"})
    if trab or resultado:
        linhas.append({"texto": (f"Trabalhou {_hm(trab)}" if trab else ""), "cor": "", "resultado": resultado})
    elif d.get("situacao") == "DESCANSO" and not batidas:
        linhas.append({"texto": "Descanso", "cor": ""})
    if f and f.get("esquecida"):
        linhas.append({"texto": "⏱️ provável batida esquecida (número ímpar de batidas): conferir antes de descontar",
                       "cor": "atencao"})
    if d.get("ocorrencia"):
        linhas.append({"texto": f"🩺 {d['ocorrencia'].get('rotulo') or 'justificado'}", "cor": ""})
    for x in d.get("declaracoes") or []:
        linhas.append({"texto": f"📄 {x.get('rotulo')}", "cor": ""})
    if d.get("compensacao"):
        linhas.append({"texto": f"🔁 {d['compensacao'].get('rotulo')}", "cor": ""})
    for x in d.get("pendentes") or []:
        linhas.append({"texto": f"⏳ {x.get('rotulo')} esperando validação" + (f": {x['hora']}" if x.get("hora") else ""),
                       "cor": ""})
    for x in d.get("negados") or []:
        linhas.append({"texto": f"❌ {x.get('rotulo')} negado" + (f": {x['motivo']}" if x.get("motivo") else ""), "cor": ""})
    for a in d.get("alertas") or []:
        if a not in _ALERTAS_JA_DITOS and a in alertas.ROTULO:
            linhas.append({"texto": f"⚠️ {alertas.ROTULO[a]}", "cor": ""})
    return {"data": d["data"], "dia_semana": d.get("dia_semana"), "obra": obra, "feriado": d.get("feriado") or "",
            "escala": _escala(d), "batidas": batidas, "linhas": linhas}


def da_pessoa(conn: Connection, colaborador_id: int, de: dt.date, ate: dt.date) -> list[dict]:
    """Os dias resumidos da pessoa entre `de` e `ate` (no máximo MAX_DIAS): um espelho, as negativas e a regra
    da hora extra — três ou quatro idas ao banco para o período inteiro."""
    from . import negativas
    esp = espelho.montar(conn, colaborador_id, de, ate)
    negativas.nos_dias(conn, colaborador_id, esp["dias"])
    cfg = hora_extra.ler(conn)
    ufs: dict = {}
    saida = []
    for d in esp["dias"]:
        pct = None
        if (d.get("extra") or 0) > 0:
            obra = str(d.get("obra_do_dia") or "").upper() or None
            if obra not in ufs:
                o = cadastros.obra_por_codigo(conn, obra) if obra else None
                ufs[obra] = (o or {}).get("uf")
            feriado = None if d.get("feriado_compensado") else d.get("feriado")
            pct = hora_extra.percentual_do_dia(cfg, dt.date.fromisoformat(d["data"]), feriado, obra, ufs[obra])
        saida.append(resumir(d, pct))
    return saida


