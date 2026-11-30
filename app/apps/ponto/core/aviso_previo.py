# -*- coding: utf-8 -*-
"""
O AVISO PRÉVIO TRABALHADO NO PONTO (30/11/2026). O dono: *"quando a gente dá o aviso de alguém, tem que optar por
redução de jornada, 2 horas, ou falta de 7 dias corridos ao final (…) a folha de ponto tem que saber interpretar a
pessoa que está com redução de jornada para não considerar as 2 horas que ela saiu mais cedo como falta parcial (…)
nem essas últimas 7 faltas"*.

A escolha já existia no pedido de desligamento do ERP (`dp_solicitacoes.dados.reducao_jornada`, preenchida pelo DP
no atendimento, e escrita no texto do aviso que a pessoa assina — CLT art. 488). O ponto passa a LER dali:

  DUAS_HORAS  em cada dia de trabalho do aviso (do dia seguinte ao aviso até o fim dos 30 dias), até 2 h abonadas:
              quem sai 2 h mais cedo não tem débito nem "saída antecipada". Quem trabalha o dia inteiro não ganha
              hora extra por isso (a redução é direito; o DP decide se paga).
  SETE_DIAS   os 7 últimos dias corridos do aviso trabalhado ficam abonados (não são falta).

Só o aviso TRABALHADO dado pela empresa (o pedido de demissão não tem redução — o DP deixa em branco). O fim do aviso
trabalhado é o dia do aviso + 30 (Súmula 380 do TST: o dia do aviso não conta), a mesma conta do ERP
(`dp_analise.datas_do_aviso`).
"""
from __future__ import annotations

import datetime as dt
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db

REDUCOES = ("DUAS_HORAS", "SETE_DIAS")
DUAS_HORAS_MIN = 120
ROTULO = {"DUAS_HORAS": "Aviso prévio — 2 horas a menos por dia (CLT art. 488)",
          "SETE_DIAS": "Aviso prévio — 7 dias corridos de folga no fim (CLT art. 488)"}
SUBTIPO = "AVISO_PREVIO"
DIAS_DO_AVISO_TRABALHADO = 30


def _tem_a_tabela(conn: Connection) -> bool:
    return db.um(conn, """SELECT 1 AS x FROM information_schema.tables
                           WHERE table_schema = 'public' AND table_name = 'dp_solicitacoes'""") is not None


def dos(conn: Connection, ids: list[int]) -> dict[int, dict]:
    """{colaborador_id: {"tipo", "inicio", "fim", "aviso"}} — o aviso trabalhado com redução de cada pessoa (o pedido
    de desligamento mais recente que não foi cancelado nem recusado). Sem a tabela do ERP, nada."""
    if not ids or not _tem_a_tabela(conn):
        return {}
    saida: dict[int, dict] = {}
    for l in db.todos(conn, """
            SELECT DISTINCT ON (colaborador_id) colaborador_id, dados->>'reducao_jornada' AS tipo,
                   dados->>'aviso_previo' AS aviso
              FROM public.dp_solicitacoes
             WHERE colaborador_id = ANY(:ids) AND tipo = 'DESLIGAMENTO'
               AND situacao NOT IN ('CANCELADA', 'RECUSADA')
               AND dados->>'forma_desligamento' = 'AVISO_TRABALHADO'
             ORDER BY colaborador_id, id DESC""", ids=[int(i) for i in ids]):
        info = periodo(l["tipo"], l["aviso"])
        if info:
            saida[int(l["colaborador_id"])] = info
    return saida


def periodo(tipo, aviso) -> Optional[dict]:
    """PURA. O período do aviso trabalhado com a redução, ou None (sem redução, ou data ilegível)."""
    tipo = str(tipo or "").upper()
    if tipo not in REDUCOES:
        return None
    try:
        data = aviso if isinstance(aviso, dt.date) else dt.date.fromisoformat(str(aviso)[:10])
    except ValueError:
        return None
    return {"tipo": tipo, "aviso": data, "inicio": data + dt.timedelta(days=1),
            "fim": data + dt.timedelta(days=DIAS_DO_AVISO_TRABALHADO)}


def abono_do_dia(info: Optional[dict], dia: dt.date, previsto: int) -> int:
    """PURA. Quantos minutos do dia a redução do aviso abona (0 fora do período ou em dia sem horário)."""
    if not info or not previsto or not (info["inicio"] <= dia <= info["fim"]):
        return 0
    if info["tipo"] == "DUAS_HORAS":
        return min(DUAS_HORAS_MIN, previsto)
    if dia > info["fim"] - dt.timedelta(days=7):            # os 7 últimos dias corridos
        return previsto
    return 0
