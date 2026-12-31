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

⚑ 31/12/2026 — A JANELA DOS 7 DIAS TERMINA NO ÚLTIMO DIA, E A OPÇÃO QUE FALTA VIRA AVISO. O operador de IA do DP
achou rescisões com os 7 dias contados como FALTA — gente descontada sem dever. Duas brechas:
  1. a janela era contada pela DATA DO AVISO (os 7 últimos dos 30 dias). Na prática o DP grava como `ultimo_dia` o
     fim do aviso trabalhado, e a janela tem de ser os 7 dias corridos que TERMINAM nele (ex.: último dia 30/12 →
     24 a 30/12). Agora é assim; a data de saída (projeção do aviso) nunca entra na conta. Quando o `ultimo_dia`
     já foi gravado 7 dias antes do fim do aviso (a sugestão do ERP desde 30/11), a folga fica DEPOIS dele — fora
     do ponto —, e nada muda;
  2. a opção "a pessoa escolhe na hora" (ou em branco) não fazia nada, calada. O dono, no mesmo dia: *"em regra,
     são 7 dias"*. Então, sem a opção marcada, vale **7 dias** (presumida), e o dia abonado assim ganha o alerta
     AVISO_SEM_OPCAO — o DP confere no aviso assinado e marca a opção no pedido.
E o dia da janela em que a pessoa BATEU é julgado pelas batidas (as horas ficam), com o alerta
AVISO_TRABALHOU_NA_REDUCAO; folga compensatória que caia na janela não é consumida (alerta
AVISO_FOLGA_NA_REDUCAO); nas 2 horas, quem trabalhou a jornada cheia ganha AVISO_SEM_A_REDUCAO.
Nada é gravado: é calculado na hora, por cima das batidas, a partir do pedido. Mudou a opção, o último dia ou a
forma — ou cancelou o pedido —, o espelho muda junto.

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
          "SETE_DIAS": "Redução do aviso (7 dias) — CLT art. 488"}
SUBTIPO = "AVISO_PREVIO"
DIAS_DO_AVISO_TRABALHADO = 30
DIAS_DA_REDUCAO = 7
ALERTAS = {
    "AVISO_SEM_OPCAO": "Redução do aviso sem opção marcada no pedido — considerado 7 dias (a regra); confira no aviso assinado",
    "AVISO_TRABALHOU_NA_REDUCAO": "Bateu ponto num dos 7 dias da redução do aviso — confira",
    "AVISO_FOLGA_NA_REDUCAO": "Folga compensatória dentro dos 7 dias da redução do aviso — o DP decide o destino das horas",
    "AVISO_SEM_A_REDUCAO": "Trabalhou a jornada cheia no aviso com redução de 2 h — a redução não foi dada",
}


def _tem_a_tabela(conn: Connection) -> bool:
    return db.tem_tabela_em(conn, "public", "dp_solicitacoes")


def dos(conn: Connection, ids: list[int]) -> dict[int, dict]:
    """{colaborador_id: info} — o aviso trabalhado de cada pessoa (o pedido de desligamento mais recente que não foi
    cancelado nem recusado), com a opção da redução ou SEM ela. Sem a tabela do ERP, nada."""
    if not ids or not _tem_a_tabela(conn):
        return {}
    saida: dict[int, dict] = {}
    for l in db.todos(conn, """
            SELECT DISTINCT ON (s.colaborador_id) s.colaborador_id, s.numero,
                   s.dados->>'reducao_jornada' AS tipo, s.dados->>'aviso_previo' AS aviso,
                   COALESCE(NULLIF(s.dados->>'ultimo_dia', ''), CAST(c.ultimo_dia AS text)) AS ultimo
              FROM public.dp_solicitacoes s
              LEFT JOIN public.colaboradores c ON c.id = s.colaborador_id
             WHERE s.colaborador_id = ANY(:ids) AND s.tipo = 'DESLIGAMENTO'
               AND s.situacao NOT IN ('CANCELADA', 'RECUSADA')
               AND s.dados->>'forma_desligamento' = 'AVISO_TRABALHADO'
             ORDER BY s.colaborador_id, s.id DESC""", ids=[int(i) for i in ids]):
        info = periodo(l["tipo"], l["aviso"], l["ultimo"])
        if info:
            info["numero"] = l["numero"]
            saida[int(l["colaborador_id"])] = info
    return saida


def _data(v) -> Optional[dt.date]:
    if isinstance(v, dt.date):
        return v
    try:
        return dt.date.fromisoformat(str(v or "")[:10])
    except ValueError:
        return None


def periodo(tipo, aviso, ultimo=None) -> Optional[dict]:
    """PURA. O aviso trabalhado: o período (do dia seguinte ao aviso ao fim do trabalho) e a janela dos 7 dias.
    Sem a opção marcada (ESCOLHE ou em branco) vale 7 dias — a regra da empresa — com `presumida`. None sem data."""
    tipo = str(tipo or "").upper()
    presumida = tipo not in REDUCOES
    tipo = "SETE_DIAS" if presumida else tipo
    d_aviso, d_ultimo = _data(aviso), _data(ultimo)
    if not d_aviso and not d_ultimo:
        return None
    fim_do_aviso = d_aviso + dt.timedelta(days=DIAS_DO_AVISO_TRABALHADO) if d_aviso else d_ultimo
    fim_janela = d_ultimo or fim_do_aviso
    # o último dia gravado 7 dias antes do fim do aviso (a sugestão do ERP): a folga é DEPOIS dele, fora do ponto
    if d_aviso and d_ultimo and d_ultimo <= fim_do_aviso - dt.timedelta(days=DIAS_DA_REDUCAO):
        fim_janela = fim_do_aviso
    inicio = d_aviso + dt.timedelta(days=1) if d_aviso else fim_janela - dt.timedelta(days=DIAS_DO_AVISO_TRABALHADO - 1)
    return {"tipo": tipo, "presumida": presumida, "aviso": d_aviso, "ultimo": d_ultimo, "inicio": inicio,
            "fim": min(fim_janela, fim_do_aviso) if tipo == "DUAS_HORAS" and d_ultimo else fim_janela,
            "janela": (fim_janela - dt.timedelta(days=DIAS_DA_REDUCAO - 1), fim_janela)}


def na_janela(info: Optional[dict], dia: dt.date) -> bool:
    return bool(info) and info["janela"][0] <= dia <= info["janela"][1]


def abono_do_dia(info: Optional[dict], dia: dt.date, previsto: int, bateu: bool = False) -> int:
    """PURA. Quantos minutos do dia a redução do aviso abona (0 fora do período, em dia sem horário ou sem opção).
    Nos 7 dias, só o dia SEM batida: quem bateu tem o dia julgado pelas batidas."""
    if not info or not previsto:
        return 0
    if info["tipo"] == "DUAS_HORAS":
        return min(DUAS_HORAS_MIN, previsto) if info["inicio"] <= dia <= info["fim"] else 0
    return previsto if na_janela(info, dia) and not bateu else 0


def alerta_do_dia(info: Optional[dict], dia: dt.date, *, previsto: int, bateu: bool, falta: bool,
                  abonado_por: Optional[str], trabalhado: int) -> Optional[str]:
    """PURA. O alerta do aviso para o DP neste dia, ou None."""
    if not info or not previsto:
        return None
    if info["tipo"] == "SETE_DIAS" and na_janela(info, dia):
        if abonado_por == "COMPENSACAO":
            return "AVISO_FOLGA_NA_REDUCAO"
        if bateu:
            return "AVISO_TRABALHOU_NA_REDUCAO"
        if info.get("presumida"):
            return "AVISO_SEM_OPCAO"
    if info["tipo"] == "DUAS_HORAS" and info["inicio"] <= dia <= info["fim"] and bateu and trabalhado >= previsto:
        return "AVISO_SEM_A_REDUCAO"
    return None
