# -*- coding: utf-8 -*-
"""
O AGENTE APROVA O AJUSTE CRÍVEL (01/12/2026, feito pelo chat do DP a pedido do dono).

O dono: *"os ajustes críveis a gente pode deixar já pelo agente e marcar que o
agente fez (…) Eles são críveis, já atende todas as regras (…) por mim tá ok."*

A regra de "crível" é a de 28/10/2026 (`credibilidade.py`), sem mudança: nada
pede atenção (foto, área, obra, escala longe, folga, pedido tardio, muitos
ajustes, negado recente) e há um sinal forte a favor — uma batida só faltando
num dia com as outras batidas, ou o pedido feito por outra pessoa (o
administrativo da obra, o responsável, a gestão) — e a hora casa com a escala.

O que o agente faz com ele: aprova TODAS as etapas que faltam (encarregado e
DP), assinando como "Agente (ajuste crível)", e anota no Diário do agente do
ERP (`dp_agente_acoes`) com os motivos — é lá que alguém marca ✔/✘. NÃO mexe
na batida: aprova o PEDIDO, e o pedido aprovado é o que o espelho já lê.

Quem dispara: o relógio do ERP, de hora em hora nos dias úteis, fora das
batidas (`agente_dp.tique_do_relogio`). Liga e desliga na tela do agente
(rotina "ajuste_crivel"). Mês fechado não se mexe (`decidir` recusa).
"""
from __future__ import annotations

import json
import logging

from sqlalchemy.engine import Connection

from .. import db
from . import credibilidade, ocorrencias, validacoes

logger = logging.getLogger("ponto.agente_ajustes")

NOME = "Agente (ajuste crível)"


def criveis(conn: Connection) -> list[dict]:
    """Os pedidos de ajuste esperando decisão que a regra marca como CRÍVEL."""
    quem = ocorrencias.Quem(nome=NOME, supervisor=True, dp=True, obras=None)
    fila = validacoes.listar(conn, quem, tipos=["AJUSTE_BATIDA"])
    return [i for i in fila["itens"]
            if i.get("categoria") == "PEDIDO" and i.get("tipo") == "AJUSTE_BATIDA"
            and (i.get("credibilidade") or {}).get("nivel") == credibilidade.CRIVEL]


def aprovar_criveis(conn: Connection, *, so_sugerir: bool = False) -> dict:
    """Aprova cada crível (todas as etapas). Um pedido que falhar não para os outros."""
    quem = ocorrencias.Quem(nome=NOME, supervisor=True, dp=True, obras=None)
    feito = {"aprovados": 0, "sugeridos": 0, "falharam": 0, "itens": []}
    for i in criveis(conn):
        motivos = (i.get("credibilidade") or {}).get("a_favor") or []
        if so_sugerir:
            feito["sugeridos"] += 1
            _diario(conn, "SUGERIU_AJUSTE", i, motivos)
            continue
        try:
            with conn.begin_nested():
                for _ in range(3):              # encarregado → DP, no máximo
                    o = ocorrencias.decidir(conn, int(i["id"]), quem, aprovar=True)
                    if o.get("status") == "APROVADA":
                        break
            feito["aprovados"] += 1
            feito["itens"].append(int(i["id"]))
            _diario(conn, "APROVOU_AJUSTE", i, motivos)
        except Exception as e:                   # noqa: BLE001 — um pedido não para os outros
            feito["falharam"] += 1
            logger.warning("Ponto/agente: não aprovei o ajuste %s — %s", i.get("id"), e)
    if feito["aprovados"] or feito["falharam"]:
        logger.info("Ponto/agente: %d ajuste(s) crível(eis) aprovado(s), %d falharam",
                    feito["aprovados"], feito["falharam"])
    return feito


def _diario(conn: Connection, acao: str, i: dict, motivos: list[str]) -> None:
    """Anota no Diário do agente do ERP. Sem a tabela (migração 129), segue sem anotar."""
    if not db.um(conn, "SELECT to_regclass('public.dp_agente_acoes') IS NOT NULL AS ok").get("ok"):
        return
    verbo = "aprovei" if acao == "APROVOU_AJUSTE" else "eu aprovaria"
    texto = (f"Ajuste de batida de {i.get('pessoa') or '?'} em "
             f"{str(i.get('data') or '')[:10]} ({i.get('quando') or ''}): {verbo} — é crível: "
             + "; ".join(motivos))
    with conn.begin_nested():
        db.executar(conn, """
            INSERT INTO public.dp_agente_acoes (acao, texto, colaborador_id, detalhe)
            VALUES (:a, :t, :c, CAST(:d AS jsonb))""",
            a=acao, t=texto[:2000], c=i.get("colaborador_id"),
            d=json.dumps({"ocorrencia_id": i.get("id"), "motivos": motivos}, ensure_ascii=False))
