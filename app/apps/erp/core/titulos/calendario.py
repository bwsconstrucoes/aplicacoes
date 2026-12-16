# ============================================================================
# BWS ERP — core/titulos/calendario.py
#
# O CALENDÁRIO DO MÊS (16/12/2026), com o jeito do Análise de SPs. O dono: "a
# tela de calendário dá uma visão interessante ao que tá acontecendo".
#
# Uma grade do mês com o total de cada dia e da semana, e em cada dia as
# faixas por situação: vencido (vermelho), a vencer (laranja), agendado,
# pago (azul) e "outros" (cinza — ainda não aprovado). Três recortes:
#   - GERAL: tudo o que vence no mês, pela data de vencimento;
#   - PAGAR: só o que falta pagar, pela data de vencimento;
#   - PAGAS: o que foi pago no mês, pela data em que SAIU do banco — que é a
#     data que importa para o caixa, não a do vencimento.
#
# Custo: duas consultas (parcelas do mês, pagamentos do mês), mais os
# feriados do ponto quando ele existe. Nenhuma ida à internet.
# ============================================================================
from __future__ import annotations

import calendar
import logging
from datetime import date, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.apps.erp.db.models.financeiro import (
    EspecieTitulo, Pagamento, Parcela, StatusParcela, StatusTitulo, Titulo,
)

logger = logging.getLogger(__name__)

RECORTES = ("geral", "pagar", "pagas")
# título que não é dívida de verdade (ou ainda não é, ou deixou de ser)
_FORA = (StatusTitulo.CANCELADO, StatusTitulo.ESTORNADO, StatusTitulo.DEVOLVIDO,
         StatusTitulo.RASCUNHO)
_LIBERADO = (StatusTitulo.APROVADO, StatusTitulo.PAGO_PARCIAL, StatusTitulo.PAGO)
ROTULOS = {"vencido": "Vencido", "a_vencer": "A vencer", "agendado": "Agendado",
           "pago": "Pago", "outros": "Não aprovado"}


def _situacao(p: Parcela, hoje: date) -> str:
    if p.status == StatusParcela.PAGA:
        return "pago"
    if p.titulo.status not in _LIBERADO:
        return "outros"
    if p.vencimento < hoje:
        return "vencido"
    if p.status == StatusParcela.AGENDADA:
        return "agendado"
    return "a_vencer"


def _feriados(ano: int) -> dict[str, str]:
    saida: dict[str, str] = {}
    try:
        from app.apps.analisesps.agenda import feriados_nacionais
        saida.update({d.isoformat(): "Feriado nacional" for d in feriados_nacionais(ano)})
    except Exception as e:  # noqa: BLE001 — feriado é enfeite; a tela abre sem ele
        logger.info("Calendário: feriados nacionais indisponíveis (%s)", e)
    try:
        from app.apps.analisesps.agenda import feriados_do_ponto
        saida.update({d.isoformat() if hasattr(d, "isoformat") else str(d): nome
                      for d, nome in feriados_do_ponto().items()})
    except Exception as e:  # noqa: BLE001
        logger.info("Calendário: feriados do ponto indisponíveis (%s)", e)
    return saida


def _item(p: Parcela, situacao: str, quando: date, valor: Decimal) -> dict[str, Any]:
    t = p.titulo
    obras = sorted({r.obra.codigo for r in t.rateios if r.obra is not None})
    return {"titulo_id": t.id, "numero_sp": t.numero_sp,
            "credor": t.fornecedor.razao_social if t.fornecedor else "",
            "descricao": t.descricao, "obra": ", ".join(obras),
            "vencimento": p.vencimento.isoformat(), "data": quando.isoformat(),
            "valor": float(valor), "situacao": situacao}


def montar(s: Session, ano: int, mes: int, recorte: str = "geral",
           hoje: date | None = None) -> dict[str, Any]:
    hoje = hoje or date.today()
    if recorte not in RECORTES:
        recorte = "geral"
    inicio = date(ano, mes, 1)
    fim = date(ano, mes, calendar.monthrange(ano, mes)[1])
    carregar = (selectinload(Parcela.titulo).selectinload(Titulo.fornecedor),
                selectinload(Parcela.titulo).selectinload(Titulo.rateios))

    itens: list[dict[str, Any]] = []
    if recorte == "pagas":
        pgs = s.scalars(select(Pagamento).where(
            Pagamento.data_pagamento.between(inicio, fim),
            Pagamento.estorna_pagamento_id.is_(None))
            .options(selectinload(Pagamento.parcela).selectinload(Parcela.titulo)
                     .selectinload(Titulo.fornecedor),
                     selectinload(Pagamento.parcela).selectinload(Parcela.titulo)
                     .selectinload(Titulo.rateios))).all()
        for pg in pgs:
            if pg.parcela.titulo.especie != EspecieTitulo.PAGAR:
                continue
            itens.append(_item(pg.parcela, "pago", pg.data_pagamento, Decimal(pg.valor_pago)))
    else:
        stmt = (select(Parcela).join(Titulo, Parcela.titulo_id == Titulo.id).where(
            Parcela.vencimento.between(inicio, fim),
            Parcela.status != StatusParcela.CANCELADA,
            Titulo.especie == EspecieTitulo.PAGAR,
            Titulo.status.not_in(_FORA)).options(*carregar))
        if recorte == "pagar":
            stmt = stmt.where(Parcela.status.in_([StatusParcela.ABERTA, StatusParcela.AGENDADA]))
        for p in s.scalars(stmt).all():
            itens.append(_item(p, _situacao(p, hoje), p.vencimento, Decimal(p.valor)))

    # a grade: da segunda da 1ª semana ao domingo da última
    comeco = inicio - timedelta(days=inicio.weekday())
    termino = fim + timedelta(days=6 - fim.weekday())
    por_dia: dict[str, dict[str, Any]] = {}
    for it in itens:
        d = por_dia.setdefault(it["data"], {"total": 0.0, "qtd": 0, "faixas": {}})
        d["total"] += it["valor"]
        d["qtd"] += 1
        f = d["faixas"].setdefault(it["situacao"], {"qtd": 0, "valor": 0.0})
        f["qtd"] += 1
        f["valor"] += it["valor"]

    feriados = _feriados(ano)
    semanas, dia = [], comeco
    while dia <= termino:
        dias = []
        for _ in range(7):
            chave = dia.isoformat()
            info = por_dia.get(chave, {"total": 0.0, "qtd": 0, "faixas": {}})
            dias.append({"data": chave, "do_mes": dia.month == mes, "hoje": dia == hoje,
                         "fim_de_semana": dia.weekday() >= 5,
                         "feriado": feriados.get(chave), **info})
            dia += timedelta(days=1)
        semanas.append({"dias": dias, "total": round(sum(x["total"] for x in dias if x["do_mes"]), 2)})

    def soma(sit):
        return round(sum(i["valor"] for i in itens if i["situacao"] == sit), 2)

    return {"ano": ano, "mes": mes, "recorte": recorte, "hoje": hoje.isoformat(),
            "semanas": semanas, "itens": sorted(itens, key=lambda i: (i["data"], -i["valor"])),
            "kpis": {"total": round(sum(i["valor"] for i in itens), 2), "quantidade": len(itens),
                     **{k: soma(k) for k in ROTULOS},
                     **{f"qtd_{k}": sum(1 for i in itens if i["situacao"] == k) for k in ROTULOS}},
            "rotulos": ROTULOS}
