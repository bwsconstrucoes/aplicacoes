# ============================================================================
# ERP — core/cadastros/acerto_parceiro.py
# O extrato da conta de acerto com o parceiro (migração 149, 14/12/2026).
#
# A CONTA, EM UMA FRASE: o parceiro pagou contas da BWS do bolso dele; a BWS
# devolve depois. O que ele pagou SAI desta conta (é um pagamento como outro
# qualquer, com SP, fornecedor e obra). O que a BWS devolveu ENTRA nela (uma
# transferência da conta do banco para cá). O saldo negativo é quanto a BWS
# ainda deve a ele; zero é acerto feito.
#
# POR QUE UMA CONTA POR PARCEIRO, E NÃO POR OBRA: o dono disse que o parceiro
# pode pagar coisa de uma obra só ou de várias. A obra mora em cada lançamento
# (no rateio do título ou na própria movimentação), então o mesmo extrato dá o
# total por obra sem precisar de uma conta para cada uma.
#
# CUSTO: três consultas por abertura (pagamentos, movimentações, rateios dos
# títulos pagos). Nada sai do banco de dados; nada vai à internet.
# ============================================================================
from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.apps.erp.core.cadastros import contas as svc_contas
from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
from app.apps.erp.db.models.cadastros import ContaBancaria, Fornecedor, Obra
from app.apps.erp.db.models.financeiro import (Movimentacao, Pagamento,
                                               Parcela, Rateio, Titulo)

_ZERO = Decimal("0")
_CENT = Decimal("0.01")
SEM_OBRA = "Sem obra"


def _rotulo_obra(o: Obra | None) -> str:
    return f"{o.codigo} · {o.nome}" if o else SEM_OBRA


def extrato(s: Session, conta_id: int) -> dict[str, Any]:
    """Tudo o que passou pela conta de acerto, com o saldo corrido e por obra."""
    conta = s.get(ContaBancaria, conta_id)
    tipo = (svc_contas.tipos_das_contas(s).get(conta_id) or {})
    if conta is None or tipo.get("tipo") != svc_contas.TIPO_ACERTO:
        raise ErroNaoEncontrado("Conta de acerto não encontrada.")
    parceiro = (s.get(Fornecedor, tipo["parceiro_fornecedor_id"])
                if tipo.get("parceiro_fornecedor_id") else None)

    obras: dict[int, Obra] = {}

    def obra(oid):
        if oid and oid not in obras:
            obras[oid] = s.get(Obra, oid)
        return obras.get(oid) if oid else None

    linhas: list[dict[str, Any]] = []
    por_obra: dict[str, dict[str, Decimal]] = defaultdict(
        lambda: {"pago_pelo_parceiro": _ZERO, "devolvido": _ZERO})

    # 1) O que o parceiro pagou: pagamentos feitos "por" esta conta.
    pagos = s.execute(
        select(Pagamento, Parcela, Titulo, Fornecedor)
        .join(Parcela, Parcela.id == Pagamento.parcela_id)
        .join(Titulo, Titulo.id == Parcela.titulo_id)
        .join(Fornecedor, Fornecedor.id == Titulo.fornecedor_id, isouter=True)
        .where(Pagamento.conta_bancaria_id == conta_id,
               Pagamento.estorna_pagamento_id.is_(None))).all()
    titulos = {t.id for _, _, t, _ in pagos}
    rateios: dict[int, list[Rateio]] = defaultdict(list)
    if titulos:
        for r in s.scalars(select(Rateio).where(Rateio.titulo_id.in_(titulos))):
            rateios[r.titulo_id].append(r)

    for pg, parc, tit, forn in pagos:
        valor = Decimal(pg.valor_pago or 0)
        # O pagamento se reparte entre as obras na proporção do rateio.
        rs = rateios.get(tit.id) or []
        total_r = sum((Decimal(r.valor or 0) for r in rs), _ZERO)
        if total_r > 0:
            restante = valor
            for i, r in enumerate(rs):
                if i == len(rs) - 1:
                    parte = restante        # o último leva o centavo que sobrar
                else:
                    parte = (valor * Decimal(r.valor) / total_r).quantize(_CENT)
                    restante -= parte
                por_obra[_rotulo_obra(obra(r.obra_id))]["pago_pelo_parceiro"] += parte
        else:
            por_obra[SEM_OBRA]["pago_pelo_parceiro"] += valor
        nomes_obras = sorted({_rotulo_obra(obra(r.obra_id)) for r in rs}) or [SEM_OBRA]
        linhas.append({
            "data": pg.data_pagamento.isoformat(), "tipo": "PAGO_PELO_PARCEIRO",
            "descricao": f"{tit.numero_sp} · {tit.descricao}",
            "contraparte": (forn.nome_fantasia or forn.razao_social) if forn else "",
            "obra": ", ".join(nomes_obras),
            "titulo_id": tit.id, "valor": -valor})

    # 2) Movimentações: a devolução entra aqui; algo que saia daqui também conta.
    movs = s.scalars(select(Movimentacao).where(
        or_(Movimentacao.conta_origem_id == conta_id,
            Movimentacao.conta_destino_id == conta_id),
        Movimentacao.neutra.is_(False))).all()
    nomes_conta = {c.id: c.descricao for c in s.scalars(select(ContaBancaria))}
    for m in movs:
        entra = m.conta_destino_id == conta_id
        valor = Decimal(m.valor or 0)
        outra = m.conta_origem_id if entra else m.conta_destino_id
        rot = _rotulo_obra(obra(m.obra_id))
        if entra:
            por_obra[rot]["devolvido"] += valor
        else:
            por_obra[rot]["pago_pelo_parceiro"] += valor
        linhas.append({
            "data": m.data_movimento.isoformat(),
            "tipo": "DEVOLVIDO_AO_PARCEIRO" if entra else "SAIDA",
            "descricao": m.descricao or m.tipo,
            "contraparte": nomes_conta.get(outra, m.contraparte or ""),
            "obra": rot, "movimentacao_id": m.id,
            "valor": valor if entra else -valor})

    linhas.sort(key=lambda l: (l["data"], 0 if l["valor"] < 0 else 1))
    saldo = _ZERO
    for l in linhas:
        saldo += l["valor"]
        l["saldo"] = saldo
        l["valor"] = str(l["valor"])
        l["saldo"] = str(l["saldo"])

    pago = sum((v["pago_pelo_parceiro"] for v in por_obra.values()), _ZERO)
    devolvido = sum((v["devolvido"] for v in por_obra.values()), _ZERO)
    return {
        "conta": {"id": conta.id, "descricao": conta.descricao,
                  "parceiro": ((parceiro.nome_fantasia or parceiro.razao_social)
                               if parceiro else "")},
        "totais": {"pago_pelo_parceiro": str(pago), "devolvido": str(devolvido),
                   # positivo = a BWS ainda deve ao parceiro
                   "a_devolver": str(pago - devolvido)},
        "por_obra": sorted(
            [{"obra": k, "pago_pelo_parceiro": str(v["pago_pelo_parceiro"]),
              "devolvido": str(v["devolvido"]),
              "a_devolver": str(v["pago_pelo_parceiro"] - v["devolvido"])}
             for k, v in por_obra.items()],
            key=lambda x: -Decimal(x["pago_pelo_parceiro"])),
        "lancamentos": linhas,
    }
