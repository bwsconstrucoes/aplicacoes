# ============================================================================
# ERP — core/titulos/lista_extras.py
# As colunas que a lista de títulos ganhou para ficar como a tela de
# Solicitações do Análise de SPs (16/12/2026).
#
# O dono: *"eu gostaria que o ERP fosse adaptado para o que já estamos
# habituados. A princípio as telas de Solicitações e Lote são as principais."*
#
# A tela antiga tinha forma de pagamento, conta corrente, data de pagamento,
# CPF/CNPJ, nota, responsável, projeto e o selo de "está no lote" (azul se é o
# meu, âmbar se é de outra pessoa — evita pagar duas vezes). A lista do ERP
# tinha dez colunas fixas e nenhuma dessas.
#
# CUSTO: tudo por PÁGINA, em quatro consultas (usuários, projetos, pagamentos,
# lotes) — nunca uma por título. Nada sai do banco do ERP.
# ============================================================================
from __future__ import annotations

from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.apps.erp.db.models.cadastros import ContaBancaria, Obra, Projeto, Usuario
from app.apps.erp.db.models.financeiro import Lote, LoteItem, Pagamento


def extras(s: Session, titulos: list, usuario: Optional[Usuario]) -> dict[int, dict[str, Any]]:
    """{titulo_id: {forma, cpf_cnpj, solicitante, projeto, nf, pago_em,
    conta, agendamento, lote}} para os títulos de UMA página."""
    if not titulos:
        return {}
    parcela_titulo = {p.id: t.id for t in titulos for p in t.parcelas}
    pids = list(parcela_titulo) or [0]

    solicitantes = {u.id: u.nome for u in s.scalars(select(Usuario).where(
        Usuario.id.in_({t.solicitante_id for t in titulos if t.solicitante_id} or {0})))}

    obra_projeto = {}
    for t in titulos:
        for r in t.rateios:
            if r.obra is not None and r.obra.projeto_id:
                obra_projeto[r.obra_id] = r.obra.projeto_id
    projetos = {p.id: p.codigo for p in s.scalars(select(Projeto).where(
        Projeto.id.in_(set(obra_projeto.values()) or {0})))}

    contas = {c.id: c.descricao for c in s.scalars(select(ContaBancaria))}

    pagos: dict[int, list[Pagamento]] = {}
    for pg in s.scalars(select(Pagamento).where(Pagamento.parcela_id.in_(pids),
                                                Pagamento.estorna_pagamento_id.is_(None))):
        pagos.setdefault(parcela_titulo[pg.parcela_id], []).append(pg)

    # A mesma SP pode estar no lote de mais de uma pessoa (como no Análise de
    # SPs): vale o MEU lote se ela estiver nele, e "outros" diz de quem mais é.
    lotes: dict[int, dict[str, Any]] = {}
    for it, lote, dono in s.execute(
            select(LoteItem, Lote, Usuario.nome).join(Lote, Lote.id == LoteItem.lote_id)
            .join(Usuario, Usuario.id == Lote.criado_por)
            .where(LoteItem.parcela_id.in_(pids), Lote.status == "ABERTO")):
        tid = parcela_titulo[it.parcela_id]
        meu = bool(usuario and lote.criado_por == usuario.id)
        atual = lotes.get(tid)
        if atual is None or (meu and not atual["meu"]):
            outros = atual["outros"] if atual else []
            if atual and not atual["meu"]:
                outros = outros + [atual["dono"]]
            atual = lotes[tid] = {
                "id": lote.id, "nome": lote.nome, "meu": meu, "dono": dono, "outros": outros,
                "conta": contas.get(lote.conta_bancaria_id, "") if lote.conta_bancaria_id else "",
            }
        elif not meu and dono not in atual["outros"] and dono != atual["dono"]:
            atual["outros"].append(dono)

    saida = {}
    for t in titulos:
        pgs = sorted(pagos.get(t.id, []), key=lambda p: p.data_pagamento)
        lote = lotes.get(t.id)
        # A CONTA: a que pagou, se já foi pago; senão a do lote em que está;
        # senão a da OBRA (é a regra da agenda de Pagamentos: "a conta vem da
        # obra"). Rateio entre obras de contas diferentes mostra as duas.
        da_obra = sorted({contas.get(r.obra.conta_bancaria_id, "") for r in t.rateios
                          if r.obra is not None and r.obra.conta_bancaria_id} - {""})
        conta = (contas.get(pgs[-1].conta_bancaria_id, "") if pgs
                 else (lote or {}).get("conta", "") or " + ".join(da_obra))
        status_parc = {p.status.value for p in t.parcelas}
        saida[t.id] = {
            "forma": t.forma_pagamento.value if t.forma_pagamento else "",
            "cpf_cnpj": t.fornecedor.cnpj_cpf if t.fornecedor else "",
            "solicitante": solicitantes.get(t.solicitante_id, ""),
            "projeto": " + ".join(sorted({projetos[obra_projeto[r.obra_id]]
                                          for r in t.rateios
                                          if obra_projeto.get(r.obra_id) in projetos})),
            "nf": ", ".join(t.notas_fiscais or []),
            "pago_em": pgs[-1].data_pagamento.isoformat() if pgs else None,
            "conta": conta,
            # AGENDADA vence ABERTA: basta uma parcela agendada para a SP
            # aparecer como agendada (as outras ficam na ficha).
            "agendamento": ("AGENDADA" if "AGENDADA" in status_parc else
                            "ABERTA" if "ABERTA" in status_parc else
                            "PAGA" if "PAGA" in status_parc else ""),
            "lote": lote,
        }
    return saida
