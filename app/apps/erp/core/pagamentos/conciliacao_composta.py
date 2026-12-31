# ============================================================================
# ERP — core/pagamentos/conciliacao_composta.py
# UMA LINHA DO EXTRATO, VÁRIOS LANÇAMENTOS NO ERP (18/12/2026)
#
# Os dois casos do dono, com as palavras dele:
#
#   *"Imagina que eu tinha 5 títulos financeiros que no normal seriam pagos
#   todos separados. Aí por algum motivo a gente atrasou, e quando foi pagar o
#   credor pediu para fazer um único pagamento (…) casar um único lançamento do
#   extrato com os 5 títulos financeiros pagos, e obviamente vai ter um juro,
#   vai ter que apropriar e distribuir esses juros proporcionalmente a cada um."*
#       → `pagar_agrupado`
#
#   *"Tem uma entrada de 1 milhão. 250 mil dela é uma entrada não contabilizada
#   e o restante dos 750 mil é uma receita de obra (…) No OMIE não tem como
#   resolver isso. Eu tenho que fazer 2 lançamentos. E isso conflita com o
#   extrato do banco (…) eu quero que o sistema nosso permita."*
#       → `dividir_linha`
#
# A REGRA QUE SEGURA AS DUAS: a soma do que se liga a uma linha nunca passa do
# valor dela, e as duas operações só gravam quando FECHAM a linha (soma igual
# ao que falta, ao centavo). Tudo numa transação: ou entra tudo, ou nada.
# A conta bancária fica travada enquanto isso (`_travar_contas`).
# ============================================================================
from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.core.pagamentos import conciliacao as C
from app.apps.erp.db.models.cadastros import Usuario
from app.apps.erp.db.models.financeiro import (
    Conciliacao, EspecieTitulo, Extrato, Parcela, StatusParcela, Titulo,
)

_CENT = Decimal("0.01")


def _linha(s: Session, extrato_id: int) -> Extrato:
    ex = s.get(Extrato, int(extrato_id))
    if ex is None:
        raise ErroValidacao("Lançamento do extrato não encontrado.")
    C._travar_contas(s, [ex.conta_bancaria_id])
    return ex


def _dec(v: Any, campo: str = "valor") -> Decimal:
    try:
        txt = str(v).strip()
        if "," in txt:
            txt = txt.replace(".", "").replace(",", ".")
        return Decimal(txt).quantize(_CENT)
    except Exception:
        raise ErroValidacao(f"{campo.capitalize()} inválido: {v!r}")


# ---------------------------------------------------------------------------
# Rateio dos juros — proporcional ao valor de cada parcela
# ---------------------------------------------------------------------------
def ratear(total: Decimal, pesos: list[Decimal]) -> list[Decimal]:
    """Divide `total` na proporção de `pesos`, ao centavo, sem sobrar nem faltar:
    o resto do arredondamento vai para a parcela de maior peso."""
    total = Decimal(total).quantize(_CENT)
    soma = sum(pesos, Decimal("0"))
    if not pesos or soma <= 0:
        return [Decimal("0.00")] * len(pesos)
    partes = [(total * p / soma).quantize(_CENT, rounding=ROUND_HALF_UP) for p in pesos]
    resto = total - sum(partes, Decimal("0"))
    if resto:
        maior = max(range(len(pesos)), key=lambda i: pesos[i])
        partes[maior] += resto
    return partes


def previa_agrupado(s: Session, extrato_id: int, parcela_ids: list[int]) -> dict[str, Any]:
    """O que `pagar_agrupado` faria — sem gravar. A tela mostra antes do clique."""
    ex = s.get(Extrato, int(extrato_id))
    if ex is None:
        raise ErroValidacao("Lançamento do extrato não encontrado.")
    parcelas = _parcelas_a_pagar(s, parcela_ids)
    falta = abs(C.falta_na_linha(s, ex))
    soma = sum((Decimal(p.valor) for p in parcelas), Decimal("0"))
    juros = (falta - soma).quantize(_CENT)
    rateio = ratear(juros, [Decimal(p.valor) for p in parcelas]) if juros > 0 else \
        [Decimal("0.00")] * len(parcelas)
    return {"linha": float(falta), "soma_titulos": float(soma), "juros": float(juros),
            "itens": [{"parcela_id": p.id, "titulo": p.titulo.numero_sp,
                       "credor": p.titulo.fornecedor.razao_social if p.titulo.fornecedor else "",
                       "valor": float(p.valor), "juros": float(j),
                       "vencimento": p.vencimento.isoformat() if p.vencimento else None}
                      for p, j in zip(parcelas, rateio)]}


def _parcelas_a_pagar(s: Session, parcela_ids: list[int]) -> list[Parcela]:
    ids = list(dict.fromkeys(int(i) for i in parcela_ids or []))
    if not ids:
        raise ErroValidacao("Escolha os títulos que esta linha pagou.")
    parcelas = list(s.scalars(select(Parcela).where(Parcela.id.in_(ids))
                              .options(selectinload(Parcela.titulo)
                                       .selectinload(Titulo.fornecedor))).all())
    if len(parcelas) != len(ids):
        raise ErroValidacao("Algum dos títulos escolhidos não existe mais. Atualize a tela.")
    for p in parcelas:
        if p.titulo.especie != EspecieTitulo.PAGAR:
            raise ErroValidacao(f"{p.titulo.numero_sp} é um título a receber — aqui só entram "
                                "títulos a pagar.")
        if p.status not in (StatusParcela.ABERTA, StatusParcela.AGENDADA):
            raise ErroValidacao(f"{p.titulo.numero_sp}: a parcela {p.numero} não está em aberto.")
    return sorted(parcelas, key=lambda p: (p.vencimento or date.max, p.id))


def pagar_agrupado(s: Session, extrato_id: int, parcela_ids: list[int],
                   usuario: Usuario, observacao: str = "") -> dict[str, Any]:
    """Baixa VÁRIOS títulos com UMA saída do extrato.

    Cada parcela é baixada pelo valor dela, na data e na conta da linha. Se a
    linha for MAIOR que a soma, a diferença é juros/multa por atraso: rateada
    na proporção do valor de cada título e lançada como juros (6.1.02) na obra
    de cada um — é o que o dono pediu, "distribuir proporcionalmente".
    Linha MENOR que a soma é recusada: desconto não se presume."""
    from app.apps.erp.core.pagamentos import service as svc
    from app.apps.erp.core.titulos import receber

    ex = _linha(s, extrato_id)
    falta = C.falta_na_linha(s, ex)
    if falta >= 0:
        raise ErroValidacao("Esta linha não é uma saída em aberto — pagar títulos exige "
                            "uma saída do extrato ainda não explicada.")
    alvo = abs(falta)
    parcelas = _parcelas_a_pagar(s, parcela_ids)
    soma = sum((Decimal(p.valor) for p in parcelas), Decimal("0"))
    juros = (alvo - soma).quantize(_CENT)
    if juros < 0:
        raise ErroValidacao(
            f"Os títulos somam {C._brl(soma)} e a linha tem {C._brl(alvo)}: a linha é MENOR. "
            "Desconto não é presumido — tire um título ou confira os valores.")
    rateio = ratear(juros, [Decimal(p.valor) for p in parcelas]) if juros > 0 else \
        [Decimal("0.00")] * len(parcelas)

    feitos = []
    with s.begin_nested():
        for p, j in zip(parcelas, rateio):
            pg = svc.registrar_pagamento(
                s, parcela_id=p.id, conta_bancaria_id=ex.conta_bancaria_id,
                data_pagamento=ex.data_lancamento, usuario=usuario)
            s.add(Conciliacao(pagamento_id=pg.id, extrato_id=ex.id, metodo="AGRUPADA",
                              conciliado_por=usuario.id))
            mov_id = None
            if j > 0:
                t = p.titulo
                rateios = sorted(t.rateios or [], key=lambda r: Decimal(r.valor), reverse=True)
                obra_id = rateios[0].obra_id if rateios else None
                if obra_id is None:
                    raise ErroValidacao(
                        f"{t.numero_sp} não tem obra: os juros dele ({C._brl(j)}) não têm centro "
                        "de custo. Acerte o rateio do título e tente de novo.")
                mov = receber.criar_movimentacao(s, {
                    "tipo": "JUROS_ATRASO", "valor": str(j),
                    "data_movimento": ex.data_lancamento.isoformat(),
                    "conta_origem_id": ex.conta_bancaria_id, "obra_id": obra_id,
                    "contraparte": t.fornecedor.razao_social if t.fornecedor else None,
                    "descricao": f"Juros/multa por atraso — SP {t.numero_sp} "
                                 f"(pagamento agrupado)",
                    "extrato_saida_id": ex.id}, usuario)
                mov_id = mov.id
            feitos.append({"titulo": p.titulo.numero_sp, "pagamento_id": pg.id,
                           "valor": float(p.valor), "juros": float(j),
                           "movimentacao_id": mov_id})
        s.flush()
        if C.falta_na_linha(s, ex) != 0:
            raise ErroValidacao("A conta não fechou ao centavo — nada foi gravado.")
    registrar_evento(s, "conciliacao", ex.id, "PAGAMENTO_AGRUPADO", {
        "extrato_id": ex.id, "valor_linha": str(alvo), "titulos": [f["titulo"] for f in feitos],
        "juros": str(juros), "observacao": observacao}, usuario.id)
    return {"titulos": feitos, "juros": float(juros), "linha": float(alvo)}


# ---------------------------------------------------------------------------
# Dividir uma linha entre lançamentos diferentes
# ---------------------------------------------------------------------------
def dividir_linha(s: Session, extrato_id: int, partes: list[dict[str, Any]],
                  usuario: Usuario, observacao: str = "") -> dict[str, Any]:
    """Explica UMA linha com vários lançamentos de naturezas diferentes.

    Cada parte é uma destas:
      · {"tipo": "RECEBIMENTO", "parcela_id", "valor"} — baixa uma parcela a
        receber (a receita da obra), com o valor que entrou para ela;
      · {"tipo": "PAGAMENTO", "pagamento_id"} — liga um pagamento/recebimento
        que já está registrado (o OMIE já baixou, por exemplo);
      · {"tipo": "MOVIMENTACAO", "mov_tipo", "valor", "obra_id"?, "descricao"?,
        "motivo"?, "contraparte"?} — uma movimentação nova (aporte, tarifa,
        empréstimo, recebimento indevido…);
      · {"tipo": "MOVIMENTACAO_EXISTENTE", "movimentacao_id"} — liga uma
        movimentação já lançada.
    A soma tem de ser exatamente o que falta na linha."""
    from app.apps.erp.core.titulos import receber
    from app.apps.erp.db.models.financeiro import Movimentacao

    ex = _linha(s, extrato_id)
    falta = C.falta_na_linha(s, ex)
    if falta == 0:
        raise ErroValidacao("Esta linha já está inteiramente explicada.")
    entrada = falta > 0
    if not partes:
        raise ErroValidacao("Diga em que partes a linha se divide.")

    feitos = []
    with s.begin_nested():
        for i, p in enumerate(partes, start=1):
            tipo = str(p.get("tipo") or "").upper()
            if tipo == "RECEBIMENTO":
                if not entrada:
                    raise ErroValidacao(f"Parte {i}: recebimento só cabe numa ENTRADA do extrato.")
                r = receber.registrar_recebimento(
                    s, parcela_id=int(p["parcela_id"]), conta_bancaria_id=ex.conta_bancaria_id,
                    data_recebimento=ex.data_lancamento, valor=_dec(p.get("valor"), "valor"),
                    usuario=usuario)
                s.add(Conciliacao(pagamento_id=r["pagamento_id"], extrato_id=ex.id,
                                  metodo="DIVIDIDA", conciliado_por=usuario.id))
                feitos.append({"tipo": tipo, "titulo": r["numero_sp"], "valor": r["valor"]})
            elif tipo == "PAGAMENTO":
                c = C.conciliar_manual(s, int(p["pagamento_id"]), ex.id, usuario, observacao)
                c.metodo = "DIVIDIDA"
                feitos.append({"tipo": tipo, "pagamento_id": c.pagamento_id})
            elif tipo == "MOVIMENTACAO":
                valor = _dec(p.get("valor"), "valor")
                mov = receber.criar_movimentacao(s, {
                    "tipo": p.get("mov_tipo"), "valor": str(valor),
                    "data_movimento": ex.data_lancamento.isoformat(),
                    "conta_origem_id": None if entrada else ex.conta_bancaria_id,
                    "conta_destino_id": ex.conta_bancaria_id if entrada else None,
                    "descricao": (p.get("descricao") or ex.historico or "")[:200],
                    "obra_id": p.get("obra_id") or None,
                    "motivo_neutra": p.get("motivo") or "",
                    "contraparte": p.get("contraparte") or ex.nome_contraparte,
                    "extrato_saida_id": None if entrada else ex.id,
                    "extrato_entrada_id": ex.id if entrada else None}, usuario)
                feitos.append({"tipo": tipo, "movimentacao_id": mov.id, "valor": float(valor)})
            elif tipo == "MOVIMENTACAO_EXISTENTE":
                mov = s.get(Movimentacao, int(p["movimentacao_id"]))
                if mov is None:
                    raise ErroValidacao(f"Parte {i}: movimentação não encontrada.")
                if entrada and mov.conta_destino_id == ex.conta_bancaria_id \
                        and mov.extrato_entrada_id is None:
                    mov.extrato_entrada_id = ex.id
                elif not entrada and mov.conta_origem_id == ex.conta_bancaria_id \
                        and mov.extrato_saida_id is None:
                    mov.extrato_saida_id = ex.id
                else:
                    raise ErroValidacao(f"Parte {i}: a movimentação não é desta conta, não é "
                                        "do mesmo sentido ou já está ligada a outra linha.")
                feitos.append({"tipo": tipo, "movimentacao_id": mov.id,
                               "valor": float(mov.valor)})
            else:
                raise ErroValidacao(f"Parte {i}: tipo desconhecido ({tipo or 'vazio'}).")
            s.flush()
        resto = C.falta_na_linha(s, ex)
        if resto != 0:
            sobra = "falta" if (resto > 0) == entrada else "passa"
            raise ErroValidacao(
                f"As partes não fecham a linha: {sobra} {C._brl(abs(resto))}. Nada foi gravado — "
                "acerte os valores para a soma dar exatamente a linha.")
    registrar_evento(s, "conciliacao", ex.id, "LINHA_DIVIDIDA", {
        "extrato_id": ex.id, "valor_linha": str(abs(falta)), "partes": feitos,
        "observacao": observacao}, usuario.id)
    return {"partes": feitos, "linha": float(abs(falta))}


def ligar_varios(s: Session, extrato_id: int, pagamento_ids: list[int],
                 movimentacao_ids: list[int], usuario: Usuario) -> dict[str, Any]:
    """Liga a uma linha vários lançamentos JÁ registrados (o OMIE baixou cinco
    títulos e o banco mostra um Pix só). Mesmo fecho ao centavo."""
    partes = ([{"tipo": "PAGAMENTO", "pagamento_id": i} for i in pagamento_ids or []]
              + [{"tipo": "MOVIMENTACAO_EXISTENTE", "movimentacao_id": i}
                 for i in movimentacao_ids or []])
    return dividir_linha(s, extrato_id, partes, usuario, "vários lançamentos já registrados")


def parcelas_em_aberto(s: Session, *, especie: str, busca: str = "",
                       conta_id: Optional[int] = None, limite: int = 60) -> list[dict[str, Any]]:
    """As parcelas em aberto para escolher na tela — a pagar (pagamento
    agrupado) ou a receber (a parte "receita" de uma entrada dividida).
    Título espelhado do OMIE fica de fora: ele se paga no OMIE."""
    from app.apps.erp.core.titulos.sincronia_omie import ORIGEM
    from app.apps.erp.db.models.cadastros import Fornecedor
    from app.apps.erp.db.models.financeiro import StatusTitulo
    q = (select(Parcela).join(Titulo, Titulo.id == Parcela.titulo_id)
         .outerjoin(Fornecedor, Fornecedor.id == Titulo.fornecedor_id)
         .where(Parcela.status.in_([StatusParcela.ABERTA, StatusParcela.AGENDADA]),
                Titulo.especie == EspecieTitulo(especie.upper()),
                Titulo.status.in_([StatusTitulo.APROVADO, StatusTitulo.PAGO_PARCIAL]),
                Titulo.origem != ORIGEM)
         .options(selectinload(Parcela.titulo).selectinload(Titulo.fornecedor))
         .order_by(Parcela.vencimento, Parcela.id).limit(limite))
    b = (busca or "").strip()
    if b:
        termo = f"%{b}%"
        q = q.where(Titulo.numero_sp.ilike(termo) | Fornecedor.razao_social.ilike(termo)
                    | Titulo.descricao.ilike(termo))
    return [{"parcela_id": p.id, "titulo": p.titulo.numero_sp, "titulo_id": p.titulo_id,
             "credor": p.titulo.fornecedor.razao_social if p.titulo.fornecedor else "",
             "descricao": (p.titulo.descricao or "")[:120], "valor": float(p.valor),
             "vencimento": p.vencimento.isoformat() if p.vencimento else None,
             "parcela": p.numero}
            for p in s.scalars(q).all()]
