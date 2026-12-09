# -*- coding: utf-8 -*-
from __future__ import annotations

from decimal import Decimal
from typing import Dict, List
from .models import ExtractedReceipt, SpRecord, MatchResult
from .utils import money_to_decimal, normalize_text, normalize_compact, account_key, clean_account, only_digits, as_string

BEEVALE_MULTIPLICADOR = Decimal('1.015')
BEEVALE_TOL = Decimal('0.02')


# ⚠️ O motivo diz O QUE FAZER, não só que falhou. Esclarecimento do dono em
# 14/11/2026, e ele muda o que a mensagem deveria sempre ter dito:
#
#   *"Se a gente só baixa o que está no status agendar, agendado ou falha
#   agendado, então tudo que está nesses três status vai aparecer na aba
#   baixabradesco. Se não tiver, ou vai estar pago, ou vai estar no status
#   pagar. (...) Por que o registro não foi encontrado? Porque não está no
#   status que deveria."*
#
# Ou seja: "não localizei" quase nunca é problema de leitura do comprovante — é
# a SP estar fora do status em que a baixa acontece. Dizer isso transforma o
# aviso de "deu errado" em "confira o status da SP", que é a ação.
MOTIVO_NAO_LOCALIZADO = (
    'Nenhuma SP encontrada. Em geral quer dizer que a SP não está em '
    '"agendar", "agendado" ou "falha agendar" — confira o status dela: se já '
    'estiver paga, a baixa talvez já tenha acontecido; se estiver em "pagar" '
    'sem agendamento, falta agendar.'
)


def match_receipt(receipt: ExtractedReceipt, sps_index: Dict[str, SpRecord], sps_agendar: List[SpRecord]) -> MatchResult:
    if receipt.id_pipefy:
        sp = sps_index.get(receipt.id_pipefy)
        if sp:
            return MatchResult(status='localizado', metodo='id_comprovante', id=receipt.id_pipefy, sp=sp, motivo='ID localizado no comprovante e encontrado na SPsBD.')
        # ID não encontrado — se parece QR Code EMV, ignora e tenta fallback
        if not receipt.id_pipefy.startswith('000201'):
            return MatchResult(status='localizado', metodo='id_comprovante_sem_spsbd', id=receipt.id_pipefy, sp=None, motivo='ID localizado no comprovante, mas não encontrado no índice local da SPsBD.')

    if receipt.tipo_comprovante == 'beevale':
        # BeeVale deve procurar na SPsBD completa, pois quando o comprovante chega
        # o registro normalmente já saiu da SPsAgendar e está como 'agendado'.
        cands = match_beevale(receipt, list(sps_index.values()))
        return _result_from_candidates(cands, 'beevale_valor_1015_spsbd', 'BeeVale por valor base = valor pago / 1,015, buscando na SPsBD.')

    if receipt.tipo_comprovante == 'fgts_rescisorio':
        cands = match_fgts_por_valor(receipt, sps_agendar)
        if not cands and sps_index:
            cands = match_fgts_por_valor(receipt, list(sps_index.values()))
        if not cands:
            cands = match_fgts(receipt, sps_agendar)
        if not cands and sps_index:
            cands = match_fgts(receipt, list(sps_index.values()))
        return _result_from_candidates(cands, 'fgts_valor', 'FGTS/CEF por valor + Pagar + Agendado.')


    if receipt.tipo_comprovante == 'boleto':
        # Boleto sem ID deve procurar na SPsBD completa, pois após agendamento
        # normalmente sai da SPsAgendar e fica com Agendado = 'agendado'.
        cands = match_boleto_barcode(receipt, list(sps_index.values()))
        if cands:
            return _result_from_candidates(cands, 'boleto_codigo_barras_spsbd', 'Boleto localizado por código de barras + valor + status/agendamento na SPsBD.')

    cands = _so_as_abertas(match_valor_conta_tipo(receipt, sps_agendar), sps_index)
    if cands:
        return _result_from_candidates(cands, 'valor_conta_tipo', 'Comprovante sem ID localizado por valor + conta + tipo.')

    # Fallback: PIX/transferência sem ID onde agendador já marcou AB=agendado, O=Pagar
    cands = match_valor_conta_agendado(receipt, list(sps_index.values()))
    if cands:
        return _result_from_candidates(cands, 'valor_conta_agendado', 'Localizado por valor + conta + status Pagar/agendado na SPsBD.')

    if receipt.tipo_comprovante == 'transferencia':
        return MatchResult(status='transferencia_sem_sp', metodo='transferencia_sem_id', motivo='Transferência sem ID e sem SP única encontrada.')

    return MatchResult(status='nao_localizado', metodo='sem_match',
                       motivo=MOTIVO_NAO_LOCALIZADO)


def _so_as_abertas(cands: List[SpRecord], sps_index: Dict[str, SpRecord]) -> List[SpRecord]:
    """Descarta candidata que NÃO está mais aberta. Trava de 07/12/2026.

    ⚠️ ISTO É O CONSERTO DE UM PAGAMENTO GRAVADO NA SP ERRADA, e vale ler o
    caso antes de mexer aqui.

    O dono tinha duas SPs do MESMO credor, do MESMO valor (R$ 1.369,00), pagas
    em datas diferentes: a 1485282031 em 01/12 e a 1487532712 em 07/12. A
    primeira baixou certo. Quando o comprovante do dia 07 chegou, o robô gravou
    o pagamento **na SP do dia 01** — que já estava PAGA — e trocou a data dela
    para 07/12. A SP do dia 07 continuou em aberto, com o dinheiro já saído do
    banco e sem registro em lugar nenhum.

    **Por que isso passou:** o primeiro casador que roda para um Pix sem número
    de SP é o `match_valor_conta_tipo`, contra a aba SPsAgendar. Ele compara
    valor, tipo e conta — **e não olha o Status Pgt**. Nem poderia: a query que
    alimenta a SPsAgendar não traz a coluna O, então o registro chega aqui com
    o status em branco. Resultado: uma SP já paga, ainda listada na SPsAgendar,
    era candidata como qualquer outra. O segundo casador
    (`match_valor_conta_agendado`) exige "Pagar" + "agendado" e teria achado a
    SP certa — mas ele nunca rodou, porque o primeiro já tinha "resolvido".

    A trava usa o que já está em memória: o índice operacional só contém as SPs
    **abertas** (Status Pgt "Pagar" e agendamento reconhecido). Candidata que
    não está nele não está aberta, e baixa não entra em SP fechada.

    ⚠️ Com o índice vazio (aba enxuta renomeada, apagada, fórmula com erro) a
    trava NÃO filtra nada, de propósito: sem a lista das abertas não há como
    saber quem está fechada, e barrar tudo pararia a baixa inteira por causa de
    uma aba. Nesse caso vale o comportamento antigo.
    """
    if not cands or not sps_index:
        return cands
    return [c for c in cands if as_string(c.id) in sps_index]


def _result_from_candidates(cands: List[SpRecord], metodo: str, motivo: str) -> MatchResult:
    if len(cands) == 1:
        return MatchResult(status='localizado', metodo=metodo, id=cands[0].id, sp=cands[0], candidatos=cands, motivo=motivo)
    if len(cands) > 1:
        return MatchResult(status='pendente_validacao', metodo=metodo, candidatos=cands, motivo=f'{motivo} Porém retornou {len(cands)} candidatos.')
    return MatchResult(status='nao_localizado', metodo=metodo,
                       motivo=f'{motivo} {MOTIVO_NAO_LOCALIZADO}')


def match_beevale(receipt: ExtractedReceipt, records: List[SpRecord]) -> List[SpRecord]:
    valor = money_to_decimal(receipt.valor_pago)
    if valor is None:
        return []
    out = []
    for r in records:
        n = normalize_text(f'{r.nome_credor} {r.info_pgt} {r.tipo_pagamento}')
        if 'beevale' not in n and 'bee vale' not in n:
            continue
        if normalize_compact(r.status_pgt) != 'pagar':
            continue
        if normalize_compact(r.status_agendamento) not in {'agendado', 'agendar', 'falhaagendar'}:
            continue
        base = money_to_decimal(r.valor_total)
        if base is None:
            continue
        esperado = (base * BEEVALE_MULTIPLICADOR).quantize(Decimal('0.01'))
        if abs(esperado - valor) <= BEEVALE_TOL:
            out.append(r)
    return out


def normalize_barcode(txt: str) -> str:
    return only_digits(txt or '')


def match_boleto_barcode(receipt: ExtractedReceipt, records: List[SpRecord]) -> List[SpRecord]:
    """Localiza boleto sem ID pela SPsBD completa.

    Critérios:
    - Tipo de pagamento = Boleto
    - Status Pgt = Pagar
    - Agendado em agendado/agendar/falhaagendar
    - Valor igual ao comprovante
    - Código de barras igual, normalizado apenas com números
    """
    valor = money_to_decimal(receipt.valor_pago)
    if valor is None:
        return []

    barcode_rec = normalize_barcode(getattr(receipt, 'codigo_barras', '') or '')
    if not barcode_rec:
        return []

    out = []
    for r in records:
        if normalize_compact(r.status_pgt) != 'pagar':
            continue

        if normalize_compact(r.status_agendamento) not in {'agendado', 'agendar', 'falhaagendar'}:
            continue

        if normalize_compact(r.tipo_pagamento) != 'boleto':
            continue

        if money_to_decimal(r.valor_total) != valor:
            continue

        barcode_sp = normalize_barcode(getattr(r, 'codigo_barras', '') or '')
        if barcode_sp and barcode_sp == barcode_rec:
            out.append(r)

    return out




def match_fgts_por_valor(receipt: ExtractedReceipt, records: List[SpRecord]) -> List[SpRecord]:
    """Match FGTS/CEF direto por valor + O=Pagar + AB=agendar/agendado/falhaagendar."""
    valor = money_to_decimal(receipt.valor_pago)
    if valor is None:
        return []
    out = []
    for r in records:
        if normalize_compact(r.status_pgt) != 'pagar':
            continue
        if normalize_compact(r.status_agendamento) not in {'agendado', 'agendar', 'falhaagendar'}:
            continue
        if money_to_decimal(r.valor_total) == valor:
            out.append(r)
    return out


def match_fgts(receipt: ExtractedReceipt, records: List[SpRecord]) -> List[SpRecord]:
    valor = money_to_decimal(receipt.valor_pago)
    if valor is None:
        return []
    out = []
    for r in records:
        txt = normalize_text(f'{r.nome_credor} {r.descricao} {r.centro_custo}')
        if not any(x in txt for x in ['fgts', 'cef', 'caixa', 'rescisoes', 'rescisao']):
            continue
        if money_to_decimal(r.valor_total) == valor:
            out.append(r)
    return out


def match_valor_conta_tipo(receipt: ExtractedReceipt, records: List[SpRecord]) -> List[SpRecord]:
    valor = money_to_decimal(receipt.valor_pago)
    if valor is None:
        return []
    tipo = normalize_compact(receipt.forma_pagamento)
    conta_key = account_key(receipt.agencia_origem, receipt.conta_origem)
    out = []
    for r in records:
        if money_to_decimal(r.valor_total) != valor:
            continue
        tipo_r = normalize_compact(r.tipo_pagamento)
        if tipo and tipo_r and tipo not in tipo_r and tipo_r not in tipo:
            if not (tipo == 'pix' and 'beevale' in normalize_compact(r.tipo_pagamento + r.info_pgt)):
                continue
        if conta_key:
            # padrão: 0624 | 0022069-8 | Conta-Corrente
            parts = [p.strip() for p in (r.conta_pagamento or '').split('|')]
            if len(parts) >= 2:
                rk = account_key(parts[0], parts[1])
                if rk != conta_key:
                    continue
        out.append(r)
    return out

def match_valor_conta_agendado(receipt: ExtractedReceipt, records: List[SpRecord]) -> List[SpRecord]:
    """Busca na SPsBD por valor + conta de débito + O=Pagar + AB=agendado.
    Cobre PIX sem ID onde o agendador já marcou AB=agendado mas a baixa
    ainda não foi registrada.
    """
    valor = money_to_decimal(receipt.valor_pago)
    if valor is None:
        return []
    conta_rec = normalize_compact(clean_account(receipt.conta_origem or ''))
    if not conta_rec:
        return []
    out = []
    for r in records:
        if normalize_compact(r.status_pgt) != 'pagar':
            continue
        if normalize_compact(r.status_agendamento) != 'agendado':
            continue
        if money_to_decimal(r.valor_total) != valor:
            continue
        conta_sp = normalize_compact(clean_account(r.conta_pagamento or ''))
        if conta_sp and conta_rec and conta_sp != conta_rec:
            continue
        out.append(r)

    # Desempate: nome do credor da SP presente no texto bruto do comprovante.
    # Não depende de extração de campo — busca direta no texto do PDF.
    if len(out) > 1:
        texto_comprovante = normalize_text(receipt.text or '')
        if texto_comprovante:
            filtrados = [
                r for r in out
                if normalize_text(r.nome_credor or '') and
                   normalize_text(r.nome_credor or '') in texto_comprovante
            ]
            if len(filtrados) >= 1:
                out = filtrados

    return out
