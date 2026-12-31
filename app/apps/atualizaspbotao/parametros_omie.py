# -*- coding: utf-8 -*-
"""
parametros_omie.py
Grava dados na planilha intermediária e lê o resultado calculado pelas fórmulas.
Mantém a lógica do Sheets como motor de cálculo (não replica as fórmulas no Python).
"""

import os
import time
import threading
import logging
from gspread.exceptions import APIError

from .utils import (as_string, value_or_empty, column_to_letter,
                    letter_to_column, prazo_do_google)

logger = logging.getLogger(__name__)

CONFIG_OMIE_API = {
    'SPREADSHEET_ID': '1FyswS4ZlCr2f8VaVvA52hOmajLIQhQISh49S2l-75Wc',
    'SHEET_BOTAO':    'Bases Resumo Botão',
    'SHEET_PARCELA':  'Bases Resumo Parcela Botão',
    'INPUT_FIRST_COL': 1,   # A
    'INPUT_LAST_COL':  22,  # V
    'CLEAR_LAST_COL':  32,  # AF
    'OUTPUT_FIRST_COL': 1,
    'OUTPUT_LAST_COL':  22,
}

LINHAS_DADOS     = [4, 10, 16, 22, 28]
LINHAS_RESULTADO = [3,  9, 15, 21, 27]

HEADERS_RESULTADO = [
    'Centro de Custo 1', 'Centro de Custo 2', 'Centro de Custo 3',
    'Centro de Custo 4', 'Centro de Custo 5', 'Tipo de Despesa',
    'Vecimento',
    'Centro de Custo 1 Valor', 'Centro de Custo 1 %',
    'Centro de Custo 2 Valor', 'Centro de Custo 2 %',
    'Centro de Custo 3 Valor', 'Centro de Custo 3 %',
    'Centro de Custo 4 Valor', 'Centro de Custo 4 %',
    'Centro de Custo 5 Valor', 'Centro de Custo 5 %',
    'Somatório R$', 'Somatório %', 'Parcelado', 'Cliente Omie', 'Nº do Pedido',
]

# Lock global para serializar acessos aos slots da planilha intermediária.
# ⚠️ ELE TEM PRAZO, e o prazo é o conserto de 21/12/2026. Até aquele dia a
# tranca era pedida SEM prazo nenhum: `LOCK_WAIT_S` estava escrito aqui e nunca
# tinha sido ligado. Em 21/12 o Google respondeu 503 e uma SP ficou 19 min e 20 s
# presa procurando vaga — com a tranca na mão. Todas as outras SPs empilharam
# atrás dela, cada uma segurando uma LINHA DE ATENDIMENTO da web, até as seis
# linhas acabarem e o sistema inteiro parar. Só reiniciando soltou.
#
# ⚑ O prazo NÃO conserta quem segura a tranca — essa SP continua podendo demorar.
# O que ele faz é impedir que a demora de UMA vire a parada de TODAS: as outras
# desistem em 30 s, devolvem a linha de atendimento e dizem o motivo.
_SLOT_LOCK = threading.Lock()
LOCK_WAIT_S = float(os.getenv("ATUALIZASP_ESPERA_FILA_S", "30"))

# Prazo TOTAL do trecho que conversa com a planilha de cálculo (21/12/2026).
# ⚑ A tranca com prazo (acima) protege quem está NA FILA. Este protege quem está
# COM A TRANCA NA MÃO — que foi justamente a SP que ficou 19 min e 20 s presa em
# 21/12. Passado o prazo, as re-tentativas do Google param de dormir e o erro
# sobe na hora, em vez de insistir seis vezes dormindo até 65 s entre elas.
PRAZO_PLANILHA_S = float(os.getenv("ATUALIZASP_PRAZO_PLANILHA_S", "60"))

# A limpeza da linha tem prazo PRÓPRIO, e menor: se o prazo principal estourou,
# a vaga ainda precisa ser devolvida, senão fica suja e ninguém mais a usa.
PRAZO_LIMPEZA_S = float(os.getenv("ATUALIZASP_PRAZO_LIMPEZA_S", "20"))


def secao_parametros_omie(payload: dict, gc) -> dict:
    """
    gc = cliente gspread autenticado.
    Valida, reserva slot, grava dados, lê resultado, libera slot.
    """
    if 'OmieApiA' not in payload:
        return {
            'ok': False, 'ignorado': True,
            'motivo': 'Campos OmieApiA:OmieApiV não enviados.'
        }

    _validar_payload_omie_api(payload)

    ss = gc.open_by_key(CONFIG_OMIE_API['SPREADSHEET_ID'])
    sheet_name = _selecionar_aba(payload)
    sh = ss.worksheet(sheet_name)

    espera_inicio = time.monotonic()
    if not _SLOT_LOCK.acquire(timeout=LOCK_WAIT_S):
        espera = time.monotonic() - espera_inicio
        logger.warning(
            f"[atualizaspbotao] SP {as_string(payload.get('id'))}: desistiu da "
            f"fila da planilha de cálculo depois de {espera:.1f} s")
        raise RuntimeError(
            f'A planilha de cálculo está ocupada há mais de '
            f'{LOCK_WAIT_S:.0f} s — normalmente porque o Google está lento ou '
            f'fora do ar. Esta SP NÃO foi processada; mande de novo daqui a '
            f'pouco.')
    try:
        espera = time.monotonic() - espera_inicio
        if espera >= 1:
            logger.info(f"[atualizaspbotao] SP {as_string(payload.get('id'))}: "
                        f"esperou {espera:.1f} s na fila da planilha de cálculo")
        slot = None
        inicio_google = time.monotonic()
        try:
            with prazo_do_google(PRAZO_PLANILHA_S):
                slot = _reservar_slot(sh)
                if slot is None:
                    raise RuntimeError('Nenhum slot OmieApi disponível no momento.')

                linha_resultado = slot
                linha_dados     = slot + 1

                _gravar_dados(sh, linha_dados, payload)
                time.sleep(2)  # aguarda o Sheets recalcular as fórmulas
                saida = _ler_resultado(sh, linha_resultado)
        except APIError as e:
            gasto = time.monotonic() - inicio_google
            logger.warning(
                f"[atualizaspbotao] SP {as_string(payload.get('id'))}: desistiu da "
                f"planilha de cálculo depois de {gasto:.1f} s — {e}")
            raise RuntimeError(
                f'A planilha de cálculo falhou depois de {gasto:.0f} s '
                f'(o Google respondeu com erro). Esta SP NÃO foi processada; '
                f'mande de novo daqui a pouco.') from e
        finally:
            if slot is not None:
                try:
                    with prazo_do_google(PRAZO_LIMPEZA_S):
                        _limpar_dados(sh, slot + 1)
                except Exception as e:
                    # Engolido DE PROPÓSITO: a falha da limpeza não pode esconder
                    # o motivo de verdade do erro. A vaga fica ocupada até alguém
                    # apagar a linha à mão — e como a tranca já serializa tudo,
                    # perder uma das cinco vagas não tira ninguém do ar.
                    logger.error(
                        f"[atualizaspbotao] SP {as_string(payload.get('id'))}: não "
                        f"consegui limpar a linha {slot + 1} da planilha de cálculo "
                        f"({e}). Ela fica ocupada até ser apagada à mão.")
    finally:
        _SLOT_LOCK.release()

    return {
        'ok': True,
        'aba': sheet_name,
        'linhaDados': linha_dados,
        'linhaResultado': linha_resultado,
        'saida': saida,
    }


def _validar_payload_omie_api(payload: dict):
    for col in range(CONFIG_OMIE_API['INPUT_FIRST_COL'], CONFIG_OMIE_API['INPUT_LAST_COL'] + 1):
        key = 'OmieApi' + column_to_letter(col)
        if key not in payload:
            raise ValueError(f'Campo obrigatório não enviado: {key}')


def _selecionar_aba(payload: dict) -> str:
    automacao = as_string(payload.get('OmieApiAutomacao') or payload.get('Automacao') or '')
    return CONFIG_OMIE_API['SHEET_PARCELA'] if automacao else CONFIG_OMIE_API['SHEET_BOTAO']


def _reservar_slot(sh) -> int | None:
    """Procura uma das cinco vagas com UMA leitura só.

    ⚠️ Até 21/12/2026 isto custava CINCO leituras, uma por vaga. Cada leitura,
    com o Google devolvendo erro, insiste seis vezes dormindo entre elas — as
    cinco eram o caminho mais curto para o travamento daquele dia. As cinco
    linhas cabem numa faixa só (A4:V28); as linhas de resultado que vêm no meio
    são simplesmente ignoradas.
    """
    primeira = LINHAS_DADOS[0]
    col_a = column_to_letter(CONFIG_OMIE_API['INPUT_FIRST_COL'])
    col_v = column_to_letter(CONFIG_OMIE_API['INPUT_LAST_COL'])
    faixa = sh.get(f'{col_a}{primeira}:{col_v}{LINHAS_DADOS[-1]}')
    for linha_dados in LINHAS_DADOS:
        i = linha_dados - primeira
        # O Sheets corta linhas e células vazias do FIM da faixa: o que não
        # voltou está vazio, logo a vaga está livre.
        valores = faixa[i] if i < len(faixa) else []
        if all(as_string(v) == '' for v in valores):
            return linha_dados - 1  # retorna a linha de RESULTADO
    return None


def _gravar_dados(sh, row: int, payload: dict):
    if row in LINHAS_RESULTADO:
        raise RuntimeError(f'Bloqueado: tentativa de gravar na linha de resultado {row}')
    values = []
    for col in range(CONFIG_OMIE_API['INPUT_FIRST_COL'], CONFIG_OMIE_API['INPUT_LAST_COL'] + 1):
        key = 'OmieApi' + column_to_letter(col)
        values.append(value_or_empty(payload.get(key)))
    col_a = column_to_letter(CONFIG_OMIE_API['INPUT_FIRST_COL'])
    sh.update(f'{col_a}{row}', [values], value_input_option='USER_ENTERED')


def _ler_resultado(sh, row: int) -> dict:
    if row not in LINHAS_RESULTADO:
        raise RuntimeError(f'Linha de resultado inválida: {row}')
    num_cols = CONFIG_OMIE_API['OUTPUT_LAST_COL'] - CONFIG_OMIE_API['OUTPUT_FIRST_COL'] + 1
    col_a = column_to_letter(CONFIG_OMIE_API['OUTPUT_FIRST_COL'])
    col_b = column_to_letter(CONFIG_OMIE_API['OUTPUT_LAST_COL'])
    values = sh.get(f'{col_a}{row}:{col_b}{row}')
    row_values = values[0] if values else []
    # Garante que temos exatamente num_cols itens
    row_values = (row_values + [''] * num_cols)[:num_cols]
    return {h: (row_values[i] if row_values[i] is not None else '') for i, h in enumerate(HEADERS_RESULTADO)}


def _limpar_dados(sh, row: int):
    if row in LINHAS_RESULTADO:
        raise RuntimeError(f'Bloqueado: tentativa de limpar linha de resultado {row}')
    col_a = column_to_letter(1)
    col_b = column_to_letter(CONFIG_OMIE_API['CLEAR_LAST_COL'])
    sh.batch_clear([f'{col_a}{row}:{col_b}{row}'])
