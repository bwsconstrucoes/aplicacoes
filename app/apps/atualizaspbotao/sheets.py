# -*- coding: utf-8 -*-
"""sheets.py — Atualização de Log e SPsBD via gspread (portado do AtualizaLogeSPsBD.gs)"""

import logging
from datetime import datetime
from zoneinfo import ZoneInfo
from .utils import (
    as_string, value_or_empty, has_value,
    letter_to_column, column_to_letter,
    formatar_moeda_br, prazo_do_google,
)

from ..processarnovasp.gravacao_spsbd import (
    acrescentar_sp_uma_vez, esperar_nova_tentativa, resposta_duvidosa, vez_da_sp,
)

logger = logging.getLogger(__name__)

TENTATIVAS_DE_GRAVACAO = 5

CONFIG = {
    'SHEET_SPSBD':    'SPsBD',
    'SHEET_LOG':      'Log',
    'LOG_BLUR_VALUE': '######',
    'LOG_BLUR_COLUMNS': list('ABCDEFGHILMNS') + ['U'],
    # Desligado em 13/11/2026 a pedido do dono: o botão deixa de escrever na
    # aba Log (só SPsBD). Para religar, voltar para True.
    'LOG_ATIVO': False,
}

COLUNAS_SPSBD = (
    list('ABCDEFGHIJKLMNOPQRSTUVWXYZ') +
    ['AA','AB','AC','AD','AE','AF','AG','AH','AI']
)


def secao_atualiza_log_e_spsbd(ss, payload: dict) -> dict:
    sh_sp  = ss.worksheet(payload.get('spsbdSheetName') or CONFIG['SHEET_SPSBD'])

    id_val = as_string(payload.get('id'))
    if not id_val:
        raise ValueError('ID não informado.')

    # --- LOG ---
    if CONFIG['LOG_ATIVO']:
        log_resumo = _atualizar_log(ss, payload, id_val)
    else:
        log_resumo = {'linhasEncontradas': 0, 'linhasGeradas': 0, 'modo': 'desativado'}

    # --- SPsBD ---
    # Procurar e gravar é UM passo só para esta SP: sem isto, o botão e o
    # ProcessarNovaSP não achavam a SP ao mesmo tempo e os dois a inseriam.
    atingida = None
    with vez_da_sp(id_val):
        sp_row = _find_last_row_by_id(sh_sp, id_val)
        if sp_row:
            spsbd_map = _build_spsbd_map(payload, ignore_blanks=True)
            sp_row, atingida = _gravar_na_linha_da_sp(sh_sp, id_val, sp_row, spsbd_map)
            spsbd_modo = 'update'
        else:
            spsbd_map = _build_spsbd_map(payload, ignore_blanks=False)
            # A coluna A inteira acabou de ser lida: não precisa conferir antes.
            acrescentar_sp_uma_vez(sh_sp, _linhas_dos_maps([spsbd_map])[0], id_val,
                                   conferir_antes=False)
            spsbd_modo = 'insert'

    return {
        'ok': True,
        'id': id_val,
        'log':   log_resumo,
        'spsbd': {'modo': spsbd_modo, 'row': sp_row, 'atingiu_outra': atingida},
    }


def _atualizar_log(ss, payload: dict, id_val: str) -> dict:
    """Uma linha por centro de custo na aba Log (desligado por CONFIG['LOG_ATIVO'])."""
    sh_log = ss.worksheet(payload.get('logSheetName') or CONFIG['SHEET_LOG'])
    log_rows = _find_all_rows_by_id(sh_log, id_val)
    log_maps = _build_log_maps(payload)

    if log_rows and len(log_rows) == len(log_maps):
        ordered = sorted(log_rows)
        for i, row in enumerate(ordered):
            _update_row_by_map(sh_log, row, log_maps[i])
        log_modo = 'update'
    else:
        if log_rows:
            _blur_rows(
                sh_log, log_rows,
                payload.get('LogBlurColumns') or CONFIG['LOG_BLUR_COLUMNS'],
                payload.get('LogBlurValue')   or CONFIG['LOG_BLUR_VALUE']
            )
        if log_maps:
            _append_map_rows(sh_log, log_maps)
        log_modo = 'blur_add'
    return {'linhasEncontradas': len(log_rows), 'linhasGeradas': len(log_maps), 'modo': log_modo}


def atualizar_spsbd_codigo_integracao_omie(ss, payload: dict, codigo_integracao: str,
                                           linha: int | None = None) -> dict:
    """Grava o código do Omie (P) e o carimbo (V) na linha da SP.

    `linha`: onde a SP estava há pouco. É conferida antes de gravar, e poupa reler
    a coluna A inteira."""
    sh_sp  = ss.worksheet(payload.get('spsbdSheetName') or CONFIG['SHEET_SPSBD'])
    id_val = as_string(payload.get('id'))
    with vez_da_sp(id_val):
        sp_row = linha or _find_last_row_by_id(sh_sp, id_val)
        if not sp_row:
            return {'ok': False, 'row': None, 'codigo': codigo_integracao, 'motivo': 'Registro não encontrado em SPsBD.'}
        sp_row, atingida = _gravar_na_linha_da_sp(
            sh_sp, id_val, sp_row, {'P': codigo_integracao, 'V': _timestamp_fortaleza()})
    return {'ok': True, 'row': sp_row, 'codigo': codigo_integracao, 'atingiu_outra': atingida}


# ---------------------------------------------------------------------------
# BUILD DOS MAPS
# ---------------------------------------------------------------------------

def _timestamp_fortaleza() -> str:
    """Retorna timestamp atual no fuso América/Fortaleza no formato YYYY-MM-DD HH:MM:SS."""
    return datetime.now(ZoneInfo('America/Fortaleza')).strftime('%Y-%m-%d %H:%M:%S')


def _build_spsbd_map(p: dict, ignore_blanks: bool) -> dict:
    result = {}
    for col in COLUNAS_SPSBD:
        key   = 'SPsBD' + col
        value = p.get(key)
        if ignore_blanks:
            if value is not None and str(value) != '':
                result[col] = value
        else:
            result[col] = '' if value is None else value
    if not ignore_blanks and not result.get('A'):
        result['A'] = as_string(p.get('id'))
    # Carimbo de tempo na coluna V (sempre sobrescreve)
    result['V'] = _timestamp_fortaleza()
    return result


def _build_log_maps(p: dict) -> list:
    maps = []
    base = {
        'A': value_or_empty(p.get('LogA')),
        'B': value_or_empty(p.get('LogB')),
        'C': value_or_empty(p.get('LogC')),
        'D': value_or_empty(p.get('LogD')),
        'E': value_or_empty(p.get('LogE')),
        'F': value_or_empty(p.get('LogF')),
        'I': value_or_empty(p.get('LogI')),
        'L': value_or_empty(p.get('LogL')),
        'M': value_or_empty(p.get('LogM')),
        'N': value_or_empty(p.get('LogN')),
        'U': value_or_empty(p.get('LogU')),
    }
    for i in range(1, 6):
        centro = p.get(f'LogCentro{i}')
        # Ignora vazio, null e '[]' (campo iniciado mas não preenchido no Pipefy)
        if has_value(centro) and as_string(centro).strip() != '[]':
            maps.append({
                **base,
                'G': value_or_empty(centro),
                'H': formatar_moeda_br(p.get(f'LogValor{i}') or ''),
                'S': f'Centro de Custo {i}',
            })
    return maps


# ---------------------------------------------------------------------------
# LEITURA DE LINHAS
# Uma unica chamada col_values(1) traz toda a coluna A em memoria.
# Busca de baixo para cima — IDs recentes ficam no final da planilha.
# ---------------------------------------------------------------------------

def _find_last_row_by_id(sh, id_val: str) -> int | None:
    """Retorna o numero da ultima linha (1-based) que contem id_val na coluna A."""
    values = sh.col_values(1)  # 1 chamada de rede, retorna lista completa
    # Percorre de baixo para cima — para na primeira ocorrencia (mais recente)
    for i in range(len(values) - 1, 0, -1):  # ignora indice 0 = cabecalho
        if as_string(values[i]) == id_val:
            return i + 1  # converte para 1-based
    return None


def _find_all_rows_by_id(sh, id_val: str) -> list:
    """Retorna todas as linhas (1-based) com id_val na coluna A, da mais recente para a mais antiga."""
    values = sh.col_values(1)
    rows = []
    for i in range(len(values) - 1, 0, -1):
        if as_string(values[i]) == id_val:
            rows.append(i + 1)
    return rows


# ---------------------------------------------------------------------------
# ESCRITA
# ---------------------------------------------------------------------------

def _celula(sh, faixa: str) -> list:
    linhas = sh.get(faixa)
    return [as_string(c) for c in linhas[0]] if linhas and linhas[0] else []


def _gravar_na_linha_da_sp(sh, id_val: str, linha: int, map_cols: dict) -> tuple:
    """Grava as colunas na linha DESTA SP. Devolve (linha, outra_sp_atingida).

    ⚠️ Por que existe (24/12/2026): duas linhas da SPsBD apareceram com os dados de
    outra SP. O número da linha era descoberto antes e usado depois; se alguém
    insere ou apaga linha no meio, ou se a gravação passa minutos insistindo com o
    Google fora, aquele número já é de outra SP.

    Agora: confere a linha imediatamente antes, manda UMA vez por tentativa, procura
    a SP de novo antes de repetir, e confere depois. A coluna A nunca é regravada —
    assim, se o pior acontecer na fração de segundo entre conferir e gravar, a outra
    SP continua com o número dela e dá para reconhecê-la e consertá-la.
    """
    colunas = {k: v for k, v in map_cols.items() if k.upper() != 'A'}
    carimbo = as_string(colunas.get('V'))
    atingida = None

    for tentativa in range(TENTATIVAS_DE_GRAVACAO):
        if not linha or (_celula(sh, f'A{linha}') or [''])[0] != id_val:
            logger.warning(f'[spsbd] SP {id_val}: não está mais na linha {linha} — procurando de novo.')
            linha = _find_last_row_by_id(sh, id_val)
            if not linha or (_celula(sh, f'A{linha}') or [''])[0] != id_val:
                linha = None    # ainda mudando de lugar: a próxima volta procura outra vez
                continue
        try:
            with prazo_do_google(0):
                _update_row_by_map(sh, linha, colunas)
        except Exception as e:
            if (not resposta_duvidosa(e) or tentativa == TENTATIVAS_DE_GRAVACAO - 1
                    or not esperar_nova_tentativa(tentativa, e)):
                raise
            continue

        try:
            depois = _celula(sh, f'A{linha}:V{linha}')
        except Exception as e:  # noqa: BLE001 — já gravou; só não deu para conferir
            logger.warning(f'[spsbd] SP {id_val}: gravei na linha {linha}, sem conferir depois ({e})')
            return linha, atingida
        dono = depois[0] if depois else ''
        if dono == id_val or not carimbo or len(depois) < 22 or depois[21] != carimbo:
            # Certo — ou a linha andou DEPOIS da gravação, levando os dados junto.
            return linha, atingida
        atingida = {'linha': linha, 'sp': dono}
        logger.error(f'[spsbd] A linha {linha} era da SP {id_val} e virou da SP {dono or "(vazia)"} '
                     f'durante a gravação: a SP {dono} recebeu dados da {id_val}. '
                     f'Conserto: apertar o botão na SP {dono}.')
        linha = None

    raise RuntimeError(f'Não consegui gravar a SP {id_val} na SPsBD: a planilha mudou de '
                       f'lugar durante todas as tentativas. Tente de novo.')


def _update_row_by_map(sh, row_number: int, map_cols: dict):
    """Atualiza colunas específicas de uma linha via batch."""
    normalized = {k.upper(): v for k, v in map_cols.items() if re.match(r'^[A-Z]+$', k.upper())}
    if not normalized:
        return
    items = sorted(
        [{'col': letter_to_column(k), 'letter': k, 'value': v} for k, v in normalized.items()],
        key=lambda x: x['col']
    )
    # Agrupa colunas contíguas em um único update
    groups, current = [], [items[0]]
    for i in range(1, len(items)):
        if items[i]['col'] == items[i-1]['col'] + 1:
            current.append(items[i])
        else:
            groups.append(current)
            current = [items[i]]
    groups.append(current)

    updates = []
    for group in groups:
        col_a = column_to_letter(group[0]['col'])
        updates.append({
            'range':  f'{col_a}{row_number}',
            'values': [[item['value'] for item in group]],
        })
    sh.batch_update(updates, value_input_option='USER_ENTERED')


def _blur_rows(sh, row_numbers: list, columns: list, blur_value: str):
    """Preenche colunas específicas com blur_value nas linhas indicadas."""
    col_indexes = sorted(set(letter_to_column(c) for c in columns))
    # Agrupa contíguas
    groups, current = [], [col_indexes[0]]
    for i in range(1, len(col_indexes)):
        if col_indexes[i] == col_indexes[i-1] + 1:
            current.append(col_indexes[i])
        else:
            groups.append(current)
            current = [col_indexes[i]]
    groups.append(current)

    updates = []
    for row in row_numbers:
        for group in groups:
            col_a = column_to_letter(group[0])
            updates.append({
                'range':  f'{col_a}{row}',
                'values': [[blur_value] * len(group)],
            })
    if updates:
        sh.batch_update(updates, value_input_option='USER_ENTERED')


def _linhas_dos_maps(maps: list) -> list:
    """Transforma {coluna: valor} em linhas da planilha, na ordem das colunas."""
    normalized = [{k.upper(): v for k, v in m.items() if re.match(r'^[A-Z]+$', k.upper())} for m in maps]
    max_col = max(letter_to_column(k) for m in normalized for k in m.keys())
    rows = []
    for m in normalized:
        arr = [''] * max_col
        for col_letter, value in m.items():
            arr[letter_to_column(col_letter) - 1] = value
        rows.append(arr)
    return rows


def _append_map_rows(sh, maps: list):
    """Acréscimo simples, só da aba Log. Na SPsBD, usar `acrescentar_sp_uma_vez`."""
    if not maps:
        return
    # Usa append_rows em vez de update — nunca ultrapassa o limite do grid
    # e não depende de calcular last_row manualmente
    sh.append_rows(_linhas_dos_maps(maps), value_input_option='USER_ENTERED', insert_data_option='INSERT_ROWS')


import re  # noqa: E402 (já importado mas necessário para _update_row_by_map)