# -*- coding: utf-8 -*-
"""
lookups.py — Leituras das 4 planilhas auxiliares usadas pelo cálculo de rateio.

Estratégia escolhida pelo usuário: ler range direto na planilha (sem cache pesado).

Headers REAIS (verificados via Google Drive em 16/05/2026):

  1) Base Centro de Custo (planilha OmieApi)
     A=Código(nome do CC)  ...  N=Código Omie
     → chave em A, valor em N

  2) Base Tipo de Despesa (planilha OmieApi)
     A=Record ID  B=Plano Financeiro(nome)  C=Record ID  D=Código Omie
     → chave em B, valor em D

  3) ClientesOmie (planilha OmieApi)
     A=cnpj_cpf (com formatação: "00.079.526/0001-09" ou "123.456.789-01")
     B=codigo_cliente_omie
     → chave em A (normaliza pra comparar só dígitos), valor em B

  4) SPsDDA (planilha PRINCIPAL)
     A=Data  B=Código de Barras  C=SP
     → chave em B, valor em C
"""

import os
import re
import logging
import threading
from typing import Optional

from .retry import com_retry

logger = logging.getLogger(__name__)

# IDs das planilhas
PLANILHA_OMIE      = '1FyswS4ZlCr2f8VaVvA52hOmajLIQhQISh49S2l-75Wc'
PLANILHA_PRINCIPAL = '1lrP1HOvwqyXiVdP2kuTgG7sJjl2QXl0WT4lwkd392DA'
PLANILHA_BASES     = '1C7MWQmr5uFGWuJ18osUNDapiojVXzQ_GxMMDQqxPsBk'   # Bases de Dados Pipefy

# Configuração das colunas (1-based, igual ao Sheets)
SHEETS_CONFIG = {
    'base_cc': {
        'spreadsheet_id': PLANILHA_OMIE,
        'sheet_name':     'Base Centro de Custo',
        'col_chave':      1,    # A = nome do CC (ex: "SOBRADINHO", "CEIFOR2")
        'col_valor':      14,   # N = código Omie do departamento
        'normaliza_chave': False,
    },
    'base_tipo_despesa': {
        'spreadsheet_id': PLANILHA_OMIE,
        'sheet_name':     'Base Tipo de Despesa',
        'col_chave':      2,    # B = "Plano Financeiro" (nome legível)
        'col_valor':      4,    # D = "Código Omie" (ex: "T2.01.94")
        'normaliza_chave': False,
    },
    'clientes_omie': {
        'spreadsheet_id': PLANILHA_OMIE,
        'sheet_name':     'ClientesOmie',
        'col_chave':      1,    # A = CPF/CNPJ formatado
        'col_valor':      2,    # B = codigo_cliente_omie
        'normaliza_chave': True,    # normaliza pra só dígitos antes de comparar
    },
    'spsdda': {
        'spreadsheet_id': PLANILHA_PRINCIPAL,
        'sheet_name':     'SPsDDA',
        'col_chave':      2,    # B = código de barras
        'col_valor':      3,    # C = ID da SP
        'normaliza_chave': False,
    },
    # Estas duas são achadas pelo NOME do cabeçalho, não pela posição: a
    # C. Diários tem 38 colunas e ganha coluna nova com frequência.
    'conta_da_obra': {
        'spreadsheet_id': PLANILHA_BASES,
        'sheet_name':     'C. Diários',
        'cab_chave':      'Centro de Custo',
        # O card manda o nome AGRUPADO ("QUADRASBJD"); a coluna acima tem as obras
        # separadas ("QUADRABJDHILDA"). O agrupado está nesta coluna.
        'cab_chave_reserva': 'Código Primário',
        'cab_valor':      'Conta de Pagamento',   # "0624 | 0050024-0 | Conta-Corrente"
    },
    'base_bancos': {
        'spreadsheet_id': PLANILHA_BASES,
        'sheet_name':     'BaseBancos',
        'cab_chave':      'Banco e Conta',        # "Bradesco - 50024-0"
        'cab_valor':      'Código Conta Omie',
    },
}

# -----------------------------------------------------------------------------
# Cache em processo (TTL curto — 30s) — alivia chamadas concorrentes vindas
# do mesmo deploy, mas continua "fresh" no contexto humano.
# Cada lookup ainda gasta no máx. 1 chamada / 30s à planilha por tabela.
# -----------------------------------------------------------------------------

_CACHE_LOCK = threading.Lock()
_CACHE: dict = {}     # tabela -> {'expira': ts, 'mapa': {chave: valor}}
# TTL de 5min: Base CC, Base Tipo Despesa e ClientesOmie raramente mudam;
# SPsDDA muda a cada SP mas é lida só uma vez por rodada.
# 5min corta ~90% dos reads redundantes entre SPs concorrentes.
_CACHE_TTL_S = 300

# ⚠️ 21/12/2026 — QUEM CHEGA JUNTO ESPERA, EM VEZ DE LER A MESMA ABA DE NOVO.
# Até hoje, cinco SPs chegando ao mesmo tempo liam as MESMAS abas inteiras cinco
# vezes, todas na mesma conta do Google — a receita para estourar a cota por
# minuto e cair nas esperas de 30 e 65 s, que foi o que tomou cinco das seis
# linhas de atendimento naquele dia. Agora a primeira lê e as outras aproveitam.
#
# ⚑ E a espera TEM PRAZO, de propósito: tranca sem prazo em volta de uma leitura
# do Google é exatamente o defeito que travou o botão do Pipefy de manhã. Passado
# o prazo, quem esperava lê por conta própria — volta ao que era antes, nunca
# pior.
_LOCKS_DE_CARGA: dict = {}   # tabela -> threading.Lock
ESPERA_PELA_CARGA_S = float(os.getenv("PROCESSARNOVASP_ESPERA_CARGA_S", "20"))


def _agora() -> float:
    import time
    return time.time()


def _do_cache(tabela: str):
    """Devolve o mapa guardado se ainda estiver dentro do prazo; senão, None."""
    with _CACHE_LOCK:
        item = _CACHE.get(tabela)
        if item and item['expira'] > _agora():
            return item['mapa']
    return None


def _lock_da_tabela(tabela: str) -> threading.Lock:
    with _CACHE_LOCK:
        lock = _LOCKS_DE_CARGA.get(tabela)
        if lock is None:
            lock = threading.Lock()
            _LOCKS_DE_CARGA[tabela] = lock
        return lock


def _carregar_tabela(gc, tabela: str) -> dict:
    """Devolve o mapa chave→valor da aba, lendo do Google só quando precisa."""
    mapa = _do_cache(tabela)
    if mapa is not None:
        return mapa

    lock = _lock_da_tabela(tabela)
    peguei = lock.acquire(timeout=ESPERA_PELA_CARGA_S)
    try:
        if peguei:
            # O primeiro da fila pode ter acabado de guardar enquanto eu esperava.
            mapa = _do_cache(tabela)
            if mapa is not None:
                logger.info(f"[lookups] tabela={tabela} aproveitada da leitura "
                            f"de outra SP (nenhuma ida ao Google)")
                return mapa
        else:
            logger.info(
                f"[lookups] tabela={tabela}: esperei {ESPERA_PELA_CARGA_S:.0f} s "
                f"pela leitura de outra SP e desisti — lendo por conta própria")
        return _ler_e_guardar(gc, tabela)
    finally:
        if peguei:
            lock.release()


def _colunas(cfg: dict, todas: list) -> tuple:
    """(coluna da chave, coluna do valor), contando a partir de 1."""
    if 'cab_chave' not in cfg:
        return cfg['col_chave'], cfg['col_valor']
    cabecalho = [str(c).strip() for c in (todas[0] if todas else [])]
    faltando = [n for n in (cfg['cab_chave'], cfg['cab_valor']) if n not in cabecalho]
    if faltando:
        raise ValueError(f'aba "{cfg["sheet_name"]}" sem a coluna {", ".join(faltando)}')
    return cabecalho.index(cfg['cab_chave']) + 1, cabecalho.index(cfg['cab_valor']) + 1


def _completar_com_reserva(mapa: dict, cfg: dict, todas: list, col_valor: int) -> None:
    """Acrescenta ao mapa as chaves da coluna de reserva que ainda não estão nele.

    Grupo cujas linhas têm valores DIFERENTES fica de fora: não há como saber qual
    vale, e escolher um seria chute em conta de pagamento."""
    nome = cfg.get('cab_chave_reserva')
    cabecalho = [str(c).strip() for c in todas[0]]
    if not nome:
        return
    if nome not in cabecalho:
        logger.warning(f'[lookups] aba "{cfg["sheet_name"]}" sem a coluna {nome}')
        return
    col = cabecalho.index(nome)
    grupos: dict = {}
    for row in todas[1:]:
        if len(row) <= max(col, col_valor - 1):
            continue
        chave, valor = row[col].strip(), row[col_valor - 1].strip()
        if chave and valor and chave not in mapa:
            grupos.setdefault(chave, set()).add(valor)
    for chave, valores in grupos.items():
        if len(valores) == 1:
            mapa[chave] = valores.pop()
        else:
            logger.warning(f'[lookups] {chave}: obras do grupo com valores diferentes '
                           f'em "{cfg["cab_valor"]}" — grupo ignorado')


def _ler_e_guardar(gc, tabela: str) -> dict:
    """Lê a aba inteira e guarda no cache por TTL."""
    cfg = SHEETS_CONFIG[tabela]
    sh = gc.open_by_key(cfg['spreadsheet_id']).worksheet(cfg['sheet_name'])
    todas = com_retry(lambda: sh.get_all_values(),
                      descricao=f'read lookup {tabela}')
    mapa = {}
    normaliza = cfg.get('normaliza_chave', False)
    col_chave, col_valor = _colunas(cfg, todas)
    for row in todas[1:]:  # pula header
        if len(row) < max(col_chave, col_valor):
            continue
        chave_raw = row[col_chave - 1].strip()
        valor     = row[col_valor - 1].strip()
        if not chave_raw or not valor:
            continue
        if normaliza:
            chave = re.sub(r'\D', '', chave_raw)
        else:
            chave = chave_raw
        if chave and chave not in mapa:
            mapa[chave] = valor
    if cfg.get('cab_chave_reserva'):
        _completar_com_reserva(mapa, cfg, todas, col_valor)

    with _CACHE_LOCK:
        _CACHE[tabela] = {'expira': _agora() + _CACHE_TTL_S, 'mapa': mapa}

    logger.info(f"[lookups] tabela={tabela} carregada com {len(mapa)} linhas")
    return mapa


# -----------------------------------------------------------------------------
# Lookups públicos
# -----------------------------------------------------------------------------

def codigo_centro_custo(gc, nome: str) -> Optional[str]:
    if not nome:
        return None
    mapa = _carregar_tabela(gc, 'base_cc')
    if nome in mapa:
        return mapa[nome]
    # tenta normalizado (sem acentos, lowercase)
    from .utils import normalizar_texto
    alvo = normalizar_texto(nome)
    for k, v in mapa.items():
        if normalizar_texto(k) == alvo:
            return v
    return None


def codigo_tipo_despesa(gc, nome: str) -> Optional[str]:
    """
    Busca código da categoria Omie por nome de Tipo de Despesa.

    Replica a fórmula original do Bases Resumo:
        =SUBSTITUIR(SEERRO(PROCV(F3,'Base Tipo de Despesa'!B:D,3,FALSO),""),"T","")
    O `SUBSTITUIR(..., "T", "")` remove o prefixo "T" do código Omie
    (ex: "T2.04.01" → "2.04.01"). O Omie rejeita o código se vier com "T".
    """
    if not nome:
        return None
    mapa = _carregar_tabela(gc, 'base_tipo_despesa')
    valor = mapa.get(nome)
    if valor is None:
        from .utils import normalizar_texto
        alvo = normalizar_texto(nome)
        for k, v in mapa.items():
            if normalizar_texto(k) == alvo:
                valor = v
                break
    if valor is None:
        return None
    # SUBSTITUIR(..., "T", "") — remove TODOS os "T" do código (idêntico ao Sheets)
    return valor.replace('T', '')


def codigo_cliente_omie(gc, cpf_cnpj: str) -> Optional[str]:
    """Busca por CPF/CNPJ. Retorna None se não cadastrado."""
    if not cpf_cnpj:
        return None
    chave = re.sub(r'\D', '', cpf_cnpj)
    if not chave:
        return None
    mapa = _carregar_tabela(gc, 'clientes_omie')
    # Tenta exatamente, depois sem zeros à esquerda
    if chave in mapa:
        return mapa[chave]
    chave_curta = chave.lstrip('0')
    for k, v in mapa.items():
        if k.lstrip('0') == chave_curta:
            return v
    return None


def sp_por_codigo_barras(gc, codigo: str) -> Optional[str]:
    """Retorna o ID da SP que já registrou esse código de barras (ou None)."""
    if not codigo:
        return None
    mapa = _carregar_tabela(gc, 'spsdda')
    if codigo in mapa:
        return mapa[codigo]
    # tenta sem ‘0’ à esquerda
    sem_zero = codigo.lstrip('0')
    for k, v in mapa.items():
        if k.lstrip('0') == sem_zero:
            return v
    return None


def invalidar_cache():
    """Limpa cache (chamado pelo testing ou manualmente)."""
    with _CACHE_LOCK:
        _CACHE.clear()
        _LOCKS_DE_CARGA.clear()


# -----------------------------------------------------------------------------
# Normalizador de código de barras (reaproveitado do atualizaspbotao)
# -----------------------------------------------------------------------------

def normalizar_codigo_barras(valor: str) -> str:
    s = (valor or '').strip()
    s = s.replace('INVALIDO', '').strip()
    if '-' in s:
        s = s[:s.index('-')]
    s = re.sub(r'\s', '', s)
    s = re.sub(r'[.,]', '', s)
    s = re.sub(r'\D', '', s)
    return s
