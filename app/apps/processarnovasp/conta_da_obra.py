# -*- coding: utf-8 -*-
"""
conta_da_obra.py — em qual conta corrente do Omie fica a previsão da SP.

Até 29/12/2026 toda SP nascia no Omie na Bradesco 7011-4: o número vinha fixo do
Make. A conta certa é a "Conta de Pagamento" da obra, na aba "C. Diários":

    obra ──(C. Diários)──► conta (50024-0) ──(BaseBancos)──► código da conta no Omie

Usado pelo lançamento de SP nova (processarnovasp) e pelo botão "Atualiza
Título" (atualizaspbotao). Os dois precisam da MESMA regra: se só o lançamento
acertasse, o primeiro clique no botão devolveria o título para a 7011.

⚑ NUNCA derruba o lançamento: sem obra, sem conta ou sem planilha, vale a conta
que o Make mandou, com aviso no log.
"""

import json
import logging
import re

from .lookups import _carregar_tabela
from .utils import as_string, limpar_colchetes, normalizar_texto

logger = logging.getLogger(__name__)

# "0624 | 0050024-0 | Conta-Corrente" → 50024-0
_CONTA_ENTRE_BARRAS = re.compile(r'\|\s*0*(\d+-[0-9A-Za-z])\s*\|')
# "Bradesco - 50024-0" → 50024-0   (a "Aplicação" tem o mesmo número e fica fora)
_CONTA_NO_FIM = re.compile(r' - 0*(\d+-[0-9A-Za-z])$')


def _conta_da_obra(gc, obra: str) -> str:
    alvo = normalizar_texto(obra)
    for nome, texto in _carregar_tabela(gc, 'conta_da_obra').items():
        if normalizar_texto(nome) == alvo:
            achado = _CONTA_ENTRE_BARRAS.search(texto)
            return achado.group(1) if achado else ''
    return ''


def _codigo_no_omie(gc, conta: str) -> str:
    for nome, codigo in _carregar_tabela(gc, 'base_bancos').items():
        if 'aplica' in nome.lower():
            continue
        achado = _CONTA_NO_FIM.search(nome.strip())
        if achado and achado.group(1) == conta:
            return as_string(codigo)
    return ''


def _obras_do_rateio_multiplo(rateio) -> list:
    """Nomes das obras do Rateio Múltiplo, da maior fatia para a menor."""
    txt = as_string(rateio).replace('\\"', '"')
    m = re.search(r'"distribuicao"\s*:\s*(\[.*?\])', txt, re.DOTALL)
    if not m:
        return []
    try:
        itens = [d for d in json.loads(m.group(1)) if isinstance(d, dict)]
    except ValueError:
        return []

    def fatia(d):
        try:
            return float(str(d.get('nPerDep') or 0).replace(',', '.'))
        except ValueError:
            return 0.0

    return [as_string(d.get('cDesDep')) for d in sorted(itens, key=fatia, reverse=True)]


def conta_omie(gc, centros, rateio_multiplo, padrao) -> str:
    """O código da conta corrente do Omie para esta SP.

    `centros` é a lista de centros de custo na ordem do card. SP rateada segue a
    PRIMEIRA obra (título tem uma conta só); sem centro no card, segue a maior
    fatia do rateio múltiplo.
    """
    padrao = as_string(padrao)
    obras = [limpar_colchetes(c) for c in (centros or [])]
    obras = [o for o in obras if o] or _obras_do_rateio_multiplo(rateio_multiplo)
    obras = [o for o in obras if o]
    if not obras:
        logger.warning('[conta_da_obra] SP sem centro de custo — fica a conta padrão')
        return padrao
    try:
        conta = _conta_da_obra(gc, obras[0])
        codigo = _codigo_no_omie(gc, conta) if conta else ''
    except Exception as e:  # noqa: BLE001 — a conta não pode impedir o lançamento
        logger.warning(f'[conta_da_obra] não consegui ler a planilha ({e}) — '
                       f'fica a conta padrão')
        return padrao
    if not codigo:
        logger.warning(f'[conta_da_obra] obra {obras[0]!r} (conta {conta or "vazia"}) '
                       f'sem código no Omie — fica a conta padrão')
        return padrao
    logger.info(f'[conta_da_obra] obra {obras[0]} → conta {conta} ({codigo})')
    return codigo
