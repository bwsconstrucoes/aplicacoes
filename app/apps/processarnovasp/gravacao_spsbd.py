# -*- coding: utf-8 -*-
"""
gravacao_spsbd.py — A SP entra na SPsBD UMA vez, e só na linha DELA.

Usado pelo ProcessarNovaSP (SP nova) e pelo botão do Pipefy (atualizaspbotao),
porque os dois gravam na mesma aba e podem estar com a mesma SP ao mesmo tempo.

⚠️ Por que existe (24/12/2026): 47 SPs apareceram duas ou três vezes na SPsBD.
Repetir uma LEITURA é inofensivo; repetir um ACRÉSCIMO de linha, não: quando o
Google demora ou responde 5xx, a linha PODE ter entrado mesmo assim, e insistir
às cegas grava outra. Eram duas camadas insistindo (o `com_retry` e o patch do
gspread).
"""

import logging
import os
import threading
import time
from contextlib import contextmanager

import requests

from . import retry as retry_mod
from .utils import as_string

logger = logging.getLogger(__name__)

# Quantas linhas do FIM da SPsBD são conferidas. SP nova entra sempre no fim;
# ler a coluna A inteira (64 mil linhas) a cada SP gastaria tempo à toa.
LINHAS_CONFERIDAS = 3000

# Depois de resposta duvidosa, espera pelo menos isto antes de conferir: a linha
# pode estar entrando naquele instante, e conferir cedo demais diria "não entrou".
ESPERA_ANTES_DE_CONFERIR_S = 5.0

# Quanto uma gravação espera a outra DA MESMA SP terminar.
ESPERA_VEZ_S = float(os.getenv('SPSBD_ESPERA_VEZ_S', '60'))

_sps_gravando: set = set()
_vez = threading.Condition()


@contextmanager
def vez_da_sp(sp_id: str):
    """Uma gravação por vez NA MESMA SP; SPs diferentes não se esperam.

    Tem prazo de propósito: tranca sem prazo em volta de chamada ao Google foi o
    travamento de 21/12/2026. Vale dentro de um processo (`--workers 1`).
    """
    sobra = retry_mod._sobra_do_prazo()
    limite = ESPERA_VEZ_S if sobra is None else min(ESPERA_VEZ_S, max(sobra, 0))
    with _vez:
        if not _vez.wait_for(lambda: sp_id not in _sps_gravando, timeout=limite):
            raise RuntimeError(f'A SP {sp_id} já está sendo gravada na SPsBD por outra '
                               f'chamada. Nada foi gravado por esta; tente de novo.')
        _sps_gravando.add(sp_id)
    try:
        yield
    finally:
        with _vez:
            _sps_gravando.discard(sp_id)
            _vez.notify_all()


def resposta_duvidosa(e: Exception) -> bool:
    """Erro que vale nova tentativa. Queda de conexão conta: pode ter gravado."""
    return retry_mod._is_retryable(e) or isinstance(e, requests.exceptions.RequestException)


def recusado_por_cota(e: Exception) -> bool:
    """429: o Google recusou ANTES de executar — é certo que não gravou."""
    return getattr(getattr(e, 'response', None), 'status_code', None) == 429


def esperar_nova_tentativa(tentativa: int, e: Exception) -> bool:
    """Dorme antes da próxima tentativa. False = a espera não cabe no prazo."""
    espera = retry_mod._calcular_backoff(tentativa, exc=e,
                                         retry_after=retry_mod._extrair_retry_after(e))
    if not recusado_por_cota(e):
        espera = max(espera, ESPERA_ANTES_DE_CONFERIR_S)
    sobra = retry_mod._sobra_do_prazo()
    cabe = sobra is None or sobra > espera
    # Sem tempo para a espera inteira, só um respiro curto antes da conferência final.
    time.sleep(espera if cabe else 2)
    return cabe


def sp_ja_esta_na_aba(sh, sp_id: str) -> bool:
    """A SP já tem linha no fim da SPsBD? Uma leitura, só de um pedaço da coluna A."""
    # `row_count` vem de quando a planilha foi aberta; a aba pode ter crescido
    # desde então. Por isso a faixa não tem fim: vai até a última linha de agora.
    inicio = max(2, sh.row_count - LINHAS_CONFERIDAS)
    valores = sh.get(f'A{inicio}:A')
    if not any(linha and linha[0] for linha in valores):
        # Fim da aba em branco (alguém criou linhas vazias): aí, sim, lê tudo.
        valores = sh.get('A2:A')
    return any(linha and as_string(linha[0]) == sp_id for linha in valores)


def acrescentar_sp_uma_vez(sh, row: list, sp_id: str, conferir_antes: bool = True) -> bool:
    """Acrescenta a linha da SP sem nunca repeti-la. True = gravou agora.

    Cada tentativa manda UMA vez só (`prazo_do_google(0)` desliga a insistência
    de dentro) e, antes de mandar de novo, confere se a SP já entrou. Se não der
    para conferir, NÃO manda: falha avisada é melhor que SP duplicada.

    Chamar com a `vez_da_sp` na mão. `conferir_antes=False` é para quem acabou de
    procurar a SP na coluna A inteira.
    """
    if conferir_antes:
        try:
            if sp_ja_esta_na_aba(sh, sp_id):
                logger.warning(f'[spsbd] SP {sp_id} já está na SPsBD — não gravei de novo.')
                return False
        except Exception as e:  # noqa: BLE001 — nada foi mandado ainda: segue e grava
            logger.warning(f'[spsbd] SP {sp_id}: não deu para conferir antes de gravar ({e})')

    for tentativa in range(retry_mod.MAX_TENTATIVAS):
        try:
            with retry_mod.prazo_do_google(0):
                sh.append_row(row, value_input_option='USER_ENTERED',
                              insert_data_option='INSERT_ROWS')
            return True
        except Exception as e:
            if not resposta_duvidosa(e):
                raise
            logger.warning(f'[spsbd] SP {sp_id}: tentativa {tentativa + 1} sem confirmação '
                           f'do Google ({type(e).__name__}: {str(e)[:80]})')
            cabe = esperar_nova_tentativa(tentativa, e)
            # Conferência que falha sobe o erro dela: sem conferir, não se repete.
            if not recusado_por_cota(e) and sp_ja_esta_na_aba(sh, sp_id):
                logger.warning(f'[spsbd] SP {sp_id}: a linha tinha entrado, apesar do '
                               f'erro do Google — não repeti.')
                return True
            if not cabe or tentativa == retry_mod.MAX_TENTATIVAS - 1:
                raise
    raise RuntimeError(f'SP {sp_id}: sem tentativas de gravação')  # defensivo
