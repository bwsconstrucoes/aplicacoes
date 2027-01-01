# -*- coding: utf-8 -*-
"""
core.py — Orquestração principal do processarnovasp.

Equivalente ao router raiz do Make (módulo 6) + sub-roteadores 649/729/706/608.

Fluxo:
  1. Determina ROTA (transferencia | pagamento_futuro | padrao)
  2. Telemetria (cosmético, módulo 704)
  3. Executa ramo apropriado:
     - transferencia       → Pipefy 607 + SPsBD 489 + Log 731
     - pagamento_futuro    → Boleto + Pipefy 628 + SPsBD 642 + DDA + Log 738
     - padrao              → Boleto + Rateio + (vincular pedido)
                              + Omie (cliente+título) + Pipefy 601/613
                              + SPsBD 411/626 ou FalhaProcessar
                              + DDA + Log 738
                              + cancelar SP se boleto duplicado
"""

import os
import json
import logging
from base64 import b64decode

import gspread
from google.oauth2.service_account import Credentials

from .utils import as_string, to_number_br
from .retry import prazo_do_google
from .lookups import normalizar_codigo_barras
from . import rateio as rateio_mod
from . import boleto as boleto_mod
from . import omie as omie_mod
from . import pipefy as pipefy_mod
from . import sheets as sheets_mod
from . import pedidos as pedidos_mod
from . import notify as notify_mod
from . import payload_adapter
from .conta_da_obra import conta_omie

logger = logging.getLogger(__name__)

# Teto de tempo do ProcessarNovaSP INTEIRO (21/12/2026).
# ⚠️ Por que existe: em 21/12 cinco chamadas desta rota tomaram CINCO das seis
# linhas de atendimento da web, a mais velha por 13 minutos (778 s), e o sistema
# ficou com uma linha só para a empresa toda. A causa são duas camadas de
# insistência empilhadas (esta e a do gspread), que se multiplicam. O teto não
# acelera nada: impede que uma SP lenta vire o sistema parado.
PRAZO_TOTAL_S = float(os.getenv("PROCESSARNOVASP_PRAZO_TOTAL_S", "180"))

# Gravar uma parcela é uma leitura curta e um envio: não precisa do teto inteiro.
PRAZO_PARCELA_S = float(os.getenv("PROCESSARNOVASP_PRAZO_PARCELA_S", "60"))

SCOPES = [
    'https://www.googleapis.com/auth/spreadsheets',
    'https://www.googleapis.com/auth/drive',
]

# Só para escolher a conta corrente da parcela. Curto: passou disso, fica a reserva.
PRAZO_CONTA_S = float(os.getenv("PROCESSARNOVASP_PRAZO_CONTA_S", "20"))

# Bradesco 7011-4: a reserva de quando a conta da obra não pode ser descoberta.
CONTA_RESERVA = '583772104'

CONFIG = {
    'SECRET': os.getenv('PROCESSARNOVASP_SECRET', ''),
}


def _get_gc():
    creds_b64 = os.getenv('GOOGLE_CREDENTIALS_BASE64', '')
    if not creds_b64:
        raise RuntimeError('GOOGLE_CREDENTIALS_BASE64 não configurado.')
    creds_dict = json.loads(b64decode(creds_b64).decode('utf-8'))
    creds = Credentials.from_service_account_info(creds_dict, scopes=SCOPES)
    return gspread.authorize(creds)


# -----------------------------------------------------------------------------
# Validação
# -----------------------------------------------------------------------------

def validar_payload(payload: dict):
    if not payload:
        raise ValueError('Payload vazio.')
    secret_esperado = CONFIG['SECRET']
    if secret_esperado and payload.get('secret') != secret_esperado:
        raise ValueError('Secret inválido.')
    # id pode estar em payload['id'] (top-level Make ou formato plano)
    if not as_string(payload.get('id')):
        raise ValueError('Campo id é obrigatório.')

    # Este módulo processa APENAS SPs de 1x parcela.
    # SPs parceladas devem ir para o cenário "Processar SPs Parceladas".
    qtd_parc = as_string(payload.get('QuantidadeParcelas') or '').strip()
    if qtd_parc and qtd_parc not in ('', '1', '1x', 'Boleto', 'Único', 'Unico', 'À Vista'):
        # Tenta parsear o número de parcelas — se conseguir e for >1, rejeita
        n = None
        try:
            n = int(qtd_parc.split('x')[0].strip())
        except (ValueError, AttributeError):
            n = None  # campo livre, deixa passar
        if n is not None and n > 1:
            raise ValueError(
                f'SP {payload.get("id")} tem {n} parcelas. '
                f'Este endpoint processa apenas SPs de 1x — '
                f'use o cenário "Processar SPs Parceladas".'
            )


def _determinar_rota(payload: dict) -> str:
    procedimento = as_string(payload.get('Procedimento') or '')
    pag_futuro   = as_string(payload.get('PagamentoFuturoPedido') or '')
    antecipacao  = as_string(payload.get('AntecipacaoEntradaPedido') or '')

    if procedimento == 'Transferência de Recursos':
        return 'transferencia'
    if pag_futuro == 'Sim' or antecipacao == 'Sim':
        return 'pagamento_futuro'
    return 'padrao'


# -----------------------------------------------------------------------------
# Entrada principal
# -----------------------------------------------------------------------------

def gravar_parcela(celulas: dict) -> dict:
    with prazo_do_google(PRAZO_PARCELA_S):
        return sheets_mod.inserir_parcela_spsbd(_get_gc(), celulas)


def conta_das_obras(obras: list) -> str:
    """Conta corrente do Omie para estas obras. Nunca falha: na dúvida, a reserva."""
    try:
        with prazo_do_google(PRAZO_CONTA_S):
            return conta_omie(_get_gc(), obras, '', CONTA_RESERVA)
    except Exception:  # noqa: BLE001 — a conta não pode impedir a parcela
        logger.exception('[conta_da_obra] consulta falhou — fica a conta padrão')
        return CONTA_RESERVA


def executar(payload: dict) -> dict:
    with prazo_do_google(PRAZO_TOTAL_S):
        return _executar_com_prazo(payload)


def _executar_com_prazo(payload: dict) -> dict:
    # Adapta payload do Make (estrutura nested com 'fields') para chaves planas
    payload = payload_adapter.adaptar(payload)

    gc = _get_gc()
    result = {'secoes': {}}

    rota = _determinar_rota(payload)
    result['rota'] = rota
    logger.info(f'[core] SP={payload.get("id")} rota={rota}')

    # Dispatch
    if rota == 'transferencia':
        return _executar_transferencia(gc, payload, result)
    try:
        if rota == 'pagamento_futuro':
            return _executar_pagamento_futuro(gc, payload, result)
        return _executar_padrao(gc, payload, result)
    finally:
        _observar_contas_misturadas(gc, payload)


def _observar_contas_misturadas(gc, payload: dict) -> None:
    """CONTAS MISTURADAS, ETAPA 1 (01/01/2027): SÓ OBSERVA. Roda a regra única
    (`contas_misturadas.analisar`) e guarda no banco da Análise de SPs o que TERIA
    acontecido — nada muda no card, no Make, na planilha ou no Omie.

    Depois da SP criada, e não antes: não atrasa nem arrisca a criação, e a aba
    C. Diários já está guardada em memória (o lançamento acabou de lê-la para a conta
    do Omie) — nenhuma ida a mais ao Google. NUNCA levanta."""
    try:
        from app.apps.analisesps.contas_misturadas_obs import observar_do_card
        observar_do_card(payload, gc, origem='criacao')
    except Exception:  # noqa: BLE001 — observação nunca derruba a criação
        logger.exception('[contas_misturadas] observação falhou')


# -----------------------------------------------------------------------------
# ROTA: Transferência de Recursos
# -----------------------------------------------------------------------------

def _executar_transferencia(gc, payload: dict, result: dict) -> dict:
    # Abre PLANILHA_PRINCIPAL uma única vez — reutilizado por SPsBD e Log
    ss = gc.open_by_key(sheets_mod.PLANILHA_PRINCIPAL)

    # 1. Pipefy: title + autorização + etiqueta (modulo 607)
    try:
        result['secoes']['pipefy'] = pipefy_mod.atualizar_card_transferencia(payload)
    except Exception as e:
        logger.exception('[transferencia] falha Pipefy')
        result['secoes']['pipefy'] = {'ok': False, 'erro': str(e)}

    # 2. SPsBD addRow (modulo 489)
    try:
        result['secoes']['spsbd'] = sheets_mod.inserir_spsbd(
            gc, payload, rota='transferencia', ss=ss
        )
    except Exception as e:
        logger.exception('[transferencia] falha SPsBD após retries')
        result['secoes']['spsbd'] = {'ok': False, 'erro': str(e)}
        notify_mod.alertar_falha_log(payload.get('id'))

    # 3. Rateio (sem Omie — mas usamos a saída pra montar log com CONS)
    # Com o Log desligado, o rateio não serve a mais nada nesta rota.
    if not sheets_mod.LOG_ATIVO:
        result['secoes']['log'] = {'ok': True, 'pulado': True, 'motivo': 'Aba Log desativada'}
        return result
    try:
        rat = rateio_mod.calcular(payload, gc)
        result['secoes']['rateio'] = rat
        # 4. Log
        result['secoes']['log'] = sheets_mod.inserir_log(gc, payload, rat['descritivo'], ss=ss)
    except Exception as e:
        logger.exception('[transferencia] falha Log')
        result['secoes']['log'] = {'ok': False, 'erro': str(e)}
        notify_mod.alertar_falha_log(payload.get('id'))

    return result


# -----------------------------------------------------------------------------
# ROTA: Pagamento Futuro / Antecipação
# -----------------------------------------------------------------------------

def _executar_pagamento_futuro(gc, payload: dict, result: dict) -> dict:
    ss = gc.open_by_key(sheets_mod.PLANILHA_PRINCIPAL)

    # 1. Rateio (só pra ter descritivo)
    try:
        rat = rateio_mod.calcular(payload, gc)
        result['secoes']['rateio'] = rat
    except Exception as e:
        logger.exception('[pag_futuro] falha Rateio')
        result['secoes']['rateio'] = {'ok': False, 'erro': str(e)}
        rat = {'descritivo': {'centros_nomes': [], 'valores_cc': [0]*5, 'sp_duplicada': ''}}

    sp_duplicada = rat.get('descritivo', {}).get('sp_duplicada', '') or rat.get('saida', {}).get(21, '')

    # 2. Boleto: valida + adiciona em SPsDDA (se não duplicado)
    try:
        bol = boleto_mod.secao_boleto(payload, ss, sp_duplicada=sp_duplicada)
        result['secoes']['boleto'] = bol
    except Exception as e:
        logger.exception('[pag_futuro] falha boleto')
        result['secoes']['boleto'] = {'ok': False, 'erro': str(e), 'executado': False}
        bol = {}

    # 3. Pipefy (módulo 628) — atualiza title + etiqueta especial + boleto data
    try:
        result['secoes']['pipefy'] = pipefy_mod.atualizar_card_pagamento_futuro(payload, bol)
    except Exception as e:
        logger.exception('[pag_futuro] falha Pipefy')
        result['secoes']['pipefy'] = {'ok': False, 'erro': str(e)}

    # 4. SPsBD (módulo 642)
    try:
        result['secoes']['spsbd'] = sheets_mod.inserir_spsbd(
            gc, payload, rota='pagamento_futuro', boleto_secao=bol, ss=ss
        )
    except Exception as e:
        logger.exception('[pag_futuro] falha SPsBD após retries')
        result['secoes']['spsbd'] = {'ok': False, 'erro': str(e)}
        notify_mod.alertar_falha_log(payload.get('id'))

    # 5. Log (módulo 738)
    try:
        result['secoes']['log'] = sheets_mod.inserir_log(gc, payload, rat['descritivo'], ss=ss)
    except Exception as e:
        logger.exception('[pag_futuro] falha Log')
        result['secoes']['log'] = {'ok': False, 'erro': str(e)}
        notify_mod.alertar_falha_log(payload.get('id'))

    return result


# -----------------------------------------------------------------------------
# ROTA: Padrão (vai pro Omie)
# -----------------------------------------------------------------------------

def _executar_padrao(gc, payload: dict, result: dict) -> dict:
    ss = gc.open_by_key(sheets_mod.PLANILHA_PRINCIPAL)

    # 1. Rateio (substitui Bases Resumo)
    try:
        rat = rateio_mod.calcular(payload, gc)
        result['secoes']['rateio'] = rat
    except Exception as e:
        logger.exception('[padrao] falha Rateio')
        raise

    sp_duplicada = rat['descritivo']['sp_duplicada']

    # 2. Se boleto duplicado: cria card "Cancelar SP" e finaliza sem ir pro Omie
    if sp_duplicada:
        try:
            result['secoes']['cancelar_card'] = pipefy_mod.criar_card_cancelar_sp(payload, sp_duplicada)
        except Exception as e:
            logger.exception('[padrao] falha cancelar_card')
            result['secoes']['cancelar_card'] = {'ok': False, 'erro': str(e)}
        result['secoes']['boleto'] = {'executado': True, 'duplicado': True,
                                       'sp_duplicada': sp_duplicada, 'valido': None}
        return result

    # 3. Boleto: valida + adiciona em SPsDDA
    try:
        bol = boleto_mod.secao_boleto(payload, ss, sp_duplicada='')
        result['secoes']['boleto'] = bol
    except Exception as e:
        logger.exception('[padrao] falha boleto')
        result['secoes']['boleto'] = {'ok': False, 'erro': str(e), 'executado': False}
        bol = {}

    # 4. Vinculação a pedidos de compra (se houver)
    try:
        ped = pedidos_mod.vincular(payload, gc)
        result['secoes']['pedido'] = ped
    except Exception as e:
        logger.exception('[padrao] falha pedido')
        result['secoes']['pedido'] = {'ok': False, 'erro': str(e), 'executado': False}

    # 5. Omie (cliente + título) — só se tiver credenciais
    omie_ok = False
    if as_string(payload.get('omieAppKey')) and as_string(payload.get('omieAppSecret')):
        try:
            # A previsão nasce na conta de pagamento da OBRA, não na 7011 fixa.
            payload['omieIdContaCorrente'] = conta_omie(
                gc, [payload.get(f'CentroCusto{i}') for i in range(1, 6)],
                payload.get('RateioMultiplo'), payload.get('omieIdContaCorrente'))
            omie_secao = omie_mod.secao_omie(payload, rat['saida'], rat['descritivo'])
            result['secoes']['omie'] = omie_secao
            omie_ok = omie_secao.get('ok')
        except Exception as e:
            logger.exception('[padrao] falha Omie')
            result['secoes']['omie'] = {'ok': False, 'erro': str(e), 'falha': True}
    else:
        result['secoes']['omie'] = {
            'ok': False, 'ignorado': True,
            'motivo': 'omieAppKey/omieAppSecret não enviados.',
        }

    # 6. Pós-Omie — 3 RAMOS INDEPENDENTES (replica routers 225/612 do Make)
    #
    # No Make, cada rota tem seu próprio filtro e podem rodar em paralelo.
    # Filtros exatos extraídos do blueprint:
    #
    #   Rota A (601/613 — Pipefy):
    #       statusCode == 200  (sucesso HTTP)
    #   Rota B (411/626 — SPsBD):
    #       faultstring NÃO CONTÉM "Lançamento já cadastrado"
    #       → roda em sucesso E em falha não-duplicidade
    #   Rota C (721/723 — FalhaProcessar):
    #       faultstring CONTÉM "API bloqueada" OU statusCode != 200
    #       → roda em QUALQUER erro HTTP
    omie_secao = result['secoes']['omie']
    titulo     = omie_secao.get('titulo') or {}
    status_http = titulo.get('codigo_status_http') or 0
    faultstring = as_string(titulo.get('mensagem') or '')

    omie_http_ok  = (status_http == 200)
    is_duplicidade = bool(omie_secao.get('duplicado'))
    is_api_bloqueada = 'API bloqueada' in faultstring

    # ---- Rota A: Pipefy (só se HTTP 200) ----
    if omie_http_ok:
        ped_vinc = result['secoes'].get('pedido', {}).get('pedidos_vinculados') or []
        try:
            result['secoes']['pipefy'] = pipefy_mod.atualizar_card_pos_omie(
                payload, omie_secao, bol, pedidos_vinculados=ped_vinc
            )
        except Exception as e:
            logger.exception('[padrao] falha Pipefy')
            result['secoes']['pipefy'] = {'ok': False, 'erro': str(e)}

    # ---- Rota B: SPsBD (em tudo EXCETO duplicidade real) ----
    if not is_duplicidade:
        try:
            result['secoes']['spsbd'] = sheets_mod.inserir_spsbd(
                gc, payload, rota='padrao', omie_secao=omie_secao,
                boleto_secao=bol, ss=ss
            )
        except Exception as e:
            logger.exception('[padrao] falha SPsBD após retries')
            result['secoes']['spsbd'] = {'ok': False, 'erro': str(e)}
            notify_mod.alertar_falha_log(payload.get('id'))
    else:
        result['secoes']['spsbd'] = {
            'ok': False, 'pulado': True,
            'motivo': 'Título já cadastrado no Omie (duplicidade)',
        }

    # ---- Rota C: FalhaProcessar (em qualquer erro HTTP) ----
    if not omie_http_ok or is_api_bloqueada:
        try:
            motivo = ('API bloqueada por consumo indevido' if is_api_bloqueada
                      else 'Cadastrar Título Omie')
            result['secoes']['falha_processar'] = sheets_mod.registrar_falha_processar(
                gc, payload, motivo=motivo, ss=ss
            )
        except Exception as e:
            logger.exception('[padrao] falha FalhaProcessar')
            result['secoes']['falha_processar'] = {'ok': False, 'erro': str(e)}

    # 9. Log (módulo 738) — sempre roda, exceto em duplicidade real
    if not is_duplicidade:
        try:
            result['secoes']['log'] = sheets_mod.inserir_log(
                gc, payload, rat['descritivo'], ss=ss
            )
        except Exception as e:
            logger.exception('[padrao] falha Log')
            result['secoes']['log'] = {'ok': False, 'erro': str(e)}
            notify_mod.alertar_falha_log(payload.get('id'))
    else:
        result['secoes']['log'] = {
            'ok': False, 'pulado': True,
            'motivo': 'Título já cadastrado no Omie (duplicidade)',
        }

    return result
