# -*- coding: utf-8 -*-
from __future__ import annotations

from typing import List, Dict, Any

import os
import requests

from .utils import as_string
from .pipefy import get_field_value, get_current_phase


from app.apps.zapi_base import url_da_instancia

_DESLIGADO = ('0', 'false', 'nao', 'não', 'off')


def _wa_ativo() -> bool:
    """Canal WhatsApp ligado? (env NOTIFICAR_WHATSAPP, padrão ligado)"""
    return os.getenv('NOTIFICAR_WHATSAPP', '1').strip().lower() not in _DESLIGADO


def _tg_espelho(phone: str, message: str = '', arquivo_url: str = None,
                nome_arquivo: str = None) -> dict:
    """Espelho Telegram via módulo compartilhado (lookup na aba TelegramID).
    O toggle NOTIFICAR_TELEGRAM é aplicado dentro do notificador."""
    try:
        from app.apps.notificador import enviar_telegram
        return enviar_telegram(telefone=phone, mensagem=message,
                               arquivo_url=arquivo_url,
                               nome_arquivo=nome_arquivo)
    except Exception as e:
        return {'ok': False, 'erro': str(e)}


def resolve_zapi_auth(payload: dict | None = None) -> dict:
    """Resolve credenciais Z-API por payload ou variáveis de ambiente do Render.

    Prioridade:
    1) payload.zapi.instance_id / api_token / client_token
    2) payload.zapi_instance_id / zapi_api_token / zapi_client_token
    3) env ZAPI_INSTANCE_ID / ZAPI_API_TOKEN / ZAPI_CLIENT_TOKEN
    """
    payload = payload or {}
    zapi = payload.get('zapi') or {}
    return {
        'instanceId': as_string(zapi.get('instance_id') or zapi.get('instanceId') or payload.get('zapi_instance_id') or payload.get('instanceId') or os.getenv('ZAPI_INSTANCE_ID', '')),
        'apiToken': as_string(zapi.get('api_token') or zapi.get('apiToken') or payload.get('zapi_api_token') or payload.get('apiToken') or os.getenv('ZAPI_API_TOKEN', '')),
        'clientToken': as_string(zapi.get('client_token') or zapi.get('clientToken') or payload.get('zapi_client_token') or payload.get('clientToken') or os.getenv('ZAPI_CLIENT_TOKEN', '')),
    }


def validate_zapi_auth(auth: dict) -> str:
    missing = []
    if not auth.get('instanceId'):
        missing.append('ZAPI_INSTANCE_ID')
    if not auth.get('apiToken'):
        missing.append('ZAPI_API_TOKEN')
    if not auth.get('clientToken'):
        missing.append('ZAPI_CLIENT_TOKEN')
    return ', '.join(missing)


def _zapi_headers(auth: dict) -> dict:
    return {'Client-Token': as_string(auth.get('clientToken'))}


def send_text(auth: dict, phone: str, message: str) -> dict:
    # --- Canal WhatsApp (Z-API), respeitando o toggle ---
    if _wa_ativo():
        # Z-API ou a ponte própria: decidido em app/apps/zapi_base.py
        base = url_da_instancia(as_string(auth.get('instanceId')), as_string(auth.get('apiToken')))
        try:
            resp = requests.post(
                base + '/send-text',
                json={'phone': phone, 'message': message},
                headers=_zapi_headers(auth),
                timeout=20,
            )
            try:
                body = resp.json()
            except Exception:
                body = resp.text
            wa = {'ok': resp.status_code == 200, 'status': resp.status_code, 'body': body}
        except Exception as e:
            wa = {'ok': False, 'status': 0, 'error': str(e)}
    else:
        wa = {'ok': None, 'status': 0, 'detalhe': 'canal desativado (NOTIFICAR_WHATSAPP=0)'}

    # --- Canal Telegram (espelho) ---
    tg = _tg_espelho(phone, message=message)

    return {'ok': bool(wa.get('ok')) or bool(tg.get('ok')),
            'status': wa.get('status', 0), 'body': wa.get('body'),
            'whatsapp': wa, 'telegram': tg}


def send_document(auth: dict, phone: str, document_url: str, file_name: str, doc_type: str = 'pdf') -> dict:
    # --- Canal WhatsApp (Z-API), respeitando o toggle ---
    if _wa_ativo():
        # Z-API ou a ponte própria: decidido em app/apps/zapi_base.py
        base = url_da_instancia(as_string(auth.get('instanceId')), as_string(auth.get('apiToken')))
        try:
            resp = requests.post(
                f'{base}/send-document/{doc_type}',
                json={'phone': phone, 'document': document_url, 'fileName': file_name},
                headers=_zapi_headers(auth),
                timeout=30,
            )
            try:
                body = resp.json()
            except Exception:
                body = resp.text
            wa = {'ok': resp.status_code == 200, 'status': resp.status_code, 'body': body}
        except Exception as e:
            wa = {'ok': False, 'status': 0, 'error': str(e)}
    else:
        wa = {'ok': None, 'status': 0, 'detalhe': 'canal desativado (NOTIFICAR_WHATSAPP=0)'}

    # --- Canal Telegram (espelho) ---
    nome_tg = file_name if '.' in as_string(file_name) else f'{file_name}.{doc_type}'
    tg = _tg_espelho(phone, message='', arquivo_url=document_url,
                     nome_arquivo=nome_tg)

    return {'ok': bool(wa.get('ok')) or bool(tg.get('ok')),
            'status': wa.get('status', 0), 'body': wa.get('body'),
            'whatsapp': wa, 'telegram': tg}


def send_messages_batch(auth: dict, messages: List[Dict[str, Any]]) -> List[dict]:
    """Envia lista de mensagens (text ou document) sequencialmente."""
    results = []
    for msg in messages:
        if not msg.get('enabled', True):
            results.append({'skipped': True})
            continue
        phone = as_string(msg.get('phone'))
        if not phone or len(phone.replace('+', '').replace(' ', '')) <= 4:
            results.append({'skipped': True, 'reason': 'phone_invalido'})
            continue
        msg_type = as_string(msg.get('type', 'text'))
        if msg_type == 'text':
            results.append(send_text(auth, phone, as_string(msg.get('message'))))
        elif msg_type == 'document':
            results.append(send_document(
                auth, phone,
                document_url=as_string(msg.get('documentUrl') or msg.get('document')),
                file_name   =as_string(msg.get('fileName') or 'Comprovante.pdf'),
                doc_type    =as_string(msg.get('docType') or 'pdf'),
            ))
        else:
            results.append({'skipped': True, 'reason': f'type_desconhecido: {msg_type}'})
    return results


def texto_informacao_de_pagamento(*, sp, data_pagamento, solicitante, centro_custo, descricao,
                                   forma_pagamento) -> str:
    """O texto "Informação de Pagamento" — UM lugar só. Usado pela baixa (para
    o responsável e para a cópia da obra) e pelo "Enviar ao grupo" do registro
    pago no Análise de SPs (02/12/2026), para os três dizerem a mesma coisa."""
    return (
        f'*Informação de Pagamento*\n\n'
        f'*Nº da SP:* {sp}\n'
        f'Data do Pagamento: {data_pagamento}\n'
        f'Solicitante: {solicitante}\n'
        f'Centro de Custo: {centro_custo}\n'
        f'Descrição: {(descricao or "")[:255]}\n'
        f'Forma de Pagamento: {forma_pagamento}'
    )


def dados_do_pagamento(plan) -> Dict[str, Any]:
    """O texto "Informação de Pagamento", o link do PDF e os centros de custo
    de uma SP baixada. Separado em 02/12/2026 para a cópia do comprovante
    (Mensagens › Encaminhar comprovantes) mandar EXATAMENTE o mesmo texto que
    o responsável recebe — o texto continua nascendo num lugar só."""
    card_info = plan.responses.get('pipefy_card_info')
    rec = plan.receipt
    resp_field = get_field_value(card_info, 'Responsável pela Solicitação')

    # Centros de custo concatenados
    ccs = []
    for i in range(1, 6):
        cc = get_field_value(card_info, f'Centro de Custo {i}')
        if cc:
            # Remove brackets do Pipefy: ["Valor"] → Valor
            cc = cc.strip('[]"\'')
            ccs.append(cc)
    sp = getattr(plan.match, 'sp', None)
    centro_custo_str = ' - '.join(ccs) if ccs else (getattr(sp, 'centro_custo', '') or '')

    descricao = get_field_value(card_info, 'Descrição da Despesa') or getattr(sp, 'descricao', '') or ''
    descricao = descricao[:255]

    # Os centros para achar a OBRA da cópia (02/12/2026): os do card do Pipefy
    # E o da SPsBD — o código da obra, como o Análise de SPs usa. Na baixa "só
    # na planilha" o card nem é lido, e sem a SPsBD a cópia ficaria sem obra.
    centros = list(ccs)
    cc_planilha = (getattr(sp, 'centro_custo', '') or '').strip()
    if cc_planilha and cc_planilha not in centros:
        centros.append(cc_planilha)

    mensagem = texto_informacao_de_pagamento(
        sp=plan.match.id, data_pagamento=rec.data_pagamento, solicitante=_strip_brackets(resp_field),
        centro_custo=centro_custo_str, descricao=descricao,
        forma_pagamento=rec.forma_pagamento or rec.tipo_comprovante)
    link = rec.drive_link.replace('?dl=0', '?dl=1').replace('&dl=0', '&dl=1') if rec.drive_link else ''
    return {'mensagem': mensagem, 'link': link, 'centros': centros}


def build_whatsapp_messages(plan, payload: dict) -> List[Dict[str, Any]]:
    """Monta a lista de mensagens a enviar para o responsável pela SP.

    Replica a lógica do módulo 1847 do Make:
    - Mensagem de texto com dados do pagamento
    - PDF do comprovante
    - Mensagem para o Requerente (se houver)
    """
    card_info = plan.responses.get('pipefy_card_info')
    resp_field = get_field_value(card_info, 'Responsável pela Solicitação')
    telefone_resp = _extract_phone(resp_field)

    if not telefone_resp:
        return []

    pagamento = dados_do_pagamento(plan)
    mensagem = pagamento['mensagem']

    msgs: List[Dict[str, Any]] = [
        {
            'enabled': True,
            'type': 'text',
            'phone': telefone_resp,
            'message': mensagem,
        },
    ]

    # Comprovante em PDF
    link_comprovante = pagamento['link']
    if link_comprovante:
        msgs.append({
            'enabled': True,
            'type': 'document',
            'docType': 'pdf',
            'phone': telefone_resp,
            'documentUrl': link_comprovante.replace('?dl=0', '?dl=1').replace('&dl=0', '&dl=1'),
            'fileName': 'Comprovante de Pagamento',
        })

    # Requerente (se houver)
    requerente_field = get_field_value(card_info, 'Requerente')
    telefone_req = _extract_phone(requerente_field)
    if telefone_req and telefone_req != telefone_resp:
        msgs.append({
            'enabled': True,
            'type': 'text',
            'phone': telefone_req,
            'message': mensagem,
        })
        if link_comprovante:
            msgs.append({
                'enabled': True,
                'type': 'document',
                'docType': 'pdf',
                'phone': telefone_req,
                'documentUrl': link_comprovante.replace('?dl=0', '?dl=1').replace('&dl=0', '&dl=1'),
                'fileName': 'Comprovante de Pagamento',
            })

    return msgs


def _extract_phone(field_value: str) -> str:
    """Extrai o telefone do formato Pipefy: ["Nome - 85999999999"] → 5585999999999"""
    v = as_string(field_value).strip('[]"\'')
    if ' - ' in v:
        phone = v.split(' - ', 1)[1].strip()
    else:
        phone = v.strip()
    digits = ''.join(c for c in phone if c.isdigit())
    if len(digits) <= 4:
        return ''
    if not digits.startswith('55'):
        digits = '55' + digits
    return digits


def _strip_brackets(value: str) -> str:
    """Remove brackets do formato Pipefy: ["Valor"] → Valor"""
    return as_string(value).strip('[]"\'')
