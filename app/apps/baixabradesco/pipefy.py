# -*- coding: utf-8 -*-
from __future__ import annotations

import os
from typing import List, Optional, Dict, Any

import requests

from .utils import as_string

PIPEFY_URL = 'https://api.pipefy.com/graphql'
PHASE_PAGO_ALIMENTAR_OMIE = '309521694'

# ⚠️ A FASE DA BAIXA PARCIAL — 24/12/2026.
#
# Não é fase nova: o cenário do Make *"FIN - Solicitações Financeiro - SPs - Card
# Concluído"* já move o card para cá há mais de um ano, quando o pagamento é
# parcelado e ainda falta parcela (módulo 1021, pipe SOLICITAÇÃO DE PAGAMENTO).
# O robô é que não conhecia o caminho e mandava tudo para "Pago / Alimentar
# Omie", inclusive o que estava pago pela metade.
PHASE_PAGO_PARCIAL = '332876373'

# O card já tem a estrutura de até SEIS pagamentos na fase Realizar Pagamento, e
# é a mesma que a equipe preenche à mão. O robô passa a escrever na parcela
# certa em vez de sempre na primeira.
#
# ⚠️ Os IDs destes campos NÃO são adivinhados: são lidos do próprio card, pelo
# rótulo (`_id_do_campo`). Campo cujo ID o Pipefy não devolver é PULADO e
# relatado — escrever em ID chutado seria gravar no campo errado de um card de
# pagamento.
ROTULOS_DA_PARCELA = {
    2: ('Valor Total 2º Pagamento', 'Data 2º Pagamento', 'Banco 2º Pagamento',
        'Acréscimos 2º Pagamento', 'Comprovante 2º Pagamento'),
    3: ('Valor Total 3º Pagamento', 'Data 3º Pagamento', 'Banco 3º Pagamento',
        'Acréscimos 3º Pagamento', 'Comprovante 3º Pagamento'),
    4: ('Valor Total 4º Pagamento', 'Data 4º Pagamento', 'Banco 4º Pagamento',
        'Acréscimos 4º Pagamento', 'Comprovante 4º Pagamento'),
    5: ('Valor Total 5º Pagamento', 'Data 5º Pagamento', 'Banco 5º Pagamento',
        'Acréscimos 5º Pagamento', 'Comprovante 5º Pagamento'),
    6: ('Valor Total 6º Pagamento', 'Data 6º Pagamento', 'Banco 6º Pagamento',
        'Acréscimos 6º Pagamento', 'Comprovante 6º Pagamento'),
}

ROTULOS_DOS_COMPROVANTES = (
    'Comprovante 1º Pagamento', 'Comprovante 2º Pagamento', 'Comprovante 3º Pagamento',
    'Comprovante 4º Pagamento', 'Comprovante 5º Pagamento', 'Comprovante 6º Pagamento',
)

# Campos buscados no get em lote — usados para montar a mensagem WhatsApp e verificar fase
FIELDS_TO_FETCH = [
    'Código Lançamento Integração Omie',
    'Selecione o Procedimento',
    'Automação Form',
    'Etiquetas',
    'Pedido de Suprimentos',
    'Responsável pela Solicitação',
    'Centro de Custo 1',
    'Centro de Custo 2',
    'Centro de Custo 3',
    'Centro de Custo 4',
    'Centro de Custo 5',
    'Descrição da Despesa',
    'Data do Pagamento',
    'Valor Total Pago',
    'Requerente',
    'Conexão DC ID1',
    'Conexão DC ID2',
    'Conexão DC ID3',
    'Conexão DC ID4',
    'Conexão DC ID5',
    'Conexão DC ID6',
    'Conexão DC ID7',
    'Conexão DC ID8',
    # Para saber em qual parcela escrever e quantas já foram pagas.
    'Pagamento Parcial',
    'Registro de Pagamentos',
    'Valor Total da Despesa',
    'Comprovante 1º Pagamento',
    'Comprovante 2º Pagamento',
    'Comprovante 3º Pagamento',
    'Comprovante 4º Pagamento',
    'Comprovante 5º Pagamento',
    'Comprovante 6º Pagamento',
]


def build_get_cards_query(card_ids: List[str]) -> str:
    """Busca múltiplos cards em uma única chamada GraphQL."""
    ids_unicos = list(dict.fromkeys(str(i) for i in card_ids if i))
    blocks = []
    for i, cid in enumerate(ids_unicos):
        blocks.append(f'''
        c{i}: card(id: "{cid}") {{
          id
          title
          current_phase {{ name id }}
          labels {{ name id }}
          fields {{ name field {{ id label }} value }}
        }}''')
    return 'query {' + '\n'.join(blocks) + '\n}'


def get_field_value(card_info: Optional[Dict[str, Any]], field_name: str) -> str:
    """Extrai o valor de um campo pelo nome a partir do resultado do getCard em lote."""
    if not card_info:
        return ''
    for f in (card_info.get('fields') or []):
        field_meta = f.get('field') or {}
        label = as_string(field_meta.get('label') or f.get('name'))
        if label.lower() == field_name.lower():
            return as_string(f.get('value'))
    return ''


def _id_do_campo(card_info: Optional[Dict[str, Any]], rotulo: str) -> str:
    """O ID do campo, lido do próprio card pelo rótulo.

    O `getCard` em lote já pede `field { id label }` de cada campo, então o ID
    vem de graça — não há chamada a mais. Campo que o Pipefy não devolveu
    (porque está vazio e fora da fase atual) responde vazio, e quem chama pula.
    """
    if not card_info:
        return ''
    alvo = as_string(rotulo).strip().lower()
    for f in (card_info.get('fields') or []):
        meta = f.get('field') or {}
        label = as_string(meta.get('label') or f.get('name')).strip().lower()
        if label == alvo:
            return as_string(meta.get('id'))
    return ''


def parcelas_ja_pagas(card_info: Optional[Dict[str, Any]]) -> int:
    """Quantas parcelas deste card já têm comprovante pendurado.

    Mesma conta que o Make faz: vale a parcela que tem LINK (https) no campo do
    comprovante. É ela que diz em qual conjunto de campos escrever agora.
    """
    pagas = 0
    for rotulo in ROTULOS_DOS_COMPROVANTES:
        if 'https' in get_field_value(card_info, rotulo).lower():
            pagas += 1
    return pagas


def get_current_phase(card_info: Optional[Dict[str, Any]]) -> str:
    if not card_info:
        return ''
    phase = card_info.get('current_phase') or {}
    return as_string(phase.get('name'))


def execute_graphql(query: str) -> dict:
    token = os.getenv('PIPEFY_API_TOKEN', '')
    if not token:
        raise RuntimeError('PIPEFY_API_TOKEN não configurado.')
    try:
        resp = requests.post(
            PIPEFY_URL,
            json={'query': query},
            headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'},
            timeout=30,
        )
        try:
            data = resp.json()
        except Exception:
            data = {'raw': resp.text}
        return {'ok': resp.ok and not data.get('errors'), 'status': resp.status_code, 'body': data}
    except Exception as e:
        return {'ok': False, 'status': 0, 'body': {}, 'error': str(e)}


def _aliases_do_card(plan, card_info: Optional[Dict[str, Any]] = None,
                     prefixo: str = 'n') -> List[str]:
    """As linhas da mutation de UM card, com o prefixo que o chamador pedir.

    O prefixo existe para o envio em lote: GraphQL exige apelido único dentro
    do documento, e dois cards com `n1` se atropelariam.
    """
    rec   = plan.receipt
    cid   = as_string(plan.match.id)
    banco_pipefy = as_string(plan.banco.codigo_pipefy if plan.banco else '')
    _forma_raw = rec.forma_pagamento or (plan.match.sp.tipo_pagamento if plan.match.sp else '')
    _FORMA_MAP = {
        'transferência bancária': 'Transferência',
        'transferencia bancaria': 'Transferência',
        'transferência': 'Transferência',
        'transferencia': 'Transferência',
        'ted': 'TED',
        'boleto': 'Boleto',
        'pix': 'Pix',
        'dda': 'DDA',
        'beevale': 'Pix',
        'débito em conta': 'Transferência',
        'debito em conta': 'Transferência',
    }
    forma = _FORMA_MAP.get(_forma_raw.lower().strip(), _forma_raw)
    link  = rec.drive_link.replace('?dl=0', '?dl=1').replace('&dl=0', '&dl=1') if rec.drive_link else ''

    fase_atual = get_current_phase(card_info)
    procedimento = get_field_value(card_info, 'Selecione o Procedimento')
    banco_destino_pipefy = ''  # será preenchido se for Transferência de Recursos

    aliases = []

    def add(alias: str, field_id: str, value: str):
        v = escape_gql(as_string(value))
        aliases.append(
            f'{prefixo}{alias}: updateCardField(input: {{card_id: "{cid}" field_id: "{field_id}" new_value: "{v}"}}) {{ clientMutationId }}'
        )

    add('n1', 'valida_o_sp_1',           'Sim')
    add('n2', 'autoriza_o_dupla',         'SIM')
    add('n3', 'quantidade_de_parcelas',   'Integração')
    add('n4', 'data_do_pagamento',        rec.data_pagamento)
    add('n5', 'valor_total_pago',         rec.valor_pago)
    add('n6', 'forma_de_pagamento',       forma)
    add('n7', 'banco',                    banco_pipefy)
    add('n8', 'comprovante_html_email',   link.replace('dl=0', 'dl=1') if link else '')

    # ── BAIXA PARCIAL: a parcela certa, o histórico e a fase ──────────────────
    #
    # ⚠️ Os oito campos acima continuam valendo: eles são a visão do ÚLTIMO
    # pagamento, e é deles que o Make lê o interruptor ("Comprovante HTML/Email
    # (Integração)" preenchido = o robô já fez, não refaça). O que entra aqui é o
    # registro POR PARCELA, que o card já tem desde sempre e o robô ignorava.
    from .parcial import MODO_PARCIAL, normalizar_modo

    modo = normalizar_modo(getattr(plan, 'modo_baixa', ''))
    conta_valor = getattr(plan, 'conta_do_valor', None) or {}
    e_parcial = modo == MODO_PARCIAL
    falta_saldo = bool(conta_valor.get('falta'))

    if e_parcial:
        parcela = parcelas_ja_pagas(card_info) + 1
        campos_nao_escritos = []

        # Da 2ª em diante, escreve no conjunto próprio da parcela. A 1ª já está
        # escrita acima, nos campos sem número, que é como o Make também lê.
        for i, (rotulo, valor) in enumerate(zip(
                ROTULOS_DA_PARCELA.get(parcela, ()),
                (rec.valor_pago, rec.data_pagamento, banco_pipefy,
                 rec.acrescimos or '', link.replace('dl=0', 'dl=1') if link else ''))):
            if not as_string(valor):
                continue
            fid = _id_do_campo(card_info, rotulo)
            if fid:
                add(f'p{parcela}_{i}', fid, valor)
            else:
                campos_nao_escritos.append(rotulo)

        if campos_nao_escritos:
            plan.responses.setdefault('pipefy_avisos', []).append(
                'Campos da parcela que o Pipefy não devolveu (ficaram sem escrever): '
                + ', '.join(campos_nao_escritos))

        # O histórico em texto, que é o que sobrevive a qualquer sobrescrita.
        fid_registro = _id_do_campo(card_info, 'Registro de Pagamentos') or 'registro_de_pagamentos'
        anterior = get_field_value(card_info, 'Registro de Pagamentos')
        from datetime import datetime
        marca = (f'Pgt {parcela}: {datetime.now().strftime("%d/%m/%Y - %H:%M")} '
                 f'R$ {as_string(rec.valor_pago)} (robô)')
        add('pr', fid_registro, f'{anterior} /{marca}' if anterior else marca)

        # Enquanto faltar saldo, o card fica em "Pago Parcial" — a mesma fase que
        # o Make usa. Fechou, segue o caminho de sempre.
        fid_parcial = _id_do_campo(card_info, 'Pagamento Parcial')
        if falta_saldo and fid_parcial and not get_field_value(card_info, 'Pagamento Parcial'):
            # Card sem a declaração de parcelas ficaria incoerente: dois
            # comprovantes e "1x Parcela". Dois é o mínimo verdadeiro.
            add('pp', fid_parcial, '2x Parcelas')

    destino = PHASE_PAGO_PARCIAL if (e_parcial and falta_saldo) else PHASE_PAGO_ALIMENTAR_OMIE
    nome_do_destino = 'Pago Parcial' if destino == PHASE_PAGO_PARCIAL else 'Pago / Alimentar Omie'
    if fase_atual != nome_do_destino:
        aliases.append(
            f'{prefixo}n9: moveCardToPhase(input: {{card_id: "{cid}" destination_phase_id: {destino}}}) {{ clientMutationId }}'
        )

    # Se for Transferência de Recursos, atualiza banco_destino
    if procedimento == 'Transferência de Recursos' and banco_destino_pipefy:
        add('n10', 'banco_destino', banco_destino_pipefy)

    # Move card Conexão DC ID1 para fase 340593562 (se preenchido).
    # Numa parcial que ainda não fechou, NÃO move: o card ligado seguiria para a
    # fase de pago enquanto metade do dinheiro ainda não saiu.
    dc_id = as_string(get_field_value(card_info, 'Conexão DC ID1')).strip()
    if dc_id and not (e_parcial and falta_saldo):
        aliases.append(
            f'{prefixo}n_dc: moveCardToPhase(input: {{card_id: "{escape_gql(dc_id)}" destination_phase_id: 340593562}}) {{ clientMutationId }}'
        )

    return aliases


def build_update_card_mutation(plan, card_info: Optional[Dict[str, Any]] = None) -> str:
    """Um card só. Continua existindo porque a fila reprocessa um de cada vez."""
    return 'mutation {\n' + '\n'.join(_aliases_do_card(plan, card_info, 'n')) + '\n}'


def build_update_cards_mutation(itens: List[tuple]) -> tuple:
    """VÁRIOS cards numa mutation só — pedido do dono em 17/11/2026:

        *"um único comando pra atualizar o pipefy, fazendo uma mutation e
        atualizar vários cards ao mesmo tempo"*

    Uma chamada por comprovante virava uma espera por comprovante. Agora um
    documento leva o lote inteiro.

    `itens` é uma lista de `(plan, card_info)`. Devolve `(texto, mapa)`, onde
    `mapa` liga o prefixo do apelido ao índice do item — é por ele que se
    descobre QUAL card o Pipefy recusou, para enfileirar só aquele.
    """
    linhas: List[str] = []
    mapa: Dict[str, int] = {}
    for idx, (plan, card_info) in enumerate(itens):
        prefixo = f'c{idx}_'
        mapa[prefixo] = idx
        linhas.extend(_aliases_do_card(plan, card_info, prefixo))
    if not linhas:
        return '', {}
    return 'mutation {\n' + '\n'.join(linhas) + '\n}', mapa


def cards_recusados(resposta: dict, mapa: Dict[str, int]) -> set:
    """Índices dos cards que o Pipefy NÃO aceitou.

    ⚠️ Na dúvida, recusa todos. Um erro sem caminho (token inválido, rede fora,
    resposta ilegível) não diz de quem é a culpa — e dar um card como atualizado
    sem ter certeza é a não-atualização silenciosa de novo, agora em lote.
    """
    if resposta.get('ok'):
        return set()
    corpo = resposta.get('body') or {}
    erros = corpo.get('errors') or []
    if not erros:
        return set(mapa.values())
    ruins = set()
    for erro in erros:
        caminho = (erro or {}).get('path') or []
        apelido = as_string(caminho[0]) if caminho else ''
        achou = False
        for prefixo, idx in mapa.items():
            if apelido.startswith(prefixo):
                ruins.add(idx)
                achou = True
                break
        if not achou:
            return set(mapa.values())
    return ruins


def escape_gql(value: str) -> str:
    return value.replace('\\', '\\\\').replace('"', '\\"').replace('\n', ' ').replace('\r', '')