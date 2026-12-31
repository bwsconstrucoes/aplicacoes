# -*- coding: utf-8 -*-
"""
processarnovasp/routes.py
POST /api/processarnovasp/executar

Body JSON: payload do webhook Pipefy + parâmetros Omie/Pipefy
Header ou body: campo "secret" para autenticação.

ESTA ROTA É CHAMADA POR SUBCENÁRIO DO MAKE (não diretamente pelo webhook do Pipefy).
Portanto retorna apenas JSON (sem HTML formatado para Webhook Respond).
"""

import hmac
import logging
import re
import threading
from flask import Blueprint, request, jsonify
from .core import CONFIG, validar_payload, executar, gravar_parcela, conta_das_obras
from .payload_adapter import adaptar
from .utils import as_string

logger = logging.getLogger(__name__)
bp = Blueprint('processarnovasp', __name__)

# SPs que estão sendo processadas AGORA, para recusar a mesma SP duas vezes.
# ⚠️ 21/12/2026 — o botão do Pipefy ganhou esta proteção em 13/11/2026 e esta
# rota nunca ganhou. Cada SP aqui pode levar minutos; se o Make desistir de
# esperar e mandar de novo, a mesma SP roda duas vezes, **cada cópia segurando
# uma LINHA DE ATENDIMENTO da web** — e foi uma fila dessas que deixou o sistema
# com uma linha só para a empresa inteira naquele dia.
#
# ⚑ Vale só DENTRO deste processo, e o sistema roda com `--workers 1`
# (`CLAUDE.md`), então hoje cobre tudo. Com mais de um worker, deixa de cobrir.
_sps_em_andamento: set = set()
_trava_sps = threading.Lock()


def sp_em_andamento(sp_id: str) -> bool:
    """A SP está sendo criada agora? O botão do Pipefy pergunta antes de mexer nela."""
    with _trava_sps:
        return sp_id in _sps_em_andamento


@bp.route('/executar', methods=['POST'])
def rota_executar():
    raw_payload = request.get_json(silent=True) or {}
    # Adapta payload nested do Pipefy/Make → estrutura plana interna.
    # (Se já vier plano, o adapter detecta e devolve como está.)
    payload = adaptar(raw_payload)

    try:
        validar_payload(payload)
    except ValueError as e:
        return jsonify({
            'ok':   False,
            'erro': str(e),
        }), 400

    sp_id = as_string(payload.get('id'))
    with _trava_sps:
        repetido = sp_id in _sps_em_andamento
        if not repetido:
            _sps_em_andamento.add(sp_id)
    if repetido:
        logger.warning(
            f'[processarnovasp] SP {sp_id}: chamada repetida recusada — a '
            f'anterior ainda está rodando')
        msg = (f'A SP {sp_id} já está sendo processada. Aguarde a primeira '
               f'terminar (pode levar alguns minutos) antes de mandar de novo.')
        return jsonify({'ok': False, 'erro': msg, 'em_andamento': True}), 409

    try:
        resultado = executar(payload)
        resultado['ok'] = True
        return jsonify(resultado), 200

    except Exception as e:
        logger.exception('Erro ao executar processarnovasp')
        return jsonify({
            'ok':   False,
            'erro': str(e),
        }), 500

    finally:
        with _trava_sps:
            _sps_em_andamento.discard(sp_id)


# As colunas que o Make manda sempre, mesmo vazias. Faltar uma é sinal de passo mal
# montado no Make: recusar é melhor que gravar a parcela pela metade.
_COLUNAS_DA_PARCELA = ('A', 'C', 'D', 'G', 'O', 'P', 'Z')


def _senha_do_formulario_confere() -> bool:
    enviado = request.form.get('secret', '')
    esperado = CONFIG['SECRET']
    return bool(esperado) and hmac.compare_digest(enviado.encode(), esperado.encode())


@bp.route('/conta-da-obra', methods=['POST'])
def rota_conta_da_obra():
    """Em qual conta corrente do Omie fica a SP (cenário "Processar SP Parcelado").

    Só leitura. Formulário: `secret` e `obra1`…`obra5`, como vêm do card. O Make não
    envia campo nulo, então obra que falta é normal."""
    if not _senha_do_formulario_confere():
        return jsonify({'ok': False, 'erro': 'Secret inválido.'}), 401
    obras = [request.form.get(f'obra{i}', '') for i in range(1, 6)]
    return jsonify({'ok': True, 'conta': conta_das_obras(obras)}), 200


@bp.route('/gravar-parcela', methods=['POST'])
def rota_gravar_parcela():
    """Grava UMA parcela na SPsBD sem repetir (cenário "Processar SP Parcelado").

    Chega como FORMULÁRIO, um campo por coluna (A, B, …, AJ), e não como JSON: a
    descrição tem aspas e quebra de linha, e no Make o JSON é montado como texto.

    409 e 5xx são para o Make tentar de novo; repetir é seguro.
    """
    if not _senha_do_formulario_confere():
        return jsonify({'ok': False, 'erro': 'Secret inválido.'}), 401

    celulas = {k: v for k, v in request.form.items() if re.fullmatch(r'[A-Z]|A[A-L]', k)}
    faltam = [c for c in _COLUNAS_DA_PARCELA if c not in celulas]
    if faltam:
        return jsonify({'ok': False, 'erro': f'Faltam colunas: {", ".join(faltam)}.'}), 400

    try:
        resultado = gravar_parcela(celulas)
    except Exception as e:  # noqa: BLE001 — qualquer falha volta para o Make repetir
        logger.exception('[processarnovasp] parcela %s não gravada', celulas['A'])
        return jsonify({'ok': False, 'erro': str(e)}), 500
    return jsonify({'ok': True, **resultado}), 200
