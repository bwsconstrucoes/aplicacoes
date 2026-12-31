# -*- coding: utf-8 -*-
from __future__ import annotations

import os
import traceback

from flask import request, jsonify

from . import bp
from .core import processar_baixabradesco
from .conferencia import conferir, titulos_rebaixados
from .diagnostico import executar_diagnostico
from .fila import (reprocessar_fila, resumo_fila, situacao_por_sp,
                   zerar_fila_antiga)
from .fila_tardia import (adiar_payload, limpar_fila_tardia,
                          processar_fila_tardia, resumo_fila_tardia)


def _authorized(payload: dict) -> bool:
    expected = os.getenv('BAIXABRADESCO_SECRET', '')
    if not expected:
        return True
    return (
        payload.get('secret') == expected
        or request.headers.get('X-BaixaBradesco-Secret') == expected
    )


def _registrar_na_tela(payload: dict) -> dict:
    """Põe o que chegou pela porta do Make na tela de Comprovantes, como se
    tivesse sido solto nela — e deixa a baixa para o processo da tela.

    ⚠️ POR QUE ISTO EXISTE — 24/12/2026, pedido do dono:

    > *"O cenário do Make simplesmente encaminha pro baixabradesco executar. (…)
    > Esse parâmetro `origem` é o que lhe diz de onde é que veio esse
    > comprovante. Se ele vier do Make, você popula a tela de comprovantes da
    > mesma forma e não vai executar nada a menos que seja respondido."*

    Ele tinha notado sozinho que alguns comprovantes não apareciam na tela:
    *"eu tenho uma ligeira impressão que eles não rodam aqui na tela de
    comprovantes"*. Estava certo. O comprovante encaminhado por e-mail entrava
    por esta rota, era baixado dentro da própria requisição e **não deixava
    linha nenhuma** — não dava para ver, nem reenviar, nem responder nada sobre
    ele. Com a baixa parcial isso virou um buraco de verdade: a pergunta
    "parcial ou redução?" é feita NA TELA, então um comprovante que entrasse por
    e-mail e pagasse menos ficaria esperando resposta **sem ninguém ver**.

    A partir daqui os três caminhos de entrada (a tela, o grupo de WhatsApp e o
    e-mail pelo Make) terminam no mesmo lugar: uma linha na tela. A baixa
    continua automática no caso de sempre — quem a executa é o processo da tela,
    que já sabe esperar a cota do Google, guardar as páginas no Drive e repetir
    o que falhou. O que NÃO acontece mais sozinho é o que depende de uma pessoa.

    Devolve `{'ok': True, 'na_tela': [...]}` ou `{'ok': False, ...}`; nunca
    levanta — se a tela não puder receber, quem chamou cai no caminho antigo e
    a baixa acontece assim mesmo. Perder uma baixa seria pior que não ter linha.
    """
    from .core import load_attachment_bytes, normalize_attachments

    attachments = normalize_attachments(payload)
    if not attachments:
        return {'ok': False, 'motivo': 'sem comprovante no pedido'}

    from app.apps.analisesps import comprovantes as tela
    from app.apps.analisesps import tarefas

    origem = str(payload.get('origem') or 'make').strip()[:40]
    lotes, recusados = [], []
    for att in attachments:
        try:
            dados = load_attachment_bytes(att)
            lotes.append(tela.guardar(dados, att.filename or 'comprovante.pdf',
                                      pessoa='', quem=f'Make ({origem})'))
        except Exception as e:  # noqa: BLE001 — um arquivo ruim não barra os outros
            recusados.append(f'{att.filename}: {str(e)[:200]}')

    if not lotes:
        return {'ok': False, 'motivo': '; '.join(recusados) or 'nada pôde ser guardado'}

    # Se já houver trabalho rodando, o disparo é recusado e o lote fica
    # ESPERANDO — ele entra na próxima rodada sozinho. Não é erro.
    disparo = tarefas.disparar('comprovantes', disparo=f'make-{origem}')
    return {'ok': True, 'na_tela': lotes, 'recusados': recusados,
            'processando': bool(disparo.get('ok'))}


@bp.route('/executar', methods=['POST'])
def executar():
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if not _authorized(payload):
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401

        # ── A PORTA DO MAKE PASSA PELA TELA (24/12/2026) ──────────────────────
        #
        # Quem chega aqui chega de fora: a tela de Comprovantes chama o robô por
        # dentro, sem HTTP. Então tudo o que entra por esta rota vira linha na
        # tela, e é o processo dela que dá a baixa.
        #
        # `opcoes.registrar_na_tela: false` volta ao caminho antigo (baixa dentro
        # da própria requisição, sem linha) — serve para diagnóstico e para
        # reprocessar sem criar linha nova.
        opcoes = payload.get('opcoes') or {}
        if opcoes.get('registrar_na_tela', True):
            registro = _registrar_na_tela(payload)
            if registro.get('ok'):
                return jsonify({'ok': True, 'app': 'baixabradesco',
                                'recebido': 'na tela de Comprovantes',
                                **registro})
            # A tela não pôde receber (banco fora, PDF ilegível). A baixa não
            # pode se perder por causa disso: segue pelo caminho antigo.
            payload.setdefault('_aviso_tela', registro.get('motivo', ''))

        # `em_segundo_plano=True`: esta rota é a porta do Make, e ele não espera
        # mais a resposta — decisão do dono em 17/11/2026. A baixa continua no
        # servidor e o relatório de cada comprovante chega no Telegram.
        result = processar_baixabradesco(payload, em_segundo_plano=True)
        return jsonify(result)

    except ValueError as e:
        return jsonify({'ok': False, 'app': 'baixabradesco', 'error': str(e)}), 400

    except RuntimeError as e:
        # Falha na carga inicial do Sheets por quota: adia em vez de derrubar
        # o cenário do Make — responde 200 e o cron reprocessa depois.
        msg = str(e)
        if 'Falha ao carregar dados Google Sheets' in msg and (
            '429' in msg or 'Quota exceeded' in msg or 'RESOURCE_EXHAUSTED' in msg
        ):
            return jsonify(adiar_payload(payload, msg))
        body = {'ok': False, 'app': 'baixabradesco', 'error': msg}
        debug = os.getenv('BAIXABRADESCO_DEBUG', '').lower() in {'1', 'true', 'sim', 'yes'}
        if debug:
            body['traceback'] = traceback.format_exc()
        return jsonify(body), 500

    except Exception as e:
        body = {'ok': False, 'app': 'baixabradesco', 'error': str(e)}
        debug = os.getenv('BAIXABRADESCO_DEBUG', '').lower() in {'1', 'true', 'sim', 'yes'}
        if debug:
            body['traceback'] = traceback.format_exc()
        return jsonify(body), 500


@bp.route('/health', methods=['GET'])
def health():
    return jsonify({'ok': True, 'app': 'baixabradesco', 'version': '2.0'})


@bp.route('/diagnostico', methods=['POST'])
def diagnostico():
    """Diagnóstico completo — não executa nada, apenas analisa e reporta."""
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if not _authorized(payload):
            return jsonify({'ok': False, 'error': 'Não autorizado.'}), 401
        result = executar_diagnostico(payload)
        return jsonify(result)
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500


@bp.route('/reprocessar-fila', methods=['POST'])
def reprocessar_fila_route():
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if not _authorized(payload):
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        result = reprocessar_fila(payload)
        return jsonify(result)
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500

@bp.route('/situacao', methods=['GET', 'POST'])
def situacao_route():
    """Como está cada SP: o que já foi feito e o que está na fila.

    ⚠️ ESTA ROTA EXISTE PARA A TELA DE COMPROVANTES, no Análise de SPs —
    pedido do dono em 28/11/2026: *"deveria ter algo na tela de comprovantes.
    Uma coluna na própria linha avisando que tava na fila e ainda ia baixar na
    planilha. Assim eu sei que aquela informação vai baixar corretamente ainda,
    ou até forçar a baixa."*

    `GET /situacao?sps=123,456&secret=...` ou
    `POST {"sps": ["123","456"]}`.

    Só lê. Para FORÇAR, é `/reprocessar-fila` com `{"sps": [...]}`.

    Cada SP volta com `em_portugues`: uma frase pronta para a coluna da tela.
    `conferir_omie=0` dispensa a leitura do registro de comprovantes baixados,
    quando a tela quiser resposta mais rápida.
    """
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if request.method == 'POST' and not _authorized(payload):
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        if request.method == 'GET':
            segredo = os.getenv('BAIXABRADESCO_SECRET', '')
            if segredo and request.args.get('secret') != segredo \
                    and request.headers.get('X-BaixaBradesco-Secret') != segredo:
                return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401

        sps = payload.get('sps') or []
        if isinstance(sps, str):
            sps = sps.split(',')
        if not sps:
            sps = [p for p in (request.args.get('sps') or '').split(',') if p.strip()]
        if payload.get('sp'):
            sps = list(sps) + [payload['sp']]

        bruto = payload.get('conferir_omie', request.args.get('conferir_omie', '1'))
        conferir = str(bruto).strip().lower() not in ('0', 'nao', 'não', 'false', 'off')

        if not sps:
            return jsonify({'ok': False, 'app': 'baixabradesco',
                            'error': 'Informe as SPs em "sps" (lista ou separadas por vírgula).'}), 400
        # Teto para a tela não pedir a fila inteira numa chamada só.
        if len(sps) > 200:
            return jsonify({'ok': False, 'app': 'baixabradesco',
                            'error': 'No máximo 200 SPs por consulta.'}), 400

        return jsonify(situacao_por_sp(list(sps), conferir_omie=conferir))
    except Exception as e:
        return jsonify({'ok': False, 'app': 'baixabradesco', 'error': str(e)}), 500


@bp.route('/fila-resumo', methods=['GET', 'POST'])
def fila_resumo_route():
    """Conta a fila por situação. Não reprocessa nada, não grava nada."""
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if request.method == 'POST' and not _authorized(payload):
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        if request.method == 'GET':
            segredo = os.getenv('BAIXABRADESCO_SECRET', '')
            if segredo and request.args.get('secret') != segredo \
                    and request.headers.get('X-BaixaBradesco-Secret') != segredo:
                return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        resumo = resumo_fila()
        # O que está sendo baixado NESTE momento. É por aqui que se vê, do
        # celular, se um lote ainda está rodando — já que o Make não espera
        # mais a resposta.
        try:
            from .core import lotes_em_andamento
            resumo['baixas_em_andamento'] = lotes_em_andamento()
        except Exception as e:
            resumo['baixas_em_andamento'] = {'erro': str(e)[:200]}
        return jsonify(resumo)
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500


@bp.route('/conferir-omie', methods=['GET', 'POST'])
def conferir_omie_route():
    """Compara a SPsBD com o Omie e relata divergências. Não grava nada."""
    try:
        payload = request.get_json(force=True, silent=True) or {}
        segredo = os.getenv('BAIXABRADESCO_SECRET', '')
        if request.method == 'POST':
            if not _authorized(payload):
                return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        elif segredo and request.args.get('secret') != segredo \
                and request.headers.get('X-BaixaBradesco-Secret') != segredo:
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401

        if request.method == 'GET':
            # Pela barra do navegador: ?dias=60&limite=50&apenas_contar=1
            for chave in ('dias', 'limite', 'pular', 'pausa_ms', 'sentido'):
                if request.args.get(chave):
                    payload[chave] = request.args.get(chave)
            if request.args.get('apenas_contar') in {'1', 'true', 'sim', 'yes'}:
                payload['apenas_contar'] = True

        return jsonify(conferir(payload))
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500


@bp.route('/titulos-rebaixados', methods=['GET', 'POST'])
def titulos_rebaixados_route():
    """As SPs pagas por valor MENOR que o pedido. Não grava nada.

    ⚠️ Porta NOVA de propósito, e não um modo do `/conferir-omie`: aquele
    compara a planilha com o OMIE, uma consulta por SP; este não encosta no
    Omie — compara a planilha com o registro de comprovantes, em duas leituras.
    Pendurar nele um parâmetro faria o nome da rota mentir sobre o que ela faz e
    sobre o que ela custa.

    Serve para medir o estrago ANTERIOR à baixa parcial (25/12/2026): até então
    o robô rebaixava o valor do título no Omie e fechava, e o saldo sumia.
    """
    try:
        payload = request.get_json(force=True, silent=True) or {}
        segredo = os.getenv('BAIXABRADESCO_SECRET', '')
        if request.method == 'POST':
            if not _authorized(payload):
                return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        elif segredo and request.args.get('secret') != segredo \
                and request.headers.get('X-BaixaBradesco-Secret') != segredo:
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401

        if request.method == 'GET' and request.args.get('dias'):
            # Pela barra do navegador: ?dias=90 limita a janela; sem ele, tudo.
            payload['dias'] = request.args.get('dias')

        return jsonify(titulos_rebaixados(payload))
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500


@bp.route('/zerar-fila-antiga', methods=['POST'])
def zerar_fila_antiga_route():
    """Dispensa pendências antigas da fila. Não apaga nada; marca com o motivo.

    Só POST, de propósito: marca muitas linhas de uma vez, e um link que o
    navegador (ou a prévia de um aplicativo de mensagem) possa buscar sozinho
    dispararia isso por acidente.
    """
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if not _authorized(payload):
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        return jsonify(zerar_fila_antiga(payload))
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500


@bp.route('/fila-tardia', methods=['GET', 'POST'])
def fila_tardia_route():
    """Mostra os comprovantes adiados. Não processa e não apaga nada."""
    try:
        payload = request.get_json(force=True, silent=True) or {}
        segredo = os.getenv('BAIXABRADESCO_SECRET', '')
        if request.method == 'POST':
            if not _authorized(payload):
                return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        elif segredo and request.args.get('secret') != segredo \
                and request.headers.get('X-BaixaBradesco-Secret') != segredo:
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        return jsonify(resumo_fila_tardia())
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500


@bp.route('/limpar-fila-tardia', methods=['POST'])
def limpar_fila_tardia_route():
    """Descarta os comprovantes adiados. Exige `confirmar: true` no pedido.

    Só POST, de propósito: isto joga fora comprovante que ainda não foi
    baixado, e um endereço que o navegador (ou a prévia de um aplicativo de
    mensagem) possa buscar sozinho dispararia isso por acidente.
    """
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if not _authorized(payload):
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        return jsonify(limpar_fila_tardia(payload))
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500


@bp.route('/processar-fila-tardia', methods=['POST'])
def processar_fila_tardia_route():
    """Reprocessa payloads adiados por quota. Disparado pelo cron-job.org."""
    try:
        payload = request.get_json(force=True, silent=True) or {}
        if not _authorized(payload):
            return jsonify({'ok': False, 'app': 'baixabradesco', 'error': 'Não autorizado.'}), 401
        return jsonify(processar_fila_tardia(payload))
    except Exception as e:
        return jsonify({
            'ok': False,
            'app': 'baixabradesco',
            'error': str(e),
            'traceback': traceback.format_exc(),
        }), 500