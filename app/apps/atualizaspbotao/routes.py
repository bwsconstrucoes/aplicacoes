# -*- coding: utf-8 -*-
"""
atualizaspbotao/routes.py
POST /api/atualizaspbotao/executar
Body JSON: payload completo (mesmo formato enviado ao Apps Script atual)
Header ou body: campo "secret" para autenticação
"""

import logging
import threading
from flask import Blueprint, request, jsonify
from .core import validar_payload, executar
from .utils import as_string
from ..processarnovasp.routes import sp_em_andamento as sp_sendo_criada

logger = logging.getLogger(__name__)
bp = Blueprint('atualizaspbotao', __name__)

# SPs sendo atualizadas agora. Um segundo clique na MESMA SP enquanto a primeira
# chamada não terminou é recusado na hora, sem tocar em planilha nem no Omie
# (13/11/2026: três chamadas presas ao mesmo tempo, uma de 155 s, ocupando 3 das
# 4 linhas do serviço). Vale por processo — o Render roda 1 worker.
_sps_em_andamento: set = set()
_trava_sps = threading.Lock()


@bp.route('/executar', methods=['POST'])
def rota_executar():
    payload = request.get_json(silent=True) or {}

    try:
        validar_payload(payload)
    except ValueError as e:
        return jsonify({
            'ok':       False,
            'erro':     str(e),
            'response': _html_erro(str(e)),
        }), 400

    sp_id = as_string(payload.get('id'))
    # 24/12/2026: a SP nova leva minutos até chegar à SPsBD e ao Omie. Mexer nela
    # nesse meio-tempo faria os dois criarem a mesma linha e o mesmo título.
    if sp_sendo_criada(sp_id):
        logger.warning(f"[atualizaspbotao] SP {sp_id}: recusada — ainda está sendo criada")
        msg = (f"A SP {sp_id} ainda está sendo criada no sistema. Aguarde alguns "
               f"minutos e clique de novo.")
        return jsonify({'ok': False, 'erro': msg, 'em_andamento': True,
                        'response': _html_erro(msg)}), 409

    with _trava_sps:
        repetido = sp_id in _sps_em_andamento
        if not repetido:
            _sps_em_andamento.add(sp_id)
    if repetido:
        logger.warning(f"[atualizaspbotao] SP {sp_id}: clique repetido recusado — a anterior ainda está rodando")
        msg = (f"A SP {sp_id} já está sendo atualizada. Aguarde a primeira atualização "
               f"terminar (pode levar alguns minutos) antes de clicar de novo.")
        return jsonify({'ok': False, 'erro': msg, 'em_andamento': True,
                        'response': _html_erro(msg)}), 409

    try:
        resultado = executar(payload)
        resultado['ok']       = True
        resultado['response'] = _html_resultado(payload, resultado)
        return jsonify(resultado), 200

    except Exception as e:
        logger.exception('Erro ao executar atualizaspbotao')
        msg = str(e)
        return jsonify({
            'ok':       False,
            'erro':     msg,
            'response': _html_erro(msg),
        }), 500

    finally:
        with _trava_sps:
            _sps_em_andamento.discard(sp_id)


# ---------------------------------------------------------------------------
#  GERAÇÃO DO HTML DE RESPOSTA
# ---------------------------------------------------------------------------

def _html_resultado(payload: dict, resultado: dict) -> str:
    sp_id  = as_string(payload.get('id'))
    secoes = resultado.get('secoes', {})

    # --- Título Omie ---
    omie      = secoes.get('omie', {})
    titulo    = omie.get('titulo', {})
    op_omie   = as_string(titulo.get('operacao', ''))
    ok_omie   = bool(titulo.get('ok'))
    cod_lanc  = as_string(titulo.get('codigo_lancamento_integracao', ''))
    msg_omie  = as_string(titulo.get('mensagem', ''))

    if ok_omie:
        if 'alterar' in op_omie:
            titulo_linha = f"O Título à Pagar referente à SP {sp_id} foi <strong>atualizado</strong> no Omie."
            icone_omie   = "✅"
        else:
            titulo_linha = f"O Título à Pagar referente à SP {sp_id} foi <strong>registrado</strong> no Omie."
            icone_omie   = "✅"
        detalhe_omie = f"Código de lançamento: <strong>{cod_lanc}</strong>"
    elif omie.get('ignorado'):
        titulo_linha = f"SP {sp_id} — integração com o Omie não executada."
        icone_omie   = "⚠️"
        detalhe_omie = as_string(omie.get('motivo', ''))
    else:
        titulo_linha = f"SP {sp_id} — ocorreu um problema ao registrar o título no Omie."
        icone_omie   = "❌"
        detalhe_omie = msg_omie or "Verifique os parâmetros e tente novamente."

    # --- Bases de dados ---
    spsbd_sec  = secoes.get('atualizaLogeSPsBD', {})
    ok_spsbd   = bool(spsbd_sec.get('ok'))
    modo_spsbd = as_string(spsbd_sec.get('spsbd', {}).get('modo', ''))
    modo_log   = as_string(spsbd_sec.get('log', {}).get('modo', ''))

    if ok_spsbd:
        acao_spsbd = "atualizado" if modo_spsbd == 'update' else "registrado"
        if modo_log == 'desativado':
            linha_bd = f"✅ Banco de dados {acao_spsbd} com sucesso."
        else:
            acao_log = "atualizado" if modo_log == 'update' else "registrado"
            linha_bd = f"✅ Banco de dados {acao_spsbd} e log {acao_log} com sucesso."
    else:
        linha_bd   = "⚠️ Houve um problema ao atualizar o banco de dados interno."

    for atingida in (spsbd_sec.get('spsbd', {}).get('atingiu_outra'),
                     secoes.get('atualizaSpsbdOmie', {}).get('atingiu_outra')):
        if atingida:
            linha_bd += (f"<br><strong>⚠️ A planilha mudou durante a gravação e a SP "
                         f"{atingida['sp']} (linha {atingida['linha']}) recebeu dados desta. "
                         f"Clique em atualizar também na SP {atingida['sp']}.</strong>")

    # --- Boleto ---
    boleto_sec  = secoes.get('validacaoBoletoDDA', {})
    linha_boleto = ""
    if boleto_sec.get('executado'):
        if boleto_sec.get('valido'):
            linha_boleto = "✅ Código de boleto validado e registrado na fila DDA."
        else:
            linha_boleto = "⚠️ Código de boleto inválido ou não informado."

    # --- Heading da página ---
    if ok_omie:
        heading = "Inclusão de Título" if 'incluir' in op_omie else "Atualização de Título"
    else:
        heading = "Registro de Solicitação"

    # --- Monta o HTML ---
    linhas_extras = ""
    if linha_boleto:
        linhas_extras += f"""
            <p style="text-align:center">
                <span style="font-size:13px; font-family:Verdana,Geneva,sans-serif; color:#999999">
                    {linha_boleto}
                </span>
            </p>"""

    linhas_extras += f"""
            <p style="text-align:center">
                <span style="font-size:13px; font-family:Verdana,Geneva,sans-serif; color:#999999">
                    {linha_bd}
                </span>
            </p>"""

    return f"""<!DOCTYPE html>
<html>
<head>
    <title>{heading}</title>
    <link rel="icon" type="image/x-icon" href="https://dl.dropboxusercontent.com/s/xzsjhm9xudwqf8o/favicon.ico">
</head>
<body>
<table align="center" border="0" cellpadding="1" cellspacing="1" style="height:auto; width:400px">
    <tbody>
        <tr>
            <td>
                <a href="https://www.bwsconstrucoes.com.br">
                    <img alt="" src="https://www.dropbox.com/scl/fi/0z1uetm8zcujmaep9z9t1/Logo-BWS-M.jpg?rlkey=9nnqdkftijf5ls6kjsjt8ccjn&dl=1"
                        style="display:block; height:62px; margin-left:auto; margin-right:auto; width:168px" />
                </a>
            </td>
        </tr>
        <tr>
            <td>
                <h1 style="text-align:center">
                    <span style="font-family:Verdana,Geneva,sans-serif; font-size:24px; color:#2c3e50">
                        <strong>{icone_omie} {heading}</strong>
                    </span>
                </h1>

                <p style="text-align:center">
                    <span style="font-size:14px; font-family:Verdana,Geneva,sans-serif; color:#555555">
                        {titulo_linha}
                    </span>
                </p>

                <p style="text-align:center">
                    <span style="font-size:13px; font-family:Verdana,Geneva,sans-serif; color:#999999">
                        {detalhe_omie}
                    </span>
                </p>

                {linhas_extras}

                <p style="text-align:center">&nbsp;</p>
                <p style="text-align:center">
                    <span style="font-size:16px">
                        <a href="http://portal.pipefy.com/bwsconstrucoes">
                            <span style="color:#3498db">Acessar Portal de Solicitações</span>
                        </a>
                    </span>
                </p>
                <p style="text-align:center">&nbsp;</p>
            </td>
        </tr>
        <tr>
            <td style="text-align:center">
                😉 <span style="font-size:11px; font-family:Verdana,Geneva,sans-serif; color:#999999">
                    Obrigado! Qualquer dúvida entre em contato com o setor responsável.
                </span>
            </td>
        </tr>
    </tbody>
</table>
<p>&nbsp;</p>
</body>
</html>"""


def _html_erro(mensagem: str) -> str:
    return f"""<!DOCTYPE html>
<html>
<head><title>Erro</title></head>
<body>
<table align="center" border="0" cellpadding="1" cellspacing="1" style="width:400px">
    <tbody>
        <tr>
            <td>
                <a href="https://www.bwsconstrucoes.com.br">
                    <img alt="" src="https://www.dropbox.com/scl/fi/0z1uetm8zcujmaep9z9t1/Logo-BWS-M.jpg?rlkey=9nnqdkftijf5ls6kjsjt8ccjn&dl=1"
                        style="display:block; height:62px; margin-left:auto; margin-right:auto; width:168px" />
                </a>
            </td>
        </tr>
        <tr>
            <td>
                <h1 style="text-align:center">
                    <span style="font-family:Verdana,Geneva,sans-serif; font-size:24px; color:#e74c3c">
                        <strong>❌ Erro no Processamento</strong>
                    </span>
                </h1>
                <p style="text-align:center">
                    <span style="font-size:13px; font-family:Verdana,Geneva,sans-serif; color:#999999">
                        {mensagem}
                    </span>
                </p>
                <p style="text-align:center">&nbsp;</p>
                <p style="text-align:center">
                    <span style="font-size:16px">
                        <a href="http://portal.pipefy.com/bwsconstrucoes">
                            <span style="color:#3498db">Acessar Portal de Solicitações</span>
                        </a>
                    </span>
                </p>
            </td>
        </tr>
        <tr>
            <td style="text-align:center">
                😉 <span style="font-size:11px; font-family:Verdana,Geneva,sans-serif; color:#999999">
                    Qualquer dúvida entre em contato com o setor responsável.
                </span>
            </td>
        </tr>
    </tbody>
</table>
</body>
</html>"""