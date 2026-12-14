# -*- coding: utf-8 -*-
"""
chatbot/intents/contracheque.py
Intenção: fornecimento de contracheque ao colaborador.
"""

import logging
from .. import dropbox_client, paystub, zapi_sender

logger = logging.getLogger(__name__)


def solicitar_competencia(telefone: str):
    """Pergunta ao usuário qual competência deseja."""
    from datetime import datetime
    agora = datetime.now()
    mes_atual = f"{agora.month:02d}/{agora.year}"
    mes_ant   = f"{agora.month - 1:02d}/{agora.year}" if agora.month > 1 else f"12/{agora.year - 1}"

    zapi_sender.enviar_texto(
        telefone,
        "📄 *Solicitação de Contracheque*\n\n"
        "Para qual competência?\n\n"
        f"• `{mes_atual}` — mês atual\n"
        f"• `{mes_ant}` — mês anterior\n"
        + _linhas_do_13() + "\n"
        "Digite no formato *MM/AAAA*:"
    )


def _linhas_do_13() -> str:
    """A opção do 13º, só quando o arquivo está na pasta (01/12/2026). Falhou,
    some a linha — o menu do mês nunca cai por causa dela."""
    try:
        from .. import decimo_terceiro
        return decimo_terceiro.linhas_do_menu()
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[contracheque] 13º: menu sem a opção: {e!r}")
        return ""


def entregar_13_em_background(telefone: str, colaborador: dict, ano: int, parcela: str, arquivo: str):
    """O 13º: baixa o arquivo dele, recorta pelo CPF e envia (01/12/2026)."""
    from .. import decimo_terceiro
    nome = colaborador.get('nome', 'Colaborador')
    recorte = None
    try:
        recorte, motivo = decimo_terceiro.recortar(arquivo, colaborador.get('cpf', ''))
        if not recorte:
            zapi_sender.enviar_texto(telefone, decimo_terceiro.indisponivel(ano, parcela)
                                     if motivo == "sem_arquivo"
                                     else decimo_terceiro.nao_achado_no_arquivo(ano, parcela))
            return
        resultado = zapi_sender.enviar_documento_bytes(
            telefone, recorte, decimo_terceiro.nome_do_arquivo(ano, parcela, nome),
            decimo_terceiro.legenda(ano, parcela, nome))
        if resultado.get('ok'):
            zapi_sender.enviar_texto(
                telefone,
                "✅ Contracheque enviado!\n\n"
                "Para outra solicitação, envie *1* ou `contracheque`.\n"
                "Para encerrar, envie `sair`."
            )
        else:
            logger.error(f"[contracheque] 13º: falha no envio: {resultado}")
            zapi_sender.enviar_texto(telefone, "❌ Erro ao enviar o arquivo. Tente novamente.")
    except Exception as e:  # noqa: BLE001
        logger.error(f"[contracheque] 13º: erro inesperado: {e!r}")
        zapi_sender.enviar_texto(telefone, "❌ Erro ao processar. Tente novamente em instantes.")
    finally:
        del recorte


def processar_em_background(telefone: str, colaborador: dict, ano: int, mes: int):
    """
    Executa em thread separada:
    baixa PDF, extrai contracheque e envia via Z-API.
    """
    cpf  = colaborador.get('cpf', '')
    nome = colaborador.get('nome', 'Colaborador')

    logger.info(f"[contracheque] Iniciando CPF={cpf[:3]}*** {mes:02d}/{ano}")

    pdf_bytes = dropbox_client.baixar_pdf(ano, mes)
    if not pdf_bytes:
        zapi_sender.enviar_texto(
            telefone,
            f"❌ Contracheque de *{mes:02d}/{ano}* não encontrado.\n\n"
            "Verifique o período ou entre em contato com o RH."
        )
        return

    contracheque = paystub.extrair_contracheque_por_cpf(pdf_bytes, cpf)
    if not contracheque:
        zapi_sender.enviar_texto(
            telefone,
            f"❌ Seu contracheque de *{mes:02d}/{ano}* não foi localizado no arquivo.\n\n"
            "Entre em contato com o RH."
        )
        return

    nome_arquivo = f"Contracheque_{mes:02d}_{ano}_{nome[:15].replace(' ', '_')}.pdf"
    caption      = f"📄 Contracheque {mes:02d}/{ano} — {nome.title()}"

    resultado = zapi_sender.enviar_documento_bytes(
        telefone, contracheque, nome_arquivo, caption
    )

    if resultado.get('ok'):
        logger.info(f"[contracheque] Enviado com sucesso para {telefone[:6]}***")
        zapi_sender.enviar_texto(
            telefone,
            "✅ Contracheque enviado!\n\n"
            "Para outra solicitação, envie *1* ou `contracheque`.\n"
            "Para encerrar, envie `sair`."
        )
    else:
        logger.error(f"[contracheque] Falha no envio: {resultado}")
        zapi_sender.enviar_texto(
            telefone,
            "❌ Erro ao enviar o arquivo. Tente novamente."
        )
