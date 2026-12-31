# -*- coding: utf-8 -*-
"""
CONECTOR DO ERP — o balcão de consulta para a IA (17/12/2026).

ELE, EM 17/12/2026:

    *"Comumente eu preciso disponibilizar informações, por exemplo, de
    cadastro de colaboradores (…) Como é que eu trabalhava? Com o Pipefy, e as
    informações eram espelhadas numa planilha. Aí eu dizia: consulte a
    planilha tal. (…) Só que não existe uma planilha, as informações estão na
    base de dados. Tem como criar uma espécie de conector que dê acesso a
    essas informações?"*

⚑ POR QUE NÃO É UMA PLANILHA ESPELHO, que foi a primeira ideia dele: espelho
é a arquitetura que o ERP está substituindo. Ele gasta cota do Google
(dividida com todas as áreas), fica velho entre uma gravação e outra, e cria
uma SEGUNDA VERDADE sobre o mesmo dado — no dia em que as duas discordarem,
ninguém sabe qual vale. Aqui a pergunta chega e o ERP consulta o banco na
hora: sempre atual, sem cópia.

COMO FUNCIONA, em uma linha: este arquivo fala o protocolo que o Claude usa
para conectores (MCP, sobre HTTP, em JSON-RPC). O Claude pergunta quais
ferramentas existem (`tools/list`) e depois chama uma (`tools/call`). As
respostas vêm de `consultas.py`, que é só leitura.

⚠️ A CHAVE É UMA SENHA, e precisa ser tratada como tal. Quem tiver o endereço
e a chave lê o cadastro inteiro — nome, CPF, endereço, salário. Por isso:

  1. ela vive em `CONECTOR_SECRET`, no Render, e **nunca no chat nem no
     repositório** (mesmo padrão dos outros módulos: `<MODULO>_SECRET`);
  2. sem a variável configurada, o balcão **não abre** — não há modo "sem
     senha", nem para teste;
  3. a comparação é feita com `compare_digest`, que não entrega o tamanho da
     chave pelo tempo de resposta;
  4. erro de chave responde 401 seco, sem dizer o que faltou.

⚠️ E SÓ LEITURA. Nenhuma ferramenta daqui escreve. Lançar título pelo chat
será decisão dele, com outro risco e outra conversa — errado ali é dinheiro.
"""
from __future__ import annotations

import hmac
import json
import logging
import os
from datetime import date, datetime
from typing import Any, Optional

from flask import Blueprint, jsonify, request

logger = logging.getLogger(__name__)

conector_bp = Blueprint("conector", __name__)

# A versão do protocolo que respondemos quando não dá para atender a pedida.
VERSAO_PADRAO = "2025-06-18"

# ⚑ AS VERSÕES QUE ESTE BALCÃO DE FATO ATENDE.
# Até 18/12/2026 aqui se ecoava CEGAMENTE a versão que o cliente pedisse, com a
# ideia de "não quebrar quando a numeração avançar". Era o contrário: ecoar é
# PROMETER que se fala aquela versão. A regra do protocolo é devolver a mesma
# versão quando se atende a pedida e, quando não, devolver uma que se atenda —
# e deixar o cliente decidir se segue. Versão nova entra aqui depois de alguém
# ler o que ela mudou, não sozinha.
VERSOES_ATENDIDAS = ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25")

NOME = "ERP BWS"


# ---------------------------------------------------------------------------
# A porta
# ---------------------------------------------------------------------------
def _chave_configurada() -> str:
    return (os.getenv("CONECTOR_SECRET") or "").strip()


def _chave_do_pedido() -> str:
    """Aceita os dois jeitos que o Claude manda credencial em conector:
    `Authorization: Bearer <chave>` e um cabeçalho próprio."""
    bruto = (request.headers.get("Authorization") or "").strip()
    if bruto.lower().startswith("bearer "):
        return bruto[7:].strip()
    return (request.headers.get("X-Conector-Chave") or "").strip()


def _autorizado() -> bool:
    esperada = _chave_configurada()
    if not esperada:
        # Sem chave configurada o balcão não abre. Deixar passar "porque ainda
        # não configuraram" é como deixar a porta encostada: funciona, e um
        # dia alguém entra.
        logger.warning("Conector: pedido recusado — CONECTOR_SECRET não está "
                       "configurada no ambiente.")
        return False
    return hmac.compare_digest(_chave_do_pedido(), esperada)


# ---------------------------------------------------------------------------
# AS FERRAMENTAS — o que o Claude enxerga
#
# ⚑ A DESCRIÇÃO AQUI É PARTE DO PRODUTO, não comentário. É por ela que o
# Claude decide qual ferramenta usar e o que mandar em cada campo. Descrição
# vaga faz ele escolher errado, e aí a resposta vem certa para a pergunta
# errada.
# ---------------------------------------------------------------------------
FERRAMENTAS: list[dict[str, Any]] = [
    {
        "name": "consultar_obra",
        "description": (
            "Dados cadastrais de uma obra da BWS: código, nome, CNO, cliente "
            "e CNPJ do cliente, município, status, datas e centro de custo. "
            "Procura por código, parte do nome, CNO ou CNPJ — sempre que um "
            "documento (guia de FGTS, nota, boleto) trouxer um desses "
            "números, use esta ferramenta para descobrir de que obra ele é. "
            "Sem termo, lista as obras ativas. SÓ LEITURA."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "termo": {"type": "string", "description":
                          "Código, parte do nome, CNO ou CNPJ do cliente. "
                          "Em branco lista as obras."},
            },
        },
    },
    {
        "name": "consultar_colaborador",
        "description": (
            "Cadastro de uma pessoa que trabalha na BWS: nome, CPF, cargo, "
            "situação, admissão, a obra em que ela está LOTADA no cadastro e "
            "as obras em que ela realmente BATEU PONTO no período, com "
            "quantos dias em cada uma (é este último número que serve para "
            "ratear encargo entre obras). Procura por nome ou CPF. Use "
            "completo=true para o cadastro inteiro — documentos, endereço, "
            "filiação, salário e dados bancários. SÓ LEITURA."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "termo": {"type": "string", "description":
                          "Nome ou parte dele, ou o CPF (com ou sem pontos)."},
                "completo": {"type": "boolean", "description":
                             "true traz o cadastro inteiro, inclusive "
                             "documentos, endereço e salário. Padrão false."},
                "de": {"type": "string", "description":
                       "Início do período das batidas, AAAA-MM-DD."},
                "ate": {"type": "string", "description":
                        "Fim do período das batidas, AAAA-MM-DD."},
                "so_ativos": {"type": "boolean", "description":
                              "false inclui quem já foi desligado. "
                              "Padrão true."},
            },
        },
    },
    {
        "name": "pessoas_da_obra",
        "description": (
            "Quem trabalha numa obra, pelos DOIS lados: quem está lotado nela "
            "no cadastro e quem bateu ponto nela no período, com quantos dias "
            "cada um. Serve para ratear uma guia ou um encargo entre as obras "
            "conforme onde o pessoal trabalhou de verdade. Informe a obra "
            "pelo código, parte do nome ou CNO. SÓ LEITURA."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "obra": {"type": "string", "description":
                         "Código da obra, parte do nome ou CNO."},
                "de": {"type": "string", "description":
                       "Início do período, AAAA-MM-DD."},
                "ate": {"type": "string", "description":
                        "Fim do período, AAAA-MM-DD."},
            },
            "required": ["obra"],
        },
    },
    {
        "name": "situacao_do_pessoal",
        "description": (
            "Todas as pessoas ATIVAS, uma linha cada: cargo, vínculo, admissão, etapa do cadastro e desde quando "
            "está nela, obra do cadastro, último dia em que bateu ponto, em que obra e há quantos dias. Dado cru, "
            "sem julgamento: serve para achar quem talvez já não trabalhe (e devia ser desligado), cadastro "
            "parado numa etapa e lotação que não bate com o ponto. Paginado: percorra até 'ultima_pagina'. "
            "SÓ LEITURA."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "obra": {"type": "string", "description": "Opcional: só quem está lotado nesta obra (código)."},
                "pagina": {"type": "integer", "description": "Página, a partir de 1."},
                "por_pagina": {"type": "integer", "description": "Linhas por página (até 500; padrão 200)."},
            },
        },
    },
    {
        "name": "avisos_no_ponto",
        "description": (
            "Os desligamentos com aviso prévio TRABALHADO (último dia recente ou futuro): a opção da redução "
            "(7 dias ou 2 horas; sem opção marcada vale 7 dias, presumida), a janela dos 7 dias, e as faltas que o "
            "ponto conta hoje — inteiras, meias, DSR estimado e os dias da redução abonados — ao lado das faltas "
            "que foram no pedido, com a marca de quem diverge. Serve para reconferir rescisões e pedir à "
            "contabilidade que refaça o termo. SÓ LEITURA."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "dias": {"type": "integer", "description": "Quantos dias para trás olhar o último dia (padrão 120)."},
            },
        },
    },
]


def _data(bruto: Any) -> Optional[date]:
    if not bruto:
        return None
    try:
        return datetime.strptime(str(bruto).strip()[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


def _executar(nome: str, argumentos: dict[str, Any]) -> dict[str, Any]:
    """Chama a consulta pedida. Só leitura, sempre."""
    from app.apps.conector import consultas
    from app.apps.erp.db.database import get_session

    with get_session() as s:
        if nome == "consultar_obra":
            return consultas.buscar_obra(s, argumentos.get("termo") or "")
        if nome == "consultar_colaborador":
            return consultas.buscar_colaborador(
                s, argumentos.get("termo") or "",
                completo=bool(argumentos.get("completo")),
                de=_data(argumentos.get("de")),
                ate=_data(argumentos.get("ate")),
                so_ativos=argumentos.get("so_ativos", True) is not False)
        if nome == "pessoas_da_obra":
            return consultas.pessoas_da_obra(
                s, argumentos.get("obra") or "",
                de=_data(argumentos.get("de")),
                ate=_data(argumentos.get("ate")))
        if nome == "situacao_do_pessoal":
            return consultas.situacao_do_pessoal(
                s, obra=argumentos.get("obra") or "",
                pagina=argumentos.get("pagina") or 1,
                por_pagina=argumentos.get("por_pagina") or 200)
        if nome == "avisos_no_ponto":
            return consultas.avisos_no_ponto(s, dias=argumentos.get("dias") or 120)
    raise KeyError(nome)


# ---------------------------------------------------------------------------
# O PROTOCOLO
# ---------------------------------------------------------------------------
def _resposta(ident: Any, resultado: dict[str, Any]):
    return jsonify({"jsonrpc": "2.0", "id": ident, "result": resultado})


def _erro(ident: Any, codigo: int, recado: str):
    return jsonify({"jsonrpc": "2.0", "id": ident,
                    "error": {"code": codigo, "message": recado}})


@conector_bp.route("/conector/mcp", methods=["POST"])
def mcp():
    """A única porta do balcão.

    Responde o mínimo do protocolo que um conector precisa: apresentar-se
    (`initialize`), dizer o que sabe fazer (`tools/list`) e fazer
    (`tools/call`). Nada de assinatura de evento nem de streaming — as
    respostas aqui são curtas e cabem numa resposta só.
    """
    if not _autorizado():
        return jsonify({"error": "não autorizado"}), 401

    pedido = request.get_json(silent=True) or {}
    metodo = str(pedido.get("method") or "")
    ident = pedido.get("id")

    # Aviso sem resposta: o cliente só comunica que terminou de abrir.
    # ⚑ 202, e não 204: o protocolo diz que aviso aceito responde "202 Accepted"
    # sem corpo. Cliente rigoroso trata outro número como recusa e desiste da
    # ligação logo depois da apresentação — que é exatamente onde a ligação
    # falhava em 17 e 18/12/2026.
    if metodo.startswith("notifications/"):
        return "", 202

    if metodo == "initialize":
        pedida = str(((pedido.get("params") or {}).get("protocolVersion") or ""))
        combinada = pedida if pedida in VERSOES_ATENDIDAS else VERSAO_PADRAO
        return _resposta(ident, {
            "protocolVersion": combinada,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": NOME, "version": "1.0.0"},
            "instructions": (
                "Balcão de consulta do ERP da BWS Construções. Só leitura: "
                "nenhuma ferramenta aqui altera dado nenhum. Use "
                "`consultar_obra` quando um documento trouxer código, CNO ou "
                "CNPJ e for preciso saber de que obra ele é; "
                "`consultar_colaborador` para nome, CPF e onde a pessoa "
                "trabalha; e `pessoas_da_obra` para ratear algo entre obras "
                "conforme onde o pessoal bateu ponto. Quando a resposta "
                "trouxer `aviso_do_ponto`, diga isso a quem perguntou em vez "
                "de supor a obra. E quando trouxer `aviso_de_corte`, a lista "
                "está INCOMPLETA: diga isso e não use a contagem como se fosse "
                "o total."),
        })

    if metodo == "ping":
        return _resposta(ident, {})

    if metodo == "tools/list":
        return _resposta(ident, {"tools": FERRAMENTAS})

    if metodo == "tools/call":
        params = pedido.get("params") or {}
        nome = str(params.get("name") or "")
        argumentos = params.get("arguments") or {}
        try:
            dados = _executar(nome, argumentos)
        except KeyError:
            return _erro(ident, -32602, f"Não existe a ferramenta '{nome}'.")
        except Exception as e:                             # noqa: BLE001
            logger.exception("Conector: falha ao responder %s", nome)
            # O recado vai como RESULTADO com `isError`, e não como erro de
            # protocolo: assim o Claude mostra o motivo a quem perguntou em
            # vez de só dizer que a ferramenta quebrou.
            #
            # ⚠️ MAS SEM O TEXTO DA EXCEÇÃO, e isto foi achado batendo na
            # porta de verdade com `curl` (17/12/2026): a primeira versão
            # devolvia o erro cru, e com ele o SQL inteiro e o nome das
            # tabelas — para dentro de uma conversa. `recado_de_falha` já
            # existe no ERP justamente para isso: devolve um código curto e
            # deixa a exceção inteira no registro do servidor, que é onde ela
            # serve.
            from app.apps.erp.core.comum.formato import recado_de_falha
            return _resposta(ident, {
                "content": [{"type": "text",
                             "text": recado_de_falha(e, "consultar o ERP")}],
                "isError": True})
        return _resposta(ident, {
            "content": [{"type": "text",
                         "text": json.dumps(dados, ensure_ascii=False,
                                            indent=1, default=str)}]})

    return _erro(ident, -32601, f"Método '{metodo}' não é tratado aqui.")


@conector_bp.route("/conector/mcp", methods=["GET"])
def mcp_get():
    """O cliente às vezes tenta abrir um canal de eventos aqui. Não há —
    e dizer isso é melhor que deixar a conexão pendurada."""
    if not _autorizado():
        return jsonify({"error": "não autorizado"}), 401
    return jsonify({"error": "este balcão responde só a POST"}), 405
