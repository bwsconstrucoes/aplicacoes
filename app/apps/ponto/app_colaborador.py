# -*- coding: utf-8 -*-
"""
O "MEU PONTO" — o aplicativo do colaborador no celular, em /ponto/app.

Pedido do dono, 03/10/2026: "um ambiente mais simples, para poder ser
utilizável no celular, e a pessoa que bateu o ponto poder consultar o seu ponto,
verificar a frequência, se tem falta, se tem atestado… lançar um atestado é
pelo ponto: você anexa e encaminha."

DOIS MODOS NO MESMO ENDEREÇO:
  · CELULAR DA PESSOA — entra com CPF + PIN (criado com código pelo WhatsApp).
    Bate ponto, vê o próprio mês, manda atestado, pede ajuste e compensação,
    acompanha os pedidos e vê o comprovante de cada batida.
  · TABLET DA OBRA — sem login, câmera sempre ligada. A pessoa mostra o QR
    Code no próprio celular OU digita o CPF no teclado grande da tela — sem
    trocar de modo (decisão do dono, 03/10/2026: "deixar só o CPF e QR Code").
    A tela confirma nome e função e tira a foto sozinha. Não mostra nada de
    ninguém além disso, porque o aparelho é de todos.

O APARELHO continua precisando de aprovação na gestão (fase 1): o celular gera
o identificador dele, se registra e espera. A batida só passa por aparelho
APROVADO — e o celular de uma pessoa (perfil INDIVIDUAL) só bate para ela.

Tudo o que o colaborador vê sai do MESMO cálculo da gestão (`core/espelho.py`):
não há um número no celular e outro no ERP.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os

from flask import Response, g, jsonify, render_template, request, send_from_directory, session

from . import auth, db, horario
from .core import (apuracao, banco, batida_em_abono, cadastros, competencias, dispositivos, envios, escalas, espelho, forma_de_bater,
                   fotos, marcacoes, acesso, ocorrencias, papeis, portal_do_erp, qr, recusas,
                   sem_internet)
from .core.ocorrencias import Quem
from .erros import ErroDeValidacao, ErroDoPonto, NaoAutenticado, NaoEncontrado, Recusada
from .routes import bp

logger = logging.getLogger("ponto.app")

# Por REDE (IP) e por hora. 16/10/2026, a implantação: "vamos cadastrar umas 40
# pessoas (…) se houver algum limite, pode dar problema" — no Wi-Fi do escritório
# todos saem pelo MESMO IP, e 20 códigos por hora travavam o cadastro em grupo.
# Subiram; quem protege de verdade são as travas POR PESSOA (acesso.py: 3 códigos
# por hora, 5 tentativas por código, PIN travado depois de 5 erros) e o teto de
# WhatsApp da empresa (ERP › Mensagens).
ENTRADAS_POR_HORA_POR_IP = 300
CODIGOS_POR_HORA_POR_IP = 100
# Tablet: uma obra de 80 pessoas faz 80 identificações em 15 minutos às 7h; o
# teto é folgado para isso e baixo para quem quisesse varrer CPFs.
IDENTIFICACOES_POR_HORA_POR_APARELHO = 400
PEDIDOS_DE_QR_POR_HORA_POR_APARELHO = 30
RESPOSTA_DO_QR = ("Se o CPF estiver cadastrado com telefone, o QR Code chega no WhatsApp "
                  "em instantes.")
PASTA_ESTATICA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")


def _ok(**dados):
    return jsonify({"ok": True, **dados})


def _corpo() -> dict:
    dados = request.get_json(silent=True)
    return dados if isinstance(dados, dict) else {}


def _eu() -> int:
    return int(g.ponto_colaborador_id)


def _quem(conn) -> Quem:
    p = cadastros.colaborador_por_id(conn, _eu())
    if not papeis.entra_no_app(conn, p):
        session.pop(auth.SESSAO_COLABORADOR, None)
        raise NaoAutenticado("entre com o seu CPF e PIN")
    return Quem(nome=f"{p['nome']} (pelo celular)", colaborador_id=p["id"])


def _dar_nome_ao_aparelho(conn, aparelho, pessoa: dict) -> None:
    """O celular que espera aprovação passa a dizer de quem é, NA ENTRADA com CPF
    e PIN (09/10/2026: "chega aparelho sem nome (…) devíamos aproveitar o
    cadastro, visto que é colocado o CPF"). Só enquanto PENDENTE: aparelho
    aprovado não muda de dono pelo celular. O PEDIDO feito por alguém (botão
    "Este aparelho vai bater ponto?") guarda quem pediu: outra pessoa que entre
    nele antes da aprovação não troca o nome."""
    if not aparelho or aparelho.get("status") != "PENDENTE":
        return
    if dispositivos.foi_pedido(aparelho):
        return
    db.executar(conn, "UPDATE ponto.dispositivos SET descricao = :d, colaborador_id = :c, ultimo_uso_em = now() "
                      "WHERE id = :id AND status = 'PENDENTE'",
                d=f"Celular de {pessoa['nome']} (CPF final {pessoa['cpf'][-3:]})"[:200], c=pessoa["id"],
                id=aparelho["id"])


def _aparelhos_para_oferecer(conn, aparelho, pessoa: dict) -> list[dict]:
    """Navegador novo (ou aba anônima) de quem já tem aparelho liberado: a tela
    pergunta "é este mesmo celular?" (13/10/2026) — dispositivos.mudar_de_navegador."""
    if aparelho and aparelho["status"] == "APROVADO":
        return []
    return [{"id": x["id"], "descricao": x.get("descricao") or "", "perfil": x["perfil"],
             "ultimo_uso": horario.texto(x["ultimo_uso_em"]) if x.get("ultimo_uso_em") else None}
            for x in dispositivos.aparelhos_da_pessoa(conn, pessoa["id"])]


@bp.route("/app/api/aparelho/meus-liberados")
@auth.exige_colaborador
def app_api_aparelho_meus_liberados():
    """Os aparelhos liberados de quem está logado — para o celular BLOQUEADO oferecer "este é o meu celular de
    sempre" a qualquer hora, e não só ao entrar com CPF e PIN (04/11/2026)."""
    with db.conexao() as conn:
        pessoa = cadastros.colaborador_por_id(conn, _eu())
        aparelho = None
        try:
            aparelho = dispositivos.autenticar(conn, request.headers.get("X-Device-UUID", ""),
                                               request.headers.get(auth.CABECALHO_TOKEN, ""))
        except Exception:  # noqa: BLE001 — sem aparelho reconhecido: a lista sai do mesmo jeito
            pass
        lista = _aparelhos_para_oferecer(conn, aparelho, pessoa) if pessoa else []
    return _ok(aparelhos=lista)


MUDANCAS_DE_NAVEGADOR_POR_HORA = 5


@bp.route("/app/api/aparelho/usar-este", methods=["POST"])
@auth.exige_colaborador
def app_api_aparelho_usar_este():
    """"Este navegador é o meu celular (ou o ponto da obra) de sempre": a liberação
    vem para cá e o navegador de antes para de valer. Só o responsável pelo
    aparelho, logado; poucas vezes por hora."""
    pid = _eu()
    if not auth.dentro_do_limite("mudar-navegador", str(pid), MUDANCAS_DE_NAVEGADOR_POR_HORA):
        return jsonify({"ok": False, "erro": "muitas trocas de navegador seguidas; tente mais tarde"}), 429
    d = _corpo()
    try:
        aparelho_id = int(d.get("dispositivo_id") or 0)
    except (TypeError, ValueError):
        raise ErroDeValidacao("diga qual aparelho", campo="dispositivo_id")
    with db.conexao() as conn:
        token = dispositivos.mudar_de_navegador(conn, aparelho_id, colaborador_id=pid,
                                               novo_uuid=request.headers.get("X-Device-UUID") or "",
                                               ip=auth.ip_de_quem_chama())
    return _ok(token=token)


def _aparelho_que_chama(conn):
    uuid, token = request.headers.get("X-Device-UUID", ""), request.headers.get(auth.CABECALHO_TOKEN, "")
    if not uuid or not token:
        return None
    try:
        return dispositivos.autenticar(conn, uuid, token)
    except Exception:  # noqa: BLE001 — aparelho desconhecido: segue como celular comum
        return None


def _abrir_sessao(pessoa: dict) -> None:
    session.permanent = True
    session[auth.SESSAO_COLABORADOR] = int(pessoa["id"])
    session[auth.SESSAO_NOME] = pessoa["nome"]


# ---------------------------------------------------------------------------
# A página, o manifesto e o service worker
# ---------------------------------------------------------------------------
# A página é FIXA (nenhum dado no HTML; tudo vem depois, pela API) e tem 290 KB.
# 15/12/2026, o log do pico do almoço: 11 entregas inteiras em 39 s, sempre 200,
# nunca 304. Agora ela é montada uma vez por processo, com uma "impressão
# digital" (ETag): o celular que já tem a versão atual recebe "não mudou" (304,
# sem corpo); quem não tem recebe compactada (~60 KB). Publicar reinicia o
# processo, e a impressão muda junto com a página — ninguém fica com tela velha.
_pagina: dict = {}


def _pagina_pronta() -> dict:
    if not _pagina:
        import gzip
        import hashlib
        corpo = render_template("ponto/app.html").encode("utf-8")
        _pagina.update(corpo=corpo, gz=gzip.compress(corpo, 6),
                       etag=hashlib.sha256(corpo).hexdigest()[:32])
    return _pagina


@bp.route("/app")
@auth.publica("a tela do aplicativo; sem dado nenhum até a pessoa entrar")
def app_pagina():
    pg = _pagina_pronta()
    if request.if_none_match.contains(pg["etag"]):
        resposta = Response(status=304)
    elif "gzip" in (request.headers.get("Accept-Encoding") or "").lower():
        resposta = Response(pg["gz"], mimetype="text/html")
        resposta.headers["Content-Encoding"] = "gzip"
    else:
        resposta = Response(pg["corpo"], mimetype="text/html")
    resposta.set_etag(pg["etag"])
    # "no-cache" = pode guardar, mas pergunta antes de usar (e o 304 é a resposta barata)
    resposta.headers["Cache-Control"] = "no-cache"
    resposta.headers["Vary"] = "Accept-Encoding"
    return resposta


@bp.route("/app/manifest.webmanifest")
@auth.publica("manifesto do aplicativo instalável")
def app_manifesto():
    manifesto = {
        "name": "BWS Ponto", "short_name": "Ponto", "start_url": "/ponto/app",
        "scope": "/ponto/app", "display": "standalone", "background_color": "#0A1B2E",
        "theme_color": "#12385C", "lang": "pt-BR",
        "icons": [{"src": "/erp/static/icone-192.png", "sizes": "192x192", "type": "image/png"},
                  {"src": "/erp/static/icone-512.png", "sizes": "512x512", "type": "image/png"},
                  {"src": "/erp/static/icone-512-recortavel.png", "sizes": "512x512",
                   "type": "image/png", "purpose": "maskable"}],
    }
    return Response(json.dumps(manifesto, ensure_ascii=False), mimetype="application/manifest+json")


@bp.route("/app/sw.js")
@auth.publica("service worker do aplicativo (só guarda a tela, nunca dado)")
def app_service_worker():
    resposta = send_from_directory(PASTA_ESTATICA, "sw.js", mimetype="application/javascript")
    resposta.headers["Service-Worker-Allowed"] = "/ponto/app"
    resposta.headers["Cache-Control"] = "no-cache"
    return resposta


@bp.route("/app/jsQR.js")
@auth.publica("o leitor de QR Code do tablet (biblioteca aberta, Apache 2.0)")
def app_jsqr():
    resposta = send_from_directory(PASTA_ESTATICA, "jsQR.js", mimetype="application/javascript")
    resposta.headers["Cache-Control"] = "public, max-age=604800"
    return resposta


# ---------------------------------------------------------------------------
# O manual do colaborador (15/10/2026, pedido do dono: "podemos disponibilizar
# online esse manual? ponto/app/manual.html"). Página fixa, sem dado de ninguém —
# as telas são de um banco de teste, com nomes de exemplo. A fonte é a pasta
# static/manual; o PDF é impresso dela pelo Chromium (ver HISTORICO, 15/10/2026).
# ---------------------------------------------------------------------------
PASTA_MANUAL = os.path.join(PASTA_ESTATICA, "manual")


@bp.route("/app/manual/")
@auth.publica("o manual de uso para os colaboradores; página fixa, sem dado")
def app_manual():
    resposta = send_from_directory(PASTA_MANUAL, "index.html", mimetype="text/html")
    resposta.headers["Cache-Control"] = "no-cache"
    return resposta


@bp.route("/app/manual")
@bp.route("/app/manual.html")
@auth.publica("o manual de uso; leva ao endereço com barra, que as imagens usam")
def app_manual_sem_barra():
    from flask import redirect
    return redirect("/ponto/app/manual/", code=301)


@bp.route("/app/manual/telas/<nome>")
@auth.publica("as telas do manual (imagens de um banco de teste)")
def app_manual_tela(nome: str):
    resposta = send_from_directory(os.path.join(PASTA_MANUAL, "telas"), nome)
    resposta.headers["Cache-Control"] = "public, max-age=86400"
    return resposta


@bp.route("/app/manual.pdf")
@auth.publica("o manual de uso em PDF")
def app_manual_pdf():
    return send_from_directory(PASTA_MANUAL, "manual-bws-ponto.pdf", mimetype="application/pdf",
                               download_name="Manual do BWS Ponto.pdf")


# ---------------------------------------------------------------------------
# O teste de carga na produção (15/10/2026) — core/carga.py diz por que ele NÃO
# grava batida. A página fica aberta; a simulação só responde com o teste ligado
# por um ADMIN e para aparelho aprovado.
# ---------------------------------------------------------------------------
@bp.route("/app/teste-carga/")
@auth.publica("a página do teste de carga; sem dado — a simulação exige aparelho aprovado e o teste ligado")
def app_teste_carga():
    resposta = send_from_directory(PASTA_ESTATICA, "teste-carga.html", mimetype="text/html")
    resposta.headers["Cache-Control"] = "no-cache"
    return resposta


@bp.route("/app/teste-carga")
@auth.publica("leva ao endereço com barra")
def app_teste_carga_sem_barra():
    from flask import redirect
    return redirect("/ponto/app/teste-carga/", code=301)


@bp.route("/app/api/teste-carga", methods=["GET", "POST"])
@auth.exige_aparelho
def app_api_teste_carga():
    from .core import carga
    with db.conexao() as conn:
        try:
            a = dispositivos.autenticar(conn, request.headers.get("X-Device-UUID", ""),
                                        request.headers.get(auth.CABECALHO_TOKEN))
        except Exception:  # noqa: BLE001
            raise NaoAutenticado("este aparelho não está cadastrado — use um celular ou tablet já aprovado")
        if a["status"] != "APROVADO":
            raise Recusada(f"este aparelho está {a['status'].lower()} — use um já aprovado")
        ate = carga.ligado_ate(conn)
        if request.method == "GET":
            return _ok(ligado=bool(ate), ate=carga.hora(ate),
                       aparelho=a.get("descricao") or a["perfil"])
        if not ate:
            raise Recusada("o teste de carga está desligado — um administrador liga em ERP › Ponto › Configuração")
        resultado = carga.simular(conn, a, (_corpo().get("foto_base64") or ""))
    return _ok(**resultado)


# ---------------------------------------------------------------------------
# Entrar, criar PIN, sair
# ---------------------------------------------------------------------------
@bp.route("/app/api/codigo", methods=["POST"])
@auth.publica("pedir o código de acesso por WhatsApp; resposta igual exista o CPF ou não")
def app_api_codigo():
    if not auth.dentro_do_limite("codigo", auth.ip_de_quem_chama(), CODIGOS_POR_HORA_POR_IP):
        return jsonify({"ok": False, "erro": "muitos pedidos deste lugar; tente mais tarde"}), 429
    with db.conexao() as conn:
        r = acesso.pedir_codigo(conn, _corpo().get("cpf"), ip=auth.ip_de_quem_chama())
    return _ok(**r)


@bp.route("/app/api/pin", methods=["POST"])
@auth.publica("criar ou trocar o PIN com o código do WhatsApp")
def app_api_pin():
    if not auth.dentro_do_limite("entrar", auth.ip_de_quem_chama(), ENTRADAS_POR_HORA_POR_IP):
        return jsonify({"ok": False, "erro": "muitas tentativas deste lugar; tente mais tarde"}), 429
    d = _corpo()
    with db.conexao() as conn:
        pessoa = acesso.criar_pin(conn, d.get("cpf"), d.get("codigo"), d.get("pin"))
        a = _aparelho_que_chama(conn)
        if not (a and a["status"] == "APROVADO" and a["perfil"] != "INDIVIDUAL"):
            _dar_nome_ao_aparelho(conn, a, pessoa)
        seus = _aparelhos_para_oferecer(conn, a, pessoa)
    _abrir_sessao(pessoa)
    return _ok(nome=pessoa["nome"], aparelhos_seus=seus)


@bp.route("/app/api/entrar", methods=["POST"])
@auth.publica("entrar com CPF e PIN")
def app_api_entrar():
    if not auth.dentro_do_limite("entrar", auth.ip_de_quem_chama(), ENTRADAS_POR_HORA_POR_IP):
        return jsonify({"ok": False, "erro": "muitas tentativas deste lugar; tente mais tarde"}), 429
    d = _corpo()
    with db.conexao() as conn:
        # No aparelho da obra ninguém entra com CPF e PIN: com a sessão aberta,
        # o tablet deixaria de ser da obra e mostraria o mês daquela pessoa a
        # quem passasse na frente.
        a = _aparelho_que_chama(conn)
        pessoa = acesso.entrar(conn, d.get("cpf"), d.get("pin"))
        # No ponto da obra (ou de equipe), só o RESPONSÁVEL entra no "Meu ponto"
        # (pedido do dono, 07/10/2026: "se ela quiser acessar o ponto dela,
        # particular, ela não consegue"). Os outros, cada um pelo seu celular.
        # Desde 08/10/2026 o administrativo de obra também entra (core/papeis.py):
        # ele consulta e pede pelas pessoas da obra em que o aparelho está.
        if a and a["status"] == "APROVADO" and a["perfil"] != "INDIVIDUAL" \
                and a.get("colaborador_id") != pessoa["id"] and not papeis.e_administrativo(conn, pessoa):
            raise Recusada("este é o ponto da obra — só o responsável por ele (ou o administrativo da obra) "
                           "entra aqui")
        _dar_nome_ao_aparelho(conn, a, pessoa)
        seus = _aparelhos_para_oferecer(conn, a, pessoa)
    _abrir_sessao(pessoa)
    return _ok(nome=pessoa["nome"], aparelhos_seus=seus)


@bp.route("/app/api/confirmar-pin", methods=["POST"])
@auth.exige_colaborador
def app_api_confirmar_pin():
    """O PIN de quem está logado, de novo — para sair da tela de batida do ponto
    da obra (10/10/2026): a batida fica na frente de todo mundo, e o "‹ Início"
    dali abriria a consulta de quem entrou. Erros contam para o bloqueio, como
    na entrada."""
    if not auth.dentro_do_limite("entrar", auth.ip_de_quem_chama(), ENTRADAS_POR_HORA_POR_IP):
        return jsonify({"ok": False, "erro": "muitas tentativas deste lugar; tente mais tarde"}), 429
    with db.conexao() as conn:
        p = cadastros.colaborador_por_id(conn, _eu())
        if not p:
            raise NaoAutenticado("entre com o seu CPF e PIN")
        acesso.entrar(conn, p["cpf"], _corpo().get("pin"))
    return _ok()


@bp.route("/app/api/sair", methods=["POST"])
@auth.publica("sair sempre pode — apagar a própria sessão não revela nada")
def app_api_sair():
    session.pop(auth.SESSAO_COLABORADOR, None)
    session.pop(auth.SESSAO_NOME, None)
    return _ok()


# ---------------------------------------------------------------------------
# O aparelho
# ---------------------------------------------------------------------------
@bp.route("/app/api/aparelho")
@auth.publica("o próprio aparelho pergunta como está; exige o token dele")
def app_api_aparelho():
    uuid = request.headers.get("X-Device-UUID", "")
    token = request.headers.get(auth.CABECALHO_TOKEN, "")
    if not uuid or not token:
        return _ok(aparelho=None)
    with db.conexao() as conn:
        try:
            a = dispositivos.autenticar(conn, uuid, token)
        except Exception:  # noqa: BLE001 — uuid desconhecido ou token velho
            return _ok(aparelho=None)
        obras = dispositivos.obras_de(conn, a["id"])
        dono = cadastros.colaborador_por_id(conn, a["colaborador_id"]) if a["colaborador_id"] else None
        lista_obras = [cadastros.obra_para_json(o) for o in cadastros.listar_obras(conn)
                       if not obras or o["id"] in obras]
    return _ok(aparelho={"status": a["status"], "perfil": a["perfil"], "descricao": a["descricao"],
                         "vencimento": dispositivos.vencimento(a) if a["status"] == "APROVADO" else None,
                         "dono": (dono["nome"].split(" ")[0] if dono else None),
                         # já está na fila de Validações pelo pedido de alguém?
                         "pedido": dispositivos.foi_pedido(a),
                         # o BLOQUEADO diz por quê, quando e qual é (04/11/2026, o dono: "aparece bloqueado, o
                         # cadastro está normal, o celular está aprovado (…) e ninguém consegue entender por quê")
                         "codigo": dispositivos.codigo_curto(a["device_uuid"]),
                         "motivo_bloqueio": a.get("motivo_bloqueio") if a["status"] == "BLOQUEADO" else None,
                         "bloqueado_em": horario.texto(a.get("bloqueado_em")) if a["status"] == "BLOQUEADO" else None,
                         "obras": lista_obras})


@bp.route("/app/api/aparelho/identificar", methods=["POST"])
@auth.exige_colaborador
def app_api_aparelho_identificar():
    """O celular que espera aprovação passa a dizer de quem é. Só enquanto
    PENDENTE: aparelho aprovado não muda de dono pelo celular."""
    uuid = request.headers.get("X-Device-UUID", "")
    token = request.headers.get(auth.CABECALHO_TOKEN, "")
    with db.conexao() as conn:
        try:
            a = dispositivos.autenticar(conn, uuid, token)
        except Exception:  # noqa: BLE001
            raise NaoEncontrado("aparelho não encontrado")
        if a["status"] != "PENDENTE":
            return _ok(mudou=False)
        _dar_nome_ao_aparelho(conn, a, cadastros.colaborador_por_id(conn, _eu()))
    return _ok(mudou=True)


@bp.route("/app/api/aparelho/pedir", methods=["POST"])
@auth.exige_colaborador
def app_api_aparelho_pedir():
    """"Este aparelho vai bater ponto? Pedir a aprovação" — só DEPOIS de entrar
    com CPF e PIN (14/10/2026, o dono: "antes de tudo precisa ser feito o cadastro
    do telefone e gerado um PIN. Aquilo é a segurança inicial. Depois desse momento
    é que eu poderia pedir para que o telefone fosse aprovado"). O pedido leva o
    nome de quem pediu e entra na fila de Validações; o TIPO (celular pessoal,
    ponto da obra, de equipe) é de quem aprova."""
    uuid = request.headers.get("X-Device-UUID", "")
    token = request.headers.get(auth.CABECALHO_TOKEN, "")
    with db.conexao() as conn:
        try:
            a = dispositivos.autenticar(conn, uuid, token)
        except Exception:  # noqa: BLE001
            raise NaoEncontrado("aparelho não encontrado — feche e abra de novo")
        if a["status"] != "PENDENTE":
            return _ok(pedido=False, status=a["status"])
        dispositivos.marcar_pedido(conn, a["id"], cadastros.colaborador_por_id(conn, _eu()))
    return _ok(pedido=True, status="PENDENTE")


# ---------------------------------------------------------------------------
# Eu, hoje, o mês
# ---------------------------------------------------------------------------
def _com_modo(conn, obras: list[dict]) -> list[dict]:
    """As obras para a tela, com o que cada uma faz fora da cerca (bloquear ou
    mandar para conferência): a tela só oferece "bater escolhendo a obra" quando
    a batida vai ser aceita (09/10/2026 — a tela prometia conferência e o
    servidor recusava). Uma consulta para todas (15/12/2026)."""
    modos = marcacoes.modos_fora_da_cerca(conn, [o["id"] for o in obras])
    return [{**cadastros.obra_para_json(o), "fora_da_cerca": modos[int(o["id"])]} for o in obras]


def _obras_da_pessoa(conn, colaborador_id: int, cadastradas: list | None = None) -> list[dict]:
    ids = cadastros.obras_da_pessoa(conn, colaborador_id)
    todas = cadastros.listar_obras(conn) if cadastradas is None else cadastradas
    return _com_modo(conn, [o for o in todas if o["id"] in ids])


@bp.route("/app/api/eu")
@auth.exige_colaborador
def app_api_eu():
    with db.conexao() as conn:
        quem = _quem(conn)
        p = cadastros.colaborador_por_id(conn, quem.colaborador_id)
        hoje = horario.hoje()
        esp = espelho.montar(conn, p["id"], hoje, hoje)
        pedidos = ocorrencias.listar(conn, quem, status="PENDENTES")
        saldo = banco.saldo(conn, p["id"]) if p.get("regime_banco") not in (None, "SEM_BANCO") else None
        # a lista das obras ativas, UMA vez por pedido (15/12/2026: eram duas)
        cadastradas = cadastros.listar_obras(conn)
        obras = _obras_da_pessoa(conn, p["id"], cadastradas)
        no_celular = forma_de_bater.pode_no_celular(p, forma_de_bater.em_vigor(conn))
        pede = papeis.pede_pelo_proprio_celular(conn, p)
        administrativo = papeis.e_administrativo(conn, p)
        # Para ESCOLHER a obra (sem localização, ou fora da cerca, explicando): as do
        # cadastro; sem nenhuma, todas as ativas — a obra do cadastro não trava
        # ninguém (13/10/2026).
        para_escolher = obras or _com_modo(conn, cadastradas)
        # O ACESSO AO PORTAL (17/11/2026): em que pé está o pedido desta
        # pessoa. Nunca derruba a tela — ponto sem portal continua batendo
        # ponto, que é o que ele existe para fazer.
        portal = portal_do_erp.meu_estado(conn, p)
    return _ok(nome=p["nome"], primeiro_nome=p["nome"].split(" ")[0], bate_no_celular=no_celular,
               pede_no_celular=pede, administrativo=administrativo, portal=portal,
               cpf_final=p["cpf"][-3:], obra_principal=p.get("obra_codigo"),
               obras=obras, obras_para_escolher=para_escolher, hoje=esp["dias"][0], pedidos_pendentes=len(pedidos),
               # o pedido de correção escolhe entre TODAS as obras ativas (16/10/2026)
               obras_cadastradas=[cadastros.obra_para_json(o) for o in cadastradas],
               banco=({"saldo": saldo["saldo"], "regime": saldo["regime_rotulo"]} if saldo else None))


# ---------------------------------------------------------------------------
# O ponto em dia (17/10/2026, core/qualidade.py): o meu, e o da minha equipe
# ---------------------------------------------------------------------------
def _mes_pedido():
    from .core import competencias
    inicio = competencias.primeiro_dia(request.args.get("competencia") or horario.hoje())
    return inicio, competencias.ultimo_dia(inicio)


# ---------------------------------------------------------------------------
# PEDIR ACESSO AO PORTAL (17/11/2026) — ver core/portal_do_erp.py
#
# A pessoa está autenticada aqui com CPF e PIN; o que falta ao sistema é o
# e-mail dela. Ela informa, o pedido entra na fila do DP, e quem libera é o
# ERP pela porta que já existia. O ponto não cria acesso nenhum.
# ---------------------------------------------------------------------------
@bp.route("/app/api/portal/pedir", methods=["POST"])
@auth.exige_colaborador
def app_api_portal_pedir():
    d = _corpo()
    with db.conexao() as conn:
        _quem(conn)                       # confirma que ela ainda entra no app
        p = cadastros.colaborador_por_id(conn, _eu())
        r = portal_do_erp.pedir(conn, p, d.get("email") or "")
    if not r.get("ok"):
        return jsonify({"ok": False, **r}), 400
    return _ok(**{k: v for k, v in r.items() if k != "ok"})


@bp.route("/app/api/qualidade/meu")
@auth.exige_colaborador
def app_api_qualidade_meu():
    """O meu mês: quantos dias em dia, os pontos, o selo e cada problema."""
    from .core import qualidade
    inicio, fim = _mes_pedido()
    try:
        with db.conexao() as conn:
            quem = _quem(conn)
            r = dict(qualidade.da_pessoa_guardada(conn, quem.colaborador_id, inicio, fim))
    except qualidade.Ocupado as e:            # 21/10/2026: nunca duas contas pesadas juntas
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    r.pop("_por_obra", None)
    return _ok(**r, competencia=f"{inicio:%Y-%m}")


@bp.route("/app/api/qualidade/equipe")
@auth.exige_colaborador
def app_api_qualidade_equipe():
    """Quem responde por um ponto da obra (ou de equipe) vê as pessoas que batem
    no aparelho dele — o dono: "ele é responsável por aquelas pessoas, precisa
    batalhar para que o ponto seja batido por completo"."""
    from .core import qualidade
    inicio, fim = _mes_pedido()
    try:
        with db.conexao() as conn:
            quem = _quem(conn)
            if not qualidade.e_responsavel(conn, quem.colaborador_id):
                raise NaoEncontrado("você não responde por um ponto da obra")
            ids = qualidade.equipe_do_responsavel(conn, quem.colaborador_id, inicio, fim)
            r = qualidade.avaliar(conn, ids, inicio, fim, esperar=0)
    except qualidade.Ocupado as e:            # 21/10/2026: nunca duas contas pesadas juntas
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    return _ok(geral=r["geral"], pessoas=r["pessoas"], limite_ajustes=r["limite_ajustes"],
               competencia=f"{inicio:%Y-%m}")


@bp.route("/app/api/obra-aqui")
@auth.exige_colaborador
def app_api_obra_aqui():
    """A obra ATIVA em cuja cerca a pessoa está agora, entre TODAS — não só as do
    cadastro dela (13/10/2026: "aparece 'nenhuma obra sua tem localização
    cadastrada', não aparece a lista, e outro celular no mesmo lugar bate
    normal"). Achada, a tela deixa bater nela; o servidor aceita e manda para
    conferência só pelo que ela tiver de estranho — a obra do cadastro não conta
    (decisão do dono, 13/10/2026)."""
    from .core import geo
    try:
        lat, lon = float(request.args.get("lat")), float(request.args.get("lon"))
    except (TypeError, ValueError):
        return _ok(obra=None)
    precisao = request.args.get("precisao")
    with db.conexao() as conn:
        candidatas = [o for o in cadastros.listar_obras(conn, so_ativas=True)
                      if geo.coordenada_valida(o.get("latitude"), o.get("longitude"))]
        situacao, obra, _ = geo.localizar_obra(lat, lon, float(precisao) if precisao else None, candidatas)
        if situacao not in (geo.DENTRO, geo.BORDA) or not obra:
            return _ok(obra=None)
        return _ok(obra={**cadastros.obra_para_json(obra),
                         "fora_da_cerca": marcacoes.modo_fora_da_cerca(conn, int(obra["id"]))},
                   na_borda=situacao == geo.BORDA)


@bp.route("/app/api/mes")
@auth.exige_colaborador
def app_api_mes():
    with db.conexao() as conn:
        quem = _quem(conn)
        esp = espelho.do_mes(conn, quem.colaborador_id, request.args.get("competencia"))
        eu = cadastros.colaborador_por_id(conn, quem.colaborador_id)
        from .core import negativas
        negativas.nos_dias(conn, quem.colaborador_id, esp["dias"])     # o pedido negado aparece no dia
    return _ok(pessoa=pessoa_do_espelho(eu) if eu else None,
               competencia=esp["competencia"], resumo=esp["resumo"], dias=esp["dias"],
               competencia_fechada=esp["competencia_fechada"])


def pessoa_do_espelho(p: dict) -> dict:
    """O cabeçalho do espelho no aplicativo (28/10/2026): na tela, o CPF só com o final;
    o completo vai só na folha para imprimir, que é a que se assina."""
    return {"id": p["id"], "nome": p["nome"], "funcao": p.get("funcao"), "obra": p.get("obra_codigo"),
            "obra_nome": p.get("obra_nome"), "cpf_final": (p.get("cpf") or "")[-3:],
            "tem_banco": banco.tem_banco(p.get("regime_banco"))}


PERIODO_MAXIMO_DIAS = 62


def periodo_pedido() -> tuple[dt.date, dt.date] | None:
    """O período livre da folha (29/10/2026, o dono: "preciso permitir uma seleção de um período também"):
    `de` e `ate` no endereço, até 62 dias — o corte da folha (21 a 20) cabe. Sem eles, None (o mês)."""
    de, ate = request.args.get("de"), request.args.get("ate")
    if not de and not ate:
        return None
    try:
        inicio, fim = dt.date.fromisoformat(str(de)), dt.date.fromisoformat(str(ate))
    except ValueError as e:
        raise ErroDeValidacao("período ilegível — escolha o primeiro e o último dia") from e
    if fim < inicio:
        raise ErroDeValidacao("o último dia vem antes do primeiro")
    if (fim - inicio).days + 1 > PERIODO_MAXIMO_DIAS:
        raise ErroDeValidacao(f"o período vai até {PERIODO_MAXIMO_DIAS} dias")
    return inicio, fim


def folha_do_espelho(conn, colaborador_id: int, gerado_por: str):
    """A folha do espelho para imprimir ou salvar em PDF — a MESMA que o DP imprime
    no ERP (templates/ponto/espelho_impressao.html), aberta pelo aplicativo. Com `de` e
    `ate`, a do período escolhido (os dias e os totais dele)."""
    periodo = periodo_pedido()
    if periodo:
        esp = espelho.montar(conn, colaborador_id, *periodo)
        esp["competencia"] = f"{periodo[0]:%Y-%m}"
        esp["competencia_fechada"] = (competencias.esta_fechada(conn, competencias.primeiro_dia(periodo[0]))
                                      and competencias.esta_fechada(conn, competencias.primeiro_dia(periodo[1])))
        esp["periodo"] = True
    else:
        esp = espelho.do_mes(conn, colaborador_id, request.args.get("competencia"))
    return render_template("ponto/espelho_impressao.html", e=esp, do_aplicativo=True,
                           imprimir_ja=request.args.get("imprimir") == "1",
                           gerado_em=horario.para_local(horario.agora()).strftime("%d/%m/%Y %H:%M"),
                           gerado_por=gerado_por)


def folhas_da_equipe(conn, ids: list[int], gerado_por: str):
    """As folhas de VÁRIAS pessoas num arquivo só (05/11/2026, o dono: "a pessoa tem 40 pessoas que emitem a folha e
    fazer isso um por um"), uma página por pessoa, em ordem de nome. O cálculo é o MESMO da folha de uma pessoa — o
    `espelho.Lote` só lê o banco de uma vez para todas."""
    periodo = periodo_pedido()
    if periodo:
        inicio, fim = periodo
    else:
        inicio = competencias.primeiro_dia(request.args.get("competencia") or horario.hoje())
        fim = competencias.ultimo_dia(inicio)
    pessoas = sorted((p for p in (cadastros.colaborador_por_id(conn, i) for i in sorted(set(ids))) if p),
                     key=lambda p: (p.get("nome") or "").upper())
    if not pessoas:
        raise NaoEncontrado("ninguém da equipe no período")
    fechada = (competencias.esta_fechada(conn, competencias.primeiro_dia(inicio))
               and competencias.esta_fechada(conn, competencias.primeiro_dia(fim)))
    lote = espelho.Lote(conn, pessoas, inicio, fim)
    folhas = []
    for p in pessoas:
        esp = espelho.montar(conn, int(p["id"]), inicio, fim, lote=lote)
        esp["competencia"], esp["competencia_fechada"], esp["periodo"] = f"{inicio:%Y-%m}", fechada, bool(periodo)
        folhas.append(esp)
    return render_template("ponto/espelho_impressao.html", folhas=folhas, do_aplicativo=True,
                           imprimir_ja=request.args.get("imprimir") == "1",
                           gerado_em=horario.para_local(horario.agora()).strftime("%d/%m/%Y %H:%M"),
                           gerado_por=gerado_por)


def folha_que_nao_abriu(erro: Exception):
    """A folha é uma PÁGINA (não um JSON): o erro também volta como página, com o caminho de volta."""
    from markupsafe import escape
    status = getattr(erro, "status", 400)
    return Response(f"""<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Espelho de ponto</title><body style="font-family:Arial,sans-serif;padding:24px;color:#14213A">
<h2>Não foi possível abrir o espelho</h2><p>{escape(getattr(erro, "mensagem", str(erro)))}.</p>
<p><a href="/ponto/app">‹ Voltar ao aplicativo</a></p></body>""", status=status, mimetype="text/html")


@bp.route("/app/espelho/imprimir")
@auth.exige_colaborador
def app_espelho_imprimir():
    """O meu espelho do mês, para imprimir ou guardar em PDF."""
    try:
        with db.conexao() as conn:
            quem = _quem(conn)
            return folha_do_espelho(conn, quem.colaborador_id, quem.nome)
    except ErroDoPonto as e:
        return folha_que_nao_abriu(e)


@bp.route("/app/api/banco")
@auth.exige_colaborador
def app_api_banco():
    with db.conexao() as conn:
        quem = _quem(conn)
        s = banco.saldo(conn, quem.colaborador_id)
    return _ok(**s)


# ---------------------------------------------------------------------------
# Bater
# ---------------------------------------------------------------------------
@bp.route("/app/api/bater", methods=["POST"])
@auth.exige_colaborador_ou_aparelho
def app_api_bater():
    """No celular da pessoa, o CPF é o da sessão — não se bate por outro. No
    tablet da obra (sem sessão), quem bate é quem o tablet IDENTIFICOU: vem o
    bilhete de `/app/api/tablet/identificar` (QR ou CPF), que vale 2 minutos e
    só neste aparelho. O CPF solto continua aceito, para o tablet de versão
    anterior que ainda estiver aberto em alguma obra."""
    d = _corpo()
    identificacao, registrado_por = None, None
    with db.conexao() as conn:
        # O BILHETE VEM PRIMEIRO (achado do dono, 13/10/2026: "bati o ponto de outra
        # pessoa no ponto da obra, diz que bateu, mas não aparece no espelho"). Desde
        # 10/10 o ponto da obra tem alguém logado (o responsável), e a sessão dele
        # passava na frente: a batida de quem se identificou ia para o nome de quem
        # entrou. O bilhete é de uma pessoa e deste aparelho — é ele que diz quem bate.
        if d.get("bilhete"):
            aparelho = _aparelho_da_obra(conn)
            if qr.bilhete_de_pedido(d["bilhete"]):
                raise Recusada("esta identificação é de pedido — para bater, identifique-se de novo")
            colaborador_id, identificacao = qr.conferir_bilhete(d["bilhete"], aparelho["id"])
            p = cadastros.colaborador_por_id(conn, colaborador_id)
            if not p:
                raise ErroDeValidacao("identifique-se de novo", campo="bilhete")
            cpf = p["cpf"]
            if identificacao == qr.IDENT_NOME:
                # No banco, como CPF (a lista da migração 003); a marca vai em `registrado_por`,
                # e é por ela que a conferência do rosto confere SEMPRE esta batida.
                responsavel = cadastros.colaborador_por_id(conn, int(session[auth.SESSAO_COLABORADOR])) \
                    if session.get(auth.SESSAO_COLABORADOR) else None
                identificacao = qr.IDENT_CPF
                registrado_por = (marcacoes.IDENTIFICADA_PELO_NOME
                                  + (f" — {responsavel['nome']}" if responsavel else ""))
        elif g.get("ponto_via") == "colaborador":
            # No ponto da obra, ninguém bate pela sessão: lá a pessoa se identifica.
            a = _aparelho_que_chama(conn)
            if a and a.get("status") == "APROVADO" and a.get("perfil") != "INDIVIDUAL":
                raise Recusada("no ponto da obra, quem bate se identifica (QR Code ou CPF) na tela de batida")
            p = cadastros.colaborador_por_id(conn, _eu())
            if not p:
                raise NaoAutenticado("entre com o seu CPF e PIN")
            recusa = forma_de_bater.recusa_no_celular(p, forma_de_bater.em_vigor(conn))
            if recusa:
                _recusar_em_separado("celular próprio sem exceção cadastrada", cpf=p["cpf"], obra=d.get("obra"))
                raise Recusada(recusa)
            cpf, identificacao = p["cpf"], "SESSAO"
        else:
            cpf = d.get("cpf")
        marcacao, repetida = marcacoes.registrar(
            conn, cpf=cpf, obra=d.get("obra"), origem="PWA", registrado_por=registrado_por,
            device_uuid=request.headers.get("X-Device-UUID") or d.get("device_uuid"),
            device_token=request.headers.get(auth.CABECALHO_TOKEN), via_chave=False,
            latitude=d.get("latitude"), longitude=d.get("longitude"), precisao=d.get("precisao"),
            timestamp_dispositivo=d.get("timestamp_dispositivo"),
            foto_base64=d.get("foto_base64"), ip=auth.ip_de_quem_chama(),
            identificacao=identificacao, justificativa=d.get("justificativa"),
            camera_travada=bool(d.get("camera_travada")))
        comprovante = _comprovante(conn, marcacao["id"])
    fotos.disparar_envio()
    # quem está de atestado e bateu (15/12/2026): a batida já está gravada; a tela avisa e a obra e o DP recebem
    # o WhatsApp (core/batida_em_abono.py). Nunca derruba a resposta.
    abono = batida_em_abono.avisar_sem_derrubar(marcacao["id"]) if not repetida else None
    return _ok(repetida=repetida, comprovante=comprovante,
               status=marcacao["status"], motivo_analise=marcacao.get("motivo_analise"),
               aviso_abono=(abono or {}).get("aviso")), \
        (200 if repetida else 201)


# ---------------------------------------------------------------------------
# O tablet da obra: identificar por QR ou CPF, e "esqueci meu QR"
# ---------------------------------------------------------------------------
def _aparelho_da_obra(conn) -> dict:
    """O aparelho que chama, conferido: aprovado e de obra (compartilhado ou de
    lista). Celular de uma pessoa não identifica os outros."""
    try:
        a = dispositivos.autenticar(conn, request.headers.get("X-Device-UUID", ""),
                                    request.headers.get(auth.CABECALHO_TOKEN))
    except Exception:  # noqa: BLE001 — uuid desconhecido ou token velho
        raise NaoAutenticado("aparelho não reconhecido — peça para a gestão aprovar de novo")
    if a["status"] != "APROVADO":
        raise Recusada(f"aparelho {a['status'].lower()}")
    if a["perfil"] == "INDIVIDUAL":
        raise Recusada("este é o celular de uma pessoa, não o aparelho da obra")
    v = dispositivos.vencimento(a)
    if v and v["vencido"]:
        raise Recusada(f"a liberação deste aparelho venceu em {dt.date.fromisoformat(v['valido_ate']):%d/%m/%Y} "
                       "— peça a renovação ao RH")
    return a


def _recusar_em_separado(motivo: str, *, cpf: str | None, obra, **detalhes) -> None:
    """A recusa sobrevive ao erro que vem depois (mesma regra da batida)."""
    with db.conexao() as separada:
        recusas.registrar(separada, motivo=motivo, device_uuid=request.headers.get("X-Device-UUID"),
                          cpf=cpf, obra=obra, origem="PWA", ip=auth.ip_de_quem_chama(), **detalhes)


@bp.route("/app/api/tablet/identificar", methods=["POST"])
@auth.exige_aparelho
def app_api_tablet_identificar():
    """Quem está na frente do tablet: pelo QR Code que a câmera leu ou pelo CPF
    digitado. Devolve nome, função e o bilhete da batida. Não registra batida."""
    d = _corpo()
    with db.conexao() as conn:
        aparelho = _aparelho_da_obra(conn)
        if not auth.dentro_do_limite("identificar", str(aparelho["id"]),
                                     IDENTIFICACOES_POR_HORA_POR_APARELHO):
            return jsonify({"ok": False, "erro": "muitas identificações neste aparelho; "
                                                 "espere alguns minutos"}), 429
        obra = cadastros.resolver_obra(conn, d.get("obra")) if d.get("obra") else None
        conteudo = str(d.get("qr") or "").strip()
        lido = None
        if conteudo:
            if conteudo.startswith(qr.PREFIXO_WHATSAPP) and not db.tem_003(conn):
                raise Recusada("o QR Code ainda não foi ativado — digite o CPF")
            lido = qr.ler(conn, conteudo)
            if lido.problema:
                dono = cadastros.colaborador_por_id(conn, lido.colaborador_id) if lido.colaborador_id else None
                motivo = ("QR Code antigo (" + lido.identificacao + ")") if lido.antigo else "QR Code desconhecido"
                _recusar_em_separado(motivo, cpf=(dono or {}).get("cpf"), obra=d.get("obra"))
                raise Recusada(lido.problema)
            pessoa = cadastros.colaborador_por_id(conn, lido.colaborador_id)
            identificacao = lido.identificacao
        elif d.get("escolha"):
            # Pela busca do NOME (27/10/2026): só com a escolha assinada que a busca deu,
            # deste aparelho e com o responsável conectado (busca_nome.py).
            if not session.get(auth.SESSAO_COLABORADOR):
                raise Recusada("a busca pelo nome é do responsável: entre com CPF e PIN")
            pessoa = cadastros.colaborador_por_id(conn, qr.conferir_escolha(d["escolha"], int(aparelho["id"])))
            identificacao = qr.IDENT_NOME
        else:
            cpf = cadastros.normalizar_cpf(d.get("cpf"))
            pessoa = cadastros.colaborador_por_cpf(conn, cpf)
            if not pessoa:
                _recusar_em_separado("CPF não identificado no tablet", cpf=cpf, obra=d.get("obra"))
                raise Recusada("CPF não encontrado — confira os números")
            identificacao = qr.IDENT_CPF
        if not pessoa or pessoa["situacao"] == "DESLIGADO" or not pessoa["ativo_no_ponto"]:
            raise Recusada("cadastro inativo no ponto — procure a administração da obra")
        if pessoa["situacao"] == "AFASTADO" and not d.get("para_pedido"):
            # Na hora da identificação, antes da foto (o servidor recusaria a batida).
            _recusar_em_separado(marcacoes.AFASTADO_NAO_BATE, cpf=pessoa["cpf"], obra=d.get("obra"))
            raise Recusada(marcacoes.AFASTADO_NAO_BATE)
        periodo = marcacoes.fora_do_contrato(pessoa, escalas.dia_de_trabalho(conn, pessoa, horario.agora()))
        if periodo:
            _recusar_em_separado(periodo, cpf=pessoa["cpf"], obra=d.get("obra"))
            raise Recusada(periodo)
        if obra:
            motivo = dispositivos.autorizado_para(
                aparelho, int(pessoa["id"]), int(obra["id"]),
                dispositivos.autorizados_de(conn, aparelho["id"]),
                dispositivos.obras_de(conn, aparelho["id"]))
            if motivo:
                _recusar_em_separado(motivo, cpf=pessoa["cpf"], obra=d.get("obra"))
                raise Recusada(motivo)
        if lido and lido.qr_id:
            qr.registrar_uso(conn, lido.qr_id)
        bilhete = qr.emitir_bilhete(int(pessoa["id"]), int(aparelho["id"]), identificacao,
                                    para_pedido=bool(d.get("para_pedido")))
        dispositivos.marcar_uso(conn, aparelho["id"])
        # A última batida da pessoa, se foi há pouco: a tela pergunta "bater de novo?"
        # antes de registrar outra (13/10/2026 — a batida repetida). Não bloqueia.
        ultima = db.um(conn, """SELECT timestamp_servidor FROM ponto.marcacoes
                                 WHERE colaborador_id = :c AND status <> 'REJEITADA'
                                 ORDER BY timestamp_servidor DESC LIMIT 1""", c=pessoa["id"])
        recente = None
        if ultima:
            minutos = (horario.agora() - ultima["timestamp_servidor"]).total_seconds() / 60
            if 0 <= minutos < apuracao.BATIDA_REPETIDA_MIN:
                recente = {"hora": horario.para_local(ultima["timestamp_servidor"]).strftime("%H:%M"),
                           "ha_minutos": int(minutos)}
    partes = pessoa["nome"].split()
    return _ok(bilhete=bilhete, nome=pessoa["nome"], primeiro_nome=partes[0].title() if partes else "",
               # para guardar a batida se a internet cair entre a identificação e o envio
               colaborador_id=int(pessoa["id"]),
               funcao=pessoa.get("funcao"), identificacao=identificacao, batida_recente=recente,
               validade_segundos=qr.BILHETE_PEDIDO_S if d.get("para_pedido") else qr.BILHETE_VALIDADE_S,
               tem_banco=banco.tem_banco(pessoa.get("regime_banco")))


# ---------------------------------------------------------------------------
# Sem internet no ponto da obra (16/10/2026, core/sem_internet.py)
# ---------------------------------------------------------------------------
@bp.route("/app/api/tablet/lista-sem-internet")
@auth.exige_aparelho
def app_api_tablet_lista_sem_internet():
    """A lista que o ponto da obra guarda para reconhecer CPF e QR sem conexão."""
    with db.conexao() as conn:
        aparelho = _aparelho_da_obra(conn)
        lista = sem_internet.lista_do_aparelho(conn, aparelho)
    return _ok(**lista)


@bp.route("/app/api/tablet/bater-sem-internet", methods=["POST"])
@auth.exige_aparelho
def app_api_tablet_bater_sem_internet():
    """Uma batida que o ponto da obra guardou sem internet e manda agora. Mandar
    a mesma de novo (a resposta se perdeu) devolve a primeira — não duplica."""
    d = _corpo()
    with db.conexao() as conn:
        aparelho = _aparelho_da_obra(conn)
        marcacao, ja_existia = sem_internet.registrar(
            conn, aparelho, d, device_uuid=request.headers.get("X-Device-UUID", ""),
            device_token=request.headers.get(auth.CABECALHO_TOKEN, ""), ip=auth.ip_de_quem_chama())
        comprovante = _comprovante(conn, marcacao["id"])
    fotos.disparar_envio()
    if not ja_existia:          # a batida guardada sem internet também avisa a obra e o DP (15/12/2026)
        batida_em_abono.avisar_sem_derrubar(marcacao["id"])
    return _ok(ja_existia=ja_existia, comprovante=comprovante, status=marcacao["status"],
               motivo_analise=marcacao.get("motivo_analise")), (200 if ja_existia else 201)


@bp.route("/app/api/tablet/pedido", methods=["POST"])
@auth.exige_aparelho
def app_api_tablet_pedido():
    """Atestado, licença, ajuste e compensação entregues NO APARELHO DA OBRA
    (ou no de grupo): a pessoa se identifica (QR ou CPF, o mesmo bilhete da
    batida) e o documento é fotografado ali. Decisão do dono, 06/10/2026: quem
    faz pedido é quem tem permissão de bater o ponto."""
    from .core import licencas
    d = _corpo()
    with db.conexao() as conn:
        aparelho = _aparelho_da_obra(conn)
        colaborador_id, _ = qr.conferir_bilhete(d.get("bilhete"), aparelho["id"])
        pessoa = cadastros.colaborador_por_id(conn, colaborador_id)
        if not pessoa:
            raise ErroDeValidacao("identifique-se de novo", campo="bilhete")
        nome_ap = (aparelho.get("descricao") or "aparelho da obra")[:60]
        quem = Quem(nome=f"{pessoa['nome']} — no aparelho {nome_ap}"[:120], colaborador_id=colaborador_id)
        dados = {k: v for k, v in d.items() if k not in ("bilhete", "aprovar_ja", "colaborador_id")}
        dados["colaborador_id"] = colaborador_id
        if not dados.get("obra") and str(dados.get("tipo") or "").upper() == "AJUSTE_BATIDA":
            dados["obra"] = d.get("obra_do_aparelho")
        if not licencas.disponivel(conn):
            raise Recusada("aplique as atualizações do ponto para fazer pedidos no aparelho da obra")
        o = ocorrencias.criar(conn, quem, dados, origem="APARELHO")
    return _ok(pedido={"id": o["id"], "rotulo": o["rotulo"], "etapa": o.get("etapa_atual")}), 201


def _quem_no_aparelho(conn, d: dict):
    """A pessoa identificada no ponto da obra (o bilhete de QR ou CPF) e o Quem
    do pedido em nome dela."""
    aparelho = _aparelho_da_obra(conn)
    colaborador_id, _ = qr.conferir_bilhete(d.get("bilhete"), aparelho["id"])
    pessoa = cadastros.colaborador_por_id(conn, colaborador_id)
    if not pessoa:
        raise ErroDeValidacao("identifique-se de novo", campo="bilhete")
    nome_ap = (aparelho.get("descricao") or "aparelho da obra")[:60]
    return pessoa, Quem(nome=f"{pessoa['nome']} — no aparelho {nome_ap}"[:120], colaborador_id=colaborador_id)


@bp.route("/app/api/tablet/dia", methods=["POST"])
@auth.exige_aparelho
def app_api_tablet_dia():
    """O dia de quem se identificou no ponto da obra — o que já bateu, o que a
    escala esperava e o que falta —, para o ajuste abrir com os horários já
    postos (10/10/2026: "tem que buscar do cadastro (…) se os pontos que a pessoa
    bate são 7, 12, 13 e 17 horas"). Só o dia pedido, só da própria pessoa."""
    from .core.ocorrencias import _data
    d = _corpo()
    with db.conexao() as conn:
        pessoa, _ = _quem_no_aparelho(conn, d)
        dia = _data(d.get("data"), "data")
        if dia > horario.hoje():
            raise ErroDeValidacao("esse dia ainda não chegou", campo="data")
        # Vários dias de uma vez (12/10/2026: "corrigir o ponto do dia 5 ao dia 9"):
        # `ate` é o último dia da faixa, no máximo 31 dias e nunca depois de hoje.
        ate = _data(d.get("ate"), "ate") if d.get("ate") else dia
        if ate < dia:
            raise ErroDeValidacao("o último dia é antes do primeiro", campo="ate")
        ate = min(ate, horario.hoje())
        if (ate - dia).days + 1 > ocorrencias.MAX_DIAS_DE_AJUSTE:
            raise ErroDeValidacao(f"no máximo {ocorrencias.MAX_DIAS_DE_AJUSTE} dias de uma vez", campo="ate")
        dias = espelho.montar(conn, int(pessoa["id"]), dia, ate)["dias"]
        for x in dias:
            x["competencia_fechada"] = competencias.esta_fechada(conn, dt.date.fromisoformat(x["data"]))
        # todas as obras ativas, para escolher a obra da batida (31/10/2026, o dono: "está tentando fazer o ajuste por
        # uma pessoa, mas ela não está na obra, e não consegue selecionar a obra") — como no pedido pelo celular
        obras = [{"codigo": o["codigo"], "nome": o["nome"]} for o in cadastros.listar_obras(conn)]
    return _ok(dia=dias[0], dias=dias, competencia_fechada=dias[0]["competencia_fechada"], obras=obras)


@bp.route("/app/api/tablet/ajuste-do-dia", methods=["POST"])
@auth.exige_aparelho
def app_api_tablet_ajuste_do_dia():
    """Os horários que faltaram num dia, de uma vez, entregues no ponto da obra
    pela própria pessoa identificada (as travas são as de sempre — ajustes.py)."""
    d = _corpo()
    with db.conexao() as conn:
        pessoa, quem = _quem_no_aparelho(conn, d)
        dados = {k: v for k, v in d.items() if k not in ("bilhete", "aprovar_ja", "colaborador_id")}
        dados["colaborador_id"] = int(pessoa["id"])
        if not dados.get("obra"):
            dados["obra"] = d.get("obra_do_aparelho")
        criados = ocorrencias.criar_ajuste_do_dia(conn, quem, dados, origem="APARELHO")
    return _ok(pedidos=[{"id": o["id"]} for o in criados], quantidade=len(criados)), 201


# ---------------------------------------------------------------------------
# A ronda surpresa do vigia noturno (13/10/2026, core/rondas.py): o link do
# WhatsApp abre o app; o vigia entra (CPF e PIN, se ainda não entrou), tira a
# foto e manda a localização. Só a própria pessoa registra a ronda dela.
# ---------------------------------------------------------------------------
@bp.route("/app/api/ronda")
@auth.exige_colaborador
def app_api_ronda():
    from .core import rondas
    with db.conexao() as conn:
        return _ok(ronda=rondas.da_vez(conn, request.args.get("token", ""), _eu()))


@bp.route("/app/api/ronda", methods=["POST"])
@auth.exige_colaborador
def app_api_ronda_registrar():
    from .core import rondas
    d = _corpo()
    with db.conexao() as conn:
        r = rondas.registrar(conn, str(d.get("token") or ""), _eu(), latitude=d.get("latitude"),
                             longitude=d.get("longitude"), precisao=d.get("precisao"),
                             foto_base64=d.get("foto_base64") or "", sem_foto=d.get("sem_foto") or "")
    fotos.disparar_envio()
    return _ok(**r), 201


@bp.route("/app/api/licencas")
@auth.exige_colaborador_ou_aparelho
def app_api_licencas():
    """A lista das licenças da lei e a dos abonos (viagem, dispensa…), para o formulário."""
    from .core import licencas, tipos_ausencia
    with db.conexao() as conn:
        return _ok(licencas=licencas.listar(conn),
                   abonos=[{"codigo": a["codigo"], "nome": a["nome"], "abona": a["abona"]}
                           for a in tipos_ausencia.listar_abonos(conn)])


@bp.route("/app/api/tablet/esqueci-qr", methods=["POST"])
@auth.exige_aparelho
def app_api_tablet_esqueci_qr():
    """"Esqueci meu QR": digita o CPF e o QR vai para o WhatsApp do cadastro.
    A resposta é a MESMA exista o CPF ou não."""
    d = _corpo()
    with db.conexao() as conn:
        aparelho = _aparelho_da_obra(conn)
        if not auth.dentro_do_limite("pedir_qr", str(aparelho["id"]), PEDIDOS_DE_QR_POR_HORA_POR_APARELHO):
            return jsonify({"ok": False, "erro": "muitos pedidos neste aparelho; tente mais tarde"}), 429
        if not db.tem_003(conn):
            raise Recusada("o QR Code ainda não foi ativado — digite o CPF")
        pessoa = cadastros.colaborador_por_cpf(conn, cadastros.normalizar_cpf(d.get("cpf")))
        if pessoa:
            envios.pedir_qr(conn, int(pessoa["id"]), motivo="PEDIDO",
                            por=f"a própria pessoa, no aparelho {aparelho['id']}")
    envios.enviar_agora()            # depois de gravado (09/10/2026: o pedido esperava na fila)
    return _ok(mensagem=RESPOSTA_DO_QR)


# ---------------------------------------------------------------------------
# O meu QR, no celular de quem entrou com CPF + PIN
# ---------------------------------------------------------------------------
@bp.route("/app/api/meu-qr")
@auth.exige_colaborador
def app_api_meu_qr():
    """O QR que muda a cada 30 segundos. Print de tela não serve depois."""
    import base64 as _b64
    with db.conexao() as conn:
        quem = _quem(conn)
        situacao = qr.situacao_da_pessoa(conn, quem.colaborador_id) if db.tem_003(conn) else None
    conteudo = qr.conteudo_do_app(quem.colaborador_id)
    png = qr.imagem(conteudo)
    return _ok(imagem="data:image/png;base64," + _b64.b64encode(png).decode("ascii"),
               troca_em_segundos=qr.segundos_ate_trocar(), whatsapp=situacao)


@bp.route("/app/api/meu-qr/whatsapp", methods=["POST"])
@auth.exige_colaborador
def app_api_meu_qr_whatsapp():
    with db.conexao() as conn:
        quem = _quem(conn)
        if not db.tem_003(conn):
            raise ErroDeValidacao("o QR Code por WhatsApp ainda não foi ativado")
        r = envios.pedir_qr(conn, quem.colaborador_id, motivo="PEDIDO", por="a própria pessoa")
    if r.get("enfileirado"):
        envios.enviar_agora()        # depois de gravado (09/10/2026: o pedido esperava na fila)
    if not r.get("enfileirado"):
        mensagens = {"sem telefone no cadastro": "seu cadastro está sem telefone — avise o DP",
                     "teto de pedidos do dia": "você já pediu 3 vezes hoje; use o QR desta tela"}
        raise ErroDeValidacao(mensagens.get(r.get("motivo"), "não foi possível pedir agora"))
    return _ok(mensagem="O QR Code chega no seu WhatsApp em instantes.")


def _comprovante(conn, marcacao_id: int) -> dict:
    """O comprovante da batida (Portaria 671/2021): empregador, local, NSR,
    data e hora, empregado. Sai na hora da batida e fica consultável depois."""
    m = db.um(conn, """
        SELECT m.nsr, m.timestamp_servidor, m.status, m.hash_encadeado, m.origem,
               c.nome, c.cpf, o.codigo AS obra_codigo, o.nome AS obra_nome, o.municipio, o.uf,
               e.razao_social, e.cnpj
          FROM ponto.marcacoes m
          JOIN public.colaboradores c ON c.id = m.colaborador_id
          JOIN public.obras o ON o.id = m.obra_id
          LEFT JOIN public.empresas e ON e.id = o.empresa_id
         WHERE m.id = :id
    """, id=marcacao_id)
    cpf = m["cpf"]
    return {
        "nsr": m["nsr"], "data_hora": horario.texto(m["timestamp_servidor"]),
        "data": horario.para_local(m["timestamp_servidor"]).strftime("%d/%m/%Y"),
        "hora": horario.para_local(m["timestamp_servidor"]).strftime("%H:%M:%S"),
        "empregado": m["nome"], "cpf": f"{cpf[:3]}.{cpf[3:6]}.{cpf[6:9]}-{cpf[9:]}",
        "empregador": m["razao_social"] or "BWS Construções", "cnpj": m["cnpj"],
        "local": cadastros.rotulo_obra(m["obra_codigo"], m["obra_nome"])
                 + (f" ({m['municipio']}/{m['uf']})" if m["municipio"] else ""),
        "situacao": m["status"], "registro": "REP-P (ponto por programa)",
        "codigo_de_verificacao": m["hash_encadeado"][:16].upper(),
    }


@bp.route("/app/api/comprovante/<int:marcacao_id>")
@auth.exige_colaborador
def app_api_comprovante(marcacao_id: int):
    with db.conexao() as conn:
        m = db.um(conn, "SELECT colaborador_id FROM ponto.marcacoes WHERE id = :id", id=marcacao_id)
        if not m or m["colaborador_id"] != _eu():
            raise NaoEncontrado("batida não encontrada")
        c = _comprovante(conn, marcacao_id)
    return _ok(comprovante=c)


# ---------------------------------------------------------------------------
# Pedidos: atestado, ajuste, compensação, folga
# ---------------------------------------------------------------------------
@bp.route("/app/api/pedidos")
@auth.exige_colaborador
def app_api_pedidos():
    with db.conexao() as conn:
        quem = _quem(conn)
        lista = ocorrencias.listar(conn, quem, limite=100)
    return _ok(pedidos=lista)


@bp.route("/app/api/pedidos", methods=["POST"])
@auth.exige_colaborador
def app_api_pedir():
    d = _corpo()
    d["colaborador_id"] = _eu()
    d.pop("aprovar_ja", None)
    with db.conexao() as conn:
        quem = _quem(conn)
        o = ocorrencias.criar(conn, quem, d, origem="APP")
    return _ok(pedido=o), 201


@bp.route("/app/api/pedidos/ajuste-do-dia", methods=["POST"])
@auth.exige_colaborador
def app_api_ajuste_do_dia():
    """"Corrigir este dia": os horários que faltaram, de uma vez, com o motivo.
    As travas (batida que já existe, dia justificado, pedido repetido) estão em
    core/ajustes.py."""
    d = _corpo()
    d.pop("aprovar_ja", None)
    d["colaborador_id"] = _eu()
    with db.conexao() as conn:
        quem = _quem(conn)
        criados = ocorrencias.criar_ajuste_do_dia(conn, quem, d, origem="APP")
    return _ok(pedidos=criados, quantidade=len(criados)), 201


@bp.route("/app/api/pedidos/<int:ocorrencia_id>/cancelar", methods=["POST"])
@auth.exige_colaborador
def app_api_cancelar(ocorrencia_id: int):
    with db.conexao() as conn:
        quem = _quem(conn)
        o = ocorrencias.cancelar(conn, ocorrencia_id, quem)
    return _ok(pedido=o)
