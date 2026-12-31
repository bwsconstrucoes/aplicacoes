# -*- coding: utf-8 -*-
"""
A GESTÃO DO PONTO, dentro do ERP — decisão do dono em 03/10/2026 ("gestão no
ERP, ok").

COMO ELA ENTRA NO ERP, e por que assim: as rotas abaixo são registradas NO
BLUEPRINT DO ERP (`erp.routes.bp`), e não num blueprint paralelo. Com isso a
gestão do ponto herda, sem uma linha a mais, o que o ERP já tem e que não se
recria: o login, a guarda de permissão (padrão NEGAR), o menu que só mostra o
que a pessoa abre, o recorte por obra e o aviso de banco atrasado. O código
mora na pasta do ponto; no ERP entra uma linha só, no fim de `erp/routes.py`,
protegida — se este arquivo falhar ao carregar, o ERP sobe sem o menu do ponto.

QUEM PODE O QUÊ (permissoes.py / secoes.py, seções "Ponto"):
  ver_ponto            olhar — sempre recortado pelas obras da pessoa
  tratar_ponto         batida em análise, ajuste de batida, 1ª etapa de
                       compensação/folga, escala e obras do colaborador, alertas
  aprovar_afastamento  o DP: atestado, licença, férias; abre o atestado; banco
  fechar_competencia   fecha e reabre o mês
  configurar_ponto     escalas, feriados, aparelhos, resumo, atualizações

A AÇÃO DECLARADA DECIDE SOZINHA QUEM ENTRA (regra do CLAUDE.md): por isso
atestado/licença/férias têm rotas próprias (`/afastamentos`), e cada etapa de
aprovação também — a do supervisor e a do DP —, em vez de uma rota que declara
uma coisa e confere outra por dentro.

FORA DO ALCANCE RESPONDE 404, nunca 403: dizer "sem permissão" para o número
de uma pessoa que existe confirmaria que ela existe.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import logging
from functools import wraps
from typing import Optional

from flask import Response, jsonify, render_template_string, request, session
from sqlalchemy.exc import ProgrammingError

from app.apps.erp import routes as R
from app.apps.erp.db.database import get_session
from app.apps.erp.routes import bp, login_obrigatorio, permissao

from . import db, horario, migracoes_runner
from .core import (acesso, alertas, banco, cadastros, competencias, dispositivos, documentos, marcacoes,
                   envios, escalas, espelho, feriados, filtros, fotos, leitura_atestado, mosaico,
                   ocorrencias, painel, parametros, qr, qualidade, rotina, validacao)
from .core.ocorrencias import Quem
from .erros import ErroDeValidacao, ErroDoPonto, NaoEncontrado, Recusada

logger = logging.getLogger("ponto.gestao")

# ---------------------------------------------------------------------------
# O módulo no menu do ERP
# ---------------------------------------------------------------------------
ABAS = [
    # A ORDEM PELO USO (13/11/2026, o dono: "quadro, painel, eles já estão meio relacionados (…) as telas deveriam estar
    # mais próximas"; aprovada por ele no mesmo dia). Acompanhar · tratar · conferir a obra e as fotos · cadastro e
    # fechamento. O Ponto voltou a ter o próprio lugar no menu, logo depois de Pessoal (`erp/routes.py`).
    ("ponto_quadro", "Quadro", "erp.ponto_pagina_quadro"),
    ("ponto_hoje", "Hoje", "erp.ponto_pagina_hoje"),
    ("ponto_painel", "Painel", "erp.ponto_pagina_painel"),
    ("ponto_qualidade", "Qualidade", "erp.ponto_pagina_qualidade"),
    ("ponto_pendencias", "Validações", "erp.ponto_pagina_pendencias"),
    ("ponto_alertas", "Alertas", "erp.ponto_pagina_alertas"),
    ("ponto_espelho", "Espelho", "erp.ponto_pagina_espelho"),
    ("ponto_banco", "Banco de horas", "erp.ponto_pagina_banco"),
    ("ponto_assinaturas", "Assinaturas", "erp.ponto_pagina_assinaturas"),
    ("ponto_mosaico", "Mosaico", "erp.ponto_pagina_mosaico"),
    ("ponto_fotos", "Fotos de cadastro", "erp.ponto_pagina_fotos_cadastro"),
    ("ponto_rondas", "Rondas", "erp.ponto_pagina_rondas"),
    ("ponto_pessoas", "Pessoas no ponto", "erp.ponto_pagina_pessoas"),
    ("ponto_relatorios", "Relatórios", "erp.ponto_pagina_relatorios"),
    ("ponto_config", "Configuração", "erp.ponto_pagina_configuracao"),
]
# Nenhuma tela fora do menu desde 28/10/2026 (todas voltaram).
# A ficha única da pessoa aberta sozinha (13/11/2026): a tela de Colaboradores a mostra dentro dela.
ABAS_FORA_DO_MENU: tuple = ("ponto_ficha",)
MODULO = {
    "chave": "ponto", "nome": "Ponto", "sigla": "PON",
    "descricao": "Ponto eletrônico: quem bateu, espelho, pedidos, banco de horas e alertas",
    "cor": "var(--ciano)", "abas": ABAS,
}
ACOES_DA_TELA = ("ver_ponto", "tratar_ponto", "aprovar_afastamento", "fechar_competencia",
                 "configurar_ponto")
# As do ERP que a FICHA ÚNICA da pessoa usa (13/11/2026): o cadastro e os pagamentos (`ver_pessoal`), os dados
# completos e o editar (`editar_colaboradores`). Só escondem aba e botão — a trava é a rota do ERP.
ACOES_DA_FICHA = ("ver_pessoal", "editar_colaboradores")


def _registrar_no_menu() -> None:
    if any(m["chave"] == "ponto" for m in R.MODULOS):
        return
    posicao = next((i for i, m in enumerate(R.MODULOS) if m["chave"] == "admin"), len(R.MODULOS))
    R.MODULOS.insert(posicao, MODULO)
    R._MODULO_DA_ABA.update({aba[0]: "ponto" for aba in ABAS})
    R._MODULO_DA_ABA.update({aba: "ponto" for aba in ABAS_FORA_DO_MENU})


# ---------------------------------------------------------------------------
# As telas do ponto moram na pasta do ponto, mas são desenhadas com a moldura
# do ERP (`erp_base.html`). Lidas pelo caminho, e não pelo carregador do Flask:
# assim a tela abre mesmo num ERP montado sem o blueprint do ponto — que é o
# que a homologação automática do ERP faz, tela por tela.
# ---------------------------------------------------------------------------
_PASTA_TELAS = __import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)),
                                          "templates", "ponto")


def _render(nome: str, **ctx):
    import os
    with open(os.path.join(_PASTA_TELAS, nome), encoding="utf-8") as f:
        return render_template_string(f.read(), **ctx)


BANCO_DO_PONTO_ATRASADO = ("O ponto ainda não está instalado por completo no banco. Quem configura o "
                           "ponto precisa abrir Ponto › Configuração e apertar “Aplicar atualizações do ponto”.")


def _e_banco_atrasado(e: Exception) -> bool:
    texto = str(getattr(e, "orig", e) or e)
    return "ponto." in texto or 'schema "ponto"' in texto or "does not exist" in texto


# ---------------------------------------------------------------------------
# Quem está agindo
# ---------------------------------------------------------------------------
def _quem() -> Quem:
    from app.apps.erp.core.auth.permissoes import obras_de_registro_sem_autor
    pode = R._pode_agora(*ACOES_DA_TELA)
    # `R.get_session`, e não o nome importado: é o mesmo caminho das rotas do
    # ERP, e o que os testes do ERP substituem pela sessão deles.
    with R.get_session() as s:
        u = R._usuario_logado(s)
        if u is None:
            raise NaoEncontrado("sessão expirada")
        obras = obras_de_registro_sem_autor(s, u)
        return Quem(nome=u.nome, usuario_id=u.id, supervisor=pode.get("tratar_ponto", False),
                    dp=pode.get("aprovar_afastamento", False),
                    obras=(None if obras is None else [int(o) for o in obras]),
                    extras=pode)


def _api(fn):
    """Erros do ponto viram a resposta JSON da casa, com o status certo."""
    @wraps(fn)
    def _envolta(*a, **kw):
        try:
            return fn(*a, **kw)
        except ErroDoPonto as e:
            corpo = {"ok": False, "erro": e.mensagem}
            corpo.update({k: v for k, v in e.detalhes.items() if v is not None})
            return jsonify(corpo), e.status
        except ProgrammingError as e:
            # Código publicado antes de alguém aplicar as atualizações do ponto.
            # 409 e não 500: o serviço está de pé, só falta um passo de alguém.
            if _e_banco_atrasado(e):
                logger.warning("Ponto/gestão: banco do ponto atrasado em %s", request.path)
                return jsonify({"ok": False, "banco_atrasado": True, "erro": BANCO_DO_PONTO_ATRASADO}), 409
            logger.exception("Ponto/gestão: erro de banco em %s", request.path)
            return jsonify({"ok": False, "erro": "erro interno; o detalhe está no log"}), 500
        except Exception:  # noqa: BLE001
            logger.exception("Ponto/gestão: erro inesperado em %s", request.path)
            return jsonify({"ok": False, "erro": "erro interno; o detalhe está no log"}), 500
    return _envolta


def _corpo() -> dict:
    dados = request.get_json(silent=True)
    return dados if isinstance(dados, dict) else {}


def _ok(**dados):
    return jsonify({"ok": True, **dados})


def _exigir_pessoa(conn, quem: Quem, colaborador_id: int) -> dict:
    return ocorrencias.exigir_pessoa_no_alcance(conn, quem, colaborador_id)


def _pagina(aba: str, **extra):
    try:
        rotina.disparar_se_preciso()
    except Exception:  # noqa: BLE001 — rotina nunca derruba tela
        logger.warning("Ponto: rotina não disparou", exc_info=True)
    try:
        from .core import registro
        registro.manter_em_dia()
    except Exception:  # noqa: BLE001
        logger.warning("Ponto: a base de pessoas não foi conferida", exc_info=True)
    try:
        from .core import base_obras, rosto
        base_obras.manter_em_dia()
        rosto.manter_em_dia()
        from .core import leitura_atestado as _leitura
        _leitura.manter_em_dia()       # o atestado lido sozinho pela IA (04/11/2026)
    except Exception:  # noqa: BLE001
        logger.warning("Ponto: a base de obras não foi conferida", exc_info=True)
    try:
        # O endereço público vai no link do aviso do mosaico. Aprendido de quem
        # abre a gestão (é o endereço que essa pessoa usa), sem variável nova.
        with db.conexao() as conn:
            if db.tem_003(conn):
                envios.lembrar_endereco(conn, request.url_root)
    except Exception:  # noqa: BLE001
        pass
    ctx = R._contexto(aba)
    # a ficha única da pessoa (13/11/2026) mostra o cadastro e os pagamentos do ERP — quem pode, vê
    ctx["pode"] = {**ctx.get("pode", {}), **R._pode_agora(*ACOES_DA_TELA, *ACOES_DA_FICHA)}
    return _render("gestao.html", aba_ponto=aba, **extra, **ctx)


def _datas_da_competencia(valor) -> tuple[dt.date, dt.date]:
    comp = competencias.primeiro_dia(valor or horario.hoje())
    return comp, competencias.ultimo_dia(comp)


# ---------------------------------------------------------------------------
# Telas
# ---------------------------------------------------------------------------
@bp.route("/erp/ponto")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_hoje():
    return _pagina("ponto_hoje")


@bp.route("/erp/ponto/quadro")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_quadro():
    return _pagina("ponto_quadro")


@bp.route("/erp/ponto/espelho")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_espelho():
    # Voltou ao menu em 28/10/2026 (o dono: "as telas que foram ocultadas precisam voltar"), com a
    # mesma tabela do espelho da janela da pessoa.
    return _pagina("ponto_espelho")


@bp.route("/erp/ponto/assinaturas")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_assinaturas():
    """A central de assinaturas do DP (23/11/2026): documentos do DP, folhas de ponto e o termo do ponto."""
    return _pagina("ponto_assinaturas")


@bp.route("/erp/ponto/pendencias")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_pendencias():
    return _pagina("ponto_pendencias")


@bp.route("/erp/ponto/mosaico")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_mosaico():
    return _pagina("ponto_mosaico")


@bp.route("/erp/ponto/fotos-cadastro")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_fotos_cadastro():
    return _pagina("ponto_fotos")


@bp.route("/erp/ponto/pessoas")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_pessoas():
    # Voltou ao menu em 28/10/2026 (o dono: "precisa voltar a tela de pessoas. Preciso ainda ver a
    # pessoa, ver a foto de cadastro e poder alterar a foto de cadastro"). O endereço antigo com
    # ?pessoa= abre a janela dela por cima da lista.
    return _pagina("ponto_pessoas")


@bp.route("/erp/ponto/banco")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_banco():
    return _pagina("ponto_banco")


@bp.route("/erp/ponto/relatorios")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_relatorios():
    return _pagina("ponto_relatorios")


@bp.route("/erp/ponto/alertas")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_alertas():
    return _pagina("ponto_alertas")


@bp.route("/erp/ponto/qualidade")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_qualidade():
    return _pagina("ponto_qualidade")


@bp.route("/erp/ponto/pessoa/<int:colaborador_id>")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_ficha(colaborador_id: int):
    """A FICHA ÚNICA DA PESSOA, sozinha na página (13/11/2026, o dono: "eu cliquei no cadastro da pessoa, a partir
    daquele nome, tudo que envolve a pessoa eu tenho acesso — ponto, configurações, aparelhos, tudo"). É a mesma
    janela que abre clicando no nome em qualquer tela do ponto; a tela de Colaboradores a mostra dentro dela. A pessoa
    fora do alcance responde dentro da janela, como "não encontrada"."""
    return _pagina("ponto_ficha", ficha_id=colaborador_id)


@bp.route("/erp/ponto/painel")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_painel():
    return _pagina("ponto_painel")


@bp.route("/erp/ponto/rondas")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_rondas():
    return _pagina("ponto_rondas")


@bp.route("/erp/ponto/configuracao")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_pagina_configuracao():
    return _pagina("ponto_config")


@bp.route("/erp/ponto/espelho/<int:colaborador_id>/imprimir")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_espelho_imprimir(colaborador_id: int):
    """O espelho do mês para imprimir e assinar (o navegador salva em PDF)."""
    quem = _quem()
    with db.conexao() as conn:
        try:
            _exigir_pessoa(conn, quem, colaborador_id)
        except NaoEncontrado:
            return jsonify({"ok": False, "erro": "não encontrado"}), 404
        esp = espelho.do_mes(conn, colaborador_id, request.args.get("competencia"))
    return _render("espelho_impressao.html", e=esp,
                           gerado_em=horario.para_local(horario.agora()).strftime("%d/%m/%Y %H:%M"),
                           gerado_por=quem.nome)


# ---------------------------------------------------------------------------
# Hoje, pessoas e espelho
# ---------------------------------------------------------------------------
@bp.route("/erp/api/ponto/obras")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_obras():
    quem = _quem()
    with db.conexao() as conn:
        obras = cadastros.listar_obras(conn, so_ativas=True)
    if quem.obras is not None:
        obras = [o for o in obras if o["id"] in quem.obras]
    return _ok(obras=[cadastros.obra_para_json(o) for o in obras])


def _periodo() -> tuple[dt.date, dt.date]:
    """`?de=&ate=` (dias) ou `?competencia=AAAA-MM` (o mês inteiro)."""
    comp = (request.args.get("competencia") or "").strip()
    if comp:
        return _datas_da_competencia(comp)
    hoje = horario.hoje()
    de = _data(request.args.get("de"), hoje)
    ate = _data(request.args.get("ate"), de)
    if ate < de or (ate - de).days > 92:
        raise ErroDeValidacao("período de até 3 meses", campo="ate")
    return de, ate


@bp.route("/erp/api/ponto/obras-com-batida")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_obras_com_batida():
    """As obras que TÊM batida no período (16/10/2026: "o padrão de exibição deveria
    ser as obras que têm ponto"), com quantas pessoas e batidas."""
    quem = _quem()
    de, ate = _periodo()
    with db.conexao() as conn:
        obras = filtros.obras_com_batida(conn, de, ate, quem.obras)
    return _ok(obras=[{**o, "pessoas": int(o["pessoas"]), "batidas": int(o["batidas"])} for o in obras],
               de=de.isoformat(), ate=ate.isoformat())


@bp.route("/erp/api/ponto/pessoas-com-batida")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pessoas_com_batida():
    """Quem bateu na obra no período — no espelho, primeiro a obra, depois a pessoa."""
    quem = _quem()
    de, ate = _periodo()
    with db.conexao() as conn:
        o = _obra_no_alcance(conn, quem, request.args.get("obra"))
        pessoas = filtros.pessoas_com_batida(conn, int(o["id"]), de, ate)
    return _ok(obra=cadastros.obra_para_json(o),
               pessoas=[{"id": int(p["id"]), "nome": p["nome"], "batidas": int(p["batidas"]),
                         "ultimo_dia": p["ultimo_dia"].isoformat()} for p in pessoas])


# ---------------------------------------------------------------------------
# Qualidade do ponto: ranking por obra, responsável e pessoa (17/10/2026,
# core/qualidade.py)
# ---------------------------------------------------------------------------
def _qualidade_do_pedido(conn, quem, inicio, fim) -> dict:
    """A conta da qualidade de quem a pessoa alcança (ou de quem bateu na `?obra=`)."""
    if request.args.get("obra"):
        o = _obra_no_alcance(conn, quem, request.args.get("obra"))
        ids = [int(p["id"]) for p in filtros.pessoas_com_batida(conn, int(o["id"]), inicio, fim)]
    else:
        ids = [int(p["id"]) for p in cadastros.listar_colaboradores(conn, so_ativos=True)
               if ocorrencias.pessoa_no_alcance(conn, quem, int(p["id"]))]
    return qualidade.avaliar(conn, ids, inicio, fim, esperar=0)


@bp.route("/erp/api/ponto/qualidade")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_qualidade():
    """O mês de quem a pessoa alcança: os números, os rankings e quem precisa de
    atenção. `?obra=` recorta em quem bateu naquela obra no mês."""
    quem = _quem()
    inicio, fim = _datas_da_competencia(request.args.get("competencia"))
    with db.conexao() as conn:
        try:
            r = _qualidade_do_pedido(conn, quem, inicio, fim)
        except qualidade.Ocupado as e:        # 21/10/2026: nunca duas contas pesadas juntas
            return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    return _ok(**r, competencia=f"{inicio:%Y-%m}")


def _ids_do_painel(conn, quem, de: dt.date, ate: dt.date) -> list[int]:
    """Quem entra na conta de um período do Painel: com `?obra=`, quem bateu nela; sem, quem bate ponto hoje no
    alcance E quem bateu no período (o desligado depois continua contando no mês em que trabalhou)."""
    if request.args.get("obra"):
        o = _obra_no_alcance(conn, quem, request.args.get("obra"))
        return [int(p["id"]) for p in filtros.pessoas_com_batida(conn, int(o["id"]), de, ate)]
    ids = {int(p["id"]) for p in cadastros.listar_colaboradores(conn, so_ativos=True)}
    ids |= {int(l["c"]) for l in db.todos(conn, """SELECT DISTINCT colaborador_id AS c FROM ponto.marcacoes
                                                    WHERE data_referencia BETWEEN :de AND :ate AND status <> 'REJEITADA'""",
                                          de=de, ate=ate)}
    return sorted(i for i in ids if ocorrencias.pessoa_no_alcance(conn, quem, i))


@bp.route("/erp/api/ponto/painel")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_painel():
    """O PAINEL (11/11/2026): o período (`de`, `ate`) e, se vier, o de comparação (`antes_de`, `antes_ate`) — os
    números, as batidas dia a dia e as obras com a tendência. As contas são as da Qualidade (core/indicadores.py)."""
    from .core import indicadores
    quem = _quem()
    hoje = horario.hoje()
    de, ate = indicadores.periodo_valido(_data(request.args.get("de"), hoje.replace(day=1)),
                                         _data(request.args.get("ate"), hoje))
    antes = None
    if request.args.get("antes_de") and request.args.get("antes_ate"):
        antes = indicadores.periodo_valido(_data(request.args.get("antes_de"), de),
                                           _data(request.args.get("antes_ate"), ate))
    with db.conexao() as conn:
        try:
            agora = indicadores.do_periodo(conn, _ids_do_painel(conn, quem, de, ate), de, ate)
            anterior = (indicadores.do_periodo(conn, _ids_do_painel(conn, quem, *antes), *antes) if antes else None)
        except qualidade.Ocupado as e:
            return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
        codigos = sorted(set(agora["obras"]) | set((anterior or {}).get("obras", {})))
        nomes = ({o["codigo"]: o["nome"] for o in db.todos(
            conn, "SELECT codigo, nome FROM public.obras WHERE codigo = ANY(:c)", c=codigos)} if codigos else {})
    return _ok(agora=agora, antes=anterior, obras=indicadores.comparar(agora, anterior), nomes=nomes,
               patamar=indicadores.PATAMAR)


@bp.route("/erp/api/ponto/qualidade/mensagem")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_qualidade_mensagem():
    """O texto para o WhatsApp (30/10/2026): as 10 melhores obras, os 20 melhores funcionários e como a
    nota é feita — da mesma conta da tela (guardada 10 min), no alcance de quem pede."""
    quem = _quem()
    inicio, fim = _datas_da_competencia(request.args.get("competencia"))
    with db.conexao() as conn:
        try:
            r = _qualidade_do_pedido(conn, quem, inicio, fim)
        except qualidade.Ocupado as e:
            return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
        codigos = sorted({o["obra"] for o in r["por_obra"]})
        nomes = ({o["codigo"]: o["nome"] for o in db.todos(
            conn, "SELECT codigo, nome FROM public.obras WHERE codigo = ANY(:c)", c=codigos)} if codigos else {})
    ate = min(fim, horario.hoje() - dt.timedelta(days=1))
    return _ok(texto=qualidade.mensagem_whatsapp(r, nomes, f"{inicio:%Y-%m}", ate))


@bp.route("/erp/api/ponto/qualidade/janelas", methods=["GET", "POST"])
@login_obrigatorio
@permissao(GET="ver_ponto", POST="configurar_ponto")
@_api
def ponto_api_qualidade_janelas():
    """Os horários desconsiderados no ranking (09/12/2026): GET lista; POST inclui {data, de, ate, motivo}."""
    from .core import qualidade
    quem = _quem()
    with db.conexao() as conn:
        if request.method == "GET":
            return _ok(janelas=qualidade.janelas(conn))
        d = _corpo()
        lista = qualidade.incluir_janela(conn, data=d.get("data"), de=d.get("de"), ate=d.get("ate"),
                                         motivo=d.get("motivo"), por=quem.nome)
    logger.info("Ponto: horário desconsiderado no ranking por %s — %s %s às %s", quem.nome, d.get("data"),
                d.get("de"), d.get("ate"))
    return _ok(janelas=lista)


@bp.route("/erp/api/ponto/qualidade/janelas/<janela_id>/remover", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_qualidade_janela_remover(janela_id: str):
    from .core import qualidade
    quem = _quem()
    with db.conexao() as conn:
        lista = qualidade.remover_janela(conn, janela_id, quem.nome)
    return _ok(janelas=lista)


@bp.route("/erp/api/ponto/qualidade/limite", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_qualidade_limite():
    """Quantos ajustes no mês, no máximo, antes do aviso "muitos ajustes"."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        n = qualidade.gravar_limite(conn, d.get("limite"), quem.nome)
    return _ok(limite=n)


@bp.route("/erp/api/ponto/hoje")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_hoje():
    quem = _quem()
    dia = request.args.get("data")
    obra = request.args.get("obra")
    with db.conexao() as conn:
        obra_id = None
        if obra:
            o = cadastros.resolver_obra(conn, obra)
            if not o or not quem.alcanca_obra(o["id"]):
                raise NaoEncontrado("obra não encontrada")
            obra_id = int(o["id"])
        resultado = painel.hoje(conn, dia=(dt.date.fromisoformat(dia) if dia else None),
                                obras=quem.obras, obra_id=obra_id)
    return _ok(**resultado)


@bp.route("/erp/api/ponto/pessoas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pessoas():
    quem = _quem()
    busca = (request.args.get("busca") or "").strip().lower()
    with db.conexao() as conn:
        # Quem aparece (31/10/2026; desde a tarde, uma tela só de Pessoas), uma tela só de Pessoas: o cadastro TODO, cada um num grupo
        # (`cadastros.categoria_no_ponto`) — bate, não bate, afastado, desligado —, com a contagem de cada grupo
        # para a busca e os filtros de agora. `grupo` escolhe o que aparece; `bate` (SIM/NAO/TODOS) é o nome antigo.
        antigo = {"SIM": "BATE", "NAO": "NAO_BATE", "TODOS": "TODOS"}
        grupo = (request.args.get("grupo") or antigo.get((request.args.get("bate") or "").upper())
                 or ("TODOS" if request.args.get("todos") in ("1", "true") else "BATE")).upper()
        if grupo not in cadastros.CATEGORIAS + ("TODOS",):
            grupo = "BATE"
        pessoas = cadastros.listar_colaboradores(conn, so_ativos=False)
        if quem.obras is not None:
            alcance = set(quem.obras)
            pessoas = [p for p in pessoas if p.get("obra_id") in alcance
                       or any(o["id"] in alcance for o in p["obras_adicionais"])]
        if busca:
            digitos = "".join(ch for ch in busca if ch.isdigit())
            pessoas = [p for p in pessoas if busca in p["nome"].lower()
                       or (digitos and digitos in p["cpf"])]
        # O filtro de funcionários da barra (28/10/2026): o mesmo do Quadro; "bateu nas obras"
        # olha os últimos 30 dias.
        from .core import filtro_pessoas
        f = filtro_pessoas.de_argumentos(request.args)
        if filtro_pessoas.ativo(f):
            hoje = horario.hoje()
            pessoas, _ = filtro_pessoas.aplicar(conn, Quem(nome=quem.nome, obras=None), pessoas, f,
                                                hoje - dt.timedelta(days=30), hoje)
        categoria = {int(p["id"]): cadastros.categoria_no_ponto(p) for p in pessoas}
        contagem = {c: 0 for c in cadastros.CATEGORIAS}
        for c, _ in categoria.values():
            contagem[c] += 1
        contagem["TODOS"] = len(pessoas)
        if grupo != "TODOS":
            pessoas = [p for p in pessoas if categoria[int(p["id"])][0] == grupo]
        from .core import papeis
        liberados = papeis.com_liberacao(conn)
        vig = {v["colaborador_id"]: v for v in db.todos(conn, """
            SELECT DISTINCT ON (ce.colaborador_id) ce.colaborador_id, e.nome
              FROM ponto.colaborador_escalas ce JOIN ponto.escalas e ON e.id = ce.escala_id
             WHERE ce.vigencia_inicio <= CURRENT_DATE
             ORDER BY ce.colaborador_id, ce.vigencia_inicio DESC""")}
        pins = {r["colaborador_id"] for r in db.todos(
            conn, "SELECT colaborador_id FROM ponto.colaborador_config WHERE pin_hash IS NOT NULL")}
        # Onde a pessoa está BATENDO (16/10/2026: "a obra principal deve ser a obra em
        # que a pessoa está batendo ponto; mas deve ter a obra de cadastro").
        bateu = filtros.obras_em_que_bateu(conn, 30)
        from .core import etiquetas
        marcas = etiquetas.das_pessoas(conn, pessoas)      # vigia, ronda, celular… (21/10/2026)
        # A escala padrão da empresa vale para quem não tem escala própria (o espelho
        # já julgava por ela); a lista passa a dizer isso, em vez de "sem escala".
        padrao = escalas.escala_padrao(conn)
        # Quem procura alguém que não está na lista fica sabendo por quê. Só para
        # quem alcança todas as obras: para o preso a obra, dizer o motivo de quem
        # é de outra obra confirmaria que a pessoa existe.
        # o termo do ponto (07/11/2026, migração 028): assinado, recusado ou falta — coluna e filtro da lista
        from .core import termo
        termos = (termo.situacao_de(conn, [int(p["id"]) for p in pessoas]) if termo.disponivel(conn) else {})
        from .core import registro
        fora_da_lista = (registro.por_que_nao_aparece(
            conn, busca, {"".join(ch for ch in (p["cpf"] or "") if ch.isdigit()) for p in pessoas})
            if busca and quem.obras is None else [])
    saida = []
    for p in pessoas:
        j = cadastros.colaborador_para_json(p)
        j["escala"] = (vig.get(p["id"]) or {}).get("nome")
        j["escala_e_padrao"] = not j["escala"] and padrao is not None
        if j["escala_e_padrao"]:
            j["escala"] = padrao["nome"]
        j["tem_pin"] = p["id"] in pins
        j["tem_foto_cadastral"] = bool(p.get("foto_cadastral_id"))
        j["obras_batidas"] = bateu.get(p["id"], [])
        j["etiquetas"] = etiquetas.para_json(marcas.get(int(p["id"]), []))
        j["regime_banco_rotulo"] = banco.ROTULOS.get(j["regime_banco"], j["regime_banco"])
        j["grupo"], j["grupo_motivo"] = categoria[int(p["id"])]
        j["excecoes"] = cadastros.excecoes_da_pessoa(p, int(p["id"]) in liberados)
        t = termos.get(int(p["id"]))
        j["termo"] = ({k: t.get(k) for k in ("situacao", "em", "forma", "por", "motivo", "versao_antiga")}
                      if t else None)
        saida.append(j)
    return _ok(pessoas=saida, quantidade=len(saida), fora_da_lista=fora_da_lista, grupo=grupo, contagem=contagem)


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pessoa(colaborador_id: int):
    return _ok(pessoa=_ficha(_quem(), colaborador_id))


def _ficha(quem: Quem, colaborador_id: int) -> dict:
    """A ficha da pessoa (cadastro, escalas, aparelhos, QR, etiquetas) — a da tela
    Pessoas e a do painel da pessoa (21/10/2026)."""
    from .core import etiquetas
    with db.conexao() as conn:
        p = _exigir_pessoa(conn, quem, colaborador_id)
        marcas = etiquetas.para_json(etiquetas.das_pessoas(conn, [p]).get(int(p["id"]), []))
        adicionais = db.todos(conn, """SELECT o.id, o.codigo, o.nome FROM ponto.colaborador_obras co
                                         JOIN public.obras o ON o.id = co.obra_id
                                        WHERE co.colaborador_id = :c ORDER BY o.codigo""",
                              c=colaborador_id)
        historico = escalas.historico_da_pessoa(conn, colaborador_id)
        padrao = escalas.escala_padrao(conn)
        # já criou o PIN? — para quem libera o aplicativo saber se a pessoa já consegue entrar (04/11/2026)
        tem_pin = bool(db.um(conn, "SELECT 1 FROM ponto.colaborador_config WHERE colaborador_id = :c "
                                   "AND pin_hash IS NOT NULL", c=colaborador_id))
        # O motivo do bloqueio e o arquivado (16/10/2026: "não aparece dentre os
        # aprovados e está dando bloqueado; já tinha sido aprovado e sumiu"): a ficha
        # diz o que aconteceu, sem caçar na lista de aparelhos.
        arquivado = ("arquivado_em" if db.tem_coluna(conn, "dispositivos", "arquivado_em")
                     else "NULL::timestamptz AS arquivado_em")
        aparelhos = db.todos(conn, f"""SELECT id, device_uuid, descricao, perfil, status, ultimo_uso_em, motivo_bloqueio,
                                              bloqueado_em, {arquivado}
                                         FROM ponto.dispositivos WHERE colaborador_id = :c
                                        ORDER BY id DESC""", c=colaborador_id)
        from .core import papeis
        responsavel = papeis.responsavel_por_ponto_da_obra(conn, p)
        obra_ponto = cadastros.obra_pelo_ponto(conn, colaborador_id)
        from .core import papeis as _papeis
        liberado = _papeis.liberado_de(conn, colaborador_id)
    j = cadastros.colaborador_para_json({**p, "obras_adicionais": adicionais})
    j["obra_do_ponto"] = obra_ponto        # 30/10/2026: a obra é a do ponto; o cadastro, na falta dele
    j["liberado"] = liberado               # 31/10/2026: o que o DP liberou para ela no aplicativo (migração 023)
    j["tem_pin"] = tem_pin
    j["escalas"] = [{"escala_id": h["escala_id"], "escala": h["escala_nome"], "tipo": h["escala_tipo"],
                     "desde": h["vigencia_inicio"].isoformat(),
                     "ciclo_data_base": h["ciclo_data_base"].isoformat() if h["ciclo_data_base"] else None,
                     "por": h["definido_por"]} for h in historico]
    j["escala_padrao"] = {"id": int(padrao["id"]), "nome": padrao["nome"]} if padrao else None
    j["aparelhos"] = [{**{k: v for k, v in a.items() if k != "device_uuid"},
                       "codigo": dispositivos.codigo_curto(a["device_uuid"]),   # o que o celular mostra (04/11/2026)
                       "ultimo_uso_em": horario.texto(a["ultimo_uso_em"]),
                       "bloqueado_em": horario.texto(a["bloqueado_em"]),
                       "arquivado_em": horario.texto(a["arquivado_em"])} for a in aparelhos]
    j["acordo_banco"] = bool(p.get("acordo_documento_id"))
    # Responsável por um ponto da obra pede o próprio pelo celular com ou sem a
    # marcação (10/10/2026) — a tela diz isso, para a marcação não parecer mentir.
    j["responsavel_ponto_obra"] = responsavel
    j["funcao"] = p.get("funcao")
    j["tem_foto_cadastral"] = bool(p.get("foto_cadastral_id"))
    j["etiquetas"] = marcas
    j["tem_telefone"] = bool(envios.telefone_valido(p.get("telefone")))
    with db.conexao() as conn:
        j["qr"] = qr.situacao_da_pessoa(conn, colaborador_id) if db.tem_003(conn) else None
        # O nível da conferência do rosto (17/10/2026: "quanto melhor a pessoa, menos se confere").
        from .core import confianca, rosto
        j["conferencia_rosto"] = None
        if confianca.disponivel(conn):
            d = confianca.config(rosto.ler(conn))
            j["conferencia_rosto"] = {**confianca.da_pessoa(
                confianca.historico(conn, [colaborador_id], d).get(colaborador_id), d), "ligada": d["ligada"]}
        # as folhas assinadas na tela (06/11/2026, migração 027): o PDF de cada mês, para abrir e imprimir
        from .core import assinaturas
        j["assinaturas"] = assinaturas.da_pessoa(conn, colaborador_id)
        # o termo do ponto (07/11/2026, migração 028): a situação e o PDF de cada assinatura
        from .core import termo
        j["termo"] = termo.da_pessoa(conn, colaborador_id)
    return j


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/painel")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pessoa_painel(colaborador_id: int):
    """TUDO DA PESSOA NUMA JANELA (21/10/2026, o dono: "clicar na pessoa e visualizar
    o cadastro dela com todas as informações, os pontos que ela bateu, as
    solicitações e se foram atendidas (…) as coisas têm que estar integradas").
    `?data=` o dia mostrado; `?competencia=` o mês."""
    from .core import paineis
    quem = _quem()
    ficha = _ficha(quem, colaborador_id)                 # confere o alcance (404 fora dele)
    with db.conexao() as conn:
        r = paineis.da_pessoa(conn, quem, colaborador_id, request.args.get("data"),
                              request.args.get("competencia"))
    return _ok(pessoa=ficha, **r)


@bp.route("/erp/api/ponto/marcacoes/<int:marcacao_id>/local")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_marcacao_local(marcacao_id: int):
    """Onde a pessoa estava na batida, e a obra (21/10/2026: "clicar e ver a
    geolocalização, no modal, avisando qual é a obra em que ela está")."""
    from .core import paineis
    quem = _quem()
    with db.conexao() as conn:
        return _ok(**paineis.local_da_batida(conn, quem, marcacao_id))


@bp.route("/erp/api/ponto/ocorrencias/<int:ocorrencia_id>/corrigir-abono", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_corrigir_abono(ocorrencia_id: int):
    """O DP corrige o abono da declaração de comparecimento já aprovada (01/12/2026)."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        p = ocorrencias.corrigir_abono_da_declaracao(conn, ocorrencia_id, quem, escolha=d.get("abono"),
                                                     minutos=d.get("minutos"), motivo=d.get("motivo"))
    return _ok(pedido=p)


@bp.route("/erp/api/ponto/ocorrencias/<int:ocorrencia_id>/encerrar-antes", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_encerrar_antes(ocorrencia_id: int):
    """O DP encerra o atestado de quem voltou a trabalhar antes do fim (15/12/2026)."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        p = ocorrencias.encerrar_antes(conn, ocorrencia_id, quem, voltou_em=d.get("voltou_em"),
                                       motivo=d.get("motivo") or "")
    return _ok(pedido=p)


@bp.route("/erp/api/ponto/ocorrencias/<int:ocorrencia_id>")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pedido(ocorrencia_id: int):
    """Um pedido (ajuste, atestado…), com quem pediu e, se couber, onde decidir —
    para aprovar direto do Quadro (22/10/2026)."""
    from .core import paineis
    quem = _quem()
    with db.conexao() as conn:
        return _ok(pedido=paineis.pedido(conn, quem, ocorrencia_id))


@bp.route("/erp/api/ponto/marcacoes/<int:marcacao_id>/desconsiderar", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_desconsiderar(marcacao_id: int):
    """Desconsidera uma batida errada, com o motivo. Nada se apaga (Portaria 671):
    a marcação fica no registro e deixa de contar no espelho."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        m = db.um(conn, "SELECT obra_id, colaborador_id FROM ponto.marcacoes WHERE id = :id", id=marcacao_id)
        if not m or not quem.alcanca_obra(m["obra_id"]) or not ocorrencias.pessoa_no_alcance(
                conn, quem, m["colaborador_id"]):
            raise NaoEncontrado("batida não encontrada")
        marcacoes.desconsiderar(conn, marcacao_id, motivo=d.get("motivo", ""), usuario_id=quem.usuario_id,
                                usuario_nome=quem.nome)
    return _ok()


@bp.route("/erp/api/ponto/ocorrencias/<int:ocorrencia_id>/obra", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_trocar_obra_do_pedido(ocorrencia_id: int):
    """O DP corrige a obra de um ajuste que ainda espera decisão (29/10/2026, ocorrencias.trocar_obra):
    a pessoa escolheu a obra errada. Fica registrado o que era, o que ficou, quem e por quê."""
    from .core import paineis
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        ocorrencias.trocar_obra(conn, ocorrencia_id, quem, obra=d.get("obra"), motivo=d.get("motivo"))
        return _ok(pedido=paineis.pedido(conn, quem, ocorrencia_id))


@bp.route("/erp/api/ponto/marcacoes/<int:marcacao_id>/corrigir", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_corrigir_batida(marcacao_id: int):
    """Corrige UMA batida — a obra ou a hora (28/10/2026, marcacoes.corrigir): a original
    deixa de contar, com o motivo, e entra a corrigida apontando para ela."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        m = db.um(conn, "SELECT obra_id, colaborador_id FROM ponto.marcacoes WHERE id = :id", id=marcacao_id)
        if not m or not quem.alcanca_obra(m["obra_id"]) or not ocorrencias.pessoa_no_alcance(
                conn, quem, m["colaborador_id"]):
            raise NaoEncontrado("batida não encontrada")
        if d.get("obra"):
            nova = cadastros.resolver_obra(conn, d["obra"])
            if not nova or not quem.alcanca_obra(nova["id"]):
                raise NaoEncontrado("obra não encontrada")
        nova_batida = marcacoes.corrigir(conn, marcacao_id, obra=d.get("obra"), hora=d.get("hora"),
                                         motivo=d.get("motivo", ""), usuario_id=quem.usuario_id,
                                         usuario_nome=quem.nome)
    return _ok(batida=marcacoes.para_json(nova_batida))


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/qr/enviar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoa_qr_enviar(colaborador_id: int):
    """Manda um QR Code novo para o WhatsApp da pessoa, na frente da fila."""
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        r = envios.pedir_qr(conn, colaborador_id, motivo="GESTAO", por=quem.nome)
        if not r.get("enfileirado"):
            raise ErroDeValidacao(f"não foi possível: {r.get('motivo')}")
        situacao = qr.situacao_da_pessoa(conn, colaborador_id)
    envios.enviar_agora()            # a fila não acordava pelo ERP (09/10/2026)
    return _ok(qr=situacao, whatsapp_configurado=envios.whatsapp_pronto())


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/qr/revogar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoa_qr_revogar(colaborador_id: int):
    """Celular perdido ou roubado: nenhum QR da pessoa vale mais, até o próximo
    envio. O CPF continua funcionando no tablet."""
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        n = qr.revogar_todos(conn, colaborador_id, quem.nome)
        situacao = qr.situacao_da_pessoa(conn, colaborador_id)
    return _ok(revogados=n, qr=situacao)


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/escala", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoa_escala(colaborador_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        # A TROCA DA JANELA DA PESSOA VALE DALI EM DIANTE, como a em lote (31/10/2026, o dono: "troco uma escala e,
        # quando vejo o espelho, não atualiza"): antes, uma troca já marcada DEPOIS da data escolhida continuava
        # valendo — dar a escala nova "a partir de 01/10" a quem tinha uma desde 16/10 não mudava nada no espelho.
        escalas.aplicar_em_lote(conn, [colaborador_id], int(d.get("escala_id") or 0),
                                d.get("vigencia_inicio") or horario.hoje().isoformat(),
                                ciclo_data_base=d.get("ciclo_data_base"), por=quem.nome)
    return _ok()


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/ponto", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoa_ponto(colaborador_id: int):
    """Jornada (vigia/padrão), ativo no ponto e obras adicionais."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        if "tipo_jornada" in d or "ativo" in d or "centro_custo" in d:
            cadastros.gravar_config_colaborador(
                conn, colaborador_id, tipo_jornada=d.get("tipo_jornada"),
                centro_custo=d.get("centro_custo"),
                ativo=(bool(d["ativo"]) if "ativo" in d else None))
        if "obras_adicionais" in d:
            ids = []
            for ref in d.get("obras_adicionais") or []:
                o = cadastros.resolver_obra(conn, ref)
                if not o:
                    raise ErroDeValidacao(f"obra não cadastrada: {ref}", campo="obras_adicionais")
                if not quem.alcanca_obra(o["id"]):
                    raise ErroDeValidacao(f"a obra {o['codigo']} não está no seu alcance",
                                          campo="obras_adicionais")
                ids.append(int(o["id"]))
            cadastros.definir_obras_adicionais(conn, colaborador_id, ids)
    return _ok()


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/bate-por-excecao", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_pessoa_bate_por_excecao(colaborador_id: int):
    """Bate ponto por exceção (31/10/2026, migração 025): o DP passa por cima da regra da planilha de colaboradores
    (PJ, pró-labore, obra sem ponto), com o motivo. `ligar: false` volta a valer a planilha."""
    quem, d = _quem(), _corpo()
    ligar = bool(d.get("ligar"))
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        cadastros.marcar_excecao_da_planilha(conn, colaborador_id, ligar, d.get("motivo") or "", quem.nome)
        p = cadastros.colaborador_por_id(conn, colaborador_id)
    logger.info("Ponto: bate ponto por exceção %s para a pessoa %s (por %s)", "LIGADO" if ligar else "desligado",
                colaborador_id, quem.nome)
    return _ok(ativo_no_ponto=bool(p and p["ativo_no_ponto"]))


@bp.route("/erp/api/ponto/pessoas/bate-ponto", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoas_bate_ponto():
    """"Não bate ponto" — ou de volta — para uma pessoa ou várias de uma vez (29/10/2026), com o motivo.
    Cada uma passa pelo escopo de quem marca: a de fora do alcance responde "não encontrada"."""
    quem, d = _quem(), _corpo()
    ids = [int(x) for x in (d.get("colaboradores") or []) if str(x).isdigit()]
    if not ids:
        raise ErroDeValidacao("marque ao menos uma pessoa", campo="colaboradores")
    bate = bool(d.get("bate"))
    with db.conexao() as conn:
        for i in ids:
            _exigir_pessoa(conn, quem, i)
        for i in ids:
            cadastros.marcar_bate_ponto(conn, i, bate, d.get("motivo") or "", quem.nome)
    logger.info("Ponto: %d pessoa(s) marcadas como %s por %s", len(ids), "batendo ponto" if bate else "não bate ponto",
                quem.nome)
    return _ok(marcadas=len(ids))


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/banco", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_pessoa_banco(colaborador_id: int):
    """Regime de banco de horas — é o DP que decide quem tem."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        doc = None
        if d.get("acordo_base64"):
            doc = documentos.guardar(conn, d["acordo_base64"], colaborador_id=colaborador_id,
                                     tipo_ocorrencia="ACORDO_BANCO",
                                     nome_original=str(d.get("acordo_nome") or ""))
        banco.definir_regime(conn, colaborador_id, d.get("regime_banco"),
                             inicio=d.get("banco_inicio"), acordo_documento_id=doc)
    return _ok()


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/realinhar", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_realinhar(colaborador_id: int):
    """Refaz a que dia de trabalho cada batida pertence, pela regra de hoje (30/11/2026: o plantão do dia na folga do
    vigia ia para a véspera). Só muda o dia de referência — a hora, a obra e o registro ficam (Portaria 671); mês
    fechado não é tocado. Dos últimos 62 dias."""
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        mudou = escalas.realinhar_dias(conn, colaborador_id, horario.hoje() - dt.timedelta(days=62))
    return _ok(mudou=mudou)


@bp.route("/erp/api/ponto/realinhar-noite", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_realinhar_noite():
    """O mesmo "refazer o dia das batidas", para TODOS os vigias e quem tem turno da noite de uma vez (30/11/2026, o
    dono: "se tiverem vários vigias da mesma forma, preciso fazer de um em um?"). Dos últimos 62 dias, mês fechado
    intocado, só quem está no alcance de quem pede."""
    quem = _quem()
    desde = horario.hoje() - dt.timedelta(days=62)
    with db.conexao() as conn:
        ids = [i for i in escalas.quem_trabalha_de_noite(conn, desde)
               if quem.obras is None or ocorrencias.pessoa_no_alcance(conn, quem, i)]
        r = escalas.realinhar_varios(conn, ids, desde)
        nomes = cadastros.colaboradores_por_ids(conn, r["pessoas_mudadas"])
    logger.info("Ponto: dia das batidas refeito em lote por %s — %s pessoas lidas, %s batidas mudadas",
                quem.nome, r["pessoas"], r["batidas"])
    return _ok(pessoas=r["pessoas"], batidas=r["batidas"],
               mudadas=sorted((nomes.get(i) or {}).get("nome") or f"#{i}" for i in r["pessoas_mudadas"]))


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/dias-resumidos")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_dias_resumidos(colaborador_id: int):
    """O quadrinho do dia no calendário do fechamento (01/12/2026, o dono: "ao pousar o mouse sobre o dia (…) não
    precisamos abrir o espelho toda vez"): os dias da pessoa de `de` a `ate`, resumidos. Pedido uma vez por pessoa."""
    from .core import dia_resumido
    quem = _quem()
    try:
        de = dt.date.fromisoformat(str(request.args.get("de") or ""))
        ate = dt.date.fromisoformat(str(request.args.get("ate") or ""))
    except ValueError:
        raise ErroDeValidacao("período ilegível (de e ate, AAAA-MM-DD)") from None
    if ate < de or (ate - de).days >= dia_resumido.MAX_DIAS:
        raise ErroDeValidacao(f"período de 1 a {dia_resumido.MAX_DIAS} dias")
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        dias = dia_resumido.da_pessoa(conn, colaborador_id, de, ate)
    return _ok(dias=dias)


@bp.route("/erp/api/ponto/espelho/<int:colaborador_id>")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_espelho(colaborador_id: int):
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        esp = espelho.do_mes(conn, colaborador_id, request.args.get("competencia"))
        # o pedido NEGADO no dia, como no Meu mês do aplicativo (29/10/2026: "a negativa que aparece em
        # meu mês não está aparecendo em Espelho do ponto no ERP")
        from .core import negativas
        negativas.nos_dias(conn, colaborador_id, esp["dias"])
        # a troca de plantão identificada sozinha (31/10/2026, core/trocas.py): proposta, o DP confirma
        from .core import trocas
        esp["trocas"] = trocas.da_pessoa(conn, colaborador_id, dt.date.fromisoformat(esp["inicio"]),
                                         dt.date.fromisoformat(esp["fim"]), esp=esp)
        # o banco de horas no espelho (30/11/2026): o regime, o que o mês põe no banco e o saldo
        esp["banco"] = banco.no_espelho(conn, colaborador_id, (esp.get("pessoa") or {}).get("regime_banco"), esp["dias"])
    return _ok(**esp)


@bp.route("/erp/api/ponto/trocas/confirmar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_confirmar_troca():
    """Confirma a troca de plantão proposta (31/10/2026): as duas compensações, aprovadas por quem pode (o DP).
    A troca é refeita aqui, a partir das batidas — só se confirma a que o sistema de fato identificou."""
    quem, d = _quem(), _corpo()
    a_id, cobriu = int(d.get("colaborador_id") or 0), str(d.get("cobriu") or "")
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, a_id)
        try:
            dia = dt.date.fromisoformat(cobriu)
        except ValueError as e:
            raise ErroDeValidacao("dia ilegível", campo="cobriu") from e
        inicio, fim = competencias.primeiro_dia(dia), competencias.ultimo_dia(competencias.primeiro_dia(dia))
        from .core import trocas
        achada = next((t for t in trocas.da_pessoa(conn, a_id, inicio - dt.timedelta(days=trocas.JANELA_DIAS),
                                                   fim + dt.timedelta(days=trocas.JANELA_DIAS))
                       if cobriu in (t["a"]["cobriu"], t["b"]["cobriu"])), None)
        if not achada:
            raise ErroDeValidacao("essa troca não aparece mais nas batidas — abra o espelho de novo")
        outro = achada["b"]["id"] if achada["a"]["id"] == a_id else achada["a"]["id"]
        _exigir_pessoa(conn, quem, outro)
        feitas = trocas.confirmar(conn, quem, achada)
    trocas.esquecer()
    return _ok(troca=achada, ocorrencias=feitas)


@bp.route("/erp/api/ponto/trocas/sugeridas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_trocas_sugeridas():
    """As permutas que o sistema identificou nas batidas dos vigias do 12x36 e ninguém lançou (31/10/2026): a tela de
    Validações mostra, e quem trata o ponto aplica com um clique (`/trocas/confirmar`)."""
    from .core import trocas
    quem = _quem()
    with db.conexao() as conn:
        achadas = trocas.sugeridas(conn, quem.obras)
    return _ok(permutas=achadas, dias=trocas.DIAS_SUGESTAO)


@bp.route("/erp/api/ponto/relatorios/planilha", methods=["POST"])
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_relatorio_planilha():
    """O "Baixar planilha" dos relatórios em Excel (01/12/2026, o dono: "prefiro que saiam todos os relatórios em
    Excel"): as mesmas colunas e linhas que a tela mostra — a tela só manda o que a pessoa já pôde ver."""
    from .core import planilha
    d = _corpo()
    conteudo = planilha.xlsx(d.get("colunas") or [], d.get("linhas") or [], titulo=str(d.get("titulo") or ""),
                             aba=str(d.get("aba") or "Relatório"))
    nome = planilha.nome_seguro(d.get("nome"))
    return Response(conteudo, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-Disposition": f'attachment; filename="{nome}"'})


@bp.route("/erp/api/ponto/exportar.xlsx")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_api_exportar_xlsx():
    """Os totais do mês por pessoa, em Excel (01/12/2026) — o mesmo do CSV, com as horas como número."""
    try:
        return _exportar(excel=True)
    except ProgrammingError as e:
        if not _e_banco_atrasado(e):
            raise
        return jsonify({"ok": False, "banco_atrasado": True, "erro": BANCO_DO_PONTO_ATRASADO}), 409


@bp.route("/erp/api/ponto/exportar.csv")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_api_exportar():
    """Totais do mês por pessoa, para a folha. Recortado pelas obras de quem baixa."""
    try:
        return _exportar()
    except ProgrammingError as e:
        if not _e_banco_atrasado(e):
            raise
        return jsonify({"ok": False, "banco_atrasado": True, "erro": BANCO_DO_PONTO_ATRASADO}), 409


def _exportar(excel: bool = False):
    quem = _quem()
    inicio, fim = _datas_da_competencia(request.args.get("competencia"))
    saida = io.StringIO()
    w = csv.writer(saida, delimiter=";")
    cab = ["cpf", "nome", "obra", "dias", "previsto_h", "trabalhado_h", "extra_h",
           "debito_h", "faltas", "abonados", "incompletos", "noturno_h", "em_analise"]
    w.writerow(cab)
    linhas_xlsx = []
    with db.conexao() as conn:
        pessoas = cadastros.listar_colaboradores(conn, so_ativos=True)
        for p in pessoas:
            if quem.obras is not None and not ocorrencias.pessoa_no_alcance(conn, quem, p["id"]):
                continue
            r = espelho.montar(conn, p["id"], inicio, fim)["resumo"]
            h = lambda m: f"{m / 60:.2f}".replace(".", ",")  # noqa: E731
            w.writerow([p["cpf"], p["nome"], p.get("obra_codigo") or "", r["dias"], h(r["previsto"]),
                        h(r["trabalhado"]), h(r["extra"]), h(r["debito"]), r["faltas"],
                        r["abonados"], r["incompletos"], h(r["noturno"]), r["em_analise"]])
            linhas_xlsx.append([p["cpf"], p["nome"], p.get("obra_codigo") or "", r["dias"],
                                *[round(r[k] / 60, 2) for k in ("previsto", "trabalhado", "extra", "debito")],
                                r["faltas"], r["abonados"], r["incompletos"], round(r["noturno"] / 60, 2), r["em_analise"]])
    if excel:
        from .core import planilha
        conteudo = planilha.xlsx(["CPF", "Nome", "Obra", "Dias", "Previsto (h)", "Trabalhado (h)", "Extra (h)",
                                  "Débito (h)", "Faltas", "Abonados", "Batida faltando", "Noturno (h)", "Em análise"],
                                 linhas_xlsx, titulo=f"Totais do mês {inicio:%m/%Y} por pessoa (horas em decimal)",
                                 aba=f"Ponto {inicio:%m-%Y}")
        return Response(conteudo, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        headers={"Content-Disposition": f'attachment; filename="ponto_{inicio:%Y-%m}.xlsx"'})
    nome = f"ponto_{inicio:%Y-%m}.csv"
    return Response("﻿" + saida.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{nome}"'})


# ---------------------------------------------------------------------------
# Pendências e decisões
# ---------------------------------------------------------------------------
@bp.route("/erp/api/ponto/pendencias")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pendencias():
    quem = _quem()
    with db.conexao() as conn:
        pedidos = ocorrencias.listar(conn, quem, status="PENDENTES")
        sql = """SELECT m.id, m.nsr, m.colaborador_id, m.timestamp_servidor, m.data_referencia,
                        m.motivo_analise, m.distancia_metros, m.foto_id, m.obra_id,
                        c.nome, o.codigo AS obra
                   FROM ponto.marcacoes m JOIN public.colaboradores c ON c.id = m.colaborador_id
                   JOIN public.obras o ON o.id = m.obra_id WHERE m.status = 'EM_ANALISE'"""
        params = {}
        if quem.obras is not None:
            sql += " AND m.obra_id = ANY(:obras)"
            params["obras"] = quem.obras or [0]
        em_analise = db.todos(conn, sql + " ORDER BY m.timestamp_servidor DESC LIMIT 500", **params)
        aparelhos = (dispositivos.listar(conn, "PENDENTE")
                     if quem.extras.get("configurar_ponto") else [])
        regra_batida = validacao.quem_valida_batida(conn)
    return _ok(
        pedidos=pedidos,
        batidas=[{"id": m["id"], "nsr": m["nsr"], "colaborador_id": m["colaborador_id"],
                  "nome": m["nome"], "obra": m["obra"], "data": m["data_referencia"].isoformat(),
                  "horario": horario.texto(m["timestamp_servidor"]), "motivo": m["motivo_analise"],
                  "distancia_metros": float(m["distancia_metros"]) if m["distancia_metros"] is not None else None,
                  "tem_foto": m["foto_id"] is not None,
                  "pode_decidir": ((quem.dp if regra_batida == validacao.DP else quem.supervisor)
                                   and quem.alcanca_obra(m["obra_id"])),
                  "quem_valida": regra_batida}
                 for m in em_analise],
        aparelhos=[dispositivos.para_json(a) for a in aparelhos])


def _decidir_batida(marcacao_id: int, quem_valida: str):
    """A batida em conferência. Quem decide é o da regra (Configuração › Quem
    valida): cada um pela sua rota, e a rota do outro responde o que fazer."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        m = db.um(conn, "SELECT obra_id FROM ponto.marcacoes WHERE id = :id", id=marcacao_id)
        if not m or not quem.alcanca_obra(m["obra_id"]):
            raise NaoEncontrado("batida não encontrada")
        regra = validacao.quem_valida_batida(conn)
        if regra != quem_valida:
            raise ErroDeValidacao("a conferência das batidas está com " + validacao.ROTULO_OPCAO[regra]
                                  + " (Ponto › Configuração › Quem valida)", campo="etapa")
        from .core import marcacoes as marc
        r = marc.decidir_em_analise(conn, marcacao_id, para=d.get("para"), motivo=d.get("motivo", ""),
                                    usuario_id=quem.usuario_id, usuario_nome=quem.nome)
    return _ok(marcacao=marc.para_json(r))


@bp.route("/erp/api/ponto/marcacoes/<int:marcacao_id>/decidir", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_decidir_batida(marcacao_id: int):
    """O encarregado valida ou rejeita a batida em conferência."""
    return _decidir_batida(marcacao_id, validacao.ENCARREGADO)


@bp.route("/erp/api/ponto/marcacoes/<int:marcacao_id>/decidir-dp", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_decidir_batida_dp(marcacao_id: int):
    """O DP valida ou rejeita a batida em conferência."""
    return _decidir_batida(marcacao_id, validacao.DP)


# ---------------------------------------------------------------------------
# VALIDAÇÕES: tudo o que espera alguém, numa lista só (pedido do dono,
# 04/10/2026: "uma tela onde liste tudo que está pendente para validação (…)
# filtrar por obra, período (…) poder ver os mosaicos também").
# ---------------------------------------------------------------------------
@bp.route("/erp/api/ponto/validacoes/decididos")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_validacoes_decididos():
    """O histórico das Validações (30/11/2026): o que já foi decidido no período, com quem decidiu e por quê."""
    quem = _quem()
    a = request.args
    with db.conexao() as conn:
        obra_id = None
        if a.get("obra"):
            o = cadastros.resolver_obra(conn, a.get("obra"))
            if not o or not quem.alcanca_obra(o["id"]):
                raise NaoEncontrado("obra não encontrada")
            obra_id = int(o["id"])
        from .core import filtro_pessoas, validacoes as val
        r = val.decididos(conn, quem, obra_id=obra_id, de=a.get("de"), ate=a.get("ate"), busca=a.get("busca") or "")
        # ⚑ 01/12/2026 — o filtro de funcionários da barra também vale no histórico (o dono: "esse botão
        # deveria afetar o sidebar para permitir as filtragens, mas não funciona").
        f = filtro_pessoas.de_argumentos(a)
        if filtro_pessoas.ativo(f):
            hoje = horario.hoje()
            pessoas, _ = filtro_pessoas.aplicar(conn, quem, cadastros.listar_colaboradores(conn, so_ativos=False), f,
                                                hoje - dt.timedelta(days=62), hoje)
            ids = {int(p["id"]) for p in pessoas}
            for chave in ("pedidos", "batidas"):
                r[chave] = [i for i in r.get(chave) or []
                            if i.get("colaborador_id") and int(i["colaborador_id"]) in ids]
    return _ok(**r)


@bp.route("/erp/api/ponto/validacoes")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_validacoes():
    quem = _quem()
    a = request.args
    with db.conexao() as conn:
        obra_id = None
        if a.get("obra"):
            o = cadastros.resolver_obra(conn, a.get("obra"))
            if not o or not quem.alcanca_obra(o["id"]):
                raise NaoEncontrado("obra não encontrada")
            obra_id = int(o["id"])
        from .core import filtro_pessoas, validacoes as val
        r = val.listar(conn, quem, obra_id=obra_id, de=a.get("de"), ate=a.get("ate"),
                       tipos=[t for t in (a.get("tipos") or "").split(",") if t],
                       busca=a.get("busca") or "", so_minhas=a.get("so_minhas") in ("1", "true"),
                       ver_aparelhos=bool(quem.extras.get("configurar_ponto")))
        # O filtro de funcionários da barra (27/10/2026), o mesmo do Quadro: com ele,
        # ficam só os itens DESSAS pessoas (o que não é de uma pessoa sai).
        f = filtro_pessoas.de_argumentos(a)
        if filtro_pessoas.ativo(f):
            hoje = horario.hoje()
            pessoas, _ = filtro_pessoas.aplicar(conn, quem, cadastros.listar_colaboradores(conn, so_ativos=False), f,
                                                hoje - dt.timedelta(days=62), hoje)
            ids = {int(p["id"]) for p in pessoas}
            r["itens"] = [i for i in r["itens"] if i.get("colaborador_id") and int(i["colaborador_id"]) in ids]
            r["quantidade"] = len(r["itens"])
            r["minhas"] = sum(1 for i in r["itens"] if i["pode_decidir"])
            from collections import Counter
            r["por_tipo"] = dict(Counter(i["tipo"] for i in r["itens"]))
    return _ok(**r)


@bp.route("/erp/api/ponto/filtros/pessoas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_filtro_pessoas_opcoes():
    """As opções do filtro de funcionários da barra (27/10/2026), iguais em todas as
    telas: obras, funções (com quantas pessoas), escalas e os tipos de pessoa."""
    from collections import Counter
    from .core import etiquetas as etq, filtro_pessoas
    quem = _quem()
    hoje = horario.hoje()
    with db.conexao() as conn:
        pessoas = filtro_pessoas.do_cadastro(conn, quem, cadastros.listar_colaboradores(conn, so_ativos=True), {}, hoje, hoje)
        _, tipos, _ = filtro_pessoas.por_tipo(conn, pessoas, {})
        obras = cadastros.listar_obras(conn, so_ativas=True)
        lista = escalas.listar(conn, so_ativas=True)
        padrao = escalas.escala_padrao(conn)
    if quem.obras is not None:
        obras = [o for o in obras if o["id"] in quem.obras]
    funcoes = Counter((p.get("funcao") or "").strip() for p in pessoas if (p.get("funcao") or "").strip())
    return _ok(obras=[cadastros.obra_para_json(o) for o in obras],
               funcoes=[{"nome": n, "pessoas": q} for n, q in sorted(funcoes.items())],
               escalas=[{"nome": e["nome"], "padrao": bool(padrao and e["id"] == padrao["id"])} for e in lista],
               tipos=[{"codigo": c, "rotulo": f"{etq.ETIQUETAS[c][0] if c in etq.ETIQUETAS else '⚠️'} {etq.ROTULO_FILTRO[c]}",
                       "pessoas": tipos.get(c, 0)} for c in etq.FILTRAVEIS],
               pessoas=len(pessoas))


@bp.route("/erp/api/ponto/registro")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_registro():
    """A base de pessoas do ponto: o Registro de Colaboradores (a cópia que a
    Análise de SPs guarda) ou o cadastro do ERP — e o retrato da base."""
    from .core import registro
    with db.conexao() as conn:
        r = registro.retrato(conn)
        faltam = registro.faltam_no_erp(conn, limite=20) if r.get("disponivel") else []
        automatico = registro.automatico(conn)
    return _ok(**r, exemplos_faltam=[{"nome": f["nome"], "cpf_final": f["cpf"][-3:]} for f in faltam],
               automatico=automatico, ultima_copia=registro.ultima_copia(),
               ritmo={"horas_entre_copias": registro.HORAS_ENTRE_COPIAS,
                      "janela": list(registro.JANELA_DA_COPIA),
                      "minutos_entre_checagens": registro.MINUTOS_ENTRE_CHECAGENS})


@bp.route("/erp/api/ponto/registro/automatico", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_registro_automatico():
    """Liga ou desliga a base em dia sozinha (cópia da planilha de 2 em 2 h e
    cadastro no ERP de quem falta)."""
    from .core import registro
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        parametros.gravar(conn, registro.PARAMETRO_AUTOMATICO, "1" if d.get("ligado") else "0", quem.nome)
        ligado = registro.automatico(conn)
    logger.info("Ponto: base de pessoas em dia sozinha %s por %s", "LIGADA" if ligado else "desligada", quem.nome)
    return _ok(automatico=ligado)


@bp.route("/erp/api/ponto/registro/fonte", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_registro_fonte():
    from .core import registro
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        registro.gravar_fonte(conn, d.get("fonte"), quem.nome)
        r = registro.retrato(conn)
    logger.info("Ponto: base de pessoas passou a ser %s (%s)", d.get("fonte"), quem.nome)
    return _ok(**r)


@bp.route("/erp/api/ponto/registro/cadastrar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_registro_cadastrar():
    """Cadastra no ERP, com o mínimo (nome, CPF, obra), quem está ativo no
    Registro e falta lá — sem isso a pessoa não tem onde pendurar a batida."""
    from .core import registro
    quem = _quem()
    with db.conexao() as conn:
        if not registro.estado(conn, fresco=True)["disponivel"]:
            raise ErroDeValidacao("o Registro de Colaboradores não está disponível neste banco")
        r = registro.cadastrar_faltantes(conn, quem.nome)
        retrato = registro.retrato(conn)
    return _ok(**r, retrato=retrato)


@bp.route("/erp/api/ponto/obras-base")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_obras_base():
    """A base de obras do ponto: a planilha C. Diários (a cópia que o ponto
    guarda) ou o cadastro do ERP — com o que a última leitura encontrou."""
    from .core import base_obras
    with db.conexao() as conn:
        r = base_obras.retrato(conn)
    return _ok(**r)


@bp.route("/erp/api/ponto/obras-base/atualizar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_obras_base_atualizar():
    """Lê a aba C. Diários agora (segundos: algumas centenas de linhas)."""
    from .core import base_obras
    quem = _quem()
    r = base_obras.atualizar(quem.nome)
    if not r.get("ok"):
        raise ErroDeValidacao(f"não deu para ler a planilha: {r.get('erro')}")
    with db.conexao() as conn:
        retrato = base_obras.retrato(conn)
    return _ok(leitura=r, retrato=retrato)


@bp.route("/erp/api/ponto/obras-base/fonte", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_obras_base_fonte():
    from .core import base_obras
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        base_obras.gravar_fonte(conn, d.get("fonte"), quem.nome)
        r = base_obras.retrato(conn)
    logger.info("Ponto: base de obras passou a ser %s (%s)", d.get("fonte"), quem.nome)
    return _ok(**r)


@bp.route("/erp/api/ponto/obras-base/encerrar-no-erp", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_obras_base_encerrar_no_erp():
    """Encerra NO ERP as obras que a C. Diários diz concluída ou distratada.

    Pedido do dono, 31/10/2026. No ponto elas já não apareciam; no ERP ficavam
    ATIVA para sempre, porque a leitura cria a obra lá e nunca a fecha.

    É `configurar_ponto` e não `configurar` do ERP por um motivo que vale dizer:
    quem cuida da base de obras do ponto é quem vai apertar isto, e o dado que
    muda (fase e status da obra) tem a trilha do ERP guardando o texto exato da
    planilha, a fase anterior e quem mandou — então um clique errado se desfaz
    na mão, com o histórico na frente.
    """
    from .core import base_obras
    quem = _quem()
    with db.conexao() as conn:
        r = base_obras.encerrar_no_erp(conn, quem.nome, quem.usuario_id)
        retrato = base_obras.retrato(conn)
    return _ok(resultado=r, retrato=retrato)


@bp.route("/erp/api/ponto/obras-base/automatico", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_obras_base_automatico():
    from .core import base_obras
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        parametros.gravar(conn, base_obras.PARAMETRO_AUTOMATICO, "1" if d.get("ligado") else "0", quem.nome)
        ligado = base_obras.automatico(conn)
    logger.info("Ponto: base de obras em dia sozinha %s por %s", "LIGADA" if ligado else "desligada", quem.nome)
    return _ok(automatico=ligado)


@bp.route("/erp/api/ponto/excecoes")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_excecoes():
    """Quem foge do padrão (só o aparelho da obra bate; ninguém tem banco)."""
    from .core import forma_de_bater
    quem = _quem()
    with db.conexao() as conn:
        r = forma_de_bater.excecoes(conn, quem.obras)
    return _ok(**r)


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/alcance-no-app")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pessoa_alcance_no_app(colaborador_id: int):
    """Quem esta pessoa consulta e por quem pede no aplicativo, no mês (31/10/2026, o dono: "uma tela que liste as
    pessoas sobre as quais aquela pessoa tem gestão de ajuste no app"). Fora do aparelho e sem localização: o que vale
    no celular dela de qualquer lugar (papel + liberado pelo DP + obras em que bateu na semana, se administrativo)."""
    from .core import papeis
    quem = _quem()
    with db.conexao() as conn:
        p = _exigir_pessoa(conn, quem, colaborador_id)
        a = papeis.alcance(conn, cadastros.colaborador_por_id(conn, colaborador_id), None, None)
        pessoas = papeis.pessoas_do_alcance(conn, a, request.args.get("competencia"), exceto=colaborador_id)
    return _ok(nome=p["nome"], obras=list(a.obras.values()), de_onde=a.de_onde, pode_pedir=a.pode_pedir,
               sem_alcance=a.sem_alcance, pessoas=pessoas)


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/forma-de-bater", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoa_forma_de_bater(colaborador_id: int):
    """Exceções da pessoa no aplicativo: também bate no próprio celular; faz
    pedidos pelo próprio celular; é administrativo de obra (08/10/2026,
    core/papeis.py). Campo ausente fica como está."""
    from .core import forma_de_bater, papeis
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        if "bate_no_celular" in d:
            forma_de_bater.definir(conn, colaborador_id, bool(d.get("bate_no_celular")), quem.nome)
        if "faz_ronda" in d:
            from .core import rondas
            rondas.definir_vigia(conn, colaborador_id, bool(d["faz_ronda"]))
        if "pede_no_celular" in d or "administrativo_obra" in d:
            papeis.definir(conn, colaborador_id,
                           pede_no_celular=(bool(d["pede_no_celular"]) if "pede_no_celular" in d else None),
                           administrativo_obra=(bool(d["administrativo_obra"]) if "administrativo_obra" in d else None))
            logger.info("Ponto: papéis da pessoa %s no aplicativo — pedidos %s, administrativo %s (por %s)",
                        colaborador_id, d.get("pede_no_celular"), d.get("administrativo_obra"), quem.nome)
        # o alcance liberado pelo DP (31/10/2026, migração 023): obras e pessoas específicas
        if "liberado_obras" in d or "liberado_pessoas" in d or "liberado_todas_obras" in d:
            todas = None
            if "liberado_todas_obras" in d:
                todas = bool(d.get("liberado_todas_obras"))
                if todas and quem.obras is not None:
                    raise ErroDeValidacao("só quem alcança todas as obras no ERP libera todas as obras",
                                          campo="liberado_todas_obras")
            obras_ids = None
            if "liberado_obras" in d:
                obras_ids = []
                for ref in d.get("liberado_obras") or []:
                    o = cadastros.resolver_obra(conn, ref)
                    if not o:
                        raise ErroDeValidacao(f"obra não cadastrada: {ref}", campo="liberado_obras")
                    if not quem.alcanca_obra(o["id"]):
                        raise ErroDeValidacao(f"a obra {o['codigo']} não está no seu alcance", campo="liberado_obras")
                    obras_ids.append(int(o["id"]))
            pessoas_ids = None
            if "liberado_pessoas" in d:
                pessoas_ids = []
                for ref in d.get("liberado_pessoas") or []:
                    alvo = cadastros.colaborador_por_cpf(conn, ref) if any(ch.isdigit() for ch in str(ref)) else None
                    if not alvo:
                        raise ErroDeValidacao(f"CPF não encontrado no ponto: {ref}", campo="liberado_pessoas")
                    _exigir_pessoa(conn, quem, int(alvo["id"]))
                    pessoas_ids.append(int(alvo["id"]))
            papeis.definir_liberado(conn, colaborador_id, obras=obras_ids, pessoas=pessoas_ids, todas_obras=todas,
                                    por=quem.nome)
            logger.info("Ponto: alcance liberado para a pessoa %s — todas as obras %s, obras %s, pessoas %s (por %s)",
                        colaborador_id, todas, obras_ids, pessoas_ids, quem.nome)
        p = cadastros.colaborador_por_id(conn, colaborador_id)
        lib = papeis.liberado_de(conn, colaborador_id)
    return _ok(bate_no_celular=bool(p.get("bate_no_celular")), pede_no_celular=bool(p.get("pede_no_celular")),
               administrativo_obra=bool(p.get("administrativo_obra")), liberado=lib)


@bp.route("/erp/api/ponto/ensaio")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_ensaio():
    """O modo de teste: a obra de teste e as pessoas de teste."""
    from .core import ensaio
    with db.conexao() as conn:
        return _ok(**ensaio.situacao(conn))


@bp.route("/erp/api/ponto/ensaio/obra", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_ensaio_obra():
    """Grava a obra de teste no lugar onde quem configura está agora."""
    from .core import ensaio
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        r = ensaio.gravar_obra(conn, latitude=d.get("latitude"), longitude=d.get("longitude"),
                               coordenada=str(d.get("coordenada") or ""),
                               raio_metros=d.get("raio_metros"), por=quem.nome)
    return _ok(**r)


@bp.route("/erp/api/ponto/ensaio/desligar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_ensaio_desligar():
    from .core import ensaio
    quem = _quem()
    with db.conexao() as conn:
        return _ok(**ensaio.desligar(conn, quem.nome))


@bp.route("/erp/api/ponto/ensaio/pessoa", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_ensaio_pessoa():
    from .core import ensaio
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        r = ensaio.gravar_pessoa(conn, nome=d.get("nome") or "", cpf=d.get("cpf") or "",
                                 celular=d.get("celular") or "", por=quem.nome)
    return _ok(**r)


@bp.route("/erp/api/ponto/ensaio/pessoa/<int:colaborador_id>/codigo", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_ensaio_codigo(colaborador_id: int):
    """O código de primeiro acesso da pessoa de teste, na tela (sem WhatsApp).
    Pessoa que não é de teste responde 404."""
    from .core import ensaio
    quem = _quem()
    with db.conexao() as conn:
        codigo = ensaio.codigo_de_acesso(conn, colaborador_id, quem.nome)
    return _ok(codigo=codigo)


@bp.route("/erp/api/ponto/licencas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_licencas():
    """As licenças da lei (CLT art. 473 e leis próprias), para escolher no pedido."""
    from .core import licencas
    with db.conexao() as conn:
        return _ok(licencas=licencas.listar(conn, so_ativos=request.args.get("todas") not in ("1", "true")),
                   disponivel=licencas.disponivel(conn))


@bp.route("/erp/api/ponto/licencas/<codigo>", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_licenca_gravar(codigo: str):
    """O DP ajusta dias, limite e documento (a convenção pode dar mais que a lei)."""
    from .core import licencas, ocorrencias as oc
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        if not licencas.disponivel(conn):
            raise ErroDeValidacao("aplique as atualizações do ponto (migração 006) antes")
        t = licencas.gravar(conn, codigo, d, quem.nome)
    oc._NOME_SUBTIPO.clear()
    logger.info("Ponto: licença %s ajustada por %s — %s", codigo, quem.nome, t)
    return _ok(licenca=t)


@bp.route("/erp/api/ponto/abonos")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_abonos():
    """Os abonos da empresa (viagem a serviço, dispensa…), para escolher no lançamento e ajustar na
    Configuração (29/10/2026, tipos_ausencia.py)."""
    from .core import tipos_ausencia
    with db.conexao() as conn:
        return _ok(abonos=tipos_ausencia.listar_abonos(conn, so_ativos=request.args.get("todas") not in ("1", "true")),
                   disponivel=tipos_ausencia.disponivel(conn))


@bp.route("/erp/api/ponto/abonos/<codigo>", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_abono_gravar(codigo: str):
    """O DP cadastra ou ajusta um abono da empresa — o nome, se abona as horas, se está em uso. `codigo`
    "novo": o código sai do nome."""
    from .core import tipos_ausencia
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        a = tipos_ausencia.gravar_abono(conn, "" if codigo == "novo" else codigo, d, quem.nome)
    logger.info("Ponto: abono %s ajustado por %s — %s", a["codigo"], quem.nome, a)
    return _ok(abono=a)


@bp.route("/erp/api/ponto/tipos-ausencia/<grupo>/<codigo>/excluir", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_tipo_ausencia_excluir(grupo: str, codigo: str):
    """Exclui uma licença ou um abono (29/10/2026). Já usado em algum pedido: só desliga — os pedidos
    antigos continuam com o nome certo."""
    from .core import tipos_ausencia
    quem = _quem()
    with db.conexao() as conn:
        resultado = tipos_ausencia.excluir(conn, grupo, codigo, quem.nome)
    logger.info("Ponto: tipo %s/%s %s por %s", grupo, codigo, resultado.lower(), quem.nome)
    return _ok(resultado=resultado)


@bp.route("/erp/api/ponto/rosto")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_rosto():
    """A conferência do rosto (AWS): a regra, o gasto do mês e a estimativa."""
    from .core import rosto
    with db.conexao() as conn:
        r = rosto.retrato(conn)
        obras = [{"id": o["id"], "codigo": o["codigo"], "nome": o["nome"]} for o in cadastros.listar_obras(conn)]
    return _ok(**r, obras=obras)


@bp.route("/erp/api/ponto/rosto", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_rosto_gravar():
    from .core import rosto
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        if not rosto.disponivel(conn):
            raise ErroDeValidacao("aplique as atualizações do ponto (migração 007) antes")
        rosto.gravar(conn, d, quem.nome)
        r = rosto.retrato(conn)
    return _ok(**r)


@bp.route("/erp/api/ponto/quadro", methods=["POST"])
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_quadro():
    """O quadro do ponto (21/10/2026): pessoa × dia no período, com os filtros do
    corpo. Só lê — é POST porque os filtros são muitos. Um quadro por vez."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    try:
        with db.conexao() as conn:
            r = quadro.montar(conn, quem, d.get("de"), d.get("ate"), d.get("filtros") or {})
    except quadro.Ocupado as e:
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    r.pop("_ids", None)
    return _ok(**r)


@bp.route("/erp/api/ponto/quadro/qualidade", methods=["POST"])
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_quadro_qualidade():
    """A qualidade do ponto do recorte do Quadro (27/10/2026: a aba Qualidade virou a
    visão "Qualidade" do Quadro, com o mesmo filtro e o mesmo período)."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    try:
        with db.conexao() as conn:
            r = quadro.qualidade_do_recorte(conn, quem, d.get("de"), d.get("ate"), d.get("filtros") or {})
    except qualidade.Ocupado as e:
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    return _ok(**r)


@bp.route("/erp/api/ponto/quadro/rondas", methods=["POST"])
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_quadro_rondas():
    """As rondas dos vigias do recorte do Quadro, noite a noite (até 14 noites)."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        r = quadro.rondas_do_recorte(conn, quem, d.get("de"), d.get("ate"), d.get("filtros") or {})
    return _ok(**r)


@bp.route("/erp/api/ponto/relatorios", methods=["POST"])
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_relatorio():
    """Os relatórios do ponto (26/10/2026): faltas, ausências justificadas, horas
    extras e banco de horas, com as contas do espelho. Um por vez."""
    from .core import relatorios
    quem, d = _quem(), _corpo()
    try:
        with db.conexao() as conn:
            r = relatorios.montar(conn, quem, d.get("tipo"), d.get("de"), d.get("ate"), d.get("filtros") or {})
    except relatorios.Ocupado as e:
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    return _ok(**r)


@bp.route("/erp/api/ponto/relatorios/empresas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_relatorio_empresas():
    """As empresas para escolher de qual o relatório sai (25/11/2026)."""
    from .core import relatorios
    with db.conexao() as conn:
        return _ok(empresas=relatorios.empresas(conn), vinculos=relatorios.VINCULOS)


MAX_FOLHAS_DE_UMA_VEZ = 150


@bp.route("/erp/ponto/relatorios/folhas")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_relatorio_folhas():
    """AS FOLHAS DE PONTO DO RECORTE, uma por pessoa, num arquivo só (25/11/2026, o dono: "gerar as folhas de ponto de
    outros colaboradores (…) do prestador de serviço de uma empresa"): o mesmo filtro do relatório — obra, função,
    vínculo e empresa — e o período escolhido. O cálculo é o da folha de cada um."""
    from .core import filtro_pessoas, relatorios
    from .app_colaborador import folha_que_nao_abriu
    quem = _quem()
    try:
        from .core import competencias
        hoje = horario.hoje()
        inicio, fim = relatorios.periodo(request.args.get("de") or competencias.primeiro_dia(hoje).isoformat(),
                                         request.args.get("ate") or hoje.isoformat())
        f = filtro_pessoas.de_argumentos(request.args)
        f["vinculo"], f["empresa"] = request.args.get("vinculo") or "", request.args.get("empresa") or ""
        with db.conexao() as conn:
            pessoas = relatorios.recorte(conn, quem, "folhas", inicio, fim, f)
            if not pessoas:                 # uma página que diz isso, não um erro
                return ("<!doctype html><meta charset='utf-8'><title>Folhas de ponto</title>"
                        "<body style='font-family:Arial,sans-serif;padding:24px;color:#14213A'>"
                        "<h2>Nenhuma folha</h2><p>Ninguém nesse recorte (período, filtro, vínculo e empresa).</p>")
            if len(pessoas) > MAX_FOLHAS_DE_UMA_VEZ:
                raise ErroDeValidacao(f"são {len(pessoas)} pessoas — no máximo {MAX_FOLHAS_DE_UMA_VEZ} de uma vez; "
                                      "escolha uma obra ou uma empresa")
            fechada = (competencias.esta_fechada(conn, competencias.primeiro_dia(inicio))
                       and competencias.esta_fechada(conn, competencias.primeiro_dia(fim)))
            pessoas = sorted(pessoas, key=lambda p: (p.get("nome") or "").upper())
            lote = espelho.Lote(conn, pessoas, inicio, fim)
            folhas = []
            for p in pessoas:
                esp = espelho.montar(conn, int(p["id"]), inicio, fim, lote=lote)
                esp["competencia"], esp["competencia_fechada"], esp["periodo"] = f"{inicio:%Y-%m}", fechada, True
                folhas.append(esp)
        logger.info("Ponto: %d folhas de ponto abertas por %s (%s a %s)", len(folhas), quem.nome, inicio, fim)
        return _render("espelho_impressao.html", folhas=folhas,
                       gerado_em=horario.para_local(horario.agora()).strftime("%d/%m/%Y %H:%M"), gerado_por=quem.nome)
    except (ErroDeValidacao, NaoEncontrado) as e:
        return folha_que_nao_abriu(e)
    except ProgrammingError as e:
        if not _e_banco_atrasado(e):
            raise
        return ("<!doctype html><meta charset='utf-8'><title>Folhas de ponto</title>"
                "<body style='font-family:Arial,sans-serif;padding:24px;color:#14213A'>"
                f"<h2>Folhas de ponto</h2><p>{BANCO_DO_PONTO_ATRASADO}</p>")


# O PERCENTUAL DA HORA EXTRA POR ESTADO OU OBRA (29/10/2026, core/hora_extra.py): o evento do .ps do Fortes.
@bp.route("/erp/api/ponto/hora-extra/percentuais", methods=["GET", "POST"])
@login_obrigatorio
@permissao(GET="ver_ponto", POST="configurar_ponto")
@_api
def ponto_api_hora_extra_percentuais():
    from .core import hora_extra
    quem, d = _quem(), (_corpo() if request.method == "POST" else {})
    with db.conexao() as conn:
        if request.method == "POST":
            if d.get("excluir"):
                cfg = hora_extra.excluir(conn, d.get("escopo"), d.get("chave"), quem.nome)
            else:
                cfg = hora_extra.gravar(conn, d.get("escopo"), d.get("chave"), d, quem.nome)
            _FECHAMENTO_GUARDADO.clear()
        else:
            cfg = hora_extra.ler(conn)
        ufs = sorted({o.get("uf") for o in cadastros.listar_obras(conn, so_ativas=False) if o.get("uf")})
    return _ok(**hora_extra.para_json(cfg), ufs_das_obras=ufs)


# A HORA EXTRA NEGADA NA CONFERÊNCIA (29/10/2026, core/he_negada.py, migração 019).
@bp.route("/erp/api/ponto/horas-extras/negar", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_he_negar():
    """Nega (ou, com `voltar`, volta a contar) a hora extra de pessoa-dia marcados, com o motivo."""
    from .core import he_negada
    quem, d = _quem(), _corpo()
    itens = d.get("itens") or []
    with db.conexao() as conn:
        for x in itens:
            _exigir_pessoa(conn, quem, int(x.get("colaborador_id") or 0))
        if d.get("voltar"):
            n = he_negada.voltar(conn, itens, quem.nome)
        else:
            n = he_negada.negar(conn, itens, d.get("motivo") or "", quem.nome,
                                minutos={f"{x.get('colaborador_id')}:{str(x.get('data'))[:10]}": x.get("minutos")
                                         for x in itens})
    _FECHAMENTO_GUARDADO.clear()
    logger.info("Ponto: %d hora(s) extra(s) %s por %s", n, "de volta à conta" if d.get("voltar") else "negada(s)",
                quem.nome)
    return _ok(alteradas=n)


# O FECHAMENTO DA FOLHA PARA A CONTABILIDADE (29/10/2026, core/fechamento.py): o mês anterior em planilha, o
# corrente em .ps (o inteiro) e planilha (o quebrado). A conta é guardada 2 min: quem baixa o geral e logo os dois
# .ps não espera três vezes.
_FECHAMENTO_GUARDADO: dict = {}


def _fechamento(conn, quem, d: dict) -> dict:
    import json
    import time
    from .core import fechamento
    minima = fechamento.he_minima(conn, d.get("he_minima"), quem.nome)       # a escolha da tela fica guardada
    abate = fechamento.abater_negativas(conn, d.get("abater"), quem.nome)
    esquecidas = fechamento.descontar_esquecidas(conn, d.get("descontar_esquecidas"), quem.nome)   # 01/12/2026
    todos = str(d.get("calendario_todos") or "") in ("1", "true", "True")    # o calendário geral (31/10/2026)
    # A HORA EXTRA VAI AO .ps COM O DIA CERTO (01/12/2026, o dono: "quero então o dia correto") — antes ia o total do
    # período com a data do dia 25 (decisão de 29/10/2026, agora revista). Só "por_dia": false volta ao total.
    por_dia = str(d.get("por_dia", True)).strip().lower() not in ("0", "false", "none", "")
    chave = (str(d.get("competencia") or ""), por_dia, quem.nome, minima, abate, todos, esquecidas,
             json.dumps(d.get("filtros") or {}, sort_keys=True, default=str))
    guardado = _FECHAMENTO_GUARDADO.get(chave)
    if guardado and time.time() - guardado[0] < 120 and not d.get("refazer"):
        return guardado[1]
    f = fechamento.montar(conn, quem, d.get("competencia"), d.get("filtros") or {}, por_dia=por_dia,
                          minima=minima, abate=abate, calendario_todos=todos, esquecidas=esquecidas)
    _FECHAMENTO_GUARDADO.clear()
    _FECHAMENTO_GUARDADO[chave] = (time.time(), f)
    return f


@bp.route("/erp/api/ponto/fechamento", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_fechamento():
    """O que vai para a contabilidade, para ver antes de baixar (contagens, a conferência e cada parte)."""
    from .core import relatorios
    quem, d = _quem(), _corpo()
    try:
        with db.conexao() as conn:
            f = _fechamento(conn, quem, {**d, "refazer": True})
    except relatorios.Ocupado as e:
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    return _ok(**f)


@bp.route("/erp/api/ponto/fechamento/arquivo", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
def ponto_api_fechamento_arquivo():
    """Um arquivo do fechamento: `geral` (o Excel com todas as abas), `ps_faltas`, `ps_extras`, uma parte em
    Excel, ou `zip` (os três juntos)."""
    from .core import fechamento, relatorios
    quem, d = _quem(), _corpo()
    try:
        with db.conexao() as conn:
            f = _fechamento(conn, quem, d)
            if str(d.get("arquivo") or "") == "dre":        # 30/12/2026: as ausências da DRE, só na hora de baixar
                f = {**f, "ausencias_dre": fechamento.ausencias_da_dre(conn, quem, f, d.get("filtros") or {})}
        conteudo, nome, tipo = fechamento.arquivo(f, str(d.get("arquivo") or ""))
    except relatorios.Ocupado as e:
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    except ErroDoPonto as e:
        return jsonify({"ok": False, "erro": str(e)}), 400
    logger.info("Ponto: fechamento %s baixado por %s (%s)", f["competencia"], quem.nome, nome)
    return Response(conteudo, mimetype=tipo, headers={"Content-Disposition": f'attachment; filename="{nome}"',
                                                       "Cache-Control": "no-store"})


@bp.route("/erp/api/ponto/fechamento/conferir-folha", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_fechamento_conferir_folha():
    """A folha que a contabilidade devolveu × o que mandamos (31/12/2026, o dono: "confirme que todas as faltas,
    todas as horas foram aplicadas e que os funcionários estão apropriados na obra correta"). Recebe os arquivos
    (campo `arquivos`, vários): a analítica é obrigatória; o que mandamos é opcional — o que não vier é gerado pelo
    fechamento. `formato=xlsx` devolve a planilha; sem ele, o resumo em JSON para a tela."""
    from .core import conferencia_folha as cf
    quem = _quem()
    arquivos = []
    for a in request.files.getlist("arquivos"):
        dados = a.read(LIMITE_ARQUIVO_CONFERENCIA + 1)
        if len(dados) > LIMITE_ARQUIVO_CONFERENCIA:
            raise ErroDeValidacao(f"{a.filename}: arquivo grande demais para a conferência (limite de 20 MB).")
        arquivos.append((a.filename or "arquivo", dados))
    if not arquivos:
        raise ErroDeValidacao("Mande pelo menos a folha analítica da contabilidade.")
    sep = cf.separar(arquivos)
    comp = cf.competencia_iso(sep["analitica"]) if sep["analitica"] else None
    if comp is None:
        raise ErroDeValidacao("Não achei a folha ANALÍTICA entre os arquivos (a 'Folha de Pagamento' do Fortes, "
                              ".xls) — ela é obrigatória.")
    from .core import relatorios
    try:
        enviados, origem, cadastro, ponto = _conferencia_do_sistema(quem, sep, comp)
    except relatorios.Ocupado as e:
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    r = cf.conferir(sep["analitica"], enviados, cadastro, ponto, sintetica=sep["sintetica"])
    r["origem"] = origem
    r["ignorados"] = sep["ignorados"]
    logger.info("Ponto: folha %s conferida por %s (%d divergências, %d obras divergentes)", r["competencia"],
                quem.nome, len(r["divergencias"]), sum(1 for o in r["obras"] if o["situacao"] != "bate"))
    if (request.form.get("formato") or "") == "xlsx":
        nome = f"conferencia_folha_{comp.replace('-', '')}.xlsx"
        return Response(cf.excel(r), headers={"Content-Disposition": f'attachment; filename="{nome}"',
                                              "Cache-Control": "no-store"},
                        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    return _ok(competencia=r["competencia"], pessoas_na_folha=r["pessoas_na_folha"], resumo=r["resumo"],
               divergencias=r["divergencias"], fora_da_folha=r["fora_da_folha"],
               obras=[o for o in r["obras"] if o["situacao"] != "bate"], obras_resumo=r["obras_resumo"],
               avisos=r["avisos"], origem=origem, ignorados=sep["ignorados"])


def _conferencia_do_sistema(quem, sep: dict, comp: str):
    """O lado do sistema da conferência da folha: o que faltou em arquivo, gerado pelo fechamento, e a obra de
    cada pessoa (cadastro e ponto)."""
    from .core import conferencia_folha as cf, fechamento
    with db.conexao() as conn:
        def gerar():
            f = _fechamento(conn, quem, {"competencia": comp})
            return {"ps_faltas": fechamento.arquivo_ps(f["ps_faltas"]),
                    "ps_he": fechamento.arquivo_ps_mes(f.get("ps_extras_mes") or []),
                    "dre": fechamento.excel_dre(f, {"anterior": [], "corrente": []})}
        enviados, origem = cf.enviados_de(sep, gerar)
        cadastro, ponto = cf.do_sistema(conn, quem, comp)
    return enviados, origem, cadastro, ponto


LIMITE_ARQUIVO_CONFERENCIA = 20 * 1024 * 1024


@bp.route("/erp/api/ponto/fechamento/id-fortes", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_fechamento_id_fortes():
    """Grava o código do Fortes de quem ficaria fora do .ps (30/12/2026): no cadastro do ERP e na cópia que o ponto
    lê. O fechamento guardado é esquecido, para o próximo arquivo já sair com o código."""
    from .core import fechamento
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        r = fechamento.gravar_ids_fortes(conn, quem, d.get("itens") or [])
    _FECHAMENTO_GUARDADO.clear()
    return _ok(resultados=r, gravados=sum(1 for x in r if x.get("ok")))


@bp.route("/erp/ponto/leaflet/<arquivo>")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_leaflet(arquivo: str):
    """O Leaflet (biblioteca de mapa, BSD-2, 1.9.4) guardado no próprio serviço: o
    mapa do Quadro não depende de site de fora para abrir — só as imagens do mapa
    vêm do OpenStreetMap."""
    from flask import abort, send_from_directory
    if arquivo not in ("leaflet.js", "leaflet.css"):
        abort(404)
    import os
    pasta = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "leaflet")
    resp = send_from_directory(pasta, arquivo)
    resp.headers["Cache-Control"] = "private, max-age=604800"
    return resp


@bp.route("/erp/api/ponto/quadro/mapa", methods=["POST"])
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_quadro_mapa():
    """O quadro no mapa: uma bolha por obra, do tamanho de quem bateu (21/10/2026)."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    try:
        with db.conexao() as conn:
            r = quadro.mapa(conn, quem, d.get("de"), d.get("ate"), d.get("filtros") or {})
    except quadro.Ocupado as e:
        return jsonify({"ok": False, "erro": str(e), "ocupado": True}), 503
    return _ok(**r)


@bp.route("/erp/api/ponto/quadro/incluir", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_quadro_incluir():
    """Inclui batidas para as linhas marcadas (de 40 em 40): uma batida no dia que já
    tem alguma (`acao` "batida") ou o dia inteiro pela escala no dia sem nenhuma
    ("dia"). Cada uma vira um ajuste da gestão aprovado na hora por quem pode — o
    mesmo caminho e as mesmas travas do ajuste de sempre."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    r = quadro.incluir_em_lote(quem, d.get("itens") or [], rotulo=d.get("rotulo"), hora=d.get("hora"),
                               motivo=d.get("motivo"), acao=d.get("acao") or "batida")
    logger.info("Ponto: inclusão em lote (%s) por %s — %d pedidas, %d feitas", d.get("acao") or "batida",
                quem.nome, len(r), sum(1 for x in r if x.get("ok")))
    return _ok(resultados=r, feitas=sum(1 for x in r if x.get("ok")),
               aprovadas=sum(1 for x in r if x.get("aprovado")))


@bp.route("/erp/api/ponto/quadro/faltando", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_quadro_faltando():
    """As batidas do dia e as que faltam (com o horário da escala) das pessoas e dias marcados no calendário do
    fechamento (01/12/2026) — para o quadro de "incluir as batidas que faltam". Só leitura; de 40 em 40."""
    from .core import quadro
    return _ok(itens=quadro.faltando_dos_itens(_quem(), _corpo().get("itens") or []))


@bp.route("/erp/api/ponto/quadro/incluir-escolhidas", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_quadro_incluir_escolhidas():
    """Inclui as batidas escolhidas uma a uma no quadro (01/12/2026): cada uma vira um ajuste da gestão aprovado na
    hora, com o motivo — as travas de sempre (mês fechado, horário que já tem batida, pedido repetido)."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    r = quadro.incluir_escolhidas(quem, d.get("itens") or [], motivo=d.get("motivo"))
    logger.info("Ponto: batidas escolhidas incluídas por %s — %d dias, %d com sucesso", quem.nome, len(r),
                sum(1 for x in r if x.get("ok")))
    return _ok(resultados=r, feitas=sum(1 for x in r if x.get("ok")),
               batidas=sum(int(x.get("batidas") or 0) for x in r if x.get("ok")),
               aprovadas=sum(1 for x in r if x.get("aprovado")))


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/completar", methods=["GET", "POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoa_completar(colaborador_id: int):
    """COMPLETAR O PERÍODO PELA ESCALA (13/11/2026): GET `?de=&ate=` é a prévia, dia a dia; POST `{datas, motivo}`
    inclui, nos dias confirmados, só as batidas da escala que faltam — as que existem ficam como estão."""
    from .core import quadro
    quem = _quem()
    if request.method == "GET":
        with db.conexao() as conn:
            return _ok(**quadro.previa_do_periodo(conn, quem, colaborador_id, request.args.get("de"),
                                                  request.args.get("ate")))
    d = _corpo()
    with db.conexao() as conn:                       # a pessoa fora do alcance é 404 antes de qualquer coisa
        ocorrencias.exigir_pessoa_no_alcance(conn, quem, colaborador_id)
    r = quadro.completar_periodo(quem, colaborador_id, d.get("datas") or [], motivo=d.get("motivo"), obra=d.get("obra"))
    logger.info("Ponto: período completado pela escala para %s por %s — %d dia(s), %d feito(s)",
                colaborador_id, quem.nome, len(r), sum(1 for x in r if x.get("ok")))
    return _ok(resultados=r, feitos=sum(1 for x in r if x.get("ok")),
               batidas=sum(int(x.get("batidas") or 0) for x in r if x.get("ok")))


@bp.route("/erp/api/ponto/quadro/abonar", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_quadro_abonar():
    """Abona a falta das linhas marcadas (de 40 em 40): um abono do DP por pessoa e
    dia, com o motivo — dia de chuva, obra parada, equipe liberada."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    r = quadro.abonar_em_lote(quem, d.get("itens") or [], motivo=d.get("motivo"), subtipo=d.get("subtipo") or "")
    logger.info("Ponto: abono em lote por %s — %d pedidos, %d feitos", quem.nome, len(r),
                sum(1 for x in r if x.get("ok")))
    return _ok(resultados=r, feitas=sum(1 for x in r if x.get("ok")),
               aprovadas=sum(1 for x in r if x.get("aprovado")))


@bp.route("/erp/api/ponto/quadro/compensar-horas", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_quadro_compensar_horas():
    """A compensação de horas da turma (06/11/2026): as linhas marcadas são o dia mais curto de cada um; o
    `dia_das_horas_a_mais`, o dia em que ficaram até mais tarde. Uma compensação do DP por pessoa, aprovada."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    r = quadro.compensar_horas_em_lote(quem, d.get("itens") or [], dia_das_horas_a_mais=d.get("dia_das_horas_a_mais"),
                                       motivo=d.get("motivo") or "")
    logger.info("Ponto: compensação de horas em lote por %s — %d pedidas, %d feitas", quem.nome, len(r),
                sum(1 for x in r if x.get("ok")))
    return _ok(resultados=r, feitas=sum(1 for x in r if x.get("ok")),
               aprovadas=sum(1 for x in r if x.get("aprovado")))


@bp.route("/erp/api/ponto/quadro/recesso", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_quadro_recesso():
    """O recesso em lote (22/11/2026): as pessoas marcadas folgam nos dias de folga e pagam cada um num dia de
    pagar (hora por hora). `simular` (padrão): só a prévia; `simular: false`: grava, um pedido aprovado por par."""
    from .core import quadro
    quem, d = _quem(), _corpo()
    simular = d.get("simular", True) is not False
    r = quadro.recesso_em_lote(quem, d.get("pessoas") or [], d.get("pares") or [], motivo=d.get("motivo") or "",
                               simular=simular)
    if not simular:
        logger.info("Ponto: recesso em lote por %s — %d pessoas, %d folgas lançadas, %d de fora", quem.nome,
                    len(r["pessoas"]), r["entram"], r["ficam_de_fora"])
    return _ok(**r)


@bp.route("/erp/api/ponto/vigencia", methods=["GET", "POST"])
@login_obrigatorio
@permissao(GET="ver_ponto", POST="configurar_ponto")
@_api
def ponto_api_vigencia():
    """De quando o ponto vale (17/10/2026: "desconsiderar pra todos os efeitos
    qualquer lançamento antes de 16/10/2026")."""
    from .core import vigencia
    with db.conexao() as conn:
        if request.method == "POST":
            quem = _quem()
            data = vigencia.gravar(conn, _corpo().get("inicio"), quem.nome)
            logger.info("Ponto: o ponto passa a valer a partir de %s (por %s)", data, quem.nome)
        else:
            data = vigencia.inicio(conn)
    return _ok(inicio=data.isoformat())


@bp.route("/erp/api/ponto/rosto/pessoas")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_rosto_pessoas():
    """Quem está em cada nível da conferência que se adapta (confianca.py)."""
    from .core import confianca, rosto
    with db.conexao() as conn:
        if not confianca.disponivel(conn):
            raise ErroDeValidacao("aplique as atualizações do ponto (migração 013) antes")
        d = confianca.config(rosto.ler(conn))
        lista = confianca.pessoas(conn, d)
    return _ok(pessoas=lista, resumo=confianca.resumo(lista), dinamica=d)


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/rosto")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_pessoa_rosto(colaborador_id: int):
    """Por que a pessoa está neste nível da conferência do rosto (28/10/2026): a frase e as
    últimas conferências, cada uma levando à batida (foto, validar)."""
    from .core import confianca, rosto
    quem = _quem()
    _ficha(quem, colaborador_id)                          # confere o alcance (404 fora dele)
    with db.conexao() as conn:
        if not confianca.disponivel(conn):
            raise ErroDeValidacao("aplique as atualizações do ponto (migração 013) antes")
        r = confianca.explicar(conn, colaborador_id, confianca.config(rosto.ler(conn)))
    return _ok(**r)


@bp.route("/erp/api/ponto/folha", methods=["GET", "POST"])
@login_obrigatorio
@permissao(GET="ver_ponto", POST="configurar_ponto")
@_api
def ponto_api_folha():
    """A chave da base mista (21/10/2026): a folha do Análise de SPs passa a ler o
    ponto daqui do início do ponto em diante (`core/para_folha.py`)."""
    from .core import para_folha
    with db.conexao() as conn:
        if request.method == "POST":
            quem = _quem()
            ligado = para_folha.ligar(conn, bool(_corpo().get("ligado")), quem.nome)
            logger.info("Ponto: a folha do Análise de SPs %s o ponto eletrônico (por %s)",
                        "passa a ler" if ligado else "deixa de ler", quem.nome)
        return _ok(ligado=para_folha.ligado(conn), desde=para_folha.corte(conn).isoformat())


@bp.route("/erp/api/ponto/rosto/testar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_rosto_testar():
    """Testa o acesso à AWS região por região e diz o que fazer (17/10/2026)."""
    from .core import rosto
    with db.conexao() as conn:
        r = rosto.testar_aws(conn)
    return _ok(**r)


@bp.route("/erp/api/ponto/rosto/rodar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_rosto_rodar():
    """Uma rodada agora (normalmente roda sozinha a cada 10 minutos)."""
    from .core import rosto
    with db.conexao() as conn:
        feito = rosto.conferir(conn)
    return _ok(rodada=feito)


@bp.route("/erp/api/ponto/quem-valida")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_quem_valida():
    with db.conexao() as conn:
        r = validacao.para_tela(conn)
    return _ok(**r)


@bp.route("/erp/api/ponto/quem-valida", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_quem_valida_gravar():
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        r = validacao.gravar(conn, d.get("regra") or {}, quem.nome)
        tela = validacao.para_tela(conn)
    return _ok(pedidos_realinhados=r["pedidos_realinhados"], **tela)


@bp.route("/erp/api/ponto/marcacoes/<int:marcacao_id>/foto")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_api_foto(marcacao_id: int):
    quem = _quem()
    with db.conexao() as conn:
        m = db.um(conn, "SELECT obra_id, foto_id FROM ponto.marcacoes WHERE id = :id", id=marcacao_id)
        if not m or not m["foto_id"] or not quem.alcanca_obra(m["obra_id"]):
            return jsonify({"ok": False, "erro": "não encontrado"}), 404
        try:
            dados, mime = fotos.baixar(conn, m["foto_id"])
        except LookupError:
            return jsonify({"ok": False, "erro": "foto não disponível"}), 404
    return Response(dados, mimetype=mime, headers={"Cache-Control": "private, max-age=3600"})


@bp.route("/erp/api/ponto/marcacoes/<int:marcacao_id>/miniatura")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_api_miniatura(marcacao_id: int):
    """A foto pequena, para o mosaico. A foto de uma batida nunca muda: o
    navegador pode guardar por um dia."""
    quem = _quem()
    with db.conexao() as conn:
        m = db.um(conn, "SELECT obra_id, foto_id FROM ponto.marcacoes WHERE id = :id", id=marcacao_id)
        if not m or not m["foto_id"] or not quem.alcanca_obra(m["obra_id"]):
            return jsonify({"ok": False, "erro": "não encontrado"}), 404
        try:
            dados = fotos.miniatura(conn, m["foto_id"])
        except Exception:  # noqa: BLE001 — expurgada, Drive fora do ar
            return jsonify({"ok": False, "erro": "foto não disponível"}), 404
    return Response(dados, mimetype="image/jpeg", headers={"Cache-Control": "private, max-age=86400"})


@bp.route("/erp/api/ponto/rondas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_rondas():
    """Os turnos dos vigias que começaram no dia (a noite do dia para o dia
    seguinte), com a entrada, a saída e as rondas surpresa — recortado pelas obras
    de quem consulta."""
    from .core import rondas
    quem = _quem()
    try:
        dia = dt.date.fromisoformat(request.args.get("dia") or "")
    except ValueError:
        dia = horario.hoje() - dt.timedelta(days=1)
    with db.conexao() as conn:
        if not rondas.disponivel(conn):
            return _ok(dia=dia.isoformat(), turnos=[], disponivel=False)
        turnos = rondas.da_noite(conn, dia, quem.obras)
        vigias = db.um(conn, "SELECT count(*) AS n FROM ponto.colaborador_config WHERE faz_ronda")["n"]
    return _ok(dia=dia.isoformat(), turnos=turnos, disponivel=True, vigias=int(vigias),
               prazo_min=rondas.PRAZO_MIN, por_turno=rondas.QUANTAS)


@bp.route("/erp/api/ponto/rondas/<int:ronda_id>/foto")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_api_ronda_foto(ronda_id: int):
    quem = _quem()
    with db.conexao() as conn:
        r = db.um(conn, "SELECT obra_id, foto_id FROM ponto.rondas WHERE id = :id", id=ronda_id)
        if not r or not r["foto_id"] or not quem.alcanca_obra(r["obra_id"]):
            return jsonify({"ok": False, "erro": "não encontrado"}), 404
        try:
            dados = fotos.miniatura(conn, r["foto_id"])
        except Exception:  # noqa: BLE001 — Drive fora do ar
            return jsonify({"ok": False, "erro": "foto não disponível"}), 404
    return Response(dados, mimetype="image/jpeg", headers={"Cache-Control": "private, max-age=86400"})


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/foto-cadastral")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_api_foto_cadastral(colaborador_id: int):
    quem = _quem()
    with db.conexao() as conn:
        try:
            _exigir_pessoa(conn, quem, colaborador_id)
            dados = mosaico.foto_cadastral(conn, colaborador_id)
        except (NaoEncontrado, LookupError):
            return jsonify({"ok": False, "erro": "não encontrado"}), 404
        except Exception:  # noqa: BLE001
            return jsonify({"ok": False, "erro": "foto não disponível"}), 404
    # sem guardar no navegador: trocada a foto de cadastro, a tela já mostra a nova
    return Response(dados, mimetype="image/jpeg", headers={"Cache-Control": "private, no-cache"})


@bp.route("/erp/api/ponto/fotos-cadastro")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_fotos_cadastro():
    """As fotos de cadastro para regularizar (26/10/2026): a de cada pessoa ao lado das
    últimas fotos das batidas, e quem provavelmente está com a foto errada."""
    from .core import fotos_cadastro
    quem = _quem()
    with db.conexao() as conn:
        pessoas = cadastros.listar_colaboradores(conn, so_ativos=True)
        if quem.obras is not None:
            alcance = set(quem.obras)
            pessoas = [p for p in pessoas if p.get("obra_id") in alcance
                       or any(o["id"] in alcance for o in p["obras_adicionais"])]
        busca = str(request.args.get("busca") or "").strip().lower()
        if busca:
            pessoas = [p for p in pessoas if busca in (p["nome"] or "").lower()
                       or (busca.isdigit() and busca in (p.get("cpf") or ""))]
        return _ok(**fotos_cadastro.listar(conn, pessoas, request.args.get("filtro") or "SUSPEITA"))


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/foto-cadastral/tirar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_tirar_foto_cadastral(colaborador_id: int):
    """Tira a foto de cadastro errada: a próxima foto boa da pessoa vira a nova."""
    from .core import fotos_cadastro
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        fotos_cadastro.tirar(conn, colaborador_id)
    logger.info("Ponto: foto de cadastro da pessoa %s retirada por %s", colaborador_id, quem.nome)
    return _ok()


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/foto-cadastral/enviar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_enviar_foto_cadastral(colaborador_id: int):
    """Uma foto NOVA de cadastro, enviada pela gestão (28/10/2026, o dono: "poder alterar a foto de
    cadastro"): a tirada pelo RH, de frente. Vai para o Drive como as fotos das batidas."""
    from .core import fotos
    quem, d = _quem(), _corpo()
    foto = fotos.preparar(d.get("foto_base64") or "")
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        agora = horario.agora()
        foto_id = fotos.guardar(conn, foto, nome=f"{horario.para_local(agora):%Y-%m-%d_%H%M%S}_colab{colaborador_id}_cadastro.jpg",
                                momento=agora, subir=False)
        db.executar(conn, """
            INSERT INTO ponto.colaborador_config (colaborador_id, foto_cadastral_id) VALUES (:c, :f)
            ON CONFLICT (colaborador_id) DO UPDATE SET foto_cadastral_id = :f, atualizado_em = now()
        """, c=colaborador_id, f=foto_id)
    fotos.disparar_envio()
    logger.info("Ponto: foto de cadastro da pessoa %s enviada por %s (foto %s)", colaborador_id, quem.nome, foto_id)
    return _ok(foto_id=foto_id)


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/foto-cadastral", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_definir_foto_cadastral(colaborador_id: int):
    """"Usar como foto de cadastro": a foto de uma batida da própria pessoa vira
    a referência do mosaico."""
    quem, d = _quem(), _corpo()
    try:
        marcacao_id = int(d.get("marcacao_id"))
    except (TypeError, ValueError):
        raise ErroDeValidacao("diga de qual batida é a foto", campo="marcacao_id")
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        mosaico.definir_foto_cadastral(conn, colaborador_id, marcacao_id)
    logger.info("Ponto: foto de cadastro da pessoa %s definida por %s (batida %s)",
                colaborador_id, quem.nome, marcacao_id)
    return _ok()


# ---------------------------------------------------------------------------
# Mosaico de fotos
# ---------------------------------------------------------------------------
def _obra_no_alcance(conn, quem: Quem, referencia) -> dict:
    o = cadastros.resolver_obra(conn, referencia)
    if not o or not quem.alcanca_obra(o["id"]):
        raise NaoEncontrado("obra não encontrada")
    return o


def _data(valor, padrao: dt.date) -> dt.date:
    if not valor:
        return padrao
    try:
        return dt.date.fromisoformat(str(valor))
    except ValueError as e:
        raise ErroDeValidacao("data ilegível (AAAA-MM-DD)", campo="data") from e


@bp.route("/erp/api/ponto/mosaico")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_mosaico():
    quem = _quem()
    with db.conexao() as conn:
        o = _obra_no_alcance(conn, quem, request.args.get("obra"))
        r = mosaico.montar(conn, int(o["id"]), _data(request.args.get("data"),
                                                     horario.hoje() - dt.timedelta(days=1)))
    r["pode_conferir"] = bool(quem.supervisor)
    return _ok(**r)


@bp.route("/erp/api/ponto/mosaico/pendentes")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_mosaico_pendentes():
    quem = _quem()
    with db.conexao() as conn:
        lista = mosaico.pendentes(conn, quem.obras)
    return _ok(pendentes=lista)


@bp.route("/erp/api/ponto/mosaico/conferir", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_mosaico_conferir():
    """Confirma o dia. Foto marcada como suspeita manda a batida para análise."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        o = _obra_no_alcance(conn, quem, d.get("obra"))
        r = mosaico.conferir(conn, int(o["id"]), _data(d.get("data"), horario.hoje()),
                             usuario_id=quem.usuario_id, usuario_nome=quem.nome,
                             nota=d.get("nota", ""), suspeitas=d.get("suspeitas") or [])
    return _ok(**r)


@bp.route("/erp/api/ponto/mosaico/obras")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_mosaico_obras():
    """Quais obras têm o mosaico obrigatório, e quem pode ser o responsável:
    os usuários do ERP que tratam o ponto (são eles que conseguem confirmar)."""
    from app.apps.erp.core.auth.permissoes import pode_com_banco
    from app.apps.erp.db.models.cadastros import Usuario
    with db.conexao() as conn:
        obras = mosaico.configuracao_das_obras(conn)
    candidatos = []
    with R.get_session() as s:
        for u in s.query(Usuario).filter(Usuario.ativo.is_(True)).order_by(Usuario.nome).all():
            try:
                pode_conferir = pode_com_banco(s, u, "tratar_ponto")
            except Exception:  # noqa: BLE001 — perfil mal configurado não derruba a tela
                pode_conferir = False
            candidatos.append({"id": u.id, "nome": u.nome, "pode_conferir": pode_conferir,
                               "tem_telefone": bool(envios.telefone_valido(u.telefone))})
    return _ok(obras=obras, usuarios=candidatos)


@bp.route("/erp/api/ponto/mosaico/obras/<int:obra_id>", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_mosaico_obra_gravar(obra_id: int):
    d = _corpo()
    with db.conexao() as conn:
        if not cadastros.obra_por_id(conn, obra_id):
            raise NaoEncontrado("obra não encontrada")
        resp = d.get("responsavel_id")
        c = mosaico.configurar_obra(conn, obra_id, obrigatorio=bool(d.get("obrigatorio")),
                                    responsavel_id=(int(resp) if resp not in (None, "", 0, "0") else None))
    return _ok(obra=c)


@bp.route("/erp/api/ponto/cercas")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_cercas():
    """A cerca de cada obra: coordenada (do cadastro do ERP), raio e o que
    fazer fora dela. Mostra quantas batidas a cerca barrou na última semana."""
    from .core import marcacoes as marc
    with db.conexao() as conn:
        obras = cadastros.listar_obras(conn, so_ativas=True)
        tem_modo = db.tem_coluna(conn, "obra_config", "fora_da_cerca")
        tem_duas = db.tem_coluna(conn, "obra_config", "intervalo_pre_assinalado")
        so_duas = ({int(l["obra_id"]) for l in db.todos(
            conn, "SELECT obra_id FROM ponto.obra_config WHERE intervalo_pre_assinalado")} if tem_duas else set())
        barradas = {r["obra"]: int(r["n"]) for r in db.todos(conn, """
            SELECT obra_informada AS obra, count(*) AS n FROM ponto.recusas
             WHERE (motivo LIKE 'fora da área da obra%' OR motivo LIKE 'localização desligada%')
               AND criado_em > now() - interval '7 days'
             GROUP BY obra_informada""")}
        saida = []
        for o in obras:
            j = cadastros.obra_para_json(o)
            j["tem_coordenada"] = j["latitude"] is not None and j["longitude"] is not None
            j["fora_da_cerca"] = marc.modo_fora_da_cerca(conn, int(o["id"])) if tem_modo else "ANALISAR"
            j["barradas_7_dias"] = barradas.get(o["codigo"], 0)
            j["so_entrada_e_saida"] = int(o["id"]) in so_duas
            saida.append(j)
        from .core import base_obras
        base_planilha = base_obras.usando(conn)
    return _ok(obras=saida, modo_disponivel=tem_modo, base_planilha=base_planilha, batidas_disponivel=tem_duas)


@bp.route("/erp/api/ponto/cercas/<int:obra_id>", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_cerca_gravar(obra_id: int):
    """Raio da cerca (20 m a 5 km) e o que fazer fora dela: BLOQUEAR (o padrão)
    ou ANALISAR (aceita e manda para conferência — obra espalhada, estrada)."""
    from .core import marcacoes as marc
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        if not cadastros.obra_por_id(conn, obra_id):
            raise NaoEncontrado("obra não encontrada")
        raio = d.get("raio_metros")
        if raio not in (None, ""):
            try:
                raio = int(raio)
            except (TypeError, ValueError):
                raise ErroDeValidacao("raio em metros, só números", campo="raio_metros")
        else:
            raio = None
        cadastros.gravar_config_obra(conn, obra_id, raio_metros=raio)
        if "fora_da_cerca" in d:
            modo = str(d.get("fora_da_cerca") or "").upper()
            if modo not in marc.MODOS_FORA_DA_CERCA:
                raise ErroDeValidacao("use BLOQUEAR ou ANALISAR", campo="fora_da_cerca")
            if not db.tem_coluna(conn, "obra_config", "fora_da_cerca"):
                raise ErroDeValidacao("aplique as atualizações do ponto antes de mudar isto")
            db.executar(conn, "UPDATE ponto.obra_config SET fora_da_cerca = :m, atualizado_em = now() "
                              "WHERE obra_id = :o", m=modo, o=obra_id)
        if "so_entrada_e_saida" in d:
            # Só entrada e saída — o intervalo pré-assinalado (migração 009, 09/10/2026).
            if not db.tem_coluna(conn, "obra_config", "intervalo_pre_assinalado"):
                raise ErroDeValidacao("aplique as atualizações do ponto (migração 009) antes de mudar isto")
            db.executar(conn, "UPDATE ponto.obra_config SET intervalo_pre_assinalado = :v, atualizado_em = now() "
                              "WHERE obra_id = :o", v=bool(d.get("so_entrada_e_saida")), o=obra_id)
        logger.info("Ponto: cerca da obra %s ajustada por %s (raio %s, fora: %s, só entrada e saída: %s)",
                    obra_id, quem.nome, raio, d.get("fora_da_cerca"), d.get("so_entrada_e_saida"))
        o = cadastros.obra_por_id(conn, obra_id)
        j = cadastros.obra_para_json(o)
        j["fora_da_cerca"] = marc.modo_fora_da_cerca(conn, obra_id)
        j["tem_coordenada"] = j["latitude"] is not None and j["longitude"] is not None
        j["so_entrada_e_saida"] = bool(db.tem_coluna(conn, "obra_config", "intervalo_pre_assinalado") and db.um(
            conn, "SELECT 1 FROM ponto.obra_config WHERE obra_id = :o AND intervalo_pre_assinalado", o=obra_id))
    return _ok(obra=j)


@bp.route("/erp/api/ponto/envios")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_envios():
    """A fila de mensagens: o ritmo, o que saiu e o que espera."""
    with db.conexao() as conn:
        r = envios.resumo(conn)
        ultimos = db.todos(conn, """
            SELECT e.id, e.tipo, e.motivo, e.status, e.agendado_para, e.enviado_em, e.tentativas,
                   e.resultado, e.telefone, c.nome AS colaborador
              FROM ponto.envios e LEFT JOIN public.colaboradores c ON c.id = e.colaborador_id
             ORDER BY e.id DESC LIMIT 60""")
    for e in ultimos:
        e["telefone"] = "***" + (e["telefone"] or "")[-4:]
        e["agendado_para"] = horario.texto(e["agendado_para"])
        e["enviado_em"] = horario.texto(e["enviado_em"])
    return _ok(**r, envios=ultimos)


@bp.route("/erp/api/ponto/ocorrencias")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_ocorrencias():
    quem = _quem()
    with db.conexao() as conn:
        lista = ocorrencias.listar(conn, quem, status=request.args.get("status") or None,
                                   colaborador_id=request.args.get("colaborador_id", type=int))
    return _ok(ocorrencias=lista)


@bp.route("/erp/api/ponto/ocorrencias", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_criar_ocorrencia():
    """Ajuste de batida, compensação, folga — e, desde 06/10/2026, atestado e
    licença com o documento — registrados pelo responsável da obra; quem valida
    é a regra de "Quem valida o quê" (atestado: sempre o DP)."""
    quem, d = _quem(), _corpo()
    if str(d.get("tipo") or "").upper() not in ("AJUSTE_BATIDA", "COMPENSACAO", "COMPENSACAO_HORAS", "PERMUTA", "FOLGA_BANCO",
                                                "ATESTADO", "LICENCA", "DECLARACAO", "ABONO"):
        raise ErroDeValidacao("férias e afastamento são lançados pelo DP", campo="tipo")
    with db.conexao() as conn:
        o = ocorrencias.criar(conn, quem, d, origem="GESTAO")
    return _ok(ocorrencia=o), 201


@bp.route("/erp/api/ponto/afastamentos", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_criar_afastamento():
    """Atestado, licença, férias, afastamento e abono — registrados pelo DP."""
    quem, d = _quem(), _corpo()
    # a folga do banco também (30/11/2026): o DP lança direto, já aprovada — só para quem tem banco (ocorrencias)
    if str(d.get("tipo") or "").upper() not in ("ATESTADO", "LICENCA", "FERIAS", "AFASTAMENTO", "ABONO", "DECLARACAO",
                                                "FOLGA_BANCO"):
        raise ErroDeValidacao("tipo de afastamento desconhecido", campo="tipo")
    with db.conexao() as conn:
        o = ocorrencias.criar(conn, quem, d, origem="GESTAO")
    return _ok(ocorrencia=o), 201


def _acordar_a_fila_se_avisou(o: dict) -> None:
    """A negativa com WhatsApp entrou na fila: acorda quem envia, já com a transação fechada."""
    if (o.get("aviso_da_negativa") or {}).get("whatsapp"):
        from .core import envios, negativas
        envios.enviar_depois(negativas.ESPERA_PARA_JUNTAR_S + 5)     # a mensagem espera 1 min para juntar o dia


@bp.route("/erp/api/ponto/ocorrencias/<int:ocorrencia_id>/etapa-supervisor", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_decidir_supervisor(ocorrencia_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        atual = ocorrencias.obter(conn, ocorrencia_id, quem)
        if atual["etapa_atual"] != ocorrencias.SUPERVISOR:
            raise ErroDeValidacao("este pedido não está na etapa do supervisor", campo="etapa")
        o = ocorrencias.decidir(conn, ocorrencia_id, quem, aprovar=bool(d.get("aprovar")),
                                motivo=d.get("motivo", ""), abono=d.get("abono"),
                                avisar=d.get("avisar", True) is not False)
    _acordar_a_fila_se_avisou(o)
    return _ok(ocorrencia=o)


@bp.route("/erp/api/ponto/afastamentos/<int:ocorrencia_id>/etapa-dp", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_decidir_dp(ocorrencia_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        atual = ocorrencias.obter(conn, ocorrencia_id, quem)
        if atual["etapa_atual"] != ocorrencias.DP:
            raise ErroDeValidacao("este pedido não está na etapa do DP", campo="etapa")
        o = ocorrencias.decidir(conn, ocorrencia_id, quem, aprovar=bool(d.get("aprovar")),
                                motivo=d.get("motivo", ""), abono=d.get("abono"),
                                avisar=d.get("avisar", True) is not False)
    _acordar_a_fila_se_avisou(o)
    return _ok(ocorrencia=o)


@bp.route("/erp/api/ponto/ocorrencias/<int:ocorrencia_id>/cancelar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_cancelar_ocorrencia(ocorrencia_id: int):
    quem = _quem()
    with db.conexao() as conn:
        o = ocorrencias.cancelar(conn, ocorrencia_id, quem)
    return _ok(ocorrencia=o)


@bp.route("/erp/api/ponto/assinaturas-central")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_assinaturas_central():
    """O que falta assinar, o que espera o DP validar e o que foi — as três fontes juntas (23/11/2026)."""
    from .core import central_assinaturas
    quem = _quem()
    with db.conexao() as conn:
        r = central_assinaturas.painel(conn, quem, request.args.get("competencia") or None)
    return _ok(**r)


@bp.route("/erp/api/ponto/assinaturas-central/documentos/<int:termo_id>/validar", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_assinaturas_validar(termo_id: int):
    """O DP aceita o papel (ou a recusa com testemunhas) — ou devolve para a obra, com o porquê."""
    from .core import central_assinaturas
    d = _corpo()
    return _ok(**central_assinaturas.validar(_quem(), termo_id, aceitar=d.get("aceitar") is not False,
                                             motivo=d.get("motivo") or ""))


@bp.route("/erp/api/ponto/assinaturas-central/documentos/<int:termo_id>/cancelar", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_assinaturas_cancelar(termo_id: int):
    from .core import central_assinaturas
    central_assinaturas.cancelar(_quem(), termo_id, _corpo().get("motivo") or "")
    return _ok()


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/assinaturas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_assinaturas_da_pessoa(colaborador_id: int):
    """A ficha: o que a pessoa assinou (com o documento) e o que falta (23/11/2026)."""
    from .core import central_assinaturas
    quem = _quem()
    with db.conexao() as conn:
        ocorrencias.exigir_pessoa_no_alcance(conn, quem, colaborador_id)
        r = central_assinaturas.da_pessoa(conn, colaborador_id)
    return _ok(**r)


@bp.route("/erp/api/ponto/ocorrencias/<int:ocorrencia_id>/cancelar-compensacao", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_cancelar_compensacao(ocorrencia_id: int):
    """O DP cancela uma compensação já aprovada (23/11/2026); o termo aberto dela cai junto."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        o = ocorrencias.cancelar_compensacao(conn, ocorrencia_id, quem, d.get("motivo") or "")
    return _ok(ocorrencia=o)


@bp.route("/erp/api/ponto/afastamentos/<int:ocorrencia_id>/ler", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_ler_atestado(ocorrencia_id: int):
    """A IA lê o atestado e preenche; o DP confere antes de aprovar."""
    quem = _quem()
    R._exigir_saldo_de_ia()
    with db.conexao() as conn:
        ocorrencias.obter(conn, ocorrencia_id, quem)
        leitura = leitura_atestado.ler(conn, ocorrencia_id)
        pedido = ocorrencias.obter(conn, ocorrencia_id, quem)
    return _ok(leitura=leitura, confronto=leitura_atestado.confronto(leitura, pedido))


@bp.route("/erp/api/ponto/afastamentos/<int:ocorrencia_id>/corrigir", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_corrigir_afastamento(ocorrencia_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        o = ocorrencias.corrigir_leitura(conn, ocorrencia_id, quem, d)
    return _ok(ocorrencia=o)


@bp.route("/erp/api/ponto/afastamentos/documento/<int:documento_id>")
@login_obrigatorio
@permissao("aprovar_afastamento")
def ponto_api_documento_sigiloso(documento_id: int):
    """O papel do atestado — só para quem aprova afastamento (o DP)."""
    return _servir_documento(documento_id, sigiloso_permitido=True)


@bp.route("/erp/api/ponto/documentos/<int:documento_id>")
@login_obrigatorio
@permissao("ver_ponto")
def ponto_api_documento(documento_id: int):
    """Documento que NÃO é de saúde (acordo de banco, declaração)."""
    return _servir_documento(documento_id, sigiloso_permitido=False)


def _servir_documento(documento_id: int, *, sigiloso_permitido: bool):
    quem = _quem()
    with db.conexao() as conn:
        f = documentos.ficha(conn, documento_id)
        dono = db.um(conn, """
            SELECT colaborador_id FROM ponto.ocorrencias WHERE documento_id = :d
            UNION SELECT colaborador_id FROM ponto.colaborador_config WHERE acordo_documento_id = :d
            LIMIT 1""", d=documento_id)
        if not dono and db.tem_coluna(conn, "espelho_assinaturas", "documento_id"):
            # a folha assinada na tela (06/11/2026)
            dono = db.um(conn, "SELECT colaborador_id FROM ponto.espelho_assinaturas WHERE documento_id = :d LIMIT 1",
                         d=documento_id)
        if not dono and db.tem_coluna(conn, "termo_aceites", "documento_id"):
            # o termo do ponto assinado (07/11/2026)
            dono = db.um(conn, "SELECT colaborador_id FROM ponto.termo_aceites WHERE documento_id = :d LIMIT 1",
                         d=documento_id)
        if (not f or not dono or (f["sigiloso"] and not sigiloso_permitido)
                or not ocorrencias.pessoa_no_alcance(conn, quem, dono["colaborador_id"])):
            return jsonify({"ok": False, "erro": "não encontrado"}), 404
        try:
            dados, mime, nome = documentos.baixar(conn, documento_id)
        except Exception:  # noqa: BLE001
            logger.exception("Ponto: documento %s não abriu", documento_id)
            return jsonify({"ok": False, "erro": "o Drive não respondeu; tente de novo"}), 503
    # Abrir na janela, não baixar (26/10/2026, o dono: "os atestados abrem, eles baixam"):
    # o tipo vem do próprio arquivo quando o gravado é genérico, e o nome vai em ASCII
    # (um acento no nome derrubava o cabeçalho) com a versão UTF-8 ao lado.
    mime = _tipo_do_arquivo(dados, mime)
    from urllib.parse import quote
    ascii_ = "".join(ch if 32 <= ord(ch) < 127 and ch not in '"\\' else "_" for ch in (nome or "documento"))
    return Response(dados, mimetype=mime,
                    headers={"Content-Disposition": f"inline; filename=\"{ascii_}\"; filename*=UTF-8''{quote(nome or 'documento')}",
                             "Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"})


def _tipo_do_arquivo(dados: bytes, gravado: Optional[str]) -> str:
    """PURA. O tipo pelo começo do arquivo (PDF, JPEG, PNG, WEBP); senão, o gravado."""
    if dados[:5] == b"%PDF-":
        return "application/pdf"
    if dados[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if dados[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if dados[:4] == b"RIFF" and dados[8:12] == b"WEBP":
        return "image/webp"
    return gravado or "application/octet-stream"


# ---------------------------------------------------------------------------
# Banco de horas
# ---------------------------------------------------------------------------
@bp.route("/erp/api/ponto/banco")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_banco_lista():
    quem = _quem()
    with db.conexao() as conn:
        pessoas = [p for p in cadastros.listar_colaboradores(conn, so_ativos=True)
                   if p.get("regime_banco") not in (None, "SEM_BANCO")
                   and ocorrencias.pessoa_no_alcance(conn, quem, p["id"])]
        linhas = []
        for p in pessoas:
            s = banco.saldo(conn, p["id"])
            linhas.append({"colaborador_id": p["id"], "nome": p["nome"], "obra": p.get("obra_codigo"),
                           "regime": s["regime_rotulo"], "saldo": s["saldo"],
                           "vence_logo": [v for v in s["vencimentos"]
                                          if (dt.date.fromisoformat(v["vence_em"]) - horario.hoje()).days <= 30],
                           "aviso": s.get("aviso"), "acordo_pendente": s.get("acordo_pendente", False)})
    return _ok(pessoas=linhas)


@bp.route("/erp/api/ponto/banco/<int:colaborador_id>")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_banco(colaborador_id: int):
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        s = banco.saldo(conn, colaborador_id)
    return _ok(**s)


@bp.route("/erp/api/ponto/banco/<int:colaborador_id>/lancamentos", methods=["POST"])
@login_obrigatorio
@permissao("aprovar_afastamento")
@_api
def ponto_api_banco_lancar(colaborador_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        try:
            horas = float(str(d.get("horas") or "0").replace(",", "."))
        except ValueError as e:
            raise ErroDeValidacao("horas ilegíveis (ex.: 1,5 ou -2)", campo="horas") from e
        l = banco.lancar(conn, colaborador_id, data=d.get("data") or horario.hoje().isoformat(),
                         minutos=round(horas * 60), tipo=d.get("tipo"), descricao=d.get("descricao", ""),
                         usuario_id=quem.usuario_id, usuario_nome=quem.nome)
    return _ok(lancamento={**l, "data": l["data"].isoformat(), "criado_em": horario.texto(l["criado_em"])})


# ---------------------------------------------------------------------------
# Alertas
# ---------------------------------------------------------------------------
@bp.route("/erp/api/ponto/alertas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_alertas():
    """A lista paginada (10/11/2026): situação, gravidade, tipo, obra, pessoa e período (o DIA do alerta), e as
    contagens de tipo e obra para os filtros da barra."""
    quem = _quem()

    def _data(nome):
        v = (request.args.get(nome) or "").strip()
        if not v:
            return None
        try:
            return dt.date.fromisoformat(v[:10])
        except ValueError:
            raise ErroDeValidacao(f"data inválida: {v}", campo=nome)

    def _inteiro(nome, padrao=None):
        v = (request.args.get(nome) or "").strip()
        return int(v) if v.isdigit() else padrao

    de, ate = _data("de"), _data("ate")
    if de and ate and de > ate:
        de, ate = ate, de
    with db.conexao() as conn:
        r = alertas.pagina(conn, obras=quem.obras, situacao=request.args.get("situacao", "ABERTO") or None,
                           gravidade=request.args.get("gravidade") or None, codigo=request.args.get("tipo") or None,
                           obra_id=_inteiro("obra"), de=de, ate=ate, busca=request.args.get("busca") or None,
                           pagina=_inteiro("pagina", 1), por_pagina=_inteiro("por_pagina", 100),
                           ordem=(request.args.get("ordem") or "RECENTES").upper())
    return _ok(rotulos=alertas.ROTULO, **r)


@bp.route("/erp/api/ponto/alertas/gerar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_alertas_gerar():
    with db.conexao() as conn:
        r = alertas.gerar(conn)
    return _ok(**r)


@bp.route("/erp/api/ponto/alertas/<int:alerta_id>/tratar", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_alerta_tratar(alerta_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        a = alertas.tratar(conn, alerta_id, situacao=d.get("situacao"), nota=d.get("nota", ""),
                           por=quem.nome, obras=quem.obras)
    return _ok(alerta={"id": a["id"], "situacao": a["situacao"]})


@bp.route("/erp/api/ponto/alertas/tratar-varios", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_alertas_tratar_varios():
    """Os alertas marcados, de uma vez: resolvidos, dispensados (com a nota) ou reabertos."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        r = alertas.tratar_varios(conn, d.get("ids") or [], situacao=d.get("situacao"), nota=d.get("nota", ""),
                                  por=quem.nome, obras=quem.obras)
    logger.info("Ponto: %d alerta(s) %s de uma vez por %s", r["feitos"], str(d.get("situacao") or "").lower(), quem.nome)
    return _ok(**r)


# ---------------------------------------------------------------------------
# Os arquivos da fiscalização — AFD e AEJ (Portaria 671, 06/11/2026: core/arquivos_fiscais.py)
# ---------------------------------------------------------------------------
@bp.route("/erp/api/ponto/arquivos-fiscais", methods=["GET", "POST"])
@login_obrigatorio
@permissao(GET="fechar_competencia", POST="configurar_ponto")
@_api
def ponto_api_arquivos_fiscais():
    """Os dados do programa (o registro no INPI e o desenvolvedor) e as empresas com batida."""
    from .core import arquivos_fiscais as af
    with db.conexao() as conn:
        if request.method == "POST":
            cfg = af.gravar_configuracao(conn, _corpo(), _quem().nome)
        else:
            cfg = af.configuracao(conn)
        return _ok(configuracao=cfg, empresas=[{**e, "obras": int(e["obras"])} for e in af.empresas(conn)])


@bp.route("/erp/api/ponto/arquivos-fiscais/<tipo>")
@login_obrigatorio
@permissao("fechar_competencia")
@_api
def ponto_api_arquivo_fiscal(tipo: str):
    """O AFD ou o AEJ de uma empresa num período, para baixar."""
    from .core import arquivos_fiscais as af
    if tipo not in ("afd", "aej"):
        raise NaoEncontrado("arquivo desconhecido")
    a = request.args
    with db.conexao() as conn:
        nome, conteudo = (af.afd if tipo == "afd" else af.aej)(conn, a.get("empresa_id", type=int) or 0,
                                                               a.get("de"), a.get("ate"))
    logger.info("Ponto: %s gerado por %s (%s, %s a %s, %d bytes)", tipo.upper(), _quem().nome,
                a.get("empresa_id"), a.get("de"), a.get("ate"), len(conteudo))
    return Response(conteudo, mimetype="text/plain; charset=iso-8859-1",
                    headers={"Content-Disposition": f'attachment; filename="{nome}"'})


@bp.route("/erp/api/ponto/resumo")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_resumo():
    quem = _quem()
    with db.conexao() as conn:
        texto = alertas.resumo_do_dia(conn, obras=quem.obras)
    return _ok(texto=texto)


@bp.route("/erp/api/ponto/resumo/enviar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_resumo_enviar():
    with db.conexao() as conn:
        r = rotina.enviar_resumo(conn, forcar=True)
    return _ok(**r)


# ---------------------------------------------------------------------------
# Configuração: escalas, feriados, competências, aparelhos, parâmetros
# ---------------------------------------------------------------------------
def _escala_json(e: dict) -> dict:
    return {"id": e["id"], "nome": e["nome"], "tipo": e["tipo"], "semana": e["semana"],
            "ciclo_entrada": e["ciclo_entrada"], "ciclo_saida": e["ciclo_saida"],
            "descricao": e["descricao"], "ativo": e["ativo"],
            "horas_semanais": e.get("horas_semanais", escalas.horas_semanais(e)),
            "pessoas": e.get("pessoas")}


@bp.route("/erp/api/ponto/escalas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_escalas():
    with db.conexao() as conn:
        lista = escalas.listar(conn)
        padrao = escalas.escala_padrao(conn)
    return _ok(escalas=[_escala_json(e) for e in lista], padrao_id=(padrao or {}).get("id"))


@bp.route("/erp/api/ponto/escalas/padrao", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_escala_padrao():
    """A escala de quem ainda não tem escala própria — sem ela não há falta."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        e = escalas.gravar_padrao(conn, d.get("escala_id"), quem.nome)
    logger.info("Ponto: escala padrão da empresa = %s (%s)", (e or {}).get("nome"), quem.nome)
    return _ok(padrao_id=(e or {}).get("id"))


@bp.route("/erp/api/ponto/escalas/pessoas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_escalas_das_pessoas():
    """Quem está em cada escala (26/10/2026): a escala própria de hoje de cada pessoa
    ativa — sem ela, a pessoa segue a escala padrão da empresa."""
    quem = _quem()
    with db.conexao() as conn:
        pessoas = cadastros.listar_colaboradores(conn, so_ativos=True)
        if quem.obras is not None:
            alcance = set(quem.obras)
            pessoas = [p for p in pessoas if p.get("obra_id") in alcance
                       or any(o["id"] in alcance for o in p["obras_adicionais"])]
        lista = escalas.pessoas_e_escalas(conn, pessoas, horario.hoje())
        padrao = escalas.escala_padrao(conn)
        from .core import vigencia
        inicio = vigencia.inicio(conn)
    return _ok(pessoas=lista, padrao=({"id": int(padrao["id"]), "nome": padrao["nome"]} if padrao else None),
               inicio_do_ponto=inicio.isoformat())


@bp.route("/erp/api/ponto/escalas/conferir-troca", methods=["POST"])
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_escalas_conferir_troca():
    """02/12/2026: antes de trocar a escala, quantos dias já batidos do período
    em aberto ficariam pela escala antiga (`escalas.dias_que_ficam_na_antiga`).
    Só lê."""
    quem, d = _quem(), _corpo()
    ids = [int(x) for x in (d.get("colaboradores") or [])]
    with db.conexao() as conn:
        for cid in ids:
            _exigir_pessoa(conn, quem, cid)
        r = escalas.dias_que_ficam_na_antiga(
            conn, ids, d.get("vigencia_inicio") or horario.hoje().isoformat())
    return _ok(**r)


@bp.route("/erp/api/ponto/escalas/aplicar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_escalas_aplicar():
    """A mesma escala para muitas pessoas de uma vez, a partir de uma data."""
    quem, d = _quem(), _corpo()
    ids = d.get("colaboradores") or []
    with db.conexao() as conn:
        for cid in ids:
            _exigir_pessoa(conn, quem, int(cid))
        n = escalas.aplicar_em_lote(conn, ids, int(d.get("escala_id") or 0),
                                    d.get("vigencia_inicio") or horario.hoje().isoformat(),
                                    ciclo_data_base=d.get("ciclo_data_base"), por=quem.nome)
        # ⚑ OS VIGIAS EM LOTE (16/12/2026). O dono: "eu boto todo mundo que é vigia e aplico. Quem tiver ok, ok,
        # quem não tiver passa a ficar ok." Junto com a escala, o padrão de batidas e a ronda — os mesmos três
        # que a admissão do vigia já grava. Ausente = não mexe. Mesma transação: ou todos, ou nenhum.
        if d.get("tipo_jornada"):
            for cid in ids:
                cadastros.gravar_config_colaborador(conn, int(cid), tipo_jornada=d["tipo_jornada"])
        if d.get("faz_ronda") in (True, False):
            from .core import rondas
            for cid in ids:
                rondas.definir_vigia(conn, int(cid), bool(d["faz_ronda"]))
    logger.info("Ponto: escala %s aplicada a %d pessoa(s) desde %s por %s (jornada %s, ronda %s)", d.get("escala_id"),
                n, d.get("vigencia_inicio"), quem.nome, d.get("tipo_jornada") or "mantida",
                d.get("faz_ronda") if d.get("faz_ronda") in (True, False) else "mantida")
    return _ok(aplicadas=n)


# ---------------------------------------------------------------------------
# A TROCA DE ESCALA PROGRAMADA (15/12/2026, a redução da jornada): quem está numa escala passa para outra a partir de
# uma data, ligando e desligando (core/trocas_de_escala.py)
# ---------------------------------------------------------------------------
@bp.route("/erp/api/ponto/escalas/trocas", methods=["GET", "POST"])
@login_obrigatorio
@permissao(GET="ver_ponto", POST="configurar_ponto")
@_api
def ponto_api_trocas_de_escala():
    from .core import trocas_de_escala
    quem = _quem()
    with db.conexao() as conn:
        if request.method == "POST":
            d = _corpo()
            trocas_de_escala.criar(conn, origem_id=d.get("origem_id"), destino_id=d.get("destino_id"),
                                   data=d.get("data"), por=quem.nome)
        return _ok(trocas=trocas_de_escala.listar(conn))


@bp.route("/erp/api/ponto/escalas/trocas/<int:troca_id>/<acao>", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_troca_de_escala_acao(troca_id: int, acao: str):
    from .core import trocas_de_escala
    quem, d = _quem(), _corpo()
    resultado: dict = {}
    with db.conexao() as conn:
        if acao == "ligar":
            resultado = trocas_de_escala.ligar(conn, troca_id, quem.nome)
        elif acao == "desligar":
            resultado = trocas_de_escala.desligar(conn, troca_id, quem.nome)
        elif acao == "data":
            trocas_de_escala.mudar_data(conn, troca_id, d.get("data"), quem.nome)
        elif acao == "apagar":
            trocas_de_escala.apagar(conn, troca_id, quem.nome)
        else:
            raise NaoEncontrado("ação desconhecida")
        trocas = trocas_de_escala.listar(conn)
    resultado.pop("troca", None)
    return _ok(trocas=trocas, **resultado)


@bp.route("/erp/api/ponto/escalas", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_escala_criar():
    with db.conexao() as conn:
        e = escalas.gravar(conn, _corpo())
    return _ok(escala=_escala_json(e)), 201


@bp.route("/erp/api/ponto/escalas/<int:escala_id>", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_escala_editar(escala_id: int):
    with db.conexao() as conn:
        e = escalas.gravar(conn, _corpo(), escala_id)
    return _ok(escala=_escala_json(e))


@bp.route("/erp/api/ponto/feriados")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_feriados():
    with db.conexao() as conn:
        lista = feriados.listar(conn, ano=request.args.get("ano", type=int))
        # Quantas obras cada feriado estadual ou municipal alcança, e quais obras ativas estão sem UF
        # (28/10/2026): sem UF, o feriado estadual não vale para a obra e o dia vira falta.
        obras = cadastros.listar_obras(conn)
    alcance = feriados.alcance(lista, obras)
    return _ok(feriados=[{**f, "data": f["data"].isoformat(), "criado_em": None, "obras": alcance.get(f["id"])}
                         for f in lista],
               obras_sem_uf=[{"codigo": o["codigo"], "nome": o["nome"]} for o in obras if not (o.get("uf") or "").strip()])


@bp.route("/erp/api/ponto/feriados", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_feriado_criar():
    d = _corpo()
    with db.conexao() as conn:
        if d.get("obra_ids") is not None:          # várias obras de uma vez
            return _ok(**feriados.gravar_para_obras(conn, d, d.get("obra_ids"))), 201
        f = feriados.gravar(conn, d)
    return _ok(feriado={**f, "data": f["data"].isoformat(), "criado_em": None}), 201


@bp.route("/erp/api/ponto/feriados/<int:feriado_id>/apagar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_feriado_apagar(feriado_id: int):
    with db.conexao() as conn:
        feriados.apagar(conn, feriado_id)
    return _ok()


@bp.route("/erp/api/ponto/competencias")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_competencias():
    with db.conexao() as conn:
        lista = competencias.listar(conn)
        # o período da folha de cada mês (01/12/2026: do 26 ao 25)
        periodos = {c["competencia"]: competencias.periodo_da_folha(conn, c["competencia"]) for c in lista}
    return _ok(competencias=[{**c, "competencia": c["competencia"].strftime("%Y-%m"),
                              "de": periodos[c["competencia"]][0].isoformat(),
                              "ate": periodos[c["competencia"]][1].isoformat(),
                              "fechada_em": horario.texto(c.get("fechada_em")),
                              "reaberta_em": horario.texto(c.get("reaberta_em"))} for c in lista])


@bp.route("/erp/api/ponto/competencias/<competencia>/fechar", methods=["POST"])
@login_obrigatorio
@permissao("fechar_competencia")
@_api
def ponto_api_competencia_fechar(competencia: str):
    quem = _quem()
    with db.conexao() as conn:
        c = competencias.fechar(conn, competencia, quem.nome)
    return _ok(situacao=c["situacao"])


@bp.route("/erp/api/ponto/competencias/<competencia>/reabrir", methods=["POST"])
@login_obrigatorio
@permissao("fechar_competencia")
@_api
def ponto_api_competencia_reabrir(competencia: str):
    quem = _quem()
    with db.conexao() as conn:
        c = competencias.reabrir(conn, competencia, quem.nome, _corpo().get("motivo", ""))
    return _ok(situacao=c["situacao"])


# ⚑ 01/12/2026 — o fechamento parcial, o automático e a liberação de 30 minutos
# (`core/competencias.py`). Fechar e programar é de quem fecha o mês; LIBERAR é
# só do administrador (`configurar`), como ele pediu.
@bp.route("/erp/api/ponto/travas")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_travas():
    with db.conexao() as conn:
        return _ok(**competencias.estado(conn))


@bp.route("/erp/api/ponto/travas/corte", methods=["POST"])
@login_obrigatorio
@permissao("fechar_competencia")
@_api
def ponto_api_travas_corte():
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        return _ok(**competencias.fechar_ate(conn, d.get("ate") or None, quem.nome,
                                             str(d.get("motivo") or "")))


@bp.route("/erp/api/ponto/travas/compensacao", methods=["POST"])
@login_obrigatorio
@permissao("fechar_competencia")
@_api
def ponto_api_travas_compensacao():
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        return _ok(**competencias.fechar_compensacao_ate(conn, d.get("ate") or None, quem.nome,
                                                         str(d.get("motivo") or "")))


@bp.route("/erp/api/ponto/travas/automatico", methods=["POST"])
@login_obrigatorio
@permissao("fechar_competencia")
@_api
def ponto_api_travas_automatico():
    quem, d = _quem(), _corpo()
    dia = d.get("dia")
    with db.conexao() as conn:
        return _ok(**competencias.definir_automatico(
            conn, int(dia) if str(dia or "").isdigit() else None, quem.nome))


@bp.route("/erp/api/ponto/travas/liberar", methods=["POST"])
@login_obrigatorio
@permissao("configurar")
@_api
def ponto_api_travas_liberar():
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        if d.get("encerrar"):
            return _ok(**competencias.encerrar_liberacao(conn, quem.nome))
        return _ok(**competencias.liberar(conn, quem.nome, str(d.get("motivo") or "")))


@bp.route("/erp/api/ponto/dispositivos")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivos():
    with db.conexao() as conn:
        lista = dispositivos.listar(conn, request.args.get("status") or None)
        batidas = dispositivos.batidas_por_aparelho(conn)
    return _ok(dispositivos=[{**dispositivos.para_json(d), "batidas": batidas.get(int(d["id"]), 0)} for d in lista])


@bp.route("/erp/api/ponto/dispositivos/<int:dispositivo_id>/excluir", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivo_excluir(dispositivo_id: int):
    """Sem batida, sai de vez; com batida, fica arquivado (dispositivos.excluir_ou_arquivar)."""
    quem = _quem()
    with db.conexao() as conn:
        feito = dispositivos.excluir_ou_arquivar(conn, dispositivo_id, por=quem.nome)
    return _ok(feito=feito)


@bp.route("/erp/api/ponto/dispositivos/<int:dispositivo_id>/desarquivar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivo_desarquivar(dispositivo_id: int):
    with db.conexao() as conn:
        dispositivos.desarquivar(conn, dispositivo_id)
    return _ok()


@bp.route("/erp/api/ponto/dispositivos/<int:dispositivo_id>/aprovar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivo_aprovar(dispositivo_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        colaborador_id = None
        if d.get("cpf"):
            p = cadastros.colaborador_por_cpf(conn, cadastros.normalizar_cpf(d["cpf"]))
            if not p:
                raise ErroDeValidacao("CPF do responsável não está no cadastro", campo="cpf")
            colaborador_id = int(p["id"])
        else:
            # Sem CPF: vale quem já está no aparelho (quem entrou nele com CPF e
            # PIN, ou o responsável de antes).
            colaborador_id = dispositivos.por_id(conn, dispositivo_id).get("colaborador_id")
        if not colaborador_id:
            # Todo aparelho tem responsável (decisão do dono, 07/10/2026).
            raise ErroDeValidacao("diga o CPF do responsável — quem fica com o aparelho", campo="cpf")
        autorizados = []
        for cpf in d.get("autorizados") or []:
            p = cadastros.colaborador_por_cpf(conn, cadastros.normalizar_cpf(cpf))
            if not p:
                raise ErroDeValidacao(f"pessoa não cadastrada: {cpf}", campo="autorizados")
            autorizados.append(int(p["id"]))
        obras = []
        for ref in d.get("obras") or []:
            o = cadastros.resolver_obra(conn, ref)
            if not o:
                raise ErroDeValidacao(f"obra não cadastrada: {ref}", campo="obras")
            obras.append(int(o["id"]))
        if d.get("manter_grupo") and not autorizados:
            # Alterar um aparelho de grupo sem redigitar o grupo: fica o que já está.
            autorizados = sorted(dispositivos.autorizados_de(conn, dispositivo_id))
        a = dispositivos.aprovar(conn, dispositivo_id, perfil=d.get("perfil", "COMPARTILHADO"),
                                 aprovado_por=quem.nome, colaborador_id=colaborador_id,
                                 descricao=d.get("descricao"), autorizados=autorizados, obras=obras,
                                 valido_ate=d.get("valido_ate"))
        if "pede_no_celular" in d:
            # A marcação "faz pedidos pelo celular" é da PESSOA (Pessoas › Acesso no
            # aplicativo); a tela do aparelho grava no mesmo lugar, para uma refletir
            # a outra (10/10/2026: "facilitaria se ficasse no cadastro do telefone,
            # ou também, e uma coisa refletisse na outra").
            from .core import papeis
            _exigir_pessoa(conn, quem, colaborador_id)
            papeis.definir(conn, colaborador_id, pede_no_celular=bool(d["pede_no_celular"]))
            logger.info("Ponto: pedidos pelo celular de %s = %s, pela tela do aparelho %s (por %s)",
                        colaborador_id, bool(d["pede_no_celular"]), dispositivo_id, quem.nome)
        if "faz_ronda" in d:
            # O vigia noturno (ronda surpresa, 13/10/2026): também é da PESSOA.
            from .core import rondas
            _exigir_pessoa(conn, quem, colaborador_id)
            rondas.definir_vigia(conn, colaborador_id, bool(d["faz_ronda"]))
    return _ok(dispositivo=dispositivos.para_json(a), substituidos=len(a.get("substituidos") or []))


@bp.route("/erp/api/ponto/dispositivos/<int:dispositivo_id>")
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivo(dispositivo_id: int):
    """Um aparelho com o grupo dele — para "Alterar" abrir com tudo preenchido."""
    with db.conexao() as conn:
        a = dispositivos.para_json(dispositivos.detalhado(conn, dispositivo_id))
        a["autorizados"] = [{"nome": p["nome"], "cpf": p["cpf"]}
                            for p in dispositivos.autorizados_detalhados(conn, dispositivo_id)]
        dono = cadastros.colaborador_por_id(conn, a["dono"]["id"]) if a.get("dono") else None
        a["dono_pede_no_celular"] = bool(dono and dono.get("pede_no_celular"))
        a["dono_faz_ronda"] = bool(dono and dono.get("faz_ronda"))
    return _ok(dispositivo=a)


@bp.route("/erp/api/ponto/dispositivos/<int:dispositivo_id>/renovar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivo_renovar(dispositivo_id: int):
    """Renova a permissão de grupo (temporária, no máximo 90 dias)."""
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        a = dispositivos.renovar_grupo(conn, dispositivo_id, valido_ate=d.get("valido_ate"), por=quem.nome)
    return _ok(dispositivo=dispositivos.para_json(a))


@bp.route("/erp/api/ponto/dispositivos/<int:dispositivo_id>/tirar-sem-uso", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivo_tirar_sem_uso(dispositivo_id: int):
    """Tira do grupo quem não bate mais por este aparelho."""
    quem = _quem()
    with db.conexao() as conn:
        dispositivos.por_id(conn, dispositivo_id)
        n = dispositivos.tirar_sem_uso(conn, dispositivo_id, quem.nome)
    return _ok(retirados=n)


@bp.route("/erp/api/ponto/dispositivos/<int:dispositivo_id>/bloquear", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_dispositivo_bloquear(dispositivo_id: int):
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        a = dispositivos.bloquear(conn, dispositivo_id, motivo=d.get("motivo", ""), por=quem.nome)
    return _ok(dispositivo=dispositivos.para_json(a))


@bp.route("/erp/api/ponto/configuracao")
@login_obrigatorio
@permissao("ver_ponto")
@_api
def ponto_api_configuracao():
    estado = migracoes_runner.listar_estado()
    with db.conexao() as conn:
        tem_parametros = not estado["pendentes"]
        telefones = parametros.ler(conn, parametros.TELEFONES_RESUMO, "") if tem_parametros else ""
        ultima = parametros.ler(conn, parametros.ULTIMA_ROTINA, "") if tem_parametros else ""
        fila_fotos = fotos.pendentes(conn) if tem_parametros else 0
        fila_docs = (db.um(conn, "SELECT count(*) AS n FROM ponto.documentos WHERE drive_file_id IS NULL "
                                 "AND conteudo IS NOT NULL")["n"] if tem_parametros else 0)
        tem_003 = tem_parametros and db.tem_003(conn)
        qr_auto = parametros.ler(conn, envios.QR_AUTOMATICO, "") == "1" if tem_003 else False
        aviso_foto = parametros.ler(conn, envios.AVISO_SEM_FOTO, "") == "1" if tem_003 else False
    return _ok(migracoes=estado, telefones_resumo=telefones, ultima_rotina=ultima,
               drive_configurado=fotos.drive_configurado(), fila_fotos=fila_fotos,
               fila_documentos=int(fila_docs),
               endereco_app="/ponto/app",
               qr_envio_automatico=qr_auto, aviso_sem_foto=aviso_foto,
               whatsapp_configurado=envios.whatsapp_pronto(), recursos_003=tem_003)


@bp.route("/erp/api/ponto/configuracao", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_configuracao_gravar():
    quem, d = _quem(), _corpo()
    with db.conexao() as conn:
        if "telefones_resumo" in d:
            parametros.gravar(conn, parametros.TELEFONES_RESUMO, str(d["telefones_resumo"])[:500],
                              quem.nome)
        if "qr_envio_automatico" in d:
            parametros.gravar(conn, envios.QR_AUTOMATICO, envios.validar_ligado(d["qr_envio_automatico"]),
                              quem.nome)
            logger.info("Ponto: envio automático de QR %s por %s",
                        "LIGADO" if d["qr_envio_automatico"] else "desligado", quem.nome)
        if "aviso_sem_foto" in d:
            parametros.gravar(conn, envios.AVISO_SEM_FOTO, envios.validar_ligado(d["aviso_sem_foto"]),
                              quem.nome)
    return _ok()


@bp.route("/erp/api/ponto/migrar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_migrar():
    r = migracoes_runner.aplicar_pendentes()
    if r["erro"]:
        return jsonify({"ok": False, "erro": f"a atualização {r['erro']['migracao']} falhou: "
                                             f"{r['erro']['erro'][:300]}", **r}), 500
    return _ok(**r)


@bp.route("/erp/api/ponto/fila/enviar", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_fila_enviar():
    with db.conexao() as conn:
        f = fotos.enviar_pendentes(conn)
        d = documentos.enviar_pendentes(conn)
    return _ok(fotos=f, documentos=d)



@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/acesso")
@login_obrigatorio
@permissao("tratar_ponto")
@_api
def ponto_api_pessoa_acesso(colaborador_id: int):
    """Por que o código do primeiro acesso não chegou (16/10/2026): o telefone que o
    ponto usa, o PIN, o que impede o envio e os últimos códigos com o resultado."""
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        d = acesso.diagnostico(conn, colaborador_id)
    return _ok(acesso=d)


@bp.route("/erp/api/ponto/pessoas/<int:colaborador_id>/codigo-em-maos", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_pessoa_codigo_em_maos(colaborador_id: int):
    """O código de primeiro acesso para ENTREGAR EM MÃOS, quando o WhatsApp não
    chega. Só quem configura o ponto: o código deixa criar o PIN da pessoa."""
    quem = _quem()
    with db.conexao() as conn:
        _exigir_pessoa(conn, quem, colaborador_id)
        codigo = acesso.codigo_em_maos(conn, colaborador_id, quem.nome)
    return _ok(codigo=codigo, validade_min=acesso.CODIGO_VALIDADE_MIN)


@bp.route("/erp/api/ponto/teste-carga", methods=["GET", "POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_teste_carga():
    """O teste de carga na produção (15/10/2026, core/carga.py): ligar por um
    tempo, desligar e ver o resumo do servidor."""
    from .core import carga
    with db.conexao() as conn:
        if request.method == "POST":
            d = request.get_json(silent=True) or {}
            if d.get("desligar"):
                carga.desligar(conn, _quem().nome)
            else:
                carga.ligar(conn, d.get("minutos", 30), _quem().nome)
        ate = carga.ligado_ate(conn)
    return _ok(ligado=bool(ate), ate=carga.hora(ate), resumo=carga.resumo(),
               endereco="/ponto/app/teste-carga/")


@bp.route("/erp/api/ponto/teste-carga/simular", methods=["POST"])
@login_obrigatorio
@permissao("configurar_ponto")
@_api
def ponto_api_teste_carga_simular():
    """Um envio de um aparelho SIMULADO pelo computador de quem configura o ponto
    (o "play" do quadro Teste de carga). Só com o teste ligado."""
    from .core import carga
    d = request.get_json(silent=True) or {}
    with db.conexao() as conn:
        if not carga.ligado_ate(conn):
            raise Recusada("o teste de carga está desligado")
        resultado = carga.simular(conn, None, d.get("foto_base64") or "",
                                  rotulo="pc-" + str(d.get("aparelho") or "1")[:10])
    return _ok(**resultado)


_registrar_no_menu()
