# -*- coding: utf-8 -*-
"""CORRIGIR A LEGENDA DA FOTO DEPOIS DE O DIA FECHAR (16/12/2026).

Pedido dele, com as palavras dele: *"preciso poder editar as descrições das
fotos inseridas no diário."*

⚑ O QUE REALMENTE FALTAVA, e vale registrar porque quase virou obra nova: a
função de legendar existe desde 14/11/2026 e o campo também. Quem escondia o
campo era a TELA, no momento em que o dia fechava — e o dia fecha justamente
antes de imprimir, que é quando se descobre a legenda trocada. Não era
funcionalidade faltando; era uma condição a mais do que devia.

⚠️ E POR QUE AS DUAS COISAS TÊM REGRAS DIFERENTES — tirar foto continua
travado no fechamento, corrigir legenda não:

  · tirar some com a PROVA de um documento que alguém assinou;
  · corrigir legenda muda a DESCRIÇÃO da prova, que segue ali para conferência.

O preço disso é o rastro: correção em dia fechado fica registrada com quem
mudou, o texto de antes e o de depois. Documento assinado que muda sem rastro
é pior que documento com erro de digitação.
"""
from __future__ import annotations

import io as _io
from datetime import date, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text

from app.apps.erp.core import diario as svc
from app.apps.erp.core import diario_fotos as fotos
from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado

RAIZ = Path(__file__).resolve().parents[1]


def _ontem():
    return date.today() - timedelta(days=1)


def _jpeg(cor=(120, 140, 160)) -> bytes:
    from PIL import Image
    buf = _io.BytesIO()
    Image.new("RGB", (60, 45), cor).save(buf, format="JPEG")
    return buf.getvalue()


@pytest.fixture
def obra(sessao_real):
    oid = sessao_real.execute(text("""
        INSERT INTO obras (codigo, nome, status, data_inicio, data_termino)
        VALUES ('LEG-01', 'Obra das legendas', 'ATIVA', :ini, :fim)
        RETURNING id"""),
        {"ini": date.today() - timedelta(days=200),
         "fim": date.today() + timedelta(days=200)}).scalar()
    sessao_real.flush()
    return oid


@pytest.fixture
def dono(sessao_real, obra):
    from app.apps.erp.core.auth.service import gerar_hash
    from app.apps.erp.db.models.cadastros import (PerfilUsuario, Usuario,
                                                  UsuarioObra)
    u = Usuario(nome="Administrativo da obra", email="adm@legenda.teste",
                ativo=True, senha_hash=gerar_hash("senha-de-teste-123"),
                perfil=PerfilUsuario.ADMINISTRATIVO_OBRA,
                telefone="5585900000031")
    sessao_real.add(u)
    sessao_real.flush()
    sessao_real.add(UsuarioObra(usuario_id=u.id, obra_id=obra))
    sessao_real.flush()
    return u


@pytest.fixture
def dia(sessao_real, obra, dono):
    quando = _ontem()
    svc.salvar(sessao_real, obra, quando,
               {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                "relato": "Concretagem da laje do bloco B."}, dono)
    sessao_real.flush()
    return quando


def _eventos(s, diario_id: int) -> list[dict]:
    return [dict(r) for r in s.execute(text(
        """SELECT acao, detalhe FROM eventos
            WHERE entidade_tipo = 'diario_obra' AND entidade_id = :i
              AND acao = 'legenda_corrigida_apos_fechar'"""),
        {"i": diario_id}).mappings().all()]


# ---------------------------------------------------------------------------
pytestmark = pytest.mark.banco


def test_a_legenda_pode_ser_corrigida_com_o_dia_fechado(sessao_real, obra, dia,
                                                        dono):
    """O caso dele: a legenda errada só aparece quando o papel sai, e o papel
    só sai depois de fechar."""
    r = fotos.anexar(sessao_real, obra, dia, _jpeg(), "laje.jpg",
                     legenda="Laje do bloco B", usuario=dono)
    sessao_real.flush()
    svc.fechar(sessao_real, obra, dia, dono)
    sessao_real.flush()

    fotos.legendar(sessao_real, obra, dia, r["id"],
                   "Laje do bloco C concluída", dono)
    sessao_real.flush()

    d = fotos._diario(sessao_real, obra, dia)
    assert d["situacao"] == "FECHADO", "o dia tem de seguir fechado"
    lista = fotos.listar(sessao_real, d["id"])
    assert lista[0]["legenda"] == "Laje do bloco C concluída"


def test_a_correcao_depois_de_fechado_deixa_rastro(sessao_real, obra, dia, dono):
    """⚠️ É ISTO QUE TORNA A PERMISSÃO ACEITÁVEL. Documento assinado que muda
    sem rastro é pior que documento com erro de digitação."""
    r = fotos.anexar(sessao_real, obra, dia, _jpeg(), "laje.jpg",
                     legenda="Bloco B", usuario=dono)
    sessao_real.flush()
    svc.fechar(sessao_real, obra, dia, dono)
    sessao_real.flush()

    fotos.legendar(sessao_real, obra, dia, r["id"], "Bloco C", dono)
    sessao_real.flush()

    evs = _eventos(sessao_real, fotos._diario(sessao_real, obra, dia)["id"])
    assert len(evs) == 1, "a correção tem de ficar registrada"
    det = evs[0]["detalhe"]
    assert det["antes"] == "Bloco B" and det["depois"] == "Bloco C"
    assert det["anexo_id"] == r["id"]
    assert det["dia"] == dia.isoformat()


def test_com_o_dia_ABERTO_legendar_nao_enche_a_trilha(sessao_real, obra, dia,
                                                      dono):
    """Enquanto o dia está aberto, legendar é DIGITAR. Um evento por correção
    aí encheria a auditoria de poeira e esconderia o que importa."""
    r = fotos.anexar(sessao_real, obra, dia, _jpeg(), "laje.jpg",
                     legenda="rascunho", usuario=dono)
    sessao_real.flush()
    fotos.legendar(sessao_real, obra, dia, r["id"], "outra coisa", dono)
    fotos.legendar(sessao_real, obra, dia, r["id"], "e mais outra", dono)
    sessao_real.flush()
    assert _eventos(sessao_real, fotos._diario(sessao_real, obra, dia)["id"]) == []


def test_regravar_o_mesmo_texto_nao_vira_evento(sessao_real, obra, dia, dono):
    """O campo grava ao SAIR dele — inclusive quando ninguém digitou nada.
    Sem esta conferência, abrir e fechar a tela criaria correções fantasmas."""
    r = fotos.anexar(sessao_real, obra, dia, _jpeg(), "laje.jpg",
                     legenda="Bloco B", usuario=dono)
    sessao_real.flush()
    svc.fechar(sessao_real, obra, dia, dono)
    sessao_real.flush()

    fotos.legendar(sessao_real, obra, dia, r["id"], "Bloco B", dono)
    fotos.legendar(sessao_real, obra, dia, r["id"], "  Bloco B  ", dono)
    sessao_real.flush()
    assert _eventos(sessao_real, fotos._diario(sessao_real, obra, dia)["id"]) == []


def test_apagar_a_legenda_inteira_continua_valendo(sessao_real, obra, dia, dono):
    """Legenda em branco é uma escolha legítima: foto que se explica sozinha."""
    r = fotos.anexar(sessao_real, obra, dia, _jpeg(), "laje.jpg",
                     legenda="texto errado", usuario=dono)
    sessao_real.flush()
    fotos.legendar(sessao_real, obra, dia, r["id"], "   ", dono)
    sessao_real.flush()
    lista = fotos.listar(sessao_real, fotos._diario(sessao_real, obra, dia)["id"])
    assert lista[0]["legenda"] == ""


def test_tirar_foto_de_dia_fechado_CONTINUA_proibido(sessao_real, obra, dia,
                                                     dono):
    """⚠️ A regra que NÃO mudou, e o teste existe para ninguém confundir as
    duas coisas no futuro."""
    from app.apps.erp.core.comum.auditoria import ErroValidacao

    r = fotos.anexar(sessao_real, obra, dia, _jpeg(), "laje.jpg", usuario=dono)
    sessao_real.flush()
    svc.fechar(sessao_real, obra, dia, dono)
    sessao_real.flush()
    with pytest.raises(ErroValidacao) as e:
        fotos.remover(sessao_real, obra, dia, r["id"], dono)
    assert "fechado" in str(e.value)


def test_legenda_de_foto_de_outro_dia_nao_funciona(sessao_real, obra, dia, dono):
    """Os números dos anexos são sequenciais: sem esta conferência, mandar um
    número qualquer trocaria a legenda da foto de outro dia — ou de outra obra."""
    outro = dia - timedelta(days=1)
    svc.salvar(sessao_real, obra, outro,
               {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                "relato": "Dia anterior."}, dono)
    sessao_real.flush()
    r = fotos.anexar(sessao_real, obra, outro, _jpeg(), "ontem.jpg",
                     usuario=dono)
    sessao_real.flush()
    with pytest.raises(ErroNaoEncontrado):
        fotos.legendar(sessao_real, obra, dia, r["id"], "não é desse dia", dono)


# ---------------------------------------------------------------------------
# A tela
# ---------------------------------------------------------------------------
def test_a_tela_nao_esconde_mais_o_campo_quando_o_dia_fecha():
    tela = (RAIZ / "app/apps/erp/templates/erp_diario.html").read_text(
        encoding="utf-8")
    assert "${podeMexer\n              ? `<input class=\"foto-legenda\"" in tela \
        or "${podeMexer\r\n" in tela, (
        "o campo da legenda voltou a depender de o dia estar aberto")
    # e o botão de TIRAR continua preso ao fechamento
    assert 'podeMexer && !fechado\n                ? `<button class="link-btn" data-tira-foto' in tela


def test_a_tela_avisa_que_a_correcao_fica_registrada():
    tela = (RAIZ / "app/apps/erp/templates/erp_diario.html").read_text(
        encoding="utf-8")
    assert "a correção fica registrada" in tela


def test_a_legenda_grava_sem_recarregar_o_dia_inteiro():
    """⚑ Corrigir as seis legendas de uma folha custava SEIS recarregamentos do
    dia, e ainda tirava o cursor do lugar de quem corrige uma atrás da outra."""
    tela = (RAIZ / "app/apps/erp/templates/erp_diario.html").read_text(
        encoding="utf-8")
    assert "async function legendarFoto(campo)" in tela
    assert "legendarFoto(c)" in tela
    # o sinal de que gravou — campo que grava calado parece campo quebrado
    assert 'campo.classList.add("ok")' in tela
    css = (RAIZ / "app/apps/erp/static/erp.css").read_text(encoding="utf-8")
    assert ".foto-legenda.ok" in css and ".foto-legenda.erro" in css


def test_a_fiscalizacao_continua_sem_poder_editar():
    """A mesma galeria serve a tela que a fiscalização abre pelo link. Lá ela
    é chamada com `podeMexer` falso — e tem de continuar assim."""
    tela = (RAIZ / "app/apps/erp/templates/erp_diario.html").read_text(
        encoding="utf-8")
    assert "galeriaDeFotos(DIA.fotos || [], false, true)" in tela
