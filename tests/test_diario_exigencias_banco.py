# -*- coding: utf-8 -*-
"""O QUE O DIÁRIO EXIGE PARA GRAVAR, E QUANDO DÁ PARA FECHAR (30/11/2026).

⚑ DE ONDE VEIO. O dono, depois de ver alguém travado na tela:

    *"Uma determinada pessoa estava tentando fechar o dia de um diário que não
    tinha sido feita a gravação inicial (…) o tempo, eu acho que deveria ser
    obrigatório para gravar, o tempo e o relato (…) sem eles não grava. E
    quando não tiver sido ainda gravado nada, eu acho que o botão fechar o dia
    não era nem para aparecer. Porque senão dá esse conflito."*

DUAS COISAS, E A SEGUNDA TEM UMA CAUSA QUE NÃO É ÓBVIA:

1. **Tempo passou a ser exigido junto com o relato.** No RDO o tempo é o que
   sustenta pleito de prazo por chuva — diário sem tempo não serve para a
   única coisa que ninguém consegue provar depois.

2. **O botão "Fechar o dia" aparecia num dia que ninguém escreveu.** A tela
   pedia só que o dia EXISTISSE, e desde 26/11/2026 a FOTO cria o dia
   ("comecei"), de propósito, para quem fotografa na obra antes de escrever.
   Resultado: dia existia, botão aparecia, e fechar batia na recusa do
   servidor. O servidor estava certo; a tela é que oferecia o que não dava.

A EXCEÇÃO, e ela vale para os dois: **dia sem expediente** não tem tempo nem
relato a informar, e pode fechar assim.
"""
from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import text

from app.apps.erp.core.comum.auditoria import ErroValidacao

pytestmark = pytest.mark.banco

DIA = date(2026, 11, 20)


@pytest.fixture
def obra(sessao_real):
    return sessao_real.execute(text(
        "INSERT INTO obras (codigo, nome) "
        "VALUES ('EXIG-1', 'Obra das exigências') RETURNING id")).scalar()


def _salvar(s, obra_id, **campos):
    from app.apps.erp.core import diario as svc
    return svc.salvar(s, obra_id, DIA, campos, None)


# ------------------------------------------------------------- o que exige
def test_sem_relato_nao_grava(obra, sessao_real):
    with pytest.raises(ErroValidacao, match="relato"):
        _salvar(sessao_real, obra, tempo_manha="BOM", tempo_tarde="BOM")


def test_sem_tempo_nao_grava(obra, sessao_real):
    """A exigência nova. Antes de 30/11/2026 isto gravava."""
    with pytest.raises(ErroValidacao, match="tempo"):
        _salvar(sessao_real, obra, relato="Concretagem da laje.")


def test_so_um_dos_dois_tempos_tambem_nao(obra, sessao_real):
    with pytest.raises(ErroValidacao, match="tarde"):
        _salvar(sessao_real, obra, relato="Concretagem.", tempo_manha="BOM")


def test_com_tempo_e_relato_grava(obra, sessao_real):
    r = _salvar(sessao_real, obra, relato="Concretagem da laje do bloco A.",
                tempo_manha="BOM", tempo_tarde="CHUVOSO")
    assert r.get("id")


def test_dia_sem_expediente_nao_precisa_de_nada(obra, sessao_real):
    """A exceção. Domingo não tem tempo de trabalho para informar."""
    r = _salvar(sessao_real, obra, sem_expediente=True)
    assert r.get("id")


def test_corrigir_um_diario_que_ja_tem_tempo_nao_pede_de_novo(obra, sessao_real):
    """A exigência olha o que JÁ ESTÁ GRAVADO, não só o que veio no pedido.

    Sem isto, mandar só o relato numa correção apagaria o dia inteiro de
    trabalho de quem estava corrigindo uma vírgula.
    """
    _salvar(sessao_real, obra, relato="Primeira versão.",
            tempo_manha="BOM", tempo_tarde="BOM")
    r = _salvar(sessao_real, obra, relato="Versão corrigida.")
    assert r.get("id")


# ------------------------------------------------------------ quando fecha
def test_nao_fecha_dia_que_so_tem_foto(obra, sessao_real):
    """O conflito que ele encontrou, reproduzido pela raiz.

    `comecar_o_dia` é o caminho da foto: cria o dia sem relato, de propósito.
    """
    from app.apps.erp.core import diario as svc

    svc.comecar_o_dia(sessao_real, obra, DIA, None)
    with pytest.raises(ErroValidacao, match="relato"):
        svc.fechar(sessao_real, obra, DIA, None)


def test_a_tela_nao_oferece_fechar_sem_relato(app_real):
    """A outra metade do conserto mora no navegador, e é conferida no texto.

    Botão que só serve para levar a um erro não devia estar na tela — e um
    teste de tela de verdade exigiria navegador.
    """
    from pathlib import Path

    tela = Path("app/apps/erp/templates/erp_diario.html").read_text(encoding="utf-8")
    assert 'd.sem_expediente || (d.relato || "").trim()' in tela, (
        "o botão Fechar o dia voltou a aparecer só por o dia existir — e o "
        "dia existe assim que alguém anexa uma foto")
    assert 'class="exigido"' in tela, "sumiu o asterisco dos campos exigidos"


def test_fecha_dia_escrito(obra, sessao_real):
    from app.apps.erp.core import diario as svc

    _salvar(sessao_real, obra, relato="Concretagem.", tempo_manha="BOM",
            tempo_tarde="BOM")
    assert svc.fechar(sessao_real, obra, DIA, None)["situacao"] == "FECHADO"
