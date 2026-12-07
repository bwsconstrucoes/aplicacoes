# -*- coding: utf-8 -*-
"""QUEM ASSINA A FOLHA DO DIÁRIO — contratada e FISCALIZAÇÃO (07/12/2026).

⚑ O PEDIDO, em três mensagens dele no mesmo dia:

1. *"A gente consegue cadastrar o responsável técnico da empresa. Tem onde
   cadastrar o responsável pela fiscalização também? (…) eu quero poder
   preencher os dados da fiscalização. Como é que a gente faz? Já tem? Não
   tem? Onde é?"*
2. *"Nós temos o nome, o título da pessoa — engenheiro civil — e o registro
   profissional. São as 3 informações. (…) o registro pode ser do CREA, pode
   ser do CAU (…) e o nacional, né? RNP. Preveja isso aí também."*
3. *"Os campos responsável técnico, registro profissional, e os campos que
   fazem referência à fiscalização, quem manipula o diário de obra deveria
   poder também editar (…) para não ficar essa informação dependendo do
   administrador, visto que é já algo mais da prática da obra."*

⚑ **O ACHADO QUE ABRIU ISTO:** o campo do fiscal já existia desde a migração
009 ("Fiscal do contrato") e a importação da C. Diários o preenchia — **o
diário é que nunca o leu**, e a linha da fiscalização saía em branco em TODAS
as folhas. Tinha onde cadastrar; faltava usar.

O QUE ESTE ARQUIVO TRANCA:

1. O diário LÊ o fiscal do cadastro da obra, e monta a qualificação numa
   frase só — cinco lugares imprimem a mesma, e cinco versões divergiriam.
2. **A porta é ESTREITA:** quem lança o diário grava oito campos e mais
   nenhum. Se alguém trocar isto por `configurar`, o valor do contrato e a
   tributação passam junto.
3. **O escopo por obra continua valendo:** poder lançar diário não é poder
   mexer na obra dos outros.
"""
from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import text

from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado, ErroValidacao

pytestmark = pytest.mark.banco


def _hoje() -> date:
    """Lida no momento do uso, nunca no topo do arquivo."""
    return date.today()


@pytest.fixture
def obra(sessao_real):
    s = sessao_real
    return s.execute(text(
        "INSERT INTO obras (codigo, nome, cliente, engenheiro_fiscal) "
        "VALUES ('ASSIN-1', 'Obra da assinatura', 'PREFEITURA DO RECIFE', "
        "        'Eng. Beltrana de Tal') RETURNING id")).scalar()


def test_o_diario_le_o_fiscal_que_ja_estava_no_cadastro(sessao_real, obra):
    """O campo existia desde a 009 e o diário não o usava."""
    from app.apps.erp.core import diario as svc

    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["fiscal_do_contrato"] == "Eng. Beltrana de Tal"


def test_a_qualificacao_junta_titulo_conselho_registro_e_rnp(sessao_real, obra):
    """As três informações, na ordem em que ele as listou."""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "fiscal_titulo": "Engenheiro Civil", "fiscal_conselho": "CREA",
        "fiscal_registro": "PE-180.442/D", "fiscal_rnp": "1234567890"})
    sessao_real.flush()
    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["fiscal_qualificacao"] == (
        "Engenheiro Civil · CREA PE-180.442/D · RNP 1234567890")


def test_sem_conselho_o_numero_sai_sozinho(sessao_real, obra):
    """Melhor um número sem conselho que um conselho errado."""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra,
                           {"fiscal_registro": "A12345-6"})
    sessao_real.flush()
    assert svc.cabecalho(sessao_real, obra, _hoje())["fiscal_qualificacao"] \
        == "A12345-6"


def test_o_cau_cabe_tanto_quanto_o_crea(sessao_real, obra):
    """Ele: "o registro pode ser do CREA, pode ser do CAU"."""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "fiscal_titulo": "Arquiteta", "fiscal_conselho": "CAU",
        "fiscal_registro": "A12345-6"})
    sessao_real.flush()
    assert "CAU A12345-6" in svc.cabecalho(
        sessao_real, obra, _hoje())["fiscal_qualificacao"]


def test_conselho_fora_da_lista_e_recusado(sessao_real, obra):
    """Digitado à mão sairiam "crea", "CREA/PE" e "Crea" na mesma obra."""
    from app.apps.erp.core import diario as svc

    with pytest.raises(ErroValidacao):
        svc.gravar_assinaturas(sessao_real, obra,
                               {"fiscal_conselho": "crea de bolso"})


def test_a_porta_grava_oito_campos_e_mais_nenhum(sessao_real, obra):
    """A alternativa seria dar `configurar` a quem lança o diário — e aí o
    valor do contrato e a tributação passariam junto."""
    from app.apps.erp.core import diario as svc

    assert set(svc.CAMPOS_DA_ASSINATURA) == {
        "responsavel_tecnico", "crea_obra", "art_rrt",
        "engenheiro_fiscal", "fiscal_titulo", "fiscal_conselho",
        "fiscal_registro", "fiscal_rnp"}
    svc.gravar_assinaturas(sessao_real, obra, {
        "responsavel_tecnico": "Eng. Fulano",
        "valor_contrato": 999999, "diario_modelo": "orgao"})
    sessao_real.flush()
    linha = sessao_real.execute(text(
        "SELECT responsavel_tecnico, valor_contrato, diario_modelo "
        "  FROM obras WHERE id = :o"), {"o": obra}).mappings().first()
    assert linha["responsavel_tecnico"] == "Eng. Fulano"
    assert linha["valor_contrato"] is None
    assert (linha["diario_modelo"] or "") == ""


def test_gravar_o_que_ja_esta_la_nao_mexe_em_nada(sessao_real, obra):
    from app.apps.erp.core import diario as svc

    r = svc.gravar_assinaturas(sessao_real, obra,
                               {"engenheiro_fiscal": "Eng. Beltrana de Tal"})
    assert r["mudou"] == {}


def test_campo_apagado_volta_a_ficar_vazio(sessao_real, obra):
    """Fiscal que saiu da obra tem de poder SAIR da folha."""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {"engenheiro_fiscal": "  "})
    sessao_real.flush()
    assert svc.cabecalho(sessao_real, obra, _hoje())["fiscal_do_contrato"] == ""


def test_obra_que_nao_existe_responde_nao_encontrado(sessao_real):
    from app.apps.erp.core import diario as svc

    with pytest.raises(ErroNaoEncontrado):
        svc.gravar_assinaturas(sessao_real, 99999999,
                               {"engenheiro_fiscal": "Alguém"})


def test_a_mudanca_fica_registrada_em_eventos(sessao_real, obra):
    """Folha assinada é documento: quem mudou quem assina fica gravado."""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {"fiscal_titulo": "Arquiteta"})
    sessao_real.flush()
    acao = sessao_real.execute(text(
        "SELECT acao FROM eventos WHERE entidade_tipo = 'obra' "
        "   AND entidade_id = :o ORDER BY id DESC LIMIT 1"),
        {"o": obra}).scalar()
    assert acao == "assinaturas_do_diario"


def test_o_fiscal_sai_na_folha_impressa(sessao_real, obra):
    """De nada adianta cadastrar se a folha continua em branco."""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "fiscal_titulo": "Engenheiro Civil", "fiscal_conselho": "CREA",
        "fiscal_registro": "PE-180.442/D"})
    sessao_real.flush()
    svc.salvar(sessao_real, obra, _hoje(), {
        "tempo_manha": "BOM", "tempo_tarde": "BOM", "relato": "Serviços."}, None)
    sessao_real.flush()
    r = svc.relatorio(sessao_real, obra, _hoje(), _hoje(), com_fotos=False)
    assert r["obra"]["fiscal_do_contrato"] == "Eng. Beltrana de Tal"
    assert "CREA PE-180.442/D" in r["obra"]["fiscal_qualificacao"]


# ---------------------------------------------------------------------------
# A JANELA CABE NA TELA — conserto de 07/12/2026
#
# Ele, depois de usar: *"empresa contratada ficou bem largo (…) o responsável
# técnico (…) está aparecendo bem pequenininho (…) tenho que rolar o modal."*
#
# ⚠️ A CAUSA, E É ELA QUE ESTE TESTE GUARDA: a grade do diálogo
# (`.form-grade`) se monta com `auto-fit` de 200px — na janela de 940px cabem
# QUATRO colunas. Um campo que pede `span 6` ou `span 12` não fica mais largo:
# ele OBRIGA a grade a inventar as colunas que faltam, e as inventadas têm o
# tamanho do conteúdo. O que saía, medido no navegador: empresa com 860px,
# responsável técnico com 135px, conselho com 55px e contratante com 1007px
# dentro de uma janela de 940 — daí a régua de rolagem na horizontal.
#
# Nenhum teste pegava isso porque nenhum teste OLHA a tela. Este olha o
# número, que é a parte que dá para conferir sem navegador.
# ---------------------------------------------------------------------------
import re as _re
from pathlib import Path as _Path

_TELA = (_Path(__file__).resolve().parents[1]
         / "app/apps/erp/templates/erp_diario.html").read_text(encoding="utf-8")
_BASE = (_Path(__file__).resolve().parents[1]
         / "app/apps/erp/templates/erp_base.html").read_text(encoding="utf-8")


def _janela_de_quem_assina() -> str:
    i = _TELA.index("async function completarAssinatura()")
    return _TELA[i:_TELA.index("const r = await perguntar({", i)]


def test_nenhum_campo_pede_mais_colunas_do_que_a_grade_tem():
    larguras = [int(n) for n in _re.findall(r"largura:\s*(\d+)",
                                            _janela_de_quem_assina())]
    assert larguras, "a janela perdeu as larguras declaradas"
    maiores = [n for n in larguras if n > 4]
    assert not maiores, (
        f"largura {maiores} em quartos de linha não existe: acima de 4 a grade "
        "quebra em vez de alargar o campo")


def test_os_dois_lados_da_folha_ficam_separados():
    """Contratada de um lado, fiscalização do outro — é como a folha é lida.
    O título ocupa a linha inteira, então cada bloco começa em linha nova
    mesmo quando a empresa não aparece (ela só vem para quem pode vê-la)."""
    janela = _janela_de_quem_assina()
    assert 'rotulo: "Pela empresa contratada"' in janela
    assert 'rotulo: "Pela fiscalização"' in janela


def test_o_titulo_de_bloco_nao_viaja_de_volta():
    """Ele não tem valor: se entrar na colheita, o diálogo manda um campo vazio
    sem nome para o servidor — e a conferência de obrigatórios estoura num
    `els()` que não existe, com a janela aberta e sem erro na tela."""
    assert 'c.tipo === "secao" ?' in _BASE, "o ajudante tem de saber desenhar"
    assert 'c.tipo === "leitura" || c.tipo === "secao"' in _BASE
    assert 'campos[i].tipo === "leitura" || campos[i].tipo === "secao"' in _BASE
