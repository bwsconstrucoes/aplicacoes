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


def test_a_qualificacao_junta_titulo_conselho_e_registro(sessao_real, obra):
    """⚠️ CONSELHO E REGISTRO SAEM JUNTOS, numa parte só — pedido dele com
    todas as letras em 08/12/2026: *"Conselho e Registro sai na mesma linha,
    ok?"*"""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "fiscal_titulo": "Engenheiro Civil", "fiscal_conselho": "CREA",
        "fiscal_registro": "PE-180.442/D"})
    sessao_real.flush()
    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["fiscal_qualificacao"] == "Engenheiro Civil · CREA - PE-180.442/D"


def test_os_dois_lados_saem_com_a_MESMA_frase(sessao_real, obra):
    """ESTE É O TESTE DO PEDIDO DE 08/12/2026, e ele é de simetria.

    Ele, vendo a janela: *"não tem sentido tratar o mesmo assunto com campos
    diferentes. A informação da empresa difere da da fiscalização. Eu falei.
    Precisa ter Profissional, Título, Conselho (CREA/CAU/RNP) - Registro. Os
    campos não batem."*

    Antes, a contratada saía com as palavras fixas "Responsável técnico" e um
    "CREA" SUPOSTO na frente do número; a fiscalização saía com o título e o
    conselho escolhidos. Mesmo assunto, duas descrições, lado a lado na mesma
    folha.
    """
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "responsavel_tecnico": "Fulano de Tal", "rt_titulo": "Engenheiro Civil",
        "rt_conselho": "CREA", "rt_registro": "PE-180.442/D",
        "engenheiro_fiscal": "Beltrana de Tal",
        "fiscal_titulo": "Engenheira Civil", "fiscal_conselho": "CAU",
        "fiscal_registro": "A12345-6"})
    sessao_real.flush()
    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["rt_qualificacao"] == "Engenheiro Civil · CREA - PE-180.442/D"
    assert cab["fiscal_qualificacao"] == "Engenheira Civil · CAU - A12345-6"


def test_a_ART_NAO_entra_na_linha_de_quem_assina(sessao_real, obra):
    """⚠️ "SOMENTE" É LISTA FECHADA — e ele teve de dizer três vezes.

    Eu mantive a ART no fim desta frase achando que "é da obra, não da
    pessoa" fosse razão para ela ficar. Ele: *"eu falei que era pra ficar o
    número da ART?"* Não falou. A ART continua no cadastro da obra; ela é que
    não entra na linha de quem assina.
    """
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "rt_titulo": "Engenheiro Civil", "rt_conselho": "CREA",
        "rt_registro": "PE-180.442/D", "art_rrt": "BR20260012345"})
    sessao_real.flush()
    assert svc.cabecalho(sessao_real, obra, _hoje())["rt_qualificacao"] == (
        "Engenheiro Civil · CREA - PE-180.442/D")


def test_o_RNP_e_uma_opcao_de_conselho(sessao_real, obra):
    """Ele escreveu assim: *"Conselho (CREA/CAU/RNP)"*. Na migração 136 o RNP
    era um campo à parte, impresso depois do registro do conselho; agora a
    pessoa escolhe sob qual registro assina."""
    from app.apps.erp.core import diario as svc

    assert set(svc.CONSELHOS) == {"CREA", "CAU", "RNP"}
    svc.gravar_assinaturas(sessao_real, obra, {
        "fiscal_titulo": "Engenheira Civil", "fiscal_conselho": "RNP",
        "fiscal_registro": "1234567890"})
    sessao_real.flush()
    assert svc.cabecalho(sessao_real, obra, _hoje())["fiscal_qualificacao"] \
        == "Engenheira Civil · RNP - 1234567890"


def test_o_conselho_da_contratada_tambem_e_conferido(sessao_real, obra):
    """A conferência era só do lado do fiscal — e aí o lado da contratada
    aceitaria "crea de bolso" numa folha que vai assinada."""
    from app.apps.erp.core import diario as svc

    with pytest.raises(ErroValidacao):
        svc.gravar_assinaturas(sessao_real, obra,
                               {"rt_conselho": "crea de bolso"})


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
    assert "CAU - A12345-6" in svc.cabecalho(
        sessao_real, obra, _hoje())["fiscal_qualificacao"]


def test_conselho_fora_da_lista_e_recusado(sessao_real, obra):
    """Digitado à mão sairiam "crea", "CREA/PE" e "Crea" na mesma obra."""
    from app.apps.erp.core import diario as svc

    with pytest.raises(ErroValidacao):
        svc.gravar_assinaturas(sessao_real, obra,
                               {"fiscal_conselho": "crea de bolso"})


def test_a_porta_grava_so_quem_assina_e_mais_nada(sessao_real, obra):
    """A alternativa seria dar `configurar` a quem lança o diário — e aí o
    valor do contrato e a tributação passariam junto.

    Os QUATRO campos de cada lado, mais os dois que são da obra: a ART, que
    sai impressa na linha da contratada, e o `crea_obra`, campo antigo de
    texto livre que ficou para não perder o que já estava digitado."""
    from app.apps.erp.core import diario as svc

    assert set(svc.CAMPOS_DA_ASSINATURA) == {
        "responsavel_tecnico", "rt_titulo", "rt_conselho", "rt_registro",
        "rt_linha_extra",
        "engenheiro_fiscal", "fiscal_titulo", "fiscal_conselho",
        "fiscal_registro", "fiscal_linha_extra",
        "crea_obra", "art_rrt"}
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
    assert "CREA - PE-180.442/D" in r["obra"]["fiscal_qualificacao"]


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


def test_a_janela_pede_QUATRO_campos_de_cada_lado_e_mais_nenhum():
    """⚠️ O TESTE QUE FALTAVA, e ele existe por dois erros meus no mesmo dia.

    Ele: *"Reitero, somente Profissional, Título, Conselho e Registro."* Eu
    deixei a empresa e o contratante na janela — *"meu, tu errou de novo. Eu
    falei que era pra ficar a empresa?"* — e, no conserto, ainda deixei a ART
    — *"eu falei que era pra ficar o número da ART?"*

    Oito campos, nem um a mais. Empresa, ART e contratante são do CADASTRO DA
    OBRA, e é de lá que a folha os lê.
    """
    janela = _janela_de_quem_assina()
    nomes = sorted(set(_re.findall(r'nome: "(\w+)"', janela)))
    assert nomes == sorted([
        "responsavel_tecnico", "rt_titulo", "rt_conselho", "rt_registro",
        "rt_linha_extra",
        "engenheiro_fiscal", "fiscal_titulo", "fiscal_conselho",
        "fiscal_registro", "fiscal_linha_extra"]), (
        f"a janela voltou a pedir campo que não é de quem assina: {nomes}")


def test_a_janela_pede_os_mesmos_quatro_campos_dos_dois_lados():
    """*"Reitero, somente Profissional, Título, Conselho e Registro."*

    Os rótulos têm de ser os MESMOS nos dois blocos: foi a diferença entre
    "Responsável técnico / CREA/CAU do responsável" de um lado e "Fiscal do
    contrato / Título / Conselho / Registro" do outro que ele enxergou."""
    janela = _janela_de_quem_assina()
    for rotulo in ('rotulo: "Profissional"', 'rotulo: "Título"',
                   'rotulo: "Conselho"', 'rotulo: "Registro"'):
        assert janela.count(rotulo) == 2, (
            f"{rotulo} tem de aparecer uma vez em cada lado da folha")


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


# ---------------------------------------------------------------------------
# O CARIMBO EM TRÊS LINHAS — desenhado por ele em 08/12/2026
# ---------------------------------------------------------------------------
def test_o_carimbo_sai_em_tres_linhas(sessao_real, obra):
    """Ele desenhou assim, e é exatamente nesta ordem:

        Nome
        Título
        Conselho - Registro
    """
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "responsavel_tecnico": "Fulano de Tal", "rt_titulo": "Engenheiro Civil",
        "rt_conselho": "CREA", "rt_registro": "PE-180.442/D"})
    sessao_real.flush()
    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["rt_carimbo"] == ["Fulano de Tal", "Engenheiro Civil",
                                 "CREA - PE-180.442/D", ""]


def test_a_quarta_linha_e_opcional_e_nasce_vazia(sessao_real, obra):
    """⚑ A EMPRESA E O ÓRGÃO NÃO ENTRAM SOZINHOS — eles saíam embaixo do
    carimbo por inércia, e ele mandou tirar duas vezes. Em vez de uma
    chavinha "mostrar a empresa", a quarta linha é LIVRE: *"coloca a quarta
    linha como opcional. Daí caso eu queira, coloco o órgão ou a empresa."*
    """
    from app.apps.erp.core import diario as svc

    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["rt_carimbo"][3] == "", "a quarta linha tem de nascer vazia"

    svc.gravar_assinaturas(sessao_real, obra, {
        "responsavel_tecnico": "Fulano de Tal", "rt_titulo": "Engenheiro Civil",
        "rt_conselho": "CREA", "rt_registro": "PE-180.442/D",
        "rt_linha_extra": "BWS Construções e Serviços Ltda",
        "fiscal_linha_extra": "Secretaria de Obras"})
    sessao_real.flush()
    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["rt_carimbo"] == ["Fulano de Tal", "Engenheiro Civil",
                                 "CREA - PE-180.442/D",
                                 "BWS Construções e Serviços Ltda"]
    assert cab["fiscal_carimbo"][3] == "Secretaria de Obras"


def test_o_carimbo_dos_dois_lados_tem_o_mesmo_formato(sessao_real, obra):
    """Mesmo assunto, mesmas três linhas — foi a divergência entre os dois
    lados que ele enxergou."""
    from app.apps.erp.core import diario as svc

    svc.gravar_assinaturas(sessao_real, obra, {
        "responsavel_tecnico": "Fulano de Tal", "rt_titulo": "Engenheiro Civil",
        "rt_conselho": "CREA", "rt_registro": "PE-180.442/D",
        "engenheiro_fiscal": "Beltrana de Tal",
        "fiscal_titulo": "Engenheira Civil", "fiscal_conselho": "CAU",
        "fiscal_registro": "A12345-6"})
    sessao_real.flush()
    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["rt_carimbo"] == ["Fulano de Tal", "Engenheiro Civil",
                                 "CREA - PE-180.442/D", ""]
    assert cab["fiscal_carimbo"] == ["Beltrana de Tal", "Engenheira Civil",
                                     "CAU - A12345-6", ""]


def test_linha_sem_dado_sai_vazia_e_nao_inventada(sessao_real, obra):
    """A folha é assinada à mão. Inventar o que não está cadastrado seria
    falsidade — por isso a linha vazia fica vazia."""
    from app.apps.erp.core import diario as svc

    cab = svc.cabecalho(sessao_real, obra, _hoje())
    assert cab["fiscal_carimbo"] == ["Eng. Beltrana de Tal", "", "", ""]
    assert cab["rt_carimbo"] == ["", "", "", ""]
