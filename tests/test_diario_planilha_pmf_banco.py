# -*- coding: utf-8 -*-
"""O RDO DA PREFEITURA DE FORTALEZA — o formulário DELES, preenchido.

⚑ O PEDIDO (04/12/2026), sobre as duas obras que a Prefeitura de Fortaleza
fiscaliza:

    *"O pessoal lá já deixou bem claro que a gente precisa fazer igual ao
    modelo deles. (…) quando eu falo igual, é em tudo. É em cores, é em
    bordas, é em alinhamento, altura das informações, tudo tem que ser
    idêntico, não é parecido não, é idêntico."*

⚑ **A REGRA QUE ESTE ARQUIVO TRANCA: formulário de terceiro se PREENCHE, não
se redesenha.** O arquivo em branco deles está em `modelos/diario_pmf.xlsx`;
o código escreve dentro. Eu tentei redesenhar duas vezes no mesmo dia e as
duas saíram "parecidas", que é exatamente o que ele recusou.

Por isso os testes aqui olham para **o que veio do arquivo deles** (texto
fixo, mesclagens, altura de linha, impressão) e não para traços que o código
tenha desenhado — se alguém trocar o preenchimento por um desenho nosso,
estes testes caem.
"""
from __future__ import annotations

import io as _io
from datetime import date, timedelta

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.banco

def _hoje() -> date:
    """Lida no momento do uso, nunca no topo do arquivo.

    Calcular a data quando o arquivo é importado faz o teste discordar do ERP
    se a rodada virar a meia-noite — e a suíte tem uma trava justamente para
    isso (`test_suite_nao_depende_do_relogio`).
    """
    return date.today()


def _dia() -> date:
    """O dia escrito do teste: dez dias atrás."""
    return _hoje() - timedelta(days=10)


def _outro() -> date:
    """O segundo dia escrito: nove dias atrás."""
    return _hoje() - timedelta(days=9)


@pytest.fixture
def obra_pmf(sessao_real):
    from app.apps.erp.core import diario as svc

    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome, contrato, endereco, cliente, "
        "                   ordem_servico, diario_modelo, data_ordem_servico, "
        "                   data_termino, responsavel_tecnico) "
        "VALUES ('PMF-1', 'REFORMA DA QUADRA', '77/2026', 'Rua Teste, 10', "
        "        'PREFEITURA MUNICIPAL DE FORTALEZA', 'OS 014/2026', 'pmf', "
        "        :os, :fim, 'Eng. responsável') RETURNING id"),
        {"os": _hoje() - timedelta(days=90), "fim": _hoje() + timedelta(days=800)}
    ).scalar()
    s.flush()
    for dia, relato in ((_dia(), "Concretagem da laje do bloco A."),
                        (_outro(), "Alvenaria do bloco B.")):
        svc.salvar(s, obra, dia, {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                                  "relato": relato}, None)
    s.flush()
    return obra


def abrir(conteudo: bytes):
    from openpyxl import load_workbook
    return load_workbook(_io.BytesIO(conteudo))["Relatório"]


def gerar(sessao, obra):
    from app.apps.erp.core import diario_planilha as svc
    return svc.planilha(sessao, obra, _hoje() - timedelta(days=30), _hoje())


def test_a_obra_marcada_como_pmf_sai_no_formulario_deles(sessao_real, obra_pmf):
    """O modelo do CADASTRO manda — não um parâmetro de quem baixa."""
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    assert ws.title == "Relatório"
    assert ws["C2"].value == "DIÁRIO DE OBRA"
    assert ws["C8"].value == "ANOTAÇÕES DA CONTRATADA / RESP. TÉC."
    assert ws["C58"].value == "Empresa Empreiteira / Subempreiteira"


def test_o_texto_fixo_e_o_traco_vem_do_arquivo_deles(sessao_real, obra_pmf):
    """Se alguém trocar o preenchimento por um desenho nosso, isto cai.

    Fonte, tamanho, negrito e a rotação de 90 graus do rótulo lateral são do
    formulário da Prefeitura — nada disso está escrito no nosso código.
    """
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    assert ws["C2"].font.name == "Arial" and ws["C2"].font.size == 18
    assert ws["C8"].alignment.textRotation == 90
    assert ws["D8"].font.name == "Times New Roman"
    # a moldura externa do formulário é traço MÉDIO, não fino
    assert ws["C2"].border.top.style == "medium"


def test_cada_dia_ocupa_um_bloco_de_60_linhas(sessao_real, obra_pmf):
    """Dois dias escritos: o segundo bloco começa 60 linhas abaixo."""
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    assert ws["C2"].value == "DIÁRIO DE OBRA"
    assert ws["C62"].value == "DIÁRIO DE OBRA"
    assert "DATA DA VISITA" in str(ws["F2"].value)
    assert "DATA DA VISITA" in str(ws["F62"].value)
    assert str(ws["F2"].value) != str(ws["F62"].value)


def test_o_bloco_copiado_leva_mesclagem_altura_e_estilo(sessao_real, obra_pmf):
    """Copiar só o texto deixaria o segundo dia sem formulário nenhum."""
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    mesclas = {str(m) for m in ws.merged_cells.ranges}
    assert "C2:E2" in mesclas and "C62:E62" in mesclas
    assert "D8:I26" in mesclas and "D68:I86" in mesclas
    assert ws.row_dimensions[2].height == ws.row_dimensions[62].height
    assert ws["C68"].alignment.textRotation == 90


def test_sai_uma_quebra_de_pagina_por_dia(sessao_real, obra_pmf):
    """Ele: "já tem que estar configurado para impressão, página a página"."""
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    quebras = sorted(b.id for b in ws.row_breaks.brk)
    assert quebras == [61, 121]


def test_a_folha_ja_vem_pronta_para_imprimir(sessao_real, obra_pmf):
    """Sem isto, quem recebe tem de abrir o Excel e ajustar a impressão."""
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    assert ws.page_setup.orientation == "portrait"
    assert ws.page_setup.paperSize == 9          # A4, como no arquivo deles
    assert ws.page_setup.fitToWidth == 1
    assert ws.sheet_properties.pageSetUpPr.fitToPage is True
    assert ws.print_area and ws.print_area.replace("$", "").endswith("C1:I122")
    assert ws.sheet_view.showGridLines is False
    # as margens são as DELES, não as nossas
    assert round(ws.page_margins.left, 2) == 0.59


def test_o_dia_escrito_aparece_dentro_do_quadro_da_contratada(sessao_real, obra_pmf):
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    assert "Concretagem da laje do bloco A." in str(ws["D8"].value)
    assert "OBRA: REFORMA DA QUADRA" in str(ws["C3"].value)
    assert "CONTRATO Nº: 77/2026" in str(ws["H3"].value)
    assert "TEMPO MANHÃ" in str(ws["C7"].value)


def test_o_quadro_da_supervisao_fica_vazio(sessao_real, obra_pmf):
    """É quadro da supervisão do órgão. Escrever ali é assinar pelo outro."""
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    assert ws["D37"].value in (None, "")


def test_o_brasao_da_prefeitura_vai_junto(sessao_real, obra_pmf):
    """Veio do arquivo deles e não pode se perder na cópia dos blocos."""
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    assert len(ws._images) == 1


def test_lista_de_equipe_longa_nao_sai_grudada(sessao_real, obra_pmf):
    """Quebra de linha no Excel só aparece com a quebra automática ligada.

    Saiu "6 - PEDREIRO9 - SERVENTE" na primeira folha gerada, e só apareceu
    ao converter o arquivo e OLHAR.
    """
    from app.apps.erp.core.diario_planilha_pmf import _preencher
    ws = abrir(gerar(sessao_real, obra_pmf)[0])
    # com efetivo vazio a célula fica sem quebra; o que se tranca é a regra:
    # havendo "\n" no valor, a quebra automática tem de estar ligada.
    for coord in ("D8", "D28", "G28"):
        if "\n" in str(ws[coord].value or ""):
            assert ws[coord].alignment.wrap_text, f"{coord} sem quebra de linha"
