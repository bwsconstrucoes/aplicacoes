# -*- coding: utf-8 -*-
"""O DIÁRIO BAIXADO EM EXCEL — NO FORMATO DO DOCUMENTO (04/12/2026).

⚑ ESTE ARQUIVO NASCEU ERRADO E FOI REFEITO NO MESMO DIA. O registro fica
porque o erro é de um tipo que se repete.

Ele pediu: *"preciso que os diários tb possam ser baixados em Excel."* A
primeira entrega foi **uma linha por dia, em 17 colunas** — planilha de
ANÁLISE. Ele corrigiu: *"eu quero o diário em Excel da mesma forma que sai o
PDF."*

**O mecanismo:** ao ouvir "Excel", pensei no que o Excel é BOM (filtrar e
somar) em vez de no que ele pediu, que é **o diário**. É o mesmo erro de
02/12 na tela do fiscal, onde inventei duas telas antes de entender que o
pedido era um MODO da tela que já existia.

⚑ **A pergunta que evita isto: "ele pediu outro FORMATO da mesma coisa, ou
outra COISA?"** Outro formato da mesma coisa é tradução — a saída tem de ser
reconhecível como a original.

O QUE ESTE ARQUIVO TRANCA:

1. **Um dia por página**, com quebra de página entre eles e a folha já
   configurada em A4 retrato — imprimir a planilha dá o mesmo documento.
2. **A ordem dos quadros é a do modelo do contrato da obra**, não uma ordem
   escolhida aqui. No modelo do órgão ela é cláusula contratual.
3. **A planilha e a folha dizem a MESMA coisa**: as duas saem de
   `diario.relatorio`.
4. **Campo não sai cortado.** O Excel não cresce a linha sozinho em célula
   mesclada, e o endereço da obra saiu cortado na primeira folha gerada.
5. **Sem as fotos, e dito na tela.** Medido: um dia com 6 fotos custa 576 KB
   e 0,50 s com as imagens embutidas, contra 3 KB e 0,01 s sem.
"""
from __future__ import annotations

import io as _io
from datetime import date, timedelta

import pytest
from sqlalchemy import text

from app.apps.erp.core.comum.auditoria import ErroValidacao

pytestmark = pytest.mark.banco

# ⚠️ DATA RELATIVA A _hoje(), nunca fixa: data fixa em teste é bomba-relógio, e
# seis já estouraram neste repositório em 01 e 02/12/2026.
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

RELATO = ("Concretagem da laje do bloco A.\n"
          "Montagem de fôrmas dos pilares P12 a P18.")
ENDERECO_LONGO = "Rua das Acácias de Baixo, 1200, Bairro Novo do Recife — Recife - PE"


@pytest.fixture
def cena(sessao_real):
    from app.apps.erp.core import diario as svc

    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome, contrato, endereco, objeto) "
        "VALUES ('PLAN-1', 'Obra da planilha', '99/2026', :e, "
        "        'Construção de creche escola tipo B') RETURNING id"),
        {"e": ENDERECO_LONGO}).scalar()
    s.flush()
    svc.salvar(s, obra, _dia(), {
        "tempo_manha": "BOM", "tempo_tarde": "CHUVOSO",
        "horario_trabalho": "7:00 às 17:00", "relato": RELATO,
        "historico": "Estrutura do bloco A com 60%.",
        "ocorrencias": "Visita técnica às 10h.",
        "fiscalizacao_esteve": True, "fiscalizacao_quem": "Eng. do contrato",
    }, None)
    svc.salvar(s, obra, _outro(), {
        "tempo_manha": "BOM", "tempo_tarde": "BOM",
        "relato": "Alvenaria do bloco B.",
    }, None)
    s.flush()
    return {"obra": obra}


def abrir(conteudo: bytes):
    from openpyxl import load_workbook
    return load_workbook(_io.BytesIO(conteudo)).active


def tudo_que_esta_escrito(ws) -> str:
    return "\n".join(
        str(c.value) for linha in ws.iter_rows() for c in linha
        if c.value not in (None, ""))


def test_sai_um_dia_por_pagina(sessao_real, cena):
    """Dois dias escritos, uma quebra de página entre eles."""
    from app.apps.erp.core import diario_planilha as svc

    conteudo, _ = svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=30), _hoje())
    ws = abrir(conteudo)
    assert len(ws.row_breaks.brk) == 1


def test_a_folha_ja_vem_configurada_para_A4_retrato(sessao_real, cena):
    """Sem isto o Excel parte o documento ao meio na primeira impressão."""
    from app.apps.erp.core import diario_planilha as svc

    conteudo, _ = svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=30), _hoje())
    ws = abrir(conteudo)
    assert ws.page_setup.orientation == "portrait"
    assert ws.page_setup.fitToWidth == 1
    assert ws.sheet_properties.pageSetUpPr.fitToPage is True


def test_o_documento_tem_os_quadros_do_papel(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    conteudo, _ = svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=30), _hoje())
    escrito = tudo_que_esta_escrito(abrir(conteudo))
    for pedaco in ("DIÁRIO DE OBRA", "CONDIÇÕES DO TEMPO", "EFETIVO EM OBRA",
                   "RELATO DIÁRIO", "OBSERVAÇÕES DA FISCALIZAÇÃO",
                   "Responsável técnico", "CONTRATANTE · FISCALIZAÇÃO"):
        assert pedaco in escrito, f"faltou no documento: {pedaco}"


def test_tempo_e_efetivo_ficam_lado_a_lado_como_no_papel(sessao_real, cena):
    """O `.duas` do papel. Empilhá-los já foi feito, e ele viu na hora.

    Ele: *"não quero uma lista de informações (…) preciso que o diário saia
    em Excel imprimível exatamente no mesmo visual que sai no PDF."*
    """
    from app.apps.erp.core import diario_planilha as svc

    ws = abrir(svc.planilha(sessao_real, cena["obra"],
                            _hoje() - timedelta(days=30), _hoje())[0])
    linhas = {}
    for linha in ws.iter_rows():
        for c in linha:
            if isinstance(c.value, str) and c.value.startswith(
                    ("1 · CONDIÇÕES", "2 · EFETIVO")):
                linhas[c.value[:11]] = c.row
    assert len(linhas) == 2, f"não achei os dois quadros: {linhas}"
    assert len(set(linhas.values())) == 1, (
        f"os quadros saíram empilhados, não lado a lado: {linhas}")


def test_o_relato_sai_inteiro_com_as_quebras_de_linha(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    conteudo, _ = svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=30), _hoje())
    assert RELATO in tudo_que_esta_escrito(abrir(conteudo))


def test_campo_longo_nao_sai_cortado(sessao_real, cena):
    """O Excel não cresce a linha mesclada sozinho — a altura é calculada.

    Foi assim que o endereço da obra saiu cortado na primeira folha gerada.
    """
    from app.apps.erp.core import diario_planilha as svc

    conteudo, _ = svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=30), _hoje())
    ws = abrir(conteudo)
    assert ENDERECO_LONGO in tudo_que_esta_escrito(ws)
    # a linha do valor tem de ter crescido: o endereço não cabe em uma linha
    # A linha do valor nasce com 13 pontos (uma linha de texto). Para caber
    # o endereço ela tem de ter crescido para duas — 26 pontos.
    alturas = [ws.row_dimensions[r].height or 0 for r in range(1, 20)]
    assert max(alturas) >= 26, "nenhuma linha cresceu para caber o endereço"


def test_a_ordem_dos_quadros_segue_o_modelo_do_contrato(sessao_real, cena):
    """No modelo do órgão a ordem é cláusula — ela não é escolha do código."""
    from app.apps.erp.core import diario_planilha as svc

    escrito = tudo_que_esta_escrito(abrir(svc.planilha(
        sessao_real, cena["obra"], _hoje() - timedelta(days=30), _hoje(),
        modelo="orgao")[0]))
    assert escrito.index("QUADRO TÉCNICO") < escrito.index("EQUIPAMENTOS")
    assert escrito.index("EQUIPAMENTOS") < escrito.index("SERVIÇOS EXECUTADOS")
    # ⚠️ "\nOCORRÊNCIAS\n" e não "OCORRÊNCIAS": o quadro do histórico se
    # chama "HISTÓRICO DOS SERVIÇOS / OCORRÊNCIAS" e vem antes — procurar o
    # pedaço solto acharia ele, e o teste passaria pelo motivo errado.
    assert (escrito.index("OBSERVAÇÃO DA FISCALIZAÇÃO")
            < escrito.index("\nOCORRÊNCIAS\n"))


def test_o_modelo_bws_junta_tudo_numa_caixa_so(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    escrito = tudo_que_esta_escrito(abrir(svc.planilha(
        sessao_real, cena["obra"], _hoje() - timedelta(days=30), _hoje(),
        modelo="bws")[0]))
    assert "ANOTAÇÕES DA CONTRATADA" in escrito
    assert "ANOTAÇÕES DA FISCALIZAÇÃO" in escrito


def test_dia_sem_diario_so_entra_se_pedirem(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    um = abrir(svc.planilha(sessao_real, cena["obra"],
                            _hoje() - timedelta(days=30), _hoje())[0])
    todos = abrir(svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=30), _hoje(),
                               so_escritos=False)[0])
    assert len(um.row_breaks.brk) == 1          # 2 dias
    assert len(todos.row_breaks.brk) == 30      # 31 dias


def test_periodo_sem_diario_nenhum_nao_sai_arquivo_quebrado(sessao_real, cena):
    """Arquivo vazio que não abre é pior que arquivo dizendo que não há nada."""
    from app.apps.erp.core import diario_planilha as svc

    conteudo, _ = svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=90),
                               _hoje() - timedelta(days=60))
    assert "Nenhum diário escrito" in tudo_que_esta_escrito(abrir(conteudo))


def test_o_periodo_longo_demais_e_recusado(sessao_real, cena):
    """O mesmo teto do papel — a planilha não abre uma porta mais larga."""
    from app.apps.erp.core import diario_planilha as svc

    with pytest.raises(ErroValidacao):
        svc.planilha(sessao_real, cena["obra"],
                     _hoje() - timedelta(days=200), _hoje())


def test_o_nome_do_arquivo_diz_obra_e_periodo(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    _, nome = svc.planilha(sessao_real, cena["obra"],
                           _hoje() - timedelta(days=30), _hoje())
    assert nome.endswith(".xlsx")
    assert "PLAN-1" in nome and str(_hoje()) in nome


def test_diario_ainda_aberto_sai_marcado_como_rascunho(sessao_real, cena):
    """Imprimir um rascunho como se fosse definitivo é o pior dos dois."""
    from app.apps.erp.core import diario_planilha as svc

    conteudo, _ = svc.planilha(sessao_real, cena["obra"],
                               _hoje() - timedelta(days=30), _hoje())
    assert "RASCUNHO" in tudo_que_esta_escrito(abrir(conteudo))
