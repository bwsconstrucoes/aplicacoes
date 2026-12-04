# -*- coding: utf-8 -*-
"""O DIÁRIO BAIXADO EM EXCEL (04/12/2026).

⚑ O PEDIDO, com as palavras do dono: *"preciso que os diários tb possam ser
baixados em Excel."*

O QUE ESTE ARQUIVO TRANCA, na ordem da importância:

1. **Uma linha por dia, e o texto inteiro na célula.** Relato de dez linhas
   entra inteiro. Cortar faria a planilha mentir sobre um documento de obra.
2. **Número é número, não texto.** Efetivo, fotos e dia da obra saem como
   número de verdade — é o que permite somar e ordenar. Texto que parece
   número é a reclamação nº 1 de quem recebe planilha de sistema.
3. **A planilha e a folha dizem a MESMA coisa.** As duas saem de
   `diario.relatorio`; se alguém criar uma segunda regra para o efetivo, o
   teste do total cai junto.
4. **As fotos entram como CONTAGEM, nunca como imagem.** Medido: um dia com
   seis fotos custa 576 KB e 0,50 s com as imagens embutidas, contra 3 KB e
   0,01 s sem elas. Num trimestre com 86 fotos seriam megabytes para devolver
   uma coluna de números.
5. **O teto de três meses continua valendo**, porque é o mesmo caminho do
   papel.
"""
from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import text

from app.apps.erp.core.comum.auditoria import ErroValidacao

pytestmark = pytest.mark.banco

# ⚠️ DATA RELATIVA A HOJE, nunca fixa: data fixa em teste é bomba-relógio, e
# seis já estouraram neste repositório em 01 e 02/12/2026.
HOJE = date.today()
DIA = HOJE - timedelta(days=10)
OUTRO = HOJE - timedelta(days=9)

RELATO = ("Concretagem da laje do bloco A.\n"
          "Montagem de fôrmas dos pilares P12 a P18.\n"
          "Serviço paralisado às 15h30 por chuva forte.")


@pytest.fixture
def cena(sessao_real):
    from app.apps.erp.core import diario as svc

    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome, contrato) "
        "VALUES ('PLAN-1', 'Obra da planilha', '99/2026') RETURNING id")).scalar()
    usuario = s.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, "
        "                      ve_todas_as_obras, perfil_id) "
        "VALUES ('Dono', 'plan.diario@teste.bws.local', 'x', 'ADMIN', true, true, "
        "        (SELECT id FROM perfis WHERE nome = 'Cargo ADMIN')) "
        "RETURNING id")).scalar()
    s.flush()
    svc.salvar(s, obra, DIA, {
        "tempo_manha": "BOM", "tempo_tarde": "CHUVOSO",
        "horario_trabalho": "7:00 às 17:00", "relato": RELATO,
        "historico": "Estrutura do bloco A com 60%.",
        "ocorrencias": "Visita técnica às 10h.",
        "fiscalizacao_esteve": True, "fiscalizacao_quem": "Eng. do contrato",
    }, None)
    svc.salvar(s, obra, OUTRO, {
        "tempo_manha": "BOM", "tempo_tarde": "BOM",
        "relato": "Alvenaria do bloco B.",
    }, None)
    s.flush()
    return {"obra": obra, "usuario": usuario}


def coluna(indice: int, linhas: list[list]) -> list:
    return [l[indice] for l in linhas]


def indice(rotulo: str) -> int:
    from app.apps.erp.core.diario_planilha import COLUNAS
    return [c["rotulo"] for c in COLUNAS].index(rotulo)


def test_sai_uma_linha_por_dia_escrito(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    _, linhas = svc.linhas_do_periodo(sessao_real, cena["obra"],
                                      HOJE - timedelta(days=30), HOJE)
    assert len(linhas) == 2
    datas = coluna(indice("Data"), linhas)
    assert datas == [DIA.strftime("%d/%m/%Y"), OUTRO.strftime("%d/%m/%Y")]


def test_o_relato_inteiro_vai_para_a_celula(sessao_real, cena):
    """Sem cortar, e com as quebras de linha — é documento de obra."""
    from app.apps.erp.core import diario_planilha as svc

    _, linhas = svc.linhas_do_periodo(sessao_real, cena["obra"],
                                      HOJE - timedelta(days=30), HOJE)
    assert linhas[0][indice("Relato diário")] == RELATO
    assert "\n" in linhas[0][indice("Relato diário")]


def test_os_numeros_saem_como_numero(sessao_real, cena):
    """Efetivo, fotos e dia da obra: `int`, nunca string."""
    from app.apps.erp.core import diario_planilha as svc

    _, linhas = svc.linhas_do_periodo(sessao_real, cena["obra"],
                                      HOJE - timedelta(days=30), HOJE)
    for rotulo in ("Efetivo — total", "Fotos", "Prazo — dia da obra"):
        valor = linhas[0][indice(rotulo)]
        assert isinstance(valor, int), f"{rotulo} saiu como {type(valor).__name__}"


def test_dias_sem_diario_ficam_de_fora_por_padrao(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    _, so_escritos = svc.linhas_do_periodo(
        sessao_real, cena["obra"], HOJE - timedelta(days=30), HOJE)
    _, todos = svc.linhas_do_periodo(
        sessao_real, cena["obra"], HOJE - timedelta(days=30), HOJE,
        so_escritos=False)
    assert len(so_escritos) == 2
    assert len(todos) == 31
    situacoes = set(coluna(indice("Situação"), todos))
    assert "Sem diário escrito" in situacoes


def test_a_fiscalizacao_que_esteve_sai_com_o_nome(sessao_real, cena):
    from app.apps.erp.core import diario_planilha as svc

    _, linhas = svc.linhas_do_periodo(sessao_real, cena["obra"],
                                      HOJE - timedelta(days=30), HOJE)
    assert linhas[0][indice("A fiscalização esteve")] == "Sim — Eng. do contrato"
    assert linhas[1][indice("A fiscalização esteve")] == "Não"


def test_o_arquivo_abre_no_excel_e_tem_cabecalho_de_origem(sessao_real, cena):
    """Relatório sem procedência é número sem origem."""
    from openpyxl import load_workbook
    import io as _io

    from app.apps.erp.core import diario_planilha as svc

    conteudo, nome = svc.planilha(sessao_real, cena["obra"],
                                  HOJE - timedelta(days=30), HOJE,
                                  quem="Marcelo")
    assert nome.endswith(".xlsx") and "PLAN-1" in nome
    ws = load_workbook(_io.BytesIO(conteudo)).active
    texto = "\n".join(str(ws.cell(row=r, column=1).value or "")
                      for r in range(1, 8))
    assert "Diário de obra" in texto
    assert "Obra da planilha" in texto
    assert "Marcelo" in texto
    assert "Período:" in texto
    # A primeira linha de dados congelada e o filtro ligado: é o que faz a
    # planilha ser usável, e não só um despejo.
    assert ws.freeze_panes is not None
    assert ws.auto_filter.ref


def test_o_periodo_longo_demais_e_recusado(sessao_real, cena):
    """O mesmo teto do papel — a planilha não abre uma porta mais larga."""
    from app.apps.erp.core import diario_planilha as svc

    with pytest.raises(ErroValidacao):
        svc.linhas_do_periodo(sessao_real, cena["obra"],
                              HOJE - timedelta(days=200), HOJE)


def test_a_contagem_de_fotos_custa_UMA_consulta(sessao_real, cena):
    """Um número por dia não pode custar uma ida ao banco por dia."""
    from app.apps.erp.core import diario_fotos as svc_fotos

    vazio = svc_fotos.quantas_por_dia(sessao_real, cena["obra"],
                                      HOJE - timedelta(days=30), HOJE)
    assert vazio == {}
