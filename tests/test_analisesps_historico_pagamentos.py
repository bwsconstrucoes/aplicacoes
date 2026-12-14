# -*- coding: utf-8 -*-
"""O histórico de pagamentos (09/12/2026): tudo o que a folha já gerou, por pessoa,
obra e natureza, com filtro, grupo e Excel. Dados inventados."""
import datetime as dt
import io
import json
from decimal import Decimal as D

import pytest
from werkzeug.datastructures import MultiDict

from app.apps.analisesps import historico_pagamentos as hp

QUANDO = dt.datetime(2026, 11, 5, 10, 0)


def _g(i, verbas, tipo="quinzena", ano=2026, mes=11, em=QUANDO):
    return {"id": i, "ano": ano, "mes": mes, "tipo": tipo, "verbas": verbas,
            "criado_em": em, "criado_por": "MARCELO"}


def test_a_natureza_de_cada_verba():
    assert hp.natureza_da_verba("folha") == "folha"
    assert hp.natureza_da_verba("complementar2") == "folha_complementar"
    assert hp.natureza_da_verba("diaria_c1.11222333000181") == "diaria_complementar"
    assert hp.natureza_da_verba("alimentacao.11222333000181") == "alimentacao"
    assert hp.natureza_da_verba("viasp") == "viasp"


def test_as_tres_fontes_viram_uma_lista_so():
    geracoes = [_g(1, "folha+alimentacao", "fim_de_mes"), _g(2, "dc"), _g(3, "avulso"),
                _g(4, "viasp"), _g(5, "folha", "fim_de_mes", em=QUANDO + dt.timedelta(days=1)),
                _g(6, "transporte")]          # sem fechamento no período: fica fora
    fechamentos = [
        (2026, 11, "fim_de_mes", "folha", "00000000191", "ANA", "obra a", 20, "1500.00", "ponto"),
        (2026, 11, "fim_de_mes", "folha", "00000000191", "ANA", "OBRA B", 5, "500.00", "regra"),
        (2026, 11, "fim_de_mes", "alimentacao", "00000000191", "ANA", "OBRA A", 20, "300", "ponto"),
        (2026, 11, "quinzena", "diaria", "00000000272", "BIA", "OBRA C", 3, "300", "ponto")]
    lotes_dc = [(2, "00000000353", "CAIO", "OBRA A", "50024", "Combustível", "80.00")]
    lotes_meta = {3: {"tipo_despesa": "Prêmio", "linhas": [
                     {"cpf": "00000000191", "nome": "ANA", "obra": "OBRA A", "conta": "50024",
                      "valor": "100"}]},
                  4: {"linhas": [{"cpf": "00000000434", "nome": "DUDA", "obra": "OBRA D",
                                  "conta": "", "valor": "2000"}]}}
    linhas = hp.montar_linhas(geracoes, fechamentos, lotes_dc, lotes_meta, {"OBRA A": "50024"})
    por = {(l["natureza"], l["nome"], l["obra"]): l for l in linhas}
    assert set(por) == {("folha", "ANA", "OBRA A"), ("folha", "ANA", "OBRA B"),
                        ("alimentacao", "ANA", "OBRA A"), ("dc", "CAIO", "OBRA A"),
                        ("avulso", "ANA", "OBRA A"), ("viasp", "DUDA", "OBRA D")}, \
        "a diária sem geração no log não foi paga"
    folha = por[("folha", "ANA", "OBRA A")]
    assert folha["pago_em"] == QUANDO, "gerar de novo não duplica: vale a primeira geração"
    assert folha["conta"] == "50024" and folha["valor"] == D("1500.00") and folha["dias"] == 20
    assert folha["rotulo_natureza"] == "Folha da contabilidade"
    assert por[("dc", "CAIO", "OBRA A")]["detalhe"] == "Combustível"
    assert por[("avulso", "ANA", "OBRA A")]["detalhe"] == "Prêmio"
    assert por[("viasp", "DUDA", "OBRA D")]["rotulo_natureza"] == "Pagamento via SP"


def _linhas():
    return hp.montar_linhas(
        [_g(1, "folha", "fim_de_mes"), _g(2, "diaria", ano=2026, mes=10)],
        [(2026, 11, "fim_de_mes", "folha", "00000000191", "ANA", "OBRA A", 20, "1500", ""),
         (2026, 11, "fim_de_mes", "folha", "00000000272", "BIA", "OBRA B", 20, "900", ""),
         (2026, 10, "quinzena", "diaria", "00000000272", "BIA", "OBRA A", 3, "300", "")],
        [], {}, {})


def test_o_filtro_da_lateral_e_os_grupos():
    linhas = _linhas()
    so_a = hp.filtrar(linhas, MultiDict([("obra", "OBRA A")]))
    assert {l["nome"] for l in so_a["linhas"]} == {"ANA", "BIA"} and so_a["filtrando"]
    assert ("OBRA A", "OBRA A (2)") in so_a["opcoes"]["obra"], "a opção diz quantas há"
    bia = hp.filtrar(linhas, MultiDict([("q", "bia"), ("natureza", "Diárias")]))
    assert [l["valor"] for l in bia["linhas"]] == [D("300.00")]
    por_obra = hp.agrupar(linhas, "obra")
    assert [(g["rotulo"], g["total"], g["pessoas"]) for g in por_obra] == [
        ("OBRA A", D("1800.00"), 2), ("OBRA B", D("900.00"), 1)]
    por_comp = hp.agrupar(linhas, "competencia")
    assert [g["rotulo"] for g in por_comp] == ["11/2026", "10/2026"]
    t = hp.totais(linhas)
    assert t["total"] == D("2700.00") and t["pessoas"] == 2 and t["obras"] == 2


def test_o_excel_leva_as_linhas_e_o_resumo():
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(hp.planilha(_linhas(), "obra", "Teste")))
    assert wb.sheetnames == ["Pagamentos", "Resumo"]
    cab = [c.value for c in wb["Pagamentos"][3]]
    assert {"Natureza", "Obra", "Admissão", "Desligamento", "Valor"} <= set(cab)
    resumo = [r for r in wb["Resumo"].iter_rows(min_row=4, values_only=True)]
    assert resumo[0][0] == "OBRA A" and resumo[-1][0] == "Total" and resumo[-1][3] == 2700.0


def test_o_periodo_padrao_sao_os_tres_ultimos_meses():
    assert hp.periodo_padrao(dt.date(2026, 2, 10)) == ((2025, 12), (2026, 2))


# ---------------------------------------------------------------------------
# Com banco: a diária gerada aparece no histórico, com o cadastro
# ---------------------------------------------------------------------------
from tests.test_analisesps_folha_diaristas import (DIARISTA, _drive_falso,  # noqa: E402,F401
                                                    banco_diaristas, fd)
from tests._feriados_do_ponto import _schema_ponto2, feriados_ponto  # noqa: E402,F401
from tests.test_analisesps_telas import _como_mestre, app  # noqa: E402,F401


@pytest.mark.banco
def test_o_que_foi_gerado_aparece_no_historico_e_na_tela(banco_diaristas, monkeypatch, app):
    from app.apps.analisesps import folha_pagamento as fp
    from app.apps.analisesps.db import conexao
    _drive_falso(monkeypatch)
    assert hp.ler((2026, 9), (2026, 9)) == [], "nada gerado, nada pago"
    fp.gerar_direto("diaria", {"ano": 2026, "mes": 9, "periodo": "quinzena"}, "somapay",
                    quem="MARCELO")
    # Um avulso guardado do jeito que a geração guarda (o lote no meta).
    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO analisesps.folha_arquivo_gerado (ano, mes, tipo, destino, verbas, "
            " conta, nome_arquivo, pessoas, total, criado_por) VALUES "
            " (2026, 9, 'quinzena', 'analise', 'avulso', '', 'x', 1, 50, 'MARCELO') RETURNING id")
        gid = cur.fetchone()[0]
        cur.close()
        conn.execute("INSERT INTO analisesps.meta (chave, valor) VALUES (?, ?)",
                     (f"pagamento_avulso_lote:{gid}", json.dumps({
                         "tipo_despesa": "Prêmio", "linhas": [{"cpf": DIARISTA, "nome": "DIARISTA UM",
                                                               "obra": "CREPEOLINDA", "conta": "50024",
                                                               "valor": "50.00"}]})))
        conn.commit()
    linhas = hp.ler((2026, 9), (2026, 9))
    naturezas = {(l["natureza"], l["cpf"]): l for l in linhas}
    diaria = naturezas[("diaria", DIARISTA)]
    assert diaria["valor"] == D("330.00") and diaria["obra"] == "CREPEOLINDA"
    assert diaria["cargo"] == "SERVENTE" and diaria["situacao"] == "ativo"
    assert naturezas[("avulso", DIARISTA)]["valor"] == D("50.00")
    c = _como_mestre(app)
    html = c.get("/analisesps/folha/historico?de=2026-09&ate=2026-09").get_data(as_text=True)
    assert "Histórico de pagamentos" in html and "DIARISTA UM" in html
    assert "Diárias" in html and "Pagamento avulso" in html and "380,00" in html
    assert 'class="link-btn nome-pessoa abrir-ficha"' in html
    so = c.get("/analisesps/folha/historico?de=2026-09&ate=2026-09&natureza=Pagamento+avulso"
               "&agrupar=obra").get_data(as_text=True)
    assert "50,00" in so and "380,00" not in so.split("Pagamentos <small>")[1]
    r = c.get("/analisesps/folha/historico.xlsx?de=2026-09&ate=2026-09")
    assert r.status_code == 200 and r.data[:2] == b"PK"
