# -*- coding: utf-8 -*-
"""Cargo, tipo de contrato e admissão (ou início) em toda tela e relatório de
pagamento (04/12/2026). O dono: *"tudo que envolve pagamento, eu quero que tenha o
nome da pessoa e que tenha o cargo, tenha a data de admissão dela ou a data de início,
no caso para o diarista, e o tipo de contrato também."* Dados inventados."""
import datetime as dt

import pytest


def test_o_TEXTO_da_linha_de_baixo_do_nome():
    from app.apps.analisesps.colaboradores import resumo_cadastral_texto as t
    clt = {"cargo": "PEDREIRO", "contrato": "CLT", "admissao": dt.date(2025, 2, 3),
           "inicio": dt.date(2025, 1, 20)}
    assert t(clt) == "PEDREIRO · CLT · admissão 03/02/2025"
    assert t(clt, diarista=True) == "PEDREIRO · CLT · início 20/01/2025 · admissão 03/02/2025"
    so_inicio = {"cargo": "SERVENTE", "contrato": "Diária", "admissao": None,
                 "inicio": dt.date(2026, 11, 10)}
    assert t(so_inicio) == "SERVENTE · Diária · início 10/11/2026"
    assert t({"cargo": "", "contrato": "", "admissao": None, "inicio": None}) == ""
    assert t(None) == ""
    # 09/12/2026: o desligamento também.
    saiu = {**clt, "saida": dt.date(2026, 11, 30)}
    assert t(saiu) == "PEDREIRO · CLT · admissão 03/02/2025 · desligamento 30/11/2026"


@pytest.mark.banco
def test_UMA_consulta_por_pedido_e_o_excel_traz_as_colunas(banco_analisesps):
    from flask import Flask
    from app.apps.analisesps import colaboradores, folha_relatorio as fr
    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        conn.execute("INSERT INTO analisesps.colaborador (cpf, nome, cargo, tipo_contrato, "
                     " data_admissao, data_inicio) VALUES (?, ?, ?, ?, ?, ?)",
                     ("11122233344", "FULANO", "PEDREIRO", "CLT", dt.date(2025, 2, 3), None))
        conn.commit()
    app = Flask(__name__)
    with app.app_context():
        assert colaboradores.quem_e("111.222.333-44") == "PEDREIRO · CLT · admissão 03/02/2025"
        with conexao() as conn:                       # guardado: não relê no mesmo pedido
            conn.execute("UPDATE analisesps.colaborador SET cargo = 'OUTRO'")
            conn.commit()
        assert colaboradores.quem_e("11122233344").startswith("PEDREIRO")
    with app.app_context():
        assert colaboradores.quem_e("11122233344").startswith("OUTRO")
        import io
        from openpyxl import load_workbook
        dados = fr.montar({"folha": {"competencia": "11/2026"}, "pessoas": [
            {"entra": True, "cpf": "11122233344", "nome_na_tela": "FULANO", "valor": "100.00",
             "por_obra": [], "situacao_rotulo": "ok"}], "totais": {"pessoas": 1},
            "filtros": {}}, {})
        aba = load_workbook(io.BytesIO(fr.excel(dados)))["Pessoas"]
        linha = dict(zip([c.value for c in aba[1]], [c.value for c in aba[2]]))
        assert linha["Função"] == "OUTRO" and linha["Tipo de contrato"] == "CLT"
        assert linha["Admissão"] == "03/02/2025" and linha["Início"] in ("", None)
