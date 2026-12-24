# -*- coding: utf-8 -*-
"""
O relatório em Excel da AUDITORIA DE CONCILIAÇÃO (22/12/2026), por conta ou de
todas: resumo mensal, lacunas (no banco e não no OMIE), possíveis erros (no
OMIE e não no banco), valores diferentes, extratos a baixar e casamentos à mão.

Datas e valores vão como CÉLULA de data e de número, não como texto — é o que
deixa somar e filtrar no Excel. Escrito em `write_only`: a linha vai para o
arquivo e sai da memória.
"""
from __future__ import annotations

import io

from . import auditoria_conciliacao as aud

FORMATO_DATA = "DD/MM/YYYY"
FORMATO_MES = "MM/YYYY"
FORMATO_VALOR = "#,##0.00;[Red]-#,##0.00"


def planilha(contas_ids: list) -> bytes:
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from openpyxl.styles import Font

    livro = Workbook(write_only=True)
    negrito = Font(bold=True)

    def celula(aba, valor, formato=None, forte=False):
        c = WriteOnlyCell(aba, value=valor)
        if formato:
            c.number_format = formato
        if forte:
            c.font = negrito
        return c

    def cabecalho(aba, nomes):
        aba.append([celula(aba, n, forte=True) for n in nomes])

    contas = {c["id"]: c for c in aud.contas()}

    resumo = livro.create_sheet("Resumo mensal")
    cabecalho(resumo, ["Conta", "Mês", "Situação", "Extrato", "Dias sem extrato",
                       "Saldo banco", "Prova do saldo", "Saldo OMIE", "OMIE lido em",
                       "Diferença (OMIE − banco)", "Variação do mês", "Resíduo",
                       "Casados", "Só no banco (qtd)", "Só no banco (valor)",
                       "Só no OMIE (qtd)", "Só no OMIE (valor)", "Valor diferente (qtd)",
                       "Valor diferente (soma)", "Sugestões", "Mudou no OMIE"])
    lacunas = livro.create_sheet("Lacunas (banco)")
    erros = livro.create_sheet("Possíveis erros (OMIE)")
    for aba in (lacunas, erros):
        cabecalho(aba, ["Conta", "Mês", "Data", "Valor", "Histórico", "Causa provável",
                        "Evidência", "Gravidade", "Situação", "Responsável", "Observação"])
    difs = livro.create_sheet("Valores diferentes")
    cabecalho(difs, ["Conta", "Mês", "Regra", "Situação", "Diferença", "Banco", "OMIE"])
    baixar = livro.create_sheet("Extratos a baixar")
    cabecalho(baixar, ["Conta", "Mês", "Período", "Pasta", "Nome sugerido"])
    manuais = livro.create_sheet("Casamentos à mão")
    cabecalho(manuais, ["Conta", "Mês", "Situação", "Quem", "Quando", "Diferença",
                        "Banco", "OMIE"])

    for cid in contas_ids:
        nome = contas.get(cid, {}).get("nome", str(cid))
        meses = aud.meses_da_conta(cid)
        for m in meses:
            resumo.append([
                nome, celula(resumo, m["mes"], FORMATO_MES),
                aud.SITUACOES_DO_MES.get(m["situacao"], m["situacao"]), m["extrato"],
                m["dias_descobertos"], celula(resumo, m["saldo_banco"], FORMATO_VALOR),
                m["prova_banco"], celula(resumo, m["saldo_omie"], FORMATO_VALOR),
                celula(resumo, m["omie_lido_em"].replace(tzinfo=None)
                       if m["omie_lido_em"] else None, "DD/MM/YYYY HH:MM"),
                celula(resumo, m["diferenca"], FORMATO_VALOR),
                celula(resumo, m["variacao"], FORMATO_VALOR),
                celula(resumo, m["residuo"], FORMATO_VALOR), m["casados"],
                m["so_banco_qtd"], celula(resumo, m["so_banco_valor"], FORMATO_VALOR),
                m["so_omie_qtd"], celula(resumo, m["so_omie_valor"], FORMATO_VALOR),
                m["valor_dif_qtd"], celula(resumo, m["valor_dif_valor"], FORMATO_VALOR),
                m["sugestoes"], m["mudou_omie"]])
        for p in aud.pendencias_do_mes(cid):
            aba = lacunas if p["lado"] == "banco" else erros
            aba.append([nome, celula(aba, p["mes"], FORMATO_MES),
                        celula(aba, p["data"], FORMATO_DATA),
                        celula(aba, p["valor"], FORMATO_VALOR), p["historico"], p["causa"],
                        p["evidencia"], p["gravidade"],
                        aud.SITUACOES_DA_PENDENCIA.get(p["situacao"], p["situacao"]),
                        p["responsavel"], p["observacao"]])
        for m in meses:
            for c in aud.casamentos_do_mes(cid, m["mes"]):
                lado_b = "; ".join(f"{x['data']:%d/%m/%Y} {x['valor']}" for x in c["banco"])
                lado_o = "; ".join(f"{x['data']:%d/%m/%Y} {x['valor']}" for x in c["omie"])
                if c["diferenca"]:
                    difs.append([nome, celula(difs, m["mes"], FORMATO_MES), c["rotulo"],
                                 c["situacao"], celula(difs, c["diferenca"], FORMATO_VALOR),
                                 lado_b, lado_o])
                if c["situacao"] in ("manual", "confirmado", "rejeitado"):
                    manuais.append([nome, celula(manuais, m["mes"], FORMATO_MES),
                                    c["situacao"], c["quem"],
                                    celula(manuais, c["em"].replace(tzinfo=None) if c["em"] else None,
                                           "DD/MM/YYYY HH:MM"),
                                    celula(manuais, c["diferenca"], FORMATO_VALOR),
                                    lado_b, lado_o])
        for b in aud.extratos_a_baixar(cid):
            baixar.append([nome, celula(baixar, b["mes"], FORMATO_MES), b["periodo"],
                           b["pasta"], b["nome"]])

    saida = io.BytesIO()
    livro.save(saida)
    return saida.getvalue()
