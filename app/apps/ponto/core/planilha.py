# -*- coding: utf-8 -*-
"""
TODOS OS RELATÓRIOS SAEM EM EXCEL (01/12/2026, o dono: "continua saindo sem a aba solicitada. Não é porque você está
gerando um CSV? Inclusive prefiro que saiam todos os relatórios em Excel, porque senão tenho que converter depois").

O "Baixar planilha" das telas de relatório montava um CSV no navegador, com o que estava na tabela. Aqui se monta o
.xlsx no servidor (openpyxl, que o fechamento já usa) a partir das MESMAS colunas e linhas que a tela mostra — o
cabeçalho em negrito, a primeira linha congelada, as colunas na largura do conteúdo e os números como números.
"""
from __future__ import annotations

import io
import re
from typing import Optional

from ..erros import ErroDeValidacao

MAX_LINHAS = 50000
_NUMERO = re.compile(r"^-?\d+([.,]\d+)?$")


def _valor(v):
    """O texto da tela, como o Excel entende: "12" e "1,5" viram número; o resto fica texto."""
    if v is None:
        return ""
    if isinstance(v, (int, float)):
        return v
    t = str(v)
    if _NUMERO.match(t.strip()) and not (len(t.strip()) > 1 and t.strip().startswith("0") and "," not in t and "." not in t):
        try:
            return float(t.strip().replace(",", ".")) if ("," in t or "." in t) else int(t.strip())
        except ValueError:
            return t
    return t


def xlsx(colunas: list, linhas: list, *, titulo: str = "", aba: str = "Relatório") -> bytes:
    """Uma aba: (o título,) o cabeçalho e as linhas. `colunas`: os nomes; `linhas`: listas de valores."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    if not isinstance(colunas, list) or not colunas:
        raise ErroDeValidacao("planilha sem colunas", campo="colunas")
    if not isinstance(linhas, list) or len(linhas) > MAX_LINHAS:
        raise ErroDeValidacao(f"no máximo {MAX_LINHAS} linhas", campo="linhas")
    wb = Workbook()
    ws = wb.active
    ws.title = (re.sub(r"[\[\]:*?/\\]", " ", aba).strip() or "Relatório")[:31]
    inicio = 1
    if titulo:
        ws.append([str(titulo)[:300]])
        ws["A1"].font = Font(bold=True, size=12)
        inicio = 2
    ws.append([str(c or "") for c in colunas])
    for cel in ws[inicio]:
        cel.font, cel.fill = Font(bold=True), PatternFill("solid", fgColor="E8EEF6")
    larguras = [len(str(c or "")) for c in colunas]
    for ln in linhas:
        valores = [_valor(v) for v in (ln if isinstance(ln, list) else [ln])][:len(colunas)]
        ws.append(valores)
        for i, v in enumerate(valores):
            larguras[i] = max(larguras[i], min(60, len(str(v))))
    for i, w in enumerate(larguras):
        from openpyxl.utils import get_column_letter
        ws.column_dimensions[get_column_letter(i + 1)].width = max(10, w + 2)
    ws.freeze_panes = ws.cell(row=inicio + 1, column=1)
    saida = io.BytesIO()
    wb.save(saida)
    return saida.getvalue()


def nome_seguro(nome: Optional[str], padrao: str = "relatorio") -> str:
    base = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(nome or padrao)).strip("_.") or padrao
    return base[:80] + ("" if base.endswith(".xlsx") else ".xlsx")
