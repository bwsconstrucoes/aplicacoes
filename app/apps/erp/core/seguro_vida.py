# -*- coding: utf-8 -*-
"""
O RELATÓRIO DO SEGURO DE VIDA, POR PROJETO (09/12/2026).

Pedido do dono: *"preciso gerar um relatório para seguro de vida dos
colaboradores separado o nome dos funcionários por projeto. O objetivo é listar
para a seguradora os colaboradores e que seja gerada a cobrança do seguro de
vida por projeto, para efeito de apropriação financeira e pagamento correto."*
Cada projeto vai à seguradora e vira um boleto.

AS REGRAS, todas dele:
  · **a competência é o mês anterior** — *"se eu gerar o relatório em dezembro,
    ele vai cobrar novembro"*. Entra quem esteve contratado em ALGUM dia do mês:
    início (admissão, ou o início do prestador) até o último dia e saída
    nenhuma, ou a partir do primeiro dia;
  · **o projeto é o da obra** — a obra de CADASTRO no mês da competência (a
    obra do mês, `obra_do_mes`, quando já calculada; senão a de cadastro de
    hoje). A mesma régua do FGTS e do INSS;
  · **obra sem projeto sai num grupo "Sem projeto"**, para ele associar;
  · colunas: nome, CPF, nascimento, função, obra, admissão. Sem valor e sem
    conta de pagamento (*"não precisa"*).

QUEM ENTRA é a tela que diz (os filtros de Colaboradores — empresa, obra,
cargo…); aqui só se aplica a regra da competência e o alcance de quem pede.

⚑ CUSTO: duas consultas ao banco para a lista inteira (as pessoas e a obra do
mês). Nada de internet.
"""
from __future__ import annotations

import io
from datetime import date, timedelta
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.db.models.cadastros import Usuario

SEM_PROJETO = "Sem projeto"


def competencia_padrao(hoje: Optional[date] = None) -> date:
    """O mês anterior (o dia 1º dele)."""
    hoje = hoje or date.today()
    return (hoje.replace(day=1) - timedelta(days=1)).replace(day=1)


def _limites(competencia: date) -> tuple[date, date]:
    inicio = competencia.replace(day=1)
    fim = (inicio + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    return inicio, fim


def _br(d: Optional[date]) -> str:
    return d.strftime("%d/%m/%Y") if d else ""


def _cpf(c: Any) -> str:
    d = "".join(ch for ch in str(c or "") if ch.isdigit())
    return f"{d[:3]}.{d[3:6]}.{d[6:9]}-{d[9:]}" if len(d) == 11 else str(c or "")


def montar(s: Session, usuario: Optional[Usuario], ids: list[int],
           competencia: date) -> dict[str, Any]:
    """Os grupos por projeto, para a pré-visualização e para os arquivos."""
    from app.apps.erp.core.auth.permissoes import obras_no_pessoal
    inicio, fim = _limites(competencia)
    ids = sorted({int(i) for i in ids or []})
    vazio = {"competencia": inicio.isoformat(), "inicio": inicio.isoformat(),
             "fim": fim.isoformat(), "grupos": [], "total": 0}
    if not ids:
        return vazio
    permitidas = obras_no_pessoal(s, usuario) if usuario is not None else None
    if permitidas is not None and not permitidas:
        return vazio
    tem_mes = s.execute(text(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' "
        "AND table_name = 'colaborador_obra_mes'")).first() is not None
    obra_mes = ("(SELECT m.obra_id FROM colaborador_obra_mes m WHERE m.colaborador_id = c.id "
                "AND m.competencia = :ini)" if tem_mes else "NULL")
    linhas = s.execute(text(f"""
        WITH base AS (
            SELECT c.id, c.nome, c.cpf, c.data_nascimento,
                   COALESCE(c.admissao, c.data_inicio) AS inicio,
                   c.demissao, c.empresa_id,
                   COALESCE({obra_mes}, c.obra_id) AS obra_id,
                   COALESCE(NULLIF(btrim(g.nome), ''), NULLIF(btrim(f.nome), ''), '') AS funcao
              FROM colaboradores c
              LEFT JOIN cargos g ON g.id = c.cargo_id
              LEFT JOIN funcoes f ON f.id = c.funcao_id
             WHERE c.id = ANY(:ids)
               AND (:todas OR c.obra_id = ANY(:obras)))
        SELECT b.*, o.codigo AS obra, o.nome AS obra_nome,
               p.id AS projeto_id, p.codigo AS projeto_codigo, p.nome AS projeto_nome
          FROM base b
          LEFT JOIN obras o ON o.id = b.obra_id
          LEFT JOIN projetos p ON p.id = o.projeto_id
         WHERE b.inicio IS NOT NULL AND b.inicio <= :fim
           AND (b.demissao IS NULL OR b.demissao >= :ini)
         ORDER BY p.codigo NULLS LAST, b.nome"""),
        {"ids": ids, "todas": permitidas is None, "obras": list(permitidas or []),
         "ini": inicio, "fim": fim}).mappings().all()
    grupos: dict[Any, dict[str, Any]] = {}
    for l in linhas:
        chave = l["projeto_id"] or 0
        g = grupos.setdefault(chave, {
            "projeto_id": l["projeto_id"],
            "projeto": (f"{l['projeto_codigo']} — {l['projeto_nome']}"
                        if l["projeto_id"] else SEM_PROJETO),
            "sem_projeto": not l["projeto_id"], "obras_sem_projeto": [],
            "pessoas": []})
        if not l["projeto_id"] and l["obra"] and l["obra"] not in g["obras_sem_projeto"]:
            g["obras_sem_projeto"].append(l["obra"])
        g["pessoas"].append({
            "id": l["id"], "nome": l["nome"], "cpf": _cpf(l["cpf"]),
            "nascimento": _br(l["data_nascimento"]), "funcao": l["funcao"] or "",
            "obra": l["obra"] or "", "admissao": _br(l["inicio"]),
            "saiu": _br(l["demissao"]) if l["demissao"] and l["demissao"] <= fim else ""})
    ordenados = sorted(grupos.values(), key=lambda g: (g["sem_projeto"], g["projeto"]))
    return {**vazio, "grupos": ordenados,
            "total": sum(len(g["pessoas"]) for g in ordenados)}


def _mes_br(competencia: date) -> str:
    nomes = ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho",
             "agosto", "setembro", "outubro", "novembro", "dezembro")
    return f"{nomes[competencia.month - 1]}/{competencia.year}"


COLUNAS = (("nome", "Nome"), ("cpf", "CPF"), ("nascimento", "Nascimento"),
           ("funcao", "Função"), ("obra", "Obra"), ("admissao", "Admissão ou início"))


def excel(dados: dict[str, Any], empresa: str = "") -> bytes:
    """Uma aba de resumo e uma aba por projeto."""
    from openpyxl import Workbook
    from openpyxl.styles import Font
    comp = date.fromisoformat(dados["competencia"])
    wb = Workbook()
    res = wb.active
    res.title = "Resumo"
    res.append([f"Seguro de vida — competência {_mes_br(comp)}"
                + (f" — {empresa}" if empresa else "")])
    res["A1"].font = Font(bold=True, size=13)
    res.append([])
    res.append(["Projeto", "Vidas"])
    for c in res[3]:
        c.font = Font(bold=True)
    usados: set[str] = set()
    for g in dados["grupos"]:
        res.append([g["projeto"], len(g["pessoas"])])
        nome = "".join(ch for ch in g["projeto"] if ch not in '[]:*?/\\')[:31] or "Projeto"
        base, n = nome, 2
        while nome in usados:
            nome = f"{base[:28]} {n}"
            n += 1
        usados.add(nome)
        ws = wb.create_sheet(nome)
        ws.append([f"{g['projeto']} — {len(g['pessoas'])} vida(s) — {_mes_br(comp)}"])
        ws["A1"].font = Font(bold=True)
        ws.append([r for _, r in COLUNAS])
        for c in ws[2]:
            c.font = Font(bold=True)
        for p in g["pessoas"]:
            ws.append([p[k] for k, _ in COLUNAS])
        for col, larg in zip("ABCDEF", (38, 16, 13, 24, 12, 13)):
            ws.column_dimensions[col].width = larg
    res.append(["Total", dados["total"]])
    res[res.max_row][0].font = Font(bold=True)
    res.column_dimensions["A"].width = 48
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def pdf(dados: dict[str, Any], empresa: str = "") -> bytes:
    """Uma seção por projeto, cada uma em página nova, e o resumo no fim."""
    from fpdf import FPDF
    from app.apps.erp.core.termos import _latin
    comp = date.fromisoformat(dados["competencia"])
    doc = FPDF(orientation="L", format="A4")
    doc.set_auto_page_break(True, margin=12)
    larguras = (95, 34, 28, 60, 25, 28)

    def cabeca():
        doc.set_font("Helvetica", "B", 9)
        doc.set_fill_color(235, 240, 247)
        for (_, rot), w in zip(COLUNAS, larguras):
            doc.cell(w, 7, _latin(rot), border=1, fill=True)
        doc.ln()
        doc.set_font("Helvetica", "", 9)

    titulo = f"Seguro de vida - competência {_mes_br(comp)}" + (f" - {empresa}" if empresa else "")
    for g in dados["grupos"]:
        doc.add_page()
        doc.set_font("Helvetica", "B", 13)
        doc.cell(0, 8, _latin(titulo), new_x="LMARGIN", new_y="NEXT")
        doc.set_font("Helvetica", "B", 11)
        doc.cell(0, 8, _latin(f"{g['projeto']} - {len(g['pessoas'])} vida(s)"),
                 new_x="LMARGIN", new_y="NEXT")
        if g["sem_projeto"] and g["obras_sem_projeto"]:
            doc.set_font("Helvetica", "I", 9)
            doc.cell(0, 6, _latin("Obras sem projeto: " + ", ".join(g["obras_sem_projeto"])),
                     new_x="LMARGIN", new_y="NEXT")
        cabeca()
        for p in g["pessoas"]:
            if doc.get_y() > 190:
                doc.add_page()
                cabeca()
            for (k, _), w in zip(COLUNAS, larguras):
                doc.cell(w, 6, _latin(str(p[k]))[:60], border=1)
            doc.ln()
    doc.add_page()
    doc.set_font("Helvetica", "B", 13)
    doc.cell(0, 8, _latin(titulo + " - resumo"), new_x="LMARGIN", new_y="NEXT")
    doc.set_font("Helvetica", "", 11)
    for g in dados["grupos"]:
        doc.cell(0, 7, _latin(f"{g['projeto']}: {len(g['pessoas'])} vida(s)"),
                 new_x="LMARGIN", new_y="NEXT")
    doc.set_font("Helvetica", "B", 11)
    doc.cell(0, 8, _latin(f"Total: {dados['total']} vida(s)"), new_x="LMARGIN", new_y="NEXT")
    return bytes(doc.output())
