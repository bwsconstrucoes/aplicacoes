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
  · **o projeto é o da obra DO PONTO** (09/12/2026, ele: *"a lista do seguro
    precisa se basear na obra do ponto, e não na do cadastro"*): a obra em que
    a pessoa bateu mais dias no mês da competência (empate: a mais recente);
  · **quem não bateu ponto no mês** — A ORDEM MUDOU em 10/12/2026, por ele:
    1) a ÚLTIMA obra em que vinha batendo (*"foi cadastrado numa obra, mas
    passou a bater em outra (…) deixou de bater ponto. A obra que é para ele
    se manter seria essa"*); 2) a obra do CADASTRO; 3) só sem nenhuma das
    duas, a obra DEFINIDA À MÃO (`seguro_obra_definida`, migração 141) — *"ou
    ajusta no cadastro, para ficar regularizado"*. Sem nenhuma: DESTAQUE
    vermelho, para alguém definir. (Antes de 10/12 a manual vinha antes do
    cadastro; quem já tinha manual e tem obra no cadastro passa a ir pelo
    cadastro — a tela avisa "tinha obra definida à mão".)
  · **obra sem projeto sai num grupo "Sem projeto"**, para ele associar;
  · colunas: nome, CPF, nascimento, função, obra, admissão. Sem valor e sem
    conta de pagamento (*"não precisa"*).

QUEM ENTRA é a tela que diz (os filtros de Colaboradores — empresa, obra,
cargo…); aqui só se aplica a regra da competência e o alcance de quem pede.

⚑ CUSTO: uma consulta ao banco para a lista inteira (a obra do ponto sai de
dentro dela, uma subconsulta por pessoa sobre o índice de marcações por
pessoa e dia). Nada de internet.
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
    tem_ponto = _tem(s, "ponto", "marcacoes")
    tem_manual = _tem(s, "public", "seguro_obra_definida")
    # A obra do PONTO no mês: a de mais dias batidos (empate: a mais recente).
    obra_ponto = ("""(SELECT x.obra_id FROM (
                        SELECT m.obra_id, count(DISTINCT m.data_referencia) AS dias,
                               max(m.data_referencia) AS ultimo
                          FROM ponto.marcacoes m
                         WHERE m.colaborador_id = c.id AND m.obra_id IS NOT NULL
                           AND m.status <> 'REJEITADA'
                           AND m.data_referencia BETWEEN :ini AND :fim
                         GROUP BY m.obra_id ORDER BY dias DESC, ultimo DESC LIMIT 1) x)"""
                  if tem_ponto else "CAST(NULL AS BIGINT)")
    # 10/12/2026 — A ÚLTIMA OBRA EM QUE VINHA BATENDO, para quem não bateu no mês.
    # Ele: *"foi cadastrado numa obra, mas passou a bater em outra (…) deixou de
    # bater ponto. A obra que é para ele se manter seria essa, a última obra que
    # ele vinha batendo."* Régua: os 30 dias que terminam na última batida até o
    # fim da competência; a obra de mais dias ali (empate: a mais recente).
    ate_fim = ("""(SELECT max(m2.data_referencia) FROM ponto.marcacoes m2
                    WHERE m2.colaborador_id = c.id AND m2.obra_id IS NOT NULL
                      AND m2.status <> 'REJEITADA' AND m2.data_referencia <= :fim)""")
    obra_ultima = (f"""(SELECT x.obra_id FROM (
                        SELECT m.obra_id, count(DISTINCT m.data_referencia) AS dias,
                               max(m.data_referencia) AS ultimo
                          FROM ponto.marcacoes m
                         WHERE m.colaborador_id = c.id AND m.obra_id IS NOT NULL
                           AND m.status <> 'REJEITADA'
                           AND m.data_referencia <= :fim
                           AND m.data_referencia >= {ate_fim} - 30
                         GROUP BY m.obra_id ORDER BY dias DESC, ultimo DESC LIMIT 1) x)"""
                   if tem_ponto else "CAST(NULL AS BIGINT)")
    ultima_ate = ate_fim if tem_ponto else "CAST(NULL AS DATE)"
    ultima_batida = ("""(SELECT max(m.data_referencia) FROM ponto.marcacoes m
                          WHERE m.colaborador_id = c.id AND m.status <> 'REJEITADA')"""
                     if tem_ponto else "CAST(NULL AS DATE)")
    dias_ponto = ("""(SELECT count(DISTINCT m.data_referencia) FROM ponto.marcacoes m
                       WHERE m.colaborador_id = c.id AND m.status <> 'REJEITADA'
                         AND m.data_referencia BETWEEN :ini AND :fim)""" if tem_ponto else "0")
    manual = ("(SELECT d.obra_id FROM seguro_obra_definida d WHERE d.colaborador_id = c.id)"
              if tem_manual else "CAST(NULL AS BIGINT)")
    manual_quem = ("(SELECT d.definido_por || ' em ' || to_char(d.definido_em, 'DD/MM/YYYY') "
                   "FROM seguro_obra_definida d WHERE d.colaborador_id = c.id)"
                   if tem_manual else "CAST(NULL AS TEXT)")
    # 10/12/2026: "Seguro de vida?" no cadastro (migração 144) — quem está com
    # NÃO não entra; a tela diz quantos e quem ficaram de fora por isso.
    from app.apps.erp.core.cadastros.pessoas import tem_coluna_seguro
    seguro = "COALESCE(c.seguro_vida, TRUE)" if tem_coluna_seguro(s) else "TRUE"
    linhas = s.execute(text(f"""
        WITH base0 AS (
            SELECT c.*, {obra_ponto} AS obra_ponto, {dias_ponto} AS dias_ponto,
                   {obra_ultima} AS obra_ultima, {ultima_ate} AS ultima_ate,
                   {seguro} AS tem_seguro,
                   {ultima_batida} AS ultima_batida,
                   {manual} AS obra_manual, {manual_quem} AS manual_quem
              FROM colaboradores c
             WHERE c.id = ANY(:ids)),
        base AS (
            SELECT c.id, c.nome, c.cpf, c.data_nascimento,
                   COALESCE(c.admissao, c.data_inicio) AS inicio,
                   c.demissao, c.empresa_id,
                   -- 10/12/2026, a ordem dele: o ponto do mês; a última obra em que
                   -- vinha batendo; a do cadastro; e só sem nenhuma delas, a manual
                   COALESCE(c.obra_ponto, c.obra_ultima, c.obra_id, c.obra_manual) AS obra_id,
                   CASE WHEN c.obra_ponto IS NOT NULL THEN 'PONTO'
                        WHEN c.obra_ultima IS NOT NULL THEN 'ULTIMO_PONTO'
                        WHEN c.obra_id IS NOT NULL THEN 'CADASTRO'
                        WHEN c.obra_manual IS NOT NULL THEN 'MANUAL'
                        ELSE 'NENHUMA' END AS origem,
                   c.ultima_ate,
                   c.dias_ponto, c.obra_manual, c.manual_quem, c.ultima_batida,
                   c.tipo_contrato, c.vinculo, c.tem_seguro, c.etapa, c.situacao,
                   COALESCE(NULLIF(btrim(g.nome), ''), NULLIF(btrim(f.nome), ''), '') AS funcao
              FROM base0 c
              LEFT JOIN cargos g ON g.id = c.cargo_id
              LEFT JOIN funcoes f ON f.id = c.funcao_id
             WHERE (:todas OR c.obra_id = ANY(:obras)))
        SELECT b.*, o.codigo AS obra, o.nome AS obra_nome,
               p.id AS projeto_id, p.codigo AS projeto_codigo, p.nome AS projeto_nome,
               COALESCE(NULLIF(btrim(e.nome_fantasia), ''), e.razao_social, '') AS empresa
          FROM base b
          LEFT JOIN empresas e ON e.id = b.empresa_id
          LEFT JOIN obras o ON o.id = b.obra_id
          LEFT JOIN projetos p ON p.id = o.projeto_id
         WHERE b.inicio IS NOT NULL AND b.inicio <= :fim
           AND (b.demissao IS NULL OR b.demissao >= :ini)
         ORDER BY p.codigo NULLS LAST, b.nome"""),
        {"ids": ids, "todas": permitidas is None, "obras": list(permitidas or []),
         "ini": inicio, "fim": fim}).mappings().all()
    # 10/12/2026 — A REGRA DE QUEM SOME, dele: *"pessoas desligadas, pessoas
    # canceladas e as que a gente cadastrou como não no benefício de seguro (…)
    # Os demais têm que aparecer"* — o afastado inclusive. Desligado é a
    # situação OU a etapa (as duas andam juntas, mas cadastro antigo pode ter só
    # uma); cancelado é a etapa. Quem tem data de saída e ainda não foi
    # desligado continua aparecendo, com o alerta "já saiu" e desmarcado.
    def _desligado(l: Any) -> bool:
        return (str(l["situacao"] or "").upper() == "DESLIGADO"
                or str(l["etapa"] or "").upper() == "DESLIGADO")

    def _cancelado(l: Any) -> bool:
        return str(l["etapa"] or "").upper() == "CANCELADO"

    fora_desligados = sum(1 for l in linhas if _desligado(l))
    fora_cancelados = sum(1 for l in linhas if _cancelado(l) and not _desligado(l))
    linhas = [l for l in linhas if not _desligado(l) and not _cancelado(l)]
    grupos: dict[Any, dict[str, Any]] = {}
    sem_seguro = [l["nome"] for l in linhas if not l["tem_seguro"]]
    # a lista cinza no fim da tela: quem ficou fora pelo cadastro, para conferir
    sem_seguro_pessoas = [{"id": l["id"], "nome": l["nome"], "obra": l["obra"] or ""}
                          for l in linhas if not l["tem_seguro"]]
    for l in linhas:
        if not l["tem_seguro"]:
            continue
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
            "obra": l["obra"] or "", "obra_id": l["obra_id"], "admissao": _br(l["inicio"]),
            # De onde veio a obra (10/12/2026): PONTO (bateu no mês),
            # ULTIMO_PONTO (não bateu no mês; a última obra em que vinha batendo),
            # CADASTRO (nunca bateu), MANUAL (sem obra nenhuma, definida à mão)
            # ou NENHUMA (o DESTAQUE: sem obra — defina ou acerte o cadastro).
            "origem": l["origem"], "dias_ponto": int(l["dias_ponto"] or 0),
            "ultima_ate": _br(l["ultima_ate"]),
            "manual_quem": l["manual_quem"] or "",
            # tinha definição à mão mas outra fonte vale: a tela avisa
            "manual_ignorado": bool(l["obra_manual"] and l["origem"] != "MANUAL"
                                    and l["obra_manual"] != l["obra_id"]),
            "saiu": _br(l["demissao"]) if l["demissao"] and l["demissao"] <= fim else "",
            # 10/12/2026 — ele: "preciso que seja exibida a data de demissão (…) e um
            # alerta visual para os que já saíram e que eles ainda estejam a
            # princípio desmarcados."
            "demissao": _br(l["demissao"]),
            "ja_saiu": bool(l["demissao"] and l["demissao"] < date.today()),
            # e o porquê de estar "sem ponto" ("tem muita gente aparecendo sem ponto")
            "porque_sem_ponto": _porque_sem_ponto(l) if l["origem"] != "PONTO" else "",
            # 10/12/2026 — ele: "adicionada a etapa que a pessoa está, numa coluna" e
            # "destaque a quem está em Afastado. Tem seguro, mas não tem ponto."
            "etapa": _rotulo_etapa(l["etapa"]),
            # 10/12/2026 — ele: "ao lado do nome da pessoa apareça o tipo de contrato"
            "contrato": _rotulo_contrato(l["vinculo"], l["tipo_contrato"]),
            # 10/12/2026 — ele: "para não restar dúvida, uma coluna com a empresa de registro"
            "empresa": l["empresa"] or "",
            "afastado": l["etapa"] == "AFASTADO",
            # 10/12/2026 — "Desativar": sumiu sem pedir desligamento; destaque
            # com outra cor ("da mesma forma que afastado")
            "desativar": l["etapa"] == "DESATIVAR",
            "projeto_id": l["projeto_id"]})
    ordenados = sorted(grupos.values(), key=lambda g: (g["sem_projeto"], g["projeto"]))
    sem_ponto = [p for g in ordenados for p in g["pessoas"] if p["origem"] != "PONTO"]
    afastados = sum(1 for g in ordenados for p in g["pessoas"] if p["afastado"])
    desativar = sum(1 for g in ordenados for p in g["pessoas"] if p["desativar"])
    return {**vazio, "grupos": ordenados, "afastados": afastados, "desativar": desativar,
            "fora_desligados": fora_desligados, "fora_cancelados": fora_cancelados,
            "total": sum(len(g["pessoas"]) for g in ordenados),
            "sem_ponto": len(sem_ponto),
            # afastado sem ponto é o esperado: não entra no alarme vermelho
            # só quem não tem obra NENHUMA (10/12/2026, a ordem nova)
            "a_definir": sum(1 for p in sem_ponto if p["origem"] == "NENHUMA"),
            "pode_definir": tem_manual,
            "sem_seguro": sem_seguro, "sem_seguro_pessoas": sem_seguro_pessoas}


def _porque_sem_ponto(l: Any) -> str:
    """O motivo provável, para o diagnóstico na tela. A regra do ponto (16/11/2026):
    PJ e pró-labore não batem; a obra ESCRUSSAS também não."""
    if l.get("etapa") == "AFASTADO":
        return "afastado — não bate ponto enquanto durar o afastamento"
    if l.get("etapa") == "DESATIVAR":
        return "marcado para desativar — deixou de vir trabalhar"
    tipo = str(l.get("tipo_contrato") or "").upper()
    if tipo in ("PJ", "PRO_LABORE"):
        return "PJ/pró-labore — não bate ponto por regra"
    if str(l.get("obra") or "").upper() == "ESCRUSSAS":
        return "obra que não bate ponto"
    if l.get("ultima_batida"):
        return f"última batida em {_br(l['ultima_batida'])}"
    return "nunca bateu ponto no sistema"


def _rotulo_contrato(vinculo: Any, tipo: Any) -> str:
    """O tipo de contrato em português; sem tipo, o vínculo (carteira não tem
    tipo — "CTPS não abre tipo de contrato, porque já é CLT")."""
    from app.apps.erp.core.cadastros.pessoas import TIPO_CONTRATO_ROTULOS, VINCULO_ROTULOS
    codigo = str(tipo or "").strip().upper()
    if codigo in TIPO_CONTRATO_ROTULOS:
        return TIPO_CONTRATO_ROTULOS[codigo]
    return VINCULO_ROTULOS.get(str(vinculo or "").strip().upper(), "")


def _rotulo_etapa(etapa: Any) -> str:
    from app.apps.erp.core.cadastros.pessoas import ETAPA_ROTULOS
    return ETAPA_ROTULOS.get(str(etapa or ""), str(etapa or ""))


def uma_pessoa(s: Session, usuario: Optional[Usuario], colaborador_id: int,
               competencia: date) -> Optional[dict[str, Any]]:
    """A linha de UMA pessoa, já no grupo certo — para a tela trocar só ela
    quando alguém escolhe a obra (10/12/2026: refazer a lista inteira a cada
    escolha deixava a tela "meio que travando")."""
    d = montar(s, usuario, [colaborador_id], competencia)
    if not d["grupos"]:
        return None
    g = d["grupos"][0]
    return {"grupo": {k: v for k, v in g.items() if k != "pessoas"},
            "pessoa": g["pessoas"][0]}


def _tem(s: Session, esquema: str, tabela: str) -> bool:
    return s.execute(text(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = :e "
        "AND table_name = :t"), {"e": esquema, "t": tabela}).first() is not None


def definir_obra(s: Session, usuario: Optional[Usuario], colaborador_id: int,
                 obra_id: Optional[int]) -> None:
    """A obra do seguro para quem não bate ponto — gravada até alguém trocar.
    `obra_id` vazio apaga a definição (volta a valer o cadastro)."""
    from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
    if not _tem(s, "public", "seguro_obra_definida"):
        raise ErroValidacao("Falta aplicar a atualização do banco (141) — Configurações › "
                            "Aplicar atualizações do banco.")
    quem = getattr(usuario, "nome", None) or "?"
    if obra_id:
        s.execute(text("""
            INSERT INTO seguro_obra_definida (colaborador_id, obra_id, definido_por, definido_em)
            VALUES (:c, :o, :q, now())
            ON CONFLICT (colaborador_id) DO UPDATE
               SET obra_id = :o, definido_por = :q, definido_em = now()"""),
            {"c": colaborador_id, "o": int(obra_id), "q": quem})
    else:
        s.execute(text("DELETE FROM seguro_obra_definida WHERE colaborador_id = :c"),
                  {"c": colaborador_id})
    registrar_evento(s, "colaborador", colaborador_id, "SEGURO_OBRA_DEFINIDA",
                     {"obra_id": obra_id, "por": quem}, getattr(usuario, "id", None))
    s.flush()


def _mes_br(competencia: date) -> str:
    nomes = ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho",
             "agosto", "setembro", "outubro", "novembro", "dezembro")
    return f"{nomes[competencia.month - 1]}/{competencia.year}"


COLUNAS = (("nome", "Nome"), ("cpf", "CPF"), ("nascimento", "Nascimento"),
           ("funcao", "Função"), ("obra", "Obra"), ("admissao", "Admissão ou início"))
# 10/12/2026 — ele: "coloca a etapa no Excel também". Só no Excel: o PDF segue
# com as colunas que a seguradora pede. Gerado antigo, sem etapa, sai em branco.
COLUNAS_EXCEL = COLUNAS + (("etapa", "Etapa"),)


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
        ws.append([r for _, r in COLUNAS_EXCEL])
        for c in ws[2]:
            c.font = Font(bold=True)
        for p in g["pessoas"]:
            ws.append([p.get(k, "") for k, _ in COLUNAS_EXCEL])
        for col, larg in zip("ABCDEFG", (38, 16, 13, 24, 12, 13, 16)):
            ws.column_dimensions[col].width = larg
    res.append(["Total", dados["total"]])
    res[res.max_row][0].font = Font(bold=True)
    res.column_dimensions["A"].width = 48
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def pdf(dados: dict[str, Any], empresa: str = "") -> bytes:
    """Uma seção por projeto, cada uma em página nova, e o resumo no fim.

    10/12/2026 — ele: *"a coluna obra e a coluna de admissão (…) a informação
    está entrando uma na outra. E precisa dar um maior destaque entre um
    projeto e outro."* Então: larguras refeitas para caber (obra e admissão
    eram as mais apertadas), texto que não cabe é cortado com "…" em vez de
    invadir a vizinha, e cada projeto abre com uma FAIXA escura com o nome e as
    vidas — repetida, com "(continuação)", quando o grupo vira a página."""
    from fpdf import FPDF
    from app.apps.erp.core.termos import _latin
    comp = date.fromisoformat(dados["competencia"])
    doc = FPDF(orientation="L", format="A4")
    doc.set_auto_page_break(True, margin=12)
    # nome, CPF, nascimento, função, obra, admissão ou início — somam 277 mm
    larguras = (84, 31, 25, 56, 47, 34)

    def caber(txt: str, w: float) -> str:
        """Corta com "…" o que não cabe na célula (com 1,5 mm de folga de cada lado)."""
        txt = _latin(txt)
        if doc.get_string_width(txt) <= w - 3:
            return txt
        while txt and doc.get_string_width(txt + "...") > w - 3:
            txt = txt[:-1]
        return txt + "..."

    def celula(txt: str, w: float, fill: bool) -> None:
        """Texto que não cabe ganha letra menor (até 6,5) antes de ser cortado —
        nome de pessoa num relatório para a seguradora não deve sair pela metade."""
        txt = _latin(txt)
        tam = 9.0
        while tam > 6.5 and doc.get_string_width(txt) > w - 3:
            tam -= 0.5
            doc.set_font_size(tam)
        doc.cell(w, 6, caber(txt, w), border=1, fill=fill)
        doc.set_font_size(9)

    def faixa(g: dict[str, Any], continua: bool = False) -> None:
        doc.ln(2)
        doc.set_fill_color(23, 42, 69)
        doc.set_text_color(255, 255, 255)
        doc.set_font("Helvetica", "B", 12)
        rotulo = f"{g['projeto']}  -  {len(g['pessoas'])} vida(s)" + ("  (continuação)" if continua else "")
        doc.cell(0, 10, caber(rotulo, 277), fill=True, new_x="LMARGIN", new_y="NEXT")
        doc.set_text_color(0, 0, 0)
        if g["sem_projeto"] and g["obras_sem_projeto"] and not continua:
            doc.set_font("Helvetica", "I", 9)
            doc.cell(0, 6, caber("Obras sem projeto: " + ", ".join(g["obras_sem_projeto"]), 277),
                     new_x="LMARGIN", new_y="NEXT")
        doc.ln(1)

    def cabeca() -> None:
        doc.set_font("Helvetica", "B", 9)
        doc.set_fill_color(225, 232, 242)
        for (_, rot), w in zip(COLUNAS, larguras):
            doc.cell(w, 7, caber(rot, w), border=1, fill=True)
        doc.ln()
        doc.set_font("Helvetica", "", 9)

    titulo = f"Seguro de vida - competência {_mes_br(comp)}" + (f" - {empresa}" if empresa else "")
    for g in dados["grupos"]:
        doc.add_page()
        doc.set_font("Helvetica", "B", 13)
        doc.cell(0, 8, _latin(titulo), new_x="LMARGIN", new_y="NEXT")
        faixa(g)
        cabeca()
        for i, p in enumerate(g["pessoas"]):
            if doc.get_y() > 188:
                doc.add_page()
                faixa(g, continua=True)
                cabeca()
            doc.set_fill_color(244, 246, 250)
            for (k, _), w in zip(COLUNAS, larguras):
                celula(str(p.get(k, "")), w, bool(i % 2))
            doc.ln()
    doc.add_page()
    doc.set_font("Helvetica", "B", 13)
    doc.cell(0, 8, _latin(titulo + " - resumo"), new_x="LMARGIN", new_y="NEXT")
    doc.ln(2)
    doc.set_font("Helvetica", "B", 10)
    doc.set_fill_color(225, 232, 242)
    doc.cell(200, 7, "Projeto", border=1, fill=True)
    doc.cell(40, 7, "Vidas", border=1, fill=True, new_x="LMARGIN", new_y="NEXT")
    doc.set_font("Helvetica", "", 10)
    for g in dados["grupos"]:
        doc.cell(200, 7, caber(g["projeto"], 200), border=1)
        doc.cell(40, 7, str(len(g["pessoas"])), border=1, new_x="LMARGIN", new_y="NEXT")
    doc.set_font("Helvetica", "B", 11)
    doc.cell(200, 8, "Total", border=1)
    doc.cell(40, 8, str(dados["total"]), border=1, new_x="LMARGIN", new_y="NEXT")
    return bytes(doc.output())


# ---------------------------------------------------------------------------
# ⚑ SALVAR A TELA (10/12/2026, migração 143). Ele: *"pode ser que eu inicie um
# trabalho de seleção do que vai pro relatório final e depois precise voltar ou
# algum dia abrir a competência e entender o que foi informado e gerado na
# época."* RASCUNHO guarda a seleção; GERADO guarda o retrato do que saiu.
# ---------------------------------------------------------------------------
def pode_salvar(s: Session) -> bool:
    return _tem(s, "public", "seguro_vida_salvos")


def salvar(s: Session, usuario: Optional[Usuario], competencia: date, *,
           filtros: str, ids: list[int], tirados: list[int],
           retrato: Optional[dict[str, Any]] = None, formato: str = "",
           salvo_id: Optional[int] = None) -> Optional[int]:
    """Grava um rascunho (ou atualiza o mesmo) ou registra uma geração."""
    import json
    if not pode_salvar(s):
        return None
    quem = getattr(usuario, "nome", None) or "?"
    vidas = (retrato or {}).get("total") if retrato else len(set(ids) - set(tirados))
    valores = {"c": competencia.replace(day=1), "f": filtros[:500],
               "i": json.dumps(sorted({int(x) for x in ids})),
               "t": json.dumps(sorted({int(x) for x in tirados})),
               "r": json.dumps(retrato, ensure_ascii=False) if retrato else None,
               "fmt": formato or None, "v": int(vidas or 0), "q": quem}
    if salvo_id and not retrato:
        linha = s.execute(text("""
            UPDATE seguro_vida_salvos SET filtros = :f, ids = CAST(:i AS jsonb),
                   tirados = CAST(:t AS jsonb), vidas = :v, salvo_por = :q, salvo_em = now()
             WHERE id = :id AND situacao = 'RASCUNHO' RETURNING id"""),
            {**valores, "id": int(salvo_id)}).scalar()
        if linha:
            return int(linha)
    return int(s.execute(text("""
        INSERT INTO seguro_vida_salvos (competencia, situacao, filtros, ids, tirados,
                                        retrato, formato, vidas, salvo_por)
        VALUES (:c, :sit, :f, CAST(:i AS jsonb), CAST(:t AS jsonb), CAST(:r AS jsonb),
                :fmt, :v, :q) RETURNING id"""),
        {**valores, "sit": "GERADO" if retrato else "RASCUNHO"}).scalar())


def salvos(s: Session, competencia: date,
           usuario: Optional[Usuario] = None) -> list[dict[str, Any]]:
    from app.apps.erp.core.auth.permissoes import obras_no_pessoal
    if not pode_salvar(s):
        return []
    if usuario is not None and obras_no_pessoal(s, usuario) is not None:
        return []                 # o salvo junta várias obras: só quem vê o Pessoal inteiro
    return [{"id": l["id"], "situacao": l["situacao"], "filtros": l["filtros"] or "",
             "vidas": l["vidas"], "formato": l["formato"] or "",
             "salvo_por": l["salvo_por"] or "",
             "salvo_em": l["salvo_em"].isoformat() if l["salvo_em"] else None}
            for l in s.execute(text("""
                SELECT id, situacao, filtros, vidas, formato, salvo_por, salvo_em
                  FROM seguro_vida_salvos WHERE competencia = :c
                 ORDER BY salvo_em DESC, id DESC LIMIT 30"""),
                {"c": competencia.replace(day=1)}).mappings().all()]


def ler_salvo(s: Session, salvo_id: int) -> dict[str, Any]:
    from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
    l = s.execute(text("SELECT * FROM seguro_vida_salvos WHERE id = :i"),
                  {"i": int(salvo_id)}).mappings().first() if pode_salvar(s) else None
    if l is None:
        raise ErroNaoEncontrado("Não encontrado.")
    return {"id": l["id"], "competencia": l["competencia"].isoformat(),
            "situacao": l["situacao"], "filtros": l["filtros"] or "",
            "ids": list(l["ids"] or []), "tirados": list(l["tirados"] or []),
            "retrato": l["retrato"], "formato": l["formato"] or "",
            "vidas": l["vidas"], "salvo_por": l["salvo_por"] or "",
            "salvo_em": l["salvo_em"].isoformat() if l["salvo_em"] else None}


def so_os_marcados(dados: dict[str, Any], tirados: set[int]) -> dict[str, Any]:
    """O que vai para o arquivo: os grupos sem quem foi desmarcado."""
    grupos = []
    for g in dados["grupos"]:
        pessoas = [p for p in g["pessoas"] if int(p["id"]) not in tirados]
        if pessoas:
            grupos.append({**g, "pessoas": pessoas})
    return {**dados, "grupos": grupos, "total": sum(len(g["pessoas"]) for g in grupos)}


def exigir_salvo_no_escopo(s: Session, usuario: Optional[Usuario], salvo_id: int) -> None:
    """O salvo junta gente de VÁRIAS obras (o retrato do que foi à seguradora):
    só abre para quem enxerga o Pessoal inteiro. Para quem é preso a obra, "não
    encontrado" — nunca "sem permissão" (regra do CLAUDE.md)."""
    from app.apps.erp.core.auth.permissoes import obras_no_pessoal
    from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
    if usuario is not None and obras_no_pessoal(s, usuario) is not None:
        raise ErroNaoEncontrado("Não encontrado.")
