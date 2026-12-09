# -*- coding: utf-8 -*-
"""Ponto — o calendário do fechamento da folha (25/11/2026, o dono): a inicial do dia da semana e o feriado no
cabeçalho; "CLT" ou "Prestador" depois da função; com uma empresa escolhida, primeiro as obras dela e, no fim, as de
outras empresas em que o pessoal dela trabalhou; e o dia com batida incluída por ajuste, marcado."""
from __future__ import annotations

import datetime as dt
import io

import pytest
from sqlalchemy import text

from app.apps.ponto.core import fechamento as fe
from tests.test_ponto_gestao_banco import (CPF_JOAO, _schema_ponto2, app, bater_via_chave, como,  # noqa: F401
                                           dias_de_trabalho_antes, local, mundo)


def _f(**kw):
    base = {"anterior": {"de": "2026-10-26", "ate": "2026-10-31"}, "corrente": {"de": "2026-11-01", "ate": "2026-11-25"},
            "competencia": "2026-11", "gerado_em": "agora", "he_minima": 0, "abater": False,
            "he_dias": [], "neg_dias": [], "trab_dias": [], "calendario_todos": True}
    return {**base, **kw}


def _x(obra, data, cid=1, nome="Ana", **kw):
    return {"colaborador_id": cid, "nome": nome, "funcao": "Pedreiro", "cpf": "1", "obra_do_dia": obra,
            "obra_nome": "", "data": data, "minutos": 540, "banco": False, "vinculo": "CTPS", **kw}


def test_a_obra_de_outra_empresa_vai_para_o_fim():
    f = _f(trab_dias=[_x("AA", "2026-11-03"), _x("BB", "2026-11-04"), _x("CC", "2026-11-05")],
           obra_empresa={"AA": 7, "BB": 8, "CC": None}, empresas_nomes={"7": "Sete Ltda", "8": "Oito SA"}, empresa=7)
    s = fe.supervisao(f)
    assert [(g["obra"], bool(g.get("outra_empresa"))) for g in s["obras"]] == [("AA", False), ("CC", False), ("BB", True)]
    assert s["empresa_nome"] == "Sete Ltda" and s["obras"][-1]["empresa_nome"] == "Oito SA"
    # sem empresa escolhida, a ordem é a de sempre
    assert [g["obra"] for g in fe.supervisao({**f, "empresa": None})["obras"]] == ["AA", "BB", "CC"]


def test_o_vinculo_o_feriado_e_o_ajuste_no_excel():
    from openpyxl import load_workbook
    f = _f(trab_dias=[_x("AA", "2026-11-03", ajustado=True), _x("AA", "2026-11-04", cid=2, nome="Bia", vinculo="Prestador")],
           feriados_por_obra={"AA": {"2026-11-20": "Consciência Negra"}},
           feriados_nacionais={"2026-11-15": "Proclamação da República"})
    s = fe.supervisao(f)
    assert s["obras"][0]["feriados"] == {"2026-11-15": "Proclamação da República", "2026-11-20": "Consciência Negra"}
    assert [p["vinculo"] for p in s["obras"][0]["pessoas"]] == ["CLT", "Prestador"]
    ws = load_workbook(io.BytesIO(fe.excel_supervisao(f)))["Horas extras por obra"]
    linhas = [[c.value for c in r] for r in ws.iter_rows()]
    cab = next(r for r in linhas if r[0] == "Funcionário")
    assert cab[2] == "26/10\nS" and cab[3] == "27/10\nT"                 # segunda, terça
    ana = next(r for r in linhas if r[0] == "Ana")
    assert ana[1] == "Pedreiro - CLT" and "✓*" in ana
    assert next(r for r in linhas if r[0] == "Bia")[1] == "Pedreiro - Prestador"
    # a coluna do feriado em laranja, o domingo em cinza
    col = {c.value: c.column for c in next(r for r in ws.iter_rows() if r[0].value == "Funcionário")}
    linha_cab = next(r for r in ws.iter_rows() if r[0].value == "Funcionário")
    assert linha_cab[col["20/11\nS"] - 1].fill.fgColor.rgb.endswith("FDE7C2")
    assert linha_cab[col["22/11\nD"] - 1].fill.fgColor.rgb.endswith("F3F4F6")


@pytest.mark.banco
def test_o_fechamento_marca_o_ajuste_o_feriado_e_a_empresa(app, mundo, banco):
    from app.apps.ponto import db, horario
    # ⚠️ OS QUATRO DIAS PRECISAM SER DA MESMA COMPETÊNCIA, e isto é CONSERTO
    # de 01/12/2026.
    #
    # A conta antiga pegava "os dias úteis DESTE mês antes de hoje" e, não
    # achando nenhum, caía nos últimos 12 dias úteis — que na virada do mês
    # são todos do mês passado. Depois calculava a competência a partir de
    # `d1` sozinho. No dia 1º de dezembro isso dava: dias 25, 26, 27 e 30 de
    # NOVEMBRO, com a competência vindo de `d1` = 26/11 → como a folha fecha
    # dia 25, 26/11 já pertence a DEZEMBRO. Resultado: o teste media o
    # fechamento de dezembro procurando dias de novembro, e quebrava com
    # `KeyError: 'PG-A'`. Nada no código tinha mudado — só o calendário.
    #
    # Agora os dias são agrupados POR COMPETÊNCIA e a escolhida é a mais
    # recente que tenha quatro — o que vale em qualquer dia do mês, inclusive
    # no 1º e no 26.
    hoje = horario.hoje()

    def _competencia(d):
        """A folha fecha dia 25: do 26 em diante o dia é da competência do mês
        SEGUINTE. É a mesma regra que o fechamento usa."""
        return (f"{d:%Y-%m}" if d.day <= 25
                else f"{(d.replace(day=28) + dt.timedelta(days=4)):%Y-%m}")

    # ⚠️ SEM SEXTA, e isto é bomba-relógio desarmada em 07/12/2026. A escala
    # da obra é 07:00–12:00 · 13:00–17:00 de segunda a quinta (9 h) e mais
    # curta na SEXTA. O teste bate 7, 11, 12 e 17 em três dias e espera que
    # dois deles saiam como dia NORMAL (`trab_dias`) — numa sexta, as mesmas
    # batidas viram 1 h de hora extra e o dia vai para `he_dias`.
    #
    # Nada no código mudou: só o calendário. Enquanto "os últimos dias de
    # trabalho" não caíam numa sexta, o teste passava. Em 07/12 caiu, e deu
    # `KeyError: '2026-12-04'` — um dia que existia, mas na lista errada.
    por_competencia: dict[str, list] = {}
    for d in dias_de_trabalho_antes(banco, hoje, quantos=30, limite=70,
                                    dias_da_semana=(0, 1, 2, 3)):
        por_competencia.setdefault(_competencia(d), []).append(d)
    comp = next((c for c in sorted(por_competencia, reverse=True)
                 if len(por_competencia[c]) >= 4), None)
    if comp is None:
        pytest.skip("poucos dias de trabalho na folha corrente")
    d0, d1, d2, d3 = por_competencia[comp][-4:]
    with banco.connect() as c:
        e1 = c.execute(text("INSERT INTO empresas (razao_social, cnpj) VALUES ('Empresa Um Teste', '11222333000181') "
                            "ON CONFLICT DO NOTHING RETURNING id")).scalar() \
            or c.execute(text("SELECT id FROM empresas WHERE cnpj = '11222333000181'")).scalar()
        e2 = c.execute(text("INSERT INTO empresas (razao_social, cnpj) VALUES ('Empresa Dois Teste', '11444777000161') "
                            "ON CONFLICT DO NOTHING RETURNING id")).scalar() \
            or c.execute(text("SELECT id FROM empresas WHERE cnpj = '11444777000161'")).scalar()
        c.execute(text("UPDATE obras SET empresa_id = :e WHERE codigo = 'PG-A'"), {"e": e1})
        c.execute(text("UPDATE obras SET empresa_id = :e WHERE codigo = 'PG-B'"), {"e": e2})
        c.execute(text("UPDATE colaboradores SET vinculo = 'CTPS', tipo_contrato = 'CLT_INDETERMINADO', empresa_id = :e "
                       "WHERE id = :i"), {"i": mundo["joao"], "e": e1})
        obra_a = c.execute(text("SELECT id FROM obras WHERE codigo = 'PG-A'")).scalar()
        c.commit()
    try:
        with db.conexao() as conn:
            db.executar(conn, "INSERT INTO ponto.feriados (data, nome, abrangencia, obra_id) VALUES (:d, 'Padroeira', 'OBRA', :o)",
                        d=d0, o=obra_a)
        dp = como(app, mundo["dp"])
        for h, m in ((7, 0), (11, 0), (12, 0), (17, 40)):              # d1: com hora extra (entra no calendário)
            bater_via_chave(app, CPF_JOAO, local(d1, h, m))
        for h in (7, 11, 12, 17):                                       # d2: o dia inteiro por ajuste aprovado
            r = dp.post("/erp/api/ponto/ocorrencias", json={
                "tipo": "AJUSTE_BATIDA", "colaborador_id": mundo["joao"], "data_inicio": d2.isoformat(),
                "horario": f"{d2.isoformat()}T{h:02d}:00:00", "obra": "PG-A", "descricao": "esqueceu de bater",
                "aprovar_ja": True})
            assert r.status_code == 201, r.get_json()
        for h in (7, 11, 12, 17):                                       # d3: numa obra da outra empresa
            bater_via_chave(app, CPF_JOAO, local(d3, h, 0), obra="PG-B")
        f = dp.post("/erp/api/ponto/fechamento", json={"competencia": comp, "calendario_todos": "1",
                                                      "filtros": {"vinculo": "TODOS", "empresa": e1}}).get_json()
        assert f["empresa"] == e1 and f["empresas_nomes"][str(e1)] == "Empresa Um Teste"
        assert f["obra_empresa"]["PG-A"] == e1 and f["obra_empresa"]["PG-B"] == e2
        assert f["feriados_por_obra"]["PG-A"][d0.isoformat()] == "Padroeira"
        assert d0.isoformat() not in f["feriados_nacionais"]                         # o da obra não vale nas outras
        s0 = fe.supervisao(f)
        assert all(d0.isoformat() not in g["feriados"] for g in s0["obras"] if g["obra"] == "PG-B")
        meus = lambda k: {x["data"]: x for x in f[k] if x["colaborador_id"] == mundo["joao"]}  # noqa: E731
        assert meus("trab_dias")[d2.isoformat()]["ajustado"] is True               # o dia do ajuste: ✓, marcado
        assert meus("trab_dias")[d2.isoformat()]["obra_do_dia"] == "PG-A"
        assert meus("trab_dias")[d3.isoformat()]["obra_do_dia"] == "PG-B"
        assert meus("he_dias")[d1.isoformat()]["ajustado"] is False
        assert meus("trab_dias")[d2.isoformat()]["vinculo"] == "CTPS"
        s = fe.supervisao(f)
        assert [g["obra"] for g in s["obras"]][-1] == "PG-B" and s["obras"][-1].get("outra_empresa")
        assert dp.get("/erp/ponto/relatorios").status_code == 200
    finally:
        with db.conexao() as conn:
            db.executar(conn, "DELETE FROM ponto.feriados WHERE nome = 'Padroeira'")
        with banco.connect() as c:
            c.execute(text("UPDATE obras SET empresa_id = NULL WHERE codigo IN ('PG-A', 'PG-B')"))
            c.execute(text("UPDATE colaboradores SET empresa_id = NULL WHERE id = :i"), {"i": mundo["joao"]})
            c.commit()


def test_o_resumo_do_dia_para_o_quadrinho():
    """01/12/2026, o dono: "ao pousar o mouse sobre o dia (…) as batidas" — e a escala também."""
    from app.apps.ponto.core import ajustes, dia_resumido
    prev = ajustes.marcas_previstas([(420, 720), (780, 1020)])
    d = {"data": "2026-11-21", "dia_semana": "Sex", "obra_do_dia": "AA", "situacao": "FALTA_PARCIAL", "debito": 189,
         "previsto": 480, "trabalhado": 291, "previstas": [{"hora": p["hora"], "rotulo": p["rotulo"]} for p in prev],
         "faltando": ajustes.faltantes(prev, [421, 711, 952]),
         "batidas": [{"hora": "07:01", "status": "VALIDA", "obra": "AA"}, {"hora": "11:51", "status": "AJUSTADA", "obra": "AA"},
                     {"hora": "11:52", "status": "VALIDA", "obra": "AA", "desconsiderada": "repetida"},
                     {"hora": "15:52", "status": "VALIDA", "obra": "BB"}],
         "pendentes": [{"rotulo": "Ajuste de batida", "hora": "13:00"}], "alertas": ["FALTA_PARCIAL", "BATIDA_FALTANDO"]}
    r = dia_resumido.resumir(d)
    assert r["escala"] == "07:00–12:00 · 13:00–17:00"
    assert [(b["hora"], b["tipo"], b["obra"]) for b in r["batidas"]] == [
        ("07:01", "", ""), ("11:51", "aj", ""), ("11:52", "risc", ""), ("15:52", "", "BB")]
    textos = [l["texto"] for l in r["linhas"]] + [x["texto"] for l in r["linhas"] for x in l.get("resultado") or []]
    assert "Trabalhou 4:51" in textos and "-3:09 falta parcial (tarde)" in textos
    assert any("provável batida esquecida" in t for t in textos)
    assert any(t.startswith("⏳ Ajuste de batida esperando validação: 13:00") for t in textos)
    assert any("Batida faltando" in t for t in textos) and not any("Falta parcial" == t[2:] for t in textos)
    # a folga, e a extra com o percentual
    folga = dia_resumido.resumir({"data": "2026-11-22", "situacao": "DESCANSO", "previstas": [], "batidas": [],
                                  "trabalhado": 0})
    assert folga["escala"] == "folga — sem horário" and folga["linhas"][0]["texto"] == "Descanso"
    extra = dia_resumido.resumir({"data": "2026-11-18", "situacao": "OK", "trabalhado": 524, "extra": 46,
                                  "batidas": [{"hora": "07:02"}], "previstas": []}, 50)
    assert extra["linhas"][0]["resultado"][0]["texto"] == "+0:46 extra 50%"


@pytest.mark.banco
def test_o_quadrinho_le_os_dias_da_pessoa(app, mundo, banco):
    from app.apps.ponto import horario
    hoje = horario.hoje()
    d1 = dias_de_trabalho_antes(banco, hoje, quantos=3)[-1]
    for h, m in ((7, 1), (11, 51), (15, 52)):
        bater_via_chave(app, CPF_JOAO, local(d1, h, m))
    dp = como(app, mundo["dp"])
    de, ate = (d1 - dt.timedelta(days=3)).isoformat(), d1.isoformat()
    r = dp.get(f"/erp/api/ponto/pessoas/{mundo['joao']}/dias-resumidos?de={de}&ate={ate}")
    assert r.status_code == 200, r.get_json()
    dia = next(x for x in r.get_json()["dias"] if x["data"] == d1.isoformat())
    assert [b["hora"] for b in dia["batidas"]] == ["07:01", "11:51", "15:52"]
    assert dia["escala"] and any("esquecida" in l["texto"] for l in dia["linhas"])
    assert dp.get(f"/erp/api/ponto/pessoas/{mundo['joao']}/dias-resumidos?de=2026-01-01&ate=2026-12-31").status_code == 400
    assert dp.get(f"/erp/api/ponto/pessoas/{mundo['joao']}/dias-resumidos?de=x&ate=y").status_code == 400
    assert dp.get(f"/erp/api/ponto/pessoas/999999/dias-resumidos?de={de}&ate={ate}").status_code == 404


@pytest.mark.banco
def test_a_provavel_batida_esquecida_vai_para_a_conferencia(app, mundo, banco):
    """01/12/2026, o dono: "o provável esquecimento pode ir pra conferência e que seja melhor descrito"."""
    from app.apps.ponto import horario
    hoje = horario.hoje()
    uteis = dias_de_trabalho_antes(banco, hoje, quantos=6)
    d1, d2 = uteis[-1], uteis[-2]
    comp = f"{d1:%Y-%m}" if d1.day <= 25 else f"{(d1.replace(day=28) + dt.timedelta(days=4)):%Y-%m}"
    for h, m in ((7, 1), (11, 0), (15, 52)):                      # ímpar: esteve lá
        bater_via_chave(app, CPF_JOAO, local(d1, h, m))
    for h, m in ((7, 1), (11, 0)):                                # par: pode ser meia falta de verdade
        bater_via_chave(app, CPF_JOAO, local(d2, h, m))
    dp = como(app, mundo["dp"])
    corpo = {"competencia": comp, "descontar_esquecidas": "0", "refazer": True}
    f = dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()
    meus = lambda k: [x for x in f[k] if x["cpf"] == CPF_JOAO]  # noqa: E731
    faltas = meus("ant_faltas") + meus("cor_faltas_parciais")
    assert d1.isoformat() not in [x["data"] for x in faltas]                       # fora do desconto
    assert d2.isoformat() in [x["data"] for x in faltas]                           # a meia falta continua
    c = next(x for x in meus("conferencia") if x.get("tipo") == "BATIDA_ESQUECIDA")
    assert c["data"] == d1.isoformat() and "NÃO DESCONTADA" in c["aviso"]
    assert "bateu só 07:01, 11:00 e 15:52 (3 batidas); faltou bater a volta do intervalo" in c["aviso"]
    assert "peça o ajuste" in c["aviso"] and f["totais"]["esquecidas"] == 1 and f["descontar_esquecidas"] is False
    # depois de conferir, entra no desconto, marcada — e a escolha fica guardada
    f2 = dp.post("/erp/api/ponto/fechamento", json={**corpo, "descontar_esquecidas": "1"}).get_json()
    linha = next(x for x in [y for k in ("ant_faltas", "cor_faltas_parciais") for y in f2[k]]
                 if x["cpf"] == CPF_JOAO and x["data"] == d1.isoformat())
    assert linha["esquecida"] is True and linha["tipo"].startswith("Falta parcial (")
    assert dp.post("/erp/api/ponto/fechamento", json={"competencia": comp, "refazer": True}).get_json()["descontar_esquecidas"] is True
    dp.post("/erp/api/ponto/fechamento", json={**corpo, "descontar_esquecidas": "0"})
