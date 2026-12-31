# -*- coding: utf-8 -*-
"""Ponto — o fechamento da folha para a contabilidade (29/10/2026, core/fechamento.py): do dia 26 do mês
anterior ao 25 do mês da folha; o mês anterior em planilha, o corrente no .ps do Fortes (o inteiro) e em
planilha (o quebrado)."""
from __future__ import annotations

import datetime as dt
import io
import zipfile

import pytest
from sqlalchemy import text

from app.apps.ponto.core import fechamento as fe
from tests.test_ponto_gestao_banco import (CPF_JOAO, _schema_ponto2, app, bater_via_chave, como,  # noqa: F401
                                           local, mundo)


def test_os_periodos_da_folha():
    p = fe.periodos("2026-11")
    assert p["anterior"] == (dt.date(2026, 10, 26), dt.date(2026, 10, 31))
    assert p["corrente"] == (dt.date(2026, 11, 1), dt.date(2026, 11, 25))
    assert fe.periodos("2026-03")["anterior"] == (dt.date(2026, 2, 26), dt.date(2026, 2, 28))
    assert fe.periodos("2027-01")["anterior"] == (dt.date(2026, 12, 26), dt.date(2026, 12, 31))


def test_as_horas_extras_do_mes_em_hora_centesimal():
    """30/12/2026 — o formato que a contabilidade pediu: o total do mês por pessoa e evento, 3h50 = 3,83."""
    from app.apps.ponto.core import fechamento as fe
    assert fe.horas_centesimais(230) == 3.83 and fe.horas_centesimais(90) == 1.5
    assert fe.horas_centesimais(1) == 0.02 and fe.horas_centesimais(20) == 0.33
    linhas = [fe.linha_ps_centesimal("000387", "006", 230), fe.linha_ps_centesimal("000387", "003", 90)]
    assert linhas == ["10003870600000003.83000000000000.00", "10003870610000001.50000000000000.00"]
    assert fe.linha_ps_centesimal("000001", "005", 60)[7:10] == "062"
    assert fe.linha_ps_centesimal("000001", "004", 60)[7:10] == "064"
    texto = fe.arquivo_ps_mes(linhas).decode("ascii").split("\r\n")
    assert texto[0] == fe.CABECALHO_PS
    assert texto[3] == "Z00002000000000005.33000000000000.00000000000000.00"
    assert fe.arquivo_ps_mes([]).decode("ascii").split("\r\n")[1].startswith("Z00000")


def test_a_dre_so_quer_falta_inteira_meia_falta_e_he_do_mes_anterior_com_os_dias():
    from app.apps.ponto.core import fechamento as fe
    hoje = dt.date.today()
    d1, d2 = (hoje - dt.timedelta(days=40)).isoformat(), (hoje - dt.timedelta(days=39)).isoformat()
    base = {"colaborador_id": 1, "nome": "Ana", "cpf": "1", "vinculo": "CTPS"}
    f = {"anterior": {"de": d1, "ate": d2}, "corrente": {"de": d2, "ate": d2},
         "ant_faltas": [{**base, "data": d1, "tipo": "Falta integral", "minutos": 480},
                        {**base, "data": d2, "tipo": "Atraso ou saída antecipada", "minutos": 30},
                        {**base, "data": d2, "tipo": "Desconto do banco de horas", "minutos": 60}],
         "cor_faltas_integrais": [{**base, "data": d2, "tipo": "Falta integral", "minutos": 480}],
         "cor_faltas_parciais": [
             {**base, "data": d2, "tipo": "Falta parcial (tarde)", "minutos": 240},
             {**base, "vinculo": "Prestador", "nome": "Beto", "data": d2, "tipo": "Falta integral", "minutos": 480},
             # 30/12/2026: o almoço sem bater ("dia todo", 1 minuto) e a meia falta pequena não são meia falta
             {**base, "data": d2, "tipo": "Falta parcial (dia todo)", "minutos": 1},
             {**base, "data": d2, "tipo": "Falta parcial (manhã)", "minutos": 10}],
         "he_minima": 15,
         "ant_extras": [{**base, "he50": 150, "he100": 0, "he60": 0, "he70": 0, "minutos": 150}],
         "ant_extras_dias": [{**base, "data": d1, "evento": "006", "minutos": 90},
                             {**base, "data": d2, "evento": "006", "minutos": 60}],
         "abatimentos": []}
    # a inteira do corrente vai no .ps, não na planilha (30/12/2026)
    fal = fe.faltas_da_dre(f)
    assert [x["tipo"] for x in fal["anterior"]] == ["Falta integral"]
    assert [x["tipo"] for x in fal["corrente"]] == ["Falta parcial (tarde)"]
    he = fe.extras_anteriores_da_dre(f)
    assert len(he) == 1 and he[0]["evento"] == "060" and he[0]["minutos"] == 150
    assert he[0]["observacao"] == f"{d1[8:10]}/{d1[5:7]}: 1:30; {d2[8:10]}/{d2[5:7]}: 1:00"
    assert fe.excel_dre(f, [])[:2] == b"PK"


def test_o_arquivo_ps_do_fortes():
    """O exemplo do documento do dono (`prompt_geracao_ps.md`), linha por linha."""
    linhas = [fe.linha_ps("001234", "001", dt.date(2025, 5, 15), 1),
              fe.linha_ps("005678", "004", dt.date(2025, 5, 15), 1),
              fe.linha_ps("009999", "003", dt.date(2025, 5, 16), 1)]
    assert linhas == ["3001234001150520250001", "3005678004150520250001", "3009999003160520250001"]
    texto = fe.arquivo_ps(linhas).decode("ascii").split("\r\n")
    assert texto[0] == "07AC        PONTO     0013                                        "
    assert texto[4] == "Z000030000000000000000000000000000000.000000000000000.00" and texto[5] == ""
    assert fe.id_fortes_ok("1234") == ("001234", None) and fe.id_fortes_ok("000013") == ("000013", None)
    assert fe.id_fortes_ok("")[1] == "ID Fortes ausente"
    assert "mais de 6 dígitos" in fe.id_fortes_ok("1234567")[1]          # não trunca calado
    with pytest.raises(ValueError):
        fe.linha_ps("000001", "006", dt.date(2025, 5, 1), 0)


def test_o_percentual_da_hora_extra_por_estado_e_obra():
    from app.apps.ponto.core import hora_extra as he
    assert he.tipo_do_dia(dt.date(2026, 11, 2), "Finados") == "feriado"            # o feriado vence a segunda
    assert [he.tipo_do_dia(dt.date(2026, 11, d), None) for d in (6, 7, 8)] == ["semana", "sabado", "domingo"]
    cfg = {"padrao": dict(he.PADRAO), "uf": {"SP": {**he.PADRAO, "semana": 60}},
           "obra": {"AP-01": {**he.PADRAO, "semana": 70, "sabado": 100}}}
    assert he.regra_de(cfg, "AP-01", "SP")[1] == "obra AP-01"                     # a obra vence o estado
    assert he.percentual_do_dia(cfg, dt.date(2026, 11, 6), None, "AP-01", "SP") == 70
    assert he.percentual_do_dia(cfg, dt.date(2026, 11, 6), None, "BR-09", "SP") == 60
    assert he.percentual_do_dia(cfg, dt.date(2026, 11, 6), None, "BR-09", "CE") == 50
    assert fe.evento_da_hora_extra({"data": "2026-11-07"}, cfg, "AP-01", None) == "003"   # sábado da AP-01: 100%
    assert fe.evento_da_hora_extra({"data": "2026-11-06"}, cfg, "AP-01", None) == "004"


def test_as_horas_extras_para_a_supervisao_por_obra():
    f = {"anterior": {"de": "2026-10-26"}, "corrente": {"ate": "2026-11-25"},
         "he_dias": [{"colaborador_id": 1, "nome": "ANA", "obra_do_dia": "AP-01", "obra_nome": "Escola", "data": "2026-10-27",
                      "minutos": 90},
                     {"colaborador_id": 1, "nome": "ANA", "obra_do_dia": "BR-02", "obra_nome": "", "data": "2026-11-03",
                      "minutos": 60},
                     {"colaborador_id": 2, "nome": "BIA", "obra_do_dia": "AP-01", "obra_nome": "Escola", "data": "2026-10-27",
                      "minutos": 30}]}
    s = fe.supervisao(f)
    assert s["dias"][0] == "2026-10-26" and s["dias"][-1] == "2026-11-25" and len(s["dias"]) == 31
    assert [g["obra"] for g in s["obras"]] == ["AP-01", "BR-02"]                     # quem bateu em duas, nas duas
    ap = s["obras"][0]
    assert ap["total"] == 120 and ap["por_dia"] == {"2026-10-27": 120} and [p["nome"] for p in ap["pessoas"]] == ["ANA", "BIA"]
    assert s["total"] == 180


def test_os_atrasos_abatidos_das_horas_extras():
    """30/10/2026, o dono: "o cara tem meia hora negativa e tem uma hora de extra, aí ele vai ficar só com meia hora"."""
    pool = {"006": 60, "003": 120}
    linhas = [{"minutos": 30}, {"minutos": 50}]
    assert fe.abater(pool, linhas) == 80
    assert pool == {"003": 100} and [x["minutos"] for x in linhas] == [0, 0]   # primeiro da de menor percentual
    pool = {("006", "2026-11-25"): 20}
    linhas = [{"minutos": 45}]
    assert fe.abater(pool, linhas) == 20 and pool == {} and linhas[0]["minutos"] == 25   # o que sobra fica atraso
    # no calendário: a hora a menos aparece, o atraso soma em "atrasos" e, ligado o abatimento, sai do saldo
    f = {"anterior": {"de": "2026-10-26"}, "corrente": {"ate": "2026-11-25"}, "abater": True,
         "he_dias": [{"colaborador_id": 1, "nome": "ANA", "obra_do_dia": "AP-01", "data": "2026-10-27", "minutos": 60}],
         "neg_dias": [{"colaborador_id": 1, "nome": "ANA", "obra_do_dia": "AP-01", "data": "2026-10-28", "minutos": 30,
                       "tipo": "ATRASO"},
                      {"colaborador_id": 1, "nome": "ANA", "obra_do_dia": "AP-01", "data": "2026-10-29", "minutos": 300,
                       "tipo": "PARCIAL"}]}
    p = fe.supervisao(f)["obras"][0]["pessoas"][0]
    assert (p["total"], p["atrasos"], p["saldo"]) == (60, 30, 30) and set(p["negativos"]) == {"2026-10-28", "2026-10-29"}
    assert fe.supervisao({**f, "abater": False})["obras"][0]["pessoas"][0]["saldo"] == 60
    # 30/10/2026: o dia trabalhado sem hora a mais nem a menos ganha o ✓ — só de quem já está no calendário
    trab = [{"colaborador_id": 1, "nome": "ANA", "obra_do_dia": "AP-01", "data": "2026-10-30", "minutos": 540},
            {"colaborador_id": 2, "nome": "BETO", "obra_do_dia": "AP-01", "data": "2026-10-30", "minutos": 540}]
    s = fe.supervisao({**f, "trab_dias": trab})
    assert [p["nome"] for p in s["obras"][0]["pessoas"]] == ["ANA"]
    assert s["obras"][0]["pessoas"][0]["trabalhou"] == {"2026-10-30": 540}
    # 31/10/2026, o calendário geral: ligado, entra também quem só trabalhou no horário (o BETO)
    s = fe.supervisao({**f, "trab_dias": trab, "calendario_todos": True})
    assert [p["nome"] for p in s["obras"][0]["pessoas"]] == ["ANA", "BETO"]
    import io
    from openpyxl import load_workbook
    planilha = load_workbook(io.BytesIO(fe.excel_supervisao({**f, "trab_dias": trab, "competencia": "2026-11",
                                                               "gerado_em": "hoje"}))).active
    assert "✓" in {v for linha in planilha.iter_rows(values_only=True) for v in linha}


def test_as_regras_do_dia():
    assert fe.evento_da_hora_extra({"data": "2026-11-01"}) == "003"           # domingo
    assert fe.evento_da_hora_extra({"data": "2026-11-02", "feriado": "Finados"}) == "003"
    assert fe.evento_da_hora_extra({"data": "2026-11-07"}) == "006"           # sábado: 50% (o padrão)
    assert fe.falta_do_dia({"situacao": "FALTA", "previsto": 540})["tipo"] == "INTEGRAL"
    assert fe.falta_do_dia({"situacao": "FALTA_PARCIAL", "debito": 300}) == {"tipo": "PARCIAL", "rotulo": "Falta parcial",
                                                                            "minutos": 300, "periodo": "",
                                                                            "esquecida": False}
    assert fe.falta_do_dia({"situacao": "OK", "debito": 60})["tipo"] == "ATRASO"
    assert fe.falta_do_dia({"situacao": "FALTA", "previsto": 540, "ocorrencia": {"tipo": "ATESTADO"}}) is None
    assert fe.falta_do_dia({"situacao": "OK", "debito": 0}) is None


def _dia_do_corrente(banco, hoje: dt.date) -> tuple[dt.date, dt.date | None] | None:
    """Um dia de trabalho já passado, entre o dia 2 e o 24, cujo SEGUINTE
    também é dia de trabalho — o teste mede um dia com extra e o seguinte com
    falta parcial, então os dois precisam valer. Devolve também um dia ANTERIOR
    de trabalho, no mesmo mês, para a parte da extra pequena.

    ⚠️ FERIADO CONTA (03/11/2026): este teste quebrou no dia seguinte a Finados,
    porque escolhia "segunda a quinta" só pelo dia da semana e caiu em 02/11.
    Em feriado a extra vira 100% e o dia sai dos previstos. O
    `dias_de_trabalho_antes` pula feriado nacional; o par de dias seguidos
    continua sendo exigido aqui.

    ⚠️ E QUEBROU DE NOVO EM 11/11/2026, pelo MESMO motivo, no outro dia que o
    teste usa: o `dia` já era escolhido pulando feriado, mas o dia da extra
    pequena era `dia - 7` na marra — e caiu em 02/11, Finados. Daí ele vir
    daqui também, e não de uma subtração: feriado não é dia de trabalho em
    lugar nenhum do teste.
    """
    from tests.test_ponto_gestao_banco import dias_de_trabalho_antes
    uteis = set(dias_de_trabalho_antes(banco, hoje, quantos=20, dias_da_semana=(0, 1, 2, 3)))
    for d in sorted(uteis, reverse=True):
        if 2 <= d.day <= 24 and (d + dt.timedelta(days=1)) in uteis:
            # O mais recente dia de trabalho ANTES dele, no mesmo mês.
            antes = [x for x in uteis if x < d and x.month == d.month]
            return d, (max(antes) if antes else None)
    return None


@pytest.mark.banco
def test_o_fechamento_separa_o_inteiro_do_quebrado(app, mundo, banco, banco_analisesps, monkeypatch):
    from app.apps.ponto import horario
    escolha = _dia_do_corrente(banco, horario.hoje())
    if not escolha:
        pytest.skip("nenhum par de dias de trabalho seguidos entre 2 e 24 nos últimos 60 dias")
    dia, pequeno = escolha
    with banco.connect() as conn:                       # o ID Fortes vem do cadastro da Análise de SPs
        conn.execute(text("INSERT INTO analisesps.colaborador (cpf, nome, celular, cargo, fase, obra_codigo, id_fortes) "
                          "VALUES (:c, 'João Obra A', '85999990000', 'Pedreiro', 'Colaboradores Ativos', 'PG-A', '000123')"),
                     {"c": CPF_JOAO})
        conn.commit()
    from app.apps.ponto.core import registro
    registro.esquecer()
    # um dia com 2h30 de extra (dia útil: 50%), e o seguinte só com a manhã (falta parcial de 5 h)
    for h, m in ((7, 0), (11, 0), (12, 0), (19, 30)):
        bater_via_chave(app, CPF_JOAO, local(dia, h, m))
    seguinte = dia + dt.timedelta(days=1)
    for h, m in ((7, 0), (11, 0)):
        bater_via_chave(app, CPF_JOAO, local(seguinte, h, m))
    dp, sup = como(app, mundo["dp"]), como(app, mundo["sup"])
    # a obra PG-A paga 70% na semana (regra por obra); só quem configura o ponto mexe
    regra = {"escopo": "OBRA", "chave": "pg-a", "semana": 70, "sabado": 100, "domingo": 100, "feriado": 100}
    assert sup.post("/erp/api/ponto/hora-extra/percentuais", json=regra).status_code == 403
    assert dp.post("/erp/api/ponto/hora-extra/percentuais", json={**regra, "semana": 55}).status_code == 400
    r = dp.post("/erp/api/ponto/hora-extra/percentuais", json=regra)
    assert r.status_code == 200 and any(x["rotulo"] == "Obra PG-A" and x["semana"] == 70 for x in r.get_json()["regras"])
    corpo = {"competencia": f"{dia:%Y-%m}"}
    assert sup.post("/erp/api/ponto/fechamento", json=corpo).status_code == 403     # é do DP
    r = dp.post("/erp/api/ponto/fechamento", json=corpo)
    assert r.status_code == 200, r.get_json()
    f = r.get_json()
    joao = lambda chave: [x for x in f[chave] if x["cpf"] == CPF_JOAO]      # noqa: E731
    # o resumo do WhatsApp (31/10/2026): a falta parcial diz o que foi batido e quantas faltaram; a noite fora do ciclo
    # vem numa lista própria
    parcial = next(x for x in joao("neg_dias") if x["data"] == seguinte.isoformat())
    assert parcial["tipo"] == "PARCIAL" and parcial["batidas"] == "07:00 11:00" and parcial["faltam"] == 2
    assert f["fora_ciclo"] == []
    # 01/12/2026: o período sem prova no nome; com duas batidas (só a manhã) pode ser meia falta de verdade
    assert [x["data"] for x in joao("cor_faltas_parciais") if x["tipo"] == "Falta parcial (tarde)"] == [seguinte.isoformat()]
    assert parcial["periodo"] == "tarde" and parcial["esquecida"] is False
    assert next(x for x in joao("cor_faltas_parciais") if x["data"] == seguinte.isoformat())["minutos"] == 300
    he = joao("cor_extras_integrais")
    assert [(x["evento"], x["horas"]) for x in he] == [("004", 2)]                 # 70%: a regra da obra
    # 01/12/2026, o dono: "quero que tenha a data correta" — o dia em que a hora foi feita, não o 25
    assert f["por_dia"] is True and [x["data"] for x in he] == [dia.isoformat()]
    assert [x["data"] for x in joao("cor_extras_quebradas")] == [dia.isoformat()]
    assert [x["minutos"] for x in joao("cor_extras_quebradas")] == [30]
    # a soma por pessoa e tipo de hora extra também vem para a tela (01/12/2026)
    assert [(x["evento"], x["minutos"]) for x in joao("cor_extras_quebradas_total")] == [("004", 30)]
    integrais = joao("cor_faltas_integrais")
    assert all(x["id_fortes"] == "000123" for x in integrais)
    assert len([l for l in f["ps_faltas"] if l[1:7] == "000123"]) == len(integrais)
    # o .ps leva o dia em que a hora foi feita (01/12/2026; antes, o total do período com a data do dia 25)
    assert f"3000123004{dia:%d%m%Y}0002" in f["ps_extras"]
    # 30/12/2026 — as horas extras do mês em hora centesimal: 2h30 a 70% → evento 064, 2,50 h, o mês somado
    assert "1000123064" + "0000002.50" + "000000000000.00" in f["ps_extras_mes"]
    cent = dp.post("/erp/api/ponto/fechamento/arquivo", json={**corpo, "arquivo": "ps_extras_mes"})
    assert cent.status_code == 200 and b"1000123064" in cent.data
    assert "centesimal" in cent.headers["Content-Disposition"]
    # 30/12/2026 — o relatório da DRE: um zip com a planilha de três abas e os dois .ps
    import zipfile as _zf
    dre = dp.post("/erp/api/ponto/fechamento/arquivo", json={**corpo, "arquivo": "dre"})
    assert dre.status_code == 200, dre.data[:300]
    z = _zf.ZipFile(io.BytesIO(dre.data))
    nomes = sorted(z.namelist())
    assert any(n.startswith("relatorio_dre_") and n.endswith(".xlsx") for n in nomes)
    assert any(n.startswith("faltas_") for n in nomes) and any("centesimal" in n for n in nomes)
    from openpyxl import load_workbook as _lw_dre
    wb = _lw_dre(io.BytesIO(z.read(next(n for n in nomes if n.endswith(".xlsx")))))
    assert wb.sheetnames == ["Faltas mês anterior", "Meias faltas mês corrente", "Ausências mês anterior",
                             "Ausências mês corrente", "HE mês anterior"]
    faltas_dre = [[c.value for c in l] for l in wb["Meias faltas mês corrente"].iter_rows(min_row=3)
                  if l[0].value == "João Obra A"]
    # a meia falta do João (a tarde do dia seguinte) entra como "Meia falta"; atraso não entra
    assert any(str(l[7]).startswith("Meia falta") for l in faltas_dre), faltas_dre
    assert not any("Atraso" in str(l[7]) for l in faltas_dre)
    # sem linha em branco entre as pessoas
    for ws in wb.worksheets:
        assert all(any(c.value not in (None, "") for c in l) for l in ws.iter_rows(min_row=1))
    # para a supervisão: a hora extra do dia, na obra em que foi feita
    assert [(x["obra_do_dia"], x["data"], x["minutos"]) for x in f["he_dias"] if x["cpf"] == CPF_JOAO] == \
        [("PG-A", dia.isoformat(), 150)]
    sup_xlsx = dp.post("/erp/api/ponto/fechamento/arquivo", json={**corpo, "arquivo": "supervisao"})
    from openpyxl import load_workbook as _lw
    ws = _lw(io.BytesIO(sup_xlsx.data))["Horas extras por obra"]
    assert ws.page_setup.orientation == "landscape"
    assert any(str(c.value or "").startswith("Obra PG-A") for c in ws["A"])
    # 30/12/2026 — quem iria ao .ps sem código vem numa lista; o código gravado na tela vai ao cadastro e à cópia
    for x in f["sem_id_fortes"]:
        assert x["colaborador_id"] and x["motivo"]
    with banco.connect() as conn:
        mid = conn.execute(text("SELECT id FROM public.colaboradores WHERE nome = 'Maria Obra B'")).scalar()
    assert mid, "a Maria do mundo de teste"
    maria = {"colaborador_id": mid}
    if mid:
        ruim = dp.post("/erp/api/ponto/fechamento/id-fortes",
                       json={"itens": [{"colaborador_id": maria["colaborador_id"], "codigo": "123"}]}).get_json()
        assert ruim["gravados"] == 0 and "já é de João Obra A" in ruim["resultados"][0]["erro"]
        ok = dp.post("/erp/api/ponto/fechamento/id-fortes",
                     json={"itens": [{"colaborador_id": maria["colaborador_id"], "codigo": "777"}]}).get_json()
        assert ok["gravados"] == 1 and ok["resultados"][0]["codigo"] == "000777"
    assert como(app, mundo["sup"]).post("/erp/api/ponto/fechamento/id-fortes", json={"itens": []}).status_code == 403
    # 31/12/2026 — a conferência da folha da contabilidade: a folha (aqui montada em memória, no lugar do .xls) ×
    # o que o fechamento mandaria (nenhum arquivo nosso enviado: gerado na hora) e a obra pelo ponto
    from app.apps.analisesps import folha_analitica as _fan
    from app.apps.ponto.core import conferencia_folha as _cf
    with banco.connect() as conn:
        conn.execute(text("UPDATE obras SET centro_custo_contabil = '111.01 - OBRA PG-A' WHERE codigo = 'PG-A'"))
        conn.commit()
    lida = _fan.FolhaAnalitica(mes=dia.month, ano=dia.year, pessoas=[_fan.PessoaAnalitica(
        id_fortes="000123", nome="JOAO OBRA A", setor="999.01 - OBRA OUTRA/SETOR",
        eventos=[_fan.Evento("064", "Hora Extra 70%", "2h30min")])])
    _sep = _cf.separar
    monkeypatch.setattr(_cf, "separar", lambda arqs: {**_sep([]), "analitica": lida})
    envio = lambda **extra: {"arquivos": (io.BytesIO(b"folha"), "folha.xls"), **extra}   # noqa: E731
    assert sup.post("/erp/api/ponto/fechamento/conferir-folha", data=envio(),
                    content_type="multipart/form-data").status_code == 403
    r = dp.post("/erp/api/ponto/fechamento/conferir-folha", data=envio(), content_type="multipart/form-data")
    assert r.status_code == 200, r.get_json()
    c = r.get_json()
    assert all(v.startswith("gerado") for v in c["origem"].values())
    he70 = next(x for x in c["resumo"] if x["parte"] == "he_mes:064")
    assert he70["batem"] == 1 and he70["divergem"] == 0                    # 2h30 mandadas, 2h30 lançadas
    joao_obra = next(o for o in c["obras"] if o["id_fortes"] == "000123")
    assert joao_obra["situacao"] == "divergente" and joao_obra["obra_ponto"] == "PG-A"
    assert "111.01" in joao_obra["obs"] and "999.01" in joao_obra["obs"]
    x = dp.post("/erp/api/ponto/fechamento/conferir-folha", data=envio(formato="xlsx"),
                content_type="multipart/form-data")
    assert x.status_code == 200 and x.data[:2] == b"PK"
    assert dp.post("/erp/api/ponto/fechamento/conferir-folha", data={},
                   content_type="multipart/form-data").status_code == 400
    # a Maria não tem ID Fortes: fica fora do .ps e aparece na conferência (se tiver falta)
    if any(x["nome"] == "Maria Obra B" for x in f["cor_faltas_integrais"]):
        assert any("ID Fortes ausente" in x["aviso"] for x in f["conferencia"] if x["nome"] == "Maria Obra B")
    # os arquivos: o .ps, o Excel com as abas e os três num zip
    ps = dp.post("/erp/api/ponto/fechamento/arquivo", json={**corpo, "arquivo": "ps_extras"})
    assert ps.status_code == 200 and ps.data.startswith(b"07AC") and b"\r\nZ0000" in ps.data
    z = zipfile.ZipFile(io.BytesIO(dp.post("/erp/api/ponto/fechamento/arquivo", json={**corpo, "arquivo": "zip"}).data))
    assert sorted(z.namelist()) == sorted([f"fechamento_folha_{dia:%Y%m}.xlsx", f"faltas_{dia:%Y%m}.ps",
                                           f"horas_extras_{dia:%Y%m}.ps"])
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(z.read(f"fechamento_folha_{dia:%Y%m}.xlsx")))
    assert wb.sheetnames == ["Resumo", "Ant - Faltas por pessoa", "Ant - Faltas", "Ant - Horas extras", "Ant - HE por dia", "Faltas integrais",
                             "Faltas parciais", "HE integrais", "HE quebradas - total", "HE quebradas - por dia",
                             "Conferência"]
    uma = load_workbook(io.BytesIO(dp.post("/erp/api/ponto/fechamento/arquivo",
                                           json={**corpo, "arquivo": "cor_extras_quebradas"}).data))
    assert uma.sheetnames == ["HE quebradas - total", "HE quebradas - por dia"]   # 01/12/2026: a soma vem primeiro
    assert dp.post("/erp/api/ponto/fechamento/arquivo", json={**corpo, "arquivo": "outro"}).status_code == 400

    # as horas a menos no calendário (30/10/2026): a falta parcial do dia seguinte aparece, em vermelho
    assert [(x["data"], x["tipo"], x["minutos"]) for x in f["neg_dias"] if x["cpf"] == CPF_JOAO and x["data"] == seguinte.isoformat()] \
        == [(seguinte.isoformat(), "PARCIAL", 300)]
    fa = dp.post("/erp/api/ponto/fechamento", json={**corpo, "abater": "1"}).get_json()
    assert fa["abater"] is True and dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()["abater"] is True
    # a falta parcial não é abatida: as 2 h de extra continuam
    assert [(x["evento"], x["horas"]) for x in fa["cor_extras_integrais"] if x["cpf"] == CPF_JOAO] == [("004", 2)]
    assert dp.post("/erp/api/ponto/fechamento", json={**corpo, "abater": "0"}).get_json()["abater"] is False

    # a hora extra pequena DESCONSIDERADA (30/10/2026): o dia com até N minutos de extra não entra; a escolha fica
    # guardada até mudar
    # `pequeno` vem do mesmo filtro que `dia` (pula feriado), e não de uma
    # subtração de sete dias — ver o aviso em `_dia_do_corrente`.
    if pequeno:
        for h, m in ((7, 0), (11, 0), (12, 0), (17, 8)):
            bater_via_chave(app, CPF_JOAO, local(pequeno, h, m))
        fp = dp.post("/erp/api/ponto/fechamento", json={**corpo, "he_minima": 10}).get_json()
        assert fp["he_minima"] == 10
        assert [(x["data"], x["desconsiderada"]) for x in fp["he_dias"] if x["cpf"] == CPF_JOAO] == \
            [(pequeno.isoformat(), True), (dia.isoformat(), False)]
        assert [x["minutos"] for x in fp["cor_extras_quebradas"] if x["cpf"] == CPF_JOAO] == [30]   # os 8 min não entram
        assert fp["totais"]["he_desconsideradas_dias"] == 1 and fp["totais"]["he_desconsideradas_minutos"] == 8
        assert dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()["he_minima"] == 10       # guardada
    assert dp.post("/erp/api/ponto/fechamento", json={**corpo, "he_minima": 500}).status_code == 400
    # 06/11/2026 a trava foi de 10 min (CLT, art. 58 §1º); 25/11/2026 o dono destravou ("quase 20 minutos (…) deixa
    # ele livre"): até 120, como antes — 121 é recusado
    assert dp.post("/erp/api/ponto/fechamento", json={**corpo, "he_minima": 20}).get_json()["he_minima"] == 20
    assert dp.post("/erp/api/ponto/fechamento", json={**corpo, "he_minima": 121}).status_code == 400
    from app.apps.ponto import db as _db
    from app.apps.ponto.core import parametros as _par
    with _db.conexao() as conn:
        _par.gravar(conn, fe.PARAMETRO_HE_MINIMA, "120", "guardado")
        assert fe.he_minima(conn) == 120
    assert dp.post("/erp/api/ponto/fechamento", json={**corpo, "he_minima": 0}).get_json()["he_minima"] == 0

    # NEGAR a hora extra do dia na conferência (29/10/2026, migração 019): sai de todas as contas
    item = {"colaborador_id": mundo["joao"], "data": dia.isoformat(), "minutos": 150}
    assert sup.post("/erp/api/ponto/horas-extras/negar", json={"itens": [item], "motivo": "não autorizada"}).status_code == 403
    assert dp.post("/erp/api/ponto/horas-extras/negar", json={"itens": [item], "motivo": "curto"}).status_code == 400
    r = dp.post("/erp/api/ponto/horas-extras/negar", json={"itens": [item], "motivo": "hora extra não autorizada pelo engenheiro"})
    assert r.status_code == 200 and r.get_json()["alteradas"] == 1
    f2 = dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()
    assert not [x for x in f2["cor_extras_integrais"] if x["cpf"] == CPF_JOAO]
    neg = [x for x in f2["he_dias"] if x["cpf"] == CPF_JOAO and x["data"] == dia.isoformat()]
    assert [(x["negada"], x["minutos"]) for x in neg] == [(True, 150)] and "engenheiro" in neg[0]["negada_motivo"]
    assert all(dia.isoformat() in p["negadas"] and dia.isoformat() not in p["dias"]
               for g in fe.supervisao(f2)["obras"] for p in g["pessoas"]
               if p["cpf"] == CPF_JOAO)                         # no calendário, aparece, mas fora da soma
    esp = dp.get(f"/erp/api/ponto/espelho/{mundo['joao']}?competencia={dia:%Y-%m}").get_json()
    d_esp = next(x for x in esp["dias"] if x["data"] == dia.isoformat())
    assert d_esp["extra"] == 0 and d_esp["extra_negada"] == 150 and "HORA_EXTRA_NEGADA" in d_esp["alertas"]
    # e volta a contar
    assert dp.post("/erp/api/ponto/horas-extras/negar", json={"itens": [item], "voltar": True}).get_json()["alteradas"] == 1
    f3 = dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()
    assert [(x["evento"], x["horas"]) for x in f3["cor_extras_integrais"] if x["cpf"] == CPF_JOAO][:1] == [("004", 2)]

    # SÓ CTPS entra nas contas de horas (29/10/2026): o prestador de serviço sai do fechamento e dos relatórios
    with banco.connect() as conn:
        conn.execute(text("UPDATE analisesps.colaborador SET tipo = 'Prestador de Serviço' WHERE cpf = :c"), {"c": CPF_JOAO})
        conn.commit()
    registro.esquecer()
    from app.apps.ponto import db as _db
    from app.apps.ponto.core import parametros as _par
    with _db.conexao() as conn:                          # a base de pessoas é a planilha (o padrão da produção)
        _par.gravar(conn, registro.PARAMETRO_FONTE, registro.FONTE_REGISTRO, "teste")
    registro.esquecer()
    f4 = dp.post("/erp/api/ponto/fechamento", json=corpo).get_json()
    assert not [x for k in ("he_dias", "cor_faltas_integrais", "cor_faltas_parciais") for x in f4[k] if x["cpf"] == CPF_JOAO]
    rel = dp.post("/erp/api/ponto/relatorios", json={"tipo": "extras", "de": dia.isoformat(), "ate": dia.isoformat()}).get_json()
    assert not [x for x in rel["linhas"] if x["cpf"] == CPF_JOAO]


def test_a_falta_parcial_diz_o_periodo_e_a_batida_esquecida():
    """01/12/2026, o dono: "Falta parcial 4h06 07:01 11:54 — gostaria de ter (manhã) ou (tarde)"; e em "11:52 13:02
    16:54" e "07:01 11:51 15:52": "grande chance dessa pessoa não ter faltado e apenas ter sido esquecido"."""
    from app.apps.ponto.core import ajustes
    prev = ajustes.marcas_previstas([(420, 720), (780, 1020)])          # 07–12 / 13–17

    def dia(*minutos):
        return {"situacao": "FALTA_PARCIAL", "debito": 300,
                "previstas": [{"hora": p["hora"], "rotulo": p["rotulo"]} for p in prev],
                "faltando": ajustes.faltantes(prev, list(minutos)),
                "batidas": [{"hora": f"{m // 60:02d}:{m % 60:02d}", "status": "VALIDA"} for m in minutos]}
    assert fe.falta_do_dia(dia(712, 782, 1014))["rotulo"] == "Falta parcial (manhã)"          # 11:52 13:02 16:54
    assert fe.falta_do_dia(dia(712, 782, 1014))["esquecida"] is True
    assert fe.falta_do_dia(dia(421, 711, 952))["rotulo"] == "Falta parcial (tarde)"           # 07:01 11:51 15:52
    assert fe.falta_do_dia(dia(421, 711, 952))["esquecida"] is True
    assert fe.falta_do_dia(dia(421, 714)) | {} == {"tipo": "PARCIAL", "rotulo": "Falta parcial (tarde)",
                                                  "minutos": 300, "periodo": "tarde", "esquecida": False}
    assert fe.falta_do_dia(dia(1022))["rotulo"] == "Falta parcial (dia todo)"
    # a batida riscada (repetida) não conta para o ímpar
    d = dia(421, 714)
    d["batidas"].append({"hora": "11:55", "status": "VALIDA", "desconsiderada": "repetida"})
    assert fe.falta_do_dia(d)["esquecida"] is False
    # a noite
    noite = ajustes.marcas_previstas([(1080, 1320), (1380, 1800)])
    d = {"situacao": "FALTA_PARCIAL", "debito": 60, "previstas": noite,
         "faltando": [{"rotulo": "Volta do intervalo"}], "batidas": [{"hora": "18:00"}, {"hora": "22:00"}, {"hora": "06:00"}]}
    assert fe.falta_do_dia(d)["rotulo"] == "Falta parcial (noite)"



def test_as_horas_quebradas_somadas_por_pessoa():
    """01/12/2026, o dono: "se uma pessoa tem 2 minutos e 5 minutos no dia e 3 no outro, eu quero que some"."""
    base = {"nome": "Ana", "cpf": "1", "id_fortes": "9", "funcao": "Pedreiro", "obra": "AA"}
    linhas = [{**base, "evento": "006", "rotulo": "Hora extra 50%", "data": "2026-11-03", "minutos": 7},
              {**base, "evento": "006", "rotulo": "Hora extra 50%", "data": "2026-11-04", "minutos": 3},
              {**base, "evento": "003", "rotulo": "Hora extra 100%", "data": "2026-11-08", "minutos": 50},
              {**base, "nome": "Bia", "cpf": "2", "evento": "006", "rotulo": "Hora extra 50%", "data": "2026-11-03",
               "minutos": 46}]
    s = fe.quebradas_por_pessoa(linhas)
    assert [(x["nome"], x["evento"], x["minutos"]) for x in s] == [("Ana", "003", 50), ("Ana", "006", 10), ("Bia", "006", 46)]
    assert s[1]["dias"] == ["03/11 (7 min)", "04/11 (3 min)"]



def test_as_faltas_do_mes_anterior_contadas_por_pessoa():
    """01/12/2026, o dono: "preciso que o relatório de faltas do mês anterior tenha uma aba com a qtd de faltas por
    pessoa"."""
    b = {"nome": "Ana", "cpf": "1", "id_fortes": "9", "funcao": "Pedreiro", "obra": "AA"}
    linhas = [{**b, "data": "2026-10-27", "tipo": "Falta integral", "minutos": 540},
              {**b, "data": "2026-10-28", "tipo": "Falta parcial (tarde)", "minutos": 240},
              {**b, "data": "2026-10-29", "tipo": "Atraso ou saída antecipada", "minutos": 30},
              {**b, "nome": "Bia", "cpf": "2", "data": "2026-10-29", "tipo": "Falta integral", "minutos": 480}]
    s = fe.faltas_por_pessoa(linhas)
    assert [(x["nome"], x["integrais"], x["parciais"], x["min_integrais"] + x["min_parciais"]) for x in s] == [
        ("Ana", 1, 2, 810), ("Bia", 1, 0, 480)]
    assert s[0]["dias"] == ["27/10", "28/10 (parcial)", "29/10 (parcial)"]
