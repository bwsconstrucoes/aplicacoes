# -*- coding: utf-8 -*-
"""Ponto — a QUALIDADE do ponto (17/10/2026, core/qualidade.py): o dia em dia, o
índice, os pontos e o selo; o ranking por obra e por responsável; o limite de
ajustes; e quem vê o quê (a pessoa, o dela; o responsável pelo ponto da obra, a
equipe; a gestão, as obras que alcança). Contra um Postgres DE VERDADE."""
from __future__ import annotations

import datetime as dt

import pytest

from tests.test_ponto_gestao_banco import (CPF_JOAO, CPF_MARIA, OBRA_A, _entrar_no_app,  # noqa: F401
                                           _schema_ponto2, app, como, mundo)
from tests.test_ponto_qr_banco import _foto, _tablet

pytestmark = pytest.mark.banco


@pytest.fixture(autouse=True)
def _conta_nova():
    """A guarda da qualidade não cai mais a cada batida (21/10/2026): cada teste
    começa sem o que o anterior calculou."""
    from app.apps.ponto.core import qualidade
    qualidade.esquecer()
    yield
    qualidade.esquecer()


def _mes_passado():
    from app.apps.ponto import horario
    fim = horario.hoje().replace(day=1) - dt.timedelta(days=1)
    return fim.replace(day=1), fim


def _bater(cpf, dia, hora, minuto, obra="PG-A"):
    from app.apps.ponto import db, horario
    from app.apps.ponto.core import marcacoes
    with db.conexao() as conn:
        marcacoes.registrar(conn, cpf=cpf, obra=obra, origem="IDFACE", via_chave=True,
                            agora=dt.datetime(dia.year, dia.month, dia.day, hora, minuto,
                                              tzinfo=horario.FUSO).astimezone(dt.timezone.utc))


def test_regras_puras_do_selo_e_do_dia():
    from app.apps.ponto.core.qualidade import avaliar_dias, pontos_e_selo
    assert pontos_e_selo(None, None, 0, 3) == (None, None)
    assert pontos_e_selo(100, 100, 0, 3)[1]["codigo"] == "OURO"
    assert pontos_e_selo(100, None, 0, 3)[0] == 100                      # sem foto do aplicativo: só o índice
    # 29/10/2026: todo ajuste tira 5 (desde o primeiro), e cada dia com batida faltando também
    assert pontos_e_selo(90, 90, 1, 3) == (85, {"codigo": "PRATA", "rotulo": "Prata"})
    assert pontos_e_selo(90, 90, 5, 3) == (65, {"codigo": "ATENCAO", "rotulo": "Atenção"})
    assert pontos_e_selo(90, 90, 0, 3, incompletos=1) == pontos_e_selo(90, 90, 1, 3)  # o buraco custa o mesmo
    from app.apps.ponto.core.qualidade import ordem_das_pessoas, pontos_da_obra
    assert pontos_da_obra([(100, 1), (60, 19)]) == 62                     # a pessoa de 1 dia quase não pesa
    assert pontos_da_obra([(None, 5)]) is None
    a = {"pontos": 90, "ajustes": 0, "incompletos": 1, "faltas": 0, "dias_trabalho": 20, "entra_no_ranking": True}
    b = {"pontos": 90, "ajustes": 1, "incompletos": 0, "faltas": 0, "dias_trabalho": 20, "entra_no_ranking": True}
    c = {"pontos": 100, "ajustes": 0, "incompletos": 0, "faltas": 0, "dias_trabalho": 3, "entra_no_ranking": False}
    assert sorted([c, b, a], key=ordem_das_pessoas) == [a, b, c]           # empate: menos ajustes; c tem 3 dias
    dias = [
        {"data": "2026-10-05", "situacao": "OK", "faltando": [], "batidas": [
            {"hora": "07:00", "obra": "A", "status": "VALIDA", "origem": "PWA", "tem_foto": True}]},
        {"data": "2026-10-06", "situacao": "FALTA", "faltando": [], "batidas": []},
        {"data": "2026-10-07", "situacao": "OK", "faltando": [{"rotulo": "Saída"}], "batidas": [
            {"hora": "07:00", "obra": "B", "status": "VALIDA", "origem": "PWA", "tem_foto": False}]},
        {"data": "2026-10-08", "situacao": "OK", "faltando": [], "batidas": [
            {"hora": "07:00", "obra": "A", "status": "AJUSTADA", "origem": "MANUAL", "tem_foto": False}]},
        {"data": "2026-10-10", "situacao": "DESCANSO", "faltando": [], "batidas": []},
    ]
    av = avaliar_dias(dias, "A")
    t = av["totais"]
    assert (t["dias_trabalho"], t["dias_em_dia"], t["faltas"], t["incompletos"], t["dias_com_ajuste"]) == (4, 1, 1, 1, 1)
    assert t["sem_foto"] == 1 and t["batidas_app"] == 2
    assert av["por_obra"]["A"]["dias_trabalho"] == 3 and av["por_obra"]["B"]["incompletos"] == 1
    # a falta vai para a obra em que a pessoa mais bateu (A: 2 batidas; B: 1), não a do cadastro
    assert avaliar_dias(dias, "Z")["por_obra"]["A"]["faltas"] == 1
    assert {p["tipo"] for p in av["problemas"]} == {"FALTA", "FALTANDO", "AJUSTE", "SEM_FOTO"}
    # 30/10/2026: o % de ajustes — das batidas do período, quantas entraram por ajuste
    assert (t["batidas"], t["batidas_ajustadas"]) == (3, 1)
    from app.apps.ponto.core.qualidade import _numeros
    assert _numeros(t, 0, 3)["pct_ajustadas"] == 33


def test_a_mensagem_do_whatsapp():
    """30/10/2026, o dono: "crie uma mensagem para whatsapp da qualidade do ponto. Quero as top 10 obras. Top 20
    funcionários. Quero ainda um explicativo do cálculo." """
    from app.apps.ponto.core.qualidade import mensagem_whatsapp
    obras = [{"obra": f"OB-{n:02d}", "pessoas": 12, "pontos": 100 - n, "selo": {"codigo": "OURO"}, "pct_ajustadas": n,
              "entra_no_ranking": True} for n in range(12)]
    obras.insert(0, {"obra": "PEQUENA", "pessoas": 3, "pontos": 100, "entra_no_ranking": False})
    pessoas = [{"id": n, "nome": f"Fulano de Tal Número{n}", "obra_do_periodo": "OB-01", "pontos": 99 - n, "ajustes": n % 3,
                "selo": {"codigo": "PRATA"}, "entra_no_ranking": True, "dias_trabalho": 15} for n in range(25)]
    texto = mensagem_whatsapp({"por_obra": obras, "pessoas": pessoas}, {"OB-00": "Escola Central"}, "2026-10",
                              dt.date(2026, 10, 29))
    assert "*🏆 Qualidade do ponto — 10/2026*" in texto and "Até 29/10/2026" in texto
    assert "1º 🥇 OB-00 — Escola Central: *100* (12 pessoas · 0% de ajustes)" in texto
    assert "10º" in texto and "OB-09" in texto and "OB-10" not in texto and "PEQUENA" not in texto
    assert "1º 🥈 Fulano Número0 (OB-01): *99* · nenhum ajuste" in texto     # só o primeiro e o último nome
    assert "20º" in texto and "Número19" in texto and "Número20" not in texto
    assert "*Como a nota é calculada*" in texto and "tira 5 pontos" in texto and "% de ajustes" in texto
    vazio = mensagem_whatsapp({"por_obra": [], "pessoas": []}, {}, "2026-10", dt.date(2026, 10, 29))
    assert "Nenhuma obra com 10 funcionários" in vazio and "Nenhum funcionário com 10 dias" in vazio


def test_ranking_da_gestao_com_limite_de_ajustes(app, mundo):
    from app.apps.ponto import db
    from app.apps.ponto.core import feriados
    inicio, fim = _mes_passado()
    with db.conexao() as conn:                        # um dia de segunda a quinta que não seja feriado
        cal = feriados.Calendario(conn, inicio, fim)
        segunda = next(d for d in (inicio + dt.timedelta(days=i) for i in range(28))
                       if d.weekday() < 4 and not cal.feriado(d, mundo["obra_a"]))
    for h, m in ((7, 0), (11, 0), (12, 0), (17, 0)):
        _bater(CPF_JOAO, segunda, h, m)
    dp, sup = como(app, mundo["dp"]), como(app, mundo["sup"])
    dias_de_ajuste = [d for d in (inicio + dt.timedelta(days=i) for i in range((fim - inicio).days + 1))
                      if d.weekday() < 4 and d != segunda][:4]
    for d in dias_de_ajuste:
        r = dp.post("/erp/api/ponto/ocorrencias", json={"tipo": "AJUSTE_BATIDA", "colaborador_id": mundo["joao"],
                    "data_inicio": d.isoformat(), "horario": f"{d.isoformat()}T07:00:00", "obra": "PG-A",
                    "descricao": "esqueceu de bater a entrada"})
        assert r.status_code in (200, 201), r.get_json()
    comp = f"{inicio:%Y-%m}"
    q = dp.get(f"/erp/api/ponto/qualidade?competencia={comp}").get_json()
    joao = next(p for p in q["pessoas"] if p["id"] == mundo["joao"])
    assert joao["dias_em_dia"] >= 1 and joao["faltas"] >= 1 and joao["ajustes"] == 4
    assert joao["muitos_ajustes"] is True and q["limite_ajustes"] == 3
    assert any(x["tipo"] == "FALTA" for x in joao["problemas"]) and joao["selo"]["codigo"] == "ATENCAO"
    assert any(o["obra"] == "PG-A" for o in q["por_obra"])
    # o supervisor da obra A não vê a Maria (obra B)
    assert mundo["maria"] not in {p["id"] for p in sup.get(f"/erp/api/ponto/qualidade?competencia={comp}").get_json()["pessoas"]}
    # o limite é configurável — só por quem configura o ponto
    assert sup.post("/erp/api/ponto/qualidade/limite", json={"limite": 10}).status_code in (403, 404)
    assert dp.post("/erp/api/ponto/qualidade/limite", json={"limite": 5}).get_json()["limite"] == 5
    joao = next(p for p in dp.get(f"/erp/api/ponto/qualidade?competencia={comp}").get_json()["pessoas"]
                if p["id"] == mundo["joao"])
    assert joao["muitos_ajustes"] is False
    assert dp.post("/erp/api/ponto/qualidade/limite", json={"limite": 99}).status_code == 400
    assert joao["batidas"] >= 4 and joao["pct_ajustadas"] is not None
    # a mensagem para o WhatsApp, no alcance de quem pede
    texto = dp.get(f"/erp/api/ponto/qualidade/mensagem?competencia={comp}").get_json()["texto"]
    assert "Top 10 obras" in texto and "Como a nota é calculada" in texto
    # a tela abre
    assert dp.get("/erp/ponto/qualidade").status_code == 200


def test_a_pessoa_ve_o_dela_e_o_responsavel_a_equipe(app, mundo, monkeypatch):
    from app.apps.ponto import horario
    t, h, _ = _tablet(app, mundo)                     # o ponto da obra A, com a Maria de responsável
    ident = t.post("/ponto/app/api/tablet/identificar", json={"cpf": CPF_JOAO, "obra": "PG-A"}, headers=h).get_json()
    assert t.post("/ponto/app/api/bater", headers=h, json={"bilhete": ident["bilhete"], "obra": "PG-A",
                  "foto_base64": _foto(), "latitude": OBRA_A[0], "longitude": OBRA_A[1], "precisao": 10}).status_code == 201
    comp = f"{horario.hoje():%Y-%m}"
    joao = _entrar_no_app(app, CPF_JOAO, monkeypatch)
    meu = joao.get(f"/ponto/app/api/qualidade/meu?competencia={comp}")
    assert meu.status_code == 200 and meu.get_json()["id"] == mundo["joao"]
    assert joao.get(f"/ponto/app/api/qualidade/equipe?competencia={comp}").status_code == 404
    maria = _entrar_no_app(app, CPF_MARIA, monkeypatch)
    eq = maria.get(f"/ponto/app/api/qualidade/equipe?competencia={comp}")
    assert eq.status_code == 200, eq.get_json()
    assert mundo["joao"] in {p["id"] for p in eq.get_json()["pessoas"]}
    assert maria.get("/ponto/app/api/inicio").get_json()["pode"]["qualidade_equipe"] is True


def test_nunca_duas_contas_pesadas_ao_mesmo_tempo(app, mundo):
    """21/10/2026, incidente: no pico da saída as contas da qualidade, todas juntas,
    tomaram o servidor. Com uma rodando, a outra ouve "tente em instantes" na hora."""
    import time as _t
    from app.apps.ponto import db, horario
    from app.apps.ponto.core import qualidade
    hoje = horario.hoje()
    assert qualidade._uma_por_vez.acquire(blocking=False)        # outra conta "rodando"
    try:
        with db.conexao() as conn:
            comeco = _t.time()
            with pytest.raises(qualidade.Ocupado):
                qualidade.avaliar(conn, [mundo["joao"]], hoje.replace(day=1), hoje, esperar=0)
            with pytest.raises(qualidade.Ocupado):
                qualidade.da_pessoa_guardada(conn, mundo["joao"], hoje.replace(day=1), hoje)
            assert _t.time() - comeco < 2                            # não fica esperando
    finally:
        qualidade._uma_por_vez.release()
    with db.conexao() as conn:                                       # livre: calcula e guarda
        a = qualidade.da_pessoa_guardada(conn, mundo["joao"], hoje.replace(day=1), hoje)
        assert qualidade._uma_por_vez.acquire(blocking=False)
        try:                                                         # guardado: responde mesmo ocupado
            assert qualidade.da_pessoa_guardada(conn, mundo["joao"], hoje.replace(day=1), hoje) is a
        finally:
            qualidade._uma_por_vez.release()


def test_o_horario_desconsiderado_nao_conta_no_ranking_puro():
    """09/12/2026, o dono: a falha do sistema na entrada de 11/11 "acaba afetando o ranking (…) tem que estar nivelado
    para todo mundo" — dentro do horário desconsiderado, nada conta no ranking. Datas relativas a hoje."""
    from app.apps.ponto.core import qualidade as q
    base = dt.date.today() - dt.timedelta(days=20)
    d1, d2 = base.isoformat(), (base + dt.timedelta(days=1)).isoformat()
    previstas = [{"hora": h, "rotulo": r} for h, r in (("07:00", "Entrada"), ("11:00", "Saída para o intervalo"),
                                                       ("12:00", "Volta do intervalo"), ("17:00", "Saída"))]
    def dia(data, batidas, faltando, situacao="FALTA_PARCIAL"):
        return {"data": data, "situacao": situacao, "previstas": previstas, "faltando": faltando,
                "batidas": [{"hora": h, "data_hora": f"{data}T{h}:00-03:00", "origem": "PWA", "tem_foto": foto,
                             "obra": "AA"} for h, foto in batidas]}
    falta_entrada = [{"rotulo": "Entrada", "minuto": 420}]
    dias = [dia(d1, [("07:40", False), ("11:00", True), ("12:00", True), ("17:00", True)], falta_entrada),
            dia(d2, [("11:00", True), ("12:00", True), ("17:00", True)], falta_entrada)]
    janela = [{"id": "x", "data": d1, "de": "06:00", "ate": "08:30", "motivo": "falha"}]
    sem = q.avaliar_dias(dias, "AA")["totais"]
    com = q.avaliar_dias(dias, "AA", janela)["totais"]
    assert sem["incompletos"] == 2 and sem["sem_foto"] == 1
    assert com["incompletos"] == 1 and com["dias_em_dia"] == 1 and com.get("sem_foto", 0) == 0   # só o d1 é perdoado
    assert com["dias_trabalho"] == 2
    # a falta do dia inteiro não é explicada por uma falha de duas horas: continua
    falta = [dia(d1, [], [{"rotulo": r, "minuto": m} for r, m in (("Entrada", 420), ("Saída", 1020))], "FALTA")]
    assert q.avaliar_dias(falta, "AA", janela)["totais"]["faltas"] == 1
    # a janela que cobre o dia inteiro tira o dia da conta
    dia_todo = [{**janela[0], "de": "00:00", "ate": "23:59"}]
    assert q.avaliar_dias(falta, "AA", dia_todo)["totais"].get("dias_trabalho", 0) == 0


def test_o_horario_desconsiderado_no_ranking_da_gestao(app, mundo):
    from app.apps.ponto import db
    from app.apps.ponto.core import feriados
    inicio, fim = _mes_passado()
    with db.conexao() as conn:
        cal = feriados.Calendario(conn, inicio, fim)
        uteis = [d for d in (inicio + dt.timedelta(days=i) for i in range((fim - inicio).days + 1))
                 if d.weekday() < 4 and not cal.feriado(d, mundo["obra_a"])][:3]
    dp, sup = como(app, mundo["dp"]), como(app, mundo["sup"])
    for d in uteis:                                     # três ajustes da entrada das 7h
        r = dp.post("/erp/api/ponto/ocorrencias", json={"tipo": "AJUSTE_BATIDA", "colaborador_id": mundo["joao"],
                    "data_inicio": d.isoformat(), "horario": f"{d.isoformat()}T07:00:00", "obra": "PG-A",
                    "descricao": "o aplicativo não abriu na entrada"})
        assert r.status_code in (200, 201), r.get_json()
    comp = f"{inicio:%Y-%m}"
    joao = lambda: next(p for p in dp.get(f"/erp/api/ponto/qualidade?competencia={comp}").get_json()["pessoas"]  # noqa: E731
                        if p["id"] == mundo["joao"])
    assert joao()["ajustes"] == 3
    corpo = {"data": uteis[0].isoformat(), "de": "06:00", "ate": "08:30", "motivo": "falha do sistema na entrada"}
    assert sup.post("/erp/api/ponto/qualidade/janelas", json=corpo).status_code in (403, 404)
    assert dp.post("/erp/api/ponto/qualidade/janelas", json={**corpo, "ate": "05:00"}).status_code == 400
    assert dp.post("/erp/api/ponto/qualidade/janelas", json={**corpo, "motivo": "x"}).status_code == 400
    r = dp.post("/erp/api/ponto/qualidade/janelas", json=corpo)
    assert r.status_code == 200 and len(r.get_json()["janelas"]) == 1
    jid = r.get_json()["janelas"][0]["id"]
    assert joao()["ajustes"] == 2                       # o ajuste das 7h daquele dia saiu da conta
    q = dp.get(f"/erp/api/ponto/qualidade?competencia={comp}").get_json()
    assert [j["data"] for j in q["janelas"]] == [uteis[0].isoformat()]
    assert sup.get("/erp/api/ponto/qualidade/janelas").status_code == 200
    # tirar a janela volta a contar
    assert dp.post(f"/erp/api/ponto/qualidade/janelas/{jid}/remover", json={}).get_json()["janelas"] == []
    assert joao()["ajustes"] == 3
