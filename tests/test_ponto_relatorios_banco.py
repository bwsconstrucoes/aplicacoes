# -*- coding: utf-8 -*-
"""Ponto — OS RELATÓRIOS (26/10/2026): faltas, ausências justificadas, horas extras e
banco de horas, com as contas do espelho. Postgres de verdade; o mundo de
test_ponto_gestao_banco."""
from __future__ import annotations

import pytest

from tests.test_ponto_gestao_banco import (CPF_JOAO, _schema_ponto2, _segunda_passada, app,  # noqa: F401
                                           bater_via_chave, como, dia_util, local, mundo)

pytestmark = pytest.mark.banco


def _rel(cliente, tipo, de, ate, **filtros):
    r = cliente.post("/erp/api/ponto/relatorios", json={"tipo": tipo, "de": de.isoformat(), "ate": ate.isoformat(),
                                                        "filtros": filtros})
    assert r.status_code == 200, r.get_json()
    return r.get_json()


def test_faltas_extras_e_justificadas(app, mundo):
    seg = _segunda_passada()
    ter = dia_util(seg, 1)
    for h in ((7, 0), (11, 0), (12, 0), (18, 0)):        # João: uma hora a mais na segunda
        bater_via_chave(app, CPF_JOAO, local(seg, *h))
    dp = como(app, mundo["dp"])
    # Maria faltou nos dois dias; João faltou na terça
    f = _rel(dp, "faltas", seg, ter)
    por = {p["colaborador_id"]: p for p in f["por_pessoa"]}
    assert por[mundo["maria"]]["faltas"] == 2 and por[mundo["joao"]]["faltas"] == 1
    assert f["totais"]["faltas"] == len(f["linhas"]) >= 3
    # o relatório e o espelho dizem a mesma coisa
    from app.apps.ponto import db
    from app.apps.ponto.core import espelho
    with db.conexao() as conn:
        esp = espelho.montar(conn, mundo["maria"], seg, ter)
    faltas_esp = [d["data"] for d in esp["dias"] if d["situacao"] == "FALTA"]
    assert sorted(l["data"] for l in f["linhas"] if l["colaborador_id"] == mundo["maria"]) == sorted(faltas_esp)
    e = _rel(dp, "extras", seg, ter)
    joao = next(p for p in e["por_pessoa"] if p["colaborador_id"] == mundo["joao"])
    assert joao["total"] > 0 and joao["util"] == joao["total"] and e["linhas"][0]["tipo_dia"] == "UTIL"
    # o atestado da Maria na terça: sai das faltas e entra nas justificadas
    r = dp.post("/erp/api/ponto/afastamentos", json={"tipo": "ATESTADO", "colaborador_id": mundo["maria"],
                "data_inicio": ter.isoformat(), "data_fim": ter.isoformat(), "aprovar_ja": True, "cid": "J11"})
    assert r.status_code == 201, r.get_json()
    j = _rel(dp, "justificadas", seg, ter)
    assert [(l["colaborador_id"], l["tipo"], l["dias"]) for l in j["linhas"]] == [(mundo["maria"], "ATESTADO", 1)]
    assert j["por_tipo"][0]["dias"] == 1 and j["linhas"][0]["cid"] == "J11"
    assert _rel(dp, "faltas", seg, ter)["por_pessoa"][0]["colaborador_id"] in (mundo["maria"], mundo["joao"])
    assert next(p for p in _rel(dp, "faltas", seg, ter)["por_pessoa"] if p["colaborador_id"] == mundo["maria"])["faltas"] == 1
    # filtro, banco, permissão e o teto
    assert _rel(dp, "faltas", seg, ter, busca="joão")["totais"]["pessoas"] == 1
    assert "linhas" in _rel(dp, "banco", seg, ter)
    assert como(app, mundo["fin"]).post("/erp/api/ponto/relatorios", json={"tipo": "faltas"}).status_code == 403
    assert dp.post("/erp/api/ponto/relatorios", json={"tipo": "faltas", "de": "2026-01-01",
                                                      "ate": "2026-06-30"}).status_code == 400
    assert dp.post("/erp/api/ponto/relatorios", json={"tipo": "xyz", "de": seg.isoformat()}).status_code == 400
    assert dp.get("/erp/ponto/relatorios").status_code == 200


def test_faltas_sugeridas_no_desligamento_vem_do_espelho(app, mundo):
    """23/11/2026: a janela de atendimento do desligamento sugere as faltas do
    ponto, do dia seguinte ao corte até o último dia — a mesma conta do espelho.

    ⚠️ 30/11/2026, E O CONSERTO É DO OUTRO CHAT, não meu. Este teste quebrou
    sozinho pelo calendário, e eu tinha consertado encurtando a janela para
    dois dias. A solução do chat do ponto é melhor e ficou esta: conferir o
    CONTRATO da função contra o próprio espelho, em vez de repetir a conta
    dela. O defeito do meu jeito é que ele fugia do caso real — a Maria do
    `mundo` falta em todo dia de trabalho desde o corte, e é isso que a função
    tem de devolver.
    """
    import datetime as dt
    from app.apps.erp.core import dp_analise
    seg = _segunda_passada()
    ter = dia_util(seg, 1)
    r = dp_analise.faltas_no_ponto(mundo["maria"], ter, hoje=ter + dt.timedelta(days=1))
    assert r["disponivel"], r
    inicio = dt.date.fromisoformat(r["inicio"])
    assert inicio == dp_analise.inicio_das_faltas(ter, r["corte"]) and r["fim"] == ter.isoformat()
    # O contrato é o da função: as faltas inteiras do espelho, do dia seguinte
    # ao corte até o último dia — conferido pelo espelho, não pela própria
    # função.
    from app.apps.ponto import db
    from app.apps.ponto.core import espelho
    with db.conexao() as conn:
        esp = espelho.montar(conn, mundo["maria"], inicio, ter)
    esperadas = [d["data"] for d in esp["dias"] if d["situacao"] == "FALTA" and not d.get("ocorrencia")]
    assert seg.isoformat() in esperadas and ter.isoformat() in esperadas
    assert r["dias"] == esperadas and r["integrais"] == len(esperadas)
    assert all(dt.date.fromisoformat(d).weekday() < 5 for d in r["dias"])        # fim de semana não é falta
    assert r["parcial_ate_hoje"] is False


def test_dp_abre_o_espelho_e_as_sugestoes_pelo_pedido_de_desligamento(app, mundo):
    """23/11/2026: a janela de Atender traz as sugestões e abre a ficha única
    do ponto no mês das faltas; quem não é DP não vê as sugestões."""
    import datetime as dt
    from app.apps.erp.core import pessoal_solicitacoes as svc
    from app.apps.erp.db.database import get_session
    from app.apps.erp.db.models.cadastros import Usuario
    seg = _segunda_passada()
    ter = dia_util(seg, 1)
    with get_session() as s:
        p = svc.abrir(s, {"tipo": "DESLIGAMENTO", "colaborador_id": mundo["maria"],
                          "forma_desligamento": "Demissão com Aviso Indenizado",
                          "aviso_previo": ter.isoformat(),
                          "continua_prestador": "Não, está saindo da empresa"},
                      s.get(Usuario, mundo["dp"]))
        sid = p["id"]
        s.commit()
    dp = como(app, mundo["dp"])
    r = dp.get(f"/erp/api/dp/solicitacoes/{sid}/sugestoes")
    assert r.status_code == 200, r.get_json()
    j = r.get_json()
    assert j["valores"]["ultimo_dia"] == ter.isoformat()
    per = j["periodo_faltas"]
    assert per["ate"] == ter.isoformat()
    # a janela abre a FICHA ÚNICA do ponto no espelho do mês (não um arquivo)
    pagina = dp.get(f"/erp/ponto/pessoa/{mundo['maria']}?aba=mes&competencia={per['ate'][:7]}")
    assert pagina.status_code == 200
    assert como(app, mundo["fin"]).get(
        f"/erp/api/dp/solicitacoes/{sid}/sugestoes").status_code in (302, 403, 404)


def test_os_relatorios_saem_em_excel(app, mundo):
    """01/12/2026, o dono: "prefiro que saiam todos os relatórios em Excel, porque senão tenho que converter depois"."""
    import io as _io
    from openpyxl import load_workbook
    dp = como(app, mundo["dp"])
    r = dp.post("/erp/api/ponto/relatorios/planilha", json={
        "nome": "ponto-faltas-2026-11", "titulo": "Faltas — 01/11 a 25/11", "aba": "faltas",
        "colunas": ["Pessoa", "CPF", "Faltas", "Horas"],
        "linhas": [["Ana", "000.111.222-33", "3", "1,5"], ["Bia", "0123", "0", "9h00"]]})
    assert r.status_code == 200 and "ponto-faltas-2026-11.xlsx" in r.headers["Content-Disposition"]
    ws = load_workbook(_io.BytesIO(r.data)).active
    linhas = [[c.value for c in x] for x in ws.iter_rows()]
    assert linhas[0][0] == "Faltas — 01/11 a 25/11" and linhas[1] == ["Pessoa", "CPF", "Faltas", "Horas"]
    assert linhas[2] == ["Ana", "000.111.222-33", 3, 1.5]          # número vira número
    assert linhas[3] == ["Bia", "0123", 0, "9h00"]                  # o zero à esquerda (ID) fica texto
    assert dp.post("/erp/api/ponto/relatorios/planilha", json={"colunas": [], "linhas": []}).status_code == 400
    # o "Exportar mês" do Espelho também
    x = dp.get("/erp/api/ponto/exportar.xlsx")
    assert x.status_code == 200 and x.headers["Content-Disposition"].endswith('.xlsx"')
    cab = [c.value for c in list(load_workbook(_io.BytesIO(x.data)).active.iter_rows())[1]]
    assert cab[:4] == ["CPF", "Nome", "Obra", "Dias"]


def test_compensacao_entra_pelo_dia_trabalhado_e_mostra_os_dois_dias(app, mundo):
    """02/12/2026 — o dono: a lista de compensações do mês tem de mostrar o DIA TRABALHADO, e incluir
    a compensação cujo dia trabalhado cai no mês mesmo com a folga fora dele (é esse o dia que poderia
    virar extra pago a mais). Datas relativas a hoje (regra do CLAUDE.md)."""
    import datetime as dt
    from app.apps.ponto import db
    seg = _segunda_passada()
    trabalhou = seg                                   # no período
    folga = seg + dt.timedelta(days=40)               # fora do período
    with db.conexao() as conn:
        db.executar(conn, """
            INSERT INTO ponto.ocorrencias (colaborador_id, tipo, data_inicio, data_fim, dia_trabalhado,
                                           descricao, status, origem, solicitado_por)
            VALUES (:c, 'COMPENSACAO', :f, :f, :t, 'teste', 'APROVADA', 'GESTAO', 'teste')""",
                    c=mundo["joao"], f=folga, t=trabalhou)
    dp = como(app, mundo["dp"])
    j = _rel(dp, "justificadas", seg, dia_util(seg, 1))
    comp = [l for l in j["linhas"] if l["tipo"] == "COMPENSACAO"]
    assert len(comp) == 1 and comp[0]["trabalhado"] == trabalhou.isoformat()
    assert comp[0]["de"] == folga.isoformat() and comp[0]["dias"] == 0      # a folga não cai no período
    # no período da folga ela também aparece, com o dia trabalhado ao lado
    j2 = _rel(dp, "justificadas", folga, folga)
    assert [l["trabalhado"] for l in j2["linhas"] if l["tipo"] == "COMPENSACAO"] == [trabalhou.isoformat()]
