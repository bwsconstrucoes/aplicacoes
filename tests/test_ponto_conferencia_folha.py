# -*- coding: utf-8 -*-
"""Ponto — a conferência da folha da contabilidade (31/12/2026, core/conferencia_folha.py): a folha analítica que
ela devolve × o que mandamos (o .ps das faltas, o .ps das horas do mês, o relatório da DRE) e a obra de cada um."""
from __future__ import annotations

import io
import zipfile
from decimal import Decimal

import pytest

from app.apps.analisesps import folha_analitica as fan
from app.apps.ponto.core import conferencia_folha as cf
from app.apps.ponto.core import fechamento as fe
from app.apps.ponto.erros import ErroDeValidacao


def pessoa(idf, nome, setor, *eventos):
    return fan.PessoaAnalitica(id_fortes=idf, nome=nome, setor=setor,
                               eventos=[fan.Evento(c, "", ref) for c, ref in eventos])


def folha(*pessoas):
    return fan.FolhaAnalitica(mes=12, ano=2026, pessoas=list(pessoas))


def test_as_referencias_da_folha():
    assert cf.dias_da_referencia("22 dia(s)") == 22
    assert cf.dias_da_referencia("0.5") == Decimal("0.5")
    assert cf.dias_da_referencia("1,5 Dia(s)") == Decimal("1.5")
    assert cf.minutos_da_referencia("17h56min") == 17 * 60 + 56
    assert cf.minutos_da_referencia("10h") == 600
    assert cf.minutos_da_referencia("45min") == 45
    assert cf.codigo_setor("161.01 - OBRA CREPE BL 02/SETOR PRODUÇÃO") == "161.01"
    assert cf.codigo_setor("") == ""


def test_os_dois_ps_reconhecidos_pelo_conteudo():
    import datetime as dt
    hoje = dt.date.today()
    faltas = fe.arquivo_ps([fe.linha_ps("000123", "001", hoje, 1), fe.linha_ps("000123", "001", hoje, 1),
                            fe.linha_ps("000999", "001", hoje, 1)])
    he = fe.arquivo_ps_mes([fe.linha_ps_centesimal("000123", "004", 1076),
                            fe.linha_ps_centesimal("000123", "006", 90)])
    a, b = cf.ler_ps(faltas), cf.ler_ps(he)
    assert a["tipo"] == "faltas" and a["faltas"] == {"000123": 2, "000999": 1}
    # 17h56 vai como 17,93 e volta como 1076 minutos (o arredondamento do centesimal fica dentro de 1 minuto)
    assert b["tipo"] == "he_mes" and abs(b["he"][("000123", "064")] - 1076) <= 1 and b["he"][("000123", "060")] == 90


def _dre(faltas_ant=(), meias=(), he_ant=()) -> bytes:
    from openpyxl import Workbook
    wb = Workbook()
    cab = ["Nome", "CPF", "ID Fortes", "Função", "Obra", "Data", "Dia", "Tipo", "Horas"]
    for k, (nome, linhas) in enumerate(((cf.ABA_FALTAS_ANT, faltas_ant), (cf.ABA_MEIAS, meias),
                                        ("Ausências mês anterior", ()), (cf.ABA_HE_ANT, he_ant))):
        ws = wb.active if k == 0 else wb.create_sheet()
        ws.title = nome
        ws.append(["título"])
        ws.append(cab)
        for l in linhas:
            ws.append(l)
        if not linhas:
            ws.append(["Nada neste período."])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_o_relatorio_da_dre_lido():
    dre = _dre(faltas_ant=[["Ana", "1", "000123", "", "", "27/11", "", "Falta inteira", "9:00"],
                           ["Ana", "1", "000123", "", "", "28/11", "", "Meia falta (manhã)", "4:00"]],
               meias=[["Ana", "1", "000123", "", "", "02/12", "", "Meia falta (tarde)", "4:00"]],
               he_ant=[["Ana", "1", "000123", "", "", "70%", "064", "1:50", "obs"]])
    assert cf.e_dre(dre)
    d = cf.ler_dre(dre)
    assert d["faltas_anterior"] == {"000123": Decimal("1.5")}
    assert d["meias"] == {"000123": 1}
    assert d["he_anterior"] == {("000123", "064"): 110}


def test_as_regras_da_conferencia():
    """Como a contabilidade lança (lido na folha de 12/2026): a meia falta do mês vira MEIO DIA no 321; o DESATIVAR
    leva 30 dias; a hora extra do mês anterior vai para 157/144/162/143."""
    f = folha(
        pessoa("000001", "ANA", "161.01 - OBRA X", ("321", "2.5 dia(s)"), ("064", "2h30min"), ("143", "1h50min")),
        pessoa("000002", "BETO", "001.09 - CONSTRUTORA/DESATIVAR", ("321", "30 dia(s)")),
        pessoa("000003", "CAIO", "161.01 - OBRA X", ("321", "3 dia(s)"), ("977", "0.5")),
        pessoa("000004", "DORA", "161.01 - OBRA X", ("060", "1h00min")),
    )
    env = {"faltas": {"000001": 2, "000002": 18, "000003": 1, "000009": 4},
           "meias": {"000001": 1},
           "faltas_anterior": {"000003": Decimal("0.5"), "000004": Decimal("1")},
           "he_mes": {("000001", "064"): 151, ("000004", "060"): 60},       # 1 minuto de arredondamento: bate
           "he_anterior": {("000001", "064"): 110}, "nomes": {"000009": "ZECA"}}
    r = cf.conferir(f, env)
    por = {(x["parte"], x["id_fortes"]): x for x in r["itens"]}
    assert por[("faltas_mes", "000001")]["situacao"] == "bate"                # 2 inteiras + 1 meia = 2,5
    assert por[("faltas_mes", "000002")]["situacao"].startswith("mês inteiro")
    assert por[("faltas_mes", "000003")]["situacao"] == "folha a mais"        # mandamos 1, ela lançou 3
    assert por[("faltas_anterior", "000003")]["situacao"] == "bate"
    assert por[("faltas_anterior", "000004")]["situacao"] == "não lançado na folha"
    assert por[("he_mes:064", "000001")]["situacao"] == "bate"
    assert por[("he_anterior:064", "000001")]["situacao"] == "bate"           # 064 do mês anterior → 143
    # quem mandamos e não está na folha (desligado, outra folha, código errado) sai numa lista própria
    assert [x["id_fortes"] for x in r["fora_da_folha"]] == ["000009"] and r["fora_da_folha"][0]["nome"] == "ZECA"
    res = {x["parte"]: x for x in r["resumo"]}
    assert res["faltas_mes"]["batem"] == 1 and res["faltas_mes"]["mes_inteiro"] == 1
    assert res["faltas_mes"]["divergem"] == 1 and res["faltas_mes"]["fora_da_folha"] == 1
    assert {x["situacao"] for x in r["divergencias"]} >= {"folha a mais", "não lançado na folha"}
    assert not any(x["situacao"] == "bate" for x in r["divergencias"])


def test_sem_a_analitica_nao_confere():
    with pytest.raises(ErroDeValidacao):
        cf.conferir(None, {})


def test_a_obra_da_folha_contra_a_do_ponto_e_a_do_cadastro():
    pessoas = {p.id_fortes: p for p in (
        pessoa("000001", "ANA", "161.01 - OBRA FLORESTA 1"),
        pessoa("000002", "BETO", "162.01 - OBRA FLORESTA 2"),
        pessoa("000003", "CAIO", "001.09 - CONSTRUTORA/DESATIVAR"),
        pessoa("000004", "DORA", "001.08 - CONSTRUTORA/AFASTADO INSS"),
        pessoa("000005", "EVA", "161.01 - OBRA FLORESTA 1"),
        pessoa("000006", "FABIO", "163.01 - OBRA TERRA NOVA"),
        pessoa("000007", "GIL", "161.01 - OBRA FLORESTA 1"),
        pessoa("000008", "HUGO", "162.01 - OBRA FLORESTA 2"),
    )}
    fl1, fl2 = "161.01 - OBRA CREPE BL 02 5 CRECHE PE FLORESTA 1/SETOR PRODU", "162.01 - OBRA X"
    cadastro = {"000001": {"obra": "CREPEFLORESTA1", "cc": fl1}, "000002": {"obra": "CREPEFLORESTA1", "cc": fl1},
                "000003": {"obra": "CREPEFLORESTA1", "cc": fl1}, "000004": {"obra": "CREPEFLORESTA1", "cc": fl1},
                "000005": {"obra": "CREPEFLORESTA1", "cc": fl1}, "000006": {"obra": "NOVA", "cc": None},
                "000008": {"obra": "CREPEFLORESTA2", "cc": fl2}}
    ponto = {"000001": {"obra": "CREPEFLORESTA1", "cc": fl1, "dias": 20, "ultima": "CREPEFLORESTA1", "cc_ultima": fl1},
             "000002": {"obra": "CREPEFLORESTA1", "cc": fl1, "dias": 20, "ultima": "CREPEFLORESTA1", "cc_ultima": fl1},
             "000003": {"obra": "CREPEFLORESTA1", "cc": fl1, "dias": 3, "ultima": "CREPEFLORESTA1", "cc_ultima": fl1},
             "000008": {"obra": "CREPEFLORESTA1", "cc": fl1, "dias": 12, "ultima": "CREPEFLORESTA2", "cc_ultima": fl2}}
    o = {x["id_fortes"]: x for x in cf.conferir_obras(pessoas, cadastro, ponto)}
    assert o["000001"]["situacao"] == "bate"
    assert o["000002"]["situacao"] == "divergente" and "162.01" in o["000002"]["obs"]
    assert o["000003"]["situacao"] == "divergente" and "DESATIVAR" in o["000003"]["obs"]    # bateu ponto
    assert o["000004"]["situacao"] == "bate"                                                # afastado, sem batida
    assert o["000005"]["situacao"] == "bate" and "cadastro" in o["000005"]["obs"]          # sem batida: o cadastro
    assert o["000006"]["situacao"] == "obra sem nome da contabilidade"
    assert o["000007"]["situacao"] == "não achei no cadastro"
    # mudou de obra no meio do período: vale a de agora
    assert o["000008"]["situacao"] == "bate" and "mudou de obra" in o["000008"]["obs"]


def test_a_parte_que_nao_veio_e_gerada_e_a_origem_diz_isso():
    import datetime as dt
    ps = fe.arquivo_ps([fe.linha_ps("000123", "001", dt.date.today(), 1)])
    sep = {"ps_faltas": cf.ler_ps(ps), "ps_he": None, "dre": None, "nomes": {"ps_faltas": "faltas.ps"}}
    gerados = {"ps_he": fe.arquivo_ps_mes([fe.linha_ps_centesimal("000123", "004", 60)]), "dre": _dre()}
    env, origem = cf.enviados_de(sep, lambda: gerados)
    assert env["faltas"] == {"000123": 1} and env["he_mes"] == {("000123", "064"): 60}
    assert origem["Faltas do mês (.ps)"].startswith("arquivo enviado")
    assert origem["Horas extras do mês (.ps)"].startswith("gerado")
    # nada a gerar quando tudo veio: o fechamento nem é montado
    chamado = []
    cf.enviados_de({**sep, "ps_he": cf.ler_ps(gerados["ps_he"]), "dre": cf.ler_dre(gerados["dre"])},
                   lambda: chamado.append(1) or {})
    assert chamado == []


def test_o_zip_da_dre_e_aberto_e_a_planilha_sai_com_as_abas():
    import datetime as dt
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("relatorio_dre.xlsx", _dre())
        z.writestr("faltas.ps", fe.arquivo_ps([fe.linha_ps("000123", "001", dt.date.today(), 1)]))
        z.writestr("horas.ps", fe.arquivo_ps_mes([fe.linha_ps_centesimal("000123", "004", 60)]))
    sep = cf.separar([("dre.zip", buf.getvalue()), ("leiame.txt", b"qualquer coisa")])
    assert sep["dre"] is not None and sep["ps_faltas"] is not None and sep["ps_he"] is not None
    assert sep["analitica"] is None and len(sep["ignorados"]) == 1
    r = cf.conferir(folha(pessoa("000123", "ANA", "161.01 - OBRA X", ("321", "1 dia(s)"))),
                    cf.enviados_de(sep)[0])
    r["origem"] = {"x": "y"}
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(cf.excel(r)))
    assert wb.sheetnames == ["Resumo", "Divergências", "Obras", "Fora da folha", "Tudo"]
