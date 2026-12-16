# -*- coding: utf-8 -*-
"""
O pagamento dos diaristas — 01/10/2026.

O dono: *"a prioridade agora é a de diaristas, que é o próximo que eu vou
gerar"*. A regra é a da aba "Diaristas" da planilha (`docs/FOLHA_DE_PAGAMENTO.md`
§7.10.4 e §7.14.12): só dia de DIÁRIA, vigia fora, a quantidade do dia pela
coluna AJ (fórmula enviada em 02/10/2026), +20 feriado, +10 sábado, +20 domingo. E o que a folha da
contabilidade já fazia: quem saiu não paga, quem está sem valor no cadastro
trava, e o fechamento é o que libera o arquivo.
"""
import datetime as dt
import json
from decimal import Decimal as D

import pytest

from app.apps.analisesps import folha_diaristas as fd
from tests._feriados_do_ponto import _schema_ponto2, feriados_ponto  # noqa: F401


# ---------------------------------------------------------------------------
# A CONTA DE UM DIA — sem banco
# ---------------------------------------------------------------------------
RPA = {"tipo": "Prestador de Serviço", "contrato": "Autônomo (RPA)"}
CTPS_ANTES = {"tipo": "CTPS", "contrato": "CLT (tempo Indeterminado)"}
TERCA, SABADO = dt.date(2026, 9, 8), dt.date(2026, 9, 5)


def _lido(data, presenca="PRESENÇA", horas=("07:00", "12:00", "13:00", "17:00"),
          falta=""):
    return {"data": data, "presenca": presenca, "horas": list(horas),
            "falta": falta}


def _qtd(lido, cadastro=RPA, vinculo="DIÁRIA", aq=fd.PAGAR_DIARIA):
    return fd.quantidade_do_dia(lido, cadastro, vinculo, aq)[0]


def test_AG_e_saida_menos_entrada_e_cai_para_retorno_e_almoco():
    """`SE(K="";J-I;SE(L="";K-I;L-I))` — o almoço não é descontado."""
    assert fd.horas_trabalhadas(["07:00", "12:00", "13:00", "17:00"]) == D(36000) / 86400
    assert fd.horas_trabalhadas(["07:00", "12:00", "13:00", ""]) == D(21600) / 86400
    assert fd.horas_trabalhadas(["07:00", "12:00", "", ""]) == D(18000) / 86400
    assert fd.horas_trabalhadas(["07:00:00", "", "13:00:30", ""]) == D(21630) / 86400
    assert fd.horas_trabalhadas(["2026-09-08 07:00:00", "2026-09-08 12:00:00",
                                 "2026-09-08 13:00:00", "2026-09-08 17:00:00"]) \
        == D(36000) / 86400


def test_presenca_cheia_vale_UMA_diaria():
    assert _qtd(_lido(TERCA)) == D("1")
    assert _qtd(_lido(TERCA), CTPS_ANTES) == D("1")


def test_presenca_PARCIAL_de_7h_ou_mais_vale_UMA_e_abaixo_vale_MEIA():
    """A fórmula do dono (02/10/2026): AG > 0,2916 → 1; AG < 0,2916 → 0,5."""
    sete = _lido(TERCA, "PRESENÇA PARCIAL", ("07:00", "12:00", "13:00", "14:00"))
    seis = _lido(TERCA, "PRESENÇA PARCIAL", ("07:00", "12:00", "13:00", "13:59"))
    for cadastro in (RPA, CTPS_ANTES):
        assert _qtd(sete, cadastro) == D("1")
        assert _qtd(seis, cadastro) == D("0.5")
    assert "meia" in fd.quantidade_do_dia(seis, RPA, "DIÁRIA")[1]


def test_falta_NAO_justificada_com_presenca_vale_meia_para_o_prestador():
    dia = _lido(TERCA, falta="Falta não justificada")
    assert _qtd(dia) == D("0.5")
    assert _qtd(dia, CTPS_ANTES) == D("1"), "o termo da CTPS não olha a falta"


def test_sem_presenca_nao_conta():
    assert _qtd(_lido(TERCA, "", ("", "", "", ""), "Falta Justificada")) == D("0")
    assert _qtd(_lido(TERCA, "AUSÊNCIA", ("", "", "", ""))) == D("0")


def test_CTPS_em_dia_de_CTPS_nao_e_diaria():
    assert _qtd(_lido(TERCA), CTPS_ANTES, "CTPS") == D("0")


def test_os_termos_de_PAGAR_EXTRA_da_formula_estao_traduzidos():
    """Não servem aos diaristas (a aba filtra PAGAR DIÁRIA), mas são a mesma
    coluna — e a diária extra da CTPS vai usá-los."""
    fj = _lido(SABADO, falta="Falta Justificada",
               horas=("07:00", "12:00", "13:00", "13:45"))
    curto = _lido(SABADO, falta="Falta Justificada",
                  horas=("07:00", "12:00", "13:00", "13:00"))
    assert _qtd(fj, CTPS_ANTES, "CTPS", fd.PAGAR_EXTRA) == D("1")
    assert _qtd(curto, CTPS_ANTES, "CTPS", fd.PAGAR_EXTRA) == D("0.5")
    assert _qtd(_lido(TERCA), CTPS_ANTES, "CTPS", fd.PAGAR_EXTRA) == D("1")


def test_os_ADICIONAIS_sao_20_no_feriado_10_no_sabado_20_no_domingo():
    assert fd.adicional_do_dia(dt.date(2026, 9, 7), True)[0] == D("20.00")
    assert fd.adicional_do_dia(dt.date(2026, 9, 5), False) == (D("10.00"), "sábado")
    assert fd.adicional_do_dia(dt.date(2026, 9, 6), False) == (D("20.00"), "domingo")
    assert fd.adicional_do_dia(dt.date(2026, 9, 8), False)[0] == D("0.00")


def test_o_feriado_de_SABADO_paga_o_adicional_de_feriado_e_nao_o_de_sabado():
    assert fd.adicional_do_dia(dt.date(2026, 9, 5), True) == (D("20.00"), "feriado")


def test_vigia_e_a_funcao_EXATA_como_na_planilha():
    """A planilha filtra `W != 'VIGIA'` — igualdade, não "contém"."""
    assert fd.e_vigia({"cargo": "VIGIA"})
    assert fd.e_vigia({"cargo": " Vigia "})
    assert not fd.e_vigia({"cargo": "VIGIA NOTURNO"})
    assert not fd.e_vigia({"cargo": "SERVENTE"})


def test_diarista_e_pago_por_QUINZENA_e_a_tela_abre_na_que_esta_sendo_paga():
    assert fd.periodo_sugerido(dt.date(2026, 10, 2)) == (2026, 9, "fim_de_mes")
    assert fd.periodo_sugerido(dt.date(2026, 10, 11)) == (2026, 10, "quinzena")
    assert fd.periodo_sugerido(dt.date(2027, 1, 5)) == (2026, 12, "fim_de_mes")
    assert set(fd.PERIODOS) == {"quinzena", "fim_de_mes"}


def test_o_valor_da_diaria_vem_da_COLUNA_49_quando_o_nome_nao_casa():
    """Informado pelo dono: "Valor Diária está na coluna 49 em 'Dados
    Documentos'"."""
    from app.apps.analisesps import colaboradores as col
    cabecalho = ["CPF (Cadastro de Pessoa Física)", "Nome Completo"] + \
        [f"outra {i}" for i in range(3, 49)] + ["Diária (R$)"]
    posicoes, avisos = col._achar_colunas(cabecalho)
    assert posicoes["valor_diaria"] == 48
    assert not any("Valor da Diária" in a for a in avisos)


# ---------------------------------------------------------------------------
# PONTA A PONTA, COM BANCO: ponto + cadastro → conta → seleção → fechar → gerar
# ---------------------------------------------------------------------------
DIARISTA, VIGIA, SAIU, SEM_VALOR = ("99713349334", "03513441363",
                                    "11144477735", "52998224725")


def _campos(obra="CREPEOLINDA", presenca="PRESENÇA", horas="08:00"):
    return json.dumps({"obra_entrada": obra, "obra_almoco": obra,
                       "obra_retorno": obra, "obra_saida": obra,
                       "hr_entrada": "07:00", "hr_almoco": "12:00",
                       "hr_retorno": "13:00", "hr_saida": "17:00",
                       "presenca_ausencia": presenca, "totalHrs": horas})


@pytest.fixture
def banco_diaristas(banco_analisesps, feriados_ponto, monkeypatch):
    # ⚠️ 08/12/2026: o VIGIA passou a receber por plantão. A pessoa "da lista das
    # funções sem diária" deste cenário virou PORTEIRO, com a lista configurada.
    padrao = fd.acrescimos_configurados

    def _com_porteiro(sessao=None):
        a = padrao(sessao)
        return {**a, "sem_diaria": ["PORTEIRO"]}
    monkeypatch.setattr(fd, "acrescimos_configurados", _com_porteiro)
    # Os feriados vêm do PONTO desde 04/11/2026: o 7 de setembro é gravado lá.
    feriados_ponto.nacional(dt.date(2026, 9, 7), "Independência")
    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        conn.execute("INSERT INTO analisesps.referencias_rateio (tipo, nome, codigo) "
                     " VALUES ('obra', 'CREPEOLINDA', '111')")
        conn.execute("INSERT INTO analisesps.contas_diarios (codigo, conta_pagamento) "
                     " VALUES ('CREPEOLINDA', '50024')")
        for cpf, nome, cargo, fase, saida, valor in [
                (DIARISTA, "DIARISTA UM", "SERVENTE", "Colaboradores Ativos", None, "100"),
                (VIGIA, "PORTEIRO UM", "PORTEIRO", "Colaboradores Ativos", None, "100"),
                (SAIU, "SAIU UM", "SERVENTE", "Colaboradores Desligados",
                 dt.date(2026, 9, 10), "100"),
                (SEM_VALOR, "SEM VALOR", "SERVENTE", "Colaboradores Ativos", None, None)]:
            conn.execute(
                "INSERT INTO analisesps.colaborador "
                "  (cpf, nome, cargo, fase, tipo, tipo_contrato, data_inicio, "
                "   data_saida, obra_codigo, valor_diaria) "
                " VALUES (?,?,?,?,?,?,?,?,?,?)",
                (cpf, nome, cargo, fase, "Prestador de Serviço", "Autônomo (RPA)",
                 dt.date(2026, 8, 1), saida, "CREPEOLINDA",
                 D(valor) if valor else None))
        cur = conn.execute(
            "INSERT INTO analisesps.ponto_carga (ano, mes, terminada_em) "
            " VALUES (2026, 9, now()) RETURNING id")
        carga = cur.fetchone()[0]
        cur.close()
        dias = [
            (DIARISTA, dt.date(2026, 9, 5), _campos()),                 # sábado
            (DIARISTA, dt.date(2026, 9, 7), _campos()),                 # feriado
            (DIARISTA, dt.date(2026, 9, 8), _campos(presenca="PRESENÇA PARCIAL",
                                                    horas="08:00")),    # parcial de 10h: 1
            (DIARISTA, dt.date(2026, 9, 9), json.dumps({"desc_falta": "FALTA"})),
            (VIGIA, dt.date(2026, 9, 8), _campos()),
            # O desligado SEM presença no período: fica fora (sem diária). O
            # desligado COM diária recebe — ver o teste próprio, mais abaixo.
            (SAIU, dt.date(2026, 9, 8), _campos(presenca="")),
            (SEM_VALOR, dt.date(2026, 9, 8), _campos()),
        ]
        conn.executemany(
            "INSERT INTO analisesps.ponto_dia (carga_id, cpf, nome, data, campos) "
            " VALUES (?,?,?,?,?)", [(carga, c, "X", d, j) for c, d, j in dias])
        conn.commit()
    return banco_analisesps


def _pessoa(calculado, cpf):
    return next(p for p in calculado["pessoas"] if p["cpf"] == cpf)


@pytest.mark.banco
def test_a_conta_do_diarista_dia_a_dia(banco_diaristas):
    calculado = fd.calcular(2026, 9, "quinzena")
    p = _pessoa(calculado, DIARISTA)
    # sábado 100+10, feriado 100+20, parcial de 10h 100, falta 0.
    assert p["valor"] == D("330.00")
    assert p["quantidade"] == D("3")
    assert p["adicionais"] == D("30.00")
    assert p["pagar"] is True
    assert p["por_obra"] == [{"obra": "CREPEOLINDA", "dias": D("3"),
                              "valor": D("330.00")}]
    assert calculado["total"] == D("330.00")
    assert calculado["quantos_a_pagar"] == 1


@pytest.mark.banco
def test_vigia_desligado_e_sem_valor_NAO_pagam_e_cada_um_diz_por_que(banco_diaristas):
    calculado = fd.calcular(2026, 9, "quinzena")
    vigia, saiu, sem = (_pessoa(calculado, c) for c in (VIGIA, SAIU, SEM_VALOR))
    assert not vigia["pagar"] and vigia["vigia"]
    assert not saiu["pagar"] and saiu["desligado"] and saiu["sem_diaria"]
    assert not sem["pagar"] and sem["impossivel"]
    assert any("valor da diária" in m for m in sem["motivos"])


@pytest.mark.banco
def test_desmarcar_e_salvar_tira_do_pagamento(banco_diaristas):
    fd.salvar_selecao(2026, 9, "quinzena", [{"cpf": DIARISTA, "pagar": False}], quem="T")
    p = _pessoa(fd.calcular(2026, 9, "quinzena"), DIARISTA)
    assert p["pagar"] is False
    assert any("desmarcado manualmente" in m for m in p["motivos"])
    from app.apps.analisesps import folha_apropriacao_guardada as guardada
    with pytest.raises(guardada.ErroDaApropriacao):
        fd.fechar(2026, 9, "quinzena")


@pytest.mark.banco
def test_FECHAR_libera_o_arquivo_de_pagamento_da_diaria(banco_diaristas, monkeypatch):
    from app.apps.analisesps import (beevale, drive, folha_geracao as g,
                                     folha_pagamento as fp)
    feito = fd.fechar(2026, 9, "quinzena", quem="MARCELO")
    assert feito["tipo"] == "quinzena"
    linhas = fp.linhas_para_pagar(2026, 9, "quinzena", ["diaria"])
    assert [(l["cpf"], l["obra"], l["conta"], l["valor"]) for l in linhas] == [
        (DIARISTA, "CREPEOLINDA", "50024", D("330.00"))]

    monkeypatch.setattr(beevale, "pasta_do_drive", lambda: ("PASTA", "teste"))
    monkeypatch.setattr(drive, "subir_arquivo", lambda conteudo, nome, pasta, **k:
                        {"id": "x", "link": "https://drive/x"})
    saida = fp.gerar(2026, 9, "quinzena", ["diaria"], g.SOMAPAY, quem="MARCELO")
    pagamento = [a for a in saida["arquivos"] if a["destino"] == "somapay"]
    assert pagamento[0]["conta"] == "50024"
    assert pagamento[0]["total"] == D("330.00")
    assert fd.calcular(2026, 9, "quinzena")["fechamento"]["total_apropriado"] == D("330.00")


@pytest.mark.banco
def test_a_QUINZENA_so_conta_os_dias_de_1_a_15(banco_diaristas):
    """Todos os dias do teste caem na primeira quinzena; a segunda fica vazia."""
    assert fd.calcular(2026, 9, "quinzena")["total"] == D("330.00")
    assert fd.calcular(2026, 9, "fim_de_mes")["pessoas"] == []


# ---------------------------------------------------------------------------
# GERAR DE DENTRO DA FOLHA (02/10/2026) — resumo sem gravar; "ok" fecha e gera
# ---------------------------------------------------------------------------
def _drive_falso(monkeypatch):
    from app.apps.analisesps import beevale, drive
    subidos = []
    monkeypatch.setattr(beevale, "pasta_do_drive", lambda: ("PASTA", "teste"))
    monkeypatch.setattr(drive, "subir_arquivo", lambda conteudo, nome, pasta, **k:
                        subidos.append(nome) or {"id": f"d{len(subidos)}",
                                                 "link": f"https://drive/{len(subidos)}"})
    return subidos


@pytest.mark.banco
def test_o_RESUMO_da_geracao_direta_nao_grava_nada(banco_diaristas, monkeypatch):
    from app.apps.analisesps import folha_pagamento as fp
    _drive_falso(monkeypatch)
    plano = fp.resumo_direto("diaria", {"ano": 2026, "mes": 9, "periodo": "quinzena"},
                             "somapay")
    assert plano["resumo"]["total"] == D("330.00")
    assert [l["conta"] for l in plano["lotes"]] == ["50024"]
    assert fd.calcular(2026, 9, "quinzena")["fechamento"] is None
    assert fp.log() == []


@pytest.mark.banco
def test_GERAR_DIRETO_fecha_e_gera_de_uma_vez(banco_diaristas, monkeypatch):
    from app.apps.analisesps import folha_pagamento as fp
    subidos = _drive_falso(monkeypatch)
    saida = fp.gerar_direto("diaria", {"ano": 2026, "mes": 9, "periodo": "quinzena"},
                            "somapay", quem="MARCELO")
    # O de pagamento, o RELATÓRIO EM PDF da conta (03/10/2026), a planilha de
    # CADASTRO da conta (07/10/2026) e o de análise.
    assert len(subidos) == 4, subidos
    assert any(n.startswith("Cadastro conta 50024 SomaPay") for n in subidos)
    assert any(n.endswith(".pdf") and "50024" in n for n in subidos)
    assert fd.calcular(2026, 9, "quinzena")["fechamento"]["total_apropriado"] == D("330.00")
    rodada = fp.rodadas()[0]
    assert rodada["lancavel"] and not rodada["incompleta"]
    assert rodada["total"] == D("330.00"), "o PDF não soma no total"
    assert "50024" in rodada["relatorios"], "o PDF da conta fica na geração"
    assert len(rodada["pagamentos"]) == 1
    assert saida["competencia"] == "09/2026"


@pytest.mark.banco
def test_gerar_de_novo_refaz_o_fechamento_com_a_SITUACAO_ATUAL(banco_diaristas, monkeypatch):
    """O arquivo nunca sai de um fechamento antigo."""
    from app.apps.analisesps import folha_pagamento as fp
    _drive_falso(monkeypatch)
    fd.fechar(2026, 9, "quinzena")
    fd.salvar_selecao(2026, 9, "quinzena", [{"cpf": DIARISTA, "pagar": False}])
    with pytest.raises(fp.ErroDoPagamento):
        fp.gerar_direto("diaria", {"ano": 2026, "mes": 9, "periodo": "quinzena"},
                        "somapay")


# ---------------------------------------------------------------------------
# SEM DIÁRIA × CADASTRO INCOMPLETO (02/10/2026) — eram o mesmo "dados incompletos"
# ---------------------------------------------------------------------------
def _ficha(**m):
    base = {"cpf": "99713349334", "nome": "X", "cargo": "SERVENTE",
            "tipo": "Prestador de Serviço", "tipo_contrato": "Autônomo (RPA)",
            "data_inicio": dt.date(2026, 8, 1), "data_admissao": None,
            "situacao": "ativo"}
    base.update(m)
    return base


def _dia_lido(data, presenca="PRESENÇA", falta=""):
    return {"data": data, "presenca": presenca, "falta": falta,
            "horas": ["07:00", "12:00", "13:00", "17:00"],
            "marcacoes": ["OBRA1"] * 4 if presenca else ["", "", "", ""]}


def _calc(ficha, dias, valor="100"):
    return fd.calcular_pessoa(ficha, dias, dt.date(2026, 9, 1), dt.date(2026, 9, 15),
                              D(valor) if valor else None, [], {}, "OBRA1")


def test_dia_de_diaria_SEM_PRESENCA_e_sem_diaria_e_nao_cadastro_incompleto():
    p = _calc(_ficha(), [_dia_lido(TERCA, "", "Falta não justificada")])
    assert p["sem_diaria"] and not p["impossivel"] and not p["pagar"]
    from app.apps.analisesps import folha_lista
    assert folha_lista.situacoes_da_pessoa(p) == {"sem_diaria"}


def test_sem_VALOR_com_diaria_e_cadastro_incompleto():
    p = _calc(_ficha(), [_dia_lido(TERCA)], valor=None)
    assert p["impossivel"] and not p["sem_diaria"]
    assert any("valor da diária" in m for m in p["motivos"])


def test_sem_DATAS_no_cadastro_aparece_como_cadastro_incompleto():
    """O RPA é diária em todo dia (coluna AQ); o caso é de quem é CTPS."""
    p = _calc(_ficha(tipo="CTPS", tipo_contrato="CLT (tempo Indeterminado)",
                     data_inicio=None), [_dia_lido(TERCA)])
    assert p["impossivel"] and p["dias_sem_decidir"] == 1


def test_prestador_SEM_RPA_diz_por_que_nao_recebe_diaria():
    p = _calc(_ficha(tipo_contrato="PJ"), [_dia_lido(TERCA)])
    assert p["sem_diaria"]
    assert "Autônomo (RPA)" in p["motivos"][-1]


def test_a_PRESENCA_com_o_complemento_do_Mobponto_conta_diaria():
    """O dono, 02/10/2026: ponto completo (07–12–13–17, AREITAIBA) e a tela
    dizia "nenhum dia com presença que gere diária". O Mobponto cola as
    justificativas na situação: "PRESENÇA -[Falta de Equipamento…/…]"."""
    sujo = ("PRESENÇA -[Falta de Equipamento1790619613/Falta de Equipamento"
            "1790619613/Falta de Equipamento1790619613/Falta de Equipamento"
            "1790619613]")
    assert fd.situacao_do_ponto(sujo) == "PRESENÇA"
    assert fd.situacao_do_ponto("PRESENÇA PARCIAL -[x/y]") == "PRESENÇA PARCIAL"
    assert _qtd(_lido(TERCA, sujo)) == D("1")
    parcial = _lido(TERCA, "PRESENÇA PARCIAL -[x]", ("07:00", "12:00", "13:00", "13:00"))
    assert _qtd(parcial) == D("0.5")



def test_DESLIGADO_com_diaria_RECEBE_e_leva_o_alerta():
    """O dono, 02/10/2026: *"são pessoas que saíram da empresa (…) e eles
    continuaram trabalhando. Então, eles têm direito à diária. (…) Coloque eles
    no rol de pessoas que serão pagas. Todavia, deixar o alerta."*"""
    from app.apps.analisesps import colaboradores, folha_lista
    p = _calc(_ficha(situacao=colaboradores.SITUACAO_SAIU), [_dia_lido(TERCA)])
    assert p["pagar"] and p["desligado"] and p["valor"] == D("100.00")
    assert any("desligado" in m for m in p["motivos"])
    assert {"vai", "saiu"} <= folha_lista.situacoes_da_pessoa(p)
    assert "saiu" not in folha_lista.ESCONDIDAS_NOS_DIARISTAS


@pytest.mark.banco
def test_a_PREVIA_das_diarias_sai_sem_fechar_e_sem_registro(banco_diaristas):
    """O dono, 02/10/2026: *"eu queria o botão também de gerar a prévia"*."""
    import io
    import zipfile
    from app.apps.analisesps import folha_pagamento as fp
    conteudo, nome = fp.previa_direta_zip(
        "diaria", {"ano": 2026, "mes": 9, "periodo": "quinzena"}, "somapay")
    nomes = zipfile.ZipFile(io.BytesIO(conteudo)).namelist()
    assert "LEIA-ME.txt" in nomes and any("PREVIA" in n for n in nomes)
    assert nome.startswith("PREVIA")
    assert fd.calcular(2026, 9, "quinzena")["fechamento"] is None
    assert fp.log() == []


def test_a_DIVISAO_por_obra_e_conta_soma_o_que_vai_ser_pago():
    from app.apps.analisesps import folha_pagamento as fp
    linhas = [{"cpf": "1", "obra": "A", "conta": "50024", "valor": D("100")},
              {"cpf": "2", "obra": "A", "conta": "50024", "valor": D("50")},
              {"cpf": "3", "obra": "B", "conta": "", "valor": D("50")},
              {"cpf": "4", "obra": "C", "conta": "7011", "valor": D("0")}]
    d = fp.divisao(linhas)
    assert d["total"] == D("200")
    assert [(o["obra"], o["pessoas"], o["valor"]) for o in d["por_obra"]] == [
        ("A", 2, D("150")), ("B", 1, D("50"))]
    assert d["obras_sem_conta"] == ["B"]
    assert d["por_obra"][0]["percentual"] == "75,0"


@pytest.mark.banco
def test_o_RELATORIO_das_diarias_tem_funcao_dias_e_so_quem_recebe(banco_diaristas):
    """O dono, 02/10/2026: relatório PDF/Excel nas diárias, por conta e total,
    com a função da pessoa e os dias trabalhados embaixo do nome."""
    import io
    from openpyxl import load_workbook
    from app.apps.analisesps import folha_lista, folha_pagamento as fp
    from app.apps.analisesps import folha_relatorio as fr
    calculado = fd.calcular(2026, 9, "quinzena")
    contas = fp.conta_por_obra()
    montado = fr.montado_das_diarias(calculado, calculado["pessoas"], {}, contas)
    dados = fr.montar(montado, contas)
    assert [p["nome_na_tela"] for p in dados["pessoas"]] == ["DIARISTA UM"]
    p = dados["pessoas"][0]
    assert p["cargo"] == "SERVENTE"
    assert fr.datas_txt(p) == "Dias: 05, 07, 08/09"
    assert dados["grupos"]["total_pago"] == D("330.00")
    livro = load_workbook(io.BytesIO(fr.excel(dados)))
    linha = [c.value for c in livro["Pessoas"][2]]
    assert "SERVENTE" in linha and "05, 07, 08/09" in linha
    assert fr.pdf(dados).startswith(b"%PDF")
    so = fr.montar(montado, contas, "50024")
    assert so["grupos"]["total_pago"] == D("330.00") and "conta 50024" in so["titulo"]


@pytest.mark.banco
def test_cada_CONTA_com_o_seu_DESTINO_na_mesma_geracao(banco_diaristas, monkeypatch):
    """O dono, 02/10/2026: *"e se eu quiser gerar uns arquivos Soma e outros
    BeeVale?"* — o destino passa a ser escolhido por conta."""
    from app.apps.analisesps import folha_geracao as g, folha_pagamento as fp
    linhas = [{"cpf": "99713349334", "nome": "A", "conta": "50024", "verba": "diaria",
               "valor": D("100"), "obra": "X"},
              {"cpf": "03513441363", "nome": "B", "conta": "7011", "verba": "diaria",
               "valor": D("50"), "obra": "Y"}]
    lotes = g.montar_lotes_por_conta(linhas, {"7011": "somapay"}, "beevale")
    assert {(l["conta"], l["destino"]) for l in lotes} == {
        ("50024", "beevale"), ("7011", "somapay")}
    with pytest.raises(g.ErroDaGeracao):
        g.montar_lotes_por_conta(linhas, {"7011": "pix"}, "beevale")
    plano = fp.resumo_direto("diaria", {"ano": 2026, "mes": 9, "periodo": "quinzena"},
                             "beevale", {"50024": "somapay"})
    assert [l["destino"] for l in plano["lotes"]] == ["somapay"]


@pytest.mark.banco
def test_a_REGRA_DE_RATEIO_divide_a_diaria_entre_as_obras(banco_diaristas):
    """Dono, 03/10/2026: *"o rateio das obras serve sim para (…) diaristas"*. A
    regra manda sobre a obra do dia, como na folha da contabilidade."""
    from app.apps.analisesps import folha_pagamento as fp, folha_rateio as fr
    fr.gravar({"nome": "Rateio A/B", "obras": [
        {"obra": "CREPEOLINDA", "percentual": "50"},
        {"obra": "CREPEAREIAS", "percentual": "50"}],
        "pessoas": [{"cpf": DIARISTA}]}, "MARCELO")
    calculado = fd.calcular(2026, 9, "quinzena")
    p = next(x for x in calculado["pessoas"] if x["cpf"] == DIARISTA)
    assert p["regra"] == "Rateio A/B"
    assert sorted((o["obra"], o["valor"]) for o in p["por_obra"]) == [
        ("CREPEAREIAS", D("165.00")), ("CREPEOLINDA", D("165.00"))]
    assert sum(o["valor"] for o in p["por_obra"]) == p["valor"]
    fd.fechar(2026, 9, "quinzena", quem="MARCELO")
    pagas = fp.linhas_para_pagar(2026, 9, "quinzena", ["diaria"])
    assert sorted((l["obra"], l["valor"]) for l in pagas) == [
        ("CREPEAREIAS", D("165.00")), ("CREPEOLINDA", D("165.00"))]


# ---------------------------------------------------------------------------
# O cálculo guardado entre um clique de filtro e outro (10/11/2026)
# ---------------------------------------------------------------------------
def test_o_filtro_usa_a_conta_guardada_e_gravar_joga_fora(monkeypatch):
    contas = []
    monkeypatch.setattr(fd, "calcular", lambda a, m, q="quinzena", e="": contas.append(1) or {"n": len(contas)})
    fd.esquecer_o_guardado()
    assert fd.calcular_guardado(2026, 9, "quinzena") == {"n": 1}
    assert fd.calcular_guardado(2026, 9, "quinzena") == {"n": 1}, "o segundo clique não refaz"
    assert fd.calcular_guardado(2026, 9, "fim_de_mes") == {"n": 2}
    fd.esquecer_o_guardado()
    assert fd.calcular_guardado(2026, 9, "quinzena") == {"n": 3}
    fd.esquecer_o_guardado()


def test_a_leitura_do_ponto_joga_fora_a_conta_guardada(monkeypatch):
    from app.apps.analisesps import ponto
    fd._guardados[(2026, 9, "quinzena")] = (10 ** 12, {"velho": True})
    monkeypatch.setattr(ponto, "_pronto", lambda: False)
    try:
        ponto.atualizar_pessoa(2026, 9, "123")
    except Exception:  # noqa: BLE001 — o que importa é o esquecer no fim
        pass
    assert fd._guardados == {}


def test_os_acrescimos_sao_lidos_uma_vez_por_quinzena_e_nao_por_pessoa(monkeypatch):
    lidos = []
    monkeypatch.setattr(fd, "acrescimos_configurados",
                        lambda sessao=None: lidos.append(1) or {
                            "feriado": D("0"), "sabado": D("0"), "domingo": D("0"),
                            "sem_diaria": []})
    ficha = {"cpf": "1", "nome": "X", "tipo": "Prestador de Serviço",
             "tipo_contrato": "Autônomo (RPA)"}
    fd.calcular_pessoa(ficha, [], dt.date(2026, 9, 1), dt.date(2026, 9, 15), D("100"), None,
                       {}, acrescimos={"feriado": D("0"), "sabado": D("0"), "domingo": D("0"),
                                       "sem_diaria": []})
    assert lidos == [], "quem chama passa os acréscimos; a pessoa não vai ao banco"
