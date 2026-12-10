# -*- coding: utf-8 -*-
"""09/12/2026 — o relatório do seguro de vida por projeto (`core/seguro_vida`).

A regra é do dono: *"a regra do seguro é quem estava admitido no mês anterior
(…) se eu gerar o relatório em dezembro, ele vai cobrar novembro"*; obra sem
projeto sai num grupo "Sem projeto". Datas relativas a hoje (regra do CLAUDE.md)."""
from __future__ import annotations

from datetime import date, timedelta

import pytest

from app.apps.erp.core import seguro_vida
from app.apps.erp.db.models.cadastros import Colaborador, Obra, Projeto

pytestmark = pytest.mark.banco


def test_entra_quem_esteve_contratado_no_mes_e_agrupa_por_projeto(sessao_real):
    s = sessao_real
    comp = seguro_vida.competencia_padrao()
    ini = comp
    fim = (comp + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    proj = Projeto(codigo="P-SEG", nome="Projeto do Seguro")
    s.add(proj)
    s.flush()
    com = Obra(codigo="SEG-1", nome="Obra com projeto", status="ATIVA", projeto_id=proj.id)
    sem = Obra(codigo="SEG-2", nome="Obra sem projeto", status="ATIVA")
    s.add_all([com, sem])
    s.flush()

    def pessoa(nome, cpf, obra, admissao, demissao=None):
        c = Colaborador(nome=nome, cpf=cpf, obra_id=obra.id, admissao=admissao,
                        demissao=demissao, situacao="DESLIGADO" if demissao else "ATIVO")
        s.add(c)
        s.flush()
        return c.id

    ids = [
        pessoa("ANA ANTIGA", "11144477735", com, ini - timedelta(days=400)),
        pessoa("BETO SAIU NO MES", "52998224725", com, ini - timedelta(days=100),
               demissao=ini + timedelta(days=9)),
        pessoa("CAIO SEM PROJETO", "39053344705", sem, ini - timedelta(days=50)),
        pessoa("DUDA SAIU ANTES", "15350946056", com, ini - timedelta(days=200),
               demissao=ini - timedelta(days=1)),
        pessoa("EDU ENTROU DEPOIS", "86288366757", com, fim + timedelta(days=1)),
    ]
    d = seguro_vida.montar(s, None, ids, comp)
    grupos = {g["projeto"]: [p["nome"] for p in g["pessoas"]] for g in d["grupos"]}
    # 10/12/2026 — ele: "pessoas desligadas, canceladas e as do Não somem"; o
    # BETO saiu no mês e está DESLIGADO: não aparece, mesmo tendo trabalhado nele
    assert grupos["P-SEG — Projeto do Seguro"] == ["ANA ANTIGA"]
    assert grupos[seguro_vida.SEM_PROJETO] == ["CAIO SEM PROJETO"]
    assert d["total"] == 2 and d["fora_desligados"] >= 1
    sem_g = next(g for g in d["grupos"] if g["sem_projeto"])
    assert sem_g["obras_sem_projeto"] == ["SEG-2"]
    assert d["grupos"][-1]["sem_projeto"], "o grupo sem projeto vem por último"
    # 09/12/2026 — ele: "na ausência da data de admissão, usar a data de início"
    # (o prestador não tem admissão). Vale para entrar e para a coluna.
    prest = Colaborador(nome="FABI PRESTADORA", cpf="71460238001", obra_id=com.id,
                        data_inicio=ini - timedelta(days=30), situacao="ATIVO",
                        vinculo="PRESTADOR")
    s.add(prest)
    s.flush()
    d2 = seguro_vida.montar(s, None, [prest.id], comp)
    assert d2["total"] == 1
    assert d2["grupos"][0]["pessoas"][0]["admissao"] == (ini - timedelta(days=30)).strftime("%d/%m/%Y")
    # só quem a tela mandou (os filtros e as caixinhas desmarcadas)
    assert seguro_vida.montar(s, None, ids[:1], comp)["total"] == 1
    # 09/12/2026 — quem não bateu ponto é destacado; definida à mão, a obra
    # fica gravada e vale também nos meses seguintes
    # 10/12/2026 — a ordem dele: ponto do mês › última obra do ponto › cadastro ›
    # manual. Sem ponto nenhum, vale o CADASTRO, e não há o que definir.
    assert d["sem_ponto"] == 2 and d["a_definir"] == 0
    caio0 = next(p for g in d["grupos"] for p in g["pessoas"] if p["nome"] == "CAIO SEM PROJETO")
    assert caio0["origem"] == "CADASTRO"
    # a manual não passa por cima do cadastro: a tela avisa que ela foi ignorada
    seguro_vida.definir_obra(s, None, ids[2], com.id)
    d3 = seguro_vida.montar(s, None, ids[:3], comp)
    caio = next(p for g in d3["grupos"] for p in g["pessoas"] if p["nome"] == "CAIO SEM PROJETO")
    assert caio["origem"] == "CADASTRO" and caio["obra"] == "SEG-2" and caio["manual_ignorado"]
    # sem obra no cadastro, a manual vale — e fica gravada para os meses seguintes
    sem_obra = Colaborador(nome="GABI SEM OBRA", cpf="12345678909", admissao=ini - timedelta(days=50),
                           situacao="ATIVO")
    s.add(sem_obra)
    s.flush()
    dn = seguro_vida.montar(s, None, [sem_obra.id], comp)
    assert dn["grupos"][0]["pessoas"][0]["origem"] == "NENHUMA" and dn["a_definir"] == 1
    seguro_vida.definir_obra(s, None, sem_obra.id, com.id)
    gabi = seguro_vida.montar(s, None, [sem_obra.id], comp)["grupos"][0]["pessoas"][0]
    assert gabi["origem"] == "MANUAL" and gabi["obra"] == "SEG-1"
    seguinte = (comp + timedelta(days=32)).replace(day=1)
    d4 = seguro_vida.montar(s, None, [sem_obra.id], seguinte)
    assert d4["grupos"][0]["pessoas"][0]["origem"] == "MANUAL", "vale no mês seguinte"
    seguro_vida.definir_obra(s, None, sem_obra.id, None)      # apagar volta a "sem obra"
    assert seguro_vida.montar(s, None, [sem_obra.id], comp)["grupos"][0]["pessoas"][0]["origem"] == "NENHUMA"
    # os arquivos saem
    assert seguro_vida.excel(d).startswith(b"PK")
    assert seguro_vida.pdf(d).startswith(b"%PDF")


def test_a_competencia_padrao_e_o_mes_anterior():
    hoje = date.today()
    c = seguro_vida.competencia_padrao(hoje)
    assert c.day == 1 and c < hoje.replace(day=1)
    assert (c + timedelta(days=32)).replace(day=1) == hoje.replace(day=1)


def test_saida_motivo_sem_ponto_e_salvar_a_tela(sessao_real):
    """10/12/2026 — ele: a data de demissão e o alerta de quem já saiu; o porquê
    do "sem ponto"; e *"salvar a tela (…) algum dia abrir a competência e
    entender o que foi informado e gerado na época"*."""
    s = sessao_real
    comp = seguro_vida.competencia_padrao()
    ini = comp
    obra = Obra(codigo="SEG-9", nome="Obra do salvo", status="ATIVA")
    s.add(obra)
    s.flush()
    saiu = Colaborador(nome="GIL JA SAIU", cpf="11144477735", obra_id=obra.id,
                       admissao=ini - timedelta(days=300), demissao=ini + timedelta(days=5),
                       situacao="ATIVO")      # saída marcada, desligamento não concluído
    pj = Colaborador(nome="HELO PJ", cpf="52998224725", obra_id=obra.id,
                     data_inicio=ini - timedelta(days=60), situacao="ATIVO",
                     vinculo="PRESTADOR", tipo_contrato="PJ")
    s.add_all([saiu, pj])
    s.flush()
    d = seguro_vida.montar(s, None, [saiu.id, pj.id], comp)
    p = {x["nome"]: x for g in d["grupos"] for x in g["pessoas"]}
    assert p["GIL JA SAIU"]["ja_saiu"] and p["GIL JA SAIU"]["demissao"]
    assert "PJ" in p["HELO PJ"]["porque_sem_ponto"]
    assert not p["HELO PJ"]["ja_saiu"]
    # o rascunho guarda a seleção; reaberto, devolve quem estava e quem saiu
    sid = seguro_vida.salvar(s, None, comp, filtros="empresa: todas",
                             ids=[saiu.id, pj.id], tirados=[saiu.id])
    x = seguro_vida.ler_salvo(s, sid)
    assert x["situacao"] == "RASCUNHO" and x["tirados"] == [saiu.id] and x["vidas"] == 1
    # salvar de novo o mesmo rascunho atualiza, não duplica
    assert seguro_vida.salvar(s, None, comp, filtros="empresa: todas", ids=[saiu.id, pj.id],
                              tirados=[], salvo_id=sid) == sid
    # o gerado guarda o retrato do que saiu, só com os marcados
    marcados = seguro_vida.so_os_marcados(d, {saiu.id})
    gid = seguro_vida.salvar(s, None, comp, filtros="empresa: todas", ids=[saiu.id, pj.id],
                             tirados=[saiu.id], retrato=marcados, formato="xlsx")
    g = seguro_vida.ler_salvo(s, gid)
    assert g["situacao"] == "GERADO" and g["retrato"]["total"] == 1
    assert [x["situacao"] for x in seguro_vida.salvos(s, comp)][:2] == ["GERADO", "RASCUNHO"]
    assert seguro_vida.excel(g["retrato"]).startswith(b"PK")


def test_seguro_de_vida_nao_no_cadastro_tira_da_lista(sessao_real):
    """10/12/2026 — ele: *"um campo que pergunte Seguro de Vida? Daí eu possa
    colocar Não e essa pessoa não aparecer na lista de seguro. Todo cadastro
    poderia registrar com Sim."*"""
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    s = sessao_real
    comp = seguro_vida.competencia_padrao()
    obra = Obra(codigo="SEG-8", nome="Obra do sim e não", status="ATIVA")
    s.add(obra)
    s.flush()
    sim = Colaborador(nome="IVO COM SEGURO", cpf="11144477735", obra_id=obra.id,
                      admissao=comp - timedelta(days=100), situacao="ATIVO")
    nao = Colaborador(nome="JUCA SEM SEGURO", cpf="52998224725", obra_id=obra.id,
                      admissao=comp - timedelta(days=100), situacao="ATIVO")
    s.add_all([sim, nao])
    s.flush()
    assert svc_pessoas.tem_seguro_vida(s, nao.id) is True, "todo cadastro nasce com Sim"
    svc_pessoas.gravar_seguro_vida(s, nao.id, "", None)          # "—": não mexe
    assert svc_pessoas.tem_seguro_vida(s, nao.id) is True
    svc_pessoas.gravar_seguro_vida(s, nao.id, "0", None)
    assert svc_pessoas.tem_seguro_vida(s, nao.id) is False
    assert svc_pessoas.ficha(s, nao.id)["seguro_vida"] is False
    d = seguro_vida.montar(s, None, [sim.id, nao.id], comp)
    nomes = [p["nome"] for g in d["grupos"] for p in g["pessoas"]]
    assert nomes == ["IVO COM SEGURO"] and d["sem_seguro"] == ["JUCA SEM SEGURO"]
    assert [x["nome"] for x in d["sem_seguro_pessoas"]] == ["JUCA SEM SEGURO"]


def test_afastado_tem_destaque_e_nao_entra_no_alarme_e_a_linha_sozinha(sessao_real):
    """10/12/2026 — ele: "destaque a quem está em Afastado. Tem seguro, mas não tem
    ponto", e a etapa numa coluna. E a escolha da obra devolve só a linha da pessoa
    (`uma_pessoa`), no grupo certo — refazer a lista inteira travava a tela."""
    s = sessao_real
    comp = seguro_vida.competencia_padrao()
    proj = Projeto(codigo="P-AF", nome="Projeto do afastado")
    s.add(proj)
    s.flush()
    com = Obra(codigo="AF-1", nome="Obra com projeto", status="ATIVA", projeto_id=proj.id)
    sem = Obra(codigo="AF-2", nome="Obra sem projeto", status="ATIVA")
    s.add_all([com, sem])
    s.flush()
    af = Colaborador(nome="LIA AFASTADA", cpf="11144477735", obra_id=sem.id, etapa="AFASTADO",
                     admissao=comp - timedelta(days=300), situacao="AFASTADO")
    ok = Colaborador(nome="MAU SEM PONTO", cpf="52998224725", obra_id=None, etapa="CONCLUIDO",
                     admissao=comp - timedelta(days=300), situacao="ATIVO")
    s.add_all([af, ok])
    s.flush()
    d = seguro_vida.montar(s, None, [af.id, ok.id], comp)
    pessoas = {p["nome"]: p for g in d["grupos"] for p in g["pessoas"]}
    assert pessoas["LIA AFASTADA"]["afastado"] and pessoas["LIA AFASTADA"]["etapa"] == "Afastado"
    assert "afastado" in pessoas["LIA AFASTADA"]["porque_sem_ponto"]
    assert pessoas["MAU SEM PONTO"]["etapa"] == "Concluído" and not pessoas["MAU SEM PONTO"]["afastado"]
    assert d["afastados"] == 1 and d["sem_ponto"] == 2
    assert pessoas["LIA AFASTADA"]["contrato"] == "", "sem vínculo e sem tipo: nada"
    assert seguro_vida._rotulo_contrato("CTPS", None) == "CTPS"
    assert seguro_vida._rotulo_contrato("PRESTADOR", "AUTONOMO_RPA") == "Autônomo (RPA)"
    assert seguro_vida._rotulo_contrato("PRESTADOR", "") == "Prestador de Serviço"
    assert d["a_definir"] == 1, "só o MAU, sem obra nenhuma (a LIA tem a do cadastro)"
    seguro_vida.definir_obra(s, None, ok.id, com.id)
    linha = seguro_vida.uma_pessoa(s, None, ok.id, comp)
    assert linha["grupo"]["projeto_id"] == proj.id and "pessoas" not in linha["grupo"]
    assert linha["pessoa"]["origem"] == "MANUAL" and linha["pessoa"]["obra"] == "AF-1"
    # 10/12/2026 — "coloca a etapa no Excel também"
    import io
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(seguro_vida.excel(d)))
    aba = wb[wb.sheetnames[1]]
    assert [c.value for c in aba[2]][-1] == "Etapa"
    assert "Afastado" in [r[-1] for r in aba.iter_rows(min_row=3, values_only=True)]



def test_desligado_e_cancelado_somem_afastado_fica(sessao_real):
    """10/12/2026 — a regra dele: somem desligados, cancelados e "Seguro de vida:
    Não"; os demais aparecem — o afastado inclusive."""
    s = sessao_real
    comp = seguro_vida.competencia_padrao()
    obra = Obra(codigo="SEG-R", nome="Obra da regra", status="ATIVA")
    s.add(obra)
    s.flush()
    adm = comp - timedelta(days=200)

    def pessoa(nome, cpf, **kw):
        c = Colaborador(nome=nome, cpf=cpf, obra_id=obra.id, admissao=adm, **kw)
        s.add(c)
        s.flush()
        return c.id

    ids = [pessoa("ATIVO NORMAL", "11144477735", situacao="ATIVO", etapa="CONCLUIDO"),
           pessoa("AFASTADO FICA", "52998224725", situacao="AFASTADO", etapa="AFASTADO"),
           pessoa("DESLIGADO SOME", "39053344705", situacao="DESLIGADO", etapa="DESLIGADO"),
           pessoa("SO A ETAPA DESLIGADO", "15350946056", situacao="ATIVO", etapa="DESLIGADO"),
           pessoa("CANCELADO SOME", "86288366757", situacao="ATIVO", etapa="CANCELADO"),
           pessoa("SUMIU DESATIVAR", "71460238001", situacao="ATIVO", etapa="DESATIVAR")]
    d = seguro_vida.montar(s, None, ids, comp)
    nomes = sorted(p["nome"] for g in d["grupos"] for p in g["pessoas"])
    assert nomes == ["AFASTADO FICA", "ATIVO NORMAL", "SUMIU DESATIVAR"]
    assert d["fora_desligados"] == 2 and d["fora_cancelados"] == 1
    # 10/12/2026 — "Desativar" aparece, em destaque, e não entra no alarme vermelho
    des = next(p for g in d["grupos"] for p in g["pessoas"] if p["nome"] == "SUMIU DESATIVAR")
    assert des["desativar"] and des["etapa"] == "Desativar" and d["desativar"] == 1
    assert d["a_definir"] == 0, "todos têm obra no cadastro"
    assert all(p["empresa"] == "" for g in d["grupos"] for p in g["pessoas"]), "sem empresa: vazio"
