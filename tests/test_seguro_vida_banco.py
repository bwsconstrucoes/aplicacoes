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
    assert grupos["P-SEG — Projeto do Seguro"] == ["ANA ANTIGA", "BETO SAIU NO MES"]
    assert grupos[seguro_vida.SEM_PROJETO] == ["CAIO SEM PROJETO"]
    assert d["total"] == 3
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
    assert d["sem_ponto"] == 3 and d["a_definir"] == 3
    seguro_vida.definir_obra(s, None, ids[2], com.id)
    d3 = seguro_vida.montar(s, None, ids[:3], comp)
    caio = next(p for g in d3["grupos"] for p in g["pessoas"] if p["nome"] == "CAIO SEM PROJETO")
    assert caio["origem"] == "MANUAL" and caio["obra"] == "SEG-1"
    assert not any(g["sem_projeto"] for g in d3["grupos"]), "foi para o projeto da obra escolhida"
    seguinte = (comp + timedelta(days=32)).replace(day=1)
    d4 = seguro_vida.montar(s, None, [ids[2]], seguinte)
    assert d4["grupos"][0]["pessoas"][0]["origem"] == "MANUAL", "vale no mês seguinte"
    seguro_vida.definir_obra(s, None, ids[2], None)      # apagar volta ao cadastro
    assert seguro_vida.montar(s, None, [ids[2]], comp)["grupos"][0]["pessoas"][0]["origem"] == "CADASTRO"
    # os arquivos saem
    assert seguro_vida.excel(d).startswith(b"PK")
    assert seguro_vida.pdf(d).startswith(b"%PDF")


def test_a_competencia_padrao_e_o_mes_anterior():
    hoje = date.today()
    c = seguro_vida.competencia_padrao(hoje)
    assert c.day == 1 and c < hoje.replace(day=1)
    assert (c + timedelta(days=32)).replace(day=1) == hoje.replace(day=1)
