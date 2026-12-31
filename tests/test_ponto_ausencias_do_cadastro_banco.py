# -*- coding: utf-8 -*-
"""Ponto — O AFASTAMENTO E AS FÉRIAS DO CADASTRO CHEGAM AO ESPELHO (31/12/2026). O dono: "estava afastado, INSS
(…) retornou (…) os dias que ele ainda estava de licença foram considerados falta nesse último fechamento". O
afastamento aberto em Pessoas e as férias confirmadas pela contabilidade nunca chegavam ao ponto: com a volta
registrada, a pessoa voltava às listas e os dias do afastamento viravam falta. Postgres de verdade; o mundo de
test_ponto_gestao_banco (a obra A tem escala de segunda a quinta — os dias aqui são segunda, terça e quarta)."""
from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import text

from tests.test_ponto_gestao_banco import (  # noqa: F401
    CPF_JOAO, _schema_ponto2, _segunda_passada, app, bater_via_chave, dia_util, local, mundo)


def _espelho(cid, de, ate):
    from app.apps.ponto import db
    from app.apps.ponto.core import espelho
    with db.conexao() as conn:
        return {d["data"]: d for d in espelho.montar(conn, cid, de, ate)["dias"]}


def _espelho_do_lote(cid, de, ate):
    from app.apps.ponto import db
    from app.apps.ponto.core import cadastros, espelho
    with db.conexao() as conn:
        pessoas = list(cadastros.colaboradores_por_ids(conn, [cid]).values())
        lote = espelho.Lote(conn, pessoas, de, ate)
        return {d["data"]: d for d in espelho.montar(conn, cid, de, ate, lote=lote)["dias"]}


@pytest.mark.banco
def test_o_afastamento_do_cadastro_que_ja_terminou_justifica_os_dias_sem_batida(app, mundo, banco):
    seg = _segunda_passada()
    ter, qua = dia_util(seg, 1), dia_util(seg, 2)
    with banco.connect() as conn:          # afastado (INSS) na segunda e na terça; voltou na quarta
        conn.execute(text("INSERT INTO colaborador_afastamentos (colaborador_id, tipo, data_inicio, data_retorno) "
                          "VALUES (:c, 'INSS', :i, :v)"), {"c": mundo["joao"], "i": seg, "v": qua})
        conn.commit()
    for montar in (_espelho, _espelho_do_lote):          # o espelho de um e o do lote (quadro, fechamento)
        dias = montar(mundo["joao"], seg, qua)
        for d in (seg, ter):
            assert dias[d.isoformat()]["situacao"] == "ABONADO" and not dias[d.isoformat()]["falta"]
            assert dias[d.isoformat()]["ocorrencia"] == {"id": None, "tipo": "AFASTAMENTO", "subtipo": "DO_CADASTRO",
                                                         "rotulo": "Afastamento (INSS) — do cadastro"}
        assert dias[qua.isoformat()]["situacao"] == "FALTA"          # o dia da volta já é de trabalho


@pytest.mark.banco
def test_quem_bateu_no_afastamento_tem_o_dia_julgado_pelas_batidas(app, mundo, banco):
    seg = _segunda_passada()
    with banco.connect() as conn:          # afastamento em curso desde a segunda
        conn.execute(text("INSERT INTO colaborador_afastamentos (colaborador_id, tipo, data_inicio) "
                          "VALUES (:c, 'ATESTADO', :i)"), {"c": mundo["joao"], "i": seg})
        conn.commit()
    for h, m in ((7, 0), (11, 0), (12, 0), (17, 0)):
        bater_via_chave(app, CPF_JOAO, local(seg, h, m))
    dias = _espelho(mundo["joao"], seg, dia_util(seg, 1))
    assert dias[seg.isoformat()]["situacao"] != "ABONADO" and dias[seg.isoformat()]["ocorrencia"] is None
    assert dias[seg.isoformat()]["trabalhado"] > 0
    assert dias[dia_util(seg, 1).isoformat()]["situacao"] == "ABONADO"


@pytest.mark.banco
def test_o_afastamento_antigo_com_a_data_da_admissao_nao_justifica_o_contrato_inteiro(app, mundo, banco):
    seg = _segunda_passada()
    with banco.connect() as conn:
        adm = conn.execute(text("SELECT COALESCE(admissao, data_inicio) FROM colaboradores WHERE id = :c"),
                           {"c": mundo["joao"]}).scalar()
        if adm is None:
            adm = seg - dt.timedelta(days=60)
            conn.execute(text("UPDATE colaboradores SET admissao = :a WHERE id = :c"), {"a": adm, "c": mundo["joao"]})
        conn.execute(text("INSERT INTO colaborador_afastamentos (colaborador_id, tipo, data_inicio) "
                          "VALUES (:c, 'NAO_INFORMADO', :i)"), {"c": mundo["joao"], "i": adm})
        conn.commit()
    assert _espelho(mundo["joao"], seg, seg)[seg.isoformat()]["situacao"] == "FALTA"


@pytest.mark.banco
def test_as_ferias_confirmadas_justificam_e_as_so_pedidas_nao(app, mundo, banco):
    seg = _segunda_passada()
    ter, qua = dia_util(seg, 1), dia_util(seg, 2)
    with banco.connect() as conn:
        conn.execute(text("INSERT INTO ferias_programadas (colaborador_id, inicio, dias, fim, situacao) "
                          "VALUES (:c, :i, 2, :f, 'CONFIRMADA')"), {"c": mundo["joao"], "i": seg, "f": ter})
        conn.execute(text("INSERT INTO ferias_programadas (colaborador_id, inicio, dias, fim, situacao) "
                          "VALUES (:c, :i, 1, :i, 'PEDIDA')"), {"c": mundo["joao"], "i": qua})
        conn.commit()
    dias = _espelho(mundo["joao"], seg, qua)
    assert dias[seg.isoformat()]["ocorrencia"]["rotulo"] == "Férias — da programação"
    assert dias[ter.isoformat()]["situacao"] == "ABONADO"
    assert dias[qua.isoformat()]["situacao"] == "FALTA"


@pytest.mark.banco
def test_a_ocorrencia_do_ponto_vem_antes_da_do_cadastro(app, mundo, banco):
    seg = _segunda_passada()
    with banco.connect() as conn:
        conn.execute(text("INSERT INTO colaborador_afastamentos (colaborador_id, tipo, data_inicio, data_retorno) "
                          "VALUES (:c, 'INSS', :i, :v)"), {"c": mundo["joao"], "i": seg, "v": dia_util(seg, 1)})
        conn.execute(text("""INSERT INTO ponto.ocorrencias (colaborador_id, tipo, status, data_inicio, data_fim,
                                 descricao, origem, solicitado_por)
                             VALUES (:c, 'AFASTAMENTO', 'APROVADA', :i, :i, 'lançado no ponto', 'GESTAO', 'teste')"""),
                     {"c": mundo["joao"], "i": seg})
        conn.commit()
    oc = _espelho(mundo["joao"], seg, seg)[seg.isoformat()]["ocorrencia"]
    assert oc["id"] is not None and oc["rotulo"] == "Afastamento"


@pytest.mark.banco
def test_as_ferias_da_folha_do_analise_de_sps_justificam_pelo_cpf(app, mundo, banco):
    """A tabela de férias da folha (analisesps.ferias) é lida pelo CPF. Criada aqui só se ainda não existir (a
    sessão pode já ter o schema do Análise de SPs), e desfeita no fim — sem trazer o resto daquele schema, que
    trocaria a base de pessoas do ponto."""
    from app.apps.ponto import db
    seg = _segunda_passada()
    with banco.connect() as conn:
        criou = conn.execute(text("SELECT to_regclass('analisesps.ferias') IS NULL")).scalar()
        if criou:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS analisesps"))
            conn.execute(text("CREATE TABLE analisesps.ferias (id SERIAL PRIMARY KEY, cpf TEXT NOT NULL, "
                              "nome TEXT NOT NULL DEFAULT '', inicio DATE NOT NULL, fim DATE NOT NULL)"))
        fid = conn.execute(text("INSERT INTO analisesps.ferias (cpf, inicio, fim) VALUES (:c, :i, :i) RETURNING id"),
                           {"c": "".join(ch for ch in CPF_JOAO if ch.isdigit()), "i": seg}).scalar()
        conn.commit()
    try:
        db.esquecer_colunas()
        d = _espelho(mundo["joao"], seg, seg)[seg.isoformat()]
        assert d["situacao"] == "ABONADO" and d["ocorrencia"]["rotulo"] == "Férias — da folha"
    finally:
        with banco.connect() as conn:
            if criou:
                conn.execute(text("DROP TABLE analisesps.ferias"))
            else:
                conn.execute(text("DELETE FROM analisesps.ferias WHERE id = :i"), {"i": fid})
            conn.commit()
        db.esquecer_colunas()
