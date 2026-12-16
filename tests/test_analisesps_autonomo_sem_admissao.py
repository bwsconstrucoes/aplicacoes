# -*- coding: utf-8 -*-
"""Autônomo não tem data de admissão (16/12/2026).

O dono: *"os diaristas, que são os autônomos, eles têm que ter apenas a data de início
(…) A admissão somente se ele for efetivamente registrado na contabilidade."* No
Análise de SPs a admissão do autônomo é ignorada: no vínculo de cada dia, na carga da
planilha, em toda ficha lida e no texto do cadastro nas telas. Dados inventados."""
import datetime as dt

import pytest

from app.apps.analisesps import colaboradores, folha_vinculo as v

HOJE = dt.date.today()
INICIO, ADMISSAO = HOJE - dt.timedelta(days=40), HOJE - dt.timedelta(days=20)


def _cad(contrato, tipo="Prestador de Serviço", inicio=INICIO, admissao=ADMISSAO):
    return {"inicio": inicio, "admissao": admissao, "tipo": tipo, "contrato": contrato}


def test_o_AUTONOMO_e_diaria_antes_e_DEPOIS_da_admissao_preenchida():
    autonomo = _cad("Autônomo (RPA)")
    assert v.classificar_dia(INICIO + dt.timedelta(days=5), autonomo) == v.DIARIA
    assert v.classificar_dia(ADMISSAO + dt.timedelta(days=5), autonomo) == v.DIARIA, \
        "a admissão do autônomo não o torna registrado"
    # sem data de início, continua faltando data
    assert v.classificar_dia(HOJE, _cad("Autônomo (RPA)", inicio=None)) == v.FALTA_DATA


def test_o_CLT_continua_diaria_ate_a_admissao_e_CTPS_depois():
    clt = _cad("CLT (tempo indeterminado)", tipo="CTPS")
    assert v.classificar_dia(INICIO + dt.timedelta(days=5), clt) == v.DIARIA
    assert v.classificar_dia(ADMISSAO + dt.timedelta(days=5), clt) == v.CTPS


def test_a_ficha_e_o_texto_do_cadastro_nao_mostram_admissao_do_autonomo():
    assert colaboradores.e_autonomo("Autônomo (RPA)") and colaboradores.e_autonomo(" autonomo  (rpa) ")
    assert not colaboradores.e_autonomo("CLT (tempo indeterminado)")
    ficha = colaboradores._completar({"cpf": "00000000191", "tipo_contrato": "Autônomo (RPA)",
                                      "data_inicio": INICIO, "data_admissao": ADMISSAO})
    assert ficha["data_admissao"] is None and ficha["data_inicio"] == INICIO
    clt = colaboradores._completar({"cpf": "00000000272", "tipo_contrato": "CLT (tempo indeterminado)",
                                    "data_inicio": INICIO, "data_admissao": ADMISSAO})
    assert clt["data_admissao"] == ADMISSAO


@pytest.mark.banco
def test_o_resumo_das_telas_nao_mostra_admissao_do_autonomo(banco_analisesps):
    from flask import Flask

    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        for cpf, contrato in (("00000000191", "Autônomo (RPA)"), ("00000000272", "CLT (tempo indeterminado)")):
            conn.execute("INSERT INTO analisesps.colaborador (cpf, nome, cargo, tipo_contrato, "
                         " data_inicio, data_admissao) VALUES (?, ?, ?, ?, ?, ?)",
                         (cpf, "X", "SERVENTE", contrato, INICIO, ADMISSAO))
        conn.commit()
    with Flask(__name__).app_context():
        autonomo = colaboradores.quem_e("00000000191", True)
        assert "admissão" not in autonomo and "início" in autonomo
        assert "admissão" in colaboradores.quem_e("00000000272")


def test_a_COPIA_que_o_PONTO_le_guarda_a_admissao_como_veio():
    """O dono: *"isso aí não pode impactar no ponto"*. O ponto lê a tabela
    `analisesps.colaborador` (início do contrato = a menor entre início e admissão):
    a carga da planilha guarda a admissão do autônomo intacta; só a leitura do
    Análise de SPs a ignora."""
    linha = {0: "000.000.001-91", 1: "Autônomo (RPA)", 2: INICIO.strftime("%d/%m/%Y"),
             3: ADMISSAO.strftime("%d/%m/%Y")}
    posicoes = {"cpf": 0, "tipo_contrato": 1, "data_inicio": 2, "data_admissao": 3}
    registro = colaboradores._registro(linha, posicoes)
    assert registro["data_admissao"] == ADMISSAO and registro["data_inicio"] == INICIO
