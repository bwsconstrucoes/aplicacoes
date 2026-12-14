# -*- coding: utf-8 -*-
"""A complementar do auxílio (09/12/2026): o mês de alimentação ou transporte já
pago — quem entrou depois, ou a diferença — sem pagar de novo quem já recebeu.

O dono: *"entraram outras pessoas, novas pessoas foram cadastradas (…) Eu tenho que
(…) selecionar as pessoas que é para ir e tenho que fazer gerar o arquivo."*
Dados inventados."""
import datetime as dt
from decimal import Decimal as D

import pytest

from app.apps.analisesps import auxilio_complementar as acomp
from tests.test_analisesps_folha_auxilio_fechar import ATIVO, banco_auxilio  # noqa: F401
from tests.test_analisesps_telas import _como_mestre, app  # noqa: F401

NOVO = "52998224725"
MES = {"tipo": "alimentacao", "ano": 2026, "mes": 9}


def test_a_verba_da_complementar_do_auxilio_e_da_familia_dele():
    from app.apps.analisesps import folha_cards as fcd, folha_geracao as g
    assert g.rotulo_da_verba("transporte_c1") == "Transporte complementar 1"
    assert g.natureza("alimentacao_c2") == g.natureza("alimentacao")
    assert g.carteira_da_verba("transporte_c1") == g.carteira_da_verba("transporte")
    assert acomp.e_do_auxilio("transporte_c3.11222333000181", "transporte")
    assert not acomp.e_do_auxilio("alimentacao_c1", "transporte")
    assert acomp.proxima_verba("transporte", [{"verba": "transporte"},
                                              {"verba": "transporte_c1.1"}]) == "transporte_c2"
    assert fcd.grupo_da_verba("transporte_c1", "fim_de_mes")[0].endswith("- Complementar 1")


def _drive(monkeypatch):
    from app.apps.analisesps import beevale, drive
    monkeypatch.setattr(beevale, "pasta_do_drive", lambda: ("PASTA", "teste"))
    monkeypatch.setattr(drive, "subir_arquivo", lambda conteudo, nome, pasta, **k:
                        {"id": "d", "link": "https://drive/x"})


def _entra_o_novo():
    from app.apps.analisesps import folha_auxilio as fx
    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        conn.execute(
            "INSERT INTO analisesps.colaborador (cpf, nome, fase, obra_codigo, "
            " valor_alimentacao, modo_alimentacao) VALUES (?,?,?,?,?,?)",
            (NOVO, "NOVO UM", "Colaboradores Ativos", "CREPEOLINDA", D("250.00"), "Mês"))
        conn.commit()
    fx.gravar_extras(fx.ALIMENTACAO, 2026, 9, NOVO, obra="CREPEOLINDA")


@pytest.mark.banco
def test_sem_pagamento_nao_ha_complementar(banco_auxilio):
    assert acomp.montar("alimentacao", 2026, 9)["ja_paga"] is False


@pytest.mark.banco
def test_quem_ENTROU_DEPOIS_vem_desmarcado_e_o_arquivo_paga_SO_ele(banco_auxilio, monkeypatch, app):
    from app.apps.analisesps import folha_pagamento as fp
    _drive(monkeypatch)
    fp.gerar_direto("alimentacao", {"ano": 2026, "mes": 9, "pagamento": "fim_de_mes"},
                    "beevale", quem="MARCELO")
    _entra_o_novo()
    # Gerar o auxílio de novo continua barrado — pagaria o ATIVO outra vez.
    with pytest.raises(fp.ErroDoPagamento):
        fp.gerar_direto("alimentacao", {"ano": 2026, "mes": 9, "pagamento": "fim_de_mes"},
                        "beevale", quem="MARCELO")

    montado = acomp.montar("alimentacao", 2026, 9)
    assert montado["ja_paga"] and montado["verba"] == "alimentacao_c1"
    # (o desligado do cadastro, que não recebeu, também aparece ali — desmarcado)
    novo = next(l for l in montado["grupos"]["nao_pago"] if l["cpf"] == NOVO)
    assert novo["diferenca"] == D("250.00")
    assert not novo["pagar"] and novo["pode_pagar"], "vem desmarcado: ele escolhe quem vai"
    assert [l["cpf"] for l in montado["grupos"]["igual"]] == [ATIVO]

    # A tela abre, com o nome que abre a ficha; e a aba existe na tela do auxílio.
    c = _como_mestre(app)
    html = c.get("/analisesps/folha/auxilio/complementar?tipo=alimentacao&ano=2026&mes=9"
                 ).get_data(as_text=True)
    assert "Este auxílio já foi pago no mês" in html and "NOVO UM" in html
    assert f'data-cpf="{NOVO}"' in html and "abrirFichaDoFuncionario" in html
    assert "/folha/auxilio/complementar?" in c.get(
        "/analisesps/folha/auxilios?tipo=alimentacao&ano=2026&mes=9").get_data(as_text=True)

    r = c.post("/analisesps/api/folha/auxilio/complementar/selecao",
               json={**MES, "decisoes": [{"cpf": NOVO, "pagar": True}]})
    assert r.get_json()["ok"]
    fp.gerar_direto("auxilio_complementar", dict(MES), "beevale", quem="MARCELO")
    linhas = fp.linhas_para_pagar(2026, 9, "fim_de_mes", ["alimentacao_c1"])
    assert [(l["cpf"], l["valor"]) for l in linhas] == [(NOVO, D("250.00"))]

    depois = acomp.montar("alimentacao", 2026, 9)
    assert sorted(l["cpf"] for l in depois["grupos"]["igual"]) == sorted([ATIVO, NOVO]), \
        "a segunda comparação soma o pagamento normal e a complementar"
    assert depois["verba"] == "alimentacao_c2"
    # E o histórico de pagamentos mostra a complementar com a natureza própria.
    from app.apps.analisesps import historico_pagamentos as hp
    nat = {(l["natureza"], l["cpf"]) for l in hp.ler((2026, 9), (2026, 9))}
    assert ("alimentacao_complementar", NOVO) in nat and ("alimentacao", ATIVO) in nat
