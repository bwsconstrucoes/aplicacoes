# -*- coding: utf-8 -*-
"""A busca livre das Solicitações varre a tabela UMA vez por clique (15/12/2026).

Log de produção de 15/12/2026 (visto pelo chat de Obras): quatro pedidos da tela com
busca por CNPJ presos de 10 a 84 s, segurando 4 das 6 linhas de atendimento — e o
ponto eletrônico na fila. A tela fazia a mesma varredura 4 vezes (lista, resumo e duas
somas). Agora a busca guarda os números achados durante o pedido. O resultado tem de
ser o MESMO do jeito antigo. Dados inventados."""
import pytest

from tests.test_analisesps_banco import semear, sp

pytestmark = pytest.mark.banco


def _base():
    semear([
        sp("900001", credor="CIMENTOS ALFA LTDA", documento="25.154.791/0001-35",
           valor="100,00", vencimento="10/10/2026", status_pgt="Pagar", conta="50024",
           forma_pagamento="PIX"),
        sp("900002", credor="CIMENTOS ALFA LTDA", documento="25.154.791/0001-35",
           valor="50,00", vencimento="11/10/2026", status_pgt="Pago", conta="92945-8",
           forma_pagamento="Boleto"),
        sp("900003", credor="OUTRO CREDOR", documento="11.222.333/0001-81",
           valor="999,00", vencimento="12/10/2026", status_pgt="Pagar", conta="50024",
           forma_pagamento="PIX", analise_ia="sem risco; confere com a nota da ALFA"),
    ])


def _tudo(consultas, f):
    resumo, agend = consultas.resumo_e_agendamento(f)
    return ([l["id"] for l in consultas.listar(f)], resumo, agend,
            consultas.soma_por(f, "conta"), consultas.soma_por(f, "forma_pagamento"))


@pytest.mark.parametrize("busca", ["25.154.791/0001-35", "alfa", "alfa, pix",
                                   "nada disso", "100%"])
def test_o_resultado_e_o_MESMO_e_a_varredura_roda_uma_vez(banco_analisesps, monkeypatch, busca):
    from flask import Flask

    from app.apps.analisesps import consultas, db
    _base()
    f = {"busca": busca}
    antigo = _tudo(consultas, f)                       # fora de um pedido: o jeito antigo
    varreduras = []
    original = db.consultar

    def contar(sql, params=()):
        if "lower(coalesce(pedido" in sql:          # a varredura da busca livre
            varreduras.append(sql)
        return original(sql, params)
    monkeypatch.setattr(db, "consultar", contar)
    monkeypatch.setattr(consultas, "consultar", contar, raising=False)
    with Flask(__name__).test_request_context("/"):
        novo = _tudo(consultas, f)
    assert novo == antigo
    assert len(varreduras) <= 1, f"a busca varreu {len(varreduras)} vezes"


def test_busca_que_acha_DEMAIS_volta_ao_jeito_antigo(banco_analisesps, monkeypatch):
    from flask import Flask

    from app.apps.analisesps import consultas
    _base()
    monkeypatch.setattr(consultas, "TETO_DA_BUSCA_GUARDADA", 1)
    f = {"busca": "cimentos"}
    antigo = _tudo(consultas, f)
    with Flask(__name__).test_request_context("/"):
        assert consultas._ids_da_busca(("cimentos",)) is None
        assert _tudo(consultas, f) == antigo


def test_o_texto_da_IA_SAIU_da_busca_livre(banco_analisesps):
    """15/12/2026, decisão do dono: a busca não varre mais a análise da IA (o texto mais
    longo da linha). Palavra que só está ali não acha; o resto continua achando."""
    from app.apps.analisesps import consultas
    _base()
    assert "analise_ia" not in consultas.CAMPOS_BUSCA
    assert [l["id"] for l in consultas.listar({"busca": "confere com a nota"})] == []
    assert [l["id"] for l in consultas.listar({"busca": "outro credor"})] == ["900003"]
