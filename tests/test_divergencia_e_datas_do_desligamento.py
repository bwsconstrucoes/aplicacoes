"""17/12/2026 — o alerta "voltou diferente do cadastro" que ninguém entendia, e
a data de cada passo do desligamento.

Ele: *"SDP número tal voltou diferente do cadastro. Aí não dá para entender
(…) o aviso que ela nos mandou, um documento do sistema dela, está tudo
correto."* E: *"cada ação dessa, nem sempre aparece a data."*
"""
from __future__ import annotations

import datetime as dt

from app.apps.erp.core import contabilidade as svc_ct
from app.apps.erp.core import dp_alertas
from app.apps.erp.core import desligamento_processo as proc
from app.apps.erp.db.models.cadastros import Colaborador
from tests.conftest import hoje


def _pessoa(ultimo, saida):
    return Colaborador(nome="JOAO DO AVISO", cpf="52998224725", vinculo="CTPS",
                       admissao=dt.date(2024, 3, 1), demissao=saida,
                       ultimo_dia=ultimo)


def _pedido():
    return {"template": "DESLIGAMENTO", "dados": {}}


def test_o_documento_com_o_ultimo_dia_trabalhado_nao_e_divergencia():
    ultimo, saida = hoje() + dt.timedelta(days=8), hoje() + dt.timedelta(days=20)
    c = _pessoa(ultimo, saida)
    lido = {"nome": "JOAO DO AVISO", "data_saida": ultimo.strftime("%d/%m/%Y")}
    assert svc_ct._comparar(None, _pedido(), c, lido) == []
    lido["data_saida"] = saida.strftime("%d/%m/%Y")
    assert svc_ct._comparar(None, _pedido(), c, lido) == []


def test_data_que_nao_e_nenhuma_das_duas_continua_divergencia():
    ultimo, saida = hoje() + dt.timedelta(days=8), hoje() + dt.timedelta(days=20)
    c = _pessoa(ultimo, saida)
    errada = hoje() + dt.timedelta(days=40)
    fora = svc_ct._comparar(None, _pedido(), c,
                            {"data_saida": errada.strftime("%d/%m/%Y")})
    assert [d["campo"] for d in fora] == ["data_saida"]
    assert ultimo.isoformat() in fora[0]["no_erp"] and saida.isoformat() in fora[0]["no_erp"]


def test_o_alerta_diz_o_que_nao_bateu():
    texto = dp_alertas.o_que_divergiu([{"campo": "data_saida",
                                        "no_erp": "2027-01-06",
                                        "no_documento": "25/12/2026"}])
    assert texto == ("data de saída — no cadastro 06/01/2027, "
                     "no documento 25/12/2026")
    al = dp_alertas._do_pedido({"marca": "SDP-000200", "numero": "CT-1",
                                "situacao": "DIVERGENTE", "divergencias": [
                                    {"campo": "nome", "no_erp": "JOAO",
                                     "no_documento": "JOSE"}]}, hoje())
    assert "nome — no cadastro JOAO, no documento JOSE" in al[0]["texto"]


def test_a_data_do_passo_aceita_data_hora_e_texto():
    assert proc._dia(dt.datetime(2026, 12, 3, 14, 5)) == "2026-12-03"
    assert proc._dia(dt.date(2026, 12, 3)) == "2026-12-03"
    assert proc._dia("2026-12-03T10:00:00") == "2026-12-03"
    assert proc._dia(None) is None


# 17/12/2026 — ele: *"a gente pediu auxiliar administrativo (…) dentro da
# ficha tem AUX. ADMINISTRATIVO. O agente detectou uma diferença (…) só por uma
# mera nomenclatura."*

def test_abreviacao_de_cargo_nao_e_divergencia():
    m = svc_ct.mesmo_nome
    assert m("AUX. ADMINISTRATIVO", "AUXILIAR ADMINISTRATIVO")
    assert m("Aux Adm", "Auxiliar Administrativo")
    assert m("AUX. DE PEDREIRO", "AUXILIAR DE PEDREIRO")
    assert m("AUXILIAR ADMINISTRATIVO", "AUXILIAR ADMINISTRATIVO")


def test_cargo_diferente_continua_divergencia():
    m = svc_ct.mesmo_nome
    assert not m("PEDREIRO I", "PEDREIRO II"), "nível tem de ser igual"
    assert not m("AUXILIAR DE OBRAS", "AUXILIAR ADMINISTRATIVO")
    assert not m("SERVENTE", "PEDREIRO")
    assert not m("A ADMINISTRATIVO", "AUXILIAR ADMINISTRATIVO"), "1 letra não abrevia"
    assert not m("ENCARREGADO", "ENCARREGADO DE OBRAS")


def test_a_volta_aceita_a_data_como_gente_escreve():
    from app.apps.erp.core.cadastros import afastamentos
    ok = dt.date(2026, 11, 19)
    for v in ("2026-11-19", "19/11/2026", "19/11/26", "19112026", "19-11-2026"):
        assert afastamentos.ler_data(v) == ok, v
    assert afastamentos.ler_data("31/02/2026") is None
    assert afastamentos._data("19/11/2026", "data em que a pessoa voltou") == ok
