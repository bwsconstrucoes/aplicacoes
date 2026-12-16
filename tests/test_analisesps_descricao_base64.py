# -*- coding: utf-8 -*-
"""Descrição que chegou em base64 (07/12/2026) — "UkVGOiBBIEZSRVRFIA==" é "REF: A
FRETE". Traduzida na entrada da base; palavra comum com cara de base64 fica como está."""
import base64

import pytest

from tests.test_analisesps_banco import semear, sp


@pytest.mark.parametrize("entrada, saida", [
    ("UkVGOiBBIEZSRVRFIA==", "REF: A FRETE"),                       # o caso do dono
    (base64.b64encode("Compra de cimento — obra 12".encode()).decode(), "Compra de cimento — obra 12"),
    ("MATERIAL", "MATERIAL"),            # letras certas, tamanho certo: vira lixo, fica
    ("PAGAMENTO", "PAGAMENTO"),
    ("Material de construção", "Material de construção"),
    ("12345678", "12345678"),            # só número, sem letra no resultado
    ("", ""), (None, None),
])
def test_so_traduz_o_que_e_claramente_texto_em_base64(entrada, saida):
    from app.apps.analisesps.formatos import texto_de_base64
    assert texto_de_base64(entrada) == saida


@pytest.mark.banco
def test_entra_traduzida_e_a_que_ja_estava_e_corrigida_uma_vez(banco_analisesps):
    from app.apps.analisesps import sincronizacao
    from app.apps.analisesps.db import conexao, consultar_um
    semear([sp("1400000001", descricao="UkVGOiBBIEZSRVRFIA==")])
    assert consultar_um("SELECT descricao FROM analisesps.sps WHERE id = '1400000001'")[0] == "REF: A FRETE"
    with conexao() as conn:                     # como estava antes desta correção
        conn.execute("UPDATE analisesps.sps SET descricao = 'UkVGOiBBIEZSRVRFIA==' "
                     " WHERE id = '1400000001'")
        conn.commit()
    assert sincronizacao.corrigir_descricoes_em_base64() == 1
    assert consultar_um("SELECT descricao FROM analisesps.sps WHERE id = '1400000001'")[0] == "REF: A FRETE"
    assert sincronizacao.corrigir_descricoes_em_base64() == 0, "uma vez só"
