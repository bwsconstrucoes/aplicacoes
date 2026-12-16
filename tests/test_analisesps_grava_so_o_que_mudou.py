# -*- coding: utf-8 -*-
"""Gravar só o que mudou (15/12/2026).

O "Top Queries" do banco de produção: o INSERT de `sp_fiscal` com 979.271 chamadas
para 582 linhas (a aba inteira mandada ao banco de hora em hora, sem nada mudar), e o
INSERT de `sps` como o maior consumo de escrita da base (285.787 chamadas, 9 ms cada —
toda SP relida era reescrita inteira, mesmo idêntica). Dados inventados."""
import datetime as dt

import pytest

from tests.test_analisesps_banco import semear, sp

pytestmark = pytest.mark.banco


def test_SP_IGUAL_nao_e_reescrita_e_a_que_MUDOU_e(banco_analisesps):
    from app.apps.analisesps.db import conexao, consultar_um
    semear([sp("900001", credor="ALFA", valor="100,00", analise_ia="sem risco")])
    with conexao() as conn:                    # uma data antiga, para ver se anda
        conn.execute("UPDATE analisesps.sps SET atualizado_em = now() - interval '3 days'")
        conn.commit()
    antes = consultar_um("SELECT atualizado_em, xmin::text FROM analisesps.sps")
    semear([sp("900001", credor="ALFA", valor="100,00", analise_ia="sem risco")])
    assert consultar_um("SELECT atualizado_em, xmin::text FROM analisesps.sps") == antes, \
        "a SP idêntica não foi reescrita"
    semear([sp("900001", credor="ALFA", valor="150,00", analise_ia="sem risco")])
    valor, quando = consultar_um("SELECT valor_num, atualizado_em FROM analisesps.sps")
    assert float(valor) == 150.0
    assert quando > antes[0] + dt.timedelta(days=1), "a SP que mudou foi gravada"


def test_as_planilhas_de_apoio_so_mandam_ao_banco_o_que_MUDOU(banco_analisesps, monkeypatch):
    from app.apps.analisesps import sincronizacao
    from app.apps.analisesps.db import consultar
    abas = {
        "C. Diários": [["Código Primário", "Conta de Pagamento"],
                       ["OBRA1", "Conta 50024"], ["OBRA2", "Conta 92945-8"]],
        sincronizacao.ABA_FISCAL: [["SP", "Doc"], ["900001", "NF 10"], ["900002", "NF 20"]],
    }

    class AbaFalsa:
        def __init__(self, nome):
            self.nome = nome

        def get_all_values(self):
            return abas[self.nome]
    monkeypatch.setattr(sincronizacao, "_aba", lambda planilha, nome: AbaFalsa(nome))
    enviadas = []
    original = sincronizacao.so_o_que_mudou
    monkeypatch.setattr(sincronizacao, "so_o_que_mudou",
                        lambda *a: enviadas.append(original(*a)) or enviadas[-1])

    sincronizacao.sincronizar_apoios()
    assert [len(e) for e in enviadas] == [2, 2], "a primeira vez, tudo é novo"
    assert dict(consultar("SELECT sp_id, doc_fiscal FROM analisesps.sp_fiscal")) == {
        "900001": "NF 10", "900002": "NF 20"}

    enviadas.clear()
    sincronizacao.sincronizar_apoios()
    assert enviadas == [[], []], "nada mudou: nada vai ao banco"

    enviadas.clear()
    abas[sincronizacao.ABA_FISCAL][2] = ["900002", "NF 21"]
    abas[sincronizacao.ABA_FISCAL].append(["900003", "NF 30"])
    sincronizacao.sincronizar_apoios()
    assert enviadas[1] == [("900002", "NF 21"), ("900003", "NF 30")]
    assert dict(consultar("SELECT sp_id, doc_fiscal FROM analisesps.sp_fiscal")) == {
        "900001": "NF 10", "900002": "NF 21", "900003": "NF 30"}
