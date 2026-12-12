# -*- coding: utf-8 -*-
"""Linhas repetidas na aba "Data" da DC (07/12/2026): o card voltado e posto de novo
na fase acrescenta outra linha igual. Dados inventados."""
import re

import pytest


def _crua(card="1400000001", cpf="52998224725", tipo="Diárias", qtd="2", valor="100,00"):
    return [card, "01/12/2026", "05/12/2026", "OBRA 1", tipo, "", "", "RESP", "REQ", cpf,
            qtd, valor, "", "desc"]


def _linhas(cruas):
    from app.apps.analisesps import dc
    saida = []
    for n, c in enumerate(cruas, start=2):
        l = {k: v for k, v in zip(dc.COLUNAS_DATA, c)}
        l["linha_da_aba"] = n
        saida.append(l)
    return saida


def test_a_COPIA_igual_sai_e_a_de_cima_fica():
    from app.apps.analisesps import dc
    linhas = _linhas([_crua(), _crua(card="1400000002"), _crua(), _crua(valor="150,00")])
    assert dc.repetidas_na_aba(linhas) == {"limpar": [4], "presas": []}


def test_COPIA_JA_PAGA_ou_COM_AJUSTE_nao_e_limpa():
    from app.apps.analisesps import dc
    linhas = _linhas([_crua(), _crua()])
    chave_da_copia = dc._chaves(linhas)[1]
    r = dc.repetidas_na_aba(linhas, gerados={chave_da_copia})
    assert r["limpar"] == [] and "paga" in r["presas"][0]["motivo"]
    r = dc.repetidas_na_aba(linhas, com_mao={chave_da_copia})
    assert r["limpar"] == [] and "à mão" in r["presas"][0]["motivo"]
    primeira_paga = dc.repetidas_na_aba(linhas, gerados={dc._chaves(linhas)[0]})
    assert primeira_paga["limpar"] == [3], "a primeira paga fica; a cópia sai"


class AbaDC:
    id = 9

    def __init__(self, cruas):
        self.linhas = [["Card", "..."]] + cruas
        self.spreadsheet = self

    def get_all_values(self):
        return [list(l) for l in self.linhas]

    def batch_get(self, faixas):
        return [[[self.linhas[int(re.fullmatch(r"A(\d+)", f)[1]) - 1][0]]] for f in faixas]

    def batch_update(self, corpo):
        for r in corpo["requests"]:
            del self.linhas[r["deleteDimension"]["range"]["startIndex"]]


def test_LIMPAR_apaga_da_aba_e_a_tela_le_de_novo(monkeypatch):
    from app.apps.analisesps import dc, sincronizacao
    aba = AbaDC([_crua(), _crua(), _crua(card="1400000002"), _crua()])
    monkeypatch.setattr(dc, "_ler_aba", lambda nome: aba.get_all_values())
    monkeypatch.setattr(sincronizacao, "_aba", lambda planilha, nome: aba)
    monkeypatch.setattr(dc, "_gerados", lambda: {})
    monkeypatch.setattr(dc, "ajustes", lambda: {})
    monkeypatch.setattr(dc, "extras", lambda: {})
    dc._cache.clear()
    feito = dc.limpar_repetidas(quem="MARCELO")
    assert feito["apagadas"] == 2
    assert [l[0] for l in aba.linhas[1:]] == ["1400000001", "1400000002"]
    assert dc.procurar_repetidas()["limpar"] == []
