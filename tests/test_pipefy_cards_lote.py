"""Busca de cards do Pipefy em lote — 13/12/2026.

Dono: "o ideal é que não seja uma por uma". 40 cards têm de custar 2 chamadas,
não 40 — e um card apagado não pode derrubar o lote inteiro.
"""
from __future__ import annotations

import re

from app.apps.erp.core.importadores import pipefy_cards as pc


def _falso_gql(chamadas, apagados=()):
    def gql(consulta, variaveis=None):
        chamadas.append(consulta)
        if variaveis:                       # consulta de um card só
            cid = variaveis["id"]
            if cid in apagados:
                raise pc.ErroPipefy("Card not found")
            return {"card": {"id": cid}}
        pedidos = re.findall(r'(c\d+): card\(id: "(\d+)"\)', consulta)
        if any(cid in apagados for _, cid in pedidos):
            raise pc.ErroPipefy("Card not found")
        return {apelido: {"id": cid} for apelido, cid in pedidos}
    return gql


def test_quarenta_cards_custam_duas_chamadas(monkeypatch):
    chamadas = []
    monkeypatch.setattr(pc, "_gql", _falso_gql(chamadas))
    monkeypatch.setattr(pc.time, "sleep", lambda *_: None)
    ids = [str(1000000 + i) for i in range(40)]
    cards = pc.buscar_cards(ids + ids[:3])          # repetidos não pesam
    assert len(chamadas) == 2
    assert [c["id"] for c in cards] == ids, "na ordem pedida, sem repetir"


def test_card_apagado_nao_derruba_o_lote(monkeypatch):
    chamadas = []
    monkeypatch.setattr(pc, "_gql", _falso_gql(chamadas, apagados={"1000003"}))
    monkeypatch.setattr(pc.time, "sleep", lambda *_: None)
    ids = [str(1000000 + i) for i in range(5)]
    cards = pc.buscar_cards(ids)
    assert [c["id"] for c in cards] == [i for i in ids if i != "1000003"]
