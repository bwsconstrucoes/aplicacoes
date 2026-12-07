# -*- coding: utf-8 -*-
"""SPs repetidas na SPsBD (04/12/2026) — o Make alimentando a mesma SP duas ou três
vezes. Dados inventados."""
import re

import pytest


def _linha(sp_id, credor="FULANO", valor="100,00", status="Pagar", comprovante=""):
    from app.apps.analisesps import colunas
    l = [""] * len(colunas._DEFS)
    l[colunas.COLS["id"].idx] = sp_id
    l[colunas.COLS["credor"].idx] = credor
    l[colunas.COLS["valor"].idx] = valor
    l[colunas.COLS["status_pgt"].idx] = status
    l[colunas.COLS["comprovante"].idx] = comprovante
    return l


class AbaComApagar:
    """A aba de mentira: lê coluna, faixas e células, e APAGA linhas."""
    id = 7

    def __init__(self, linhas):
        self.linhas = [["cabeçalho"]] + linhas
        self.spreadsheet = self

    def col_values(self, n):
        return [(l[n - 1] if n - 1 < len(l) else "") for l in self.linhas]

    def batch_get(self, faixas):
        saida = []
        for f in faixas:
            m = re.fullmatch(r"A(\d+):[A-Z]+(\d+)", f)
            if m:
                a, b = int(m[1]), int(m[2])
                saida.append([self.linhas[n - 1] for n in range(a, b + 1)])
            else:
                n = int(re.fullmatch(r"A(\d+)", f)[1])
                saida.append([[self.linhas[n - 1][0]]])
        return saida

    def batch_update(self, corpo):
        for r in corpo["requests"]:          # chegam de baixo para cima
            del self.linhas[r["deleteDimension"]["range"]["startIndex"]]


def test_agrupa_e_escolhe_a_linha_que_ANDOU_mais():
    from app.apps.analisesps import colunas, repetidas_planilha as rp
    linhas = []
    for n, crua in enumerate([_linha("1400000001"), _linha("1400000001", status="Pago",
                              comprovante="https://dropbox/x"), _linha("1400000001"),
                              _linha("1400000002"), _linha("1400000003", valor="50,00"),
                              _linha("1400000003", valor="60,00")], start=2):
        linhas.append({**colunas.linha_para_dicionario(crua), "linha": n})
    grupos = {g["id"]: g for g in rp.agrupar(linhas)}
    assert set(grupos) == {"1400000001", "1400000003"}
    assert grupos["1400000001"]["fica"] == 3 and grupos["1400000001"]["saem"] == [2, 4]
    assert grupos["1400000001"]["identicas"]
    assert not grupos["1400000003"]["identicas"] and grupos["1400000003"]["difere"] == ["valor"]


def test_LIMPAR_apaga_so_as_linhas_a_mais_das_identicas(monkeypatch):
    from app.apps.analisesps import repetidas_planilha as rp, sincronizacao
    aba = AbaComApagar([_linha("1400000001"), _linha("1400000002"), _linha("1400000001"),
                        _linha("1400000001"), _linha("1400000003", valor="50,00"),
                        _linha("1400000003", valor="60,00")])
    monkeypatch.setattr(sincronizacao, "_aba_sps", lambda: aba)
    achado = rp.procurar()
    assert achado["linhas_a_mais"] == 3 and achado["a_limpar"] == 2
    feito = rp.limpar(["1400000001", "1400000003"], quem="MARCELO")
    assert feito == {"apagadas": 2, "sps": 1}
    ids = [l[0] for l in aba.linhas[1:]]
    assert ids == ["1400000001", "1400000002", "1400000003", "1400000003"], \
        "ficou a de cima da SP idêntica; a que difere não foi mexida"
    assert rp.procurar()["a_limpar"] == 0


def test_se_a_planilha_MUDOU_no_meio_nada_e_apagado(monkeypatch):
    from app.apps.analisesps import repetidas_planilha as rp, sincronizacao
    # Fica a linha 2; sai a 4. Com uma linha inserida no alto, a 4 passa a ser a SP
    # 1400000002 — e a conferência tem de barrar.
    aba = AbaComApagar([_linha("1400000001"), _linha("1400000002"), _linha("1400000001")])
    monkeypatch.setattr(sincronizacao, "_aba_sps", lambda: aba)
    original = aba.batch_get

    def mudou(faixas):
        if not any(":" in f for f in faixas):
            aba.linhas.insert(1, _linha("1499999999"))   # alguém inseriu uma linha
        return original(faixas)
    aba.batch_get = mudou
    with pytest.raises(RuntimeError):
        rp.limpar(["1400000001"])
    assert len(aba.linhas) == 5, "nada apagado"


from tests.test_analisesps_telas import app  # noqa: E402,F401 — o fixture da tela


def test_a_TELA_mostra_as_repetidas_e_o_botao_de_apagar(app, monkeypatch):  # noqa: F811
    from app.apps.analisesps import repetidas_planilha as rp, sincronizacao
    from tests.test_analisesps_telas import _como_mestre
    aba = AbaComApagar([_linha("1400000001"), _linha("1400000001")])
    monkeypatch.setattr(sincronizacao, "_aba_sps", lambda: aba)
    cliente = _como_mestre(app)
    assert "Procurar SPs repetidas" in cliente.get("/analisesps/configuracoes").get_data(as_text=True)
    html = cliente.get("/analisesps/configuracoes/repetidas").get_data(as_text=True)
    assert "1 SP(s) repetida(s)" in html and "Apagar as linhas a mais das marcadas" in html
    r = cliente.post("/analisesps/configuracoes/repetidas/limpar", data={"sp": "1400000001"})
    assert r.status_code == 302 and len(aba.linhas) == 2
    assert rp.procurar()["grupos"] == []
