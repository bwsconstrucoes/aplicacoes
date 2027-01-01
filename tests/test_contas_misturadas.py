# -*- coding: utf-8 -*-
"""CONTAS MISTURADAS — a regra única, etapa 1 (01/01/2027). Só leitura.

O dono: SP com obras de contas de pagamento diferentes faz uma conta pagar despesa
de outra; "fica uma coisa atrelada à outra (…) tudo rastreável". Antes de barrar,
a regra roda só em leitura sobre as SPs novas. Aqui, os casos mínimos da orientação:
uma obra; duas da mesma conta; duas contas; Rateio Múltiplo; parcelada; Fundo Fixo;
"Conta Origem:" na descrição; obra sem conta; obra pelo Código Primário; responsável
da obra e do financeiro; a soma das partes com centavos.

Dados INVENTADOS (nomes, telefones e IDs de mentira)."""
import json
from decimal import Decimal as D

import pytest

from app.apps.processarnovasp import contas_misturadas as regra, lookups

DIARIOS = [
    ['Centro de Custo', 'Código Primário', 'Conta de Pagamento'],
    ['OBRAA', '', '0624 | 0050024-0 | Conta-Corrente'],
    ['OBRAB', '', '0624 | 0050024-0 | Conta-Corrente'],       # mesma conta da A
    ['OBRAC', '', '2207 | 92945-8 | Conta-Corrente'],         # outra conta
    ['OBRAD1', 'GRUPOD', '0624 | 0022069-8 | Conta-Corrente'],  # só pelo Código Primário
    ['OBRAD2', 'GRUPOD', '0624 | 0022069-8 | Conta-Corrente'],
    ['CONS', '', '0624 | 0007011-4 | Conta-Corrente'],
    ['SEMCONTA', '', ''],
]
LIBERADOS = [{"registro_id": "111111111", "telefone": "85900000001", "nome": "FINANCEIRO UM"}]


class _Planilha:
    def __init__(self, abas): self.abas = abas
    def open_by_key(self, _): return self
    def worksheet(self, nome):
        valores = self.abas[nome]
        return type('Aba', (), {'get_all_values': staticmethod(lambda: valores)})()


@pytest.fixture
def conta():
    lookups.invalidar_cache()
    gc = _Planilha({'C. Diários': DIARIOS})
    yield regra.conta_por_obra_da_planilha(gc)
    lookups.invalidar_cache()


def _sp(**campos):
    base = {"id": "9000000001", "Procedimento": "Ordem de Pagamento",
            "ValorTotalDespesa": "1.000,00", "ResponsavelSolicitacao": "ZE DA OBRA - 85911112222",
            "DescricaoDespesa": "material", "RateioMultiCC": "Não"}
    base.update(campos)
    return base


def _rateio(*itens):
    dist = [{"cCodDep": "1", "cDesDep": o, "nPerDep": p, "nValDep": v} for o, p, v in itens]
    return '"distribuicao": ' + json.dumps(dist) + '\n"categorias": []'


def test_UMA_obra_nao_mistura(conta):
    r = regra.analisar(_sp(CentroCusto1="OBRAA"), conta, LIBERADOS)
    assert not r["misturada"] and not r["barrar"] and not r["incerta"]
    assert r["conta_paga"] == "50024-0" and r["de_onde"] == "uma_obra"
    assert [(c["conta"], c["valor"]) for c in r["contas"]] == [("50024-0", D("1000.00"))]


def test_DUAS_obras_da_MESMA_conta_nao_mistura(conta):
    r = regra.analisar(_sp(RateioMultiCC="Sim", CentroCusto1="OBRAA", ValorCentroCusto1="600,00",
                           CentroCusto2="OBRAB", ValorCentroCusto2="400,00"), conta, LIBERADOS)
    assert not r["misturada"]
    [c] = r["contas"]
    assert c["obras"] == ["OBRAA", "OBRAB"] and c["valor"] == D("1000.00")


def test_DUAS_CONTAS_mistura_e_barra_quem_nao_e_do_financeiro(conta):
    r = regra.analisar(_sp(RateioMultiCC="Sim", CentroCusto1="OBRAA", ValorCentroCusto1="800,00",
                           CentroCusto2="OBRAC", ValorCentroCusto2="200,00"), conta, LIBERADOS)
    assert r["misturada"] and r["barrar"] and not r["responsavel_liberado"]
    assert r["conta_paga"] == "50024-0", "a 1ª obra da coluna H"
    assert [(c["conta"], c["valor"]) for c in r["devem"]] == [("92945-8", D("200.00"))]
    assert r["motivo"] == ("OBRAS DE CONTAS DIFERENTES. Lance uma SP para cada conta: "
                           "(1) OBRAA, R$ 800,00; (2) OBRAC, R$ 200,00.")


def test_o_FINANCEIRO_pode_lancar_misturada_pelo_telefone_ou_pelo_ID(conta):
    campos = dict(RateioMultiCC="Sim", CentroCusto1="OBRAA", ValorCentroCusto1="800,00",
                  CentroCusto2="OBRAC", ValorCentroCusto2="200,00")
    pelo_tel = regra.analisar(_sp(ResponsavelSolicitacao='["FINANCEIRO UM - 85900000001"]',
                                  **campos), conta, LIBERADOS)
    assert pelo_tel["misturada"] and pelo_tel["responsavel_liberado"] and not pelo_tel["barrar"]
    pelo_id = regra.analisar(_sp(ResponsavelSolicitacao="OUTRO NOME - 85999999999",
                                 ResponsavelSolicitacaoId="111111111", **campos), conta, LIBERADOS)
    assert pelo_id["responsavel_liberado"]
    so_nome = regra.analisar(_sp(ResponsavelSolicitacao="FINANCEIRO UM", **campos), conta, LIBERADOS)
    assert not so_nome["responsavel_liberado"], "nunca só pelo nome"


def test_RATEIO_MULTIPLO_paga_pela_CONTA_ORIGEM_da_descricao(conta):
    """01/01/2027, o dono: *"Rateio múltiplo são pagas com a informação de dentro da
    descrição: Conta Origem: 0000-0. A fórmula faz a leitura em SPsBD."*"""
    r = regra.analisar(_sp(RateioMultiplo=_rateio(("OBRAA", 70, None), ("OBRAC", 30, None)),
                           DescricaoDespesa="Conta Origem: 0050024-0\nguia única"), conta, LIBERADOS)
    assert r["de_onde"] == "rateio_multiplo"
    assert r["conta_paga"] == "50024-0" and r["regra_conta_paga"] == "Conta Origem na descrição"
    assert r["misturada"] and not r["incerta"] and not r["aviso"]
    assert [(c["conta"], c["valor"]) for c in r["devem"]] == [("92945-8", D("300.00"))]


def test_RATEIO_MULTIPLO_SEM_CONTA_ORIGEM_fica_incerto_e_avisa(conta):
    """Sem "Conta Origem:", a planilha cairia na conta do CONS — não deveria acontecer.
    A regra não afirma quem paga: incerta, com o aviso dito."""
    r = regra.analisar(_sp(RateioMultiplo=_rateio(("OBRAA", 70, None), ("OBRAC", 30, None))),
                       conta, LIBERADOS)
    assert r["incerta"] and r["conta_paga"] == "" and "SEM" in r["regra_conta_paga"]
    assert "CONS" in r["aviso"]
    assert r["misturada"], "duas contas nas obras: mistura é certa, só não se sabe quem paga"
    assert r["devem"] == []


def test_a_CONTA_ORIGEM_e_lida_no_texto_DECODIFICADO_como_a_planilha_grava(conta):
    import base64
    codificado = base64.b64encode("Conta Origem: 92945-8 guia".encode()).decode()
    r = regra.analisar(_sp(CentroCusto1="OBRAC", DescricaoDespesa=codificado), conta, LIBERADOS)
    assert r["conta_paga"] == "92945-8" and r["regra_conta_paga"] == "Conta Origem na descrição"


def test_a_SOMA_fecha_no_CENTAVO(conta):
    r = regra.analisar(_sp(ValorTotalDespesa="100,00",
                           RateioMultiplo=_rateio(("OBRAA", 33.3333333, None),
                                                  ("OBRAC", 33.3333333, None),
                                                  ("OBRAD1", 33.3333334, None))), conta, LIBERADOS)
    assert sum(o["valor"] for o in r["obras"]) == D("100.00") and r["soma_fecha"]
    assert sorted(o["valor"] for o in r["obras"]) == [D("33.33"), D("33.33"), D("33.34")]
    manual = regra.analisar(_sp(ValorTotalDespesa="10,00", RateioMultiCC="Sim",
                                CentroCusto1="OBRAA", ValorCentroCusto1="3,33",
                                CentroCusto2="OBRAC", ValorCentroCusto2="6,67"), conta, LIBERADOS)
    assert sum(o["valor"] for o in manual["obras"]) == D("10.00")


def test_CONTA_ORIGEM_na_descricao_manda_e_pode_tornar_misturada(conta):
    r = regra.analisar(_sp(CentroCusto1="OBRAA",
                           DescricaoDespesa="Conta Origem: 92945-8\nsalários"), conta, LIBERADOS)
    assert r["conta_paga"] == "92945-8" and r["regra_conta_paga"] == "Conta Origem na descrição"
    assert r["misturada"], "uma conta só, mas paga por outra — também deve ressarcimento"
    ok = regra.analisar(_sp(CentroCusto1="OBRAC",
                            DescricaoDespesa="Conta Origem: 92945-8\nsalários"), conta, LIBERADOS)
    assert not ok["misturada"], "a folha: uma SP por conta, com a Conta Origem da própria conta"


def test_OBRA_SEM_CONTA_fica_incerta_e_nao_adivinha(conta):
    r = regra.analisar(_sp(RateioMultiCC="Sim", CentroCusto1="SEMCONTA", ValorCentroCusto1="500,00",
                           CentroCusto2="OBRAA", ValorCentroCusto2="500,00"), conta, LIBERADOS)
    assert r["incerta"] and r["sem_conta"] == ["SEMCONTA"]
    assert r["conta_paga"] == "" and not r["misturada"], "sem a conta da 1ª obra, não afirma mistura"
    desconhecida = regra.analisar(_sp(CentroCusto1="NAOEXISTE"), conta, LIBERADOS)
    assert desconhecida["incerta"] and desconhecida["sem_conta"] == ["NAOEXISTE"]


def test_obra_pelo_CODIGO_PRIMARIO(conta):
    r = regra.analisar(_sp(CentroCusto1="GRUPOD"), conta, LIBERADOS)
    assert r["conta_paga"] == "22069-8" and not r["incerta"]


def test_PARCELADA_e_FUNDO_FIXO_seguem_a_mesma_regra(conta):
    parcelada = regra.analisar(_sp(PagamentoFuturoPedido="Sim", RateioMultiCC="Sim",
                                   CentroCusto1="OBRAA", ValorCentroCusto1="1,00",
                                   CentroCusto2="OBRAC", ValorCentroCusto2="1,00"), conta, LIBERADOS)
    assert parcelada["misturada"]
    fundo = regra.analisar(_sp(Procedimento="Fundo Fixo", CentroCusto1="OBRAC"), conta, LIBERADOS)
    assert not fundo["misturada"] and fundo["conta_paga"] == "92945-8"


def test_TRANSFERENCIA_DE_RECURSOS_fica_fora(conta):
    r = regra.analisar(_sp(Procedimento="Transferência de Recursos", CentroCusto1="OBRAA"),
                       conta, LIBERADOS)
    assert r["fora"] and not r["misturada"] and not r["barrar"]


def test_telefone_do_responsavel():
    assert regra.telefone_do_responsavel('["ANA - 85 9 1111-2222"]') == "85911112222"
    assert regra.telefone_do_responsavel("SEM TELEFONE") == ""


# ---------------------------------------------------------------------------
# A observação no banco e a tela (etapa 1: só leitura)
# ---------------------------------------------------------------------------
from tests.test_analisesps_usuarios_banco import (  # noqa: E402,F401 — fixtures
    SENHA_MESTRE_OPERADOR, app, banco_acesso)


@pytest.mark.banco
def test_a_OBSERVACAO_grava_e_a_tela_mostra_o_que_teria_sido_barrado(banco_acesso, app):  # noqa: F811
    from app.apps.analisesps import contas_misturadas_obs as obs
    from app.apps.analisesps.db import consultar
    lookups.invalidar_cache()
    gc = _Planilha({'C. Diários': DIARIOS})
    try:
        mist = obs.observar_do_card(_sp(id="9000000011", NomeCredor='["FORNECEDOR X"]',
                                        RateioMultiCC="Sim", CentroCusto1="OBRAA",
                                        ValorCentroCusto1="800,00", CentroCusto2="OBRAC",
                                        ValorCentroCusto2="200,00"), gc)
        obs.observar_do_card(_sp(id="9000000012", CentroCusto1="OBRAA"), gc)
        obs.observar_do_card(_sp(id="9000000013", Procedimento="Transferência de Recursos"), gc)
    finally:
        lookups.invalidar_cache()
    assert mist["barrar"]
    linhas = dict(consultar("SELECT sp_id, barraria FROM analisesps.sp_mistura_observada"))
    assert linhas == {"9000000011": True, "9000000012": False}, "transferência fica fora"
    partes = consultar("SELECT obra, conta, valor FROM analisesps.sp_contas "
                       " WHERE sp_id = '9000000011' ORDER BY obra")
    assert [(o, c, D(str(v))) for o, c, v in partes] == [
        ("OBRAA", "50024-0", D("800.00")), ("OBRAC", "92945-8", D("200.00"))]

    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})
        html = cliente.get("/analisesps/consultas?aba=misturadas").get_data(as_text=True)
        assert "9000000011" in html and "teria sido barrada" in html and "FORNECEDOR X" in html
        assert "9000000012" not in html, "o padrão lista só as misturadas"
        todas = cliente.get("/analisesps/consultas?aba=misturadas&so=todas").get_data(as_text=True)
        assert "9000000012" in todas
        r = cliente.post("/analisesps/consultas/misturadas/liberados",
                         data={"lista": "111111111; 85900000001; FINANCEIRO UM\n; 85 9 1111-2222; ZE DA OBRA"})
        assert r.status_code == 302
        assert [p["telefone"] for p in obs.liberados()] == ["85900000001", "85911112222"]
        ruim = cliente.post("/analisesps/consultas/misturadas/liberados", data={"lista": "SO NOME"})
        assert "Nome sozinho" in ruim.headers["Location"] or "nome" in ruim.headers["Location"].lower()
    assert len(obs.liberados()) == 2, "lista ruim não apaga a boa"
    # Com ZÉ DA OBRA liberado, a mesma SP não seria mais barrada.
    lookups.invalidar_cache()
    try:
        de_novo = obs.observar_do_card(_sp(id="9000000011", RateioMultiCC="Sim", CentroCusto1="OBRAA",
                                           ValorCentroCusto1="800,00", CentroCusto2="OBRAC",
                                           ValorCentroCusto2="200,00"), _Planilha({'C. Diários': DIARIOS}))
    finally:
        lookups.invalidar_cache()
    assert de_novo["misturada"] and not de_novo["barrar"]


def test_o_GANCHO_da_criacao_nunca_derruba_a_SP(monkeypatch):
    from app.apps.analisesps import contas_misturadas_obs as obs
    from app.apps.processarnovasp import core
    monkeypatch.setattr(obs, "pronto", lambda: (_ for _ in ()).throw(RuntimeError("banco fora")))
    assert obs.observar_do_card(_sp(), None) is None
    core._observar_contas_misturadas(None, _sp())   # não levanta
