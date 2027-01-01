# -*- coding: utf-8 -*-
"""
31/12/2026 — a conferência da folha com o ponto, na Análise de SPs: a folha analítica guardada × o que mandamos
à contabilidade (faltas e horas). A regra tem teste próprio (`test_ponto_conferencia_folha.py`); aqui, a analítica
lida de volta do banco, a conferência GUARDADA (o dono: "essa tela fica salva?") e as rotas.
"""
import datetime as dt
import io
from decimal import Decimal as D

from tests.test_analisesps_folha_analitica import _linha, _relatorio
from tests.test_analisesps_telas import app  # noqa: F401 — a fixture
from tests.test_analisesps_telas import SENHA_CONSULTA, _como_mestre, como

FOLHA = {"id": 2, "ano": 2026, "mes": 9, "tipo": "fim_de_mes", "competencia": "09/2026",
         "rotulo_do_tipo": "Fim de mês (16 ao último dia)"}


def _gerado():
    from app.apps.ponto.core import fechamento as fe
    from tests.test_ponto_conferencia_folha import _dre
    hoje = dt.date.today()
    return {"ps_faltas": fe.arquivo_ps([fe.linha_ps("000013", "001", hoje, 1)]),
            "ps_he": fe.arquivo_ps_mes([fe.linha_ps_centesimal("000013", "004", 4 * 60 + 48)]),
            "dre": _dre()}


def _importar(monkeypatch):
    from app.apps.analisesps import folha_analitica as fan, folha_arquivo
    from app.apps.analisesps import folha_analitica_guardada as fag
    linhas = _relatorio()
    # uma falta para o FULANO (000013), no lugar certo do relatório (antes do INSS)
    i = next(k for k, l in enumerate(linhas) if l[7] == "310 INSS")
    linhas.insert(i, _linha(c7="321 Falta", c16="2 dia(s)", c20=0.0))
    lida = fan.interpretar(linhas)
    monkeypatch.setattr(fan, "ler", lambda conteudo: lida)
    folhas = {2: {**FOLHA, "linhas": [{"id_fortes": "000013", "valor": D("1170.50")},
                                      {"id_fortes": "000500", "valor": D("1387.50")}]}}
    monkeypatch.setattr(folha_arquivo, "listar", lambda teto=60: list(folhas.values()))
    monkeypatch.setattr(folha_arquivo, "abrir", lambda i: folhas.get(i))
    fag.importar(b"x", quem="M")


def test_a_conferencia_le_a_analitica_guardada_e_FICA_SALVA(banco_analisesps, monkeypatch):
    from app.apps.analisesps import folha_analitica_guardada as fag
    from app.apps.analisesps import folha_conferencia_ponto as fcp
    from app.apps.ponto.core import conferencia_folha as cf
    _importar(monkeypatch)
    lida = fag.lida(2026, 9, "fim_de_mes")
    fulano = next(p for p in lida.pessoas if p.id_fortes == "000013")
    assert fulano.setor.startswith("001.01") and "064" in [e.codigo for e in fulano.eventos]
    assert fag.lida(2026, 9, "quinzena") is None
    pedidos = []
    monkeypatch.setattr(cf, "gerar_do_fechamento", lambda comp, quem="": pedidos.append(comp) or _gerado())
    assert fcp.guardada(FOLHA) is None
    r = fcp.conferir(FOLHA, [], quem="MARCELO")
    assert pedidos == ["2026-09"]                       # nada enviado: tudo gerado pelo fechamento daquele mês
    por = {(x["parte"], x["id_fortes"]): x for x in r["itens"]}
    assert por[("he_mes:064", "000013")]["situacao"] == "bate"          # 4h48 mandadas, 4h48min na folha
    assert por[("faltas_mes", "000013")]["situacao"] == "folha a mais"  # mandamos 1, ela lançou 2
    g = fcp.guardada(FOLHA)
    assert g["feito_por"] == "MARCELO" and g["feito_em"] and len(g["divergencias"]) == len(r["divergencias"])
    # conferir de novo SUBSTITUI — e o .ps enviado vale no lugar do gerado
    from app.apps.ponto.core import fechamento as fe
    enviado = fe.arquivo_ps([fe.linha_ps("000013", "001", dt.date.today(), 1)] * 2)
    r2 = fcp.conferir(FOLHA, [("faltas_editado.ps", enviado)], quem="ANA")
    assert next(x for x in r2["itens"] if x["parte"] == "faltas_mes")["situacao"] == "bate"
    assert r2["origem"]["Faltas do mês (.ps)"].startswith("arquivo enviado")
    assert fcp.guardada(FOLHA)["feito_por"] == "ANA"
    assert fcp.planilha(fcp.guardada(FOLHA))[:2] == b"PK"


def test_sem_analitica_a_conferencia_DIZ_o_que_falta(banco_analisesps):
    import pytest

    from app.apps.analisesps import folha_conferencia_ponto as fcp
    with pytest.raises(fcp.ErroDaConferencia, match="analítica"):
        fcp.conferir(FOLHA, [])


def test_as_rotas_da_conferencia(app, monkeypatch):
    from app.apps.analisesps import folha_arquivo, folha_conferencia_ponto as fcp
    import app.apps.analisesps.web as web
    monkeypatch.setattr(folha_arquivo, "abrir", lambda i: FOLHA if i == 2 else None)
    monkeypatch.setattr(fcp, "pronto", lambda: True)
    monkeypatch.setattr(web, "_analitica_da_folha", lambda f: {"importado_em": dt.datetime.now()})
    guardado = {}
    monkeypatch.setattr(fcp, "guardada", lambda f: guardado.get("r"))
    mestre = _como_mestre(app)
    # sem conferência guardada, a tela abre e confere sozinha
    html = mestre.get("/analisesps/folha/2/conferencia-ponto").get_data(as_text=True)
    assert "Conferindo" in html and "cpConferir();" in html
    assert mestre.get("/analisesps/folha/9/conferencia-ponto").status_code == 404
    feitos = []

    def conferir(folha, arquivos, quem=""):
        feitos.append([n for n, _ in arquivos])
        guardado["r"] = {"competencia": "09/2026", "pessoas_na_folha": 3, "feito_em": dt.datetime.now(),
                         "feito_por": quem, "origem": {"Faltas do mês (.ps)": "arquivo enviado"}, "ignorados": [],
                         "avisos": [], "fora_da_folha": [{"id_fortes": "000999", "nome": "ZECA",
                                                          "partes": ["Faltas do mês: 2"]}],
                         "resumo": [{"rotulo": "Faltas do mês (.ps × 321)", "enviados": 2, "na_folha": 1,
                                     "batem": 0, "divergem": 1, "mes_inteiro": 0, "fora_da_folha": 1}],
                         "divergencias": [{"rotulo_parte": "Faltas do mês (.ps × 321)", "id_fortes": "000013",
                                           "nome": "FULANO DE TAL", "setor": "001.01", "enviado": "1",
                                           "na_folha": "2", "situacao": "folha a mais", "obs": ""}],
                         "itens": []}
        return guardado["r"]
    monkeypatch.setattr(fcp, "conferir", conferir)
    r = mestre.post("/analisesps/api/folha/2/conferencia-ponto",
                    data={"arquivos": (io.BytesIO(b"07AC"), "faltas.ps")}, content_type="multipart/form-data")
    assert r.get_json() == {"ok": True, "divergencias": 1} and feitos == [["faltas.ps"]]
    # guardada: a tela mostra sem conferir de novo
    html = mestre.get("/analisesps/folha/2/conferencia-ponto").get_data(as_text=True)
    assert "FULANO DE TAL" in html and "ZECA" in html and "cpConferir();" not in html
    assert "Faltas e horas (ponto)" in html
    monkeypatch.setattr(fcp, "planilha", lambda r: b"PKplanilha")
    x = mestre.get("/analisesps/folha/2/conferencia-ponto.xlsx")
    assert x.status_code == 200 and x.data == b"PKplanilha"
    # quem só consulta vê, mas não confere
    consulta = como(app, SENHA_CONSULTA)
    assert consulta.get("/analisesps/folha/2/conferencia-ponto").status_code == 200
    assert consulta.post("/analisesps/api/folha/2/conferencia-ponto").status_code in (302, 403)
