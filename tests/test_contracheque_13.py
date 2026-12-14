# -*- coding: utf-8 -*-
"""O contracheque do 13º nos dois robôs (01/12/2026).

Nenhum teste fala com o Dropbox, o Telegram ou a Z-API: a pasta é uma lista
de nomes, e os envios são anotados numa lista."""
from __future__ import annotations

import datetime as dt
import io
import threading

import fitz
import pytest

from app.apps.chatbot import decimo_terceiro as d13


@pytest.fixture(autouse=True)
def _limpo():
    d13.limpar_cache()
    yield
    d13.limpar_cache()


def _pasta(monkeypatch, nomes, falha=False):
    from app.apps.chatbot import dropbox_client

    def _listar():
        if falha:
            raise RuntimeError("Dropbox fora")
        return list(nomes)
    monkeypatch.setattr(dropbox_client, "listar_nomes", _listar)


def _folha(*cpfs) -> bytes:
    """PDF com dois contracheques por página, como o do mês."""
    doc = fitz.open()
    for i in range(0, len(cpfs), 2):
        pg = doc.new_page(width=595, height=842)
        for j, cpf in enumerate(cpfs[i:i + 2]):
            pg.insert_text((50, 80 + j * 421), f"EMPREGADO 1 FULANO\nCPF {cpf}")
    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# O pedido
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("texto, esperado", [
    ("13/2026", {"ano": 2026, "parcela": None}),
    ("13º 2026", {"ano": 2026, "parcela": None}),
    ("décimo terceiro 2026", {"ano": 2026, "parcela": None}),
    ("Decimo terceiro", {"ano": None, "parcela": None}),
    ("13-1/2026", {"ano": 2026, "parcela": "1"}),
    ("13-2/2026", {"ano": 2026, "parcela": "2"}),
    ("13º 2026 adiantamento", {"ano": 2026, "parcela": "1"}),
    ("13 2026 segunda parcela", {"ano": 2026, "parcela": "2"}),
    ("13/26", {"ano": 2026, "parcela": None}),
])
def test_o_pedido_do_13_nas_formas_que_o_funcionario_escreve(texto, esperado):
    assert d13.parsear(texto) == esperado


@pytest.mark.parametrize("texto", ["11/2026", "12/2026", "01/2026", "12/2013", "novembro 2026",
                                   "contracheque", "1", "2", "13/12/2026"])
def test_pedido_de_mes_nao_vira_13(texto):
    assert d13.parsear(texto) is None


def test_o_parser_do_mes_continua_igual():
    from app.apps.chatbot import paystub
    assert paystub.parsear_competencia("11/2026") == (2026, 11)
    assert paystub.parsear_competencia("13/2026") is None


def test_a_resposta_da_parcela():
    assert d13.parsear_parcela("1") == d13.parsear_parcela("1ª parcela") == "1"
    assert d13.parsear_parcela("adiantamento") == "1"
    assert d13.parsear_parcela("2") == d13.parsear_parcela("segunda") == "2"
    assert d13.parsear_parcela("3") is None


# ---------------------------------------------------------------------------
# O que existe na pasta
# ---------------------------------------------------------------------------
def test_parcela_unica(monkeypatch):
    _pasta(monkeypatch, ["2026.11", "2026.13"])
    assert d13.opcoes_do_ano(2026) == {"unica": "2026.13"}


def test_duas_parcelas_separadas(monkeypatch):
    _pasta(monkeypatch, ["2026.13-1", "2026.13-2"])
    assert d13.opcoes_do_ano(2026) == {"1": "2026.13-1", "2": "2026.13-2"}


def test_so_o_adiantamento_ainda(monkeypatch):
    _pasta(monkeypatch, ["2026.13-1"])
    assert d13.opcoes_do_ano(2026) == {"1": "2026.13-1"}


def test_13_pdf_ao_lado_do_adiantamento_vale_como_2a_parcela(monkeypatch):
    _pasta(monkeypatch, ["2026.13-1", "2026.13"])
    assert d13.opcoes_do_ano(2026) == {"1": "2026.13-1", "2": "2026.13"}


def test_a_lista_da_pasta_e_guardada_por_5_minutos(monkeypatch):
    chamadas = []
    from app.apps.chatbot import dropbox_client
    monkeypatch.setattr(dropbox_client, "listar_nomes", lambda: chamadas.append(1) or ["2026.13"])
    d13.opcoes_do_ano(2026)
    d13.opcoes_do_ano(2026)
    d13.linhas_do_menu(dt.date(2026, 12, 1))
    assert len(chamadas) == 1


# ---------------------------------------------------------------------------
# O menu: só oferece o que existe, e só na época
# ---------------------------------------------------------------------------
def test_o_menu_mostra_o_13_so_quando_o_arquivo_existe(monkeypatch):
    _pasta(monkeypatch, ["2026.11"])
    assert d13.linhas_do_menu(dt.date(2026, 12, 1)) == ""
    d13.limpar_cache()
    _pasta(monkeypatch, ["2026.11", "2026.13-1"])
    assert d13.linhas_do_menu(dt.date(2026, 12, 1)) == "• `13/2026` — 13º salário\n"


def test_em_janeiro_o_menu_mostra_o_do_ano_passado(monkeypatch):
    _pasta(monkeypatch, ["2026.13"])
    assert d13.linhas_do_menu(dt.date(2027, 1, 10)) == "• `13/2026` — 13º salário\n"


def test_fora_da_epoca_o_menu_nem_consulta_a_pasta(monkeypatch):
    _pasta(monkeypatch, [], falha=True)        # se consultasse, levantaria
    assert d13.linhas_do_menu(dt.date(2026, 6, 1)) == ""


def test_pasta_fora_do_ar_o_menu_some_a_linha_sem_cair(monkeypatch):
    _pasta(monkeypatch, [], falha=True)
    assert d13.linhas_do_menu(dt.date(2026, 12, 1)) == ""


# ---------------------------------------------------------------------------
# A decisão
# ---------------------------------------------------------------------------
HOJE = dt.date(2026, 12, 1)


def test_ainda_nao_disponivel_na_frase_dele(monkeypatch):
    _pasta(monkeypatch, ["2026.11"])
    r = d13.resolver({"ano": 2026, "parcela": None}, HOJE)
    assert r["acao"] == "responder"
    assert "O contracheque do 13º de 2026 ainda não está disponível." in r["texto"]


def test_com_duas_parcelas_pergunta_qual(monkeypatch):
    _pasta(monkeypatch, ["2026.13-1", "2026.13-2"])
    r = d13.resolver({"ano": 2026, "parcela": None}, HOJE)
    assert r["acao"] == "perguntar" and "1ª parcela (adiantamento)" in r["texto"] and "2ª parcela" in r["texto"]


def test_parcela_pedida_e_entregue_direto(monkeypatch):
    _pasta(monkeypatch, ["2026.13-1", "2026.13-2"])
    r = d13.resolver({"ano": 2026, "parcela": "2"}, HOJE)
    assert (r["acao"], r["arquivo"]) == ("entregar", "2026.13-2")


def test_2a_parcela_que_ainda_nao_saiu(monkeypatch):
    _pasta(monkeypatch, ["2026.13-1"])
    r = d13.resolver({"ano": 2026, "parcela": "2"}, HOJE)
    assert r["acao"] == "responder" and "2ª parcela do 13º de 2026 ainda não está disponível" in r["texto"]


def test_uma_so_opcao_entrega_sem_perguntar(monkeypatch):
    _pasta(monkeypatch, ["2026.13"])
    r = d13.resolver({"ano": None, "parcela": None}, HOJE)
    assert (r["acao"], r["ano"], r["parcela"], r["arquivo"]) == ("entregar", 2026, "unica", "2026.13")


def test_pasta_fora_do_ar_nao_diz_que_nao_existe(monkeypatch):
    _pasta(monkeypatch, [], falha=True)
    r = d13.resolver({"ano": 2026, "parcela": None}, HOJE)
    assert r["acao"] == "responder" and "Não consegui consultar" in r["texto"]


# ---------------------------------------------------------------------------
# Os textos: "13º salário 2026", nunca "13/2026"
# ---------------------------------------------------------------------------
def test_nome_do_arquivo_e_legenda_dizem_13_salario():
    assert d13.nome_do_arquivo(2026, "unica", "ANA LIMA") == "Contracheque_13º_salário_2026_ANA_LIMA.pdf"
    assert d13.nome_do_arquivo(2026, "1", "ANA LIMA") == "Contracheque_13º_salário_2026_1ª_parcela_ANA_LIMA.pdf"
    assert d13.legenda(2026, "unica", "ANA LIMA") == "📄 Contracheque 13º salário 2026 — Ana Lima"
    assert d13.legenda(2026, "2", "ANA LIMA") == "📄 Contracheque 13º salário 2026 — 2ª parcela — Ana Lima"
    for t in (d13.nome_do_arquivo(2026, "unica", "X"), d13.legenda(2026, "1", "X"), d13.aguarde(2026, None)):
        assert "13/2026" not in t


def test_o_recorte_acha_o_cpf_na_folha_de_duas_por_pagina(monkeypatch):
    from app.apps.chatbot import dropbox_client
    monkeypatch.setattr(dropbox_client, "baixar_arquivo",
                        lambda nome: _folha("111.111.111-11", "222.222.222-22") if nome == "2026.13" else None)
    recorte, motivo = d13.recortar("2026.13", "22222222222")
    assert recorte.startswith(b"%PDF") and motivo == ""
    assert fitz.open(stream=recorte, filetype="pdf")[0].rect.height == pytest.approx(421)
    assert d13.recortar("2026.13", "99999999999") == (None, "sem_cpf")
    assert d13.recortar("2026.13-1", "22222222222") == (None, "sem_arquivo")


# ---------------------------------------------------------------------------
# Os robôs
# ---------------------------------------------------------------------------
class _ThreadNaHora:
    """Roda o alvo na hora, para o teste ver o resultado."""
    def __init__(self, target, args=(), daemon=None, **kw):
        self.target, self.args = target, args

    def start(self):
        self.target(*self.args)


@pytest.fixture
def tg(monkeypatch):
    from app.apps.telegram import telegram_bot as tb
    from app.apps.chatbot import session, dropbox_client
    enviados, arquivos = [], []
    monkeypatch.setattr(tb, "_tg_enviar", lambda chat, texto, **kw: enviados.append(texto) or True)
    monkeypatch.setattr(tb, "_tg_enviar_arquivo",
                        lambda chat, tipo, **kw: arquivos.append(kw) or (True, "ok"))
    monkeypatch.setattr(tb.threading, "Thread", _ThreadNaHora)
    monkeypatch.setattr(dropbox_client, "baixar_arquivo",
                        lambda nome: _folha("111.111.111-11", "222.222.222-22"))
    session.destruir_session("77")
    session.criar_session("77", "AGUARDANDO_COMPETENCIA",
                          {"colaborador": {"cpf": "22222222222", "nome": "BIA ROCHA"}})
    yield tb, enviados, arquivos
    session.destruir_session("77")


def test_telegram_entrega_o_13(monkeypatch, tg):
    tb, enviados, arquivos = tg
    _pasta(monkeypatch, ["2026.13"])
    assert tb._assistente_processar_texto(77, "13º 2026", "Bia") is True
    assert "13º salário 2026" in enviados[0]
    assert arquivos[0]["nome_arquivo"] == "Contracheque_13º_salário_2026_BIA_ROCHA.pdf"
    assert arquivos[0]["legenda"] == "📄 Contracheque 13º salário 2026 — Bia Rocha"
    assert enviados[-1].startswith("✅ Contracheque enviado!")


def test_telegram_pergunta_a_parcela_e_entrega_a_escolhida(monkeypatch, tg):
    tb, enviados, arquivos = tg
    _pasta(monkeypatch, ["2026.13-1", "2026.13-2"])
    tb._assistente_processar_texto(77, "13/2026", "Bia")
    assert "Qual você quer?" in enviados[-1] and not arquivos
    tb._assistente_processar_texto(77, "3", "Bia")              # resposta que não serve: pergunta de novo
    assert "Qual você quer?" in enviados[-1] and not arquivos
    tb._assistente_processar_texto(77, "1", "Bia")
    assert arquivos[0]["legenda"] == "📄 Contracheque 13º salário 2026 — 1ª parcela (adiantamento) — Bia Rocha"


def test_telegram_13_que_nao_esta_na_pasta(monkeypatch, tg):
    tb, enviados, arquivos = tg
    _pasta(monkeypatch, ["2026.11"])
    tb._assistente_processar_texto(77, "décimo terceiro 2026", "Bia")
    assert enviados[-1] == "ℹ️ O contracheque do 13º de 2026 ainda não está disponível." and not arquivos


def test_telegram_o_mes_segue_o_caminho_de_sempre(monkeypatch, tg):
    tb, enviados, arquivos = tg
    from app.apps.chatbot import dropbox_client
    pedidos = []
    monkeypatch.setattr(dropbox_client, "baixar_pdf", lambda ano, mes: pedidos.append((ano, mes)) or None)
    _pasta(monkeypatch, [], falha=True)                          # o mês nem consulta a pasta
    tb._assistente_processar_texto(77, "11/2026", "Bia")
    assert pedidos == [(2026, 11)] and "*11/2026*" in enviados[0]


def test_telegram_menu_do_mes_igual_quando_nao_ha_13(monkeypatch, tg):
    tb, enviados, _ = tg
    _pasta(monkeypatch, ["2026.11"])
    tb._assist_prompt_competencia(77)
    assert "13º" not in enviados[-1]
    assert "mês anterior\n\nDigite no formato *MM/AAAA*:" in enviados[-1]


@pytest.fixture
def wa(monkeypatch):
    from app.apps.chatbot import core, session, zapi_sender, dropbox_client
    from app.apps.chatbot.intents import contracheque
    textos, docs = [], []
    monkeypatch.setattr(zapi_sender, "enviar_texto", lambda tel, t: textos.append(t) or {"ok": True})
    monkeypatch.setattr(zapi_sender, "enviar_documento_bytes",
                        lambda tel, b, nome, cap: docs.append((nome, cap)) or {"ok": True})
    monkeypatch.setattr(core.threading, "Thread", _ThreadNaHora)
    monkeypatch.setattr(dropbox_client, "baixar_arquivo",
                        lambda nome: _folha("111.111.111-11", "222.222.222-22"))
    tel = "5585999990002"
    session.destruir_session(tel)
    session.criar_session(tel, "AGUARDANDO_COMPETENCIA",
                          {"colaborador": {"cpf": "22222222222", "nome": "BIA ROCHA"}})
    yield core, tel, textos, docs
    session.destruir_session(tel)


def test_whatsapp_pergunta_a_parcela_e_entrega(monkeypatch, wa):
    core, tel, textos, docs = wa
    _pasta(monkeypatch, ["2026.13-1", "2026.13-2"])
    core.processar_mensagem(tel, "13º 2026")
    assert "Qual você quer?" in textos[-1]
    core.processar_mensagem(tel, "2")
    assert docs == [("Contracheque_13º_salário_2026_2ª_parcela_BIA_ROCHA.pdf",
                     "📄 Contracheque 13º salário 2026 — 2ª parcela — Bia Rocha")]


def test_whatsapp_13_que_nao_esta_na_pasta(monkeypatch, wa):
    core, tel, textos, docs = wa
    _pasta(monkeypatch, [])
    core.processar_mensagem(tel, "13/2026")
    assert textos[-1] == "ℹ️ O contracheque do 13º de 2026 ainda não está disponível." and not docs


def test_whatsapp_menu_mostra_o_13_quando_existe(monkeypatch, wa):
    from app.apps.chatbot.intents import contracheque
    core, tel, textos, _ = wa
    _pasta(monkeypatch, ["2026.13"])
    monkeypatch.setattr(d13.dt, "date", type("D", (dt.date,), {"today": staticmethod(lambda: dt.date(2026, 12, 1))}))
    contracheque.solicitar_competencia(tel)
    assert "• `13/2026` — 13º salário\n" in textos[-1]
