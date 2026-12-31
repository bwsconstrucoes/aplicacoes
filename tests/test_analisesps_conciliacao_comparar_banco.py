# -*- coding: utf-8 -*-
"""CONCILIAÇÃO › BANCO × OMIE, a tela inteira com banco de verdade (18/12/2026).
Dados inventados."""
import datetime as dt
import io

import pytest

from tests.test_analisesps_conciliacao_banco import (  # noqa: F401 — fixtures
    app, banco_acesso, banco_conc, conta_de_teste, ofx)
from tests.test_analisesps_aportes_banco import banco_aportes  # noqa: F401 — fixture
from tests.test_analisesps_conciliacao_comparar import texto_do_omie

pytestmark = pytest.mark.banco


def _pdf(texto: str) -> bytes:
    from fpdf import FPDF
    pdf = FPDF()
    pdf.add_page()
    pdf.set_font("Helvetica", size=8)
    for linha in texto.splitlines():
        pdf.cell(0, 5, linha.replace("ç", "c").replace("ã", "a").replace("í", "i")
                 .replace("ê", "e"), new_x="LMARGIN", new_y="NEXT")
    return bytes(pdf.output())


def _entrar(cliente):
    from tests.test_analisesps_usuarios_banco import SENHA_MESTRE_OPERADOR
    cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})


def test_a_tela_casa_o_PDF_do_OMIE_com_o_extrato_importado(banco_conc, app):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste(numero="12345-6", saldo_inicial="1.000,00",
                              saldo_inicial_em="2026-02-28")
    # Data fixa DE PROPÓSITO: o teste precisa de um sábado (28/02/2026) e da
    # segunda seguinte (02/03), e nada aqui depende de "hoje".
    # Banco: 02/03 (segunda) -150; 03/03 um só de -1.000; 04/03 algo que o OMIE não tem.
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260302", "-150.00", "C1"), ("20260303", "-1000.00", "C2"),
        ("20260304", "-42.00", "C3")], ini="20260301", fim="20260331")), "x.ofx", "T")
    pdf = _pdf(texto_do_omie([
        ("Conciliado", "28/02", "SABADO LTDA SP1000000001 X", "-150,00"),
        ("Nao conciliado", "03/03", "ALFA SP1000000002 X", "-400,00"),
        ("Nao conciliado", "03/03", "BETA SP1000000003 X", "-600,00"),
        ("Conciliado", "05/03", "GAMA SP1000000004 X", "-9,00")],
        de="28/02/2026", ate="31/03/2026"))

    with app.test_client() as cliente:
        _entrar(cliente)
        html = cliente.post("/analisesps/conciliacao/comparar", data={
            "extrato": (io.BytesIO(pdf), "extrato.pdf")},
            content_type="multipart/form-data").get_data(as_text=True)
        assert "conferido pelo saldo" in html
        assert "fim de semana ou feriado" in html          # sábado → segunda
        assert "soma de vários no OMIE" in html            # 1.000 = 400 + 600
        assert "Só no banco" in html and "42,00" in html
        assert "estão \"Conciliado\" no OMIE" in html       # o GAMA
        import re
        chave = re.search(r"chave=([\w-]+)", html).group(1)
        planilha = cliente.get(
            f"/analisesps/conciliacao/comparar?chave={chave}&formato=xlsx")
        assert planilha.status_code == 200
        assert planilha.data[:2] == b"PK"


def test_PDF_de_conta_que_nao_esta_cadastrada_da_frase(banco_conc, app):
    conta_de_teste()
    pdf = _pdf(texto_do_omie([("Conciliado", "02/03", "ALFA SP1000000001 X", "-1,00")],
                             conta="99999-9"))
    with app.test_client() as cliente:
        _entrar(cliente)
        html = cliente.post("/analisesps/conciliacao/comparar", data={
            "extrato": (io.BytesIO(pdf), "e.pdf")},
            content_type="multipart/form-data").get_data(as_text=True)
    assert "Não achei a conta 99999-9" in html


def test_a_tela_do_extrato_tem_os_botoes(banco_conc, app):
    conta_id = conta_de_teste()
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "10.00", "Z1")])), "x.ofx", "T")
    with app.test_client() as cliente:
        _entrar(cliente)
        html = cliente.get(f"/analisesps/conciliacao?conta_id={conta_id}").get_data(as_text=True)
    assert "Comparar com o OMIE" in html and "Exportar Excel" in html


def test_BUSCAR_NO_OMIE_compara_sem_PDF_e_a_resposta_crua_pode_ser_baixada(
        banco_conc, app, monkeypatch):
    """O OMIE de verdade não é alcançável daqui: a chamada é dublada, e o resto
    — leitura, casamento, tela, planilha e a resposta crua — é o de verdade."""
    from app.apps.analisesps import conciliacao, conciliacao_comparar as cc, conciliacao_ofx
    conta_id = conta_de_teste(omie_conta_corrente="4242", saldo_inicial="1.000,00",
                              saldo_inicial_em="2026-02-28")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260303", "-150.00", "C1")], ini="20260301", fim="20260331")), "x.ofx", "T")
    pedidos = []

    def falso(codigo, de, ate, cliente=None):
        pedidos.append((codigo, de, ate))
        return {"resposta": {"nSaldoAnterior": 1000, "nSaldoAtual": 850,
                             "listaMovimentos": [{
                                 "dDataLancamento": "03/03/2026", "nValorDocumento": 150,
                                 "cNatureza": "P", "cSituacao": "Não conciliado",
                                 "cDesCliente": "FORNECEDOR ALFA",
                                 "cNumero": "SP1000000009"}]}}
    monkeypatch.setattr(cc, "buscar_no_omie", falso)
    with app.test_client() as cliente:
        _entrar(cliente)
        html = cliente.post("/analisesps/conciliacao/comparar", data={
            "origem": "omie", "conta_id": str(conta_id),
            "de": "2026-03-01", "ate": "2026-03-31"}).get_data(as_text=True)
        assert pedidos == [(4242, dt.date(2026, 3, 1), dt.date(2026, 3, 31))]
        assert "Direto do OMIE" in html and "conferido pelo saldo" in html
        assert "pode conciliar" in html                     # Não conciliado lá, o banco tem
        import re
        chave = re.search(r"chave=([\w-]+)", html).group(1)
        cru = cliente.get(f"/analisesps/conciliacao/comparar?chave={chave}&formato=json")
        assert cru.status_code == 200 and b"SP1000000009" in cru.data
        planilha = cliente.get(f"/analisesps/conciliacao/comparar?chave={chave}&formato=xlsx")
        assert planilha.data[:2] == b"PK"
    assert len(pedidos) == 1, "baixar a planilha e a resposta não chama o OMIE de novo"


def test_JUROS_DA_BAIXA_vem_da_copia_do_painel_e_o_atrasado_casa(
        banco_conc, banco_aportes, app, monkeypatch):
    """20/12/2026 — *"você precisa somar, senão nunca vai bater."* O OMIE traz
    o título pelo valor original (1.000); o banco debitou 1.030,40. Os juros e a
    multa saem da cópia do OMIE que o painel guarda, com a migração de verdade
    (a 010 troca as colunas de dinheiro para NUMERIC)."""
    from sqlalchemy import text
    from app.apps.analisesps import conciliacao, conciliacao_comparar as cc, conciliacao_ofx
    # Data fixa DE PROPÓSITO: nada aqui depende de "hoje".
    with banco_aportes.connect() as conn:
        conn.execute(text(
            "INSERT INTO painel.movimentos (ncodtitulo, ncodcc, ddtpagamento, "
            "  cliquidado, nvalortitulo, nvalpago, njuros, nmulta, ndesconto) "
            "VALUES (1, 4242, '03/03/2026', 'S', 1000, 1030.40, 10.40, 20, 0), "
            "       (2, 9999, '03/03/2026', 'S', 150, 160, 10, 0, 0)"))
        conn.commit()
    conta_id = conta_de_teste(omie_conta_corrente="4242", saldo_inicial="1.000,00",
                              saldo_inicial_em="2026-02-28")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260303", "-1030.40", "C1"), ("20260303", "-150.00", "C2")],
        ini="20260301", fim="20260331")), "x.ofx", "T")

    def falso(codigo, de, ate, cliente=None):
        return {"resposta": {"nSaldoAnterior": 1000, "nSaldoAtual": -150,
                             "listaMovimentos": [
                                 {"dDataLancamento": "03/03/2026", "nValorDocumento": 1000,
                                  "cNatureza": "P", "cSituacao": "Conciliado",
                                  "cDesCliente": "FORNECEDOR ATRASADO"},
                                 {"dDataLancamento": "03/03/2026", "nValorDocumento": 150,
                                  "cNatureza": "P", "cSituacao": "Conciliado",
                                  "cDesCliente": "FORNECEDOR EM DIA"}]}}
    monkeypatch.setattr(cc, "buscar_no_omie", falso)
    with app.test_client() as cliente:
        _entrar(cliente)
        html = cliente.post("/analisesps/conciliacao/comparar", data={
            "origem": "omie", "conta_id": str(conta_id),
            "de": "2026-03-01", "ate": "2026-03-31"}).get_data(as_text=True)
    assert "Somei juros e multa" in html
    assert "título 1000,00 + juros 10,40 + multa 20,00" in html
    assert "Casou certinho: 2" in html        # o de outra conta não entrou no de 150
