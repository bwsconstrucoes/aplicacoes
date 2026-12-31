# -*- coding: utf-8 -*-
"""
AUDITORIA DE CONCILIAÇÃO — as regras, sem banco (22/12/2026).

A leitura do OFX dos dois jeitos que os bancos da BWS escrevem (conferido nos
arquivos reais: Bradesco sem período e com saldo do dia do download; Sicredi
com período e saldo do fim), a cobertura que não atravessa o buraco entre o
período e os "Últimos lançamentos", e a prova do saldo. Dados INVENTADOS.
"""
import datetime as dt
from decimal import Decimal as D

from app.apps.analisesps import auditoria_conciliacao as aud

HOJE = dt.date.today()


def ofx_bradesco(linhas, conta="50024", baixado_em="20261104", saldo="131674,24"):
    """Como o Bradesco escreve: DTSTART = DTEND = o dia do download, e o saldo
    com DTASOF zerado. `linhas`: (aaaammdd, valor, documento, memo)."""
    corpo = "\n".join(
        f"<STMTTRN>\n<TRNTYPE>{'CREDIT' if not v.startswith('-') else 'DEBIT'}\n"
        f"<DTPOSTED>{d}120000\n<TRNAMT>{v}\n<FITID>N1{i:04X}\n<CHECKNUM>{doc}\n"
        f"<MEMO>{memo}\n</STMTTRN>" for i, (d, v, doc, memo) in enumerate(linhas))
    return (f"OFXHEADER:100\nDATA:OFXSGML\nVERSION:102\nCHARSET:1252\n\n<OFX>\n"
            f"<BANKMSGSRSV1><STMTTRNRS><STMTRS><CURDEF>BRL\n<BANKACCTFROM>\n<BANKID>0237\n"
            f"<ACCTID>{conta}\n<ACCTTYPE>CHECKING\n</BANKACCTFROM>\n<BANKTRANLIST>\n"
            f"<DTSTART>{baixado_em}120000\n<DTEND>{baixado_em}120000\n{corpo}\n"
            f"</BANKTRANLIST>\n<LEDGERBAL>\n<BALAMT>{saldo}\n<DTASOF>00000000\n</LEDGERBAL>\n"
            f"</STMTRS></STMTTRNRS></BANKMSGSRSV1></OFX>\n").encode("cp1252")


def ofx_sicredi(linhas, ini, fim, saldo, conta="22050000000929458"):
    """Como o Sicredi escreve: período de verdade e saldo no fim dele."""
    corpo = "\n".join(
        f"<STMTTRN>\n<TRNTYPE>{'CREDIT' if not v.startswith('-') else 'DEBIT'}</TRNTYPE>\n"
        f"<DTPOSTED>{d}000000[-3:GMT]</DTPOSTED>\n<TRNAMT>{v}</TRNAMT>\n"
        f"<FITID>{doc}</FITID>\n<REFNUM>{doc}</REFNUM>\n<MEMO>{memo}</MEMO>\n</STMTTRN>"
        for d, v, doc, memo in linhas)
    return (f"OFXHEADER:100\nDATA:OFXSGML\nVERSION:102\n\n<OFX>\n<BANKMSGSRSV1>\n"
            f"<STMTTRNRS>\n<STMTRS>\n<CURDEF>BRL</CURDEF>\n<BANKACCTFROM>\n"
            f"<BANKID>748</BANKID>\n<ACCTID>{conta}</ACCTID>\n<ACCTTYPE>CHECKING</ACCTTYPE>\n"
            f"</BANKACCTFROM>\n<BANKTRANLIST>\n<DTSTART>{ini}000000[-3:GMT]</DTSTART>\n"
            f"<DTEND>{fim}000000[-3:GMT]</DTEND>\n{corpo}\n</BANKTRANLIST>\n<LEDGERBAL>\n"
            f"<BALAMT>{saldo}</BALAMT>\n<DTASOF>{fim}000000</DTASOF>\n</LEDGERBAL>\n"
            f"</STMTRS>\n</STMTTRNRS>\n</BANKMSGSRSV1>\n</OFX>\n").encode("utf-8")


def test_BRADESCO_sem_periodo_e_o_saldo_do_download_nao_vale():
    lido = aud.ler_ofx(ofx_bradesco([("20261001", "-600,50", "8646", "PAGTO ELETRON COBRANCA"),
                                     ("20261029", "-0,35", "161026", "TARIFA BANCARIA")]))
    assert not lido["declarado"]
    assert (lido["ini"], lido["fim"]) == (dt.date(2026, 10, 1), dt.date(2026, 10, 29))
    assert lido["saldo"] is None, "DTASOF zerado: é o saldo do dia do download"
    assert any("deduzido" in a for a in lido["avisos"])
    assert lido["linhas"][0]["valor"] == D("-600.50")


def test_SICREDI_traz_periodo_e_saldo_do_fim_que_vira_ancora():
    lido = aud.ler_ofx(ofx_sicredi([("20260203", "-20000.00", "21009246378", "PAGAMENTO PIX")],
                                   "20260201", "20260228", "30280.02"))
    assert lido["declarado"]
    assert (lido["ini"], lido["fim"]) == (dt.date(2026, 2, 1), dt.date(2026, 2, 28))
    assert lido["saldo"] == D("30280.02") and lido["saldo_em"] == dt.date(2026, 2, 28)


def test_arquivo_com_mil_linhas_avisa_que_pode_estar_cortado():
    linhas = [("20261005", "-1,00", str(i), "TARIFA") for i in range(aud.LINHAS_SUSPEITAS)]
    lido = aud.ler_ofx(ofx_bradesco(linhas))
    assert any("pode estar cortado" in a for a in lido["avisos"])


def test_a_chave_casa_o_mesmo_lancamento_vindo_de_arquivos_diferentes():
    """Data + valor + documento; sem documento, o histórico. O FITID nunca."""
    a = aud.chave_da_linha(dt.date(2026, 10, 1), D("-600.50"), "008646", "PAGTO ELETRON  COBRANCA")
    b = aud.chave_da_linha(dt.date(2026, 10, 1), D("-600.5"), "8646", "PAGTO ELETRON COBRANCA 1425")
    assert a == b
    assert aud.chave_da_linha(dt.date(2026, 10, 1), D("-1"), "", "TARIFA X") != \
        aud.chave_da_linha(dt.date(2026, 10, 1), D("-1"), "", "TARIFA Y")


def test_a_cobertura_NAO_atravessa_o_buraco_entre_o_periodo_e_os_ultimos_lancamentos():
    """O caso real do OFX de 12/2021 da 50024: 29 e 30/12, e depois os "Últimos
    lançamentos" de 10 a 12/01 — entre eles faltava um débito que nenhum dos
    dois trechos mostra. Data fixa DE PROPÓSITO: é aquele arquivo."""
    datas = [dt.date(2021, 12, 29), dt.date(2021, 12, 30), dt.date(2022, 1, 10),
             dt.date(2022, 1, 11), dt.date(2022, 1, 12)]
    trechos = aud._trechos(datas, set())
    assert len(trechos) == 2
    assert trechos[0][1] < dt.date(2022, 1, 3) and trechos[1][0] >= dt.date(2022, 1, 8)


def test_a_cobertura_inclui_o_fim_de_semana_colado_nas_pontas():
    sexta = HOJE - dt.timedelta(days=(HOJE.weekday() - 4) % 7 + 7)
    trechos = aud._trechos([sexta - dt.timedelta(days=4), sexta], set())
    assert trechos[0][1] == sexta + dt.timedelta(days=2), "o sábado e o domingo estão cobertos"


def _dias(ini, n):
    return {ini + dt.timedelta(days=k) for k in range(n)}


def test_a_PROVA_parte_da_ancora_vai_para_frente_e_para_tras():
    ini = HOJE - dt.timedelta(days=30)
    coberto = _dias(ini, 10)
    mov = {ini: D("-10"), ini + dt.timedelta(days=5): D("100")}
    prova = aud.provar_saldo(mov, coberto, [{"data": ini + dt.timedelta(days=2),
                                             "saldo": D("990"), "origem": "âncora"}])
    assert prova["saldos"][ini] == D("990")
    assert prova["saldos"][ini - dt.timedelta(days=0)] == D("990")
    assert prova["saldos"][ini + dt.timedelta(days=9)] == D("1090")
    assert not prova["divergencias"]


def test_a_PROVA_acusa_a_ancora_que_nao_bate_e_recomeca_dela():
    ini = HOJE - dt.timedelta(days=30)
    coberto = _dias(ini, 10)
    mov = {ini + dt.timedelta(days=3): D("-50")}
    prova = aud.provar_saldo(mov, coberto, [
        {"data": ini, "saldo": D("1000"), "origem": "a"},
        {"data": ini + dt.timedelta(days=8), "saldo": D("900"), "origem": "b"}])
    (div,) = prova["divergencias"]
    assert div["calculado"] == D("950") and div["informado"] == D("900")
    assert div["diferenca"] == D("-50")
    assert prova["saldos"][ini + dt.timedelta(days=9)] == D("900")


def test_a_PROVA_nao_atravessa_buraco():
    ini = HOJE - dt.timedelta(days=30)
    coberto = _dias(ini, 5) | _dias(ini + dt.timedelta(days=8), 5)
    prova = aud.provar_saldo({}, coberto, [{"data": ini, "saldo": D("10"), "origem": "a"}])
    assert ini + dt.timedelta(days=4) in prova["saldos"]
    assert ini + dt.timedelta(days=9) not in prova["saldos"], "depois do buraco, só com outra âncora"


def test_duas_ancoras_que_batem_provam_o_trecho():
    ini = HOJE - dt.timedelta(days=30)
    prova = aud.provar_saldo({ini + dt.timedelta(days=1): D("5")}, _dias(ini, 5), [
        {"data": ini, "saldo": D("10"), "origem": "a"},
        {"data": ini + dt.timedelta(days=4), "saldo": D("15"), "origem": "b"}])
    assert prova["pontos_por_segmento"][prova["segmento"][ini + dt.timedelta(days=4)]] == 2
    assert len(prova["confirmacoes"]) == 1


def test_os_blocos_do_OMIE_tem_ate_seis_meses_alinhados_a_janeiro_e_julho():
    blocos = aud.blocos(dt.date(2021, 3, 15), dt.date(2022, 8, 10))
    assert blocos == [(dt.date(2021, 3, 15), dt.date(2021, 6, 30)),
                      (dt.date(2021, 7, 1), dt.date(2021, 12, 31)),
                      (dt.date(2022, 1, 1), dt.date(2022, 6, 30)),
                      (dt.date(2022, 7, 1), dt.date(2022, 8, 10))]
    assert all((b - a).days <= 186 for a, b in blocos)


def test_a_conta_do_arquivo_confere_com_ou_sem_digito_e_com_o_prefixo_do_sicredi():
    assert aud.conta_confere({"numero": "50024", "nome": "BD 50024"}, "50024")
    assert aud.conta_confere({"numero": "92945", "nome": "SCI 92945"}, "22050000000929458")
    assert aud.conta_confere({"numero": "50024", "nome": "BD 50024"}, "7011") is False
    assert aud.conta_confere({"numero": "", "nome": "SOMAPAY"}, "123") is None


def test_blocos_de_UM_mes_nao_entram_em_laco(monkeypatch):
    """O bloco é configurável; com um mês, era um laço sem fim (achado no teste)."""
    monkeypatch.setattr(aud, "MESES_POR_BLOCO", 1)
    blocos = aud.blocos(dt.date(2026, 9, 10), dt.date(2026, 11, 5))
    assert blocos == [(dt.date(2026, 9, 10), dt.date(2026, 9, 30)),
                      (dt.date(2026, 10, 1), dt.date(2026, 10, 31)),
                      (dt.date(2026, 11, 1), dt.date(2026, 11, 5))]
