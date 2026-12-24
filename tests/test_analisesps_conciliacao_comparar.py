# -*- coding: utf-8 -*-
"""
CONCILIAÇÃO › BANCO × OMIE — 18/12/2026.

O dono: *"uma tela que compare um ao lado do outro pra casar as informações
(…) o sistema precisa identificar sozinho e casar os lançamentos"* — inclusive
um no banco que é a soma de dois ou três no OMIE no mesmo dia, e o pagamento
que no OMIE está no fim de semana e no banco cai na segunda.

Dados INVENTADOS, no formato do PDF que o OMIE gera ("Extrato de …").
"""
import datetime as dt
from decimal import Decimal as D

from app.apps.analisesps import conciliacao_comparar as cc

HOJE = dt.date.today()


def texto_do_omie(linhas, saldo_anterior="1.000,00", de="01/03/2026",
                  ate="31/03/2026", conta="12345-6"):
    """Monta o texto do PDF do OMIE. `linhas`: (situação, dd/mm, texto, valor)
    — o saldo de cada linha é calculado aqui, como o OMIE faz."""
    saldo = cc.numero_br(saldo_anterior)
    corpo = []
    for situacao, data, texto, valor in linhas:
        saldo += cc.numero_br(valor)
        corpo.append(f"{situacao} {data} {texto} {valor} {_br(saldo)}")
    return "\n".join([
        "Extrato de Banco Teste", "Conta Corrente",
        f"Agência: 0001 / Conta: {conta}",
        f"Período de {de} até {ate} (Página 1/1)",
        "Situação Data Cliente ou Fornecedor Documento Categoria Valor Saldo",
        f"28/02 SALDO ANTERIOR {saldo_anterior}", *corpo,
        "Gerado em 31/03/2026 às 10:00:00 por Teste", "Página 1 de 1"])


def _br(valor: D) -> str:
    inteiro, centavos = f"{abs(valor):.2f}".split(".")
    grupos = f"{int(inteiro):,}".replace(",", ".")
    return ("-" if valor < 0 else "") + f"{grupos},{centavos}"


# ---------------------------------------------------------------------------
# Ler o extrato
# ---------------------------------------------------------------------------
def test_le_cabecalho_linhas_e_separa_cliente_documento_e_categoria():
    lido = cc.ler_texto(texto_do_omie([
        ("Conciliado", "02/03", "FORNECEDOR ALFA SP1000000001 Material Elétrico", "-150,00"),
        ("Não conciliado", "03/03", "Cliente Beta Estorno de Pagamento", "20,00"),
    ]))
    assert lido["banco"] == "Banco Teste" and lido["conta"] == "12345-6"
    assert lido["de"] == dt.date(2026, 3, 1) and lido["ate"] == dt.date(2026, 3, 31)
    assert lido["saldo_anterior"] == D("1000.00") and lido["saldo_final"] == D("870.00")
    assert lido["confere"] and not lido["avisos"]
    a, b = lido["linhas"]
    assert (a["cliente"], a["documento"], a["categoria"]) == (
        "FORNECEDOR ALFA", "SP1000000001", "Material Elétrico")
    assert a["valor"] == D("-150.00") and a["data"] == dt.date(2026, 3, 2)
    assert b["situacao"] == "Não conciliado" and b["documento"] == ""


def test_o_DOCUMENTO_grudado_no_nome_ainda_e_achado():
    """No PDF real o nome comprido encosta no número: "…PVC LTDASP148…"."""
    lido = cc.ler_texto(texto_do_omie([
        ("Conciliado", "02/03", "INDUSTRIA DE PERFIS LTDASP1000000002 Serviços", "-10,00")]))
    assert lido["linhas"][0]["documento"] == "SP1000000002"
    assert lido["linhas"][0]["cliente"] == "INDUSTRIA DE PERFIS LTDA"


def test_linha_PERDIDA_pelo_leitor_aparece_como_saldo_que_nao_fecha():
    """Sem esta conferência, uma linha que o leitor perdeu viraria "falta no
    OMIE" sem ninguém desconfiar do leitor."""
    texto = texto_do_omie([
        ("Conciliado", "02/03", "ALFA SP1000000001 X", "-100,00"),
        ("Conciliado", "03/03", "BETA SP1000000002 X", "-50,00"),
        ("Conciliado", "04/03", "GAMA SP1000000003 X", "-25,00")])
    sem_a_do_meio = "\n".join(l for l in texto.splitlines() if "BETA" not in l)
    lido = cc.ler_texto(sem_a_do_meio)
    assert not lido["confere"]
    assert "04/03" in lido["avisos"][0] and "não consegui ler" in lido["avisos"][0]


def test_extrato_que_vira_o_ano_poe_cada_data_no_ano_certo():
    lido = cc.ler_texto(texto_do_omie([
        ("Conciliado", "30/12", "ALFA SP1000000001 X", "-1,00"),
        ("Conciliado", "02/01", "BETA SP1000000002 X", "-1,00")],
        de="20/12/2026", ate="10/01/2027"))
    assert [l["data"] for l in lido["linhas"]] == [dt.date(2026, 12, 30),
                                                   dt.date(2027, 1, 2)]


def test_arquivo_que_nao_e_extrato_do_omie_da_frase_e_nao_erro_cru():
    import pytest
    with pytest.raises(cc.ErroDoExtrato, match="período"):
        cc.ler_texto("uma nota fiscal qualquer\ncom texto")
    with pytest.raises(cc.ErroDoExtrato, match="não é um PDF"):
        cc.ler_pdf(b"isto nao e pdf")


def test_le_o_PDF_de_verdade():
    """O caminho inteiro: um PDF desenhado no formato do OMIE."""
    from fpdf import FPDF
    pdf = FPDF()
    pdf.add_page()
    pdf.set_font("Helvetica", size=8)
    for linha in texto_do_omie([
            ("Conciliado", "02/03", "FORNECEDOR ALFA SP1000000001 Material", "-150,00"),
            ("Nao conciliado", "05/03", "FORNECEDOR BETA SP1000000002 Ferramentas", "-1.234,56")
    ]).splitlines():
        pdf.cell(0, 5, linha.replace("ê", "e").replace("í", "i").replace("ç", "c")
                 .replace("ã", "a"), new_x="LMARGIN", new_y="NEXT")
    lido = cc.ler_pdf(bytes(pdf.output()))
    assert len(lido["linhas"]) == 2 and lido["confere"]
    assert lido["linhas"][1]["valor"] == D("-1234.56")


# ---------------------------------------------------------------------------
# Casar
# ---------------------------------------------------------------------------
def b(id_, data, valor, descricao="PIX ENVIADO"):
    return {"id": id_, "data": data, "valor": D(valor), "descricao": descricao,
            "documento": "", "conciliado": False}


def o(data, valor, cliente="FORNECEDOR", situacao="Conciliado"):
    return {"seq": 0, "data": data, "valor": D(valor), "cliente": cliente,
            "documento": "", "categoria": "", "texto": cliente, "situacao": situacao}


def _segunda():
    """Uma segunda-feira daqui a algumas semanas (o tipo de dia importa: o
    teste precisa de fim de semana logo antes)."""
    d = HOJE + dt.timedelta(days=21)
    return d + dt.timedelta(days=(7 - d.weekday()) % 7)


def _por_tipo(resultado):
    saida = {}
    for g in resultado["grupos"]:
        saida.setdefault(g["tipo"], []).append(g)
    return saida


def test_mesmo_dia_e_valor_casa_e_o_nome_desempata():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-100.00", "PIX ENVIADO JOSE DA SILVA"),
                  b(2, seg, "-100.00", "PIX ENVIADO MARIA SOUZA")],
                 [o(seg, "-100.00", "MARIA SOUZA"), o(seg, "-100.00", "JOSE DA SILVA")])
    iguais = _por_tipo(r)["igual"]
    assert len(iguais) == 2
    for g in iguais:
        assert g["omie"][0]["cliente"].split()[0] in g["banco"][0]["descricao"]


def test_SABADO_no_OMIE_e_SEGUNDA_no_banco_casa_como_fim_de_semana():
    seg = _segunda()
    sab = seg - dt.timedelta(days=2)
    r = cc.casar([b(1, seg, "-500.00")], [o(sab, "-500.00")])
    (g,) = r["grupos"]
    assert g["tipo"] == "dia_util" and g["dias"] == 2


def test_FERIADO_tambem_empurra_para_o_dia_util_seguinte():
    seg = _segunda()
    ter = seg + dt.timedelta(days=1)
    r = cc.casar([b(1, ter, "-80.00")], [o(seg, "-80.00")], feriados={seg})
    assert r["grupos"][0]["tipo"] == "dia_util"


def test_sexta_no_OMIE_e_segunda_no_banco_casa_mas_com_data_diferente():
    seg = _segunda()
    sex = seg - dt.timedelta(days=3)
    r = cc.casar([b(1, seg, "-70.00")], [o(sex, "-70.00")])
    assert r["grupos"][0]["tipo"] == "data_diferente" and r["grupos"][0]["dias"] == 3


def test_UM_no_banco_que_e_a_SOMA_de_TRES_no_OMIE_no_mesmo_dia():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-1000.00")],
                 [o(seg, "-200.00"), o(seg, "-300.00"), o(seg, "-500.00"),
                  o(seg, "-999.00")])
    t = _por_tipo(r)
    (g,) = t["soma_omie"]
    assert sorted(x["valor"] for x in g["omie"]) == [D("-500.00"), D("-300.00"),
                                                     D("-200.00")]
    assert len(t["so_omie"]) == 1 and t["so_omie"][0]["omie"][0]["valor"] == D("-999.00")


def test_UM_no_OMIE_que_e_a_SOMA_de_dois_no_banco():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-400.00"), b(2, seg, "-600.00")], [o(seg, "-1000.00")])
    assert r["grupos"][0]["tipo"] == "soma_banco"
    assert len(r["grupos"][0]["banco"]) == 2


def test_a_soma_nao_mistura_entrada_com_saida():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-100.00")], [o(seg, "-150.00"), o(seg, "50.00")])
    assert "soma_omie" not in _por_tipo(r)


def test_VALOR_um_pouco_diferente_no_mesmo_dia_e_sugestao_com_a_diferenca():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-1484.11")], [o(seg, "-1484.12")])
    (g,) = r["grupos"]
    assert g["tipo"] == "valor_diferente" and g["diferenca"] == D("0.01")


def test_o_que_sobra_vira_so_no_banco_e_so_no_OMIE():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-10.00")], [o(seg + dt.timedelta(days=10), "-99.00")])
    t = _por_tipo(r)
    assert len(t["so_banco"]) == 1 and len(t["so_omie"]) == 1
    assert r["resumo"]["so_banco"]["banco"] == D("-10.00")
    assert r["resumo"]["so_omie"]["omie"] == D("-99.00")


def test_linha_do_banco_FORA_do_periodo_so_serve_para_casar():
    """O sábado do dia 31 cai na segunda do mês seguinte — essa linha do banco
    precisa estar à mão. Sobrando, não é cobrada como 'falta no OMIE'."""
    seg = _segunda()
    r = cc.casar([b(1, seg + dt.timedelta(days=7), "-5.00")], [], de=seg, ate=seg)
    assert r["grupos"] == []


def test_o_alarme_CONCILIADO_no_OMIE_sem_nada_no_banco():
    seg = _segunda()
    r = cc.casar([], [o(seg, "-5.00", situacao="Conciliado")])
    assert r["resumo"]["omie_conciliado_sem_banco"] == 1


def test_NAO_CONCILIADO_no_OMIE_que_o_banco_tem_pode_ser_conciliado_la():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-5.00")], [o(seg, "-5.00", situacao="Não conciliado")])
    assert r["grupos"][0]["omie_pendente"] and r["resumo"]["omie_pendentes"] == 1


def test_o_que_precisa_de_olho_vem_antes_do_que_casou():
    seg = _segunda()
    r = cc.casar([b(1, seg, "-1.00"), b(2, seg, "-7.00")], [o(seg, "-1.00")])
    assert [g["tipo"] for g in r["grupos"]] == ["so_banco", "igual"]


# ---------------------------------------------------------------------------
# Qual conta, e a planilha
# ---------------------------------------------------------------------------
def test_a_conta_do_PDF_e_achada_com_ou_sem_o_digito():
    contas = [(1, {"929458"}), (2, {"70114"})]
    assert cc.conta_que_casa("92945-8", contas) == 1
    assert cc.conta_que_casa("92945-8", [(1, {"92945"})]) == 1
    assert cc.conta_que_casa("7011-4", contas) == 2
    assert cc.conta_que_casa("55555-5", contas) is None


def test_a_planilha_da_comparacao_abre():
    import io
    from openpyxl import load_workbook
    seg = _segunda()
    extrato = {"de": seg, "ate": seg, "saldo_final": D("1.00")}
    r = cc.casar([b(1, seg, "-1.00")], [o(seg, "-1.00")])
    aba = load_workbook(io.BytesIO(cc.xlsx({"nome": "Conta X"}, extrato, r,
                                           {"banco_final": D("1.00")}))).active
    assert aba["A1"].value == "Banco × OMIE — Conta X"
    assert aba["A6"].value == cc.TIPOS["igual"]


def test_a_comparacao_guardada_volta_pela_chave():
    chave = cc.guardar(7, {"linhas": []})
    assert cc.recuperar(chave) == (7, {"linhas": []})
    assert cc.recuperar("nao-existe") is None


# ---------------------------------------------------------------------------
# Direto do OMIE (ListarExtrato) — o formato NÃO foi conferido contra o OMIE
# real; estes testes prendem as duas armadilhas relatadas por quem usa a mesma
# consulta e, sobretudo, a conferência pelo saldo que protege do resto.
# ---------------------------------------------------------------------------
DE, ATE = dt.date(2026, 3, 1), dt.date(2026, 3, 31)


def mov(data, valor, natureza="P", situacao="Conciliado", cliente="FORNECEDOR",
        numero="SP1000000001"):
    return {"dDataLancamento": data, "nValorDocumento": valor, "cNatureza": natureza,
            "cSituacao": situacao, "cDesCliente": cliente, "cNumero": numero,
            "cDesCategoria": "Material"}


def test_OMIE_valor_SEM_SINAL_e_a_natureza_que_diz_se_saiu():
    resposta = {"nSaldoAnterior": 1000, "nSaldoAtual": 870,
                "listaMovimentos": [mov("02/03/2026", 150.0, "P"),
                                    mov("03/03/2026", 20.0, "R")]}
    lido = cc.ler_resposta_do_omie(resposta, DE, ATE)
    assert [l["valor"] for l in lido["linhas"]] == [D("-150.00"), D("20.00")]
    assert lido["confere"] and lido["saldo_final"] == D("870.00")
    assert lido["linhas"][0]["documento"] == "SP1000000001"


def test_OMIE_valor_JA_COM_SINAL_tambem_fecha():
    resposta = {"nSaldoAnterior": "1.000,00", "nSaldoAtual": "870,00",
                "listaMovimentos": [mov("02/03/2026", -150.0, "P"),
                                    mov("03/03/2026", 20.0, "R")]}
    lido = cc.ler_resposta_do_omie(resposta, DE, ATE)
    assert lido["confere"] and lido["linhas"][0]["valor"] == D("-150.00")


def test_OMIE_a_LINHA_DE_SALDO_do_dia_no_meio_nao_e_lancamento():
    resposta = {"nSaldoAnterior": 1000, "nSaldoAtual": 850,
                "listaMovimentos": [mov("02/03/2026", 150.0),
                                    {"dDataLancamento": "02/03/2026",
                                     "nValorDocumento": 0, "cDesCliente": "SALDO",
                                     "nSaldo": 850}]}
    lido = cc.ler_resposta_do_omie(resposta, DE, ATE)
    assert len(lido["linhas"]) == 1 and lido["confere"]


def test_OMIE_previsao_fica_de_fora():
    resposta = {"nSaldoAnterior": 1000, "nSaldoAtual": 900,
                "listaMovimentos": [mov("02/03/2026", 100.0),
                                    mov("30/03/2026", 55.0, situacao="Previsto")]}
    lido = cc.ler_resposta_do_omie(resposta, DE, ATE)
    assert len(lido["linhas"]) == 1 and lido["confere"]


def test_OMIE_saldo_que_NAO_FECHA_avisa_e_manda_baixar_a_resposta():
    resposta = {"nSaldoAnterior": 1000, "nSaldoAtual": 500,
                "listaMovimentos": [mov("02/03/2026", 150.0)]}
    lido = cc.ler_resposta_do_omie(resposta, DE, ATE)
    assert not lido["confere"]
    assert "não fechou" in lido["avisos"][0] and "baixe a resposta" in lido["avisos"][0]


def test_OMIE_sem_os_saldos_avisa_que_nao_deu_para_conferir():
    lido = cc.ler_resposta_do_omie({"listaMovimentos": [mov("02/03/2026", 1.0)]}, DE, ATE)
    assert not lido["confere"] and "não deu para conferir" in lido["avisos"][0]


def test_buscar_no_OMIE_pede_o_periodo_certo_e_recusa_o_que_nao_da():
    import pytest

    class Falso:
        pedido = None

        def extrato(self, conta, de, ate):
            Falso.pedido = (conta, de, ate)
            return {"nSaldoAnterior": 0, "nSaldoAtual": 0, "listaMovimentos": []}

    cc.buscar_no_omie("555", DE, ATE, cliente=Falso())
    assert Falso.pedido == (555, "01/03/2026", "31/03/2026")
    with pytest.raises(cc.ErroDoExtrato, match="código da conta corrente"):
        cc.buscar_no_omie(None, DE, ATE, cliente=Falso())
    with pytest.raises(cc.ErroDoExtrato, match="seis meses"):
        cc.buscar_no_omie("555", DE, DE + dt.timedelta(days=400), cliente=Falso())


# ---------------------------------------------------------------------------
# Juros, multa e desconto da baixa (20/12/2026). O dono: *"você precisa somar,
# senão nunca vai bater."* O OMIE traz o título pelo valor original; o banco
# debita o pago.
# ---------------------------------------------------------------------------
def baixa(data, titulo, juros="0", multa="0", desconto="0", pago=None):
    total = D(titulo) + D(juros) + D(multa) - D(desconto)
    return {"codigo": 1, "data": data, "titulo": D(titulo),
            "pago": D(pago) if pago else total, "juros": D(juros),
            "multa": D(multa), "desconto": D(desconto)}


def test_JUROS_E_MULTA_sao_somados_e_o_boleto_atrasado_casa_igual():
    seg = _segunda()
    omie = [o(seg, "-1000.00", "FORNECEDOR ATRASADO")]
    resumo = cc.somar_acrescimos(omie, [baixa(seg, "1000.00", juros="10.40",
                                              multa="20.00")])
    assert resumo == {"linhas": 1, "total": D("30.40")}
    assert omie[0]["valor"] == D("-1030.40")
    assert omie[0]["valor_titulo"] == D("-1000.00")
    assert omie[0]["detalhe_acrescimo"] == "título 1000,00 + juros 10,40 + multa 20,00"
    r = cc.casar([b(1, seg, "-1030.40")], omie)
    assert [g["tipo"] for g in r["grupos"]] == ["igual"]


def test_DESCONTO_e_tirado():
    seg = _segunda()
    omie = [o(seg, "-500.00")]
    cc.somar_acrescimos(omie, [baixa(seg, "500.00", desconto="25.00")])
    assert omie[0]["valor"] == D("-475.00")
    assert "− desconto 25,00" in omie[0]["detalhe_acrescimo"]


def test_RECEBIMENTO_com_juros_tambem_soma_e_fica_positivo():
    seg = _segunda()
    omie = [o(seg, "800.00")]
    cc.somar_acrescimos(omie, [baixa(seg, "800.00", juros="8.00")])
    assert omie[0]["valor"] == D("808.00")


def test_NAO_SOMA_DUAS_VEZES_quando_o_OMIE_ja_trouxe_o_valor_pago():
    """Se a linha já vem com o valor pago, ela não bate com o valor do título —
    e fica como veio."""
    seg = _segunda()
    omie = [o(seg, "-1030.40")]
    resumo = cc.somar_acrescimos(omie, [baixa(seg, "1000.00", juros="30.40")])
    assert resumo["linhas"] == 0 and omie[0]["valor"] == D("-1030.40")


def test_so_mexe_na_linha_do_MESMO_DIA_e_uma_baixa_numa_linha_so():
    seg = _segunda()
    ter = seg + dt.timedelta(days=1)
    omie = [o(ter, "-200.00"), o(seg, "-200.00"), o(seg, "-200.00")]
    resumo = cc.somar_acrescimos(omie, [baixa(seg, "200.00", juros="2.00")])
    assert resumo["linhas"] == 1
    assert [l["valor"] for l in omie] == [D("-200.00"), D("-202.00"), D("-200.00")]


def test_as_baixas_sao_lidas_da_copia_do_painel_pelo_dia_e_pela_conta():
    pedidos = []

    def falso(sql, params):
        pedidos.append((sql, params))
        return [(77, "03/03/2026", 1000.0, 1030.4, 10.4, 20.0, 0.0)]
    lidas = cc.acrescimos_das_baixas("4242", dt.date(2026, 3, 2),
                                     dt.date(2026, 3, 4), consultar=falso)
    sql, params = pedidos[0]
    assert "painel.movimentos" in sql and "cliquidado = 'S'" in sql
    assert params == (4242, "02/03/2026", "03/03/2026", "04/03/2026")
    assert lidas[0]["data"] == dt.date(2026, 3, 3)
    assert lidas[0]["titulo"] == D("1000.00") and lidas[0]["juros"] == D("10.40")
    assert cc.acrescimos_das_baixas(None, DE, ATE, consultar=falso) == []


def test_baixa_com_o_TOTAL_digitado_e_sem_juros_preenchido_tambem_soma():
    """Quem baixou no OMIE pode ter digitado o total pago sem separar os juros:
    a diferença entre o pago e o título é o acréscimo."""
    seg = _segunda()
    omie = [o(seg, "-300.00")]
    cc.somar_acrescimos(omie, [baixa(seg, "300.00", pago="309.90")])
    assert omie[0]["valor"] == D("-309.90")
    assert omie[0]["detalhe_acrescimo"] == "título 300,00 + diferença paga 9,90"
