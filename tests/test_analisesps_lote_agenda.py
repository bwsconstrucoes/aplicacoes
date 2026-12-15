"""Análise de SPs — o lote, o rateio e o calendário da agenda.

Três coisas que são Python puro e não precisam de banco nem de tela. São
também as três em que um erro passa despercebido por muito tempo: o lote
agrupando errado, o rateio fechando 99,99%, a agenda pondo um imposto num
feriado. Nenhuma delas dá erro na tela — só dá um número errado.
"""
from __future__ import annotations

import datetime as dt

import pytest

from app.apps.analisesps import agenda, lote, rateio


# ---------------------------------------------------------------------------
# O lote: separar grupos
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _hora_fixa_no_titulo(monkeypatch):
    """Desde 15/12/2026 o grupo que o sistema cria leva a data e a hora no título
    ("Novo Lote 1 (01/01 às 08:00)"). Aqui, uma hora conhecida."""
    from app.apps.analisesps import lote as _lote
    monkeypatch.setattr(_lote, "carimbo", lambda: "01/01 às 08:00")

def test_linha_de_texto_vira_titulo_e_numeros_viram_sps():
    grupos = lote.separar_grupos(
        "Pagar amanhã\n1384831053\n1384844943\n\nAguardando\n1384852359")
    assert [g["titulo"] for g in grupos] == ["Pagar amanhã", "Aguardando"]
    assert grupos[0]["ids"] == ["1384831053", "1384844943"]
    assert grupos[1]["ids"] == ["1384852359"]


def test_varios_numeros_na_mesma_linha():
    """Colar de uma planilha traz os números separados por espaço ou vírgula."""
    for separador in (" ", ", ", "; ", "\t"):
        grupos = lote.separar_grupos(separador.join(["111", "222", "333"]))
        assert grupos[0]["ids"] == ["111", "222", "333"]


def test_ids_sem_titulo_ficam_num_grupo_sem_nome():
    grupos = lote.separar_grupos("1384831053\n1384844943")
    assert len(grupos) == 1
    assert grupos[0]["titulo"] is None


def test_titulo_com_numero_no_meio_continua_titulo():
    """"Pagar 15/03" tem número, mas não é uma lista de SPs. A regra é: só é
    lista se TODOS os pedaços forem números."""
    grupos = lote.separar_grupos("Pagar 15/03\n111")
    assert grupos[0]["titulo"] == "Pagar 15/03"
    assert grupos[0]["ids"] == ["111"]


def test_lote_vazio_nao_gera_grupo():
    assert lote.separar_grupos("") == []
    assert lote.separar_grupos("\n\n  \n") == []


# ---------------------------------------------------------------------------
# O lote: extrair SPs de mensagens
# ---------------------------------------------------------------------------
def test_extrai_as_sps_de_uma_mensagem_de_whatsapp():
    texto = ("✅ Solicitação de Pagamento Validada\n"
             "Nº da SP: 1426036778\n"
             "Valor: R$ 1.234,56\n"
             "Outra SP: 1426036779")
    assert lote.extrair_ids(texto) == ["1426036778", "1426036779"]


def test_nao_confunde_telefone_cnpj_valor_nem_data_com_sp():
    """Uma SP tem exatamente 10 dígitos. Telefone tem 11, CNPJ vem em blocos
    menores, e valor e data trazem pontuação no meio."""
    texto = ("telefone 11987654321, CNPJ 01.637.895/0001-32, "
             "valor 1.234,56, data 31/12/2026, CPF 12345678901")
    assert lote.extrair_ids(texto) == []


def test_a_mesma_sp_repetida_entra_uma_vez_so():
    """A mesma SP citada em duas mensagens não pode virar duas linhas do lote."""
    assert (lote.extrair_ids("1426036778 1426036778 1426036779")
            == ["1426036778", "1426036779"])


def test_acrescentar_grupo_poe_no_topo_e_numera():
    novo, titulo = lote.acrescentar_grupo("Antigo\n111", ["222", "333"])
    assert titulo == "Novo Lote 1 (01/01 às 08:00)"
    assert novo.startswith("Novo Lote 1 (01/01 às 08:00)\n222\n333")
    assert "Antigo" in novo                  # o que havia continua lá
    mais_novo, titulo2 = lote.acrescentar_grupo(novo, ["444"])
    assert titulo2 == "Novo Lote 2 (01/01 às 08:00)"   # numera a partir do que existe
    assert mais_novo.index("Novo Lote 2") < mais_novo.index("Novo Lote 1")


# ---------------------------------------------------------------------------
# O lote: tirar as que já saíram
# ---------------------------------------------------------------------------
def test_remover_por_status_tira_so_o_alvo():
    """O TÍTULO DO GRUPO QUE ESVAZIOU VAI JUNTO, e esta regra mudou em
    11/09/2026 a pedido do dono: antes o título ficava, e o lote terminava
    cheio de cabeçalhos sem nada embaixo. O grupo que ainda tem SP mantém o
    seu."""
    texto = "Pagar amanhã\n111 222\n\nDepois\n333"
    status = {"111": "Pago", "222": "Pagar", "333": "Pago"}
    novo, quantos = lote.remover_por_status(texto, {"pago"}, status)
    assert quantos == 2
    assert "111" not in novo and "333" not in novo
    assert "222" in novo
    assert "Pagar amanhã" in novo, "o grupo que sobrou perdeu o título"
    assert "Depois" not in novo, "o título do grupo esvaziado ficou órfão"


def test_remover_por_status_ignora_maiuscula():
    novo, quantos = lote.remover_por_status("111", {"pago"}, {"111": "PAGO"})
    assert quantos == 1 and novo == ""


def test_sp_desconhecida_nao_e_removida():
    """Se a SP não está na base, não dá para saber o status dela. Na dúvida,
    fica — tirar do lote o que ninguém conferiu seria perder trabalho."""
    novo, quantos = lote.remover_por_status("999", {"pago"}, {})
    assert quantos == 0 and "999" in novo


# ---------------------------------------------------------------------------
# O lote: tirar a SP repetida
#
# Pedido do dono em 11/09/2026, e ele disse qual das cópias fica: "mantém o
# registro mais superior, e os que estão mais para baixo no lote remove".
#
# POR QUE A REPETIÇÃO ATRAPALHA, e não é só feiúra: o mesmo número em dois
# grupos aparece duas vezes na tela, é somado duas vezes no total do lote, e
# convida a agir duas vezes sobre o mesmo pagamento.
# ---------------------------------------------------------------------------
def test_remover_duplicados_guarda_a_primeira_aparicao():
    """A primeira, e não a última, porque o lote é lido de cima para baixo e o
    grupo mais recente entra no topo. Guardar a de baixo mudaria a SP de grupo
    sem ninguém ter pedido."""
    texto = "Pagar amanhã\n111 222\n\nDepois\n111 333"
    novo, quantos = lote.remover_duplicados(texto)
    assert quantos == 1
    assert novo.count("111") == 1
    # A que fica é a do PRIMEIRO grupo — não basta o 111 continuar existindo,
    # tem de continuar ONDE ESTAVA. Guardar a de baixo mudaria a SP de grupo.
    grupos = {g["titulo"]: g["ids"] for g in lote.separar_grupos(novo)}
    assert grupos["Pagar amanhã"] == ["111", "222"]
    assert grupos["Depois"] == ["333"]


def test_remover_duplicados_apaga_o_cabecalho_do_grupo_que_esvaziou():
    """A mesma regra das outras limpezas: título sem nada embaixo some. E o
    dono repetiu isto no mesmo pedido — "se ficar um lote sem nenhum registro,
    apaga o cabeçalho e some com esse lote"."""
    texto = "Primeiro\n111 222\n\nRepetido\n111 222"
    novo, quantos = lote.remover_duplicados(texto)
    assert quantos == 2
    assert "Repetido" not in novo, "o cabeçalho do grupo esvaziado ficou"
    assert "Primeiro" in novo and "111" in novo and "222" in novo


def test_a_limpeza_apaga_TAMBEM_o_titulo_que_ja_estava_vazio():
    """24/10/2026 — a regra mudou a pedido do dono: *"tem um header, mas não tem
    nenhum registro (…) aquele header eu quero que suma (…) automaticamente na
    hora que eu clicar esses botões"*. Antes, o título já vazio ficava."""
    texto = "Cheio\n111\n\nVazio de antes\n\nOutro\n111"
    novo, _ = lote.remover_duplicados(texto)
    assert "Vazio de antes" not in novo and "Outro" not in novo
    novo, _ = lote.remover_por_status("Pagos\n111\n\nSem nada\n\nFica\n222",
                                      {"pago"}, {"111": "Pago", "222": "Pagar"})
    assert novo == "Fica\n222"


def test_MOVER_PARA_NOVO_LOTE_tira_de_onde_estavam_e_poe_no_topo():
    """24/10/2026: *"eu seleciono alguns registros (…) eles somem do lote atual e
    vão para a parte superior (…) é uma forma de reorganizar"*."""
    texto = "WhatsApp\n111 222\n\nNovo Lote 1\n333\n444\n\nOutro\n555"
    novo, titulo, quantos = lote.mover_para_novo_lote(texto, ["444", "222", "333", "999"])
    # O "Novo Lote 1" esvaziou e saiu — o novo grupo reaproveita o número.
    assert (titulo, quantos) == ("Novo Lote 1 (01/01 às 08:00)", 3)
    grupos = [(g["titulo"], g["ids"]) for g in lote.separar_grupos(novo)]
    assert grupos == [("Novo Lote 1 (01/01 às 08:00)", ["222", "333", "444"]), ("WhatsApp", ["111"]),
                      ("Outro", ["555"])], "o grupo que esvaziou some"
    assert lote.mover_para_novo_lote(texto, ["999"]) == (texto, "", 0)


def test_remover_duplicados_conta_copias_e_nao_numeros():
    """Três aparições do mesmo número são duas cópias sobrando. A tela mostra
    esse número no botão, então contar SPs em vez de cópias diria "1" para um
    lote onde três linhas vão sair."""
    novo, quantos = lote.remover_duplicados("111 111 111")
    assert quantos == 2 and novo == "111"


def test_remover_duplicados_em_lote_sem_repeticao_nao_mexe_em_nada():
    texto = "Pagar amanhã\n111 222\n\nDepois\n333"
    novo, quantos = lote.remover_duplicados(texto)
    assert quantos == 0
    assert lote.extrair_ids(novo) == lote.extrair_ids(texto)


def test_remover_duplicados_aguenta_lote_vazio():
    assert lote.remover_duplicados("") == ("", 0)


def test_contar_duplicados_nao_altera_o_lote():
    """A tela chama isto a cada carga, só para decidir se mostra o botão. Se
    ele mexesse no lote, abrir a tela apagaria linhas sem ninguém pedir."""
    texto = "Primeiro\n111\n\nOutro\n111 222"
    assert lote.contar_duplicados(texto) == 1
    assert lote.contar_duplicados(texto) == 1, "chamar duas vezes deu diferente"
    assert lote.contar_duplicados("111 222") == 0
    assert lote.contar_duplicados("") == 0


def test_duplicado_dentro_da_mesma_linha_tambem_sai():
    """"111 111" numa linha só é o caso mais fácil de colar sem perceber."""
    novo, quantos = lote.remover_duplicados("Grupo\n111 111 222")
    assert quantos == 1 and novo == "Grupo\n111 222"


# ---------------------------------------------------------------------------
# Rateio: os percentuais têm de fechar
# ---------------------------------------------------------------------------
def test_o_rateio_fecha_cem_por_cento():
    """Três valores iguais dão 33,333...% cada. Arredondar os três para baixo
    daria 99,99% e o Omie recusaria o lançamento."""
    percentuais = rateio._percentuais_min_erro([100, 100, 100])
    assert sum(percentuais) == pytest.approx(100.0, abs=1e-9)


@pytest.mark.parametrize("valores", [
    [1, 1, 1], [1, 2, 3], [7000, 3000], [0.01, 0.01, 0.01],
    [1234.56, 7890.12, 3456.78], [1] * 7, [1] * 11,
])
def test_o_rateio_fecha_para_qualquer_combinacao(valores):
    assert sum(rateio._percentuais_min_erro(valores)) == pytest.approx(100.0, abs=1e-9)


def test_a_alocacao_fecha_a_base_informada():
    """A soma dos pedaços tem de dar exatamente o valor do título. Um centavo
    sobrando vira uma diferença que alguém vai ter de caçar depois."""
    percentuais = rateio._percentuais_min_erro([1, 1, 1])
    alocado = rateio._alocar_valores(percentuais, 1000.00)
    assert sum(alocado) == pytest.approx(1000.00, abs=1e-9)


@pytest.mark.parametrize("base", [1000.00, 999.99, 0.03, 12345.67])
def test_a_alocacao_fecha_para_qualquer_base(base):
    percentuais = rateio._percentuais_min_erro([1, 1, 1])
    assert sum(rateio._alocar_valores(percentuais, base)) == pytest.approx(base, abs=1e-9)


@pytest.mark.parametrize("texto,esperado", [
    ("1.234,56", 1234.56), ("R$ 1.234,56", 1234.56), ("1234", 1234.0),
    ("1.000", 1000.0), ("(1.000,00)", -1000.0), ("", 0.0), ("abc", 0.0),
])
def test_o_rateio_le_valor_em_padrao_brasileiro(texto, esperado):
    assert rateio._to_float(texto) == pytest.approx(esperado)


# ---------------------------------------------------------------------------
# Agenda: feriados
# ---------------------------------------------------------------------------
def test_calcula_os_feriados_que_dependem_da_pascoa():
    """Carnaval, Sexta-feira Santa e Corpus Christi mudam de data todo ano.
    Errar isso põe um imposto para vencer num feriado."""
    # Páscoa de 2026: 5 de abril.
    feriados = agenda.feriados_nacionais(2026)
    assert dt.date(2026, 4, 3) in feriados      # Sexta-feira Santa
    assert dt.date(2026, 2, 16) in feriados     # Segunda de Carnaval
    assert dt.date(2026, 2, 17) in feriados     # Terça de Carnaval
    assert dt.date(2026, 6, 4) in feriados      # Corpus Christi


def test_os_feriados_fixos_estao_todos_la():
    feriados = agenda.feriados_nacionais(2026)
    for mes, dia in ((1, 1), (4, 21), (5, 1), (9, 7), (10, 12),
                     (11, 2), (11, 15), (11, 20), (12, 25)):
        assert dt.date(2026, mes, dia) in feriados


def test_sabado_e_domingo_nao_sao_dia_util():
    assert not agenda.eh_dia_util(dt.date(2026, 9, 5), set())   # sábado
    assert not agenda.eh_dia_util(dt.date(2026, 9, 6), set())   # domingo
    assert agenda.eh_dia_util(dt.date(2026, 9, 4), set())       # sexta


# ---------------------------------------------------------------------------
# Agenda: o ajuste para dia útil
# ---------------------------------------------------------------------------
def test_posterga_empurra_para_frente():
    # 5/9/2026 é sábado; postergando cai na segunda, dia 7.
    assert agenda.ajustar_dia_util(
        dt.date(2026, 9, 5), "posterga", set()) == dt.date(2026, 9, 7)


def test_antecipa_puxa_para_tras():
    # O mesmo sábado, antecipando, cai na sexta, dia 4.
    assert agenda.ajustar_dia_util(
        dt.date(2026, 9, 5), "antecipa", set()) == dt.date(2026, 9, 4)


def test_o_ajuste_pula_feriado_tambem():
    feriados = {dt.date(2026, 9, 7)}            # Independência, uma segunda
    assert agenda.ajustar_dia_util(
        dt.date(2026, 9, 5), "posterga", feriados) == dt.date(2026, 9, 8)


def test_nenhum_ajuste_deixa_a_data_como_esta():
    sabado = dt.date(2026, 9, 5)
    assert agenda.ajustar_dia_util(sabado, "nenhum", set()) == sabado


def test_imposto_antecipa_e_conta_posterga():
    """Não é preferência: imposto pago depois do vencimento tem multa, então
    quando cai em dia não útil ele anda para trás. O resto anda para frente."""
    for categoria in ("Imposto", "FGTS", "Parcelamento"):
        assert agenda.ajuste_sugerido(categoria) == "antecipa"
    for categoria in ("Conta", "Empréstimo", "Transferência", "Outro"):
        assert agenda.ajuste_sugerido(categoria) == "posterga"


# ---------------------------------------------------------------------------
# Agenda: as ocorrências
# ---------------------------------------------------------------------------
def test_mensal_gera_uma_ocorrencia_por_mes():
    compromisso = {"data_base": "07/01/2026", "recorrencia": "mensal",
                   "dia_mes": "7", "ajuste_dia_util": "nenhum"}
    datas = agenda.ocorrencias(compromisso, dt.date(2026, 1, 1),
                               dt.date(2026, 6, 30), set())
    assert len(datas) == 6
    assert all(d.day == 7 for d in datas)


def test_dia_31_quer_dizer_ultimo_dia_do_mes():
    """Se fosse o dia 31 literal, o compromisso sumiria em fevereiro, abril,
    junho, setembro e novembro — cinco meses por ano sem cobrança."""
    compromisso = {"data_base": "31/01/2026", "recorrencia": "mensal",
                   "dia_mes": "31", "ajuste_dia_util": "nenhum"}
    datas = agenda.ocorrencias(compromisso, dt.date(2026, 1, 1),
                               dt.date(2026, 4, 30), set())
    assert dt.date(2026, 2, 28) in datas      # fevereiro de 2026 tem 28 dias
    assert dt.date(2026, 4, 30) in datas
    assert len(datas) == 4                    # nenhum mês ficou de fora


def test_anual_gera_uma_por_ano():
    compromisso = {"data_base": "10/03/2025", "recorrencia": "anual",
                   "ajuste_dia_util": "nenhum"}
    datas = agenda.ocorrencias(compromisso, dt.date(2025, 1, 1),
                               dt.date(2027, 12, 31), set())
    assert len(datas) == 3


def test_sem_recorrencia_aparece_uma_vez_so_e_no_periodo():
    compromisso = {"data_base": "10/03/2026", "recorrencia": "nenhuma",
                   "ajuste_dia_util": "nenhum"}
    assert len(agenda.ocorrencias(compromisso, dt.date(2026, 1, 1),
                                  dt.date(2026, 12, 31), set())) == 1
    assert agenda.ocorrencias(compromisso, dt.date(2027, 1, 1),
                              dt.date(2027, 12, 31), set()) == []


def test_sem_data_base_nao_gera_nada():
    """Dado incompleto na planilha não pode estourar a tela."""
    assert agenda.ocorrencias({"data_base": "", "recorrencia": "mensal"},
                              dt.date(2026, 1, 1), dt.date(2026, 12, 31),
                              set()) == []


def test_a_tela_guarda_a_data_original_quando_a_ocorrencia_foi_movida(monkeypatch):
    """Quem vê a data mudada precisa saber de onde ela veio, senão acha que o
    sistema errou.

    `ocorrencias()` devolve só a data já ajustada — a original se perde ali
    dentro. Quem monta a tela refaz os dois passos para as duas sobreviverem, e
    é isso que este teste fixa."""
    # 5/9/2026 é um sábado. Postergando cairia na segunda, dia 7 — mas 7 de
    # setembro é a Independência. Então anda mais um e cai na terça, dia 8.
    # É justamente o encadeamento (fim de semana + feriado) que erra fácil.
    compromisso = {"id": "1", "titulo": "Aluguel", "categoria": "Conta",
                   "data_base": "05/09/2026", "recorrencia": "nenhuma",
                   "ajuste_dia_util": "posterga", "status": "ativo"}
    monkeypatch.setattr(agenda, "listar", lambda: [compromisso])
    monkeypatch.setattr(agenda, "feriados_extra", set)

    class RelogioFalso:
        @staticmethod
        def date():
            return dt.date(2026, 9, 1)

    monkeypatch.setattr(agenda, "agora", lambda: RelogioFalso(), raising=False)
    import app.apps.analisesps.horario as horario
    monkeypatch.setattr(horario, "agora",
                        lambda: dt.datetime(2026, 9, 1, 10, 0))

    linha = [o for o in agenda.proximos(60)
             if o["compromisso"]["id"] == "1"][0]
    assert linha["data"] == dt.date(2026, 9, 8)
    assert linha["data_original"] == dt.date(2026, 9, 5)


def test_ocorrencia_ja_vem_ajustada_ao_dia_util():
    """O contrato de `ocorrencias()`: uma lista de datas, já ajustadas."""
    compromisso = {"data_base": "05/09/2026", "recorrencia": "nenhuma",
                   "ajuste_dia_util": "posterga"}
    datas = agenda.ocorrencias(compromisso, dt.date(2026, 9, 1),
                               dt.date(2026, 9, 30), set())
    assert datas == [dt.date(2026, 9, 7)]


# ---------------------------------------------------------------------------
# O CABEÇALHO ÓRFÃO — 18/09/2026
#
# > *"Eu pedi que quando eu removesse cancelados ou pagos de um lote e ele
# > ficasse vazio, o cabeçalho limpasse. Mas até agora não funcionou."*
#
# ⚠️ NÃO FUNCIONAVA POR UM CAMINHO SÓ, e é isso que estes testes travam. A
# remoção por status ("Remover pagos", "Remover cancelados") limpava o título
# desde 11/09/2026. O "Remover" da barra do alto — marcar as linhas e tirar —
# montava o texto à mão e guardava todo título, esvaziado ou não.
#
# O QUE FEZ O DEFEITO DURAR foi um comentário errado: o `remover_ids` dizia
# "os títulos ficam (…) mesma decisão do `remover_por_status` ao lado", e a
# decisão de lá é a OPOSTA. Quem fosse conferir encontrava uma justificativa
# coerente para algo que ninguém tinha decidido.
#
# Por isso a regra é conferida NOS TRÊS CAMINHOS de uma vez: se um divergir de
# novo, é aqui que aparece.
# ---------------------------------------------------------------------------
LOTE_DE_DOIS_GRUPOS = ("Novo Lote 2\n1409289355\n1409289356\n"
                       "Novo Lote 1\n1409289353\n1409289354")


def test_o_titulo_do_grupo_que_esvaziou_SAI_nos_tres_caminhos():
    """Marcar as linhas, remover por status e remover duplicados têm de tratar
    o cabeçalho órfão do mesmo jeito — senão a tela se contradiz conforme o
    botão que a pessoa apertou."""
    from app.apps.analisesps import lote

    # 1) O "Remover" da barra: marcar as duas SPs do grupo 1.
    por_marcacao, _ = lote.remover_ids(
        LOTE_DE_DOIS_GRUPOS, ["1409289353", "1409289354"])

    # 2) "Remover pagos": as mesmas duas, pelo status.
    por_status, _ = lote.remover_por_status(
        LOTE_DE_DOIS_GRUPOS, {"pago"},
        {"1409289353": "Pago", "1409289354": "Pago",
         "1409289355": "Pagar", "1409289356": "Pagar"})

    # 3) "Remover duplicados": o grupo 1 repetindo o que o grupo 2 já tem.
    repetido = ("Novo Lote 2\n1409289355\n1409289356\n"
                "Novo Lote 1\n1409289355\n1409289356")
    por_duplicidade, _ = lote.remover_duplicados(repetido)

    for nome, saida in (("marcação", por_marcacao), ("status", por_status),
                        ("duplicidade", por_duplicidade)):
        assert "Novo Lote 1" not in saida, (
            f"por {nome}: o grupo esvaziou e o cabeçalho ficou órfão")
        assert "Novo Lote 2" in saida, (
            f"por {nome}: sumiu o título de um grupo que ainda tem SP")


def test_grupo_que_JA_ESTAVA_vazio_tambem_sai_nos_caminhos_de_limpeza():
    """⚠️ A REGRA MUDOU em 24/10/2026, a pedido do dono: *"tem um header, mas não
    tem nenhum registro (…) aquele header eu quero que suma (…) automaticamente
    na hora que eu clicar esses botões"*. Antes, o título já vazio ficava."""
    from app.apps.analisesps import lote

    texto = "Para a semana que vem\nNovo Lote 1\n1409289353"

    por_marcacao, _ = lote.remover_ids(texto, ["1409289353"])
    por_status, _ = lote.remover_por_status(
        texto, {"pago"}, {"1409289353": "Pago"})

    for nome, saida in (("marcação", por_marcacao), ("status", por_status)):
        assert "Para a semana que vem" not in saida, (
            f"por {nome}: o título sem nenhuma SP ficou")
        assert "Novo Lote 1" not in saida, (
            f"por {nome}: o grupo esvaziou agora e o cabeçalho ficou")


def test_tirar_a_ULTIMA_SP_deixa_o_lote_realmente_vazio():
    """Sem isto o lote fica com um título e nada embaixo, e a tela diz que há
    um grupo quando não há nada para pagar."""
    from app.apps.analisesps import lote

    por_marcacao, _ = lote.remover_ids("Novo Lote 1\n1409289353",
                                       ["1409289353"])
    por_status, _ = lote.remover_por_status(
        "Novo Lote 1\n1409289353", {"cancelado"}, {"1409289353": "Cancelado"})

    assert por_marcacao.strip() == "", f"sobrou: {por_marcacao!r}"
    assert por_status.strip() == "", f"sobrou: {por_status!r}"


# ---------------------------------------------------------------------------
# A marca de "já está no lote", nas Solicitações
# ---------------------------------------------------------------------------
# Pedido do dono em 25/09/2026. O que se testa aqui não é a cor da tag: é
# QUEM ela acusa. A parte que evita dinheiro saindo duas vezes é a SP que está
# no lote de OUTRA pessoa — e essa é a mais fácil de quebrar sem ninguém ver,
# porque no dia a dia quase tudo cai no caso "é o meu lote mesmo".
def _lotes(monkeypatch, linhas, por_pessoa=True):
    """Finge a tabela `analisesps.lote`: (pessoa, conteúdo, salvo_por)."""
    from app.apps.analisesps import db, lote as mod

    monkeypatch.setattr(mod, "por_pessoa", lambda: por_pessoa)
    monkeypatch.setattr(db, "consultar", lambda *a, **k: list(linhas))


def test_a_SP_que_esta_no_MEU_lote_vem_marcada_com_o_grupo(monkeypatch):
    from app.apps.analisesps import lote

    _lotes(monkeypatch, [("marcelo", "Pagar amanhã\n1384831053", "Marcelo")])
    onde = lote.onde_no_lote(["1384831053", "1384844943"], "marcelo")

    assert onde["1384831053"]["minha"] is True
    assert onde["1384831053"]["grupos"] == ["Pagar amanhã"]
    assert onde["1384831053"]["outros"] == []
    # A que não está em lote nenhum simplesmente não aparece.
    assert "1384844943" not in onde


def test_a_SP_no_lote_de_OUTRA_pessoa_acusa_o_nome_dela(monkeypatch):
    """A marca que evita pagar duas vezes. Sem o nome, quem vê a tag pensa que
    foi ele mesmo que separou e tira do lote do colega sem saber."""
    from app.apps.analisesps import lote

    _lotes(monkeypatch, [("ana", "Pagar amanhã\n1384831053", "Ana Paula")])
    onde = lote.onde_no_lote(["1384831053"], "marcelo")

    assert onde["1384831053"]["minha"] is False
    assert onde["1384831053"]["outros"] == ["Ana Paula"]


def test_a_mesma_SP_em_DOIS_lotes_acusa_os_dois(monkeypatch):
    """É o caso pior de todos: eu separei, e alguém também. A tag tem de dizer
    as duas coisas, senão some justamente o aviso."""
    from app.apps.analisesps import lote

    _lotes(monkeypatch, [("marcelo", "Meu grupo\n1384831053", "Marcelo"),
                         ("ana", "Pagar hoje\n1384831053", "Ana Paula")])
    onde = lote.onde_no_lote(["1384831053"], "marcelo")

    assert onde["1384831053"]["minha"] is True
    assert onde["1384831053"]["grupos"] == ["Meu grupo"]
    assert onde["1384831053"]["outros"] == ["Ana Paula"]


def test_sem_salvo_por_o_nome_cai_na_chave_da_pessoa(monkeypatch):
    """Lote gravado antes de a tela guardar quem salvou. Dizer "no lote de
    (ninguém)" seria pior do que dizer a chave."""
    from app.apps.analisesps import lote

    _lotes(monkeypatch, [("ana", "1384831053", None)])
    onde = lote.onde_no_lote(["1384831053"], "marcelo")

    assert onde["1384831053"]["outros"] == ["ana"]


def test_lote_vazio_e_lista_vazia_nao_consultam_nada(monkeypatch):
    from app.apps.analisesps import lote

    _lotes(monkeypatch, [("ana", "   \n\n", "Ana Paula")])
    assert lote.onde_no_lote(["1384831053"], "marcelo") == {}
    assert lote.onde_no_lote([], "marcelo") == {}


def test_banco_fora_nao_derruba_a_tela_de_solicitacoes(monkeypatch):
    """Sem a marca as Solicitações continuam servindo; com um erro no meio,
    não. A escolha é perder a tag, nunca a tela."""
    from app.apps.analisesps import db, lote as mod

    monkeypatch.setattr(mod, "por_pessoa", lambda: True)

    def explode(*a, **k):
        raise RuntimeError("banco fora")

    monkeypatch.setattr(db, "consultar", explode)
    assert mod.onde_no_lote(["1384831053"], "marcelo") == {}


def test_antes_do_botao_a_marca_so_enxerga_o_lote_de_quem_esta_na_tela(monkeypatch):
    """Janela entre publicar e apertar "Aplicar atualizações do banco": o lote
    de cada um está no armário de reserva. Menos informação — nunca informação
    errada."""
    from app.apps.analisesps import lote

    monkeypatch.setattr(lote, "por_pessoa", lambda: False)
    monkeypatch.setattr(lote, "_reserva_ler",
                        lambda pessoa: {"conteudo": "Pagar amanhã\n1384831053"})
    onde = lote.onde_no_lote(["1384831053"], "marcelo")

    assert onde["1384831053"]["minha"] is True
    assert onde["1384831053"]["grupos"] == ["Pagar amanhã"]


def test_marcar_nas_linhas_poe_no_lote_em_TODAS_as_linhas(monkeypatch):
    """Inclusive nas que não estão em lote nenhum: o gabarito lê `l.no_lote`,
    e uma chave que às vezes existe e às vezes não é o tipo de coisa que passa
    no teste e quebra na tela."""
    from app.apps.analisesps import lote

    _lotes(monkeypatch, [("marcelo", "Pagar amanhã\n1384831053", "Marcelo")])
    linhas = [{"id": "1384831053"}, {"id": "1384844943"}]
    lote.marcar_nas_linhas(linhas, "marcelo")

    assert linhas[0]["no_lote"]["minha"] is True
    assert linhas[1]["no_lote"] is None


def test_marcar_nas_linhas_com_lote_vazio_ainda_preenche_a_chave(monkeypatch):
    from app.apps.analisesps import lote

    _lotes(monkeypatch, [])
    linhas = [{"id": "1384831053"}]
    lote.marcar_nas_linhas(linhas, "marcelo")

    assert linhas[0]["no_lote"] is None


def test_ORGANIZAR_POR_CONTA_faz_um_grupo_por_conta_com_a_conta_no_titulo():
    """22/10/2026: "um botão que reorganize as SPs de acordo com a conta de
    pagamento, inclusive colocando a conta de pagamento como headers do lote"."""
    texto = ("WhatsApp\n1000000003\n1000000001\n\nNovo Lote 1\n1000000002 1000000001\n"
             "1000000004\n9999999999")
    contas = {"1000000001": "92945-8", "1000000002": "50024", "1000000003": "92945-8",
              "1000000004": ""}
    novo, grupos = lote.organizar_por_conta(texto, contas)
    assert grupos == 4
    assert novo == ("Conta 50024\n1000000002\n\n"
                    "Conta 92945-8\n1000000003\n1000000001\n\n"
                    "Sem conta de pagamento\n1000000004\n\n"
                    "Não encontradas na base\n9999999999")
    # O título não é lido como SP (só números viraria SP).
    lidos = lote.separar_grupos(novo)
    assert [g["titulo"] for g in lidos][:2] == ["Conta 50024", "Conta 92945-8"]
    assert sorted(i for g in lidos for i in g["ids"]) == sorted(
        ["1000000001", "1000000002", "1000000003", "1000000004", "9999999999"]), \
        "nada sai do lote; a repetida fica uma vez"
    assert lote.organizar_por_conta("", {}) == ("", 0)


def test_o_grupo_NOVO_leva_a_DATA_E_A_HORA_e_o_compartilhar_nao_repete(monkeypatch):
    """15/12/2026: *"toda vida que eu enviasse um lote (…) hoje em dia vai só novo
    lote (…) que fosse novo lote, a data e a hora, igual como vai quando a gente
    compartilha o lote."*"""
    from app.apps.analisesps import horario
    import datetime as dt
    monkeypatch.undo()                       # a hora de verdade, não a fixa
    monkeypatch.setattr(horario, "agora", lambda: dt.datetime(2026, 12, 15, 14, 30))
    assert lote.carimbo() == "15/12 às 14:30"
    _, titulo = lote.acrescentar_grupo("", ["111"])
    assert titulo == "Novo Lote 1 (15/12 às 14:30)"
    _, titulo = lote.acrescentar_grupo("", ["111"], "Folha 11/2026 · quinzena")
    assert titulo == "Folha 11/2026 · quinzena (15/12 às 14:30)", "Arquivos gerados também"
    _, titulo = lote.acrescentar_grupo("", ["111"], "Enviado por ANA em 15/12 às 14:30",
                                       com_hora=False)
    assert titulo.count("14:30") == 1, "o Compartilhar já tem a hora: não repete"



def test_as_LIMPEZAS_mantem_uma_linha_em_branco_entre_os_grupos():
    """15/12/2026: *"conserta a linha em branco entre os grupos do lote"* — a limpeza
    (Remover, pagas/canceladas, duplicados, Unificar) colava os grupos uns nos outros."""
    texto = "Pagar hoje\n111\n222\n\nWhatsApp1\n333\n\nAguardando\n444"
    novo, quantos = lote.remover_duplicados(texto)
    assert quantos == 0 and novo == texto, "sem nada a tirar, o lote fica igual"
    novo, _ = lote.remover_por_status(texto, {"pago"}, {"333": "Pago"})
    assert novo == "Pagar hoje\n111\n222\n\nAguardando\n444", "o do meio sai, a linha fica"
    # SP solta no alto (sem título) também fica separada do primeiro grupo
    novo, _ = lote.remover_duplicados("111\n222\nGrupo\n111\n333")
    assert novo == "111\n222\n\nGrupo\n333"
