# -*- coding: utf-8 -*-
"""
A CONCILIAÇÃO BANCÁRIA, com banco de verdade — 24/09/2026.

⚠️ ESTES TESTES SÃO OS QUE IMPORTAM NESTA TELA. O dublê da suíte ignora
`WHERE`, `GROUP BY` e índice único — e a conciliação é feita ESSENCIALMENTE
dessas três coisas: o filtro da barra, a soma do saldo e a trava que impede a
mesma linha de entrar duas vezes. Um erro aqui não estoura: ele duplica um
lançamento, ou some com um, e o saldo passa a divergir do banco em silêncio.
"""
import datetime as dt
from decimal import Decimal

import pytest

from tests.test_analisesps_usuarios_banco import app, banco_acesso  # noqa: F401 — fixtures

pytestmark = pytest.mark.banco


@pytest.fixture
def banco_conc(banco_analisesps):
    """O schema `analisesps` limpo para este teste.

    ⚠️ ERA UM REFAZ-TUDO: `DROP SCHEMA` mais os 36 arquivos de migração, A CADA
    TESTE. Com 727 testes de banco na suíte, isso dava ~26 mil execuções de
    arquivo SQL por rodada para construir sempre a mesma coisa — e era a maior
    conta do tempo que o dono cobrou em 29/09/2026.

    Agora o schema nasce uma vez por sessão e as tabelas são esvaziadas entre os
    testes. O isolamento é o mesmo: tabelas vazias e contadores de `id` zerados.
    Ver `banco_analisesps` no `conftest.py`."""

OFX_BASE = """OFXHEADER:100
<OFX><BANKMSGSRSV1><STMTTRNRS><STMTRS><CURDEF>BRL
<BANKACCTFROM><BANKID>{banco}<ACCTID>{conta}<ACCTTYPE>CHECKING</BANKACCTFROM>
<BANKTRANLIST><DTSTART>{ini}<DTEND>{fim}
{transacoes}
</BANKTRANLIST><LEDGERBAL><BALAMT>{saldo}<DTASOF>{fim}</LEDGERBAL>
</STMTRS></STMTTRNRS></BANKMSGSRSV1></OFX>"""

TRN = ("<STMTTRN><TRNTYPE>{tipo}<DTPOSTED>{data}<TRNAMT>{valor}"
       "{fitid}<MEMO>{memo}</STMTTRN>")


def ofx(transacoes, banco="237", conta="0007011-4", ini="20260901",
        fim="20260930", saldo="1000.00"):
    corpo = "\n".join(
        TRN.format(tipo=("CREDIT" if Decimal(t[1]) > 0 else "DEBIT"),
                   data=t[0], valor=t[1],
                   fitid=f"<FITID>{t[2]}" if len(t) > 2 and t[2] else "",
                   memo=t[3] if len(t) > 3 else "LANCAMENTO")
        for t in transacoes)
    return OFX_BASE.format(banco=banco, conta=conta, ini=ini, fim=fim,
                           saldo=saldo, transacoes=corpo).encode("utf-8")


def conta_de_teste(**extra):
    from app.apps.analisesps import conciliacao
    dados = {"nome": "BD 7011", "banco": "Bradesco", "numero": "70114",
             "ofx_bankid": "237", "ofx_acctid": "0007011-4"}
    dados.update(extra)
    return conciliacao.gravar_conta(dados, quem="TESTE")


# ---------------------------------------------------------------------------
# A migração e o cadastro
# ---------------------------------------------------------------------------
def test_a_migracao_da_conciliacao_roda_no_postgres(banco_conc):
    from app.apps.analisesps import conciliacao
    assert conciliacao.estado()["pronto"] is True


def test_o_OFX_descobre_sozinho_de_qual_conta_e(banco_conc):
    """⚠️ O pedido foi este, com todas as letras: *"eu queria que o arquivo OFX
    detectasse automático de qual conta é"*. O banco e a conta vêm dentro do
    arquivo; o cadastro guarda os dois."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    lido = conciliacao_ofx.ler(ofx([("20260910", "-100.00", "A1")]))

    achada = conciliacao.conta_do_extrato(lido.bankid, lido.acctid)
    assert achada and achada["id"] == conta_id


def test_a_conta_casa_mesmo_escrita_de_outro_jeito(banco_conc):
    """O mesmo banco escreve "0007011-4" num arquivo e "70114" no outro.
    Exigir igualdade exata mandaria o dono escolher a conta na mão — justo o
    que ele pediu para não ter de fazer."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()
    assert conciliacao.conta_do_extrato("237", "70114")["id"] == conta_id
    assert conciliacao.conta_do_extrato("0237", "00070114")["id"] == conta_id


def test_um_JEITO_NOVO_de_escrever_a_conta_fica_GUARDADO(banco_conc):
    """06/10/2026: *"com frequência extratos de conta que já haviam sido
    detectados, ele não detecta a conta novamente"*. O cadastro guardava um
    jeito só (o do primeiro extrato) e descartava o novo — a pergunta voltava a
    cada extrato. O jeito novo vai para os "outros" (050); o do cadastro fica."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()
    outra = conta_de_teste(nome="OUTRA", ofx_acctid="55555")
    assert conciliacao.conta_do_extrato("237", "3311-00070114") is None
    conciliacao.lembrar_conta_do_extrato(conta_id, "237", "3311-00070114", "TESTE")
    assert conciliacao.conta_do_extrato("237", "331100070114")["id"] == conta_id
    assert conciliacao.conta_do_extrato("237", "70114")["id"] == conta_id, "o antigo vale"
    # Lembrar de novo não duplica; e um extrato já de OUTRA conta não é ensinado.
    conciliacao.lembrar_conta_do_extrato(conta_id, "237", "3311-00070114", "TESTE")
    conciliacao.lembrar_conta_do_extrato(conta_id, "237", "55555", "TESTE")
    assert conciliacao.conta_do_extrato("237", "55555")["id"] == outra
    from app.apps.analisesps.db import consultar_um
    assert consultar_um("SELECT ofx_outros FROM analisesps.conciliacao_conta WHERE id = ?",
                        (conta_id,))[0] == "237:331100070114"


def test_conta_desconhecida_nao_e_chutada(banco_conc):
    """⚠️ Escolher a conta errada joga o extrato de uma empresa dentro de
    outra conta. Na dúvida, o sistema pergunta — não adivinha."""
    from app.apps.analisesps import conciliacao
    conta_de_teste()
    assert conciliacao.conta_do_extrato("341", "9999") is None


# ---------------------------------------------------------------------------
# Conferir e importar
# ---------------------------------------------------------------------------
def test_conferir_diz_o_que_e_novo_SEM_gravar(banco_conc):
    """*"Eu jogar um OFX e o sistema me dizer: todos os lançamentos já estavam
    registrados."* Conferir não pode mudar o mundo que está descrevendo."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    lido = conciliacao_ofx.ler(ofx([("20260910", "-100.00", "A1"),
                                    ("20260911", "200.00", "A2")]))

    antes = conciliacao.conferir(conta_id, lido)
    assert len(antes["novas"]) == 2 and antes["ja_estavam"] == 0
    # E nada entrou.
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 0

    conciliacao.importar(conta_id, lido, "setembro.ofx", "TESTE")
    depois = conciliacao.conferir(conta_id, lido)
    assert depois["novas"] == [] and depois["ja_estavam"] == 2


def test_reimportar_o_mesmo_extrato_nao_duplica(banco_conc):
    """A trava é o índice único do banco, não a conferência — duas pessoas
    soltando o mesmo arquivo no mesmo segundo passam pela conferência juntas."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    arquivo = ofx([("20260910", "-100.00", "A1"), ("20260911", "200.00", "A2")])

    conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo), "x.ofx", "T")
    segunda = conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo),
                                   "x.ofx", "T")

    assert segunda["gravadas"] == 0
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 2


def test_extrato_que_cobre_periodo_maior_traz_SO_o_que_falta(banco_conc):
    """⚠️ É o caso do dono: *"nesse OFX aqui tinha um lançamento no dia tal que
    não estava lançado"*. O arquivo novo cobre o mesmo período e mais um dia."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(
        conta_id, conciliacao_ofx.ler(ofx([("20260910", "-100.00", "A1")])),
        "parcial.ofx", "T")

    completo = conciliacao_ofx.ler(ofx([("20260910", "-100.00", "A1"),
                                        ("20260915", "-77.00", "A2")]))
    resultado = conciliacao.importar(conta_id, completo, "completo.ofx", "T")

    assert resultado["gravadas"] == 1
    assert resultado["ja_estavam"] == 1
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 2


def test_dois_pagamentos_iguais_no_mesmo_dia_sao_DOIS(banco_conc):
    """⚠️ A armadilha que custou caro no ERP (11/09/2026): sem FITID, dois PIX
    de R$ 1.500 no mesmo dia para o mesmo favorecido viravam UM, e o extrato
    passava a divergir do banco em silêncio."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    arquivo = ofx([("20260910", "-1500.00", "", "PIX FULANO"),
                   ("20260910", "-1500.00", "", "PIX FULANO")])

    conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo), "x.ofx", "T")

    resumo = conciliacao.resumo({"conta_id": conta_id})
    assert resumo["quantidade"] == 2
    assert resumo["saldo"] == Decimal("-3000.00")
    # E reimportar continua não duplicando.
    conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo), "x.ofx", "T")
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 2


def test_o_arquivo_identico_reenviado_e_reconhecido(banco_conc):
    """Antes de falar de linha, o sistema sabe dizer "este arquivo já veio"."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    arquivo = ofx([("20260910", "-100.00", "A1")])
    conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo), "set.ofx", "T")

    de_novo = conciliacao.conferir(conta_id, conciliacao_ofx.ler(arquivo))
    assert de_novo["arquivo_repetido"]
    assert de_novo["arquivo_repetido"]["nome_arquivo"] == "set.ofx"


def test_o_que_esta_aqui_e_nao_esta_no_extrato_e_apontado(banco_conc):
    """O outro lado da dúvida: uma linha digitada errada, ou um lançamento que
    o banco estornou, aparece como "só aqui" em vez de passar batido."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.acrescentar_a_mao(conta_id, dt.date(2026, 9, 12), "DIGITADA",
                                  Decimal("-50.00"), quem="T")

    conferido = conciliacao.conferir(
        conta_id, conciliacao_ofx.ler(ofx([("20260910", "-100.00", "A1")])))

    assert len(conferido["so_aqui"]) == 1
    assert conferido["so_aqui"][0]["descricao"] == "DIGITADA"


# ---------------------------------------------------------------------------
# O filtro, o saldo e as marcações
# ---------------------------------------------------------------------------
def test_o_saldo_corrido_e_da_CONTA_e_nao_da_pagina(banco_conc):
    """⚠️ Somar só as linhas da tela daria um saldo que recomeça a cada
    página: um número com cara de certo e sem sentido nenhum."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "1000.00", "A1"),
        ("20260902", "-300.00", "A2"),
        ("20260903", "-200.00", "A3")])), "x.ofx", "T")

    # Filtrando SÓ a última linha, o saldo dela continua sendo o da conta.
    linhas = conciliacao.listar({"conta_id": conta_id,
                                 "data_ini": dt.date(2026, 9, 3)})
    assert len(linhas) == 1
    assert linhas[0]["saldo"] == Decimal("500.00")


def test_o_saldo_da_conta_ignora_o_filtro_de_proposito(banco_conc):
    """Saldo com filtro não é saldo — e é ele que se compara com o banco."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "1000.00", "A1"), ("20260902", "-300.00", "A2")])),
        "x.ofx", "T")

    assert conciliacao.saldo_da_conta(conta_id) == Decimal("700.00")
    assert conciliacao.saldo_da_conta(conta_id, dt.date(2026, 9, 1)) == Decimal("1000.00")


@pytest.mark.parametrize("situacao,esperado", [
    ("todos", 3), ("pendentes", 2), ("conciliados", 1), ("com_observacao", 1)])
def test_os_filtros_da_barra_recortam_o_que_devem(banco_conc, situacao,
                                                  esperado):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "1000.00", "A1"), ("20260902", "-300.00", "A2"),
        ("20260903", "-200.00", "A3")])), "x.ofx", "T")
    linhas = conciliacao.listar({"conta_id": conta_id})
    conciliacao.marcar([linhas[0]["id"]], True, "T")
    conciliacao.anotar(linhas[1]["id"], "conferir com o Nilo", "T")

    achadas = conciliacao.listar({"conta_id": conta_id, "situacao": situacao})
    assert len(achadas) == esperado


def test_a_busca_alcanca_a_observacao(banco_conc):
    """A observação é o que a planilha tinha de melhor. Não poder procurar nela
    faria a anotação virar um bilhete perdido."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "1000.00", "A1"), ("20260902", "-300.00", "A2")])),
        "x.ofx", "T")
    linhas = conciliacao.listar({"conta_id": conta_id})
    conciliacao.anotar(linhas[0]["id"], "PENDENCIA do cartorio", "T")

    assert len(conciliacao.listar({"conta_id": conta_id,
                                   "busca": "cartorio"})) == 1
    assert len(conciliacao.listar({"conta_id": conta_id,
                                   "busca": "cartorio, pendencia"})) == 1
    assert len(conciliacao.listar({"conta_id": conta_id,
                                   "busca": "cartorio, nilo"})) == 0


def test_desmarcar_apaga_quem_e_quando_conciliou(banco_conc):
    """Deixar o nome de quem conciliou numa linha desmarcada faria o histórico
    afirmar o contrário do que aconteceu."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "1000.00", "A1")])), "x.ofx", "T")
    linha = conciliacao.listar({"conta_id": conta_id})[0]

    conciliacao.marcar([linha["id"]], True, "MARCELO")
    marcada = conciliacao.listar({"conta_id": conta_id})[0]
    assert marcada["conciliado"] and marcada["conciliado_por"] == "MARCELO"

    conciliacao.marcar([linha["id"]], False, "MARCELO")
    solta = conciliacao.listar({"conta_id": conta_id})[0]
    assert not solta["conciliado"]
    assert solta["conciliado_por"] == "" and solta["conciliado_em"] is None


def test_o_resumo_separa_entrada_saida_e_o_que_falta(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "1000.00", "A1"), ("20260902", "-300.00", "A2")])),
        "x.ofx", "T")

    r = conciliacao.resumo({"conta_id": conta_id})
    assert r["entradas"] == Decimal("1000.00")
    assert r["saidas"] == Decimal("-300.00")
    assert r["saldo"] == Decimal("700.00")
    assert r["pendentes"] == 2


def test_uma_conta_nao_ve_o_extrato_da_outra(banco_conc):
    """⚠️ Misturar contas numa conciliação é o erro que faz o saldo bater por
    acaso e a conferência inteira perder o sentido."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    uma = conta_de_teste()
    outra = conta_de_teste(nome="BB 1234", ofx_bankid="001",
                           ofx_acctid="1234-5")
    conciliacao.importar(uma, conciliacao_ofx.ler(
        ofx([("20260901", "1000.00", "A1")])), "a.ofx", "T")
    conciliacao.importar(outra, conciliacao_ofx.ler(
        ofx([("20260901", "50.00", "B1")], banco="001", conta="1234-5")),
        "b.ofx", "T")

    assert conciliacao.saldo_da_conta(uma) == Decimal("1000.00")
    assert conciliacao.saldo_da_conta(outra) == Decimal("50.00")
    assert len(conciliacao.listar({"conta_id": uma})) == 1


# ---------------------------------------------------------------------------
# A PLANILHA ANTIGA, e o encontro dela com o extrato do banco
# ---------------------------------------------------------------------------
def aba_falsa(linhas=None, aba="BD 7011"):
    from decimal import Decimal as D
    return {"aba": aba, "conciliadas": 0, "descartadas": [],
            "linhas": linhas or [
                {"data": dt.date(2026, 9, 10), "descricao": "PIX FULANO",
                 "documento": "946047", "valor": D("-1500.00"),
                 "conciliado": True, "observacao": "Obs. 1: conferir"},
                {"data": dt.date(2026, 9, 11), "descricao": "TED RECEBIDA",
                 "documento": "", "valor": D("2000.00"),
                 "conciliado": False, "observacao": ""}]}


def test_a_planilha_traz_a_marca_e_a_anotacao_junto(banco_conc):
    """⚠️ Trazer só os números e deixar o dono remarcar dois anos de
    conciliação tornaria a importação inútil."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()

    feito = conciliacao.importar_da_planilha(conta_id, aba_falsa(), "TESTE")
    assert feito["gravadas"] == 2

    linhas = {l["descricao"]: l for l in conciliacao.listar({"conta_id": conta_id})}
    assert linhas["PIX FULANO"]["conciliado"] is True
    assert linhas["PIX FULANO"]["observacao"] == "Obs. 1: conferir"
    assert linhas["PIX FULANO"]["origem"] == "planilha"
    assert linhas["TED RECEBIDA"]["conciliado"] is False


def test_reimportar_a_mesma_aba_nao_duplica(banco_conc):
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa(), "T")
    de_novo = conciliacao.importar_da_planilha(conta_id, aba_falsa(), "T")

    assert de_novo["gravadas"] == 0
    assert de_novo["repetidas"] == 2
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 2


def test_dois_pagamentos_iguais_no_mesmo_dia_na_PLANILHA_sao_dois(banco_conc):
    from app.apps.analisesps import conciliacao
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    duas = [{"data": dt.date(2026, 9, 10), "descricao": "PIX FULANO",
             "documento": "", "valor": D("-1500.00"), "conciliado": False,
             "observacao": ""}] * 2

    conciliacao.importar_da_planilha(conta_id, aba_falsa(duas), "T")
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 2


def test_o_OFX_ADOTA_a_linha_da_planilha_em_vez_de_duplicar(banco_conc):
    """⚠️ O PROBLEMA QUE SÓ APARECE NA SEGUNDA SEMANA. O dono importa a
    planilha (anos de histórico anotado) e depois solta um OFX do mesmo
    período. As duas linhas são o MESMO lançamento — a do banco tem FITID, a
    da planilha não. Sem isto, o extrato duplicaria inteiro, e a cópia nova
    viria SEM a anotação dele."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa(), "T")

    extrato = ofx([("20260910", "-1500.00", "A1", "PIX DES: FULANO"),
                   ("20260911", "2000.00", "A2", "TED RECEBIDA")])
    feito = conciliacao.importar(conta_id, conciliacao_ofx.ler(extrato),
                                 "set.ofx", "T")

    assert feito["adotadas"] == 2
    assert feito["gravadas"] == 0
    # Continuam duas linhas, e a anotação e a marca sobreviveram.
    linhas = conciliacao.listar({"conta_id": conta_id})
    assert len(linhas) == 2
    anotada = [l for l in linhas if l["observacao"]][0]
    assert anotada["observacao"] == "Obs. 1: conferir"
    assert anotada["conciliado"] is True


def test_depois_de_adotada_a_linha_nao_e_adotada_de_novo(banco_conc):
    """Um segundo OFX com outro lançamento igual em data e valor não pode
    roubar a linha que o primeiro já casou.

    ⚠️ O "outro lançamento" tem de ser OUTRO de verdade: outro histórico. Até
    29/09/2026 este teste usava o mesmo histórico e só trocava o FITID — e isso
    era a mesma transação vista em dois downloads do Bradesco, que agora entra
    uma vez só (ver `conciliacao_ofx.identidade_da_linha`)."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa(), "T")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260910", "-1500.00", "A1", "PIX FULANO")])), "um.ofx", "T")

    segundo = conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260910", "-1500.00", "B9", "PIX BELTRANO")])), "dois.ofx", "T")

    assert segundo["adotadas"] == 0
    assert segundo["gravadas"] == 1
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 3


def test_reimportar_PREENCHE_a_observacao_que_faltou(banco_conc):
    """⚠️ A primeira importação de verdade trouxe as linhas SEM observação (um
    defeito de leitura, corrigido em 24/09/2026). Sem isto, o dono teria de
    apagar tudo e recomeçar para recuperar dois anos de anotação."""
    from app.apps.analisesps import conciliacao
    from decimal import Decimal as D
    conta_id = conta_de_teste()

    sem_obs = aba_falsa([{"data": dt.date(2026, 9, 10), "descricao": "PIX",
                          "documento": "", "valor": D("-100.00"),
                          "conciliado": False, "observacao": ""}])
    conciliacao.importar_da_planilha(conta_id, sem_obs, "T")

    com_obs = aba_falsa([{"data": dt.date(2026, 9, 10), "descricao": "PIX",
                          "documento": "946047", "valor": D("-100.00"),
                          "conciliado": True,
                          "observacao": "coluna H: falta nota"}])
    de_novo = conciliacao.importar_da_planilha(conta_id, com_obs, "T")

    assert de_novo["gravadas"] == 0        # não é linha nova
    assert de_novo["repetidas"] == 1
    linha = conciliacao.listar({"conta_id": conta_id})[0]
    assert linha["observacao"] == "coluna H: falta nota"
    assert linha["conciliado"] is True


def test_reimportar_NAO_APAGA_o_que_foi_escrito_no_sistema(banco_conc):
    """⚠️ A observação que ele escreveu AQUI vale mais que a da planilha, e
    desmarcar o que ele conferiu no sistema porque a planilha está atrasada
    seria pior do que não importar nada."""
    from app.apps.analisesps import conciliacao
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    aba = aba_falsa([{"data": dt.date(2026, 9, 10), "descricao": "PIX",
                      "documento": "", "valor": D("-100.00"),
                      "conciliado": False, "observacao": "da planilha"}])
    conciliacao.importar_da_planilha(conta_id, aba, "T")

    linha = conciliacao.listar({"conta_id": conta_id})[0]
    conciliacao.anotar(linha["id"], "o que EU escrevi aqui", "MARCELO")
    conciliacao.marcar([linha["id"]], True, "MARCELO")

    conciliacao.importar_da_planilha(conta_id, aba, "T")

    depois = conciliacao.listar({"conta_id": conta_id})[0]
    assert depois["observacao"] == "o que EU escrevi aqui"
    assert depois["conciliado"] is True          # a planilha não desmarcou


# ---------------------------------------------------------------------------
# O SALDO INICIAL — por que o saldo "não batia"
# ---------------------------------------------------------------------------
def test_o_saldo_comeca_no_saldo_inicial_da_conta(banco_conc):
    """⚠️ O extrato importado começa num dia qualquer — o dia em que a planilha
    dele começou. Tudo o que a conta movimentou antes disso não existe aqui, e
    o saldo ficava errado exatamente do tamanho do que veio antes. Foi o que
    ele viu: *"o saldo não está batendo de uma determinada conta"*."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste(saldo_inicial="100.000,00",
                              saldo_inicial_em="31/08/2026")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-1000.00", "A1"), ("20260902", "500.00", "A2")])),
        "x.ofx", "T")

    assert conciliacao.saldo_da_conta(conta_id) == D("99500.00")


def test_o_que_e_anterior_a_data_do_saldo_inicial_NAO_conta_duas_vezes(banco_conc):
    """⚠️ "No dia 31/08 a conta tinha 100 mil" quer dizer o saldo NO FIM
    daquele dia. Somar de novo os lançamentos daquele dia contaria o mesmo
    dinheiro duas vezes — e o erro seria silencioso."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste(saldo_inicial="100.000,00",
                              saldo_inicial_em="31/08/2026")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260830", "-9999.00", "VELHO"),   # antes: já está no saldo inicial
        ("20260831", "-8888.00", "DIA"),     # no dia: idem
        ("20260901", "-1000.00", "A1")])), "x.ofx", "T")

    assert conciliacao.saldo_da_conta(conta_id) == D("99000.00")


def test_a_coluna_saldo_da_lista_concorda_com_o_numero_do_topo(banco_conc):
    """Se discordassem, não haveria como saber em qual acreditar."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste(saldo_inicial="100.000,00",
                              saldo_inicial_em="31/08/2026")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-1000.00", "A1"), ("20260902", "500.00", "A2")])),
        "x.ofx", "T")

    # Desde 02/10/2026 a mais nova vem por ÚLTIMO, como no extrato do banco.
    linhas = conciliacao.listar({"conta_id": conta_id})
    assert linhas[-1]["saldo"] == conciliacao.saldo_da_conta(conta_id)
    assert [l["data"] for l in linhas] == sorted(l["data"] for l in linhas)


def test_a_pagina_1_sao_os_ULTIMOS_200_com_o_mais_recente_no_fim(banco_conc,
                                                                  monkeypatch):
    """O dono, 02/10/2026: *"exibir os últimos 200 lançamentos (…) o mais
    recente ao final da tela pra casar com a visualização do extrato"*."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    monkeypatch.setattr(conciliacao, "POR_PAGINA", 2)
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-1.00", "A1"), ("20260902", "-2.00", "A2"),
        ("20260903", "-3.00", "A3")])), "x.ofx", "T")
    pagina1 = conciliacao.listar({"conta_id": conta_id}, 1)
    assert [l["data"].day for l in pagina1] == [2, 3], "os últimos, em ordem crescente"
    assert [l["data"].day for l in conciliacao.listar({"conta_id": conta_id}, 2)] == [1]
    # A ORDEM É ESCOLHA DELE (06/10/2026): "mais recente em cima" mostra a mesma
    # página ao contrário — e o saldo de cada linha continua o dela.
    em_cima = conciliacao.listar({"conta_id": conta_id,
                                  "ordem": conciliacao.ORDEM_RECENTE_EM_CIMA}, 1)
    assert [l["data"].day for l in em_cima] == [3, 2]
    assert [l["saldo"] for l in em_cima] == [l["saldo"] for l in pagina1][::-1]


def test_sem_saldo_inicial_nada_muda(banco_conc):
    """Quem não usar o campo continua com o comportamento de antes."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "-1000.00", "A1")])), "x.ofx", "T")
    assert conciliacao.saldo_da_conta(conta_id) == D("-1000.00")


# ---------------------------------------------------------------------------
# O PANORAMA — "no que eu não posso confiar"
# ---------------------------------------------------------------------------
def test_o_panorama_acha_o_BURACO_no_meio_do_extrato(banco_conc):
    """⚠️ É o coração da tela. Um mês sem lançamento ENTRE dois que têm quer
    dizer que o extrato pulou um pedaço — e o saldo dali para a frente está
    errado **sem ninguém saber**. O dono: *"está faltando os meses tais e
    tais"*."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20250115", "-100.00", "A1"),
        ("20250320", "-200.00", "A2")])), "x.ofx", "T")   # fevereiro falta

    linha = conciliacao.panorama(2025)["contas"][0]
    assert linha["buracos"] == [2]
    assert linha["buracos_nome"] == "fev"
    assert linha["recado"]["grau"] == "ruim"
    assert "fev" in linha["recado"]["texto"]


def test_buraco_e_MES_QUE_AINDA_NAO_VEIO_sao_coisas_diferentes(banco_conc):
    """⚠️ São problemas diferentes e o operador faz coisas diferentes com cada
    um. Misturá-los num "faltam 4 meses" esconderia o que importa."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20200115", "-100.00", "A1"),
        ("20200320", "-200.00", "A2")])), "x.ofx", "T")

    linha = conciliacao.panorama(2020)["contas"][0]
    assert linha["buracos"] == [2]                 # entre janeiro e março
    assert linha["nao_vieram"] == list(range(4, 13))   # depois de março


def test_o_atraso_e_medido_pelo_ULTIMO_LANCAMENTO_e_nao_pela_importacao(
        banco_conc):
    """⚠️ Importar hoje um extrato velho deixaria "importado há 0 dias" numa
    conta que continua sem o mês passado — a tela estaria mentindo."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20200115", "-100.00", "A1")])), "velho.ofx", "T")

    linha = conciliacao.panorama(2020)["contas"][0]
    assert linha["dias_sem_importar"] == 0          # importado agora
    assert linha["dias_sem_extrato"] > 1000         # mas o extrato é de 2020
    assert linha["recado"]["grau"] == "ruim"


def test_importado_agora_nunca_aparece_como_dias_NEGATIVOS(banco_conc):
    """⚠️ ESTE TESTE PEGOU UM DEFEITO DE VERDADE, e só entre 21h e meia-noite.

    A hora guardada pelo banco é UTC; a data da tela é de Brasília. Depois das
    21h (UTC-3), em UTC já é o dia seguinte — e a subtração dava **-1**, com a
    tela dizendo "importado há -1 dias". Quem lesse isso perderia a confiança
    no painel inteiro, e o defeito desaparecia sozinho de manhã.
    """
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20200115", "-100.00", "A1")])), "velho.ofx", "T")

    linha = conciliacao.panorama(2020)["contas"][0]
    assert linha["dias_sem_importar"] >= 0
    assert linha["dias_sem_extrato"] >= 0


def test_o_recado_diz_UMA_coisa_so_e_a_mais_urgente(banco_conc):
    """Listar tudo o que está imperfeito em cada conta faria a tela virar um
    mural que ninguém lê. A ordem é a do estrago."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    # Tem buraco E tem pendente: o buraco manda.
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20250115", "-100.00", "A1"),
        ("20250320", "-200.00", "A2")])), "x.ofx", "T")

    recado = conciliacao.panorama(2025)["contas"][0]["recado"]
    assert "faltam os meses" in recado["texto"]
    assert "por conciliar" not in recado["texto"]


def test_conta_em_dia_diz_que_esta_em_dia(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.horario import agora
    hoje = agora().date()
    conta_id = conta_de_teste(saldo_inicial="1.000,00",
                              saldo_inicial_em="01/01/2020")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        (hoje.strftime("%Y%m%d"), "-100.00", "A1")])), "hoje.ofx", "T")
    linhas = conciliacao.listar({"conta_id": conta_id})
    conciliacao.marcar([l["id"] for l in linhas], True, "T")

    linha = conciliacao.panorama(hoje.year)["contas"][0]
    assert linha["recado"]["grau"] == "bom"
    assert linha["recado"]["texto"] == "em dia"


def test_o_panorama_separa_entrada_saida_e_o_que_falta_por_conta(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20250115", "1000.00", "A1"), ("20250116", "-300.00", "A2")])),
        "x.ofx", "T")

    linha = conciliacao.panorama(2025)["contas"][0]
    assert linha["entradas"] == D("1000.00")
    assert linha["saidas"] == D("-300.00")
    assert linha["movimento"] == D("1300.00")
    assert linha["pendentes"] == 2
    assert linha["por_cento"] == 0


def test_o_resumo_conta_quantas_contas_precisam_de_alguem(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    uma = conta_de_teste()
    outra = conta_de_teste(nome="BB 1234", ofx_bankid="001", ofx_acctid="1234-5")
    conciliacao.importar(uma, conciliacao_ofx.ler(ofx([
        ("20250115", "-100.00", "A1"), ("20250320", "-200.00", "A2")])),
        "a.ofx", "T")
    conciliacao.importar(outra, conciliacao_ofx.ler(ofx(
        [("20250115", "-50.00", "B1")], banco="001", conta="1234-5")),
        "b.ofx", "T")

    resumo = conciliacao.panorama(2025)["resumo"]
    assert resumo["contas"] == 2
    assert resumo["com_buraco"] == 1
    assert resumo["sem_saldo_inicial"] == 2


def test_os_anos_com_movimento_saem_do_banco(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20240115", "-100.00", "A1"), ("20250320", "-200.00", "A2")])),
        "x.ofx", "T")
    assert conciliacao.anos_com_movimento() == [2025, 2024]


def test_a_conta_corrente_do_OMIE_e_guardada_e_lida(banco_conc):
    """⚠️ Sem ela nada é lançado — e ela mora na CONTA, nunca no tipo. Lançar
    uma tarifa do Bradesco dentro da conta do Santander é o erro mais caro
    possível aqui."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste(omie_conta_corrente="  1234567 ")

    conta = [c for c in conciliacao.contas() if c["id"] == conta_id][0]
    assert conta["omie_conta_corrente"] == 1234567

    conciliacao.gravar_conta({**conta, "omie_conta_corrente": "999"}, "T")
    de_novo = [c for c in conciliacao.contas() if c["id"] == conta_id][0]
    assert de_novo["omie_conta_corrente"] == 999


def test_lancar_no_OMIE_marca_a_linha_e_nao_deixa_lancar_de_novo(banco_conc):
    """⚠️ A trava de verdade é o OMIE recusar o código de integração repetido.
    Esta é a primeira: a linha já lançada nem chega a ser oferecida."""
    from app.apps.analisesps import (conciliacao, conciliacao_ofx,
                                     conciliacao_omie)
    conta_id = conta_de_teste(omie_conta_corrente="1234567", omie_fornecedor="111")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA BANCARIA")])), "x.ofx", "T")
    linha = conciliacao.listar({"conta_id": conta_id})[0]
    conta = [c for c in conciliacao.contas() if c["id"] == conta_id][0]

    tipo_id = conciliacao_omie.gravar_tipo(
        {"nome": "Tarifa", "palavras": "TARIFA",
         "codigo_categoria": "2.01.05", "codigo_cliente": 111}, "T")

    class ClienteFalso:
        def __init__(self):
            self.chamadas = []

        def _call(self, url, acao, param):
            self.chamadas.append((acao, param))
            return {"nCodLanc": 555}

    cli = ClienteFalso()
    plano = conciliacao_omie.planejar([linha], conta)
    assert len(plano["vai"]) == 1
    feito = conciliacao_omie.lancar(plano["vai"], "MARCELO", cli)

    assert feito["gravados"] == 1
    # ⚠️ UMA CHAMADA SÓ desde 29/09/2026: lançamento de conta corrente, sem baixa.
    assert [a for a, _ in cli.chamadas] == ["IncluirLancCC"]

    # A linha ficou marcada, e um novo plano não a oferece mais.
    de_novo = conciliacao.listar({"conta_id": conta_id})[0]
    campos = conciliacao_omie.planejar([{**de_novo, "omie_codigo": 555}], conta)
    assert campos["vai"] == []
    assert "já foi lançada" in campos["nao_vai"][0]["motivo"]
    assert tipo_id


def test_o_lancamento_QUE_FALHA_vira_pendencia(banco_conc):
    """⚠️ ESTE TESTE MUDOU EM 29/09/2026, junto com a regra que ele testava.

    Ele cobria "título criado e baixa falhando" — o estado que o dono encontrou na
    tela, com o recado "dê a baixa por lá" e um 404 na URL da baixa. Esse estado
    deixou de existir: a linha do extrato virou lançamento de conta corrente, que
    não tem título em aberto nem baixa.

    O que continua valendo, e é o que importa: **o que falha vira pendência**, com o
    erro do OMIE inteiro, para ninguém precisar descobrir sozinho que ficou coisa
    pelo caminho."""
    from app.apps.analisesps import (conciliacao, conciliacao_ofx,
                                     conciliacao_omie)
    conta_id = conta_de_teste(omie_conta_corrente="1234567", omie_fornecedor="111")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA BANCARIA")])), "x.ofx", "T")
    linha = conciliacao.listar({"conta_id": conta_id})[0]
    conta = [c for c in conciliacao.contas() if c["id"] == conta_id][0]
    conciliacao_omie.gravar_tipo(
        {"nome": "Tarifa", "palavras": "TARIFA",
         "codigo_categoria": "2.01.05", "codigo_cliente": 111}, "T")

    class ClienteQueRecusa:
        def _call(self, url, acao, param):
            raise RuntimeError("conta corrente bloqueada")

    plano = conciliacao_omie.planejar([linha], conta)
    feito = conciliacao_omie.lancar(plano["vai"], "T", ClienteQueRecusa())

    assert feito["gravados"] == 0
    assert len(feito["falhas"]) == 1
    assert "conta corrente bloqueada" in feito["falhas"][0]["erro"]

    pendentes = conciliacao_omie.pendencias()
    assert len(pendentes) == 1
    assert pendentes[0]["omie_situacao"] == "falhou"


def test_a_linha_lancada_GUARDA_o_numero_e_a_hora(banco_conc):
    """⚠️ *"Não fica nenhuma informação na tabela dizendo que aquela tarifa foi
    lançada, precisa pra não ser lançada novamente."* (dono, 29/09/2026)

    A informação era gravada e a LISTA não a trazia. Este caso trava as duas
    pontas: o que é gravado e o que a listagem devolve."""
    from app.apps.analisesps import (conciliacao, conciliacao_ofx,
                                     conciliacao_omie)
    conta_id = conta_de_teste(omie_conta_corrente="1234567", omie_fornecedor="111")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA BANCARIA")])), "x.ofx", "T")
    linha = conciliacao.listar({"conta_id": conta_id})[0]
    assert linha["omie_situacao"] == "", "ainda não foi lançada"
    assert linha["omie_codigo"] is None

    conta = [c for c in conciliacao.contas() if c["id"] == conta_id][0]
    conciliacao_omie.gravar_tipo(
        {"nome": "Tarifa", "palavras": "TARIFA",
         "codigo_categoria": "2.01.05", "codigo_cliente": 111}, "T")

    class ClienteOK:
        def _call(self, url, acao, param):
            return {"nCodLanc": 4321}

    plano = conciliacao_omie.planejar([linha], conta)
    conciliacao_omie.lancar(plano["vai"], "MARCELO", ClienteOK())

    depois = conciliacao.listar({"conta_id": conta_id})[0]
    assert depois["omie_situacao"] == "gravado"
    assert depois["omie_codigo"] == 4321
    assert depois["omie_por"] == "MARCELO"
    assert depois["omie_em"] is not None


@pytest.mark.parametrize("filtro,esperado,porque", [
    ({"historico": "pix"}, 1, "só o que tem PIX no histórico"),
    ({"documento": "41024"}, 1, "só o do documento 41024"),
    ({"observacao": "nilo"}, 1, "só o que foi anotado"),
    ({"entrada": "1000"}, 1, "a entrada de 1.000"),
    ({"saida": "300"}, 1, "a saída de 300"),
    ({"entrada": "300"}, 0, "300 saiu, não entrou"),
    ({"historico": "pix", "observacao": "nilo"}, 0,
     "as duas caixinhas juntas, e nada casa as duas"),
])
def test_o_filtro_de_cada_COLUNA_recorta_so_a_dela(banco_conc, filtro,
                                                   esperado, porque):
    """⚠️ Procurar "pix" no histórico e procurar "pix" na observação são
    perguntas diferentes. Quem digita embaixo de um título quer aquela coluna
    — e duas caixinhas preenchidas se somam, não se substituem."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "1000.00", "A1", "TED RECEBIDA"),
        ("20260902", "-300.00", "A2", "PAGAMENTO PIX FULANO")])), "x.ofx", "T")
    # ⚠️ A LISTA VEM DA MAIS NOVA PARA A MAIS VELHA, e a anotação precisa cair
    # na linha CERTA — na primeira versão deste teste ela caiu na do PIX, e o
    # caso das "duas caixinhas juntas" passou a casar uma linha. O código
    # estava certo; o dado do teste é que estava trocado.
    por_descricao = {l["descricao"]: l
                     for l in conciliacao.listar({"conta_id": conta_id})}
    da_ted = por_descricao["TED RECEBIDA"]
    from app.apps.analisesps.db import conexao
    with conexao() as con:
        con.execute("UPDATE analisesps.conciliacao_extrato SET documento='41024'"
                    " WHERE id = ?", (da_ted["id"],))
        con.commit()
    conciliacao.anotar(da_ted["id"], "conferir com o Nilo", "T")

    achadas = conciliacao.listar(dict({"conta_id": conta_id}, **filtro))
    assert len(achadas) == esperado, porque


# ---------------------------------------------------------------------------
# ⚠️ O RELATÓRIO DA CONFERÊNCIA MENTIA — 24/09/2026
#
# O dono achou com um caso concreto: *"a leitura disse que nada no extrato
# havia sido importado, mas veja: 01/09/2026 PAGTO ELETRON COBRANCA
# 1423835099 −3.313,21 — e a importação da planilha tem essa mesma linha."*
#
# As duas estavam certas e a CONFERÊNCIA é que errava: a linha da planilha tem
# identidade própria (sem FITID), a do OFX tem outra, e olhando só a
# identidade a conferência via "não existe" e contava como NOVA — quando na
# gravação ela seria ADOTADA, não criada.
#
# O resultado final estava certo; o número estava errado. Mas um relatório que
# diz "47 novos" e grava 3 destrói a confiança na tela inteira — e é esta tela
# que existe para responder "o que falta importar?".
#
# ⚠️ E AQUI ELE TAMBÉM ME CORRIGIU: eu cheguei a trocar o casamento para
# "valor em módulo, e o banco decide o sinal", achando que havia erro de
# sinal. *"A do sistema está no canto certo e está em vermelho, é débito."* O
# que ele viu positivo era a coluna SAÍDA da tela, que mostra sem o sinal de
# propósito. A troca foi desfeita — casar por módulo faria o OFX de uma saída
# adotar uma ENTRADA de mesmo valor no mesmo dia e virar o sinal dela.
# ---------------------------------------------------------------------------
def test_a_conferencia_conta_a_parte_o_que_vem_da_planilha(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 9, 1),
         "descricao": "PAGTO ELETRON COBRANCA 1423835099", "documento": "",
         "valor": D("-3313.21"), "conciliado": True,
         "observacao": "conferir"}]), "T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-3313.21", "A1", "PAGTO ELETRON COBRANCA 1423835099"),
        ("20260902", "-50.00", "A2", "OUTRA COISA")])))

    assert conferido["adotaveis"] == 1
    assert len(conferido["novas"]) == 1        # só a de 02/09
    assert conferido["ja_estavam"] == 0


def test_a_linha_ADOTADA_nao_aparece_como_sumida_do_extrato(banco_conc):
    """⚠️ A MESMA LINHA NOS DOIS LUGARES — achado pelo dono em 25/09/2026.

    Ele soltou um OFX e leu, no mesmo relatório:

        "Outros 110 já estão aqui vindos da planilha"
        "Atenção: 110 linha(s) que estão aqui e NÃO vêm neste extrato"

    com a MESMA linha nas duas listas (PAGAMENTO PIX CEDISA de 11/09, entre
    outras). As duas usavam réguas diferentes para a mesma pergunta: a
    primeira casa por data e valor; a segunda comparava pela IMPRESSÃO, que é
    a identidade do arquivo do banco — e a linha vinda da planilha nunca casa
    com nenhuma impressão do OFX.

    O estrago não é o número: é que esta lista existe para acusar linha
    digitada errada ou lançamento estornado, e afogar as poucas de verdade no
    meio de centenas de falsas faz ninguém ler a lista de novo.
    """
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        # esta vem no extrato: vai ser ADOTADA, e não pode constar como sumida
        {"data": dt.date(2026, 9, 11), "descricao": "PAGAMENTO PIX CEDISA",
         "documento": "", "valor": D("-26872.32"), "conciliado": True,
         "observacao": ""},
        # esta NÃO vem no extrato: é a única que a lista deve acusar
        {"data": dt.date(2026, 9, 11), "descricao": "DIGITADA ERRADA",
         "documento": "", "valor": D("-999.99"), "conciliado": False,
         "observacao": ""}]), "T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(ofx(
        [("20260911", "-26872.32", "A1", "PAGAMENTO PIX 27244680000145 CEDISA")],
        ini="20260910", fim="20260925")))

    assert conferido["adotaveis"] == 1
    descricoes = [l["descricao"] for l in conferido["so_aqui"]]
    assert "PAGAMENTO PIX CEDISA" not in descricoes, (
        "a linha que vai ser adotada não pode aparecer como sumida do extrato")
    assert descricoes == ["DIGITADA ERRADA"]


def test_so_aqui_continua_acusando_o_que_de_fato_sumiu(banco_conc):
    """O outro lado: consertar o falso positivo não pode ter apagado a lista.
    Ela é o que acusa linha digitada errada e lançamento estornado."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 9, 11), "descricao": "SO NA PLANILHA",
         "documento": "", "valor": D("-123.45"), "conciliado": False,
         "observacao": ""}]), "T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(ofx(
        [("20260912", "-500.00", "B1", "OUTRA COISA")],
        ini="20260910", fim="20260925")))

    assert [l["descricao"] for l in conferido["so_aqui"]] == ["SO NA PLANILHA"]


def test_com_DUAS_iguais_e_o_extrato_trazendo_UMA_a_outra_e_acusada(banco_conc):
    """A régua fina: cada linha da planilha casa uma vez, então a segunda
    continua sendo cobrada — e é a linha CERTA que sobra na lista."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 9, 11), "descricao": "PIX REPETIDO",
         "documento": "", "valor": D("-100.00"), "conciliado": False,
         "observacao": ""},
        {"data": dt.date(2026, 9, 11), "descricao": "PIX REPETIDO",
         "documento": "", "valor": D("-100.00"), "conciliado": False,
         "observacao": ""}]), "T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(ofx(
        [("20260911", "-100.00", "C1", "PIX REPETIDO")],
        ini="20260910", fim="20260925")))

    assert conferido["adotaveis"] == 1
    assert len(conferido["so_aqui"]) == 1, (
        "uma casou e some da lista; a outra continua sendo cobrada")


def test_o_que_a_conferencia_promete_e_o_que_a_gravacao_faz(banco_conc):
    """⚠️ A prova de que o relatório não mente mais: o número que ele lê antes
    tem de ser o que acontece depois."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 9, 1), "descricao": "PAGTO", "documento": "",
         "valor": D("-3313.21"), "conciliado": False, "observacao": ""}]), "T")

    arquivo = ofx([("20260901", "-3313.21", "A1", "PAGTO"),
                   ("20260902", "-50.00", "A2", "OUTRA")])
    prometido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(arquivo))
    feito = conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo),
                                 "x.ofx", "T")

    assert len(prometido["novas"]) == feito["gravadas"]
    assert prometido["adotaveis"] == feito["adotadas"]
    assert len(conciliacao.listar({"conta_id": conta_id})) == 2


def test_duas_linhas_iguais_com_a_planilha_tendo_UMA(banco_conc):
    """⚠️ Cada linha da planilha casa UMA vez. Dois débitos iguais no mesmo
    dia, com a planilha tendo trazido só um, têm de dar "1 adotável e 1 nova"
    — e não "2 adotáveis", que faria a conferência prometer menos do que grava.
    """
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 9, 1), "descricao": "PIX", "documento": "",
         "valor": D("-1500.00"), "conciliado": False, "observacao": ""}]), "T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-1500.00", "", "PIX FULANO"),
        ("20260901", "-1500.00", "", "PIX FULANO")])))

    assert conferido["adotaveis"] == 1
    assert len(conferido["novas"]) == 1


def test_o_casamento_e_por_valor_EXATO_e_nao_por_modulo(banco_conc):
    """⚠️ Desfiz o casamento por módulo que eu tinha acabado de fazer: com ele,
    o OFX de uma SAÍDA de 100 adotaria uma ENTRADA de 100 do mesmo dia e
    viraria o sinal dela — trocando um lançamento verdadeiro por outro, em
    silêncio."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 9, 1), "descricao": "ENTRADA DE VERDADE",
         "documento": "", "valor": D("100.00"), "conciliado": False,
         "observacao": "não me toque"}]), "T")

    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "-100.00", "A1", "SAIDA")])), "x.ofx", "T")

    linhas = {l["descricao"]: l for l in conciliacao.listar({"conta_id": conta_id})}
    assert len(linhas) == 2, "a entrada foi adotada pela saída e virou de sinal"
    assert linhas["ENTRADA DE VERDADE"]["valor"] == D("100.00")


# ---------------------------------------------------------------------------
# DESFAZER UMA IMPORTAÇÃO
#
# *"Tem que ter alguma forma de retroceder um erro, né?"*
# ---------------------------------------------------------------------------
def test_desfazer_um_OFX_tira_so_o_que_AQUELE_arquivo_trouxe(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    primeiro = conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "-100.00", "A1")])), "um.ofx", "T")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260902", "-200.00", "B1")])), "dois.ofx", "T")

    feito = conciliacao.desfazer(conta_id, arquivo_id=primeiro["arquivo_id"],
                                 quem="MARCELO")

    assert feito["apagadas"] == 1
    restantes = conciliacao.listar({"conta_id": conta_id})
    assert len(restantes) == 1
    assert restantes[0]["valor"] == Decimal("-200.00")


def test_desfazer_NAO_apaga_o_que_ja_foi_para_o_OMIE(banco_conc):
    """⚠️ Lá fora existe um título com aquele número. Sumir com a linha daqui
    deixaria o OMIE com um lançamento que nada mais explica."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import conexao
    conta_id = conta_de_teste()
    feito_import = conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-100.00", "A1"), ("20260902", "-200.00", "A2")])),
        "x.ofx", "T")
    linha = conciliacao.listar({"conta_id": conta_id})[0]
    with conexao() as con:
        con.execute("UPDATE analisesps.conciliacao_extrato "
                    "   SET omie_codigo = 555 WHERE id = ?", (linha["id"],))
        con.commit()

    feito = conciliacao.desfazer(conta_id,
                                 arquivo_id=feito_import["arquivo_id"],
                                 quem="T")

    assert feito["apagadas"] == 1
    assert feito["ficaram_no_omie"] == 1
    restantes = conciliacao.listar({"conta_id": conta_id})
    assert len(restantes) == 1
    assert restantes[0]["id"] == linha["id"]


def test_o_desfazer_CONTA_ANTES_o_que_vai_sumir(banco_conc):
    """⚠️ Conciliado e observação são trabalho de gente. Ele decide sabendo."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    feito_import = conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-100.00", "A1"), ("20260902", "-200.00", "A2")])),
        "x.ofx", "T")
    linhas = conciliacao.listar({"conta_id": conta_id})
    conciliacao.marcar([linhas[0]["id"]], True, "T")
    conciliacao.anotar(linhas[1]["id"], "pendência", "T")

    antes = conciliacao.o_que_o_desfazer_apaga(
        conta_id, arquivo_id=feito_import["arquivo_id"])

    assert antes["quantas"] == 2
    assert antes["conciliadas"] == 1
    assert antes["anotadas"] == 1
    # E nada foi apagado só por perguntar.
    assert len(conciliacao.listar({"conta_id": conta_id})) == 2


def test_desfazer_a_planilha_nao_leva_o_que_veio_do_OFX(banco_conc):
    """Desfazer uma aba tira o que a planilha trouxe — não o extrato do banco."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 1, 5), "descricao": "DA PLANILHA",
         "documento": "", "valor": D("-50.00"), "conciliado": False,
         "observacao": ""}]), "T")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "-100.00", "A1")])), "x.ofx", "T")

    feito = conciliacao.desfazer(conta_id, aba="BD 7011", quem="T")

    assert feito["apagadas"] == 1
    restantes = conciliacao.listar({"conta_id": conta_id})
    assert len(restantes) == 1
    assert restantes[0]["origem"] == "ofx"


# ---------------------------------------------------------------------------
# O PANORAMA, SEGUNDA CAMADA — 24/09/2026
#
# *"O panorama das contas tá legal, mas eu tô achando ainda meio pobre."*
#
# ⚠️ E "mais coisa" não é mais número: total ninguém age sobre. O que entra
# aqui responde pergunta — onde o dinheiro está parado, o que está velho, quem
# está fazendo o trabalho.
# ---------------------------------------------------------------------------
def test_a_pendencia_VELHA_e_separada_da_de_ontem(banco_conc):
    """⚠️ Pendência de ontem é fila; de três meses atrás é problema. Somá-las
    num número só apagaria exatamente essa diferença."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.horario import agora
    from decimal import Decimal as D
    hoje = agora().date()
    velha = (hoje - dt.timedelta(days=200)).strftime("%Y%m%d")
    media = (hoje - dt.timedelta(days=60)).strftime("%Y%m%d")
    nova = hoje.strftime("%Y%m%d")

    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        (velha, "-5000.00", "A1"), (media, "-300.00", "A2"),
        (nova, "-10.00", "A3")])), "x.ofx", "T")

    fundo = conciliacao.panorama_do_ano(hoje.year)
    assert fundo["pendente_velha"] == 1
    assert fundo["pendente_velha_valor"] == D("-5000.00")
    assert fundo["pendente_media"] == 1
    assert fundo["pendente_mais_antiga"] == hoje - dt.timedelta(days=200)


def test_os_MAIORES_sem_conferencia_vem_primeiro(banco_conc):
    """⚠️ Uma pendência de R$ 200 mil não é igual a cem de R$ 2 mil. É onde o
    risco está concentrado."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-100.00", "A1", "PEQUENO"),
        ("20260902", "-200000.00", "A2", "GRANDE"),
        ("20260903", "50000.00", "A3", "MEDIO")])), "x.ofx", "T")

    maiores = conciliacao.panorama_do_ano(2026)["maiores_pendentes"]
    assert [m["descricao"] for m in maiores] == ["GRANDE", "MEDIO", "PEQUENO"]
    assert maiores[0]["valor"] == D("-200000.00")
    # E o que já foi conciliado sai da lista: ela é do que FALTA.
    linhas = {l["descricao"]: l for l in conciliacao.listar({"conta_id": conta_id})}
    conciliacao.marcar([linhas["GRANDE"]["id"]], True, "T")
    de_novo = conciliacao.panorama_do_ano(2026)["maiores_pendentes"]
    assert [m["descricao"] for m in de_novo] == ["MEDIO", "PEQUENO"]


def test_o_mes_a_mes_mostra_a_curva_e_nao_so_o_total(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260115", "1000.00", "A1"), ("20260116", "-300.00", "A2"),
        ("20260320", "-500.00", "A3")])), "x.ofx", "T")

    meses = {m["mes"]: m for m in conciliacao.panorama_do_ano(2026)["meses"]}
    assert meses[1]["entradas"] == D("1000.00")
    assert meses[1]["saidas"] == D("-300.00")
    assert meses[3]["saidas"] == D("-500.00")
    assert 2 not in meses            # fevereiro não teve movimento


def test_quem_conciliou_aparece_com_nome(banco_conc):
    """⚠️ Conciliação é trabalho de gente, e o gestor precisa saber se está
    tudo nas costas de uma pessoa."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "-100.00", "A1"), ("20260902", "-200.00", "A2")])),
        "x.ofx", "T")
    linhas = conciliacao.listar({"conta_id": conta_id})
    conciliacao.marcar([linhas[0]["id"]], True, "MARCELO")
    conciliacao.marcar([linhas[1]["id"]], True, "JAYNE")

    quem = {q["nome"]: q for q in conciliacao.panorama_do_ano(2026)["quem_conciliou"]}
    assert quem["MARCELO"]["quantas"] == 1
    assert quem["JAYNE"]["quantas"] == 1
    assert quem["MARCELO"]["ultima"] is not None


# ---------------------------------------------------------------------------
# O FORNECEDOR DO OMIE NA CONTA — 25/09/2026
# ---------------------------------------------------------------------------
def test_o_fornecedor_do_omie_grava_na_CRIACAO_da_conta(banco_conc):
    """⚠️ NA CRIAÇÃO, e não só na alteração. Foi exatamente esse o defeito do
    saldo inicial: o campo aceitava o número, a tela dizia que gravou, e o
    valor não estava lá. Uma vez basta para virar teste."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste(omie_fornecedor="7777")
    guardada = [c for c in conciliacao.contas() if c["id"] == conta_id][0]
    assert guardada["omie_fornecedor"] == 7777


def test_o_fornecedor_do_omie_grava_na_ALTERACAO(banco_conc):
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()
    assert conciliacao.contas()[0]["omie_fornecedor"] is None
    conciliacao.gravar_conta({"id": conta_id, "nome": "BD 7011",
                              "omie_fornecedor": "8888"}, quem="T")
    assert conciliacao.contas()[0]["omie_fornecedor"] == 8888


def test_o_fornecedor_aceita_o_codigo_com_lixo_em_volta(banco_conc):
    """A pessoa cola "cod. 7777" da tela do OMIE. Guardar o texto inteiro faria
    o lançamento falhar lá, com uma mensagem que não ajuda ninguém."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste(omie_fornecedor=" cod. 7.777 ")
    guardada = [c for c in conciliacao.contas() if c["id"] == conta_id][0]
    assert guardada["omie_fornecedor"] == 7777


def test_conta_sem_fornecedor_fica_NULA_e_nao_zero(banco_conc):
    """Zero é um código do OMIE que não existe; nulo é "não configurado". A
    diferença importa porque é ela que decide se vale a reserva do tipo."""
    from app.apps.analisesps import conciliacao
    conta_de_teste(omie_fornecedor="")
    assert conciliacao.contas()[0]["omie_fornecedor"] is None


# ---------------------------------------------------------------------------
# A ADOÇÃO TEM DE TER VOLTA — 25/09/2026
#
# Relato do dono: *"Ainda tá tendo alguma falha na detecção. Está se tentando
# colocar registro que já estão lançados. BD 50024 · Li 1006 lançamento(s):
# 0 já estavam aqui e 1006 são novos."*
#
# O mecanismo: adotar uma linha da planilha grava nela a identidade do banco e
# o FITID. Desfazer a importação apagava só as linhas de origem 'ofx' — a
# adotada tem origem 'planilha' e FICAVA, carregando o FITID de um arquivo que
# acabou de ser apagado. Com FITID preenchido ela deixa de ser adotável, e com
# a identidade de um arquivo morto não é reconhecida: a importação seguinte a
# criava outra vez.
#
# Este bloco é o ciclo inteiro, que é o único jeito de provar que fechou.
# ---------------------------------------------------------------------------
def _uma_linha_de_planilha(data, valor, descricao="PIX RECEBIDO SEFAZ"):
    return aba_falsa([{"data": data, "descricao": descricao, "documento": "",
                       "valor": valor, "conciliado": True,
                       "observacao": "conferido na planilha"}])


def test_adotar_guarda_a_identidade_de_planilha_para_poder_voltar(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(
        conta_id, _uma_linha_de_planilha(dt.date(2026, 9, 1), D("2407.68")), "T")
    antes = consultar_um(
        "SELECT impressao FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))[0]

    lido = conciliacao_ofx.ler(ofx([("20260901", "2407.68", "FIT-1",
                                     "PIX RECEBIDO REM: SECRETARIA DA FAZENDA")]))
    feito = conciliacao.importar(conta_id, lido, "extrato.ofx", "T")
    assert feito["adotadas"] == 1

    depois = consultar_um(
        "SELECT impressao_planilha, arquivo_id, fitid "
        "  FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))
    assert depois[0] == antes, "a identidade de planilha tem de ficar guardada"
    assert depois[1] == feito["arquivo_id"], "faltou anotar quem adotou"
    assert depois[2] == "FIT-1"


def test_desfazer_DEVOLVE_a_linha_da_planilha_em_vez_de_deixa_la_presa(banco_conc):
    """O coração do defeito. Depois de desfazer, a linha tem de estar como
    antes: sem FITID e com a identidade de planilha de volta."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(
        conta_id, _uma_linha_de_planilha(dt.date(2026, 9, 1), D("2407.68")), "T")
    antes = consultar_um(
        "SELECT impressao FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))[0]

    lido = conciliacao_ofx.ler(ofx([("20260901", "2407.68", "FIT-1", "PIX SEFAZ")]))
    feito = conciliacao.importar(conta_id, lido, "extrato.ofx", "T")

    desfeito = conciliacao.desfazer(conta_id, feito["arquivo_id"], quem="T")
    assert desfeito["devolvidas"] == 1

    linha = consultar_um(
        "SELECT impressao, fitid, impressao_planilha, arquivo_id, conciliado, "
        "       observacao FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))
    assert linha[0] == antes, "a identidade de planilha não voltou"
    assert linha[1] == "", "ficou com o FITID de um arquivo apagado"
    assert linha[2] == ""
    assert linha[3] is None
    # O trabalho de gente não é tocado: marcar e anotar não vieram do arquivo.
    assert linha[4] is True
    assert "conferido na planilha" in (linha[5] or "")


def test_depois_de_desfazer_o_MESMO_extrato_volta_a_ser_adotado(banco_conc):
    """⚠️ ESTE É O TESTE QUE PROVA O QUE O DONO VIU. Sem a devolução, aqui dava
    "1 nova" e a linha entrava em duplicidade — duas linhas do mesmo
    lançamento, e o saldo passando a divergir do banco em silêncio."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(
        conta_id, _uma_linha_de_planilha(dt.date(2026, 9, 1), D("2407.68")), "T")

    arquivo = ofx([("20260901", "2407.68", "FIT-1", "PIX SEFAZ")])
    feito = conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo), "e.ofx", "T")
    conciliacao.desfazer(conta_id, feito["arquivo_id"], quem="T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(arquivo))
    assert conferido["adotaveis"] == 1, "voltou a contar como NOVA — duplicaria"
    assert len(conferido["novas"]) == 0
    assert conferido["presas"] == []

    de_novo = conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo), "e.ofx", "T")
    assert de_novo["adotadas"] == 1
    assert de_novo["gravadas"] == 0
    quantas = consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato WHERE conta_id = ?",
        (conta_id,))[0]
    assert quantas == 1, f"duplicou: {quantas} linhas para um lançamento só"


def test_a_linha_PRESA_e_acusada_antes_de_deixar_gravar(banco_conc):
    """O aviso que faltava na tela. Uma linha da planilha com FITID de outro
    arquivo não é reconhecida nem adotável — e gravar duplicaria."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import conexao
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(
        conta_id, _uma_linha_de_planilha(dt.date(2026, 9, 1), D("2407.68")), "T")
    # O estado herdado: adotada por um arquivo antigo, sem caminho de volta
    # (é como ficavam as linhas adotadas antes da migração 026).
    with conexao() as con:
        con.execute(
            "UPDATE analisesps.conciliacao_extrato "
            "   SET fitid = 'FIT-VELHO', impressao = 'digital-de-arquivo-morto' "
            " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))
        con.commit()

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "2407.68", "FIT-NOVO", "PIX SEFAZ")])))

    assert len(conferido["novas"]) == 1      # é o que ela seria: duplicidade
    assert conferido["adotaveis"] == 0
    assert len(conferido["presas"]) == 1, "a tela deixaria duplicar sem avisar"
    assert conferido["presas"][0]["valor"] == D("2407.68")


def test_soltar_as_presas_devolve_a_identidade_e_a_adocao_volta_a_funcionar(banco_conc):
    """Conserta estrago já feito: as linhas adotadas antes da migração 026 não
    sabem quem as adotou, mas a identidade de planilha é reconstruível a partir
    dos dados da própria linha."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import conexao, consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(
        conta_id, _uma_linha_de_planilha(dt.date(2026, 9, 1), D("2407.68")), "T")
    original = consultar_um(
        "SELECT impressao FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))[0]
    with conexao() as con:
        con.execute(
            "UPDATE analisesps.conciliacao_extrato "
            "   SET fitid = 'FIT-VELHO', impressao = 'digital-de-arquivo-morto' "
            " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))
        con.commit()

    soltas = conciliacao.devolver_presas(conta_id, "T")
    assert soltas == {"devolvidas": 1, "conflitos": 0}
    assert consultar_um(
        "SELECT impressao FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))[0] == original

    arquivo = ofx([("20260901", "2407.68", "FIT-NOVO", "PIX SEFAZ")])
    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(arquivo))
    assert conferido["adotaveis"] == 1
    assert conferido["presas"] == []
    feito = conciliacao.importar(conta_id, conciliacao_ofx.ler(arquivo), "e.ofx", "T")
    assert feito["gravadas"] == 0 and feito["adotadas"] == 1
    assert consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato WHERE conta_id = ?",
        (conta_id,))[0] == 1


def test_soltar_duas_linhas_iguais_nao_bate_no_indice_unico(banco_conc):
    """Duas linhas idênticas da planilha têm identidades diferentes (a ordem da
    repetição entra nelas). Reconstruir sem respeitar a ordem faria a segunda
    receber a identidade da primeira e bater no índice único."""
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.db import conexao, consultar
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    duas = [{"data": dt.date(2026, 9, 1), "descricao": "PIX IGUAL",
             "documento": "", "valor": D("1500.00"), "conciliado": False,
             "observacao": ""} for _ in range(2)]
    conciliacao.importar_da_planilha(conta_id, aba_falsa(duas), "T")
    with conexao() as con:
        con.execute(
            "UPDATE analisesps.conciliacao_extrato SET fitid = 'X' "
            " WHERE conta_id = ? AND origem = 'planilha'", (conta_id,))
        con.commit()

    soltas = conciliacao.devolver_presas(conta_id, "T")
    assert soltas["devolvidas"] == 2, f"conflitos: {soltas}"
    marcas = [l[0] for l in consultar(
        "SELECT impressao FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? ORDER BY id", (conta_id,))]
    assert len(set(marcas)) == 2, "as duas receberam a mesma identidade"


def test_o_desfazer_conta_as_que_serao_DEVOLVIDAS_separado(banco_conc):
    """Se elas entrassem em "quantas", a tela avisaria que vai apagar linha da
    planilha — o que é falso, e faria qualquer um desistir de desfazer."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(
        conta_id, _uma_linha_de_planilha(dt.date(2026, 9, 1), D("2407.68")), "T")
    feito = conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "2407.68", "FIT-1", "PIX SEFAZ"),
        ("20260902", "-500.00", "FIT-2", "PAGTO ELETRON")])), "e.ofx", "T")
    assert feito["adotadas"] == 1 and feito["gravadas"] == 1

    conta = conciliacao.o_que_o_desfazer_apaga(conta_id, feito["arquivo_id"])
    assert conta["quantas"] == 1, "a adotada não é apagada, é devolvida"
    assert conta["devolvidas"] == 1


def test_o_sinal_trocado_na_planilha_e_ACUSADO_sem_ser_adotado(banco_conc):
    """⚠️ AVISA, NÃO JUNTA. A adoção casa por valor exato de propósito: casar
    por módulo faria uma entrada de 100 adotar uma saída de 100 e virar o sinal
    dela. Mas sem o aviso, uma aba importada com o sinal trocado aparece como
    "tudo novo" e a causa fica invisível até alguém gravar em duplicidade."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa([
        {"data": dt.date(2026, 9, 1), "descricao": "PIX RECEBIDO SEFAZ",
         "documento": "", "valor": D("-2407.68"),   # errado: é entrada
         "conciliado": False, "observacao": ""}]), "T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "2407.68", "FIT-1", "PIX RECEBIDO SEFAZ")])))

    assert conferido["adotaveis"] == 0, "juntou por módulo e viraria o sinal"
    assert len(conferido["novas"]) == 1
    assert len(conferido["sinal_trocado"]) == 1
    assert conferido["sinal_trocado"][0]["valor"] == D("-2407.68")


def test_sinal_igual_nao_e_confundido_com_sinal_trocado(banco_conc):
    """O aviso não pode disparar no caso normal, senão vira ruído e ninguém lê
    mais nenhum aviso desta tela."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(
        conta_id, _uma_linha_de_planilha(dt.date(2026, 9, 1), D("2407.68")), "T")

    conferido = conciliacao.conferir(conta_id, conciliacao_ofx.ler(
        ofx([("20260901", "2407.68", "FIT-1", "PIX RECEBIDO SEFAZ")])))

    assert conferido["adotaveis"] == 1
    assert conferido["sinal_trocado"] == []


# ---------------------------------------------------------------------------
# APAGAR UMA LINHA DO EXTRATO — 26/09/2026
#
# Pedido do dono, com a ressalva dele junto: *"era interessante a gente poder
# excluir um lançamento do extrato (…) e a exclusão tem uma confirmação, né?
# (…) Porque não é o certo estar excluindo linhas, mas…"*
#
# É a operação mais perigosa desta tela: o extrato é a cópia do que o banco
# diz, e uma linha que sai faz o saldo daqui deixar de bater com o banco — sem
# deixar rastro na conta, porque a linha sumiu.
# ---------------------------------------------------------------------------
def test_apagar_uma_linha_tira_ela_do_extrato_e_do_saldo(banco_conc):
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.db import consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    linha_id = conciliacao.acrescentar_a_mao(
        conta_id, dt.date(2026, 9, 1), "DUPLICADA POR FALHA", D("-1500.00"),
        quem="T")
    antes = conciliacao.saldo_da_conta(conta_id)

    feito = conciliacao.apagar_linha(linha_id, "veio duplicada da importação", "T")

    assert feito["apagadas"] == 1
    assert consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato WHERE id = ?",
        (linha_id,))[0] == 0
    assert conciliacao.saldo_da_conta(conta_id) == antes + D("1500.00")


def test_apagar_SEM_motivo_e_recusado(banco_conc):
    """⚠️ O MOTIVO NÃO É BUROCRACIA: quem olhar o saldo em março e vir que não
    bate com o banco precisa conseguir descobrir por quê. Sem ele, a única
    resposta possível é "alguém apagou uma linha em setembro"."""
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.db import consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    linha_id = conciliacao.acrescentar_a_mao(
        conta_id, dt.date(2026, 9, 1), "X", D("-10.00"), quem="T")

    for vazio in ("", "   ", None):
        with pytest.raises(conciliacao.ErroDaConciliacao) as erro:
            conciliacao.apagar_linha(linha_id, vazio, "T")
        assert "por que" in str(erro.value).lower()

    assert consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato WHERE id = ?",
        (linha_id,))[0] == 1, "apagou mesmo sem motivo"


def test_a_linha_JA_LANCADA_no_omie_nao_pode_ser_apagada(banco_conc):
    """Lá fora existe um título com aquele número. Sumir com a linha daqui
    deixaria o OMIE com um lançamento que nada mais explica, e ninguém
    descobriria a origem."""
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.db import conexao, consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    linha_id = conciliacao.acrescentar_a_mao(
        conta_id, dt.date(2026, 9, 1), "TARIFA", D("-9.00"), quem="T")
    with conexao() as con:
        con.execute("UPDATE analisesps.conciliacao_extrato "
                    "   SET omie_codigo = 987654 WHERE id = ?", (linha_id,))
        con.commit()

    conta = conciliacao.o_que_apagar_a_linha_leva(linha_id)
    assert conta["pode"] is False
    assert "987654" in conta["erro"]
    assert "OMIE" in conta["erro"]

    with pytest.raises(conciliacao.ErroDaConciliacao):
        conciliacao.apagar_linha(linha_id, "quero tirar", "T")
    assert consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato WHERE id = ?",
        (linha_id,))[0] == 1


def test_a_conferencia_antes_de_apagar_diz_o_que_a_linha_E(banco_conc):
    """A tela pergunta com informação, não no escuro: se estava conciliada, por
    quem, e se tem observação escrita."""
    from app.apps.analisesps import conciliacao
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    linha_id = conciliacao.acrescentar_a_mao(
        conta_id, dt.date(2026, 9, 1), "PIX FULANO", D("-1500.00"),
        observacao="conferido no banco", quem="T")
    conciliacao.marcar([linha_id], True, "MARCELO")

    conta = conciliacao.o_que_apagar_a_linha_leva(linha_id)

    assert conta["pode"] is True
    assert conta["data"] == "2026-09-01"
    assert conta["descricao"] == "PIX FULANO"
    # Vai para a tela em JSON: o valor sai como texto, para o navegador não
    # arredondar centavo nenhum no caminho.
    assert conta["valor"] == "-1500.00"
    assert conta["origem"] == "mao"
    assert conta["conciliado"] is True
    assert conta["conciliado_por"] == "MARCELO"
    assert conta["observacao"] == "conferido no banco"


def test_apagar_uma_linha_que_nao_existe_mais_responde_frase_e_nao_estouro(
        banco_conc):
    """Duas pessoas na mesma tela: a segunda clica no × de uma linha que a
    primeira já apagou."""
    from app.apps.analisesps import conciliacao

    conta = conciliacao.o_que_apagar_a_linha_leva(999999)
    assert conta["pode"] is False
    assert "não existe mais" in conta["erro"]

    with pytest.raises(conciliacao.ErroDaConciliacao):
        conciliacao.apagar_linha(999999, "qualquer", "T")


def test_apagar_as_MARCADAS_apaga_as_livres_e_recusa_a_lancada_no_omie(banco_conc):
    """14/10/2026 — "exclusão dos selecionados, ao lado do Lançar no OMIE". As
    travas são as da avulsa: a lançada no OMIE fica (e não segura as outras), e
    o motivo é obrigatório."""
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.db import conexao, consultar_um
    from decimal import Decimal as D

    conta_id = conta_de_teste()
    a = conciliacao.acrescentar_a_mao(conta_id, dt.date(2026, 9, 1), "DUP 1", D("-100.00"), quem="T")
    b = conciliacao.acrescentar_a_mao(conta_id, dt.date(2026, 9, 2), "DUP 2", D("-50.50"), quem="T")
    c = conciliacao.acrescentar_a_mao(conta_id, dt.date(2026, 9, 3), "NO OMIE", D("-9.00"), quem="T")
    conciliacao.marcar([a], True, "T")
    with conexao() as con:
        con.execute("UPDATE analisesps.conciliacao_extrato SET omie_codigo = 321 WHERE id = ?", (c,))
        con.commit()

    conta = conciliacao.o_que_apagar_as_linhas_leva([a, b, c, "x"])
    assert conta["pode"] and conta["quantas"] == 2 and conta["total"] == "-150.50"
    assert conta["conciliadas"] == 1
    assert [r["linha_id"] for r in conta["recusadas"]] == [c]

    with pytest.raises(conciliacao.ErroDaConciliacao):
        conciliacao.apagar_linhas([a, b], "  ", "T")
    assert consultar_um("SELECT count(*) FROM analisesps.conciliacao_extrato "
                        " WHERE conta_id = ?", (conta_id,))[0] == 3, "apagou sem motivo"

    feito = conciliacao.apagar_linhas([a, b, c], "duplicadas na importação", "T")
    assert feito["apagadas"] == 2
    assert [r["linha_id"] for r in feito["recusadas"]] == [c] and "OMIE" in feito["recusadas"][0]["erro"]
    restantes = consultar_um("SELECT array_agg(id) FROM analisesps.conciliacao_extrato "
                             " WHERE conta_id = ?", (conta_id,))[0]
    assert restantes == [c]


def test_a_TELA_tem_o_botao_e_a_rota_conta_antes_de_apagar(banco_conc, app):
    from app.apps.analisesps import conciliacao
    from decimal import Decimal as D
    from tests.test_analisesps_usuarios_banco import SENHA_MESTRE_OPERADOR

    conta_id = conta_de_teste()
    a = conciliacao.acrescentar_a_mao(conta_id, dt.date(2026, 9, 1), "DUP", D("-10.00"), quem="T")
    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})
        tela = cliente.get(f"/analisesps/conciliacao?conta_id={conta_id}").get_data(as_text=True)
        assert 'id="btn-excluir-sel"' in tela
        r = cliente.post("/analisesps/api/conciliacao/apagar-linhas", json={"ids": [a]}).get_json()
        assert r["ok"] and r["so_contei"] and r["quantas"] == 1
        r = cliente.post("/analisesps/api/conciliacao/apagar-linhas",
                         json={"ids": [a], "confirmar": True}).get_json()
        assert not r["ok"] and "por que" in r["erro"].lower()
        r = cliente.post("/analisesps/api/conciliacao/apagar-linhas",
                         json={"ids": [a], "confirmar": True, "motivo": "teste"}).get_json()
        assert r["ok"] and r["apagadas"] == 1


# ---------------------------------------------------------------------------
# "ONDE ESTÁ ESSE LANÇAMENTO?" — a busca que ignora todo filtro (29/09/2026)
#
# ⚠️ Ela existe porque "não importou" e "não estou vendo" são a mesma coisa na tela
# e coisas diferentes no banco. O dono disse duas vezes que o valor de 56.284,17 do
# extrato dele não havia entrado; eu refiz aquele arquivo com banco de verdade e as
# 53 linhas entram — mas não consegui responder à pergunta dele, porque eu não
# enxergo o banco dele. Isto enxerga.
# ---------------------------------------------------------------------------
def test_a_busca_geral_acha_em_QUALQUER_conta_e_ignora_o_filtro(banco_conc):
    from decimal import Decimal

    from app.apps.analisesps import conciliacao, conciliacao_ofx

    uma = conta_de_teste(nome="BD 7011", ofx_acctid="0007011-4")
    outra = conta_de_teste(nome="BD 50024", numero="50024",
                           ofx_acctid="0050024-0")
    conciliacao.importar(uma, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA")])), "a.ofx", "T")
    conciliacao.importar(outra, conciliacao_ofx.ler(
        ofx([("20260928", "56284.17", "B1", "TRANSF CC PARA CC PJ")],
            conta="0050024-0")), "b.ofx", "T")

    # Procurando a partir da PRIMEIRA conta, que não tem esse valor.
    achados = conciliacao.procurar_em_todas(valor=Decimal("56284.17"))
    assert len(achados) == 1
    assert achados[0]["conta"] == "BD 50024"
    assert achados[0]["arquivo"] == "b.ofx"


def test_a_busca_geral_casa_o_valor_em_MODULO(banco_conc):
    """⚠️ Quem procura um valor não sabe de cabeça o sinal com que ele foi
    gravado. Procurar 9,00 tem de achar a saída de -9,00."""
    from decimal import Decimal

    from app.apps.analisesps import conciliacao, conciliacao_ofx

    conta = conta_de_teste()
    conciliacao.importar(conta, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA")])), "a.ofx", "T")

    assert len(conciliacao.procurar_em_todas(valor=Decimal("9.00"))) == 1
    assert len(conciliacao.procurar_em_todas(valor=Decimal("-9.00"))) == 1


def test_a_busca_geral_acha_pelo_HISTORICO(banco_conc):
    from app.apps.analisesps import conciliacao, conciliacao_ofx

    conta = conta_de_teste()
    conciliacao.importar(conta, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA BANCARIA TRANSF PGTO PIX")])),
        "a.ofx", "T")

    assert len(conciliacao.procurar_em_todas(texto="pgto pix")) == 1
    assert len(conciliacao.procurar_em_todas(texto="boleto")) == 0


def test_a_busca_geral_SEM_criterio_devolve_vazio(banco_conc):
    """Sem valor e sem texto, devolver a tabela inteira seria um despejo de dados
    com cara de resposta."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx

    conta = conta_de_teste()
    conciliacao.importar(conta, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA")])), "a.ofx", "T")

    assert conciliacao.procurar_em_todas() == []
    assert conciliacao.procurar_em_todas(texto="   ") == []


def test_NAO_ACHAR_e_uma_resposta_e_nao_um_erro(banco_conc):
    """⚠️ É o caso que encerra a discussão: se a busca que ignora tudo não acha, a
    linha não está no banco — e o problema é a importação, não a tela."""
    from decimal import Decimal

    from app.apps.analisesps import conciliacao, conciliacao_ofx

    conta = conta_de_teste()
    conciliacao.importar(conta, conciliacao_ofx.ler(
        ofx([("20260910", "-9.00", "A1", "TARIFA")])), "a.ofx", "T")

    assert conciliacao.procurar_em_todas(valor=Decimal("56284.17")) == []


# ---------------------------------------------------------------------------
# 29/09/2026 — O FITID DO BRADESCO É UM CONTADOR DO ARQUIVO
#
# O dono trouxe o extrato de 29/09 e a transferência de R$ 56.284,17 "não
# importava": a conferência dizia "53 já estavam aqui e 0 são novos", e 36 das
# 53 nunca tinham entrado. O FITID de cada uma já existia no banco — vindo de
# OUTRA linha, de um download anterior, porque o Bradesco numera o FITID por
# arquivo (N10127, N1013B, N10151… de 22 em 22) e recomeça a cada download.
# E o contrário também: a mesma transação em dois downloads, com dois FITIDs,
# entrava duas vezes. Ver `conciliacao_ofx.identidade_da_linha`.
# ---------------------------------------------------------------------------
def _ler(transacoes, **kw):
    from app.apps.analisesps import conciliacao_ofx
    return conciliacao_ofx.ler(ofx(transacoes, **kw))


def test_o_download_seguinte_REUSA_os_fitids_e_nada_pode_sumir(banco_conc):
    """O de sexta e o de segunda usam N1013B e N10151 para coisas diferentes."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()
    sexta = [("20260925", "-0.35", "N1013B", "TARIFA BANCARIA TRANSF PGTO PIX"),
             ("20260925", "-100.00", "N10151", "PIX ENVIADO DES: POLICLINICA")]
    conciliacao.importar(conta_id, _ler(sexta), "sexta.ofx", "T")

    segunda = [("20260928", "56284.17", "N1013B", "TRANSF CC PARA CC PJ BWS"),
               ("20260928", "-700.00", "N10151", "PIX ENVIADO DES: HERALDO")]
    feito = conciliacao.importar(conta_id, _ler(segunda), "segunda.ofx", "T")

    assert feito["ja_estavam"] == 0, "o FITID reaproveitado escondeu linha nova"
    assert feito["gravadas"] == 2
    valores = [l["valor"] for l in conciliacao.listar({"conta_id": conta_id})]
    assert Decimal("56284.17") in valores
    assert len(valores) == 4


def test_a_MESMA_transacao_em_dois_downloads_entra_UMA_vez(banco_conc):
    """Os PIX de 146,00 e 4.616,22 que o dono viu em dobro."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()
    ana = ("20260928", "-146.00", "N1052D", "PIX QR CODE ESTATICO DES: ANA E G NOBRE")
    conciliacao.importar(conta_id, _ler([ana]), "a.ofx", "T")

    de_novo = [("20260928", "-146.00", "N10ABC", "PIX QR CODE ESTATICO DES: ANA E G NOBRE"),
               ("20260929", "-740.00", "N1059B", "PIX ENVIADO DES: FERMAD LTDA")]
    conferido = conciliacao.conferir(conta_id, _ler(de_novo))
    assert conferido["ja_estavam"] == 1
    assert len(conferido["novas"]) == 1

    conciliacao.importar(conta_id, _ler(de_novo), "b.ofx", "T")
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 2


def _envelhecer_as_identidades(conta_id):
    """Deixa o banco como ele ERA até 29/09/2026: identidade = hash do FITID."""
    from app.apps.analisesps.conciliacao_ofx import impressao_de
    from app.apps.analisesps.db import conexao, consultar
    linhas = consultar(
        "SELECT id, fitid FROM analisesps.conciliacao_extrato WHERE conta_id = ?",
        (conta_id,))
    with conexao() as con:
        for linha_id, fitid in linhas:
            con.execute("UPDATE analisesps.conciliacao_extrato SET impressao = ? "
                        "WHERE id = ?", (impressao_de(conta_id, fitid), linha_id))
        con.commit()
    return {impressao_de(conta_id, f) for _i, f in linhas}


def test_as_identidades_ANTIGAS_sao_refeitas_ANTES_de_conferir(banco_conc):
    """⚠️ O conserto tem de valer para as 19.926 linhas que já estão lá — senão
    o próximo extrato veria tudo como novo e duplicaria a conta inteira."""
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.db import consultar
    conta_id = conta_de_teste()
    setembro = [("20260925", "-0.35", "N1013B", "TARIFA BANCARIA TRANSF PGTO PIX"),
                ("20260925", "-0.35", "N10151", "TARIFA BANCARIA TRANSF PGTO PIX"),
                ("20260925", "-100.00", "N10165", "PIX ENVIADO DES: POLICLINICA")]
    conciliacao.importar(conta_id, _ler(setembro), "velho.ofx", "T")
    antigas = _envelhecer_as_identidades(conta_id)

    # O mesmo período, baixado de novo: outros FITIDs, as mesmas transações.
    de_novo = [("20260925", "-0.35", "N90001", "TARIFA BANCARIA TRANSF PGTO PIX"),
               ("20260925", "-0.35", "N90002", "TARIFA BANCARIA TRANSF PGTO PIX"),
               ("20260925", "-100.00", "N90003", "PIX ENVIADO DES: POLICLINICA")]
    conferido = conciliacao.conferir(conta_id, _ler(de_novo))
    assert conferido["ja_estavam"] == 3, "as identidades antigas não foram refeitas"
    assert conferido["novas"] == []
    assert conferido["so_aqui"] == []

    no_banco = {l[0] for l in consultar(
        "SELECT impressao FROM analisesps.conciliacao_extrato WHERE conta_id = ?",
        (conta_id,))}
    assert not (no_banco & antigas), "alguma linha ficou com a identidade por FITID"
    # E da segunda vez não há mais nada a fazer.
    assert conciliacao.refazer_identidades(conta_id) == {"refeitas": 0, "devolvidas": 0}


def test_refazer_identidades_nao_bate_no_indice_unico(banco_conc):
    """A identidade nova de uma linha pode ser a identidade ATUAL de outra (a
    tarifa velha vira #1, e a #1 de hoje vira #2). Tem de trocar sem estourar."""
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.conciliacao_ofx import identidade_da_linha, impressao_de
    from app.apps.analisesps.db import conexao, consultar
    conta_id = conta_de_teste()
    tarifa = ("20260925", "-0.35", "N1013B", "TARIFA BANCARIA TRANSF PGTO PIX")
    conciliacao.importar(conta_id, _ler([tarifa]), "a.ofx", "T")
    _envelhecer_as_identidades(conta_id)                      # id 1: hash(N1013B)
    numero_um = impressao_de(conta_id, identidade_da_linha(
        dt.date(2026, 9, 25), Decimal("-0.35"), "TARIFA BANCARIA TRANSF PGTO PIX", ""))
    with conexao() as con:                                     # id 2: já é a #1
        con.execute(
            "INSERT INTO analisesps.conciliacao_extrato (conta_id, data, descricao, "
            "documento, valor, origem, impressao, fitid) VALUES (?, ?, ?, '', ?, "
            "'ofx', ?, 'N90001')",
            (conta_id, dt.date(2026, 9, 25), "TARIFA BANCARIA TRANSF PGTO PIX",
             Decimal("-0.35"), numero_um))
        con.commit()

    assert conciliacao.refazer_identidades(conta_id) == {"refeitas": 2, "devolvidas": 0}
    numero_dois = impressao_de(conta_id, identidade_da_linha(
        dt.date(2026, 9, 25), Decimal("-0.35"), "TARIFA BANCARIA TRANSF PGTO PIX", "", 2))
    assert consultar("SELECT impressao FROM analisesps.conciliacao_extrato "
                     "WHERE conta_id = ? ORDER BY id", (conta_id,)) == [
        (numero_um,), (numero_dois,)]


def test_a_linha_da_planilha_ADOTADA_na_regra_antiga_volta_e_e_readotada(banco_conc):
    """A adoção gravava na linha da planilha o hash do FITID. Essa identidade não
    casa com nenhum arquivo de hoje — e a linha, com FITID preenchido, nem era
    adotável. Ela volta ao estado de planilha e o extrato a adota de novo."""
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.conciliacao_ofx import impressao_de
    from app.apps.analisesps.db import conexao, consultar
    conta_id = conta_de_teste()
    conciliacao.importar_da_planilha(conta_id, aba_falsa(), "TESTE")
    with conexao() as con:
        con.execute(
            "UPDATE analisesps.conciliacao_extrato "
            "   SET impressao_planilha = impressao, impressao = ?, fitid = 'N1' "
            " WHERE conta_id = ? AND descricao = 'PIX FULANO'",
            (impressao_de(conta_id, "N1"), conta_id))
        con.commit()

    extrato = [("20260910", "-1500.00", "N77777", "PIX FULANO")]
    conferido = conciliacao.conferir(conta_id, _ler(extrato))
    assert conferido["adotaveis"] == 1
    assert conferido["novas"] == []
    assert conferido["presas"] == []

    conciliacao.importar(conta_id, _ler(extrato), "x.ofx", "T")
    assert conciliacao.resumo({"conta_id": conta_id})["quantidade"] == 2
    linha = consultar("SELECT origem, fitid, observacao FROM analisesps.conciliacao_extrato "
                      "WHERE conta_id = ? AND descricao = 'PIX FULANO'", (conta_id,))
    assert linha == [("planilha", "N77777", "Obs. 1: conferir")]
    # E reimportar continua reconhecendo.
    assert conciliacao.conferir(conta_id, _ler(extrato))["ja_estavam"] == 1


def test_a_linha_que_esta_aqui_A_MAIS_e_apontada_como_repetida(banco_conc):
    """A sobra que a regra antiga deixou (o mesmo PIX gravado duas vezes) é
    apontada na conferência — e não apagada: apagar é decisão dele."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste()
    ana = "PIX QR CODE ESTATICO DES: ANA E G NOBRE"
    conciliacao.importar(conta_id, _ler([("20260928", "-146.00", "N1", ana),
                                         ("20260928", "-146.00", "N2", ana)]),
                         "dobro.ofx", "T")

    conferido = conciliacao.conferir(conta_id, _ler([("20260928", "-146.00", "N9", ana)]))
    assert conferido["ja_estavam"] == 1 and conferido["novas"] == []
    assert [l["repetida"] for l in conferido["so_aqui"]] == [True]

    resumo = conciliacao.resumo_para_a_tela(conferido, conta_id, "x.ofx")
    assert resumo["repetidas_total"] == 1

    # O que simplesmente não vem no arquivo não é "repetida" — é só sumida.
    outro = conciliacao.conferir(conta_id, _ler([("20260928", "-999.00", "N9", "OUTRA COISA")]))
    assert [l["repetida"] for l in outro["so_aqui"]] == [False, False]


def test_a_OBRA_DOS_MOVIMENTOS_e_gravada_na_conta(banco_conc):
    """Migração 045 (02/10/2026): a obra dos movimentos de conta corrente mora
    na conta — nunca no tipo, que é genérico e vale para todas as contas."""
    from app.apps.analisesps import conciliacao
    conta_id = conta_de_teste(omie_departamento="DEP1")
    assert conciliacao.contas()[0]["omie_departamento"] == "DEP1"
    conciliacao.gravar_conta({"id": conta_id, "nome": "BD 7011",
                              "omie_departamento": ""}, quem="T")
    assert conciliacao.contas()[0]["omie_departamento"] == ""


def test_a_SAIDA_do_extrato_acha_a_SP_pelo_valor_conta_e_data(banco_conc):
    """07/10/2026: *"cruzar a conciliação do extrato com os números das SPs (…)
    pela conta de pagamento, data, valor (…) às vezes a planilha não atualiza na
    baixa (…) e ser clicável, para abrir o pipe."*"""
    import datetime as dt
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-500.00", "S1", "PIX FORNECEDOR"),
        ("20260911", "-320.00", "S2", "BOLETO"),
        ("20260912", "-99.00", "S3", "TARIFA"),
        ("20260912", "1000.00", "E1", "TED RECEBIDA")])), "x.ofx", "T")
    semear([
        sp("900001", conta="BD 7011", valor="500,00", status_pgt="Pago",
           data_pagamento="10/09/2026", vencimento="10/09/2026", credor="FORNECEDOR A"),
        # a planilha não baixou: segue "Pagar", vence perto do lançamento
        sp("900002", conta="7011-4", valor="320,00", status_pgt="Pagar",
           vencimento="12/09/2026", credor="FORNECEDOR B"),
        # mesmo valor, OUTRA conta: não pode casar
        sp("900003", conta="ITAU 9999-1", valor="500,00", status_pgt="Pago",
           data_pagamento="10/09/2026", credor="OUTRO"),
    ])
    conta = next(c for c in conciliacao.contas() if c["id"] == conta_id)
    linhas = conciliacao.listar({"conta_id": conta_id})
    achadas = conciliacao.sps_das_linhas(conta, linhas)
    por_desc = {l["descricao"]: achadas.get(l["id"], []) for l in linhas}
    assert [(s["id"], s["como"], s["sem_baixa"]) for s in por_desc["PIX FORNECEDOR"]] == [
        ("900001", "pago no dia", False)]
    assert [(s["id"], s["sem_baixa"]) for s in por_desc["BOLETO"]] == [("900002", True)]
    assert por_desc["TARIFA"] == [] and por_desc["TED RECEBIDA"] == []
    assert por_desc["PIX FORNECEDOR"][0]["link"].endswith("/900001")
    assert "status_agend" in por_desc["BOLETO"][0], "a etiqueta do agendamento"


def test_mesmo_valor_no_mesmo_dia_o_NOME_do_credor_desempata(banco_conc):
    """07/10/2026: *"às vezes pode ter uma conta com o mesmo valor no mesmo dia
    (…) a descrição do extrato às vezes tem o nome (…) cruzar com o credor"*."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-250.00", "S1", "PIX ENVIADO JOSE CARLOS SILVA"),
        ("20260910", "-250.00", "S2", "PAGTO BOLETO MADEIREIRA SAO JORGE"),
        ("20260910", "-250.00", "S3", "PIX ENVIADO NINGUEM CONHECIDO")])), "x.ofx", "T")
    semear([
        sp("900011", conta="BD 7011", valor="250,00", status_pgt="Pago",
           data_pagamento="10/09/2026", credor="José Carlos da Silva"),
        sp("900012", conta="BD 7011", valor="250,00", status_pgt="Pago",
           data_pagamento="10/09/2026", credor="MADEIREIRA SÃO JORGE LTDA"),
    ])
    conta = next(c for c in conciliacao.contas() if c["id"] == conta_id)
    linhas = conciliacao.listar({"conta_id": conta_id})
    achadas = conciliacao.sps_das_linhas(conta, linhas)
    ids = {l["descricao"]: [s["id"] for s in achadas.get(l["id"], [])] for l in linhas}
    assert ids["PIX ENVIADO JOSE CARLOS SILVA"] == ["900011"]
    assert ids["PAGTO BOLETO MADEIREIRA SAO JORGE"] == ["900012"]
    assert sorted(ids["PIX ENVIADO NINGUEM CONHECIDO"]) == ["900011", "900012"], \
        "sem nome que desempate, as duas ficam (com ?)"


def test_DUPLO_CLIQUE_na_linha_com_SP_abre_a_ficha_dela(app):
    """07/10/2026: *"queria que ao dar dois clique na linha identificada, fosse
    aberto o modal daquele lancamento de analisps"*. A linha leva o endereço da
    ficha, e a tela carrega o mesmo modal da lista de Solicitações."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    from tests.test_analisesps_usuarios_banco import SENHA_MESTRE_OPERADOR
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-500.00", "S1", "PIX FORNECEDOR"),
        ("20260912", "-99.00", "S3", "TARIFA")])), "x.ofx", "T")
    semear([sp("900001", conta="BD 7011", valor="500,00", status_pgt="Pago",
               data_pagamento="10/09/2026", credor="FORNECEDOR A",
               comprovante="https://www.dropbox.com/s/c/comp.pdf?dl=0")])
    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": SENHA_MESTRE_OPERADOR})
        tela = cliente.get(f"/analisesps/conciliacao?conta_id={conta_id}"
                           ).get_data(as_text=True)
        assert cliente.get("/analisesps/sp/900001?modal=1").status_code == 200
    assert 'id="ficha-modal"' in tela
    assert tela.count("data-ficha=") == 1, "só a linha com SP achada"
    assert 'data-ficha="/analisesps/sp/900001"' in tela and 'data-sp="900001"' in tela
    # 08/10/2026: a etiqueta da situação, como em "Arquivos gerados"
    trecho = tela[tela.index("SP 900001"):][:900]
    assert 'class="selo pago"' in trecho and ">Pago</span>" in trecho
    # 09/10/2026: o comprovante da SP, para baixar dali mesmo
    assert "comp.pdf?dl=1" in trecho


def test_quem_NAO_tem_Solicitacoes_nao_ganha_duplo_clique_que_daria_erro(app):
    """A ficha da SP é da tela Solicitações. Para quem só tem a Conciliação, o
    modal abriria "não encontrado" — então a linha nem liga o duplo clique."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    from tests.test_analisesps_usuarios_banco import criar, entrar_como
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-500.00", "S1", "PIX FORNECEDOR")])), "x.ofx", "T")
    semear([sp("900001", conta="BD 7011", valor="500,00", status_pgt="Pago",
               data_pagamento="10/09/2026", credor="FORNECEDOR A")])
    criar(telas=("conciliacao",))
    with app.test_client() as cliente:
        entrar_como(cliente)
        tela = cliente.get(f"/analisesps/conciliacao?conta_id={conta_id}"
                           ).get_data(as_text=True)
    assert "900001" in tela, "o link do card continua"
    assert "data-ficha=" not in tela


def test_BEEVALE_acha_a_SP_com_o_extrato_1_5_por_cento_maior(banco_conc):
    """08/10/2026: *"quando o credor do extrato for Beevale Pagamentos e
    Benefícios Ltda, ou tiver algo como Beevale, Bee Vale (…) a maioria desses
    lançamentos tem 1,5% de acréscimo em relação ao valor da SP"*."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-1015.00", "S1", "PIX BEEVALE PAGAMENTOS E BENEFICIOS LTDA"),
        ("20260911", "-152.25", "S2", "TED BEE VALE"),
        ("20260912", "-1015.00", "S3", "PIX OUTRO FORNECEDOR")])), "x.ofx", "T")
    semear([
        sp("900021", conta="BD 7011", valor="1.000,00", status_pgt="Pago",
           data_pagamento="10/09/2026", credor="ALIMENTACAO OBRA X"),
        sp("900022", conta="BD 7011", valor="150,00", status_pgt="Pagar",
           vencimento="11/09/2026", credor="BEEVALE"),
        sp("900023", conta="BD 7011", valor="1.000,00", status_pgt="Pago",
           data_pagamento="12/09/2026", credor="OUTRO FORNECEDOR"),
    ])
    conta = next(c for c in conciliacao.contas() if c["id"] == conta_id)
    linhas = conciliacao.listar({"conta_id": conta_id})
    achadas = conciliacao.sps_das_linhas(conta, linhas)
    por_desc = {l["descricao"]: achadas.get(l["id"], []) for l in linhas}
    beevale = por_desc["PIX BEEVALE PAGAMENTOS E BENEFICIOS LTDA"]
    assert [(s["id"], s["como"], s.get("beevale")) for s in beevale] == [
        ("900021", "pago no dia", True)]
    assert [s["id"] for s in por_desc["TED BEE VALE"]] == ["900022"]
    # quem NÃO é BeeVale não ganha o desconto de 1,5%
    assert por_desc["PIX OUTRO FORNECEDOR"] == []


def test_o_valor_da_SP_sem_o_acrescimo_e_o_do_CENTAVO_exato():
    from app.apps.analisesps.conciliacao import (e_beevale,
                                                 valores_sem_acrescimo_beevale)
    assert valores_sem_acrescimo_beevale(Decimal("1015.00")) == [Decimal("1000.00")]
    assert valores_sem_acrescimo_beevale(Decimal("10.15")) == [Decimal("10.00")]
    assert e_beevale("Beevale Pagamentos e Benefícios Ltda")
    assert e_beevale("PIX BEE-VALE") and not e_beevale("VALE TRANSPORTE")


def test_o_SALDO_CONCILIADO_tira_do_saldo_o_que_falta_conciliar(banco_conc):
    """18/12/2026: "vai sair desse saldo tudo aquilo que não está conciliado
    ainda" — para bater com o saldo conciliado do sistema."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import consultar
    conta_id = conta_de_teste(saldo_inicial="1.000,00", saldo_inicial_em="2026-08-31")
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260901", "500.00", "S1"), ("20260902", "-300.00", "S2"),
        ("20260903", "-50.00", "S3")])), "x.ofx", "T")
    ids = {r[1]: r[0] for r in consultar(
        "SELECT id, valor FROM analisesps.conciliacao_extrato WHERE conta_id = ?",
        (conta_id,))}

    s = conciliacao.saldos_da_conta(conta_id)
    assert s["total"] == Decimal("1150.00")
    assert s["conciliado"] == Decimal("1000.00"), "nada marcado: só o saldo inicial"

    conciliacao.marcar([ids[Decimal("500.00")], ids[Decimal("-300.00")]], True, "T")
    s = conciliacao.saldos_da_conta(conta_id)
    assert s["total"] == Decimal("1150.00"), "o saldo da conta não muda"
    assert s["conciliado"] == Decimal("1200.00")
    assert s["fora"] == Decimal("-50.00")
    assert conciliacao.saldo_da_conta(conta_id) == s["total"]


def _sps_para_etiqueta(*ids):
    """As SPs como a lista de Solicitações as entrega — lidas da base."""
    from app.apps.analisesps import consultas
    return [l for l in consultas.listar({}, pagina=1) if l["id"] in ids]


def test_a_etiqueta_CONCILIADO_das_Solicitacoes_e_o_mesmo_cruzamento_ao_contrario(banco_conc):
    """24/12/2026: *"na tela de solicitação, no lote, aparecesse se está
    conciliado (…) a gente cruza aí o extrato com a informação da SP"*."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-500.00", "S1", "PIX FORNECEDOR"),
        ("20260911", "-320.00", "S2", "BOLETO"),
        ("20260915", "-1015.00", "S3", "BEEVALE PAGAMENTOS")])), "x.ofx", "T")
    semear([
        sp("900101", conta="BD 7011", valor="500,00", status_pgt="Pago",
           data_pagamento="10/09/2026", vencimento="10/09/2026", credor="FORNECEDOR A"),
        sp("900102", conta="7011-4", valor="320,00", status_pgt="Pagar",
           vencimento="12/09/2026", credor="FORNECEDOR B"),
        sp("900103", conta="ITAU 9999-1", valor="500,00", status_pgt="Pago",
           data_pagamento="10/09/2026", credor="OUTRO"),
        sp("900104", conta="BD 7011", valor="1.000,00", status_pgt="Pago",
           data_pagamento="15/09/2026", credor="FULANO"),
        sp("900105", conta="BD 7011", valor="777,00", status_pgt="Pago",
           data_pagamento="15/09/2026", credor="SEM EXTRATO"),
    ])
    linhas = _sps_para_etiqueta("900101", "900102", "900103", "900104", "900105")
    conciliacao.marcar_conciliadas_nas_linhas(linhas)
    por_id = {l["id"]: l["conciliada"] for l in linhas}
    assert por_id["900101"]["como"] == "pago no dia"
    assert por_id["900101"]["conta"] == "BD 7011"
    assert por_id["900102"]["como"] == "data próxima", "a planilha não baixou"
    assert por_id["900103"] is None, "mesmo valor, outra conta"
    assert por_id["900104"] is not None, "o BeeVale cobra 1,5% por cima"
    assert por_id["900105"] is None
    assert por_id["900101"]["marcada"] is False

    # Marcada como conciliada na tela da Conciliação: a etiqueta diz isso.
    ids = [l["id"] for l in conciliacao.listar({"conta_id": conta_id})
           if l["descricao"] == "PIX FORNECEDOR"]
    conciliacao.marcar(ids, True, "T")
    assert conciliacao.conciliadas_das_sps(linhas)["900101"]["marcada"] is True


def test_etiqueta_CONCILIADO_no_empate_so_quando_ha_linha_para_todas(banco_conc):
    """Uma saída de R$ 250 e duas SPs de R$ 250 no mesmo dia, sem nome que
    desempate: nenhuma ganha a etiqueta. Duas saídas: as duas ganham."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-250.00", "S1", "PIX ENVIADO NINGUEM"),
        ("20260920", "-80.00", "S2", "PIX ENVIADO NINGUEM"),
        ("20260920", "-80.00", "S3", "PIX ENVIADO OUTRO NINGUEM")])), "x.ofx", "T")
    semear([
        sp("900111", conta="BD 7011", valor="250,00", status_pgt="Pago",
           data_pagamento="10/09/2026", credor="ALFA"),
        sp("900112", conta="BD 7011", valor="250,00", status_pgt="Pago",
           data_pagamento="10/09/2026", credor="BETA"),
        sp("900113", conta="BD 7011", valor="80,00", status_pgt="Pago",
           data_pagamento="20/09/2026", credor="GAMA"),
        sp("900114", conta="BD 7011", valor="80,00", status_pgt="Pago",
           data_pagamento="20/09/2026", credor="DELTA"),
    ])
    linhas = _sps_para_etiqueta("900111", "900112", "900113", "900114")
    achadas = conciliacao.conciliadas_das_sps(linhas)
    assert "900111" not in achadas and "900112" not in achadas
    assert "900113" in achadas and "900114" in achadas


def test_etiqueta_CONCILIADO_sem_extrato_nao_quebra(banco_conc):
    from app.apps.analisesps import conciliacao
    from tests.test_analisesps_banco import semear, sp
    semear([sp("900121", conta="BD 7011", valor="10,00", status_pgt="Pago",
               data_pagamento="10/09/2026")])
    linhas = _sps_para_etiqueta("900121")
    conciliacao.marcar_conciliadas_nas_linhas(linhas)
    assert linhas[0]["conciliada"] is None
    assert conciliacao.conciliadas_das_sps([]) == {}


def test_etiqueta_CONCILIADO_pelos_numeros_das_SPs_tela_de_comprovantes(banco_conc):
    """24/12/2026: *"coloca o ticado na tela de comprovantes também"* — lá só
    há o número da SP; o resto é lido da base."""
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from tests.test_analisesps_banco import semear, sp
    conta_id = conta_de_teste()
    conciliacao.importar(conta_id, conciliacao_ofx.ler(ofx([
        ("20260910", "-500.00", "S1", "PIX FORNECEDOR")])), "x.ofx", "T")
    semear([sp("900131", conta="BD 7011", valor="500,00", status_pgt="Pago",
               data_pagamento="10/09/2026", credor="FORNECEDOR A"),
            sp("900132", conta="BD 7011", valor="77,00", status_pgt="Pago",
               data_pagamento="10/09/2026")])
    achadas = conciliacao.conciliadas_por_ids(["900131", "900132", "", None])
    assert list(achadas) == ["900131"]
    assert conciliacao.conciliadas_por_ids([]) == {}


def test_EXCLUIR_A_CONTA_apaga_tudo_dela_e_so_dela(banco_conc):
    """29/12/2026: *"tem uma conta que eu coloquei, mas depois eu desisti (…)
    tem como excluir a conta e as informações dela?"* Sem volta: pede o nome,
    apaga numa transação e não encosta nas outras contas."""
    import pytest
    from app.apps.analisesps import conciliacao, conciliacao_ofx
    from app.apps.analisesps.db import consultar, consultar_um
    fica = conta_de_teste()
    sai = conta_de_teste(nome="CONTA DESISTIDA", numero="99991",
                         ofx_bankid="341", ofx_acctid="9999-1")
    conciliacao.importar(fica, conciliacao_ofx.ler(ofx([
        ("20260910", "-500.00", "F1", "PIX QUE FICA")])), "fica.ofx", "T")
    conciliacao.importar(sai, conciliacao_ofx.ler(ofx([
        ("20260910", "-10.00", "S1", "TARIFA"),
        ("20260911", "-20.00", "S2", "PIX"),
        ("20260912", "30.00", "S3", "TED")])), "sai.ofx", "T")
    ids = [l["id"] for l in conciliacao.listar({"conta_id": sai})]
    conciliacao.marcar(ids[:1], True, "T")
    # Uma linha da conta que FICA aponta a que sai como destino de transferência.
    linha_fica = conciliacao.listar({"conta_id": fica})[0]["id"]
    from app.apps.analisesps.db import conexao
    with conexao() as con:
        con.execute("UPDATE analisesps.conciliacao_extrato SET conta_par_id = ? "
                    " WHERE id = ?", (sai, linha_fica))
        con.execute("INSERT INTO analisesps.auditoria_ancora (conta_id, data, saldo) "
                    "VALUES (?, '2026-09-01', 0)", (sai,))
        con.commit()

    previa = conciliacao.o_que_a_exclusao_apaga(sai)
    assert (previa["linhas"], previa["conciliadas"], previa["arquivos"]) == (3, 1, 1)
    assert previa["apontadas_por_outras"] == 1

    with pytest.raises(conciliacao.ErroDaConciliacao):
        conciliacao.excluir_conta(sai, "outro nome", "T")
    assert consultar_um("SELECT count(*) FROM analisesps.conciliacao_extrato "
                        " WHERE conta_id = ?", (sai,))[0] == 3, "nome errado não apaga nada"

    conciliacao.excluir_conta(sai, "  conta   desistida ", "T")   # espaço e maiúscula não importam
    for tabela in ("conciliacao_extrato", "conciliacao_arquivo", "auditoria_ancora"):
        assert consultar_um(f"SELECT count(*) FROM analisesps.{tabela} WHERE conta_id = ?",
                            (sai,))[0] == 0, tabela
    assert not consultar("SELECT 1 FROM analisesps.conciliacao_conta WHERE id = ?", (sai,))
    # A outra conta fica inteira — só perde o destino que apontava a excluída.
    restantes = conciliacao.listar({"conta_id": fica})
    assert [l["descricao"] for l in restantes] == ["PIX QUE FICA"]
    assert consultar_um("SELECT conta_par_id FROM analisesps.conciliacao_extrato "
                        " WHERE id = ?", (linha_fica,))[0] is None


def test_EXCLUIR_A_CONTA_recusa_com_a_Auditoria_trabalhando(banco_conc):
    import pytest
    from app.apps.analisesps import conciliacao
    from app.apps.analisesps.db import conexao
    sai = conta_de_teste(nome="CONTA X")
    with conexao() as con:
        con.execute("INSERT INTO analisesps.auditoria_tarefa (tipo, conta_id, situacao) "
                    "VALUES ('pasta', ?, 'rodando')", (sai,))
        con.commit()
    with pytest.raises(conciliacao.ErroDaConciliacao, match="Auditoria"):
        conciliacao.excluir_conta(sai, "CONTA X", "T")
