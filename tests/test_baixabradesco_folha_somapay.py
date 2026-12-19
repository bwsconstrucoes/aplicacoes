# -*- coding: utf-8 -*-
"""A folha paga pela SomaPay casa pelo ARQUIVO DE PAGAMENTO — 16/12/2026.

O dono mandou o comprovante e a lista de pendentes de baixa:

> *"A diferença são taxas do SOMAPAY (…) Colaboradores: 36, Total: R$ 28.380,12.
> É pra ser 1 real por colaborador."*

O comprovante é de **R$ 28.416,12** e a SP é de **R$ 28.380,12**. Nenhuma busca
por valor acha isso — e era por isso que toda folha paga pela SomaPay ficava
"não localizada", todo mês, nas duas contas.

**A conta da taxa explica a diferença, mas não é ela que acha a SP.** Dentro da
chave Pix da SP vem `PAYMENT_FILE_798104`, e o comprovante traz exatamente isso
na Descrição. É identificador: exato, único, e distingue sem margem duas folhas
da mesma quinzena (798104 e 798108) que, por valor, seriam duas candidatas
parecidas. Por isso esta busca roda ANTES das que dependem de valor.

A conta vira CONFERÊNCIA: diferença = R$ 1,00 × colaboradores, e os
colaboradores estão escritos na descrição da SP. Fechando, o título é levado ao valor
pago — **a tarifa não entra como juros**, decisão dele no mesmo dia: *"essa
tarifa não deve entrar como juros, na hora de baixar não dá só pra atualizar o
valor do título?"*. Não fechando, **não baixa**: uma folha é o pagamento de
dezenas de pessoas.

⚠️ A pegadinha que custou a primeira tentativa, e é por isso que ela tem teste
próprio: na SP o número NÃO termina. A chave Pix é um código EMV, com os campos
colados — `...0219PAYMENT_FILE_798104` + `5204` + `0000` + … Ler "os dígitos
depois do rótulo" devolve `7981045204000053039865408284…`, que não casa com
nada. O tamanho vem declarado nos dois dígitos antes do rótulo (`19`).

Dados fictícios: CNPJ, conta, nome, a chave da SomaPay e os números dos
arquivos foram trocados, mantendo o formato e a aritmética.
"""
import pytest

from app.apps.baixabradesco.core import (_colaboradores_da_descricao,
                                         _conferir_taxa_da_folha)
from app.apps.baixabradesco.matcher import (extrair_referencias_folha,
                                            match_receipt, referencias_da_sp)
from app.apps.baixabradesco.models import ExtractedReceipt, SpRecord
from app.apps.baixabradesco.utils import money_to_decimal


def _chave_pix(arquivo, valor):
    """A chave Pix como a SomaPay monta: código EMV, campos colados."""
    return ('Chave Pix: 00020126810014br.gov.bcb.pix0136aaaa1111-b222-c333-d444-'
            f'eeee55556666021{len("PAYMENT_FILE_" + arquivo)}PAYMENT_FILE_{arquivo}'
            f'52040000530398654{len(valor):02d}{valor}5802BR'
            '5920EMPRESA EXEMPLO LTDA6008EUSEBIO 610961766-68062240520CashInPlatform748764630400')


SP_A = '900104'      # a folha desta conta
SP_B = '900108'      # a folha da outra conta, mesma quinzena


def _sp(sp_id, arquivo, valor_sp, colaboradores, valor_pix, conta='99999-9'):
    return SpRecord(
        row_number=0, id=sp_id, nome_credor='EMPRESA EXEMPLO LTDA',
        cpf_cnpj='11.222.333/0001-44', valor_total=valor_sp, tipo_pagamento='Pix',
        conta_pagamento=conta, status_pgt='Pagar', status_agendamento='agendado',
        info_pgt=_chave_pix(arquivo, valor_pix),
        descricao=(f'Conta Origem: {conta} Folha — competência 12/2026 '
                   'Pagamento: Quinzena (dias 1 a 15) Arquivo de pagamento: SomaPay '
                   f'Colaboradores: {colaboradores} Total: R$ {valor_sp} '
                   'Gerado pelo Análise de SPs.'))


def _comprovante(arquivo=SP_A, valor='10.036,00', conta='99999-9'):
    return ExtractedReceipt(
        filename='bradesco.pdf', page=1, tipo_comprovante='pix', id_pipefy='',
        valor_pago=valor, data_pagamento='15/12/2026', forma_pagamento='Pix',
        agencia_origem='0624', conta_origem=conta,
        nome_recebedor='SOMAPAY SCD S.A.',
        descricao=f'PAYMENT_FILE_{arquivo}', fingerprint='fp:1',
        text=f'PIX Valor: R$ {valor} Descrição: PAYMENT_FILE_{arquivo}')


# =====================================================================
# 1. Ler o número do arquivo dos dois lados
# =====================================================================

def test_le_a_referencia_na_descricao_do_comprovante():
    assert extrair_referencias_folha('PAYMENT_FILE_900104') == {'PAYMENTFILE:900104'}
    assert extrair_referencias_folha('Descrição: payment file 900104') == {'PAYMENTFILE:900104'}
    assert extrair_referencias_folha('') == set()
    assert extrair_referencias_folha('Pagamento de boleto') == set()


def test_le_TAMBEM_a_referencia_CashInPlatform():
    """⚠️ São dois rótulos, e isso custou um comprovante não baixado em
    19/12/2026: o leiaute "Confirmação de Operação" traz `CashInPlatform759039`
    em vez de `PAYMENT_FILE_x`. Procurar só um deixava metade de fora."""
    assert extrair_referencias_folha('Descrição: CashInPlatform759039') == {
        'CASHINPLATFORM:759039'}
    assert extrair_referencias_folha('TXID: CashInPlatform759039') == {
        'CASHINPLATFORM:759039'}


def test_os_dois_rotulos_nao_se_misturam():
    """O arquivo 900104 não é a referência 900104."""
    a = extrair_referencias_folha('PAYMENT_FILE_900104')
    b = extrair_referencias_folha('CashInPlatform900104')
    assert a != b and not (a & b)


def test_le_o_arquivo_na_chave_pix_SEM_arrastar_os_campos_seguintes():
    """⚠️ A pegadinha: na chave os campos vêm colados. Ler "os dígitos depois do
    rótulo" devolveria 9001045204000053039865… e não casaria com nada."""
    achados = referencias_da_sp(_chave_pix(SP_A, '10036.00'))

    # o que importa é o NÚMERO: seis dígitos, não a corrida inteira de dígitos
    assert 'PAYMENTFILE:900104' in achados
    assert not any(a.startswith('PAYMENTFILE:') and a != 'PAYMENTFILE:900104'
                   for a in achados)


def test_chave_estranha_nao_inventa_numero():
    """Chave truncada ou formato novo: melhor não achar do que achar a SP errada
    numa folha de dezenas de pessoas."""
    assert referencias_da_sp('') == set()
    assert referencias_da_sp('sem arquivo de pagamento aqui') == set()
    # tamanho declarado absurdo: devolve o bruto, que não casa por igualdade
    assert 'PAYMENTFILE:900104' not in referencias_da_sp('01PAYMENT_FILE_900104520400')


# =====================================================================
# 2. O caso do dono: valor nenhum bate, e mesmo assim acha
# =====================================================================

def test_acha_a_folha_mesmo_o_valor_NAO_batendo():
    sp = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    r = match_receipt(_comprovante(valor='10.036,00'), {sp.id: sp}, [sp])

    assert r.status == 'localizado'
    assert r.metodo == 'payment_file'
    assert r.id == '1000000001'
    assert '900104' in r.motivo


def test_duas_folhas_da_mesma_quinzena_nao_se_confundem():
    """Por valor seriam duas candidatas parecidas; pelo arquivo, nenhuma dúvida."""
    a = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    b = _sp('1000000002', SP_B, '90.000,00', 234, '90234.00', conta='88888-8')
    indice = {a.id: a, b.id: b}

    r = match_receipt(_comprovante(arquivo=SP_B, valor='90.234,00', conta='88888-8'),
                      indice, [a, b])

    assert r.id == '1000000002'


def test_o_arquivo_de_pagamento_GANHA_da_busca_por_valor():
    """Se uma SP de valor igual existir, ela não pode roubar a folha: quando há
    identificador, procurar por semelhança é trocar certeza por chute."""
    folha = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    homonima = SpRecord(row_number=0, id='7777777', nome_credor='OUTRO FORNECEDOR LTDA',
                        valor_total='10.036,00', tipo_pagamento='Pix',
                        conta_pagamento='99999-9', status_pgt='Pagar',
                        status_agendamento='agendado')
    indice = {folha.id: folha, homonima.id: homonima}

    r = match_receipt(_comprovante(valor='10.036,00'), indice, [homonima, folha])

    assert r.id == '1000000001', 'a SP de valor igual roubou a folha'


def test_comprovante_sem_arquivo_de_pagamento_segue_o_caminho_de_sempre():
    """A regra nova não pode atrapalhar Pix comum, boleto, FGTS."""
    sp = SpRecord(row_number=0, id='555', valor_total='1.000,00', tipo_pagamento='Pix',
                  conta_pagamento='99999-9', status_pgt='Pagar',
                  status_agendamento='agendado', nome_credor='FORNECEDOR EXEMPLO')
    rec = _comprovante(valor='1.000,00')
    rec.descricao = 'Pagamento de fornecedor'

    r = match_receipt(rec, {sp.id: sp}, [sp])

    assert r.status == 'localizado'
    assert r.metodo != 'payment_file'


# =====================================================================
# 3. A conta da taxa: ela CONFERE, não procura
# =====================================================================

def test_a_taxa_fecha():
    sp = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    fecha, motivo = _conferir_taxa_da_folha(_comprovante(valor='10.036,00'), sp)

    assert fecha is True
    assert motivo == ''


def test_a_tarifa_NAO_vira_juros_e_o_titulo_vai_para_o_valor_pago():
    """Decisão do dono em 16/12/2026, depois de eu entregar o contrário: *"essa
    tarifa não deve entrar como juros, na hora de baixar não dá só pra atualizar
    o valor do título?"*

    Este é o teste que prova o dinheiro: o comprovante NÃO ganha acréscimo, e o
    passo de alteração leva o título para o valor pago (folha + tarifa numa linha
    só). Como `juros` sai de `acrescimos`, ele fica zerado no lançamento."""
    from app.apps.baixabradesco.models import ExecutionPlan, BankAccount
    from app.apps.baixabradesco.omie import (build_alterar_conta_pagar,
                                             build_lancar_pagamento)

    sp = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    rec = _comprovante(valor='10.036,00')
    fecha, _motivo = _conferir_taxa_da_folha(rec, sp)
    assert fecha is True
    assert rec.acrescimos == '0,00', 'a tarifa virou acréscimo de novo'

    from app.apps.baixabradesco.matcher import MatchResult
    plano = ExecutionPlan(receipt=rec,
                          match=MatchResult(status='localizado', id=sp.id, sp=sp),
                          banco=BankAccount(row_number=0, conta='99999-9',
                                            codigo_omie='123456'))

    alterar = build_alterar_conta_pagar(plano, {})['param'][0]
    lancar = build_lancar_pagamento(plano, {})['param'][0]

    assert alterar['valor_documento'] == '10036.00', 'o título não foi ao valor pago'
    assert lancar['valor'] == '10036.00'
    assert lancar['juros'] in ('0.00', '0'), 'a tarifa continua lançada como juros'


def test_taxa_que_NAO_fecha_segura_a_baixa_e_diz_os_numeros():
    sp = _sp('1000000001', SP_A, '10.000,00', 40, '10036.00')   # a SP diz 40 pessoas
    fecha, motivo = _conferir_taxa_da_folha(_comprovante(valor='10.036,00'), sp)

    assert fecha is False
    assert '10.036,00' in motivo and '10.000,00' in motivo and '36,00' in motivo
    assert '40 colaborador' in motivo


def test_comprovante_MENOR_que_a_folha_nao_baixa():
    """Pagamento parcial de folha não entra sozinho."""
    sp = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    fecha, motivo = _conferir_taxa_da_folha(_comprovante(valor='9.000,00'), sp)

    assert fecha is False
    assert 'MENOR' in motivo


def test_sem_colaboradores_na_descricao_nao_da_para_conferir():
    sp = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    sp.descricao = 'Folha — competência 12/2026 Arquivo de pagamento: SomaPay'
    fecha, motivo = _conferir_taxa_da_folha(_comprovante(valor='10.036,00'), sp)

    assert fecha is False
    assert 'não diz quantos colaboradores' in motivo


def test_valor_igual_passa_igual():
    """Se um dia a SomaPay não cobrar taxa, a folha baixa do mesmo jeito."""
    sp = _sp('1000000001', SP_A, '10.000,00', 36, '10000.00')
    fecha, motivo = _conferir_taxa_da_folha(_comprovante(valor='10.000,00'), sp)

    assert fecha is True and motivo == ''


def test_le_a_quantidade_de_colaboradores():
    assert _colaboradores_da_descricao('Colaboradores: 36 Total: R$ 1,00') == 36
    assert _colaboradores_da_descricao('colaboradores:234') == 234
    assert _colaboradores_da_descricao('Folha sem a contagem') == 0
    assert _colaboradores_da_descricao('') == 0


def test_a_folha_do_leiaute_Confirmacao_de_Operacao_tambem_acha(  ):
    """O caso de 19/12/2026: comprovante "Confirmação de Operação", sem
    `PAYMENT_FILE` na Descrição — só `CashInPlatform`. A chave Pix da SP traz os
    dois, em campos diferentes do código EMV, então o casamento fecha pelo que
    veio."""
    chave = ('Chave Pix: 00020126810014br.gov.bcb.pix0136aaaa1111-b222-c333-d444-'
             'eeee55556666021 9PAYMENT_FILE_9001045204000053039865408001423.145802BR'
             '5920EMPRESA EXEMPLO LTDA6008EUSEBIO 6109'
             '61766-68062240520CashInPlatform90010863046ABC').replace('021 9', '0219')
    sp = SpRecord(row_number=0, id='1000000003', nome_credor='EMPRESA EXEMPLO LTDA',
                  valor_total='1.422,14', tipo_pagamento='Pix', conta_pagamento='99999-9',
                  status_pgt='Pagar', status_agendamento='agendado', info_pgt=chave,
                  descricao='Folha — Arquivo de pagamento: SomaPay Colaboradores: 1')
    rec = _comprovante(valor='1.423,14')
    rec.descricao = 'CashInPlatform900108'
    rec.text = 'Confirmação de Operação Pagar Descrição: CashInPlatform900108'
    rec.tipo_comprovante = 'transferencia'
    rec.forma_pagamento = 'Transferência Bancária'

    r = match_receipt(rec, {sp.id: sp}, [sp])

    assert r.status == 'localizado'
    assert r.metodo == 'payment_file'
    assert r.id == '1000000003'


def test_a_referencia_tambem_e_procurada_no_TEXTO_do_comprovante():
    """Nem sempre ela vem na Descrição: às vezes só no TXID."""
    chave = _chave_pix(SP_A, '10036.00')
    sp = _sp('1000000001', SP_A, '10.000,00', 36, '10036.00')
    rec = _comprovante(valor='10.036,00')
    rec.descricao = 'Pagamento'
    rec.text = f'PIX Valor R$ 10.036,00 transacao.lbl_txid PAYMENT_FILE_{SP_A}'

    r = match_receipt(rec, {sp.id: sp}, [sp])

    assert r.id == '1000000001'
