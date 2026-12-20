# -*- coding: utf-8 -*-
"""Pix lido como "transferência" — o caso de 19/12/2026.

O dono mandou dois comprovantes do Bradesco e disse: *"isso aqui tá sendo
identificado como transferência, mas não é. É um pix só que saíram sem o número
da SP"*.

**O QUE ACONTECIA.** O layout "Confirmação de Operação / Pagar" do Bradesco
**não escreve a palavra "Pix" em lugar nenhum**. A classificação procurava, em
ordem: "pix", depois "boleto", depois `'transferencia' in texto or 'ted' in
texto or 'doc' in texto`. E "doc" é PEDAÇO de "Documento" — linha que todo
comprovante do Bradesco traz ("Documento: 0"). Resultado: **todo** comprovante
desse layout caía em "transferência".

**O ESTRAGO NÃO ERA SÓ O NOME.** O casamento por valor + conta compara o tipo do
comprovante com o tipo da SP. Comprovante dizendo "Transferência Bancária"
contra SP dizendo "Pix" não bate — então a SP certa era descartada antes de
qualquer conferência, e o comprovante terminava em "transferência sem SP", com a
mensagem de que o robô não lança transferência no Omie. A SP ficava em aberto.

Três defeitos menores vieram no mesmo papel, e estão testados aqui:

- **nome de quem recebeu vinha vazio** — neste layout o rótulo é só "Nome:",
  dentro do bloco "Dados de quem recebeu";
- **documento de quem recebeu vinha errado** quando o CPF chegava mascarado: a
  varredura solta tirava 14 dígitos de dentro do EndToEnd do Pix e devolvia um
  CNPJ que não existe;
- **identificador repetido** — só sobrava o "N° de controle", que é do LOTE: os
  dois comprovantes do dono têm o mesmo. O EndToEnd, que é por pagamento,
  estava no papel e não era lido.

Os dados abaixo são fictícios — conta, CNPJ, CPF, nomes e EndToEnd trocados,
mantendo o formato do texto.
"""
from app.apps.baixabradesco.parser_bradesco import (classify_payment_type,
                                                    parse_bradesco_text)
from app.apps.baixabradesco.matcher import match_valor_conta_tipo
from app.apps.baixabradesco.models import SpRecord

RODAPE = (
    'SAC - Serviço de Alô Bradesco Deficiente Auditivo ou de Fala Cancelamentos, '
    'Reclamações e Demais telefones\nApoio ao Cliente 0800 704 8383 0800 722 0099 '
    'Informações. Atendimento 24 horas, 7 dias consulte o site\npor semana. Fale Conosco'
)


def _papel(nome='POSTO EXEMPLO LTDA', doc='11.222.333/0001-81',
           valor='1.234,56', e2e='E99999999202612191809C019912ab34',
           conta_destino='11111-1'):
    """O layout exato do Bradesco, sem a palavra "Pix" em lugar nenhum."""
    return (
        'Confirmação de Operação\nPagar\n'
        'Data da operação: 19/12/2026 - 15h10\n'
        'N° de controle: 111.222.333.444.555.666\n'
        'Conta: Agência: 0199 | Conta: 0012345-6\n'
        'Empresa: EMPRESA EXEMPLO LTDA-EPP\n'
        'Dados de quem\nrecebeu\n'
        f'Nome: {nome}\n'
        f'CPF/CNPJ: {doc}\n'
        'Instituição: BCO EXEMPLO S.A.\n'
        f'Chave: {doc}\n'
        f'Agência: 605\nConta: {conta_destino}\n'
        'Dados do Pagamento\n'
        f'Valor: R$ {valor}\n'
        'Descrição: ***\n'
        f'Identificação: {e2e}\n'
        'TXID: ***\n'
        'Documento: 0\n'
        'Debitado da: Conta-corrente\n'
        'Instituição Origem: BANCO EXEMPLO S.A.\n'
        + RODAPE
    )


def _ler(texto):
    return parse_bradesco_text('Formulario.pdf', 1, texto)


# =====================================================================
# 1. O defeito que ele viu
# =====================================================================

def test_papel_sem_a_palavra_pix_e_lido_como_pix():
    assert 'pix' not in _papel().lower()          # a palavra não existe no papel
    assert _ler(_papel()).tipo_comprovante == 'pix'


def test_forma_de_pagamento_tambem_diz_pix():
    """É este campo que o casamento compara com o tipo da SP."""
    assert _ler(_papel()).forma_pagamento == 'Pix'
    assert classify_payment_type(_papel()) == 'Pix'


def test_a_palavra_documento_nao_faz_mais_virar_transferencia():
    """"Documento: 0" contém "doc". Era isso que classificava errado."""
    assert 'Documento: 0' in _papel()
    assert _ler(_papel()).tipo_comprovante != 'transferencia'


def test_sp_de_pix_volta_a_ser_encontrada_por_valor_e_conta():
    """O teste que mede o estrago de verdade: com "Transferência Bancária" no
    comprovante, a SP de Pix era descartada antes de qualquer conferência."""
    rec = _ler(_papel())
    sp = SpRecord(row_number=0, id='1000000001', nome_credor='POSTO EXEMPLO LTDA',
                  valor_total='1.234,56', tipo_pagamento='Pix',
                  conta_pagamento='0199 | 0012345-6 | Conta-Corrente',
                  status_pgt='Pagar', status_agendamento='Agendado')

    assert [c.id for c in match_valor_conta_tipo(rec, [sp])] == ['1000000001']


# =====================================================================
# 2. O que NÃO pode ter mudado
# =====================================================================

def test_transferencia_de_verdade_continua_transferencia():
    texto = ('Comprovante de Transferência\nTED\n'
             'Favorecido: EMPRESA EXEMPLO LTDA\n'
             'Valor: R$ 1.234,56\nData: 19/12/2026\nDocumento: 0\n')
    assert _ler(texto).tipo_comprovante == 'transferencia'
    assert classify_payment_type(texto) == 'Transferência Bancária'


def test_doc_como_palavra_inteira_continua_transferencia():
    texto = ('Comprovante de DOC\nFavorecido: EMPRESA EXEMPLO LTDA\n'
             'Valor: R$ 1.234,56\nData: 19/12/2026\n')
    assert _ler(texto).tipo_comprovante == 'transferencia'


def test_boleto_continua_boleto():
    texto = ('Comprovante de Pagamento de Boleto\n'
             'Linha digitável: 23790.00000 00000.000000 00000.000000 1 00000000123456\n'
             'Valor: R$ 1.234,56\nData: 19/12/2026\nDocumento: 0\n')
    assert _ler(texto).tipo_comprovante == 'boleto'


def test_papel_com_a_palavra_pix_continua_pix():
    texto = ('Comprovante de Pix\nFavorecido: POSTO EXEMPLO LTDA\n'
             'Valor: R$ 1.234,56\nData: 19/12/2026\nDocumento: 0\n')
    assert _ler(texto).tipo_comprovante == 'pix'


# =====================================================================
# 3. Os três defeitos de leitura do mesmo papel
# =====================================================================

def test_nome_de_quem_recebeu_e_lido():
    assert _ler(_papel()).nome_recebedor == 'POSTO EXEMPLO LTDA'


def test_documento_de_quem_recebeu_e_lido():
    assert _ler(_papel()).documento_recebedor == '11222333000181'


def test_cpf_mascarado_nao_vira_cnpj_tirado_do_endtoend():
    """Com o CPF mascarado, a varredura solta pegava 14 dígitos de dentro do
    EndToEnd. Vazio é a resposta certa: o papel não diz o documento."""
    papel = _papel(nome='FULANO DE TAL EXEMPLO', doc='***.444.344-**')
    assert _ler(papel).documento_recebedor == ''


def test_identificador_e_o_endtoend_nao_o_numero_de_controle():
    rec = _ler(_papel())
    assert rec.identificador == 'E99999999202612191809C019912ab34'
    assert '111.222.333' not in rec.identificador


def test_dois_pagamentos_do_mesmo_lote_tem_identificadores_diferentes():
    """O N° de controle é do lote inteiro e se repetia nos dois. Sem
    identificador distinto, o desempate por lote nunca acontece."""
    a = _ler(_papel(e2e='E99999999202612191809C019912ab34'))
    b = _ler(_papel(e2e='E99999999202612191809C0199zz9999', nome='OUTRO EXEMPLO LTDA'))
    assert a.identificador != b.identificador


def test_o_resto_do_papel_continua_sendo_lido():
    rec = _ler(_papel())
    assert rec.valor_pago == '1.234,56'
    assert rec.data_pagamento == '19/12/2026'
    assert rec.agencia_origem == '0199'
    assert rec.conta_origem == '12345-6'   # o zero à esquerda sai na normalização
    assert rec.id_pipefy == ''          # saiu sem o número da SP, como ele disse
    assert rec.pendencias == []
