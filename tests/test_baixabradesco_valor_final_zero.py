# -*- coding: utf-8 -*-
"""Pix por QR Code com "Valor final R$ 0,00", e o pagamento a maior esperado.

Dois defeitos de 30/12/2026, os dois mandando baixa para a mão:

1. O comprovante salvo na hora do Pix por QR Code traz "Valor: R$ 6.343,96" e
   "Valor final R$ 0,00". O leitor ficava com o zero, e nenhuma BeeVale nem
   SomaPay desse leiaute achava a SP.
2. A trava do pagamento a maior recusava boleto com multa e juros e a taxa de
   1,5% da BeeVale, que são diferenças esperadas.

Dados fictícios: nomes, documentos e contas foram trocados; os rótulos e a
aritmética são os do papel.
"""
import pytest

from app.apps.baixabradesco import parcial
from app.apps.baixabradesco.parser_bradesco import (extract_acrescimos,
                                                    extract_valor_pago,
                                                    parse_bradesco_text)

QR_CODE = """Comprovante de Transação Bancária
Pagar
Data da operação: 30/12/2026 - 16h28
Conta de débito: Agência: 0199 | Conta: 0012345-6
Empresa: EMPRESA MODELO LTDA | CNPJ: 011.222.333/0001-81
Dados de quem recebeu
Nome: {nome}
CNPJ/CPF: 011.444.777/0001-61
Instituição destino: BANCO MODELO S.A.
Dados do pagamento
Valor: R$ {valor}
Mídia: BRADESCO NET EMPRESA
Valor original R$ {valor}
Juros R$ 0,00
Multa R$ 0,00
Abatimento R$ 0,00
Desconto R$ 0,00
Valor final R$ 0,00
Tarifa: R$ 0,00
Descrição:
"""


def test_valor_final_zerado_nao_e_o_valor_pago():
    texto = QR_CODE.format(nome='EMPRESA MODELO LTDA', valor='2.070,56')
    assert extract_valor_pago(texto) == '2.070,56'
    assert extract_acrescimos(texto) == '0,00'


def test_beevale_por_qr_code_chega_com_o_valor():
    texto = QR_CODE.format(nome='Beevale Pagamentos e Beneficios Ltda', valor='6.343,96')
    rec = parse_bradesco_text('b.pdf', 1, texto)
    assert rec.tipo_comprovante == 'beevale'
    assert rec.valor_pago == '6.343,96'


def test_valor_final_preenchido_continua_mandando():
    texto = 'Valor original R$ 100,00\nJuros R$ 5,00\nValor final R$ 105,00\n'
    assert extract_valor_pago(texto) == '105,00'


def test_papel_so_com_zero_continua_devolvendo_zero():
    assert extract_valor_pago('Valor final R$ 0,00\n') == '0,00'


@pytest.mark.parametrize('pago, sp, ja_pago, acrescimos, beevale, esperado', [
    ('6.343,96', '6.250,21', None, '', True, True),      # taxa da BeeVale
    ('6.343,96', '6.250,21', None, '', False, False),    # mesma sobra, não é BeeVale
    ('6.400,00', '6.250,21', None, '', True, False),     # BeeVale que não fecha a taxa
    ('105,00', '100,00', None, '5,00', False, True),     # juros do próprio boleto
    ('110,00', '100,00', None, '5,00', False, False),    # juros não explicam tudo
    ('105,00', '100,00', '50,00', '5,00', False, False), # já havia pagamento
    ('100,00', '100,00', None, '', False, False),        # não passou de nada
])
def test_so_passa_a_diferenca_que_fecha(pago, sp, ja_pago, acrescimos, beevale, esperado):
    conta = parcial.analisar_valor(pago, sp, ja_pago)
    assert parcial.excesso_explicado(conta, acrescimos, beevale=beevale) is esperado


def test_folha_da_somapay_ja_conferida_nao_para_na_trava():
    """31/12/2026: três folhas pagas pararam porque a trava ignorava a taxa."""
    conta = parcial.analisar_valor('10.036,00', '10.000,00', None)
    assert parcial.excesso_explicado(conta, '', folha_conferida=True) is True
    assert parcial.excesso_explicado(conta, '') is False


def test_folha_com_pagamento_anterior_continua_parada():
    conta = parcial.analisar_valor('10.036,00', '10.000,00', '5.000,00')
    assert parcial.excesso_explicado(conta, '', folha_conferida=True) is False
