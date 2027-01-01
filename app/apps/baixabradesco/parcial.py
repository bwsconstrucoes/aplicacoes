# -*- coding: utf-8 -*-
"""Pagamento MENOR que a SP: baixa parcial ou redução do valor do título.

⚠️ O DEFEITO QUE ESTE MÓDULO CORRIGE — 24/12/2026.

Até aqui, comprovante de valor menor que a SP (quando a SP era achada pelo
número, que é o caminho que não confere valor) terminava assim: o robô
**reescrevia o valor do título no Omie** para o valor pago e dava a baixa. O
título fechava como pago por inteiro, e o resto **sumia** — não virava saldo em
aberto, não virava pendência. A dívida encolhia em silêncio.

O dono descreveu as duas leituras possíveis do mesmo comprovante, e são de
fato duas:

> *"Pode ser uma baixa parcial, pode ser um acréscimo de juros, como pode ser
> também o valor do título ter sido reduzido. (…) eu acho que a pergunta tem
> que variar entre se é para baixar parcial ou se é para alterar o valor do
> título."*

| O que aconteceu de verdade | O que o sistema precisa fazer |
|---|---|
| **Baixa parcial** — era 4.000, pagamos 3.000, falta 1.000 | baixa de 3.000 no Omie **sem mexer no valor do título**; o saldo fica em aberto e fecha quando o resto for pago |
| **Redução do título** — o valor virou 3.000 | altera o título para 3.000 no Omie, reduz o Valor Total na planilha e no card, e baixa integral |

**Nenhum papel distingue as duas.** O comprovante diz quanto saiu do banco e
mais nada. Por isso o robô NÃO escolhe: ele para, mostra os quatro números
(valor da SP, valor pago, já pago antes, saldo) e espera a pessoa dizer qual é
— na mesma tela de Comprovantes onde ela já reenvia e força baixa.

## Como se faz a baixa parcial no Omie (conferido, não suposto)

A prova está no Make da própria empresa, no cenário *"FIN - Solicitações
Financeiro - SPs - Card Concluído"*, no ramo do pagamento parcelado, que roda
em produção há mais de um ano:

- `AlterarContaPagar` leva `valor_documento` = **o valor TOTAL da despesa**, não
  o valor da parcela. O título mantém o valor dele.
- `LancarPagamento` leva `valor` = **o valor da parcela**.

E o próprio cenário trata como erro a resposta do Omie *"O valor do recebimento
deve ser menor ou igual ao total a receber da conta"* — ou seja, o Omie confere
o valor contra o que ainda falta pagar, o que só faz sentido porque ele guarda
saldo por título. A consulta do título devolve `valor_pago` e `valor_aberto`
separados, pelo mesmo motivo.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Dict, List, Optional

from .utils import as_string, decimal_to_br, money_to_decimal

# Os três modos de baixa. Vazio é o de sempre: o valor pago fecha a SP.
MODO_INTEGRAL = ''
MODO_PARCIAL = 'parcial'
MODO_REDUZIR = 'reduzir_titulo'

MODOS_VALIDOS = (MODO_PARCIAL, MODO_REDUZIR)

# Diferença que não vale a pena perguntar. Centavo de arredondamento entre a
# planilha e o banco não é pagamento parcial de ninguém.
TOLERANCIA = Decimal('0.01')

ZERO = Decimal('0')

# A BeeVale cobra 1,5% sobre a recarga; a SP traz o valor base.
TAXA_BEEVALE = Decimal('0.015')


def normalizar_modo(valor) -> str:
    """O que veio no pedido, reduzido a um dos modos conhecidos.

    Qualquer outra coisa vira integral — modo desconhecido não pode virar
    permissão para mexer no título.
    """
    texto = as_string(valor).strip().lower().replace('-', '_').replace(' ', '_')
    if texto in ('parcial', 'baixa_parcial', 'parcelado'):
        return MODO_PARCIAL
    if texto in ('reduzir_titulo', 'reduzir', 'reducao', 'reduzir_valor',
                 'alterar_titulo', 'alterar_valor'):
        return MODO_REDUZIR
    return MODO_INTEGRAL


def analisar_valor(valor_pago, valor_sp, ja_pago=None) -> Dict[str, object]:
    """A aritmética do pagamento, num lugar só.

    `ja_pago` é a soma dos comprovantes JÁ registrados nesta SP — é ela que
    permite a segunda parcela fechar o título.

    Devolve os números em Decimal e três respostas: se o pagamento é menor que
    o saldo (`falta`), se fecha exatamente (`fecha`) e se passa do saldo
    (`excede`). Quando algum valor não dá para ler, devolve `legivel=False` e
    quem chamou decide — supor número aqui seria pior.
    """
    pago = money_to_decimal(valor_pago)
    total = money_to_decimal(valor_sp)
    antes = money_to_decimal(ja_pago) if ja_pago is not None else ZERO
    if antes is None:
        antes = ZERO

    if pago is None or total is None:
        return {'legivel': False, 'pago': pago, 'total': total, 'ja_pago': antes,
                'saldo_antes': None, 'saldo_depois': None,
                'falta': False, 'fecha': False, 'excede': False}

    saldo_antes = total - antes
    saldo_depois = saldo_antes - pago

    return {
        'legivel': True,
        'pago': pago,
        'total': total,
        'ja_pago': antes,
        'saldo_antes': saldo_antes,
        'saldo_depois': saldo_depois,
        'falta': saldo_depois > TOLERANCIA,
        'fecha': abs(saldo_depois) <= TOLERANCIA,
        'excede': saldo_depois < -TOLERANCIA,
    }


def excesso_explicado(conta: Dict[str, object], acrescimos=None, beevale: bool = False,
                      folha_conferida: bool = False) -> bool:
    """O que passou do saldo é multa/juros do próprio papel, ou a taxa da BeeVale?

    ⚠️ 30/12/2026. A trava do pagamento a maior recusava casos em que pagar
    a mais é o esperado, e eles iam para a baixa à mão:

    - boleto pago em atraso: a diferença é a multa + juros que o comprovante
      mostra. Segue a baixa de sempre, que leva o acréscimo ao Omie como juros;
    - BeeVale: a SP é o valor base e o Pix sai com 1,5% de taxa;
    - folha da SomaPay (31/12/2026): R$ 1,00 por colaborador. Quem confere essa
      conta é `core._conferir_taxa_da_folha`, que roda ANTES desta trava e recusa
      a que não fecha. `folha_conferida` diz que ela passou.

    Só passa quando a diferença FECHA com um deles. Qualquer outra sobra
    continua parada. E só na SP sem pagamento anterior: com parte já paga, a
    conta deixa de ser certa e é melhor alguém olhar.
    """
    if not conta.get('legivel') or not conta.get('excede') or conta['ja_pago'] > ZERO:
        return False
    if folha_conferida:
        return True
    sobra = conta['pago'] - conta['total']
    juros = money_to_decimal(acrescimos) or ZERO
    if juros > ZERO and abs(sobra - juros) <= TOLERANCIA:
        return True
    if beevale:
        taxa = (conta['total'] * TAXA_BEEVALE).quantize(Decimal('0.01'))
        return abs(sobra - taxa) <= Decimal('0.02')
    return False


def precisa_de_decisao(conta: Dict[str, object], modo: str) -> bool:
    """Este pagamento tem de esperar alguém dizer o que ele é?

    Só quando sobra saldo E ninguém declarou o modo. Pagamento que fecha a SP
    (ou que passa dela, que é o caso dos juros) segue o caminho de sempre.
    """
    if normalizar_modo(modo) in MODOS_VALIDOS:
        return False
    return bool(conta.get('legivel')) and bool(conta.get('falta'))


def frase_da_decisao(sp_id, conta: Dict[str, object]) -> str:
    """O que a tela mostra. Os quatro números, porque é olhando para eles que
    a pessoa sabe qual das duas coisas aconteceu."""
    if not conta.get('legivel'):
        return (f'O comprovante parece ser de pagamento parcial da SP {sp_id}, mas não '
                'deu para ler o valor do comprovante ou o da SP. Confira antes de baixar.')

    partes = [
        f'A SP {sp_id} pede R$ {decimal_to_br(conta["total"])} e este comprovante é de '
        f'R$ {decimal_to_br(conta["pago"])}.'
    ]
    if conta['ja_pago'] and conta['ja_pago'] > ZERO:
        partes.append(
            f'Já tinham sido pagos R$ {decimal_to_br(conta["ja_pago"])} antes, então o '
            f'saldo era de R$ {decimal_to_br(conta["saldo_antes"])}.')
    partes.append(
        f'Se for BAIXA PARCIAL, ficam R$ {decimal_to_br(conta["saldo_depois"])} em aberto '
        'no Omie. Se o VALOR DO TÍTULO foi reduzido, o título passa a valer '
        f'R$ {decimal_to_br(conta["pago"])} e fecha. Diga qual dos dois na tela de '
        'Comprovantes — o robô não tem como saber pelo papel.')
    return ' '.join(partes)


def pagamentos_da_sp(sp_id, baixas: List[Dict[str, str]],
                     ignorar_fingerprint: str = '') -> Decimal:
    """Soma o que já foi pago nesta SP, pelo registro de baixas.

    `ignorar_fingerprint` existe para o reenvio do MESMO comprovante não contar
    duas vezes: ele já está no registro, e somá-lo faria o saldo mentir.
    """
    alvo = as_string(sp_id)
    if not alvo:
        return ZERO
    total = ZERO
    for linha in baixas or []:
        if as_string(linha.get('sp')) != alvo:
            continue
        if ignorar_fingerprint and as_string(linha.get('fingerprint')) == ignorar_fingerprint:
            continue
        valor = money_to_decimal(linha.get('valor'))
        if valor is not None:
            total += valor
    return total


def comprovantes_da_sp(sp_id, baixas: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """Os comprovantes já registrados nesta SP, na ordem em que entraram.

    Serve ao compilado: quando a última parcela fecha o título, os PDFs das
    anteriores precisam ser juntados a ela num arquivo só.
    """
    alvo = as_string(sp_id)
    if not alvo:
        return []
    return [l for l in (baixas or []) if as_string(l.get('sp')) == alvo]


def status_da_planilha(modo: str, conta: Dict[str, object]) -> str:
    """O que vai na coluna Status Pgt.

    "Pago Parcial" é status que a planilha, o Pipefy e a tela do Análise de SPs
    já conhecem desde outubro — não se está estreando nada.
    """
    if normalizar_modo(modo) != MODO_PARCIAL:
        return 'Pago'
    return 'Pago Parcial' if conta.get('falta') else 'Pago'


def valor_para_o_titulo(modo: str, conta: Dict[str, object],
                        acrescimos=None) -> Optional[Decimal]:
    """O `valor_documento` que vai ao Omie no AlterarContaPagar.

    - **parcial**: o valor da SP, intocado. É isto que deixa o saldo em aberto,
      e é o que o Make da empresa faz no pagamento parcelado.
    - **reduzir**: o valor pago, que passa a ser o valor do título.
    - **integral**: o de sempre — valor pago menos acréscimos, porque juros não
      aumentam o título, entram no campo de juros da baixa.
    """
    if not conta.get('legivel'):
        return None
    modo = normalizar_modo(modo)
    if modo == MODO_PARCIAL:
        return conta['total']
    if modo == MODO_REDUZIR:
        return conta['pago']
    acresc = money_to_decimal(acrescimos) or ZERO
    return conta['pago'] - acresc
