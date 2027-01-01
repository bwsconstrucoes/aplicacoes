# -*- coding: utf-8 -*-
"""
contas_misturadas.py — A REGRA ÚNICA: esta SP mistura obras de contas de pagamento
diferentes? (01/01/2027, etapa 1 da orientação "contas misturadas").

O dono: uma SP com obras de contas diferentes faz uma conta pagar despesa de outra,
e o ressarcimento "não poderia ser feito depois (…) tudo rastreável". Antes de barrar
na criação (Frente A), avisar no agendamento (Frente B) e gerar o ressarcimento
(Frente C), a regra roda SÓ EM LEITURA sobre as SPs novas, para o dono ver o que
TERIA sido barrado.

UM MÓDULO, usado por todos os pontos — para não haver duas regras. Esta parte é PURA:
não lê planilha nem banco; recebe o "obra → conta" por uma função. Quem chama passa
a leitura da aba C. Diários (`conta_da_obra._conta_da_obra`, que inclui o Código
Primário).

A conta que paga segue a MESMA regra da coluna U da SPsBD (fórmula da planilha):
  1. "Conta Origem: <conta>" na descrição da despesa, se houver — lida do texto JÁ
     DECODIFICADO, como a planilha grava (`utils.decodificar_b64_inline`), porque é nele
     que a fórmula procura;
  2. senão, a conta da PRIMEIRA obra da coluna H — e a coluna H é montada pela MESMA
     função que a grava (`sheets._formato_centro_custo_col7`).
  ⚠️ RATEIO MÚLTIPLO (o dono, 01/01/2027): *"são pagas com a informação de dentro da
  descrição: Conta Origem: 0000-0. A fórmula faz a leitura em SPsBD."* A coluna H dele é
  "CONS"; sem "Conta Origem:" a fórmula cairia na conta do CONS — e isso não deveria
  acontecer. Então Rateio Múltiplo SEM "Conta Origem:" fica INCERTO, com o motivo dito,
  em vez de a regra afirmar quem paga.

Obra sem conta cadastrada: NÃO adivinha — volta em `sem_conta`, e a SP fica "incerta".
"Transferência de Recursos" fica fora da regra.
"""

from __future__ import annotations

import json
import re
from decimal import ROUND_HALF_UP, Decimal

from .utils import (as_string, decodificar_b64_inline, limpar_colchetes, normalizar_texto,
                    to_number_br)

CENTAVO = Decimal('0.01')
PROCEDIMENTO_FORA = 'Transferência de Recursos'

# "Conta Origem: 92945-8" (a folha escreve assim na 1ª linha — folha_cards.ROTULO_CONTA_ORIGEM)
_CONTA_ORIGEM = re.compile(r'Conta\s+Origem\s*:\s*0*(\d+-[0-9A-Za-z])', re.IGNORECASE)


def _dinheiro(valor) -> Decimal:
    return Decimal(str(round(float(valor or 0), 2))).quantize(CENTAVO, ROUND_HALF_UP)


def _rateio_multiplo(bruto) -> list:
    """[(obra, percentual, valor ou None)] da 'distribuicao' do Rateio Múltiplo."""
    txt = as_string(bruto).replace('\\"', '"')
    m = re.search(r'"distribuicao"\s*:\s*(\[.*?\])', txt, re.DOTALL)
    if not m:
        return []
    try:
        itens = [d for d in json.loads(m.group(1)) if isinstance(d, dict)]
    except ValueError:
        return []
    saida = []
    for d in itens:
        obra = limpar_colchetes(as_string(d.get('cDesDep')))
        if not obra or obra == '[]':
            continue
        try:
            perc = float(str(d.get('nPerDep') or 0).replace(',', '.'))
        except ValueError:
            perc = 0.0
        valor = d.get('nValDep')
        valor = to_number_br(valor) if valor not in (None, '') else None
        saida.append((obra, perc, valor))
    return saida


def _fechar_no_centavo(partes: list, total: Decimal) -> list:
    """Arredonda cada parte no centavo e põe a sobra na MAIOR, para a soma fechar."""
    if not partes:
        return partes
    arredondadas = [(o, _dinheiro(v)) for o, v in partes]
    sobra = total - sum(v for _o, v in arredondadas)
    if sobra:
        i = max(range(len(arredondadas)), key=lambda k: arredondadas[k][1])
        arredondadas[i] = (arredondadas[i][0], arredondadas[i][1] + sobra)
    return arredondadas


def obras_e_valores(p: dict) -> tuple[list, Decimal, str]:
    """(partes [(obra, valor)], total, de_onde) — as obras da SP como o card as diz.

    de_onde: 'rateio_multiplo' | 'ratear' (Centro de Custo 1 a 5) | 'uma_obra' | 'sem_obra'.
    """
    total = _dinheiro(to_number_br(p.get('ValorTotalDespesa') or 0))
    multiplo = _rateio_multiplo(p.get('RateioMultiplo'))
    if multiplo:
        partes = [(o, (Decimal(str(v)) if v is not None
                       else total * Decimal(str(perc)) / 100)) for o, perc, v in multiplo]
        return _fechar_no_centavo(partes, total), total, 'rateio_multiplo'
    centros = []
    for i in range(1, 6):
        nome = limpar_colchetes(p.get(f'CentroCusto{i}') or '')
        if nome and nome != '[]':
            centros.append((nome, to_number_br(p.get(f'ValorCentroCusto{i}') or 0)))
    rateado = as_string(p.get('RateioMultiCC') or '').lower() in ('sim', 's', 'true', '1')
    if rateado and len(centros) > 1:
        soma = sum(v for _o, v in centros)
        if soma > 0:
            # Os valores do card valem na proporção; a soma fecha com o total da SP.
            partes = [(o, total * Decimal(str(v)) / Decimal(str(soma))) for o, v in centros]
        else:
            partes = [(centros[0][0], total)]
        return _fechar_no_centavo(partes, total), total, 'ratear'
    if centros:
        return [(centros[0][0], total)], total, 'uma_obra'
    return [], total, 'sem_obra'


def conta_origem_da_descricao(descricao) -> str:
    """A conta do "Conta Origem:", no texto como a SPsBD o grava (decodificado)."""
    achado = _CONTA_ORIGEM.search(decodificar_b64_inline(as_string(descricao)))
    return achado.group(1) if achado else ''


def primeira_obra_da_coluna_h(p: dict) -> str:
    """A primeira obra da coluna H, montada pela MESMA função que a grava."""
    from .sheets import _formato_centro_custo_col7
    texto = _formato_centro_custo_col7(p)
    return (texto.split(',')[0] if texto else '').strip()


def telefone_do_responsavel(texto) -> str:
    """'NOME - 85987654321' → '85987654321' (só dígitos; os 11 últimos)."""
    t = limpar_colchetes(as_string(texto))
    if ' - ' not in t:
        return ''
    digitos = re.sub(r'\D', '', t.rsplit(' - ', 1)[1])
    return digitos[-11:] if len(digitos) >= 10 else ''


def responsavel_liberado(p: dict, liberados: list) -> bool:
    """O responsável do card está na lista do financeiro? Pelo ID do registro quando
    vier; senão, pelo TELEFONE no fim do texto. Nunca só pelo nome."""
    bruto = as_string(p.get('ResponsavelSolicitacao'))
    ids = set(re.findall(r'\b\d{6,12}\b', as_string(p.get('ResponsavelSolicitacaoId') or '')))
    telefone = telefone_do_responsavel(bruto)
    for item in liberados or []:
        rid = as_string(item.get('registro_id'))
        tel = re.sub(r'\D', '', as_string(item.get('telefone')))[-11:]
        if rid and rid in ids:
            return True
        if tel and telefone and tel == telefone:
            return True
    return False


def analisar(p: dict, conta_por_obra, liberados=None) -> dict:
    """A resposta da regra para uma SP (payload plano do card).

    `conta_por_obra(obra) -> '50024-0'` ou '' quando a obra não tem conta cadastrada.
    """
    procedimento = as_string(p.get('Procedimento'))
    base = {'procedimento': procedimento,
            'responsavel': limpar_colchetes(as_string(p.get('ResponsavelSolicitacao')))}
    if procedimento == PROCEDIMENTO_FORA:
        return dict(base, fora=True, misturada=False, barrar=False, contas=[], sem_conta=[])
    partes, total, de_onde = obras_e_valores(p)
    contas: dict = {}
    sem_conta = []
    por_obra = []
    for obra, valor in partes:
        conta = as_string(conta_por_obra(obra))
        if not conta:
            sem_conta.append(obra)
        por_obra.append({'obra': obra, 'conta': conta, 'valor': valor,
                         'percentual': (valor / total * 100).quantize(Decimal('0.01'))
                         if total else Decimal('0')})
        if conta:
            item = contas.setdefault(conta, {'conta': conta, 'obras': [], 'valor': Decimal('0')})
            item['obras'].append(obra)
            item['valor'] += valor
    for item in contas.values():
        item['percentual'] = ((item['valor'] / total * 100).quantize(Decimal('0.01'))
                              if total else Decimal('0'))

    origem = conta_origem_da_descricao(p.get('DescricaoDespesa'))
    aviso = ''
    if origem:
        conta_paga, regra_paga = origem, 'Conta Origem na descrição'
    elif de_onde == 'rateio_multiplo':
        conta_paga, regra_paga = '', 'Rateio Múltiplo SEM "Conta Origem:" na descrição'
        aviso = ('Rateio Múltiplo sem "Conta Origem:" na descrição — a planilha cairia na '
                 'conta do CONS. Confira a descrição do card.')
    else:
        primeira = primeira_obra_da_coluna_h(p)
        conta_paga = as_string(conta_por_obra(primeira)) if primeira else ''
        regra_paga = f'1ª obra da coluna H ({primeira})' if primeira else 'sem obra na coluna H'

    # MISTURADA: alguma parte é de conta DIFERENTE da que paga. Cobre as duas formas:
    # obras de contas diferentes, e uma conta só mas paga por outra (Conta Origem).
    devem = [c for c in contas.values() if conta_paga and c['conta'] != conta_paga]
    incerta = bool(sem_conta) or not conta_paga
    misturada = bool(devem) or len(contas) > 1
    liberado = responsavel_liberado(p, liberados or [])
    return dict(
        base, fora=False, de_onde=de_onde, total=total,
        soma_fecha=(sum(o['valor'] for o in por_obra) == total) if por_obra else False,
        obras=por_obra, contas=sorted(contas.values(), key=lambda c: -c['valor']),
        conta_paga=conta_paga, regra_conta_paga=regra_paga,
        devem=sorted(devem, key=lambda c: -c['valor']),
        sem_conta=sem_conta, incerta=incerta, misturada=misturada, aviso=aviso,
        responsavel_liberado=liberado,
        barrar=misturada and not liberado,
        motivo=motivo_de_barrar(contas) if misturada else '')


def _moeda(v: Decimal) -> str:
    inteiro, _, cent = f'{v:.2f}'.partition('.')
    return 'R$ ' + f'{int(inteiro):,}'.replace(',', '.') + ',' + cent


def motivo_de_barrar(contas: dict) -> str:
    """O texto do motivo, como a orientação pede: uma SP para cada conta."""
    itens = sorted(contas.values(), key=lambda c: -c['valor'])
    partes = [f"({i}) {' e '.join(c['obras'])}, {_moeda(c['valor'])}"
              for i, c in enumerate(itens, start=1)]
    return 'OBRAS DE CONTAS DIFERENTES. Lance uma SP para cada conta: ' + '; '.join(partes) + '.'


def conta_por_obra_da_planilha(gc):
    """A leitura de verdade (aba C. Diários, com Código Primário), guardada por SP."""
    from .conta_da_obra import _conta_da_obra
    vistos: dict = {}

    def _f(obra):
        chave = normalizar_texto(obra)
        if chave not in vistos:
            vistos[chave] = _conta_da_obra(gc, obra) if obra else ''
        return vistos[chave]
    return _f
