# -*- coding: utf-8 -*-
from __future__ import annotations

import re
from .models import ExtractedReceipt
from .utils import normalize_text, only_digits, money_to_decimal, decimal_to_br, clean_account, as_string

FGTS_CNPJ = '00360305000104'
BEEVALE_TEXT = 'beevale pagamentos e beneficios'

# Frases que provam que o pagamento NÃO aconteceu. Comparadas contra o texto já
# normalizado (minúsculas, sem acento). O Bradesco usa redações diferentes para
# a mesma coisa — "Operação Não Realizada" no Pix, "Transação Não Realizada" no
# boleto, e a linha de aprovação pendente quando falta assinatura ou saldo.
# Só entram aqui frases que não têm outra leitura possível.
FRASES_RECUSA = (
    'operacao nao realizada',
    'operacao nao efetivada',
    'operacao nao efetuada',
    'transacao nao realizada',
    'transacao nao efetivada',
    'transacao nao efetuada',
    'pagamento nao realizado',
    'pagamento nao efetivado',
    'pagamento nao efetuado',
    'nao foi efetuada',
    'nao foi efetuado',
    'nao foi realizada',
    'nao foi realizado',
    'pendente de aprovacao',
    'aguardando aprovacao',
    'transacao cancelada',
    'pagamento cancelado',
    'operacao cancelada',
)


# O "EndToEnd" do Pix: E + 8 dígitos do banco + 12 da data/hora + 11 livres.
# No layout "Confirmação de Operação" do Bradesco ele vem no campo Identificação,
# e é a prova mais forte de que o pagamento foi Pix — esse layout NÃO escreve a
# palavra "Pix" em lugar nenhum.
END_TO_END = re.compile(r'\bE\d{20}[A-Za-z0-9]{11}\b')

# ⚠️ "doc" e "ted" como PEDAÇO de palavra deram comprovante classificado errado.
# Todo comprovante do Bradesco traz a linha "Documento: 0", e "documento" contém
# "doc" — então `'doc' in texto` era verdadeiro SEMPRE. Pix sem a palavra "Pix"
# caía em "transferência" por causa disso, e o casamento por valor + conta era
# recusado porque o tipo do comprovante não batia com o tipo da SP.
MARCA_TRANSFERENCIA = re.compile(r'\b(transferencia|ted|doc)\b')


def _tem_marca_de_boleto(norm: str) -> bool:
    n = norm or ''
    return 'boleto' in n or 'codigo de barras' in n or 'linha digitavel' in n


def _tem_marca_de_pix(texto: str, norm: str) -> bool:
    """Diz se o comprovante é de Pix.

    A palavra "Pix" resolve quando ela existe. Quando não existe — o caso do
    layout "Confirmação de Operação / Pagar" —, valem o EndToEnd no campo
    Identificação, o campo TXID e o campo Chave, que só aparecem em Pix. Esses
    três não valem num papel que já tem cara de boleto, para não trocar a
    classificação de quem hoje é lido certo.
    """
    n = norm or ''
    if 'pix' in n:
        return True
    if _tem_marca_de_boleto(n):
        return False
    return bool(END_TO_END.search(texto or '')) or 'txid' in n or 'chave' in n


def _tem_marca_de_transferencia(norm: str) -> bool:
    return bool(MARCA_TRANSFERENCIA.search(norm or ''))


def receipt_recusado(norm: str) -> bool:
    """Diz se o texto (já normalizado) é de um pagamento que o banco não fez."""
    return any(frase in (norm or '') for frase in FRASES_RECUSA)


def parse_bradesco_text(filename: str, page: int, text: str, drive_link: str = '', fingerprint: str = '') -> ExtractedReceipt:
    r = ExtractedReceipt(filename=filename, page=page, text=text or '', drive_link=drive_link, fingerprint=fingerprint)
    norm = normalize_text(text)
    digits = only_digits(text)

    # Comprovante que o banco NÃO efetivou nunca pode virar baixa: o dinheiro
    # não saiu. Barrado antes de extrair qualquer campo, para que nem valor nem
    # código de barras cheguem ao casador.
    if receipt_recusado(norm):
        r.tipo_comprovante = 'operacao_nao_realizada'
        r.pendencias.append('Comprovante recusado: o banco não efetivou a operação.')
        return r  # ignora completamente — não extrai nada

    r.id_pipefy = extract_id_pipefy(text)
    r.descricao = extract_descricao(text)
    r.valor_pago = extract_valor_pago(text)
    r.acrescimos = extract_acrescimos(text) or '0,00'
    r.tarifa = extract_tarifa(text) or '0,00'
    r.data_pagamento = extract_data_pagamento(text)
    r.forma_pagamento = classify_payment_type(text)
    r.nome_recebedor = extract_nome_recebedor(text)
    r.nome_pagador = extract_nome_pagador(text)
    r.documento_recebedor = extract_documento_recebedor(text)
    r.documento_pagador = extract_documento_pagador(text)
    r.agencia_origem, r.conta_origem, r.conta_origem_raw = extract_conta_origem(text)
    r.conta_destino_raw = extract_conta_destino(text)
    r.chave_pix_destino = extract_chave_pix(text)
    r.codigo_barras = extract_codigo_barras(text)
    r.identificador = extract_identificador(text)

    # ⚠️ A Somapay NÃO tem mais tratamento próprio — removida em 16/10/2026 a
    # pedido do dono. Comprovante do Bradesco transferindo para a Somapay passa
    # a ser lido como qualquer outro comprovante do Bradesco (Pix ou
    # transferência), e o comprovante emitido pela própria Somapay deixou de ser
    # usado pela empresa. Ver o HISTORICO.md da área.
    if (('cef matriz' in norm or 'caixa economica federal' in norm) and FGTS_CNPJ in digits):
        r.tipo_comprovante = 'fgts_rescisorio'
    elif BEEVALE_TEXT in norm:
        r.tipo_comprovante = 'beevale'
    elif _tem_marca_de_pix(text, norm):
        r.tipo_comprovante = 'pix'
    elif _tem_marca_de_boleto(norm):
        r.tipo_comprovante = 'boleto'
    elif _tem_marca_de_transferencia(norm):
        r.tipo_comprovante = 'transferencia'
    else:
        r.tipo_comprovante = 'bradesco'

    r.confianca = build_confidence(r)
    for campo in ('valor_pago', 'data_pagamento'):
        if not getattr(r, campo):
            r.pendencias.append(f'Campo não extraído: {campo}')
    if not r.conta_origem and not r.conta_origem_raw:
        r.pendencias.append('Conta origem não extraída')
    return r


def extract_id_pipefy(text: str) -> str:
    r"""O número da SP escrito no comprovante.

    ⚠️ O LIMITE `(?![0-9A-Za-z])` É O CONSERTO DE 19/12/2026, e ele vale dinheiro.

    O Pix do FGTS traz, na Descrição, o identificador da transação da CAIXA:
    `9990874ec4414be8892affdcdb8db3e6` — trinta e dois caracteres de hexadecimal.
    Com o limite antigo (`(?!\d)`), os sete primeiros dígitos eram lidos como se
    fossem o número da SP: o robô "localizou" a SP 9990874, que não existe, e
    pediu ao Omie para baixar `Int9990874`. O Omie recusou ("Lançamento não
    cadastrado") — então não houve pagamento errado —, mas a SP de verdade
    (R$ 71.036,39 de FGTS) ficou sem baixar, e a mensagem de erro mandava
    "resolver no Omie", que não era o problema.

    Com o limite novo, dígitos grudados em letra não são número de SP. O
    comprovante segue para o casamento por valor, que é o certo para o FGTS.
    """
    patterns = [
        r'Descri[cç][aã]o\s*:?\s*(\d{7,12})(?![0-9A-Za-z])',
        r'DESCRI[CÇ][AÃ]O\s*:?\s*(\d{7,12})(?![0-9A-Za-z])',
        r'\bSP\s*:?\s*(\d{7,12})(?![0-9A-Za-z])\b',
        r'\bID\s*:?\s*(\d{7,12})(?![0-9A-Za-z])\b',
    ]
    for p in patterns:
        m = re.search(p, text or '', flags=re.I)
        if m:
            id_encontrado = m.group(1)
            # Evita capturar início de QR Code Pix/EMV
            if id_encontrado.startswith('000201'):
                continue
            return id_encontrado
    return ''


def extract_descricao(text: str) -> str:
    m = re.search(r'Descri[cç][aã]o\s*:?\s*([^\n\r]+)', text or '', flags=re.I)
    return as_string(m.group(1)) if m else ''


def _first_money_after(patterns, text: str, ignorar_zero: bool = False) -> str:
    zerado = ''
    for p in patterns:
        m = re.search(p, text or '', flags=re.I | re.S)
        if m:
            val = money_to_decimal(m.group(1))
            if val is None:
                continue
            if ignorar_zero and val == 0:
                # Guarda o zero só para o caso de não haver outro valor no papel.
                zerado = zerado or decimal_to_br(val)
                continue
            return decimal_to_br(val)
    return zerado


def extract_valor_pago(text: str) -> str:
    # Prioriza "Valor total" (total pago) sobre "Valor R$" (valor original do boleto)
    #
    # ⚠️ ZERO NÃO É VALOR PAGO — 30/12/2026. O Pix por QR Code, quando salvo na
    # hora do pagamento, traz "Valor: R$ 6.343,96" e, mais abaixo, "Valor final
    # R$ 0,00". Como "Valor final" vem antes na lista, a leitura devolvia 0,00 e
    # nenhuma SP casava: foi assim com toda BeeVale e toda SomaPay desse leiaute.
    # A 2ª via do mesmo Pix não tem esse campo, e por isso baixava.
    return _first_money_after([
        r'Valor\s+Depositado\s*:?\s*R?\$?\s*([\d\.]+,\d{2})',
        r'Valor\s+total\s*:?\s*R?\$?\s*([\d\.]+,\d{2})',
        r'Valor\s+do\s+pagamento\s*:?\s*R?\$?\s*([\d\.]+,\d{2})',
        r'Valor\s+(?:pago|transferido)\s*:?\s*R?\$?\s*([\d\.]+,\d{2})',
        r'Valor\s+final\s*R?\$?\s*([\d\.]+,\d{2})',
        r'Valor\s*:?\s*R\$\s*([\d\.]+,\d{2})',
        r'R\$\s*([\d\.]+,\d{2})',
    ], text, ignorar_zero=True)


def extract_acrescimos(text: str) -> str:
    """Extrai acréscimos totais (juros + multa somados).
    O Bradesco exibe juros e multa separados. O Omie recebe o total.
    """
    # Tenta campo já somado primeiro
    acresc_direto = _first_money_after([
        r'Acr[eé]scimos?\s*(?:\(.*?\))?\s*:?\s*R?\$?\s*([\d\.]+,\d{2})',
    ], text)
    if acresc_direto and acresc_direto != '0,00':
        return acresc_direto

    # Soma juros + multa individualmente
    from decimal import Decimal
    juros_str = _first_money_after([r'Juros\s*:?\s*R?\$?\s*([\d\.]+,\d{2})'], text)
    multa_str = _first_money_after([r'Multa\s*:?\s*R?\$?\s*([\d\.]+,\d{2})'], text)
    juros = money_to_decimal(juros_str) or Decimal('0')
    multa = money_to_decimal(multa_str) or Decimal('0')
    total = juros + multa
    if total > Decimal('0'):
        return decimal_to_br(total)
    return '0,00'


def extract_tarifa(text: str) -> str:
    return _first_money_after([
        r'Tarifa[^\d]{0,30}([\d\.]+,\d{2})',
    ], text)


def extract_data_pagamento(text: str) -> str:
    patterns = [
        r'Data\s+do\s+Dep[oó]sito\s*:?\s*(\d{2}/\d{2}/\d{4})',
        r'Data\s*(?:do pagamento|da opera[cç][aã]o|de pagamento)?\s*:?\s*(\d{2}/\d{2}/\d{4})',
        r'Pagamento\s*realizado\s*em\s*(\d{2}/\d{2}/\d{4})',
        r'\b(\d{2}/\d{2}/\d{4})\b',
    ]
    for p in patterns:
        m = re.search(p, text or '', flags=re.I)
        if m:
            return m.group(1)
    return ''


def classify_payment_type(text: str) -> str:
    n = normalize_text(text)
    if 'beevale' in n:
        return 'BeeVale'
    if _tem_marca_de_pix(text, n):
        return 'Pix'
    if _tem_marca_de_boleto(n):
        return 'Boleto'
    if _tem_marca_de_transferencia(n):
        return 'Transferência Bancária'
    return ''


def extract_nome_recebedor(text: str) -> str:
    patterns = [
        r'(?:Favorecido|Recebedor|Benefici[aá]rio|Destino)\s*:?\s*([^\n\r]+)',
        r'Nome\s*do\s*recebedor\s*:?\s*([^\n\r]+)',
        # Layout "Confirmação de Operação": o rótulo é só "Nome:", e quem diz que
        # é do recebedor é o bloco acima ("Dados de quem recebeu"). Sem a âncora,
        # "Nome:" pegaria o pagador em outros papéis.
        r'quem\s*\n?\s*recebeu[\s\S]{0,40}?Nome\s*:?\s*([^\n\r]+)',
    ]
    for p in patterns:
        m = re.search(p, text or '', flags=re.I)
        if m:
            return as_string(m.group(1))[:120]
    return ''


def extract_identificador(text: str) -> str:
    """O que diz que DOIS comprovantes são dois pagamentos, e não o mesmo duas vezes.

    Serve ao desempate por lote: só dá para distribuir N comprovantes entre N
    SPs de mesmo valor se os N forem mesmo pagamentos diferentes.

    A ordem importa. O "Identificador" e o "Documento" são por pagamento; o
    "N° de controle" é do lote inteiro e se repete entre as páginas — por isso
    vem por último. Comprovante que só tenha o número de controle acaba com
    identificador repetido, o desempate não acontece e ele fica pendente. É o
    resultado seguro.
    """
    patterns = [
        r'Identificador\s*:?\s*([A-Za-z0-9]{8,})',
        # Sicredi Pix: o melhor identificador que existe no papel.
        r'ID\s+da\s+transa[cç][aã]o\s*:?\s*([A-Za-z0-9]{8,})',
        # Sicredi: a autenticação vem com pontos e muda a cada pagamento.
        r'Autentica[cç][aã]o\s+Eletr[oô]nica\s*:?\s*([A-Za-z0-9.]{8,})',
        r'N[úu]mero\s+de\s+Autentica[cç][aã]o\s*:?\s*([A-Za-z0-9]{6,})',
        r'Comprovante\s+de\s+Dep[óo]sito\s+n[ºo°]\s*:?\s*(\d{6,})',
        # Layout "Confirmação de Operação": o EndToEnd do Pix, que é único por
        # pagamento. Sem ele, só sobrava o N° de controle, que se repete em todos
        # os pagamentos do mesmo lote e trava o desempate.
        r'Identifica[cç][aã]o\s*:?\s*(E\d{20}[A-Za-z0-9]{11})',
        r'Documento\s*:?\s*(\d{4,})',
        # Os dois formatos de "controle" ficam por último: no Bradesco ele é do
        # lote inteiro. No Sicredi muda a cada pagamento, mas ali a autenticação
        # já resolveu antes de chegar aqui.
        r'N[úu]mero\s+de\s+Controle\s*:?\s*([\d\.]{6,})',
        r'N[°º]\s*de\s*controle\s*:?\s*([\d\.]{6,})',
    ]
    for p in patterns:
        m = re.search(p, text or '', flags=re.I)
        if m:
            return as_string(m.group(1))
    return ''


def extract_chave_pix(text: str) -> str:
    """Chave PIX de quem recebeu.

    É o identificador exato da conta de destino: cada conta cadastrada na
    BaseBancos tem a sua. Vale mais que qualquer regra por nome ou por número
    de conta.
    """
    m = re.search(r'Chave\s*:?\s*([^\n\r]+)', text or '', flags=re.I)
    return as_string(m.group(1))[:120] if m else ''


def extract_nome_pagador(text: str) -> str:
    """Nome de quem PAGOU.

    Hoje serve só ao diagnóstico — nenhuma regra de baixa depende dele desde
    que o tratamento próprio da Somapay saiu (16/10/2026).
    """
    patterns = [
        r'(?:Depositante|Pagador|Empregadora)\s*:?\s*([^\n\r]+)',
        r'Nome\s+do\s+Pagador\s*:?\s*([^\n\r]+)',
    ]
    for p in patterns:
        m = re.search(p, text or '', flags=re.I)
        if m:
            return as_string(m.group(1))[:120]
    return ''


def extract_documento_recebedor(text: str) -> str:
    """CPF/CNPJ de quem RECEBEU.

    ⚠️ O rótulo vem primeiro, e a ordem é load-bearing. Sem isso, a varredura
    solta pega o primeiro número com cara de documento — já houve comprovante
    cujo número de depósito tinha 14 dígitos, exatamente o tamanho de um CNPJ, e
    ele era lido como se fosse o documento do beneficiário.
    """
    rotulados = [
        r'(?:Benefici[aá]rio|Favorecido|Recebedor|Credor)\s*:?[^\n\r]{0,80}?'
        r'\n?\s*CPF(?:/CNPJ)?\s*:?\s*([\d./\-]{11,20})',
        r'CPF\s+do\s+Benefici[aá]rio\s*:?\s*([\d./\-]{11,20})',
        r'CPF/CNPJ\s+do\s+Benefici[aá]rio\s*:?\s*([\d./\-]{11,20})',
        # Layout "Confirmação de Operação": "Dados de quem recebeu ... CPF/CNPJ:".
        r'quem\s*\n?\s*recebeu[\s\S]{0,80}?CPF(?:/CNPJ)?\s*:?\s*([\d./\-]{11,20})',
    ]
    for p in rotulados:
        m = re.search(p, text or '', flags=re.I)
        if m:
            doc = only_digits(m.group(1))
            if len(doc) in (11, 14):
                return doc

    # ⚠️ A varredura solta só vale fora de uma sequência maior. Sem as bordas,
    # ela tirava 14 dígitos de dentro do EndToEnd do Pix
    # ("E60746948202612191809C0624…") e devolvia um CNPJ que não existe —
    # acontecia justamente quando o CPF do recebedor vinha mascarado.
    m = re.search(
        r'(?<![0-9A-Za-z])((?:\d{2}\.?\d{3}\.?\d{3}/?\d{4}-?\d{2})'
        r'|(?:\d{3}\.?\d{3}\.?\d{3}-?\d{2}))(?![0-9A-Za-z])', text or '')
    return only_digits(m.group(1)) if m else ''


def extract_documento_pagador(text: str) -> str:
    """CPF/CNPJ de quem PAGOU.

    Diz de qual empresa do grupo saiu o dinheiro. Hoje serve só ao
    diagnóstico — nenhuma regra de baixa depende dele.
    """
    patterns = [
        r'(?:Depositante|Pagador|Empresa|Empregadora)\s*:?[^\n\r]{0,80}?'
        r'\n?\s*CNPJ(?:/CPF)?\s*:?\s*([\d./\-]{11,20})',
        r'CPF/CNPJ\s+do\s+Pagador\s*:?\s*([\d./\-]{11,20})',
    ]
    for p in patterns:
        m = re.search(p, text or '', flags=re.I)
        if m:
            doc = only_digits(m.group(1))
            if len(doc) in (11, 14):
                return doc
    return ''


def extract_conta_origem(text: str):
    patterns = [
        r'Conta\s*(?:origem|de origem)?\s*:?\s*(\d{3,5})\s*[|/\- ]+\s*(\d{1,8}\s*-\s*\d)',
        r'Ag[eê]ncia\s*:?\s*(\d{3,5}).{0,50}?Conta\s*:?\s*(\d{1,8}\s*-\s*\d)',
        r'(\d{3,5})\s*\|\s*(\d{1,8}\s*-\s*\d)\s*\|\s*Conta',
    ]
    for p in patterns:
        m = re.search(p, text or '', flags=re.I | re.S)
        if m:
            ag, cc = m.group(1), clean_account(m.group(2))
            return ag, cc, f'{ag} | {cc}'
    return '', '', ''


def extract_conta_destino(text: str) -> str:
    m = re.search(r'Conta\s*(?:destino|favorecido|benefici[aá]rio)\s*:?\s*([^\n\r]+)', text or '', flags=re.I)
    return as_string(m.group(1)) if m else ''


def extract_codigo_barras(text: str) -> str:
    """Extrai código de barras/linha digitável de boletos.

    Normaliza para apenas números para permitir comparação direta com SPsBD,
    mesmo que o comprovante venha com espaços e a planilha sem formatação.
    """
    txt = text or ''

    patterns = [
        # Ex.: 23793 45602 90250 077923 58004 480305 2 14370000052240
        r'Código\s+de\s+barras\s*:?\s*([0-9\s\.\-]{44,80})',
        r'Codigo\s+de\s+barras\s*:?\s*([0-9\s\.\-]{44,80})',
        r'Linha\s+digit[aá]vel\s*:?\s*([0-9\s\.\-]{44,80})',
    ]

    for p in patterns:
        m = re.search(p, txt, flags=re.I)
        if m:
            digits = only_digits(m.group(1))
            if len(digits) >= 44:
                return digits

    digits_all = only_digits(txt)
    m = re.search(r'(\d{44,48})', digits_all)
    return m.group(1) if m else ''


def build_confidence(r: ExtractedReceipt) -> dict:
    return {
        'id_pipefy': 0.98 if r.id_pipefy else 0.0,
        'valor_pago': 0.90 if r.valor_pago else 0.0,
        'data_pagamento': 0.90 if r.data_pagamento else 0.0,
        'conta_origem': 0.85 if r.conta_origem else 0.0,
        'forma_pagamento': 0.80 if r.forma_pagamento else 0.0,
    }