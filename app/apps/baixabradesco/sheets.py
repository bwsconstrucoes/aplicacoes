# -*- coding: utf-8 -*-
from __future__ import annotations

import os
import json
import base64
from typing import Dict, List, Optional

import gspread
from google.oauth2.service_account import Credentials

from .models import SpRecord, BankAccount
from .utils import as_string, normalize_compact, money_to_decimal, account_key, clean_account, only_digits
from .storage import normalize_dropbox_link

SCOPES = ['https://www.googleapis.com/auth/spreadsheets', 'https://www.googleapis.com/auth/drive']
SPS_SHEET_ID  = '1lrP1HOvwqyXiVdP2kuTgG7sJjl2QXl0WT4lwkd392DA'
BASE_BANCOS_ID = '1C7MWQmr5uFGWuJ18osUNDapiojVXzQ_GxMMDQqxPsBk'


def get_gc():
    raw = os.getenv('GOOGLE_CREDENTIALS_BASE64', '')
    if not raw:
        raise RuntimeError('GOOGLE_CREDENTIALS_BASE64 não configurado.')
    creds_dict = json.loads(base64.b64decode(raw).decode('utf-8'))
    creds = Credentials.from_service_account_info(creds_dict, scopes=SCOPES)
    return gspread.authorize(creds)


def get_sheet_rows(gc, spreadsheet_id: str, aba: str) -> List[Dict[str, str]]:
    ws = gc.open_by_key(spreadsheet_id).worksheet(aba)
    values = ws.get_all_values()
    if not values:
        return []
    headers = [as_string(h) for h in values[0]]
    out = []
    for idx, row in enumerate(values[1:], start=2):
        row = row + [''] * (len(headers) - len(row))
        d = {headers[i]: (row[i] if i < len(row) else '') for i in range(len(headers))}
        d['_row_number'] = idx
        out.append(d)
    return out


def load_spsbd_values(gc=None) -> list:
    """Busca o range A:AK da SPsBD UMA única vez (~52k linhas × 37 colunas).

    É a operação mais pesada de memória do módulo (~150-250 MB em strings).
    Por isso deve ser chamada uma vez por request e o resultado compartilhado
    entre load_spsbd_operacional e load_spsbd_omie_pendente — antes cada uma
    fazia sua própria chamada, dobrando o pico de RAM.
    """
    gc = gc or get_gc()
    ws = gc.open_by_key(SPS_SHEET_ID).worksheet('SPsBD')
    return ws.get('A:AK')


# A aba que o dono criou em 14/11/2026 para tirar as 52 mil linhas do caminho.
# Ela espelha a SPsAgendar (as SPs operacionais) mas com as MESMAS COLUNAS da
# SPsBD — por isso os mesmos índices e o mesmo leitor servem para as duas.
ABA_ENXUTA = 'baixabradesco'


def load_baixabradesco_values(gc=None) -> list:
    """Lê a aba enxuta. Devolve [] quando ela não existe ou está vazia.

    Palavras do dono: *"a probabilidade do registro que a aplicação procura
    estar em SPsAgendar é perto de 100%. Todavia nela não ficam todas as
    informações. Criei a aba 'baixabradesco'. Nela sim estão os mesmos
    registros de SPsAgendar só que com as mesmas informações de SPsBD. Então,
    primeiro procure nela. Se não achar, só então você vai pra SPsBD."*

    Devolver lista vazia em vez de levantar erro é de propósito: se a aba for
    renomeada ou apagada, o robô volta a ler a SPsBD inteira — mais lento, mas
    funcionando. Baixa que para vale menos que baixa devagar.
    """
    gc = gc or get_gc()
    try:
        ws = gc.open_by_key(SPS_SHEET_ID).worksheet(ABA_ENXUTA)
        return ws.get('A:AK') or []
    except Exception:
        return []


def load_spsbd_index(gc=None) -> Dict[str, SpRecord]:
    gc = gc or get_gc()
    rows = get_sheet_rows(gc, SPS_SHEET_ID, 'SPsBD')
    idx = {}
    for r in rows:
        sp = row_to_sp_record(r)
        if sp.id:
            idx[sp.id] = sp
    return idx




# Coluna AC da aba enxuta: o número da linha onde aquele registro vive na
# SPsBD. Informação do dono em 14/11/2026, e ela economiza a SEGUNDA leitura
# gigante — a da gravação, que varria a coluna A inteira para achar a linha.
IDX_LINHA_NA_SPSBD = 28   # AC, 0-based


def load_spsbd_operacional(gc=None, values: list | None = None,
                           linha_vem_da_coluna_ac: bool = False) -> Dict[str, SpRecord]:
    """Carrega apenas SPs operacionais da SPsBD (O=Pagar + AB=agendar/agendado/falhaagendar).

    ⚠️ ws.get('A:AK') traz TODAS as ~52k linhas (só limita colunas). Por isso,
    passe `values` pré-carregado via load_spsbd_values() quando este loader for
    usado junto com load_spsbd_omie_pendente — evita baixar tudo duas vezes.
    Usado para matches sem ID (fgts, boleto sem barcode, pix agendado).
    """
    if values is None:
        values = load_spsbd_values(gc)
    all_values = values
    if not all_values or len(all_values) < 2:
        return {}

    headers = all_values[0]
    # Índices das colunas de filtro (0-based)
    IDX_O  = 14  # Status Pgt
    IDX_AB = 27  # Agendado

    # ⚠️ "PAGO PARCIAL" ENTROU EM 24/12/2026, e sem isso a baixa parcial não
    # fecharia: a SP paga pela metade sai de "Pagar" e, fora deste índice, o
    # comprovante do complemento não acha SP nenhuma. Ela está aberta — tem saldo
    # a pagar —, e a conta do valor (ver `parcial.py`) recusa comprovante que
    # passe desse saldo.
    STATUS_PGT_OK   = {'pagar', 'pago parcial'}
    STATUS_AGEND_OK = {'agendar', 'agendado', 'falhaagendar'}

    result = {}
    for row_num, row in enumerate(all_values[1:], start=2):
        status_pgt   = (row[IDX_O]  if IDX_O  < len(row) else '').strip().lower()
        status_agend = (row[IDX_AB] if IDX_AB < len(row) else '').strip().lower()

        if status_pgt not in STATUS_PGT_OK or status_agend not in STATUS_AGEND_OK:
            continue

        # Só materializa dict/estende a linha para as poucas que passam no filtro
        row = list(row) + [''] * (len(headers) - len(row))
        r = {headers[i]: row[i] for i in range(len(headers))}
        # Lendo a aba enxuta, `row_num` é a linha DELA — inútil para gravar na
        # SPsBD. A coluna AC diz a linha de verdade. Quando ela não vier
        # preenchida, fica sem número e a gravação cai na busca pelo ID, que é
        # o caminho de sempre.
        linha_real = 0
        if linha_vem_da_coluna_ac:
            bruto = row[IDX_LINHA_NA_SPSBD] if IDX_LINHA_NA_SPSBD < len(row) else ''
            try:
                linha_real = int(str(bruto).strip() or 0)
            except Exception:
                linha_real = 0
            if linha_real < 2:          # 1 é o cabeçalho; 0 é "não sei"
                linha_real = 0
        r['_row_number'] = linha_real if linha_vem_da_coluna_ac else row_num
        sp = row_to_sp_record(r)
        if sp.id:
            result[sp.id] = sp

    return result


DIAS_OMIE_PENDENTE = 30   # janela de "pago recentemente", ver abaixo


def _pago_ha_pouco(data_pgt: str, dias: int = DIAS_OMIE_PENDENTE) -> bool:
    """Diz se a data de pagamento (dd/mm/aaaa) cabe na janela recente."""
    from datetime import datetime, timedelta
    texto = as_string(data_pgt)
    if not texto:
        return False
    for formato in ('%d/%m/%Y', '%Y-%m-%d', '%d/%m/%y'):
        try:
            quando = datetime.strptime(texto[:10], formato)
        except ValueError:
            continue
        return quando >= datetime.now() - timedelta(days=dias)
    return False


def load_spsbd_omie_pendente(gc=None, values: list | None = None) -> Dict[str, SpRecord]:
    """SPs em que a planilha diz Pago mas o Omie pode não ter sido baixado.

    Critério: O=Pago + comprovante preenchido + (sem data de pagamento **OU**
    pago nos últimos 30 dias).

    ⚠️ A parte dos 30 dias entrou em 13/09/2026 e conserta um buraco real: a
    regra antiga exigia a **data de pagamento vazia**. Só que a gravação da
    planilha escreve status, carimbo, data, comprovante e conta de uma vez —
    então uma SP com a planilha gravada por inteiro e o Omie pendente ficava
    **fora** deste índice, e o comprovante reenviado não achava nada. Foi
    exatamente o que aconteceu com duas SPs do dono.

    A janela existe por memória: sem ela, "O=Pago + comprovante" traria dezenas
    de milhares de linhas das ~52 mil da planilha. Trinta dias é a janela em que
    alguém ainda percebe e reenvia o comprovante.

    Aceita `values` pré-carregado (ver load_spsbd_values) pelo mesmo motivo
    de memória descrito em load_spsbd_operacional.
    """
    if values is None:
        values = load_spsbd_values(gc)
    all_values = values
    if not all_values or len(all_values) < 2:
        return {}

    headers = all_values[0]
    IDX_O  = 14  # Status Pgt (O)
    IDX_X  = 23  # Data Pagamento (X)
    IDX_AG = 32  # Comprovante (AG)

    result = {}
    for row_num, row in enumerate(all_values[1:], start=2):
        status_pgt = (row[IDX_O]  if IDX_O  < len(row) else '').strip().lower()
        data_pgt   = (row[IDX_X]  if IDX_X  < len(row) else '').strip()
        comprovante= (row[IDX_AG] if IDX_AG < len(row) else '').strip()

        if status_pgt != 'pago':
            continue
        if not comprovante:
            continue
        # Sem data de pagamento, ou paga há pouco: nos dois casos o Omie ainda
        # pode estar pendente e vale deixar o comprovante reenviado alcançar.
        if data_pgt and not _pago_ha_pouco(data_pgt):
            continue

        row = list(row) + [''] * (len(headers) - len(row))
        r = {headers[i]: row[i] for i in range(len(headers))}
        r['_row_number'] = row_num
        sp = row_to_sp_record(r)
        if sp.id:
            result[sp.id] = sp

    return result


def load_spsagendar(gc=None) -> List[SpRecord]:
    """Lê a aba SPsAgendar — filtro operacional vindo de SPsBD."""
    gc = gc or get_gc()
    rows = get_sheet_rows(gc, SPS_SHEET_ID, 'SPsAgendar')
    return [row_to_spsagendar_record(r) for r in rows if as_string(r.get('ID') or r.get('A'))]


def row_to_sp_record(r: Dict[str, str]) -> SpRecord:
    # Mapeamento real da SPsBD (validado pelo usuário em 03/05/2026):
    # A=ID, B=Solicitação, C=Vencim., D=Nome do Credor, E=CPF/CNPJ,
    # F=Descrição da Despesa, G=Valor Total, H=Centro de Custo,
    # I=Tipo de Despesa, J=Tipo de Pagamento, K=Responsável pelo Registro,
    # L=Dt. Autorização, M=Responsável Autorização, N=Status Aut.,
    # O=Status Pgt, P=Código Integração, Q=Anexo Link, R=Card Link,
    # S=Anexo, T=Card, U=Status Aut. Símbolo, V=Status Pgt. Simbolo,
    # W=Pesquisa, X=Data do Pagamento, Y=Info de Pgt, Z=Parcela,
    # AA=Nº da NF, AB=Agendado, AC=Linha, AD=Nº do Pedido, AE=Anuente,
    # AF=Status Anuencia, AG=Comprovante, AH=Validação,
    # AI=Código de Barras, AJ=ID Pipefy Contrato, AK=Conta Pagamento
    return SpRecord(
        row_number             =int(r.get('_row_number', 0)),
        id                     =as_string(r.get('ID')),
        nome_credor            =as_string(r.get('Nome do Credor')),
        cpf_cnpj               =as_string(r.get('CPF/CNPJ')),
        descricao              =as_string(r.get('Descrição da Despesa')),
        valor_total            =as_string(r.get('Valor Total')),
        centro_custo           =as_string(r.get('Centro de Custo')),
        tipo_pagamento         =as_string(r.get('Tipo de Pagamento')),
        vencimento             =as_string(r.get('Vencim.') or r.get('Vencimento')),
        codigo_integracao_omie =as_string(r.get('Código Integração')),
        status_pgt             =as_string(r.get('Status Pgt')),
        status_agendamento     =as_string(r.get('Agendado')),
        info_pgt               =as_string(r.get('Info de Pgt')),
        numero_nf              =as_string(r.get('Nº da NF')),
        conta_pagamento        =as_string(r.get('Conta Pagamento')),
        link_card              =as_string(r.get('Card Link')),
        codigo_barras          =as_string(r.get('Código de Barras')),
        raw                    =r,
    )


def row_to_spsagendar_record(r: Dict[str, str]) -> SpRecord:
    # Colunas conforme query: A,D,E,G,Y,AC,J,AI,AB,H,C,F
    return SpRecord(
        row_number       =int(r.get('_row_number', 0)),
        id               =as_string(r.get('ID')),
        nome_credor      =as_string(r.get('Nome do Credor')),
        cpf_cnpj         =as_string(r.get('CPF/CNPJ')),
        valor_total      =as_string(r.get('Valor Total')),
        info_pgt         =as_string(r.get('Info de Pgt')),
        numero_nf        =as_string(r.get('Nº da NF')),
        tipo_pagamento   =as_string(r.get('Tipo de Pagamento')),
        conta_pagamento  =as_string(r.get('Conta Pagamento')),
        status_agendamento=as_string(r.get('Agendado')),
        centro_custo     =as_string(r.get('Centro de Custo')),
        vencimento       =as_string(r.get('Vencim.') or r.get('Vencimento')),
        descricao        =as_string(r.get('Descrição da Despesa')),
        codigo_barras    =as_string(r.get('Código de Barras')),
        raw              =r,
    )


def load_base_bancos(gc=None) -> List[BankAccount]:
    """Lê a aba BaseBancos.

    Formato real da planilha:
      Banco e Conta          | Código Conta Omie | Código | Título | CNPJ | Código Fornecedor Omie | Chave PIX
      Bradesco - 7011-4      | 583772104         | ...
      Bradesco - 22069-8     | 583782056         | ...
      Caixa - 2625-5         | 583779709         | ...

    A coluna 'Banco e Conta' tem o padrão: '<Banco> - <conta>'
    onde <conta> é o número da conta (sem agência separada).
    A agência é sempre 0624 para o Bradesco nas contas operacionais.
    """
    gc = gc or get_gc()
    rows = get_sheet_rows(gc, BASE_BANCOS_ID, 'BaseBancos')
    out = []
    for r in rows:
        banco_conta  = as_string(r.get('Banco e Conta') or r.get('Banco'))
        codigo_omie  = as_string(r.get('Código Conta Omie') or r.get('Código Omie') or r.get('nCodCC'))
        codigo_pipefy = as_string(r.get('Código') or r.get('Código Pipefy'))
        descricao    = as_string(r.get('Título') or r.get('Banco e Conta'))

        if not banco_conta or not codigo_omie:
            continue

        # Extrai banco e conta do padrão "Bradesco - 7011-4"
        if ' - ' in banco_conta:
            partes = banco_conta.split(' - ', 1)
            banco  = partes[0].strip()
            conta  = partes[1].strip()
        else:
            banco = banco_conta
            conta = ''

        # Agência: para Bradesco é sempre 0624; para outros extrai se houver
        agencia = _inferir_agencia(banco)

        ba = BankAccount(
            row_number        =int(r.get('_row_number', 0)),
            banco             =banco,
            agencia           =agencia,
            conta             =clean_account(conta),
            chave_normalizada =account_key(agencia, conta),
            codigo_omie       =codigo_omie,
            codigo_pipefy     =codigo_pipefy,
            descricao         =descricao or banco_conta,
            raw               =r,
        )
        out.append(ba)
    return out


def _inferir_agencia(banco: str) -> str:
    """Retorna a agência padrão por banco conforme operação BWS."""
    n = normalize_compact(banco)
    if 'bradesco' in n:
        return '0624'
    if 'caixa' in n or 'cef' in n:
        return '0477'
    if 'bb' in n or 'brasil' in n:
        return '3337'
    if 'inter' in n:
        return '0001'
    if 'sicredi' in n:
        return '0748'
    return ''


def find_bank_account(accounts: List[BankAccount], agencia: str, conta: str) -> Optional[BankAccount]:
    key = account_key(agencia, conta)
    if not key:
        return None
    for a in accounts:
        if a.chave_normalizada == key:
            return a
    # Fallback por conta sem agência
    conta_norm = normalize_compact(clean_account(conta))
    for a in accounts:
        if conta_norm and normalize_compact(a.conta) == conta_norm:
            return a
    return None


def build_spsbd_updates(plan) -> List[dict]:
    """Monta updates para a SPsBD com colunas validadas pelo usuário:
      O  = Status Pgt       → 'Pago' ou 'Pago Parcial' (ver o modo, abaixo)
      V  = carimbo da gravação
      X  = Data do Pagamento
      G  = Valor Total      → SÓ no modo 'reduzir_titulo'
      AG = Comprovante (link Dropbox)
      AK = Conta Pagamento  → gravar só o número ex: '50024-0'
    """
    if not plan.match or not plan.match.id:
        return []
    rec   = plan.receipt
    banco = plan.banco

    # AK: grava só o número da conta, ex: '50024-0' (não 'Bradesco - 50024-0')
    conta_pgto = banco.conta if banco else rec.conta_origem

    from datetime import datetime
    carimbo = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    # Atalho: quando se sabe a linha (coluna AC da aba enxuta), a gravação
    # confere aquela linha e pronto — em vez de varrer a coluna A inteira.
    linha = 0
    if plan.match.sp is not None:
        try:
            linha = int(getattr(plan.match.sp, 'row_number', 0) or 0)
        except Exception:
            linha = 0

    # ⚠️ O QUE MUDA POR MODO DE BAIXA — 24/12/2026.
    #
    # - **parcial**: a coluna O vai para "Pago Parcial" enquanto sobrar saldo, e
    #   só vira "Pago" na parcela que fecha. O status já existe na planilha, no
    #   Pipefy e na tela do Análise de SPs desde 05/10/2026.
    # - **reduzir_titulo**: além de "Pago", a coluna G (Valor Total) recebe o
    #   valor novo. É o pedido do dono: *"na planilha você vai localizar a SP e
    #   vai reduzir o valor para o novo valor"*.
    from .parcial import MODO_PARCIAL, MODO_REDUZIR, normalizar_modo, status_da_planilha

    modo = normalizar_modo(getattr(plan, 'modo_baixa', ''))
    conta = getattr(plan, 'conta_do_valor', None) or {}

    updates = {
        'O':  status_da_planilha(modo, conta),
        'V':  carimbo,
        'X':  rec.data_pagamento,
        'AG': normalize_dropbox_link(rec.drive_link),
        'AK': conta_pgto,
    }
    if modo == MODO_REDUZIR and rec.valor_pago:
        updates['G'] = rec.valor_pago

    return [{
        'sheet_id': SPS_SHEET_ID,
        'aba':      'SPsBD',
        'linha':    linha,
        'filtros':  {'A': '=' + plan.match.id},
        'updates':  updates,
    }]


def _letra_to_idx(letra: str) -> int:
    """Converte letra de coluna (A, AB, AK...) em índice 1-based."""
    letra = letra.upper().strip()
    result = 0
    for ch in letra:
        result = result * 26 + (ord(ch) - 64)
    return result


# Colunas cuja gravação é conferida lendo de volta. Só as de texto simples: o
# Google reescreve data e número conforme o formato da célula (USER_ENTERED), e
# comparar esses daria divergência onde não há.
# ⚠️ A coluna G entrou em 24/12/2026, com a redução do valor do título: ela é a
# ÚNICA gravação do robô que muda um dado da solicitação, e não um dado do
# pagamento. Gravação que não pegou, ali, deixaria o título com um valor no Omie
# e outro na planilha — por isso ela é conferida de volta como a coluna O.
COLUNAS_CONFERIDAS = ('O', 'G')


def _conferir_gravacao(sheet, target_row: int, updates_cols: dict) -> list:
    """Lê de volta e devolve as colunas que NÃO ficaram com o valor gravado."""
    conferir = {c: v for c, v in updates_cols.items()
                if c in COLUNAS_CONFERIDAS and as_string(v)}
    if not conferir:
        return []
    try:
        lidos = sheet.batch_get([f'{c}{target_row}' for c in conferir])
    except Exception as e:
        return [f'não deu para conferir ({str(e)[:80]})']

    falta = []
    for (col, esperado), bloco in zip(conferir.items(), lidos):
        atual = ''
        if bloco and bloco[0]:
            atual = as_string(bloco[0][0])
        if normalize_compact(atual) != normalize_compact(esperado):
            falta.append(f'{col} (esperado "{esperado}", está "{atual}")')
    return falta


def _ler_em_blocos(sheet, ranges: list, tamanho: int = 100) -> list:
    """`batch_get` em pedaços. Uma leitura para muitas células, não uma por célula."""
    saida = []
    for i in range(0, len(ranges), tamanho):
        saida.extend(sheet.batch_get(ranges[i:i + tamanho]))
    return saida


def _valor_do_bloco(bloco) -> str:
    if bloco and bloco[0]:
        return as_string(bloco[0][0])
    return ''


def _localizar_linhas(sheet, updates: list, indices: list, por_update: list) -> dict:
    """Descobre a linha de cada update gastando o MENOS possível de leitura.

    Primeiro confere, numa leitura só, todas as linhas sugeridas pela aba
    enxuta (coluna AC). O que não confirmar cai na varredura da coluna — e a
    varredura também é UMA leitura para o grupo inteiro, não uma por update.
    """
    linhas: dict = {}
    sugeridas = []
    pendentes = []

    for i in indices:
        upd = updates[i]
        esperado = (upd.get('filtros', {}).get('A') or '')[1:].strip()
        try:
            linha = int(upd.get('linha') or 0)
        except Exception:
            linha = 0
        if linha >= 2 and esperado:
            sugeridas.append((i, linha, esperado))
        else:
            pendentes.append(i)

    if sugeridas:
        try:
            lidos = _ler_em_blocos(sheet, [f'A{linha}' for _, linha, _ in sugeridas])
        except Exception:
            lidos = []
        for pos, (i, linha, esperado) in enumerate(sugeridas):
            bloco = lidos[pos] if pos < len(lidos) else None
            if _valor_do_bloco(bloco).strip() == esperado:
                linhas[i] = linha
            else:
                pendentes.append(i)

    if not pendentes:
        return linhas

    letras = []
    for i in pendentes:
        for letra in (updates[i].get('filtros') or {}):
            if letra not in letras:
                letras.append(letra)
    try:
        colunas = sheet.batch_get([f'{letra}2:{letra}' for letra in letras])
    except Exception as e:
        for i in pendentes:
            por_update[i] = {'ok': False, 'erro': f'não deu para ler a coluna ({str(e)[:80]})'}
        return linhas

    dados = {letra: [(v[0] if v else '') for v in vals]
             for letra, vals in zip(letras, colunas)}
    total = max((len(v) for v in dados.values()), default=0)

    for i in pendentes:
        filtros = updates[i].get('filtros') or {}
        achou = None
        for k in range(total):
            bate = True
            for letra, condicao in filtros.items():
                valores = dados.get(letra) or []
                valor = valores[k] if k < len(valores) else ''
                op = condicao[0] if condicao else '='
                alvo = condicao[1:].strip()
                if op == '=' and valor != alvo:
                    bate = False
                    break
                if op == '!' and valor == alvo:
                    bate = False
                    break
            if bate:
                achou = k + 2   # +2: o cabeçalho e o índice que começa em zero
                break
        if achou is None:
            por_update[i] = {'ok': False,
                             'erro': f"linha não encontrada para {filtros}"}
        else:
            linhas[i] = achou

    return linhas


def _gravar_grupo(sheet, updates: list, indices: list, por_update: list) -> None:
    """Grava e confere TODAS as linhas de uma aba em duas chamadas."""
    linhas = _localizar_linhas(sheet, updates, indices, por_update)
    if not linhas:
        return

    dados = []
    for i, linha in linhas.items():
        for letra, valor in (updates[i].get('updates') or {}).items():
            dados.append({'range': f'{letra}{linha}', 'values': [[valor]]})
    sheet.batch_update(dados, value_input_option='USER_ENTERED')

    # Confere lendo de volta. Gravação que não chegou é o defeito mais frequente
    # desta área, e ela nunca avisava: o `batch_update` não levanta erro quando a
    # escrita não vale (linha travada, permissão, resposta parcial do Google).
    conferir = []
    for i, linha in linhas.items():
        for letra, valor in (updates[i].get('updates') or {}).items():
            if letra in COLUNAS_CONFERIDAS and as_string(valor):
                conferir.append((i, letra, valor, f'{letra}{linha}'))

    faltas: dict = {}
    if conferir:
        try:
            lidos = _ler_em_blocos(sheet, [c[3] for c in conferir])
        except Exception as e:
            lidos = []
            for i in linhas:
                faltas.setdefault(i, []).append(f'não deu para conferir ({str(e)[:80]})')
        for pos, (i, letra, esperado, _faixa) in enumerate(conferir):
            if pos >= len(lidos):
                continue
            atual = _valor_do_bloco(lidos[pos])
            if normalize_compact(atual) != normalize_compact(esperado):
                faltas.setdefault(i, []).append(
                    f'{letra} (esperado "{esperado}", está "{atual}")')

    for i, linha in linhas.items():
        if faltas.get(i):
            por_update[i] = {
                'ok': False,
                'erro': f'linha {linha}: gravação não confirmada em ' + ', '.join(faltas[i]),
            }
        else:
            por_update[i] = {'ok': True, 'erro': '', 'linha': linha}


def execute_spsbd_updates(updates: list) -> dict:
    """Grava na SPsBD. UMA conversa com o Google para o lote inteiro.

    ⚠️ REESCRITA EM 17/11/2026, A PEDIDO DO DONO — e o motivo é tempo.
    Ele viu a baixa levar de 3 a 10 minutos e perguntou o óbvio:

        *"é uma série de tarefas repetidas, né? (…) depois fazer lançar um
        único comando para atualizar a planilha."*

    Estava certo. Cada comprovante gastava TRÊS idas ao Google (conferir a
    linha, gravar, reler para confirmar). Trinta comprovantes = noventa idas,
    uma esperando a outra. Agora o lote inteiro gasta três, não importa se são
    dois comprovantes ou cinquenta.

    O que NÃO mudou, de propósito: a conferência de que a célula ficou com o
    valor (ela é a defesa contra a baixa silenciosa) e o fato de a gravação
    acontecer antes de a resposta sair.

    Devolve também `por_update`: o resultado de CADA update, na mesma ordem em
    que entraram. É o que permite enfileirar só o comprovante que falhou, em
    vez de tratar o lote inteiro como perdido.

    Memória e cota: busca APENAS as colunas usadas nos filtros, nunca
    `get_all_values()` — que baixava as ~52 mil linhas inteiras e foi a causa
    do estouro de RAM de julho de 2026.
    """
    if not updates:
        return {'ok': True, 'gravados': 0, 'erros': [], 'por_update': []}

    por_update = [{'ok': False, 'erro': 'não processado'} for _ in updates]
    grupos: dict = {}
    for i, upd in enumerate(updates):
        if not ((upd.get('filtros') or {}) and (upd.get('updates') or {})):
            por_update[i] = {'ok': False, 'erro': 'update sem filtro ou sem colunas'}
            continue
        grupos.setdefault((upd.get('sheet_id'), upd.get('aba')), []).append(i)

    gc = get_gc()
    for (sheet_id, aba), indices in grupos.items():
        try:
            sheet = gc.open_by_key(sheet_id).worksheet(aba)
        except Exception as e:
            for i in indices:
                por_update[i] = {'ok': False, 'erro': str(e)[:200]}
            continue
        try:
            _gravar_grupo(sheet, updates, indices, por_update)
        except Exception as e:
            for i in indices:
                if not por_update[i].get('ok'):
                    por_update[i] = {'ok': False, 'erro': str(e)[:200]}

    gravados = sum(1 for r in por_update if r.get('ok'))
    erros = [r.get('erro') for r in por_update if not r.get('ok') and r.get('erro')]
    return {'ok': not erros and gravados > 0, 'gravados': gravados,
            'erros': erros, 'por_update': por_update}


# ── Controle de duplicatas via aba LogBaixaBradesco ───────────────────────────

LOG_ABA = 'LogBaixaBradesco'


def _get_log_sheet(gc):
    ss = gc.open_by_key(SPS_SHEET_ID)
    try:
        return ss.worksheet(LOG_ABA)
    except gspread.exceptions.WorksheetNotFound:
        ws = ss.add_worksheet(title=LOG_ABA, rows=10000, cols=6)
        ws.append_row(
            ['fingerprint', 'sp_id', 'valor', 'data', 'arquivo', 'processado_em'],
            value_input_option='USER_ENTERED'
        )
        return ws


def load_fingerprints_processados(gc) -> dict:
    """Lê a LogBaixaBradesco UMA vez por lote: impressão digital → nº da SP.

    A SP vem junto de propósito: é ela que permite descobrir se a baixa daquele
    comprovante ficou **completa**. Se a SP ainda estiver como "Pagar" na
    planilha, a baixa ficou pela metade e o comprovante reenviado precisa
    passar, em vez de ser barrado como repetido.

    ⚠️ Memória e cota: nunca trocar isto por uma consulta por página. Um lote de
    dez comprovantes viraria dez leituras da mesma coluna — foi esse padrão que
    derrubou a instância em julho de 2026 e que estoura a cota do Google.
    """
    try:
        ws = _get_log_sheet(gc)
        valores = ws.batch_get(['A2:A', 'B2:B'])
    except Exception:
        return {}

    fingerprints = [as_string(l[0]) if l else '' for l in (valores[0] or [])]
    sps          = [as_string(l[0]) if l else '' for l in (valores[1] or [])]
    sps += [''] * (len(fingerprints) - len(sps))

    return {fp: sp for fp, sp in zip(fingerprints, sps) if fp}


def load_baixas_registradas(gc) -> list:
    """O registro de baixas inteiro, numa leitura só: impressão, SP, valor e arquivo.

    ⚠️ Por que existe, se já havia `load_fingerprints_processados`: a soma do
    que já foi pago numa SP é o que permite a SEGUNDA parcela fechar o título,
    e para somar é preciso a coluna C (valor), que aquela função não trazia.

    **Não custa nenhuma chamada a mais.** O `batch_get` leva quatro intervalos
    no lugar de dois — é a mesma ida ao Google. Quem precisa dos dois usa esta
    e tira o mapa de impressões de `mapa_de_impressoes`, em vez de ler a aba
    duas vezes.
    """
    try:
        ws = _get_log_sheet(gc)
        valores = ws.batch_get(['A2:A', 'B2:B', 'C2:C', 'E2:E'])
    except Exception:
        return []

    def coluna(i):
        try:
            return [as_string(l[0]) if l else '' for l in (valores[i] or [])]
        except (IndexError, TypeError):
            return []

    fingerprints = coluna(0)
    sps, valores_pagos, arquivos = coluna(1), coluna(2), coluna(3)
    for lista in (sps, valores_pagos, arquivos):
        lista += [''] * (len(fingerprints) - len(lista))

    return [{'fingerprint': fp, 'sp': sp, 'valor': valor, 'arquivo': arquivo}
            for fp, sp, valor, arquivo in zip(fingerprints, sps, valores_pagos, arquivos)
            if fp]


def mapa_de_impressoes(baixas: list) -> dict:
    """impressão digital → nº da SP, a partir do que `load_baixas_registradas`
    já trouxe. Mesma forma que `load_fingerprints_processados` devolve."""
    return {as_string(l.get('fingerprint')): as_string(l.get('sp'))
            for l in (baixas or []) if as_string(l.get('fingerprint'))}


def check_fingerprint_processado(gc, fingerprint: str) -> bool:
    """Retorna True se este fingerprint já foi processado com sucesso."""
    try:
        ws = _get_log_sheet(gc)
        col_fp = ws.col_values(1)
        return fingerprint in col_fp
    except Exception:
        return False


def registrar_fingerprints(gc, linhas: list) -> dict:
    """Registra VÁRIAS impressões digitais numa única gravação.

    Uma por comprovante era uma ida ao Google por comprovante — mesmo rodando
    em segundo plano, gastava cota que o resto do lote precisava.
    `linhas` é uma lista de (impressão, sp, valor, data, arquivo).
    """
    if not linhas:
        return {'ok': True, 'gravados': 0}
    try:
        from datetime import datetime
        ws = _get_log_sheet(gc)
        agora = datetime.now().strftime('%d/%m/%Y %H:%M:%S')
        ws.append_rows(
            [[fp, sp, valor, data, arquivo, agora]
             for fp, sp, valor, data, arquivo in linhas],
            value_input_option='USER_ENTERED',
        )
        return {'ok': True, 'gravados': len(linhas)}
    except Exception as e:
        return {'ok': False, 'gravados': 0, 'erro': str(e)[:200]}


