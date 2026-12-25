# -*- coding: utf-8 -*-
"""Pagamento MENOR que a SP: baixa parcial ou redução do título (24/12/2026).

O DEFEITO QUE ESTES TESTES TRANCAM, nas palavras do dono:

> *"Digamos, eu tenho um título de R$ 5.000. Aí eu paguei só R$ 2.500. Como é que
> vai ser feita essa baixa no Omie? Eu acho que hoje ele faz o quê? Ele altera o
> valor do título para R$ 2.500 e baixa. E aí o título fica pago na sua
> integralidade."*

Ele estava certo. O comprovante que traz o número da SP casa pelo número, e esse
caminho **não conferia valor nenhum** — pagamento de 3 mil numa SP de 4 mil
descia inteiro: o robô reescrevia o título no Omie para 3 mil, dava a baixa, e o
saldo de mil **sumia**. Não virava pendência, não virava nada.

E são DUAS coisas diferentes, que nenhum papel distingue:

| O que aconteceu | O que o sistema tem de fazer |
|---|---|
| **baixa parcial** — falta pagar o resto | baixa de 3 mil, título intocado, saldo em aberto |
| **redução do título** — o valor caiu mesmo | título vira 3 mil no Omie, na planilha e no card |

Por isso o robô NÃO escolhe: ele para, mostra os quatro números e espera o
clique. O teste `test_pagamento_menor_PARA_e_pede_decisao` é o coração do
arquivo; `test_na_parcial_o_titulo_NAO_e_rebaixado` é a trava contra a volta do
defeito.

Dados fictícios — valor, credor, conta e números de SP trocados, no formato real.
"""
import pytest

from app.apps.baixabradesco import parcial
from app.apps.baixabradesco.models import ExtractedReceipt, ExecutionPlan, MatchResult, SpRecord
from app.apps.baixabradesco.omie import build_alterar_conta_pagar
from app.apps.baixabradesco.sheets import build_spsbd_updates

SP = '1000000007'
CREDOR = 'CONSTRUTORA EXEMPLO LTDA'
CONTA = '99999-9'
TOTAL = '4.000,00'
PARTE = '3.000,00'
RESTO = '1.000,00'


def _sp(valor=TOTAL, status='Pagar', linha=''):
    return SpRecord(row_number=0, id=SP, nome_credor=CREDOR, valor_total=valor,
                    tipo_pagamento='Pix', conta_pagamento=CONTA, status_pgt=status,
                    status_agendamento='Agendado',
                    raw={'Linha': linha} if linha else {})


def _rec(valor=PARTE, acrescimos='', fingerprint='fp1:1'):
    return ExtractedReceipt(
        filename='bradesco.pdf', page=1, tipo_comprovante='pix', id_pipefy=SP,
        valor_pago=valor, acrescimos=acrescimos, data_pagamento='24/12/2026',
        forma_pagamento='Pix', agencia_origem='0199', conta_origem=CONTA,
        nome_recebedor=CREDOR, fingerprint=fingerprint, drive_link='',
        text=f'Pix {valor} {CREDOR}')


def _plano(modo='', valor=PARTE, ja_pago=None, sp=None, acrescimos=''):
    rec = _rec(valor, acrescimos=acrescimos)
    alvo = sp if sp is not None else _sp()
    conta = parcial.analisar_valor(valor, alvo.valor_total, ja_pago)
    return ExecutionPlan(receipt=rec,
                         match=MatchResult(status='localizado', metodo='id_pipefy',
                                           id=SP, sp=alvo),
                         modo_baixa=modo, conta_do_valor=conta)


# =====================================================================
# 1. A aritmética — é dela que saem as quatro números da tela
# =====================================================================

def test_a_conta_do_pagamento_menor():
    c = parcial.analisar_valor(PARTE, TOTAL)
    assert c['legivel'] is True
    assert str(c['saldo_depois']) == '1000.00'
    assert c['falta'] is True and c['fecha'] is False and c['excede'] is False


def test_o_pagamento_que_fecha_a_sp():
    c = parcial.analisar_valor(TOTAL, TOTAL)
    assert c['falta'] is False and c['fecha'] is True


def test_juros_NAO_contam_como_parcial():
    """Pagou MAIS que a SP: é acréscimo, e esse caminho já existia e não muda."""
    c = parcial.analisar_valor('4.120,00', TOTAL)
    assert c['falta'] is False
    assert parcial.precisa_de_decisao(c, '') is False


def test_a_segunda_parcela_fecha_o_titulo():
    """3.000 pagos antes + 1.000 agora = a SP inteira. É este teste que garante
    que o complemento fecha, em vez de pedir decisão para sempre."""
    c = parcial.analisar_valor(RESTO, TOTAL, ja_pago=PARTE)
    assert str(c['saldo_antes']) == '1000.00'
    assert c['fecha'] is True
    assert parcial.precisa_de_decisao(c, '') is False


def test_centavo_de_arredondamento_NAO_vira_pergunta():
    c = parcial.analisar_valor('3.999,99', TOTAL)
    assert c['fecha'] is True and c['falta'] is False


def test_pagamento_que_passa_do_saldo_e_marcado():
    c = parcial.analisar_valor(TOTAL, TOTAL, ja_pago=PARTE)
    assert c['excede'] is True


def test_valor_ilegivel_nao_inventa_numero():
    c = parcial.analisar_valor('', TOTAL)
    assert c['legivel'] is False
    assert parcial.precisa_de_decisao(c, '') is False


# =====================================================================
# 2. A decisão
# =====================================================================

def test_so_pede_decisao_quando_falta_e_ninguem_decidiu():
    c = parcial.analisar_valor(PARTE, TOTAL)
    assert parcial.precisa_de_decisao(c, '') is True
    assert parcial.precisa_de_decisao(c, 'parcial') is False
    assert parcial.precisa_de_decisao(c, 'reduzir_titulo') is False


def test_modo_desconhecido_vira_integral():
    """Modo que não se reconhece NÃO pode virar permissão para mexer no título."""
    assert parcial.normalizar_modo('qualquer coisa') == ''
    assert parcial.normalizar_modo(None) == ''
    assert parcial.normalizar_modo('PARCIAL') == 'parcial'
    assert parcial.normalizar_modo('reduzir') == 'reduzir_titulo'


def test_a_frase_da_tela_mostra_os_quatro_numeros():
    c = parcial.analisar_valor(RESTO, TOTAL, ja_pago=PARTE)
    frase = parcial.frase_da_decisao(SP, c)
    for pedaco in (SP, '4.000,00', '1.000,00', '3.000,00'):
        assert pedaco in frase
    assert 'BAIXA PARCIAL' in frase and 'VALOR DO TÍTULO' in frase


# =====================================================================
# 3. O Omie — a trava contra o defeito voltar
# =====================================================================

def test_na_parcial_o_titulo_NAO_e_rebaixado():
    """⚠️ A TRAVA DO ARQUIVO. Na baixa parcial o `valor_documento` é o valor da
    SP, não o valor pago — é isso que deixa o saldo em aberto no Omie, e é
    exatamente o que o Make da empresa faz no pagamento parcelado."""
    corpo = build_alterar_conta_pagar(_plano(modo='parcial'), {})
    enviado = corpo['param'][0]

    # O Omie recebe o número como texto com ponto, que é o formato que ele lê.
    assert str(enviado['valor_documento']) == '4000.00'
    assert str(enviado['valor_documento']) != '3000.00'


def test_na_reducao_o_titulo_vira_o_valor_pago():
    corpo = build_alterar_conta_pagar(_plano(modo='reduzir_titulo'), {})
    assert str(corpo['param'][0]['valor_documento']) == '3000.00'


def test_sem_modo_o_comportamento_de_sempre_continua():
    """Pagamento que fecha a SP, com juros: o título recebe pago - acréscimos,
    como desde sempre. Juros não aumentam o título."""
    plano = _plano(modo='', valor='4.120,00', acrescimos='120,00')
    assert str(build_alterar_conta_pagar(plano, {})['param'][0]['valor_documento']) == '4000.00'


# =====================================================================
# 4. A planilha
# =====================================================================

def _updates(plano):
    plano.receipt.drive_link = 'https://www.dropbox.com/s/x/comprovante.pdf?dl=1'
    return build_spsbd_updates(plano)[0]['updates']


def test_parcial_grava_pago_parcial_e_NAO_mexe_no_valor():
    u = _updates(_plano(modo='parcial'))
    assert u['O'] == 'Pago Parcial'
    assert 'G' not in u


def test_a_parcela_que_fecha_grava_pago():
    u = _updates(_plano(modo='parcial', valor=RESTO, ja_pago=PARTE))
    assert u['O'] == 'Pago'


def test_reducao_grava_pago_e_o_valor_novo():
    u = _updates(_plano(modo='reduzir_titulo'))
    assert u['O'] == 'Pago'
    assert u['G'] == PARTE


def test_a_coluna_do_valor_e_conferida_na_volta():
    """Gravação que não pegou na coluna G deixaria planilha e Omie divergentes."""
    from app.apps.baixabradesco.sheets import COLUNAS_CONFERIDAS
    assert 'G' in COLUNAS_CONFERIDAS


def test_status_da_planilha_por_modo():
    cheia = parcial.analisar_valor(TOTAL, TOTAL)
    falta = parcial.analisar_valor(PARTE, TOTAL)
    assert parcial.status_da_planilha('parcial', falta) == 'Pago Parcial'
    assert parcial.status_da_planilha('parcial', cheia) == 'Pago'
    assert parcial.status_da_planilha('reduzir_titulo', falta) == 'Pago'
    assert parcial.status_da_planilha('', falta) == 'Pago'


def test_a_sp_paga_em_parte_continua_visivel_para_o_complemento():
    """Sem isto a segunda parcela não acha SP nenhuma: a SP sai de "Pagar" e
    some do índice operacional."""
    import inspect
    from app.apps.baixabradesco import sheets
    fonte = inspect.getsource(sheets.load_spsbd_operacional)
    assert "'pago parcial'" in fonte


# =====================================================================
# 5. A soma do que já foi pago
# =====================================================================

def test_soma_os_comprovantes_da_sp():
    baixas = [{'fingerprint': 'a', 'sp': SP, 'valor': '1.000,00'},
              {'fingerprint': 'b', 'sp': SP, 'valor': '2.000,00'},
              {'fingerprint': 'c', 'sp': '999', 'valor': '500,00'}]
    assert str(parcial.pagamentos_da_sp(SP, baixas)) == '3000.00'


def test_o_reenvio_do_mesmo_comprovante_nao_conta_duas_vezes():
    """Ele já está no registro; somá-lo faria o saldo mentir e barrar a baixa."""
    baixas = [{'fingerprint': 'a', 'sp': SP, 'valor': '1.000,00'}]
    assert str(parcial.pagamentos_da_sp(SP, baixas, ignorar_fingerprint='a')) == '0'


def test_comprovantes_da_sp_na_ordem():
    baixas = [{'fingerprint': 'a', 'sp': SP, 'valor': '1', 'arquivo': 'um.pdf'},
              {'fingerprint': 'b', 'sp': '999', 'valor': '1', 'arquivo': 'dois.pdf'},
              {'fingerprint': 'c', 'sp': SP, 'valor': '1', 'arquivo': 'tres.pdf'}]
    assert [c['arquivo'] for c in parcial.comprovantes_da_sp(SP, baixas)] == ['um.pdf', 'tres.pdf']


# =====================================================================
# 6. O registro de baixas: uma leitura só, agora com o valor
# =====================================================================

class _AbaFalsa:
    def __init__(self, colunas):
        self.colunas = colunas
        self.chamadas = []

    def batch_get(self, faixas):
        self.chamadas.append(list(faixas))
        return self.colunas


class _GoogleFalso:
    def __init__(self, aba):
        self.aba = aba

    def open_by_key(self, _k):
        return self

    def worksheet(self, _n):
        return self.aba


def test_o_registro_vem_com_valor_numa_chamada_so(monkeypatch):
    from app.apps.baixabradesco import sheets
    aba = _AbaFalsa([[['fpA:1'], ['fpB:1']], [[SP], ['999']],
                     [['3.000,00'], ['50,00']], [['um.pdf'], ['dois.pdf']]])
    monkeypatch.setattr(sheets, '_get_log_sheet', lambda gc: aba)

    linhas = sheets.load_baixas_registradas(_GoogleFalso(aba))

    assert len(aba.chamadas) == 1, 'é UMA ida ao Google, como antes'
    assert aba.chamadas[0] == ['A2:A', 'B2:B', 'C2:C', 'E2:E']
    assert linhas[0] == {'fingerprint': 'fpA:1', 'sp': SP,
                         'valor': '3.000,00', 'arquivo': 'um.pdf'}
    assert sheets.mapa_de_impressoes(linhas) == {'fpA:1': SP, 'fpB:1': '999'}


def test_registro_quebrado_nao_derruba_a_baixa(monkeypatch):
    from app.apps.baixabradesco import sheets

    class _Quebrado:
        def open_by_key(self, _k):
            raise RuntimeError('sem rede')

    monkeypatch.setattr(sheets, '_get_log_sheet',
                        lambda gc: (_ for _ in ()).throw(RuntimeError('sem aba')))
    assert sheets.load_baixas_registradas(_Quebrado()) == []


# =====================================================================
# 7. O compilado de PDFs
# =====================================================================

def _pdf_de_uma_pagina(texto=b'teste'):
    from pypdf import PdfWriter
    from io import BytesIO
    w = PdfWriter()
    w.add_blank_page(width=200, height=200)
    saida = BytesIO()
    w.write(saida)
    return saida.getvalue()


def test_junta_os_comprovantes_num_pdf_so():
    from pypdf import PdfReader
    from io import BytesIO
    from app.apps.baixabradesco.storage import juntar_pdfs

    junto = juntar_pdfs([_pdf_de_uma_pagina(), _pdf_de_uma_pagina()])

    assert len(PdfReader(BytesIO(junto)).pages) == 2


def test_arquivo_ilegivel_e_pulado_sem_derrubar_o_compilado():
    from pypdf import PdfReader
    from io import BytesIO
    from app.apps.baixabradesco.storage import juntar_pdfs

    junto = juntar_pdfs([b'isto nao e pdf', _pdf_de_uma_pagina(), None])

    assert len(PdfReader(BytesIO(junto)).pages) == 1


def test_sem_nada_legivel_devolve_vazio():
    from app.apps.baixabradesco.storage import juntar_pdfs
    assert juntar_pdfs([b'lixo']) == b''
    assert juntar_pdfs([]) == b''


# =====================================================================
# 8. O card do Pipefy
# =====================================================================

def _card(fase='Realizar Pagamento', campos=None):
    """Como o getCard em lote devolve: cada campo com rótulo E id.

    É daqui que saem os ids dos campos da parcela — eles não são adivinhados.
    """
    lista = [{'name': r, 'field': {'id': i, 'label': r}, 'value': v}
             for r, i, v in (campos or [])]
    return {'id': SP, 'current_phase': {'name': fase}, 'fields': lista}


def _mutation(plano, card):
    from app.apps.baixabradesco.pipefy import _aliases_do_card
    return ' '.join(_aliases_do_card(plano, card))


def test_parcial_em_aberto_move_para_a_fase_pago_parcial():
    """A fase já existe e é a mesma que o Make usa — o robô é que mandava tudo
    para "Pago / Alimentar Omie", inclusive o que estava pago pela metade."""
    from app.apps.baixabradesco.pipefy import PHASE_PAGO_PARCIAL, PHASE_PAGO_ALIMENTAR_OMIE

    texto = _mutation(_plano(modo='parcial'), _card())

    assert f'destination_phase_id: {PHASE_PAGO_PARCIAL}' in texto
    assert f'destination_phase_id: {PHASE_PAGO_ALIMENTAR_OMIE}' not in texto


def test_a_parcela_que_fecha_segue_para_pago_alimentar_omie():
    from app.apps.baixabradesco.pipefy import PHASE_PAGO_PARCIAL, PHASE_PAGO_ALIMENTAR_OMIE

    texto = _mutation(_plano(modo='parcial', valor=RESTO, ja_pago=PARTE), _card())

    assert f'destination_phase_id: {PHASE_PAGO_ALIMENTAR_OMIE}' in texto
    assert f'destination_phase_id: {PHASE_PAGO_PARCIAL}' not in texto


def test_a_baixa_normal_nao_muda_de_caminho():
    from app.apps.baixabradesco.pipefy import PHASE_PAGO_ALIMENTAR_OMIE

    texto = _mutation(_plano(modo='', valor=TOTAL), _card())

    assert f'destination_phase_id: {PHASE_PAGO_ALIMENTAR_OMIE}' in texto
    assert 'registro_de_pagamentos' not in texto


def test_a_parcial_escreve_o_historico_de_pagamentos():
    """O campo em texto é o que sobrevive a qualquer sobrescrita dos campos de
    valor — e já é o que a equipe lê hoje."""
    card = _card(campos=[('Registro de Pagamentos', 'registro_de_pagamentos',
                          'Pgt 1: 01/12/2026 - 10:00')])

    texto = _mutation(_plano(modo='parcial'), card)

    assert 'registro_de_pagamentos' in texto
    assert 'Pgt 1: 01/12/2026 - 10:00 /' in texto


def test_a_segunda_parcela_escreve_nos_campos_dela():
    """O card já tem seis conjuntos de campos de pagamento, e a equipe preenche
    os mesmos à mão. O robô escreve no conjunto da parcela certa."""
    card = _card(campos=[
        ('Comprovante 1º Pagamento', 'comprovante_1_pagamento', 'https://dropbox/um.pdf'),
        ('Valor Total 2º Pagamento', 'valor_total_2_pagamento', ''),
        ('Data 2º Pagamento', 'data_2_pagamento', ''),
        ('Banco 2º Pagamento', 'banco_2_pagamento', ''),
        ('Comprovante 2º Pagamento', 'comprovante_2_pagamento', ''),
    ])
    plano = _plano(modo='parcial', valor=RESTO, ja_pago=PARTE)
    plano.receipt.drive_link = 'https://www.dropbox.com/s/x/dois.pdf?dl=1'

    texto = _mutation(plano, card)

    assert 'valor_total_2_pagamento' in texto
    assert 'data_2_pagamento' in texto
    assert 'comprovante_2_pagamento' in texto
    # E NÃO escreve no conjunto da primeira parcela, que já está preenchido.
    assert 'comprovante_1_pagamento' not in texto


def test_campo_de_parcela_que_o_pipefy_nao_devolveu_e_pulado_e_relatado():
    """⚠️ Escrever em id chutado seria gravar no campo errado de um card de
    pagamento. Sem o id, o campo fica de fora e a resposta diz quais."""
    card = _card(campos=[('Comprovante 1º Pagamento', 'comprovante_1_pagamento',
                          'https://dropbox/um.pdf')])
    plano = _plano(modo='parcial', valor=RESTO, ja_pago=PARTE)
    plano.receipt.drive_link = 'https://www.dropbox.com/s/x/dois.pdf?dl=1'

    texto = _mutation(plano, card)

    assert 'valor_total_2_pagamento' not in texto
    avisos = ' '.join(plano.responses.get('pipefy_avisos') or [])
    assert 'Valor Total 2º Pagamento' in avisos


def test_conta_as_parcelas_pelo_link_do_comprovante():
    from app.apps.baixabradesco.pipefy import parcelas_ja_pagas

    card = _card(campos=[
        ('Comprovante 1º Pagamento', 'c1', 'https://dropbox/um.pdf'),
        ('Comprovante 2º Pagamento', 'c2', 'https://dropbox/dois.pdf'),
        ('Comprovante 3º Pagamento', 'c3', ''),
    ])
    assert parcelas_ja_pagas(card) == 2
    assert parcelas_ja_pagas(_card()) == 0


def test_o_card_ligado_nao_vai_para_pago_com_a_parcial_em_aberto():
    """Metade do dinheiro ainda não saiu — o card da conta corrente não pode
    seguir para a fase de pago."""
    card = _card(campos=[('Conexão DC ID1', 'conexao_dc_id1', '55555')])

    texto = _mutation(_plano(modo='parcial'), card)
    assert '340593562' not in texto

    fechou = _mutation(_plano(modo='parcial', valor=RESTO, ja_pago=PARTE), card)
    assert '340593562' in fechou


# =====================================================================
# 9. O lote inteiro: parar, perguntar e só então executar
# =====================================================================

def _rodar(monkeypatch, indice, baixas=None, decisao='', valor=PARTE,
           fingerprint='fpNovo'):
    """Roda o trecho de análise do lote com tudo o que fala com fora dublado."""
    from app.apps.baixabradesco import core

    monkeypatch.setattr(core, 'get_gc', lambda: object())
    monkeypatch.setattr(core, 'load_spsagendar', lambda gc=None: [])
    monkeypatch.setattr(core, 'load_base_bancos', lambda gc=None: [])
    monkeypatch.setattr(core, 'load_baixas_registradas', lambda gc=None: list(baixas or []))
    monkeypatch.setattr(core, 'load_baixabradesco_values', lambda gc=None: [['ID']])
    monkeypatch.setattr(core, 'load_spsbd_operacional',
                        lambda gc=None, values=None, linha_vem_da_coluna_ac=False: indice)
    monkeypatch.setattr(core, 'load_attachment_bytes', lambda att: b'%PDF-1.4')
    monkeypatch.setattr(core, 'extract_pdf_pages', lambda b: [(1, f'Pix {valor} SP {SP}')])
    monkeypatch.setattr(core, 'fingerprint_bytes', lambda dados, nome='': fingerprint)
    monkeypatch.setattr(core, 'parse_bradesco_text',
                        lambda **kw: _rec(valor, fingerprint=kw.get('fingerprint', '')))
    monkeypatch.setattr(core, 'is_sicredi', lambda texto: False)
    monkeypatch.setattr(core, '_drenar_fila', lambda payload: {'ok': True})
    monkeypatch.setattr(core, 'enviar_aviso', lambda r, p: {'ok': None})
    monkeypatch.setattr(core, 'enviar_relatorio', lambda r, p: {'ok': None})

    return core._processar_lote({
        'modo_teste': False,
        'attachments': [{'filename': 'bradesco.pdf', 'base64': 'JVBERi0x'}],
        'opcoes': {'executar_omie': False, 'atualizar_spsbd': False,
                   'atualizar_pipefy': False, 'enviar_whatsapp': False,
                   'salvar_comprovante': False, 'decisao': decisao},
    })


def test_pagamento_menor_PARA_e_pede_decisao(monkeypatch):
    """⚠️ O CORAÇÃO DO ARQUIVO. Antes isto descia inteiro: o robô rebaixava o
    título no Omie e fechava como pago. Agora para, e a mensagem traz os
    números para a pessoa decidir."""
    r = _rodar(monkeypatch, indice={SP: _sp()})

    plano = r['planos'][0]
    assert plano['match']['status'] == 'aguardando_decisao'
    assert plano['acao'] == 'aguardando_decisao'
    assert plano['pode_executar'] is False
    motivo = ' '.join(plano['motivos_bloqueio'])
    assert '4.000,00' in motivo and '3.000,00' in motivo and '1.000,00' in motivo


def test_com_a_decisao_de_parcial_o_lote_executa(monkeypatch):
    r = _rodar(monkeypatch, indice={SP: _sp()}, decisao='parcial')

    plano = r['planos'][0]
    assert plano['pode_executar'] is True
    assert plano['acao'] == 'baixa_parcial'
    assert plano['modo_baixa'] == 'parcial'


def test_com_a_decisao_de_reduzir_o_lote_executa(monkeypatch):
    r = _rodar(monkeypatch, indice={SP: _sp()}, decisao='reduzir_titulo')

    plano = r['planos'][0]
    assert plano['pode_executar'] is True
    assert plano['acao'] == 'reduzir_titulo_e_baixar'


def test_pagamento_do_valor_cheio_segue_direto(monkeypatch):
    """Nada muda para o caso de sempre — e é o caso da imensa maioria."""
    r = _rodar(monkeypatch, indice={SP: _sp()}, valor=TOTAL)

    plano = r['planos'][0]
    assert plano['acao'] == 'baixar_omie_atualizar_pipefy_sheets'
    assert plano['pode_executar'] is True
    assert plano['modo_baixa'] == ''


def test_o_complemento_entra_na_sp_que_ja_tem_comprovante(monkeypatch):
    """A fresta da trava de 07/12: a SP em "Pago Parcial" PODE receber o segundo
    comprovante. Em qualquer outro status ela continua barrando."""
    r = _rodar(monkeypatch,
               indice={SP: _sp(status='Pago Parcial')},
               baixas=[{'fingerprint': 'fpAntigo', 'sp': SP,
                        'valor': PARTE, 'arquivo': 'um.pdf'}],
               decisao='parcial', valor=RESTO)

    plano = r['planos'][0]
    assert plano['pode_executar'] is True, 'o complemento tem de passar'
    assert plano['acao'] == 'baixa_parcial'


def test_a_trava_continua_para_a_sp_que_NAO_esta_parcial(monkeypatch):
    r = _rodar(monkeypatch,
               indice={SP: _sp()},
               baixas=[{'fingerprint': 'fpAntigo', 'sp': SP,
                        'valor': PARTE, 'arquivo': 'um.pdf'}],
               decisao='parcial', valor=RESTO)

    plano = r['planos'][0]
    assert plano['pode_executar'] is False
    assert plano['match']['status'] == 'pendente_validacao'


def test_pagamento_que_passa_do_saldo_nao_baixa(monkeypatch):
    """Dois comprovantes do valor cheio na mesma SP paga em parte: o segundo
    pagaria mais do que se deve."""
    r = _rodar(monkeypatch,
               indice={SP: _sp(status='Pago Parcial')},
               baixas=[{'fingerprint': 'fpAntigo', 'sp': SP,
                        'valor': PARTE, 'arquivo': 'um.pdf'}],
               decisao='parcial', valor=TOTAL)

    plano = r['planos'][0]
    assert plano['pode_executar'] is False
    assert 'pagaria mais do que se deve' in ' '.join(plano['motivos_bloqueio'])


# =====================================================================
# 10. A tela de Comprovantes: a pergunta e os dois botões
#
# ⚠️ ARQUIVO DE OUTRA PASTA. A tela mora em `app/apps/analisesps/`, mas o
# ASSUNTO é a baixa — é onde a pessoa já reenvia e força baixa, então é onde a
# pergunta tinha de aparecer (regra "manda o assunto, não a tela", CLAUDE.md).
# =====================================================================

def test_a_tela_mostra_a_pergunta_em_vez_de_erro():
    from app.apps.analisesps.comprovantes import (_situacao_do_plano, AGUARDANDO_DECISAO,
                                                  ROTULOS)

    situacao, motivo = _situacao_do_plano({
        'match': {'status': 'aguardando_decisao', 'motivo': 'A SP pede R$ 4.000,00…'},
        'acao': 'aguardando_decisao', 'pode_executar': False,
        'motivos_bloqueio': ['A SP pede R$ 4.000,00 e este comprovante é de R$ 3.000,00.'],
    })

    assert situacao == AGUARDANDO_DECISAO
    assert 'R$ 4.000,00' in motivo
    assert 'decida' in ROTULOS[AGUARDANDO_DECISAO].lower()


def test_a_linha_que_espera_decisao_guarda_o_pdf_e_ganha_botao():
    """Sem estar em PEDEM_NOVA_TENTATIVA o PDF sairia do disco e o clique não
    teria o que remandar."""
    from app.apps.analisesps.comprovantes import PEDEM_NOVA_TENTATIVA, AGUARDANDO_DECISAO
    assert AGUARDANDO_DECISAO in PEDEM_NOVA_TENTATIVA


def test_os_dois_modos_sao_os_unicos_aceitos():
    from app.apps.analisesps import comprovantes
    assert comprovantes.DECISOES_VALIDAS == ('parcial', 'reduzir_titulo')


def test_a_decisao_viaja_ate_o_pedido_do_robo():
    """A marca fica no `meta` (sem migração) e vira `opcoes.decisao`."""
    import inspect
    from app.apps.analisesps import comprovantes

    assert 'decisao' in inspect.signature(comprovantes.reenviar).parameters
    assert 'decisao' in inspect.signature(comprovantes.guardar).parameters
    assert '"decisao"' in inspect.getsource(comprovantes._mandar_ao_robo)
    assert 'decisao_do_lote(lote_id)' in inspect.getsource(comprovantes.processar_um)


def test_os_botoes_estao_na_tela():
    import io
    tela = io.open('app/apps/analisesps/templates/analisesps_comprovantes.html',
                   encoding='utf-8').read()
    assert "modo='parcial'" in tela
    assert "modo='reduzir_titulo'" in tela
    assert 'i.pode_decidir' in tela


# =====================================================================
# 11. A PORTA DO MAKE PASSA PELA TELA (24/12/2026)
#
# Pedido do dono, depois de ele mesmo desconfiar: *"eu tenho uma ligeira
# impressão que eles não rodam aqui na tela de comprovantes"*. Estava certo — o
# comprovante encaminhado por e-mail era baixado dentro da requisição e não
# deixava linha nenhuma. Com a pergunta da baixa parcial sendo feita NA TELA,
# isso viraria comprovante esperando resposta sem ninguém ver.
# =====================================================================

@pytest.fixture
def porta(monkeypatch):
    """A rota `/executar` com a tela e o robô dublados."""
    from app.apps.baixabradesco import routes

    chamadas = {'guardados': [], 'disparos': [], 'robo': 0}

    def _guardar(conteudo, nome, pessoa='', quem='', **kw):
        if b'%PDF' not in conteudo:
            raise RuntimeError('não consegui ler este PDF')
        chamadas['guardados'].append((nome, quem, len(conteudo)))
        return 900 + len(chamadas['guardados'])

    monkeypatch.setattr('app.apps.analisesps.comprovantes.guardar', _guardar)
    monkeypatch.setattr('app.apps.analisesps.tarefas.disparar',
                        lambda modo, disparo='': chamadas['disparos'].append((modo, disparo))
                        or {'ok': True})

    def _robo(payload, em_segundo_plano=False):
        chamadas['robo'] += 1
        return {'ok': True, 'pelo_caminho_antigo': True}

    monkeypatch.setattr(routes, 'processar_baixabradesco', _robo)
    return routes, chamadas


def _chamar(routes, payload):
    from app.main import app
    with app.test_request_context('/api/baixabradesco/executar', json=payload):
        resposta = routes.executar()
    corpo = resposta[0] if isinstance(resposta, tuple) else resposta
    return corpo.get_json()


def _pdf_base64():
    import base64
    return base64.b64encode(_pdf_de_uma_pagina()).decode('ascii')


def test_comprovante_do_make_vira_linha_na_tela(porta):
    routes, chamadas = porta

    corpo = _chamar(routes, {
        'origem': 'mailhook',
        'attachments': [{'filename': 'bradesco.pdf', 'base64': _pdf_base64()}],
        'opcoes': {'executar_omie': True, 'atualizar_spsbd': True},
    })

    assert corpo['ok'] is True
    assert corpo['na_tela'] == [901]
    assert chamadas['guardados'][0][0] == 'bradesco.pdf'
    assert 'mailhook' in chamadas['guardados'][0][1], 'a tela mostra de onde veio'
    assert chamadas['disparos'] == [('comprovantes', 'make-mailhook')]
    # ⚠️ E NÃO baixa dentro da requisição: quem baixa é o processo da tela.
    assert chamadas['robo'] == 0


def test_cada_anexo_vira_uma_linha_e_o_ruim_nao_barra_os_outros(porta):
    routes, chamadas = porta

    corpo = _chamar(routes, {
        'origem': 'mailhook',
        'attachments': [
            {'filename': 'bom.pdf', 'base64': _pdf_base64()},
            {'filename': 'ruim.pdf', 'base64': 'bm90LWEtcGRm'},
        ],
    })

    assert corpo['na_tela'] == [901]
    assert 'ruim.pdf' in ' '.join(corpo['recusados'])


def test_se_a_tela_nao_puder_receber_a_baixa_NAO_se_perde(porta, monkeypatch):
    """Banco da tela fora do ar não pode custar uma baixa. Cai no caminho
    antigo, que é o de antes de 24/12/2026."""
    routes, chamadas = porta
    monkeypatch.setattr('app.apps.analisesps.comprovantes.guardar',
                        lambda *a, **k: (_ for _ in ()).throw(RuntimeError('banco fora')))

    corpo = _chamar(routes, {
        'origem': 'mailhook',
        'attachments': [{'filename': 'bradesco.pdf', 'base64': _pdf_base64()}],
    })

    assert chamadas['robo'] == 1
    assert corpo.get('pelo_caminho_antigo') is True


def test_da_para_voltar_ao_caminho_antigo_de_proposito(porta):
    """`registrar_na_tela: false` — para diagnóstico e para reprocessar sem
    criar linha nova."""
    routes, chamadas = porta

    _chamar(routes, {
        'origem': 'mailhook',
        'attachments': [{'filename': 'bradesco.pdf', 'base64': _pdf_base64()}],
        'opcoes': {'registrar_na_tela': False},
    })

    assert chamadas['robo'] == 1
    assert chamadas['guardados'] == []


def test_pedido_sem_comprovante_segue_para_o_robo(porta):
    """A rota também recebe pedido sem anexo; esse não tem o que virar linha."""
    routes, chamadas = porta

    _chamar(routes, {'origem': 'mailhook', 'attachments': []})

    assert chamadas['robo'] == 1
    assert chamadas['guardados'] == []


def test_a_fila_tardia_nao_passa_pela_rota():
    """O reprocessamento do que ficou para depois chama o robô por dentro, sem
    HTTP — então não cria linha duplicada na tela."""
    import inspect
    from app.apps.baixabradesco import fila_tardia
    fonte = inspect.getsource(fila_tardia)
    assert 'processar_baixabradesco(item' in fonte
    assert 'baixabradesco/executar' not in fonte
