# -*- coding: utf-8 -*-
"""A lista dos títulos que JÁ foram rebaixados — 25/12/2026.

A baixa parcial (24/12) impede o estrago daqui para a frente. O dono pediu, no
mesmo fôlego, o que já aconteceu antes: *"montar a lista"*.

**O que torna isto possível sem perguntar nada ao Omie**, e é o ponto do
arquivo: o robô antigo rebaixava o valor do título **no Omie** e NÃO mexia no
valor da planilha. Então a coluna G da SPsBD guardou o valor ORIGINAL da SP, e o
registro de comprovantes guardou o valor que SAIU do banco. Os dois juntos
acusam o caso — duas leituras de planilha, zero chamada ao Omie.

Dados fictícios — SP, credor e valores trocados, mantendo o formato.
"""
import pytest

from app.apps.baixabradesco.conferencia import titulos_rebaixados, _soma_por_sp

SP_RUIM = '1000000001'    # pediu 4.000, pagou 3.000
SP_BOA = '1000000002'     # pediu e pagou 1.500
SP_JUROS = '1000000003'   # pediu 800, pagou 850 (multa) — não é rebaixamento
SP_DUAS = '1000000004'    # pediu 2.000, pago em duas parcelas que fecham
SP_VELHA = '1000000005'   # paga antes do registro existir


class _AbaFalsa:
    """A SPsBD, nas sete colunas que a lista lê."""

    def __init__(self, linhas):
        self.linhas = linhas
        self.chamadas = []

    def batch_get(self, faixas):
        self.chamadas.append(list(faixas))
        # Devolve coluna a coluna, como o gspread faz.
        return [[[linha[c]] for linha in self.linhas] for c in range(7)]


class _LogFalso:
    def __init__(self, linhas):
        self.linhas = linhas
        self.chamadas = []

    def batch_get(self, faixas):
        self.chamadas.append(list(faixas))
        colunas = [[], [], [], []]
        for fp, sp, valor, arquivo in self.linhas:
            for i, v in enumerate((fp, sp, valor, arquivo)):
                colunas[i].append([v])
        return colunas


class _GoogleFalso:
    def __init__(self, aba):
        self.aba = aba

    def open_by_key(self, _k):
        return self

    def worksheet(self, _n):
        return self.aba


@pytest.fixture
def mundo(monkeypatch):
    """A planilha e o registro de baixas, dublados."""
    # A=ID, D=Credor, G=Valor Total, O=Status, R=Card, X=Data, AG=Comprovante
    spsbd = [
        [SP_RUIM,  'CONSTRUTORA EXEMPLO LTDA', '4.000,00', 'Pago',
         'http://card/1', '20/12/2026', 'http://dropbox/1.pdf'],
        [SP_BOA,   'MATERIAIS EXEMPLO ME',     '1.500,00', 'Pago',
         'http://card/2', '20/12/2026', 'http://dropbox/2.pdf'],
        [SP_JUROS, 'ENERGIA EXEMPLO SA',         '800,00', 'Pago',
         'http://card/3', '20/12/2026', 'http://dropbox/3.pdf'],
        [SP_DUAS,  'SERVICOS EXEMPLO LTDA',    '2.000,00', 'Pago',
         'http://card/4', '20/12/2026', 'http://dropbox/4.pdf'],
        [SP_VELHA, 'ANTIGA EXEMPLO LTDA',      '9.000,00', 'Pago',
         'http://card/5', '01/06/2026', 'http://dropbox/5.pdf'],
    ]
    log = [
        ('fp1:1', SP_RUIM,  '3.000,00', 'um.pdf'),
        ('fp2:1', SP_BOA,   '1.500,00', 'dois.pdf'),
        ('fp3:1', SP_JUROS,   '850,00', 'tres.pdf'),
        ('fp4:1', SP_DUAS,  '1.200,00', 'quatro.pdf'),
        ('fp4:2', SP_DUAS,    '800,00', 'cinco.pdf'),
    ]
    aba = _AbaFalsa(spsbd)
    log_falso = _LogFalso(log)
    from app.apps.baixabradesco import sheets
    monkeypatch.setattr(sheets, '_get_log_sheet', lambda gc: log_falso)
    return _GoogleFalso(aba), aba, log_falso


def test_acha_o_titulo_rebaixado(mundo):
    """⚠️ O CORAÇÃO DO ARQUIVO. Pediu 4.000, pagou 3.000: faltam 1.000 que o
    Omie não mostra mais como em aberto."""
    gc, _aba, _log = mundo

    r = titulos_rebaixados({}, gc=gc)

    assert r['encontrados'] == 1
    achado = r['titulos'][0]
    assert achado['sp_id'] == SP_RUIM
    assert achado['valor_da_sp'] == '4.000,00'
    assert achado['valor_pago'] == '3.000,00'
    assert achado['falta'] == '1.000,00'
    assert achado['credor'] == 'CONSTRUTORA EXEMPLO LTDA'
    assert achado['card'] == 'http://card/1'
    assert achado['comprovante'] == 'http://dropbox/1.pdf'
    assert achado['linha'] == 2


def test_o_que_bate_NAO_entra(mundo):
    gc, _aba, _log = mundo
    r = titulos_rebaixados({}, gc=gc)
    assert SP_BOA not in [t['sp_id'] for t in r['titulos']]


def test_juros_NAO_e_rebaixamento(mundo):
    """Pagou MAIS que a SP: multa e juros, que o robô sempre soube tratar."""
    gc, _aba, _log = mundo
    r = titulos_rebaixados({}, gc=gc)
    assert SP_JUROS not in [t['sp_id'] for t in r['titulos']]


def test_duas_parcelas_que_FECHAM_nao_entram(mundo):
    """1.200 + 800 = 2.000. Soma por SP, não um comprovante por vez — senão
    toda SP paga em duas vezes viraria falso alarme."""
    gc, _aba, _log = mundo
    r = titulos_rebaixados({}, gc=gc)
    assert SP_DUAS not in [t['sp_id'] for t in r['titulos']]


def test_a_sp_sem_registro_e_contada_e_NAO_chutada(mundo):
    """Baixa anterior ao registro de comprovantes: não há valor pago guardado.
    Dizer 'rebaixada' aqui seria inventar."""
    gc, _aba, _log = mundo
    r = titulos_rebaixados({}, gc=gc)
    assert r['sem_registro_de_baixa'] == 1
    assert SP_VELHA not in [t['sp_id'] for t in r['titulos']]
    assert 'anterior ao registro' in r['frase']


def test_o_total_em_dinheiro_e_a_frase(mundo):
    gc, _aba, _log = mundo
    r = titulos_rebaixados({}, gc=gc)
    assert r['total_em_aberto'] == '1.000,00'
    assert '1 SP(s) pagas por MENOS' in r['frase']
    assert 'à mão' in r['frase'], 'a frase precisa dizer que o conserto é manual'


def test_custa_duas_leituras_e_NENHUMA_chamada_ao_omie(mundo):
    """A conta que torna isto barato: uma leitura do registro e uma da planilha,
    em sete colunas — não as 52 mil × 37 da A:AK, que já derrubaram o serviço."""
    gc, aba, log = mundo

    titulos_rebaixados({}, gc=gc)

    assert len(log.chamadas) == 1
    assert len(aba.chamadas) == 1
    assert aba.chamadas[0] == ['A2:A', 'D2:D', 'G2:G', 'O2:O', 'R2:R', 'X2:X', 'AG2:AG']


def test_a_janela_de_dias_filtra_pela_data_do_pagamento(mundo):
    """`?dias=30` deixa de fora o que foi pago antes disso."""
    gc, _aba, _log = mundo

    r = titulos_rebaixados({'dias': '3'}, gc=gc)

    assert r['encontrados'] == 0, 'o pagamento de 20/12 está fora de 3 dias'
    assert 'últimos 3 dias' in r['frase']


def test_sem_comprovante_nao_entra(monkeypatch):
    """Sem comprovante pendurado, a baixa não passou pelo robô — e o valor pago
    do registro pode ser de outra coisa."""
    from app.apps.baixabradesco import sheets
    log = _LogFalso([('fp1:1', SP_RUIM, '3.000,00', 'um.pdf')])
    monkeypatch.setattr(sheets, '_get_log_sheet', lambda gc: log)
    aba = _AbaFalsa([[SP_RUIM, 'EXEMPLO', '4.000,00', 'Pago',
                      'http://card/1', '20/12/2026', '']])

    r = titulos_rebaixados({}, gc=_GoogleFalso(aba))

    assert r['encontrados'] == 0


def test_sp_ainda_a_pagar_nao_entra(monkeypatch):
    from app.apps.baixabradesco import sheets
    log = _LogFalso([('fp1:1', SP_RUIM, '3.000,00', 'um.pdf')])
    monkeypatch.setattr(sheets, '_get_log_sheet', lambda gc: log)
    aba = _AbaFalsa([[SP_RUIM, 'EXEMPLO', '4.000,00', 'Pagar',
                      'http://card/1', '', 'http://dropbox/1.pdf']])

    r = titulos_rebaixados({}, gc=_GoogleFalso(aba))

    assert r['encontrados'] == 0


def test_a_mesma_impressao_digital_nao_conta_duas_vezes():
    """Página reprocessada no registro antigo contaria o pagamento em dobro e
    ESCONDERIA o caso."""
    soma = _soma_por_sp([
        {'fingerprint': 'fp1:1', 'sp': SP_RUIM, 'valor': '3.000,00'},
        {'fingerprint': 'fp1:1', 'sp': SP_RUIM, 'valor': '3.000,00'},
    ])
    assert str(soma[SP_RUIM]) == '3000.00'


def test_a_lista_vem_do_maior_buraco_para_o_menor(monkeypatch):
    """Quem lê isto no celular precisa do dinheiro grande em primeiro lugar."""
    from app.apps.baixabradesco import sheets
    log = _LogFalso([('fpA:1', '1', '100,00', 'a.pdf'),
                     ('fpB:1', '2', '100,00', 'b.pdf')])
    monkeypatch.setattr(sheets, '_get_log_sheet', lambda gc: log)
    aba = _AbaFalsa([
        ['1', 'PEQUENO', '150,00',   'Pago', '', '20/12/2026', 'http://d/1'],
        ['2', 'GRANDE',  '5.100,00', 'Pago', '', '20/12/2026', 'http://d/2'],
    ])

    r = titulos_rebaixados({}, gc=_GoogleFalso(aba))

    assert [t['credor'] for t in r['titulos']] == ['GRANDE', 'PEQUENO']
    assert r['total_em_aberto'] == '5.050,00'


def test_a_rota_existe_e_nao_grava_nada():
    import inspect
    from app.apps.baixabradesco import conferencia, routes

    assert '/titulos-rebaixados' in inspect.getsource(routes)
    fonte = inspect.getsource(conferencia.titulos_rebaixados)
    for escrita in ('update', 'append_row', 'batch_update', 'execute_omie'):
        assert escrita not in fonte, f'a lista não pode {escrita}'


# ---------------------------------------------------------------------------
# O BOTÃO NA TELA (25/12/2026)
# ---------------------------------------------------------------------------
# O dono: *"verifica aí pra gente equalizar, se for o caso."* A consulta existe,
# mas respondia só por endereço com senha — e senha em endereço é o que ele não
# tem à mão. Na tela ele já está logado, então vira um clique.

def test_a_tela_de_comprovantes_tem_o_botao_e_ele_aponta_para_a_rota():
    from pathlib import Path
    tela = Path('app/apps/analisesps/templates/analisesps_comprovantes.html').read_text(encoding='utf-8')
    assert 'btn-a-menor' in tela
    assert 'comprovantes_pagos_a_menor' in tela
    assert 'Pagamentos a menor' in tela


# ⚠️ ESTE TESTE EXISTE POR UM DEFEITO QUE FOI PARA PRODUÇÃO — 25/12/2026.
#
# O dono clicou no botão e NADA aconteceu: *"é como se o botão não tivesse sendo
# ativado"*. O botão estava na tela; o script que escuta o clique, não. Motivo:
# o script foi escrito **depois do último `{% endblock %}`** do arquivo, e um
# template que faz `extends` **só desenha o que está DENTRO de um bloco** — o
# resto é texto morto, sem erro nenhum, nem no log.
#
# O teste acima passou assim mesmo, e é essa a lição: ele procurava o texto no
# ARQUIVO. Arquivo não é página. Daqui em diante, tela nova se confere na página
# DESENHADA.
def test_o_script_do_botao_chega_na_PAGINA_desenhada():
    """Desenha a tela de verdade e exige o botão E o script juntos."""
    from app.main import app as flask_app

    with flask_app.test_request_context('/analisesps/comprovantes'):
        pagina = flask_app.jinja_env.get_template(
            'analisesps_comprovantes.html').render(
                aba='comprovantes', base={'pronta': True}, historico=[],
                andamento={'rodando': False}, lista={'itens': []},
                por_leva=10, maximo_mb=10, maximo_arquivos=30, aviso='',
                pode_operar=True, perfil='Operador', nome='Teste', filtros={})

    # ⚠️ A MEDIDA PRECISA, e a primeira versão deste teste ERROU aqui: procurar
    # 'addEventListener' não serve (a página tem 14 deles, de outros scripts), e
    # 'btn-a-menor' sozinho também não (o BOTÃO está lá; o script é que não).
    # O que separa as duas versões é a CONTAGEM: o nome aparece no botão E no
    # script, logo duas vezes. Medido nas duas páginas desenhadas em 25/12/2026:
    # sem o conserto 1x e 'Conferindo' 0x; com o conserto 2x e 1x.
    assert pagina.count('btn-a-menor') >= 2, (
        'o script do botão não chegou na página desenhada — provavelmente está '
        'fora de um {% block %}, e aí o Jinja não o desenha')
    assert 'Conferindo' in pagina, 'falta o texto que só existe dentro do script'


def test_o_resultado_nasce_na_AREA_PRINCIPAL_e_nao_na_lateral():
    """⚠️ Segundo acerto pedido pelo dono, 26/12/2026, no primeiro uso de
    verdade: *"você deu o resultado no sidebar. Acho que tem que ir para a tela
    principal, né?"* — e ele tem razão: a tabela tem seis colunas e a lateral é
    uma coluna estreita.

    A medida usa a MOLDURA, que é quem separa as duas áreas: na página desenhada,
    a lateral vem dentro de `<aside`, e a área principal dentro de `<main`. O
    botão tem de ficar antes do `<main`; a caixa do resultado, depois.
    """
    from app.main import app as flask_app

    with flask_app.test_request_context('/analisesps/comprovantes'):
        pagina = flask_app.jinja_env.get_template(
            'analisesps_comprovantes.html').render(
                aba='comprovantes', base={'pronta': True}, historico=[],
                andamento={'rodando': False}, lista={'itens': []},
                por_leva=10, maximo_mb=10, maximo_arquivos=30, aviso='',
                pode_operar=True, perfil='Operador', nome='Teste', filtros={})

    principal = pagina.index('<main')
    assert pagina.index('btn-a-menor') < principal, \
        'o botão saiu da lateral'
    assert pagina.index('id="saida-a-menor"') > principal, \
        'a caixa do resultado voltou para a lateral, onde a tabela não cabe'


def test_nenhum_template_da_tela_tem_texto_MORTO_depois_do_ultimo_bloco():
    """A armadilha inteira, não só este botão: num template que faz `extends`,
    o que vem depois do último `{% endblock %}` não vai para a página — e não
    acusa erro nenhum."""
    from pathlib import Path

    mortos = []
    for arq in Path('app/apps/analisesps/templates').glob('*.html'):
        texto = arq.read_text(encoding='utf-8')
        if '{% extends' not in texto:
            continue
        if '{% endblock %}' not in texto:
            continue
        resto = texto[texto.rindex('{% endblock %}') + len('{% endblock %}'):]
        # Comentário de template não vai para a página de qualquer forma.
        resto = resto.replace('{#', '').strip()
        if resto:
            mortos.append(f'{arq.name}: {resto[:60]}')

    assert not mortos, ('Estes templates têm conteúdo depois do último bloco, '
                        'e ele NÃO chega na página: ' + '; '.join(mortos))


def test_a_rota_da_tela_existe_e_so_le():
    import inspect
    from app.apps.analisesps import web

    fonte = inspect.getsource(web.comprovantes_pagos_a_menor)
    assert 'titulos_rebaixados' in fonte
    for escrita in ('update', 'append_row', 'guardar(', 'disparar('):
        assert escrita not in fonte, f'o botão não pode {escrita}'


def test_o_botao_devolve_a_lista_em_json(monkeypatch):
    """A tela pede, a consulta responde, e o erro de planilha não vira página de
    erro de programador."""
    from app.apps.analisesps import web

    chamou = {}

    def falsa(payload):
        chamou['payload'] = payload
        return {'ok': True, 'encontrados': 1, 'frase': 'Achei 1 SP(s)',
                'titulos': [{'sp_id': SP_RUIM, 'falta': '1.000,00'}]}

    import app.apps.baixabradesco.conferencia as conf
    monkeypatch.setattr(conf, 'titulos_rebaixados', falsa)

    from app.main import app as flask_app
    with flask_app.test_request_context('/analisesps/comprovantes/pagos-a-menor'):
        monkeypatch.setattr(web.auth, 'pode_consultar', lambda: True, raising=False)
        resposta = web.comprovantes_pagos_a_menor.__wrapped__() \
            if hasattr(web.comprovantes_pagos_a_menor, '__wrapped__') \
            else web.comprovantes_pagos_a_menor()
        corpo = resposta.get_json() if hasattr(resposta, 'get_json') else resposta[0].get_json()

    assert corpo['ok'] is True
    assert corpo['encontrados'] == 1
    assert 'dias' in chamou['payload']
