# -*- coding: utf-8 -*-
"""A PREVISÃO DA SP NASCE NA CONTA DA OBRA, NÃO NA 7011.

29/12/2026, o dono: *"todas as previsões de conta corrente estão indo para
Bradesco 7011… Para cada obra existe uma conta de pagamento."* O número vinha
fixo do Make nos dois caminhos (SP nova e botão Atualiza Título)."""
import pytest

from app.apps.atualizaspbotao import core as botao
from app.apps.processarnovasp import conta_da_obra, core as nova, lookups

DIARIOS = [
    ['Centro de Custo', 'Contrato', 'Conta de Pagamento'],
    ['CREPEEXU', '', '0624 | 0050024-0 | Conta-Corrente'],
    ['MERCADOBARBALHA', '', '0624 | 0022069-8 | Conta-Corrente'],
    ['ESCPE18', '', '2207 | 92945-8 | Conta-Corrente'],
    ['SEMCONTA', '', ''],
    ['CONTAESTRANHA', '', '0624 | 0099999-9 | Conta-Corrente'],
]
BANCOS = [
    ['Banco e Conta', 'Código Conta Omie'],
    ['Bradesco - 7011-4', '583772104'],
    ['Bradesco Aplicação - 50024-0', '111'],
    ['Bradesco - 50024-0', '1282167581'],
    ['Bradesco - 22069-8', '583782056'],
    ['Sicredi - 92945-8', '11203364651'],
    ['Distribuição', '584262977'],
]


class _Planilha:
    def __init__(self, abas): self.abas = abas
    def open_by_key(self, _): return self
    def worksheet(self, nome):
        valores = self.abas[nome]
        return type('Aba', (), {'get_all_values': staticmethod(lambda: valores)})()


@pytest.fixture
def gc():
    lookups.invalidar_cache()
    yield _Planilha({'C. Diários': DIARIOS, 'BaseBancos': BANCOS})
    lookups.invalidar_cache()


@pytest.mark.parametrize('centros, esperado', [
    (['CREPEEXU'], '1282167581'),
    (['["MERCADOBARBALHA"]'], '583782056'),
    ([' escpe18 '], '11203364651'),
    (['CREPEEXU', 'MERCADOBARBALHA'], '1282167581'),   # rateada: a primeira
    (['[]', 'CREPEEXU'], '1282167581'),
    (['SEMCONTA'], '583772104'),
    (['CONTAESTRANHA'], '583772104'),
    (['NAOEXISTE'], '583772104'),
    ([None, ''], '583772104'),
])
def test_conta_segue_a_obra(gc, centros, esperado):
    assert conta_da_obra.conta_omie(gc, centros, '', '583772104') == esperado


def test_rateio_multiplo_segue_a_maior_fatia(gc):
    rateio = ('"distribuicao": [{"cDesDep": "MERCADOBARBALHA", "nPerDep": 20},'
              ' {"cDesDep": "CREPEEXU", "nPerDep": 80}]')
    assert conta_da_obra.conta_omie(gc, [], rateio, '583772104') == '1282167581'


def test_planilha_fora_do_ar_nao_impede_o_lancamento():
    lookups.invalidar_cache()
    assert conta_da_obra.conta_omie(object(), ['CREPEEXU'], '', '583772104') == '583772104'


def test_sp_nova_manda_a_conta_da_obra(gc, monkeypatch):
    visto = {}
    gc.abas['x'] = []
    monkeypatch.setattr(nova.rateio_mod, 'calcular', lambda p, g: {
        'saida': {}, 'descritivo': {'sp_duplicada': ''}})
    monkeypatch.setattr(nova.boleto_mod, 'secao_boleto', lambda *a, **k: {})
    monkeypatch.setattr(nova.pedidos_mod, 'vincular', lambda *a: {})

    class _Parou(BaseException):
        pass

    def _omie(payload, *a):
        visto['conta'] = payload['omieIdContaCorrente']
        raise _Parou
    monkeypatch.setattr(nova.omie_mod, 'secao_omie', _omie)
    with pytest.raises(_Parou):
        nova._executar_padrao(gc, {
            'id': '1', 'omieAppKey': 'k', 'omieAppSecret': 's',
            'CentroCusto1': '["CREPEEXU"]', 'omieIdContaCorrente': '583772104',
        }, {'secoes': {}})
    assert visto['conta'] == '1282167581'


def test_botao_nao_devolve_o_titulo_para_a_7011(gc, monkeypatch):
    visto = {}
    monkeypatch.setattr(botao, '_get_gc', lambda: gc)
    monkeypatch.setattr(botao, 'secao_validacao_boleto_dda', lambda *a: {})
    monkeypatch.setattr(botao, 'secao_pipefy', lambda *a: {})
    monkeypatch.setattr(botao, 'secao_atualiza_log_e_spsbd', lambda *a: {})
    monkeypatch.setattr(botao, 'secao_omie',
                        lambda p, _: visto.update(conta=p['omieIdContaCorrente']) or {})
    botao._executar({'id': '1', 'omieAppKey': 'k', 'omieAppSecret': 's',
                     'OmieCentro1': 'MERCADOBARBALHA',
                     'omieIdContaCorrente': '583772104'}, lambda _: None)
    assert visto['conta'] == '583782056'


def _com_primario(*linhas):
    return _Planilha({'BaseBancos': BANCOS, 'C. Diários': [
        ['Centro de Custo', 'Código Primário', 'Conta de Pagamento'], *linhas]})


_50024, _22069 = '0624 | 0050024-0 | Conta-Corrente', '0624 | 0022069-8 | Conta-Corrente'


@pytest.fixture
def cache_limpo():
    lookups.invalidar_cache()
    yield
    lookups.invalidar_cache()


@pytest.mark.parametrize('obra, linhas, esperado', [
    # O card manda o nome agrupado; a primeira coluna tem as obras separadas.
    ('QUADRASBJD', [('QUADRABJDHILDA', 'QUADRASBJD', _50024),
                    ('QUADRABJDAMORIM', 'QUADRASBJD', _50024)], '1282167581'),
    # Contas diferentes no mesmo grupo: não se chuta.
    ('GRUPO', [('OBRA1', 'GRUPO', _50024), ('OBRA2', 'GRUPO', _22069)], '583772104'),
    # O nome da própria obra vale mais que o do grupo.
    ('OBRA1', [('OBRA2', 'OBRA1', _22069), ('OBRA1', 'OBRA1', _50024)], '1282167581'),
])
def test_obra_agrupada_e_achada_pelo_codigo_primario(cache_limpo, obra, linhas, esperado):
    gc = _com_primario(*[list(l) for l in linhas])
    assert conta_da_obra.conta_omie(gc, [obra], '', '583772104') == esperado


# --- a consulta que o Make faz para a SP parcelada ---

@pytest.fixture
def consultar(gc, monkeypatch):
    from flask import Flask
    from app.apps.processarnovasp import bp
    monkeypatch.setattr(nova, '_get_gc', lambda: gc)
    monkeypatch.setitem(nova.CONFIG, 'SECRET', 'segredo-inventado')
    app = Flask(__name__)
    app.register_blueprint(bp, url_prefix='/api/processarnovasp')
    return lambda **campos: app.test_client().post(
        '/api/processarnovasp/conta-da-obra', data={'secret': 'segredo-inventado', **campos})


def test_parcelada_recebe_a_conta_da_obra(consultar):
    r = consultar(obra1='["MERCADOBARBALHA"]', obra2='[]')
    assert r.status_code == 200 and r.get_json() == {'ok': True, 'conta': '583782056'}


def test_parcelada_sem_obra_ou_sem_google_fica_na_reserva(consultar, monkeypatch):
    assert consultar().get_json()['conta'] == '583772104'

    def _caiu():
        raise RuntimeError('sem credencial')
    monkeypatch.setattr(nova, '_get_gc', _caiu)
    r = consultar(obra1='CREPEEXU')
    assert r.status_code == 200 and r.get_json()['conta'] == '583772104'


@pytest.mark.parametrize('senha', ['', 'errada', 'ação'])
def test_consulta_exige_a_senha(consultar, senha):
    assert consultar(secret=senha, obra1='CREPEEXU').status_code == 401


def test_sem_senha_configurada_ninguem_consulta(consultar, monkeypatch):
    monkeypatch.setitem(nova.CONFIG, 'SECRET', '')
    assert consultar(secret='').status_code == 401
