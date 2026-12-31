# -*- coding: utf-8 -*-
"""O BOTÃO GRAVA NA LINHA DA SP, E NUNCA CRIA UMA SEGUNDA.

⚠️ 24/12/2026: duas linhas da SPsBD apareceram com os dados de outra SP (a da
linha de baixo), e 47 SPs estavam repetidas. O botão achava o número da linha,
a planilha mudava, e ele gravava no número velho.
"""
from __future__ import annotations

import re
import threading

import gspread
import pytest

from app.apps.atualizaspbotao import routes, sheets
from app.apps.atualizaspbotao.utils import letter_to_column
from app.apps.processarnovasp import gravacao_spsbd as gravacao
from app.apps.processarnovasp import routes as rotas_nova, sheets as sheets_nova


def _erro(status=503):
    class R:
        status_code, headers, text = status, {}, 'erro'

        def json(self):
            return {'error': {'code': status, 'message': 'backend error' if status >= 429 else 'permission denied', 'status': 'X'}}
    return gspread.exceptions.APIError(R())


class _Aba:
    """Planilha de mentira com linhas de verdade. `antes_de_gravar` e `apos_gravar`
    são ganchos para mexer na planilha no pior momento."""

    def __init__(self, *ids):
        self.grade = [['ID']] + [[i, 'dados de ' + i] for i in ids]
        self.antes_de_gravar, self.apos_gravar = [], []
        self.envios = self.acrescimos = self.leituras_inteiras = 0
        self.falhas_no_acrescimo = []

    @property
    def row_count(self):
        return len(self.grade)

    def inserir_acima_de(self, sp):
        self.grade.insert(self.linha(sp) - 1, ['', 'linha nova'])

    def linha(self, sp):
        return [l[0] for l in self.grade].index(sp) + 1

    def dados(self, sp):
        return self.grade[self.linha(sp) - 1][1]

    def col_values(self, _):
        self.leituras_inteiras += 1
        return [l[0] for l in self.grade]

    def get(self, faixa):
        aberta = re.fullmatch(r'A(\d+):A', faixa)
        if aberta:
            return [[l[0]] for l in self.grade[int(aberta.group(1)) - 1:]]
        partes = re.fullmatch(r'([A-Z]+)(\d+)(?::([A-Z]+)\d+)?', faixa)
        linha = int(partes.group(2))
        if linha > len(self.grade):
            return []
        ate = letter_to_column(partes.group(3) or partes.group(1))
        return [self.grade[linha - 1][:ate]]

    def batch_update(self, dados, **_):
        self.envios += 1
        if self.antes_de_gravar:
            self.antes_de_gravar.pop(0)()
        for d in dados:
            letra, linha = re.fullmatch(r'([A-Z]+)(\d+)', d['range']).groups()
            alvo, ini = self.grade[int(linha) - 1], letter_to_column(letra) - 1
            alvo += [''] * (ini + len(d['values'][0]) - len(alvo))
            alvo[ini:ini + len(d['values'][0])] = d['values'][0]
        if self.apos_gravar:
            self.apos_gravar.pop(0)()

    def append_row(self, row, **_):
        self.acrescimos += 1
        gravou, erro = self.falhas_no_acrescimo.pop(0) if self.falhas_no_acrescimo else (True, None)
        if gravou:
            self.grade.append(list(row))
        if erro:
            raise erro


class _Planilha:
    def __init__(self, aba):
        self.aba = aba

    def worksheet(self, _):
        return self.aba


@pytest.fixture(autouse=True)
def _sem_dormir(monkeypatch):
    monkeypatch.setattr(gravacao.time, 'sleep', lambda s: None)


def _apertar(aba, sp='200'):
    return sheets.secao_atualiza_log_e_spsbd(
        _Planilha(aba), {'id': sp, 'SPsBDA': sp, 'SPsBDB': 'novo de ' + sp})['spsbd']


def _lancar(erro):
    def f():
        raise erro
    return f


def test_atualiza_a_linha_da_sp():
    aba = _Aba('100', '200', '300')
    assert _apertar(aba) == {'modo': 'update', 'row': 3, 'atingiu_outra': None}
    assert aba.dados('200') == 'novo de 200' and aba.dados('100') == 'dados de 100'
    assert aba.leituras_inteiras == 1


def test_linha_inserida_entre_achar_e_gravar_nao_atinge_a_vizinha(monkeypatch):
    """⚑ O DEFEITO SUSPEITO: achou a linha 3, entrou uma linha acima, e a 3 virou
    da SP de cima."""
    aba = _Aba('100', '200', '300')
    achar, vezes = sheets._find_last_row_by_id, []

    def achar_e_mudar(sh, sp):
        linha = achar(sh, sp)
        if not vezes:
            vezes.append(1)
            aba.inserir_acima_de('100')
        return linha
    monkeypatch.setattr(sheets, '_find_last_row_by_id', achar_e_mudar)
    assert _apertar(aba)['atingiu_outra'] is None
    assert aba.dados('100') == 'dados de 100' and aba.dados('200') == 'novo de 200'


def test_planilha_muda_enquanto_o_google_falha():
    """A insistência durava minutos com o MESMO número de linha."""
    aba = _Aba('100', '200', '300')

    def muda_e_falha():
        aba.inserir_acima_de('100')
        raise _erro(503)
    aba.antes_de_gravar = [muda_e_falha]
    _apertar(aba)
    assert aba.dados('100') == 'dados de 100' and aba.dados('200') == 'novo de 200'


def test_pior_caso_a_outra_sp_guarda_o_numero_e_o_botao_avisa():
    """Mudou na fração de segundo entre conferir e gravar: não dá para impedir,
    mas a SP atingida continua com o número dela e é apontada."""
    aba = _Aba('100', '200', '300')
    aba.antes_de_gravar = [lambda: aba.inserir_acima_de('100')]
    saida = _apertar(aba)
    assert saida['atingiu_outra'] == {'linha': 3, 'sp': '100'}
    assert [l[0] for l in aba.grade] == ['ID', '', '100', '200', '300']
    assert aba.dados('200') == 'novo de 200'
    html = routes._html_resultado({'id': '200'}, {'secoes': {
        'atualizaLogeSPsBD': {'ok': True, 'spsbd': saida, 'log': {'modo': 'desativado'}}}})
    assert 'SP 100' in html


def test_linha_que_anda_depois_de_gravada_nao_e_alarme():
    aba = _Aba('100', '200', '300')
    aba.apos_gravar = [lambda: aba.inserir_acima_de('100')]
    assert _apertar(aba)['atingiu_outra'] is None
    assert aba.envios == 1 and aba.dados('200') == 'novo de 200'


def test_erro_permanente_sobe():
    aba = _Aba('100', '200')
    aba.antes_de_gravar = [_lancar(_erro(403))]
    with pytest.raises(gspread.exceptions.APIError):
        _apertar(aba)
    assert aba.envios == 1


def test_codigo_do_omie_usa_a_linha_conhecida_e_confere():
    aba = _Aba('100', '200', '300')
    aba.inserir_acima_de('100')           # a SP saiu da 3 para a 4
    saida = sheets.atualizar_spsbd_codigo_integracao_omie(
        _Planilha(aba), {'id': '200'}, 'Int200', linha=3)
    assert saida['row'] == 4
    assert aba.grade[3][15] == 'Int200' and len(aba.grade[2]) == 2


@pytest.mark.parametrize('falhas,envios', [([(True, _erro(503))], 1),
                                           ([(False, _erro(503))], 2)])
def test_botao_insere_uma_vez_so(falhas, envios):
    aba = _Aba('100')
    aba.falhas_no_acrescimo = falhas
    assert _apertar(aba)['modo'] == 'insert'
    assert aba.acrescimos == envios
    assert [l[0] for l in aba.grade].count('200') == 1


def test_botao_e_sp_nova_ao_mesmo_tempo_dao_uma_linha():
    """Sem a vez, os dois não achavam a SP e os dois a inseriam."""
    aba, erros = _Aba('100'), []
    juntos = threading.Barrier(2)
    ler, acrescentar = aba.col_values, aba.append_row

    def devagar(f):
        def g(*a, **k):
            r = f(*a, **k)
            threading.Event().wait(0.05)
            return r
        return g
    aba.col_values, aba.append_row, aba.get = devagar(ler), devagar(acrescentar), devagar(aba.get)

    def rodar(f):
        def g():
            juntos.wait()
            try:
                f()
            except Exception as e:  # noqa: BLE001
                erros.append(e)
        return threading.Thread(target=g)
    ts = [rodar(lambda: _apertar(aba)),
          rodar(lambda: sheets_nova.inserir_spsbd(None, {'id': '200'}, 'transferencia',
                                                  ss=_Planilha(aba)))]
    [t.start() for t in ts]
    [t.join(10) for t in ts]
    assert not erros
    assert [l[0] for l in aba.grade].count('200') == 1


def test_a_vez_tem_prazo_e_e_devolvida(monkeypatch):
    monkeypatch.setattr(gravacao, 'ESPERA_VEZ_S', 0.05)
    with gravacao.vez_da_sp('200'):
        with pytest.raises(RuntimeError, match='já está sendo gravada'):
            with gravacao.vez_da_sp('200'):
                pass
        with gravacao.vez_da_sp('300'):
            pass
    with gravacao.vez_da_sp('200'):
        pass


def test_botao_e_recusado_enquanto_a_sp_esta_sendo_criada(monkeypatch):
    from flask import Flask
    app = Flask(__name__)
    app.register_blueprint(routes.bp, url_prefix='/b')
    monkeypatch.setattr(routes, 'validar_payload', lambda p: None)
    monkeypatch.setattr(routes, 'executar', lambda p: {'secoes': {}})
    monkeypatch.setattr(rotas_nova, '_sps_em_andamento', {'200'})
    c = app.test_client()
    assert c.post('/b/executar', json={'id': '200'}).status_code == 409
    assert c.post('/b/executar', json={'id': '300'}).status_code == 200
