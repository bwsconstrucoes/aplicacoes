# -*- coding: utf-8 -*-
"""A PARCELA ENTRA NA SPsBD UMA VEZ SÓ (25/12/2026).

O Make acrescentava a linha ele mesmo e repetia até 9 vezes, sem conferir. Dados
inventados."""
from __future__ import annotations

import pytest
from flask import Flask

from app.apps.processarnovasp import bp, core, gravacao_spsbd as gravacao
from tests.test_processarnovasp_nao_duplica import _Aba, _erro

SEGREDO = 'segredo-inventado'
PARCELA = {'secret': SEGREDO, 'A': '1400000001', 'B': '25/12/2026', 'C': '10/01/2027',
           'D': 'FORNECEDOR "X" LTDA', 'F': 'Parcela 1/2\nBarra \\ e "aspas"',
           'G': '1.000,00', 'O': 'Pagar', 'P': 'INT1', 'Z': "'1/2", 'AA': '55',
           'AI': '', 'AJ': 'CT-9'}


class _AbaInteira(_Aba):
    def append_row(self, row, **k):
        self.ultima, self.opcoes = row, k
        super().append_row(row, **k)


@pytest.fixture
def cenario(monkeypatch):
    aba = _AbaInteira(linhas=['111'])

    class _Planilha:
        def open_by_key(self, _):
            return self

        def worksheet(self, _):
            return aba
    monkeypatch.setattr(gravacao.time, 'sleep', lambda s: None)
    monkeypatch.setattr(core, '_get_gc', _Planilha)
    monkeypatch.setitem(core.CONFIG, 'SECRET', SEGREDO)
    app = Flask(__name__)
    app.register_blueprint(bp, url_prefix='/api/processarnovasp')
    cliente = app.test_client()
    return aba, lambda **muda: cliente.post(
        '/api/processarnovasp/gravar-parcela',
        data={k: v for k, v in {**PARCELA, **muda}.items() if v is not None})


def test_cada_campo_cai_na_SUA_coluna_e_com_o_texto_intacto(cenario):
    aba, mandar = cenario
    r = mandar()
    assert r.status_code == 200 and r.get_json()['gravou'] is True
    linha = aba.ultima
    assert len(linha) == 38
    assert (linha[0], linha[3], linha[6]) == ('1400000001', 'FORNECEDOR "X" LTDA', '1.000,00')
    assert linha[5] == 'Parcela 1/2\nBarra \\ e "aspas"'
    assert (linha[25], linha[26], linha[35]) == ("'1/2", '55', 'CT-9')
    assert linha[23] == linha[27] == '', 'pagamento e agendamento nascem vazios'
    assert aba.opcoes == {'value_input_option': 'USER_ENTERED',
                          'insert_data_option': 'INSERT_ROWS'}
    assert SEGREDO not in linha


def test_o_Make_REPETE_a_chamada_e_a_linha_continua_uma_so(cenario):
    aba, mandar = cenario
    mandar()
    for _ in range(9):
        r = mandar()
        assert r.status_code == 200 and r.get_json()['ja_existia'] is True
    assert aba.envios == 1 and len(aba.linhas) == 2


def test_o_Google_gravou_e_respondeu_ERRO__nao_repete(cenario):
    aba, mandar = cenario
    aba.falhas = [(True, _erro(503))]
    assert mandar().status_code == 200
    assert aba.envios == 1


def test_sem_conseguir_CONFERIR_nao_grava_e_o_Make_volta(cenario):
    aba, mandar = cenario
    aba.quebra = {1}
    assert mandar().status_code == 500 and aba.envios == 0
    assert mandar().status_code == 200 and aba.envios == 1


def test_duas_parcelas_da_mesma_compra_sao_duas_SPs(cenario):
    aba, mandar = cenario
    mandar()
    mandar(A='1400000002', Z="'2/2")
    assert aba.envios == 2


def test_parcela_SEM_numero_entra_e_e_avisada(cenario):
    aba, mandar = cenario
    assert mandar(A='').get_json()['sem_numero'] is True
    assert aba.envios == 1


@pytest.mark.parametrize('segredo', ['errado', '', None])
def test_sem_a_senha_certa_nada_entra(cenario, segredo):
    aba, mandar = cenario
    assert mandar(secret=segredo).status_code == 401 and aba.envios == 0


def test_senha_NAO_configurada_no_servidor_recusa_tudo(cenario, monkeypatch):
    aba, mandar = cenario
    monkeypatch.setitem(core.CONFIG, 'SECRET', '')
    assert mandar(secret='').status_code == 401 and aba.envios == 0


def test_passo_mal_montado_no_Make_e_recusado(cenario):
    aba, mandar = cenario
    r = mandar(G=None)
    assert r.status_code == 400 and 'G' in r.get_json()['erro'] and aba.envios == 0
