# -*- coding: utf-8 -*-
"""A fila do validasp com banco de verdade: a migração 084, a pendência que não
duplica, a passagem do disco para o banco e o "Sim" conferido."""
from __future__ import annotations

import pytest
from sqlalchemy import text

from app.apps.validasp import fila
from tests.test_validasp_fila import AbaFalsa, PlanilhaFalsa

pytestmark = pytest.mark.banco


@pytest.fixture
def limpa(banco, tmp_path, monkeypatch):
    with banco.begin() as c:
        c.execute(text("DELETE FROM validasp.pendencias"))
    monkeypatch.setattr(fila, 'PASTA_DISCO', str(tmp_path))
    fila.esquecer_banco()
    yield banco
    with banco.begin() as c:
        c.execute(text("DELETE FROM validasp.pendencias"))
    fila.esquecer_banco()


def _linhas(banco):
    with banco.connect() as c:
        return [dict(r) for r in c.execute(text(
            "SELECT sp_id, situacao, tentativas, linha_planilha, ultimo_erro "
            "FROM validasp.pendencias ORDER BY id")).mappings()]


def _vencer(banco):
    with banco.begin() as c:
        c.execute(text("UPDATE validasp.pendencias SET proxima_tentativa = NOW() - interval '1 second'"))


def test_registrar_guarda_no_banco_e_nao_duplica(limpa):
    a = fila.registrar('123')
    b = fila.registrar('123')
    assert a['onde'] == 'banco' and a['id'] == b['id']
    assert [l['sp_id'] for l in _linhas(limpa)] == ['123']


def test_o_que_estava_em_disco_passa_para_o_banco(limpa, monkeypatch):
    fora = {'sim': True}
    original = fila.banco_disponivel
    monkeypatch.setattr(fila, 'banco_disponivel', lambda: False if fora['sim'] else original())
    assert fila.registrar('777')['onde'] == 'disco'
    fora['sim'] = False
    fila.rodada()
    assert fila._disco_listar() == []
    assert [l['sp_id'] for l in _linhas(limpa)] == ['777']


def test_rodada_marca_confere_e_fecha_a_pendencia(limpa, monkeypatch):
    aba = AbaFalsa(['5', '123'])
    monkeypatch.setattr(fila, '_abrir_planilha', lambda: PlanilhaFalsa(aba))
    fila.registrar('123')
    assert fila.rodada()['processados'] == 0          # ainda dentro dos 90 s
    _vencer(limpa)
    assert fila.rodada()['feito'] == 1
    [l] = _linhas(limpa)
    assert l['situacao'] == fila.FEITO and l['linha_planilha'] == 3 and aba.ah == {3: 'Sim'}
    # Validar de novo a mesma SP abre uma pendência nova (a anterior está feita)
    assert fila.registrar('123')['id'] != None and len(_linhas(limpa)) == 2


def test_falha_fica_pendente_com_o_motivo(limpa, monkeypatch):
    monkeypatch.setattr(fila, '_abrir_planilha', lambda: PlanilhaFalsa(AbaFalsa(['1'])))
    fila.registrar('123')
    _vencer(limpa)
    assert fila.rodada()['pendente'] == 1
    [l] = _linhas(limpa)
    assert l['situacao'] == fila.PENDENTE and l['tentativas'] == 1
    assert l['ultimo_erro'] == 'SP não encontrada na SPsBD'
    assert fila.rodada()['processados'] == 0          # esperando a próxima hora
    r = fila.resumo()
    assert r['pendentes'] == 1 and r['pendente_mais_antiga']['sp'] == '123'


def test_limpar_sem_pendentes_nao_perde_validacao(limpa, monkeypatch):
    monkeypatch.setattr(fila, '_abrir_planilha', lambda: PlanilhaFalsa(AbaFalsa(['1'])))
    fila.registrar('1')
    fila.registrar('2')
    _vencer(limpa)
    fila.rodada()                                   # 1 feita, 2 pendente (não está na planilha)
    r = fila.limpar()
    assert (r['feitas'], r['pendentes']) == (1, 0)
    assert [l['sp_id'] for l in _linhas(limpa)] == ['2']


def test_limpar_tudo_esvazia_e_a_numeracao_volta_a_um(limpa):
    fila.registrar('1')
    fila.registrar('2')
    assert fila.limpar(incluir_pendentes=True)['pendentes'] == 2
    assert _linhas(limpa) == []
    assert fila.registrar('3')['id'] == 1


def test_a_faxina_apaga_as_feitas_sozinha(limpa, monkeypatch):
    monkeypatch.setattr(fila, '_abrir_planilha', lambda: PlanilhaFalsa(AbaFalsa(['1'])))
    monkeypatch.setattr(fila, '_faxina_em', 0.0)
    fila.registrar('1')
    _vencer(limpa)
    fila.rodada()
    assert _linhas(limpa)[0]['situacao'] == fila.FEITO
    monkeypatch.setattr(fila, '_faxina_em', 0.0)
    fila.rodada()
    assert _linhas(limpa) == []


def test_a_tela_lista_o_que_espera_e_nao_o_que_ja_foi(limpa, monkeypatch):
    monkeypatch.setattr(fila, '_abrir_planilha', lambda: PlanilhaFalsa(AbaFalsa(['1'])))
    monkeypatch.setattr(fila, '_faxina_em', 9e18)          # sem faxina neste teste
    fila.registrar('1')
    fila.registrar('2')
    _vencer(limpa)
    fila.rodada()
    r = fila.listar()
    assert (r['pendentes'], r['feitas']) == (1, 1)
    [item] = r['itens']
    assert item['sp_id'] == '2' and item['ultimo_erro'] == 'SP não encontrada na SPsBD'
    assert item['desde'] and item['proxima']


def test_a_tela_abre_lista_e_limpa_pelo_erp(limpa, sessao_real, app_real):
    from app.apps.erp.core.auth.service import gerar_hash
    from app.apps.erp.db.models.cadastros import PerfilUsuario, Usuario
    from tests.conftest import como

    adm = Usuario(nome="Administrador da fila", email="adm.fila@teste.com",
                  senha_hash=gerar_hash("x" * 12), perfil=PerfilUsuario.ADMIN, ativo=True)
    sessao_real.add(adm)
    sessao_real.flush()
    fila.registrar('321')
    c = como(app_real, adm.id)

    pagina = c.get('/erp/validasp/fila')
    assert pagina.status_code == 200
    assert 'Fila de validação' in pagina.get_data(as_text=True)

    d = c.get('/erp/api/validasp/fila').get_json()
    assert d['ok'] and d['pendentes'] == 1 and d['itens'][0]['sp_id'] == '321'

    # "Só as terminadas" não apaga o que espera; "tudo" apaga
    assert c.post('/erp/api/validasp/fila/limpar', json={}).get_json()['pendentes'] == 0
    assert len(_linhas(limpa)) == 1
    assert c.post('/erp/api/validasp/fila/limpar',
                  json={'incluir_pendentes': True}).get_json()['pendentes'] == 1
    assert _linhas(limpa) == []
