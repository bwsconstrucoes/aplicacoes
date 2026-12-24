# -*- coding: utf-8 -*-
"""A SP ENTRA NA SPsBD UMA VEZ SÓ, MESMO COM O GOOGLE FALHANDO.

⚠️ 24/12/2026: 47 SPs estavam repetidas na SPsBD. O Google gravava a linha,
respondia erro, e a insistência gravava outra.
"""
from __future__ import annotations

import gspread
import pytest
import requests
from gspread.http_client import HTTPClient

from app.apps.emissaonf import gspread_retry  # noqa: F401 — instala a camada de dentro
from app.apps.processarnovasp import gravacao_spsbd as gravacao, retry


class _Resposta:
    def __init__(self, status):
        self.status_code, self.headers, self.text = status, {}, 'erro'

    def json(self):
        texto = 'backend error' if self.status_code >= 429 else 'permission denied'
        return {'error': {'code': self.status_code, 'message': texto, 'status': 'X'}}


class _Aba:
    """Aba de mentira. `falhas`: para cada envio, (gravou?, erro ou None)."""
    row_count = 64000

    def __init__(self, falhas=(), linhas=(), leitura_quebra_em=()):
        self.linhas, self.falhas = [[x] for x in linhas], list(falhas)
        self.envios = self.leituras = 0
        self.quebra = set(leitura_quebra_em)
        self.faixas = []

    def get(self, faixa):
        self.leituras += 1
        self.faixas.append(faixa)
        if self.leituras in self.quebra:
            raise gspread.exceptions.APIError(_Resposta(503))
        return list(self.linhas)

    def append_row(self, row, **_):
        self.envios += 1
        gravou, erro = self.falhas.pop(0) if self.falhas else (True, None)
        if gravou:
            self.linhas.append([row[0]])
        if erro:
            raise erro


def _erro(status=503):
    return gspread.exceptions.APIError(_Resposta(status))


@pytest.fixture(autouse=True)
def _sem_dormir(monkeypatch):
    monkeypatch.setattr(gravacao.time, 'sleep', lambda s: None)


def _gravar(aba, sp='1494791683'):
    return gravacao.acrescentar_sp_uma_vez(aba, [sp, 'x'], sp)


def test_caminho_normal_grava_uma_vez_com_uma_leitura_curta():
    aba = _Aba(linhas=['111'])
    assert _gravar(aba) is True
    assert (aba.envios, aba.leituras, len(aba.linhas)) == (1, 1, 2)
    assert aba.faixas == ['A61000:A']


@pytest.mark.parametrize('erro', [_erro(503), _erro(500),
                                  requests.exceptions.ReadTimeout('Read timed out.'),
                                  requests.exceptions.ConnectionError('derrubada')])
def test_google_gravou_mas_respondeu_erro_nao_repete(erro):
    """⚑ O DEFEITO: a linha entrou, a resposta não veio."""
    aba = _Aba(falhas=[(True, erro)])
    assert _gravar(aba) is True
    assert aba.envios == 1 and len(aba.linhas) == 1


def test_google_nao_gravou_tenta_de_novo():
    aba = _Aba(falhas=[(False, _erro(503)), (False, _erro(429))])
    assert _gravar(aba) is True
    assert aba.envios == 3 and len(aba.linhas) == 1


def test_sp_que_ja_esta_na_aba_nao_entra_outra_vez():
    aba = _Aba(linhas=['1494791683'])
    assert _gravar(aba) is False
    assert aba.envios == 0


def test_sem_conseguir_conferir_nao_manda_de_novo():
    aba = _Aba(falhas=[(True, _erro(503))], linhas=['111'], leitura_quebra_em=[2])
    with pytest.raises(gspread.exceptions.APIError):
        _gravar(aba)
    assert aba.envios == 1 and len(aba.linhas) == 2


def test_conferencia_inicial_quebrada_nao_impede_a_sp_de_entrar():
    aba = _Aba(leitura_quebra_em=[1])
    assert _gravar(aba) is True
    assert len(aba.linhas) == 1


def test_erro_permanente_sobe_na_hora():
    aba = _Aba(falhas=[(False, _erro(403))])
    with pytest.raises(gspread.exceptions.APIError):
        _gravar(aba)
    assert aba.envios == 1


def test_prazo_estourado_confere_e_desiste():
    aba = _Aba(falhas=[(False, _erro(503))] * 9)
    with retry.prazo_do_google(0.01), pytest.raises(gspread.exceptions.APIError):
        _gravar(aba)
    assert aba.envios == 1


def test_a_camada_de_dentro_nao_repete_o_envio(monkeypatch):
    """⚠️ Com o gspread DE VERDADE: um envio nosso tem de ser UM pedido na rede.
    Sem o prazo zero, o patch do gspread mandaria até 6."""
    pedidos = []

    class _Sessao:
        headers = {}

        def request(self, *a, **k):
            pedidos.append(a)
            r = _Resposta(503)
            r.ok = False
            return r

    cliente = HTTPClient.__new__(HTTPClient)
    cliente.session, cliente.timeout = _Sessao(), None
    with retry.prazo_do_google(0), pytest.raises(gspread.exceptions.APIError):
        cliente.request('post', 'https://exemplo/values/SPsBD:append')
    assert len(pedidos) == 1


def test_fim_da_aba_em_branco_le_a_coluna_toda():
    class _ComBrancos(_Aba):
        def get(self, faixa):
            super().get(faixa)
            return list(self.linhas) if faixa == 'A2:A' else []

    aba = _ComBrancos(linhas=['1494791683'])
    assert _gravar(aba) is False
    assert aba.envios == 0


def test_recusa_por_cota_nao_depende_de_conferencia():
    """429 é recusa ANTES de executar: não gravou com certeza. Exigir a leitura
    (que também cairia na cota) perderia a SP à toa."""
    aba = _Aba(falhas=[(False, _erro(429))], linhas=['111'], leitura_quebra_em=[2])
    assert _gravar(aba) is True
    assert aba.envios == 2 and len(aba.linhas) == 2


def test_resposta_duvidosa_espera_antes_de_conferir(monkeypatch):
    """A linha pode estar entrando: conferir em 1 s diria "não entrou"."""
    esperas = []
    monkeypatch.setattr(gravacao.time, 'sleep', esperas.append)
    _gravar(_Aba(falhas=[(False, _erro(503))]))
    assert esperas and min(esperas) >= gravacao.ESPERA_ANTES_DE_CONFERIR_S


def test_inserir_spsbd_usa_a_protecao(monkeypatch):
    """A rota de verdade, não só a função: gravou-e-deu-erro = uma linha."""
    from app.apps.processarnovasp import sheets
    aba = _Aba(falhas=[(True, _erro(503))])
    ss = type('S', (), {'worksheet': lambda self, nome: aba})()
    saida = sheets.inserir_spsbd(None, {'id': '1494791683'}, 'transferencia', ss=ss)
    assert saida['ok'] and saida['ja_existia'] is False
    assert aba.envios == 1 and len(aba.linhas) == 1
