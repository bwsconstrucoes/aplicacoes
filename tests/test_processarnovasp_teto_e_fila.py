# -*- coding: utf-8 -*-
"""O PROCESSARNOVASP PARA DE SEGURAR AS LINHAS DE ATENDIMENTO DA WEB.

⚠️ POR QUE ESTES TESTES EXISTEM — 21/12/2026, o SEGUNDO aperto do mesmo dia:

De manhã foi o botão do Pipefy; de tarde, às 13h35, foi esta rota. O log mostrou
**CINCO das seis linhas de atendimento** presas em
`POST /api/processarnovasp/executar`, envelhecendo juntas: 613 → 778 s a mais
velha (13 minutos), 438 → 603 s a segunda, e assim por diante. O sistema não caiu
— o ponto e o diário continuaram respondendo pela SEXTA linha —, mas era uma
linha fazendo o trabalho de seis, sem margem nenhuma.

⚑ **A CAUSA QUE SÓ APARECEU LENDO O CÓDIGO: duas camadas de insistência
EMPILHADAS.** O `com_retry` daqui tenta 5 vezes; e cada chamada que ele faz ao
Google já insiste 6 vezes por dentro, no patch do gspread. As duas se
multiplicam: **até 30 tentativas para UMA leitura**, com esperas de até 65 s nas
duas camadas. Minutos por leitura, e são várias leituras por SP.

E mais duas coisas que pioravam:

- a rota **não recusava chamada repetida** (o botão ganhou isso em 13/11/2026);
  desistência do Make vira SP rodando duas vezes, cada cópia numa linha;
- cinco SPs chegando juntas liam as **mesmas abas inteiras cinco vezes**, na
  mesma conta do Google — caminho curto para estourar a cota por minuto e cair
  justamente nas esperas de 30 e 65 s.
"""
from __future__ import annotations

import threading
import time

import pytest
from flask import Flask

from app.apps.processarnovasp import core, lookups, retry, routes


# ---------------------------------------------------------------------------
# O TETO DE TEMPO
# ---------------------------------------------------------------------------
def test_a_rota_inteira_roda_debaixo_de_um_teto_de_tempo(monkeypatch):
    """Sem teto, UMA SP lenta vira o sistema inteiro na fila — foi o que
    aconteceu às 13h35 de 21/12/2026."""
    visto = {}

    def _etapas_falsas(payload):
        visto["sobra"] = retry._sobra_do_prazo()
        return {"secoes": {}}

    monkeypatch.setattr(core, "_executar_com_prazo", _etapas_falsas)
    monkeypatch.setattr(core, "PRAZO_TOTAL_S", 123)

    core.executar({"id": "1494977757"})

    assert visto["sobra"] is not None, "a rota rodou SEM teto de tempo nenhum"
    assert 100 < visto["sobra"] <= 123, visto["sobra"]


def test_a_insistencia_desiste_quando_o_prazo_nao_cabe(monkeypatch):
    """⚠️ O CONSERTO DAS DUAS CAMADAS: não adianta pôr teto só na de fora. Esta
    camada também precisa olhar o relógio antes de dormir."""
    dormiu = []
    monkeypatch.setattr(retry.time, "sleep", lambda s: dormiu.append(s))

    tentativas = {"n": 0}

    def _sempre_503():
        tentativas["n"] += 1
        raise RuntimeError("[503] service unavailable")

    with retry.prazo_do_google(0.05):
        with pytest.raises(RuntimeError):
            retry.com_retry(_sempre_503, descricao="leitura de teste")

    assert tentativas["n"] == 1, f"insistiu {tentativas['n']}x com o prazo estourado"
    assert dormiu == [], f"dormiu {dormiu} com o prazo estourado"


def test_sem_prazo_a_insistencia_continua_como_sempre(monkeypatch):
    """⚠️ O prazo é OPCIONAL: fora de um pedido da web, insistir é o certo. Se
    este teste quebrar, o prazo vazou para quem não pediu."""
    dormiu = []
    monkeypatch.setattr(retry.time, "sleep", lambda s: dormiu.append(s))

    tentativas = {"n": 0}

    def _sempre_503():
        tentativas["n"] += 1
        raise RuntimeError("[503] service unavailable")

    with pytest.raises(RuntimeError):
        retry.com_retry(_sempre_503, descricao="leitura de teste")

    assert tentativas["n"] == retry.MAX_TENTATIVAS
    assert len(dormiu) == retry.MAX_TENTATIVAS - 1, dormiu


# ---------------------------------------------------------------------------
# CHAMADA REPETIDA DA MESMA SP
# ---------------------------------------------------------------------------
def _app_de_teste() -> Flask:
    app = Flask(__name__)
    app.register_blueprint(routes.bp, url_prefix="/api/processarnovasp")
    return app


def test_a_mesma_sp_duas_vezes_e_recusada_em_vez_de_tomar_outra_linha(monkeypatch):
    """Cada SP aqui pode levar minutos. Se o Make desistir e mandar de novo, a
    segunda cópia tomaria mais uma LINHA DE ATENDIMENTO para fazer o mesmo
    trabalho — e ainda arriscaria gravar duas vezes no Omie."""
    segurando = threading.Event()
    pode_soltar = threading.Event()

    def _demorada(payload):
        segurando.set()
        pode_soltar.wait(timeout=5)
        return {"secoes": {}}

    monkeypatch.setattr(routes, "executar", _demorada)
    app = _app_de_teste()
    corpo = {"id": "1494977757"}

    primeira = {}

    def _primeira():
        with app.test_client() as c:
            r = c.post("/api/processarnovasp/executar", json=corpo)
            primeira["status"] = r.status_code

    t = threading.Thread(target=_primeira, daemon=True)
    t.start()
    assert segurando.wait(timeout=5), "a primeira chamada nem começou"

    with app.test_client() as c:
        r = c.post("/api/processarnovasp/executar", json=corpo)
    assert r.status_code == 409, r.status_code
    dados = r.get_json()
    assert dados["em_andamento"] is True
    assert "já está sendo processada" in dados["erro"], dados["erro"]

    pode_soltar.set()
    t.join(timeout=5)
    assert primeira["status"] == 200


def test_sp_diferente_nao_e_recusada(monkeypatch):
    """A proteção é por SP, não por rota: duas SPs diferentes podem andar juntas."""
    monkeypatch.setattr(routes, "executar", lambda payload: {"secoes": {}})
    app = _app_de_teste()

    with app.test_client() as c:
        a = c.post("/api/processarnovasp/executar", json={"id": "111"})
        b = c.post("/api/processarnovasp/executar", json={"id": "222"})

    assert (a.status_code, b.status_code) == (200, 200)


def test_a_sp_sai_da_lista_mesmo_quando_da_erro(monkeypatch):
    """⚠️ Senão, uma SP que falhou ficaria recusada para sempre — trocaríamos
    uma fila de 13 minutos por um bloqueio eterno."""
    def _explode(payload):
        raise RuntimeError("o Google caiu")

    monkeypatch.setattr(routes, "executar", _explode)
    app = _app_de_teste()

    with app.test_client() as c:
        r1 = c.post("/api/processarnovasp/executar", json={"id": "333"})
        assert r1.status_code == 500
        r2 = c.post("/api/processarnovasp/executar", json={"id": "333"})

    assert r2.status_code == 500, "a SP ficou presa na lista de 'em andamento'"


# ---------------------------------------------------------------------------
# A MESMA ABA LIDA UMA VEZ, NÃO CINCO
# ---------------------------------------------------------------------------
class _GoogleContado:
    """Conta as leituras de aba inteira e demora um pouco em cada uma."""

    def __init__(self, demora: float = 0.0):
        self.leituras = 0
        self.demora = demora
        self._trava = threading.Lock()

    def open_by_key(self, chave):
        return self

    def worksheet(self, nome):
        return self

    def get_all_values(self):
        with self._trava:
            self.leituras += 1
        time.sleep(self.demora)
        return [["Data", "Codigo", "SP"], ["x", "34191", "1494977757"]]


def test_sps_que_chegam_juntas_leem_a_aba_UMA_vez(monkeypatch):
    """⚠️ A conta que apertou o sistema: cinco SPs juntas = as mesmas abas
    inteiras lidas cinco vezes, na mesma conta do Google."""
    lookups.invalidar_cache()
    gc = _GoogleContado(demora=0.3)

    def _uma(_):
        lookups._carregar_tabela(gc, "spsdda")

    fios = [threading.Thread(target=_uma, args=(i,)) for i in range(5)]
    for f in fios:
        f.start()
    for f in fios:
        f.join(timeout=10)

    assert gc.leituras == 1, f"leu a mesma aba {gc.leituras} vezes"
    lookups.invalidar_cache()


def test_quem_cansa_de_esperar_le_por_conta_propria(monkeypatch):
    """⚑ A espera TEM PRAZO de propósito: tranca sem prazo em volta de leitura do
    Google é o defeito que travou o botão do Pipefy de manhã. Estourado o prazo,
    volta a ser o que era antes — nunca pior."""
    lookups.invalidar_cache()
    monkeypatch.setattr(lookups, "ESPERA_PELA_CARGA_S", 0.05)
    gc = _GoogleContado()

    lock = lookups._lock_da_tabela("spsdda")
    lock.acquire()  # finge que outra SP está lendo e não solta
    try:
        comeco = time.monotonic()
        mapa = lookups._carregar_tabela(gc, "spsdda")
        gasto = time.monotonic() - comeco
    finally:
        lock.release()
        lookups.invalidar_cache()

    assert mapa, "não leu nada"
    assert gc.leituras == 1, "não leu por conta própria"
    assert gasto < 2, f"ficou {gasto:.1f} s preso esperando"
