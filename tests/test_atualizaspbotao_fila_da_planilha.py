"""A FILA DA PLANILHA DE CÁLCULO DO BOTÃO DO PIPEFY TEM PRAZO.

⚠️ POR QUE ESTES TESTES EXISTEM — travamento de 21/12/2026, e ele parou a
empresa inteira por uns 20 minutos:

O Google respondeu `503 serviço indisponível`. Cada leitura de planilha insiste
seis vezes, esperando até 65 s entre elas, e achar uma vaga livre custa CINCO
leituras — tudo isso **com a tranca da fila na mão**. Uma SP ficou 19 min e 20 s
ali dentro. As outras empilharam atrás, cada uma segurando uma LINHA DE
ATENDIMENTO da web, até as seis acabarem e o sistema inteiro parar. Só reiniciar
soltou.

⚑ E o conserto já estava ESCRITO e DESLIGADO: `LOCK_WAIT_S = 30` existia no
arquivo desde sempre, e a tranca era pedida sem prazo nenhum. Alguém teve a
ideia certa e não terminou — e um prazo que não é pedido não protege ninguém.

O que o prazo faz e o que NÃO faz: ele não acelera quem segura a tranca. Ele
impede que a demora de UMA SP vire a parada de TODAS.
"""
from __future__ import annotations

import re
import threading
import time
from pathlib import Path

import pytest

from app.apps.atualizaspbotao import parametros_omie as po


class _AbaFalsa:
    """Nunca deve ser tocada nestes testes: a desistência acontece ANTES."""

    def row_values(self, row):  # pragma: no cover - não deve ser chamado
        raise AssertionError("não era para chegar a ler a planilha")

    def get(self, intervalo):  # pragma: no cover - não deve ser chamado
        raise AssertionError("não era para chegar a ler a planilha")


class _PlanilhaFalsa:
    def worksheet(self, nome):
        return _AbaFalsa()


class _GoogleFalso:
    def open_by_key(self, chave):
        return _PlanilhaFalsa()


def _payload_minimo() -> dict:
    """Todos os campos OmieApiA..OmieApiV, que a validação exige."""
    return {"id": "1493548323",
            **{f"OmieApi{chr(ord('A') + i)}": "x" for i in range(22)}}


def test_sp_desiste_da_fila_em_vez_de_segurar_a_linha_de_atendimento(monkeypatch):
    """Com a tranca na mão de outra SP, esta desiste no prazo e DIZ o motivo —
    em vez de ficar pendurada segurando uma linha de atendimento da web."""
    monkeypatch.setattr(po, "LOCK_WAIT_S", 0.3)

    po._SLOT_LOCK.acquire()
    try:
        comeco = time.monotonic()
        with pytest.raises(RuntimeError) as erro:
            po.secao_parametros_omie(_payload_minimo(), _GoogleFalso())
        gasto = time.monotonic() - comeco
    finally:
        po._SLOT_LOCK.release()

    recado = str(erro.value)
    assert "NÃO foi processada" in recado, recado
    assert "mande de novo" in recado, recado
    # desistiu perto do prazo, não ficou pendurada
    assert gasto < 3, f"demorou {gasto:.1f} s para desistir"


def test_a_tranca_e_devolvida_mesmo_quando_a_sp_desiste(monkeypatch):
    """⚠️ Desistir não pode deixar a fila trancada para sempre: seria trocar um
    travamento de 20 minutos por um travamento eterno."""
    monkeypatch.setattr(po, "LOCK_WAIT_S", 0.2)

    po._SLOT_LOCK.acquire()
    try:
        with pytest.raises(RuntimeError):
            po.secao_parametros_omie(_payload_minimo(), _GoogleFalso())
    finally:
        po._SLOT_LOCK.release()

    assert po._SLOT_LOCK.acquire(timeout=1), "a fila ficou trancada"
    po._SLOT_LOCK.release()


def test_quem_pega_a_tranca_livre_nao_espera(monkeypatch):
    """Fila vazia não cobra pedágio: a SP entra direto."""
    monkeypatch.setattr(po, "LOCK_WAIT_S", 5)
    chegou = threading.Event()

    def _reservar_fingindo_vazio(sh):
        chegou.set()
        return None  # "nenhum slot disponível" — para o teste não tocar o Google
    monkeypatch.setattr(po, "_reservar_slot", _reservar_fingindo_vazio)

    with pytest.raises(RuntimeError, match="slot"):
        po.secao_parametros_omie(_payload_minimo(), _GoogleFalso())
    assert chegou.is_set()
    assert po._SLOT_LOCK.acquire(timeout=1), "a fila ficou trancada"
    po._SLOT_LOCK.release()


# ---------------------------------------------------------------------------
# O NÚMERO DE LINHAS DE ATENDIMENTO
# ---------------------------------------------------------------------------
def test_o_alarme_de_lentidao_conhece_o_numero_certo_de_linhas():
    """⚠️ ESTE É O TESTE QUE FALTAVA, e a falta dele custou caro.

    As linhas de atendimento subiram de 4 para 6 em 30/11/2026, e o alarme de
    lentidão continuou achando que eram 4 até 21/12. Resultado: ele disparava
    na QUARTA linha (com duas ainda livres) e escrevia "AS 4 LINHAS OCUPADAS"
    listando SEIS pedidos — levando a conclusão errada na investigação do
    travamento.

    Número que mora em dois lugares separa-se sozinho. Quem avisa agora é este
    teste, não a próxima emergência.
    """
    from app import lentidao

    procfile = Path(__file__).resolve().parents[1] / "Procfile"
    achado = re.search(r"--threads\s+(\d+)", procfile.read_text(encoding="utf-8"))
    assert achado, "não achei --threads no Procfile"
    assert lentidao.LINHAS == int(achado.group(1)), (
        f"o Procfile diz --threads {achado.group(1)} e o alarme acha que são "
        f"{lentidao.LINHAS}. Mudou um, muda o outro.")


# ---------------------------------------------------------------------------
# UMA LEITURA EM VEZ DE CINCO
# ---------------------------------------------------------------------------
class _AbaContadora:
    """Conta quantas idas ao Google a procura de vaga custou."""

    def __init__(self, faixa):
        self.faixa = faixa
        self.leituras = 0
        self.intervalo = None

    def get(self, intervalo):
        self.leituras += 1
        self.intervalo = intervalo
        return self.faixa

    def row_values(self, row):  # pragma: no cover - o caminho antigo, caro
        raise AssertionError("voltou a ler uma linha por vez (cinco idas ao Google)")


def _faixa_vazia() -> list:
    """Como o Sheets responde uma faixa toda vazia: ele corta o fim."""
    return []


def _faixa_com_a_primeira_ocupada() -> list:
    """Vaga da linha 4 ocupada; a faixa começa na linha 4, então é o índice 0."""
    linhas = [[] for _ in range(25)]
    linhas[0] = ["1493548323"] + [""] * 21
    return linhas


def test_procurar_vaga_custa_UMA_ida_ao_google_e_nao_cinco():
    """⚠️ A conta que levou ao travamento de 21/12/2026: achar vaga custava
    CINCO leituras, e cada leitura insiste seis vezes dormindo até 65 s quando o
    Google responde erro. As cinco linhas cabem numa faixa só."""
    aba = _AbaContadora(_faixa_vazia())

    slot = po._reservar_slot(aba)

    assert aba.leituras == 1, f"custou {aba.leituras} idas ao Google"
    assert aba.intervalo == "A4:V28", aba.intervalo
    assert slot == 3, "a primeira vaga livre é a linha 4, resultado na 3"


def test_vaga_ocupada_e_pulada_sem_ida_extra_ao_google():
    aba = _AbaContadora(_faixa_com_a_primeira_ocupada())

    slot = po._reservar_slot(aba)

    assert aba.leituras == 1, f"custou {aba.leituras} idas ao Google"
    assert slot == 9, "deveria ter pulado para a vaga da linha 10"


def test_faixa_cortada_pelo_sheets_conta_como_vaga_livre():
    """O Sheets corta linhas e células vazias do FIM da faixa. O que não voltou
    está vazio — ler isso como 'ocupado' faria o botão recusar SP à toa."""
    linhas = [["x"] * 22]  # só a linha 4 voltou, e está ocupada
    aba = _AbaContadora(linhas)

    assert po._reservar_slot(aba) == 9


# ---------------------------------------------------------------------------
# O PRAZO DAS RE-TENTATIVAS DO GOOGLE
# ---------------------------------------------------------------------------
def _erro_do_google(status: int):
    """Um APIError de verdade, como o gspread levanta."""
    import json as _json
    import requests
    from gspread.exceptions import APIError

    resp = requests.models.Response()
    resp.status_code = status
    resp._content = _json.dumps(
        {"error": {"code": status, "message": "serviço indisponível",
                   "status": "UNAVAILABLE"}}).encode("utf-8")
    return APIError(resp)


@pytest.fixture
def google_sempre_fora_do_ar(monkeypatch):
    """Reinstala a camada de re-tentativas por cima de um Google que só dá 503.

    Devolve (chamar, contador): `chamar()` passa pela MESMA função que roda em
    produção, não por uma cópia.
    """
    from gspread.http_client import HTTPClient
    from app.apps.emissaonf import gspread_retry as gr

    contador = {"chamadas": 0}

    def _sempre_503(self, *a, **k):
        contador["chamadas"] += 1
        raise _erro_do_google(503)

    monkeypatch.setattr(HTTPClient, "request", _sempre_503, raising=True)
    monkeypatch.setattr(HTTPClient, "_bws_retry", False, raising=False)
    gr.instalar()  # embrulha o falso; o monkeypatch desfaz no fim do teste

    def chamar():
        return HTTPClient.request(object())

    return chamar, contador, gr


def test_com_prazo_o_google_nao_e_esperado_dormindo(google_sempre_fora_do_ar):
    """⚠️ ESTE É O CONSERTO DE 21/12/2026 (rota 1).

    Sem prazo, uma chamada que dá 503 insiste seis vezes dormindo entre elas —
    dentro de um pedido da web, segurando uma linha de atendimento. Com prazo, a
    primeira tentativa acontece, a espera não, e o erro sobe na hora.
    """
    from gspread.exceptions import APIError
    chamar, contador, gr = google_sempre_fora_do_ar

    comeco = time.monotonic()
    with pytest.raises(APIError):
        with gr.prazo(0.05):
            chamar()
    gasto = time.monotonic() - comeco

    assert contador["chamadas"] == 1, "insistiu mesmo com o prazo estourado"
    assert gasto < 1, f"dormiu {gasto:.1f} s com o prazo estourado"


def test_sem_prazo_o_comportamento_antigo_continua_igual(
        google_sempre_fora_do_ar, monkeypatch):
    """⚠️ O prazo é OPCIONAL de propósito: trabalho de fundo (emissão de nota,
    baixa de comprovante) deve continuar insistindo. Se este teste quebrar, o
    prazo vazou para quem não pediu."""
    from gspread.exceptions import APIError
    chamar, contador, gr = google_sempre_fora_do_ar

    dormidas = []
    monkeypatch.setattr(time, "sleep", lambda s: dormidas.append(s))

    with pytest.raises(APIError):
        chamar()

    assert contador["chamadas"] == 6, "parou de insistir sem ninguém pedir prazo"
    assert dormidas, "deixou de esperar entre as tentativas"


# ---------------------------------------------------------------------------
# A VAGA É SEMPRE DEVOLVIDA, E O MOTIVO DE VERDADE SEMPRE APARECE
# ---------------------------------------------------------------------------
class _AbaQueFalhaAoGravar:
    def __init__(self, falhar_na_limpeza: bool = False):
        self.falhar_na_limpeza = falhar_na_limpeza
        self.limpou = []

    def get(self, intervalo):
        return []  # faixa vazia: a vaga da linha 4 está livre

    def update(self, *a, **k):
        raise _erro_do_google(503)

    def batch_clear(self, intervalos):
        self.limpou.append(intervalos)
        if self.falhar_na_limpeza:
            raise _erro_do_google(503)


def _google_com(aba):
    class _Planilha:
        def worksheet(self, nome):
            return aba

    class _Google:
        def open_by_key(self, chave):
            return _Planilha()

    return _Google()


def test_a_vaga_e_devolvida_quando_o_google_falha_no_meio():
    """Prazo que estoura não pode deixar a linha suja: ela some das vagas e o
    botão perde capacidade em silêncio."""
    aba = _AbaQueFalhaAoGravar()

    with pytest.raises(RuntimeError) as erro:
        po.secao_parametros_omie(_payload_minimo(), _google_com(aba))

    assert "NÃO foi processada" in str(erro.value), str(erro.value)
    assert aba.limpou == [["A4:AF4"]], aba.limpou


def test_falha_na_limpeza_nao_esconde_o_motivo_de_verdade():
    """⚠️ Se a limpeza falhar DEPOIS do erro real, quem apertou o botão precisa
    ler o erro real — não o erro da faxina."""
    aba = _AbaQueFalhaAoGravar(falhar_na_limpeza=True)

    with pytest.raises(RuntimeError) as erro:
        po.secao_parametros_omie(_payload_minimo(), _google_com(aba))

    assert "NÃO foi processada" in str(erro.value), str(erro.value)


# ---------------------------------------------------------------------------
# O TETO DO BOTÃO INTEIRO
# ---------------------------------------------------------------------------
def test_o_botao_inteiro_roda_debaixo_de_um_teto_de_tempo(monkeypatch):
    """⚠️ O prazo da planilha de cálculo protege SÓ aquela etapa. O boleto/DDA e
    a SPsBD também falam com o Google e também insistem seis vezes dormindo —
    sem teto no botão inteiro, o travamento de 21/12/2026 voltaria pelas outras
    etapas, com os mesmos 19 minutos."""
    from app.apps.atualizaspbotao import core
    from app.apps.emissaonf import gspread_retry as gr

    visto = {}

    def _etapas_falsas(payload, _medir):
        visto["sobra"] = gr._sobra()
        return {"secoes": {}}

    monkeypatch.setattr(core, "_executar", _etapas_falsas)
    monkeypatch.setattr(core, "PRAZO_TOTAL_S", 123)

    core.executar({"id": "1493548323"})

    assert visto["sobra"] is not None, "o botão rodou SEM teto de tempo nenhum"
    assert 100 < visto["sobra"] <= 123, visto["sobra"]


def test_a_etapa_da_planilha_aperta_o_teto_em_vez_de_afrouxar(monkeypatch):
    """Prazo dentro de prazo vale o mais APERTADO. Se a etapa afrouxasse o teto,
    bastaria uma etapa lenta para o botão inteiro perder a rede."""
    from app.apps.atualizaspbotao.utils import prazo_do_google
    from app.apps.emissaonf import gspread_retry as gr

    with prazo_do_google(180):
        with prazo_do_google(60):
            assert gr._sobra() <= 60
        assert gr._sobra() > 100, "o teto do botão sumiu depois da etapa"
