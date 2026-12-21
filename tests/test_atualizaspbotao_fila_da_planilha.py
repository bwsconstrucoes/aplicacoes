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
