# -*- coding: utf-8 -*-
"""20/12/2026 — o grupo do WhatsApp que comanda o Robô Bradesco v3
(`mensageria/ponte/robo_bradesco.py`). Nada aqui encosta no Dropbox nem no
banco: a pasta do robô é um dicionário."""
from __future__ import annotations

import datetime as dt
import json

import pytest

from app.apps.analisesps import agendar_banco
from app.apps.mensageria.ponte import armazem, carteiro, robo_bradesco as rb

ROTA = {"id": 9, "numero_id": 1, "grupo": "1203-group", "grupo_nome": "Robô", "url": carteiro.DESTINO_ROBO,
        "token": "", "citar": False, "ativo": True}
PASTA = "/MARCELO/MARCELO/Python/BWS/Bradesco_Pgt_VM"
FUSO = dt.timezone(dt.timedelta(hours=-3))


def _msg(texto, **kw):
    base = {"mensagem_id": "M1", "conversa": "1203-group", "eh_grupo": True, "remetente": "5585999990000",
            "remetente_nome": "Ana", "de_mim": False, "tipo": "texto", "texto": texto, "_evento": "EV"}
    base.update(kw)
    return base


class _Grupo:
    def __init__(self):
        self.respostas, self.imagens = [], []

    def responder(self, ev, texto, citar=False):
        self.respostas.append(texto)

    def enviar_imagem(self, destino, dados, legenda=""):
        self.imagens.append((destino, dados, legenda))


@pytest.fixture
def dropbox(monkeypatch):
    """A pasta do robô de mentira. O robô "responde" o pedido assim que ele chega."""
    arquivos: dict[str, bytes] = {}
    respostas: dict[str, dict] = {}

    def subir(conteudo, caminho):
        arquivos[caminho] = conteudo
        nome = caminho.rsplit("/", 1)[1][:-5]
        tipo = json.loads(conteudo)["tipo"]
        if tipo in respostas:
            arquivos[f"{PASTA}/resultados/{nome}.json"] = json.dumps(respostas[tipo]).encode()

    monkeypatch.setattr(rb, "pasta_do_robo", lambda: PASTA)
    monkeypatch.setattr(rb, "_subir", subir)
    monkeypatch.setattr(rb, "_ler", lambda caminho: arquivos.get(caminho))
    monkeypatch.setattr(rb, "INTERVALO_DA_CONSULTA_S", 1)
    rb._pendentes.clear()
    return arquivos, respostas


def _rodar(cx, texto, anotado=None, **kw):
    carteiro.processar(cx, ROTA, _msg(texto, **kw), lambda c, r: (anotado if anotado is not None else []).append(r))


# ---------------------------------------------------------------------------
# Entender o texto
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("texto, esperado", [
    ("status", ("status", [])),
    ("Robô, print", ("print", [])),
    ("/Pausar", ("pausar", [])),
    ("parar", ("pausar", [])),                                  # parar de vez não existe: vira pausa
    ("Situação", ("status", [])),
    ("agendar 1482934787, 1482934790 1482934787", ("agendar", ["1482934787", "1482934790"])),
    ("SIM 1482934787", ("sim", ["1482934787"])),
    ("bom dia pessoal", (None, [])),
    ("status da obra de Russas está atrasado", (None, [])),     # conversa, não comando
    ("", (None, [])),
])
def test_entender(texto, esperado):
    assert rb.entender(texto) == esperado


def test_o_destino_do_robo_e_aceito_na_tela():
    assert armazem._url_https(carteiro.DESTINO_ROBO) == carteiro.DESTINO_ROBO


# ---------------------------------------------------------------------------
# Comandos simples: o pedido vai para fila/, o resultado volta no grupo
# ---------------------------------------------------------------------------
def test_conversa_do_grupo_nao_gera_pedido(dropbox):
    arquivos, _ = dropbox
    cx = _Grupo()
    _rodar(cx, "alguém viu o boleto da Enel?")
    _rodar(cx, "status", tipo="imagem")                         # arquivo no grupo do robô: ignorado
    assert cx.respostas == [] and arquivos == {}


def test_pausar_grava_o_pedido_e_responde_o_resultado(dropbox):
    arquivos, respostas = dropbox
    respostas["pausar"] = {"status": "ok", "pedidos_esperando": 2}
    cx, anotado = _Grupo(), []
    _rodar(cx, "pausar", anotado)
    [pedido] = [k for k in arquivos if "/fila/" in k]
    assert pedido.startswith(f"{PASTA}/fila/pausar_")
    corpo = json.loads(arquivos[pedido])
    assert corpo == {"tipo": "pausar", "origem": "whatsapp", "solicitante": "Ana (WhatsApp)"}
    assert "enviado ao robô" in cx.respostas[0]
    assert cx.respostas[1].startswith("⏸ Robô PAUSADO") and "2 pedido(s)" in cx.respostas[1]
    assert anotado[-1] == "pausar: ok"


def test_print_volta_como_imagem(dropbox):
    arquivos, respostas = dropbox
    respostas["print"] = {"status": "ok", "estado_banco": "home", "print": "prints\\pedido_1.png"}
    arquivos[f"{PASTA}/prints/pedido_1.png"] = b"PNG"
    cx = _Grupo()
    _rodar(cx, "print")
    [(destino, dados, legenda)] = cx.imagens
    assert destino == "1203-group" and dados == b"PNG" and "home" in legenda


def test_robo_que_nao_responde_nao_prende_a_linha(dropbox, monkeypatch):
    monkeypatch.setattr(rb, "ESPERA_CURTA_S", 3)
    cx = _Grupo()
    _rodar(cx, "reiniciar")
    assert cx.respostas[-1].startswith("⏳ O robô ainda não respondeu")


def test_status_le_o_arquivo_sem_mandar_pedido(dropbox, monkeypatch):
    arquivos, _ = dropbox
    agora = dt.datetime(2026, 12, 20, 16, 0, tzinfo=FUSO)
    monkeypatch.setattr("app.apps.analisesps.horario.agora", lambda: agora)
    arquivos[f"{PASTA}/estado/status.json"] = json.dumps({
        "estado": "aguardando", "pausado": True, "pedidos_na_fila": 1,
        "ultimo_batimento": "2026-12-20T15:30:00",
        "ultimo_pedido": {"nome": "agendar_x", "status": "ok", "fim": "2026-12-20T15:20:11"}}).encode()
    cx = _Grupo()
    _rodar(cx, "status")
    texto = cx.respostas[0]
    assert "PAUSADO" in texto and "Na fila: 1" in texto and "agendar_x → ok (15:20)" in texto
    assert "Sem sinal há 30 min" in texto
    assert not [k for k in arquivos if "/fila/" in k]


# ---------------------------------------------------------------------------
# Agendar: só com "SIM", e pelas mesmas travas do botão
# ---------------------------------------------------------------------------
def _sps(monkeypatch, chamado):
    sps = {"111111": {"id": "111111", "credor": "ENEL", "valor": "R$ 10,00"},
           "222222": {"id": "222222", "credor": "X", "valor": "R$ 5,00"}}
    monkeypatch.setattr(agendar_banco, "_ler_sps", lambda ids: {i: sps[i] for i in ids if i in sps})
    monkeypatch.setattr(agendar_banco, "pagamento",
                        lambda sp: ({"id": sp["id"]}, []) if sp["id"] == "111111" else (None, ["sem validação"]))

    def agendar(ids, quem, perfil=""):
        chamado.append((ids, quem, perfil))
        return {"ok": True, "enviadas": ids, "presas": [], "pedido": "agendar_20261220_160000_ana"}
    monkeypatch.setattr(agendar_banco, "agendar", agendar)


def test_agendar_so_mostra_e_pede_sim(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    cx = _Grupo()
    _rodar(cx, "agendar 111111 222222 333333")
    texto = cx.respostas[0]
    assert "111111 · ENEL · R$ 10,00" in texto
    assert "222222 — sem validação" in texto and "333333 — não existe na base" in texto
    assert "*SIM 111111*" in texto
    assert chamado == []                                          # nada foi ao robô


def test_sim_manda_e_o_resultado_volta(dropbox, monkeypatch):
    arquivos, _ = dropbox
    chamado = []
    _sps(monkeypatch, chamado)
    arquivos[f"{PASTA}/resultados/agendar_20261220_160000_ana.json"] = json.dumps({
        "status": "ok", "pedido": "agendar_20261220_160000_ana", "resumo": {"total_agendado": "R$ 10,00"},
        "itens": [{"id": "111111", "status": "agendado"}]}).encode()
    cx = _Grupo()
    _rodar(cx, "agendar 111111")
    _rodar(cx, "sim 111111", remetente_nome="Bia")                # qualquer um do grupo confirma
    assert chamado == [(["111111"], "Bia (WhatsApp)", "WhatsApp")]
    assert "Agendando" in cx.respostas[1]
    assert "✅ 111111 · agendado" in cx.respostas[2] and "R$ 10,00" in cx.respostas[2]


def test_sim_sem_agendar_antes_ou_com_outros_numeros_nao_manda(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    cx = _Grupo()
    _rodar(cx, "sim 111111")
    _rodar(cx, "agendar 111111")
    _rodar(cx, "sim 999999")
    assert chamado == [] and "Não há agendamento esperando" in cx.respostas[-1]


def test_confirmacao_vencida_nao_vale(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    relogio = iter([1000.0, 1000.0 + rb.CONFIRMACAO_VALE_S + 1])
    cx = _Grupo()
    for texto in ("agendar 111111", "sim 111111"):
        rb.processar(cx, ROTA, _msg(texto), lambda c, r: None, relogio=lambda: next(relogio))
    assert chamado == []


def test_confirmacao_e_por_grupo(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    cx = _Grupo()
    _rodar(cx, "agendar 111111")
    carteiro.processar(cx, {**ROTA, "grupo": "9999-group"}, _msg("sim 111111"), lambda c, r: None)
    assert chamado == []


def test_falha_vira_resposta_e_nao_derruba(dropbox, monkeypatch):
    def quebra(*a):
        raise RuntimeError("Dropbox fora")
    monkeypatch.setattr(rb, "_subir", quebra)
    cx, anotado = _Grupo(), []
    _rodar(cx, "login", anotado)
    assert cx.respostas[-1].startswith("❌ Não consegui: Dropbox fora") and "falhou" in anotado[-1]


def test_testar_mostra_o_status_sem_postar(dropbox, monkeypatch):
    arquivos, _ = dropbox
    arquivos[f"{PASTA}/estado/status.json"] = json.dumps({"estado": "aguardando"}).encode()
    msgs, resumo = carteiro.testar(ROTA)
    assert resumo.startswith("ok") and "Estado: aguardando" in msgs[0]


def test_o_grupo_da_baixa_tambem_comanda_o_robo(dropbox):
    """20/12/2026: os comandos ficam no grupo "Comprovantes Baixa", que já é da baixa."""
    arquivos, respostas = dropbox
    respostas["pausar"] = {"status": "ok"}
    cx = _Grupo()
    rota = {**ROTA, "url": carteiro.DESTINO_BAIXA}
    carteiro.processar(cx, rota, _msg("ok, baixado"), lambda c, r: None)
    assert cx.respostas == [] and arquivos == {}               # conversa: silêncio
    carteiro.processar(cx, rota, _msg("pausar"), lambda c, r: None)
    assert any("/fila/pausar_" in k for k in arquivos)
    assert cx.respostas[-1].startswith("⏸ Robô PAUSADO")
