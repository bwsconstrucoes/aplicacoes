# -*- coding: utf-8 -*-
"""22/12/2026 — "Robô por pasta do Dropbox": o destino de grupo genérico que o
dono liga pela tela (`mensageria/ponte/robo_pasta.py`). Nada aqui encosta no
Dropbox: a pasta é um dicionário."""
from __future__ import annotations

import datetime as dt
import json

import pytest

from app.apps.mensageria.ponte import armazem, carteiro, robo_pasta as rp

PASTA = "/MARCELO/MARCELO/Python/Robo_Ticket"
ROTA = {"id": 7, "numero_id": 1, "grupo": "1203-group", "grupo_nome": "Robô Ticket", "url": f"dropbox:{PASTA}",
        "token": "", "citar": False, "ativo": True}


def _msg(texto="status", **kw):
    base = {"mensagem_id": "M1", "conversa": "1203-group", "eh_grupo": True, "remetente": "5585999990000",
            "remetente_nome": "Ana", "de_mim": False, "tipo": "texto", "texto": texto, "_evento": "EV",
            "momento": dt.datetime(2026, 12, 22, 10, 15)}
    base.update(kw)
    return base


class _Grupo:
    def __init__(self, arquivo=b"%PDF-1.4"):
        self.respostas, self.imagens, self.arquivo = [], [], arquivo

    def responder(self, ev, texto, citar=False):
        self.respostas.append(texto)

    def enviar_imagem(self, destino, dados, legenda=""):
        self.imagens.append((destino, dados, legenda))

    def baixar(self, ev):
        return self.arquivo


@pytest.fixture
def pasta():
    """A pasta do robô de mentira; `responder` diz o que o robô deixa em resultados/."""
    arquivos: dict[str, bytes] = {}
    estado = {"responder": {"mensagens": ["✅ feito"]}}

    def subir(conteudo, caminho):
        arquivos[caminho] = conteudo
        if "/fila/" in caminho and estado["responder"] is not None:
            nome = caminho.rsplit("/", 1)[1]
            arquivos[f"{PASTA}/resultados/{nome}"] = json.dumps(estado["responder"]).encode()

    return arquivos, estado, subir


def _rodar(grupo, msg, pasta, anotacoes, **kw):
    arquivos, _, subir = pasta
    rp.processar(grupo, ROTA, msg, carteiro.o_que_levar(msg), lambda i, t: anotacoes.append(t),
                 subir=subir, ler=arquivos.get, dormir=lambda s: None, **kw)


# ---------------------------------------------------------------------------
# A pasta e o destino
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("bruto, esperado", [
    ("/MARCELO/Python/Robo_Ticket", "/MARCELO/Python/Robo_Ticket"),
    ("MARCELO/Python/Robo_Ticket/", "/MARCELO/Python/Robo_Ticket"),
    ("dropbox:/MARCELO//Python/Robo_Ticket", "/MARCELO/Python/Robo_Ticket"),
    (r"C:\Users\Marcelo\Dropbox\MARCELO\Python\Robo_Ticket", "/MARCELO/Python/Robo_Ticket"),
])
def test_a_pasta_nas_formas_que_se_cola(bruto, esperado):
    assert rp.normalizar_pasta(bruto) == esperado


@pytest.mark.parametrize("bruto", ["", "/", "/MARCELO/../segredos"])
def test_pasta_que_nao_serve_e_recusada(bruto):
    with pytest.raises(ValueError, match="pasta do robô"):
        rp.normalizar_pasta(bruto)


def test_o_cadastro_do_grupo_aceita_o_destino_de_pasta():
    assert armazem._url_https(r"dropbox:C:\Users\M\Dropbox\MARCELO\Robo_Ticket\\") == "dropbox:/MARCELO/Robo_Ticket"
    assert armazem._url_https("https://hook.make.com/abc") == "https://hook.make.com/abc"
    with pytest.raises(ValueError):
        armazem._url_https("dropbox:/..")


# ---------------------------------------------------------------------------
# A mensagem vira pedido, e a resposta volta
# ---------------------------------------------------------------------------
def test_texto_do_grupo_vira_pedido_e_a_resposta_volta(pasta):
    arquivos, _, _ = pasta
    grupo, anot = _Grupo(), []
    _rodar(grupo, _msg("aprovar OS 123"), pasta, anot)

    pedidos = [k for k in arquivos if "/fila/" in k]
    assert len(pedidos) == 1 and pedidos[0].startswith(f"{PASTA}/fila/wpp_")
    corpo = json.loads(arquivos[pedidos[0]])
    assert (corpo["tipo"], corpo["texto"], corpo["remetente"], corpo["grupo_nome"]) == \
        ("mensagem", "aprovar OS 123", "Ana", "Robô Ticket")
    assert corpo["id"] == pedidos[0].rsplit("/", 1)[1][:-5]
    assert grupo.respostas == ["✅ feito"]


def test_pdf_do_grupo_vai_para_entrada_e_o_pedido_aponta_para_ele(pasta):
    arquivos, _, _ = pasta
    grupo = _Grupo(arquivo=b"%PDF-conteudo")
    _rodar(grupo, _msg("", tipo="documento", mime="application/pdf", nome_arquivo="fatura.pdf"), pasta, [])
    pedido = json.loads(next(v for k, v in arquivos.items() if "/fila/" in k))
    assert pedido["tipo"] == "arquivo" and pedido["arquivo"].startswith("entrada/wpp_")
    assert arquivos[f"{PASTA}/{pedido['arquivo']}"] == b"%PDF-conteudo"
    assert pedido["nome_arquivo"] == "fatura.pdf"


def test_resposta_com_imagem_vai_como_imagem_com_legenda(pasta):
    arquivos, estado, _ = pasta
    estado["responder"] = {"mensagens": ["Tela do GoodManager", "e mais isto"], "imagens": ["prints/t.png"]}
    arquivos[f"{PASTA}/prints/t.png"] = b"PNG"
    grupo = _Grupo()
    _rodar(grupo, _msg("print"), pasta, [])
    assert grupo.imagens == [("1203-group", b"PNG", "Tela do GoodManager")]
    assert grupo.respostas == ["e mais isto"]


@pytest.mark.parametrize("resposta, esperado", [
    ({"resposta": "um só"}, ["um só"]),
    ({"texto": "outro"}, ["outro"]),
    ({"mensagens": []}, []),
])
def test_formas_de_responder(pasta, resposta, esperado):
    _, estado, _ = pasta
    estado["responder"] = resposta
    grupo = _Grupo()
    _rodar(grupo, _msg(), pasta, [])
    assert grupo.respostas == esperado


def test_robo_que_nao_responde_recebe_aviso_e_a_espera_acaba(pasta):
    _, estado, _ = pasta
    estado["responder"] = None
    grupo, anot = _Grupo(), []
    _rodar(grupo, _msg(), pasta, anot, espera_s=60)
    assert grupo.respostas and grupo.respostas[0].startswith("⏳ O robô ainda não respondeu")
    assert any("sem resposta" in a for a in anot)


def test_aviso_do_proprio_robo_no_grupo_nao_vira_pedido(pasta):
    arquivos, _, _ = pasta
    _rodar(_Grupo(), _msg("🤖 Robô Ticket: terminei a fatura"), pasta, [])
    assert not [k for k in arquivos if "/fila/" in k]


def test_dropbox_fora_do_ar_avisa_o_grupo_e_nao_derruba(pasta):
    def falha(conteudo, caminho):
        raise RuntimeError("sem rede")
    grupo, anot = _Grupo(), []
    rp.processar(grupo, ROTA, _msg(), "texto", lambda i, t: anot.append(t), subir=falha,
                 ler=lambda c: None, dormir=lambda s: None)
    assert "Não consegui entregar ao robô" in grupo.respostas[0]
    assert "falhou ao gravar" in anot[0]


def test_o_carteiro_desvia_o_grupo_de_pasta(monkeypatch):
    chamadas = []
    monkeypatch.setattr(rp, "processar", lambda conexao, rota, msg, tipo, anotar: chamadas.append(tipo))
    carteiro.processar(_Grupo(), ROTA, _msg(), lambda i, t: None)
    assert chamadas == ["texto"]


# ---------------------------------------------------------------------------
# O botão "testar"
# ---------------------------------------------------------------------------
def test_testar_diz_o_que_falta_na_pasta():
    existe = {PASTA: True, f"{PASTA}/fila": True}
    assert "ok" in rp.testar(ROTA, existe=lambda c: existe.get(c, False), ler=lambda c: None)[1]
    msgs, resumo = rp.testar(ROTA, existe=lambda c: existe.get(c, False),
                             ler=lambda c: json.dumps({"resumo": "livre"}).encode())
    assert msgs == ["Estado do robô: livre"] and "estado do robô" in resumo
    assert "não tem a subpasta fila" in rp.testar(ROTA, existe=lambda c: c == PASTA, ler=lambda c: None)[1]
    assert "não existe" in rp.testar(ROTA, existe=lambda c: False, ler=lambda c: None)[1]
