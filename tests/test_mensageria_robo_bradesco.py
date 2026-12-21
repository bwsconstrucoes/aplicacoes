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
        tipo = json.loads(conteudo).get("tipo")
        if tipo in respostas:
            arquivos[f"{PASTA}/resultados/{nome}.json"] = json.dumps(respostas[tipo]).encode()

    monkeypatch.setattr(rb, "pasta_do_robo", lambda: PASTA)
    monkeypatch.setattr(rb, "_subir", subir)
    monkeypatch.setattr(rb, "_ler", lambda caminho: arquivos.get(caminho))
    monkeypatch.setattr(rb, "INTERVALO_DA_CONSULTA_S", 1)
    monkeypatch.setattr(rb, "_Relogio", _RelogioParado)
    rb._lotes.clear()
    return arquivos, respostas


class _RelogioParado:
    """No lugar do threading.Timer: não dispara sozinho — o teste solta o lote."""
    criados: list = []

    def __init__(self, espera, funcao, args=()):
        self.espera, self.funcao, self.args, self.cancelado = espera, funcao, args, False
        _RelogioParado.criados.append(self)

    def start(self):
        pass

    def cancel(self):
        self.cancelado = True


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
    ("SIM 1482934787", (None, [])),                              # não existe mais: vira número solto
    ("bom dia pessoal", (None, [])),
    ("Agendar SP 1482934787 boleto 23793.38128 60000.000003 CNPJ 12.345.678/0001-90 R$ 55.080,00",
     ("agendar", ["1482934787"])),
    ("status da obra de Russas está atrasado", (None, [])),     # conversa, não comando
    ("desagendar 1493373894", ("desagendar", ["1493373894"])),
    ("liberar 1493373894", ("liberar", ["1493373894"])),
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
# Agendar: direto, sem "SIM" (decisão do dono, 20/12/2026 17h), pelas travas do botão
# ---------------------------------------------------------------------------
def _sps(monkeypatch, chamado, presas=("222222",)):
    sps = {"1111111111": {"id": "1111111111"}, "222222": {"id": "222222"}, "3333333333": {"id": "3333333333"}}
    monkeypatch.setattr(agendar_banco, "_ler_sps", lambda ids: {i: sps[i] for i in ids if i in sps})

    def agendar(ids, quem, perfil=""):
        chamado.append((list(ids), quem, perfil))
        foram = [i for i in ids if i not in presas]
        return {"ok": bool(foram), "enviadas": foram,
                "presas": [{"id": i, "motivos": ["sem validação"]} for i in ids if i in presas],
                "pedido": "agendar_20261220_160000_ana" if foram else None}
    monkeypatch.setattr(agendar_banco, "agendar", agendar)


@pytest.mark.parametrize("texto, esperado", [
    ("1493369154", ["1493369154"]),
    ("Agendar SP 1493369154 e 1493369155 por favor", ["1493369154", "1493369155"]),
    ("Fornecedor 12.345.678/0001-90 valor R$ 1.234,50 venc 20/12/2026", []),
    ("23793.38128 60000.000003 00000.000400 1 99990000012345", []),
    ("23793381286000000000300000000400199990000012345", []),
    ("bom dia", []),
])
def test_numeros_soltos(texto, esperado):
    assert rb.numeros_soltos(texto) == esperado


# A mensagem padrão de verdade, mandada pelo dono em 20/12/2026. Tem o telefone de quem
# pediu (11 algarismos) além do número da SP: só a linha "Nº da SP" vale.
MENSAGEM_PADRAO = """✅💵💵✅
Solicitação de Pagamento Validada

Nº da SP: 1493613471
Data da Solicitação: 19/12/2026 - Hora: 11:02
Data de Vencimento: 19/12/2026
Descrição da Despesa: PAGAMENTO REF 6 DIÁRIAS COMO VIGIA BA OBRA DE AREIAS
Valor: 720,00
Tipo de Despesa: Serviços de Terceiros (Pessoa Física ou Jurídica)
Centro de Custo: CREPEAREIAS
Credor: LAERTE GALDINO DA SILVA
CPF ou CNPJ do Credor: 067.626.854-47
Responsável pela Solicitação: FABIANE GONCALVES DOS SANTOS MAGNO - 81973316813
Forma de Pagamento: Pix"""


def test_mensagem_padrao_real_le_so_o_numero_da_sp():
    assert rb.entender(MENSAGEM_PADRAO) == (None, [])
    assert not rb.eh_do_robo(MENSAGEM_PADRAO)
    assert rb.numeros_soltos(MENSAGEM_PADRAO) == ["1493613471"]
    duas = MENSAGEM_PADRAO + "\n\n" + MENSAGEM_PADRAO.replace("1493613471", "1493613999")
    assert rb.numeros_soltos(duas) == ["1493613471", "1493613999"]


def test_agendar_manda_direto_sem_sim(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    monkeypatch.setattr(rb, "_ler", lambda c: pytest.fail("não fica esperando o resultado"))
    cx = _Grupo()
    _rodar(cx, "agendar 1111111111 222222 999999")
    assert cx.respostas == ["🚫 Não existe na base: 999999"]      # o resto vai para o lote
    rb.soltar_lote(ROTA["grupo"])
    assert chamado == [(["1111111111", "222222"], "Ana (WhatsApp)", "WhatsApp")]
    resposta = cx.respostas[-1]
    assert "Mandei ao robô 1 SP(s): 1111111111" in resposta and "222222 — sem validação" in resposta


def test_mensagem_padrao_encaminhada_agenda_so_as_sps_que_existem(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    cx = _Grupo()
    _rodar(cx, "Bom dia! Favor agendar o pagamento da SP 1111111111\nFornecedor X, CNPJ "
               "12.345.678/0001-90, valor R$ 550,80, vencimento 22/12/2026. Contato 85999990000")
    assert cx.respostas == []
    rb.soltar_lote(ROTA["grupo"])
    assert chamado == [(["1111111111"], "Ana (WhatsApp)", "WhatsApp")]


def test_varias_mensagens_viram_um_lote_so(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado, presas=())
    _RelogioParado.criados.clear()
    cx = _Grupo()
    _rodar(cx, "1111111111")
    _rodar(cx, "segue a outra: 3333333333", remetente_nome="Bia")
    _rodar(cx, "1111111111")                                         # repetida não duplica
    assert [r.cancelado for r in _RelogioParado.criados] == [True, True, False]   # o prazo recomeça
    rb.soltar_lote(ROTA["grupo"])
    assert chamado == [(["1111111111", "3333333333"], "Ana, Bia (WhatsApp)", "WhatsApp")]
    assert len(cx.respostas) == 1
    rb.soltar_lote(ROTA["grupo"])                                    # nada sobrando
    assert len(chamado) == 1


def test_numero_que_nao_e_sp_e_conversa(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    cx = _Grupo()
    _rodar(cx, "liga pra mim no 85999990000")
    rb.soltar_lote(ROTA["grupo"])
    assert cx.respostas == [] and chamado == []


def test_nenhuma_pronta_diz_o_motivo(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado)
    cx = _Grupo()
    _rodar(cx, "222222 agendar")                                     # número solto curto não conta…
    _rodar(cx, "agendar 222222")                                     # …mas com "agendar" conta
    rb.soltar_lote(ROTA["grupo"])
    assert "Nenhuma vai agendar" in cx.respostas[-1] and "222222 — sem validação" in cx.respostas[-1]


def test_lotes_sao_por_grupo(dropbox, monkeypatch):
    chamado = []
    _sps(monkeypatch, chamado, presas=())
    cx = _Grupo()
    _rodar(cx, "1111111111")
    carteiro.processar(cx, {**ROTA, "grupo": "9999-group"}, _msg("3333333333"), lambda c, r: None)
    rb.soltar_lote(ROTA["grupo"])
    assert chamado == [(["1111111111"], "Ana (WhatsApp)", "WhatsApp")]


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


@pytest.mark.parametrize("aviso_do_robo", [
    "🏦 *Bradesco* — não consegui agendar o pagamento.\n\n❌ 1 com falha\n\n❌ SP 1111111111 · BEE · 550,80",
    "🏦 *Bradesco · Resumo — agendar_x*\n\n❌ falha: 1\n\n❌ 1111111111 | BEE VALE | 550,80",
    "🤖 *Robô Bradesco v3.0.0* voltou ao ar (o programa tinha parado sem aviso, ou a VM reiniciou).",
    "🏦 *Bradesco · Pagamentos*\n▶ Pedido agendar_x: 2 SP(s)\nSolicitante: Ana (WhatsApp)",
    "⏸ *Bradesco* — pausado no meio do pedido agendar_x: as SPs que faltavam voltam ao status anterior.",
    "🙋 *Bradesco* — preciso de você na VM: o banco pediu os NÚMEROS DA IMAGEM",
    "*Robô Bradesco* status ok",
])
def test_os_avisos_do_proprio_robo_no_grupo_nao_viram_comando(aviso_do_robo, dropbox, monkeypatch):
    """O número do Z-API do robô está no mesmo grupo: o que ele escreve não pode virar pedido —
    o resumo traz o número da SP que FALHOU, e relê-lo a reagendaria."""
    chamado = []
    _sps(monkeypatch, chamado, presas=())
    cx = _Grupo()
    _rodar(cx, aviso_do_robo)
    rb.soltar_lote(ROTA["grupo"])
    assert rb.eh_do_robo(aviso_do_robo) and cx.respostas == [] and chamado == []


# ---------------------------------------------------------------------------
# Desafio de imagens: o grupo responde, o sistema leva ao robô (20/12/2026)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("texto", ["1 4 7", "1,4,7", "147", "1 e 4", "12 16", "0", "outra", "Nenhuma", "verificar"])
def test_resposta_do_desafio_reconhecida(texto):
    assert rb._RESPOSTA_DESAFIO.match(texto)


@pytest.mark.parametrize("texto", ["bom dia", "1493613471", "agendar 1 4", "status", "R$ 1,50 hoje"])
def test_conversa_nao_vira_resposta_do_desafio(texto):
    assert not rb._RESPOSTA_DESAFIO.match(texto)


def test_resposta_vai_ao_robo_so_quando_ele_espera(dropbox, monkeypatch):
    arquivos, _ = dropbox
    monkeypatch.setattr(rb.time, "time", lambda: 1_000_000.0)
    cx = _Grupo()
    _rodar(cx, "1 4 7")                                     # o robô não está esperando: conversa
    assert cx.respostas == [] and not [c for c in arquivos if "/captcha/resposta_" in c]

    arquivos[f"{PASTA}/estado/captcha/pendente.json"] = json.dumps({"desde": 1_000_000.0 - 60}).encode()
    _rodar(cx, "1 4 7")
    enviadas = [c for c in arquivos if "/estado/captcha/resposta_" in c]
    assert len(enviadas) == 1
    corpo = json.loads(arquivos[enviadas[0]])
    assert corpo["texto"] == "1 4 7" and corpo["quem"] == "Ana" and corpo["epoch"] == 1_000_000.0
    assert cx.respostas == ["👆 Levei ao robô: *1 4 7*"]


def test_pendente_velho_nao_leva_resposta(dropbox, monkeypatch):
    arquivos, _ = dropbox
    monkeypatch.setattr(rb.time, "time", lambda: 1_000_000.0)
    arquivos[f"{PASTA}/estado/captcha/pendente.json"] = json.dumps({"desde": 1_000_000.0 - 3600}).encode()
    cx = _Grupo()
    _rodar(cx, "outra")
    assert cx.respostas == [] and not [c for c in arquivos if "/captcha/resposta_" in c]


def test_DESAGENDAR_pelo_grupo_responde_na_hora(dropbox, monkeypatch):
    """20/12/2026, o dono: "poderia ter o comando desagendar pelo WhatsApp"."""
    chamado = []

    def desagendar(ids, quem, aba=None):
        chamado.append((list(ids), quem))
        return {"desagendadas": ["1111111111"],
                "presas": [{"id": "222222", "motivos": ["está \"Agendado\" — foi ao banco"]}]}
    monkeypatch.setattr(agendar_banco, "desagendar", desagendar)
    cx = _Grupo()
    _rodar(cx, "desagendar 1111111111 222222")
    assert chamado == [(["1111111111", "222222"], "Ana (WhatsApp)")]
    assert "Desagendei 1 SP(s): 1111111111" in cx.respostas[0]
    assert "222222 — está \"Agendado\"" in cx.respostas[0]
    assert not [k for k in dropbox if "/fila/" in k], "desagendar não vai ao robô"


def test_DESAGENDAR_de_verificar_ensina_o_LIBERAR_e_o_LIBERAR_forca(dropbox, monkeypatch):
    """20/12/2026, o dono: "nessa situação era pra conseguir reverter"."""
    chamado = []

    def desagendar(ids, quem, aba=None, forcar=False):
        chamado.append((list(ids), forcar))
        if forcar:
            return {"desagendadas": list(ids), "presas": [],
                    "robo": {"liberadas": list(ids), "erro": ""}}
        return {"desagendadas": [], "conferir": list(ids),
                "presas": [{"id": i, "motivos": ["foi agendada"]}
                           for i in ids]}
    monkeypatch.setattr(agendar_banco, "desagendar", desagendar)
    cx = _Grupo()
    _rodar(cx, "desagendar 1493373894")
    assert "1493373894 — foi agendada" in cx.respostas[0]
    assert "Para desfazer, mande: *liberar 1493373894*" in cx.respostas[0]
    cx = _Grupo()
    _rodar(cx, "liberar 1493373894")
    assert chamado[-1] == (["1493373894"], True)
    assert "Desagendei 1 SP(s): 1493373894" in cx.respostas[0]
    assert "Soltei no robô" in cx.respostas[0]
