# -*- coding: utf-8 -*-
"""
O TERCEIRO DESTINO DO CARTEIRO (20/12/2026): o grupo que comanda o Robô
Bradesco v3. Pedido do dono: *"poderíamos incrementar as possibilidades de
login, pedir print, pedir pra tentar agendar novamente, status, extrato…
suspender algum envio, parar… A grande questão que vejo é como esse robô
recebe os comandos com segurança."* E depois: *"Comando pode ser de qualquer
um do grupo."*

A SEGURANÇA, que é a pergunta dele:

* O robô continua sem porta aberta. O WhatsApp fala com ESTE serviço, e este
  serviço grava o pedido na pasta `fila/` do Dropbox — o mesmo caminho do botão
  Agendar Banco. O robô não fica sabendo que existe WhatsApp.
* Só o grupo ligado na tela (Mensagens › Ponte › Grupos ligados) é ouvido; e
  dentro dele, qualquer pessoa pode mandar (decisão do dono). Quem manda vai
  no "solicitante" do pedido, então fica no registro do robô e no log.
* O que mexe em DINHEIRO (agendar) pede confirmação: a primeira mensagem só
  mostra as SPs; só "SIM <números>" no mesmo grupo, em até 10 minutos, manda.
  E passa pelas MESMAS travas do botão (`agendar_banco.agendar`).
* Não existe "iniciar" e não existe "parar de vez": com o serviço parado,
  ninguém lê a fila, e só quem está na VM o religaria. "Parar" vira PAUSAR —
  nenhum agendamento novo começa, o que estiver rodando para antes da SP
  seguinte (nunca no meio de uma), e "retomar" desfaz.
* Desagendar NÃO está aqui: ele exige excluir o pagamento no banco antes, à
  mão — e um "desagendar" pelo celular sem essa exclusão é o caminho do
  pagamento em dobro. Fica no Análise de SPs.

Custo por comando: 1 envio ao Dropbox (o pedido) e 1 consulta ao Dropbox a
cada 20 s até o resultado chegar (o robô leva de segundos a minutos); o
"status" é 1 leitura só, sem pedido. Print: +1 download da imagem.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import posixpath
import re
import secrets
import threading
import time
import unicodedata
from typing import Any, Callable

logger = logging.getLogger("mensageria.ponte.robo_bradesco")

DESTINO_ROBO = "interno://robobradesco"

CONFIRMACAO_VALE_S = 10 * 60
INTERVALO_DA_CONSULTA_S = 20
ESPERA_CURTA_S = 15 * 60          # print, login, pausar, retomar, reiniciar
ESPERA_LONGA_S = 90 * 60          # agendar, extrato — o robô pode estar no meio de outro pedido
SEM_SINAL_MIN = 10                # status.json mais velho que isso: o robô provavelmente caiu
MAX_SPS = 30                      # por comando no WhatsApp (o botão aceita 100)

AJUDA = (
    "🤖 *Robô Bradesco — comandos*\n"
    "• *status* — o que o robô está fazendo agora\n"
    "• *print* — foto da tela do banco\n"
    "• *login* — entra no banco (se tiver saído)\n"
    "• *extrato* — baixa os extratos (padrão do robô)\n"
    "• *agendar 123 456* — manda SPs ao robô (pede confirmação)\n"
    "• *pausar* — nenhum agendamento novo começa; o que está rodando para antes da próxima SP\n"
    "• *retomar* — volta a agendar\n"
    "• *reiniciar* — reinicia o programa do robô na VM\n"
    "Ligar o robô depois de desligado só na VM (INICIAR_SERVICO.bat). "
    "Desagendar continua no Análise de SPs (exige excluir no banco antes).")

# Palavra do grupo → tipo do pedido ao robô.
PALAVRAS = {
    "status": "status", "situacao": "status",
    "print": "print", "tela": "print", "foto": "print",
    "login": "login", "logar": "login", "entrar": "login",
    "extrato": "extrato", "extratos": "extrato",
    "pausar": "pausar", "pausa": "pausar", "parar": "pausar", "suspender": "pausar",
    "retomar": "retomar", "continuar": "retomar", "despausar": "retomar",
    "reiniciar": "reiniciar",
    "agendar": "agendar",
    "ajuda": "ajuda", "comandos": "ajuda", "menu": "ajuda",
    "sim": "sim",
}


def _normal(texto) -> str:
    s = unicodedata.normalize("NFKD", str(texto or "")).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", s.lower()).strip()


def entender(texto: str) -> tuple[str | None, list[str]]:
    """`(comando, números de SP)`. Aceita "robô print", "/print", "Print!". Texto
    que não começa por um comando é conversa do grupo: `(None, [])`. PURA."""
    s = _normal(texto)
    s = re.sub(r"^[/!#.]+", "", s)
    s = re.sub(r"^robo\b[\s,:-]*", "", s)
    palavras = s.split(" ") if s else []
    if not palavras:
        return None, []
    comando = PALAVRAS.get(re.sub(r"[^a-z]", "", palavras[0]))
    if comando is None:
        return None, []
    numeros = re.findall(r"\d{5,}", " ".join(palavras[1:]))
    if comando not in ("agendar", "sim"):
        # "status" sozinho, sim; "status da obra x" é conversa.
        return (comando, []) if len(palavras) <= 2 else (None, [])
    return comando, list(dict.fromkeys(numeros))


# ---------------------------------------------------------------------------
# A pasta do robô no Dropbox (a mesma do Agendar Banco)
# ---------------------------------------------------------------------------
def pasta_do_robo() -> str:
    from app.apps.analisesps.agendar_banco import PASTA_DA_FILA
    return posixpath.dirname(PASTA_DA_FILA.rstrip("/"))


def _subir(conteudo: bytes, caminho: str) -> None:
    from app.apps.analisesps.agendar_banco import _subir_no_dropbox
    _subir_no_dropbox(conteudo, caminho)


def _ler(caminho: str) -> bytes | None:
    """O arquivo do Dropbox, ou None se (ainda) não existe."""
    import dropbox
    from app.apps.baixabradesco.storage import get_dropbox_client
    try:
        _, resp = get_dropbox_client().files_download(caminho)
    except dropbox.exceptions.ApiError as e:
        erro = getattr(e, "error", None)
        if erro is not None and erro.is_path() and erro.get_path().is_not_found():
            return None
        raise
    return resp.content


def nome_do_pedido(tipo: str, agora: dt.datetime) -> str:
    return f"{tipo}_{agora:%Y%m%d_%H%M%S}_wpp{secrets.token_hex(2)}"


def mandar_pedido(tipo: str, quem: str, *, agora: dt.datetime | None = None,
                  subir: Callable | None = None) -> str:
    """Grava o pedido em `fila/` e devolve o nome (o do resultado também)."""
    from app.apps.analisesps.horario import agora as agora_br
    nome = nome_do_pedido(tipo, agora or agora_br())
    corpo = {"tipo": tipo, "origem": "whatsapp", "solicitante": f"{quem or 'sem nome'} (WhatsApp)"}
    (subir or _subir)(json.dumps(corpo, ensure_ascii=False).encode("utf-8"),
                      f"{pasta_do_robo()}/fila/{nome}.json")
    return nome


# ---------------------------------------------------------------------------
# O que volta ao grupo
# ---------------------------------------------------------------------------
def _minutos_sem_sinal(status: dict, agora: dt.datetime) -> int | None:
    """Minutos desde o último batimento. A VM grava hora local sem fuso
    (Fortaleza, a mesma de Brasília neste tempo)."""
    try:
        ultimo = dt.datetime.fromisoformat(str(status.get("ultimo_batimento")))
    except (TypeError, ValueError):
        return None
    if ultimo.tzinfo is None:
        ultimo = ultimo.replace(tzinfo=agora.tzinfo)
    return max(0, int((agora - ultimo).total_seconds() // 60))


def texto_do_status(status: dict | None, agora: dt.datetime) -> str:
    if not status:
        return "❓ Não achei o status do robô no Dropbox (estado/status.json)."
    linhas = ["🤖 *Robô Bradesco — status*"]
    estado = status.get("estado") or "?"
    if status.get("pausado"):
        estado += " · ⏸ PAUSADO (agendamentos esperam o \"retomar\")"
    linhas.append(f"Estado: {estado}")
    if status.get("pedido_atual"):
        linhas.append(f"Pedido: {status['pedido_atual']}"
                      + (f" · {status['progresso']}" if status.get("progresso") else "")
                      + (f" · SP {status['sp_atual']}" if status.get("sp_atual") else ""))
    linhas.append(f"Na fila: {status.get('pedidos_na_fila', 0)}")
    ult = status.get("ultimo_pedido") or {}
    if ult.get("nome"):
        linhas.append(f"Último: {ult['nome']} → {ult.get('status')} ({str(ult.get('fim') or '')[11:16]})")
    if status.get("sessao"):
        linhas.append(f"Banco: {status['sessao']}")
    sem = _minutos_sem_sinal(status, agora)
    if sem is not None and sem >= SEM_SINAL_MIN and status.get("estado") != "executando":
        linhas.append(f"⚠️ Sem sinal há {sem} min — o programa pode estar parado na VM "
                      "(pedidos ficam na fila até ele voltar).")
    elif estado == "parado":
        linhas.append("⚠️ Parado: só volta pela VM (INICIAR_SERVICO.bat).")
    return "\n".join(linhas)


def texto_do_resultado(tipo: str, res: dict) -> str:
    """O resultado do robô em português de grupo. PURA."""
    st = res.get("status")
    erro = st not in ("ok", "parcial")
    if tipo == "agendar":
        return _texto_do_agendar(res)
    if erro:
        base = {"interrompido": "⚠️ Pedido interrompido (o robô reiniciou no meio)"}.get(st, "❌ Não deu certo")
        return f"{base}: {str(res.get('mensagem') or 'sem motivo')[:300]}"
    if tipo == "pausar":
        n = res.get("pedidos_esperando") or 0
        return ("⏸ Robô PAUSADO. Nenhum agendamento começa até \"retomar\"."
                + (f" {n} pedido(s) de agendamento esperando na fila." if n else ""))
    if tipo == "retomar":
        if not res.get("estava_pausado"):
            return "▶ O robô não estava pausado."
        n = res.get("pedidos_esperando") or 0
        return "▶ Robô RETOMADO." + (f" {n} pedido(s) de agendamento vão rodar agora." if n else "")
    if tipo == "reiniciar":
        return "🔄 Reiniciando o programa do robô na VM — volta em alguns segundos."
    if tipo == "login":
        return "🔐 " + str(res.get("mensagem") or "Logado.")
    if tipo == "print":
        return f"📸 Tela do banco (o robô vê: {res.get('estado_banco') or '?'})"
    if tipo == "extrato":
        return _texto_do_extrato(res)
    return f"✅ {tipo}: {st}"


def _texto_do_agendar(res: dict) -> str:
    st = res.get("status")
    if st not in ("ok", "parcial"):
        texto = f"❌ O pedido não rodou: {str(res.get('mensagem') or st)[:300]}"
        if res.get("verificar"):
            texto += "\n⚠️ Em *verificar* (conferir no banco): " + ", ".join(res["verificar"])
        return texto
    emoji = {"agendado": "✅", "verificar": "⚠️", "falha": "❌", "nao_iniciado": "⏭",
             "pix_fora": "📵", "ignorado": "➖", "invalido": "🚫", "nao_encontrado": "❓"}
    linhas = [f"🏦 *Resultado — {res.get('pedido', '')}*"]
    resumo = res.get("resumo") or {}
    if resumo.get("total_agendado"):
        linhas.append(f"Agendado: {resumo['total_agendado']}")
    for it in (res.get("itens") or [])[:40]:
        s = it.get("status")
        linha = f"{emoji.get(s, '•')} {it.get('id')} · {s}"
        if s != "agendado" and it.get("motivo"):
            linha += f" — {str(it['motivo'])[:100]}"
        linhas.append(linha)
    return "\n".join(linhas)


def _texto_do_extrato(res: dict) -> str:
    linhas = ["🧾 *Extrato*" + (f" — {res['mensagem']}" if res.get("mensagem") else "")]
    for it in (res.get("itens") or res.get("contas") or [])[:10]:
        if isinstance(it, dict):
            partes = [str(it.get(k)) for k in ("conta", "status", "arquivo", "motivo") if it.get(k)]
            linhas.append("• " + " · ".join(partes)[:200])
    return "\n".join(linhas)


# ---------------------------------------------------------------------------
# Confirmação do agendar
# ---------------------------------------------------------------------------
_pendentes: dict[tuple, float] = {}     # (grupo, ids…) → até quando vale
_pendentes_trava = threading.Lock()


def _guardar_pendente(grupo: str, ids: list, agora_s: float) -> None:
    with _pendentes_trava:
        for chave in [k for k, ate in _pendentes.items() if ate < agora_s]:
            _pendentes.pop(chave, None)
        _pendentes[(grupo, *sorted(ids))] = agora_s + CONFIRMACAO_VALE_S


def _tirar_pendente(grupo: str, ids: list, agora_s: float) -> bool:
    with _pendentes_trava:
        ate = _pendentes.pop((grupo, *sorted(ids)), None)
    return bool(ate and ate >= agora_s)


def previa_do_agendar(ids: list) -> tuple[list, list]:
    """(prontas [(id, credor, valor)], presas [(id, motivos)]) — as mesmas travas
    do botão, só lendo (nada é gravado)."""
    from app.apps.analisesps import agendar_banco
    sps = agendar_banco._ler_sps(ids)
    prontas, presas = [], []
    for i in ids:
        if i not in sps:
            presas.append((i, ["não existe na base"]))
            continue
        item, motivos = agendar_banco.pagamento(sps[i])
        if motivos:
            presas.append((i, motivos))
        else:
            prontas.append((i, str(sps[i].get("credor") or "")[:30], str(sps[i].get("valor") or "")))
    return prontas, presas


# ---------------------------------------------------------------------------
# Uma mensagem do grupo, do começo ao fim
# ---------------------------------------------------------------------------
def processar(conexao: Any, rota: dict, msg: dict, anotar: Callable[[int, str], None], *,
              dormir: Callable | None = None, relogio: Callable | None = None) -> None:
    """Nunca levanta: o que der errado vira resposta no grupo e nota na tela."""
    if msg.get("pela_ponte") or msg.get("tipo") != "texto":
        return
    comando, ids = entender(msg.get("texto") or "")
    if comando is None:
        return
    ev = msg.get("_evento")
    quem = (msg.get("remetente_nome") or msg.get("remetente") or "alguém do grupo")[:60]
    try:
        _executar(conexao, rota, msg, ev, comando, ids, quem, anotar,
                  dormir or time.sleep, relogio or time.time)
    except Exception as e:  # noqa: BLE001
        logger.exception("Robô Bradesco pelo WhatsApp: %s falhou", comando)
        anotar(rota["id"], f"{comando}: falhou ({type(e).__name__}: {str(e)[:120]})")
        try:
            conexao.responder(ev, f"❌ Não consegui: {str(e)[:200]}", citar=False)
        except Exception:  # noqa: BLE001
            logger.warning("Robô Bradesco: nem a resposta de falha saiu", exc_info=True)


def _executar(conexao, rota, msg, ev, comando, ids, quem, anotar, dormir, relogio) -> None:
    from app.apps.analisesps.horario import agora as agora_br
    citar = bool(rota.get("citar"))
    if comando == "ajuda":
        conexao.responder(ev, AJUDA, citar=citar)
        return
    if comando == "status":
        bruto = _ler(f"{pasta_do_robo()}/estado/status.json")
        conexao.responder(ev, texto_do_status(json.loads(bruto) if bruto else None, agora_br()),
                          citar=citar)
        anotar(rota["id"], "status: respondido")
        return
    if comando == "agendar":
        _pedir_confirmacao(conexao, rota, ev, ids, anotar, relogio, citar)
        return
    if comando == "sim":
        if not ids or not _tirar_pendente(rota["grupo"], ids, relogio()):
            if ids:
                conexao.responder(ev, "Não há agendamento esperando confirmação com esses números "
                                      "(vale 10 min depois do \"agendar\"). Mande \"agendar …\" de novo.",
                                  citar=citar)
            return
        _agendar_de_verdade(conexao, rota, msg, ev, ids, quem, anotar, dormir, citar)
        return

    nome = mandar_pedido(comando, quem)
    conexao.responder(ev, f"📨 Pedido *{comando}* enviado ao robô. Respondo aqui quando ele fizer.",
                      citar=citar)
    anotar(rota["id"], f"{comando}: {nome} na fila")
    espera = ESPERA_LONGA_S if comando == "extrato" else ESPERA_CURTA_S
    _acompanhar(conexao, rota, msg, ev, comando, nome, anotar, dormir, espera)


def _pedir_confirmacao(conexao, rota, ev, ids, anotar, relogio, citar) -> None:
    if not ids:
        conexao.responder(ev, "Diga os números das SPs: *agendar 1482934787 1482934790*", citar=citar)
        return
    if len(ids) > MAX_SPS:
        conexao.responder(ev, f"São no máximo {MAX_SPS} SPs por vez pelo WhatsApp.", citar=citar)
        return
    prontas, presas = previa_do_agendar(ids)
    linhas = []
    if prontas:
        linhas.append(f"🏦 *Agendar no banco* — {len(prontas)} SP(s):")
        linhas += [f"• {i} · {credor} · {valor}" for i, credor, valor in prontas]
    if presas:
        linhas.append("🚫 Não vão (trate antes):")
        linhas += [f"• {i} — {'; '.join(m)[:150]}" for i, m in presas]
    if prontas:
        numeros = " ".join(i for i, _, _ in prontas)
        _guardar_pendente(rota["grupo"], [i for i, _, _ in prontas], relogio())
        linhas.append(f"\nPara mandar, responda em até 10 min:\n*SIM {numeros}*")
    conexao.responder(ev, "\n".join(linhas)[:4000], citar=citar)
    anotar(rota["id"], f"agendar: {len(prontas)} esperando confirmação, {len(presas)} presa(s)")


def _agendar_de_verdade(conexao, rota, msg, ev, ids, quem, anotar, dormir, citar) -> None:
    from app.apps.analisesps import agendar_banco
    try:
        feito = agendar_banco.agendar(ids, f"{quem} (WhatsApp)", "WhatsApp")
    except agendar_banco.ErroDoAgendamento as e:
        conexao.responder(ev, f"❌ {e}", citar=citar)
        anotar(rota["id"], f"agendar: recusado ({str(e)[:120]})")
        return
    linhas = []
    if feito.get("enviadas"):
        linhas.append(f"📨 {len(feito['enviadas'])} SP(s) com o robô (\"Agendando\"): "
                      + ", ".join(feito["enviadas"]))
    for p in feito.get("presas") or []:
        linhas.append(f"🚫 {p['id']} — {'; '.join(p['motivos'])[:150]}")
    if feito.get("pedido"):
        # O RESUMO QUEM MANDA É O ROBÔ (20/12/2026): o número do Z-API do robô está no
        # mesmo grupo (decisão do dono: "um grupo exclusivo para o robô e todas as
        # mensagens nele"), e ele já avisa o início e o resumo de cada lote — repetir
        # aqui era mensagem em dobro.
        linhas.append("O robô avisa aqui o início e o resumo.")
    conexao.responder(ev, "\n".join(linhas) or "Nada foi enviado.", citar=citar)
    anotar(rota["id"], f"agendar: {feito.get('pedido') or 'nada enviado'}")


def _acompanhar(conexao, rota, msg, ev, tipo, nome, anotar, dormir, espera_s) -> None:
    """Espera `resultados/<nome>.json` e responde. Se o serviço daqui reiniciar
    no meio, a resposta não vem — mas o pedido segue no robô."""
    caminho = f"{pasta_do_robo()}/resultados/{nome}.json"
    passado = 0
    while passado <= espera_s:
        bruto = _ler(caminho)
        if bruto:
            res = json.loads(bruto)
            texto = texto_do_resultado(tipo, res)
            imagem = _imagem_do_resultado(res) if tipo in ("print", "login") else None
            if imagem:
                conexao.enviar_imagem(msg.get("conversa") or rota["grupo"], imagem, texto[:1000])
            else:
                conexao.responder(ev, texto[:4000], citar=False)
            anotar(rota["id"], f"{tipo}: {res.get('status')}")
            return
        dormir(INTERVALO_DA_CONSULTA_S)
        passado += INTERVALO_DA_CONSULTA_S
    conexao.responder(ev, f"⏳ O robô ainda não respondeu o pedido *{tipo}* ({espera_s // 60} min). "
                          "Mande *status* para ver o que ele está fazendo.", citar=False)
    anotar(rota["id"], f"{tipo}: sem resposta em {espera_s // 60} min")


def _imagem_do_resultado(res: dict) -> bytes | None:
    rel = str(res.get("print") or "").replace("\\", "/").lstrip("/")
    if not rel or ".." in rel:
        return None
    try:
        return _ler(f"{pasta_do_robo()}/{rel}")
    except Exception:  # noqa: BLE001 — sem a imagem, vai o texto
        logger.warning("Robô Bradesco: não baixei o print %s", rel, exc_info=True)
        return None
