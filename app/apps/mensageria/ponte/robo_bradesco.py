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
* AGENDAR SEM "SIM" (20/12/2026, 17h). Primeiro pedia confirmação; o dono
  decidiu: *"mandou, atendeu os critérios, agenda; do contrário informa que não
  vai agendar por algum motivo."* Vale para "agendar 123" e para QUALQUER
  mensagem com número de SP — inclusive a mensagem-padrão de pedido de
  agendamento que a equipe recebe, encaminhada ao grupo. Os números da mensagem
  são conferidos na base: só o que for SP de verdade conta (CNPJ, valor e
  código de barras não batem com nenhuma). As travas são as MESMAS do botão
  (`agendar_banco.agendar`), e o pagamento agendado ainda espera a aprovação
  dos representantes no banco — a última barreira humana continua lá.
* VÁRIAS MENSAGENS VIRAM UM LOTE: cada SP aceita espera ESPERA_DO_LOTE_S; se
  chegar outra nesse meio-tempo, o prazo recomeça. No fim, UM pedido ao robô
  (um "começando" e um resumo dele) e UMA resposta daqui — e uma leitura da
  planilha em vez de uma por mensagem.
* As mensagens do PRÓPRIO robô no grupo (o Z-API dele está lá) são ignoradas:
  o resumo dele tem número de SP, e reler isso reagendaria a SP que falhou.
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

ESPERA_DO_LOTE_S = 40            # depois da última mensagem com SP, junta e manda
INTERVALO_DA_CONSULTA_S = 20
ESPERA_CURTA_S = 15 * 60          # print, login, pausar, retomar, reiniciar
ESPERA_LONGA_S = 90 * 60          # agendar, extrato — o robô pode estar no meio de outro pedido
SEM_SINAL_MIN = 10                # status.json mais velho que isso: o robô provavelmente caiu
MAX_SPS = 100                     # por lote (o mesmo teto do botão)

AJUDA = (
    "🤖 *Robô Bradesco — comandos*\n"
    "• *status* — o que o robô está fazendo agora\n"
    "• *print* — foto da tela do banco\n"
    "• *login* — entra no banco (se tiver saído)\n"
    "• *extrato* — baixa os extratos (padrão do robô)\n"
    "• *agendar 123 456* — ou só os números, ou a mensagem de pedido de agendamento "
    "encaminhada: o que estiver pronto vai direto ao robô; o que não estiver, digo por quê. "
    "Várias mensagens seguidas viram um lote só\n"
    "• *pausar* — nenhum agendamento novo começa; o que está rodando para antes da próxima SP\n"
    "• *retomar* — volta a agendar\n"
    "• *reiniciar* — reinicia o programa do robô na VM\n"
    "• Desafio de imagens do banco: o robô manda as fotos numeradas; responda com os "
    "números das certas (*1 4 7*), *0* se nenhuma, *outra* para trocar o desafio\n"
    "Ligar o robô depois de desligado só na VM (INICIAR_SERVICO.bat). "
    "• *desagendar 123 456* — tira da fila o que NÃO foi ao banco (Agendar, falha)\n"
    "• *liberar 123 456* — para Agendado ou \"verificar\": desagenda e solta no robô "
    "(no banco, é só não aprovar ou excluir)")

# Palavra do grupo → tipo do pedido ao robô.
PALAVRAS = {
    "status": "status", "situacao": "status",
    "print": "print", "tela": "print", "foto": "print",
    "login": "login", "logar": "login", "entrar": "login",
    "extrato": "extrato", "extratos": "extrato",
    "pausar": "pausar", "pausa": "pausar", "parar": "pausar", "suspender": "pausar",
    "retomar": "retomar", "continuar": "retomar", "despausar": "retomar",
    "reiniciar": "reiniciar",
    "agendar": "agendar", "agenda": "agendar", "agende": "agendar",
    "desagendar": "desagendar", "desagenda": "desagendar", "desagende": "desagendar",
    "liberar": "liberar", "libera": "liberar", "libere": "liberar",
    "ajuda": "ajuda", "comandos": "ajuda", "menu": "ajuda",
}

# O que o PRÓPRIO robô escreve no grupo pelo Z-API (ver bradesco_servico.py):
# tudo começa com um emoji e "*Bradesco" ou "*Robô Bradesco", em negrito.
_DO_ROBO = re.compile(r"^\W{0,6}\*(rob[oô] )?bradesco", re.IGNORECASE)

# Resposta ao desafio de imagens ("Não sou um robô") que o robô manda numerado ao grupo:
# só números pequenos ("1 4 7", "1,4,7", "147") ou as palavras de controle. Só vira
# resposta enquanto o robô estiver esperando (estado/captcha/pendente.json); fora
# disso é conversa do grupo e fica sem resposta.
_RESPOSTA_DESAFIO = re.compile(
    r"^\s*(?:\d{1,2}(?:\s*(?:,|;|e|\s)\s*\d{1,2})*|[1-9]{2,9}|0|nenhuma|nenhum|verificar"
    r"|outra|outro|trocar)\s*[.!]?\s*$", re.IGNORECASE)
DESAFIO_VALE_S = 15 * 60

# Número que pode ser SP: 8 a 12 algarismos SOLTOS — não pedaço de CNPJ, CPF,
# valor, data ou código de barras (vizinho de ponto, barra, vírgula ou hífen).
_NUMERO_SOLTO = re.compile(r"(?<![\d.,/-])\d{8,12}(?![\d.,/-]?\d)")


def eh_do_robo(texto: str) -> bool:
    return bool(_DO_ROBO.match(str(texto or "").strip()))


# A mensagem padrão ("Solicitação de Pagamento Validada") diz o número numa linha
# própria: "Nº da SP: 1493613471". Quando essa linha existe, vale só ela — a mesma
# mensagem traz o telefone de quem pediu (11 algarismos), que seria candidato.
_LINHA_DA_SP = re.compile(r"\bN[º°o.]{0,2}\s*d[ao]\s+SP\s*:?\s*(\d{8,12})\b", re.IGNORECASE)


def numeros_soltos(texto: str) -> list[str]:
    """Candidatos a número de SP numa mensagem qualquer. PURA."""
    texto = str(texto or "")
    rotulados = _LINHA_DA_SP.findall(texto)
    if rotulados:
        return list(dict.fromkeys(rotulados))
    return list(dict.fromkeys(_NUMERO_SOLTO.findall(texto)))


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
    # Os mesmos números "soltos" (ver _NUMERO_SOLTO), a partir de 5 algarismos:
    # "agendar" na frente de uma mensagem-padrão não pode pegar pedaço de código
    # de barras ("23793.38128") nem de CNPJ.
    numeros = re.findall(r"(?<![\d.,/-])\d{5,12}(?![\d.,/-]?\d)", " ".join(palavras[1:]))
    if comando not in ("agendar", "desagendar", "liberar"):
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
# O lote: várias mensagens seguidas viram UM pedido ao robô
# ---------------------------------------------------------------------------
_lotes: dict[str, dict] = {}           # grupo → {ids, quem, ev, conexao, rota, anotar, relogio}
_lotes_trava = threading.Lock()
_Relogio = threading.Timer               # os testes trocam por um que não espera


def _sps_que_existem(ids: list) -> list:
    from app.apps.analisesps import agendar_banco
    sps = agendar_banco._ler_sps(ids)
    return [i for i in ids if i in sps]


def _entrar_no_lote(conexao, rota, ev, ids, quem, anotar) -> None:
    grupo = rota["grupo"]
    with _lotes_trava:
        lote = _lotes.get(grupo)
        if lote is None:
            lote = _lotes[grupo] = {"ids": [], "quem": [], "conexao": conexao, "rota": rota,
                                    "anotar": anotar}
        else:
            lote["relogio"].cancel()
        for i in ids:
            if i not in lote["ids"]:
                lote["ids"].append(i)
        if quem not in lote["quem"]:
            lote["quem"].append(quem)
        lote["ev"] = ev
        lote["relogio"] = _Relogio(ESPERA_DO_LOTE_S, soltar_lote, args=(grupo,))
        lote["relogio"].daemon = True
        lote["relogio"].start()


def soltar_lote(grupo: str) -> None:
    """Manda o lote do grupo ao robô e responde UMA vez. Nunca levanta."""
    with _lotes_trava:
        lote = _lotes.pop(grupo, None)
    if not lote:
        return
    conexao, rota, ev, anotar = lote["conexao"], lote["rota"], lote["ev"], lote["anotar"]
    citar = bool(rota.get("citar"))
    ids, sobra = lote["ids"][:MAX_SPS], lote["ids"][MAX_SPS:]
    quem = ", ".join(lote["quem"])[:80]
    try:
        _agendar_de_verdade(conexao, rota, ev, ids, quem, anotar, citar, sobra)
    except Exception as e:  # noqa: BLE001
        logger.exception("Robô Bradesco pelo WhatsApp: o lote do grupo %s falhou", grupo)
        anotar(rota["id"], f"agendar: falhou ({type(e).__name__}: {str(e)[:120]})")
        try:
            conexao.responder(ev, f"❌ Não consegui mandar ao robô: {str(e)[:200]}", citar=False)
        except Exception:  # noqa: BLE001
            logger.warning("Robô Bradesco: nem a resposta de falha saiu", exc_info=True)


# ---------------------------------------------------------------------------
# Uma mensagem do grupo, do começo ao fim
# ---------------------------------------------------------------------------
def processar(conexao: Any, rota: dict, msg: dict, anotar: Callable[[int, str], None], *,
              dormir: Callable | None = None, relogio: Callable | None = None) -> None:
    """Nunca levanta: o que der errado vira resposta no grupo e nota na tela."""
    if msg.get("pela_ponte") or msg.get("tipo") != "texto":
        return
    texto = msg.get("texto") or ""
    if eh_do_robo(texto):
        return
    if _RESPOSTA_DESAFIO.match(texto):
        try:
            if responder_desafio(conexao, rota, msg, texto, anotar, relogio or time.time):
                return
        except Exception:  # noqa: BLE001
            logger.exception("Robô Bradesco: resposta ao desafio de imagens falhou")
    comando, ids = entender(texto)
    if comando is None:
        ids = numeros_soltos(texto)
        if not ids:
            return
        comando = "solto"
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


def responder_desafio(conexao, rota, msg, texto, anotar, relogio) -> bool:
    """Leva ao robô a resposta do desafio de imagens. False = o robô não está esperando
    (aí a mensagem é conversa e segue o caminho normal)."""
    pasta = f"{pasta_do_robo()}/estado/captcha"
    bruto = _ler(f"{pasta}/pendente.json")
    if not bruto:
        return False
    try:
        desde = float(json.loads(bruto).get("desde") or 0)
    except (ValueError, TypeError, AttributeError):
        desde = 0
    agora = relogio()
    if agora - desde > DESAFIO_VALE_S:
        return False                    # sobrou de um desafio antigo (o robô caiu no meio)
    quem = (msg.get("remetente_nome") or msg.get("remetente") or "alguém do grupo")[:60]
    corpo = {"texto": texto.strip()[:60], "quem": quem, "epoch": agora}
    _subir(json.dumps(corpo, ensure_ascii=False).encode("utf-8"),
           f"{pasta}/resposta_{int(agora * 1000)}_{secrets.token_hex(2)}.json")
    conexao.responder(msg.get("_evento"), f"👆 Levei ao robô: *{texto.strip()[:30]}*", citar=False)
    anotar(rota["id"], "desafio de imagens: resposta levada ao robô")
    return True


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
    if comando in ("agendar", "solto"):
        if comando == "agendar" and not ids:
            conexao.responder(ev, "Diga os números das SPs: *agendar 1482934787 1482934790*", citar=citar)
            return
        existem = _sps_que_existem(ids)
        if comando == "solto" and not existem:
            return                      # números que não são SP: conversa do grupo
        nao_existem = [i for i in ids if i not in existem]
        if comando == "agendar" and nao_existem:
            conexao.responder(ev, "🚫 Não existe na base: " + ", ".join(nao_existem), citar=citar)
        if existem:
            _entrar_no_lote(conexao, rota, ev, existem, quem, anotar)
            anotar(rota["id"], f"agendar: {len(existem)} SP(s) no lote")
        return

    if comando in ("desagendar", "liberar"):
        _desagendar(conexao, rota, ev, ids, quem, anotar, citar, forcar=comando == "liberar")
        return

    nome = mandar_pedido(comando, quem)
    conexao.responder(ev, f"📨 Pedido *{comando}* enviado ao robô. Respondo aqui quando ele fizer.",
                      citar=citar)
    anotar(rota["id"], f"{comando}: {nome} na fila")
    espera = ESPERA_LONGA_S if comando == "extrato" else ESPERA_CURTA_S
    _acompanhar(conexao, rota, msg, ev, comando, nome, anotar, dormir, espera)


def _agendar_de_verdade(conexao, rota, ev, ids, quem, anotar, citar, sobra=()) -> None:
    from app.apps.analisesps import agendar_banco
    try:
        feito = agendar_banco.agendar(ids, f"{quem} (WhatsApp)", "WhatsApp")
    except agendar_banco.ErroDoAgendamento as e:
        conexao.responder(ev, f"❌ {e}", citar=citar)
        anotar(rota["id"], f"agendar: recusado ({str(e)[:120]})")
        return
    enviadas, presas = feito.get("enviadas") or [], feito.get("presas") or []
    linhas = []
    if enviadas:
        # O RESUMO QUEM MANDA É O ROBÔ (20/12/2026): o número do Z-API dele está no
        # mesmo grupo e já avisa o início e o resumo de cada lote — repetir aqui era
        # mensagem em dobro.
        linhas.append(f"📨 Mandei ao robô {len(enviadas)} SP(s): " + ", ".join(enviadas)
                      + ". Ele avisa aqui quando começar e quando terminar.")
    if presas:
        linhas.append("🚫 Não vou agendar:" if enviadas else "🚫 Nenhuma vai agendar:")
        linhas += [f"• {p['id']} — {'; '.join(p['motivos'])[:150]}" for p in presas]
    if sobra:
        linhas.append(f"⚠️ Ficaram de fora {len(sobra)} SP(s) (o máximo é {MAX_SPS} por vez): "
                      + ", ".join(sobra[:20]) + ("…" if len(sobra) > 20 else "") + ". Mande de novo.")
    conexao.responder(ev, "\n".join(linhas)[:4000] or "Nada foi enviado.", citar=citar)
    anotar(rota["id"], f"agendar: {feito.get('pedido') or 'nada enviado'}"
                       f" ({len(enviadas)} ao robô, {len(presas)} presa(s))")


def _desagendar(conexao, rota, ev, ids, quem, anotar, citar, forcar=False) -> None:
    """Na hora, sem lote. `forcar` é o *liberar*: desagenda também Agendado/"verificar"
    (quem manda conferiu no banco). Nos dois casos o robô é avisado ("liberar") das que
    passaram por ele, como no desagendar da tela."""
    palavra = "liberar" if forcar else "desagendar"
    if not ids:
        conexao.responder(ev, f"Diga os números das SPs: *{palavra} 1482934787*", citar=citar)
        return
    from app.apps.analisesps import agendar_banco
    try:
        if forcar:
            feito = agendar_banco.desagendar(ids, f"{quem} (WhatsApp)", forcar=True)
        else:
            feito = agendar_banco.desagendar(ids, f"{quem} (WhatsApp)")
    except agendar_banco.ErroDoAgendamento as e:
        conexao.responder(ev, f"❌ {e}", citar=citar)
        anotar(rota["id"], f"{palavra}: recusado ({str(e)[:120]})")
        return
    feitas, presas = feito.get("desagendadas") or [], feito.get("presas") or []
    conferir = feito.get("conferir") or []
    robo = feito.get("robo") or {}
    linhas = []
    if feitas:
        linhas.append(f"↩️ Desagendei {len(feitas)} SP(s): " + ", ".join(feitas))
        if robo.get("liberadas"):
            linhas.append("🔓 Soltei no robô (pode agendar de novo): " + ", ".join(robo["liberadas"]))
        if robo.get("erro"):
            linhas.append(f"⚠️ Não consegui soltar no robô — {robo['erro'][:150]}")
    if presas:
        linhas.append("🚫 Não desagendei:" if feitas else "🚫 Nenhuma desagendada:")
        linhas += [f"• {p['id']} — {'; '.join(p['motivos'])[:200]}" for p in presas]
    if conferir:
        linhas.append("👉 Para desfazer, mande: *liberar " + " ".join(conferir) + "*")
    conexao.responder(ev, "\n".join(linhas)[:4000], citar=citar)
    anotar(rota["id"], f"{palavra}: {len(feitas)} feita(s), {len(presas)} presa(s)")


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
