# -*- coding: utf-8 -*-
"""
O CARTEIRO (16/12/2026): leva o que chega num grupo até um Apps Script e
posta de volta no grupo o que ele responder.

Pedido do dono, para o app de gestão de obra em Google Apps Script: "a lógica
toda fica no Apps Script; aqui no conector só entra um carteiro." Então aqui
não há regra de negócio nem estado — só buscar, entregar e devolver. O
contrato (o que vai e o que volta) está em `app/apps/mensageria/CARTEIRO.md`,
e é ele que o Apps Script segue.

Por mensagem do grupo: 1 envio ao Apps Script (+1 se ele der erro 5xx), e,
se for arquivo, 1 ida ao WhatsApp para baixá-lo. As respostas são 1 envio ao
WhatsApp cada.

Roda fora da linha da conexão (uma linha por mensagem), para um Apps Script
lento — a IA leva alguns segundos — não segurar o WhatsApp. Mensagens do MESMO
grupo são entregues uma de cada vez e na ordem: "OK" depois do comprovante tem
de chegar depois do comprovante.
"""
from __future__ import annotations

import base64
import json
import logging
import threading
import time
from typing import Any, Callable

import requests

logger = logging.getLogger("mensageria.ponte.carteiro")

VERSAO = 1
ESPERA_S = 60                     # a IA do Apps Script leva alguns segundos; 60 dá folga
PAUSA_ANTES_DE_REPETIR_S = 3
LIMITE_ARQUIVO = 20 * 1024 * 1024  # comprovante é coisa de 100–500 KB; 20 MB é teto de sobra
MAX_RESPOSTAS = 10                 # o Apps Script com defeito não inunda o grupo
TIPOS_DE_ARQUIVO = ("application/pdf", "image/jpeg", "image/png", "image/webp")

# O SEGUNDO DESTINO (18/12/2026): a Baixa Bradesco, chamada por dentro do
# próprio serviço — sem internet, sem Make, sem Apps Script. Pedido do dono:
# "eu criei o grupo. Agora você tem que criar uma conexão desse grupo com a
# baixa Bradesco." Guardado no lugar do endereço, para não precisar de
# migração nova.
DESTINO_BAIXA = "interno://baixabradesco"
# O TERCEIRO (20/12/2026): o grupo que comanda o Robô Bradesco v3 — texto vira
# pedido na fila do robô. Ver `robo_bradesco.py`.
DESTINO_ROBO = "interno://robobradesco"
DESTINOS_INTERNOS = (DESTINO_BAIXA, DESTINO_ROBO)
# O QUARTO (22/12/2026): "Robô por pasta do Dropbox" — guardado como
# `dropbox:<pasta>`. Genérico: o dono liga qualquer robô pela tela, sem código.
# Ver `robo_pasta.py` e `mensageria/ROBO_POR_PASTA.md`.

_filas: dict[str, threading.Lock] = {}
_filas_trava = threading.Lock()


def _fila_do_grupo(chave: str) -> threading.Lock:
    with _filas_trava:
        return _filas.setdefault(chave, threading.Lock())


def o_que_levar(msg: dict) -> str | None:
    """"comprovante", "texto" ou None (o carteiro não leva: áudio, figurinha,
    vídeo, documento que não é PDF nem imagem, ou o que a própria ponte mandou)."""
    if msg.get("pela_ponte"):
        return None
    if msg.get("tipo") in ("imagem", "documento"):
        return "comprovante" if (msg.get("mime") or "") in TIPOS_DE_ARQUIVO else None
    if msg.get("tipo") == "texto" and str(msg.get("texto") or "").strip():
        return "texto"
    return None


def montar_envio(rota: dict, msg: dict, tipo: str, arquivo: bytes | None = None) -> dict:
    momento = msg.get("momento")
    corpo = {
        "versao": VERSAO,
        "token": rota["token"],
        "tipo": tipo,
        "msgId": msg.get("mensagem_id", ""),
        "grupo": msg.get("conversa", ""),
        "grupoNome": rota.get("grupo_nome", ""),
        "remetenteJid": msg.get("remetente", ""),
        "remetenteNome": msg.get("remetente_nome", ""),
        "deMim": bool(msg.get("de_mim")),
        "momento": momento.isoformat() if hasattr(momento, "isoformat") else str(momento or ""),
        "texto": str(msg.get("texto") or ""),
    }
    if tipo == "comprovante":
        mime = msg.get("mime") or ""
        nome = msg.get("nome_arquivo") or ""
        if not nome:
            ext = {"application/pdf": "pdf", "image/jpeg": "jpg", "image/png": "png",
                   "image/webp": "webp"}.get(mime, "bin")
            nome = f"{msg.get('mensagem_id') or 'arquivo'}.{ext}"
        corpo.update({"arquivoB64": base64.b64encode(arquivo or b"").decode(), "mime": mime,
                      "nomeArquivo": nome})
    return corpo


def entregar(url: str, corpo: dict, *, post: Callable = requests.post,
             pausa: float = PAUSA_ANTES_DE_REPETIR_S) -> tuple[list[str], str]:
    """Manda ao Apps Script e devolve (mensagens para o grupo, resumo do que
    aconteceu). Uma nova tentativa só em 5xx ou falha de rede — e o Apps
    Script deve ignorar `msgId` repetido, porque a primeira pode ter chegado."""
    ultimo = ""
    for tentativa in (1, 2):
        try:
            # O Apps Script responde com um redirecionamento para outro
            # endereço do Google, onde está a resposta; requests segue sozinho.
            r = post(url, json=corpo, timeout=ESPERA_S, allow_redirects=True)
        except requests.RequestException as e:
            ultimo = f"falha de rede: {str(e)[:120]}"
        else:
            if r.status_code >= 500:
                ultimo = f"o Apps Script respondeu {r.status_code}"
            elif r.status_code >= 400:
                return [], f"o Apps Script recusou ({r.status_code})"
            else:
                try:
                    dados = r.json()
                except ValueError:
                    # ⚑ 22/12/2026: o destino pode ser qualquer endereço (webhook
                    # do Make, n8n…), e muitos respondem "Accepted" sem JSON.
                    # Recebeu = deu certo; só não há o que postar no grupo. (Num
                    # Apps Script, isto também aparece quando a implantação é a
                    # antiga — por isso o resumo diz.)
                    return [], (f"ok, o endereço recebeu ({r.status_code}); respondeu sem JSON, "
                                "então nada volta ao grupo")
                msgs = dados.get("mensagens") if isinstance(dados, dict) else None
                msgs = [str(m) for m in (msgs or []) if str(m or "").strip()][:MAX_RESPOSTAS]
                return msgs, f"ok, {len(msgs)} resposta(s)"
        if tentativa == 1:
            time.sleep(pausa)
    return [], ultimo + " (duas tentativas)"


def processar(conexao: Any, rota: dict, msg: dict, anotar: Callable[[int, str], None]) -> None:
    """Uma mensagem do grupo, do começo ao fim. Nunca levanta: o carteiro que
    falha anota o motivo na tela e deixa o resto seguir."""
    tipo = o_que_levar(msg)
    if tipo is None:
        return
    if rota.get("url") == DESTINO_BAIXA:
        if tipo == "comprovante":
            # Sem a fila do grupo: a ordem quem garante é a aba (envio por envio,
            # pelo número), e esperar o resultado de um PDF não pode segurar o
            # PDF seguinte.
            lote_id = para_a_baixa(conexao, rota, msg, anotar)
            if lote_id:
                try:
                    _acompanhar(conexao, msg.get("_evento"), rota, lote_id, anotar)
                except Exception:  # noqa: BLE001 — a baixa segue na aba; só a resposta se perde
                    logger.exception("Carteiro: não consegui acompanhar o envio %s", lote_id)
        return                                  # texto no grupo da baixa: ignorado
    if rota.get("url") == DESTINO_ROBO:
        if tipo == "texto":
            from . import robo_bradesco
            robo_bradesco.processar(conexao, rota, msg, anotar)
        return                                  # arquivo no grupo do robô: ignorado
    from . import robo_pasta
    if robo_pasta.eh_destino(rota.get("url")):
        robo_pasta.processar(conexao, rota, msg, tipo, anotar)
        return
    with _fila_do_grupo(f"{rota['numero_id']}:{rota['grupo']}"):
        ev = msg.get("_evento")
        try:
            arquivo = None
            if tipo == "comprovante":
                arquivo = conexao.baixar(ev)
                if len(arquivo) > LIMITE_ARQUIVO:
                    anotar(rota["id"], f"arquivo de {len(arquivo) // 1024 // 1024} MB ignorado (teto de 20 MB)")
                    return
            respostas, resumo = entregar(rota["url"], montar_envio(rota, msg, tipo, arquivo))
            for i, texto in enumerate(respostas):
                conexao.responder(ev, texto, citar=bool(rota.get("citar")) and i == 0)
            anotar(rota["id"], f"{tipo}: {resumo}")
        except Exception as e:  # noqa: BLE001
            logger.exception("Carteiro %s: falhou", rota.get("grupo"))
            anotar(rota["id"], f"{tipo}: falhou ({type(e).__name__}: {str(e)[:120]})")


def testar(rota: dict, *, post: Callable = requests.post) -> tuple[list[str], str]:
    """O botão "testar" da tela: manda um envio do tipo "teste" e mostra a
    resposta, SEM postar nada no grupo."""
    if rota.get("url") == DESTINO_BAIXA:
        try:
            from app.apps.analisesps import comprovantes, tarefas  # noqa: F401
            from app.apps.baixabradesco.core import processar_baixabradesco  # noqa: F401
        except Exception as e:  # noqa: BLE001
            return [], f"a aba Comprovantes ou a Baixa Bradesco não carregou neste servidor: {str(e)[:120]}"
        return [], "ok, a aba Comprovantes e a Baixa Bradesco estão carregadas (o teste não dá baixa em nada)"
    from . import robo_pasta
    if robo_pasta.eh_destino(rota.get("url")):
        return robo_pasta.testar(rota)
    if rota.get("url") == DESTINO_ROBO:
        try:
            from . import robo_bradesco
            bruto = robo_bradesco._ler(f"{robo_bradesco.pasta_do_robo()}/estado/status.json")
        except Exception as e:  # noqa: BLE001
            return [], f"não consegui ler o status do robô no Dropbox: {str(e)[:120]}"
        if not bruto:
            return [], "o Dropbox respondeu, mas não há estado/status.json na pasta do robô"
        from app.apps.analisesps.horario import agora
        return [robo_bradesco.texto_do_status(json.loads(bruto), agora())], "ok, o Dropbox do robô respondeu"
    corpo = {"versao": VERSAO, "token": rota["token"], "tipo": "teste", "msgId": f"teste-{int(time.time())}",
             "grupo": rota["grupo"], "grupoNome": rota.get("grupo_nome", ""), "texto": "teste da ponte"}
    return entregar(rota["url"], corpo, post=post, pausa=0)


# ---------------------------------------------------------------------------
# Destino "Baixa Bradesco"
# ---------------------------------------------------------------------------
FOTO_NAO_SERVE = ("📷 Foto não dá baixa: o robô só lê o *PDF do banco* (não há leitura de imagem). "
                  "Mande o comprovante em PDF, como o banco gera.")


# A FILA DA ABA COMPROVANTES (18/12/2026, tarde). Pedido do dono, no mesmo dia
# em que o grupo estreou: "seria interessante que o que enviarmos via grupo
# aparecer na aba comprovantes, pq lá temos gestão sobre o comprovante e tem
# histórico." Então o PDF do grupo não chama mais a Baixa Bradesco direto: entra
# na MESMA fila de quem arrasta o arquivo na aba Comprovantes do Análise de SPs —
# a linha aparece lá como "Aguardando a baixa", o resultado fica no histórico, o
# que não baixou vai para o Drive e tem "Baixar de novo". A cota do Google também
# passa a ser tratada por lá (espera o minuto virar e tenta de novo).
#
# Custo para o grupo: nada a mais na baixa (é a mesma chamada que a aba faz); a
# espera pelo resultado é 1 consulta ao banco a cada 20 s, só enquanto o envio
# daquele PDF não termina.
ESPERA_DO_RESULTADO_S = 40 * 60
INTERVALO_DA_CONSULTA_S = 20


def _por_na_fila(conteudo: bytes, nome: str, quem: str) -> int:
    """Abre o envio na aba Comprovantes e dispara o processamento. Devolve o
    número do envio. Separado para os testes trocarem por um dublê."""
    from app.apps.analisesps import comprovantes, tarefas
    lote_id = comprovantes.guardar(conteudo, nome, "", quem)
    # Se já houver outra atualização rodando, o disparo é recusado e o envio
    # entra sozinho quando ela terminar — igual a quem arrasta na aba.
    tarefas.disparar("comprovantes", disparo=quem or "WhatsApp")
    return lote_id


def _situacao_do_envio(lote_id: int) -> tuple[str, list[dict], str]:
    """(situação do envio, páginas, erro). Situação: ESPERANDO, RODANDO, PRONTO, FALHOU."""
    from app.apps.analisesps import comprovantes
    from app.apps.analisesps.db import consultar_um
    linha = consultar_um("SELECT situacao, erro FROM analisesps.comprovantes_lote WHERE id = ?",
                         (int(lote_id),))
    if not linha:
        return "SUMIU", [], ""
    if linha[0] not in ("PRONTO", "FALHOU"):
        return linha[0], [], ""
    return linha[0], comprovantes.itens_do_lote(lote_id), comprovantes.explicar_erro(linha[1]) or (linha[1] or "")


def resumo_do_envio(lote_id: int, situacao: str, itens: list[dict], erro: str = "") -> str:
    """O texto que volta ao grupo: uma linha por página, o que pede ação primeiro
    (a ordem já vem assim da aba)."""
    if situacao == "FALHOU" and not any(i.get("situacao") not in ("AGUARDANDO", "ERRO") for i in itens):
        return (f"❌ O envio nº {lote_id} parou: {erro[:200] or 'motivo não informado'}. "
                "Ele está na aba Comprovantes do Análise de SPs, com o botão para processar de novo.")
    icone = {"BAIXADO": "✅", "DUPLICADO": "☑️", "SEM_PAGAMENTO": "▫️"}
    linhas = [f"Envio nº {lote_id} — resultado (está na aba Comprovantes):"]
    for i in itens:
        partes = [f"pág. {i.get('pagina') or '?'}", i.get("rotulo") or i.get("situacao") or ""]
        if i.get("sp_id"):
            partes.append(f"SP {i['sp_id']}")
        if i.get("valor"):
            partes.append(str(i["valor"]))
        if i.get("recebedor"):
            partes.append(str(i["recebedor"])[:40])
        texto = " · ".join(p for p in partes if p)
        if i.get("situacao") not in ("BAIXADO", "DUPLICADO", "SEM_PAGAMENTO"):
            motivo = i.get("motivo_explicado") or i.get("motivo") or ""
            if motivo:
                texto += f" — {str(motivo)[:160]}"
        linhas.append(f"{icone.get(i.get('situacao'), '⚠️')} {texto}")
    if len(linhas) == 1:
        linhas.append("Nenhuma página voltou da baixa.")
    return "\n".join(linhas)


def _acompanhar(conexao: Any, ev: Any, rota: dict, lote_id: int, anotar: Callable,
                *, dormir: Callable | None = None, espera_s: int = ESPERA_DO_RESULTADO_S) -> None:
    """Espera o envio terminar e responde no grupo. Se o serviço reiniciar no
    meio, a resposta não vem — mas o envio segue na aba e termina por lá."""
    passado = 0
    while passado <= espera_s:
        situacao, itens, erro = _situacao_do_envio(lote_id)
        if situacao in ("PRONTO", "FALHOU"):
            conexao.responder(ev, resumo_do_envio(lote_id, situacao, itens, erro)[:4000], citar=False)
            contagem: dict = {}
            for i in itens:
                contagem[i.get("situacao")] = contagem.get(i.get("situacao"), 0) + 1
            anotar(rota["id"], f"baixa nº {lote_id}: {situacao.lower()} {contagem}"[:200])
            return
        if situacao == "SUMIU":
            anotar(rota["id"], f"baixa nº {lote_id}: o envio sumiu da aba")
            return
        (dormir or time.sleep)(INTERVALO_DA_CONSULTA_S)
        passado += INTERVALO_DA_CONSULTA_S
    conexao.responder(ev, f"⏳ O envio nº {lote_id} ainda está na fila. O resultado fica na aba "
                          "Comprovantes do Análise de SPs.", citar=False)
    anotar(rota["id"], f"baixa nº {lote_id}: ainda na fila depois de {espera_s // 60} min")


def para_a_baixa(conexao: Any, rota: dict, msg: dict, anotar: Callable[[int, str], None]) -> int | None:
    """Um comprovante do grupo → a fila da aba Comprovantes. Devolve o número
    do envio (None se não entrou). A espera pelo resultado é `_acompanhar`.

    O que a baixa faz é o mesmo de quando se arrasta o PDF na aba: acha a SP,
    baixa no Omie, marca a planilha, move o card, guarda no Dropbox. O mesmo PDF
    duas vezes não vira duas baixas (a Baixa Bradesco guarda a impressão digital
    de cada página já baixada)."""
    ev = msg.get("_evento")
    citar = bool(rota.get("citar"))
    if (msg.get("mime") or "") != "application/pdf":
        conexao.responder(ev, FOTO_NAO_SERVE, citar=citar)
        anotar(rota["id"], "foto recusada: só PDF dá baixa")
        return None
    try:
        arquivo = conexao.baixar(ev)
        nome = msg.get("nome_arquivo") or f"{msg.get('mensagem_id') or 'comprovante'}.pdf"
        quem = " · ".join(p for p in ("WhatsApp", rota.get("grupo_nome") or "grupo",
                                      msg.get("remetente_nome") or "") if p)[:120]
        lote_id = _por_na_fila(arquivo, nome, quem)
    except Exception as e:  # noqa: BLE001 — inclui o PDF recusado (protegido, vazio, grande demais)
        _falhou(conexao, ev, rota, anotar, e)
        return None
    conexao.responder(ev, f"📥 Recebido — envio nº {lote_id}, já na aba Comprovantes como "
                          "\"Aguardando a baixa\". Respondo aqui quando terminar.", citar=citar)
    anotar(rota["id"], f"baixa nº {lote_id}: na fila")
    return lote_id


def _falhou(conexao: Any, ev: Any, rota: dict, anotar: Callable, erro: Exception) -> None:
    logger.exception("Carteiro: a baixa falhou (%s)", rota.get("grupo"))
    anotar(rota["id"], f"baixa falhou: {type(erro).__name__}: {str(erro)[:150]}")
    try:
        conexao.responder(ev, f"❌ Não consegui dar baixa neste comprovante: {str(erro)[:200]}", citar=False)
    except Exception:  # noqa: BLE001
        logger.warning("Carteiro: nem a resposta de falha saiu", exc_info=True)
