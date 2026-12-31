"""Linhas REPETIDAS na SPsBD — a mesma SP (o mesmo card) em duas ou três linhas
(04/12/2026).

O dono: *"houve algum problema na alimentação da planilha. Imagino que algum problema
no Make.com fez a alimentação dela triplicar ou duplicar. Mesma pessoa, mesmo card e
mesmo valor. Seria interessante poder detectar e limpar essa falha."*

⚠️ POR QUE ISSO ATRAPALHA, além da bagunça: a cópia do sistema guarda UMA linha por
SP (a última lida vence), então a repetição só existe na planilha — e é lá que ela
morde. A baixa de comprovantes pode achar duas linhas para o mesmo pagamento, e o
"Pago" gravado numa delas deixa a outra como "Pagar".

O QUE CONTA COMO REPETIDA: o mesmo número de SP (coluna A — o número do card) em mais
de uma linha. Ela só é LIMPA quando as linhas têm o mesmo credor, o mesmo CPF/CNPJ e o
mesmo valor; se alguma coisa difere, a tela mostra e não mexe — aí é olho de gente.

QUAL LINHA FICA: a que andou mais (paga, com comprovante, agendada, com data de
pagamento); no empate, a de cima. As outras são APAGADAS da planilha.

⚠️ APAGAR LINHA NÃO SE REPETE ÀS CEGAS (25/12/2026). O pedido vai pelo NÚMERO da
linha. Se o Google apaga e mesmo assim responde erro, mandar de novo apaga outras
linhas, porque as de baixo já subiram. Por isso o pedido vai UMA vez só; sem resposta
clara, a coluna A é relida para saber o que aconteceu. Não sair apagado é barato: a
pessoa clica de novo e tudo é procurado do zero.

Custo: procurar = 2 leituras ao Google (a coluna A e as linhas repetidas); limpar =
as mesmas 2, mais 1 conferência das linhas, 1 pedido de apagar (todas de uma vez) e
1 leitura da coluna A no fim, para provar que só saiu o que devia.
"""
from __future__ import annotations

import logging
import threading
import time
from collections import Counter

logger = logging.getLogger("analisesps.repetidas")

# O que tem de ser igual para a limpeza ser automática.
IGUAIS = ("credor", "documento", "valor")
# O que aparece na tela, para decidir de olho.
MOSTRAR = ("credor", "documento", "valor", "vencimento", "status_pgt", "agendado",
           "data_pagamento", "comprovante", "carimbo")

# Sem resposta clara, a planilha pode ainda estar apagando: conferir cedo demais diria
# "não apagou".
ESPERA_ANTES_DE_CONFERIR_S = 5.0

# Dois cliques seguidos apagariam duas vezes pelos mesmos números de linha.
_limpando = threading.Lock()


class LimpezaIncerta(Exception):
    """O pedido de apagar SAIU e o resultado não é o esperado — nunca dizer "nada foi
    apagado" por causa deste erro."""


def _igual(a, b) -> bool:
    return " ".join(str(a or "").split()).upper() == " ".join(str(b or "").split()).upper()


def _andou(linha: dict) -> tuple:
    """Quanto a linha andou: a que mais andou é a que fica."""
    return ((linha.get("status_pgt") or "").strip().lower() == "pago",
            bool((linha.get("comprovante") or "").strip()),
            bool((linha.get("data_pagamento") or "").strip()),
            bool((linha.get("agendado") or "").strip()))


def agrupar(linhas: list) -> list[dict]:
    """PURA. `linhas`: `[{"linha": n, "id": …, <colunas>}]`. Devolve um grupo por SP
    repetida: `{"id", "linhas", "fica", "saem", "identicas", "difere"}`."""
    por_id: dict = {}
    for l in linhas:
        if l.get("id"):
            por_id.setdefault(l["id"], []).append(l)
    grupos = []
    for sp_id, delas in por_id.items():
        if len(delas) < 2:
            continue
        delas = sorted(delas, key=lambda l: l["linha"])
        difere = [c for c in IGUAIS if not all(_igual(l.get(c), delas[0].get(c)) for l in delas)]
        fica = max(delas, key=lambda l: (_andou(l), -l["linha"]))
        grupos.append({"id": sp_id, "linhas": delas, "fica": fica["linha"],
                       "saem": [l["linha"] for l in delas if l["linha"] != fica["linha"]],
                       "identicas": not difere, "difere": difere})
    grupos.sort(key=lambda g: g["linhas"][0]["linha"])
    return grupos


def _ler_ids(aba) -> list:
    """A coluna A inteira, na ordem da planilha (a posição 0 é a linha 1)."""
    from . import colunas
    from .credenciais import com_retry
    return com_retry(lambda: aba.col_values(colunas.COLS["id"].idx + 1))


def _contar(ids) -> Counter:
    """Quantas linhas cada SP tem."""
    from . import colunas
    return Counter(sp for sp in (str(i or "").strip()
                                 for i in ids[colunas.PRIMEIRA_LINHA_DADOS - 1:]) if sp)


def _ler_repetidas(aba, ids=None) -> list[dict]:
    """As linhas cujo número de SP aparece mais de uma vez, lidas inteiras."""
    from . import colunas
    from .credenciais import com_retry
    from .sincronizacao import faixas_continuas, lotes_de_faixas

    ids = _ler_ids(aba) if ids is None else ids
    vistos: dict = {}
    for numero in range(colunas.PRIMEIRA_LINHA_DADOS, len(ids) + 1):
        sp_id = str(ids[numero - 1] or "").strip()
        if sp_id:
            vistos.setdefault(sp_id, []).append(numero)
    numeros = sorted(n for ns in vistos.values() if len(ns) > 1 for n in ns)
    saida = []
    for lote in lotes_de_faixas(faixas_continuas(numeros)):
        faixas = [f"A{a}:{colunas.ULTIMA_LETRA}{b}" for a, b in lote]
        blocos = com_retry(lambda f=faixas: aba.batch_get(f))
        for (a, _b), bloco in zip(lote, blocos):
            for deslocamento, valores in enumerate(bloco or []):
                registro = colunas.linha_para_dicionario(valores)
                registro["linha"] = a + deslocamento
                saida.append(registro)
    return [r for r in saida if r["linha"] in set(numeros)]


def procurar() -> dict:
    """`{"grupos": [...], "linhas_a_mais": n, "a_limpar": n}` — só lê."""
    from .sincronizacao import _aba_sps
    grupos = agrupar(_ler_repetidas(_aba_sps()))
    return {"grupos": grupos,
            "linhas_a_mais": sum(len(g["saem"]) for g in grupos),
            "a_limpar": sum(len(g["saem"]) for g in grupos if g["identicas"])}


def _recusado_com_certeza(e: Exception) -> bool:
    """4xx: o Google recusou ANTES de executar. Qualquer outro erro é dúvida."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    return status is not None and 400 <= status < 500 and status != 408


def _apagar_uma_vez(aba, numeros) -> Exception | None:
    """Manda o pedido de apagar UMA vez. Devolve o erro quando não dá para saber se o
    Google executou; recusa certa sobe direto."""
    from app.apps.emissaonf import gspread_retry
    pedidos = [{"deleteDimension": {"range": {
        "sheetId": aba.id, "dimension": "ROWS", "startIndex": n - 1, "endIndex": n}}}
        for n in numeros]
    try:
        # prazo(0) desliga a insistência que o gspread faz por dentro.
        with gspread_retry.prazo(0):
            aba.spreadsheet.batch_update({"requests": pedidos})
        return None
    except Exception as e:  # noqa: BLE001 — a API tem erro de vários tipos
        if _recusado_com_certeza(e):
            raise RuntimeError("o Google recusou o pedido. Espere um minuto e tente "
                               f"de novo. ({str(e)[:120]})") from e
        logger.warning("Análise de SPs: sem resposta clara do Google ao apagar linhas "
                       "repetidas (%s: %s) — vou conferir, não repetir.",
                       type(e).__name__, str(e)[:120])
        time.sleep(ESPERA_ANTES_DE_CONFERIR_S)
        return e


def _conferir_resultado(aba, antes: Counter, saem: Counter, duvida) -> None:
    """Relê a coluna A e prova que saiu só o que devia sair."""
    try:
        depois = _contar(_ler_ids(aba))
    except Exception as e:  # noqa: BLE001
        raise LimpezaIncerta(
            "O pedido de apagar foi enviado, mas não consegui reler a planilha para "
            "conferir. Procure de novo daqui a um minuto antes de limpar outra vez.") from e
    sumiram = sorted(sp for sp, n in antes.items() if depois[sp] < n - saem[sp])
    if sumiram:
        logger.error("Análise de SPs: a limpeza de repetidas deixou SP com linha a "
                     "menos: %s", ", ".join(sumiram))
        raise LimpezaIncerta(
            f"ATENÇÃO: ficou faltando linha destas SPs na planilha: {', '.join(sumiram[:20])}"
            f"{' e outras' if len(sumiram) > 20 else ''}. A planilha mudou durante a "
            "limpeza. Recupere em Arquivo › Histórico de versões, no Google.")
    if any(depois[sp] > antes[sp] - n for sp, n in saem.items()):
        if duvida is not None:
            raise RuntimeError("o Google falhou e as linhas continuam lá. Tente de novo.")
        raise LimpezaIncerta("O Google confirmou a limpeza, mas ainda há linha repetida "
                             "das SPs marcadas. Procure de novo.")


def limpar(ids, quem: str = "") -> dict:
    """Apaga da planilha as linhas a mais das SPs `ids` — só das idênticas, relidas
    AGORA (não se confia no número de linha que a tela mostrou: a planilha pode ter
    mudado). Confere o número da SP em cada linha logo antes de apagar, apaga de
    baixo para cima num pedido só, e relê a planilha para provar o resultado.

    `RuntimeError`/`ValueError` = nada foi apagado. `LimpezaIncerta` = pode ter sido."""
    if not _limpando.acquire(blocking=False):
        raise RuntimeError("já há uma limpeza em andamento. Espere ela terminar.")
    try:
        return _limpar(ids, quem)
    finally:
        _limpando.release()


def _limpar(ids, quem: str) -> dict:
    from . import colunas
    from .credenciais import com_retry
    from .sincronizacao import _aba_sps

    pedidas = {str(i).strip() for i in ids or [] if str(i).strip()}
    if not pedidas:
        raise ValueError("Nenhuma SP escolhida.")
    aba = _aba_sps()
    coluna = _ler_ids(aba)
    antes = _contar(coluna)
    grupos = [g for g in agrupar(_ler_repetidas(aba, coluna))
              if g["id"] in pedidas and g["identicas"]]
    alvo = {n: g["id"] for g in grupos for n in g["saem"]}
    if not alvo:
        return {"apagadas": 0, "sps": 0}
    # A conferência: cada linha ainda tem o número de SP esperado?
    letra = colunas.COLS["id"].letra
    numeros = sorted(alvo, reverse=True)
    lidos = com_retry(lambda: aba.batch_get([f"{letra}{n}" for n in numeros]))
    for n, bloco in zip(numeros, lidos):
        atual = str(bloco[0][0]).strip() if bloco and bloco[0] else ""
        if atual != alvo[n]:
            raise RuntimeError(f"a planilha mudou enquanto eu conferia (linha {n}). "
                               "Procure de novo.")
    duvida = _apagar_uma_vez(aba, numeros)
    _conferir_resultado(aba, antes, Counter(alvo.values()), duvida)
    logger.warning("Análise de SPs: %s apagou %d linha(s) repetida(s) da SPsBD (%d SP(s)): %s",
                   quem or "?", len(numeros), len(grupos),
                   ", ".join(f"{alvo[n]}@{n}" for n in sorted(numeros)))
    return {"apagadas": len(numeros), "sps": len(grupos)}
