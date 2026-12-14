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

Custo: procurar = 2 leituras ao Google (a coluna A e as linhas repetidas); limpar =
as mesmas 2, mais 1 conferência das linhas e 1 pedido de apagar (todas de uma vez).
"""
from __future__ import annotations

import logging

logger = logging.getLogger("analisesps.repetidas")

# O que tem de ser igual para a limpeza ser automática.
IGUAIS = ("credor", "documento", "valor")
# O que aparece na tela, para decidir de olho.
MOSTRAR = ("credor", "documento", "valor", "vencimento", "status_pgt", "agendado",
           "data_pagamento", "comprovante", "carimbo")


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


def _ler_repetidas(aba) -> list[dict]:
    """As linhas cujo número de SP aparece mais de uma vez, lidas inteiras."""
    from . import colunas
    from .credenciais import com_retry
    from .sincronizacao import faixas_continuas, lotes_de_faixas

    ids = com_retry(lambda: aba.col_values(colunas.COLS["id"].idx + 1))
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


def limpar(ids, quem: str = "") -> dict:
    """Apaga da planilha as linhas a mais das SPs `ids` — só das idênticas, relidas
    AGORA (não se confia no número de linha que a tela mostrou: a planilha pode ter
    mudado). Confere o número da SP em cada linha logo antes de apagar e apaga de
    baixo para cima, num pedido só."""
    from . import colunas
    from .credenciais import com_retry
    from .sincronizacao import _aba_sps

    pedidas = {str(i).strip() for i in ids or [] if str(i).strip()}
    if not pedidas:
        raise ValueError("Nenhuma SP escolhida.")
    aba = _aba_sps()
    grupos = [g for g in agrupar(_ler_repetidas(aba))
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
            raise RuntimeError(f"A planilha mudou enquanto eu conferia (linha {n}). "
                               "Nada foi apagado — procure de novo.")
    pedidos = [{"deleteDimension": {"range": {
        "sheetId": aba.id, "dimension": "ROWS", "startIndex": n - 1, "endIndex": n}}}
        for n in numeros]
    com_retry(lambda: aba.spreadsheet.batch_update({"requests": pedidos}))
    logger.warning("Análise de SPs: %s apagou %d linha(s) repetida(s) da SPsBD (%d SP(s)): %s",
                   quem or "?", len(numeros), len(grupos),
                   ", ".join(f"{alvo[n]}@{n}" for n in sorted(numeros)))
    return {"apagadas": len(numeros), "sps": len(grupos)}
