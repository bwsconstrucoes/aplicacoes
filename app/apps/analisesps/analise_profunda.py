"""
A ANÁLISE PROFUNDA DAS SPs — o bloco "[PROF …]" no fim da coluna AL (31/12/2026).

O operador de IA do financeiro grava, por SP, um bloco no FIM da coluna AL
("Análise IA") da SPsBD, separado do texto que já existe por " | " — sem apagar o
texto da IA de duplicidade. Decisão do dono: sem aba nem coluna nova na planilha.

    [PROF dd/mm vN #hash VEREDITO] achados curtos; pergunta ao dono: …; decisão: …; revisar em dd/mm

VEREDITO é OK, ATENÇÃO ou SUSPEITA; #hash são os 6 primeiros caracteres do SHA-1
da "impressão digital" da SP. Este módulo só LÊ: separa o texto antigo do bloco,
para a ficha mostrar os dois sem misturar e para a lista pôr o selo.

⚠️ O que este módulo garante para as outras partes da tela:
- o texto de duplicidade sai SEM o bloco — os números de SP que a ficha vira link
  ("lançamento(s) apontado(s)") saem só dele, nunca dos achados do bloco;
- o filtro de risco (`consultas.SQL_RISCO`) não é tocado: ele continua olhando a
  coluna inteira por "COM RISCO", que o bloco nunca contém.
"""
from __future__ import annotations

import re

MARCA = "[PROF"
SEPARADOR = " | "
VEREDITOS = {"OK": "ok", "ATENÇÃO": "atencao", "ATENCAO": "atencao", "SUSPEITA": "suspeita"}

# O cabeçalho entre colchetes: data, versão, impressão digital e veredito. Cada
# parte é opcional na LEITURA — bloco escrito torto aparece assim mesmo, com o
# que der para entender, em vez de sumir.
_CABECALHO = re.compile(
    r"\[PROF\s*(?P<data>\d{1,2}/\d{1,2})?\s*(?:v(?P<versao>\d+))?\s*"
    r"(?:#(?P<hash>[0-9A-Za-z]{4,12}))?\s*(?P<veredito>OK|ATEN[ÇC][ÃA]O|SUSPEITA)?\s*\]",
    re.IGNORECASE)
_REVISAR = re.compile(r"revisar em\s*(\d{1,2}/\d{1,2}(?:/\d{2,4})?)", re.IGNORECASE)


def separar(analise_ia) -> tuple[str, list[dict]]:
    """`(texto de antes, [blocos])` — os blocos na ordem em que aparecem.

    Cada bloco: {data, versao, hash, veredito, classe, achados, revisar, bruto}."""
    texto = str(analise_ia or "")
    inicio = texto.upper().find(MARCA)
    if inicio < 0:
        return texto.strip(), []
    antes = texto[:inicio].rstrip()
    if antes.endswith("|"):
        antes = antes[:-1].rstrip()
    blocos = []
    resto = texto[inicio:]
    # Cada "[PROF" começa um bloco; o separador " | " entre dois blocos sai.
    pedacos = re.split(r"\s*\|?\s*(?=\[PROF)", resto, flags=re.IGNORECASE)
    for pedaco in pedacos:
        pedaco = pedaco.strip().rstrip("|").strip()
        if not pedaco.upper().startswith(MARCA):
            continue
        m = _CABECALHO.match(pedaco)
        veredito = (m.group("veredito") or "").upper() if m else ""
        veredito = "ATENÇÃO" if veredito.startswith("ATEN") else veredito
        achados = pedaco[m.end():].strip() if m else pedaco[len(MARCA):].strip()
        revisar = _REVISAR.search(achados)
        blocos.append({
            "data": (m.group("data") if m else "") or "",
            "versao": (m.group("versao") if m else "") or "",
            "hash": (m.group("hash") if m else "") or "",
            "veredito": veredito,
            "classe": VEREDITOS.get(veredito, "sem"),
            "achados": achados,
            "revisar": revisar.group(1) if revisar else "",
            "bruto": pedaco,
        })
    return antes, blocos


def ultimo_bloco(analise_ia) -> dict | None:
    """O bloco mais recente (o último escrito), ou None."""
    _antes, blocos = separar(analise_ia)
    return blocos[-1] if blocos else None


def texto_sem_bloco(analise_ia) -> str:
    """A AL sem os blocos — o texto da IA de duplicidade, como era."""
    return separar(analise_ia)[0]
