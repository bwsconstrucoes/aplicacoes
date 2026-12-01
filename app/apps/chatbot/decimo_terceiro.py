# -*- coding: utf-8 -*-
"""
chatbot/decimo_terceiro.py
O contracheque do 13º salário — comum aos dois robôs (Telegram e WhatsApp).

Pedido do dono em 01/12/2026: *"Quero que os robôs de contracheque (Telegram e
WhatsApp) entreguem o contracheque do 13º."* Até aqui o robô procurava
`ano.mês.pdf` e recusava o mês 13 — não havia como pedir.

⚑ O CONTRACHEQUE DO MÊS NÃO PASSA POR AQUI, e de propósito: ele continua no
caminho de sempre (`paystub.parsear_competencia` + `dropbox_client.baixar_pdf`).
Este módulo só entra quando o pedido é do 13º, e os robôs perguntam a ele
ANTES de tentar ler o pedido como mês.

OS NOMES NA PASTA (a mesma: BWS DP › FOLHA DE PAGAMENTO › CONTRACHEQUES):

    2026.13.pdf      o 13º num arquivo só (parcela única)
    2026.13-1.pdf    1ª parcela (adiantamento)
    2026.13-2.pdf    2ª parcela

Tolerância, porque o dono descreveu `2026.13.pdf` como "parcela única ou 2ª
parcela": se existir `2026.13-1.pdf` e, em vez de `2026.13-2.pdf`, existir
`2026.13.pdf`, este vale como 2ª parcela.

CUSTO: decidir o que existe é UMA listagem da pasta no Dropbox, guardada por
5 minutos. O menu do contracheque só lista a pasta de novembro a março (a
época do 13º); de abril a outubro ele não custa nada a mais do que antes.
Quem digitar "13/2026" fora dessa época é atendido do mesmo jeito.
"""

from __future__ import annotations

import datetime as dt
import logging
import re
import threading
import time
import unicodedata

logger = logging.getLogger(__name__)

ROTULOS = {"unica": "13º salário", "1": "1ª parcela (adiantamento)", "2": "2ª parcela"}
CACHE_SEGUNDOS = 5 * 60
MESES_DO_MENU = (11, 12, 1, 2, 3)

_cache = {"em": 0.0, "nomes": None}
_trava = threading.Lock()


class PastaIndisponivel(Exception):
    """O Dropbox não respondeu à listagem — diferente de "não tem o arquivo"."""


# ---------------------------------------------------------------------------
# O PEDIDO: "13/2026", "13º 2026", "décimo terceiro 2026", "13-1/2026"…
# ---------------------------------------------------------------------------
def _sem_acento(texto: str) -> str:
    t = unicodedata.normalize("NFD", (texto or "").strip().lower())
    return "".join(c for c in t if unicodedata.category(c) != "Mn")


_MARCA_13 = re.compile(r"(?<![\d])13\s*(?:º|°|ª|o\b|a\b)?(?![\d])")
_EXTENSO = re.compile(r"decimo\s*(?:terceiro|3\s*(?:º|°|o)?)\b")


def parsear(texto: str) -> dict | None:
    """O pedido é do 13º? Devolve {"ano": int|None, "parcela": "1"|"2"|None},
    ou None quando não é (e aí o robô segue o caminho do mês)."""
    # "º", "°" e "ª" não se decompõem no NFD: chegam aqui como vieram.
    t = _sem_acento(texto)
    if not (_MARCA_13.search(t) or _EXTENSO.search(t)):
        return None
    # Um pedido de MÊS que tem "13" no meio não é 13º: o texto precisa ser
    # curto e não trazer outro mês ("12/2026"). O "-1" de "13-1/2026" é a
    # parcela, não o mês — por isso o mês não pode vir depois de hífen.
    if len(t) > 60 or re.search(r"(?<![\d-])(0?[1-9]|1[0-2])\s*/\s*(20)?\d{2}\b", t):
        return None

    ano = None
    m = re.search(r"\b(20\d{2})\b", t)
    if m:
        ano = int(m.group(1))
    else:
        m = re.search(r"13\s*(?:-\s*[12]\s*)?/\s*(\d{2})\b", t)
        if m:
            ano = 2000 + int(m.group(1))
    if ano is not None and not 2020 <= ano <= 2100:
        return None

    parcela = None
    m = re.search(r"13\s*-\s*([12])(?!\d)", t)
    if m:
        parcela = m.group(1)
    elif re.search(r"(\b1\s*[aªº°]|\bprimeira)\s*parcela\b|\badiantamento\b", t):
        parcela = "1"
    elif re.search(r"(\b2\s*[aªº°]|\bsegunda)\s*parcela\b", t):
        parcela = "2"
    return {"ano": ano, "parcela": parcela}


def parsear_parcela(texto: str) -> str | None:
    """A resposta à pergunta "qual parcela?": "1", "2" ou None."""
    t = _sem_acento(texto)
    if re.fullmatch(r"\s*1\s*[aªº°]?\s*(parcela)?\s*", t) or re.search(r"primeira|adiantamento", t):
        return "1"
    if re.fullmatch(r"\s*2\s*[aªº°]?\s*(parcela)?\s*", t) or re.search(r"segunda", t):
        return "2"
    return None


# ---------------------------------------------------------------------------
# O QUE EXISTE NA PASTA
# ---------------------------------------------------------------------------
def _nomes_na_pasta() -> list[str]:
    with _trava:
        if _cache["nomes"] is not None and time.time() - _cache["em"] < CACHE_SEGUNDOS:
            return _cache["nomes"]
    from . import dropbox_client
    nomes = dropbox_client.listar_nomes()          # levanta se o Dropbox falhar
    with _trava:
        _cache.update(em=time.time(), nomes=nomes)
    return nomes


def limpar_cache() -> None:
    with _trava:
        _cache.update(em=0.0, nomes=None)


def opcoes_do_ano(ano: int, nomes: list[str] | None = None) -> dict[str, str]:
    """{"unica"|"1"|"2": nome do arquivo sem .pdf} do 13º deste ano."""
    try:
        nomes = nomes if nomes is not None else _nomes_na_pasta()
    except Exception as e:  # noqa: BLE001
        raise PastaIndisponivel(str(e)) from e
    tem = {n.lower() for n in nomes}
    base = f"{ano:04d}.13"
    um, dois, unica = f"{base}-1", f"{base}-2", base
    if um in tem or dois in tem:
        opcoes = {}
        if um in tem:
            opcoes["1"] = um
        if dois in tem:
            opcoes["2"] = dois
        elif unica in tem:
            opcoes["2"] = unica           # "2026.13.pdf" = 2ª parcela, quando a 1ª veio separada
        return opcoes
    return {"unica": unica} if unica in tem else {}


def ano_padrao(hoje: dt.date, nomes: list[str] | None = None) -> int:
    """Pedido sem ano ("13º"): o do ano corrente; de janeiro a março, se o do
    ano corrente ainda não existe, o do ano passado."""
    if hoje.month <= 3:
        try:
            if not opcoes_do_ano(hoje.year, nomes) and opcoes_do_ano(hoje.year - 1, nomes):
                return hoje.year - 1
        except PastaIndisponivel:
            pass
    return hoje.year


def linhas_do_menu(hoje: dt.date | None = None) -> str:
    """As linhas do 13º para a pergunta "Para qual competência?" — só o que
    EXISTE na pasta (pedido dele: "para não oferecer o que não existe").
    Vazio fora da época ou se o Dropbox não responder: o menu do mês segue
    igual."""
    hoje = hoje or dt.date.today()
    if hoje.month not in MESES_DO_MENU:
        return ""
    anos = [hoje.year] + ([hoje.year - 1] if hoje.month <= 3 else [])
    linhas = []
    try:
        for ano in anos:
            if opcoes_do_ano(ano):
                linhas.append(f"• `13/{ano}` — 13º salário\n")
    except PastaIndisponivel as e:
        logger.warning("[13º] pasta do Dropbox indisponível no menu: %s", e)
        return ""
    return "".join(linhas)


# ---------------------------------------------------------------------------
# A DECISÃO: entregar, perguntar a parcela, ou dizer que ainda não está
# ---------------------------------------------------------------------------
def indisponivel(ano: int, parcela: str | None = None) -> str:
    if parcela in ("1", "2"):
        return f"ℹ️ A {ROTULOS[parcela].split(' (')[0]} do 13º de {ano} ainda não está disponível."
    return f"ℹ️ O contracheque do 13º de {ano} ainda não está disponível."


def pergunta_da_parcela(ano: int, opcoes: dict) -> str:
    linhas = "".join(f"*{k}* — {ROTULOS[k]}\n" for k in ("1", "2") if k in opcoes)
    return f"📄 O 13º de {ano} saiu em duas parcelas. Qual você quer?\n\n{linhas}\nResponda *1* ou *2*."


def resolver(pedido: dict, hoje: dt.date | None = None) -> dict:
    """{"acao": "entregar", "ano", "parcela", "arquivo"} |
       {"acao": "perguntar", "ano", "opcoes", "texto"} |
       {"acao": "responder", "texto"}  (indisponível, ou pasta fora do ar)."""
    hoje = hoje or dt.date.today()
    try:
        ano = pedido.get("ano") or ano_padrao(hoje)
        opcoes = opcoes_do_ano(ano)
    except PastaIndisponivel as e:
        logger.warning("[13º] pasta do Dropbox indisponível: %s", e)
        return {"acao": "responder",
                "texto": "⚠️ Não consegui consultar a pasta dos contracheques agora. Tente de novo em instantes."}
    if not opcoes:
        return {"acao": "responder", "texto": indisponivel(ano)}
    parcela = pedido.get("parcela")
    if parcela:
        if parcela in opcoes:
            return {"acao": "entregar", "ano": ano, "parcela": parcela, "arquivo": opcoes[parcela]}
        if "unica" in opcoes:
            return {"acao": "entregar", "ano": ano, "parcela": "unica", "arquivo": opcoes["unica"]}
        return {"acao": "responder", "texto": indisponivel(ano, parcela)}
    if len(opcoes) == 1:
        chave, arquivo = next(iter(opcoes.items()))
        return {"acao": "entregar", "ano": ano, "parcela": chave, "arquivo": arquivo}
    return {"acao": "perguntar", "ano": ano, "opcoes": opcoes, "texto": pergunta_da_parcela(ano, opcoes)}


# ---------------------------------------------------------------------------
# OS TEXTOS DA ENTREGA — "13º salário 2026", nunca "13/2026" (pedido dele)
# ---------------------------------------------------------------------------
def titulo(ano: int, parcela: str | None) -> str:
    base = f"13º salário {ano}"
    return base if parcela in (None, "unica") else f"{base} — {ROTULOS[parcela]}"


def nome_do_arquivo(ano: int, parcela: str | None, nome: str) -> str:
    sufixo = "" if parcela in (None, "unica") else f"_{parcela}ª_parcela"
    return f"Contracheque_13º_salário_{ano}{sufixo}_{(nome or 'Colaborador')[:15].replace(' ', '_')}.pdf"


def legenda(ano: int, parcela: str | None, nome: str) -> str:
    return f"📄 Contracheque {titulo(ano, parcela)} — {(nome or 'Colaborador').title()}"


def aguarde(ano: int, parcela: str | None) -> str:
    return f"⏳ Buscando contracheque do *{titulo(ano, parcela)}*...\nAguarde. 🔍"


def nao_achado_no_arquivo(ano: int, parcela: str | None) -> str:
    return (f"❌ Seu contracheque do *{titulo(ano, parcela)}* não foi localizado no arquivo.\n\n"
            "Entre em contato com o RH.")


def recortar(arquivo: str, cpf: str) -> tuple[bytes | None, str]:
    """Baixa o arquivo do 13º e recorta o contracheque deste CPF.
    Devolve (bytes, "") ou (None, "sem_arquivo" | "sem_cpf")."""
    from . import dropbox_client, paystub
    pdf = dropbox_client.baixar_arquivo(arquivo)
    if not pdf:
        return None, "sem_arquivo"
    try:
        recorte = paystub.extrair_contracheque_por_cpf(pdf, cpf)
    finally:
        del pdf
    return (recorte, "") if recorte else (None, "sem_cpf")
