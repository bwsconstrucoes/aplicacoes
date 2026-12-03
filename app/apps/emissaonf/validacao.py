# -*- coding: utf-8 -*-
"""
Validações pré-emissão da NFS-e.

  TETO DE VALOR: a nota não pode passar do Valor da Medição — nem individualmente,
  nem pela SOMA das notas já VÁLIDAS (slots A–E com status 'Válida').

  MÍNIMO OBRIGATÓRIO: confere o básico para emitir.

Devolve 'bloqueios' (impedem emitir) e 'avisos' (só alertam).
"""
from __future__ import annotations
import unicodedata
from datetime import datetime
from decimal import Decimal

from pipefy import _num
import pipefy_update as pf

CENT = Decimal("0.01")


def _parse_data_br(v):
    """Converte a data do card (DD/MM/YYYY ou YYYY-MM-DD) em date. None se vazia/inválida."""
    s = str(v or "").strip()
    if not s:
        return None
    for fmt in ("%d/%m/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def brl(v) -> str:
    s = f"{Decimal(str(v)):,.2f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def _dec_norm(v) -> Decimal:
    """Para valores que JÁ vêm normalizados pelo extrair_card (ex.: '336606.43')."""
    try:
        s = str(v).strip()
        return Decimal(s) if s else Decimal("0")
    except Exception:
        return Decimal("0")


def _dec_br(v) -> Decimal:
    """Para valores CRUS do Pipefy em formato BR (ex.: '110.124,91' / '110124,91')."""
    try:
        return Decimal(_num(v))
    except Exception:
        return Decimal("0")


def _norm(s) -> str:
    s = unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode()
    return s.upper().strip()


def slots_preenchidos(card: dict, ignorar_numero=None) -> list[dict]:
    """Slots A–E já preenchidos no card, com status/número/valor e flag 'valida'.
    Lê pelos field_id verificados em pipefy_update.CAMPOS_SLOT.
    Se 'ignorar_numero' for passado, esse nº (nota em substituição) não conta como válido."""
    # ⚠️ A nota a ignorar casa pelo SEQUENCIAL, não pelo texto. No padrão nacional
    # o slot guarda os 13 dígitos (ano + sequencial, ex.: 2600000003377) e quem
    # digita o número costuma ter o curto na mão (3377). Comparando texto, o curto
    # nunca batia: a nota substituída continuava contando no teto e a emissão era
    # barrada por "a soma das válidas excede o Valor da Medição" — com o dono sem
    # ter como adivinhar que o problema era o formato do número.
    import substituicao as _sub
    por_id = card.get("campos_por_id", {}) or {}
    ign = _sub._chave_numero(ignorar_numero) if ignorar_numero else None
    out = []
    for s in "ABCDE":
        f = pf.CAMPOS_SLOT[s]
        status = (por_id.get(f["status"]) or "").strip()
        if not status:
            continue
        numero = (por_id.get(f["numero"]) or "").strip()
        valida = _norm(status).startswith("VALID")   # 'Válida'
        if ign and _sub._chave_numero(numero) == ign:
            valida = False                            # nota em substituição: não conta no teto
        out.append({
            "slot": s,
            "status": status,
            "numero": numero,
            "valor": _dec_br(por_id.get(f["valor"])),
            "valida": valida,
        })
    return out


def checar(card: dict, r, ignorar_numero=None) -> dict:
    cap = _dec_norm(card.get("valor_medicao"))
    atual = Decimal(str(getattr(r, "valor_total", 0) or 0))
    slots = slots_preenchidos(card, ignorar_numero=ignorar_numero)
    ja_valido = sum((x["valor"] for x in slots if x["valida"]), Decimal("0"))
    total = ja_valido + atual

    bloqueios, avisos = [], []

    # ---- teto de valor ----
    if cap <= 0:
        avisos.append("Valor da Medição não informado no card — não dá para conferir o teto de valor.")
    else:
        if atual > cap + CENT:
            bloqueios.append(
                f"Valor desta nota (R$ {brl(atual)}) é MAIOR que o Valor da Medição (R$ {brl(cap)}).")
        if total > cap + CENT:
            bloqueios.append(
                f"Soma das notas válidas (R$ {brl(ja_valido)}) + esta (R$ {brl(atual)}) "
                f"= R$ {brl(total)} excede o Valor da Medição (R$ {brl(cap)}).")

    # ---- mínimo obrigatório para emitir ----
    if atual <= 0:
        bloqueios.append("Valor da nota está zerado (confira 'Valor Parcial' / 'Valor da Medição').")
    emi = _norm(card.get("emissao_nf"))
    if "PARCIAL" in emi and _dec_norm(card.get("valor_parcial")) <= 0:
        bloqueios.append("Emissão PARCIAL exige o campo 'Valor Parcial' preenchido.")
    eh_substituicao = bool(ignorar_numero)
    if not _norm(card.get("tipo_medicao")):
        if eh_substituicao:
            avisos.append("Substituição: 'Tipo de Medição' está vazio no card (foi limpo após a emissão "
                          "anterior) — o cálculo está usando o PADRÃO (COM dedução). Confira abaixo se as "
                          "retenções batem com a nota substituída; se ela era 'SEM DEDUÇÃO', me avise.")
        else:
            bloqueios.append("'Tipo de Medição' é obrigatório e está vazio.")
    if not _norm(card.get("banco")) and not eh_substituicao:
        bloqueios.append("'Banco para Recebimento' é obrigatório e está vazio.")

    # ---- o tomador não pode ser a própria BWS ----
    # ⚠️ **Isto aconteceu, e custou imposto.** Em dezembro/2026 uma nota saiu com o
    # CNPJ da BWS no lugar do CNPJ do cliente: o tomador ficou sendo a própria
    # empresa. A consequência não é cosmética — o ISS foi cobrado pelo município
    # onde a BWS é estabelecida, e o órgão pagador (Goiânia) não percebeu. A nota
    # teve de ser cancelada e refeita.
    #
    # Nota em que o prestador e o tomador são a mesma pessoa é SEMPRE erro de
    # digitação, não existe caso legítimo — então barra, não avisa.
    try:
        from el_nfse_nacional import DadosDPS as _DadosDPS
        _prest = "".join(c for c in _DadosDPS.prest_cnpj if c.isdigit())
    except Exception:
        _prest = ""
    _toma = "".join(c for c in str(card.get("cnpj_contratante") or "") if c.isdigit())
    if _prest and _toma and _toma == _prest:
        bloqueios.append(
            "O CNPJ do tomador é o da PRÓPRIA BWS — a nota sairia com a empresa "
            "tomando serviço de si mesma. Isso faz o ISS ser cobrado pelo município "
            "da BWS, e não pelo do cliente. Corrija o CNPJ do contratante no card.")

    # ---- os campos que a conclusão LIMPA, numa REEMISSÃO ----
    # ⚠️ Card que já teve nota tem doze campos de entrada apagados pela conclusão.
    # Dois deles BARRAM a emissão e a pessoa vê o motivo (Tipo de Medição, Banco).
    # O 'Valor BDI Diferenciado' é o perigoso: vazio ele não barra nada — só faz as
    # bases de INSS e ISS saírem MAIORES, e as retenções vão a mais em silêncio.
    # Foi o que custou R$ 85 mil de retenção errada em 09/11/2026, por outro
    # caminho. Aqui o aviso é barato; a conta errada não é.
    if slots and _dec_norm(card.get("bdi")) <= 0:
        avisos.append(
            "Este card JÁ TEVE nota, e a conclusão anterior apagou o 'Valor BDI "
            "Diferenciado'. Se esta medição tem BDI diferenciado, preencha no card "
            "antes de emitir: sem ele as bases de INSS e ISS saem MAIORES e as "
            "retenções vão a mais. Se esta medição não tem BDI diferenciado, ignore "
            "este aviso.")

    # ---- coerência do período da medição ----
    p_ini = _parse_data_br(card.get("periodo_ini"))
    p_fim = _parse_data_br(card.get("periodo_fim"))
    if p_ini and p_fim and p_fim < p_ini:
        bloqueios.append(
            f"Período da medição incoerente: o término ({card.get('periodo_fim')}) é ANTERIOR "
            f"ao início ({card.get('periodo_ini')}). Corrija as datas no card antes de emitir.")

    return {
        "ok": not bloqueios,
        "bloqueios": bloqueios,
        "avisos": avisos,
        "cap": cap,
        "ja_valido": ja_valido,
        "atual": atual,
        "total": total,
        "restante": (cap - ja_valido) if cap > 0 else None,
        "slots": slots,
    }
