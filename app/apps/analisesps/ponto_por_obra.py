"""
PONTO POR OBRA — pessoas × dias, por obra e por período (31/12/2026). SÓ LEITURA.

Para o operador de IA do financeiro (e para o dono) comparar a ALIMENTAÇÃO cobrada
por uma obra com quem de fato trabalhou lá. A primeira regra de coerência do
catálogo, ditada pelo dono: "despesa de alimentação da obra deve bater com o ponto
do mesmo período" — e diferença NÃO é erro, é pergunta (engenheiro, supervisor e
terceirizado não batem ponto).

O que já existia e por que não bastava:
- o conector (`conector.consultas.pessoas_da_obra`) dá quem bateu ponto numa obra e
  quantos dias — mas UMA obra por vez, e sem a contagem por dia;
- o auxílio (`folha_auxilio`) calcula pessoa a pessoa, mês a mês, para pagar.
Aqui: todas as obras de uma vez (para achar a que foge da média) e, por obra, as
pessoas com os dias e quantas bateram em cada dia (para cruzar com a nota do
restaurante, que costuma vir por dia).

Lê `ponto.marcacoes`, `public.colaboradores` e `public.obras` — não muda nada no
ponto. "Batida válida" é a MESMA regra do conector (`BATIDA_VALIDA`), para os dois
números nunca divergirem. Uma pessoa conta UMA vez por dia, bata quantas vezes bater.
"""
from __future__ import annotations

import datetime as dt
import logging

logger = logging.getLogger("analisesps.ponto_por_obra")

TETO_DE_DIAS = 186      # meio ano por consulta: mais que isso é outra pergunta


class ErroDoPonto(RuntimeError):
    """Falha com mensagem pronta para a tela."""


def _regra_da_batida() -> str:
    from app.apps.conector.consultas import BATIDA_VALIDA
    return BATIDA_VALIDA


def periodo(de, ate) -> tuple:
    """O período conferido: padrão é o mês corrente até hoje."""
    hoje = dt.date.today()
    de = de or hoje.replace(day=1)
    ate = ate or hoje
    if ate < de:
        de, ate = ate, de
    if (ate - de).days + 1 > TETO_DE_DIAS:
        raise ErroDoPonto(f"Período longo demais: no máximo {TETO_DE_DIAS} dias por consulta.")
    return de, ate


def resumo(de=None, ate=None) -> dict:
    """Todas as obras com ponto no período: pessoas distintas, pessoa-dias, dias
    com batida e a média de pessoas por dia trabalhado."""
    from .db import consultar
    de, ate = periodo(de, ate)
    try:
        linhas = consultar(
            "SELECT ob.codigo, coalesce(ob.nome,''), count(DISTINCT m.colaborador_id), "
            "       count(DISTINCT (m.colaborador_id, m.data_referencia)), "
            "       count(DISTINCT m.data_referencia), max(m.data_referencia) "
            "  FROM ponto.marcacoes m JOIN public.obras ob ON ob.id = m.obra_id "
            f" WHERE m.data_referencia BETWEEN ? AND ? AND {_regra_da_batida()} "
            " GROUP BY ob.codigo, ob.nome ORDER BY ob.codigo", (de, ate))
    except Exception as e:  # noqa: BLE001 — "não consegui perguntar" ≠ "não há nada"
        logger.exception("Ponto por obra: não consegui ler o ponto")
        raise ErroDoPonto(f"Não consegui consultar o ponto: {e}") from e
    obras = []
    for codigo, nome, pessoas, pessoa_dias, dias, ultimo in linhas:
        obras.append({"obra": codigo, "nome": nome, "pessoas": pessoas,
                      "pessoa_dias": pessoa_dias, "dias_com_batida": dias,
                      "media_pessoas_dia": round(pessoa_dias / dias, 1) if dias else 0,
                      "ultimo_dia": ultimo})
    return {"de": de, "ate": ate, "obras": obras,
            "total_pessoa_dias": sum(o["pessoa_dias"] for o in obras)}


def detalhe(obra: str, de=None, ate=None) -> dict:
    """Uma obra: cada pessoa com os dias dela, e quantas pessoas em cada dia."""
    from .db import consultar
    de, ate = periodo(de, ate)
    codigo = (obra or "").strip()
    if not codigo:
        raise ErroDoPonto("Informe a obra.")
    regra = _regra_da_batida()
    try:
        pessoas = consultar(
            "SELECT c.nome, coalesce(cg.nome,''), count(DISTINCT m.data_referencia), "
            "       min(m.data_referencia), max(m.data_referencia) "
            "  FROM ponto.marcacoes m "
            "  JOIN public.obras ob ON ob.id = m.obra_id "
            "  JOIN public.colaboradores c ON c.id = m.colaborador_id "
            "  LEFT JOIN public.cargos cg ON cg.id = c.cargo_id "
            f" WHERE upper(ob.codigo) = upper(?) AND m.data_referencia BETWEEN ? AND ? AND {regra} "
            " GROUP BY c.nome, cg.nome ORDER BY count(DISTINCT m.data_referencia) DESC, c.nome",
            (codigo, de, ate))
        por_dia = consultar(
            "SELECT m.data_referencia, count(DISTINCT m.colaborador_id) "
            "  FROM ponto.marcacoes m JOIN public.obras ob ON ob.id = m.obra_id "
            f" WHERE upper(ob.codigo) = upper(?) AND m.data_referencia BETWEEN ? AND ? AND {regra} "
            " GROUP BY m.data_referencia ORDER BY m.data_referencia", (codigo, de, ate))
    except Exception as e:  # noqa: BLE001
        logger.exception("Ponto por obra: não consegui ler o ponto da obra %s", codigo)
        raise ErroDoPonto(f"Não consegui consultar o ponto: {e}") from e
    return {"obra": codigo.upper(), "de": de, "ate": ate,
            "pessoas": [{"nome": n, "cargo": cg, "dias": d, "primeiro": a, "ultimo": b}
                        for n, cg, d, a, b in pessoas],
            "por_dia": [{"data": d, "pessoas": q} for d, q in por_dia],
            "pessoa_dias": sum(q for _d, q in por_dia)}
