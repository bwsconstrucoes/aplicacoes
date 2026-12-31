# -*- coding: utf-8 -*-
"""
A CONFERÊNCIA DA FOLHA COM O PONTO — faltas e horas (31/12/2026, migração 062).

O dono: *"um comparador que confirme que todas as faltas, todas as horas foram aplicadas"*. E onde: *"acho melhor
em análise sps"*, ao lado da folha analítica que já é importada aqui. A tela abre sozinha depois de importar a
analítica de fim de mês, confere, e o resultado FICA GUARDADO com a folha (o dono: *"essa tela fica salva?"*).

De um lado, a analítica guardada (`folha_analitica_guardada.lida`). Do outro, o que mandamos à contabilidade: os
arquivos que forem juntados (se o .ps foi editado antes de ir — gente recusada pelo Fortes tirada, por exemplo —,
só ele é a verdade) e, o que não vier, gerado agora pelo fechamento do ponto daquela competência. A REGRA mora no
ponto (`ponto/core/conferencia_folha.py`), que é quem sabe o que foi mandado.

A OBRA de cada pessoa não é conferida aqui: é a tela "Centros de custo" da mesma folha (11/11/2026).
"""
from __future__ import annotations

import json
import logging

logger = logging.getLogger("analisesps.folha")


class ErroDaConferencia(RuntimeError):
    """A frase vai inteira para a tela."""


def pronto() -> bool:
    from .db import tem_coluna
    return tem_coluna("folha_conferencia_ponto", "resultado")


def conferir(folha: dict, arquivos: list | None = None, quem: str = "") -> dict:
    """Confere e GUARDA (substitui a anterior da mesma competência e tipo). `arquivos`: [(nome, bytes)]."""
    from app.apps.ponto.core import conferencia_folha as cf, relatorios
    from . import folha_analitica_guardada as fag
    from .db import conexao
    if not pronto():
        raise ErroDaConferencia('Atualização do banco da conferência não aplicada. Clique em "Aplicar '
                                'atualizações do banco" em Configurações.')
    lida = fag.lida(folha["ano"], folha["mes"], folha["tipo"])
    if lida is None:
        raise ErroDaConferencia("Esta folha ainda não tem a folha analítica importada — é nela que estão as faltas "
                                "e as horas de cada pessoa. Importe a analítica (\"Folha de Pagamento\") primeiro.")
    competencia = f"{int(folha['ano']):04d}-{int(folha['mes']):02d}"
    sep = cf.separar(list(arquivos or []))
    try:
        enviados, origem = cf.enviados_de(sep, lambda: cf.gerar_do_fechamento(competencia, quem))
    except relatorios.Ocupado as e:
        raise ErroDaConferencia(f"O ponto está montando outro relatório agora — {e}") from e
    r = cf.conferir(lida, enviados)
    r["origem"] = origem
    r["ignorados"] = [x for x in sep["ignorados"]] + (
        ["a folha analítica enviada foi ignorada: vale a que já está importada nesta folha"]
        if sep.get("analitica") is not None else [])
    with conexao() as conn:
        conn.execute("DELETE FROM analisesps.folha_conferencia_ponto WHERE ano = ? AND mes = ? AND tipo = ?",
                     (folha["ano"], folha["mes"], folha["tipo"]))
        conn.execute("INSERT INTO analisesps.folha_conferencia_ponto (ano, mes, tipo, feito_por, resultado) "
                     "VALUES (?,?,?,?,?)",
                     (folha["ano"], folha["mes"], folha["tipo"], str(quem or "")[:120],
                      json.dumps(r, ensure_ascii=False, default=str)))
        conn.commit()
    logger.info("Folha: conferência com o ponto de %s (%s) por %s — %d divergência(s)", r["competencia"],
                folha["tipo"], quem or "(sem nome)", len(r["divergencias"]))
    return r


def guardada(folha: dict) -> dict | None:
    """A última conferência desta folha, com quando e quem. None se nunca foi feita (ou sem a migração)."""
    from .db import consultar_um
    if not folha or not pronto():
        return None
    l = consultar_um("SELECT resultado, feito_em, feito_por FROM analisesps.folha_conferencia_ponto "
                     " WHERE ano = ? AND mes = ? AND tipo = ?", (folha["ano"], folha["mes"], folha["tipo"]))
    if not l:
        return None
    try:
        r = json.loads(l[0] or "{}")
    except ValueError:
        return None
    r["feito_em"], r["feito_por"] = l[1], l[2]
    return r


def planilha(r: dict) -> bytes:
    from app.apps.ponto.core import conferencia_folha as cf
    return cf.excel(r)
