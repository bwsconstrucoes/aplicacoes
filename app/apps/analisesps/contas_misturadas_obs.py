"""
CONTAS MISTURADAS — a OBSERVAÇÃO (01/01/2027, etapa 1). Só grava no nosso banco.

A regra mora em `processarnovasp/contas_misturadas.py` (uma só, para todos os pontos).
Aqui: guardar o que a regra disse de cada SP nova (`sp_contas` e
`sp_mistura_observada`), a lista editável de quem pode lançar SP misturada
(`mistura_liberados`) e a lista para a tela "o que TERIA sido barrado".

⚠️ NADA AQUI MUDA O PIPEFY, O MAKE, A PLANILHA OU O OMIE. Barrar (Frente A), avisar
no agendamento (Frente B) e ressarcir (Frente C) são etapas seguintes, cada uma com o
"pode" do dono.
"""
from __future__ import annotations

import json
import logging
import re

logger = logging.getLogger("analisesps.contas_misturadas")


def pronto() -> bool:
    """A migração 063 já rodou? Antes dela, observar não faz nada (sem erro)."""
    from .db import consultar_um
    try:
        return bool(consultar_um("SELECT to_regclass('analisesps.sp_mistura_observada')")[0])
    except Exception:  # noqa: BLE001 — sem banco, sem observação
        return False


def liberados() -> list[dict]:
    from .db import consultar
    if not pronto():
        return []
    return [{"registro_id": r, "telefone": t, "nome": n} for r, t, n in consultar(
        "SELECT registro_id, telefone, nome FROM analisesps.mistura_liberados ORDER BY id")]


def ler_lista_de_liberados(texto: str) -> list[dict]:
    """Uma pessoa por linha: 'ID; telefone; nome' (qualquer parte pode faltar, mas
    precisa de ID OU telefone — nome sozinho não identifica ninguém)."""
    saida = []
    for linha in (texto or "").splitlines():
        partes = [p.strip() for p in re.split(r"[;\t|]", linha) if p.strip()]
        if not partes:
            continue
        registro = next((p for p in partes if re.fullmatch(r"\d{6,12}", p)), "")
        telefone = next((re.sub(r"\D", "", p) for p in partes
                         if p != registro and len(re.sub(r"\D", "", p)) >= 10), "")
        nome = next((p for p in partes if re.search(r"[A-Za-zÀ-ÿ]", p)), "")
        if not registro and not telefone:
            raise ValueError(f'Linha sem ID nem telefone: "{linha.strip()}". '
                             "Nome sozinho não identifica ninguém.")
        saida.append({"registro_id": registro, "telefone": telefone[-11:], "nome": nome})
    return saida


def gravar_liberados(texto: str) -> int:
    from .db import conexao
    novos = ler_lista_de_liberados(texto)
    with conexao() as con:
        con.execute("DELETE FROM analisesps.mistura_liberados")
        for p in novos:
            con.execute("INSERT INTO analisesps.mistura_liberados (registro_id, telefone, nome) "
                        "VALUES (?, ?, ?)", (p["registro_id"], p["telefone"], p["nome"]))
        con.commit()
    return len(novos)


def observar(sp_id: str, resultado: dict, origem: str = "criacao", credor: str = "") -> None:
    """Guarda o que a regra disse desta SP. Reescreve a observação anterior da mesma SP."""
    from .db import conexao
    sp_id = str(sp_id or "").strip()
    if not sp_id or resultado.get("fora"):
        return
    with conexao() as con:
        con.execute("DELETE FROM analisesps.sp_contas WHERE sp_id = ?", (sp_id,))
        vistos = set()
        for o in resultado.get("obras", []):
            if o["obra"] in vistos:
                continue
            vistos.add(o["obra"])
            con.execute("INSERT INTO analisesps.sp_contas (sp_id, obra, conta, valor, percentual) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (sp_id, o["obra"], o["conta"], o["valor"], o["percentual"]))
        con.execute(
            "INSERT INTO analisesps.sp_mistura_observada (sp_id, observada_em, origem, procedimento, "
            "  responsavel, credor, valor_total, conta_paga, regra_conta_paga, misturada, incerta, "
            "  responsavel_liberado, barraria, motivo, resumo) "
            "VALUES (?, now(), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb)) "
            "ON CONFLICT (sp_id) DO UPDATE SET observada_em = now(), origem = EXCLUDED.origem, "
            "  procedimento = EXCLUDED.procedimento, responsavel = EXCLUDED.responsavel, "
            "  credor = EXCLUDED.credor, valor_total = EXCLUDED.valor_total, "
            "  conta_paga = EXCLUDED.conta_paga, regra_conta_paga = EXCLUDED.regra_conta_paga, "
            "  misturada = EXCLUDED.misturada, incerta = EXCLUDED.incerta, "
            "  responsavel_liberado = EXCLUDED.responsavel_liberado, barraria = EXCLUDED.barraria, "
            "  motivo = EXCLUDED.motivo, resumo = EXCLUDED.resumo",
            (sp_id, origem, resultado.get("procedimento", ""), resultado.get("responsavel", ""),
             credor, resultado.get("total") or 0, resultado.get("conta_paga", ""),
             resultado.get("regra_conta_paga", ""), bool(resultado.get("misturada")),
             bool(resultado.get("incerta")), bool(resultado.get("responsavel_liberado")),
             bool(resultado.get("barrar")), resultado.get("motivo", ""),
             json.dumps(resultado, default=str, ensure_ascii=False)))
        con.commit()


def observar_do_card(payload_plano: dict, gc, origem: str = "criacao") -> dict | None:
    """O gancho da criação: roda a regra e guarda. NUNCA levanta — a SP nasce de qualquer
    jeito. Devolve o resultado (ou None quando não deu para observar)."""
    try:
        if not pronto():
            return None
        from app.apps.processarnovasp import contas_misturadas as regra
        from app.apps.processarnovasp.utils import as_string, limpar_colchetes
        resultado = regra.analisar(payload_plano, regra.conta_por_obra_da_planilha(gc),
                                   liberados())
        credor = limpar_colchetes(as_string(payload_plano.get("NomeCredor")
                                            or payload_plano.get("Credor") or ""))
        observar(payload_plano.get("id"), resultado, origem, credor)
        if resultado.get("misturada"):
            logger.info("Contas misturadas (observação): SP %s misturada — %s; barraria=%s",
                        payload_plano.get("id"), resultado.get("motivo"), resultado.get("barrar"))
        return resultado
    except Exception:  # noqa: BLE001 — observação nunca derruba a criação da SP
        logger.exception("Contas misturadas: não consegui observar a SP %s",
                         (payload_plano or {}).get("id"))
        return None


def observadas(dias: int = 30, so: str = "misturadas") -> dict:
    """As SPs observadas nos últimos `dias` — para a tela. `so`: misturadas | barraria |
    incertas | todas."""
    from .db import consultar
    if not pronto():
        return {"pronto": False, "linhas": [], "contagem": {}}
    filtro = {"misturadas": " AND misturada", "barraria": " AND barraria",
              "incertas": " AND incerta", "todas": ""}.get(so, " AND misturada")
    dias = max(1, min(int(dias or 30), 365))
    contagem = dict(zip(("todas", "misturadas", "barraria", "incertas"), consultar(
        "SELECT count(*), count(*) FILTER (WHERE misturada), count(*) FILTER (WHERE barraria), "
        "       count(*) FILTER (WHERE incerta) FROM analisesps.sp_mistura_observada "
        " WHERE observada_em >= now() - make_interval(days => ?)", (dias,))[0]))
    linhas = []
    for sp_id, quando, origem, proc, resp, credor, total, paga, regra_paga, mist, inc, lib, barr, \
            motivo, resumo in consultar(
            "SELECT sp_id, observada_em, origem, procedimento, responsavel, credor, valor_total, "
            "       conta_paga, regra_conta_paga, misturada, incerta, responsavel_liberado, barraria, "
            "       motivo, resumo FROM analisesps.sp_mistura_observada "
            f" WHERE observada_em >= now() - make_interval(days => ?){filtro} "
            " ORDER BY observada_em DESC LIMIT 500", (dias,)):
        r = resumo if isinstance(resumo, dict) else json.loads(resumo or "{}")
        linhas.append({"sp_id": sp_id, "quando": quando, "origem": origem, "procedimento": proc,
                       "responsavel": resp, "credor": credor, "total": total, "conta_paga": paga,
                       "regra_conta_paga": regra_paga, "misturada": mist, "incerta": inc,
                       "liberado": lib, "barraria": barr, "motivo": motivo,
                       "contas": r.get("contas", []), "sem_conta": r.get("sem_conta", []),
                       "de_onde": r.get("de_onde", ""), "aviso": r.get("aviso", "")})
    return {"pronto": True, "linhas": linhas, "contagem": contagem, "dias": dias, "so": so}
