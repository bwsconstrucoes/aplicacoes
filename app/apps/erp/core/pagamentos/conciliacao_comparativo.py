# ============================================================================
# ERP — core/pagamentos/conciliacao_comparativo.py
# O BANCO × O ERP, LADO A LADO (18/12/2026)
#
# O dono: *"a gente fez a sincronização com o OMIE, e agora eu quero jogar os
# extratos para poder ser feita a conciliação do que foi importado (…) para
# ficar 100%. E certamente vai surgir alguma coisa do extrato que não vai
# existir lançamento possível, e eu quero também essa tela comparativa, que eu
# acho que é interessante visualmente."*
#
# Três perguntas, e esta tela responde as três:
#   1. O SALDO BATE?  O que o banco declara no arquivo × o que o extrato soma ×
#      o que o ERP soma, partindo do mesmo saldo inicial.
#   2. ONDE NÃO BATE?  Dia a dia (ou mês a mês): entradas e saídas do banco ao
#      lado das do ERP, e a diferença de cada dia.
#   3. O QUE FALTA DE CADA LADO?  O que passou pelo banco sem nada no ERP, e
#      o que o ERP baixou e o banco não mostrou (só dentro do período que os
#      extratos cobrem — fora dele, o extrato é que não veio).
#
# PESCADO DO ANÁLISE DE SPs (a tela de conciliação de lá, que ele usa):
#   · o saldo inicial "no fim de um dia" — a conciliação vale a partir dali;
#   · o saldo CONCILIADO ao lado do saldo total;
#   · o BURACO DE EXTRATO: dias que nenhum arquivo cobriu, em destaque — "a
#     pergunta não é quanto tem, é no que eu não posso confiar".
#
# Custo: só leitura do banco do ERP. Três consultas por conta, nenhuma ida à
# internet.
# ============================================================================
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento

_ZERO = Decimal("0.00")


def _tabela_existe(s: Session, nome: str) -> bool:
    return s.execute(text("SELECT to_regclass(:n) IS NOT NULL"), {"n": nome}).scalar()


def saldo_inicial(s: Session, conta_id: int) -> Optional[dict[str, Any]]:
    """O ponto de partida: o definido aqui; senão, o da sincronia com o OMIE
    (que já pede o saldo inicial da conta)."""
    if _tabela_existe(s, "conciliacao_saldo_inicial"):
        l = s.execute(text("SELECT saldo, em FROM conciliacao_saldo_inicial "
                           "WHERE conta_bancaria_id = :c"), {"c": conta_id}).first()
        if l:
            return {"saldo": Decimal(l[0]), "em": l[1], "origem": "CONCILIACAO"}
    if _tabela_existe(s, "sincronia_omie_contas"):
        l = s.execute(text("SELECT saldo_inicial, desde FROM sincronia_omie_contas "
                           "WHERE conta_bancaria_id = :c AND saldo_inicial IS NOT NULL"),
                      {"c": conta_id}).first()
        if l and l[1]:
            # "desde" é o primeiro dia da sincronia: o saldo vale no fim da véspera
            return {"saldo": Decimal(l[0]), "em": l[1] - timedelta(days=1),
                    "origem": "SINCRONIA_OMIE"}
    return None


def definir_saldo_inicial(s: Session, conta_id: int, saldo: Any, em: Any, usuario) -> None:
    if not _tabela_existe(s, "conciliacao_saldo_inicial"):
        raise ErroValidacao("Falta aplicar a atualização do banco (Configurações › "
                            "Aplicar atualizações do banco).")
    try:
        valor = Decimal(str(saldo).replace(".", "").replace(",", ".")) \
            if "," in str(saldo) else Decimal(str(saldo))
        dia = em if isinstance(em, date) else date.fromisoformat(str(em))
    except Exception:
        raise ErroValidacao("Informe o saldo e o dia (o saldo NO FIM daquele dia).")
    s.execute(text("""INSERT INTO conciliacao_saldo_inicial (conta_bancaria_id, saldo, em, definido_por)
                      VALUES (:c, :s, :e, :u)
                      ON CONFLICT (conta_bancaria_id) DO UPDATE SET saldo = EXCLUDED.saldo,
                        em = EXCLUDED.em, definido_por = EXCLUDED.definido_por, definido_em = now()"""),
              {"c": conta_id, "s": valor, "e": dia, "u": getattr(usuario, "id", None)})
    registrar_evento(s, "extrato", conta_id, "SALDO_INICIAL", {"saldo": str(valor),
                     "em": dia.isoformat()}, getattr(usuario, "id", None))


def _arquivos(s: Session, conta_id: int) -> list[dict[str, Any]]:
    if not _tabela_existe(s, "extrato_arquivos"):
        return []
    return [dict(l) for l in s.execute(text("""
        SELECT inicio, fim, saldo_declarado, saldo_em, transacoes, novas, importado_em
          FROM extrato_arquivos WHERE conta_bancaria_id = :c ORDER BY importado_em"""),
        {"c": conta_id}).mappings().all()]


def _buracos(arquivos: list[dict], de: date, ate: date) -> list[dict[str, str]]:
    """Os trechos entre `de` e `ate` que nenhum arquivo de extrato cobriu."""
    faixas = sorted((a["inicio"], a["fim"]) for a in arquivos if a["inicio"] and a["fim"])
    buracos, cursor = [], de
    for ini, fim in faixas:
        if fim < cursor:
            continue
        if ini > cursor:
            buracos.append((cursor, min(ini - timedelta(days=1), ate)))
        cursor = max(cursor, fim + timedelta(days=1))
        if cursor > ate:
            break
    if cursor <= ate and faixas:
        buracos.append((cursor, ate))
    return [{"de": a.isoformat(), "ate": b.isoformat(), "dias": (b - a).days + 1}
            for a, b in buracos if b >= a]


def comparativo(s: Session, conta_id: int, *, de: Optional[date] = None,
                ate: Optional[date] = None, agrupar: str = "dia") -> dict[str, Any]:
    """O banco e o ERP lado a lado, por dia ou por mês, com o saldo dos dois."""
    from app.apps.erp.core.pagamentos.conciliacao import explicado_por_linha
    ini = saldo_inicial(s, conta_id)
    base = ini["saldo"] if ini else _ZERO
    desde = ini["em"] if ini else None

    # --- o banco: as linhas do extrato
    ext = s.execute(text("""SELECT id, data_lancamento, valor FROM extratos
                             WHERE conta_bancaria_id = :c AND (CAST(:d AS date) IS NULL
                                   OR data_lancamento > CAST(:d AS date))
                             ORDER BY data_lancamento, id"""),
                    {"c": conta_id, "d": desde}).all()
    explicado = explicado_por_linha(s, [l[0] for l in ext])
    # --- o ERP: pagamentos (com sinal) e movimentações
    erp = s.execute(text("""
        SELECT p.data_pagamento AS dia,
               CASE WHEN t.especie::text = 'RECEBER' THEN p.valor_pago ELSE -p.valor_pago END AS valor,
               EXISTS (SELECT 1 FROM conciliacoes c WHERE c.pagamento_id = p.id
                        AND c.desfeita_em IS NULL) AS no_banco
          FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id
          JOIN titulos t ON t.id = pa.titulo_id
         WHERE p.conta_bancaria_id = :c AND p.estorna_pagamento_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM pagamentos e WHERE e.estorna_pagamento_id = p.id)
           AND (CAST(:d AS date) IS NULL OR p.data_pagamento > CAST(:d AS date))
        UNION ALL
        SELECT data_movimento, -valor,
               coalesce(extrato_saida_id, (SELECT c.extrato_id FROM pagamentos p2 JOIN conciliacoes c ON c.pagamento_id = p2.id
                  AND c.desfeita_em IS NULL
                WHERE m.tipo = 'JUROS_ATRASO' AND m.comprovante_anexo_id IS NOT NULL
                  AND p2.comprovante_anexo_id = m.comprovante_anexo_id LIMIT 1)) IS NOT NULL
          FROM movimentacoes m
         WHERE conta_origem_id = :c AND (CAST(:d AS date) IS NULL OR data_movimento > CAST(:d AS date))
        UNION ALL
        SELECT data_movimento, valor, extrato_entrada_id IS NOT NULL FROM movimentacoes
         WHERE conta_destino_id = :c AND (CAST(:d AS date) IS NULL OR data_movimento > CAST(:d AS date))
    """), {"c": conta_id, "d": desde}).all()

    def chave(d: date) -> str:
        return d.strftime("%Y-%m") if agrupar == "mes" else d.isoformat()

    periodos: dict[str, dict[str, Decimal]] = {}

    def pega(k: str) -> dict[str, Decimal]:
        return periodos.setdefault(k, {c: _ZERO for c in (
            "banco_entra", "banco_sai", "erp_entra", "erp_sai",
            "banco_sem_erp", "erp_sem_banco")})

    banco_total = conciliado_fora = _ZERO
    for eid, dia, valor in ext:
        v = Decimal(valor)
        x = pega(chave(dia))
        x["banco_entra" if v > 0 else "banco_sai"] += abs(v)
        falta = v - explicado.get(eid, _ZERO)
        if abs(falta) > Decimal("0.01"):
            x["banco_sem_erp"] += abs(falta)
            conciliado_fora += falta
        banco_total += v
    primeiro_ext = ext[0][1] if ext else None
    ultimo_ext = ext[-1][1] if ext else None
    erp_total = _ZERO
    for dia, valor, no_banco in erp:
        v = Decimal(valor)
        x = pega(chave(dia))
        x["erp_entra" if v > 0 else "erp_sai"] += abs(v)
        erp_total += v
        # Só conta como "faltou no banco" o que caiu no período que os
        # extratos cobrem: fora dele, quem falta é o extrato.
        if not no_banco and primeiro_ext and primeiro_ext <= dia <= ultimo_ext:
            x["erp_sem_banco"] += abs(v)

    linhas, saldo_banco, saldo_erp = [], base, base
    for k in sorted(periodos):
        x = periodos[k]
        mov_banco = x["banco_entra"] - x["banco_sai"]
        mov_erp = x["erp_entra"] - x["erp_sai"]
        saldo_banco += mov_banco
        saldo_erp += mov_erp
        linhas.append({"periodo": k, **{c: float(v) for c, v in x.items()},
                       "diferenca": float(mov_erp - mov_banco),
                       "saldo_banco": float(saldo_banco), "saldo_erp": float(saldo_erp),
                       "diferenca_acumulada": float(saldo_erp - saldo_banco)})
    if de or ate:
        linhas = [l for l in linhas if (not de or l["periodo"] >= chave(de))
                  and (not ate or l["periodo"] <= chave(ate))]

    arquivos = _arquivos(s, conta_id)
    ultimo_decl = next((a for a in sorted(arquivos, key=lambda a: (a["saldo_em"] or date.min))
                        [::-1] if a["saldo_declarado"] is not None), None)
    declarado = None
    if ultimo_decl and ultimo_decl["saldo_em"]:
        calc = base + sum((Decimal(v) for _, d, v in ext if d <= ultimo_decl["saldo_em"]), _ZERO)
        declarado = {"saldo": float(ultimo_decl["saldo_declarado"]),
                     "em": ultimo_decl["saldo_em"].isoformat(),
                     "extrato_soma": float(calc),
                     "diferenca": float(Decimal(ultimo_decl["saldo_declarado"]) - calc)}
    buracos = _buracos(arquivos, (desde + timedelta(days=1)) if desde else
                       (primeiro_ext or date.today()), ultimo_ext or date.today()) \
        if arquivos else []
    return {
        "saldo_inicial": ({"saldo": float(ini["saldo"]), "em": ini["em"].isoformat(),
                           "origem": ini["origem"]} if ini else None),
        "saldo_banco": float(base + banco_total),
        "saldo_banco_conciliado": float(base + banco_total - conciliado_fora),
        "saldo_erp": float(base + erp_total),
        "diferenca": float(erp_total - banco_total),
        "banco_declarado": declarado,
        "extrato_de": primeiro_ext.isoformat() if primeiro_ext else None,
        "extrato_ate": ultimo_ext.isoformat() if ultimo_ext else None,
        "buracos": buracos, "arquivos": len(arquivos),
        "linhas": linhas, "agrupar": agrupar,
    }


def detalhe_do_periodo(s: Session, conta_id: int, de: date, ate: date) -> dict[str, Any]:
    """As linhas dos dois lados num dia (ou mês), cada uma dizendo se tem par."""
    from app.apps.erp.core.pagamentos.conciliacao import explicado_por_linha
    ext = s.execute(text("""SELECT id, data_lancamento, valor, historico, nome_contraparte
                              FROM extratos WHERE conta_bancaria_id = :c
                               AND data_lancamento BETWEEN :a AND :b
                             ORDER BY data_lancamento, valor"""),
                    {"c": conta_id, "a": de, "b": ate}).all()
    exp = explicado_por_linha(s, [l[0] for l in ext])
    banco = []
    for eid, dia, valor, hist, nome in ext:
        falta = Decimal(valor) - exp.get(eid, _ZERO)
        banco.append({"extrato_id": eid, "data": dia.isoformat(), "valor": float(valor),
                      "historico": hist or "", "nome": nome,
                      "situacao": "OK" if abs(falta) <= Decimal("0.01") else
                      ("PARCIAL" if eid in exp else "SEM_PAR"),
                      "falta": float(falta)})
    erp = [dict(l) for l in s.execute(text("""
        SELECT 'PAGAMENTO' AS tipo, p.id, p.data_pagamento AS data,
               CASE WHEN t.especie::text = 'RECEBER' THEN p.valor_pago ELSE -p.valor_pago END AS valor,
               t.numero_sp AS referencia, t.id AS titulo_id,
               coalesce(f.razao_social, '') AS nome, coalesce(t.descricao, '') AS descricao,
               (SELECT c.extrato_id FROM conciliacoes c WHERE c.pagamento_id = p.id
                 AND c.desfeita_em IS NULL LIMIT 1) AS extrato_id
          FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id
          JOIN titulos t ON t.id = pa.titulo_id LEFT JOIN fornecedores f ON f.id = t.fornecedor_id
         WHERE p.conta_bancaria_id = :c AND p.estorna_pagamento_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM pagamentos e WHERE e.estorna_pagamento_id = p.id)
           AND p.data_pagamento BETWEEN :a AND :b
        UNION ALL
        SELECT 'MOVIMENTACAO', m.id, m.data_movimento,
               CASE WHEN m.conta_origem_id = :c THEN -m.valor ELSE m.valor END,
               m.tipo, NULL, coalesce(m.contraparte, ''), coalesce(m.descricao, ''),
               CASE WHEN m.conta_origem_id = :c THEN coalesce(m.extrato_saida_id, (SELECT c.extrato_id FROM pagamentos p2 JOIN conciliacoes c ON c.pagamento_id = p2.id
                  AND c.desfeita_em IS NULL
                WHERE m.tipo = 'JUROS_ATRASO' AND m.comprovante_anexo_id IS NOT NULL
                  AND p2.comprovante_anexo_id = m.comprovante_anexo_id LIMIT 1))
                    ELSE m.extrato_entrada_id END
          FROM movimentacoes m
         WHERE (m.conta_origem_id = :c OR m.conta_destino_id = :c)
           AND m.data_movimento BETWEEN :a AND :b
         ORDER BY 3, 4"""), {"c": conta_id, "a": de, "b": ate}).mappings().all()]
    for x in erp:
        x["data"] = x["data"].isoformat()
        x["valor"] = float(x["valor"])
        x["situacao"] = "OK" if x["extrato_id"] else "SEM_PAR"
    return {"banco": banco, "erp": erp,
            "soma_banco": float(sum((Decimal(str(b["valor"])) for b in banco), _ZERO)),
            "soma_erp": float(sum((Decimal(str(e["valor"])) for e in erp), _ZERO))}


def erp_sem_banco(s: Session, conta_id: int, limite: int = 300) -> list[dict[str, Any]]:
    """O que o ERP baixou nesta conta e nenhuma linha do extrato comprova —
    dentro do período que os extratos cobrem."""
    lim = s.execute(text("SELECT min(data_lancamento), max(data_lancamento) FROM extratos "
                         "WHERE conta_bancaria_id = :c"), {"c": conta_id}).first()
    if not lim or not lim[0]:
        return []
    d = detalhe_do_periodo(s, conta_id, lim[0], lim[1])
    return [x for x in d["erp"] if x["situacao"] == "SEM_PAR"][:limite]
