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
from app.apps.erp.core.pagamentos.conciliacao import _brl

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


# ---------------------------------------------------------------------------
# ⚑ 21/12/2026 — "POR QUÊ?": A BAIXA QUE O BANCO NÃO MOSTRA.
# O dono: "coisas que estão baixadas no ERP e não vistas no banco (…) um título
# do dia 19 de maio, que tem inclusive o comprovante do banco, da conta que eu
# estou conciliando, e não existe. Tá muito esquisito." Sem olhar o dado não dá
# para saber qual das explicações é — então a tela passa a OLHAR por ele, baixa
# por baixa, e dizer o que achou: a linha existe com outra data? em outra
# conta? com outro valor? já presa a outra SP? o extrato nem cobre aquele dia?
# ---------------------------------------------------------------------------
def por_que_sem_par(s: Session, pagamento_id: int) -> dict[str, Any]:
    p = s.execute(text("""
        SELECT p.id, p.data_pagamento, p.valor_pago, p.conta_bancaria_id, p.executado_por_robo,
               p.comprovante_anexo_id, t.id AS titulo_id, t.numero_sp, t.especie::text AS especie,
               coalesce(f.razao_social, '') AS credor, coalesce(f.cnpj_cpf, '') AS doc,
               cb.descricao AS conta
          FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id
          JOIN titulos t ON t.id = pa.titulo_id LEFT JOIN fornecedores f ON f.id = t.fornecedor_id
          LEFT JOIN contas_bancarias cb ON cb.id = p.conta_bancaria_id
         WHERE p.id = :p"""), {"p": pagamento_id}).mappings().first()
    if p is None:
        raise ErroValidacao("Baixa não encontrada.")
    dia, conta = p["data_pagamento"], p["conta_bancaria_id"]
    juros = s.execute(text("""SELECT coalesce(sum(m.valor), 0) FROM movimentacoes m
        WHERE m.tipo = 'JUROS_ATRASO' AND m.comprovante_anexo_id IS NOT NULL
          AND m.comprovante_anexo_id = :a"""), {"a": p["comprovante_anexo_id"]}).scalar() \
        if p["comprovante_anexo_id"] else _ZERO
    no_banco = Decimal(p["valor_pago"]) + Decimal(juros or 0)
    sinal = Decimal(1) if p["especie"] == "RECEBER" else Decimal(-1)
    alvo = sinal * no_banco
    achados: list[str] = []
    linhas = []

    def _linhas(onde: str, params: dict) -> list:
        return s.execute(text(f"""
            SELECT e.id, e.data_lancamento, e.valor, e.historico, e.conta_bancaria_id,
                   cb.descricao AS conta,
                   (SELECT string_agg(t.numero_sp, ', ') FROM conciliacoes c
                      JOIN pagamentos p2 ON p2.id = c.pagamento_id
                      JOIN parcelas pa ON pa.id = p2.parcela_id JOIN titulos t ON t.id = pa.titulo_id
                     WHERE c.extrato_id = e.id AND c.desfeita_em IS NULL) AS presa_a,
                   (SELECT string_agg(m.tipo, ', ') FROM movimentacoes m
                     WHERE m.extrato_saida_id = e.id OR m.extrato_entrada_id = e.id) AS movs
              FROM extratos e JOIN contas_bancarias cb ON cb.id = e.conta_bancaria_id
             WHERE {onde} ORDER BY abs(e.data_lancamento - :d), e.id LIMIT 8"""),
            {"d": dia, **params}).mappings().all()

    # 1. mesmo valor, mesma conta, até 60 dias para lá ou para cá
    for l in _linhas("e.conta_bancaria_id = :c AND abs(e.valor - :v) <= 0.01 "
                     "AND e.data_lancamento BETWEEN :d - 60 AND :d + 60", {"c": conta, "v": alvo}):
        linhas.append({**l, "motivo": "MESMA_CONTA"})
    # 2. mesmo valor em OUTRA conta, até 10 dias
    for l in _linhas("e.conta_bancaria_id <> :c AND abs(e.valor - :v) <= 0.01 "
                     "AND e.data_lancamento BETWEEN :d - 10 AND :d + 10", {"c": conta, "v": alvo}):
        linhas.append({**l, "motivo": "OUTRA_CONTA"})
    # 3. mesma conta, até 5 dias, valor parecido: até 10% para menos ou para mais
    #    (desconto, tarifa junto) — e, para MAIS, até 50% (juros de boleto atrasado
    #    passam fácil dos 10%, e são justamente os que a automática não pega).
    if not linhas:
        for l in _linhas("e.conta_bancaria_id = :c AND e.valor * :s > 0 "
                         "AND (abs(e.valor - :v) <= greatest(abs(:v) * 0.1, 5) "
                         "     OR (abs(e.valor) > abs(:v) AND abs(e.valor) <= abs(:v) * 1.5)) "
                         "AND e.data_lancamento BETWEEN :d - 5 AND :d + 5",
                         {"c": conta, "v": alvo, "s": sinal}):
            linhas.append({**l, "motivo": "VALOR_PERTO"})

    for l in linhas:
        dif = (l["data_lancamento"] - dia).days
        quando = "no mesmo dia" if dif == 0 else (f"{abs(dif)} dia(s) {'depois' if dif > 0 else 'antes'}")
        if l["motivo"] == "OUTRA_CONTA":
            achados.append(f"Há uma linha de mesmo valor na conta {l['conta']}, {quando} — "
                           f"a baixa pode estar na conta errada.")
        elif l["motivo"] == "VALOR_PERTO":
            achados.append(f"Há uma linha de {_brl(abs(Decimal(l['valor'])))} {quando} — valor "
                           f"diferente da baixa ({_brl(no_banco)}): juros, desconto ou tarifa junto?")
        elif l["presa_a"] or l["movs"]:
            achados.append(f"A linha de mesmo valor {quando} já está ligada a "
                           f"{l['presa_a'] or l['movs']} — pode ser baixa em dobro.")
        elif abs(dif) > 5:
            achados.append(f"A linha de mesmo valor existe, {quando} — fora da janela de 5 dias "
                           "da conciliação automática. Concilie à mão se for ela.")
        else:
            achados.append(f"A linha de mesmo valor existe, {quando}, livre — a conciliação "
                           "ainda não rodou depois dela, ou o nome não bateu. Concilie à mão.")

    # 4. o extrato cobre aquele dia?
    cob = s.execute(text("""SELECT min(data_lancamento), max(data_lancamento),
            count(*) FILTER (WHERE data_lancamento = :d),
            count(*) FILTER (WHERE data_lancamento BETWEEN :d - 3 AND :d + 3)
          FROM extratos WHERE conta_bancaria_id = :c"""), {"c": conta, "d": dia}).first()
    if not cob or not cob[0] or dia < cob[0] or dia > cob[1]:
        achados.append("O extrato importado desta conta não cobre esse dia — falta importar o período.")
    elif not cob[3]:
        achados.append("O extrato desta conta não tem NENHUMA linha entre 3 dias antes e 3 depois — "
                       "parece um buraco no arquivo importado.")
    # 5. outras baixas do mesmo título (baixa em dobro)
    outras = s.execute(text("""SELECT p2.id, p2.data_pagamento, p2.valor_pago, cb.descricao
          FROM pagamentos p2 JOIN parcelas pa ON pa.id = p2.parcela_id
          LEFT JOIN contas_bancarias cb ON cb.id = p2.conta_bancaria_id
         WHERE pa.titulo_id = :t AND p2.id <> :p AND p2.estorna_pagamento_id IS NULL"""),
        {"t": p["titulo_id"], "p": pagamento_id}).all()
    for o in outras:
        if Decimal(o[2]) == Decimal(p["valor_pago"]):
            achados.append(f"{p['numero_sp']} tem OUTRA baixa de mesmo valor ({_brl(o[2])} "
                           f"em {o[1]:%d/%m/%Y}, {o[3] or 'sem conta'}) — baixa em dobro?")
    # 6. de onde veio a baixa e o que diz o comprovante
    veio = None
    if _tabela_existe(s, "sincronia_omie_vinculos") and s.execute(text(
            "SELECT 1 FROM sincronia_omie_vinculos WHERE tipo = 'BAIXA' AND erp_id = :p"),
            {"p": pagamento_id}).first():
        veio = "OMIE"
    lido = s.execute(text("""SELECT data_pagamento, valor FROM comprovantes_lidos
         WHERE pagamento_id = :p ORDER BY id DESC LIMIT 1"""), {"p": pagamento_id}).first() \
        if _tabela_existe(s, "comprovantes_lidos") else None
    if lido and lido[0] and lido[0] != dia:
        achados.append(f"O comprovante diz pago em {lido[0]:%d/%m/%Y}, mas a baixa está em "
                       f"{dia:%d/%m/%Y}.")
    if lido and lido[1] and Decimal(lido[1]) != no_banco:
        achados.append(f"O comprovante diz {_brl(lido[1])}; a baixa é de {_brl(no_banco)}.")
    if not achados:
        achados.append("Nenhuma linha parecida no banco: nem nesta conta (60 dias, mesmo valor), "
                       "nem em outra (10 dias), nem de valor parecido. Ou o pagamento não saiu, ou "
                       "saiu junto com outros numa linha só (pagamento agrupado — use Resolver na "
                       "linha do banco), ou o extrato do período está incompleto.")
    return {
        "baixa": {"pagamento_id": p["id"], "titulo_id": p["titulo_id"], "numero_sp": p["numero_sp"],
                  "credor": p["credor"], "data": dia.isoformat(), "valor": float(no_banco),
                  "conta": p["conta"], "origem": veio or ("ROBÔ" if p["executado_por_robo"] else "ERP"),
                  "comprovante_anexo_id": p["comprovante_anexo_id"]},
        "achados": achados,
        "linhas": [{"extrato_id": l["id"], "data": l["data_lancamento"].isoformat(),
                    "valor": float(l["valor"]), "historico": (l["historico"] or "")[:120],
                    "conta": l["conta"], "presa_a": l["presa_a"], "movs": l["movs"],
                    "motivo": l["motivo"],
                    "pode_ligar": l["motivo"] == "MESMA_CONTA" and not l["presa_a"] and not l["movs"]}
                   for l in linhas],
    }
