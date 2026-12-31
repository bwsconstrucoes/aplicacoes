# ============================================================================
# ERP — core/pagamentos/conciliacao_gestao.py
# A GESTÃO em cima do extrato: indicadores, recorte, panorama das contas.
#
# ⚑ 21/12/2026 — o dono, depois de pedir mais de uma vez: "Olha a riqueza de
# informações que a tela de lá [Análise de SPs] traz. A qtd de possibilidade
# de filtros, kpis, dashboard. Aqui não temos nada daquilo. Não consigo fazer
# gestão em cima do extrato."
#
# O que se trouxe de lá, e como ficou aqui:
#   · os indicadores do alto (saldo da conta, saldo conciliado, falta
#     conciliar, com observação, já conciliado, o recorte) — clicáveis;
#   · o recorte por período, valor, sentido e busca (vírgula = "e");
#   · a observação por linha (migração 156);
#   · "não acha um lançamento?" — procura em TODAS as contas;
#   · o PANORAMA: conta a conta com a faixa dos 12 meses (mês com extrato,
#     buraco no meio, mês que ainda não veio), o recado do que cada conta
#     precisa, a idade do que falta conciliar, os maiores sem conferência,
#     mês a mês e quem conciliou.
#
# A diferença de fundo, que vale entender: lá a linha tem um "conciliado"
# marcado à mão. Aqui a situação é CALCULADA — a linha está conciliada quando
# o que está ligado a ela (baixas e movimentações) soma o valor dela. Por isso
# tudo aqui parte de UMA consulta (`_SITUACAO`) que faz essa conta no banco,
# para a tela e o panorama nunca discordarem da lista.
#
# Custo: tudo em SQL, sem nenhuma ida à internet. O panorama inteiro são 7
# consultas, qualquer que seja o número de contas (lá, eram 4 por conta).
# ============================================================================
from __future__ import annotations

import re
from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

_CENT = Decimal("0.01")


def _tabela_existe(s: Session, nome: str) -> bool:
    return bool(s.execute(text("SELECT to_regclass(:n) IS NOT NULL"), {"n": nome}).scalar())


# ---------------------------------------------------------------------------
# A situação de cada linha, calculada no banco. Mesma regra de
# `conciliacao.explicado_por_linha` + `extrato_detalhado`:
#   nada ligado               → SEM_TITULO
#   ligado, mas não soma      → PARCIAL
#   soma, com algum pagamento → CONCILIADO
#   soma, só movimentações    → MOVIMENTACAO
# ---------------------------------------------------------------------------
def _sql_situacao(onde: str, com_obs: bool) -> str:
    obs_sel = "o.texto" if com_obs else "NULL::text"
    obs_join = "LEFT JOIN extrato_observacoes o ON o.extrato_id = e.id" if com_obs else ""
    return f"""
    WITH ex AS (
        SELECT e.id, e.conta_bancaria_id, e.data_lancamento, e.valor, e.historico,
               e.nome_contraparte, e.documento, {obs_sel} AS observacao
          FROM extratos e {obs_join}
         WHERE {onde}
    ),
    pg AS (
        SELECT c.extrato_id,
               sum(CASE WHEN t.especie::text = 'RECEBER' THEN p.valor_pago ELSE -p.valor_pago END) AS v,
               count(*) AS n,
               max(c.conciliado_em) AS quando,
               (array_agg(c.conciliado_por ORDER BY c.conciliado_em DESC))[1] AS por
          FROM conciliacoes c
          JOIN pagamentos p ON p.id = c.pagamento_id
          JOIN parcelas pa ON pa.id = p.parcela_id
          JOIN titulos t ON t.id = pa.titulo_id
         WHERE c.desfeita_em IS NULL AND c.extrato_id IN (SELECT id FROM ex)
         GROUP BY c.extrato_id
    ),
    jr AS (
        SELECT c.extrato_id, -sum(m.valor) AS v
          FROM conciliacoes c
          JOIN pagamentos p ON p.id = c.pagamento_id
          JOIN movimentacoes m ON m.comprovante_anexo_id = p.comprovante_anexo_id
                              AND m.tipo = 'JUROS_ATRASO' AND m.extrato_saida_id IS NULL
         WHERE c.desfeita_em IS NULL AND c.extrato_id IN (SELECT id FROM ex)
           AND p.comprovante_anexo_id IS NOT NULL
         GROUP BY c.extrato_id
    ),
    mv AS (
        SELECT id, sum(v) AS v, sum(n) AS n FROM (
            SELECT extrato_saida_id AS id, -sum(valor) AS v, count(*) AS n FROM movimentacoes
             WHERE extrato_saida_id IN (SELECT id FROM ex) GROUP BY 1
            UNION ALL
            SELECT extrato_entrada_id, sum(valor), count(*) FROM movimentacoes
             WHERE extrato_entrada_id IN (SELECT id FROM ex) GROUP BY 1) x
         GROUP BY id
    ),
    sit AS (
        SELECT ex.*,
               coalesce(pg.v, 0) + coalesce(jr.v, 0) + coalesce(mv.v, 0) AS explicado,
               coalesce(pg.n, 0) AS n_pg, coalesce(mv.n, 0) AS n_mv,
               pg.quando, pg.por,
               CASE WHEN coalesce(pg.n, 0) + coalesce(mv.n, 0) = 0 THEN 'SEM_TITULO'
                    WHEN abs(ex.valor - (coalesce(pg.v, 0) + coalesce(jr.v, 0) + coalesce(mv.v, 0))) > 0.01
                         THEN 'PARCIAL'
                    WHEN coalesce(pg.n, 0) > 0 THEN 'CONCILIADO'
                    ELSE 'MOVIMENTACAO' END AS estado
          FROM ex
          LEFT JOIN pg ON pg.extrato_id = ex.id
          LEFT JOIN jr ON jr.extrato_id = ex.id
          LEFT JOIN mv ON mv.id = ex.id
    )"""


# ---------------------------------------------------------------------------
# O recorte (os filtros da barra lateral)
# ---------------------------------------------------------------------------
def _dia(v) -> Optional[date]:
    if isinstance(v, date):
        return v
    try:
        return date.fromisoformat(str(v)) if v else None
    except ValueError:
        return None


def _valor(v) -> Optional[Decimal]:
    if v in (None, ""):
        return None
    t = str(v).strip().replace("R$", "").replace(" ", "")
    if "," in t:
        t = t.replace(".", "").replace(",", ".")
    try:
        return abs(Decimal(t))
    except Exception:
        return None


def ler_filtros(args) -> dict[str, Any]:
    """Os filtros como chegam da tela (querystring), já limpos."""
    g = args.get
    conta = g("conta_id")
    return {
        "conta_id": int(conta) if conta and str(conta).isdigit() else None,
        "data_ini": _dia(g("data_ini")), "data_fim": _dia(g("data_fim")),
        "valor_ini": _valor(g("valor_ini")), "valor_fim": _valor(g("valor_fim")),
        "sentido": (g("sentido") or "").upper()[:1] if (g("sentido") or "").upper()[:1] in ("E", "S") else "",
        "busca": (g("busca") or "").strip()[:200],
    }


def onde_do_recorte(f: dict[str, Any], prefixo: str = "e.") -> tuple[str, dict]:
    """O WHERE do recorte. Busca: vírgula separa termos, e TODOS precisam
    aparecer (histórico, nome, documento) — igual ao Análise de SPs."""
    p = prefixo
    partes, par = ["TRUE"], {}
    if f.get("conta_id"):
        partes.append(f"{p}conta_bancaria_id = :conta_id"); par["conta_id"] = f["conta_id"]
    if f.get("data_ini"):
        partes.append(f"{p}data_lancamento >= :data_ini"); par["data_ini"] = f["data_ini"]
    if f.get("data_fim"):
        partes.append(f"{p}data_lancamento <= :data_fim"); par["data_fim"] = f["data_fim"]
    if f.get("valor_ini") is not None:
        partes.append(f"abs({p}valor) >= :valor_ini"); par["valor_ini"] = f["valor_ini"]
    if f.get("valor_fim") is not None:
        partes.append(f"abs({p}valor) <= :valor_fim"); par["valor_fim"] = f["valor_fim"]
    if f.get("sentido") == "E":
        partes.append(f"{p}valor > 0")
    elif f.get("sentido") == "S":
        partes.append(f"{p}valor < 0")
    # vírgula seguida de número é decimal ("1.608,18"), não separador
    termos = [t.strip().lower() for t in re.split(r",(?!\d)", f.get("busca") or "") if t.strip()][:6]
    for i, t in enumerate(termos):
        # número digitado como "1.608,18" acha a linha pelo valor também
        v = _valor(t) if re.fullmatch(r"[\d.,]+", t) else None
        cond = (f"lower(coalesce({p}historico,'') || ' ' || coalesce({p}nome_contraparte,'') "
                f"|| ' ' || coalesce({p}documento,'')) LIKE :b{i}")
        if v is not None and "," in t:
            cond = f"({cond} OR abs({p}valor) = :bv{i})"; par[f"bv{i}"] = v
        partes.append(cond)
        par[f"b{i}"] = f"%{t}%"
    return " AND ".join(partes), par


# ---------------------------------------------------------------------------
# Saldo inicial e saldo da conta
# ---------------------------------------------------------------------------
def _saldos_iniciais(s: Session) -> dict[int, dict]:
    """Saldo inicial de todas as contas numa ida só (mesma regra de
    `conciliacao_comparativo.saldo_inicial`: o daqui; senão, o da sincronia)."""
    saida: dict[int, dict] = {}
    if _tabela_existe(s, "sincronia_omie_contas"):
        for c, v, desde in s.execute(text(
                "SELECT conta_bancaria_id, saldo_inicial, desde FROM sincronia_omie_contas "
                "WHERE saldo_inicial IS NOT NULL AND desde IS NOT NULL")).all():
            saida[c] = {"saldo": Decimal(v), "em": desde - timedelta(days=1)}
    if _tabela_existe(s, "conciliacao_saldo_inicial"):
        for c, v, em in s.execute(text(
                "SELECT conta_bancaria_id, saldo, em FROM conciliacao_saldo_inicial")).all():
            saida[c] = {"saldo": Decimal(v), "em": em}
    return saida


def saldo_corrido(s: Session, conta_id: int, ids: list[int]) -> dict[int, float]:
    """O saldo depois de cada linha, como no extrato do banco: saldo inicial +
    tudo o que veio depois dele, na ordem do banco (data, depois a ordem de
    chegada). Linha anterior ao saldo inicial não tem saldo (fica de fora)."""
    if not ids:
        return {}
    ini = _saldos_iniciais(s).get(conta_id)
    base = ini["saldo"] if ini else Decimal("0")
    desde = ini["em"] if ini else date(1900, 1, 1)
    saida = {}
    for i, v in s.execute(text("""
            SELECT id, sal FROM (
              SELECT id, sum(valor) OVER (ORDER BY data_lancamento, id) AS sal
                FROM extratos WHERE conta_bancaria_id = :c AND data_lancamento > :d) x
             WHERE id = ANY(:ids)"""), {"c": conta_id, "d": desde, "ids": ids}).all():
        saida[i] = float(base + Decimal(v))
    return saida


# ---------------------------------------------------------------------------
# Os indicadores do alto da tela
# ---------------------------------------------------------------------------
def resumo(s: Session, f: dict[str, Any]) -> dict[str, Any]:
    """Os números do recorte (respeitam todos os filtros) e, com conta
    escolhida, os da conta inteira (não respeitam filtro nenhum — é o saldo)."""
    com_obs = _tabela_existe(s, "extrato_observacoes")
    onde, par = onde_do_recorte(f)
    r = s.execute(text(_sql_situacao(onde, com_obs) + """
        SELECT count(*),
               coalesce(sum(valor) FILTER (WHERE valor > 0), 0),
               coalesce(sum(valor) FILTER (WHERE valor < 0), 0),
               count(*) FILTER (WHERE estado = 'CONCILIADO'),
               count(*) FILTER (WHERE estado = 'MOVIMENTACAO'),
               count(*) FILTER (WHERE estado = 'SEM_TITULO'),
               coalesce(sum(valor) FILTER (WHERE estado = 'SEM_TITULO'), 0),
               count(*) FILTER (WHERE estado = 'PARCIAL'),
               coalesce(sum(valor - explicado) FILTER (WHERE estado = 'PARCIAL'), 0),
               count(*) FILTER (WHERE btrim(coalesce(observacao, '')) <> ''),
               min(data_lancamento), max(data_lancamento),
               coalesce(sum(abs(valor)) FILTER (WHERE estado = 'SEM_TITULO' AND valor < 0), 0),
               coalesce(sum(valor) FILTER (WHERE estado = 'SEM_TITULO' AND valor > 0), 0)
          FROM sit"""), par).one()
    n = int(r[0])
    pendentes = int(r[5]) + int(r[7])
    saida = {
        "quantidade": n, "entradas": float(r[1]), "saidas": float(r[2]),
        "saldo": float(Decimal(r[1]) + Decimal(r[2])),
        "conciliados": int(r[3]), "movimentacoes": int(r[4]),
        "sem_titulo": int(r[5]), "sem_titulo_valor": float(r[6]),
        "sem_titulo_saidas": float(r[12]), "sem_titulo_entradas": float(r[13]),
        "parciais": int(r[7]), "parciais_falta": float(r[8]),
        "pendentes": pendentes, "pendentes_valor": float(Decimal(r[6]) + Decimal(r[8])),
        "com_observacao": int(r[9]),
        "de": r[10].isoformat() if r[10] else None, "ate": r[11].isoformat() if r[11] else None,
        "pct": round(100 * (n - pendentes) / n) if n else 100,
        "observacao_disponivel": com_obs,
    }
    if f.get("conta_id"):
        saida["conta"] = saldos_da_conta(s, f["conta_id"])
        saida["total_da_conta"] = int(s.execute(text(
            "SELECT count(*) FROM extratos WHERE conta_bancaria_id = :c"),
            {"c": f["conta_id"]}).scalar() or 0)
    return saida


def saldos_da_conta(s: Session, conta_id: int) -> dict[str, Any]:
    """Saldo da conta (inicial + tudo depois) e saldo CONCILIADO (o mesmo,
    sem o que ainda não está explicado) — é o que se compara com o banco."""
    com_obs = _tabela_existe(s, "extrato_observacoes")
    ini = _saldos_iniciais(s).get(conta_id)
    base = ini["saldo"] if ini else Decimal("0")
    desde = ini["em"] if ini else date(1900, 1, 1)
    r = s.execute(text(_sql_situacao(
        "e.conta_bancaria_id = :c AND e.data_lancamento > :d", com_obs) + """
        SELECT coalesce(sum(valor), 0),
               coalesce(sum(valor - explicado) FILTER (WHERE estado IN ('SEM_TITULO','PARCIAL')), 0),
               max(data_lancamento)
          FROM sit"""), {"c": conta_id, "d": desde}).one()
    total = base + Decimal(r[0])
    fora = Decimal(r[1])
    return {"saldo": float(total), "conciliado": float(total - fora), "fora": float(fora),
            "inicial": float(base) if ini else None,
            "inicial_em": ini["em"].isoformat() if ini else None,
            "ultimo": r[2].isoformat() if r[2] else None}


# ---------------------------------------------------------------------------
# Observação na linha
# ---------------------------------------------------------------------------
def observacoes(s: Session, ids: list[int]) -> dict[int, dict]:
    if not ids or not _tabela_existe(s, "extrato_observacoes"):
        return {}
    return {i: {"texto": t, "por": por, "em": em.isoformat() if em else None}
            for i, t, por, em in s.execute(text("""
                SELECT o.extrato_id, o.texto, u.nome, o.atualizado_em
                  FROM extrato_observacoes o LEFT JOIN usuarios u ON u.id = o.atualizado_por
                 WHERE o.extrato_id = ANY(:ids)"""), {"ids": ids}).all()}


def anotar(s: Session, extrato_id: int, texto: str, usuario_id: Optional[int]) -> bool:
    from app.apps.erp.core.comum.auditoria import ErroValidacao
    if not _tabela_existe(s, "extrato_observacoes"):
        raise ErroValidacao("A observação precisa da atualização do banco 156 — "
                            "peça a um administrador para aplicar em Configurações.")
    texto = (texto or "").strip()[:2000]
    if not s.execute(text("SELECT 1 FROM extratos WHERE id = :i"), {"i": extrato_id}).first():
        from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
        raise ErroNaoEncontrado("Linha do extrato não encontrada.")
    if not texto:
        s.execute(text("DELETE FROM extrato_observacoes WHERE extrato_id = :i"), {"i": extrato_id})
        return True
    s.execute(text("""
        INSERT INTO extrato_observacoes (extrato_id, texto, atualizado_por)
        VALUES (:i, :t, :u)
        ON CONFLICT (extrato_id) DO UPDATE
           SET texto = EXCLUDED.texto, atualizado_por = EXCLUDED.atualizado_por,
               atualizado_em = now()"""), {"i": extrato_id, "t": texto, "u": usuario_id})
    return True


# ---------------------------------------------------------------------------
# "Não acha um lançamento?" — em todas as contas, ignorando filtro
# ---------------------------------------------------------------------------
def procurar_em_todas(s: Session, valor=None, texto_busca: str = "",
                      limite: int = 40) -> list[dict[str, Any]]:
    v = _valor(valor)
    t = (texto_busca or "").strip().lower()
    if v is None and not t:
        return []
    partes, par = [], {"lim": limite}
    if v is not None:
        partes.append("abs(e.valor) = :v"); par["v"] = v
    if t:
        partes.append("lower(coalesce(e.historico,'') || ' ' || coalesce(e.nome_contraparte,'') "
                      "|| ' ' || coalesce(e.documento,'')) LIKE :t"); par["t"] = f"%{t}%"
    com_obs = _tabela_existe(s, "extrato_observacoes")
    linhas = s.execute(text(_sql_situacao(" AND ".join(partes), com_obs) + """
        SELECT sit.id, cb.descricao, sit.conta_bancaria_id, sit.data_lancamento, sit.valor,
               sit.historico, sit.nome_contraparte, sit.estado, sit.observacao
          FROM sit JOIN contas_bancarias cb ON cb.id = sit.conta_bancaria_id
         ORDER BY sit.data_lancamento DESC, sit.id DESC
         LIMIT :lim"""), par).all()
    return [{"extrato_id": i, "conta": c, "conta_id": cid, "data": d.isoformat(),
             "valor": float(val), "historico": h or "", "nome": n, "estado": est,
             "observacao": o} for i, c, cid, d, val, h, n, est, o in linhas]


# ---------------------------------------------------------------------------
# PANORAMA — "em que eu não posso confiar"
# ---------------------------------------------------------------------------
_MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]


def anos_com_movimento(s: Session) -> list[int]:
    return [int(a) for (a,) in s.execute(text(
        "SELECT DISTINCT extract(year FROM data_lancamento)::int FROM extratos ORDER BY 1 DESC")).all()]


def _recado(c: dict, hoje: date) -> dict:
    """O que a conta precisa — o primeiro que valer, do pior para o melhor."""
    if c["buracos"]:
        return {"grau": "ruim", "texto": "faltam os meses de " + ", ".join(c["buracos"])
                + " — o extrato pulou um pedaço, e o saldo daqui não confere"}
    if c["dias"] is not None and c["dias"] > 45:
        return {"grau": "ruim", "texto": f"sem extrato há {c['dias']} dias — traga o OFX"}
    if c["faltam"]:
        return {"grau": "atencao", "texto": "ainda não veio o extrato de " + ", ".join(c["faltam"])}
    if c["dias"] is not None and c["dias"] > 15:
        return {"grau": "atencao", "texto": f"último lançamento há {c['dias']} dias"}
    if c["pendentes"]:
        return {"grau": "atencao", "texto": f"{c['pendentes']} lançamento(s) por conciliar"}
    if c["sem_inicio"]:
        return {"grau": "atencao", "texto": "sem saldo inicial — o saldo pode não bater com o banco"}
    if c["dias"] is None:
        return {"grau": "atencao", "texto": "nenhum extrato importado ainda"}
    return {"grau": "bom", "texto": "em dia"}


def panorama(s: Session, ano: Optional[int] = None, hoje: Optional[date] = None) -> dict[str, Any]:
    hoje = hoje or date.today()
    anos = anos_com_movimento(s)
    ano = ano or (anos[0] if anos else hoje.year)
    com_obs = _tabela_existe(s, "extrato_observacoes")
    from app.apps.erp.core.cadastros.contas import contas_de_acerto
    acerto = contas_de_acerto(s)
    contas = [{"id": i, "descricao": d, "empresa": emp}
              for i, d, emp in s.execute(text("""
                  SELECT cb.id, cb.descricao, coalesce(e.nome_fantasia, e.razao_social, '')
                    FROM contas_bancarias cb LEFT JOIN empresas e ON e.id = cb.empresa_id
                   WHERE cb.ativo ORDER BY cb.descricao""")).all() if i not in acerto]
    iniciais = _saldos_iniciais(s)

    # 1) A situação de TODAS as linhas, uma vez, guardada numa tabela de
    #    trabalho — as consultas seguintes leem dela em vez de refazer a conta.
    s.execute(text("DROP TABLE IF EXISTS _sit_conc"))
    s.execute(text("CREATE TEMP TABLE _sit_conc ON COMMIT DROP AS "
                   + _sql_situacao("TRUE", com_obs) + " SELECT * FROM sit"))

    # 2) Por conta e mês, no ano
    meses: dict[int, dict[int, dict]] = {}
    for cid, m, n, ent, sai, pend in s.execute(text("""
            SELECT conta_bancaria_id, extract(month FROM data_lancamento)::int, count(*),
                   coalesce(sum(valor) FILTER (WHERE valor > 0), 0),
                   coalesce(sum(valor) FILTER (WHERE valor < 0), 0),
                   count(*) FILTER (WHERE estado IN ('SEM_TITULO','PARCIAL'))
              FROM _sit_conc WHERE extract(year FROM data_lancamento) = :a
             GROUP BY 1, 2"""), {"a": ano}).all():
        meses.setdefault(cid, {})[m] = {"n": int(n), "entrou": float(ent), "saiu": float(sai),
                                         "pendentes": int(pend)}

    # 3) Por conta, sem olhar o ano: último lançamento, pendências, saldo
    por_conta = {}
    for cid, ult, pend, pend_v, obs, soma_total in s.execute(text("""
            SELECT conta_bancaria_id, max(data_lancamento),
                   count(*) FILTER (WHERE estado IN ('SEM_TITULO','PARCIAL')),
                   coalesce(sum(valor - explicado) FILTER (WHERE estado IN ('SEM_TITULO','PARCIAL')), 0),
                   count(*) FILTER (WHERE btrim(coalesce(observacao,'')) <> ''),
                   0
              FROM _sit_conc GROUP BY 1""")).all():
        por_conta[cid] = {"ultimo": ult, "pendentes": int(pend), "pendentes_valor": float(pend_v),
                          "com_observacao": int(obs)}
    saldos = {}
    for cid, desde in [(c["id"], (iniciais.get(c["id"]) or {}).get("em")) for c in contas]:
        saldos[cid] = desde
    soma_depois = {cid: Decimal(v) for cid, v in s.execute(text("""
        SELECT x.conta_bancaria_id, coalesce(sum(x.valor), 0)
          FROM _sit_conc x
          LEFT JOIN (SELECT unnest(CAST(:ids AS bigint[])) AS c,
                            unnest(CAST(:ems AS date[])) AS em) i ON i.c = x.conta_bancaria_id
         WHERE i.em IS NULL OR x.data_lancamento > i.em
         GROUP BY 1"""), {"ids": [c for c in saldos if saldos[c]] or [0],
                          "ems": [saldos[c] for c in saldos if saldos[c]] or [date(1900, 1, 1)]}).all()}

    ultimo_mes = 12 if ano < hoje.year else hoje.month
    linhas_conta, graus = [], {"ruim": 0, "atencao": 0, "bom": 0}
    for c in contas:
        m = meses.get(c["id"], {})
        com_dado = sorted(m)
        faixa, buracos, faltam = [], [], []
        for i in range(1, 13):
            if i in m:
                estado = "cheio"
            elif com_dado and com_dado[0] < i < com_dado[-1]:
                estado = "buraco"; buracos.append(_MESES[i - 1])
            elif i <= ultimo_mes and (not com_dado or i > com_dado[-1]) and com_dado:
                estado = "falta"; faltam.append(_MESES[i - 1])
            elif i > ultimo_mes:
                estado = "futuro"
            else:
                estado = "vazio"
            faixa.append({"mes": _MESES[i - 1], "estado": estado, "n": m.get(i, {}).get("n", 0),
                          "pendentes": m.get(i, {}).get("pendentes", 0)})
        pc = por_conta.get(c["id"], {})
        ult = pc.get("ultimo")
        ini = iniciais.get(c["id"])
        item = {
            **c, "faixa": faixa, "buracos": buracos, "faltam": faltam,
            "lancamentos": sum(v["n"] for v in m.values()),
            "entrou": sum(v["entrou"] for v in m.values()),
            "saiu": sum(v["saiu"] for v in m.values()),
            "pendentes": pc.get("pendentes", 0), "pendentes_valor": pc.get("pendentes_valor", 0.0),
            "com_observacao": pc.get("com_observacao", 0),
            "ultimo": ult.isoformat() if ult else None,
            "dias": (hoje - ult).days if ult else None,
            "sem_inicio": ini is None,
            "saldo": float((ini["saldo"] if ini else Decimal("0")) + soma_depois.get(c["id"], Decimal("0"))),
        }
        item["recado"] = _recado(item, hoje)
        graus[item["recado"]["grau"]] += 1
        linhas_conta.append(item)
    # o pior primeiro (lá no Análise de SPs a ordem saía alfabética, e o
    # "ruim" ficava por último)
    ordem = {"ruim": 0, "atencao": 1, "bom": 2}
    linhas_conta.sort(key=lambda x: (ordem[x["recado"]["grau"]], -x["pendentes"], x["descricao"]))

    # 4) Idade do que falta conciliar (todas as contas, todos os anos)
    idade = s.execute(text("""
        SELECT count(*) FILTER (WHERE data_lancamento < :d90),
               coalesce(sum(abs(valor - explicado)) FILTER (WHERE data_lancamento < :d90), 0),
               min(data_lancamento),
               count(*) FILTER (WHERE data_lancamento >= :d90 AND data_lancamento < :d30),
               coalesce(sum(abs(valor - explicado)) FILTER (WHERE data_lancamento >= :d90 AND data_lancamento < :d30), 0),
               count(*) FILTER (WHERE data_lancamento >= :d30),
               coalesce(sum(abs(valor - explicado)) FILTER (WHERE data_lancamento >= :d30), 0)
          FROM _sit_conc WHERE estado IN ('SEM_TITULO','PARCIAL')"""),
        {"d90": hoje - timedelta(days=90), "d30": hoje - timedelta(days=30)}).one()

    # 5) Os maiores sem conferência
    maiores = [{"extrato_id": i, "conta": d, "conta_id": cid, "data": dt.isoformat(),
                "valor": float(v), "falta": float(f), "historico": h or "", "nome": n,
                "estado": est, "observacao": o}
               for i, d, cid, dt, v, f, h, n, est, o in s.execute(text("""
                   SELECT x.id, cb.descricao, x.conta_bancaria_id, x.data_lancamento, x.valor,
                          x.valor - x.explicado, x.historico, x.nome_contraparte, x.estado, x.observacao
                     FROM _sit_conc x JOIN contas_bancarias cb ON cb.id = x.conta_bancaria_id
                    WHERE x.estado IN ('SEM_TITULO','PARCIAL')
                    ORDER BY abs(x.valor - x.explicado) DESC LIMIT 10""")).all()]

    # 6) Mês a mês do ano, a empresa toda
    mes_a_mes = [{"mes": _MESES[int(m) - 1], "n": int(n), "entrou": float(e), "saiu": float(sa),
                  "liquido": float(Decimal(e) + Decimal(sa)), "pendentes": int(p),
                  "pendentes_valor": float(pv), "conciliados": int(cc)}
                 for m, n, e, sa, p, pv, cc in s.execute(text("""
                     SELECT extract(month FROM data_lancamento)::int, count(*),
                            coalesce(sum(valor) FILTER (WHERE valor > 0), 0),
                            coalesce(sum(valor) FILTER (WHERE valor < 0), 0),
                            count(*) FILTER (WHERE estado IN ('SEM_TITULO','PARCIAL')),
                            coalesce(sum(valor - explicado) FILTER (WHERE estado IN ('SEM_TITULO','PARCIAL')), 0),
                            count(*) FILTER (WHERE estado IN ('CONCILIADO','MOVIMENTACAO'))
                       FROM _sit_conc WHERE extract(year FROM data_lancamento) = :a
                      GROUP BY 1 ORDER BY 1"""), {"a": ano}).all()]

    # 7) Quem conciliou no ano (pelas ligações feitas, não pelas linhas)
    quem = [{"nome": n or "o sistema (automático)", "linhas": int(q), "ultima": u.isoformat() if u else None}
            for n, q, u in s.execute(text("""
                SELECT u.nome, count(DISTINCT c.extrato_id), max(c.conciliado_em)
                  FROM conciliacoes c LEFT JOIN usuarios u ON u.id = c.conciliado_por
                 WHERE c.desfeita_em IS NULL AND extract(year FROM c.conciliado_em) = :a
                 GROUP BY u.nome ORDER BY 2 DESC LIMIT 8"""), {"a": ano}).all()]

    tot_mov = sum(x["n"] for x in mes_a_mes)
    tot_pend = sum(x["pendentes"] for x in mes_a_mes)
    return {
        "ano": ano, "anos": anos or [ano], "hoje": hoje.isoformat(),
        "kpis": {
            "contas": len(contas), "precisam": graus["ruim"] + graus["atencao"],
            "ruins": graus["ruim"], "em_dia": graus["bom"],
            "com_buraco": sum(1 for c in linhas_conta if c["buracos"]),
            "sem_inicio": sum(1 for c in linhas_conta if c["sem_inicio"]),
            "pendentes": tot_pend,
            "pendentes_valor": sum(x["pendentes_valor"] for x in mes_a_mes),
            "lancamentos": tot_mov,
            "entrou": sum(x["entrou"] for x in mes_a_mes),
            "saiu": sum(x["saiu"] for x in mes_a_mes),
            "pct": round(100 * (tot_mov - tot_pend) / tot_mov) if tot_mov else 100,
            "com_observacao": sum(c["com_observacao"] for c in linhas_conta),
        },
        "contas": linhas_conta,
        "idade": {"mais_90": int(idade[0]), "mais_90_valor": float(idade[1]),
                  "mais_antiga": idade[2].isoformat() if idade[2] else None,
                  "de_30_a_90": int(idade[3]), "de_30_a_90_valor": float(idade[4]),
                  "ate_30": int(idade[5]), "ate_30_valor": float(idade[6])},
        "maiores": maiores, "mes_a_mes": mes_a_mes, "quem": quem,
    }


# ---------------------------------------------------------------------------
# Exportar o recorte em Excel
# ---------------------------------------------------------------------------
def exportar_xlsx(s: Session, f: dict[str, Any], situacao: str = "todos") -> bytes:
    from io import BytesIO

    from openpyxl import Workbook
    from openpyxl.styles import Font

    com_obs = _tabela_existe(s, "extrato_observacoes")
    onde, par = onde_do_recorte(f)
    filtro_sit = ""
    if situacao and situacao != "todos":
        if situacao == "PENDENTES":
            filtro_sit = "WHERE estado IN ('SEM_TITULO','PARCIAL')"
        elif situacao == "COM_OBSERVACAO":
            filtro_sit = "WHERE btrim(coalesce(observacao,'')) <> ''"
        elif situacao in ("CONCILIADO", "SEM_TITULO", "PARCIAL", "MOVIMENTACAO"):
            filtro_sit = "WHERE estado = :sit"; par["sit"] = situacao
    linhas = s.execute(text(_sql_situacao(onde, com_obs) + f"""
        SELECT sit.id, cb.descricao, sit.conta_bancaria_id, sit.data_lancamento, sit.historico,
               sit.nome_contraparte, sit.documento, sit.valor, sit.estado, sit.valor - sit.explicado,
               u.nome, sit.observacao
          FROM sit JOIN contas_bancarias cb ON cb.id = sit.conta_bancaria_id
          LEFT JOIN usuarios u ON u.id = sit.por
          {filtro_sit}
         ORDER BY sit.conta_bancaria_id, sit.data_lancamento, sit.id
         LIMIT 20000"""), par).all()
    saldo = {}
    if f.get("conta_id"):
        saldo = saldo_corrido(s, f["conta_id"], [l[0] for l in linhas])
    rot = {"CONCILIADO": "Conciliado", "SEM_TITULO": "Sem título", "PARCIAL": "Em parte",
           "MOVIMENTACAO": "Movimentação"}
    wb = Workbook()
    ws = wb.active
    ws.title = "Extrato"
    ws.append(["Extrato — conciliação do ERP"])
    ws["A1"].font = Font(bold=True, size=13)
    desc = []
    if f.get("data_ini") or f.get("data_fim"):
        desc.append(f"de {f.get('data_ini') or '…'} até {f.get('data_fim') or '…'}")
    if f.get("busca"):
        desc.append(f"busca: {f['busca']}")
    if situacao and situacao != "todos":
        desc.append(f"situação: {situacao.lower()}")
    ws.append([" · ".join(desc) or "todo o extrato"])
    ws.append([])
    cab = ["Conta", "Data", "Histórico", "Nome", "Documento", "Entrada", "Saída", "Saldo",
           "Situação", "Falta explicar", "Conciliado por", "Observação"]
    ws.append(cab)
    for c in ws[4]:
        c.font = Font(bold=True)
    ent = sai = Decimal("0")
    for i, conta, _cid, d, h, n, doc, v, est, falta, por, obs in linhas:
        v = Decimal(v)
        ent += v if v > 0 else 0
        sai += v if v < 0 else 0
        ws.append([conta, d, h or "", n or "", doc or "",
                   float(v) if v > 0 else None, float(-v) if v < 0 else None,
                   saldo.get(i), rot.get(est, est),
                   float(falta) if est in ("SEM_TITULO", "PARCIAL") else None,
                   por or "", obs or ""])
    ws.append([])
    ws.append(["Total", None, f"{len(linhas)} lançamento(s)", None, None,
               float(ent), float(-sai)])
    for c in ws[ws.max_row]:
        c.font = Font(bold=True)
    for col in "FGHJ":
        for cel in ws[col][4:]:
            cel.number_format = '#,##0.00'
    for cel in ws["B"][4:]:
        cel.number_format = "DD/MM/YYYY"
    larg = {"A": 24, "B": 11, "C": 48, "D": 30, "E": 18, "F": 14, "G": 14, "H": 15,
            "I": 14, "J": 14, "K": 20, "L": 40}
    for k, w in larg.items():
        ws.column_dimensions[k].width = w
    ws.freeze_panes = "A5"
    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()
