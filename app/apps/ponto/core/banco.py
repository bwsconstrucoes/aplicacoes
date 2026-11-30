# -*- coding: utf-8 -*-
"""
Banco de horas — só para quem tem (decisão do dono: "não é todo mundo que pode
usar banco de horas"). O regime é marcado POR PESSOA:

  SEM_BANCO           extra é paga no mês e débito é descontado; nada acumula
  COMPENSACAO_MENSAL  o que sobra num dia compensa outro DENTRO do mesmo mês
                      (CLT art. 59, §6º); o saldo zera a cada mês
  BANCO_6_MESES       acordo individual escrito (art. 59, §5º); crédito vence em 6 meses
  BANCO_12_MESES      acordo/convenção coletiva (art. 59, §2º); vence em 12 meses

O SALDO é a soma do que o cálculo do dia dá (extra − atraso/saída antecipada)
desde o início do banco, MAIS os lançamentos à mão (saldo inicial, pagamento,
desconto, folga aprovada).

⚠️ FALTA DE DIA INTEIRO NÃO ENTRA NO BANCO: falta sem justificativa é desconto
em folha, não hora devida. É a leitura mais comum da CLT; se a convenção da
construção disser outra coisa, muda aqui, num lugar só.

VENCIMENTO: o crédito mais antigo é o primeiro a ser usado (primeiro que entra,
primeiro que sai). O que sobra de cada mês vence no fim do prazo do regime.

30/11/2026 — OS QUATRO BURACOS FECHADOS (o dono: "essa parte dos buracos, você corrige também"):
  · COMPENSACAO_MENSAL deixa de "sumir" com a sobra: no fechamento ela é tratada como quem não tem banco, com
    as horas a menos abatidas das extras DENTRO do mesmo pedaço do mês (`fechamento`). O que sobra de extra é
    pago; o que sobra devendo é descontado. Aqui o saldo dela é só o do mês corrente, para a pessoa acompanhar.
  · O CRÉDITO VENCIDO é pago sozinho: `pagar_vencidos` lança um PAGAMENTO no dia seguinte ao vencimento, e o
    fechamento leva todo PAGAMENTO ao .ps como hora extra (e todo DESCONTO às horas descontadas).
  · DOMINGO E FERIADO NÃO ENTRAM NO BANCO (`vai_para_a_folha`): a hora extra desses dias vai para a folha, com o
    percentual do dia. Decisão minha, para o dono trocar se a convenção disser outra coisa.
  · O ACORDO deixou de ser obrigatório para marcar o banco (o dono: "não deixe obrigatório (…) fica pendente no
    cadastro"): sem ele, `acordo_pendente` — na ficha, na lista do banco e num alerta por pessoa.
"""
from __future__ import annotations

import datetime as dt
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from ..erros import ErroDeValidacao
from . import competencias, espelho

REGIMES = ("SEM_BANCO", "COMPENSACAO_MENSAL", "BANCO_6_MESES", "BANCO_12_MESES")
ROTULOS = {"SEM_BANCO": "Sem banco de horas", "COMPENSACAO_MENSAL": "Compensação no mês",
           "BANCO_6_MESES": "Banco de 6 meses (acordo individual)",
           "BANCO_12_MESES": "Banco de 12 meses (acordo coletivo)"}
PRAZO_MESES = {"BANCO_6_MESES": 6, "BANCO_12_MESES": 12}
TIPOS_LANCAMENTO = ("SALDO_INICIAL", "PAGAMENTO", "DESCONTO", "FOLGA", "CORRECAO")
# o sinal de cada tipo (30/11/2026): o pagamento e a folga TIRAM do banco; o desconto em folha PÕE (a pessoa devia,
# pagou com o salário) — o DP digita as horas e o sinal vem do tipo; saldo inicial e correção, como digitados
SINAL_DO_TIPO = {"PAGAMENTO": -1, "FOLGA": -1, "DESCONTO": 1}
USUARIO_DO_VENCIMENTO = "sistema (crédito vencido do banco)"


def tem_banco(regime) -> bool:
    """O banco de verdade (6 ou 12 meses): a hora extra e as horas a menos vão para o saldo, não para a folha."""
    return regime in PRAZO_MESES


def acordo_pendente(p: dict) -> bool:
    """PURA. Banco de 6 ou 12 meses sem o acordo anexado."""
    return tem_banco(p.get("regime_banco")) and not p.get("acordo_documento_id")


def vai_para_a_folha(d: dict) -> bool:
    """PURA. O dia cuja hora extra NÃO entra no banco: domingo e feriado (o feriado já compensado da 12x36 é dia
    comum). Ela vai para a folha, com o percentual do dia."""
    if d.get("feriado") and not d.get("feriado_compensado"):
        return True
    return dt.date.fromisoformat(d["data"]).weekday() == 6


def _somar_meses(d: dt.date, meses: int) -> dt.date:
    ano, mes = divmod(d.month - 1 + meses, 12)
    return dt.date(d.year + ano, mes + 1, 1)


def definir_regime(conn: Connection, colaborador_id: int, regime: str, *,
                   inicio=None, acordo_documento_id: int | None = None) -> None:
    regime = str(regime or "").upper()
    if regime not in REGIMES:
        raise ErroDeValidacao("regime de banco de horas desconhecido", campo="regime_banco")
    data = None
    if regime in PRAZO_MESES:
        try:
            data = dt.date.fromisoformat(str(inicio))
        except ValueError as e:
            raise ErroDeValidacao("diga a data de início do banco (AAAA-MM-DD)",
                                  campo="banco_inicio") from e
        # o acordo NÃO trava mais (30/11/2026): sem ele, o banco vale e fica "acordo pendente" (`acordo_pendente`)
    db.executar(conn, """
        INSERT INTO ponto.colaborador_config (colaborador_id, regime_banco, banco_inicio,
                                              acordo_documento_id)
        VALUES (:c, :r, :i, :d)
        ON CONFLICT (colaborador_id) DO UPDATE SET regime_banco = :r, banco_inicio = :i,
               acordo_documento_id = COALESCE(:d, ponto.colaborador_config.acordo_documento_id),
               atualizado_em = now()
    """, c=colaborador_id, r=regime, i=data, d=acordo_documento_id)


def lancar(conn: Connection, colaborador_id: int, *, data, minutos: int, tipo: str,
           descricao: str, usuario_id: int | None, usuario_nome: str,
           ocorrencia_id: int | None = None) -> dict:
    tipo = str(tipo or "").upper()
    if tipo not in TIPOS_LANCAMENTO:
        raise ErroDeValidacao("tipo de lançamento desconhecido", campo="tipo")
    try:
        dia = data if isinstance(data, dt.date) else dt.date.fromisoformat(str(data))
    except ValueError as e:
        raise ErroDeValidacao("data ilegível", campo="data") from e
    try:
        minutos = int(minutos)
    except (TypeError, ValueError) as e:
        raise ErroDeValidacao("minutos inválidos", campo="minutos") from e
    if minutos == 0:
        raise ErroDeValidacao("lançamento de zero minuto não muda nada", campo="minutos")
    if tipo in SINAL_DO_TIPO:
        minutos = SINAL_DO_TIPO[tipo] * abs(minutos)
    if len((descricao or "").strip()) < 5 and tipo != "FOLGA":
        raise ErroDeValidacao("descreva o lançamento", campo="descricao")
    competencias.exigir_aberta(conn, dia)
    linha = db.um(conn, """
        INSERT INTO ponto.banco_lancamentos (colaborador_id, data, minutos, tipo, descricao,
                                             ocorrencia_id, usuario_id, usuario_nome)
        VALUES (:c, :d, :m, :t, :desc, :o, :u, :n) RETURNING *
    """, c=colaborador_id, d=dia, m=minutos, t=tipo, desc=(descricao or "").strip()[:300],
         o=ocorrencia_id, u=usuario_id, n=usuario_nome[:120])
    return dict(linha)


def _inicio_do_banco(regime: str, banco_inicio: Optional[dt.date], ate: dt.date) -> Optional[dt.date]:
    if regime == "COMPENSACAO_MENSAL":
        return ate.replace(day=1)
    if regime in PRAZO_MESES:
        return banco_inicio
    return None


def saldo(conn: Connection, colaborador_id: int, *, ate: Optional[dt.date] = None) -> dict:
    """Saldo, vencimentos e o extrato por mês. `ate` padrão = ontem (hoje não fechou)."""
    cfg = db.um(conn, "SELECT regime_banco, banco_inicio, acordo_documento_id FROM ponto.colaborador_config "
                      "WHERE colaborador_id = :c", c=colaborador_id) or {}
    regime = cfg.get("regime_banco") or "SEM_BANCO"
    # O cálculo do dia vai até ONTEM (hoje ainda não fechou); o lançamento à mão
    # vale no dia em que foi feito — quem acabou de lançar quer ver o saldo mudar.
    lancamentos_ate = ate or horario.hoje()
    ate = ate or (horario.hoje() - dt.timedelta(days=1))
    base = {"regime": regime, "regime_rotulo": ROTULOS[regime], "saldo": 0, "meses": [],
            "lancamentos": [], "vencimentos": [], "inicio": None,
            "acordo_pendente": acordo_pendente({**cfg, "regime_banco": regime})}
    if regime == "SEM_BANCO":
        return base
    inicio = _inicio_do_banco(regime, cfg.get("banco_inicio"), ate)
    if inicio is None or inicio > ate:
        base["aviso"] = "o banco de horas desta pessoa ainda não começou"
        return base
    esp = espelho.montar(conn, colaborador_id, inicio, ate, hoje=ate + dt.timedelta(days=1))
    por_mes: dict[str, int] = {}
    dos_dias: dict[str, int] = {}
    folha_fora = 0
    for d in esp["dias"]:
        no_banco, na_folha = conta_do_dia(d)
        folha_fora += na_folha
        chave = d["data"][:7]
        por_mes[chave] = por_mes.get(chave, 0) + no_banco
        dos_dias[chave] = dos_dias.get(chave, 0) + no_banco
    lancamentos = db.todos(conn, """
        SELECT * FROM ponto.banco_lancamentos WHERE colaborador_id = :c AND data BETWEEN :i AND :f
         ORDER BY data, id
    """, c=colaborador_id, i=inicio, f=max(ate, lancamentos_ate))
    for l in lancamentos:
        chave = l["data"].strftime("%Y-%m")
        por_mes[chave] = por_mes.get(chave, 0) + int(l["minutos"])
    meses = [{"mes": m, "liquido": v} for m, v in sorted(por_mes.items())]
    total = sum(v for v in por_mes.values())

    vencimentos = []
    if regime in PRAZO_MESES:
        for mes, resto in creditos_que_sobram(dos_dias, lancamentos):
            if resto > 0:
                ano, mm = map(int, mes.split("-"))
                vence = _somar_meses(dt.date(ano, mm, 1), PRAZO_MESES[regime] + 1) - dt.timedelta(days=1)
                vencimentos.append({"mes": mes, "minutos": resto, "vence_em": vence.isoformat()})
    base.update(saldo=total, meses=meses, inicio=inicio.isoformat(),
                lancamentos=[{**l, "data": l["data"].isoformat(),
                              "criado_em": horario.texto(l["criado_em"])} for l in lancamentos],
                vencimentos=vencimentos, domingo_e_feriado_na_folha=folha_fora)
    return base


def conta_do_dia(d: dict) -> tuple[int, int]:
    """PURA. (o que o dia põe no banco — extra menos atraso/saída antes —, a hora extra que vai para a folha). A falta
    do dia inteiro não entra (é desconto em folha); a extra de domingo e feriado vai para a folha."""
    if d.get("falta"):
        return 0, 0
    extra = int(d.get("extra") or 0)
    if extra and vai_para_a_folha(d):
        return -int(d.get("debito") or 0), extra
    return extra - int(d.get("debito") or 0), 0


def no_espelho(conn: Connection, colaborador_id: int, regime: Optional[str], dias: list[dict]) -> Optional[dict]:
    """O BANCO NO ESPELHO DO MÊS (30/11/2026, o dono: "na hora que a gente abre ele, ninguém tem informação nenhuma
    de que essa pessoa opta por banco (…) gera dúvida quando você vê extra e débito"): o regime, o que ESTE mês põe
    ou tira do banco, o que foi para a folha, o saldo e o que vence logo. Sem banco, None."""
    if regime not in REGIMES or regime == "SEM_BANCO":
        return None
    s = saldo(conn, colaborador_id)
    # só os dias que contam para o banco: desde o início dele, sem o dia ainda aberto; a falta do dia inteiro fica fora
    # (é desconto em folha) — por isso a extra e o débito daqui não são os do resumo do mês
    desde = s.get("inicio") or "0000-00-00"
    contados = [d for d in dias if d.get("situacao") not in ("FUTURO", "EM_ANDAMENTO", "FORA_DO_CONTRATO")
                and d["data"] >= desde and not d.get("falta")]
    no_mes = sum(conta_do_dia(d)[0] for d in contados)
    na_folha = sum(conta_do_dia(d)[1] for d in contados)
    extra_banco = sum(int(d.get("extra") or 0) for d in contados if not vai_para_a_folha(d))
    debito_banco = sum(int(d.get("debito") or 0) for d in contados)
    hoje = horario.hoje()
    return {"regime": regime, "regime_rotulo": ROTULOS[regime], "tem_banco": tem_banco(regime),
            "resultado_do_mes": no_mes, "na_folha": na_folha, "saldo": s["saldo"], "inicio": s.get("inicio"),
            "extra_banco": extra_banco, "debito_banco": debito_banco,
            "acordo_pendente": s.get("acordo_pendente", False), "aviso": s.get("aviso"),
            "vence_logo": [v for v in s["vencimentos"] if (dt.date.fromisoformat(v["vence_em"]) - hoje).days <= 30]}


def creditos_que_sobram(dos_dias: dict[str, int], lancamentos: list[dict]) -> list[list]:
    """PURA. Primeiro que entra, primeiro que sai — em ordem de DATA. Cada mês rende o resultado dos dias dele (ao
    fim do mês); cada lançamento vale na data dele. O que tira (débito do mês, pagamento, folga) consome o crédito
    mais antigo que ainda sobra; o que tira sem crédito fica devendo, e o crédito seguinte paga a dívida primeiro.
    [[mês de origem, minutos]] dos créditos que sobram.

    30/11/2026: antes os lançamentos entravam no resultado do mês deles. O pagamento do crédito vencido, lançado
    num mês com hora extra, acabava comendo a extra NOVA — e o vencido continuava lá, para ser pago de novo."""
    eventos = []
    for mes, v in dos_dias.items():
        ano, mm = map(int, mes.split("-"))
        eventos.append((_somar_meses(dt.date(ano, mm, 1), 1) - dt.timedelta(days=1), 1, mes, v))
    for l in lancamentos:
        d = l["data"] if isinstance(l["data"], dt.date) else dt.date.fromisoformat(str(l["data"]))
        eventos.append((d, 0, f"{d:%Y-%m}", int(l["minutos"])))
    creditos: list[list] = []
    devendo = 0
    for _, _, mes, valor in sorted(eventos, key=lambda e: (e[0], e[1])):
        if valor > 0:
            pago = min(devendo, valor)
            devendo -= pago
            if valor - pago:
                creditos.append([mes, valor - pago])
        elif valor < 0:
            falta = -valor
            for c in creditos:
                usado = min(c[1], falta)
                c[1] -= usado
                falta -= usado
                if not falta:
                    break
            devendo += falta
    return [c for c in creditos if c[1] > 0]


def pagar_vencidos(conn: Connection, colaborador_id: int, hoje: Optional[dt.date] = None) -> list[dict]:
    """O crédito que venceu sem ser usado é pago como hora extra (CLT art. 59, §3º): um PAGAMENTO no dia seguinte ao
    vencimento (ou hoje, se aquele mês já fechou) — e o fechamento leva todo PAGAMENTO ao .ps. Roda na rodada dos
    alertas; não lança duas vezes, porque o pagamento consome o crédito vencido (o mais antigo)."""
    hoje = hoje or horario.hoje()
    s = saldo(conn, colaborador_id)          # os dias até ontem, os lançamentos até hoje: não paga duas vezes
    if not tem_banco(s["regime"]):
        return []
    feitos = []
    for v in s["vencimentos"]:
        vence = dt.date.fromisoformat(v["vence_em"])
        if vence >= hoje or v["minutos"] <= 0:
            continue
        descricao = (f"crédito de {v['mes'][5:]}/{v['mes'][:4]} vencido em {vence:%d/%m/%Y} sem ser usado — "
                     "pago como hora extra na folha")
        dia = vence + dt.timedelta(days=1)
        if competencias.esta_fechada(conn, dia):
            dia = hoje
        feitos.append(lancar(conn, colaborador_id, data=dia, minutos=v["minutos"], tipo="PAGAMENTO",
                             descricao=descricao, usuario_id=None, usuario_nome=USUARIO_DO_VENCIMENTO))
    return feitos
