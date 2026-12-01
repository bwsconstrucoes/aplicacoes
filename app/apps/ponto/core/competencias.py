# -*- coding: utf-8 -*-
"""
Competência = o mês da folha. Fechada, ela trava o ponto daquele mês: nenhuma
ocorrência nova, nenhuma decisão sobre batida, nenhum lançamento no banco de
horas. Reabrir é possível, com nome, data e motivo — fechar não pode virar
"apaga e faz de novo" escondido.
"""
from __future__ import annotations

import datetime as dt
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db
from ..erros import ErroDeValidacao


def primeiro_dia(valor) -> dt.date:
    """Aceita date, 'AAAA-MM' ou 'AAAA-MM-DD'."""
    if isinstance(valor, dt.date):
        return valor.replace(day=1)
    texto = str(valor or "").strip()
    try:
        if len(texto) == 7:
            return dt.date.fromisoformat(texto + "-01")
        return dt.date.fromisoformat(texto).replace(day=1)
    except ValueError as e:
        raise ErroDeValidacao("competência ilegível (use AAAA-MM)", campo="competencia") from e


def ultimo_dia(competencia: dt.date) -> dt.date:
    proximo = (competencia.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return proximo - dt.timedelta(days=1)


# ⚑ O MÊS DA FOLHA VAI DO DIA 26 AO 25 (01/12/2026, o dono: "em relação ao fechamento do mês precisamos fechar os
# períodos conforme fechamento da folha. Sempre do 26 ao 25. Se fecho novembro, 11/2026, estou fechando do dia 26/10
# ao 25/11"). Antes, fechar 11/2026 travava de 01 a 30/11 — e o fechamento da folha (core/fechamento.py) já ia do 26
# ao 25: os dias 26 a 31/10 ficavam abertos depois de pagos, e os dias 26 a 30/11 travavam antes da hora. Agora o
# DIA vai para a competência da folha: depois do dia de corte (o do fechamento, `fechamento.dia_de_corte`, 25 por
# padrão), é do mês seguinte. A competência continua guardada pelo mês (2026-11-01 = a folha de novembro).
def _dia_de_corte(conn: Optional[Connection]) -> int:
    """O dia de corte do fechamento da folha (25 por padrão). Lido pelo `_param`, que pergunta antes se a tabela de
    parâmetros existe — uma consulta que falha estragaria a transação de quem chamou (achado na homologação)."""
    if conn is None:
        return 25
    from . import fechamento
    v = _param(conn, fechamento.PARAMETRO_CORTE)
    n = int(v) if v.strip().isdigit() else fechamento.CORTE_PADRAO
    return n if 1 <= n <= 27 else fechamento.CORTE_PADRAO


def competencia_do_dia(conn: Optional[Connection], dia) -> dt.date:
    """O mês da folha a que o dia pertence. 'AAAA-MM' (ou o dia 1º) é a própria competência."""
    if isinstance(dia, dt.date):
        d = dia
    else:
        texto = str(dia or "").strip()
        if len(texto) == 7:
            return primeiro_dia(texto)
        try:
            d = dt.date.fromisoformat(texto[:10])
        except ValueError as e:
            raise ErroDeValidacao("data ilegível", campo="data") from e
    if d.day > _dia_de_corte(conn):
        return (d.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return d.replace(day=1)


def periodo_da_folha(conn: Optional[Connection], competencia) -> tuple[dt.date, dt.date]:
    """(primeiro dia, último dia) da folha da competência: do dia de corte + 1 do mês anterior ao dia de corte."""
    comp = primeiro_dia(competencia)
    corte = _dia_de_corte(conn)
    anterior = comp - dt.timedelta(days=1)
    return anterior.replace(day=min(corte, ultimo_dia(anterior).day)) + dt.timedelta(days=1), \
        comp.replace(day=min(corte, ultimo_dia(comp).day))


# ---------------------------------------------------------------------------
# ⚑ 01/12/2026 — FECHAMENTO PARCIAL, AUTOMÁTICO TODO DIA 10, E A LIBERAÇÃO DE
# 30 MINUTOS (feito pelo chat do DP, a pedido do dono). Ele: *"vou fechar a
# folha e ela vai gerar extra. Se eu permitir lançar compensação usando um dia
# que já paguei extra o colaborador vai receber a mais (…) prefiro pontualmente
# poder fazer esse fechamento parcial. E queria ainda que o fechamento da folha
# fosse automático. Todo dia 10 fossem bloqueados novos ajustes, e se caso
# necessário, que o sistema permitisse abrir pelo administrador e que o mesmo
# fechasse automaticamente em 30 minutos."*
#
# Três travas, além do mês fechado à mão (que continua como era):
#   · CORTE ("fechado até DD/MM"): todo dia até a data fica travado, o resto do
#     mês segue aberto — é o fechamento parcial;
#   · AUTOMÁTICO: ligado, a partir do dia N de cada mês o mês ANTERIOR (e os de
#     antes) fica fechado sozinho, sem ninguém apertar nada. Nasce DESLIGADO no
#     código — liga-se na tela (Configuração › Fechamento do mês); mês
#     reaberto à mão com motivo não volta a fechar sozinho;
#   · LIBERAÇÃO: o administrador abre TUDO por 30 minutos, com motivo; passado
#     o prazo, volta a fechar sozinho — é só comparar a hora, não há rotina.
# Tudo mora em `ponto.parametros` (sem migração) e cada mudança fica no
# histórico do mesmo lugar (`HISTORICO`).
# ---------------------------------------------------------------------------
CORTE = "fechamento.corte_ate"
# ⚑ A TRAVA SÓ DA COMPENSAÇÃO (01/12/2026). Ele: *"mas eu preciso fechar
# especificamente compensação."* As horas desses dias já saíram como extra na
# folha; compensar com elas pagaria duas vezes. Ajuste, atestado e o resto
# seguem abertos.
CORTE_COMPENSACAO = "fechamento.compensacao_ate"
TIPOS_COMPENSACAO = ("COMPENSACAO", "COMPENSACAO_HORAS")
AUTOMATICO = "fechamento.dia_automatico"
LIBERACAO = "fechamento.liberado"
HISTORICO = "fechamento.historico"
MINUTOS_DA_LIBERACAO = 30


def _param(conn: Connection, chave: str) -> str:
    """Sem a tabela de parâmetros (banco antigo), nada trava a mais. Pergunta ANTES
    se ela existe: uma consulta que falha estragaria a transação de quem chamou."""
    from . import parametros
    if not db.tem_coluna(conn, "parametros", "valor"):
        return ""
    return parametros.ler(conn, chave, "") or ""


def corte(conn: Connection) -> Optional[dt.date]:
    v = _param(conn, CORTE)
    try:
        return dt.date.fromisoformat(v) if v else None
    except ValueError:
        return None


def corte_compensacao(conn: Connection) -> Optional[dt.date]:
    v = _param(conn, CORTE_COMPENSACAO)
    try:
        return dt.date.fromisoformat(v) if v else None
    except ValueError:
        return None


def exigir_compensacao_aberta(conn: Connection, tipo: str, *dias) -> None:
    """Compensação que usa um dia (a folga OU o dia trabalhado) até a data da
    trava é recusada — na hora de pedir e na hora de aprovar."""
    if str(tipo or "").upper() not in TIPOS_COMPENSACAO or liberacao(conn):
        return
    c = corte_compensacao(conn)
    if not c:
        return
    for dia in dias:
        if dia is None:
            continue
        d = dia if isinstance(dia, dt.date) else dt.date.fromisoformat(str(dia)[:10])
        if d <= c:
            raise ErroDeValidacao(
                f"a compensação está fechada até {c:%d/%m/%Y}: as horas desses dias já foram "
                f"pagas como extra na folha (dia {d:%d/%m/%Y}). Se for mesmo necessário, peça ao "
                f"administrador para liberar por {MINUTOS_DA_LIBERACAO} minutos", campo="data")


def fechar_compensacao_ate(conn: Connection, ate, por: str, motivo: str = "") -> dict:
    from . import parametros
    novo = dt.date.fromisoformat(str(ate)[:10]) if ate else None
    atual = corte_compensacao(conn)
    if (novo is None or (atual and novo < atual)) and len((motivo or "").strip()) < 10:
        raise ErroDeValidacao("para destravar dias já fechados, diga por quê (ao menos 10 letras)",
                              campo="motivo")
    parametros.gravar(conn, CORTE_COMPENSACAO, novo.isoformat() if novo else "", por)
    _anotar(conn, f"compensação fechada até {novo:%d/%m/%Y}" if novo
            else "trava da compensação retirada", por, motivo)
    return estado(conn)


def dia_automatico(conn: Connection) -> Optional[int]:
    v = _param(conn, AUTOMATICO)
    return int(v) if v.isdigit() and 1 <= int(v) <= 28 else None


def liberacao(conn: Connection) -> Optional[dict]:
    """A liberação valendo agora (`{"ate", "por", "motivo"}`), ou None."""
    import json
    from .. import horario
    v = _param(conn, LIBERACAO)
    if not v:
        return None
    try:
        lib = json.loads(v)
        if horario.ler_iso(lib["ate"]) > horario.agora():
            return lib
    except (ValueError, KeyError, TypeError):
        pass
    return None


def _fechado_sozinho(conn: Connection, comp: dt.date, linha: Optional[dict]) -> bool:
    """A folha de um mês fecha sozinha a partir do dia N do mês SEGUINTE (a de novembro, 26/10 a 25/11, no dia 10/12)
    — e as de antes também."""
    from .. import horario
    n = dia_automatico(conn)
    if n is None or (linha and linha.get("reaberta_por")):
        return False
    seguinte = (comp.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return horario.hoje() >= seguinte.replace(day=n)


def situacao(conn: Connection, dia) -> dict:
    comp = competencia_do_dia(conn, dia)
    linha = db.um(conn, "SELECT * FROM ponto.competencias WHERE competencia = :c", c=comp)
    if (not linha or linha["situacao"] != "FECHADA") and _fechado_sozinho(conn, comp, linha):
        return {**(linha or {}), "competencia": comp, "situacao": "FECHADA",
                "fechada_por": f"automático (dia {dia_automatico(conn)})", "automatico": True}
    return linha or {"competencia": comp, "situacao": "ABERTA"}


def esta_fechada(conn: Connection, dia) -> bool:
    if liberacao(conn):
        return False
    if situacao(conn, dia)["situacao"] == "FECHADA":
        return True
    c = corte(conn)
    d = dia if isinstance(dia, dt.date) else None
    if d is None:
        try:
            d = dt.date.fromisoformat(str(dia)[:10])
        except ValueError:
            d = None
    return bool(c and d and d <= c and len(str(dia)) > 7)


def exigir_aberta(conn: Connection, *dias) -> None:
    if liberacao(conn):
        return
    c = corte(conn)
    for dia in dias:
        if dia is None:
            continue
        d = dia if isinstance(dia, dt.date) else dt.date.fromisoformat(str(dia)[:10])
        if situacao(conn, d)["situacao"] == "FECHADA":
            comp = competencia_do_dia(conn, d)
            de, ate = periodo_da_folha(conn, comp)
            raise ErroDeValidacao(
                f"o mês {comp:%m/%Y} está fechado (a folha de {de:%d/%m} a {ate:%d/%m}); peça ao administrador "
                f"para liberar por {MINUTOS_DA_LIBERACAO} minutos", campo="data")
        if c and d <= c:
            raise ErroDeValidacao(
                f"o ponto está fechado até {c:%d/%m/%Y} (a folha desse período já foi "
                f"fechada); peça ao administrador para liberar por {MINUTOS_DA_LIBERACAO} "
                "minutos", campo="data")


def _anotar(conn: Connection, o_que: str, por: str, motivo: str = "") -> None:
    import json
    from . import parametros
    from .. import horario
    try:
        hist = json.loads(_param(conn, HISTORICO) or "[]")
    except ValueError:
        hist = []
    hist.insert(0, {"em": horario.texto(horario.agora()), "o_que": o_que, "por": por[:120],
                    "motivo": (motivo or "")[:300]})
    parametros.gravar(conn, HISTORICO, json.dumps(hist[:50], ensure_ascii=False), por)


def fechar_ate(conn: Connection, ate, por: str, motivo: str = "") -> dict:
    """O fechamento PARCIAL: trava todo dia até `ate`. Voltar o corte para trás
    (destravar dias) exige motivo, como reabrir um mês."""
    from . import parametros
    novo = dt.date.fromisoformat(str(ate)[:10]) if ate else None
    atual = corte(conn)
    if (novo is None or (atual and novo < atual)) and len((motivo or "").strip()) < 10:
        raise ErroDeValidacao("para destravar dias já fechados, diga por quê (ao menos 10 letras)",
                              campo="motivo")
    parametros.gravar(conn, CORTE, novo.isoformat() if novo else "", por)
    _anotar(conn, f"fechado até {novo:%d/%m/%Y}" if novo else "fechamento parcial retirado", por, motivo)
    return estado(conn)


def definir_automatico(conn: Connection, dia: Optional[int], por: str) -> dict:
    from . import parametros
    if dia is not None and not 1 <= int(dia) <= 28:
        raise ErroDeValidacao("escolha um dia entre 1 e 28", campo="dia")
    parametros.gravar(conn, AUTOMATICO, str(int(dia)) if dia else "", por)
    _anotar(conn, f"fechamento automático todo dia {int(dia)}" if dia
            else "fechamento automático desligado", por)
    return estado(conn)


def liberar(conn: Connection, por: str, motivo: str) -> dict:
    """O administrador abre tudo por 30 minutos — e fecha sozinho depois."""
    import json
    from . import parametros
    from .. import horario
    if len((motivo or "").strip()) < 10:
        raise ErroDeValidacao("diga o que precisa ser lançado (ao menos 10 letras)", campo="motivo")
    ate = horario.agora() + dt.timedelta(minutes=MINUTOS_DA_LIBERACAO)
    parametros.gravar(conn, LIBERACAO, json.dumps(
        {"ate": horario.texto(ate), "por": por[:120], "motivo": motivo.strip()[:300]},
        ensure_ascii=False), por)
    _anotar(conn, f"liberado por {MINUTOS_DA_LIBERACAO} minutos", por, motivo)
    return estado(conn)


def encerrar_liberacao(conn: Connection, por: str) -> dict:
    from . import parametros
    if liberacao(conn):
        parametros.gravar(conn, LIBERACAO, "", por)
        _anotar(conn, "liberação encerrada antes do prazo", por)
    return estado(conn)


def estado(conn: Connection) -> dict:
    import json
    c = corte(conn)
    try:
        hist = json.loads(_param(conn, HISTORICO) or "[]")
    except ValueError:
        hist = []
    cc = corte_compensacao(conn)
    return {"corte": c.isoformat() if c else None,
            "corte_compensacao": cc.isoformat() if cc else None,
            "dia_automatico": dia_automatico(conn),
            "liberacao": liberacao(conn), "historico": hist[:15],
            "minutos_da_liberacao": MINUTOS_DA_LIBERACAO}


def fechar(conn: Connection, competencia, por: str) -> dict:
    comp = primeiro_dia(competencia)
    db.executar(conn, """
        INSERT INTO ponto.competencias (competencia, situacao, fechada_por, fechada_em)
        VALUES (:c, 'FECHADA', :p, now())
        ON CONFLICT (competencia) DO UPDATE SET situacao = 'FECHADA', fechada_por = :p,
               fechada_em = now()
    """, c=comp, p=por[:120])
    return situacao(conn, comp)


def reabrir(conn: Connection, competencia, por: str, motivo: str) -> dict:
    comp = primeiro_dia(competencia)
    if len((motivo or "").strip()) < 10:
        raise ErroDeValidacao("diga por que está reabrindo (ao menos 10 letras)", campo="motivo")
    if not esta_fechada(conn, comp):
        raise ErroDeValidacao("este mês não está fechado", campo="competencia")
    # O mês fechado SOZINHO (dia N) não tem linha: reabrir cria a linha já aberta,
    # e a marca de reaberto impede que ele volte a fechar sozinho.
    db.executar(conn, """
        INSERT INTO ponto.competencias (competencia, situacao, reaberta_por, reaberta_em, motivo)
        VALUES (:c, 'ABERTA', :p, now(), :m)
        ON CONFLICT (competencia) DO UPDATE SET situacao = 'ABERTA', reaberta_por = :p,
               reaberta_em = now(), motivo = :m
    """, c=comp, p=por[:120], m=motivo.strip()[:500])
    return situacao(conn, comp)


def listar(conn: Connection, quantos: int = 12) -> list[dict]:
    from .. import horario
    hoje = competencia_do_dia(conn, horario.hoje())       # a folha em andamento (depois do dia 25, a do mês seguinte)
    meses = []
    atual = hoje
    for _ in range(quantos):
        meses.append(atual)
        atual = (atual - dt.timedelta(days=1)).replace(day=1)
    registradas = {r["competencia"]: r for r in db.todos(
        conn, "SELECT * FROM ponto.competencias WHERE competencia >= :m", m=meses[-1])}
    return [situacao(conn, m) if m not in registradas or registradas[m]["situacao"] != "FECHADA"
            else registradas[m] for m in meses]
