# -*- coding: utf-8 -*-
"""
A TROCA DE ESCALA PROGRAMADA (15/12/2026).

O pedido do dono, na véspera da redução da jornada (Emenda Constitucional 141/2026: 42 horas por semana a partir de
16/12/2026, 40 horas a partir de 16/12/2027): *"o pessoal das escalas de produção, que atualmente trabalham de 7 às 17,
vão passar a trabalhar de 7 às 16h30 a partir de amanhã (…) as escalas já cadastradas, a gente vai fazer uma espécie
de migração delas a partir de uma determinada data (…) pode ser que isso não aconteça amanhã, aí por isso que eu quero
essa data de ativação, a gente poder ligar ou desligar ela."*

POR QUE NÃO SE EDITA A ESCALA ANTIGA: a escala é uma só para o passado e o futuro. Trocar o horário dela refaz os dias
JÁ VIVIDOS de todo mundo que está nela — novembro passaria a ser julgado por 7h–16h30, e a meia hora que eles
trabalharam a mais em cada dia viraria hora extra. O caminho certo é uma escala NOVA, com o horário novo, valendo a
partir de uma data — e é isto que este módulo faz em bloco.

COMO FUNCIONA:
  · A troca diz: quem está na escala ORIGEM passa para a escala DESTINO a partir da DATA. Nasce DESLIGADA.
  · LIGAR grava, para cada pessoa que na data está na escala origem, a escala destino a partir da data (o mesmo
    registro de quando se troca a escala de alguém à mão — por isso o espelho, o fechamento e as telas veem a mesma
    coisa). Quem ainda não tem escala própria e segue a escala padrão da empresa entra também, se a padrão é a origem.
  · DESLIGAR apaga só o que a troca gravou (o registro leva a marca "TROCA PROGRAMADA nº N"); a pessoa volta a ser
    julgada pela escala antiga. Pode-se mudar a data e ligar de novo.
  · Ligar de novo uma troca ligada só alcança quem ficou de fora (quem entrou na escala antiga depois).
  · Quem já tem outra troca de escala marcada para o MESMO dia fica de fora, com o nome na lista — não se apaga a
    decisão de ninguém em silêncio.
  · Mês fechado não muda: a data tem de estar no período aberto.

Guardada em `ponto.parametros` (sem migração).
"""
from __future__ import annotations

import datetime as dt
import json
import logging
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from ..erros import ErroDeValidacao, NaoEncontrado
from . import cadastros, competencias, escalas, parametros

logger = logging.getLogger("ponto.trocas_de_escala")

PARAMETRO = "escalas.trocas_programadas"
MARCA = "TROCA PROGRAMADA nº"


def _ler(conn: Connection) -> list[dict]:
    try:
        lista = json.loads(parametros.ler(conn, PARAMETRO, "") or "[]")
    except (TypeError, ValueError):
        lista = []
    return [t for t in lista if isinstance(t, dict) and t.get("id")]


def _gravar(conn: Connection, lista: list[dict], por: str) -> None:
    parametros.gravar(conn, PARAMETRO, json.dumps(lista, ensure_ascii=False), por)


def _achar(lista: list[dict], troca_id) -> dict:
    t = next((t for t in lista if int(t["id"]) == int(troca_id or 0)), None)
    if not t:
        raise NaoEncontrado("troca de escala não encontrada")
    return t


def _data(valor) -> dt.date:
    try:
        return valor if isinstance(valor, dt.date) else dt.date.fromisoformat(str(valor)[:10])
    except ValueError as e:
        raise ErroDeValidacao("data ilegível (AAAA-MM-DD)", campo="data") from e


def marca(troca_id: int) -> str:
    return f"{MARCA} {int(troca_id)}"


def _escala_semanal(conn: Connection, escala_id, campo: str) -> dict:
    e = db.um(conn, "SELECT * FROM ponto.escalas WHERE id = :id", id=int(escala_id or 0))
    if not e:
        raise ErroDeValidacao("escolha a escala", campo=campo)
    if e["tipo"] != "SEMANAL":
        raise ErroDeValidacao("a troca programada é entre escalas semanais (o 12x36 depende do ciclo de cada um)",
                              campo=campo)
    return e


# ---------------------------------------------------------------------------
# Quem muda
# ---------------------------------------------------------------------------
def quem_muda(conn: Connection, origem_id: int, data: dt.date, *, troca_id: Optional[int] = None) -> dict:
    """As pessoas ativas no ponto que, na `data`, estão na escala origem — e as que ficam de fora porque já têm outra
    troca de escala marcada para o mesmo dia. Uma consulta para as escalas de todos."""
    pessoas = cadastros.listar_colaboradores(conn)
    ids = [int(p["id"]) for p in pessoas]
    nomes = {int(p["id"]): p["nome"] for p in pessoas}
    if not ids:
        return {"ids": [], "de_fora": [], "pela_padrao": 0}
    vigentes: dict[int, Optional[int]] = {}
    no_dia: dict[int, str] = {}
    for v in db.todos(conn, """
        SELECT colaborador_id, escala_id, vigencia_inicio, COALESCE(definido_por, '') AS por
          FROM ponto.colaborador_escalas
         WHERE colaborador_id = ANY(:ids) AND vigencia_inicio <= :d
         ORDER BY colaborador_id, vigencia_inicio""", ids=ids, d=data):
        c = int(v["colaborador_id"])
        if v["vigencia_inicio"] == data:
            no_dia[c] = v["por"]
            continue                      # o próprio dia não conta como "a escala de antes"
        vigentes[c] = int(v["escala_id"])
    padrao = escalas.escala_padrao(conn)
    pela_padrao = bool(padrao and int(padrao["id"]) == int(origem_id))
    muda, de_fora, n_padrao = [], [], 0
    minha = marca(troca_id) if troca_id else None
    for c in ids:
        antes = vigentes.get(c)
        na_origem = antes == int(origem_id) or (antes is None and pela_padrao)
        if not na_origem:
            continue
        if c in no_dia:
            if minha and no_dia[c].startswith(minha + " "):
                continue                  # já recebeu desta troca
            de_fora.append(nomes[c])
            continue
        muda.append(c)
        if antes is None:
            n_padrao += 1
    return {"ids": muda, "de_fora": sorted(de_fora), "pela_padrao": n_padrao}


# ---------------------------------------------------------------------------
# Listar, criar, mudar, apagar
# ---------------------------------------------------------------------------
def listar(conn: Connection) -> list[dict]:
    nomes = {int(e["id"]): e for e in db.todos(conn, "SELECT * FROM ponto.escalas")}
    saida = []
    for t in sorted(_ler(conn), key=lambda x: (x.get("data") or "", int(x["id"])), reverse=True):
        o, d = nomes.get(int(t["origem_id"])), nomes.get(int(t["destino_id"]))
        j = dict(t)
        j["origem"] = o["nome"] if o else "(escala apagada)"
        j["destino"] = d["nome"] if d else "(escala apagada)"
        j["horas_origem"] = escalas.horas_semanais(o) if o else None
        j["horas_destino"] = escalas.horas_semanais(d) if d else None
        j["aplicadas_agora"] = int(db.um(conn, """
            SELECT count(*) AS n FROM ponto.colaborador_escalas WHERE definido_por LIKE :m""",
            m=marca(int(t["id"])) + " %")["n"])
        try:
            prev = quem_muda(conn, int(t["origem_id"]), _data(t["data"]), troca_id=int(t["id"]))
            j["faltam"] = len(prev["ids"])
            j["de_fora"] = prev["de_fora"]
        except Exception:  # noqa: BLE001 — a lista nunca deixa de abrir por uma troca com dado velho
            logger.exception("Ponto: troca de escala %s — não consegui contar quem muda", t.get("id"))
            j["faltam"], j["de_fora"] = None, []
        saida.append(j)
    return saida


def criar(conn: Connection, *, origem_id, destino_id, data, por: str) -> dict:
    o = _escala_semanal(conn, origem_id, "origem_id")
    d = _escala_semanal(conn, destino_id, "destino_id")
    if int(o["id"]) == int(d["id"]):
        raise ErroDeValidacao("a escala nova tem de ser diferente da atual", campo="destino_id")
    if not d["ativo"]:
        raise ErroDeValidacao("a escala nova está inativa", campo="destino_id")
    dia = _data(data)
    lista = _ler(conn)
    if any(int(t["origem_id"]) == int(o["id"]) and t.get("ativa") for t in lista):
        raise ErroDeValidacao("já existe uma troca LIGADA saindo desta escala — desligue-a antes", campo="origem_id")
    nova = {"id": max([int(t["id"]) for t in lista] + [0]) + 1, "origem_id": int(o["id"]),
            "destino_id": int(d["id"]), "data": dia.isoformat(), "ativa": False,
            "criada_por": por[:120], "criada_em": horario.agora().isoformat(), "historico": []}
    lista.append(nova)
    _gravar(conn, lista, por)
    logger.info("Ponto: troca de escala %s criada por %s (%s → %s, %s)", nova["id"], por, o["nome"], d["nome"], dia)
    return nova


def mudar_data(conn: Connection, troca_id, data, por: str) -> dict:
    lista = _ler(conn)
    t = _achar(lista, troca_id)
    if t.get("ativa"):
        raise ErroDeValidacao("desligue a troca antes de mudar a data", campo="data")
    t["data"] = _data(data).isoformat()
    t.setdefault("historico", []).append({"o_que": f"data mudada para {_data(data):%d/%m/%Y}", "por": por[:120],
                                          "em": horario.agora().isoformat()})
    _gravar(conn, lista, por)
    return t


def apagar(conn: Connection, troca_id, por: str) -> None:
    lista = _ler(conn)
    t = _achar(lista, troca_id)
    if t.get("ativa") or db.um(conn, "SELECT 1 AS x FROM ponto.colaborador_escalas WHERE definido_por LIKE :m LIMIT 1",
                               m=marca(int(t["id"])) + " %"):
        raise ErroDeValidacao("desligue a troca antes de apagar", campo="id")
    _gravar(conn, [x for x in lista if int(x["id"]) != int(t["id"])], por)


# ---------------------------------------------------------------------------
# Ligar e desligar
# ---------------------------------------------------------------------------
def ligar(conn: Connection, troca_id, por: str) -> dict:
    lista = _ler(conn)
    t = _achar(lista, troca_id)
    dia = _data(t["data"])
    competencias.exigir_aberta(conn, dia)
    d = _escala_semanal(conn, t["destino_id"], "destino_id")
    if not d["ativo"]:
        raise ErroDeValidacao("a escala nova está inativa", campo="destino_id")
    alvo = quem_muda(conn, int(t["origem_id"]), dia, troca_id=int(t["id"]))
    rotulo = f"{marca(int(t['id']))} — {por}"[:120]
    for c in alvo["ids"]:
        db.executar(conn, """
            INSERT INTO ponto.colaborador_escalas (colaborador_id, escala_id, vigencia_inicio, ciclo_data_base,
                                                   definido_por)
            VALUES (:c, :e, :i, NULL, :p)""", c=c, e=int(d["id"]), i=dia, p=rotulo)
        escalas.realinhar_dias(conn, c, dia)
    t["ativa"] = True
    t.setdefault("historico", []).append({"o_que": f"ligada — {len(alvo['ids'])} pessoa(s) passam a "
                                                   f"{d['nome']} em {dia:%d/%m/%Y}", "por": por[:120],
                                          "em": horario.agora().isoformat()})
    _gravar(conn, lista, por)
    logger.info("Ponto: troca de escala %s LIGADA por %s — %d pessoa(s) desde %s", t["id"], por, len(alvo["ids"]), dia)
    return {"troca": t, "aplicadas": len(alvo["ids"]), "pela_padrao": alvo["pela_padrao"],
            "de_fora": alvo["de_fora"]}


def desligar(conn: Connection, troca_id, por: str) -> dict:
    lista = _ler(conn)
    t = _achar(lista, troca_id)
    linhas = db.todos(conn, """
        SELECT colaborador_id, vigencia_inicio FROM ponto.colaborador_escalas WHERE definido_por LIKE :m""",
                      m=marca(int(t["id"])) + " %")
    if linhas:
        competencias.exigir_aberta(conn, *{l["vigencia_inicio"] for l in linhas})
    db.executar(conn, "DELETE FROM ponto.colaborador_escalas WHERE definido_por LIKE :m", m=marca(int(t["id"])) + " %")
    for l in linhas:
        escalas.realinhar_dias(conn, int(l["colaborador_id"]), l["vigencia_inicio"])
    t["ativa"] = False
    t.setdefault("historico", []).append({"o_que": f"desligada — {len(linhas)} pessoa(s) voltam à escala antiga",
                                          "por": por[:120], "em": horario.agora().isoformat()})
    _gravar(conn, lista, por)
    logger.info("Ponto: troca de escala %s DESLIGADA por %s — %d pessoa(s)", t["id"], por, len(linhas))
    return {"troca": t, "voltaram": len(linhas)}

