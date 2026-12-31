# -*- coding: utf-8 -*-
"""
O QUADRO DO PONTO — todas as pessoas, dia a dia, com as batidas e os buracos.

Pedido do dono, 21/10/2026, depois do incidente da saída (o aplicativo não
carregou e muita gente ficou sem a 4ª batida): *"para evitar uma enxurrada de
pedidos, é melhor que a gestão faça isso em lote (…) uma tela que liste as
pessoas, que eu consiga visualizar um dia ou dias, a pessoa em linha: pessoa,
dia e os pontos dela (…) ou só o dia (…) o que já é falta e o que não é falta,
quem tem presença e quem não tem (…) só tem uma batida, tem duas, só tem a
primeira (…) quem está com ponto batido 100 %, onde estão os buracos"*.

O CÁLCULO É O DO ESPELHO (`espelho.montar`, com a leitura em bloco do `Lote`):
o quadro e o espelho de cada pessoa nunca dizem coisas diferentes. Uma conta por
vez (a lição do incidente: conta pesada não roda junto com outra), e nenhuma
conta roda sozinha ao abrir a tela — só quando alguém pede.

AS VISÕES:
  · pessoa × dia — uma linha por pessoa e dia, com as batidas e o que falta;
  · resumo por dia — quantas pessoas, com batida, sem, completas, com buraco, faltas;
  · por pessoa — o período de cada um somado.
"""
from __future__ import annotations

import datetime as dt
import threading
from collections import Counter
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from ..erros import ErroDeValidacao, NaoEncontrado
from . import cadastros, escalas, espelho, etiquetas as etiquetas_da_pessoa, vigencia
from .ocorrencias import Quem

MAX_DIAS = 31
MAX_LINHAS = 6000          # pessoa × dia que voltam para a tela (os números contam tudo)

# O que o dia é, para o filtro "situação do dia". A ordem é a da tela.
SITUACOES = (
    ("SEM_BATIDA", "Sem nenhuma batida"),
    ("COM_BATIDA", "Com alguma batida"),
    ("COMPLETO", "Completo (todas as batidas da escala)"),
    ("COM_BURACO", "Com batida faltando"),
    ("FALTA", "Falta (sem justificativa)"),
    ("JUSTIFICADO", "Justificado (atestado, férias, folga…)"),
    ("FORA_DO_PREVISTO", "Com batida fora do horário da escala"),
    ("COM_ALERTA", "Com alerta aberto"),
    ("NAO_TRABALHA", "Não trabalha (descanso, feriado)"),
    ("EM_ANALISE", "Com batida em conferência"),
    ("COM_PEDIDO", "Com pedido esperando decisão"),
)
ROTULO_SITUACAO = dict(SITUACOES)
SITUACOES_DO_DIA = {"OK": "Completo", "FALTA": "Falta", "FALTA_PARCIAL": "Falta parcial", "INCOMPLETO": "Incompleto", "DESCANSO": "Descanso",
                    "FERIADO": "Feriado", "ABONADO": "Justificado", "COMPENSADO": "Compensado",
                    "SEM_ESCALA": "Sem escala", "EM_ANDAMENTO": "Em andamento", "FUTURO": "Ainda não chegou",
                    "FORA_DO_CONTRATO": "Fora do contrato", vigencia.SITUACAO_ANTES: "Antes do ponto"}
NAO_JULGA = ("FUTURO", "FORA_DO_CONTRATO", vigencia.SITUACAO_ANTES)

_uma_por_vez = threading.Semaphore(1)


class Ocupado(Exception):
    """Outro quadro está sendo montado agora."""


def _data(valor, campo: str) -> dt.date:
    try:
        return dt.date.fromisoformat(str(valor or "").strip()[:10])
    except ValueError as e:
        raise ErroDeValidacao(f"{campo}: use AAAA-MM-DD", campo=campo) from e


def periodo(de, ate) -> tuple[dt.date, dt.date]:
    inicio = _data(de, "de")
    fim = _data(ate, "ate") if ate else inicio
    if fim < inicio:
        raise ErroDeValidacao("o fim é antes do começo", campo="ate")
    if (fim - inicio).days + 1 > MAX_DIAS:
        raise ErroDeValidacao(f"no máximo {MAX_DIAS} dias de uma vez", campo="ate")
    if fim > horario.hoje():
        fim = horario.hoje()
        if fim < inicio:
            raise ErroDeValidacao("esse período ainda não chegou", campo="de")
    return inicio, fim


# ---------------------------------------------------------------------------
# As contas do dia (PURAS)
# ---------------------------------------------------------------------------
def _minutos_em_sequencia(horas: list[str]) -> list[int]:
    """PURA. "HH:MM" em minutos do dia de trabalho; o que "volta" no relógio é da
    madrugada seguinte (turno da noite)."""
    saida: list[int] = []
    for h in horas:
        m = int(h[:2]) * 60 + int(h[3:5])
        while saida and m < saida[-1]:
            m += 1440
        saida.append(m)
    return saida


def fora_do_previsto(previstas: list[str], batidas: list[str]) -> list[int]:
    """PURA. As posições das batidas que não casam com nenhum horário da escala
    (22/10/2026, o dono: "o cara bateu 5 horas da manhã e depois bateu 7 (…) isso
    aqui é errado"). O casamento é o mesmo que diz o que falta (ajustes.faltantes):
    cada horário previsto fica com a batida mais perto, até 2 h; a que sobra, sobra."""
    from . import ajustes
    if not previstas or not batidas:
        return []
    prev, bat = _minutos_em_sequencia(previstas), _minutos_em_sequencia(batidas)
    livres = list(range(len(bat)))
    for p in prev:
        perto = min(livres, key=lambda i: abs(bat[i] - p), default=None)
        if perto is not None and abs(bat[perto] - p) <= ajustes.CASAR_MIN:
            livres.remove(perto)
    return livres


def etiquetas_do_dia(d: dict) -> set[str]:
    """PURA. Em quais filtros de "situação do dia" este dia entra (vários)."""
    e = set()
    batidas, faltando, situacao = d.get("batidas") or [], d.get("faltando") or [], d.get("situacao")
    e.add("COM_BATIDA" if batidas else "SEM_BATIDA")
    if situacao == "FALTA":
        e.add("FALTA")
    elif situacao in ("ABONADO", "COMPENSADO") or d.get("ocorrencia"):
        e.add("JUSTIFICADO")
    elif situacao in ("DESCANSO", "FERIADO") or (d.get("feriado") and not d.get("feriado_compensado")):
        e.add("NAO_TRABALHA")
    if batidas and (faltando or situacao in ("FALTA_PARCIAL", "INCOMPLETO")):   # bateu parte do dia
        e.add("COM_BURACO")
    elif batidas and situacao in ("OK", "EM_ANDAMENTO") and d.get("previstas"):
        e.add("COMPLETO")
    if d.get("em_analise"):
        e.add("EM_ANALISE")
    if d.get("pendentes"):
        e.add("COM_PEDIDO")
    if d.get("_alertas"):
        e.add("COM_ALERTA")
    if fora_do_previsto([p["hora"] for p in d.get("previstas") or [] if p.get("hora")],
                        [b["hora"] for b in batidas if b.get("hora")]):
        e.add("FORA_DO_PREVISTO")
    return e


def passa_no_filtro(d: dict, etiquetas: set[str], f: dict) -> bool:
    """PURA. O dia passa pelos filtros de dia? (situação, nº de batidas, o que falta)."""
    quer = set(f.get("situacoes") or [])
    if quer and not (quer & etiquetas):
        return False
    n = len(d.get("batidas") or [])
    quantas = {str(x) for x in (f.get("batidas") or [])}
    if quantas and not (str(min(n, 4)) in quantas):
        return False
    falta = {str(x).lower() for x in (f.get("faltando") or [])}
    # "Falta a batida X" é de quem bateu parte do dia; quem não bateu nada está em "sem batida".
    if falta and (n == 0 or not (falta & {x["rotulo"].lower() for x in d.get("faltando") or []})):
        return False
    return True


def _linha(p: dict, d: dict, etiquetas: set[str], marcas: list[dict]) -> dict:
    sobrando = set(fora_do_previsto([x["hora"] for x in d.get("previstas") or []],
                                    [b["hora"] for b in d["batidas"]]))
    return {
        "colaborador_id": int(p["id"]), "nome": p["nome"], "cpf": p.get("cpf"), "funcao": p.get("funcao"),
        "marcas": marcas,
        "obra_cadastro": p.get("obra_codigo"), "data": d["data"], "dia_semana": d["dia_semana"],
        "escala": d.get("escala"), "feriado": d.get("feriado"),
        "situacao": d["situacao"], "situacao_rotulo": SITUACOES_DO_DIA.get(d["situacao"], d["situacao"]),
        "falta": bool(d.get("falta")), "debito": d.get("debito") or 0, "etiquetas": sorted(etiquetas),
        "batidas": [{"id": b["id"], "hora": b["hora"], "status": b["status"], "obra": b["obra"],
                     "origem": b["origem"], "sem_internet": b.get("sem_internet"), "nsr": b.get("nsr"),
                     "fora_da_cerca": b.get("fora_da_cerca"), "distancia_metros": b.get("distancia_metros"),
                     "motivo_analise": b.get("motivo_analise"), "registrado_por": b.get("registrado_por"),
                     "recebida_em": b.get("recebida_em"), "fora_do_previsto": i in sobrando,
                     "desconsiderada": b.get("desconsiderada"),
                     "tem_foto": bool(b.get("tem_foto"))}
                    for i, b in enumerate(d["batidas"])],
        "previstas": d.get("previstas") or [], "faltando": d.get("faltando") or [],
        "pre_assinalado": d.get("pre_assinalado") or [],
        "so_entrada_e_saida": bool(d.get("so_entrada_e_saida")),       # o vigia: sem intervalo (04/11/2026)
        "ocorrencia": (d.get("ocorrencia") or {}).get("rotulo"),
        "ocorrencia_id": (d.get("ocorrencia") or {}).get("id"),       # o clique abre o pedido (30/11/2026)
        "pendentes": [{"id": x["id"], "tipo": x["tipo"], "status": x["status"], "rotulo": x["rotulo"],
                       "hora": x.get("hora")} for x in d.get("pendentes") or []],
        "em_analise": d.get("em_analise") or 0, "alertas": d.get("_alertas") or [],
        "declaracoes": d.get("declaracoes") or [],
        "obra_do_dia": (next((b["obra"] for b in d["batidas"] if b.get("obra")), None) or d.get("obra_do_dia")
                        or p.get("obra_codigo")),
    }


# ---------------------------------------------------------------------------
# O quadro
# ---------------------------------------------------------------------------
def _pessoas(conn: Connection, quem: Quem, f: dict, inicio: dt.date, fim: dt.date) -> list[dict]:
    return filtrar_pessoas(conn, quem, cadastros.listar_colaboradores(conn, so_ativos=True), f, inicio, fim)


def filtrar_pessoas(conn: Connection, quem: Quem, pessoas: list[dict], f: dict, inicio: dt.date,
                    fim: dt.date) -> list[dict]:
    """O recorte de quem pergunta e os filtros de cadastro da barra (filtro_pessoas.py)."""
    from . import filtro_pessoas
    return filtro_pessoas.do_cadastro(conn, quem, pessoas, f, inicio, fim)


def montar(conn: Connection, quem: Quem, de, ate, f: Optional[dict] = None, *, esperar: float = 0) -> dict:
    """O quadro do período, com os filtros `f`. Uma montagem por vez: com outra
    rodando, levanta Ocupado (a tela diz "tente em instantes")."""
    f = f or {}
    inicio, fim = periodo(de, ate)
    ok = _uma_por_vez.acquire(timeout=esperar) if esperar > 0 else _uma_por_vez.acquire(blocking=False)
    if not ok:
        raise Ocupado("o quadro está sendo montado para outra pessoa — tente de novo em instantes")
    try:
        pessoas = _pessoas(conn, quem, f, inicio, fim)
        # As etiquetas (vigia, ronda, celular, ponto da obra…) — e o filtro "tipo de pessoa".
        # A escala, aqui, é a de CADA DIA (mais abaixo), não a de hoje.
        from . import filtro_pessoas
        pessoas, contagem_tipos, marcas = filtro_pessoas.por_tipo(conn, pessoas, f)
        lote = espelho.Lote(conn, pessoas, inicio, fim) if pessoas else None
        # Os alertas abertos de cada pessoa e dia (27/10/2026: a aba Alertas saiu do menu;
        # o alerta aparece na linha e tem o filtro "Com alerta aberto").
        alertas_abertos: dict = {}
        if pessoas:
            from . import alertas as _al
            for a in db.todos(conn, """
                SELECT id, codigo, gravidade, mensagem, colaborador_id, data_referencia FROM ponto.alertas
                 WHERE situacao = 'ABERTO' AND colaborador_id = ANY(:ids) AND data_referencia BETWEEN :i AND :f""",
                              ids=[int(p["id"]) for p in pessoas], i=inicio, f=fim):
                alertas_abertos.setdefault((int(a["colaborador_id"]), a["data_referencia"].isoformat()), []).append(
                    {"id": a["id"], "rotulo": _al.ROTULO.get(a["codigo"], a["codigo"]), "gravidade": a["gravidade"],
                     "mensagem": a["mensagem"]})
        hoje, agora = horario.hoje(), horario.agora()
        escalas_quer = {str(x).strip().lower() for x in (f.get("escalas") or []) if str(x).strip()}
        linhas, por_dia, por_pessoa, por_obra = [], {}, {}, {}
        obra_quer = str(f.get("obra_do_dia") or "").strip().upper()
        contagem: Counter = Counter()
        funcoes_vistas, escalas_vistas = Counter(), Counter()
        total_linhas = 0
        for p in pessoas:
            esp = espelho.montar(conn, int(p["id"]), inicio, fim, hoje=hoje, agora=agora, lote=lote)
            if p.get("funcao"):
                funcoes_vistas[p["funcao"].strip()] += 1
            for d in esp["dias"]:
                if d["situacao"] in NAO_JULGA:
                    continue
                if d.get("escala"):
                    escalas_vistas[d["escala"]] += 1
                if escalas_quer and (d.get("escala") or "").strip().lower() not in escalas_quer:
                    continue
                # A obra do dia: a da primeira batida; sem batida, a do cadastro (como em Hoje).
                obra_dia = next((b["obra"] for b in d["batidas"] if b.get("obra")), None) or p.get("obra_codigo") or "—"
                if obra_quer and obra_dia.upper() != obra_quer:
                    continue
                d["_alertas"] = alertas_abertos.get((int(p["id"]), d["data"]), [])
                etq = etiquetas_do_dia(d)
                ob = por_obra.setdefault(obra_dia, {"obra": obra_dia, "pessoas": set(), "contagem": Counter(),
                                                    "bateram": set(), "por_dia": Counter()})
                ob["pessoas"].add(int(p["id"]))
                if d["batidas"]:                      # o mapa conta quem BATEU (21/10/2026)
                    ob["bateram"].add(int(p["id"]))
                    ob["por_dia"][d["data"]] += 1
                ob["contagem"].update(etq)
                ob["contagem"]["DIAS"] += 1
                contagem.update(etq)
                contagem["DIAS"] += 1
                if not passa_no_filtro(d, etq, f):
                    continue
                total_linhas += 1
                linha = _linha(p, d, etq, etiquetas_da_pessoa.para_json(marcas.get(int(p["id"]), [])))
                r = por_dia.setdefault(d["data"], Counter())
                r["pessoas"] += 1
                r.update(etq)
                pp = por_pessoa.setdefault(int(p["id"]), {
                    "colaborador_id": int(p["id"]), "nome": p["nome"], "funcao": p.get("funcao"),
                    "obra_cadastro": p.get("obra_codigo"), "dias": 0, "batidas": 0, "contagem": Counter(),
                    "marcas": linha["marcas"]})
                pp["dias"] += 1
                pp["batidas"] += len(linha["batidas"])
                pp["contagem"].update(etq)
                if len(linhas) < MAX_LINHAS:
                    linhas.append(linha)
    finally:
        _uma_por_vez.release()
    return {
        "de": inicio.isoformat(), "ate": fim.isoformat(), "pessoas_no_recorte": len(pessoas),
        "linhas": linhas, "total_linhas": total_linhas, "cortado": total_linhas > len(linhas),
        "contagem": dict(contagem),
        "por_dia": [{"data": k, "dia_semana": espelho.escalas.DIAS[dt.date.fromisoformat(k).weekday()], **dict(v)}
                    for k, v in sorted(por_dia.items())],
        "por_pessoa": sorted(({**v, "contagem": dict(v["contagem"])} for v in por_pessoa.values()),
                             key=lambda x: (-(x["contagem"].get("COM_BURACO", 0) + x["contagem"].get("FALTA", 0)),
                                            x["nome"] or "")),
        "contagem_tipos": dict(contagem_tipos),
        "por_obra": sorted(({"obra": v["obra"], "pessoas": len(v["pessoas"]), "contagem": dict(v["contagem"]),
                             "bateram": len(v["bateram"]), "por_dia": dict(v["por_dia"])}
                            for v in por_obra.values()), key=lambda x: x["obra"]),
        "_ids": [int(p["id"]) for p in pessoas],
        # sem escala o dia não é julgado (nem falta, nem batida faltando): a tela avisa
        "escala_padrao": (lambda e: e["nome"] if e else None)(escalas.escala_padrao(conn)),
        "opcoes": {"situacoes": [{"codigo": c, "rotulo": r} for c, r in SITUACOES],
                   "tipos_pessoa": [{"codigo": c, "rotulo": etiquetas_da_pessoa.ROTULO_FILTRO[c]}
                                    for c in etiquetas_da_pessoa.FILTRAVEIS],
                   "funcoes": sorted(funcoes_vistas), "escalas": sorted(escalas_vistas)},
    }


# ---------------------------------------------------------------------------
# A inclusão em lote
# ---------------------------------------------------------------------------
MAX_POR_CHAMADA = 40       # a tela manda de 40 em 40 e mostra o andamento


ACOES_DO_LOTE = ("batida", "dia")


def _motivo_do_lote(motivo) -> str:
    motivo = str(motivo or "").strip()
    if len(motivo) < 10:
        raise ErroDeValidacao("diga o motivo (vai no registro de cada batida)", campo="motivo")
    return motivo


def _conferir_itens(itens) -> None:
    if not itens:
        raise ErroDeValidacao("marque ao menos uma linha", campo="itens")
    if len(itens) > MAX_POR_CHAMADA:
        raise ErroDeValidacao(f"no máximo {MAX_POR_CHAMADA} por vez", campo="itens")


def _minuto_de(hora: str) -> int:
    hh, mm = (int(x) for x in str(hora).strip().split(":")[:2])
    return hh * 60 + mm


def _cada_item(quem: Quem, itens: list[dict], fazer) -> list[dict]:
    """Roda `fazer(conn, pessoa, dia_do_espelho, data)` item a item, cada um na sua
    transação: a trava do NSR nunca fica presa pelo lote inteiro, e uma recusada
    não desfaz as outras. `fazer` devolve o que vai no resultado da linha."""
    from . import ocorrencias
    saida = []
    for it in itens:
        r = {"colaborador_id": it.get("colaborador_id"), "data": it.get("data")}
        try:
            cid, dia = int(it["colaborador_id"]), _data(it.get("data"), "data")
            with db.conexao() as conn:
                pessoa = ocorrencias.exigir_pessoa_no_alcance(conn, quem, cid)
                r["nome"] = pessoa["nome"]
                d = espelho.montar(conn, cid, dia, dia)["dias"][0]
                r.update(ok=True, **fazer(conn, pessoa, d, dia))
        except (ErroDeValidacao, NaoEncontrado) as e:
            r.update(ok=False, erro=str(e))
        except (KeyError, TypeError, ValueError):
            r.update(ok=False, erro="linha ilegível")
        saida.append(r)
    return saida


def _ajuste_em_lote(conn: Connection, quem: Quem, pessoa: dict, d: dict, dia: dt.date, minuto: int,
                    motivo: str, obra: Optional[str] = None) -> dict:
    """`obra`: a escolhida por quem lança (o completar do período); sem ela, a da batida do dia ou a do cadastro."""
    from . import ocorrencias
    momento = dt.datetime.combine(dia, dt.time(0)) + dt.timedelta(minutes=minuto)
    obra = obra or next((b["obra"] for b in d["batidas"] if b.get("obra")), None) or pessoa.get("obra_codigo")
    if not obra:
        raise ErroDeValidacao("a pessoa não tem obra no dia nem no cadastro")
    o = ocorrencias.criar(conn, quem, {
        "tipo": "AJUSTE_BATIDA", "colaborador_id": int(pessoa["id"]), "data_inicio": dia.isoformat(),
        "horario": momento.isoformat(timespec="minutes"), "obra": obra,
        "descricao": motivo, "aprovar_ja": True, "lote": True}, origem="GESTAO")
    return {"hora": momento.strftime("%H:%M"), "status": o["status"], "aprovado": o["status"] == "APROVADA",
            "pedido_id": o["id"]}


def incluir_em_lote(quem: Quem, itens: list[dict], *, rotulo: str = "", hora: Optional[str] = None,
                    motivo: str, acao: str = "batida") -> list[dict]:
    """Inclui batidas para as linhas marcadas no quadro. Cada inclusão é um pedido
    de ajuste da gestão, aprovado na hora por quem pode (o caminho de sempre:
    competência fechada, batida que já existe e pedido repetido continuam
    barrados), marcado "em lote" para não contar contra a pessoa na qualidade.

    `acao`:
      · "batida" — UMA batida (`rotulo`: "Saída", "Entrada"…) no dia que já tem
        alguma. A hora é a da escala de cada um — ou `hora` (HH:MM), se vier; com
        a hora digitada, entra mesmo quando a escala não diz que ela falta (pessoa
        sem escala, horário fora do previsto);
      · "dia" — o DIA INTEIRO pela escala, no dia sem nenhuma batida (22/10/2026,
        o dono: "várias pessoas que eu poderia muito bem selecionar"): todas as
        batidas que a escala previa, juntas — ou entram todas, ou nenhuma."""
    acao = str(acao or "batida").strip().lower()
    if acao not in ACOES_DO_LOTE:
        raise ErroDeValidacao("ação de lote desconhecida", campo="acao")
    motivo = _motivo_do_lote(motivo)
    rotulo = str(rotulo or "").strip()
    if acao == "batida" and not rotulo:
        raise ErroDeValidacao("escolha qual batida incluir", campo="rotulo")
    if hora:
        try:
            hh, mm = (int(x) for x in str(hora).strip().split(":")[:2])
            assert 0 <= hh < 24 and 0 <= mm < 60
        except (ValueError, AssertionError):
            raise ErroDeValidacao("hora no formato HH:MM", campo="hora")
    _conferir_itens(itens)

    def o_intervalo(conn, pessoa, d, dia):
        # A SAÍDA E A VOLTA DO ALMOÇO DE UMA VEZ (01/12/2026, o dono: "no Quadro, em incluir batida, precisa permitir
        # bater saída e volta do intervalo"): entram as do intervalo que faltam pela escala de cada um — uma ou as duas —
        # nos horários da escala (a pré-assinalação do intervalo, CLT art. 74 §2º).
        if not d["batidas"]:
            raise ErroDeValidacao("neste dia não há nenhuma batida — use “lançar o dia inteiro” ou abone a falta")
        faltam = [f for f in d["faltando"] if f["rotulo"] in ROTULOS_DO_INTERVALO]
        if not faltam:
            raise ErroDeValidacao("pela escala, neste dia não falta batida do intervalo")
        feitas = [_ajuste_em_lote(conn, quem, pessoa, d, dia, int(f["minuto"]), motivo) for f in faltam]
        return {"hora": " · ".join(x["hora"] for x in feitas), "batidas": len(feitas),
                "aprovado": all(x["aprovado"] for x in feitas), "status": feitas[-1]["status"]}

    def uma_batida(conn, pessoa, d, dia):
        if not d["batidas"]:
            # Sem batida nenhuma: uma batida só inventaria meio dia. O dia inteiro
            # entra pela ação "dia" (pela escala) ou pelo espelho.
            raise ErroDeValidacao("neste dia não há nenhuma batida — use “lançar o dia inteiro” ou abone a falta")
        alvo = next((x for x in d["faltando"] if x["rotulo"].lower() == rotulo.lower()), None)
        if alvo is None and not hora:
            raise ErroDeValidacao(f"pela escala, neste dia não falta a batida “{rotulo}” — para incluir assim "
                                  "mesmo, digite a hora")
        minuto = _minuto_de(hora) if hora else int(alvo["minuto"])
        if hora and alvo is not None and alvo["minuto"] >= 1440 and minuto < 720:
            minuto += 1440                  # a saída do vigia é na madrugada do dia seguinte
        return _ajuste_em_lote(conn, quem, pessoa, d, dia, minuto, motivo)

    def o_dia_inteiro(conn, pessoa, d, dia):
        if d["batidas"]:
            raise ErroDeValidacao("neste dia já há batida — use “incluir uma batida” para a que falta")
        if not d["faltando"]:
            raise ErroDeValidacao("a escala não prevê batida neste dia (ou o horário ainda não chegou) — "
                                  "lance pelo espelho, com os horários")
        feitas = [_ajuste_em_lote(conn, quem, pessoa, d, dia, int(f["minuto"]), motivo) for f in d["faltando"]]
        return {"hora": " · ".join(x["hora"] for x in feitas), "batidas": len(feitas),
                "aprovado": all(x["aprovado"] for x in feitas), "status": feitas[-1]["status"]}

    if acao == "batida" and rotulo.upper() == INTERVALO:
        if hora:
            raise ErroDeValidacao("a saída e a volta do intervalo entram pelos horários da escala de cada um — deixe "
                                  "a hora em branco (para um horário só, inclua uma batida de cada vez)", campo="hora")
        return _cada_item(quem, itens, o_intervalo)
    return _cada_item(quem, itens, uma_batida if acao == "batida" else o_dia_inteiro)


# INCLUIR AS BATIDAS QUE FALTAM, ESCOLHIDAS UMA A UMA (01/12/2026, o dono, no calendário do fechamento: "eu queria
# poder marcar esses que estão em laranja (…) abrir um modal listando cada pessoa, cada data que eu selecionei (…) a
# batida que está faltando (…) você sugere a da escala (…) já vem pré-marcado, eu poder desmarcar quem eu não quero
# alterar (…) e aplico tudo de uma vez"). Primeiro `faltando_dos_itens` diz, por pessoa e dia, o que foi batido e o
# que falta (com o horário da escala); depois `incluir_escolhidas` inclui exatamente as batidas que ficaram marcadas,
# na hora que ficou no quadro — o mesmo ajuste da gestão, aprovado na hora, com as travas de sempre.
def _quem_e(conn, pessoa: dict) -> dict:
    """QUEM É A PESSOA, para decidir a batida sem abrir outra tela (30/12/2026, o dono: "qual é a função da pessoa,
    a data de início, se ela está em processo de desligamento ou não, data de saída (…) último dia trabalhado (…) a
    obra em que aquela pessoa trabalha"). Tudo já estava no cadastro; o desligamento vem do pedido do DP no ERP."""
    def iso(v):
        return v.isoformat() if isinstance(v, dt.date) else (str(v)[:10] if v else None)
    info = {"funcao": pessoa.get("funcao"), "admissao": iso(pessoa.get("admissao")),
            "demissao": iso(pessoa.get("demissao")), "obra_cadastro": pessoa.get("obra_codigo"),
            "obra_cadastro_nome": pessoa.get("obra_nome"), "desligamento": None}
    if db.tem_tabela_em(conn, "public", "dp_solicitacoes"):
        l = db.um(conn, """
            SELECT numero, situacao, dados->>'forma_desligamento' AS forma,
                   dados->>'ultimo_dia' AS ultimo_dia, dados->>'data_saida' AS data_saida
              FROM public.dp_solicitacoes
             WHERE colaborador_id = :c AND tipo = 'DESLIGAMENTO'
               AND situacao IN ('ABERTA', 'EM_ANALISE', 'EM_ANDAMENTO')
             ORDER BY id DESC LIMIT 1""", c=int(pessoa["id"]))
        if l:
            info["desligamento"] = {"numero": l["numero"], "forma": l["forma"],
                                    "ultimo_dia": iso(l["ultimo_dia"]), "data_saida": iso(l["data_saida"])}
    return info


def faltando_dos_itens(quem: Quem, itens: list[dict]) -> list[dict]:
    _conferir_itens(itens)
    conhecidas: dict[int, dict] = {}

    def ler(conn, pessoa, d, dia):
        cid = int(pessoa["id"])
        if cid not in conhecidas:                 # a mesma pessoa em vários dias: uma consulta só
            conhecidas[cid] = _quem_e(conn, pessoa)
        return {**conhecidas[cid], "obra_do_dia": d.get("obra_do_dia"), "escala": d.get("escala"),
                "previstas": d.get("previstas") or [],
                "dia_semana": d.get("dia_semana"), "situacao": d.get("situacao"), "debito": d.get("debito") or 0,
                "batidas": [{"hora": b["hora"], "desconsiderada": bool(b.get("desconsiderada")),
                             "status": b.get("status")} for b in d.get("batidas") or []],
                "faltando": [{"rotulo": f["rotulo"], "hora": f["sugestao"], "minuto": f["minuto"]}
                             for f in d.get("faltando") or []],
                "pendentes": [x.get("rotulo") for x in d.get("pendentes") or []]}
    return _cada_item(quem, itens, ler)


def incluir_escolhidas(quem: Quem, itens: list[dict], *, motivo: str) -> list[dict]:
    """`itens`: [{colaborador_id, data, batidas: [{rotulo, hora "HH:MM"}]}] — cada batida vira um ajuste da gestão."""
    motivo = _motivo_do_lote(motivo)
    _conferir_itens(itens)
    saida = []
    for it in itens:
        pedidas = [x for x in (it.get("batidas") or []) if isinstance(x, dict) and x.get("hora")]

        def fazer(conn, pessoa, d, dia, pedidas=pedidas):
            if not pedidas:
                raise ErroDeValidacao("nenhuma batida marcada neste dia")
            # o dia sem batida nenhuma também: aqui quem lança escolheu cada batida, uma a uma (o dono, 01/12/2026:
            # "permitir selecionar qualquer dia")
            previsto = {f["rotulo"]: int(f["minuto"]) for f in d.get("faltando") or []}
            feitas = []
            for x in pedidas:
                try:
                    minuto = _minuto_de(x["hora"])
                    assert 0 <= minuto < 1440
                except (ValueError, AssertionError, TypeError):
                    raise ErroDeValidacao(f"hora ilegível: {x.get('hora')!r} (use HH:MM)", campo="hora") from None
                if previsto.get(x.get("rotulo"), 0) >= 1440 and minuto < 720:
                    minuto += 1440                  # a saída do vigia é na madrugada do dia seguinte
                feitas.append(_ajuste_em_lote(conn, quem, pessoa, d, dia, minuto, motivo))
            return {"hora": " · ".join(f["hora"] for f in feitas), "batidas": len(feitas),
                    "aprovado": all(f["aprovado"] for f in feitas), "status": feitas[-1]["status"]}
        saida += _cada_item(quem, [it], fazer)
    return saida


INTERVALO = "INTERVALO"
ROTULOS_DO_INTERVALO = ("Saída para o intervalo", "Volta do intervalo")


def abonar_em_lote(quem: Quem, itens: list[dict], *, motivo: str, subtipo: str = "") -> list[dict]:
    """Abona a FALTA das linhas marcadas (dia de chuva, obra parada, equipe
    liberada): um ABONO do DP por pessoa e dia, aprovado na hora por quem pode,
    com o motivo. A falta do dia inteiro abona o dia; a FALTA PARCIAL (e o dia com
    horas a menos) abona só as horas que faltaram (29/10/2026, o dono: "aquela pessoa
    trabalha um período e o resto do período a gente quer abonar") — o que ela
    trabalhou continua contado. Descanso, feriado ou já justificado fica de fora."""
    from . import ocorrencias
    if not quem.dp:
        raise ErroDeValidacao("o abono é lançado pelo DP", campo="tipo")
    motivo = _motivo_do_lote(motivo)
    _conferir_itens(itens)

    def abonar(conn, pessoa, d, dia):
        from .apuracao import SITUACOES_PARCIAIS
        parcial = (d["situacao"] in SITUACOES_PARCIAIS or d["situacao"] == "OK") and (d.get("debito") or 0) > 0
        if d["situacao"] != "FALTA" and not parcial:
            raise ErroDeValidacao(f"neste dia não há falta para abonar "
                                  f"({SITUACOES_DO_DIA.get(d['situacao'], d['situacao']).lower()})")
        o = ocorrencias.criar(conn, quem, {
            "tipo": "ABONO", "subtipo": subtipo or "", "colaborador_id": int(pessoa["id"]),
            "data_inicio": dia.isoformat(), "data_fim": dia.isoformat(), "descricao": motivo,
            **({"minutos": d["debito"]} if parcial else {}), "aprovar_ja": True}, origem="GESTAO")
        return {"status": o["status"], "aprovado": o["status"] == "APROVADA", "pedido_id": o["id"]}

    return _cada_item(quem, itens, abonar)


def compensar_horas_em_lote(quem: Quem, itens: list[dict], *, dia_das_horas_a_mais, motivo: str = "") -> list[dict]:
    """A COMPENSAÇÃO DE HORAS DA TURMA (06/11/2026, o dono: a turma ficou até as 20h17 na quinta e sai mais cedo na
    sexta). As linhas marcadas são o dia MAIS CURTO de cada pessoa; `dia_das_horas_a_mais`, o dia em que ficaram até
    mais tarde. Uma compensação de horas do DP por pessoa, aprovada na hora: as horas a mais pagam as a menos, contadas
    pelas batidas de cada um — o que sobra continua hora extra, o que falta continua devendo."""
    from . import ocorrencias
    if not quem.dp:
        raise ErroDeValidacao("a compensação em lote é lançada pelo DP", campo="tipo")
    a_mais = _data(dia_das_horas_a_mais, "dia_das_horas_a_mais")
    motivo = str(motivo or "").strip()
    _conferir_itens(itens)

    def compensar(conn, pessoa, d, dia):
        if a_mais < horario.hoje():
            outro = espelho.montar(conn, int(pessoa["id"]), a_mais, a_mais)["dias"][0]
            if not outro.get("extra"):
                raise ErroDeValidacao(f"não ficou além do horário em {a_mais:%d/%m} — não há horas a mais para compensar")
        o = ocorrencias.criar(conn, quem, {
            "tipo": ocorrencias.COMPENSACAO_HORAS, "colaborador_id": int(pessoa["id"]), "data_inicio": dia.isoformat(),
            "dia_trabalhado": a_mais.isoformat(), "aprovar_ja": True,
            **({"descricao": motivo} if motivo else {})}, origem="GESTAO")
        return {"status": o["status"], "aprovado": o["status"] == "APROVADA", "pedido_id": o["id"]}

    return _cada_item(quem, itens, compensar)


# ---------------------------------------------------------------------------
# O RECESSO EM LOTE (22/11/2026, o dono: "pode criar uma tela para o DP lançar o recesso em lote"). As pessoas
# marcadas folgam nos dias do recesso e pagam cada dia trabalhando noutro (o sábado), hora por hora: uma compensação
# de dia por pessoa e por par, aprovada na hora pelo DP. É o mesmo pedido que o DP lançaria à mão, um a um — com
# a folga paga DEPOIS (espelho.paga_depois), o sábado não cumprido vira falta NELE, e a folha de cada mês leva a
# observação. Antes de gravar, a prévia: o que entra e o que fica de fora, com o porquê.
# ---------------------------------------------------------------------------
MAX_PARES_DO_RECESSO = 10
MAX_PESSOAS_POR_CHAMADA = 40


def _pares_do_recesso(pares) -> list[tuple[dt.date, dt.date]]:
    saida = []
    for i, par in enumerate(pares or [], start=1):
        if not isinstance(par, dict) or not (par.get("folga") or par.get("pagar")):
            continue
        if not par.get("folga") or not par.get("pagar"):
            raise ErroDeValidacao(f"par {i}: diga o dia da folga e o dia de pagar", campo="pares")
        folga, pagar = _data(par["folga"], f"folga do par {i}"), _data(par["pagar"], f"dia de pagar do par {i}")
        if folga == pagar:
            raise ErroDeValidacao(f"par {i}: a folga e o dia de pagar são o mesmo dia", campo="pares")
        saida.append((folga, pagar))
    if not saida:
        raise ErroDeValidacao("diga ao menos um dia de folga e o dia em que ele é pago", campo="pares")
    if len(saida) > MAX_PARES_DO_RECESSO:
        raise ErroDeValidacao(f"no máximo {MAX_PARES_DO_RECESSO} dias de folga por vez", campo="pares")
    folgas, pagamentos = [f for f, _ in saida], [p for _, p in saida]
    if len(set(folgas)) != len(folgas):
        raise ErroDeValidacao("o mesmo dia de folga está em dois pares", campo="pares")
    if len(set(pagamentos)) != len(pagamentos):
        # hora por hora: um sábado de 9h paga um dia de 9h — dois dias de folga no mesmo sábado ficariam devendo
        raise ErroDeValidacao("cada dia de pagar serve a uma folga só (hora por hora)", campo="pares")
    if set(folgas) & set(pagamentos):
        raise ErroDeValidacao("um dia não pode ser folga e dia de pagar ao mesmo tempo", campo="pares")
    return sorted(saida)


def _hm_curto(m: int) -> str:
    return f"{int(m) // 60}h{int(m) % 60:02d}"


def _conferir_par(conn: Connection, cid: int, folga: dt.date, pagar: dt.date) -> dict:
    """Um par de uma pessoa, sem gravar: entra? por que não? o que avisar?"""
    from . import competencias
    linha = {"folga": folga.isoformat(), "pagar": pagar.isoformat()}
    d = espelho.montar(conn, cid, folga, folga)["dias"][0]
    if d["situacao"] == "FORA_DO_CONTRATO":
        return {**linha, "ok": False, "erro": "fora do contrato nesse dia"}
    if d.get("feriado"):
        return {**linha, "ok": False, "erro": f"feriado ({d['feriado']}) — não há o que compensar"}
    vigencias = escalas.EscalasDaPessoa(conn, cid)
    escala, _ = vigencias.no_dia(folga)
    previsto = sum(max(0, s - e) for e, s in escala.periodos(folga)) if escala is not None else 0
    if not previsto:
        return {**linha, "ok": False, "erro": "não é dia de trabalho na escala dele — não há o que compensar"}
    for dia in (folga, pagar):
        if competencias.esta_fechada(conn, dia):
            return {**linha, "ok": False, "erro": f"o mês de {dia:%m/%Y} está fechado"}
    ja = db.um(conn, """SELECT id, tipo FROM ponto.ocorrencias
                         WHERE colaborador_id = :c AND status NOT IN ('NEGADA', 'CANCELADA') AND tipo <> 'AJUSTE_BATIDA'
                           AND data_fim >= :d AND data_inicio <= :d LIMIT 1""", c=cid, d=folga)
    if ja:
        return {**linha, "ok": False, "erro": f"já existe um pedido nesse dia (nº {ja['id']})"}
    avisos = []
    if d.get("batidas"):
        avisos.append("já tem batida no dia da folga — as horas trabalhadas nele contam à parte")
    e_pagar, _ = vigencias.no_dia(pagar)
    if e_pagar is not None and any(True for _ in e_pagar.periodos(pagar)):
        avisos.append(f"{pagar:%d/%m} já é dia de trabalho na escala dele — só paga o que passar da escala")
    return {**linha, "ok": True, "previsto": previsto,
            "nota": f"folga de {_hm_curto(previsto)}; o dia de pagar precisa render {_hm_curto(previsto)}",
            "avisos": avisos}


def recesso_em_lote(quem: Quem, colaborador_ids: list, pares, *, motivo: str = "", simular: bool = True) -> dict:
    """As pessoas × os pares (folga, dia de pagar). `simular`: só a prévia. Cada pessoa na sua transação — uma recusa
    não desfaz as outras; cada par é um pedido (o sábado não cumprido vira UMA falta, a dele)."""
    from . import ocorrencias
    if not quem.dp:
        raise ErroDeValidacao("o recesso em lote é lançado pelo DP", campo="tipo")
    lista = _pares_do_recesso(pares)
    try:
        ids = list(dict.fromkeys(int(x) for x in colaborador_ids or []))
    except (TypeError, ValueError):
        raise ErroDeValidacao("lista de pessoas ilegível", campo="pessoas") from None
    if not ids:
        raise ErroDeValidacao("marque ao menos uma pessoa", campo="pessoas")
    if len(ids) > MAX_PESSOAS_POR_CHAMADA:
        raise ErroDeValidacao(f"no máximo {MAX_PESSOAS_POR_CHAMADA} pessoas por vez", campo="pessoas")
    motivo = str(motivo or "").strip()
    pessoas = []
    for cid in ids:
        p = {"colaborador_id": cid, "pares": []}
        try:
            with db.conexao() as conn:
                pessoa = ocorrencias.exigir_pessoa_no_alcance(conn, quem, cid)
                p["nome"] = pessoa["nome"]
                for folga, pagar in lista:
                    r = _conferir_par(conn, cid, folga, pagar)
                    if r["ok"] and not simular:
                        try:
                            o = ocorrencias.criar(conn, quem, {
                                "tipo": "COMPENSACAO", "colaborador_id": cid, "data_inicio": folga.isoformat(),
                                "data_fim": folga.isoformat(), "dia_trabalhado": pagar.isoformat(), "aprovar_ja": True,
                                "descricao": (f"Recesso: {motivo}" if motivo else "Recesso")
                                             + f" — folga em {folga:%d/%m/%Y}, paga com o trabalho em {pagar:%d/%m/%Y}"},
                                origem="GESTAO")
                            r.update(pedido_id=o["id"], aprovado=o["status"] == "APROVADA")
                        except ErroDeValidacao as e:
                            r.update(ok=False, erro=str(e))
                    p["pares"].append(r)
        except NaoEncontrado as e:
            p.update(nome=p.get("nome") or f"pessoa nº {cid}", erro=str(e))
        pessoas.append(p)
    entram = sum(1 for p in pessoas for r in p["pares"] if r["ok"])
    return {"simulado": simular, "pares": [{"folga": f.isoformat(), "pagar": g.isoformat()} for f, g in lista],
            "pessoas": pessoas, "entram": entram,
            "ficam_de_fora": sum(1 for p in pessoas for r in p["pares"] if not r["ok"])
                             + sum(len(lista) for p in pessoas if p.get("erro")),
            "aprovadas": sum(1 for p in pessoas for r in p["pares"] if r.get("aprovado"))}


# ---------------------------------------------------------------------------
# A qualidade e as rondas do recorte (27/10/2026: as abas saíram do menu e viraram
# visões do Quadro — com o MESMO filtro de funcionários e o mesmo período)
# ---------------------------------------------------------------------------
MAX_NOITES = 14


def pessoas_do_recorte(conn: Connection, quem: Quem, f: dict, inicio: dt.date, fim: dt.date) -> list[dict]:
    from . import filtro_pessoas
    return filtro_pessoas.aplicar(conn, quem, cadastros.listar_colaboradores(conn, so_ativos=True), f, inicio, fim)[0]


def qualidade_do_recorte(conn: Connection, quem: Quem, de, ate, f: Optional[dict] = None) -> dict:
    from . import qualidade
    inicio, fim = periodo(de, ate)
    ids = [int(p["id"]) for p in pessoas_do_recorte(conn, quem, f or {}, inicio, fim)]
    return qualidade.avaliar(conn, ids, inicio, fim, esperar=0)


def rondas_do_recorte(conn: Connection, quem: Quem, de, ate, f: Optional[dict] = None) -> dict:
    from . import rondas
    inicio, fim = periodo(de, ate)
    if not rondas.disponivel(conn):
        return {"turnos": [], "disponivel": False}
    if (fim - inicio).days + 1 > MAX_NOITES:
        inicio = fim - dt.timedelta(days=MAX_NOITES - 1)
    ids = {int(p["id"]) for p in pessoas_do_recorte(conn, quem, f or {}, inicio, fim)}
    turnos = []
    dia = fim
    while dia >= inicio:
        for t in rondas.da_noite(conn, dia, quem.obras):
            if int(t["colaborador_id"]) in ids:
                turnos.append({**t, "noite": dia.isoformat()})
        dia -= dt.timedelta(days=1)
    return {"turnos": turnos, "disponivel": True, "de": inicio.isoformat(), "ate": fim.isoformat(),
            "por_turno": rondas.QUANTAS}


# ---------------------------------------------------------------------------
# O mapa
# ---------------------------------------------------------------------------
MAX_PONTOS_NO_MAPA = 4000


def mapa(conn: Connection, quem: Quem, de, ate, f: Optional[dict] = None) -> dict:
    """O quadro no mapa (21/10/2026, o dono: "visualizar geograficamente a quantidade
    de funcionários batendo ponto num período ou dia, para entender onde tem mais
    gente"). Uma bolha por obra (quem bateu, completos, buracos, faltas, dia a dia)
    e, se pedido, o ponto de cada batida (fora da cerca em destaque). Os filtros são
    os do Quadro — a mesma conta, sem divergir."""
    r = montar(conn, quem, de, ate, f)
    obras = {o["codigo"]: cadastros.obra_para_json(o) for o in cadastros.listar_obras(conn, so_ativas=False)}
    com_lugar, sem_lugar = [], []
    for o in r["por_obra"]:
        cad = obras.get(o["obra"]) or {}
        item = {"codigo": o["obra"], "nome": cad.get("nome") or "", "municipio": cad.get("municipio"),
                "latitude": cad.get("latitude"), "longitude": cad.get("longitude"),
                "raio_metros": cad.get("raio_metros"), "bateram": o["bateram"], "pessoas": o["pessoas"],
                "contagem": o["contagem"], "por_dia": o["por_dia"]}
        (com_lugar if item["latitude"] is not None and item["longitude"] is not None else sem_lugar).append(item)
    ids = r["_ids"]
    pontos = db.todos(conn, f"""
        SELECT m.latitude, m.longitude, m.dentro_da_cerca, o.codigo AS obra, m.data_referencia
          FROM ponto.marcacoes m JOIN public.obras o ON o.id = m.obra_id
         WHERE m.data_referencia BETWEEN :i AND :f AND m.status <> 'REJEITADA'
           AND m.latitude IS NOT NULL AND m.colaborador_id = ANY(:ids)
           {"AND m.obra_id = ANY(:obras)" if quem.obras is not None else ""}
         ORDER BY m.id DESC LIMIT :lim""", i=r["de"], f=r["ate"], ids=ids or [0],
                    obras=list(quem.obras or []), lim=MAX_PONTOS_NO_MAPA) if ids else []
    return {
        "de": r["de"], "ate": r["ate"], "pessoas_no_recorte": r["pessoas_no_recorte"], "contagem": r["contagem"],
        "obras": sorted(com_lugar, key=lambda x: -x["bateram"]), "sem_lugar": sorted(sem_lugar, key=lambda x: -x["bateram"]),
        "dias": [d["data"] for d in r["por_dia"]],
        "pontos": [{"lat": float(p["latitude"]), "lon": float(p["longitude"]), "fora": p["dentro_da_cerca"] is False,
                    "obra": p["obra"], "data": p["data_referencia"].isoformat()} for p in pontos],
        "pontos_cortados": len(pontos) >= MAX_PONTOS_NO_MAPA,
    }


# ---------------------------------------------------------------------------
# COMPLETAR O PERÍODO DE UMA PESSOA PELA ESCALA (13/11/2026)
#
# O dono: *"digamos que a pessoa trabalhou determinada obra e eu quero bater os pontos de uma semana inteira: botar o
# dia de início, o dia de fim e bater a batida padrão da escala (…) com uma tacada só (…) Eventualmente corrigir todos
# os pontos da pessoa numa semana: um dia não bateu, outro esqueceu uma batida (…) o sistema tem que ter só o cuidado
# de confirmar, e obviamente não bater por cima das batidas que já existem."*
#
# Primeiro a PRÉVIA (`previa_do_periodo`): dia a dia, o que existe e o que entraria. Depois a inclusão
# (`completar_periodo`), só nos dias que quem lança confirmou. Em cada dia entram SÓ as batidas que a escala previa e
# que faltam (`espelho` › "faltando") — a que existe nunca é tocada, e o horário que já tem pedido esperando também não
# entra de novo. O caminho é o do lote do quadro: um ajuste da gestão por batida, aprovado na hora, marcado "em lote"
# (não conta contra a pessoa na qualidade), com as travas de sempre (mês fechado, batida repetida).
# ---------------------------------------------------------------------------
MAX_DIAS_PERIODO = 31


def _hora_do_minuto(minuto: int) -> str:
    m = int(minuto) % 1440
    return f"{m // 60:02d}:{m % 60:02d}" + (" (dia seguinte)" if int(minuto) >= 1440 else "")


def _periodo_da_pessoa(de, ate) -> tuple[dt.date, dt.date]:
    inicio, fim = _data(de, "de"), _data(ate, "ate")
    if fim < inicio:
        inicio, fim = fim, inicio
    hoje = horario.hoje()
    if inicio > hoje:
        raise ErroDeValidacao("o período ainda não começou", campo="de")
    fim = min(fim, hoje)
    if (fim - inicio).days + 1 > MAX_DIAS_PERIODO:
        raise ErroDeValidacao(f"no máximo {MAX_DIAS_PERIODO} dias de cada vez", campo="ate")
    return inicio, fim


def previa_do_periodo(conn: Connection, quem: Quem, colaborador_id: int, de, ate) -> dict:
    """O que entraria, dia a dia: DIA_INTEIRO (sem batida nenhuma — a escala inteira), COMPLETAR (já tem batida — só
    as que faltam), ou NADA (com o porquê: completo, descanso, abonado, mês fechado…)."""
    from . import competencias, ocorrencias
    pessoa = ocorrencias.exigir_pessoa_no_alcance(conn, quem, int(colaborador_id))
    inicio, fim = _periodo_da_pessoa(de, ate)
    esp = espelho.montar(conn, int(colaborador_id), inicio, fim)
    fechadas: dict = {}
    dias = []
    for d in esp["dias"]:
        data = dt.date.fromisoformat(d["data"])
        comp = data.replace(day=1)
        if comp not in fechadas:
            fechadas[comp] = competencias.esta_fechada(conn, comp)
        batidas = [b["hora"] for b in d["batidas"] if b.get("status") != "REJEITADA"]
        obras_do_dia = sorted({b["obra"] for b in d["batidas"] if b.get("status") != "REJEITADA" and b.get("obra")})
        incluir = [{"rotulo": f["rotulo"], "hora": _hora_do_minuto(f["minuto"])} for f in d["faltando"]]
        if fechadas[comp]:
            tipo, nota = "NADA", "mês fechado — reabra o mês para mexer"
        elif incluir and not batidas:
            tipo, nota = "DIA_INTEIRO", "sem nenhuma batida: entra o dia inteiro da escala"
        elif incluir:
            tipo, nota = "COMPLETAR", "já tem batida: entram só as que faltam, as que existem ficam como estão"
        else:
            tipo, incluir = "NADA", []
            oc = (d.get("ocorrencia") or {}).get("rotulo")
            nota = ("completo" if batidas else oc or {"DESCANSO": "descanso", "SEM_ESCALA": "sem escala",
                                                        "ABONADO": "abonado", "COMPENSADO": "compensado"}.get(
                d.get("situacao"), "a escala não prevê batida neste dia"))
        dias.append({"data": d["data"], "dia_semana": d.get("dia_semana"), "situacao": d.get("situacao"),
                     "batidas": batidas, "obras": obras_do_dia, "incluir": incluir, "tipo": tipo, "nota": nota})
    # A OBRA (13/11/2026, o dono: "precisa definir a obra antes de incluir"): quem lança escolhe; a sugerida é a em que
    # a pessoa mais bateu nos últimos dias, ou a do cadastro.
    sugerida = cadastros.obra_pelo_ponto(conn, int(colaborador_id)) or (
        cadastros.resolver_obra(conn, pessoa.get("obra_codigo")) if pessoa.get("obra_codigo") else None)
    return {"pessoa": {"id": int(pessoa["id"]), "nome": pessoa["nome"]}, "de": inicio.isoformat(),
            "obra_sugerida": ({"id": int(sugerida["id"]), "codigo": sugerida["codigo"]} if sugerida else None),
            "ate": fim.isoformat(), "escala": next((d.get("escala") for d in esp["dias"] if d.get("escala")), None),
            "dias": dias, "dias_inteiros": sum(1 for x in dias if x["tipo"] == "DIA_INTEIRO"),
            "dias_completar": sum(1 for x in dias if x["tipo"] == "COMPLETAR"),
            "batidas": sum(len(x["incluir"]) for x in dias)}


def completar_periodo(quem: Quem, colaborador_id: int, datas: list, *, motivo: str, obra) -> list[dict]:
    """Inclui, em cada dia confirmado, as batidas da escala que faltam, NA OBRA escolhida. Cada dia na sua transação:
    ou entram todas as daquele dia, ou nenhuma — e um dia recusado não desfaz os outros."""
    motivo = _motivo_do_lote(motivo)
    if obra in (None, ""):
        raise ErroDeValidacao("escolha a obra em que as batidas entram", campo="obra")
    with db.conexao() as conn:
        a_obra = cadastros.resolver_obra(conn, obra)
    if not a_obra or (quem.obras is not None and int(a_obra["id"]) not in quem.obras):
        raise ErroDeValidacao("obra não encontrada — escolha na lista", campo="obra")
    try:
        datas = sorted({_data(x, "datas") for x in (datas or [])})
    except ErroDeValidacao:
        raise ErroDeValidacao("lista de dias ilegível", campo="datas") from None
    if not datas:
        raise ErroDeValidacao("marque ao menos um dia", campo="datas")
    if len(datas) > MAX_DIAS_PERIODO or (datas[-1] - datas[0]).days + 1 > MAX_DIAS_PERIODO:
        raise ErroDeValidacao(f"no máximo {MAX_DIAS_PERIODO} dias de cada vez", campo="datas")
    if datas[-1] > horario.hoje():
        raise ErroDeValidacao("dia no futuro", campo="datas")

    def completar_dia(conn, pessoa, d, dia):
        if not d["faltando"]:
            raise ErroDeValidacao("neste dia não falta batida pela escala (ou já tem pedido esperando)")
        feitas = [_ajuste_em_lote(conn, quem, pessoa, d, dia, int(f["minuto"]), motivo, obra=a_obra["codigo"])
                  for f in d["faltando"]]
        return {"hora": " · ".join(x["hora"] for x in feitas), "batidas": len(feitas), "obra": a_obra["codigo"],
                "aprovado": all(x["aprovado"] for x in feitas), "status": feitas[-1]["status"]}

    return _cada_item(quem, [{"colaborador_id": int(colaborador_id), "data": x.isoformat()} for x in datas],
                      completar_dia)
