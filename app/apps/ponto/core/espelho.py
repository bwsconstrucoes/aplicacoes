# -*- coding: utf-8 -*-
"""
O espelho de ponto: cada dia de uma pessoa, com as batidas, a escala, o
feriado, a ocorrência e o resultado do cálculo do dia.

É o que a gestão mostra, o que o "meu ponto" do celular mostra, o que o banco de
horas soma e o que os alertas leem. Um lugar só — se a regra mudar, muda para
todos ao mesmo tempo, e ninguém vê um número na gestão e outro no celular.

O QUE ENTRA NO CÁLCULO:
  · batidas VALIDA, AJUSTADA e EM_ANALISE. A em análise entra porque ainda
    não foi rejeitada — e o dia mostra que tem batida em análise, para ninguém
    tomar o número como definitivo. REJEITADA não entra.
  · ocorrências APROVADAS. As pendentes aparecem no dia, mas não mudam a conta.

DIAS QUE NÃO SE JULGAM: o futuro, o dia de hoje enquanto não acabou (sem
batida às 8h não é falta), antes da admissão e depois da demissão.
"""
from __future__ import annotations

import datetime as dt
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from ..erros import ErroDeValidacao, NaoEncontrado
from . import ajustes, apuracao, ausencias_do_cadastro, aviso_previo, cadastros, escalas, feriados
from . import vigencia as vigencia_do_ponto

MAX_DIAS = 400

# Ocorrência aprovada → o código que o cálculo do dia entende como abono.
ABONO_POR_TIPO = {
    "ATESTADO": "ATESTADO", "LICENCA": "LICENCA", "FERIAS": "FERIAS",
    "AFASTAMENTO": "AFASTAMENTO", "ABONO": "ABONO",
    "FOLGA_BANCO": "FOLGA_COMPENSATORIA", "COMPENSACAO": "FOLGA_COMPENSATORIA",
}
ROTULO_TIPO = {
    "ATESTADO": "Atestado", "LICENCA": "Licença", "FERIAS": "Férias",
    "AFASTAMENTO": "Afastamento", "ABONO": "Abono", "AJUSTE_BATIDA": "Ajuste de batida",
    "COMPENSACAO": "Compensação", "FOLGA_BANCO": "Folga do banco de horas",
}
# Os abonos com nome próprio (26/10/2026, o dono: "situações de viagem — a pessoa está
# em viagem pela empresa e aquelas horas vão ser abonadas — e dispensa"). São ABONO
# (o dia não é descontado nem vira débito no banco); o subtipo diz qual.
SUBTIPOS_ABONO = {"VIAGEM": "Viagem a serviço", "DISPENSA": "Dispensa pela empresa"}


def _nao_abonam(conn: Connection) -> set:
    from . import tipos_ausencia
    try:
        return tipos_ausencia.nao_abonam(conn)
    except Exception:  # noqa: BLE001 — sem a lista, tudo abona, como antes da 017
        return set()


def rotulo_da_ocorrencia(o: dict) -> str:
    """O nome do dia justificado: o tipo, ou o abono com nome próprio."""
    if o.get("rotulo"):                    # a do cadastro do ERP / da folha já vem com nome (31/12/2026)
        return str(o["rotulo"])
    if o.get("tipo") == "ABONO" and int(o.get("minutos") or 0) > 0:      # só as horas que faltaram
        m = int(o["minutos"])
        nome = SUBTIPOS_ABONO.get(o.get("subtipo") or "", ROTULO_TIPO["ABONO"])
        return f"{nome} — {m // 60}h{m % 60:02d} abonadas"
    if o.get("tipo") == "ABONO" and o.get("subtipo") in SUBTIPOS_ABONO:
        return SUBTIPOS_ABONO[o["subtipo"]]
    from .ocorrencias import NOME_DECLARACAO
    if o.get("tipo") == "ATESTADO" and o.get("subtipo") == "DECL_HORAS" and o.get("abono_minutos"):
        m = int(o["abono_minutos"])
        return f"Declaração de comparecimento — {m // 60}h{m % 60:02d} abonadas"
    if o.get("tipo") == "ATESTADO" and o.get("subtipo") in NOME_DECLARACAO:
        return NOME_DECLARACAO[o["subtipo"]]
    # a troca de plantão confirmada (31/10/2026, trocas.py): o espelho diz com quem
    if o.get("tipo") == "COMPENSACAO" and o.get("subtipo") == "HORAS":
        return "Compensação de horas"
    if o.get("tipo") == "COMPENSACAO" and str(o.get("descricao") or "").startswith(("Troca de plantão com", "Permuta com")):
        return str(o["descricao"]).split(":")[0]
    return ROTULO_TIPO[o["tipo"]]


def _dias(inicio: dt.date, fim: dt.date):
    atual = inicio
    while atual <= fim:
        yield atual
        atual += dt.timedelta(days=1)


def obra_vizinha(dias_com_batida: list[dt.date], por_dia: dict, dia: dt.date) -> Optional[int]:
    """PURA. A obra do dia com batida mais perto do `dia`: o último antes dele; sem nenhum antes, o primeiro depois."""
    import bisect
    i = bisect.bisect_left(dias_com_batida, dia)
    vizinho = dias_com_batida[i - 1] if i > 0 else (dias_com_batida[i] if i < len(dias_com_batida) else None)
    return por_dia[vizinho][0]["obra_id"] if vizinho else None


class _EscalasCarregadas(escalas.EscalasDaPessoa):
    """As vigências de uma pessoa, já lidas pelo Lote (sem ir ao banco de novo)."""

    def __init__(self, vigencias: list[dict], padrao, trabalhados: tuple = ()):
        self.vigencias, self.padrao, self._cache, self._trabalhados = vigencias, padrao, {}, trabalhados


class Lote:
    """O que o espelho lê do banco, para MUITAS pessoas de uma vez (21/10/2026, o
    quadro do ponto: "o dia de todas as pessoas"). Sem isto, cada pessoa custava
    uma dezena de consultas; com 500 pessoas, milhares. O cálculo do dia continua
    o MESMO do espelho — só a leitura muda —, e por isso o quadro e o espelho de
    cada um nunca divergem. As rondas do vigia não entram (o quadro não as mostra)."""

    def __init__(self, conn: Connection, pessoas: list[dict], inicio: dt.date, fim: dt.date):
        ids = [int(p["id"]) for p in pessoas]
        self.pessoas = {int(p["id"]): p for p in pessoas}
        extra = (", m.sem_internet, m.recebida_em" if db.tem_coluna(conn, "marcacoes", "sem_internet")
                 else ", FALSE AS sem_internet, NULL::timestamptz AS recebida_em")
        self.batidas: dict[int, list[dict]] = {}
        for b in db.todos(conn, """
            SELECT m.colaborador_id, m.id, m.nsr, m.timestamp_servidor, m.data_referencia, m.obra_id, m.status,
                   m.dentro_da_cerca, m.distancia_metros, m.origem, m.foto_id, m.motivo_analise,
                   m.registrado_por, m.latitude, m.longitude, o.codigo AS obra_codigo""" + extra + """
              FROM ponto.marcacoes m JOIN public.obras o ON o.id = m.obra_id
             WHERE m.colaborador_id = ANY(:ids) AND m.data_referencia BETWEEN :i AND :f
               AND m.status <> 'REJEITADA'
             ORDER BY m.timestamp_servidor""", ids=ids, i=inicio - dt.timedelta(days=1), f=fim):
            self.batidas.setdefault(int(b["colaborador_id"]), []).append(b)
        self.ocorrencias: dict[int, list[dict]] = {}
        for o in db.todos(conn, """
            SELECT colaborador_id, id, tipo, subtipo, status, data_inicio, data_fim, dia_trabalhado, descricao, minutos,
                   horario, """ + _col_abono(conn) + """
              FROM ponto.ocorrencias
             WHERE colaborador_id = ANY(:ids) AND status NOT IN ('NEGADA', 'CANCELADA')
               AND ((data_fim >= :i AND data_inicio <= :f) OR (dia_trabalhado BETWEEN :i AND :f))
             ORDER BY id""", ids=ids, i=inicio, f=fim):
            self.ocorrencias.setdefault(int(o["colaborador_id"]), []).append(o)
        # o afastamento e as férias registrados FORA do ponto (31/12/2026, ausencias_do_cadastro.py)
        for cid, de_fora in ausencias_do_cadastro.das_pessoas(conn, pessoas, inicio, fim).items():
            self.ocorrencias.setdefault(cid, []).extend(de_fora)
        self.pre_assinaladas = _pre_assinaladas(conn)
        self.nao_abonam = _nao_abonam(conn)
        from . import he_negada
        self.he_negadas = he_negada.das_pessoas(conn, ids, inicio, fim)
        self.avisos = aviso_previo.dos(conn, ids)          # a redução do aviso prévio trabalhado (30/11/2026)
        padrao = escalas.escala_padrao(conn)
        vig: dict[int, list[dict]] = {}
        for v in db.todos(conn, """
            SELECT ce.colaborador_id AS dono, ce.vigencia_inicio, ce.ciclo_data_base, e.*
              FROM ponto.colaborador_escalas ce JOIN ponto.escalas e ON e.id = ce.escala_id
             WHERE ce.colaborador_id = ANY(:ids) ORDER BY ce.vigencia_inicio""", ids=ids):
            vig.setdefault(int(v.pop("dono")), []).append(v)
        ciclo = [cid for cid, vs in vig.items() if any(v["tipo"] == "CICLO_12X36" for v in vs)]
        trab = escalas.dias_trabalhados(conn, ciclo)
        self.escalas = {cid: _EscalasCarregadas(vig.get(cid, []), padrao, trab.get(cid, ())) for cid in ids}
        self.calendario = feriados.Calendario(conn, inicio, fim)


def _col_abono(conn: Connection) -> str:
    """A quantidade de horas abonada da declaração (migração 020): sem a coluna, vazio."""
    return "abono_minutos" if db.tem_coluna(conn, "ocorrencias", "abono_minutos") else "NULL::integer AS abono_minutos"


def _abono_da_declaracao(o: dict, escala, dia: dt.date) -> int:
    """PURA. Os minutos que a declaração abona no dia. "Só o período" (30/10/2026): só a parte do período escrito
    que cai DENTRO da jornada — a declaração das 6h20 às 9h45, numa escala que começa às 7h, abona 2h45, não 3h25
    (o que veio antes do expediente não era hora devida). "Uma quantidade de horas": o que quem aprovou disse."""
    if o.get("subtipo") == "DECL_HORAS":
        return int(o.get("abono_minutos") or 0)
    if o.get("subtipo") != "DECL_PERIODO":
        return 0
    minutos = int(o.get("minutos") or 0)
    if not o.get("horario") or escala is None:
        return minutos
    ini = apuracao.minutos_desde(dia, horario.para_local(o["horario"]))
    fim = ini + minutos
    return sum(max(0, min(fim, s) - max(ini, e)) for e, s in escala.periodos(dia))


def _minutos_previstos(escala, dia: dt.date) -> int:
    return sum(max(0, s - e) for e, s in escala.periodos(dia)) if escala is not None else 0


def _rendeu_na_compensacao(conn: Connection, colaborador_id: int, o: dict, por_dia: dict, inicio: dt.date,
                           fim: dt.date, vigencias, calendario, pessoa: dict, pre_assinaladas: set) -> int:
    """Os minutos que o DIA TRABALHADO de uma compensação rendeu além do previsto dele (29/10/2026): é o que paga
    a folga. Num dia de descanso, tudo o que trabalhou; num dia de trabalho, só o que passou da escala."""
    return int(_apurar_um_dia(conn, colaborador_id, o["dia_trabalhado"], por_dia, inicio, fim, vigencias, calendario,
                              pessoa, pre_assinaladas).extra or 0)


# A COMPENSAÇÃO DE HORAS (06/11/2026, o dono: "é uma compensação, não é de um dia, é de horas"): a turma ficou até
# as 20h17 na quinta e sai mais cedo na sexta. As horas a mais de um dia (`dia_trabalhado`) pagam as horas a menos
# de outro (`data_inicio`) — nem mais, nem menos: o que sobra da quinta continua hora extra; o que falta na sexta
# continua devendo. Ninguém ganha "folga" de dia inteiro, e o que se trabalha no dia mais curto conta normalmente.
SUBTIPO_HORAS = "HORAS"


def compensacao_de_horas(o: dict) -> bool:
    return o.get("tipo") == "COMPENSACAO" and o.get("subtipo") == SUBTIPO_HORAS


def e_troca(o: dict) -> bool:
    return str(o.get("descricao") or "").startswith(("Troca de plantão com", "Permuta com"))


def paga_depois(o: dict) -> bool:
    """A FOLGA QUE SE PAGA DEPOIS (21/11/2026, o dono, no recesso de fim de ano pago com sábados de janeiro: "o dia
    que não foi trabalhado fica como folga, compensação a ser paga no futuro (…) lá na frente, quando aquele sábado
    não acontecer, o sistema lança uma falta automática dizendo o motivo"). A folga fica abonada no mês dela, para
    sempre — a folha daquele mês não muda depois de fechada e assinada —, e o que o dia trabalhado não pagar vira
    falta NELE, no mês dele. Quando o dia trabalhado vem ANTES da folga, fica a regra de 29/10/2026: a folga não
    paga é que vira falta (os dois casos põem a falta no mais tarde dos dois dias)."""
    return (o.get("tipo") == "COMPENSACAO" and not compensacao_de_horas(o) and not e_troca(o)
            and o.get("dia_trabalhado") is not None and o.get("data_fim") is not None
            and o["dia_trabalhado"] > o["data_fim"])


def _br(d: dt.date) -> str:
    return f"{d:%d/%m/%Y}"


def _folgas_br(o: dict) -> str:
    i, f = o["data_inicio"], o["data_fim"]
    return _br(i) if i == f else f"{i:%d/%m} a {_br(f)}"


def _hm(minutos: int) -> str:
    return f"{int(minutos) // 60}h{int(minutos) % 60:02d}"


def _apurar_um_dia(conn: Connection, colaborador_id: int, dia: dt.date, por_dia: dict, inicio: dt.date,
                   fim: dt.date, vigencias, calendario, pessoa: dict, pre_assinaladas: set):
    """O cálculo cru de um dia (sem abono), lendo do banco se ele está fora do período montado."""
    if inicio - dt.timedelta(days=1) <= dia <= fim:
        do_dia = por_dia.get(dia, [])
    else:
        do_dia = db.todos(conn, """SELECT timestamp_servidor, obra_id FROM ponto.marcacoes
                                    WHERE colaborador_id = :c AND data_referencia = :d AND status <> 'REJEITADA'
                                    ORDER BY timestamp_servidor""", c=colaborador_id, d=dia)
    escala, _ = vigencias.no_dia(dia)
    cal = calendario if inicio <= dia <= fim else feriados.Calendario(conn, dia, dia)
    obra = do_dia[0]["obra_id"] if do_dia else pessoa.get("obra_id")
    return apuracao.apurar_dia(dia, escala, [horario.para_local(b["timestamp_servidor"]) for b in do_dia],
                               feriado=bool(cal.feriado(dia, obra)), intervalo_pre_assinalado=obra in pre_assinaladas)


def _pre_assinaladas(conn: Connection) -> set[int]:
    """As obras de intervalo pré-assinalado (só entrada e saída — migração 009)."""
    return ({int(l["obra_id"]) for l in db.todos(
        conn, "SELECT obra_id FROM ponto.obra_config WHERE intervalo_pre_assinalado")}
        if db.tem_coluna(conn, "obra_config", "intervalo_pre_assinalado") else set())


def montar(conn: Connection, colaborador_id: int, inicio: dt.date, fim: dt.date, *,
           hoje: Optional[dt.date] = None, agora: Optional[dt.datetime] = None,
           lote: Optional[Lote] = None) -> dict:
    """O espelho de `inicio` a `fim` (inclusive). Com `lote`, lê dele (o período do
    lote tem de cobrir o pedido)."""
    if fim < inicio:
        raise ErroDeValidacao("fim antes do início", campo="fim")
    if (fim - inicio).days + 1 > MAX_DIAS:
        raise ErroDeValidacao(f"período máximo do espelho: {MAX_DIAS} dias", campo="fim")
    pessoa = (lote.pessoas.get(int(colaborador_id)) if lote is not None
              else cadastros.colaborador_por_id(conn, colaborador_id))
    if not pessoa:
        raise NaoEncontrado("pessoa não encontrada")
    hoje = hoje or horario.hoje()
    agora = agora or horario.agora()

    # A batida guardada sem internet (migração 012): o espelho mostra quando chegou.
    extra = (", m.sem_internet, m.recebida_em" if db.tem_coluna(conn, "marcacoes", "sem_internet")
             else ", FALSE AS sem_internet, NULL::timestamptz AS recebida_em")
    batidas = lote.batidas.get(int(colaborador_id), []) if lote is not None else db.todos(conn, """
        SELECT m.id, m.nsr, m.timestamp_servidor, m.data_referencia, m.obra_id, m.status,
               m.dentro_da_cerca, m.distancia_metros, m.origem, m.foto_id, m.motivo_analise,
               m.registrado_por, m.latitude, m.longitude, o.codigo AS obra_codigo""" + extra + """
          FROM ponto.marcacoes m JOIN public.obras o ON o.id = m.obra_id
         WHERE m.colaborador_id = :c AND m.data_referencia BETWEEN :i AND :f
           AND m.status <> 'REJEITADA'
         ORDER BY m.timestamp_servidor
    """, c=colaborador_id, i=inicio - dt.timedelta(days=1), f=fim)
    # O ponto vale a partir de 16/10/2026 (vigencia.py): o que veio antes não entra.
    vale_desde = vigencia_do_ponto.inicio(conn)
    por_dia: dict[dt.date, list[dict]] = {}
    for b in batidas:
        if b["data_referencia"] >= vale_desde:
            por_dia.setdefault(b["data_referencia"], []).append(b)

    if lote is not None:
        ocorrencias = lote.ocorrencias.get(int(colaborador_id), [])
        pre_assinaladas = lote.pre_assinaladas
        nao_abonam = lote.nao_abonam
        vigencias = lote.escalas[int(colaborador_id)]
        calendario = lote.calendario
        he_negadas = lote.he_negadas
        aviso = getattr(lote, "avisos", {}).get(int(colaborador_id))
        rondas_do_periodo: dict = {}
    else:
        ocorrencias = db.todos(conn, """
            SELECT id, tipo, subtipo, status, data_inicio, data_fim, dia_trabalhado, descricao, minutos, horario,
                   """ + _col_abono(conn) + """
              FROM ponto.ocorrencias
             WHERE colaborador_id = :c AND status NOT IN ('NEGADA', 'CANCELADA')
               AND ((data_fim >= :i AND data_inicio <= :f)
                    OR (dia_trabalhado BETWEEN :i AND :f))
             ORDER BY id
        """, c=colaborador_id, i=inicio, f=fim)
        # o afastamento e as férias registrados FORA do ponto (31/12/2026, ausencias_do_cadastro.py)
        ocorrencias += ausencias_do_cadastro.da_pessoa(conn, pessoa, inicio, fim)
        pre_assinaladas = _pre_assinaladas(conn)
        nao_abonam = _nao_abonam(conn)
        vigencias = escalas.EscalasDaPessoa(conn, colaborador_id)
        calendario = feriados.Calendario(conn, inicio, fim)
        from . import he_negada
        he_negadas = he_negada.das_pessoas(conn, [int(colaborador_id)], inicio, fim)
        aviso = aviso_previo.dos(conn, [int(colaborador_id)]).get(int(colaborador_id))
        # As rondas surpresa do vigia noturno (13/10/2026): ficam no dia da entrada do
        # turno. Não entram na conta da jornada — só aparecem.
        from . import rondas as _rondas
        rondas_do_periodo = _rondas.da_pessoa(conn, colaborador_id, inicio, fim)
    admissao, demissao = pessoa.get("admissao"), pessoa.get("demissao")

    # A COMPENSAÇÃO CONFERIDA (29/10/2026, o dono: "como o sistema trata uma compensação que ainda não
    # aconteceu, e se ela não acontecer?" — "automático"). A folga vale enquanto o dia trabalhado não passou;
    # passado, ela só fica abonada no que o dia trabalhado RENDEU além do previsto; o resto vira falta (ou falta
    # parcial), com o aviso "compensação não cumprida". E quem bateu no dia da folga tem essas horas contadas.
    rendeu: dict[int, int] = {}

    def folga_coberta(o: dict, dia: dt.date) -> Optional[int]:
        """None = ainda a cumprir; senão, os minutos da folga deste dia cobertos pelo dia trabalhado."""
        if o["dia_trabalhado"] >= hoje:
            return None
        if o["id"] not in rendeu:
            rendeu[o["id"]] = _rendeu_na_compensacao(conn, int(colaborador_id), o, por_dia, inicio, fim, vigencias,
                                                     calendario, pessoa, pre_assinaladas)
        sobra = rendeu[o["id"]]
        for f in _dias(o["data_inicio"], o["data_fim"]):
            precisa = _minutos_previstos(vigencias.no_dia(f)[0], f)
            if f == dia:
                return min(sobra, precisa) if precisa else 0
            sobra = max(0, sobra - precisa)
        return 0

    def devido_e_coberto(o: dict) -> tuple[int, int]:
        """Na folga paga depois: (os minutos das folgas, quanto o dia trabalhado pagou deles)."""
        devido = sum(_minutos_previstos(vigencias.no_dia(f)[0], f) for f in _dias(o["data_inicio"], o["data_fim"]))
        if o["id"] not in rendeu:
            rendeu[o["id"]] = _rendeu_na_compensacao(conn, int(colaborador_id), o, por_dia, inicio, fim, vigencias,
                                                     calendario, pessoa, pre_assinaladas)
        return devido, min(rendeu[o["id"]], devido)

    # a compensação de horas: quanto cada uma cobre = o menor entre as horas a mais do dia trabalhado e as horas a
    # menos do dia curto (as duas contas cruas, sem abono) — e só depois de o dia trabalhado ter passado
    horas_aprovadas = [o for o in ocorrencias if o["status"] == "APROVADA" and compensacao_de_horas(o)
                       and o.get("dia_trabalhado")]
    cobertura: dict[int, int] = {}
    for o in horas_aprovadas:
        if o["dia_trabalhado"] >= hoje or o["data_inicio"] >= hoje:
            cobertura[o["id"]] = 0
            continue
        a_mais = _apurar_um_dia(conn, int(colaborador_id), o["dia_trabalhado"], por_dia, inicio, fim, vigencias,
                                calendario, pessoa, pre_assinaladas)
        a_menos = _apurar_um_dia(conn, int(colaborador_id), o["data_inicio"], por_dia, inicio, fim, vigencias,
                                 calendario, pessoa, pre_assinaladas)
        cobertura[o["id"]] = max(0, min(int(a_mais.extra or 0), int(a_menos.debito or 0)))

    dias, anterior_ultima = [], None
    vespera = por_dia.get(inicio - dt.timedelta(days=1)) or []
    if vespera:
        anterior_ultima = vespera[-1]["timestamp_servidor"]
    dias_com_batida = sorted(por_dia)
    codigo_da_obra = {b["obra_id"]: b.get("obra_codigo") for b in batidas}
    if pessoa.get("obra_id"):
        codigo_da_obra.setdefault(pessoa["obra_id"], pessoa.get("obra_codigo"))
    for dia in _dias(inicio, fim):
        do_dia = por_dia.get(dia, [])
        escala, vigencia = vigencias.no_dia(dia)
        # A obra do dia sem batida — o feriado, a falta (31/10/2026, o dono: "para efeito de feriado, a obra onde a
        # pessoa está trabalhando funciona?"): a do dia com batida mais perto (antes; senão, depois); só sem
        # batida nenhuma no período, a do cadastro. Antes era sempre a do cadastro, e quem não tem obra nele
        # (o administrativo) perdia o feriado estadual e o municipal — o dia virava falta.
        obra_do_dia = (do_dia[0]["obra_id"] if do_dia
                       else obra_vizinha(dias_com_batida, por_dia, dia) or pessoa.get("obra_id"))
        nome_feriado = calendario.feriado(dia, obra_do_dia)
        aprovadas = [o for o in ocorrencias if o["status"] == "APROVADA" and not compensacao_de_horas(o)
                     and o["data_inicio"] <= dia <= o["data_fim"] and o["tipo"] in ABONO_POR_TIPO
                     # o afastamento e as férias do cadastro só justificam o dia SEM batida (31/12/2026)
                     and not (ausencias_do_cadastro.e_do_cadastro(o) and do_dia)]
        # a ocorrência do próprio ponto vem antes da do cadastro: é a que tem pedido e documento para abrir
        aprovadas.sort(key=ausencias_do_cadastro.e_do_cadastro)
        # A declaração de comparecimento (27/10/2026): abona o dia todo só se quem aprovou
        # escolheu "o dia todo"; "só o período" abona os minutos declarados; "nada", nada.
        compensacao_falhou, a_cumprir = None, None
        for o in [o for o in aprovadas if o["tipo"] == "COMPENSACAO" and o.get("dia_trabalhado")]:
            coberto_min = folga_coberta(o, dia)
            if coberto_min is None:
                a_cumprir = o
                continue
            if paga_depois(o):            # a folga fica; o que faltar pagar é falta no dia trabalhado (21/11/2026)
                continue
            previsto_folga = _minutos_previstos(vigencias.no_dia(dia)[0], dia)
            if previsto_folga and coberto_min < previsto_folga:
                aprovadas = [x for x in aprovadas if x is not o]          # a folga não está paga: o dia é julgado
                # INCOMPLETA × NÃO CUMPRIDA (13/11/2026, o dono, com a folga de 03/11 paga pelo sábado 07/11: "to
                # achando que não ta gravando direito"). Gravava certo: o sábado rendeu 8h01 e a terça pedia 9h00 —
                # faltam 0h59, que ficam como falta parcial. O que enganava era o texto "a folga virou falta". Agora:
                # cobriu parte = "incompleta", com quanto faltou; não cobriu nada = "não cumprida".
                dt_ = o["dia_trabalhado"]
                if coberto_min:
                    rot = (f"Compensação incompleta — {dt_:%d/%m} cobriu {_hm(coberto_min)} das {_hm(previsto_folga)}; "
                           f"faltam {_hm(previsto_folga - coberto_min)}")
                else:
                    rot = f"Compensação não cumprida (trabalhar em {dt_:%d/%m}) — nada coberto"
                compensacao_falhou = {"id": o["id"], "rotulo": rot, "minutos": coberto_min,
                                      "subtipo": "COMPENSACAO_INCOMPLETA" if coberto_min else "COMPENSACAO_NAO_CUMPRIDA"}
        declaracoes = [o for o in aprovadas if (o["tipo"] == "ATESTADO"
                       and o.get("subtipo") in ("DECL_PERIODO", "DECL_HORAS", "DECL_NADA"))
                       # a licença ou o abono que a Configuração diz que NÃO abona (29/10/2026): o dia
                       # fica justificado, mas as horas são descontadas — como a declaração com "nada"
                       or (o["tipo"], o.get("subtipo")) in nao_abonam
                       # o abono SÓ DAS HORAS QUE FALTARAM (29/10/2026, o Quadro na falta parcial: "trabalha um
                       # período e o resto do período a gente quer abonar"): abona os minutos dele
                       or (o["tipo"] == "ABONO" and int(o.get("minutos") or 0) > 0)]
        aprovadas = [o for o in aprovadas if o not in declaracoes]
        abono_parcial = sum((_abono_da_declaracao(o, escala, dia) if o["tipo"] == "ATESTADO" else int(o.get("minutos") or 0))
                            for o in declaracoes
                            if o["tipo"] == "ATESTADO"
                            or (o["tipo"] == "ABONO" and (o["tipo"], o.get("subtipo")) not in nao_abonam))
        if compensacao_falhou:
            abono_parcial += compensacao_falhou["minutos"]                  # o que o dia trabalhado cobriu
        # a compensação de horas: no dia mais curto, as horas a mais do outro dia cobrem o que faltou
        horas_aqui = []
        for o in horas_aprovadas:
            if o["data_inicio"] != dia:
                continue
            c = cobertura.get(o["id"], 0)
            abono_parcial += c
            rot = (f"Compensação de horas — {_hm(c)} cobertas pelas horas a mais de {o['dia_trabalhado']:%d/%m}" if c
                   else f"Compensação de horas — a compensar com as horas a mais de {o['dia_trabalhado']:%d/%m}"
                   if o["dia_trabalhado"] >= hoje
                   else f"Compensação de horas — {o['dia_trabalhado']:%d/%m} não teve horas a mais; nada coberto")
            horas_aqui.append({"id": o["id"], "rotulo": rot, "subtipo": SUBTIPO_HORAS, "minutos": c})
        pendentes = [o for o in ocorrencias if o["status"].startswith("AGUARDANDO")
                     and (o["data_inicio"] <= dia <= o["data_fim"] or o["dia_trabalhado"] == dia)]
        compensa = [o for o in ocorrencias if o["status"] == "APROVADA" and not compensacao_de_horas(o)
                    and o["tipo"] == "COMPENSACAO" and o["dia_trabalhado"] == dia]
        if dia < vale_desde:                  # antes do ponto valer: nada conta, nada aparece
            aprovadas, pendentes, compensa = [], [], []
        abono = ABONO_POR_TIPO[aprovadas[0]["tipo"]] if aprovadas else None

        so_duas = obra_do_dia in pre_assinaladas
        # A hora de Fortaleza, não a do banco (que vem em UTC): a apuração conta
        # minutos desde a meia-noite do fuso da batida — em UTC, o atraso, a
        # tolerância e a hora noturna saíam 3 h deslocados (achado em 09/10/2026).
        r = apuracao.apurar_dia(dia, escala, [horario.para_local(b["timestamp_servidor"]) for b in do_dia],
                                feriado=bool(nome_feriado), ocorrencia=abono,
                                intervalo_pre_assinalado=so_duas)
        fora_do_calculo = _batidas_fora_do_calculo(dia, do_dia, r.desconsideradas)
        # A REDUÇÃO DO AVISO PRÉVIO (30/11/2026, aviso_previo.py): as 2 h do dia ou os 7 dias do fim, abonados
        aviso_min = (aviso_previo.abono_do_dia(aviso, dia, r.previsto, bool(do_dia))
                     if dia >= vale_desde and not r.abonado else 0)
        aviso_decl = ({"id": None, "rotulo": aviso_previo.ROTULO[aviso["tipo"]], "subtipo": aviso_previo.SUBTIPO,
                       "minutos": aviso_min, "pedido": aviso.get("numero")} if aviso_min else None)
        aviso_alerta = (aviso_previo.alerta_do_dia(
            aviso, dia, previsto=r.previsto, bateu=bool(do_dia), falta=bool(r.falta),
            abonado_por=(aprovadas[0]["tipo"] if (r.abonado and aprovadas) else None),
            trabalhado=r.trabalhado or 0) if dia >= vale_desde and aviso else None)
        if aviso_alerta and aviso_alerta not in r.alertas:
            r.alertas.append(aviso_alerta)
        abono_parcial += aviso_min
        pre_assinalado = (apuracao.intervalo_pre_assinalado(
            dia, escala, [horario.para_local(b["timestamp_servidor"]) for b in do_dia], bool(nome_feriado))
            if so_duas else [])
        coberto = False
        if abono_parcial and not r.abonado:
            if r.previsto and abono_parcial >= r.previsto:
                r.situacao, r.abonado, r.falta, r.debito = "ABONADO", True, False, 0
            elif r.debito:
                r.debito = max(0, r.debito - abono_parcial)
                # a falta parcial toda abonada (29/10/2026): o dia fica certo — o que faltou está justificado
                if not r.debito:                 # o que faltou está todo pago: o aviso de atraso/saída sai junto
                    r.alertas = [a for a in r.alertas if a not in ("ATRASO", "SAIDA_ANTECIPADA")]
                if not r.debito and r.situacao in apuracao.SITUACOES_PARCIAIS:
                    r.situacao, coberto = "OK", True
                    r.alertas = [a for a in r.alertas if a not in ("FALTA_PARCIAL", "BATIDA_FALTANDO")]
        if compensacao_falhou:
            r.alertas.append(compensacao_falhou["subtipo"])
            if r.situacao == "FALTA" and compensacao_falhou["minutos"]:
                # o dia não é falta inteira: a etiqueta "falta" (e o alerta "Falta sem justificativa") saem — o que
                # ficou devendo está dito na compensação incompleta (13/11/2026, o dono: "trabalhou parcial e ficou
                # devendo 59 minutos")
                r.situacao, r.falta = "FALTA_PARCIAL", False
                r.alertas = [a for a in r.alertas if a != "FALTA"]
        if r.situacao == "FALTA" and any(h["minutos"] for h in horas_aqui) and not r.abonado:
            r.situacao, r.falta = "FALTA_PARCIAL", False      # faltou o dia, mas parte dele está paga em horas
            r.alertas = [a for a in r.alertas if a != "FALTA"]
        # trabalhou no dia da folga compensatória: as horas contam (como dia de descanso trabalhado)
        if (r.abonado and do_dia and aprovadas and aprovadas[0]["tipo"] == "COMPENSACAO"):
            r.extra = r.trabalhado
            r.alertas = [a for a in r.alertas if a != "BATIDA_EM_DIA_ABONADO"] + ["TRABALHOU_NA_FOLGA"]
        if compensa and r.extra:
            # O dia trabalhado no lugar de outro não é extra: ele paga a folga.
            r.extra = 0
            r.alertas = [a for a in r.alertas if a not in ("TRABALHO_EM_DESCANSO",
                                                           "TRABALHO_EM_FERIADO")]
            r.situacao = "COMPENSADO"
        # a folga paga depois (21/11/2026): passado o dia trabalhado, o que ele não pagou é falta AQUI, com o motivo
        pagamento_falhou = None
        pagar_aqui = [o for o in compensa if paga_depois(o)]
        if pagar_aqui and dia < hoje and dia >= vale_desde and not r.abonado:     # o atestado do dia vale
            devido = coberto_ = 0
            for o in pagar_aqui:
                d_, c_ = devido_e_coberto(o)
                devido, coberto_ = devido + d_, coberto_ + c_
            faltou = devido - coberto_
            if faltou > 0:
                folgas = " e ".join(_folgas_br(o) for o in pagar_aqui)
                if r.previsto:                   # um dia de trabalho: o que faltou pagar soma ao débito dele
                    r.debito = (r.debito or 0) + faltou
                    if r.situacao in ("OK", "COMPENSADO"):
                        r.situacao = "FALTA_PARCIAL"
                else:                            # o sábado (o descanso): passa a esperar as horas da folga
                    r.previsto, r.debito = devido, faltou
                    r.situacao, r.falta = ("FALTA_PARCIAL", False) if coberto_ else ("FALTA", True)
                r.extra = 0
                codigo = "COMPENSACAO_INCOMPLETA" if coberto_ else "COMPENSACAO_NAO_CUMPRIDA"
                r.alertas = [a for a in r.alertas if a not in ("TRABALHO_EM_DESCANSO", "TRABALHO_EM_FERIADO")] + [codigo]
                rot = (f"Compensação incompleta — este dia pagaria a folga de {folgas}: cobriu {_hm(coberto_)} das "
                       f"{_hm(devido)}; faltam {_hm(faltou)}" if coberto_
                       else f"Compensação não cumprida — este dia pagaria a folga de {folgas}; não houve trabalho")
                pagamento_falhou = {"id": pagar_aqui[0]["id"], "rotulo": rot, "minutos": coberto_, "subtipo": codigo}
        # a compensação de horas: no dia das horas a mais, sai da hora extra só o que pagou o outro dia
        horas_usadas = [o for o in horas_aprovadas if o["dia_trabalhado"] == dia]
        if horas_usadas and r.extra:
            r.extra = max(0, r.extra - sum(cobertura.get(o["id"], 0) for o in horas_usadas))
        # O 12x36 automático (30/10/2026, o dono: "deixe tentar de forma automática, e se tiver alguma
        # anormalidade, o sistema critica e pede para o DP decidir"): a noite trabalhada fora do ciclo
        # que as batidas mostram é troca de plantão ou extra — quem sabe é o DP.
        if (escala is not None and escala.tipo == "CICLO_12X36" and escala.trabalhados is not None
                and "TRABALHO_EM_DESCANSO" in r.alertas):
            r.alertas.append("FORA_DO_CICLO")
        # A hora extra negada na conferência (29/10/2026, migração 019): não entra em conta nenhuma.
        negada = he_negadas.get((int(colaborador_id), dia))
        extra_negada = 0
        if negada and r.extra:
            extra_negada, r.extra = r.extra, 0
            r.alertas.append("HORA_EXTRA_NEGADA")
        if do_dia and anterior_ultima and escala is not None:
            if apuracao.interjornada_curta(anterior_ultima, do_dia[0]["timestamp_servidor"], escala):
                r.alertas.append("INTERJORNADA_CURTA")
        if do_dia:
            anterior_ultima = do_dia[-1]["timestamp_servidor"]

        # Dias que não se julgam.
        julgavel = True
        if dia < vale_desde:
            r.situacao, julgavel = vigencia_do_ponto.SITUACAO_ANTES, False
        elif (admissao and dia < admissao) or (demissao and dia > demissao):
            r.situacao, julgavel = "FORA_DO_CONTRATO", False
        elif dia > hoje:
            r.situacao, julgavel = "FUTURO", False
        elif dia == hoje and (not do_dia or r.situacao in ("FALTA", *apuracao.SITUACOES_PARCIAIS)):
            r.situacao, julgavel = "EM_ANDAMENTO", False
        if not julgavel:
            r.falta, r.debito, r.extra = False, 0, 0
            r.alertas = []
        if dia < vale_desde:
            r.previsto = r.trabalhado = r.noturno_reduzido = r.atraso = r.saida_antecipada = 0

        # O que a escala espera e o que falta — é isto que o "Meu mês" mostra
        # no "corrigir este dia", em vez de um formulário em branco (ajustes.py).
        previstas = (ajustes.marcas_previstas(escala.periodos(dia))
                     if escala is not None and dia >= vale_desde else [])
        if nome_feriado and not r.feriado_compensado:     # a noite do ciclo 12x36 espera (art. 59-A)
            # Feriado não espera batida (12/10/2026): sem isto, o "corrigir" do feriado
            # vinha com os horários da escala marcados como "faltou", e o ajuste de
            # vários dias pedia o feriado inteiro. Quem trabalhou digita os horários.
            previstas = []
        if so_duas:
            previstas = ajustes.so_entrada_e_saida(previstas)
        faltando = []
        if previstas and not aprovadas and not coberto and (julgavel or dia == hoje):
            # o horário que já tem pedido esperando decisão também não "falta"
            ja_pedidos = [o["horario"] for o in pendentes if o["tipo"] == "AJUSTE_BATIDA" and o["horario"]]
            faltando = ajustes.faltantes(previstas, [
                ajustes.minutos_do_dia(horario.para_local(m), dia)
                for m in [b["timestamp_servidor"] for b in do_dia] + ja_pedidos])
            if dia == hoje:      # hoje: só o que já devia ter sido batido
                agora_min = ajustes.minutos_do_dia(horario.para_local(agora), dia)
                faltando = [f for f in faltando if f["minuto"] <= agora_min]
        dias.append({
            "data": dia.isoformat(),
            "previstas": [{"hora": p["hora"], "rotulo": p["rotulo"]} for p in previstas],
            "faltando": [{"rotulo": f["rotulo"], "sugestao": f["sugestao"], "minuto": f["minuto"]} for f in faltando],
            "dia_semana": escalas.DIAS[dia.weekday()],
            "obra_do_dia": codigo_da_obra.get(obra_do_dia),     # a da batida; sem ela, a vizinha (31/10/2026)
            "escala": vigencia["nome"] if vigencia else None,
            "feriado": nome_feriado,
            "feriado_compensado": r.feriado_compensado,
            "rondas": rondas_do_periodo.get(dia.isoformat(), []),
            "previsto": r.previsto, "trabalhado": r.trabalhado, "extra": r.extra,
            "extra_negada": extra_negada if julgavel else 0,
            "he_negada": ({"motivo": negada["motivo"], "por": negada["negada_por"],
                           "em": horario.texto(negada["negada_em"])} if negada and extra_negada and julgavel else None),
            "debito": r.debito, "atraso": r.atraso, "saida_antecipada": r.saida_antecipada,
            "intervalo": r.intervalo, "noturno": r.noturno_reduzido,
            "falta": r.falta, "abonado": r.abonado, "situacao": r.situacao,
            "alertas": r.alertas,
            "em_analise": sum(1 for b in do_dia if b["status"] == "EM_ANALISE"),
            "ocorrencia": ({"id": aprovadas[0]["id"], "tipo": aprovadas[0]["tipo"],
                            "subtipo": aprovadas[0].get("subtipo"),
                            "rotulo": rotulo_da_ocorrencia(aprovadas[0])} if aprovadas else None),
            "compensacao": ({"id": compensa[0]["id"], "rotulo": rotulo_da_ocorrencia(compensa[0]),
                             "folga": _folgas_br(compensa[0])} if compensa
                            else {"id": horas_usadas[0]["id"], "subtipo": SUBTIPO_HORAS,
                                  "rotulo": "Compensação de horas — " + ", ".join(
                                      f"{_hm(cobertura.get(o['id'], 0))} pagam {o['data_inicio']:%d/%m}"
                                      for o in horas_usadas)} if horas_usadas else None),
            # a declaração que abonou só o período, ou nada — o dia continua julgado
            "declaracoes": [{"id": o["id"], "rotulo": rotulo_da_ocorrencia(o), "subtipo": o["subtipo"],
                             "minutos": int(o.get("minutos") or 0)} for o in declaracoes]
                           + ([compensacao_falhou] if compensacao_falhou and julgavel else [])
                           + ([pagamento_falhou] if pagamento_falhou and julgavel else [])
                           + ([aviso_decl] if aviso_decl and julgavel else [])
                           + (horas_aqui if julgavel else []),
            "compensacao_a_cumprir": (a_cumprir["dia_trabalhado"].isoformat()
                                      if a_cumprir and dia >= vale_desde else None),
            # a folga compensatória diz, no próprio dia, quando se paga (21/11/2026) — não muda com o tempo
            "folga_paga_em": next((o["dia_trabalhado"].isoformat() for o in aprovadas
                                   if o["tipo"] == "COMPENSACAO" and o.get("dia_trabalhado") and not e_troca(o)),
                                  None) if dia >= vale_desde else None,
            "pendentes": [{"id": o["id"], "tipo": o["tipo"], "rotulo": rotulo_da_ocorrencia(o),
                           "status": o["status"],
                           "hora": (horario.para_local(o["horario"]).strftime("%H:%M")
                                    if o["tipo"] == "AJUSTE_BATIDA" and o.get("horario") else None)}
                          for o in pendentes],
            # só entrada e saída no ajuste: a obra de intervalo pré-assinalado, e o vigia (a jornada, o 12x36, a
            # escala de turno corrido) — também no dia sem horário previsto, como a noite de folga (04/11/2026)
            "so_entrada_e_saida": bool(so_duas or str(pessoa.get("tipo_jornada") or "").startswith("VIGIA")
                                       or escalas.sem_intervalo(escala)),
            "turno_de_costume": escalas.turno_de_costume(escala),
            # o intervalo considerado sem batida (pré-assinalado): só mostrado, diferenciado — não é batida
            "pre_assinalado": [f"{(m // 60) % 24:02d}:{m % 60:02d}" for m in pre_assinalado],
            "batidas": [{
                "id": b["id"], "nsr": b["nsr"],
                # a batida que o cálculo não usou (30/11/2026): a tela mostra riscada, com o porquê
                "desconsiderada": fora_do_calculo.get(b["id"]),
                "hora": horario.para_local(b["timestamp_servidor"]).strftime("%H:%M"),
                "data_hora": horario.texto(b["timestamp_servidor"]),
                "status": b["status"], "obra": b["obra_codigo"], "origem": b["origem"],
                "fora_da_cerca": b["dentro_da_cerca"] is False,
                "distancia_metros": (float(b["distancia_metros"])
                                     if b["distancia_metros"] is not None else None),
                "motivo_analise": b["motivo_analise"], "tem_foto": b["foto_id"] is not None,
                # onde o celular estava na batida ("ver no mapa", 14/10/2026)
                "latitude": float(b["latitude"]) if b.get("latitude") is not None else None,
                "longitude": float(b["longitude"]) if b.get("longitude") is not None else None,
                "registrado_por": b["registrado_por"],
                "sem_internet": bool(b.get("sem_internet")),
                "recebida_em": horario.texto(b.get("recebida_em")) if b.get("sem_internet") else None,
            } for b in do_dia],
        })

    compensacoes = observacoes_de_compensacao(ocorrencias, dias, inicio, fim, vale_desde)
    contaveis = [d for d in dias if d["situacao"] not in ("FUTURO", "EM_ANDAMENTO",
                                                          "FORA_DO_CONTRATO", vigencia_do_ponto.SITUACAO_ANTES)]
    resumo = {
        "dias": len(contaveis),
        "previsto": sum(d["previsto"] for d in contaveis),
        "trabalhado": sum(d["trabalhado"] for d in contaveis),
        "extra": sum(d["extra"] for d in contaveis),
        "debito": sum(d["debito"] for d in contaveis),
        "faltas": sum(1 for d in contaveis if d["falta"]),
        "abonados": sum(1 for d in contaveis if d["abonado"]),
        "incompletos": sum(1 for d in contaveis if d["situacao"] in apuracao.SITUACOES_PARCIAIS),
        "faltas_parciais": sum(1 for d in contaveis if d["situacao"] in apuracao.SITUACOES_PARCIAIS),
        "noturno": sum(d["noturno"] or 0 for d in contaveis),
        "em_analise": sum(d["em_analise"] for d in dias),
        "atrasos": sum(1 for d in contaveis if "ATRASO" in d["alertas"]),
        "sem_escala": sum(1 for d in contaveis if d["situacao"] == "SEM_ESCALA"),
    }
    # a obra da pessoa é a do PONTO no período (a em que mais bateu); sem batida, a do cadastro (30/10/2026)
    return {"pessoa": {"id": pessoa["id"], "nome": pessoa["nome"], "cpf": pessoa["cpf"],
                       "obra_id": pessoa.get("obra_id"),
                       "obra": cadastros.obra_mais_batida(dias) or pessoa.get("obra_codigo"),
                       "obra_cadastro": pessoa.get("obra_codigo"),
                       "tipo_jornada": pessoa["tipo_jornada"],
                       "regime_banco": pessoa.get("regime_banco", "SEM_BANCO")},
            "inicio": inicio.isoformat(), "fim": fim.isoformat(),
            "dias": dias, "resumo": resumo, "compensacoes": compensacoes}


def observacoes_de_compensacao(ocorrencias: list[dict], dias: list[dict], inicio: dt.date, fim: dt.date,
                               vale_desde: dt.date) -> list[str]:
    """PURA. As observações da folha de ponto sobre as compensações de dia (21/11/2026, o dono: "na própria folha
    de ponto, quando existir essa situação, (…) uma observação, e a pessoa assina também junto"). Na folha do mês
    da folga, o COMBINADO (que não muda depois); na do mês do dia trabalhado, o que aconteceu."""
    por_data = {d["data"]: d for d in dias}
    linhas = []
    for o in ocorrencias:
        if (o["status"] != "APROVADA" or o["tipo"] != "COMPENSACAO" or compensacao_de_horas(o) or e_troca(o)
                or not o.get("dia_trabalhado")):
            continue
        dt_, folgas = o["dia_trabalhado"], _folgas_br(o)
        dsem = escalas.DIAS[dt_.weekday()].lower()
        folga_aqui = o["data_fim"] >= max(inicio, vale_desde) and o["data_inicio"] <= fim
        if folga_aqui:
            linhas.append(f"Folga compensatória em {folgas}, paga com o trabalho em {_br(dt_)} ({dsem})."
                          + (" Se esse dia não for trabalhado, a falta é lançada nele." if paga_depois(o) else ""))
        d = por_data.get(dt_.isoformat())
        if paga_depois(o) and d and dt_ >= vale_desde:
            falhou = next((x for x in d.get("declaracoes") or [] if x.get("id") == o["id"]
                           and str(x.get("subtipo") or "").startswith("COMPENSACAO_")), None)
            if d["situacao"] in ("FUTURO", "EM_ANDAMENTO"):
                linhas.append(f"{_br(dt_)} ({dsem}): dia de pagar a folga de {folgas}.")
            elif falhou:
                linhas.append(f"{_br(dt_)} ({dsem}): {falhou['rotulo'][0].lower()}{falhou['rotulo'][1:]} — "
                              "falta lançada neste dia.")
            else:
                linhas.append(f"{_br(dt_)} ({dsem}): trabalhado para pagar a folga de {folgas} — compensação cumprida.")
    return linhas


def do_mes(conn: Connection, colaborador_id: int, competencia, **kw) -> dict:
    from . import competencias
    comp = competencias.primeiro_dia(competencia or horario.hoje())
    esp = montar(conn, colaborador_id, comp, competencias.ultimo_dia(comp), **kw)
    esp["competencia"] = comp.strftime("%Y-%m")
    esp["competencia_fechada"] = competencias.esta_fechada(conn, comp)
    return esp


def _batidas_fora_do_calculo(dia: dt.date, do_dia: list[dict], desconsideradas: list) -> dict:
    """{id da batida: por quê} das que o cálculo não usou (a repetida, a do meio da noite, a batida a mais). A mesma
    hora batida duas vezes: a segunda é a que sai."""
    if not desconsideradas:
        return {}
    falta = [list(x) for x in desconsideradas]
    saida = {}
    for b in sorted(do_dia, key=lambda x: x["timestamp_servidor"], reverse=True):
        m = apuracao.minutos_desde(dia, horario.para_local(b["timestamp_servidor"]))
        achou = next((x for x in falta if x[0] == m), None)
        if achou:
            saida[b["id"]] = achou[1]
            falta.remove(achou)
    return saida
