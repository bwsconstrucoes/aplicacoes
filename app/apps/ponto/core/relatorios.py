# -*- coding: utf-8 -*-
"""
OS RELATÓRIOS DO PONTO (26/10/2026).

O dono: *"a gente não tem nenhum relatório nesse sistema novo. A gente precisa de
relatórios, por exemplo, de faltas, de ausências justificadas — dentre elas as por lei,
além de atestados médicos —, de horas extras (…) e de banco de horas. Em relação ao
relatório de faltas, depois a gente vai gerar arquivo .ps para a contabilidade, das
faltas e das horas extras — mas a princípio faz só o relatório."*

AS CONTAS SÃO AS DO ESPELHO, sem conta nova: falta é o dia que o espelho chama de falta
(sem justificativa); hora extra é a do espelho, dia a dia; ausência justificada é o
pedido APROVADO (atestado, licença da lei, férias, afastamento, abono — viagem e
dispensa inclusive —, folga do banco e compensação); o banco é o saldo de `banco.py`.
Por isso o relatório bate com o espelho de cada pessoa e com o Quadro.

QUEM ENTRA: quem está ativo e — para que o desligado no meio do mês não suma do
relatório do mês — quem tem batida ou pedido aprovado no período. O recorte por obra
de quem pergunta e os filtros de cadastro são os do Quadro.

UM DE CADA VEZ, como o Quadro: o relatório monta o espelho de muita gente; com outro
montando, a tela diz "tente em instantes" em vez de dobrar o trabalho do servidor.
"""
from __future__ import annotations

import datetime as dt
import threading
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from ..erros import ErroDeValidacao
from . import apuracao, banco, cadastros, espelho, ocorrencias, quadro, vigencia
from .ocorrencias import Quem

MAX_DIAS = 62
TIPOS = {"faltas": "Faltas", "justificadas": "Ausências justificadas", "extras": "Horas extras",
         "banco": "Banco de horas"}
TIPOS_JUSTIFICADOS = ("ATESTADO", "LICENCA", "FERIAS", "AFASTAMENTO", "ABONO", "FOLGA_BANCO", "COMPENSACAO")

_uma_por_vez = threading.Semaphore(1)
Ocupado = quadro.Ocupado


def periodo(de, ate) -> tuple[dt.date, dt.date]:
    inicio = quadro._data(de, "de")
    fim = quadro._data(ate, "ate") if ate else inicio
    if fim < inicio:
        raise ErroDeValidacao("o fim é antes do começo", campo="ate")
    if (fim - inicio).days + 1 > MAX_DIAS:
        raise ErroDeValidacao(f"no máximo {MAX_DIAS} dias de uma vez", campo="ate")
    return inicio, fim


def _pessoas(conn: Connection, quem: Quem, f: dict, inicio: dt.date, fim: dt.date) -> list[dict]:
    todas = cadastros.listar_colaboradores(conn, so_ativos=False)
    com_algo = {int(l["c"]) for l in db.todos(conn, """
        SELECT colaborador_id AS c FROM ponto.marcacoes
         WHERE data_referencia BETWEEN :i AND :f AND status <> 'REJEITADA'
        UNION SELECT colaborador_id FROM ponto.ocorrencias
         WHERE status = 'APROVADA' AND data_fim >= :i AND data_inicio <= :f""", i=inicio, f=fim)}
    ativas = {int(p["id"]) for p in cadastros.listar_colaboradores(conn, so_ativos=True)}
    pessoas = [p for p in todas if int(p["id"]) in ativas or int(p["id"]) in com_algo]
    from . import filtro_pessoas
    return filtro_pessoas.aplicar(conn, quem, pessoas, f, inicio, min(fim, horario.hoje()))[0]


TIPOS_QUE_CONTAM_HORAS = ("CTPS", "CLT_INDETERMINADO", "CLT_DETERMINADO", "JOVEM_APRENDIZ", "TEMPORARIO")


def conta_horas(p: dict) -> bool:
    """PURA. Só quem é CTPS entra nas contas de horas — falta, hora extra, banco (29/10/2026, o dono: "só entra
    para efeito de hora o pessoal que na coluna D é CTPS. Demais, que são prestador de serviço, eles não entram
    no cálculo (…) eles batem ponto, tudo normal"). A coluna D é o "Tipo" da planilha de colaboradores. Vazio
    (ou sem a planilha) entra — e o fechamento avisa na Conferência —, para um buraco na planilha não sumir
    com as faltas de ninguém calado."""
    tipo = " ".join(str(p.get("tipo_cadastro") or "").split()).upper()
    # 25/11/2026: com o cadastro do ERP como base, vem o vínculo ("CTPS"/"PRESTADOR") ou, sem ele, o tipo de contrato
    # — os de carteira (CLT determinado e indeterminado, jovem aprendiz) e o temporário (a folha do ERP também o
    # trata como CTPS) contam. Antes só "CTPS" contava, e na base ERP quase ninguém entrava nas contas.
    return not tipo or tipo in TIPOS_QUE_CONTAM_HORAS


# QUEM ENTRA, E DE QUE EMPRESA (25/11/2026, o dono: "no relatório a gente está exibindo só o pessoal celetista (…) tem
# uma necessidade também de gerar as folhas de ponto de outros colaboradores (…) que bate ponto (…) colocar aqui ponto
# dos celetistas e prestadores de serviço. E ainda poder definir qual empresa"). O padrão das contas de horas continua
# o de 29/10 — só CTPS —; escolhendo, entram os prestadores (que batem ponto) ou todos.
VINCULOS = {"CTPS": "Celetistas (CTPS)", "PRESTADOR": "Prestadores de serviço", "TODOS": "Celetistas e prestadores"}


def vinculo_padrao(tipo: str) -> str:
    """PURA. Faltas, horas extras e banco: só CTPS; ausências justificadas: todos (como sempre foi)."""
    return "TODOS" if tipo == "justificadas" else "CTPS"


def empresas(conn: Connection) -> list[dict]:
    """As empresas que aparecem nas pessoas ou nas obras — para escolher de qual o relatório sai."""
    partes = []
    if _tem_coluna_publica(conn, "colaboradores", "empresa_id"):
        partes.append("SELECT empresa_id FROM public.colaboradores WHERE empresa_id IS NOT NULL")
    if _tem_coluna_publica(conn, "obras", "empresa_id"):
        partes.append("SELECT empresa_id FROM public.obras WHERE empresa_id IS NOT NULL")
    if not partes:
        return []
    return [dict(l) for l in db.todos(conn, f"""
        SELECT e.id, e.razao_social, e.cnpj FROM public.empresas e
         WHERE e.id IN ({" UNION ".join(partes)}) ORDER BY e.razao_social""")]


def _tem_coluna_publica(conn: Connection, tabela: str, coluna: str) -> bool:
    return db.um(conn, """SELECT 1 AS x FROM information_schema.columns WHERE table_schema = 'public'
                           AND table_name = :t AND column_name = :c""", t=tabela, c=coluna) is not None


def empresa_de(conn: Connection, pessoas: list[dict]) -> dict[int, Optional[int]]:
    """A empresa de cada pessoa: a do cadastro dela (`colaboradores.empresa_id`) e, sem ela, a da obra da pessoa."""
    ids = [int(p["id"]) for p in pessoas]
    do_cadastro = ({int(l["id"]): l["empresa_id"] for l in db.todos(
        conn, "SELECT id, empresa_id FROM public.colaboradores WHERE id = ANY(:i)", i=ids)}
        if ids and _tem_coluna_publica(conn, "colaboradores", "empresa_id") else {})
    da_obra = ({int(l["id"]): l["empresa_id"] for l in db.todos(conn, "SELECT id, empresa_id FROM public.obras")}
               if _tem_coluna_publica(conn, "obras", "empresa_id") else {})
    return {int(p["id"]): do_cadastro.get(int(p["id"])) or da_obra.get(int(p.get("obra_id") or 0)) for p in pessoas}


def recorte(conn: Connection, quem: Quem, tipo: str, inicio: dt.date, fim: dt.date, f: dict) -> list[dict]:
    """As pessoas do relatório: o filtro do Quadro, o vínculo e a empresa."""
    pessoas = _pessoas(conn, quem, f, inicio, fim)
    vinculo = str(f.get("vinculo") or "").upper() or vinculo_padrao(tipo)
    if vinculo == "CTPS":
        pessoas = [p for p in pessoas if conta_horas(p)]
    elif vinculo == "PRESTADOR":
        pessoas = [p for p in pessoas if not conta_horas(p)]
    elif vinculo != "TODOS":
        raise ErroDeValidacao("escolha: celetistas, prestadores ou todos", campo="vinculo")
    if f.get("empresa"):
        try:
            emp = int(f["empresa"])
        except (TypeError, ValueError):
            raise ErroDeValidacao("empresa ilegível", campo="empresa") from None
        de = empresa_de(conn, pessoas)
        pessoas = [p for p in pessoas if de.get(int(p["id"])) == emp]
    return pessoas


def _base(p: dict) -> dict:
    return {"colaborador_id": int(p["id"]), "nome": p["nome"], "cpf": p.get("cpf"), "funcao": p.get("funcao"),
            "obra": p.get("obra_codigo"), "vinculo": "CTPS" if conta_horas(p) else "Prestador"}


def _espelhos(conn: Connection, pessoas: list[dict], inicio: dt.date, fim: dt.date):
    """O espelho de cada pessoa no período, lido de uma vez (o mesmo Lote do Quadro)."""
    if not pessoas:
        return
    lote = espelho.Lote(conn, pessoas, inicio, fim)
    for p in pessoas:
        yield p, espelho.montar(conn, int(p["id"]), inicio, fim, lote=lote)


def faltas(conn: Connection, pessoas: list[dict], inicio: dt.date, fim: dt.date) -> dict:
    """A falta do dia inteiro e, desde 29/10/2026, a FALTA PARCIAL (o dia com batida faltando: vale o
    comprovado, o resto falta — `apuracao.pares_comprovados`). `faltou` = as horas que faltaram."""
    from . import fechamento                     # (fechamento importa este módulo)
    linhas, por_pessoa = [], []
    for p, esp in _espelhos(conn, pessoas, inicio, fim):
        dias = [d for d in esp["dias"] if not d.get("ocorrencia")
                and (d["situacao"] == "FALTA" or (d["situacao"] in apuracao.SITUACOES_PARCIAIS and d.get("debito")))]
        for d in dias:
            inteira = d["situacao"] == "FALTA"
            det = None if inteira else fechamento.detalhe_da_parcial(d)      # (manhã)/(tarde) e o esquecimento
            linhas.append({**_base(p), "data": d["data"], "dia_semana": d["dia_semana"], "escala": d.get("escala"),
                           "previsto": d["previsto"],
                           "tipo": "Falta" if inteira else fechamento.rotulo_da_parcial(det),
                           "esquecida": bool(det and det["esquecida"]),
                           "esquecida_texto": fechamento.descricao_da_esquecida(d) if det and det["esquecida"] else "",
                           "faltou": d["previsto"] if inteira else d.get("debito") or 0,
                           "batidas": [b["hora"] for b in d.get("batidas") or []],
                           "pendente": ", ".join(x["rotulo"] for x in d.get("pendentes") or []),
                           # o porquê, quando o sistema sabe (21/11/2026: a compensação não cumprida)
                           "motivo": "; ".join(x["rotulo"] for x in d.get("declaracoes") or []
                                               if str(x.get("subtipo") or "").startswith("COMPENSACAO_"))})
        if dias:
            meus = linhas[-len(dias):]
            por_pessoa.append({**_base(p), "faltas": sum(1 for x in meus if x["tipo"] == "Falta"),
                               "parciais": sum(1 for x in meus if x["tipo"] != "Falta"),
                               "previsto": sum(x["previsto"] for x in meus if x["tipo"] == "Falta"),
                               "faltou": sum(x["faltou"] for x in meus)})
    por_pessoa.sort(key=lambda x: (-x["faltas"], -x["parciais"], x["nome"]))
    inteiras = [x for x in linhas if x["tipo"] == "Falta"]
    return {"linhas": linhas, "por_pessoa": por_pessoa,
            "totais": {"faltas": len(inteiras), "parciais": len(linhas) - len(inteiras), "pessoas": len(por_pessoa),
                       "previsto": sum(x["previsto"] for x in inteiras), "faltou": sum(x["faltou"] for x in linhas)}}


def _dias_no_periodo(a: dt.date, b: dt.date, inicio: dt.date, fim: dt.date) -> int:
    """PURA. Quantos dias do pedido (a..b) caem no período (inicio..fim)."""
    de, ate = max(a, inicio), min(b, fim)
    return (ate - de).days + 1 if ate >= de else 0


def justificadas(conn: Connection, quem: Quem, pessoas: list[dict], inicio: dt.date, fim: dt.date,
                 tipos: Optional[list[str]] = None) -> dict:
    ids = [int(p["id"]) for p in pessoas]
    if not ids:
        return {"linhas": [], "por_tipo": [], "totais": {"pedidos": 0, "dias": 0, "pessoas": 0}}
    quer = [t for t in (tipos or []) if t in TIPOS_JUSTIFICADOS] or list(TIPOS_JUSTIFICADOS)
    por_id = {int(p["id"]): p for p in pessoas}
    ocorrencias._nomes_das_licencas(conn)
    from . import tipos_ausencia
    nao_abonam = tipos_ausencia.nao_abonam(conn)      # o tipo que não abona não conta dia abonado
    linhas = []
    for o in db.todos(conn, ocorrencias._SQL + """
         WHERE oc.colaborador_id = ANY(:ids) AND oc.status = 'APROVADA' AND oc.tipo = ANY(:tipos)
           AND ((oc.data_fim >= :i AND oc.data_inicio <= :f)
                -- 02/12/2026: a compensação cujo DIA TRABALHADO cai no período entra mesmo com a folga
                -- fora dele. É esse o dia que poderia virar extra pago a mais (pedido do dono).
                OR (oc.tipo = 'COMPENSACAO' AND oc.dia_trabalhado BETWEEN :i AND :f))
         ORDER BY oc.data_inicio, c.nome""", ids=ids, tipos=quer, i=inicio, f=fim):
        j = ocorrencias._para_json(o, quem)
        p = por_id[int(o["colaborador_id"])]
        linhas.append({**_base(p), "pedido_id": j["id"], "tipo": j["tipo"], "rotulo": j["rotulo"],
                       "de": j["data_inicio"], "ate": j["data_fim"],
                       # 02/12/2026: o dia trabalhado da compensação (ou o das horas a mais), ao lado da folga
                       "trabalhado": j.get("dia_trabalhado") if o["tipo"] == "COMPENSACAO" else None,
                       # a declaração que abonou só o período (ou nada) não abona dia: abona horas
                       "dias": (0 if o.get("subtipo") in ("DECL_PERIODO", "DECL_HORAS", "DECL_NADA", "DECLARACAO")
                                or (o["tipo"], o.get("subtipo")) in nao_abonam
                                else _dias_no_periodo(o["data_inicio"], o["data_fim"], inicio, fim)),
                       "horas": (int(o.get("minutos") or 0) if o.get("subtipo") == "DECL_PERIODO"
                                 else int(o.get("abono_minutos") or 0) if o.get("subtipo") == "DECL_HORAS" else 0),
                       "periodo": j.get("declaracao_periodo"),
                       "cid": j.get("cid"), "tem_documento": j["tem_documento"], "documento_id": j.get("documento_id"),
                       "sigiloso": j["sigiloso"],
                       "lancado_por": ocorrencias.pedido_por(j["origem"], j["solicitado_por"], j["colaborador"])["nome"],
                       "aprovado_por": j.get("dp") or j.get("supervisor"), "descricao": j.get("descricao")})
    tipos_vistos: dict[str, dict] = {}
    for l in linhas:
        t = tipos_vistos.setdefault(l["rotulo"], {"rotulo": l["rotulo"], "pedidos": 0, "dias": 0, "pessoas": set()})
        t["pedidos"] += 1
        t["dias"] += l["dias"]
        t["pessoas"].add(l["colaborador_id"])
    for l in linhas:
        tipos_vistos[l["rotulo"]]["horas"] = tipos_vistos[l["rotulo"]].get("horas", 0) + l["horas"]
    por_tipo = sorted(({**t, "pessoas": len(t["pessoas"])} for t in tipos_vistos.values()), key=lambda x: -x["dias"])
    return {"linhas": linhas, "por_tipo": por_tipo,
            "totais": {"pedidos": len(linhas), "dias": sum(l["dias"] for l in linhas),
                       "pessoas": len({l["colaborador_id"] for l in linhas})}}


def tipo_do_dia(d: dict) -> str:
    """PURA. Dia de trabalho, descanso ou feriado — é o que muda o adicional da hora extra."""
    if d.get("feriado") and not d.get("feriado_compensado"):     # 12x36: compensado na escala (art. 59-A)
        return "FERIADO"
    if d.get("situacao") == "DESCANSO" or not d.get("previstas"):
        return "DESCANSO"
    return "UTIL"


def extras(conn: Connection, pessoas: list[dict], inicio: dt.date, fim: dt.date) -> dict:
    linhas, por_pessoa = [], []
    for p, esp in _espelhos(conn, pessoas, inicio, fim):
        soma = {"UTIL": 0, "DESCANSO": 0, "FERIADO": 0, "noturno": 0, "dias": 0}
        # as horas que a pessoa DEVE no mesmo período (06/11/2026, o dono: "como é que eu vou pagar a hora extra, se
        # eu tenho hora devendo daquela pessoa?"): atraso, saída antes e falta parcial — a falta do dia inteiro, não
        devendo = sum(int(d.get("debito") or 0) for d in esp["dias"]
                      if d.get("debito") and d.get("situacao") != "FALTA" and not d.get("ocorrencia"))
        for d in esp["dias"]:
            if not d.get("extra"):
                continue
            t = tipo_do_dia(d)
            soma[t] += d["extra"]
            soma["noturno"] += d.get("noturno") or 0
            soma["dias"] += 1
            linhas.append({**_base(p), "data": d["data"], "dia_semana": d["dia_semana"], "tipo_dia": t,
                           "previsto": d["previsto"], "trabalhado": d["trabalhado"], "extra": d["extra"],
                           "noturno": d.get("noturno") or 0, "feriado": d.get("feriado"),
                           "batidas": [b["hora"] for b in d["batidas"]]})
        if soma["dias"]:
            por_pessoa.append({**_base(p), "dias": soma["dias"], "util": soma["UTIL"], "descanso": soma["DESCANSO"],
                               "feriado": soma["FERIADO"], "noturno": soma["noturno"], "devendo": devendo,
                               "total": soma["UTIL"] + soma["DESCANSO"] + soma["FERIADO"]})
    por_pessoa.sort(key=lambda x: (-x["total"], x["nome"]))
    return {"linhas": linhas, "por_pessoa": por_pessoa,
            "totais": {k: sum(x[k] for x in por_pessoa) for k in ("util", "descanso", "feriado", "noturno", "total")}
            | {"pessoas": len(por_pessoa), "devendo": sum(1 for x in por_pessoa if x["devendo"])}}


def banco_de_horas(conn: Connection, pessoas: list[dict], fim: dt.date) -> dict:
    linhas = []
    for p in pessoas:
        if p.get("regime_banco") in (None, "SEM_BANCO"):
            continue
        s = banco.saldo(conn, int(p["id"]), ate=min(fim, horario.hoje() - dt.timedelta(days=1)))
        venc = sorted(s.get("vencimentos") or [], key=lambda v: v["vence_em"])
        linhas.append({**_base(p), "regime": s["regime_rotulo"], "inicio": s.get("inicio"), "saldo": s["saldo"],
                       "vence_primeiro": venc[0] if venc else None, "aviso": s.get("aviso")})
    linhas.sort(key=lambda x: x["nome"])
    return {"linhas": linhas, "totais": {"pessoas": len(linhas), "positivo": sum(max(0, x["saldo"]) for x in linhas),
                                         "negativo": sum(min(0, x["saldo"]) for x in linhas)}}


def montar(conn: Connection, quem: Quem, tipo: str, de, ate, f: Optional[dict] = None) -> dict:
    tipo = str(tipo or "").strip().lower()
    if tipo not in TIPOS:
        raise ErroDeValidacao("escolha o relatório", campo="tipo")
    f = f or {}
    inicio, fim = periodo(de, ate)
    vale = vigencia.inicio(conn)
    if not _uma_por_vez.acquire(blocking=False):
        raise Ocupado("outro relatório está sendo montado agora — tente de novo em instantes")
    try:
        pessoas = recorte(conn, quem, tipo, inicio, fim, f)        # só CTPS por padrão (29/10/2026)
        if tipo == "faltas":
            corpo = faltas(conn, pessoas, max(inicio, vale), fim) if fim >= vale else faltas(conn, [], inicio, fim)
        elif tipo == "extras":
            corpo = extras(conn, pessoas, max(inicio, vale), fim) if fim >= vale else extras(conn, [], inicio, fim)
        elif tipo == "justificadas":
            corpo = justificadas(conn, quem, pessoas, inicio, fim, f.get("tipos_justificados"))
        else:
            corpo = banco_de_horas(conn, pessoas, fim)
    finally:
        _uma_por_vez.release()
    vinculo = str(f.get("vinculo") or "").upper() or vinculo_padrao(tipo)
    emp = next((e for e in empresas(conn) if str(e["id"]) == str(f.get("empresa") or "")), None)
    return {"tipo": tipo, "titulo": TIPOS[tipo], "de": inicio.isoformat(), "ate": fim.isoformat(),
            "vinculo": vinculo, "vinculo_rotulo": VINCULOS.get(vinculo, ""),
            "empresa": ({"id": emp["id"], "razao_social": emp["razao_social"], "cnpj": emp["cnpj"]} if emp else None),
            "vale_desde": vale.isoformat(), "pessoas_no_recorte": len(pessoas),
            "funcoes": sorted({p.get("funcao") for p in pessoas if p.get("funcao")}), **corpo}
