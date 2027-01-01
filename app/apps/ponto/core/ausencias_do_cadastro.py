# -*- coding: utf-8 -*-
"""
O AFASTAMENTO E AS FÉRIAS QUE MORAM FORA DO PONTO (31/12/2026).

O dono, depois de um fechamento: *"o funcionário estava afastado, INSS. Aí o
funcionário retornou (…) os dias que ele não trabalhou, que ele ainda estava de
licença, foram considerados falta (…) talvez ele deixou de estar afastado e a
informação do afastamento sumiu do ponto, que não deveria (…) talvez a
informação de afastamento reside lá na parte dos colaboradores nos cadastros,
mas não esteja conversando com o ponto. Mesma coisa para as férias."*

**ERA ISSO MESMO.** O espelho só conhecia as ocorrências lançadas NO PONTO. O
afastamento aberto em Pessoas (`public.colaborador_afastamentos`, com a data da
volta) e as férias confirmadas pela contabilidade (`public.ferias_programadas`)
nunca chegavam a ele. Enquanto a pessoa estava AFASTADA, ela simplesmente saía
das listas e o fechamento a mandava para a Conferência ("afastada no
cadastro"). No dia em que o DP registrava a volta, a etapa virava ativa, a
pessoa voltava às listas — e os dias do afastamento, sem nada lançado no ponto,
viravam FALTA no fechamento seguinte. A informação não sumiu: ela nunca tinha
chegado.

O QUE ENTRA, como ocorrência APROVADA "de mentira" (sem id; o espelho mostra o
rótulo e não abre pedido):
  · o afastamento do cadastro, do início até a VÉSPERA da volta (em curso: até o
    fim do período pedido);
  · as férias da programação do ERP que a contabilidade CONFIRMOU (a pedida
    ainda não vale);
  · as férias da tabela da folha do Análise de SPs (`analisesps.ferias`, a que
    veio do Fortes e a digitada lá), pelo CPF.

AS DUAS TRAVAS, e por que:
  1. **Só no dia SEM batida.** Quem bateu trabalhou: o dia é julgado pelas
     batidas, como sempre. Isso também protege da data errada — a migração 111
     do ERP deu aos afastamentos antigos uma data ESTIMADA, e um afastamento que
     "começa" antes do que devia só justifica dias em que a pessoa de fato não
     bateu.
  2. **O afastamento antigo sem data de verdade não conta.** O tipo
     NAO_INFORMADO cuja data é a ADMISSÃO (o último recurso da estimativa)
     justificaria o contrato inteiro. Esse fica de fora até o DP corrigir a data
     na tela da volta.

⚑ SÓ LÊ. Nada é escrito no ERP nem no Análise de SPs. Sem as tabelas (banco
atrás das migrações), devolve vazio e o ponto segue como era.
"""
from __future__ import annotations

import datetime as dt
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db

SUBTIPO = "DO_CADASTRO"

_NOME_DO_AFASTAMENTO = {
    "ATESTADO": "atestado longo", "INSS": "INSS", "ACIDENTE": "acidente de trabalho",
    "MATERNIDADE": "licença-maternidade", "NAO_INFORMADO": "sem natureza registrada",
}


def e_do_cadastro(o: dict) -> bool:
    return o.get("subtipo") == SUBTIPO


def _so_digitos(v) -> str:
    return "".join(ch for ch in str(v or "") if ch.isdigit())


def das_pessoas(conn: Connection, pessoas: list[dict], inicio: dt.date, fim: dt.date) -> dict[int, list[dict]]:
    """{colaborador_id: [ocorrência aprovada de mentira, …]} das pessoas, cortadas no período."""
    ids = [int(p["id"]) for p in pessoas]
    saida: dict[int, list[dict]] = {}
    if not ids:
        return saida

    def juntar(cid: int, tipo: str, de: dt.date, ate: dt.date, rotulo: str, onde: str) -> None:
        de, ate = max(de, inicio), min(ate, fim)
        if ate < de:
            return
        saida.setdefault(cid, []).append({
            "id": None, "tipo": tipo, "subtipo": SUBTIPO, "status": "APROVADA",
            "data_inicio": de, "data_fim": ate, "dia_trabalhado": None, "descricao": onde,
            "minutos": None, "horario": None, "abono_minutos": None, "rotulo": rotulo})

    if db.tem_tabela_em(conn, "public", "colaborador_afastamentos"):
        for a in db.todos(conn, """
                SELECT a.colaborador_id, a.tipo, a.data_inicio, a.data_retorno,
                       c.admissao, c.data_inicio AS contrato_inicio
                  FROM public.colaborador_afastamentos a
                  JOIN public.colaboradores c ON c.id = a.colaborador_id
                 WHERE a.colaborador_id = ANY(:ids) AND a.data_inicio <= :f
                   AND (a.data_retorno IS NULL OR a.data_retorno > :i)""", ids=ids, i=inicio, f=fim):
            if a["tipo"] == "NAO_INFORMADO" and a["data_inicio"] in (a["admissao"], a["contrato_inicio"]):
                continue                       # a data é a estimativa pela admissão: não é data de verdade
            ate = a["data_retorno"] - dt.timedelta(days=1) if a["data_retorno"] else fim
            nome = _NOME_DO_AFASTAMENTO.get(a["tipo"], str(a["tipo"]).lower())
            juntar(int(a["colaborador_id"]), "AFASTAMENTO", a["data_inicio"], ate,
                   f"Afastamento ({nome}) — do cadastro", "afastamento registrado em Pessoas, no ERP")

    if db.tem_tabela_em(conn, "public", "ferias_programadas"):
        for f in db.todos(conn, """
                SELECT colaborador_id, inicio, fim FROM public.ferias_programadas
                 WHERE colaborador_id = ANY(:ids) AND situacao = 'CONFIRMADA'
                   AND inicio <= :f AND fim >= :i""", ids=ids, i=inicio, f=fim):
            juntar(int(f["colaborador_id"]), "FERIAS", f["inicio"], f["fim"], "Férias — da programação",
                   "férias confirmadas pela contabilidade, na programação de férias do ERP")

    por_cpf = {_so_digitos(p.get("cpf")): int(p["id"]) for p in pessoas if _so_digitos(p.get("cpf"))}
    if por_cpf and db.tem_tabela_em(conn, "analisesps", "ferias"):
        for f in db.todos(conn, """
                SELECT cpf, inicio, fim FROM analisesps.ferias
                 WHERE cpf = ANY(:c) AND inicio <= :f AND fim >= :i""", c=list(por_cpf), i=inicio, f=fim):
            cid = por_cpf.get(_so_digitos(f["cpf"]))
            if cid is not None:
                juntar(cid, "FERIAS", f["inicio"], f["fim"], "Férias — da folha",
                       "férias registradas na folha (Análise de SPs)")
    return saida


def da_pessoa(conn: Connection, pessoa: Optional[dict], inicio: dt.date, fim: dt.date) -> list[dict]:
    if not pessoa or pessoa.get("id") is None:
        return []
    return das_pessoas(conn, [pessoa], inicio, fim).get(int(pessoa["id"]), [])
