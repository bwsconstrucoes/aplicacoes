# -*- coding: utf-8 -*-
"""
QUEM ESTÁ DE ATESTADO E BATE O PONTO (15/12/2026).

O caso que trouxe isto: uma pessoa com atestado de 07/12 a 15/12 bateu o ponto
todos os dias, inclusive no feriado de 08/12. O espelho mostrava "Abonado ·
bateu em dia abonado", mas ninguém ficava sabendo na hora, e a pessoa não via
nada na tela.

O dono perguntou se o ponto deveria IMPEDIR a batida. Decidiu-se que não, e o
porquê fica escrito:

  · a Portaria 671 não deixa o sistema de ponto restringir a marcação: o
    registro tem de dizer o que aconteceu;
  · bloquear não manda a pessoa para casa. Ela trabalharia sem registro, com a
    empresa devendo horas sem prova e um acidente sem rastro nenhum.

O que se faz, então (decisão do dono, 15/12/2026, "aviso para os dois"):

  1. A batida entra, e a TELA avisa a pessoa: "você está de atestado até DD/MM
     — não comece a trabalhar, procure o encarregado".
  2. O RESPONSÁVEL DA OBRA e o DP recebem um WhatsApp, UMA vez por atestado
     (a primeira batida do período). Batida todo dia não vira enxurrada.
  3. O DP encerra o atestado no dia em que a pessoa voltou
     (`ocorrencias.encerrar_antes`), e os dias passam a contar como trabalho.

Vale para atestado, afastamento, licença e férias aprovados. A declaração de
comparecimento fica de fora: ela é de horas, e voltar ao trabalho depois da
consulta é o normal.

Nada aqui pode derrubar a batida: quem chama faz isto DEPOIS de gravá-la, e
qualquer falha vira só uma linha no log.
"""
from __future__ import annotations

import datetime as dt
import logging
from typing import Any, Optional

from sqlalchemy.engine import Connection

from .. import db, horario

logger = logging.getLogger("ponto.batida_em_abono")

TIPOS = ("ATESTADO", "AFASTAMENTO", "LICENCA", "FERIAS")
COMO_ESTA = {"ATESTADO": "de atestado", "AFASTAMENTO": "afastado(a)", "LICENCA": "de licença",
             "FERIAS": "de férias"}
TIPO_ENVIO = "ABONADO"
FINALIDADE = "ponto.batida_em_abono"
PERFIL_DP = "DEPARTAMENTO_PESSOAL"
ACAO_DP = "aprovar_afastamento"


def abono_do_dia(conn: Connection, colaborador_id: int, dia: dt.date) -> Optional[dict]:
    """O atestado (ou afastamento, licença, férias) aprovado que cobre este dia, se houver."""
    return db.um(conn, """
        SELECT id, tipo, subtipo, data_inicio, data_fim
          FROM ponto.ocorrencias
         WHERE colaborador_id = :c AND status = 'APROVADA'
           AND tipo IN ('ATESTADO', 'AFASTAMENTO', 'LICENCA', 'FERIAS')
           AND COALESCE(subtipo, '') NOT LIKE 'DECL%'
           AND data_inicio <= :d AND data_fim >= :d
         ORDER BY data_inicio LIMIT 1""",
        c=int(colaborador_id), d=dia)


def texto_para_a_pessoa(o: dict) -> str:
    """PURA. O que a tela da batida mostra."""
    como = COMO_ESTA.get(o["tipo"], "afastado(a)")
    return (f"Você está {como} até {o['data_fim']:%d/%m}. A batida foi registrada, mas você não deveria "
            "estar trabalhando: procure o encarregado da obra antes de começar.")


def texto_para_a_gestao(*, destinatario: str, pessoa: str, o: dict, hora: str, obra: str) -> str:
    """PURA. O WhatsApp ao responsável da obra e ao DP. Sem CID nem nada da doença: só o período."""
    primeiro = (destinatario or "").split(" ")[0].title()
    como = COMO_ESTA.get(o["tipo"], "afastado(a)")
    periodo = (f"de {o['data_inicio']:%d/%m} a {o['data_fim']:%d/%m}" if o["data_inicio"] != o["data_fim"]
               else f"em {o['data_inicio']:%d/%m}")
    return (f"BWS Ponto — {primeiro}, {pessoa} bateu o ponto às {hora}{f' na obra {obra}' if obra else ''}, "
            f"mas está {como} {periodo}.\n\n"
            "Sem liberação do médico do trabalho, a pessoa não deve trabalhar: mande-a para casa.\n"
            f"Se ela voltou antes ou o lançamento está errado, o DP encerra o pedido nº {o['id']} no dia da volta "
            "(ERP › Ponto, no pedido: “Voltou antes — encerrar…”), e os dias passam a contar como trabalho.")


def destinatarios(conn: Connection, obra_id: Optional[int]) -> list[dict]:
    """Os responsáveis marcados na obra e o DP (o perfil, mais quem ganhou a ação no cadastro e menos quem a
    perdeu), ativos e com celular. Um nome só uma vez."""
    linhas = db.todos(conn, """
        SELECT DISTINCT u.id, u.nome, u.telefone
          FROM public.usuarios u
         WHERE u.ativo AND (
               u.id IN (SELECT usuario_id FROM public.usuario_obras WHERE obra_id = :o AND responsavel)
            OR ((u.perfil::text = :perfil
                 OR EXISTS (SELECT 1 FROM public.usuario_permissoes p
                             WHERE p.usuario_id = u.id AND p.acao = :acao AND p.concedida))
                AND NOT EXISTS (SELECT 1 FROM public.usuario_permissoes p
                                 WHERE p.usuario_id = u.id AND p.acao = :acao AND NOT p.concedida)))
         ORDER BY u.id""", o=obra_id or 0, perfil=PERFIL_DP, acao=ACAO_DP)
    return linhas


def depois_da_batida(conn: Connection, marcacao_id: int) -> Optional[dict]:
    """Chamada DEPOIS de a batida estar gravada. Devolve {"aviso": texto, "avisados": n, "pedido": id} ou None."""
    m = db.um(conn, """
        SELECT m.colaborador_id, m.obra_id, m.data_referencia, m.timestamp_servidor, m.status,
               c.nome, o.codigo AS obra
          FROM ponto.marcacoes m
          JOIN public.colaboradores c ON c.id = m.colaborador_id
          LEFT JOIN public.obras o ON o.id = m.obra_id
         WHERE m.id = :id""", id=int(marcacao_id))
    if not m or m["status"] == "REJEITADA":
        return None
    dia = m["data_referencia"] or horario.para_local(m["timestamp_servidor"]).date()
    o = abono_do_dia(conn, int(m["colaborador_id"]), dia)
    if not o:
        return None
    from . import envios
    hora = f"{horario.para_local(m['timestamp_servidor']):%H:%M}"
    avisados = 0
    for u in destinatarios(conn, m["obra_id"]):
        tel = envios.telefone_valido(u.get("telefone"))
        if not tel:
            envios.registrar_nao_enviado(FINALIDADE, "sem celular com DDD no cadastro de usuários do ERP",
                                         texto=f"batida em dia abonado — aviso para {u['nome']}",
                                         status=envios.SEM_DESTINO)
            continue
        texto = texto_para_a_gestao(destinatario=u["nome"], pessoa=m["nome"], o=o, hora=hora, obra=m["obra"] or "")
        try:
            with conn.begin_nested():
                if envios.enfileirar(conn, tipo=TIPO_ENVIO, referencia=f"{TIPO_ENVIO}:{o['id']}:{u['id']}",
                                     telefone=tel, texto=texto, usuario_id=int(u["id"]),
                                     pedido_por="batida em dia abonado"):
                    avisados += 1
        except Exception as e:  # noqa: BLE001 — sem a migração 029 a fila recusa o tipo; a batida já está gravada
            logger.warning("Ponto: aviso de batida em dia abonado não entrou na fila (%s) — aplique as "
                           "atualizações do ponto (029)", str(e)[:200])
            break
    logger.info("Ponto: %s bateu em dia abonado (pedido %s) — %d aviso(s) na fila", m["colaborador_id"],
                o["id"], avisados)
    return {"aviso": texto_para_a_pessoa(o), "avisados": avisados, "pedido": int(o["id"])}


def avisar_sem_derrubar(marcacao_id: Any) -> Optional[dict]:
    """Para as rotas: transação própria, falha vira log, e a fila é acordada se algo entrou."""
    if not marcacao_id:
        return None
    try:
        with db.conexao() as conn:
            r = depois_da_batida(conn, int(marcacao_id))
        if r and r["avisados"]:
            from . import envios
            envios.enviar_agora()
        return r
    except Exception:  # noqa: BLE001
        logger.exception("Ponto: falhou o aviso de batida em dia abonado (batida %s)", marcacao_id)
        return None
