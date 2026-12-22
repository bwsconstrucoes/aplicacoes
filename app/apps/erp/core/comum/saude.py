# ============================================================================
# ERP — core/comum/saude.py
# O termômetro: quanto tempo cada tela leva, quanta memória o serviço usa, e o
# que está ocupando espaço no banco.
#
# POR QUE ISTO EXISTE
#
# O dono perguntou se o sistema aguenta crescer, e a resposta que dei foi de
# raciocínio, não de medição. A próxima pergunta dele vai ser sobre GASTAR —
# trocar de plano no Render, subir o banco — e decisão de gastar não pode ser
# palpite. Aqui ficam os números.
#
# TRÊS CUIDADOS QUE ATRAVESSAM O ARQUIVO
#
#   1. MEDIR NÃO PODE CUSTAR MAIS QUE O QUE SE MEDE. Os tempos se acumulam na
#      memória do processo e descem ao banco de tempos em tempos, agregados por
#      dia e por rota. Uma linha por requisição faria a tabela de medição virar
#      o problema que ela veio medir.
#
#   2. A MEDIÇÃO NUNCA DERRUBA A TELA. Todo caminho daqui está embrulhado: se a
#      gravação falhar, o número se perde e a vida segue. Sistema que cai por
#      causa do próprio termômetro é pior que sistema sem termômetro.
#
#   3. UM PROCESSO SÓ. O acumulador em memória funciona porque o `--workers 1`
#      é decisão de projeto (há estado em memória no chatbot). Se um dia forem
#      dois workers, cada um manda a sua parte e o banco soma — os números
#      continuam certos, só chegam em duas levas.
# ============================================================================
from __future__ import annotations

import logging
import os
import threading
import time
from datetime import date, datetime, timedelta
from typing import Any, Optional

from sqlalchemy import text

logger = logging.getLogger(__name__)

# Acima disto a chamada é contada como LENTA. Não é um erro — é o limite acima
# do qual a pessoa percebe que esperou.
# Quando ESTE processo começou. Toda publicação reinicia o serviço, então isto
# é, na prática, "no ar desde".
_INICIO = datetime.now()

LIMITE_LENTA_MS = 1500

# ⚠️ O SERVIDOR DO RENDER RODA EM UTC — e isso quase estragou a medição por
# hora inteira (15/12/2026). Fortaleza está 3 horas atrás: o pico das 17h
# apareceria como 20h, e a conclusão "a equipe sofre no fim da tarde" viraria
# "a equipe sofre à noite", quando não há ninguém trabalhando.
#
# ⚑ Descoberto OLHANDO O RELATÓRIO PRONTO, não por teste: ele dizia "gerado em
# 16:58" quando aqui eram 13:58. Número certo com rótulo errado é pior que
# número nenhum, porque engana com cara de medição.
FUSO = "America/Fortaleza"


def _agora_local() -> datetime:
    """A hora de Fortaleza, que é onde a equipe trabalha.

    Cai para a hora do servidor se o fuso não existir na máquina — medição
    deslocada é ruim, medição nenhuma é pior.
    """
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo(FUSO))
    except Exception:                                      # pragma: no cover
        return datetime.now()

# De quanto em quanto tempo os números descem ao banco.
INTERVALO_GRAVACAO = 60          # segundos
MAX_ROTAS_NA_MEMORIA = 400       # trava de segurança contra rota gerada

_trava = threading.Lock()
_acumulado: dict[tuple[date, str], dict[str, int]] = {}
# ⚑ O MESMO MOVIMENTO, MAS POR HORA E SEM A ROTA (15/12/2026). A média do dia
# esconde o pico: um dia que vai bem de manhã e trava às 17h tem média boa e
# equipe irritada. Ver a migração 150 para o porquê de ser outra tabela.
_acumulado_hora: dict[tuple[date, int], dict[str, int]] = {}
_ultima_gravacao = time.monotonic()


# ---------------------------------------------------------------------------
# A coleta
# ---------------------------------------------------------------------------
def registrar(rota: str, ms: int, *, erro: bool = False) -> None:
    """Guarda uma chamada. Chamada de dentro do `after_request`, então tem de
    ser barata e não pode levantar nada."""
    try:
        agora = _agora_local()
        chave = (agora.date(), (rota or "?")[:120])
        with _trava:
            if chave not in _acumulado and len(_acumulado) >= MAX_ROTAS_NA_MEMORIA:
                return
            linha = _acumulado.setdefault(
                chave, {"chamadas": 0, "ms_total": 0, "ms_maior": 0,
                        "erros": 0, "lentas": 0})
            linha["chamadas"] += 1
            linha["ms_total"] += ms
            linha["ms_maior"] = max(linha["ms_maior"], ms)
            if erro:
                linha["erros"] += 1
            if ms >= LIMITE_LENTA_MS:
                linha["lentas"] += 1

            # A MESMA chamada contada por hora. São no máximo 24 chaves vivas,
            # então não precisa da trava de segurança que a de rota tem.
            hora = _acumulado_hora.setdefault(
                (chave[0], agora.hour),
                {"chamadas": 0, "ms_total": 0, "ms_maior": 0, "erros": 0,
                 "lentas": 0, "pico_conexoes": 0})
            hora["chamadas"] += 1
            hora["ms_total"] += ms
            hora["ms_maior"] = max(hora["ms_maior"], ms)
            if erro:
                hora["erros"] += 1
            if ms >= LIMITE_LENTA_MS:
                hora["lentas"] += 1
            ocupadas = _linhas_ocupadas_agora()
            if ocupadas is not None:
                hora["pico_conexoes"] = max(hora["pico_conexoes"], ocupadas)
    except Exception:                                      # pragma: no cover
        pass


def _linhas_ocupadas_agora() -> Optional[int]:
    """Quantas linhas com o banco estão na mão de alguém NESTE instante.

    ⚠️ NÃO PODE CRIAR A ENGINE. A conexão do ERP é preguiçosa de propósito
    (ver `db/database.py`): sem `DATABASE_URL` o ERP tem de falhar sozinho e
    deixar os outros blueprints subirem. Um termômetro que acorda o banco para
    medir inverteria isso — por isso aqui se ESPIA a engine já existente e
    nunca se chama `obter_engine()`.

    ⚑ É uma aproximação, e isso está dito de propósito: a leitura acontece no
    fim do pedido, quando parte das linhas já voltou. Serve para comparar
    horas entre si ("às 17h o aperto é maior que às 13h"), não como medida
    exata do instante.
    """
    try:
        from app.apps.erp.db import database
        motor = getattr(database, "_engine", None)
        if motor is None:
            return None
        return int(motor.pool.checkedout())
    except Exception:                                      # pragma: no cover
        return None


def hora_de_gravar() -> bool:
    return (time.monotonic() - _ultima_gravacao) >= INTERVALO_GRAVACAO


def gravar(engine=None) -> int:
    """Desce para o banco o que está acumulado. Devolve quantas rotas gravou."""
    global _ultima_gravacao
    with _trava:
        pendente = dict(_acumulado)
        pendente_hora = dict(_acumulado_hora)
        _acumulado.clear()
        _acumulado_hora.clear()
        _ultima_gravacao = time.monotonic()
    if not pendente and not pendente_hora:
        return 0

    try:
        from app.apps.erp.db.database import obter_engine
        motor = engine or obter_engine()
        with motor.begin() as c:
            for (dia, rota), v in pendente.items():
                # SOMA em cima do que já existe: o processo reinicia a cada 150
                # requisições (max-requests), então o dia é montado em pedaços.
                c.execute(text("""
                    INSERT INTO saude_tempos
                        (dia, rota, chamadas, ms_total, ms_maior, erros, lentas)
                    VALUES (:dia, :rota, :ch, :tot, :maior, :err, :lent)
                    ON CONFLICT (dia, rota) DO UPDATE SET
                        chamadas = saude_tempos.chamadas + EXCLUDED.chamadas,
                        ms_total = saude_tempos.ms_total + EXCLUDED.ms_total,
                        ms_maior = GREATEST(saude_tempos.ms_maior, EXCLUDED.ms_maior),
                        erros    = saude_tempos.erros + EXCLUDED.erros,
                        lentas   = saude_tempos.lentas + EXCLUDED.lentas,
                        atualizado_em = now()
                """), {"dia": dia, "rota": rota, "ch": v["chamadas"],
                       "tot": v["ms_total"], "maior": v["ms_maior"],
                       "err": v["erros"], "lent": v["lentas"]})
            for (dia, hora), v in pendente_hora.items():
                # A tabela pode não existir ainda (migração 150 não apertada):
                # cada hora vai no seu ponto de salvamento, para uma falha
                # aqui não levar junto os tempos por rota, que são o principal.
                try:
                    with c.begin_nested():
                        c.execute(text("""
                            INSERT INTO saude_horas
                                (dia, hora, chamadas, ms_total, ms_maior,
                                 lentas, erros, pico_conexoes)
                            VALUES (:dia, :hora, :ch, :tot, :maior, :lent,
                                    :err, :pico)
                            ON CONFLICT (dia, hora) DO UPDATE SET
                                chamadas = saude_horas.chamadas + EXCLUDED.chamadas,
                                ms_total = saude_horas.ms_total + EXCLUDED.ms_total,
                                ms_maior = GREATEST(saude_horas.ms_maior, EXCLUDED.ms_maior),
                                lentas   = saude_horas.lentas + EXCLUDED.lentas,
                                erros    = saude_horas.erros + EXCLUDED.erros,
                                pico_conexoes = GREATEST(saude_horas.pico_conexoes,
                                                         EXCLUDED.pico_conexoes),
                                atualizado_em = now()
                        """), {"dia": dia, "hora": hora, "ch": v["chamadas"],
                               "tot": v["ms_total"], "maior": v["ms_maior"],
                               "lent": v["lentas"], "err": v["erros"],
                               "pico": v["pico_conexoes"]})
                except Exception:                          # noqa: BLE001
                    pass
        return len(pendente) or len(pendente_hora)
    except Exception as e:
        # Perder a medição é aceitável; derrubar a tela por causa dela não.
        logger.warning("ERP/saúde: não consegui gravar os tempos (%s)", e)
        return 0


# ---------------------------------------------------------------------------
# As leituras
# ---------------------------------------------------------------------------
# Tamanho do plano do Render, em MB. ⚠️ ERA 2048 FIXO ATÉ 21/12/2026, e a
# instância tem 4 GB desde 15/10/2026 — então a tela e o relatório mostravam
# **o dobro** do consumo real (33,5% onde era 17%; pico de 88% onde era 44%) e o
# aviso de memória disparava na metade do caminho. O defeito estava anotado no
# `CONTEXTO.md` §9 desde outubro e sobreviveu porque número que mora em dois
# lugares (o plano no Render e a conta aqui) se separa sozinho.
#
# ⚑ Agora vem de variável de ambiente: se o plano mudar de novo, muda no Render
# e pronto, sem publicar nada. O padrão acompanha o plano de hoje.
TETO_DE_MEMORIA_MB = int(os.getenv("ERP_MEMORIA_TETO_MB", "4096"))


def memoria() -> dict[str, Any]:
    """Quanta memória o processo está usando, lida do próprio sistema.

    Sem biblioteca nova: `/proc/self/status` já tem o número, e acrescentar
    dependência para ler um arquivo de texto seria caro pelo que entrega.

    ⚠️ `pico_mb` é o máximo DESTE processo desde que ele subiu (`VmHWM`), não o
    máximo do dia: o serviço reinicia a cada 5.000 acessos, e a cada publicação,
    e o pico zera junto. Processo novo com pico alto é mais grave que processo
    velho com o mesmo pico — por isso o relatório diz há quanto tempo ele subiu.
    """
    saida: dict[str, Any] = {"rss_mb": None, "pico_mb": None,
                             "teto_mb": TETO_DE_MEMORIA_MB}
    try:
        with open("/proc/self/status") as f:
            for linha in f:
                if linha.startswith("VmRSS:"):
                    saida["rss_mb"] = round(int(linha.split()[1]) / 1024, 1)
                elif linha.startswith("VmHWM:"):
                    saida["pico_mb"] = round(int(linha.split()[1]) / 1024, 1)
    except Exception:
        pass
    if saida["rss_mb"] is not None:
        saida["pct"] = round(saida["rss_mb"] / saida["teto_mb"] * 100, 1)
    return saida


def _consultar(s, sql: str, **p) -> list[Any]:
    """Uma consulta do painel, isolada num ponto de salvamento.

    O isolamento não é zelo: no Postgres, UMA consulta que falha aborta a
    transação inteira, e todas as seguintes falham junto. Sem o ponto de
    salvamento, uma tabela que ainda não existe (migração não aplicada) deixaria
    o painel INTEIRO em branco em vez de faltar só aquele pedaço — e um painel
    vazio faz a pessoa achar que o sistema parou.
    """
    ponto = None
    try:
        ponto = s.begin_nested()
        linhas = list(s.execute(text(sql), p).all())
        ponto.commit()
        return linhas
    except Exception as e:
        try:
            if ponto is not None:
                ponto.rollback()
        except Exception:                                  # pragma: no cover
            pass
        logger.warning("ERP/saúde: consulta indisponível (%s)", e)
        return []


def banco(s) -> dict[str, Any]:
    """O tamanho do banco e o que mais ocupa espaço.

    A pergunta prática: se um dia o plano do banco apertar, o que está pesando?
    Quase sempre a resposta é ANEXO — e é por isso que existe a opção de mandar
    os documentos para o Drive.
    """
    tamanho = _consultar(s, "SELECT pg_database_size(current_database())")
    # A contagem de linhas do Postgres é ESTIMATIVA: vem da última análise da
    # tabela. Numa base recém-criada ela ainda é desconhecida — e mostrar
    # "0 linhas" ao lado de uma tabela de 300 KB seria uma afirmação falsa.
    # Por isso o desconhecido volta como None, e a tela mostra um traço.
    maiores = _consultar(s, """
        SELECT c.relname,
               pg_total_relation_size(c.oid) AS bytes,
               GREATEST(COALESCE(s.n_live_tup, 0), 0) AS vivas,
               c.reltuples AS estimadas
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
        WHERE c.relkind = 'r' AND n.nspname = 'public'
        ORDER BY pg_total_relation_size(c.oid) DESC
        LIMIT 12
    """)
    total = int(tamanho[0][0]) if tamanho else 0

    def _linhas(vivas, estimadas) -> Optional[int]:
        if int(vivas or 0) > 0:
            return int(vivas)
        if estimadas is not None and float(estimadas) > 0:
            return int(float(estimadas))
        return None

    return {
        "total_mb": round(total / (1024 * 1024), 1),
        "tabelas": [{"nome": r[0], "mb": round(int(r[1]) / (1024 * 1024), 2),
                     "linhas": _linhas(r[2], r[3])} for r in maiores],
    }


def conexoes(s) -> dict[str, Any]:
    """AS LINHAS ABERTAS COM O BANCO — e quantas ainda sobram (15/12/2026).

    ⚑ POR QUE ESTA MEDIDA EXISTE: o dono vinha sentindo "tudo lento sem
    motivo", com processador e memória tranquilos. Esse é o retrato de pedido
    ESPERANDO por uma linha livre com o banco, e não de pedido trabalhando —
    e não havia como ver isso sem entrar no painel do Render.

    São três números, e os três importam:
      · o que o BANCO aceita e o que está em uso (o plano manda aqui);
      · o que o NOSSO pool reserva — era 10 e virou 20 em 15/12;
      · quantas estão ocupadas AGORA e quantas sobram.

    ⚠️ NUNCA derruba a tela: banco antigo, sem permissão de ver a lista de
    conexões ou engine ainda não criada devolvem o que der, e o resto fica
    com traço. Medida que quebra a tela de diagnóstico é pior que medida
    nenhuma.
    """
    saida: dict[str, Any] = {"teto_do_banco": None, "em_uso_no_banco": None,
                             "reservadas": None, "ocupadas": None,
                             "sobrando": None, "esperando": None}
    try:
        teto = _consultar(s, "SELECT setting::int FROM pg_settings "
                             " WHERE name = 'max_connections'")
        if teto:
            saida["teto_do_banco"] = int(teto[0][0])
        uso = _consultar(s, "SELECT count(*) FROM pg_stat_activity")
        if uso:
            saida["em_uso_no_banco"] = int(uso[0][0])
    except Exception:  # noqa: BLE001 — diagnóstico nunca derruba a tela
        pass
    try:
        from app.apps.erp.db.database import obter_engine
        pool = obter_engine().pool
        # `checkedout` é o que está na mão de alguém agora; `size` + overflow
        # é o teto que reservamos.
        reservadas = int(pool.size()) + int(getattr(pool, "_max_overflow", 0))
        ocupadas = int(pool.checkedout())
        saida.update(reservadas=reservadas, ocupadas=ocupadas,
                     sobrando=max(0, reservadas - ocupadas))
    except Exception:  # noqa: BLE001
        pass
    return saida


def anexos(s) -> dict[str, Any]:
    """Onde estão os documentos, e quanto ocupam dentro do banco.

    É o número que sustenta a decisão de ligar (ou não) o Google Drive: um
    anexo no Drive não pesa no plano do banco.
    """
    linhas = _consultar(s, """
        SELECT guardado_em, count(*), COALESCE(sum(tamanho_bytes), 0)
        FROM anexos GROUP BY guardado_em
    """)
    saida = {"no_banco": 0, "no_drive": 0, "mb_no_banco": 0.0}
    for onde, quantos, bytes_ in linhas:
        if (onde or "BANCO") == "DRIVE":
            saida["no_drive"] += int(quantos)
        else:
            saida["no_banco"] += int(quantos)
            saida["mb_no_banco"] += int(bytes_ or 0) / (1024 * 1024)
    saida["mb_no_banco"] = round(saida["mb_no_banco"], 1)
    return saida


def telas(s, *, dias: int = 7, limite: int = 25) -> dict[str, Any]:
    """As telas mais lentas dos últimos dias.

    Ordenadas pelo TEMPO TOTAL gasto, e não pela média: uma tela que leva três
    segundos e é aberta uma vez por mês incomoda menos que uma de meio segundo
    aberta duzentas vezes por dia. O que se quer consertar é onde a equipe
    espera mais no fim das contas.
    """
    desde = _agora_local().date() - timedelta(days=max(0, dias - 1))
    linhas = _consultar(s, """
        SELECT rota, sum(chamadas), sum(ms_total), max(ms_maior),
               sum(erros), sum(lentas)
        FROM saude_tempos WHERE dia >= :desde
        GROUP BY rota ORDER BY sum(ms_total) DESC LIMIT :limite
    """, desde=desde, limite=limite)

    rotas = [{
        "rota": r[0], "chamadas": int(r[1]),
        "media_ms": round(int(r[2]) / int(r[1])) if r[1] else 0,
        "pior_ms": int(r[3]),
        "erros": int(r[4]), "lentas": int(r[5]),
        "segundos_no_periodo": round(int(r[2]) / 1000, 1),
    } for r in linhas]

    total = _consultar(s, """
        SELECT sum(chamadas), sum(ms_total), sum(erros), sum(lentas)
        FROM saude_tempos WHERE dia >= :desde
    """, desde=desde)
    ch, ms, err, lent = (total[0] if total and total[0][0] is not None
                         else (0, 0, 0, 0))
    return {
        "desde": desde.isoformat(), "dias": dias,
        "rotas": rotas,
        "chamadas": int(ch or 0),
        "media_ms": round(int(ms or 0) / int(ch)) if ch else 0,
        "erros": int(err or 0),
        "lentas": int(lent or 0),
        "limite_lenta_ms": LIMITE_LENTA_MS,
    }


def por_dia(s, *, dias: int = 14) -> list[dict[str, Any]]:
    """O movimento dia a dia — para enxergar se está piorando com o tempo."""
    desde = _agora_local().date() - timedelta(days=max(0, dias - 1))
    return [{"dia": r[0].isoformat(), "chamadas": int(r[1]),
             "media_ms": round(int(r[2]) / int(r[1])) if r[1] else 0,
             "lentas": int(r[3]), "erros": int(r[4])}
            for r in _consultar(s, """
                SELECT dia, sum(chamadas), sum(ms_total), sum(lentas), sum(erros)
                FROM saude_tempos WHERE dia >= :desde
                GROUP BY dia ORDER BY dia
            """, desde=desde)]


def por_hora(s, *, dias: int = 7) -> dict[str, Any]:
    """O MOVIMENTO HORA A HORA — onde está o pico, e o que ele custa.

    ⚑ POR QUE ISTO É A MEDIDA QUE FALTAVA (15/12/2026). O dono abriu a tela às
    13h47 e viu 4 das 20 linhas de banco ocupadas. Parecia "está tranquilo" —
    mas 13h47 de segunda não é o pico de nada: as batidas do ponto se
    concentram cedo e no fim da tarde. Média de dia esconde a hora que dói.

    Devolve as 24 horas somadas no período (para achar o padrão) e também o
    pior momento de cada uma: quantas linhas de banco chegaram a ficar
    ocupadas ao mesmo tempo.
    """
    desde = _agora_local().date() - timedelta(days=max(0, dias - 1))
    linhas = _consultar(s, """
        SELECT hora, sum(chamadas), sum(ms_total), max(ms_maior),
               sum(lentas), sum(erros), max(pico_conexoes)
        FROM saude_horas WHERE dia >= :desde
        GROUP BY hora ORDER BY hora
    """, desde=desde)

    horas = [{
        "hora": int(r[0]),
        "chamadas": int(r[1] or 0),
        "media_ms": round(int(r[2] or 0) / int(r[1])) if r[1] else 0,
        "pior_ms": int(r[3] or 0),
        "lentas": int(r[4] or 0),
        "erros": int(r[5] or 0),
        "pico_conexoes": int(r[6] or 0),
    } for r in linhas]

    # O PICO não é a hora de mais movimento: é a de mais ESPERA por pessoa.
    # Hora com 50 aberturas a 4 s incomoda mais que 500 a 300 ms.
    pior = None
    for h in horas:
        if h["chamadas"] < 20:        # amostra pequena vira ruído
            continue
        if pior is None or h["media_ms"] > pior["media_ms"]:
            pior = h
    movimentada = max(horas, key=lambda h: h["chamadas"]) if horas else None
    return {"desde": desde.isoformat(), "dias": dias, "horas": horas,
            "hora_mais_lenta": pior, "hora_mais_movimentada": movimentada}


def consultas_pesadas(s, *, limite: int = 12) -> dict[str, Any]:
    """AS CONSULTAS QUE MAIS GASTAM TEMPO DE BANCO — as mesmas que o painel do
    Render mostra em "Top Queries", só que aqui dentro.

    ⚑ POR QUE VALE TANTO: foi exatamente esta lista, lida no painel do Render
    em 15/12/2026, que achou as três maiores ineficiências do sistema — uma
    gravação repetida 979 mil vezes para 582 linhas úteis, uma pergunta de
    "esta coluna existe?" repetida 574 mil vezes, e uma consulta de 0,4 s
    chamada tanto que somou 41 minutos de banco. Nenhuma delas aparecia como
    tela lenta: o tempo estava espalhado em milhares de chamadas rápidas.

    ⚠️ DEPENDE DA EXTENSÃO `pg_stat_statements`, que o Render liga por padrão
    mas nem todo Postgres tem. Sem ela, isto devolve lista vazia e a tela
    mostra um aviso em vez de quebrar.

    ⚠️ E MOSTRA O SISTEMA INTEIRO, não só o ERP: o banco é o mesmo para o
    ponto, o painel e o Análise de SPs. Isso é proposital — a consulta que
    está segurando o banco atrapalha todo mundo, não só a área dona dela.
    """
    # PG 13+ chama `total_exec_time`; versões antigas, `total_time`.
    for coluna in ("total_exec_time", "total_time"):
        linhas = _consultar(s, f"""
            SELECT calls, {coluna}, rows, query
            FROM pg_stat_statements
            WHERE dbid = (SELECT oid FROM pg_database
                           WHERE datname = current_database())
            ORDER BY {coluna} DESC LIMIT :limite
        """, limite=limite)
        if linhas:
            return {"disponivel": True, "consultas": [{
                "chamadas": int(r[0] or 0),
                "segundos": round(float(r[1] or 0) / 1000, 1),
                "ms_media": round(float(r[1] or 0) / int(r[0]), 1) if r[0] else 0,
                "linhas_devolvidas": int(r[2] or 0),
                # A consulta inteira pode ter milhares de caracteres; o que
                # identifica já está no começo.
                "consulta": " ".join(str(r[3] or "").split())[:200],
            } for r in linhas]}
    return {"disponivel": False, "consultas": []}


def versao() -> dict[str, Any]:
    """Qual versão do código está no ar, agora.

    Nasceu em 10/09/2026 de uma confusão que custou uma volta inteira: o dono
    disse que um botão novo "não aparece" e não havia como saber se ele estava
    olhando a versão nova ou a de antes — o Render leva alguns minutos para
    trocar, e nada na tela dizia isso. Com o carimbo, a pergunta "já subiu?"
    tem resposta em dois segundos.

    O Render publica o commit e o horário do deploy em variáveis próprias. Sem
    elas (rodando no PC), diz isso em vez de inventar.
    """
    import os
    from datetime import datetime

    commit = (os.getenv("RENDER_GIT_COMMIT") or "").strip()
    return {
        "commit": commit[:7] if commit else "",
        "commit_inteiro": commit,
        "ramo": (os.getenv("RENDER_GIT_BRANCH") or "").strip(),
        "servico": (os.getenv("RENDER_SERVICE_NAME") or "").strip(),
        # Quando ESTE processo começou. É o melhor sinal de "subiu agora":
        # toda publicação reinicia o serviço.
        "no_ar_desde": _INICIO.strftime("%d/%m/%Y %H:%M"),
        "minutos_no_ar": int((datetime.now() - _INICIO).total_seconds() // 60),
    }


def panorama(s, *, dias: int = 7) -> dict[str, Any]:
    """Tudo junto, do jeito que a tela mostra."""
    m = memoria()
    b = banco(s)
    t = telas(s, dias=dias)
    a = anexos(s)
    c = conexoes(s)
    h = por_hora(s, dias=dias)
    q = consultas_pesadas(s)

    # Os avisos são o que transforma número em decisão. Sem eles a tela vira
    # um painel bonito que ninguém sabe interpretar.
    avisos = []
    if m.get("pct") and m["pct"] >= 80:
        avisos.append(f"A memória está em {m['pct']}% do teto do plano "
                      f"({m['rss_mb']} MB de {m['teto_mb']} MB). Foi assim que "
                      f"o serviço caiu em julho de 2026.")
    if t["lentas"] and t["chamadas"]:
        pct = round(t["lentas"] / t["chamadas"] * 100, 1)
        if pct >= 5:
            avisos.append(f"{pct}% das aberturas de tela passaram de "
                          f"{LIMITE_LENTA_MS / 1000:.1f}s nos últimos {dias} dias.")
    if a["mb_no_banco"] >= 200:
        avisos.append(f"Os documentos ocupam {a['mb_no_banco']} MB dentro do "
                      f"banco. Ligar o Google Drive em Configurações tira esse "
                      f"peso daqui.")
    # ⚑ O AVISO QUE EXPLICA "lento sem motivo": linha de banco acabando é
    # fila, não falta de força. Em 15/12/2026 o pool era de 10 e o banco
    # aceitava 100 — a trava era nossa.
    if c.get("reservadas") and c.get("ocupadas") is not None:
        if c["ocupadas"] >= c["reservadas"] * 0.8:
            avisos.append(
                f"{c['ocupadas']} das {c['reservadas']} linhas com o banco "
                f"estão ocupadas. Quando acabam, o pedido seguinte ESPERA — e "
                f"o sistema parece lento com processador e memória tranquilos. "
                f"O número é ajustável em ERP_POOL_CONEXOES, no Render.")
    if (c.get("teto_do_banco") and c.get("em_uso_no_banco") is not None
            and c["em_uso_no_banco"] >= c["teto_do_banco"] * 0.8):
        avisos.append(
            f"O banco está com {c['em_uso_no_banco']} conexões de "
            f"{c['teto_do_banco']} que o plano aceita. Perto do teto, quem "
            f"tentar abrir mais recebe recusa — e aí não é lentidão, é erro.")
    # ⚑ O AVISO QUE A MÉDIA DO DIA ESCONDE (15/12/2026). Dia com média boa e
    # uma hora ruim é dia de equipe irritada com relatório tranquilo.
    pior_hora = h.get("hora_mais_lenta")
    if pior_hora and pior_hora["media_ms"] >= LIMITE_LENTA_MS:
        avisos.append(
            f"A hora que mais dói é {pior_hora['hora']:02d}h: média de "
            f"{pior_hora['media_ms'] / 1000:.1f}s em "
            f"{pior_hora['chamadas']} aberturas. A média do dia "
            f"({t['media_ms']} ms) não mostra isso.")
    if c.get("reservadas"):
        apertadas = [x for x in (h.get("horas") or [])
                     if x["pico_conexoes"] >= c["reservadas"] * 0.8]
        if apertadas:
            pior = max(apertadas, key=lambda x: x["pico_conexoes"])
            avisos.append(
                f"No pico das {pior['hora']:02d}h, {pior['pico_conexoes']} das "
                f"{c['reservadas']} linhas com o banco chegaram a ficar "
                f"ocupadas ao mesmo tempo. Acima de 80% já dá fila: o número "
                f"se ajusta em ERP_POOL_CONEXOES, no Render.")
    # ⚑ A INEFICIÊNCIA QUE NÃO APARECE COMO TELA LENTA: consulta de 2 ms
    # chamada um milhão de vezes. Foi assim que as três maiores do sistema
    # ficaram meses invisíveis — o tempo estava espalhado.
    for x in (q.get("consultas") or [])[:3]:
        if x["chamadas"] >= 100_000 and x["ms_media"] <= 50:
            avisos.append(
                f"Uma consulta de {x['ms_media']} ms foi chamada "
                f"{x['chamadas']:,} vezes e somou {x['segundos']}s de banco "
                f"no total. Rápida uma vez, cara no fim do mês — vale ver "
                f"quem a chama tanto: {x['consulta'][:80]}…"
                .replace(",", "."))
            break
    if not t["chamadas"]:
        avisos.append("Ainda não há medições — elas começam a aparecer conforme "
                      "as telas forem usadas.")
    ligadas = integracoes()
    # Credencial faltando com uma parecida no ambiente é o aviso mais útil
    # desta tela: quer dizer "está lá, com o nome trocado".
    for i in ligadas:
        if not i["configurada"] and i["parecidas"]:
            avisos.append(
                f"{i['para_que']} está desligada porque falta {i['nome']} — "
                f"mas o ambiente TEM {', '.join(i['parecidas'])}. Parece "
                f"credencial cadastrada com o nome trocado: renomeie no Render "
                f"para {i['nome']}.")

    return {"memoria": m, "banco": b, "telas": t, "anexos": a,
            "conexoes": c, "versao": versao(), "integracoes": ligadas,
            "por_dia": por_dia(s), "por_hora": h, "consultas": q,
            "avisos": avisos}


# ===========================================================================
# O RELATÓRIO PARA COLAR — texto puro, tudo junto (15/12/2026)
#
# PEDIDO DELE, com as palavras dele: *"seria legal se a gente pudesse gerar um
# relatório dessa tela (…) eu poderia gerar esse relatório completo com todas
# as informações e colava aqui para você fazer análise de tudo. (…) o objetivo
# é a gente tornar o sistema rápido, confiável (…) entender onde é que estão
# os gargalos."*
#
# POR QUE TEXTO PURO, e não PDF nem planilha: o destino dele é uma CONVERSA.
# PDF teria de ser aberto, convertido e lido de volta; planilha perderia os
# avisos. Texto se copia com um clique, cabe numa mensagem e se lê inteiro.
#
# ⚑ A REGRA DE OURO DESTE RELATÓRIO: número com a UNIDADE e com o PERÍODO ao
# lado. "655 ms" sozinho não decide nada; "média de 655 ms em 61.385 aberturas
# de 7 dias" decide. Relatório de diagnóstico que obriga a perguntar "isso é
# de quando?" não serviu para nada.
# ===========================================================================
def _n(v: Any) -> str:
    """12345.6 -> "12.345,6" — do jeito que ele lê número."""
    if v is None:
        return "—"
    if isinstance(v, float):
        return f"{v:,.1f}".replace(",", "·").replace(".", ",").replace("·", ".")
    return f"{int(v):,}".replace(",", ".")


def _tempo(ms: Any) -> str:
    """Milissegundo vira segundo quando passa de mil — 44.600 ms não se lê."""
    if ms is None:
        return "—"
    ms = float(ms)
    if ms >= 1000:
        return f"{ms / 1000:.1f}".replace(".", ",") + " s"
    # Abaixo de 10 ms o arredondamento apaga a informação: consulta de 2,6 ms
    # chamada um milhão de vezes é o caso mais importante desta tela.
    return (f"{ms:.1f}".replace(".", ",") if ms < 10 else f"{round(ms)}") + " ms"


def _dias(n: int) -> str:
    return "hoje" if n == 1 else f"últimos {n} dias"


def relatorio(dados: dict[str, Any]) -> str:
    """Monta o relatório inteiro em texto, a partir do que a tela já mostra.

    Recebe a saída de `panorama()` — não consulta nada por conta própria, para
    que o que se cola na conversa seja EXATAMENTE o que está na tela.
    """
    t = dados.get("telas") or {}
    m = dados.get("memoria") or {}
    c = dados.get("conexoes") or {}
    b = dados.get("banco") or {}
    a = dados.get("anexos") or {}
    v = dados.get("versao") or {}
    h = dados.get("por_hora") or {}
    q = dados.get("consultas") or {}
    dias = t.get("dias", 7)
    L: list[str] = []
    bar = "=" * 72

    L += [bar, "SAÚDE DO SISTEMA — BWS",
          f"gerado em {_agora_local().strftime('%d/%m/%Y %H:%M')}"
          f" (hora de Fortaleza)",
          f"período medido: {_dias(dias)}, desde {t.get('desde', '—')}",
          bar, ""]

    L += ["NO AR",
          f"  versão {v.get('commit') or '—'} do ramo {v.get('ramo') or '—'}",
          f"  este processo subiu em {v.get('no_ar_desde') or '—'}"
          f" ({_n(v.get('minutos_no_ar'))} min atrás)",
          f"  memória {_n(m.get('rss_mb'))} MB de {_n(m.get('teto_mb'))} MB"
          f" do plano ({_n(m.get('pct'))}%) · pico deste processo"
          f" {_n(m.get('pico_mb'))} MB",
          ""]

    L += ["LINHAS COM O BANCO  (quem não acha linha livre ESPERA)",
          f"  ocupadas agora: {_n(c.get('ocupadas'))} de"
          f" {_n(c.get('reservadas'))} que o sistema reserva",
          f"  abertas no banco: {_n(c.get('em_uso_no_banco'))} de"
          f" {_n(c.get('teto_do_banco'))} que o plano aceita", ""]

    lentas_pct = (round(t.get("lentas", 0) / t["chamadas"] * 100, 1)
                  if t.get("chamadas") else 0.0)
    L += [f"O MOVIMENTO ({_dias(dias)})",
          f"  {_n(t.get('chamadas'))} aberturas de tela · média"
          f" {_tempo(t.get('media_ms'))}",
          f"  {_n(t.get('lentas'))} passaram de"
          f" {_tempo(t.get('limite_lenta_ms', LIMITE_LENTA_MS))}"
          f" ({_n(lentas_pct)}%) · {_n(t.get('erros'))} falharam", ""]

    horas = h.get("horas") or []
    if horas:
        L += ["HORA A HORA  (aberturas · média · acima de 1,5 s · pico de linhas)"]
        for x in horas:
            L.append(f"  {x['hora']:02d}h  {_n(x['chamadas']):>8}"
                     f"  {_tempo(x['media_ms']):>8}  {_n(x['lentas']):>6}"
                     f"  {_n(x['pico_conexoes']):>4}")
        pior = h.get("hora_mais_lenta")
        mov = h.get("hora_mais_movimentada")
        if pior:
            L.append(f"  → a hora que mais DÓI é {pior['hora']:02d}h:"
                     f" média de {_tempo(pior['media_ms'])} em"
                     f" {_n(pior['chamadas'])} aberturas")
        if mov:
            L.append(f"  → a de mais MOVIMENTO é {mov['hora']:02d}h:"
                     f" {_n(mov['chamadas'])} aberturas")
        L.append("")
    else:
        L += ["HORA A HORA", "  ainda sem dados — a medição por hora começa"
              " depois da migração 150 e do primeiro uso.", ""]

    rotas = t.get("rotas") or []
    if rotas:
        L += [f"AS TELAS QUE MAIS GASTARAM TEMPO ({_dias(dias)}, ordenadas"
              f" pelo tempo total)",
              "  total no período · chamadas · média · pior · >1,5s · erros · tela"]
        for r in rotas:
            L.append(f"  {_n(r['segundos_no_periodo']) + ' s':>10}"
                     f" {_n(r['chamadas']):>8}"
                     f" {_tempo(r['media_ms']):>9}"
                     f" {_tempo(r['pior_ms']):>9}"
                     f" {_n(r['lentas']):>6}"
                     f" {_n(r['erros']):>5}  {r['rota']}")
        L.append("")

    if q.get("disponivel"):
        L += ["AS CONSULTAS MAIS PESADAS DO BANCO  (o sistema INTEIRO, não só"
              " o ERP)",
              "  total · chamadas · média · linhas devolvidas"]
        for x in q.get("consultas") or []:
            L.append(f"  {_n(x['segundos']) + ' s':>10} {_n(x['chamadas']):>12}"
                     f" {_tempo(x['ms_media']):>9} {_n(x['linhas_devolvidas']):>12}")
            L.append(f"      {x['consulta']}")
        L.append("")
    else:
        L += ["AS CONSULTAS MAIS PESADAS DO BANCO",
              "  indisponível: o banco não tem a extensão pg_stat_statements"
              " ligada.", ""]

    tabelas = b.get("tabelas") or []
    if tabelas:
        L += [f"O BANCO ({_n(b.get('total_mb'))} MB)", "  MB · linhas · tabela"]
        for x in tabelas:
            L.append(f"  {_n(x['mb']):>10} {_n(x['linhas']):>14}  {x['nome']}")
        L.append("")

    L += ["DOCUMENTOS",
          f"  {_n((a.get('no_drive') or 0) + (a.get('no_banco') or 0))} no total"
          f" · {_n(a.get('no_drive'))} no Drive"
          f" · {_n(a.get('no_banco'))} no banco"
          f" ({_n(a.get('mb_no_banco'))} MB)", ""]

    ligadas = dados.get("integracoes") or []
    if ligadas:
        sim = [i["para_que"] for i in ligadas if i.get("configurada")]
        nao = [i["para_que"] for i in ligadas if not i.get("configurada")]
        L += ["INTEGRAÇÕES",
              f"  ligadas: {', '.join(sim) if sim else 'nenhuma'}",
              f"  desligadas: {', '.join(nao) if nao else 'nenhuma'}", ""]

    avisos = dados.get("avisos") or []
    L += ["AVISOS"]
    L += [f"  · {x}" for x in avisos] or ["  nenhum."]
    L += ["", bar,
          "Para que serve: achar GARGALO. Olhe nesta ordem — (1) a hora que",
          "mais dói, (2) as telas com mais tempo TOTAL, (3) as consultas mais",
          "pesadas do banco, (4) o pico de linhas com o banco. Tela lenta que",
          "é aberta uma vez por mês não é gargalo; consulta rápida chamada um",
          "milhão de vezes é.", bar]
    return "\n".join(L)


# ===========================================================================
# O QUE ESTÁ LIGADO — e sob QUAL NOME o sistema procura
#
# POR QUE ISTO EXISTE. Em 11/09/2026 o dono disse que a chave da OpenAI "já
# existe, talvez com um nome um pouquinho diferente". E aí está o problema:
# uma credencial cadastrada com o nome errado **não dá erro nenhum**. A função
# simplesmente não acontece, recusa com uma frase educada, e todo mundo acha
# que é assim mesmo. O Arquivo pode ter passado semanas sem ler documento
# nenhum por causa de um sublinhado a mais.
#
# Então este quadro responde três coisas, sem ninguém precisar entrar no
# painel do Render:
#
#   1. o que está ligado e o que não está;
#   2. **o nome exato** que o sistema procura;
#   3. se existe no ambiente alguma variável com nome PARECIDO — que é
#      exatamente o caso de "está lá, com outro nome".
#
# NUNCA MOSTRA O VALOR. Só se está preenchida, o tamanho, e os últimos quatro
# caracteres quando faz sentido conferir se é a chave certa. Nome de variável
# não é segredo; o conteúdo é.
# ===========================================================================

# (nome da variável, o que ela liga, o que para de funcionar sem ela)
INTEGRACOES = [
    ("DATABASE_URL", "O banco de dados",
     "sem ela o ERP não sobe"),
    ("ERP_SECRET_KEY", "A sessão de quem entra",
     "sem ela todo mundo é deslogado a cada publicação"),
    ("OPENAI_API_KEY", "A leitura de documento pela IA, a sugestão de "
     "cadastro e a pergunta por voz",
     "o Arquivo não lê nota nem PDF, e os botões Falar e Anexar recusam"),
    ("GOOGLE_CREDENTIALS_BASE64", "Google Drive e planilhas",
     "os anexos ficam guardados dentro do banco, que é mais caro"),
    ("TELEGRAM_BOT_TOKEN", "Os avisos por Telegram",
     "os alertas do agente não chegam"),
    ("ERP_AGENTE_SECRET", "A rotina diária que varre as pendências",
     "o agente de cobrança não roda sozinho"),
    ("ERP_COMPROVANTE_SECRET", "A entrada automática de comprovantes",
     "a baixa em lote recusa tudo"),
    ("EMISSAO_NF_TOKEN", "A emissão automática de nota fiscal",
     "a nota tem de ser emitida à mão"),
]

# Pedaços que denunciam uma credencial cadastrada com o nome trocado.
_PARECIDAS = {
    "OPENAI_API_KEY": ("OPENAI", "OPEN_AI", "CHATGPT", "GPT"),
    "GOOGLE_CREDENTIALS_BASE64": ("GOOGLE", "GCP", "CREDENCIA"),
    "TELEGRAM_BOT_TOKEN": ("TELEGRAM",),
    "EMISSAO_NF_TOKEN": ("EMISSAO", "NFSE", "NFE"),
}


def _final(nome: str, valor: str) -> str:
    """Os quatro últimos caracteres, para conferir SE É a chave certa sem
    mostrar a chave.

    Só para credencial (KEY, TOKEN, SECRET), que é onde isso serve: você tem a
    chave na mão e quer saber se a que está no ar é a mesma. Numa
    `DATABASE_URL` o final são as últimas letras do nome do banco — não ajuda
    a conferir nada e mostra um pedaço do endereço à toa.

    Valor curto não mostra nada: quatro de oito já é meio segredo.
    """
    if not any(p in nome.upper() for p in ("KEY", "TOKEN", "SECRET")):
        return ""
    return f"…{valor[-4:]}" if len(valor) >= 16 else ""


def _semelhantes(nome: str) -> list[str]:
    """Variáveis do ambiente cujo nome parece com esta, mas não é ela.

    É o achado que importa: "OPENAI_KEY está configurada, mas o sistema
    procura OPENAI_API_KEY". Devolve só NOMES, nunca valores.
    """
    import os as _os
    pedacos = _PARECIDAS.get(nome, ())
    if not pedacos:
        return []
    return sorted(
        chave for chave in _os.environ
        if chave != nome and any(p in chave.upper() for p in pedacos))


def integracoes() -> list[dict[str, Any]]:
    """O quadro do que está ligado. Só lê o ambiente — não toca em nada."""
    import os as _os
    quadro = []
    for nome, para_que, sem_ela in INTEGRACOES:
        valor = (_os.getenv(nome, "") or "").strip()
        parecidas = _semelhantes(nome) if not valor else []
        quadro.append({
            "nome": nome,
            "para_que": para_que,
            "sem_ela": sem_ela,
            "configurada": bool(valor),
            "tamanho": len(valor),
            "final": _final(nome, valor) if valor else "",
            # Só quando ESTÁ FALTANDO: aí o nome parecido é a pista.
            "parecidas": parecidas,
        })
    return quadro
