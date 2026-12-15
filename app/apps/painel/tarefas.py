# -*- coding: utf-8 -*-
"""
A atualização da base — o que antes era o `atualiza_omie.bat`.

Duas formas de disparar, as duas caindo aqui:
  - AGENDADA: o cron-job.org chama POST /painel/api/sincronizar toda madrugada,
    com o segredo do módulo. É o mesmo arranjo que o `baixabradesco` já usa para
    a fila tardia — sem agendador dentro do processo, que gastaria memória e não
    sobreviveria a um reinício do Render.
  - MANUAL: o botão "Atualizar agora" na tela de Configurações.

A ATUALIZAÇÃO RODA EM PROCESSO SEPARADO, e isso não é preciosismo.

O serviço sobe com `--workers 1 --max-requests 150`: o gunicorn **reinicia o
processo** a cada ~150 requisições, uma proteção contra vazamento de memória
posta depois do OOM de julho de 2026. Com um worker só, esse reinício leva
junto qualquer thread de fundo. A própria tela de acompanhamento consulta o
servidor a cada poucos segundos; somando o resto do monorepo, o processo se
recicla a cada poucos minutos.

Uma carga de horas rodando numa thread **nunca teria chance de terminar** — e
foi o que aconteceu três vezes seguidas, sem que a causa aparecesse. Mexer no
`--max-requests` não é opção: ele protege os outros 14 módulos.

Então quem faz o trabalho é `executar_sync.py`, iniciado destacado do worker.
O andamento vai para o banco, e é de lá que a tela lê — o que já era assim, e é
o que torna a separação possível sem inventar canal de comunicação nenhum.

UMA DE CADA VEZ. A trava não pode mais ser de memória (processos diferentes não
a enxergam): é o próprio banco que responde se já há execução viva.
"""
from __future__ import annotations

import logging
import os
import subprocess
import sys

logger = logging.getLogger("painel.tarefas")

# De quanto em quanto tempo o andamento vai para o banco. Não é a cada página:
# numa carga de mil páginas seriam mil escritas só para dizer "ainda estou
# aqui". A cada 10 segundos dá andamento suficiente na tela sem incomodar o banco.
SEGUNDOS_ENTRE_BATIMENTOS = 10

MODOS = {
    "rapida": "Atualização do dia — baixa o que mudou e refaz os números",
    # 14/12/2026, o dono: "queria um botão que eu pudesse atualizar somente
    # receitas, que é rápido". Logo depois da do dia: é a mesma, recortada.
    "receitas": "Só as receitas — lê no OMIE os títulos a receber e os recebimentos do último mês e refaz só a parte das receitas (rápido). Despesas, cadastros e obras de lançamento de conta ficam para a atualização do dia",
    "completa": "Atualização completa — inclui a varredura de títulos excluídos no OMIE",
    "so_numeros": "Só refazer os números, sem baixar nada do OMIE",
    "periodo": "Atualizar um período — um dia ou um mês: relê os pagamentos dele e refaz os números (rápido, para testar)",
    "pagamentos": "Reler os pagamentos do OMIE de um ano, de alguns ou de todos — para baixa lançada com data de mais de 6 meses (todos: demorado)",
    "titulos": "Reler todos os títulos do OMIE — traz de novo categoria (inclusive a dividida entre duas), obra e valores de cada título. Demorado; pode parar e continuar",
    "obras_cc": "Ler as obras dos lançamentos de conta — pergunta ao OMIE a obra de TODOS os lançamentos feitos direto na conta corrente que ainda não têm (todos os anos, inclusive os que falharam antes) e refaz os números. Só lê do OMIE; pode parar e continuar",
    "observacoes": "Buscar as observações dos títulos no OMIE (bloco a bloco, pode parar e continuar)",
    "carga_inicial": "Primeira carga — baixa toda a base do OMIE (demorado)",
}

# O nome de cada modo como o botão o chama — para a tela dizer QUAL atualização
# foi interrompida (06/10/2026, o dono: "não tem um aviso de qual era").
ROTULOS = {
    "rapida": "Atualização do dia",
    "receitas": "Só as receitas",
    "completa": "Atualização completa",
    "so_numeros": "Só refazer os números",
    "periodo": "Atualizar um período",
    "pagamentos": "Reler os pagamentos",
    "titulos": "Reler todos os títulos",
    "obras_cc": "Ler as obras dos lançamentos de conta",
    "observacoes": "Buscar as observações",
    "carga_inicial": "Primeira carga",
}

# Quantas vezes SEGUIDAS a mesma atualização é retomada sozinha. Duas cobrem
# o reinício por publicação; mais que isso é sinal de que é a própria
# atualização que derruba o serviço — e aí repetir para sempre seria o pior.
RETOMADAS_SEGUIDAS = 2

# De quanto em quanto tempo o vigia confere se há atualização interrompida.
SEGUNDOS_ENTRE_VIGIAS = 300

# Quantos títulos a pagar cada rodada de observações consulta.
#
# A observação NÃO vem na listagem do OMIE: só consultando um título por vez.
# São ~0,5 s por título, então 120 mil títulos são mais de 15 horas — não cabe
# numa rodada, e nem deve: a cada publicação de código o contêiner reinicia e
# levaria o trabalho junto. Por isso vai por blocos, e o trabalho é retomável
# (cada título consultado fica marcado e não volta na rodada seguinte).
#
# 8 mil dá cerca de uma hora — cabe numa madrugada junto com o resto, e em vinte
# e poucas rodadas cobre a base inteira. Os títulos A RECEBER (uns 2 mil) vão
# todos de uma vez na primeira rodada: são as medições, que é o que o dono lê.
TETO_DE_OBSERVACOES_POR_RODADA = 8000


def estado() -> dict:
    """O que a tela mostra, lido do banco.

    Antes isto olhava também uma variável em memória. Não olha mais: quem faz o
    trabalho é outro processo, e memória não se compartilha entre processos. O
    banco é a única fonte que os dois enxergam."""
    try:
        from .consultas import execucao_em_andamento
        registro = execucao_em_andamento()
    except Exception:      # banco fora do ar, ou migração ainda não aplicada
        return {"rodando": False, "detalhe": None, "interrompida": None}

    if registro and registro["viva"]:
        return {"rodando": True, "detalhe": registro, "interrompida": None}
    return {"rodando": False, "detalhe": None, "interrompida": registro}


# ---------------------------------------------------------------------------
# O registro da execução
# ---------------------------------------------------------------------------
def _fechar_execucoes_orfas(conn) -> int:
    """Encerra execuções que ficaram abertas de um processo que morreu.

    Sem isto, uma carga interrompida ficaria "em aberto" para sempre, e a tela
    nunca mais mostraria o resultado de nenhuma atualização."""
    # `etapa` fica preenchida DE PROPOSITO: e o que distingue, depois, uma
    # execucao que morreu de uma que chegou ao fim sozinha (`_fechar_execucao`
    # zera a etapa). A tela usa isso para nao contar a mesma interrupcao duas
    # vezes — na linha "Ultima atualizacao" e na caixa vermelha logo abaixo.
    cur = conn.execute(
        "UPDATE execucoes SET fim = now(), ok = FALSE, mensagem = ?, "
        "       etapa = COALESCE(etapa, ?) "
        " WHERE fim IS NULL",
        ("Interrompida: o serviço reiniciou durante a atualização. Nada foi "
         "corrompido — é só rodar de novo.", "interrompida"))
    quantas = cur.rowcount or 0
    cur.close()
    conn.commit()
    if quantas:
        logger.warning("Painel: %d execução(ões) órfã(s) encerrada(s).", quantas)
    return quantas


def _abrir_execucao(conn, modo: str, disparo: str) -> int:
    _fechar_execucoes_orfas(conn)
    cur = conn.execute(
        "INSERT INTO execucoes (tipo, disparo, etapa, visto_em) "
        "VALUES (?,?,?, now()) RETURNING id", (modo, disparo, "começando"))
    execucao_id = cur.fetchone()[0]
    cur.close()
    conn.commit()
    return execucao_id


def _fechar_execucao(conn, execucao_id: int, ok: bool, mensagem: str,
                     linhas: int | None):
    conn.execute(
        "UPDATE execucoes SET fim = now(), ok = ?, mensagem = ?, linhas_fato = ?, "
        "       etapa = NULL, progresso = NULL WHERE id = ?",
        (ok, mensagem[:2000], linhas, execucao_id))
    conn.commit()


def _carimbar(execucao_id: int, etapa: str, detalhe: str) -> None:
    """Grava onde a atualização está, e que ela continua viva.

    Falha aqui nunca derruba a atualização: perder o andamento é chato, perder
    a carga é caro."""
    from .db import conexao
    try:
        with conexao() as conn:
            conn.execute(
                "UPDATE execucoes SET etapa = ?, progresso = ?, visto_em = now() "
                " WHERE id = ?", (etapa[:200], (detalhe or "")[:200], execucao_id))
            conn.commit()
    except Exception:
        logger.exception("Painel: não consegui gravar o andamento")
        return
    # O PASSO, para a tela contar a história (migração 020). Separado: sem a
    # tabela, a atualização segue — só a história fica mais curta.
    try:
        with conexao() as conn:
            conn.execute(
                "INSERT INTO execucao_passos (execucao_id, etapa, ordem, detalhe)"
                " VALUES (?, ?, COALESCE((SELECT MAX(ordem) FROM execucao_passos"
                "                          WHERE execucao_id = ?), 0) + 1, ?)"
                " ON CONFLICT (execucao_id, etapa) DO UPDATE"
                "   SET visto_em = now(),"
                "       detalhe = COALESCE(NULLIF(EXCLUDED.detalhe, ''),"
                "                          execucao_passos.detalhe)",
                (execucao_id, etapa[:200], execucao_id, (detalhe or "")[:200]))
            conn.commit()
    except Exception:  # noqa: BLE001 — migração 020 pendente
        logger.debug("Painel: passo não gravado (migração 020 pendente?)")


# ---------------------------------------------------------------------------
# O trabalho
# ---------------------------------------------------------------------------
# O período mais longo que "Atualizar um período" aceita: é para dia e mês.
MAX_DIAS_DO_PERIODO = 92


def _periodo_escolhido():
    """O período gravado por quem apertou o botão (config `atualizacao_periodo`)."""
    import datetime as dt
    import json
    from .db import consultar
    from .sync.espelho import CHAVE_PERIODO
    linha = consultar("SELECT valor FROM config WHERE chave = ?", [CHAVE_PERIODO])
    dados = json.loads(linha[0][0]) if linha else {}
    return (dt.date.fromisoformat(dados["de"]), dt.date.fromisoformat(dados["ate"]))


def guardar_periodo(de: str, ate: str) -> tuple:
    """Valida e grava o período escolhido. Devolve (de, ate) como datas."""
    import datetime as dt
    import json
    from .db import conexao
    from .sync.espelho import CHAVE_PERIODO
    try:
        d1, d2 = dt.date.fromisoformat(de), dt.date.fromisoformat(ate or de)
    except (TypeError, ValueError):
        raise ValueError("Escolha a data inicial e a final do período.")
    if d2 < d1:
        d1, d2 = d2, d1
    if (d2 - d1).days > MAX_DIAS_DO_PERIODO:
        raise ValueError(f"O período vai até {MAX_DIAS_DO_PERIODO} dias — para mais, "
                         "use \"Reler os pagamentos\" por ano.")
    with conexao() as conn:
        conn.execute("INSERT INTO config (chave, valor) VALUES (?, ?) "
                     "ON CONFLICT (chave) DO UPDATE SET valor = excluded.valor",
                     (CHAVE_PERIODO, json.dumps({"de": d1.isoformat(), "ate": d2.isoformat()})))
        conn.commit()
    return d1, d2


def _releitura_pendente(execucao_id: int) -> bool:
    """Há uma releitura de pagamentos começada e não terminada?

    Duas fontes: a marca dos anos (gravada desde o início de cada releitura,
    apagada só quando ela termina) e — para a releitura de antes de existir a
    marca, a de 06/10/2026 — uma execução "Reler todos os pagamentos" que não
    terminou bem e depois da qual nenhuma terminou. Na dúvida, relê: custa
    tempo; recalcular com pagamentos faltando custa o painel inteiro errado."""
    from .db import consultar
    from .sync.espelho import CHAVE_ANOS_RELIDOS
    try:
        if consultar("SELECT 1 FROM config WHERE chave = ?", [CHAVE_ANOS_RELIDOS]):
            return True
        return bool(consultar(
            "SELECT 1 FROM execucoes e"
            " WHERE e.tipo = 'pagamentos' AND e.id <> ? AND e.ok IS NOT TRUE"
            "   AND NOT EXISTS (SELECT 1 FROM execucoes o WHERE o.tipo = 'pagamentos'"
            "                     AND o.ok AND o.inicio > e.inicio)"
            " LIMIT 1", [int(execucao_id)]))
    except Exception:  # noqa: BLE001 — banco fora: o recálculo também cairia
        logger.exception("Painel: não consegui saber se há releitura pendente")
        return False


def _ler_apropriacoes(modo: str, anotar, de=None, ate=None, sem_teto=False,
                     retentar=False) -> str:
    """Pergunta ao OMIE as obras dos lançamentos de conta corrente que ainda
    não têm. Devolve o aviso para a tela, ou "" quando correu bem.

    `sem_teto`: lê TODOS os pendentes entre `de` e `ate` — o período escolhido,
    ou o ano relido (dono, 07/10/2026: "são dados apenas deste ano que preciso
    hoje"). Sem ele, no máximo LIMITE_POR_RODADA por atualização."""
    from . import andamento
    from .db import conexao
    from .sync import apropriacao_cc
    from .sync.omie_client import OmieClient
    try:
        with conexao() as conn:
            r = apropriacao_cc.buscar(
                conn, OmieClient.de_ambiente, de, ate,
                limite=None if (sem_teto or modo == "periodo")
                else apropriacao_cc.LIMITE_POR_RODADA,
                progresso=lambda f, t: anotar(andamento.APROPRIACAO_CC,
                                              f"{f} de {t} lançamentos"),
                retentar=retentar)
    except Exception as e:  # noqa: BLE001 — extra, não pode custar o recálculo
        logger.exception("Painel: apropriação dos lançamentos de conta corrente falhou")
        return f"a apropriação dos lançamentos de conta corrente não foi lida ({e})"
    if r["parou"]:
        return f"a apropriação dos lançamentos de conta corrente não foi lida: {r['parou']}"
    if r["falhas"]:
        return (f"{r['falhas']} lançamento(s) de conta corrente ficaram sem a "
                f"apropriação (o OMIE recusou a consulta)")
    return ""


def executar_trabalho(modo: str, execucao_id: int) -> bool:
    """Faz a atualização inteira. Chamado pelo processo separado.

    Recebe a execução já aberta: quem clicou no botão a abriu, para a tela ter
    o que mostrar mesmo antes de o processo separado começar."""
    import time

    from .db import conexao
    from .horario import agora
    from . import andamento
    from .sync import espelho, fato

    inicio = agora()
    ultimo = [0.0]

    etapa_gravada = [""]

    def _anotar(etapa: str, detalhe: str = "") -> None:
        """Vai para o banco de tempos em tempos, não a cada página — mas a
        MUDANÇA de passo vai na hora, senão um passo curto some da história."""
        if (etapa == etapa_gravada[0]
                and time.time() - ultimo[0] < SEGUNDOS_ENTRE_BATIMENTOS):
            return
        ultimo[0] = time.time()
        etapa_gravada[0] = etapa
        _carimbar(execucao_id, etapa, detalhe)

    def _etapa(etapa: str, detalhe: str = "") -> None:
        """Mudança de etapa: vai na hora, sem esperar o intervalo."""
        # o sinal de vida das chamadas ao OMIE repete a ÚLTIMA etapa que a
        # leitura anunciou; sem trocar aqui, a etapa nova aparecia na tela com
        # o texto da anterior (11/11/2026: "obras dos lançamentos" mostrando
        # "2021: página 324 de 378")
        espelho._ultimo_andamento[:] = [etapa, detalhe]
        ultimo[0] = time.time()
        etapa_gravada[0] = etapa
        _carimbar(execucao_id, etapa, detalhe)

    # Falha de uma etapa NÃO essencial fica registrada aqui e é contada no fim.
    falha_parcial = ""
    observacoes_achadas = None
    janela_da_apropriacao = (None, None, False)

    try:
        espelho.definir_progresso(_anotar)
        # ---- etapa 1: trazer do OMIE o que mudou ---------------------
        if modo == "carga_inicial":
            _etapa("baixando a base inteira do OMIE", "começando")
            # A carga devolve o que NAO conseguiu garantir (etapa que
            # terminou com menos titulos do que o OMIE diz existir). Isso
            # tem de chegar a tela: "concluida" com dado faltando e
            # meia-verdade, e ninguem teria como desconfiar.
            queixas = espelho.carga_inicial() or []
            if queixas:
                falha_parcial = "; ".join(queixas)
        elif modo == "observacoes":
            # Só LÊ do OMIE: consulta título por título para trazer a
            # observação, que a listagem não devolve. Nada é escrito lá.
            _etapa("buscando as observações dos títulos a receber")
            n_r = espelho.backfill_observacoes(
                natureza="R", forcar=True,
                progresso=lambda f, t, g: _anotar(
                    "observações dos títulos a receber",
                    f"{f} de {t} — {g} com observação"))
            _etapa("buscando as observações dos títulos a pagar")
            n_p = espelho.backfill_observacoes(
                natureza="P", forcar=True,
                limite=TETO_DE_OBSERVACOES_POR_RODADA,
                progresso=lambda f, t, g: _anotar(
                    "observações dos títulos a pagar",
                    f"{f} de {t} — {g} com observação"))
            observacoes_achadas = (n_r or 0) + (n_p or 0)
        elif modo == "obras_cc":
            # 10/11/2026: um lançamento de 2020 "(não apropriado)" no painel e
            # apropriado no OMIE. As atualizações comuns perguntam no máximo
            # 600 por vez, do mais recente para trás, e deixam de perguntar
            # quem falhou 3 vezes: os anos antigos podiam nunca chegar. Este
            # pergunta TODOS, de todos os anos. Retomar é seguro: o que já foi
            # respondido fica guardado e não é perguntado de novo.
            _etapa(andamento.APROPRIACAO_CC)
            aviso = _ler_apropriacoes(modo, _anotar, sem_teto=True, retentar=True)
            if aviso:
                falha_parcial = aviso
        elif modo == "titulos":
            # Todos os títulos, de novo (09/10/2026): a categoria dividida e
            # tudo do título só chegam relendo-o. Retoma de onde parou.
            _etapa(andamento.TITULOS_TODOS)
            espelho.reler_titulos()
            _etapa(andamento.PLANILHA)
            try:
                espelho.atualizar_projetos()
            except Exception as e:  # noqa: BLE001
                falha_parcial = f"a planilha de projetos não foi lida ({e})"
                logger.exception("Painel: %s — sigo para o recálculo", falha_parcial)
        elif modo == "receitas":
            # Só o que muda a receita (14/12/2026): os títulos a receber e os
            # recebimentos do último mês. Nada de pagar, cadastro ou planilha.
            _etapa(andamento.TITULOS_A_RECEBER)
            espelho.sync_so_receitas()
        elif modo == "periodo":
            # Um dia ou um mês: o que mudou nos títulos (rápido) e os
            # pagamentos SÓ do período escolhido (dono, 07/10/2026).
            _etapa(andamento.TITULOS_A_PAGAR)
            espelho.sync_incremental(revisar_dias=0)
            de, ate = _periodo_escolhido()
            _etapa(andamento.PERIODO, f"{de:%d/%m/%Y} a {ate:%d/%m/%Y}")
            espelho.reler_periodo(de, ate)
        elif modo in ("rapida", "completa", "pagamentos"):
            _etapa(andamento.TITULOS_A_PAGAR)
            # A completa rele seis meses de pagamentos; a do dia, um mes.
            # E o que pega baixa lancada com data antiga e estorno refeito
            # em outra conta (ver DIAS_REVISADOS_NA_ATUALIZACAO). "Reler
            # todos os pagamentos" vai desde o comeco da base: e o caso da
            # baixa de mais de seis meses (dono, 06/10/2026).
            espelho.sync_incremental(
                revisar_dias=(espelho.DIAS_REVISADOS_NA_COMPLETA
                              if modo == "completa"
                              else espelho.DIAS_REVISADOS_NA_ATUALIZACAO))
            if modo == "pagamentos":
                # Ano a ano, cada um gravado ao terminar: um corte no meio não
                # manda de volta à página 1 (dono, 06/10/2026).
                _etapa(andamento.PAGAMENTOS_ANTIGOS)
                relidos = espelho.reler_pagamentos_por_ano()
                # o ano (ou os dois) relido tem as obras de TODOS os seus
                # lançamentos de conta lidas nesta mesma rodada, sem teto
                if 0 < len(relidos["relidos"]) <= 2:
                    import datetime as _dt
                    janela_da_apropriacao = (_dt.date(min(relidos["relidos"]), 1, 1),
                                             _dt.date(max(relidos["relidos"]), 12, 31), True)
                if relidos["pulados"]:
                    logger.info("Painel: releitura pulou %s (já feitos antes).",
                                relidos["pulados"])
            # O de-para obra -> projeto vem da planilha "C. Diários" e
            # até 23/09/2026 só era lido na primeira carga. Obra nova
            # ficava "(sem projeto)" — e, com o acesso por projeto, fora
            # do acesso de quem tem o projeto. Agora é lido todo dia.
            # Se a planilha falhar, a atualização segue: é um de-para,
            # não a base.
            _etapa(andamento.PLANILHA)
            try:
                espelho.atualizar_projetos()
            except Exception as e:  # noqa: BLE001
                falha_parcial = f"a planilha de projetos não foi lida ({e})"
                logger.exception("Painel: %s — sigo para o recálculo",
                                 falha_parcial)
            if modo == "completa":
                # A varredura de exclusões lê TODOS os ids do OMIE para
                # descobrir o que foi apagado lá e continua aqui. É a parte
                # lenta; por isso não entra na atualização do dia.
                #
                # SE ELA FALHAR, A ATUALIZAÇÃO SEGUE. Em 20/09/2026 um erro
                # bobo no fim dela (apagar um arquivo temporário cujo
                # caminho vinha vazio) derrubou a carga inteira — e, pior,
                # impediu a etapa seguinte, que é a que refaz os números das
                # telas. A base atualizou e as telas continuaram mostrando
                # número velho, sem ninguém perceber.
                #
                # Achar título apagado é um extra semanal; refazer os
                # números é o que faz a tela valer. O extra nunca mais
                # custa o essencial.
                _etapa(andamento.EXCLUIDOS)
                try:
                    espelho.reconcile()
                except Exception as e:  # noqa: BLE001
                    # soma-se ao que ja falhou (a planilha, por exemplo):
                    # uma falha nao pode esconder a outra na mensagem
                    falha_parcial = ((falha_parcial + "; ") if falha_parcial else "") + (
                        f"a varredura de títulos excluídos falhou ({e})")
                    logger.exception("Painel: %s — sigo para o recálculo",
                                     falha_parcial)

        # ---- a apropriação dos lançamentos de conta corrente (07/10/2026) ----
        # O movimento financeiro do OMIE não a traz; vem de uma consulta por
        # lançamento. Falhar aqui não derruba nada: o lançamento entra no
        # painel como "(não apropriado)" e a tela diz o que faltou.
        if modo in ("rapida", "completa", "pagamentos", "periodo"):
            _etapa(andamento.APROPRIACAO_CC)
            aviso = _ler_apropriacoes(
                modo, _anotar,
                *(_periodo_escolhido() + (True,) if modo == "periodo"
                  else janela_da_apropriacao))
            if aviso:
                falha_parcial = ((falha_parcial + "; ") if falha_parcial else "") + aviso

        # ---- a trava da releitura incompleta (06/10/2026) ------------------
        # Uma releitura de pagamentos cortada no meio deixou anos SEM
        # pagamento no espelho. Refazer os números assim mostraria títulos
        # pagos como em aberto — o painel inteiro errado, com cara de certo.
        # Então NENHUMA atualização recalcula antes de terminar a releitura.
        if modo not in ("carga_inicial", "observacoes") and _releitura_pendente(execucao_id):
            _etapa(andamento.PAGAMENTOS_ANTIGOS, "terminando a releitura que ficou pela metade")
            espelho.reler_pagamentos_por_ano()

        # ---- etapa 2: refazer os números que as telas leem ---------------
        # O relator continua ligado aqui: o recálculo também dá sinal de vida.
        _etapa(andamento.RECALCULO, "só as receitas" if modo == "receitas" else "")
        try:
            with conexao() as conn:
                n_fato, n_receb = (fato.reconstruir_so_receitas(conn) if modo == "receitas"
                                   else fato.reconstruir(conn))
        finally:
            espelho.definir_progresso(None)

        duracao = (agora() - inicio).total_seconds()
        mensagem = (f"{n_fato:,} linhas {'de receita' if modo == 'receitas' else 'de lançamento'}"
                    f" e {n_receb:,} recebimentos em {duracao/60:.1f} min.").replace(",", ".")
        # Falha parcial não pode sumir: a tela tem de dizer o que NÃO foi feito,
        # senão "concluída" vira meia-verdade.
        if observacoes_achadas is not None:
            mensagem = (f"{observacoes_achadas:,} observações trazidas do OMIE. "
                        .replace(",", ".") + mensagem)
        if falha_parcial:
            mensagem += f" ATENÇÃO: {falha_parcial}."
        logger.info("Painel: atualização %s concluída — %s", modo, mensagem)
        with conexao() as conn:
            _fechar_execucao(conn, execucao_id, True, mensagem, n_fato)
        return True

    except Exception as e:  # noqa: BLE001 — a falha tem de aparecer na tela
        logger.exception("Painel: falha na atualização %s", modo)
        try:
            with conexao() as conn:
                _fechar_execucao(conn, execucao_id, False, str(e), None)
        except Exception:
            logger.exception("Painel: não consegui registrar a falha no banco")
        return False


# ---------------------------------------------------------------------------
# O disparo
# ---------------------------------------------------------------------------
def _iniciar_processo(modo: str, execucao_id: int) -> None:
    """Inicia o processo separado, DESTACADO do worker do gunicorn.

    "Destacado" é o ponto: sem isto o processo morre junto quando o gunicorn
    recicla o worker — que é exatamente o que estava matando a carga."""
    comando = [sys.executable, "-m", "app.apps.painel.executar_sync",
               modo, str(execucao_id)]
    raiz = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))

    extras: dict = {}
    if os.name == "posix":
        # sessão própria: o sinal que o gunicorn manda ao worker não o alcança
        extras["start_new_session"] = True
    else:
        extras["creationflags"] = (getattr(subprocess, "DETACHED_PROCESS", 0)
                                   | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))

    subprocess.Popen(comando, cwd=raiz, stdin=subprocess.DEVNULL,
                     stdout=None, stderr=None, close_fds=True, **extras)
    logger.info("Painel: atualização '%s' iniciada em processo separado "
                "(execução %d).", modo, execucao_id)


def retomar_se_interrompida() -> dict | None:
    """Recomeça sozinha a atualização que morreu no meio.

    06/10/2026, o dono, diante de "a atualização anterior foi interrompida":
    *"não tem como ficar em looping até finalizar?"*. Tem — com teto. A
    execução sem sinal de vida há mais de 10 minutos é disparada de novo, com
    o mesmo modo, marcada como "retomada". Depois de RETOMADAS_SEGUIDAS
    retomadas seguidas que também morreram, para: aí o problema é a própria
    atualização, e repetir derrubaria o serviço em ciclo.

    Seguro porque toda atualização apaga e regrava NA MESMA TRANSAÇÃO: a que
    morreu não deixou nada pela metade. E só age em quem parou de dar sinal —
    desde 06/10/2026 a leitura do OMIE e o recálculo dão sinal a cada página."""
    from .consultas import execucao_em_andamento
    from .db import consultar

    registro = execucao_em_andamento()
    if not registro or registro["viva"] or registro["tipo"] not in MODOS:
        return None
    tipo = registro["tipo"]
    seguidas = 0
    for (disparo,) in consultar(
            "SELECT disparo FROM execucoes WHERE tipo = ? "
            " ORDER BY inicio DESC LIMIT ?", [tipo, RETOMADAS_SEGUIDAS + 1]):
        if disparo != "retomada":
            break
        seguidas += 1
    if seguidas >= RETOMADAS_SEGUIDAS:
        logger.warning("Painel: '%s' parou de novo depois de %d retomadas — "
                       "não retomo mais; precisa de alguém olhar.", tipo, seguidas)
        return {"ok": False, "erro": "retomadas esgotadas"}
    logger.warning("Painel: '%s' parou de dar sinal há %.1f min — retomando "
                   "sozinho (%dª retomada).", tipo, registro["silencio_minutos"],
                   seguidas + 1)
    return disparar(tipo, disparo="retomada")


def vigiar_para_sempre(intervalo: int = SEGUNDOS_ENTRE_VIGIAS) -> None:
    """O laço do vigia, numa thread do serviço web. Nunca derruba nada."""
    import time
    while True:
        time.sleep(intervalo)
        try:
            retomar_se_interrompida()
        except Exception:  # noqa: BLE001 — banco fora, migração pendente…
            logger.exception("Painel: o vigia das atualizações falhou (sigo vigiando)")


def disparar(modo: str, disparo: str = "manual", anos=None, periodo=None) -> dict:
    """Começa a atualização. Devolve o que dizer a quem pediu.

    `anos`: só para "pagamentos" — os anos a reler (vazio = todos).
    `periodo`: só para "periodo" — {"de": "AAAA-MM-DD", "ate": "AAAA-MM-DD"}.
    A retomada usa o período já gravado."""
    if modo not in MODOS:
        return {"ok": False, "erro": f"Modo desconhecido: {modo}"}
    aviso_dos_anos = ""

    from .db import conexao

    # A trava é o banco, não a memória: quem faz o trabalho é outro processo,
    # e memória não se compartilha entre processos.
    atual = estado()
    if atual["rodando"]:
        etapa = (atual["detalhe"] or {}).get("etapa", "começando")
        return {"ok": False,
                "erro": f"Já existe uma atualização em andamento ({etapa}). "
                        "Espere ela terminar."}

    if modo == "periodo" and disparo != "retomada":
        try:
            d1, d2 = guardar_periodo((periodo or {}).get("de", ""),
                                     (periodo or {}).get("ate", ""))
        except ValueError as e:
            return {"ok": False, "erro": str(e)}
        aviso_dos_anos = f" Período: {d1:%d/%m/%Y} a {d2:%d/%m/%Y}."
    if modo == "pagamentos" and disparo == "manual":
        from .sync import espelho
        preparo = espelho.preparar_releitura(anos)
        lista = ", ".join(str(a) for a in preparo["anos"])
        aviso_dos_anos = (
            f" Havia uma releitura pela metade: ela é terminada primeiro (faltam {lista})."
            if preparo["aberta_antes"] else f" Anos: {lista}.")

    with conexao() as conn:
        execucao_id = _abrir_execucao(conn, modo, disparo)

    try:
        _iniciar_processo(modo, execucao_id)
    except Exception as e:  # noqa: BLE001
        logger.exception("Painel: não consegui iniciar o processo da atualização")
        with conexao() as conn:
            _fechar_execucao(conn, execucao_id, False,
                             f"Não consegui iniciar a atualização: {e}", None)
        return {"ok": False, "erro": f"Não consegui iniciar a atualização: {e}"}

    return {"ok": True, "modo": modo, "descricao": MODOS[modo] + aviso_dos_anos,
            "execucao": execucao_id}
