# -*- coding: utf-8 -*-
"""
A ponte entre a planilha SPsBD e o Postgres.

TRÊS TRABALHOS, todos rodando no processo separado (ver `executar_sync.py`):

  1. CARGA INICIAL   — traz as 59 mil SPs pela primeira vez. Em blocos, e
                       retomável: se o serviço reiniciar no meio, recomeça do
                       bloco seguinte, não do zero.
  2. SINCRONIZAÇÃO   — o dia a dia. Lê só as colunas A (ID) e V (carimbo),
                       descobre quem mudou desde a última vez e busca apenas
                       essas linhas. É o que faz a atualização custar segundos
                       em vez de minutos.
  3. FILA            — devolve para a planilha o que foi alterado nas telas.

MEMÓRIA. Nunca se abre a planilha inteira de uma vez. `get_all_values()` numa
aba de 59 mil linhas por 38 colunas devolve mais de dois milhões de textos —
mais de 100 MB numa instância de 2 GB dividida com 15 módulos. Por isso a carga
lê BLOCOS e grava cada um antes de pedir o próximo: o pico fica em poucos MB,
não importa o tamanho da base.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import re

from . import colunas, formatos
from .credenciais import cliente, com_retry

logger = logging.getLogger("analisesps.sincronizacao")

PLANILHA_SPS = os.getenv(
    "ANALISESPS_SHEET_SPS", "1lrP1HOvwqyXiVdP2kuTgG7sJjl2QXl0WT4lwkd392DA")
ABA_SPS = "SPsBD"

# Planilha de apoio: SP -> documentação fiscal.
PLANILHA_FISCAL = os.getenv(
    "ANALISESPS_SHEET_FISCAL", "1xMu76lEiiJFlCgNNXldraW2enIuHdZL0D5QTuhZAc0w")
ABA_FISCAL = "Lançamentos"

# Relatório do FSist: as notas emitidas CONTRA os CNPJs da BWS. Mesma planilha
# da aba Lançamentos — é para lá que o script do dono já despeja o relatório.
ABA_NOTAS = "Relatório FSIST"


def _normalizar_cabecalho(cabecalho) -> list:
    """O cabeçalho pronto para comparar: sem espaço sobrando, sem caixa."""
    return [" ".join(str(c).split()).strip().lower() for c in cabecalho]


def achar_coluna(cabecalho_normalizado, aceitos):
    """A posição da primeira coluna aceita que existir, ou None.

    ACEITA MAIS DE UM NOME de propósito, e essa peça já se perdeu uma vez: o
    Streamlit procurava "Código Primário" e, se não achasse, "Obra"; a
    conversão ficou só com a segunda — justamente a que a planilha NÃO tem, e
    a lista do rateio nunca carregou desde a estreia (10/09/2026).

    Procurar PELO NOME, e não pela posição, é também o único acerto do script
    que roda na planilha do dono hoje que valia a pena copiar inteiro: uma
    coluna que muda de lugar no relatório deixa de quebrar a importação."""
    for nome in aceitos:
        arrumado = " ".join(str(nome).split()).strip().lower()
        if arrumado in cabecalho_normalizado:
            return cabecalho_normalizado.index(arrumado)
    return None


# Os nomes que a coluna do centro de custo e a da conta podem ter na aba
# "C. Diários". O primeiro de cada lista é o que a planilha usa hoje.
COLUNAS_CODIGO_DIARIOS = ["Centro de Custo", "Código Primário", "Obra"]
# "Conta de Pagamento" é o nome que a aba do "Registro de SPs" usa — confirmado
# pelas fórmulas exportadas em 26/09/2026. Os outros ficam por segurança.
COLUNAS_CONTA_DIARIOS = ["Conta de Pagamento", "Conta", "Conta Corrente",
                         "Conta Pagamento"]


# A conta dentro do texto da "Conta de Pagamento".
#
# ⚠️ A COLUNA NÃO GUARDA A CONTA, GUARDA UM TEXTO COM A CONTA DENTRO. Descoberto
# em 26/09/2026, lendo as fórmulas que o dono exportou: a coluna vem por
# IMPORTRANGE da coluna AH da aba "C. Diários" da planilha "Bases de Dados
# Pipefy", e aquele campo é um texto do Pipefy com a conta entre barras verticais:
#
#     BRADESCO ... | 0007011-4 | ...
#
# A planilha da folha extrai com este mesmo padrão (`REGEXEXTRACT` na coluna G da
# aba C. Diários), e a aba SPsBD faz igual na coluna U. Ou seja: o zero à esquerda
# sai, e o que vale é `7011-4`.
#
# Guardar o texto cru — que é o que estava sendo guardado — faz a conta não casar
# com nada: nem com a conta da conciliação, nem com o que o OMIE conhece.
CONTA_NO_TEXTO = re.compile(r"\|\s*0*(\d+-[0-9A-Za-z])\s*\|")


def conta_do_texto(bruto) -> str:
    """A conta de pagamento de dentro do texto. "" quando não há.

    Aceita também o texto já limpo (`7011-4`), porque a coluna pode ser arrumada
    na planilha um dia e aí a carga não pode parar de funcionar."""
    texto = " ".join(str(bruto or "").split())
    if not texto:
        return ""
    achado = CONTA_NO_TEXTO.search(texto)
    if achado:
        return achado.group(1)
    # Já vem limpo? Aceita. Qualquer outra coisa não é conta.
    limpo = re.fullmatch(r"0*(\d+-[0-9A-Za-z])", texto)
    return limpo.group(1) if limpo else ""


def _contas_da_aba(valores) -> tuple[list, str | None]:
    """O de/para centro de custo → conta de pagamento, da aba "C. Diários".

    ⚠️ CORREÇÃO DE UM ALARME FALSO MEU — 26/09/2026, e fica escrito porque eu
    cheguei a dizer ao dono que a carga lia a coluna errada. **Não lia.**

    Eu tinha lido o cabeçalho de uma CÓPIA da planilha da folha, onde a segunda
    coluna é o ID do Pipefy, e concluí que a nossa carga (que lia `v[0]` e `v[1]`)
    pegava o ID em vez da conta. Mas a aba que a nossa carga lê é a do "Registro
    de SPs", e ela tem quatro colunas só:

        A Código Primário | B Conta de Pagamento | C Projeto | D Código Omie

    Ou seja, a posição estava certa. Procurar pelo NOME continua sendo melhor
    (coluna que muda de lugar deixa de quebrar a carga, e coluna que falta volta
    com o motivo escrito), mas não conserta defeito nenhum — e dizer que consertava
    era errado.

    ⚠️ O DEFEITO DE VERDADE É OUTRO, E ESTAVA NA MESMA COLUNA: ela não guarda a
    conta, guarda um TEXTO com a conta dentro (ver `conta_do_texto`). A tabela
    `analisesps.contas_diarios` vinha guardando o texto cru, que não casa com
    nada — nem com a conta da conciliação, nem com o que o OMIE conhece. Isso sim
    ia aparecer no primeiro uso, que seria a folha de pagamento."""
    if not valores:
        return [], 'a aba "C. Diários" está vazia.'
    cabecalho = [str(x).strip() for x in valores[0]]
    normalizado = _normalizar_cabecalho(cabecalho)
    i_codigo = achar_coluna(normalizado, COLUNAS_CODIGO_DIARIOS)
    i_conta = achar_coluna(normalizado, COLUNAS_CONTA_DIARIOS)
    if i_codigo is None or i_conta is None:
        faltando = ([COLUNAS_CODIGO_DIARIOS] if i_codigo is None else []) + \
                   ([COLUNAS_CONTA_DIARIOS] if i_conta is None else [])
        quais = "; ".join(" ou ".join(f'"{n}"' for n in g) for g in faltando)
        return [], (f'a aba "C. Diários" não tem a(s) coluna(s) {quais}. '
                    f'O cabeçalho dela é: {", ".join(cabecalho) or "(vazio)"}.')

    # ⚠️ A CONTA PODE VIR VAZIA, e isso é estado legítimo: obra nova cadastrada
    # antes de alguém dizer de qual conta ela paga. Guardar vazio é melhor que
    # pular a linha — pular faria a obra desaparecer do de/para, e aí o erro
    # viraria "obra não existe" em vez de "obra sem conta", que é o problema de
    # verdade e o que a tela precisa dizer.
    saida = []
    for linha in valores[1:]:
        codigo = str(linha[i_codigo]).strip() if i_codigo < len(linha) else ""
        bruto = str(linha[i_conta]).strip() if i_conta < len(linha) else ""
        if codigo:
            saida.append((codigo, conta_do_texto(bruto)))
    if not saida:
        return [], ('a aba "C. Diários" tem as colunas certas, mas nenhuma '
                    "linha com centro de custo preenchido.")
    return saida, None


# Quantas linhas por ida à planilha na carga inicial.
#
# Cinco mil é o meio-termo medido: blocos menores multiplicam as idas ao Google
# (e a chance de esbarrar na cota); maiores voltam a inchar a memória, que é
# justamente o que se quer evitar. Cada bloco custa poucos MB e é gravado antes
# do próximo ser pedido.
LINHAS_POR_BLOCO = 5000

# Quantas linhas mudadas se pedem por vez na sincronização do dia.
FAIXAS_POR_LOTE = 200


# ⚠️ AS LINHAS MUDADAS SÃO PEDIDAS EM FAIXAS CONTÍNUAS (11/11/2026). O dono, preso
# atrás da sincronização: *"trazendo as SPs alteradas — 28200 de 52350, desde
# 08:04 (…) ela trava toda a operação. Já tem 24 minutos. Não tem sentido."* Quando
# quase a planilha inteira muda de carimbo (um script que reescreve tudo), o delta
# pedia UMA FAIXA POR LINHA, 200 por vez: ~20 linhas por segundo, quase uma hora
# segurando a pista das SPs (e a fila de envio para a planilha atrás dela). Agora
# linhas vizinhas viram uma faixa só ("A2:AK5001"), com o mesmo teto de linhas por
# ida da carga inicial — o caso de tudo mudado custa o mesmo que uma carga.
def faixas_continuas(numeros, teto: int = LINHAS_POR_BLOCO) -> list:
    """PURA. `[(primeira, última)]` das linhas, juntando as vizinhas; nenhuma faixa
    passa de `teto` linhas."""
    faixas: list = []
    for n in sorted(set(int(x) for x in numeros or [])):
        if faixas and n == faixas[-1][1] + 1 and n - faixas[-1][0] < teto:
            faixas[-1][1] = n
        else:
            faixas.append([n, n])
    return [tuple(f) for f in faixas]


def lotes_de_faixas(faixas: list, max_faixas: int = FAIXAS_POR_LOTE,
                    max_linhas: int = LINHAS_POR_BLOCO) -> list:
    """PURA. As faixas agrupadas por ida ao Google: até `max_faixas` faixas e
    `max_linhas` linhas por pedido."""
    lotes, atual, linhas = [], [], 0
    for a, b in faixas:
        tamanho = b - a + 1
        if atual and (len(atual) >= max_faixas or linhas + tamanho > max_linhas):
            lotes.append(atual)
            atual, linhas = [], 0
        atual.append((a, b))
        linhas += tamanho
    if atual:
        lotes.append(atual)
    return lotes


def _aba(planilha_id: str, nome: str):
    return com_retry(lambda: cliente().open_by_key(planilha_id).worksheet(nome))


def _abas_existentes(planilha_id: str) -> list[str]:
    """Os nomes das abas que a planilha REALMENTE tem.

    Serve para o recado: dizer "não achei a aba 'C. Diários'" sem dizer quais
    existem obriga a pessoa a adivinhar. Se nem isso der para descobrir,
    devolve lista vazia — o recado fica mais pobre, não vira erro."""
    try:
        return [a.title for a in com_retry(
            lambda: cliente().open_by_key(planilha_id).worksheets())]
    except Exception:  # noqa: BLE001 — é enfeite do recado, não a resposta
        return []


def _explicar_aba(planilha_id: str, nome: str, erro: Exception) -> str:
    """Por que não deu para ler esta aba, em português e com o que ajuda."""
    existentes = _abas_existentes(planilha_id)
    if existentes and nome not in existentes:
        return (f'a aba "{nome}" não existe nesta planilha. '
                f'As que existem são: {", ".join(existentes)}.')
    return f'não deu para ler a aba "{nome}": {erro}'.strip()


def _aba_sps():
    return _aba(PLANILHA_SPS, ABA_SPS)


# ---------------------------------------------------------------------------
# Gravação no banco
# ---------------------------------------------------------------------------
def _valores_da_linha(registro: dict) -> tuple:
    """Monta a tupla na ordem das colunas, já com as derivadas convertidas."""
    valores = [registro.get(c, "") for c in colunas.CHAVES]
    valores.append(formatos.para_numero(registro.get("valor")))
    for origem in ("solicitacao", "vencimento", "data_pagamento", "dt_autorizacao"):
        valores.append(formatos.para_data(registro.get(origem)))
    return tuple(valores)


def _sql_upsert() -> str:
    """INSERT que vira UPDATE quando a SP já existe.

    `ON CONFLICT` em vez de "apaga tudo e insere de novo": a tabela nunca fica
    vazia no meio do caminho, então uma carga interrompida deixa a base velha
    íntegra em vez de deixar buraco."""
    campos = list(colunas.CHAVES) + [
        "valor_num", "solicitacao_d", "vencimento_d",
        "data_pagamento_d", "dt_autorizacao_d"]
    marcadores = ", ".join(["?"] * len(campos))
    nomes = ", ".join(f'"{c}"' for c in campos)
    atualiza = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in campos if c != "id")
    # ⚑ SÓ REGRAVA O QUE MUDOU (15/12/2026). O "Top Queries" do banco de produção
    # mostrou este INSERT como o maior consumo de escrita da base: 285.787 chamadas,
    # 42 min, 9 ms cada. Sem a condição, toda SP relida da planilha era REESCRITA
    # inteira (texto da IA e todos os índices), mesmo idêntica — e cada reescrita
    # deixa uma linha morta para o faxineiro do Postgres. Medido: regravar 5 mil SPs
    # iguais = 5 mil reescritas e 5 mil linhas mortas; com a condição, zero. É o mesmo
    # `IS DISTINCT FROM` que `sincronizar_apoios` ganhou em 10/09/2026. O resultado
    # final é idêntico; o `atualizado_em` só anda quando a SP muda de verdade (nada o lê).
    tem = [c for c in campos if c != "id"]
    mudou = (f"({', '.join(f'sps.{chr(34)}{c}{chr(34)}' for c in tem)}) IS DISTINCT FROM "
             f"({', '.join(f'EXCLUDED.{chr(34)}{c}{chr(34)}' for c in tem)})")
    return (f"INSERT INTO analisesps.sps ({nomes}) VALUES ({marcadores}) "
            f"ON CONFLICT (id) DO UPDATE SET {atualiza}, atualizado_em = now() "
            f"WHERE {mudou}")


def gravar_registros(conn, registros: list[dict]) -> int:
    """Grava um bloco. Devolve quantas linhas entraram."""
    registros = [r for r in registros if str(r.get("id", "")).strip()]
    if not registros:
        return 0
    # A DESCRIÇÃO QUE CHEGOU EM BASE64 (07/12/2026) entra já traduzida — e assim aparece
    # certa em toda tela, relatório e PDF. Ver `formatos.texto_de_base64`.
    for r in registros:
        if r.get("descricao"):
            r["descricao"] = formatos.texto_de_base64(r["descricao"])
    conn.executemany(_sql_upsert(), [_valores_da_linha(r) for r in registros])
    conn.commit()
    return len(registros)


def _meta_ler(conn, chave: str, padrao: str = "") -> str:
    cur = conn.execute("SELECT valor FROM analisesps.meta WHERE chave = ?", (chave,))
    linha = cur.fetchone()
    cur.close()
    return (linha[0] if linha and linha[0] is not None else padrao)


def _meta_gravar(conn, chave: str, valor: str) -> None:
    conn.execute(
        "INSERT INTO analisesps.meta (chave, valor) VALUES (?, ?) "
        "ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor",
        (chave, str(valor)))
    conn.commit()


def _anotar_a_base_em_dia(conn) -> None:
    """Anota a hora e QUANTAS SPs ficaram na base, no fim de uma carga ou de
    uma sincronização.

    A contagem fica guardada porque `count(*)` percorre a tabela inteira, e a
    tela pergunta "quantas SPs há na base" em TODA visita. Contando aqui, no
    processo separado onde um segundo a mais não incomoda ninguém, nenhuma
    tela precisa contar. Ver `consultas.base_carregada`, onde está o porquê
    inteiro.

    A HORA também é gravada pela carga inicial, e não só pela sincronização do
    dia. Uma carga acabada de rodar É a base em dia: sem isto, a tela dizia
    "base de —" até a primeira sincronização passar, e o relógio do alto — que
    é como se sabe de quando é o dado — ficava mudo justamente no dia da
    estreia."""
    from .horario import agora
    quando = agora().isoformat()
    _meta_gravar(conn, "ultima_sincronizacao", quando)
    try:
        cur = conn.execute("SELECT count(*) FROM analisesps.sps")
        linha = cur.fetchone()
        cur.close()
        _meta_gravar(conn, "quantidade", str(linha[0] if linha else 0))
        _meta_gravar(conn, "quantidade_em", quando)
    except Exception:  # noqa: BLE001 — sem a contagem a tela conta sozinha
        logger.exception("Análise de SPs: falhou contar a base no fim da carga")


def _maior_carimbo(registros: list[dict]) -> str:
    marcas = [str(r.get(colunas.CHAVE_CARIMBO) or "") for r in registros]
    marcas = [m for m in marcas if m]
    return max(marcas) if marcas else ""


# ---------------------------------------------------------------------------
# 1. Carga inicial — em blocos, retomável
# ---------------------------------------------------------------------------
def carga_inicial(anotar=None, retomar_de: int = 0) -> int:
    """Traz a planilha inteira, um bloco de cada vez.

    `retomar_de` é a primeira linha ainda não carregada. Quem chama guarda esse
    número no banco a cada bloco, então uma carga interrompida na linha 40 mil
    recomeça na 40 mil — não na primeira.
    """
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)
    aba = _aba_sps()
    total_linhas = com_retry(lambda: aba.row_count)
    logger.info("Análise de SPs: carga inicial — a aba tem %d linhas.", total_linhas)

    primeira = max(retomar_de or colunas.PRIMEIRA_LINHA_DADOS,
                   colunas.PRIMEIRA_LINHA_DADOS)
    gravadas = 0
    maior_carimbo = ""

    with conexao() as conn:
        maior_carimbo = _meta_ler(conn, "ultimo_carimbo", "")

    linha = primeira
    while linha <= total_linhas:
        fim = min(linha + LINHAS_POR_BLOCO - 1, total_linhas)
        faixa = f"A{linha}:{colunas.ULTIMA_LETRA}{fim}"
        bruto = com_retry(lambda f=faixa: aba.get(f))

        registros = [colunas.linha_para_dicionario(v)
                     for v in bruto if v and str(v[0]).strip()]
        if registros:
            with conexao() as conn:
                gravadas += gravar_registros(conn, registros)
                carimbo = _maior_carimbo(registros)
                if carimbo > maior_carimbo:
                    maior_carimbo = carimbo
                    # Um segundo atrás, pelo mesmo motivo do delta: a planilha
                    # pode estar sendo escrita enquanto a carga lê, e o que
                    # empatar no segundo da borda seria perdido.
                    _meta_gravar(conn, "ultimo_carimbo",
                                 _marca_dagua(maior_carimbo))
                # A retomada aponta para a PRÓXIMA linha ainda não lida.
                _meta_gravar(conn, "carga_ate_linha", str(fim + 1))

        anotar("trazendo as SPs da planilha",
               f"{gravadas} de aproximadamente {total_linhas - 1}")
        # `bruto` e `registros` saem de escopo aqui: o bloco seguinte não soma
        # memória com este. É o que mantém o pico em poucos MB.
        linha = fim + 1

    with conexao() as conn:
        _meta_gravar(conn, "carga_ate_linha", "")      # terminou: nada a retomar
        _anotar_a_base_em_dia(conn)
    logger.info("Análise de SPs: carga inicial concluída — %d SPs.", gravadas)
    return gravadas


# ---------------------------------------------------------------------------
# 2. Sincronização do dia — só o que mudou
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# AS COLUNAS QUE SÃO CONFERIDAS UMA A UMA, ALÉM DO CARIMBO
#
# POR QUE ISTO EXISTE, e custou uma SP errada na tela do dono em 11/09/2026:
# ele viu a SP 1443253428 como "Pagar" no lote enquanto a planilha já dizia
# "Pago", e a base estava recém-sincronizada.
#
# A causa é o carimbo. Ele é escrito pelo gatilho `onEdit` da planilha, e esse
# gatilho **não dispara quando quem escreve é um script** — e quem alimenta a
# SPsBD são scripts, como o dono confirmou em 11/09. Resultado: a célula muda,
# o carimbo não, e a sincronização do dia nunca reexamina aquela linha.
# Conferido na planilha de verdade: entre as primeiras 63 linhas visíveis, 5
# estão com o carimbo VAZIO.
#
# Linha com carimbo vazio nunca era relida. Nunca mesmo — não era atraso, era
# permanente, até alguém editar a célula na mão.
#
# A CONFERÊNCIA custa uma leitura de coluna a mais por sincronização. É barato
# perto do estrago: status errado na tela de pagamentos faz pagar de novo o que
# já foi pago. Cada coluna acrescentada aqui é mais uma leitura — por isso a
# lista tem só o que decide dinheiro, e não a planilha inteira.
# ⚠️ 01/12/2026 — VENCIMENTO, CONTA, FORMA E VALOR ENTRARAM. O dono, filtrando os
# boletos a pagar de uma conta: *"surgiram 2 registros que venceram (…) e já estavam
# lançados (…) de vez em quando não aparece o boleto que era para aparecer"*. É o mesmo
# buraco de 11/09, nas colunas que o filtro do dia usa: o Make/script muda o vencimento,
# a conta ou a forma, o `onEdit` não carimba, e a base fica com o valor velho até outra
# coisa mexer na linha. As colunas são lidas num pedido só (`_ler_colunas`).
COLUNAS_CONFERIDAS = ["status_pgt", "vencimento", "conta", "forma_pagamento", "valor"]


def _ler_colunas(aba, chaves: list) -> dict:
    """Várias colunas inteiras da aba num pedido só ao Google (01/12/2026; antes era um
    pedido por coluna). Devolve `{chave: [valores da coluna, desde a linha 1]}`, como
    o `col_values` — o Google corta as células vazias do fim, e quem lê já trata a
    coluna curta."""
    faixas = [f"{colunas.COLS[c].letra}:{colunas.COLS[c].letra}" for c in chaves]
    blocos = com_retry(lambda: aba.batch_get(faixas, major_dimension="COLUMNS"))
    saida = {}
    for chave, bloco in zip(chaves, blocos):
        coluna = bloco[0] if bloco else []
        saida[chave] = [str(v) if v is not None else "" for v in coluna]
    return saida

# O carimbo se repete: um script que grava 800 linhas de uma vez carimba todas
# com O MESMO SEGUNDO (visto na planilha: 58 linhas com "2026-09-04 16:05:23").
# Se a varredura pegar metade dessas linhas, a marca d'água sobe para aquele
# segundo e a outra metade — carimbada igual — nunca mais satisfaz "maior que".
# Some para sempre.
#
# Por isso a marca d'água fica UM SEGUNDO ATRÁS do maior carimbo visto: o
# segundo da borda é reexaminado na rodada seguinte. Custa reler um punhado de
# linhas; evita perder as que empataram.
def _marca_dagua(maior_carimbo: str) -> str:
    """O carimbo guardado, um segundo atrás do maior visto. Ver acima."""
    try:
        quando = dt.datetime.strptime(maior_carimbo[:19], "%Y-%m-%d %H:%M:%S")
    except (ValueError, TypeError):
        # Formato diferente do esperado: guarda como veio. Recuar às cegas
        # numa string que não é data faria a marca d'água virar lixo.
        return maior_carimbo
    return (quando - dt.timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")


def _na_borda(marca: str, ultimo: str) -> bool:
    """O carimbo está no segundo da borda da marca d'água (a marca é guardada UM
    segundo atrás do maior visto — `_marca_dagua`)? Só vale quando os dois são datas
    no formato da planilha; senão, False."""
    try:
        m = dt.datetime.strptime(str(marca)[:19], "%Y-%m-%d %H:%M:%S")
        u = dt.datetime.strptime(str(ultimo)[:19], "%Y-%m-%d %H:%M:%S")
    except (ValueError, TypeError):
        return False
    return dt.timedelta(0) < m - u <= dt.timedelta(seconds=1)


def sincronizar_delta(anotar=None) -> dict:
    """Lê ID e carimbo, busca só as linhas que mudaram, remove as excluídas.

    Lê TAMBÉM as colunas de `COLUNAS_CONFERIDAS` e compara com o que está no
    banco: é isso que alcança a linha cujo carimbo não foi escrito."""
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)
    aba = _aba_sps()

    anotar("conferindo o que mudou na planilha")
    chaves = ["id", colunas.CHAVE_CARIMBO] + [
        c for c in COLUNAS_CONFERIDAS if c in colunas.COLS]
    lidas = _ler_colunas(aba, chaves)
    coluna_ids = lidas.pop("id")
    coluna_marcas = lidas.pop(colunas.CHAVE_CARIMBO)
    conferidas = lidas

    with conexao() as conn:
        ultimo = _meta_ler(conn, "ultimo_carimbo", "")
        campos = ", ".join(f'"{c}"' for c in conferidas)
        cur = conn.execute(
            f'SELECT id, "{colunas.CHAVE_CARIMBO}"{", " + campos if campos else ""} '
            "  FROM analisesps.sps")
        carimbo_no_banco = {}
        no_banco = {}
        for r in cur.fetchall():
            carimbo_no_banco[str(r[0])] = str(r[1] or "").strip()
            no_banco[str(r[0])] = r[2:]
        cur.close()
    ids_no_banco = set(no_banco)

    def _celula(coluna: list, numero: int) -> str:
        return str(coluna[numero - 1] or "").strip() \
            if numero - 1 < len(coluna) else ""

    linhas_mudadas: list[int] = []
    ids_na_planilha: set[str] = set()
    pelo_conteudo = 0
    novas_no_banco = pelo_carimbo = 0
    for numero in range(colunas.PRIMEIRA_LINHA_DADOS, len(coluna_ids) + 1):
        sp_id = str(coluna_ids[numero - 1] or "").strip()
        if not sp_id:
            continue
        ids_na_planilha.add(sp_id)
        marca = _celula(coluna_marcas, numero)
        # ⚠️ CARIMBO DIFERENTE DO GUARDADO, não "maior que a marca d'água" (11/11/2026).
        # O dono: *"trazendo as SPs alteradas — 1000 de 52363 (…) tem algo bem errado
        # na lógica dessa atualização"*. A comparação "maior que" era de TEXTO: com o
        # carimbo num formato que não ordena como texto (dd/mm/aaaa), ou com uma
        # rodada que morreu antes de gravar a marca no fim, a planilha INTEIRA voltava
        # como alterada, rodada após rodada. A base guarda o carimbo de cada SP: a
        # linha vem quando o da planilha é outro. Uma rodada interrompida não refaz o
        # que já trouxe, e o formato do carimbo deixa de importar. A borda da marca
        # d'água continua relida (`_na_borda`): duas edições no mesmo segundo.
        if sp_id not in ids_no_banco or (
                marca and (marca != carimbo_no_banco.get(sp_id, "")
                           or _na_borda(marca, ultimo))):
            linhas_mudadas.append(numero)
            if sp_id not in ids_no_banco:
                novas_no_banco += 1
            else:
                pelo_carimbo += 1
            continue
        # O carimbo não acusou. Confere o conteúdo das colunas que decidem
        # dinheiro: é aqui que entra a linha que um script mudou sem carimbar.
        guardado = no_banco.get(sp_id) or ()
        for posicao, chave in enumerate(conferidas):
            na_planilha = _celula(conferidas[chave], numero)
            bruto = guardado[posicao] if posicao < len(guardado) else None
            atual = str(bruto if bruto is not None else "").strip()
            if na_planilha != atual:
                linhas_mudadas.append(numero)
                pelo_conteudo += 1
                break

    if pelo_conteudo:
        # Vai para o log do Render de propósito: é o número que diz quanto o
        # carimbo está deixando passar. Se ele for alto todo dia, o gatilho da
        # planilha não está carimbando o que os scripts escrevem.
        logger.warning(
            "Análise de SPs: %d linha(s) mudaram SEM carimbo novo — achadas "
            "conferindo %s.", pelo_conteudo, ", ".join(conferidas))
        anotar("conferindo o que mudou na planilha",
               f"{pelo_conteudo} sem carimbo novo")

    # O PORQUÊ do número, no log e na tela: quando ele é a planilha quase inteira,
    # é aqui que se vê se foi carimbo novo em tudo (um script reescreveu a
    # planilha), SP que a base não tinha, ou conteúdo diferente sem carimbo.
    if linhas_mudadas:
        logger.info("Análise de SPs: %d linha(s) a trazer — %d novas na base, %d com "
                    "carimbo diferente do guardado (marca %s), %d por conteúdo sem carimbo.",
                    len(linhas_mudadas), novas_no_banco, pelo_carimbo, ultimo or "—",
                    pelo_conteudo)

    # Busca em lote apenas as linhas mudadas, em faixas contínuas (ver
    # `faixas_continuas`), fatiado para não estourar o tamanho do pedido.
    novas = 0
    maior = ultimo
    for lote in lotes_de_faixas(faixas_continuas(linhas_mudadas)):
        faixas = [f"A{a}:{colunas.ULTIMA_LETRA}{b}" for a, b in lote]
        blocos = com_retry(lambda f=faixas: aba.batch_get(f))
        registros = [colunas.linha_para_dicionario(v)
                     for b in blocos if b for v in b if v and str(v[0]).strip()]
        if registros:
            with conexao() as conn:
                novas += gravar_registros(conn, registros)
            carimbo = _maior_carimbo(registros)
            if carimbo > maior:
                maior = carimbo
        anotar("trazendo as SPs alteradas", f"{novas} de {len(linhas_mudadas)}")

    # Excluídas: estavam no banco e sumiram da planilha.
    sumidas = sorted(ids_no_banco - ids_na_planilha)
    removidas = 0
    if sumidas:
        with conexao() as conn:
            for inicio in range(0, len(sumidas), 500):
                lote = sumidas[inicio:inicio + 500]
                marcadores = ",".join(["?"] * len(lote))
                cur = conn.execute(
                    f"DELETE FROM analisesps.sps WHERE id IN ({marcadores})",
                    tuple(lote))
                removidas += cur.rowcount or 0
                cur.close()
            conn.commit()

    corrigir_descricoes_em_base64()

    with conexao() as conn:
        if maior and maior != ultimo:
            # Um segundo atrás do maior visto — ver `_marca_dagua`.
            _meta_gravar(conn, "ultimo_carimbo", _marca_dagua(maior))
        _anotar_a_base_em_dia(conn)
        # Quantas linhas realmente desceram. A tela mostra a HORA da última
        # sincronização, e a hora é gravada mesmo quando nada mudou — então o
        # relógio batendo NÃO prova que o dado veio. Este número prova.
        _meta_gravar(conn, "ultima_sincronizacao_alteradas", str(novas))
        _meta_gravar(conn, "ultima_sincronizacao_sem_carimbo", str(pelo_conteudo))

    logger.info("Análise de SPs: sincronização — %d alteradas (%d sem carimbo "
                "novo), %d removidas.", novas, pelo_conteudo, removidas)
    return {"alteradas": novas, "removidas": removidas,
            "sem_carimbo": pelo_conteudo,
            "conferidas": len(ids_na_planilha)}


META_BASE64 = "descricao_base64_corrigida"


def corrigir_descricoes_em_base64() -> int:
    """As descrições em base64 que JÁ estavam na base (07/12/2026), traduzidas UMA vez
    (marca no `meta`). As que chegam depois entram traduzidas (`gravar_registros`).
    Uma consulta só, filtrada no banco pelo formato. Nunca derruba a sincronização."""
    from .db import conexao
    try:
        with conexao() as conn:
            if _meta_ler(conn, META_BASE64, "") == "1":
                return 0
            cur = conn.execute(
                "SELECT id, descricao FROM analisesps.sps "
                " WHERE descricao ~ '^[A-Za-z0-9+/]{8,}={0,2}$'")
            achadas = cur.fetchall()
            cur.close()
            corrigidas = 0
            for sp_id, descricao in achadas:
                novo = formatos.texto_de_base64(descricao)
                if novo != descricao:
                    conn.execute("UPDATE analisesps.sps SET descricao = ? WHERE id = ?",
                                 (novo, sp_id))
                    corrigidas += 1
            conn.commit()
            _meta_gravar(conn, META_BASE64, "1")
    except Exception:  # noqa: BLE001
        logger.exception("Análise de SPs: não consegui corrigir as descrições em base64")
        return 0
    if corrigidas:
        logger.info("Análise de SPs: %d descrição(ões) em base64 traduzida(s) na base.", corrigidas)
    return corrigidas


# ---------------------------------------------------------------------------
# 2b. UMA SP só, na hora — o "Atualizar da planilha" da ficha (03/11/2026)
#
# O dono: *"às vezes atualizei uma única linha da planilha e queria que ela
# fosse atualizada no sistema imediatamente sem precisar buscar pela
# atualização completa."* São duas leituras ao Google (a coluna A, para achar a
# linha, e a própria linha) em vez da conferência da base inteira.
#
# ⚠️ ANTES DE LER, DEVOLVE O QUE ESTÁ NA FILA DESTA SP. Se alguém marcou
# "Pago" pela tela e a alteração ainda não desceu para a planilha, ler a linha
# primeiro traria o valor VELHO de volta e apagaria a marcação. A fila desta SP
# vai antes — o mesmo que a sincronização completa faz (fila, depois delta).
#
# Não mexe na marca d'água do delta (`ultimo_carimbo`): a próxima sincronização
# completa relê esta linha também, o que é inofensivo.
# ---------------------------------------------------------------------------
def atualizar_uma_sp(sp_id: str) -> dict:
    """Traz da SPsBD só a linha desta SP. Devolve o que mudou (rótulos)."""
    from .db import conexao

    sp_id = str(sp_id or "").strip()
    if not sp_id:
        raise ValueError("Número da SP não informado.")

    devolvidas = drenar_fila(sp_id=sp_id).get("gravadas", 0)

    aba = _aba_sps()
    coluna_ids = com_retry(lambda: aba.col_values(colunas.COLS["id"].idx + 1))
    numero = next((n for n in range(colunas.PRIMEIRA_LINHA_DADOS, len(coluna_ids) + 1)
                   if str(coluna_ids[n - 1] or "").strip() == sp_id), None)
    if numero is None:
        return {"achada": False, "mudou": [], "devolvidas": devolvidas}

    faixa = f"A{numero}:{colunas.ULTIMA_LETRA}{numero}"
    blocos = com_retry(lambda: aba.batch_get([faixa]))
    linha = blocos[0][0] if blocos and blocos[0] else []
    registro = colunas.linha_para_dicionario(linha)
    if str(registro.get("id") or "").strip() != sp_id:
        # A linha mudou de lugar entre as duas leituras (alguém inseriu ou
        # apagou linha acima). Melhor não gravar do que gravar a SP errada.
        raise RuntimeError("A planilha mudou durante a leitura; tente de novo.")

    campos = [c.chave for c in colunas.GUARDADAS]
    with conexao() as conn:
        cur = conn.execute(
            "SELECT " + ", ".join(f'"{c}"' for c in campos)
            + " FROM analisesps.sps WHERE id = ?", (sp_id,))
        antes = cur.fetchone()
        cur.close()
        gravar_registros(conn, [registro])
        # Hora da base: é o que avisa as outras telas abertas que algo mudou.
        _anotar_a_base_em_dia(conn)
        conn.commit()

    if antes is None:
        mudou = ["(SP nova no sistema)"]
    else:
        mudou = [colunas.COLS[c].rotulo for c, velho in zip(campos, antes)
                 if str(velho if velho is not None else "").strip()
                 != str(registro.get(c) or "").strip()]
    logger.info("Análise de SPs: SP %s atualizada da planilha (linha %d) — %s.",
                sp_id, numero, ", ".join(mudou) or "nada mudou")
    return {"achada": True, "mudou": mudou, "linha": numero, "devolvidas": devolvidas}


# ---------------------------------------------------------------------------
# 3. A fila de volta para a planilha
# ---------------------------------------------------------------------------
def drenar_fila(anotar=None, sp_id: str | None = None) -> dict:
    """Grava na planilha o que está pendente e limpa o que for confirmado.

    Só sai da fila o que o Google confirmar. Falha de rede deixa tudo onde
    está, para a próxima rodada tentar de novo — nada se perde no caminho."""
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)

    with conexao() as conn:
        # `sp_id`: só a fila de uma SP (o "Atualizar da planilha" da ficha).
        filtro, args = ("WHERE sp_id = ? ", (str(sp_id),)) if sp_id else ("", ())
        cur = conn.execute(
            "SELECT sp_id, coluna, valor FROM analisesps.fila "
            + filtro + " ORDER BY criado_em LIMIT 2000", args)
        pendentes = cur.fetchall()
        cur.close()

    if not pendentes:
        return {"gravadas": 0, "restantes": 0}

    anotar("devolvendo alterações para a planilha", f"{len(pendentes)} pendentes")
    aba = _aba_sps()

    # Onde cada SP mora na planilha. Uma leitura da coluna A resolve todas.
    coluna_ids = com_retry(lambda: aba.col_values(colunas.COLS["id"].idx + 1))
    linha_da_sp = {}
    for numero in range(colunas.PRIMEIRA_LINHA_DADOS, len(coluna_ids) + 1):
        sp_id = str(coluna_ids[numero - 1] or "").strip()
        if sp_id and sp_id not in linha_da_sp:
            linha_da_sp[sp_id] = numero

    atualizacoes, gravados, perdidos = [], [], []
    for sp_id, chave, valor in pendentes:
        numero = linha_da_sp.get(str(sp_id))
        coluna = colunas.COLS.get(chave)
        if numero is None or coluna is None:
            perdidos.append((sp_id, chave))
            continue
        atualizacoes.append({"range": f"{coluna.letra}{numero}",
                             "values": [[valor or ""]]})
        gravados.append((sp_id, chave))

    if atualizacoes:
        com_retry(lambda: aba.batch_update(atualizacoes,
                                           value_input_option="USER_ENTERED"))

    with conexao() as conn:
        for sp_id, chave in gravados:
            conn.execute(
                "DELETE FROM analisesps.fila WHERE sp_id = ? AND coluna = ?",
                (sp_id, chave))
            conn.execute(
                "UPDATE analisesps.log_alteracoes SET status = 'enviado', "
                "       enviado_em = now() "
                " WHERE sp_id = ? AND coluna = ? AND status = 'pendente'",
                (sp_id, chave))
        for sp_id, chave in perdidos:
            # Não some da fila: a SP pode voltar a existir (linha filtrada,
            # planilha em edição). Some a contagem de tentativas, e a tela de
            # Log mostra o motivo.
            conn.execute(
                "UPDATE analisesps.fila SET tentativas = tentativas + 1, "
                "       ultimo_erro = ? WHERE sp_id = ? AND coluna = ?",
                ("ID não encontrado na planilha — tentará de novo", sp_id, chave))
        conn.commit()
        cur = conn.execute("SELECT count(*) FROM analisesps.fila")
        restantes = cur.fetchone()[0]
        cur.close()

    logger.info("Análise de SPs: fila — %d gravadas, %d sem linha, %d restantes.",
                len(gravados), len(perdidos), restantes)
    return {"gravadas": len(gravados), "sem_linha": len(perdidos),
            "restantes": restantes}


# ---------------------------------------------------------------------------
# Apoios
# ---------------------------------------------------------------------------
def so_o_que_mudou(conn, tabela: str, chave: str, coluna: str, linhas: list) -> list:
    """As `(chave, valor)` de `linhas` que são NOVAS ou têm valor DIFERENTE do que já
    está em `tabela` — uma leitura só (15/12/2026).

    O "Top Queries" do banco de produção: o INSERT de `sp_fiscal` com 979.271
    chamadas para 582 linhas — a aba inteira mandada ao banco a cada leitura das
    planilhas de apoio (de hora em hora), linha a linha, sem nada ter mudado. O
    `IS DISTINCT FROM` já impedia a reescrita, mas não a ida ao banco por linha.
    Agora só vai o que mudou — em geral, nada. A última repetida vence, como antes."""
    cur = conn.execute(f"SELECT {chave}, {coluna} FROM analisesps.{tabela}")
    atual = {str(k): v for k, v in cur.fetchall()}
    cur.close()
    ultimas = dict(linhas)
    return [(k, v) for k, v in ultimas.items() if k not in atual or atual[k] != v]


def _trazer_contas_diarios(avisos: list) -> int:
    """A conta de pagamento de cada obra, da aba "C. Diários". Devolve quantas
    vieram; o motivo de não vir vai em `avisos`. Nunca levanta."""
    from .db import conexao
    try:
        valores = com_retry(_aba(PLANILHA_SPS, "C. Diários").get_all_values)
        linhas, motivo = _contas_da_aba(valores)
        if motivo:
            avisos.append(motivo)
        if linhas:
            with conexao() as conn:
                mudaram = so_o_que_mudou(conn, "contas_diarios", "codigo",
                                         "conta_pagamento", linhas)
                if mudaram:
                    conn.executemany(
                    "INSERT INTO analisesps.contas_diarios (codigo, conta_pagamento) "
                    "VALUES (?, ?) ON CONFLICT (codigo) DO UPDATE SET "
                    "conta_pagamento = EXCLUDED.conta_pagamento "
                    " WHERE contas_diarios.conta_pagamento "
                    "       IS DISTINCT FROM EXCLUDED.conta_pagamento", mudaram)
                conn.commit()
            return len(linhas)
        if not motivo:
            avisos.append('a aba "C. Diários" não trouxe nenhuma conta.')
    except Exception as e:  # noqa: BLE001 — apoio que falta não derruba a carga
        logger.exception("Análise de SPs: falhou ler 'C. Diários'")
        avisos.append(_explicar_aba(PLANILHA_SPS, "C. Diários", e))
    return 0


def sincronizar_c_diarios(anotar=None) -> dict:
    """SÓ A ABA "C. DIÁRIOS" — a conta de pagamento e o código do Omie de cada
    obra (30/10/2026). O dono: *"eu queria poder atualizar somente a C. Diários,
    isoladamente"*. É o que as planilhas de apoio fazem com ela, sem a
    documentação fiscal, as notas e o resto: duas leituras de uma aba curta,
    feitas na hora. `{contas, obras, avisos}`."""
    anotar = anotar or (lambda *a, **k: None)
    avisos: list[str] = []
    anotar("trazendo a C. Diários")
    contas = _trazer_contas_diarios(avisos)
    r = sincronizar_referencias_rateio(anotar, so_obras=True)
    return {"contas": contas, "obras": r.get("obras", 0),
            "avisos": avisos + list(r.get("avisos") or [])}


def sincronizar_apoios(anotar=None) -> dict:
    """Traz as duas planilhas de apoio: contas por centro de custo e a
    documentação fiscal por SP.

    O `WHERE ... IS DISTINCT FROM` no fim de cada gravação não é detalhe.
    Sem ele, esta função REESCREVIA todas as linhas das duas tabelas a cada
    passagem, mesmo quando nada havia mudado — e ela passa a cada
    sincronização. Na produção isso apareceu em 10/09/2026, na tela do banco:
    **14,3 MILHÕES** de gravações em `sp_fiscal`, o campeão disparado de todo
    o banco, 34 minutos de tempo de processador num banco que tem um DÉCIMO
    de um núcleo.

    E o custo não é só o tempo: no Postgres, reescrever uma linha com o mesmo
    valor deixa a versão antiga como lixo para o faxineiro recolher depois.
    Dezenas de milhares de linhas de lixo a cada cinco minutos é o que engorda
    a tabela até ela não caber mais na memória do banco — que é exatamente a
    lentidão que se estava caçando.

    Com a condição, a gravação só acontece quando o valor MUDOU de verdade.
    O resultado final é idêntico; o que some é o trabalho inútil."""
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)
    contas = fiscais = 0
    avisos: list[str] = []

    anotar("trazendo as contas de pagamento")
    contas = _trazer_contas_diarios(avisos)

    anotar("trazendo a documentação fiscal")
    try:
        valores = com_retry(_aba(PLANILHA_FISCAL, ABA_FISCAL).get_all_values)
        linhas = [(str(v[0]).strip(), str(v[1]).strip() if len(v) > 1 else "")
                  for v in valores[1:] if v and str(v[0]).strip()]
        if linhas:
            with conexao() as conn:
                mudaram = so_o_que_mudou(conn, "sp_fiscal", "sp_id", "doc_fiscal", linhas)
                if mudaram:
                    conn.executemany(
                    "INSERT INTO analisesps.sp_fiscal (sp_id, doc_fiscal) "
                    "VALUES (?, ?) ON CONFLICT (sp_id) DO UPDATE SET "
                    "doc_fiscal = EXCLUDED.doc_fiscal "
                    " WHERE sp_fiscal.doc_fiscal "
                    "       IS DISTINCT FROM EXCLUDED.doc_fiscal", mudaram)
                conn.commit()
            fiscais = len(linhas)
        else:
            avisos.append(f'a aba "{ABA_FISCAL}" não trouxe nenhum documento.')
    except Exception as e:  # noqa: BLE001
        logger.exception("Análise de SPs: falhou ler a planilha fiscal")
        avisos.append(_explicar_aba(PLANILHA_FISCAL, ABA_FISCAL, e))

    return {"contas": contas, "fiscais": fiscais, "avisos": avisos}


# ---------------------------------------------------------------------------
# AS NOTAS EMITIDAS CONTRA O CNPJ DA BWS (relatório do FSist)
#
# O FSist monitora os CNPJs da empresa e entrega o que foi emitido contra eles.
# O dono despeja esse relatório numa aba, e é de lá que se lê — assim o fluxo
# dele não muda e ninguém precisa aprender a subir arquivo.
#
# OS NOMES DE COLUNA E OS APELIDOS SÃO OS DO SCRIPT DELE, copiados de
# propósito: é a parte que aquele script acerta, e o relatório do FSist muda de
# layout entre NF-e e CT-e (num é "Destinatário", noutro é "Tomador").
#
# A CHAVE É A IDENTIDADE, então reimportar o mesmo relatório não duplica nada.
# E só se grava o que MUDOU — `IS DISTINCT FROM` —, pelo mesmo motivo que valeu
# 14,3 milhões de gravações inúteis em 10/09: regravar com o mesmo valor deixa
# lixo que engorda a tabela até ela não caber na memória do banco.
# ---------------------------------------------------------------------------
COLUNAS_DAS_NOTAS = {
    "emissao":     ["Emissão", "Data Emissão", "Data de Emissão"],
    "chave":       ["Chave", "Chave de Acesso"],
    "numero":      ["Número", "Nº", "Num"],
    "serie":       ["Série"],
    "tipo":        ["Tipo"],
    "valor":       ["Valor", "Valor Total"],
    "status":      ["Status", "Situação"],
    "emitente_doc": ["Emitente CNPJ", "Emitente CNPJ/CPF", "CNPJ Emitente"],
    "emitente":    ["Emitente", "Emitente Nome", "Nome Emitente",
                    "Emitente Razão Social"],
    "emitente_uf": ["Emitente UF", "UF Emitente"],
    # No CT-e quem paga o frete é o TOMADOR; na NF-e é o DESTINATÁRIO. Os dois
    # são a BWS, e por isso ocupam a mesma coluna aqui.
    "destinatario_doc": ["Destinatário CNPJ/CPF", "Destinatário CPF/CNPJ",
                         "Destinatário CNPJ", "CNPJ/CPF Destinatário",
                         "Tomador CNPJ/CPF", "Tomador CPF/CNPJ", "Tomador CNPJ"],
    "destinatario": ["Destinatário", "Destinatário Nome", "Nome Destinatário",
                     "Destinatário Razão Social", "Tomador", "Tomador Nome"],
    "chaves_nfe":  ["Chaves NFE Tranporte", "Chaves NFe Transporte",
                    "NFe Chaves", "NFe Chaves (com vírgula)"],
}

# Sem estas duas não há nota: uma linha sem chave não é identificável, e sem
# emitente não há como casar com credor nenhum.
COLUNAS_OBRIGATORIAS_DAS_NOTAS = ["chave"]


CAMPOS_NOTA = ("chave", "emissao", "numero", "serie", "tipo", "valor", "status",
               "emitente_doc", "emitente", "emitente_uf", "destinatario_doc",
               "destinatario", "chaves_nfe")

# ---------------------------------------------------------------------------
# DE ONDE VEIO A NOTA — migração 014, 15/09/2026
#
# *"Como é que eu sei que eu estou visualizando essas notas que foram baixadas?
# (…) Eu só não sei pra onde é que elas estão indo."*
#
# A nota chega por duas portas — o relatório do FSist e a busca na Receita — e
# as duas gravavam na mesma tabela sem dizer qual trouxe a linha. Com isso, a
# busca podia estar funcionando perfeitamente e ele continuaria sem ter como
# saber.
#
# A MESMA NOTA COSTUMA VIR PELAS DUAS, e é por isso que a segunda porta não
# apaga a primeira: soma. Uma nota 'receita' que depois aparece no relatório
# vira 'receita+fsist', e não 'fsist'.
ORIGEM_RECEITA = "receita"
ORIGEM_FSIST = "fsist"

# ⚠️ QUEM CHEGA DEPOIS NÃO APAGA O QUE O OUTRO SABIA — 15/09/2026
#
# As duas portas entregam campos DIFERENTES da mesma nota: o resumo da Receita
# não traz destinatário nem as NF-e de dentro do CT-e; o relatório do FSist
# traz. Com `EXCLUDED.<campo>` puro, a segunda passagem gravava VAZIO por cima
# do que a primeira tinha preenchido — e o destinatário, que é justamente o
# sinal usado para saber de onde a nota veio, sumia sozinho.
#
# Por isso: campo que chega VAZIO não sobrescreve; campo preenchido manda. O
# `status` é a exceção de propósito — ele tem de poder virar "Cancelada", e
# sempre chega preenchido pelas duas portas.
def _fica_o_preenchido(campo: str) -> str:
    return (f"  {campo} = CASE WHEN coalesce(EXCLUDED.{campo}, '') <> '' "
            f"                 THEN EXCLUDED.{campo} "
            f"                 ELSE notas_fiscais.{campo} END")


_SET_COMUM = ", ".join([
    # Data e valor são colunas com tipo: vazio ali é NULO, e nulo não apaga.
    "  emissao = coalesce(EXCLUDED.emissao, notas_fiscais.emissao)",
    "  valor = coalesce(EXCLUDED.valor, notas_fiscais.valor)",
    "  status = EXCLUDED.status",
    "  tipo = EXCLUDED.tipo",
    _fica_o_preenchido("numero"),
    _fica_o_preenchido("serie"),
    _fica_o_preenchido("emitente_doc"),
    _fica_o_preenchido("emitente"),
    _fica_o_preenchido("emitente_uf"),
    _fica_o_preenchido("destinatario_doc"),
    _fica_o_preenchido("destinatario"),
    _fica_o_preenchido("chaves_nfe"),
    "  importada_em = now()",
])

# ⚠️ COMPARA CONTRA O VALOR QUE DE FATO SERÁ GRAVADO, e não contra o que
# chegou. Sem isto, uma nota cujo valor a Receita não manda entraria em
# "mudou" a cada rodada e seria regravada para sempre — o caminho exato das
# 14,3 milhões de gravações inúteis de 10/09.
_MUDOU_ALGO = (
    " notas_fiscais.status IS DISTINCT FROM EXCLUDED.status "
    "    OR notas_fiscais.valor IS DISTINCT FROM "
    "       coalesce(EXCLUDED.valor, notas_fiscais.valor) "
    "    OR notas_fiscais.numero IS DISTINCT FROM "
    "       (CASE WHEN coalesce(EXCLUDED.numero, '') <> '' "
    "             THEN EXCLUDED.numero ELSE notas_fiscais.numero END) "
    "    OR notas_fiscais.emitente_doc IS DISTINCT FROM "
    "       (CASE WHEN coalesce(EXCLUDED.emitente_doc, '') <> '' "
    "             THEN EXCLUDED.emitente_doc "
    "             ELSE notas_fiscais.emitente_doc END)")

# SÓ REGRAVA O QUE MUDOU DE VERDADE. Regravar com o mesmo valor deixa lixo no
# banco (foi o que rendeu 14,3 milhões de gravações inúteis em 10/09) — e ainda
# estragaria a contagem de "quantas mudaram", que é como se descobre uma nota
# que voltou cancelada.
SQL_NOTA = (
    "INSERT INTO analisesps.notas_fiscais "
    "  (chave, emissao, numero, serie, tipo, valor, status, "
    "   emitente_doc, emitente, emitente_uf, destinatario_doc, "
    "   destinatario, chaves_nfe) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT (chave) DO UPDATE SET " + _SET_COMUM +
    " WHERE" + _MUDOU_ALGO)

SQL_NOTA_COM_ORIGEM = (
    "INSERT INTO analisesps.notas_fiscais "
    "  (chave, emissao, numero, serie, tipo, valor, status, "
    "   emitente_doc, emitente, emitente_uf, destinatario_doc, "
    "   destinatario, chaves_nfe, origem) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT (chave) DO UPDATE SET " + _SET_COMUM + ", "
    "  origem = CASE WHEN notas_fiscais.origem IN ('', EXCLUDED.origem) "
    "                THEN EXCLUDED.origem ELSE 'receita+fsist' END "
    # Regrava também quando a ORIGEM passa a ser outra — é a única forma de a
    # nota que já estava aqui aprender que a Receita também a trouxe. Acontece
    # UMA vez por nota e por porta; depois disso a condição para de valer, e o
    # banco não engorda de gravação inútil.
    " WHERE" + _MUDOU_ALGO +
    "    OR notas_fiscais.origem NOT IN ('receita+fsist', EXCLUDED.origem)")


# As duas colunas da tabela de notas que TÊM TIPO: `emissao` é DATE e `valor`
# é NUMERIC. Texto vazio não é data nem número — é o erro que a produção
# acusou em 15/09/2026 (`invalid input syntax for type date: ""`). As outras
# colunas são TEXT NOT NULL DEFAULT '', e para elas o vazio é o valor certo.
CAMPOS_COM_TIPO = {"emissao": formatos.para_data, "valor": formatos.para_numero}


def _linha_de_nota(registro) -> tuple | None:
    """Um registro virando a tupla que vai para o banco, com os tipos certos.

    ⚠️ VAZIO VIRA NULO nas duas colunas com tipo. A planilha já passava por
    aqui convertida; a busca na Receita entregava texto cru, e bastou um
    documento sem valor para o lote inteiro morrer — e, pior, para o ponteiro
    parar de andar, prendendo a busca no mesmo lote.

    Devolve None para o que não é nota: sem chave de 44 dígitos não há
    identidade, e gravar seria criar linha que ninguém consegue achar."""
    from . import fiscal

    if isinstance(registro, (tuple, list)):
        valores = dict(zip(CAMPOS_NOTA, registro))
    else:
        valores = {c: registro.get(c, "") for c in CAMPOS_NOTA}

    if len(fiscal.so_digitos(valores.get("chave"))) != 44:
        return None

    saida = []
    for campo in CAMPOS_NOTA:
        valor = valores.get(campo)
        converter = CAMPOS_COM_TIPO.get(campo)
        if converter is None:
            saida.append("" if valor is None else str(valor).strip())
        elif isinstance(valor, str) or valor is None:
            # Só o texto passa pela conversão. O que já vem tipado (a leitura
            # da planilha entrega `date` e `Decimal`) segue direto — reconverter
            # data já convertida daria None e apagaria o que estava certo.
            saida.append(converter(valor))
        else:
            saida.append(valor)
    return tuple(saida)


def _gravar_notas(conn, registros, origem: str = "",
                  destinatario: str = "") -> int:
    """Grava um lote de notas. DUAS ORIGENS, UM CAMINHO SÓ.

    A nota chega por dois lugares — o relatório do FSist, colado na aba, e a
    busca automática na Receita. Se cada um tivesse a sua gravação, no dia em
    que uma ganhasse um campo a outra ficaria para trás, e a mesma nota ficaria
    diferente conforme a porta por onde entrou.

    Aceita tupla (como vem da leitura da planilha) ou dicionário (como vem da
    Receita) — o que muda é de onde veio, não o que se grava.

    Devolve QUANTAS FORAM GRAVADAS, que pode ser menos do que o que entrou:
    quem chama usa a diferença para dizer na tela que o lote veio com coisa
    que não dava para guardar."""
    if not registros:
        return 0
    # ⚠️ QUEM RECEBEU A NOTA, quando quem trouxe sabe — 17/09/2026.
    #
    # A distribuição da Receita só entrega documentos de interesse DAQUELE
    # CNPJ: se a busca do CNPJ X trouxe a nota, o destinatário é o X. O resumo
    # não traz esse campo, e sem ele duas coisas ficam impossíveis: saber de
    # onde a nota veio (as migrações 015/016) e, principalmente, **dar ciência**
    # — quem declara é o destinatário, com o certificado dele.
    #
    # Só preenche quando está vazio: o relatório do FSist traz o campo, e o que
    # veio de lá manda.
    so_digitos_dest = "".join(c for c in str(destinatario or "") if c.isdigit())
    if so_digitos_dest:
        registros = [
            (r if isinstance(r, (tuple, list))
             else {**r, "destinatario_doc": (r.get("destinatario_doc")
                                             or so_digitos_dest)})
            for r in registros]
    linhas = [l for l in (_linha_de_nota(r) for r in registros) if l]
    recusadas = len(registros) - len(linhas)
    if recusadas:
        logger.warning("Análise de SPs: %d registro(s) de nota sem chave "
                       "válida — não gravados.", recusadas)
    if not linhas:
        return 0

    # ⚠️ A COLUNA PODE AINDA NÃO EXISTIR. O código sobe para o Render antes de
    # alguém apertar "Aplicar atualizações do banco" — e uma gravação que
    # exigisse a coluna nova pararia a busca de notas e a importação do FSist
    # nessa janela. Sem a coluna, grava como antes: a nota entra, só não fica
    # dito de onde veio.
    from .db import tem_coluna

    com_origem = bool(origem) and tem_coluna("notas_fiscais", "origem")
    sql = SQL_NOTA_COM_ORIGEM if com_origem else SQL_NOTA
    if com_origem:
        linhas = [tuple(l) + (origem,) for l in linhas]
    try:
        conn.executemany(sql, linhas)
        conn.commit()
        return len(linhas)
    except Exception:  # noqa: BLE001
        # ⚠️ UMA LINHA RUIM NÃO PODE LEVAR O LOTE INTEIRO. Depois do erro a
        # transação está abortada no Postgres: sem o rollback, toda tentativa
        # seguinte falha por causa da primeira.
        logger.exception("Análise de SPs: o lote de notas não entrou de uma "
                         "vez; tentando uma a uma")
        conn.rollback()
        gravadas = 0
        for linha in linhas:
            try:
                conn.executemany(sql, [linha])
                conn.commit()
                gravadas += 1
            except Exception:  # noqa: BLE001
                conn.rollback()
                logger.exception("Análise de SPs: nota recusada pelo banco "
                                 "(chave %s)", linha[0] if linha else "?")
        return gravadas


def sincronizar_notas_fiscais(anotar=None) -> dict:
    """Traz as notas do relatório do FSist para o banco.

    Devolve {novas, atualizadas, ignoradas, avisos}. `ignoradas` são as linhas
    sem chave — lixo de rodapé, totalizador, linha em branco no meio."""
    from . import fiscal
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)
    anotar("trazendo as notas emitidas contra a empresa")
    avisos: list = []

    try:
        valores = com_retry(_aba(PLANILHA_FISCAL, ABA_NOTAS).get_all_values)
    except Exception as e:  # noqa: BLE001
        motivo = _explicar_aba(PLANILHA_FISCAL, ABA_NOTAS, e)
        logger.warning("Análise de SPs: notas — %s", motivo)
        return {"novas": 0, "atualizadas": 0, "ignoradas": 0, "avisos": [motivo]}

    # O CABEÇALHO NÃO ESTÁ NA PRIMEIRA LINHA. Na planilha do dono a linha 1 é
    # o título ("Relatório de Notas de Compras") e a 2 é o cabeçalho de verdade.
    # Procurar a linha que TEM a coluna "Chave" é mais robusto do que fixar o
    # número: o dia em que alguém inserir uma linha acima, nada quebra.
    linha_cab = -1
    indices: dict = {}
    for i, linha in enumerate(valores[:10]):
        normalizado = _normalizar_cabecalho(linha)
        achados = {campo: achar_coluna(normalizado, nomes)
                   for campo, nomes in COLUNAS_DAS_NOTAS.items()}
        if all(achados.get(c) is not None for c in COLUNAS_OBRIGATORIAS_DAS_NOTAS):
            linha_cab, indices = i, achados
            break

    if linha_cab < 0:
        # MOSTRA AS PRIMEIRAS LINHAS QUE FORAM OLHADAS, e não uma linha fixa: o
        # cabeçalho pode estar em qualquer uma delas, e apontar a errada manda
        # a pessoa conferir o lugar errado da planilha.
        olhadas = []
        for linha in valores[:3]:
            texto = ", ".join(str(x).strip() for x in linha if str(x).strip())
            if texto:
                olhadas.append(texto[:160])
        motivo = (f'a aba "{ABA_NOTAS}" não tem a coluna "Chave" nas primeiras '
                  "linhas. O que encontrei foi: "
                  + (" | ".join(olhadas) or "(nada)") + ".")
        logger.warning("Análise de SPs: notas — %s", motivo)
        return {"novas": 0, "atualizadas": 0, "ignoradas": 0, "avisos": [motivo]}

    faltando = [c for c, i in indices.items() if i is None]
    if faltando:
        avisos.append("colunas não encontradas (seguindo sem elas): "
                      + ", ".join(sorted(faltando)))

    def pegar(linha, campo):
        i = indices.get(campo)
        return str(linha[i]).strip() if i is not None and i < len(linha) else ""

    registros = []
    ignoradas = 0
    for linha in valores[linha_cab + 1:]:
        chave = fiscal.so_digitos(pegar(linha, "chave"))
        if len(chave) != 44:
            ignoradas += 1
            continue
        # O CNPJ DE QUEM EMITIU SAI DE DENTRO DA CHAVE quando a coluna não
        # veio. São os dígitos 7 a 20, por definição da Receita — mais
        # confiável do que a coluna, que vem com formatação variada.
        emitente_doc = (fiscal.so_digitos(pegar(linha, "emitente_doc"))
                        or fiscal.emitente_da_chave(chave))
        registros.append((
            chave, formatos.para_data(pegar(linha, "emissao")),
            pegar(linha, "numero"), pegar(linha, "serie"), pegar(linha, "tipo"),
            formatos.para_numero(pegar(linha, "valor")),
            pegar(linha, "status"), emitente_doc, pegar(linha, "emitente"),
            pegar(linha, "emitente_uf"),
            fiscal.so_digitos(pegar(linha, "destinatario_doc")),
            pegar(linha, "destinatario"), pegar(linha, "chaves_nfe")))

    if not registros:
        avisos.append(f'a aba "{ABA_NOTAS}" não trouxe nenhuma nota com chave.')
        return {"novas": 0, "atualizadas": 0, "ignoradas": ignoradas,
                "avisos": avisos}

    # O RELÓGIO DO BANCO, e não o de Python: o servidor pode estar em outro
    # fuso, e comparar carimbo do banco com hora daqui erraria a contagem
    # inteira — para mais ou para menos, conforme a diferença.
    with conexao() as conn:
        cur = conn.execute(
            "SELECT count(*), now() FROM analisesps.notas_fiscais")
        linha = cur.fetchone() or [0, None]
        antes, comeco = linha[0], linha[1]
        cur.close()
        _gravar_notas(conn, registros, origem=ORIGEM_FSIST)
        cur = conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE importada_em >= ?) "
            "  FROM analisesps.notas_fiscais", (comeco,))
        linha = cur.fetchone() or [0, 0]
        depois, tocadas = linha[0], linha[1]
        cur.close()

    # TRÊS NÚMEROS, E NÃO DOIS, e o dono pediu exatamente assim em 11/09/2026:
    # *"na hora que você for importar, se aquela informação de nota já estiver
    # dentro, você vai ignorar; e quando importar vai dizer quantos importou,
    # que conseguiu, que já tinha, que não tinha"*.
    #
    # "MUDARAM" É O NÚMERO QUE INTERESSA, e ele não existia antes: uma nota
    # que volta no relatório com status CANCELADA é notícia — pode ser despesa
    # já paga contra documento que não existe mais. Antes ela se escondia no
    # meio das "atualizadas", que na verdade contavam as inalteradas também.
    #
    # O `importada_em` só é tocado quando algo mudou de verdade (é o `WHERE`
    # do ON CONFLICT ali em cima), então este é o número certo.
    novas = depois - antes
    mudaram = max(0, tocadas - novas)
    ja_tinha = max(0, len(registros) - novas - mudaram)
    logger.info("Análise de SPs: notas do FSist — %d lidas, %d novas, "
                "%d mudaram, %d já tinha, %d ignoradas.",
                len(registros), novas, mudaram, ja_tinha, ignoradas)
    return {"novas": novas, "mudaram": mudaram, "ja_tinha": ja_tinha,
            # `atualizadas` fica pelo nome antigo, para nada que já lia isto
            # quebrar — mas quem for escrever recado novo usa os três acima.
            "atualizadas": mudaram, "lidas": len(registros),
            "ignoradas": ignoradas, "avisos": avisos}


# ---------------------------------------------------------------------------
# O PASSADO: o que já está preenchido nos cards
#
# Dos lançamentos da planilha do dono, um terço já tem chave de acesso e
# categoria — preenchidos à mão, ao longo dos meses. Essa informação **só
# existe no card**, porque a base SPsBD não tem esses campos, e o dono decidiu
# NÃO mexer nela.
#
# Por isso o relatório do Pipefy é lido UMA VEZ, para o diário nascer sabendo
# o que já foi feito. Decisão dele, em 11/09/2026: *"à medida que forem
# lançados novos registros, eles vão aparecer. Então não precisa ficar toda
# hora baixando, já que está gravando a informação complementar no outro
# canto."*
#
# A REGRA QUE PROTEGE O TRABALHO: a semeadura NUNCA sobrescreve uma linha que
# já existe aqui. Se este módulo já decidiu alguma coisa sobre uma SP, o que
# veio do relatório é história velha — e história velha não manda em decisão
# nova. `ON CONFLICT DO NOTHING` diz isso ao banco, em vez de confiar em quem
# lembra da regra.
# ---------------------------------------------------------------------------
CHAVE_SEMEADURA = "analise_fiscal_semeada_em"

COLUNAS_DOS_LANCAMENTOS = {
    "sp_id":        ["ID SP", "Código", "ID do Card"],
    "documentacao": ["Documentação Fiscal"],
    "chave":        ["Chave de Acesso", "Chave"],
    "numero_nota":  ["Nº da Nota Fiscal", "N da Nota Fiscal",
                     "Número da Nota Fiscal", "Nº Nota Fiscal"],
}


def semear_analise_do_pipefy(anotar=None, forcar: bool = False) -> dict:
    """Traz para o diário o que já está preenchido nos cards. Roda UMA vez.

    `forcar` existe para o dia em que alguém precisar refazer — e mesmo assim
    não sobrescreve nada que já tenha sido decidido aqui."""
    from . import fiscal
    from .db import conexao
    from .horario import agora

    anotar = anotar or (lambda *a, **k: None)

    with conexao() as conn:
        if not forcar and _meta_ler(conn, CHAVE_SEMEADURA, ""):
            return {"semeadas": 0, "ja_existiam": 0, "pulada": True, "avisos": []}

    anotar("trazendo o que já está preenchido nos cards")
    try:
        valores = com_retry(_aba(PLANILHA_FISCAL, ABA_FISCAL).get_all_values)
    except Exception as e:  # noqa: BLE001
        motivo = _explicar_aba(PLANILHA_FISCAL, ABA_FISCAL, e)
        return {"semeadas": 0, "ja_existiam": 0, "pulada": False,
                "avisos": [motivo]}

    linha_cab, indices = -1, {}
    for i, linha in enumerate(valores[:10]):
        normalizado = _normalizar_cabecalho(linha)
        achados = {campo: achar_coluna(normalizado, nomes)
                   for campo, nomes in COLUNAS_DOS_LANCAMENTOS.items()}
        if achados.get("sp_id") is not None and achados.get("documentacao") is not None:
            linha_cab, indices = i, achados
            break

    if linha_cab < 0:
        olhadas = [", ".join(str(x).strip() for x in l if str(x).strip())[:160]
                   for l in valores[:3]]
        return {"semeadas": 0, "ja_existiam": 0, "pulada": False, "avisos": [
            f'a aba "{ABA_FISCAL}" não tem as colunas "ID SP" e "Documentação '
            f'Fiscal". O que encontrei foi: {" | ".join(x for x in olhadas if x)}.']}

    def pegar(linha, campo):
        i = indices.get(campo)
        return str(linha[i]).strip() if i is not None and i < len(linha) else ""

    registros = []
    for linha in valores[linha_cab + 1:]:
        sp_id = fiscal.so_digitos(pegar(linha, "sp_id"))
        if not sp_id:
            continue
        documentacao = pegar(linha, "documentacao")
        chave = fiscal.so_digitos(pegar(linha, "chave"))
        if len(chave) != 44:
            chave = ""
        # SEM CATEGORIA E SEM CHAVE NÃO HÁ O QUE SEMEAR: essa SP entra na fila
        # normal, e semeá-la como "pendente" só encheria a tabela.
        if not documentacao and not chave:
            continue
        registros.append((
            sp_id,
            "ESCRITA" if documentacao else "PENDENTE",
            documentacao, chave, pegar(linha, "numero_nota"),
            "Sim" if chave else "",
            fiscal.dedutivel(documentacao) if documentacao else None,
            "PIPEFY",
            "veio preenchido no card, antes de esta tela existir"))

    if not registros:
        return {"semeadas": 0, "ja_existiam": 0, "pulada": False, "avisos": [
            f'a aba "{ABA_FISCAL}" não trouxe nenhum lançamento já analisado.']}

    with conexao() as conn:
        cur = conn.execute("SELECT count(*) FROM analisesps.sp_fiscal_analise")
        antes = (cur.fetchone() or [0])[0]
        cur.close()
        conn.executemany(
            "INSERT INTO analisesps.sp_fiscal_analise "
            "  (sp_id, situacao, documentacao, chave, numero_nota, gerou_nota, "
            "   dedutivel, origem, motivo) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (sp_id) DO NOTHING", registros)
        cur = conn.execute("SELECT count(*) FROM analisesps.sp_fiscal_analise")
        depois = (cur.fetchone() or [0])[0]
        cur.close()
        _meta_gravar(conn, CHAVE_SEMEADURA, agora().isoformat())
        conn.commit()

    semeadas = depois - antes
    logger.info("Análise de SPs: semeadura fiscal — %d lidas, %d novas.",
                len(registros), semeadas)
    return {"semeadas": semeadas, "ja_existiam": len(registros) - semeadas,
            "pulada": False, "avisos": []}


# ---------------------------------------------------------------------------
# Agenda, feriados e as listas do rateio
#
# Três abas curtas, na mesma planilha de credenciais. São dezenas de linhas
# cada, então aqui `get_all_values()` é legítimo — a regra contra ele vale para
# a aba de 59 mil linhas, não para uma de trinta.
# ---------------------------------------------------------------------------
def sincronizar_agenda(anotar=None) -> dict:
    """Traz a aba Agenda. (Os feriados vêm do ponto — ver `agenda.feriados_do_ponto`.)"""
    from . import agenda
    from .credenciais import SHEET_CREDENCIAIS
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)
    anotar("trazendo a agenda")

    compromissos = 0
    try:
        valores = com_retry(_aba(SHEET_CREDENCIAIS, agenda.ABA_AGENDA).get_all_values)
        registros = []
        if valores:
            cabecalho = [str(x).strip() for x in valores[0]]
            posicao = {c: cabecalho.index(c) for c in agenda.COLUNAS
                       if c in cabecalho}
            for linha in valores[1:]:
                if not any(str(x).strip() for x in linha):
                    continue
                registro = {
                    c: (str(linha[posicao[c]]).strip()
                        if c in posicao and posicao[c] < len(linha) else "")
                    for c in agenda.COLUNAS}
                if registro.get("id"):
                    registros.append(registro)
        if registros:
            with conexao() as conn:
                compromissos = agenda.gravar(conn, registros)
    except Exception:  # noqa: BLE001 — agenda que falta não derruba a carga
        logger.exception("Análise de SPs: falhou ler a aba Agenda")

    # A aba "Feriados" NÃO é mais lida (10/11/2026): os feriados da agenda vêm do
    # cadastro do ponto (`agenda.feriados_do_ponto`). O dono: *"os feriados devem
    # vir do cadastro do app ponto"*.
    return {"compromissos": compromissos}


def escrever_compromisso(registro: dict) -> None:
    """Grava um compromisso na aba Agenda da planilha de Credenciais.

    A planilha é a DONA da agenda: o que se cria pela tela tem de nascer lá,
    senão a próxima sincronização traria de volta um mundo sem ele.

    CRIA A ABA SE ELA NÃO EXISTIR. É a causa mais provável de "a agenda não
    funciona": sem a aba, não há o que trazer, e a tela abre vazia sem
    explicar. Criar com o cabeçalho certo resolve na primeira vez que alguém
    cadastra alguma coisa.

    Atualiza a linha do mesmo `id` quando ela já existe; senão acrescenta no
    fim. Uma leitura da coluna do id resolve as duas."""
    from . import agenda
    from .credenciais import SHEET_CREDENCIAIS

    planilha = com_retry(lambda: cliente().open_by_key(SHEET_CREDENCIAIS))
    try:
        aba = com_retry(lambda: planilha.worksheet(agenda.ABA_AGENDA))
    except Exception:  # noqa: BLE001 — a aba não existe ainda
        logger.info("Análise de SPs: criando a aba %r na planilha de "
                    "Credenciais.", agenda.ABA_AGENDA)
        aba = com_retry(lambda: planilha.add_worksheet(
            title=agenda.ABA_AGENDA, rows=200, cols=len(agenda.COLUNAS)))
        com_retry(lambda: aba.update([list(agenda.COLUNAS)], "A1"))

    valores = com_retry(aba.get_all_values)
    cabecalho = [str(x).strip() for x in valores[0]] if valores else []
    if not cabecalho or "id" not in cabecalho:
        # Aba existente, mas sem cabeçalho reconhecível. Escrever por baixo
        # dela embaralharia o que já está lá — melhor parar e dizer.
        if any(any(str(x).strip() for x in linha) for linha in valores):
            raise RuntimeError(
                f"A aba \"{agenda.ABA_AGENDA}\" da planilha de Credenciais "
                "tem conteúdo mas não tem a linha de cabeçalho com as colunas "
                "esperadas (a primeira precisa se chamar 'id'). Ajuste o "
                "cabeçalho antes de cadastrar por aqui.")
        com_retry(lambda: aba.update([list(agenda.COLUNAS)], "A1"))
        cabecalho = list(agenda.COLUNAS)
        valores = [cabecalho]

    linha = [str(registro.get(c, "") or "") for c in cabecalho]

    coluna_id = cabecalho.index("id") + 1
    ids = com_retry(lambda: aba.col_values(coluna_id))
    numero = None
    for i, valor in enumerate(ids[1:], start=2):
        if str(valor).strip() == str(registro.get("id", "")).strip():
            numero = i
            break

    if numero is None:
        com_retry(lambda: aba.append_row(linha, value_input_option="USER_ENTERED"))
    else:
        fim = _letra_da_coluna(len(cabecalho))
        com_retry(lambda: aba.update([linha], f"A{numero}:{fim}{numero}",
                                     value_input_option="USER_ENTERED"))


def _letra_da_coluna(numero: int) -> str:
    """1 -> A, 26 -> Z, 27 -> AA. A agenda tem catorze colunas hoje, mas
    contar na mão é o tipo de coisa que quebra no dia em que passar de vinte
    e seis."""
    letras = ""
    while numero > 0:
        numero, resto = divmod(numero - 1, 26)
        letras = chr(65 + resto) + letras
    return letras


def sincronizar_referencias_rateio(anotar=None, so_obras: bool = False) -> dict:
    """Traz as obras (aba 'C. Diários') e as categorias (aba 'Plano Financeiro').

    São as listas que a tela de Ratear oferece. Curtas e mudam pouco, mas
    precisam estar certas: um código de obra errado gera um JSON que o Omie
    aceita e lança no lugar errado."""
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)
    anotar("trazendo as listas do rateio")
    obras = categorias = 0
    avisos: list[str] = []

    # POR QUE ESTA FUNÇÃO DEVOLVE O MOTIVO, E NÃO SÓ A LISTA. Em 10/09/2026 o
    # dono encontrou a tela de Ratear dizendo "as listas ainda não foram
    # carregadas", apertou o botão que a própria tela mandava apertar, o botão
    # disse "concluída", e nada mudou. As três causas possíveis — aba com outro
    # nome, coluna com outro nome, aba vazia — eram engolidas por um `continue`
    # e por um aviso no log do serviço, que ele não tem como ler.
    #
    # Falha silenciosa em botão que a tela manda apertar é armadilha: a pessoa
    # aperta de novo, e de novo, e conclui que o sistema está quebrado. Agora
    # cada motivo volta escrito, chega à mensagem da execução e aparece em
    # Configurações — com os nomes que a planilha REALMENTE tem.
    def _ler(aba_nome, aceitos_nome, aceitos_codigo):
        """Devolve (linhas, motivo). `motivo` é None quando deu certo."""
        try:
            valores = com_retry(_aba(PLANILHA_SPS, aba_nome).get_all_values)
        except Exception as e:  # noqa: BLE001
            return [], _explicar_aba(PLANILHA_SPS, aba_nome, e)
        if not valores:
            return [], f'a aba "{aba_nome}" está vazia.'
        cabecalho = [str(x).strip() for x in valores[0]]
        normalizado = _normalizar_cabecalho(cabecalho)

        i_nome = achar_coluna(normalizado, aceitos_nome)
        i_codigo = achar_coluna(normalizado, aceitos_codigo)
        faltando = ([aceitos_nome] if i_nome is None else []) + \
                   ([aceitos_codigo] if i_codigo is None else [])
        if faltando:
            quais = "; ".join(" ou ".join(f'"{n}"' for n in g) for g in faltando)
            return [], (f'a aba "{aba_nome}" não tem a(s) coluna(s) {quais}. '
                        f'O cabeçalho dela é: {", ".join(cabecalho) or "(vazio)"}.')

        saida = []
        for linha in valores[1:]:
            nome = str(linha[i_nome]).strip() if i_nome < len(linha) else ""
            codigo = str(linha[i_codigo]).strip() if i_codigo < len(linha) else ""
            # AS DUAS COISAS SÃO OBRIGATÓRIAS, como no Streamlit: sem o código
            # do Omie a linha não serve para gerar o JSON, e oferecê-la na
            # lista só levaria a pessoa a montar um rateio que o Omie recusa.
            if nome and codigo:
                saida.append((nome, codigo))
        if not saida:
            return [], (f'a aba "{aba_nome}" tem as colunas certas, mas nenhuma '
                        f'linha com "{aceitos_nome[0]}" e "{aceitos_codigo[0]}" '
                        "preenchidos.")
        return saida, None

    # OS NOMES DE COLUNA SÃO OS DO STREAMLIT, na mesma ordem de preferência —
    # recuperados do código original em 10/09/2026, depois que o dono confirmou
    # o cabeçalho de verdade das duas abas. O primeiro de cada par é o que a
    # planilha realmente usa hoje; o segundo ficou por compatibilidade, que era
    # como o original fazia.
    abas = (("obra", "C. Diários",
             ["Código Primário", "Obra"], ["Código Omie", "Codigo Omie", "Código"]),
            ("categoria", "Plano Financeiro",
             ["Plano Financeiro", "Categoria"],
             ["Código Omie", "Codigo Omie", "Código"]))
    # `so_obras`: só a C. Diários (o botão "Atualizar C. Diários", 30/10/2026).
    for tipo, aba_nome, aceitos_nome, aceitos_codigo in (abas[:1] if so_obras else abas):
        try:
            linhas, motivo = _ler(aba_nome, aceitos_nome, aceitos_codigo)
            if motivo:
                logger.warning("Análise de SPs: rateio — %s", motivo)
                avisos.append(motivo)
                continue
            with conexao() as conn:
                conn.execute(
                    "DELETE FROM analisesps.referencias_rateio WHERE tipo = ?",
                    (tipo,))
                conn.executemany(
                    "INSERT INTO analisesps.referencias_rateio "
                    "  (tipo, nome, codigo) VALUES (?, ?, ?) "
                    "ON CONFLICT (tipo, nome) DO UPDATE SET "
                    "  codigo = EXCLUDED.codigo",
                    [(tipo, nome, codigo) for nome, codigo in linhas])
                conn.commit()
            if tipo == "obra":
                obras = len(linhas)
            else:
                categorias = len(linhas)
        except Exception as e:  # noqa: BLE001
            logger.exception("Análise de SPs: falhou ler a aba '%s'", aba_nome)
            avisos.append(f'falhou gravar o que veio da aba "{aba_nome}": {e}')

    # O RECORD ID DO PIPEFY de cada linha do Plano Financeiro (03/10/2026): é o
    # registro que vai no campo "Tipo de Despesa" da SP da folha. Guardado com
    # tipo próprio, sem migração; quem lê as categorias do rateio não o vê.
    if so_obras:
        return {"obras": obras, "categorias": categorias, "avisos": avisos}
    try:
        plano = ler_plano_financeiro()
        com_id = [(l["nome"], l["record_id"]) for l in plano if l["record_id"]]
        if com_id:
            with conexao() as conn:
                conn.execute("DELETE FROM analisesps.referencias_rateio "
                             " WHERE tipo = 'plano_pipefy'")
                conn.executemany(
                    "INSERT INTO analisesps.referencias_rateio (tipo, nome, codigo) "
                    "VALUES ('plano_pipefy', ?, ?) ON CONFLICT (tipo, nome) DO "
                    "UPDATE SET codigo = EXCLUDED.codigo", com_id)
                conn.commit()
    except Exception as e:  # noqa: BLE001 — não derruba as listas do rateio
        # Só no log: quem precisa do Record ID é a prévia dos cards da folha, e
        # ela lê a aba na hora e diz o motivo na tela.
        logger.warning("Análise de SPs: Record ID do Plano Financeiro — %s", e)

    return {"obras": obras, "categorias": categorias, "avisos": avisos}


# Os nomes de coluna da aba "Plano Financeiro" (cabeçalho informado pelo dono em
# 03/10/2026: Record ID | Plano Financeiro | Record ID | Código Omie T | Código
# Omie). Há DOIS "Record ID": vale o PRIMEIRO, o que está ao lado do nome — é o
# registro do Plano Financeiro no Pipefy.
ABA_PLANO_FINANCEIRO = "Plano Financeiro"


# Onde está o Plano Financeiro original: a aba da planilha das SPs o traz por
# IMPORTRANGE desta (informado pelo dono em 03/10/2026). Lida direto quando a aba
# da planilha das SPs não estiver acessível ou não tiver o Record ID.
PLANILHA_PLANO_FINANCEIRO = "1C7MWQmr5uFGWuJ18osUNDapiojVXzQ_GxMMDQqxPsBk"
ABA_PLANO_ORIGINAL = "PlanoFinanceiro"


def ler_plano_financeiro() -> list:
    """`[{'nome', 'record_id', 'codigo_omie'}]` — a aba "Plano Financeiro" da
    planilha das SPs; se ela falhar, a aba "PlanoFinanceiro" da planilha de
    origem. Abas curtas (~200 linhas). Levanta ValueError com os motivos."""
    motivos = []
    for planilha, aba in ((PLANILHA_SPS, ABA_PLANO_FINANCEIRO),
                          (PLANILHA_PLANO_FINANCEIRO, ABA_PLANO_ORIGINAL)):
        try:
            return _ler_plano_de(planilha, aba)
        except ValueError as e:
            motivos.append(str(e))
    raise ValueError(" / ".join(motivos))


def _ler_plano_de(planilha: str, aba: str) -> list:
    try:
        valores = com_retry(_aba(planilha, aba).get_all_values)
    except Exception as e:  # noqa: BLE001
        raise ValueError(_explicar_aba(planilha, aba, e)) from e
    if not valores:
        raise ValueError(f'a aba "{aba}" está vazia.')
    cabecalho = _normalizar_cabecalho(valores[0])
    i_nome = achar_coluna(cabecalho, ["Plano Financeiro", "Categoria"])
    i_id = achar_coluna(cabecalho, ["Record ID", "RecordID"])
    i_omie = achar_coluna(cabecalho, ["Código Omie", "Codigo Omie", "Código Omie T"])
    if i_nome is None or i_id is None:
        raise ValueError(
            f'a aba "{aba}" não tem as colunas "Plano Financeiro" e "Record ID" '
            "(cabeçalho: " + (", ".join(str(c) for c in valores[0]) or "vazio") + ")")

    def celula(linha, i):
        return str(linha[i]).strip() if i is not None and i < len(linha) else ""

    saida = []
    for linha in valores[1:]:
        nome = celula(linha, i_nome)
        if nome:
            saida.append({"nome": nome, "record_id": celula(linha, i_id),
                          "codigo_omie": celula(linha, i_omie)})
    return saida


def plano_pipefy_guardado() -> dict:
    """`{nome: record_id}` — o que a última sincronização guardou."""
    from .db import consultar
    return {nome: codigo for nome, codigo in consultar(
        "SELECT nome, coalesce(codigo, '') FROM analisesps.referencias_rateio "
        " WHERE tipo = 'plano_pipefy'")}


def referencias_rateio() -> dict:
    """As listas que a tela de Ratear oferece, prontas para montar as opções."""
    from .db import consultar
    linhas = consultar(
        "SELECT tipo, nome, coalesce(codigo,'') FROM analisesps.referencias_rateio "
        " ORDER BY tipo, nome")
    saida = {"obras": [], "categorias": []}
    for tipo, nome, codigo in linhas:
        if tipo not in ("obra", "categoria"):
            continue  # 'plano_pipefy' é do lançamento da folha, não do rateio
        chave = "obras" if tipo == "obra" else "categorias"
        saida[chave].append({"nome": nome, "codigo": codigo})
    return saida


# ---------------------------------------------------------------------------
# O RELATÓRIO DO FSIST SUBIDO COMO ARQUIVO
#
# Reclamação do dono em 13/09/2026, e ela é justa: *"Importar relatório FSist —
# e ele diz que vai rodar no sistema? E cadê a opção de incluir o arquivo? Como
# é que ele vai rodar? De onde vai tirar essa informação, se eu não estou nem
# colocando?"*
#
# O botão lia a aba "Relatório FSIST" da planilha de apoio — o fluxo antigo
# dele, de colar o relatório lá. Funciona, e não era o que o nome prometia:
# "importar relatório" pede um arquivo, e não havia onde pôr.
#
# AS DUAS PORTAS FICAM. Colar na aba continua valendo, porque é o hábito da
# equipe; subir o arquivo entra porque é o caminho curto, e porque o relatório
# antigo que ele quer trazer está em arquivo, não na planilha.
#
# E AS DUAS PASSAM PELO MESMO LUGAR: o mesmo mapeamento de colunas
# (`COLUNAS_DAS_NOTAS`), a mesma procura de cabeçalho e a mesma gravação
# (`_gravar_notas`). Um segundo caminho de leitura divergiria no dia em que o
# FSist mudasse uma coluna de nome — e só um dos dois seria corrigido.
# ---------------------------------------------------------------------------

# Teto do arquivo. Um relatório do FSist com um ano de notas tem poucos MB; o
# teto existe porque a instância divide 2 GB com 17 módulos e já morreu de
# falta de memória em julho de 2026.
MAXIMO_RELATORIO = 20 * 1024 * 1024      # 20 MB


class ErroDeRelatorio(RuntimeError):
    """Arquivo recusado, com a mensagem já pronta para a tela."""


def _linhas_do_arquivo(conteudo: bytes, nome: str) -> list:
    """O arquivo vira uma lista de linhas, cada uma uma lista de textos.

    ACEITA OS TRÊS FORMATOS que o FSist exporta — .xlsx, .csv e .txt separado
    por ponto e vírgula. Recusar um deles obrigaria a converter antes, que é
    exatamente o trabalho manual que esta tela existe para tirar."""
    nome = (nome or "").lower()

    if nome.endswith((".xlsx", ".xlsm")):
        import io as _io

        from openpyxl import load_workbook
        try:
            livro = load_workbook(_io.BytesIO(conteudo), read_only=True,
                                  data_only=True)
        except Exception as e:  # noqa: BLE001
            raise ErroDeRelatorio(
                f"não consegui abrir a planilha: {e}") from e
        aba = livro[livro.sheetnames[0]]
        linhas = [["" if c is None else str(c).strip() for c in linha]
                  for linha in aba.iter_rows(values_only=True)]
        livro.close()
        return linhas

    if nome.endswith(".xls"):
        raise ErroDeRelatorio(
            "o formato .xls (Excel antigo) não é aceito. Abra no Excel e "
            'salve como ".xlsx" ou ".csv" antes de subir.')

    # TEXTO. O FSist exporta em português, e por isso a leitura tenta os dois
    # jeitos de escrever acento que aparecem na prática — o arquivo salvo pelo
    # Excel brasileiro não é UTF-8.
    texto = None
    for codificacao in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            texto = conteudo.decode(codificacao)
            break
        except UnicodeDecodeError:
            continue
    if texto is None:
        raise ErroDeRelatorio(
            "não consegui ler o arquivo como texto. Se ele for Excel, "
            'salve como ".xlsx" antes de subir.')

    import csv
    import io as _io

    # O SEPARADOR É DESCOBERTO, não presumido: o Excel brasileiro salva CSV com
    # ponto e vírgula, e o de fora com vírgula. Presumir um dos dois faria o
    # arquivo inteiro virar uma coluna só, e o recado seria "não achei a coluna
    # Chave" — que manda procurar defeito no lugar errado.
    amostra = texto[:4000]
    separador = ";" if amostra.count(";") >= amostra.count(",") else ","
    if amostra.count("\t") > max(amostra.count(";"), amostra.count(",")):
        separador = "\t"
    return [[str(c).strip() for c in linha]
            for linha in csv.reader(_io.StringIO(texto), delimiter=separador)]


def importar_notas_de_arquivo(conteudo: bytes, nome: str) -> dict:
    """Lê um relatório do FSist subido pela tela e grava as notas.

    Mesmo mapeamento de colunas, mesma procura de cabeçalho e mesma gravação da
    leitura pela aba — ver o cabeçalho desta seção."""
    from . import fiscal
    from .db import conexao

    if not conteudo:
        raise ErroDeRelatorio("o arquivo chegou vazio.")
    if len(conteudo) > MAXIMO_RELATORIO:
        raise ErroDeRelatorio(
            f"o arquivo tem {len(conteudo) // (1024 * 1024)} MB e o limite é "
            f"{MAXIMO_RELATORIO // (1024 * 1024)} MB.")

    valores = _linhas_do_arquivo(conteudo, nome)
    if not valores:
        raise ErroDeRelatorio("o arquivo não tem nenhuma linha.")

    # O CABEÇALHO NÃO ESTÁ NA PRIMEIRA LINHA. No relatório do FSist a primeira
    # é o título; procurar a linha que TEM a coluna "Chave" é mais robusto do
    # que fixar o número.
    linha_cab, indices = -1, {}
    for i, linha in enumerate(valores[:10]):
        normalizado = _normalizar_cabecalho(linha)
        achados = {campo: achar_coluna(normalizado, nomes)
                   for campo, nomes in COLUNAS_DAS_NOTAS.items()}
        if all(achados.get(c) is not None
               for c in COLUNAS_OBRIGATORIAS_DAS_NOTAS):
            linha_cab, indices = i, achados
            break

    if linha_cab < 0:
        olhadas = []
        for linha in valores[:3]:
            texto = ", ".join(str(x).strip() for x in linha if str(x).strip())
            if texto:
                olhadas.append(texto[:160])
        raise ErroDeRelatorio(
            'não achei a coluna "Chave" nas primeiras linhas do arquivo. '
            "O que encontrei foi: " + (" | ".join(olhadas) or "(nada)")
            + ". Confira se subiu o relatório certo.")

    avisos = []
    faltando = [c for c, i in indices.items() if i is None]
    if faltando:
        avisos.append("colunas não encontradas (segui sem elas): "
                      + ", ".join(sorted(faltando)))

    def pegar(linha, campo):
        i = indices.get(campo)
        return str(linha[i]).strip() if i is not None and i < len(linha) else ""

    registros, ignoradas = [], 0
    for linha in valores[linha_cab + 1:]:
        chave = fiscal.so_digitos(pegar(linha, "chave"))
        if len(chave) != 44:
            ignoradas += 1
            continue
        emitente_doc = (fiscal.so_digitos(pegar(linha, "emitente_doc"))
                        or fiscal.emitente_da_chave(chave))
        registros.append((
            chave, formatos.para_data(pegar(linha, "emissao")),
            pegar(linha, "numero"), pegar(linha, "serie"), pegar(linha, "tipo"),
            formatos.para_numero(pegar(linha, "valor")),
            pegar(linha, "status"), emitente_doc, pegar(linha, "emitente"),
            pegar(linha, "emitente_uf"),
            fiscal.so_digitos(pegar(linha, "destinatario_doc")),
            pegar(linha, "destinatario"), pegar(linha, "chaves_nfe")))

    if not registros:
        raise ErroDeRelatorio(
            f"achei o cabeçalho, mas nenhuma linha com chave de 44 números "
            f"({ignoradas} linha(s) olhadas). Confira o arquivo.")

    with conexao() as conn:
        cur = conn.execute("SELECT count(*), now() FROM analisesps.notas_fiscais")
        linha = cur.fetchone() or [0, None]
        antes, comeco = linha[0], linha[1]
        cur.close()
        _gravar_notas(conn, registros, origem=ORIGEM_FSIST)
        cur = conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE importada_em >= ?) "
            "  FROM analisesps.notas_fiscais", (comeco,))
        linha = cur.fetchone() or [0, 0]
        depois, tocadas = linha[0], linha[1]
        cur.close()

    novas = depois - antes
    logger.info("Análise de SPs: relatório %r — %d lidas, %d novas, %d "
                "atualizadas, %d ignoradas.", nome, len(registros), novas,
                max(0, tocadas - novas), ignoradas)
    return {"lidas": len(registros), "novas": novas,
            "atualizadas": max(0, tocadas - novas), "ignoradas": ignoradas,
            "avisos": avisos}
