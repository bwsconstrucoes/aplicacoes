# -*- coding: utf-8 -*-
"""
As colunas da tabela de SPs — quais existem, como se chamam, como se mostram.

ESPELHA O `GRID_COLS` DO STREAMLIT, na mesma ordem e com os mesmos rótulos.
A conversão tinha reduzido a tabela a nove colunas; o dono trabalhava com
vinte, e a coluna que falta é sempre a que ele precisava naquele minuto —
Validação, Nº NF, Data Pgt, Responsável, CPF/CNPJ.

CADA PESSOA ESCOLHE O QUE VÊ. Era assim lá (a configuração de tabela ficava
salva na base local), e é assim de novo: a escolha vai para `preferencias`,
com a chave da pessoa. Quem trabalha com pagamento quer Conta e Informação
p/ Pgt; quem confere quer Validação e Autorização. Uma tabela só, com vinte
colunas para todo mundo, não serve a nenhum dos dois.

O `tipo` diz só COMO PINTAR, não o que é o dado: a formatação de data, moeda
e selo vive nos gabaritos, num lugar só, e não repetida em cada `<td>`.
"""
from __future__ import annotations

from collections import namedtuple

Coluna = namedtuple("Coluna", "chave rotulo tipo padrao")

# tipo:
#   texto   — como veio
#   data    — DD/MM/AAAA
#   moeda   — R$ 1.234,56, alinhado à direita
#   id      — o número da SP, que abre o card no Pipefy
#   status  — selo colorido de Status Pgt
#   agend   — selo colorido de Agendamento
#   link    — abre em outra aba quando começa com http
#   alertas — Risco / Cadastro incompleto
#   longo   — texto comprido (a descrição): letra menor e cortado na largura,
#             com o texto inteiro no title. É a única coluna que compete com a
#             tela toda, e por isso tem tratamento próprio.
#
# padrao: o que vem marcado para quem nunca escolheu. O conjunto foi definido
# pelo dono olhando a tela (04/09/2026): entram VALIDAÇÃO — é ela que destrava
# o agendamento, e não vê-la é trabalhar às cegas —, TIPO DE DESPESA e
# DESCRIÇÃO; fica de fora RESPONSÁVEL, que ele não usa no dia a dia. Quem
# quiser qualquer uma das outras acrescenta pelo botão, e a escolha fica
# guardada.
#
# Sobre "Tipo de Despesa": é a classificação de despesa que existe NA SP
# (coluna I da SPsBD). "Categoria de Despesa" no sentido do Omie é outra
# coisa e só aparece na tela de Ratear — ela não é gravada em cada SP.
#
# Sobre "Obra": é o CENTRO DE CUSTO da planilha (coluna H). O cabeçalho usa a
# palavra que o dono usa; a barra de filtros diz "Obra (centro de custo)"
# porque lá cabe, e é ela que faz a ponte com o nome da planilha. A célula
# pode trazer mais de uma obra — ver `consultas.MULTIPLAS_NA_CELULA`.
DEFINICOES = [
    Coluna("id",               "ID",                  "id",      True),
    Coluna("solicitacao_d",    "Data",                "data",    False),
    Coluna("vencimento_d",     "Vencimento",          "data",    True),
    Coluna("credor",           "Credor",              "texto",   True),
    Coluna("descricao",        "Descrição",           "longo",   True),
    Coluna("documento",        "CPF/CNPJ",            "texto",   False),
    Coluna("tipo_despesa",     "Tipo de Despesa",     "texto",   True),
    Coluna("valor_num",        "Valor",               "moeda",   True),
    Coluna("centro_custo",     "Obra",                "texto",   True),
    Coluna("status_pgt",       "Status Pgt",          "status",  True),
    Coluna("status_agend",     "Status Agend",        "agend",   True),
    Coluna("forma_pagamento",  "Forma de Pgt",        "texto",   True),
    Coluna("conta",            "Conta Corrente",      "texto",   True),
    Coluna("validacao",        "Validação",           "texto",   True),
    Coluna("info_pgt",         "Informação p/ Pgt",   "texto",   False),
    Coluna("nf",               "Nº NF",               "texto",   False),
    Coluna("data_pagamento_d", "Data Pgt",            "data",    False),
    Coluna("comprovante",      "Comprovante",         "link",    False),
    # Os anexos do card (coluna Q), um link por anexo — 23/12/2026, para quem
    # entra pelo portal ver o anexo sem abrir a ficha. Fora do padrão.
    Coluna("anexo_link",       "Anexos",              "links",   False),
    Coluna("responsavel",      "Responsável",         "texto",   False),
    Coluna("projeto",          "Projeto",             "texto",   False),
    Coluna("alertas",          "Alertas",             "alertas", True),
]

POR_CHAVE = {c.chave: c for c in DEFINICOES}
CHAVES = [c.chave for c in DEFINICOES]
PADRAO = [c.chave for c in DEFINICOES if c.padrao]

# As colunas de quem entra pelo PORTAL do ERP (23/12/2026): o que serve para
# ACOMPANHAR. Ficam de fora a conta da BWS, o CPF/CNPJ, a informação de
# pagamento (chave Pix) e os alertas de quem trabalha o pagamento.
COLUNAS_DO_PORTAL = ["id", "solicitacao_d", "vencimento_d", "credor", "descricao",
                     "tipo_despesa", "valor_num", "centro_custo", "status_pgt",
                     "status_agend", "forma_pagamento", "data_pagamento_d", "nf",
                     "comprovante", "anexo_link"]

# A chave da preferência. Fica aqui, e não solta numa tela, para o dia em que
# houver uma segunda tabela configurável.
PREFERENCIA = "colunas_tabela"


def escolhidas(guardado, definicoes=None, na_ordem_guardada=False) -> list:
    """As colunas que esta pessoa vê, na ordem fixa da tabela.

    `guardado` é o que veio das preferências — pode ser lixo, de uma versão
    anterior ou de um erro. Nada aqui pode derrubar a tela por causa disso:
    o que não se reconhece é ignorado, e uma escolha vazia volta ao padrão.
    Tabela sem coluna nenhuma não é uma escolha, é um acidente.

    COLUNA NOVA APARECE PARA QUEM JÁ TINHA ESCOLHIDO. Este é o defeito que o
    dono sentiu: a Obra entrou nas colunas padrão em 05/09, mas quem já tinha
    uma escolha guardada continuou sem ela — a escolha antiga simplesmente não
    mencionava uma coluna que ainda não existia, e o programa lia isso como
    "ele não quer". Uma coluna acrescentada depois ficava invisível para
    sempre, e sem nenhuma pista de que existia.

    A correção guarda, junto com a escolha, QUAIS COLUNAS EXISTIAM na hora de
    escolher. O que nasceu depois disso e é padrão entra sozinho; o que a
    pessoa tirou de propósito continua fora, porque estava entre as conhecidas.

    Para uma escolha antiga, que não diz o que conhecia, o desempate é: as
    colunas padrão que estiverem faltando voltam, uma vez. Custa um clique a
    quem tinha escondido alguma de propósito; a alternativa era deixar a Obra
    invisível para quem mais precisa dela."""
    # Outra tabela configurável (o Faturamento, 09/10/2026) passa as suas.
    definicoes = definicoes or DEFINICOES
    por_chave = {c.chave: c for c in definicoes}
    padrao = [c.chave for c in definicoes if c.padrao]
    conhecidas = None
    if isinstance(guardado, dict):
        bruto = guardado.get("conhecidas")
        if isinstance(bruto, list):
            conhecidas = {str(c) for c in bruto}
        guardado = guardado.get("colunas")

    if not isinstance(guardado, list):
        return [por_chave[c] for c in padrao]
    marcadas = {str(c) for c in guardado if str(c) in por_chave}
    if not marcadas:
        return [por_chave[c] for c in padrao]

    if conhecidas is None:
        # Escolha antiga: não dá para saber o que ela conhecia. Repõe o padrão
        # que falta — ver o parágrafo acima.
        marcadas |= {c for c in padrao if c not in marcadas}
    else:
        marcadas |= {c for c in padrao if c not in conhecidas}

    # A ORDEM é a da definição, nunca a da escolha: a tabela tem de ficar
    # sempre com a mesma cara, senão cada pessoa lê num lugar diferente.
    #
    # EXCEÇÃO, a pedido (10/10/2026 — Faturamento: *"não sei se pode talvez
    # reordenar elas"*): com `na_ordem_guardada`, vale a ordem que a pessoa
    # deixou; coluna nova (que ela ainda não ordenou) entra no fim.
    if na_ordem_guardada:
        ordem = [str(c) for c in guardado if str(c) in marcadas]
        ordem = list(dict.fromkeys(ordem))
        resto = [c.chave for c in definicoes if c.chave in marcadas and c.chave not in ordem]
        return [por_chave[c] for c in ordem + resto]
    return [c for c in definicoes if c.chave in marcadas]


def para_guardar(chaves, definicoes=None) -> dict:
    """O que vai para as preferências: a escolha E o que existia na hora.

    Sem a segunda parte, uma coluna criada amanhã ficaria invisível para todo
    mundo que já escolheu hoje — ver `escolhidas`."""
    validas = [c.chave for c in (definicoes or DEFINICOES)]
    return {"colunas": [str(c) for c in chaves if str(c) in validas],
            "conhecidas": validas}


# A coluna que mais atrapalha quando não se quer ela: comprida, e no meio da
# tabela. Ganha um botão próprio de mostrar/esconder, ao lado da lista de
# colunas — abrir a lista inteira para tirar uma coluna só é caro demais para
# uma coisa que se faz dez vezes por dia.
ALTERNAVEL = "descricao"
