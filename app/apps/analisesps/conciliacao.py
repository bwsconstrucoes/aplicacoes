# -*- coding: utf-8 -*-
"""
A CONCILIAÇÃO BANCÁRIA — o controle paralelo que hoje vive numa planilha.

Pedido do dono em 24/09/2026. Ele mantém, há anos, uma planilha "Controle de
Conciliação" com uma aba por conta: cola o extrato do banco, marca o que já
bateu no OMIE, e anota pendência. A conciliação de verdade continua no OMIE —
esta é a visão dele, que ele considera mais legível, e o lugar onde cabe a
ANOTAÇÃO, que o OMIE não tem.

⚠️ ISTO NÃO É UM SEGUNDO RAZÃO. Aqui não se lança nada: só entra o que o banco
diz (o OFX) ou o que já estava na planilha. O que a pessoa faz é MARCAR e
ANOTAR. Confundir os dois papéis faria o sistema virar uma fonte de verdade
paralela ao OMIE, que é exatamente o que ninguém quer manter.

⚠️ TUDO AQUI TEM DE SOBREVIVER À MIGRAÇÃO NÃO APLICADA. O código sobe para o
Render antes de o dono apertar "Aplicar atualizações do banco" — e uma tela
que estoure nesse intervalo derruba a confiança na publicação inteira. Por
isso toda leitura passa por `_pronto()`.
"""
from __future__ import annotations

import logging
import re
from decimal import Decimal

logger = logging.getLogger("analisesps.conciliacao")

# Quantas linhas a tela mostra de uma vez. A conciliação se faz olhando uma
# conta num período — não varrendo 60 mil linhas. 200 desde 02/10/2026, pedido
# do dono: *"exibir os últimos 200 lançamentos"*.
POR_PAGINA = 500

# O teto de linhas de um arquivo só. Um OFX de um ano tem alguns milhares.
MAX_LINHAS_POR_ARQUIVO = 20000
# As listas da conferência (o que entra e o que sobra aqui), inteiras até
# este teto — antes eram 15 linhas (14/10/2026: "você não está vendo o que
# está colocando").
MAX_SO_AQUI_NA_TELA = 1000


class ErroDaConciliacao(RuntimeError):
    """Falha com mensagem pronta para a tela."""


def _pronto() -> bool:
    """A migração 019 já rodou? Enquanto não, a tela avisa em vez de estourar."""
    from .db import consultar_um
    try:
        consultar_um("SELECT 1 FROM analisesps.conciliacao_conta LIMIT 1")
        return True
    except Exception:  # noqa: BLE001 — tabela ainda não existe é estado normal
        return False


def estado() -> dict:
    """O que a tela precisa saber antes de desenhar qualquer coisa."""
    if not _pronto():
        return {"pronto": False, "contas": 0, "linhas": 0}
    from .db import consultar_um
    linha = consultar_um(
        "SELECT (SELECT count(*) FROM analisesps.conciliacao_conta WHERE ativa), "
        "       (SELECT count(*) FROM analisesps.conciliacao_extrato)")
    return {"pronto": True, "contas": int((linha or (0, 0))[0] or 0),
            "linhas": int((linha or (0, 0))[1] or 0)}


# ---------------------------------------------------------------------------
# AS CONTAS
# ---------------------------------------------------------------------------
def contas(so_ativas: bool = True) -> list[dict]:
    """As contas cadastradas, na ordem em que o dono quer vê-las."""
    if not _pronto():
        return []
    from .db import consultar
    onde = " WHERE ativa" if so_ativas else ""
    # ⚠️ AS DUAS COLUNAS DO SALDO INICIAL SÃO DA MIGRAÇÃO 020, e o código sobe
    # antes de o botão ser apertado. Pedi-las direto derrubaria a tela inteira
    # nesse intervalo — por isso a consulta tem duas formas.
    from .db import tem_coluna
    tem_saldo = tem_coluna("conciliacao_conta", "saldo_inicial")
    tem_omie = tem_coluna("conciliacao_conta", "omie_conta_corrente")
    extra = (", saldo_inicial, saldo_inicial_em" if tem_saldo
             else ", 0 AS saldo_inicial, NULL AS saldo_inicial_em")
    extra += (", omie_conta_corrente" if tem_omie
              else ", NULL AS omie_conta_corrente")
    # ⚠️ O FORNECEDOR DO OMIE É DA MIGRAÇÃO 025, e vale a mesma regra: o código
    # sobe antes de o botão ser apertado, então a coluna pode ainda não existir.
    tem_fornecedor = tem_coluna("conciliacao_conta", "omie_fornecedor")
    extra += (", omie_fornecedor" if tem_fornecedor
              else ", NULL AS omie_fornecedor")
    # A OBRA DOS MOVIMENTOS DE CONTA CORRENTE (migração 045), mesma proteção.
    extra += (", omie_departamento"
              if tem_coluna("conciliacao_conta", "omie_departamento")
              else ", '' AS omie_departamento")
    linhas = consultar(
        "SELECT id, nome, banco, agencia, numero, ofx_bankid, ofx_acctid, "
        f"       aba_planilha, ativa, ordem, observacao{extra} "
        f"  FROM analisesps.conciliacao_conta{onde} "
        " ORDER BY ordem, lower(nome)")
    nomes = ["id", "nome", "banco", "agencia", "numero", "ofx_bankid",
             "ofx_acctid", "aba_planilha", "ativa", "ordem", "observacao",
             "saldo_inicial", "saldo_inicial_em", "omie_conta_corrente",
             "omie_fornecedor", "omie_departamento"]
    return [dict(zip(nomes, linha)) for linha in linhas]


def gravar_conta(dados: dict, quem: str = "") -> int:
    """Cria ou atualiza uma conta. Devolve o id."""
    nome = str(dados.get("nome") or "").strip()
    if not nome:
        raise ErroDaConciliacao("A conta precisa de um nome.")
    from .db import conexao

    campos = {
        "nome": nome,
        "banco": str(dados.get("banco") or "").strip(),
        "agencia": str(dados.get("agencia") or "").strip(),
        "numero": str(dados.get("numero") or "").strip(),
        "ofx_bankid": _so_digitos(dados.get("ofx_bankid")),
        "ofx_acctid": str(dados.get("ofx_acctid") or "").strip(),
        "aba_planilha": str(dados.get("aba_planilha") or "").strip(),
        "observacao": str(dados.get("observacao") or "").strip(),
        "ordem": int(dados.get("ordem") or 0),
        "ativa": bool(dados.get("ativa", True)),
    }
    from .formatos import para_data, para_numero
    saldo = para_numero(str(dados.get("saldo_inicial") or "").strip())
    campos["saldo_inicial"] = saldo if saldo is not None else Decimal("0")
    campos["saldo_inicial_em"] = para_data(
        str(dados.get("saldo_inicial_em") or "").strip())
    bruto_omie = re.sub(r"\D", "", str(dados.get("omie_conta_corrente") or ""))
    campos["omie_conta_corrente"] = int(bruto_omie) if bruto_omie else None
    # ⚠️ QUEM COBRA A TARIFA É O BANCO DESTA CONTA. Por isso o fornecedor do
    # OMIE mora aqui, e não no tipo de movimento — pedido do dono em
    # 25/09/2026, depois de ver a tarifa do BD 50024 ser recusada.
    bruto_forn = re.sub(r"\D", "", str(dados.get("omie_fornecedor") or ""))
    campos["omie_fornecedor"] = int(bruto_forn) if bruto_forn else None
    # ⚠️ A OBRA DOS MOVIMENTOS TAMBÉM É DA CONTA (dono, 02/10/2026): o tipo é
    # genérico e vale para todas as contas; a obra no tipo apropriaria errado.
    campos["omie_departamento"] = str(dados.get("omie_departamento") or "").strip()
    conta_id = dados.get("id")
    from .db import tem_coluna
    with conexao() as con:
        if conta_id:
            saldo_sql = (", saldo_inicial=?, saldo_inicial_em=?"
                         if tem_coluna("conciliacao_conta", "saldo_inicial")
                         else "")
            extras = ((campos["saldo_inicial"], campos["saldo_inicial_em"])
                      if saldo_sql else ())
            if tem_coluna("conciliacao_conta", "omie_conta_corrente"):
                saldo_sql += ", omie_conta_corrente=?"
                extras += (campos["omie_conta_corrente"],)
            if tem_coluna("conciliacao_conta", "omie_fornecedor"):
                saldo_sql += ", omie_fornecedor=?"
                extras += (campos["omie_fornecedor"],)
            if tem_coluna("conciliacao_conta", "omie_departamento"):
                saldo_sql += ", omie_departamento=?"
                extras += (campos["omie_departamento"],)
            con.execute(
                "UPDATE analisesps.conciliacao_conta SET nome=?, banco=?, "
                "       agencia=?, numero=?, ofx_bankid=?, ofx_acctid=?, "
                f"       aba_planilha=?, observacao=?, ordem=?, ativa=?{saldo_sql} "
                " WHERE id=?",
                (campos["nome"], campos["banco"], campos["agencia"],
                 campos["numero"], campos["ofx_bankid"], campos["ofx_acctid"],
                 campos["aba_planilha"], campos["observacao"], campos["ordem"],
                 campos["ativa"]) + extras + (int(conta_id),))
            con.commit()
            logger.info("Conciliação: %s alterou a conta %s.", quem or "?", nome)
            return int(conta_id)
        # ⚠️ O SALDO INICIAL TAMBÉM NA CRIAÇÃO, e não só na alteração. Ele
        # ficou de fora na primeira versão, e o resultado era pior do que não
        # existir: o campo aceitava o número, a tela dizia que gravou, e o
        # saldo continuava sem bater — sem nada apontando onde se perdeu.
        com_saldo = tem_coluna("conciliacao_conta", "saldo_inicial")
        colunas_saldo = ", saldo_inicial, saldo_inicial_em" if com_saldo else ""
        marcas_saldo = ", ?, ?" if com_saldo else ""
        extras = ((campos["saldo_inicial"], campos["saldo_inicial_em"])
                  if com_saldo else ())
        if tem_coluna("conciliacao_conta", "omie_conta_corrente"):
            colunas_saldo += ", omie_conta_corrente"
            marcas_saldo += ", ?"
            extras += (campos["omie_conta_corrente"],)
        # ⚠️ TAMBÉM NA CRIAÇÃO, e não só na alteração — foi o defeito do saldo
        # inicial, que aceitava o número na tela e não gravava. Uma vez basta.
        if tem_coluna("conciliacao_conta", "omie_fornecedor"):
            colunas_saldo += ", omie_fornecedor"
            marcas_saldo += ", ?"
            extras += (campos["omie_fornecedor"],)
        if tem_coluna("conciliacao_conta", "omie_departamento"):
            colunas_saldo += ", omie_departamento"
            marcas_saldo += ", ?"
            extras += (campos["omie_departamento"],)
        cur = con.execute(
            "INSERT INTO analisesps.conciliacao_conta "
            "  (nome, banco, agencia, numero, ofx_bankid, ofx_acctid, "
            f"   aba_planilha, observacao, ordem, ativa{colunas_saldo}) "
            f"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?{marcas_saldo}) RETURNING id",
            (campos["nome"], campos["banco"], campos["agencia"],
             campos["numero"], campos["ofx_bankid"], campos["ofx_acctid"],
             campos["aba_planilha"], campos["observacao"], campos["ordem"],
             campos["ativa"]) + extras)
        novo = cur.fetchone()[0]
        con.commit()
    logger.info("Conciliação: %s criou a conta %s.", quem or "?", nome)
    return int(novo)


def _so_digitos(valor) -> str:
    import re
    return re.sub(r"\D", "", str(valor or ""))


# ---------------------------------------------------------------------------
# EXCLUIR UMA CONTA E TUDO DELA (29/12/2026)
#
# O dono: *"tem uma conta que eu coloquei, mas depois eu desisti de manter ela
# aqui dentro (…) tem como excluir a conta e as informações dela?"*
#
# ⚠️ NÃO TEM VOLTA. Por isso: a tela mostra ANTES quanto vai sumir (linhas,
# conciliadas, lançadas no OMIE, extratos, Auditoria), pede o NOME da conta
# digitado, e tudo sai numa transação só — ou sai tudo, ou nada.
#
# O que NÃO é desfeito: o que já foi lançado no OMIE a partir desta conta fica
# no OMIE (aqui só some o registro de que foi lançado). As linhas de OUTRAS
# contas que apontavam esta como destino de transferência ficam, sem o destino.
# ---------------------------------------------------------------------------
# A ordem respeita as amarras entre as tabelas: filho antes do pai.
TABELAS_DA_AUDITORIA = [
    "auditoria_casamento",       # os itens saem junto (ON DELETE CASCADE)
    "auditoria_pendencia", "auditoria_mes", "auditoria_dia",
    "auditoria_indisponivel", "auditoria_tarefa",
    "auditoria_omie", "auditoria_omie_leitura",
    "auditoria_banco", "auditoria_banco_bruto", "auditoria_arquivo",
    "auditoria_ancora", "auditoria_conta",
]


def _tabela_existe(nome: str) -> bool:
    from .db import consultar_um
    try:
        return bool(consultar_um("SELECT to_regclass(?)", (f"analisesps.{nome}",))[0])
    except Exception:  # noqa: BLE001 — na dúvida, como se não existisse
        return False


def o_que_a_exclusao_apaga(conta_id: int) -> dict:
    """Quanto some se esta conta for excluída — para a tela mostrar antes."""
    from .db import consultar_um, tem_coluna
    conta = next((c for c in contas(so_ativas=False) if c["id"] == int(conta_id)), None)
    if not conta:
        raise ErroDaConciliacao("Conta não encontrada.")
    linhas, conciliadas, no_omie = consultar_um(
        "SELECT count(*), count(*) FILTER (WHERE conciliado), "
        "       count(*) FILTER (WHERE coalesce(omie_situacao,'') IN ('gravado','sem_baixa')) "
        "  FROM analisesps.conciliacao_extrato WHERE conta_id = ?", (int(conta_id),))
    arquivos = consultar_um("SELECT count(*) FROM analisesps.conciliacao_arquivo "
                            " WHERE conta_id = ?", (int(conta_id),))[0]
    apontadas = consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato "
        " WHERE conta_par_id = ? AND conta_id <> ?", (int(conta_id), int(conta_id)))[0] \
        if tem_coluna("conciliacao_extrato", "conta_par_id") else 0
    auditoria = 0
    for tabela in ("auditoria_banco", "auditoria_omie"):
        if _tabela_existe(tabela):
            auditoria += consultar_um(f"SELECT count(*) FROM analisesps.{tabela} "
                                      " WHERE conta_id = ?", (int(conta_id),))[0]
    rodando = (consultar_um(
        "SELECT count(*) FROM analisesps.auditoria_tarefa "
        " WHERE conta_id = ? AND situacao = 'rodando'", (int(conta_id),))[0]
        if _tabela_existe("auditoria_tarefa") else 0)
    return {"conta": {"id": conta["id"], "nome": conta["nome"], "banco": conta.get("banco", "")},
            "linhas": linhas, "conciliadas": conciliadas, "lancadas_omie": no_omie,
            "arquivos": arquivos, "auditoria": auditoria,
            "apontadas_por_outras": apontadas, "auditoria_rodando": rodando}


def _mesmo_nome(a, b) -> bool:
    return " ".join(str(a or "").split()).upper() == " ".join(str(b or "").split()).upper()


def excluir_conta(conta_id: int, nome_digitado: str, quem: str = "") -> dict:
    """Apaga a conta e tudo dela, numa transação. Devolve o que foi apagado."""
    from .db import conexao, tem_coluna
    resumo = o_que_a_exclusao_apaga(conta_id)
    if not _mesmo_nome(nome_digitado, resumo["conta"]["nome"]):
        raise ErroDaConciliacao(
            f'Para excluir, digite o nome da conta exatamente: "{resumo["conta"]["nome"]}".')
    if resumo["auditoria_rodando"]:
        raise ErroDaConciliacao(
            "A Auditoria está trabalhando nesta conta agora. Espere terminar "
            "(ou pare a tarefa na tela da Auditoria) e tente de novo.")
    cid = int(conta_id)
    with conexao() as con:
        if tem_coluna("conciliacao_extrato", "conta_par_id"):
            con.execute("UPDATE analisesps.conciliacao_extrato SET conta_par_id = NULL "
                        " WHERE conta_par_id = ? AND conta_id <> ?", (cid, cid))
        for tabela in TABELAS_DA_AUDITORIA:
            if _tabela_existe(tabela):
                con.execute(f"DELETE FROM analisesps.{tabela} WHERE conta_id = ?", (cid,))
        con.execute("DELETE FROM analisesps.conciliacao_extrato WHERE conta_id = ?", (cid,))
        con.execute("DELETE FROM analisesps.conciliacao_arquivo WHERE conta_id = ?", (cid,))
        con.execute("DELETE FROM analisesps.conciliacao_conta WHERE id = ?", (cid,))
        con.commit()
    logger.warning("Conciliação: conta %s (%s) EXCLUÍDA por %s — %s linha(s), %s "
                   "extrato(s), %s da Auditoria, %s lançada(s) no OMIE (ficam lá)",
                   cid, resumo["conta"]["nome"], quem or "?", resumo["linhas"],
                   resumo["arquivos"], resumo["auditoria"], resumo["lancadas_omie"])
    return resumo


def conta_do_extrato(bankid: str, acctid: str) -> dict | None:
    """De qual conta é este arquivo? — respondido pelo próprio arquivo.

    ⚠️ A COMPARAÇÃO DA CONTA IGNORA PONTUAÇÃO E ZEROS À ESQUERDA. O mesmo
    banco escreve "0007011-4" num arquivo e "70114" no outro, e um cadastro
    que só casasse por igualdade exata mandaria o dono escolher a conta na
    mão — justo o que ele pediu para não ter de fazer.
    """
    if not _pronto():
        return None
    # ⚠️ ZERO À ESQUERDA CAI DOS DOIS LADOS, banco e conta. O Bradesco manda
    # "237" num arquivo e "0237" no outro, e a conta vem ora "0007011-4", ora
    # "70114". Comparar cru faria o sistema perguntar de qual conta é o
    # arquivo — que é exatamente o que o dono pediu para não ter de responder.
    alvo_banco = _so_digitos(bankid).lstrip("0")
    alvo_conta = _so_digitos(acctid).lstrip("0")
    if not alvo_conta:
        return None
    outros = _outros_numeros()
    for conta in contas(so_ativas=False):
        # O jeito do cadastro e os OUTROS jeitos já confirmados (migração 050).
        pares = [(_so_digitos(conta["ofx_bankid"]).lstrip("0"),
                  _so_digitos(conta["ofx_acctid"]).lstrip("0"))]
        pares += outros.get(conta["id"], [])
        for guardado_banco, guardada in pares:
            if alvo_banco and guardado_banco and guardado_banco != alvo_banco:
                continue
            if guardada and guardada == alvo_conta:
                return conta
    return None


def _par(bankid, acctid) -> tuple:
    return (_so_digitos(bankid).lstrip("0"), _so_digitos(acctid).lstrip("0"))


def _outros_numeros() -> dict:
    """`{conta_id: [(banco, conta)]}` — os outros jeitos de o extrato escrever
    cada conta (050). Vazio sem a migração."""
    from .db import consultar, tem_coluna
    if not tem_coluna("conciliacao_conta", "ofx_outros"):
        return {}
    saida: dict = {}
    for conta_id, texto in consultar(
            "SELECT id, ofx_outros FROM analisesps.conciliacao_conta "
            " WHERE ofx_outros <> ''"):
        for item in str(texto or "").split(","):
            banco, _, numero = item.strip().partition(":")
            if numero:
                saida.setdefault(conta_id, []).append((banco, numero))
    return saida


# ---------------------------------------------------------------------------
# CONFERIR ANTES DE GRAVAR — o pedido mais específico do dono
#
# *"Eu quero, digamos que eu estou numa dúvida, um extrato antigo, eu jogar um
# OFX e o sistema me dizer: ó, esse OFX aqui, todos os lançamentos já estavam
# registrados desse período. Ou então: nesse OFX tinha um lançamento no dia tal
# que não estava lançado."*
#
# ⚠️ POR ISSO CONFERIR E GRAVAR SÃO DUAS COISAS, e a tela chama as duas em
# ordem. Um botão só, que grava enquanto conta o que fez, responderia à
# pergunta DEPOIS de ter agido — e aí a resposta "estava tudo lá" não teria
# como ser verificada, porque ela mesma teria mudado o mundo.
# ---------------------------------------------------------------------------
def conferir(conta_id: int, lido) -> dict:
    """O que este arquivo traz de novo para esta conta. NÃO grava nada.

    Devolve as linhas separadas em `novas` e `ja_estavam`, mais o que sobra do
    lado de cá: as linhas que ESTE sistema tem no período do arquivo e que o
    arquivo NÃO traz. Essa terceira lista é a que acusa linha digitada errada
    ou lançamento que o banco estornou.
    """
    from .db import consultar
    from .conciliacao_ofx import (descricao_da_linha, documento_da_linha,
                                  marcas_do_arquivo)

    if len(lido.lancamentos) > MAX_LINHAS_POR_ARQUIVO:
        raise ErroDaConciliacao(
            f"O arquivo tem {len(lido.lancamentos)} lançamentos, acima do teto "
            f"de {MAX_LINHAS_POR_ARQUIVO}. Traga por períodos menores.")

    # ⚠️ ANTES DE COMPARAR, AS IDENTIDADES DO BANCO TÊM DE ESTAR NA REGRA DE
    # HOJE. Até 29/09/2026 a identidade era o FITID, e o FITID do Bradesco é um
    # contador de arquivo (ver `conciliacao_ofx.identidade_da_linha`). Comparar
    # um arquivo novo com identidades antigas daria exatamente o que o dono
    # viu: "53 já estavam aqui" com 36 delas faltando. Isto não cria, não
    # apaga e não altera linha nenhuma — só refaz o índice delas; e depois da
    # primeira vez não encontra nada para fazer.
    refazer_identidades(conta_id)

    # ⚠️ O QUE É ANTERIOR AO INÍCIO DA CONCILIAÇÃO DESTA CONTA NÃO ENTRA
    # (14/10/2026): a conciliação vale do dia seguinte ao saldo inicial em
    # diante. Entrar não mudaria o saldo, mas encheria a lista de "novos" que
    # ninguém vai conferir. A tela diz quantos ficaram de fora.
    conta_do_inicio = next((c for c in contas(so_ativas=False)
                            if c["id"] == int(conta_id)), None) or {}
    inicio = conta_do_inicio.get("saldo_inicial_em")
    anteriores = [l for l in lido.lancamentos if inicio and l.data and l.data <= inicio]
    if anteriores:
        from dataclasses import replace
        from datetime import timedelta
        ficam = [l for l in lido.lancamentos if not (l.data and l.data <= inicio)]
        datas = [l.data for l in ficam if l.data]
        lido = replace(lido, lancamentos=ficam,
                       periodo_ini=max(lido.periodo_ini or inicio, inicio + timedelta(days=1))
                       if datas else lido.periodo_ini,
                       transacoes_no_arquivo=max(0, lido.transacoes_no_arquivo - len(anteriores)))

    # ⚠️ NÃO É UM DICIONÁRIO POR MARCA. Era — e duas linhas iguais caíam na
    # mesma chave, viravam uma, e a diferença era contada como "já estava".
    # `marcas_do_arquivo` numera as repetições, então nunca há duas iguais.
    marcadas = marcas_do_arquivo(conta_id, lido.lancamentos)
    por_impressao = dict(marcadas)
    assert len(por_impressao) == len(marcadas), "duas linhas com a mesma marca"

    ja = set()
    if por_impressao and _pronto():
        marcas = list(por_impressao)
        # Em blocos: uma cláusula IN com dez mil marcas é recusada por
        # tamanho, e o arquivo grande é justamente o caso de dúvida antiga.
        for i in range(0, len(marcas), 500):
            bloco = marcas[i:i + 500]
            achadas = consultar(
                "SELECT impressao FROM analisesps.conciliacao_extrato "
                f" WHERE conta_id = ? AND impressao IN ({','.join(['?'] * len(bloco))})",
                tuple([conta_id] + bloco))
            ja.update(linha[0] for linha in achadas)

    novas = [(marca, lanc) for marca, lanc in por_impressao.items()
             if marca not in ja]

    # ⚠️ O RELATÓRIO MENTIA, E FOI O DONO QUEM ACHOU — 24/09/2026:
    #
    #   *"A leitura disse que nada no extrato havia sido importado, mas veja:
    #   01/09/2026 PAGTO ELETRON COBRANCA 1423835099 −3.313,21 (…) e a
    #   importação da planilha tem essa mesma linha."*
    #
    # As duas ESTAVAM certas e a conferência é que errava. A linha da planilha
    # tem uma identidade própria (sem FITID); a do OFX tem outra. Olhando só a
    # identidade, a conferência via "não existe" e contava como NOVA — quando
    # na gravação ela seria ADOTADA, não criada.
    #
    # Ou seja: o número estava errado, o resultado final não. Mas um relatório
    # que diz "47 novos" e grava 3 destrói a confiança na tela inteira — e é
    # justamente esta tela que existe para responder "o que falta importar?".
    #
    # Agora a conferência procura também as linhas da planilha que serão
    # adotadas, e as conta À PARTE: nem "novas" nem "já estavam", porque são
    # uma terceira coisa — linhas que existem e vão ganhar a identidade do
    # banco.
    adotaveis = _adotaveis_da_planilha(conta_id, [l for _m, l in novas])
    # ⚠️ AS DUAS LISTAS SAEM SEPARADAS, E AS DUAS VÃO PARA A GRAVAÇÃO. Na
    # primeira versão disto eu tirei as adotáveis de `novas` e esqueci que é
    # `novas` que a gravação percorre — o resultado foi que elas deixaram de
    # ser adotadas: nem entravam, nem eram reconhecidas. Os testes pegaram.
    para_adotar = [(marca, lanc) for marca, lanc in novas
                   if id(lanc) in adotaveis]
    novas = [(marca, lanc) for marca, lanc in novas
             if id(lanc) not in adotaveis]

    # O outro lado: o que temos no período e o arquivo não traz.
    #
    # ⚠️ AS QUE VÃO SER ADOTADAS NÃO ENTRAM AQUI — e foi o dono quem viu, em
    # 25/09/2026: as MESMAS 110 linhas apareciam como "já estão aqui vindas da
    # planilha" e, logo abaixo, como "estão aqui e NÃO vêm neste extrato".
    #
    # O motivo: esta consulta compara pela IMPRESSÃO, que é a identidade do
    # arquivo do banco. A linha que veio da planilha tem identidade própria e
    # nunca casa com nenhuma impressão do OFX — então toda linha adotada caía
    # na lista das sumidas. As duas listas usavam réguas diferentes para a
    # mesma pergunta.
    #
    # Esta lista existe para acusar linha digitada errada ou lançamento
    # estornado pelo banco. Encher ela com as linhas que o próprio arquivo
    # está reconhecendo faz o oposto: esconde as poucas de verdade no meio de
    # centenas de falsas, e ninguém lê a lista de novo.
    so_aqui = []
    if lido.periodo_ini and lido.periodo_fim and _pronto():
        serao_adotadas = set(adotaveis.values())
        linhas = consultar(
            "SELECT id, data, descricao, valor, origem, conciliado, documento "
            "  FROM analisesps.conciliacao_extrato "
            " WHERE conta_id = ? AND data >= ? AND data <= ? "
            "   AND impressao <> ALL(?) AND " + _so_o_que_vale() +
            " ORDER BY data, id",
            (conta_id, lido.periodo_ini, lido.periodo_fim,
             list(por_impressao) or [""]))
        # ⚠️ "REPETIDA" É A LINHA QUE ESTÁ AQUI A MAIS. O arquivo traz a mesma
        # transação (mesmo dia, valor, histórico e documento) MENOS vezes do
        # que há no banco — sobra uma, e a sobra é o que a identidade por FITID
        # duplicou até 29/09/2026 (os PIX de 146,00 e 4.616,22 que o dono viu em
        # dobro). É apontada, não apagada: apagar é decisão dele, pelo × da
        # linha.
        conteudos = {(l.data, Decimal(l.valor), descricao_da_linha(l).strip(),
                      documento_da_linha(l).strip()) for l in lido.lancamentos}
        so_aqui = []
        # Os dias em que o ARQUIVO tem alguma linha. Sobra num dia em que o
        # arquivo não traz nada pode ser sobra mesmo — ou um pedaço que o
        # banco não pôs no arquivo. A tela marca, para a pessoa olhar antes.
        dias_do_arquivo = {l.data for l in lido.lancamentos if l.data}
        for linha in linhas:
            if linha[0] in serao_adotadas:
                continue
            item = dict(zip(["id", "data", "descricao", "valor", "origem",
                             "conciliado", "documento"], linha))
            item["dia_vazio"] = item["data"] not in dias_do_arquivo
            item["repetida"] = (
                item["origem"] == "ofx"
                and (item["data"], Decimal(item["valor"]),
                     (item["descricao"] or "").strip(),
                     (item["documento"] or "").strip()) in conteudos)
            so_aqui.append(item)

    # ⚠️ E O AVISO QUE FALTAVA: linha da planilha PRESA com um FITID antigo.
    # Ela não é reconhecida pela identidade (que é de outro arquivo, às vezes
    # de um arquivo já apagado) nem pode ser adotada (a adoção exige FITID
    # vazio) — então o extrato a cria de novo, em duplicidade. Era o que o dono
    # via como "0 já estavam e 1006 são novos". Ver `presas_da_planilha`.
    presas = presas_da_planilha(conta_id, [l for _m, l in novas])
    # E o outro motivo possível para a mesma linha não ser reconhecida: ela
    # está aqui com o sinal contrário. Não adota (ver a função), mas avisa.
    sinal_trocado = sinal_trocado_na_planilha(conta_id, [l for _m, l in novas])

    aplicacoes = list(getattr(lido, "aplicacoes", ()) or ())
    return {
        "aplicacoes_total": len(aplicacoes),
        "aplicacoes_soma": sum((l.valor for l in aplicacoes), Decimal("0")),
        "anteriores_total": len(anteriores),
        "inicio": inicio,
        "baixado_em": getattr(lido, "baixado_em", None),
        "sinal_trocado": sinal_trocado,
        "conta_id": conta_id,
        "presas": presas,
        "periodo_ini": lido.periodo_ini,
        "periodo_fim": lido.periodo_fim,
        "saldo": lido.saldo,
        "saldo_em": lido.saldo_em,
        "lidas": len(lido.lancamentos),
        # ⚠️ O ARQUIVO TINHA QUANTAS, E EU RECONHECI QUANTAS. Em 28/09/2026 um
        # extrato de 211 transações entrou com 4 e a tela disse "li 4" com ar de
        # tudo certo. Enquanto os dois números baterem, isto não aparece; quando
        # não baterem, a tela grita — porque extrato que perde linha e não avisa
        # deixa o saldo errado sem ninguém saber por quê.
        "transacoes_no_arquivo": getattr(lido, "transacoes_no_arquivo", 0),
        "descartadas_na_leitura": max(
            0, getattr(lido, "transacoes_no_arquivo", 0) - len(lido.lancamentos)),
        "novas": novas,
        "para_adotar": para_adotar,
        "adotaveis": len(para_adotar),
        "ja_estavam": len(lido.lancamentos) - len(novas) - len(para_adotar),
        "so_aqui": so_aqui,
        "arquivo_repetido": _arquivo_ja_veio(lido.impressao),
    }


def _adotaveis_da_planilha(conta_id: int, lancamentos: list) -> dict:
    """Quais destes lançamentos já existem, vindos da planilha.

    Devolve `{id(objeto): id da linha no banco}` — a mesma regra de
    `_adotar_linha_da_planilha` (data e valor exato), feita aqui só para
    CONFERIR, sem escrever nada.

    ⚠️ DEVOLVE TAMBÉM A LINHA DO BANCO QUE CASOU, e isso não é detalhe: sem
    esse número, quem confere não consegue tirar a linha adotada da lista do
    "está aqui e não veio no extrato". Foi exatamente o que o dono viu em
    25/09/2026 — as MESMAS 110 linhas apareciam como adotadas da planilha e,
    logo abaixo, como sumidas do extrato. Ver a mesma linha nos dois lugares
    faz a tela inteira perder o crédito.

    ⚠️ UMA LINHA DA PLANILHA SÓ CASA COM UM LANÇAMENTO. Dois débitos iguais no
    mesmo dia, com a planilha tendo trazido só um, têm de dar "1 adotável e 1
    nova" — e não "2 adotáveis", que faria a conferência prometer menos do que
    vai gravar.
    """
    if not lancamentos or not _pronto():
        return {}
    from .db import consultar

    candidatos: dict = {}
    for linha in consultar(
            "SELECT id, data, valor FROM analisesps.conciliacao_extrato "
            " WHERE conta_id = ? AND origem = 'planilha' AND fitid = '' "
            " ORDER BY id", (int(conta_id),)):
        candidatos.setdefault((linha[1], linha[2]), []).append(linha[0])

    achados: dict = {}
    for lanc in lancamentos:
        fila = candidatos.get((lanc.data, lanc.valor))
        if fila:
            achados[id(lanc)] = fila.pop(0)   # cada uma casa UMA vez
    return achados


# ---------------------------------------------------------------------------
# AS LINHAS PRESAS — o estrago que a adoção sem volta já deixou no banco
# ---------------------------------------------------------------------------
# A migração 026 impede que aconteça de novo. Ela NÃO conserta o que já
# aconteceu: as linhas adotadas antes dela não têm `impressao_planilha`, e por
# isso não há como saber qual arquivo as adotou.
#
# Mas dá para reconhecê-las e dá para soltá-las, e isto existe para as duas
# coisas. A identidade de uma linha da planilha é calculada a partir dos dados
# DELA (data, valor, descrição e a ordem da repetição) — e a adoção não mexe em
# nenhum desses. Ou seja: a identidade original é RECONSTRUÍVEL a qualquer
# momento, mesmo sem ter sido guardada.
#
# ⚠️ SOLTAR NÃO PERDE NADA, e é isso que torna a operação segura: se o arquivo
# que adotou a linha ainda existir, a próxima importação dele adota de novo, e
# a linha volta ao estado de agora. Se não existir mais, ela deixa de ser um
# fantasma. O conciliado e a observação não são tocados — aquilo é trabalho de
# gente.
def presas_da_planilha(conta_id: int, lancamentos: list) -> list:
    """Linhas do arquivo iguais a linhas da planilha que estão PRESAS.

    Presa = veio da planilha, já foi adotada (tem FITID), e a identidade que
    ela carrega não é nenhuma das que este arquivo traz. Ou seja: o arquivo
    está trazendo o mesmo lançamento, não vai reconhecê-lo, e vai criar uma
    segunda linha.

    É a resposta para o que o dono viu em 25/09/2026: *"está se tentando
    colocar registro que já estão lançados"*.
    """
    if not lancamentos or not _pronto():
        return []
    from .db import consultar

    procurados: dict = {}
    for lanc in lancamentos:
        procurados.setdefault((lanc.data, lanc.valor), 0)
        procurados[(lanc.data, lanc.valor)] += 1
    if not procurados:
        return []

    achadas = []
    for linha in consultar(
            "SELECT id, data, descricao, valor FROM analisesps.conciliacao_extrato "
            " WHERE conta_id = ? AND origem = 'planilha' AND fitid <> '' "
            " ORDER BY data, id", (int(conta_id),)):
        chave = (linha[1], linha[3])
        if procurados.get(chave):
            procurados[chave] -= 1
            achadas.append({"id": linha[0], "data": linha[1],
                            "descricao": linha[2], "valor": linha[3]})
    return achadas


def sinal_trocado_na_planilha(conta_id: int, lancamentos: list) -> list:
    """Linhas do arquivo que existem na planilha com o SINAL CONTRÁRIO.

    ⚠️ ISTO NÃO ADOTA NADA — só avisa. A adoção casa por valor EXATO de
    propósito (ver `_adotar_linha_da_planilha`): casar por módulo faria uma
    entrada de 100 adotar uma saída de 100 e VIRAR O SINAL dela, trocando um
    lançamento verdadeiro por outro em silêncio. Essa é a decisão, e ela fica.

    Mas quem confere precisa saber. Sem este aviso, uma aba importada com o
    sinal trocado aparece como "1.006 lançamentos novos" e o dono não tem como
    descobrir que a causa é o sinal — ele só vê a duplicidade depois de gravar.
    """
    if not lancamentos or not _pronto():
        return []
    from .db import consultar

    # Só interessa (data, valor) que o arquivo traz e que NÃO existe igual aqui.
    procurados: dict = {}
    for lanc in lancamentos:
        procurados.setdefault((lanc.data, -lanc.valor), 0)
        procurados[(lanc.data, -lanc.valor)] += 1

    achadas = []
    for linha in consultar(
            "SELECT id, data, descricao, valor FROM analisesps.conciliacao_extrato "
            " WHERE conta_id = ? AND origem = 'planilha' AND fitid = '' "
            " ORDER BY data, id", (int(conta_id),)):
        chave = (linha[1], linha[3])
        if procurados.get(chave):
            procurados[chave] -= 1
            achadas.append({"id": linha[0], "data": linha[1],
                            "descricao": linha[2], "valor": linha[3]})
    return achadas


def devolver_presas(conta_id: int, quem: str = "") -> dict:
    """Solta as linhas da planilha que ficaram presas com um FITID.

    Reconstrói a identidade de planilha de cada uma e limpa o FITID. Devolve
    quantas voltaram e quantas não deram (ver o conflito lá embaixo).
    """
    if not _pronto():
        raise ErroDaConciliacao("A conciliação ainda não foi ligada.")
    from .db import conexao, consultar, tem_coluna

    linhas = consultar(
        "SELECT id, data, descricao, valor FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND origem = 'planilha' AND fitid <> '' "
        " ORDER BY data, id", (int(conta_id),))
    if not linhas:
        return {"devolvidas": 0, "conflitos": 0}

    # A ORDEM DA REPETIÇÃO tem de ser contada como na importação da planilha:
    # por (data, valor, descrição normalizada), na ordem do id. Sem isso a
    # segunda linha igual receberia a identidade da primeira e bateria no
    # índice único.
    vistas: dict = {}
    tem_volta = tem_coluna("conciliacao_extrato", "impressao_planilha")
    devolvidas = conflitos = 0
    with conexao() as con:
        for linha_id, data, descricao, valor in linhas:
            base = (data, valor, (descricao or "").strip().lower())
            vistas[base] = vistas.get(base, 0) + 1
            marca_planilha = impressao_da_planilha(
                int(conta_id),
                {"data": data, "valor": valor, "descricao": descricao},
                vistas[base])
            extra = ", impressao_planilha = ''" if tem_volta else ""
            try:
                con.execute(
                    "UPDATE analisesps.conciliacao_extrato "
                    f"   SET impressao = ?, fitid = '', arquivo_id = NULL{extra}, "
                    "       alterado_em = now() "
                    " WHERE id = ?", (marca_planilha, int(linha_id)))
                con.commit()
                devolvidas += 1
            except Exception:  # noqa: BLE001
                # ⚠️ CONFLITO É ESTADO POSSÍVEL, NÃO ERRO DE PROGRAMA: a
                # identidade reconstruída pode já estar ocupada por outra linha
                # (por exemplo, se a planilha foi reimportada depois da adoção e
                # recriou a linha). Cada uma no seu commit justamente por isso —
                # uma que não dá não pode levar as outras.
                con.rollback()
                conflitos += 1
                logger.exception("Conciliação: não consegui devolver à planilha "
                                 "a linha %s da conta %s", linha_id, conta_id)

    logger.warning("Conciliação: %s soltou %s linha(s) presa(s) na conta %s "
                   "(%s conflito(s)).", quem or "?", devolvidas, conta_id,
                   conflitos)
    return {"devolvidas": devolvidas, "conflitos": conflitos}


# ---------------------------------------------------------------------------
# REFAZER AS IDENTIDADES ANTIGAS — o conserto do FITID, aplicado ao que já existe
#
# Até 29/09/2026 a identidade de uma linha do OFX era o FITID (quando ele
# aparecia uma vez só no arquivo). O FITID do Bradesco é um contador do
# arquivo, então essas identidades não valem nada: a próxima importação as
# compara com contadores de OUTRO download. Ver `conciliacao_ofx`.
#
# Isto reconstrói a identidade de cada linha a partir do que está GRAVADO
# (data, valor, histórico, documento), numerando as repetições na ordem em que
# entraram — a mesma regra que a leitura de um arquivo aplica. Roda antes de
# toda conferência e, depois da primeira vez, não encontra nada para mudar.
#
# ⚠️ NÃO APAGA, NÃO CRIA, NÃO MUDA CONTEÚDO. Muda só a coluna `impressao` (e,
# nas linhas da planilha que foram adotadas com identidade antiga, devolve a
# identidade de planilha — a mesma volta do "Desfazer"). O FITID continua na
# linha, então a identidade antiga é reconstruível a qualquer momento.
# ---------------------------------------------------------------------------
def refazer_identidades(conta_id: int) -> dict:
    """Coloca as identidades da conta na regra de hoje. Idempotente.

    Devolve `{"refeitas": n, "devolvidas": m}`: linhas do OFX cuja identidade
    mudou, e linhas da planilha adotadas com identidade antiga que voltaram ao
    estado de planilha (a próxima importação as adota de novo).
    """
    if not _pronto():
        return {"refeitas": 0, "devolvidas": 0}
    from .db import conexao, consultar, tem_coluna
    from .conciliacao_ofx import identidade_da_linha, impressao_de

    conta_id = int(conta_id)

    # 1. As linhas do OFX: identidade pelo conteúdo, numerando repetições.
    vezes: dict = {}
    mudar = []
    for linha_id, data, valor, descricao, documento, impressao in consultar(
            "SELECT id, data, valor, descricao, documento, impressao "
            "  FROM analisesps.conciliacao_extrato "
            " WHERE conta_id = ? AND origem = 'ofx' ORDER BY id", (conta_id,)):
        chave = identidade_da_linha(data, valor, descricao, documento)
        vezes[chave] = vezes.get(chave, 0) + 1
        nova = impressao_de(conta_id, identidade_da_linha(
            data, valor, descricao, documento, vezes[chave]))
        if nova != impressao:
            mudar.append((nova, int(linha_id)))

    # 2. As linhas da planilha ADOTADAS com a identidade antiga (= o hash do
    # FITID). As adotadas na regra nova têm identidade de conteúdo e ficam.
    antigas = []
    tem_volta = tem_coluna("conciliacao_extrato", "impressao_planilha")
    for linha in consultar(
            "SELECT id, data, descricao, valor, fitid, impressao"
            + (", impressao_planilha" if tem_volta else ", ''")
            + "  FROM analisesps.conciliacao_extrato "
            " WHERE conta_id = ? AND origem = 'planilha' AND fitid <> '' "
            " ORDER BY data, id", (conta_id,)):
        if linha[5] == impressao_de(conta_id, linha[4]):
            antigas.append(linha)

    if not mudar and not antigas:
        return {"refeitas": 0, "devolvidas": 0}

    refeitas = devolvidas = 0
    with conexao() as con:
        if mudar:
            # ⚠️ EM DUAS FASES, por causa do índice único: a identidade nova
            # de uma linha pode ser a identidade ATUAL de outra que ainda não
            # foi trocada (a 2ª tarifa vira #1 e a 1ª vira #2). Primeiro todas
            # saem do caminho, depois todas recebem a definitiva.
            con.executemany(
                "UPDATE analisesps.conciliacao_extrato "
                "   SET impressao = 'refazendo|' || id WHERE id = ?",
                [(i,) for _n, i in mudar])
            con.executemany(
                "UPDATE analisesps.conciliacao_extrato "
                "   SET impressao = ?, alterado_em = now() WHERE id = ?",
                mudar)
            refeitas = len(mudar)
        con.commit()

    if antigas:
        # A volta é a mesma do "Desfazer" e do "Soltar as presas": identidade
        # de planilha guardada (migração 026) ou reconstruída, FITID limpo.
        # Cada uma no seu commit — uma que conflite não pode levar as outras.
        vistas: dict = {}
        with conexao() as con:
            for linha_id, data, descricao, valor, _fitid, _imp, guardada in antigas:
                base = (data, valor, (descricao or "").strip().lower())
                vistas[base] = vistas.get(base, 0) + 1
                marca = guardada or impressao_da_planilha(
                    conta_id, {"data": data, "valor": valor,
                               "descricao": descricao}, vistas[base])
                extra = ", impressao_planilha = ''" if tem_volta else ""
                try:
                    con.execute(
                        "UPDATE analisesps.conciliacao_extrato "
                        f"   SET impressao = ?, fitid = '', arquivo_id = NULL{extra}, "
                        "       alterado_em = now() WHERE id = ?",
                        (marca, int(linha_id)))
                    con.commit()
                    devolvidas += 1
                except Exception:  # noqa: BLE001
                    con.rollback()
                    logger.exception("Conciliação: não consegui devolver à "
                                     "planilha a linha %s da conta %s",
                                     linha_id, conta_id)

    logger.warning("Conciliação: identidades da conta %s refeitas na regra de "
                   "29/09/2026 — %s linha(s) do OFX, %s devolvida(s) à "
                   "planilha.", conta_id, refeitas, devolvidas)
    return {"refeitas": refeitas, "devolvidas": devolvidas}


def _arquivo_ja_veio(impressao: str) -> dict | None:
    """Este arquivo EXATO já foi importado? Responde antes de qualquer conta."""
    if not impressao or not _pronto():
        return None
    from .db import consultar_um
    linha = consultar_um(
        "SELECT a.id, a.nome_arquivo, a.importado_em, a.importado_por, "
        "       a.linhas_novas, c.nome "
        "  FROM analisesps.conciliacao_arquivo a "
        "  JOIN analisesps.conciliacao_conta c ON c.id = a.conta_id "
        " WHERE a.impressao = ? ORDER BY a.importado_em DESC LIMIT 1",
        (impressao,))
    if not linha:
        return None
    return dict(zip(["id", "nome_arquivo", "importado_em", "importado_por",
                     "linhas_novas", "conta"], linha))


def importar(conta_id: int, lido, nome_arquivo: str = "",
             quem: str = "", pular=None) -> dict:
    """Grava o que for novo. Reimportar o mesmo extrato não duplica nada.

    ⚠️ A GARANTIA NÃO É ESTE CÓDIGO, É O BANCO: existe um índice único por
    (conta, impressão), e a gravação usa `ON CONFLICT DO NOTHING`. Duas
    pessoas soltando o mesmo arquivo no mesmo segundo é o caso que uma
    conferência feita só aqui em cima não pega.
    """
    from .db import conexao
    from .conciliacao_ofx import descricao_da_linha, documento_da_linha

    conferido = conferir(conta_id, lido)
    # ⚠️ AS DESMARCADAS NA CONFERÊNCIA NÃO ENTRAM (21/10/2026). O dono: *"queria
    # que eles estivessem todos pré-selecionados, mas que pudessem ser
    # desmarcados (…) eventualmente aparece um item que já estava incluso e o
    # sistema tenta colocar novamente"* — a mesma linha que o banco ora manda
    # com número de documento, ora sem, e que por isso tem outra identidade.
    # `pular` são as marcas (identidades) das desmarcadas; a adoção de linha
    # da planilha não é afetada.
    pular = {str(m) for m in (pular or []) if str(m or "").strip()}
    if pular:
        puladas = [n for n in conferido["novas"] if n[0] in pular]
        conferido = dict(conferido, novas=[n for n in conferido["novas"]
                                           if n[0] not in pular],
                         puladas=len(puladas))
    # A gravação percorre AS DUAS: o que é novo entra, e o que já existe vindo
    # da planilha é adotado. Ver a nota em `conferir`.
    novas = list(conferido["novas"]) + list(conferido.get("para_adotar") or [])

    with conexao() as con:
        cur = con.execute(
            "INSERT INTO analisesps.conciliacao_arquivo "
            "  (conta_id, nome_arquivo, periodo_ini, periodo_fim, "
            "   linhas_lidas, linhas_novas, linhas_repetidas, impressao, "
            "   saldo_ofx, saldo_ofx_em, importado_por) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
            (conta_id, nome_arquivo[:200], lido.periodo_ini, lido.periodo_fim,
             conferido["lidas"], len(novas), conferido["ja_estavam"],
             lido.impressao, lido.saldo, lido.saldo_em, quem))
        arquivo_id = int(cur.fetchone()[0])

        gravadas = 0
        adotadas = 0
        for marca, lanc in novas:
            # ⚠️ ANTES DE CRIAR, PROCURA a mesma linha vinda da planilha: ela é
            # o mesmo lançamento, e traz a anotação do dono junto. Ver o bloco
            # "O ENCONTRO DAS DUAS FONTES", mais abaixo.
            if _adotar_linha_da_planilha(con, conta_id, lanc, marca,
                                         arquivo_id):
                adotadas += 1
                continue
            # ⚠️ O QUE VAI PARA O BANCO É O QUE ENTROU NA IDENTIDADE — as duas
            # funções são as mesmas de propósito. Ver `conciliacao_ofx`.
            cur = con.execute(
                "INSERT INTO analisesps.conciliacao_extrato "
                "  (conta_id, data, descricao, documento, valor, origem, "
                "   arquivo_id, impressao, fitid) "
                "VALUES (?, ?, ?, ?, ?, 'ofx', ?, ?, ?) "
                "ON CONFLICT (conta_id, impressao) DO NOTHING",
                (conta_id, lanc.data, descricao_da_linha(lanc),
                 documento_da_linha(lanc), lanc.valor, arquivo_id, marca,
                 (lanc.fitid or "")[:120]))
            gravadas += (cur.rowcount or 0)
        con.commit()

    logger.info("Conciliação: %s importou %s na conta %s — %s nova(s) e %s "
                "adotada(s) da planilha, de %s.", quem or "?",
                nome_arquivo or "extrato", conta_id, gravadas, adotadas,
                conferido["lidas"])
    return dict(conferido, gravadas=gravadas, adotadas=adotadas,
                arquivo_id=arquivo_id)


# ---------------------------------------------------------------------------
# A LISTA, OS FILTROS E O SALDO
#
# *"O manuseio fluido, rápido — no Excel a gente vai só alterando a coluna e
# colocando alguma observação."* O que isso quer dizer aqui: marcar conciliado
# e escrever observação NÃO recarregam a tela; e o filtro é da barra lateral,
# como no resto do módulo.
# ---------------------------------------------------------------------------
SITUACOES = {
    "todos": "Tudo",
    "pendentes": "Falta conciliar",
    "conciliados": "Já conciliado",
    "com_observacao": "Com observação",
}


# ---------------------------------------------------------------------------
# A CONCILIAÇÃO VALE A PARTIR DE UM DIA — 14/10/2026
#
# O dono: *"o sistema de conciliação é novo; de repente eu quero só fazer ele
# valer do mês de setembro para frente (…) o que está muito para trás não me
# importa mais (…) melhor uma única informação de saldo."*
#
# A informação única já existia: o saldo inicial é o saldo NO FIM de um dia, e
# o que é daquele dia ou anterior não entra na soma. Faltava o resto da tela
# obedecer: a lista, os números do topo, o Panorama e a conferência do OFX
# continuavam mostrando e cobrando o que é anterior. Agora tudo começa no dia
# seguinte. O que é anterior CONTINUA GUARDADO (nada é apagado) e pode ser
# visto pela lista, com "ver o que é anterior".
# ---------------------------------------------------------------------------
def _so_o_que_vale(alias: str = "") -> str:
    """Condição SQL: a linha é posterior ao início da conciliação da conta
    dela. Sem a coluna (migração 020 não aplicada), não filtra nada."""
    from .db import tem_coluna
    if not tem_coluna("conciliacao_conta", "saldo_inicial_em"):
        return "TRUE"
    a = f"{alias}." if alias else ""
    return ("NOT EXISTS (SELECT 1 FROM analisesps.conciliacao_conta c0 "
            f"WHERE c0.id = {a}conta_id AND c0.saldo_inicial_em IS NOT NULL "
            f"AND {a}data <= c0.saldo_inicial_em)")


def _onde(f: dict) -> tuple[str, list]:
    """O filtro da barra, traduzido. Tudo por parâmetro, nunca costurado."""
    onde = ["conta_id = ?"]
    params: list = [int(f.get("conta_id") or 0)]
    if not f.get("anteriores"):
        onde.append(_so_o_que_vale())

    situacao = f.get("situacao") or "todos"
    if situacao == "pendentes":
        onde.append("NOT conciliado")
    elif situacao == "conciliados":
        onde.append("conciliado")
    elif situacao == "com_observacao":
        onde.append("btrim(coalesce(observacao,'')) <> ''")

    if f.get("data_ini"):
        onde.append("data >= ?")
        params.append(f["data_ini"])
    if f.get("data_fim"):
        onde.append("data <= ?")
        params.append(f["data_fim"])

    busca = str(f.get("busca") or "").strip().lower()
    if busca:
        # Cada termo separado por vírgula tem de aparecer — a mesma regra da
        # busca das Solicitações, para não haver duas buscas diferentes no
        # mesmo sistema.
        for termo in [t.strip() for t in busca.split(",") if t.strip()]:
            onde.append("(lower(descricao) || ' ' || lower(coalesce(documento,''))"
                        " || ' ' || lower(coalesce(observacao,''))) LIKE ?")
            params.append(f"%{termo.replace('%', '').replace('_', '')}%")

    # ⚠️ OS FILTROS DE CABEÇALHO, um por coluna — pedido do dono em 24/09/2026:
    # *"tem data, tem histórico, tem observação, tem entrada, tem saída. Acho
    # que em cada um desses dá para colocar o filtro de cabeçalho."*
    #
    # Eles são SEPARADOS da busca livre acima de propósito: procurar "pix" no
    # histórico e procurar "pix" na observação são perguntas diferentes, e
    # quem filtra por coluna quer exatamente aquela coluna. A busca livre
    # continua existindo para quem não sabe em qual delas está.
    for campo, coluna in (("historico", "descricao"),
                          ("documento", "documento"),
                          ("observacao", "observacao")):
        termo = str(f.get(campo) or "").strip().lower()
        if termo:
            onde.append(f"lower(coalesce({coluna},'')) LIKE ?")
            params.append(f"%{termo.replace('%', '').replace('_', '')}%")

    # Entrada e saída são o MESMO campo do banco, com o sinal decidindo. Quem
    # digita 1.500 em "Entrada" quer +1.500; em "Saída", quer -1.500.
    entrada = f.get("entrada")
    if entrada is not None:
        onde.append("valor = ?")
        params.append(abs(Decimal(str(entrada))))
    saida = f.get("saida")
    if saida is not None:
        onde.append("valor = ?")
        params.append(-abs(Decimal(str(saida))))

    if f.get("valor_ini") is not None:
        onde.append("abs(valor) >= ?")
        params.append(abs(Decimal(str(f["valor_ini"]))))
    if f.get("valor_fim") is not None:
        onde.append("abs(valor) <= ?")
        params.append(abs(Decimal(str(f["valor_fim"]))))

    sentido = f.get("sentido") or ""
    if sentido == "entrada":
        onde.append("valor > 0")
    elif sentido == "saida":
        onde.append("valor < 0")

    return " WHERE " + " AND ".join(onde), params


def listar(f: dict, pagina: int = 1) -> list[dict]:
    """Uma página do extrato da conta, com o SALDO CORRIDO já calculado.

    ⚠️ O SALDO CORRIDO É DO BANCO, NÃO DA PÁGINA. Somar em Python só as 300
    linhas da tela daria um "saldo" que recomeça a cada página — um número com
    cara de certo e sem sentido nenhum. Aqui a soma é uma janela sobre a conta
    INTEIRA até aquela linha, ordenada por data; o filtro recorta o que se vê,
    não o que se soma.
    """
    if not _pronto():
        return []
    from .db import consultar
    onde, params = _onde(f)
    pagina = max(1, int(pagina or 1))

    # ⚠️ O SALDO CORRIDO COMEÇA NO SALDO INICIAL DA CONTA, e o que é anterior
    # à data dele não entra de novo — senão a coluna Saldo da tela discordaria
    # do número do topo, e não haveria como saber qual dos dois acreditar.
    conta = next((c for c in contas(so_ativas=False)
                  if c["id"] == int(f.get("conta_id") or 0)), None) or {}
    inicial = Decimal(str(conta.get("saldo_inicial") or 0))
    desde = conta.get("saldo_inicial_em")
    corte = " AND data > ? " if desde else " "
    antes = [desde] if desde else []
    # "Ver o que é anterior ao início" (14/10/2026): as linhas antigas
    # aparecem, mas SEM saldo — o saldo corrido continua começando no início.
    soma_saldo, do_saldo = "sum(valor)", []
    if desde and f.get("anteriores"):
        corte, antes = " ", []
        soma_saldo, do_saldo = "sum(CASE WHEN data > ? THEN valor ELSE 0 END)", [desde]

    # ⚠️ O ESTADO NO OMIE VEM JUNTO, e isto é conserto de 29/09/2026. O dono:
    # *"não fica nenhuma informação na tabela dizendo que aquela tarifa foi
    # lançada, precisa pra não ser lançada novamente."*
    #
    # Ele estava certo sobre a TELA, não sobre o banco: o estado era gravado
    # (`omie_situacao`, `omie_codigo`, `omie_em`) e simplesmente nunca era lido
    # pela lista. Quem olhava o extrato não tinha como distinguir uma tarifa já
    # lançada de uma que nunca foi — e o único jeito de descobrir era mandar de
    # novo e ver o OMIE recusar pelo código de integração repetido.
    linhas = consultar(
        "SELECT id, data, descricao, documento, valor, conciliado, "
        "       observacao, origem, conciliado_por, conciliado_em, saldo, "
        "       omie_situacao, omie_codigo, omie_em, omie_por, omie_erro "
        "  FROM ( "
        f"    SELECT e.*, ? + {soma_saldo} OVER (PARTITION BY conta_id "
        "                                     ORDER BY data, id "
        "                                     ROWS UNBOUNDED PRECEDING) AS saldo "
        "      FROM analisesps.conciliacao_extrato e "
        f"     WHERE conta_id = ?{corte} "
        "  ) t "
        f"{onde} ORDER BY data DESC, id DESC LIMIT ? OFFSET ?",
        tuple([inicial] + do_saldo + [int(f.get("conta_id") or 0)] + antes + params
              + [POR_PAGINA, (pagina - 1) * POR_PAGINA]))
    nomes = ["id", "data", "descricao", "documento", "valor", "conciliado",
             "observacao", "origem", "conciliado_por", "conciliado_em", "saldo",
             "omie_situacao", "omie_codigo", "omie_em", "omie_por", "omie_erro"]
    # ⚠️ A PÁGINA É ESCOLHIDA DO MAIS RECENTE PARA TRÁS (a 1 são os últimos 200),
    # MAS EXIBIDA EM ORDEM CRESCENTE, com o mais recente no fim — como o extrato
    # do banco e o OMIE mostram. O dono, 02/10/2026: *"colocar o mais recente ao
    # final da tela pra casar com a visualização do extrato bancário e com o
    # sistema. Dessa forma facilita a conferência visual."*
    #
    # E desde 06/10/2026 isso é ESCOLHA dele, na lateral (*"acho que isso
    # deveria ser uma opção de visualização"*): `ordem = "recente_em_cima"`
    # mostra a página do mais recente para o mais antigo.
    em_ordem = [dict(zip(nomes, linha)) for linha in linhas]
    return em_ordem if f.get("ordem") == ORDEM_RECENTE_EM_CIMA else em_ordem[::-1]


# A ordem de exibição do extrato (escolha da lateral, 06/10/2026).
ORDEM_RECENTE_EMBAIXO = "recente_embaixo"
ORDEM_RECENTE_EM_CIMA = "recente_em_cima"
ORDENS = {ORDEM_RECENTE_EMBAIXO: "Mais recente embaixo (como o extrato do banco)",
          ORDEM_RECENTE_EM_CIMA: "Mais recente em cima"}


def resumo(f: dict) -> dict:
    """Os números do recorte — somados pelo BANCO, sobre o filtro inteiro."""
    if not _pronto():
        return {"quantidade": 0, "entradas": 0, "saidas": 0, "saldo": 0,
                "pendentes": 0, "pendentes_valor": 0, "com_observacao": 0}
    from .db import consultar_um
    onde, params = _onde(f)
    linha = consultar_um(
        "SELECT count(*), "
        "       coalesce(sum(valor) FILTER (WHERE valor > 0), 0), "
        "       coalesce(sum(valor) FILTER (WHERE valor < 0), 0), "
        "       coalesce(sum(valor), 0), "
        "       count(*) FILTER (WHERE NOT conciliado), "
        "       coalesce(sum(valor) FILTER (WHERE NOT conciliado), 0), "
        "       count(*) FILTER (WHERE btrim(coalesce(observacao,'')) <> '') "
        f"  FROM analisesps.conciliacao_extrato{onde}", tuple(params))
    nomes = ["quantidade", "entradas", "saidas", "saldo", "pendentes",
             "pendentes_valor", "com_observacao"]
    return dict(zip(nomes, linha or (0,) * 7))


def procurar_em_todas(valor=None, texto: str = "", teto: int = 40) -> list:
    """Onde está um lançamento — em TODAS as contas e IGNORANDO todo filtro.

    ⚠️ ESTA FUNÇÃO EXISTE PORQUE "NÃO IMPORTOU" E "NÃO ESTOU VENDO" SÃO A MESMA
    COISA NA TELA, e não são a mesma coisa no banco. Em 29/09/2026 o dono importou
    um extrato e disse, duas vezes, que o valor de 56.284,17 não tinha entrado. Eu
    refiz aquele arquivo inteiro com banco de verdade — as 53 linhas entram, essa
    inclusive — e mesmo assim não consegui responder à pergunta dele, porque eu não
    enxergo o banco dele.

    Isto responde. Ela não obedece conta escolhida, nem período, nem situação, nem
    o filtro guardado da visita anterior: se a linha existe em qualquer lugar, ela
    aparece aqui, dizendo EM QUAL CONTA e de qual arquivo veio. E se não aparecer,
    a resposta passa a ser um fato — a linha não está no banco — em vez de uma
    discussão sobre o que a tela mostra.

    `valor` casa em MÓDULO: procurar 56284,17 acha tanto a entrada quanto a saída.
    Quem procura um valor não sabe de cabeça o sinal com que ele foi gravado.
    """
    if not _pronto():
        return []
    from .db import consultar

    onde, params = [], []
    if valor is not None:
        onde.append("abs(e.valor) = ?")
        params.append(abs(Decimal(str(valor))))
    alvo = " ".join(str(texto or "").split()).lower()
    if alvo:
        onde.append("(lower(e.descricao) || ' ' || lower(coalesce(e.documento,'')))"
                    " LIKE ?")
        params.append(f"%{alvo.replace('%', '').replace('_', '')}%")
    if not onde:
        return []

    linhas = consultar(
        "SELECT e.id, e.conta_id, c.nome, e.data, e.descricao, e.documento, "
        "       e.valor, e.origem, e.conciliado, e.omie_situacao, e.omie_codigo, "
        "       coalesce(a.nome_arquivo, ''), a.importado_em "
        "  FROM analisesps.conciliacao_extrato e "
        "  JOIN analisesps.conciliacao_conta c ON c.id = e.conta_id "
        "  LEFT JOIN analisesps.conciliacao_arquivo a ON a.id = e.arquivo_id "
        f" WHERE {' AND '.join(onde)} "
        " ORDER BY e.data DESC, e.id DESC LIMIT ?", tuple(params + [int(teto)]))
    nomes = ["id", "conta_id", "conta", "data", "descricao", "documento",
             "valor", "origem", "conciliado", "omie_situacao", "omie_codigo",
             "arquivo", "importado_em"]
    return [dict(zip(nomes, linha)) for linha in linhas]


def anteriores_ao_inicio(conta_id: int) -> int:
    """Quantas linhas são do dia do saldo inicial ou de antes — guardadas, mas
    fora da lista e das contas (14/10/2026)."""
    if not _pronto():
        return 0
    from .db import consultar_um
    linha = consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato e "
        " WHERE e.conta_id = ? AND NOT " + _so_o_que_vale("e"), (int(conta_id or 0),))
    return int(linha[0]) if linha else 0


def quantas_na_conta(conta_id: int) -> int:
    """Quantas linhas esta conta tem, SEM filtro nenhum.

    ⚠️ EXISTE PARA A TELA PODER DIZER O QUE ESTÁ ESCONDENDO. Em 29/09/2026 o dono
    mandou um extrato dizendo *"não foi importado o valor de 56.284,17, não tá sendo
    reconhecido"*. Importado ele foi — a leitura, a conferência e a gravação desse
    arquivo foram refeitas aqui, com banco de verdade, e as 53 linhas entram,
    inclusive essa. O que não entrava era na tela: **o filtro fica guardado de uma
    visita para a outra** (ver `_lembrar_filtro`), e um período ou um "só saídas" de
    ontem esconde hoje uma linha que está gravada.

    A tela dizia "N linha(s) neste recorte" e nunca dizia quantas havia fora dele.
    Recorte que não se anuncia é indistinguível de dado que não existe — e a
    conclusão de quem olha é sempre a pior: "não importou"."""
    if not _pronto():
        return 0
    from .db import consultar_um
    linha = consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato WHERE conta_id = ?",
        (int(conta_id or 0),))
    return int(linha[0]) if linha else 0


def saldo_da_conta(conta_id: int, ate=None) -> Decimal:
    """O saldo da conta até uma data — a soma de tudo, sem filtro nenhum.
    Ver `saldos_da_conta`, que faz a conta (e traz junto o conciliado)."""
    return saldos_da_conta(conta_id, ate)["total"]


def saldos_da_conta(conta_id: int, ate=None) -> dict:
    """O saldo da conta e o SALDO CONCILIADO, numa ida só ao banco.

    `total`: a soma de tudo, sem filtro nenhum.
    `conciliado`: o mesmo saldo SEM o que ainda falta conciliar — pedido do
    dono em 18/12/2026: *"vai sair desse saldo tudo aquilo que não está
    conciliado ainda. Isso é para facilitar o batimento das informações com o
    sistema."* É o número que se põe ao lado do saldo conciliado do Omie.
    `fora`: a diferença entre os dois (o que falta conciliar, a conta inteira).


    É o número que se compara com o saldo que o banco declara no OFX. Ele
    IGNORA o filtro da tela de propósito: saldo com filtro não é saldo.

    ⚠️ COMEÇA NO SALDO INICIAL DA CONTA (migração 020). O extrato importado
    começa num dia qualquer — o dia em que a planilha dele começou —, e tudo
    o que a conta movimentou antes disso não existe aqui. Sem o saldo
    inicial, o número fica errado exatamente do tamanho do que veio antes,
    e foi o que ele viu: *"o saldo não está batendo de uma determinada
    conta"*.
    """
    zero = Decimal("0")
    if not _pronto():
        return {"total": zero, "conciliado": zero, "fora": zero}
    from .db import consultar_um
    conta = next((c for c in contas(so_ativas=False)
                  if c["id"] == int(conta_id)), None) or {}
    inicial = Decimal(str(conta.get("saldo_inicial") or 0))
    desde = conta.get("saldo_inicial_em")

    # ⚠️ O QUE VEIO ATÉ A DATA DO SALDO INICIAL JÁ ESTÁ DENTRO DELE. "No dia
    # 30/01 a conta tinha 637.425,90" quer dizer o saldo NO FIM daquele dia —
    # somar de novo os lançamentos daquele dia e dos anteriores contaria o
    # mesmo dinheiro duas vezes.
    onde = ["conta_id = ?"]
    params: list = [int(conta_id)]
    if desde:
        onde.append("data > ?")
        params.append(desde)
    if ate:
        onde.append("data <= ?")
        params.append(ate)
    linha = consultar_um(
        "SELECT coalesce(sum(valor), 0), "
        "       coalesce(sum(valor) FILTER (WHERE NOT conciliado), 0) "
        "  FROM analisesps.conciliacao_extrato "
        " WHERE " + " AND ".join(onde), tuple(params))
    movimento, fora = [Decimal(str(x or 0)) for x in (linha or (0, 0))]
    total = inicial + movimento
    # O saldo inicial conta como conciliado: é o ponto de partida que a
    # pessoa informou do banco, não uma linha a marcar.
    return {"total": total, "conciliado": total - fora, "fora": fora}


def marcar(ids: list, conciliado: bool, quem: str = "") -> int:
    """Marca (ou desmarca) linhas como conciliadas. Devolve quantas mudaram."""
    numeros = [int(i) for i in (ids or []) if str(i).strip().isdigit()]
    if not numeros:
        return 0
    from .db import conexao
    marcas = ",".join(["?"] * len(numeros))
    with conexao() as con:
        cur = con.execute(
            "UPDATE analisesps.conciliacao_extrato "
            "   SET conciliado = ?, "
            "       conciliado_em = CASE WHEN ? THEN now() ELSE NULL END, "
            "       conciliado_por = CASE WHEN ? THEN ? ELSE '' END, "
            "       alterado_em = now(), alterado_por = ? "
            f" WHERE id IN ({marcas})",
            tuple([bool(conciliado), bool(conciliado), bool(conciliado),
                   quem, quem] + numeros))
        mudadas = cur.rowcount or 0
        con.commit()
    logger.info("Conciliação: %s %s %s linha(s).", quem or "?",
                "conciliou" if conciliado else "desmarcou", mudadas)
    return mudadas


def anotar(linha_id: int, texto: str, quem: str = "") -> str:
    """A observação de uma linha. É o que a planilha tinha e o OMIE não tem."""
    from .db import conexao
    texto = str(texto or "").strip()[:1000]
    with conexao() as con:
        con.execute(
            "UPDATE analisesps.conciliacao_extrato "
            "   SET observacao = ?, alterado_em = now(), alterado_por = ? "
            " WHERE id = ?", (texto, quem, int(linha_id)))
        con.commit()
    return texto


# ---------------------------------------------------------------------------
# APAGAR UMA LINHA — 26/09/2026
#
# Pedido do dono, e ele mesmo pôs a ressalva junto:
#
#   *"Era interessante a gente poder excluir um lançamento do extrato. De
#   repente teve alguma falha na importação e a gente poder excluir aquela
#   linha. E a exclusão tem uma confirmação, né? Para garantir que a pessoa
#   está fazendo uma coisa correta. Porque não é o certo estar excluindo
#   linhas, mas…"*
#
# ⚠️ ELE ESTÁ CERTO NAS DUAS PONTAS, e é por isso que esta função é chata de
# propósito. Apagar linha de extrato é a operação mais perigosa desta tela: o
# extrato é a cópia do que o banco diz, e uma linha que sai daqui faz o saldo
# desta tela deixar de bater com o banco — sem deixar rastro na conta, porque
# a linha sumiu.
#
# Então: o desfazer de uma IMPORTAÇÃO continua sendo o caminho normal (tira o
# arquivo todo, com contagem antes). Isto aqui é para a linha solta: a digitada
# errada, a que veio duplicada de uma falha de importação.
#
# TRÊS TRAVAS, e cada uma responde a um jeito de se dar mal:
#
#   1. **O que está lançado no OMIE não sai.** Lá fora existe um título com
#      aquele número; sumir com a linha daqui deixaria o OMIE com um lançamento
#      que nada mais explica, e ninguém descobriria a origem.
#   2. **Vai para o log do serviço com quem apagou, o que era e POR QUÊ.** Uma
#      linha que desaparece sem dono é a diferença entre um erro corrigido e um
#      buraco inexplicável no saldo seis meses depois. É o mesmo registro que o
#      desfazer de uma importação usa — log do Render, não tela. Fica dito aqui
#      porque é uma limitação de verdade: para achar, é preciso ir ao log.
#   3. **A tela pergunta antes** (é a confirmação que ele pediu) e diz o que a
#      linha é, incluindo se ela estava conciliada ou anotada.
# ---------------------------------------------------------------------------
def o_que_apagar_a_linha_leva(linha_id: int) -> dict:
    """O que sumiria se apagasse esta linha. NÃO apaga nada.

    Devolve `{"pode": bool, "erro": str, ...}` — os dados da linha, para a tela
    poder perguntar com informação em vez de perguntar no escuro."""
    if not _pronto():
        return {"pode": False, "erro": "A conciliação ainda não foi ligada."}
    from .db import consultar_um, tem_coluna

    campos = ("id, conta_id, data, descricao, valor, origem, conciliado, "
              "conciliado_por, observacao")
    if tem_coluna("conciliacao_extrato", "omie_codigo"):
        campos += ", omie_codigo"
    linha = consultar_um(
        f"SELECT {campos} FROM analisesps.conciliacao_extrato WHERE id = ?",
        (int(linha_id),))
    if not linha:
        return {"pode": False, "erro": "Esta linha não existe mais."}

    nomes = ["id", "conta_id", "data", "descricao", "valor", "origem",
             "conciliado", "conciliado_por", "observacao", "omie_codigo"]
    dados = dict(zip(nomes, list(linha) + [None]))
    if dados.get("omie_codigo"):
        return {
            "pode": False,
            "erro": ("Esta linha já foi lançada no OMIE (título "
                     f"{dados['omie_codigo']}). Apagá-la aqui deixaria aquele "
                     "título sem nada que o explique. Desfaça o lançamento no "
                     "OMIE primeiro."),
            **_linha_para_a_tela(dados)}
    return {"pode": True, "erro": "", **_linha_para_a_tela(dados)}


def _linha_para_a_tela(dados: dict) -> dict:
    return {
        "linha_id": dados["id"],
        "conta_id": dados["conta_id"],
        "data": dados["data"].isoformat() if dados.get("data") else "",
        "descricao": (dados.get("descricao") or "")[:200],
        "valor": str(dados.get("valor") or 0),
        "origem": dados.get("origem") or "",
        "conciliado": bool(dados.get("conciliado")),
        "conciliado_por": dados.get("conciliado_por") or "",
        "observacao": (dados.get("observacao") or "")[:200],
    }


def apagar_linha(linha_id: int, motivo: str = "", quem: str = "") -> dict:
    """Apaga UMA linha do extrato. Recusa a que já foi lançada no OMIE.

    ⚠️ O MOTIVO É OBRIGATÓRIO, e não é burocracia: quem olhar o saldo em março
    e vir que ele não bate com o banco precisa conseguir descobrir por quê. Sem
    o motivo no registro, a única resposta possível é "alguém apagou uma linha
    em setembro" — o que não ajuda ninguém.
    """
    antes = o_que_apagar_a_linha_leva(linha_id)
    if not antes.get("pode"):
        raise ErroDaConciliacao(antes.get("erro") or "Não dá para apagar.")
    motivo = str(motivo or "").strip()[:300]
    if not motivo:
        raise ErroDaConciliacao(
            "Diga por que esta linha está saindo — é o que vai explicar, daqui "
            "a meses, por que o saldo mudou.")

    from .db import conexao
    with conexao() as con:
        cur = con.execute(
            "DELETE FROM analisesps.conciliacao_extrato WHERE id = ?",
            (int(linha_id),))
        apagadas = cur.rowcount or 0
        con.commit()

    logger.warning(
        "Conciliação: %s APAGOU a linha %s da conta %s — %s de %s (%s). "
        "Motivo: %s", quem or "?", linha_id, antes.get("conta_id"),
        antes.get("descricao"), antes.get("data"), antes.get("valor"), motivo)
    return {"apagadas": apagadas, "motivo": motivo, **antes}


# ---------------------------------------------------------------------------
# APAGAR VÁRIAS DE UMA VEZ — 14/10/2026, pedido do dono: *"adicionar botão de
# exclusão de lançamentos dentro da conciliação, dos selecionados. Pode colocar
# ao lado do Lançar no OMIE"*.
#
# É o mesmo apagar de uma linha, repetido — com as MESMAS travas: a lançada no
# OMIE é recusada (e só ela; as outras seguem), o motivo é obrigatório e vale
# para todas, e cada linha apagada vai ao log com o motivo, como a avulsa.
# ---------------------------------------------------------------------------
MAX_LINHAS_DE_UMA_VEZ = 500


def _ids_validos(ids) -> list[int]:
    saida = []
    for i in ids or []:
        texto = str(i).strip()
        if texto.isdigit() and int(texto) not in saida:
            saida.append(int(texto))
    return saida[:MAX_LINHAS_DE_UMA_VEZ]


def o_que_apagar_as_linhas_leva(ids) -> dict:
    """O resumo para a pergunta da tela. NÃO apaga nada."""
    if not _pronto():
        return {"pode": False, "erro": "A conciliação ainda não foi ligada."}
    ids = _ids_validos(ids)
    if not ids:
        return {"pode": False, "erro": "Marque as linhas primeiro."}
    podem, recusadas = [], []
    for linha_id in ids:
        info = o_que_apagar_a_linha_leva(linha_id)
        if info.get("pode"):
            podem.append(info)
        else:
            recusadas.append({"linha_id": linha_id, "descricao": info.get("descricao", ""),
                              "erro": info.get("erro", "")})
    total = sum((Decimal(str(i.get("valor") or 0)) for i in podem), Decimal("0"))
    return {"pode": bool(podem),
            "erro": "" if podem else "Nenhuma das linhas marcadas pode ser apagada.",
            "quantas": len(podem), "total": str(total),
            "conciliadas": sum(1 for i in podem if i.get("conciliado")),
            "com_observacao": sum(1 for i in podem if i.get("observacao")),
            "recusadas": recusadas}


def apagar_linhas(ids, motivo: str = "", quem: str = "") -> dict:
    """Apaga as linhas marcadas, uma a uma, pelo `apagar_linha`. A recusada
    (lançada no OMIE, ou que sumiu no meio) não para as outras: volta na lista
    `recusadas`, com a frase."""
    motivo = str(motivo or "").strip()[:300]
    if not motivo:
        raise ErroDaConciliacao(
            "Diga por que estas linhas estão saindo — é o que vai explicar, daqui "
            "a meses, por que o saldo mudou.")
    ids = _ids_validos(ids)
    if not ids:
        raise ErroDaConciliacao("Marque as linhas primeiro.")
    apagadas, recusadas = 0, []
    for linha_id in ids:
        try:
            apagadas += apagar_linha(linha_id, motivo, quem).get("apagadas", 0)
        except ErroDaConciliacao as e:
            recusadas.append({"linha_id": linha_id, "erro": str(e)})
    return {"apagadas": apagadas, "recusadas": recusadas, "motivo": motivo}


def acrescentar_a_mao(conta_id: int, data, descricao: str, valor,
                      documento: str = "", observacao: str = "",
                      quem: str = "") -> int:
    """Uma linha que o banco não trouxe e precisa existir.

    ⚠️ MARCADA COMO 'mao', SEMPRE. Quem olhar a lista daqui a um ano precisa
    distinguir o que o banco disse do que uma pessoa digitou — são coisas com
    peso diferente numa conferência.
    """
    import hashlib
    from datetime import datetime
    from .db import conexao

    valor = Decimal(str(valor or 0)).quantize(Decimal("0.01"))
    # A digital de uma linha digitada leva o instante: duas linhas idênticas
    # digitadas de propósito continuam sendo duas.
    marca = hashlib.sha256(
        f"mao|conta{conta_id}|{data}|{valor}|{descricao}|"
        f"{datetime.now().isoformat()}".encode("utf-8")).hexdigest()
    with conexao() as con:
        cur = con.execute(
            "INSERT INTO analisesps.conciliacao_extrato "
            "  (conta_id, data, descricao, documento, valor, observacao, "
            "   origem, impressao, alterado_por, alterado_em) "
            "VALUES (?, ?, ?, ?, ?, ?, 'mao', ?, ?, now()) RETURNING id",
            (int(conta_id), data, str(descricao or "")[:500],
             str(documento or "")[:60], valor, str(observacao or "")[:1000],
             marca, quem))
        novo = int(cur.fetchone()[0])
        con.commit()
    logger.info("Conciliação: %s acrescentou uma linha à mão na conta %s.",
                quem or "?", conta_id)
    return novo


def _parecidas_ja_aqui(conta_id: int, lancamentos) -> dict:
    """`{id(lanc): "frase"}` — a linha nova que tem, nesta conta, outra linha do
    MESMO dia, MESMO valor e MESMO histórico, só que com outra identidade
    (21/10/2026). O caso do dono: *"RENTAB.INVEST FACILCRED* 0,01"* no extrato
    novo sem número de documento, e a mesma linha já aqui com o documento
    3617438 — o banco ora manda o número, ora não. É só um aviso: a linha
    continua marcada, e desmarcar é decisão de quem confere."""
    from .db import consultar
    from .conciliacao_ofx import descricao_da_linha
    if not lancamentos or not _pronto():
        return {}
    datas = sorted({l.data for l in lancamentos if l.data})
    if not datas:
        return {}
    existentes: dict = {}
    for data, descricao, valor, documento in consultar(
            "SELECT data, descricao, valor, documento FROM analisesps.conciliacao_extrato "
            " WHERE conta_id = ? AND data >= ? AND data <= ?",
            (int(conta_id), datas[0], datas[-1])):
        chave = (data, Decimal(str(valor)), _historico_comparavel(descricao))
        existentes.setdefault(chave, []).append(str(documento or "").strip())
    saida = {}
    for l in lancamentos:
        docs = existentes.get((l.data, Decimal(str(l.valor)),
                               _historico_comparavel(descricao_da_linha(l))))
        if docs:
            com_doc = [d for d in docs if d]
            saida[id(l)] = ("parece já estar aqui" + (f" (documento {com_doc[0]})"
                                                      if com_doc else ""))
    return saida


def _historico_comparavel(texto) -> str:
    """O histórico sem espaços e sem caixa — "RENTAB.INVEST  FACILCRED*" e
    "rentab.invest facilcred*" são a mesma coisa."""
    return "".join(str(texto or "").split()).upper()


# ---------------------------------------------------------------------------
# O QUE A TELA MOSTRA DEPOIS DE LER UM ARQUIVO
# ---------------------------------------------------------------------------
def resumo_para_a_tela(conferido: dict, conta_id: int,
                       nome_arquivo: str = "") -> dict:
    """A conferência traduzida para quem vai ler — e não para quem programou.

    ⚠️ AS LINHAS NOVAS VÃO EM AMOSTRA, NÃO INTEIRAS. Um extrato de um ano tem
    milhares; despejar tudo numa resposta JSON trava o navegador e não ajuda
    ninguém a decidir. Quem quiser ver tudo importa e olha na lista, que tem
    filtro e paginação.
    """
    novas = list(conferido.get("novas") or [])
    parecidas = _parecidas_ja_aqui(conta_id, [l for _m, l in novas[:MAX_SO_AQUI_NA_TELA]])
    # A MARCA vai junto: é por ela que a gravação pula a linha desmarcada.
    amostra = [{
        "marca": marca,
        "data": lanc.data.isoformat(),
        "valor": str(lanc.valor),
        "descricao": (lanc.memo or "")[:120],
        "parecida": parecidas.get(id(lanc)),
    } for marca, lanc in novas[:MAX_SO_AQUI_NA_TELA]]

    conta = next((c for c in contas(so_ativas=False)
                  if c["id"] == int(conta_id)), None)
    # O saldo do banco é do dia que ELE diz (ou do dia do download, quando
    # não diz — Bradesco); compara-se com o daqui no mesmo dia.
    data_do_saldo = conferido.get("saldo_em") or conferido.get("periodo_fim")
    saldo_aqui = saldo_da_conta(conta_id, data_do_saldo)
    # Na conferência (antes de gravar), o daqui é "como ficaria": com as novas.
    # Comparar sem elas dava "não bate" em todo extrato novo.
    soma_das_novas = sum((l.valor for _m, l in novas), Decimal("0"))
    previa = conferido.get("gravadas") is None
    if previa:
        saldo_aqui += soma_das_novas
    saldo_banco = conferido.get("saldo")
    # O SALDO DA CONTA ANTES E DEPOIS DE GRAVAR (14/10/2026) — pedido do dono:
    # *"na importação do extrato, exibir o novo saldo após a importação dos
    # novos lançamentos"*. É o saldo da conta inteira (o número do topo da
    # tela), não o do dia do arquivo.
    saldo_conta = saldo_da_conta(conta_id)
    saldo_antes = saldo_conta if previa else saldo_conta - soma_das_novas
    saldo_depois = saldo_conta + soma_das_novas if previa else saldo_conta

    return {
        "conta_id": conta_id,
        "conta": (conta or {}).get("nome", ""),
        "arquivo": nome_arquivo,
        "periodo_ini": (conferido["periodo_ini"].isoformat()
                        if conferido.get("periodo_ini") else ""),
        "periodo_fim": (conferido["periodo_fim"].isoformat()
                        if conferido.get("periodo_fim") else ""),
        "lidas": conferido.get("lidas", 0),
        # Ver o comentário em `conferir`: enquanto os dois baterem a tela não
        # mostra nada; quando não baterem, ela avisa.
        "transacoes_no_arquivo": conferido.get("transacoes_no_arquivo", 0),
        "descartadas_na_leitura": conferido.get("descartadas_na_leitura", 0),
        "novas": len(novas),
        # As que já existem vindas da planilha e vão ganhar a identidade do
        # banco. Nem "novas" nem "já estavam" — uma terceira coisa, e a tela
        # diz isso com todas as letras.
        "adotaveis": conferido.get("adotaveis", 0),
        "ja_estavam": conferido.get("ja_estavam", 0),
        "gravadas": conferido.get("gravadas"),
        "amostra": amostra,
        "amostra_parcial": len(novas) > len(amostra),
        # O dia do saldo comparado com o do banco: desmarcar uma linha até este
        # dia muda o "aqui, no mesmo dia" — a tela refaz a conta sozinha.
        "data_do_saldo": data_do_saldo.isoformat() if data_do_saldo else "",
        # ⚠️ A LISTA INTEIRA, e não mais 15 (14/10/2026). O dono: *"realmente
        # fica limitado, você não está vendo o que é que está colocando"*. É a
        # lista do que SOBRA aqui — e a tela deixa marcar e excluir dali.
        "so_aqui": [{
            "id": l.get("id"),
            "data": l["data"].isoformat() if l.get("data") else "",
            "descricao": (l.get("descricao") or "")[:120],
            "valor": str(l.get("valor") or 0),
            "origem": l.get("origem", ""),
            "repetida": bool(l.get("repetida")),
            "dia_vazio": bool(l.get("dia_vazio")),
            "conciliado": bool(l.get("conciliado")),
        } for l in (conferido.get("so_aqui") or [])[:MAX_SO_AQUI_NA_TELA]],
        "so_aqui_total": len(conferido.get("so_aqui") or []),
        "repetidas_total": sum(1 for l in (conferido.get("so_aqui") or [])
                               if l.get("repetida")),
        # ⚠️ AS LINHAS PRESAS — o aviso que faltava, e que é a resposta ao que o
        # dono viu em 25/09/2026: *"está se tentando colocar registro que já
        # estão lançados"*. Linha da planilha com FITID de outro arquivo não é
        # reconhecida nem adotável, e o extrato a cria em duplicidade. Sem este
        # número na tela, o único jeito de descobrir era pagar duas vezes.
        "presas": [{
            "data": l["data"].isoformat() if l.get("data") else "",
            "descricao": (l.get("descricao") or "")[:120],
            "valor": str(l.get("valor") or 0),
        } for l in (conferido.get("presas") or [])[:15]],
        "presas_total": len(conferido.get("presas") or []),
        # O outro motivo possível: a linha está aqui com o sinal contrário.
        "sinal_trocado": [{
            "data": l["data"].isoformat() if l.get("data") else "",
            "descricao": (l.get("descricao") or "")[:120],
            "valor": str(l.get("valor") or 0),
        } for l in (conferido.get("sinal_trocado") or [])[:15]],
        "sinal_trocado_total": len(conferido.get("sinal_trocado") or []),
        "arquivo_repetido": _arquivo_para_a_tela(
            conferido.get("arquivo_repetido")),
        # ⚠️ A CONFERÊNCIA QUE VALE MAIS QUE TODAS: o saldo que o banco declara
        # no próprio arquivo contra o que existe aqui. Se os dois baterem, o
        # extrato está completo — e isso nenhuma contagem de linhas prova.
        "saldo_banco": str(saldo_banco) if saldo_banco is not None else "",
        "saldo_aqui": str(saldo_aqui),
        "saldo_em": data_do_saldo.isoformat() if data_do_saldo else "",
        "baixado_em": (conferido["baixado_em"].isoformat()
                       if conferido.get("baixado_em") else ""),
        "saldo_conta_antes": str(saldo_antes),
        "saldo_conta_depois": str(saldo_depois),
        "soma_das_novas": str(soma_das_novas),
        "anteriores_total": conferido.get("anteriores_total", 0),
        "aplicacoes_total": conferido.get("aplicacoes_total", 0),
        "aplicacoes_soma": str(conferido.get("aplicacoes_soma") or 0),
        "inicio": (conferido["inicio"].isoformat() if conferido.get("inicio") else ""),
        "saldo_bate": (saldo_banco is not None
                       and Decimal(str(saldo_banco)) == Decimal(str(saldo_aqui))),
    }


def _arquivo_para_a_tela(achado):
    if not achado:
        return None
    return {
        "nome_arquivo": achado.get("nome_arquivo", ""),
        "conta": achado.get("conta", ""),
        "importado_por": achado.get("importado_por", ""),
        "importado_em": (achado["importado_em"].strftime("%d/%m/%Y às %H:%M")
                         if achado.get("importado_em") else ""),
        "linhas_novas": achado.get("linhas_novas", 0),
    }


def ultimos_arquivos(conta_id: int, quantos: int = 8) -> list[dict]:
    """O que já foi importado nesta conta — responde "já mandei este mês?"."""
    if not _pronto() or not conta_id:
        return []
    from .db import consultar
    linhas = consultar(
        "SELECT nome_arquivo, periodo_ini, periodo_fim, linhas_lidas, "
        "       linhas_novas, importado_em, importado_por "
        "  FROM analisesps.conciliacao_arquivo "
        " WHERE conta_id = ? ORDER BY importado_em DESC LIMIT ?",
        (int(conta_id), int(quantos)))
    nomes = ["nome_arquivo", "periodo_ini", "periodo_fim", "linhas_lidas",
             "linhas_novas", "importado_em", "importado_por"]
    return [dict(zip(nomes, linha)) for linha in linhas]


def lembrar_conta_do_extrato(conta_id: int, bankid: str, acctid: str,
                             quem: str = "") -> None:
    """Grava no cadastro o banco e a conta que vieram no arquivo.

    É o que faz o "de qual conta é este extrato?" ser perguntado UMA vez só.
    Não sobrescreve o que já estiver lá: um cadastro certo não pode ser
    trocado por um arquivo que veio de outra conta por engano.
    """
    if not (bankid or acctid):
        return
    from .db import conexao, tem_coluna
    # ⚠️ UM JEITO NOVO DE ESCREVER A MESMA CONTA É GUARDADO À PARTE (06/10/2026).
    # Antes, com o cadastro já preenchido, o jeito novo era descartado — e o
    # mesmo extrato voltava a perguntar a conta toda vez. O do cadastro continua
    # não sendo sobrescrito; o novo vai para `ofx_outros` (050).
    achada = conta_do_extrato(bankid, acctid)
    if achada and achada["id"] == int(conta_id):
        return                                   # já se reconhece
    if achada:
        # O arquivo já é reconhecido como de OUTRA conta: não se ensina o
        # contrário em silêncio — vale o cadastro, e fica no log.
        logger.warning("Conciliação: %s apontou o extrato %s/%s para a conta %s, mas ele "
                       "é reconhecido como da conta %s — nada gravado.",
                       quem or "?", bankid, acctid, conta_id, achada["id"])
        return
    banco, numero = _par(bankid, acctid)
    with conexao() as con:
        con.execute(
            "UPDATE analisesps.conciliacao_conta "
            "   SET ofx_bankid = CASE WHEN ofx_bankid = '' THEN ? ELSE ofx_bankid END, "
            "       ofx_acctid = CASE WHEN ofx_acctid = '' THEN ? ELSE ofx_acctid END "
            " WHERE id = ?",
            (_so_digitos(bankid), str(acctid or "").strip(), int(conta_id)))
        if numero and tem_coluna("conciliacao_conta", "ofx_outros"):
            con.execute(
                "UPDATE analisesps.conciliacao_conta "
                "   SET ofx_outros = CASE WHEN ofx_outros = '' THEN ? "
                "                         ELSE ofx_outros || ',' || ? END "
                " WHERE id = ? AND ofx_acctid <> ? ",
                (f"{banco}:{numero}", f"{banco}:{numero}", int(conta_id),
                 str(acctid or "").strip()))
        con.commit()
    logger.info("Conciliação: %s apontou o extrato %s/%s para a conta %s.",
                quem or "?", bankid, acctid, conta_id)


# ---------------------------------------------------------------------------
# A PLANILHA ANTIGA — trazer o histórico sem perder o que foi anotado nele
# ---------------------------------------------------------------------------
def impressao_da_planilha(conta_id: int, linha: dict, ordem: int = 1) -> str:
    """A identidade de uma linha que veio da planilha.

    Não há FITID: a planilha é uma cópia colada do extrato, sem o
    identificador do banco. Então a identidade é data + valor + descrição
    normalizada, mais a ORDEM da repetição — pelo mesmo motivo do OFX: dois
    pagamentos iguais no mesmo dia são dois, e tratá-los como um faria o
    histórico importado divergir do que estava na planilha.
    """
    import hashlib
    import re as _re
    texto = _re.sub(r"\s+", " ", str(linha.get("descricao") or "")).strip().lower()
    base = (f"planilha|{linha['data'].isoformat()}|{linha['valor']}|{texto}"
            f"|#{ordem}")
    return hashlib.sha256(f"conta{conta_id}|{base}".encode("utf-8")).hexdigest()


def importar_da_planilha(conta_id: int, lido: dict, quem: str = "") -> dict:
    """Grava as linhas de uma aba. Reimportar a mesma aba não duplica nada.

    ⚠️ O QUE FOI ANOTADO NA PLANILHA VEM JUNTO — o "Conciliado" e as colunas
    soltas viram marca e observação. Trazer só os números e deixar o dono
    remarcar dois anos de conciliação tornaria a importação inútil.
    """
    from .db import conexao

    linhas = lido.get("linhas") or []
    vistas: dict = {}
    gravadas = repetidas = 0
    ja_existiam = _impressoes_existentes(conta_id, linhas)

    with conexao() as con:
        for linha in linhas:
            marca_base = (linha["data"], linha["valor"],
                          (linha.get("descricao") or "").strip().lower())
            vistas[marca_base] = vistas.get(marca_base, 0) + 1
            marca = impressao_da_planilha(conta_id, linha, vistas[marca_base])
            cur = con.execute(
                "INSERT INTO analisesps.conciliacao_extrato "
                "  (conta_id, data, descricao, documento, valor, conciliado, "
                "   conciliado_por, conciliado_em, observacao, origem, "
                "   impressao) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, "
                "        CASE WHEN ? THEN now() ELSE NULL END, ?, "
                "        'planilha', ?) "
                # ⚠️ REIMPORTAR PREENCHE O QUE FALTA, E NUNCA APAGA O QUE HÁ.
                # A primeira importação trouxe as linhas SEM observação (um
                # defeito de leitura, corrigido em 24/09/2026), e sem isto o
                # dono teria de apagar tudo e recomeçar para recuperá-las.
                #
                # Só preenche o que está VAZIO: a observação que ele escreveu
                # aqui dentro vale mais que a da planilha, e conciliado só
                # sobe de não para sim — desmarcar o que ele conferiu no
                # sistema porque a planilha está atrasada seria pior que não
                # importar nada.
                "ON CONFLICT (conta_id, impressao) DO UPDATE SET "
                "    observacao = CASE "
                "        WHEN btrim(coalesce(conciliacao_extrato.observacao,'')) = '' "
                "        THEN EXCLUDED.observacao "
                "        ELSE conciliacao_extrato.observacao END, "
                "    documento = CASE "
                "        WHEN btrim(coalesce(conciliacao_extrato.documento,'')) = '' "
                "        THEN EXCLUDED.documento "
                "        ELSE conciliacao_extrato.documento END, "
                "    conciliado = conciliacao_extrato.conciliado OR EXCLUDED.conciliado, "
                "    conciliado_em = coalesce(conciliacao_extrato.conciliado_em, "
                "                             EXCLUDED.conciliado_em), "
                "    conciliado_por = CASE "
                "        WHEN conciliacao_extrato.conciliado_por = '' "
                "        THEN EXCLUDED.conciliado_por "
                "        ELSE conciliacao_extrato.conciliado_por END",
                (conta_id, linha["data"], (linha.get("descricao") or "")[:500],
                 (linha.get("documento") or "")[:60], linha["valor"],
                 bool(linha.get("conciliado")),
                 quem if linha.get("conciliado") else "",
                 bool(linha.get("conciliado")),
                 (linha.get("observacao") or "")[:1000], marca))
            # Com `DO UPDATE`, o banco conta a linha atualizada como afetada.
            # Para a tela dizer a verdade ("quantas entraram" contra "quantas
            # já estavam"), a diferença é vista antes: a conferência da
            # impressão é feita na hora, e não depois.
            if cur.rowcount and marca not in ja_existiam:
                gravadas += 1
            else:
                repetidas += 1
        con.commit()

    logger.info("Conciliação: %s importou a aba %s na conta %s — %s de %s.",
                quem or "?", lido.get("aba", "?"), conta_id, gravadas,
                len(linhas))
    return {"gravadas": gravadas, "repetidas": repetidas,
            "lidas": len(linhas), "aba": lido.get("aba", ""),
            "conciliadas": lido.get("conciliadas", 0),
            "descartadas": len(lido.get("descartadas") or [])}


# ---------------------------------------------------------------------------
# ⚠️ O ENCONTRO DAS DUAS FONTES — o problema que só aparece na segunda semana
#
# O dono importa a planilha (anos de histórico, com o que ele anotou) e depois
# solta um OFX do mesmo período. As duas linhas são o MESMO lançamento, mas a
# do banco tem FITID e a da planilha não — identidades diferentes, e o extrato
# duplicaria inteiro. Pior: a cópia nova viria sem a anotação dele.
#
# Por isso, antes de inserir uma linha do OFX, procura-se uma linha da
# PLANILHA igual em data e valor que ainda não tenha sido confirmada pelo
# banco. Achando, ela é ADOTADA: ganha o FITID e a identidade do banco, e
# mantém a marca de conciliado e a observação que já tinha.
# ---------------------------------------------------------------------------
def _adotar_linha_da_planilha(con, conta_id: int, lanc, marca: str,
                              arquivo_id: int = None) -> bool:
    """Achou a mesma linha vinda da planilha? Então é ela, e não uma nova.

    ⚠️ CASA POR DATA E VALOR EXATO — E NÃO POR MÓDULO, de propósito.

    Em 24/09/2026 eu cheguei a trocar isto por "valor em módulo, e o banco
    decide o sinal", achando que havia um erro de sinal na importação da
    planilha. **Não havia** — o dono conferiu: *"a do sistema está no canto
    certo e está em vermelho, é débito"*. O que ele tinha visto positivo era a
    coluna SAÍDA da tela, que mostra o valor sem o sinal de propósito.

    E casar por módulo criaria um risco novo e pior: uma entrada de 100 e uma
    saída de 100 no mesmo dia, com a planilha tendo trazido só uma delas,
    faria o OFX adotar a errada **e virar o sinal dela** — trocando um
    lançamento verdadeiro por outro, em silêncio.

    Valor exato é a regra certa. O defeito que ele viu era outro, e está
    consertado em `conferir`.

    ⚠️ A ADOÇÃO GUARDA O CAMINHO DE VOLTA — migração 026, 25/09/2026. A
    identidade original da linha vai para `impressao_planilha` e o arquivo que
    adotou fica anotado em `arquivo_id`. Sem os dois, desfazer a importação
    deixava a linha com o FITID de um arquivo apagado: ela não era mais
    reconhecida pela identidade nem podia ser adotada de novo (a adoção exige
    FITID vazio), e o extrato seguinte a DUPLICAVA. Ver o comentário da
    migração 026 — foi isto que o dono viu como "0 já estavam e 1006 são
    novos".
    """
    from .db import tem_coluna

    cur = con.execute(
        "SELECT id, impressao FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND data = ? AND valor = ? "
        "   AND origem = 'planilha' AND fitid = '' "
        " ORDER BY id LIMIT 1",
        (conta_id, lanc.data, lanc.valor))
    achada = cur.fetchone()
    if not achada:
        return False
    if tem_coluna("conciliacao_extrato", "impressao_planilha"):
        con.execute(
            "UPDATE analisesps.conciliacao_extrato "
            "   SET impressao = ?, fitid = ?, arquivo_id = ?, "
            # Só grava a volta na PRIMEIRA adoção: se por algum caminho a
            # linha for adotada duas vezes, a identidade de planilha que vale
            # é a original, não a intermediária.
            "       impressao_planilha = CASE WHEN impressao_planilha = '' "
            "                                THEN impressao "
            "                                ELSE impressao_planilha END, "
            "       alterado_em = now() "
            " WHERE id = ?",
            (marca, (lanc.fitid or "")[:120], arquivo_id, int(achada[0])))
    else:
        # Antes do botão "Aplicar atualizações do banco": segue como antes, sem
        # volta. Melhor adotar sem poder desfazer do que deixar de adotar e
        # duplicar a linha na hora.
        con.execute(
            "UPDATE analisesps.conciliacao_extrato "
            "   SET impressao = ?, fitid = ?, alterado_em = now() "
            " WHERE id = ?",
            (marca, (lanc.fitid or "")[:120], int(achada[0])))
    return True


def _impressoes_existentes(conta_id: int, linhas: list) -> set:
    """Quais destas linhas JÁ estão na conta — perguntado ANTES de gravar.

    Existe porque a gravação passou a ATUALIZAR a linha repetida (para
    preencher observação que faltou), e aí o banco conta as duas coisas como
    "afetada". Sem esta consulta, a tela diria que importou 800 linhas novas
    quando na verdade completou 800 antigas.
    """
    if not _pronto() or not linhas:
        return set()
    from .db import consultar
    vistas: dict = {}
    marcas = []
    for linha in linhas:
        base = (linha["data"], linha["valor"],
                (linha.get("descricao") or "").strip().lower())
        vistas[base] = vistas.get(base, 0) + 1
        marcas.append(impressao_da_planilha(conta_id, linha, vistas[base]))

    achadas = set()
    for i in range(0, len(marcas), 500):
        bloco = marcas[i:i + 500]
        for linha in consultar(
                "SELECT impressao FROM analisesps.conciliacao_extrato "
                f" WHERE conta_id = ? AND impressao IN "
                f"({','.join(['?'] * len(bloco))})",
                tuple([conta_id] + bloco)):
            achadas.add(linha[0])
    return achadas


# ===========================================================================
# O PANORAMA — "como está a empresa em termos de conciliação"
#
# Pedido do dono em 24/09/2026:
#
#   *"Eu queria um dashboard de cada conta (…) a movimentação de cada conta, o
#   volume. (…) Inclusive indicar se tem extrato que falta importar, a última
#   importação. De repente a gente vê 'está tudo conciliado', mas opa, tem
#   muito tempo que não foi importado o extrato. Cadê o extrato dessa conta?
#   Está faltando os meses tais e tais. Para direcionar o operador do que ele
#   precisa fazer. O objetivo é esse: direcionar o que está pendente, o que
#   falta, e ter um panorama geral."*
#
# ⚠️ A PERGUNTA QUE ESTA TELA EXISTE PARA RESPONDER NÃO É "QUANTO TEM", É "NO
# QUE EU NÃO POSSO CONFIAR". Uma conta 100% conciliada cujo último extrato é
# de três meses atrás está PIOR do que uma com pendências e extrato de ontem —
# e olhando só o percentual de conciliado ela pareceria a melhor de todas.
# Por isso o buraco de extrato vem antes do resto, em destaque.
# ===========================================================================
MESES_CURTOS = ["jan", "fev", "mar", "abr", "mai", "jun",
                "jul", "ago", "set", "out", "nov", "dez"]


def anos_com_movimento() -> list[int]:
    """Os anos que têm lançamento, do mais novo para o mais velho."""
    if not _pronto():
        return []
    from .db import consultar
    linhas = consultar(
        "SELECT DISTINCT extract(year FROM data)::int AS ano "
        "  FROM analisesps.conciliacao_extrato ORDER BY 1 DESC")
    return [int(linha[0]) for linha in linhas if linha[0]]


def panorama(ano: int) -> dict:
    """Uma linha por conta, com o que o operador precisa fazer.

    ⚠️ DUAS CONSULTAS, E SÓ DUAS. Uma por conta seria vinte idas ao banco numa
    tela que se abre o dia inteiro. Aqui o banco agrupa por conta e por mês de
    uma vez, e o resto é aritmética em Python sobre no máximo 12×N linhas.
    """
    if not _pronto():
        return {"pronto": False, "contas": [], "ano": ano}
    from .db import consultar

    todas = contas(so_ativas=True)
    if not todas:
        return {"pronto": True, "contas": [], "ano": ano, "resumo": {}}

    # 1) O movimento do ano, por conta e por mês.
    por_conta: dict = {}
    for linha in consultar(
            "SELECT conta_id, extract(month FROM data)::int AS mes, "
            "       count(*), coalesce(sum(valor), 0), "
            "       count(*) FILTER (WHERE NOT conciliado), "
            "       coalesce(sum(valor) FILTER (WHERE NOT conciliado), 0), "
            "       count(*) FILTER (WHERE btrim(coalesce(observacao,'')) <> ''), "
            "       coalesce(sum(valor) FILTER (WHERE valor > 0), 0), "
            "       coalesce(sum(valor) FILTER (WHERE valor < 0), 0) "
            "  FROM analisesps.conciliacao_extrato "
            " WHERE extract(year FROM data) = ? AND " + _so_o_que_vale() +
            " GROUP BY 1, 2", (int(ano),)):
        (conta_id, mes, quantas, soma, pendentes, pendente_valor,
         com_obs, entradas, saidas) = linha
        por_conta.setdefault(int(conta_id), {})[int(mes)] = {
            "quantidade": int(quantas or 0), "soma": soma or 0,
            "pendentes": int(pendentes or 0),
            "pendentes_valor": pendente_valor or 0,
            "com_observacao": int(com_obs or 0),
            "entradas": entradas or 0, "saidas": saidas or 0,
        }

    # 2) A última importação e o último lançamento de cada conta — SEM recorte
    #    de ano: "o extrato está atrasado" é sobre hoje, não sobre 2025.
    ultimos: dict = {}
    for linha in consultar(
            "SELECT c.id, "
            "       (SELECT max(a.importado_em) FROM analisesps.conciliacao_arquivo a "
            "         WHERE a.conta_id = c.id), "
            "       (SELECT max(e.data) FROM analisesps.conciliacao_extrato e "
            "         WHERE e.conta_id = c.id), "
            "       (SELECT count(*) FROM analisesps.conciliacao_extrato e "
            "         WHERE e.conta_id = c.id AND NOT e.conciliado AND "
            + _so_o_que_vale("e") + ") "
            "  FROM analisesps.conciliacao_conta c WHERE c.ativa"):
        ultimos[int(linha[0])] = {"importado_em": linha[1],
                                  "ate": linha[2],
                                  "pendentes_total": int(linha[3] or 0)}

    from .horario import agora
    hoje = agora().date()
    saida = []
    for conta in todas:
        meses = por_conta.get(conta["id"], {})
        ultimo = ultimos.get(conta["id"], {})
        saida.append(_linha_do_panorama(conta, meses, ultimo, ano, hoje))

    return {
        "pronto": True, "ano": ano, "contas": saida,
        "resumo": _resumo_do_panorama(saida),
        "meses": MESES_CURTOS,
    }


def _linha_do_panorama(conta: dict, meses: dict, ultimo: dict, ano: int,
                       hoje) -> dict:
    """O que dizer sobre UMA conta — e, principalmente, o que ela precisa.

    ⚠️ A DIFERENÇA ENTRE "BURACO" E "AINDA NÃO VEIO" É O CORAÇÃO DESTA TELA.

    Um mês sem lançamento DEPOIS do último que tem é extrato que ainda não foi
    trazido — normal no mês corrente, preocupante em março se estamos em
    setembro. Um mês sem lançamento ENTRE dois que têm é **buraco**: o extrato
    pulou um pedaço, e o saldo dali para a frente está errado sem ninguém
    saber. São problemas diferentes e o operador faz coisas diferentes com
    cada um — misturá-los num "faltam 4 meses" esconderia o que importa.
    """
    com_dado = sorted(m for m, v in meses.items() if v["quantidade"])
    ultimo_mes_do_ano = 12 if ano < hoje.year else hoje.month

    buracos, nao_vieram = [], []
    if com_dado:
        for mes in range(com_dado[0], ultimo_mes_do_ano + 1):
            if mes in com_dado:
                continue
            (buracos if mes < com_dado[-1] else nao_vieram).append(mes)
    elif ano <= hoje.year:
        # Nenhum lançamento no ano inteiro.
        nao_vieram = list(range(1, ultimo_mes_do_ano + 1))

    def soma(campo):
        return sum(v[campo] for v in meses.values())

    # ⚠️ A HORA DO BANCO É UTC; `hoje` é a data de Brasília. Sem converter, uma
    # importação feita às 22h aparecia como "importado há -1 dias" — porque em
    # UTC já era o dia seguinte. O piso em 0 guarda o resto: relógio do banco
    # adiantado não deve virar número negativo na tela.
    importado_em = ultimo.get("importado_em")
    dias_sem_importar = None
    if importado_em:
        from .horario import para_brasilia
        try:
            dias_sem_importar = max(0, (hoje - para_brasilia(importado_em).date()).days)
        except AttributeError:
            dias_sem_importar = None

    # ⚠️ O ATRASO É MEDIDO PELO ÚLTIMO LANÇAMENTO, não pela última importação.
    # Importar um extrato velho hoje deixaria "importado há 0 dias" numa conta
    # que continua sem o mês passado — e a tela estaria mentindo.
    ate = ultimo.get("ate")
    # Piso em 0 pelo mesmo motivo: lançamento com data futura (acontece em
    # agendamento) não deve virar "há -3 dias" na tela.
    dias_sem_extrato = max(0, (hoje - ate).days) if ate else None

    quantidade = soma("quantidade")
    pendentes = soma("pendentes")
    return {
        "id": conta["id"],
        "nome": conta["nome"],
        "banco": conta["banco"],
        "tem_saldo_inicial": bool(conta.get("saldo_inicial_em")),
        "saldo": saldo_da_conta(conta["id"]),
        "quantidade": quantidade,
        "pendentes": pendentes,
        "pendentes_valor": soma("pendentes_valor"),
        "conciliados": quantidade - pendentes,
        "por_cento": round(100 * (quantidade - pendentes) / quantidade)
        if quantidade else None,
        "com_observacao": soma("com_observacao"),
        "entradas": soma("entradas"),
        "saidas": soma("saidas"),
        "movimento": soma("entradas") + abs(soma("saidas")),
        "meses": {m: meses.get(m, {}).get("quantidade", 0)
                  for m in range(1, 13)},
        "buracos": buracos,
        "buracos_nome": ", ".join(MESES_CURTOS[m - 1] for m in buracos),
        "nao_vieram": nao_vieram,
        "nao_vieram_nome": ", ".join(MESES_CURTOS[m - 1] for m in nao_vieram),
        "ate": ate,
        "dias_sem_extrato": dias_sem_extrato,
        "importado_em": importado_em,
        "dias_sem_importar": dias_sem_importar,
        "pendentes_total": ultimo.get("pendentes_total", 0),
        "recado": _recado_da_conta(conta, buracos, nao_vieram,
                                   dias_sem_extrato, pendentes),
    }


def _recado_da_conta(conta: dict, buracos: list, nao_vieram: list,
                     dias_sem_extrato, pendentes: int) -> dict:
    """A frase que diz ao operador o que fazer com ESTA conta, agora.

    ⚠️ UMA FRASE SÓ, A MAIS URGENTE. Listar tudo o que está imperfeito em cada
    conta faria a tela virar um mural que ninguém lê. A ordem é a do estrago:
    buraco no extrato (o saldo está errado e ninguém sabe) vem antes de
    extrato atrasado, que vem antes de falta conciliar, que vem antes de falta
    o saldo inicial.
    """
    if buracos:
        nomes = ", ".join(MESES_CURTOS[m - 1] for m in buracos)
        return {"grau": "ruim",
                "texto": f"faltam os meses de {nomes} — o extrato pulou um "
                         "pedaço, e o saldo daí para a frente está errado"}
    if dias_sem_extrato is not None and dias_sem_extrato > 45:
        return {"grau": "ruim",
                "texto": f"sem extrato há {dias_sem_extrato} dias — traga o "
                         "OFX antes de confiar no saldo"}
    if nao_vieram:
        nomes = ", ".join(MESES_CURTOS[m - 1] for m in nao_vieram)
        return {"grau": "atencao",
                "texto": f"ainda não veio o extrato de {nomes}"}
    if dias_sem_extrato is not None and dias_sem_extrato > 15:
        return {"grau": "atencao",
                "texto": f"último lançamento há {dias_sem_extrato} dias"}
    if pendentes:
        return {"grau": "atencao",
                "texto": f"{pendentes} lançamento(s) por conciliar"}
    if not conta.get("saldo_inicial_em"):
        return {"grau": "atencao",
                "texto": "sem data de início — o saldo pode não bater"}
    return {"grau": "bom", "texto": "em dia"}


def _resumo_do_panorama(linhas: list) -> dict:
    """O cabeçalho: quantas contas estão bem e quantas precisam de alguém."""
    return {
        "contas": len(linhas),
        "em_dia": sum(1 for x in linhas if x["recado"]["grau"] == "bom"),
        "atencao": sum(1 for x in linhas if x["recado"]["grau"] == "atencao"),
        "ruim": sum(1 for x in linhas if x["recado"]["grau"] == "ruim"),
        "com_buraco": sum(1 for x in linhas if x["buracos"]),
        "pendentes": sum(x["pendentes"] for x in linhas),
        "pendentes_valor": sum(x["pendentes_valor"] for x in linhas),
        "com_observacao": sum(x["com_observacao"] for x in linhas),
        "movimento": sum(x["movimento"] for x in linhas),
        "entradas": sum(x["entradas"] for x in linhas),
        "saidas": sum(x["saidas"] for x in linhas),
        "sem_saldo_inicial": sum(1 for x in linhas
                                 if not x["tem_saldo_inicial"]),
    }


# ===========================================================================
# DESFAZER UMA IMPORTAÇÃO — 24/09/2026
#
# *"Com isso, o que é que eu vejo? Tem que ter alguma forma de retroceder um
# erro, né?"*
#
# Ele está certo, e o caso dele mostra por quê: uma aba importada com o sinal
# trocado deixa o extrato errado, e sem desfazer a única saída seria apagar a
# conta inteira e recomeçar.
#
# ⚠️ TRÊS COISAS QUE O DESFAZER NÃO PODE FAZER, e cada uma virou uma regra:
#
# 1. **Não apaga linha que já foi lançada no OMIE.** Lá fora existe um título
#    com aquele número; sumir com a linha daqui deixaria o OMIE com um
#    lançamento que nada mais explica, e ninguém descobriria a origem.
# 2. **Não apaga em silêncio o que foi conciliado ou anotado.** Isso é
#    trabalho de gente. A tela conta quantas são ANTES, e ele decide.
# 3. **Não apaga o que veio de outra origem.** Desfazer um OFX tira o que
#    AQUELE arquivo trouxe — não o que a planilha trouxe no mesmo dia.
# ===========================================================================
def o_que_o_desfazer_apaga(conta_id: int, arquivo_id: int = None,
                           aba: str = "") -> dict:
    """O que sumiria se desfizesse. NÃO apaga nada — é para ele decidir."""
    if not _pronto():
        return {"pode": False, "erro": "A conciliação ainda não foi ligada."}
    from .db import consultar_um

    onde, params = _onde_do_desfazer(conta_id, arquivo_id, aba)
    if not onde:
        return {"pode": False, "erro": "Diga o que desfazer."}

    linha = consultar_um(
        "SELECT count(*), coalesce(sum(valor), 0), "
        "       count(*) FILTER (WHERE conciliado), "
        "       count(*) FILTER (WHERE btrim(coalesce(observacao,'')) <> ''), "
        "       count(*) FILTER (WHERE coalesce(omie_codigo, 0) <> 0) "
        f"  FROM analisesps.conciliacao_extrato{onde}", tuple(params))
    quantas, soma, conciliadas, anotadas, no_omie = linha or (0, 0, 0, 0, 0)
    return {
        "pode": True,
        "quantas": int(quantas or 0),
        "soma": soma or 0,
        "conciliadas": int(conciliadas or 0),
        "anotadas": int(anotadas or 0),
        "no_omie": int(no_omie or 0),
        # ⚠️ ESTAS NÃO SÃO APAGADAS, SÃO DEVOLVIDAS — ver `_devolver_adotadas`.
        # Dizer o número separado importa: se elas entrassem em "quantas", a
        # tela avisaria que vai apagar linha da planilha, o que é falso e
        # faria qualquer um desistir de desfazer.
        "devolvidas": _quantas_adotadas(conta_id, arquivo_id),
    }


def _quantas_adotadas(conta_id: int, arquivo_id=None) -> int:
    """Quantas linhas da planilha este arquivo adotou. 0 antes da migração."""
    if not arquivo_id:
        return 0
    from .db import consultar_um, tem_coluna
    if not tem_coluna("conciliacao_extrato", "impressao_planilha"):
        return 0
    linha = consultar_um(
        "SELECT count(*) FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND arquivo_id = ? AND impressao_planilha <> ''",
        (int(conta_id), int(arquivo_id)))
    return int((linha or [0])[0] or 0)


def _devolver_adotadas(con, conta_id: int, arquivo_id) -> int:
    """Devolve à planilha as linhas que este arquivo havia adotado.

    ⚠️ SEM ISTO O DESFAZER DEIXAVA UM FANTASMA, e é o defeito que o dono viu em
    25/09/2026 como *"está se tentando colocar registro que já estão
    lançados"*. A linha adotada tem origem 'planilha', então o desfazer (que
    apaga só origem 'ofx') não a tocava — e ela ficava carregando o FITID e a
    identidade de um arquivo apagado. Aí ela não era mais reconhecida pela
    identidade NEM podia ser adotada de novo, porque a adoção exige FITID
    vazio. A importação seguinte a criava outra vez, duplicando o lançamento.

    Devolver é restaurar a identidade original (`impressao_planilha`) e limpar
    o FITID. O que foi CONCILIADO e o que foi ANOTADO ficam: aquilo é trabalho
    de gente e não veio do arquivo.
    """
    if not arquivo_id:
        return 0
    from .db import tem_coluna
    if not tem_coluna("conciliacao_extrato", "impressao_planilha"):
        return 0
    cur = con.execute(
        "UPDATE analisesps.conciliacao_extrato "
        "   SET impressao = impressao_planilha, impressao_planilha = '', "
        "       fitid = '', arquivo_id = NULL, alterado_em = now() "
        " WHERE conta_id = ? AND arquivo_id = ? AND impressao_planilha <> ''",
        (int(conta_id), int(arquivo_id)))
    return cur.rowcount or 0


def _onde_do_desfazer(conta_id: int, arquivo_id=None, aba: str = ""):
    """O recorte do desfazer. Fechado de propósito: ou um arquivo, ou uma aba."""
    from .db import tem_coluna
    if arquivo_id:
        return (" WHERE conta_id = ? AND arquivo_id = ? AND origem = 'ofx'",
                [int(conta_id), int(arquivo_id)])
    if str(aba or "").strip():
        # A aba não fica na linha; o que marca é a origem 'planilha' desta
        # conta. Uma conta recebe UMA aba, então é o mesmo recorte.
        return (" WHERE conta_id = ? AND origem = 'planilha'", [int(conta_id)])
    return ("", [])


def desfazer(conta_id: int, arquivo_id: int = None, aba: str = "",
             levar_o_que_esta_no_omie: bool = False, quem: str = "") -> dict:
    """Apaga o que aquela importação trouxe. Devolve o que foi e o que ficou.

    ⚠️ O QUE ESTÁ NO OMIE FICA, a menos que ele mande o contrário — e mesmo
    mandando, a linha só sai daqui: o título no OMIE continua lá, e é ele que
    precisa ser desfeito por lá. A tela diz isso.
    """
    from .db import conexao, consultar

    antes = o_que_o_desfazer_apaga(conta_id, arquivo_id, aba)
    if not antes.get("pode"):
        raise ErroDaConciliacao(antes.get("erro") or "Não dá para desfazer.")

    onde, params = _onde_do_desfazer(conta_id, arquivo_id, aba)
    if not levar_o_que_esta_no_omie:
        onde += " AND coalesce(omie_codigo, 0) = 0"

    # Guardados ANTES de apagar, para a tela poder dizer o que sumiu.
    apagadas = consultar(
        "SELECT id, data, descricao, valor "
        f"  FROM analisesps.conciliacao_extrato{onde} ORDER BY data, id "
        " LIMIT 2000", tuple(params))

    with conexao() as con:
        # ⚠️ DEVOLVER VEM ANTES DE APAGAR, e a ordem não é gosto: as linhas
        # adotadas apontam para este arquivo, e apagar a ficha do arquivo
        # primeiro tiraria delas o único jeito de serem encontradas.
        devolvidas = _devolver_adotadas(con, conta_id, arquivo_id)
        cur = con.execute(
            f"DELETE FROM analisesps.conciliacao_extrato{onde}", tuple(params))
        quantas = cur.rowcount or 0
        if arquivo_id:
            con.execute(
                "DELETE FROM analisesps.conciliacao_arquivo "
                " WHERE id = ? AND conta_id = ? "
                "   AND NOT EXISTS (SELECT 1 FROM analisesps.conciliacao_extrato "
                "                    WHERE arquivo_id = ?)",
                (int(arquivo_id), int(conta_id), int(arquivo_id)))
        con.commit()

    logger.warning("Conciliação: %s DESFEZ uma importação na conta %s — "
                   "%s linha(s) apagada(s) e %s devolvida(s) à planilha.",
                   quem or "?", conta_id, quantas, devolvidas)
    return {
        "apagadas": quantas,
        "devolvidas": devolvidas,
        "ficaram_no_omie": antes["no_omie"] if not levar_o_que_esta_no_omie else 0,
        "conciliadas_que_sumiram": antes["conciliadas"],
        "anotadas_que_sumiram": antes["anotadas"],
        "amostra": [{"data": l[1], "descricao": (l[2] or "")[:80],
                     "valor": l[3]} for l in apagadas[:10]],
    }


# ===========================================================================
# O PANORAMA, SEGUNDA CAMADA — 24/09/2026
#
# *"O panorama das contas tá legal, mas eu tô achando ainda meio pobre. Dá
# para ter mais coisa."*
#
# ⚠️ E "MAIS COISA" NÃO É MAIS NÚMERO. A tentação aqui é encher a tela de
# totais — e total ninguém age sobre. O que um gestor faz com o panorama é
# DECIDIR ONDE MEXER: onde o dinheiro está parado sem conferência, quem está
# fazendo o trabalho, o que o mês passado esconde que este mês repete.
#
# Por isso o que entra aqui responde pergunta, não preenche espaço:
#
#   - **o mês a mês da empresa**, para ver a curva e não só o total do ano;
#   - **o que está velho e ainda por conciliar** — pendência de três meses
#     atrás é problema diferente de pendência de ontem;
#   - **os maiores lançamentos sem conferência**, que é onde o risco está
#     concentrado (uma pendência de R$ 200 mil não é igual a cem de R$ 2 mil);
#   - **quem conciliou quanto**, porque conciliação é trabalho de gente e o
#     gestor precisa saber se está tudo nas costas de uma pessoa;
#   - **o que ainda não foi lançado no OMIE**, o outro trabalho que a tela
#     tornou possível.
# ===========================================================================
def panorama_do_ano(ano: int) -> dict:
    """A segunda camada do panorama: a curva, o risco e o trabalho."""
    if not _pronto():
        return {}
    from .db import consultar, consultar_um
    from .horario import agora

    hoje = agora().date()

    # 1) O mês a mês da empresa inteira — a curva, não o total.
    meses = []
    for linha in consultar(
            "SELECT extract(month FROM data)::int, count(*), "
            "       coalesce(sum(valor) FILTER (WHERE valor > 0), 0), "
            "       coalesce(sum(valor) FILTER (WHERE valor < 0), 0), "
            "       count(*) FILTER (WHERE NOT conciliado) "
            "  FROM analisesps.conciliacao_extrato "
            " WHERE extract(year FROM data) = ? AND " + _so_o_que_vale() +
            " GROUP BY 1 ORDER BY 1",
            (int(ano),)):
        meses.append({"mes": int(linha[0]), "quantidade": int(linha[1] or 0),
                      "entradas": linha[2] or 0, "saidas": linha[3] or 0,
                      "pendentes": int(linha[4] or 0)})

    # 2) ⚠️ A PENDÊNCIA VELHA. Pendência de ontem é fila; de três meses atrás é
    #    problema. Somá-las num número só apagaria exatamente essa diferença.
    velhas = consultar_um(
        "SELECT count(*) FILTER (WHERE data < ? - INTERVAL '90 days'), "
        "       coalesce(sum(valor) FILTER (WHERE data < ? - INTERVAL '90 days'), 0), "
        "       count(*) FILTER (WHERE data < ? - INTERVAL '30 days' "
        "                          AND data >= ? - INTERVAL '90 days'), "
        "       min(data) "
        "  FROM analisesps.conciliacao_extrato WHERE NOT conciliado AND "
        + _so_o_que_vale(), (hoje, hoje, hoje, hoje))

    # 3) Onde o risco está concentrado: os maiores sem conferência.
    maiores = [{
        "id": l[0], "conta": l[1], "data": l[2],
        "descricao": (l[3] or "")[:70], "valor": l[4], "conta_id": l[5],
    } for l in consultar(
        "SELECT e.id, c.nome, e.data, e.descricao, e.valor, e.conta_id "
        "  FROM analisesps.conciliacao_extrato e "
        "  JOIN analisesps.conciliacao_conta c ON c.id = e.conta_id "
        " WHERE NOT e.conciliado AND " + _so_o_que_vale("e") +
        " ORDER BY abs(e.valor) DESC LIMIT 10")]

    # 4) Quem fez o trabalho. Conciliação é trabalho de gente.
    quem = [{"nome": l[0] or "(sem nome)", "quantas": int(l[1] or 0),
             "ultima": l[2]} for l in consultar(
        "SELECT conciliado_por, count(*), max(conciliado_em) "
        "  FROM analisesps.conciliacao_extrato "
        " WHERE conciliado AND extract(year FROM data) = ? AND " + _so_o_que_vale() +
        " GROUP BY 1 ORDER BY 2 DESC LIMIT 8", (int(ano),))]

    return {
        "meses": meses,
        "pendente_velha": int((velhas or (0,))[0] or 0),
        "pendente_velha_valor": (velhas or (0, 0))[1] or 0,
        "pendente_media": int((velhas or (0, 0, 0))[2] or 0),
        "pendente_mais_antiga": (velhas or (0, 0, 0, None))[3],
        "maiores_pendentes": maiores,
        "quem_conciliou": quem,
        "no_omie": _resumo_do_omie(ano),
    }


def _resumo_do_omie(ano: int) -> dict:
    """Quanto já foi lançado no OMIE, e quanto poderia ser.

    ⚠️ NUNCA DERRUBA A TELA: as colunas do OMIE são da migração 021, e o
    código sobe antes de o botão ser apertado.
    """
    from .db import consultar_um, tem_coluna
    if not tem_coluna("conciliacao_extrato", "omie_codigo"):
        return {"ligado": False}
    linha = consultar_um(
        "SELECT count(*) FILTER (WHERE coalesce(omie_codigo, 0) <> 0), "
        "       coalesce(sum(valor) FILTER (WHERE coalesce(omie_codigo, 0) <> 0), 0), "
        "       count(*) FILTER (WHERE omie_situacao IN ('falhou', 'sem_baixa', "
        "                                               'enviando', "
        "                                               'meia_transferencia')) "
        "  FROM analisesps.conciliacao_extrato "
        " WHERE extract(year FROM data) = ?", (int(ano),))
    return {"ligado": True,
            "lancados": int((linha or (0,))[0] or 0),
            "lancados_valor": (linha or (0, 0))[1] or 0,
            "com_problema": int((linha or (0, 0, 0))[2] or 0)}


# ---------------------------------------------------------------------------
# A SP DE CADA SAÍDA DO EXTRATO — 07/10/2026
#
# O dono: *"será que a gente consegue cruzar a conciliação do extrato com os
# números das SPs? (…) identificar pela conta de pagamento, data, valor (…) na
# planilha de pagamento também tem a data que foi pago (…) às vezes acontece
# de a planilha não atualizar na hora que é feita a baixa. Pelo menos o que
# der. E ser clicável, para abrir o pipe."*
#
# A regra, da mais forte para a mais fraca, SEMPRE com o mesmo valor:
#   1. a data de pagamento da SP é o dia do lançamento        → "pago"
#   2. a data de pagamento ou o vencimento a até 3 dias       → "provável"
# A conta tem de bater (pelos números da conta: nome, número, OFX e os outros
# jeitos do extrato); SP sem conta preenchida entra, dita como tal. Nada é
# gravado: é leitura, para quem confere — e a SP que ainda está "Pagar" com o
# lançamento no banco é a planilha que não baixou, e a etiqueta diz isso.
# ---------------------------------------------------------------------------
JANELA_DA_SP = 3


def _digitos_sem_zero(texto) -> str:
    return re.sub(r"\D", "", str(texto or "")).lstrip("0")


def numeros_da_conta(conta: dict) -> set:
    """Os jeitos de escrever esta conta, só dígitos (4 ou mais)."""
    saida = set()
    for campo in ("nome", "numero", "ofx_acctid"):
        d = _digitos_sem_zero(conta.get(campo))
        if len(d) >= 4:
            saida.add(d)
    for _banco, numero in _outros_numeros().get(conta.get("id"), []):
        d = _digitos_sem_zero(numero)
        if len(d) >= 4:
            saida.add(d)
    return saida


def conta_da_sp_confere(texto_da_sp, numeros: set, nome: str = "") -> bool | None:
    """True/False se a conta da SP é (ou não) esta; None se a SP não diz."""
    texto = " ".join(str(texto_da_sp or "").split())
    if not texto:
        return None
    if nome and texto.upper() == " ".join(str(nome).split()).upper():
        return True
    d = _digitos_sem_zero(texto)
    if len(d) < 4:
        return False
    # Com ou sem o dígito, com ou sem a agência na frente.
    return any(d == n or d.startswith(n) or n.startswith(d) or d.endswith(n)
               or n.endswith(d) for n in numeros)


# Palavras que aparecem em qualquer descrição de extrato ou nome de empresa e
# não identificam ninguém.
PALAVRAS_SEM_NOME = {
    "LTDA", "EIRELI", "EPP", "MEI", "SA", "S/A", "CIA", "COMERCIO", "SERVICOS",
    "PIX", "TED", "DOC", "TEF", "PAGTO", "PAGAMENTO", "PAG", "BOLETO", "TIT",
    "TITULO", "COBRANCA", "TRANSF", "TRANSFERENCIA", "ENVIADO", "ENVIADA",
    "RECEBIDO", "DEBITO", "CREDITO", "CONTA", "BANCO", "AGENCIA", "OUTRA",
    "OUTROS", "DES", "DEB", "AUT", "ELETRON", "ELETRONICO", "FORNECEDOR",
    "DOS", "DAS", "COM", "PARA", "POR"}


def _palavras_do_nome(texto) -> set:
    """As palavras que identificam alguém: sem acento, maiúsculas, 3+ letras,
    fora as genéricas de extrato e de razão social."""
    import unicodedata
    cru = unicodedata.normalize("NFKD", str(texto or ""))
    limpo = "".join(c for c in cru if not unicodedata.combining(c)).upper()
    return {p for p in re.findall(r"[A-Z]{3,}", limpo) if p not in PALAVRAS_SEM_NOME}


# O BEEVALE COBRA 1,5% POR CIMA (08/10/2026). O dono: *"quando o credor do
# extrato for Beevale Pagamentos e Benefícios Ltda, ou tiver algo como Beevale,
# Bee Vale (…) a maioria desses lançamentos tem 1,5% de acréscimo em relação ao
# valor da SP"*. Para essas saídas, a SP procurada vale o lançamento ÷ 1,015.
ACRESCIMO_BEEVALE = Decimal("1.015")
_CENTAVO = Decimal("0.01")


def e_beevale(descricao) -> bool:
    """"BEEVALE", "Bee Vale", "BEE-VALE PAGAMENTOS"… — sem acento e sem espaço."""
    import unicodedata
    cru = unicodedata.normalize("NFKD", str(descricao or ""))
    limpo = "".join(c for c in cru if c.isalpha() and not unicodedata.combining(c))
    return "BEEVALE" in limpo.upper()


def valores_sem_acrescimo_beevale(valor: Decimal) -> list:
    """Os valores de SP que, com 1,5% por cima, dão EXATAMENTE este lançamento
    no centavo — arredondando ou cortando o centavo, que não se sabe qual dos
    dois o BeeVale faz. Costuma ser um só."""
    from decimal import ROUND_DOWN, ROUND_HALF_UP
    base = (valor / ACRESCIMO_BEEVALE).quantize(_CENTAVO)
    return [v for v in (base - _CENTAVO, base, base + _CENTAVO)
            if v > 0 and valor in {(v * ACRESCIMO_BEEVALE).quantize(_CENTAVO, r)
                                   for r in (ROUND_HALF_UP, ROUND_DOWN)}]


def _procurados_das_saidas(saidas: list) -> dict:
    """`{id da linha: [(valor da SP, com acréscimo BeeVale?)]}`."""
    procurados = {}
    for l in saidas:
        valor = abs(Decimal(str(l["valor"]))).quantize(_CENTAVO)
        procurados[l["id"]] = [(valor, False)] + (
            [(v, True) for v in valores_sem_acrescimo_beevale(valor)]
            if e_beevale(l.get("descricao")) else [])
    return procurados


def _sps_candidatas(valores, ini, fim) -> list:
    """As SPs não canceladas com um destes valores e a data de pagamento ou o
    vencimento entre `ini` e `fim`. Uma consulta só — levanta se falhar."""
    from .consultas import SQL_STATUS_AGEND
    from .db import consultar
    if not valores:
        return []
    return consultar(
        "SELECT id, coalesce(conta,''), valor_num, data_pagamento_d, vencimento_d, "
        "       trim(coalesce(status_pgt,'')), coalesce(credor,''), "
        f"      ({SQL_STATUS_AGEND}), coalesce(anexo_link,''), coalesce(comprovante,'') "
        "  FROM analisesps.sps "
        f" WHERE valor_num IN ({','.join(['?'] * len(valores))}) "
        "   AND ((data_pagamento_d BETWEEN ? AND ?) OR (vencimento_d BETWEEN ? AND ?)) "
        "   AND lower(trim(coalesce(status_pgt,''))) NOT LIKE 'cancel%' "
        " LIMIT 5000", tuple(valores) + (ini, fim, ini, fim))


def _casar_saidas_com_sps(conta: dict, numeros: set, saidas: list,
                          procurados: dict, candidatas: list) -> dict:
    """A regra do casamento, sem ir ao banco — a MESMA para a tela da
    Conciliação (`sps_das_linhas`) e para a etiqueta "Conciliado" das
    Solicitações (`conciliadas_das_sps`), para as duas nunca divergirem."""
    por_valor: dict = {}
    for sp_id, conta_sp, valor, pago_em, venc, status, credor, agend, anexo, comp in candidatas:
        confere = conta_da_sp_confere(conta_sp, numeros, conta.get("nome", ""))
        if confere is False:
            continue
        por_valor.setdefault(Decimal(str(valor)).quantize(Decimal("0.01")), []).append(
            {"id": str(sp_id), "pago_em": pago_em, "venc": venc, "status": status,
             "status_agend": agend or "", "credor": credor, "conta_ok": bool(confere),
             "anexo_link": anexo, "comprovante": comp})
    saida = {}
    for l in saidas:
        fortes, provaveis = [], []
        for valor, com_acrescimo in procurados[l["id"]]:
            extra = {"beevale": True} if com_acrescimo else {}
            for c in por_valor.get(valor, []):
                if c["pago_em"] == l["data"]:
                    fortes.append(dict(c, como="pago no dia", **extra))
                elif ((c["pago_em"] and abs((c["pago_em"] - l["data"]).days) <= JANELA_DA_SP)
                      or (c["venc"] and abs((c["venc"] - l["data"]).days) <= JANELA_DA_SP)):
                    provaveis.append(dict(c, como="data próxima", **extra))
        achadas = fortes or provaveis
        # ⚠️ O NOME DESEMPATA (07/10/2026). O dono: *"às vezes pode ter uma conta
        # com o mesmo valor no mesmo dia (…) a descrição do extrato às vezes tem o
        # nome de uma pessoa, uma porção do nome do fornecedor — cruzar com o
        # credor"*. Cada candidata ganha quantas palavras do credor aparecem na
        # descrição; havendo quem tenha mais que as outras, só ela fica.
        if achadas:
            palavras = _palavras_do_nome(l.get("descricao"))
            for c in achadas:
                c["nome_confere"] = len(_palavras_do_nome(c["credor"]) & palavras)
            melhor = max(c["nome_confere"] for c in achadas)
            if melhor and len(achadas) > 1:
                achadas = [c for c in achadas if c["nome_confere"] == melhor]
        if achadas:
            saida[l["id"]] = [dict(
                c, link=f"https://app.pipefy.com/open-cards/{c['id']}",
                sem_baixa=c["status"].lower() not in ("pago", "pago parcial"))
                for c in achadas[:4]]
    return saida


def sps_das_linhas(conta: dict | None, linhas: list) -> dict:
    """`{id da linha: [{id, link, como, status, sem_baixa, credor, conta_ok}]}` —
    as SPs que casam com cada SAÍDA da página. Nunca levanta."""
    import datetime as dt
    if not conta or not linhas:
        return {}
    saidas = [l for l in linhas if l.get("valor") is not None and l["valor"] < 0
              and l.get("data")]
    if not saidas:
        return {}
    numeros = numeros_da_conta(conta)
    procurados = _procurados_das_saidas(saidas)
    valores = sorted({v for lista in procurados.values() for v, _ in lista})
    ini = min(l["data"] for l in saidas) - dt.timedelta(days=JANELA_DA_SP)
    fim = max(l["data"] for l in saidas) + dt.timedelta(days=JANELA_DA_SP)
    try:
        candidatas = _sps_candidatas(valores, ini, fim)
    except Exception:  # noqa: BLE001 — a conciliação abre sem o cruzamento
        logger.exception("Conciliação: não consegui cruzar com as SPs")
        return {}
    return _casar_saidas_com_sps(conta, numeros, saidas, procurados, candidatas)


# ---------------------------------------------------------------------------
# A ETIQUETA "CONCILIADO" NAS SOLICITAÇÕES E NO LOTE (24/12/2026)
#
# O dono: *"na parte de conciliação nós temos a tag de pago (…) eu queria que
# lá na tela de solicitação, no lote, aparecesse se está conciliado (…) a gente
# cruza aí o extrato com a informação da SP, né? E já fica sabendo que está
# conciliado."*
#
# É o MESMO cruzamento da tela da Conciliação, ao contrário: lá se parte da
# linha do extrato e se acha a SP; aqui se parte das SPs da página e se acham
# as linhas do extrato que as apontam. A regra é a mesma função
# (`_casar_saidas_com_sps`), então a etiqueta e a tela nunca discordam.
#
# Nada é gravado. Custo: QUATRO consultas por página, seja de 20 ou de 200 SPs
# (as linhas do extrato, as contas, os outros números das contas e as SPs
# candidatas) — nenhuma ida ao Google nem ao OMIE.
#
# ⚠️ AMBIGUIDADE: uma linha do extrato que casa com duas SPs (mesmo valor,
# mesma conta, mesmo dia, e o nome não desempata) NÃO dá a etiqueta a nenhuma
# das duas — a não ser que haja tantas linhas quanto SPs naquele empate (duas
# saídas de R$ 100 para duas SPs de R$ 100: as duas foram pagas). Etiqueta
# errada com cara de certa é pior que etiqueta nenhuma.
# ---------------------------------------------------------------------------
def conciliadas_das_sps(linhas: list) -> dict:
    """`{id da SP: {data, conta, como, marcada}}` — as SPs da página que têm
    uma saída no extrato importado. `marcada`: a linha já foi marcada como
    conciliada na tela da Conciliação. Nunca levanta."""
    import datetime as dt
    from .db import consultar
    sps = []
    for l in linhas or []:
        status = str(l.get("status_pgt") or "").strip().lower()
        if status.startswith("cancel") or not l.get("valor_num"):
            continue
        datas = [d for d in (l.get("data_pagamento_d"), l.get("vencimento_d")) if d]
        if datas:
            sps.append((str(l.get("id") or ""), Decimal(str(l["valor_num"])), datas))
    if not sps or not _pronto():
        return {}
    from decimal import ROUND_DOWN, ROUND_HALF_UP
    valores = set()
    for _id, v, _d in sps:
        v = v.quantize(_CENTAVO)
        valores |= {v, (v * ACRESCIMO_BEEVALE).quantize(_CENTAVO, ROUND_HALF_UP),
                    (v * ACRESCIMO_BEEVALE).quantize(_CENTAVO, ROUND_DOWN)}
    todas = [d for _id, _v, datas in sps for d in datas]
    folga = dt.timedelta(days=JANELA_DA_SP)
    ini, fim = min(todas) - folga, max(todas) + folga
    try:
        cruas = consultar(
            "SELECT e.id, e.conta_id, e.data, e.descricao, e.valor, e.conciliado "
            "  FROM analisesps.conciliacao_extrato e "
            f" WHERE e.valor IN ({','.join(['?'] * len(valores))}) "
            "   AND e.data BETWEEN ? AND ? "
            " LIMIT 5000",
            tuple(-v for v in sorted(valores)) + (ini, fim))
        if not cruas:
            return {}
        contas = {r[0]: {"id": r[0], "nome": r[1], "numero": r[2], "ofx_acctid": r[3]}
                  for r in consultar(
                      "SELECT id, coalesce(nome,''), coalesce(numero,''), "
                      "       coalesce(ofx_acctid,'') FROM analisesps.conciliacao_conta")}
        saidas = [{"id": r[0], "conta_id": r[1], "data": r[2], "descricao": r[3],
                   "valor": Decimal(str(r[4])), "conciliado": bool(r[5])}
                  for r in cruas if r[1] in contas]
        if not saidas:
            return {}
        procurados = _procurados_das_saidas(saidas)
        valores_sp = sorted({v for lista in procurados.values() for v, _ in lista})
        candidatas = _sps_candidatas(
            valores_sp, min(l["data"] for l in saidas) - folga,
            max(l["data"] for l in saidas) + folga)
    except Exception:  # noqa: BLE001 — a lista abre sem a etiqueta
        logger.exception("Análise de SPs: não consegui cruzar as SPs com o extrato")
        return {}
    por_conta: dict = {}
    for l in saidas:
        por_conta.setdefault(l["conta_id"], []).append(l)
    # Cada linha do extrato e as SPs que ela aponta.
    apontadas = []
    for conta_id, linhas_conta in por_conta.items():
        conta = contas[conta_id]
        achadas = _casar_saidas_com_sps(conta, numeros_da_conta(conta), linhas_conta,
                                        procurados, candidatas)
        for l in linhas_conta:
            if l["id"] in achadas:
                apontadas.append((l, conta, achadas[l["id"]]))
    # O empate: as linhas que apontam o MESMO conjunto de SPs. Só vale se há
    # linhas para todas.
    empates: dict = {}
    for l, _conta, achadas in apontadas:
        empates.setdefault(frozenset(c["id"] for c in achadas), []).append(l["id"])
    da_pagina = {i for i, _v, _d in sps}
    saida = {}
    for l, conta, achadas in sorted(apontadas, key=lambda t: t[0]["data"]):
        ids = frozenset(c["id"] for c in achadas)
        if len(empates[ids]) < len(ids):
            continue
        for c in achadas:
            if c["id"] in da_pagina and c["id"] not in saida:
                saida[c["id"]] = {"data": l["data"], "conta": conta["nome"],
                                  "como": c["como"], "marcada": l["conciliado"]}
    return saida


def marcar_conciliadas_nas_linhas(linhas: list) -> None:
    """Põe `conciliada` (o dicionário de `conciliadas_das_sps`, ou None) em
    cada linha, no lugar. Uma chamada para todas as listas da tela."""
    achadas = conciliadas_das_sps(linhas)
    for l in linhas or []:
        l["conciliada"] = achadas.get(str(l.get("id") or ""))


def conciliadas_por_ids(ids) -> dict:
    """O mesmo que `conciliadas_das_sps`, partindo só dos NÚMEROS das SPs —
    para telas que não trazem valor e datas (a de Comprovantes). Uma consulta a
    mais. Nunca levanta."""
    from .db import consultar
    ids = sorted({str(i) for i in ids or [] if i})
    if not ids:
        return {}
    try:
        linhas = [dict(zip(("id", "valor_num", "data_pagamento_d", "vencimento_d",
                            "status_pgt"), r)) for r in consultar(
            "SELECT id, valor_num, data_pagamento_d, vencimento_d, status_pgt "
            "  FROM analisesps.sps "
            f" WHERE id IN ({','.join(['?'] * len(ids))})", tuple(ids))]
    except Exception:  # noqa: BLE001 — a tela abre sem a etiqueta
        logger.exception("Análise de SPs: não li as SPs para a etiqueta Conciliado")
        return {}
    return conciliadas_das_sps(linhas)


# ---------------------------------------------------------------------------
# COMPARAR COM O EXTRATO DO OMIE (18/12/2026) — as linhas do banco de um
# período, para `conciliacao_comparar.casar`. Uma consulta só.
# ---------------------------------------------------------------------------
def linhas_para_comparar(conta_id: int, de, ate) -> dict:
    """`{"linhas": [...], "ultima_data": date|None}` — as linhas do banco
    entre `de` e `ate` (quem chama já alarga a janela), e até que dia esta
    conta tem extrato importado."""
    if not _pronto():
        return {"linhas": [], "ultima_data": None}
    from .db import consultar, consultar_um
    linhas = consultar(
        "SELECT id, data, descricao, coalesce(documento,''), valor, conciliado "
        "  FROM analisesps.conciliacao_extrato "
        " WHERE conta_id = ? AND data BETWEEN ? AND ? "
        " ORDER BY data, id", (int(conta_id), de, ate))
    ultima = consultar_um(
        "SELECT max(data) FROM analisesps.conciliacao_extrato WHERE conta_id = ?",
        (int(conta_id),))
    nomes = ["id", "data", "descricao", "documento", "valor", "conciliado"]
    saida = []
    for linha in linhas:
        d = dict(zip(nomes, linha))
        d["valor"] = Decimal(str(d["valor"])).quantize(_CENTAVO)
        saida.append(d)
    return {"linhas": saida, "ultima_data": (ultima or (None,))[0]}
