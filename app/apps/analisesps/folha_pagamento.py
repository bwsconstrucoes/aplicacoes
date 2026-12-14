# -*- coding: utf-8 -*-
"""
GERAR O PAGAMENTO DA FOLHA: do que está guardado até o arquivo no Drive.

Este módulo é a ORQUESTRAÇÃO — ele lê do banco, chama a conta, sobe no Drive e
registra no log. A conta em si não está aqui:

    folha_apropriacao.py           a conta pura (de quem é o dinheiro)
    folha_apropriacao_guardada.py  o que ele ajustou e o que já foi pago
    folha_geracao.py               o layout dos arquivos e a divisão em lotes
    ESTE                           junta tudo e devolve os links

⚠️ SÓ SE GERA PAGAMENTO DE APROPRIAÇÃO FECHADA. Não é burocracia: o arquivo vai
para o portal e o dinheiro sai. Se o arquivo pudesse sair de um cálculo em memória,
recarregar o ponto depois mudaria a explicação de um dinheiro que já saiu — e o
rateio do mês seguinte, que ele decide olhando o total por obra, sairia sobre
número que não foi o pago.

⚠️ O QUE ELE DECIDIU SOBRE OS ARQUIVOS (27/09/2026):

  - **tudo no Drive**, sem Dropbox: *"pode ser tudo Drive, sem problema nenhum"*;
  - **link público, e está decidido**: *"questão de ser público, link, não tem
    problema, pode seguir como está (…) e o que é que alguém vai fazer com isso?
    Pagar o funcionário?"* — o risco está escrito em `docs/FOLHA_DE_PAGAMENTO.md`
    §8 e a decisão é dele;
  - **no mínimo DOIS arquivos**: o de pagamento e o de análise;
  - **o card recebe o link do arquivo**, e o log fica aqui na aplicação.
"""
from __future__ import annotations

import logging
from decimal import Decimal

from . import folha_apropriacao_guardada as guardada
from . import folha_geracao as geracao
from . import formatos

logger = logging.getLogger("analisesps.folha")

CENTAVO = Decimal("0.01")

# A etiqueta do arquivo de conferência no log. Não é destino de pagamento — é o
# segundo arquivo, o que gente lê.
ANALISE = "analise"
# O relatório em PDF de cada conta, gerado junto com o arquivo de pagamento. O
# dono, 03/10/2026: *"quando a gente gera esse arquivo, ele tem o arquivo
# relatório, o PDF também, gerar associado (…) se eu quiser baixar o relatório,
# eu quero poder baixar por aqui"*. Fica no log como um arquivo da rodada, com a
# conta, mas NÃO é arquivo de pagamento: não entra em total nem vira SP.
RELATORIO = "relatorio"
# A planilha de cadastro dos colaboradores de cada conta, gerada junto (07/10/2026).
CADASTRO = "cadastro"
MIME_PDF = "application/pdf"


class ErroDoPagamento(RuntimeError):
    """Não deu para gerar. A frase vai inteira para a tela."""


def _pronto() -> bool:
    """A migração 035 já rodou?"""
    from .db import consultar_um
    try:
        consultar_um("SELECT 1 FROM analisesps.folha_arquivo_gerado LIMIT 1")
        return True
    except Exception:  # noqa: BLE001 — tabela que ainda não existe é normal
        return False


# ---------------------------------------------------------------------------
# DE QUAL CONTA SAI O DINHEIRO DE CADA OBRA
# ---------------------------------------------------------------------------
def _primeira_conta(texto) -> str:
    """A conta até a PRIMEIRA VÍRGULA.

    ⚠️ REGRA DA PLANILHA, não minha: a coluna `AE` das abas Quinzena e Fim de Mês
    faz `REGEXEXTRACT(...;"^[^,]+")`. Lido em 27/09/2026 e anotado em
    `docs/FOLHA_DE_PAGAMENTO.md` §7.10.5 com a explicação: **uma obra pode ter mais
    de uma conta, e vale a primeira**.

    Sem isto, uma obra com duas contas cadastradas viraria um nome de conta
    inexistente ("7011-4, 22069-8"), e o arquivo sairia endereçado a lugar nenhum."""
    return str(texto or "").split(",")[0].strip()


def conta_por_obra() -> dict:
    """`{obra: conta de pagamento}` — pelo NOME e também pelo CÓDIGO.

    ⚠️ A CONTA VEM DA OBRA, e não da pessoa: é a obra que define de onde o dinheiro
    sai. O caminho é obra → código → conta, e as duas pontas já existem no banco: o
    nome e o código em `referencias_rateio`, a conta em `contas_diarios` (a aba
    "C. Diários" da planilha de apoio).

    ⚠️ INDEXADO PELAS DUAS PONTAS, e isto é conserto de 29/09/2026. A apropriação da
    folha identifica a obra pelo que o PONTO escreve na marcação, que pode ser o
    código; este dicionário era só por nome. Quem procurasse por código não achava
    conta nenhuma, e TODA linha da folha viraria a crítica "obra sem conta" — um
    arquivo inteiro barrado por um de/para que existia e não era consultado.

    ⚠️ OBRA SEM CONTA NÃO DESAPARECE DAQUI: entra com conta vazia, e o gerador
    transforma isso numa crítica que diz onde consertar. Omitir a obra faria o
    recado virar "obra não existe", que é o problema errado.

    ⚠️ E NUNCA UM PADRÃO SILENCIOSO. A planilha da aba CTPS resolve a conta por
    expressão sobre o nome da obra e cai numa conta padrão quando nada casa
    (§7.14.4) — obra nova paga pela conta errada sem avisar. Aqui é tabela, e o que
    falta é crítica."""
    # ⚠️ O CAMINHO ESTAVA ERRADO ATÉ 30/09/2026, E ERA DINHEIRO SEM CONTA. O dono:
    # *"tem várias obras que está dizendo que não tem conta. Mas é impossível. Lá
    # na planilha C. Diários tem essas contas."* Tinha.
    #
    # As duas tabelas vêm da MESMA aba ("C. Diários": Código Primário | Conta de
    # Pagamento | Projeto | Código Omie):
    #   - `contas_diarios`:     codigo = CÓDIGO PRIMÁRIO  → conta;
    #   - `referencias_rateio`: nome   = CÓDIGO PRIMÁRIO, codigo = CÓDIGO OMIE.
    # E eu procurava a conta pelo CÓDIGO OMIE — um número que não existe em
    # `contas_diarios`. Só achava por coincidência. Agora a conta é achada pelo
    # código da obra (direto), e a ponte pelo código do OMIE continua valendo
    # para quem o usar.
    from .db import consultar

    def _chave(texto) -> str:
        return " ".join(str(texto or "").split()).upper()

    contas = {}
    try:
        for codigo, conta in consultar(
                "SELECT codigo, coalesce(conta_pagamento, '') "
                "  FROM analisesps.contas_diarios"):
            if _chave(codigo):
                contas[_chave(codigo)] = _primeira_conta(conta)
    except Exception:  # noqa: BLE001 — tabela pode não existir em base nova
        logger.exception("Folha: não consegui ler as contas das obras")
        return {}

    # A própria linha da C. Diários: a obra, pelo código dela, e a conta.
    saida = dict(contas)
    try:
        for nome, codigo in consultar(
                "SELECT nome, coalesce(codigo, '') "
                "  FROM analisesps.referencias_rateio WHERE tipo = 'obra'"):
            nome, codigo = _chave(nome), _chave(codigo)
            conta = contas.get(nome) or contas.get(codigo, "")
            if nome and not saida.get(nome):
                saida[nome] = conta
            # O CÓDIGO (do OMIE) TAMBÉM É CHAVE — só quando não colide com o nome
            # de outra obra, que seria ambiguidade sobre dinheiro.
            if codigo and codigo not in saida:
                saida[codigo] = conta
    except Exception:  # noqa: BLE001
        logger.exception("Folha: não consegui ler as obras")
    return saida


# ---------------------------------------------------------------------------
# AS LINHAS A PAGAR, DO QUE JÁ ESTÁ FECHADO
# ---------------------------------------------------------------------------
def linhas_para_pagar(ano: int, mes: int, tipo: str, verbas) -> list:
    """As linhas de pagamento das verbas pedidas, do fechamento guardado.

    Devolve `[{cpf, nome, obra, conta, verba, valor}]` — exatamente o que
    `folha_geracao.montar_lotes` espera."""
    from .db import consultar

    pedidas = [str(v or "").strip().lower() for v in (verbas or []) if v]
    if not pedidas:
        raise ErroDoPagamento("selecione ao menos uma verba para pagamento.")

    contas = conta_por_obra()
    linhas = []
    faltando = []
    for verba in pedidas:
        fechamento = guardada.fechamento(ano, mes, tipo, verba)
        if not fechamento:
            faltando.append(verba)
            continue
        for cpf, nome, obra, dias, valor, origem in consultar(
                "SELECT cpf, nome, obra, dias, valor, coalesce(origem, '') "
                "  FROM analisesps.apropriacao_linha "
                " WHERE apropriacao_id = ? ORDER BY nome", (fechamento["id"],)):
            obra = str(obra or "").strip().upper()
            linhas.append({"cpf": cpf, "nome": nome, "obra": obra,
                           "conta": contas.get(obra, ""), "verba": verba,
                           "dias": int(dias or 0), "origem": origem,
                           "valor": Decimal(str(valor or 0)).quantize(CENTAVO)})
    if faltando:
        # ⚠️ RECUSA EM VEZ DE GERAR PELA METADE. Um arquivo faltando uma verba sai
        # com cara de completo, e a pessoa recebe a menos sem nada avisando.
        quais = ", ".join(geracao.rotulo_da_verba(v) for v in faltando)
        raise ErroDoPagamento(
            f"{quais} sem apropriação fechada em {int(mes):02d}/{int(ano)}. "
            "Feche a apropriação da verba antes de gerar o pagamento.")
    return linhas


def preparar(ano: int, mes: int, tipo: str, verbas, destino: str,
             juntar_verbas: bool = False, destinos: dict | None = None,
             linhas=None) -> dict:
    """O que vai sair, ANTES de sair. Nada é gravado nem sobe para o Drive.

    É o passo que ele pediu: *"mostrar, antes de gerar, quantos arquivos vão sair e
    com que total cada um"*. `linhas`: já prontas (a DC, que não tem fechamento
    de competência); sem elas, vêm do fechamento guardado."""
    if linhas is None:
        linhas = linhas_para_pagar(ano, mes, tipo, verbas)
    lotes = (geracao.montar_lotes_por_conta(linhas, destinos, destino, juntar_verbas)
             if destinos else geracao.montar_lotes(linhas, destino, juntar_verbas))
    resumo = geracao.resumo_dos_lotes(lotes)
    return {
        "ano": int(ano), "mes": int(mes), "tipo": tipo,
        "competencia": f"{int(mes):02d}/{int(ano)}",
        "destino": destino, "juntar_verbas": bool(juntar_verbas),
        "verbas": [str(v).lower() for v in (verbas or [])],
        "lotes": lotes, "resumo": resumo, "linhas": linhas,
        # No SomaPay não existe juntar, e a tela diz por quê em vez de oferecer.
        "pode_juntar": destino == geracao.BEEVALE,
        "motivo_nao_junta": (
            "" if destino == geracao.BEEVALE else
            "o SomaPay não aceita o mesmo CPF duas vezes no arquivo; cada "
            "verba é gerada em arquivo próprio."),
    }


# ---------------------------------------------------------------------------
# A PRÉVIA: o arquivo como sairia HOJE, sem fechar nada
#
# Pedido dele em 01/10/2026: *"se eu quiser gerar um arquivo de pagamento sem
# fechar, como fazer? até pra saber como tá saindo"*.
#
# ⚠️ A PRÉVIA NÃO É O PAGAMENTO, e tudo nela diz isso:
#   - sai da conta de AGORA (a folha aberta, com as marcações da tela), não de
#     um fechamento — recarregar o ponto muda a prévia, e é para mudar;
#   - não sobe para o Drive, não entra no log, não libera nada;
#   - cada arquivo leva "PREVIA - NAO SUBIR" no nome. O conteúdo é IGUAL ao do
#     arquivo de verdade (é esse o ponto: ver como sai), então o nome é a única
#     coisa que impede alguém de subir a prévia no portal. Está dito ao dono.
# ---------------------------------------------------------------------------
PREFIXO_DA_PREVIA = "PREVIA - NAO SUBIR - "


def linhas_da_previa(folha_id: int) -> tuple:
    """As linhas de pagamento da folha aberta, sem fechamento. Devolve
    `(folha, apropriado, linhas)`; `linhas` no formato de `linhas_para_pagar`.

    Usa a MESMA regra do fechamento (`guardada.linhas_do_apropriado`): quem está
    fora não entra, e cada obra da pessoa vira uma linha com a conta da obra."""
    from . import folha_arquivo
    from . import folha_gestao

    folha = folha_arquivo.abrir(folha_id)
    if folha is None:
        raise ErroDoPagamento("folha não encontrada.")
    apropriado = folha_gestao.apropriar_a_folha(folha)["apropriado"]
    contas = conta_por_obra()
    linhas = []
    for cpf, nome, obra, dias, valor, origem in guardada.linhas_do_apropriado(
            apropriado):
        linhas.append({"cpf": cpf, "nome": nome, "obra": obra,
                       "conta": contas.get(obra, ""),
                       "verba": guardada.VERBA_FOLHA, "dias": dias,
                       "origem": origem,
                       "valor": Decimal(str(valor or 0)).quantize(CENTAVO)})
    return folha, apropriado, linhas


def previa(folha_id: int, destino: str) -> dict:
    """Os lotes que sairiam hoje desta folha. Nada é gravado nem sobe."""
    folha, apropriado, linhas = linhas_da_previa(folha_id)
    lotes = geracao.montar_lotes(linhas, destino)
    return {"folha": folha, "apropriado": apropriado, "lotes": lotes,
            "linhas": linhas, "resumo": geracao.resumo_dos_lotes(lotes)}


def previa_zip(folha_id: int, destino: str) -> tuple:
    """A prévia num .zip só: um arquivo por conta, a análise e um LEIA-ME com
    os avisos. Devolve `(bytes, nome_do_zip)`.

    ⚠️ GERA MESMO COM AVISO — ao contrário do `gerar`. A prévia existe justamente
    para ver o que está errado antes de fechar; recusar por aviso tiraria dela o
    seu único uso. Os avisos vão no LEIA-ME, por arquivo."""
    feito = previa(folha_id, destino)
    folha = feito["folha"]
    if not feito["lotes"]:
        raise ErroDoPagamento(
            "nenhum colaborador a pagar nesta folha — verifique se os "
            "colaboradores estão marcados e se os valores são diferentes de zero.")
    return _zip_da_previa(f"Folha {folha.get('competencia') or ''}", folha["ano"],
                          folha["mes"], folha["tipo"], guardada.VERBA_FOLHA,
                          feito["lotes"], feito["resumo"], feito["linhas"], destino)


def previa_direta_zip(origem: str, dados: dict, destino: str,
                      destinos: dict | None = None) -> tuple:
    """A prévia das diárias e dos auxílios, da situação de AGORA — sem fechar,
    sem subir, sem registro. Pedido do dono em 02/10/2026, para os diaristas:
    *"eu queria o botão também de gerar a prévia (…) antes de gerar os arquivos
    definitivos"*, como na folha da contabilidade."""
    pedido = resumo_direto(origem, dados, destino, destinos)
    if origem == "viasp":
        return _zip_da_previa_via_sp(pedido)
    return _zip_da_previa(pedido["rotulo"], pedido["ano"], pedido["mes"],
                          pedido["tipo"], pedido["verba"], pedido["lotes"],
                          pedido["resumo"], pedido["linhas"], destino)


def _zip_da_previa_via_sp(pedido: dict) -> tuple:
    """A prévia do pagamento via SP: a relação de cada conta e a análise."""
    import io
    import zipfile
    from . import gratificados as gm
    memoria = io.BytesIO()
    ano, mes, tipo = pedido["ano"], pedido["mes"], pedido["tipo"]
    leia = ["PRÉVIA DO PAGAMENTO VIA SP — NADA FOI GRAVADO NEM LANÇADO", "",
            f"{pedido['rotulo']}.", "Cada pessoa vira uma SP no Pipefy, lançada depois "
            "em Arquivos gerados.", ""]
    with zipfile.ZipFile(memoria, "w", zipfile.ZIP_DEFLATED) as pacote:
        for lote in pedido["lotes"]:
            nome = PREFIXO_DA_PREVIA + geracao.nome_do_arquivo(lote, ano, mes, tipo)
            pacote.writestr(nome, gm.relacao_xlsx(lote["pessoas"]))
            leia.append(f"- {nome}: {lote['quantos']} pessoa(s), R$ {_br(lote['total'])}")
        nome_analise = PREFIXO_DA_PREVIA + geracao.nome_do_arquivo(
            {"destino": ANALISE, "conta": "", "verbas": [pedido["verba"]]}, ano, mes, tipo)
        pacote.writestr(nome_analise, geracao.analise_xlsx(
            pedido["lotes"], ano=ano, mes=mes, tipo=tipo, detalhe=pedido["linhas"]))
        pacote.writestr("LEIA-ME.txt", "\n".join(leia))
    return memoria.getvalue(), PREFIXO_DA_PREVIA + f"Via SP {int(mes):02d}-{int(ano)}.zip"


def _zip_da_previa(rotulo: str, ano, mes, tipo, verba, lotes, resumo, linhas,
                   destino) -> tuple:
    import io
    import zipfile

    memoria = io.BytesIO()
    leia = [
        "PRÉVIA DO ARQUIVO DE PAGAMENTO — NÃO ENVIAR AO PORTAL",
        "",
        f"{rotulo}, gerada com os valores atuais (sem fechamento).",
        "Não enviada ao Drive e não incluída no registro de arquivos gerados.",
        "Alterações no ponto, no cadastro ou nas marcações alteram a prévia.",
        "",
        f"Arquivos: {resumo['arquivos']}   Pessoas: {resumo['pessoas']}   "
        f"Total: R$ {_br(resumo['total'])}",
        "",
    ]
    with zipfile.ZipFile(memoria, "w", zipfile.ZIP_DEFLATED) as pacote:
        for lote in lotes:
            nome = PREFIXO_DA_PREVIA + geracao.nome_do_arquivo(lote, ano, mes, tipo)
            pacote.writestr(nome, geracao.arquivo_do_lote(lote))
            leia.append(f"- {nome}: {lote['quantos']} pessoa(s), "
                        f"R$ {_br(lote['total'])}")
            for critica in lote.get("criticas") or []:
                leia.append(f"    AVISO: {critica}")
        nome_analise = PREFIXO_DA_PREVIA + geracao.nome_do_arquivo(
            {"destino": ANALISE, "conta": "", "verbas": [verba]}, ano, mes, tipo)
        pacote.writestr(nome_analise,
                        geracao.analise_xlsx(lotes, ano=ano, mes=mes, tipo=tipo,
                                             detalhe=linhas))
        if not resumo["pode_gerar"]:
            leia += ["", "Com estes avisos, o arquivo definitivo NÃO é gerado sem "
                         "a opção \"gerar com aviso\" marcada."]
        pacote.writestr("LEIA-ME.txt", "\r\n".join(leia).encode("utf-8-sig"))

    usados = sorted({l.get("destino") or destino for l in lotes})
    rotulo_destino = " + ".join(geracao.ROTULO_DO_DESTINO.get(d, d) for d in usados)
    nome_zip = f"PREVIA - {rotulo_destino} - {int(mes):02d}-{int(ano)}.zip"
    logger.info("Folha: prévia do pagamento de %02d/%d (%s, %s) baixada — %d "
                "arquivo(s).", int(mes), int(ano), verba, destino, len(lotes))
    return memoria.getvalue(), nome_zip


def divisao(linhas: list) -> dict:
    """A divisão por obra e por conta das linhas a pagar — a mesma janela da
    folha da contabilidade, para as diárias e os auxílios (dono, 02/10/2026:
    *"o botão daquela divisão por obra e conta (…) para eu visualizar e
    entender como está a situação antes de gerar os arquivos definitivos"*)."""
    validas = [l for l in linhas or [] if Decimal(str(l.get("valor") or 0)) > 0]
    total = sum((Decimal(str(l["valor"])) for l in validas), Decimal("0.00"))
    por_obra: dict = {}
    por_conta: dict = {}
    for l in validas:
        obra = l.get("obra") or "(SEM OBRA)"
        o = por_obra.setdefault(obra, {"obra": obra, "cpfs": set(),
                                       "valor": Decimal("0.00")})
        o["cpfs"].add(l.get("cpf"))
        o["valor"] += Decimal(str(l["valor"]))
        conta = l.get("conta") or ""
        c = por_conta.setdefault(conta, {"conta": conta, "obras": set(),
                                         "cpfs": set(), "valor": Decimal("0.00"),
                                         "sem_conta": not conta})
        c["obras"].add(obra)
        c["cpfs"].add(l.get("cpf"))
        c["valor"] += Decimal(str(l["valor"]))

    def pct(v):
        return (f"{(v * 100 / total):.1f}".replace(".", ",") if total else "0")

    return {
        "total": total,
        "por_obra": [{"obra": o["obra"], "pessoas": len(o["cpfs"]),
                      "valor": o["valor"], "percentual": pct(o["valor"])}
                     for o in sorted(por_obra.values(), key=lambda x: -x["valor"])],
        "por_conta": [{"conta": c["conta"], "obras": sorted(c["obras"]),
                       "pessoas": len(c["cpfs"]), "valor": c["valor"],
                       "sem_conta": c["sem_conta"]}
                      for c in sorted(por_conta.values(), key=lambda x: -x["valor"])],
        "obras_sem_conta": sorted({l.get("obra") or "(SEM OBRA)" for l in validas
                                   if not l.get("conta")}),
    }


def _br(valor) -> str:
    """1234.5 → '1.234,50', para o LEIA-ME."""
    texto = f"{Decimal(str(valor or 0)).quantize(CENTAVO):,.2f}"
    return texto.replace(",", "X").replace(".", ",").replace("X", ".")


# ---------------------------------------------------------------------------
# GERAR DE VERDADE: sobe no Drive e registra no log
# ---------------------------------------------------------------------------
def gerar(ano: int, mes: int, tipo: str, verbas, destino: str,
          juntar_verbas: bool = False, quem: str = "",
          forcar: bool = False, destinos: dict | None = None,
          relatorio=None, linhas=None, cadastro: bool = False) -> dict:
    """Gera os arquivos, sobe no Drive e registra. Devolve os links.

    ⚠️ SÃO SEMPRE AO MENOS DOIS ARQUIVOS: o de pagamento (um por conta) e o de
    análise. Ele foi explícito: *"tem que ter no mínimo o do arquivo de pagamento e
    um de análise da folha"*.

    `forcar` gera mesmo com crítica. Existe porque há crítica que ele conhece e
    aceita (obra sem conta numa linha de valor pequeno, por exemplo), e travar sem
    saída faria a folha parar por um detalhe. Mas o padrão é NÃO gerar: o aviso
    existe justamente porque o arquivo sairia errado."""
    from . import drive
    from .beevale import pasta_do_drive

    if not _pronto():
        raise ErroDoPagamento(
            'tabela do log não encontrada no banco. Clique em "Aplicar atualizações do '
            'banco" em Configurações e repita a operação.')

    plano = preparar(ano, mes, tipo, verbas, destino, juntar_verbas, destinos, linhas)
    lotes = plano["lotes"]
    if not lotes:
        raise ErroDoPagamento(
            "nenhum valor a pagar com estas verbas nesta competência.")
    if not plano["resumo"]["pode_gerar"] and not forcar:
        quantos = len(plano["resumo"]["com_critica"])
        raise ErroDoPagamento(
            f"{quantos} arquivo(s) com aviso não foram gerados. Consulte a lista na tela: "
            "cada aviso indica a correção necessária. Para gerar mesmo assim, "
            "marque a opção \"gerar com aviso\".")

    # ⚠️ CONFERE A PASTA ANTES DE MONTAR NADA. Sem isso, o erro só apareceria na
    # subida do primeiro arquivo — depois de gerar tudo — e viraria um 500 em vez de
    # um recado dizendo onde configurar.
    pasta, _ = pasta_do_drive()
    if not pasta:
        raise ErroDoPagamento(
            "pasta do Drive não configurada. Em Configurações, informe o "
            "identificador da pasta de destino dos arquivos.")
    gerados = []
    for lote in lotes:
        nome = geracao.nome_do_arquivo(lote, ano, mes, tipo)
        conteudo = geracao.arquivo_do_lote(lote)
        subido = drive.subir_arquivo(conteudo, nome, pasta)
        gerados.append(_registrar(
            ano, mes, tipo, lote["destino"],
            "+".join(lote.get("verbas") or []), lote.get("conta", ""),
            nome, lote.get("quantos", 0), lote.get("total") or 0,
            subido, "; ".join(lote.get("criticas") or []), quem))

    # O RELATÓRIO EM PDF DE CADA CONTA (03/10/2026), antes da análise — a
    # análise fecha a rodada. `relatorio(conta)` devolve (bytes, nome). Uma falha
    # aqui NÃO desfaz o pagamento: fica no log e no aviso da rodada.
    if relatorio:
        contas_dos_lotes = list(dict.fromkeys(l.get("conta", "") for l in lotes))
        for conta in contas_dos_lotes:
            dos_lotes = [l for l in lotes if l.get("conta", "") == conta]
            try:
                conteudo_pdf, nome_pdf = relatorio(conta)
                subido_pdf = drive.subir_arquivo(conteudo_pdf, nome_pdf, pasta,
                                                 mime=MIME_PDF)
                gerados.append(_registrar(
                    ano, mes, tipo, RELATORIO,
                    "+".join(dict.fromkeys(v for l in dos_lotes
                                           for v in (l.get("verbas") or []))),
                    conta, nome_pdf, sum(l.get("quantos", 0) for l in dos_lotes),
                    sum((l.get("total") or 0) for l in dos_lotes), subido_pdf, "",
                    quem))
            except Exception:  # noqa: BLE001 — o pagamento já está no Drive
                logger.exception("Folha: não consegui gerar o relatório da conta %s",
                                 conta or "(sem conta)")

    # A PLANILHA DE CADASTRO DE CADA CONTA (07/10/2026). O dono: *"precisa que
    # seja gerado ainda o arquivo de cadastro dos colaboradores e enviado ao card
    # também o link, caso precise alguém ser cadastrado."* A do destino da conta
    # (BeeVale ou SomaPay), com quem está no arquivo dela. Falha aqui não desfaz
    # o pagamento: fica no log.
    from . import cadastro_planilha
    for conta in (dict.fromkeys(l.get("conta", "") for l in lotes) if cadastro else ()):
        dos_lotes = [l for l in lotes if l.get("conta", "") == conta]
        nomes = {i["cpf"]: i["nome"] for l in dos_lotes for i in l.get("linhas") or []
                 if i.get("cpf")}
        try:
            conteudo_cad, nome_cad, avisos_cad = cadastro_planilha.gerar(
                dos_lotes[0]["destino"], list(nomes), nomes)
            nome_cad = nome_cad.replace("Cadastro ", f"Cadastro conta {conta or 'sem conta'} ", 1)
            subido_cad = drive.subir_arquivo(conteudo_cad, nome_cad, pasta)
            gerados.append(_registrar(
                ano, mes, tipo, CADASTRO,
                "+".join(dict.fromkeys(v for l in dos_lotes
                                       for v in (l.get("verbas") or []))),
                conta, nome_cad, len(nomes), 0, subido_cad,
                "; ".join(avisos_cad)[:900], quem))
        except Exception:  # noqa: BLE001 — o pagamento já está no Drive
            logger.exception("Folha: não consegui gerar o cadastro da conta %s",
                             conta or "(sem conta)")

    # O ARQUIVO DE ANÁLISE, sempre, e por último: se algo falhar antes, ninguém
    # fica com um relatório de um pagamento que não foi gerado.
    analise = geracao.analise_xlsx(lotes, ano=ano, mes=mes, tipo=tipo,
                                   detalhe=plano["linhas"])
    nome_analise = geracao.nome_do_arquivo(
        {"destino": ANALISE, "conta": "", "verbas": plano["verbas"]},
        ano, mes, tipo)
    subido = drive.subir_arquivo(analise, nome_analise, pasta)
    gerados.append(_registrar(
        ano, mes, tipo, ANALISE, "+".join(plano["verbas"]), "", nome_analise,
        plano["resumo"]["pessoas"], plano["resumo"]["total"], subido, "", quem))

    logger.info(
        "Folha: %d arquivo(s) de pagamento gerados para %02d/%d (%s, %s) por %s.",
        len(gerados), int(mes), int(ano), tipo, destino, quem or "(sem nome)")
    return {"ok": True, "arquivos": gerados, "resumo": plano["resumo"],
            "competencia": plano["competencia"]}


def _registrar(ano, mes, tipo, destino, verbas, conta, nome, pessoas, total,
               subido, avisos, quem) -> dict:
    """Uma linha no log, com o link que ele baixa por aqui."""
    from .db import conexao
    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO analisesps.folha_arquivo_gerado "
            "  (ano, mes, tipo, destino, verbas, conta, nome_arquivo, pessoas, "
            "   total, drive_id, link, avisos, criado_por) "
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING id, criado_em",
            (int(ano), int(mes), str(tipo or ""), str(destino or ""),
             str(verbas or ""), str(conta or ""), str(nome or "")[:300],
             int(pessoas or 0), Decimal(str(total or 0)).quantize(CENTAVO),
             str((subido or {}).get("id") or ""),
             str((subido or {}).get("link") or ""), str(avisos or "")[:1000],
             str(quem or "")[:120]))
        linha = cur.fetchone()
        cur.close()
        conn.commit()
    return {"id": linha[0], "criado_em": linha[1], "nome": nome,
            "destino": destino, "conta": conta, "verbas": verbas,
            "pessoas": int(pessoas or 0),
            "total": Decimal(str(total or 0)).quantize(CENTAVO),
            "link": str((subido or {}).get("link") or ""),
            "avisos": avisos}


def registrar_card(arquivo_id: int, card: str, link_card: str = "") -> bool:
    """Amarra o card do Pipefy ao arquivo já gerado.

    Passo separado de propósito (decidido em 26/09/2026): criar card é opcional, e
    um erro no Pipefy não pode desfazer um arquivo que já está no Drive."""
    from .db import conexao
    if not _pronto():
        return False
    with conexao() as conn:
        cur = conn.execute(
            "UPDATE analisesps.folha_arquivo_gerado "
            "   SET card_pipefy = ?, link_card = ? WHERE id = ?",
            (str(card or "")[:4000], str(link_card or "")[:400], int(arquivo_id)))
        mudou = cur.rowcount or 0
        cur.close()
        conn.commit()
    return mudou > 0


def log(teto: int = 100, ano: int = 0, mes: int = 0) -> list:
    """O log dos arquivos gerados, do mais novo para o mais antigo.

    É o que ele pediu: *"que tenha também o log na aplicação (…) com as informações
    e o link que a gente quer baixar por lá."*"""
    from .db import consultar
    if not _pronto():
        return []
    onde, params = "", []
    if ano and mes:
        onde = " WHERE ano = ? AND mes = ?"
        params = [int(ano), int(mes)]
    linhas = consultar(
        "SELECT id, ano, mes, tipo, destino, verbas, conta, nome_arquivo, "
        "       pessoas, total, link, card_pipefy, link_card, avisos, "
        "       criado_em, criado_por, drive_id "
        "  FROM analisesps.folha_arquivo_gerado" + onde +
        " ORDER BY criado_em DESC, id DESC LIMIT ?", tuple(params + [int(teto)]))
    return [{
        "id": l[0], "ano": l[1], "mes": l[2], "tipo": l[3], "destino": l[4],
        "rotulo_destino": geracao.ROTULO_DO_DESTINO.get(l[4], l[4].capitalize()),
        "verbas": l[5], "rotulo_verbas": " + ".join(
            geracao.rotulo_da_verba(v) for v in (l[5] or "").split("+") if v),
        "conta": l[6], "nome": l[7], "pessoas": int(l[8] or 0),
        "total": Decimal(str(l[9] or 0)).quantize(CENTAVO), "link": l[10],
        "card_pipefy": l[11], "link_card": l[12], "avisos": l[13],
        "criado_em": l[14], "criado_por": l[15], "drive_id": l[16] or "",
        "competencia": f"{int(l[2] or 0):02d}/{int(l[1] or 0)}",
    } for l in linhas]


def panorama_do_log() -> dict:
    """Uma linha de resumo para o alto da tela."""
    from .db import consultar_um
    if not _pronto():
        return {"pronto": False, "arquivos": 0, "ultimo": None}
    linha = consultar_um(
        "SELECT COUNT(*), MAX(criado_em) FROM analisesps.folha_arquivo_gerado")
    return {"pronto": True, "arquivos": int((linha or [0])[0] or 0),
            "ultimo": (linha or [0, None])[1]}


# ---------------------------------------------------------------------------
# O GERENCIAL: por obra, por conta e por verba, num lugar só
# ---------------------------------------------------------------------------
# > *"Tem que ter informação gerencial, né, tipo dashboard, para poder estar vendo
# >  qual é o total por obra, porque isso já ajuda nessa questão do rateio. (…)
# >  conseguir em um ambiente visualizar tudo, saber como é que está a distribuição
# >  por obra, por conta."*
#
# ⚠️ ISTO NÃO É ENFEITE: É ENTRADA DO TRABALHO DELE. Ele disse por quê — é olhando o
# total por obra que decide o rateio do mês ("as obras que estão em evidência").
#
# ⚠️ E SAI DO CONGELADO, não de um recálculo. O rateio do mês seguinte se decide
# sobre o que FOI PAGO, não sobre o que a conta diria hoje: recarregar o ponto de
# setembro, em outubro, mudaria o número embaixo de uma decisão já tomada.
# ---------------------------------------------------------------------------
def gerencial(ano: int, mes: int) -> dict:
    """Os totais da competência: por verba, por obra e por conta.

    Junta TODOS os pagamentos fechados do mês (quinzena e fim de mês, todas as
    verbas), porque a pergunta dele é do mês, não do pagamento."""
    from .db import consultar

    if not guardada._pronto():
        return {"pronto": False, "verbas": [], "obras": [], "contas": [],
                "total": Decimal("0.00"), "fechamentos": []}

    fechados = [f for f in guardada.fechamentos(teto=200)
                if f["ano"] == int(ano) and f["mes"] == int(mes)]
    if not fechados:
        return {"pronto": True, "verbas": [], "obras": [], "contas": [],
                "total": Decimal("0.00"), "fechamentos": []}

    contas = conta_por_obra()
    por_verba: dict = {}
    por_obra: dict = {}
    por_conta: dict = {}
    total = Decimal("0.00")

    for fechamento in fechados:
        guardado = guardada.fechamento(ano, mes, fechamento["tipo"],
                                       fechamento["verba"])
        if not guardado:
            continue
        verba = fechamento["verba"]
        for obra, pessoas, soma in consultar(
                "SELECT obra, COUNT(DISTINCT cpf), SUM(valor) "
                "  FROM analisesps.apropriacao_linha "
                " WHERE apropriacao_id = ? GROUP BY obra", (guardado["id"],)):
            valor = Decimal(str(soma or 0)).quantize(CENTAVO)
            obra = str(obra or "") or "(sem obra)"
            total += valor

            alvo = por_verba.setdefault(verba, {
                "verba": verba, "rotulo": geracao.rotulo_da_verba(verba),
                "total": Decimal("0.00"), "pessoas": 0})
            alvo["total"] += valor
            alvo["pessoas"] += int(pessoas or 0)

            alvo = por_obra.setdefault(obra, {"obra": obra,
                                              "total": Decimal("0.00"),
                                              "verbas": set()})
            alvo["total"] += valor
            alvo["verbas"].add(verba)

            # ⚠️ A CONTA VEM DA OBRA. Obra sem conta cai em "(sem conta)" e fica
            # visível: é ela que trava a geração do arquivo depois, e esconder aqui
            # faria a surpresa aparecer só na hora de pagar.
            chave = contas.get(obra) or "(sem conta)"
            alvo = por_conta.setdefault(chave, {"conta": chave,
                                                "total": Decimal("0.00"),
                                                "obras": set()})
            alvo["total"] += valor
            alvo["obras"].add(obra)

    return {
        "pronto": True, "ano": int(ano), "mes": int(mes),
        "competencia": f"{int(mes):02d}/{int(ano)}",
        "total": total,
        "verbas": sorted(por_verba.values(), key=lambda v: -v["total"]),
        "obras": sorted(
            [{"obra": o["obra"], "total": o["total"],
              "verbas": sorted(geracao.rotulo_da_verba(v) for v in o["verbas"])}
             for o in por_obra.values()], key=lambda o: -o["total"]),
        "contas": sorted(
            [{"conta": c["conta"], "total": c["total"],
              "obras": len(c["obras"])} for c in por_conta.values()],
            key=lambda c: -c["total"]),
        "fechamentos": fechados,
        # O rateio pronto, em percentual — é o número que ele leva para a decisão.
        "percentuais": geracao.percentuais_por_obra(
            [{"obra": o["obra"], "total": o["total"]}
             for o in por_obra.values()]),
    }


# ---------------------------------------------------------------------------
# GERAR DE DENTRO DA FOLHA — 02/10/2026
#
# O dono: *"quando eu clico em gerar arquivos definitivos, ele ainda me leva para
# outra tela, que nessa tela eu vou selecionar a competência (…) eu já estou na
# competência certa. (…) Eu seleciono se é BeeVale, se é Soma. Gerar arquivo
# definitivo. Aí você dá um modal de resumo (…) Eu dou ok e gera. E me remete
# para a aba de arquivos gerados."*
#
# Então cada folha (contabilidade, diaristas, alimentação, transporte) gera os
# seus arquivos sem sair dela. O resumo é montado da situação ATUAL da tela, sem
# gravar nada; o "ok" refaz o fechamento com essa mesma situação e gera — os dois
# passos juntos, para o arquivo nunca sair de um fechamento antigo.
# ---------------------------------------------------------------------------
ORIGENS = ("folha", "diaria", "alimentacao", "transporte", "dc", "avulso",
           "gratificacao", "viasp", "complementar", "diaria_complementar",
           "auxilio_complementar")
# As que pagam SÓ A DIFERENÇA de um pagamento já feito: fecham a verba própria
# (`folha_complementar.fechar`) antes do arquivo.
COMPLEMENTARES = ("complementar", "diaria_complementar", "auxilio_complementar")


def _linhas_do_apropriado(apropriado: dict, verba: str) -> list:
    contas = conta_por_obra()
    return [{"cpf": cpf, "nome": nome, "obra": obra, "conta": contas.get(obra, ""),
             "verba": verba, "dias": dias, "origem": origem,
             "valor": Decimal(str(valor or 0)).quantize(CENTAVO)}
            for cpf, nome, obra, dias, valor, origem
            in guardada.linhas_do_apropriado(apropriado)]


def _pedido_direto(origem: str, dados: dict) -> dict:
    """Competência, pagamento, verba e as linhas de AGORA — sem gravar nada."""
    from . import empresa_da_folha, folha_auxilio, folha_diaristas
    if origem not in ORIGENS:
        raise ErroDoPagamento(f'origem "{origem}" não reconhecida.')
    if origem == "dc":
        # As despesas com colaboradores (aba "Data"): sem competência — o mês é
        # o da geração — e cada linha com a sua categoria e carteira.
        from . import dc
        from .horario import agora
        hoje = agora().date()
        return {"ano": hoje.year, "mes": hoje.month, "tipo": dc.TIPO, "verba": dc.VERBA,
                "empresa": str(dados.get("empresa") or ""),
                "linhas": dc.linhas_a_pagar(empresa=str(dados.get("empresa") or "")),
                "rotulo": f"Despesas com colaboradores {hoje.strftime('%d/%m/%Y')}"}
    if origem == "avulso":
        # O PAGAMENTO AVULSO (15/10/2026): a lista colada na tela, sem
        # competência — o mês é o da geração, como na DC.
        from . import pagamento_avulso as pa
        from .horario import agora
        hoje = agora().date()
        calculado = pa.calcular()
        if calculado.get("gerado"):
            raise ErroDoPagamento("esta lista já foi gerada — veja em Arquivos gerados, "
                                  "ou cole uma nova.")
        rotulo = "Pagamento avulso " + hoje.strftime("%d/%m/%Y")
        if calculado.get("descricao"):
            rotulo += f" — {calculado['descricao']}"
        return {"ano": hoje.year, "mes": hoje.month, "tipo": pa.TIPO, "verba": pa.VERBA,
                "linhas": pa.linhas_a_pagar(calculado), "rotulo": rotulo}
    if origem in ("gratificacao", "viasp"):
        # GRATIFICADOS E PAGAMENTO VIA SP (17/10/2026): o período é quinzena ou fim
        # do mês, e o que já saiu fica no lote — por pessoa.
        from . import gratificados as gm
        periodo = str(dados.get("periodo") or "")
        via = gm.GM if origem == "gratificacao" else gm.SP
        try:
            calculado = gm.calcular(int(dados.get("ano") or 0), int(dados.get("mes") or 0),
                                    periodo, via)
        except gm.ErroDosGratificados as e:
            raise ErroDoPagamento(str(e)) from e
        return {"ano": calculado["ano"], "mes": calculado["mes"], "tipo": periodo,
                "verba": calculado["verba"], "periodo": periodo, "calculado": calculado,
                "linhas": gm.linhas_a_pagar(calculado),
                "rotulo": f"{calculado['rotulo']} {calculado['competencia']} — "
                          f"{calculado['rotulo_periodo']}"}
    if origem == "complementar":
        # A FOLHA COMPLEMENTAR (10/11/2026): só a diferença entre a folha importada de
        # novo e o que já foi pago — ver `folha_complementar`.
        from . import folha_complementar as fcomp
        try:
            montado = fcomp.montar(int(dados.get("folha_id") or 0))
        except fcomp.ErroDaComplementar as e:
            raise ErroDoPagamento(str(e)) from e
        if not montado["ja_paga"]:
            raise ErroDoPagamento("esta folha ainda não foi paga — gere o arquivo da folha normal.")
        n = fcomp.numero(montado["verba"])
        return {"ano": montado["ano"], "mes": montado["mes"], "tipo": montado["tipo"],
                "verba": montado["verba"], "montado": montado,
                "linhas": fcomp.linhas_a_pagar(montado),
                "rotulo": f"Folha complementar {n} {montado['mes']:02d}/{montado['ano']}"}
    if origem == "folha":
        folha, _apropriado, linhas = linhas_da_previa(int(dados.get("folha_id") or 0))
        return {"ano": folha["ano"], "mes": folha["mes"], "tipo": folha["tipo"],
                "verba": guardada.VERBA_FOLHA, "linhas": linhas,
                "rotulo": f"Folha da contabilidade {folha.get('competencia') or ''}"}
    ano, mes = int(dados.get("ano") or 0), int(dados.get("mes") or 0)
    if origem == "diaria_complementar":
        # A COMPLEMENTAR DAS DIÁRIAS (11/11/2026; `diaristas_complementar`): só a
        # diferença de uma quinzena já paga, depois do ponto corrigido.
        from . import diaristas_complementar as dcomp, folha_complementar as fcomp
        montado = dcomp.montar(ano, mes, str(dados.get("periodo") or "quinzena"),
                               str(dados.get("empresa") or ""))
        if not montado["ja_paga"]:
            raise ErroDoPagamento("estas diárias ainda não foram pagas: gere o arquivo "
                                  "na própria tela dos Diaristas.")
        return {"ano": ano, "mes": mes, "tipo": montado["tipo"], "verba": montado["verba"],
                "periodo": montado["qual"], "empresa": montado["empresa"],
                "montado": montado, "linhas": fcomp.linhas_a_pagar(montado),
                "rotulo": f"{geracao.rotulo_da_verba(montado['verba'])} {mes:02d}/{ano} — "
                          f"{montado['rotulo_periodo']}"}
    if origem == "auxilio_complementar":
        # A COMPLEMENTAR DO AUXÍLIO (09/12/2026; `auxilio_complementar`): quem faltou
        # num mês de alimentação ou transporte já pago — ou a diferença.
        from . import auxilio_complementar as acomp, folha_complementar as fcomp
        try:
            montado = acomp.montar(str(dados.get("tipo") or ""), ano, mes,
                                   str(dados.get("empresa") or ""))
        except fcomp.ErroDaComplementar as e:
            raise ErroDoPagamento(str(e)) from e
        if not montado["ja_paga"]:
            raise ErroDoPagamento("este auxílio ainda não foi pago no mês: gere o arquivo "
                                  "na própria tela do auxílio.")
        return {"ano": ano, "mes": mes, "tipo": montado["tipo"], "verba": montado["verba"],
                "empresa": montado["empresa"], "montado": montado,
                "linhas": fcomp.linhas_a_pagar(montado),
                "rotulo": f"{geracao.rotulo_da_verba(montado['verba'])} {mes:02d}/{ano}"}
    if origem == "diaria":
        periodo = str(dados.get("periodo") or "quinzena")
        empresa = str(dados.get("empresa") or "")
        calculado = folha_diaristas.calcular(ano, mes, periodo, empresa)
        tipo = folha_diaristas.TIPO_DO_FECHAMENTO[calculado["qual"]]
        verba = empresa_da_folha.verba_da_empresa("diaria", calculado.get("empresa"))
        return {"ano": ano, "mes": mes, "tipo": tipo, "verba": verba,
                "empresa": calculado.get("empresa") or "",
                "periodo": calculado["qual"],
                "linhas": _linhas_do_apropriado(
                    folha_diaristas.apropriado(calculado), verba),
                "rotulo": f"{geracao.rotulo_da_verba(verba)} {mes:02d}/{ano} — "
                          f"{calculado['rotulo_periodo']}"}
    pagamento = str(dados.get("pagamento") or "fim_de_mes")
    if pagamento not in folha_auxilio.TIPOS_DO_FECHAMENTO:
        raise ErroDoPagamento("selecione se o auxílio sai na quinzena ou no fim de mês.")
    calculado = folha_auxilio.calcular(origem, ano, mes, str(dados.get("empresa") or ""))
    verba = empresa_da_folha.verba_da_empresa(origem, calculado.get("empresa"))
    return {"ano": ano, "mes": mes, "tipo": pagamento, "verba": verba,
            "pagamento": pagamento, "empresa": calculado.get("empresa") or "",
            "linhas": _linhas_do_apropriado(folha_auxilio.apropriado(calculado), verba),
            "rotulo": f"{geracao.rotulo_da_verba(verba)} {mes:02d}/{ano}"}


def resumo_direto(origem: str, dados: dict, destino: str,
                  destinos: dict | None = None) -> dict:
    """O que vai sair, montado da situação atual. NÃO grava nada.
    `destinos`: o destino de cada conta (`{conta: destino}`); sem ele, todas
    vão para `destino`."""
    pedido = _pedido_direto(origem, dados)
    if origem == "viasp":
        # Sem arquivo de banco: um "lote" por conta, só para o resumo e a análise.
        from . import gratificados as gm
        lotes = gm.lotes_via_sp(pedido["calculado"])
    else:
        lotes = geracao.montar_lotes_por_conta(
            [l for l in pedido["linhas"] if l["valor"] > 0], destinos or {}, destino)
    if not lotes:
        raise ErroDoPagamento("nenhum colaborador selecionado para pagamento.")
    if origem == "avulso":
        # A mesma pessoa marcada mais de uma vez (17/10/2026): aviso na janela,
        # e o arquivo só sai com "gerar com aviso".
        from . import pagamento_avulso as pa
        repetidas = pa.criticas_de_repetidos(pedido["linhas"])
        for lote in lotes:
            frases = repetidas.get(lote.get("conta", ""), [])
            if frases:
                lote["criticas"] = list(lote.get("criticas") or []) + frases
                lote["pode_gerar"] = False
    resumo = geracao.resumo_dos_lotes(lotes)
    # ⚠️ A TRAVA É O ARQUIVO GERADO (dono, 06/10/2026, ao tirar o botão "Fechar":
    # *"só serviria de fechar se fosse para criar um bloqueio, uma trava (…) a
    # trava é o arquivo que a gente gerou"*). Nada impedia gerar o mesmo
    # pagamento duas vezes; agora a janela diz que já foi gerado, e só segue com
    # "gerar mesmo assim" — o caminho limpo é excluir a geração anterior.
    # A DC e o avulso não têm "o mesmo pagamento" de novo: o que já foi gerado
    # sai da tela (lote guardado) — a trava é essa.
    # Nos gratificados e no via SP a trava é POR PESSOA: quem já saiu neste
    # período vem marcado "já gerado" e não entra de novo.
    resumo["ja_gerado"] = ([] if origem in ("dc", "avulso", "gratificacao", "viasp")
                           else ja_gerado(origem, pedido))
    if resumo["ja_gerado"]:
        resumo["pode_gerar"] = False
    return {**pedido, "destino": destino, "lotes": lotes, "resumo": resumo,
            "competencia": f"{int(pedido['mes']):02d}/{int(pedido['ano'])}"}


def ja_gerado(origem: str, pedido: dict) -> list:
    """As gerações anteriores deste mesmo pagamento (o arquivo de análise de
    cada uma), mais recente primeiro.

    O auxílio é UM por mês, saia na quinzena ou no fim do mês — qualquer dos
    dois conta. Diárias e folha têm um pagamento por período, e só o mesmo
    período conta."""
    from . import empresa_da_folha, folha_auxilio
    verba = pedido["verba"]
    um_por_mes = origem in folha_auxilio.TIPOS or origem == "auxilio_complementar"
    saida = []
    for a in log(teto=400, ano=pedido["ano"], mes=pedido["mes"]):
        if a["destino"] != ANALISE or not (um_por_mes or a["tipo"] == pedido["tipo"]):
            continue
        # Junto × por empresa (10/11/2026; `empresa_da_folha.conflita`): a mesma
        # geração, ou uma que MISTURA as duas formas no mesmo período.
        como = next((c for c in (empresa_da_folha.conflita(verba, v)
                                 for v in (a["verbas"] or "").split("+") if v) if c), "")
        if como:
            saida.append({"id": a["id"], "criado_em": a["criado_em"],
                          "criado_por": a["criado_por"], "total": a["total"],
                          "tipo": a["tipo"], "mistura": como == "mistura",
                          "verbas": a["verbas"]})
    return saida


def gerar_direto(origem: str, dados: dict, destino: str, quem: str = "",
                 forcar: bool = False, destinos: dict | None = None) -> dict:
    """Refaz o fechamento com a situação atual e gera os arquivos.

    ⚠️ OS DOIS PASSOS JUNTOS, de propósito: gerar de um fechamento antigo
    pagaria o que a tela não mostra mais. O resumo (`resumo_direto`) e o arquivo
    saem do mesmo cálculo."""
    from . import folha_auxilio, folha_diaristas, folha_gestao
    pedido = resumo_direto(origem, dados, destino, destinos)
    misturada = next((a for a in pedido["resumo"]["ja_gerado"] if a.get("mistura")), None)
    if misturada:
        # ⚠️ JUNTO × POR EMPRESA NO MESMO PERÍODO (10/11/2026): nem o "gerar mesmo
        # assim" passa — pagaria duas vezes quem já está na outra geração.
        raise ErroDoPagamento(
            "neste período já houve geração "
            + ("de todas as empresas juntas" if "." not in (misturada.get("verbas") or "")
               else "por empresa (" + ", ".join(
                   geracao.rotulo_da_verba(v) for v in (misturada.get("verbas") or "").split("+")
                   if v) + ")")
            + f", em {formatos.momento_br(misturada['criado_em'])}. Juntas e por empresa "
            "não se misturam no mesmo período: quem já está numa geração receberia de "
            "novo. Exclua a geração anterior em Arquivos gerados para trocar a forma."
            + (" Para pagar quem entrou depois (ou só a diferença), use a Complementar "
               "do auxílio." if origem in folha_auxilio.TIPOS else ""))
    if pedido["resumo"]["ja_gerado"] and not forcar:
        anterior = pedido["resumo"]["ja_gerado"][0]
        raise ErroDoPagamento(
            "este pagamento já foi gerado em "
            + formatos.momento_br(anterior["criado_em"])
            + (f" por {anterior['criado_por']}" if anterior["criado_por"] else "")
            + ". Gerar de novo pagaria duas vezes: exclua a geração anterior em "
            "Arquivos gerados, ou marque \"gerar mesmo assim\".")
    if not pedido["resumo"]["pode_gerar"] and not forcar:
        raise ErroDoPagamento(
            "há avisos nos arquivos. Confira o resumo e marque a opção de gerar "
            "com aviso, se for o caso.")
    if origem == "dc":
        # Sem fechamento: as linhas vão direto, e o lote fica guardado (é o que
        # tira as linhas da tela e alimenta a SP do Pipefy).
        from . import dc
        saida = gerar(pedido["ano"], pedido["mes"], pedido["tipo"], [pedido["verba"]],
                      destino, quem=quem, forcar=forcar, destinos=destinos,
                      relatorio=_relatorio_por_conta(origem, dados, pedido),
                      linhas=pedido["linhas"], cadastro=True)
        analise = next((a["id"] for a in saida["arquivos"] if a["destino"] == ANALISE),
                       None)
        destino_da_conta = {a["conta"]: a["destino"] for a in saida["arquivos"]
                            if a["destino"] not in (ANALISE, RELATORIO, CADASTRO)}
        dc.registrar_lote(analise, pedido["linhas"], destino_da_conta, quem=quem)
        return saida
    if origem == "avulso":
        from . import pagamento_avulso as pa
        saida = gerar(pedido["ano"], pedido["mes"], pedido["tipo"], [pedido["verba"]],
                      destino, quem=quem, forcar=forcar, destinos=destinos,
                      relatorio=_relatorio_por_conta(origem, dados, pedido),
                      linhas=pedido["linhas"], cadastro=True)
        analise = next((a["id"] for a in saida["arquivos"] if a["destino"] == ANALISE),
                       None)
        pa.registrar_lote(analise, pedido["linhas"], quem=quem)
        return saida
    if origem in ("gratificacao", "viasp"):
        from . import gratificados as gm
        if origem == "viasp":
            try:
                return gm.gerar_via_sp(pedido["calculado"], quem=quem, forcar=forcar)
            except gm.ErroDosGratificados as e:
                raise ErroDoPagamento(str(e)) from e
        saida = gerar(pedido["ano"], pedido["mes"], pedido["tipo"], [pedido["verba"]],
                      destino, quem=quem, forcar=forcar, destinos=destinos,
                      relatorio=_relatorio_por_conta(origem, dados, pedido),
                      linhas=pedido["linhas"], cadastro=True)
        analise = next((a["id"] for a in saida["arquivos"] if a["destino"] == ANALISE),
                       None)
        gm.registrar_lote(analise, pedido["calculado"], quem=quem)
        return saida
    if origem in COMPLEMENTARES:
        # As complementares (folha, diárias e auxílio): o fechamento da diferença,
        # com verba própria, e depois o arquivo dele.
        from . import folha_complementar as fcomp
        try:
            fcomp.fechar(pedido["montado"], quem=quem)
        except fcomp.ErroDaComplementar as e:
            raise ErroDoPagamento(str(e)) from e
        saida = gerar(pedido["ano"], pedido["mes"], pedido["tipo"], [pedido["verba"]],
                      destino, quem=quem, forcar=forcar, destinos=destinos,
                      relatorio=_relatorio_por_conta(origem, dados, pedido), cadastro=True)
        fcomp.depois_de_gerar(pedido["montado"], quem=quem)
        return saida
    if origem == "folha":
        try:
            folha_gestao.fechar(int(dados.get("folha_id") or 0), quem=quem)
        except folha_gestao.ErroDaGestao as e:
            raise ErroDoPagamento(str(e)) from e
    elif origem == "diaria":
        folha_diaristas.fechar(pedido["ano"], pedido["mes"], pedido["periodo"],
                               quem=quem, empresa=pedido.get("empresa") or "")
    else:
        folha_auxilio.fechar(origem, pedido["ano"], pedido["mes"],
                             pedido["pagamento"], quem=quem,
                             empresa=pedido.get("empresa") or "")
    return gerar(pedido["ano"], pedido["mes"], pedido["tipo"], [pedido["verba"]],
                 destino, quem=quem, forcar=forcar, destinos=destinos,
                 relatorio=_relatorio_por_conta(origem, dados, pedido), cadastro=True)


def _relatorio_por_conta(origem: str, dados: dict, pedido: dict):
    """A função que faz o PDF do relatório de UMA conta — o mesmo da tela
    (`folha_relatorio`), recortado pela conta. None se não der para montar (a
    geração segue sem o relatório)."""
    from werkzeug.datastructures import MultiDict
    from . import folha_auxilio, folha_diaristas, folha_lista
    from . import folha_relatorio as fr
    try:
        if origem == "dc":
            from . import dc
            contas = conta_por_obra()
            montado = dc.montado_do_relatorio(
                dc.calcular(empresa=pedido.get("empresa") or ""), so_a_pagar=True)
        elif origem == "avulso":
            from . import pagamento_avulso as pa
            contas = conta_por_obra()
            montado = pa.montado_do_relatorio(pa.calcular(), so_a_pagar=True)
        elif origem == "gratificacao":
            from . import gratificados as gm
            contas = conta_por_obra()
            montado = gm.montado_do_relatorio(pedido["calculado"], so_a_pagar=True)
        elif origem in COMPLEMENTARES:
            from . import folha_complementar as fcomp
            contas = conta_por_obra()
            montado = fcomp.montado_do_relatorio(pedido["montado"], so_a_pagar=True)
        elif origem == "folha":
            from . import folha_gestao
            montado = fr.com_contracheques(
                folha_gestao.montar(int(dados.get("folha_id") or 0), {}))
            contas = folha_gestao._contas_das_obras()
        elif origem == "diaria":
            calculado = folha_diaristas.calcular(pedido["ano"], pedido["mes"],
                                                 pedido["periodo"], pedido.get("empresa") or "")
            lista = folha_lista.filtrar(
                calculado.get("pessoas") or [], MultiDict(),
                escondidas=folha_lista.ESCONDIDAS_NOS_DIARISTAS)
            contas = conta_por_obra()
            montado = fr.montado_das_diarias(calculado, lista["pessoas"],
                                             lista["filtros"], contas)
        else:
            resultado = folha_auxilio.calcular(origem, pedido["ano"], pedido["mes"],
                                               pedido.get("empresa") or "")
            lista = folha_lista.filtrar(
                list(resultado.get("pessoas") or []), MultiDict(),
                campo_da_obra="obra", escondidas=folha_lista.ESCONDIDAS_NOS_AUXILIOS)
            contas = conta_por_obra()
            montado = fr.montado_do_auxilio(
                resultado, lista["pessoas"], lista["filtros"], contas,
                folha_auxilio.ROTULO_DO_TIPO[origem],
                f"{int(pedido['mes']):02d}/{int(pedido['ano'])}")
    except Exception:  # noqa: BLE001 — sem relatório, o pagamento sai mesmo assim
        logger.exception("Folha: não consegui montar o relatório da geração")
        return None
    if not montado:
        return None

    def fazer(conta: str):
        dados_conta = fr.montar(montado, contas, conta or "")
        return fr.pdf(dados_conta), fr.nome_do_arquivo(dados_conta, "pdf")
    return fazer


# ---------------------------------------------------------------------------
# A ABA "ARQUIVOS GERADOS", POR GERAÇÃO — 02/10/2026
#
# O dono: *"tem uns aqui que estão lançados pela linha da análise, e aí tem um
# outro que tem lançar Pipefy e outros não (…) eu queria poder excluir também
# esses arquivos (…) eles têm que ter seleção para eu poder excluir e (…) lançar
# no Pipefy a partir daqui."*
#
# A unidade da tela passa a ser a GERAÇÃO (rodada): os arquivos de pagamento de
# uma vez, mais o de análise que os fecha. É ela que vira card no Pipefy, e é ela
# que se seleciona.
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# OS FILTROS DE ARQUIVOS GERADOS (dono, 18/11/2026): competência, pagamento
# (quinzena, fim de mês, DC, avulso), verba e a data em que foi gerado.
# ---------------------------------------------------------------------------
ROTULO_DO_PAGAMENTO = [("quinzena", "Quinzena"), ("fim_de_mes", "Fim de mês"),
                       ("decimo_1", "13º — 1ª parcela"), ("decimo_2", "13º — 2ª parcela"),
                       ("dc", "Despesas com colaboradores"), ("avulso", "Pagamento avulso")]


def filtro_das_rodadas(args) -> dict:
    import datetime as _dt
    import re as _re

    def data(valor):
        try:
            return _dt.date.fromisoformat(str(valor or "")[:10]).isoformat()
        except ValueError:
            return ""
    competencia = str(args.get("competencia") or "").strip()
    filtro = {"competencia": competencia if _re.fullmatch(r"\d{4}-\d{2}", competencia) else "",
              "tipo": str(args.get("tipo") or "").strip(),
              "verba": " ".join(str(args.get("verba") or "").split()),
              "de": data(args.get("de")), "ate": data(args.get("ate"))}
    filtro["algum"] = any(filtro.values())
    return filtro


def opcoes_do_filtro() -> dict:
    """As competências e verbas que existem no registro — uma consulta cada."""
    from .db import consultar
    vazio = {"competencias": [], "tipos": ROTULO_DO_PAGAMENTO, "verbas": []}
    try:
        if not _pronto():
            return vazio
        comps = [f"{int(a):04d}-{int(m):02d}" for a, m in consultar(
            "SELECT DISTINCT ano, mes FROM analisesps.folha_arquivo_gerado "
            " ORDER BY ano DESC, mes DESC")]
        brutas = consultar("SELECT DISTINCT verbas FROM analisesps.folha_arquivo_gerado "
                           " WHERE destino = ?", (ANALISE,))
    except Exception:  # noqa: BLE001 — sem as opções, a tela abre sem filtro
        logger.exception("Folha: não consegui ler as opções do filtro de arquivos gerados")
        return vazio
    rotulos = set()
    for (verbas,) in brutas:
        rotulo = " + ".join(geracao.rotulo_da_verba(v) for v in (verbas or "").split("+") if v)
        if rotulo:
            rotulos.add(rotulo)
    return {"competencias": comps, "tipos": ROTULO_DO_PAGAMENTO, "verbas": sorted(rotulos)}


def filtrar_rodadas(rodadas_: list, filtro: dict) -> list:
    from .formatos import _como_momento
    from .horario import para_brasilia

    def dia(r):
        m = _como_momento(r.get("criado_em"))
        m = para_brasilia(m) if hasattr(m, "hour") else m
        return m.date().isoformat() if hasattr(m, "date") else str(m or "")[:10]
    saida = []
    for r in rodadas_:
        if filtro.get("tipo") and r.get("tipo") != filtro["tipo"]:
            continue
        if filtro.get("verba") and filtro["verba"] != (r.get("verbas") or ""):
            continue
        if filtro.get("de") and dia(r) < filtro["de"]:
            continue
        if filtro.get("ate") and dia(r) > filtro["ate"]:
            continue
        saida.append(r)
    return saida


def rodadas(teto: int = 400, competencia: str = "") -> list:
    """As gerações, da mais nova para a mais antiga. `competencia` ("2026-11"):
    só as daquele mês, sem o teto pesar sobre os meses mais antigos.

    `gerar` registra os arquivos de pagamento e, por último, o de análise; então
    uma rodada é o que entrou entre a análise anterior (da mesma competência e
    pagamento) e esta. Arquivos sem análise depois deles (geração que parou no
    meio) formam uma rodada "incompleta"."""
    if competencia:
        ano, mes = (int(x) for x in competencia.split("-"))
        arquivos = sorted(log(teto=max(teto, 2000), ano=ano, mes=mes), key=lambda a: a["id"])
    else:
        arquivos = sorted(log(teto=teto), key=lambda a: a["id"])
    abertos: dict = {}
    saida = []
    for a in arquivos:
        chave = (a["ano"], a["mes"], a["tipo"])
        if a["destino"] == RELATORIO:
            abertos.setdefault(("rel",) + chave, []).append(a)
            continue
        if a["destino"] == CADASTRO:
            abertos.setdefault(("cad",) + chave, []).append(a)
            continue
        if a["destino"] != ANALISE:
            abertos.setdefault(chave, []).append(a)
            continue
        saida.append(_rodada(a, abertos.pop(chave, []),
                             abertos.pop(("rel",) + chave, []),
                             abertos.pop(("cad",) + chave, [])))
    for chave, soltos in abertos.items():
        if chave[0] not in ("rel", "cad"):
            saida.append(_rodada(None, soltos, abertos.get(("rel",) + chave) or [],
                                 abertos.get(("cad",) + chave) or []))
    return sorted(saida, key=lambda r: r["ordem"], reverse=True)


def _rodada(analise, pagamentos: list, relatorios=None, cadastros=None) -> dict:
    relatorios = relatorios or []
    cadastros = cadastros or []
    base = analise or pagamentos[-1]
    verbas = (analise or {}).get("rotulo_verbas") or " + ".join(
        sorted({p["rotulo_verbas"] for p in pagamentos if p["rotulo_verbas"]}))
    return {
        "chave": f"a{analise['id']}" if analise else f"s{pagamentos[0]['id']}",
        "ordem": base["id"], "analise": analise, "pagamentos": pagamentos,
        "ids": ([p["id"] for p in pagamentos] + [r["id"] for r in relatorios]
                + [c["id"] for c in cadastros]
                + ([analise["id"]] if analise else [])),
        # O PDF do relatório de cada conta: `{conta: arquivo}`.
        "relatorios": {r["conta"]: r for r in relatorios},
        # A planilha de cadastro de cada conta (07/10/2026): `{conta: arquivo}`.
        "cadastros": {c["conta"]: c for c in cadastros},
        "competencia": base["competencia"], "tipo": base["tipo"],
        "verbas": verbas,
        "destino": " + ".join(sorted({p["rotulo_destino"] for p in pagamentos})),
        "total": sum((p["total"] for p in pagamentos), Decimal("0.00")),
        "pessoas": (analise or {}).get("pessoas")
                   or sum(p["pessoas"] for p in pagamentos),
        "criado_em": base["criado_em"], "criado_por": base["criado_por"],
        # ⚠️ LANÇADA = TODAS AS CONTAS NO PIPEFY. Desde 02/10/2026 dá para lançar
        # conta por conta: a análise ganha card no primeiro lote, e a geração só
        # está lançada quando cada arquivo de conta tem a sua SP.
        "lancado": bool(analise and analise.get("card_pipefy") and pagamentos
                        and all(p.get("card_pipefy") for p in pagamentos)),
        "lancavel": bool(analise and pagamentos
                         and any(not p.get("card_pipefy") for p in pagamentos)),
        "incompleta": analise is None,
        "avisos": [p["avisos"] for p in pagamentos if p["avisos"]],
    }


def situacao_das_sps(rodadas_: list) -> None:
    """Põe em cada arquivo de pagamento a SITUAÇÃO de cada SP lançada (07/10/2026).

    O dono: *"fizesse uma leitura do número da SP pra saber o status de cada uma
    e colocar uma tag pra na tela sabermos a situação de cada SP gerada"*. Lê da
    base das SPs (a SPsBD sincronizada) — uma consulta só, sem ir ao Pipefy a
    cada tela. `a["sps"] = [{id, link, status_pgt, status_agend, na_base}]`.
    SP recém-criada só aparece depois da próxima sincronização: diz "ainda não
    na base", e não inventa status."""
    from .consultas import SQL_STATUS_AGEND
    from .db import consultar
    # TODAS as SPs de cada arquivo, do andamento do lançamento: o registro do
    # arquivo guardava só as cinco primeiras até 18/11/2026 (`folha_cards._ids_que_cabem`).
    try:
        from . import folha_cards
        completas = folha_cards.sps_dos_arquivos(rodadas_)
    except Exception:  # noqa: BLE001 — segue com o que o registro tem
        logger.exception("Folha: não consegui ler as SPs do andamento")
        completas = {}
    por_arquivo = []
    ids: set = set()
    nomes: dict = {}
    for r in rodadas_ or []:
        for a in r.get("pagamentos") or []:
            dele = [i.strip() for i in str(a.get("card_pipefy") or "").split(",") if i.strip()]
            do_andamento = completas.get(a["id"]) or []
            if len(do_andamento) >= len(dele):
                dele = [x["id"] for x in do_andamento] or dele
                nomes.update({x["id"]: x["nome"] for x in do_andamento})
            por_arquivo.append((a, dele))
            ids.update(dele)
    situacao = {}
    if ids:
        try:
            marcas = ",".join(["?"] * len(ids))
            for sp_id, status_pgt, agend in consultar(
                    f"SELECT id, trim(coalesce(status_pgt,'')), ({SQL_STATUS_AGEND}) "
                    f"  FROM analisesps.sps WHERE id IN ({marcas})", tuple(sorted(ids))):
                situacao[str(sp_id)] = (status_pgt or "", agend or "")
        except Exception:  # noqa: BLE001 — a tela abre sem as etiquetas
            logger.exception("Folha: não consegui ler a situação das SPs geradas")
            return
    for a, dele in por_arquivo:
        a["sps"] = [{"id": i, "nome": nomes.get(i, ""),
                     "link": f"https://app.pipefy.com/open-cards/{i}",
                     "status_pgt": (situacao.get(i) or ("", ""))[0],
                     "status_agend": (situacao.get(i) or ("", ""))[1],
                     "na_base": i in situacao} for i in dele]


def excluir_arquivos(ids, quem: str = "") -> dict:
    """Tira arquivos do registro e manda cada um para a lixeira do Drive.

    ⚠️ O CARD NO PIPEFY NÃO É APAGADO — card não se apaga por aqui (decisão de
    26/09/2026); a tela avisa antes. O andamento do lançamento da rodada é
    apagado junto, para uma nova geração não herdar cards de uma excluída."""
    from . import drive
    from .db import conexao
    ids = sorted({int(i) for i in (ids or []) if str(i).strip().isdigit()})
    if not ids:
        raise ErroDoPagamento("nenhum arquivo selecionado.")
    alvos = [a for a in log(teto=1000) if a["id"] in set(ids)]
    falhas = []
    for a in alvos:
        if not a.get("drive_id"):
            continue
        try:
            drive.mover_para_lixeira(a["drive_id"])
        except drive.ErroDoDrive as e:
            falhas.append(f"{a['nome']}: {e}")
    marcadores = ", ".join(["?"] * len(alvos))
    with conexao() as conn:
        if alvos:
            conn.execute(
                f"DELETE FROM analisesps.folha_arquivo_gerado WHERE id IN ({marcadores})",
                tuple(a["id"] for a in alvos))
            conn.executemany("DELETE FROM analisesps.meta WHERE chave = ?",
                             [(f"folha_cards_rodada:{a['id']}",) for a in alvos
                              if a["destino"] == ANALISE])
        conn.commit()
    # A DC: excluir a geração devolve as linhas para a tela (o lote some).
    try:
        from . import dc
        dc.apagar_lotes([a["id"] for a in alvos if a["destino"] == ANALISE])
    except Exception:  # noqa: BLE001 — o registro já foi apagado
        logger.exception("Folha: não consegui apagar o lote da DC")
    # O avulso: idem — a lista volta a poder ser gerada.
    try:
        from . import pagamento_avulso as pa
        pa.apagar_lotes([a["id"] for a in alvos if a["destino"] == ANALISE])
    except Exception:  # noqa: BLE001 — o registro já foi apagado
        logger.exception("Folha: não consegui apagar o lote do avulso")
    # Gratificados e via SP: quem estava na geração volta a poder ser gerado.
    try:
        from . import gratificados as gm
        gm.apagar_lotes([a["id"] for a in alvos if a["destino"] == ANALISE])
    except Exception:  # noqa: BLE001 — o registro já foi apagado
        logger.exception("Folha: não consegui apagar o lote dos gratificados")
    logger.info("Folha: %d arquivo(s) excluído(s) do registro por %s (%d falha(s) "
                "no Drive).", len(alvos), quem or "(sem nome)", len(falhas))
    return {"excluidos": len(alvos), "falhas_no_drive": falhas,
            "com_card": sum(1 for a in alvos if a.get("card_pipefy"))}
