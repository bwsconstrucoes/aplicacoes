# -*- coding: utf-8 -*-
"""
O lote de trabalho: a remessa de pagamentos que está sendo tratada agora.

É um bloco de texto livre, e o formato é o do Streamlit, sem mudança nenhuma —
quem já usa não precisa reaprender:

    Pagar amanhã
    1384831053
    1384844943

    Aguardando anuência
    1384852359 1384860011

Linha só com números vira lista de SPs. Linha com qualquer outra coisa vira
TÍTULO DE GRUPO, e as SPs abaixo dela ficam agrupadas sob esse título. Uma
linha pode trazer vários números separados por espaço, vírgula ou ponto e
vírgula.

UMA DIFERENÇA CONSCIENTE em relação ao Streamlit, e ela precisa estar escrita
porque um dia vai surpreender alguém: o lote é ÚNICO E COMPARTILHADO. Lá ele
morava no computador de quem usava; aqui, duas pessoas que abrirem a tela veem
o mesmo lote, e a segunda a salvar sobrescreve a primeira.

É de propósito. A equipe trabalha sobre a mesma remessa, e dois lotes paralelos
seriam pior do que um só — mas a tela mostra quem salvou por último e quando,
para ninguém apagar o trabalho do outro sem perceber.
"""
from __future__ import annotations

import logging
import re

logger = logging.getLogger("analisesps.lote")

# Um número de SP tem exatamente 10 dígitos.
#
# É o que permite extrair SPs de mensagens coladas do WhatsApp sem pescar lixo:
# telefone tem 11, CNPJ e CPF vêm em blocos menores, e valores e datas trazem
# pontuação no meio. A borda `\b` impede casar um pedaço de número maior.
PADRAO_SP = re.compile(r"\b(\d{10})\b")

SEPARADORES = re.compile(r"[\s,;]+")
SO_DIGITOS = re.compile(r"\d+")

SEM_TITULO = "(sem título)"


def extrair_ids(texto: str) -> list[str]:
    """Pesca os números de SP de um texto livre, na ordem, sem repetir.

    Serve para colar as mensagens de validação que chegam pelo WhatsApp e tirar
    dali as SPs, em vez de digitar uma a uma."""
    vistos: set[str] = set()
    saida: list[str] = []
    for sp in PADRAO_SP.findall(str(texto or "")):
        if sp not in vistos:
            vistos.add(sp)
            saida.append(sp)
    return saida


def separar_grupos(texto: str) -> list[dict]:
    """Quebra o texto do lote em grupos: cada um com um título e seus IDs."""
    grupos: list[dict] = []
    atual: dict = {"titulo": None, "ids": []}

    for bruta in str(texto or "").split("\n"):
        linha = bruta.strip()
        if not linha:
            continue
        pedacos = [p for p in SEPARADORES.split(linha) if p]
        if pedacos and all(SO_DIGITOS.fullmatch(p) for p in pedacos):
            atual["ids"].extend(pedacos)
        else:
            if atual["titulo"] is not None or atual["ids"]:
                grupos.append(atual)
            atual = {"titulo": linha, "ids": []}

    grupos.append(atual)
    return [g for g in grupos if g["titulo"] or g["ids"]]


def carimbo() -> str:
    """"15/12 às 14:30" — a hora de Brasília, no formato do Compartilhar."""
    from .horario import agora
    return agora().strftime("%d/%m às %H:%M")


def acrescentar_grupo(texto_atual: str, ids: list[str],
                      titulo: str | None = None, com_hora: bool = True) -> tuple[str, str]:
    """Põe um grupo novo NO TOPO do lote, numerado, preservando o que havia.

    No topo, e não no fim, porque é o que acabou de chegar e é sobre o que se
    vai trabalhar agora. Devolve o texto novo e o nome do grupo criado.

    `titulo` (10/10/2026, Arquivos gerados): o cabeçalho já diz de onde vêm as
    SPs ("Folha 09/2026 · quinzena · BeeVale"). Uma linha só, e nada que se
    leia como número de SP — senão o título viraria SP.

    A DATA E A HORA NO TÍTULO (15/12/2026). O dono: *"toda vida que eu enviasse um
    lote, seja lá da parte de arquivos gerados, seja da parte de solicitações (…) hoje
    em dia vai só novo lote (…) que fosse novo lote, a data e a hora, igual como vai
    quando a gente compartilha o lote."* Vale para todo grupo que o sistema cria
    ("Novo Lote 3 (15/12 às 14:30)"). `com_hora=False` para quem já pôs a hora no
    título — o Compartilhar."""
    atual = str(texto_atual or "").strip("\n")
    titulo = " ".join(str(titulo or "").split())
    if not titulo or _e_linha_de_ids(titulo):
        numero = len(re.findall(r"(?m)^\s*Novo Lote\b", atual)) + 1
        titulo = f"Novo Lote {numero}"
    if com_hora:
        hora = carimbo()
        if hora:
            titulo = f"{titulo} ({hora})"
    novo = titulo + "\n" + "\n".join(ids)
    if atual.strip():
        novo += "\n\n" + atual
    return novo, titulo


# O grupo que o robô do Telegram alimenta (08/10/2026) — sempre o primeiro.
GRUPO_WHATSAPP = "WhatsApp"


def _e_linha_de_ids(linha: str) -> bool:
    """A mesma leitura de `separar_grupos`: só números (e separadores)."""
    pedacos = [p for p in SEPARADORES.split(linha.strip()) if p]
    return bool(pedacos) and all(SO_DIGITOS.fullmatch(p) for p in pedacos)


def juntar_no_grupo_whatsapp(texto_atual: str, ids) -> tuple[str, list[str]]:
    """Acrescenta SPs ao grupo "WhatsApp" e o põe NO TOPO do lote.

    O dono, 08/10/2026: *"alimentar um lote chamado WhatsApp (…) sempre o
    primeiro de todos"*. Diferente do "Extrair SPs", que cria um "Novo Lote N"
    a cada colagem: aqui o grupo é UM só, e cada envio soma nele.

    SP que já está em QUALQUER grupo do lote não entra de novo — repetida, ela
    seria somada duas vezes no total. O resto do texto fica como a pessoa
    escreveu (só o bloco do WhatsApp é reescrito). Devolve o texto novo e as
    SPs que de fato entraram."""
    linhas = str(texto_atual or "").split("\n")
    alvo = GRUPO_WHATSAPP.lower()
    no_grupo: list[str] = []
    resto: list[str] = []
    dentro = False
    for bruta in linhas:
        limpa = bruta.strip()
        if limpa and not _e_linha_de_ids(limpa):
            dentro = limpa.lower() == alvo
            if dentro:
                continue
        if dentro:
            if limpa:
                no_grupo.extend(p for p in SEPARADORES.split(limpa) if p)
            continue
        resto.append(bruta)

    ja_no_lote = {sp for g in separar_grupos(texto_atual) for sp in g["ids"]}
    entraram: list[str] = []
    for sp in ids or []:
        sp = str(sp).strip()
        if sp and sp not in ja_no_lote and sp not in entraram:
            entraram.append(sp)

    todos = list(dict.fromkeys(no_grupo + entraram))
    bloco = GRUPO_WHATSAPP + ("\n" + "\n".join(todos) if todos else "")
    corpo = "\n".join(resto).strip("\n")
    return (bloco + ("\n\n" + corpo if corpo.strip() else "")), entraram


# ⚠️ UM GRUPO NOVO A CADA ENVIO PELO ROBÔ, E A SP PODE REPETIR (12/11/2026). O dono:
# *"mesmo que elas já estejam no lote, elas integrem o lote que está sendo criado.
# Elas podem ficar repetidas. (…) se enviar uma lista de SPs agora, e enviar outra
# lista mais tarde, quero que seja criado um novo lote. Daí fica WhatsApp1,
# WhatsApp2. Assim consigo me organizar melhor."* Até ali era UM grupo "WhatsApp"
# que somava tudo, e a SP que já estava em qualquer grupo era pulada
# (`juntar_no_grupo_whatsapp`, que fica só para quem ainda a chama).
PADRAO_GRUPO_WHATSAPP = re.compile(r"^whatsapp\s*(\d*)$", re.IGNORECASE)


def proximo_grupo_whatsapp(texto_atual: str) -> str:
    """O título do próximo grupo do robô: "WhatsApp" + (o maior número já usado + 1).
    O "WhatsApp" antigo, sem número, conta como zero."""
    maior = 0
    for g in separar_grupos(texto_atual):
        achado = PADRAO_GRUPO_WHATSAPP.match(str(g.get("titulo") or "").strip())
        if achado:
            maior = max(maior, int(achado.group(1) or 0))
    return f"{GRUPO_WHATSAPP}{maior + 1}"


def juntar_num_grupo(texto_atual: str, ids, titulo: str) -> tuple[str, list[str]]:
    """Acrescenta as SPs ao grupo `titulo` e o põe NO TOPO (cria se não existe).

    A SP que já está em OUTRO grupo entra assim mesmo (fica repetida, a pedido do
    dono); dentro do MESMO grupo não se repete. O resto do texto fica como estava.
    Devolve o texto novo e as SPs que entraram."""
    linhas = str(texto_atual or "").split("\n")
    alvo = str(titulo).strip().lower()
    no_grupo: list[str] = []
    resto: list[str] = []
    dentro = False
    for bruta in linhas:
        limpa = bruta.strip()
        if limpa and not _e_linha_de_ids(limpa):
            dentro = limpa.lower() == alvo
            if dentro:
                continue
        if dentro:
            if limpa:
                no_grupo.extend(p for p in SEPARADORES.split(limpa) if p)
            continue
        resto.append(bruta)
    entraram: list[str] = []
    for sp in ids or []:
        sp = str(sp).strip()
        if sp and sp not in no_grupo and sp not in entraram:
            entraram.append(sp)
    todos = list(dict.fromkeys(no_grupo + entraram))
    bloco = titulo + ("\n" + "\n".join(todos) if todos else "")
    corpo = "\n".join(resto).strip("\n")
    return (bloco + ("\n\n" + corpo if corpo.strip() else "")), entraram


def _limpar(texto: str, sai) -> tuple[str, int]:
    """A limpeza do lote, com a regra de quem sai vindo de fora.

    `sai(sp_id)` responde se aquela SP deve deixar o lote. É chamada NA ORDEM
    do texto, de cima para baixo, e pode guardar estado entre as chamadas —
    é assim que a remoção de duplicados sabe qual ocorrência é a primeira.

    O TÍTULO DE UM GRUPO QUE ESVAZIOU NESTA LIMPEZA VAI JUNTO. Antes ele
    ficava, e o lote terminava cheio de cabeçalhos sem nada embaixo — "Pagar
    amanhã" sem uma SP sequer. Pedido do dono em 11/09/2026.

    ⚠️ E DESDE 24/10/2026, TAMBÉM O QUE JÁ ESTAVA VAZIO. Até ali só saía o título
    que esvaziou NESTA limpeza — o vazio de antes ficava, na ideia de que alguém
    o escreveu para encher depois. O dono viu o contrário na prática: *"ficar um
    lote sem nenhum registro (…) tem um header, mas não tem nenhum registro (…)
    aquele header eu quero que suma (…) automaticamente na hora que eu clicar
    esses botões"*. Então toda limpeza termina sem título órfão. (Escrever um
    título vazio de propósito continua possível: o "Salvar" não passa por aqui.)

    Vive separado porque as três limpezas (pagas, canceladas, duplicadas) têm
    de tratar o cabeçalho órfão do MESMO jeito. Em três cópias, a terceira
    nasceria sem a regra — e ninguém notaria até o lote encher de título
    solto."""
    removidos = 0

    # Primeiro quebra em blocos: cada um é um título (ou nenhum, no começo) e
    # as linhas de SPs que vêm debaixo dele. Só assim dá para saber se um
    # título ficou órfão POR CAUSA desta limpeza.
    blocos: list = [{"titulo": None, "linhas": [], "tinha": 0}]
    for bruta in str(texto or "").split("\n"):
        linha = bruta.strip()
        if not linha:
            continue
        pedacos = [p for p in SEPARADORES.split(linha) if p]
        if pedacos and all(SO_DIGITOS.fullmatch(p) for p in pedacos):
            mantidos = [p for p in pedacos if not sai(p)]
            removidos += len(pedacos) - len(mantidos)
            blocos[-1]["tinha"] += len(pedacos)
            if mantidos:
                blocos[-1]["linhas"].append(" ".join(mantidos))
        else:
            blocos.append({"titulo": linha, "linhas": [], "tinha": 0})

    # ⚑ UMA LINHA EM BRANCO ENTRE OS GRUPOS (15/12/2026). A quebra em blocos joga
    # fora as linhas vazias, e a remontagem colava os grupos uns nos outros — o lote
    # perdia TODA separação depois de qualquer limpeza (Unificar SPs, Remover,
    # pagas/canceladas, duplicados). O dono: *"conserta a linha em branco entre os
    # grupos do lote"*. Agora cada grupo que fica volta separado do anterior.
    pedacos_novos: list = []
    for bloco in blocos:
        if not bloco["linhas"]:
            continue                      # grupo vazio (ou órfão) sai, com o título
        corpo = ([bloco["titulo"]] if bloco["titulo"] is not None else []) + bloco["linhas"]
        pedacos_novos.append("\n".join(corpo))

    return "\n\n".join(pedacos_novos), removidos


def remover_por_status(texto: str, status_alvo: set[str],
                       status_por_id: dict) -> tuple[str, int]:
    """Tira do lote as SPs que já estão num determinado status.

    Serve para limpar o que já foi pago ou cancelado. Devolve o texto novo e
    quantas saíram. O cabeçalho de grupo que esvaziou sai junto — ver
    `_limpar`."""
    alvos = {s.strip().lower() for s in status_alvo}
    return _limpar(
        texto,
        lambda sp: str(status_por_id.get(sp, "")).strip().lower() in alvos)


def remover_duplicados(texto: str) -> tuple[str, int]:
    """Tira do lote a SP repetida, guardando a PRIMEIRA aparição.

    Pedido do dono em 11/09/2026, e ele disse qual das cópias fica: *"mantém o
    registro mais superior, e os que estão mais para baixo no lote remove"*.

    A primeira, e não a última, porque o lote é lido de cima para baixo e o que
    está em cima é o grupo mais recente — `acrescentar_grupo` põe o novo no
    topo. Guardar a de baixo mudaria a SP de grupo sem ninguém ter pedido.

    POR QUE A REPETIÇÃO ATRAPALHA, e não é só feiúra: o mesmo número em dois
    grupos aparece duas vezes na tela, é somado duas vezes no total do lote, e
    convida a agir duas vezes sobre o mesmo pagamento. Era também o que fazia a
    marcação reposta pegar a linha errada.

    Devolve o texto novo e quantas cópias saíram — cópias, não SPs: três
    aparições do mesmo número contam duas."""
    vistos: set = set()

    def sai(sp: str) -> bool:
        if sp in vistos:
            return True
        vistos.add(sp)
        return False

    return _limpar(texto, sai)


# ---------------------------------------------------------------------------
# MOVER PARA UM NOVO LOTE — 24/10/2026
#
# O dono: *"eu seleciono alguns registros (…) extrair para novo lote (…) eles
# somem do lote atual e vão para a parte superior (…) é uma forma de
# reorganizar (…) isso aqui eu quero botar no outro canto"*.
# ---------------------------------------------------------------------------
def mover_para_novo_lote(texto: str, ids) -> tuple[str, str, int]:
    """Tira as SPs pedidas de onde estiverem e as põe num grupo novo NO TOPO
    ("Novo Lote N"), na ordem em que estavam no lote. O título que esvaziar sai
    (`_limpar`). SP pedida que não está no lote é ignorada. Devolve o texto
    novo, o título do grupo criado e quantas SPs mudaram de lugar."""
    alvos = {str(i).strip() for i in (ids or []) if str(i).strip()}
    na_ordem = list(dict.fromkeys(sp for g in separar_grupos(texto)
                                  for sp in g["ids"] if sp in alvos))
    if not na_ordem:
        return str(texto or ""), "", 0
    sem_elas, _ = _limpar(texto, lambda sp: sp in alvos)
    novo, titulo = acrescentar_grupo(sem_elas, na_ordem)
    return novo, titulo, len(na_ordem)


# ---------------------------------------------------------------------------
# ORGANIZAR POR CONTA DE PAGAMENTO — 22/10/2026
#
# O dono: *"no lote, quero um botão que reorganize as SPs de acordo com a conta
# de pagamento, inclusive colocando a conta de pagamento como headers do lote"*.
# ---------------------------------------------------------------------------
PREFIXO_DA_CONTA = "Conta "
SEM_CONTA = "Sem conta de pagamento"
NAO_ENCONTRADAS = "Não encontradas na base"


def organizar_por_conta(texto: str, conta_por_id: dict) -> tuple[str, int]:
    """Refaz o lote com UM grupo por conta de pagamento, o título sendo a conta.

    ⚠️ O TÍTULO É "Conta 50024", NUNCA SÓ "50024": uma linha só de números é lida
    como lista de SPs (`separar_grupos`), e a conta viraria uma SP. As contas vão
    em ordem alfabética; dentro de cada uma, as SPs na ordem em que estavam. A
    SP repetida fica uma vez só. Sem conta e não achada na base vão por último,
    em grupos próprios — nada sai do lote. Os títulos antigos são substituídos.

    Devolve o texto novo e quantos grupos ficaram."""
    grupos: dict = {}
    vistos: set = set()
    for grupo in separar_grupos(texto):
        for sp in grupo["ids"]:
            if sp in vistos:
                continue
            vistos.add(sp)
            if sp not in conta_por_id:
                titulo = NAO_ENCONTRADAS
            else:
                conta = " ".join(str(conta_por_id.get(sp) or "").split())
                titulo = PREFIXO_DA_CONTA + conta if conta else SEM_CONTA
            grupos.setdefault(titulo, []).append(sp)
    ordem = sorted((t for t in grupos if t.startswith(PREFIXO_DA_CONTA)), key=str.lower) \
        + [t for t in (SEM_CONTA, NAO_ENCONTRADAS) if t in grupos]
    blocos = [t + "\n" + "\n".join(grupos[t]) for t in ordem]
    return "\n\n".join(blocos), len(blocos)


def contar_duplicados(texto: str) -> int:
    """Quantas cópias sobrando existem no lote, sem mexer em nada.

    A tela usa isto para só oferecer o botão quando há o que remover — um botão
    que não faz nada quando apertado é pior do que botão nenhum."""
    vistos: set = set()
    sobrando = 0
    for grupo in separar_grupos(texto):
        for sp in grupo["ids"]:
            if sp in vistos:
                sobrando += 1
            else:
                vistos.add(sp)
    return sobrando


def remover_ids(texto: str, ids) -> tuple[str, int]:
    """Tira do lote as SPs pedidas, estejam em que grupo estiverem.

    É o "Remover" da barra do alto: marcar linhas em grupos diferentes e tirar
    todas de uma vez. Sem ele, tirar uma SP do lote era editar o texto na mão
    e achar o número no meio dos outros.

    ⚠️ O TÍTULO DO GRUPO QUE ESVAZIA SAI JUNTO, como em todas as outras
    remoções — corrigido em 18/09/2026, por relato do dono: *"eu pedi que
    quando eu removesse cancelados ou pagos de um lote e ele ficasse vazio, o
    cabeçalho limpasse. Mas até agora não funcionou."*

    E não funcionava mesmo, POR AQUI. "Remover pagos" e "Remover cancelados"
    limpavam o cabeçalho desde 11/09; este caminho — o "Remover" da barra do
    alto, marcando as linhas — montava o texto à mão e guardava todo título,
    esvaziado ou não.

    O QUE FEZ O DEFEITO DURAR: o comentário que estava aqui dizia *"os títulos
    ficam (…) mesma decisão do `remover_por_status` ao lado"* — e a decisão do
    `remover_por_status` é a OPOSTA: ele tira o título junto. Quem lesse este
    arquivo para conferir encontrava uma justificativa coerente para um
    comportamento que ninguém tinha decidido. Comentário errado é pior do que
    comentário nenhum: ele encerra a investigação no lugar errado.

    Agora usa o mesmo `_limpar` das outras três, e a regra é uma só —
    inclusive a parte que importa: grupo que JÁ ESTAVA vazio antes continua,
    porque alguém escreveu aquele título de propósito para encher depois."""
    alvos = {str(i).strip() for i in (ids or []) if str(i).strip()}
    if not alvos:
        return str(texto or ""), 0

    return _limpar(texto, lambda sp: sp in alvos)


# ---------------------------------------------------------------------------
# Onde o lote fica guardado
# ---------------------------------------------------------------------------
# A chave do lote de antes de 04/09/2026, quando havia UM lote para todo mundo.
# Ninguém escreve nele: ele existe só para que o trabalho que estava salvo na
# véspera da mudança não desapareça, e para ser trazido por botão.
COMPARTILHADO = ""


def por_pessoa() -> bool:
    """O banco já sabe separar o lote por pessoa?

    Entre a publicação do código e o apertar do botão "Aplicar atualizações do
    banco" existe uma janela em que o programa é novo e o banco é velho. Nessa
    janela o lote continua sendo um só — que é como funcionava na véspera, e
    portanto não surpreende ninguém. Melhor isso do que a tela do Lote
    estourar justamente enquanto se espera o botão."""
    from .db import tem_coluna
    return tem_coluna("lote", "pessoa")


# A chave do lote no armário de reserva — ver `preferencias.py`. Enquanto a
# coluna `pessoa` não existir, é aqui que o lote de cada um fica.
CHAVE_RESERVA = "lote"


def _reserva_ler(pessoa: str) -> dict:
    from . import preferencias
    return preferencias.ler(pessoa, CHAVE_RESERVA)


def ler(pessoa: str) -> dict:
    """O lote DESTA pessoa, com quem salvou por último e quando.

    A PESSOA NÃO TEM VALOR PADRÃO, e isso é de propósito. Ela tinha, e o padrão
    era `""` — que significa o LOTE ANTIGO, de quando ele era compartilhado.
    Duas rotas (a exportação e o PDF) ficaram chamando `ler()` sem argumento
    quando o lote passou a ser de cada um, e por meses entregaram um lote
    congelado sem reclamar de nada. Quem quiser mesmo o lote antigo chama
    `lote_de_antes()`, que diz isso no nome.

    Até 04/09/2026 havia um lote só, de todo mundo: quem salvasse depois
    sobrescrevia o trabalho do outro sem aviso. Agora cada um tem o seu — foi
    decisão do dono, e é como era no Streamlit, que rodava numa máquina só.

    ENQUANTO A COLUNA `pessoa` NÃO EXISTIR (migração 003 não aplicada), o lote
    de cada um vai para o armário de reserva, em vez de todo mundo voltar a
    dividir a mesma lista. Antes daqui a separação por pessoa só passava a
    valer depois do botão — e "depois do botão" durou dias."""
    from .db import consultar_um
    if not por_pessoa():
        guardado = _reserva_ler(pessoa)
        if guardado:
            return {"conteudo": guardado.get("conteudo", "") or "",
                    "salvo_por": guardado.get("salvo_por"),
                    "salvo_em": guardado.get("salvo_em"),
                    "compartilhado": False}
        # Nada guardado ainda: aproveita o lote antigo, o de quando era um só.
        # É trabalho de verdade que estava em andamento; começar do zero seria
        # o mesmo que apagá-lo.
        linha = consultar_um(
            "SELECT conteudo, salvo_por, salvo_em FROM analisesps.lote "
            " WHERE id = 1")
        if not linha:
            return {"conteudo": "", "salvo_por": None, "salvo_em": None,
                    "compartilhado": False}
        return {"conteudo": linha[0] or "", "salvo_por": linha[1],
                "salvo_em": linha[2], "compartilhado": False}

    linha = consultar_um(
        "SELECT conteudo, salvo_por, salvo_em FROM analisesps.lote "
        " WHERE pessoa = ?", (str(pessoa or ""),))
    if not linha:
        # A tabela boa existe mas esta pessoa não tem linha lá: o que ela
        # guardou antes do botão está no armário de reserva. Traz para cá.
        guardado = _reserva_ler(pessoa)
        if guardado and guardado.get("conteudo"):
            salvar(guardado["conteudo"], guardado.get("salvo_por") or "", pessoa)
            logger.info("Análise de SPs: lote de %r trazido do armário de "
                        "reserva.", pessoa)
            return {"conteudo": guardado["conteudo"],
                    "salvo_por": guardado.get("salvo_por"),
                    "salvo_em": guardado.get("salvo_em"),
                    "compartilhado": False}
        return {"conteudo": "", "salvo_por": None, "salvo_em": None,
                "compartilhado": False}
    return {"conteudo": linha[0] or "", "salvo_por": linha[1],
            "salvo_em": linha[2], "compartilhado": False}


def salvar(conteudo: str, quem: str, pessoa: str) -> None:
    """Guarda o lote da pessoa. `quem` é o nome que a tela mostra depois.

    Sem valor padrão pelo mesmo motivo de `ler`: salvar no lote errado é pior
    do que não salvar, porque ninguém percebe."""
    from .db import conexao
    if not por_pessoa():
        from . import preferencias
        from .horario import agora
        # A hora vai em formato de máquina: quem mostra na tela é o
        # `momento_br`, que sabe converter. Guardar já formatado faria a tela
        # mostrar a hora duas vezes escrita de jeitos diferentes.
        preferencias.gravar(pessoa, CHAVE_RESERVA, {
            "conteudo": str(conteudo or ""), "salvo_por": quem,
            "salvo_em": agora().isoformat()})
        return
    with conexao() as conn:
        conn.execute(
            "INSERT INTO analisesps.lote (pessoa, conteudo, salvo_por, salvo_em) "
            "VALUES (?, ?, ?, now()) "
            "ON CONFLICT (pessoa) DO UPDATE SET conteudo = EXCLUDED.conteudo, "
            "  salvo_por = EXCLUDED.salvo_por, salvo_em = now()",
            (str(pessoa or ""), str(conteudo or ""), quem))
        conn.commit()


def lote_de_antes() -> dict:
    if not por_pessoa():
        return {"conteudo": "", "salvo_por": None, "salvo_em": None}
    """O lote de quando ele era compartilhado — só para oferecer, uma vez.

    Copiar sozinho para as quatro pessoas faria quatro cópias do mesmo lote
    sem ninguém pedir, e a segunda pessoa a "terminar" apagaria SPs que ainda
    estavam na lista da primeira. Oferecer por botão deixa a escolha com quem
    sabe de quem era aquele trabalho."""
    return ler(COMPARTILHADO)


# ---------------------------------------------------------------------------
# O que a tela mostra
# ---------------------------------------------------------------------------
def montar(texto: str) -> dict:
    """Junta os grupos do texto com os dados de cada SP no banco.

    Uma consulta só para todas as SPs do lote, não uma por grupo: um lote com
    dez grupos não pode custar dez idas ao banco.

    SPs que o texto cita e não existem na base vêm listadas à parte. Ignorá-las
    em silêncio seria o pior comportamento possível — quem colou precisa saber
    que aquele número não foi reconhecido."""
    from . import consultas
    from .db import consultar

    grupos = separar_grupos(texto)
    todos = [i for g in grupos for i in g["ids"]]
    if not todos:
        return {"grupos": grupos, "linhas": {}, "nao_encontrados": [],
                "total_geral": 0, "quantidade": 0}

    unicos = list(dict.fromkeys(todos))
    campos = ", ".join(consultas.CAMPOS_LISTA)
    marcadores = ",".join(["?"] * len(unicos))
    linhas = consultar(
        f"SELECT {campos}, ({consultas.SQL_STATUS_AGEND}) AS status_agend, "
        f"       ({consultas.SQL_RISCO}) AS risco, "
        f"       {consultas.SQL_CADASTRO_INCOMPLETO} AS cadastro_incompleto, "
        f"       (vencimento_d IS NOT NULL AND vencimento_d < {consultas.SQL_HOJE} "
        "         AND lower(trim(coalesce(status_pgt,''))) = 'pagar') AS vencido, "
        f"       (vencimento_d = {consultas.SQL_HOJE} "
        "         AND lower(trim(coalesce(status_pgt,''))) = 'pagar') AS vence_hoje "
        f"  FROM analisesps.sps WHERE id IN ({marcadores})", tuple(unicos))

    nomes = consultas.CAMPOS_LISTA + ["status_agend", "risco",
                                      "cadastro_incompleto", "vencido",
                                      "vence_hoje"]
    por_id = {str(l[0]): dict(zip(nomes, l)) for l in linhas}

    total_geral = 0
    quantidade = 0
    for grupo in grupos:
        grupo["linhas"] = [por_id[i] for i in grupo["ids"] if i in por_id]
        grupo["nao_encontrados"] = [i for i in grupo["ids"] if i not in por_id]
        grupo["total"] = sum((l["valor_num"] or 0) for l in grupo["linhas"])
        grupo["titulo_exibido"] = grupo["titulo"] or SEM_TITULO
        total_geral += grupo["total"]
        quantidade += len(grupo["linhas"])

    return {
        "grupos": grupos,
        "linhas": por_id,
        "nao_encontrados": [i for i in unicos if i not in por_id],
        "total_geral": total_geral,
        "quantidade": quantidade,
    }


# ---------------------------------------------------------------------------
# A MARCA DE "JÁ ESTÁ NO LOTE", nas Solicitações
# ---------------------------------------------------------------------------
# Pedido do dono em 25/09/2026: *"se um lançamento em solicitações já estiver
# no lote, exibir uma tag com essa informação. Não uma coluna a mais senão
# fica grande demais, mas algo pequeno em algum canto."*
#
# O PROBLEMA QUE ISSO RESOLVE é pôr a mesma SP no lote duas vezes. A lista de
# Solicitações tem centenas de linhas e o lote fica noutra tela: não havia como
# saber, olhando a lista, o que já tinha sido separado. Quem montava a remessa
# ia pela memória.
#
# OLHA O LOTE DE TODO MUNDO, e não só o de quem está na tela. Desde 04/09/2026
# cada pessoa tem o seu lote, e o caso ruim de verdade é o outro: duas pessoas
# separarem a mesma SP sem saber, e ela ser paga duas vezes. A tag diz de quem
# é o lote quando não é o seu — é a informação que evita o pagamento em
# duplicidade, e ela não existe em lugar nenhum hoje.
def onde_no_lote(ids, pessoa: str) -> dict:
    """Em que lote(s) cada uma destas SPs já está.

    Devolve `{sp: {"minha": bool, "grupos": [títulos], "outros": [nomes]}}`,
    só para as SPs que estão em algum lote — quem não aparece no resultado não
    está em lote nenhum.

    UMA CONSULTA SÓ, sem parâmetro: a tabela do lote tem uma linha por pessoa
    (hoje, uma mão cheia), e filtrar por SP exigiria procurar número dentro de
    texto livre no banco. Fazer o casamento aqui, com o mesmo `separar_grupos`
    que a tela do Lote usa, garante que as duas leiam o texto igual — uma
    segunda regra de leitura divergiria no primeiro formato estranho.

    NUNCA DERRUBA A TELA. Sem esta marca as Solicitações continuam servindo;
    com um erro no meio, não. Por isso o `except` largo: banco fora ou migração
    por aplicar devolve "nenhuma SP em lote", que é o que se via antes."""
    alvos = {str(i).strip() for i in (ids or []) if str(i).strip()}
    if not alvos:
        return {}

    try:
        if not por_pessoa():
            # Janela entre a publicação e o botão "Aplicar atualizações do
            # banco": o lote de cada um está no armário de reserva, e ler o de
            # todo mundo custaria uma consulta por pessoa. Nessa janela a marca
            # só enxerga o lote de quem está na tela — menos informação, nunca
            # informação errada.
            guardado = _reserva_ler(pessoa) or {}
            lotes = [(str(pessoa or ""), guardado.get("conteudo") or "", None)]
        else:
            from .db import consultar
            lotes = consultar(
                "SELECT pessoa, conteudo, salvo_por FROM analisesps.lote")
    except Exception:  # noqa: BLE001 — banco fora, ou migração por aplicar
        logger.exception("Análise de SPs: não consegui conferir quem já tem "
                         "estas SPs no lote")
        return {}

    achado: dict = {}
    for dono, conteudo, salvo_por in lotes:
        if not str(conteudo or "").strip():
            continue
        e_minha = str(dono or "") == str(pessoa or "")
        for grupo in separar_grupos(conteudo):
            titulo = grupo["titulo"] or SEM_TITULO
            for sp in grupo["ids"]:
                if sp not in alvos:
                    continue
                onde = achado.setdefault(
                    sp, {"minha": False, "grupos": [], "outros": []})
                if e_minha:
                    onde["minha"] = True
                    if titulo not in onde["grupos"]:
                        onde["grupos"].append(titulo)
                else:
                    nome = str(salvo_por or dono or "").strip() or str(dono)
                    if nome not in onde["outros"]:
                        onde["outros"].append(nome)
    return achado


def marcar_nas_linhas(linhas, pessoa: str) -> None:
    """Põe `no_lote` em cada linha da lista de Solicitações, no lugar.

    Fica aqui, e não na tela, porque a tela não pode ter regra: se um dia a
    ficha da SP quiser a mesma marca, chama esta mesma função e as duas dizem
    a mesma coisa."""
    if not linhas:
        return
    onde = onde_no_lote([l.get("id") for l in linhas], pessoa)
    if not onde:
        for linha in linhas:
            linha["no_lote"] = None
        return
    for linha in linhas:
        linha["no_lote"] = onde.get(str(linha.get("id") or ""))


# ---------------------------------------------------------------------------
# MANDAR SPs DO MEU LOTE PARA O LOTE DE OUTRA PESSOA (03/12/2026)
#
# O dono: *"quando eu estivesse no lote, eu queria encaminhar o lote para um outro
# usuário do sistema (…) selecionaria o lote, aí um botão para encaminhar para outro
# usuário, aí listaria os usuários e selecionaria e enviaria."*
#
# As marcadas entram NO TOPO do lote da outra pessoa, num grupo que diz quem mandou
# e quando — ela abre o Lote e vê. É uma CÓPIA: o meu lote fica como está, a não ser
# que se peça para tirar. Não mexe em nada da SP (planilha, Pipefy).
#
# O nome na tela é "Enviar a outro usuário", e não "Encaminhar": "Encaminhar" já é o
# do WhatsApp, na mesma barra.
# ---------------------------------------------------------------------------
def destinatarios(pessoa_atual: str) -> list[dict]:
    """Quem pode receber: cadastrado, ativo, com a tela do Lote (ou mestre), e não eu.
    `[{"chave", "nome"}]`, em ordem de nome. A chave é a mesma que guarda o lote."""
    from . import auth, usuarios
    vistos, saida = set(), []
    for u in usuarios.listar():
        if not u.get("ativo") or not (u.get("mestre") or "lote" in (u.get("telas") or [])):
            continue
        nome = auth.limpar_nome(u.get("nome") or u.get("usuario") or "")
        chave = auth.chave_pessoa(nome)
        if not chave or chave == pessoa_atual or chave in vistos:
            continue
        vistos.add(chave)
        saida.append({"chave": chave, "nome": nome})
    return sorted(saida, key=lambda d: d["nome"].lower())


def enviar_a_outro(ids, para: str, quem: str, pessoa_atual: str,
                   tirar_do_meu: bool = False) -> dict:
    """Põe `ids` no topo do lote de `para`, num grupo "Enviado por <quem> em <quando>".
    `para` tem de estar em `destinatarios` (a lista que a tela mostrou).

    SEM `ids` (07/12/2026), vai O LOTE INTEIRO, com os grupos e os títulos dele — o
    dono: *"às vezes eu tenho um lote e eu quero compartilhar com outro usuário. Aí um
    botão compartilhar (…) a pessoa recebe aquelas informações."* Cada grupo chega com
    "(de <quem>, <quando>)" no título."""
    ids = [i for i in dict.fromkeys(str(i).strip() for i in ids or []) if i.isdigit()]
    alvo = next((d for d in destinatarios(pessoa_atual) if d["chave"] == para), None)
    if alvo is None:
        raise ValueError("Escolha a pessoa na lista.")
    quando = carimbo()
    dela = ler(para)["conteudo"]
    tirados = 0
    if ids:
        titulo = f"Enviado por {quem or 'alguém'} em {quando}"
        conteudo, titulo = acrescentar_grupo(dela, ids, titulo, com_hora=False)
        quantas, grupos = len(ids), 1
    else:
        meus = [g for g in separar_grupos(ler(pessoa_atual)["conteudo"]) if g["ids"]]
        if not meus:
            raise ValueError("O seu lote está vazio — não há o que compartilhar.")
        conteudo = dela
        for g in reversed(meus):        # ao contrário: o primeiro grupo fica no topo
            titulo = f"{g['titulo'] or 'Lote'} (de {quem or 'alguém'}, {quando})"
            conteudo, _ = acrescentar_grupo(conteudo, g["ids"], titulo, com_hora=False)
        ids = [i for g in meus for i in g["ids"]]
        quantas, grupos = len(ids), len(meus)
        titulo = f"{grupos} grupo(s), com \"(de {quem or 'alguém'}, {quando})\" no título"
    salvar(conteudo, quem, para)
    if tirar_do_meu:
        meu, tirados = remover_ids(ler(pessoa_atual)["conteudo"], ids)
        salvar(meu, quem, pessoa_atual)
    return {"para": alvo["nome"], "quantas": quantas, "grupos": grupos,
            "titulo": titulo, "tirados": tirados}
