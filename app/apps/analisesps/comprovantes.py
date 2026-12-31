# -*- coding: utf-8 -*-
"""
Os comprovantes arrastados para dentro da tela.

O QUE ESTE ARQUIVO **NÃO** FAZ, e é a decisão que poupou um módulo inteiro:
dar baixa. O robô que faz isso já existe e roda em produção há meses — o
`baixabradesco` recebe o PDF, descobre a qual SP pertence, dá baixa no Omie,
marca a SP como paga na SPsBD, move o card no Pipefy e guarda o comprovante.

Hoje quem chama esse robô é um cenário do Make.com, alimentado por e-mail. O
dono pediu o caminho curto: *"eu arrasto esses comprovantes pra dentro e
dispara a automação, sem nem precisar passar pelo Make."* Então aqui há só a
porta de entrada, a divisão em levas e a MEMÓRIA do que aconteceu.

AS LEVAS DE DEZ, e o número não é chute meu: é o que o script do dono já faz
hoje, descrito por ele em 11/09/2026 — *"ele divide o PDF em dez páginas. Se eu
mandar cinquenta páginas num único PDF, ele quebra em cinco e manda um por um."*
Manter o mesmo tamanho tem uma razão a mais do que a simetria: é o tamanho de
lote que o robô já recebe há meses em produção, então não se está estreando
carga nova nele.

E A CONTA É POR PÁGINA, NÃO POR ARQUIVO. O robô trata cada página como um
comprovante separado. Cortar por quantidade de arquivos deixaria um PDF de
cinquenta páginas passar inteiro numa chamada só — exatamente o caso que as
levas existem para evitar.
"""
from __future__ import annotations

import io
import logging
import os
import re

logger = logging.getLogger("analisesps.comprovantes")

# Páginas por leva. Ver o porquê no cabeçalho.
POR_LEVA = 10

# Teto por arquivo. A instância tem 2 GB divididos com 17 módulos e já morreu
# de falta de memória em julho de 2026 — um PDF sem teto derruba o serviço
# inteiro, não só esta tela.
MAXIMO_POR_ARQUIVO = 25 * 1024 * 1024      # 25 MB
MAXIMO_DE_ARQUIVOS = 20

# Onde o PDF espera a vez. NÃO vai para o banco: ele tem 1 GB e já usa 430 MB,
# e o comprovante já é guardado pelo robô no fim do processo.
PASTA = os.getenv("ANALISESPS_PASTA_COMPROVANTES", "/tmp/analisesps_comprovantes")


class ErroDeComprovante(RuntimeError):
    """Falha com a mensagem já pronta para a tela."""


# ---------------------------------------------------------------------------
# O PDF FICA ENQUANTO PODE SER PRECISO — 02/10/2026
#
# O dono: *"sempre que coloco processar de novo o arquivo não tá mais no
# servidor, essa função funciona mesmo?"* Não funcionava: o PDF era apagado
# assim que o lote terminava — com sucesso OU COM FALHA. Justamente o lote que
# precisa de "Processar de novo" era o que já não tinha arquivo.
#
# Agora o PDF só sai do disco quando o lote termina SEM NADA a refazer. Com
# falha, ou com página não localizada, recusada, com erro ou à espera de
# validação, ele fica — por até DIAS_GUARDANDO_O_PDF dias. O limite que sobra é
# do Render: publicar ou reiniciar o serviço apaga o disco, e a tela diz isso.
# (No banco ele não vai: o banco tem 1 GB — ver PASTA.)
# ---------------------------------------------------------------------------
DIAS_GUARDANDO_O_PDF = 7
PEDEM_NOVA_TENTATIVA = {"NAO_LOCALIZADO", "PENDENTE_VALIDACAO", "RECUSADO", "ERRO",
                        "AGUARDANDO_DECISAO"}

# A cota do Google: 60 leituras por minuto. Quando estoura, espera-se o minuto
# virar e tenta-se de novo, sozinho — é o que o dono faria apertando o botão.
ESPERA_DA_COTA = 65
TENTATIVAS_NA_COTA = 3


def e_limite_de_cota(texto) -> bool:
    t = str(texto or "")
    return ("429" in t or "Quota exceeded" in t or "RESOURCE_EXHAUSTED" in t
            or "Rate Limit" in t or "rateLimitExceeded" in t)


# O erro técnico → o que a pessoa faz. O detalhe técnico continua guardado e
# aparece atrás de um clique; o que se lê primeiro é isto.
_EXPLICACOES = (
    (e_limite_de_cota,
     "O Google limitou temporariamente as leituras da planilha (excesso de "
     "acessos no mesmo minuto). Não há problema no comprovante: aguarde um ou "
     "dois minutos e clique em \"Processar de novo\"."),
    (lambda t: any(x in t for x in ("timed out", "Timeout", "timeout",
                                    "Read timed out", "ConnectTimeout")),
     "Um dos serviços (Google, Omie, Pipefy ou Dropbox) demorou demais para "
     "responder. Costuma ser momentâneo: clique em \"Processar de novo\" em "
     "alguns minutos."),
    (lambda t: any(x in t for x in ("502", "503", "504", "Bad Gateway",
                                    "Service Unavailable", "Connection reset",
                                    "Connection aborted", "ConnectionError",
                                    "Max retries exceeded")),
     "Um dos serviços (Google, Omie, Pipefy ou Dropbox) ficou fora do ar por um "
     "instante. Clique em \"Processar de novo\" em alguns minutos."),
    (lambda t: "Consumo redundante" in t or "REDUNDANT" in t.upper()
     or "bloqueada" in t.lower(),
     "O Omie bloqueou temporariamente as consultas por excesso de chamadas "
     "repetidas. Aguarde alguns minutos e clique em \"Processar de novo\"."),
)


def explicar_erro(texto) -> str:
    """O erro em linguagem de quem opera, ou "" quando não é um erro conhecido
    (aí a tela mostra o texto original, que já é a melhor informação)."""
    t = str(texto or "")
    if not t:
        return ""
    for casa, explicacao in _EXPLICACOES:
        try:
            if casa(t):
                return explicacao
        except Exception:  # noqa: BLE001
            continue
    return ""


def limpar_pdfs_antigos(dias: int = DIAS_GUARDANDO_O_PDF) -> int:
    """Apaga da pasta os PDFs com mais de `dias` dias. Devolve quantos."""
    import time
    if not os.path.isdir(PASTA):
        return 0
    limite = time.time() - dias * 86400
    apagados = 0
    for nome in os.listdir(PASTA):
        caminho = os.path.join(PASTA, nome)
        try:
            if os.path.isfile(caminho) and os.path.getmtime(caminho) < limite:
                os.remove(caminho)
                apagados += 1
        except OSError:
            logger.exception("Análise de SPs: não consegui apagar %r", caminho)
    return apagados


# ---------------------------------------------------------------------------
# Partir o PDF
# ---------------------------------------------------------------------------
def contar_paginas(conteudo: bytes) -> int:
    """Quantas páginas tem o PDF. Zero quando não dá para ler."""
    try:
        from pypdf import PdfReader
        return len(PdfReader(io.BytesIO(conteudo)).pages)
    except Exception as e:  # noqa: BLE001 — arquivo torto não pode derrubar a tela
        # `warning`, e não `exception`: soltar um arquivo que não é PDF é erro
        # de quem arrasta, não defeito do serviço. Despejar um traceback no log
        # do Render a cada foto solta faria o log de verdade sumir no meio.
        logger.warning("Análise de SPs: arquivo não parece um PDF (%s)", e)
        return 0


def quantas_levas(paginas: int, por_leva: int = POR_LEVA) -> int:
    if paginas <= 0:
        return 0
    return (paginas + por_leva - 1) // por_leva


def separar_em_levas(conteudo: bytes, por_leva: int = POR_LEVA):
    """Devolve (primeira_pagina, bytes) de cada leva, uma de cada vez.

    É GERADOR de propósito, e isso é memória: um PDF de cinquenta páginas
    montado inteiro em cinco pedaços na memória seria o arquivo duas vezes.
    Assim só existe uma leva por vez.

    A numeração devolvida é a da PÁGINA NO ARQUIVO ORIGINAL (começando em 1) —
    é o que a tela mostra, e é o que permite a pessoa achar o comprovante no
    PDF que ela mesma soltou."""
    from pypdf import PdfReader, PdfWriter

    leitor = PdfReader(io.BytesIO(conteudo))
    total = len(leitor.pages)
    for inicio in range(0, total, por_leva):
        escritor = PdfWriter()
        for n in range(inicio, min(inicio + por_leva, total)):
            escritor.add_page(leitor.pages[n])
        saco = io.BytesIO()
        escritor.write(saco)
        yield inicio + 1, saco.getvalue()


# ---------------------------------------------------------------------------
# Ler o que o robô respondeu
#
# ELE JÁ SEPARA TUDO O QUE O DONO PEDIU — "esse deu certo, esse deu errado,
# esse tem duplicidade, esse faltou aquilo". A resposta traz `resumo`,
# `duplicados`, `recusados` e um `plano` por página, com o motivo escrito.
# Isso hoje volta para o Make.com e morre lá; aqui vira linha no banco.
# ---------------------------------------------------------------------------
BAIXADO = "BAIXADO"
DUPLICADO = "DUPLICADO"
NAO_LOCALIZADO = "NAO_LOCALIZADO"
PENDENTE_VALIDACAO = "PENDENTE_VALIDACAO"
RECUSADO = "RECUSADO"
ERRO = "ERRO"
# A folha que não é comprovante — rodapé do banco, continuação (24/11/2026). O robô
# a pula desde 18/11 (`paginas_sem_pagamento` na resposta). Não pede ação.
SEM_PAGAMENTO = "SEM_PAGAMENTO"
# A página que acabou de chegar e espera a vez (21/11/2026): a linha nasce no envio
# e é trocada pelo resultado quando a leva dela volta do robô.
AGUARDANDO = "AGUARDANDO"
# A página mandada de novo pela tela (19/11/2026): o resultado está no envio novo.
# Sai das contas do que "pede ação" — senão o mesmo comprovante contaria duas vezes.
REENVIADO = "REENVIADO"
# ⚠️ O PAGAMENTO MENOR QUE A SP (24/12/2026): o robô achou a SP, leu o valor e
# PAROU. Não é erro nem falta de liberação — é uma pergunta que só uma pessoa
# responde: foi baixa parcial (o resto fica em aberto) ou o valor do título
# caiu? A linha mostra os quatro números e dois botões.
AGUARDANDO_DECISAO = "AGUARDANDO_DECISAO"

ROTULOS = {
    AGUARDANDO: "Aguardando a baixa",
    BAIXADO: "Baixado",
    DUPLICADO: "Já tinha sido baixado",
    NAO_LOCALIZADO: "Não achei a SP",
    PENDENTE_VALIDACAO: "Falta liberar antes de baixar",
    RECUSADO: "Pagamento não efetivado",
    ERRO: "Deu erro",
    REENVIADO: "Mandado de novo",
    SEM_PAGAMENTO: "Não é comprovante",
    AGUARDANDO_DECISAO: "Pagou menos que a SP — decida",
}

# A ordem em que a tela mostra: primeiro o que pede ação, por último o que
# deu certo. Quem abre a tela quer saber o que ficou de fora — o que baixou é
# o esperado.
ORDEM = [AGUARDANDO, AGUARDANDO_DECISAO, ERRO, NAO_LOCALIZADO, PENDENTE_VALIDACAO, RECUSADO,
         DUPLICADO, BAIXADO, REENVIADO, SEM_PAGAMENTO]


def _texto(v) -> str:
    return "" if v is None else str(v).strip()


# AÇÕES QUE NÃO MEXEM EM SP NENHUMA. O robô as executa direto no Omie, sem
# card e sem planilha — é transferência entre contas e movimentação avulsa. A
# baixa é real, mas dizer só "Baixado" faria quem lê procurar a SP na planilha e
# não achar. Ver a linha de FERNANDO CARVALHO em 13/09/2026, que apareceu com
# "Baixado" e SP "—".
ACOES_SEM_SP = {
    "lancar_movimentacao_omie": "lançado no Omie como movimentação avulsa",
    "lancar_movimentacao_omie_sem_sp": "lançado no Omie como transferência",
}


# ⚠️ O ROBÔ SEMPRE DISSE POR QUE NÃO BAIXOU — ERA ESTA TELA QUE JOGAVA FORA
#
# Relato do dono em 14/09/2026, com quatro páginas na mão: *"baixam na planilha
# mas não baixam no Omie. Não tem sentido. (…) Por que que não está baixando no
# sistema Omie?"* — e as quatro linhas diziam a mesma frase vazia: *"Não recebi
# confirmação do Omie para esta baixa."*
#
# A FRASE ERA NOSSA, e escondia a resposta. O robô interrompe a sequência do
# Omie em vários pontos, e em CADA UM ele escreve o motivo:
#
#     skip ......................... "Título já consta PAGO no Omie."
#     abort ........................ "Título não encontrado no Omie. Inclua o
#                                     título primeiro."
#     abort_sem_credencial ......... "As credenciais do Omie não chegaram ao
#                                     robô: falta OMIE_BWS_APP_KEY no servidor."
#     abort_apos_alterar ........... "Falha ao alterar título. Baixa cancelada."
#     abort_apos_transferencia ..... "Falha na transferência. Baixa cancelada."
#     erro_baixa ................... "Falha ao lançar pagamento no Omie."
#
# Em TODOS eles não existe um passo `baixar` com `ok`, e a leitura antiga
# devolvia "não sei" — a tela então imprimia a frase genérica e a explicação de
# verdade morria dentro do JSON. Ele ficou dois dias procurando no lugar errado
# porque a tela não contava o que já sabia.
#
# E os dois primeiros casos são OPOSTOS: "já estava pago" não é erro nenhum;
# "título não encontrado" é trabalho para ele fazer no Omie. Tratar os dois com
# a mesma frase é pior do que não dizer nada.
def _leitura_do_omie(plano: dict) -> dict:
    """O que o Omie respondeu, com o motivo que o próprio robô escreveu.

    Devolve {'estado': …, 'motivo': …}. Os estados:
      'confirmou'  — houve passo `baixar` e ele voltou ok;
      'recusou'    — houve passo `baixar` e ele falhou;
      'ja_pago'    — o título já constava PAGO (não é erro);
      'parou'      — a sequência foi interrompida antes de baixar;
      'nao_chamou' — não houve chamada nenhuma ao Omie."""
    passos = (plano.get("responses") or {}).get("omie")
    if not passos:
        return {"estado": "nao_chamou", "motivo": ""}

    def passo_de(nome):
        for p in passos:
            if _texto((p or {}).get("step")).lower() == nome:
                return p or {}
        return None

    # ⚠️ A CAMADA DE BAIXO: A FRASE DO PRÓPRIO OMIE.
    #
    # Cobrança do dono em 14/09/2026, e ela reenquadrou o problema: *"marcar a
    # planilha só depois do Omie confirmar NÃO é resolver a causa raiz. A causa
    # raiz é saber POR QUE não está baixando no Omie, porque se eu estou
    # mandando pra baixar é pra baixar."*
    #
    # Ele está certo — e a resposta sempre esteve na mão. O Omie devolve o
    # motivo em `faultstring` ("título já baixado", "conta corrente não
    # encontrada", "valor maior que o saldo do título"…), e essa frase chega
    # inteira até aqui dentro de `response.body`. O robô a resume num genérico
    # "Falha ao lançar pagamento no Omie", e a tela mostrava o resumo.
    #
    # Resumo de erro é erro perdido. Quem vai agir precisa da frase do Omie.
    def frase_do_omie(passo):
        corpo = ((passo or {}).get("response") or {}).get("body") or {}
        return (_texto(corpo.get("faultstring"))
                or _texto(corpo.get("faultcode"))
                or _texto(((passo or {}).get("response") or {}).get("raw"))[:200])

    baixas = [p for p in passos
              if _texto((p or {}).get("step")).lower() == "baixar"]
    if baixas:
        if any(((p or {}).get("response") or {}).get("ok") for p in baixas):
            return {"estado": "confirmou", "motivo": ""}
        # A FRASE DO OMIE PRIMEIRO, o resumo do robô depois. É a do Omie que
        # diz o que fazer.
        do_omie = frase_do_omie(baixas[-1])
        resumo = _texto((passo_de("erro_baixa") or {}).get("motivo"))
        return {"estado": "recusou",
                "motivo": (f"O Omie respondeu: {do_omie}" if do_omie
                           else resumo)}

    if passo_de("skip"):
        return {"estado": "ja_pago",
                "motivo": _texto((passo_de("skip") or {}).get("motivo"))}

    # Qualquer interrupção anterior à baixa. Aqui também vale a frase do Omie:
    # o passo que falhou (consultar, alterar, transferir) traz a explicação
    # dele, e o resumo do robô só diz que parou.
    for nome, anterior in (("abort_sem_credencial", ""),
                           ("abort", "consultar"),
                           ("abort_apos_alterar", "alterar_se_necessario"),
                           ("abort_apos_transferencia", "")):
        parada = passo_de(nome)
        if parada:
            do_omie = frase_do_omie(passo_de(anterior)) if anterior else ""
            resumo = _texto(parada.get("motivo"))
            return {"estado": "parou",
                    "motivo": (f"{resumo} O Omie respondeu: {do_omie}"
                               if do_omie and resumo
                               else (do_omie or resumo))}

    # Último caso: a sequência acabou sem baixar e sem um passo de parada —
    # o motivo, se houver, está no último passo que falhou.
    falhos = [p for p in passos
              if not ((p or {}).get("response") or {}).get("ok")
              and (p or {}).get("response")]
    if falhos:
        do_omie = frase_do_omie(falhos[-1])
        if do_omie:
            return {"estado": "parou",
                    "motivo": (f"O Omie respondeu, no passo "
                               f"\"{_texto(falhos[-1].get('step'))}\": "
                               f"{do_omie}")}

    return {"estado": "parou", "motivo": ""}


def _situacao_do_plano(plano: dict, ensaio: bool = False,
                       so_planilha: bool = False) -> tuple[str, str]:
    """A situação de uma página e o motivo, em português.

    O robô responde em três níveis: o `match.status` diz se achou a SP, os
    `motivos_bloqueio` dizem por que não pôde executar, e as `responses` dizem
    o que cada sistema respondeu. A tela precisa de UMA frase.

    ⚠️ "PODE EXECUTAR" NÃO É "EXECUTOU", e confundir os dois foi o defeito de
    13/09/2026: a tela lia o plano e anunciava baixa. Agora "Baixado" só sai
    quando houve execução de verdade — e quando o Omie recusou, o que aparece é
    o erro dele, não um "Baixado" por cima."""
    casamento = plano.get("match") or {}
    status = _texto(casamento.get("status")).lower()
    motivos = [_texto(m) for m in (plano.get("motivos_bloqueio") or []) if _texto(m)]
    motivo = motivos[0] if motivos else _texto(casamento.get("motivo"))
    acao = _texto(plano.get("acao"))

    if status == "nao_localizado" and acao not in ACOES_SEM_SP:
        return NAO_LOCALIZADO, motivo or "Não encontrei a SP deste comprovante."
    if status == "aguardando_decisao" or acao == "aguardando_decisao":
        return AGUARDANDO_DECISAO, (motivo or
                                    "O pagamento é menor que o valor da SP. Diga se é baixa "
                                    "parcial ou se o valor do título foi reduzido.")
    if status == "pendente_validacao":
        return PENDENTE_VALIDACAO, motivo or "A SP ainda não está liberada para baixa."
    if not plano.get("pode_executar"):
        return ERRO, motivo or "Não foi possível dar baixa."

    # O PLANO ESTAVA BOM. Agora: ele chegou a ser executado?
    if ensaio:
        return ERRO, ("O robô rodou em modo de ENSAIO e não gravou nada. "
                      "Nada foi baixado — reenvie este comprovante.")

    if so_planilha:
        # O Omie não foi chamado DE PROPÓSITO: quem diz se deu certo é a planilha.
        planilha = (plano.get("responses") or {}).get("sheets") or {}
        if planilha.get("ok"):
            return BAIXADO, ("Marcado como pago SÓ NA PLANILHA (data, comprovante e "
                             "conta) — o Omie e o card não foram mexidos, como pedido.")
        erros = "; ".join(_texto(e) for e in (planilha.get("erros") or []) if _texto(e))
        return ERRO, ("A planilha NÃO foi marcada como paga"
                      + (f": {erros}" if erros else ".")
                      + " O robô guardou a pendência na fila dele para tentar de novo.")

    omie = _leitura_do_omie(plano)

    # ⚠️ O QUE ACONTECEU COM A PLANILHA E COM O CARD, dito pelo próprio robô.
    #
    # Antes esta frase dizia "PODEM ter sido marcados", porque a planilha era
    # atualizada sem esperar o Omie — e ninguém sabia. Desde 16/09/2026 o robô
    # NÃO marca quando o Omie não confirma, e avisa que não marcou. Quando esse
    # aviso vem, a frase deixa de ser "pode ser" e passa a ser certeza.
    nao_marcou = _texto((plano.get("responses") or {}).get("nao_marcou"))
    aviso_planilha = (
        " " + nao_marcou if nao_marcou else
        " ⚠️ A planilha e o card PODEM ter sido marcados como pagos mesmo "
        "assim. Confira o título no Omie antes de reenviar.")

    if omie["estado"] == "recusou":
        return ERRO, (omie["motivo"] or "O Omie recusou a baixa.") + aviso_planilha

    if acao in ACOES_SEM_SP:
        # Baixa real, mas sem SP: dizer isso evita que ele vá procurar a SP na
        # planilha e conclua que o sistema mentiu.
        return BAIXADO, (ACOES_SEM_SP[acao].capitalize()
                         + ". Não há SP para marcar como paga na planilha.")

    # ⚠️ "JÁ ESTAVA PAGO" NÃO É ERRO, e chamar de erro faz ele reenviar um
    # comprovante que não precisa — e reenviar é o caminho para pagar duas
    # vezes. É a mesma família do "não juntar errado" da conciliação fiscal.
    if omie["estado"] == "ja_pago":
        return BAIXADO, (omie["motivo"]
                         or "O título já constava PAGO no Omie.")

    if omie["estado"] == "parou":
        return ERRO, (omie["motivo"]
                      or "A baixa parou antes de chegar ao Omie.") + aviso_planilha

    if omie["estado"] == "nao_chamou":
        return ERRO, ("O robô NÃO chegou a chamar o Omie para esta página"
                      + (f" (ação: {acao})" if acao else "")
                      + ". Nada foi baixado lá. Confira a planilha antes de "
                      "reenviar.")

    # A PLANILHA É ATUALIZADA EM SEGUNDO PLANO pelo robô, então a resposta dele
    # não diz se ela já mudou. Não se promete o que não se sabe.
    return BAIXADO, "Baixa confirmada no Omie. A planilha é atualizada logo em seguida."


# Quanto da conversa com o Omie fica guardado. Duas mil letras pegam os três
# passos com folga; o que passar disso é repetição de cabeçalho.
TETO_DA_CONVERSA = 4000


def _conversa_com_o_omie(plano: dict) -> str:
    """A sequência de passos do Omie em texto, para ler depois.

    Guarda o passo, se deu certo, e a frase que o Omie respondeu. Não guarda o
    pedido — ele tem o valor e a conta, e o que falta responder é o "por quê",
    que vem na resposta."""
    passos = ((plano or {}).get("responses") or {}).get("omie") or []
    if not passos:
        return ""

    linhas = []
    for p in passos:
        p = p or {}
        resposta = p.get("response") or {}
        corpo = resposta.get("body") or {}
        frase = (_texto(corpo.get("faultstring")) or _texto(corpo.get("faultcode"))
                 or _texto(p.get("motivo")))
        if "response" in p:
            estado = "ok" if resposta.get("ok") else "FALHOU"
            http = resposta.get("status")
            linhas.append(f"{_texto(p.get('step'))}: {estado}"
                          + (f" (HTTP {http})" if http else "")
                          + (f" — {frase}" if frase else ""))
        else:
            linhas.append(f"{_texto(p.get('step'))}: {frase}")
    return "\n".join(linhas)[:TETO_DA_CONVERSA]


def ler_resposta(resposta: dict, primeira_pagina: int = 1,
                 so_planilha: bool = False) -> list[dict]:
    """A resposta do robô virando linhas para o banco, uma por comprovante.

    `primeira_pagina` desloca a numeração: dentro da leva a página 1 é a
    primeira DAQUELA leva, e quem olha a tela precisa do número da página no
    arquivo que ele soltou."""
    resposta = resposta or {}
    linhas: list[dict] = []

    def acrescentar(situacao, bruto, motivo=""):
        recibo = (bruto or {}).get("receipt") or bruto or {}
        try:
            # Os planos trazem a página em `receipt.page`; os duplicados e os
            # recusados, em `pagina` (24/11/2026: o duplicado aparecia sem página).
            pagina = int(recibo.get("page") or (bruto or {}).get("pagina") or 0)
        except (TypeError, ValueError):
            pagina = 0
        # ⚠️ A SP VEM DE DOIS LUGARES, e a tela lia só um. Relato do dono em
        # 16/09/2026: a linha do erro mostrava "SP: —" e mandava "confira o
        # título no Omie" — sem dizer QUAL título.
        #
        # O número que o comprovante traz impresso (`id_pipefy`) só existe em
        # alguns bancos. O número que a conciliação ENCONTROU fica em
        # `match.id`, e é justamente o que interessa quando algo deu errado:
        # é por ele que se acha o título no Omie e o card no Pipefy.
        achado = (bruto or {}).get("match") or {}
        linhas.append({
            "pagina": (primeira_pagina + pagina - 1) if pagina else None,
            "situacao": situacao,
            "sp_id": (_texto(recibo.get("id_pipefy"))
                      or _texto(achado.get("id"))),
            "valor": _texto(recibo.get("valor_pago")),
            "recebedor": _texto(recibo.get("nome_recebedor"))[:120],
            "motivo": _texto(motivo)[:500],
            # ⚠️ A CONVERSA COM O OMIE, GUARDADA. Ver a migração 013 e o
            # `_conversa_com_o_omie`: enquanto a falha não deixava rastro, ela
            # era invisível — foi assim com o certificado digital, dois dias
            # antes, e a lição custou dois dias dele.
            "conversa_omie": _conversa_com_o_omie(bruto),
        })

    for item in resposta.get("duplicados") or []:
        acrescentar(DUPLICADO, item,
                    _texto(item.get("motivo"))
                    or "Este comprovante já tinha sido baixado antes.")
    for item in resposta.get("recusados") or []:
        acrescentar(RECUSADO, item,
                    _texto(item.get("motivo"))
                    or "O pagamento não consta como efetivado.")
    # ⚠️ A FOLHA QUE NÃO É COMPROVANTE (24/11/2026). Desde 18/11 o robô pula a folha
    # de rodapé ou de continuação (o boleto do Sicredi sai em duas folhas) e diz isso
    # em `paginas_sem_pagamento`. Sem ler esta lista, a página voltava sem resultado e
    # a tela a chamava de "Deu erro — o robô não devolveu resultado", com o botão de
    # baixar de novo. Rodapé não pede ação; a página SEM TEXTO nenhum (foto,
    # escaneado) pede — não vai baixar nunca sem alguém reenviar o PDF do banco.
    for item in resposta.get("paginas_sem_pagamento") or []:
        motivo = _texto((item or {}).get("motivo"))
        try:
            pagina = int((item or {}).get("pagina") or 0)
        except (TypeError, ValueError):
            pagina = 0
        linhas.append({
            "pagina": (primeira_pagina + pagina - 1) if pagina else None,
            "situacao": ERRO if "sem texto" in motivo.lower() else SEM_PAGAMENTO,
            "sp_id": "", "valor": "", "recebedor": "",
            "motivo": (motivo or "Folha sem nenhum dado de pagamento.")[:500],
            "conversa_omie": ""})
    # ⚠️ A TRAVA QUE TERIA PEGADO O DEFEITO DE 13/09/2026 NO PRIMEIRO DIA.
    # O robô devolve no corpo da resposta se rodou em ensaio. Se rodou, NADA
    # foi gravado — e nenhuma página pode ser anunciada como baixada, por mais
    # que o plano dela estivesse perfeito.
    ensaio = bool(resposta.get("modo_teste"))
    if ensaio:
        logger.error("Análise de SPs: o robô respondeu em MODO DE ENSAIO — "
                     "nenhuma baixa foi gravada. Confira o pedido enviado.")

    for plano in resposta.get("planos") or []:
        situacao, motivo = _situacao_do_plano(plano, ensaio=ensaio,
                                              so_planilha=so_planilha)
        acrescentar(situacao, plano, motivo)

    return linhas


# ---------------------------------------------------------------------------
# Guardar o arquivo até a vez dele
# ---------------------------------------------------------------------------
# O envio que é "SÓ NA PLANILHA" (01/12/2026) fica marcado no `meta`, na mesma
# transação em que o envio nasce — sem coluna nova (nada de migração). O processo
# separado lê a marca e manda o robô NÃO chamar o Omie nem o Pipefy.
META_SO_PLANILHA = "comprovantes.so_planilha.{}"

# ⚠️ A DECISÃO DA BAIXA PARCIAL (24/12/2026) viaja do mesmo jeito: marca no
# `meta`, sem coluna nova e sem migração. O comprovante de valor menor que a SP
# volta da baixa como "aguardando decisão"; a pessoa clica "Baixa parcial" ou
# "Reduzir o título" e a página é remandada com a marca, que vira
# `opcoes.decisao` no pedido ao robô. Ver `baixabradesco/parcial.py`.
META_DECISAO = "comprovantes.decisao.{}"

DECISOES_VALIDAS = ("parcial", "reduzir_titulo")


def decisao_do_lote(lote_id: int) -> str:
    from .db import consultar_um
    try:
        linha = consultar_um("SELECT valor FROM analisesps.meta WHERE chave = ?",
                             (META_DECISAO.format(int(lote_id)),))
    except Exception:  # noqa: BLE001 — sem a marca, a baixa é a de sempre
        return ""
    valor = (linha[0] if linha else "") or ""
    return valor if valor in DECISOES_VALIDAS else ""


def e_so_planilha(lote_id: int) -> bool:
    from .db import consultar_um
    try:
        linha = consultar_um("SELECT valor FROM analisesps.meta WHERE chave = ?",
                             (META_SO_PLANILHA.format(int(lote_id)),))
    except Exception:  # noqa: BLE001 — sem a marca, a baixa é a completa, como sempre
        return False
    return bool(linha and linha[0] == "1")


def guardar(conteudo: bytes, nome: str, pessoa: str, quem: str,
            so_planilha: bool = False, decisao: str = "") -> int:
    """Põe o arquivo em disco e abre o lote. Devolve o número do lote.

    O lote nasce ESPERANDO: quem faz o trabalho é o processo separado, porque
    a baixa fala com Omie, Pipefy, Sheets e Dropbox e leva minutos — dentro do
    worker ela seria morta pelo reinício do gunicorn, como já aconteceu três
    vezes com a carga da planilha (ver `executar_sync.py`)."""
    from .db import conexao

    if not conteudo:
        raise ErroDeComprovante("O arquivo chegou vazio.")
    if len(conteudo) > MAXIMO_POR_ARQUIVO:
        raise ErroDeComprovante(
            f"{nome}: são no máximo {MAXIMO_POR_ARQUIVO // (1024 * 1024)} MB "
            "por arquivo. Divida o PDF e mande em duas vezes.")

    paginas = contar_paginas(conteudo)
    if not paginas:
        raise ErroDeComprovante(
            f"{nome}: não consegui ler este PDF. Ele está protegido por senha "
            "ou veio corrompido?")

    os.makedirs(PASTA, exist_ok=True)
    with conexao() as conn:
        cur = conn.execute(
            "INSERT INTO analisesps.comprovantes_lote "
            "  (pessoa, quem, arquivo, caminho, paginas, levas, situacao) "
            "VALUES (?, ?, ?, '', ?, ?, 'ESPERANDO') RETURNING id",
            (pessoa or "", quem or "", nome[:200], paginas,
             quantas_levas(paginas)))
        lote_id = cur.fetchone()[0]
        cur.close()
        caminho = os.path.join(PASTA, f"lote-{lote_id}.pdf")
        with open(caminho, "wb") as arquivo:
            arquivo.write(conteudo)
        conn.execute(
            "UPDATE analisesps.comprovantes_lote SET caminho = ? WHERE id = ?",
            (caminho, lote_id))
        _aguardar(conn, lote_id, paginas)
        if so_planilha:
            conn.execute(
                "INSERT INTO analisesps.meta (chave, valor) VALUES (?, '1') "
                "ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor",
                (META_SO_PLANILHA.format(lote_id),))
        if decisao in DECISOES_VALIDAS:
            conn.execute(
                "INSERT INTO analisesps.meta (chave, valor) VALUES (?, ?) "
                "ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor",
                (META_DECISAO.format(lote_id), decisao))
        conn.commit()

    logger.info("Análise de SPs: comprovante %r recebido — lote %d, %d página(s), "
                "%d leva(s).", nome, lote_id, paginas, quantas_levas(paginas))
    return lote_id


def _apagar_arquivo(caminho: str) -> None:
    """O PDF sai do disco assim que o lote termina.

    O comprovante já foi guardado pelo robô no destino definitivo; o que fica
    aqui é cópia de passagem, e cópia de passagem que não é apagada vira disco
    cheio sem ninguém perceber."""
    try:
        if caminho and os.path.exists(caminho):
            os.remove(caminho)
    except OSError:
        logger.exception("Análise de SPs: não consegui apagar %r", caminho)


# ---------------------------------------------------------------------------
# O trabalho
# ---------------------------------------------------------------------------
def _mandar_com_paciencia(pedaco: bytes, nome: str, anotar, onde: str,
                          so_planilha: bool = False, decisao: str = "") -> dict:
    """`_mandar_ao_robo`, esperando o minuto virar quando o Google limita.

    O erro 429 do Google ("Quota exceeded … Read requests per minute") não diz
    nada sobre o comprovante: é a cota de leituras do minuto. Antes ele
    derrubava o lote, e a pessoa tinha de apertar "Processar de novo"; agora o
    próprio processamento espera e tenta de novo, até TENTATIVAS_NA_COTA vezes."""
    import time
    for tentativa in range(1, TENTATIVAS_NA_COTA + 1):
        try:
            return _mandar_ao_robo(pedaco, nome,
                                   **({"so_planilha": True} if so_planilha else {}),
                                   **({"decisao": decisao} if decisao else {}))
        except Exception as e:  # noqa: BLE001
            if not e_limite_de_cota(e) or tentativa == TENTATIVAS_NA_COTA:
                raise
            logger.warning("Análise de SPs: cota do Google em %s — nova tentativa "
                           "em %d s (%d/%d).", onde, ESPERA_DA_COTA, tentativa,
                           TENTATIVAS_NA_COTA)
            anotar("dando baixa nos comprovantes",
                   f"{onde}: o Google limitou as leituras; nova tentativa em "
                   f"{ESPERA_DA_COTA} s")
            time.sleep(ESPERA_DA_COTA)
    raise RuntimeError("inalcançável")


def _mandar_ao_robo(pedaco: bytes, nome: str, so_planilha: bool = False,
                    decisao: str = "") -> dict:
    """Entrega uma leva ao `baixabradesco` e devolve a resposta dele.

    CHAMADA DIRETA, e não por HTTP. O processo separado poderia falar com a
    rota `/api/baixabradesco/executar` — é o que o Make faz —, mas isso
    ocuparia uma das QUATRO threads do gunicorn por vários minutos, e elas são
    dividas com os outros 17 módulos. O pedido montado aqui é o MESMO que
    aquela rota passa adiante, então o contrato é o documentado.

    O `secret` não vai: quem autenticou foi a tela do Análise de SPs, com o
    login dela. A senha do módulo existe para quem chega de fora."""
    import base64

    from app.apps.baixabradesco.core import processar_baixabradesco

    # ⚠️ `modo_teste` VAI EXPLÍCITO, E ISSO NÃO É ZELO — É O DEFEITO DE
    # 13/09/2026.
    #
    # O robô assume **ensaio** quando o pedido não diz nada
    # (`payload.get('modo_teste', True)`). Como este pedido só mandava o
    # arquivo, TODA baixa feita por esta tela desde a estreia foi simulação: o
    # robô localizava a SP, montava o plano, respondia "dá para executar" — e
    # não escrevia em lugar nenhum. Nem Omie, nem SPsBD, nem Pipefy, nem o
    # comprovante guardado.
    #
    # A tela então dizia "Baixado", porque lia o "dá para executar" como "foi
    # feito". O dono descobriu do único jeito que dava: *"teve dois
    # comprovantes que eu acabei de encaminhar, e a resposta foi que estava
    # baixado, mas na planilha eles não ficaram como pagos."*
    #
    # AS OPÇÕES TAMBÉM VÃO ESCRITAS, pelo mesmo motivo: um padrão que muda do
    # outro lado muda o que esta tela faz, sem ninguém aqui saber.
    #
    # ⚑ O AVISO DE PAGAMENTO VAI LIGADO (09/12/2026, chat da Mensageria). Desde
    # 13/09 ia DESLIGADO, com o motivo "mandar mensagem para fornecedor é
    # efeito para fora da empresa" — e a premissa estava errada: a
    # "Informação de Pagamento" vai para QUEM PEDIU A SP (o "Responsável pela
    # Solicitação" do card) e para o requerente, gente da BWS, nunca para o
    # fornecedor. Desligada, quem pedia a SP deixou de saber que foi paga
    # quando a baixa era feita por esta tela. O dono achou pelo relato de um
    # colaborador: *"recebe msg do telegram, mas não recebe a informação de
    # pagamento das SPs"*. O canal segue o de sempre da baixa: Telegram; o
    # WhatsApp só se a variável NOTIFICAR_WHATSAPP estiver ligada no Render.
    pedido = {
        "attachments": [{
            "filename": nome,
            "base64": base64.b64encode(pedaco).decode("ascii"),
        }],
        "modo_teste": False,
        "opcoes": {
            # SÓ NA PLANILHA (01/12/2026): o Omie já baixou; o robô grava a SPsBD
            # (Pago, data, comprovante, conta) e arquiva o comprovante, sem chamar
            # o Omie nem mexer no card.
            "executar_omie": not so_planilha,
            "atualizar_spsbd": True,
            "atualizar_pipefy": not so_planilha,
            "salvar_comprovante": True,
            "enviar_whatsapp": True,
            # BAIXA PARCIAL / REDUÇÃO DO TÍTULO (24/12/2026): vazio é o de
            # sempre. Com valor, o robô executa o que a pessoa decidiu ao ver os
            # números na tela.
            "decisao": decisao if decisao in DECISOES_VALIDAS else "",
        },
    }
    return processar_baixabradesco(pedido) or {}


# ---------------------------------------------------------------------------
# A LINHA NASCE NO ENVIO (21/11/2026)
#
# O dono: *"quando você anexa o comprovante e coloca mandar para a baixa (…) ele
# meio que some (…) e desaparece qualquer informação. Aí depois que é baixado ou
# não é baixado, é que ele é listado na tabela (…) a gente fica na dúvida, foi,
# não foi (…) o ideal era que na hora que mandasse para a baixa, ele já
# alimentasse a tabela e ficasse aguardando a baixa."*
#
# Cada página entra na lista no momento do envio, como "Aguardando a baixa". Quando
# a leva dela volta do robô, as linhas DAQUELAS páginas são trocadas pelo resultado
# (o que também evita a linha dobrada quando um envio parado é retomado do
# começo). Página que o robô não devolveu, ou que ficou para trás num envio que
# parou, não fica "aguardando" para sempre: vira "Deu erro", dizendo por quê, e
# pode ser baixada de novo.
# ---------------------------------------------------------------------------
def _aguardar(conn, lote_id: int, paginas: int) -> None:
    for pagina in range(1, int(paginas or 0) + 1):
        conn.execute("INSERT INTO analisesps.comprovantes_item "
                     "  (lote_id, pagina, situacao, motivo) VALUES (?, ?, ?, ?)",
                     (int(lote_id), pagina, AGUARDANDO, "Na fila para a baixa."))


def _encerrar_aguardando(lote_id: int, motivo: str) -> int:
    """As páginas que ficaram aguardando viram "Deu erro", com o motivo."""
    from .db import conexao
    with conexao() as conn:
        cur = conn.execute(
            "UPDATE analisesps.comprovantes_item SET situacao = ?, motivo = ? "
            " WHERE lote_id = ? AND situacao = ?",
            (ERRO, str(motivo or "")[:500], int(lote_id), AGUARDANDO))
        n = cur.rowcount or 0
        cur.close()
        conn.commit()
    return n


def _gravar_itens(conn, lote_id: int, linhas: list) -> None:
    """Grava as linhas de uma leva.

    ⚠️ SEM A COLUNA NOVA, GRAVA SEM ELA — e isto é a correção de um defeito meu,
    relatado pelo dono em 16/09/2026 com o lote inteiro recusado:

        column "conversa_omie" of relation "comprovantes_item" does not exist

    A coluna nasce na migração 013, e **o código sobe para o Render antes de
    alguém apertar "Aplicar atualizações do banco"**. Nessa janela, todo
    comprovante arrastado falhava por inteiro — não é que ficasse sem a conversa
    do Omie: a baixa não acontecia.

    A LEITURA já tinha essa proteção; a GRAVAÇÃO não. É a regra do `CLAUDE.md`
    que eu mesmo quebrei, e ela vale para os dois lados: enquanto a migração não
    for aplicada, o sistema tem de funcionar **sem** a coluna, perdendo só o que
    ela guarda."""
    from .db import tem_coluna

    tem_conversa = tem_coluna("comprovantes_item", "conversa_omie")
    for linha in linhas:
        if tem_conversa:
            conn.execute(
                "INSERT INTO analisesps.comprovantes_item "
                "  (lote_id, pagina, situacao, sp_id, valor, recebedor, motivo, "
                "   conversa_omie) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (lote_id, linha.get("pagina"), linha.get("situacao", ""),
                 linha.get("sp_id", ""), linha.get("valor", ""),
                 linha.get("recebedor", ""), linha.get("motivo", ""),
                 linha.get("conversa_omie", "")))
        else:
            conn.execute(
                "INSERT INTO analisesps.comprovantes_item "
                "  (lote_id, pagina, situacao, sp_id, valor, recebedor, motivo) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (lote_id, linha.get("pagina"), linha.get("situacao", ""),
                 linha.get("sp_id", ""), linha.get("valor", ""),
                 linha.get("recebedor", ""), linha.get("motivo", "")))
    conn.commit()


def processar_um(lote_id: int, anotar=None) -> dict:
    """Processa um lote inteiro, leva por leva, gravando o que sai de cada uma.

    GRAVA A CADA LEVA, e não no fim. Se o serviço reiniciar no meio de um PDF
    de cinquenta páginas, as quatro primeiras levas já estão no banco e a
    pessoa vê o que baixou. Guardar tudo para o fim perderia as cinco."""
    from .db import conexao

    anotar = anotar or (lambda *a, **k: None)

    with conexao() as conn:
        cur = conn.execute(
            "SELECT arquivo, caminho, paginas, levas FROM "
            " analisesps.comprovantes_lote WHERE id = ?", (lote_id,))
        linha = cur.fetchone()
        cur.close()
        if not linha:
            return {"ok": False, "erro": "Lote não encontrado."}
        conn.execute(
            "UPDATE analisesps.comprovantes_lote SET situacao = 'RODANDO' "
            " WHERE id = ?", (lote_id,))
        conn.commit()

    nome, caminho, paginas, levas = linha[0], linha[1], linha[2], linha[3]

    try:
        with open(caminho, "rb") as arquivo:
            conteudo = arquivo.read()
    except OSError as e:
        # O contêiner reinicia e leva o disco junto. Dizer isso é melhor do
        # que deixar o lote "rodando" para sempre.
        with conexao() as conn:
            conn.execute(
                "UPDATE analisesps.comprovantes_lote SET situacao = 'FALHOU', "
                "  erro = ?, terminado_em = now() WHERE id = ?",
                ("O arquivo não está mais no servidor (o serviço reiniciou "
                 "antes de processar). Arraste o PDF de novo — o que já tiver "
                 "sido baixado não baixa duas vezes.", lote_id))
            conn.commit()
        logger.warning("Análise de SPs: lote %d sem arquivo (%s).", lote_id, e)
        _encerrar_aguardando(lote_id, "O arquivo não está mais no servidor (o serviço "
                             "reiniciou antes de processar). Arraste o PDF de novo.")
        return {"ok": False, "erro": "arquivo sumiu"}

    feitas, contagem = 0, {}
    so_planilha = e_so_planilha(lote_id)
    decisao = decisao_do_lote(lote_id)
    try:
        for primeira, pedaco in separar_em_levas(conteudo):
            anotar("dando baixa nos comprovantes",
                   f"{nome}: leva {feitas + 1} de {levas}")
            # A opção só vai quando é "só na planilha" ou quando alguém decidiu
            # a baixa parcial/redução: a baixa completa segue exatamente o
            # caminho de sempre.
            resposta = _mandar_com_paciencia(pedaco, nome, anotar,
                                             f"{nome}: leva {feitas + 1} de {levas}",
                                             **({"so_planilha": True} if so_planilha else {}),
                                             **({"decisao": decisao} if decisao else {}))
            itens = ler_resposta(resposta, primeira, so_planilha=so_planilha)
            ultima = min(primeira + POR_LEVA - 1, int(paginas or 0) or primeira)
            with conexao() as conn:
                # As linhas destas páginas (o "aguardando", ou o resultado de uma
                # rodada anterior que parou no meio) dão lugar ao resultado.
                conn.execute("DELETE FROM analisesps.comprovantes_item "
                             " WHERE lote_id = ? AND pagina BETWEEN ? AND ?",
                             (lote_id, primeira, ultima))
                # Página da leva que o robô não devolveu não some da lista: vira
                # erro, dizendo isso (a não ser que ele tenha devolvido linhas sem
                # o número da página, que então são elas).
                devolvidas = {i["pagina"] for i in itens if i.get("pagina")}
                sem_numero = sum(1 for i in itens if not i.get("pagina"))
                faltam = [n for n in range(primeira, ultima + 1) if n not in devolvidas]
                if len(faltam) > sem_numero:
                    itens = itens + [{"pagina": n, "situacao": ERRO, "motivo": (
                        "O robô não devolveu resultado para esta página. Use "
                        "\"Baixar de novo\".")} for n in faltam]
                _gravar_itens(conn, lote_id, itens)
                feitas += 1
                conn.execute(
                    "UPDATE analisesps.comprovantes_lote SET levas_feitas = ? "
                    " WHERE id = ?", (feitas, lote_id))
                conn.commit()
            for item in itens:
                contagem[item["situacao"]] = contagem.get(item["situacao"], 0) + 1
    except Exception as e:  # noqa: BLE001 — a falha tem de aparecer na tela
        logger.exception("Análise de SPs: falhou o lote %d de comprovantes", lote_id)
        with conexao() as conn:
            conn.execute(
                "UPDATE analisesps.comprovantes_lote SET situacao = 'FALHOU', "
                "  erro = ?, terminado_em = now() WHERE id = ?",
                (str(e)[:1000], lote_id))
            conn.commit()
        # ⚠️ O PDF FICA: é este lote que vai precisar de "Processar de novo".
        _encerrar_aguardando(lote_id, "O envio parou antes de chegar a esta página: "
                             + (explicar_erro(str(e)) or str(e))[:300])
        guardar_paginas_no_drive(lote_id, conteudo)
        guardar_inteiro_no_drive(lote_id, conteudo)
        return {"ok": False, "erro": str(e), "levas_feitas": feitas}

    with conexao() as conn:
        conn.execute(
            "UPDATE analisesps.comprovantes_lote SET situacao = 'PRONTO', "
            "  terminado_em = now() WHERE id = ?", (lote_id,))
        conn.commit()
    if _encerrar_aguardando(lote_id, "O robô não devolveu resultado para esta página. "
                            "Use \"Baixar de novo\"."):
        contagem[ERRO] = contagem.get(ERRO, 0) + 1
    # O que não baixou vai para o Drive ANTES de o PDF poder sair do disco — e o PDF
    # inteiro também (02/12/2026), para a página baixada poder ser vista e refeita.
    guardar_paginas_no_drive(lote_id, conteudo)
    guardar_inteiro_no_drive(lote_id, conteudo)
    # Só sai do disco quando não sobrou nada a refazer.
    if not any(contagem.get(s) for s in PEDEM_NOVA_TENTATIVA):
        _apagar_arquivo(caminho)
    limpar_pdfs_antigos()

    logger.info("Análise de SPs: lote %d pronto — %s.", lote_id,
                ", ".join(f"{ROTULOS.get(s, s)}: {q}"
                          for s, q in contagem.items()) or "nada")
    return {"ok": True, "paginas": paginas, "contagem": contagem}


# Quanto tempo sem terminar até um lote ser considerado abandonado. Um PDF de
# cinquenta páginas leva poucos minutos; quinze é folgado.
MINUTOS_PARA_ABANDONADO = 15


def destravar_parados(minutos: int = MINUTOS_PARA_ABANDONADO) -> dict:
    """Devolve à fila os lotes que começaram e pararam no meio.

    ⚠️ ISTO É O QUE FALTAVA NO BOTÃO "Retomar a fila agora". Relato do dono em
    16/09/2026: *"clico nele e nada acontece"*.

    E não acontecia mesmo: retomar só pegava lote em ESPERANDO, e o lote dele
    estava em RODANDO — o processo tinha começado e morrido no meio (o serviço
    do Render reinicia de tempos em tempos). Um lote em RODANDO ficava assim
    PARA SEMPRE: nenhum processo o retomava, e nenhum botão o alcançava.

    Dois destinos, conforme o arquivo ainda exista:

      - **arquivo no disco** → volta para ESPERANDO e é reprocessado. O que já
        baixou no Omie é reconhecido como duplicado e não baixa duas vezes.
      - **arquivo sumiu** (o contêiner reiniciou e levou o disco) → é marcado
        como FALHOU, dizendo que o PDF precisa ser arrastado de novo. Deixar em
        RODANDO seria mentir que ainda está trabalhando."""
    import os

    from .db import conexao, consultar

    # ⚠️ ESPERANDO ENTRA JUNTO DESDE 17/09/2026, e é o aviso que não saía.
    #
    # Relato do dono: *"uma coisa que está aparecendo lá e não sai, é um
    # retomar fila. Não sei por que está com aquela pendência e está assim."*
    #
    # O aviso da tela acende para lote parado em ESPERANDO **ou** em RODANDO
    # (ver `parece_parado`), mas o destravamento só alcançava RODANDO. Um lote
    # que ficou em ESPERANDO sem o PDF no disco — o contêiner reiniciou entre o
    # envio e o processamento — era escolhido pela fila a cada rodada, falhava
    # ao abrir o arquivo, e **o aviso acendia de novo na rodada seguinte, para
    # sempre**. O botão fazia o que devia; era a lista que nunca esvaziava.
    #
    # As duas situações levam ao mesmo lugar: com arquivo, volta para a fila;
    # sem arquivo, é encerrado dizendo isso. O que não pode é ficar preso.
    try:
        parados = consultar(
            "SELECT id, caminho, arquivo FROM analisesps.comprovantes_lote "
            " WHERE situacao IN ('RODANDO', 'ESPERANDO') "
            "   AND recebido_em < now() - (? || ' minutes')::interval "
            " ORDER BY id", (str(int(minutos)),))
    except Exception:  # noqa: BLE001 — banco fora do ar
        logger.exception("Análise de SPs: não consegui procurar lotes parados")
        return {"devolvidos": 0, "sem_arquivo": 0}

    devolvidos, sem_arquivo = 0, 0
    for lote_id, caminho, nome in parados:
        existe = bool(caminho) and os.path.exists(caminho)
        with conexao() as conn:
            if existe:
                conn.execute(
                    "UPDATE analisesps.comprovantes_lote "
                    "   SET situacao = 'ESPERANDO' WHERE id = ?", (lote_id,))
                devolvidos += 1
            else:
                conn.execute(
                    "UPDATE analisesps.comprovantes_lote SET situacao = 'FALHOU', "
                    "  erro = ?, terminado_em = now() WHERE id = ?",
                    ("O processamento parou no meio e o arquivo não está mais "
                     "no servidor (o serviço reiniciou). Arraste o PDF de novo "
                     "— o que já tiver sido baixado não baixa duas vezes.",
                     lote_id))
                sem_arquivo += 1
            conn.commit()
        logger.warning("Análise de SPs: lote %s (%s) estava parado — %s.",
                       lote_id, nome,
                       "devolvido à fila" if existe else "sem arquivo, falhou")
    return {"devolvidos": devolvidos, "sem_arquivo": sem_arquivo}


def reprocessar_lote(lote_id: int) -> dict:
    """Devolve UM lote à fila, para ser processado de novo do começo.

    Pedido do dono em 17/09/2026: *"às vezes os comprovantes não baixam por
    algum motivo. Eu queria, a partir da tela, poder reenviar um comprovante.
    (…) permitir o reenvio de algo que a gente não baixou. Opa, esqueci algum
    detalhe — o título não está no [Omie]."*

    É o caso de todo dia: o comprovante não baixa porque o título ainda não
    existe no Omie, ou está faltando um dado no card. A pessoa conserta **lá** e
    quer tentar de novo — sem ter de achar o PDF e arrastar outra vez.

    ⚠️ OS ITENS ANTIGOS SÃO APAGADOS, e isto não é detalhe: eles são gravados
    com INSERT simples, sem chave única (`comprovantes_item`). Reprocessar sem
    limpar mostraria **cada página duas vezes** na tela — e quem olhasse
    concluiria que o comprovante foi baixado em dobro. O que foi baixado no
    Omie continua baixado: ele é reconhecido como duplicado e não baixa de
    novo. É a mesma promessa que o botão "Retomar a fila" já faz.

    ⚠️ SEM O PDF NÃO HÁ O QUE REPROCESSAR. O contêiner do Render reinicia e
    leva o disco junto. Nesse caso o lote é encerrado dizendo isso, em vez de
    voltar para uma fila onde ele falharia de novo a cada rodada."""
    import os

    from .db import conexao, consultar_um

    try:
        linha = consultar_um(
            "SELECT arquivo, caminho, situacao FROM analisesps.comprovantes_lote "
            " WHERE id = ?", (int(lote_id),))
    except Exception:  # noqa: BLE001 — banco fora do ar
        logger.exception("Análise de SPs: não consegui ler o lote %s", lote_id)
        return {"ok": False, "erro": "Não consegui falar com o banco agora."}
    if not linha:
        return {"ok": False, "erro": "Este lote não existe mais."}

    nome, caminho, situacao = linha[0], linha[1], linha[2]
    if not (caminho and os.path.exists(caminho)):
        with conexao() as conn:
            conn.execute(
                "UPDATE analisesps.comprovantes_lote SET situacao = 'FALHOU', "
                "  erro = ?, terminado_em = now() WHERE id = ?",
                ("O PDF não está mais no servidor: o sistema foi publicado ou "
                 "reiniciado depois do envio (o que apaga os arquivos "
                 "temporários), ou o envio tem mais de "
                 f"{DIAS_GUARDANDO_O_PDF} dias. Arraste o arquivo de novo; o que "
                 "já baixou no Omie não baixa duas vezes.", int(lote_id)))
            conn.commit()
        return {"ok": False, "arquivo": nome, "sem_arquivo": True,
                "erro": ("O PDF de %s não está mais no servidor. Arraste o "
                         "arquivo de novo — o que já baixou não baixa duas "
                         "vezes." % (nome or "este lote"))}

    with conexao() as conn:
        # ⚠️ Primeiro os itens, depois o lote: o inverso deixaria a tela um
        # instante com o lote "esperando" e as linhas velhas ainda ali.
        conn.execute("DELETE FROM analisesps.comprovantes_item "
                     " WHERE lote_id = ?", (int(lote_id),))
        paginas_ = consultar_um("SELECT paginas FROM analisesps.comprovantes_lote "
                                " WHERE id = ?", (int(lote_id),))
        _aguardar(conn, int(lote_id), int((paginas_ or [0])[0] or 0))
        conn.execute(
            "UPDATE analisesps.comprovantes_lote "
            "   SET situacao = 'ESPERANDO', levas_feitas = 0, erro = '', "
            "       terminado_em = NULL "
            " WHERE id = ?", (int(lote_id),))
        conn.commit()
    logger.info("Análise de SPs: lote %s (%r) voltou para a fila — estava %s.",
                lote_id, nome, situacao)
    return {"ok": True, "arquivo": nome, "situacao_anterior": situacao}


# ---------------------------------------------------------------------------
# O DESEMPATE ENTRE ARQUIVOS (09/10/2026)
#
# O dono: *"dois comprovantes de mesmo valor do mesmo dia (…) a regra na baixa
# é: entrando os dois no mesmo arquivo, baixa um em cada SP. Mas os comprovantes
# são gerados de forma individualizada — os do Sicredi eu mando separados — e
# aí não baixa (…) teria que chegar no BaixaBradesco como um lote."*
#
# O robô só desempata o que chega NO MESMO ENVIO (`baixabradesco.core.
# resolver_empates_do_lote` — "dois comprovantes em PDFs separados não se
# encontram"). E daqui cada arquivo, e cada leva de 10 páginas, é um envio.
# Então, no fim da rodada: as páginas que voltaram PENDENTES com o MESMO VALOR,
# vindas de envios diferentes, são juntadas num PDF só e mandadas de novo. As
# travas do robô continuam valendo (mesma quantidade dos dois lados,
# comprovantes comprovadamente diferentes) — aqui só se junta, não se decide.
# ---------------------------------------------------------------------------
JANELA_DO_DESEMPATE_HORAS = 24
MAX_PAGINAS_NO_DESEMPATE = 20


def _valor_chave(valor) -> str:
    from .formatos import para_numero
    numero = para_numero(valor)
    return f"{numero:.2f}" if numero is not None else ""


def grupos_para_desempate(itens: list, da_rodada: set) -> list:
    """Dos pendentes, os grupos de MESMO VALOR que vieram de envios diferentes
    (lote ou leva) e que têm ao menos uma página desta rodada. `itens`:
    [{id, lote_id, pagina, valor}]."""
    por_valor: dict = {}
    for item in itens:
        chave = _valor_chave(item.get("valor"))
        if chave and item.get("pagina"):
            por_valor.setdefault(chave, []).append(item)
    grupos = []
    for chave, grupo in sorted(por_valor.items()):
        envios = {(i["lote_id"], (i["pagina"] - 1) // POR_LEVA) for i in grupo}
        if len(grupo) < 2 or len(envios) < 2:
            continue      # sozinho, ou já foram juntos e o robô não desempatou
        if not any(i["lote_id"] in da_rodada for i in grupo):
            continue      # empate antigo, já tentado: não insiste a cada rodada
        grupos.append(sorted(grupo, key=lambda i: (i["lote_id"], i["pagina"]))
                      [:MAX_PAGINAS_NO_DESEMPATE])
    return grupos


def desempatar(da_rodada, anotar=None) -> dict:
    """Junta e reenvia os pendentes de mesmo valor que estavam em envios
    diferentes. Nunca derruba a rodada: falha aqui deixa tudo como estava."""
    import os
    from pypdf import PdfReader, PdfWriter
    from .db import conexao, consultar

    anotar = anotar or (lambda *a, **k: None)
    da_rodada = {int(i) for i in (da_rodada or [])}
    if not da_rodada:
        return {"grupos": 0, "resolvidos": 0}
    try:
        linhas = consultar(
            "SELECT i.id, i.lote_id, i.pagina, i.valor, l.caminho "
            "  FROM analisesps.comprovantes_item i "
            "  JOIN analisesps.comprovantes_lote l ON l.id = i.lote_id "
            " WHERE i.situacao = ? AND l.recebido_em > now() - (? || ' hours')::interval",
            (PENDENTE_VALIDACAO, str(JANELA_DO_DESEMPATE_HORAS)))
    except Exception:  # noqa: BLE001
        logger.exception("Análise de SPs: não consegui procurar empates")
        return {"grupos": 0, "resolvidos": 0}
    itens = [{"id": i, "lote_id": l, "pagina": p, "valor": v, "caminho": c}
             for i, l, p, v, c in linhas if c and os.path.exists(c)]
    resolvidos, grupos = 0, grupos_para_desempate(itens, da_rodada)
    for grupo in grupos:
        try:
            escritor, leitores = PdfWriter(), {}
            for item in grupo:
                if item["caminho"] not in leitores:
                    leitores[item["caminho"]] = PdfReader(item["caminho"])
                escritor.add_page(leitores[item["caminho"]].pages[item["pagina"] - 1])
            saida = io.BytesIO()
            escritor.write(saida)
            onde = f"desempate de {len(grupo)} comprovante(s) de R$ {grupo[0]['valor']}"
            anotar("dando baixa nos comprovantes", onde)
            resposta = _mandar_com_paciencia(saida.getvalue(), "desempate.pdf", anotar, onde)
            novas = ler_resposta(resposta, 1)
        except Exception:  # noqa: BLE001 — o empate fica como estava, com o motivo de antes
            logger.exception("Análise de SPs: falhou o desempate de %s", grupo)
            continue
        juntos = ", ".join(f"{i['lote_id']}/p.{i['pagina']}" for i in grupo)
        with conexao() as conn:
            for nova in novas:
                pagina = nova.get("pagina")
                if not pagina or pagina > len(grupo):
                    continue
                alvo = grupo[pagina - 1]
                conn.execute(
                    "UPDATE analisesps.comprovantes_item SET situacao = ?, sp_id = ?, "
                    "  recebedor = ?, motivo = ? WHERE id = ?",
                    (nova.get("situacao", ""), nova.get("sp_id", ""),
                     nova.get("recebedor", ""),
                     ("Reenviado junto com os outros de mesmo valor, de outros "
                      f"arquivos ({len(grupo)} páginas). "
                      + (nova.get("motivo") or ""))[:500], alvo["id"]))
                if nova.get("situacao") == BAIXADO:
                    resolvidos += 1
            conn.commit()
        logger.info("Análise de SPs: desempate de %d página(s) (%s) — %d baixada(s).",
                    len(grupo), juntos, resolvidos)
    return {"grupos": len(grupos), "resolvidos": resolvidos}


def processar_pendentes(anotar=None) -> dict:
    """Drena a fila de lotes ESPERANDO. É o que o processo separado chama.

    ⚠️ ANTES DE DRENAR, DESTRAVA O QUE FICOU PELO CAMINHO. Sem isto, um lote
    que morreu no meio nunca mais era tocado por ninguém."""
    from .db import consultar

    destravados = destravar_parados()

    esperando = consultar(
        "SELECT id FROM analisesps.comprovantes_lote "
        " WHERE situacao = 'ESPERANDO' ORDER BY id")
    feitos, falhas = 0, 0
    for (lote_id,) in esperando:
        resultado = processar_um(lote_id, anotar)
        if resultado.get("ok"):
            feitos += 1
        else:
            falhas += 1
    # Os pendentes de mesmo valor que ficaram em envios separados (09/10/2026).
    desempate = desempatar([lote_id for (lote_id,) in esperando], anotar)
    return {"lotes": feitos, "falhas": falhas,
            "destravados": destravados["devolvidos"],
            "sem_arquivo": destravados["sem_arquivo"],
            "desempatados": desempate["resolvidos"]}


# ---------------------------------------------------------------------------
# A PÁGINA QUE NÃO BAIXOU VAI PARA O DRIVE (18/11/2026)
#
# O dono: *"os comprovantes que não foram baixados, eu acho que eles deveriam
# ficar salvos no Google Drive, até para depois eu posterior analisar que
# comprovante foi aquele, para eu entender por que ele não baixou, se há alguma
# regra que não existe ainda."*
#
# O PDF do envio vive no disco do servidor, que some a cada publicação. No fim do
# processamento, cada página que PEDE NOVA TENTATIVA (não achei a SP, falta
# liberar, pagamento não efetivado, erro) é recortada e sobe para a subpasta
# "Comprovantes não baixados" da pasta do Drive configurada (a mesma dos arquivos
# da folha). O link fica no lote, por página (migração 057) — "Processar de novo"
# não perde a cópia nem a envia de novo.
#
# Custo: 3 chamadas ao Drive por página que não baixou (criar, gravar, liberar o
# link), mais 1 busca da subpasta por lote. Página que baixou não custa nada.
# Nunca derruba a baixa: falha no Drive vira linha de log.
# ---------------------------------------------------------------------------
PASTA_NO_DRIVE = "Comprovantes não baixados"


def paginas_no_drive(lote_id: int) -> dict:
    """`{pagina (int): link}` das páginas deste lote copiadas para o Drive."""
    import json
    from .db import consultar_um
    try:
        linha = consultar_um("SELECT paginas_no_drive FROM analisesps.comprovantes_lote "
                             " WHERE id = ?", (int(lote_id),))
        dado = json.loads(linha[0]) if linha and linha[0] else {}
    except Exception:  # noqa: BLE001 — migração 057 ainda não aplicada
        return {}
    return {int(k): v for k, v in (dado or {}).items() if str(k).isdigit() and v}


# ---------------------------------------------------------------------------
# O PDF INTEIRO DE CADA ENVIO, NO DRIVE (02/12/2026)
#
# O dono, com um comprovante baixado no Omie e não na planilha: *"eu não consigo
# selecionar ele para poder baixar na planilha (…) não tem botão nenhum"*. A página
# BAIXADA não ficava em lugar nenhum: o PDF sai do servidor assim que nada pede nova
# tentativa (e o Render apaga o disco a cada reinício), e o Drive só recebia as
# páginas que NÃO baixaram. Agora cada envio deixa UMA cópia do PDF inteiro no Drive
# (uma subida por envio, não uma por página): qualquer página dele pode ser vista e
# mandada de novo — inclusive a baixa só na planilha.
# ---------------------------------------------------------------------------
PASTA_DOS_ENVIOS_NO_DRIVE = "Comprovantes enviados"


def _drive_do_lote(lote_id: int) -> dict:
    """O que está guardado no Drive deste envio, cru: `{"1": link, …, "inteiro": link}`."""
    import json
    from .db import consultar_um
    try:
        linha = consultar_um("SELECT paginas_no_drive FROM analisesps.comprovantes_lote "
                             " WHERE id = ?", (int(lote_id),))
        return json.loads(linha[0]) if linha and linha[0] else {}
    except Exception:  # noqa: BLE001 — migração 057 ainda não aplicada
        return {}


def _gravar_drive_do_lote(lote_id: int, mudancas: dict) -> None:
    """Junta `mudancas` ao que já está guardado — as páginas e o inteiro convivem."""
    import json
    from .db import conexao
    atual = _drive_do_lote(lote_id)
    atual.update({str(k): v for k, v in mudancas.items()})
    with conexao() as conn:
        conn.execute("UPDATE analisesps.comprovantes_lote SET paginas_no_drive = ? "
                     " WHERE id = ?", (json.dumps(atual), int(lote_id)))
        conn.commit()


def inteiro_no_drive(lote_id: int) -> str:
    return str(_drive_do_lote(lote_id).get("inteiro") or "")


def guardar_inteiro_no_drive(lote_id: int, conteudo: bytes | None = None) -> str:
    """Sobe o PDF inteiro do envio ao Drive, uma vez. Devolve o link ('' se não deu).
    Nunca levanta erro: a baixa já terminou, isto é a garantia de poder refazer."""
    from .db import consultar_um
    try:
        ja = inteiro_no_drive(lote_id)
        if ja:
            return ja
        lote = consultar_um("SELECT arquivo, caminho, recebido_em "
                            "  FROM analisesps.comprovantes_lote WHERE id = ?",
                            (int(lote_id),))
        if not lote:
            return ""
        if conteudo is None:
            with open(lote[1], "rb") as arquivo:
                conteudo = arquivo.read()
        from . import drive
        from .beevale import pasta_do_drive
        pasta, _ = pasta_do_drive()
        if not pasta:
            return ""
        destino = drive.pasta_filha(pasta, PASTA_DOS_ENVIOS_NO_DRIVE)
        quando = lote[2].strftime("%Y-%m-%d") if hasattr(lote[2], "strftime") else ""
        base = os.path.splitext(os.path.basename(lote[0] or f"lote {lote_id}"))[0][:80]
        subido = drive.subir_arquivo(conteudo, f"{quando} - {base} - lote {lote_id}.pdf",
                                     destino, mime="application/pdf")
        _gravar_drive_do_lote(lote_id, {"inteiro": subido["link"]})
        return subido["link"]
    except Exception:  # noqa: BLE001
        logger.exception("Comprovantes: o PDF inteiro do lote %s não subiu ao Drive", lote_id)
        return ""


def pagina_para_ver(lote_id: int, pagina: int) -> bytes:
    """A página, de onde ela estiver: o servidor, a cópia da página no Drive, ou o
    PDF inteiro no Drive."""
    return _bytes_da_pagina(lote_id, pagina, paginas_no_drive(lote_id),
                            inteiro_no_drive(lote_id))


def recortar_pagina(conteudo: bytes, pagina: int) -> bytes:
    """A página `pagina` (1, 2, …) do PDF, sozinha num PDF."""
    from pypdf import PdfReader, PdfWriter
    leitor = PdfReader(io.BytesIO(conteudo))
    if not 1 <= int(pagina) <= len(leitor.pages):
        raise ErroDeComprovante(f"O PDF não tem a página {pagina}.")
    escritor = PdfWriter()
    escritor.add_page(leitor.pages[int(pagina) - 1])
    saida = io.BytesIO()
    escritor.write(saida)
    return saida.getvalue()


def guardar_paginas_no_drive(lote_id: int, conteudo: bytes | None = None) -> dict:
    """Copia para o Drive as páginas deste lote que não baixaram e ainda não estão
    lá. Devolve `{"guardadas": n, "falhas": [...]}`; nunca levanta erro."""
    import json
    from .db import conexao, consultar, consultar_um
    saida = {"guardadas": 0, "falhas": []}
    try:
        ja = paginas_no_drive(lote_id)
        marcas = ",".join(["?"] * len(PEDEM_NOVA_TENTATIVA))
        faltam = sorted({int(p) for (p,) in consultar(
            "SELECT DISTINCT pagina FROM analisesps.comprovantes_item "
            f" WHERE lote_id = ? AND pagina IS NOT NULL AND situacao IN ({marcas})",
            (int(lote_id), *sorted(PEDEM_NOVA_TENTATIVA)))} - set(ja))
        if not faltam:
            return saida
        lote = consultar_um("SELECT arquivo, caminho, recebido_em "
                            "  FROM analisesps.comprovantes_lote WHERE id = ?",
                            (int(lote_id),))
        if not lote:
            return saida
        if conteudo is None:
            with open(lote[1], "rb") as arquivo:
                conteudo = arquivo.read()
        from . import drive
        from .beevale import pasta_do_drive
        pasta, _ = pasta_do_drive()
        if not pasta:
            saida["falhas"].append("a pasta do Drive não está configurada")
            return saida
        destino = drive.pasta_filha(pasta, PASTA_NO_DRIVE)
    except Exception as e:  # noqa: BLE001 — a baixa já terminou; isto é extra
        logger.exception("Comprovantes: não consegui preparar a cópia no Drive do lote %s",
                         lote_id)
        saida["falhas"].append(str(e)[:200])
        return saida
    quando = lote[2].strftime("%Y-%m-%d") if hasattr(lote[2], "strftime") else ""
    base = os.path.splitext(os.path.basename(lote[0] or f"lote {lote_id}"))[0][:80]
    for pagina in faltam:
        try:
            subido = drive.subir_arquivo(
                recortar_pagina(conteudo, pagina),
                f"{quando} - {base} - pág {pagina} - lote {lote_id}.pdf", destino,
                mime="application/pdf")
        except Exception as e:  # noqa: BLE001
            logger.exception("Comprovantes: a página %s do lote %s não subiu ao Drive",
                             pagina, lote_id)
            saida["falhas"].append(f"página {pagina}: {str(e)[:160]}")
            continue
        ja[pagina] = subido["link"]
        saida["guardadas"] += 1
        # Grava a cada página: se cair no meio, a próxima vez não reenvia. Junta ao
        # que já está lá (o PDF inteiro, 02/12/2026).
        _gravar_drive_do_lote(lote_id, {pagina: subido["link"]})
    if saida["guardadas"]:
        logger.info("Comprovantes: lote %s — %d página(s) não baixada(s) guardada(s) no Drive.",
                    lote_id, saida["guardadas"])
    return saida


# ---------------------------------------------------------------------------
# A LISTA DOS COMPROVANTES, COM FILTROS (18/11/2026)
#
# O dono: *"eu queria poder, no sidebar, fazer filtragem das informações (…)
# aparece uma série de coisas que deu erro. Aí eu quero entender o que é que deu
# erro (…) se tem o número da SP, nós gravamos o comprovante (…) conseguir
# visualizar esse comprovante."* Uma linha por PÁGINA (cada página é um
# comprovante), de todos os envios, com o link do comprovante: o arquivado na SP
# (o robô grava o link na coluna Comprovante) para o que baixou; a cópia no Drive,
# ou a página ainda no servidor, para o que não baixou.
#
# Duas consultas (as linhas e a contagem por situação), seja qual for o filtro.
# ---------------------------------------------------------------------------
TETO_DA_LISTA = 300
DIAS_PADRAO = 30


# ---------------------------------------------------------------------------
# O STATUS DA SP AO LADO DO NÚMERO, E A BAIXA PELA METADE (01/12/2026)
#
# O dono: *"ao lado da SP aparece uma tag com o status dela, se pago, agendado,
# agendar, pagar, falha agendar… além disso, para contornar o problema de algumas
# baixas que acontecem no Omie e não acontecem na planilha, quero poder visualizar
# essa situação: baixado no Omie e não pago na planilha. Daí esses serão
# selecionáveis para que eu possa novamente realizar a baixa somente na planilha.
# Seriam dois tipos de baixa, a total e a somente da planilha."*
#
# O status é o da BASE (a cópia da SPsBD, conferida de 5 em 5 minutos): uma baixa
# feita agora pode levar esses minutos para sair da lista "Omie sem planilha".
# ---------------------------------------------------------------------------
def status_da_sp(status_pgt, agendado) -> tuple:
    """`(rótulo, classe do selo)` do status da SP — a mesma regra do
    `consultas.SQL_STATUS_AGEND`: quando está "Pagar", vale o agendamento."""
    pgt = " ".join(str(status_pgt or "").split()).lower()
    agend = " ".join(str(agendado or "").split()).lower()
    if pgt == "pago":
        return "Pago", "pago"
    if pgt == "cancelado":
        return "Cancelado", "cancelado"
    if pgt != "pagar":
        return (str(status_pgt or "").strip(), "outro") if pgt else ("", "")
    if "falha" in agend:
        return "Falha Agendar", "falha"
    if agend == "agendado":
        return "Agendado", "agendado"
    if agend == "agendar":
        return "Agendar", "pagar"
    if agend == "verificar":
        return "Verificar", "outro"
    return "Pagar", "pagar"


# O Omie confirmou (baixou agora, ou já estava pago), e a planilha não diz "Pago".
SQL_OMIE_SEM_PLANILHA = (
    "i.situacao IN ('BAIXADO', 'DUPLICADO') AND i.sp_id <> '' AND s.id IS NOT NULL "
    "AND lower(btrim(coalesce(s.status_pgt,''))) NOT IN ('pago', 'cancelado')")


def filtros_da_tela(args) -> dict:
    import datetime as _dt

    def data(v):
        try:
            return _dt.date.fromisoformat(str(v or "")[:10])
        except ValueError:
            return None
    situacoes = [s for s in (args.getlist("situacao") if hasattr(args, "getlist")
                             else args.get("situacao") or []) if s in ROTULOS]
    lote = str(args.get("lote") or "").strip()
    f = {"situacoes": situacoes, "busca": " ".join(str(args.get("busca") or "").split())[:80],
         "quem": [q for q in (args.getlist("quem") if hasattr(args, "getlist") else [])
                  if q][:20],
         "de": data(args.get("de")), "ate": data(args.get("ate")),
         "lote": int(lote) if lote.isdigit() else None,
         "omie_sem_planilha": bool(args.get("omie_sem_planilha")),
         "aplicado": bool(args.get("f"))}
    # Sem filtro de data nem envio escolhido: os últimos DIAS_PADRAO dias.
    if not f["aplicado"] and not f["lote"]:
        from .horario import agora
        f["de"] = agora().date() - _dt.timedelta(days=DIAS_PADRAO)
    return f


def _onde(f: dict, com_situacao: bool = True) -> tuple:
    partes, params = [], []
    if com_situacao and f.get("omie_sem_planilha"):
        partes.append(SQL_OMIE_SEM_PLANILHA)
    if com_situacao and f.get("situacoes"):
        partes.append("i.situacao IN (" + ",".join("?" for _ in f["situacoes"]) + ")")
        params += list(f["situacoes"])
    if f.get("lote"):
        partes.append("i.lote_id = ?")
        params.append(int(f["lote"]))
    if f.get("de"):
        partes.append("l.recebido_em >= ?")
        params.append(f["de"].isoformat())
    if f.get("ate"):
        partes.append("l.recebido_em < (CAST(? AS date) + 1)")
        params.append(f["ate"].isoformat())
    if f.get("quem"):
        partes.append("l.quem IN (" + ",".join("?" for _ in f["quem"]) + ")")
        params += list(f["quem"])
    if f.get("busca"):
        termo = "%" + f["busca"].lower() + "%"
        partes.append("(lower(i.sp_id) LIKE ? OR lower(i.recebedor) LIKE ? OR "
                      " lower(i.valor) LIKE ? OR lower(l.arquivo) LIKE ? OR "
                      " lower(i.motivo) LIKE ?)")
        params += [termo] * 5
    return (" WHERE " + " AND ".join(partes)) if partes else "", params


def listar(f: dict) -> dict:
    """As páginas no filtro (até TETO_DA_LISTA, mais novas primeiro), a contagem
    por situação (sem o filtro de situação, para os números servirem de atalho) e
    quem já enviou."""
    import json

    from .db import consultar
    from .formatos import links_da_celula
    onde, params = _onde(f)
    try:
        linhas = consultar(
            "SELECT i.lote_id, i.pagina, i.situacao, i.sp_id, i.valor, i.recebedor, "
            "       i.motivo, i.conversa_omie, l.arquivo, l.quem, l.recebido_em, "
            "       l.paginas_no_drive, coalesce(s.comprovante, ''), "
            "       l.situacao, l.levas, l.levas_feitas, "
            "       coalesce(s.status_pgt, ''), coalesce(s.agendado, '') "
            "  FROM analisesps.comprovantes_item i "
            "  JOIN analisesps.comprovantes_lote l ON l.id = i.lote_id "
            "  LEFT JOIN analisesps.sps s ON s.id = i.sp_id AND i.sp_id <> '' "
            + onde + " ORDER BY l.recebido_em DESC, i.lote_id DESC, i.pagina NULLS LAST "
            " LIMIT ?", tuple(params) + (TETO_DA_LISTA + 1,))
        tem_drive = True
    except Exception:  # noqa: BLE001 — migração 057 ainda não aplicada
        logger.exception("Comprovantes: lendo a lista sem as cópias do Drive")
        linhas = [tuple(l[:11]) + ("{}",) + tuple(l[11:]) for l in consultar(
            "SELECT i.lote_id, i.pagina, i.situacao, i.sp_id, i.valor, i.recebedor, "
            "       i.motivo, i.conversa_omie, l.arquivo, l.quem, l.recebido_em, "
            "       coalesce(s.comprovante, ''), l.situacao, l.levas, l.levas_feitas, "
            "       coalesce(s.status_pgt, ''), coalesce(s.agendado, '') "
            "  FROM analisesps.comprovantes_item i "
            "  JOIN analisesps.comprovantes_lote l ON l.id = i.lote_id "
            "  LEFT JOIN analisesps.sps s ON s.id = i.sp_id AND i.sp_id <> '' "
            + onde + " ORDER BY l.recebido_em DESC, i.lote_id DESC, i.pagina NULLS LAST "
            " LIMIT ?", tuple(params) + (TETO_DA_LISTA + 1,))]
        tem_drive = False
    onde_sem, params_sem = _onde(f, com_situacao=False)
    contagem = dict(consultar(
        "SELECT i.situacao, count(*) FROM analisesps.comprovantes_item i "
        "  JOIN analisesps.comprovantes_lote l ON l.id = i.lote_id"
        + onde_sem + " GROUP BY i.situacao", tuple(params_sem)))
    # Quantos o Omie baixou e a planilha não — no mesmo período, sem o filtro de
    # situação (é o atalho para a lista deles).
    omie_sem_planilha = consultar(
        "SELECT count(*) FROM analisesps.comprovantes_item i "
        "  JOIN analisesps.comprovantes_lote l ON l.id = i.lote_id "
        "  LEFT JOIN analisesps.sps s ON s.id = i.sp_id AND i.sp_id <> '' "
        + (onde_sem + " AND " if onde_sem else " WHERE ") + SQL_OMIE_SEM_PLANILHA,
        tuple(params_sem))[0][0]
    quem = [q for (q,) in consultar(
        "SELECT DISTINCT quem FROM analisesps.comprovantes_lote WHERE quem <> '' "
        " ORDER BY quem")]
    no_disco: dict = {}
    itens = []
    for l in linhas[:TETO_DA_LISTA]:
        try:
            drive_ = json.loads(l[11] or "{}") if tem_drive else {}
        except ValueError:
            drive_ = {}
        if l[0] not in no_disco:
            no_disco[l[0]] = _tem_arquivo(l[0])
        arquivado = (links_da_celula(l[12]) or [""])[0]
        status_sp, classe_sp = status_da_sp(l[16], l[17]) if l[3] else ("", "")
        # Baixado (ou já pago) no Omie e a planilha sem "Pago": dá para refazer só a
        # planilha, ou a baixa inteira.
        sem_planilha = (l[2] in (BAIXADO, DUPLICADO) and bool(l[3]) and bool(status_sp)
                        and status_sp not in ("Pago", "Cancelado"))
        tem_pagina = bool(l[1] and (no_disco[l[0]] or drive_.get(str(l[1]))
                                    or drive_.get("inteiro")))
        itens.append({
            "lote_id": l[0], "pagina": l[1], "situacao": l[2],
            "rotulo": ROTULOS.get(l[2], l[2]), "sp_id": l[3], "valor": l[4],
            "recebedor": l[5], "motivo": l[6], "motivo_explicado": explicar_erro(l[6]),
            "conversa_omie": l[7], "arquivo": l[8], "quem": l[9], "recebido_em": l[10],
            "pede_acao": l[2] not in (BAIXADO, DUPLICADO, REENVIADO, AGUARDANDO, SEM_PAGAMENTO),
            # Onde está a página que aguarda: na fila, ou a leva dela já está no robô.
            "andamento": ("" if l[2] != AGUARDANDO else
                          (f"baixando agora — leva {min((l[15] or 0) + 1, l[14] or 1)} de "
                           f"{l[14] or 1}" if l[13] == "RODANDO" else "na fila")),
            "pode_reenviar": (l[2] in PEDEM_NOVA_TENTATIVA or sem_planilha) and tem_pagina,
            "status_sp": status_sp, "classe_sp": classe_sp,
            "omie_sem_planilha": sem_planilha,
            "pode_so_planilha": sem_planilha and tem_pagina,
            # Os dois botões da decisão (24/12/2026): só na linha que está
            # esperando alguém dizer o que o pagamento foi.
            "pode_decidir": l[2] == AGUARDANDO_DECISAO and tem_pagina,
            # O comprovante, na ordem do que vale mais: o arquivado na SP pelo robô;
            # a cópia no Drive; a página ainda no servidor.
            "link_arquivado": arquivado if l[2] in (BAIXADO, DUPLICADO) else "",
            "link_drive": drive_.get(str(l[1]) if l[1] is not None else "", ""),
            "no_servidor": bool(l[1] and no_disco[l[0]]),
            # A página pode ser vista e mandada de novo (servidor ou Drive).
            "tem_pagina": tem_pagina,
        })
    return {"itens": itens, "mais": len(linhas) > TETO_DA_LISTA,
            "contagem": [(s, ROTULOS[s], int(contagem.get(s, 0))) for s in ORDEM],
            "total": sum(int(v) for v in contagem.values()), "quem": quem,
            "omie_sem_planilha": int(omie_sem_planilha or 0)}


# ---------------------------------------------------------------------------
# BAIXAR DE NOVO UMA PÁGINA (19/11/2026)
#
# O dono: *"nos que não foram baixados, eu queria algum botão para baixar
# novamente. Utilizar aquele mesmo arquivo e encaminhar novamente para a baixa.
# Porque às vezes a gente esquece de alterar o status e acaba não encontrando."*
#
# É o "Processar de novo" de UMA página (ou das marcadas), sem refazer o envio
# inteiro e sem precisar do PDF original: a página vem do servidor, enquanto ele
# ainda a tem, ou da cópia no Drive (`guardar_paginas_no_drive`). As escolhidas
# viram UM envio novo, com a fila e o robô de sempre — o que já foi baixado não
# baixa duas vezes. A linha antiga vira "Mandado de novo", com o número do envio
# novo, e sai da conta do que pede ação.
# ---------------------------------------------------------------------------
MAXIMO_NO_REENVIO = 50
_ID_DO_DRIVE = re.compile(r"[?&]id=([\w-]+)|/d/([\w-]+)")


def _bytes_da_pagina(lote_id: int, pagina: int, no_drive: dict, inteiro: str = "",
                     guardados: dict | None = None) -> bytes:
    """A página: do servidor; da cópia dela no Drive; ou recortada do PDF inteiro no
    Drive (`guardados` evita baixar o mesmo PDF inteiro duas vezes num reenvio)."""
    caminho = os.path.join(PASTA, f"lote-{int(lote_id)}.pdf")
    if os.path.exists(caminho):
        with open(caminho, "rb") as arquivo:
            return recortar_pagina(arquivo.read(), int(pagina))
    from . import drive
    achado = _ID_DO_DRIVE.search(no_drive.get(int(pagina)) or "")
    if achado:
        return drive.baixar_arquivo(next(g for g in achado.groups() if g))
    achado = _ID_DO_DRIVE.search(inteiro or "")
    if not achado:
        raise ErroDeComprovante("a página não está mais no servidor nem no Drive")
    guardados = guardados if guardados is not None else {}
    if lote_id not in guardados:
        guardados[lote_id] = drive.baixar_arquivo(next(g for g in achado.groups() if g))
    return recortar_pagina(guardados[lote_id], int(pagina))


def reenviar(paginas, pessoa: str, quem: str, so_planilha: bool = False,
             decisao: str = "") -> dict:
    """Manda de novo para a baixa as páginas `[(lote, página)]`, num envio novo.

    `so_planilha` (01/12/2026): a baixa SÓ NA PLANILHA — só para a página que o
    Omie já confirmou (baixada, ou já paga lá); as outras ficam de fora, dizendo
    por quê, porque marcar "Pago" na planilha sem o Omie é o desencontro ao
    contrário.
    Devolve `{"lote": id, "paginas": n, "faltaram": [...]}`; levanta
    `ErroDeComprovante` quando nenhuma página pôde ser lida."""
    from pypdf import PdfReader, PdfWriter

    from .db import conexao, consultar
    pedidas = list(dict.fromkeys((int(l), int(p)) for l, p in paginas or []))
    if not pedidas:
        raise ErroDeComprovante("Nenhum comprovante marcado.")
    if len(pedidas) > MAXIMO_NO_REENVIO:
        raise ErroDeComprovante(f"São no máximo {MAXIMO_NO_REENVIO} comprovantes de cada vez.")
    lotes = sorted({l for l, _ in pedidas})
    nomes = dict(consultar("SELECT id, arquivo FROM analisesps.comprovantes_lote WHERE id IN ("
                           + ",".join("?" for _ in lotes) + ")", tuple(lotes)))
    escritor, entraram, faltaram = PdfWriter(), [], []
    if so_planilha:
        confirmadas = {(int(l), int(p)) for l, p in consultar(
            "SELECT lote_id, pagina FROM analisesps.comprovantes_item "
            " WHERE lote_id IN (" + ",".join("?" for _ in lotes) + ") "
            "   AND situacao IN (?, ?)", tuple(lotes) + (BAIXADO, DUPLICADO))}
        for par in [x for x in pedidas if x not in confirmadas]:
            faltaram.append(f"{nomes.get(par[0], f'envio {par[0]}')} pág. {par[1]}: o Omie "
                            "não confirmou esta baixa — só na planilha não vale para ela")
        pedidas = [x for x in pedidas if x in confirmadas]
    drive_por_lote: dict = {}
    inteiros: dict = {}
    for lote_id, pagina in pedidas:
        if lote_id not in nomes:
            faltaram.append(f"envio {lote_id}: não existe mais")
            continue
        if lote_id not in drive_por_lote:
            drive_por_lote[lote_id] = paginas_no_drive(lote_id)
        try:
            pedaco = _bytes_da_pagina(lote_id, pagina, drive_por_lote[lote_id],
                                      inteiro_no_drive(lote_id), inteiros)
            for folha in PdfReader(io.BytesIO(pedaco)).pages:
                escritor.add_page(folha)
            entraram.append((lote_id, pagina))
        except Exception as e:  # noqa: BLE001 — uma página que falta não barra as outras
            logger.warning("Comprovantes: não consegui reler a página %s do envio %s (%s)",
                           pagina, lote_id, e)
            faltaram.append(f"{nomes[lote_id]} pág. {pagina}: {e}")
    if not entraram:
        raise ErroDeComprovante("Nenhuma das páginas pôde ser lida de novo — "
                                + "; ".join(faltaram))
    saida = io.BytesIO()
    escritor.write(saida)
    prefixo = ("Baixa parcial" if decisao == "parcial" else
               "Reduzir título" if decisao == "reduzir_titulo" else
               "Só planilha" if so_planilha else "Reenvio")
    if len(entraram) == 1:
        l, p = entraram[0]
        nome = f"{prefixo} - {os.path.splitext(nomes[l])[0]} - pág {p}.pdf"
    else:
        nome = f"{prefixo} - {len(entraram)} comprovantes.pdf"
    novo = guardar(saida.getvalue(), nome[:200], pessoa, quem,
                   so_planilha=so_planilha, decisao=decisao)
    with conexao() as conn:
        for l, p in entraram:
            conn.execute(
                "UPDATE analisesps.comprovantes_item SET situacao = ?, "
                "       motivo = motivo || ? "
                " WHERE lote_id = ? AND pagina = ? AND situacao IN ("
                + ",".join("?" for _ in PEDEM_NOVA_TENTATIVA) + ")",
                (REENVIADO, f" · Mandado de novo no envio {novo}.", l, p,
                 *sorted(PEDEM_NOVA_TENTATIVA)))
        conn.commit()
    logger.info("Comprovantes: %d página(s) mandada(s) de novo por %s — envio %d.",
                len(entraram), quem or "?", novo)
    return {"lote": novo, "paginas": len(entraram), "faltaram": faltaram}


def pagina_do_servidor(lote_id: int, pagina: int) -> bytes:
    """A página do PDF do envio, enquanto ele ainda está no servidor."""
    caminho = os.path.join(PASTA, f"lote-{int(lote_id)}.pdf")
    if not os.path.exists(caminho):
        raise ErroDeComprovante("O PDF deste envio não está mais no servidor.")
    with open(caminho, "rb") as arquivo:
        return recortar_pagina(arquivo.read(), int(pagina))


# ---------------------------------------------------------------------------
# O que a tela mostra
# ---------------------------------------------------------------------------
def historico(pessoa: str = "", quantos: int = 15) -> list[dict]:
    """Os últimos lotes, com a contagem por situação de cada um.

    UMA CONSULTA PARA OS LOTES E UMA PARA OS ITENS, não uma por lote: com
    quinze lotes na tela seriam dezesseis idas ao banco, e o banco tem um
    décimo de um núcleo."""
    from .db import consultar

    lotes = consultar(
        "SELECT id, arquivo, quem, paginas, situacao, levas, levas_feitas, "
        "       erro, recebido_em, terminado_em "
        "  FROM analisesps.comprovantes_lote "
        " ORDER BY id DESC LIMIT ?", (max(1, int(quantos)),))
    if not lotes:
        return []

    ids = [l[0] for l in lotes]
    marcadores = ",".join(["?"] * len(ids))
    contagens = consultar(
        f"SELECT lote_id, situacao, count(*) FROM analisesps.comprovantes_item "
        f" WHERE lote_id IN ({marcadores}) GROUP BY lote_id, situacao",
        tuple(ids))
    por_lote: dict = {}
    for lote_id, situacao, quantos_ in contagens:
        por_lote.setdefault(lote_id, {})[situacao] = quantos_

    # ⚠️ HÁ QUANTO TEMPO ESTÁ ASSIM. A tela dizia "Ainda processando — as linhas
    # vão aparecendo" para um lote parado desde as 7h47 da manhã. Isso não é
    # informação, é engano: quem lê fica esperando uma coisa que não vem.
    #
    # O lote pode ficar parado por dois motivos, e os dois acontecem: ninguém
    # começou a processar (ESPERANDO), ou o processo morreu no meio (RODANDO e
    # o serviço reiniciou). Em nenhum dos dois alguém vai contar sozinho.
    from .horario import agora

    agora_ = agora()

    def _minutos(quando):
        if not quando:
            return None
        try:
            return int((agora_ - quando).total_seconds() // 60)
        except Exception:  # noqa: BLE001 — carimbo estranho não derruba a tela
            return None

    saida = []
    for l in lotes:
        contagem = por_lote.get(l[0], {})
        parado_ha = _minutos(l[8]) if l[4] in ("ESPERANDO", "RODANDO") else None
        saida.append({
            "id": l[0], "arquivo": l[1], "quem": l[2], "paginas": l[3],
            "situacao": l[4], "levas": l[5], "levas_feitas": l[6],
            "erro": l[7], "recebido_em": l[8], "terminado_em": l[9],
            "parado_ha": parado_ha,
            "tem_arquivo": _tem_arquivo(l[0]),
            "erro_explicado": explicar_erro(l[7]),
            # Quinze minutos é folgado: um PDF de cinquenta páginas leva
            # poucos minutos. Passou disso sem terminar, alguma coisa houve.
            "parece_parado": bool(parado_ha is not None and parado_ha >= 15),
            "contagem": [(s, ROTULOS.get(s, s), contagem[s])
                         for s in ORDEM if contagem.get(s)],
            "resolvidos": contagem.get(BAIXADO, 0) + contagem.get(DUPLICADO, 0),
            "pendencias": sum(q for s, q in contagem.items()
                              if s not in (BAIXADO, DUPLICADO, REENVIADO, AGUARDANDO,
                                           SEM_PAGAMENTO)),
        })
    return saida


def _tem_arquivo(lote_id: int) -> bool:
    """O PDF do lote ainda está no disco? O caminho é sempre o mesmo (ver
    `guardar`), então não é preciso ler a coluna."""
    return os.path.exists(os.path.join(PASTA, f"lote-{int(lote_id)}.pdf"))


def itens_do_lote(lote_id: int) -> list[dict]:
    """As páginas de um lote, o que PEDE AÇÃO primeiro.

    A ordem não é a das páginas de propósito: quem abre isto quer saber o que
    ficou de fora, e o que baixou é o esperado."""
    from .db import consultar

    ordem = {s: n for n, s in enumerate(ORDEM)}
    # A conversa com o Omie vem junto: é ela que responde "por que não baixou",
    # e a tela a mostra escondida atrás de um clique — não é leitura do dia a
    # dia, mas quando faz falta não pode estar noutro lugar.
    try:
        linhas = consultar(
            "SELECT pagina, situacao, sp_id, valor, recebedor, motivo, "
            "       conversa_omie "
            "  FROM analisesps.comprovantes_item WHERE lote_id = ? "
            " ORDER BY pagina NULLS LAST", (lote_id,))
    except Exception:  # noqa: BLE001 — migração 013 ainda não aplicada
        logger.exception("Análise de SPs: lendo os itens sem a conversa do Omie")
        linhas = [tuple(l) + ("",) for l in consultar(
            "SELECT pagina, situacao, sp_id, valor, recebedor, motivo "
            "  FROM analisesps.comprovantes_item WHERE lote_id = ? "
            " ORDER BY pagina NULLS LAST", (lote_id,))]
    itens = [{"pagina": l[0], "situacao": l[1], "rotulo": ROTULOS.get(l[1], l[1]),
              "sp_id": l[2], "valor": l[3], "recebedor": l[4], "motivo": l[5],
              "motivo_explicado": explicar_erro(l[5]),
              "conversa_omie": l[6] if len(l) > 6 else ""}
             for l in linhas]
    itens.sort(key=lambda i: (ordem.get(i["situacao"], 99),
                              i["pagina"] if i["pagina"] is not None else 10 ** 6))
    return itens
