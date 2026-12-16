# -*- coding: utf-8 -*-
"""
Conversão entre o jeito brasileiro de escrever e o jeito do banco.

A planilha guarda tudo como texto, no formato que uma pessoa lê: "6.750,00" e
"31/12/2026". O banco precisa de número e de data de verdade, senão não soma
nem ordena — como texto, "10/01/2026" viria antes de "9/01/2026".

Aqui não entra `pandas`, de propósito. O painel provou que dá para fazer este
trabalho em Python puro sem custo perceptível, e `pandas` não é dependência
deste serviço — acrescentá-la para converter datas seria pagar caro por pouco.
"""
from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal, InvalidOperation

# Tudo que não seja dígito, vírgula, ponto ou sinal de menos.
_LIXO = re.compile(r"[^\d,.\-]")


def para_numero(texto) -> Decimal | None:
    """"6.750,00" -> 6750.00. Devolve None quando não há número nenhum.

    None e zero são coisas diferentes e precisam continuar sendo: uma SP sem
    valor preenchido não é uma SP de R$ 0,00. Somar as duas como zero
    esconderia o preenchimento faltando.

    Aceita as formas que aparecem de fato na planilha: com e sem separador de
    milhar, com "R$" na frente, e o negativo entre parênteses do estilo
    contábil — "(1.000,00)" é menos mil."""
    s = str(texto or "").strip()
    if not s:
        return None

    negativo = s.startswith("(") and s.endswith(")")
    s = _LIXO.sub("", s)
    if not s or s in ("-", ".", ","):
        return None

    if "," in s:
        # Vírgula presente: ela é o decimal, e o ponto é separador de milhar.
        s = s.replace(".", "").replace(",", ".")
    # Sem vírgula, o ponto pode ser milhar ("1.234") ou decimal ("1234.56").
    # Três dígitos depois do último ponto e nenhuma vírgula à vista: é milhar.
    elif re.fullmatch(r"-?\d{1,3}(\.\d{3})+", s):
        s = s.replace(".", "")

    try:
        valor = Decimal(s)
    except InvalidOperation:
        return None
    return -valor if negativo and valor > 0 else valor


# Fora desta faixa é erro de digitação na planilha, não data.
#
# Não é regra inventada: a base real tem SPs com ano 202, 204, 260 e 2925 —
# dedo escorregado em "2024", "2025". Aceitar essas datas seria pior do que
# recusá-las. Um vencimento no ano 202 encabeça qualquer lista ordenada por
# data, e um no ano 2925 nunca vence — os dois envenenariam silenciosamente
# todo filtro por período. Recusadas, elas aparecem como data em branco, que é
# visível e cobrável de quem preencheu.
ANO_MINIMO = 2000
ANO_MAXIMO = 2100


def para_data(texto) -> dt.date | None:
    """"31/12/2026" -> data. Devolve None quando não dá para ler.

    Aceita também o formato do banco (2026-12-31) e o ano com dois dígitos, que
    aparece em lançamentos antigos. Data impossível (31/02) devolve None em vez
    de estourar — dado ruim na planilha não pode derrubar a carga inteira."""
    s = str(texto or "").strip()
    if not s:
        return None

    # Fica só o primeiro pedaço. Descarta a hora quando vier junto
    # ("31/12/2026 14:30") e resolve as 1.664 SPs cuja data de autorização foi
    # gravada em duplicidade, separada por quebra de linha
    # ("24/07/2024\n24/07/2024") — provavelmente uma automação que escreveu
    # duas vezes. As duas metades são iguais; vale a primeira.
    s = s.split("T")[0].split()[0] if s.split() else ""
    if not s:
        return None

    for formato in ("%d/%m/%Y", "%Y-%m-%d", "%d/%m/%y", "%d-%m-%Y"):
        try:
            data = dt.datetime.strptime(s, formato).date()
        except ValueError:
            continue
        return data if ANO_MINIMO <= data.year <= ANO_MAXIMO else None
    return None


# ---------------------------------------------------------------------------
# O caminho de volta: do banco para a tela
# ---------------------------------------------------------------------------
def moeda(valor) -> str:
    """1234.5 -> "1.234,50". Sem o "R$", que a tela põe quando quiser."""
    if valor is None:
        return ""
    try:
        n = Decimal(str(valor))
    except (InvalidOperation, ValueError):
        return ""
    inteiro, _, centavos = f"{abs(n):.2f}".partition(".")
    grupos = []
    while len(inteiro) > 3:
        grupos.insert(0, inteiro[-3:])
        inteiro = inteiro[:-3]
    grupos.insert(0, inteiro)
    return ("-" if n < 0 else "") + ".".join(grupos) + "," + centavos


def moeda_curta(valor) -> str:
    """1234.5 -> "1,2 mil"; 2500000 -> "2,5 mi". Para onde não cabe o número.

    ⚠️ É PARA O CELULAR, e só. O quadradinho de um dia do calendário tem menos
    de 40 px de largura numa tela pequena, e "128.450,00" não cabe: ou some, ou
    quebra a grade. A lição veio do calendário do PAINEL, feito no mesmo dia —
    lá o problema já tinha aparecido.

    Nunca substitui o valor exato numa tela onde a pessoa vai conferir conta.
    Aqui os dois vão para o HTML e quem escolhe é a folha de estilo, pela
    largura — assim o valor cheio continua existindo em tela grande e na hora
    de copiar."""
    if valor is None:
        return ""
    try:
        n = Decimal(str(valor))
    except (InvalidOperation, ValueError):
        return ""
    sinal = "-" if n < 0 else ""
    n = abs(n)
    if n >= 1_000_000:
        return sinal + f"{n / 1_000_000:.1f}".replace(".", ",") + " mi"
    if n >= 1_000:
        corpo = f"{n / 1_000:.1f}".replace(".", ",")
        if corpo.endswith(",0"):
            corpo = corpo[:-2]
        return sinal + corpo + " mil"
    return sinal + f"{n:.0f}"


def _como_momento(valor):
    """Aceita data, data-e-hora ou o TEXTO de uma delas. None quando não dá.

    O texto existe porque nem tudo que a tela mostra vem de uma coluna de
    data: o carimbo da última sincronização, por exemplo, é guardado como
    texto em `analisesps.meta`. Sem isto, ele aparecia cru na tela —
    "2026-09-04T17:25:31.319885-03:00" no lugar de "04/09/2026 às 17:25"."""
    if isinstance(valor, dt.datetime) or isinstance(valor, dt.date):
        return valor
    texto = str(valor or "").strip()
    if not texto:
        return None
    try:
        lido = dt.datetime.fromisoformat(texto)
    except ValueError:
        # Já veio no formato brasileiro? Então não há o que converter.
        return None
    # SÓ DATA, SEM HORA, É DATA — e não meia-noite.
    #
    # O DEFEITO QUE ISTO CORRIGE, achado em 12/09/2026 conferindo o relatório
    # do lote impresso: "2026-09-20" virava meia-noite sem fuso, e a conversão
    # para Brasília levava esse instante para 21h do DIA ANTERIOR. Um
    # vencimento de dia 20 saía impresso como dia 19.
    #
    # Meia-noite de uma data escrita sem hora não é um instante no mundo: é o
    # dia. Converter fuso ali é inventar uma hora que ninguém informou. Nas
    # telas o problema não aparecia porque as colunas DATE do banco chegam
    # como data de verdade; some pelo caminho do texto, que é o que o PDF e o
    # JSON usam.
    if len(texto) <= 10 and lido.time() == dt.time(0, 0):
        return lido.date()
    return lido


def data_br(valor) -> str:
    """Data do banco -> "31/12/2026". Vazio vira vazio, nunca "None"."""
    if valor is None or (isinstance(valor, str) and not valor.strip()):
        return ""
    momento = _como_momento(valor)
    if isinstance(momento, dt.datetime):
        # Data e hora viram o DIA EM BRASÍLIA. Sem converter, uma
        # sincronização das 22h daqui (1h do dia seguinte em UTC) apareceria
        # com a data de amanhã.
        from .horario import para_brasilia
        return (para_brasilia(momento) or momento).strftime("%d/%m/%Y")
    if isinstance(momento, dt.date):
        return momento.strftime("%d/%m/%Y")
    return str(valor)


def momento_br(valor) -> str:
    """Data E HORA, na hora de Brasília -> "31/12/2026 às 17:25".

    Para o que só faz sentido com a hora: "a base é de quando?". Dizer só o
    dia responderia "hoje", que é justamente o que já se sabia."""
    if valor is None or (isinstance(valor, str) and not valor.strip()):
        return ""
    momento = _como_momento(valor)
    if momento is None:
        return str(valor)
    if not isinstance(momento, dt.datetime):
        return momento.strftime("%d/%m/%Y")
    from .horario import texto as _texto_br
    return _texto_br(momento)


# ---------------------------------------------------------------------------
# Link dentro de texto livre
#
# A descrição da SP vem digitada por gente, e com frequência traz o endereço
# de uma pasta, de um contrato ou de um comprovante. Como texto puro, era
# preciso selecionar na mão e colar no navegador.
#
# A ordem aqui importa e não é detalhe de estilo: PRIMEIRO escapa o texto
# inteiro, DEPOIS transforma em link o que sobrou. Ao contrário, uma descrição
# com HTML dentro entraria na página como HTML.
# ---------------------------------------------------------------------------
_ENDERECO = re.compile(
    r"""(?xi)
    \b(
        (?:https?://|www\.)         # com esquema, ou começando por www.
        [^\s<>"']+                  # o corpo do endereço
    )
    """)

# Pontuação que quase sempre é da frase, não do endereço: "veja em
# https://x.com/y." termina com o ponto final da frase.
_PONTUACAO_FINAL = ".,;:!?)]}>”’'\""


def com_links(texto) -> str:
    """Texto livre virando HTML seguro, com os endereços já clicáveis.

    Devolve HTML PRONTO — no template vai com `|safe`, senão as tags saem na
    tela como texto. Por isso o escape aqui não é opcional: a descrição vem da
    planilha, que qualquer um edita, e sem ele uma célula com `<script>`
    dentro rodaria na tela de quem abrisse a SP. Usa o `html.escape` da
    biblioteca padrão de propósito — nada de dependência nova para isto."""
    import html as _html

    if texto is None:
        return ""

    seguro = _html.escape(str(texto), quote=True)

    def trocar(achado):
        bruto = achado.group(1)
        rabo = ""
        while bruto and bruto[-1] in _PONTUACAO_FINAL:
            rabo = bruto[-1] + rabo
            bruto = bruto[:-1]
        if not bruto:
            return achado.group(0)
        destino = bruto if bruto.lower().startswith("http") else "https://" + bruto
        return (f'<a href="{destino}" target="_blank" rel="noopener noreferrer">'
                f'{bruto}</a>{rabo}')

    return _ENDERECO.sub(trocar, seguro)


# ---------------------------------------------------------------------------
# BAIXAR O ANEXO E O COMPROVANTE (09/10/2026)
#
# O dono: *"dois ícones de download: um é o download do anexo, se houver, e o
# outro é o download do comprovante de pagamento, também se houver"* — nas
# Solicitações, no Lote e na Conciliação. A célula guarda um LINK (Dropbox,
# Google Drive, Pipefy); o ícone leva à versão de BAIXAR quando o serviço tem
# uma, e ao próprio link quando não tem (aí o navegador abre o arquivo).
# ---------------------------------------------------------------------------
_URL = re.compile(r"https?://[^\s,;\"'<>]+")
_DRIVE_ID = re.compile(r"drive\.google\.com/(?:file/d/([\w-]+)|open\?id=([\w-]+)|uc\?[^ ]*id=([\w-]+))")


def links_da_celula(texto) -> list:
    """Os endereços de uma célula, na ordem (pode haver mais de um anexo)."""
    return [u.rstrip(".)]") for u in _URL.findall(str(texto or ""))]


def link_de_download(url) -> str:
    """A versão "baixar" do link: Dropbox com dl=1; Drive pelo endereço de
    download; o resto como está."""
    url = str(url or "").strip()
    if not url:
        return ""
    if "dropbox.com" in url:
        if "dl=0" in url:
            return url.replace("dl=0", "dl=1")
        if "raw=1" in url or "dl=1" in url:
            return url
        return url + ("&" if "?" in url else "?") + "dl=1"
    achado = _DRIVE_ID.search(url)
    if achado:
        arquivo = next(g for g in achado.groups() if g)
        return f"https://drive.google.com/uc?export=download&id={arquivo}"
    return url


# ---------------------------------------------------------------------------
# TEXTO QUE CHEGOU EM BASE64 (07/12/2026)
#
# O dono: *"eventualmente acontece da descrição ficar assim — UkVGOiBBIEZSRVRFIA==.
# Isso aí é conversão em base 64, talvez em algum cenário do Make não foi
# desconvertido corretamente. Eu queria que no Análise SPs pudesse ser identificado e
# isso fosse corrigido e exibido de forma correta, para todos os efeitos."*
#
# ⚠️ SÓ CONVERTE QUANDO NÃO HÁ DÚVIDA, porque uma palavra comum também pode ter cara
# de base64 ("MATERIAL" tem as letras certas e o tamanho certo). Tem de: ser um bloco
# só, sem espaço, de 8+ caracteres, tamanho múltiplo de 4, só do alfabeto do base64; e
# virar TEXTO de verdade — UTF-8 válido, imprimível, com letra. "MATERIAL" vira bytes
# sem sentido e fica como está.
# ---------------------------------------------------------------------------
_BASE64 = re.compile(r"[A-Za-z0-9+/]{6,}={0,2}")


def texto_de_base64(texto):
    """O texto decodificado, se `texto` for claramente um base64 de texto; senão, o
    próprio `texto`, sem mudança nenhuma."""
    import base64
    import binascii
    bruto = str(texto or "").strip()
    if len(bruto) < 8 or len(bruto) % 4 or not _BASE64.fullmatch(bruto):
        return texto
    try:
        decodificado = base64.b64decode(bruto, validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError, ValueError):
        return texto
    limpo = decodificado.strip()
    if (not limpo or not all(c.isprintable() or c in "\n\r\t" for c in decodificado)
            or not any(c.isalpha() for c in limpo)):
        return texto
    # Ainda com cara de texto: a maior parte é letra, número, espaço ou pontuação comum.
    comuns = sum(1 for c in limpo if c.isalnum() or c.isspace() or c in ".,;:-/()#º°ª$%&'\"!?@+*")
    return limpo if comuns / len(limpo) >= 0.9 else texto
