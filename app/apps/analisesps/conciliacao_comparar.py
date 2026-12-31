# -*- coding: utf-8 -*-
"""
COMPARAR O EXTRATO DO OMIE COM O DO BANCO — 18/12/2026.

O dono, mostrando o PDF que o OMIE gera ("Extrato de Sicredi LC"):
*"Quero uma tela que compare um ao lado do outro pra casar as informações.
Assim fica fácil de saber o que está faltando ou o que está errado. O sistema
precisa identificar sozinho e casar os lançamentos."* E os dois casos que ele
já conhece da prática:

- **um lançamento no banco e dois ou três no OMIE**, no mesmo dia, que somados
  batem (e o contrário também acontece);
- **pagamento que no OMIE está no fim de semana e no banco cai na segunda** —
  o Bradesco faz isso.

O QUE ESTE MÓDULO FAZ, em duas partes, as duas sem rede e sem banco de dados
(quem chama entrega as linhas — por isso tudo aqui tem teste puro):

1. `ler_pdf` lê o PDF do OMIE linha a linha e **confere a si mesmo pelo
   saldo**: o saldo anterior mais cada valor tem de dar o saldo de cada linha.
   Linha que o leitor perdeu aparece como saldo que não fecha — e a tela diz.
   Sem essa conferência, uma linha perdida viraria "falta no OMIE" sem ninguém
   desconfiar do leitor.
2. `casar` junta as duas listas, do jeito mais seguro para o mais solto, e
   diz COMO casou cada par — para a pessoa saber o quanto confiar.

⚠️ NADA AQUI GRAVA. Nem no OMIE, nem na conciliação. A tela mostra; quem
concilia é a pessoa.
"""
from __future__ import annotations

import datetime as dt
import io
import itertools
import re
import unicodedata
from decimal import Decimal

# Quantos dias de diferença ainda casam pelo valor exato (fora o fim de
# semana, que tem regra própria). Mais que isso, valor igual em dias distantes
# é coincidência mais vezes do que é o mesmo pagamento.
FOLGA_DE_DIAS = 3

# Diferença de valor que ainda vale como "o mesmo lançamento com valor errado":
# até R$ 1,00 ou até 2% (juros e multa de boleto pago atrasado), o que for
# maior. Só no MESMO dia útil — é sugestão para conferir, não casamento.
DIFERENCA_PEQUENA = Decimal("1.00")
DIFERENCA_PERCENTUAL = Decimal("0.02")

# A soma procura grupos de 2 a 4 lançamentos. Acima de quantos candidatos no
# mesmo dia o grupo de 4 deixa de ser procurado (a conta cresce rápido, e grupo
# grande num dia cheio acerta por coincidência).
SOMA_MAXIMA = 4
CANDIDATOS_PARA_QUATRO = 25
CANDIDATOS_PARA_TRES = 60

TIPOS = {
    "igual": "mesmo dia e mesmo valor",
    "dia_util": "fim de semana ou feriado → próximo dia útil",
    "data_diferente": "mesmo valor, data diferente",
    "soma_omie": "um no banco = soma de vários no OMIE",
    "soma_banco": "um no OMIE = soma de vários no banco",
    "valor_diferente": "mesmo dia, valor diferente — confira",
    "so_banco": "só no banco — falta no OMIE?",
    "so_omie": "só no OMIE — não saiu no banco?",
}

# O que precisa de olho, na ordem em que a tela mostra.
ORDEM = ["so_banco", "so_omie", "valor_diferente", "soma_omie", "soma_banco",
         "data_diferente", "dia_util", "igual"]


class ErroDoExtrato(ValueError):
    """O arquivo não é um extrato do OMIE que eu saiba ler. Frase pronta."""


# ---------------------------------------------------------------------------
# 1. LER O PDF DO OMIE
# ---------------------------------------------------------------------------
_NUMERO = r"-?[\d.]+,\d{2}"
_LINHA = re.compile(
    rf"^(?P<situacao>[^\d]*?)\s*(?P<data>\d{{2}}/\d{{2}})\s+(?P<texto>.*?)\s+"
    rf"(?P<valor>{_NUMERO})\s+(?P<saldo>{_NUMERO})$")
_SALDO_ANTERIOR = re.compile(
    rf"^(?P<data>\d{{2}}/\d{{2}})\s+SALDO ANTERIOR\s+(?P<saldo>{_NUMERO})$", re.I)
_PERIODO = re.compile(r"Per[ií]odo de (\d{2}/\d{2}/\d{4}) at[eé] (\d{2}/\d{2}/\d{4})")
_CONTA = re.compile(r"Ag[eê]ncia:\s*(\S+)\s*/\s*Conta:\s*(\S+)")
_DOCUMENTO = re.compile(r"([A-Z]{2}\d{8,})")


def numero_br(texto: str) -> Decimal:
    return Decimal(str(texto).replace(".", "").replace(",", "."))


def _data_br(texto: str) -> dt.date:
    return dt.datetime.strptime(texto, "%d/%m/%Y").date()


def _data_no_periodo(ddmm: str, de: dt.date, ate: dt.date) -> dt.date:
    """'05/01' num extrato de 20/12/2026 a 10/01/2027 é de 2027. O ano é o
    que põe a data dentro do período (ou o mais perto dele)."""
    dia, mes = (int(x) for x in ddmm.split("/"))
    opcoes = []
    for ano in {de.year - 1, de.year, ate.year, ate.year + 1}:
        try:
            opcoes.append(dt.date(ano, mes, dia))
        except ValueError:
            continue
    if not opcoes:
        raise ErroDoExtrato(f"A data {ddmm} do extrato não existe.")

    def distancia(d):
        if de <= d <= ate:
            return 0
        return min(abs((d - de).days), abs((d - ate).days))
    return min(opcoes, key=distancia)


def _separar(texto: str) -> tuple[str, str, str]:
    """(cliente, documento, categoria). O documento do OMIE é o número da SP
    ("SP1485423252") ou da medição ("PM1492703620"); sem ele, não há como
    saber onde o nome acaba e a categoria começa, e o texto fica inteiro."""
    m = _DOCUMENTO.search(texto)
    if not m:
        return texto.strip(), "", ""
    return texto[:m.start()].strip(), m.group(1), texto[m.end():].strip()


def ler_texto(texto: str) -> dict:
    """Lê o texto do extrato (já tirado do PDF). Separado de `ler_pdf` para
    o teste não precisar de PDF."""
    cabeca = {"banco": "", "agencia": "", "conta": "", "de": None, "ate": None}
    linhas_texto = [l.strip() for l in str(texto or "").splitlines() if l.strip()]
    for l in linhas_texto:
        if not cabeca["banco"] and l.lower().startswith("extrato de "):
            cabeca["banco"] = l[len("extrato de "):].strip()
        m = _CONTA.search(l)
        if m and not cabeca["conta"]:
            cabeca["agencia"], cabeca["conta"] = m.group(1), m.group(2)
        m = _PERIODO.search(l)
        if m and not cabeca["de"]:
            cabeca["de"], cabeca["ate"] = _data_br(m.group(1)), _data_br(m.group(2))
    if not cabeca["de"]:
        raise ErroDoExtrato(
            "Não achei o período (\"Período de … até …\"). Este arquivo é o "
            "extrato de conta corrente gerado pelo OMIE?")

    de, ate = cabeca["de"], cabeca["ate"]
    saldo_anterior = None
    linhas = []
    for l in linhas_texto:
        m = _SALDO_ANTERIOR.match(l)
        if m:
            if saldo_anterior is None:
                saldo_anterior = numero_br(m.group("saldo"))
            continue
        m = _LINHA.match(l)
        if not m:
            continue
        situacao = " ".join(m.group("situacao").split())
        # Cabeçalho e rodapé não têm data no começo; o que sobra com texto
        # demais antes da data não é linha de movimento.
        if len(situacao) > 30:
            continue
        cliente, documento, categoria = _separar(m.group("texto"))
        linhas.append({
            "seq": len(linhas) + 1,
            "data": _data_no_periodo(m.group("data"), de, ate),
            "situacao": situacao,
            "cliente": cliente, "documento": documento, "categoria": categoria,
            "texto": m.group("texto").strip(),
            "valor": numero_br(m.group("valor")),
            "saldo": numero_br(m.group("saldo")),
        })

    if not linhas and saldo_anterior is None:
        raise ErroDoExtrato("Não achei nenhum lançamento neste arquivo.")

    # ⚠️ A CONFERÊNCIA DO PRÓPRIO LEITOR. Cada linha tem o saldo que o OMIE
    # calculou; se a soma daqui não dá o mesmo, faltou (ou sobrou) linha.
    avisos = []
    corrente = saldo_anterior
    for l in linhas:
        if corrente is not None and corrente + l["valor"] != l["saldo"]:
            avisos.append(
                f"Na linha de {l['data']:%d/%m} ({l['texto'][:40]}, {l['valor']}) o "
                f"saldo do OMIE é {l['saldo']}, e a soma daqui dá "
                f"{corrente + l['valor']}: pode haver linha que não consegui ler "
                "logo antes dela.")
        corrente = l["saldo"]
    if saldo_anterior is None:
        avisos.append("O extrato não trouxe o SALDO ANTERIOR: não deu para "
                      "conferir se li todas as linhas.")

    saldo_final = linhas[-1]["saldo"] if linhas else saldo_anterior
    return {**cabeca, "saldo_anterior": saldo_anterior, "saldo_final": saldo_final,
            "linhas": linhas, "avisos": avisos, "confere": not avisos}


def ler_pdf(conteudo: bytes) -> dict:
    """O PDF do OMIE → `ler_texto`.

    ⚠️ `use_text_flow`: na leitura comum, um nome comprido que invade a coluna
    do documento sai embaralhado com ele ("LTDAS-MP1E490124534") — as letras
    são ordenadas pela posição, e as duas colunas se sobrepõem. Na ordem em
    que o PDF foi escrito, cada campo sai inteiro.
    """
    import pdfplumber
    if not conteudo or not bytes(conteudo[:5]).startswith(b"%PDF"):
        raise ErroDoExtrato("O arquivo não é um PDF.")
    partes = []
    try:
        with pdfplumber.open(io.BytesIO(conteudo)) as pdf:
            for pagina in pdf.pages:
                partes.append(pagina.extract_text(use_text_flow=True) or "")
    except ErroDoExtrato:
        raise
    except Exception as e:  # noqa: BLE001 — PDF quebrado vira frase
        raise ErroDoExtrato(f"Não consegui abrir o PDF: {e}") from e
    return ler_texto("\n".join(partes))


# ---------------------------------------------------------------------------
# 2. CASAR AS DUAS LISTAS
# ---------------------------------------------------------------------------
def _palavras(texto: str) -> set:
    cru = unicodedata.normalize("NFKD", str(texto or "").upper())
    cru = "".join(c for c in cru if not unicodedata.combining(c))
    return {p for p in re.findall(r"[A-Z]{3,}", cru)
            if p not in {"LTDA", "PIX", "TED", "PAGTO", "PAGAMENTO", "ELETRON",
                         "COBRANCA", "TRANSF", "ENVIADO", "RECEBIDO", "BOLETO"}}


def _parecido(banco: dict, omie: dict) -> int:
    """Quantas palavras o histórico do banco e o cliente do OMIE dividem. Só
    desempata quando há dois candidatos iguais em data e valor."""
    return len(_palavras(f"{banco.get('descricao')} {banco.get('documento')}")
               & _palavras(omie.get("cliente") or omie.get("texto")))


def proximo_dia_util(d: dt.date, feriados: set) -> dt.date:
    d = d + dt.timedelta(days=1)
    while d.weekday() >= 5 or d in feriados:
        d += dt.timedelta(days=1)
    return d


def _dia_util_de(d: dt.date, feriados: set) -> dt.date:
    """O dia útil em que um movimento de `d` aparece: ele mesmo, se útil; o
    seguinte, se cair em fim de semana ou feriado."""
    if d.weekday() < 5 and d not in feriados:
        return d
    return proximo_dia_util(d, feriados)


def casar(banco: list, omie: list, feriados: set | None = None,
          de: dt.date | None = None, ate: dt.date | None = None) -> dict:
    """Junta as linhas do banco (`{id, data, valor, descricao, documento,
    conciliado}`) com as do OMIE (`ler_texto(...)["linhas"]`).

    `de`/`ate`: o período do extrato do OMIE. Linha do banco FORA dele entra
    só para casar (o sábado do dia 31 que caiu na segunda do mês seguinte) —
    sobrando, não é cobrada como "falta no OMIE".

    Devolve `{"grupos": [...], "resumo": {...}}`; cada grupo é
    `{"tipo", "banco": [...], "omie": [...], "dias", "diferenca"}`.
    """
    feriados = feriados or set()
    b_livres = {i: l for i, l in enumerate(sorted(
        banco, key=lambda l: (l["data"], l.get("id") or 0)))}
    o_livres = {i: l for i, l in enumerate(omie)}
    grupos = []

    def juntar(tipo, bs, os_, dias=0, diferenca=Decimal("0")):
        for i in bs:
            b_livres.pop(i)
        for i in os_:
            o_livres.pop(i)
        grupos.append({"tipo": tipo, "b": list(bs), "o": list(os_),
                       "dias": dias, "diferenca": diferenca})

    def util(d):
        return _dia_util_de(d, feriados)

    # Passo 1 — mesmo dia, mesmo valor. Empate: o nome mais parecido.
    for ib, b in list(b_livres.items()):
        candidatos = [io_ for io_, o in o_livres.items()
                      if o["data"] == b["data"] and o["valor"] == b["valor"]]
        if candidatos:
            melhor = max(candidatos, key=lambda io_: _parecido(b, o_livres[io_]))
            juntar("igual", [ib], [melhor])

    # Passo 2 — fim de semana/feriado num lado, próximo dia útil no outro.
    for ib, b in list(b_livres.items()):
        candidatos = [io_ for io_, o in o_livres.items()
                      if o["valor"] == b["valor"] and o["data"] != b["data"]
                      and util(o["data"]) == util(b["data"])]
        if candidatos:
            melhor = max(candidatos, key=lambda io_: _parecido(b, o_livres[io_]))
            juntar("dia_util", [ib], [melhor],
                   dias=(b["data"] - o_livres[melhor]["data"]).days)

    # Passo 3 — mesmo valor, poucos dias de diferença. O mais perto primeiro.
    pares = sorted(
        ((abs((b["data"] - o["data"]).days), ib, io_)
         for ib, b in b_livres.items() for io_, o in o_livres.items()
         if o["valor"] == b["valor"]
         and abs((b["data"] - o["data"]).days) <= FOLGA_DE_DIAS),
        key=lambda t: t[0])
    for _dist, ib, io_ in pares:
        if ib in b_livres and io_ in o_livres:
            juntar("data_diferente", [ib], [io_],
                   dias=(b_livres[ib]["data"] - o_livres[io_]["data"]).days)

    # Passo 4 — a SOMA: um de um lado é a soma de 2 a 4 do outro, no mesmo
    # dia útil e com o mesmo sinal. Primeiro um-no-banco = vários-no-OMIE (o
    # caso que ele contou), depois o contrário.
    def procurar_soma(alvos, fontes, tipo, alvo_e_banco):
        for ia, a in sorted(list(alvos.items()), key=lambda t: -abs(t[1]["valor"])):
            if ia not in alvos:
                continue
            candidatos = [i for i, f in fontes.items()
                          if util(f["data"]) == util(a["data"])
                          and (f["valor"] > 0) == (a["valor"] > 0)
                          and abs(f["valor"]) < abs(a["valor"])]
            achado = None
            for tamanho in range(2, SOMA_MAXIMA + 1):
                if tamanho == 4 and len(candidatos) > CANDIDATOS_PARA_QUATRO:
                    break
                if tamanho == 3 and len(candidatos) > CANDIDATOS_PARA_TRES:
                    break
                for combo in itertools.combinations(candidatos, tamanho):
                    if sum(fontes[i]["valor"] for i in combo) == a["valor"]:
                        achado = combo
                        break
                if achado:
                    break
            if achado:
                if alvo_e_banco:
                    juntar(tipo, [ia], achado)
                else:
                    juntar(tipo, achado, [ia])

    procurar_soma(b_livres, o_livres, "soma_omie", True)
    procurar_soma(o_livres, b_livres, "soma_banco", False)

    # Passo 5 — mesmo dia útil, valor um pouco diferente: provável o mesmo
    # lançamento com valor errado (ou juros). É sugestão, e a tela diz isso.
    pares = []
    for ib, b in b_livres.items():
        for io_, o in o_livres.items():
            if util(b["data"]) != util(o["data"]):
                continue
            if (b["valor"] > 0) != (o["valor"] > 0):
                continue
            diferenca = b["valor"] - o["valor"]
            teto = max(DIFERENCA_PEQUENA, abs(o["valor"]) * DIFERENCA_PERCENTUAL)
            if diferenca and abs(diferenca) <= teto:
                pares.append((abs(diferenca), ib, io_, diferenca))
    for _d, ib, io_, diferenca in sorted(pares, key=lambda t: t[0]):
        if ib in b_livres and io_ in o_livres:
            juntar("valor_diferente", [ib], [io_], diferenca=diferenca,
                   dias=(b_livres[ib]["data"] - o_livres[io_]["data"]).days)

    # O que sobrou. Do banco, só o que está DENTRO do período do OMIE.
    for ib, b in list(b_livres.items()):
        if (de and b["data"] < de) or (ate and b["data"] > ate):
            continue
        juntar("so_banco", [ib], [])
    for io_ in list(o_livres):
        juntar("so_omie", [], [io_])

    banco_ordenado = dict(enumerate(sorted(
        banco, key=lambda l: (l["data"], l.get("id") or 0))))
    for g in grupos:
        g["banco"] = [banco_ordenado[i] for i in g.pop("b")]
        g["omie"] = [omie[i] for i in g.pop("o")]
        g["rotulo"] = TIPOS[g["tipo"]]
        datas = [l["data"] for l in g["banco"] + g["omie"]]
        g["data"] = min(datas)
        # O OMIE diz "Não conciliado" mas o banco tem o lançamento: é o que se
        # pode conciliar lá. O contrário — "Conciliado" no OMIE e nada no
        # banco — é o alarme mais sério da tela.
        g["omie_pendente"] = bool(g["banco"]) and any(
            "nao" in _sem_acento(o["situacao"]) for o in g["omie"])
        g["omie_conciliado_sem_banco"] = (not g["banco"]) and any(
            _sem_acento(o["situacao"]).startswith("conciliado") for o in g["omie"])

    grupos.sort(key=lambda g: (ORDEM.index(g["tipo"]), g["data"]))
    return {"grupos": grupos, "resumo": _resumo(grupos)}


def _sem_acento(texto: str) -> str:
    cru = unicodedata.normalize("NFKD", str(texto or "").lower())
    return "".join(c for c in cru if not unicodedata.combining(c))


def _resumo(grupos: list) -> dict:
    por_tipo = {t: {"quantos": 0, "banco": Decimal("0"), "omie": Decimal("0")}
                for t in TIPOS}
    for g in grupos:
        t = por_tipo[g["tipo"]]
        t["quantos"] += 1
        t["banco"] += sum((l["valor"] for l in g["banco"]), Decimal("0"))
        t["omie"] += sum((l["valor"] for l in g["omie"]), Decimal("0"))
    casados = sum(por_tipo[t]["quantos"] for t in
                  ("igual", "dia_util", "data_diferente", "soma_omie", "soma_banco"))
    return {"por_tipo": por_tipo, "casados": casados,
            "conferir": por_tipo["valor_diferente"]["quantos"],
            "so_banco": por_tipo["so_banco"], "so_omie": por_tipo["so_omie"],
            "omie_pendentes": sum(1 for g in grupos if g["omie_pendente"]),
            "omie_conciliado_sem_banco": sum(
                1 for g in grupos if g["omie_conciliado_sem_banco"])}


# ---------------------------------------------------------------------------
# 3. A PLANILHA DA COMPARAÇÃO
# ---------------------------------------------------------------------------
def xlsx(conta: dict, extrato: dict, resultado: dict, saldos: dict) -> bytes:
    from openpyxl import Workbook
    from openpyxl.styles import Font
    from openpyxl.utils import get_column_letter

    planilha = Workbook()
    aba = planilha.active
    aba.title = "Comparação"
    aba.append([f"Banco × OMIE — {conta.get('nome', '')}"])
    aba["A1"].font = Font(bold=True, size=13)
    aba.append([f"Período do OMIE: {extrato['de']:%d/%m/%Y} a {extrato['ate']:%d/%m/%Y}"])
    aba.append(["Saldo final no OMIE", extrato.get("saldo_final"),
                "Saldo aqui no mesmo dia", saldos.get("banco_final")])
    aba.append([])
    cabecalho = ["Como casou", "Data banco", "Histórico do banco", "Valor banco",
                 "Data OMIE", "Cliente ou fornecedor (OMIE)", "Documento",
                 "Categoria", "Valor OMIE", "Situação no OMIE", "Diferença",
                 "Juros e multa somados"]
    aba.append(cabecalho)
    for celula in aba[5]:
        celula.font = Font(bold=True)
    for g in resultado["grupos"]:
        altura = max(len(g["banco"]), len(g["omie"]), 1)
        for i in range(altura):
            b = g["banco"][i] if i < len(g["banco"]) else {}
            o = g["omie"][i] if i < len(g["omie"]) else {}
            aba.append([
                g["rotulo"] if i == 0 else "",
                b.get("data"), b.get("descricao") or "", b.get("valor"),
                o.get("data"), o.get("cliente") or o.get("texto") or "",
                o.get("documento") or "", o.get("categoria") or "",
                o.get("valor"), o.get("situacao") or "",
                g["diferenca"] if (i == 0 and g["diferenca"]) else None,
                o.get("detalhe_acrescimo") or ""])
    for i, largura in enumerate([34, 12, 44, 14, 12, 40, 16, 34, 14, 16, 12, 40], start=1):
        aba.column_dimensions[get_column_letter(i)].width = largura
    for linha in aba.iter_rows(min_row=6):
        for c in (1, 4):
            linha[c].number_format = "DD/MM/YYYY"
        for c in (3, 8, 10):
            linha[c].number_format = "#,##0.00"
    aba.freeze_panes = "A6"
    memoria = io.BytesIO()
    planilha.save(memoria)
    return memoria.getvalue()


# ---------------------------------------------------------------------------
# 4. QUAL CONTA É ESTA, E A COMPARAÇÃO GUARDADA PARA A PLANILHA
# ---------------------------------------------------------------------------
def _digitos(texto) -> str:
    return re.sub(r"\D", "", str(texto or "")).lstrip("0")


def conta_que_casa(numero_do_pdf: str, contas_com_numeros: list) -> int | None:
    """O id da conta cujo número é o do PDF ("92945-8"). Aceita com e sem o
    dígito verificador, que cada banco escreve de um jeito.
    `contas_com_numeros`: [(id, {"929458", ...})]."""
    d = _digitos(numero_do_pdf)
    if len(d) < 4:
        return None
    jeitos = {d, d[:-1]}
    achadas = [cid for cid, numeros in contas_com_numeros
               if any(n in jeitos or n[:-1] == d
                      for n in numeros if len(n) >= 4)]
    return achadas[0] if len(achadas) == 1 else None


# A planilha da comparação sai do MESMO extrato lido, sem pedir o PDF de novo.
# Fica na memória do serviço (um processo só — ver CLAUDE.md, gunicorn) por
# duas horas; depois disso, é soltar o PDF outra vez.
_GUARDADAS: dict = {}
_VALIDADE_S = 2 * 3600
_MAXIMO_GUARDADAS = 20


def guardar(conta_id: int, extrato: dict) -> str:
    import secrets
    import time
    agora_s = time.time()
    for chave in [k for k, (quando, *_r) in _GUARDADAS.items()
                  if agora_s - quando > _VALIDADE_S]:
        _GUARDADAS.pop(chave, None)
    while len(_GUARDADAS) >= _MAXIMO_GUARDADAS:
        _GUARDADAS.pop(min(_GUARDADAS, key=lambda k: _GUARDADAS[k][0]))
    chave = secrets.token_urlsafe(12)
    _GUARDADAS[chave] = (agora_s, int(conta_id), extrato)
    return chave


def recuperar(chave: str) -> tuple | None:
    """(conta_id, extrato) ou None se expirou."""
    import time
    item = _GUARDADAS.get(str(chave or ""))
    if not item or time.time() - item[0] > _VALIDADE_S:
        return None
    return item[1], item[2]


# ---------------------------------------------------------------------------
# 5. BUSCAR O EXTRATO DIRETO NO OMIE (18/12/2026)
#
# O dono, depois de ver a tela pelo PDF: *"se você consegue buscar no OMIE,
# faça isso, é o ideal, mais rápido e instantâneo."* É a MESMA consulta que a
# conferência de saldo do painel usa (`ListarExtrato`, em `financas/extrato/`).
#
# ⚠️ O FORMATO DA RESPOSTA NÃO FOI CONFERIDO CONTRA O OMIE REAL DAQUI — a
# máquina do chat não alcança o OMIE. Os nomes vêm de quem usa a mesma consulta
# em projetos públicos: `nSaldoAnterior`, `nSaldoAtual` e a lista
# `listaMovimentos`, cada um com `dDataLancamento`, `nValorDocumento`,
# `cNatureza` (P paga, R recebe), `cSituacao`, `cDesCliente`, `cNumero`,
# `cDesCategoria` e `nSaldo`. Duas armadilhas relatadas por eles:
#   1. no meio dos movimentos vêm LINHAS DE SALDO do dia — sem natureza e com
#      valor zero — que não são lançamento;
#   2. o sinal: o valor pode vir sem sinal, e quem diz se saiu é a natureza.
# POR ISSO A LEITURA SE CONFERE PELO SALDO, igual à do PDF: o saldo anterior
# mais os lançamentos tem de dar o saldo final. Se não der, a tela diz, e a
# resposta crua pode ser baixada para acertar a leitura com o dado de verdade.
# ---------------------------------------------------------------------------
def _campo(d: dict, *nomes, contem: str = ""):
    """O primeiro campo que existe, pelo nome exato (sem caixa) ou que contenha
    um pedaço. O OMIE varia a grafia entre consultas."""
    baixo = {str(k).lower(): v for k, v in d.items()}
    for nome in nomes:
        if nome.lower() in baixo and baixo[nome.lower()] not in (None, ""):
            return baixo[nome.lower()]
    if contem:
        for k, v in baixo.items():
            if contem in k and v not in (None, ""):
                return v
    return None


def _decimal(v) -> Decimal | None:
    if v is None or v == "":
        return None
    if isinstance(v, (int, float, Decimal)):
        return Decimal(str(v)).quantize(Decimal("0.01"))
    texto = str(v).strip()
    try:
        if "," in texto:
            return numero_br(texto).quantize(Decimal("0.01"))
        return Decimal(texto).quantize(Decimal("0.01"))
    except Exception:  # noqa: BLE001 — número ilegível é "não achei"
        return None


def _data_omie(v) -> dt.date | None:
    for formato in ("%d/%m/%Y", "%Y-%m-%d", "%d/%m/%y"):
        try:
            return dt.datetime.strptime(str(v).strip()[:10], formato).date()
        except (TypeError, ValueError):
            continue
    return None


def _lista_de_movimentos(resposta) -> list:
    if not isinstance(resposta, dict):
        return []
    for chave in ("listaMovimentos", "lista_movimentos", "movimentos"):
        for k, v in resposta.items():
            if str(k).lower() == chave.lower() and isinstance(v, list):
                return v
    # Qualquer lista de registros, no primeiro nível.
    for v in resposta.values():
        if isinstance(v, list) and v and isinstance(v[0], dict):
            return v
    return []


def _ler_movimentos(brutos: list, assinar_pela_natureza: bool) -> list:
    linhas = []
    for m in brutos:
        if not isinstance(m, dict):
            continue
        natureza = str(_campo(m, "cNatureza") or "").strip().upper()[:1]
        valor = _decimal(_campo(m, "nValorDocumento", "nValor", "nValorLancamento"))
        situacao = " ".join(str(_campo(m, "cSituacao", "cStatus") or "").split())
        if valor is None:
            continue
        # A linha de SALDO do dia: sem natureza e zerada (armadilha 1).
        if not natureza and valor == 0:
            continue
        if "previs" in _sem_acento(situacao):
            continue
        if assinar_pela_natureza and natureza in ("P", "R"):
            valor = -abs(valor) if natureza == "P" else abs(valor)
        data = _data_omie(_campo(m, "dDataLancamento", "dDtLancamento", "dData",
                                 contem="ddata"))
        if not data:
            continue
        cliente = str(_campo(m, "cDesCliente", "cRazCliente", "cNomeCliente",
                             "cDescricao") or "").strip()
        documento = str(_campo(m, "cNumero", "cNumDocumento", "cDocumento") or "").strip()
        categoria = str(_campo(m, "cDesCategoria", "cCodCategoria") or "").strip()
        linhas.append({
            "seq": len(linhas) + 1, "data": data, "situacao": situacao or "—",
            "cliente": cliente, "documento": documento, "categoria": categoria,
            "texto": " ".join(p for p in (cliente, documento, categoria) if p),
            "valor": valor, "saldo": _decimal(_campo(m, "nSaldo")),
        })
    # O extrato vem em ordem de data; o `sorted` é estável e não embaralha o dia.
    return sorted(linhas, key=lambda l: l["data"])


def ler_resposta_do_omie(resposta, de: dt.date, ate: dt.date,
                         banco: str = "", agencia: str = "", conta: str = "") -> dict:
    """A resposta do `ListarExtrato` → o mesmo formato de `ler_texto`.

    O sinal é decidido PELO SALDO: lê dos dois jeitos (valor como veio, e
    valor assinado pela natureza) e fica com o que fecha o saldo final. Se
    nenhum fecha, fica com o assinado pela natureza e a tela avisa."""
    if not isinstance(resposta, dict):
        raise ErroDoExtrato("O OMIE não devolveu um extrato.")
    anterior = _decimal(_campo(resposta, "nSaldoAnterior", contem="saldoanterior"))
    final = _decimal(_campo(resposta, "nSaldoAtual", "nSaldoFinal",
                            contem="saldoatual"))
    brutos = _lista_de_movimentos(resposta)

    opcoes = [_ler_movimentos(brutos, True), _ler_movimentos(brutos, False)]
    escolhida, fecha = opcoes[0], False
    if anterior is not None and final is not None:
        for linhas in opcoes:
            if anterior + sum((l["valor"] for l in linhas), Decimal("0")) == final:
                escolhida, fecha = linhas, True
                break

    avisos = []
    if anterior is None or final is None:
        avisos.append("O OMIE não trouxe o saldo anterior e o final com os nomes "
                      "que conheço: não deu para conferir se li todas as linhas. "
                      "Baixe a resposta do OMIE e me mande.")
    elif not fecha:
        soma = anterior + sum((l["valor"] for l in escolhida), Decimal("0"))
        avisos.append(f"O saldo não fechou: o OMIE diz {final} no fim, e o saldo "
                      f"anterior ({anterior}) mais os lançamentos lidos dá {soma}. "
                      "Pode haver lançamento que eu li errado — baixe a resposta "
                      "do OMIE e me mande.")
    if not escolhida and not avisos and anterior != final:
        avisos.append("O OMIE não devolveu nenhum lançamento no período.")

    # O saldo de cada linha, como no PDF: o OMIE manda o dele quando tem; o
    # daqui preenche o que faltar.
    corrente = anterior
    for l in escolhida:
        if corrente is not None:
            corrente += l["valor"]
            if l["saldo"] is None:
                l["saldo"] = corrente

    return {"banco": banco, "agencia": agencia, "conta": conta, "de": de, "ate": ate,
            "saldo_anterior": anterior,
            "saldo_final": final if final is not None else corrente,
            "linhas": escolhida, "avisos": avisos, "confere": not avisos,
            "origem": "omie"}


PERIODO_MAXIMO_DIAS = 186


def buscar_no_omie(codigo_conta_omie, de: dt.date, ate: dt.date, cliente=None) -> dict:
    """Uma chamada ao OMIE. Devolve `{"resposta": crua}` — quem lê é
    `ler_resposta_do_omie`. A crua fica guardada para poder ser baixada."""
    if not codigo_conta_omie:
        raise ErroDoExtrato(
            "Esta conta não tem o código da conta corrente no OMIE. Ele se põe "
            "em Contas, na tela da conciliação (o mesmo usado para lançar tarifas).")
    if ate < de:
        raise ErroDoExtrato("A data final é antes da inicial.")
    if (ate - de).days > PERIODO_MAXIMO_DIAS:
        raise ErroDoExtrato("O período vai até seis meses por vez.")
    if cliente is None:
        from .conciliacao_omie import _cliente
        cliente = _cliente()
    try:
        return {"resposta": cliente.extrato(int(codigo_conta_omie),
                                            f"{de:%d/%m/%Y}", f"{ate:%d/%m/%Y}")}
    except Exception as e:  # noqa: BLE001 — a frase do OMIE vai para a tela
        raise ErroDoExtrato(f"O OMIE não respondeu ao pedido do extrato: {e}") from e


# ---------------------------------------------------------------------------
# 6. JUROS, MULTA E DESCONTO DA BAIXA (20/12/2026)
#
# O dono: *"você precisa somar, senão nunca vai bater."* O extrato do OMIE traz
# o título pelo valor ORIGINAL; o banco debita o que foi pago de fato — com
# juros e multa do boleto atrasado, ou menos o desconto. Sem somar, todo
# pagamento atrasado caía em "valor diferente" ou em "só de um lado".
#
# DE ONDE VEM: da cópia do OMIE que o painel guarda (`painel.movimentos`, a
# mesma do `aportes_de_para`), que já tem juros, multa e desconto de cada
# baixa. ZERO chamada a mais ao OMIE. O preço: a cópia é atualizada de
# madrugada, então baixa feita HOJE ainda não está nela — essa continua
# aparecendo como "valor diferente", como antes.
#
# A REGRA, e ela não soma duas vezes: só mexe na linha cujo valor é IGUAL ao
# valor do título baixado naquele dia, naquela conta, e que tem acréscimo ou
# desconto. Se o OMIE já tiver posto o valor pago na linha, ela não bate com
# o valor do título e fica como veio.
# ---------------------------------------------------------------------------
def _dias(de: dt.date, ate: dt.date) -> list:
    return [f"{de + dt.timedelta(days=n):%d/%m/%Y}"
            for n in range((ate - de).days + 1)]


def acrescimos_das_baixas(codigo_conta_omie, de: dt.date, ate: dt.date,
                          consultar=None) -> list:
    """As baixas com juros, multa ou desconto da conta no período, lidas da
    cópia do OMIE do painel. Lista vazia se a cópia não responder — a
    comparação segue sem a soma, e a tela diz."""
    if not codigo_conta_omie or ate < de:
        return []
    if consultar is None:
        from .db import consultar
    dias = _dias(de, ate)
    marcas = ", ".join(["?"] * len(dias))
    linhas = consultar(
        "SELECT ncodtitulo, ddtpagamento, nvalortitulo, nvalpago, "
        "       COALESCE(njuros, 0), COALESCE(nmulta, 0), COALESCE(ndesconto, 0) "
        "  FROM painel.movimentos "
        " WHERE ncodcc = ? AND cliquidado = 'S' "
        "   AND (COALESCE(njuros, 0) <> 0 OR COALESCE(nmulta, 0) <> 0 "
        "        OR COALESCE(ndesconto, 0) <> 0 "
        "        OR ABS(COALESCE(nvalpago, 0)) <> ABS(COALESCE(nvalortitulo, 0))) "
        f"  AND ddtpagamento IN ({marcas})",
        tuple([int(codigo_conta_omie)] + dias))
    saida = []
    for cod, dia, titulo, pago, juros, multa, desconto in linhas:
        data = _data_omie(dia)
        titulo = _decimal(titulo)
        if not data or not titulo:
            continue
        saida.append({"codigo": cod, "data": data, "titulo": abs(titulo),
                      "pago": abs(_decimal(pago) or Decimal("0")),
                      "juros": _decimal(juros) or Decimal("0"),
                      "multa": _decimal(multa) or Decimal("0"),
                      "desconto": _decimal(desconto) or Decimal("0")})
    return saida


def somar_acrescimos(linhas: list, baixas: list) -> dict:
    """Soma juros e multa (e tira o desconto) nas linhas do OMIE que trazem o
    valor original do título. Mexe nas linhas no lugar; devolve o resumo."""
    usadas, mexidas, total = set(), 0, Decimal("0")
    for b in baixas:
        extra = b["juros"] + b["multa"] - b["desconto"]
        # Baixa com o valor pago maior que o título, mas sem juros preenchido
        # (quem baixou digitou o total): a diferença é o acréscimo.
        sem_detalhe = not extra and b["pago"] and b["pago"] != b["titulo"]
        if sem_detalhe:
            extra = b["pago"] - b["titulo"]
        if not extra:
            continue
        for i, l in enumerate(linhas):
            if i in usadas or l.get("acrescimo") or l["data"] != b["data"]:
                continue
            if abs(l["valor"]) != b["titulo"]:
                continue
            sinal = -1 if l["valor"] < 0 else 1
            l["valor_titulo"] = l["valor"]
            l["acrescimo"] = extra
            l["valor"] = sinal * (b["titulo"] + extra)
            texto = f"título {b['titulo']:.2f}"
            if sem_detalhe:
                texto += f" + diferença paga {extra:.2f}"
            if b["juros"]:
                texto += f" + juros {b['juros']:.2f}"
            if b["multa"]:
                texto += f" + multa {b['multa']:.2f}"
            if b["desconto"]:
                texto += f" − desconto {b['desconto']:.2f}"
            l["detalhe_acrescimo"] = texto.replace(".", ",")
            usadas.add(i)
            mexidas += 1
            total += extra
            break
    return {"linhas": mexidas, "total": total}
