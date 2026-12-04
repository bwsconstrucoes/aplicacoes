# -*- coding: utf-8 -*-
"""
O RELATÓRIO DA FOLHA ABERTA — em Excel e em PDF. 01/10/2026.

Pedido dele: *"relatórios excel e pdf (…) o relatório do que eu visualizo em tela,
além de poder ver o agrupamento do pagamento. Por obra, por conta e etc."*

O que sai, nas duas versões:

  - a LISTA DA TELA, com os mesmos filtros que estão marcados na lateral — o
    relatório é "o que estou vendo", não a folha inteira (a não ser que não haja
    filtro nenhum). O cabeçalho diz quais filtros valiam;
  - os AGRUPAMENTOS: por obra (do ponto), por conta de pagamento, por obra da
    contabilidade (filial), por setor e por situação.

⚠️ OS AGRUPAMENTOS DE PAGAMENTO SÓ SOMAM QUEM VAI RECEBER (`entra`). Quem você
tirou, quem não casou com o cadastro e quem tem valor zero aparecem na lista e no
agrupamento por situação, mas NÃO no por obra e no por conta: esses dois são "de
onde sai o dinheiro", e somar quem não vai ser pago diria que uma obra custa mais
do que vai custar. O por obra divide cada pessoa pelos dias em cada obra — a
mesma divisão do arquivo de pagamento.

⚠️ NÃO É O FECHAMENTO. Sai da conta de agora: recarregar o ponto ou mexer nas
marcações muda o relatório. O cabeçalho diz isso.

⚠️ SÓ QUEM RECEBE, desde 02/10/2026. O dono: *"está aparecendo as pessoas que
não entram, que se não entra, não entra, não precisa sair desse relatório. Faz é
confundir."* A lista e os agrupamentos levam só quem está incluído no pagamento.

⚠️ E O RELATÓRIO PODE SAIR POR CONTA (mesmo dia): *"e se eu quiser só o PDF de
uma determinada conta (…) se eu precisar desses relatórios divididos, ou se eu
precisar juntos"*. `recortar_por_conta` deixa em cada pessoa só a parte paga
pela conta pedida — quem trabalhou em obras de duas contas aparece nas duas, cada
uma com a sua parte, e a soma das contas fecha com o total.

Este módulo não lê banco: recebe o que `folha_gestao.montar` já montou para a tela
e as contas das obras. Por isso a tela e o relatório não têm como divergir.
"""
from __future__ import annotations

import io
from decimal import Decimal

CENTAVO = Decimal("0.01")
SEM_OBRA = "(sem obra)"
SEM_CONTA = "(sem conta)"

ROTULO_DO_FILTRO = {
    "conta": "Conta de pagamento",
    "obra": "Obra do ponto",
    "obra_cadastro": "Obra do cadastro",
    "situacao": "Situação",
    "fase": "Fase Atual",
    "filial": "Obra da contabilidade",
    "setor": "Setor da contabilidade",
    "origem": "Como a obra foi definida",
}
ROTULO_DO_VALOR_ESPECIAL = {
    "__varias": "pagas em mais de uma conta",
    "__atencao": "afastados e desativar",
    "ponto": "pelas batidas de ponto",
    "regra": "pela regra de rateio",
    "mao": "ajuste manual na linha",
}

MIME_XLSX = ("application/vnd.openxmlformats-officedocument"
             ".spreadsheetml.sheet")


def _dias(valor) -> Decimal:
    """Dias podem ser meia diária (0,5) — nunca truncar para inteiro."""
    try:
        return Decimal(str(valor or 0))
    except Exception:  # noqa: BLE001
        return Decimal("0")


def dias_txt(valor) -> str:
    """7 → "7"; 2.5 → "2,5"."""
    d = _dias(valor)
    texto = f"{d.normalize():f}" if d else "0"
    return texto.replace(".", ",")


def datas_txt(pessoa) -> str:
    """Os dias trabalhados, curtos: "Dias: 01, 02, 05, 08/09". Vazio quando a
    folha não guarda o dia a dia (o auxílio guarda só a quantidade)."""
    import datetime as _dt
    datas = sorted({d.get("data") for d in (pessoa.get("por_dia") or [])
                    if isinstance(d.get("data"), _dt.date)})
    if not datas:
        return ""
    por_mes: dict = {}
    for d in datas:
        por_mes.setdefault((d.year, d.month), []).append(f"{d.day:02d}")
    partes = [", ".join(dias) + f"/{mes:02d}" for (ano, mes), dias in sorted(por_mes.items())]
    return "Dias: " + "; ".join(partes)


# ---------------------------------------------------------------------------
# O 13º É CONTADO EM MESES (30/11/2026)
# ---------------------------------------------------------------------------
# No 13º cada mês vale 1/12 (os avos): o dinheiro de cada obra é a fração dos MESES em
# que a pessoa esteve nela — e o mês que veio do relatório anual é UMA entrada (o dia
# 1), não trinta dias. Contado em "dias", o relatório misturava as duas coisas: oito
# meses do relatório anual viravam "8 dias" ao lado de 44 dias reais, e o número não
# explicava o dinheiro. O dono: *"vai para uma parceria, ele vai estranhar. Tem que
# colocar direito isso aí."* A tela continua como está (decisão dele, 30/11/2026).

_MES_CURTO = ("jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out",
              "nov", "dez")


def e_decimo(folha) -> bool:
    from .folha_sintetica import DECIMOS
    return str((folha or {}).get("tipo") or "") in DECIMOS


def meses(valor) -> Decimal:
    """Os meses arredondados em duas casas (1/3 de mês → 0,33)."""
    return _dias(valor).quantize(Decimal("0.01"))


def meses_txt(valor) -> str:
    """8 → "8"; 1,5 → "1,5"; 1/3 → "0,33"."""
    return dias_txt(meses(valor))


def _faixas(numeros) -> str:
    """[1,2,3,5] → "jan a mar, mai"."""
    saida, i = [], 0
    numeros = sorted(set(numeros))
    while i < len(numeros):
        j = i
        while j + 1 < len(numeros) and numeros[j + 1] == numeros[j] + 1:
            j += 1
        if j - i >= 2:
            saida.append(f"{_MES_CURTO[numeros[i] - 1]} a {_MES_CURTO[numeros[j] - 1]}")
        else:
            saida.extend(_MES_CURTO[n - 1] for n in numeros[i:j + 1])
        i = j + 1
    return ", ".join(saida)


def meses_do_ano_txt(pessoa) -> str:
    """Os meses que contaram no 13º: "Meses: jan a ago (relatório anual); set a nov
    (ponto)". O relatório anual diz a obra do mês inteiro; o ponto, dia a dia."""
    do_anual, do_ponto = set(), set()
    for d in pessoa.get("por_dia") or []:
        data = d.get("data")
        if not hasattr(data, "month"):
            continue
        (do_anual if d.get("mes_inteiro") else do_ponto).add(data.month)
    do_ponto -= do_anual
    partes = []
    if do_anual:
        partes.append(f"{_faixas(do_anual)} (relatório anual)")
    if do_ponto:
        partes.append(f"{_faixas(do_ponto)} (ponto)")
    return ("Meses: " + "; ".join(partes)) if partes else ""


def _com_meses(p: dict) -> dict:
    """A pessoa do 13º com os meses: em cada obra (`meses`, o peso da apropriação) e no
    total; o resumo das obras e o valor por mês. Obra sem peso (regra de rateio,
    ajuste de mão) fica sem meses — e o total também, para não contar pela metade."""
    partes = [dict(x, meses=meses(x["peso"])) if x.get("peso") is not None else dict(x)
              for x in (p.get("por_obra") or [])]
    com = [x for x in partes if "meses" in x]
    total = (sum((_dias(x["peso"]) for x in partes if x.get("peso") is not None),
                 Decimal("0")) if com and len(com) == len(partes) else None)
    return {**p, "por_obra": partes,
            "meses": meses(total) if total is not None else None,
            "valor_por_mes": ((_dinheiro(p.get("valor")) / total).quantize(Decimal("0.01"))
                              if total else None),
            "obras_resumo": _resumo_em_meses(partes) or p.get("obras_resumo") or ""}


def _resumo_em_meses(partes) -> str:
    """"ABC (8 meses), DEF (1,5 mês)"."""
    def um(x):
        if "meses" not in x:
            return str(x.get("obra") or SEM_OBRA)
        m = x["meses"]
        return f"{x.get('obra') or SEM_OBRA} ({meses_txt(m)} {'mês' if m <= 1 else 'meses'})"
    return ", ".join(um(x) for x in partes)


def _dinheiro(valor) -> Decimal:
    try:
        return Decimal(str(valor or 0)).quantize(CENTAVO)
    except Exception:  # noqa: BLE001 — texto estranho vira zero, não 500
        return Decimal("0.00")


def _percentual(parte, total) -> Decimal:
    total = _dinheiro(total)
    if total <= 0:
        return Decimal("0.00")
    return (_dinheiro(parte) * 100 / total).quantize(CENTAVO)


def filtros_em_texto(filtros, rotulo_da_situacao=None) -> list:
    """`["Obra do ponto: ABC, DEF", …]` — o que estava marcado, em português."""
    from .folha_gestao import CHAVES_DE_FILTRO, _marcados
    rotulo_da_situacao = rotulo_da_situacao or {}
    saida = []
    busca = " ".join(str((filtros or {}).get("busca") or "").split())
    if busca:
        saida.append(f'Procura: "{busca}"')
    for chave in CHAVES_DE_FILTRO:
        valores = sorted(_marcados(filtros, chave))
        if not valores:
            continue
        legiveis = [rotulo_da_situacao.get(v) if chave == "situacao" else
                    ROTULO_DO_VALOR_ESPECIAL.get(v, v) for v in valores]
        saida.append(f"{ROTULO_DO_FILTRO[chave]}: "
                     + ", ".join(str(v) for v in legiveis if v))
    return saida


def agrupamentos(pessoas, contas_por_obra) -> dict:
    """Os agrupamentos do relatório. FUNÇÃO PURA.

    `pessoas`: as linhas da tela (`montar()["pessoas"]`, já filtradas).
    `contas_por_obra`: `{OBRA: conta}`."""
    contas_por_obra = {str(k).upper(): v for k, v in (contas_por_obra or {}).items()}
    pagas = [p for p in (pessoas or []) if p.get("entra")]
    total_pago = sum((_dinheiro(p.get("valor")) for p in pagas), Decimal("0.00"))

    # --- por obra e por conta: a divisão de cada pessoa pelos dias -------
    obras: dict = {}
    contas: dict = {}
    for p in pagas:
        partes = p.get("por_obra") or []
        if not partes:
            partes = [{"obra": "", "dias": p.get("dias_no_ponto") or 0,
                       "valor": p.get("valor")}]
        for parte in partes:
            obra = " ".join(str(parte.get("obra") or "").split()).upper()
            conta = contas_por_obra.get(obra, "") if obra else ""
            valor = _dinheiro(parte.get("valor"))
            o = obras.setdefault(obra or SEM_OBRA, {
                "obra": obra or SEM_OBRA, "conta": conta or SEM_CONTA,
                "pessoas": set(), "dias": Decimal("0"), "meses": Decimal("0"),
                "valor": Decimal("0.00")})
            o["pessoas"].add(p.get("cpf") or p.get("id_fortes"))
            o["dias"] += _dias(parte.get("dias"))
            o["meses"] += _dias(parte.get("meses"))      # só o 13º tem (`_com_meses`)
            o["valor"] += valor
            c = contas.setdefault(conta or SEM_CONTA, {
                "conta": conta or SEM_CONTA, "obras": set(), "pessoas": set(),
                "valor": Decimal("0.00")})
            c["obras"].add(obra or SEM_OBRA)
            c["pessoas"].add(p.get("cpf") or p.get("id_fortes"))
            c["valor"] += valor

    por_obra = [{**o, "pessoas": len(o["pessoas"]),
                 "percentual": _percentual(o["valor"], total_pago)}
                for o in obras.values()]
    por_obra.sort(key=lambda o: (-o["valor"], o["obra"]))
    por_conta = [{**c, "obras": sorted(c["obras"]), "pessoas": len(c["pessoas"]),
                  "percentual": _percentual(c["valor"], total_pago)}
                 for c in contas.values()]
    # A sem conta vem primeiro: é a que segura o arquivo.
    por_conta.sort(key=lambda c: (c["conta"] != SEM_CONTA, -c["valor"]))

    # --- por pessoa inteira: filial, setor (só quem recebe) ---------------
    def juntar(campo, vazio):
        grupos: dict = {}
        for p in pagas:
            chave = " ".join(str(p.get(campo) or "").split()) or vazio
            g = grupos.setdefault(chave, {"nome": chave, "pessoas": 0,
                                          "valor": Decimal("0.00")})
            g["pessoas"] += 1
            g["valor"] += _dinheiro(p.get("valor"))
        saida = [{**g, "percentual": _percentual(g["valor"], total_pago)}
                 for g in grupos.values()]
        return sorted(saida, key=lambda g: (-g["valor"], g["nome"]))

    # --- por situação: TODO MUNDO da lista, inclusive quem não recebe ----
    situacoes: dict = {}
    for p in (pessoas or []):
        chave = p.get("situacao_rotulo") or p.get("situacao") or "-"
        s = situacoes.setdefault(chave, {"nome": chave, "pessoas": 0,
                                         "valor": Decimal("0.00")})
        s["pessoas"] += 1
        s["valor"] += _dinheiro(p.get("valor"))

    return {
        "total_pago": total_pago,
        "pessoas_pagas": len(pagas),
        "por_obra": por_obra,
        "por_conta": por_conta,
        "por_situacao": sorted(situacoes.values(),
                               key=lambda s: (-s["pessoas"], s["nome"])),
    }


def _conta_da_obra(obra, contas_por_obra) -> str:
    obra = " ".join(str(obra or "").split()).upper()
    return (contas_por_obra.get(obra, "") if obra else "") or SEM_CONTA


def contas_da_folha(pessoas, contas_por_obra) -> list:
    """As contas que pagam alguém nesta lista — as opções do relatório."""
    contas_por_obra = {str(k).upper(): v for k, v in (contas_por_obra or {}).items()}
    achadas = set()
    for p in pessoas or []:
        if not p.get("entra"):
            continue
        for parte in (p.get("por_obra") or [{"obra": ""}]):
            achadas.add(_conta_da_obra(parte.get("obra"), contas_por_obra))
    return sorted(achadas, key=lambda c: (c == SEM_CONTA, c))


def recortar_por_conta(pessoas, conta: str, contas_por_obra) -> list:
    """Cada pessoa só com a parte paga pela `conta`. Quem não tem parte nela
    sai da lista."""
    contas_por_obra = {str(k).upper(): v for k, v in (contas_por_obra or {}).items()}
    saida = []
    for p in pessoas or []:
        partes = p.get("por_obra") or [{"obra": "", "dias": p.get("dias_no_ponto") or 0,
                                        "valor": p.get("valor")}]
        dela = [x for x in partes
                if _conta_da_obra(x.get("obra"), contas_por_obra) == conta]
        if not dela:
            continue
        valor = sum((_dinheiro(x.get("valor")) for x in dela), Decimal("0.00"))
        obras_dela = {" ".join(str(x.get("obra") or "").split()).upper() for x in dela}
        # O 13º (`_com_meses`): os meses e o resumo são os da conta, não os da pessoa.
        do_13 = {}
        if "meses" in p:
            soma = (sum((_dias(x["meses"]) for x in dela), Decimal("0"))
                    if all("meses" in x for x in dela) else None)
            do_13 = {"meses": soma, "obras_resumo": _resumo_em_meses(dela)}
        saida.append({
            **p, "por_obra": dela, "valor": valor,
            "dias_no_ponto": sum((_dias(x.get("dias")) for x in dela), Decimal("0")),
            # Sem dias (o pagamento avulso), sem o "(0)" depois da obra.
            "obras_resumo": ", ".join(
                f"{x.get('obra') or SEM_OBRA}"
                + (f" ({dias_txt(x.get('dias'))})" if _dias(x.get("dias")) else "")
                for x in dela),
            "por_dia": [d for d in (p.get("por_dia") or [])
                        if " ".join(str(d.get("obra") or "").split()).upper()
                        in obras_dela],
            "contas": [conta], **do_13})
    return saida


def montar(montado: dict, contas_por_obra: dict, conta: str = "") -> dict:
    """Tudo o que os dois formatos precisam, a partir do que a tela montou.
    `conta`: recorta o relatório numa conta de pagamento (vazio = todas)."""
    from .folha_gestao import ROTULO_DA_SITUACAO

    folha = montado.get("folha") or {}
    decimo = e_decimo(folha)
    todas = list(montado.get("pessoas") or [])
    if decimo:
        todas = [_com_meses(p) for p in todas]
    pessoas = [p for p in todas if p.get("entra")]
    if conta:
        pessoas = recortar_por_conta(pessoas, conta, contas_por_obra)
    lista = sum((_dinheiro(p.get("valor")) for p in pessoas), Decimal("0.00"))
    titulo = montado.get("titulo") or f"Folha da contabilidade {folha.get('competencia', '')}"
    return {
        "conta": conta,
        # O 13º conta em MESES, não em dias (ver `_com_meses`).
        "decimo": decimo,
        "prefixo_arquivo": montado.get("prefixo_arquivo") or "Folha",
        "titulo": titulo + (f" — conta {conta}" if conta else ""),
        "subtitulo": str(folha.get("rotulo_do_tipo") or ""),
        "competencia": str(folha.get("competencia") or ""),
        "filtros": (montado["filtros_texto"] if "filtros_texto" in montado
                    else filtros_em_texto(montado.get("filtros"), ROTULO_DA_SITUACAO)),
        "fechada": bool(montado.get("fechamento")),
        "pessoas": pessoas,
        "quantas": len(pessoas),
        "de_quantas": int((montado.get("totais") or {}).get("pessoas") or 0),
        "total_da_lista": lista,
        "grupos": agrupamentos(pessoas, contas_por_obra),
        # O contracheque de cada pessoa (folha da contabilidade com analítica
        # importada) — ver `com_contracheques`.
        "contracheques": montado.get("contracheques") or {},
        # O DETALHAMENTO PRÓPRIO de uma folha (06/11/2026, a DC): colunas que a lista
        # genérica não tem — a descrição, o card, o acréscimo/desconto. Cada pessoa
        # traz as suas células em `detalhe_excel` / `detalhe_pdf`; o recorte por conta
        # continua valendo, porque elas andam junto com a pessoa.
        "detalhe": montado.get("detalhe") or None,
        "paisagem": bool(montado.get("paisagem")),
        # Quem aparece no detalhamento: só quem entra no pagamento — ou, com
        # `detalhe_todos` (a complementar, 10/11/2026), também quem NÃO recebe agora
        # (pago a mais, não pago antes), que é a informação do relatório. No recorte
        # por conta, só quem recebe por aquela conta.
        "pessoas_do_detalhe": (
            todas if montado.get("detalhe_todos") and not conta else pessoas),
    }


def com_contracheques(montado: dict) -> dict:
    """Junta ao montado da FOLHA DA CONTABILIDADE o contracheque de cada pessoa,
    da folha analítica importada. O dono, 03/10/2026: *"além do resumo (…) o
    detalhamento de cada colaborador, como se fosse a folha (…) todas as
    informações do contracheque (…) para a gente poder também anexar esse
    arquivo"*. Sem analítica, o montado volta como estava."""
    from . import folha_analitica_guardada as fag
    folha = (montado or {}).get("folha") or {}
    if not folha.get("ano") or not folha.get("mes"):
        return montado
    try:
        todos = fag.contracheques_da_folha(folha["ano"], folha["mes"], folha.get("tipo"))
    except Exception:  # noqa: BLE001 — o relatório sai sem o detalhamento
        import logging
        logging.getLogger("analisesps.folha").exception(
            "Folha: não consegui ler os contracheques da analítica")
        return montado
    if todos:
        montado = dict(montado, contracheques=todos)
    return montado


def _aviso_de_origem(dados) -> str:
    base = ("Gerado com os valores atuais, conforme a tela."
            if not dados["fechada"] else
            "Gerado com os valores atuais, conforme a tela (apropriação "
            "fechada; o arquivo de pagamento é gerado a partir do fechamento).")
    if dados.get("decimo"):
        return base + (" Os totais por obra e por conta consideram apenas os valores a "
                       "pagar. No 13º cada colaborador é rateado pelos MESES (avos) em "
                       "cada obra: cada mês trabalhado vale o mesmo; no mês em mais de "
                       "uma obra, ele se divide entre elas pelos dias do ponto. Os meses "
                       "sem o ponto diário vêm do relatório anual de presenças.")
    return base + (" Os totais por obra e por conta consideram apenas os valores a "
                   "pagar; cada colaborador é rateado pelos dias em cada obra.")


def _rateio_texto(dados) -> str:
    """A frase do rateio entre obras (pagamento avulso, 13/11/2026). O dono: *"não
    relata nada sobre o rateio"*. Vazia quando ninguém tem rateio."""
    n = sum(1 for p in dados["pessoas"] if p.get("rateio_entre_obras"))
    if not n:
        return ""
    return (f"{n} pessoa{'s' if n > 1 else ''} com rateio entre obras: o pagamento de "
            f"cada uma sai somado, numa transferência só; cada obra fica com a sua "
            f"parte (quadro \"Rateio entre obras\").")


def _total_do_rateio(p) -> Decimal:
    """A soma das obras do rateio — no recorte por conta, o `valor` da pessoa já é só
    a parte daquela conta; o quadro mostra o rateio inteiro."""
    return sum((_dinheiro(r["valor"]) for r in p.get("rateio_entre_obras") or []),
               Decimal("0.00"))


def _cadastro_de(p) -> dict:
    """Cargo, contrato, admissão e início da pessoa, do cadastro (04/12/2026: *"tudo
    que envolve pagamento (…) o cargo, a data de admissão ou a data de início (…) e o
    tipo de contrato"*). Uma consulta por relatório (`resumos_cadastrais`)."""
    from . import colaboradores
    from .folha_rateio import so_digitos
    try:
        return colaboradores.resumos_cadastrais().get(so_digitos(p.get("cpf") or "")) or {}
    except Exception:  # noqa: BLE001 — o relatório sai sem as colunas do cadastro
        return {}


def _celulas_do_cadastro(p) -> list:
    from .formatos import data_br
    c = _cadastro_de(p)
    return [p.get("cargo") or c.get("cargo") or "", c.get("contrato") or "",
            data_br(c.get("admissao")) if c.get("admissao") else "",
            data_br(c.get("inicio")) if c.get("inicio") else ""]


def _sim_nao(p) -> str:
    return "sim" if p.get("entra") else "não"


# ---------------------------------------------------------------------------
# EXCEL
# ---------------------------------------------------------------------------
def excel(dados: dict) -> bytes:
    """Uma aba por assunto: a lista da tela e cada agrupamento."""
    from openpyxl import Workbook
    from openpyxl.styles import Font
    from openpyxl.utils import get_column_letter

    planilha = Workbook()
    negrito = Font(bold=True)
    MOEDA = '#,##0.00'

    def aba_nova(titulo, cabecalho, primeira=False):
        aba = planilha.active if primeira else planilha.create_sheet()
        aba.title = titulo
        aba.append(cabecalho)
        for celula in aba[1]:
            celula.font = negrito
        aba.freeze_panes = "A2"
        return aba

    def larguras(aba, medidas):
        for i, largura in enumerate(medidas, start=1):
            aba.column_dimensions[get_column_letter(i)].width = largura

    def moeda(aba, colunas):
        for linha in aba.iter_rows(min_row=2):
            for i in colunas:
                linha[i].number_format = MOEDA

    # --- RESUMO --------------------------------------------------------
    resumo = aba_nova("Resumo", [dados["titulo"], dados["subtitulo"]], primeira=True)
    resumo.append(["Pessoas a pagar", dados["quantas"]])
    resumo.append(["Total de pessoas na folha", dados["de_quantas"]])
    resumo.append(["Total a pagar", float(dados["grupos"]["total_pago"])])
    if _rateio_texto(dados):
        resumo.append([_rateio_texto(dados)])
    resumo.append([])
    resumo.append(["Filtros"])
    resumo.cell(row=resumo.max_row, column=1).font = negrito
    for texto in dados["filtros"] or ["nenhum — folha completa"]:
        resumo.append([texto])
    resumo.append([])
    resumo.append([_aviso_de_origem(dados)])
    resumo.cell(row=4, column=2).number_format = MOEDA
    larguras(resumo, [34, 40])

    from .folha_rateio import cpf_bonito

    # --- O DETALHAMENTO PRÓPRIO (a DC, 06/11/2026) — no lugar da lista genérica.
    detalhe = dados.get("detalhe")
    if detalhe:
        espec = detalhe["excel"]
        # O cadastro da pessoa no fim de cada linha (04/12/2026) — as colunas próprias
        # do detalhamento ficam onde estavam.
        aba = aba_nova(detalhe.get("aba") or "Lançamentos",
                       list(espec["cabecalho"]) + ["Cargo", "Tipo de contrato",
                                                   "Admissão", "Início"])
        for p in dados.get("pessoas_do_detalhe") or dados["pessoas"]:
            aba.append(list(p.get("detalhe_excel") or []) + _celulas_do_cadastro(p))
        moeda(aba, espec.get("moeda") or ())
        larguras(aba, list(espec.get("larguras") or []) + [22, 16, 11, 11])

    # --- A LISTA DA TELA ----------------------------------------------
    if not detalhe:
        # ⚠️ SEM AS COLUNAS DA CONTABILIDADE, COM A FUNÇÃO (dono, 02/10/2026):
        # *"Não precisa ter a informação de obra da contabilidade (…) nem o setor
        # (…) eu quero que seja adicionada a função da pessoa (…) para facilitar a
        # identificação"*, e os dias trabalhados.
        decimo = dados.get("decimo")
        lista = aba_nova("Pessoas", [
            "Nome", "Função", "Tipo de contrato", "Admissão", "Início", "CPF", "Fase Atual",
            "Obra do ponto (meses)" if decimo else "Obra do ponto (dias)",
            "Obra do cadastro", "Conta(s)",
            *(("Meses", "Meses trabalhados", "Valor x mês") if decimo else
              ("Dias", "Dias trabalhados", "Valor x dia")),
            "Valor", "Situação"])
        for p in dados["pessoas"]:
            if decimo:
                quantos = float(p["meses"]) if p.get("meses") is not None else None
                quais = meses_do_ano_txt(p).replace("Meses: ", "")
                por_um = p.get("valor_por_mes")
            else:
                quantos = float(_dias(p.get("dias_no_ponto")))
                quais = datas_txt(p).replace("Dias: ", "")
                por_um = p.get("valor_por_dia")
            lista.append([
                p.get("nome_na_tela") or "", *_celulas_do_cadastro(p),
                cpf_bonito(p.get("cpf") or "") if p.get("cpf") else "",
                p.get("fase") or "",
                p.get("obras_resumo") or "", p.get("obra_do_cadastro") or "",
                ", ".join(c for c in (p.get("contas") or []) if c),
                quantos, quais,
                float(por_um) if por_um is not None else None,
                float(_dinheiro(p.get("valor"))), p.get("situacao_rotulo") or ""])
        moeda(lista, (12, 13))
        larguras(lista, [38, 22, 16, 11, 11, 15, 18, 34, 18, 18, 6, 30, 12, 13, 18])

    # --- OS AGRUPAMENTOS ----------------------------------------------
    g = dados["grupos"]
    aba = aba_nova("Por obra", ["Obra", "Conta", "Pessoas",
                                "Meses" if dados.get("decimo") else "Dias", "Valor",
                                "% do total a pagar"])
    for o in g["por_obra"]:
        aba.append([o["obra"], o["conta"], o["pessoas"],
                    float(meses(o["meses"]) if dados.get("decimo") else o["dias"]),
                    float(o["valor"]), float(o["percentual"])])
    aba.append(["Total", "", "", "", float(g["total_pago"]), 100.0])
    moeda(aba, (4,))
    larguras(aba, [30, 16, 10, 8, 15, 20])

    aba = aba_nova("Por conta", ["Conta", "Obras", "Pessoas", "Valor",
                                 "% do total a pagar"])
    for c in g["por_conta"]:
        aba.append([c["conta"], ", ".join(c["obras"]), c["pessoas"],
                    float(c["valor"]), float(c["percentual"])])
    aba.append(["Total", "", "", float(g["total_pago"]), 100.0])
    moeda(aba, (3,))
    larguras(aba, [16, 60, 10, 15, 20])

    # --- O RATEIO ENTRE OBRAS (pagamento avulso, 13/11/2026) ----------
    com_rateio = [p for p in dados["pessoas"] if p.get("rateio_entre_obras")]
    if com_rateio:
        aba = aba_nova("Rateio entre obras", ["Nome", "CPF", "Obra", "Valor na obra",
                                              "Total da pessoa"])
        for p in com_rateio:
            for i, r in enumerate(p["rateio_entre_obras"]):
                aba.append([p.get("nome_na_tela") or "",
                            cpf_bonito(p.get("cpf") or "") if p.get("cpf") else "",
                            r["obra"], float(_dinheiro(r["valor"])),
                            float(_total_do_rateio(p)) if i == 0 else None])
        moeda(aba, (3, 4))
        larguras(aba, [38, 15, 30, 14, 14])

    # --- AS AUSÊNCIAS (auxílio transporte, 05/10/2026) ----------------
    com_ausencia = [p for p in dados["pessoas"] if p.get("ausencias_detalhe")]
    if com_ausencia:
        aba = aba_nova("Ausências", ["Nome", "CPF", "Obra", "Dia", "Motivo no ponto",
                                     "Situação do desconto", "Valor do dia",
                                     "Descontado"])
        for p in com_ausencia:
            for a in p["ausencias_detalhe"]:
                aba.append([p.get("nome_na_tela") or "",
                            cpf_bonito(p.get("cpf") or "") if p.get("cpf") else "",
                            p.get("obras_resumo") or "",
                            a["data"].strftime("%d/%m/%Y"), a["motivo"], a["situacao"],
                            float(_dinheiro(a["valor_dia"])),
                            float(_dinheiro(a["descontado"]))])
        moeda(aba, (6, 7))
        larguras(aba, [38, 15, 30, 11, 30, 40, 12, 12])

    memoria = io.BytesIO()
    planilha.save(memoria)
    return memoria.getvalue()


# ---------------------------------------------------------------------------
# PDF
# ---------------------------------------------------------------------------
def _moeda_br(valor) -> str:
    texto = f"{_dinheiro(valor):,.2f}"
    return texto.replace(",", "X").replace(".", ",").replace("X", ".")


def _pct_br(valor) -> str:
    return f"{_dinheiro(valor):.2f}".replace(".", ",") + "%"


def pdf(dados: dict) -> bytes:
    """Os agrupamentos primeiro (é o que se lê numa reunião) e a lista depois."""
    from .pdf import Folha

    doc = Folha(dados["titulo"], dados["subtitulo"], paisagem=dados.get("paisagem"))
    # As larguras abaixo são do A4 em pé (190 mm); deitado, crescem na mesma proporção.
    k = doc.pdf.epw / 190
    g = dados["grupos"]
    doc.numeros([
        ("Pessoas a pagar", f"{dados['quantas']}"),
        ("Total a pagar", "R$ " + _moeda_br(g["total_pago"])),
    ])
    doc.observacao("Filtros: " + ("; ".join(dados["filtros"])
                                  if dados["filtros"] else
                                  "nenhum - folha completa") + ". "
                   + _aviso_de_origem(dados))

    if _rateio_texto(dados):
        doc.observacao(_rateio_texto(dados))

    doc.titulo_secao("Por conta de pagamento")
    doc.tabela(["Conta", "Obras", "Pessoas", "Valor", "%"],
               [[c["conta"], ", ".join(c["obras"]), str(c["pessoas"]),
                 _moeda_br(c["valor"]), _pct_br(c["percentual"])]
                for c in g["por_conta"]]
               + [["Total", "", "", _moeda_br(g["total_pago"]), "100,00%"]],
               larguras=[x * k for x in (24, 104, 18, 26, 18)], direita=(2, 3, 4), linhas_max=3)

    doc.titulo_secao("Por obra (do ponto)")
    decimo = dados.get("decimo")
    doc.tabela(["Obra", "Conta", "Pessoas", "Meses" if decimo else "Dias", "Valor", "%"],
               [[o["obra"], o["conta"], str(o["pessoas"]),
                 meses_txt(o["meses"]) if decimo else dias_txt(o["dias"]),
                 _moeda_br(o["valor"]), _pct_br(o["percentual"])]
                for o in g["por_obra"]]
               + [["Total", "", "", "", _moeda_br(g["total_pago"]), "100,00%"]],
               larguras=[x * k for x in (62, 30, 20, 18, 34, 26)], direita=(2, 3, 4, 5))

    detalhe = dados.get("detalhe")
    if detalhe:
        espec = detalhe["pdf"]
        no_detalhe = dados.get("pessoas_do_detalhe") or dados["pessoas"]
        doc.titulo_secao(f"{detalhe.get('titulo') or 'Detalhamento'} ({len(no_detalhe)})")
        doc.tabela(espec["cabecalho"], [p.get("detalhe_pdf") or [] for p in no_detalhe],
                   larguras=[x * doc.pdf.epw / sum(espec["larguras"]) for x in espec["larguras"]],
                   direita=tuple(espec.get("direita") or ()), fonte=7,
                   linhas_max=espec.get("linhas_max", 4))
    else:
        doc.titulo_secao(f"Pessoa por pessoa ({dados['quantas']})")
        doc.tabela(["Nome", "Função", "Obra do ponto", "Conta",
                    "Meses" if decimo else "Dias", "Valor", "Situação"],
                   [[(p.get("nome_na_tela") or "",
                      meses_do_ano_txt(p) if decimo else datas_txt(p)),
                     p.get("cargo") or "",
                     p.get("obras_resumo") or "-",
                     ", ".join(c for c in (p.get("contas") or []) if c) or "-",
                     ((meses_txt(p["meses"]) if p.get("meses") is not None else "-")
                      if decimo else dias_txt(p.get("dias_no_ponto"))),
                     _moeda_br(p.get("valor")), p.get("situacao_rotulo") or ""]
                    for p in dados["pessoas"]],
                   larguras=[x * k for x in (54, 32, 40, 18, 10, 20, 16)], direita=(4, 5),
                   fonte=7, linhas_max=2)

    # O RATEIO ENTRE OBRAS (pagamento avulso, 13/11/2026): a mesma pessoa paga
    # por mais de uma obra — quanto vai para cada uma.
    com_rateio = [p for p in dados["pessoas"] if p.get("rateio_entre_obras")]
    if com_rateio:
        doc.titulo_secao(f"Rateio entre obras ({len(com_rateio)})")
        linhas_r = []
        for p in com_rateio:
            for i, r in enumerate(p["rateio_entre_obras"]):
                linhas_r.append([p.get("nome_na_tela") or "" if i == 0 else "",
                                 r["obra"], _moeda_br(r["valor"]),
                                 _moeda_br(_total_do_rateio(p)) if i == 0 else ""])
        doc.tabela(["Nome", "Obra", "Valor na obra", "Total da pessoa"], linhas_r,
                   larguras=[x * k for x in (70, 60, 30, 30)], direita=(2, 3), fonte=7,
                   linhas_max=2)

    # AS AUSÊNCIAS E O DESCONTO (05/10/2026) — para quem vai analisar se há ou
    # não desconto: cada dia, o motivo do ponto e o que se decidiu.
    com_ausencia = [p for p in dados["pessoas"] if p.get("ausencias_detalhe")]
    if com_ausencia:
        doc.titulo_secao("Ausências no ponto e desconto")
        doc.observacao("Ausências do ponto do mês trabalhado. \"A confirmar\": "
                       "desconto ainda não aplicado; \"não descontada\": dia "
                       "relevado, com a justificativa.")
        linhas_aus = []
        for p in com_ausencia:
            for a in p["ausencias_detalhe"]:
                linhas_aus.append([p.get("nome_na_tela") or "",
                                   a["data"].strftime("%d/%m/%Y"), a["motivo"],
                                   a["situacao"], _moeda_br(a["valor_dia"]),
                                   _moeda_br(a["descontado"]) if a["descontado"] else "-"])
        total_desc = sum((_dinheiro(a["descontado"]) for p in com_ausencia
                          for a in p["ausencias_detalhe"]), Decimal("0.00"))
        doc.tabela(["Nome", "Dia", "Motivo no ponto", "Situação", "Valor dia",
                    "Descontado"],
                   linhas_aus + [["Total descontado", "", "", "", "",
                                  _moeda_br(total_desc)]],
                   larguras=[48, 18, 36, 48, 20, 20], direita=(4, 5), fonte=7,
                   linhas_max=2)

    # O CONTRACHEQUE DE CADA PESSOA (03/10/2026) — só a folha da contabilidade
    # com a analítica importada traz. É o que torna o PDF anexável ao card.
    contracheques = dados.get("contracheques") or {}
    com = [(p, contracheques.get(str(p.get("id_fortes") or "").zfill(6)))
           for p in dados["pessoas"]]
    if any(cc for _, cc in com):
        doc.titulo_secao("Detalhamento por colaborador (contracheque)")
        doc.observacao("Eventos da folha analítica da contabilidade e a "
                       "apropriação por obra de cada colaborador.")
        for p, cc in com:
            if not cc:
                continue
            obras = "; ".join(
                f"{o.get('obra') or '-'}: "
                + (f"{meses_txt(o['meses'])} mês(es), " if "meses" in o else
                   "" if decimo else f"{dias_txt(o.get('dias'))} dia(s), ")
                + f"R$ {_moeda_br(o.get('valor'))}" for o in (p.get("por_obra") or []))
            doc.subtitulo_secao(
                f"{p.get('nome_na_tela') or ''} - código {p.get('id_fortes') or '-'}",
                " · ".join(x for x in [
                    cc.get("cargo") or p.get("cargo") or "",
                    f"admissão {cc['admissao']}" if cc.get("admissao") else "",
                    cc.get("situacao") or "",
                    f"Apropriação: {obras}" if obras else ""] if x))
            eventos = cc.get("eventos") or []
            doc.tabela(["Código", "Descrição", "Ref.", "Proventos", "Descontos"],
                       [[e.get("codigo") or "", e.get("descricao") or "",
                         e.get("referencia") or "",
                         _moeda_br(e["provento"]) if e.get("provento") else "",
                         _moeda_br(e["desconto"]) if e.get("desconto") else ""]
                        for e in eventos]
                       + [["", "Totais", "",
                           _moeda_br(cc.get("total_proventos")),
                           _moeda_br(cc.get("total_descontos"))],
                          ["", "Líquido", "", _moeda_br(cc.get("liquido")), ""]],
                       larguras=[16, 86, 22, 28, 28], direita=(3, 4), fonte=7,
                       linhas_max=1)
    return doc.bytes()


def nome_do_arquivo(dados: dict, extensao: str) -> str:
    competencia = dados["competencia"].replace("/", "-")
    conta = (" - conta " + dados["conta"].replace("(", "").replace(")", "")
             if dados.get("conta") else "")
    filtrado = " - filtrado" if dados["filtros"] else ""
    prefixo = dados.get("prefixo_arquivo") or "Folha"
    return f"{prefixo} {competencia}{conta}{filtrado}.{extensao}"


def zip_por_conta(montado: dict, contas_por_obra: dict, extensao: str) -> tuple:
    """Um relatório por conta de pagamento, num .zip. Devolve (bytes, nome)."""
    import zipfile
    contas = contas_da_folha(montado.get("pessoas"), contas_por_obra)
    memoria = io.BytesIO()
    with zipfile.ZipFile(memoria, "w", zipfile.ZIP_DEFLATED) as pacote:
        for conta in contas:
            dados = montar(montado, contas_por_obra, conta)
            conteudo = excel(dados) if extensao == "xlsx" else pdf(dados)
            pacote.writestr(nome_do_arquivo(dados, extensao), conteudo)
    competencia = str((montado.get("folha") or {}).get("competencia") or "").replace("/", "-")
    prefixo = montado.get("prefixo_arquivo") or "Folha"
    return memoria.getvalue(), f"{prefixo} {competencia} - por conta ({extensao}).zip"


# ---------------------------------------------------------------------------
# AS OUTRAS FOLHAS — diárias e auxílios no mesmo relatório (02/10/2026)
#
# O dono: *"a parte de diaristas não tem os relatórios. Preciso dos relatórios
# também, PDF, Excel, por conta, total, do mesmo jeito (…) replicar também para
# alimentação e transporte, porque é para ser tudo no mesmo padrão."* Os
# adaptadores abaixo põem a pessoa de cada folha no formato da linha da folha da
# contabilidade, e o resto (agrupamentos, recorte por conta, Excel, PDF) é o
# mesmo código.
# ---------------------------------------------------------------------------
def _sem_acento(texto) -> str:
    import unicodedata
    return "".join(c for c in unicodedata.normalize("NFKD", str(texto or ""))
                   if not unicodedata.combining(c))


def _filtros_da_lista(filtros: dict) -> list:
    from .folha_lista import SITUACOES
    rotulos = dict(SITUACOES)
    saida = []
    if (filtros or {}).get("q"):
        saida.append(f'Procura: "{filtros["q"]}"')
    for chave, rotulo in (("situacao", "Situação"), ("obra", "Obra do ponto"),
                          ("obra_cadastro", "Obra do cadastro"), ("fase", "Fase Atual")):
        valores = (filtros or {}).get(chave) or []
        if valores:
            legiveis = [rotulos.get(v, v) if chave == "situacao" else v for v in valores]
            saida.append(f"{rotulo}: " + ", ".join(legiveis))
    return saida


def _contas_de(por_obra, contas_por_obra) -> list:
    contas_por_obra = {str(k).upper(): v for k, v in (contas_por_obra or {}).items()}
    return sorted({contas_por_obra.get(" ".join(str(o.get("obra") or "").split()).upper(), "")
                   for o in por_obra or []})


def _situacao_da_outra(p) -> str:
    from .folha_lista import SITUACOES, situacoes_da_pessoa
    dele = situacoes_da_pessoa(p)
    for chave, rotulo in SITUACOES:
        if chave in dele and chave not in ("saiu", "saindo", "afastado"):
            if "saiu" in dele:
                return rotulo + " (desligado)"
            return rotulo
    return ""


def montado_das_diarias(calculado: dict, pessoas: list, filtros: dict,
                        contas_por_obra: dict) -> dict:
    """As diárias no formato do relatório. `pessoas`: a lista da tela."""
    linhas = []
    for p in pessoas or []:
        por_obra = [{"obra": o["obra"], "dias": o["dias"], "valor": o["valor"]}
                    for o in p.get("por_obra") or []]
        linhas.append({
            "entra": bool(p.get("pagar") and _dinheiro(p.get("valor")) > 0),
            "cpf": p.get("cpf") or "", "nome_na_tela": p.get("nome") or "",
            "cargo": p.get("cargo") or "", "fase": p.get("fase") or "",
            "por_obra": por_obra,
            "por_dia": [{"data": d["data"], "obra": d.get("obra")}
                        for d in p.get("dias") or [] if d.get("quantidade")],
            "dias_no_ponto": p.get("quantidade") or 0,
            "valor": p.get("valor"), "valor_por_dia": p.get("valor_diaria"),
            "obras_resumo": ", ".join(f"{o['obra']} ({dias_txt(o['dias'])})"
                                      for o in por_obra),
            "obra_do_cadastro": p.get("obra_cadastro") or "",
            "contas": _contas_de(por_obra, contas_por_obra),
            "situacao_rotulo": _situacao_da_outra(p)})
    return {
        "titulo": f"Diárias {calculado.get('competencia', '')} — "
                  f"{calculado.get('rotulo_periodo', '')}",
        "prefixo_arquivo": "Diarias",
        "folha": {"competencia": calculado.get("competencia", ""),
                  "rotulo_do_tipo": calculado.get("rotulo_periodo", "")},
        "pessoas": linhas, "filtros_texto": _filtros_da_lista(filtros),
        "totais": {"pessoas": len(calculado.get("pessoas") or [])},
        "fechamento": calculado.get("fechamento")}


def _ajustes_do_auxilio(p: dict) -> str:
    """O desconto de ausências aplicado e o valor acrescentado, para o relatório
    dizer por que o valor difere do calculado (03/10/2026)."""
    partes = []
    if p.get("desconto_aplicado"):
        total = len(p.get("ausencias") or [])
        n = p.get("dias_descontados", total)
        partes.append(f"desconto de {n} de {total} ausência(s) "
                      f"(−{_moeda_br(p.get('desconto_valor') or p.get('desconto_proposto'))})")
    elif p.get("ausencias"):
        partes.append(f"{len(p['ausencias'])} ausência(s) — desconto a confirmar "
                      f"(−{_moeda_br(p.get('desconto_proposto'))} proposto)")
    if p.get("valor_extra"):
        sinal = "+" if _dinheiro(p.get("valor_extra")) > 0 else ""
        partes.append(f"{sinal}{_moeda_br(p.get('valor_extra'))}"
                      + (f" ({p.get('motivo_extra')})" if p.get("motivo_extra") else ""))
    return (" · " + "; ".join(partes)) if partes else ""


def _ausencias_do_auxilio(p: dict) -> list:
    """Cada ausência do ponto, com o que se decidiu (dono, 05/10/2026: *"é
    importante que as informações e detalhamento estejam nos relatórios, visto
    que talvez precisemos encaminhar a alguém para analisar se terá ou não
    desconto"*). `situacao`: descontada, não descontada (com a justificativa)
    ou a confirmar."""
    saida = []
    for a in p.get("ausencias") or []:
        if not p.get("desconto_aplicado"):
            situacao = "a confirmar"
        elif a.get("descontar", True):
            situacao = "descontada"
        else:
            situacao = "não descontada" + (f" — {p['motivo_relevadas']}"
                                           if p.get("motivo_relevadas") else "")
        saida.append({"data": a["data"], "motivo": a.get("motivo") or "",
                      "situacao": situacao,
                      "valor_dia": p.get("valor_ausencia_dia") or Decimal("0.00"),
                      "descontado": (p.get("valor_ausencia_dia") or Decimal("0.00"))
                      if situacao == "descontada" else Decimal("0.00")})
    return saida


def montado_do_auxilio(resultado: dict, pessoas: list, filtros: dict,
                       contas_por_obra: dict, rotulo: str, competencia: str) -> dict:
    """O auxílio (alimentação ou transporte) no formato do relatório."""
    linhas = []
    for p in pessoas or []:
        entra = bool(p.get("pagar") and _dinheiro(p.get("valor")) > 0)
        # Com regra de rateio, as obras da regra (03/10/2026).
        if p.get("rateio"):
            por_obra = [{"obra": x["obra"], "dias": p.get("dias") or 0,
                         "valor": x["valor"]} for x in p["rateio"]]
        else:
            por_obra = ([{"obra": p.get("obra") or "", "dias": p.get("dias") or 0,
                          "valor": p.get("valor")}] if p.get("obra") or entra else [])
        linhas.append({
            "entra": entra, "cpf": p.get("cpf") or "",
            "nome_na_tela": p.get("nome") or "", "cargo": p.get("cargo") or "",
            "fase": p.get("fase") or "", "por_obra": por_obra, "por_dia": [],
            "dias_no_ponto": p.get("dias") or 0, "valor": p.get("valor"),
            # Valor fechado ("Mês"; "Mensal" no transporte) não tem valor por dia.
            "valor_por_dia": (None if p.get("valor_fechado") else p.get("valor_unitario")),
            "obras_resumo": ", ".join(f"{o['obra'] or SEM_OBRA} ({dias_txt(o['dias'])})"
                                      for o in por_obra),
            "obra_do_cadastro": p.get("obra_nome") or p.get("obra_cadastro") or "",
            "contas": _contas_de(por_obra, contas_por_obra),
            "ausencias_detalhe": _ausencias_do_auxilio(p),
            "situacao_rotulo": _situacao_da_outra(p) + _ajustes_do_auxilio(p)})
    return {
        "titulo": f"{rotulo} {competencia}",
        "prefixo_arquivo": _sem_acento(rotulo),
        "folha": {"competencia": competencia, "rotulo_do_tipo": rotulo},
        "pessoas": linhas, "filtros_texto": _filtros_da_lista(filtros),
        "totais": {"pessoas": len((resultado or {}).get("pessoas") or [])},
        "fechamento": (resultado or {}).get("fechamento")}
