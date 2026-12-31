# -*- coding: utf-8 -*-
"""
A CONFERÊNCIA DA FOLHA DA CONTABILIDADE — o que mandamos × o que ela lançou (31/12/2026).

A TELA É DA ANÁLISE DE SPs (decisão do dono no mesmo dia: *"acho melhor em análise sps"*), ao lado da folha
analítica que já é importada lá: `analisesps/folha_conferencia_ponto.py`. Este módulo é a REGRA, e fica no ponto
porque é o ponto que sabe o que foi mandado (o fechamento).

O dono: *"eu preciso de um comparador que confirme que todas as faltas, todas as horas foram aplicadas e que os
funcionários estão apropriados na obra correta"*. Entram:

- a FOLHA ANALÍTICA que a contabilidade devolve ("Folha de Pagamento" do Fortes) — a já importada na Análise de
  SPs: é nela que estão os eventos por pessoa;
- o que mandamos: o .ps das faltas, o .ps das horas extras do mês (centesimal) e o relatório da DRE (o .xlsx, ou o
  .zip inteiro). O que não vier é GERADO pelo próprio fechamento daquela competência — e a resposta diz, parte por
  parte, de onde veio cada uma (`origem`), porque o arquivo enviado pode ter sido editado à mão (gente recusada
  pelo Fortes tirada, por exemplo) e aí só ele é a verdade.

A obra de cada pessoa NÃO é conferida aqui — ver `conferir`.

COMO A CONTABILIDADE LANÇA, lido na folha de 12/2026 (e é isso que as regras abaixo seguem):

| Mandamos | Ela lança |
|---|---|
| falta inteira do mês (.ps, evento 001, um dia por linha) | 321 "Falta", em dias |
| meia falta do mês (aba da DRE) | MEIO DIA no próprio 321 (`0,5`) — não há evento separado |
| falta do mês anterior (aba da DRE; inteira = 1, meia = 0,5) | 977 "Falta do Mês anterior", em dias |
| hora extra do mês (.ps centesimal 060/061/062/064) | o mesmo evento, em horas e minutos (`17h56min`) |
| hora extra do mês anterior (aba da DRE) | 157 (50%), 144 (100%), 162 (60%), 143 (70%) |

⚠️ QUEM ESTÁ NO SETOR "DESATIVAR" LEVA 30 DIAS DE FALTA — é o padrão dela para quem abandonou/está saindo, e não
bate com os dias do .ps por natureza. Sai como situação própria ("mês inteiro"), não como erro.

ESTE MÓDULO É PURO: lê bytes e dicionários, devolve dicionários e o Excel. Banco e tela ficam no `gestao.py`.
"""
from __future__ import annotations

import io
import re
import zipfile
from collections import Counter, defaultdict
from decimal import Decimal

from ..erros import ErroDeValidacao

UM = Decimal("1")
MEIO = Decimal("0.5")
ZERO = Decimal("0")

EVENTO_FALTA_FOLHA = "321"
EVENTO_FALTA_ANTERIOR_FOLHA = "977"
EVENTOS_HE_MES = ("060", "061", "062", "064")
# a hora extra do mês anterior: o evento que mandamos (pelo percentual) → o evento em que ela lança
HE_ANTERIOR_NA_FOLHA = {"060": "157", "061": "144", "062": "162", "064": "143"}
ROTULO_HE = {"060": "50%", "061": "100%", "062": "60%", "064": "70%"}
DIAS_DO_MES_INTEIRO = Decimal("30")
TOLERANCIA_MINUTOS = 1          # o centesimal arredonda: 17,93 h = 17h55,8 → ela escreve 17h56min

SETOR_DESATIVAR = "001.09"

ABA_FALTAS_ANT = "Faltas mês anterior"
ABA_MEIAS = "Meias faltas mês corrente"
ABA_HE_ANT = "HE mês anterior"

PARTES = {
    "faltas_mes": "Faltas do mês (.ps × 321)",
    "faltas_anterior": "Faltas do mês anterior (DRE × 977)",
    "he_mes": "Horas extras do mês (.ps × 060/061/062/064)",
    "he_anterior": "Horas extras do mês anterior (DRE × 157/144/162/143)",
}


# ---------------------------------------------------------------------------
# Leitura
# ---------------------------------------------------------------------------
def codigo_setor(setor: str) -> str:
    """'161.01 - OBRA CREPE…' → '161.01'. Serve tanto para o setor da folha quanto para o centro de custo da obra."""
    m = re.match(r"\s*(\d{3}\.\d{2})", setor or "")
    return m.group(1) if m else ""


def _id6(v) -> str:
    s = re.sub(r"\D", "", str(v or ""))
    return s.zfill(6)[-6:] if s else ""


def dias_da_referencia(ref: str) -> Decimal:
    """'22 dia(s)' → 22; '0.5' → 0,5; '1,5 dia(s)' → 1,5."""
    m = re.match(r"\s*([\d.,]+)", ref or "")
    return Decimal(m.group(1).replace(",", ".")) if m else ZERO


def minutos_da_referencia(ref: str) -> int:
    """'17h56min' → 1076; '10h' → 600; '45min' → 45."""
    m = re.match(r"\s*(?:(\d+)h)?\s*(?:(\d+)\s*min)?", ref or "")
    return int(m.group(1) or 0) * 60 + int(m.group(2) or 0) if m else 0


def _hhmm_para_minutos(v) -> int:
    s = str(v or "").strip()
    if ":" not in s:
        return 0
    h, m = s.split(":", 1)
    return int(h or 0) * 60 + int(m or 0)


def ler_ps(conteudo: bytes) -> dict:
    """Um .ps nosso. Devolve {'tipo': 'faltas'|'he_mes'|'outro', 'faltas': {id: dias}, 'he': {(id, ev): min},
    'outros': Counter(evento)}. O diário (linha '3…') é o das faltas; o centesimal (linha '1…') é o das horas."""
    texto = conteudo.decode("latin-1")
    faltas: Counter = Counter()
    he: dict = defaultdict(int)
    outros: Counter = Counter()
    for l in texto.splitlines():
        if not l or l.startswith(("07AC", "Z")):
            continue
        if l[0] == "3" and len(l) >= 22:                # 3 IIIIII EEE DDMMAAAA QQQQ
            if l[7:10] == "001":
                faltas[l[1:7]] += 1
            else:
                outros[l[7:10]] += 1
        elif l[0] == "1" and len(l) >= 20:              # 1 IIIIII EEE horas(10)
            ev = l[7:10]
            if ev in EVENTOS_HE_MES:
                he[(l[1:7], ev)] += round(float(l[10:20]) * 60)
            else:
                outros[ev] += 1
    tipo = "faltas" if faltas else ("he_mes" if he else "outro")
    return {"tipo": tipo, "faltas": dict(faltas), "he": dict(he), "outros": dict(outros)}


def e_dre(conteudo: bytes) -> bool:
    try:
        from openpyxl import load_workbook
        wb = load_workbook(io.BytesIO(conteudo), read_only=True)
        return ABA_FALTAS_ANT in wb.sheetnames and ABA_HE_ANT in wb.sheetnames
    except Exception:       # noqa: BLE001 — não é .xlsx, ou não é o nosso
        return False


def ler_dre(conteudo: bytes) -> dict:
    """O relatório da DRE que mandamos. Lê as três abas que viram evento na folha; as de ausência não viram."""
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(conteudo), read_only=True, data_only=True)

    def linhas(aba):
        if aba not in wb.sheetnames:
            return []
        return [r for r in wb[aba].iter_rows(min_row=3, values_only=True) if r and r[0] and len(r) >= 8
                and r[0] != "Nada neste período."]
    faltas_ant: dict = defaultdict(lambda: ZERO)
    meias: Counter = Counter()
    he_ant: dict = defaultdict(int)
    nomes: dict = {}
    sem_id = 0
    for r in linhas(ABA_FALTAS_ANT):
        i = _id6(r[2])
        if not i:
            sem_id += 1
            continue
        nomes[i] = r[0]
        faltas_ant[i] += UM if str(r[7]).startswith("Falta inteira") else MEIO
    for r in linhas(ABA_MEIAS):
        i = _id6(r[2])
        if not i:
            sem_id += 1
            continue
        nomes[i] = r[0]
        meias[i] += 1
    for r in linhas(ABA_HE_ANT):
        i = _id6(r[2])
        if not i:
            sem_id += 1
            continue
        nomes[i] = r[0]
        he_ant[(i, str(r[6] or "").strip())] += _hhmm_para_minutos(r[7])
    return {"faltas_anterior": dict(faltas_ant), "meias": dict(meias), "he_anterior": dict(he_ant),
            "nomes": nomes, "sem_id": sem_id}


def separar(arquivos: list[tuple[str, bytes]]) -> dict:
    """Reconhece cada arquivo PELO CONTEÚDO (o nome engana: o dono renomeia). Um .zip é aberto e cada peça entra.
    Devolve {'analitica', 'sintetica', 'ps_faltas', 'ps_he', 'dre', 'ignorados'}."""
    from app.apps.analisesps import folha_analitica as fan
    out = {"analitica": None, "sintetica": None, "ps_faltas": None, "ps_he": None, "dre": None, "ignorados": [],
           "nomes": {}}
    fila = list(arquivos)
    while fila:
        nome, dados = fila.pop(0)
        if not dados:
            continue
        if dados[:2] == b"PK" and zipfile.is_zipfile(io.BytesIO(dados)) and not e_dre(dados):
            with zipfile.ZipFile(io.BytesIO(dados)) as z:
                fila.extend((n, z.read(n)) for n in z.namelist() if not n.endswith("/"))
            continue
        if dados[:4] == b"07AC" or nome.lower().endswith(".ps"):
            ps = ler_ps(dados)
            chave = {"faltas": "ps_faltas", "he_mes": "ps_he"}.get(ps["tipo"])
            if chave:
                out[chave], out["nomes"][chave] = ps, nome
            else:
                out["ignorados"].append(f"{nome} (um .ps sem falta nem hora extra do mês)")
            continue
        if e_dre(dados):
            out["dre"], out["nomes"]["dre"] = ler_dre(dados), nome
            continue
        try:
            if fan.e_analitica(dados):
                out["analitica"], out["nomes"]["analitica"] = fan.ler(dados), nome
                continue
        except Exception:       # noqa: BLE001 — segue tentando como sintética
            pass
        try:
            from app.apps.analisesps import folha_sintetica as fs
            out["sintetica"], out["nomes"]["sintetica"] = fs.ler(dados), nome
            continue
        except Exception:       # noqa: BLE001
            pass
        out["ignorados"].append(f"{nome} (não reconheci o arquivo)")
    return out


# ---------------------------------------------------------------------------
# A conferência
# ---------------------------------------------------------------------------
def _da_folha(analitica) -> tuple[dict, dict]:
    """{id: pessoa} e {(id, evento): quantidade} (dias como Decimal; horas em minutos)."""
    pessoas = {p.id_fortes.zfill(6): p for p in analitica.pessoas}
    q: dict = defaultdict(lambda: ZERO)
    for i, p in pessoas.items():
        for e in p.eventos:
            if e.codigo in (EVENTO_FALTA_FOLHA, EVENTO_FALTA_ANTERIOR_FOLHA):
                q[(i, e.codigo)] += dias_da_referencia(e.referencia)
            elif e.codigo in EVENTOS_HE_MES or e.codigo in HE_ANTERIOR_NA_FOLHA.values():
                q[(i, e.codigo)] += minutos_da_referencia(e.referencia)
    return pessoas, q


def _fmt_dias(d) -> str:
    d = Decimal(d)
    return (f"{d:.1f}".replace(".", ",").replace(",0", "") if d != d.to_integral() else f"{int(d)}")


def _fmt_min(m) -> str:
    m = int(m)
    return f"{'-' if m < 0 else ''}{abs(m) // 60}:{abs(m) % 60:02d}"


def conferir(analitica, enviados: dict, sintetica=None) -> dict:
    """`enviados`: {'faltas': {id: dias}, 'meias': {id: n}, 'faltas_anterior': {id: dias},
    'he_mes': {(id, ev): min}, 'he_anterior': {(id, ev): min}, 'nomes': {id: nome}}.

    ⚠️ A OBRA NÃO É CONFERIDA AQUI: já existe a tela "Centros de custo" da folha na Análise de SPs (11/11/2026,
    `analisesps/centros_de_custo.py`), que compara o setor da folha com a obra do ponto. Duas conferências da
    mesma coisa, com fontes diferentes, um dia discordariam."""
    if analitica is None or not getattr(analitica, "pessoas", None):
        raise ErroDeValidacao("Falta a folha ANALÍTICA da contabilidade (a 'Folha de Pagamento' do Fortes) — "
                              "é nela que estão os eventos e a obra de cada pessoa.")
    pessoas, q = _da_folha(analitica)
    nomes = dict(enviados.get("nomes") or {})
    itens: list[dict] = []
    resumo: list[dict] = []
    fora_da_folha: dict[str, dict] = {}

    def nome_de(i):
        return (pessoas[i].nome if i in pessoas else None) or nomes.get(i) or ""

    def setor_de(i):
        return pessoas[i].setor if i in pessoas else ""

    def registrar(parte, i, enviado, folha, situacao, fmt, obs=""):
        itens.append({"parte": parte, "rotulo_parte": PARTES[parte.split(":")[0]]
                      + (f" — {ROTULO_HE[parte.split(':')[1]]}" if ":" in parte else ""),
                      "id_fortes": i, "nome": nome_de(i), "setor": setor_de(i),
                      "enviado": fmt(enviado), "na_folha": fmt(folha),
                      "diferenca": fmt(folha - enviado), "situacao": situacao, "obs": obs})

    def comparar(parte, esperado: dict, na_folha: dict, fmt, tolerancia=0, mes_inteiro=False, obs_de=None):
        r = {"parte": parte, "rotulo": PARTES[parte.split(":")[0]]
             + (f" — {ROTULO_HE[parte.split(':')[1]]}" if ":" in parte else ""),
             "enviados": 0, "na_folha": 0, "batem": 0, "divergem": 0, "fora_da_folha": 0, "mes_inteiro": 0}
        for i in sorted(set(esperado) | set(na_folha)):
            a, b = esperado.get(i, 0), na_folha.get(i, 0)
            if a:
                r["enviados"] += 1
            if b:
                r["na_folha"] += 1
            if i not in pessoas:
                if a:
                    r["fora_da_folha"] += 1
                    fora_da_folha.setdefault(i, {"id_fortes": i, "nome": nome_de(i), "partes": []})["partes"].append(
                        f"{r['rotulo']}: {fmt(a)}")
                continue
            obs = obs_de(i) if obs_de else ""
            if abs(b - a) <= tolerancia:
                r["batem"] += 1
                registrar(parte, i, a, b, "bate", fmt, obs)
            elif mes_inteiro and b == DIAS_DO_MES_INTEIRO and codigo_setor(setor_de(i)) == SETOR_DESATIVAR:
                r["mes_inteiro"] += 1
                registrar(parte, i, a, b, "mês inteiro (setor DESATIVAR)", fmt,
                          (obs + "; " if obs else "") + "a contabilidade lança 30 dias para quem está no DESATIVAR")
            else:
                r["divergem"] += 1
                if not a:
                    sit = "só na folha (não mandamos)"
                elif not b:
                    sit = "não lançado na folha"
                else:
                    sit = "folha a mais" if b > a else "folha a menos"
                registrar(parte, i, a, b, sit, fmt, obs)
        resumo.append(r)

    # 1. faltas do mês: .ps (dias inteiros) + meias faltas da DRE (meio dia cada) × 321
    fal = {i: Decimal(n) for i, n in (enviados.get("faltas") or {}).items()}
    meias = enviados.get("meias") or {}
    esperado = defaultdict(lambda: ZERO)
    for i, n in fal.items():
        esperado[i] += n
    for i, n in meias.items():
        esperado[i] += MEIO * n
    comparar("faltas_mes", dict(esperado),
             {i: v for (i, ev), v in q.items() if ev == EVENTO_FALTA_FOLHA}, _fmt_dias, mes_inteiro=True,
             obs_de=lambda i: (f"{int(fal.get(i, 0))} inteira(s) + {meias[i]} meia(s)" if meias.get(i) else ""))
    # 2. faltas do mês anterior: DRE × 977
    comparar("faltas_anterior", dict(enviados.get("faltas_anterior") or {}),
             {i: v for (i, ev), v in q.items() if ev == EVENTO_FALTA_ANTERIOR_FOLHA}, _fmt_dias,
             obs_de=lambda i: ("está no DESATIVAR, com 30 dias de falta no mês"
                               if codigo_setor(setor_de(i)) == SETOR_DESATIVAR else ""))
    # 3. horas extras do mês, evento a evento
    hm = enviados.get("he_mes") or {}
    for ev in EVENTOS_HE_MES:
        comparar(f"he_mes:{ev}", {i: m for (i, e), m in hm.items() if e == ev},
                 {i: int(v) for (i, e), v in q.items() if e == ev}, _fmt_min, TOLERANCIA_MINUTOS)
    # 4. horas extras do mês anterior: o percentual que mandamos → o evento em que ela lança
    ha = enviados.get("he_anterior") or {}
    for ev, ev_folha in HE_ANTERIOR_NA_FOLHA.items():
        comparar(f"he_anterior:{ev}", {i: m for (i, e), m in ha.items() if e == ev},
                 {i: int(v) for (i, e), v in q.items() if e == ev_folha}, _fmt_min, TOLERANCIA_MINUTOS)

    avisos = []
    if sintetica is not None:
        try:
            from app.apps.analisesps import folha_analitica as fan
            c = fan.conferir_com_a_sintetica(analitica, sintetica)
            if c["diferentes"] or c["so_na_sintetica"]:
                avisos.append(f"A analítica e a sintética não batem em {len(c['diferentes'])} pessoa(s), e "
                              f"{len(c['so_na_sintetica'])} estão só na sintética — confira se a analítica veio "
                              "inteira antes de confiar nesta conferência.")
        except Exception:       # noqa: BLE001 — a sintética é só um reforço
            avisos.append("A sintética não pôde ser conferida com a analítica (só a analítica foi usada).")
    return {
        "competencia": analitica.competencia,
        "pessoas_na_folha": len(pessoas),
        "resumo": resumo,
        "divergencias": [x for x in itens if x["situacao"] not in ("bate",)],
        "itens": itens,
        "fora_da_folha": sorted(fora_da_folha.values(), key=lambda x: x["nome"] or x["id_fortes"]),
        "avisos": avisos,
    }


# ---------------------------------------------------------------------------
# O que foi mandado: o arquivo enviado ou, sem ele, o que o fechamento do ponto gera
# ---------------------------------------------------------------------------
def enviados_de(separados: dict, gerar=None) -> tuple[dict, dict]:
    """Junta o que foi mandado. A parte que não veio em arquivo é pedida a `gerar()` (o fechamento, que devolve
    {'ps_faltas': bytes, 'ps_he': bytes, 'dre': bytes}) — e `origem` diz de onde veio cada uma."""
    faltando = [k for k in ("ps_faltas", "ps_he", "dre") if separados.get(k) is None]
    gerados = (gerar() if faltando and gerar else {}) or {}
    rotulo = {"ps_faltas": "Faltas do mês (.ps)", "ps_he": "Horas extras do mês (.ps)", "dre": "Relatório da DRE"}
    origem = {}
    partes = {}
    for k in ("ps_faltas", "ps_he", "dre"):
        if separados.get(k) is not None:
            partes[k] = separados[k]
            origem[rotulo[k]] = f"arquivo enviado ({separados.get('nomes', {}).get(k, '')})"
        elif k in gerados:
            partes[k] = ler_dre(gerados[k]) if k == "dre" else ler_ps(gerados[k])
            origem[rotulo[k]] = "gerado agora pelo fechamento do ponto (nenhum arquivo enviado)"
        else:
            partes[k] = None
            origem[rotulo[k]] = "não veio e não pôde ser gerado — esta parte não foi conferida"
    dre = partes["dre"] or {}
    env = {"faltas": (partes["ps_faltas"] or {}).get("faltas") or {},
           "he_mes": (partes["ps_he"] or {}).get("he") or {},
           "meias": dre.get("meias") or {}, "faltas_anterior": dre.get("faltas_anterior") or {},
           "he_anterior": dre.get("he_anterior") or {}, "nomes": dre.get("nomes") or {}}
    return env, origem


def gerar_do_fechamento(competencia: str, quem_nome: str = "") -> dict:
    """O que o fechamento do ponto mandaria em `competencia` ('AAAA-MM'), com os parâmetros guardados da tela do
    fechamento (hora extra mínima, abater atrasos, esquecidas) e TODAS as obras — é a folha da empresa inteira.
    {'ps_faltas': bytes, 'ps_he': bytes, 'dre': bytes}."""
    from .. import db
    from . import fechamento
    from .ocorrencias import Quem
    quem = Quem(nome=quem_nome or "conferência da folha", supervisor=True, dp=True, obras=None)
    with db.conexao() as conn:
        f = fechamento.montar(conn, quem, competencia, {})
    return {"ps_faltas": fechamento.arquivo_ps(f["ps_faltas"]),
            "ps_he": fechamento.arquivo_ps_mes(f.get("ps_extras_mes") or []),
            "dre": fechamento.excel_dre(f, {"anterior": [], "corrente": []})}


def competencia_iso(analitica) -> str:
    if not (analitica and analitica.mes and analitica.ano):
        raise ErroDeValidacao("Não achei o mês/ano na folha analítica ('Mês/Ano:' no cabeçalho).")
    return f"{analitica.ano:04d}-{analitica.mes:02d}"


# ---------------------------------------------------------------------------
# O Excel
# ---------------------------------------------------------------------------
def excel(r: dict) -> bytes:
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    from openpyxl.utils import get_column_letter
    negrito = Font(bold=True)
    vermelho = PatternFill("solid", fgColor="FDE2E1")
    wb = Workbook()

    def aba(nome, titulo, cab, linhas, larguras, marca=None):
        ws = wb.active if wb.active.title == "Sheet" else wb.create_sheet()
        ws.title = nome
        ws.append([titulo]); ws["A1"].font = Font(bold=True, size=12)
        ws.append(cab)
        for c in ws[2]:
            c.font = negrito
        for v in linhas:
            ws.append(v)
            if marca and marca(v):
                for c in ws[ws.max_row]:
                    c.fill = vermelho
        if not linhas:
            ws.append(["Nada."])
        for k, w in enumerate(larguras):
            ws.column_dimensions[get_column_letter(k + 1)].width = w
        ws.freeze_panes = "A3"

    origem = r.get("origem") or {}
    linhas_res = [[x["rotulo"], x["enviados"], x["na_folha"], x["batem"], x["divergem"], x["mes_inteiro"],
                   x["fora_da_folha"]] for x in r["resumo"]]
    linhas_res.append([])
    linhas_res += [[f"De onde veio: {k}", v] for k, v in origem.items()]
    linhas_res += [["Aviso", a] for a in r.get("avisos") or []]
    aba("Resumo", f"Conferência da folha {r['competencia']} — {r['pessoas_na_folha']} pessoas na folha",
        ["Parte", "Pessoas que mandamos", "Pessoas na folha", "Batem", "Divergem", "Mês inteiro (DESATIVAR)",
         "Mandamos e não estão na folha"], linhas_res, [52, 12, 12, 9, 9, 12, 14],
        marca=lambda v: len(v) > 4 and isinstance(v[4], int) and v[4] > 0)
    cab = ["Parte", "ID Fortes", "Nome", "Setor na folha", "Mandamos", "Na folha", "Diferença", "Situação", "Obs."]
    larg = [44, 10, 34, 40, 10, 10, 10, 26, 40]

    def it(x):
        return [x["rotulo_parte"], x["id_fortes"], x["nome"], x["setor"], x["enviado"], x["na_folha"],
                x["diferenca"], x["situacao"], x["obs"]]
    aba("Divergências", "O que a folha lançou diferente do que mandamos", cab, [it(x) for x in r["divergencias"]],
        larg)
    aba("Fora da folha", "Mandamos, mas a pessoa não está nesta folha (desligada, outra folha ou código errado)",
        ["ID Fortes", "Nome", "O que mandamos"],
        [[x["id_fortes"], x["nome"], "; ".join(x["partes"])] for x in r["fora_da_folha"]], [10, 34, 90])
    aba("Tudo", "Todas as comparações, inclusive as que batem", cab, [it(x) for x in r["itens"]], larg,
        marca=lambda v: v[7] != "bate")
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()
