# -*- coding: utf-8 -*-
"""O DIÁRIO DE OBRA EM EXCEL — O MESMO VISUAL DO PDF (04/12/2026).

⚑ DUAS VOLTAS ATÉ ACERTAR, e as duas estão registradas porque o erro é de um
tipo que se repete.

Ele pediu: *"preciso que os diários tb possam ser baixados em Excel."*

1ª entrega: **uma linha por dia, em 17 colunas** — planilha de ANÁLISE. Ele:
   *"eu quero o diário em Excel da mesma forma que sai o PDF."*
2ª entrega: o documento, mas com o visual reinventado (faixas azuis, blocos
   empilhados). Ele: *"não quero uma lista de informações (…) preciso que o
   diário saia em Excel imprimível exatamente no mesmo visual que sai no
   PDF."*

**O mecanismo, nas duas:** eu traduzi o pedido para o que a ferramenta é boa
em fazer, em vez de copiar o que já existe. É o mesmo de 02/12 na tela do
fiscal — **"REUSAR NÃO É IMITAR"**, no `CLAUDE.md`. Aqui a lição ganha uma
irmã: **copiar não é "parecido", é IGUAL**. Faixa cinza é faixa cinza; dois
quadros lado a lado são lado a lado.

⚑ **ESTE ARQUIVO É UMA CÓPIA DO `erp_diario_papel.html`.** As cores, os
tamanhos de letra e a grade saem de lá, com o nome da variável do CSS ao
lado. Mexeu no papel? Mexe aqui também, senão os dois documentos divergem —
e divergir é justamente o que ele não quer.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Optional

from sqlalchemy.orm import Session

# ---------------------------------------------------------------------------
# AS CORES E A GRADE, copiadas do `:root` do `erp_diario_papel.html`
# ---------------------------------------------------------------------------
TINTA = "1F2A37"        # --tinta: o texto
FORTE = "1B3A5C"        # --forte: o azul do título e dos rótulos de seção
FIO = "AAB4C0"          # --fio: o fio fino de todas as caixas
FIO_FORTE = "6B7785"    # --fio-forte: a borda externa
FAIXA = "EEF2F7"        # --faixa: o fundo da faixa de seção
ROTULO = "64748B"       # --rotulo: o rótulo pequeno dentro das células
SUAVE = "F7F9FB"        # --suave: fundo do quadro da fiscalização
VAZIO = "94A3B8"        # a cor do "não informado", em itálico
FONTE = "Arial"

# ⚑ 13 COLUNAS: seis de cada lado e uma estreita no meio. É o `.duas` do
# papel (`display:flex; gap:6pt`) — sem a coluna do meio, os dois quadros se
# encostariam, e no papel eles não se encostam.
COLS = 13
MEIO = 7
LARGURA = 6.9
LARGURA_MEIO = 0.9

ESQ = (1, 6)            # o quadro da esquerda
DIR = (8, 13)           # o quadro da direita
TODA = (1, COLS)

# Alturas em pontos. O papel mede em `min-height` de 92/46/26pt; aqui a
# conta é por LINHA do Excel, que é o que o Excel sabe empilhar.
ALTURA_LINHA = 12.5


def _f(**kw):
    from openpyxl.styles import Font
    kw.setdefault("name", FONTE)
    return Font(**kw)


class Folha:
    """Desenha o diário numa planilha, copiando a folha de estilo do papel.

    Todo método recebe a faixa de colunas (c1, c2) e a linha onde começar, e
    devolve a linha seguinte. É isso que permite desenhar DOIS quadros lado a
    lado — o `.duas` do papel — em vez de empilhar tudo.
    """

    def __init__(self, ws):
        from openpyxl.styles import Alignment, Border, PatternFill, Side
        self.ws = ws
        self.linha = 1
        self.A, self.B, self.P = Alignment, Border, PatternFill
        self.fino = Side(style="thin", color=FIO)
        self.forte = Side(style="medium", color=FIO_FORTE)
        self.azul = Side(style="thick", color=FORTE)

    # -- ferramentas ------------------------------------------------------
    def _cel(self, r: int, c1: int, c2: int):
        if c2 > c1:
            self.ws.merge_cells(start_row=r, start_column=c1,
                                end_row=r, end_column=c2)
        return self.ws.cell(row=r, column=c1)

    def _altura(self, r: int, pontos: float) -> None:
        atual = self.ws.row_dimensions[r].height or 0
        self.ws.row_dimensions[r].height = max(atual, pontos)

    def _pintar(self, r1: int, r2: int, c1: int, c2: int, cor: str) -> None:
        for r in range(r1, r2 + 1):
            for c in range(c1, c2 + 1):
                self.ws.cell(row=r, column=c).fill = self.P(
                    "solid", fgColor=cor)

    def _moldura(self, r1: int, r2: int, c1: int, c2: int, *,
                 lado=None, esquerda=None) -> None:
        """Fio em volta — célula a célula, que é como o Excel entende borda."""
        lado = lado or self.fino
        for r in range(r1, r2 + 1):
            for c in range(c1, c2 + 1):
                cel = self.ws.cell(row=r, column=c)
                cel.border = self.B(
                    top=lado if r == r1 else cel.border.top,
                    bottom=lado if r == r2 else cel.border.bottom,
                    left=(esquerda or lado) if c == c1 else cel.border.left,
                    right=lado if c == c2 else cel.border.right)

    def _linha_fina(self, r: int, c1: int, c2: int) -> None:
        for c in range(c1, c2 + 1):
            cel = self.ws.cell(row=r, column=c)
            cel.border = self.B(top=cel.border.top, bottom=self.fino,
                                left=cel.border.left, right=cel.border.right)

    def espaco(self, pontos: float = 5) -> None:
        self._altura(self.linha, pontos)
        self.linha += 1

    # -- a marca e o cabeçalho (o `.marca` e o `.topo` do papel) ----------
    def marca(self, orgao: str, unidade: str, empresa: str) -> int:
        r = self.linha
        cel = self._cel(r, *TODA)
        cel.value = "DIÁRIO DE OBRA"
        cel.font = _f(bold=True, size=15, color=FORTE)
        cel.alignment = self.A(horizontal="center", vertical="center")
        self._altura(r, 22)
        r += 1
        for texto, tamanho, cor, negrito in (
                (orgao, 8.5, TINTA, True),
                (unidade, 7.5, ROTULO, False),
                (empresa, 7.5, ROTULO, False)):
            if not texto:
                continue
            cel = self._cel(r, *TODA)
            cel.value = texto.upper() if tamanho == 7.5 and not negrito else texto
            cel.font = _f(bold=negrito, size=tamanho, color=cor)
            cel.alignment = self.A(horizontal="center")
            self._altura(r, 11)
            r += 1
        self._moldura(self.linha, r - 1, *TODA, lado=self.forte)
        self.linha = r
        return r

    def faixa_do_topo(self, celulas: list[tuple[str, Any, int, int]],
                      *, numero: Optional[tuple[int, int]] = None) -> None:
        """Uma linha do `.topo`: rótulo miúdo em cima, valor embaixo.

        ⚑ DUAS LINHAS DO EXCEL para o que no papel é uma célula só: uma
        célula do Excel tem UMA fonte, e rótulo do mesmo tamanho do valor
        vira sopa de letras.
        """
        r = self.linha
        alto = 1
        for rotulo, valor, c1, c2 in celulas:
            cabem = max(1, (c2 - c1 + 1) * 7)
            alto = max(alto, math.ceil(len(str(valor or "")) / cabem))
        for rotulo, valor, c1, c2 in celulas:
            destaque = numero is not None and (c1, c2) == numero
            cel = self._cel(r, c1, c2)
            cel.value = (rotulo or "").upper()
            cel.font = _f(size=6.2, color=ROTULO)
            cel.alignment = self.A(vertical="bottom",
                                   horizontal="center" if destaque else "left",
                                   indent=0 if destaque else 1)
            v = self._cel(r + 1, c1, c2)
            v.value = valor if (valor not in (None, "")) else "—"
            if destaque:
                v.font = _f(bold=True, size=15, color=FORTE)
                v.alignment = self.A(horizontal="center", vertical="top")
                self._pintar(r, r + 1, c1, c2, FAIXA)
            else:
                v.font = _f(bold=True, size=9, color=TINTA)
                v.alignment = self.A(vertical="top", wrap_text=True, indent=1)
            self._moldura(r, r + 1, c1, c2)
        self._altura(r, 9)
        # ⚑ A LINHA DO VALOR CRESCE com o texto E com o número grande do
        # "dia de obra" (15pt). Com altura fixa o número saía cortado pela
        # metade — visto na folha convertida, não no código.
        self._altura(r + 1, max(20 if numero else 0, 13 * min(3, alto)))
        self.linha = r + 2

    # -- as seções (o `h2` e o `.quadro` do papel) ------------------------
    def faixa(self, titulo: str, nota: str = "", faixa_cols=TODA,
              linha: Optional[int] = None) -> int:
        """O `h2`: fundo cinza, letra azul miúda, nota à direita."""
        r = self.linha if linha is None else linha
        c1, c2 = faixa_cols
        corte = c2 - 3 if nota and (c2 - c1) >= 5 else c2
        cel = self._cel(r, c1, corte)
        cel.value = titulo.upper()
        cel.font = _f(bold=True, size=7.2, color=FORTE)
        cel.alignment = self.A(vertical="center", indent=1)
        if corte < c2:
            n = self._cel(r, corte + 1, c2)
            n.value = nota
            n.font = _f(size=6.8, color=ROTULO)
            n.alignment = self.A(vertical="center", horizontal="right", indent=1)
        self._pintar(r, r, c1, c2, FAIXA)
        self._moldura(r, r, c1, c2)
        self._altura(r, 13)
        return r + 1

    def quadro(self, valor: str, *, linhas: int = 4, cols=TODA,
               vazio: str = "Não informado.", fiscal: bool = False,
               linha: Optional[int] = None) -> int:
        """O `.quadro`: caixa com fio, texto respeitando a quebra de linha."""
        r1 = self.linha if linha is None else linha
        r2 = r1 + linhas - 1
        c1, c2 = cols
        self.ws.merge_cells(start_row=r1, start_column=c1,
                            end_row=r2, end_column=c2)
        cel = self.ws.cell(row=r1, column=c1)
        texto = (valor or "").strip()
        cel.value = texto or vazio
        cel.font = _f(size=8.5, italic=not texto,
                      color=TINTA if texto else VAZIO)
        cel.alignment = self.A(vertical="top", wrap_text=True, indent=1)
        for r in range(r1, r2 + 1):
            self._altura(r, ALTURA_LINHA)
        if fiscal:
            self._pintar(r1, r2, c1, c2, SUAVE)
        self._moldura(r1, r2, c1, c2,
                      esquerda=self.azul if fiscal else None)
        return r2 + 1

    def tabela(self, cabecalhos: list[tuple[str, int]],
               linhas: list[list[Any]], *, total: Optional[list[Any]] = None,
               cols=TODA, vazio: str = "", altura_minima: int = 0,
               linha: Optional[int] = None) -> int:
        """A `table` do papel: cabeçalho cinza miúdo, fio fino em tudo."""
        r = self.linha if linha is None else linha
        c1, c2 = cols
        if not linhas:
            return self.quadro("", linhas=max(2, altura_minima), cols=cols,
                               vazio=vazio or "Nada registrado.", linha=r)
        largura = c2 - c1 + 1
        pesos = [p for _, p in cabecalhos]
        soma = sum(pesos) or 1
        faixas, coluna = [], c1
        for i, peso in enumerate(pesos):
            fim = c2 if i == len(pesos) - 1 else min(
                c2, coluna + max(1, round(peso * largura / soma)) - 1)
            faixas.append((coluna, fim))
            coluna = fim + 1
        inicio = r
        for (a, b), (rotulo, _) in zip(faixas, cabecalhos):
            cel = self._cel(r, a, b)
            cel.value = rotulo.upper()
            cel.font = _f(bold=True, size=6.6, color=ROTULO)
            cel.alignment = self.A(vertical="center", indent=1)
        self._pintar(r, r, c1, c2, FAIXA)
        self._altura(r, 12)
        r += 1
        corpo = linhas + ([total] if total else [])
        for valores in corpo:
            ehtotal = total is not None and valores is total
            for (a, b), v in zip(faixas, valores):
                cel = self._cel(r, a, b)
                cel.value = v
                cel.font = _f(size=8, bold=ehtotal, color=TINTA)
                cel.alignment = self.A(
                    vertical="center", indent=1,
                    horizontal="right" if isinstance(v, (int, float)) else "left")
            self._altura(r, ALTURA_LINHA)
            r += 1
        for rr in range(inicio, r):
            for a, b in faixas:
                self._moldura(rr, rr, a, b)
        self._moldura(inicio, r - 1, c1, c2)
        while r - inicio < altura_minima:
            self._altura(r, ALTURA_LINHA)
            r += 1
        return r

    def rotulo_interno(self, texto: str, cols=TODA,
                       linha: Optional[int] = None) -> int:
        """O `span.papel`: um rótulo miúdo dentro de um quadro."""
        r = self.linha if linha is None else linha
        cel = self._cel(r, *cols)
        cel.value = texto.upper()
        cel.font = _f(bold=True, size=6.6, color=ROTULO)
        cel.alignment = self.A(vertical="center", indent=1)
        self._altura(r, 11)
        return r + 1

    # -- o pé da folha ----------------------------------------------------
    def assinaturas(self, esquerda: list[str], direita: list[str]) -> None:
        self.espaco(18)
        r = self.linha
        for (c1, c2), linhas in (((2, 6), esquerda), ((8, 12), direita)):
            rr = r
            for i, texto in enumerate(linhas):
                cel = self._cel(rr, c1, c2)
                cel.value = texto
                cel.font = _f(size=8.4 if i == 0 else 7,
                              bold=(i == 0 or i == len(linhas) - 1),
                              color=TINTA if i == 0 else ROTULO)
                cel.alignment = self.A(horizontal="center")
                self._altura(rr, 12 if i == 0 else 10)
                if i == 0:
                    for c in range(c1, c2 + 1):
                        k = self.ws.cell(row=rr, column=c)
                        k.border = self.B(top=self.forte)
                rr += 1
        self.linha = r + max(len(esquerda), len(direita))

    def rodape(self, esquerda: str, direita: str, rascunho: bool) -> None:
        self.espaco(8)
        r = self.linha
        cel = self._cel(r, 1, 5)
        cel.value = esquerda
        cel.font = _f(size=6.8, color=ROTULO)
        cel.alignment = self.A(vertical="center", indent=1)
        d = self._cel(r, 6, COLS)
        d.value = direita
        d.font = _f(size=6.2, color="B00020" if rascunho else ROTULO,
                    bold=rascunho)
        d.alignment = self.A(horizontal="right", vertical="center", indent=1)
        for c in range(1, COLS + 1):
            k = self.ws.cell(row=r, column=c)
            k.border = self.B(top=self.fino)
        self._altura(r, 12)
        self.linha = r + 1


# ---------------------------------------------------------------------------
# OS TRÊS MODELOS — a ORDEM dos quadros é a do papel de cada um
#
# ⚑ No modelo do órgão a ordem é CLÁUSULA DE CONTRATO. Ela não é escolha desta
# função: vem do cadastro da obra, exatamente como no PDF.
# ---------------------------------------------------------------------------
def _carimbo(o: dict[str, Any], chave: str, padrao: str,
             papel: str) -> list[str]:
    """As linhas de uma assinatura na planilha, na ordem em que saem.

    Nome, título e "Conselho - Registro" vêm prontos de `diario.carimbo`; o
    papel (CONTRATADA / FISCALIZAÇÃO) fecha o bloco, como na folha.

    ⚠️ A EMPRESA E O ÓRGÃO SAÍRAM DAQUI em 08/12/2026. Ele: *"cacete, ainda
    tá saindo a empresa e o órgão?"* O carimbo tem TRÊS linhas e só elas. Os
    dois continuam no ALTO da folha, que é onde sempre estiveram.

    ⚠️ A PRIMEIRA LINHA NUNCA É VAZIA porque é ela que leva o traço da
    assinatura: célula sem conteúdo nenhum perde a borda de cima no Excel, e
    aí não sobra onde assinar. Um espaço resolve. As outras somem quando
    vazias, para o bloco não ficar com buraco no meio.
    """
    linhas = list(o.get(chave) or ["", "", ""])
    corpo = [x for x in linhas[1:] if x] or [padrao]
    return [linhas[0] or " "] + corpo + [papel]


def _br(iso: Any) -> str:
    partes = str(iso or "").split("-")
    return "/".join(reversed(partes)) if len(partes) == 3 else "—"


def _prazo(p: dict[str, Any]) -> str:
    if not p.get("total"):
        return f"{p['decorridos']} dias decorridos" if p.get("decorridos") else "—"
    texto = f"{p['decorridos']} de {p['total']} dias"
    if p.get("faltam") is not None:
        texto += (f" · {abs(p['faltam'])} além do prazo" if p["faltam"] < 0
                  else f" · faltam {p['faltam']}")
    return texto


def _equipamentos(p: dict[str, Any]) -> str:
    lista = p.get("equipamentos_lista") or []
    if lista:
        texto = " · ".join(
            f"{q['quantidade']} {q['descricao']}"
            + (f" ({q['observacao']})" if q.get("observacao") else "")
            for q in lista)
        return texto + (f" — {p['equipamentos']}" if p.get("equipamentos") else "")
    return (p.get("equipamentos") or "").strip()


def _efetivo(e: dict[str, Any]):
    linhas = [[l["funcao"], l.get("tipo") or "próprio", l["quantidade"]]
              for l in (e.get("linhas") or [])]
    total = ["Total", "", sum(l[2] for l in linhas)] if linhas else None
    return linhas, total


def _ocorrencias(p: dict[str, Any]) -> str:
    texto = p.get("ocorrencias") or ""
    if p.get("fiscalizacao_esteve"):
        visita = "A fiscalização esteve na obra." + (
            f" {p['fiscalizacao_quem']}" if p.get("fiscalizacao_quem") else "")
        texto = visita + ("\n" + texto if texto else "")
    return texto


def _fiscalizacao(p: dict[str, Any]) -> str:
    obs = p.get("obs_fiscalizacao") or ""
    if obs and p.get("obs_fiscalizacao_por"):
        obs += f"\n\nregistrado por {p['obs_fiscalizacao_por']}"
    return obs


def _cabecalho(f: Folha, r: dict[str, Any], p: dict[str, Any]) -> None:
    o = r["obra"]
    f.marca(o.get("contratante") or "", o.get("contratante_unidade") or "",
            (o.get("empresa") or "")
            + (f" · CNPJ {o['empresa_cnpj']}" if o.get("empresa_cnpj") else ""))
    f.faixa_do_topo([("Obra", o.get("rotulo"), 1, 7),
                     ("Contrato nº", o.get("contrato"), 8, 11),
                     ("Dia de obra", (p.get("prazo") or {}).get("decorridos"),
                      12, 13)], numero=(12, 13))
    f.faixa_do_topo([
        ("Data", f"{_br(p['data'])} · {p.get('dia_da_semana') or ''}", 1, 4),
        ("Horário de trabalho", p.get("horario_trabalho"), 5, 8),
        ("Ordem de serviço", o.get("ordem_servico"), 9, 11),
        ("Folha", f"{p.get('folha')}/{p.get('folhas')}", 12, 13)])
    f.faixa_do_topo([("Início", _br(o.get("data_inicio")), 1, 2),
                     ("Término previsto", _br(o.get("data_termino")), 3, 4),
                     ("Prazo", _prazo(p.get("prazo") or {}), 5, 7),
                     ("Local", o.get("endereco"), 8, 13)])
    if o.get("objeto"):
        f.faixa_do_topo([("Objeto", o["objeto"], 1, 13)])


def _assinaturas(f: Folha, r: dict[str, Any]) -> None:
    o = r["obra"]
    f.assinaturas(
        # ⚑ O CARIMBO EM TRÊS LINHAS, igual ao do papel: nome, título,
        # "Conselho - Registro". Montado uma vez em `diario.py` — aqui só se
        # lê, senão o Excel e a folha divergem no primeiro ajuste.
        #
        # ⚠️ Vazio sai EM BRANCO, de propósito: a folha é assinada à mão, e
        # inventar o que não está cadastrado seria falsidade.
        _carimbo(o, "rt_carimbo", "Responsável técnico", "CONTRATADA"),
        _carimbo(o, "fiscal_carimbo", "Fiscal do contrato",
                 "CONTRATANTE · FISCALIZAÇÃO"))


def _corpo_completo(f: Folha, r: dict[str, Any], p: dict[str, Any]) -> None:
    """O modelo BWS ampliado — o padrão do sistema."""
    if p.get("sem_expediente"):
        f.linha = f.faixa("1 · Expediente")
        f.linha = f.quadro("", linhas=3, vazio="NÃO HOUVE EXPEDIENTE NESTE DIA")
        n = 2
    else:
        # ⚑ OS DOIS QUADROS LADO A LADO — é o `.duas` do papel. Empilhá-los
        # já foi tentado, e ele viu a diferença na hora.
        topo = f.linha
        esq = f.faixa("1 · Condições do tempo", faixa_cols=ESQ, linha=topo)
        esq = f.tabela([("Período", 1), ("Tempo", 1)],
                       [["Manhã", p.get("tempo_manha") or "—"],
                        ["Tarde", p.get("tempo_tarde") or "—"]],
                       cols=ESQ, linha=esq)
        esq = f.rotulo_interno("Equipamentos em obra", cols=ESQ, linha=esq)
        esq = f.quadro(_equipamentos(p), linhas=3, cols=ESQ, linha=esq)
        dir_ = f.faixa("2 · Efetivo em obra", "vem do ponto eletrônico",
                       faixa_cols=DIR, linha=topo)
        linhas, total = _efetivo(p.get("efetivo") or {})
        dir_ = f.tabela([("Função", 3), ("Vínculo", 2), ("Qtde.", 1)], linhas,
                        total=total, cols=DIR,
                        vazio=(p.get("efetivo") or {}).get("indisponivel")
                              or "Sem efetivo registrado neste dia.",
                        altura_minima=5, linha=dir_)
        f.linha = max(esq, dir_)
        f.espaco(4)
        f.linha = f.faixa("3 · Relato diário — serviços executados")
        f.linha = f.quadro(p.get("relato"), linhas=8)
        n = 4
        if p.get("historico"):
            f.linha = f.faixa("4 · Histórico dos serviços")
            f.linha = f.quadro(p.get("historico"), linhas=3)
            n = 5
        if p.get("material"):
            f.linha = f.faixa(f"{n} · Materiais recebidos", "vem de Suprimentos")
            f.linha = f.tabela(
                [("Material", 4), ("Fornecedor", 3), ("Nota", 2), ("Qtde.", 2)],
                [[m["item"], m.get("fornecedor") or "—", m.get("nota") or "—",
                  f"{m['quantidade']} {m.get('unidade') or ''}".strip()]
                 for m in p["material"]])
            n += 1
        f.linha = f.faixa(f"{n} · Ocorrências")
        f.linha = f.quadro(_ocorrencias(p), linhas=3, vazio="Sem ocorrências.")
        n += 1
    f.linha = f.faixa(f"{n} · Observações da fiscalização")
    f.linha = f.quadro(_fiscalizacao(p), linhas=4, fiscal=True,
                       vazio="Campo reservado à fiscalização.")


def _corpo_bws(f: Folha, r: dict[str, Any], p: dict[str, Any]) -> None:
    """O modelo que a empresa já usava: duas caixas grandes."""
    if p.get("sem_expediente"):
        f.linha = f.faixa("Expediente")
        f.linha = f.quadro("", linhas=3, vazio="NÃO HOUVE EXPEDIENTE NESTE DIA")
    else:
        topo = f.linha
        esq = f.faixa("Condições do tempo", faixa_cols=ESQ, linha=topo)
        esq = f.tabela([("Período", 1), ("Tempo", 1)],
                       [["Manhã", p.get("tempo_manha") or "—"],
                        ["Tarde", p.get("tempo_tarde") or "—"]],
                       cols=ESQ, linha=esq)
        dir_ = f.faixa("Equipamentos em obra", faixa_cols=DIR, linha=topo)
        dir_ = f.quadro(_equipamentos(p), linhas=3, cols=DIR, linha=dir_)
        f.linha = max(esq, dir_)
        f.espaco(4)
        f.linha = f.faixa("Anotações da contratada")
        partes = [p.get("relato") or ""]
        for rotulo, valor in (("Histórico dos serviços", p.get("historico")),
                              ("Ocorrências", _ocorrencias(p))):
            if valor:
                partes.append(f"\n{rotulo}\n{valor}")
        if p.get("material"):
            partes.append("\nMaterial recebido\n" + "; ".join(
                f"{m['quantidade']} {m.get('unidade') or ''} {m['item']}".strip()
                for m in p["material"]))
        e = p.get("efetivo") or {}
        if e.get("linhas"):
            partes.append(
                f"\nEquipe técnica / produção\nEquipe composta por "
                f"{e.get('total')} colaborador(es): "
                + ", ".join(f"{l['quantidade']:02d} {l['funcao']}"
                            for l in e["linhas"]) + ".")
        f.linha = f.quadro("\n".join(x for x in partes if x), linhas=15)
    f.linha = f.faixa("Anotações da fiscalização")
    f.linha = f.quadro(_fiscalizacao(p), linhas=5, fiscal=True,
                       vazio="Campo reservado à fiscalização.")


def _corpo_orgao(f: Folha, r: dict[str, Any], p: dict[str, Any]) -> None:
    """O RDO em quadros que a Prefeitura exige — a ORDEM é do contrato."""
    if p.get("sem_expediente"):
        f.linha = f.faixa("Expediente")
        f.linha = f.quadro("", linhas=3, vazio="NÃO HOUVE EXPEDIENTE NESTE DIA")
    else:
        f.linha = f.faixa("Condições do tempo")
        f.linha = f.tabela([("Período", 1), ("Tempo", 3)],
                           [["Manhã", p.get("tempo_manha") or "—"],
                            ["Tarde", p.get("tempo_tarde") or "—"]])
        f.linha = f.faixa("Histórico dos serviços / ocorrências")
        f.linha = f.quadro(p.get("historico"), linhas=3)
        f.linha = f.faixa("Quadro técnico")
        linhas, total = _efetivo(p.get("efetivo") or {})
        f.linha = f.tabela([("Função", 3), ("Vínculo", 2), ("Qtde.", 1)],
                           linhas, total=total,
                           vazio="Sem efetivo registrado neste dia.")
        f.linha = f.faixa("Equipamentos")
        f.linha = f.quadro(_equipamentos(p), linhas=3)
        f.linha = f.faixa("Serviços executados")
        texto = p.get("relato") or ""
        if p.get("material"):
            texto += "\n\nMaterial recebido: " + "; ".join(
                f"{m['quantidade']} {m.get('unidade') or ''} {m['item']}".strip()
                for m in p["material"])
        f.linha = f.quadro(texto, linhas=7)
    f.linha = f.faixa("Observação da fiscalização")
    f.linha = f.quadro(_fiscalizacao(p), linhas=4, fiscal=True,
                       vazio="Campo reservado à fiscalização.")
    if not p.get("sem_expediente"):
        f.linha = f.faixa("Ocorrências")
        f.linha = f.quadro(_ocorrencias(p), linhas=3, vazio="Sem ocorrências.")


CORPOS = {"completo": _corpo_completo, "bws": _corpo_bws, "orgao": _corpo_orgao}


def planilha(s: Session, obra_id: int, de: date, ate: date, *,
             so_escritos: bool = True, quem: str = "",
             modelo: Optional[str] = None) -> tuple[bytes, str]:
    """O arquivo .xlsx e o nome dele — um dia por página, igual ao PDF.

    ⚑ SAI DA MESMA REGRA DO PAPEL (`diario.relatorio`), e tem de sair: duas
    versões de "o efetivo do dia" divergiriam no primeiro ajuste, e aí a
    planilha e a via assinada diriam números diferentes sobre o mesmo dia.

    ⚑ SEM O ANEXO DAS FOTOS, e é a única diferença entre os dois arquivos —
    está dita na tela e aqui. As fotos vão EMBUTIDAS na folha: cada uma é
    baixada do Drive, encolhida e virada texto. Medido num dia com 6 fotos:
    **576 KB e 0,50 s** com elas, **3 KB e 0,01 s** sem. Um trimestre com 86
    fotos viraria um Excel de dezenas de megabytes que o computador da obra
    não abre. O anexo continua no PDF, que é a via que a fiscalização recebe.
    """
    import io as _io

    from openpyxl import Workbook
    from openpyxl.utils import get_column_letter
    from openpyxl.worksheet.pagebreak import Break

    from app.apps.erp.core import diario as svc

    # ⚑ O FORMULÁRIO DE TERCEIRO TEM CAMINHO PRÓPRIO (04/12/2026): quando a
    # obra é das que a Prefeitura de Fortaleza fiscaliza, o Excel não é
    # desenhado aqui — é o arquivo DELES, preenchido. Ver
    # `diario_planilha_pmf`, e o porquê no `modelos/LEIA-ME.md`.
    if svc.modelo_valido(modelo or svc.cabecalho(s, obra_id, ate).get("modelo")) == "pmf":
        from app.apps.erp.core import diario_planilha_pmf as pmf
        return pmf.planilha(s, obra_id, de, ate, so_escritos=so_escritos,
                            quem=quem)

    r = svc.relatorio(s, obra_id, de, ate, so_escritos=so_escritos,
                      modelo=modelo, com_fotos=False)

    wb = Workbook()
    ws = wb.active
    ws.title = "Diário"
    for c in range(1, COLS + 1):
        ws.column_dimensions[get_column_letter(c)].width = (
            LARGURA_MEIO if c == MEIO else LARGURA)

    # ⚑ A PÁGINA JÁ CONFIGURADA: quem receber o arquivo aperta imprimir e sai
    # o mesmo documento do PDF. Sem isto o Excel parte a folha ao meio na
    # primeira impressão, e o documento vira dois pedaços.
    ws.page_setup.orientation = "portrait"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_margins.left = ws.page_margins.right = 0.35
    ws.page_margins.top = ws.page_margins.bottom = 0.35
    ws.print_options.horizontalCentered = True
    ws.sheet_view.showGridLines = False

    corpo = CORPOS.get(r["modelo"], _corpo_completo)
    f = Folha(ws)
    for i, p in enumerate(r["paginas"]):
        if i:
            # A quebra ANTES do dia seguinte é o que faz "um dia por página"
            # valer na impressão — a mesma promessa do PDF.
            ws.row_breaks.append(Break(id=f.linha - 1))
        _cabecalho(f, r, p)
        f.espaco(5)
        corpo(f, r, p)
        if p.get("correcoes"):
            f.linha = f.faixa("Corrigido após o fechamento")
            f.linha = f.quadro("; ".join(
                f"{c['campo']} ({c['quando']}) — {c['motivo']}"
                for c in p["correcoes"]), linhas=2)
        _assinaturas(f, r)
        f.rodape(
            f"{r['obra'].get('codigo') or ''} · dia de obra "
            f"{(p.get('prazo') or {}).get('decorridos') or '—'} · {_br(p['data'])}",
            f"Emitido pelo ERP BWS em {_br(r['gerado_em'])}"
            + (" · RASCUNHO — diário ainda não fechado"
               if p.get("situacao") != "FECHADO" else ""),
            rascunho=p.get("situacao") != "FECHADO")
        f.espaco(10)

    if not r["paginas"]:
        f.marca(r["obra"].get("rotulo") or "", "", "")
        f.linha = f.quadro("", linhas=3,
                           vazio="Nenhum diário escrito neste período.")

    buf = _io.BytesIO()
    wb.save(buf)
    nome = (f"diario_{_seguro(r['obra'].get('codigo') or obra_id)}"
            f"_{de:%Y-%m-%d}_a_{ate:%Y-%m-%d}.xlsx")
    return buf.getvalue(), nome


def _seguro(texto: Any) -> str:
    """Nome de arquivo sem acento, espaço nem barra — o navegador agradece."""
    import re
    import unicodedata
    sem_acento = unicodedata.normalize("NFKD", str(texto))
    sem_acento = sem_acento.encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^A-Za-z0-9_-]+", "-", sem_acento).strip("-") or "obra"
