# -*- coding: utf-8 -*-
"""O DIÁRIO DE OBRA EM EXCEL — NO FORMATO DO DOCUMENTO (04/12/2026).

⚑ A SEGUNDA VOLTA, e o erro da primeira está registrado porque ele se repete.

Ele pediu: *"preciso que os diários tb possam ser baixados em Excel."* Eu
entreguei **uma linha por dia, em 17 colunas** — planilha de ANÁLISE. Ele
corrigiu: *"eu quero o diário em Excel da mesma forma que sai o PDF."*

**O mecanismo do erro é o mesmo de 02/12** (a tela do fiscal, que eu inventei
duas vezes antes de entender): ao ouvir "Excel", eu pensei no que o Excel é
BOM — filtrar e somar — em vez de no que ele pediu, que é **o diário**. O
formato do arquivo não muda o que o documento é. Quem baixa o diário quer o
diário; se quisesse uma tabela de análise, teria pedido uma tabela.

⚑ **A pergunta que evita isto:** "ele pediu outro FORMATO da mesma coisa, ou
outra COISA?" Outro formato da mesma coisa é tradução — a saída tem de ser
reconhecível como a original.

Então: uma folha de Excel **por dia**, com a mesma moldura, os mesmos quadros,
na mesma ordem do modelo que o contrato da obra exige, com quebra de página
entre os dias e a página já configurada em A4 retrato. Imprimir a planilha
dá o mesmo documento que o PDF.

⚑ O QUE A PLANILHA GANHA POR SER PLANILHA, e é só isto: as células são
EDITÁVEIS. Quem precisa ajustar um texto antes de mandar, ajusta. Era o que
o PDF não deixava fazer.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Optional

from sqlalchemy.orm import Session

# A GRADE: 12 colunas, como as faixas do papel (`m.cel(rotulo, valor, peso)`
# usa pesos que somam 12 em cada linha do cabeçalho). Mantê-las iguais é o que
# deixa o Excel sair com as mesmas divisões do PDF.
COLUNAS = 12
LARGURA_COLUNA = 7.4

AZUL = "0B2C5C"
FIO = "BBBBBB"
FIO_FORTE = "555555"
CINZA_ROTULO = "666666"
AMBAR_PALIDO = "FFFBF0"
CINZA_FUNDO = "F2F4F7"


def _estilos():
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    fino = Side(style="thin", color=FIO)
    forte = Side(style="medium", color=FIO_FORTE)
    return {
        "Alignment": Alignment, "Border": Border, "Font": Font,
        "PatternFill": PatternFill, "Side": Side, "fino": fino, "forte": forte,
    }


class Folha:
    """Escreve o diário numa planilha, um dia por página.

    Guarda a linha corrente e desenha em cima dela. Tudo que mexe em moldura
    passa por aqui — assim o dia 1 e o dia 60 saem iguais, que é o mínimo que
    se espera de um documento.
    """

    def __init__(self, ws):
        from openpyxl.styles import Alignment, Border, Font, PatternFill
        self.ws = ws
        self.linha = 1
        self.A, self.B, self.F, self.P = Alignment, Border, Font, PatternFill
        e = _estilos()
        self.fino, self.forte = e["fino"], e["forte"]

    # -- ferramentas ------------------------------------------------------
    def _mesclar(self, c1: int, c2: int, altura: Optional[float] = None) -> Any:
        self.ws.merge_cells(start_row=self.linha, start_column=c1,
                            end_row=self.linha, end_column=c2)
        if altura:
            self.ws.row_dimensions[self.linha].height = altura
        return self.ws.cell(row=self.linha, column=c1)

    def _moldura(self, r1: int, r2: int, c1: int = 1, c2: int = COLUNAS,
                 forte: bool = False) -> None:
        """Fio em volta de um retângulo — célula a célula, que é como o Excel
        entende borda. Sem isto o quadro só teria fio onde houver texto."""
        lado = self.forte if forte else self.fino
        for r in range(r1, r2 + 1):
            for c in range(c1, c2 + 1):
                cel = self.ws.cell(row=r, column=c)
                cel.border = self.B(
                    top=lado if r == r1 else cel.border.top,
                    bottom=lado if r == r2 else cel.border.bottom,
                    left=lado if c == c1 else cel.border.left,
                    right=lado if c == c2 else cel.border.right)

    def pular(self, quantas: int = 1, altura: float = 5) -> None:
        for _ in range(quantas):
            self.ws.row_dimensions[self.linha].height = altura
            self.linha += 1

    # -- peças do documento ------------------------------------------------
    def marca(self, titulo: str, orgao: str, unidade: str, empresa: str) -> None:
        cel = self._mesclar(1, COLUNAS, 22)
        cel.value = titulo
        cel.font = self.F(bold=True, size=15, color=AZUL)
        cel.alignment = self.A(horizontal="center", vertical="center")
        self.linha += 1
        for texto, tamanho in ((orgao, 10), (unidade, 9), (empresa, 9)):
            if not texto:
                continue
            cel = self._mesclar(1, COLUNAS, 13)
            cel.value = texto
            cel.font = self.F(size=tamanho, color=CINZA_ROTULO,
                              bold=(tamanho == 10))
            cel.alignment = self.A(horizontal="center")
            self.linha += 1

    def faixa_de_celulas(self, celulas: list[tuple[str, Any, int]]) -> None:
        """Uma linha do cabeçalho: rótulo miúdo em cima, valor embaixo.

        É o `.cel` do papel. Duas linhas do Excel, porque uma célula só tem
        uma fonte — e rótulo do mesmo tamanho do valor vira sopa de letras.
        """
        import math
        inicio = self.linha
        coluna = 1
        maior_altura = 1
        for rotulo, valor, peso in celulas:
            # Cabe mais ou menos 7 caracteres por coluna, na fonte 9,5 negrito.
            cabem = max(1, peso * 7)
            maior_altura = max(maior_altura,
                               math.ceil(len(str(valor or "")) / cabem))
            fim = min(COLUNAS, coluna + peso - 1)
            self.ws.merge_cells(start_row=inicio, start_column=coluna,
                                end_row=inicio, end_column=fim)
            r = self.ws.cell(row=inicio, column=coluna)
            r.value = (rotulo or "").upper()
            r.font = self.F(size=7.5, color=CINZA_ROTULO)
            r.alignment = self.A(vertical="bottom")
            self.ws.merge_cells(start_row=inicio + 1, start_column=coluna,
                                end_row=inicio + 1, end_column=fim)
            v = self.ws.cell(row=inicio + 1, column=coluna)
            v.value = valor if (valor not in (None, "")) else "—"
            v.font = self.F(size=9.5, bold=True)
            v.alignment = self.A(vertical="top", wrap_text=True)
            self._moldura(inicio, inicio + 1, coluna, fim)
            coluna = fim + 1
        # ⚑ A ALTURA SEGUE O TEXTO MAIS LONGO DA FAIXA (04/12/2026). O Excel
        # NÃO cresce a linha sozinho quando a célula está mesclada — e foi
        # assim que o endereço da obra saiu cortado na primeira folha
        # gerada: "Rua das Acácias, 120, Bairro Novo — Recife - P". Em
        # documento, campo cortado é campo errado.
        self.ws.row_dimensions[inicio].height = 11
        self.ws.row_dimensions[inicio + 1].height = 15 * min(3, max(1, maior_altura))
        self.linha = inicio + 2

    def titulo_de_bloco(self, texto: str, nota: str = "") -> None:
        cel = self._mesclar(1, COLUNAS, 16)
        cel.value = texto + (f"   ({nota})" if nota else "")
        cel.font = self.F(bold=True, size=9, color="FFFFFF")
        cel.fill = self.P("solid", fgColor=AZUL)
        cel.alignment = self.A(vertical="center", indent=1)
        self.linha += 1

    def quadro_de_texto(self, valor: str, linhas: int = 6,
                        vazio: str = "Não informado.",
                        fundo: Optional[str] = None) -> None:
        """O quadro alto que a pessoa escreveu.

        ⚠️ ALTURA FIXA, como no papel: o quadro do relato tem o mesmo tamanho
        em todo dia, inclusive no dia de pouca escrita. Quadro que encolhe
        faria cada folha sair de um jeito — e o documento perde a cara de
        formulário, que é o que a fiscalização reconhece.
        """
        inicio = self.linha
        fim = inicio + linhas - 1
        self.ws.merge_cells(start_row=inicio, start_column=1,
                            end_row=fim, end_column=COLUNAS)
        cel = self.ws.cell(row=inicio, column=1)
        texto = (valor or "").strip()
        cel.value = texto or vazio
        cel.font = self.F(size=9.5, italic=not texto,
                          color="000000" if texto else CINZA_ROTULO)
        cel.alignment = self.A(vertical="top", wrap_text=True, indent=1)
        if fundo:
            for r in range(inicio, fim + 1):
                for c in range(1, COLUNAS + 1):
                    self.ws.cell(row=r, column=c).fill = self.P(
                        "solid", fgColor=fundo)
        for r in range(inicio, fim + 1):
            self.ws.row_dimensions[r].height = 13
        self._moldura(inicio, fim)
        self.linha = fim + 1

    def tabela(self, cabecalhos: list[tuple[str, int]],
               linhas: list[list[Any]], total: Optional[list[Any]] = None,
               vazio: str = "") -> None:
        if not linhas:
            self.quadro_de_texto("", linhas=2, vazio=vazio or "Nada registrado.")
            return
        inicio = self.linha
        coluna = 1
        faixas = []
        for rotulo, peso in cabecalhos:
            fim = min(COLUNAS, coluna + peso - 1)
            faixas.append((coluna, fim))
            self.ws.merge_cells(start_row=self.linha, start_column=coluna,
                                end_row=self.linha, end_column=fim)
            cel = self.ws.cell(row=self.linha, column=coluna)
            cel.value = rotulo
            cel.font = self.F(bold=True, size=8.5)
            cel.fill = self.P("solid", fgColor=CINZA_FUNDO)
            cel.alignment = self.A(vertical="center", indent=1)
            coluna = fim + 1
        self.ws.row_dimensions[self.linha].height = 14
        self.linha += 1
        for valores in linhas + ([total] if total else []):
            ehtotal = total is not None and valores is total
            for (c1, c2), v in zip(faixas, valores):
                self.ws.merge_cells(start_row=self.linha, start_column=c1,
                                    end_row=self.linha, end_column=c2)
                cel = self.ws.cell(row=self.linha, column=c1)
                cel.value = v
                cel.font = self.F(size=9, bold=ehtotal)
                cel.alignment = self.A(
                    vertical="center", indent=1,
                    horizontal="right" if isinstance(v, (int, float)) else "left")
            self.ws.row_dimensions[self.linha].height = 13
            self.linha += 1
        self._moldura(inicio, self.linha - 1)
        for c1, c2 in faixas[:-1]:
            for r in range(inicio, self.linha):
                cel = self.ws.cell(row=r, column=c2)
                cel.border = self.B(top=cel.border.top, bottom=cel.border.bottom,
                                    left=cel.border.left, right=self.fino)

    def assinaturas(self, esquerda: list[str], direita: list[str]) -> None:
        self.pular(2, altura=14)
        inicio = self.linha
        meio = COLUNAS // 2
        for (c1, c2), linhas in (((1, meio - 1), esquerda),
                                 ((meio + 1, COLUNAS), direita)):
            r = inicio
            for i, texto in enumerate(linhas):
                self.ws.merge_cells(start_row=r, start_column=c1,
                                    end_row=r, end_column=c2)
                cel = self.ws.cell(row=r, column=c1)
                cel.value = texto
                cel.font = self.F(size=9 if i == 0 else 7.5, bold=(i == 0),
                                  color="000000" if i == 0 else CINZA_ROTULO)
                cel.alignment = self.A(horizontal="center")
                if i == 0:
                    for c in range(c1, c2 + 1):
                        k = self.ws.cell(row=r, column=c)
                        k.border = self.B(top=self.forte)
                r += 1
        self.linha = inicio + max(len(esquerda), len(direita))

    def rodape(self, esquerda: str, direita: str, rascunho: bool) -> None:
        self.pular(1, altura=8)
        cel = self._mesclar(1, 7, 12)
        cel.value = esquerda
        cel.font = self.F(size=7.5, color=CINZA_ROTULO)
        d = self.ws.cell(row=self.linha, column=8)
        self.ws.merge_cells(start_row=self.linha, start_column=8,
                            end_row=self.linha, end_column=COLUNAS)
        d.value = direita + (" · RASCUNHO — diário ainda não fechado"
                             if rascunho else "")
        d.font = self.F(size=7.5, color="B00020" if rascunho else CINZA_ROTULO)
        d.alignment = self.A(horizontal="right")
        self.linha += 1


# ---------------------------------------------------------------------------
# OS TRÊS MODELOS, na ordem de cada papel
#
# ⚑ A ORDEM DOS QUADROS É CLÁUSULA DE CONTRATO no modelo do órgão — por isso
# ela não é escolha desta função: vem do cadastro da obra, exatamente como no
# PDF (`diario.modelo_valido`). Planilha que sai noutra ordem é outro
# documento.
# ---------------------------------------------------------------------------
def _prazo_por_extenso(p: dict[str, Any]) -> str:
    if not p.get("total"):
        return f"{p['decorridos']} dias decorridos" if p.get("decorridos") else "—"
    texto = f"{p['decorridos']} de {p['total']} dias"
    if p.get("faltam") is not None:
        texto += (f" · {abs(p['faltam'])} além do prazo" if p["faltam"] < 0
                  else f" · faltam {p['faltam']}")
    return texto


def _br(iso: Any) -> str:
    partes = str(iso or "").split("-")
    return "/".join(reversed(partes)) if len(partes) == 3 else "—"


def _equipamentos(p: dict[str, Any]) -> str:
    lista = p.get("equipamentos_lista") or []
    if lista:
        texto = " · ".join(
            f"{q['quantidade']} {q['descricao']}"
            + (f" ({q['observacao']})" if q.get("observacao") else "")
            for q in lista)
        if p.get("equipamentos"):
            texto += f" — {p['equipamentos']}"
        return texto
    return (p.get("equipamentos") or "").strip()


def _linhas_do_efetivo(e: dict[str, Any]) -> tuple[list[list[Any]], list[Any]]:
    linhas = [[l["funcao"], l.get("tipo") or "próprio", l["quantidade"]]
              for l in (e.get("linhas") or [])]
    total = ["Total", "", sum(l[2] for l in linhas)] if linhas else None
    return linhas, total


def _cabecalho_do_dia(f: Folha, r: dict[str, Any], p: dict[str, Any],
                      modelo: str) -> None:
    obra = r["obra"]
    f.marca("DIÁRIO DE OBRA", obra.get("contratante") or "",
            obra.get("contratante_unidade") or "",
            (obra.get("empresa") or "")
            + (f" · CNPJ {obra['empresa_cnpj']}" if obra.get("empresa_cnpj") else ""))
    f.pular(1, altura=4)
    f.faixa_de_celulas([
        ("Obra", obra.get("rotulo"), 7),
        ("Contrato nº", obra.get("contrato"), 3),
        ("Dia de obra", (p.get("prazo") or {}).get("decorridos"), 2)])
    f.faixa_de_celulas([
        ("Data", f"{_br(p['data'])} · {p.get('dia_da_semana') or ''}", 4),
        ("Horário de trabalho", p.get("horario_trabalho"), 3),
        ("Ordem de serviço", obra.get("ordem_servico"), 3),
        ("Folha", f"{p.get('folha')}/{p.get('folhas')}", 2)])
    f.faixa_de_celulas([
        ("Início", _br(obra.get("data_inicio")), 2),
        ("Término previsto", _br(obra.get("data_termino")), 3),
        ("Prazo", _prazo_por_extenso(p.get("prazo") or {}), 3),
        ("Local", obra.get("endereco"), 4)])
    if obra.get("objeto"):
        f.faixa_de_celulas([("Objeto", obra["objeto"], COLUNAS)])


def _assinaturas(f: Folha, r: dict[str, Any]) -> None:
    obra = r["obra"]
    f.assinaturas(
        [obra.get("responsavel_tecnico") or " ",
         "Responsável técnico"
         + (f" · CREA {obra['crea']}" if obra.get("crea") else "")
         + (f" · ART {obra['art_rrt']}" if obra.get("art_rrt") else ""),
         obra.get("empresa_razao") or obra.get("empresa") or "",
         "CONTRATADA"],
        [" ", "Fiscal do contrato · nome, cargo e registro",
         obra.get("contratante") or "", "CONTRATANTE · FISCALIZAÇÃO"])


def _corpo_completo(f: Folha, r: dict[str, Any], p: dict[str, Any]) -> None:
    """O modelo BWS ampliado — o padrão do sistema."""
    if p.get("sem_expediente"):
        f.titulo_de_bloco("1 · EXPEDIENTE")
        f.quadro_de_texto("", linhas=2, vazio="NÃO HOUVE EXPEDIENTE NESTE DIA")
        n = 2
    else:
        f.titulo_de_bloco("1 · CONDIÇÕES DO TEMPO")
        f.tabela([("Período", 4), ("Tempo", 8)],
                 [["Manhã", p.get("tempo_manha") or "—"],
                  ["Tarde", p.get("tempo_tarde") or "—"]])
        f.titulo_de_bloco("EQUIPAMENTOS EM OBRA")
        f.quadro_de_texto(_equipamentos(p), linhas=2)
        f.titulo_de_bloco("2 · EFETIVO EM OBRA", "vem do ponto eletrônico")
        linhas, total = _linhas_do_efetivo(p.get("efetivo") or {})
        f.tabela([("Função", 7), ("Vínculo", 3), ("Qtde.", 2)], linhas, total,
                 vazio=(p.get("efetivo") or {}).get("indisponivel")
                       or "Sem efetivo registrado neste dia.")
        f.titulo_de_bloco("3 · RELATO DIÁRIO — SERVIÇOS EXECUTADOS")
        f.quadro_de_texto(p.get("relato"), linhas=8)
        n = 4
        if p.get("historico"):
            f.titulo_de_bloco("4 · HISTÓRICO DOS SERVIÇOS")
            f.quadro_de_texto(p.get("historico"), linhas=4)
            n = 5
        if p.get("material"):
            f.titulo_de_bloco(f"{n} · MATERIAIS RECEBIDOS", "vem de Suprimentos")
            f.tabela([("Material", 5), ("Fornecedor", 3), ("Nota", 2), ("Qtde.", 2)],
                     [[m["item"], m.get("fornecedor") or "—", m.get("nota") or "—",
                       f"{m['quantidade']} {m.get('unidade') or ''}".strip()]
                      for m in p["material"]])
            n += 1
        f.titulo_de_bloco(f"{n} · OCORRÊNCIAS")
        texto = p.get("ocorrencias") or ""
        if p.get("fiscalizacao_esteve"):
            visita = "A fiscalização esteve na obra." + (
                f" {p['fiscalizacao_quem']}" if p.get("fiscalizacao_quem") else "")
            texto = (visita + ("\n" + texto if texto else ""))
        f.quadro_de_texto(texto, linhas=4, vazio="Sem ocorrências.")
        n += 1
    f.titulo_de_bloco(f"{n} · OBSERVAÇÕES DA FISCALIZAÇÃO")
    obs = p.get("obs_fiscalizacao") or ""
    if obs and p.get("obs_fiscalizacao_por"):
        obs += f"\n\nregistrado por {p['obs_fiscalizacao_por']}"
    f.quadro_de_texto(obs, linhas=5, vazio="Campo reservado à fiscalização.",
                      fundo=AMBAR_PALIDO)


def _corpo_bws(f: Folha, r: dict[str, Any], p: dict[str, Any]) -> None:
    """O modelo que a empresa já usava: duas caixas grandes."""
    if p.get("sem_expediente"):
        f.titulo_de_bloco("EXPEDIENTE")
        f.quadro_de_texto("", linhas=2, vazio="NÃO HOUVE EXPEDIENTE NESTE DIA")
    else:
        f.titulo_de_bloco("CONDIÇÕES DO TEMPO")
        f.tabela([("Período", 4), ("Tempo", 8)],
                 [["Manhã", p.get("tempo_manha") or "—"],
                  ["Tarde", p.get("tempo_tarde") or "—"]])
        f.titulo_de_bloco("ANOTAÇÕES DA CONTRATADA")
        partes = [p.get("relato") or ""]
        for rotulo, valor in (("Histórico dos serviços", p.get("historico")),
                              ("Equipamentos em obra", _equipamentos(p)),
                              ("Ocorrências", p.get("ocorrencias"))):
            if valor:
                partes.append(f"\n{rotulo}\n{valor}")
        if p.get("material"):
            partes.append("\nMaterial recebido\n" + "; ".join(
                f"{m['quantidade']} {m.get('unidade') or ''} {m['item']}".strip()
                for m in p["material"]))
        e = p.get("efetivo") or {}
        if (e.get("linhas") or []):
            partes.append(
                f"\nEquipe técnica / produção\nEquipe composta por "
                f"{e.get('total')} colaborador(es): "
                + ", ".join(f"{l['quantidade']:02d} {l['funcao']}"
                            for l in e["linhas"]) + ".")
        f.quadro_de_texto("\n".join(x for x in partes if x), linhas=16)
    f.titulo_de_bloco("ANOTAÇÕES DA FISCALIZAÇÃO")
    f.quadro_de_texto(p.get("obs_fiscalizacao"), linhas=6,
                      vazio="Campo reservado à fiscalização.",
                      fundo=AMBAR_PALIDO)


def _corpo_orgao(f: Folha, r: dict[str, Any], p: dict[str, Any]) -> None:
    """O RDO em quadros que a Prefeitura exige — a ORDEM é do contrato dele."""
    if p.get("sem_expediente"):
        f.titulo_de_bloco("EXPEDIENTE")
        f.quadro_de_texto("", linhas=2, vazio="NÃO HOUVE EXPEDIENTE NESTE DIA")
    else:
        f.titulo_de_bloco("CONDIÇÕES DO TEMPO")
        f.tabela([("Período", 4), ("Tempo", 8)],
                 [["Manhã", p.get("tempo_manha") or "—"],
                  ["Tarde", p.get("tempo_tarde") or "—"]])
        f.titulo_de_bloco("HISTÓRICO DOS SERVIÇOS / OCORRÊNCIAS")
        f.quadro_de_texto(p.get("historico"), linhas=4)
        f.titulo_de_bloco("QUADRO TÉCNICO")
        linhas, total = _linhas_do_efetivo(p.get("efetivo") or {})
        f.tabela([("Função", 7), ("Vínculo", 3), ("Qtde.", 2)], linhas, total,
                 vazio="Sem efetivo registrado neste dia.")
        f.titulo_de_bloco("EQUIPAMENTOS")
        f.quadro_de_texto(_equipamentos(p), linhas=3)
        f.titulo_de_bloco("SERVIÇOS EXECUTADOS")
        texto = p.get("relato") or ""
        if p.get("material"):
            texto += "\n\nMaterial recebido: " + "; ".join(
                f"{m['quantidade']} {m.get('unidade') or ''} {m['item']}".strip()
                for m in p["material"])
        f.quadro_de_texto(texto, linhas=8)
    f.titulo_de_bloco("OBSERVAÇÃO DA FISCALIZAÇÃO")
    f.quadro_de_texto(p.get("obs_fiscalizacao"), linhas=5,
                      vazio="Campo reservado à fiscalização.",
                      fundo=AMBAR_PALIDO)
    if not p.get("sem_expediente"):
        f.titulo_de_bloco("OCORRÊNCIAS")
        texto = p.get("ocorrencias") or ""
        if p.get("fiscalizacao_esteve"):
            texto = ("A fiscalização esteve na obra."
                     + (f" {p['fiscalizacao_quem']}" if p.get("fiscalizacao_quem") else "")
                     + ("\n" + texto if texto else ""))
        f.quadro_de_texto(texto, linhas=3, vazio="Sem ocorrências.")


CORPOS = {"completo": _corpo_completo, "bws": _corpo_bws, "orgao": _corpo_orgao}


def planilha(s: Session, obra_id: int, de: date, ate: date, *,
             so_escritos: bool = True, quem: str = "",
             modelo: Optional[str] = None) -> tuple[bytes, str]:
    """O arquivo .xlsx e o nome dele — um dia por página.

    ⚑ SAI DA MESMA REGRA DO PAPEL (`diario.relatorio`), e tem de sair: duas
    versões de "o efetivo do dia" divergiriam no primeiro ajuste, e aí a
    planilha e a via assinada diriam números diferentes sobre o mesmo dia.

    ⚑ SEM AS FOTOS, e isto é uma diferença de verdade entre os dois arquivos
    — está dita na tela e aqui. As fotos vêm EMBUTIDAS na folha: cada uma é
    baixada do Drive, encolhida e virada texto. Medido num dia com 6 fotos:
    **576 KB e 0,50 s** com elas, **3 KB e 0,01 s** sem. Um trimestre com 86
    fotos viraria um Excel de dezenas de megabytes que o computador da obra
    não abre. O anexo fotográfico continua no PDF, que é onde ele serve: é a
    via que a fiscalização recebe.
    """
    from openpyxl import Workbook
    from openpyxl.utils import get_column_letter
    from openpyxl.worksheet.pagebreak import Break

    from app.apps.erp.core import diario as svc

    r = svc.relatorio(s, obra_id, de, ate, so_escritos=so_escritos,
                      modelo=modelo, com_fotos=False)

    wb = Workbook()
    ws = wb.active
    ws.title = "Diário"
    for c in range(1, COLUNAS + 1):
        ws.column_dimensions[get_column_letter(c)].width = LARGURA_COLUNA

    # A PÁGINA JÁ CONFIGURADA: quem receber o arquivo aperta imprimir e sai o
    # mesmo documento do PDF. Sem isto o Excel parte a folha ao meio na
    # primeira impressão, e o documento vira dois pedaços.
    ws.page_setup.orientation = "portrait"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_margins.left = ws.page_margins.right = 0.4
    ws.page_margins.top = ws.page_margins.bottom = 0.4
    ws.print_options.horizontalCentered = True

    corpo = CORPOS.get(r["modelo"], _corpo_completo)
    f = Folha(ws)
    for i, p in enumerate(r["paginas"]):
        if i:
            # ⚑ A QUEBRA ANTES DO DIA SEGUINTE é o que faz "um dia por
            # página" valer na impressão — a mesma promessa do PDF.
            ws.row_breaks.append(Break(id=f.linha - 1))
        _cabecalho_do_dia(f, r, p, r["modelo"])
        f.pular(1, altura=4)
        corpo(f, r, p)
        if p.get("correcoes"):
            f.titulo_de_bloco("CORRIGIDO APÓS O FECHAMENTO")
            f.quadro_de_texto("; ".join(
                f"{c['campo']} ({c['quando']}) — {c['motivo']}"
                for c in p["correcoes"]), linhas=2)
        _assinaturas(f, r)
        f.rodape(
            f"{r['obra'].get('codigo') or ''} · dia de obra "
            f"{(p.get('prazo') or {}).get('decorridos') or '—'} · {_br(p['data'])}",
            f"Emitido pelo ERP BWS em {_br(r['gerado_em'])}"
            + (f" por {quem}" if quem else ""),
            rascunho=p.get("situacao") != "FECHADO")
        f.pular(1, altura=10)

    if not r["paginas"]:
        f.marca("DIÁRIO DE OBRA", r["obra"].get("rotulo") or "", "", "")
        f.quadro_de_texto("", linhas=2,
                          vazio="Nenhum diário escrito neste período.")

    import io as _io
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
