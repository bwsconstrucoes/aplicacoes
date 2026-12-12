# -*- coding: utf-8 -*-
"""O RDO DA PREFEITURA DE FORTALEZA — o formulário DELES, preenchido.

⚑ O PEDIDO, com as palavras do dono (04/12/2026), sobre as duas obras que a
Prefeitura de Fortaleza fiscaliza:

    *"A fiscalização, esse modelo que eu mandei em Excel, ele é específico de
    2 obras. E o pessoal lá já deixou bem claro que a gente precisa fazer
    igual ao modelo deles. (…) quando eu falo igual, é em tudo. É em cores, é
    em bordas, é em alinhamento, altura das informações, tudo tem que ser
    idêntico, não é parecido não, é idêntico."*

⚑ **POR ISSO AQUI NÃO SE DESENHA NADA.** Este módulo abre o formulário em
branco deles (`modelos/diario_pmf.xlsx`) e **escreve dentro**. Bordas, fontes,
alturas, larguras, margens e o brasão vêm do arquivo — não do código. Eu já
tentei redesenhar duas vezes neste mesmo dia e as duas saíram "parecidas",
que é justamente o que ele recusou.

⚑ **A REGRA QUE ISSO VIRA, e vale para qualquer formulário de terceiro:**
formulário se PREENCHE. Redesenhar garante divergir — na primeira vez porque
a gente erra um traço, e depois porque o deles muda e o nosso não.

⚑ **COMO O BLOCO SE REPETE:** o formulário tem **60 linhas por dia** (as
linhas 2 a 61 do arquivo deles), e a linha 1 é o brasão. Cada dia novo é uma
cópia dessas 60 linhas — com estilo, altura e células mescladas — deslocada
60 linhas para baixo, com quebra de página no fim. É a mesma promessa do PDF:
um dia por página, pronto para imprimir sem ninguém mexer em configuração.
"""
from __future__ import annotations

import os
from datetime import date
from typing import Any, Optional

from sqlalchemy.orm import Session

MODELO = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                      "modelos", "diario_pmf.xlsx")

ABA = "Relatório"
PRIMEIRA = 2            # a primeira linha do bloco (a 1 é o brasão)
ULTIMA = 61             # a última linha do bloco
ALTURA_BLOCO = ULTIMA - PRIMEIRA + 1      # 60 linhas por dia
COL_PRIMEIRA, COL_ULTIMA = 3, 9           # C..I: o que o formulário imprime

DIAS_DA_SEMANA = ("Segunda-feira", "Terça-feira", "Quarta-feira",
                  "Quinta-feira", "Sexta-feira", "Sábado", "Domingo")


def _br(iso: Any) -> str:
    partes = str(iso or "").split("-")
    return "/".join(reversed(partes)) if len(partes) == 3 else ""


def _copiar_bloco(ws, destino_base: int) -> None:
    """Repete as 60 linhas do formulário, com estilo, altura e mesclagens.

    ⚠️ `copy` do estilo é obrigatório: atribuir o objeto de estilo direto faz
    as duas linhas compartilharem a MESMA formatação, e mexer numa mexeria na
    outra. Isso não aparece agora — aparece no dia em que alguém formatar uma
    célula sozinha.
    """
    from copy import copy

    deslocamento = destino_base - PRIMEIRA
    for r in range(PRIMEIRA, ULTIMA + 1):
        alvo = r + deslocamento
        altura = ws.row_dimensions[r].height
        if altura:
            ws.row_dimensions[alvo].height = altura
        for c in range(1, 15):
            origem = ws.cell(row=r, column=c)
            novo = ws.cell(row=alvo, column=c)
            novo.value = origem.value
            if origem.has_style:
                novo._style = copy(origem._style)
    for m in [str(x) for x in ws.merged_cells.ranges
              if PRIMEIRA <= x.min_row <= ULTIMA]:
        de_, ate_ = m.split(":")
        col_de = "".join(ch for ch in de_ if ch.isalpha())
        lin_de = int("".join(ch for ch in de_ if ch.isdigit()))
        col_ate = "".join(ch for ch in ate_ if ch.isalpha())
        lin_ate = int("".join(ch for ch in ate_ if ch.isdigit()))
        ws.merge_cells(f"{col_de}{lin_de + deslocamento}:"
                       f"{col_ate}{lin_ate + deslocamento}")


def _meses_de_prazo(obra: dict[str, Any]) -> str:
    """O prazo em MESES, como o formulário deles pede.

    Eles calculam com `DATEDIF(assinatura da OS, fim do prazo, "m")`. Aqui a
    conta é a mesma, com as datas que o cadastro da obra tem.
    """
    inicio = obra.get("data_ordem_servico") or obra.get("data_inicio")
    fim = obra.get("data_termino")
    if not (inicio and fim):
        return ""
    try:
        a = date.fromisoformat(str(inicio))
        b = date.fromisoformat(str(fim))
    except ValueError:
        return ""
    meses = (b.year - a.year) * 12 + (b.month - a.month)
    return str(max(0, meses))


def _anotacoes_da_contratada(p: dict[str, Any]) -> str:
    """O corpo do quadro grande, na ordem em que eles escrevem à mão.

    No arquivo deles este quadro traz o relato e, embaixo, a equipe. Aqui
    entram também histórico, equipamentos, ocorrências e material — nada do
    que a obra preencheu se perde por causa do formato.
    """
    if p.get("sem_expediente"):
        return "NÃO HOUVE EXPEDIENTE NESTE DIA."
    partes = [(p.get("relato") or "").strip()]
    if p.get("historico"):
        partes.append(f"\nHISTÓRICO DOS SERVIÇOS\n{p['historico']}")
    equip = p.get("equipamentos_lista") or []
    if equip:
        partes.append("\nEQUIPAMENTOS EM OBRA\n" + " · ".join(
            f"{q['quantidade']} {q['descricao']}"
            + (f" ({q['observacao']})" if q.get("observacao") else "")
            for q in equip))
    elif p.get("equipamentos"):
        partes.append(f"\nEQUIPAMENTOS EM OBRA\n{p['equipamentos']}")
    ocorrencias = (p.get("ocorrencias") or "").strip()
    if p.get("fiscalizacao_esteve"):
        visita = "A fiscalização esteve na obra." + (
            f" {p['fiscalizacao_quem']}" if p.get("fiscalizacao_quem") else "")
        ocorrencias = visita + ("\n" + ocorrencias if ocorrencias else "")
    if ocorrencias:
        partes.append(f"\nOCORRÊNCIAS\n{ocorrencias}")
    if p.get("material"):
        partes.append("\nMATERIAL RECEBIDO\n" + "; ".join(
            f"{m['quantidade']} {m.get('unidade') or ''} {m['item']}".strip()
            for m in p["material"]))
    return "\n".join(x for x in partes if x)


def _equipe(p: dict[str, Any]) -> tuple[str, list[str], list[str]]:
    """A frase da equipe e a lista em DUAS colunas, como no formulário deles.

    No arquivo: "EQUIPE TÉCNICA/PRODUÇÃO ( Equipe composta por 7 colaboradores
    efetivos relacionados abaixo)" e, embaixo, "2 - PEDREIRO".
    """
    e = p.get("efetivo") or {}
    linhas = [f"{l['quantidade']} - {str(l['funcao']).upper()}"
              for l in (e.get("linhas") or [])]
    total = e.get("total") or 0
    frase = (f"EQUIPE TÉCNICA/PRODUÇÃO ( Equipe composta por {total} "
             f"colaboradores efetivos relacionados abaixo)" if linhas else
             "EQUIPE TÉCNICA/PRODUÇÃO")
    metade = (len(linhas) + 1) // 2
    return frase, linhas[:metade], linhas[metade:]


def _preencher(ws, base: int, r: dict[str, Any], p: dict[str, Any],
               quem: str) -> None:
    """Escreve um dia no bloco que começa na linha `base`."""
    o = r["obra"]
    d = base - PRIMEIRA

    def por(coord_linha: int, coluna: str, valor: Any,
            quebrar: bool = False) -> None:
        cel = ws[f"{coluna}{coord_linha + d}"]
        cel.value = valor
        # ⚠️ QUEBRA DE LINHA SÓ APARECE COM `wrap_text` LIGADO. No arquivo
        # deles as duas colunas da equipe vêm de fórmula e a célula está sem
        # quebra — aqui a lista saía tudo numa linha só ("6 - PEDREIRO9 -
        # SERVENTE"). Visto na folha convertida, não no código.
        if quebrar and isinstance(valor, str) and "\n" in valor:
            from copy import copy
            al = copy(cel.alignment)
            al.wrap_text = True
            cel.alignment = al

    data = str(p["data"])
    try:
        semana = DIAS_DA_SEMANA[date.fromisoformat(data).weekday()]
    except ValueError:
        semana = p.get("dia_da_semana") or ""
    por(2, "F", f"DATA DA VISITA: {_br(data)}, {semana}")
    por(3, "C", f"OBRA: {(o.get('nome') or o.get('rotulo') or '').upper()}")
    por(3, "H", f"CONTRATO Nº: {o.get('contrato') or ''}")
    por(4, "C", f"ENDEREÇO: {o.get('endereco') or ''}")
    por(4, "H", f"ORDEM SERVIÇO Nº: {o.get('ordem_servico') or ''}")
    por(5, "C", f"EMPRESA: {o.get('empresa_razao') or o.get('empresa') or ''}")
    meses = _meses_de_prazo(o)
    por(6, "C", f"PRAZO DA OBRA: {meses} MESES" if meses else "PRAZO DA OBRA:")
    decorridos = (p.get("prazo") or {}).get("decorridos")
    por(6, "G", f"PRAZO DECORRIDO: {decorridos}" if decorridos
        else "PRAZO DECORRIDO:")
    por(7, "C", f"TEMPO MANHÃ: {p.get('tempo_manha') or '—'}"
                f"          TEMPO TARDE: {p.get('tempo_tarde') or '—'}")
    por(7, "G", f"UNIDADE PMF: {o.get('contratante_unidade') or ''}")

    por(8, "D", _anotacoes_da_contratada(p), quebrar=True)
    frase, esquerda, direita = _equipe(p)
    por(27, "D", frase)
    por(28, "D", "\n".join(esquerda), quebrar=True)
    por(28, "G", "\n".join(direita), quebrar=True)

    # ⚠️ "ANOTAÇÕES DA SUPERVISÃO / PROP." fica VAZIO de propósito: é quadro
    # da supervisão do órgão, não da obra. Escrever qualquer coisa nossa ali
    # seria assinar no lugar de outro.
    obs = (p.get("obs_fiscalizacao") or "").strip()
    if obs and p.get("obs_fiscalizacao_por"):
        obs += f"\n\nregistrado por {p['obs_fiscalizacao_por']}"
    por(45, "D", obs, quebrar=True)
    # No formulário deles a linha de baixo das assinaturas traz os nomes:
    # F54 é a FISCALIZAÇÃO, H54 é a CONTRATADA. O nome de quem fiscaliza vem
    # do cadastro da obra, campo "Fiscal do contrato" (07/12/2026).
    por(54, "F", o.get("fiscal_do_contrato") or "")
    por(54, "H", o.get("responsavel_tecnico") or "")


def planilha(s: Session, obra_id: int, de: date, ate: date, *,
             so_escritos: bool = True, quem: str = "",
             modelo: Optional[str] = None) -> tuple[bytes, str]:
    """O RDO do período no formulário da Prefeitura, um dia por página."""
    import io as _io

    from openpyxl import load_workbook
    from openpyxl.worksheet.pagebreak import Break

    from app.apps.erp.core import diario as svc
    from app.apps.erp.core.diario_planilha import _seguro

    r = svc.relatorio(s, obra_id, de, ate, so_escritos=so_escritos,
                      com_fotos=False)
    wb = load_workbook(MODELO)
    ws = wb[ABA]

    for i, p in enumerate(r["paginas"]):
        base = PRIMEIRA + i * ALTURA_BLOCO
        if i:
            _copiar_bloco(ws, base)
        _preencher(ws, base, r, p, quem)
        ws.row_breaks.append(Break(id=base + ALTURA_BLOCO - 1))

    if not r["paginas"]:
        ws["C3"] = "Nenhum diário escrito neste período."

    # ⚑ A FOLHA JÁ SAI CONFIGURADA. Ele: *"quando a gente for imprimir, isso
    # aí já tem que estar configurado para impressão, página a página, para a
    # gente não ter depois que abrir o arquivo Excel e ir ajustar."*
    # A margem, o papel e a orientação vêm do arquivo deles; o que se
    # acrescenta é a quebra por dia (acima) e o encaixe na largura, que
    # protege contra a folha sair partida em outro computador.
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_area = f"C1:I{PRIMEIRA + max(1, len(r['paginas'])) * ALTURA_BLOCO}"
    ws.sheet_view.showGridLines = False

    buf = _io.BytesIO()
    wb.save(buf)
    nome = (f"diario_{_seguro(r['obra'].get('codigo') or obra_id)}"
            f"_{de:%Y-%m-%d}_a_{ate:%Y-%m-%d}.xlsx")
    return buf.getvalue(), nome
