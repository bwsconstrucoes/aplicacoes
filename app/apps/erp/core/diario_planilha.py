# -*- coding: utf-8 -*-
"""O DIÁRIO DE OBRA EM PLANILHA (04/12/2026).

⚑ O PEDIDO, com as palavras do dono: *"preciso que os diários tb possam ser
baixados em Excel."*

⚑ POR QUE NÃO É UMA SEGUNDA PORTA, e isso é regra da casa: não nasceu botão
novo. O botão de imprimir virou **"Imprimir / baixar"**, e o formato é um
campo dentro do mesmo diálogo que já perguntava o período. Quem quer o papel
escolhe PDF; quem quer a planilha escolhe Excel. A pessoa não escolhe caminho
antes de saber a diferença — escolhe o que vai fazer com o arquivo.

⚑ O QUE A PLANILHA É, e o que ela NÃO é: ela é **uma linha por dia**, para
filtrar, somar e ordenar. Ela NÃO substitui a folha: o RDO que a fiscalização
assina é o PDF, no modelo que o contrato da obra exige, e nada disso muda.
Planilha é para a conta ("quantos dias de chuva no trimestre?", "quantos dias
a retroescavadeira ficou na obra?"); folha é para o documento.

⚑ O TEXTO INTEIRO VAI NA CÉLULA, sem cortar. Relato de dez linhas entra
inteiro numa célula só — quem abre no Excel aumenta a linha se quiser. Cortar
o relato faria a planilha mentir, e mentira em documento de obra vira pleito
perdido.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Optional

from sqlalchemy.orm import Session

# As colunas, na ordem em que a pessoa lê o diário — a mesma do papel.
#
# `tipo` "inteiro" faz o valor virar NÚMERO de verdade na planilha, que é o
# que permite somar, ordenar e fazer tabela dinâmica. Sem isso o Excel recebe
# texto que parece número, que é a reclamação nº 1 de quem recebe planilha de
# sistema.
#
# ⚠️ A DATA VAI COMO TEXTO em dd/mm/aaaa, e é escolha: o exportador do ERP não
# tem tipo "data", e inventar um aqui faria esta tela divergir de todas as
# outras. As linhas já saem em ordem de data, então o custo é só ORDENAR pela
# coluna dentro do Excel — que ordenaria alfabeticamente. Se isso incomodar, o
# conserto é no exportador, para todas as telas de uma vez.
COLUNAS: list[dict[str, Any]] = [
    {"rotulo": "Data", "tipo": "texto"},
    {"rotulo": "Dia da semana", "tipo": "texto"},
    {"rotulo": "Situação", "tipo": "texto"},
    {"rotulo": "Tempo — manhã", "tipo": "texto"},
    {"rotulo": "Tempo — tarde", "tipo": "texto"},
    {"rotulo": "Horário de trabalho", "tipo": "texto"},
    {"rotulo": "Relato diário", "tipo": "texto"},
    {"rotulo": "Histórico dos serviços", "tipo": "texto"},
    {"rotulo": "Ocorrências", "tipo": "texto"},
    {"rotulo": "Equipamentos em obra", "tipo": "texto"},
    {"rotulo": "Material recebido", "tipo": "texto"},
    {"rotulo": "Efetivo — total", "tipo": "inteiro"},
    {"rotulo": "Efetivo — por função", "tipo": "texto"},
    {"rotulo": "A fiscalização esteve", "tipo": "texto"},
    {"rotulo": "Observações da fiscalização", "tipo": "texto"},
    {"rotulo": "Fotos", "tipo": "inteiro"},
    {"rotulo": "Prazo — dia da obra", "tipo": "inteiro"},
]


def _data_br(iso: Any) -> str:
    """'2026-12-01' vira '01/12/2026'."""
    partes = str(iso).split("-")
    return "/".join(reversed(partes)) if len(partes) == 3 else str(iso)


def _lista(itens: list[str]) -> str:
    """Vários valores numa célula só, um por linha — legível no Excel."""
    return "\n".join(x for x in itens if x)


def _equipamentos(p: dict[str, Any]) -> str:
    lista = p.get("equipamentos_lista") or []
    if lista:
        return _lista([
            f"{q['quantidade']:02d} — {q['descricao']}"
            + (f" ({q['observacao']})" if q.get("observacao") else "")
            for q in lista])
    # O texto escrito à mão nos diários antigos, antes de a lista existir.
    return (p.get("equipamentos") or "").strip()


def _material(p: dict[str, Any]) -> str:
    return _lista([
        f"{m['quantidade']} {m.get('unidade') or ''} — {m['item']}".strip()
        + (f" ({m['fornecedor']})" if m.get("fornecedor") else "")
        for m in (p.get("material") or [])])


def _efetivo_por_funcao(p: dict[str, Any]) -> str:
    e = p.get("efetivo") or {}
    return _lista([f"{l['quantidade']:02d} — {l['funcao']}"
                   + ("" if l.get("tipo") == "próprio" else f" ({l.get('tipo')})")
                   for l in (e.get("linhas") or [])])


def _situacao(p: dict[str, Any]) -> str:
    """Em português, e dizendo o que importa para quem lê a coluna."""
    if p.get("sem_expediente"):
        return "Sem expediente"
    if not p.get("existe", True) and not (p.get("relato") or "").strip():
        # Dia que entrou no relatório só porque pediram "todos".
        return "Sem diário escrito"
    return "Fechado" if p.get("situacao") == "FECHADO" else "Aberto"


def linhas_do_periodo(s: Session, obra_id: int, de: date, ate: date, *,
                      so_escritos: bool = True) -> tuple[dict[str, Any],
                                                         list[list[Any]]]:
    """O cabeçalho da obra e uma linha por dia.

    Reusa `diario.relatorio` — a MESMA regra que monta o papel. Duas versões
    do que é "o efetivo do dia" divergiriam no primeiro ajuste, e aí a
    planilha e a folha assinada diriam números diferentes sobre o mesmo dia.
    """
    from app.apps.erp.core import diario as svc
    from app.apps.erp.core import diario_fotos as svc_fotos

    r = svc.relatorio(s, obra_id, de, ate, so_escritos=so_escritos,
                      com_fotos=False)
    # A página guarda a data como TEXTO ("2026-12-01"); a contagem vem com
    # data de verdade. Casar os dois aqui, e não lá, evita mexer no que o
    # papel já usa.
    fotos = {str(k): v
             for k, v in svc_fotos.quantas_por_dia(s, obra_id, de, ate).items()}

    linhas: list[list[Any]] = []
    for p in r["paginas"]:
        dia = p["data"]
        e = p.get("efetivo") or {}
        linhas.append([
            _data_br(dia),
            p.get("dia_da_semana") or "",
            _situacao(p),
            p.get("tempo_manha") or "",
            p.get("tempo_tarde") or "",
            p.get("horario_trabalho") or "",
            p.get("relato") or "",
            p.get("historico") or "",
            p.get("ocorrencias") or "",
            _equipamentos(p),
            _material(p),
            e.get("total") or 0,
            _efetivo_por_funcao(p),
            ("Sim" + (f" — {p['fiscalizacao_quem']}"
                      if p.get("fiscalizacao_quem") else "")
             if p.get("fiscalizacao_esteve") else "Não"),
            p.get("obs_fiscalizacao") or "",
            fotos.get(dia, 0),
            (p.get("prazo") or {}).get("decorridos") or 0,
        ])
    return r, linhas


def planilha(s: Session, obra_id: int, de: date, ate: date, *,
             so_escritos: bool = True, quem: str = "") -> tuple[bytes, str]:
    """O arquivo .xlsx e o nome dele.

    O formatador é o mesmo de toda exportação do ERP
    (`core/comum/exportar.para_excel`): cabeçalho com a origem, primeira linha
    congelada e os filtros impressos. Relatório sem procedência é número sem
    origem, e três meses depois ninguém sabe de onde veio.
    """
    from app.apps.erp.core.comum import exportar

    r, linhas = linhas_do_periodo(s, obra_id, de, ate,
                                  so_escritos=so_escritos)
    obra = r["obra"]
    rotulo = obra.get("rotulo") or obra.get("codigo") or f"obra {obra_id}"
    subtitulo = rotulo + (f" · Contrato {obra['contrato']}"
                          if obra.get("contrato") else "")
    filtros = [
        f"Período: {de:%d/%m/%Y} a {ate:%d/%m/%Y}",
        ("Dias sem diário escrito: fora da planilha" if so_escritos
         else "Dias sem diário escrito: incluídos, em branco"),
        f"Dias na planilha: {len(linhas)}",
    ]
    conteudo = exportar.para_excel(
        "Diário de obra", COLUNAS, linhas, subtitulo=subtitulo,
        filtros=filtros, quem=quem, aba="Diário")
    nome = (f"diario_{_seguro(obra.get('codigo') or obra_id)}"
            f"_{de:%Y-%m-%d}_a_{ate:%Y-%m-%d}.xlsx")
    return conteudo, nome


def _seguro(texto: Any) -> str:
    """Nome de arquivo sem acento, espaço nem barra — o navegador agradece."""
    import re
    import unicodedata
    sem_acento = unicodedata.normalize("NFKD", str(texto))
    sem_acento = sem_acento.encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^A-Za-z0-9_-]+", "-", sem_acento).strip("-") or "obra"
