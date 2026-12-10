# -*- coding: utf-8 -*-
"""
MUDAR A ETAPA DE MUITAS PESSOAS DE UMA VEZ, PELO CPF (10/12/2026).

Pedido do dono: *"eu vou precisar desligar dezenas de colaboradores. Desligar,
que eu digo, é só mudar a fase. Só que sem processo, sem fazer o procedimento
correto de demissão. (…) um ambiente lá para que o administrador possa fazer
isso. Eu colar talvez o CPF das pessoas e designar a fase (…) e fazer essa
mudança em lote."*

COMO FUNCIONA: a pessoa cola os CPFs (um por linha, com ou sem pontuação, ou
separados por vírgula), escolhe a etapa e vê a PRÉVIA — quem foi achado, de que
etapa sai, o que não foi achado e o que não vai mudar. Só depois aplica. Cada
mudança passa por `pessoas.mover_etapa` (a situação acompanha a etapa:
Desligado tira do ponto) e fica no histórico com quem fez e o motivo.

O QUE ELA NÃO FAZ, de propósito:
  · não abre o processo de desligamento (sem aviso, sem pedido à
    contabilidade, sem data de saída) — é exatamente o pedido;
  · AFASTADO ENTROU em 10/12/2026, a pedido dele: *"algumas pessoas que estão
    afastadas, só que como são coisas do sistema antigo, eu preciso só colocar
    em afastado. Também em lote."* Vai SEM registro de afastamento (sem tipo e
    sem data) — por isso a volta dessas pessoas é arrastar no quadro, não
    "Registrar o retorno" (não há exame a conferir). Afastamento NOVO continua
    sendo pela ficha, com "Afastar";
  · não tira de AFASTADO quem tem afastamento em curso para uma etapa ativa —
    a volta é "Registrar o retorno", que confere o exame. Para Desligado ou
    Cancelado, pode.

⚑ CUSTO: uma consulta para achar todos os CPFs, e uma gravação por pessoa
mudada. Nada de internet.
"""
from __future__ import annotations

import re
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.db.models.cadastros import Usuario

TETO = 500
NAO_PODE_EM_LOTE: tuple[str, ...] = ()


def ler_cpfs(texto: str) -> tuple[list[str], list[str]]:
    """(CPFs de 11 dígitos, sem repetir e na ordem colada; pedaços que não são CPF).

    Aceita pontuação e CPF que perdeu os zeros da frente na planilha (9 ou 10
    dígitos viram 11 com zeros à esquerda)."""
    vistos: list[str] = []
    ruins: list[str] = []
    for pedaco in re.split(r"[\s,;]+", texto or ""):
        if not pedaco.strip():
            continue
        dig = re.sub(r"\D", "", pedaco)
        if 9 <= len(dig) <= 11 and re.fullmatch(r"[\d.\-/]+", pedaco.strip()):
            cpf = dig.zfill(11)
            if cpf not in vistos:
                vistos.append(cpf)
        else:
            ruins.append(pedaco.strip())
    return vistos, ruins


def previa(s: Session, texto: str, para: str) -> dict[str, Any]:
    from app.apps.erp.core.cadastros.pessoas import ETAPAS, ETAPA_ROTULOS
    para = (para or "").strip().upper()
    if para not in ETAPAS:
        raise ErroValidacao("Escolha a etapa para onde as pessoas vão.")
    if para in NAO_PODE_EM_LOTE:
        raise ErroValidacao(f"{ETAPA_ROTULOS.get(para, para)} não se faz em lote.")
    cpfs, ruins = ler_cpfs(texto)
    if not cpfs:
        raise ErroValidacao("Cole pelo menos um CPF.")
    if len(cpfs) > TETO:
        raise ErroValidacao(f"São {len(cpfs)} CPFs; o limite é {TETO} por vez. "
                            "Divida em partes.")
    linhas = s.execute(text("""
        SELECT c.id, c.nome, c.cpf, c.etapa, c.situacao,
               regexp_replace(c.cpf, '\\D', '', 'g') AS cpf_dig,
               COALESCE(o.codigo, '') AS obra
          FROM colaboradores c
          LEFT JOIN obras o ON o.id = c.obra_id
         WHERE lpad(regexp_replace(c.cpf, '\\D', '', 'g'), 11, '0') = ANY(:cpfs)"""),
        {"cpfs": cpfs}).mappings().all()
    por_cpf = {str(l["cpf_dig"]).zfill(11): l for l in linhas}
    com_afastamento = _com_afastamento_aberto(s, [l["id"] for l in linhas])
    vao, ja_estao, barrados = [], [], []
    for cpf in cpfs:
        l = por_cpf.get(cpf)
        if l is None:
            continue
        de = (l["etapa"] or "CONCLUIDO").upper()
        item = {"id": l["id"], "nome": l["nome"], "cpf": cpf, "obra": l["obra"],
                "de": de, "de_rotulo": ETAPA_ROTULOS.get(de, de)}
        if de == para:
            ja_estao.append(item)
        elif l["id"] in com_afastamento and para not in ("DESLIGADO", "CANCELADO"):
            barrados.append({**item, "porque": "afastamento em curso — registre o retorno na ficha"})
        else:
            vao.append(item)
    return {"para": para, "para_rotulo": ETAPA_ROTULOS.get(para, para),
            "vao": vao, "ja_estao": ja_estao, "barrados": barrados,
            "nao_achados": [c for c in cpfs if c not in por_cpf], "ruins": ruins,
            "lidos": len(cpfs)}


def aplicar(s: Session, usuario: Optional[Usuario], texto: str, para: str,
            motivo: str) -> dict[str, Any]:
    from app.apps.erp.core.cadastros.pessoas import mover_etapa
    motivo = (motivo or "").strip()
    if len(motivo) < 5:
        raise ErroValidacao("Diga o motivo da mudança (fica no histórico de cada pessoa).")
    p = previa(s, texto, para)
    quem = getattr(usuario, "nome", None) or "?"
    for item in p["vao"]:
        mover_etapa(s, item["id"], p["para"], usuario, sem_travas=True,
                    motivo=f"Mudança em lote por {quem}: {motivo}")
    return {**p, "mudados": len(p["vao"])}


def _com_afastamento_aberto(s: Session, ids: list[int]) -> set[int]:
    if not ids:
        return set()
    # uma consulta para o lote inteiro (a mesma regra de `afastamentos.aberto`)
    tem = s.execute(text("SELECT to_regclass('colaborador_afastamentos') IS NOT NULL")).scalar()
    if not tem:
        return set()
    return {int(i) for (i,) in s.execute(text(
        "SELECT DISTINCT colaborador_id FROM colaborador_afastamentos "
        "WHERE colaborador_id = ANY(:ids) AND data_retorno IS NULL"), {"ids": ids})}
