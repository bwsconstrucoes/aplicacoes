"""Juntar cargos repetidos — "SERVENTE", "SERVENTE DE OBRA", "SERVENTE DE OBRAS".

⚑ 10/12/2026 — ele: *"tem servente, servente de obra e servente de obras. Era
para ter só um. Não sei porquê. (…) se tiver alguma ferramenta que ajeite
isso, pode criar."*

POR QUE REPETIU: os caminhos que criam cargo comparavam o nome de jeitos
diferentes — a importação ignora acento, o cadastro rápido (`/erp/api/funcoes`)
e a junção de função com cargo (migração 105) não ignoravam; e nenhum deles
sabe que "obra" e "obras" são a mesma coisa.

O QUE A FERRAMENTA FAZ: o DP (ou o ADMIN) escolhe o cargo que FICA e os que
SAEM. Tudo que apontava para os que saem passa a apontar para o que fica — o
cadastro das pessoas, o histórico de vínculos, as alterações de cargo, os
pisos por convenção e os pedidos do DP — e os que saem ficam INATIVOS, não
apagados. A trilha guarda quem foi movido, para dar para desfazer à mão.

As SUGESTÕES de grupo são só sugestões: a chave de parecença tira acento,
"de/da/do", o plural e as palavras "obra/obras/civil". Ela junta "MESTRE DE
OBRAS" com "MESTRE" se os dois existirem — e por isso quem decide é a pessoa.
"""
from __future__ import annotations

import re
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.cadastros.cargos import _sem_acento
from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento

_VAZIAS = {"DE", "DA", "DO", "DAS", "DOS", "E", "EM", "OBRA", "OBRAS", "CIVIL", "CIVIS"}


def chave_de_parecido(nome: Any) -> str:
    """PURA. "Servente de Obras" → "SERVENTE"; "Ajudante de Pedreiro" → "AJUDANTE PEDREIRO"."""
    t = re.sub(r"[^A-Z0-9 ]", " ", _sem_acento(nome).upper())
    palavras = []
    for p in t.split():
        if p in _VAZIAS:
            continue
        # plural simples: "AJUDANTES" → "AJUDANTE"; "ELETRICISTAS" → "ELETRICISTA"
        if len(p) > 4 and p.endswith("S") and not p.endswith("SS"):
            p = p[:-1]
        palavras.append(p)
    return " ".join(palavras)


def listar(s: Session) -> dict[str, Any]:
    """Os cargos ativos, com quantas pessoas usam cada um, e os grupos sugeridos."""
    linhas = s.execute(text("""
        SELECT g.id, g.nome, g.cbo,
               (SELECT count(*) FROM colaboradores c WHERE c.cargo_id = g.id) AS pessoas,
               (SELECT count(*) FROM colaboradores c WHERE c.cargo_id = g.id
                   AND COALESCE(c.situacao, 'ATIVO') <> 'DESLIGADO') AS ativos,
               (SELECT count(*) FROM cargo_convencao cc
                 WHERE cc.cargo_id = g.id AND cc.ativo) AS convencoes
          FROM cargos g WHERE g.ativo ORDER BY g.nome""")).mappings().all()
    cargos = [dict(l) for l in linhas]
    grupos: dict[str, list[dict]] = {}
    for c in cargos:
        grupos.setdefault(chave_de_parecido(c["nome"]), []).append(c)
    sugestoes = []
    for chave, lista in grupos.items():
        if len(lista) < 2 or not chave:
            continue
        # o que fica, sugerido: o mais usado (e, no empate, o nome mais curto)
        lista.sort(key=lambda c: (-int(c["pessoas"]), len(c["nome"]), c["id"]))
        sugestoes.append({"chave": chave, "fica_id": lista[0]["id"], "cargos": lista})
    sugestoes.sort(key=lambda g: g["chave"])
    return {"cargos": cargos, "sugestoes": sugestoes}


def juntar(s: Session, fica_id: int, sai_ids: list[int], usuario: Any) -> dict[str, Any]:
    """Junta `sai_ids` em `fica_id`. Não apaga nada: os que saem ficam inativos."""
    sai = sorted({int(x) for x in sai_ids or []} - {int(fica_id)})
    if not sai:
        raise ErroValidacao("Escolha pelo menos um cargo para juntar ao que fica.")
    nomes = dict(s.execute(text("SELECT id, nome FROM cargos WHERE id = ANY(:i)"),
                           {"i": [int(fica_id), *sai]}).all())
    if int(fica_id) not in nomes or any(x not in nomes for x in sai):
        raise ErroValidacao("Cargo não encontrado.")
    movidos = [r[0] for r in s.execute(text(
        "SELECT id FROM colaboradores WHERE cargo_id = ANY(:s) ORDER BY id"),
        {"s": sai}).all()]
    p = {"f": int(fica_id), "s": sai}
    s.execute(text("UPDATE colaboradores SET cargo_id = :f WHERE cargo_id = ANY(:s)"), p)
    s.execute(text("UPDATE colaborador_vinculos SET cargo_id = :f WHERE cargo_id = ANY(:s)"), p)
    s.execute(text("UPDATE colaborador_alteracoes SET cargo_de_id = :f WHERE cargo_de_id = ANY(:s)"), p)
    s.execute(text("UPDATE colaborador_alteracoes SET cargo_para_id = :f WHERE cargo_para_id = ANY(:s)"), p)

    # Os pisos por convenção: se o que fica NÃO tem aquela convenção, o
    # cruzamento passa para ele (com o histórico de pisos junto). Se já tem,
    # o do que fica vale, e o do que sai é desativado — dois pisos para o
    # mesmo cargo na mesma convenção é justamente a bagunça que se desfaz.
    s.execute(text("""
        UPDATE cargo_convencao cc SET cargo_id = :f
         WHERE cc.cargo_id = ANY(:s)
           AND NOT EXISTS (SELECT 1 FROM cargo_convencao x
                            WHERE x.cargo_id = :f AND x.convencao_id = cc.convencao_id)
           AND cc.id = (SELECT min(y.id) FROM cargo_convencao y
                         WHERE y.cargo_id = ANY(:s) AND y.convencao_id = cc.convencao_id)"""), p)
    duplicados = s.execute(text("""
        UPDATE cargo_convencao SET ativo = false
         WHERE cargo_id = ANY(:s) AND ativo RETURNING id"""), p).rowcount

    # Os pedidos do DP guardam o cargo dentro dos dados (JSON).
    for chave in ("cargo_id", "cargo_pleiteado_id", "cargo_deferido_id"):
        s.execute(text(f"""
            UPDATE dp_solicitacoes
               SET dados = jsonb_set(dados, '{{{chave}}}', to_jsonb(CAST(:f AS text)))
             WHERE dados ->> '{chave}' = ANY(:st)"""),
                  {"f": int(fica_id), "st": [str(x) for x in sai]})

    # O CBO e a diária que faltavam no que fica vêm do que sai.
    s.execute(text("""
        UPDATE cargos f
           SET cbo = COALESCE(f.cbo, (SELECT cbo FROM cargos WHERE id = ANY(:s)
                                       AND cbo IS NOT NULL ORDER BY id LIMIT 1)),
               valor_diaria = COALESCE(f.valor_diaria,
                   (SELECT valor_diaria FROM cargos WHERE id = ANY(:s)
                     AND valor_diaria IS NOT NULL ORDER BY id LIMIT 1)),
               atualizado_em = now()
         WHERE f.id = :f"""), p)
    s.execute(text("UPDATE cargos SET ativo = false, atualizado_em = now() "
                   "WHERE id = ANY(:s)"), p)
    registrar_evento(s, "cargo", int(fica_id), "CARGOS_JUNTADOS", {
        "fica": nomes[int(fica_id)],
        "saem": [{"id": x, "nome": nomes[x]} for x in sai],
        "pessoas_movidas": movidos,
        "pisos_desativados": duplicados,
    }, getattr(usuario, "id", None))
    s.flush()
    return {"fica": nomes[int(fica_id)], "saem": [nomes[x] for x in sai],
            "pessoas": len(movidos)}
