"""A lista fixa de pendências da Sincronia OMIE / Pipefy.

⚑ 21/12/2026 — o dono: "esses avisos tinham que ficar todos registrados em
algum canto pra eu saber que precisam ser tratados, né? Inclusive dos anexos
que não deram certo."

Cada rodada escrevia os avisos só no resumo dela — e a rodada do relógio (6h40)
nem isso. Aqui cada problema vira UMA linha, pela chave, e fica até sumir:

* ``PENDENCIA`` — o título ou movimento que não entrou (tradução que falta,
  conta não ligada, sem centro de custo). Fecha SOZINHA quando uma rodada
  completa da mesma conta não acusa mais.
* ``AVISO`` — o resto que a rodada disse. Da rodada de uma conta, fecha sozinho
  do mesmo jeito; do complemento pelo Pipefy (que lê cards diferentes a cada
  vez), só à mão.
* ``ARQUIVO`` — o anexo ou comprovante que não veio. Fecha sozinho quando o
  MESMO arquivo, no mesmo título, vier numa rodada seguinte.

O que alguém marcou "resolvido" à mão não volta, mesmo que o aviso se repita:
foi olhado. A pendência de verdade (PENDENCIA) não aceita "resolvido" à mão —
ela só some quando a causa some.

Sem a migração 157 tudo aqui vira nada: a sincronia roda igual.
"""
from __future__ import annotations

import hashlib
import logging
from typing import Any, Iterable, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

TIPOS = ("PENDENCIA", "ARQUIVO", "AVISO")


def disponivel(s: Session) -> bool:
    return bool(s.execute(text("SELECT to_regclass('sincronia_pendencias')")).scalar())


def _hash(texto: str) -> str:
    return hashlib.md5(texto.encode("utf-8")).hexdigest()[:16]


def anotar(s: Session, *, tipo: str, chave: str, o_que: str, conta_id: Optional[int] = None,
           titulo_id: Optional[int] = None, sp: Optional[str] = None) -> None:
    """Grava ou renova a pendência. Reabre a que tinha fechado SOZINHA (o
    problema voltou); a que foi resolvida À MÃO continua fechada."""
    s.execute(text("""
        INSERT INTO sincronia_pendencias (tipo, chave, conta_id, titulo_id, sp, o_que)
        VALUES (:t, :c, :conta, :tit, :sp, :o)
        ON CONFLICT (chave) DO UPDATE SET
            ultima_vez = now(), vezes = sincronia_pendencias.vezes + 1, o_que = EXCLUDED.o_que,
            titulo_id = COALESCE(EXCLUDED.titulo_id, sincronia_pendencias.titulo_id),
            resolvida_em = CASE WHEN sincronia_pendencias.resolvida_como = 'A_MAO'
                                THEN sincronia_pendencias.resolvida_em END,
            resolvida_como = CASE WHEN sincronia_pendencias.resolvida_como = 'A_MAO'
                                  THEN 'A_MAO' END"""),
        {"t": tipo, "c": chave[:500], "conta": conta_id, "tit": titulo_id,
         "sp": (sp or None) and str(sp)[:200], "o": o_que[:1000]})


def _fechar_sozinha(s: Session, chaves: Iterable[str]) -> None:
    lista = list(chaves)
    if lista:
        s.execute(text("""UPDATE sincronia_pendencias SET resolvida_em = now(), resolvida_como = 'SOZINHA'
                           WHERE chave = ANY(:c) AND resolvida_em IS NULL"""), {"c": lista})


def registrar_rodada(s: Session, conta_id: int, r: dict[str, Any]) -> None:
    """Fim de uma rodada COMPLETA (não ensaio) de uma conta: grava o que ela
    acusou e fecha o que ela não acusou mais."""
    if not disponivel(s):
        return
    vistas: list[str] = []
    for p in r.get("pendentes") or []:
        chave = f"P|{conta_id}|{p.get('chave') or _hash(str(p.get('sp')) + str(p.get('falta')))}"
        vistas.append(chave)
        o_que = str(p.get("falta") or "")
        if p.get("detalhe"):
            o_que += f" — no OMIE: {p['detalhe']}"
        anotar(s, tipo="PENDENCIA", chave=chave, conta_id=conta_id, sp=p.get("sp"), o_que=o_que)
    de_arquivo = set(r.get("_avisos_arquivo") or [])
    for a in r.get("avisos") or []:
        if a in de_arquivo:
            continue
        chave = f"V|{conta_id}|{_hash(a)}"
        vistas.append(chave)
        anotar(s, tipo="AVISO", chave=chave, conta_id=conta_id, sp=a.split(":", 1)[0][:60]
               if ":" in a[:60] else None, o_que=a)
    s.execute(text("""UPDATE sincronia_pendencias SET resolvida_em = now(), resolvida_como = 'SOZINHA'
                       WHERE conta_id = :c AND tipo IN ('PENDENCIA', 'AVISO')
                         AND resolvida_em IS NULL AND NOT (chave = ANY(:v))"""),
              {"c": conta_id, "v": vistas})


def registrar_avisos_soltos(s: Session, avisos: Iterable[str], origem: str = "Pipefy") -> None:
    """Avisos sem conta (o complemento pelo Pipefy): ficam até alguém marcar."""
    if not disponivel(s):
        return
    for a in avisos:
        anotar(s, tipo="AVISO", chave=f"V|{origem}|{_hash(a)}", sp=a.split(":", 1)[0][:60]
               if ":" in a[:60] else None, o_que=f"{origem}: {a}")


def registrar_arquivos(s: Session, *, titulo_id: int, sp: Optional[str],
                       itens: list[tuple[str, str, str]], trazidos: list[dict[str, Any]],
                       conta_id: Optional[int] = None) -> None:
    """Cada arquivo que falhou vira pendência; o que veio fecha a dele (se já
    tinha falhado antes). `itens` e `trazidos` andam juntos, um a um
    (`pipefy_cards.guardar_anexos`)."""
    if not disponivel(s):
        return
    from app.apps.erp.core.titulos.complemento_pipefy import chave_do_arquivo
    ok: list[str] = []
    for (campo, _cat, url), tr in zip(itens, trazidos):
        chave = f"A|{titulo_id}|{chave_do_arquivo(url)}"[:500]
        if tr.get("erro"):
            anotar(s, tipo="ARQUIVO", chave=chave, conta_id=conta_id, titulo_id=titulo_id, sp=sp,
                   o_que=f"{tr.get('arquivo') or campo} não veio — {tr['erro']}")
        else:
            ok.append(chave)
    _fechar_sozinha(s, ok)


def com_seguranca(func, *args, **kwargs) -> None:
    """A lista é um registro: se falhar, a rodada não pode cair por isso."""
    s = args[0]
    try:
        with s.begin_nested():
            func(*args, **kwargs)
    except Exception as e:  # noqa: BLE001
        logger.warning("Pendências da sincronia: não gravei (%s)", e)


def acoes(chave: str, o_que: str) -> list[dict[str, Any]]:
    """O que se pode fazer NA PRÓPRIA LISTA para a pendência sair (22/12/2026 —
    o dono: "tem como preparar essa tela pra lançar a partir dela? (…)
    complementar o que falta pra lançar o registro e lançar ele a partir daí").
    Cada ação é a mesma que a tela já tinha em outro quadro ("Sem centro de
    custo", "A tradução"): aqui só fica ao lado do problema."""
    import re
    partes = (chave or "").split("|", 2)
    if partes[0] != "P" or len(partes) < 3:
        return []
    alvo = partes[2]
    if re.fullmatch(r"T\d+", alvo):
        alvo = alvo[1:]                       # o título: a chave é o código do OMIE
    causa = (o_que or "").split(" — no OMIE:", 1)[0]
    saida: list[dict[str, Any]] = []
    if "sem centro de custo" in causa:
        saida.append({"tipo": "CENTRO", "chave": alvo})
    for cod in re.findall(r"categoria ([^\s;]+)", causa):
        if cod != "(vazia)":
            saida.append({"tipo": "CATEGORIA", "codigo": cod})
    for grupo in re.findall(r"departamento ([^;]+)", causa):
        for cod in grupo.split(","):
            if cod.strip():
                saida.append({"tipo": "DEPARTAMENTO", "codigo": cod.strip()})
    return saida


def listar(s: Session, *, abertas: bool = True, limite: int = 500) -> dict[str, Any]:
    if not disponivel(s):
        return {"disponivel": False, "itens": [], "contagem": {}}
    linhas = s.execute(text(f"""
        SELECT p.id, p.tipo, p.conta_id, p.titulo_id, p.sp, p.o_que, p.primeira_vez, p.ultima_vez,
               p.vezes, p.resolvida_em, p.resolvida_como, u.nome AS resolvida_por,
               t.numero_sp, t.descricao AS titulo_descricao, cb.descricao AS conta
          FROM sincronia_pendencias p
          LEFT JOIN titulos t ON t.id = p.titulo_id
          LEFT JOIN sincronia_omie_contas c ON c.id = p.conta_id
          LEFT JOIN contas_bancarias cb ON cb.id = c.conta_bancaria_id
          LEFT JOIN usuarios u ON u.id = p.resolvida_por
         WHERE {"p.resolvida_em IS NULL" if abertas else "p.resolvida_em IS NOT NULL"}
         ORDER BY {"p.ultima_vez" if abertas else "p.resolvida_em"} DESC, p.id DESC
         LIMIT :n"""), {"n": limite}).mappings().all()
    contagem = {k: v for k, v in s.execute(text(
        "SELECT tipo, count(*) FROM sincronia_pendencias WHERE resolvida_em IS NULL GROUP BY tipo")).all()}
    chaves = dict(s.execute(text("SELECT id, chave FROM sincronia_pendencias WHERE id = ANY(:i)"),
                            {"i": [l["id"] for l in linhas]}).all()) if linhas else {}
    return {"disponivel": True, "contagem": contagem,
            "itens": [{**dict(l), **{k: l[k].isoformat() if l[k] else None
                                     for k in ("primeira_vez", "ultima_vez", "resolvida_em")},
                       "acoes": acoes(chaves.get(l["id"], ""), l["o_que"]) if abertas else []}
                      for l in linhas]}


def resolver(s: Session, pendencia_id: int, usuario_id: Optional[int]) -> None:
    from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado, ErroValidacao
    l = s.execute(text("SELECT tipo, resolvida_em FROM sincronia_pendencias WHERE id = :i"),
                  {"i": pendencia_id}).first()
    if not l:
        raise ErroNaoEncontrado("Pendência não encontrada.")
    if l[0] == "PENDENCIA":
        raise ErroValidacao("Esta sai sozinha quando a causa for resolvida (a tradução, a conta, "
                            "o centro de custo) — a próxima rodada confere.")
    s.execute(text("""UPDATE sincronia_pendencias SET resolvida_em = now(), resolvida_como = 'A_MAO',
                             resolvida_por = :u WHERE id = :i AND resolvida_em IS NULL"""),
              {"i": pendencia_id, "u": usuario_id})
