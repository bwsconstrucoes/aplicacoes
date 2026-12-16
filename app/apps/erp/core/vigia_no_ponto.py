"""O VIGIA JÁ ENTRA CONFIGURADO NO PONTO (16/12/2026).

Pergunta dele: *"quando uma pessoa é cadastrada como vigia, a escala dele já
entra automático ou não? (…) ele está entrando como produção?"* Estava: todo
funcionário novo nasce sem escala própria e é julgado pela escala padrão
(produção, semanal) — a noite de plantão virava hora extra e a folga do 12x36
virava falta até alguém lembrar de mexer no ponto.

A decisão dele: *"o DP, por obrigatoriedade, ele vai selecionar a escala, o
padrão de batidas e se tem ronda (…) já vai colocar como escala sugerida a
12x36, padrão de 2 batidas e noturno e ronda sim. Já fica pré-marcado dessa
forma (…) na hora que ele atender, já atende, já configurado."*

Então, ao ATENDER a admissão de alguém cujo cargo é vigia:
  · a escala (sugerida: a 12x36 da noite), a partir do início do trabalho;
  · o padrão de batidas (sugerido: vigia noturno, 2 batidas);
  · a ronda (sugerida: sim).
Tudo na MESMA transação do atendimento — usa a conexão da sessão do ERP, e
as funções do próprio ponto (`escalas.atribuir`, `gravar_config_colaborador`,
`rondas.definir_vigia`), não uma cópia delas.

⚑ O CICLO DO 12x36 NÃO SE PERGUNTA: o ponto descobre pelas batidas (quem
trabalha nos dias pares e quem nos ímpares) — `escalas.atribuir`.

⚑ CUSTO: uma consulta para as opções ao abrir o pedido; ao atender, as
escritas do ponto (três), só quando o cargo é vigia.
"""
from __future__ import annotations

import datetime as dt
import logging
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

JORNADA_SUGERIDA = "VIGIA_NOTURNO_2"
ROTULO_JORNADA = {
    "PADRAO_4": "4 batidas (entrada, intervalo, volta, saída)",
    "VIGIA_DIURNO_2": "2 batidas — vigia de dia",
    "VIGIA_NOTURNO_2": "2 batidas — vigia da noite",
}
# A partir de que hora a entrada do ciclo conta como "da noite".
HORA_DA_NOITE = 17


def e_vigia(nome_do_cargo: Optional[str]) -> bool:
    return "VIGIA" in str(nome_do_cargo or "").upper()


def _tem_ponto(s: Session) -> bool:
    return s.execute(text(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = 'ponto' "
        "AND table_name = 'escalas'")).first() is not None


def opcoes(s: Session) -> dict[str, Any]:
    """As escalas ativas do ponto e o que vem pré-marcado. Sem ponto, vazio."""
    try:
        if not _tem_ponto(s):
            return {}
        with s.begin_nested():
            linhas = s.execute(text("""
                SELECT id, nome, tipo, ciclo_entrada FROM ponto.escalas
                 WHERE ativo ORDER BY nome""")).mappings().all()
    except Exception:                                    # noqa: BLE001
        logger.warning("ERP/vigia: não consegui ler as escalas do ponto", exc_info=True)
        return {}
    escalas = [{"id": int(l["id"]), "nome": l["nome"], "tipo": l["tipo"]} for l in linhas]

    def da_noite(l) -> bool:
        try:
            return int(str(l["ciclo_entrada"] or "")[:2]) >= HORA_DA_NOITE
        except ValueError:
            return False
    ciclos = [l for l in linhas if (l["tipo"] or "").upper() == "CICLO_12X36"]
    sugerida = next((l for l in ciclos if da_noite(l)), ciclos[0] if ciclos else None)
    return {"escalas": escalas,
            "escala_sugerida": int(sugerida["id"]) if sugerida else None,
            "jornadas": [{"valor": k, "rotulo": v} for k, v in ROTULO_JORNADA.items()],
            "jornada_sugerida": JORNADA_SUGERIDA,
            "ronda_sugerida": True}


def configurar(s: Session, colaborador_id: int, pedido: dict[str, Any],
               usuario: Any = None) -> dict[str, Any]:
    """Se o cargo da pessoa é vigia, grava no ponto a escala, o padrão de
    batidas e a ronda. O que o DP não mandou vale pelo sugerido. Erro aqui
    RECUSA o atendimento (é obrigatório) — exceto se o ponto não existir."""
    from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
    cargo = s.execute(text("""
        SELECT g.nome FROM colaboradores c LEFT JOIN cargos g ON g.id = c.cargo_id
         WHERE c.id = :c"""), {"c": colaborador_id}).scalar()
    if not e_vigia(cargo) or not _tem_ponto(s):
        return {}
    op = opcoes(s)
    escala_id = str(pedido.get("ponto_escala_id") or op.get("escala_sugerida") or "")
    if not escala_id.isdigit():
        raise ErroValidacao(
            "Vigia entra com a escala definida, e o ponto não tem escala 12x36 "
            "ativa para sugerir. Cadastre a escala do vigia no ponto "
            "(Configuração › Escalas) ou escolha outra ao atender.")
    jornada = str(pedido.get("ponto_jornada") or JORNADA_SUGERIDA).upper()
    ronda_bruta = str(pedido.get("ponto_ronda", "1")).strip().lower()
    ronda = ronda_bruta not in ("0", "nao", "não", "false", "")
    inicio = (str(pedido.get("data_inicio") or pedido.get("admissao") or "")[:10]
              or dt.date.today().isoformat())

    from app.apps.ponto.core import cadastros as p_cad
    from app.apps.ponto.core import escalas as p_esc
    from app.apps.ponto.core import rondas as p_ronda
    from app.apps.ponto.erros import ErroDoPonto
    conn = s.connection()
    quem = f"DP, ao atender a admissão ({getattr(usuario, 'nome', '') or 'sistema'})"
    try:
        with s.begin_nested():
            p_esc.atribuir(conn, colaborador_id, int(escala_id), inicio, por=quem)
            p_cad.gravar_config_colaborador(conn, colaborador_id, tipo_jornada=jornada)
            if p_ronda.disponivel(conn):
                p_ronda.definir_vigia(conn, colaborador_id, ronda)
    except ErroDoPonto as e:
        raise ErroValidacao(f"Configuração do vigia no ponto: {e}") from e
    nome_escala = next((x["nome"] for x in op.get("escalas", [])
                        if x["id"] == int(escala_id)), escala_id)
    feito = {"escala": nome_escala, "desde": inicio,
             "batidas": ROTULO_JORNADA.get(jornada, jornada), "ronda": ronda}
    registrar_evento(s, "colaborador", colaborador_id, "PONTO_CONFIGURADO",
                     {**feito, "motivo": (f"vigia: escala {nome_escala} desde "
                                          f"{inicio}, {feito['batidas']}, ronda "
                                          f"{'sim' if ronda else 'não'}")},
                     usuario.id if getattr(usuario, "id", None) else None)
    return {"ponto_configurado": feito}
