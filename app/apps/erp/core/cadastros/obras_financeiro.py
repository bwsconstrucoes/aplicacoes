"""As obras que o FINANCEIRO do ERP opera (20/12/2026, migração 154).

O dono vai começar com 5 obras: as outras continuam no sistema antigo e não
podem receber lançamento financeiro no ERP, "embora tenha a obra cadastrada".

A lista VAZIA quer dizer "sem restrição" — é como o ERP funcionava antes, e é
o que vale enquanto a migração não foi aplicada. A tabela é lida por SQL
direto, com conferência de existência: o ERP não pode cair se o código chegar
ao Render antes do botão "Aplicar atualizações do banco".

Vale para o que nasce À MÃO no financeiro: o Lançar, o portal da obra e as
movimentações (tarifa, aporte, juros…). O que nasce sozinho em outras áreas
(folha, medição de empreita, locação) não passa por aqui — decisão pendente
do dono.
"""
from __future__ import annotations

from typing import Iterable, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento


def _tabela_existe(s: Session) -> bool:
    return bool(s.execute(text("SELECT to_regclass('obras_no_financeiro')")).scalar())


def liberadas(s: Session) -> Optional[set[int]]:
    """O conjunto das obras liberadas — ou None, quando não há restrição."""
    if not _tabela_existe(s):
        return None
    ids = {int(r[0]) for r in s.execute(text("SELECT obra_id FROM obras_no_financeiro"))}
    return ids or None


def exigir(s: Session, obra_ids: Iterable) -> None:
    """Recusa, em português, lançamento em obra que o financeiro do ERP não opera."""
    lib = liberadas(s)
    if lib is None:
        return
    fora = sorted({int(o) for o in obra_ids if o} - lib)
    if not fora:
        return
    codigos = [r[0] for r in s.execute(
        text("SELECT codigo FROM obras WHERE id = ANY(:ids) ORDER BY codigo"), {"ids": fora})]
    raise ErroValidacao(
        f"A obra {', '.join(codigos) or fora} ainda não está no financeiro do ERP — o "
        f"lançamento dela continua no sistema antigo. Para liberar: Configurações › "
        f"Obras no financeiro do ERP.")


def definir(s: Session, obra_ids: Iterable, usuario=None) -> list[int]:
    """Troca a lista inteira (lista vazia = sem restrição)."""
    if not _tabela_existe(s):
        raise ErroValidacao("Falta aplicar a atualização do banco (migração 154): "
                            "Configurações › Aplicar atualizações do banco.")
    novos = sorted({int(o) for o in obra_ids if o})
    antes = sorted(liberadas(s) or [])
    s.execute(text("DELETE FROM obras_no_financeiro"))
    for o in novos:
        s.execute(text("INSERT INTO obras_no_financeiro (obra_id, liberada_por) VALUES (:o, :u)"),
                  {"o": o, "u": getattr(usuario, "id", None)})
    registrar_evento(s, "configuracao", 0, "OBRAS_NO_FINANCEIRO",
                     {"antes": antes, "depois": novos}, getattr(usuario, "id", None))
    return novos
