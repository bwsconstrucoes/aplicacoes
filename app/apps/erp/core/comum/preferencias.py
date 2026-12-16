# ============================================================================
# ERP — core/comum/preferencias.py
# O que cada pessoa deixou escolhido numa tela: filtro, colunas, ordem
# (migração 151, 16/12/2026).
#
# Não é configuração do sistema e não é dado de negócio: perder uma
# preferência custa um clique. Por isso, antes da migração aplicada, ler
# devolve vazio e gravar não faz nada — a tela funciona igual, só não lembra.
# ============================================================================
from __future__ import annotations

import json
import re
from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao

# Uma preferência é pequena: filtro e lista de colunas. Mais que isso é engano.
LIMITE_BYTES = 20_000
_CHAVE = re.compile(r"^[a-z0-9_.-]{1,60}$")


def _existe(s: Session) -> bool:
    return bool(s.execute(text("SELECT to_regclass('public.usuario_preferencias')")).scalar())


def ler(s: Session, usuario_id: int, chave: str) -> dict[str, Any]:
    if not usuario_id or not _CHAVE.match(chave or "") or not _existe(s):
        return {}
    v = s.execute(text("SELECT valor FROM usuario_preferencias "
                       "WHERE usuario_id = :u AND chave = :c"),
                  {"u": usuario_id, "c": chave}).scalar()
    return v if isinstance(v, dict) else {}


def gravar(s: Session, usuario_id: int, chave: str, valor: Any) -> bool:
    """Grava (substitui). Devolve False quando a migração ainda não rodou."""
    if not _CHAVE.match(chave or ""):
        raise ErroValidacao("Nome de preferência inválido.")
    if not isinstance(valor, dict):
        raise ErroValidacao("Preferência precisa ser um objeto.")
    bruto = json.dumps(valor, ensure_ascii=False)
    if len(bruto.encode()) > LIMITE_BYTES:
        raise ErroValidacao("Preferência grande demais.")
    if not usuario_id or not _existe(s):
        return False
    s.execute(text("""
        INSERT INTO usuario_preferencias (usuario_id, chave, valor)
        VALUES (:u, :c, CAST(:v AS jsonb))
        ON CONFLICT (usuario_id, chave) DO UPDATE
           SET valor = EXCLUDED.valor, atualizado_em = now()"""),
              {"u": usuario_id, "c": chave, "v": bruto})
    return True
