"""
O OPERADOR DE IA DO FINANCEIRO (31/12/2026) — a página dele: o manual e o caderno.

Cópia do modelo do DP (`erp/core/operador_ia.py`), na Análise de SPs, que é onde o
financeiro vive hoje:
- o MANUAL mora no repositório (`agente_financeiro/MANUAL.md`) e a página o serve;
  publicou, o operador já lê a versão nova. O skill da conta do Claude é só a porta;
- o CADERNO é o que ele aprende entre uma rodada e outra. Fica em `analisesps.meta`
  (chave/valor que já existe — sem migração), com a versão anterior ao lado: uma
  gravação ruim se desfaz com um clique (e desfazer de novo refaz).
"""
from __future__ import annotations

import os

PASTA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "agente_financeiro")
ARQUIVO_MANUAL = os.path.join(PASTA, "MANUAL.md")
CHAVE_CADERNO = "operador_ia_fin_caderno"
CHAVE_ANTERIOR = "operador_ia_fin_caderno_anterior"
CHAVE_QUANDO = "operador_ia_fin_caderno_em"
CHAVE_QUEM = "operador_ia_fin_caderno_por"
# o caderno é para ser enxuto (o manual manda podar); o teto só impede colar o mundo ali
LIMITE_CADERNO = 300_000


def manual() -> str:
    """O texto do manual, como está no repositório publicado."""
    try:
        with open(ARQUIVO_MANUAL, encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return "O manual do operador ainda não foi publicado."


def _ler(chave: str):
    from .db import consultar_um
    linha = consultar_um("SELECT valor FROM analisesps.meta WHERE chave = ?", (chave,))
    return None if linha is None else (linha[0] or "")


def caderno() -> dict:
    """O caderno atual, quando e por quem foi gravado, e se há versão anterior."""
    texto = _ler(CHAVE_CADERNO)
    return {"texto": texto or "", "em": _ler(CHAVE_QUANDO) or "", "por": _ler(CHAVE_QUEM) or "",
            "tem_anterior": _ler(CHAVE_ANTERIOR) is not None}


def _gravar(con, chave: str, valor: str) -> None:
    con.execute("INSERT INTO analisesps.meta (chave, valor) VALUES (?, ?) "
                "ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor", (chave, valor))


def _carimbo(con, quem: str) -> None:
    from .horario import agora
    _gravar(con, CHAVE_QUANDO, agora().strftime("%d/%m/%Y %H:%M"))
    _gravar(con, CHAVE_QUEM, quem or "")


def gravar_caderno(texto_novo: str, quem: str = "") -> bool:
    """Substitui o caderno inteiro, guardando o que havia como versão anterior.
    Devolve False quando o texto é o mesmo (nada a gravar)."""
    from .db import conexao
    texto_novo = (texto_novo or "").replace("\r\n", "\n")
    if len(texto_novo) > LIMITE_CADERNO:
        raise ValueError(f"O caderno passou de {LIMITE_CADERNO // 1000} mil caracteres. Pode o que "
                         "já não serve (o manual pede caderno enxuto) e grave de novo.")
    atual = _ler(CHAVE_CADERNO)
    if atual is not None and atual == texto_novo:
        return False
    with conexao() as con:
        if atual is not None:
            _gravar(con, CHAVE_ANTERIOR, atual)
        _gravar(con, CHAVE_CADERNO, texto_novo)
        _carimbo(con, quem)
        con.commit()
    return True


def desfazer(quem: str = "") -> bool:
    """Volta o caderno à versão anterior (troca as duas: desfazer de novo refaz)."""
    from .db import conexao
    anterior = _ler(CHAVE_ANTERIOR)
    if anterior is None:
        return False
    atual = _ler(CHAVE_CADERNO) or ""
    with conexao() as con:
        _gravar(con, CHAVE_CADERNO, anterior)
        _gravar(con, CHAVE_ANTERIOR, atual)
        _carimbo(con, quem)
        con.commit()
    return True
