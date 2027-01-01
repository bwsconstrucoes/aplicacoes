# -*- coding: utf-8 -*-
"""
O operador de IA do DP (31/12/2026) — o Claude na extensão do Chrome, operando as telas de Pessoal e Ponto como um
operador do DP, com crítica.

Pedido do dono: *"é interessante que a gente consiga ir atualizando a partir daqui, do Claude Code"* — o sistema
muda sempre, e um manual colado na conta do Claude ficaria velho na semana seguinte. Por isso:

- o MANUAL mora no repositório (`agente_dp/MANUAL.md`) e o ERP o serve numa página. O skill que vai para a conta
  do Claude é só a porta: "abra a página do manual e siga". Publicou, o operador já lê a versão nova;
- o CADERNO é o que ele aprende entre uma rodada e outra (o dono: *"a partir dessa análise ele vai ganhando
  conhecimento"*). Fica na tabela `parametros` (chave/valor que já existe — sem migração), com a versão anterior
  guardada ao lado: uma gravação ruim se desfaz com um clique.
"""
from __future__ import annotations

import os

from sqlalchemy import text

PASTA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "agente_dp")
ARQUIVO_MANUAL = os.path.join(PASTA, "MANUAL.md")
CHAVE_CADERNO = "operador_ia_dp_caderno"
CHAVE_ANTERIOR = "operador_ia_dp_caderno_anterior"
# o caderno é para ser enxuto (o manual manda podar); o teto só impede um erro de colar o mundo ali
LIMITE_CADERNO = 300_000


def manual() -> str:
    """O texto do manual, como está no repositório publicado."""
    try:
        with open(ARQUIVO_MANUAL, encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return "O manual do operador ainda não foi publicado."


def _ler(s, chave: str) -> dict | None:
    linha = s.execute(text("SELECT valor, atualizado_em, atualizado_por FROM parametros WHERE chave = :c"),
                      {"c": chave}).first()
    if not linha:
        return None
    quem = None
    if linha[2]:
        quem = s.execute(text("SELECT nome FROM usuarios WHERE id = :i"), {"i": linha[2]}).scalar()
    return {"texto": linha[0], "em": linha[1], "por": quem}


def caderno(s) -> dict:
    """O caderno atual e se há versão anterior para desfazer."""
    atual = _ler(s, CHAVE_CADERNO) or {"texto": "", "em": None, "por": None}
    atual["tem_anterior"] = _ler(s, CHAVE_ANTERIOR) is not None
    return atual


def _gravar(s, chave: str, valor: str, usuario_id) -> None:
    s.execute(text("""
        INSERT INTO parametros (chave, valor, atualizado_em, atualizado_por)
        VALUES (:c, :v, now(), :u)
        ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor, atualizado_em = now(),
                                          atualizado_por = EXCLUDED.atualizado_por
    """), {"c": chave, "v": valor, "u": usuario_id})


def gravar_caderno(s, texto_novo: str, usuario_id=None) -> None:
    """Substitui o caderno inteiro, guardando o que havia como versão anterior."""
    texto_novo = (texto_novo or "").replace("\r\n", "\n")
    if len(texto_novo) > LIMITE_CADERNO:
        raise ValueError(f"O caderno passou de {LIMITE_CADERNO // 1000} mil caracteres. Pode o que já não serve "
                         "(o manual pede caderno enxuto) e grave de novo.")
    atual = _ler(s, CHAVE_CADERNO)
    if atual is not None and atual["texto"] == texto_novo:
        return
    if atual is not None:
        _gravar(s, CHAVE_ANTERIOR, atual["texto"], usuario_id)
    _gravar(s, CHAVE_CADERNO, texto_novo, usuario_id)
    s.commit()


def desfazer(s, usuario_id=None) -> bool:
    """Volta o caderno à versão anterior (troca as duas: desfazer de novo refaz)."""
    anterior = _ler(s, CHAVE_ANTERIOR)
    if anterior is None:
        return False
    atual = _ler(s, CHAVE_CADERNO)
    _gravar(s, CHAVE_CADERNO, anterior["texto"], usuario_id)
    _gravar(s, CHAVE_ANTERIOR, atual["texto"] if atual else "", usuario_id)
    s.commit()
    return True
