# ============================================================================
# ERP — core/titulos/desdobrar.py
# Categoria do OMIE que no ERP vira MAIS DE UMA conta: quem escolhe é o sistema.
#
# Pedido do dono, 13/12/2026: *"eu não posso perder tempo fazendo isso. Aí você
# tem que fazer ou a IA tem que fazer."* Até aqui, o título entrava na conta
# padrão e ia para uma fila "revisar categoria" — trabalho de gente para cada
# título. Agora a fila só recebe o que o sistema NÃO conseguiu decidir.
#
# Quatro tentativas, da mais barata e exata para a mais cara:
#   1. REGRA    — palavra na descrição do lançamento ("cesta básica", "RPA",
#                 "multa") ou dado do próprio título (credor pessoa física,
#                 ferramenta acima do limite). Grátis e sempre igual.
#   2. HISTÓRICO — a conta que ESTE credor já recebeu, entre as candidatas.
#                 Grátis; é o sinal mais forte quando existe.
#   3. IA       — lê descrição e credor e escolhe SÓ entre as candidatas. Uma
#                 chamada por título, e só no título NOVO (nunca a cada rodada,
#                 nunca no ensaio).
#   4. PADRÃO   — nada resolveu: conta padrão e a fila "revisar", como antes.
#
# Toda escolha fica na trilha do título, com o motivo — dá para auditar sem
# precisar revisar.
# ============================================================================
from __future__ import annotations

import re
import unicodedata
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session


def _n(t: str) -> str:
    t = unicodedata.normalize("NFKD", (t or "").lower())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", t).strip()


# Nome do OMIE (normalizado) → contas candidatas e regras de palavra.
# As regras são lidas EM ORDEM; a primeira que casar decide.
DESDOBRAMENTOS: dict[str, dict[str, Any]] = {
    "servicos de terceiros pessoa fisica ou juridica": {
        "candidatas": ["3.2.01", "3.2.02", "3.2.03", "5.2.03", "5.1.04"],
        "regras": [(r"\brpa\b|autonom|pessoa fisica|diarista", "3.2.03"),
                   (r"medica|empreit|subempreit|mao de obra", "3.2.01"),
                   (r"projet|topograf|sondag|laudo|ensaio|engenheir|arquitet|calculo estrutural", "3.2.02"),
                   (r"consultor|auditor", "5.2.03"),
                   (r"manutencao predial|sede|escritorio", "5.1.04")]},
    "despesas com alimentacao": {
        "candidatas": ["3.2.06", "4.3.02"],
        "regras": [(r"cesta|vale.?alimenta|vale.?refei|ticket|alelo|sodexo|pluxee|\bvr\b|\bva\b", "4.3.02"),
                   (r"marmit|refeic|restaurant|quentinha|almoc|jantar|lanche|cafe da manha", "3.2.06")]},
    "despesas com transporte": {
        "candidatas": ["4.3.01", "5.3.05", "3.4.05", "3.2.04"],
        "regras": [(r"passage|hotel|hosped|pousada|pedagio|\buber\b|\btaxi\b|viage|aereo", "5.3.05"),
                   (r"mobiliza", "3.4.05"),
                   (r"frete|carreto|material", "3.2.04"),
                   (r"vale.?transporte|\bvt\b|van|onibus|equipe|funcionari", "4.3.01")]},
    "ferramentas": {
        "candidatas": ["3.1.19", "8.1.04", "5.3.04"],
        "regras": [(r"consert|repar|manutenc|assistencia tecnica", "5.3.04")]},
    "rescisoes e indenizacoes trabalhistas": {
        "candidatas": ["4.1.04", "4.4.02"],
        "regras": [(r"acordo|process|reclamat|condena|audiencia|judicial", "4.4.02")]},
    "rescisoes": {
        "candidatas": ["4.1.04", "4.4.02"],
        "regras": [(r"acordo|process|reclamat|condena|audiencia|judicial", "4.4.02")]},
    "fretes e postagens": {
        "candidatas": ["3.2.04", "5.3.99"],
        "regras": [(r"correio|sedex|postag|\bpac\b|envelope|carta", "5.3.99")]},
    "consultoria contabilidade juridica": {
        "candidatas": ["5.2.01", "5.2.02", "5.2.03"],
        "regras": [(r"advoga|juridic|advocac|oab", "5.2.02"),
                   (r"contab|contador", "5.2.01"),
                   (r"consultor|auditor", "5.2.03")]},
    "veiculos taxas impostos multas": {
        "candidatas": ["5.3.06", "5.3.07"],
        "regras": [(r"multa|infrac|autuac", "5.3.07")]},
    "seguros e garantias": {
        "candidatas": ["6.2.02", "6.2.03", "3.4.07", "4.3.03"],
        "regras": [(r"seguro de vida|\bvida\b|saude|odonto", "4.3.03"),
                   (r"risco de engenharia|risco engenharia|\brd\b", "3.4.07"),
                   (r"frota|veicul|automov|patrimon|predial|responsabilidade civil|empresarial", "6.2.03"),
                   (r"garantia|fianca|cauc", "6.2.02")]},
    "aportes parceiros": {
        "candidatas": ["9.3.02", "9.3.06"],
        "regras": [(r"devoluc|devolv|restitu", "9.3.06")]},
    "aportes bws": {
        "candidatas": ["9.3.03", "9.3.04"],
        "regras": [(r"parceri|consorci|\bscp\b|\bspe\b", "9.3.04")]},
    "patrimonio aquisicao": {
        "candidatas": ["8.1.01", "8.1.02", "8.1.03", "8.1.04", "8.2.02"],
        "regras": [(r"computador|notebook|impressora|monitor|desktop|servidor|tablet", "8.1.02"),
                   (r"mesa|cadeira|armario|estante|movel|moveis|geladeira|ar.condicionado", "8.1.03"),
                   (r"reforma|benfeitoria|ampliac", "8.2.02"),
                   (r"ferrament|furadeira|serra|esmerilhadeira|betoneira", "8.1.04")]},
    "conservacao e manutencao predial": {
        "candidatas": ["5.1.04", "8.2.02"],
        "regras": [(r"reforma|ampliac|benfeitoria", "8.2.02")]},
}

# Ferramenta acima deste valor é bem durável (8.1.04), não material de consumo
# — o mesmo critério que o plano escreve na conta (`LIMITE_FERRAMENTA`).
LIMITE_FERRAMENTA = Decimal("1200.00")


def _chave(nome_omie: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", _n(nome_omie)).strip()


def escolher(s: Session, nome_omie: str, *, padrao_id: int, fornecedor_id: Optional[int],
             descricao: str, valor: Any, usar_ia: bool) -> dict[str, Any]:
    """Escolhe a conta de um título cuja categoria do OMIE se desdobra.
    Devolve {"categoria_id", "origem" (REGRA|HISTORICO|IA|PADRAO), "motivo"}."""
    regra = DESDOBRAMENTOS.get(_chave(nome_omie))
    padrao = {"categoria_id": padrao_id, "origem": "PADRAO",
              "motivo": "nada na descrição nem no histórico do credor decidiu"}
    if not regra:
        return padrao
    ids = {l[0]: l[1] for l in s.execute(text(
        "SELECT codigo, id FROM categorias WHERE ativo AND codigo = ANY(:c)"),
        {"c": regra["candidatas"]}).all()}
    if not ids:
        return padrao
    forn = None
    if fornecedor_id:
        forn = s.execute(text("SELECT razao_social, tipo_pessoa::text FROM fornecedores WHERE id = :i"),
                         {"i": fornecedor_id}).first()
    texto = _n(f"{descricao or ''} {forn[0] if forn else ''}")

    # 1. REGRA — dado do título e palavra na descrição
    chave = _chave(nome_omie)
    if chave.startswith("servicos de terceiros") and forn and forn[1] == "PF" and "3.2.03" in ids:
        return {"categoria_id": ids["3.2.03"], "origem": "REGRA",
                "motivo": "o credor é pessoa física (RPA)"}
    if chave == "ferramentas":
        try:
            v = Decimal(str(valor or 0))
        except Exception:
            v = Decimal("0")
        if v > LIMITE_FERRAMENTA and "8.1.04" in ids and not re.search(regra["regras"][0][0], texto):
            return {"categoria_id": ids["8.1.04"], "origem": "REGRA",
                    "motivo": f"ferramenta acima de R$ {LIMITE_FERRAMENTA} é bem durável"}
    for padrao_re, codigo in regra["regras"]:
        m = re.search(padrao_re, texto)
        if m and codigo in ids:
            return {"categoria_id": ids[codigo], "origem": "REGRA",
                    "motivo": f"a descrição fala em \"{m.group(0).strip()}\""}

    # 2. HISTÓRICO — o que este credor já recebeu, entre as candidatas. Título
    # que entrou na conta padrão SEM decisão (ainda na fila) não conta: seria o
    # sistema confirmando o próprio chute.
    if fornecedor_id:
        l = s.execute(text("""
            SELECT t.categoria_id, count(*) FROM titulos t
             WHERE t.fornecedor_id = :f AND t.categoria_id = ANY(:ids)
               AND t.status::text NOT IN ('CANCELADO', 'ESTORNADO')
               AND NOT EXISTS (SELECT 1 FROM sincronia_omie_vinculos v
                                WHERE v.tipo = 'TITULO' AND v.erp_id = t.id
                                  AND v.revisar_categoria
                                  AND v.categoria_revisada_id IS NULL)
             GROUP BY t.categoria_id ORDER BY count(*) DESC LIMIT 1"""),
            {"f": fornecedor_id, "ids": list(ids.values())}).first()
        if l:
            return {"categoria_id": l[0], "origem": "HISTORICO",
                    "motivo": f"este credor já teve {l[1]} título(s) nesta conta"}

    # 3. IA — só entre as candidatas
    if usar_ia and len(texto) >= 8:
        from app.apps.erp.core.cadastros.sugestao import por_ia
        ia = por_ia(s, {"descricao": descricao, "emitente_nome": forn[0] if forn else ""},
                    list(ids.values()))
        if ia and ia.get("confianca") != "BAIXA":
            return {"categoria_id": ia["categoria_id"], "origem": "IA",
                    "motivo": ia.get("motivo") or "escolhida pela leitura da descrição"}
    return padrao
