# ============================================================================
# ERP — core/pagamentos/conciliacao.py
# Conciliação automática de verdade, não "importa o extrato e confirma um a um".
#
# O problema real (descrito pelo Marcelo): se a baixa já foi feita e o extrato
# tem os mesmos valores nas mesmas datas, o casamento é evidente — o sistema
# tem que fazer sozinho. Só deve sobrar o que é genuinamente ambíguo ou o que
# saiu do banco sem título lançado.
#
# Diferenças para a versão anterior:
#   1. ATRIBUIÇÃO ÓTIMA, não guloso. Dois pagamentos de R$ 1.500 e dois
#      lançamentos de R$ 1.500 no extrato: o algoritmo resolve o par completo
#      (húngaro simplificado por busca de custo mínimo), em vez de casar o
#      primeiro que encontra e deixar o resto pendente.
#   2. Só é AMBÍGUO quando duas atribuições diferentes empatam de verdade.
#   3. Reconhece TARIFA bancária, IOF, rendimento e TRANSFERÊNCIA entre contas
#      próprias direto do histórico, e propõe o lançamento correspondente em
#      vez de deixar como sobra sem explicação.
#   4. Toda conciliação automática guarda o porquê (valor, distância de data,
#      semelhança de nome) para auditoria.
# ============================================================================
from __future__ import annotations

import logging
import re
import unicodedata
from datetime import date, timedelta
from decimal import Decimal
from difflib import SequenceMatcher
from itertools import permutations
from typing import Any, Optional

from sqlalchemy import select, text
from sqlalchemy.orm import Session, selectinload

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.db.models.cadastros import ContaBancaria, Usuario
from app.apps.erp.db.models.financeiro import (
    Conciliacao, Extrato, Pagamento, Parcela, Titulo,
)

logger = logging.getLogger(__name__)


def _tabela_existe_conc(s: Session, nome: str) -> bool:
    return s.execute(text("SELECT 1 FROM information_schema.tables WHERE table_schema = "
                          "current_schema() AND table_name = :n"), {"n": nome}).first() is not None


# A Beevale cobra 1,5% por cima do valor da SP — mesma regra do Análise de SPs
# (analisesps/conciliacao.py, 08/10/2026), copiada para o ERP não depender dele.
ACRESCIMO_BEEVALE = Decimal("1.015")


def e_beevale(texto: Optional[str]) -> bool:
    """"BEEVALE", "Bee Vale", "BEE-VALE PAGAMENTOS"… — sem acento e sem espaço."""
    limpo = re.sub(r"[^A-Z]", "", _normalizar(texto or "").upper())
    return "BEEVALE" in limpo


def valores_sem_acrescimo_beevale(valor: Decimal) -> list[Decimal]:
    """Os valores de SP que, com 1,5%, dão este débito (o arredondamento pode
    deixar dois; quase sempre é um só)."""
    c = Decimal("0.01")
    base = (valor / ACRESCIMO_BEEVALE).quantize(c)
    from decimal import ROUND_DOWN, ROUND_HALF_UP, ROUND_UP
    return [v for v in (base - c, base, base + c)
            if v > 0 and valor in {(v * ACRESCIMO_BEEVALE).quantize(c, r)
                                   for r in (ROUND_HALF_UP, ROUND_DOWN, ROUND_UP)}]


def _brl(v) -> str:
    """R$ 1.234,56 — o valor do jeito que a pessoa lê."""
    return "R$ " + f"{Decimal(str(v)):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

JANELA_DIAS = 5
CONFIANCA_AUTO = Decimal("0.70")
_MAX_GRUPO_PERMUTACAO = 7        # acima disso, resolve por ordem de data

# padrões de movimentação que não são pagamento de título
_PADROES = [
    ("TARIFA", r"\b(TARIFA|CESTA|PACOTE\s+SERVICOS|MANUTENCAO\s+DE\s+CONTA|"
               r"TAR\s|ANUIDADE|TX\s+|CUSTO\s+DOC|TED\s+TARIFA)\b"),
    ("IOF", r"\bIOF\b"),
    ("JUROS_BANCARIOS", r"\b(JUROS|ENCARGOS)\s+(DE\s+)?(CHEQUE|LIMITE|CONTA|ADIANT)"),
    ("RENDIMENTO", r"\b(RENDIMENTO|REMUNERACAO|CREDITO\s+DE\s+RENDIMENTO)\b"),
    ("TRANSFERENCIA_PROPRIA", r"\b(TRANSF(ERENCIA)?\s+ENTRE\s+CONTAS|APLICACAO|RESGATE|"
                              r"TRANSF\s+C/C|TED\s+MESMA\s+TITULARIDADE)\b"),
    ("NEUTRA", r"\b(DEVOLUCAO|ESTORNO|RESSARCIMENTO|REEMBOLSO\s+DE\s+PAGAMENTO|"
               r"CREDITO\s+INDEVIDO|DEPOSITO\s+INDEVIDO|DEVOLVIDO)\b"),
    ("IMPOSTO", r"\b(DARF|GPS|FGTS|GRF|DAS|GARE|TRIBUTO|IMPOSTO)\b"),
    ("SALARIO", r"\b(FOLHA|SALARIO|PAGAMENTO\s+SALARIO|CREDITO\s+SALARIO)\b"),
]


def _normalizar(txt: str) -> str:
    t = unicodedata.normalize("NFKD", (txt or "").upper())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", t).strip()


def classificar_extrato(historico: str, nome: str = "") -> Optional[str]:
    """Diz o que é o lançamento quando não for pagamento de título."""
    alvo = _normalizar(f"{historico} {nome}")
    for rotulo, padrao in _PADROES:
        if re.search(padrao, alvo):
            return rotulo
    return None


def _semelhanca_nome(a: Optional[str], b: Optional[str]) -> float:
    if not a or not b:
        return 0.0
    na, nb = _normalizar(a), _normalizar(b)
    if not na or not nb:
        return 0.0
    if na in nb or nb in na:
        return 0.95
    # compara também só o primeiro nome/razão (extrato costuma truncar)
    direto = SequenceMatcher(None, na, nb).ratio()
    curto = SequenceMatcher(None, na[:18], nb[:18]).ratio()
    return max(direto, curto)


# JUROS PAGOS JUNTO (16/12/2026, dono: "a diferença lança como juros"). O
# comprovante pago com atraso baixa a parcela pelo valor dela e lança a
# diferença como movimentação JUROS_ATRASO, com o MESMO anexo do comprovante.
# No banco sai uma linha só, com o total — então o valor que a conciliação
# compara é o da baixa MAIS os juros ligados a ela pelo anexo.
def _juros_das_baixas(s: Session, pagamentos: list) -> dict[int, Any]:
    from app.apps.erp.db.models.financeiro import Movimentacao
    anexos = {pg.comprovante_anexo_id: pg for pg in pagamentos if pg.comprovante_anexo_id}
    saida = {}
    if anexos:
        for mov in s.scalars(select(Movimentacao).where(
                Movimentacao.tipo == "JUROS_ATRASO",
                Movimentacao.comprovante_anexo_id.in_(list(anexos)))):
            pg = anexos[mov.comprovante_anexo_id]
            saida[pg.id] = mov
            pg._no_banco = Decimal(pg.valor_pago) + Decimal(mov.valor)
    # ⚑ 21/12/2026 — SEM COMPROVANTE, PELO OMIE. O dono, com a baixa da
    # Beevale que o OMIE guardou como "3.538,29, juros 52,29": a sincronia
    # separa os 52,29 numa movimentação (vínculo "JUR|<título>|<dia>|…" ou
    # "TAR|…"), mas sem comprovante no título a conciliação não sabia que ela
    # anda com a baixa — e a linha de 3.538,29 ficava "sem título". O vínculo
    # do OMIE diz: mesmo título, mesmo dia da baixa.
    faltam = [pg for pg in pagamentos if pg.id not in saida and getattr(pg, "id", None)]
    if faltam and _tabela_existe_conc(s, "sincronia_omie_vinculos"):
        por_id = {pg.id: pg for pg in faltam}
        for pid, mid in s.execute(text("""
                SELECT DISTINCT ON (pg.id) pg.id, m.id
                  FROM pagamentos pg
                  JOIN parcelas pa ON pa.id = pg.parcela_id
                  JOIN sincronia_omie_vinculos vt ON vt.tipo = 'TITULO' AND vt.erp_id = pa.titulo_id
                  JOIN sincronia_omie_vinculos vm ON vm.tipo = 'MOVIMENTO'
                       AND (vm.chave_omie LIKE 'JUR|' || vt.chave_omie || '|' || pg.data_pagamento::text || '|%'
                            OR vm.chave_omie LIKE 'TAR|' || vt.chave_omie || '|' || pg.data_pagamento::text || '|%')
                  JOIN movimentacoes m ON m.id = vm.erp_id
                 WHERE pg.id = ANY(:ids)
                 ORDER BY pg.id, m.id"""), {"ids": list(por_id)}).all():
            mov = s.get(Movimentacao, mid)
            pg = por_id[pid]
            saida[pid] = mov
            pg._no_banco = Decimal(pg.valor_pago) + Decimal(mov.valor)
    return saida


def _no_banco(pg: Pagamento) -> Decimal:
    """O que saiu do banco por este pagamento: a baixa e, se houve, os juros."""
    return getattr(pg, "_no_banco", None) or Decimal(pg.valor_pago)


def _assinado(pg: Pagamento) -> Decimal:
    """O pagamento com o sinal do extrato: SAI (negativo) quando o título é a
    pagar, ENTRA (positivo) quando é a receber. `_sinal` é posto por quem
    carregou o título; sem ele, vale saída (o caso de sempre)."""
    return Decimal(getattr(pg, "_sinal", -1)) * _no_banco(pg)


def _marcar_sinal(pagamentos: list) -> None:
    for pg in pagamentos:
        t = pg.parcela.titulo if pg.parcela is not None else None
        pg._sinal = 1 if t is not None and str(getattr(t.especie, "value", t.especie)) == "RECEBER" else -1


# ⚑ 21/12/2026 — O CNPJ DA LINHA DO BANCO VALE MAIS QUE O NOME. O dono viu no
# quadro de dúvida "RIO DOCE COMBUSTIVEIS" × SP do "POSTO TVC", "CEF MATRIZ" ×
# "CAIXA ECONOMICA FEDERAL": razão social contra nome fantasia, o par certo e
# único, travado por "nome diverge". O banco escreve o CPF/CNPJ do favorecido no
# histórico (PIX_DEB 32215442000141 …) e o cadastro do credor tem o dele: se
# batem — inteiro, ou a raiz de 8 dígitos (matriz × filial) —, é o mesmo credor.
def _mesmo_documento(ext: Extrato, doc: str) -> bool:
    doc = re.sub(r"\D", "", doc or "")
    if len(doc) not in (11, 14):
        return False
    achados = _documentos(f"{ext.historico or ''} {ext.nome_contraparte or ''}")
    if doc in achados:
        return True
    return len(doc) == 14 and any(len(a) == 14 and a[:8] == doc[:8] for a in achados)


# ⚑ 21/12/2026 — O SISTEMA APRENDE O NOME QUE O BANCO USA. Pergunta do dono:
# "à medida que a gente fosse validando vários dessa forma, ele poderia
# aprender, não?" Pode, e sem tabela nova: cada conciliação que uma PESSOA fez
# (método não automático) já diz "este nome no banco é deste credor". Na
# próxima rodada, o mesmo nome no banco conta como o mesmo credor. Desfazer a
# conciliação desfaz o aprendizado junto — ele mora nos pares, não à parte.
_RUIDO_NOME = re.compile(r"^(?:(?:DEB|CRED|CX\d*|PIX|TED|DOC)\s+)+")


def _chave_nome(nome: Optional[str]) -> str:
    t = _normalizar(re.sub(r"[\d./-]+", " ", nome or ""))
    t = _RUIDO_NOME.sub("", t).strip()
    return t if len(t) >= 4 else ""


def apelidos_aprendidos(s: Session, fornecedor_ids) -> dict[int, set[str]]:
    """{fornecedor_id: nomes do banco que alguém já conciliou com ele à mão}."""
    from sqlalchemy import text
    ids = sorted({int(f) for f in fornecedor_ids if f})
    if not ids:
        return {}
    saida: dict[int, set[str]] = {}
    for nome, fid in s.execute(text("""
            SELECT DISTINCT e.nome_contraparte, t.fornecedor_id
              FROM conciliacoes c
              JOIN extratos e ON e.id = c.extrato_id
              JOIN pagamentos pg ON pg.id = c.pagamento_id
              JOIN parcelas pa ON pa.id = pg.parcela_id
              JOIN titulos t ON t.id = pa.titulo_id
             WHERE c.desfeita_em IS NULL AND c.metodo = 'MANUAL'
               AND e.nome_contraparte IS NOT NULL AND t.fornecedor_id = ANY(:f)
             LIMIT 20000"""), {"f": ids}).all():
        k = _chave_nome(nome)
        if k:
            saida.setdefault(int(fid), set()).add(k)
    return saida


def _custo(pg: Pagamento, ext: Extrato, credor: str, doc: str = "",
           conhecidos: frozenset | set = frozenset()) -> Optional[Decimal]:
    """Custo do par (quanto menor, melhor). None = par impossível."""
    if abs(Decimal(ext.valor) - _assinado(pg)) > Decimal("0.01"):
        return None
    dias = abs((ext.data_lancamento - pg.data_pagamento).days)
    if dias > JANELA_DIAS:
        return None
    if (doc and _mesmo_documento(ext, doc)) or \
            (conhecidos and _chave_nome(ext.nome_contraparte) in conhecidos):
        return Decimal(dias) * Decimal("0.10")      # mesmo credor, sem penalidade de nome
    sim = _semelhanca_nome(ext.nome_contraparte, credor)
    # custo = distância de data + penalidade por nome divergente
    custo = Decimal(dias) * Decimal("0.10")
    if ext.nome_contraparte:
        custo += (Decimal("1") - Decimal(str(round(sim, 3)))) * Decimal("0.35")
    return custo


def _confianca(custo: Decimal) -> Decimal:
    return max(Decimal("0"), (Decimal("1") - custo)).quantize(Decimal("0.001"))


def _resolver_grupo(pagamentos: list[Pagamento], extratos: list[Extrato],
                    credores: dict[int, str],
                    docs: Optional[dict[int, str]] = None,
                    apelidos: Optional[dict[int, set]] = None) -> tuple[list[tuple], bool]:
    """Encontra a atribuição de custo mínimo entre pagamentos e extratos de
    mesmo valor. Devolve (pares, ambiguo)."""
    n, m = len(pagamentos), len(extratos)
    if n == 0 or m == 0:
        return [], False

    custos: dict[tuple[int, int], Decimal] = {}
    for i, pg in enumerate(pagamentos):
        for j, ex in enumerate(extratos):
            c = _custo(pg, ex, credores.get(pg.id, ""), (docs or {}).get(pg.id, ""),
                       (apelidos or {}).get(pg.id, frozenset()))
            if c is not None:
                custos[(i, j)] = c
    if not custos:
        return [], False

    # grupo pequeno: testa todas as combinações e escolhe a de menor custo total
    if max(n, m) <= _MAX_GRUPO_PERMUTACAO:
        melhor, melhor_custo, empates = None, None, 0
        otimos: list = []
        indices_ext = list(range(m))
        for combo in permutations(indices_ext, min(n, m)):
            total, pares = Decimal("0"), []
            valido = True
            for i, j in enumerate(combo):
                if (i, j) not in custos:
                    valido = False
                    break
                total += custos[(i, j)]
                pares.append((i, j))
            if not valido:
                continue
            if melhor_custo is None or total < melhor_custo - Decimal("0.001"):
                melhor, melhor_custo, empates, otimos = pares, total, 1, [pares]
            elif abs(total - melhor_custo) <= Decimal("0.001") and pares != melhor:
                empates += 1
                if len(otimos) < 200:
                    otimos.append(pares)
        if melhor is None:
            return [], False
        # Empate entre atribuições distintas só é AMBIGUIDADE de verdade quando
        # a troca muda o credor. Dois pagamentos do MESMO credor e mesmo valor
        # dão no mesmo qualquer que seja o par: resolve por ordem de data e
        # segue, sem jogar trabalho para o humano.
        #
        # 20/12/2026 (dono, grupo de 7 de R$ 1.146,18 com dois CRISTIANO): a
        # regra antiga olhava o GRUPO inteiro — bastava haver dois credores
        # diferentes no grupo para tudo virar dúvida, mesmo quando o empate
        # era só a troca entre os dois CRISTIANO. Agora a pergunta é a certa:
        # as atribuições empatadas mandam alguma linha para OUTRO credor? Se
        # todas concordam no credor de cada linha, não há dúvida de verdade.
        if empates > 1 and len(melhor) > 1:
            def _credor_por_linha(ps):
                return {j: _normalizar(credores.get(pagamentos[i].id, "")) for i, j in ps}
            base = _credor_por_linha(melhor)
            if empates > len(otimos) or any(_credor_por_linha(o) != base for o in otimos):
                return [], True
            melhor = sorted(melhor, key=lambda par: (
                pagamentos[par[0]].data_pagamento, extratos[par[1]].data_lancamento))
        return [(pagamentos[i], extratos[j], _confianca(custos[(i, j)]))
                for i, j in melhor], False

    # grupo grande: casa por proximidade de data, em ordem
    pares, usados = [], set()
    for i, pg in enumerate(sorted(range(n), key=lambda k: pagamentos[k].data_pagamento)):
        candidatos = sorted(
            ((j, custos[(pg, j)]) for j in range(m)
             if (pg, j) in custos and j not in usados), key=lambda x: x[1])
        if candidatos:
            j, c = candidatos[0]
            usados.add(j)
            pares.append((pagamentos[pg], extratos[j], _confianca(c)))
    return pares, False


def _sugerir(pagamentos: list, extratos: list, credores: dict[int, str],
             docs: Optional[dict[int, str]] = None,
             apelidos: Optional[dict[int, set]] = None) -> dict[str, int]:
    """Palpite para o cartão de dúvida: cada linha com o pagamento de menor
    custo ainda livre, as linhas mais certas primeiro. É só a sugestão que
    vem marcada na tela — quem concilia é a pessoa. {extrato_id: pagamento_id}"""
    # Sem nome na linha do banco não há o que sugerir: escolher um dos dois
    # credores seria cara ou coroa com cara de certeza.
    pares = []
    for pg in pagamentos:
        for ex in extratos:
            doc = (docs or {}).get(pg.id, "")
            conhecidos = (apelidos or {}).get(pg.id, frozenset())
            if not _mesmo_documento(ex, doc) and _chave_nome(ex.nome_contraparte) not in conhecidos \
                    and _semelhanca_nome(ex.nome_contraparte, credores.get(pg.id, "")) < 0.6:
                continue
            c = _custo(pg, ex, credores.get(pg.id, ""), doc, conhecidos)
            if c is not None:
                pares.append((c, ex.id, pg.id))
    pares.sort()
    saida, usados = {}, set()
    for _c, ex_id, pg_id in pares:
        if ex_id in saida or pg_id in usados:
            continue
        saida[ex_id] = pg_id
        usados.add(pg_id)
    return {str(k): v for k, v in saida.items()}


def _travar_contas(s: Session, conta_ids) -> None:
    """Uma conciliação por CONTA de cada vez (18/12/2026, migração 153).

    Desde que uma linha pode comprovar vários lançamentos, o banco não barra
    mais duas pessoas enchendo a mesma linha ao mesmo tempo. A trava passa a
    ser aqui: quem concilia a conta X espera quem já está conciliando X."""
    ids = sorted({int(c) for c in conta_ids if c})
    if not ids:
        return
    s.execute(select(ContaBancaria.id).where(ContaBancaria.id.in_(ids))
              .order_by(ContaBancaria.id).with_for_update())


def explicado_por_linha(s: Session, extrato_ids) -> dict[int, Decimal]:
    """Quanto de cada linha do extrato já está explicado, COM O SINAL dela:
    pagamentos conciliados (saída negativa, recebimento positivo) mais as
    movimentações ligadas a ela (os juros de uma baixa entre elas)."""
    from sqlalchemy import text
    ids = [int(i) for i in extrato_ids]
    saida: dict[int, Decimal] = {}
    if not ids:
        return saida
    for eid, v in s.execute(text("""
            SELECT c.extrato_id,
                   sum(CASE WHEN t.especie::text = 'RECEBER' THEN p.valor_pago ELSE -p.valor_pago END)
              FROM conciliacoes c
              JOIN pagamentos p ON p.id = c.pagamento_id
              JOIN parcelas pa ON pa.id = p.parcela_id
              JOIN titulos t ON t.id = pa.titulo_id
             WHERE c.desfeita_em IS NULL AND c.extrato_id = ANY(:ids)
             GROUP BY c.extrato_id"""), {"ids": ids}).all():
        saida[eid] = saida.get(eid, Decimal("0")) + Decimal(v or 0)
    for eid, v in s.execute(text("""
            SELECT extrato_saida_id, -sum(valor) FROM movimentacoes
             WHERE extrato_saida_id = ANY(:ids) GROUP BY 1
            UNION ALL
            SELECT extrato_entrada_id, sum(valor) FROM movimentacoes
             WHERE extrato_entrada_id = ANY(:ids) GROUP BY 1"""), {"ids": ids}).all():
        saida[eid] = saida.get(eid, Decimal("0")) + Decimal(v or 0)
    # Os juros de uma baixa por comprovante andam com o pagamento (mesmo anexo)
    # e não apontam para a linha: sem isto, a linha ficaria "em parte" no valor
    # exato dos juros que saíram junto.
    for eid, v in s.execute(text("""
            SELECT c.extrato_id, -sum(m.valor)
              FROM conciliacoes c
              JOIN pagamentos p ON p.id = c.pagamento_id
              JOIN movimentacoes m ON m.comprovante_anexo_id = p.comprovante_anexo_id
                                  AND m.tipo = 'JUROS_ATRASO' AND m.extrato_saida_id IS NULL
             WHERE c.desfeita_em IS NULL AND c.extrato_id = ANY(:ids)
               AND p.comprovante_anexo_id IS NOT NULL
             GROUP BY 1"""), {"ids": ids}).all():
        saida[eid] = saida.get(eid, Decimal("0")) + Decimal(v or 0)
    return saida


def falta_na_linha(s: Session, ex: Extrato) -> Decimal:
    """O que ainda falta explicar na linha, com o sinal dela (zero = fechada)."""
    return (Decimal(ex.valor) - explicado_por_linha(s, [ex.id]).get(ex.id, Decimal("0"))
            ).quantize(Decimal("0.01"))


def _movimentacoes_livres(s: Session, conta_ids: set, inicio: date, fim: date) -> list[dict]:
    """Movimentações desta(s) conta(s) que ainda não apontam para a linha do
    extrato do lado delas — as que a sincronia trouxe do OMIE (tarifa,
    transferência, aporte) e as lançadas à mão. Os juros de uma baixa por
    comprovante ficam de fora: eles andam junto com o pagamento."""
    from app.apps.erp.db.models.financeiro import Movimentacao
    saida = []
    for m in s.scalars(select(Movimentacao).where(
            Movimentacao.data_movimento.between(inicio, fim),
            (Movimentacao.conta_origem_id.in_(conta_ids) & Movimentacao.extrato_saida_id.is_(None))
            | (Movimentacao.conta_destino_id.in_(conta_ids) & Movimentacao.extrato_entrada_id.is_(None)))):
        if m.tipo == "JUROS_ATRASO" and m.comprovante_anexo_id:
            continue
        if m.conta_origem_id in conta_ids and m.extrato_saida_id is None:
            saida.append({"mov": m, "conta": m.conta_origem_id, "lado": "saida",
                          "valor": -Decimal(m.valor), "data": m.data_movimento})
        if m.conta_destino_id in conta_ids and m.extrato_entrada_id is None:
            saida.append({"mov": m, "conta": m.conta_destino_id, "lado": "entrada",
                          "valor": Decimal(m.valor), "data": m.data_movimento})
    return saida


def _ligar_movimentacao(item: dict, ex: Extrato) -> None:
    if item["lado"] == "saida":
        item["mov"].extrato_saida_id = ex.id
    else:
        item["mov"].extrato_entrada_id = ex.id


# Pagamento AGRUPADO no extrato (18/12/2026): o credor pediu UM Pix pelos cinco
# títulos, ou o OMIE baixou cinco títulos no mesmo dia que o banco mostra numa
# linha só. Procura-se, entre o que sobrou, o conjunto cuja soma dá a linha.
GRUPO_JANELA_DIAS = 1
GRUPO_MAX_CANDIDATOS = 12


def _subconjuntos_que_somam(valores: list[int], alvo: int, teto: int = 2) -> list[tuple]:
    """Índices dos conjuntos (de 2 ou mais) cuja soma é `alvo` — em centavos.
    Para quando acha `teto` soluções: mais que uma já é dúvida."""
    from itertools import combinations
    achados: list[tuple] = []
    n = len(valores)
    for k in range(2, n + 1):
        for combo in combinations(range(n), k):
            if sum(valores[i] for i in combo) == alvo:
                achados.append(combo)
                if len(achados) >= teto:
                    return achados
    return achados


def conciliar_automatico(s: Session, *, conta_bancaria_id: Optional[int] = None,
                         usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Casa o extrato com o que o ERP registrou. Só deixa em aberto o que é
    ambíguo ou o que não tem contrapartida.

    Três passadas, da mais segura para a menos:
      1. pagamento × linha, um para um (atribuição ótima — vale para saída E
         para recebimento de título a receber);
      2. movimentação × linha, um para um (tarifa, transferência e aporte que
         a sincronia trouxe do OMIE: assim o extrato não lança a tarifa de
         novo — 18/12/2026);
      3. VÁRIOS × uma linha: o conjunto de pagamentos/movimentações do mesmo
         dia cuja soma dá a linha. Só casa sozinho quando há UM conjunto só."""
    from app.apps.erp.db.models.financeiro import Movimentacao  # noqa: F401
    ja_pg = select(Conciliacao.pagamento_id).where(Conciliacao.desfeita_em.is_(None))

    stmt_ex = select(Extrato)
    if conta_bancaria_id:
        stmt_ex = stmt_ex.where(Extrato.conta_bancaria_id == conta_bancaria_id)
    todos_ex = list(s.scalars(stmt_ex).all())
    _travar_contas(s, {e.conta_bancaria_id for e in todos_ex})
    explicado = explicado_por_linha(s, [e.id for e in todos_ex])
    # Só a linha INTEIRAMENTE livre entra no automático: a que já tem uma parte
    # ligada é obra de alguém e se completa à mão.
    extratos = [e for e in todos_ex if e.id not in explicado]

    stmt_pg = (select(Pagamento).where(Pagamento.id.not_in(ja_pg),
                                       Pagamento.estorna_pagamento_id.is_(None))
               .options(selectinload(Pagamento.parcela).selectinload(Parcela.titulo)
                        .selectinload(Titulo.fornecedor)))
    if conta_bancaria_id:
        stmt_pg = stmt_pg.where(Pagamento.conta_bancaria_id == conta_bancaria_id)
    pagamentos = list(s.scalars(stmt_pg).all())
    _marcar_sinal(pagamentos)

    credores = {p.id: (p.parcela.titulo.fornecedor.razao_social
                       if p.parcela.titulo.fornecedor else "") for p in pagamentos}
    docs = {p.id: (p.parcela.titulo.fornecedor.cnpj_cpf or "")
            for p in pagamentos if p.parcela.titulo.fornecedor}
    _aprendidos = apelidos_aprendidos(s, {p.parcela.titulo.fornecedor_id for p in pagamentos})
    apelidos = {p.id: _aprendidos.get(p.parcela.titulo.fornecedor_id, set()) for p in pagamentos}
    juros = _juros_das_baixas(s, pagamentos)

    # 1. Um para um: agrupa por (conta, valor com sinal)
    grupos: dict[tuple[int, str], dict[str, list]] = {}
    for pg in pagamentos:
        ch = (pg.conta_bancaria_id, f"{_assinado(pg):.2f}")
        grupos.setdefault(ch, {"pg": [], "ex": []})["pg"].append(pg)
    for ex in extratos:
        ch = (ex.conta_bancaria_id, f"{Decimal(ex.valor):.2f}")
        grupos.setdefault(ch, {"pg": [], "ex": []})["ex"].append(ex)

    conciliados, ambiguos = 0, []
    extratos_usados: set[int] = set()
    pagamentos_usados: set[int] = set()
    em_duvida: set[int] = set()

    # 20/12/2026 (dono): o cartão de dúvida mostra valor e data DOS DOIS
    # lados, e o título abre a ficha (anexos, comprovante).
    def _pg_json(p):
        return {"pagamento_id": p.id, "titulo": p.parcela.titulo.numero_sp,
                "titulo_id": p.parcela.titulo.id, "valor": float(_no_banco(p)),
                "credor": credores.get(p.id, ""), "data": p.data_pagamento.isoformat()}

    def _ex_json(e):
        return {"extrato_id": e.id, "data": e.data_lancamento.isoformat(),
                "valor": float(e.valor),
                "historico": (e.historico or "")[:90], "nome": e.nome_contraparte}

    for (conta, valor), g in grupos.items():
        if not g["pg"] or not g["ex"]:
            continue
        pares, ambiguo = _resolver_grupo(g["pg"], g["ex"], credores, docs, apelidos)
        if ambiguo:
            ambiguos.append({
                "valor": abs(float(valor)), "conta_bancaria_id": conta,
                "pagamentos": [_pg_json(p) for p in g["pg"]],
                "extratos": [_ex_json(e) for e in g["ex"]],
                "sugestao": _sugerir(g["pg"], g["ex"], credores, docs, apelidos),
                "motivo": "mesmo valor e datas equivalentes — o nome no extrato não "
                          "distingue os pagamentos"})
            em_duvida.update(e.id for e in g["ex"])
            pagamentos_usados.update(p.id for p in g["pg"])
            continue
        for pg, ex, conf in pares:
            if conf < CONFIANCA_AUTO:
                ambiguos.append({
                    "valor": float(pg.valor_pago), "conta_bancaria_id": conta,
                    "pagamentos": [_pg_json(pg)], "extratos": [_ex_json(ex)],
                    # 21/12/2026: o par existe, mas o nome não confere — a
                    # caixinha NÃO vem marcada (o "Conciliar os marcados" não
                    # pode levar um par desses sem a pessoa olhar)
                    "nome_diverge": True,
                    "motivo": f"confiança baixa ({conf}) — nome no extrato diverge do credor"})
                em_duvida.add(ex.id)
                pagamentos_usados.add(pg.id)
                continue
            s.add(Conciliacao(
                pagamento_id=pg.id, extrato_id=ex.id, metodo="AUTOMATICA",
                confianca=conf, conciliado_por=(usuario.id if usuario else None)))
            if pg.id in juros:
                juros[pg.id].extrato_saida_id = ex.id
            extratos_usados.add(ex.id)
            pagamentos_usados.add(pg.id)
            conciliados += 1

    # 2. Movimentações, um para um
    restantes = [e for e in extratos if e.id not in extratos_usados and e.id not in em_duvida]
    movimentos = 0
    movs: list[dict] = []
    if restantes:
        inicio = min(e.data_lancamento for e in restantes) - timedelta(days=JANELA_DIAS)
        fim = max(e.data_lancamento for e in restantes) + timedelta(days=JANELA_DIAS)
        movs = _movimentacoes_livres(s, {e.conta_bancaria_id for e in restantes}, inicio, fim)
        # os juros/taxa que andam com uma baixa (pelo OMIE) não se casam sozinhos
        _com_baixa = {m.id for m in juros.values()}
        movs = [it for it in movs if it["mov"].id not in _com_baixa]
        usados_mov: set[int] = set()
        for ex in sorted(restantes, key=lambda e: (e.data_lancamento, e.id)):
            cands = [(abs((m["data"] - ex.data_lancamento).days), k) for k, m in enumerate(movs)
                     if k not in usados_mov and m["conta"] == ex.conta_bancaria_id
                     and abs(m["valor"] - Decimal(ex.valor)) <= Decimal("0.01")
                     and abs((m["data"] - ex.data_lancamento).days) <= 3]
            if not cands:
                continue
            k = min(cands)[1]
            _ligar_movimentacao(movs[k], ex)
            usados_mov.add(k)
            extratos_usados.add(ex.id)
            movimentos += 1
        movs = [m for k, m in enumerate(movs) if k not in usados_mov]

    # 3. Vários lançamentos numa linha só
    agrupados = 0
    restantes = [e for e in extratos if e.id not in extratos_usados and e.id not in em_duvida]
    livres_pg = [p for p in pagamentos if p.id not in pagamentos_usados]
    itens = ([{"tipo": "pg", "obj": p, "conta": p.conta_bancaria_id, "valor": _assinado(p),
               "data": p.data_pagamento, "credor": _normalizar(credores.get(p.id, ""))}
              for p in livres_pg]
             + [{"tipo": "mov", "obj": m, "conta": m["conta"], "valor": m["valor"],
                 "data": m["data"], "credor": ""} for m in movs])
    usados_itens: set[int] = set()
    for ex in sorted(restantes, key=lambda e: (e.data_lancamento, e.id)):
        valor_ex = Decimal(ex.valor)
        cands = [k for k, it in enumerate(itens)
                 if k not in usados_itens and it["conta"] == ex.conta_bancaria_id
                 and (it["valor"] > 0) == (valor_ex > 0)
                 and abs(it["valor"]) < abs(valor_ex)
                 and abs((it["data"] - ex.data_lancamento).days) <= GRUPO_JANELA_DIAS]
        if len(cands) < 2:
            continue
        cands.sort(key=lambda k: abs((itens[k]["data"] - ex.data_lancamento).days))
        cands = cands[:GRUPO_MAX_CANDIDATOS]
        cent = [int((itens[k]["valor"] * 100).to_integral_value()) for k in cands]
        alvo = int((valor_ex * 100).to_integral_value())
        solucoes = _subconjuntos_que_somam(cent, alvo)
        if not solucoes:
            continue
        if len(solucoes) > 1:
            # Dúvida: um conjunto do MESMO credor desempata (é o caso dos cinco
            # títulos de um fornecedor só); senão, vai para a pessoa decidir.
            mesmo = [c for c in solucoes if len({itens[cands[i]]["credor"] for i in c}) == 1
                     and itens[cands[c[0]]]["credor"]]
            if len(mesmo) != 1:
                ambiguos.append({
                    "valor": abs(float(valor_ex)), "conta_bancaria_id": ex.conta_bancaria_id,
                    "pagamentos": [_pg_json(itens[k]["obj"]) for k in cands if itens[k]["tipo"] == "pg"],
                    "extratos": [_ex_json(ex)], "grupo": True,
                    "motivo": "a soma de vários lançamentos do dia bate com esta linha "
                              "de mais de um jeito — escolha na linha (Resolver)"})
                em_duvida.add(ex.id)
                continue
            solucoes = mesmo
        for i in solucoes[0]:
            it = itens[cands[i]]
            usados_itens.add(cands[i])
            if it["tipo"] == "pg":
                s.add(Conciliacao(pagamento_id=it["obj"].id, extrato_id=ex.id,
                                  metodo="AUTOMATICA_GRUPO", confianca=Decimal("0.800"),
                                  conciliado_por=(usuario.id if usuario else None)))
                if it["obj"].id in juros:
                    juros[it["obj"].id].extrato_saida_id = ex.id
            else:
                _ligar_movimentacao(it["obj"], ex)
        extratos_usados.add(ex.id)
        agrupados += 1
    s.flush()

    # 4. Baixa + JUROS numa linha (21/12/2026). O dono, olhando as baixas "sem
    # par no banco": "eu estou vendo o comprovante, mas não conciliou por conta
    # de diferença nos juros". O banco debitou a parcela MAIS os juros, e a
    # baixa (do OMIE, quase sempre) ficou com o valor do título. Mesma conta,
    # até 5 dias, mesmo credor (CNPJ, nome aprendido ou nome parecido) e o
    # COMPROVANTE lido dizendo que saiu o valor da linha: concilia e lança a
    # diferença como JUROS_ATRASO. Só quando o par é ÚNICO dos dois lados.
    com_juros = 0
    usados_pg3 = {itens[k]["obj"].id for k in usados_itens if itens[k]["tipo"] == "pg"}
    livres4 = [p for p in livres_pg if p.id not in usados_pg3 and _assinado(p) < 0]
    linhas4 = [e for e in extratos if e.id not in extratos_usados and e.id not in em_duvida
               and Decimal(e.valor) < 0]
    if livres4 and linhas4:
        # ⚑ 21/12/2026 — sem régua de 10%. O dono: "os comprovantes têm a
        # informação de juros e acréscimos, portanto não precisa dessa régua".
        # A prova é o COMPROVANTE: o total que ele diz que saiu tem de ser o da
        # linha do banco. Os juros do OMIE e do Pipefy já chegam lançados e
        # casam na 1ª passada; aqui fica só a baixa cujo comprovante foi lido.
        total_lido = {}
        if _tabela_existe_conc(s, "comprovantes_lidos"):
            for pid, v in s.execute(text(
                    "SELECT DISTINCT ON (pagamento_id) pagamento_id, valor FROM comprovantes_lidos "
                    "WHERE pagamento_id = ANY(:i) AND valor IS NOT NULL "
                    "ORDER BY pagamento_id, id DESC"), {"i": [p.id for p in livres4]}).all():
                total_lido[pid] = Decimal(v)
        por_conta: dict[int, list] = {}
        for e in linhas4:
            por_conta.setdefault(e.conta_bancaria_id, []).append(e)
        pares4 = []
        for p in livres4:
            base = _no_banco(p)
            for e in por_conta.get(p.conta_bancaria_id, []):
                dif = abs(Decimal(e.valor)) - base
                if dif <= Decimal("0.01"):
                    continue
                if p.id not in total_lido or abs(total_lido[p.id] - abs(Decimal(e.valor))) > Decimal("0.01"):
                    continue
                if abs((e.data_lancamento - p.data_pagamento).days) > JANELA_DIAS:
                    continue
                credor = credores.get(p.id, "")
                if not (_mesmo_documento(e, docs.get(p.id, ""))
                        or _chave_nome(e.nome_contraparte) in apelidos.get(p.id, set())
                        or _semelhanca_nome(e.nome_contraparte, credor) >= 0.6):
                    continue
                pares4.append((p, e, dif))
        n_pg: dict[int, int] = {}
        n_ex: dict[int, int] = {}
        for p, e, _d in pares4:
            n_pg[p.id] = n_pg.get(p.id, 0) + 1
            n_ex[e.id] = n_ex.get(e.id, 0) + 1
        for p, e, dif in pares4:
            if n_pg[p.id] != 1 or n_ex[e.id] != 1 or p.id in juros:
                continue
            try:
                with s.begin_nested():
                    conciliar_com_juros(s, p, e, dif, usuario, metodo="AUTOMATICA_JUROS")
            except ErroValidacao:
                continue          # sem obra para os juros: fica para a pessoa
            extratos_usados.add(e.id)
            pagamentos_usados.add(p.id)
            com_juros += 1
        s.flush()

    # 5. BEEVALE: o banco debita o valor da SP MAIS 1,5% (21/12/2026). O dono,
    # com um Pix de R$ 3.538,29 à Beevale "sem título": "esse título tem SP,
    # tem baixa no OMIE, mas aparece sem título no ERP". É a taxa: 3.538,29 ÷
    # 1,015 = 3.486,00, o valor da SP. O Análise de SPs já tinha esta regra
    # (08/10/2026); o ERP não. Linha da Beevale + baixa da mesma conta no
    # valor ÷ 1,015, até 5 dias, par único dos dois lados → concilia e lança
    # a diferença como TARIFA (taxa da Beevale), na obra do título.
    com_taxa = 0
    linhas5 = [e for e in extratos if e.id not in extratos_usados and e.id not in em_duvida
               and Decimal(e.valor) < 0 and e_beevale(f"{e.historico or ''} {e.nome_contraparte or ''}")]
    livres5 = [p for p in livres_pg if p.id not in pagamentos_usados and p.id not in usados_pg3
               and _assinado(p) < 0]
    if linhas5 and livres5:
        pares5 = []
        for e in linhas5:
            alvos = valores_sem_acrescimo_beevale(abs(Decimal(e.valor)))
            for p in livres5:
                if p.conta_bancaria_id != e.conta_bancaria_id or _no_banco(p) not in alvos:
                    continue
                if abs((e.data_lancamento - p.data_pagamento).days) > JANELA_DIAS:
                    continue
                pares5.append((p, e))
        n_pg5: dict[int, int] = {}
        n_ex5: dict[int, int] = {}
        for p, e in pares5:
            n_pg5[p.id] = n_pg5.get(p.id, 0) + 1
            n_ex5[e.id] = n_ex5.get(e.id, 0) + 1
        for p, e in pares5:
            if n_pg5[p.id] != 1 or n_ex5[e.id] != 1:
                continue
            taxa = (abs(Decimal(e.valor)) - _no_banco(p)).quantize(Decimal("0.01"))
            try:
                with s.begin_nested():
                    conciliar_com_juros(s, p, e, taxa, usuario, metodo="AUTOMATICA_BEEVALE",
                                        tipo="TARIFA")
            except ErroValidacao:
                continue          # sem obra para a taxa: fica para a pessoa
            extratos_usados.add(e.id)
            pagamentos_usados.add(p.id)
            com_taxa += 1
        s.flush()

    # sobras: o que passou pelo banco e não casou com nada do ERP
    sobras = []
    for ex in extratos:
        if ex.id in extratos_usados or ex.id in em_duvida:
            continue
        if Decimal(ex.valor) > 0:
            continue          # entradas soltas têm lista própria
        tipo = classificar_extrato(ex.historico or "", ex.nome_contraparte or "")
        sobras.append({
            "extrato_id": ex.id, "data": ex.data_lancamento.isoformat(),
            "valor": float(ex.valor), "historico": (ex.historico or "")[:120],
            "nome": ex.nome_contraparte, "classificacao": tipo,
            "sugestao": _sugestao(tipo)})

    if conciliados or movimentos or agrupados or com_juros or com_taxa:
        registrar_evento(s, "conciliacao", 0, "AUTOMATICA", {
            "conciliados": conciliados, "movimentacoes": movimentos,
            "agrupados": agrupados, "com_juros": com_juros, "beevale": com_taxa,
            "ambiguos": len(ambiguos),
            "sobras": len(sobras)}, usuario.id if usuario else None)
    return {"conciliados": conciliados, "movimentacoes": movimentos,
            "agrupados": agrupados, "com_juros": com_juros, "beevale": com_taxa,
            "ambiguos": ambiguos, "sobras": sobras,
            "pagamentos_analisados": len(pagamentos), "extratos_analisados": len(extratos)}


def _sugestao(tipo: Optional[str]) -> str:
    return {
        "TARIFA": "Tarifa bancária — lançar na conta 6.2.01 (tarifas e IOF).",
        "IOF": "IOF — conta 6.2.01.",
        "JUROS_BANCARIOS": "Juros bancários — conta 6.1.01.",
        "RENDIMENTO": "Rendimento de aplicação — entrada, conta 1.3.01.",
        "TRANSFERENCIA_PROPRIA": "Movimentação entre contas próprias — conta 9.1.01 "
                                 "(não é despesa).",
        "IMPOSTO": "Tributo pago sem título lançado — verifique a guia e lance no grupo 2.",
        "SALARIO": "Folha paga sem título lançado — verifique o lançamento da folha.",
        "NEUTRA": "Parece devolução, estorno ou ressarcimento — registre como movimentação "
                  "NEUTRA e ligue à contraparte: o par se anula e some dos relatórios.",
    }.get(tipo or "", "Saiu do banco sem título correspondente — investigar.")


def conciliar_com_juros(s: Session, pg: Pagamento, ex: Extrato, juros: Decimal,
                        usuario: Optional[Usuario], *, metodo: str = "MANUAL",
                        observacao: str = "", tipo: str = "JUROS_ATRASO") -> dict[str, Any]:
    """Liga a baixa à linha do banco e lança a diferença (a linha é MAIOR) como
    juros por atraso, na obra do título e na mesma linha — a linha fecha.
    `tipo="TARIFA"`: a diferença é a taxa da Beevale (1,5% por cima)."""
    from app.apps.erp.core.titulos import receber
    t = pg.parcela.titulo
    rateios = sorted(t.rateios or [], key=lambda r: Decimal(r.valor), reverse=True)
    obra_id = rateios[0].obra_id if rateios else None
    if obra_id is None:
        raise ErroValidacao(f"{t.numero_sp} não tem obra: a diferença ({_brl(juros)}) ficaria sem "
                            "centro de custo. Acerte o rateio do título antes.")
    c = Conciliacao(pagamento_id=pg.id, extrato_id=ex.id, metodo=metodo,
                    confianca=Decimal("0.850") if metodo != "MANUAL" else None,
                    conciliado_por=(usuario.id if usuario else None))
    s.add(c)
    mov = receber.criar_movimentacao(s, {
        "tipo": tipo, "valor": str(juros),
        "data_movimento": ex.data_lancamento.isoformat(),
        "conta_origem_id": ex.conta_bancaria_id, "obra_id": obra_id,
        "contraparte": t.fornecedor.razao_social if t.fornecedor else None,
        "descricao": (f"Taxa da Beevale (1,5%) — SP {t.numero_sp}" if tipo == "TARIFA" else
                      f"Juros/multa por atraso — SP {t.numero_sp} (diferença na conciliação)"),
        "extrato_saida_id": ex.id}, usuario)
    s.flush()
    registrar_evento(s, "conciliacao", c.id, "COM_JUROS", {
        "pagamento_id": pg.id, "extrato_id": ex.id, "titulo": t.numero_sp,
        "juros": str(juros), "movimentacao_id": mov.id, "metodo": metodo,
        "observacao": observacao}, usuario.id if usuario else None)
    return {"titulo": t.numero_sp, "juros": float(juros), "movimentacao_id": mov.id}


def conciliar_manual_com_juros(s: Session, pagamento_id: int, extrato_id: int,
                               usuario: Usuario, observacao: str = "") -> dict[str, Any]:
    """A mesma coisa, pela tela: a pessoa viu a linha maior e confirmou juros."""
    pg = s.get(Pagamento, pagamento_id, options=[
        selectinload(Pagamento.parcela).selectinload(Parcela.titulo).selectinload(Titulo.rateios)])
    ex = s.get(Extrato, extrato_id)
    if pg is None or ex is None:
        raise ErroValidacao("Pagamento ou lançamento do extrato inexistente.")
    if ex.conta_bancaria_id != pg.conta_bancaria_id:
        raise ErroValidacao("A linha do extrato é de outra conta bancária, não da conta da baixa.")
    _travar_contas(s, [ex.conta_bancaria_id])
    if s.scalar(select(Conciliacao.id).where(Conciliacao.pagamento_id == pg.id,
                                             Conciliacao.desfeita_em.is_(None))):
        raise ErroValidacao("Este pagamento já está conciliado. Atualize a tela.")
    if abs(explicado_por_linha(s, [ex.id]).get(ex.id, Decimal("0"))) > Decimal("0.01"):
        raise ErroValidacao("Esta linha já tem lançamentos ligados — use Resolver para completá-la.")
    _juros_das_baixas(s, [pg])
    _marcar_sinal([pg])
    if Decimal(ex.valor) >= 0 or _assinado(pg) >= 0:
        raise ErroValidacao("Juros só se lança em SAÍDA (pagamento a fornecedor).")
    dif = (abs(Decimal(ex.valor)) - _no_banco(pg)).quantize(Decimal("0.01"))
    if dif <= Decimal("0.01"):
        raise ErroValidacao("A linha não é maior que a baixa — não há juros a lançar.")
    if dif > _no_banco(pg):
        raise ErroValidacao(f"A diferença ({_brl(dif)}) é maior que a própria baixa — isso não "
                            "é juros. Confira se a linha não paga outros títulos junto.")
    return conciliar_com_juros(s, pg, ex, dif, usuario, observacao=observacao)


def conciliar_manual(s: Session, pagamento_id: int, extrato_id: int,
                     usuario: Usuario, observacao: str = "") -> Conciliacao:
    """Liga UM pagamento a uma linha. Desde 18/12/2026 a linha pode receber
    vários (pagamento agrupado): o pagamento só precisa CABER no que falta
    nela. Quando ele é a linha inteira, é o casamento de sempre."""
    pg = s.get(Pagamento, pagamento_id, options=[
        selectinload(Pagamento.parcela).selectinload(Parcela.titulo)])
    ex = s.get(Extrato, extrato_id)
    if pg is None or ex is None:
        raise ErroValidacao("Pagamento ou lançamento do extrato inexistente.")

    # A linha do banco X só comprova pagamento SAÍDO do banco X. A tela já só
    # oferece candidatos da mesma conta, mas a regra tem de estar aqui — quem
    # grava é esta função, e listagem não é trava. Achado em 11/09/2026.
    if ex.conta_bancaria_id != pg.conta_bancaria_id:
        raise ErroValidacao(
            "A linha do extrato é de outra conta bancária, não da conta de onde "
            "este pagamento saiu. Conciliação entre contas diferentes não prova "
            "nada — confira a conta antes de casar.")
    _travar_contas(s, [ex.conta_bancaria_id])
    juros = _juros_das_baixas(s, [pg])
    _marcar_sinal([pg])

    ja_pg = s.scalar(select(Conciliacao.id).where(
        Conciliacao.pagamento_id == pg.id, Conciliacao.desfeita_em.is_(None)))
    if ja_pg:
        raise ErroValidacao(
            "Este pagamento já está conciliado com uma linha do extrato. "
            "Atualize a tela para ver o casamento que já existe.")

    falta = falta_na_linha(s, ex)
    valor = _assinado(pg)
    if abs(falta) <= Decimal("0.01"):
        raise ErroValidacao(
            "Esta linha do extrato já está conciliada por inteiro. "
            "Atualize a tela; se o casamento anterior está errado, desfaça-o antes.")
    if (valor > 0) != (falta > 0):
        raise ErroValidacao("A linha é uma " + ("entrada" if falta > 0 else "saída")
                            + " e este lançamento é o contrário — não se casam.")
    if abs(valor) > abs(falta) + Decimal("0.01"):
        raise ErroValidacao(
            f"Não cabe: falta explicar {_brl(abs(falta))} nesta linha e o pagamento é de "
            f"{_brl(abs(valor))}. Ajuste o título antes de conciliar.")

    c = Conciliacao(pagamento_id=pg.id, extrato_id=ex.id, metodo="MANUAL",
                    conciliado_por=usuario.id)
    s.add(c)
    if pg.id in juros:
        juros[pg.id].extrato_saida_id = ex.id
    s.flush()
    registrar_evento(s, "conciliacao", c.id, "MANUAL",
                     {"pagamento_id": pg.id, "extrato_id": ex.id,
                      "falta_depois": str(abs(falta - valor)),
                      "observacao": observacao}, usuario.id)
    return c


def painel(s: Session, conta_bancaria_id: Optional[int] = None) -> dict[str, Any]:
    """Estado da conciliação: quanto está casado, quanto falta."""
    ja_pg = select(Conciliacao.pagamento_id).where(Conciliacao.desfeita_em.is_(None))
    ja_ex = select(Conciliacao.extrato_id).where(Conciliacao.desfeita_em.is_(None))

    q_pg = select(Pagamento).where(Pagamento.estorna_pagamento_id.is_(None))
    q_ex = select(Extrato)
    if conta_bancaria_id:
        q_pg = q_pg.where(Pagamento.conta_bancaria_id == conta_bancaria_id)
        q_ex = q_ex.where(Extrato.conta_bancaria_id == conta_bancaria_id)
    pagamentos = list(s.scalars(q_pg).all())
    extratos = list(s.scalars(q_ex).all())
    ids_pg = set(s.scalars(ja_pg).all())
    explicado = explicado_por_linha(s, [e.id for e in extratos])
    ids_ex = {e.id for e in extratos
              if abs(Decimal(e.valor) - explicado.get(e.id, Decimal("0"))) <= Decimal("0.01")}

    return {
        "pagamentos_total": len(pagamentos),
        "pagamentos_conciliados": sum(1 for p in pagamentos if p.id in ids_pg),
        "pagamentos_valor": float(sum(Decimal(p.valor_pago) for p in pagamentos)),
        "pagamentos_pendentes_valor": float(
            sum(Decimal(p.valor_pago) for p in pagamentos if p.id not in ids_pg)),
        "extratos_total": len(extratos),
        "extratos_conciliados": sum(1 for e in extratos if e.id in ids_ex),
        "saidas_nao_conciliadas": sum(1 for e in extratos
                                      if e.id not in ids_ex and Decimal(e.valor) < 0),
        "entradas_nao_conciliadas": sum(1 for e in extratos
                                        if e.id not in ids_ex and Decimal(e.valor) > 0),
    }


def extrato_detalhado(s: Session, conta_bancaria_id: Optional[int] = None,
                      situacao: str = "todos", limite: int = 800,
                      filtros: Optional[dict] = None) -> list[dict[str, Any]]:
    """O extrato linha a linha com a situação de cada lançamento — é o que a
    tela de conciliação mostra: conciliado, movimentação, PARCIAL (parte da
    linha explicada, parte não) ou sem título.

    Cada linha traz as suas PARTES (18/12/2026): uma linha pode comprovar
    vários pagamentos (os cinco títulos pagos num Pix só) ou se dividir entre
    recebimento e movimentação (a entrada de um milhão)."""
    from app.apps.erp.db.models.financeiro import Movimentacao

    q = select(Extrato).order_by(Extrato.data_lancamento.desc(), Extrato.id.desc())
    if conta_bancaria_id:
        q = q.where(Extrato.conta_bancaria_id == conta_bancaria_id)
    if filtros:
        # o recorte da tela (período, valor, sentido, busca) — 21/12/2026
        from sqlalchemy import text as _t
        from app.apps.erp.core.pagamentos.conciliacao_gestao import onde_do_recorte
        onde, par = onde_do_recorte(filtros, prefixo="extratos.")
        q = q.where(_t(onde).bindparams(**par))
    extratos = list(s.scalars(q.limit(limite)).all())
    if not extratos:
        return []

    ids = [e.id for e in extratos]
    concs: dict[int, list] = {}
    for c in s.scalars(select(Conciliacao).where(Conciliacao.extrato_id.in_(ids),
                                                 Conciliacao.desfeita_em.is_(None))).all():
        concs.setdefault(c.extrato_id, []).append(c)
    pagamentos = {p.id: p for p in s.scalars(
        select(Pagamento).where(Pagamento.id.in_(
            [c.pagamento_id for cs in concs.values() for c in cs] or [0]))
        .options(selectinload(Pagamento.parcela).selectinload(Parcela.titulo)
                 .selectinload(Titulo.fornecedor))).all()}
    movs_por_extrato: dict[int, list] = {}
    for m in s.scalars(select(Movimentacao).where(
            Movimentacao.extrato_saida_id.in_(ids) | Movimentacao.extrato_entrada_id.in_(ids))).all():
        if m.extrato_saida_id in ids:
            movs_por_extrato.setdefault(m.extrato_saida_id, []).append((m, -Decimal(m.valor)))
        if m.extrato_entrada_id in ids:
            movs_por_extrato.setdefault(m.extrato_entrada_id, []).append((m, Decimal(m.valor)))
    contas = {c.id: c.descricao for c in s.scalars(select(ContaBancaria)).all()}
    # juros da baixa por comprovante: saem na mesma linha do pagamento
    juros = {pid: m for pid, m in _juros_das_baixas(s, list(pagamentos.values())).items()
             if m.extrato_saida_id is None}

    linhas = []
    for e in extratos:
        partes, explicado = [], Decimal("0")
        for c in concs.get(e.id, []):
            pg = pagamentos.get(c.pagamento_id)
            t = pg.parcela.titulo if pg else None
            receber = t is not None and str(getattr(t.especie, "value", t.especie)) == "RECEBER"
            v = Decimal(pg.valor_pago) if pg else Decimal("0")
            if pg and pg.id in juros:
                v += Decimal(juros[pg.id].valor)
            v = v if receber else -v
            explicado += v
            partes.append({"tipo": "PAGAMENTO", "conciliacao_id": c.id,
                           "pagamento_id": c.pagamento_id, "valor": float(v),
                           "titulo": t.numero_sp if t else None,
                           "titulo_id": t.id if t else None,
                           "comprovante_anexo_id": pg.comprovante_anexo_id if pg else None,
                           "credor": (t.fornecedor.razao_social if t and t.fornecedor else None),
                           "metodo": c.metodo,
                           "confianca": float(c.confianca or 0) or None})
        for m, v in movs_por_extrato.get(e.id, []):
            explicado += v
            partes.append({"tipo": "MOVIMENTACAO", "movimentacao_id": m.id, "valor": float(v),
                           "mov_tipo": m.tipo, "descricao": m.descricao})
        falta = (Decimal(e.valor) - explicado).quantize(Decimal("0.01"))
        so_pg = [p for p in partes if p["tipo"] == "PAGAMENTO"]
        if not partes:
            estado = "SEM_TITULO"
            detalhe = {"classificacao": classificar_extrato(e.historico or "",
                                                            e.nome_contraparte or "")}
            detalhe["sugestao"] = _sugestao(detalhe["classificacao"])
        elif abs(falta) > Decimal("0.01"):
            estado, detalhe = "PARCIAL", {}
        elif so_pg:
            estado = "CONCILIADO"
            p0 = so_pg[0]
            detalhe = {"titulo": p0["titulo"] if len(so_pg) == 1 else f"{len(so_pg)} títulos",
                       "titulo_id": p0["titulo_id"] if len(so_pg) == 1 else None,
                       "comprovante_anexo_id": p0["comprovante_anexo_id"] if len(so_pg) == 1 else None,
                       "credor": p0["credor"], "metodo": p0["metodo"],
                       "confianca": p0["confianca"]}
        else:
            m0 = partes[0]
            estado = "MOVIMENTACAO"
            detalhe = {"movimentacao_id": m0["movimentacao_id"], "tipo": m0["mov_tipo"],
                       "descricao": m0["descricao"] if len(partes) == 1
                       else f"{len(partes)} movimentações"}
        detalhe["partes"] = partes
        detalhe["falta"] = float(falta)
        if situacao != "todos" and situacao.upper() != estado:
            continue
        linhas.append({
            "extrato_id": e.id, "conta": contas.get(e.conta_bancaria_id, "—"),
            "conta_id": e.conta_bancaria_id,
            "data": e.data_lancamento.isoformat(), "valor": float(e.valor),
            "entrada": float(e.valor) > 0,
            "historico": e.historico or "", "nome": e.nome_contraparte,
            "documento": e.documento, "estado": estado, "detalhe": detalhe,
        })
    # 20/12/2026: o clipe na linha diz se o título tem anexo — UMA consulta
    # para a página toda, só a contagem (o conteúdo do arquivo não é lido).
    tids = {l["detalhe"].get("titulo_id") for l in linhas if l["detalhe"].get("titulo_id")}
    if tids:
        from sqlalchemy import text
        n = dict(s.execute(text(
            "SELECT entidade_id, count(*) FROM anexos WHERE entidade_tipo = 'titulo' "
            "AND entidade_id = ANY(:ids) GROUP BY entidade_id"), {"ids": list(tids)}).all())
        for l in linhas:
            tid = l["detalhe"].get("titulo_id")
            if tid:
                l["detalhe"]["anexos"] = int(n.get(tid, 0))
    _pistas_sem_titulo(s, linhas)
    return linhas


# ⚑ 21/12/2026 — "SEM TÍTULO" NÃO QUER DIZER QUE NÃO EXISTE. O dono perguntou se
# a linha sem título é a que não tem nada no sistema. Não necessariamente: quer
# dizer que nenhuma BAIXA está ligada a ela. A SP pode existir e estar em
# aberto (falta a baixa), ou baixada com data, conta ou valor que não casou.
# Aqui se procura, para cada saída sem título da página, a SP com o mesmo
# valor — duas consultas para a página toda — e a tela diz qual é o caso.
def _pistas_sem_titulo(s: Session, linhas: list[dict]) -> None:
    from sqlalchemy import text
    alvo = [l for l in linhas if l["estado"] == "SEM_TITULO" and l["valor"] < 0]
    if not alvo:
        return
    # Linha da Beevale procura também o valor ÷ 1,015 (a taxa de 1,5% vem por cima)
    def _valores(l):
        v = Decimal(str(abs(l["valor"]))).quantize(Decimal("0.01"))
        bee = e_beevale(f"{l['historico']} {l['nome'] or ''}")
        return [(v, False)] + ([(x, True) for x in valores_sem_acrescimo_beevale(v)] if bee else [])
    vals = sorted({v for l in alvo for v, _b in _valores(l)})
    abertas = s.execute(text("""
        SELECT pa.valor, t.id, t.numero_sp, coalesce(f.razao_social, ''), coalesce(f.cnpj_cpf, ''),
               pa.vencimento
          FROM parcelas pa JOIN titulos t ON t.id = pa.titulo_id
          LEFT JOIN fornecedores f ON f.id = t.fornecedor_id
         WHERE pa.status IN ('ABERTA', 'AGENDADA') AND t.especie = 'PAGAR'
           AND t.status NOT IN ('CANCELADO', 'ESTORNADO', 'RASCUNHO')
           AND pa.valor = ANY(:v)
         LIMIT 400"""), {"v": vals}).all()
    soltas = s.execute(text("""
        SELECT pg.valor_pago, t.id, t.numero_sp, coalesce(f.razao_social, ''), coalesce(f.cnpj_cpf, ''),
               pg.data_pagamento, pg.conta_bancaria_id
          FROM pagamentos pg JOIN parcelas pa ON pa.id = pg.parcela_id
          JOIN titulos t ON t.id = pa.titulo_id
          LEFT JOIN fornecedores f ON f.id = t.fornecedor_id
         WHERE pg.estorna_pagamento_id IS NULL AND pg.valor_pago = ANY(:v)
           AND NOT EXISTS (SELECT 1 FROM conciliacoes c
                            WHERE c.pagamento_id = pg.id AND c.desfeita_em IS NULL)
         LIMIT 400"""), {"v": vals}).all()
    por_valor: dict[Decimal, list] = {}
    for v, tid, sp, nome, doc, venc in abertas:
        por_valor.setdefault(Decimal(v), []).append(
            {"tipo": "ABERTA", "titulo_id": tid, "numero_sp": sp, "credor": nome,
             "doc": doc, "data": venc})
    for v, tid, sp, nome, doc, quando, conta in soltas:
        por_valor.setdefault(Decimal(v), []).append(
            {"tipo": "BAIXA_SOLTA", "titulo_id": tid, "numero_sp": sp, "credor": nome,
             "doc": doc, "data": quando, "conta_id": conta})
    for l in alvo:
        cands = [{**c, "beevale": bee} for v, bee in _valores(l) for c in por_valor.get(v, [])]
        if not cands:
            continue
        falsa = Extrato(historico=l["historico"], nome_contraparte=l["nome"])
        dia = date.fromisoformat(l["data"])

        def nota(c):
            mesmo = _mesmo_documento(falsa, c["doc"])
            sim = _semelhanca_nome(l["nome"], c["credor"])
            return (0 if mesmo else 1, -sim, abs((c["data"] - dia).days) if c["data"] else 999)
        melhores = sorted(cands, key=nota)[:3]
        l["detalhe"]["pistas"] = [{
            "tipo": c["tipo"], "titulo_id": c["titulo_id"], "numero_sp": c["numero_sp"],
            "credor": c["credor"], "data": c["data"].isoformat() if c["data"] else None,
            "mesmo_documento": _mesmo_documento(falsa, c["doc"]),
            "outra_conta": c["tipo"] == "BAIXA_SOLTA" and c.get("conta_id") != l["conta_id"],
            "beevale": c["beevale"],
        } for c in melhores]


def candidatos_para_extrato(s: Session, extrato_id: int,
                            janela_dias: int = 10) -> list[dict[str, Any]]:
    """Pagamentos/recebimentos ainda não conciliados que combinam com a linha
    do extrato — usado quando o financeiro concilia à mão."""
    e = s.get(Extrato, extrato_id)
    if e is None:
        raise ErroValidacao("Lançamento do extrato não encontrado.")
    ja = select(Conciliacao.pagamento_id).where(Conciliacao.desfeita_em.is_(None))
    alvo = abs(falta_na_linha(s, e))
    inicio = e.data_lancamento - timedelta(days=janela_dias)
    fim = e.data_lancamento + timedelta(days=janela_dias)
    pgs = s.scalars(select(Pagamento).where(
        Pagamento.id.not_in(ja),
        Pagamento.conta_bancaria_id == e.conta_bancaria_id,
        Pagamento.data_pagamento.between(inicio, fim))
        .options(selectinload(Pagamento.parcela).selectinload(Parcela.titulo)
                 .selectinload(Titulo.fornecedor))).all()
    _juros_das_baixas(s, list(pgs))
    _marcar_sinal(list(pgs))
    saida = []
    for pg in pgs:
        t = pg.parcela.titulo
        if (_assinado(pg) > 0) != (Decimal(e.valor) > 0):
            continue                   # entrada com entrada, saída com saída
        dif = (_no_banco(pg) - alvo).quantize(Decimal("0.01"))
        saida.append({
            "pagamento_id": pg.id, "titulo": t.numero_sp,
            "credor": t.fornecedor.razao_social if t.fornecedor else "", "descricao": t.descricao,
            "valor": float(pg.valor_pago), "data": pg.data_pagamento.isoformat(),
            "diferenca": float(dif), "valor_confere": abs(dif) <= Decimal("0.01"),
            "cabe": _no_banco(pg) <= alvo + Decimal("0.01"),
            "no_banco": float(_no_banco(pg)),
            "dias": abs((pg.data_pagamento - e.data_lancamento).days),
            "semelhanca_nome": round(
                _semelhanca_nome(e.nome_contraparte,
                                 t.fornecedor.razao_social if t.fornecedor else ""), 2),
        })
    saida.sort(key=lambda x: (not x["valor_confere"], x["dias"], -x["semelhanca_nome"]))
    return saida


# ---------------------------------------------------------------------------
# ⚑ 20/12/2026 — A DEVOLUÇÃO PROCURA O PAGAMENTO QUE ELA DESFAZ.
# O dono, vendo "DEVOLUCAO PIX-PIX_CRED 16988607000161 MaxMilhas" sem título:
# "uma devolução dessa eu tenho que associar a alguma coisa para neutralizar a
# saída (…) o sistema tem que buscar essa associação." O banco escreve o MESMO
# CNPJ na saída (DEB 169…) e na volta (CRED 169…): é a pista mais forte. Valor
# igual e data anterior completam. Só SUGERE — quem decide é a pessoa, porque
# a devolução mexe no custo do título (vai para 9.1.04).
# ---------------------------------------------------------------------------
JANELA_DEVOLUCAO_DIAS = 120


def _documentos(txt: str) -> set[str]:
    return set(re.findall(r"(?<!\d)(\d{11}|\d{14})(?!\d)", txt or ""))


def origem_da_devolucao(s: Session, extrato_id: int) -> list[dict[str, Any]]:
    """Saídas da mesma conta que esta ENTRADA pode estar devolvendo, da mais
    provável para a menos: mesmo CPF/CNPJ no histórico, mesmo valor, mais perto."""
    ex = s.get(Extrato, extrato_id)
    if ex is None:
        raise ErroValidacao("Lançamento do extrato não encontrado.")
    valor = Decimal(ex.valor)
    if valor <= 0:
        return []
    docs = _documentos(f"{ex.historico or ''} {ex.nome_contraparte or ''}")
    saidas = list(s.scalars(select(Extrato).where(
        Extrato.conta_bancaria_id == ex.conta_bancaria_id,
        Extrato.valor <= -valor + Decimal("0.001"),
        Extrato.data_lancamento <= ex.data_lancamento,
        Extrato.data_lancamento >= ex.data_lancamento - timedelta(days=JANELA_DEVOLUCAO_DIAS),
    )).all())
    cands = []
    for sd in saidas:
        if sd.id == ex.id or Decimal(sd.valor) >= 0:
            continue
        mesmo_doc = bool(docs & _documentos(f"{sd.historico or ''} {sd.nome_contraparte or ''}"))
        mesmo_valor = abs(Decimal(sd.valor) + valor) <= Decimal("0.01")
        sim = _semelhanca_nome(ex.nome_contraparte, sd.nome_contraparte)
        if not (mesmo_doc or (mesmo_valor and sim >= 0.6)):
            continue
        dias = (ex.data_lancamento - sd.data_lancamento).days
        nota = (3 if mesmo_doc else 0) + (2 if mesmo_valor else 0) + sim - dias / 365
        cands.append((nota, sd, mesmo_doc, mesmo_valor))
    cands.sort(key=lambda x: -x[0])
    cands = cands[:8]
    if not cands:
        return []

    ids = [sd.id for _n, sd, _d, _v in cands]
    concs = {}
    for c in s.scalars(select(Conciliacao).where(
            Conciliacao.extrato_id.in_(ids), Conciliacao.desfeita_em.is_(None))):
        concs.setdefault(c.extrato_id, []).append(c)
    pgs = {p.id: p for p in s.scalars(select(Pagamento).where(
        Pagamento.id.in_([c.pagamento_id for cs in concs.values() for c in cs]))
        .options(selectinload(Pagamento.parcela).selectinload(Parcela.titulo)
                 .selectinload(Titulo.fornecedor)))} if concs else {}
    explicado = explicado_por_linha(s, ids)
    saida = []
    for _n, sd, mesmo_doc, mesmo_valor in cands:
        titulos = []
        for c in concs.get(sd.id, []):
            pg = pgs.get(c.pagamento_id)
            if pg is None:
                continue
            t = pg.parcela.titulo
            titulos.append({"titulo_id": t.id, "numero_sp": t.numero_sp,
                            "credor": t.fornecedor.razao_social if t.fornecedor else "",
                            "status": getattr(t.status, "value", str(t.status)),
                            "do_omie": t.origem == "OMIE_SINCRONIA"})
        saida.append({
            "extrato_id": sd.id, "data": sd.data_lancamento.isoformat(),
            "valor": float(sd.valor), "historico": (sd.historico or "")[:120],
            "mesmo_documento": mesmo_doc, "mesmo_valor": mesmo_valor,
            "titulos": titulos,
            "situacao": ("TITULO" if titulos else
                         "MOVIMENTACAO" if sd.id in explicado else "SEM_TITULO")})
    return saida
