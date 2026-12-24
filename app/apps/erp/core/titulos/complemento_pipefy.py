"""Completar os títulos do ERP com o que só o card do Pipefy tem.

⚑ 21/12/2026 — o dono, depois de ver baixas que não conciliavam por causa dos
juros: *"essas informações elas têm no Pipefy (…) a fase realizar pagamento,
e lá tem o comprovante, tem o valor total pago, tem o total em acréscimos (…)
essa sincronia [do OMIE] está pobre. Tem que complementar com a sincronia do
Pipe (…) busca algum anexo que não tenha vindo ainda, bota o comprovante
também se não tiver vindo ainda, ajusta a descrição da despesa se não tiver
completa, e outras informações, número de nota e etc, para ficar tudo 100%
(…) fazer em lote."*

O QUE COMPLETA, e só se estiver faltando — nada que o ERP já tenha é
sobrescrito:
  · a DESCRIÇÃO, quando a do ERP está vazia, é a genérica da sincronia
    ("… (OMIE)") ou é um pedaço da do card;
  · o NÚMERO DA NOTA, acrescentado à lista do título;
  · os ANEXOS que ainda não vieram, e o COMPROVANTE — que passa a ser o do
    pagamento que não tinha;
  · os JUROS: "Total em acréscimos" do card (ou "Valor total pago" menos as
    baixas) que nenhuma tarifa ou juros do ERP já explica viram uma
    movimentação "Juros e multa por atraso", ligada ao comprovante — é assim
    que a conciliação soma baixa + juros e casa com a linha do banco.

O CUSTO, contado antes de escrever (regra do CLAUDE.md): os cards vêm em
LOTES de 25 por chamada ao Pipefy — 500 títulos = 20 chamadas, não 500. Cada
arquivo que ainda não veio é UMA ida ao lugar onde ele mora (Pipefy, Dropbox
ou Drive); o que já veio fica anotado e não é baixado de novo. Nenhuma
leitura de planilha.

QUEM ENTRA NA RODADA (até `POR_RODADA` títulos), nesta ordem:
  1. título com card no Pipefy que nunca foi lido aqui;
  2. título que ganhou baixa depois da última leitura (o comprovante e os
     juros só existem depois do pagamento);
  3. título com baixa sem comprovante, relido no máximo uma vez por dia e
     por até `MAX_VEZES` dias — depois disso, o Pipefy não vai ter mesmo.
"""
from __future__ import annotations

import logging
import re
import unicodedata
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

POR_RODADA = 500                 # 21/12/2026, dono: "pode subir pra 500" — 20 chamadas por rodada
LOTE_DE_CARDS = 25      # um pedido ao Pipefy; os arquivos destes são baixados antes do próximo
MAX_VEZES = 10
# Juros maiores que isto, em relação às baixas, não são lançados sozinhos:
# viram aviso. Um "valor total pago" digitado errado no card não pode virar
# despesa de juros sem ninguém olhar.
TETO_JUROS = Decimal("0.50")
_CENT = Decimal("0.01")


def disponivel(s: Session) -> bool:
    """A migração 155 foi aplicada? Sem ela, o complemento não roda."""
    return s.execute(text(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() "
        "AND table_name = 'pipefy_complemento'")).first() is not None


# ---------------------------------------------------------------------------
# A leitura do card
# ---------------------------------------------------------------------------
def _sem_acento(t: Any) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", str(t or ""))
                   if not unicodedata.combining(c)).lower().strip()


def _campos(card: dict[str, Any]) -> list[tuple[str, str, str]]:
    """[(id, rótulo sem acento, valor legível)] do card."""
    from app.apps.erp.core.importadores.pipefy_cards import _mapa_campos
    mapa = _mapa_campos(card)
    saida = []
    for f in card.get("fields") or []:
        campo = f.get("field") or {}
        fid = campo.get("id") or ""
        if fid in mapa:
            saida.append((fid, _sem_acento(campo.get("label") or f.get("name") or fid), mapa[fid]))
    return saida


def ler_card(card: dict[str, Any]) -> dict[str, Any]:
    """O que interessa do card, por identificador e, na falta, pelo RÓTULO.

    O rótulo é a rede de segurança: o identificador do campo "Total em
    acréscimos" não está escrito em lugar nenhum do repositório, e campo do
    Pipefy muda de identificador quando é recriado. Pelo rótulo, sem acento e
    sem caixa, ele é achado de qualquer jeito."""
    from app.apps.erp.core.importadores.pipefy_cards import _texto, _valor, anexos_do_card
    campos = _campos(card)
    por_id = {fid: v for fid, _, v in campos}

    def pelo_rotulo(*partes: str, sem: tuple[str, ...] = ()) -> Optional[str]:
        for _, rot, v in campos:
            if all(p in rot for p in partes) and not any(x in rot for x in sem):
                return v
        return None

    descricao = (_texto(por_id.get("descri_o")) or _texto(por_id.get("descri_o_da_solicita_o"))
                 or _texto(pelo_rotulo("descricao")) or "").strip()
    nota = _texto(por_id.get("n_da_nota_fiscal")) or _texto(pelo_rotulo("nota fiscal", sem=("gerou", "chave", "anex", "document")))
    total_pago = _valor(_texto(por_id.get("valor_total_pago")) or _texto(pelo_rotulo("valor total pago")))
    acrescimos = _valor(_texto(pelo_rotulo("acresc")))
    anexos = anexos_do_card(card)
    vistos = {u for _, _, u in anexos}
    # o link do comprovante que a baixa do Bradesco grava (Dropbox)
    for fid in ("comprovante_html_email",):
        for u in re.findall(r"https?://\S+", str(por_id.get(fid) or "")):
            u = u.strip("\"',;[]")
            if u not in vistos:
                vistos.add(u)
                anexos.append((fid, "COMPROVANTE", u))
    return {
        "card": str(card.get("id") or ""),
        "fase": str((card.get("current_phase") or {}).get("name") or ""),
        "descricao": descricao,
        "notas": [n for n in re.split(r"[;,/\s]+", nota or "") if n.strip() and n.strip() != "0"],
        "total_pago": total_pago,
        "acrescimos": acrescimos,
        "anexos": anexos,
    }


def chave_do_arquivo(url: str) -> str:
    """O endereço sem a assinatura: o Pipefy assina o link de novo a cada
    leitura, e é pelo caminho, não pela assinatura, que se sabe que já veio."""
    return str(url or "").split("?", 1)[0].strip()


# ---------------------------------------------------------------------------
# As decisões — uma por pedaço, cada uma testável sozinha
# ---------------------------------------------------------------------------
def descricao_melhor(atual: str, do_card: str) -> Optional[str]:
    """A do card, quando a do ERP está vazia, é a genérica que a sincronia
    escreve na falta de observação ("Material — SP123 (OMIE)"), ou é um
    pedaço da do card (o OMIE corta o texto). Fora disso, a do ERP fica: pode
    ter sido corrigida à mão."""
    novo = (do_card or "").strip()
    velho = (atual or "").strip()
    if not novo or novo == velho:
        return None
    if not velho or velho.endswith("(OMIE)"):
        return novo
    if len(novo) > len(velho) and _sem_acento(velho).rstrip(". ") in _sem_acento(novo):
        return novo
    return None


def juros_que_faltam(*, baixas: Decimal, total_pago: Optional[Decimal],
                     acrescimos: Optional[Decimal], ja_explicado: Decimal) -> Decimal:
    """Quanto de juros o card mostra que o ERP ainda não tem.

    O "Total em acréscimos" manda; sem ele, "Valor total pago" menos as
    baixas. Do resultado sai o que o ERP já tem como tarifa ou juros desse
    título (a tarifa de até R$ 50 que a sincronia do OMIE tira da baixa, os
    juros lançados pelo comprovante ou pela conciliação)."""
    if baixas <= 0:
        return Decimal("0")
    if acrescimos and acrescimos > 0:
        juros = acrescimos
    elif total_pago and total_pago > baixas:
        juros = total_pago - baixas
    else:
        return Decimal("0")
    falta = (juros - (ja_explicado or 0)).quantize(_CENT)
    return falta if falta >= _CENT else Decimal("0")


# ---------------------------------------------------------------------------
# A rodada
# ---------------------------------------------------------------------------
def _candidatos(s: Session, limite: int, titulo_ids: Optional[list[int]]) -> list[tuple[int, str]]:
    if titulo_ids:
        return [(t, c) for t, c in s.execute(text(
            "SELECT id, ref_pipefy FROM titulos WHERE id = ANY(:i) AND ref_pipefy IS NOT NULL"),
            {"i": list(titulo_ids)}).all()]
    return [(t, c) for t, c, _ in s.execute(text("""
        WITH pg AS (
            SELECT pa.titulo_id, max(p.criado_em) AS ultima,
                   bool_or(p.comprovante_anexo_id IS NULL) AS sem_comprovante
              FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id
             WHERE p.estorna_pagamento_id IS NULL
             GROUP BY pa.titulo_id)
        SELECT t.id, t.ref_pipefy,
               CASE WHEN c.titulo_id IS NULL THEN 1
                    WHEN pg.ultima > c.conferido_em THEN 2
                    ELSE 3 END AS ordem
          FROM titulos t
          LEFT JOIN pipefy_complemento c ON c.titulo_id = t.id
          LEFT JOIN pg ON pg.titulo_id = t.id
         WHERE t.ref_pipefy IS NOT NULL AND t.ref_pipefy ~ '^[0-9]+$'
           AND t.status::text NOT IN ('CANCELADO', 'ESTORNADO', 'RASCUNHO')
           AND (c.titulo_id IS NULL
                OR pg.ultima > c.conferido_em
                OR (pg.sem_comprovante AND c.vezes < :max
                    AND c.conferido_em < now() - interval '20 hours'))
         ORDER BY ordem, t.id DESC
         LIMIT :n"""), {"n": limite, "max": MAX_VEZES}).all()]


def _ja_explicado(s: Session, titulo_id: int, numero_sp: str) -> Decimal:
    """Tarifa e juros que o ERP já tem para este título: pela descrição (é
    como a sincronia e o comprovante escrevem: "… SP123 …"), pelo comprovante
    das baixas, ou pela linha do banco em que as baixas estão conciliadas."""
    return Decimal(s.execute(text("""
        SELECT coalesce(sum(m.valor), 0) FROM movimentacoes m
         WHERE m.tipo IN ('TARIFA', 'JUROS_ATRASO')
           AND (m.descricao ~ ('(^|[^0-9A-Za-z])' || :sp || '([^0-9]|$)')
                OR m.comprovante_anexo_id IN (
                    SELECT p.comprovante_anexo_id FROM pagamentos p
                      JOIN parcelas pa ON pa.id = p.parcela_id
                     WHERE pa.titulo_id = :t AND p.comprovante_anexo_id IS NOT NULL)
                OR m.extrato_saida_id IN (
                    SELECT c.extrato_id FROM conciliacoes c
                      JOIN pagamentos p ON p.id = c.pagamento_id
                      JOIN parcelas pa ON pa.id = p.parcela_id
                     WHERE pa.titulo_id = :t AND c.desfeita_em IS NULL))"""),
        {"t": titulo_id, "sp": re.escape(numero_sp or "")}).scalar() or 0)


def _completar_um(s: Session, titulo_id: int, lido: dict[str, Any], ja_vieram: set[str],
                  usuario, r: dict[str, Any]) -> tuple[list[str], dict[str, Any]]:
    """Completa um título com o card lido. Devolve (arquivos que já vieram,
    o que foi feito)."""
    from app.apps.erp.core.comum.auditoria import registrar_evento
    from app.apps.erp.core.importadores import pipefy_cards
    from app.apps.erp.core.pagamentos import comprovante as comp
    from app.apps.erp.core.pagamentos.conciliacao import _brl
    from app.apps.erp.core.titulos.sincronia_omie import _ligar_comprovante
    from app.apps.erp.db.models.financeiro import Pagamento, Titulo

    t = s.get(Titulo, titulo_id)
    feito: dict[str, Any] = {}
    # 1. descrição
    nova = descricao_melhor(t.descricao, lido["descricao"])
    if nova:
        feito["descricao"] = {"antes": t.descricao, "depois": nova[:2000]}
        t.descricao = nova[:2000]
        r["descricoes"] += 1
    # 2. número da nota
    notas = list(t.notas_fiscais or [])
    novas = [n for n in lido["notas"] if n not in notas]
    if novas:
        t.notas_fiscais = notas + novas
        feito["notas"] = novas
        r["notas"] += 1
    # 3. anexos e comprovante que ainda não vieram
    faltam = [x for x in lido["anexos"] if chave_do_arquivo(x[2]) not in ja_vieram]
    if faltam:
        trazidos = pipefy_cards.guardar_anexos(s, faltam, titulo_id, usuario, origem="Pipefy")
        for (campo, cat, url), tr in zip(faltam, trazidos):
            if not tr.get("erro"):
                ja_vieram.add(chave_do_arquivo(url))
        ok = [x for x in trazidos if not x.get("erro")]
        r["arquivos"] += len(ok)
        r["comprovantes"] += len([x for x in ok if x.get("categoria") == "COMPROVANTE"])
        r["falhas"] += len(trazidos) - len(ok)
        if ok:
            feito["arquivos"] = [x["arquivo"] for x in ok]
        for x in trazidos:
            if x.get("erro"):
                aviso = f"{t.numero_sp}: {x['arquivo']} não veio — {x['erro']}"
                r["avisos"].append(aviso)
                r.setdefault("_avisos_arquivo", []).append(aviso)
        # ⚑ 21/12/2026: o arquivo que não veio fica na lista fixa de pendências
        from app.apps.erp.core.titulos import pendencias_sincronia
        pendencias_sincronia.com_seguranca(
            pendencias_sincronia.registrar_arquivos, s, titulo_id=titulo_id, sp=t.numero_sp,
            itens=faltam, trazidos=trazidos)
    if _ligar_comprovante(s, titulo_id):
        feito["comprovante_ligado"] = True
    s.flush()
    # 4. juros
    pagamentos = [s.get(Pagamento, i) for (i,) in s.execute(text(
        "SELECT p.id FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id "
        "WHERE pa.titulo_id = :t AND p.estorna_pagamento_id IS NULL"), {"t": titulo_id}).all()]
    for pg in pagamentos:
        s.refresh(pg)        # o comprovante acabou de ser ligado por SQL direto
    baixas = sum((Decimal(p.valor_pago) for p in pagamentos), Decimal("0"))
    falta = juros_que_faltam(baixas=baixas, total_pago=lido["total_pago"],
                             acrescimos=lido["acrescimos"],
                             ja_explicado=_ja_explicado(s, titulo_id, t.numero_sp))
    if falta > 0:
        ultimo = max(pagamentos, key=lambda p: (p.data_pagamento, p.id))
        conciliado = s.execute(text("SELECT 1 FROM conciliacoes WHERE pagamento_id = :p "
                                    "AND desfeita_em IS NULL"), {"p": ultimo.id}).first()
        if any(str(getattr(p.status, "value", p.status)) not in ("PAGA", "CANCELADA")
               for p in t.parcelas):
            pass                         # ainda há parcela em aberto: juros só no fim
        elif conciliado:
            # o banco já foi casado com a baixa sem os juros: o extrato manda
            r["avisos"].append(f"{t.numero_sp}: o Pipefy diz {_brl(falta)} "
                               "de juros, mas a baixa já está conciliada sem eles — confira.")
        elif falta > baixas * TETO_JUROS:
            r["avisos"].append(f"{t.numero_sp}: o Pipefy diz {_brl(falta)} de juros sobre "
                               f"{_brl(baixas)} de baixas — acima de {int(TETO_JUROS * 100)}%, "
                               "não lancei. Confira o card.")
        elif not ultimo.comprovante_anexo_id:
            # sem comprovante, a conciliação não acharia os juros pela baixa e
            # lançaria de novo: espera o comprovante (a próxima rodada relê)
            feito["juros_esperando_comprovante"] = str(falta)
        else:
            comp.lancar_juros(s, ultimo, falta, usuario)
            feito["juros"] = str(falta)
            r["juros"] += 1
            r["juros_valor"] = str(Decimal(r["juros_valor"]) + falta)
    if feito:
        registrar_evento(s, "titulo", titulo_id, "COMPLETADO_PELO_PIPEFY",
                         {"card": lido["card"], **feito}, usuario.id if usuario else None)
        r["titulos_mudados"] += 1
    return sorted(ja_vieram), {**feito, "tinha_pagamento": bool(pagamentos)}


def completar(s: Session, usuario=None, *, limite: int = POR_RODADA,
              titulo_ids: Optional[list[int]] = None, andamento=None) -> dict[str, Any]:
    """Uma rodada: lê os cards em lote e completa cada título. Um título que
    falha não derruba os outros — vira aviso."""
    import json
    from app.apps.erp.core.importadores import pipefy_cards
    andamento = andamento or (lambda *a, **k: None)
    r: dict[str, Any] = {"lidos": 0, "sem_card": 0, "titulos_mudados": 0, "descricoes": 0,
                         "notas": 0, "arquivos": 0, "comprovantes": 0, "juros": 0,
                         "juros_valor": "0", "falhas": 0, "avisos": []}
    if not disponivel(s):
        r["avisos"].append("Falta aplicar a atualização 155 do banco (Configurações).")
        return r
    cand = _candidatos(s, limite, titulo_ids)
    if not cand:
        return r
    por_card: dict[str, list[int]] = {}
    for tid, card in cand:
        por_card.setdefault(pipefy_cards.somente_digitos(str(card)), []).append(tid)
    try:
        pipefy_cards._token()
    except Exception as e:  # noqa: BLE001 — sem token, nada é marcado como lido
        r["avisos"].append(f"Pipefy não lido: {e}")
        return r
    ja = {tid: set(arq or []) for tid, arq in s.execute(text(
        "SELECT titulo_id, arquivos FROM pipefy_complemento WHERE titulo_id = ANY(:i)"),
        {"i": [t for t, _ in cand]}).all()}
    feitos = 0
    # ⚑ 22/12/2026 — LER 25, BAIXAR 25, E SÓ ENTÃO LER OS PRÓXIMOS. O link de
    # arquivo que o Pipefy devolve é assinado e VENCE em pouco tempo. Lendo os
    # 500 cards de uma vez e baixando um por um depois, os últimos da fila já
    # chegavam vencidos ("401 Unauthorized", "416") — e viravam pendência de
    # "arquivo que não veio". Mesmo número de chamadas (uma a cada 25 cards).
    ordem = list(por_card)
    cards: dict[str, dict] = {}
    for inicio in range(0, len(ordem), LOTE_DE_CARDS):
        lote = ordem[inicio:inicio + LOTE_DE_CARDS]
        andamento(feitos, len(cand), f"Pipefy: lendo os cards {inicio + 1} a {inicio + len(lote)} "
                                     f"de {len(ordem)}")
        cards = {str(c.get("id")): c for c in pipefy_cards.buscar_cards(lote)}
        if not cards:
            # nenhum card veio: o mais provável é o Pipefy fora do ar, não 25
            # cards apagados. Nada deste lote em diante é marcado; a próxima
            # rodada tenta de novo.
            r["avisos"].append("O Pipefy não devolveu nenhum card"
                               + (" nesta rodada" if not inicio else f" a partir do {inicio + 1}º")
                               + " — fica para a próxima.")
            break
        _completar_lote(s, {c: por_card[c] for c in lote}, cards, ja, usuario, r,
                        andamento, feitos, len(cand))
        feitos += sum(len(por_card[c]) for c in lote)
    r["avisos"] = r["avisos"][:200]
    logger.info("Complemento Pipefy: %d lido(s), %d mudado(s), %d arquivo(s), %d juros",
                r["lidos"], r["titulos_mudados"], r["arquivos"], r["juros"])
    return r


def _completar_lote(s: Session, por_card: dict[str, list[int]], cards: dict[str, dict],
                    ja: dict[int, set], usuario, r: dict[str, Any], andamento,
                    feitos: int, total: int) -> None:
    import json
    for card, titulos in por_card.items():
        bruto = cards.get(card)
        for tid in titulos:
            feitos += 1
            andamento(feitos, total, f"Pipefy: título {feitos} de {total}")
            if bruto is None:
                r["sem_card"] += 1
                # marca a leitura para não voltar todo dia atrás de card apagado
                s.execute(text("""INSERT INTO pipefy_complemento (titulo_id, card, resultado)
                    VALUES (:t, :c, CAST(:r AS jsonb))
                    ON CONFLICT (titulo_id) DO UPDATE SET conferido_em = now(),
                        vezes = pipefy_complemento.vezes + 1, resultado = EXCLUDED.resultado"""),
                    {"t": tid, "c": card, "r": json.dumps({"erro": "card não veio do Pipefy"})})
                s.commit()
                continue
            try:
                lido = ler_card(bruto)
                with s.begin_nested():
                    arquivos, feito = _completar_um(s, tid, lido, set(ja.get(tid) or ()),
                                                    usuario, r)
                    s.execute(text("""INSERT INTO pipefy_complemento
                            (titulo_id, card, fase, tinha_pagamento, descricao_pipefy, arquivos, resultado)
                        VALUES (:t, :c, :f, :p, :d, :a, CAST(:r AS jsonb))
                        ON CONFLICT (titulo_id) DO UPDATE SET conferido_em = now(),
                            vezes = pipefy_complemento.vezes + 1, fase = EXCLUDED.fase,
                            tinha_pagamento = EXCLUDED.tinha_pagamento,
                            descricao_pipefy = EXCLUDED.descricao_pipefy,
                            arquivos = EXCLUDED.arquivos, resultado = EXCLUDED.resultado"""),
                        {"t": tid, "c": card, "f": lido["fase"], "p": feito.pop("tinha_pagamento"),
                         "d": lido["descricao"] or None, "a": arquivos,
                         "r": json.dumps(feito, default=str)})
                r["lidos"] += 1
                s.commit()
            except Exception as e:  # noqa: BLE001 — um título não derruba a rodada
                s.rollback()
                logger.warning("Complemento Pipefy: título %s falhou (%s)", tid, e)
                r["falhas"] += 1
                r["avisos"].append(f"Título {tid} (card {card}): {str(e).splitlines()[0][:200]}")


def descricao_guardada(s: Session, titulo_id: Optional[int]) -> Optional[str]:
    """A descrição que o Pipefy deu ao título — a sincronia do OMIE consulta
    antes de regravar a dela, para não desfazer o que o Pipefy completou."""
    if not titulo_id or not disponivel(s):
        return None
    return s.execute(text("SELECT descricao_pipefy FROM pipefy_complemento WHERE titulo_id = :t"),
                     {"t": titulo_id}).scalar()


def tarefa(s: Session, parametros: dict[str, Any], andamento) -> dict[str, Any]:
    """Executor da fila (o botão da tela)."""
    from app.apps.erp.db.models.cadastros import Usuario
    usuario = s.get(Usuario, int(parametros["usuario_id"])) if parametros.get("usuario_id") else None
    r = completar(s, usuario, limite=int(parametros.get("limite") or POR_RODADA),
                  titulo_ids=parametros.get("titulo_ids"), andamento=andamento)
    s.commit()
    return r
