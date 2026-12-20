# ============================================================================
# BWS ERP — core/pagamentos/baixa_automatica.py
#
# A TELA "COMPROVANTES E EXTRATO" (16/12/2026). Pedido do dono, com as palavras
# dele: "os comprovantes/conciliação poderiam ser uma única tela com subtelas
# com espaço pra colar comprovantes ou extratos. Sistema analisar e fazer tudo
# de forma automática." E: "não envolverá planilha nem OMIE, apenas baixar
# direto o título do ERP."
#
# O QUE JÁ EXISTIA E É REUSADO (não reescrito):
#   - `comprovante.processar_comprovante` — casar, travar duplicidade, baixar,
#     anexar. É o mesmo miolo da porta do e-mail.
#   - `service.importar_ofx` e `conciliacao.conciliar_automatico`.
#   - Os leitores de texto do Bradesco e do Sicredi do `baixabradesco`, que a
#     equipe usa há meses e já sabem as manhas de cada papel.
#
# O QUE ESTE ARQUIVO ACRESCENTA:
#   1. PDF com vários comprovantes vira um comprovante por página.
#   2. Leitura SEM IA quando a página tem texto do Bradesco ou do Sicredi. A IA
#      só é chamada para foto e PDF escaneado. É a diferença entre ~R$ 0,01 e
#      zero por comprovante — e entre 1 ida à internet e nenhuma.
#   3. O extrato diz sozinho de qual conta é (BANKID/ACCTID do próprio OFX).
#   4. Importar, conciliar e lançar as tarifas num clique só.
# ============================================================================
from __future__ import annotations

import logging
import re
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.apps.erp.core.cadastros.validadores import somente_digitos
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.db.models.cadastros import ContaBancaria, Obra, Usuario
from app.apps.erp.db.models.financeiro import Conciliacao, Extrato, Movimentacao

logger = logging.getLogger(__name__)

MAX_PAGINAS = 60          # PDF maior que isso é engano, não uso
MAX_ARQUIVOS = 40


# ---------------------------------------------------------------------------
# Comprovantes
# ---------------------------------------------------------------------------
def _eh_pdf(conteudo: bytes) -> bool:
    return (conteudo or b"")[:5] == b"%PDF-"


def paginas_do_arquivo(conteudo: bytes, nome: str) -> list[dict[str, Any]]:
    """Cada comprovante do arquivo: `{pagina, conteudo, texto, nome}`.

    PDF de uma página continua sendo o MESMO arquivo (mesmos bytes — a trava
    contra repetição reconhece o que já passou pela porta antiga). PDF de
    várias páginas vira uma por página. Foto vai inteira, sem texto."""
    if not _eh_pdf(conteudo):
        return [{"pagina": 1, "conteudo": conteudo, "texto": "", "nome": nome}]
    from app.apps.baixabradesco.parser_pdf import extract_pdf_pages, extract_single_page_pdf
    try:
        paginas = extract_pdf_pages(conteudo)
    except Exception as e:  # noqa: BLE001 — PDF que não abre vai inteiro para a IA
        logger.warning("ERP/comprovantes: não abri o PDF %s (%s)", nome, e)
        return [{"pagina": 1, "conteudo": conteudo, "texto": "", "nome": nome}]
    if len(paginas) > MAX_PAGINAS:
        raise ErroValidacao(f"{nome}: {len(paginas)} páginas — o limite é {MAX_PAGINAS}. "
                            "Divida o arquivo.")
    if len(paginas) <= 1:
        texto = paginas[0][1] if paginas else ""
        return [{"pagina": 1, "conteudo": conteudo, "texto": texto or "", "nome": nome}]
    base = re.sub(r"\.pdf$", "", nome or "comprovante", flags=re.I)
    return [{"pagina": n, "conteudo": extract_single_page_pdf(conteudo, n),
             "texto": texto or "", "nome": f"{base} — pág {n}.pdf"}
            for n, texto in paginas]


def _data_br(txt: str) -> Optional[str]:
    m = re.match(r"(\d{2})/(\d{2})/(\d{4})", txt or "")
    return f"{m.group(3)}-{m.group(2)}-{m.group(1)}" if m else None


def ler_sem_ia(texto: str) -> Optional[dict[str, Any]]:
    """O comprovante lido pelo TEXTO do banco, no formato do leitor de IA.

    Devolve None quando não dá para confiar (sem texto, sem valor ou sem
    data) — aí a IA lê, como sempre leu."""
    if not (texto or "").strip():
        return None
    from app.apps.baixabradesco.parser_bradesco import parse_bradesco_text
    from app.apps.baixabradesco.parser_sicredi import is_sicredi, parse_sicredi_text
    from app.apps.baixabradesco.utils import money_to_decimal

    sicredi = is_sicredi(texto)
    r = (parse_sicredi_text if sicredi else parse_bradesco_text)("comprovante", 1, texto)
    if r.tipo_comprovante == "operacao_nao_realizada":
        return {"recusado": True}
    valor = money_to_decimal(r.valor_pago)
    data = _data_br(r.data_pagamento)
    if not valor or not data:
        return None
    acresc = money_to_decimal(r.acrescimos) or Decimal("0")
    return {
        "valor_total": str(valor), "data_emissao": data,
        "emitente_nome": r.nome_recebedor or "",
        "emitente_documento": somente_digitos(getattr(r, "documento_recebedor", "") or ""),
        "descricao": r.descricao or "", "observacoes": "",
        "referencia": r.id_pipefy or "",
        "acrescimos": str(acresc) if acresc else "",
        "conta_origem": ({"agencia": r.agencia_origem, "conta": r.conta_origem}
                         if r.conta_origem else None),
        "origem_leitura": "TEXTO_SICREDI" if sicredi else "TEXTO_BRADESCO",
        "confianca": "ALTA",
    }


def processar_arquivos(s: Session, arquivos: list[tuple[str, bytes]], *,
                       conta_bancaria_id: Optional[int] = None,
                       usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Os comprovantes que a pessoa soltou na tela, todos de uma vez.

    Cada página é uma transação própria (savepoint): um comprovante que falha
    não desfaz a baixa dos outros. As parcelas em aberto são carregadas UMA
    vez para o lote inteiro — e recarregadas só depois de uma baixa, porque a
    parcela baixada sai da lista."""
    from app.apps.erp.core.pagamentos.comprovante import (
        parcelas_em_aberto, processar_comprovante,
    )
    if len(arquivos) > MAX_ARQUIVOS:
        raise ErroValidacao(f"São {len(arquivos)} arquivos — o limite é {MAX_ARQUIVOS} por vez.")
    resultados: list[dict[str, Any]] = []
    leituras = {"sem_ia": 0, "ia": 0}
    parcelas = None
    for nome, conteudo in arquivos:
        try:
            paginas = paginas_do_arquivo(conteudo, nome)
        except ErroValidacao as e:
            resultados.append({"arquivo": nome, "situacao": "ILEGIVEL", "mensagem": str(e)})
            continue
        for pg in paginas:
            if parcelas is None:
                parcelas = parcelas_em_aberto(s)
            lido = ler_sem_ia(pg["texto"])
            ponto = s.begin_nested()
            try:
                r = processar_comprovante(
                    s, pg["conteudo"], pg["nome"], conta_bancaria_id=conta_bancaria_id,
                    baixar_automatico=True, origem="TELA", usuario=usuario,
                    lido=lido, parcelas=parcelas, guardar_pendente=True)
                ponto.commit()
            except ErroValidacao as e:
                ponto.rollback()
                r = {"situacao": "ILEGIVEL", "mensagem": str(e)}
            r["arquivo"] = pg["nome"]
            if r.get("situacao") not in ("DUPLICADO",):
                leituras["sem_ia" if lido is not None else "ia"] += 1
            if r.get("situacao") == "BAIXADO":
                parcelas = None
            resultados.append(r)
    contagem: dict[str, int] = {}
    for r in resultados:
        contagem[r.get("situacao") or "?"] = contagem.get(r.get("situacao") or "?", 0) + 1
    return {"resultados": resultados, "resumo": contagem, "leituras": leituras}


# ---------------------------------------------------------------------------
# Extrato
# ---------------------------------------------------------------------------
def _so(v: Any) -> str:
    return somente_digitos(str(v or "")).lstrip("0")


def identificacao_do_ofx(conteudo: bytes) -> dict[str, str]:
    from app.apps.erp.core.pagamentos.ofx import _campo, _decodificar
    texto = _decodificar(conteudo)
    return {"banco": _campo(texto, "BANKID") or "", "conta": _campo(texto, "ACCTID") or "",
            "agencia": _campo(texto, "BRANCHID") or ""}


def conta_do_ofx(s: Session, conteudo: bytes) -> Optional[ContaBancaria]:
    """De qual conta é o arquivo — respondido pelo próprio arquivo.

    Compara só dígitos e sem zero à esquerda: o mesmo banco escreve
    "0007011-4" num arquivo e "70114" no outro (a mesma lição do Análise de
    SPs, `conta_do_extrato`). Há banco que põe a agência grudada na conta:
    por isso a conta do cadastro também vale como FINAL do ACCTID."""
    ident = identificacao_do_ofx(conteudo)
    alvo, banco = _so(ident["conta"]), _so(ident["banco"])
    if not alvo:
        return None
    exatas, por_final = [], []
    for c in s.scalars(select(ContaBancaria).where(ContaBancaria.ativo.is_(True))).all():
        if banco and _so(c.banco_codigo) and _so(c.banco_codigo) != banco:
            continue
        numero = _so(c.conta)
        if not numero:
            continue
        if numero == alvo or numero[:-1] == alvo or alvo[:-1] == numero:
            exatas.append(c)
        elif len(numero) >= 4 and alvo.endswith(numero):
            por_final.append(c)
    if len(exatas) == 1:
        return exatas[0]
    if not exatas and len(por_final) == 1:
        return por_final[0]
    return None


def _obra_das_tarifas(s: Session, conta_id: int) -> Optional[Obra]:
    """O centro de custo da tarifa: a obra cuja conta é esta, quando é UMA só.

    Conta que serve várias obras (a da sede, por exemplo) não tem resposta
    certa sem o dono — aí a tarifa fica para a pessoa escolher, uma vez, na
    tela. Nada fica sem centro de custo (regra de 13/12/2026)."""
    obras = list(s.scalars(select(Obra).where(Obra.conta_bancaria_id == conta_id,
                                              Obra.status != "ENCERRADA")).all())
    return obras[0] if len(obras) == 1 else None


def _ja_explicados(s: Session, ids: list[int]) -> set[int]:
    """Linhas do extrato que já têm dono: conciliadas ou ligadas a movimentação."""
    if not ids:
        return set()
    feitos = set(s.scalars(select(Conciliacao.extrato_id).where(
        Conciliacao.extrato_id.in_(ids), Conciliacao.desfeita_em.is_(None))).all())
    for a, b in s.execute(select(Movimentacao.extrato_saida_id, Movimentacao.extrato_entrada_id)
                          .where(Movimentacao.extrato_saida_id.in_(ids)
                                 | Movimentacao.extrato_entrada_id.in_(ids))).all():
        feitos.update(x for x in (a, b) if x)
    return feitos


def _lancar_movimento(s: Session, ex: Extrato, tipo: str, obra_id: int,
                      usuario: Usuario) -> Movimentacao:
    from app.apps.erp.core.titulos.receber import criar_movimentacao
    saida = Decimal(ex.valor) < 0
    return criar_movimentacao(s, {
        "tipo": tipo, "valor": str(abs(Decimal(ex.valor))),
        "data_movimento": ex.data_lancamento.isoformat(),
        "conta_origem_id": ex.conta_bancaria_id if saida else None,
        "conta_destino_id": None if saida else ex.conta_bancaria_id,
        "descricao": (ex.historico or tipo)[:200], "obra_id": obra_id,
        "extrato_saida_id": ex.id if saida else None,
        "extrato_entrada_id": None if saida else ex.id,
    }, usuario)


# O que o extrato traz e vira lançamento sozinho. IOF entra como tarifa: é
# custo bancário, e o plano de contas não tem conta própria para ele.
_AUTOMATICOS = {"TARIFA": ("TARIFA", True), "IOF": ("TARIFA", True),
                "RENDIMENTO": ("RENDIMENTO", False)}


def lancar_automaticos(s: Session, conta_id: int, usuario: Usuario, *,
                       obra_id: Optional[int] = None,
                       extrato_ids: Optional[list[int]] = None) -> dict[str, Any]:
    """Tarifas, IOF e rendimentos do extrato viram lançamento, ligados à linha.

    Sem `obra_id`, usa a obra da conta; sem obra certa, devolve as linhas para
    a pessoa escolher o centro de custo — e não lança nada calado."""
    from app.apps.erp.core.pagamentos.conciliacao import classificar_extrato
    stmt = select(Extrato).where(Extrato.conta_bancaria_id == conta_id)
    if extrato_ids:
        stmt = stmt.where(Extrato.id.in_(extrato_ids))
    linhas = list(s.scalars(stmt.order_by(Extrato.data_lancamento)).all())
    feitos = _ja_explicados(s, [e.id for e in linhas])
    obra = s.get(Obra, obra_id) if obra_id else _obra_das_tarifas(s, conta_id)

    lancados, sem_centro = [], []
    for ex in linhas:
        if ex.id in feitos:
            continue
        cls = classificar_extrato(ex.historico or "", ex.nome_contraparte or "")
        if cls not in _AUTOMATICOS:
            continue
        tipo, de_saida = _AUTOMATICOS[cls]
        if de_saida != (Decimal(ex.valor) < 0):
            continue                       # tarifa estornada, rendimento negativo: olho humano
        item = {"extrato_id": ex.id, "data": ex.data_lancamento.isoformat(),
                "valor": float(ex.valor), "historico": (ex.historico or "")[:120],
                "tipo": tipo}
        if obra is None:
            sem_centro.append(item)
            continue
        mov = _lancar_movimento(s, ex, tipo, obra.id, usuario)
        lancados.append({**item, "movimentacao_id": mov.id, "obra": obra.codigo})
    return {"lancados": lancados, "sem_centro": sem_centro,
            "obra": ({"id": obra.id, "codigo": obra.codigo, "nome": obra.nome}
                     if obra else None)}


def processar_extrato(s: Session, conteudo: bytes, usuario: Usuario, *,
                      conta_id: Optional[int] = None) -> dict[str, Any]:
    """Importar + conciliar + lançar tarifas, num clique só."""
    from app.apps.erp.core.pagamentos import service as svc
    from app.apps.erp.core.pagamentos.conciliacao import conciliar_automatico
    from app.apps.erp.core.pagamentos.ofx import contar_transacoes

    conta = s.get(ContaBancaria, int(conta_id)) if conta_id else conta_do_ofx(s, conteudo)
    if conta is None:
        ident = identificacao_do_ofx(conteudo)
        return {"precisa_conta": True, "identificacao": ident,
                "contas": [{"id": c.id, "descricao": c.descricao}
                           for c in s.scalars(select(ContaBancaria).where(
                               ContaBancaria.ativo.is_(True)).order_by(ContaBancaria.descricao))],
                "mensagem": (f"Não reconheci a conta deste extrato (banco {ident['banco'] or '?'}, "
                             f"conta {ident['conta'] or '?'}). Escolha a conta — da próxima vez, "
                             f"confira o número dela no cadastro.")}

    imp = svc.importar_ofx(s, conteudo, conta.id, usuario)
    from app.apps.erp.core.pagamentos.conciliacao import explicado_por_linha
    ids_arq = set(s.scalars(select(Extrato.id).where(
        Extrato.conta_bancaria_id == conta.id,
        Extrato.hash_linha.in_(imp.get("hashes") or [""]))).all())
    antes = set(explicado_por_linha(s, ids_arq)) if ids_arq else set()
    conc = conciliar_automatico(s, conta_bancaria_id=conta.id, usuario=usuario)
    auto = lancar_automaticos(s, conta.id, usuario)

    # O que sobrou, já sem o que virou tarifa agora.
    tirar = {x["extrato_id"] for x in auto["lancados"]} | {
        x["extrato_id"] for x in auto["sem_centro"]}
    sobras = [x for x in conc["sobras"] if x["extrato_id"] not in tirar]
    entradas = _entradas_soltas(s, conta.id, tirar)

    # ⚑ 20/12/2026 — OS NÚMEROS SÃO DO ARQUIVO. O dono viu "novos 256,
    # conciliados 254, para olhar 194" no extrato de dezembro e não entendeu
    # — com razão: a conciliação roda na CONTA inteira, então "conciliados"
    # somava linhas de meses anteriores que só agora acharam par, e "para
    # olhar" era o acumulado de todos os meses. Agora as duas colunas contam
    # só as linhas DESTE arquivo; o que a rodada fez a mais na conta vai à parte.
    explicadas = set(explicado_por_linha(s, ids_arq)) if ids_arq else set()
    tarifas_arq = {x["extrato_id"] for x in auto["lancados"]} & ids_arq
    conc_arq = len(explicadas - tarifas_arq)
    do_arquivo = {"linhas": len(ids_arq), "conciliados": conc_arq,
                  "tarifas": len(tarifas_arq),
                  "para_olhar": len(ids_arq) - len(explicadas)}
    # linhas que ESTA rodada explicou, na conta toda e só no arquivo
    rodada_conta = (conc["conciliados"] + conc.get("movimentacoes", 0)
                    + conc.get("agrupados", 0) + conc.get("com_juros", 0))
    rodada_arq = len((explicadas - antes) - tarifas_arq)

    no_arquivo = contar_transacoes(conteudo)
    return {
        "do_arquivo": do_arquivo,
        "de_outros_meses": max(0, rodada_conta - rodada_arq),
        "conta": {"id": conta.id, "descricao": conta.descricao},
        "no_arquivo": no_arquivo, "reconhecidas": imp["no_arquivo"],
        "novas": imp["novas"], "duplicadas": imp["duplicadas"],
        "conciliados": conc["conciliados"], "ambiguos": conc["ambiguos"],
        "tarifas": auto, "sobras": sobras, "entradas": entradas,
    }


def _entradas_soltas(s: Session, conta_id: int, tirar: set[int]) -> list[dict[str, Any]]:
    """Créditos do extrato que ninguém explicou ainda — recebimento de
    cliente, aporte, devolução. Mostrados para a pessoa; não se casam
    sozinhos (o ERP ainda não tem o "a receber" de cada obra completo)."""
    linhas = list(s.scalars(select(Extrato).where(
        Extrato.conta_bancaria_id == conta_id, Extrato.valor > 0)
        .order_by(Extrato.data_lancamento.desc()).limit(300)).all())
    feitos = _ja_explicados(s, [e.id for e in linhas]) | tirar
    return [{"extrato_id": e.id, "data": e.data_lancamento.isoformat(),
             "valor": float(e.valor), "historico": (e.historico or "")[:120],
             "nome": e.nome_contraparte} for e in linhas if e.id not in feitos][:100]


def obras_para_escolher(s: Session, conta_id: Optional[int]) -> list[dict[str, Any]]:
    """As obras da conta primeiro, depois as outras — é a lista do seletor de
    centro de custo das tarifas."""
    obras = list(s.scalars(select(Obra).where(Obra.status != "ENCERRADA")
                           .order_by(Obra.codigo)).all())
    from app.apps.erp.core.cadastros import obras_financeiro
    lib = obras_financeiro.liberadas(s)          # só as do financeiro do ERP
    if lib is not None:
        obras = [o for o in obras if o.id in lib]
    obras.sort(key=lambda o: (o.conta_bancaria_id != conta_id, o.codigo))
    return [{"id": o.id, "rotulo": f"{o.codigo} — {o.nome}"} for o in obras]
