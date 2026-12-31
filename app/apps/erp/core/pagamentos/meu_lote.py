# ============================================================================
# ERP — core/pagamentos/meu_lote.py
# A tela de Lote com o jeito do Análise de SPs (16/12/2026).
#
# O dono: *"A princípio as telas de Solicitações e Lote são as principais."*
# Lá, o Lote é a tela "que eu mais uso": cada pessoa tem o SEU lote, dividido
# em GRUPOS com título, cada grupo com a mesma tabela e o seu total.
#
# NO ERP, O GRUPO É UM LOTE (tabela `lotes`) e "o meu lote" são os lotes
# abertos que eu criei. Não precisou de tabela nova: o lote já tinha dono
# (`criado_por`), nome e conta. O que muda é a tela e as ações em grupo.
#
# IGUAL AO ANÁLISE DE SPs (corrigido em 16/12/2026, a pedido do dono): a mesma
# SP pode estar no lote de mais de uma pessoa, e "Compartilhar" põe as SPs
# marcadas (ou o lote inteiro) no topo do lote da outra pessoa, sem tirar do
# meu — a não ser que se peça. A primeira versão desta tela prendia a SP a um
# lote só e trocou "Compartilhar" por "Passar"; o dono cobrou, com razão: ia
# contra o método de organização da equipe. Cada SP mostra em que outros
# lotes ela também está.
#
# CUSTO: abrir a tela são 5 consultas ao banco, para qualquer tamanho de lote.
# ============================================================================
from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.core.pagamentos import lotes as svc_lotes
from app.apps.erp.db.models.cadastros import ContaBancaria, Usuario
from app.apps.erp.db.models.financeiro import (
    Lote, LoteItem, Pagamento, Parcela, Rateio, StatusParcela, StatusTitulo, Titulo,
)

FIM_DE_LINHA = {StatusTitulo.CANCELADO, StatusTitulo.ESTORNADO, StatusTitulo.DEVOLVIDO}


def _meus_lotes(s: Session, dono_id: int) -> list[Lote]:
    return s.scalars(select(Lote).where(Lote.status == "ABERTO", Lote.criado_por == dono_id)
                     .order_by(Lote.id.desc())).all()


def _conta_de(t: Titulo, lote: Optional[Lote], pagos: dict, contas: dict) -> str:
    """A mesma regra da coluna de Solicitações: a conta que pagou; senão a do
    lote; senão a da obra."""
    pg = pagos.get(t.id)
    if pg is not None:
        return contas.get(pg.conta_bancaria_id, "")
    if lote is not None and lote.conta_bancaria_id:
        return contas.get(lote.conta_bancaria_id, "")
    return " + ".join(sorted({contas.get(r.obra.conta_bancaria_id, "") for r in t.rateios
                              if r.obra is not None and r.obra.conta_bancaria_id} - {""}))


def _status_pgt(status: str) -> str:
    """O Status Pgt do Análise, o mesmo de `core/titulos/solicitacoes.py`."""
    from app.apps.erp.core.titulos.solicitacoes import STATUS_PGT
    for grupo, conj in STATUS_PGT.items():
        if status in {x.value for x in conj}:
            return grupo
    return "EM_APROVACAO"


def montar(s: Session, usuario: Usuario, dono_id: Optional[int] = None) -> dict[str, Any]:
    """O lote de uma pessoa (padrão: quem está olhando), em grupos."""
    dono_id = int(dono_id or usuario.id)
    grupos = _meus_lotes(s, dono_id)
    itens = s.scalars(select(LoteItem).where(LoteItem.lote_id.in_([g.id for g in grupos] or [0]))
                      .options(selectinload(LoteItem.parcela).selectinload(Parcela.titulo)
                               .selectinload(Titulo.fornecedor),
                               selectinload(LoteItem.parcela).selectinload(Parcela.titulo)
                               .selectinload(Titulo.rateios).selectinload(Rateio.obra),
                               selectinload(LoteItem.parcela).selectinload(Parcela.titulo)
                               .selectinload(Titulo.categoria))
                      .order_by(LoteItem.ordem)).all()
    contas = {c.id: c.descricao for c in s.scalars(select(ContaBancaria))}
    tids = {it.parcela.titulo_id for it in itens}
    pagos = {}
    for pg, tid in s.execute(select(Pagamento, Parcela.titulo_id)
                             .join(Parcela, Parcela.id == Pagamento.parcela_id)
                             .where(Parcela.titulo_id.in_(tids or {0}),
                                    Pagamento.estorna_pagamento_id.is_(None))):
        pagos[tid] = pg
    # Em que OUTROS lotes cada SP também está — o aviso do Análise de SPs
    # contra duas pessoas agendarem a mesma SP no banco. Uma consulta só.
    tambem: dict[int, set] = defaultdict(set)
    for pid, nome in s.execute(
            select(LoteItem.parcela_id, Usuario.nome)
            .join(Lote, Lote.id == LoteItem.lote_id).join(Usuario, Usuario.id == Lote.criado_por)
            .where(LoteItem.parcela_id.in_([it.parcela_id for it in itens] or [0]),
                   Lote.status == "ABERTO", Lote.criado_por != dono_id)):
        tambem[pid].add(nome)
    from app.apps.erp.core.titulos.solicitacoes import risco_sem_transicao
    risco_limpo = risco_sem_transicao(s, tids)
    por_grupo: dict[int, list[dict]] = defaultdict(list)
    lote_de = {g.id: g for g in grupos}
    for it in itens:
        p, t = it.parcela, it.parcela.titulo
        por_grupo[it.lote_id].append({
            "lote_id": it.lote_id, "parcela_id": p.id, "titulo_id": t.id,
            "numero_sp": t.numero_sp, "credor": t.fornecedor.razao_social if t.fornecedor else "",
            "descricao": t.descricao,
            "obra": " + ".join(sorted({r.obra.codigo for r in t.rateios if r.obra})),
            "vencimento": p.vencimento.isoformat(), "vencido": p.vencimento < date.today()
                                                               and p.status != StatusParcela.PAGA,
            "valor": float(p.valor), "forma": t.forma_pagamento.value if t.forma_pagamento else "",
            "conta": _conta_de(t, lote_de.get(it.lote_id), pagos, contas),
            "parcela": p.status.value, "situacao": t.status.value,
            "pago_em": (pagos[t.id].data_pagamento.isoformat() if t.id in pagos else None),
            "tambem_em": sorted(tambem.get(p.id, ())),
            # AS COLUNAS DA TELA DE SOLICITAÇÕES (16/12/2026): o lote usa a
            # mesma tabela — Tipo de Despesa, Status Pgt e os alertas.
            "tipo": (f"{t.categoria.codigo} · {t.categoria.descricao}" if t.categoria else ""),
            "status_pgt": _status_pgt(t.status.value),
            "risco": risco_limpo.get(t.id, int(t.score_risco or 0)),
            "sem_obra": not t.rateios,
            "pix_sem_chave": (t.forma_pagamento is not None
                              and t.forma_pagamento.value in ("PIX", "TED")
                              and not t.fornecedor_conta_id),
            "boleto_invalido": (t.forma_pagamento is not None and t.forma_pagamento.value == "BOLETO"
                                and p.status != StatusParcela.PAGA and not p.linha_digitavel),
        })
    saida = []
    for g in grupos:
        linhas = por_grupo.get(g.id, [])
        soma = lambda f: round(sum(x["valor"] for x in linhas if f(x)), 2)
        conta = lambda f: sum(1 for x in linhas if f(x))
        saida.append({
            "id": g.id, "nome": g.nome, "conta": contas.get(g.conta_bancaria_id, ""),
            "itens": linhas, "total": soma(lambda x: True), "quantidade": len(linhas),
            "a_pagar": soma(lambda x: x["parcela"] != "PAGA"),
            "pagas": conta(lambda x: x["parcela"] == "PAGA"),
            "total_pago": soma(lambda x: x["parcela"] == "PAGA"),
            "agendadas": conta(lambda x: x["parcela"] == "AGENDADA"),
            "total_agendado": soma(lambda x: x["parcela"] == "AGENDADA"),
        })
    pessoas = [{"id": u.id, "nome": u.nome} for u in s.scalars(
        select(Usuario).where(Usuario.ativo.is_(True)).order_by(Usuario.nome))]
    return {"dono_id": dono_id, "meu": dono_id == usuario.id, "grupos": saida,
            "total": round(sum(g["total"] for g in saida), 2),
            "quantidade": sum(g["quantidade"] for g in saida),
            "fora_de_lote": fora_de_lote(s), "pessoas": pessoas}


def fora_de_lote(s: Session, limite: int = 20) -> dict[str, Any]:
    """O "painel por status" do Lote: o que está LIBERADO para pagar e não
    está em lote aberto de ninguém — o que ninguém pegou."""
    em_lote = select(LoteItem.parcela_id).join(Lote, Lote.id == LoteItem.lote_id).where(
        Lote.status == "ABERTO")
    linhas = s.execute(
        select(Parcela, Titulo).join(Titulo, Titulo.id == Parcela.titulo_id)
        .where(Titulo.status.in_([StatusTitulo.APROVADO, StatusTitulo.PAGO_PARCIAL]),
               Parcela.status.in_([StatusParcela.ABERTA, StatusParcela.AGENDADA]),
               Parcela.id.not_in(em_lote))
        .options(selectinload(Titulo.fornecedor))
        .order_by(Parcela.vencimento)).all()
    return {"quantidade": len(linhas), "total": round(sum(float(p.valor) for p, _ in linhas), 2),
            "itens": [{"titulo_id": t.id, "numero_sp": t.numero_sp,
                       "credor": t.fornecedor.razao_social if t.fornecedor else "",
                       "valor": float(p.valor), "vencimento": p.vencimento.isoformat()}
                      for p, t in linhas[:limite]]}


def _itens_meus(s: Session, usuario: Usuario, parcela_ids: list) -> list[LoteItem]:
    ids = {int(i) for i in parcela_ids or []}
    if not ids:
        raise ErroValidacao("Marque ao menos uma SP do lote.")
    # Só os itens dos MEUS grupos: a mesma SP pode estar no lote de outra
    # pessoa, e mexer no meu não mexe no dela.
    itens = s.scalars(select(LoteItem).join(Lote, Lote.id == LoteItem.lote_id)
                      .where(LoteItem.parcela_id.in_(ids), Lote.status == "ABERTO",
                             Lote.criado_por == usuario.id)).all()
    return itens


def agendar(s: Session, usuario: Usuario, parcela_ids: list, agendada: bool) -> int:
    """Agendado / Desagendar: a parcela foi (ou deixou de estar) agendada no
    banco. Paga e cancelada não mudam."""
    novo = StatusParcela.AGENDADA if agendada else StatusParcela.ABERTA
    mudou = 0
    for p in s.scalars(select(Parcela).where(Parcela.id.in_({int(i) for i in parcela_ids or []}))):
        if p.status in (StatusParcela.ABERTA, StatusParcela.AGENDADA) and p.status != novo:
            p.status = novo
            mudou += 1
            registrar_evento(s, "parcela", p.id, "AGENDADA" if agendada else "DESAGENDADA",
                             {"titulo_id": p.titulo_id}, usuario.id)
    s.flush()
    return mudou


def remover(s: Session, usuario: Usuario, parcela_ids: list) -> int:
    """Tira do lote. A SP não muda — o lote é só a lista."""
    n = 0
    for it in _itens_meus(s, usuario, parcela_ids):
        svc_lotes.remover_parcela(s, it.lote_id, it.parcela_id, usuario)
        n += 1
    s.flush()
    return n


def limpar(s: Session, usuario: Usuario, oque: str) -> int:
    """Remover pagos / Remover cancelados, em todos os grupos do MEU lote."""
    if oque not in ("pagos", "cancelados"):
        raise ErroValidacao("Limpeza desconhecida.")
    grupos = [g.id for g in _meus_lotes(s, usuario.id)]
    itens = s.scalars(select(LoteItem).where(LoteItem.lote_id.in_(grupos or [0]))
                      .options(selectinload(LoteItem.parcela).selectinload(Parcela.titulo))).all()
    alvo = [it for it in itens if (it.parcela.status == StatusParcela.PAGA if oque == "pagos"
                                   else it.parcela.titulo.status in FIM_DE_LINHA
                                   or it.parcela.status == StatusParcela.CANCELADA)]
    for it in alvo:
        svc_lotes.remover_parcela(s, it.lote_id, it.parcela_id, usuario)
    s.flush()
    return len(alvo)


def mover(s: Session, usuario: Usuario, parcela_ids: list, *, lote_id: Any = None,
          nome: str = "") -> dict[str, Any]:
    """Mover para outro grupo (ou para um grupo novo, no topo do meu lote)."""
    itens = _itens_meus(s, usuario, parcela_ids)
    if not itens:
        raise ErroValidacao("Essas SPs não estão em lote aberto.")
    if lote_id:
        destino = s.get(Lote, int(lote_id))
        if destino is None or destino.status != "ABERTO":
            raise ErroValidacao("Esse grupo não está aberto.")
    else:
        destino = svc_lotes.criar(s, {"nome": (nome or "").strip() or _nome_padrao(usuario)}, usuario)
    # O item MUDA de grupo (não sai e entra de novo): assim a SP já paga
    # também se move — entrar de novo num lote recusaria parcela paga.
    from sqlalchemy import func
    ordem = s.scalar(select(func.coalesce(func.max(LoteItem.ordem), 0))
                     .where(LoteItem.lote_id == destino.id)) or 0
    movidas = []
    ja_no_destino = set(s.scalars(select(LoteItem.parcela_id).where(
        LoteItem.lote_id == destino.id)).all())
    for it in itens:
        if it.lote_id == destino.id:
            continue
        if it.parcela_id in ja_no_destino:
            s.delete(it)                 # já estava lá: some daqui, fica uma só
        else:
            ordem += 1
            it.lote_id, it.ordem = destino.id, ordem
            ja_no_destino.add(it.parcela_id)
        movidas.append(it.parcela_id)
    s.flush()
    registrar_evento(s, "lote", destino.id, "PARCELAS_MOVIDAS", {"parcelas": movidas}, usuario.id)
    rel = {"incluidas": movidas, "recusadas": []}
    return {"lote_id": destino.id, "lote_nome": destino.nome, **rel}


def _nome_padrao(usuario: Usuario, sufixo: str = "") -> str:
    from app.apps.erp.core.agente_dp import agora_local
    agora = agora_local()
    return f"{sufixo or 'Grupo'} — {usuario.nome.split()[0]} {agora:%d/%m %H:%M}"


def organizar_por_conta(s: Session, usuario: Usuario) -> dict[str, Any]:
    """Um grupo por conta que paga, como "Organizar por conta" do Análise de
    SPs. Os grupos que ficarem vazios saem (eram só a lista)."""
    dados = montar(s, usuario)
    por_conta: dict[str, list[int]] = defaultdict(list)
    for g in dados["grupos"]:
        for x in g["itens"]:
            if x["parcela"] != "PAGA":
                por_conta[x["conta"] or "Sem conta definida"].append(x["parcela_id"])
    if not por_conta:
        raise ErroValidacao("Não há SP a pagar no seu lote.")
    ids_conta = {c.descricao: c.id for c in s.scalars(select(ContaBancaria))}
    criados = []
    for conta in sorted(por_conta):
        novo = svc_lotes.criar(s, {"nome": _nome_padrao(usuario, conta),
                                   "conta_bancaria_id": ids_conta.get(conta)}, usuario)
        mover(s, usuario, por_conta[conta], lote_id=novo.id)
        criados.append(novo.nome)
    for g in _meus_lotes(s, usuario.id):
        if not s.scalars(select(LoteItem).where(LoteItem.lote_id == g.id)).first() \
                and g.nome not in criados:
            registrar_evento(s, "lote", g.id, "EXCLUIDO", {"nome": g.nome,
                             "motivo": "vazio depois de organizar por conta"}, usuario.id)
            s.delete(g)
    s.flush()
    return {"grupos": criados}


def renomear(s: Session, usuario: Usuario, lote_id: Any, nome: str) -> None:
    lote = s.get(Lote, int(lote_id or 0))
    nome = (nome or "").strip()
    if lote is None:
        raise ErroValidacao("Grupo não encontrado.")
    if len(nome) < 3:
        raise ErroValidacao("Dê um nome ao grupo.")
    lote.nome = nome
    s.flush()
    registrar_evento(s, "lote", lote.id, "RENOMEADO", {"nome": nome}, usuario.id)


def compartilhar(s: Session, usuario: Usuario, para_id: Any, parcela_ids: Optional[list] = None,
                 *, tirar_do_meu: bool = False) -> dict[str, Any]:
    """O "Compartilhar" do Análise de SPs: as SPs marcadas vão para o TOPO do
    lote da outra pessoa, num grupo "Enviado por <eu> em <quando>". Sem SPs
    marcadas, vai o lote inteiro, grupo a grupo, cada um com "(de <eu>, <quando>)"
    no título. O meu lote fica como está, a não ser que se peça para tirar."""
    from app.apps.erp.core.agente_dp import agora_local
    para = s.get(Usuario, int(para_id or 0))
    if para is None or not para.ativo:
        raise ErroValidacao("Escolha a pessoa.")
    if para.id == usuario.id:
        raise ErroValidacao("Escolha outra pessoa — este já é o seu lote.")
    quem, quando = usuario.nome.split()[0], f"{agora_local():%d/%m %H:%M}"
    if parcela_ids:
        ids = list(dict.fromkeys(int(i) for i in parcela_ids))
        blocos = [(f"Enviado por {quem} em {quando}", ids)]
    else:
        blocos = []
        for g in _meus_lotes(s, usuario.id):
            ids = list(s.scalars(select(LoteItem.parcela_id).where(LoteItem.lote_id == g.id)
                                 .order_by(LoteItem.ordem)).all())
            if ids:
                blocos.append((f"{g.nome} (de {quem}, {quando})", ids))
        if not blocos:
            raise ErroValidacao("O seu lote está vazio — não há o que compartilhar.")
        blocos.reverse()                 # o primeiro grupo do meu fica no topo do dela
    enviadas, primeiro = [], None
    for nome, ids in blocos:
        g = svc_lotes.criar(s, {"nome": nome}, usuario)
        g.criado_por = para.id
        primeiro = g
        for n, pid in enumerate(ids, start=1):
            s.add(LoteItem(lote_id=g.id, parcela_id=pid, ordem=n))
        enviadas += ids
    s.flush()
    registrar_evento(s, "lote", primeiro.id, "COMPARTILHADO",
                     {"de": usuario.nome, "parcelas": enviadas}, usuario.id)
    tiradas = remover(s, usuario, enviadas) if tirar_do_meu else 0
    return {"para": para.nome, "quantas": len(set(enviadas)), "grupos": len(blocos),
            "tiradas": tiradas}


def novo_por_texto(s: Session, usuario: Usuario, texto: str, nome: str = "") -> dict[str, Any]:
    """Colar SPs (a mensagem do WhatsApp, uma lista): vira um grupo novo."""
    numeros = svc_lotes.extrair_ids_sp(texto)
    if not numeros:
        raise ErroValidacao("Nenhum número de SP reconhecido no texto.")
    achado = svc_lotes.parcelas_por_sp(s, numeros)
    lote = svc_lotes.criar(s, {"nome": (nome or "").strip() or _nome_padrao(usuario, "Colado")},
                           usuario)
    rel = svc_lotes.adicionar_parcelas(s, lote.id, [x["parcela_id"] for x in achado["parcelas"]],
                                       usuario)
    return {"lote_id": lote.id, "lote_nome": lote.nome, **rel,
            "nao_encontradas": achado["nao_encontrados"]}
