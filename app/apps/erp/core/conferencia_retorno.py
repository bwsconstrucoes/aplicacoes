"""A CONFERÊNCIA DO RETORNO DA CONTABILIDADE — o agente lê o documento que
voltou e, se bate com o cadastro, conclui sozinho (26/11/2026).

O dono: *"Um simples cadastro no dependente. O DP já disparou para a
contabilidade. Cara, contabilidade respondeu, a gente leu, foi atendido,
finalizou."* E: *"A conclusão (…) pode. Mas é bom dar destaque tudo que for
feito pelo agente."*

Como funciona:
  1. a caixa de entrada casa a resposta com o pedido e arquiva o anexo
     (`email_entrada._entregar_anexos`);
  2. aqui, UMA leitura por IA tira do documento os campos que o modelo do
     pedido manda conferir (nome, CPF, cargo, salário, datas);
  3. `contabilidade.receber(lido=…)` compara com o cadastro: diferença vira
     DIVERGENTE e fica com o DP, com o de/para à vista;
  4. sem diferença, e com a rotina "conferencia" em FAZ, o pedido é
     CONCLUÍDO pelo agente — o que fecha a solicitação ligada e avisa quem
     pediu (`pessoal_solicitacoes.avisar_quem_pediu`);
  5. cada passo vai para o diário do agente (`agente_diario`), para revisão.

O que NUNCA conclui sozinho, mesmo batendo: documento que não deu para ler (sem
nome e sem CPF lidos), o desligamento (pagamento e encerramento são de gente) e
a solicitação diversa (texto livre — o DP interpreta).
"""
from __future__ import annotations

import logging
from typing import Any, Optional

from sqlalchemy.orm import Session

from app.apps.erp.db.models.cadastros import Usuario

logger = logging.getLogger(__name__)

NAO_CONCLUI_SOZINHO = ("DESLIGAMENTO", "DIVERSOS")

INSTRUCAO = (
    "Você lê um documento que o escritório de contabilidade devolveu à empresa "
    "(ficha de registro, alteração contratual, aviso de férias, comprovante de "
    "inclusão de dependente, termo, etc.). Responda SÓ com um JSON com estas "
    "chaves, deixando vazio o que o documento não mostrar com clareza — nunca "
    "invente: "
    '{"nome": "nome completo do EMPREGADO (não do dependente)", '
    '"cpf": "CPF do empregado, só números", "cargo": "cargo/função", '
    '"salario": "salário em reais, só números com ponto decimal", '
    '"admissao": "data de admissão AAAA-MM-DD", '
    '"data_saida": "data de desligamento AAAA-MM-DD", '
    '"codigo_fortes": "o código (matrícula) do empregado no sistema da '
    'contabilidade, como aparece no documento — rótulo Código, Cód. ou '
    'Matrícula —, só números; vazio se não houver", '
    '"o_que_e": "uma frase: que documento é este"}'
)
CAMPOS = ("nome", "cpf", "cargo", "salario", "admissao", "data_saida")


def ler_retorno(conteudo: bytes, nome_arquivo: str) -> dict[str, Any]:
    """Os campos que o documento mostra. Vazio quando não deu para ler."""
    from app.apps.erp.core.comum.ia_custo import contexto
    from app.apps.erp.core.documentos.leitor import ler_com_instrucao
    with contexto(operacao="conferencia_retorno_contabilidade"):
        bruto = ler_com_instrucao(conteudo, nome_arquivo, INSTRUCAO) or {}
    lido = {k: str(bruto.get(k) or "").strip() for k in CAMPOS}
    lido = {k: v for k, v in lido.items() if v}
    if bruto.get("o_que_e"):
        lido["_o_que_e"] = str(bruto["o_que_e"])[:200]
    codigo = "".join(ch for ch in str(bruto.get("codigo_fortes") or "") if ch.isdigit())
    if codigo:
        lido["_codigo_fortes"] = codigo[:10]       # com "_": não entra na comparação
    return lido


# ---------------------------------------------------------------------------
# ⚑ O ID FORTES VEM COM O RETORNO (01/12/2026). Ele: *"O agente deve coletar e
# atualizar sim o ID."* É o código da pessoa no Fortes, e é por ele que o
# Análise de SPs cruza a folha da contabilidade (que não traz CPF) com o
# cadastro. Antes vinha da planilha, digitado à mão.
#
# Duas fontes, nesta ordem:
#   1. a FICHA DE REGISTRO do Fortes em PDF tem texto — o "Código:" se lê
#      exato, sem IA e sem custo (`importadores.fichas_fortes`), e a ficha diz
#      o CPF, que tem de ser o da pessoa do pedido;
#   2. outro documento: o código que a leitura do retorno achou (`_codigo_fortes`),
#      SÓ se o CPF lido no mesmo documento for o da pessoa.
# O Fortes manda no código (decisão dele de 16/11/2026, nas fichas): achou e é
# diferente, troca — e o diário do agente diz de quanto para quanto.
# ---------------------------------------------------------------------------
def codigo_no_documento(conteudo: bytes, nome_arquivo: str, cpf: str,
                        lido: Optional[dict[str, Any]] = None) -> str:
    cpf = "".join(ch for ch in str(cpf or "") if ch.isdigit())
    if not cpf:
        return ""
    if (nome_arquivo or "").lower().endswith(".pdf") or conteudo[:4] == b"%PDF":
        try:
            from app.apps.erp.core.importadores import fichas_fortes
            for f in fichas_fortes.ler_arquivo(conteudo).get("fichas") or []:
                if f.get("cpf") == cpf and f.get("id_fortes"):
                    return "".join(ch for ch in str(f["id_fortes"]) if ch.isdigit())
        except Exception:                                # noqa: BLE001 — não é ficha: segue
            pass
    lido = lido or {}
    cpf_lido = "".join(ch for ch in str(lido.get("cpf") or "") if ch.isdigit())
    if lido.get("_codigo_fortes") and cpf_lido == cpf:
        return str(lido["_codigo_fortes"])
    return ""


def gravar_id_fortes(s: Session, colaborador_id: int, codigo: str, *,
                     pedido_id: Optional[int] = None) -> Optional[str]:
    """Grava o código (seis dígitos, com os zeros da frente, como a folha
    escreve). Devolve o código gravado, ou None se já era esse."""
    from sqlalchemy import text as _t
    from app.apps.erp.core import agente_diario
    from app.apps.erp.core.comum.auditoria import registrar_evento
    codigo = codigo.zfill(6) if codigo.isdigit() and len(codigo) < 6 else codigo
    if not codigo:
        return None
    l = s.execute(_t("SELECT nome, id_fortes FROM colaboradores WHERE id = :i"),
                  {"i": colaborador_id}).mappings().first()
    if l is None or (l["id_fortes"] or "").strip() == codigo:
        return None
    antes = (l["id_fortes"] or "").strip()
    s.execute(_t("UPDATE colaboradores SET id_fortes = :c WHERE id = :i"),
              {"c": codigo, "i": colaborador_id})
    registrar_evento(s, "colaborador", colaborador_id, "ID_FORTES_PELO_AGENTE",
                     {"antes": antes, "depois": codigo, "pedido_id": pedido_id}, None)
    agente_diario.registrar(
        s, "ATUALIZOU_ID", f"{l['nome']}: código no Fortes "
        + (f"trocado de {antes} para {codigo}" if antes else f"gravado: {codigo}")
        + " — lido no documento que a contabilidade devolveu.",
        pedido_id=pedido_id, colaborador_id=colaborador_id,
        detalhe={"antes": antes, "depois": codigo})
    return codigo


def conferir_e_talvez_concluir(s: Session, pedido_id: int, documento_id: int,
                               conteudo: bytes, nome_arquivo: str,
                               usuario: Optional[Usuario] = None) -> dict[str, Any]:
    from app.apps.erp.core import agente_diario, agente_dp
    from app.apps.erp.core import contabilidade as svc_ct

    ligada = agente_dp.modo(s, "conferencia") != "DESLIGADA"
    lido: dict[str, Any] = {}
    # O nome já diz que é o aviso: nem gasta a leitura por IA.
    so_aviso_pelo_nome = (svc_ct.ler(s, pedido_id)["template"] == "DESLIGAMENTO"
                          and svc_ct.e_so_o_aviso(nome_arquivo))
    if ligada and not so_aviso_pelo_nome:
        try:
            lido = ler_retorno(conteudo, nome_arquivo)
        except Exception:                                # noqa: BLE001
            logger.warning("ERP/conferência: não consegui ler o retorno do pedido %s",
                           pedido_id, exc_info=True)
            lido = {}
    para_comparar = {k: v for k, v in lido.items() if not k.startswith("_")}
    # ⚑ 30/12/2026 — o desligamento espera a RESCISÃO; o aviso prévio de
    # volta não fecha a espera (ver `contabilidade.e_so_o_aviso`).
    if so_aviso_pelo_nome or (
            svc_ct.ler(s, pedido_id)["template"] == "DESLIGAMENTO"
            and lido.get("_o_que_e") and svc_ct.e_so_o_aviso(lido["_o_que_e"])):
        r = svc_ct.aviso_no_lugar_da_rescisao(
            s, pedido_id, documento_id, usuario, pelo_agente=True,
            motivo=lido.get("_o_que_e") or nome_arquivo)
        from app.apps.erp.core import agente_diario
        agente_diario.registrar(
            s, "CONFERIU", f"{svc_ct.ler(s, pedido_id)['numero']}: voltou só o aviso "
            "prévio — arquivei como aviso e continuo esperando a documentação "
            "rescisória.", pedido_id=pedido_id, detalhe={"lido": lido})
        return {**r, "divergencias": [], "conferido": bool(lido), "concluiu": False}
    r = svc_ct.receber(s, pedido_id, usuario, documento_id=documento_id,
                       lido=para_comparar, pelo_agente=True)
    # O ID FORTES (01/12/2026): a ficha do Fortes se lê sem IA, então vale
    # mesmo com a conferência desligada.
    try:
        from sqlalchemy import text as _t
        pc = s.execute(_t("""SELECT p.colaborador_id, c.cpf FROM dp_pedidos p
                               JOIN colaboradores c ON c.id = p.colaborador_id
                              WHERE p.id = :p"""), {"p": pedido_id}).mappings().first()
        if pc:
            codigo = codigo_no_documento(conteudo, nome_arquivo, pc["cpf"], lido)
            if codigo:
                r["id_fortes"] = gravar_id_fortes(s, int(pc["colaborador_id"]), codigo,
                                                  pedido_id=pedido_id)
    except Exception:                                    # noqa: BLE001 — nunca derruba o retorno
        logger.warning("ERP/conferência: não consegui ler o ID Fortes do pedido %s",
                       pedido_id, exc_info=True)
    if not ligada:
        return {**r, "concluiu": False}
    p = svc_ct.ler(s, pedido_id)
    if not para_comparar:
        agente_diario.registrar(
            s, "CONFERIU", f"{p['numero']}: o documento voltou, mas não consegui ler "
            "nome nem CPF — fica para o DP conferir.", pedido_id=pedido_id,
            detalhe={"lido": lido})
        return {**r, "concluiu": False}
    if r["divergencias"]:
        diffs = "; ".join(f"{d['campo']}: no ERP {d['no_erp']}, no documento {d['no_documento']}"
                          for d in r["divergencias"])
        agente_diario.registrar(
            s, "DIVERGIU", f"{p['numero']}: o documento voltou com diferença — {diffs}. "
            "Deixei para o DP.", pedido_id=pedido_id, detalhe={"lido": lido})
        return {**r, "concluiu": False}
    conferidos = ", ".join(k for k in para_comparar)
    if p["template"] in NAO_CONCLUI_SOZINHO or agente_dp.modo(s, "conferencia") != "FAZ":
        agente_diario.registrar(
            s, "CONFERIU", f"{p['numero']}: o documento voltou e bate com o cadastro "
            f"({conferidos}). Este tipo o DP conclui.", pedido_id=pedido_id,
            detalhe={"lido": lido})
        return {**r, "concluiu": False}
    svc_ct.concluir(s, pedido_id, usuario, motivo="o agente conferiu o documento: "
                    f"bate com o cadastro ({conferidos})", pelo_agente=True)
    agente_diario.registrar(
        s, "CONCLUIU", f"{p['numero']}: o documento voltou ({lido.get('_o_que_e') or 'documento'}) "
        f"e bate com o cadastro ({conferidos}) — concluí o pedido e fechei a solicitação.",
        pedido_id=pedido_id, detalhe={"lido": lido})
    return {**r, "concluiu": True}
