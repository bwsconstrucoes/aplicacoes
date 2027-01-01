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
                               usuario: Optional[Usuario] = None, *,
                               ja_lido: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    from app.apps.erp.core import agente_diario, agente_dp
    from app.apps.erp.core import contabilidade as svc_ct

    ligada = agente_dp.modo(s, "conferencia") != "DESLIGADA"
    lido: dict[str, Any] = {}
    # O nome já diz que é o aviso: nem gasta a leitura por IA.
    so_aviso_pelo_nome = (svc_ct.ler(s, pedido_id)["template"] == "DESLIGAMENTO"
                          and svc_ct.e_so_o_aviso(nome_arquivo))
    if ja_lido is not None:
        lido = dict(ja_lido)            # a leitura da rescisão já foi feita
    elif ligada and not so_aviso_pelo_nome:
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


# ===========================================================================
# ⚑ A RESPOSTA DA RESCISÃO LIDA INTEIRA PELA IA (30/12/2026)
#
# Ele, depois do caso dos dez desligamentos que a DRE respondeu com o aviso:
# *"Será que a gente não poderia usar a IA para a leitura desses e-mails? Para
# ter um resultado mais assertivo?"* — e, decidido: *"pode fazer, e se tiver
# como sanar a pane lá das SDP também"*.
#
# O que muda para o pedido de DESLIGAMENTO:
#   · TODOS os anexos são lidos (antes, só o primeiro), e a leitura recebe o
#     TEXTO DO E-MAIL junto — "segue o aviso registrado" no corpo pesa;
#   · cada anexo cai numa de três: RESCISAO, AVISO ou OUTRO;
#   · algum é RESCISÃO → é o retorno (conferido como sempre);
#     todos AVISO → arquiva como aviso e continua esperando;
#     o resto → NÃO assume mais que é a rescisão: o pedido continua esperando
#     e o passo diz ao DP para conferir (botão "é a documentação rescisória").
# O nome do arquivo poupa a IA quando já diz que é aviso; com a conferência
# desligada, só o nome decide — e o que ele não decide vai para o DP.
#
# CUSTO: uma leitura por anexo de resposta a pedido de desligamento — antes era
# uma por resposta. Na prática, um ou dois anexos por e-mail.
# ===========================================================================
INSTRUCAO_RESCISAO = INSTRUCAO[:-1] + (
    ', "categoria": "RESCISAO se for documentação rescisória (termo de rescisão '
    '— TRCT —, termo de quitação, recibo ou cálculo da rescisão, guias do FGTS '
    'rescisório, seguro-desemprego, chave de saque); AVISO se for só o aviso '
    'prévio (assinado, registrado ou o comunicado do aviso); OUTRO se for '
    'qualquer outra coisa"}'
)
CATEGORIAS = ("RESCISAO", "AVISO", "OUTRO")


def ler_retorno_da_rescisao(conteudo: bytes, nome_arquivo: str,
                            corpo_do_email: str = "") -> dict[str, Any]:
    """Os campos de `ler_retorno` mais `_categoria`. Vazio quando não deu."""
    from app.apps.erp.core.comum.ia_custo import contexto
    from app.apps.erp.core.documentos.leitor import ler_com_instrucao
    dica = ""
    if (corpo_do_email or "").strip():
        dica = ("Texto do e-mail em que este arquivo veio (ajuda a dizer o que ele é): "
                + corpo_do_email.strip()[:1500])
    with contexto(operacao="conferencia_retorno_rescisao"):
        bruto = ler_com_instrucao(conteudo, nome_arquivo, INSTRUCAO_RESCISAO, dica) or {}
    lido = {k: str(bruto.get(k) or "").strip() for k in CAMPOS}
    lido = {k: v for k, v in lido.items() if v}
    if bruto.get("o_que_e"):
        lido["_o_que_e"] = str(bruto["o_que_e"])[:200]
    codigo = "".join(ch for ch in str(bruto.get("codigo_fortes") or "") if ch.isdigit())
    if codigo:
        lido["_codigo_fortes"] = codigo[:10]
    cat = str(bruto.get("categoria") or "").strip().upper()
    if cat in CATEGORIAS:
        lido["_categoria"] = cat
    return lido


def categoria_pelo_nome(nome_arquivo: str) -> Optional[str]:
    from app.apps.erp.core import contabilidade as svc_ct
    if svc_ct.e_so_o_aviso(nome_arquivo):
        return "AVISO"
    if svc_ct.tem_pista_da_rescisao(nome_arquivo):
        return "RESCISAO"
    return None


def classificar(s: Session, conteudo: bytes, nome_arquivo: str,
                corpo_do_email: str = "") -> tuple[Optional[str], dict[str, Any]]:
    """(categoria ou None, o que foi lido). O nome que diz AVISO poupa a IA;
    no resto, a leitura manda — ela viu o conteúdo, o nome não."""
    from app.apps.erp.core import agente_dp
    pelo_nome = categoria_pelo_nome(nome_arquivo)
    if pelo_nome == "AVISO" or agente_dp.modo(s, "conferencia") == "DESLIGADA":
        return pelo_nome, {}
    try:
        lido = ler_retorno_da_rescisao(conteudo, nome_arquivo, corpo_do_email)
    except Exception:                                    # noqa: BLE001
        logger.warning("ERP/conferência: não consegui ler %s", nome_arquivo, exc_info=True)
        lido = {}
    return lido.pop("_categoria", None) or pelo_nome, lido


def conferir_resposta_da_rescisao(s: Session, pedido_id: int,
                                  arquivos: list[tuple[int, bytes, str]],
                                  corpo_do_email: str = "",
                                  usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """A resposta da contabilidade a um pedido de DESLIGAMENTO, com todos os
    anexos já arquivados: `arquivos` = [(documento_id, conteúdo, nome)]."""
    from app.apps.erp.core import agente_diario
    from app.apps.erp.core import contabilidade as svc_ct
    lidos = [(doc, cont, nome, *classificar(s, cont, nome, corpo_do_email))
             for doc, cont, nome in arquivos]
    numero = svc_ct.ler(s, pedido_id)["numero"]
    for doc, _c, _n, cat, _l in lidos:
        if cat == "AVISO":
            svc_ct.retipar_como_aviso(s, pedido_id, doc)
    resc = next((x for x in lidos if x[3] == "RESCISAO"), None)
    if resc:
        doc, cont, nome, _cat, lido = resc
        return conferir_e_talvez_concluir(s, pedido_id, doc, cont, nome, usuario,
                                          ja_lido=lido)
    if lidos and all(x[3] == "AVISO" for x in lidos):
        doc, _c, nome, _cat, lido = lidos[0]
        r = svc_ct.aviso_no_lugar_da_rescisao(
            s, pedido_id, doc, usuario, pelo_agente=True,
            motivo=lido.get("_o_que_e") or nome)
        agente_diario.registrar(
            s, "CONFERIU", f"{numero}: voltou só o aviso prévio — arquivei como "
            "aviso e continuo esperando a documentação rescisória.",
            pedido_id=pedido_id, detalhe={"arquivos": [x[2] for x in lidos]})
        return {**r, "divergencias": [], "concluiu": False}
    doc = next((x[0] for x in lidos if x[3] != "AVISO"), lidos[0][0] if lidos else None)
    descricao = "; ".join(f"{x[2]}: {x[4].get('_o_que_e') or x[3] or 'não li'}" for x in lidos)
    r = svc_ct.retorno_a_conferir(s, pedido_id, doc, usuario, motivo=descricao,
                                  pelo_agente=True)
    agente_diario.registrar(
        s, "CONFERIU", f"{numero}: a contabilidade mandou arquivo que não reconheci "
        f"como documentação rescisória ({descricao}). Deixei para o DP conferir.",
        pedido_id=pedido_id, detalhe={"arquivos": [x[2] for x in lidos]})
    return {**r, "divergencias": [], "concluiu": False}


# ---------------------------------------------------------------------------
# ⚑ O CONSERTO DOS QUE JÁ PASSARAM (30/12/2026): o pedido de desligamento
# marcado como "respondido" antes desta leitura é lido de novo, UMA vez — a
# rodada diária do agente chama. Só mexe em quem ainda está esperando a
# documentação ir para a obra; o que já seguiu adiante provou ser a rescisão.
# ---------------------------------------------------------------------------
def reconferir_retornos_de_rescisao(s: Session, limite: int = 30) -> dict[str, int]:
    from sqlalchemy import text as _t
    from app.apps.erp.core import contabilidade as svc_ct
    from app.apps.erp.core import desligamento_processo as proc
    from app.apps.erp.core.documentos import armazenamento
    linhas = s.execute(_t("""
        SELECT p.id, p.documento_id, d.nome_original, d.anexo_id,
               sol.id AS sol_id, sol.colaborador_id, sol.criado_em
          FROM dp_pedidos p
          JOIN dp_solicitacoes sol ON sol.id = p.solicitacao_id
          LEFT JOIN documentos d ON d.id = p.documento_id
         WHERE p.template = 'DESLIGAMENTO' AND p.situacao = 'RESPONDIDO'
           AND sol.situacao = 'EM_ANDAMENTO'
           AND NOT (p.dados ? 'retorno_reconferido')
         ORDER BY p.id LIMIT :n"""), {"n": limite}).mappings().all()
    conta = {"olhou": 0, "aviso": 0, "a_conferir": 0, "rescisao": 0}
    for l in linhas:
        conta["olhou"] += 1
        try:
            with s.begin_nested():
                sol = {"id": l["sol_id"], "colaborador_id": l["colaborador_id"],
                       "criado_em": l["criado_em"]}
                ped = {"id": l["id"]}
                if proc._devolucao(s, sol, ped) is None and l["documento_id"]:
                    nome = l["nome_original"] or ""
                    cat = categoria_pelo_nome(nome)
                    lido: dict[str, Any] = {}
                    if cat != "AVISO" and l["anexo_id"]:
                        cont = armazenamento.conteudo_de(s, armazenamento.obter(s, int(l["anexo_id"])))
                        cat, lido = classificar(s, cont, nome)
                    if cat == "AVISO":
                        svc_ct.aviso_no_lugar_da_rescisao(
                            s, int(l["id"]), int(l["documento_id"]), None,
                            pelo_agente=True,
                            motivo="lido de novo: " + (lido.get("_o_que_e") or nome))
                        conta["aviso"] += 1
                    elif cat != "RESCISAO":
                        svc_ct.retorno_a_conferir(
                            s, int(l["id"]), int(l["documento_id"]), None,
                            pelo_agente=True,
                            motivo="lido de novo: " + (lido.get("_o_que_e") or nome or "sem nome"))
                        conta["a_conferir"] += 1
                    else:
                        conta["rescisao"] += 1
                s.execute(_t("""UPDATE dp_pedidos SET dados = coalesce(dados, '{}'::jsonb)
                                   || '{"retorno_reconferido": "1"}'::jsonb WHERE id = :i"""),
                          {"i": l["id"]})
        except Exception:                                # noqa: BLE001 — um não trava os outros
            logger.warning("ERP/conferência: não reconferi o pedido %s", l["id"], exc_info=True)
    return conta
