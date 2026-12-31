# ============================================================================
# ERP — core/pagamentos/comprovante.py
# Baixa a partir do COMPROVANTE do banco — o fluxo que hoje vive no
# baixabradesco, agora dentro do ERP e sem depender do Make.
#
# O financeiro manda o PDF (ou a foto) do comprovante; o sistema:
#   1. lê o documento (mesmo leitor do lançamento: PDF com texto, digitalizado
#      ou foto de celular);
#   2. procura a parcela correspondente por valor, data e nome do favorecido,
#      além do número da SP quando ele aparece no comprovante;
#   3. dá a baixa e GUARDA O COMPROVANTE anexado ao título, no Dropbox —
#      que é o que permite achar o documento depois sem garimpar e-mail;
#   4. quando não tem certeza, devolve os candidatos ranqueados em vez de
#      chutar. Nada é baixado no escuro.
#
# Também reconhece comprovante de TRANSFERÊNCIA entre contas próprias e de
# TARIFA, propondo a movimentação em vez de procurar título que não existe.
# ============================================================================
from __future__ import annotations

import hashlib
import logging
import os
import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from difflib import SequenceMatcher
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.apps.erp.core.cadastros.validadores import somente_digitos
from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.core.documentos.leitor import ErroLeitura, ler_documento
from app.apps.erp.core.pagamentos.conciliacao import _normalizar, classificar_extrato
from app.apps.erp.db.models.cadastros import ContaBancaria, Usuario
from app.apps.erp.db.models.financeiro import (
    Anexo, EspecieTitulo, Parcela, StatusParcela, StatusTitulo, Titulo,
)

logger = logging.getLogger(__name__)

JANELA_DIAS = 7
# Pagou A MAIS e o comprovante traz o número do título: até este tanto da
# parcela o sistema entende sozinho como juros/multa (20/12/2026, o dono:
# "quando a diferença é pequena, o sistema automaticamente já entende como
# juros e lança"). Acima disso, pede confirmação.
JUROS_AUTOMATICO = Decimal("0.10")   # ⚠️ fora de uso desde 21/12/2026: vale o comprovante
CONFIANCA_AUTOMATICA = 0.80


# ---------------------------------------------------------------------------
# Armazenamento
# ---------------------------------------------------------------------------
def guardar_anexo(s: Session, conteudo: bytes, nome_arquivo: str, *,
                  entidade_tipo: str, entidade_id: int,
                  usuario: Optional[Usuario] = None,
                  categoria: str = "COMPROVANTE") -> Optional[Anexo]:
    """Guarda o comprovante NO BANCO, comprimido — sem Dropbox."""
    from app.apps.erp.core.documentos.armazenamento import salvar
    return salvar(s, conteudo, nome_arquivo, entidade_tipo=entidade_tipo,
                  entidade_id=entidade_id, categoria=categoria, usuario=usuario)


# ---------------------------------------------------------------------------
# Leitura e busca
# ---------------------------------------------------------------------------
def _valor(v: Any) -> Optional[Decimal]:
    try:
        return Decimal(str(v)).quantize(Decimal("0.01")) if str(v or "").strip() else None
    except Exception:
        return None


def _data(v: Any) -> Optional[date]:
    try:
        return date.fromisoformat(str(v)[:10]) if v else None
    except ValueError:
        return None


def _sp_no_texto(dados: dict[str, Any]) -> Optional[str]:
    """O número da SP costuma vir no campo de identificação do pagamento."""
    alvo = " ".join(str(dados.get(c) or "") for c in
                    ("descricao", "observacoes", "numero_documento", "emitente_nome"))
    m = re.search(r"\bSP\s?0*(\d{1,6})\b", alvo, re.IGNORECASE)
    return f"SP{int(m.group(1)):06d}" if m else None


def _semelhanca(a: str, b: str) -> float:
    na, nb = _normalizar(a), _normalizar(b)
    if not na or not nb:
        return 0.0
    if na in nb or nb in na:
        return 0.95
    return SequenceMatcher(None, na, nb).ratio()


def parcelas_em_aberto(s: Session) -> list[Parcela]:
    """As parcelas que um comprovante pode baixar. Uma consulta só — quem
    confere vários comprovantes de uma vez carrega isto uma vez e reusa."""
    stmt = (select(Parcela).join(Titulo, Parcela.titulo_id == Titulo.id)
            .where(Parcela.status.in_([StatusParcela.ABERTA, StatusParcela.AGENDADA]),
                   Titulo.especie == EspecieTitulo.PAGAR,
                   # o espelho do OMIE é baixado pelo OMIE (sincronia, 12/12/2026)
                   Titulo.origem != "OMIE_SINCRONIA",
                   Titulo.status.in_([StatusTitulo.APROVADO, StatusTitulo.PAGO_PARCIAL]))
            .options(selectinload(Parcela.titulo).selectinload(Titulo.fornecedor)))
    return list(s.scalars(stmt).all())


def _mesmo_numero(t: Titulo, numero_sp: Optional[str], referencia: str) -> bool:
    """O número escrito no comprovante é desta SP?

    Vale o número do ERP ("SP001234" ou "001234") e o número do card do
    Pipefy (`ref_pipefy`), que é o que a equipe escreve na descrição do
    pagamento desde sempre — o leitor do banco o devolve como `referencia`."""
    if numero_sp and t.numero_sp == numero_sp:
        return True
    ref = somente_digitos(referencia or "").lstrip("0")
    if not ref:
        return False
    return ref in (somente_digitos(t.numero_sp or "").lstrip("0"),
                   somente_digitos(getattr(t, "ref_pipefy", "") or "").lstrip("0"))


def _candidatas(s: Session, *, valor: Decimal, data_pg: Optional[date],
                favorecido: str, documento: str,
                numero_sp: Optional[str], referencia: str = "",
                parcelas: Optional[list] = None) -> list[dict[str, Any]]:
    """Parcelas em aberto que combinam com o comprovante, ranqueadas."""
    if parcelas is None:
        parcelas = parcelas_em_aberto(s)

    saida = []
    for p in parcelas:
        t = p.titulo
        pontos, motivos = 0.0, []

        if abs(Decimal(p.valor) - valor) <= Decimal("0.01"):
            pontos += 0.55
            motivos.append("valor exato")
        else:
            continue                        # valor diferente não é candidato

        if _mesmo_numero(t, numero_sp, referencia):
            pontos += 0.35
            motivos.append(f"nº {numero_sp or referencia} no comprovante")

        doc_credor = somente_digitos(t.fornecedor.cnpj_cpf or "")
        if documento and doc_credor and somente_digitos(documento) == doc_credor:
            pontos += 0.25
            motivos.append("CNPJ/CPF confere")

        sim = _semelhanca(favorecido, t.fornecedor.razao_social)
        if sim >= 0.80:
            pontos += 0.20
            motivos.append(f"favorecido {sim:.0%}")
        elif favorecido and sim < 0.40:
            pontos -= 0.15
            motivos.append("favorecido diverge")

        if data_pg:
            dias = abs((p.vencimento - data_pg).days)
            if dias <= 2:
                pontos += 0.12
                motivos.append("vence na data do pagamento")
            elif dias <= JANELA_DIAS:
                pontos += 0.06
                motivos.append(f"vencimento a {dias} dia(s)")

        saida.append({
            "parcela_id": p.id, "titulo_id": t.id, "numero_sp": t.numero_sp,
            "credor": t.fornecedor.razao_social, "documento": t.fornecedor.cnpj_cpf,
            "descricao": t.descricao, "valor": float(p.valor),
            "vencimento": p.vencimento.isoformat(),
            "confianca": round(min(pontos, 1.0), 3), "motivos": motivos,
        })
    saida.sort(key=lambda x: x["confianca"], reverse=True)
    return saida


# ---------------------------------------------------------------------------
# A TRAVA CONTRA BAIXAR DUAS VEZES
#
# Pedido do dono, com estas palavras: "o sistema realmente não pode baixar duas
# vezes, precisa barrar". Até 07/09/2026 não havia trava nenhuma aqui — o mesmo
# comprovante processado de novo dava outra baixa, calado.
#
# E ele CHEGA repetido, não é hipótese: é encaminhado do banco e também anexado
# na tela; o Make reprocessa um e-mail; alguém manda de novo achando que o
# primeiro não foi.
#
# COMO A TRAVA FUNCIONA, e por que é assim:
#
#   - Ela mora no BANCO, em restrição única (migração 042). Não numa lista
#     carregada em memória, como a do `baixabradesco` — aquela falha LIBERANDO
#     quando a leitura dela dá erro, que é o pior jeito de uma trava falhar.
#   - O registro é gravado ANTES da baixa. Se a restrição recusar, nada
#     acontece: a baixa nem chega a ser tentada. A trava é o portão, não o
#     aviso depois do fato.
#   - Ela FALHA FECHANDO: não conseguiu registrar, não baixa. Baixa que não
#     aconteceu é aborrecimento — alguém repete. Baixa em dobro é dinheiro
#     saindo duas vezes e conciliação bagunçada.
#   - O hash é do CONTEÚDO e NÃO inclui o nome do arquivo. Esse era o maior
#     buraco da trava antiga: renomear passava.
# ---------------------------------------------------------------------------
def impressao_do_arquivo(conteudo: bytes) -> str:
    """A identidade do arquivo: só o conteúdo. O nome não entra."""
    return hashlib.sha256(conteudo or b"").hexdigest()


def ja_processado(s: Session, conteudo: bytes) -> Optional[dict[str, Any]]:
    """Este arquivo já passou por aqui? Devolve o que aconteceu da outra vez."""
    from app.apps.erp.db.models.financeiro import ComprovanteLido
    achado = s.scalars(select(ComprovanteLido).where(
        ComprovanteLido.hash_conteudo == impressao_do_arquivo(conteudo))).first()
    if achado is None:
        return None
    return _resumo_do_registro(s, achado)


def _resumo_do_registro(s: Session, achado) -> dict[str, Any]:
    """O que a tela precisa saber sobre uma leitura anterior."""
    titulo = s.get(Titulo, achado.titulo_id) if achado.titulo_id else None
    return {
        "id": achado.id, "situacao": achado.situacao,
        "titulo_id": achado.titulo_id,
        "numero_sp": getattr(titulo, "numero_sp", None),
        "valor": float(achado.valor) if achado.valor is not None else None,
        "data_pagamento": (achado.data_pagamento.isoformat()
                           if achado.data_pagamento else None),
        "favorecido": achado.favorecido,
        "quando": achado.criado_em.isoformat() if achado.criado_em else None,
        "origem": achado.origem,
        "arquivo": achado.nome_arquivo,
    }


def _leitura_anterior(s: Session, *, parcela_id: int, valor, data_pg) -> Optional[dict[str, Any]]:
    """Quem baixou este pagamento antes — para a tela poder apontar o caminho."""
    from app.apps.erp.db.models.financeiro import ComprovanteLido
    achado = s.scalars(select(ComprovanteLido).where(
        ComprovanteLido.parcela_id == parcela_id,
        ComprovanteLido.valor == valor,
        ComprovanteLido.data_pagamento == data_pg)).first()
    return _resumo_do_registro(s, achado) if achado is not None else None


def _registrar_leitura(s: Session, *, conteudo: bytes, nome_arquivo: str,
                       origem: str, situacao: str, leitura: dict[str, Any],
                       parcela_id: Optional[int] = None,
                       titulo_id: Optional[int] = None,
                       mensagem: str = "",
                       usuario: Optional[Usuario] = None):
    """Grava a leitura. É esta gravação que a restrição do banco julga.

    Chamada ANTES da baixa quando há parcela: se o banco recusar, a baixa não
    chega a acontecer.
    """
    from app.apps.erp.db.models.financeiro import ComprovanteLido
    registro = ComprovanteLido(
        hash_conteudo=impressao_do_arquivo(conteudo),
        nome_arquivo=nome_arquivo or None,
        tamanho_bytes=len(conteudo or b""),
        origem=origem, situacao=situacao,
        titulo_id=titulo_id, parcela_id=parcela_id,
        valor=_valor(leitura.get("valor")) if leitura.get("valor") is not None else None,
        data_pagamento=_data(leitura.get("data")),
        favorecido=(leitura.get("favorecido") or "")[:200] or None,
        documento=(leitura.get("documento") or "")[:40] or None,
        mensagem=(mensagem or "")[:500] or None,
        usuario_id=usuario.id if usuario else None)
    s.add(registro)
    s.flush()                 # é aqui que a restrição única fala
    return registro


def _duplicado(anterior: dict[str, Any]) -> dict[str, Any]:
    """A resposta para comprovante repetido. Diz ONDE ele já deu baixa — sem
    isso a pessoa acha que o sistema engoliu o arquivo."""
    onde = (f" no título {anterior['numero_sp']}" if anterior.get("numero_sp") else "")
    quando = (anterior.get("quando") or "")[:10]
    if quando:
        try:
            quando = f", em {date.fromisoformat(quando):%d/%m/%Y}"
        except ValueError:
            quando = ""
    return {"situacao": "DUPLICADO",
            "leitura": {"arquivo": anterior.get("arquivo"),
                        "valor": anterior.get("valor"),
                        "data": anterior.get("data_pagamento"),
                        "favorecido": anterior.get("favorecido")},
            "candidatas": [], "anterior": anterior,
            "mensagem": f"Este comprovante já foi processado{onde}{quando}. "
                        f"Nenhuma baixa nova foi feita."}


def processar_comprovante(s: Session, conteudo: bytes, nome_arquivo: str, *,
                          conta_bancaria_id: Optional[int] = None,
                          baixar_automatico: bool = True,
                          origem: str = "TELA",
                          usuario: Optional[Usuario] = None,
                          lido: Optional[dict[str, Any]] = None,
                          parcelas: Optional[list] = None,
                          guardar_pendente: bool = False) -> dict[str, Any]:
    """Lê o comprovante, encontra o título e dá a baixa, anexando o documento.

    ANTES DE QUALQUER COISA, confere se este arquivo já passou por aqui — e a
    conferência vem primeiro de propósito: ler de novo custa inteligência
    artificial, e o resultado seria jogado fora.
    """
    from app.apps.erp.core.comum.ia_custo import contexto

    repetido = ja_processado(s, conteudo)
    if repetido is not None:
        logger.info("ERP: comprovante repetido (%s) — nenhuma baixa nova",
                    nome_arquivo)
        return _duplicado(repetido)

    # `lido` vem pronto quando o texto do banco já foi lido sem IA
    # (`baixa_automatica.ler_sem_ia`, 16/12/2026). Só sem ele a IA é chamada.
    if lido is None:
        try:
            with contexto(operacao="comprovante_pagamento",
                          usuario_id=(usuario.id if usuario else None)):
                lido = ler_documento(conteudo, nome_arquivo,
                                     dica_usuario="É um comprovante de pagamento bancário. "
                                                  "O emitente é o FAVORECIDO que recebeu.")
        except ErroLeitura as e:
            raise ErroValidacao(f"Não consegui ler o comprovante: {e}")

    if lido.get("recusado"):
        msg = ("O banco NÃO efetivou este pagamento (operação não realizada ou "
               "pendente de aprovação). Nenhuma baixa foi feita.")
        _registrar_leitura(s, conteudo=conteudo, nome_arquivo=nome_arquivo,
                           origem=origem, situacao="RECUSADO",
                           leitura={"arquivo": nome_arquivo}, mensagem=msg,
                           usuario=usuario)
        return {"situacao": "RECUSADO", "leitura": {"arquivo": nome_arquivo},
                "candidatas": [], "mensagem": msg}

    valor = _valor(lido.get("valor_total"))
    data_pg = _data(lido.get("data_emissao"))
    favorecido = (lido.get("emitente_nome") or "").strip()
    documento = lido.get("emitente_documento") or ""
    numero_sp = _sp_no_texto(lido)
    referencia = str(lido.get("referencia") or "")
    acrescimo = _valor(lido.get("acrescimos")) or Decimal("0")

    resumo = {
        "arquivo": nome_arquivo, "valor": float(valor) if valor else None,
        "data": data_pg.isoformat() if data_pg else None,
        "favorecido": favorecido, "documento": documento,
        "numero_sp_no_comprovante": numero_sp,
        "confianca_leitura": lido.get("confianca"),
        "origem_leitura": lido.get("origem_leitura"),
        "observacoes": lido.get("observacoes"),
        "referencia": referencia or None,
        "acrescimos": float(acrescimo) if acrescimo else None,
        "conta_origem": lido.get("conta_origem") or None,
    }

    def _pendente(situacao: str, msg: str, extra: dict[str, Any]) -> dict[str, Any]:
        """Registra a leitura e, pedindo, guarda o arquivo junto — é o que deixa
        a pessoa confirmar depois, na tela, sem mandar o comprovante de novo."""
        reg = _registrar_leitura(s, conteudo=conteudo, nome_arquivo=nome_arquivo,
                                 origem=origem, situacao=situacao, leitura=resumo,
                                 mensagem=msg, usuario=usuario)
        if guardar_pendente:
            guardar_anexo(s, conteudo, nome_arquivo, entidade_tipo="comprovante_lido",
                          entidade_id=reg.id, usuario=usuario)
        return {"situacao": situacao, "leitura": resumo, "leitura_id": reg.id,
                "mensagem": msg, **extra}

    if valor is None:
        msg = ("Não foi possível ler o valor do comprovante. Envie outra "
               "imagem ou registre a baixa manualmente.")
        _registrar_leitura(s, conteudo=conteudo, nome_arquivo=nome_arquivo,
                           origem=origem, situacao="ILEGIVEL", leitura=resumo,
                           mensagem=msg, usuario=usuario)
        return {"situacao": "ILEGIVEL", "leitura": resumo, "candidatas": [],
                "mensagem": msg}

    # comprovante que não é pagamento de título
    tipo = classificar_extrato(
        f"{lido.get('descricao','')} {lido.get('observacoes','')}", favorecido)
    if tipo in ("TARIFA", "IOF", "TRANSFERENCIA_PROPRIA", "RENDIMENTO"):
        msg = (f"O comprovante parece ser {tipo.replace('_',' ').lower()} — "
               f"registre como movimentação, não como baixa de título.")
        _registrar_leitura(s, conteudo=conteudo, nome_arquivo=nome_arquivo,
                           origem=origem, situacao="MOVIMENTACAO", leitura=resumo,
                           mensagem=msg, usuario=usuario)
        return {"situacao": "MOVIMENTACAO", "leitura": resumo, "candidatas": [],
                "classificacao": tipo, "mensagem": msg}

    if parcelas is None:
        parcelas = parcelas_em_aberto(s)
    candidatas = _candidatas(s, valor=valor, data_pg=data_pg, favorecido=favorecido,
                             documento=documento, numero_sp=numero_sp,
                             referencia=referencia, parcelas=parcelas)
    juros = Decimal("0")
    if not candidatas and acrescimo > 0:
        # Pago com juros ou multa: o comprovante traz o TOTAL, a parcela tem o
        # valor original. Procura pelo valor sem o acréscimo. Decisão do dono
        # em 16/12/2026: "a diferença lança como juros" — a baixa registra o
        # valor da parcela e o acréscimo vira um lançamento de juros (6.1.02),
        # na mesma conta, na obra do título. Segue a mesma régua de confiança
        # de qualquer comprovante: decidido, baixa sozinho; ambíguo, confirma.
        sem_juros = _candidatas(s, valor=valor - acrescimo, data_pg=data_pg,
                                favorecido=favorecido, documento=documento,
                                numero_sp=numero_sp, referencia=referencia,
                                parcelas=parcelas)
        if sem_juros:
            candidatas, juros = sem_juros, acrescimo
    # ⚑ 20/12/2026 — O NÚMERO DO TÍTULO NO COMPROVANTE, COM VALOR DIFERENTE.
    # O robô agenda levando o número do título, e o banco devolve no
    # comprovante. O dono: "vem um comprovante que o valor não bateu
    # integralmente com o título e ele baixou parcial porque casou a informação
    # do título com aquele valor menor (…) ou integral, e quando a diferença é
    # pequena, o sistema automaticamente já entende como juros e lança."
    # Só decide sozinho com UM título com aquele número e sem CNPJ divergente.
    modo_numero = None
    if not candidatas and (numero_sp or referencia):
        mesmos = {}
        for p in parcelas:
            if _mesmo_numero(p.titulo, numero_sp, referencia):
                mesmos.setdefault(p.titulo_id, []).append(p)
        if len(mesmos) == 1:
            abertas = sorted(next(iter(mesmos.values())),
                             key=lambda p: (abs(Decimal(p.valor) - valor), p.vencimento))
            p0, t0 = abertas[0], abertas[0].titulo
            dif = (valor - Decimal(p0.valor)).quantize(Decimal("0.01"))
            doc_credor = somente_digitos(t0.fornecedor.cnpj_cpf or "") if t0.fornecedor else ""
            doc_diverge = bool(documento and doc_credor
                               and somente_digitos(documento) != doc_credor)
            if not doc_diverge and dif < 0:
                modo_numero = "PARCIAL"
            elif not doc_diverge and dif > 0 and acrescimo > 0 and abs(acrescimo - dif) <= Decimal("0.01"):
                # ⚑ 21/12/2026 — sem régua de porcentagem. O dono: "os
                # comprovantes têm a informação de juros e acréscimos, portanto
                # não precisa dessa régua de 10%". Vale o que o COMPROVANTE diz:
                # os acréscimos dele explicam a diferença, é juros — de
                # qualquer tamanho. Sem acréscimo no comprovante, a diferença
                # não se presume juros: a pessoa confirma.
                modo_numero = "JUROS"
            motivo = (f"nº {numero_sp or referencia} no comprovante; pago "
                      f"{'a menos' if dif < 0 else 'a mais'} que a parcela "
                      f"(diferença de R$ {abs(dif)})")
            candidatas = [{
                "parcela_id": p0.id, "titulo_id": t0.id, "numero_sp": t0.numero_sp,
                "credor": t0.fornecedor.razao_social if t0.fornecedor else "",
                "documento": t0.fornecedor.cnpj_cpf if t0.fornecedor else "",
                "descricao": t0.descricao, "valor": float(p0.valor),
                "vencimento": p0.vencimento.isoformat(),
                "confianca": 0.9 if modo_numero else 0.5,
                "motivos": [motivo] + (["CNPJ/CPF diverge"] if doc_diverge else []),
                "diferenca": float(dif)}]
            if modo_numero == "JUROS":
                juros = dif

    if not candidatas:
        msg = (f"Nenhuma parcela em aberto de R$ {valor} para um credor parecido "
               f"com {favorecido or 'o favorecido do comprovante'}. O pagamento "
               f"pode não ter sido lançado.")
        return _pendente("SEM_TITULO", msg, {"candidatas": []})

    melhor = candidatas[0]
    segundo = candidatas[1]["confianca"] if len(candidatas) > 1 else 0.0
    decidido = (melhor["confianca"] >= CONFIANCA_AUTOMATICA
                and melhor["confianca"] - segundo >= 0.15)

    if not (baixar_automatico and decidido):
        msg = ("Mais de uma parcela combina — confirme qual."
               if segundo >= melhor["confianca"] - 0.15
               else "Confiança insuficiente para baixar sozinho — confirme.")
        # Fica registrado SEM parcela: a leitura aconteceu, a baixa não. Assim o
        # mesmo arquivo não é lido de novo (e não gasta IA de novo), e quando a
        # pessoa confirmar, é `confirmar_leitura` que fecha o registro.
        return _pendente("CONFIRMAR", msg, {"candidatas": candidatas[:5]})

    conta = conta_para_baixa(s, parcela_id=melhor["parcela_id"],
                             conta_bancaria_id=conta_bancaria_id,
                             conta_origem=lido.get("conta_origem"))
    if conta is None:
        raise ErroValidacao("Nenhuma conta bancária cadastrada para registrar a baixa.")

    # A TRAVA, ANTES DA BAIXA. Se este pagamento — esta parcela, este valor,
    # este dia — já foi baixado por outro arquivo, o banco recusa aqui e a
    # baixa não chega a ser tentada.
    from sqlalchemy.exc import IntegrityError
    # O DIA DA BAIXA entra no registro mesmo quando o comprovante não trouxe
    # data: é ele que a restrição única compara. Guardar vazio deixaria a
    # trava dormindo — no Postgres, dois vazios não são iguais entre si.
    data_efetiva = data_pg or date.today()
    ponto = s.begin_nested()
    try:
        registro = _registrar_leitura(
            s, conteudo=conteudo, nome_arquivo=nome_arquivo, origem=origem,
            situacao="BAIXADO", leitura={**resumo, "data": data_efetiva.isoformat()},
            parcela_id=melhor["parcela_id"],
            titulo_id=melhor["titulo_id"], usuario=usuario,
            mensagem=f"{melhor['numero_sp']} baixado por comprovante.")
    except IntegrityError:
        ponto.rollback()
        logger.info("ERP: pagamento já baixado antes — %s, R$ %s em %s",
                    melhor["numero_sp"], valor, data_pg)
        return {"situacao": "DUPLICADO", "leitura": resumo, "candidatas": [],
                "anterior": _leitura_anterior(s, parcela_id=melhor["parcela_id"],
                                              valor=valor, data_pg=data_efetiva),
                "mensagem": f"{melhor['numero_sp']} já tem uma baixa de R$ {valor} "
                            f"nesta data. Nenhuma baixa nova foi feita — se o "
                            f"pagamento foi mesmo em dobro, registre pela tela "
                            f"de pagamentos, com justificativa."}

    from app.apps.erp.core.pagamentos import service as svc_pag
    resta = None
    if modo_numero == "PARCIAL":
        from app.apps.erp.core.pagamentos.comprovante_titulo import separar_o_resto
        resta = separar_o_resto(s, s.get(Parcela, melhor["parcela_id"]), valor, usuario)
    pg = svc_pag.registrar_pagamento(
        s, parcela_id=melhor["parcela_id"], conta_bancaria_id=conta.id,
        data_pagamento=data_efetiva, usuario=usuario, robo=True)
    registro.pagamento_id = pg.id

    anexo = guardar_anexo(s, conteudo, nome_arquivo, entidade_tipo="titulo",
                          entidade_id=melhor["titulo_id"], usuario=usuario)
    if anexo is not None:
        pg.comprovante_anexo_id = anexo.id
    s.flush()
    aviso_juros = lancar_juros(s, pg, juros, usuario)
    registrar_evento(s, "titulo", melhor["titulo_id"], "BAIXA_POR_COMPROVANTE", {
        "numero_sp": melhor["numero_sp"], "valor": str(valor),
        "data": data_efetiva.isoformat(),
        "confianca": melhor["confianca"], "motivos": melhor["motivos"],
        "arquivo": nome_arquivo, "leitura": resumo.get("origem_leitura")},
        usuario.id if usuario else None)
    logger.info("ERP: comprovante baixou %s (confiança %.2f)",
                melhor["numero_sp"], melhor["confianca"])

    return {"situacao": "BAIXADO", "leitura": resumo, "candidatas": candidatas[:3],
            "baixa": {"numero_sp": melhor["numero_sp"], "parcela_id": melhor["parcela_id"],
                      "valor": float(pg.valor_pago),
                      "data": pg.data_pagamento.isoformat(),
                      "conta": conta.descricao, "confianca": melhor["confianca"],
                      "motivos": melhor["motivos"],
                      "anexo_id": anexo.id if anexo else None,
                      "juros": float(juros) if juros else None},
            "mensagem": f"{melhor['numero_sp']} baixado e comprovante anexado.{aviso_juros}"
                        + (f" Baixa PARCIAL: continuam em aberto R$ {resta}." if resta else "")}


def lancar_juros(s: Session, pg: Any, juros: Decimal, usuario: Optional[Usuario]) -> str:
    """Lança a diferença paga a mais como juros/multa por atraso (6.1.02), na
    conta da baixa e na obra do título (a de maior rateio), ligada ao MESMO
    anexo do comprovante — é por ele que a conciliação soma baixa + juros e
    casa com a linha única do extrato. Devolve o trecho da mensagem."""
    juros = Decimal(juros or 0).quantize(Decimal("0.01"))
    if juros <= 0:
        return ""
    from app.apps.erp.core.titulos import receber
    t = s.get(Parcela, pg.parcela_id).titulo
    rateios = sorted(t.rateios or [], key=lambda r: Decimal(r.valor), reverse=True)
    obra_id = rateios[0].obra_id if rateios else None
    if obra_id is None:
        return (f" ⚠️ Foram pagos R$ {juros} de juros, mas o título não tem obra — "
                f"lance os juros em Movimentações, com o centro de custo.")
    receber.criar_movimentacao(s, {
        "tipo": "JUROS_ATRASO", "valor": str(juros),
        "data_movimento": pg.data_pagamento.isoformat(),
        "conta_origem_id": pg.conta_bancaria_id, "obra_id": obra_id,
        "contraparte": t.fornecedor.razao_social if t.fornecedor else None,
        "descricao": f"Juros/multa por atraso — SP {t.numero_sp}",
        "comprovante_anexo_id": pg.comprovante_anexo_id}, usuario)
    return f" Juros/multa de R$ {juros} lançados à parte."


def confirmar_baixa(s: Session, *, parcela_id: int, conta_bancaria_id: int,
                    data_pagamento: str, conteudo: Optional[bytes] = None,
                    nome_arquivo: str = "", usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Baixa confirmada pelo humano depois da leitura ambígua."""
    from app.apps.erp.core.pagamentos import service as svc_pag
    p = s.get(Parcela, parcela_id, options=[selectinload(Parcela.titulo)])
    if p is None:
        raise ErroValidacao("Parcela não encontrada.")
    pg = svc_pag.registrar_pagamento(
        s, parcela_id=parcela_id, conta_bancaria_id=conta_bancaria_id,
        data_pagamento=date.fromisoformat(data_pagamento), usuario=usuario)
    anexo = None
    if conteudo:
        anexo = guardar_anexo(s, conteudo, nome_arquivo, entidade_tipo="titulo",
                              entidade_id=p.titulo_id, usuario=usuario)
        if anexo is not None:
            pg.comprovante_anexo_id = anexo.id
    s.flush()
    registrar_evento(s, "titulo", p.titulo_id, "BAIXA_CONFIRMADA_COM_COMPROVANTE",
                     {"numero_sp": p.titulo.numero_sp, "valor": str(pg.valor_pago),
                      "arquivo": nome_arquivo}, usuario.id if usuario else None)
    return {"numero_sp": p.titulo.numero_sp, "valor": float(pg.valor_pago),
            "anexo_id": anexo.id if anexo else None}


def anexos_do_titulo(s: Session, titulo_id: int) -> list[dict[str, Any]]:
    from app.apps.erp.core.documentos.armazenamento import listar
    return listar(s, "titulo", titulo_id)


# ---------------------------------------------------------------------------
# DE QUAL CONTA SAIU O DINHEIRO (16/12/2026)
#
# Até aqui, sem conta escolhida na tela, a baixa caía na PRIMEIRA conta ativa
# do cadastro — certo só por coincidência. A ordem agora é a do próprio papel:
#   1. a conta que a pessoa escolheu;
#   2. a conta de origem escrita no comprovante (agência e conta);
#   3. a conta do grupo do lote em que a parcela está;
#   4. a conta da obra do título, quando é uma só;
#   5. só então a primeira conta ativa — e a tela mostra qual foi.
# ---------------------------------------------------------------------------
def _digitos_sem_zero(v: Any) -> str:
    return somente_digitos(str(v or "")).lstrip("0")


def conta_pela_origem(s: Session, conta_origem: Optional[dict]) -> Optional[ContaBancaria]:
    """A conta do cadastro que bate com a agência e a conta do comprovante.
    Compara só dígitos, sem zero à esquerda — o banco escreve "0007011-4" num
    papel e "70114" no outro."""
    if not conta_origem:
        return None
    alvo = _digitos_sem_zero(conta_origem.get("conta"))
    agencia = _digitos_sem_zero(conta_origem.get("agencia"))
    if not alvo:
        return None
    achadas = []
    for c in s.scalars(select(ContaBancaria).where(ContaBancaria.ativo.is_(True))).all():
        numero = _digitos_sem_zero(c.conta)
        # com ou sem o dígito verificador
        if numero not in (alvo, alvo[:-1]) and numero[:-1] != alvo:
            continue
        if agencia and _digitos_sem_zero(c.agencia) and _digitos_sem_zero(c.agencia) != agencia:
            continue
        achadas.append(c)
    return achadas[0] if len(achadas) == 1 else None


def conta_para_baixa(s: Session, *, parcela_id: int,
                     conta_bancaria_id: Optional[int] = None,
                     conta_origem: Optional[dict] = None) -> Optional[ContaBancaria]:
    from app.apps.erp.db.models.financeiro import Lote, LoteItem
    if conta_bancaria_id:
        return s.get(ContaBancaria, int(conta_bancaria_id))
    pela_origem = conta_pela_origem(s, conta_origem)
    if pela_origem is not None:
        return pela_origem
    lote = s.scalars(select(Lote).join(LoteItem, LoteItem.lote_id == Lote.id).where(
        LoteItem.parcela_id == parcela_id, Lote.status == "ABERTO",
        Lote.conta_bancaria_id.is_not(None))).first()
    if lote is not None:
        return s.get(ContaBancaria, lote.conta_bancaria_id)
    p = s.get(Parcela, parcela_id)
    if p is not None:
        da_obra = {r.obra.conta_bancaria_id for r in p.titulo.rateios
                   if r.obra is not None and r.obra.conta_bancaria_id}
        if len(da_obra) == 1:
            return s.get(ContaBancaria, da_obra.pop())
    return s.scalars(select(ContaBancaria).where(ContaBancaria.ativo.is_(True))
                     .order_by(ContaBancaria.id)).first()


# ---------------------------------------------------------------------------
# O QUE FICOU PARA CONFIRMAR — e a confirmação sem mandar o arquivo de novo
# ---------------------------------------------------------------------------
SITUACOES_PENDENTES = ("CONFIRMAR", "SEM_TITULO")


def pendentes(s: Session, *, dias: int = 60, limite: int = 100) -> list[dict[str, Any]]:
    """Comprovantes lidos e não baixados, com as parcelas que combinam HOJE.

    As candidatas são recalculadas agora (o título pode ter sido lançado
    depois do comprovante), sobre UMA carga de parcelas para a lista inteira."""
    from app.apps.erp.db.models.financeiro import ComprovanteLido
    desde = datetime.now() - timedelta(days=dias)
    regs = list(s.scalars(select(ComprovanteLido).where(
        ComprovanteLido.situacao.in_(SITUACOES_PENDENTES),
        ComprovanteLido.criado_em >= desde)
        .order_by(ComprovanteLido.id.desc()).limit(limite)).all())
    if not regs:
        return []
    parcelas = parcelas_em_aberto(s)
    saida = []
    for r in regs:
        cands = []
        if r.valor is not None:
            cands = _candidatas(s, valor=Decimal(r.valor), data_pg=r.data_pagamento,
                                favorecido=r.favorecido or "", documento=r.documento or "",
                                numero_sp=None, parcelas=parcelas)[:5]
        saida.append({
            "leitura_id": r.id, "situacao": r.situacao, "arquivo": r.nome_arquivo,
            "valor": float(r.valor) if r.valor is not None else None,
            "data": r.data_pagamento.isoformat() if r.data_pagamento else None,
            "favorecido": r.favorecido, "documento": r.documento,
            "mensagem": r.mensagem, "candidatas": cands,
            "quando": r.criado_em.isoformat() if r.criado_em else None})
    return saida


def confirmar_leitura(s: Session, *, leitura_id: int, parcela_id: int,
                      conta_bancaria_id: Optional[int] = None,
                      usuario: Optional[Usuario] = None,
                      confirmar_outra_empresa: bool = False) -> dict[str, Any]:
    """A pessoa escolheu a parcela de um comprovante pendente: baixa, anexa o
    arquivo guardado na leitura e fecha o registro — que passa a valer como
    trava contra a mesma baixa de novo."""
    from sqlalchemy.exc import IntegrityError
    from app.apps.erp.core.pagamentos import service as svc_pag
    from app.apps.erp.db.models.financeiro import Anexo, ComprovanteLido
    reg = s.get(ComprovanteLido, leitura_id)
    if reg is None or reg.situacao not in SITUACOES_PENDENTES:
        raise ErroValidacao("Este comprovante não está mais pendente.")
    p = s.get(Parcela, parcela_id, options=[selectinload(Parcela.titulo)])
    if p is None:
        raise ErroValidacao("Parcela não encontrada.")
    conta = conta_para_baixa(s, parcela_id=p.id, conta_bancaria_id=conta_bancaria_id)
    if conta is None:
        raise ErroValidacao("Nenhuma conta bancária cadastrada para registrar a baixa.")
    data_efetiva = reg.data_pagamento or date.today()
    # O comprovante pagou MAIS que a parcela: "a diferença lança como juros".
    total = Decimal(reg.valor) if reg.valor is not None else None
    juros = (total - Decimal(p.valor)) if total is not None else Decimal("0")
    if total is not None and total < Decimal(p.valor) - Decimal("0.01"):
        # Antes de 20/12/2026 isto baixava a parcela INTEIRA com um comprovante
        # menor. Pago a menos tem escolha (baixa parcial ou ajustar o valor),
        # e ela mora na ficha do título.
        raise ErroValidacao(
            f"O comprovante é de R$ {total} e a parcela de {p.titulo.numero_sp} é de "
            f"R$ {p.valor}. Abra o título e solte o comprovante lá: dá para baixar "
            f"parcial ou ajustar o valor do título.")
    juros = juros if juros > Decimal("0.01") else Decimal("0")
    if juros > Decimal(p.valor) / 2:
        # Diferença desse tamanho não é juros de atraso: é parcela errada.
        raise ErroValidacao(
            f"O comprovante é de R$ {total} e a parcela de {p.titulo.numero_sp} é de "
            f"R$ {p.valor} — diferença grande demais para ser juros. Confira a parcela.")

    ponto = s.begin_nested()
    try:
        reg.parcela_id, reg.titulo_id = p.id, p.titulo_id
        reg.valor = p.valor
        reg.data_pagamento = data_efetiva
        reg.situacao = "BAIXADO"
        s.flush()
    except IntegrityError:
        ponto.rollback()
        raise ErroValidacao(f"{p.titulo.numero_sp} já tem uma baixa deste valor nesta "
                            f"data. Nenhuma baixa nova foi feita.")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=conta.id,
                                     data_pagamento=data_efetiva, usuario=usuario,
                                     confirmar_outra_empresa=confirmar_outra_empresa)
    reg.pagamento_id = pg.id
    reg.mensagem = f"{p.titulo.numero_sp} baixado (confirmado na tela)."
    anexo = s.scalars(select(Anexo).where(Anexo.entidade_tipo == "comprovante_lido",
                                          Anexo.entidade_id == reg.id)).first()
    if anexo is not None:
        anexo.entidade_tipo, anexo.entidade_id = "titulo", p.titulo_id
        pg.comprovante_anexo_id = anexo.id
    s.flush()
    aviso_juros = lancar_juros(s, pg, juros, usuario)
    registrar_evento(s, "titulo", p.titulo_id, "BAIXA_CONFIRMADA_COM_COMPROVANTE",
                     {"numero_sp": p.titulo.numero_sp, "valor": str(pg.valor_pago),
                      "arquivo": reg.nome_arquivo, "leitura_id": reg.id},
                     usuario.id if usuario else None)
    return {"numero_sp": p.titulo.numero_sp, "valor": float(pg.valor_pago),
            "conta": conta.descricao, "data": data_efetiva.isoformat(),
            "anexo_id": anexo.id if anexo else None,
            "juros": float(juros) if juros else None, "aviso_juros": aviso_juros}


def descartar_leitura(s: Session, leitura_id: int, motivo: str,
                      usuario: Optional[Usuario] = None) -> None:
    """Tira da lista de pendentes o comprovante que não é para baixar (pago
    por fora, de outra empresa). O registro fica — e continua barrando o
    mesmo arquivo de ser lido de novo."""
    from app.apps.erp.db.models.financeiro import ComprovanteLido
    reg = s.get(ComprovanteLido, leitura_id)
    if reg is None or reg.situacao not in SITUACOES_PENDENTES:
        raise ErroValidacao("Este comprovante não está mais pendente.")
    if not (motivo or "").strip():
        raise ErroValidacao("Diga por que este comprovante não vai ser baixado.")
    reg.situacao = "DESCARTADO"
    reg.mensagem = f"Descartado: {motivo.strip()}"[:500]
    registrar_evento(s, "comprovante_lido", reg.id, "DESCARTADO",
                     {"motivo": motivo.strip()}, usuario.id if usuario else None)


def parcela_aberta_da_sp(s: Session, numero: str) -> int:
    """A primeira parcela em aberto da SP digitada na tela ("1234", "SP001234"
    ou o número do card do Pipefy)."""
    alvo = somente_digitos(numero or "").lstrip("0")
    if not alvo:
        raise ErroValidacao("Informe o número da SP.")
    for p in parcelas_em_aberto(s):
        if _mesmo_numero(p.titulo, None, alvo):
            return p.id
    raise ErroValidacao(f"SP {numero} não encontrada com parcela em aberto.")
