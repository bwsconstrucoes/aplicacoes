# -*- coding: utf-8 -*-
"""ADITIVOS DA OBRA — registrar, e DESFAZER quando foi erro de digitação.

⚑ POR QUE ESTE ARQUIVO NASCEU EM 08/12/2026: o dono registrou um aditivo
errado e descobriu que não havia saída.

    *"Eu adicionei um aditivo, registrei um aditivo numa determinada obra, mas
    eu fiz errado e não consigo excluir."*

O registro existia desde a migração 009 e nunca teve o par. Dá para errar o
número, o tipo, o valor e a vigência — e cada um desses erros muda o VALOR
VIGENTE do contrato, que é o número que a medição, a nota e o relatório de
obra usam.

⚠️ **O QUE VOLTA SOZINHO E O QUE NÃO VOLTA**, e a diferença é de desenho:

  · o **valor** vigente é uma SOMA feita na hora (original + aditivos), então
    apagar o aditivo conserta o valor sem mais nada;
  · a **vigência**, não: o aditivo de prazo ESCREVE `obras.vigencia_fim`, e a
    data anterior some. Por isso o desfazer vai buscá-la, em ordem: o que o
    evento do registro guardou (desde hoje), depois a nova vigência do
    aditivo anterior que ainda existe. Não achando nenhuma das duas, a
    vigência FICA COMO ESTÁ e quem apagou é avisado — inventar data de
    contrato é pior que deixar a pessoa corrigir à mão.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import (ErroNaoEncontrado,
                                               registrar_evento)


# ⚑ AS DUAS DATAS QUE UM ADITIVO DE PRAZO PODE MOVER (migração 140), e elas
# NÃO são a mesma coisa — foi ele quem apontou, em 08/12/2026: *"tem de
# vigência e de execução. O de execução impacta no diário de obras, na
# contabilidade do término da obra. E o de vigência não."*
#
#   · vigência  → `obras.vigencia_fim`  : até quando o CONTRATO vale
#   · execução  → `obras.data_termino`  : até quando se TRABALHA, e é a que o
#                                         diário usa para contar o dia de obra
#
# A chave de cada par é a coluna do aditivo; o valor, a coluna da obra e o
# campo que o evento do registro guardou.
DATAS_DO_PRAZO = {
    "nova_vigencia_fim": ("vigencia_fim", "vigencia_fim_anterior"),
    "nova_data_termino": ("data_termino", "data_termino_anterior"),
}


def data_antes_do_aditivo(s: Session, obra_id: int, aditivo_id: int,
                          campo_no_evento: str,
                          coluna_do_aditivo: str) -> tuple[Optional[Any], str]:
    """A data que valia antes deste aditivo, e de onde ela veio.

    Devolve `(data, origem)`. `origem` é "evento", "aditivo_anterior" ou ""
    quando não há de onde tirar — e é essa palavra que a tela usa para dizer
    a verdade a quem apagou.
    """
    # 1. O QUE O EVENTO GUARDOU. Desde 08/12/2026 o registro do aditivo anota
    #    a vigência que havia antes, justamente para o desfazer ser exato.
    #    Aditivo registrado antes disso não tem — e aí vale o passo 2.
    linha = s.execute(text(f"""
        SELECT detalhe ->> '{campo_no_evento}' AS antes
          FROM eventos
         WHERE entidade_tipo = 'obra' AND entidade_id = :o
           AND acao = 'ADITIVO_REGISTRADO'
           AND detalhe ->> 'aditivo_id' = :a
         ORDER BY id DESC LIMIT 1"""),
        {"o": obra_id, "a": str(aditivo_id)}).mappings().first()
    if linha and linha["antes"]:
        return linha["antes"], "evento"

    # 2. A NOVA VIGÊNCIA DO ADITIVO ANTERIOR que ainda existe. Não é a mesma
    #    coisa que a data original do contrato: se este era o PRIMEIRO aditivo
    #    de prazo, não há nada aqui, e é certo que não haja.
    anterior = s.execute(text(f"""
        SELECT {coluna_do_aditivo} FROM obra_aditivos
         WHERE obra_id = :o AND id <> :a AND {coluna_do_aditivo} IS NOT NULL
         ORDER BY {coluna_do_aditivo} DESC LIMIT 1"""),
        {"o": obra_id, "a": aditivo_id}).scalar()
    if anterior:
        return anterior, "aditivo_anterior"
    return None, ""


def apagar(s: Session, obra_id: int, aditivo_id: int,
           usuario: Optional[Any] = None) -> dict[str, Any]:
    """Apaga UM aditivo e devolve o que a tela precisa contar a quem apagou.

    ⚑ O ADITIVO INTEIRO VAI PARA A TRILHA antes de sumir. Contrato é
    documento: número, tipo, valor, dias e observação ficam gravados, com
    quem mandou apagar. Desfazer não pode ser mais silencioso que fazer.

    ⚑ AS DUAS DATAS SÃO TRATADAS SEPARADAMENTE (migração 140): um aditivo
    pode ter esticado a vigência, a execução, as duas ou nenhuma, e cada uma
    volta — ou não volta — por conta própria.
    """
    a = s.execute(text("""
        SELECT id, numero, tipo, valor, valor_acrescimo, valor_supressao,
               valor_reajuste, dias, dias_execucao, nova_vigencia_fim,
               nova_data_termino, objeto, data_assinatura, anexo_id
          FROM obra_aditivos WHERE id = :a AND obra_id = :o"""),
        {"a": aditivo_id, "o": obra_id}).mappings().first()
    if a is None:
        # Fora do escopo responde "não encontrado", nunca "sem permissão":
        # dizer "existe mas não é seu" já é contar que existe.
        raise ErroNaoEncontrado("Aditivo não encontrado nesta obra.")

    obra = s.execute(text(
        "SELECT vigencia_fim, data_termino FROM obras WHERE id = :o"),
        {"o": obra_id}).mappings().first()

    mexeu: dict[str, Any] = {}
    for coluna, (na_obra, no_evento) in DATAS_DO_PRAZO.items():
        # A DATA SÓ SE MEXE SE FOI ESTE ADITIVO QUE A MOVEU. Aditivo cuja data
        # já foi substituída por um posterior não puxa nada de volta — quem
        # manda é o último que mexeu.
        if not a[coluna] or str(a[coluna]) != str(obra[na_obra]):
            mexeu[na_obra] = {"mexeu": False, "voltou_para": None}
            continue
        volta, origem = data_antes_do_aditivo(s, obra_id, aditivo_id,
                                              no_evento, coluna)
        if volta:
            s.execute(text(f"UPDATE obras SET {na_obra} = :v WHERE id = :o"),
                      {"v": volta, "o": obra_id})
        mexeu[na_obra] = {"mexeu": True,
                          "voltou_para": str(volta) if volta else None,
                          "origem": origem}

    registrar_evento(s, "obra", obra_id, "ADITIVO_APAGADO", {
        "aditivo_id": int(a["id"]), "numero": a["numero"], "tipo": a["tipo"],
        "valor": str(a["valor"]), "dias": int(a["dias"] or 0),
        "dias_execucao": int(a["dias_execucao"] or 0),
        "objeto": a["objeto"] or "",
        "nova_vigencia_fim": (str(a["nova_vigencia_fim"])
                              if a["nova_vigencia_fim"] else None),
        "nova_data_termino": (str(a["nova_data_termino"])
                              if a["nova_data_termino"] else None),
        "datas": mexeu,
    }, usuario.id if usuario else None)
    s.execute(text("DELETE FROM obra_aditivos WHERE id = :a"), {"a": aditivo_id})
    s.flush()
    return {
        "numero": a["numero"],
        "vigencia": mexeu["vigencia_fim"],
        "execucao": mexeu["data_termino"],
        # ⚠️ O ANEXO NÃO É APAGADO: o documento vive no Arquivo, que tem regra
        # e trilha próprias. Apagar aditivo não é apagar o PDF que alguém
        # guardou — e quem quiser tirar o documento tira por lá.
        "tinha_anexo": bool(a["anexo_id"]),
    }


PARTES_DE_VALOR = ("valor_acrescimo", "valor_supressao", "valor_reajuste")


def liquido(acrescimo: Any, supressao: Any, reajuste: Any) -> Decimal:
    """O que o aditivo soma no contrato: acréscimo + reajuste - supressão.

    ⚑ AS TRÊS PARTES SÃO POSITIVAS e quem subtrai é esta conta (migração
    142). Antes a supressão era gravada NEGATIVA, e isso impedia um aditivo
    de ter acréscimo E supressão ao mesmo tempo — havia um valor só.
    """
    def n(x: Any) -> Decimal:
        return abs(Decimal(str(x or 0)))

    return n(acrescimo) + n(reajuste) - n(supressao)


def tipo_pelo_conteudo(acrescimo: Any, supressao: Any, reajuste: Any,
                       tem_execucao: bool, tem_vigencia: bool) -> str:
    """O rótulo curto, DERIVADO do que o aditivo tem.

    ⚠️ `tipo` deixou de MANDAR e passou a DESCREVER (09/12/2026). Ele era uma
    caixinha única — VALOR, PRAZO, VALOR_E_PRAZO, REAJUSTE, SUPRESSAO — e
    decidia quais campos existiam. Um documento que acresce um serviço,
    suprime outro e ainda estica a vigência não cabia em caixinha nenhuma.

    Continua existindo porque a tela, os relatórios e os aditivos antigos o
    leem. O que mudou é quem o escreve: agora é o conteúdo.
    """
    def tem(x: Any) -> bool:
        return bool(x) and Decimal(str(x)) != 0

    prazo = bool(tem_execucao or tem_vigencia)
    valores = [t for t, x in (("acrescimo", acrescimo), ("supressao", supressao),
                              ("reajuste", reajuste)) if tem(x)]
    if not valores:
        return "PRAZO" if prazo else "VALOR"
    if prazo:
        return "VALOR_E_PRAZO"
    if valores == ["supressao"]:
        return "SUPRESSAO"
    if valores == ["reajuste"]:
        return "REAJUSTE"
    return "VALOR"


CAMPOS_EDITAVEIS = ("numero", "tipo", "valor", "valor_acrescimo",
                    "valor_supressao", "valor_reajuste", "dias",
                    "dias_execucao", "nova_vigencia_fim", "nova_data_termino",
                    "data_assinatura", "objeto")


def editar(s: Session, obra_id: int, aditivo_id: int, dados: dict[str, Any],
           usuario: Optional[Any] = None) -> dict[str, Any]:
    """Corrige um aditivo já registrado.

    ⚑ POR QUE EXISTE, e ele tem razão de cobrar: *"e o que pode ser apagado é
    para poder ser editado também. Cadê a lógica de sistema?"* Apagar e
    recadastrar resolve, mas joga fora o registro e obriga a redigitar tudo
    por causa de um dígito errado.

    ⚠️ **A PARTE DIFÍCIL SÃO AS DATAS**, e é a mesma do apagar: o aditivo de
    prazo ESCREVE na obra. Se este aditivo é o dono da data atual, a nova
    data dele passa a valer; se ele deixar de ter data, a obra volta para o
    que havia antes (pelo evento do registro ou pelo aditivo anterior). Se
    QUEM manda na data é outro aditivo, esta edição não encosta nela.
    """
    atual = s.execute(text("""
        SELECT id, numero, tipo, valor, valor_acrescimo, valor_supressao,
               valor_reajuste, dias, dias_execucao, nova_vigencia_fim,
               nova_data_termino, objeto, data_assinatura
          FROM obra_aditivos WHERE id = :a AND obra_id = :o"""),
        {"a": aditivo_id, "o": obra_id}).mappings().first()
    if atual is None:
        raise ErroNaoEncontrado("Aditivo não encontrado nesta obra.")

    novo = {c: dados.get(c, atual[c]) for c in CAMPOS_EDITAVEIS}
    obra = s.execute(text(
        "SELECT vigencia_fim, data_termino FROM obras WHERE id = :o"),
        {"o": obra_id}).mappings().first()

    s.execute(text("""
        UPDATE obra_aditivos
           SET numero = :numero, tipo = :tipo, valor = :valor,
               valor_acrescimo = :valor_acrescimo,
               valor_supressao = :valor_supressao,
               valor_reajuste = :valor_reajuste, dias = :dias,
               dias_execucao = :dias_execucao,
               nova_vigencia_fim = :nova_vigencia_fim,
               nova_data_termino = :nova_data_termino,
               data_assinatura = :data_assinatura, objeto = :objeto
         WHERE id = :a"""), {**novo, "a": aditivo_id})

    # ⚠️ QUEM MANDA NA DATA DA OBRA É O ÚLTIMO ADITIVO QUE A DEFINIU, e esta
    # conta é refeita depois de gravar — não antes. Foi o caso dele que
    # mostrou por quê: o aditivo 01 era só de VIGÊNCIA e passou a ser de
    # vigência E execução. Olhando só "este aditivo era o dono da data?", a
    # resposta para o término era "não" (ele não tinha data nenhuma), e o
    # término da obra não andava — justamente o que ele precisava mudar.
    #
    # Refazendo a conta, o aditivo que GANHA uma data assume, o que PERDE
    # devolve para o anterior, e um aditivo antigo não rouba a data de um
    # mais novo (a ordem é por id, que é a ordem em que foram registrados).
    datas: dict[str, Any] = {}
    for coluna, (na_obra, no_evento) in DATAS_DO_PRAZO.items():
        manda = s.execute(text(f"""
            SELECT {coluna} FROM obra_aditivos
             WHERE obra_id = :o AND {coluna} IS NOT NULL
             ORDER BY id DESC LIMIT 1"""), {"o": obra_id}).scalar()
        if manda is None:
            # Nenhum aditivo define mais esta data: volta para o que havia
            # antes deste, se o sistema souber qual era.
            manda, origem = data_antes_do_aditivo(s, obra_id, aditivo_id,
                                                  no_evento, coluna)
        else:
            origem = "aditivo"
        mexeu = manda is not None and str(manda) != str(obra[na_obra])
        if mexeu:
            s.execute(text(f"UPDATE obras SET {na_obra} = :v WHERE id = :o"),
                      {"v": manda, "o": obra_id})
        datas[na_obra] = {"mexeu": mexeu, "origem": origem,
                          "ficou": str(manda) if manda
                          else (str(obra[na_obra]) if obra[na_obra] else None)}

    # ⚑ O ANTES E O DEPOIS, LADO A LADO na trilha: contrato é documento, e
    # "fulano mudou o aditivo 01" sem dizer de quê não serve para nada.
    mudou = {c: {"de": str(atual[c]) if atual[c] is not None else None,
                 "para": str(novo[c]) if novo[c] is not None else None}
             for c in CAMPOS_EDITAVEIS
             if str(atual[c]) != str(novo[c])}
    registrar_evento(s, "obra", obra_id, "ADITIVO_EDITADO", {
        "aditivo_id": int(aditivo_id), "numero": novo["numero"],
        "mudou": mudou, "datas": datas},
        usuario.id if usuario else None)
    s.flush()
    return {"numero": novo["numero"], "mudou": sorted(mudou), "datas": datas}
