"""Comprovante solto DENTRO do título (20/12/2026).

O dono: *"tenho um título que não foi detectado via comprovante, daí eu poder
abrir esse título, jogar o comprovante nele, o sistema critica, porque pode ser
que eu esteja fazendo algo errado, e ainda se houver diferença de valor, vamos
ajustar valor do título ou aplicar juros ou desconto, ou baixar parcial."*

Dois passos, como no Análise de SPs ("conferir antes de gravar"):

1. `conferir` — lê o comprovante (sem IA quando o texto do banco basta), guarda
   a leitura como PENDENTE (é a mesma trava contra ler/baixar duas vezes de
   todo comprovante) e devolve as críticas e as saídas possíveis. Não baixa.
2. `baixar` — a pessoa escolheu a parcela, a conta e o que fazer com a
   diferença. A baixa passa pelo mesmo `confirmar_leitura` da Conciliação.

O que a diferença pode virar:
- pago A MAIS  → JUROS: a parcela é baixada pelo valor dela e o excedente vira
  juros/multa (6.1.02), na mesma conta e obra — como a baixa automática já faz;
- pago A MENOS → PARCIAL: baixa o que foi pago e a diferença continua em aberto,
  numa parcela nova com o mesmo vencimento. O custo do título não muda.

- qualquer diferença → AJUSTAR: o título passa a valer o que foi pago (para mais
  ou para menos). Decisão do dono, 20/12/2026: é o financeiro quem faz, sem novo
  aval, sem lançamento de desconto à parte — "fica registrado lá no histórico".
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.apps.erp.core.cadastros.validadores import somente_digitos
from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento
from app.apps.erp.db.models.cadastros import ContaBancaria, Usuario
from app.apps.erp.db.models.financeiro import (
    Parcela, StatusParcela, StatusTitulo, Titulo,
)

_CENT = Decimal("0.01")
ABERTAS = (StatusParcela.ABERTA, StatusParcela.AGENDADA)


def _brl(v: Any) -> str:
    q = Decimal(v).quantize(_CENT)
    inteiro, dec = f"{abs(q):.2f}".split(".")
    inteiro = f"{int(inteiro):,}".replace(",", ".")
    return f"{'-' if q < 0 else ''}R$ {inteiro},{dec}"


def _ler(s: Session, conteudo: bytes, nome: str, usuario: Optional[Usuario]) -> tuple:
    """(registro da leitura, dados lidos). Reaproveita a leitura anterior do
    mesmo arquivo — ler de novo gasta IA e daria o mesmo resultado."""
    from app.apps.erp.core.comum.ia_custo import contexto
    from app.apps.erp.core.documentos.leitor import ErroLeitura, ler_documento
    from app.apps.erp.core.pagamentos import comprovante as cp
    from app.apps.erp.core.pagamentos.baixa_automatica import ler_sem_ia, paginas_do_arquivo
    from app.apps.erp.db.models.financeiro import ComprovanteLido

    paginas = paginas_do_arquivo(conteudo, nome)
    if not paginas:
        raise ErroValidacao("Não encontrei comprovante neste arquivo.")
    if len(paginas) > 1:
        raise ErroValidacao(
            f"O arquivo tem {len(paginas)} comprovantes. Aqui é um por título — solte o "
            f"arquivo na Conciliação, que separa e acha a SP de cada um.")
    pg = paginas[0]
    reg = s.scalars(select(ComprovanteLido).where(
        ComprovanteLido.hash_conteudo == cp.impressao_do_arquivo(pg["conteudo"]))).first()
    if reg is not None:
        if reg.situacao not in cp.SITUACOES_PENDENTES:
            ant = cp._resumo_do_registro(s, reg)
            raise ErroValidacao(
                f"Este comprovante já foi usado: {reg.situacao.lower()}"
                f"{' em ' + ant['numero_sp'] if ant.get('numero_sp') else ''}"
                f"{' (' + (reg.mensagem or '') + ')' if reg.mensagem else ''}. Nenhuma baixa nova.")
        return reg, {"valor": reg.valor, "data": reg.data_pagamento,
                     "favorecido": reg.favorecido or "", "documento": reg.documento or "",
                     "numero_sp": None, "conta_origem": None, "recusado": False,
                     "descricao": ""}

    lido = ler_sem_ia(pg["texto"])
    if lido is None:
        try:
            with contexto(operacao="comprovante_pagamento",
                          usuario_id=(usuario.id if usuario else None)):
                lido = ler_documento(pg["conteudo"], pg["nome"],
                                     dica_usuario="É um comprovante de pagamento bancário. "
                                                  "O emitente é o FAVORECIDO que recebeu.")
        except ErroLeitura as e:
            raise ErroValidacao(f"Não consegui ler o comprovante: {e}")
    dados = {
        "valor": cp._valor(lido.get("valor_total")),
        "data": cp._data(lido.get("data_emissao")),
        "favorecido": (lido.get("emitente_nome") or "").strip(),
        "documento": lido.get("emitente_documento") or "",
        "numero_sp": cp._sp_no_texto(lido),
        "referencia": str(lido.get("referencia") or ""),
        "conta_origem": lido.get("conta_origem") or None,
        "recusado": bool(lido.get("recusado")),
        "descricao": f"{lido.get('descricao', '')} {lido.get('observacoes', '')}",
    }
    if dados["recusado"]:
        raise ErroValidacao("O banco NÃO efetivou este pagamento (operação não realizada "
                            "ou pendente de aprovação). Nenhuma baixa.")
    if dados["valor"] is None:
        raise ErroValidacao("Não consegui ler o valor do comprovante. Envie outra imagem.")
    reg = cp._registrar_leitura(
        s, conteudo=pg["conteudo"], nome_arquivo=pg["nome"], origem="TELA",
        situacao="CONFIRMAR",
        leitura={"valor": dados["valor"], "data": dados["data"].isoformat() if dados["data"] else None,
                 "favorecido": dados["favorecido"], "documento": dados["documento"]},
        mensagem="Solto no título — aguardando a conferência.", usuario=usuario)
    cp.guardar_anexo(s, pg["conteudo"], pg["nome"], entidade_tipo="comprovante_lido",
                     entidade_id=reg.id, usuario=usuario)
    return reg, dados


def conferir(s: Session, titulo_id: int, conteudo: bytes, nome: str,
             usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Lê e critica. Não baixa nada."""
    from app.apps.erp.core.pagamentos import comprovante as cp
    from app.apps.erp.core.pagamentos.conciliacao import classificar_extrato
    from app.apps.erp.core.titulos.sincronia_omie import MOTIVO_SEM_PAGAR, espelhado

    t = s.get(Titulo, titulo_id)
    if t is None:
        raise ErroValidacao("Título não encontrado.")
    reg, d = _ler(s, conteudo, nome, usuario)
    valor = Decimal(d["valor"]).quantize(_CENT)
    criticas: list[dict[str, str]] = []

    def critica(nivel: str, msg: str) -> None:
        criticas.append({"nivel": nivel, "msg": msg})

    # --- o título pode receber baixa? (estas travam)
    if espelhado(t):
        critica("bloqueia", MOTIVO_SEM_PAGAR)
    if t.status not in (StatusTitulo.APROVADO, StatusTitulo.PAGO_PARCIAL):
        critica("bloqueia", f"O título está {t.status.value.replace('_', ' ').lower()} — "
                            f"só título aprovado recebe baixa.")
    abertas = sorted([p for p in t.parcelas if p.status in ABERTAS],
                     key=lambda p: (abs(Decimal(p.valor) - valor), p.vencimento))
    if not abertas:
        critica("bloqueia", "O título não tem parcela em aberto.")

    # --- é deste título? (estas pedem conferência)
    credor = t.fornecedor.razao_social if t.fornecedor else ""
    doc_credor = somente_digitos((t.fornecedor.cnpj_cpf if t.fornecedor else "") or "")
    doc_comp = somente_digitos(d["documento"] or "")
    if doc_comp and doc_credor:
        if doc_comp == doc_credor:
            critica("ok", "CNPJ/CPF do favorecido confere com o credor.")
        else:
            critica("alerta", f"O CNPJ/CPF do favorecido ({d['documento']}) não é o do credor "
                              f"({t.fornecedor.cnpj_cpf}).")
    if d["favorecido"]:
        sim = cp._semelhanca(d["favorecido"], credor)
        if sim >= 0.8:
            critica("ok", f"Favorecido confere com o credor ({sim:.0%}).")
        elif sim < 0.4 and not (doc_comp and doc_comp == doc_credor):
            critica("alerta", f"O favorecido do comprovante é \"{d['favorecido']}\" e o credor "
                              f"do título é \"{credor}\".")
    if d.get("numero_sp") and not cp._mesmo_numero(t, d["numero_sp"], d.get("referencia", "")):
        critica("alerta", f"O comprovante cita o nº {d['numero_sp']}, que não é deste título "
                          f"({t.numero_sp}).")
    tipo = classificar_extrato(d["descricao"], d["favorecido"])
    if tipo in ("TARIFA", "IOF", "TRANSFERENCIA_PROPRIA", "RENDIMENTO"):
        critica("alerta", f"O comprovante parece ser {tipo.replace('_', ' ').lower()}, "
                          f"não pagamento de título.")
    data_pg = d["data"] or date.today()
    if d["data"] is None:
        critica("alerta", "O comprovante não traz data — a baixa vai com a data de hoje.")
    elif d["data"] > date.today():
        critica("alerta", "A data do comprovante é futura: pode ser agendamento, não pagamento.")
    if abertas:
        dias = (data_pg - abertas[0].vencimento).days
        if dias > 30:
            critica("info", f"Pago {dias} dias depois do vencimento.")
        elif dias < -30:
            critica("info", f"Pago {-dias} dias antes do vencimento.")

    conta = cp.conta_para_baixa(s, parcela_id=abertas[0].id, conta_origem=d["conta_origem"]) \
        if abertas else None
    if conta is not None and t.empresa_id and conta.empresa_id and conta.empresa_id != t.empresa_id:
        critica("alerta", f"A conta {conta.descricao} é de outra empresa: a baixa registra que "
                          f"uma empresa pagou pela outra.")

    parcelas = [{"parcela_id": p.id, "numero": p.numero, "valor": float(p.valor),
                 "vencimento": p.vencimento.isoformat(),
                 "diferenca": float((valor - Decimal(p.valor)).quantize(_CENT))}
                for p in abertas]
    contas = [{"id": c.id, "descricao": c.descricao} for c in s.scalars(
        select(ContaBancaria).where(ContaBancaria.ativo.is_(True))
        .order_by(ContaBancaria.descricao)).all()]
    return {
        "leitura_id": reg.id, "arquivo": reg.nome_arquivo,
        "lido": {"valor": float(valor), "data": d["data"].isoformat() if d["data"] else None,
                 "favorecido": d["favorecido"], "documento": d["documento"]},
        "credor": credor, "numero_sp": t.numero_sp,
        "parcelas": parcelas, "conta_id": conta.id if conta else None, "contas": contas,
        "criticas": criticas,
        "bloqueado": any(c["nivel"] == "bloqueia" for c in criticas),
    }


def baixar(s: Session, titulo_id: int, *, leitura_id: int, parcela_id: int,
           conta_id: Optional[int], diferenca: str = "",
           conferido: bool = False, usuario: Optional[Usuario] = None) -> dict[str, Any]:
    """Dá a baixa escolhida na conferência. `diferenca`: "" (valores iguais),
    "JUROS" (pagou a mais) ou "PARCIAL" (pagou a menos)."""
    from app.apps.erp.core.pagamentos import comprovante as cp
    from app.apps.erp.db.models.financeiro import ComprovanteLido

    reg = s.get(ComprovanteLido, leitura_id)
    if reg is None or reg.situacao not in cp.SITUACOES_PENDENTES:
        raise ErroValidacao("Este comprovante não está mais pendente — solte de novo.")
    p = s.get(Parcela, parcela_id, with_for_update=True, populate_existing=True)
    if p is None or p.titulo_id != titulo_id:
        raise ErroValidacao("A parcela escolhida não é deste título.")
    if p.status not in ABERTAS:
        raise ErroValidacao(f"A parcela {p.numero} não está em aberto.")
    if not conferido:
        raise ErroValidacao("Marque que conferiu os avisos antes de baixar.")
    pago = Decimal(reg.valor).quantize(_CENT)
    dif = (pago - Decimal(p.valor)).quantize(_CENT)
    t = p.titulo

    if abs(dif) <= _CENT:
        pass
    elif diferenca == "AJUSTAR":
        # o valor do título estava errado: passa a ser o que foi pago
        ajustar_valor_da_parcela(s, p, pago, usuario,
                                 motivo="ajustado ao comprovante, na baixa pelo título")
    elif dif > 0:
        if diferenca != "JUROS":
            raise ErroValidacao(f"Pagou {_brl(dif)} a mais que a parcela — escolha juros ou "
                                f"ajustar o valor do título.")
        # o limite de "juros de verdade" é o do confirmar_leitura (metade da parcela)
    else:
        if diferenca != "PARCIAL":
            raise ErroValidacao(f"Pagou {_brl(-dif)} a menos que a parcela — escolha baixa "
                                f"parcial ou ajustar o valor do título.")
        separar_o_resto(s, p, pago, usuario)

    r = cp.confirmar_leitura(s, leitura_id=reg.id, parcela_id=p.id,
                             conta_bancaria_id=conta_id, usuario=usuario,
                             confirmar_outra_empresa=True)
    if diferenca == "PARCIAL" and dif < 0:
        r["resta"] = float(-dif)
    if diferenca == "AJUSTAR" and abs(dif) > _CENT:
        r["ajuste"] = float(dif)
    return r


def separar_o_resto(s: Session, p: Parcela, pago: Decimal, usuario: Optional[Usuario]) -> Decimal:
    """BAIXA PARCIAL: a parcela fica com o que foi pago e o resto vira parcela
    nova, em aberto, com o mesmo vencimento. O valor do título não muda."""
    t = p.titulo
    resto = (Decimal(p.valor) - pago).quantize(_CENT)
    if resto <= 0:
        raise ErroValidacao("Baixa parcial é para quando se pagou menos que a parcela.")
    numero = (s.scalar(select(func.max(Parcela.numero)).where(
        Parcela.titulo_id == t.id)) or 0) + 1
    # pela coleção do título, para a baixa logo depois enxergar a parcela nova
    # e deixar o título "pago em parte", não "pago"
    t.parcelas.append(Parcela(numero=numero, vencimento=p.vencimento,
                              valor=resto, status=StatusParcela.ABERTA))
    p.valor = pago
    s.flush()
    registrar_evento(s, "titulo", t.id, "BAIXA_PARCIAL", {
        "numero_sp": t.numero_sp, "parcela": p.numero, "pago": str(pago),
        "resta": str(resto), "parcela_nova": numero}, usuario.id if usuario else None)
    return resto


def ajustar_valor_da_parcela(s: Session, p: Parcela, novo: Decimal,
                             usuario: Optional[Usuario], motivo: str) -> Decimal:
    """AJUSTAR O VALOR DO TÍTULO (decisão do dono, 20/12/2026): para mais ou
    para menos, feito pelo financeiro, SEM novo aval — "fica registrado lá no
    histórico". Não vira lançamento à parte (nem desconto, nem juros): o título
    passa a valer o que foi pago, e o rateio por obra acompanha na proporção."""
    from app.apps.erp.db.models.financeiro import Rateio  # noqa: F401 — tipo do rateio
    t = p.titulo
    novo = Decimal(novo).quantize(_CENT)
    if novo <= 0:
        raise ErroValidacao("O valor ajustado tem de ser maior que zero.")
    antes_parcela = Decimal(p.valor)
    delta = (novo - antes_parcela).quantize(_CENT)
    if delta == 0:
        return delta
    antes_liq, antes_bruto = Decimal(t.valor_liquido), Decimal(t.valor_bruto)
    t.valor_liquido = (antes_liq + delta).quantize(_CENT)
    t.valor_bruto = (antes_bruto + delta).quantize(_CENT)
    if t.valor_liquido <= 0:
        raise ErroValidacao("O ajuste deixaria o título sem valor.")
    # o rateio soma o líquido: acompanha na proporção, e o centavo do
    # arredondamento fica na obra de maior parte
    rats = sorted(t.rateios or [], key=lambda r: Decimal(r.valor), reverse=True)
    if rats:
        fator = Decimal(t.valor_liquido) / antes_liq if antes_liq else Decimal(1)
        for r in rats:
            r.valor = (Decimal(r.valor) * fator).quantize(_CENT)
        rats[0].valor = Decimal(rats[0].valor) + (Decimal(t.valor_liquido)
                                                   - sum(Decimal(r.valor) for r in rats))
    p.valor = novo
    s.flush()
    registrar_evento(s, "titulo", t.id, "VALOR_AJUSTADO", {
        "numero_sp": t.numero_sp, "parcela": p.numero,
        "parcela_antes": str(antes_parcela), "parcela_depois": str(novo),
        "liquido_antes": str(antes_liq), "liquido_depois": str(t.valor_liquido),
        "motivo": motivo}, usuario.id if usuario else None)
    return delta
