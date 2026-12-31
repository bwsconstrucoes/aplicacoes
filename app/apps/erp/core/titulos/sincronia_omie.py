# ============================================================================
# ERP — core/titulos/sincronia_omie.py
# A SINCRONIA OMIE → ERP DE UMA CONTA CORRENTE, com os anexos do Pipefy.
#
# ⚑ O PEDIDO (12/12/2026), com as palavras dele:
#
#   *"eu quero iniciar com apenas uma conta corrente (…) eu queria que houvesse
#   uma sincronização entre OMIE e o ERP (…) as informações não estão somente no
#   Pipe, nem somente no OMIE. São os dois em conjunto. Os títulos financeiros,
#   eles têm os anexos, as coisas estão todas dentro do Pipe. Mas a parte de
#   conciliação bancária é feita no OMIE. Então vai ter alguns registros que não
#   vão estar no Pipe, como por exemplo transferências, tarifas (…) vai manter
#   essa sincronização durante alguns dias, talvez uma semana, 2 semanas,
#   enquanto a gente vai validando tudo (…) o número do título, a gente chama de
#   SP, e o número do registro no Pipefy (…) do Pipe, eu acho que é só a questão
#   dos anexos."*
#
# O DESENHO, e cada escolha tem motivo:
#
#   · MÃO ÚNICA. O OMIE manda, o ERP espelha. Enquanto a sincronia estiver
#     ligada, quem lança, paga e concilia é o OMIE — o ERP é onde se CONFERE.
#     Dois sistemas escrevendo no mesmo título seria divergência garantida.
#   · A FONTE É A CÓPIA DO OMIE QUE O PAINEL JÁ MANTÉM (schema `painel`,
#     atualizada toda madrugada). Custo de rede da sincronia: ZERO chamadas ao
#     OMIE. O único custo de rede é o Pipefy: UMA chamada por card, só na
#     primeira vez que o título aparece, mais o download de cada anexo.
#   · O NÚMERO DA SP LIGA OS TRÊS. No OMIE o documento vem como "SP12345"; o
#     número depois das duas letras é o card do Pipefy (a mesma regra do link do
#     Painel, `painel/sync/fato.pipefy_link`).
#   · REPETÍVEL. Cada registro trazido fica em `sincronia_omie_vinculos` com a
#     chave do OMIE e um resumo do que veio. Rodar de novo não duplica: o que
#     não mudou é pulado, o que mudou é atualizado, o que sumiu no OMIE sai.
#   · NADA PELA METADE. Título cuja categoria ou obra o ERP não sabe traduzir
#     NÃO entra: vira pendência na tela, com a lista, até alguém dizer a
#     tradução. Número errado com cara de certo é o que não pode acontecer.
#   · O TÍTULO ESPELHADO NÃO SE PAGA PELO ERP (`origem = OMIE_SINCRONIA`): ele
#     some da agenda de pagamentos e dos lotes, e a baixa manual é recusada.
#     Senão alguém pagaria pelo ERP o que já está sendo pago pelo OMIE.
# ============================================================================
from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import ErroValidacao, registrar_evento

logger = logging.getLogger(__name__)

ORIGEM = "OMIE_SINCRONIA"          # o título espelhado
ORIGEM_APOS_O_CORTE = "OMIE"       # depois de encerrada a sincronia, vira título do ERP
ANEXOS_POR_RODADA = 40             # teto de cards do Pipefy por rodada (tempo e cota)
_CENT = Decimal("0.01")

MOTIVO_SEM_PAGAR = ("Este título vem do OMIE pela sincronia: enquanto ela estiver "
                    "ligada, a baixa é feita no OMIE e chega sozinha ao ERP.")


def espelhado(titulo) -> bool:
    """O título é espelho do OMIE (não se paga pelo ERP)?"""
    return (getattr(titulo, "origem", "") or "") == ORIGEM


# ---------------------------------------------------------------------------
# Leitura auxiliar
# ---------------------------------------------------------------------------
def _dec(v: Any) -> Decimal:
    try:
        return Decimal(str(v if v not in (None, "") else 0)).quantize(_CENT, ROUND_HALF_UP)
    except Exception:
        return Decimal("0.00")


def _data(v: Any) -> Optional[date]:
    """Datas do OMIE vêm dd/mm/aaaa; aceita também aaaa-mm-dd."""
    t = str(v or "").strip()
    if not t:
        return None
    try:
        if "/" in t:
            d, m, a = t.split("/")[:3]
            return date(int(a[:4]), int(m), int(d))
        return date.fromisoformat(t[:10])
    except Exception:
        return None


def numero_do_card(numero_documento: Any) -> Optional[str]:
    """ "SP12345" → "12345" — a mesma regra do link do Pipefy no Painel."""
    m = re.fullmatch(r"[A-Z]{2}(\d+)", str(numero_documento or "").strip().upper())
    return m.group(1) if m else None


def _assinatura(d: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(d, sort_keys=True, default=str).encode()).hexdigest()


def disponivel(s: Session) -> dict[str, bool]:
    """A migração 145 está aplicada? E a cópia do OMIE existe neste banco?"""
    def existe(schema: str, tabela: str) -> bool:
        return s.execute(text(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = :s "
            "AND table_name = :t"), {"s": schema, "t": tabela}).first() is not None
    # A 146 (fila "revisar categoria") entra na mesma conta: sem ela a tela
    # diz que falta a atualização, em vez de cair no meio de uma rodada.
    revisao = s.execute(text(
        "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
        "AND table_name = 'sincronia_omie_vinculos' AND column_name = 'revisar_categoria'"
    )).first() is not None
    return {"migracao": existe("public", "sincronia_omie_contas") and revisao,
            "obras_inteiras": existe("public", "sincronia_omie_obras"),       # migração 148
            "copia_do_omie": existe("painel", "titulos") and existe("painel", "movimentos")}


def copia_atualizada_em(s: Session) -> Optional[str]:
    """Quando a cópia do OMIE (Painel) foi atualizada pela última vez."""
    try:
        l = s.execute(text("SELECT max(ultima_sync) FROM painel.sync_state")).first()
        return str(l[0]) if l and l[0] else None
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------------
def contas_do_omie(s: Session) -> list[dict[str, Any]]:
    linhas = s.execute(text("""
        SELECT codigo, descricao, codigo_banco, agencia, numero_conta, inativa
          FROM painel.contas_correntes ORDER BY descricao""")).mappings().all()
    return [dict(l) for l in linhas]


def contas_configuradas(s: Session) -> list[dict[str, Any]]:
    linhas = s.execute(text("""
        SELECT c.*, cb.descricao AS conta_erp, cc.descricao AS conta_omie
          FROM sincronia_omie_contas c
          JOIN contas_bancarias cb ON cb.id = c.conta_bancaria_id
          LEFT JOIN painel.contas_correntes cc ON cc.codigo = c.codigo_omie_cc
         ORDER BY c.id""")).mappings().all()
    return [{**dict(l), "desde": l["desde"].isoformat() if l["desde"] else None,
             "saldo_inicial": float(l["saldo_inicial"]) if l["saldo_inicial"] is not None else None,
             "ultima_rodada_em": str(l["ultima_rodada_em"]) if l["ultima_rodada_em"] else None,
             "criado_em": str(l["criado_em"])} for l in linhas]


def configurar(s: Session, dados: dict[str, Any], usuario) -> dict[str, Any]:
    """Liga (ou ajusta) a sincronia de uma conta: qual conta do ERP espelha qual
    conta do OMIE, desde quando, e com que saldo de abertura."""
    from app.apps.erp.db.models.cadastros import ContaBancaria
    conta = s.get(ContaBancaria, int(dados.get("conta_bancaria_id") or 0))
    if conta is None:
        raise ErroValidacao("Escolha a conta do ERP.")
    try:
        cc = int(dados.get("codigo_omie_cc") or 0)
    except ValueError:
        cc = 0
    if not cc or not s.execute(text("SELECT 1 FROM painel.contas_correntes WHERE codigo = :c"),
                               {"c": cc}).first():
        raise ErroValidacao("Escolha a conta do OMIE.")
    outra = s.execute(text("SELECT id FROM contas_bancarias WHERE codigo_omie = :c AND id <> :i"),
                      {"c": cc, "i": conta.id}).first()
    if outra:
        raise ErroValidacao("Essa conta do OMIE já está ligada a outra conta do ERP.")
    conta.codigo_omie = cc
    desde = _data(dados.get("desde"))
    saldo = dados.get("saldo_inicial")
    saldo = _dec(str(saldo).replace(".", "").replace(",", ".")) if isinstance(saldo, str) and "," in saldo \
        else (_dec(saldo) if saldo not in (None, "") else None)
    s.execute(text("""
        INSERT INTO sincronia_omie_contas (conta_bancaria_id, codigo_omie_cc, desde,
               saldo_inicial, ativa, buscar_anexos, criado_por)
        VALUES (:cb, :cc, :d, :sd, :a, :an, :u)
        ON CONFLICT (conta_bancaria_id) DO UPDATE SET codigo_omie_cc = EXCLUDED.codigo_omie_cc,
               desde = EXCLUDED.desde, saldo_inicial = EXCLUDED.saldo_inicial,
               ativa = EXCLUDED.ativa, buscar_anexos = EXCLUDED.buscar_anexos"""),
        {"cb": conta.id, "cc": cc, "d": desde, "sd": saldo,
         "a": bool(dados.get("ativa", True)), "an": bool(dados.get("buscar_anexos", True)),
         "u": getattr(usuario, "id", None)})
    if "obra_padrao_id" in dados and _tem_obras(s):          # migração 148
        s.execute(text("UPDATE sincronia_omie_contas SET obra_padrao_id = :o "
                       "WHERE conta_bancaria_id = :cb"),
                  {"o": int(dados["obra_padrao_id"]) if dados.get("obra_padrao_id") else None,
                   "cb": conta.id})
    registrar_evento(s, "conta_bancaria", conta.id, "SINCRONIA_OMIE_CONFIGURADA",
                     {"codigo_omie_cc": cc, "desde": str(desde) if desde else None,
                      "saldo_inicial": str(saldo) if saldo is not None else None},
                     getattr(usuario, "id", None))
    s.flush()
    return {"ok": True}


def _conta(s: Session, conta_id: int) -> dict[str, Any]:
    l = s.execute(text("SELECT * FROM sincronia_omie_contas WHERE id = :i"),
                  {"i": conta_id}).mappings().first()
    if l is None:
        raise ErroValidacao("Sincronia não encontrada.")
    return dict(l)


# ---------------------------------------------------------------------------
# A tradução: categoria do OMIE → categoria do ERP; departamento → obra
# ---------------------------------------------------------------------------
def _depara(s: Session) -> dict[str, dict[str, int]]:
    """O que foi dito na tela vence; na falta, o código do OMIE que o próprio
    cadastro já tem (`categorias.codigo_omie`, `obras.codigo_omie_depto`)."""
    m: dict[str, dict[str, int]] = {"CATEGORIA": {}, "DEPARTAMENTO": {}}
    for l in s.execute(text("SELECT id, codigo_omie FROM categorias "
                            "WHERE codigo_omie IS NOT NULL AND ativo")).all():
        m["CATEGORIA"][str(l[1])] = l[0]
    for l in s.execute(text("SELECT id, codigo_omie_depto FROM obras "
                            "WHERE codigo_omie_depto IS NOT NULL")).all():
        m["DEPARTAMENTO"][str(l[1])] = l[0]
    for l in s.execute(text("SELECT tipo, codigo_omie, erp_id FROM sincronia_omie_depara")).all():
        m[l[0]][str(l[1])] = l[2]
    m["CONTAS"] = _contas_ligadas(s)
    m["CENTRO"] = _centros_definidos(s)
    # Categorias do OMIE que viram MAIS DE UMA conta: o título entra na conta
    # padrão e vai para a fila "revisar categoria" (decisão do dono, 13/12/2026).
    from app.apps.erp.core.cadastros import depara
    m["REVISAR"] = {}
    if s.execute(text("SELECT to_regclass('painel.cat')")).scalar():
        for cod, nome in s.execute(text("SELECT codigo, descricao FROM painel.cat")).all():
            if depara.eh_um_para_varios(nome or ""):
                m["REVISAR"][str(cod)] = nome
    return m


def definir_depara(s: Session, tipo: str, codigo_omie: str, erp_id: int, usuario,
                   *, veio_de_sugestao: bool = False) -> None:
    tipo = (tipo or "").upper()
    if tipo == "CONTA":
        ligar_conta(s, codigo_omie, erp_id, usuario)
        return
    if tipo not in ("CATEGORIA", "DEPARTAMENTO"):
        raise ErroValidacao("Tradução inválida.")
    tabela = "categorias" if tipo == "CATEGORIA" else "obras"
    if not s.execute(text(f"SELECT 1 FROM {tabela} WHERE id = :i"), {"i": int(erp_id)}).first():
        raise ErroValidacao("Escolha para onde vai no ERP.")
    s.execute(text("""
        INSERT INTO sincronia_omie_depara (tipo, codigo_omie, erp_id, definido_por, veio_de_sugestao)
        VALUES (:t, :c, :e, :u, :v)
        ON CONFLICT (tipo, codigo_omie) DO UPDATE SET erp_id = EXCLUDED.erp_id,
               definido_por = EXCLUDED.definido_por, definido_em = now(),
               veio_de_sugestao = EXCLUDED.veio_de_sugestao"""),
        {"t": tipo, "c": str(codigo_omie), "e": int(erp_id), "u": getattr(usuario, "id", None),
         "v": bool(veio_de_sugestao)})
    if not veio_de_sugestao:
        registrar_evento(s, "sincronia_omie", 0, "TRADUCAO_DEFINIDA",
                         {"tipo": tipo, "codigo_omie": str(codigo_omie), "erp_id": int(erp_id)},
                         getattr(usuario, "id", None))


# ---------------------------------------------------------------------------
# O que o OMIE tem desta conta
# ---------------------------------------------------------------------------
def _titulos_do_omie(s: Session, cc: int, desde: Optional[date],
                     obras: Optional[list[dict[str, Any]]] = None) -> list[dict[str, Any]]:
    """Os títulos desta sincronia. TODOS: a pagar, pagos, pagos em parte, a
    receber, recebidos e cancelados. Entram:

      · os da CONTA — os que estão nela e os que foram pagos por ela;
      · os das OBRAS QUE ENTRAM INTEIRAS (13/12/2026) — todo título com
        rateio no departamento, de qualquer conta. O dono: "também precisarei
        importar dados de determinadas obras, mesmo que de outras contas."

    Com "desde" (o da conta, ou o de cada obra): entra o que vence a partir
    dele, o que ainda está em aberto (seja qual for o vencimento — conta
    atrasada é justamente a que importa), e o que vencia antes mas foi pago a
    partir dele (a baixa aconteceu no período)."""
    linhas = s.execute(text("""
        SELECT t.* FROM painel.titulos t
         WHERE t.id_conta_corrente = :cc
            OR t.codigo_lancamento_omie IN (SELECT ncodtitulo FROM painel.movimentos
                                             WHERE ncodcc = :cc)"""), {"cc": cc}).mappings().all()
    # ⚑ O QUE DECIDE É A CONTA DA BAIXA (13/12/2026, dono): "o que importa é
    # conta de baixa e/ou centro de custo, para todos os aspectos." A conta
    # PREVISTA no título do OMIE não vale para nada: "a conta prevista no OMIE
    # está sempre a mesma conta, então ela vai dar uma informação errada." O
    # título é desta conta só se o dinheiro saiu (ou entrou) por ela; o que
    # ainda não foi pago chega pela OBRA (obras inteiras).
    movs = _movimentos(s, [l["codigo_lancamento_omie"] for l in linhas])
    linhas = [l for l in linhas if _da_conta(l, movs.get(l["codigo_lancamento_omie"], []), cc)]
    saida = {l["codigo_lancamento_omie"]: dict(l) for l in _no_periodo(s, linhas, desde)}
    por_desde: dict[Optional[date], list[str]] = {}
    for o in obras or []:
        por_desde.setdefault(o.get("desde"), []).append(str(o["codigo_dep"]))
    for d, deps in por_desde.items():
        linhas = s.execute(text("""
            SELECT t.* FROM painel.titulos t
             WHERE t.codigo_lancamento_omie IN (SELECT codigo_lancamento_omie FROM painel.rateio
                                                 WHERE ccoddep = ANY(:d))"""),
            {"d": deps}).mappings().all()
        for l in _no_periodo(s, linhas, d):
            saida.setdefault(l["codigo_lancamento_omie"], dict(l))
    return list(saida.values())


def _da_conta(t: Any, movs: list[dict[str, Any]], cc: int) -> bool:
    reais = [m for m in _pernas_reais(movs, _liquido_do_omie(t))
             if _dec(m.get("nvalpago")) > 0 and _data(m.get("ddtpagamento"))]
    return any(m.get("ncodcc") == cc for m in reais)


def _no_periodo(s: Session, linhas, desde: Optional[date]) -> list[Any]:
    if not desde:
        return list(linhas)
    pagos_no_periodo = {l[0] for l in s.execute(text(
        "SELECT ncodtitulo, ddtpagamento FROM painel.movimentos WHERE ncodtitulo = ANY(:c)"),
        {"c": [l["codigo_lancamento_omie"] for l in linhas] or [0]}).all()
        if (_data(l[1]) or date.min) >= desde}
    saida = []
    for l in linhas:
        ref = _data(l.get("data_vencimento")) or _data(l.get("data_emissao"))
        em_aberto = not re.search(r"pago|recebido|conciliado|liquidado|cancel",
                                  str(l.get("status_titulo") or ""), re.I)
        if ref is None or ref >= desde or em_aberto \
                or l["codigo_lancamento_omie"] in pagos_no_periodo:
            saida.append(l)
    return saida


def _escopo(s: Session, cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Os títulos da sincronia: os da conta (pela baixa), os das obras que
    entram inteiras, e os que vieram do OMIE sem obra e tiveram a obra dita no
    ERP — quando é uma dessas obras (a definição vale como o rateio)."""
    obras = obras_inteiras(s, cfg["id"])
    saida = {x["codigo_lancamento_omie"]: x for x in
             _titulos_do_omie(s, cfg["codigo_omie_cc"], cfg["desde"], obras)}
    if not obras:
        return list(saida.values())
    deps = _departamentos_traduzidos(s)
    desde_da_obra = {deps[str(o["codigo_dep"])]: o.get("desde") for o in obras
                     if str(o["codigo_dep"]) in deps}
    definidos = {int(k): v for k, v in _centros_definidos(s).items()
                 if k.isdigit() and v in desde_da_obra}
    if definidos:
        linhas = s.execute(text("SELECT * FROM painel.titulos WHERE codigo_lancamento_omie = ANY(:c)"),
                           {"c": list(definidos)}).mappings().all()
        por_desde: dict[Any, list[Any]] = {}
        for l in linhas:
            por_desde.setdefault(desde_da_obra[definidos[l["codigo_lancamento_omie"]]], []).append(l)
        for d, ls in por_desde.items():
            for l in _no_periodo(s, ls, d):
                saida.setdefault(l["codigo_lancamento_omie"], dict(l))
    return list(saida.values())


def _departamentos_traduzidos(s: Session) -> dict[str, int]:
    """Departamento do OMIE → obra do ERP (o que a tradução já sabe)."""
    m = {str(l[1]): l[0] for l in s.execute(text(
        "SELECT id, codigo_omie_depto FROM obras WHERE codigo_omie_depto IS NOT NULL")).all()}
    m.update({str(l[0]): l[1] for l in s.execute(text(
        "SELECT codigo_omie, erp_id FROM sincronia_omie_depara WHERE tipo = 'DEPARTAMENTO'")).all()})
    return m


# ---------------------------------------------------------------------------
# AS OBRAS QUE ENTRAM INTEIRAS (migração 148)
# ---------------------------------------------------------------------------
def _tem_obras(s: Session) -> bool:
    return bool(s.execute(text("SELECT to_regclass('public.sincronia_omie_obras')")).scalar())


def obras_inteiras(s: Session, conta_id: int) -> list[dict[str, Any]]:
    if not _tem_obras(s):
        return []
    return [dict(l) for l in s.execute(text("""
        SELECT codigo_dep, descricao, desde FROM sincronia_omie_obras
         WHERE conta_id = :c ORDER BY descricao"""), {"c": conta_id}).mappings().all()]


def departamentos_do_omie(s: Session) -> list[dict[str, Any]]:
    """Os departamentos (obras) que a cópia do OMIE conhece, com quantos títulos."""
    return [dict(l) for l in s.execute(text("""
        SELECT ccoddep AS codigo, max(cdesdep) AS descricao,
               count(DISTINCT codigo_lancamento_omie) AS quantos
          FROM painel.rateio WHERE ccoddep IS NOT NULL
         GROUP BY ccoddep ORDER BY max(cdesdep)""")).mappings().all()]


def incluir_obra(s: Session, conta_id: int, codigo_dep: str, desde: Any, usuario) -> dict[str, Any]:
    if not _tem_obras(s):
        raise ErroValidacao("Falta a atualização do banco (148): peça a um administrador para "
                            "apertar Aplicar atualizações do banco.")
    _conta(s, conta_id)
    codigo_dep = str(codigo_dep or "").strip()
    nome = s.execute(text("SELECT max(cdesdep), count(*) FROM painel.rateio WHERE ccoddep = :d"),
                     {"d": codigo_dep}).first()
    if not codigo_dep or not nome[1]:
        raise ErroValidacao("Escolha o departamento (obra) do OMIE.")
    outra = s.execute(text("""SELECT o.conta_id, cb.descricao FROM sincronia_omie_obras o
                                JOIN sincronia_omie_contas c ON c.id = o.conta_id
                                JOIN contas_bancarias cb ON cb.id = c.conta_bancaria_id
                               WHERE o.codigo_dep = :d"""), {"d": codigo_dep}).first()
    if outra and outra[0] != conta_id:
        raise ErroValidacao(f"Essa obra já entra inteira pela sincronia da conta {outra[1]}.")
    d = _data(desde)
    s.execute(text("""
        INSERT INTO sincronia_omie_obras (codigo_dep, conta_id, descricao, desde, incluida_por)
        VALUES (:d, :c, :n, :ds, :u)
        ON CONFLICT (codigo_dep) DO UPDATE SET desde = EXCLUDED.desde, descricao = EXCLUDED.descricao"""),
        {"d": codigo_dep, "c": conta_id, "n": nome[0], "ds": d, "u": getattr(usuario, "id", None)})
    registrar_evento(s, "sincronia_omie", conta_id, "OBRA_INTEIRA_INCLUIDA",
                     {"departamento": codigo_dep, "descricao": nome[0],
                      "desde": d.isoformat() if d else None}, getattr(usuario, "id", None))
    return {"ok": True}


def retirar_obra(s: Session, conta_id: int, codigo_dep: str, usuario) -> dict[str, Any]:
    """Tira a obra da lista. O que já entrou FICA no ERP (não é apagado nem
    cancelado) — só deixa de ser atualizado, a não ser que também passe pela conta."""
    if not _tem_obras(s):
        return {"ok": True}
    n = s.execute(text("DELETE FROM sincronia_omie_obras WHERE conta_id = :c AND codigo_dep = :d"),
                  {"c": conta_id, "d": str(codigo_dep)}).rowcount
    if n:
        registrar_evento(s, "sincronia_omie", conta_id, "OBRA_INTEIRA_RETIRADA",
                         {"departamento": str(codigo_dep)}, getattr(usuario, "id", None))
    return {"ok": True}


def _contas_ligadas(s: Session) -> dict[int, int]:
    """Conta do OMIE → conta do ERP (pelo `codigo_omie` do cadastro)."""
    return {int(l[0]): l[1] for l in s.execute(text(
        "SELECT codigo_omie, id FROM contas_bancarias WHERE codigo_omie IS NOT NULL")).all()}


# ---------------------------------------------------------------------------
# NADA SEM CENTRO DE CUSTO (13/12/2026). O dono: "nada pode ficar sem centro
# de custo. Isso é uma falha do OMIE. O que não tiver precisa ser definido onde."
# O título do OMIE sem departamento não entra até alguém dizer a obra — aqui,
# com sugestão (o que o mesmo credor teve nos outros títulos) e em lote, porque
# ele não tem tempo de ir título a título.
# ---------------------------------------------------------------------------
def _centros_definidos(s: Session) -> dict[str, int]:
    if not s.execute(text("SELECT to_regclass('public.sincronia_omie_centro_definido')")).scalar():
        return {}
    return {l[0]: l[1] for l in s.execute(text(
        "SELECT chave, obra_id FROM sincronia_omie_centro_definido")).all()}


def _obra_do_movimento(s: Session, cfg, dp, chave: str, tipo: str,
                       bruto: Any) -> tuple[Optional[int], Optional[str]]:
    """(obra, o que falta). Tarifa, rendimento e aporte precisam de obra: a do
    OMIE (departamento do movimento), a definida no ERP, ou a padrão da conta."""
    from app.apps.erp.core.titulos.receber import TIPOS_COM_CENTRO_DE_CUSTO
    from app.apps.painel.sync.fato import _departamentos_do_bruto
    if tipo not in TIPOS_COM_CENTRO_DE_CUSTO:
        return None, None
    deps = sorted(_departamentos_do_bruto(bruto or "{}"), key=lambda x: -x[1])
    if deps:
        obra = dp["DEPARTAMENTO"].get(str(deps[0][0]))
        return (obra, None) if obra else (None, f"departamento {deps[0][0]}")
    if dp.get("CENTRO", {}).get(chave):
        return dp["CENTRO"][chave], None
    if cfg.get("obra_padrao_id"):
        return cfg["obra_padrao_id"], None
    return None, ("sem centro de custo no OMIE — defina a obra em \"Sem centro de custo\", "
                  "ou o centro de custo das tarifas e rendimentos da conta")


def sem_centro_de_custo(s: Session, conta_id: int) -> list[dict[str, Any]]:
    """O que esta sincronia traria e não tem obra: títulos sem departamento no
    OMIE e ainda sem definição no ERP. Cada um com a SUGESTÃO, quando o mesmo
    credor foi, nos outros títulos do OMIE, quase sempre para a mesma obra."""
    cfg = _conta(s, conta_id)
    definidos = _centros_definidos(s)
    escopo = [x for x in _escopo(s, cfg)
              if "CANCEL" not in str(x.get("status_titulo") or "").upper()
              and str(x["codigo_lancamento_omie"]) not in definidos]
    codigos = [x["codigo_lancamento_omie"] for x in escopo] or [0]
    com_rateio = {l[0] for l in s.execute(text(
        "SELECT DISTINCT codigo_lancamento_omie FROM painel.rateio "
        "WHERE codigo_lancamento_omie = ANY(:c)"), {"c": codigos}).all()}
    sem = [x for x in escopo if x["codigo_lancamento_omie"] not in com_rateio]
    # E os que não são de conta nenhuma ainda: sem obra no OMIE e sem baixa.
    # Sem obra não chegam por "obras inteiras"; sem baixa, por conta nenhuma —
    # ficariam invisíveis. Aparecem aqui para alguém dizer a obra.
    orfaos = s.execute(text("""
        SELECT t.* FROM painel.titulos t
         WHERE NOT EXISTS (SELECT 1 FROM painel.rateio r
                            WHERE r.codigo_lancamento_omie = t.codigo_lancamento_omie)
           AND COALESCE(t.status_titulo, '') !~* 'cancel'""")).mappings().all()
    ja = {x["codigo_lancamento_omie"] for x in sem}
    movs_o = _movimentos(s, [o["codigo_lancamento_omie"] for o in orfaos])
    for o in orfaos:
        k = o["codigo_lancamento_omie"]
        if k in ja or str(k) in definidos:
            continue
        reais = [m for m in _pernas_reais(movs_o.get(k, []), _liquido_do_omie(o))
                 if _dec(m.get("nvalpago")) > 0 and _data(m.get("ddtpagamento"))]
        if not reais:
            sem.append(dict(o))
    if not sem:
        return []
    clientes = list({x.get("codigo_cliente_fornecedor") for x in sem if x.get("codigo_cliente_fornecedor")})
    dp = _depara(s)
    historico: dict[Any, dict[int, int]] = {}
    for cli, dep, n in s.execute(text("""
            SELECT t.codigo_cliente_fornecedor, r.ccoddep, count(*) FROM painel.titulos t
              JOIN painel.rateio r ON r.codigo_lancamento_omie = t.codigo_lancamento_omie
             WHERE t.codigo_cliente_fornecedor = ANY(:c) GROUP BY 1, 2"""),
            {"c": clientes or [0]}).all():
        obra = dp["DEPARTAMENTO"].get(str(dep))
        if obra:
            h = historico.setdefault(cli, {})
            h[obra] = h.get(obra, 0) + n
    nomes = {l[0]: l[1] for l in s.execute(text(
        "SELECT codigo, razao_social FROM painel.clientes WHERE codigo = ANY(:c)"),
        {"c": clientes or [0]}).all()}
    saida = []
    for x in sem:
        cli = x.get("codigo_cliente_fornecedor")
        h = historico.get(cli) or {}
        total = sum(h.values())
        obra, n = max(h.items(), key=lambda kv: kv[1]) if h else (None, 0)
        # só sugere quando o credor é de UMA obra (80% ou mais das vezes)
        sugerido = obra if total and n / total >= 0.8 else None
        saida.append({
            "chave": str(x["codigo_lancamento_omie"]),
            "sp": str(x.get("numero_documento") or "").strip() or f"OMIE-{x['codigo_lancamento_omie']}",
            "natureza": "receber" if x.get("natureza") == "R" else "pagar",
            "credor": nomes.get(cli) or "", "valor": float(_liquido_do_omie(x)),
            "vencimento": (_data(x.get("data_vencimento")) or date.min).isoformat(),
            "observacao": (x.get("observacao") or "")[:200],
            "sugerido_id": sugerido,
            "sugerido_como": f"o credor foi para esta obra em {n} de {total} títulos no OMIE"
                             if sugerido else None})
    return sorted(saida, key=lambda i: -i["valor"])


def definir_centro(s: Session, chaves: list[str], obra_id: int, usuario) -> dict[str, Any]:
    """Diz a obra de um ou de vários títulos (ou movimentos) que vieram sem
    centro de custo. Vale para as próximas rodadas; fica registrado quem disse."""
    if not s.execute(text("SELECT to_regclass('public.sincronia_omie_centro_definido')")).scalar():
        raise ErroValidacao("Falta a atualização do banco (148): peça a um administrador para "
                            "apertar Aplicar atualizações do banco.")
    if not s.execute(text("SELECT 1 FROM obras WHERE id = :i"), {"i": int(obra_id or 0)}).first():
        raise ErroValidacao("Escolha a obra (ou a sede).")
    chaves = [str(c).strip() for c in chaves or [] if str(c).strip()]
    if not chaves:
        raise ErroValidacao("Marque ao menos um título.")
    for c in chaves:
        s.execute(text("""
            INSERT INTO sincronia_omie_centro_definido (chave, obra_id, definido_por)
            VALUES (:c, :o, :u)
            ON CONFLICT (chave) DO UPDATE SET obra_id = EXCLUDED.obra_id,
                   definido_por = EXCLUDED.definido_por, definido_em = now()"""),
            {"c": c, "o": int(obra_id), "u": getattr(usuario, "id", None)})
    registrar_evento(s, "sincronia_omie", 0, "CENTRO_DE_CUSTO_DEFINIDO",
                     {"obra_id": int(obra_id), "quantos": len(chaves), "chaves": chaves[:500]},
                     getattr(usuario, "id", None))
    return {"ok": True, "definidos": len(chaves)}


def contas_ligadas_lista(s: Session) -> list[dict[str, Any]]:
    """As contas do ERP já ligadas a uma conta do OMIE — para a tela mostrar."""
    return [dict(l) for l in s.execute(text("""
        SELECT cb.id, cb.descricao, cb.codigo_omie, cc.descricao AS conta_omie
          FROM contas_bancarias cb LEFT JOIN painel.contas_correntes cc ON cc.codigo = cb.codigo_omie
         WHERE cb.codigo_omie IS NOT NULL ORDER BY cb.descricao""")).mappings().all()]


def ligar_conta(s: Session, codigo_omie: Any, conta_bancaria_id: int, usuario) -> None:
    """Diz que a conta X do OMIE é a conta Y do ERP — para que o pagamento
    que saiu dela entre no ERP na conta certa. Uma conta de cada lado."""
    from app.apps.erp.db.models.cadastros import ContaBancaria
    try:
        cc = int(codigo_omie)
    except (TypeError, ValueError):
        raise ErroValidacao("Conta do OMIE inválida.")
    conta = s.get(ContaBancaria, int(conta_bancaria_id or 0))
    if conta is None:
        raise ErroValidacao("Escolha a conta do ERP.")
    if conta.codigo_omie and int(conta.codigo_omie) != cc:
        raise ErroValidacao(f"A conta {conta.descricao} do ERP já está ligada a outra conta do OMIE.")
    outra = s.execute(text("SELECT descricao FROM contas_bancarias WHERE codigo_omie = :c AND id <> :i"),
                      {"c": cc, "i": conta.id}).first()
    if outra:
        raise ErroValidacao(f"Essa conta do OMIE já está ligada à conta {outra[0]} do ERP.")
    conta.codigo_omie = cc
    s.flush()
    registrar_evento(s, "conta_bancaria", conta.id, "CONTA_OMIE_LIGADA", {"codigo_omie": cc},
                     getattr(usuario, "id", None))


def _rateio(s: Session, codigos: list[int]) -> dict[int, list[dict[str, Any]]]:
    m: dict[int, list[dict[str, Any]]] = {}
    for l in s.execute(text("""SELECT * FROM painel.rateio WHERE codigo_lancamento_omie = ANY(:c)
                               ORDER BY codigo_lancamento_omie, seq"""),
                       {"c": codigos or [0]}).mappings().all():
        m.setdefault(l["codigo_lancamento_omie"], []).append(dict(l))
    return m


def _movimentos(s: Session, codigos: list[int]) -> dict[int, list[dict[str, Any]]]:
    m: dict[int, list[dict[str, Any]]] = {}
    for l in s.execute(text("""SELECT * FROM painel.movimentos WHERE ncodtitulo = ANY(:c)
                               ORDER BY ncodtitulo, id"""),
                       {"c": codigos or [0]}).mappings().all():
        m.setdefault(l["ncodtitulo"], []).append(dict(l))
    return m


def _liquido_do_omie(t: dict[str, Any]) -> Decimal:
    ret = sum((_dec(t.get(k)) for k in ("valor_ir", "valor_iss", "valor_inss", "valor_pis",
                                        "valor_cofins", "valor_csll")), Decimal("0.00"))
    return _dec(t.get("valor_documento")) - ret


def _pernas_reais(movs: list[dict[str, Any]], liquido: Decimal) -> list[dict[str, Any]]:
    """Das linhas de movimento do OMIE, as que são DINHEIRO SAINDO OU ENTRANDO.

    ⚑ 13/12/2026 — O OMIE guarda o MESMO pagamento em mais de uma linha: a
    previsão (sem data), a BAIXA CONSOLIDADA (cLiquidado = S, o total numa
    linha, na conta do título) e os DÉBITOS/CRÉDITOS BANCÁRIOS (um por saída
    real, na conta de onde o dinheiro saiu). A sincronia contava todas — e o
    ensaio da Sicredi LC encheu de "o OMIE tem mais baixas do que o valor do
    título comporta", que era o mesmo pagamento contado duas vezes.

    A regra de qual linha vale NÃO é escrita de novo aqui: é a do Painel
    (`_escolher_recebimentos`), que já resolveu isto em 2026 com o dono —
    prefere as linhas do banco quando elas fecham com a consolidada (é a conta
    REAL de onde o dinheiro saiu), senão fica com a consolidada. Regra repetida
    é regra que diverge na próxima mudança."""
    from app.apps.painel.sync.fato import _escolher_recebimentos
    detalhe = [{"data": str(m.get("ddtpagamento") or ""), "valor": float(_dec(m.get("nvalpago"))),
                "liquido": float(_dec(m.get("nvalliquido"))),
                "desconto": float(_dec(m.get("ndesconto"))),
                "liquidado": str(m.get("cliquidado") or "").strip(),
                "conta": m.get("ncodcc"), "_linha": m} for m in movs]
    pago = sum((Decimal(str(d["valor"])) for d in detalhe if d["liquidado"] == "S"), Decimal("0"))
    desconto = sum((Decimal(str(d["desconto"])) for d in detalhe if d["liquidado"] == "S"),
                   Decimal("0"))
    base = pago if pago > 0 else liquido
    realizado = max((min(base, liquido) if liquido >= 0 else base) - desconto, Decimal("0"))
    escolhidas, _origem = _escolher_recebimentos(detalhe, float(realizado))
    return [dict(d["_linha"], nvalpago=_dec(d["valor"])) for d in escolhidas]


def _quitado(t: dict[str, Any], movs: list[dict[str, Any]]) -> bool:
    """Quitado pela situação do OMIE ("pago", "recebido"… — mas não "parcial"),
    ou porque o dinheiro que saiu, com o desconto, fecha o valor do título.

    ⚑ 13/12/2026: antes bastava UMA linha marcada como liquidada, e o título
    pago em parte entrava como pago inteiro — a parte que faltava sumia."""
    status = str(t.get("status_titulo") or "")
    if re.search(r"parcial", status, re.I):
        return False
    if re.search(r"pago|recebido|conciliado|liquidado", status, re.I):
        return True
    if not any(str(m.get("cliquidado") or "").upper() == "S" for m in movs):
        return False
    liquido = _liquido_do_omie(t)
    pago = sum((_dec(m.get("nvalpago")) for m in _pernas_reais(movs, liquido)), Decimal("0"))
    desconto = sum((_dec(m.get("ndesconto")) for m in movs
                    if str(m.get("cliquidado") or "").upper() == "S"), Decimal("0"))
    return pago + desconto >= liquido - _CENT


def _forma(codigo_tipo_documento: Any) -> str:
    t = str(codigo_tipo_documento or "").upper()
    if "BOL" in t:
        return "BOLETO"
    if "PIX" in t:
        return "PIX"
    if any(x in t for x in ("DARF", "GPS", "GUIA", "DAS", "FGTS")):
        return "GUIA"
    if "DEB" in t:
        return "DEBITO_AUTOMATICO"
    return "TED"


# ---------------------------------------------------------------------------
# A rodada
# ---------------------------------------------------------------------------
def _sem_andamento(passo, total=None, mensagem=""):
    return None


def sincronizar(s: Session, conta_id: int, usuario, *, ensaio: bool = False,
                disparo: str = "TELA", andamento=None) -> dict[str, Any]:
    """Uma rodada completa. Com `ensaio`, calcula tudo e desfaz — mostra o que
    ACONTECERIA, sem gravar (e sem ir ao Pipefy).

    `andamento(passo, total, mensagem)` é o da fila de trabalhos: é ele que deixa
    a tela dizer "título 37 de 120" e que mantém o sinal de vida da rodada.
    Ele dá a GESTÃO que o dono pediu em 12/12/2026: *"se for só um botão, você
    aperta e não sabe o que é que está acontecendo (…) tem que entender se está
    indo, se não está indo, se travou, se deu certo."*"""
    andamento = andamento or _sem_andamento
    cfg = _conta(s, conta_id)
    if not cfg["ativa"] and not ensaio:
        raise ErroValidacao("A sincronia desta conta está desligada.")
    # Rodada que ficou sem fim (o serviço caiu, ou o erro não pôde ser gravado)
    # é fechada aqui: só roda uma de cada vez, então toda rodada aberta antes
    # desta já morreu. Sem isto ela aparecia para sempre como "rodando".
    s.execute(text("""UPDATE sincronia_omie_rodadas
                         SET fim = COALESCE(fim, now()),
                             erro = COALESCE(erro, 'Interrompida sem registro de fim — fechada '
                                                   'na rodada seguinte.')
                       WHERE conta_id = :c AND fim IS NULL"""), {"c": conta_id})
    rodada_id = s.execute(text("""
        INSERT INTO sincronia_omie_rodadas (conta_id, ensaio, disparo, usuario_id)
        VALUES (:c, :e, :d, :u) RETURNING id"""),
        {"c": conta_id, "e": ensaio, "d": disparo, "u": getattr(usuario, "id", None)}).scalar()
    # A rodada entra no histórico JÁ (também o ensaio): se algo quebrar adiante,
    # o erro tem onde ser escrito depois de a sessão ser desfeita.
    s.commit()
    r: dict[str, Any] = {
        "titulos_novos": 0, "titulos_atualizados": 0, "titulos_iguais": 0,
        "titulos_removidos": 0, "baixas_novas": 0, "baixas_removidas": 0,
        "movimentos_novos": 0, "movimentos_atualizados": 0, "movimentos_removidos": 0,
        "anexos_cards": 0, "anexos_arquivos": 0, "anexos_falhas": 0,
        "pendentes": [], "avisos": [], "copia_do_omie_em": copia_atualizada_em(s)}
    # O ENSAIO trabalha dentro de um ponto de retorno e desfaz tudo no fim — e
    # por isso não pode dar sinal de vida no meio: o sinal da fila GRAVA no
    # banco, e gravar fecharia o ponto de retorno (o ensaio passaria a gravar
    # de verdade). Ensaio só lê a cópia, é rápido; o sinal vai antes e depois.
    # A rodada DE VERDADE não usa ponto de retorno: cada título gravado fica,
    # e uma rodada que cair no meio é completada pela seguinte (o vínculo e a
    # assinatura impedem duplicar). É isso que deixa o andamento aparecer ao vivo.
    if ensaio:
        andamento(0, None, "Ensaio: calculando o que entraria (nada é gravado)")
        ponto = s.begin_nested()
        sinal = _sem_andamento
    else:
        s.commit()          # a rodada fica no histórico mesmo se der erro adiante
        ponto = None
        sinal = andamento
    try:
        solicitante = getattr(usuario, "id", None) or cfg["criado_por"]
        if not solicitante:
            raise ErroValidacao("Sem usuário para assinar os títulos trazidos.")
        dp = _depara(s)
        dp["ENSAIO"] = ensaio     # o ensaio não chama a IA: custa e é desfeito
        sinal(0, None, "Lendo a cópia do OMIE")
        titulos = _escopo(s, cfg)
        codigos = [t["codigo_lancamento_omie"] for t in titulos]
        rateios, movs = _rateio(s, codigos), _movimentos(s, codigos)
        vistos_t: set[str] = set()
        total = len(titulos)
        for i, t in enumerate(titulos, start=1):
            if i == 1 or i % 10 == 0 or i == total:
                sinal(i, total, f"Títulos: {i} de {total} ({t.get('numero_documento') or ''})")
            # Cada título no seu ponto de retorno: um que não entra vira aviso
            # com a SP, e a rodada segue (13/12/2026 — um título com duas
            # baixas derrubava o ensaio inteiro da Sicredi LC).
            try:
                with s.begin_nested():
                    _um_titulo(s, cfg, t, rateios.get(t["codigo_lancamento_omie"], []),
                               movs.get(t["codigo_lancamento_omie"], []), dp, solicitante,
                               r, vistos_t)
            except Exception as e:  # noqa: BLE001 — um título não derruba a rodada
                logger.warning("Sincronia OMIE: título %s não entrou (%s)",
                               t.get("numero_documento"), e)
                vistos_t.add(str(t["codigo_lancamento_omie"]))   # não é "sumido"
                r["titulos_com_erro"] = r.get("titulos_com_erro", 0) + 1
                r["avisos"].append(f"{t.get('numero_documento') or t['codigo_lancamento_omie']}: "
                                   f"não entrou nesta rodada — {str(e).splitlines()[0][:200]}")
        sinal(total, total, "Conferindo o que foi excluído no OMIE")
        _remover_sumidos(s, cfg, "TITULO", vistos_t, r)
        sinal(total, total, "Transferências, tarifas e outros movimentos sem título")
        _movimentos_sem_titulo(s, cfg, dp, solicitante, r)
        if ensaio:
            ponto.rollback()
            andamento(1, 1, "Ensaio concluído")
        else:
            s.commit()
            if cfg["buscar_anexos"]:
                _anexos_do_pipefy(s, cfg, usuario, r, andamento)
            s.execute(text("UPDATE sincronia_omie_contas SET ultima_rodada_em = now() WHERE id = :i"),
                      {"i": conta_id})
    except Exception as e:
        # ⚑ 13/12/2026: depois de um erro de gravação a sessão fica QUEBRADA e
        # recusa qualquer comando. Antes, o registro do erro tentava usar essa
        # sessão, falhava, e a rodada ficava sem fim ("rodando" para sempre).
        # Desfaz tudo o que não foi confirmado e só então escreve o erro.
        s.rollback()
        s.execute(text("UPDATE sincronia_omie_rodadas SET fim = now(), erro = :e, resumo = CAST(:r AS jsonb) "
                       "WHERE id = :i"), {"e": str(e)[:500], "r": json.dumps(r, default=str), "i": rodada_id})
        s.commit()
        raise
    if not ensaio:
        # ⚑ 21/12/2026: a lista fixa de pendências — o que esta rodada acusou
        # fica até ser resolvido; o que não acusou mais, sai sozinho.
        from app.apps.erp.core.titulos import pendencias_sincronia
        pendencias_sincronia.com_seguranca(pendencias_sincronia.registrar_rodada, s, conta_id, r)
    r.pop("_avisos_arquivo", None)
    r["pendentes"] = r["pendentes"][:300]
    s.execute(text("UPDATE sincronia_omie_rodadas SET fim = now(), resumo = CAST(:r AS jsonb) WHERE id = :i"),
              {"r": json.dumps(r, default=str), "i": rodada_id})
    return r


def _vinculo(s: Session, tipo: str, chave: str) -> Optional[dict[str, Any]]:
    l = s.execute(text("SELECT * FROM sincronia_omie_vinculos WHERE tipo = :t AND chave_omie = :c"),
                  {"t": tipo, "c": chave}).mappings().first()
    return dict(l) if l else None


def _gravar_vinculo(s: Session, tipo: str, chave: str, erp_id: int, conta_id: int,
                    assinatura: str) -> None:
    s.execute(text("""
        INSERT INTO sincronia_omie_vinculos (tipo, chave_omie, erp_id, conta_id, assinatura)
        VALUES (:t, :c, :e, :k, :a)
        ON CONFLICT (tipo, chave_omie) DO UPDATE SET erp_id = EXCLUDED.erp_id,
               assinatura = EXCLUDED.assinatura, atualizado_em = now()"""),
        {"t": tipo, "c": chave, "e": erp_id, "k": conta_id, "a": assinatura})


def _fornecedor(s: Session, codigo_cliente: Any) -> Optional[int]:
    """O credor/cliente do OMIE no cadastro do ERP — pelo código do OMIE, pelo
    CNPJ/CPF, ou cadastrado agora (com o que a cópia do OMIE tem)."""
    from app.apps.erp.core.cadastros import fornecedores as svc_forn
    from app.apps.erp.db.models.cadastros import Fornecedor
    if not codigo_cliente:
        return None
    l = s.execute(text("SELECT id FROM fornecedores WHERE codigo_omie = :c"),
                  {"c": int(codigo_cliente)}).first()
    if l:
        return l[0]
    c = s.execute(text("SELECT * FROM painel.clientes WHERE codigo = :c"),
                  {"c": int(codigo_cliente)}).mappings().first()
    if c is None:
        return None
    doc = re.sub(r"\D", "", c["cnpj_cpf"] or "")
    if doc:
        l = s.execute(text("SELECT id FROM fornecedores WHERE cnpj_cpf = :d"), {"d": doc}).first()
        if l:
            s.execute(text("UPDATE fornecedores SET codigo_omie = :c WHERE id = :i AND codigo_omie IS NULL"),
                      {"c": int(codigo_cliente), "i": l[0]})
            return l[0]
    if len(doc) not in (11, 14):
        return None
    with s.begin_nested():
        f = svc_forn.criar(s, {"tipo_pessoa": "PF" if len(doc) == 11 else "PJ", "cnpj_cpf": doc,
                               "razao_social": (c["razao_social"] or c["nome_fantasia"] or doc).strip(),
                               "origem": "OMIE"}, None)
        s.flush()
        f.codigo_omie = int(codigo_cliente)
    return f.id


def _tipo_do_titulo(s: Session, categoria_id: int, natureza: str) -> str:
    from app.apps.erp.core.titulos.derivacao import _PREFERENCIA
    from app.apps.erp.db.models.cadastros import Categoria
    if natureza == "R":
        return "T2_SERVICO_NFSE"         # o mesmo do título a receber do ERP
    cat = s.get(Categoria, categoria_id)
    permitidos = [t.value if hasattr(t, "value") else str(t) for t in (cat.tipos_permitidos or [])]
    for t in _PREFERENCIA:
        if not permitidos or t.value in permitidos:
            return t.value
    return "T1_MATERIAL_NFE"


def _um_titulo(s: Session, cfg, t: dict[str, Any], rateio: list[dict[str, Any]],
               movs: list[dict[str, Any]], dp, solicitante: int, r: dict[str, Any],
               vistos: set[str]) -> None:
    codigo = t["codigo_lancamento_omie"]
    chave = str(codigo)
    sp = str(t.get("numero_documento") or "").strip() or f"OMIE-{codigo}"
    rot = f"{sp} ({'a receber' if t['natureza'] == 'R' else 'a pagar'}, {_dec(t.get('valor_documento'))})"
    cat_id = dp["CATEGORIA"].get(str(t.get("codigo_categoria") or ""))
    v = _vinculo(s, "TITULO", chave)
    if v and v.get("categoria_revisada_id"):
        # Alguém já revisou a conta deste título (categoria 1:N do OMIE): a
        # escolha dele vale, e a rodada não volta para a conta padrão.
        cat_id = v["categoria_revisada_id"]
    if not rateio and dp.get("CENTRO", {}).get(chave):
        # o OMIE não disse a obra; o ERP disse (fila "sem centro de custo")
        rateio = [{"ccoddep": None, "cdesdep": "definido no ERP", "nperdep": 100,
                   "nvaldep": t.get("valor_documento")}]
        deps = [(dp["CENTRO"][chave], rateio[0])]
    else:
        deps = [(dp["DEPARTAMENTO"].get(str(x.get("ccoddep") or "")), x) for x in rateio]
    falta = []
    if not cat_id:
        falta.append(f"categoria {t.get('codigo_categoria') or '(vazia)'}")
    if not rateio:
        falta.append("sem centro de custo no OMIE — defina a obra em \"Sem centro de custo\"")
    elif any(o is None for o, _ in deps):
        falta.append("departamento " + ", ".join(str(x.get("ccoddep")) for o, x in deps if o is None))
    # Pagamento que saiu de uma conta do OMIE sem conta no ERP: o título NÃO
    # entra pela metade (sem a baixa) — fica pendente até a conta ser ligada
    # (13/12/2026: "não posso simplesmente sincronizar isso aí e ficar à parte").
    ligadas = dp.get("CONTAS", {})
    soltas = sorted({m.get("ncodcc") for m in _pernas_reais(movs, _liquido_do_omie(t))
                     if m.get("ncodcc") and m.get("ncodcc") != cfg["codigo_omie_cc"]
                     and int(m["ncodcc"]) not in ligadas and _dec(m.get("nvalpago")) > 0
                     and _data(m.get("ddtpagamento"))})
    if soltas:
        falta.append("pago pela conta " + ", ".join(_nome_cc(s, dp, c) for c in soltas)
                     + " do OMIE, que não está ligada a nenhuma conta do ERP")
    if falta:
        vistos.add(chave)              # não remove o que já existe por causa disso
        r["pendentes"].append({"sp": rot, "falta": "; ".join(falta), "chave": f"T{chave}"})
        return
    forn = _fornecedor(s, t.get("codigo_cliente_fornecedor"))
    if not forn:
        vistos.add(chave)
        r["pendentes"].append({"sp": rot, "falta": "fornecedor sem CNPJ/CPF na cópia do OMIE",
                               "chave": f"T{chave}"})
        return
    vistos.add(chave)
    # Categoria do OMIE que vira mais de uma conta: o sistema escolhe (regra,
    # histórico do credor, IA) — o dono não tem tempo de revisar título a
    # título (13/12/2026). A IA só roda no título NOVO e fora do ensaio.
    cod_cat = str(t.get("codigo_categoria") or "")
    escolha = None
    if cod_cat in dp.get("REVISAR", {}) and not (v and v.get("categoria_revisada_id")):
        from app.apps.erp.core.titulos import desdobrar
        escolha = desdobrar.escolher(
            s, dp["REVISAR"][cod_cat], padrao_id=cat_id, fornecedor_id=forn,
            descricao=t.get("observacao") or "", valor=t.get("valor_documento"),
            usar_ia=v is None and not dp.get("ENSAIO"))
        cat_id = escolha["categoria_id"]
    bruto = _dec(t.get("valor_documento"))
    ret = {"IRRF": _dec(t.get("valor_ir")), "ISS": _dec(t.get("valor_iss")),
           "INSS": _dec(t.get("valor_inss")),
           "PCC": _dec(t.get("valor_pis")) + _dec(t.get("valor_cofins")) + _dec(t.get("valor_csll"))}
    total_ret = sum(ret.values(), Decimal("0.00"))
    liquido = (bruto - total_ret).quantize(_CENT)
    venc = _data(t.get("data_vencimento")) or _data(t.get("data_emissao")) or date.today()
    emissao = _data(t.get("data_emissao"))
    quitado = _quitado(t, movs)
    cancelado = "CANCEL" in str(t.get("status_titulo") or "").upper()
    desejo = {"sp": sp, "quitado": quitado, "natureza": t["natureza"], "fornecedor": forn, "categoria": cat_id,
              "bruto": str(bruto), "ret": {k: str(v) for k, v in ret.items()},
              "venc": str(venc), "emissao": str(emissao), "obs": t.get("observacao") or "",
              "rateio": [(o, str(x.get("nperdep")), str(x.get("nvaldep"))) for o, x in deps],
              "forma": _forma(t.get("codigo_tipo_documento")), "cancelado": cancelado,
              "status": t.get("status_titulo"),
              "movs": [(m.get("ddtpagamento"), str(m.get("nvalpago")), m.get("ncodcc"),
                        m.get("cliquidado")) for m in movs]}
    # ⚑ 21/12/2026 — os juros do OMIE (njuros + nmulta) e a regra da Beevale
    # entram na "assinatura" do título SÓ quando há juros: sem isso, título
    # que já tinha passado pela sincronia era pulado como "igual" e nunca
    # ganhava os juros (nem a troca por taxa da Beevale). Título sem juros
    # continua com a mesma assinatura — não é refeito à toa.
    acr = _juros_do_omie(movs) if t["natureza"] != "R" else Decimal("0")
    if acr >= _CENT:
        desejo["juros"] = str(acr)
        if forn:
            from app.apps.erp.core.pagamentos.conciliacao import e_beevale
            desejo["beevale"] = e_beevale(s.execute(text(
                "SELECT coalesce(razao_social, '') || ' ' || coalesce(nome_fantasia, '') "
                "FROM fornecedores WHERE id = :f"), {"f": forn}).scalar())
    ass = _assinatura(desejo)
    if v and v["assinatura"] == ass:
        r["titulos_iguais"] += 1
        return
    titulo_id = _gravar_titulo(s, cfg, v["erp_id"] if v else None, t, desejo, liquido, total_ret,
                               ret, venc, emissao, deps, solicitante)
    _gravar_vinculo(s, "TITULO", chave, titulo_id, cfg["id"], ass)
    s.execute(text("""UPDATE sincronia_omie_vinculos
                         SET revisar_categoria = :r, categoria_omie = :n
                       WHERE tipo = 'TITULO' AND chave_omie = :c"""),
              {"r": cod_cat in dp.get("REVISAR", {}), "c": chave,
               "n": f"{cod_cat} · {dp.get('REVISAR', {}).get(cod_cat) or ''}".strip(" ·")})
    if escolha and escolha["origem"] != "PADRAO":
        # Decidido pelo sistema: vale como revisado (sai da fila) e as próximas
        # rodadas não decidem de novo. `revisada_por` vazio = foi o sistema.
        s.execute(text("""UPDATE sincronia_omie_vinculos
                             SET categoria_revisada_id = :k, revisada_em = now()
                           WHERE tipo = 'TITULO' AND chave_omie = :c"""),
                  {"k": escolha["categoria_id"], "c": chave})
        registrar_evento(s, "titulo", titulo_id, "CATEGORIA_ESCOLHIDA", {
            "categoria_omie": dp["REVISAR"][cod_cat], "categoria_id": escolha["categoria_id"],
            "como": escolha["origem"], "motivo": escolha["motivo"]}, None)
    _baixas(s, cfg, titulo_id, codigo, movs, desejo["forma"], r, sp=sp, quitado=quitado,
            natureza=t["natureza"])
    _ajustar_situacao(s, titulo_id, quitado, cancelado)
    r["titulos_atualizados" if v else "titulos_novos"] += 1


def _nome_cc(s: Session, dp, cc: Any) -> str:
    nomes = dp.setdefault("NOMES_CC", {})
    if cc not in nomes:
        nomes[cc] = s.execute(text("SELECT descricao FROM painel.contas_correntes WHERE codigo = :c"),
                              {"c": cc}).scalar() or f"{cc}"
    return f"'{nomes[cc]}' ({cc})"


def _numero_sp_livre(s: Session, sp: str, t: dict[str, Any], titulo_id: Optional[int]) -> str:
    parcela = str(t.get("numero_parcela") or "").strip()
    candidato = sp
    if parcela and parcela not in ("1", "001", "1/1", "001/001"):
        candidato = f"{sp}-{parcela}"
    dono = s.execute(text("SELECT id FROM titulos WHERE numero_sp = :n"), {"n": candidato}).first()
    if dono and dono[0] != titulo_id:
        candidato = f"{candidato}-OMIE{t['codigo_lancamento_omie']}"
    return candidato


def _gravar_titulo(s: Session, cfg, titulo_id, t, desejo, liquido, total_ret, ret, venc,
                   emissao, deps, solicitante) -> int:
    from app.apps.erp.db.models.cadastros import Categoria, Obra
    from app.apps.erp.db.models.financeiro import (
        EspecieTitulo, Parcela, Rateio, Retencao, StatusParcela, StatusTitulo, Titulo,
        TipoRetencao,
    )
    from app.apps.erp.db.models.cadastros import FormaPagamento, TipoTitulo
    cat = s.get(Categoria, desejo["categoria"])
    descricao = (desejo["obs"] or "").strip() or \
        f"{cat.descricao} — {desejo['sp']} (OMIE)"
    competencia = (emissao or venc).replace(day=1)
    card = numero_do_card(desejo["sp"])
    if titulo_id:
        tit = s.get(Titulo, titulo_id)
    else:
        tit = Titulo(numero_sp=_numero_sp_livre(s, desejo["sp"], t, None),
                     solicitante_id=solicitante, origem=ORIGEM,
                     status=StatusTitulo.APROVADO, valor_retencoes=0)
        s.add(tit)
    tit.tipo = TipoTitulo(_tipo_do_titulo(s, cat.id, desejo["natureza"]))
    tit.especie = EspecieTitulo.RECEBER if desejo["natureza"] == "R" else EspecieTitulo.PAGAR
    tit.fornecedor_id = desejo["fornecedor"]
    if desejo["natureza"] == "R":
        tit.cliente_id = desejo["fornecedor"]
    # ⚑ 21/12/2026: a descrição que o Pipefy completou não é desfeita a cada
    # mudança no OMIE (`complemento_pipefy`) — a do OMIE é a mais pobre.
    from app.apps.erp.core.titulos.complemento_pipefy import descricao_guardada
    do_pipefy = descricao_guardada(s, titulo_id)
    if do_pipefy and len(do_pipefy) > len(descricao.strip()):
        descricao = do_pipefy
    tit.descricao = descricao[:2000]
    tit.valor_bruto = Decimal(desejo["bruto"])
    tit.valor_retencoes = total_ret
    tit.valor_liquido = liquido
    tit.competencia = competencia
    tit.data_emissao_doc = emissao
    tit.categoria_id = cat.id
    tit.forma_pagamento = FormaPagamento(desejo["forma"])
    tit.codigo_omie = t["codigo_lancamento_omie"]
    tit.ref_pipefy = card
    tit.dedutivel = True
    if not tit.aprovado_em:
        tit.aprovado_em = datetime.now(timezone.utc)
    s.flush()
    # parcela única (no OMIE cada parcela é um título), rateio e retenções
    # refeitos do zero a cada mudança — eles são do OMIE, não do ERP
    s.execute(text("DELETE FROM rateios WHERE titulo_id = :i"), {"i": tit.id})
    s.execute(text("DELETE FROM retencoes WHERE titulo_id = :i"), {"i": tit.id})
    # Aqui nunca como quitado: a parte em aberto precisa existir para a baixa
    # que chega agora caber nela. Quem fecha a conta é o fim de `_baixas`.
    _acertar_parcelas(s, tit.id, liquido, venc, quitado=False)
    soma, linhas = Decimal("0.00"), []
    total_pct = sum((_dec(x.get("nperdep")) for _, x in deps), Decimal("0")) or Decimal("100")
    for i, (obra_id, x) in enumerate(deps):
        if i == len(deps) - 1:
            val = liquido - soma
        else:
            val = (liquido * _dec(x.get("nperdep")) / total_pct).quantize(_CENT)
        soma += val
        linhas.append(Rateio(titulo_id=tit.id, obra_id=obra_id, valor=val,
                             percentual=(val / liquido * 100).quantize(Decimal("0.0001"))
                             if liquido else Decimal("0")))
    for l in linhas:
        s.add(l)
    for tipo, val in ret.items():
        if val > 0:
            s.add(Retencao(titulo_id=tit.id, tipo=TipoRetencao(tipo), base_calculo=tit.valor_bruto,
                           aliquota=(val / tit.valor_bruto * 100).quantize(Decimal("0.01"))
                           if tit.valor_bruto else Decimal("0"), valor=val))
    if linhas:
        obra = s.get(Obra, linhas[0].obra_id)
        tit.empresa_id = obra.empresa_id if obra else None
    s.flush()
    registrar_evento(s, "titulo", tit.id,
                     "ATUALIZADO_PELO_OMIE" if titulo_id else "TRAZIDO_DO_OMIE",
                     {"sp": desejo["sp"], "codigo_omie": t["codigo_lancamento_omie"],
                      "status_omie": desejo["status"]}, None)
    return tit.id


def _parcelas(s: Session, titulo_id: int) -> list[dict[str, Any]]:
    """As parcelas do título com o pagamento de cada uma (no máximo um — regra
    "uma parcela, um pagamento", migração 062) e se esse pagamento é uma baixa
    trazida pela sincronia ou foi feito pelo próprio ERP."""
    return [dict(l) for l in s.execute(text("""
        SELECT p.id, p.numero, p.valor, p.vencimento,
               pg.id AS pagamento_id, pg.valor_pago, pg.data_pagamento,
               EXISTS (SELECT 1 FROM sincronia_omie_vinculos v
                        WHERE v.tipo = 'BAIXA' AND v.erp_id = pg.id
                          AND v.assinatura <> 'CASADA') AS da_sincronia
          FROM parcelas p
          LEFT JOIN pagamentos pg ON pg.parcela_id = p.id AND pg.estorna_pagamento_id IS NULL
         WHERE p.titulo_id = :i ORDER BY p.numero"""), {"i": titulo_id}).mappings().all()]


def _acertar_parcelas(s: Session, titulo_id: int, liquido: Decimal, venc: Optional[date],
                      *, quitado: bool) -> None:
    """Deixa as parcelas do título iguais ao que o OMIE diz.

    ⚑ POR QUE MAIS DE UMA PARCELA (13/12/2026): no OMIE um título pode ter DUAS
    baixas (pago em partes). No ERP cada parcela aceita UM pagamento — é a
    trava contra pagar em dobro (migração 062). Então cada baixa ganha a sua
    parcela, do valor que foi pago, e o que falta pagar fica numa parcela em
    aberto. Foi a falta disto que derrubou o ensaio da Sicredi LC em 13/12."""
    from app.apps.erp.db.models.financeiro import Parcela, StatusParcela
    pars = _parcelas(s, titulo_id)
    pagas = [p for p in pars if p["pagamento_id"]]
    abertas = [p for p in pars if not p["pagamento_id"]]
    if not pagas:
        if abertas:
            primeira = abertas[0]
            s.execute(text("UPDATE parcelas SET vencimento = COALESCE(:v, vencimento), valor = :x "
                           "WHERE id = :p"), {"v": venc, "x": liquido, "p": primeira["id"]})
            for p in abertas[1:]:
                s.execute(text("DELETE FROM parcelas WHERE id = :p"), {"p": p["id"]})
        else:
            s.add(Parcela(titulo_id=titulo_id, numero=1, vencimento=venc or date.today(),
                          valor=liquido, status=StatusParcela.ABERTA))
            s.flush()
        return
    # Parcela paga pela sincronia vale o que foi pago nela (as que o ERP pagou
    # ficam como estão: não são da sincronia para mexer).
    for p in pagas:
        if p["da_sincronia"] and Decimal(p["valor"]) != Decimal(p["valor_pago"]):
            s.execute(text("UPDATE parcelas SET valor = :x WHERE id = :p"),
                      {"x": p["valor_pago"], "p": p["id"]})
            p["valor"] = p["valor_pago"]
    resto = (Decimal(liquido) - sum((Decimal(p["valor"]) for p in pagas), Decimal("0"))).quantize(_CENT)
    if quitado or resto <= _CENT:
        for p in abertas:
            s.execute(text("DELETE FROM parcelas WHERE id = :p"), {"p": p["id"]})
        return
    if abertas:
        s.execute(text("UPDATE parcelas SET valor = :x, vencimento = COALESCE(:v, vencimento) "
                       "WHERE id = :p"), {"x": resto, "v": venc, "p": abertas[0]["id"]})
        for p in abertas[1:]:
            s.execute(text("DELETE FROM parcelas WHERE id = :p"), {"p": p["id"]})
    else:
        s.add(Parcela(titulo_id=titulo_id, numero=max(p["numero"] for p in pars) + 1,
                      vencimento=venc or max(p["vencimento"] for p in pars),
                      valor=resto, status=StatusParcela.ABERTA))
        s.flush()


LIMITE_TARIFA = Decimal("50.00")   # pago a mais até isto = tarifa; acima, é erro a conferir


def _baixas(s: Session, cfg, titulo_id: int, codigo: int, movs: list[dict[str, Any]],
            forma: str, r: dict[str, Any], *, sp: str = "", quitado: bool = False,
            natureza: str = "P") -> None:
    """As baixas do título como o OMIE as tem — as que sumiram lá saem daqui,
    menos as já conciliadas no ERP (essas viram aviso).

    Regras (13/12/2026, depois do ensaio da Sicredi LC quebrar):
      · cada baixa vai para a SUA parcela — a de valor igual, senão a de
        vencimento mais próximo; pagamento menor que a parcela a divide em
        duas (a paga e o resto em aberto);
      · parcela que o ERP já pagou NÃO ganha um segundo pagamento: com valor e
        dia iguais, a baixa do OMIE só se liga ao pagamento que existe; sem
        isso, vira aviso;
      · nada disto derruba a rodada: o que não couber vira aviso, com a SP."""
    from app.apps.erp.db.models.cadastros import FormaPagamento
    from app.apps.erp.db.models.financeiro import Pagamento, Parcela, StatusParcela
    rot = sp or str(codigo)
    liquido_omie = s.execute(text("SELECT valor_liquido FROM titulos WHERE id = :i"),
                             {"i": titulo_id}).scalar() or Decimal("0")
    desejadas: dict[str, dict[str, Any]] = {}
    for m in _pernas_reais(movs, Decimal(liquido_omie)):
        pago, dia = _dec(m.get("nvalpago")), _data(m.get("ddtpagamento"))
        if pago <= 0 or dia is None:
            continue
        chave = f"{codigo}|{dia}|{pago}|{m.get('ncodcc') or ''}"
        desejadas[chave] = {"dia": dia, "pago": pago, "cc": m.get("ncodcc")}
    # PAGO A MAIS, POUCO: é TARIFA (13/12/2026 — o dono, sobre R$ 13 num título de
    # R$ 15.716,89: "foi tarifa (…) para pagamento de funcionário"). A baixa fica
    # com o valor do título e a diferença sai como tarifa, na mesma conta e dia,
    # na obra do título — o extrato continua batendo. Acima do limite, é erro e
    # vira aviso ("mais baixas do que o título comporta").
    tarifa = None
    juros = None
    excesso = sum((d["pago"] for d in desejadas.values()), Decimal("0")) - Decimal(liquido_omie)
    # JUROS E MULTA QUE O OMIE JÁ GUARDA NA BAIXA (21/12/2026 — o dono: "quanto à
    # sincronia com o OMIE, você precisa resgatar esses valores de lá"). O
    # BaixaBradesco lê juros e multa no comprovante e lança no OMIE a baixa com
    # o TOTAL pago e os juros à parte (`njuros`); o título fica com o valor do
    # documento. Antes, essa diferença virava "tarifa" (até R$ 50) ou "mais
    # baixas do que o título comporta". Agora sai da baixa e vira juros por
    # atraso, na mesma conta e dia — e a conciliação casa baixa + juros com a
    # linha única do banco, sem régua nenhuma.
    acrescimo = _juros_do_omie(movs)
    if natureza != "R" and desejadas and acrescimo >= _CENT and excesso >= acrescimo - _CENT:
        acrescimo = min(acrescimo, excesso)
        ult_chave, ult = max(desejadas.items(), key=lambda kv: (kv[1]["dia"], kv[1]["pago"]))
        if ult["pago"] - acrescimo > 0:
            del desejadas[ult_chave]
            resto = ult["pago"] - acrescimo
            desejadas[f"{codigo}|{ult['dia']}|{resto}|{ult['cc'] or ''}"] = {**ult, "pago": resto}
            juros = {"dia": ult["dia"], "valor": acrescimo, "cc": ult["cc"]}
            excesso -= acrescimo
    if natureza != "R" and desejadas and _CENT <= excesso <= LIMITE_TARIFA:
        ult_chave, ult = max(desejadas.items(), key=lambda kv: (kv[1]["dia"], kv[1]["pago"]))
        del desejadas[ult_chave]
        resto = ult["pago"] - excesso
        if resto > 0:
            desejadas[f"{codigo}|{ult['dia']}|{resto}|{ult['cc'] or ''}"] = {**ult, "pago": resto}
        tarifa = {"dia": ult["dia"], "valor": excesso, "cc": ult["cc"]}
    linhas = s.execute(text(
        "SELECT chave_omie, erp_id, assinatura FROM sincronia_omie_vinculos WHERE tipo = 'BAIXA' "
        "AND chave_omie LIKE :p"), {"p": f"{codigo}|%"}).all()
    atuais = {l[0]: l[1] for l in linhas}
    casadas = {l[0] for l in linhas if l[2] == "CASADA"}
    for chave, pag_id in atuais.items():
        if chave in desejadas:
            continue
        if chave in casadas:
            # o pagamento é do ERP (a baixa do OMIE só se ligou a ele): sai o
            # vínculo, o pagamento fica
            s.execute(text("DELETE FROM sincronia_omie_vinculos WHERE tipo = 'BAIXA' "
                           "AND chave_omie = :c"), {"c": chave})
            continue
        conc = s.execute(text("SELECT 1 FROM conciliacoes WHERE pagamento_id = :p "
                              "AND desfeita_em IS NULL"), {"p": pag_id}).first()
        if conc:
            r["avisos"].append(f"{rot}: a baixa {chave} sumiu no OMIE, mas já está conciliada "
                               "no ERP — confira.")
            continue
        s.execute(text("DELETE FROM pagamentos WHERE id = :p"), {"p": pag_id})
        s.execute(text("DELETE FROM sincronia_omie_vinculos WHERE tipo = 'BAIXA' AND chave_omie = :c"),
                  {"c": chave})
        r["baixas_removidas"] += 1
    liquido = s.execute(text("SELECT valor_liquido FROM titulos WHERE id = :i"),
                        {"i": titulo_id}).scalar() or Decimal("0")
    if any(c not in desejadas for c in atuais):
        _acertar_parcelas(s, titulo_id, liquido, None, quitado=quitado)
    novas = sorted(((c, d) for c, d in desejadas.items() if c not in atuais),
                   key=lambda x: (x[1]["dia"], x[1]["pago"]))
    for chave, d in novas:
        conta = cfg["conta_bancaria_id"] if d["cc"] == cfg["codigo_omie_cc"] else None
        if conta is None and d["cc"]:
            l = s.execute(text("SELECT id FROM contas_bancarias WHERE codigo_omie = :c"),
                          {"c": d["cc"]}).first()
            conta = l[0] if l else None
        if conta is None:
            r["avisos"].append(f"{rot}: baixa de {d['pago']} em {d['dia']:%d/%m/%Y} saiu de uma "
                               "conta do OMIE que não está no ERP — o título fica sem essa baixa.")
            continue
        pars = _parcelas(s, titulo_id)
        # 1. O ERP já pagou esta parcela (pagamento que não veio da sincronia)?
        do_erp = [p for p in pars if p["pagamento_id"] and not p["da_sincronia"]]
        igual = next((p for p in do_erp if Decimal(p["valor_pago"]) == d["pago"]
                      and p["data_pagamento"] == d["dia"]), None)
        if igual:
            _gravar_vinculo(s, "BAIXA", chave, igual["pagamento_id"], cfg["id"], "CASADA")
            r["baixas_casadas"] = r.get("baixas_casadas", 0) + 1
            continue
        livres = [p for p in pars if not p["pagamento_id"]]
        if not livres:
            if do_erp:
                x = do_erp[0]
                r["avisos"].append(
                    f"{rot}: a parcela já foi paga no ERP ({x['valor_pago']} em "
                    f"{x['data_pagamento']:%d/%m/%Y}) e o OMIE diz {d['pago']} em "
                    f"{d['dia']:%d/%m/%Y} — a baixa do OMIE não entrou; confira qual vale.")
            else:
                r["avisos"].append(
                    f"{rot}: o OMIE tem mais baixas do que o valor do título comporta "
                    f"({d['pago']} em {d['dia']:%d/%m/%Y} ficou de fora) — confira no OMIE.")
            continue
        # 2. A parcela certa: a de valor igual; senão a de vencimento mais perto.
        alvo = next((p for p in livres if Decimal(p["valor"]) == d["pago"]), None) or \
            min(livres, key=lambda p: abs((p["vencimento"] - d["dia"]).days))
        parcela_id = alvo["id"]
        if d["pago"] < Decimal(alvo["valor"]) - _CENT:
            # pagamento parcial: a parcela se divide — a paga e o resto em aberto
            s.execute(text("UPDATE parcelas SET valor = valor - :x WHERE id = :p"),
                      {"x": d["pago"], "p": alvo["id"]})
            nova = Parcela(titulo_id=titulo_id, numero=max(p["numero"] for p in pars) + 1,
                           vencimento=alvo["vencimento"], valor=d["pago"],
                           status=StatusParcela.ABERTA)
            s.add(nova)
            s.flush()
            parcela_id = nova.id
            r["baixas_parciais"] = r.get("baixas_parciais", 0) + 1
        p = Pagamento(parcela_id=parcela_id, conta_bancaria_id=conta, data_pagamento=d["dia"],
                      valor_pago=d["pago"], meio=FormaPagamento(forma), executado_por_robo=True)
        s.add(p)
        s.flush()
        _gravar_vinculo(s, "BAIXA", chave, p.id, cfg["id"], chave)
        r["baixas_novas"] += 1
    _acertar_parcelas(s, titulo_id, liquido, None, quitado=quitado)
    _tarifa_da_baixa(s, cfg, titulo_id, codigo, tarifa, r, sp=rot)
    # ⚑ 21/12/2026 — A BEEVALE NÃO COBRA JUROS, COBRA TAXA. O dono, mostrando
    # no OMIE uma baixa de 3.538,29 com "juros 52,29": "foi interpretada como
    # juros, o que é até errado, era pra ser tarifa." É o 1,5% que a Beevale
    # cobra por cima do valor da SP. Mesmo corte da baixa, outra natureza:
    # TARIFA (6.2.01) e não juros por atraso.
    beevale = False
    if juros:
        from app.apps.erp.core.pagamentos.conciliacao import e_beevale
        beevale = e_beevale(s.execute(text(
            "SELECT coalesce(f.razao_social, '') || ' ' || coalesce(f.nome_fantasia, '') "
            "FROM titulos t LEFT JOIN fornecedores f ON f.id = t.fornecedor_id WHERE t.id = :t"),
            {"t": titulo_id}).scalar())
    _tarifa_da_baixa(s, cfg, titulo_id, codigo, juros, r, sp=rot, tipo="JUROS_ATRASO",
                     taxa_beevale=beevale)


def _juros_do_omie(movs: list[dict[str, Any]]) -> Decimal:
    """Juros + multa − nada: o que o OMIE registrou de acréscimo nas baixas do
    título. Vale a linha CONSOLIDADA (cLiquidado = S), que é onde o OMIE põe
    os juros; sem ela, as outras linhas com data de pagamento."""
    def soma(linhas):
        return sum((_dec(m.get("njuros")) + _dec(m.get("nmulta")) for m in linhas), Decimal("0"))
    liquidadas = [m for m in movs if str(m.get("cliquidado") or "").strip() == "S"]
    valor = soma(liquidadas) if liquidadas else soma([m for m in movs if m.get("ddtpagamento")])
    return valor if valor > 0 else Decimal("0")


def _tarifa_da_baixa(s: Session, cfg, titulo_id: int, codigo: int, tarifa: Optional[dict[str, Any]],
                     r: dict[str, Any], *, sp: str, tipo: str = "TARIFA",
                     taxa_beevale: bool = False) -> None:
    """A tarifa que o OMIE pôs DENTRO da baixa vira movimentação própria. O
    vínculo é "TAR|…" — fica fora da limpeza dos movimentos sem título.

    Com `tipo="JUROS_ATRASO"` (21/12/2026), os juros e a multa que o OMIE
    registrou na baixa: vínculo "JUR|…", categoria 6.1.02. A movimentação leva
    o comprovante da baixa quando ele chegar (`_ligar_comprovante`)."""
    pre = "JUR" if tipo == "JUROS_ATRASO" else "TAR"
    from app.apps.erp.db.models.financeiro import Movimentacao
    chave = f"{pre}|{codigo}|{tarifa['dia']}|{tarifa['valor']}|{tarifa['cc'] or ''}" if tarifa else None
    if chave and taxa_beevale:
        # o "juros" da baixa é a taxa da Beevale: mesma chave + marca, para a
        # versão antiga (lançada como juros) ser trocada na próxima rodada
        chave += "|BEE"
    for c, mov_id in s.execute(text("SELECT chave_omie, erp_id FROM sincronia_omie_vinculos "
                                    "WHERE tipo = 'MOVIMENTO' AND chave_omie LIKE :p"),
                               {"p": f"{pre}|{codigo}|%"}).all():
        if c == chave:
            return                               # já está como deve
        conc = s.execute(text("SELECT extrato_saida_id FROM movimentacoes WHERE id = :i"),
                         {"i": mov_id}).scalar()
        if conc:
            r["avisos"].append(f"{sp}: {'os juros' if pre == 'JUR' else 'a tarifa'} da baixa mudou no OMIE, mas a antiga já está "
                               "conciliada no ERP — confira.")
            continue
        s.execute(text("DELETE FROM movimentacoes WHERE id = :i"), {"i": mov_id})
        s.execute(text("DELETE FROM sincronia_omie_vinculos WHERE tipo = 'MOVIMENTO' AND chave_omie = :c"),
                  {"c": c})
    if not tarifa:
        return
    conta = cfg["conta_bancaria_id"] if tarifa["cc"] == cfg["codigo_omie_cc"] \
        else _contas_ligadas(s).get(int(tarifa["cc"] or 0))
    if not conta:
        return
    obra = s.execute(text("SELECT obra_id FROM rateios WHERE titulo_id = :t ORDER BY valor DESC LIMIT 1"),
                     {"t": titulo_id}).scalar()
    cat = s.execute(text("SELECT id FROM categorias WHERE codigo = :c AND ativo"),
                    {"c": "6.1.02" if pre == "JUR" and not taxa_beevale else "6.2.01"}).scalar()
    comp = s.execute(text(
        "SELECT p.comprovante_anexo_id FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id "
        "WHERE pa.titulo_id = :t AND p.comprovante_anexo_id IS NOT NULL "
        "ORDER BY p.data_pagamento DESC, p.id DESC LIMIT 1"), {"t": titulo_id}).scalar() \
        if pre == "JUR" else None
    mov = Movimentacao(tipo="TARIFA" if taxa_beevale else tipo, comprovante_anexo_id=comp, conta_origem_id=conta, sentido="SAIDA", valor=tarifa["valor"],
                       data_movimento=tarifa["dia"], categoria_id=cat, obra_id=obra,
                       descricao=(f"Taxa da Beevale (1,5%) — SP {sp} (o OMIE registrou como juros na baixa)"
                                  if taxa_beevale else
                                  f"Juros/multa por atraso — SP {sp} (registrados na baixa do OMIE)"
                                  if pre == "JUR" else
                                  f"Tarifa paga junto com {sp} (diferença a mais na baixa do OMIE)")[:500])
    s.add(mov)
    s.flush()
    _gravar_vinculo(s, "MOVIMENTO", chave, mov.id, cfg["id"], chave)
    k = "juros_na_baixa" if pre == "JUR" and not taxa_beevale else "tarifas_na_baixa"
    r[k] = r.get(k, 0) + 1


def _ajustar_situacao(s: Session, titulo_id: int, quitado: bool, cancelado: bool) -> None:
    pago = s.execute(text("""SELECT COALESCE(sum(pg.valor_pago), 0) FROM pagamentos pg
                             JOIN parcelas p ON p.id = pg.parcela_id WHERE p.titulo_id = :i"""),
                     {"i": titulo_id}).scalar() or 0
    liquido = s.execute(text("SELECT valor_liquido FROM titulos WHERE id = :i"),
                        {"i": titulo_id}).scalar() or 0
    if cancelado:
        st, sp = "CANCELADO", "CANCELADA"
    elif quitado or (liquido and Decimal(pago) >= Decimal(liquido) - _CENT):
        st, sp = "PAGO", "PAGA"
    elif Decimal(pago) > 0:
        st, sp = "PAGO_PARCIAL", "ABERTA"
    else:
        st, sp = "APROVADO", "ABERTA"
    s.execute(text("UPDATE titulos SET status = CAST(:s AS status_titulo) WHERE id = :i"),
              {"s": st, "i": titulo_id})
    if st in ("CANCELADO", "PAGO"):
        s.execute(text("UPDATE parcelas SET status = CAST(:s AS status_parcela) WHERE titulo_id = :i"),
                  {"s": sp, "i": titulo_id})
    else:
        # pago em partes: cada parcela diz a sua situação
        s.execute(text("""UPDATE parcelas p SET status = CAST(CASE WHEN EXISTS (
                                SELECT 1 FROM pagamentos pg WHERE pg.parcela_id = p.id
                                   AND pg.estorna_pagamento_id IS NULL)
                              THEN 'PAGA' ELSE 'ABERTA' END AS status_parcela)
                         WHERE p.titulo_id = :i"""), {"i": titulo_id})


def _remover_sumidos(s: Session, cfg, tipo: str, vistos: set[str], r: dict[str, Any]) -> None:
    """Título que estava no ERP pela sincronia e não existe mais no OMIE (foi
    excluído lá): é CANCELADO aqui, com o motivo — não apagado, porque pode ter
    sido conciliado ou consultado."""
    candidatos = [l for l in s.execute(text("SELECT chave_omie, erp_id FROM sincronia_omie_vinculos "
                                            "WHERE tipo = :t AND conta_id = :c"),
                                       {"t": tipo, "c": cfg["id"]}).all() if l[0] not in vistos]
    # Saiu do alcance da sincronia (obra retirada da lista, "desde" mudado) mas
    # continua no OMIE: fica como está. Cancelar é só para o que o OMIE apagou.
    ainda_no_omie = {str(l[0]) for l in s.execute(text(
        "SELECT codigo_lancamento_omie FROM painel.titulos WHERE codigo_lancamento_omie = ANY(:c)"),
        {"c": [int(l[0]) for l in candidatos if str(l[0]).isdigit()] or [0]}).all()}
    for l in candidatos:
        if l[0] in ainda_no_omie:
            continue
        s.execute(text("UPDATE titulos SET status = 'CANCELADO' WHERE id = :i AND status <> 'CANCELADO'"),
                  {"i": l[1]})
        s.execute(text("UPDATE parcelas SET status = 'CANCELADA' WHERE titulo_id = :i"), {"i": l[1]})
        s.execute(text("DELETE FROM sincronia_omie_vinculos WHERE tipo = :t AND chave_omie = :c"),
                  {"t": tipo, "c": l[0]})
        registrar_evento(s, "titulo", l[1], "CANCELADO",
                         {"motivo": "o título não existe mais no OMIE (sincronia)"}, None)
        r["titulos_removidos"] += 1


# ---------------------------------------------------------------------------
# Transferências, tarifas e o resto do que entra e sai SEM título
# ---------------------------------------------------------------------------
def _tipo_do_movimento(s: Session, categoria_id: Optional[int], transferencia: bool,
                       natureza: str) -> str:
    from app.apps.erp.core.titulos.receber import TIPOS_MOVIMENTO
    if transferencia:
        return "TRANSFERENCIA"
    if categoria_id:
        cod = s.execute(text("SELECT codigo FROM categorias WHERE id = :i"),
                        {"i": categoria_id}).scalar() or ""
        for tipo, (_r, conta, origem, destino) in TIPOS_MOVIMENTO.items():
            if cod == conta and ((natureza == "P") == origem):
                return tipo
    return "TARIFA" if natureza == "P" else "RENDIMENTO"


def _movimentos_sem_titulo(s: Session, cfg, dp, solicitante: int, r: dict[str, Any]) -> None:
    from app.apps.erp.db.models.financeiro import Movimentacao
    linhas = s.execute(text("""
        SELECT m.*, c.transferencia, c.descricao AS categoria_omie, cli.razao_social
          FROM painel.movimentos_sem_titulo m
          LEFT JOIN painel.cat c ON c.codigo = m.ccodcateg
          LEFT JOIN painel.clientes cli ON cli.codigo = m.ncodcliente
         WHERE m.ncodcc = :cc"""), {"cc": cfg["codigo_omie_cc"]}).mappings().all()
    vistos: set[str] = set()
    for m in linhas:
        dia = _data(m["ddtpagamento"]) or _data(m["ddtregistro"])
        valor = abs(_dec(m["nvalpago"]) or _dec(m["nvalliquido"]) or _dec(m["nvalortitulo"]))
        if dia is None or valor <= 0:
            continue
        if cfg["desde"] and dia < cfg["desde"]:
            continue
        bruto = {}
        try:
            bruto = json.loads(m.get("bruto") or "{}").get("detalhes") or {}
        except Exception:
            bruto = {}
        cod = bruto.get("nCodMovCC") or bruto.get("nCodLanc")
        chave = f"MOV{cod}" if cod else f"MOV|{m['ncodcc']}|{dia}|{valor}|{m['ccodcateg']}|{m['cnatureza']}"
        vistos.add(chave)
        transf = str(m["transferencia"] or "").upper() == "S"
        cat_id = dp["CATEGORIA"].get(str(m["ccodcateg"] or ""))
        # ⚑ 22/12/2026 — o que o OMIE diz deste movimento, para a lista de
        # pendências mostrar e quem for completar saber do que se trata
        detalhe = " · ".join(x for x in (
            "entrada" if str(m["cnatureza"] or "").upper() == "R" else "saída",
            f"{m['ccodcateg'] or ''} {m['categoria_omie'] or ''}".strip(),
            str(m["razao_social"] or "").strip(),
            str(bruto.get("cObs") or bruto.get("cObservacao") or "").strip()[:200]) if x)
        if not cat_id and not transf:
            r["pendentes"].append({"sp": f"movimento sem título de {valor} em {dia:%d/%m/%Y}",
                                   "falta": f"categoria {m['ccodcateg'] or '(vazia)'}",
                                   "chave": chave, "detalhe": detalhe})
            continue
        natureza = str(m["cnatureza"] or "P").upper()
        tipo = _tipo_do_movimento(s, cat_id, transf, natureza)
        obra_id, falta_obra = _obra_do_movimento(s, cfg, dp, chave, tipo, m.get("bruto"))
        if falta_obra:
            r["pendentes"].append({"sp": f"movimento sem título de {valor} em {dia:%d/%m/%Y}",
                                   "falta": falta_obra, "chave": chave, "detalhe": detalhe})
            continue
        desejo = {"dia": str(dia), "valor": str(valor), "cat": cat_id, "nat": natureza,
                  "transf": transf, "obs": bruto.get("cObs") or bruto.get("cObservacao") or "",
                  "obra": obra_id}
        ass = _assinatura(desejo)
        v = _vinculo(s, "MOVIMENTO", chave)
        if v and v["assinatura"] == ass:
            continue
        descricao = (desejo["obs"] or f"{m['categoria_omie'] or tipo} (OMIE)")[:500]
        if v:
            mov = s.get(Movimentacao, v["erp_id"])
        else:
            mov = Movimentacao(criado_por=solicitante)
            s.add(mov)
        mov.tipo = tipo
        mov.conta_origem_id = cfg["conta_bancaria_id"] if natureza == "P" else None
        mov.conta_destino_id = cfg["conta_bancaria_id"] if natureza == "R" else None
        mov.sentido = "SAIDA" if natureza == "P" else "ENTRADA"
        mov.valor = valor
        mov.data_movimento = dia
        mov.descricao = descricao
        mov.categoria_id = cat_id
        mov.obra_id = obra_id
        mov.contraparte = (m["razao_social"] or ("outra conta (OMIE)" if transf else None))
        s.flush()
        _gravar_vinculo(s, "MOVIMENTO", chave, mov.id, cfg["id"], ass)
        r["movimentos_atualizados" if v else "movimentos_novos"] += 1
    for l in s.execute(text("SELECT chave_omie, erp_id FROM sincronia_omie_vinculos "
                            "WHERE tipo = 'MOVIMENTO' AND conta_id = :c"), {"c": cfg["id"]}).all():
        if l[0] in vistos or l[0].startswith(("TAR|", "JUR|")):   # tarifa/juros da baixa: é do título
            continue
        conc = s.execute(text("SELECT extrato_saida_id, extrato_entrada_id FROM movimentacoes "
                              "WHERE id = :i"), {"i": l[1]}).first()
        if conc and (conc[0] or conc[1]):
            r["avisos"].append(f"Movimento {l[0]} sumiu no OMIE, mas está conciliado no ERP — confira.")
            continue
        s.execute(text("DELETE FROM movimentacoes WHERE id = :i"), {"i": l[1]})
        s.execute(text("DELETE FROM sincronia_omie_vinculos WHERE tipo = 'MOVIMENTO' AND chave_omie = :c"),
                  {"c": l[0]})
        r["movimentos_removidos"] += 1


# ---------------------------------------------------------------------------
# Os anexos do Pipefy — uma vez por título, com teto por rodada
# ---------------------------------------------------------------------------
# ⚑ 18/12/2026 — o dono: *"a sincronização não está trazendo os anexos do
# Pipefy (…) precisa importar também o comprovante de pagamento"*. O que estava
# errado, e o que mudou:
#   · os campos de anexo eram procurados por uma LISTA FIXA de identificadores
#     escrita sem o pipe na frente; campo com outro nome ficava para trás em
#     silêncio. Agora vale o TIPO do campo (`pipefy_cards.anexos_do_card`);
#   · a SP achada sem nada era marcada "buscada" e nunca mais tentada;
#   · o comprovante não vinha: ele quase nunca está no card — está na coluna
#     "Comprovante" da base do Análise de SPs (o link que a baixa grava).
# A PRIMEIRA FONTE AGORA É A BASE DO ANÁLISE (`analisesps.sps`, no mesmo
# banco): o anexo e o comprovante de cada SP já estão lá, em link. Custo:
# UMA consulta ao banco para a rodada inteira, zero idas ao Pipefy. O card do
# Pipefy continua sendo lido (em lotes de 25) para o que só ele tem.
CHAVE_REVISAO_ANEXOS = "sincronia_anexos_revistos_em"


def _tem_base_do_analise(s: Session) -> bool:
    return s.execute(text(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = 'analisesps' "
        "AND table_name = 'sps'")).first() is not None


def _links_do_analise(s: Session, cards: list[str]) -> dict[str, dict[str, list[str]]]:
    """{card: {"anexos": [...], "comprovantes": [...]}} pela base do Análise."""
    if not cards or not _tem_base_do_analise(s):
        return {}
    from app.apps.analisesps.formatos import links_da_celula
    saida: dict[str, dict[str, list[str]]] = {}
    for sp_id, anexo, comp in s.execute(text(
            "SELECT id, coalesce(anexo_link, ''), coalesce(comprovante, '') "
            "FROM analisesps.sps WHERE id = ANY(:ids)"), {"ids": list(cards)}):
        saida[str(sp_id)] = {"anexos": links_da_celula(anexo),
                             "comprovantes": links_da_celula(comp)}
    return saida


def _revisar_buscas_antigas(s: Session) -> None:
    """UMA VEZ: a SP que a busca antiga marcou como "buscada" e ficou sem
    nenhum anexo volta para a fila — a busca nova acha o que a antiga perdia."""
    from app.apps.erp.db.models.cadastros import Parametro
    if s.get(Parametro, CHAVE_REVISAO_ANEXOS) is not None:
        return
    s.execute(text("""
        UPDATE sincronia_omie_vinculos v SET anexos_buscados_em = NULL
         WHERE v.tipo = 'TITULO' AND v.anexos_buscados_em IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM anexos a WHERE a.entidade_tipo = 'titulo'
                                                   AND a.entidade_id = v.erp_id)"""))
    s.add(Parametro(chave=CHAVE_REVISAO_ANEXOS, valor=date.today().isoformat()))
    s.flush()


def _ligar_comprovante(s: Session, titulo_id: int) -> bool:
    """O comprovante guardado no título vai para o pagamento que não tem
    (o mais recente primeiro): é ele que aparece em "Como foi pago" e no
    ícone de recibo da lista. Devolve se ligou algum."""
    comps = [l[0] for l in s.execute(text(
        "SELECT id FROM anexos WHERE entidade_tipo = 'titulo' AND entidade_id = :t "
        "AND categoria_anexo = 'COMPROVANTE' AND id NOT IN (SELECT comprovante_anexo_id "
        "FROM pagamentos WHERE comprovante_anexo_id IS NOT NULL) ORDER BY id"),
        {"t": titulo_id})]
    if not comps:
        return False
    pags = [l[0] for l in s.execute(text(
        "SELECT p.id FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id "
        "WHERE pa.titulo_id = :t AND p.estorna_pagamento_id IS NULL "
        "AND p.comprovante_anexo_id IS NULL ORDER BY p.data_pagamento, p.id"),
        {"t": titulo_id})]
    ligou = False
    for pag, comp in zip(pags, comps):
        s.execute(text("UPDATE pagamentos SET comprovante_anexo_id = :a WHERE id = :p"),
                  {"a": comp, "p": pag})
        ligou = True
    if ligou:
        # os juros que a sincronia trouxe do OMIE levam o MESMO comprovante da
        # baixa: é por ele que a conciliação soma baixa + juros
        s.execute(text("""UPDATE movimentacoes SET comprovante_anexo_id = (
                SELECT p.comprovante_anexo_id FROM pagamentos p JOIN parcelas pa ON pa.id = p.parcela_id
                 WHERE pa.titulo_id = :t AND p.comprovante_anexo_id IS NOT NULL
                 ORDER BY p.data_pagamento DESC, p.id DESC LIMIT 1)
             WHERE comprovante_anexo_id IS NULL AND tipo = 'JUROS_ATRASO'
               AND id IN (SELECT erp_id FROM sincronia_omie_vinculos v
                           WHERE v.tipo = 'MOVIMENTO' AND v.chave_omie LIKE 'JUR|%'
                             AND v.chave_omie LIKE ('JUR|' || (SELECT codigo_omie::text FROM titulos
                                                                WHERE id = :t) || '|%'))"""),
                  {"t": titulo_id})
    return ligou


def _anexos_do_pipefy(s: Session, cfg, usuario, r: dict[str, Any], andamento=None) -> None:
    andamento = andamento or _sem_andamento
    from app.apps.erp.core.importadores import pipefy_cards
    from app.apps.erp.core.titulos import pendencias_sincronia
    _revisar_buscas_antigas(s)
    s.commit()
    r.setdefault("comprovantes_trazidos", 0)
    pendentes = s.execute(text("""
        SELECT v.chave_omie, v.erp_id, t.ref_pipefy
          FROM sincronia_omie_vinculos v JOIN titulos t ON t.id = v.erp_id
         WHERE v.tipo = 'TITULO' AND v.conta_id = :c AND v.anexos_buscados_em IS NULL
           AND t.ref_pipefy IS NOT NULL
         ORDER BY v.criado_em LIMIT :n"""), {"c": cfg["id"], "n": ANEXOS_POR_RODADA}).all()
    r["anexos_faltam"] = max(0, (s.execute(text("""
        SELECT count(*) FROM sincronia_omie_vinculos v JOIN titulos t ON t.id = v.erp_id
         WHERE v.tipo = 'TITULO' AND v.conta_id = :c AND v.anexos_buscados_em IS NULL
           AND t.ref_pipefy IS NOT NULL"""), {"c": cfg["id"]}).scalar() or 0) - len(pendentes))
    if pendentes:
        por_card: dict[str, list[tuple[str, int]]] = {}
        for chave, titulo_id, card in pendentes:
            por_card.setdefault(pipefy_cards.somente_digitos(str(card)), []).append((chave, titulo_id))
        do_analise = _links_do_analise(s, list(por_card))
        # Os cards vêm do Pipefy em LOTES (25 por chamada), não um por um: 40
        # cards = 2 chamadas. Sem token, ou com o Pipefy fora, a base do
        # Análise ainda traz o que tem — e a SP NÃO é marcada como buscada,
        # para o card ser lido na rodada seguinte.
        achados: dict[str, dict] = {}
        pipefy_ok = True
        try:
            pipefy_cards._token()
            andamento(0, len(por_card), f"Anexos: lendo {len(por_card)} card(s) do Pipefy em lote")
            achados = {str(c.get("id")): c for c in pipefy_cards.buscar_cards(list(por_card))}
        except Exception as e:  # noqa: BLE001 — sem Pipefy, segue com a base do Análise
            pipefy_ok = False
            r["avisos"].append(f"Pipefy não lido nesta rodada ({e}) — os anexos vieram só da "
                               "base do Análise de SPs; o card será lido na próxima.")
        for k, (card, titulos) in enumerate(por_card.items(), start=1):
            andamento(k, len(por_card), f"Anexos: SP {k} de {len(por_card)}")
            try:
                r["anexos_cards"] += 1
                # ⚑ 22/12/2026 — o MESMO arquivo, com o link que o card
                # acabou de assinar. A base do Análise guarda o link do Pipefy
                # assinado no dia em que a SP passou por lá; semanas depois a
                # assinatura venceu (401) e o arquivo "não vinha" — embora o
                # card, lido agora, tivesse o link novo. O arquivo é o mesmo
                # (mesmo caminho, sem a assinatura): vale o link fresco.
                from app.apps.erp.core.titulos.complemento_pipefy import chave_do_arquivo
                do_card = pipefy_cards.anexos_do_card(achados.get(card) or {})
                fresco = {chave_do_arquivo(u): u for _, _, u in do_card}
                links = do_analise.get(card) or {}
                itens: list[tuple[str, str, str]] = []
                itens += [("anexo do Análise", "OUTRO", fresco.get(chave_do_arquivo(u), u))
                          for u in links.get("anexos", [])]
                itens += [("comprovante do Análise", "COMPROVANTE", fresco.get(chave_do_arquivo(u), u))
                          for u in links.get("comprovantes", [])]
                vistos = {chave_do_arquivo(u) for _, _, u in itens}
                itens += [x for x in do_card if chave_do_arquivo(x[2]) not in vistos]
                for chave, titulo_id in titulos:
                    with s.begin_nested():
                        trazidos = pipefy_cards.guardar_anexos(s, itens, titulo_id, usuario,
                                                               origem="Pipefy/Análise")
                        _ligar_comprovante(s, titulo_id)
                    r["anexos_arquivos"] += len([x for x in trazidos if not x.get("erro")])
                    r["anexos_falhas"] += len([x for x in trazidos if x.get("erro")])
                    r["comprovantes_trazidos"] += len([x for x in trazidos if not x.get("erro")
                                                       and x.get("categoria") == "COMPROVANTE"])
                    falhou = any(x.get("erro") for x in trazidos)
                    if pipefy_ok and not falhou:
                        s.execute(text("UPDATE sincronia_omie_vinculos SET anexos_buscados_em = now() "
                                       "WHERE tipo = 'TITULO' AND chave_omie = :c"), {"c": chave})
                    elif falhou:
                        aviso = (f"SP {card}: " + "; ".join(f"{x['arquivo']} — {x['erro']}"
                                                            for x in trazidos if x.get("erro"))[:300])
                        r["avisos"].append(aviso)
                        r.setdefault("_avisos_arquivo", []).append(aviso)
                    pendencias_sincronia.com_seguranca(
                        pendencias_sincronia.registrar_arquivos, s, titulo_id=titulo_id, sp=card,
                        itens=itens, trazidos=trazidos, conta_id=cfg["id"])
                s.commit()
            except Exception as e:  # noqa: BLE001 — um card não derruba os outros
                s.rollback()
                logger.warning("Sincronia OMIE: anexos da SP %s falharam (%s)", card, e)
                r["anexos_falhas"] += 1
    _comprovantes_que_chegaram_depois(s, cfg, usuario, r)


def _comprovantes_que_chegaram_depois(s: Session, cfg, usuario, r: dict[str, Any]) -> None:
    """A SP que foi PAGA depois da primeira busca: o comprovante aparece na
    base do Análise mais tarde. Toda rodada confere, pelo banco (sem Pipefy),
    os pagamentos desta conta que ainda não têm comprovante."""
    from app.apps.erp.core.importadores import pipefy_cards
    from app.apps.erp.core.titulos import pendencias_sincronia
    if not _tem_base_do_analise(s):
        return
    linhas = s.execute(text("""
        SELECT DISTINCT t.id, t.ref_pipefy
          FROM sincronia_omie_vinculos v
          JOIN titulos t ON t.id = v.erp_id
          JOIN parcelas pa ON pa.titulo_id = t.id
          JOIN pagamentos p ON p.parcela_id = pa.id
         WHERE v.tipo = 'TITULO' AND v.conta_id = :c AND v.anexos_buscados_em IS NOT NULL
           AND t.ref_pipefy IS NOT NULL
           AND p.comprovante_anexo_id IS NULL AND p.estorna_pagamento_id IS NULL
         LIMIT :n"""), {"c": cfg["id"], "n": ANEXOS_POR_RODADA * 5}).all()
    if not linhas:
        return
    links = _links_do_analise(s, [pipefy_cards.somente_digitos(str(c)) for _, c in linhas])
    feitos = 0
    for titulo_id, card in linhas:
        if feitos >= ANEXOS_POR_RODADA:
            break
        comps = (links.get(pipefy_cards.somente_digitos(str(card))) or {}).get("comprovantes") or []
        try:
            with s.begin_nested():
                if _ligar_comprovante(s, titulo_id) or not comps:
                    continue
                feitos += 1
                itens = [("comprovante do Análise", "COMPROVANTE", u) for u in comps]
                trazidos = pipefy_cards.guardar_anexos(s, itens, titulo_id, usuario,
                                                       origem="Pipefy/Análise")
                _ligar_comprovante(s, titulo_id)
            pendencias_sincronia.com_seguranca(
                pendencias_sincronia.registrar_arquivos, s, titulo_id=titulo_id, sp=card,
                itens=itens, trazidos=trazidos, conta_id=cfg["id"])
            r["comprovantes_trazidos"] += len([x for x in trazidos if not x.get("erro")])
            r["anexos_falhas"] += len([x for x in trazidos if x.get("erro")])
            s.commit()
        except Exception as e:  # noqa: BLE001
            s.rollback()
            logger.warning("Sincronia OMIE: comprovante da SP %s falhou (%s)", card, e)
    s.commit()


# ---------------------------------------------------------------------------
# A CONFERÊNCIA — os números dos dois lados, mês a mês
# ---------------------------------------------------------------------------
def conferencia(s: Session, conta_id: int) -> dict[str, Any]:
    """O que saiu e entrou NESTA conta, mês a mês, segundo o OMIE (a cópia) e
    segundo o ERP. É a tela que diz se a sincronia está fiel: as duas colunas
    têm de bater; onde não batem, há pendência ou aviso explicando."""
    cfg = _conta(s, conta_id)
    cc, conta = cfg["codigo_omie_cc"], cfg["conta_bancaria_id"]
    desde = cfg["desde"]
    meses: dict[str, dict[str, Decimal]] = {}

    def soma(mes: str, campo: str, valor: Decimal) -> None:
        meses.setdefault(mes, {k: Decimal("0.00") for k in
                               ("omie_entra", "omie_sai", "erp_entra", "erp_sai")})[campo] += valor

    # Títulos: só as linhas que são dinheiro de verdade (`_pernas_reais`) — o
    # OMIE repete o mesmo pagamento em duas linhas, e somar as duas dobrava a
    # coluna do OMIE nesta conferência (13/12/2026).
    titulos = {l["codigo_lancamento_omie"]: dict(l) for l in s.execute(text("""
        SELECT t.* FROM painel.titulos t WHERE t.codigo_lancamento_omie IN
               (SELECT ncodtitulo FROM painel.movimentos WHERE ncodcc = :cc)"""),
        {"cc": cc}).mappings().all()}
    for cod, movs in _movimentos(s, list(titulos)).items():
        for m in _pernas_reais(movs, _liquido_do_omie(titulos[cod])):
            if m.get("ncodcc") != cc:
                continue
            dia, valor = _data(m.get("ddtpagamento")), abs(_dec(m.get("nvalpago")))
            if dia is None or valor <= 0 or (desde and dia < desde):
                continue
            soma(f"{dia:%Y-%m}", "omie_entra" if str(m.get("cnatureza")).upper() == "R"
                 else "omie_sai", valor)
    for m in s.execute(text("""
            SELECT ddtpagamento, nvalpago, cnatureza FROM painel.movimentos_sem_titulo
             WHERE ncodcc = :cc"""), {"cc": cc}).all():
        dia, valor = _data(m[0]), abs(_dec(m[1]))
        if dia is None or valor <= 0 or (desde and dia < desde):
            continue
        soma(f"{dia:%Y-%m}", "omie_entra" if str(m[2]).upper() == "R" else "omie_sai", valor)
    for m in s.execute(text("""
            SELECT pg.data_pagamento, pg.valor_pago, t.especie FROM pagamentos pg
              JOIN parcelas p ON p.id = pg.parcela_id JOIN titulos t ON t.id = p.titulo_id
             WHERE pg.conta_bancaria_id = :c"""), {"c": conta}).all():
        if desde and m[0] < desde:
            continue
        soma(f"{m[0]:%Y-%m}", "erp_entra" if str(m[2]) == "RECEBER" else "erp_sai", _dec(m[1]))
    for m in s.execute(text("""
            SELECT data_movimento, valor, conta_origem_id, conta_destino_id FROM movimentacoes
             WHERE conta_origem_id = :c OR conta_destino_id = :c"""), {"c": conta}).all():
        if desde and m[0] < desde:
            continue
        soma(f"{m[0]:%Y-%m}", "erp_sai" if m[2] == conta else "erp_entra", _dec(m[1]))
    linhas, saldo_omie, saldo_erp = [], cfg["saldo_inicial"] or Decimal("0"), \
        cfg["saldo_inicial"] or Decimal("0")
    for mes in sorted(meses):
        x = meses[mes]
        saldo_omie += x["omie_entra"] - x["omie_sai"]
        saldo_erp += x["erp_entra"] - x["erp_sai"]
        linhas.append({"mes": mes, **{k: float(v) for k, v in x.items()},
                       "diferenca": float((x["erp_entra"] - x["erp_sai"])
                                          - (x["omie_entra"] - x["omie_sai"])),
                       "saldo_omie": float(saldo_omie), "saldo_erp": float(saldo_erp)})
    return {"linhas": linhas, "saldo_inicial": float(cfg["saldo_inicial"] or 0),
            "tem_saldo_inicial": cfg["saldo_inicial"] is not None,
            "copia_do_omie_em": copia_atualizada_em(s)}


# ---------------------------------------------------------------------------
# ⚑ O DIAGNÓSTICO DA CONTA (13/12/2026). O dono, depois do primeiro ensaio da
# Sicredi LC (1.315 títulos, 160 avisos): *"Isso é um problemão do ponto de
# vista financeiro (…) são contas que foram pagas e o parceiro dessa obra não
# participou, que foi conta que saiu de outro canto. (…) Não posso
# simplesmente sincronizar isso aí e ficar à parte. (…) Ele tem que estar
# detalhado para a gente entender o que é que está acontecendo e sanar a pane."*
#
# Só LÊ a cópia do OMIE: não grava nada, não chama ninguém lá fora. Responde,
# para a conta: o que ela previu e OUTRA conta pagou (e se essa outra conta já
# existe no ERP); o que ela pagou e estava previsto em outra; pagamento que
# passa do valor do título; título sem obra; e o resumo por obra.
# ---------------------------------------------------------------------------
def diagnostico(s: Session, conta_id: int) -> dict[str, Any]:
    cfg = _conta(s, conta_id)
    cc = cfg["codigo_omie_cc"]
    titulos = _escopo(s, cfg)
    codigos = [x["codigo_lancamento_omie"] for x in titulos]
    movs, rateios = _movimentos(s, codigos), _rateio(s, codigos)
    nomes_omie = {l[0]: l[1] for l in s.execute(text(
        "SELECT codigo, descricao FROM painel.contas_correntes")).all()}
    no_erp = {l[0]: l[1] for l in s.execute(text(
        "SELECT codigo_omie, descricao FROM contas_bancarias WHERE codigo_omie IS NOT NULL")).all()}
    no_erp[cc] = no_erp.get(cc) or s.execute(text(
        "SELECT descricao FROM contas_bancarias WHERE id = :i"), {"i": cfg["conta_bancaria_id"]}).scalar()
    credores = {l[0]: l[1] for l in s.execute(text(
        "SELECT codigo, razao_social FROM painel.clientes WHERE codigo = ANY(:c)"),
        {"c": list({x.get("codigo_cliente_fornecedor") for x in titulos if x.get(
            "codigo_cliente_fornecedor")}) or [0]}).all()}

    def nome_conta(c) -> str:
        return nomes_omie.get(c) or (f"conta {c} do OMIE" if c else "(sem conta)")

    def obras_do(cod) -> list[tuple[str, Decimal, Optional[str]]]:
        linhas = rateios.get(cod) or []
        total = sum((_dec(r.get("nperdep")) for r in linhas), Decimal("0")) or Decimal("100")
        return [((r.get("cdesdep") or r.get("ccoddep") or "(sem nome)").strip(),
                 _dec(r.get("nperdep")) / total, str(r.get("ccoddep") or ""))
                for r in linhas] or [("(sem departamento)", Decimal("1"), None)]

    # As obras DESTA conta (13/12/2026, dono, sobre a Sicredi LC: "as obras que
    # digo, realmente são as 5 (…) As demais é errado (…) Se foi pago alguma
    # coisa nessa conta, foi pago errado. Isso aí a gente precisa de destaque
    # para depois ver como é que faz essa compensação.") — é a lista "Obras
    # desta conta" (as que entram inteiras). Lista vazia: nada se destaca.
    da_conta = {str(o["codigo_dep"]) for o in obras_inteiras(s, conta_id)}
    fora_da_conta: dict[str, dict[str, Any]] = {}

    outras: dict[Any, dict[str, Any]] = {}
    acima, sem_obra = [], []
    por_obra: dict[str, dict[str, Decimal]] = {}
    tot = {"titulos": 0, "pagar": Decimal("0"), "receber": Decimal("0"),
           "pago_aqui": Decimal("0"), "pago_fora": Decimal("0"), "em_aberto": Decimal("0")}

    for x in titulos:
        cod = x["codigo_lancamento_omie"]
        if "CANCEL" in str(x.get("status_titulo") or "").upper():
            continue
        nat = "receber" if x.get("natureza") == "R" else "pagar"
        sp = str(x.get("numero_documento") or "").strip() or f"OMIE-{cod}"
        liquido = _liquido_do_omie(x)
        pernas = _pernas_reais(movs.get(cod, []), liquido)
        obras = obras_do(cod)
        rotulo_obra = obras[0][0] if len(obras) == 1 else f"{obras[0][0]} e mais {len(obras) - 1}"
        credor = credores.get(x.get("codigo_cliente_fornecedor")) or ""
        base = {"sp": sp, "natureza": nat, "credor": credor, "obra": rotulo_obra,
                "valor": float(liquido)}
        tot["titulos"] += 1
        tot[nat] += liquido
        aqui = sum((_dec(m["nvalpago"]) for m in pernas if m.get("ncodcc") == cc), Decimal("0"))
        fora = sum((_dec(m["nvalpago"]) for m in pernas if m.get("ncodcc") != cc), Decimal("0"))
        aberto = max(liquido - aqui - fora, Decimal("0")) if not _quitado(x, movs.get(cod, [])) \
            else Decimal("0")
        tot["pago_aqui"] += aqui
        tot["pago_fora"] += fora
        tot["em_aberto"] += aberto
        for nome, fr, cod_dep in obras:
            if da_conta and cod_dep and cod_dep not in da_conta and aqui > 0:
                g = fora_da_conta.setdefault(nome, {"obra": nome, "total": Decimal("0"), "itens": []})
                g["total"] += aqui * fr
                g["itens"].append({**base, "pago": float((aqui * fr).quantize(_CENT)),
                                   "dia": max((_data(m["ddtpagamento"]).isoformat() for m in pernas
                                               if m.get("ncodcc") == cc and _data(m["ddtpagamento"])),
                                              default=None)})
            o = por_obra.setdefault(nome, {"titulos": Decimal("0"), "valor": Decimal("0"),
                                           "pago_aqui": Decimal("0"), "pago_fora": Decimal("0"),
                                           "em_aberto": Decimal("0")})
            o["titulos"] += fr
            o["valor"] += liquido * fr
            o["pago_aqui"] += aqui * fr
            o["pago_fora"] += fora * fr
            o["em_aberto"] += aberto * fr
        for m in pernas:
            c = m.get("ncodcc")
            if c == cc:
                continue
            g = outras.setdefault(c, {"conta_omie": c, "nome": nome_conta(c),
                                      "no_erp": no_erp.get(c), "total": Decimal("0"),
                                      "titulos": set(), "itens": []})
            g["total"] += _dec(m["nvalpago"])
            g["titulos"].add(cod)
            dia = _data(m.get("ddtpagamento"))
            g["itens"].append({**base, "pago": float(_dec(m["nvalpago"])),
                               "dia": dia.isoformat() if dia else None})
        if aqui + fora > liquido + Decimal("0.10"):
            acima.append({**base, "pago": float(aqui + fora),
                          "vira_tarifa": nat == "pagar" and aqui + fora - liquido <= LIMITE_TARIFA,
                          "linhas": [
                {"dia": (_data(m.get("ddtpagamento")) or date.min).isoformat(),
                 "valor": float(_dec(m.get("nvalpago"))), "conta": nome_conta(m.get("ncodcc")),
                 "liquidado": m.get("cliquidado") or ""} for m in movs.get(cod, [])
                if _data(m.get("ddtpagamento"))]})
        if not rateios.get(cod):
            sem_obra.append({**base, "pago": float(aqui + fora)})

    def fechar(g):
        g = dict(g)
        g["total"] = float(g["total"])
        if "titulos" in g:
            g["titulos"] = len(g["titulos"])
        g["itens"].sort(key=lambda i: (i.get("obra") or "", i.get("dia") or ""))
        obras = {}
        for i in g["itens"]:
            o = obras.setdefault(i["obra"], {"obra": i["obra"], "qtd": 0, "total": 0.0})
            o["qtd"] += 1
            o["total"] += i["pago"]
        g["por_obra"] = sorted(obras.values(), key=lambda o: -o["total"])
        return g

    return {
        "conta": {"omie": cc, "nome": nome_conta(cc), "erp": no_erp.get(cc),
                  "desde": cfg["desde"].isoformat() if cfg["desde"] else None},
        "totais": {k: (float(v) if isinstance(v, Decimal) else v) for k, v in tot.items()},
        "pagos_por_outra_conta": sorted((fechar(g) for g in outras.values()), key=lambda g: -g["total"]),
        "pagamento_acima_do_titulo": acima,
        "fora_das_obras_da_conta": sorted(
            ({**g, "total": float(g["total"]), "itens": sorted(g["itens"], key=lambda i: i["sp"])}
             for g in fora_da_conta.values()), key=lambda g: -g["total"]),
        "obras_da_conta": sorted(da_conta),
        "sem_obra": sem_obra,
        "por_obra": sorted(({"obra": k, "fora_da_conta": k in fora_da_conta,
                             **{c: float(v) for c, v in o.items()}}
                            for k, o in por_obra.items()), key=lambda o: -o["valor"]),
        "obras_inteiras": [{**o, "desde": o["desde"].isoformat() if o["desde"] else None}
                           for o in obras_inteiras(s, conta_id)],
        "copia_do_omie_em": copia_atualizada_em(s),
    }


def rodadas(s: Session, conta_id: int, limite: int = 15) -> list[dict[str, Any]]:
    agora = datetime.now(timezone.utc)

    def situacao(l) -> str:
        if l["erro"]:
            return "DEU_ERRO"
        if l["fim"]:
            return "TERMINOU"
        # sem fim e sem erro: está rodando, ou o serviço reiniciou no meio
        return "RODANDO" if (agora - l["inicio"]).total_seconds() < 3600 else "INTERROMPIDA"

    return [{"id": l["id"], "inicio": str(l["inicio"]), "fim": str(l["fim"]) if l["fim"] else None,
             "segundos": int((l["fim"] - l["inicio"]).total_seconds()) if l["fim"] else None,
             "situacao": situacao(l),
             "ensaio": l["ensaio"], "disparo": l["disparo"], "resumo": l["resumo"],
             "erro": l["erro"]}
            for l in s.execute(text("""SELECT * FROM sincronia_omie_rodadas WHERE conta_id = :c
                                       ORDER BY id DESC LIMIT :n"""),
                               {"c": conta_id, "n": limite}).mappings().all()]


def _sigla(texto: str) -> str:
    """A sigla de uma obra para comparar com o departamento do OMIE: sem
    maiúsculas, sem acento e sem o que vem depois de " · " (o nome comprido)."""
    from app.apps.erp.core.cadastros.depara import normalizar
    return normalizar((texto or "").split(" · ")[0])


def _sugestao_de_obra(obras: list[tuple[int, str]], descricao: str) -> Optional[int]:
    alvo = _sigla(descricao)
    if not alvo:
        return None
    achadas = [i for i, cod in obras if _sigla(cod) == alvo]
    return achadas[0] if len(achadas) == 1 else None      # duas iguais = não chuta


def pendencias_de_traducao(s: Session, conta_id: int) -> dict[str, list[dict[str, Any]]]:
    """As categorias e os departamentos do OMIE que esta conta usa — com a
    tradução gravada (erp_id) ou, na falta dela, a SUGESTÃO do ERP.

    Sugestão é só sugestão (13/12/2026, decisão do dono): aparece na tela
    marcada, e NÃO vale para gravar título até ser confirmada — a regra "nada
    pela metade" continua. Ela vem do de-para que o ERP já tem (mapa padrão,
    código do OMIE, apelidos, nome parecido) e, para obra, da sigla igual ao
    departamento do OMIE."""
    from app.apps.erp.core.cadastros import depara
    cfg = _conta(s, conta_id)
    dp = _depara(s)
    cc = cfg["codigo_omie_cc"]
    # O alcance é o da rodada: a conta E as obras que entram inteiras.
    escopo = _escopo(s, cfg)
    codigos = [x["codigo_lancamento_omie"] for x in escopo] or [0]
    cats = s.execute(text("""
        SELECT x.codigo, c.descricao, count(*) AS quantos FROM (
            SELECT codigo_categoria AS codigo FROM painel.titulos
             WHERE codigo_lancamento_omie = ANY(:cod)
            UNION ALL
            SELECT ccodcateg FROM painel.movimentos_sem_titulo WHERE ncodcc = :cc
        ) x LEFT JOIN painel.cat c ON c.codigo = x.codigo
        WHERE x.codigo IS NOT NULL AND COALESCE(c.transferencia, '') <> 'S'
        GROUP BY x.codigo, c.descricao ORDER BY count(*) DESC"""),
        {"cc": cc, "cod": codigos}).mappings().all()
    deps = s.execute(text("""
        SELECT r.ccoddep AS codigo, max(r.cdesdep) AS descricao, count(*) AS quantos
          FROM painel.rateio r
         WHERE r.codigo_lancamento_omie = ANY(:cod) AND r.ccoddep IS NOT NULL
         GROUP BY r.ccoddep ORDER BY count(*) DESC"""), {"cod": codigos}).mappings().all()
    # As contas do OMIE de onde saiu (ou entrou) dinheiro destes títulos e que
    # não estão ligadas a nenhuma conta do ERP: os títulos delas não entram.
    ligadas = _contas_ligadas(s)
    movs = _movimentos(s, codigos)
    soltas: dict[int, int] = {}
    for x in escopo:
        for m in _pernas_reais(movs.get(x["codigo_lancamento_omie"], []), _liquido_do_omie(x)):
            c = m.get("ncodcc")
            if c and c != cc and int(c) not in ligadas and _dec(m.get("nvalpago")) > 0 \
                    and _data(m.get("ddtpagamento")):
                soltas[c] = soltas.get(c, 0) + 1
    nomes_cc = {l[0]: l[1] for l in s.execute(text(
        "SELECT codigo, descricao FROM painel.contas_correntes WHERE codigo = ANY(:c)"),
        {"c": list(soltas) or [0]}).all()}
    obras = [(l[0], l[1]) for l in s.execute(text("SELECT id, codigo FROM obras")).all()]

    def categoria(x) -> dict[str, Any]:
        linha = {**dict(x), "erp_id": dp["CATEGORIA"].get(str(x["codigo"])),
                 "revisar": str(x["codigo"]) in dp["REVISAR"],
                 "sugerido_id": None, "sugerido_como": None, "sem_conta": None}
        if not linha["erp_id"]:
            sug = depara.sugerir(s, x["descricao"] or "", str(x["codigo"]))
            linha.update(sugerido_id=sug["categoria_id"], sugerido_como=sug["como"],
                         sem_conta=sug["sem_conta"])
        return linha

    def departamento(x) -> dict[str, Any]:
        linha = {**dict(x), "erp_id": dp["DEPARTAMENTO"].get(str(x["codigo"])),
                 "sugerido_id": None, "sugerido_como": None, "sem_conta": None}
        if not linha["erp_id"]:
            linha["sugerido_id"] = _sugestao_de_obra(obras, x["descricao"] or "")
            linha["sugerido_como"] = "sigla da obra" if linha["sugerido_id"] else None
        return linha

    return {"categorias": [categoria(x) for x in cats],
            "departamentos": [departamento(x) for x in deps],
            "contas": [{"codigo": c, "descricao": nomes_cc.get(c) or str(c), "quantos": n,
                        "erp_id": None, "sugerido_id": None, "sugerido_como": None,
                        "sem_conta": None}
                       for c, n in sorted(soltas.items(), key=lambda x: -x[1])]}


def confirmar_sugestoes(s: Session, conta_id: int, usuario) -> dict[str, Any]:
    """Grava como tradução TODAS as sugestões que estão na tela desta conta.
    Registra na auditoria o que foi confirmado — uma linha por tradução."""
    p = pendencias_de_traducao(s, conta_id)
    feitas = []
    for tipo, lista in (("CATEGORIA", p["categorias"]), ("DEPARTAMENTO", p["departamentos"])):
        for x in lista:
            if x["erp_id"] or not x["sugerido_id"]:
                continue
            definir_depara(s, tipo, str(x["codigo"]), int(x["sugerido_id"]), usuario,
                           veio_de_sugestao=True)
            feitas.append({"tipo": tipo, "codigo_omie": str(x["codigo"]),
                           "descricao_omie": x.get("descricao"), "erp_id": int(x["sugerido_id"]),
                           "como": x["sugerido_como"]})
    if feitas:
        registrar_evento(s, "sincronia_omie", conta_id, "SUGESTOES_CONFIRMADAS",
                         {"quantas": len(feitas), "traducoes": feitas},
                         getattr(usuario, "id", None))
    return {"confirmadas": len(feitas), "traducoes": feitas}


def a_revisar(s: Session, conta_id: int, categoria_omie: str = "") -> list[dict[str, Any]]:
    """A fila "revisar categoria": títulos que entraram na conta PADRÃO de uma
    categoria do OMIE que vira mais de uma conta no ERP, e ninguém revisou."""
    filtro = "AND v.categoria_omie LIKE :f" if categoria_omie else ""
    linhas = s.execute(text(f"""
        SELECT t.id, t.numero_sp, t.descricao, t.valor_bruto, t.competencia,
               c.codigo AS conta_codigo, c.descricao AS conta_descricao,
               f.razao_social AS credor, v.categoria_omie
          FROM sincronia_omie_vinculos v
          JOIN titulos t ON t.id = v.erp_id
          JOIN categorias c ON c.id = t.categoria_id
          LEFT JOIN fornecedores f ON f.id = t.fornecedor_id
         WHERE v.tipo = 'TITULO' AND v.conta_id = :c AND v.revisar_categoria
           AND v.categoria_revisada_id IS NULL {filtro}
         ORDER BY v.categoria_omie, t.competencia DESC, t.numero_sp"""),
        {"c": conta_id, "f": f"{categoria_omie}%"}).mappings().all()
    return [{**dict(l), "valor_bruto": float(l["valor_bruto"] or 0),
             "competencia": l["competencia"].isoformat() if l["competencia"] else None}
            for l in linhas]


def revisar_categoria(s: Session, titulo_id: int, categoria_id: int, usuario) -> dict[str, Any]:
    """A conta certa de um título da fila. Vale daqui em diante: a próxima
    rodada usa esta conta, não a padrão (manter a padrão também é revisar)."""
    v = s.execute(text("""SELECT v.chave_omie, t.categoria_id FROM sincronia_omie_vinculos v
                            JOIN titulos t ON t.id = v.erp_id
                           WHERE v.tipo = 'TITULO' AND v.erp_id = :t"""),
                  {"t": int(titulo_id)}).first()
    if v is None:
        raise ErroValidacao("Este título não veio da Sincronia OMIE.")
    nova = s.execute(text("SELECT codigo, descricao FROM categorias WHERE id = :i AND ativo"),
                     {"i": int(categoria_id)}).first()
    if nova is None:
        raise ErroValidacao("Escolha uma conta ativa do plano.")
    antiga = v[1]
    s.execute(text("""UPDATE sincronia_omie_vinculos
                         SET categoria_revisada_id = :c, revisada_por = :u, revisada_em = now()
                       WHERE tipo = 'TITULO' AND erp_id = :t"""),
              {"c": int(categoria_id), "u": getattr(usuario, "id", None), "t": int(titulo_id)})
    s.execute(text("UPDATE titulos SET categoria_id = :c WHERE id = :t"),
              {"c": int(categoria_id), "t": int(titulo_id)})
    s.execute(text("UPDATE rateios SET categoria_id = :c WHERE titulo_id = :t AND categoria_id = :a"),
              {"c": int(categoria_id), "t": int(titulo_id), "a": antiga})
    registrar_evento(s, "titulo", int(titulo_id), "CATEGORIA_REVISADA",
                     {"de_id": antiga, "para": f"{nova[0]} · {nova[1]}",
                      "motivo": "categoria do OMIE que vira mais de uma conta no ERP"},
                     getattr(usuario, "id", None))
    return {"ok": True, "conta": f"{nova[0]} · {nova[1]}"}


def encerrar(s: Session, conta_id: int, usuario) -> dict[str, Any]:
    """O CORTE: desliga a sincronia e os títulos espelhados passam a ser do ERP
    (voltam para a agenda de pagamentos, aceitam baixa). Daqui em diante, esta
    conta é operada no ERP."""
    cfg = _conta(s, conta_id)
    n = s.execute(text("""UPDATE titulos SET origem = :novo WHERE origem = :velho
                          AND id IN (SELECT erp_id FROM sincronia_omie_vinculos
                                      WHERE tipo = 'TITULO' AND conta_id = :c)"""),
                  {"novo": ORIGEM_APOS_O_CORTE, "velho": ORIGEM, "c": conta_id}).rowcount
    s.execute(text("UPDATE sincronia_omie_contas SET ativa = FALSE WHERE id = :i"), {"i": conta_id})
    registrar_evento(s, "conta_bancaria", cfg["conta_bancaria_id"], "SINCRONIA_OMIE_ENCERRADA",
                     {"titulos_que_passam_ao_erp": n}, getattr(usuario, "id", None))
    return {"titulos": n}


# ---------------------------------------------------------------------------
# A RODADA DE TODO DIA — depois de o Painel atualizar a cópia do OMIE (de
# madrugada) e antes das batidas do ponto das 7h (regra do dono: rotina pesada
# se abstém das batidas). O relógio só ENFILEIRA; quem roda é a fila de
# trabalhos em segundo plano, fora de qualquer requisição.
# ---------------------------------------------------------------------------
HORA_DA_RODADA = (6, 40)
# ⚑ SEM RODADA "ATRASADA" (13/12/2026). Antes, o relógio disparava a qualquer
# hora depois das 6h40 se o dia ainda não tivesse rodada — e, como ele começa
# do zero a cada publicação, uma publicação às 14h28 disparou uma rodada DE
# VERDADE às 14h28, sem ninguém pedir. O dono: "se o relógio dispara a rodada
# perdida ao subir o serviço, quero ser avisado antes." Agora a automática só
# sai na janela das 6h40 às 7h (antes das batidas do ponto); perdeu a janela,
# fica para o dia seguinte — ou alguém roda pela tela.
FIM_DA_JANELA = (7, 0)
_ja_enfileirou = {"dia": None}


def tique_do_relogio() -> None:
    from app.apps.erp.core.agente_dp import agora_local
    from app.apps.erp.core.comum import tarefas
    from app.apps.erp.db.database import get_session
    agora = agora_local()
    if (agora.hour, agora.minute) < HORA_DA_RODADA or _ja_enfileirou["dia"] == agora.date():
        return
    if (agora.hour, agora.minute) >= FIM_DA_JANELA:
        return          # passou da janela: nada de rodada atrasada
    _ja_enfileirou["dia"] = agora.date()
    with get_session() as s:
        if not disponivel(s)["migracao"]:
            return
        ativas = s.execute(text("SELECT count(*) FROM sincronia_omie_contas WHERE ativa")).scalar()
        ja = s.execute(text("SELECT 1 FROM sincronia_omie_rodadas WHERE disparo = 'RELOGIO' "
                            "AND inicio >= date_trunc('day', now())")).first()
        if ativas and not ja:
            tarefas.enfileirar_unico(s, "sincronia_omie", {},
                                     rotulo="Sincronia OMIE → ERP (conta piloto)")
            s.commit()


def tarefa(s: Session, parametros: dict[str, Any], andamento) -> dict[str, Any]:
    """Executor da fila. Com `conta_id` (o botão da tela), uma conta — e pode ser
    ensaio; sem (o relógio das 6h40), todas as contas ligadas."""
    from app.apps.erp.db.models.cadastros import Usuario
    usuario = s.get(Usuario, int(parametros["usuario_id"])) if parametros.get("usuario_id") else None
    if parametros.get("conta_id"):
        try:
            r = sincronizar(s, int(parametros["conta_id"]), usuario,
                            ensaio=bool(parametros.get("ensaio")), disparo="TELA",
                            andamento=andamento)
        except Exception:
            # guarda a rodada com o erro no histórico antes de a fila desfazer
            s.commit()
            raise
        s.commit()
        saida = {k: v for k, v in r.items()}
        if not parametros.get("ensaio"):
            saida["pipefy"] = _completar_pelo_pipefy(s, usuario, andamento)
            saida["conciliacao"] = _conciliar_depois(s, usuario, andamento)
        return saida
    saida = {}
    for (conta_id,) in s.execute(text("SELECT id FROM sincronia_omie_contas WHERE ativa "
                                      "ORDER BY id")).all():
        try:
            r = sincronizar(s, conta_id, None, disparo="RELOGIO", andamento=andamento)
            s.commit()
            saida[str(conta_id)] = {k: v for k, v in r.items() if k not in ("pendentes", "avisos")}
        except Exception as e:  # noqa: BLE001 — uma conta não derruba a outra
            s.rollback()
            logger.exception("Sincronia OMIE: a rodada da conta %s falhou", conta_id)
            saida[str(conta_id)] = {"erro": str(e)[:300]}
    saida["pipefy"] = _completar_pelo_pipefy(s, None, andamento)
    saida["conciliacao"] = _conciliar_depois(s, None, andamento)
    return saida


def _conciliar_depois(s: Session, usuario, andamento) -> dict[str, Any]:
    """Concilia as contas ligadas ao OMIE depois da rodada.

    ⚑ 21/12/2026 — o dono: "não consigo entender essa situação" — linha do
    banco de 400,00 em 15/09, a SP do mesmo credor (mesmo CPF) baixada no
    mesmo dia e na mesma conta, e as duas soltas. A conciliação só rodava ao
    importar o extrato ou no botão; a baixa que a sincronia trouxe DEPOIS do
    extrato ficava esperando alguém. Agora a rodada termina conciliando — e
    depois do Pipefy, para os juros que ele lançou já entrarem na soma. Só
    banco de dados: nenhuma ida à internet."""
    from app.apps.erp.core.pagamentos.conciliacao import conciliar_automatico
    feito: dict[str, Any] = {"conciliados": 0, "com_juros": 0, "duvidas": 0}
    contas = [l[0] for l in s.execute(text(
        "SELECT DISTINCT conta_bancaria_id FROM sincronia_omie_contas WHERE ativa "
        "UNION SELECT id FROM contas_bancarias WHERE codigo_omie IS NOT NULL")).all() if l[0]]
    for conta in contas:
        andamento(1, 1, "Conciliando com o extrato")
        try:
            with s.begin_nested():
                rel = conciliar_automatico(s, conta_bancaria_id=conta, usuario=usuario)
            s.commit()
            feito["conciliados"] += rel.get("conciliados", 0) + rel.get("agrupados", 0)
            feito["com_juros"] += rel.get("com_juros", 0)
            feito["duvidas"] += len(rel.get("ambiguos") or [])
        except Exception as e:  # noqa: BLE001 — uma conta não derruba a outra
            s.rollback()
            logger.warning("Sincronia OMIE: conciliação da conta %s falhou (%s)", conta, e)
    return feito


def _completar_pelo_pipefy(s: Session, usuario, andamento) -> dict[str, Any]:
    """Depois do OMIE, o Pipefy completa o que o OMIE não tem (descrição, nota,
    anexos que faltaram, comprovante, juros) — `complemento_pipefy`. Sem token
    ou com o Pipefy fora, a rodada do OMIE não é afetada: vira aviso."""
    from app.apps.erp.core.titulos import complemento_pipefy
    try:
        r = complemento_pipefy.completar(s, usuario, andamento=andamento)
        s.commit()
        # os avisos que não são de arquivo (esses o complemento já anotou)
        from app.apps.erp.core.titulos import pendencias_sincronia
        pendencias_sincronia.com_seguranca(
            pendencias_sincronia.registrar_avisos_soltos, s,
            [a for a in r["avisos"] if a not in set(r.get("_avisos_arquivo") or [])])
        s.commit()
        r.pop("_avisos_arquivo", None)
        return {**r, "avisos": r["avisos"][:50]}
    except Exception as e:  # noqa: BLE001
        s.rollback()
        logger.warning("Sincronia OMIE: o complemento pelo Pipefy falhou (%s)", e)
        return {"erro": str(e)[:300]}


# ---------------------------------------------------------------------------
# ⚑ A GESTÃO DA RODADA (12/12/2026). O dono: *"existe alguma gestão em cima
# dela? Porque se for só um botão, você aperta e não sabe o que é que está
# acontecendo, não sabe quando é que vai terminar, não sabe o que é que já
# foi, o que é que não foi (…) tem que entender se está indo, se não está
# indo, se travou, se deu certo."*
#
# A rodada vai para a FILA DE TRABALHOS do ERP, que já dá: situação, "passo X
# de Y", mensagem, sinal de vida a cada poucos segundos, resultado e erro. A
# tela pergunta o estado a cada dois segundos.
# ---------------------------------------------------------------------------
TRAVADA_SEM_SINAL_SEGUNDOS = 120
COPIA_VELHA_HORAS = 30


def pedir_rodada(s: Session, conta_id: int, usuario, *, ensaio: bool) -> dict[str, Any]:
    """Põe a rodada na fila. Uma de cada vez: se já há uma na fila ou rodando
    (inclusive a automática), devolve ESSA, em vez de criar outra."""
    from app.apps.erp.core.comum import tarefas
    _conta(s, conta_id)
    atual = trabalho_atual(s)
    if atual and not atual["terminou"]:
        return {"tarefa_id": atual["id"], "ja_havia": True}
    t = tarefas.enfileirar(s, "sincronia_omie",
                           {"conta_id": conta_id, "ensaio": ensaio,
                            "usuario_id": getattr(usuario, "id", None)},
                           rotulo=("Ensaio da sincronia OMIE" if ensaio
                                   else "Sincronia OMIE → ERP"), usuario=usuario)
    return {"tarefa_id": t.id, "ja_havia": False}


def trabalho_atual(s: Session) -> Optional[dict[str, Any]]:
    """A rodada mais recente da fila (andando ou a última que terminou), com o
    diagnóstico: está indo, parou de dar sinal, terminou bem ou mal."""
    from app.apps.erp.core.comum import tarefas
    from app.apps.erp.db.models.financeiro import Tarefa
    t = s.execute(text("SELECT id FROM tarefas WHERE tipo = 'sincronia_omie' "
                       "ORDER BY id DESC LIMIT 1")).first()
    if t is None:
        return None
    obj = s.get(Tarefa, t[0])
    d = tarefas.ler(s, t[0])
    agora = datetime.now(timezone.utc)
    sinal = obj.batida_em or obj.iniciado_em
    d["sem_sinal_segundos"] = int((agora - sinal).total_seconds()) if sinal else None
    d["parece_travada"] = bool(d["situacao"] == "EXECUTANDO" and d["sem_sinal_segundos"] is not None
                              and d["sem_sinal_segundos"] > TRAVADA_SEM_SINAL_SEGUNDOS)
    d["ensaio"] = bool((obj.parametros or {}).get("ensaio"))
    d["automatica"] = not (obj.parametros or {}).get("conta_id")
    return d


def situacao_da_copia(s: Session) -> dict[str, Any]:
    """A cópia do OMIE (do Painel) está em dia? Se ela parou, a sincronia roda
    "certinho" sobre dado velho — e isso também é travar."""
    em = copia_atualizada_em(s)
    velha = False
    if em:
        try:
            quando = datetime.fromisoformat(str(em)[:19])
            if quando.tzinfo is None:
                quando = quando.replace(tzinfo=timezone.utc)
            velha = (datetime.now(timezone.utc) - quando).total_seconds() > COPIA_VELHA_HORAS * 3600
        except ValueError:
            velha = False
    return {"em": em, "velha": velha or not em}
