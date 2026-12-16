# -*- coding: utf-8 -*-
"""
Ocorrências: atestado, licença, férias, afastamento, abono, ajuste de batida,
compensação e folga do banco de horas — e o caminho de aprovação de cada uma.

QUEM APROVA O QUÊ — desde 04/10/2026 CONFIGURÁVEL pela tela (core/validacao.py:
encarregado, DP, ou os dois), com o DP como padrão, a pedido do dono. A tabela
abaixo era a proposta de 03/10/2026, e hoje é só uma das combinações possíveis;
atestado e afastamento continuam só no DP (saúde). O PODER de cada etapa segue
configurável pessoa a pessoa no cadastro de perfis do ERP — seções "Ponto":

  tipo                          etapas                    efeito ao aprovar
  ----------------------------  ------------------------  --------------------------------
  ATESTADO, LICENCA, FERIAS,    DP                        abona os dias
  AFASTAMENTO, ABONO
  AJUSTE_BATIDA                 SUPERVISOR                inclui a batida como AJUSTADA
  COMPENSACAO                   SUPERVISOR → DP           folga abonada; o dia trabalhado
                                                          deixa de ser extra
  FOLGA_BANCO                   SUPERVISOR → DP           abona e debita o banco

"SUPERVISOR" = quem tem "tratar ponto" e enxerga a obra da pessoa. "DP" = quem
tem "aprovar afastamento". A mesma pessoa pode ter as duas, e aí aprova as duas
etapas — mas cada uma fica registrada.

SAÚDE É SIGILOSA (LGPD, art. 11; decisão do dono: "só o DP vê atestado"): CID,
médico, CRM e o documento do atestado só saem para quem aprova afastamento. O
supervisor vê "atestado" e os dias — nunca o papel.
"""
from __future__ import annotations

import datetime as dt
import logging
import re
from dataclasses import dataclass, field
from typing import Optional

from sqlalchemy.engine import Connection

from .. import db, horario
from ..erros import ErroDeValidacao, NaoEncontrado
from . import ajustes, banco, cadastros, competencias, documentos, escalas, licencas, marcacoes, validacao

logger = logging.getLogger("ponto.ocorrencias")

SUPERVISOR, DP = "SUPERVISOR", "DP"
# Os tipos, com as etapas do PADRÃO (tudo no DP). A regra em vigor é a da tela:
# `validacao.etapas_do_tipo`.
ETAPAS = {
    "ATESTADO": (DP,), "LICENCA": (DP,), "FERIAS": (DP,), "AFASTAMENTO": (DP,), "ABONO": (DP,),
    "AJUSTE_BATIDA": (DP,), "COMPENSACAO": (DP,), "FOLGA_BANCO": (DP,),
}
STATUS_DA_ETAPA = {SUPERVISOR: "AGUARDANDO_SUPERVISOR", DP: "AGUARDANDO_DP"}
SAUDE = ("ATESTADO", "AFASTAMENTO")
# A DECLARAÇÃO DE COMPARECIMENTO (27/10/2026, o dono: "a pessoa vai ao hospital, faz uma
# consulta rápida, não é dado atestado, entrega a declaração e falta o resto do dia (…) o
# DP precisa analisar e decidir se vai abonar a totalidade das horas, só o período, ou
# não vai abonar nada"). É um ATESTADO com subtipo: DECLARACAO enquanto espera; na
# aprovação final, quem aprova escolhe — e o subtipo guarda a escolha. O horário de
# início vai em `horario` e a duração do período declarado, em `minutos`.
DECLARACAO = "DECLARACAO"
# "HORAS" (30/10/2026, o dono: "ou uma determinada quantidade de horas"): quem aprova diz quantas; vão em
# `abono_minutos` (migração 020), e `minutos` continua sendo o período escrito na declaração.
DECLARACAO_ABONO = {"TOTAL": "DECL_TOTAL", "PERIODO": "DECL_PERIODO", "NADA": "DECL_NADA", "HORAS": "DECL_HORAS"}
NOME_DECLARACAO = {"DECLARACAO": "Declaração de comparecimento — falta decidir o abono",
                   "DECL_TOTAL": "Declaração de comparecimento — abonado o dia todo",
                   "DECL_PERIODO": "Declaração de comparecimento — abonado só o período",
                   "DECL_HORAS": "Declaração de comparecimento — abonada uma quantidade de horas",
                   "DECL_NADA": "Declaração de comparecimento — não abonada"}


def e_declaracao(o: dict) -> bool:
    """PURA. O pedido é uma declaração de comparecimento (decidida ou não)?"""
    return o.get("tipo") == "ATESTADO" and str(o.get("subtipo") or "") in NOME_DECLARACAO


def _periodo_declarado(dados: dict, dia: dt.date) -> tuple[dt.datetime, int]:
    """O início e a duração (minutos) do período escrito na declaração."""
    def hm(chave, rotulo):
        try:
            h, m = (int(x) for x in str(dados.get(chave) or "").strip().split(":")[:2])
            assert 0 <= h < 24 and 0 <= m < 60
            return h * 60 + m
        except (ValueError, AssertionError):
            raise ErroDeValidacao(f"diga {rotulo} da declaração (HH:MM)", campo=chave)
    ini, fim = hm("hora_inicio", "a hora de início"), hm("hora_fim", "a hora de fim")
    if fim <= ini:
        raise ErroDeValidacao("a hora de fim da declaração é antes da de início", campo="hora_fim")
    inicio = dt.datetime.combine(dia, dt.time(ini // 60, ini % 60), tzinfo=horario.FUSO)
    return inicio, fim - ini
# O que se pede pelo aplicativo (o próprio celular, o ponto da obra, o responsável). Férias e afastamento
# nascem no DP; o abono, desde 29/10/2026, é pedido como os outros (o dono: "não é pra ser só o DP. É pra ser
# pros mesmos que podem fazer requisição") — e vai para a validação.
PEDIDOS_DO_APP = ("ATESTADO", "AJUSTE_BATIDA", "COMPENSACAO", "FOLGA_BANCO", "LICENCA", "ABONO")
MAX_DIAS_DE_AJUSTE = 31    # dias diferentes num pedido de ajuste só
RECUSA_PEDIDO_NO_CELULAR = ("atestado, licença, ajuste e compensação são entregues no ponto da obra "
                            "ou com o administrativo da obra")
# Onde o pedido nasce fora do ERP: o próprio celular (APP), o ponto da obra com a
# pessoa identificada (APARELHO), e o responsável ou administrativo da obra
# pedindo POR OUTRA PESSOA no aplicativo (RESPONSAVEL, migração 008).
ORIGENS_DO_APLICATIVO = ("APP", "APARELHO", "RESPONSAVEL")
# A PERMUTA DE PLANTÃO DOS VIGIAS (31/10/2026, migração 024; o dono: "preciso lançar um tipo de ajuste chamado de
# permuta, que valerá somente pra vigias"). Pede-se como tipo PERMUTA; grava-se como COMPENSAÇÃO com subtipo PERMUTA
# e o colega em `colega_id`: a folga (`data_inicio`) é a noite que a pessoa DEIXOU para o colega; o dia trabalhado,
# a noite do colega que ela COBRIU. Só entre duas pessoas na escala 12x36 nas duas noites. Aprovada, o outro lado
# (a do colega, espelhada) entra aprovado na hora (`_aplicar`) — e as duas tiram a falta e a extra.
PERMUTA = "PERMUTA"
COMPENSACAO_HORAS = "COMPENSACAO_HORAS"
DIAS_MAX_COMPENSACAO_HORAS = 31          # a compensação no mês (CLT art. 59, §6º): um dia perto do outro
PREFIXO_PERMUTA = "Permuta com"
# O ajuste que a gestão inclui em lote, no quadro do ponto (quadro.py).
SUBTIPO_LOTE = "LOTE_GESTAO"
MOTIVO_LOTE = "incluída em lote pela gestão"
MAX_DIAS = 120


@dataclass
class Quem:
    """Quem está agindo, com o que ele pode — montado pela rota, a partir do ERP."""
    nome: str
    usuario_id: Optional[int] = None
    supervisor: bool = False          # tem "tratar_ponto"
    dp: bool = False                  # tem "aprovar_afastamento"
    obras: Optional[list[int]] = None  # None = todas
    colaborador_id: Optional[int] = None  # quando é o próprio colaborador (app)
    pessoas: Optional[set] = None      # alcance fechado numa lista (o administrativo no app)
    extras: dict = field(default_factory=dict)

    def alcanca_obra(self, obra_id: Optional[int]) -> bool:
        return self.obras is None or (obra_id is not None and int(obra_id) in self.obras)


def _data(valor, campo: str) -> dt.date:
    try:
        return valor if isinstance(valor, dt.date) else dt.date.fromisoformat(str(valor))
    except ValueError as e:
        raise ErroDeValidacao(f"{campo} ilegível (AAAA-MM-DD)", campo=campo) from e


def pessoa_no_alcance(conn: Connection, quem: Quem, colaborador_id: int,
                      alcance: Optional[dict[int, set[int]]] = None) -> bool:
    """`alcance` é o mapa pessoa → obras já lido em bloco, quando houver.

    Sem ele, cada chamada custa DUAS idas ao banco — tolerável numa conferência
    avulsa, caro dentro de um laço (ver `cadastros.obras_de_varias_pessoas`).
    """
    if quem.pessoas is not None:
        return int(colaborador_id) in quem.pessoas
    if quem.colaborador_id is not None:
        return quem.colaborador_id == colaborador_id
    if quem.obras is None:
        return True
    obras = (alcance.get(int(colaborador_id), set()) if alcance is not None
             else cadastros.obras_da_pessoa(conn, colaborador_id))
    return bool(obras & set(quem.obras))


def exigir_pessoa_no_alcance(conn: Connection, quem: Quem, colaborador_id: int) -> dict:
    pessoa = cadastros.colaborador_por_id(conn, colaborador_id)
    if not pessoa or not pessoa_no_alcance(conn, quem, colaborador_id):
        raise NaoEncontrado("pessoa não encontrada")
    return pessoa


# ---------------------------------------------------------------------------
# Criar
# ---------------------------------------------------------------------------
def _conferir_ajuste(conn: Connection, colaborador_id: int, dia: dt.date, momento: dt.datetime) -> None:
    """As travas do pedido de ajuste (ver ajustes.py): o dia como o espelho o
    vê, as batidas que já existem e os pedidos que esperam decisão."""
    from . import espelho
    d = espelho.montar(conn, colaborador_id, dia, dia)["dias"][0]
    existentes = [ajustes.minutos_do_dia(horario.ler_iso(b["data_hora"]), dia) for b in d["batidas"]]
    pendentes = [ajustes.minutos_do_dia(horario.para_local(o["horario"]), dia) for o in db.todos(conn, """
        SELECT horario FROM ponto.ocorrencias
         WHERE colaborador_id = :c AND tipo = 'AJUSTE_BATIDA' AND data_inicio = :d
           AND status IN ('AGUARDANDO_SUPERVISOR', 'AGUARDANDO_DP') AND horario IS NOT NULL
    """, c=colaborador_id, d=dia)]
    previstas = [{"minuto": int(p["hora"][:2]) * 60 + int(p["hora"][3:]), **p} for p in d["previstas"]]
    # turno da noite: o previsto que "volta" no relógio é da madrugada seguinte
    for i in range(1, len(previstas)):
        while previstas[i]["minuto"] < previstas[i - 1]["minuto"]:
            previstas[i]["minuto"] += 1440
    hoje = horario.hoje()
    agora_min = (ajustes.minutos_do_dia(horario.para_local(horario.agora()), dia)
                 if dia >= hoje - dt.timedelta(days=1) else None)
    ajustes.conferir_pedido(dia=d, data=dia, novos_min=[ajustes.minutos_do_dia(horario.para_local(momento), dia)],
                            existentes_min=existentes, pendentes_min=pendentes, previstas=previstas,
                            agora_min=agora_min)


def criar_ajuste_do_dia(conn: Connection, quem: Quem, dados: dict, *, origem: str = "APP") -> list[dict]:
    """Os horários que faltaram num dia, de uma vez ("o celular quebrou, fiquei
    o dia sem bater"). Um pedido por horário — cada um é decidido e vira uma
    batida —, todos na mesma transação: ou entram todos, ou nenhum."""
    horarios = dados.get("horarios") or []
    if not isinstance(horarios, list) or not horarios:
        raise ErroDeValidacao("marque ao menos um horário que faltou", campo="horarios")
    # Vários dias de uma vez (12/10/2026: "corrigir o ponto do dia 5 ao dia 9"): o
    # limite é por DIA de trabalho, e o pedido inteiro cabe num mês.
    por_dia: dict[str, int] = {}
    for h in horarios:
        chave = str(h)[:10]
        por_dia[chave] = por_dia.get(chave, 0) + 1
    if len(por_dia) > MAX_DIAS_DE_AJUSTE:
        raise ErroDeValidacao(f"no máximo {MAX_DIAS_DE_AJUSTE} dias num pedido só", campo="horarios")
    if max(por_dia.values()) > ajustes.MAX_SEM_ESCALA:
        raise ErroDeValidacao("horários demais num dia só", campo="horarios")
    varios_dias = len(por_dia) > 1
    criados = []
    for h in sorted(str(x) for x in horarios):
        try:
            criados.append(criar(conn, quem, {**dados, "tipo": "AJUSTE_BATIDA", "horario": h,
                                              "data_inicio": str(h)[:10]}, origem=origem))
        except ErroDeValidacao as e:
            if not varios_dias:
                raise
            # Em vários dias, a frase diz DE QUAL dia — e nada entra (mesma transação).
            dia = f"{h[8:10]}/{h[5:7]}"
            raise ErroDeValidacao(f"{dia}: {e.mensagem}", **e.detalhes) from e
    return criados


def criar(conn: Connection, quem: Quem, dados: dict, *, origem: str = "GESTAO") -> dict:
    tipo = str(dados.get("tipo") or "").strip().upper()
    if tipo == DECLARACAO:                  # a declaração de comparecimento é um atestado com subtipo
        dados = {**dados, "tipo": "ATESTADO", "subtipo": DECLARACAO}
        tipo = "ATESTADO"
    permuta = tipo == PERMUTA               # a permuta é uma compensação com subtipo e colega
    # a compensação de HORAS (06/11/2026) é uma compensação com subtipo: "compensacao_horas" ou o subtipo HORAS
    horas = tipo == COMPENSACAO_HORAS or (tipo == "COMPENSACAO" and str(dados.get("subtipo") or "").upper() == "HORAS")
    if horas:
        tipo = "COMPENSACAO"
        dados = {**dados, "tipo": tipo}
    if permuta:
        tipo = "COMPENSACAO"
        dados = {**dados, "tipo": tipo}
    if tipo not in ETAPAS:
        raise ErroDeValidacao("tipo de pedido desconhecido", campo="tipo")
    if origem in ORIGENS_DO_APLICATIVO and tipo not in PEDIDOS_DO_APP:
        raise ErroDeValidacao("este pedido é feito pelo DP, não pelo celular", campo="tipo")
    colaborador_id = int(dados.get("colaborador_id") or quem.colaborador_id or 0)
    pessoa = exigir_pessoa_no_alcance(conn, quem, colaborador_id)
    # QUEM FAZ PEDIDO PELO PRÓPRIO CELULAR (decisão do dono, 08/10/2026): só quem
    # tem a marcação "faz pedidos pelo celular", ou é administrativo de obra
    # (papeis.py). Os outros entregam no ponto da obra ou com o administrativo.
    if origem == "APP":
        from . import papeis
        if not papeis.pede_pelo_proprio_celular(conn, pessoa):
            raise ErroDeValidacao(RECUSA_PEDIDO_NO_CELULAR, campo="tipo")
    if origem == "GESTAO" and not (quem.supervisor or quem.dp):
        raise ErroDeValidacao("você não pode registrar pedidos de ponto", campo="tipo")
    # O responsável da obra registra atestado, licença e abono e quem valida decide; férias e
    # afastamento continuam só do DP.
    if origem == "GESTAO" and tipo in ("FERIAS", "AFASTAMENTO") and not quem.dp:
        raise ErroDeValidacao("este tipo é registrado pelo DP", campo="tipo")
    if origem == "GESTAO" and tipo == "ATESTADO" and not quem.dp and not dados.get("documento_base64"):
        raise ErroDeValidacao("anexe a foto ou o PDF do atestado", campo="documento")

    inicio = _data(dados.get("data_inicio") or dados.get("data"), "data_inicio")
    fim = _data(dados.get("data_fim") or inicio, "data_fim")
    if fim < inicio:
        raise ErroDeValidacao("a data final é antes da inicial", campo="data_fim")
    if (fim - inicio).days + 1 > MAX_DIAS:
        raise ErroDeValidacao(f"no máximo {MAX_DIAS} dias por pedido", campo="data_fim")
    # O ponto vale a partir de 16/10/2026 (vigencia.py): pedido inteiro antes disso não entra.
    from . import vigencia
    vale = vigencia.inicio(conn)
    if fim < vale:
        raise ErroDeValidacao(f"o ponto vale a partir de {vale:%d/%m/%Y} — antes disso, nada se lança",
                              campo="data_inicio")
    descricao = str(dados.get("descricao") or "").strip()
    horario_ajuste, obra_id, dia_trabalhado, minutos = None, None, None, None
    turno_seguido = False
    # O abono pedido (não lançado pelo DP) diz o porquê: quem valida decide por ele.
    if tipo == "ABONO" and not (origem == "GESTAO" and quem.dp) and len(descricao) < 10:
        raise ErroDeValidacao("conte o motivo do abono (ao menos 10 letras)", campo="descricao")

    if tipo == "AJUSTE_BATIDA":
        fim = inicio
        try:
            horario_ajuste = horario.ler_iso(dados.get("horario"))
        except ValueError as e:
            raise ErroDeValidacao("horário da batida ilegível", campo="horario") from e
        if horario_ajuste is None:
            raise ErroDeValidacao("diga o horário da batida que faltou", campo="horario")
        if horario_ajuste > horario.agora():
            raise ErroDeValidacao("não dá para pedir ajuste de batida no futuro", campo="horario")
        obra = cadastros.resolver_obra(conn, dados.get("obra") or dados.get("obra_id")
                                       or pessoa.get("obra_id"))
        if not obra:
            raise ErroDeValidacao("diga a obra da batida", campo="obra")
        # QUALQUER obra cadastrada (decisão do dono, 16/10/2026: "não é para ser a obra
        # do cadastro, é para aparecer a relação de obras cadastradas"): a pessoa pode
        # ter trabalhado em outra obra naquele dia, e quem valida o pedido confere.
        # Antes, só as obras do cadastro dela (ou a do alcance de quem pedia).
        obra_id = int(obra["id"])
        motivo = str(dados.get("motivo") or "").strip().upper()
        if motivo:
            if motivo not in ajustes.MOTIVOS:
                raise ErroDeValidacao("motivo desconhecido", campo="motivo")
            if motivo == "OUTRO" and len(descricao) < 10:
                raise ErroDeValidacao("conte o que aconteceu (ao menos 10 letras)", campo="descricao")
            descricao = f"[{ajustes.MOTIVOS[motivo]}] {descricao}".strip()
        if len(descricao) < 10:
            raise ErroDeValidacao("explique o que aconteceu (ao menos 10 letras)", campo="descricao")
        pedido_para = inicio
        inicio = fim = escalas.dia_de_trabalho(conn, pessoa, horario_ajuste)
        # o plantão dobrado (04/11/2026, escalas.turno_seguido): a véspera já fechou e o pedido é do dia seguinte
        if (pedido_para == inicio + dt.timedelta(days=1)
                and escalas.turno_seguido(conn, colaborador_id, inicio, horario_ajuste)):
            inicio = fim = pedido_para
            turno_seguido = True
        _conferir_ajuste(conn, colaborador_id, inicio, horario_ajuste)
    elif tipo == "COMPENSACAO":
        dia_trabalhado = _data(dados.get("dia_trabalhado"), "dia_trabalhado")
        if dia_trabalhado == inicio:
            raise ErroDeValidacao("o dia trabalhado e o dia de folga são o mesmo", campo="dia_trabalhado")
        if horas:
            # a compensação de horas (06/11/2026): as horas a mais de um dia pagam as a menos de outro — um dia cada
            fim = inicio
            if abs((dia_trabalhado - inicio).days) > DIAS_MAX_COMPENSACAO_HORAS:
                raise ErroDeValidacao(f"as horas a mais e o dia mais curto ficam a até {DIAS_MAX_COMPENSACAO_HORAS} "
                                      "dias um do outro", campo="dia_trabalhado")
            if not descricao:
                descricao = f"Horas a mais de {dia_trabalhado:%d/%m} compensam {inicio:%d/%m}"
        if permuta:
            fim = inicio
            colega, descricao = _conferir_permuta(conn, quem, pessoa, dados.get("colega_id") or dados.get("colega_cpf")
                                                  or dados.get("colega"), deixou=inicio, cobriu=dia_trabalhado,
                                                  texto=descricao, origem=origem)
        if not horas and not permuta and dia_trabalhado > fim and fim > inicio:
            # a folga paga depois (21/11/2026): o que o dia trabalhado não pagar vira falta NELE — um dia de folga
            # por dia trabalhado, senão um sábado não cumprido seria "uma falta" valendo vários dias
            raise ErroDeValidacao("folga que se paga depois: um pedido para cada dia de folga, cada um com o seu dia "
                                  "trabalhado", campo="data_fim")
        if len(descricao) < 5:
            raise ErroDeValidacao("descreva a compensação", campo="descricao")
    elif tipo == "FOLGA_BANCO":
        # só o banco de 6 ou 12 meses (30/11/2026): na compensação no mês, a folga é a Compensação (o dia e o outro)
        from . import banco as _banco
        if not _banco.tem_banco(pessoa.get("regime_banco")):
            raise ErroDeValidacao("esta pessoa não tem banco de horas", campo="tipo")
    elif tipo == "ATESTADO" and origem in ORIGENS_DO_APLICATIVO and not dados.get("documento_base64"):
        raise ErroDeValidacao("anexe a foto ou o PDF do atestado", campo="documento")
    if tipo == "ATESTADO" and str(dados.get("subtipo") or "").upper() == DECLARACAO:
        fim = inicio                         # a declaração é de um dia, com o horário
        horario_ajuste, minutos = _periodo_declarado(dados, inicio)
    from .espelho import SUBTIPOS_ABONO
    subtipo = DECLARACAO if tipo == "ATESTADO" and str(dados.get("subtipo") or "").upper() == DECLARACAO else None
    if tipo == "LICENCA" and licencas.disponivel(conn):
        # A licença sai da lista da lei (licencas.py): dias, limite e documento conferidos.
        t = licencas.conferir(conn, colaborador_id=colaborador_id, subtipo=str(dados.get("subtipo") or ""),
                              inicio=inicio, fim=fim, tem_documento=bool(dados.get("documento_base64")))
        subtipo = t["codigo"]
        if not descricao:
            descricao = t["nome"]
    elif tipo == "ABONO" and str(dados.get("subtipo") or "").strip():
        # o abono com nome próprio: viagem a serviço, dispensa… — os da Configuração (tipos_ausencia.py)
        from . import tipos_ausencia
        tipos_ausencia.recarregar(conn)
        subtipo = str(dados["subtipo"]).strip().upper()
        if not tipos_ausencia.abono_valido(conn, subtipo):
            raise ErroDeValidacao("escolha o abono na lista", campo="subtipo")
        if not descricao:
            descricao = SUBTIPOS_ABONO.get(subtipo, subtipo)
    elif tipo == "AJUSTE_BATIDA" and dados.get("lote") and origem == "GESTAO":
        # Incluída pela gestão no quadro do ponto (21/10/2026) — falha do sistema, não
        # da pessoa: não conta contra ela na qualidade (qualidade.py).
        subtipo = SUBTIPO_LOTE
    elif tipo == "AJUSTE_BATIDA" and turno_seguido:
        subtipo = escalas.SUBTIPO_TURNO_SEGUIDO       # a batida fica no dia pedido, também depois de aprovada
    if horas:
        subtipo = "HORAS"                             # a compensação de horas (06/11/2026, espelho.SUBTIPO_HORAS)

    if tipo == "ABONO" and dados.get("minutos"):
        # o abono SÓ DAS HORAS QUE FALTARAM (29/10/2026, a falta parcial no Quadro): um dia, X minutos
        try:
            minutos = int(dados["minutos"])
        except (TypeError, ValueError):
            raise ErroDeValidacao("minutos do abono ilegíveis", campo="minutos") from None
        if not 0 < minutos <= 24 * 60:
            raise ErroDeValidacao("o abono parcial vai de 1 minuto a 24 horas", campo="minutos")
        fim = inicio
    competencias.exigir_aberta(conn, inicio, fim, dia_trabalhado)
    competencias.exigir_compensacao_aberta(conn, tipo, inicio, fim, dia_trabalhado)
    if tipo == "COMPENSACAO" and dia_trabalhado and not horas and not permuta:      # depois da trava (01/12/2026)
        exigir_dia_de_pagar_livre(conn, colaborador_id, inicio, dia_trabalhado)
    sobreposta = db.um(conn, """
        SELECT id, tipo FROM ponto.ocorrencias
         WHERE colaborador_id = :c AND status NOT IN ('NEGADA', 'CANCELADA')
           AND tipo <> 'AJUSTE_BATIDA' AND :tipo <> 'AJUSTE_BATIDA'
           AND data_fim >= :i AND data_inicio <= :f LIMIT 1
    """, c=colaborador_id, tipo=tipo, i=inicio, f=fim)
    if sobreposta:
        raise ErroDeValidacao(f"já existe um pedido para esses dias (nº {sobreposta['id']})",
                              campo="data_inicio")

    documento_id = None
    if dados.get("documento_base64"):
        documento_id = documentos.guardar(
            conn, dados["documento_base64"], colaborador_id=colaborador_id, tipo_ocorrencia=tipo,
            nome_original=str(dados.get("documento_nome") or ""), sigiloso=tipo in SAUDE)

    etapas = validacao.etapas_do_tipo(conn, tipo)
    linha = db.um(conn, """
        INSERT INTO ponto.ocorrencias (colaborador_id, tipo, data_inicio, data_fim, horario,
            obra_id, dia_trabalhado, minutos, descricao, cid, medico, crm, documento_id, status,
            origem, solicitado_por, solicitado_usuario_id)
        VALUES (:c, :t, :i, :f, :h, :o, :dt, :m, :d, :cid, :med, :crm, :doc, :st, :orig, :por, :uid)
        RETURNING id
    """, c=colaborador_id, t=tipo, i=inicio, f=fim, h=horario_ajuste, o=obra_id,
         dt=dia_trabalhado, m=minutos, d=descricao[:1000],
         cid=(str(dados.get("cid") or "").strip()[:20] or None) if quem.dp or origem in ORIGENS_DO_APLICATIVO else None,
         med=(str(dados.get("medico") or "").strip()[:120] or None),
         crm=(str(dados.get("crm") or "").strip()[:30] or None),
         doc=documento_id, st=STATUS_DA_ETAPA[etapas[0]], orig=origem,
         por=quem.nome[:120], uid=quem.usuario_id)
    ocorrencia_id = int(linha["id"])
    if permuta:
        subtipo = PERMUTA
        db.executar(conn, "UPDATE ponto.ocorrencias SET colega_id = :c WHERE id = :id", c=int(colega["id"]), id=ocorrencia_id)
    if subtipo:
        db.executar(conn, "UPDATE ponto.ocorrencias SET subtipo = :s WHERE id = :id", s=subtipo, id=ocorrencia_id)
    # QUEM PEDIU, como pessoa (migração 014): a própria pessoa (celular ou aparelho da obra) ou
    # quem pediu por ela no aplicativo — é a quem a negativa também é avisada.
    solicitante = quem.colaborador_id or quem.extras.get("solicitante_id")
    if solicitante and db.tem_coluna(conn, "ocorrencias", "solicitado_colaborador_id"):
        db.executar(conn, "UPDATE ponto.ocorrencias SET solicitado_colaborador_id = :s WHERE id = :id",
                    s=int(solicitante), id=ocorrencia_id)
    logger.info("Ponto: pedido %d (%s) aberto para colaborador %d por %s", ocorrencia_id, tipo,
                colaborador_id, quem.nome)

    # Quem registra e já pode aprovar (o DP lançando férias) não precisa de um
    # segundo clique — mas a aprovação continua sendo um passo registrado.
    if dados.get("aprovar_ja") and origem == "GESTAO":
        while True:
            atual = obter(conn, ocorrencia_id, quem)
            etapa = _etapa_atual(atual)
            if etapa is None or not _pode_na_etapa(conn, quem, atual, etapa):
                break
            decidir(conn, ocorrencia_id, quem, aprovar=True, motivo="", abono=dados.get("abono"))
    return obter(conn, ocorrencia_id, quem)


def _e_12x36(conn: Connection, colaborador_id: int, dia: dt.date) -> bool:
    esc, _ = escalas.EscalasDaPessoa(conn, colaborador_id).no_dia(dia)
    return esc is not None and esc.tipo == "CICLO_12X36"


def _conferir_permuta(conn: Connection, quem: Quem, pessoa: dict, ref_colega, *, deixou: dt.date, cobriu: dt.date,
                      texto: str, origem: str) -> tuple[dict, str]:
    """A permuta pedida: o colega existe e não é a própria pessoa, os dois estão na 12x36 nas duas noites, e o colega
    ainda não pediu a mesma troca. Devolve (o colega, a descrição que o espelho mostra)."""
    if not db.tem_coluna(conn, "ocorrencias", "colega_id"):
        raise ErroDeValidacao("aplique as atualizações do ponto (migração 024) antes de lançar permuta", campo="tipo")
    ref = str(ref_colega or "").strip()
    if not ref:
        raise ErroDeValidacao("diga com quem foi a permuta", campo="colega")
    digitos = re.sub(r"\D", "", ref)
    colega = (cadastros.colaborador_por_cpf(conn, digitos) if len(digitos) == 11 else
              cadastros.colaborador_por_id(conn, int(digitos)) if digitos else None)
    if not colega or colega.get("situacao") == "DESLIGADO":
        raise ErroDeValidacao("colega da permuta não encontrado no ponto", campo="colega")
    if int(colega["id"]) == int(pessoa["id"]):
        raise ErroDeValidacao("a permuta é com outra pessoa", campo="colega")
    if origem == "GESTAO":
        exigir_pessoa_no_alcance(conn, quem, int(colega["id"]))
    for p in (pessoa, colega):
        for dia in (deixou, cobriu):
            if not _e_12x36(conn, int(p["id"]), dia):
                raise ErroDeValidacao(f"a permuta é só para vigia na escala 12x36 — {p['nome']} não está nessa escala "
                                      f"em {dia:%d/%m/%Y}", campo="colega")
    ja = db.um(conn, """
        SELECT id FROM ponto.ocorrencias
         WHERE colaborador_id = :c AND tipo = 'COMPENSACAO' AND subtipo = :s AND data_inicio = :i AND dia_trabalhado = :t
           AND status NOT IN ('NEGADA', 'CANCELADA') LIMIT 1""", c=int(colega["id"]), s=PERMUTA, i=cobriu, t=deixou)
    if ja:
        raise ErroDeValidacao(f"esta permuta já foi pedida pelo lado do colega (pedido nº {ja['id']})", campo="colega")
    descricao = (f"{PREFIXO_PERMUTA} {colega['nome']}: trabalhou a noite de {cobriu:%d/%m} no lugar do colega, "
                 f"que trabalhou a de {deixou:%d/%m}")
    texto = (texto or "").strip()
    return colega, (f"{descricao} — {texto}" if texto else descricao)


def _aplicar_permuta(conn: Connection, o: dict, quem: Quem) -> None:
    """A permuta aprovada: o lado do colega entra aprovado — a folga dele é a noite que ela cobriu, o dia trabalhado,
    a que ela deixou. Se o colega já tinha pedido a mesma permuta, é esse pedido que fica aprovado."""
    colega_id = o.get("colega_id")
    if not colega_id:
        return
    outro = db.um(conn, """
        SELECT id, status FROM ponto.ocorrencias
         WHERE colaborador_id = :c AND tipo = 'COMPENSACAO' AND subtipo = :s AND data_inicio = :i AND dia_trabalhado = :t
           AND status NOT IN ('NEGADA', 'CANCELADA') LIMIT 1""",
                  c=int(colega_id), s=PERMUTA, i=o["dia_trabalhado"], t=o["data_inicio"])
    if outro and outro["status"] == "APROVADA":
        return
    if outro:
        db.executar(conn, """UPDATE ponto.ocorrencias SET status = 'APROVADA', dp_usuario_id = :u, dp_nome = :n,
                                    dp_em = now(), atualizado_em = now() WHERE id = :id""",
                    u=quem.usuario_id, n=quem.nome[:120], id=int(outro["id"]))
        return
    nome = (db.um(conn, "SELECT nome FROM public.colaboradores WHERE id = :c", c=int(o["colaborador_id"])) or {}).get("nome", "")
    descricao = (f"{PREFIXO_PERMUTA} {nome}: trabalhou a noite de {o['data_inicio']:%d/%m} no lugar do colega, "
                 f"que trabalhou a de {o['dia_trabalhado']:%d/%m}")
    linha = db.um(conn, """
        INSERT INTO ponto.ocorrencias (colaborador_id, tipo, data_inicio, data_fim, dia_trabalhado, descricao, status,
                                       origem, solicitado_por, solicitado_usuario_id, dp_usuario_id, dp_nome, dp_em)
        VALUES (:c, 'COMPENSACAO', :i, :i, :t, :d, 'APROVADA', 'GESTAO', :por, :u, :u, :n, now())
        RETURNING id""", c=int(colega_id), i=o["dia_trabalhado"], t=o["data_inicio"], d=descricao[:1000],
                  por=f"permuta nº {o['id']} — {quem.nome}"[:120], u=quem.usuario_id, n=quem.nome[:120])
    db.executar(conn, "UPDATE ponto.ocorrencias SET subtipo = :s, colega_id = :c WHERE id = :id",
                s=PERMUTA, c=int(o["colaborador_id"]), id=int(linha["id"]))
    logger.info("Ponto: permuta %d aprovada — o lado do colega %s entrou como pedido %d", o["id"], colega_id, linha["id"])


# ---------------------------------------------------------------------------
# Ler
# ---------------------------------------------------------------------------
_SQL = """
    SELECT oc.*, c.nome AS colaborador_nome, c.cpf, c.obra_id AS obra_principal_id,
           o.codigo AS obra_codigo, o.nome AS obra_nome, op.codigo AS obra_principal_codigo
      FROM ponto.ocorrencias oc
      JOIN public.colaboradores c ON c.id = oc.colaborador_id
      LEFT JOIN public.obras o ON o.id = oc.obra_id
      LEFT JOIN public.obras op ON op.id = c.obra_id
"""


# Os nomes das licenças da lei, para o rótulo do pedido (lidos uma vez).
_NOME_SUBTIPO: dict = {}


def _nomes_das_licencas(conn: Connection) -> None:
    if not _NOME_SUBTIPO and licencas.disponivel(conn):
        _NOME_SUBTIPO.update({t["codigo"]: t["nome"] for t in licencas.listar(conn, so_ativos=False)})


def _para_json(o: dict, quem: Quem, etapas: tuple | None = None) -> dict:
    sigilo = o["tipo"] in SAUDE and not quem.dp and quem.colaborador_id != o["colaborador_id"]
    from .espelho import ROTULO_TIPO, SUBTIPOS_ABONO
    return {
        "id": o["id"], "tipo": o["tipo"],
        "rotulo": "Permuta de plantão" if o.get("subtipo") == PERMUTA else
                  "Compensação de horas" if o["tipo"] == "COMPENSACAO" and o.get("subtipo") == "HORAS" else
                  SUBTIPOS_ABONO[o["subtipo"]] if o["tipo"] == "ABONO" and o.get("subtipo") in SUBTIPOS_ABONO else
                  (f"Declaração de comparecimento — {int(o['abono_minutos']) // 60}h{int(o['abono_minutos']) % 60:02d} abonadas"
                   if o.get("subtipo") == "DECL_HORAS" and o.get("abono_minutos") else
                   # a negada ou cancelada não está "esperando o abono" (30/11/2026)
                   "Declaração de comparecimento" if o["subtipo"] == "DECLARACAO" and o["status"] in ("NEGADA", "CANCELADA")
                   else NOME_DECLARACAO[o["subtipo"]])
                  if e_declaracao(o) else
                  ROTULO_TIPO[o["tipo"]] + (f" — {MOTIVO_LOTE}" if o.get("subtipo") == SUBTIPO_LOTE else
                                            f" — {_NOME_SUBTIPO.get(o['subtipo'], o['subtipo']).split(' (')[0].lower()}"
                                             if o.get("subtipo") else ""),
        "subtipo": o.get("subtipo"),
        "colega_id": o.get("colega_id"),
        "colaborador_id": o["colaborador_id"], "colaborador": o["colaborador_nome"],
        "cpf": o["cpf"], "obra": o.get("obra_codigo") or o.get("obra_principal_codigo"),
        # A obra escolhida no pedido, à parte da do cadastro (28/10/2026, o dono: "um ajuste de batida
        # esperando validação não aparece a obra que foi selecionada").
        "obra_pedida": ({"codigo": o.get("obra_codigo"), "nome": o.get("obra_nome")} if o.get("obra_codigo") else None),
        "obra_cadastro": o.get("obra_principal_codigo"),
        "data_inicio": o["data_inicio"].isoformat(), "data_fim": o["data_fim"].isoformat(),
        "dias": (o["data_fim"] - o["data_inicio"]).days + 1,
        "horario": horario.texto(o.get("horario")),
        "dia_trabalhado": o["dia_trabalhado"].isoformat() if o.get("dia_trabalhado") else None,
        "minutos": o.get("minutos"), "declaracao": e_declaracao(o),
        "abono_minutos": o.get("abono_minutos"),
        "declaracao_periodo": (f"{horario.para_local(o['horario']):%H:%M} às "
                               f"{horario.para_local(o['horario']) + dt.timedelta(minutes=int(o['minutos'] or 0)):%H:%M}"
                               if e_declaracao(o) and o.get("horario") and o.get("minutos") else None),
        "descricao": o["descricao"],
        "cid": None if sigilo else o.get("cid"),
        "medico": None if sigilo else o.get("medico"),
        "crm": None if sigilo else o.get("crm"),
        "tem_documento": bool(o.get("documento_id")),
        "documento_id": None if sigilo else o.get("documento_id"),
        "sigiloso": o["tipo"] in SAUDE,
        "leitura_ia": None if sigilo else o.get("leitura_ia"),
        "status": o["status"], "origem": o["origem"], "solicitado_por": o["solicitado_por"],
        "supervisor": o.get("supervisor_nome"), "supervisor_em": horario.texto(o.get("supervisor_em")),
        "dp": o.get("dp_nome"), "dp_em": horario.texto(o.get("dp_em")),
        "motivo_negativa": o.get("motivo_negativa"),
        "etapas": list(etapas or ETAPAS[o["tipo"]]), "etapa_atual": _etapa_atual(o),
        "criado_em": horario.texto(o["criado_em"]),
    }


def _bruta(conn: Connection, ocorrencia_id: int) -> dict:
    o = db.um(conn, _SQL + " WHERE oc.id = :id", id=ocorrencia_id)
    if not o:
        raise NaoEncontrado("pedido não encontrado")
    return o


def obter(conn: Connection, ocorrencia_id: int, quem: Quem) -> dict:
    o = _bruta(conn, ocorrencia_id)
    if not pessoa_no_alcance(conn, quem, o["colaborador_id"]):
        raise NaoEncontrado("pedido não encontrado")
    _nomes_das_licencas(conn)
    j = _para_json(o, quem, validacao.etapas_do_tipo(conn, o["tipo"]))
    j["pode_decidir"] = (j["etapa_atual"] is not None
                         and _pode_na_etapa(conn, quem, o, j["etapa_atual"]))
    j["alteracoes"] = alteracoes(conn, ocorrencia_id)
    # o DP corrige a obra do ajuste que ainda espera decisão (29/10/2026, migração 016)
    j["pode_trocar_obra"] = bool(quem.dp and o["tipo"] == "AJUSTE_BATIDA" and j["etapa_atual"] is not None
                                 and db.tem_coluna(conn, "ocorrencia_alteracoes", "campo"))
    # e cancelar a compensação de dia já aprovada, pelo próprio pedido (01/12/2026)
    j["pode_cancelar_compensacao"] = bool(quem.dp and o["tipo"] == "COMPENSACAO" and o["status"] == "APROVADA"
                                          and o.get("subtipo") not in ("HORAS", PERMUTA))   # a permuta tem dois lados
    # e o abono da declaração já aprovada (01/12/2026)
    j["pode_corrigir_abono"] = bool(quem.dp and o["tipo"] == "ATESTADO" and o["status"] == "APROVADA"
                                    and o.get("subtipo") in DECLARACAO_ABONO.values()
                                    and db.tem_coluna(conn, "ocorrencia_alteracoes", "campo"))
    # e encerrar antes o atestado de quem voltou a trabalhar (15/12/2026)
    j["pode_encerrar_antes"] = bool(quem.dp and pode_encerrar_antes(o)
                                    and db.tem_coluna(conn, "ocorrencia_alteracoes", "campo"))
    if j["pode_encerrar_antes"]:
        d = primeiro_dia_com_batida(conn, o)
        j["primeiro_dia_com_batida"] = d.isoformat() if d else None
    return j


def alteracoes(conn: Connection, ocorrencia_id: int) -> list[dict]:
    """O que o DP mudou no pedido antes de decidir (migração 016), do mais antigo ao mais novo."""
    if not db.tem_coluna(conn, "ocorrencia_alteracoes", "campo"):
        return []
    return [{"campo": a["campo"], "de": a["de"], "para": a["para"], "motivo": a["motivo"],
             "por": a["usuario_nome"], "em": horario.texto(a["criado_em"])}
            for a in db.todos(conn, "SELECT * FROM ponto.ocorrencia_alteracoes WHERE ocorrencia_id = :id "
                                    "ORDER BY id", id=ocorrencia_id)]


MOTIVO_MINIMO_TROCA = 10


def trocar_obra(conn: Connection, ocorrencia_id: int, quem: Quem, *, obra: str, motivo: str) -> dict:
    """A PESSOA ESCOLHEU A OBRA ERRADA NO AJUSTE (29/10/2026). O DP corrige ANTES de decidir: o pedido
    ainda não é batida, e a Portaria 671 protege as marcações, não o pedido. O que era, o que ficou,
    quem, quando e por quê ficam em `ocorrencia_alteracoes`, para sempre. Depois de aprovado, a batida
    já existe: vale "Corrigir a obra ou a hora" da batida (marcacoes.corrigir)."""
    if not db.tem_coluna(conn, "ocorrencia_alteracoes", "campo"):
        raise ErroDeValidacao("aplique as atualizações do ponto (migração 016) para corrigir a obra do pedido")
    if not quem.dp:
        raise ErroDeValidacao("só o DP corrige a obra de um pedido", campo="obra")
    o = _bruta(conn, ocorrencia_id)
    if not pessoa_no_alcance(conn, quem, o["colaborador_id"]):
        raise NaoEncontrado("pedido não encontrado")
    if o["tipo"] != "AJUSTE_BATIDA":
        raise ErroDeValidacao("só o ajuste de batida tem obra para corrigir", campo="obra")
    if _etapa_atual(o) is None:
        raise ErroDeValidacao(f"este pedido já está {o['status'].lower()} — corrija a batida, não o pedido",
                              campo="status")
    motivo = " ".join(str(motivo or "").split())
    if len(motivo) < MOTIVO_MINIMO_TROCA:
        raise ErroDeValidacao("diga por que a obra está sendo corrigida (ao menos 10 letras)", campo="motivo")
    nova = cadastros.obra_por_codigo(conn, str(obra or ""))
    if not nova or nova["status"] != "ATIVA":
        raise ErroDeValidacao("obra não encontrada ou inativa no ponto", campo="obra")
    if not quem.alcanca_obra(int(nova["id"])):
        raise NaoEncontrado("obra não encontrada")
    if o.get("obra_id") and int(o["obra_id"]) == int(nova["id"]):
        raise ErroDeValidacao("o pedido já está nesta obra", campo="obra")
    competencias.exigir_aberta(conn, o["data_inicio"], o["data_fim"], o.get("dia_trabalhado"))
    de = o.get("obra_codigo") or "(sem obra)"
    db.executar(conn, "UPDATE ponto.ocorrencias SET obra_id = :o, atualizado_em = now() WHERE id = :id",
                o=int(nova["id"]), id=ocorrencia_id)
    db.executar(conn, """
        INSERT INTO ponto.ocorrencia_alteracoes (ocorrencia_id, campo, de, para, motivo, usuario_id, usuario_nome)
        VALUES (:id, 'obra', :de, :para, :m, :u, :n)""", id=ocorrencia_id, de=de, para=nova["codigo"],
                 m=motivo[:500], u=quem.usuario_id, n=quem.nome[:120])
    logger.info("Ponto: pedido %d — obra corrigida de %s para %s por %s", ocorrencia_id, de, nova["codigo"], quem.nome)
    return obter(conn, ocorrencia_id, quem)


# CORRIGIR O ABONO DA DECLARAÇÃO JÁ APROVADA (01/12/2026, o dono: "como corrijo esse abono? foi feito só de algumas
# horas e deveria ser o dia todo"). O abono a mais pelo Quadro esbarra no "já existe um pedido para esses dias" — a
# própria declaração. Então o DP troca a decisão no pedido: dia todo, só o período, uma quantidade de horas, nada, ou
# "o que falta no dia" — as horas abonadas passam a cobrir exatamente o débito do dia, sem que o trabalhado vire
# extra (o "dia todo" abona as horas previstas inteiras; com a pessoa tendo trabalhado parte, essa parte sobra como
# extra). Fica em `ocorrencia_alteracoes`: o que era, o que ficou, quem, quando e por quê. Mês fechado não muda.
ROTULO_DO_ABONO = {"DECL_TOTAL": "o dia todo", "DECL_PERIODO": "só o período", "DECL_NADA": "nada",
                   "DECL_HORAS": "horas"}


def corrigir_abono_da_declaracao(conn: Connection, ocorrencia_id: int, quem: Quem, *, escolha: str,
                                 minutos: Optional[int] = None, motivo: str) -> dict:
    from . import espelho
    if not quem.dp:
        raise ErroDeValidacao("só o DP corrige o abono", campo="abono")
    if not db.tem_coluna(conn, "ocorrencia_alteracoes", "campo"):
        raise ErroDeValidacao("aplique as atualizações do ponto (migração 016) antes")
    o = _bruta(conn, ocorrencia_id)
    if not pessoa_no_alcance(conn, quem, o["colaborador_id"]):
        raise NaoEncontrado("pedido não encontrado")
    if o["tipo"] != "ATESTADO" or o.get("subtipo") not in DECLARACAO_ABONO.values() or o["status"] != "APROVADA":
        raise ErroDeValidacao("só a declaração de comparecimento já aprovada tem o abono corrigido aqui", campo="abono")
    motivo = " ".join(str(motivo or "").split())
    if len(motivo) < MOTIVO_MINIMO_TROCA:
        raise ErroDeValidacao("diga por que o abono está sendo corrigido (ao menos 10 letras)", campo="motivo")
    competencias.exigir_aberta(conn, o["data_inicio"], o["data_fim"])
    escolha = str(escolha or "").strip().upper()
    de_rot = ROTULO_DO_ABONO.get(o["subtipo"], o["subtipo"])
    if o["subtipo"] == "DECL_HORAS" and o.get("abono_minutos"):
        de_rot = f"{int(o['abono_minutos']) // 60}h{int(o['abono_minutos']) % 60:02d}"
    if escolha == "O_QUE_FALTA":
        if o["data_inicio"] != o["data_fim"]:
            raise ErroDeValidacao("“o que falta no dia” é para a declaração de um dia só", campo="abono")
        if o["subtipo"] == "DECL_TOTAL":
            raise ErroDeValidacao("a declaração já abona o dia todo", campo="abono")
        from . import escalas
        dia = o["data_inicio"]
        d = espelho.montar(conn, int(o["colaborador_id"]), dia, dia)["dias"][0]
        # o que a declaração abona HOJE (a mesma conta do espelho) + o que o dia ainda deve depois dela
        esc, _ = escalas.EscalasDaPessoa(conn, int(o["colaborador_id"])).no_dia(dia)
        abonado = espelho._abono_da_declaracao(o, esc, dia)
        minutos = abonado + int(d.get("debito") or 0)
        if not minutos:
            raise ErroDeValidacao("o dia já não tem horas a menos — nada a abonar", campo="abono")
        escolha = "HORAS"
    if escolha not in DECLARACAO_ABONO:
        raise ErroDeValidacao("escolha: o dia todo, só o período, uma quantidade de horas ou nada", campo="abono")
    if escolha == "HORAS":
        try:
            minutos = int(minutos or 0)
        except (TypeError, ValueError):
            minutos = 0
        if not 0 < minutos <= 24 * 60:
            raise ErroDeValidacao("diga quantas horas são abonadas (ex.: 2:30)", campo="minutos")
        if not db.tem_coluna(conn, "ocorrencias", "abono_minutos"):
            raise ErroDeValidacao("aplique as atualizações do ponto (migração 020) antes", campo="abono")
    novo = DECLARACAO_ABONO[escolha]
    para_rot = f"{minutos // 60}h{minutos % 60:02d}" if escolha == "HORAS" else ROTULO_DO_ABONO[novo]
    if novo == o["subtipo"] and (escolha != "HORAS" or int(o.get("abono_minutos") or 0) == minutos):
        raise ErroDeValidacao("o abono já é este", campo="abono")
    db.executar(conn, "UPDATE ponto.ocorrencias SET subtipo = :s, atualizado_em = now() WHERE id = :id",
                s=novo, id=ocorrencia_id)
    if escolha == "HORAS":
        db.executar(conn, "UPDATE ponto.ocorrencias SET abono_minutos = :m WHERE id = :id", m=minutos, id=ocorrencia_id)
    db.executar(conn, """
        INSERT INTO ponto.ocorrencia_alteracoes (ocorrencia_id, campo, de, para, motivo, usuario_id, usuario_nome)
        VALUES (:id, 'abono', :de, :para, :m, :u, :n)""", id=ocorrencia_id, de=de_rot, para=para_rot,
                 m=motivo[:500], u=quem.usuario_id, n=quem.nome[:120])
    logger.info("Ponto: pedido %d — abono da declaração corrigido de %s para %s por %s", ocorrencia_id, de_rot,
                para_rot, quem.nome)
    return obter(conn, ocorrencia_id, quem)


def listar_decididos(conn: Connection, quem: Quem, *, de: dt.date, ate: dt.date, obra_id: int | None = None,
                     limite: int = 500) -> list[dict]:
    """O HISTÓRICO DAS VALIDAÇÕES (30/11/2026, o dono: "o que foi validado eu não consigo mais ver"): os pedidos
    decididos (aprovados, negados, cancelados) com a decisão entre `de` e `ate`, do mais recente ao mais antigo, no
    alcance de quem olha. `decidido_em` e `decidido_por` dizem quem fechou o pedido."""
    _nomes_das_licencas(conn)
    quando = "COALESCE(oc.dp_em, oc.supervisor_em, oc.atualizado_em, oc.criado_em)"
    sql = (_SQL + f""" WHERE oc.status IN ('APROVADA', 'NEGADA', 'CANCELADA')
                        AND ({quando} AT TIME ZONE 'America/Fortaleza')::date BETWEEN :de AND :ate""")
    params = {"de": de, "ate": ate, "lim": max(1, min(int(limite), 1000))}
    if obra_id:
        sql += " AND (oc.obra_id = :ob OR (oc.obra_id IS NULL AND c.obra_id = :ob))"
        params["ob"] = obra_id
    if quem.colaborador_id is not None:
        sql += " AND oc.colaborador_id = :eu"
        params["eu"] = quem.colaborador_id
    elif quem.obras is not None:
        sql += """ AND (c.obra_id = ANY(:obras) OR EXISTS (
                   SELECT 1 FROM ponto.colaborador_obras co
                    WHERE co.colaborador_id = c.id AND co.obra_id = ANY(:obras)))"""
        params["obras"] = list(quem.obras) or [0]
    sql += f" ORDER BY {quando} DESC, oc.id DESC LIMIT :lim"
    regra = {t: validacao.etapas_do_tipo(conn, t) for t in ETAPAS}
    saida = []
    for o in db.todos(conn, sql, **params):
        j = _para_json(o, quem, regra[o["tipo"]])
        em = o.get("dp_em") or o.get("supervisor_em") or o.get("atualizado_em") or o.get("criado_em")
        j["decidido_em"] = horario.texto(em)
        j["decidido_por"] = (o.get("dp_nome") or o.get("supervisor_nome")
                             or ("quem pediu (cancelou)" if o["status"] == "CANCELADA" else "—"))
        j["pedido_por"] = pedido_por(o["origem"], o["solicitado_por"], o["colaborador_nome"])
        saida.append(j)
    return saida


def listar(conn: Connection, quem: Quem, *, status: str | None = None,
           colaborador_id: int | None = None, limite: int = 300) -> list[dict]:
    _nomes_das_licencas(conn)
    sql, params = _SQL + " WHERE 1 = 1", {"lim": max(1, min(int(limite), 1000))}
    if status == "PENDENTES":
        sql += " AND oc.status IN ('AGUARDANDO_SUPERVISOR', 'AGUARDANDO_DP')"
    elif status:
        sql += " AND oc.status = :st"
        params["st"] = status
    if colaborador_id:
        sql += " AND oc.colaborador_id = :c"
        params["c"] = colaborador_id
    if quem.colaborador_id is not None:
        sql += " AND oc.colaborador_id = :eu"
        params["eu"] = quem.colaborador_id
    elif quem.obras is not None:
        sql += """ AND (c.obra_id = ANY(:obras) OR EXISTS (
                   SELECT 1 FROM ponto.colaborador_obras co
                    WHERE co.colaborador_id = c.id AND co.obra_id = ANY(:obras)))"""
        params["obras"] = list(quem.obras) or [0]
    sql += " ORDER BY oc.id DESC LIMIT :lim"
    saida = []
    regra = {t: validacao.etapas_do_tipo(conn, t) for t in ETAPAS}
    # ⚑ AS OBRAS DE TODA A LISTA NUMA LEITURA SÓ (30/11/2026). Antes, cada
    # ocorrência perguntava as obras da pessoa dela — duas idas ao banco cada,
    # até 2.000 numa abertura da tela de validações. Era a segunda rota mais
    # cara do sistema (14,8 s de média, pela tela de Saúde).
    linhas = db.todos(conn, sql, **params)
    alcance = cadastros.obras_de_varias_pessoas(
        conn, [o["colaborador_id"] for o in linhas if o.get("colaborador_id")])
    for o in linhas:
        j = _para_json(o, quem, regra[o["tipo"]])
        j["pode_decidir"] = (j["etapa_atual"] is not None
                             and _pode_na_etapa(conn, quem, o, j["etapa_atual"],
                                                alcance))
        saida.append(j)
    return saida


# ---------------------------------------------------------------------------
# Decidir
# ---------------------------------------------------------------------------
def _no_aparelho(descricao: str, quem: str) -> str:
    """PURA. "no aparelho …", sem repetir o nome (28/10/2026, o dono: "tá em duplicidade esse texto:
    pedido por no aparelho Pedido por JORDAO (…) — lançado por JORDAO"). O aparelho que ninguém
    renomeou guarda o nome do pedido de aprovação, "Pedido por Fulano (CPF final 123)"."""
    from .dispositivos import PREFIXO_PEDIDO
    d = (descricao or "").strip()
    if d.startswith(PREFIXO_PEDIDO):
        dono = re.sub(r"\s*\(CPF final \d+\)\s*$", "", d[len(PREFIXO_PEDIDO):]).strip()
        if dono and dono.lower() == (quem or "").strip().lower():
            return "no próprio aparelho"
        return f"no aparelho de {dono}" if dono else "no aparelho"
    return f"no aparelho “{d}”" if d else "no aparelho"


def pedido_por(origem: str, solicitado_por: str, colaborador: str = "") -> dict:
    """PURA. Quem fez o pedido, para a tela (21/10/2026: "na tela de validações não
    aparece a pessoa que solicitou o ajuste ou encaminhou um atestado"). O texto
    gravado já diz por onde ("(pelo celular)", "no aparelho X — lançado por Y",
    "(responsável, pelo aplicativo)"); o do ERP ganha "pelo ERP". `propria` diz se
    foi a própria pessoa do pedido."""
    texto = (solicitado_por or "").strip()
    nome, como = texto, ""
    if origem == "APP" and texto.endswith(" (pelo celular)"):
        nome, como = texto[: -len(" (pelo celular)")], "pelo celular"
    elif origem == "APARELHO" and " — no aparelho " in texto:
        nome, _, ap = texto.partition(" — no aparelho ")
        como = _no_aparelho(ap, nome)
    elif origem == "APARELHO" and texto.startswith("no aparelho "):
        # Por outra pessoa, no ponto da obra (app_obra.py): "no aparelho X — lançado por Y".
        lugar, _, quem_lancou = texto.partition(" — lançado por ")
        nome = quem_lancou or "ponto da obra"
        como = _no_aparelho(lugar[len("no aparelho "):], nome)
    elif origem == "GESTAO":
        como = "pelo ERP"
    elif origem == "API":
        como = "por integração"
    propria = bool(colaborador) and nome.strip().lower() == colaborador.strip().lower()
    return {"nome": nome or "—", "como": como, "propria": propria, "texto": texto}


def _etapa_atual(o: dict) -> Optional[str]:
    return {"AGUARDANDO_SUPERVISOR": SUPERVISOR, "AGUARDANDO_DP": DP}.get(o["status"])


def _pode_na_etapa(conn: Connection, quem: Quem, o: dict, etapa: str,
                   alcance: Optional[dict[int, set[int]]] = None) -> bool:
    if quem.colaborador_id is not None:
        return False
    if etapa == DP:
        return quem.dp
    if not quem.supervisor:
        return False
    obra = o.get("obra_id") or o.get("obra_principal_id")
    if quem.alcanca_obra(obra):
        return True
    return pessoa_no_alcance(conn, quem, o["colaborador_id"], alcance)


def decidir(conn: Connection, ocorrencia_id: int, quem: Quem, *, aprovar: bool,
            motivo: str = "", abono: Optional[str] = None, avisar: bool = True) -> dict:
    """Aprova a etapa ou nega o pedido. Negado, avisa a pessoa e quem pediu por ela
    (`core/negativas.py`): no aplicativo sempre; pelo WhatsApp se `avisar` (o padrão)."""
    o = _bruta(conn, ocorrencia_id)
    if not pessoa_no_alcance(conn, quem, o["colaborador_id"]):
        raise NaoEncontrado("pedido não encontrado")
    etapa = _etapa_atual(o)
    if etapa is None:
        raise ErroDeValidacao(f"este pedido já está {o['status'].lower()}", campo="status")
    if not _pode_na_etapa(conn, quem, o, etapa):
        raise ErroDeValidacao("esta etapa é de " + ("quem aprova afastamento (DP)" if etapa == DP
                              else "quem trata o ponto da obra"), campo="etapa")
    competencias.exigir_aberta(conn, o["data_inicio"], o["data_fim"], o.get("dia_trabalhado"))
    if aprovar:   # a compensação pedida antes da trava também não passa na aprovação (01/12/2026)
        competencias.exigir_compensacao_aberta(conn, o["tipo"], o["data_inicio"], o["data_fim"],
                                               o.get("dia_trabalhado"))
        if o["tipo"] == "COMPENSACAO" and o.get("dia_trabalhado") and o.get("subtipo") not in ("HORAS", PERMUTA):
            exigir_dia_de_pagar_livre(conn, int(o["colaborador_id"]), o["data_inicio"], o["dia_trabalhado"])
    campos = ("supervisor_usuario_id", "supervisor_nome", "supervisor_em") if etapa == SUPERVISOR \
        else ("dp_usuario_id", "dp_nome", "dp_em")
    if not aprovar:
        if len((motivo or "").strip()) < 5:
            raise ErroDeValidacao("diga por que o pedido foi negado", campo="motivo")
        db.executar(conn, f"""
            UPDATE ponto.ocorrencias SET status = 'NEGADA', motivo_negativa = :m,
                   {campos[0]} = :u, {campos[1]} = :n, {campos[2]} = now(), atualizado_em = now()
             WHERE id = :id
        """, m=motivo.strip()[:500], u=quem.usuario_id, n=quem.nome[:120], id=ocorrencia_id)
        logger.info("Ponto: pedido %d NEGADO por %s", ocorrencia_id, quem.nome)
        from . import negativas
        try:
            with conn.begin_nested():      # o aviso nunca desfaz a negativa
                aviso = negativas.registrar(conn, o, avisar_whatsapp=avisar, quem_negou=quem.nome)
        except Exception:  # noqa: BLE001
            logger.exception("Ponto: o aviso da negativa do pedido %d falhou", ocorrencia_id)
            aviso = {"whatsapp": [], "sem_telefone": [], "falhou": True}
        return {**obter(conn, ocorrencia_id, quem), "aviso_da_negativa": aviso}

    etapas = validacao.etapas_do_tipo(conn, o["tipo"])
    if etapa in etapas:
        seguinte = etapas[etapas.index(etapa) + 1] if etapas.index(etapa) + 1 < len(etapas) else None
    else:   # a regra mudou com o pedido na fila: depois do encarregado, só o DP, se houver
        seguinte = DP if etapa == SUPERVISOR and DP in etapas else None
    novo_status = STATUS_DA_ETAPA[seguinte] if seguinte else "APROVADA"
    if novo_status == "APROVADA" and e_declaracao(o):
        # Na aprovação final da declaração, quem aprova escolhe o abono.
        escolha = str(abono or "").strip().upper()
        horas = None
        if escolha.startswith("HORAS"):            # "HORAS:150" — 150 minutos
            try:
                horas = int(escolha.split(":", 1)[1])
            except (IndexError, ValueError):
                horas = None
            if not horas or not 0 < horas <= 24 * 60:
                raise ErroDeValidacao("diga quantas horas da declaração são abonadas (ex.: 2:30)", campo="abono")
            if not db.tem_coluna(conn, "ocorrencias", "abono_minutos"):
                raise ErroDeValidacao("aplique as atualizações do ponto (migração 020) antes", campo="abono")
            escolha = "HORAS"
        if escolha not in DECLARACAO_ABONO:
            raise ErroDeValidacao("declaração de comparecimento: diga se abona o dia todo, só o período "
                                  "declarado, uma quantidade de horas ou nada", campo="abono")
        db.executar(conn, "UPDATE ponto.ocorrencias SET subtipo = :s WHERE id = :id",
                    s=DECLARACAO_ABONO[escolha], id=ocorrencia_id)
        if horas:
            db.executar(conn, "UPDATE ponto.ocorrencias SET abono_minutos = :m WHERE id = :id", m=horas, id=ocorrencia_id)
    db.executar(conn, f"""
        UPDATE ponto.ocorrencias SET status = :s, {campos[0]} = :u, {campos[1]} = :n,
               {campos[2]} = now(), atualizado_em = now() WHERE id = :id
    """, s=novo_status, u=quem.usuario_id, n=quem.nome[:120], id=ocorrencia_id)
    if novo_status == "APROVADA":
        _aplicar(conn, _bruta(conn, ocorrencia_id), quem)
    logger.info("Ponto: pedido %d etapa %s aprovada por %s → %s", ocorrencia_id, etapa,
                quem.nome, novo_status)
    return obter(conn, ocorrencia_id, quem)


def _aplicar(conn: Connection, o: dict, quem: Quem) -> None:
    """O que muda no mundo quando o pedido termina aprovado."""
    # O TERMO DE COMPENSAÇÃO (23/11/2026, termo_compensacao.py): a compensação de dia aprovada vale já; o termo
    # vem depois, como pendência de assinatura. Aqui só se anota quem precisa — o termo é aberto depois que a
    # requisição grava tudo (`depois_da_requisicao`), para o recesso de quatro folgas virar UM termo.
    if o["tipo"] == "COMPENSACAO":
        anotar_termo_de_compensacao(int(o["colaborador_id"]))
    # ⚑ ATESTADO QUE PASSA DE 15 DIAS ABRE O AFASTAMENTO (15/11/2026).
    #
    # Decisão do dono, escolhendo entre abrir sozinho, sempre manual e sempre
    # automático: *"acima de 15 dias, o sistema abre sozinho."* Os primeiros 15
    # dias são da empresa; do 16º em diante o benefício é do INSS, e aí deixa
    # de ser abono de falta e passa a ser afastamento.
    #
    # Fica ANTES do resto e dentro de um `try`: a regra é um acréscimo, e um
    # defeito nela não pode desfazer a aprovação do atestado — o atestado já
    # está certo, e a pessoa precisa dele abonado hoje. Ver
    # `core/afastamento_longo.py` para a conta e o porquê de o afastamento
    # nascer AGUARDANDO O DP, e não aprovado.
    if o["tipo"] == "ATESTADO":
        from . import afastamento_longo
        try:
            with conn.begin_nested():
                afastamento_longo.conferir(conn, o, quem_nome=quem.nome)
        except Exception:  # noqa: BLE001
            logger.exception("Ponto: a conferência dos 15 dias do atestado %s "
                             "falhou — o atestado segue aprovado", o.get("id"))
    if o["tipo"] == "COMPENSACAO" and o.get("subtipo") == PERMUTA:
        _aplicar_permuta(conn, o, quem)
    elif o["tipo"] == "AJUSTE_BATIDA":
        m = marcacoes.registrar_ajustada(conn, colaborador_id=o["colaborador_id"],
                                         obra_id=o["obra_id"], momento=o["horario"],
                                         dia=(o["data_inicio"] if o.get("subtipo") == escalas.SUBTIPO_TURNO_SEGUIDO else None),
                                         ocorrencia_id=o["id"], aprovado_por=quem.nome,
                                         motivo=(f"{MOTIVO_LOTE} (pedido nº {o['id']}): {(o.get('descricao') or '')[:120]}"
                                                 if o.get("subtipo") == SUBTIPO_LOTE else None))
        db.executar(conn, "UPDATE ponto.ocorrencias SET marcacao_gerada_id = :m WHERE id = :id",
                    m=m["id"], id=o["id"])
    elif o["tipo"] == "FOLGA_BANCO":
        vig = escalas.EscalasDaPessoa(conn, o["colaborador_id"])
        previsto = 0
        dia = o["data_inicio"]
        while dia <= o["data_fim"]:
            esc, _ = vig.no_dia(dia)
            if esc is not None:
                previsto += sum(s - e for e, s in esc.periodos(dia))
            dia += dt.timedelta(days=1)
        if previsto:
            banco.lancar(conn, o["colaborador_id"], data=o["data_inicio"], minutos=-previsto,
                         tipo="FOLGA", descricao=f"folga aprovada (pedido nº {o['id']})",
                         usuario_id=quem.usuario_id, usuario_nome=quem.nome,
                         ocorrencia_id=o["id"])


def anotar_termo_de_compensacao(colaborador_id: int) -> None:
    """Fora de uma requisição (um script, um teste do núcleo), não faz nada — aí chama-se
    `termo_compensacao.sincronizar` direto."""
    try:
        from flask import g, has_request_context
    except ImportError:  # pragma: no cover
        return
    if has_request_context():
        if not hasattr(g, "ponto_termos_de_compensacao"):
            g.ponto_termos_de_compensacao = set()
        g.ponto_termos_de_compensacao.add(int(colaborador_id))


def depois_da_requisicao(resposta):
    """Registrada no app (routes.py): depois que a requisição gravou, abre os termos de compensação anotados."""
    try:
        from flask import g
        ids = getattr(g, "ponto_termos_de_compensacao", None)
        if ids and resposta.status_code < 400:
            from . import termo_compensacao
            termo_compensacao.sincronizar(sorted(ids))
            g.ponto_termos_de_compensacao = set()
    except Exception:  # noqa: BLE001 — nunca derruba a resposta
        logger.exception("Ponto: falha ao abrir o termo de compensação depois da requisição")
    return resposta


# O DIA DE PAGAR NÃO PODE SER UM DIA DE TRABALHO NORMAL (01/12/2026, o dono, numa folga de quinta paga com outra
# quinta: "como é que se compensa um dia de escala normal? Não tem como, né? O sistema já deveria impedir"). A folga
# se paga com as horas trabalhadas ACIMA da jornada do dia de pagar: num dia normal, a jornada já é devida — só os
# minutos a mais contavam (cobriu 0h01 de 9h00) e o resto virava FALTA no dia de pagar, com a pessoa tendo
# trabalhado o dia inteiro. Recusa quando o dia de pagar prevê, pela escala, tanto ou mais que o dia de folga (o
# sábado de meio expediente ainda paga uma folga de dia inteiro com as horas além das dele).
def exigir_dia_de_pagar_livre(conn: Connection, colaborador_id: int, folga: dt.date, trabalhado: dt.date) -> None:
    from . import escalas, espelho
    # o 12x36 fica de fora: o ciclo automático sai das batidas, e a noite trabalhada no lugar do colega (a troca de
    # plantão lançada como compensação) aparece como dia "dele" até a compensação existir
    esc, _ = escalas.EscalasDaPessoa(conn, int(colaborador_id)).no_dia(trabalhado)
    if esc is not None and esc.tipo == "CICLO_12X36":
        return
    dias = {d["data"]: d for d in espelho.montar(conn, int(colaborador_id), min(folga, trabalhado),
                                                  max(folga, trabalhado))["dias"]}
    prev_pagar = int((dias.get(trabalhado.isoformat()) or {}).get("previsto") or 0)
    prev_folga = int((dias.get(folga.isoformat()) or {}).get("previsto") or 0)
    if prev_pagar and prev_pagar >= prev_folga:
        raise ErroDeValidacao(
            f"{trabalhado:%d/%m} é dia de trabalho normal pela escala ({prev_pagar // 60}h{prev_pagar % 60:02d}): as horas "
            "desse dia já são devidas e não pagam a folga — escolha um dia de descanso (sábado, domingo, folga). "
            "Para horas a mais num dia que paguem horas a menos de outro, use a “Compensação de horas”",
            campo="dia_trabalhado")


def cancelar_compensacao(conn: Connection, ocorrencia_id: int, quem: Quem, motivo: str) -> dict:
    """O DP CANCELA UMA COMPENSAÇÃO JÁ APROVADA (23/11/2026, o dono: "se houver algum problema, alguma discordância,
    o DP vai fazer contato (…) vai poder cancelar aquele lançamento"). Só compensação de dia, só o DP, com o mês
    aberto e com o porquê. A folga volta a ser julgada pela batida (sem batida, falta) e o termo aberto dela é
    cancelado junto (termo_compensacao.sincronizar)."""
    if not quem.dp:
        raise ErroDeValidacao("só o DP cancela uma compensação aprovada", campo="status")
    o = _bruta(conn, ocorrencia_id)
    if not pessoa_no_alcance(conn, quem, o["colaborador_id"]):
        raise NaoEncontrado("pedido não encontrado")
    if o["tipo"] != "COMPENSACAO" or o["status"] != "APROVADA":
        raise ErroDeValidacao("só uma compensação aprovada se cancela por aqui", campo="status")
    if len((motivo or "").strip()) < 5:
        raise ErroDeValidacao("diga por que a compensação foi cancelada", campo="motivo")
    competencias.exigir_aberta(conn, o["data_inicio"], o["data_fim"], o.get("dia_trabalhado"))
    db.executar(conn, """UPDATE ponto.ocorrencias SET status = 'CANCELADA', motivo_negativa = :m,
                                dp_usuario_id = :u, dp_nome = :n, atualizado_em = now() WHERE id = :id""",
                m=("CANCELADA PELO DP: " + motivo.strip())[:500], u=quem.usuario_id, n=quem.nome[:120],
                id=ocorrencia_id)
    logger.info("Ponto: compensação %d CANCELADA por %s", ocorrencia_id, quem.nome)
    anotar_termo_de_compensacao(int(o["colaborador_id"]))
    return obter(conn, ocorrencia_id, quem)


# A PESSOA VOLTOU ANTES DO FIM DO ATESTADO (15/12/2026, o dono: "uma pessoa estava de atestado e veio trabalhar").
# O DP diz o dia em que ela voltou: o atestado passa a terminar na véspera, e os dias dali em diante voltam a ser
# julgados pelo ponto — trabalho, extra, feriado trabalhado, falta. Voltou no PRIMEIRO dia (o atestado lançado
# errado, ou sem dia nenhum de ausência), o pedido inteiro é cancelado. Só atestado e afastamento: férias e licença
# da lei não se interrompem assim. Mês fechado não muda; o que era, o que ficou, quem e por quê ficam no pedido.
TIPOS_QUE_ENCERRAM_ANTES = ("ATESTADO", "AFASTAMENTO")


def pode_encerrar_antes(o: dict) -> bool:
    """PURA. O pedido aprovado que o DP pode encerrar antes do fim."""
    return (o.get("tipo") in TIPOS_QUE_ENCERRAM_ANTES and o.get("status") == "APROVADA"
            and not str(o.get("subtipo") or "").startswith("DECL"))


def primeiro_dia_com_batida(conn: Connection, o: dict) -> Optional[dt.date]:
    """O primeiro dia do período em que a pessoa bateu — a sugestão do "voltou em"."""
    r = db.um(conn, """
        SELECT min(data_referencia) AS d FROM ponto.marcacoes
         WHERE colaborador_id = :c AND status <> 'REJEITADA' AND data_referencia BETWEEN :i AND :f""",
              c=int(o["colaborador_id"]), i=o["data_inicio"], f=o["data_fim"])
    return r["d"] if r else None


def encerrar_antes(conn: Connection, ocorrencia_id: int, quem: Quem, *, voltou_em, motivo: str) -> dict:
    if not quem.dp:
        raise ErroDeValidacao("só o DP encerra um atestado antes do fim", campo="status")
    if not db.tem_coluna(conn, "ocorrencia_alteracoes", "campo"):
        raise ErroDeValidacao("aplique as atualizações do ponto (migração 016) antes")
    o = _bruta(conn, ocorrencia_id)
    if not pessoa_no_alcance(conn, quem, o["colaborador_id"]):
        raise NaoEncontrado("pedido não encontrado")
    if not pode_encerrar_antes(o):
        raise ErroDeValidacao("só um atestado ou afastamento aprovado se encerra antes por aqui", campo="status")
    volta = _data(voltou_em, "voltou_em")
    if not o["data_inicio"] <= volta <= o["data_fim"]:
        raise ErroDeValidacao(f"o dia da volta tem de estar dentro do período ({o['data_inicio']:%d/%m} a "
                              f"{o['data_fim']:%d/%m})", campo="voltou_em")
    motivo = " ".join(str(motivo or "").split())
    if len(motivo) < MOTIVO_MINIMO_TROCA:
        raise ErroDeValidacao("diga por que o atestado está sendo encerrado (ao menos 10 letras)", campo="motivo")
    competencias.exigir_aberta(conn, volta, o["data_fim"])
    de = f"{o['data_inicio']:%d/%m/%Y} a {o['data_fim']:%d/%m/%Y}"
    if volta == o["data_inicio"]:
        para = "cancelado — voltou no primeiro dia"
        db.executar(conn, """UPDATE ponto.ocorrencias SET status = 'CANCELADA', motivo_negativa = :m,
                                    atualizado_em = now() WHERE id = :id""",
                    m=("ENCERRADO PELO DP — voltou no primeiro dia: " + motivo)[:500], id=ocorrencia_id)
    else:
        fim = volta - dt.timedelta(days=1)
        para = f"{o['data_inicio']:%d/%m/%Y} a {fim:%d/%m/%Y} (voltou em {volta:%d/%m/%Y})"
        db.executar(conn, "UPDATE ponto.ocorrencias SET data_fim = :f, atualizado_em = now() WHERE id = :id",
                    f=fim, id=ocorrencia_id)
    db.executar(conn, """
        INSERT INTO ponto.ocorrencia_alteracoes (ocorrencia_id, campo, de, para, motivo, usuario_id, usuario_nome)
        VALUES (:id, 'período', :de, :para, :m, :u, :n)""", id=ocorrencia_id, de=de, para=para,
                 m=motivo[:500], u=quem.usuario_id, n=quem.nome[:120])
    logger.info("Ponto: pedido %d (%s) encerrado antes por %s — %s", ocorrencia_id, o["tipo"], quem.nome, para)
    j = obter(conn, ocorrencia_id, quem)
    # o afastamento que este atestado abriu sozinho (afastamento_longo.py) pode não caber mais: fica o aviso
    aberto = db.um(conn, """
        SELECT id FROM ponto.ocorrencias
         WHERE tipo = 'AFASTAMENTO' AND colaborador_id = :c AND status NOT IN ('NEGADA', 'CANCELADA')
           AND solicitado_por = :por LIMIT 1""", c=int(o["colaborador_id"]), por=f"sistema (atestado nº {o['id']})")
    j["aviso_afastamento"] = (f"Este atestado tinha aberto o afastamento nº {aberto['id']} (mais de 15 dias). "
                              "Confira se ele ainda cabe." if aberto else "")
    return j


def cancelar(conn: Connection, ocorrencia_id: int, quem: Quem) -> dict:
    """Quem pediu desiste — enquanto ninguém decidiu a primeira etapa."""
    o = _bruta(conn, ocorrencia_id)
    if not pessoa_no_alcance(conn, quem, o["colaborador_id"]):
        raise NaoEncontrado("pedido não encontrado")
    if o["status"] not in ("AGUARDANDO_SUPERVISOR", "AGUARDANDO_DP") or \
            o.get("supervisor_em") or o.get("dp_em"):
        raise ErroDeValidacao("este pedido já foi decidido e não pode ser cancelado", campo="status")
    db.executar(conn, "UPDATE ponto.ocorrencias SET status = 'CANCELADA', atualizado_em = now() "
                      "WHERE id = :id", id=ocorrencia_id)
    return obter(conn, ocorrencia_id, quem)


def corrigir_leitura(conn: Connection, ocorrencia_id: int, quem: Quem, dados: dict) -> dict:
    """O DP confere o que a leitura do atestado preencheu (CID, médico, CRM, dias)."""
    if not quem.dp:
        raise NaoEncontrado("pedido não encontrado")
    o = _bruta(conn, ocorrencia_id)
    if o["status"] != "AGUARDANDO_DP":
        raise ErroDeValidacao("só dá para corrigir enquanto o pedido espera o DP", campo="status")
    inicio = _data(dados.get("data_inicio") or o["data_inicio"], "data_inicio")
    fim = _data(dados.get("data_fim") or o["data_fim"], "data_fim")
    if fim < inicio:
        raise ErroDeValidacao("a data final é antes da inicial", campo="data_fim")
    competencias.exigir_aberta(conn, inicio, fim)
    db.executar(conn, """
        UPDATE ponto.ocorrencias SET data_inicio = :i, data_fim = :f, cid = :cid, medico = :m,
               crm = :crm, atualizado_em = now() WHERE id = :id
    """, i=inicio, f=fim, cid=(str(dados.get("cid") or "").strip()[:20] or None),
         m=(str(dados.get("medico") or "").strip()[:120] or None),
         crm=(str(dados.get("crm") or "").strip()[:30] or None), id=ocorrencia_id)
    return obter(conn, ocorrencia_id, quem)
