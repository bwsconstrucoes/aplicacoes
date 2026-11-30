# -*- coding: utf-8 -*-
"""
Obras e pessoas PARA O PONTO — lidas do ERP, afinadas aqui.

O cadastro é do ERP (`public.obras`, `public.colaboradores`); o ponto guarda só
o que o ERP não tem (`ponto.obra_config`, `ponto.colaborador_config`,
`ponto.colaborador_obras`). Este módulo junta as duas metades num dicionário só,
para o resto do ponto nunca precisar saber de onde veio cada campo.

Pessoa sem linha em `colaborador_config` bate ponto com os padrões (jornada
PADRAO_4, ativa). Obra sem linha em `obra_config` usa o raio padrão (200 m).
"""
from __future__ import annotations

from typing import Optional

from sqlalchemy.engine import Connection

from app.apps.erp.core.cadastros.validadores import cpf_valido, somente_digitos

from .. import db
from ..erros import ErroDeValidacao
from ..horario import JORNADA_PADRAO, JORNADAS

RAIO_PADRAO_METROS = 200

_SQL_COLABORADOR = """
    SELECT c.id, {nome} AS nome, c.cpf, c.matricula, {obra_id} AS obra_id, {situacao} AS situacao,
           {admissao} AS admissao, {demissao} AS demissao, {telefone} AS telefone,
           COALESCE(pc.tipo_jornada, :jornada_padrao) AS tipo_jornada,
           pc.centro_custo, pc.foto_cadastral_id,
           COALESCE(pc.regime_banco, 'SEM_BANCO') AS regime_banco, pc.banco_inicio,
           pc.acordo_documento_id,
           (COALESCE(pc.ativo, TRUE) AND ({nao_bate}) IS NULL) AS ativo_no_ponto, {nao_bate} AS nao_bate_motivo,
           {nao_bate_planilha} AS nao_bate_planilha, {excecao},
           (pc.colaborador_id IS NOT NULL) AS tem_config,
           o.codigo AS obra_codigo, o.nome AS obra_nome, {funcao} AS funcao,
           {no_registro} AS no_registro, {fase} AS fase_registro,
           {bate_no_celular} AS bate_no_celular,
           {pede_no_celular} AS pede_no_celular, {administrativo_obra} AS administrativo_obra,
           {faz_ronda} AS faz_ronda, {inativo}, {tipo_cadastro} AS tipo_cadastro
      FROM public.colaboradores c
      {join}
      LEFT JOIN ponto.colaborador_config pc ON pc.colaborador_id = c.id
      LEFT JOIN public.obras o ON o.id = {obra_id}
      LEFT JOIN public.funcoes f ON f.id = c.funcao_id
"""
# O cadastro do ERP puro. Com o Registro de Colaboradores como base (registro.py),
# os mesmos campos vêm de lá quando a pessoa está nele.
# ⚑ O INÍCIO DO CONTRATO É A MENOR DAS DUAS DATAS, e isto alinha o caminho do
# ERP com o do Registro de Colaboradores, que já fazia assim (`registro.py`,
# linha do `LEAST`). O diarista COMEÇA A TRABALHAR antes de a carteira ser
# assinada: `data_inicio` é o primeiro dia na obra, `admissao` é o dia do
# registro, e elas podem ser semanas diferentes.
#
# POR QUE ISSO IMPORTA AGORA (10/11/2026). O dono: *"eu não quero que a
# conferência impacte no ponto, porque eu quero que a pessoa cadastre e a
# partir daquele dia já consiga bater ponto no ato do cadastro (…) quem diz
# que é para admitir ou não é a obra. A obra pediu, libera."*
#
# Sem o LEAST, bastava o DP ajustar a data de admissão para a frente — que é
# justamente a ponderação dele, *"se o dia da assinatura vai ser aquele mesmo
# ou um pouquinho mais na frente"* — para alguém que vinha batendo ponto
# PARAR DE BATER, sem ninguém entender por quê. O trabalho já aconteceu; mudar
# a data do papel não pode apagar o direito de registrar o dia.
#
# `LEAST` ignora vazio no Postgres: só uma data preenchida continua valendo, e
# nenhuma das duas não trava nada.
# ---------------------------------------------------------------------------
# QUEM NÃO BATE PONTO, PELO TIPO DE CONTRATO — 16/11/2026
#
# Até aqui, usando o cadastro do ERP como base, `nao_bate` era NULL: NINGUÉM
# ficava de fora. A regra existia só no caminho da planilha
# (`registro.nao_bate_sql`), lendo a coluna "tipo" do Registro de
# Colaboradores. Resultado prático: o dia em que a base virasse ERP, PJ e
# pró-labore passariam a bater ponto — e ponto de PJ é exatamente o registro
# que não se quer ter, porque parece vínculo de emprego.
#
# O dono ditou a regra em 16/11/2026, ao decidir cortar o vínculo com a
# planilha: *"quando é prestador de serviço, quem é que bate ponto? É o
# autônomo RPA e o autônomo mensalista. Os demais não batem ponto (…) PJ não
# bate ponto, pró-labore não bate ponto, estagiário bate ponto, jovem aprendiz
# bate ponto."*
#
# A lista inteira dos nove tipos do cadastro, para não sobrar dúvida:
#
#   BATEM      CLT (determinado e indeterminado), Temporário, Autônomo RPA,
#              Autônomo mensalista, Jovem aprendiz, Estágio
#   NÃO BATEM  PJ, Pró-labore
#
# ⚑ E A OBRA ESCRUSSAS CONTINUA FORA, como no caminho da planilha: é obra que
# não bate ponto, independentemente do contrato de quem está nela.
#
# ⚑ A EXCEÇÃO DO DP CONTINUA VALENDO POR CIMA DISTO (migração 025): quem for
# marcado como exceção bate, mesmo sendo PJ. Era assim com a planilha e
# continua sendo — a regra automática não tira a decisão de ninguém.
TIPOS_CONTRATO_SEM_PONTO = ("PJ", "PRO_LABORE")


def _nao_bate_do_erp() -> str:
    """O motivo de a pessoa não bater ponto, lido do cadastro do ERP."""
    tipos = ", ".join(repr(t) for t in TIPOS_CONTRATO_SEM_PONTO)
    obras = ", ".join(repr(o.upper()) for o in _OBRAS_SEM_PONTO)
    return (
        "CASE"
        f" WHEN upper(btrim(COALESCE(c.tipo_contrato, ''))) IN ({tipos})"
        "  THEN 'o tipo de contrato no cadastro é “' || btrim(c.tipo_contrato) ||"
        "       '” — PJ e pró-labore não batem ponto'"
        f" WHEN upper(btrim(COALESCE(o.codigo, ''))) IN ({obras})"
        "  THEN 'a obra no cadastro é “' || btrim(o.codigo) ||"
        "       '” — quem está nela não bate ponto'"
        " ELSE NULL END")


_OBRAS_SEM_PONTO = ("ESCRUSSAS",)


def _tem_tipo_contrato(conn: Connection) -> bool:
    """A coluna existe em `public.colaboradores`?

    `db.tem_coluna` olha o esquema do ponto; esta olha o do ERP. Existe para
    um banco atrás da migração não derrubar o ponto inteiro: sem a coluna,
    ninguém fica de fora e o ponto segue — que é o desfecho seguro, porque o
    erro aqui é alguém bater quando não devia, não alguém ficar impedido.
    """
    return db.um(conn, """SELECT 1 AS x FROM information_schema.columns
                           WHERE table_schema = 'public'
                             AND table_name = 'colaboradores'
                             AND column_name = 'tipo_contrato'""") is not None

# ⚑ A SITUAÇÃO PELA BASE DO ERP PERGUNTA A DATA, NÃO SÓ A CAIXINHA (17/11/2026)
#
# Ele, no dia em que a base do ponto virou o cadastro do ERP: *"pessoas que
# estavam com último dia trabalhado mesmo depois de hoje e estavam na fase
# Solicitações DP, quando ativei o cadastro do ERP foram considerados
# desligados."*
#
# Era verdade, e o estrago é dos piores: **quem cumpre aviso prévio parou de
# conseguir bater ponto**. Essa gente trabalha, e a jornada dela é registro
# legal do REP-P — não pode ter buraco.
#
# A causa estava no ERP, que gravava "DESLIGADO" ao ver que EXISTIA data de
# saída, sem olhar se ela havia chegado (consertado em
# `erp/core/cadastros/pessoas.py`, `ja_saiu`). Mas o ponto tinha a sua parte:
# com a planilha como base ele PERGUNTAVA a data (`r.data_saida < hoje`, logo
# abaixo em `registro.trechos_sql`) e com o ERP ele apenas **acreditava na
# caixinha**. Duas bases respondendo diferente à mesma pergunta.
#
# Agora as duas perguntam igual. Isso tem três efeitos que valem mais que o
# conserto em si:
#   · quem está em aviso prévio volta a bater **hoje**, sem mexer em dado;
#   · no dia da saída a pessoa sai do ponto **sozinha** — ninguém precisa
#     apertar nada, e nenhuma rotina precisa rodar na hora certa;
#   · o bloqueio automático do celular (`desligamentos.py`) passa a cair no dia
#     certo, nem antes nem depois.
#
# ⚠️ A régua é `<` hoje, igual à da planilha, e é de propósito: **a pessoa
# trabalha o último dia**. Saída marcada para hoje bate ponto hoje.
#
# ⚑ O ÚLTIMO DIA TRABALHADO (30/11/2026): o fim do TRABALHO é o último dia trabalhado do cadastro (`ultimo_dia`),
# quando ele vem antes da data de saída. A data de saída do aviso projeta os dias indenizados (o proporcional, e
# os 7 dias de folga no fim do aviso, CLT art. 488) — dias em que ninguém trabalha, e que o ponto contava como falta.
# `LEAST` ignora o nulo: sem último dia, vale a saída, como antes.
_FIM_DO_TRABALHO = "LEAST(c.demissao, c.ultimo_dia)"
_SITUACAO_DO_ERP = f"""CASE
    WHEN {_FIM_DO_TRABALHO} IS NOT NULL AND {_FIM_DO_TRABALHO} < CURRENT_DATE THEN 'DESLIGADO'
    WHEN c.situacao = 'DESLIGADO' AND c.demissao IS NOT NULL THEN 'ATIVO'
    ELSE c.situacao END"""

_DO_ERP = {"nome": "c.nome", "obra_id": "c.obra_id", "situacao": _SITUACAO_DO_ERP,
           "admissao": "LEAST(c.data_inicio, c.admissao)",
           "demissao": _FIM_DO_TRABALHO, "telefone": "c.telefone",
           "funcao": "f.nome", "no_registro": "NULL::boolean", "fase": "NULL::text", "join": "",
           "nao_bate": None, "tipo_cadastro": "c.tipo_contrato"}
_SEM_EXCECAO = ("FALSE AS bate_por_excecao, NULL::text AS excecao_motivo, NULL::text AS excecao_por, "
                "NULL::timestamptz AS excecao_em")


def _trechos_colaborador(conn: Connection) -> dict:
    from . import registro
    trechos = dict(registro.trechos_sql(conn) or _DO_ERP)
    # Base ERP: a regra de quem não bate sai do tipo de contrato do cadastro.
    # Só é montada aqui porque depende de a coluna existir no banco — um banco
    # atrás da migração não pode derrubar o ponto inteiro.
    if trechos.get("nao_bate") is None:
        trechos["nao_bate"] = (_nao_bate_do_erp() if _tem_tipo_contrato(conn)
                               else "NULL::text")
    # A pessoa de teste (modo de teste, ensaio.py) bate como ativa mesmo fora
    # do Registro de Colaboradores.
    if db.tem_coluna(conn, "colaborador_config", "ensaio"):
        trechos["situacao"] = (f"CASE WHEN COALESCE(pc.ensaio, FALSE) AND c.situacao = 'ATIVO' THEN 'ATIVO' "
                               f"ELSE ({trechos['situacao']}) END")
        # … e mesmo que a planilha diga que ela não bate (31/10/2026, o dono, Pró-labore, testando o aplicativo
        # com ele mesmo: "ele tá bloqueando pq meu cadastro é de Prolabore"). Só a pessoa de teste; as horas
        # continuam fora das contas de CTPS (`relatorios.conta_horas`).
        trechos["nao_bate"] = f"CASE WHEN COALESCE(pc.ensaio, FALSE) THEN NULL::text ELSE ({trechos['nao_bate']}) END"
    # O VÍNCULO NA BASE ERP (25/11/2026, o dono: "só aparece falta de 8 pessoas (…) horas extras, pouquíssimas").
    # Com a planilha, o "Tipo" vinha "CTPS"; com o cadastro do ERP como base (desde 17/11), vinha o TIPO DE CONTRATO
    # ("CLT_INDETERMINADO"…) — e `relatorios.conta_horas`, que só aceitava "CTPS", tirava todo mundo de carteira dos
    # relatórios e do fechamento. Agora vem o VÍNCULO do cadastro (CTPS / PRESTADOR) e, sem ele, o tipo de contrato.
    if trechos.get("tipo_cadastro") == "c.tipo_contrato" and _tem_tipo_contrato(conn) and db.um(
            conn, """SELECT 1 AS x FROM information_schema.columns WHERE table_schema = 'public'
                      AND table_name = 'colaboradores' AND column_name = 'vinculo'"""):
        trechos["tipo_cadastro"] = "COALESCE(NULLIF(btrim(c.vinculo), ''), NULLIF(btrim(c.tipo_contrato), ''))"
    # O que a planilha diz, mesmo quando uma exceção passa por cima — a janela da pessoa mostra os dois.
    trechos["nao_bate_planilha"] = trechos["nao_bate"]
    # BATE PONTO POR EXCEÇÃO (31/10/2026, migração 025; o dono: "são exatamente as regras da planilha que eu quero
    # flexibilizar"): marcada pelo DP, passa por cima do PJ, do pró-labore e da obra sem ponto. Não mexe na situação
    # (o desligado e o afastado continuam fora) nem em "conta horas" (o prestador continua fora das contas da folha).
    if db.tem_coluna(conn, "colaborador_config", "excecao_planilha"):
        trechos["nao_bate"] = (f"CASE WHEN COALESCE(pc.excecao_planilha, FALSE) THEN NULL::text "
                               f"ELSE ({trechos['nao_bate']}) END")
    return trechos


def _sql_colaborador(conn: Connection) -> str:
    trechos = _trechos_colaborador(conn)
    bate = ("COALESCE(pc.bate_no_celular, FALSE)" if db.tem_coluna(conn, "colaborador_config", "bate_no_celular")
            else "NULL::boolean")
    # Os papéis no aplicativo (migração 008, core/papeis.py): sem a coluna, FALSO.
    papeis = {c: (f"COALESCE(pc.{c}, FALSE)" if db.tem_coluna(conn, "colaborador_config", c) else "FALSE")
              for c in ("pede_no_celular", "administrativo_obra", "faz_ronda")}
    # O porquê do "não bate ponto" marcado à mão (migração 018): sem a coluna, vazio.
    inativo = ("pc.inativo_motivo, pc.inativo_por, pc.inativo_em" if db.tem_coluna(conn, "colaborador_config", "inativo_motivo")
               else "NULL::text AS inativo_motivo, NULL::text AS inativo_por, NULL::timestamptz AS inativo_em")
    excecao = ("COALESCE(pc.excecao_planilha, FALSE) AS bate_por_excecao, pc.excecao_motivo, pc.excecao_por, pc.excecao_em"
               if db.tem_coluna(conn, "colaborador_config", "excecao_planilha") else _SEM_EXCECAO)
    return _SQL_COLABORADOR.format(**trechos, bate_no_celular=bate, inativo=inativo, excecao=excecao, **papeis)


def _expr(conn: Connection, campo: str) -> str:
    return _trechos_colaborador(conn)[campo]


# O SELECT da obra vira uma subconsulta com o apelido `o`: quem acrescenta
# " WHERE o.id = :id" filtra pelos campos JÁ resolvidos (status e coordenada da
# planilha C. Diários, quando ela é a base — `base_obras.py`).
_SQL_OBRA_DENTRO = """
    SELECT o.id, o.codigo, {nome} AS nome, {status} AS status, {municipio} AS municipio, {uf} AS uf,
           {latitude} AS latitude, {longitude} AS longitude,
           {origem_coordenada} AS origem_coordenada, {status_planilha} AS status_planilha,
           COALESCE(oc.raio_metros, :raio_padrao) AS raio_metros,
           oc.centro_custo,
           COALESCE(oc.ativo, TRUE) AS ativo_no_ponto,
           (oc.obra_id IS NOT NULL) AS tem_config
      FROM public.obras o
      LEFT JOIN ponto.obra_config oc ON oc.obra_id = o.id
      {join}
"""
_OBRA_DO_ERP = {"nome": "o.nome", "status": "o.status", "latitude": "o.latitude",
                "longitude": "o.longitude",
                "origem_coordenada": "CASE WHEN o.latitude IS NOT NULL THEN 'ERP' END",
                "status_planilha": "NULL::text", "join": "", "uf": "o.uf", "municipio": "o.municipio"}


def _sql_obra(conn: Connection) -> str:
    from . import base_obras
    trechos = dict(base_obras.trechos_sql(conn) or _OBRA_DO_ERP)
    # A obra de teste (modo de teste, ensaio.py) vale no ponto em qualquer base.
    if db.tem_coluna(conn, "obra_config", "ensaio"):
        trechos["status"] = f"CASE WHEN COALESCE(oc.ensaio, FALSE) THEN 'ATIVA' ELSE ({trechos['status']}) END"
    return "SELECT * FROM (" + _SQL_OBRA_DENTRO.format(**trechos) + ") o"


def normalizar_cpf(cpf) -> str:
    """Só dígitos, validado. Levanta ErroDeValidacao se não for CPF."""
    digitos = somente_digitos(str(cpf or ""))
    if not cpf_valido(digitos):
        raise ErroDeValidacao("CPF inválido", campo="cpf")
    return digitos


def validar_jornada(tipo: str | None) -> str:
    valor = (tipo or JORNADA_PADRAO).strip().upper()
    if valor not in JORNADAS:
        raise ErroDeValidacao(
            f"tipo de jornada desconhecido: {tipo!r} (use {', '.join(JORNADAS)})",
            campo="tipo_jornada")
    return valor


# ---------------------------------------------------------------------------
# Pessoas
# ---------------------------------------------------------------------------
def colaborador_por_cpf(conn: Connection, cpf: str) -> Optional[dict]:
    """A pessoa pelo CPF (só dígitos). O ERP guarda o CPF só com dígitos; a
    comparação tira a máscara dos dois lados por garantia."""
    return db.um(conn, _sql_colaborador(conn) +
                 " WHERE regexp_replace(c.cpf, '\\D', '', 'g') = :cpf",
                 cpf=somente_digitos(cpf), jornada_padrao=JORNADA_PADRAO)


def colaboradores_por_ids(conn: Connection, ids) -> dict[int, dict]:
    """Várias pessoas numa consulta só (24/11/2026: a lista sem internet do aparelho fazia uma por pessoa)."""
    ids = sorted({int(i) for i in ids or []})
    if not ids:
        return {}
    return {int(p["id"]): p for p in db.todos(conn, _sql_colaborador(conn) + " WHERE c.id = ANY(:ids)",
                                              ids=ids, jornada_padrao=JORNADA_PADRAO)}


def colaborador_por_id(conn: Connection, colaborador_id: int) -> Optional[dict]:
    return db.um(conn, _sql_colaborador(conn) + " WHERE c.id = :id",
                 id=colaborador_id, jornada_padrao=JORNADA_PADRAO)


def obras_da_pessoa(conn: Connection, colaborador_id: int) -> set[int]:
    """A principal (do ERP) mais as adicionais (do ponto)."""
    linhas = db.todos(conn, """
        SELECT obra_id FROM ponto.colaborador_obras WHERE colaborador_id = :id
    """, id=colaborador_id)
    obras = {int(l["obra_id"]) for l in linhas}
    p = colaborador_por_id(conn, colaborador_id)          # a principal: do Registro, ou do ERP
    if p and p.get("obra_id"):
        obras.add(int(p["obra_id"]))
    return obras


def obras_de_varias_pessoas(conn: Connection,
                            ids: list[int]) -> dict[int, set[int]]:
    """O mesmo que `obras_da_pessoa`, para MUITA gente, em duas consultas.

    ⚑ POR QUE EXISTE (30/11/2026). `obras_da_pessoa` custa DUAS idas ao banco
    por pessoa, e a tela de validações do ponto a chamava dentro de um laço de
    até mil ocorrências — até **2.000 consultas numa abertura de tela**. Na
    tela de Saúde que o dono mandou, essa rota aparecia com **14,8 segundos de
    média** e 49 s no pior caso: a segunda que mais consumia o sistema.

    Com 4 pistas (1 worker × 4 threads), uma abertura dessas segurava uma
    delas por quinze segundos — e é por isso que o financeiro travava quando o
    DP ia conferir o ponto.
    """
    ids = [int(i) for i in dict.fromkeys(ids) if i]
    if not ids:
        return {}
    saida: dict[int, set[int]] = {i: set() for i in ids}
    for l in db.todos(conn, """
            SELECT colaborador_id, obra_id FROM ponto.colaborador_obras
             WHERE colaborador_id = ANY(:ids)
        """, ids=ids):
        saida.setdefault(int(l["colaborador_id"]), set()).add(int(l["obra_id"]))
    for l in db.todos(conn, _sql_colaborador(conn) + " WHERE c.id = ANY(:ids)",
                      ids=ids, jornada_padrao=JORNADA_PADRAO):
        if l.get("obra_id"):
            saida.setdefault(int(l["id"]), set()).add(int(l["obra_id"]))
    return saida


def funcoes_de(conn: Connection, ids: list[int]) -> dict[int, str]:
    """{pessoa: função} — da mesma base do resto do ponto (o ERP ou o Registro de Colaboradores)."""
    if not ids:
        return {}
    linhas = db.todos(conn, _sql_colaborador(conn) + " WHERE c.id = ANY(:ids)", ids=[int(i) for i in ids],
                      jornada_padrao=JORNADA_PADRAO)
    return {int(l["id"]): l["funcao"] for l in linhas if l.get("funcao")}


def listar_colaboradores(conn: Connection, *, so_ativos: bool = True,
                         obra_id: int | None = None) -> list[dict]:
    sql = _sql_colaborador(conn) + " WHERE 1 = 1"
    params: dict = {"jornada_padrao": JORNADA_PADRAO}
    if so_ativos:
        # fora das listas: o desligado, o afastado (29/10/2026: "esse pessoal é para sair") e quem não bate
        # ponto — marcado à mão ou pela planilha (registro.nao_bate_sql)
        sql += (f" AND ({_expr(conn, 'situacao')}) NOT IN ('DESLIGADO', 'AFASTADO') AND COALESCE(pc.ativo, TRUE)"
                f" AND ({_expr(conn, 'nao_bate')}) IS NULL")
    if obra_id is not None:
        sql += (f" AND (({_expr(conn, 'obra_id')}) = :obra_id OR EXISTS (SELECT 1 FROM ponto.colaborador_obras co"
                " WHERE co.colaborador_id = c.id AND co.obra_id = :obra_id))")
        params["obra_id"] = obra_id
    sql += f" ORDER BY {_expr(conn, 'nome')}, c.id"
    pessoas = db.todos(conn, sql, **params)
    adicionais = db.todos(conn, """
        SELECT co.colaborador_id, o.id, o.codigo, o.nome
          FROM ponto.colaborador_obras co JOIN public.obras o ON o.id = co.obra_id
         ORDER BY o.codigo""")
    por_pessoa: dict[int, list] = {}
    for a in adicionais:
        por_pessoa.setdefault(int(a["colaborador_id"]), []).append(
            {"id": a["id"], "codigo": a["codigo"], "nome": a["nome"]})
    for p in pessoas:
        p["obras_adicionais"] = por_pessoa.get(int(p["id"]), [])
    return pessoas


def gravar_config_colaborador(conn: Connection, colaborador_id: int, *,
                              tipo_jornada: str | None = None,
                              centro_custo: str | None = None,
                              ativo: bool | None = None) -> None:
    """Cria ou atualiza a linha do ponto para a pessoa. Só mexe no que veio."""
    jornada = validar_jornada(tipo_jornada) if tipo_jornada else None
    db.executar(conn, """
        INSERT INTO ponto.colaborador_config (colaborador_id, tipo_jornada, centro_custo, ativo)
        VALUES (:id, COALESCE(:jornada, :padrao), :cc, COALESCE(:ativo, TRUE))
        ON CONFLICT (colaborador_id) DO UPDATE SET
            tipo_jornada  = COALESCE(:jornada, ponto.colaborador_config.tipo_jornada),
            centro_custo  = COALESCE(:cc, ponto.colaborador_config.centro_custo),
            ativo         = COALESCE(:ativo, ponto.colaborador_config.ativo),
            atualizado_em = now()
    """, id=colaborador_id, jornada=jornada, padrao=JORNADA_PADRAO,
         cc=(centro_custo or None), ativo=ativo)


MOTIVO_MINIMO = 5


def marcar_bate_ponto(conn: Connection, colaborador_id: int, bate: bool, motivo: str, por: str) -> None:
    """"Não bate ponto" (ou de volta), com o motivo, quem e quando (29/10/2026, migração 018). Quem a
    planilha tira do ponto (`registro.nao_bate_sql`) continua fora: a planilha manda."""
    motivo = " ".join(str(motivo or "").split())
    if not bate and len(motivo) < MOTIVO_MINIMO:
        raise ErroDeValidacao("diga por que a pessoa não bate ponto", campo="motivo")
    gravar_config_colaborador(conn, colaborador_id, ativo=bool(bate))
    if db.tem_coluna(conn, "colaborador_config", "inativo_motivo"):
        db.executar(conn, """
            UPDATE ponto.colaborador_config
               SET inativo_motivo = :m, inativo_por = :p, inativo_em = CASE WHEN :b THEN NULL ELSE now() END
             WHERE colaborador_id = :id""", id=colaborador_id, b=bool(bate),
                    m=(None if bate else motivo[:300]), p=(None if bate else por[:120]))


def marcar_excecao_da_planilha(conn: Connection, colaborador_id: int, ligar: bool, motivo: str, por: str) -> None:
    """Bate ponto por exceção (migração 025): passa por cima da regra da planilha, com o motivo, quem e quando.
    Desligar volta a valer a planilha."""
    if not db.tem_coluna(conn, "colaborador_config", "excecao_planilha"):
        raise ErroDeValidacao("aplique as atualizações do ponto (migração 025) antes")
    motivo = " ".join(str(motivo or "").split())
    if ligar and len(motivo) < MOTIVO_MINIMO:
        raise ErroDeValidacao("diga por que a pessoa bate ponto fora da regra da planilha", campo="motivo")
    gravar_config_colaborador(conn, colaborador_id)
    db.executar(conn, """
        UPDATE ponto.colaborador_config
           SET excecao_planilha = :l, excecao_motivo = :m, excecao_por = :p,
               excecao_em = CASE WHEN :l THEN now() ELSE NULL END, atualizado_em = now()
         WHERE colaborador_id = :id""", id=int(colaborador_id), l=bool(ligar),
                m=(motivo[:300] if ligar else None), p=(por[:120] if ligar else None))


def definir_obras_adicionais(conn: Connection, colaborador_id: int,
                             obra_ids: list[int]) -> None:
    db.executar(conn, "DELETE FROM ponto.colaborador_obras WHERE colaborador_id = :id",
                id=colaborador_id)
    for obra_id in sorted(set(obra_ids)):
        db.executar(conn, "INSERT INTO ponto.colaborador_obras (colaborador_id, obra_id) "
                          "VALUES (:c, :o) ON CONFLICT DO NOTHING",
                    c=colaborador_id, o=obra_id)


def criar_colaborador_no_erp(conn: Connection, *, nome: str, cpf: str,
                             obra_id: int | None) -> int:
    """Cria a pessoa no cadastro do ERP com o mínimo (nome, CPF, obra). É a
    única escrita do ponto numa tabela do ERP, e só o importador a usa —
    autorizada pelo dono junto com a decisão de reusar o cadastro."""
    linha = db.um(conn, """
        INSERT INTO public.colaboradores (nome, cpf, obra_id, regime, situacao)
        VALUES (:nome, :cpf, :obra_id, 'CLT', 'ATIVO') RETURNING id
    """, nome=nome.strip(), cpf=normalizar_cpf(cpf), obra_id=obra_id)
    return int(linha["id"])


# ---------------------------------------------------------------------------
# Obras
# ---------------------------------------------------------------------------
def obra_por_id(conn: Connection, obra_id: int) -> Optional[dict]:
    return db.um(conn, _sql_obra(conn) + " WHERE o.id = :id", id=obra_id,
                 raio_padrao=RAIO_PADRAO_METROS)


def obra_por_codigo(conn: Connection, codigo: str) -> Optional[dict]:
    return db.um(conn, _sql_obra(conn) + " WHERE upper(trim(o.codigo)) = upper(trim(:codigo))",
                 codigo=str(codigo), raio_padrao=RAIO_PADRAO_METROS)


def obra_por_nome(conn: Connection, nome: str) -> Optional[dict]:
    return db.um(conn, _sql_obra(conn) + " WHERE upper(trim(o.nome)) = upper(trim(:nome))",
                 nome=str(nome), raio_padrao=RAIO_PADRAO_METROS)


def resolver_obra(conn: Connection, referencia) -> Optional[dict]:
    """Aceita o número (id), o código ou o nome exato da obra."""
    if referencia is None or str(referencia).strip() == "":
        return None
    texto = str(referencia).strip()
    if texto.isdigit():
        obra = obra_por_id(conn, int(texto))
        if obra:
            return obra
    return obra_por_codigo(conn, texto) or obra_por_nome(conn, texto)


def listar_obras(conn: Connection, *, so_ativas: bool = True) -> list[dict]:
    sql = _sql_obra(conn) + " WHERE 1 = 1"
    if so_ativas:
        sql += " AND o.status = 'ATIVA' AND o.ativo_no_ponto"
    sql += " ORDER BY o.codigo"
    return db.todos(conn, sql, raio_padrao=RAIO_PADRAO_METROS)


def gravar_config_obra(conn: Connection, obra_id: int, *, raio_metros: int | None = None,
                       centro_custo: str | None = None, ativo: bool | None = None) -> None:
    if raio_metros is not None and not (20 <= int(raio_metros) <= 5000):
        raise ErroDeValidacao("raio deve ficar entre 20 e 5000 metros", campo="raio_metros")
    db.executar(conn, """
        INSERT INTO ponto.obra_config (obra_id, raio_metros, centro_custo, ativo)
        VALUES (:id, COALESCE(:raio, :padrao), :cc, COALESCE(:ativo, TRUE))
        ON CONFLICT (obra_id) DO UPDATE SET
            raio_metros   = COALESCE(:raio, ponto.obra_config.raio_metros),
            centro_custo  = COALESCE(:cc, ponto.obra_config.centro_custo),
            ativo         = COALESCE(:ativo, ponto.obra_config.ativo),
            atualizado_em = now()
    """, id=obra_id, raio=raio_metros, padrao=RAIO_PADRAO_METROS,
         cc=(centro_custo or None), ativo=ativo)


def criar_obra_no_erp(conn: Connection, *, codigo: str, nome: str) -> int:
    """Cria a obra no ERP com o mínimo (código e nome). Só o importador usa."""
    linha = db.um(conn, """
        INSERT INTO public.obras (codigo, nome, status) VALUES (:codigo, :nome, 'ATIVA')
        RETURNING id
    """, codigo=codigo.strip(), nome=nome.strip())
    return int(linha["id"])


def gravar_coordenadas_da_obra(conn: Connection, obra_id: int, latitude, longitude) -> None:
    """Preenche latitude/longitude da obra NO ERP (é lá que elas moram, desde a
    migração 024). Só o importador chama, e só quando a obra ainda não tem."""
    db.executar(conn, "UPDATE public.obras SET latitude = :lat, longitude = :lon, "
                      "atualizado_em = now() WHERE id = :id",
                id=obra_id, lat=latitude, lon=longitude)


def rotulo_obra(codigo, nome) -> str:
    """O nome da obra UMA vez — a mesma regra do `rotuloObra` do erp_base.html:
    se o código e o nome dizem a mesma coisa, basta um."""
    import re
    import unicodedata
    cod, nom = str(codigo or "").strip(), str(nome or "").strip()
    if not nom or not cod:
        return nom or cod

    def sem_acento(t):
        return "".join(ch for ch in unicodedata.normalize("NFD", t.lower()) if unicodedata.category(ch) != "Mn")
    c, n = re.sub(r"[^a-z0-9]", "", sem_acento(cod)), re.sub(r"[^a-z0-9]", "", sem_acento(nom))
    if c in n:
        return nom
    if n in c:
        return cod
    do_cod = [p for p in re.split(r"[^a-z0-9]+", sem_acento(cod)) if len(p) >= 2]
    do_nome = {p for p in re.split(r"[^a-z0-9]+", sem_acento(nom)) if len(p) >= 2}
    if do_cod and all(p in do_nome for p in do_cod):
        return nom
    return f"{cod} — {nom}"


def obra_para_json(o: dict) -> dict:
    return {
        "id": o["id"], "codigo": o["codigo"], "nome": o["nome"],
        "municipio": o.get("municipio"), "uf": o.get("uf"),
        "latitude": float(o["latitude"]) if o.get("latitude") is not None else None,
        "longitude": float(o["longitude"]) if o.get("longitude") is not None else None,
        "raio_metros": int(o["raio_metros"]),
        "centro_custo": o.get("centro_custo"),
        "ativa": bool(o.get("status") == "ATIVA" and o.get("ativo_no_ponto", True)),
        "origem_coordenada": o.get("origem_coordenada"),
        "status_planilha": o.get("status_planilha"),
    }


# QUEM APARECE EM PESSOAS (31/10/2026, o dono: "essas pessoas ficam sumidas completamente (…) existe o padrão de
# exibição, as que batem ponto, beleza. Mas se eu quiser visualizar outras situações de pessoas, gente que está
# desligada, gente que está isso, está aquilo"). Cada pessoa do cadastro cai num grupo só, nesta ordem.
CATEGORIAS = ("BATE", "NAO_BATE", "AFASTADO", "DESLIGADO")
ROTULOS_CATEGORIA = {"BATE": "Bate ponto", "NAO_BATE": "Não bate ponto", "AFASTADO": "Afastado",
                     "DESLIGADO": "Desligado"}


def categoria_no_ponto(c: dict) -> tuple[str, str]:
    """PURA. O grupo da pessoa e o porquê, em português: desligado e afastado primeiro (vêm do cadastro ou da
    planilha), depois quem não bate (pela planilha ou marcado no ponto), e o resto bate."""
    situacao = (c.get("situacao") or "").upper()
    if situacao == "DESLIGADO":
        return "DESLIGADO", "desligado no cadastro"
    if situacao == "AFASTADO":
        return "AFASTADO", "afastado — não bate até voltar"
    if not c.get("ativo_no_ponto"):
        if c.get("nao_bate_motivo"):
            return "NAO_BATE", f"pela planilha de colaboradores: {c['nao_bate_motivo']}"
        motivo = c.get("inativo_motivo")
        return "NAO_BATE", f"marcado no ponto: {motivo}" if motivo else "marcado no ponto"
    if c.get("bate_por_excecao"):
        return "BATE", f"por exceção (a planilha diz: {c.get('nao_bate_planilha') or 'não bate'})"
    return "BATE", ""


def excecoes_da_pessoa(c: dict, liberado: bool = False) -> list[str]:
    """PURA. O que foge do padrão para a pessoa (o padrão: bate só no ponto da obra, entrega pedidos lá, sem banco
    de horas). Os códigos são os do cartão de exceções, mais LIBERADO (o DP liberou obras, pessoas ou todas) e
    EXCECAO_PLANILHA (bate apesar da planilha)."""
    return [codigo for codigo, sim in (
        ("CELULAR", c.get("bate_no_celular")),
        ("PEDE_NO_CELULAR", c.get("pede_no_celular")),
        ("ADMINISTRATIVO", c.get("administrativo_obra")),
        ("LIBERADO", liberado),
        ("RONDA", c.get("faz_ronda")),
        ("BANCO", c.get("regime_banco") not in (None, "SEM_BANCO")),
        ("EXCECAO_PLANILHA", c.get("bate_por_excecao")),
    ) if sim]


def colaborador_para_json(c: dict) -> dict:
    return {
        "id": c["id"], "cpf": c["cpf"], "nome": c["nome"], "matricula": c.get("matricula"),
        "obra_principal": ({"id": c["obra_id"], "codigo": c.get("obra_codigo"),
                            "nome": c.get("obra_nome")} if c.get("obra_id") else None),
        "obras_adicionais": c.get("obras_adicionais", []),
        "tipo_jornada": c["tipo_jornada"], "centro_custo": c.get("centro_custo"),
        "situacao": c["situacao"], "ativo_no_ponto": bool(c["ativo_no_ponto"]),
        "nao_bate_motivo": c.get("nao_bate_motivo"),
        # a exceção à planilha (migração 025): o que a planilha diz e quem liberou
        "excecao_planilha": ({"planilha": c.get("nao_bate_planilha"), "motivo": c.get("excecao_motivo"),
                              "por": c.get("excecao_por"),
                              "em": c["excecao_em"].isoformat() if c.get("excecao_em") else None}
                             if c.get("bate_por_excecao") else None),
        "planilha_tira": c.get("nao_bate_planilha") if not c.get("bate_por_excecao") else None,
        "tipo_cadastro": c.get("tipo_cadastro"),
        "marcado_nao_bate": ({"motivo": c.get("inativo_motivo"), "por": c.get("inativo_por"),
                              "em": c["inativo_em"].isoformat() if c.get("inativo_em") else None}
                             if c.get("tem_config") and c.get("ativo_no_ponto") is False and not c.get("nao_bate_motivo")
                             else None),
        "funcao": c.get("funcao"), "no_registro": c.get("no_registro"),
        "fase_registro": c.get("fase_registro"),
        "bate_no_celular": c.get("bate_no_celular"),
        "pede_no_celular": bool(c.get("pede_no_celular")),
        "administrativo_obra": bool(c.get("administrativo_obra")),
        "faz_ronda": bool(c.get("faz_ronda")),
        "regime_banco": c.get("regime_banco", "SEM_BANCO"),
        "banco_inicio": c["banco_inicio"].isoformat() if c.get("banco_inicio") else None,
    }


# A OBRA PELO PONTO (30/10/2026, o dono, vendo "sem obra" no espelho de um administrativo que bate todo dia
# na BWSNE: "o sistema precisa inferir do próprio ponto qual a obra dessa pessoa. Na falta do ponto que usamos
# o cadastro"). A obra em que a pessoa mais bateu nos últimos DIAS_OBRA_PELO_PONTO dias.
DIAS_OBRA_PELO_PONTO = 60


def obra_pelo_ponto(conn: Connection, colaborador_id: int, dias: int = DIAS_OBRA_PELO_PONTO) -> Optional[dict]:
    linha = db.um(conn, """
        SELECT o.id, o.codigo, o.nome, count(*) AS batidas, max(m.timestamp_servidor) AS ultima
          FROM ponto.marcacoes m JOIN public.obras o ON o.id = m.obra_id
         WHERE m.colaborador_id = :c AND m.status <> 'REJEITADA'
           AND m.data_referencia >= CURRENT_DATE - CAST(:d AS integer)
         GROUP BY o.id, o.codigo, o.nome
         ORDER BY count(*) DESC, max(m.timestamp_servidor) DESC LIMIT 1""", c=int(colaborador_id), d=int(dias))
    return {"id": int(linha["id"]), "codigo": linha["codigo"], "nome": linha["nome"]} if linha else None


def obra_mais_batida(dias: list[dict]) -> Optional[str]:
    """PURA. Dos dias do espelho, a obra em que a pessoa mais bateu (empate: a mais recente)."""
    conta: dict[str, int] = {}
    ultima: dict[str, str] = {}
    for d in dias:
        for b in d.get("batidas") or []:
            if b.get("obra"):
                conta[b["obra"]] = conta.get(b["obra"], 0) + 1
                ultima[b["obra"]] = d["data"]
    return max(conta, key=lambda o: (conta[o], ultima[o])) if conta else None

