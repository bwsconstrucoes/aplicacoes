"""Base dos testes do ERP.

O ERP fala com Postgres (JSONB, ARRAY, ENUM do banco), então os models NÃO
sobem em SQLite e não há Postgres de teste nesta máquina. A única DATABASE_URL
existente aponta para a produção no Render, e teste algum encosta nela.

A saída: os models do SQLAlchemy podem ser INSTANCIADOS sem banco nenhum, e a
regra de negócio do ERP mora em funções que recebem a Session como argumento.
Então os testes montam os objetos em memória e passam uma sessão dublada.

O que isso cobre e o que não cobre — importante para ninguém ler mais confiança
do que existe aqui:
  COBRE     a regra de negócio: alçada, cadeia de aprovação, aritmética de
            saldo, custo de conciliação, críticas de duplicidade.
  NÃO COBRE SQL de verdade. `SessaoFalsa` ignora WHERE/JOIN/ORDER BY: ela
            devolve todos os objetos do tipo pedido. Um erro que só apareça no
            filtro de uma query passa despercebido aqui.
"""
from __future__ import annotations

import os
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

# A LINHA DE TRABALHO EM SEGUNDO PLANO FICA DESLIGADA NA SUÍTE (migração 055).
# A fila continua funcionando — os testes enfileiram e mandam executar na hora,
# por `tarefas.executar_agora`. O que se desliga é a thread que anda sozinha:
# ela atravessaria os testes, mexendo no banco por fora da transação que cada
# teste desfaz no fim. Precisa vir ANTES de qualquer import do ERP.
os.environ.setdefault("ERP_TAREFAS", "0")
# O ponto desconsidera o que vem antes de 16/10/2026 (decisão do dono, 17/10/2026 —
# app/apps/ponto/core/vigencia.py). Os testes montam dias da semana passada: aqui o
# ponto vale desde sempre, e o teste da própria regra grava a data que quer.
os.environ.setdefault("PONTO_VALE_A_PARTIR_DE", "2000-01-01")

RAIZ = Path(__file__).resolve().parents[1]
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

# "tests" É ESTA PASTA, e é preciso dizer isso (13/12/2026). A `neonize` (ponte do
# WhatsApp) traz junto a `linkpreview`, que instala no Python uma pasta chamada
# `tests` COM `__init__.py`. Pacote com `__init__` vence pasta sem ele, então
# `from tests.conftest import …` passava a procurar lá e ~600 testes quebravam
# com "No module named tests.conftest" — no chat e no GitHub. Esta pasta
# continua sem `__init__` (os testes fazem `from conftest import …`); aqui só se
# afirma qual `tests` é o nosso.
_esta_pasta = str(Path(__file__).resolve().parent)
if getattr(sys.modules.get("tests"), "__path__", [None])[:1] != [_esta_pasta]:
    import types as _types
    _pacote_tests = _types.ModuleType("tests")
    _pacote_tests.__path__ = [_esta_pasta]
    sys.modules["tests"] = _pacote_tests

import pytest  # noqa: E402

from app.apps.erp.db.models.cadastros import (  # noqa: E402
    Colaborador, PerfilUsuario, Usuario, UsuarioObra,
)
from app.apps.erp.db.models.financeiro import (  # noqa: E402
    ContratoMedicao, ContratoServico, ContratoServicoItem, DespesaColaborador,
    Extrato, MedicaoItem, Pagamento, Rateio, StatusTitulo, Titulo, TituloItem,
)


# ---------------------------------------------------------------------------
# Sessão dublada
# ---------------------------------------------------------------------------
class ResultadoFalso:
    """Imita o retorno de Session.scalars()/execute()."""

    def __init__(self, linhas):
        self._linhas = list(linhas)

    def all(self):
        return list(self._linhas)

    def first(self):
        return self._linhas[0] if self._linhas else None

    def scalar(self):
        """Primeira coluna da primeira linha, como o SQLAlchemy devolve num
        `SELECT count(*)`. Sem linha nenhuma, devolve None."""
        if not self._linhas:
            return None
        primeira = self._linhas[0]
        return primeira[0] if isinstance(primeira, (tuple, list)) else primeira

    @property
    def rowcount(self) -> int:
        """Quantas linhas o comando alcançou — o que um DELETE devolve."""
        return len(self._linhas)

    def __iter__(self):
        return iter(self._linhas)


class SessaoFalsa:
    """Sessão de mentira que devolve objetos guardados em memória.

    `get()` procura por tipo + id. `scalars()` olha a entidade do SELECT e
    devolve TODOS os objetos daquele tipo — sem aplicar WHERE. Cada teste
    carrega só o que é relevante, então isso basta; ver a ressalva no topo.
    `scalar()` (usado nos SUM) consome a fila `escalares`.
    """

    def __init__(self, *objetos, escalares=None, linhas_sql=None,
                 permissoes_por_usuario=None):
        self.objetos = list(objetos)
        self.escalares = list(escalares or [])
        self.linhas_sql = list(linhas_sql or [])
        # {usuario_id: {acao: concedida}} — as marcações do cadastro da pessoa,
        # que a guarda lê por SQL direto.
        self.permissoes_por_usuario = dict(permissoes_por_usuario or {})
        self.adicionados = []
        self.executados = []
        self.removidos = []
        self.eventos = []
        self.desfeita = False

    # -- leitura ------------------------------------------------------------
    def get(self, modelo, ident, options=None, with_for_update=None,
            populate_existing=False):
        # A maioria dos modelos tem `id`, mas alguns têm chave própria
        # (unidades_compra por `codigo`, parametros por `chave`). Sem olhar a
        # chave real, o dublê não acha esses e o teste falha por motivo errado.
        chaves = ["id"]
        try:
            chaves = [c.name for c in modelo.__table__.primary_key.columns] or ["id"]
        except AttributeError:
            pass
        for o in self.objetos:
            if not isinstance(o, modelo):
                continue
            if len(chaves) == 1 and getattr(o, chaves[0], None) == ident:
                return o
            if len(chaves) > 1 and isinstance(ident, (tuple, list)) and \
                    tuple(getattr(o, c, None) for c in chaves) == tuple(ident):
                return o
        return None

    @staticmethod
    def _entidade(stmt):
        try:
            return stmt.column_descriptions[0]["entity"]
        except Exception:  # pragma: no cover - statement sem entidade
            return None

    def scalars(self, stmt):
        entidade = self._entidade(stmt)
        if entidade is None:
            return ResultadoFalso([])
        return ResultadoFalso([o for o in self.objetos if isinstance(o, entidade)])

    def scalar(self, stmt):
        # Sem resposta preparada devolve None, não 0: uma checagem de escopo
        # pergunta "achou?" e 0 seria "achei", liberando o acesso por descuido
        # do dublê. O padrão do dublê tem de errar para o lado que fecha.
        # Os SUM do core já tratam None com `or 0`.
        return self.escalares.pop(0) if self.escalares else None

    def execute(self, stmt, params=None):
        texto = str(stmt)
        # Guarda o que foi executado: é assim que um teste consegue exigir que
        # uma regra tenha recusado ANTES de tocar no banco.
        self.executados.append(texto)
        if "INSERT INTO eventos" in texto:
            self.eventos.append(params)
            return ResultadoFalso([])
        # A guarda de permissão lê o perfil por SQL direto (para funcionar com
        # o banco atrasado). O dublê responde a partir do Usuario guardado.
        if "SELECT perfil::text FROM usuarios" in texto:
            uid = (params or {}).get("i")
            for o in self.objetos:
                if isinstance(o, Usuario) and o.id == uid:
                    return ResultadoFalso([(o.perfil.value,)])
            return ResultadoFalso([])
        # Exceções de permissão da pessoa, também lidas por SQL direto. Sem
        # nada configurado, responde vazio — que é o mesmo que "vale o cargo".
        if "FROM usuario_permissoes" in texto:
            uid = (params or {}).get("i")
            marcadas = (self.permissoes_por_usuario or {}).get(uid, {})
            return ResultadoFalso([(acao, bool(v)) for acao, v in marcadas.items()])
        return ResultadoFalso(self.linhas_sql.pop(0) if self.linhas_sql else [])

    # -- escrita ------------------------------------------------------------
    def add(self, obj):
        self.adicionados.append(obj)

    def flush(self):
        pass

    def commit(self):  # pragma: no cover - nenhum teste comita
        pass

    def delete(self, obj):
        """Anota a remoção e tira o objeto de circulação, para o teste poder
        exigir que a regra tenha apagado o que devia."""
        self.removidos.append(obj)
        if obj in self.objetos:
            self.objetos.remove(obj)

    def rollback(self):
        """A sessão real desfaz; o dublê só anota que foi chamado, para o teste
        da prévia poder exigir que a rota tenha desfeito."""
        self.desfeita = True


# ---------------------------------------------------------------------------
# Construtores — só os campos que a regra sob teste realmente lê
# ---------------------------------------------------------------------------
def novo_usuario(id_, perfil, nome=None, email=None, **extra):
    return Usuario(
        id=id_, perfil=perfil,
        nome=nome or f"Usuário {id_}",
        email=email or f"u{id_}@bws.test",
        **extra)


def novo_titulo(id_=1, *, solicitante_id=1, status=StatusTitulo.AGUARDANDO_AVAL, **extra):
    return Titulo(id=id_, solicitante_id=solicitante_id, status=status, **extra)


def novo_pagamento(id_, *, valor, data, parcela_id=None):
    return Pagamento(id=id_, valor_pago=Decimal(str(valor)),
                     data_pagamento=data, parcela_id=parcela_id or id_)


def novo_extrato(id_, *, valor, data, nome=None):
    """Saída de caixa é NEGATIVA no extrato; o par com o pagamento tem de zerar."""
    return Extrato(id=id_, valor=Decimal(str(valor)), data_lancamento=data,
                   nome_contraparte=nome)


def novo_item_contrato(id_, *, contrato_id=1, descricao="Serviço", unidade="m2",
                       quantidade="100", preco="10.00", aditivada="0", ordem=1):
    return ContratoServicoItem(
        id=id_, contrato_id=contrato_id, ordem=ordem, descricao=descricao,
        unidade=unidade, quantidade=Decimal(quantidade),
        preco_unitario=Decimal(preco), quantidade_aditivada=Decimal(aditivada))


def nova_medicao_item(id_, *, medicao_id, contrato_item_id, quantidade):
    return MedicaoItem(id=id_, medicao_id=medicao_id,
                       contrato_item_id=contrato_item_id,
                       quantidade=Decimal(str(quantidade)))


def novo_item_titulo(id_, *, titulo_id=1, descricao="", estabelecimento="",
                     documento=None, valor="0.00", data_despesa=None):
    return TituloItem(id=id_, titulo_id=titulo_id, ordem=id_, descricao=descricao,
                      estabelecimento=estabelecimento, documento=documento,
                      valor=Decimal(valor), data_despesa=data_despesa)


# ---------------------------------------------------------------------------
# Atalhos usados por vários testes
# ---------------------------------------------------------------------------
@pytest.fixture
def perfis():
    return PerfilUsuario


@pytest.fixture
def hoje():
    return date.today()


# ===========================================================================
# Banco de VERDADE — só para os testes marcados com @pytest.mark.banco
#
# A sessão dublada acima ignora WHERE/JOIN; o escopo por obra e por autoria
# vive exatamente no WHERE. Então esses testes rodam contra um Postgres
# descartável: esquema + migrações aplicados do zero, dados criados pelo
# próprio teste, e cada teste dentro de uma transação que é desfeita no fim.
#
# A TRAVA é o que importa aqui: a única DATABASE_URL conhecida na empresa é a
# da produção. Este bloco só aceita ERP_TEST_DATABASE_URL apontando para um
# host local e para um banco cujo nome contenha "teste". Qualquer outra coisa
# derruba a suíte com mensagem clara — nunca um "ops" contra o Render.
# ===========================================================================
import contextlib  # noqa: E402
import os  # noqa: E402
from urllib.parse import urlparse  # noqa: E402

VARIAVEL_BANCO_TESTE = "ERP_TEST_DATABASE_URL"
_HOSTS_LOCAIS = {"localhost", "127.0.0.1", "::1"}


def url_de_teste_segura(url: str) -> str:
    """Devolve a URL se — e só se — for de um banco local e de teste."""
    partes = urlparse(url)
    host = (partes.hostname or "").lower()
    nome = partes.path.lstrip("/").lower()
    problemas = []
    if host not in _HOSTS_LOCAIS:
        problemas.append(f"host '{host or '?'}' não é local")
    if "teste" not in nome:
        problemas.append(f"nome do banco '{nome or '?'}' não contém 'teste'")
    if not partes.scheme.startswith("postgres"):
        problemas.append("não é uma URL de Postgres")
    if problemas:
        raise RuntimeError(
            f"{VARIAVEL_BANCO_TESTE} recusada ({'; '.join(problemas)}). A suíte só "
            f"roda contra um Postgres LOCAL e DESCARTÁVEL, com 'teste' no nome — "
            f"nunca contra o banco da empresa.")
    return url


@pytest.fixture(scope="session", autouse=True)
def _banco_deste_trabalhador(worker_id):
    """Um banco por trabalhador do xdist — e a VARIÁVEL DE AMBIENTE apontando
    para ele.

    ⚠️ MEXER NA VARIÁVEL, E NÃO SÓ NA FIXTURE `banco`, é o que faz isto funcionar.
    Vários testes — os do painel, entre eles — leem `ERP_TEST_DATABASE_URL`
    DIRETO do ambiente, sem passar pela fixture. Trocando só a fixture, esses
    continuariam todos no mesmo banco: em paralelo, um apagaria a tabela que o
    outro está lendo, e a suíte falharia de forma aleatória. Foi exatamente o que
    aconteceu na primeira tentativa, em 29/09/2026 — dezesseis testes do painel
    caíram, e nenhum deles tinha defeito.

    ⚠️ AUTOUSE E DE SESSÃO: tem de valer antes de qualquer fixture ler a variável.

    Sem paralelismo, `worker_id` é "master" e nada muda."""
    if worker_id == "master":
        yield
        return
    bruto = os.environ.get(VARIAVEL_BANCO_TESTE, "").strip()
    if not bruto:
        yield
        return
    os.environ[VARIAVEL_BANCO_TESTE] = _banco_do_trabalhador(
        url_de_teste_segura(bruto), worker_id)
    yield


def _banco_do_trabalhador(url: str, worker_id: str) -> str:
    """Cria (se preciso) e devolve a URL do banco DESTE trabalhador do xdist.

    ⚠️ O nome sai do trabalhador, não de um contador: `gw0`, `gw1`… são estáveis
    dentro de uma rodada, então repetir a rodada reaproveita os mesmos bancos em
    vez de encher o disco de bancos órfãos — que foi exatamente o que fez a
    consulta de tamanho do banco levar 14 segundos por teste até 29/09/2026."""
    import sqlalchemy

    nome = f"{url.rsplit('/', 1)[1]}_{worker_id}"
    base = url.rsplit("/", 1)[0]
    # O driver vai explícito, como em `db.py` de cada área: o SQLAlchemy 2.1
    # passou a entender `postgresql://` como `psycopg` (versão 3), que não está
    # instalado — e a suíte em paralelo caiu inteira no GitHub em 01/10/2026.
    admin = f"{base}/postgres"
    if admin.startswith("postgresql://"):
        admin = admin.replace("postgresql://", "postgresql+psycopg2://", 1)
    # A criação de banco não roda dentro de transação: `AUTOCOMMIT` é obrigatório.
    eng = sqlalchemy.create_engine(admin, isolation_level="AUTOCOMMIT")
    with eng.connect() as conn:
        existe = conn.execute(sqlalchemy.text(
            "SELECT 1 FROM pg_database WHERE datname = :n"), {"n": nome}).first()
        if not existe:
            conn.execute(sqlalchemy.text(f'CREATE DATABASE "{nome}"'))
    eng.dispose()
    return f"{base}/{nome}"


@pytest.fixture(scope="session")
def banco():
    """Aponta o processo para o banco de teste e o reconstrói do zero:
    esquema base + todas as migrações, pelos mesmos scripts da produção.

    ⚠️ UM BANCO POR TRABALHADOR quando a suíte roda em paralelo (29/09/2026). O
    `pytest-xdist` divide os testes entre vários processos; se todos apontassem
    para o MESMO banco, um apagaria a tabela que o outro está lendo, e a suíte
    passaria a falhar de forma aleatória — o pior tipo de teste que existe, porque
    ensina a equipe a rodar de novo em vez de investigar.

    Cada trabalhador ganha o seu (`erp_teste_gw0`, `erp_teste_gw1`, …), criado aqui
    se ainda não existir. Rodando sem paralelismo, `worker_id` é "master" e o banco
    é o original — nada muda para quem roda um arquivo só."""
    bruto = os.environ.get(VARIAVEL_BANCO_TESTE, "").strip()
    if not bruto:
        pytest.skip(f"{VARIAVEL_BANCO_TESTE} não definida — testes com banco pulados")
    url = url_de_teste_segura(bruto)

    from sqlalchemy import text
    from app.apps.erp.db import database
    from app.apps.erp.core.comum.migracoes import aplicar_pendentes

    os.environ["DATABASE_URL"] = url          # só neste processo, só para teste
    database.reiniciar_engine()
    eng = database.obter_engine()
    schema = (RAIZ / "app" / "apps" / "erp" / "schema.sql").read_text(encoding="utf-8")
    with eng.connect() as conn:
        conn.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
        conn.execute(text(schema))
        conn.commit()
    resultado = aplicar_pendentes()
    assert not resultado.get("erro"), f"migração falhou no banco de teste: {resultado}"
    # ⚑ OS PERFIS EQUIVALENTES AOS CARGOS NASCEM COM O SCHEMA (27/11/2026).
    # Ficam aqui, e não numa fixture à parte, porque teste que cria usuário por
    # SQL DIRETO (o ponto, a mensageria, a concorrência) não passa por fixture
    # nenhuma — e, desde que o acesso vem só do perfil, usuário sem perfil não
    # abre nada. Com os perfis já no banco, esse SQL só precisa apontar para
    # `(SELECT id FROM perfis WHERE nome = 'Cargo <CARGO>')`.
    _criar_perfis_equivalentes_aos_cargos(eng)
    yield eng
    database.reiniciar_engine()


def _secoes_equivalentes_ao_cargo(perfil) -> dict[str, str]:
    """As seções que dão, no máximo, o que o cargo antigo dava.

    Marca a seção quando TODAS as ações dela já estavam no conjunto efetivo do
    cargo — então o perfil resultante nunca concede mais do que o cargo
    concedia.
    """
    from app.apps.erp.core.auth import secoes as cat
    from app.apps.erp.core.auth.permissoes import PERMISSOES, decidir

    do_cargo = {acao for acao in PERMISSOES if decidir(perfil, acao, {}, None)}
    marcacoes: dict[str, str] = {}
    for secao in cat.SECOES:
        if secao["ler"] and not set(secao["ler"]) <= do_cargo:
            continue
        if secao["ler"]:
            marcacoes[secao["chave"]] = cat.LER
        if secao["editar"] and set(secao["editar"]) <= do_cargo:
            marcacoes[secao["chave"]] = cat.EDITAR
    return marcacoes


def _criar_perfis_equivalentes_aos_cargos(engine) -> dict:
    """Cria um perfil cadastrado por cargo e guarda os ids em `_PERFIL_DO_CARGO`."""
    from sqlalchemy import text
    from app.apps.erp.db.models.cadastros import PerfilUsuario

    with engine.connect() as conn:
        for perfil in PerfilUsuario:
            pid = conn.execute(text(
                "INSERT INTO perfis (nome, descricao, ativo) "
                "VALUES (:n, 'equivalente ao cargo, para os testes', true) "
                "ON CONFLICT (nome) DO UPDATE SET ativo = true RETURNING id"),
                {"n": f"Cargo {perfil.value}"}).scalar()
            conn.execute(text("DELETE FROM perfil_secoes WHERE perfil_id = :p"),
                         {"p": pid})
            marcacoes = _secoes_equivalentes_ao_cargo(perfil)
            if marcacoes:
                conn.execute(
                    text("INSERT INTO perfil_secoes (perfil_id, secao, nivel) "
                         "VALUES (:p, :s, :n)"),
                    [{"p": pid, "s": s, "n": n} for s, n in marcacoes.items()])
            _PERFIL_DO_CARGO[perfil] = pid
        conn.commit()
    return _PERFIL_DO_CARGO


@pytest.fixture(scope="session")
def perfis_equivalentes_aos_cargos(banco) -> dict:
    """Um perfil cadastrado por cargo, criado uma vez e reaproveitado.

    ⚑ EXISTE POR CAUSA DA REGRA DE 27/11/2026: **quem não tem perfil de acesso
    não abre nada**. Pedido do dono, com todas as letras: *"se o cara não fez o
    cadastramento, ponto final, ele não tem absolutamente acesso a nada."*

    Antes disso, usuário de teste criado só com cargo funcionava, e é assim que
    **109 arquivos de teste** montam gente. Pedir a cada um que crie perfil à
    mão seria trabalho repetido em 109 lugares e uma pegadinha para todo teste
    novo. Em vez disso, o perfil equivalente é criado aqui e **colado
    automaticamente** em quem for gravado sem perfil (ver `sessao_real`).

    ⚠️ ISTO ESCONDE A REGRA DO TESTE COMUM, e é escolha consciente: a regra em
    si tem testes próprios, que criam gente por SQL direto justamente para
    passar por fora deste automatismo —
    `tests/test_quem_entra_pelo_portal_banco.py`.
    """
    return dict(_PERFIL_DO_CARGO)


# Preenchido pela fixture de sessão; lido pelo ouvinte abaixo.
_PERFIL_DO_CARGO: dict = {}


def _registrar_o_perfil_automatico():
    """Cola o perfil equivalente em todo Usuario gravado sem perfil.

    ⚠️ REGISTRADO UMA VEZ SÓ, no mapeamento, e não a cada sessão de teste. A
    primeira versão prendia o ouvinte em CADA `Session` criada — uma por
    teste —, e o registro de eventos do SQLAlchemy guarda referência a cada
    um: a suíte ia ficando mais lenta à medida que andava, até virar horas.
    """
    from sqlalchemy import event
    from app.apps.erp.db.models.cadastros import Usuario

    @event.listens_for(Usuario, "before_insert", propagate=True)
    def _dar_perfil_a_quem_nao_tem(mapper, connection, alvo):  # noqa: ARG001
        if alvo.perfil_id is None and _PERFIL_DO_CARGO:
            alvo.perfil_id = _PERFIL_DO_CARGO.get(alvo.perfil)


_registrar_o_perfil_automatico()


@pytest.fixture
def sessao_real(banco, perfis_equivalentes_aos_cargos):
    """Sessão de verdade dentro de UMA transação desfeita no fim do teste.

    `commit()` dentro do teste (ou dentro de uma rota) só libera um savepoint;
    a transação de fora nunca é confirmada — o banco volta limpo.

    ⚑ E QUEM FOR GRAVADO SEM PERFIL GANHA O PERFIL DO CARGO (27/11/2026). Ver
    `perfis_equivalentes_aos_cargos` para o porquê. Quem quiser testar gente
    SEM perfil grava por SQL direto, que não passa por aqui.
    """
    from sqlalchemy.orm import Session

    conn = banco.connect()
    trans = conn.begin()
    s = Session(bind=conn, join_transaction_mode="create_savepoint",
                autoflush=False, expire_on_commit=False)
    try:
        yield s
    finally:
        s.close()
        trans.rollback()
        conn.close()


@pytest.fixture
def app_real(sessao_real, monkeypatch):
    """App do ERP cujas rotas usam a MESMA sessão real do teste — assim o que
    a rota grava é desfeito junto, e o que ela lê é o cenário montado."""
    from flask import Flask
    from app.apps.erp import routes

    @contextlib.contextmanager
    def _mesma_sessao():
        yield sessao_real
    monkeypatch.setattr(routes, "get_session", _mesma_sessao)

    a = Flask(__name__)
    a.secret_key = "teste"
    a.register_blueprint(routes.bp)
    return a


def como(app, usuario_id: int):
    """Cliente HTTP já logado como o usuário dado."""
    c = app.test_client()
    with c.session_transaction() as sessao:
        sessao["erp_usuario_id"] = usuario_id
    return c


@pytest.fixture(autouse=True)
def _listas_do_painel_nao_atravessam_testes():
    """As listas de Ano/Projeto/Obra do painel ficam guardadas na memória do
    processo, com o carimbo da última carga como chave.

    Em produção isso está certo: a base só muda quando uma atualização termina,
    e aí o carimbo muda junto. Nos testes não: um teste troca o conteúdo do
    banco sem passar por atualização nenhuma, e herdaria a lista montada pelo
    teste anterior — que foi como este trecho apareceu, com a lista de um
    cenário aparecendo dentro de outro.

    Autouse porque o esquecimento não pode depender de quem escreve o teste
    lembrar dele.
    """
    try:
        from app.apps.painel import consultas
    except Exception:                 # painel indisponível: nada a esquecer
        yield
        return
    consultas.esquecer_listas()
    yield
    consultas.esquecer_listas()


# ---------------------------------------------------------------------------
# O "HOJE" DOS TESTES — por que é função, e não constante
#
# Em 12/09/2026 seis testes falharam sem que nada no sistema tivesse mudado. A
# rodada da suíte com banco de verdade dura sete minutos, começou dia 11 e
# terminou dia 12. Os seis comparavam com um `HOJE = date.today()` escrito no
# TOPO do arquivo — valor calculado uma vez, quando o pytest importa o módulo,
# lá no começo da rodada. O código do ERP, esse, pergunta as horas na hora de
# executar. Passada a meia-noite, os dois discordavam em um dia: "amanhã" para
# o teste já era "hoje" para o sistema, e a conferência de "não se recebe no
# futuro" deixava de valer.
#
# Não era defeito do ERP — era do jeito de escrever teste. E importa porque o
# GitHub Actions roda a cada envio, inclusive de madrugada: uma rodada
# vermelha sem causa real ensina a equipe a ignorar rodada vermelha.
#
# Por isso `hoje()` é FUNÇÃO: cada uso pergunta as horas no momento do uso, do
# mesmo jeito que o ERP pergunta. A janela de discordância cai de sete minutos
# para o intervalo entre duas linhas.
#
# O que isto NÃO resolve, dito sem enfeite: um teste que comece às 23:59:59.999
# ainda pode atravessar a virada no meio. Resolver isso de vez exigiria as
# funções do ERP receberem a data de fora, em vez de perguntarem ao relógio —
# mudança no código de produção, não nos testes, e que não se faz no meio de
# outra coisa.
# ---------------------------------------------------------------------------
def hoje():
    """A data de HOJE, lida no momento do uso — nunca no topo do arquivo."""
    from datetime import date as _date
    return _date.today()


# ---------------------------------------------------------------------------
# O SCHEMA DA ANÁLISE DE SPs: CONSTRUÍDO UMA VEZ, ESVAZIADO ENTRE OS TESTES
#
# ⚠️ POR QUE ISTO EXISTE, e é a maior conta da suíte. Cobrança do dono em
# 29/09/2026:
#
#     *"Está demorando meia hora, uma hora para fechar alguma coisa relativamente
#     simples. (…) Está praticamente inviável evoluir."*
#
# Ele está certo, e a causa era medível: **doze arquivos de teste refaziam o
# schema inteiro a cada teste**. Cada um fazia `DROP SCHEMA analisesps CASCADE` e
# depois executava os 36 arquivos de migração, um por um. São 727 testes com
# banco — ou seja, cerca de **26 mil execuções de arquivo SQL por rodada**, para
# construir sempre exatamente a mesma coisa.
#
# Agora o schema nasce UMA VEZ por sessão de teste e, entre um teste e outro, as
# tabelas são apenas ESVAZIADAS. Um `TRUNCATE` de todas as tabelas de um schema é
# uma instrução só, e o banco a resolve sem tocar em disco de estrutura.
#
# ⚠️ O ISOLAMENTO CONTINUA O MESMO, e isso não é negociável: cada teste começa com
# as tabelas vazias e os contadores de `id` zerados, que é exatamente o estado que
# ele tinha com o schema recém-criado. `RESTART IDENTITY` é o que garante a
# segunda parte — sem ele, o primeiro registro de um teste nasceria com id 7 em
# vez de 1, e teste que confere id quebraria por motivo errado.
#
# ⚠️ E A SEMENTE VOLTA. A migração 002 insere uma linha em `analisesps.lote`
# (id 1, conteúdo vazio) — é a gaveta do lote, que o código espera encontrar. O
# `TRUNCATE` a levaria junto, e o schema recriado a traria de volta; por isso ela
# é reposta aqui, explicitamente. Uma diferença silenciosa entre "schema novo" e
# "schema esvaziado" seria o pior resultado possível deste conserto: testes
# passando no lugar errado.
# ---------------------------------------------------------------------------
_SEMENTES_ANALISESPS = (
    # (tabela, SQL que repõe o que a migração semeou)
    # ⚠️ INSERT SECO, sem `ON CONFLICT`: a tabela `lote` não tem chave única no
    # `id` (ela é uma gaveta de uma linha só), e o `TRUNCATE` logo acima já
    # garante que não há com o que conflitar.
    ("lote", "INSERT INTO analisesps.lote (id, conteudo) VALUES (1, '')"),
)


@pytest.fixture(scope="session")
def _schema_analisesps(banco):
    """Constrói o schema `analisesps` uma única vez, pelas migrações de verdade.

    São as MESMAS que o botão "Aplicar atualizações do banco" aplica — construir o
    schema por outro caminho faria a suíte testar um banco que não existe."""
    import pathlib

    from sqlalchemy import text

    pasta = (RAIZ / "app" / "apps" / "analisesps" / "migracoes")
    with banco.connect() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS analisesps CASCADE"))
        for caminho in sorted(pasta.glob("*.sql")):
            conn.execute(text(caminho.read_text(encoding="utf-8")))
        conn.commit()
    yield
    with banco.connect() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS analisesps CASCADE"))
        conn.commit()


@pytest.fixture
def banco_analisesps(_schema_analisesps, banco, monkeypatch):
    """Um banco `analisesps` LIMPO para este teste. Substitui o refaz-tudo.

    Aponta o módulo para o banco de teste e esvazia todas as tabelas do schema —
    o mesmo estado de um schema recém-criado, sem o custo de recriá-lo."""
    from sqlalchemy import text

    from app.apps.analisesps import db as db_analisesps

    url = str(banco.url.render_as_string(hide_password=False))
    monkeypatch.setenv("DATABASE_URL", url)
    db_analisesps._engine = None

    with banco.connect() as conn:
        # As tabelas são descobertas, não escritas à mão: tabela nova numa
        # migração futura entra sozinha na limpeza. Uma lista escrita aqui
        # esqueceria a próxima, e o teste seguinte herdaria dado do anterior.
        nomes = [linha[0] for linha in conn.execute(text(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'analisesps'"))]
        if nomes:
            # ⚠️ `DELETE`, E NÃO `TRUNCATE` — medido em 29/09/2026 e o motivo
            # surpreende: o `TRUNCATE` cria um ARQUIVO NOVO para cada tabela que
            # ele esvazia. Com ~60 tabelas e 727 testes, uma rodada da suíte
            # deixava mais de um milhão de arquivos no diretório do banco. E
            # quando eles se acumulam, a consulta que mede o tamanho do banco
            # passa a levar SEGUNDOS: foram 14 s por teste, em seis testes, antes
            # de eu descobrir isto.
            #
            # `DELETE` em tabela vazia não cria arquivo nenhum e, com poucas
            # linhas (que é o caso de todo teste), é tão rápido quanto.
            #
            # A ordem não importa: `session_replication_role = replica` desliga as
            # chaves estrangeiras nesta transação, que é o que o `CASCADE` do
            # `TRUNCATE` fazia.
            conn.execute(text("SET LOCAL session_replication_role = replica"))
            for n in nomes:
                conn.execute(text(f'DELETE FROM analisesps."{n}"'))
            # ⚠️ OS CONTADORES DE `id` VOLTAM A 1. Sem isto, o primeiro registro
            # de um teste nasceria com id 7 em vez de 1 — e teste que confere id
            # quebraria por motivo errado, que é o pior jeito de quebrar.
            for seq in [l[0] for l in conn.execute(text(
                    "SELECT sequencename FROM pg_sequences "
                    " WHERE schemaname = 'analisesps'"))]:
                conn.execute(text(
                    f'ALTER SEQUENCE analisesps."{seq}" RESTART WITH 1'))
        for _tabela, sql in _SEMENTES_ANALISESPS:
            conn.execute(text(sql))
        conn.commit()

    yield
    db_analisesps._engine = None


# ⚠️ NÃO EXISTE AQUI UMA FIXTURE DE SCHEMA DO `painel`, e a ausência é decisão.
#
# Houve uma, por algumas horas em 29/09/2026, para acelerar os testes de aporte.
# Ela derrubava e esvaziava o schema `painel` — que é de outra área e tem os seus
# próprios testes, com as suas próprias fixtures. Rodando em paralelo, os dois
# caíam um em cima do outro e dezesseis testes do painel falharam sem ter defeito.
#
# Os 26 testes de aporte continuam construindo o `painel` do jeito antigo. É lento
# para eles e é o certo: acelerar 26 testes não vale mexer no chão de outra área.


@pytest.fixture
def banco_analisesps_mutilado(banco_analisesps, banco):
    """Para o teste que APAGA uma tabela ou coluna de propósito.

    ⚠️ ESTES TESTES SÃO LEGÍTIMOS E IMPORTANTES: eles simulam "a migração ainda não
    foi aplicada" — o intervalo real entre o código subir para o Render e alguém
    apertar o botão. É neles que se prova que a tela AVISA em vez de estourar.

    ⚠️ MAS ELES ESTRAGAM O SCHEMA COMPARTILHADO. Enquanto cada teste recriava tudo,
    o estrago se desfazia sozinho; com o schema construído uma vez por sessão, uma
    coluna apagada por um teste faltaria para todos os seguintes — e foi exatamente
    isso que aconteceu quando a troca foi feita: dez testes caíram de uma vez, por
    um defeito que não era deles.

    Esta fixture reconstrói o schema NO FIM. Custa o preço antigo, mas só para os
    cinco testes que precisam — e não para os outros 722."""
    yield
    from sqlalchemy import text

    pasta = (RAIZ / "app" / "apps" / "analisesps" / "migracoes")
    with banco.connect() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS analisesps CASCADE"))
        for caminho in sorted(pasta.glob("*.sql")):
            conn.execute(text(caminho.read_text(encoding="utf-8")))
        conn.commit()
