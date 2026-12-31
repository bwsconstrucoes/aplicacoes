# ============================================================================
# BWS ERP — db/database.py
# Conexão com o PostgreSQL (Render). Camada única de acesso.
# Inicialização PREGUIÇOSA + carregamento automático de .env (dev local).
# ============================================================================
from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator, Optional

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

_engine: Optional[Engine] = None
_SessionLocal: Optional[sessionmaker] = None


def _carregar_dotenv() -> None:
    """Carrega variáveis de um arquivo .env na raiz do projeto (dev local).
    Sem dependência externa; variáveis já definidas no ambiente têm prioridade
    (comportamento do Render preservado)."""
    # raiz do monorepo (…/aplicacoes) — no Render as variáveis vêm do ambiente
    raiz = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))
    caminho = os.path.join(raiz, ".env")
    if not os.path.isfile(caminho):
        return
    try:
        with open(caminho, "r", encoding="utf-8-sig") as f:
            for linha in f:
                linha = linha.strip()
                if not linha or linha.startswith("#") or "=" not in linha:
                    continue
                chave, _, valor = linha.partition("=")
                chave = chave.strip()
                valor = valor.strip().strip('"').strip("'")
                if chave and chave not in os.environ:
                    os.environ[chave] = valor
    except OSError:
        pass


def _montar_url() -> str:
    _carregar_dotenv()
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError(
            "DATABASE_URL não definida. Configure a variável de ambiente com a "
            "connection string do PostgreSQL (painel do Render > Database > Connect)."
        )
    if url.startswith("postgres://"):
        url = url.replace("postgres://", "postgresql+psycopg2://", 1)
    elif url.startswith("postgresql://") and "+psycopg2" not in url:
        url = url.replace("postgresql://", "postgresql+psycopg2://", 1)
    return url


# ---------------------------------------------------------------------------
# AS LINHAS ABERTAS COM O BANCO — 15/12/2026
#
# Falar com o banco exige uma linha aberta, e abrir uma do zero é lento. Por
# isso o sistema mantém um punhado sempre aberta e vai revezando. Quando elas
# acabam, o pedido seguinte NÃO dá erro: ele ESPERA, segurando uma das linhas
# de atendimento do servidor. O sintoma é tudo lento ao mesmo tempo com CPU e
# memória tranquilas — exatamente o que o dono vinha sentindo.
#
# ⚠️ ERAM 10 (5 + 5), E A TRAVA ERA NOSSA. As métricas do Render de 15/12
# mostraram o banco aceitando **100** conexões e o uso real parado em **12 a
# 18** o dia inteiro. Era uma central de 100 ramais com 10 habilitados — e
# esse punhado é dividido por TUDO: ERP, ponto, Análise de SPs, Painel,
# chatbot, os trabalhos de fundo e o relógio. Pior: há rota que toma DUAS de
# uma vez (o ponto abre a conexão dele e, com ela aberta, pede a do ERP, em
# `ponto/app_documentos.py`).
#
# ⚑ O QUE ISTO RESOLVE E O QUE NÃO: acaba com a fila POR CONEXÃO. Consulta
# lenta continua lenta — e com 20 linhas cabem 20 consultas lentas ao mesmo
# tempo. O alívio é de quem só queria uma coisa rápida e estava atrás delas.
#
# ⚠️ E NÃO É DE GRAÇA DO LADO DO BANCO: cada linha aberta consome memória
# dele. Com o plano de 256 MB, 20 era o teto confortável; subir muito mais
# pede plano maior. Por isso o número é AJUSTÁVEL pelo ambiente, sem
# republicar: `ERP_POOL_CONEXOES` (padrão 10, e o total é o dobro — metade
# fixa, metade de folga).
# ---------------------------------------------------------------------------
def _tamanho_do_pool() -> int:
    try:
        n = int(os.getenv("ERP_POOL_CONEXOES", "10"))
    except ValueError:
        return 10
    # Teto de sanidade: 50 fixas + 50 de folga já passa do que um plano
    # pequeno aguenta, e número absurdo aqui derruba o banco, não o ERP.
    return max(2, min(n, 50))


def obter_engine() -> Engine:
    global _engine, _SessionLocal
    if _engine is None:
        linhas = _tamanho_do_pool()
        _engine = create_engine(
            _montar_url(), pool_size=linhas, max_overflow=linhas,
            pool_pre_ping=True, pool_recycle=300, future=True,
        )
        _SessionLocal = sessionmaker(bind=_engine, autoflush=False,
                                     expire_on_commit=False, future=True)
    return _engine


def reiniciar_engine() -> None:
    """Descarta a engine atual para a próxima consulta recriá-la lendo
    DATABASE_URL de novo. Uso exclusivo da suíte de testes, que aponta o
    processo para um banco descartável — ver tests/conftest.py, onde fica a
    trava que impede apontar para qualquer banco que não seja local."""
    global _engine, _SessionLocal
    if _engine is not None:
        _engine.dispose()
    _engine = None
    _SessionLocal = None


def _fabrica() -> sessionmaker:
    obter_engine()
    assert _SessionLocal is not None
    return _SessionLocal


class Base(DeclarativeBase):
    """Base declarativa única para todos os models do sistema."""


@contextmanager
def get_session() -> Iterator[Session]:
    session = _fabrica()()
    try:
        yield session
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def get_db() -> Iterator[Session]:
    """Dependência para o FastAPI (Depends(get_db))."""
    session = _fabrica()()
    try:
        yield session
    finally:
        session.close()
