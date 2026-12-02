# -*- coding: utf-8 -*-
"""O DIÁRIO SÓ MOSTRA, E SÓ OFERECE, AS OBRAS DA PESSOA (30/11/2026).

⚑ DE ONDE VEIO. O dono, sobre uma pessoa de obra que não conseguia imprimir o
diário: *"tem uma determinada pessoa que está com perfil diário de obra, ele
não está conseguindo imprimir o diário. E eu testei aqui como administrador e
está normal (…) deu um erro aqui: 'Obra não encontrada'."*

Não era permissão: com perfil só de "Diário de obra", a folha de impressão
respondia exatamente como a tela do dia, em todas as combinações. Era ESCOPO
DE OBRA, e o estrago tinha duas metades que se somavam:

1. **A caixa de escolher obra oferecia obras que o diário recusava.** A lista
   vem de `/erp/api/obras`, larga de propósito (ela também serve para escolher
   onde ARQUIVAR documento). Abrir o dia e imprimir exigem outra coisa: as
   obras marcadas no cadastro da pessoa. Resultado medido: a caixa oferecia 2
   obras e o diário aceitava 0 — e o recado era "Obra não encontrada", que não
   explica nada a quem está na frente da tela.

2. **O quadro do mês e as pendências mostravam a empresa inteira.** Os dois
   usavam `obras_do_usuario`, que devolve None — "sem filtro de obra" — para
   quem o cadastro marca como "só o que eu lancei". Diário não tem autoria que
   sirva de recorte: quem escreve o dia não é dono do dia. É a mesma armadilha
   das Locações (11/09/2026) e do detalhe da obra (27/11/2026), no terceiro
   lugar.

A regra que este arquivo tranca: **no diário, as seis portas respondem pelo
mesmo escopo** — o de registro sem autor. Oferecer o que se recusa é defeito,
e mostrar o que não se pode abrir é brecha.
"""
from __future__ import annotations

import pytest

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.db.models.cadastros import (
    EscopoVisao, Obra, PerfilUsuario as P, Usuario, UsuarioObra,
)

from conftest import como

pytestmark = pytest.mark.banco


@pytest.fixture
def cenario(sessao_real):
    s = sessao_real
    a = Obra(codigo="DIA-A", nome="Creche do diário")
    b = Obra(codigo="DIA-B", nome="Escola alheia")
    s.add_all([a, b])
    s.flush()

    def pessoa(nome, email, perfil, escopo, tudo=False):
        # ⚠️ `ve_todas_as_obras` VAI EXPLÍCITO, e isso não é zelo: sem valor na
        # coluna, `_ve_por_obra` cai na lista de cargos antiga (`PRESOS_A_OBRA`)
        # e o supervisor viraria "preso a obra" — o teste passaria pelo motivo
        # errado, testando um caminho que nenhuma pessoa real percorre. Toda
        # pessoa salva pela tela de cadastro tem a coluna preenchida.
        u = Usuario(nome=nome, email=email, senha_hash=gerar_hash("senha-de-teste"),
                    perfil=perfil, escopo_visao=escopo, ve_todas_as_obras=tudo)
        s.add(u)
        s.flush()
        return u

    # O caso do dono: enxerga "só o que eu lancei" (PROPRIOS) — era este que
    # passava por `obras_do_usuario` sem recorte nenhum.
    por_autoria = pessoa("Supervisor", "sup.diario@bws.test",
                         P.SUPERVISOR_OBRA, EscopoVisao.PROPRIOS)
    s.add(UsuarioObra(usuario_id=por_autoria.id, obra_id=a.id))
    # A pessoa de obra, recortada por obra desde sempre.
    da_obra = pessoa("Administrativo da A", "adm.diario@bws.test",
                     P.ADMINISTRATIVO_OBRA, EscopoVisao.OBRAS_DESIGNADAS)
    s.add(UsuarioObra(usuario_id=da_obra.id, obra_id=a.id))
    # E a mesma pessoa SEM obra marcada: o estado exato de quem não conseguia
    # imprimir.
    sem_obra = pessoa("Administrativo sem obra", "semobra.diario@bws.test",
                      P.ADMINISTRATIVO_OBRA, EscopoVisao.OBRAS_DESIGNADAS)
    chefe = pessoa("Marcelo", "chefe.diario@bws.test", P.ADMIN,
                   EscopoVisao.PROPRIOS, tudo=True)
    s.flush()
    return {"a": a, "b": b, "por_autoria": por_autoria, "da_obra": da_obra,
            "sem_obra": sem_obra, "chefe": chefe}


def _oferecidas(app_real, usuario) -> set[str]:
    """As obras que a CAIXA do diário monta — o filtro da tela, em Python.

    A tela filtra por `no_meu_alcance`; este ajudante faz a mesma conta, para
    que a promessa da rota e a da tela não possam divergir em silêncio.
    """
    r = como(app_real, usuario.id).get("/erp/api/obras")
    assert r.status_code == 200
    return {o["codigo"] for o in (r.get_json().get("obras") or [])
            if o.get("no_meu_alcance") is not False}


def _no_quadro(app_real, usuario) -> set[str]:
    r = como(app_real, usuario.id).get("/erp/api/diario/quadro?ano=2026&mes=11")
    assert r.status_code == 200
    corpo = r.get_json()
    linhas = corpo.get("obras") or corpo.get("linhas") or []
    return {l.get("codigo") for l in linhas}


def _na_busca(app_real, usuario, termo: str) -> set[int]:
    """A busca por TEXTO — a porta mais larga das quatro, e a que vaza mais.

    Ela não devolve o estado do dia: devolve o que foi ESCRITO. Procurar por
    "acidente" ou pelo nome de um fiscal varria o relato de todas as obras.
    """
    r = como(app_real, usuario.id).get(f"/erp/api/diario/procurar?q={termo}")
    assert r.status_code == 200, r.get_data(as_text=True)[:200]
    corpo = r.get_json()
    achados = corpo.get("achados") or corpo.get("diarios") or corpo.get("itens") or []
    return {a.get("obra_id") for a in achados}


def _nas_pendencias(app_real, usuario) -> set[str]:
    r = como(app_real, usuario.id).get("/erp/api/diario/pendencias")
    assert r.status_code == 200
    return {o.get("codigo") for o in (r.get_json().get("obras") or [])}


# --------------------------------------------------------------- a caixa
def test_a_caixa_so_oferece_o_que_o_diario_aceita(cenario, app_real):
    """O conserto do defeito que ele encontrou: oferecer = aceitar."""
    assert _oferecidas(app_real, cenario["por_autoria"]) == {"DIA-A"}
    assert _oferecidas(app_real, cenario["da_obra"]) == {"DIA-A"}
    assert _oferecidas(app_real, cenario["sem_obra"]) == set()
    assert _oferecidas(app_real, cenario["chefe"]) == {"DIA-A", "DIA-B"}


def test_a_lista_larga_continua_larga_para_arquivar_documento(cenario, app_real):
    """A rota NÃO fechou: só passou a DIZER o que cada um alcança.

    Fechar a lista inteira deixaria o lançador sem conseguir arquivar
    documento numa obra — a razão pela qual ela é larga desde 11/09/2026.
    """
    r = como(app_real, cenario["por_autoria"].id).get("/erp/api/obras")
    assert {o["codigo"] for o in r.get_json()["obras"]} == {"DIA-A", "DIA-B"}


# ------------------------------------------- o quadro e as pendências
def test_o_quadro_do_mes_nao_mostra_a_empresa_inteira(cenario, app_real):
    """A brecha: com `obras_do_usuario`, aqui vinham as DUAS obras."""
    assert _no_quadro(app_real, cenario["por_autoria"]) == {"DIA-A"}
    assert _no_quadro(app_real, cenario["da_obra"]) == {"DIA-A"}
    assert _no_quadro(app_real, cenario["sem_obra"]) == set()
    assert _no_quadro(app_real, cenario["chefe"]) == {"DIA-A", "DIA-B"}


def test_as_pendencias_tambem_nao(cenario, app_real):
    assert _nas_pendencias(app_real, cenario["por_autoria"]) == {"DIA-A"}
    assert _nas_pendencias(app_real, cenario["sem_obra"]) == set()
    assert _nas_pendencias(app_real, cenario["chefe"]) == {"DIA-A", "DIA-B"}


def test_a_busca_por_texto_nao_varre_a_empresa_inteira(cenario, app_real,
                                                       sessao_real):
    """A quarta porta, achada varrendo as outras três (30/11/2026)."""
    from sqlalchemy import text as _t
    for obra, relato in ((cenario["a"], "concretagem da laje"),
                         (cenario["b"], "concretagem do radier")):
        sessao_real.execute(_t(
            "INSERT INTO diarios_obra (obra_id, data, relato) "
            "VALUES (:o, '2026-11-20', :r)"), {"o": obra.id, "r": relato})
    sessao_real.flush()

    assert _na_busca(app_real, cenario["por_autoria"], "concretagem") \
        == {cenario["a"].id}
    assert _na_busca(app_real, cenario["sem_obra"], "concretagem") == set()
    assert _na_busca(app_real, cenario["chefe"], "concretagem") \
        == {cenario["a"].id, cenario["b"].id}


# ----------------------------------------------- abrir o dia e imprimir
@pytest.mark.parametrize("quem,obra,esperado", [
    ("por_autoria", "a", 200),
    ("por_autoria", "b", 404),
    ("da_obra", "a", 200),
    ("da_obra", "b", 404),
    ("sem_obra", "a", 404),
    ("chefe", "b", 200),
])
def test_imprimir_responde_igual_a_abrir_o_dia(cenario, app_real, quem, obra,
                                               esperado):
    """A folha de imprimir não tem regra própria — e é isso que se tranca.

    Fora do escopo responde 404 "não encontrado", nunca 403: dizer "sem
    permissão" para um número que existe confirmaria a existência dele.
    """
    c = como(app_real, cenario[quem].id)
    oid = cenario[obra].id
    dia = c.get(f"/erp/api/diario/{oid}?data=2026-11-20")
    papel = c.get(f"/erp/obras/diario/papel/{oid}?de=2026-11-01&ate=2026-11-30")
    assert dia.status_code == esperado
    assert papel.status_code == esperado, (
        "a folha de imprimir divergiu da tela do dia — foi essa divergência "
        "que fez o dono ver 'Obra não encontrada' só na impressão")
