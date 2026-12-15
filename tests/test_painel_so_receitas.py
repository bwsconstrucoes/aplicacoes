# -*- coding: utf-8 -*-
"""
"Atualizar só as receitas" — o botão rápido (14/12/2026).

O dono: "queria um botão que eu pudesse atualizar somente receitas, que é
rápido." A atualização do dia lê os títulos a pagar, um mês de pagamentos das
duas naturezas, os cadastros, a planilha de projetos e as obras dos
lançamentos de conta, e refaz o fato inteiro (~8 min).

O que se prova aqui é mais o que o botão NÃO TOCA do que o que ele faz:
uma atualização "só de receitas" que apagasse um pagamento, ou regravasse uma
despesa com dado velho, estragaria justamente o lado que ninguém foi conferir.
"""
from __future__ import annotations

import datetime as dt
import os

import pytest

from tests.test_painel_carga import _categoria_do_omie, _movimento_do_omie, _titulo_do_omie

HOJE = dt.date.today()


def _dia(dias_atras: int) -> str:
    return (HOJE - dt.timedelta(days=dias_atras)).strftime("%d/%m/%Y")


def _movimento(codigo, natureza="R", dias_atras=3, valor=1000.0, titulo=True):
    mv = _movimento_do_omie(codigo, pago=valor)
    mv["detalhes"]["cNatureza"] = natureza
    mv["detalhes"]["dDtPagamento"] = _dia(dias_atras)
    if natureza == "P":
        mv["detalhes"]["cGrupo"] = "CONTA_A_PAGAR"
    if not titulo:
        mv["detalhes"].pop("nCodTitulo")
    return mv


# ===========================================================================
# 1. Sem banco
# ===========================================================================
def test_so_entra_recebimento_de_titulo():
    from app.apps.painel.sync import espelho
    assert espelho._e_recebimento_com_titulo(_movimento(1, "R"))
    assert espelho._e_recebimento_com_titulo(_movimento(1, " r "))
    assert not espelho._e_recebimento_com_titulo(_movimento(1, "P"))
    # rendimento, tarifa, transferência lançados direto na conta: ficam para a do dia
    assert not espelho._e_recebimento_com_titulo(_movimento(1, "R", titulo=False))


def test_o_modo_existe_com_nome_passos_e_botao():
    from pathlib import Path
    from app.apps.painel import andamento, tarefas
    assert "receitas" in tarefas.MODOS and tarefas.ROTULOS["receitas"] == "Só as receitas"
    # logo depois da atualização do dia: é a mesma, recortada
    assert list(tarefas.MODOS)[:2] == ["rapida", "receitas"]
    assert andamento.PASSOS_POR_MODO["receitas"] == [
        andamento.TITULOS_A_RECEBER, andamento.RECEBIMENTOS, andamento.RECALCULO]
    tela = Path("app/apps/painel/templates/painel_config.html").read_text(encoding="utf-8")
    assert "{% elif chave == 'receitas' %}Atualizar só as receitas" in tela


def test_o_modo_le_so_receitas_e_refaz_so_receitas(monkeypatch):
    """A do dia lê títulos a pagar, planilha e obras de lançamento de conta, e
    refaz tudo. Esta não pode chamar nada disso."""
    import contextlib

    from app.apps.painel import tarefas
    from app.apps.painel import db as painel_db
    from app.apps.painel.sync import espelho, fato

    chamado = []
    monkeypatch.setattr(espelho, "definir_progresso", lambda *a, **k: None)
    monkeypatch.setattr(espelho, "sync_so_receitas", lambda *a, **k: chamado.append("receitas"))
    proibido = lambda nome: lambda *a, **k: (_ for _ in ()).throw(AssertionError(nome))  # noqa: E731
    monkeypatch.setattr(espelho, "sync_incremental", proibido("leu tudo do OMIE"))
    monkeypatch.setattr(espelho, "atualizar_projetos", proibido("leu a planilha"))
    monkeypatch.setattr(tarefas, "_ler_apropriacoes", proibido("leu as obras dos lançamentos de conta"))
    monkeypatch.setattr(fato, "reconstruir", proibido("refez o fato inteiro"))
    monkeypatch.setattr(fato, "reconstruir_so_receitas", lambda conn: chamado.append("refez") or (340, 12))
    monkeypatch.setattr(tarefas, "_releitura_pendente", lambda *a: False)
    monkeypatch.setattr(tarefas, "_carimbar", lambda *a, **k: None)
    monkeypatch.setattr(painel_db, "conexao", lambda: contextlib.nullcontext(object()))
    fechou = {}
    monkeypatch.setattr(tarefas, "_fechar_execucao",
                        lambda conn, eid, ok, msg, n=None: fechou.update(ok=ok, mensagem=msg, n=n))

    assert tarefas.executar_trabalho("receitas", 1) is True
    assert chamado == ["receitas", "refez"]
    assert fechou["ok"] and fechou["n"] == 340
    assert "340 linhas de receita e 12 recebimentos" in fechou["mensagem"]


# ===========================================================================
# 2. Com banco
# ===========================================================================
banco = pytest.mark.banco


class OmieFalso:
    """Só o que o botão pode pedir. Pedir títulos a pagar é falha do teste."""

    def __init__(self, receber=(), movimentos=(), recusa_natureza=False):
        self.receber, self.movimentos = list(receber), list(movimentos)
        self.recusa_natureza = recusa_natureza
        self.pedidos = []

    def listar_contas_receber(self, *, param_extra=None, **_):
        self.pedidos.append(("receber", dict(param_extra or {})))
        yield 1, 1, len(self.receber), self.receber

    def listar_contas_pagar(self, **_):
        raise AssertionError("o botão de receitas não pode ler os títulos a pagar")

    def listar_movimentos(self, *, param_extra=None, **_):
        param = dict(param_extra or {})
        self.pedidos.append(("movimentos", param))
        if self.recusa_natureza and "cNatureza" in param:
            raise RuntimeError("Tag [CNATUREZA] não faz parte da estrutura do tipo complexo")
        # sem o filtro o OMIE devolveria as duas naturezas: a janela inteira
        yield 1, 1, len(self.movimentos), self.movimentos


@pytest.fixture()
def base_de_receitas():
    from tests.conftest import VARIAVEL_BANCO_TESTE, url_de_teste_segura
    bruto = os.environ.get(VARIAVEL_BANCO_TESTE, "").strip()
    if not bruto:
        pytest.skip(f"{VARIAVEL_BANCO_TESTE} não definida — testes com banco pulados")
    os.environ["DATABASE_URL"] = url_de_teste_segura(bruto)

    from app.apps.painel import consultas
    from app.apps.painel import db as painel_db
    from app.apps.painel import migracoes_runner
    from app.apps.painel.sync import espelho, projetos
    painel_db._engine = None
    assert not migracoes_runner.aplicar_pendentes().get("erro")

    tabelas = ("fato", "fato_recebimentos", "titulos", "rateio", "movimentos",
               "movimentos_sem_titulo", "cat", "clientes", "contas_correntes",
               "depto_projeto", "sync_state")

    def _limpar():
        with painel_db.conexao() as conn:
            for tabela in tabelas:
                conn.execute(f"TRUNCATE TABLE {tabela}")
            conn.commit()

    _limpar()
    with painel_db.conexao() as conn:
        receber = _titulo_do_omie(1, valor=1000.0, natureza="R", status_titulo="A RECEBER")
        pagar = _titulo_do_omie(2, valor=400.0, status_titulo="PAGO")
        espelho.gravar_titulos(conn, [receber], "R")
        espelho.gravar_titulos(conn, [pagar], "P")
        espelho.gravar_categorias(conn, [_categoria_do_omie()])
        espelho.gravar_clientes(conn, [{"codigo_cliente_omie": 555, "razao_social": "CLIENTE TAL",
                                        "nome_fantasia": "", "cnpj_cpf": ""}])
        projetos.gravar(conn, {"D1": "ALFA"})
        espelho.gravar_movimentos(conn, [
            _movimento(2, "P", dias_atras=3, valor=400.0),      # pagamento na janela
            _movimento(77, "R", dias_atras=5, valor=10.0),      # recebimento que o OMIE não tem mais
            _movimento(88, "R", dias_atras=200, valor=50.0),    # recebimento fora da janela
            _movimento(None, "R", dias_atras=2, valor=5.0, titulo=False),  # lançamento de conta
        ])
        hoje_iso = dt.datetime.now().isoformat(timespec="seconds")
        for entidade, dalt in (("contareceber", "01/03/2025"), ("contapagar", "01/03/2025"),
                               ("movimentos", None)):
            conn.execute("INSERT INTO sync_state (entidade, ultima_dalt, ultima_sync, total_registros)"
                         " VALUES (?, ?, ?, 0)", (entidade, dalt, hoje_iso))
        conn.commit()
    consultas.esquecer_listas()
    yield
    _limpar()
    painel_db._engine = None


def _movimentos():
    from app.apps.painel.db import consultar
    return sorted((c, n.strip(), float(v)) for c, n, v in consultar(
        "SELECT COALESCE(ncodtitulo, 0), cnatureza, nvalpago FROM movimentos"))


@banco
def test_le_so_receitas_e_nao_toca_no_resto(base_de_receitas):
    from app.apps.painel.db import consultar
    from app.apps.painel.sync import espelho

    titulo_alterado = _titulo_do_omie(1, valor=1200.0, natureza="R", status_titulo="RECEBIDO")
    titulo_alterado["info"]["dAlt"] = _dia(0)
    omie = OmieFalso(receber=[titulo_alterado], movimentos=[_movimento(1, "R", dias_atras=1, valor=1200.0)])
    pagar_antes = consultar("SELECT ultima_dalt, ultima_sync FROM sync_state WHERE entidade='contapagar'")
    mov_antes = consultar("SELECT ultima_sync FROM sync_state WHERE entidade='movimentos'")

    r = espelho.sync_so_receitas(cli=omie)

    assert (r["apagados"], r["gravados"]) == (1, 1)
    # o pagamento, o recebimento fora da janela e o lançamento de conta ficaram;
    # o recebimento que sumiu do OMIE saiu; o novo entrou
    assert _movimentos() == [(1, "R", 1200.0), (2, "P", 400.0), (88, "R", 50.0)]
    assert consultar("SELECT COUNT(*) FROM movimentos_sem_titulo")[0][0] == 1
    # o título a receber foi relido; o a pagar, não
    assert float(consultar("SELECT valor_documento FROM titulos WHERE codigo_lancamento_omie = 1")[0][0]) == 1200.0
    assert consultar("SELECT ultima_dalt FROM sync_state WHERE entidade='contareceber'")[0][0] == _dia(0)
    assert consultar("SELECT ultima_dalt, ultima_sync FROM sync_state WHERE entidade='contapagar'") == pagar_antes
    # a janela de pagamentos não foi relida inteira: o marcador dela não anda
    assert consultar("SELECT ultima_sync FROM sync_state WHERE entidade='movimentos'") == mov_antes
    # pediu ao OMIE só os de receber, na mesma janela de um mês da atualização do dia
    pedido = [p for o, p in omie.pedidos if o == "movimentos"][0]
    assert pedido["cNatureza"] == "R"
    assert pedido["dDtPagtoDe"] == (HOJE - dt.timedelta(days=espelho.DIAS_REVISADOS_NA_ATUALIZACAO)).strftime("%d/%m/%Y")


@banco
def test_se_o_omie_recusar_o_filtro_le_tudo_e_separa_aqui(base_de_receitas):
    """O filtro de natureza da listagem de movimentos não foi confirmado contra
    o OMIE real. Se ele recusar, a leitura segue sem — e o pagamento que vier
    junto NÃO pode ser gravado de novo (já está lá, e duplicaria)."""
    from app.apps.painel.sync import espelho
    omie = OmieFalso(recusa_natureza=True, movimentos=[
        _movimento(1, "R", dias_atras=1, valor=1000.0),
        _movimento(2, "P", dias_atras=3, valor=400.0),
        _movimento(None, "R", dias_atras=2, valor=5.0, titulo=False)])
    r = espelho.sync_so_receitas(cli=omie)
    assert [("cNatureza" in p) for o, p in omie.pedidos if o == "movimentos"] == [True, False]
    assert r["gravados"] == 1
    assert _movimentos() == [(1, "R", 1000.0), (2, "P", 400.0), (88, "R", 50.0)]


@banco
def test_falha_no_meio_nao_deixa_a_janela_apagada(base_de_receitas):
    from app.apps.painel.sync import espelho

    class OmieQueCai(OmieFalso):
        def listar_movimentos(self, *, param_extra=None, **_):
            yield 1, 2, 2, [_movimento(1, "R", dias_atras=1)]
            raise RuntimeError("o OMIE caiu na página 2")

    antes = _movimentos()
    with pytest.raises(RuntimeError):
        espelho.sync_so_receitas(cli=OmieQueCai())
    assert _movimentos() == antes


@banco
def test_refaz_so_as_linhas_de_receita(base_de_receitas):
    """As linhas de despesa e as de lançamento de conta não são regravadas —
    nem com dado novo do espelho: elas são da atualização do dia."""
    from app.apps.painel import consultas
    from app.apps.painel.db import conexao, consultar
    from app.apps.painel.sync import fato

    with conexao() as conn:
        fato.reconstruir(conn)
    despesas_antes = consultar("SELECT codigo_lancamento, pago_recebido, a_pagar_receber FROM fato"
                               " WHERE tipo = '2. Contas a Pagar' ORDER BY 1")
    cc_antes = consultar("SELECT COUNT(*) FROM fato WHERE observacao = ?", (fato.MARCA_LANCAMENTO_CC,))
    assert despesas_antes and cc_antes[0][0] == 1
    # 1.000 do título a receber + 5 do lançamento de conta (rendimento, por exemplo)
    assert consultas.resultado_dre(consultas.Filtros())["receita"] == pytest.approx(1005.0)

    # o espelho muda dos dois lados: a receita subiu, a despesa também
    with conexao() as conn:
        conn.execute("UPDATE titulos SET valor_documento = 1500 WHERE codigo_lancamento_omie = 1")
        conn.execute("UPDATE titulos SET valor_documento = 999 WHERE codigo_lancamento_omie = 2")
        conn.commit()
        n_fato, n_receb = fato.reconstruir_so_receitas(conn)

    assert n_fato >= 1 and n_receb >= 0
    consultas.esquecer_listas()
    # o título subiu para 1.500; os 5 do lançamento de conta continuam lá
    assert consultas.resultado_dre(consultas.Filtros())["receita"] == pytest.approx(1505.0)
    assert consultar("SELECT codigo_lancamento, pago_recebido, a_pagar_receber FROM fato"
                     " WHERE tipo = '2. Contas a Pagar' ORDER BY 1") == despesas_antes
    assert consultar("SELECT COUNT(*) FROM fato WHERE observacao = ?",
                     (fato.MARCA_LANCAMENTO_CC,)) == cc_antes
    # e nenhuma linha de receita de título ficou duplicada
    assert consultar("SELECT COUNT(*) FROM fato WHERE codigo_lancamento = 1"
                     "   AND observacao IS DISTINCT FROM ?", (fato.MARCA_LANCAMENTO_CC,))[0][0] == \
        n_fato


@banco
def test_o_cabecalho_diz_que_so_as_receitas_foram_atualizadas(base_de_receitas):
    from app.apps.painel import consultas
    from app.apps.painel.db import conexao
    with conexao() as conn:
        conn.execute("DELETE FROM execucoes")
        conn.execute("INSERT INTO execucoes (tipo, disparo, inicio, fim, ok, mensagem)"
                     " VALUES ('rapida', 'agendado', now() - interval '10 hours',"
                     "         now() - interval '9 hours', true, 'ok')")
        conn.execute("INSERT INTO execucoes (tipo, disparo, inicio, fim, ok, mensagem)"
                     " VALUES ('receitas', 'manual', now() - interval '2 minutes', now(), true, 'ok')")
        conn.commit()
    try:
        a = consultas.atualizado_em()
        assert a["so_receitas"] and a["resto_em"] is not None
        assert (a["fim"] - a["resto_em"]).total_seconds() > 8 * 3600
    finally:
        with conexao() as conn:
            conn.execute("DELETE FROM execucoes")
            conn.commit()
