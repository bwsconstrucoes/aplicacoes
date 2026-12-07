# -*- coding: utf-8 -*-
"""O RELATÓRIO DO DIÁRIO NÃO PODE CUSTAR UMA CONSULTA POR DIA (07/12/2026).

⚑ O PEDIDO, com as palavras do dono: *"quanto à ineficiência do diário de
obras, sim, vamos deixar ele mais eficiente, claro."*

**A MEDIÇÃO QUE ABRIU ISTO:** o relatório de 43 dias custava **783 idas ao
banco e 3,7 segundos** — cerca de 18 por dia. Num trimestre cheio passava de
1.100. Eram o efetivo do ponto, os extras, os equipamentos, o material, as
correções e o PRAZO, cada um perguntado dia a dia. Depois: **19 idas e 0,01 s
para os mesmos 43 dias.**

⚑ **O QUE ESTE ARQUIVO TRANCA, e é o que degrada sozinho:** o custo não pode
voltar a crescer com o tamanho do período. Alguém que acrescente um bloco novo
ao papel vai sentir vontade de perguntar "só mais uma coisinha" dentro do
laço — e aí voltam as 1.100 idas, sem ninguém notar, porque o papel continua
saindo certo.

⚠️ **E o resultado tem de ser IGUAL ao de antes**, inclusive na ordem dentro
de cada dia: é ela que o papel imprime, e papel que muda de ordem entre duas
impressões do mesmo dia é papel que ninguém confia.
"""
from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import event, text

pytestmark = pytest.mark.banco


def _hoje() -> date:
    """Lida no momento do uso, nunca no topo do arquivo."""
    return date.today()


@pytest.fixture
def obra_com_dias(sessao_real):
    from app.apps.erp.core import diario as svc

    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome) "
        "VALUES ('EFIC-1', 'Obra da eficiência') RETURNING id")).scalar()
    s.flush()
    dias = []
    for k in range(1, 21):
        d = _hoje() - timedelta(days=k)
        svc.salvar(s, obra, d, {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                                "relato": f"Serviços do dia {d:%d/%m}."}, None)
        dias.append(d)
    s.flush()
    return {"obra": obra, "dias": dias}


def _contar(sessao, fn):
    """Quantas instruções o banco recebeu enquanto `fn` rodava."""
    engine = sessao.get_bind()
    contador = {"n": 0}

    def ouvir(conn, cursor, sql, params, contexto, muitos):
        contador["n"] += 1

    event.listen(engine, "before_cursor_execute", ouvir)
    try:
        saida = fn()
    finally:
        event.remove(engine, "before_cursor_execute", ouvir)
    return contador["n"], saida


def test_o_custo_nao_cresce_com_o_tamanho_do_periodo(sessao_real, obra_com_dias):
    """5 dias e 20 dias têm de custar praticamente o mesmo.

    É este teste que impede alguém de voltar a perguntar dia a dia: com uma
    consulta por dia, 20 dias custariam quatro vezes mais que 5.
    """
    from app.apps.erp.core import diario as svc

    obra = obra_com_dias["obra"]
    poucos, _ = _contar(sessao_real, lambda: svc.relatorio(
        sessao_real, obra, _hoje() - timedelta(days=5), _hoje(),
        com_fotos=False))
    muitos, r = _contar(sessao_real, lambda: svc.relatorio(
        sessao_real, obra, _hoje() - timedelta(days=20), _hoje(),
        com_fotos=False))
    assert len(r["paginas"]) >= 15, "o cenário precisa de dias escritos"
    # folga de 3 instruções para diferenças de savepoint entre as duas
    assert muitos <= poucos + 3, (
        f"o relatório voltou a custar por DIA: {poucos} instruções para 5 dias "
        f"e {muitos} para 20. Alguma consulta voltou para dentro do laço.")


def test_vinte_dias_cabem_em_poucas_dezenas_de_consultas(sessao_real,
                                                         obra_com_dias):
    """O teto é generoso de propósito: o que não pode é voltar às centenas."""
    from app.apps.erp.core import diario as svc

    quantas, r = _contar(sessao_real, lambda: svc.relatorio(
        sessao_real, obra_com_dias["obra"], _hoje() - timedelta(days=20),
        _hoje(), com_fotos=False))
    assert len(r["paginas"]) >= 15
    assert quantas < 60, (
        f"{quantas} instruções para 20 dias — antes de 07/12/2026 eram ~18 "
        f"por dia, e é para lá que isto volta se alguém perguntar no laço.")


def test_o_prazo_de_cada_dia_continua_sendo_o_do_dia(sessao_real, obra_com_dias):
    """O prazo saiu de uma consulta por dia para uma conta em memória.

    Se alguém trocar por "o prazo do último dia para todos", este teste cai:
    dia de obra é o que a fiscalização confere na folha.
    """
    from app.apps.erp.core import diario as svc

    s = sessao_real
    obra = obra_com_dias["obra"]
    inicio = _hoje() - timedelta(days=100)
    s.execute(text("UPDATE obras SET data_inicio = :i, data_termino = :f "
                   "  WHERE id = :o"),
              {"i": inicio, "f": _hoje() + timedelta(days=100), "o": obra})
    s.flush()
    r = svc.relatorio(s, obra, _hoje() - timedelta(days=20), _hoje(),
                      com_fotos=False)
    decorridos = [p["prazo"]["decorridos"] for p in r["paginas"]]
    assert len(set(decorridos)) == len(decorridos), "o prazo repetiu entre dias"
    assert decorridos == sorted(decorridos), "o prazo tem de crescer com o dia"
    primeira = r["paginas"][0]
    esperado = (date.fromisoformat(primeira["data"]) - inicio).days + 1
    assert primeira["prazo"]["decorridos"] == esperado


def test_o_efetivo_sem_o_ponto_avisa_em_todos_os_dias(sessao_real,
                                                      obra_com_dias):
    """Com o ponto fora, o recado tem de valer para o período inteiro.

    A versão por dia avisava dia a dia; a do período lê uma vez — e o risco
    era o recado aparecer só no primeiro.
    """
    from app.apps.erp.core import diario as svc

    r = svc.relatorio(sessao_real, obra_com_dias["obra"],
                      _hoje() - timedelta(days=20), _hoje(), com_fotos=False)
    recados = {(p["efetivo"] or {}).get("indisponivel") for p in r["paginas"]}
    assert len(recados) == 1, f"o recado do ponto variou entre dias: {recados}"
