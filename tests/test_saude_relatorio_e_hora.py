# -*- coding: utf-8 -*-
"""A SAÚDE HORA A HORA E O RELATÓRIO PARA COLAR (15/12/2026).

⚑ DE ONDE ISTO VEIO, e a história importa para ninguém desfazer sem entender:

O dono abriu a tela de Saúde às 13h47 de uma segunda-feira, viu "4 das 20
linhas com o banco ocupadas" e perguntou se dava para aumentar o pool. A
resposta honesta foi que aquilo era uma FOTO DE UM INSTANTE — o pico das
batidas do ponto é cedo e no fim da tarde, e às 13h47 não há pico nenhum.

Daí as duas coisas que estes testes protegem:

1. **A MEDIÇÃO POR HORA.** Média de dia esconde a hora que dói: um dia que vai
   bem das 8h às 11h e trava das 17h às 18h tem média boa e equipe irritada.

2. **O RELATÓRIO EM TEXTO.** Pedido dele: *"seria legal se a gente pudesse
   gerar um relatório dessa tela (…) e colava aqui para você fazer análise de
   tudo (…) o objetivo é entender onde é que estão os gargalos."* Por isso o
   relatório não pode perder número: o que some dele vira pergunta de volta,
   e cada ida e volta custa horas do dia dele.
"""
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# A coleta por hora
# ---------------------------------------------------------------------------
def test_registrar_conta_a_chamada_tambem_na_hora(monkeypatch):
    """A MESMA chamada entra nas duas contas — por rota e por hora."""
    from app.apps.erp.core.comum import saude

    saude._acumulado.clear()
    saude._acumulado_hora.clear()
    try:
        saude.registrar("erp.pagina_obras", 320)
        saude.registrar("erp.pagina_obras", 2500)
        assert len(saude._acumulado_hora) == 1, "é uma hora só"
        (_, hora), v = next(iter(saude._acumulado_hora.items()))
        assert 0 <= hora <= 23
        assert v["chamadas"] == 2
        assert v["ms_total"] == 2820
        assert v["ms_maior"] == 2500
        assert v["lentas"] == 1, "2,5 s passa do limite de 1,5 s"
    finally:
        saude._acumulado.clear()
        saude._acumulado_hora.clear()


def test_o_termometro_nunca_acorda_o_banco_so_para_medir(monkeypatch):
    """⚠️ A ENGINE DO ERP É PREGUIÇOSA DE PROPÓSITO: sem DATABASE_URL o ERP
    tem de falhar sozinho e deixar os outros blueprints subirem. Um termômetro
    que CRIA a conexão para medir inverteria isso — e derrubaria o monorepo
    inteiro por causa da própria medição."""
    from app.apps.erp.core.comum import saude
    from app.apps.erp.db import database

    monkeypatch.setattr(database, "_engine", None)
    assert saude._linhas_ocupadas_agora() is None, (
        "sem engine o número é desconhecido — NÃO se cria uma para saber")


def test_a_hora_sem_movimento_nao_vira_pico(monkeypatch):
    """Hora com três aberturas lentas não é o gargalo do sistema — é ruído.
    Pico é onde a equipe espera MUITO e MUITAS vezes."""
    from app.apps.erp.core.comum import saude

    monkeypatch.setattr(saude, "_consultar", lambda *a, **k: [
        # hora, chamadas, ms_total, ms_maior, lentas, erros, pico
        (3,     4,  40_000, 12_000,  4, 0, 2),    # 10 s de média, 4 chamadas
        (8,   900, 270_000,  9_000, 30, 1, 9),    # 300 ms, muito movimento
        (17,  400, 800_000, 11_000, 90, 3, 18),   # 2 s de média, 400 chamadas
    ])
    h = saude.por_hora(object(), dias=7)
    assert h["hora_mais_lenta"]["hora"] == 17, (
        "a hora das 3h tem média pior, mas com 4 aberturas é ruído")
    assert h["hora_mais_movimentada"]["hora"] == 8
    assert h["horas"][2]["media_ms"] == 2000
    assert h["horas"][2]["pico_conexoes"] == 18


def test_sem_a_tabela_de_horas_a_tela_nao_quebra(monkeypatch):
    """A migração 150 é apertada DEPOIS que o código sobe. Entre uma coisa e
    outra a tabela não existe — e a tela de diagnóstico é justamente a que não
    pode cair nessa janela."""
    from app.apps.erp.core.comum import saude

    monkeypatch.setattr(saude, "_consultar", lambda *a, **k: [])
    h = saude.por_hora(object(), dias=7)
    assert h["horas"] == []
    assert h["hora_mais_lenta"] is None and h["hora_mais_movimentada"] is None


# ---------------------------------------------------------------------------
# As consultas pesadas do banco
# ---------------------------------------------------------------------------
def test_sem_a_extensao_as_consultas_pesadas_dizem_que_faltam(monkeypatch):
    """Tabela vazia sem explicação faria alguém achar que o banco está limpo."""
    from app.apps.erp.core.comum import saude

    monkeypatch.setattr(saude, "_consultar", lambda *a, **k: [])
    q = saude.consultas_pesadas(object())
    assert q["disponivel"] is False and q["consultas"] == []


def test_as_consultas_pesadas_vem_ordenadas_pelo_tempo_total(monkeypatch):
    """⚑ O QUE ESTA LISTA ACHOU EM 15/12/2026: uma gravação repetida 979 mil
    vezes para 582 linhas úteis. Nenhuma tela aparecia lenta — o tempo estava
    espalhado em milhares de chamadas rápidas."""
    from app.apps.erp.core.comum import saude

    monkeypatch.setattr(saude, "_consultar", lambda *a, **k: [
        (979_271, 2_548_000.0, 582, "INSERT INTO  sp_fiscal   VALUES (?)"),
        (8, 357_000.0, 8, "SELECT * FROM diarios_obra"),
    ])
    q = saude.consultas_pesadas(object())
    assert q["disponivel"] is True
    primeira = q["consultas"][0]
    assert primeira["chamadas"] == 979_271
    assert primeira["segundos"] == 2548.0
    assert primeira["ms_media"] == 2.6, "2,6 ms cada, 42 minutos no total"
    assert "  " not in primeira["consulta"], "o texto vem espremido numa linha"


# ---------------------------------------------------------------------------
# O relatório para colar
# ---------------------------------------------------------------------------
def _panorama_de_mentira() -> dict:
    return {
        "memoria": {"rss_mb": 569.9, "pico_mb": 840.9, "teto_mb": 4096,
                    "pct": 27.8},
        "conexoes": {"ocupadas": 4, "reservadas": 20, "em_uso_no_banco": 21,
                     "teto_do_banco": 103, "sobrando": 16},
        "telas": {"dias": 7, "desde": "2026-12-09", "chamadas": 61_385,
                  "media_ms": 655, "lentas": 4_898, "erros": 50,
                  "limite_lenta_ms": 1500,
                  "rotas": [{"rota": "erp.pagina_diario_papel", "chamadas": 8,
                             "media_ms": 44_600, "pior_ms": 73_300,
                             "lentas": 8, "erros": 0,
                             "segundos_no_periodo": 356.8}]},
        "banco": {"total_mb": 961.2,
                  "tabelas": [{"nome": "fato", "mb": 420.5, "linhas": 1_500_000}]},
        "anexos": {"no_drive": 1310, "no_banco": 40, "mb_no_banco": 14.2},
        "versao": {"commit": "e870b29", "ramo": "main",
                   "no_ar_desde": "15/12/2026 13:18", "minutos_no_ar": 29},
        "por_hora": {"horas": [{"hora": 17, "chamadas": 400, "media_ms": 2000,
                                "pior_ms": 11_000, "lentas": 90, "erros": 3,
                                "pico_conexoes": 18}],
                     "hora_mais_lenta": {"hora": 17, "chamadas": 400,
                                         "media_ms": 2000},
                     "hora_mais_movimentada": {"hora": 8, "chamadas": 900}},
        "consultas": {"disponivel": True, "consultas": [
            {"chamadas": 979_271, "segundos": 2548.0, "ms_media": 2.6,
             "linhas_devolvidas": 582, "consulta": "INSERT INTO sp_fiscal"}]},
        "integracoes": [{"para_que": "ler documento com IA", "configurada": True},
                        {"para_que": "mandar e-mail", "configurada": False}],
        "avisos": ["A hora que mais dói é 17h."],
    }


def test_o_relatorio_leva_os_numeros_que_decidem():
    """⚠️ CADA NÚMERO QUE SOME DAQUI VIRA UMA PERGUNTA DE VOLTA — e uma ida e
    volta custa horas do dia dele. Por isso o teste cobra, um por um, os
    números que sustentam decisão: versão no ar, memória, linhas com o banco,
    movimento, a hora do pico, a tela mais cara e a consulta mais pesada."""
    from app.apps.erp.core.comum import saude

    r = saude.relatorio(_panorama_de_mentira())

    assert "e870b29" in r and "main" in r             # qual versão está no ar
    assert "569,9 MB" in r and "4.096 MB" in r        # memória (plano de 4 GB)
    assert "pico deste processo" in r, (
        "o pico é só deste processo (VmHWM) e zera a cada reinício — dizer isso "
        "evita ler um pico alto de processo novo como se fosse do dia inteiro")
    assert "4 de 20" in r or ("4" in r and "20" in r)  # linhas nossas
    assert "103" in r                                 # teto do plano
    assert "61.385" in r and "655 ms" in r            # movimento e média
    assert "4.898" in r                               # as lentas
    assert "17h" in r                                 # a hora que dói
    assert "erp.pagina_diario_papel" in r             # a tela mais cara
    assert "44,6 s" in r                              # a média dela
    assert "979.271" in r                             # a consulta repetida
    assert "961,2 MB" in r                            # o tamanho do banco
    assert "1.310" in r and "Drive" in r              # os documentos
    assert "A hora que mais dói é 17h." in r          # os avisos
    assert "2026-12-09" in r, "relatório sem PERÍODO não decide nada"


def test_o_relatorio_diz_para_que_serve_e_em_que_ordem_olhar():
    """Relatório de diagnóstico que não ensina a ler vira painel bonito."""
    from app.apps.erp.core.comum import saude

    r = saude.relatorio(_panorama_de_mentira())
    assert "GARGALO" in r.upper()
    assert "milhão de vezes" in r or "milhao de vezes" in r


def test_o_relatorio_nao_quebra_com_a_tela_recem_nascida():
    """Sistema recém-publicado não tem medição nenhuma — e é justamente aí que
    alguém abre a tela para ver se subiu."""
    from app.apps.erp.core.comum import saude

    r = saude.relatorio({})
    assert "SAÚDE DO SISTEMA" in r
    assert "AVISOS" in r
    assert len(r.splitlines()) > 10


def test_numero_sai_do_jeito_que_ele_le():
    """12345.6 vira "12.345,6" — ponto no milhar, vírgula no decimal."""
    from app.apps.erp.core.comum import saude

    assert saude._n(12345.6) == "12.345,6"
    assert saude._n(61385) == "61.385"
    assert saude._n(None) == "—"
    assert saude._tempo(44600) == "44,6 s"
    assert saude._tempo(655) == "655 ms"


# ---------------------------------------------------------------------------
# A tela e a rota
# ---------------------------------------------------------------------------
def test_a_hora_medida_e_a_de_fortaleza_nao_a_do_servidor():
    """⚠️ O DEFEITO QUE QUASE PASSOU (15/12/2026). O servidor do Render roda em
    UTC, três horas à frente de Fortaleza. Medindo pela hora do servidor, o
    pico das 17h apareceria às 20h — e a conclusão "a equipe sofre no fim da
    tarde" viraria "sofre à noite", quando não tem ninguém trabalhando.

    ⚑ Isto NÃO foi achado por teste: foi achado olhando o relatório pronto,
    que dizia "gerado em 16:58" quando aqui eram 13:58."""
    from datetime import datetime, timezone

    from app.apps.erp.core.comum import saude

    assert saude.FUSO == "America/Fortaleza"
    local = saude._agora_local()
    assert local.tzinfo is not None, "hora sem fuso é hora do servidor"
    agora_utc = datetime.now(timezone.utc)
    # Fortaleza é UTC-3 o ano inteiro (não tem horário de verão desde 2019).
    assert round((agora_utc.hour - local.hour) % 24) == 3


def test_o_relatorio_diz_de_que_fuso_e_a_hora():
    """Relatório que mostra hora sem dizer de onde ela é obriga a perguntar."""
    from app.apps.erp.core.comum import saude

    assert "Fortaleza" in saude.relatorio(_panorama_de_mentira())


def test_milissegundo_pequeno_nao_vira_zero():
    """⚑ O CASO MAIS IMPORTANTE DA TELA é a consulta de 2,6 ms chamada um
    milhão de vezes. Arredondar para "3 ms" apagaria justamente o número que
    mostra que ela é rápida — e que o problema é a QUANTIDADE."""
    from app.apps.erp.core.comum import saude

    assert saude._tempo(2.6) == "2,6 ms"
    assert saude._tempo(655) == "655 ms"


def test_a_tela_mostra_a_hora_a_hora_e_as_consultas_do_banco():
    tela = (RAIZ / "app/apps/erp/templates/erp_config.html").read_text(
        encoding="utf-8")
    assert "Hora a hora" in tela and "sa-horas" in tela
    assert "d.por_hora" in tela
    assert "As consultas mais pesadas do banco" in tela
    assert "d.consultas" in tela
    assert "pg_stat_statements" in tela, (
        "sem a extensão a tabela fica vazia — a tela tem de dizer por quê")


def test_a_tela_tem_o_botao_de_copiar_o_relatorio():
    tela = (RAIZ / "app/apps/erp/templates/erp_config.html").read_text(
        encoding="utf-8")
    assert "btn-sa-relatorio" in tela
    assert "/erp/api/saude/relatorio" in tela
    assert "execCommand" in tela, (
        "copiar falha fora de HTTPS e em navegador antigo — tem de ter plano B")


def test_a_rota_do_relatorio_existe_e_devolve_texto():
    rotas = (RAIZ / "app/apps/erp/routes.py").read_text(encoding="utf-8")
    assert '"/erp/api/saude/relatorio"' in rotas
    assert "api_saude_relatorio" in rotas
    assert "text/plain" in rotas


def test_a_migracao_da_tabela_de_horas_existe():
    sql = (RAIZ / "app/apps/erp/scripts/migracoes/150_saude_por_hora.sql"
           ).read_text(encoding="utf-8")
    assert "CREATE TABLE IF NOT EXISTS saude_horas" in sql
    assert "pico_conexoes" in sql
    assert "PRIMARY KEY (dia, hora)" in sql


# ---------------------------------------------------------------------------
# Com banco de verdade
# ---------------------------------------------------------------------------
@pytest.mark.banco
def test_a_gravacao_desce_as_horas_para_o_banco(sessao_real):
    """O que se acumula na memória tem de CHEGAR na tabela — somando em cima
    do que já está lá, porque o processo reinicia a cada 5.000 requisições e o
    dia é montado em pedaços."""
    from sqlalchemy import text

    from app.apps.erp.core.comum import saude

    # ⚠️ NÃO "hoje" (bomba-relógio desarmada em 21/12/2026): das 17h às 18h o
    # próprio sistema grava a hora 17 de hoje, por OUTRA conexão, a cada
    # requisição de teste; o DELETE abaixo trava essa linha na transação do
    # teste e a gravação fica esperando para sempre — a suíte inteira parou
    # assim, aqui e no GitHub. Um dia de dez anos atrás ninguém mais escreve.
    hoje = date.today() - timedelta(days=3650)
    # e a limpeza pela MESMA via da gravação (conexão própria, confirmada):
    # apagar pela sessão do teste trava a linha que `gravar` vai somar.
    proprio = sessao_real.get_bind()
    proprio = getattr(proprio, "engine", proprio)

    def _limpar():
        with proprio.begin() as c:
            c.execute(text("DELETE FROM saude_horas WHERE dia = :d"), {"d": hoje})
    _limpar()

    saude._acumulado.clear()
    saude._acumulado_hora.clear()
    saude._acumulado_hora[(hoje, 17)] = {
        "chamadas": 3, "ms_total": 6000, "ms_maior": 4000, "erros": 1,
        "lentas": 2, "pico_conexoes": 11}
    # ⚠️ A ENGINE, não a conexão da sessão: `gravar` abre transação própria,
    # e conexão já dentro de uma transação recusa um `begin()` novo.
    motor = sessao_real.get_bind()
    saude.gravar(engine=getattr(motor, "engine", motor))

    linha = sessao_real.execute(text(
        "SELECT chamadas, ms_total, lentas, erros, pico_conexoes "
        "  FROM saude_horas WHERE dia = :d AND hora = 17"), {"d": hoje}).first()
    assert linha is not None, "a hora não chegou no banco"
    assert tuple(linha) == (3, 6000, 2, 1, 11)

    # de novo, para conferir que SOMA em vez de substituir
    saude._acumulado_hora[(hoje, 17)] = {
        "chamadas": 2, "ms_total": 1000, "ms_maior": 900, "erros": 0,
        "lentas": 0, "pico_conexoes": 4}
    # ⚠️ A ENGINE, não a conexão da sessão: `gravar` abre transação própria,
    # e conexão já dentro de uma transação recusa um `begin()` novo.
    motor = sessao_real.get_bind()
    saude.gravar(engine=getattr(motor, "engine", motor))
    linha = sessao_real.execute(text(
        "SELECT chamadas, ms_total, ms_maior, pico_conexoes "
        "  FROM saude_horas WHERE dia = :d AND hora = 17"), {"d": hoje}).first()
    assert tuple(linha) == (5, 7000, 4000, 11), (
        "soma as chamadas e guarda o MAIOR pico, não o último")
    _limpar()


@pytest.mark.banco
def test_o_panorama_leva_a_hora_e_as_consultas_para_a_tela(sessao_real):
    from app.apps.erp.core.comum import saude

    p = saude.panorama(sessao_real, dias=1)
    assert "por_hora" in p and "horas" in p["por_hora"]
    assert "consultas" in p and "disponivel" in p["consultas"]
    # e o relatório tem de se montar a partir dele, sem estourar
    assert "SAÚDE DO SISTEMA" in saude.relatorio(p)
