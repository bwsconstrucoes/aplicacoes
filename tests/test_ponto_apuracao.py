# -*- coding: utf-8 -*-
"""Ponto — a apuração do dia (regras da CLT), sem banco."""
from __future__ import annotations

import datetime as dt

from app.apps.ponto import horario
from app.apps.ponto.core import apuracao as ap

FUSO = horario.FUSO
SEXTA = dt.date(2026, 10, 2)
SABADO = dt.date(2026, 10, 3)
SEGUNDA = dt.date(2026, 10, 5)

# Obra: segunda a quinta 7h–11h / 12h–17h (9 h); sexta 7h–11h / 12h–16h (8 h).
OBRA = ap.Escala(tipo="SEMANAL", semana={
    **{d: [(ap.hhmm("07:00"), ap.hhmm("11:00")), (ap.hhmm("12:00"), ap.hhmm("17:00"))] for d in range(4)},
    4: [(ap.hhmm("07:00"), ap.hhmm("11:00")), (ap.hhmm("12:00"), ap.hhmm("16:00"))],
})
VIGIA_NOTURNO = ap.Escala(tipo="CICLO_12X36", periodo_ciclo=(ap.hhmm("19:00"), ap.hhmm("31:00")),
                          data_base=SEGUNDA)


def b(dia, *horas):
    """Batidas do dia a partir de 'HH:MM'; '+HH:MM' é no dia seguinte."""
    saida = []
    for h in horas:
        d = dia + dt.timedelta(days=1) if h.startswith("+") else dia
        hh, mm = h.lstrip("+").split(":")
        saida.append(dt.datetime(d.year, d.month, d.day, int(hh), int(mm), tzinfo=FUSO))
    return saida


def test_dia_exato_e_ok():
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00", "12:00", "17:00"))
    assert (r.previsto, r.trabalhado, r.extra, r.debito, r.intervalo) == (540, 540, 0, 0, 60)
    assert r.situacao == "OK" and r.alertas == []


def test_tolerancia_de_5_por_marcacao_e_10_no_dia():
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:04", "11:00", "12:03", "17:02"))
    assert (r.extra, r.debito, r.atraso) == (0, 0, 0) and r.alertas == []


def test_passou_da_tolerancia_conta_tudo_sumula_366():
    # 6 min de atraso numa marcação só: conta os 6, não 1.
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:06", "11:00", "12:00", "17:00"))
    assert r.debito == 6 and r.atraso == 6 and "ATRASO" in r.alertas
    # 4+4+4 = 12 min no dia, cada uma dentro dos 5: passou dos 10 diários, conta tudo.
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "06:56", "11:04", "11:56", "17:00"))
    assert r.extra == 12 and r.debito == 0


def test_hora_extra_e_limite_de_2h():
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00", "12:00", "19:30"))
    assert r.extra == 150 and "EXTRA_ACIMA_DE_2H" in r.alertas


def test_saida_antecipada():
    r = ap.apurar_dia(SEXTA, OBRA, b(SEXTA, "07:00", "11:00", "12:00", "15:00"))
    assert r.previsto == 480 and r.debito == 60 and r.saida_antecipada == 60
    assert "SAIDA_ANTECIPADA" in r.alertas


def test_falta_e_abono():
    r = ap.apurar_dia(SEGUNDA, OBRA, [])
    assert r.falta and r.debito == 540 and r.situacao == "FALTA" and r.alertas == ["FALTA"]
    r = ap.apurar_dia(SEGUNDA, OBRA, [], ocorrencia="atestado")
    assert r.abonado and not r.falta and r.debito == 0 and r.situacao == "ABONADO"
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00"), ocorrencia="FERIAS")
    assert "BATIDA_EM_DIA_ABONADO" in r.alertas


def test_sabado_e_feriado_sao_descanso_e_trabalho_neles_e_extra():
    r = ap.apurar_dia(SABADO, OBRA, [])
    assert r.descanso and r.situacao == "DESCANSO" and not r.falta and r.alertas == []
    r = ap.apurar_dia(SABADO, OBRA, b(SABADO, "07:00", "11:00"))
    assert r.extra == 240 and "TRABALHO_EM_DESCANSO" in r.alertas
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00"), feriado=True)
    assert r.previsto == 0 and r.extra == 240 and "TRABALHO_EM_FERIADO" in r.alertas
    assert not ap.apurar_dia(SEGUNDA, OBRA, [], feriado=True).falta


def test_batida_faltando_e_falta_parcial_vale_o_comprovado():
    """29/10/2026, o dono: "quem garante que ele não saiu, apenas bateu o ponto e foi embora? Ele tem a
    obrigação de bater." Só conta o período da escala com as duas pontas batidas; o resto é débito."""
    def dia(*h):
        r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, *h))
        return r.situacao, r.trabalhado, r.debito, r.extra, "BATIDA_FALTANDO" in r.alertas
    assert dia("07:00", "11:00", "12:00") == ("FALTA_PARCIAL", 240, 300, 0, True)       # sem a saída
    assert dia("11:00", "12:00", "17:00") == ("FALTA_PARCIAL", 300, 240, 0, True)       # sem a entrada
    assert dia("07:00", "12:00", "17:00") == ("FALTA_PARCIAL", 300, 240, 0, True)       # sem a saída do almoço
    assert dia("07:00") == ("FALTA_PARCIAL", 0, 540, 0, True)                           # uma batida só
    assert dia("07:00", "11:00") == ("FALTA_PARCIAL", 240, 300, 0, False)               # só a manhã
    assert dia("12:00", "17:00") == ("FALTA_PARCIAL", 300, 240, 0, False)               # só a tarde
    assert dia("07:03", "10:58") == ("FALTA_PARCIAL", 240, 300, 0, False)               # com a tolerância
    # a entrada e a saída do dia, sem o almoço, não é falta parcial: estava no começo e no fim
    assert dia("07:00", "17:00")[0] == "OK" and dia("07:00", "15:00")[:3] == ("OK", 480, 60)
    # uma batida a mais num dia completo: desde 30/11/2026 ela sai sozinha — e, com a SAÍDA dupla, vale a mais tarde
    # (o dono: "quando a batida dupla for na saída, vamos considerar a mais tarde como a correta")
    assert dia("07:00", "11:00", "12:00", "17:00", "17:30") == ("OK", 570, 0, 30, False)
    assert ap.resumo_do_periodo([ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00"))])["incompletos"] == 1


def test_intervalo_curto():
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00", "11:30", "16:30"))
    assert r.intervalo == 30 and "INTERVALO_CURTO" in r.alertas
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "16:00"))   # sem intervalo
    assert "INTERVALO_CURTO" in r.alertas
    # 13/11/2026, o dono: "exibir somente se inferior a 50 min" — 58 min não acende, 49 acende
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "06:53", "11:51", "12:49", "16:57"))
    assert r.intervalo == 58 and "INTERVALO_CURTO" not in r.alertas
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00", "11:49", "17:00"))
    assert r.intervalo == 49 and "INTERVALO_CURTO" in r.alertas


def test_vigia_noturno_12x36_atravessa_a_meia_noite():
    # Turno de segunda 19h até terça 7h; as batidas da terça de manhã já vêm
    # com data_referencia = segunda (regra das 10h em horario.py).
    r = ap.apurar_dia(SEGUNDA, VIGIA_NOTURNO, b(SEGUNDA, "19:00", "+07:00"))
    assert (r.previsto, r.trabalhado, r.extra, r.debito) == (720, 720, 0, 0)
    assert r.noturno_relogio == 7 * 60          # 22h–5h
    assert r.noturno_reduzido == 480            # 420 min de relógio = 8 h noturnas
    assert "INTERVALO_CURTO" not in r.alertas and "EXTRA_ACIMA_DE_2H" not in r.alertas
    terca = SEGUNDA + dt.timedelta(days=1)
    assert ap.apurar_dia(terca, VIGIA_NOTURNO, []).situacao == "DESCANSO"   # dia de folga do ciclo
    quarta = SEGUNDA + dt.timedelta(days=2)
    assert ap.apurar_dia(quarta, VIGIA_NOTURNO, []).falta


def test_sem_escala_nao_julga():
    r = ap.apurar_dia(SEGUNDA, None, b(SEGUNDA, "07:00", "17:00"))
    assert r.situacao == "SEM_ESCALA" and r.trabalhado == 600 and not r.falta


def test_interjornada():
    fim = b(SEGUNDA, "22:00")[0]
    assert ap.interjornada_curta(fim, b(SEGUNDA, "+07:00")[0], OBRA)       # 9 h
    assert not ap.interjornada_curta(fim, b(SEGUNDA, "+09:00")[0], OBRA)   # 11 h
    assert ap.interjornada_minutos(None, fim) is None


def test_resumo_do_periodo():
    dias = [ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00", "12:00", "18:00")),
            ap.apurar_dia(SEGUNDA + dt.timedelta(days=1), OBRA, []),
            ap.apurar_dia(SEGUNDA + dt.timedelta(days=2), OBRA, [], ocorrencia="ATESTADO")]
    s = ap.resumo_do_periodo(dias)
    assert (s["extra"], s["debito"], s["faltas"], s["abonados"]) == (60, 540, 1, 1)
    assert s["alertas"] == ["FALTA"]


def test_obra_de_so_entrada_e_saida_desconta_o_intervalo_da_escala():
    """Pedido do dono, 09/10/2026: obra que, por convenção, só bate entrada e
    saída (intervalo pré-assinalado, CLT art. 74, § 2º) não gera pendência — e
    o almoço não vira hora extra."""
    duas = b(SEGUNDA, "07:00", "17:00")
    sem = ap.apurar_dia(SEGUNDA, OBRA, duas)
    assert sem.situacao == "OK" and sem.trabalhado == 600 and sem.extra == 60 and "INTERVALO_CURTO" in sem.alertas
    r = ap.apurar_dia(SEGUNDA, OBRA, duas, intervalo_pre_assinalado=True)
    assert (r.trabalhado, r.extra, r.debito, r.intervalo, r.batidas) == (540, 0, 0, 60, 2)
    assert r.situacao == "OK" and r.alertas == []
    # Quem bateu as quatro conta as quatro; quem saiu antes do almoço conta o que bateu
    quatro = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:30", "12:30", "17:00"), intervalo_pre_assinalado=True)
    assert quatro.intervalo == 60 and quatro.trabalhado == 540
    manha = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "10:30"), intervalo_pre_assinalado=True)
    assert manha.trabalhado == 210 and manha.debito == 330 and manha.situacao == "FALTA_PARCIAL"
    # Uma batida só é falta parcial (29/10/2026): nada comprovado
    um = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00"), intervalo_pre_assinalado=True)
    assert um.situacao == "FALTA_PARCIAL" and um.debito == 540
    # 31/10/2026: os horários do intervalo considerado, para o espelho mostrar (diferenciados, não são batida)
    assert ap.intervalo_pre_assinalado(SEGUNDA, OBRA, duas) == [660, 720]
    assert ap.intervalo_pre_assinalado(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:30", "12:30", "17:00")) == []
    assert ap.intervalo_pre_assinalado(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "10:30")) == []
    assert ap.intervalo_pre_assinalado(SEGUNDA, OBRA, duas, feriado=True) == []


def test_so_entrada_e_saida_espera_duas_marcas():
    from app.apps.ponto.core import ajustes
    previstas = ajustes.marcas_previstas(OBRA.periodos(SEGUNDA))
    assert [p["rotulo"] for p in ajustes.so_entrada_e_saida(previstas)] == ["Entrada", "Saída"]
    assert [p["hora"] for p in ajustes.so_entrada_e_saida(previstas)] == ["07:00", "17:00"]


def test_batida_repetida_conta_uma_vez_e_avisa():
    # 13/10/2026: "e se eu bater duas vezes o ponto de entrada, como será o tratamento?"
    assert ap.sem_repetidas([420, 425, 660, 720, 1020]) == ([420, 660, 720, 1020], 1)
    assert ap.sem_repetidas([420, 430]) == ([420, 430], 0)            # 10 min já é outra batida
    # 30/11/2026 — o almoço de 5 minutos: a saída e a volta do intervalo contam as duas
    assert ap.sem_repetidas([420, 720, 725, 1020]) == ([420, 720, 725, 1020], 0)
    # o toque duplo na entrada, com o dia de 4 batidas: continua repetida (um "período" de 3 min não existe)
    assert ap.sem_repetidas([420, 423, 720, 1020]) == ([420, 720, 1020], 1)
    # toque duplo na saída do almoço sem a volta (5 batidas): continua repetida
    assert ap.sem_repetidas([420, 720, 722, 780, 1020]) == ([420, 720, 780, 1020], 1)
    # o vigia que bateu a entrada duas vezes
    assert ap.sem_repetidas([1140, 1144]) == ([1140], 1)
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "07:05", "11:00", "12:00", "17:00"))
    assert r.situacao == "OK" and r.trabalhado == 9 * 60 and "BATIDA_REPETIDA" in r.alertas
    assert r.batidas == 5                                             # o registro guarda as cinco



def test_o_almoco_de_5_minutos_conta_e_avisa_o_intervalo_curto():
    """30/11/2026, o dono: "a pessoa praticamente não tirou o almoço (…) bateu com um intervalo de 5 minutos"."""
    r = ap.apurar_dia(SEGUNDA, OBRA, b(SEGUNDA, "07:00", "11:00", "11:05", "17:00"))
    assert "BATIDA_REPETIDA" not in r.alertas and "INTERVALO_CURTO" in r.alertas
    assert r.situacao == "OK" and r.trabalhado == 9 * 60 + 55 and r.intervalo == 5
    assert r.extra == 55 and r.debito == 0                            # trabalhou o almoço: 55 min a mais


def test_o_feriado_na_noite_do_ciclo_12x36_e_dia_normal():
    """31/10/2026, o dono, num vigia com 17:05–07:07 no feriado: "tá errado, ele trabalha em escala". Na 12x36 o
    feriado é compensado na própria escala (CLT art. 59-A, parágrafo único): a noite do ciclo continua prevista e a
    extra é só o que passa do turno — e não paga o percentual de feriado. Na folga do ciclo, segue tudo extra."""
    from app.apps.ponto.core import fechamento
    sex = dt.date(2026, 10, 23)
    sab = sex + dt.timedelta(days=1)
    esc = ap.Escala(tipo="CICLO_12X36", periodo_ciclo=(17 * 60, 29 * 60), data_base=sex)
    noite = [dt.datetime.combine(sex, dt.time(17, 5)), dt.datetime.combine(sab, dt.time(7, 7))]
    r = ap.apurar_dia(sex, esc, noite, feriado=True)
    assert (r.previsto, r.trabalhado, r.extra, r.situacao) == (720, 842, 122, "OK") and r.feriado_compensado
    assert "TRABALHO_EM_FERIADO" not in r.alertas
    folga = ap.apurar_dia(sab, esc, [dt.datetime.combine(sab, dt.time(17)),
                                           dt.datetime.combine(sab + dt.timedelta(days=1), dt.time(5))], feriado=True)
    assert folga.situacao == "DESCANSO" and folga.extra == 720 and not folga.feriado_compensado
    semanal = ap.Escala(tipo="SEMANAL", semana={4: [(420, 660), (720, 1020)]})
    assert ap.apurar_dia(sex, semanal, [dt.datetime.combine(sex, dt.time(7)),
                                              dt.datetime.combine(sex, dt.time(11))], feriado=True).previsto == 0
    d = {"data": sex.isoformat(), "feriado": "Feriado municipal"}
    assert fechamento.evento_da_hora_extra(d) != fechamento.evento_da_hora_extra({**d, "feriado_compensado": True})
    assert fechamento.evento_da_hora_extra({**d, "feriado_compensado": True}) == \
        fechamento.evento_da_hora_extra({"data": sex.isoformat()})


def test_o_ciclo_com_pouca_historia_ouve_o_mes_inteiro():
    """31/10/2026, o vigia de ESCVARZEA: as duas primeiras noites (16 e 18, pares) bastavam para o ciclo virar par —
    19 e 21 viravam extra inteira e o 20, falta. Ele é dos ímpares (19, 21, 23, 25): com menos de MIN_VOTOS_ANTES noites
    antes do dia, as seguintes votam também."""
    from app.apps.ponto.core.apuracao import dia_do_ciclo
    d = lambda n: dt.date(2026, 10, n)                                    # noqa: E731
    t = tuple(d(x) for x in (16, 18, 19, 21, 23, 25))
    assert [n for n in range(16, 26) if dia_do_ciclo(t, d(n))] == [17, 19, 21, 23, 25]
    # com história longa, o passado decide sozinho (a troca de paridade que se firmou vale)
    longa = tuple(d(x) for x in range(1, 31, 2))                            # ímpares de 1 a 29
    assert dia_do_ciclo(longa, d(30)) is False and dia_do_ciclo(longa, d(31)) is True


def test_o_vigia_que_muda_de_paridade_no_meio_do_mes():
    """31/10/2026, o vigia de CREPEBELEM: pares de 16 a 20, folga em 21 e 22, ímpares do 23 em diante. O ciclo do mês
    inteiro empatava: as noites dele viravam "fora do ciclo" (extra) e 17, 19 e 21, falta. Pelas noites de perto,
    cada pedaço fica com a sua paridade."""
    from app.apps.ponto.core.apuracao import dia_do_ciclo
    d = lambda n: dt.date(2026, 10, n)                                    # noqa: E731
    t = tuple(d(x) for x in (16, 18, 20, 23, 25, 27, 29))
    assert [n for n in range(16, 32) if dia_do_ciclo(t, d(n))] == [16, 18, 20, 23, 25, 27, 29, 31]
    # sem noite nenhuma por perto (duas semanas de atestado), vale a conta de 30 dias
    longe = tuple(d(x) for x in (1, 3, 5, 7))
    assert dia_do_ciclo(longe, d(21)) is True and dia_do_ciclo(longe, d(22)) is False


def test_a_batida_a_mais_sai_sozinha_e_fica_marcada():
    """30/11/2026, o dono: "a pessoa fez uma batida a mais (…) está considerando falta parcial e reduzindo a
    quantidade de horas quando, na verdade, a pessoa trabalhou normal"."""
    ESC = ap.Escala(tipo="SEMANAL", semana={d: [(ap.hhmm("07:00"), ap.hhmm("12:00")), (ap.hhmm("13:00"), ap.hhmm("17:00"))]
                                            for d in range(5)})
    casos = [(("06:54", "12:02", "13:00", "16:19", "17:01"), "16:19"),     # a do meio da tarde
             (("07:01", "11:55", "13:01", "15:20", "18:12"), "15:20"),     # a saída que não era a última
             (("06:40", "12:00", "12:41", "12:58", "17:15"), "12:41"),     # a volta do almoço é a 12:58
             (("07:00", "12:00", "13:00", "17:00", "17:45"), "17:00")]     # saída dupla: vale a mais tarde
    for horas, sai in casos:
        r = ap.apurar_dia(SEGUNDA, ESC, b(SEGUNDA, *horas))
        assert r.situacao == "OK" and r.debito == 0, (horas, r)
        assert "BATIDA_A_MAIS" in r.alertas and [m for m, _ in r.desconsideradas] == [ap.hhmm(sai)], (horas, r)
    # sem a batida a mais, nada muda; com DUAS a mais, também não (aí precisa de gente olhando)
    r = ap.apurar_dia(SEGUNDA, ESC, b(SEGUNDA, "07:00", "12:00", "13:00", "17:00"))
    assert "BATIDA_A_MAIS" not in r.alertas and r.desconsideradas == []
    assert ap.sem_a_batida_a_mais([420, 600, 720, 780, 900, 1020], [(420, 720), (780, 1020)]) == \
        ([420, 600, 720, 780, 900, 1020], None)
