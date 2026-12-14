# -*- coding: utf-8 -*-
"""O VIGIA DIARISTA: 1 diária por plantão, o dobrado vale 2, sem acréscimo (08/12/2026).

O dono: *"O plantão dobrado, dia e noite, seriam 2 diárias (…) o valor da diária nós
já vai ter no cadastro dele, então não precisa multiplicar por 1,5 (…) Não tem
acréscimo de 10 ou de 20 reais em feriados ou sábados ou domingos."*

Os dias vêm no formato que o ponto entrega (`ponto.core.para_folha.dia_da_folha`):
a noite das 18h às 6h é UM dia, o da entrada. Dados inventados."""
import datetime as dt
from decimal import Decimal as D

from app.apps.analisesps import folha_diaristas as fd
from app.apps.ponto.core import para_folha

ACRESCIMOS = {"feriado": D("20.00"), "sabado": D("10.00"), "domingo": D("20.00"),
              "sem_diaria": ["VIGIA"]}       # a lista antiga do ERP, ainda com o VIGIA


class SemFeriado:
    def feriado(self, data, obra):
        return False


class TodoDiaFeriado:
    def feriado(self, data, obra):
        return True


def _ficha(cargo="VIGIA"):
    return {"cpf": "00000000191", "nome": "VIGIA INVENTADO", "cargo": cargo,
            "data_inicio": dt.date(2026, 1, 1), "data_admissao": None,
            "tipo": "Prestador de Serviço", "tipo_contrato": "Autônomo (RPA)"}


def _dia(data, *horas, trabalhado=720):
    return para_folha.dia_da_folha({
        "data": data.isoformat(), "situacao": "TRABALHADO", "trabalhado": trabalhado,
        "dia_semana": "", "batidas": [{"hora": h, "obra": "OBRAX"} for h in horas]})


def _calcular(dias, cargo="VIGIA", feriados=None):
    inicio = min(d["data"] for d in dias)
    return fd.calcular_pessoa(_ficha(cargo), dias, inicio, inicio + dt.timedelta(days=20),
                              D("120"), feriados or SemFeriado(), {}, "OBRAX",
                              None, ACRESCIMOS)


def _sabado():
    hoje = dt.date.today()
    return hoje - dt.timedelta(days=(hoje.weekday() - 5) % 7 + 7)


def test_o_plantao_da_noite_e_UMA_diaria_pelo_valor_do_cadastro():
    seg = _sabado() + dt.timedelta(days=2)
    p = _calcular([_dia(seg, "18:00", "06:00")])
    assert p["plantao"] and not p["vigia"] and p["pagar"]
    assert p["quantidade"] == D("1") and p["valor"] == D("120.00")


def test_sabado_domingo_e_feriado_NAO_tem_acrescimo():
    sab = _sabado()
    dias = [_dia(sab, "18:00", "06:00"), _dia(sab + dt.timedelta(days=1), "06:00", "18:00")]
    p = _calcular(dias, feriados=TodoDiaFeriado())
    assert p["quantidade"] == D("2") and p["adicionais"] == D("0.00")
    assert p["valor"] == D("240.00")


def test_o_PLANTAO_DOBRADO_dia_e_noite_vale_DUAS_diarias():
    """O caso real do ponto (22/11): 06:00→17:43 e 18:04→06:00 no mesmo dia."""
    seg = _sabado() + dt.timedelta(days=2)
    p = _calcular([_dia(seg, "06:00", "17:43", "18:04", "06:00", trabalhado=1419)])
    assert p["quantidade"] == D("2") and p["valor"] == D("240.00")
    assert "dobrado" in p["dias"][0]["motivo"]


def test_o_dobrado_com_so_duas_batidas_conta_pelas_horas_do_dia():
    seg = _sabado() + dt.timedelta(days=2)
    p = _calcular([_dia(seg, "06:00", "06:00", trabalhado=24 * 60)])
    assert p["quantidade"] == D("2")


def test_intervalo_batido_no_dia_NAO_e_plantao_dobrado():
    seg = _sabado() + dt.timedelta(days=2)
    p = _calcular([_dia(seg, "06:00", "12:00", "13:00", "18:00", trabalhado=660)])
    assert p["quantidade"] == D("1")


def test_vale_para_toda_funcao_de_vigia_e_so_para_ela():
    seg = _sabado() + dt.timedelta(days=2)
    sab = _sabado()
    noturno = _calcular([_dia(sab, "18:00", "06:00")], cargo="Vigia Noturno")
    assert noturno["plantao"] and noturno["adicionais"] == D("0.00")
    servente = _calcular([_dia(sab, "07:00", "11:00", "12:00", "17:00")], cargo="SERVENTE")
    assert not servente["plantao"] and servente["adicionais"] == D("10.00")
    # e o servente com 24 h no dia continua 1 diária — o dobrado é regra do vigia
    longo = _calcular([_dia(seg, "06:00", "17:43", "18:04", "06:00", trabalhado=1419)],
                      cargo="SERVENTE")
    assert longo["quantidade"] == D("1")


def test_a_funcao_que_continua_na_lista_segue_sem_diaria():
    seg = _sabado() + dt.timedelta(days=2)
    acrescimos = {**ACRESCIMOS, "sem_diaria": ["VIGIA", "PORTEIRO"]}
    p = fd.calcular_pessoa(_ficha("PORTEIRO"), [_dia(seg, "07:00", "17:00")], seg, seg,
                           D("120"), SemFeriado(), {}, "OBRAX", None, acrescimos)
    assert p["vigia"] and not p["pagar"]
