# -*- coding: utf-8 -*-
"""10/12/2026 — mudar a etapa de várias pessoas pelo CPF, sem o processo
(`core/cadastros/etapa_em_lote`). Ele: *"desligar dezenas de colaboradores (…)
só mudar a fase (…) colar o CPF das pessoas e designar a fase."*"""
from __future__ import annotations

from datetime import date, timedelta

import pytest

from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.cadastros import etapa_em_lote
from app.apps.erp.db.models.cadastros import Colaborador

pytestmark = pytest.mark.banco


def test_ler_cpfs_aceita_pontuacao_zeros_perdidos_e_repeticao():
    cpfs, ruins = etapa_em_lote.ler_cpfs("111.444.777-35\n52998224725, 52998224725\n1534094605 abc")
    assert cpfs == ["11144477735", "52998224725", "01534094605"]
    assert ruins == ["abc"]


def test_previa_e_aplicar_desligam_sem_processo(sessao_real):
    s = sessao_real
    adm = date.today() - timedelta(days=200)
    a = Colaborador(nome="ANA SUMIU", cpf="11144477735", admissao=adm,
                    situacao="ATIVO", etapa="CONCLUIDO")
    b = Colaborador(nome="BIA DESATIVAR", cpf="529.982.247-25", admissao=adm,
                    situacao="ATIVO", etapa="DESATIVAR")
    c = Colaborador(nome="CAU JA DESLIGADO", cpf="39053344705", admissao=adm,
                    situacao="DESLIGADO", etapa="DESLIGADO")
    s.add_all([a, b, c])
    s.flush()
    texto = "111.444.777-35\n52998224725\n39053344705\n86288366757"
    p = etapa_em_lote.previa(s, texto, "DESLIGADO")
    assert sorted(i["nome"] for i in p["vao"]) == ["ANA SUMIU", "BIA DESATIVAR"]
    assert [i["nome"] for i in p["ja_estao"]] == ["CAU JA DESLIGADO"]
    assert p["nao_achados"] == ["86288366757"]
    s.refresh(a)
    assert a.etapa == "CONCLUIDO", "a prévia não grava nada"
    with pytest.raises(ErroValidacao):
        etapa_em_lote.aplicar(s, None, texto, "DESLIGADO", "")       # sem motivo
    r = etapa_em_lote.aplicar(s, None, texto, "DESLIGADO", "sumiram em novembro")
    assert r["mudados"] == 2
    s.refresh(a)
    s.refresh(b)
    assert (a.etapa, a.situacao) == ("DESLIGADO", "DESLIGADO")
    assert (b.etapa, b.situacao) == ("DESLIGADO", "DESLIGADO")
    assert a.demissao is None, "sem processo: não inventa data de saída"


def test_afastado_do_sistema_antigo_vai_em_lote(sessao_real):
    """10/12/2026 — ele: "pessoas afastadas (…) do sistema antigo, preciso só
    colocar em afastado. Também em lote." Vai sem registro de afastamento, e a
    volta é mover de novo (não há afastamento em curso para travar)."""
    s = sessao_real
    x = Colaborador(nome="ENZO AFASTADO ANTIGO", cpf="86288366757",
                    admissao=date.today() - timedelta(days=400),
                    situacao="ATIVO", etapa="CONCLUIDO")
    s.add(x)
    s.flush()
    r = etapa_em_lote.aplicar(s, None, "862.883.667-57", "AFASTADO", "afastado no sistema antigo")
    assert r["mudados"] == 1
    s.refresh(x)
    assert (x.etapa, x.situacao) == ("AFASTADO", "AFASTADO")
    etapa_em_lote.aplicar(s, None, "86288366757", "CONCLUIDO", "voltou")
    s.refresh(x)
    assert (x.etapa, x.situacao) == ("CONCLUIDO", "ATIVO")
    with pytest.raises(ErroValidacao):
        etapa_em_lote.previa(s, "11144477735", "INVENTADA")


def test_desativar_volta_para_concluido_em_lote(sessao_real):
    s = sessao_real
    x = Colaborador(nome="DUDA VOLTOU", cpf="15350946056",
                    admissao=date.today() - timedelta(days=90),
                    situacao="ATIVO", etapa="DESATIVAR")
    s.add(x)
    s.flush()
    r = etapa_em_lote.aplicar(s, None, "153.509.460-56", "CONCLUIDO", "voltou a trabalhar")
    assert r["mudados"] == 1
    s.refresh(x)
    assert x.etapa == "CONCLUIDO" and x.situacao == "ATIVO"
