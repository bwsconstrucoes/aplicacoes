# -*- coding: utf-8 -*-
"""Encaminhar comprovantes (02/12/2026) — a parte que não precisa de banco:
o ID do grupo, o texto que a baixa monta e a chamada da baixa à Mensageria."""
from __future__ import annotations

import pytest

from app.apps.baixabradesco import core as bb_core, zapi as bb_zapi
from app.apps.baixabradesco.models import ExecutionPlan, ExtractedReceipt, MatchResult
from app.apps.mensageria import comprovantes


@pytest.mark.parametrize("bruto, esperado", [
    ("120363012345678901-group", "120363012345678901-group"),
    (" 120363012345678901-GROUP ", "120363012345678901-group"),
    ("120363012345678901@g.us", "120363012345678901-group"),
    ("558599990000-1612345678", "558599990000-1612345678"),
])
def test_o_id_do_grupo_nas_formas_que_aparecem(bruto, esperado):
    assert comprovantes.normalizar_grupo(bruto) == esperado


@pytest.mark.parametrize("bruto", ["", "grupo da obra", "85999990000", "1203-group"])
def test_id_que_nao_e_de_grupo_e_recusado(bruto):
    with pytest.raises(ValueError, match="-group"):
        comprovantes.normalizar_grupo(bruto)


def _campo(rotulo, valor):
    return {"field": {"label": rotulo}, "value": valor}


def _plano(centros=("ESCALFREDAO",), responsavel='["FULANO DE TAL - 85999990000"]'):
    campos = [_campo("Responsável pela Solicitação", responsavel),
              _campo("Descrição da Despesa", "CONCRETAGEM DO RADIER")]
    campos += [_campo(f"Centro de Custo {i}", f'["{c}"]') for i, c in enumerate(centros, start=1)]
    plano = ExecutionPlan(receipt=ExtractedReceipt(filename="x.pdf", data_pagamento="25/11/2026",
                                                   forma_pagamento="PIX",
                                                   drive_link="https://www.dropbox.com/s/abc/x.pdf?dl=0"),
                          match=MatchResult(status="localizado", id="1483033813"))
    plano.responses["pipefy_card_info"] = {"fields": campos}
    return plano


def test_o_texto_da_copia_e_o_mesmo_que_o_responsavel_recebe():
    plano = _plano(centros=("ESCALFREDAO", "ADM"))
    p = bb_zapi.dados_do_pagamento(plano)
    msgs = bb_zapi.build_whatsapp_messages(plano, {})
    assert msgs[0]["message"] == p["mensagem"]
    assert p["mensagem"] == ("*Informação de Pagamento*\n\n*Nº da SP:* 1483033813\nData do Pagamento: 25/11/2026\n"
                             "Solicitante: FULANO DE TAL - 85999990000\nCentro de Custo: ESCALFREDAO - ADM\n"
                             "Descrição: CONCRETAGEM DO RADIER\nForma de Pagamento: PIX")
    assert p["centros"] == ["ESCALFREDAO", "ADM"]
    assert p["link"].endswith("?dl=1") and msgs[1]["documentUrl"] == p["link"]


def test_a_baixa_chama_a_copia_com_os_centros_de_custo(monkeypatch):
    chamadas = []
    monkeypatch.setattr(comprovantes, "encaminhar", lambda **kw: chamadas.append(kw))
    plano = _plano()
    bb_core._copiar_comprovante_para_a_obra(plano)
    assert chamadas[0]["sp"] == "1483033813" and chamadas[0]["centros"] == ["ESCALFREDAO"]
    assert chamadas[0]["arquivo_url"].endswith("?dl=1")
    assert plano.responses["copia_obra"] == "encaminhada para a Mensageria"


def test_a_copia_sai_mesmo_sem_telefone_do_responsavel(monkeypatch):
    chamadas = []
    monkeypatch.setattr(comprovantes, "encaminhar", lambda **kw: chamadas.append(kw))
    bb_core._copiar_comprovante_para_a_obra(_plano(responsavel=""))
    assert len(chamadas) == 1


def test_sem_centro_de_custo_nao_ha_copia(monkeypatch):
    chamadas = []
    monkeypatch.setattr(comprovantes, "encaminhar", lambda **kw: chamadas.append(kw))
    bb_core._copiar_comprovante_para_a_obra(_plano(centros=()))
    assert chamadas == []


def test_a_copia_nunca_derruba_a_baixa(monkeypatch):
    def _explode(**kw):
        raise RuntimeError("banco fora")
    monkeypatch.setattr(comprovantes, "encaminhar", _explode)
    plano = _plano()
    bb_core._copiar_comprovante_para_a_obra(plano)          # não levanta
    assert plano.responses["copia_obra"].startswith("falhou")


class _Resp:
    def __init__(self, dados, status=200):
        self._d, self.status_code, self.content, self.text = dados, status, b"x", str(dados)

    def json(self):
        return self._d


def test_os_grupos_do_numero_da_bws(monkeypatch):
    import requests
    from app.apps import notificador as n
    monkeypatch.setattr(n, "whatsapp_configurado", lambda: True)
    monkeypatch.setattr(n, "_wa_credenciais", lambda: {"instancia": "i", "token": "t", "client_token": "c"})
    pedidos = []
    monkeypatch.setattr(requests, "get", lambda url, **kw: pedidos.append((url, kw)) or _Resp([
        {"phone": "5585999990000", "name": "Ana", "isGroup": False},
        {"phone": "120363000000000002-group", "name": "Obra Creche", "isGroup": True},
        {"phone": "120363000000000001-group", "name": "Obra Alfredão"},
    ]))
    grupos = comprovantes.grupos_do_whatsapp()
    assert grupos == [{"id": "120363000000000001-group", "nome": "Obra Alfredão"},
                      {"id": "120363000000000002-group", "nome": "Obra Creche"}]
    assert pedidos[0][0].endswith("/chats") and pedidos[0][1]["headers"] == {"Client-Token": "c"}


def test_os_grupos_sem_z_api_explica(monkeypatch):
    import requests
    from app.apps import notificador as n
    monkeypatch.setattr(n, "whatsapp_configurado", lambda: True)
    monkeypatch.setattr(n, "_wa_credenciais", lambda: {"instancia": "i", "token": "t", "client_token": ""})
    monkeypatch.setattr(requests, "get", lambda url, **kw: _Resp({"error": "x"}, 401))
    with pytest.raises(ValueError, match="401"):
        comprovantes.grupos_do_whatsapp()
    monkeypatch.setattr(n, "whatsapp_configurado", lambda: False)
    with pytest.raises(ValueError, match="não está configurado"):
        comprovantes.grupos_do_whatsapp()



def test_a_copia_acha_a_obra_pela_spsbd_quando_o_card_nao_foi_lido(monkeypatch):
    """Baixa "só na planilha" (Análise de SPs): o card do Pipefy nem é lido.
    O centro de custo vem da SPsBD."""
    from app.apps.baixabradesco.models import SpRecord
    chamadas = []
    monkeypatch.setattr(comprovantes, "encaminhar", lambda **kw: chamadas.append(kw))
    plano = ExecutionPlan(receipt=ExtractedReceipt(filename="x.pdf", data_pagamento="02/12/2026"),
                          match=MatchResult(status="localizado", id="1483033813",
                                            sp=SpRecord(row_number=2, id="1483033813", centro_custo="ESCALFREDAO",
                                                        descricao="SERVIÇO MECÂNICO")))
    bb_core._copiar_comprovante_para_a_obra(plano)
    assert chamadas[0]["centros"] == ["ESCALFREDAO"]
    assert "Centro de Custo: ESCALFREDAO" in chamadas[0]["mensagem"]
    assert "Descrição: SERVIÇO MECÂNICO" in chamadas[0]["mensagem"]


def test_a_copia_sai_mesmo_com_o_whatsapp_da_baixa_desligado(monkeypatch):
    """O caso do dono em 02/12: a tela de Comprovantes do Análise de SPs manda
    `enviar_whatsapp: False`, e a cópia não saía."""
    chamadas = []
    monkeypatch.setattr(bb_core, "_copiar_comprovante_para_a_obra", lambda plan: chamadas.append(plan.match.id))
    monkeypatch.setattr(bb_core, "_executar_sequencia_omie", lambda plan, payload: [])
    plano = _plano()
    plano.pode_executar = True
    bb_core._executar_em_fases([plano], {}, {}, None, executar_omie=False, atualizar_spsbd=False,
                               atualizar_pipefy=False, enviar_whatsapp=False)
    assert chamadas == ["1483033813"]


def test_o_texto_padrao_e_um_so():
    t = bb_zapi.texto_informacao_de_pagamento(sp="9", data_pagamento="02/12/2026", solicitante="FULANO",
                                              centro_custo="ESCALFREDAO", descricao="X" * 300,
                                              forma_pagamento="PIX")
    assert t.startswith("*Informação de Pagamento*\n\n*Nº da SP:* 9\n")
    assert "Descrição: " + "X" * 255 + "\n" in t
