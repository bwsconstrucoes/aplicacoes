"""Complemento pelo Pipefy (21/12/2026) — com banco de verdade.

O dono: "busca algum anexo que não tenha vindo ainda, bota o comprovante
também (…) ajusta a descrição (…) número de nota (…) em lote". O caminho
inteiro: card lido → descrição, nota, comprovante ligado à baixa, juros
lançados com o mesmo comprovante → a conciliação casa baixa + juros com a
linha única do banco. E a segunda rodada não baixa nem lança nada de novo.
"""
from __future__ import annotations

from decimal import Decimal

import pytest
from conftest import hoje
from test_baixas_automaticas_banco import _pdf, c  # noqa: F401 — a fixture

from app.apps.erp.core.importadores import pipefy_cards
from app.apps.erp.core.pagamentos import service as svc_pag
from app.apps.erp.core.titulos import complemento_pipefy as cp
from app.apps.erp.db.models.financeiro import Movimentacao, Pagamento

pytestmark = pytest.mark.banco

URL = "https://app.pipefy.com/storage/v1/signed/orgs/1/comprovante.pdf?signature="


def _card(card_id, assinatura="a"):
    campo = lambda i, rot, v, tipo="short_text": {  # noqa: E731
        "field": {"id": i, "label": rot, "type": tipo}, "value": v}
    return {"id": card_id, "current_phase": {"name": "Pago"}, "fields": [
        campo("descri_o", "Descrição da Despesa", "Cimento CP-II para a laje do bloco B"),
        campo("n_da_nota_fiscal", "Nº da Nota Fiscal", "4512"),
        campo("valor_total_pago", "Valor Total Pago", "1023.40", "currency"),
        campo("total_em_acr_scimos", "Total em Acréscimos", "23.40", "currency"),
        campo("comprovante", "Comprovante", f'["{URL}{assinatura}"]', "attachment")]}


def test_card_completa_o_titulo_e_a_conciliacao_casa_com_os_juros(c, monkeypatch):
    from app.apps.erp.core.pagamentos import conciliacao as C
    from app.apps.erp.db.models.financeiro import Extrato
    s = c["s"]
    t, p = c["titulo"]("PF100", "1000.00", ref="8812345")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                     data_pagamento=hoje(), usuario=c["eu"])
    s.commit()
    baixados = []
    monkeypatch.setenv("PIPEFY_API_TOKEN", "token-de-teste")
    monkeypatch.setattr(pipefy_cards, "buscar_cards", lambda ids: [_card("8812345")])
    monkeypatch.setattr(pipefy_cards, "baixar_url",
                        lambda u: baixados.append(u) or _pdf("Comprovante PF100"))

    r = cp.completar(s, c["eu"], titulo_ids=[t.id])
    assert r["lidos"] == 1 and r["titulos_mudados"] == 1, r
    s.refresh(t)
    assert t.descricao == "Cimento CP-II para a laje do bloco B"
    assert t.notas_fiscais == ["4512"]
    s.refresh(pg)
    assert pg.comprovante_anexo_id, "o comprovante do card ficou ligado à baixa"
    juros = s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").one()
    assert juros.valor == Decimal("23.40")
    assert juros.comprovante_anexo_id == pg.comprovante_anexo_id

    # segunda rodada: assinatura nova no link, mesmo arquivo — nada de novo
    monkeypatch.setattr(pipefy_cards, "buscar_cards", lambda ids: [_card("8812345", "b")])
    r2 = cp.completar(s, c["eu"], titulo_ids=[t.id])
    assert r2["titulos_mudados"] == 0 and len(baixados) == 1, (r2, baixados)
    assert s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").count() == 1

    # o banco tirou parcela + juros numa linha só: casa sem juros novos
    ex = Extrato(conta_bancaria_id=c["brad"].id, data_lancamento=hoje(), valor=Decimal("-1023.40"),
                 historico="PIX_DEB 11222333000181 CASA DO CONSTRUTOR",
                 nome_contraparte="CASA DO CONSTRUTOR", hash_linha="pf-1")
    s.add(ex)
    s.flush()
    rc = C.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert rc["com_juros"] == 0
    assert C.falta_na_linha(s, ex) == 0
    assert s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").count() == 1


def test_sem_comprovante_os_juros_esperam_e_a_rodada_escolhe_quem_falta(c, monkeypatch):
    s = c["s"]
    t, p = c["titulo"]("PF200", "1000.00", ref="8812346")
    svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    t2, _ = c["titulo"]("PF201", "50.00", ref="8812347")       # nunca lido, sem baixa
    s.commit()
    sem_comp = _card("8812346")
    sem_comp["fields"] = [f for f in sem_comp["fields"] if f["field"]["id"] != "comprovante"]
    pedidos = []
    monkeypatch.setenv("PIPEFY_API_TOKEN", "token-de-teste")
    monkeypatch.setattr(pipefy_cards, "buscar_cards",
                        lambda ids: pedidos.append(list(ids)) or [sem_comp, _card("8812347")])
    monkeypatch.setattr(pipefy_cards, "baixar_url", lambda u: _pdf("x"))
    r = cp.completar(s, c["eu"])
    assert len(pedidos) == 1 and set(pedidos[0]) >= {"8812346", "8812347"}, "um lote só"
    assert s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").count() == 0, \
        "sem comprovante, a conciliação lançaria os juros de novo"
    assert r["lidos"] >= 2
    # o título lido e sem mudança não volta na próxima rodada; o da baixa sem
    # comprovante volta só no dia seguinte
    pedidos.clear()
    cp.completar(s, c["eu"])
    assert not pedidos or not ({"8812346", "8812347"} & set(pedidos[0]))


def test_sem_token_ou_com_o_pipefy_fora_nada_fica_marcado_como_lido(c, monkeypatch):
    from sqlalchemy import text
    s = c["s"]
    t, _ = c["titulo"]("PF300", "80.00", ref="8812348")
    s.commit()
    monkeypatch.delenv("PIPEFY_API_TOKEN", raising=False)
    monkeypatch.delenv("PIPEFY_TOKEN", raising=False)
    r = cp.completar(s, c["eu"], titulo_ids=[t.id])
    assert r["avisos"] and r["lidos"] == 0
    monkeypatch.setenv("PIPEFY_API_TOKEN", "token-de-teste")
    monkeypatch.setattr(pipefy_cards, "buscar_cards", lambda ids: [])
    r = cp.completar(s, c["eu"], titulo_ids=[t.id])
    assert r["avisos"] and r["lidos"] == 0
    assert not s.execute(text("SELECT 1 FROM pipefy_complemento WHERE titulo_id = :t"),
                         {"t": t.id}).first(), "o título continua na fila"


def test_le_25_cards_baixa_os_arquivos_deles_e_so_entao_le_os_proximos(c, monkeypatch):
    """22/12/2026 — o link do Pipefy vence: lendo os 500 cards de uma vez e
    baixando depois, os últimos chegavam vencidos ("401", "416")."""
    s = c["s"]
    ids = []
    for i in range(30):
        t, _ = c["titulo"](f"PL{i:03d}", "10.00", ref=f"77{i:05d}")
        ids.append(t.id)
    s.commit()
    linha_do_tempo = []

    def buscar(lote):
        linha_do_tempo.append(("ler", len(lote)))
        return [_card(x) for x in lote]
    monkeypatch.setenv("PIPEFY_API_TOKEN", "token-de-teste")
    monkeypatch.setattr(pipefy_cards, "buscar_cards", buscar)
    monkeypatch.setattr(pipefy_cards, "baixar_url",
                        lambda u: linha_do_tempo.append(("baixar", 1)) or _pdf(u))
    r = cp.completar(s, c["eu"], titulo_ids=ids)
    assert r["lidos"] == 30, r
    leituras = [i for i, x in enumerate(linha_do_tempo) if x[0] == "ler"]
    assert [linha_do_tempo[i][1] for i in leituras] == [25, 5]
    # entre a 1ª e a 2ª leitura, os arquivos do 1º lote já foram baixados
    assert any(x[0] == "baixar" for x in linha_do_tempo[leituras[0]:leituras[1]])
