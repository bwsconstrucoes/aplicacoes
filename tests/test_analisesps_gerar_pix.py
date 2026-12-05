# -*- coding: utf-8 -*-
"""Gerar Pix pela tela (05/12/2026): chave + valor → copia e cola e QR Code; um copia e
cola pronto → só o QR Code. Chaves inventadas."""
import base64

import pytest

from tests.test_analisesps_telas import app, como, SENHA_OPERADOR  # noqa: F401


@pytest.mark.parametrize("chave, tipo, esperado", [
    ("529.982.247-25", "cpf", "52998224725"),
    ("12.345.678/0001-95", "cnpj", "12345678000195"),
    ("fulano@exemplo.com", "email", "fulano@exemplo.com"),
    ("(81) 98765-4321", "telefone", "+5581987654321"),
    ("123e4567-e89b-12d3-a456-426614174000", "aleatoria", "123e4567-e89b-12d3-a456-426614174000"),
])
def test_cada_TIPO_de_chave_vira_copia_e_cola_e_QR(chave, tipo, esperado):
    from app.apps.analisesps import pix_brcode as px
    feito = px.gerar_para_tela(chave, "1.250,00")
    assert esperado in feito["payload"] and "54071250.00" in feito["payload"]
    assert px.validar_payload(feito["payload"])["crc_ok"]
    assert base64.b64decode(feito["qr"]).startswith(b"\x89PNG")
    assert not feito["so_qr"] and px.ROTULO_DO_TIPO[tipo] in feito["resumo"]
    assert "R$ 1.250,00" in feito["resumo"]


def test_COPIA_E_COLA_gera_so_o_QR_e_diz_o_valor_de_dentro():
    from app.apps.analisesps import pix_brcode as px
    pronto = px.gerar_pix("fulano@exemplo.com", "99,90")["payload"]
    feito = px.gerar_para_tela(pronto, valor="10,00")
    assert feito["so_qr"] and feito["payload"] == pronto
    assert "99.90" in feito["resumo"] and "ignorado" in feito["aviso"]
    estragado = pronto[:-4] + "0000"
    assert "não fecha" in px.gerar_para_tela(estragado)["aviso"]


def test_sem_valor_ou_sem_chave_a_tela_diz_o_que_falta():
    from app.apps.analisesps import pix_brcode as px
    with pytest.raises(ValueError, match="valor"):
        px.gerar_para_tela("fulano@exemplo.com", "")
    with pytest.raises(ValueError, match="chave"):
        px.gerar_para_tela("  ", "10,00")


def test_pela_TELA_o_botao_existe_e_a_rota_responde(app):  # noqa: F811
    cliente = como(app, SENHA_OPERADOR)
    html = cliente.get("/analisesps/solicitacoes").get_data(as_text=True)
    assert 'id="ba-gerar-pix"' in html and 'id="dialogo-gerar-pix"' in html
    r = cliente.post("/analisesps/api/pix/gerar", data={"chave": "fulano@exemplo.com",
                                                          "valor": "50,00"})
    assert r.status_code == 200 and r.get_json()["ok"]
    r = cliente.post("/analisesps/api/pix/gerar", data={"chave": "fulano@exemplo.com"})
    assert r.status_code == 400 and "valor" in r.get_json()["erro"]
