# -*- coding: utf-8 -*-
"""
AGENDAR BANCO — o pedido ao Robô Bradesco v3 (20/12/2026). Dados inventados.

O dono: *"quero criar um novo botão chamado Agendar Banco (…) As travas que
impedem envio permanecem as mesmas"* — mais as do filtro da aba SPsAgendar, de
onde o robô antigo lê. E *"envie o usuário para o robô V3 pra ficar identificado
quem disparou"*.
"""
import datetime as dt
import json

import pytest

from app.apps.analisesps import agendar_banco as ab

# CPF e CNPJ inventados, com dígito verificador válido.
CPF = "52998224725"
CNPJ = "11222333000181"


def sp(**campos):
    base = {"id": "9001", "credor": "FORNECEDOR TESTE", "documento": "11.222.333/0001-81",
            "valor": "1.234,56", "valor_num": "1234.56", "centro_custo": "OBRATESTE",
            "forma_pagamento": "Pix", "status_pgt": "Pagar",
            "info_pgt": "Chave Pix: x@exemplo.com", "agendado": "",
            "validacao": "Sim", "codigo_barras": "INVALIDO", "conta": "50024-0"}
    base.update(campos)
    return base


# ---------------------------------------------------------------------------
# A chave Pix
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("info,esperado", [
    ("Chave Pix: x@exemplo.com", ("email", "x@exemplo.com")),
    ("Chave Pix: 11.222.333/0001-81", ("cnpj", CNPJ)),
    ("Chave Pix: 529.982.247-25", ("cpf", CPF)),
    (f"Chave Pix: {CPF}", ("cpf", CPF)),
    ("Chave Pix: 81999998888", ("telefone", "81999998888")),   # 11 dígitos, CPF inválido
    ("Chave Pix: +55 81 99999-8888", ("telefone", "81999998888")),
    ("Chave Pix: (81) 99999-8888", ("telefone", "81999998888")),
    ("Chave Pix: 123e4567-e89b-12d3-a456-426614174000",
     ("aleatoria", "123e4567-e89b-12d3-a456-426614174000")),
])
def test_o_TIPO_DA_CHAVE_sai_da_informacao_de_pagamento(info, esperado):
    assert ab.tipo_da_chave(info) == esperado


def test_copia_e_cola_vai_inteiro():
    payload = "00020126580014br.gov.bcb.pix0136123e4567-e89b-12d3-a456-4266141740005204000053039865802BR6304ABCD"
    assert ab.tipo_da_chave(payload) == ("copiaecola", payload)


@pytest.mark.parametrize("info", ["Chave Pix:", "Chave Pix: pagar ao joão", "Chave Pix: 12345"])
def test_chave_que_nao_e_chave_NAO_E_ADIVINHADA(info):
    tipo, motivo = ab.tipo_da_chave(info)
    assert tipo is None and motivo


# ---------------------------------------------------------------------------
# As travas e o pagamento
# ---------------------------------------------------------------------------
def test_o_PIX_pronto_para_o_robo():
    item, motivos = ab.pagamento(sp(), linha=57)
    assert motivos == []
    assert item == {"id": "9001", "credor": "FORNECEDOR TESTE",
                    "documento": "11.222.333/0001-81", "linha_planilha": 57,
                    "conta_debito": "50024-0", "ab_anterior": "",
                    "tipo": "pix", "pix_tipo": "email",
                    "chave": "x@exemplo.com", "valor": 1234.56}


def test_BOLETO_e_CONVENIO_pelo_primeiro_digito():
    # Desde 22/12/2026 o código precisa passar no dígito verificador: os
    # códigos são montados com as contas da FEBRABAN (ver o teste de lá).
    from tests.test_analisesps_pagamento_omie import _boleto_valido, _m10
    _barras, boleto = _boleto_valido()
    item, _ = ab.pagamento(sp(forma_pagamento="Boleto", codigo_barras=boleto))
    assert item["tipo"] == "boleto" and item["codigo_barras"] == boleto
    sem_dv = "836" + "00000012345" + "6789" + "0" * 25
    convenio = sem_dv[:3] + str(_m10(sem_dv)) + sem_dv[3:]
    item, _ = ab.pagamento(sp(forma_pagamento="Boleto", codigo_barras=convenio))
    assert item["tipo"] == "convenio"
    errado = boleto[:-1] + str((int(boleto[-1]) + 1) % 10)
    _item, motivos = ab.pagamento(sp(forma_pagamento="Boleto", codigo_barras=errado))
    assert any("dígito verificador" in m for m in motivos)


def test_o_CONSORCIO_vai_com_a_empresa_certa():
    item, _ = ab.pagamento(sp(centro_custo="IFPESANTACRUZ"))
    assert item["empresa"] == "consorcio"


@pytest.mark.parametrize("campos,trecho", [
    ({"validacao": ""}, "sem validação"),
    ({"validacao": "Não"}, "sem validação"),
    ({"centro_custo": ""}, "sem obra"),
    ({"info_pgt": "Chave Pix: Atualizar Chave"}, "Atualizar Pix"),
    ({"info_pgt": "Chave Pix:"}, "Atualizar Pix"),
    ({"info_pgt": "Chave Pix: a7398865-d869-4437-b7a9-fc6fe904c4d7"}, "conta do SomaPay"),
    ({"status_pgt": "Pago Parcial"}, "não \"Pagar\""),
    ({"agendado": "Agendado"}, "já está"),
    ({"agendado": "Agendando"}, "já está"),
    ({"agendado": "verificar"}, "já está"),
    ({"agendado": "Agendar"}, "robô antigo"),
    ({"forma_pagamento": "BeeVale", "info_pgt": "Chave Pix: x@exemplo.com"}, "Beevale"),
    ({"forma_pagamento": "Boleto", "codigo_barras": "INVALIDO"}, "boleto inválido"),
    ({"forma_pagamento": "Transferência Bancária"}, "transferência"),
    ({"forma_pagamento": "Dinheiro"}, "não é paga pelo robô"),
    # 20/12/2026: "se a conta for 92945-9" — e qualquer dígito da mesma conta.
    ({"conta": "92945-9"}, "não é paga pelo robô do banco"),
    ({"conta": "92945-8"}, "não é paga pelo robô do banco"),
])
def test_cada_TRAVA_segura_a_SP_e_diz_por_que(campos, trecho):
    item, motivos = ab.pagamento(sp(**campos))
    assert item is None
    assert any(trecho in m for m in motivos), motivos


def test_falha_agendar_e_desagendar_PODEM_ir_ao_robo():
    for agendado in ("falhaagendar", "Falha Agendar", "Desagendar", ""):
        assert ab.pagamento(sp(agendado=agendado))[1] == []


def test_o_PEDIDO_leva_a_origem_planilha_e_QUEM_disparou():
    corpo = ab.pedido([{"id": "1"}], "Marcelo")
    assert corpo == {"tipo": "agendar", "origem": "planilha",
                     "solicitante": "Marcelo (Análise de SPs)", "pagamentos": [{"id": "1"}]}
    assert ab.nome_do_pedido("Marcelo Leitão", dt.datetime(2026, 12, 20, 15, 30, 12)) \
        == "agendar_20261220_153012_marcelo"


# ---------------------------------------------------------------------------
# A ordem, com banco de verdade: planilha → banco daqui → Dropbox
# ---------------------------------------------------------------------------
class AbaFalsa:
    def __init__(self, ids, falhar=False, agendados=None):
        self.ids, self.falhar, self.gravado = ["ID"] + ids, falhar, []
        self.agendados = ["Agendado"] + list(agendados or [])

    def col_values(self, n):
        return self.ids

    def batch_get(self, faixas, major_dimension=None):
        return [[self.ids] if f.startswith("A:") else [self.agendados] for f in faixas]

    def batch_update(self, atualizacoes, value_input_option=None):
        if self.falhar:
            raise RuntimeError("planilha fora")
        self.gravado.append({a["range"]: a["values"][0][0] for a in atualizacoes})


@pytest.mark.banco
def test_AGENDAR_BANCO_marca_agendando_e_manda_o_pedido(banco_analisesps):
    from app.apps.analisesps.db import consultar, consultar_um, conexao
    from tests.test_analisesps_banco import semear, sp as sp_planilha

    semear([sp_planilha("1001", status_pgt="Pagar", forma_pagamento="Pix",
                        info_pgt="Chave Pix: x@exemplo.com", validacao="Sim",
                        centro_custo="OBRATESTE", valor="100,00", conta="50024-0"),
            sp_planilha("1002", status_pgt="Pagar", forma_pagamento="Pix",
                        info_pgt="Chave Pix: x@exemplo.com", validacao="",
                        centro_custo="OBRATESTE", valor="50,00")])
    with conexao() as conn:   # um "Agendar" antigo ainda na fila de escrita
        conn.execute("INSERT INTO analisesps.fila (sp_id, coluna, valor, criado_em, tentativas) "
                     "VALUES ('1001', 'agendado', 'Agendar', now(), 0)")
        conn.commit()
    aba, subidos = AbaFalsa(["1002", "1001"]), []
    feito = ab.agendar(["1001", "1002"], "Marcelo", "operador", aba=aba,
                       subir=lambda conteudo, caminho: subidos.append((conteudo, caminho)),
                       agora=dt.datetime(2026, 12, 20, 15, 30, 12))

    assert feito["ok"] and feito["enviadas"] == ["1001"]
    assert feito["presas"] == [{"id": "1002", "motivos": ["sem validação (Validação precisa estar \"Sim\")"]}]
    assert aba.gravado == [{"AB3": "Agendando"}], "a planilha antes de tudo, na linha da SP"
    [(conteudo, caminho)] = subidos
    assert caminho.endswith("/Bradesco_Pgt_VM/fila/agendar_20261220_153012_marcelo.json")
    corpo = json.loads(conteudo)
    assert corpo["origem"] == "planilha" and corpo["solicitante"] == "Marcelo (Análise de SPs)"
    assert corpo["pagamentos"][0]["linha_planilha"] == 3
    assert corpo["pagamentos"][0]["ab_anterior"] == "", "o robô devolve se não começar"
    assert consultar_um("SELECT agendado FROM analisesps.sps WHERE id = '1001'")[0] == "Agendando"
    assert consultar_um("SELECT count(*) FROM analisesps.fila WHERE sp_id = '1001'")[0] == 0, \
        "o 'Agendar' atrasado na fila apagaria o resultado do robô"
    assert consultar("SELECT acao, pessoa FROM analisesps.log_alteracoes WHERE sp_id = '1001'") \
        == [("Agendar Banco", "Marcelo")]


@pytest.mark.banco
def test_se_o_DROPBOX_recusa_a_coluna_volta_ao_que_era(banco_analisesps):
    from app.apps.analisesps.db import consultar_um
    from tests.test_analisesps_banco import semear, sp as sp_planilha

    semear([sp_planilha("1001", status_pgt="Pagar", forma_pagamento="Pix",
                        info_pgt="Chave Pix: x@exemplo.com", validacao="Sim",
                        centro_custo="OBRATESTE", valor="100,00", agendado="falhaagendar")])
    aba = AbaFalsa(["1001"])

    def recusa(conteudo, caminho):
        raise RuntimeError("sem rede")
    with pytest.raises(ab.ErroDoAgendamento, match="voltou ao que era"):
        ab.agendar(["1001"], "Marcelo", aba=aba, subir=recusa)
    assert aba.gravado == [{"AB2": "Agendando"}, {"AB2": "falhaagendar"}]
    assert consultar_um("SELECT agendado FROM analisesps.sps WHERE id = '1001'")[0] == "falhaagendar"


@pytest.mark.banco
def test_se_a_PLANILHA_recusa_nada_vai_ao_robo(banco_analisesps):
    from tests.test_analisesps_banco import semear, sp as sp_planilha
    semear([sp_planilha("1001", status_pgt="Pagar", forma_pagamento="Pix",
                        info_pgt="Chave Pix: x@exemplo.com", validacao="Sim",
                        centro_custo="OBRATESTE", valor="100,00")])
    subidos = []
    with pytest.raises(ab.ErroDoAgendamento, match="Nada foi enviado"):
        ab.agendar(["1001"], "Marcelo", aba=AbaFalsa(["1001"], falhar=True),
                   subir=lambda *a: subidos.append(a))
    assert subidos == []


@pytest.mark.banco
def test_AGENDANDO_nao_aceita_o_Agendar_antigo_e_DESAGENDAR_avisa_o_robo(banco_analisesps,
                                                                       monkeypatch):
    from flask import Flask

    from app.apps.analisesps import tarefas, web
    from tests.test_analisesps_banco import semear, sp as sp_planilha

    semear([sp_planilha("1001", status_pgt="Pagar", agendado="Agendando")])
    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        conn.execute("INSERT INTO analisesps.log_alteracoes (sp_id, coluna, valor, acao, "
                     "  perfil, status) VALUES ('1001', 'agendado', 'Agendando', "
                     "  'Agendar Banco', 'operador', 'enviado')")
        conn.commit()
    monkeypatch.setenv("ANALISESPS_SENHA_OPERADOR", "op")
    monkeypatch.setattr(tarefas, "disparar", lambda *a, **k: {"ok": True})
    subidos = []
    monkeypatch.setattr(ab, "_subir_no_dropbox", lambda c, p: subidos.append((c, p)))
    aplicativo = Flask(__name__)
    aplicativo.secret_key = "teste"
    aplicativo.register_blueprint(web.bp)
    with aplicativo.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": "op", "nome": "Marcelo"})
        r = cliente.post("/analisesps/api/alterar", json={
            "ids": ["1001"], "coluna": "agendado", "valor": "Agendar", "acao": "Agendar"})
        assert r.status_code == 409 and "Agendando" in r.get_json()["erro"]
        r = cliente.post("/analisesps/api/alterar", json={
            "ids": ["1001"], "coluna": "agendado", "valor": "Desagendar", "acao": "Desagendar"})
        assert r.status_code == 200 and r.get_json()["robo"]["liberadas"] == ["1001"]
    [(conteudo, caminho)] = subidos
    assert "/fila/liberar_" in caminho
    corpo = json.loads(conteudo)
    assert corpo["tipo"] == "liberar" and corpo["ids"] == ["1001"]
    assert corpo["solicitante"].endswith("(Análise de SPs)"), "quem desagendou vai junto"


@pytest.mark.banco
def test_AGENDANDO_VELHO_aqui_e_conferido_na_planilha(banco_analisesps):
    """20/12/2026, SP 1493373894: o robô parou antes de enviar e devolveu o status na
    PLANILHA; o banco daqui seguiu "Agendando" e o reenvio foi recusado."""
    from app.apps.analisesps.db import consultar_um
    from tests.test_analisesps_banco import semear, sp as sp_planilha

    pronta = dict(status_pgt="Pagar", forma_pagamento="Pix", info_pgt="Chave Pix: x@exemplo.com",
                  validacao="Sim", centro_custo="OBRATESTE", valor="100,00", agendado="Agendando")
    semear([sp_planilha("1001", **pronta), sp_planilha("1002", **pronta)])
    # na planilha: a 1001 já voltou ("" = o anterior); a 1002 o robô ainda está fazendo
    aba, subidos = AbaFalsa(["1001", "1002"], agendados=["", "Agendando"]), []
    feito = ab.agendar(["1001", "1002"], "Marcelo", aba=aba,
                       subir=lambda conteudo, caminho: subidos.append(caminho))

    assert feito["enviadas"] == ["1001"]
    assert feito["presas"] == [{"id": "1002", "motivos": ["já está \"Agendando\""]}]
    assert len(subidos) == 1
    assert consultar_um("SELECT agendado FROM analisesps.sps WHERE id = '1001'")[0] == "Agendando", \
        "corrigida pela planilha e marcada de novo pelo envio"
    assert consultar_um("SELECT agendado FROM analisesps.sps WHERE id = '1002'")[0] == "Agendando"


@pytest.mark.banco
def test_DESAGENDAR_pelo_WhatsApp_so_o_que_nao_foi_ao_banco(banco_analisesps, monkeypatch):
    from app.apps.analisesps import tarefas
    from app.apps.analisesps.db import consultar, consultar_um
    from tests.test_analisesps_banco import semear, sp as sp_planilha

    monkeypatch.setattr(tarefas, "disparar", lambda *a, **k: {"ok": True})
    semear([sp_planilha("1001", agendado="falhaagendar"), sp_planilha("1002", agendado="Agendado"),
            sp_planilha("1003", agendado="verificar"), sp_planilha("1004", agendado="Agendando"),
            sp_planilha("1005", agendado="Agendando"), sp_planilha("1006", agendado="")])
    # na planilha, a 1004 já voltou (falha do robô); a 1005 o robô ainda está fazendo
    aba = AbaFalsa(["1001", "1002", "1003", "1004", "1005", "1006"],
                   agendados=["falhaagendar", "Agendado", "verificar", "Agendar", "Agendando", ""])
    feito = ab.desagendar(["1001", "1002", "1003", "1004", "1005", "1006", "9999"],
                          "Ana (WhatsApp)", aba=aba)

    assert feito["desagendadas"] == ["1001", "1004"]
    motivos = {p["id"]: p["motivos"][0] for p in feito["presas"]}
    assert motivos["1002"] == "foi agendada" and "verificar" in motivos["1003"]
    assert feito["conferir"] == ["1002", "1003"]
    assert "ainda está com ela" in motivos["1005"]
    assert motivos["1006"] == "não está agendada" and motivos["9999"] == "não existe na base"
    assert consultar_um("SELECT agendado FROM analisesps.sps WHERE id = '1004'")[0] == "Desagendar"
    assert consultar("SELECT sp_id, valor FROM analisesps.fila ORDER BY sp_id") \
        == [("1001", "Desagendar"), ("1004", "Desagendar")], "vai à planilha pela fila"
    assert consultar_um("SELECT pessoa, perfil FROM analisesps.log_alteracoes WHERE sp_id = '1001'") \
        == ("Ana (WhatsApp)", "WhatsApp")


@pytest.mark.banco
def test_LIBERAR_pelo_WhatsApp_desagenda_o_verificar_e_solta_no_robo(banco_analisesps, monkeypatch):
    """20/12/2026, o dono: "nessa situação era pra conseguir reverter" — a SP ficou
    "verificar" sem ter ido ao banco (a senha não entrou)."""
    from app.apps.analisesps import tarefas
    from app.apps.analisesps.db import consultar_um
    from tests.test_analisesps_banco import semear, sp as sp_planilha

    monkeypatch.setattr(tarefas, "disparar", lambda *a, **k: {"ok": True})
    monkeypatch.setattr(ab, "passaram_pelo_robo", lambda ids: [i for i in ids if i == "1003"])
    semear([sp_planilha("1002", agendado="Agendado"), sp_planilha("1003", agendado="verificar")])
    subidos = []
    feito = ab.desagendar(["1002", "1003"], "Ana (WhatsApp)", aba=AbaFalsa(["1002", "1003"]),
                          forcar=True, subir=lambda corpo, caminho: subidos.append(caminho))

    assert feito["desagendadas"] == ["1002", "1003"] and feito["presas"] == []
    assert consultar_um("SELECT agendado FROM analisesps.sps WHERE id = '1003'")[0] == "Desagendar"
    assert feito["robo"]["liberadas"] == ["1003"]
    assert len(subidos) == 1 and "/fila/liberar_" in subidos[0]
