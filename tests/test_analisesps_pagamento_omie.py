# -*- coding: utf-8 -*-
"""Consultar no Omie e equalizar a SPsBD (08/10/2026) — as regras, sem banco."""
import pytest

from app.apps.analisesps import pagamento_omie as po
from app.apps.analisesps import pipefy


def test_o_codigo_e_o_da_coluna_P_ou_Int_mais_a_SP():
    assert po.codigo_de_integracao("1426036778", " Int1426036778 ") == "Int1426036778"
    assert po.codigo_de_integracao("1426036778", "") == "Int1426036778"


def test_a_conta_vai_so_com_o_numero_como_o_BaixaBradesco_grava():
    assert po.conta_da_planilha("Bradesco - 50024-0") == "50024-0"
    assert po.conta_da_planilha("BD 7011-4 (Ag 3311)") == "7011-4"
    assert po.conta_da_planilha("Caixa da obra") == "Caixa da obra"
    assert po.conta_da_planilha("") == ""


def test_campo_vazio_no_card_NAO_apaga_o_que_a_planilha_sabe():
    assert po.valores_do_card({"data": "2026-10-07", "comprovante": "",
                               "banco": ""}) == {"data_pagamento": "07/10/2026"}
    assert po.valores_do_card({"data": "07/10/2026 14:30",
                               "comprovante": "https://x/y.html",
                               "banco": "Bradesco 92945-8"}) == {
        "data_pagamento": "07/10/2026", "comprovante": "https://x/y.html",
        "_ak": "92945-8"}
    assert po.valores_do_card({"data": "lixo"}) == {}


def test_o_que_FALTA_na_planilha():
    assert po.falta_na_planilha({"status_pgt": "Pagar"}) == ["status", "data", "comprovante"]
    assert po.falta_na_planilha({"status_pgt": "Pago", "data_pagamento": "01/10/2026",
                                 "comprovante": "x"}) == []


def test_conector_e_anexo_chegam_como_lista_e_fica_o_primeiro():
    assert pipefy._primeiro_valor('["Bradesco - 50024-0"]') == "Bradesco - 50024-0"
    assert pipefy._primeiro_valor("[]") == ""
    assert pipefy._primeiro_valor(None) == ""
    assert pipefy._primeiro_valor("texto [x]") == "texto [x]"


def test_ler_os_cards_e_UMA_ida_por_leva_e_um_card_ruim_nao_esconde_os_outros(monkeypatch):
    idas = []

    def postar(consulta, token=None):
        idas.append(consulta)
        return {"data": {"c0": {"id": "11", "current_phase": {"id": "1", "name": "Pagar"},
                                "fields": [
                                    {"name": "x", "field": {"label": "Data do Pagamento"}, "value": "07/10/2026"},
                                    {"name": "x", "field": {"label": "Comprovante HTML/Email (Integração)"}, "value": "https://c"},
                                    {"name": "x", "field": {"label": "Banco do Pagamento"}, "value": '["BD 7011-4"]'}]},
                         "c1": None},
                "errors": [{"message": "card não encontrado", "path": ["c1"]}]}
    monkeypatch.setattr(pipefy, "_postar", postar)
    lidos = pipefy.ler_pagamentos(["11", "22"], token="t")
    assert len(idas) == 1
    assert lidos["11"] == {"fase_id": "1", "fase": "Pagar", "data": "07/10/2026",
                           "comprovante": "https://c", "banco": "BD 7011-4"}
    assert lidos["_erros"] == {"22": "card não encontrado"}


def test_mover_os_cards_em_LOTE_e_por_mutation(monkeypatch):
    idas = []

    def postar(consulta, token=None):
        idas.append(consulta)
        return {"data": {"c0": {"clientMutationId": None}, "c1": None},
                "errors": [{"message": "sem permissão", "path": ["c1"]}]}
    monkeypatch.setattr(pipefy, "_postar", postar)
    r = pipefy.mover_cards(["11", "22"], pipefy.FASE_PAGO_ALIMENTAR_OMIE, token="t")
    assert len(idas) == 1 and idas[0].startswith("mutation {")
    assert "destination_phase_id: 309521694" in idas[0]
    assert r == {"movidos": ["11"], "erros": {"22": "sem permissão"}}


def test_id_de_card_que_nao_e_numero_e_recusado_antes_de_ir_ao_pipefy():
    with pytest.raises(pipefy.ErroDoPipefy):
        pipefy.mover_cards(["11) { x }"], "1", token="t")


def test_CHAVE_PIX_A_ATUALIZAR_e_reconhecida():
    """09/10/2026: BeeVale/Pix com a chave "Atualizar Chave" não se agenda."""
    from app.apps.analisesps.pagamentos import chave_a_atualizar
    assert chave_a_atualizar("BeeVale", "Chave Pix: Atualizar Chave")
    assert chave_a_atualizar("Pix", "Chave Pix: ATUALIZAR CHAVE PIX")
    assert chave_a_atualizar("BEEVALE", "atualizar chave")
    assert not chave_a_atualizar("BeeVale", "Chave Pix: 123.456.789-01")
    assert not chave_a_atualizar("Boleto", "Atualizar Chave"), "boleto não tem chave Pix"
    assert not chave_a_atualizar("BeeVale", "", "Pago"), "vazia e já paga não pede chave"



def test_SO_O_ROTULO_Chave_Pix_tambem_e_Atualizar_Pix():
    """22/12/2026, o dono: *"quando a coluna Y tiver somente a informação
    'Chave Pix:'"*. Só o rótulo, sem chave nenhuma depois."""
    from app.apps.analisesps.pagamentos import chave_a_atualizar
    assert chave_a_atualizar("Pix", "Chave Pix:")
    assert chave_a_atualizar("BeeVale", "  chave pix:  ")
    assert chave_a_atualizar("Pix", "CHAVE PIX")
    assert not chave_a_atualizar("Boleto", "Chave Pix:"), "boleto não tem chave Pix"
    assert not chave_a_atualizar("Pix", "Chave Pix: 11999998888")
    assert chave_a_atualizar("Pix", "Chave Pix: ")


def test_Y_VAZIA_e_Atualizar_Pix_enquanto_nao_esta_paga_nem_cancelada():
    """22/12/2026, o dono: *"coluna Y vazia com coluna O diferente de Pago ou de
    Cancelado."*"""
    from app.apps.analisesps.pagamentos import chave_a_atualizar
    assert chave_a_atualizar("Pix", "", "Pagar")
    assert chave_a_atualizar("BeeVale", "   ", "")
    assert chave_a_atualizar("Pix", None, "Pago Parcial"), "parcial ainda deve"
    assert not chave_a_atualizar("Pix", "", "Pago")
    assert not chave_a_atualizar("Pix", "", "Cancelado")
    assert not chave_a_atualizar("BeeVale", "", "cancelada")
    assert not chave_a_atualizar("Boleto", "", "Pagar"), "boleto não tem chave Pix"


def test_SEM_NF_destaca_menos_BeeVale_rescisao_ferias_e_salarios():
    """09/10/2026: *"tudo que não tiver número de nota (…) um destaque. Se for
    BeeVale, não precisa (…) rescisão, férias, salários e ordenados não."*"""
    from app.apps.analisesps.pagamentos import falta_nota, sem_validacao
    assert falta_nota("Boleto", "Material", "", "Pagar")
    assert falta_nota("Pix", "Serviço", " ", "Pago"), "paga sem nota também se destaca"
    assert not falta_nota("Boleto", "Material", "1234", "Pagar")
    assert not falta_nota("BeeVale", "Material", "", "Pagar")
    for tipo in ("Rescisão", "RESCISOES", "Férias", "Salários e Ordenados"):
        assert not falta_nota("Pix", tipo, "", "Pagar"), tipo
    assert not falta_nota("Boleto", "Material", "", "Cancelado")
    assert sem_validacao("", "Pagar") and sem_validacao(None, "")
    assert not sem_validacao("Sim", "Pagar")
    assert not sem_validacao("", "Pago") and not sem_validacao("", "Cancelado")


def test_ATUALIZAR_SP_quando_falta_a_obra():
    """09/10/2026: SP que veio incompleta do sistema de compras (sem obra)."""
    from app.apps.analisesps.pagamentos import atualizar_sp
    assert atualizar_sp("", "Pagar") and atualizar_sp("  ", "")
    assert not atualizar_sp("CREPEEXU", "Pagar")
    assert not atualizar_sp("", "Pago") and not atualizar_sp("", "Cancelado")


def test_o_LINK_DE_BAIXAR_do_anexo_e_do_comprovante():
    """09/10/2026: dois ícones de baixar, anexo e comprovante."""
    from app.apps.analisesps.formatos import link_de_download, links_da_celula
    assert link_de_download("https://www.dropbox.com/s/abc/c.pdf?dl=0") == \
        "https://www.dropbox.com/s/abc/c.pdf?dl=1"
    assert link_de_download("https://www.dropbox.com/scl/fi/x/c.pdf?rlkey=k") == \
        "https://www.dropbox.com/scl/fi/x/c.pdf?rlkey=k&dl=1"
    assert link_de_download("https://drive.google.com/file/d/1AbC_d-9/view?usp=sharing") == \
        "https://drive.google.com/uc?export=download&id=1AbC_d-9"
    assert link_de_download("https://drive.google.com/open?id=XYZ") == \
        "https://drive.google.com/uc?export=download&id=XYZ"
    assert link_de_download("https://app.pipefy.com/storage/v1/signed/a.pdf") == \
        "https://app.pipefy.com/storage/v1/signed/a.pdf"
    assert links_da_celula("https://a.com/1.pdf, https://b.com/2.pdf") == [
        "https://a.com/1.pdf", "https://b.com/2.pdf"]
    assert links_da_celula("sem link") == [] and links_da_celula(None) == []


# ---------------------------------------------------------------------------
# BOLETO INVÁLIDO (22/12/2026). Os códigos são MONTADOS aqui, com as contas da
# FEBRABAN escritas de novo no teste — não com as do sistema, senão o teste
# conferiria a regra com ela mesma.
# ---------------------------------------------------------------------------
def _m10(n):
    soma, peso = 0, 2
    for c in reversed(n):
        v = int(c) * peso
        soma += v - 9 if v > 9 else v
        peso = 1 if peso == 2 else 2
    return (10 - soma % 10) % 10


def _m11(n):
    soma, peso = 0, 2
    for c in reversed(n):
        soma += int(c) * peso
        peso = 2 if peso == 9 else peso + 1
    dv = 11 - soma % 11
    return 1 if dv in (0, 10, 11) else dv


def _boleto_valido():
    """(código de barras de 44, linha digitável de 47) de um boleto inventado."""
    sem_dv = "2379" + "9999" + "0000012345" + "1234567890123456789012345"
    barras = sem_dv[:4] + str(_m11(sem_dv)) + sem_dv[4:]
    livre = barras[19:]
    c1 = barras[:4] + livre[:5]
    c2, c3 = livre[5:15], livre[15:25]
    linha = (c1 + str(_m10(c1)) + c2 + str(_m10(c2)) + c3 + str(_m10(c3))
             + barras[4] + barras[5:19])
    return barras, linha


def test_BOLETO_INVALIDO_pelo_digito_verificador_e_pela_quantidade():
    from app.apps.analisesps.pagamentos import boleto_invalido
    barras, linha = _boleto_valido()
    assert boleto_invalido("Boleto", barras, "Pagar") == ""
    assert boleto_invalido("Boleto", linha, "Pagar") == ""
    assert boleto_invalido("Boleto", linha[:10] + " " + linha[10:], "Pagar") == "", \
        "espaço e ponto não contam"
    errado = linha[:-1] + str((int(linha[-1]) + 1) % 10)
    assert "dígito verificador" in boleto_invalido("Boleto", errado, "Pagar")
    assert "dígitos" in boleto_invalido("Boleto", linha[:-2], "Pagar")
    assert boleto_invalido("Boleto", "INVALIDO" + linha, "Pagar").startswith("marcado")
    assert boleto_invalido("Boleto", "", "Pagar") == "sem código de barras"
    assert boleto_invalido("Boleto", "0000", "Pagar") == "sem código de barras"


def test_BOLETO_INVALIDO_so_vale_para_boleto_que_ainda_vai_ser_pago():
    from app.apps.analisesps.pagamentos import boleto_invalido
    assert boleto_invalido("Boleto", "", "Pago") == ""
    assert boleto_invalido("Boleto", "", "Cancelado") == ""
    assert boleto_invalido("Boleto", "", "Pago Parcial") != "", "parcial ainda deve"
    assert boleto_invalido("Pix", "", "Pagar") == ""


def test_conta_de_consumo_lida_pela_leitora_tambem_confere():
    from app.apps.analisesps.pagamentos import boleto_invalido
    sem_dv = "8" + "3" + "6" + "00000012345" + "6789" + "0" * 25   # 43 dígitos, moeda 6
    assert len(sem_dv) == 43
    barras = sem_dv[:3] + str(_m10(sem_dv)) + sem_dv[3:]
    assert boleto_invalido("Boleto", barras, "Pagar") == ""
    errado = barras[:3] + str((int(barras[3]) + 1) % 10) + barras[4:]
    assert boleto_invalido("Boleto", errado, "Pagar") != ""


def test_PIX_PARA_A_CHAVE_DA_CONTA_DO_SOMAPAY_e_Atualizar_Pix():
    """23/12/2026, o dono: *"bloqueia se o pagamento for pra essa chave Pix. Ela é
    da conta do Soma, mas não pagamos mais assim (…) nessa condição também
    adicionar Atualizar Pix."* SÓ A CHAVE SOZINHA: o copia e cola que a carrega
    dentro é o jeito de agora (*"finalizamos com a copia e cola"*) e passa."""
    from app.apps.analisesps.pagamentos import chave_a_atualizar, pix_para_chave_bloqueada
    copia_e_cola = ("00020126810014br.gov.bcb.pix0136a7398865-d869-4437-b7a9-fc6fe904c4d7"
                    "0219PAYMENT_FILE_0000000052040000530398654071000.005802BR5920"
                    "EMPRESA TESTE LTDA6008CIDADE  62240520CashInPlatform000000006304ABCD")
    sozinha = "Chave Pix: a7398865-d869-4437-b7a9-fc6fe904c4d7"
    assert chave_a_atualizar("Pix", sozinha, "Pagar")
    assert chave_a_atualizar("BeeVale", "Chave Pix: A7398865D869 4437B7A9FC6FE904C4D7", "Pagar")
    assert pix_para_chave_bloqueada(sozinha, "Pagar") == "a chave da conta do SomaPay"
    assert not chave_a_atualizar("BeeVale", copia_e_cola, "Pagar"), "copia e cola passa"
    assert not chave_a_atualizar("Pix", sozinha, "Pago"), "o que já foi pago é histórico"
    assert not chave_a_atualizar("Pix", "Chave Pix: 123e4567-e89b-12d3-a456-426614174000", "Pagar")
