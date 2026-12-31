"""Complemento pelo Pipefy (21/12/2026) — as decisões, sem banco.

O dono: "essa sincronia [do OMIE] está pobre. Tem que complementar com a
sincronia do Pipe". Aqui, o que decide o que muda: a descrição só é trocada
quando a do ERP é pobre, e os juros saem do card descontado o que o ERP já
explica (a tarifa de até R$ 50 da sincronia do OMIE, os juros já lançados).
"""
from __future__ import annotations

from decimal import Decimal as D

from app.apps.erp.core.titulos import complemento_pipefy as cp


def _card(**valores):
    rotulos = {"descri_o": "Descrição da Despesa", "n_da_nota_fiscal": "Nº da Nota Fiscal",
               "valor_total_pago": "Valor Total Pago",
               "total_em_acr_scimos": "Total em Acréscimos",
               "comprovante_html_email": "Comprovante HTML/Email (Integração)",
               "comprovante": "Comprovante"}
    tipos = {"comprovante": "attachment"}
    return {"id": "999", "current_phase": {"name": "Pago"},
            "fields": [{"field": {"id": k, "label": rotulos[k], "type": tipos.get(k, "short_text")},
                        "value": v} for k, v in valores.items()]}


def test_descricao_so_troca_quando_a_do_erp_e_pobre():
    assert cp.descricao_melhor("", "Cimento para a laje") == "Cimento para a laje"
    assert cp.descricao_melhor("Material — SP123 (OMIE)", "Cimento") == "Cimento"
    assert cp.descricao_melhor("Cimento p/ laje", "Cimento p/ laje do bloco B, 40 sacos") \
        == "Cimento p/ laje do bloco B, 40 sacos"
    # corrigida à mão no ERP: fica
    assert cp.descricao_melhor("Aluguel de betoneira", "Cimento") is None
    assert cp.descricao_melhor("Cimento", "Cimento") is None


def test_juros_vem_dos_acrescimos_ou_da_diferenca_e_desconta_o_ja_explicado():
    assert cp.juros_que_faltam(baixas=D("1000"), total_pago=None, acrescimos=D("23.40"),
                               ja_explicado=D("0")) == D("23.40")
    assert cp.juros_que_faltam(baixas=D("1000"), total_pago=D("1023.40"), acrescimos=None,
                               ja_explicado=D("0")) == D("23.40")
    # a sincronia do OMIE já tirou R$ 13 como tarifa: não vira juros de novo
    assert cp.juros_que_faltam(baixas=D("1000"), total_pago=D("1013"), acrescimos=None,
                               ja_explicado=D("13")) == 0
    # o OMIE já baixou com os juros dentro
    assert cp.juros_que_faltam(baixas=D("1023.40"), total_pago=D("1023.40"), acrescimos=None,
                               ja_explicado=D("0")) == 0
    # sem baixa, não há juros
    assert cp.juros_que_faltam(baixas=D("0"), total_pago=D("50"), acrescimos=D("5"),
                               ja_explicado=D("0")) == 0


def test_card_lido_pelo_rotulo_e_o_comprovante_do_dropbox_entra():
    lido = cp.ler_card(_card(
        descri_o="Cimento CP-II", n_da_nota_fiscal="4512, 4513",
        valor_total_pago="1.023,40", total_em_acr_scimos="23.40",
        comprovante_html_email="https://www.dropbox.com/s/abc/comp.pdf?dl=0",
        comprovante='["https://app.pipefy.com/storage/v1/signed/orgs/1/c.pdf?signature=x"]'))
    assert lido["descricao"] == "Cimento CP-II"
    assert lido["notas"] == ["4512", "4513"]
    assert lido["total_pago"] == D("1023.40") and lido["acrescimos"] == D("23.40")
    cats = {u: c for _, c, u in lido["anexos"]}
    assert cats["https://www.dropbox.com/s/abc/comp.pdf?dl=0"] == "COMPROVANTE"
    assert len(cats) == 2 and set(cats.values()) == {"COMPROVANTE"}


def test_arquivo_ja_trazido_e_reconhecido_mesmo_com_assinatura_nova():
    a = "https://app.pipefy.com/storage/v1/signed/orgs/1/c.pdf?signature=x"
    b = "https://app.pipefy.com/storage/v1/signed/orgs/1/c.pdf?signature=y"
    assert cp.chave_do_arquivo(a) == cp.chave_do_arquivo(b)
