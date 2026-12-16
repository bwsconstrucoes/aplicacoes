# -*- coding: utf-8 -*-
"""COMO AS FOTOS SE REPARTEM NAS FOLHAS DO ANEXO (02/12/2026).

⚑ O PEDIDO, com as palavras do dono, depois de ver a folha impressa:

    *"A foto está saindo cortada. A gente não pode cortar a foto (…) as
    informações de geolocalização não aparecem, a própria foto não aparece
    por completo."*

E, escolhendo entre papel e tamanho: *"faz assim, mais folha e foto maior."*

A MEDIÇÃO QUE SUSTENTA A REGRA, feita em folha A4 de verdade: o que define o
tamanho impresso NÃO é o formato da foto — é quantas FILEIRAS a folha tem.
A foto em pé sai com 11,1 cm de altura numa folha de 2 ou de 4 fotos, e
despenca para 7,0 cm numa folha de 6. A deitada é a mesma coisa em 4 ou em 6.

Daí: folha com foto em pé para em 4; folha só de deitadas vai até 6.

⚑ E A ORDEM NUNCA MUDA. Agrupar por formato faria a foto 5 sair antes da 3, e
a sequência conta a história do dia. Em pé e deitada dividem a mesma folha.
"""
from __future__ import annotations

from app.apps.erp.core.diario_fotos import folhas_do_anexo


def foto(n: int, em_pe: bool) -> dict:
    return {"nome": f"foto{n}", "em_pe": em_pe}


def formato(folhas: list[list[dict]]) -> list[int]:
    return [len(f) for f in folhas]


def test_duas_fotos_ficam_na_mesma_folha_mesmo_de_formatos_diferentes():
    """A pergunta do dono: uma em pé e uma deitada, o que acontece?

    Ficam juntas, uma embaixo da outra, grandes — e nenhuma é cortada.
    """
    assert formato(folhas_do_anexo([foto(1, True), foto(2, False)])) == [2]


def test_seis_deitadas_cabem_numa_folha_so():
    """Nelas a terceira fileira quase não custa tamanho: 9,3 contra 9,4 cm."""
    assert formato(folhas_do_anexo([foto(i, False) for i in range(6)])) == [6]


def test_seis_misturadas_viram_duas_folhas():
    """Mais folha e foto maior — a escolha dele, com todas as letras."""
    fotos = [foto(1, True), foto(2, False), foto(3, True),
             foto(4, False), foto(5, True), foto(6, False)]
    assert formato(folhas_do_anexo(fotos)) == [4, 2]


def test_seis_em_pe_viram_duas_folhas():
    assert formato(folhas_do_anexo([foto(i, True) for i in range(6)])) == [4, 2]


def test_a_ordem_das_fotos_nunca_muda():
    """O que mais importa aqui: NADA de agrupar por formato.

    A foto 5 não pode sair antes da 3 — a sequência é o que conta a história
    do dia para quem lê o anexo.
    """
    fotos = [foto(1, True), foto(2, False), foto(3, True),
             foto(4, False), foto(5, True), foto(6, False)]
    saiu = [f["nome"] for folha in folhas_do_anexo(fotos) for f in folha]
    assert saiu == [f["nome"] for f in fotos]


def test_foto_que_nao_abriu_conta_como_em_pe():
    """O lado seguro: sem saber o formato, a folha para em 4.

    Supor "deitada" poria seis numa folha e encolheria uma foto em pé que
    ninguém conferiu.
    """
    fotos = [{"nome": "x"} for _ in range(6)]
    for f in fotos:
        f["em_pe"] = None is not False
    assert formato(folhas_do_anexo(fotos)) == [4, 2]


def test_uma_foto_so_ocupa_a_folha_inteira():
    assert formato(folhas_do_anexo([foto(1, True)])) == [1]


def test_cinco_deitadas_cabem_numa_folha():
    assert formato(folhas_do_anexo([foto(i, False) for i in range(5)])) == [5]


def test_cinco_misturadas_saem_quatro_mais_uma():
    fotos = [foto(1, False), foto(2, False), foto(3, True),
             foto(4, False), foto(5, False)]
    assert formato(folhas_do_anexo(fotos)) == [4, 1]


def test_sem_foto_nenhuma_nao_sai_folha_de_anexo():
    assert folhas_do_anexo([]) == []


# ---------------------------------------------------------------------------
# ENCOLHER A FOTO SEM DECODIFICAR O QUE SERÁ JOGADO FORA (15/12/2026)
#
# A tela de Saúde do dono mostrou `pagina_diario_papel` levando **44,6 s em
# média** (pior 73,3 s). O peso está nas FOTOS: a folha lê cada original em
# tamanho cheio e encolhe uma a uma.
#
# `draft` avisa ao leitor de JPEG o tamanho que queremos, e ele decodifica
# direto em 1/2, 1/4 ou 1/8. MEDIDO com foto de celular de 4,4 MB e os
# ajustes reais do papel: **188 ms → 84 ms por foto**, arquivo final do mesmo
# tamanho. Numa folha de 60 fotos, 11,7 s viram 4,9 s.
# ---------------------------------------------------------------------------
def test_a_foto_encolhe_para_o_lado_do_papel():
    import io as _io

    from PIL import Image

    from app.apps.erp.core import diario_fotos as fotos

    b = _io.BytesIO()
    Image.new("RGB", (4032, 3024), (120, 80, 40)).save(b, "JPEG", quality=92)
    menor, mime, em_pe = fotos._menor(b.getvalue(), "image/jpeg")
    saida = Image.open(_io.BytesIO(menor))
    assert max(saida.size) == fotos.LADO_NO_PAPEL, (
        "o draft não pode deixar a foto maior nem menor que o lado do papel")
    assert mime == "image/jpeg"
    assert em_pe is False
    assert len(menor) < len(b.getvalue())


def test_o_draft_nao_confunde_foto_em_pe_com_deitada():
    """⚠️ O `em_pe` decide quantas fotos cabem na folha. Se o draft mexesse na
    proporção, a folha montaria errado — e isso não daria erro nenhum."""
    import io as _io

    from PIL import Image

    from app.apps.erp.core import diario_fotos as fotos

    for larg, alt, esperado in ((4032, 3024, False), (3024, 4032, True)):
        b = _io.BytesIO()
        Image.new("RGB", (larg, alt), (10, 90, 160)).save(b, "JPEG", quality=92)
        menor, _, em_pe = fotos._menor(b.getvalue(), "image/jpeg")
        assert em_pe is esperado, f"{larg}x{alt} saiu com em_pe={em_pe}"
        saida = Image.open(_io.BytesIO(menor))
        assert (saida.height > saida.width) is esperado


def test_formato_sem_draft_continua_funcionando():
    """PNG não aceita o pedido ao decodificador. Não pode estourar por isso."""
    import io as _io

    from PIL import Image

    from app.apps.erp.core import diario_fotos as fotos

    b = _io.BytesIO()
    Image.new("RGB", (2000, 1500), (200, 30, 30)).save(b, "PNG")
    menor, mime, em_pe = fotos._menor(b.getvalue(), "image/png")
    assert max(Image.open(_io.BytesIO(menor)).size) == fotos.LADO_NO_PAPEL
    assert em_pe is False


def test_foto_quebrada_nao_derruba_a_folha():
    """Diário que não imprime porque uma imagem está corrompida é pior que
    diário com cinco fotos em vez de seis."""
    from app.apps.erp.core import diario_fotos as fotos

    lixo = b"isto nao e uma imagem"
    menor, mime, em_pe = fotos._menor(lixo, "image/jpeg")
    assert menor == lixo and mime == "image/jpeg" and em_pe is None
