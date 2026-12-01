# -*- coding: utf-8 -*-
"""O MATERIAL RECEBIDO SAI NA FOLHA IMPRESSA — nos três modelos (30/11/2026).

⚑ POR QUE ESTE ARQUIVO EXISTE, e a razão é um erro meu, não do código.

Ao consertar o `material_recebido` (que pedia `insumos.nome` numa tabela cuja
coluna é `descricao`), eu afirmei ao dono que o bloco vazio também saía "no
papel que vai para a fiscalização". Ele perguntou se precisaria fazer algo com
os diários; fui conferir, procurei "material" **só no `erp_diario_papel.html`**
— a moldura — e não achei. Corrigi a afirmação para "não sai na folha, só na
tela", e **essa correção estava errada**: os três modelos vivem em arquivos
incluídos (`_bws`, `_orgao`, `_completo`), e os três têm o quadro.

Duas lições, e é por elas que este teste é de ponta a ponta:

1. **Ler o modelo não prova o que sai na folha.** Montar o dado e imprimir,
   prova. Foi o que faltou nas duas vezes.
2. **A consequência era o que o dono precisava saber, e eu quase a escondi:**
   reimprimir um diário de um dia passado passa a mostrar um quadro que a via
   já assinada pela fiscalização não tem.

O teste monta a corrente inteira de Suprimentos — insumo, fornecedor,
solicitação, item, pedido autorizado, recebimento com nota — e exige que o
item apareça nas três folhas.
"""
from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.banco

ITEM = "CIMENTO CP II SACO 50KG"
DIA = date(2026, 11, 20)


@pytest.fixture
def recebimento(sessao_real):
    """Uma entrega lançada em Suprimentos, chegada na obra no dia."""
    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome) "
        "VALUES ('MAT-FOLHA', 'Obra do material') RETURNING id")).scalar()
    uid = s.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, "
        "                      ve_todas_as_obras, perfil_id) "
        "VALUES ('Dono', 'mat.folha@teste.bws.local', 'x', 'ADMIN', true, true, "
        "        (SELECT id FROM perfis WHERE nome = 'Cargo ADMIN')) "
        "RETURNING id")).scalar()
    insumo = s.execute(text(
        "INSERT INTO insumos (codigo, descricao, unidade) "
        "VALUES ('CIM-50', :d, 'SC') RETURNING id"), {"d": ITEM}).scalar()
    forn = s.execute(text(
        "INSERT INTO fornecedores (razao_social, cnpj_cpf, ativo, tipo_pessoa) "
        "VALUES ('MATERIAIS BWS LTDA', '11222333000199', true, 'PJ') "
        "RETURNING id")).scalar()
    sol = s.execute(text(
        "INSERT INTO suprimento_solicitacoes (numero, titulo, prioridade, "
        "                                     solicitante_id) "
        "VALUES ('SOL-MAT', 'Cimento da laje', 'NORMAL', :u) RETURNING id"),
        {"u": uid}).scalar()
    item = s.execute(text(
        "INSERT INTO suprimento_itens (solicitacao_id, numero, insumo_id, "
        "        quantidade, quantidade_recebida, unidade, obra_id, status) "
        "VALUES (:s, 1, :i, 50, 50, 'SC', :o, 'RECEBIDO') RETURNING id"),
        {"s": sol, "i": insumo, "o": obra}).scalar()
    # ⚠️ `autorizado_por` é exigido pelo CHECK `ck_pedido_autorizado` quando o
    # status é AUTORIZADO — pedido autorizado sem quem autorizou não existe.
    pedido = s.execute(text(
        "INSERT INTO pedidos_compra (numero, fornecedor_id, frete, desconto, "
        "        antecipado, status, criado_por, autorizado_por) "
        "VALUES ('PC-MAT', :f, 0, 0, false, 'AUTORIZADO', :u, :u) RETURNING id"),
        {"f": forn, "u": uid}).scalar()
    pedido_item = s.execute(text(
        "INSERT INTO pedido_itens (pedido_id, suprimento_item_id, numero, "
        "        quantidade, preco_unitario) "
        "VALUES (:p, :s, 1, 50, 42.90) RETURNING id"),
        {"p": pedido, "s": item}).scalar()
    rec = s.execute(text(
        "INSERT INTO recebimentos (pedido_id, obra_id, data, nota_numero, "
        "        recebido_por) "
        "VALUES (:p, :o, :d, '98765', :u) RETURNING id"),
        {"p": pedido, "o": obra, "d": DIA, "u": uid}).scalar()
    s.execute(text(
        "INSERT INTO recebimento_itens (recebimento_id, pedido_item_id, quantidade) "
        "VALUES (:r, :i, 50)"), {"r": rec, "i": pedido_item})
    s.flush()
    return {"obra": obra, "usuario": uid}


def test_o_dado_chega_com_a_descricao_do_insumo(recebimento, sessao_real):
    """A palavra consertada, vista pelo resultado e não pelo código."""
    from app.apps.erp.core import diario as svc

    linhas = svc.material_recebido(sessao_real, recebimento["obra"], DIA)
    assert linhas, (
        "o material recebido voltou vazio — se a consulta quebrou de novo, o "
        "erro está sendo engolido por `_consulta_opcional` e ninguém avisa")
    assert linhas[0]["item"] == ITEM
    assert linhas[0]["nota"] == "98765"
    assert linhas[0]["fornecedor"] == "MATERIAIS BWS LTDA"


@pytest.mark.parametrize("modelo", ["bws", "orgao", "completo"])
def test_o_material_sai_na_folha_impressa_nos_tres_modelos(
        recebimento, app_real, modelo):
    """Imprime de verdade. Ler o modelo não prova o que sai na folha."""
    from conftest import como

    r = como(app_real, recebimento["usuario"]).get(
        f"/erp/obras/diario/papel/{recebimento['obra']}"
        f"?de={DIA}&ate={DIA}&todos=1&modelo={modelo}")
    assert r.status_code == 200
    folha = r.get_data(as_text=True)
    assert ("Material recebido" in folha or "Materiais recebidos" in folha), (
        f"o modelo {modelo} perdeu o quadro do material")
    assert ITEM in folha, (
        f"o modelo {modelo} tem o quadro mas não imprime o item — foi assim "
        f"que o bloco ficou vazio por meses sem ninguém notar")
