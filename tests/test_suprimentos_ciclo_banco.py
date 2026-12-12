"""O ciclo da compra visto de ponta a ponta — com banco de verdade.

O dono, em 20/11/2026, frisou dois problemas que existem hoje:

  1. "o fechamento do ciclo, que se completa com a entrega do material de
     forma integral" — e a pendência tem de chegar ao coordenador;
  2. "muitas vezes chega material e a obra atrasa o lançamento das notas e
     boleto. E o financeiro fica cego da informação."

O que se prova aqui é que o sistema ENXERGA cada um desses pontos, cruzando o
que outras telas gravam: o recebimento da obra, a nota vinculada ao pedido e
o título que nasceu da nota. E, junto, o local de entrega decidido no
fechamento ("prever quando a entrega não for na obra, por exemplo na sede").

Com banco porque tudo aqui é `JOIN` e `WHERE` — o dublê devolveria todos os
pedidos para todo mundo e o teste passaria por motivo errado.
"""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import pytest
from conftest import hoje
from sqlalchemy import select

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.cadastros import empresas as svc_emp
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.suprimentos import acompanhamento as svc_acomp
from app.apps.erp.core.suprimentos import cotacao as svc_cot
from app.apps.erp.core.suprimentos import envio as svc_envio
from app.apps.erp.core.suprimentos import pedido as svc_ped
from app.apps.erp.core.suprimentos import projecao as svc_proj
from app.apps.erp.core.suprimentos import recebimento as svc_rec
from app.apps.erp.db.models.cadastros import (
    Categoria, CondicaoPagamento, CotacaoFornecedor, CotacaoItem,
    Fornecedor, Insumo, InsumoCategoria, Obra, PedidoItem, PerfilUsuario as P,
    RegimeTributario, SuprimentoItem, SuprimentoSolicitacao, TipoPessoa, Usuario,
    UsuarioObra,
)
from app.apps.erp.db.models.financeiro import (
    DocumentoFiscal, FormaPagamento, Parcela, Rateio, SituacaoNota, StatusParcela,
    StatusTitulo, TipoDocFiscal, TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco



@pytest.fixture
def chave(monkeypatch):
    from cryptography.fernet import Fernet
    monkeypatch.setenv("ERP_CHAVE_SEGREDOS", Fernet.generate_key().decode())


@pytest.fixture
def base(sessao_real, chave):
    """Duas obras da mesma empresa, um fornecedor, dois insumos e uma cotação
    com os dois itens (um de cada obra) já com preço: 10 × 100 e 20 × 50."""
    s = sessao_real
    u = Usuario(nome="Coordenador", email="coordenador@teste.bws.local",
                senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    s.add(u); s.flush()
    empresa = svc_emp.criar(s, {
        "razao_social": "BWS TESTE LTDA", "cnpj": "71000001000184",
        "nome_fantasia": "BWS", "logradouro": "Rua da Sede", "numero": "10",
        "bairro": "Centro", "municipio": "Eusébio", "uf": "CE",
        "cep": "61760-000"}, u)
    s.flush()
    obra_a = Obra(codigo="CICLO-A", nome="Creche A", status="ATIVA",
                  empresa_id=empresa.id, endereco="Rua Projetada 11",
                  bairro="Três Marias", municipio="Floresta", uf="PE",
                  cep="56408-024")
    obra_b = Obra(codigo="CICLO-B", nome="Escola B", status="ATIVA",
                  empresa_id=empresa.id, endereco="Av. Central",
                  numero_endereco="900", municipio="Barbalha", uf="CE")
    cat = InsumoCategoria(codigo="CIC-1", nome="Pedras")
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="71000005000150",
                      razao_social="GRANITOS DO TESTE LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO,
                      email="vendas@granitos.exemplo", canais_cotacao=["EMAIL"],
                      regioes_atuacao=[])
    cond = CondicaoPagamento(nome="30/60 dias (teste do ciclo)", entrada_percentual=0,
                             dias=[30, 60])
    s.add_all([obra_a, obra_b, cat, forn, cond]); s.flush()
    bancada = Insumo(codigo="CIC-BAN", descricao="Bancada de granito",
                     unidade="M2", categoria_insumo_id=cat.id)
    peitoril = Insumo(codigo="CIC-PEI", descricao="Peitoril de granito",
                      unidade="M2", categoria_insumo_id=cat.id)
    s.add_all([bancada, peitoril]); s.flush()

    sol = SuprimentoSolicitacao(numero="SS-CICLO-1", titulo="granitos",
                                solicitante_id=u.id,
                                previsao_entrega=hoje() + timedelta(days=20))
    s.add(sol); s.flush()
    item_a = SuprimentoItem(solicitacao_id=sol.id, numero=1, insumo_id=bancada.id,
                            quantidade=Decimal("10"), unidade="M2", obra_id=obra_a.id)
    item_b = SuprimentoItem(solicitacao_id=sol.id, numero=2, insumo_id=peitoril.id,
                            quantidade=Decimal("20"), unidade="M2", obra_id=obra_b.id)
    s.add_all([item_a, item_b]); s.flush()

    cot = svc_cot.criar(s, {"titulo": "Granitos", "itens": [item_a.id, item_b.id]}, u)
    s.flush()
    svc_cot.adicionar_fornecedor(s, cot.id, {"fornecedor_id": forn.id}, u)
    s.flush()
    coluna = s.scalars(select(CotacaoFornecedor).where(
        CotacaoFornecedor.cotacao_id == cot.id)).one()
    coluna.condicao_pagamento_id = cond.id
    linhas = {l.suprimento_item_id: l for l in s.scalars(select(CotacaoItem).where(
        CotacaoItem.cotacao_id == cot.id)).all()}
    svc_cot.lancar_preco(s, coluna.id, linhas[item_a.id].id, "100,00", u)
    svc_cot.lancar_preco(s, coluna.id, linhas[item_b.id].id, "50,00", u)
    s.flush()
    return {"s": s, "u": u, "empresa": empresa, "obra_a": obra_a, "obra_b": obra_b,
            "forn": forn, "cond": cond, "cot": cot, "coluna": coluna,
            "linha_a": linhas[item_a.id], "linha_b": linhas[item_b.id],
            "item_a": item_a, "item_b": item_b}


def _fechar(b, *, linhas=None, autorizar=True, previsao=None, **dados):
    s = b["s"]
    pedido = svc_ped.fechar_do_mapa(
        s, b["cot"].id, b["coluna"].id,
        [l.id for l in (linhas or [b["linha_a"], b["linha_b"]])],
        {"previsao_entrega": (previsao or hoje() + timedelta(days=10)).isoformat(),
         **dados}, b["u"])
    s.flush()
    if autorizar:
        # quem fecha não autoriza (22/11/2026): a autorização é de outra pessoa
        svc_ped.autorizar(s, pedido.id, _outro_que_autoriza(b))
        s.flush()
    return pedido


def _receber(b, pedido, quantidades, *, dias_atras=0):
    s = b["s"]
    linhas = {l.suprimento_item_id: l for l in s.scalars(select(PedidoItem).where(
        PedidoItem.pedido_id == pedido.id)).all()}
    svc_rec.registrar(s, pedido.id, {
        "data": (hoje() - timedelta(days=dias_atras)).isoformat(),
        "itens": [{"pedido_item_id": linhas[item.id].id, "quantidade": str(qtd)}
                  for item, qtd in quantidades]}, b["u"])
    s.flush()


def _nota(b, pedido, valor, *, numero="1001"):
    n = DocumentoFiscal(tipo=TipoDocFiscal.NFE, numero=numero, serie="1",
                        chave_acesso=f"{numero:0>44}",
                        emitente_doc="71000005000150", valor_total=Decimal(valor),
                        data_emissao=hoje(), situacao=SituacaoNota.AUTORIZADA,
                        origem="TESTE", pedido_compra_id=pedido.id)
    b["s"].add(n); b["s"].flush()
    return n


def _titulo(b, nota, valor, *, pago=False, sp="SP-CICLO-1"):
    s = b["s"]
    cat = s.scalars(select(Categoria)).first()
    if cat is None:
        cat = Categoria(codigo="2.1.99", descricao="Material")
        s.add(cat); s.flush()
    t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE,
               fornecedor_id=b["forn"].id, descricao="granitos",
               valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
               competencia=hoje().replace(day=1), categoria_id=cat.id,
               forma_pagamento=FormaPagamento.PIX,
               status=StatusTitulo.PAGO if pago else StatusTitulo.APROVADO,
               solicitante_id=b["u"].id, documento_fiscal_id=nota.id)
    s.add(t); s.flush()
    s.add(Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                  vencimento=hoje() + timedelta(days=30),
                  status=StatusParcela.PAGA if pago else StatusParcela.ABERTA))
    s.flush()
    return t


def _linha(b, pedido, **kw):
    d = svc_acomp.painel(b["s"], b["u"], incluir_fechados=True, **kw)
    return next(p for p in d["pedidos"] if p["id"] == pedido.id), d


# ---------------------------------------------------------------------------
# O local de entrega, decidido no fechamento
# ---------------------------------------------------------------------------
def test_sem_dizer_nada_a_entrega_e_na_obra_de_cada_item(base):
    pedido = _fechar(base)
    texto = svc_envio.montar_pedido(base["s"], pedido.id, base["empresa"])["corpo"]
    assert "ENTREGAR EM: Rua Projetada 11, Três Marias, Floresta, PE - CEP 56408-024" in texto
    assert "ENTREGAR EM: Av. Central, 900, Barbalha, CE" in texto
    assert "NÃO é no canteiro" not in texto
    # um bloco por endereço, cada um com o item da sua obra
    assert texto.index("Rua Projetada 11") < texto.index("Bancada de granito") \
        < texto.index("Av. Central") < texto.index("Peitoril de granito")


def test_a_sede_recebe_o_material_de_uma_obra_e_a_outra_continua_no_canteiro(base):
    pedido = _fechar(base, locais_entrega=[
        {"obra_id": base["obra_a"].id, "tipo": "SEDE"}])
    texto = svc_envio.montar_pedido(base["s"], pedido.id, base["empresa"])["corpo"]
    assert "ENTREGAR EM: Rua da Sede, 10, Centro, Eusébio, CE - CEP 61760-000" in texto
    assert "Sede — BWS" in texto and "NÃO é no canteiro" in texto
    assert "Material da(s) obra(s): CICLO-A" in texto
    assert "Rua Projetada 11" not in texto          # a obra A não recebe lá
    assert "ENTREGAR EM: Av. Central, 900, Barbalha, CE" in texto   # a B, sim
    detalhe = svc_ped.detalhar(base["s"], pedido.id)
    por_obra = {i["obra"]: i["entrega_em"] for i in detalhe["itens"]}
    assert por_obra["CICLO-A"]["na_obra"] is False
    assert por_obra["CICLO-B"]["na_obra"] is True


def test_as_duas_obras_na_sede_viram_um_bloco_so(base):
    pedido = _fechar(base, locais_entrega=[
        {"obra_id": base["obra_a"].id, "tipo": "SEDE"},
        {"obra_id": base["obra_b"].id, "tipo": "SEDE"}])
    rel = svc_ped.relatorio_para_o_fornecedor(base["s"], pedido.id)
    assert len(rel["locais"]) == 1
    assert len(rel["locais"][0]["itens"]) == 2
    assert rel["locais"][0]["na_obra"] is False


def test_outro_endereco_exige_o_endereco_escrito(base):
    with pytest.raises(ErroValidacao, match="endereço completo"):
        _fechar(base, locais_entrega=[
            {"obra_id": base["obra_a"].id, "tipo": "OUTRO", "endereco": "ali"}])


def test_local_de_obra_que_nao_esta_no_pedido_e_recusado(base):
    with pytest.raises(ErroValidacao, match="não está neste pedido"):
        _fechar(base, linhas=[base["linha_a"]], locais_entrega=[
            {"obra_id": base["obra_b"].id, "tipo": "SEDE"}])


def test_o_local_muda_depois_do_fechamento_mas_nao_depois_de_chegar_material(base):
    pedido = _fechar(base)
    svc_ped.redefinir_entrega(base["s"], pedido.id, [
        {"obra_id": base["obra_b"].id, "tipo": "OUTRO", "rotulo": "Depósito",
         "endereco": "Rodovia CE-040, km 12, Aquiraz - CE"}], base["u"])
    base["s"].flush()
    texto = svc_envio.montar_pedido(base["s"], pedido.id, base["empresa"])["corpo"]
    assert "Rodovia CE-040, km 12" in texto and "Local: Depósito" in texto

    _receber(base, pedido, [(base["item_a"], 10)])
    with pytest.raises(ErroValidacao, match="Já chegou material"):
        svc_ped.redefinir_entrega(base["s"], pedido.id, [], base["u"])


def test_o_pedido_leva_as_instrucoes_da_nota_e_para_quem_faturar(base):
    pedido = _fechar(base)
    texto = svc_envio.montar_pedido(base["s"], pedido.id, base["empresa"])["corpo"]
    assert "Faturar para: BWS TESTE LTDA — CNPJ 71.000.001/0001-84" in texto
    assert f"Pedido BWS {pedido.numero}" in texto
    assert "Faturar apenas os itens listados" in texto
    assert "(solicitação SS-CICLO-1)" in texto


def test_o_fechamento_mostra_o_que_esta_livre_e_o_que_ja_virou_pedido(base):
    antes = svc_ped.preparar_fechamento(base["s"], base["cot"].id)
    f = antes["fornecedores"][0]
    assert f["livres"] == 2 and all(i["menor"] for i in f["itens"])
    assert {o["rotulo"] for o in antes["obras"]} == {"CICLO-A · Creche A",
                                                     "CICLO-B · Escola B"}
    assert antes["obras"][0]["sede"]["tem"] is True

    pedido = _fechar(base, linhas=[base["linha_a"]], autorizar=False)
    depois = svc_ped.preparar_fechamento(base["s"], base["cot"].id)["fornecedores"][0]
    assert depois["livres"] == 1
    preso = next(i for i in depois["itens"] if not i["livre"])
    assert pedido.numero in preso["motivo"]


# ---------------------------------------------------------------------------
# O painel do coordenador: o próximo passo que falta
# ---------------------------------------------------------------------------
def test_o_ciclo_anda_passo_a_passo_ate_fechar(base):
    """A história inteira de uma compra de R$ 2.000 — e o que a tela diz em
    cada ponto dela."""
    pedido = _fechar(base, autorizar=False)
    linha, _ = _linha(base, pedido)
    assert linha["ciclo"] == "AGUARDANDO_AUTORIZACAO" and linha["de_quem"] == "diretoria"

    svc_ped.autorizar(base["s"], pedido.id, _outro_que_autoriza(base)); base["s"].flush()
    linha, _ = _linha(base, pedido)
    assert linha["ciclo"] == "AGUARDANDO_ENTREGA" and linha["total"] == 2000.0
    assert linha["pagamento"]["previsto"] == 2000.0
    assert linha["pagamento"]["sem_conta"] == 2000.0

    # chega a obra A inteira e metade da B → pendência na mão do coordenador
    _receber(base, pedido, [(base["item_a"], 10), (base["item_b"], 8)], dias_atras=4)
    linha, d = _linha(base, pedido)
    assert linha["ciclo"] == "ENTREGA_PARCIAL" and linha["de_quem"] == "fornecedor"
    assert linha["entrega"]["percentual"] == 70            # 1.400 de 2.000
    assert [(i["insumo"], i["saldo"]) for i in linha["pendentes"]] == [
        ("Peitoril de granito", 12.0)]
    assert d["destaques"]["itens_pendentes"] == 1
    # …e o material que chegou está sem nota: é o financeiro no escuro
    assert linha["nota"]["recebido_sem_nota"] == 1400.0
    assert linha["nota"]["dias_sem_nota"] == 4
    assert d["destaques"]["recebido_sem_nota"] == 1400.0
    assert any(a["tipo"] == "SEM_NOTA" and a["grave"] for a in linha["alertas"])

    # chega o resto: entrega integral, mas ainda falta a nota
    _receber(base, pedido, [(base["item_b"], 12)])
    linha, _ = _linha(base, pedido)
    assert linha["ciclo"] == "ENTREGUE_SEM_NOTA" and linha["de_quem"] == "obra"
    assert linha["entrega"]["completa"] and not linha["pendentes"]

    # a nota é vinculada mas ninguém lançou a conta: continua com a obra
    nota = _nota(base, pedido, "2000.00")
    linha, _ = _linha(base, pedido)
    assert linha["ciclo"] == "ENTREGUE_SEM_NOTA"
    assert linha["nota"]["recebido_sem_nota"] == 0.0
    assert any(a["tipo"] == "NOTA_SEM_TITULO" for a in linha["alertas"])

    # a conta é lançada: agora depende do financeiro
    titulo = _titulo(base, nota, "2000.00")
    linha, d = _linha(base, pedido)
    assert linha["ciclo"] == "ENTREGUE_A_PAGAR" and linha["de_quem"] == "financeiro"
    assert linha["pagamento"]["a_pagar"] == 2000.0 and linha["pagamento"]["sem_conta"] == 0.0
    assert linha["pagamento"]["titulos"] == ["SP-CICLO-1"]

    # paga: ciclo fechado, e some da lista de quem precisa agir
    titulo.status = StatusTitulo.PAGO
    for p in base["s"].scalars(select(Parcela).where(Parcela.titulo_id == titulo.id)):
        p.status = StatusParcela.PAGA
    base["s"].flush()
    linha, _ = _linha(base, pedido)
    assert linha["ciclo"] == "FECHADO" and linha["pagamento"]["pago"] == 2000.0
    abertos = svc_acomp.painel(base["s"], base["u"])
    assert pedido.id not in [p["id"] for p in abertos["pedidos"]]
    assert abertos["destaques"]["fechados"] == 1


def test_entrega_atrasada_diz_quantos_dias(base):
    pedido = _fechar(base, previsao=hoje() - timedelta(days=9))
    linha, d = _linha(base, pedido)
    assert linha["ciclo"] == "ENTREGA_ATRASADA"
    assert linha["entrega"]["dias_de_atraso"] == 9
    assert d["destaques"]["atrasados"] == 1


def test_nota_cancelada_nao_conta(base):
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10), (base["item_b"], 20)])
    nota = _nota(base, pedido, "2000.00")
    nota.situacao = SituacaoNota.CANCELADA
    base["s"].flush()
    linha, _ = _linha(base, pedido)
    assert linha["nota"]["quantidade"] == 0
    assert linha["nota"]["recebido_sem_nota"] == 2000.0


def test_quem_ve_so_uma_obra_nao_ve_o_pedido_da_outra(base):
    s = base["s"]
    so_a = _fechar(base, linhas=[base["linha_a"]])
    so_b = _fechar(base, linhas=[base["linha_b"]])
    gestor = Usuario(nome="Gestor da A", email="gestor.a@teste.bws.local",
                     senha_hash=gerar_hash("senha-de-teste-1234"),
                     perfil=P.SUPERVISOR_OBRA)
    s.add(gestor); s.flush()
    s.add(UsuarioObra(usuario_id=gestor.id, obra_id=base["obra_a"].id)); s.flush()

    vistos = [p["id"] for p in svc_acomp.painel(s, gestor)["pedidos"]]
    assert so_a.id in vistos and so_b.id not in vistos
    documentos = {l["referencia"] for l in svc_proj.projetar(s, gestor)["linhas"]}
    assert so_a.numero in documentos and so_b.numero not in documentos


# ---------------------------------------------------------------------------
# A projeção: o que ainda vai virar conta a pagar
# ---------------------------------------------------------------------------
def test_mapa_aberto_entra_como_estimativa_pela_data_em_que_a_obra_pediu(base):
    d = svc_proj.projetar(base["s"], base["u"])
    assert {l["grau"] for l in d["linhas"]} == {"EM_COTACAO"}
    assert d["totais"]["EM_COTACAO"] == 2000.0
    # 30/60 dias a partir da data pedida pela obra (hoje + 20)
    vencimentos = sorted({l["vencimento"] for l in d["linhas"]})
    assert vencimentos == [(hoje() + timedelta(days=50)).isoformat(),
                           (hoje() + timedelta(days=80)).isoformat()]


def test_pedido_fechado_sai_da_estimativa_e_vira_a_autorizar_depois_firme(base):
    s = base["s"]
    pedido = _fechar(base, linhas=[base["linha_a"]], autorizar=False)
    d = svc_proj.projetar(s, base["u"])
    assert d["totais"]["A_AUTORIZAR"] == 1000.0      # 10 × 100, obra A
    assert d["totais"]["EM_COTACAO"] == 1000.0       # sobrou o da obra B
    assert d["totais"]["FIRME"] == 0.0

    svc_ped.autorizar(s, pedido.id, _outro_que_autoriza(base)); s.flush()
    d = svc_proj.projetar(s, base["u"])
    assert d["totais"]["FIRME"] == 1000.0 and d["totais"]["A_AUTORIZAR"] == 0.0
    firmes = [l for l in d["linhas"] if l["grau"] == "FIRME"]
    assert [l["valor"] for l in firmes] == [500.0, 500.0]
    assert firmes[0]["vencimento"] == (hoje() + timedelta(days=40)).isoformat()


def test_a_projecao_reparte_por_obra_e_fecha_com_o_total(base):
    _fechar(base, frete="100.00")                     # total 2.100
    d = svc_proj.projetar(base["s"], base["u"])
    por_obra = {}
    for l in d["linhas"]:
        por_obra[l["obra"]] = round(por_obra.get(l["obra"], 0) + l["valor"], 2)
    assert por_obra == {"CICLO-A": 1050.0, "CICLO-B": 1050.0}
    assert d["totais"]["FIRME"] == 2100.0


def test_o_que_ja_virou_conta_a_pagar_sai_da_projecao(base):
    """Senão a mesma dívida apareceria aqui e em Financeiro › Pagamentos."""
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10)])
    nota = _nota(base, pedido, "1000.00")
    _titulo(base, nota, "1000.00")
    d = svc_proj.projetar(base["s"], base["u"])
    assert d["totais"]["FIRME"] == 1000.0
    # abateu a parcela mais antiga inteira; sobrou só a segunda
    assert {l["parcela"] for l in d["linhas"]} == {"2/2"}


def test_parcela_prevista_que_venceu_sem_conta_lancada_aparece_como_vencida(base):
    """O alerta do financeiro: a data combinada passou e ninguém lançou a nota."""
    pedido = _fechar(base, previsao=hoje() - timedelta(days=45))
    _receber(base, pedido, [(base["item_a"], 10), (base["item_b"], 20)], dias_atras=40)
    d = svc_proj.projetar(base["s"], base["u"])
    assert d["vencido_sem_conta"] == {"valor": 1000.0, "parcelas": 2, "pedidos": 1}
    assert d["meses"][0]["mes"] == "VENCIDO"
    vencidas = [l for l in d["linhas"] if l["vencida"]]
    assert all(l["material"] == "chegou" for l in vencidas)


def test_a_projecao_diz_o_que_ficou_de_fora(base):
    s = base["s"]
    sol = s.scalars(select(SuprimentoSolicitacao)).first()
    # insumo SEM preço anterior: o que tem preço entra estimado (21/11/2026)
    cat = s.scalars(select(Insumo)).first().categoria_insumo_id
    insumo = Insumo(codigo="CIC-NOVO", descricao="Soleira nunca comprada",
                    unidade="M2", categoria_insumo_id=cat)
    s.add(insumo); s.flush()
    s.add(SuprimentoItem(solicitacao_id=sol.id, numero=3, insumo_id=insumo.id,
                         quantidade=Decimal("5"), unidade="M2",
                         obra_id=base["obra_a"].id))
    s.flush()
    d = svc_proj.projetar(s, base["u"])
    assert d["fora_da_conta"]["solicitados_sem_cotacao"] == 1


def test_repartir_fecha_o_centavo():
    partes = svc_proj.repartir(Decimal("100.00"), {1: Decimal("1"), 2: Decimal("1"),
                                                   3: Decimal("1")})
    assert sum(partes.values()) == Decimal("100.00")


# ---------------------------------------------------------------------------
# A porta da obra: receber o que é dela, e só o que é dela
# ---------------------------------------------------------------------------
def _da_obra(base, obra, email):
    s = base["s"]
    u = Usuario(nome=f"Administrativo {obra.codigo}", email=email,
                senha_hash=gerar_hash("senha-de-teste-1234"),
                perfil=P.ADMINISTRATIVO_OBRA)
    s.add(u); s.flush()
    s.add(UsuarioObra(usuario_id=u.id, obra_id=obra.id)); s.flush()
    return u


def test_a_obra_ve_so_os_itens_dela_e_sem_preco(base):
    pedido = _fechar(base)
    da_a = _da_obra(base, base["obra_a"], "adm.a@teste.bws.local")
    d = svc_rec.a_receber(base["s"], da_a)
    assert [p["numero"] for p in d["esperando"]] == [pedido.numero]
    itens = d["esperando"][0]["itens"]
    assert [i["insumo"] for i in itens] == ["Bancada de granito"]
    assert itens[0]["saldo"] == 10.0 and "preco_unitario" not in itens[0]
    assert "Rua Projetada 11" in itens[0]["entrega_em"]


def test_quem_ve_por_autoria_nao_enxerga_a_empresa_inteira(base):
    """A armadilha de `obras_do_usuario`: ela devolve "sem filtro" para quem
    enxerga só o que lançou — e pedido de compra não tem autor para filtrar."""
    _fechar(base)
    s = base["s"]
    solto = Usuario(nome="Sem obra", email="sem.obra@teste.bws.local",
                    senha_hash=gerar_hash("senha-de-teste-1234"),
                    perfil=P.ADMINISTRATIVO_OBRA)
    s.add(solto); s.flush()
    assert svc_rec.a_receber(s, solto)["esperando"] == []
    assert svc_acomp.painel(s, solto)["pedidos"] == []
    assert svc_proj.projetar(s, solto)["linhas"] == []


def test_a_obra_nao_recebe_material_da_outra(base):
    from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
    pedido = _fechar(base)
    s = base["s"]
    da_a = _da_obra(base, base["obra_a"], "adm.a2@teste.bws.local")
    linhas = {l.suprimento_item_id: l for l in s.scalars(select(PedidoItem).where(
        PedidoItem.pedido_id == pedido.id)).all()}
    with pytest.raises(ErroNaoEncontrado):
        svc_rec.registrar(s, pedido.id, {"itens": [
            {"pedido_item_id": linhas[base["item_b"].id].id, "quantidade": "5"}]}, da_a)
    # a dela, recebe — e o pedido só da obra B ela nem encontra
    svc_rec.registrar(s, pedido.id, {"itens": [
        {"pedido_item_id": linhas[base["item_a"].id].id, "quantidade": "10"}]}, da_a)
    s.flush()
    assert svc_rec.a_receber(s, da_a)["esperando"] == []      # o dela chegou todo
    da_b = _da_obra(base, base["obra_b"], "adm.b@teste.bws.local")
    assert len(svc_rec.a_receber(s, da_b)["esperando"]) == 1  # o da B continua


def test_quem_recebeu_ve_que_ainda_deve_a_nota(base):
    pedido = _fechar(base)
    da_a = _da_obra(base, base["obra_a"], "adm.a3@teste.bws.local")
    _receber(base, pedido, [(base["item_a"], 10)], dias_atras=5)
    d = svc_rec.a_receber(base["s"], da_a)
    assert [(n["numero"], n["dias"]) for n in d["sem_nota"]] == [(pedido.numero, 5)]
    _nota(base, pedido, "1000.00")
    assert svc_rec.a_receber(base["s"], da_a)["sem_nota"] == []


# ---------------------------------------------------------------------------
# O planejamento do coordenador: a ordem é a resposta
# ---------------------------------------------------------------------------
def _item_solto(base, numero, *, precisa_em, prioridade="NORMAL", descricao=None):
    """Uma solicitação nova, de um item só, ainda sem cotação."""
    from app.apps.erp.db.models.cadastros import PrioridadeSolicitacao
    s = base["s"]
    sol = SuprimentoSolicitacao(
        numero=f"SS-PLAN-{numero}", titulo=descricao or f"plano {numero}",
        solicitante_id=base["u"].id, prioridade=PrioridadeSolicitacao(prioridade),
        previsao_entrega=(None if precisa_em is None
                          else hoje() + timedelta(days=precisa_em)))
    s.add(sol); s.flush()
    insumo = s.scalars(select(Insumo).order_by(Insumo.id)).first()
    item = SuprimentoItem(solicitacao_id=sol.id, numero=1, insumo_id=insumo.id,
                          quantidade=Decimal("3"), unidade="M2",
                          obra_id=base["obra_a"].id)
    s.add(item); s.flush()
    return item


def _do_plano(base, item, **kw):
    d = svc_acomp.planejamento(base["s"], base["u"], **kw)
    return next(i for i in d["itens"] if i["id"] == item.id), d


def test_a_regua_do_prazo_em_cada_situacao():
    h = hoje()
    f = svc_acomp.situacao_do_prazo
    assert f(h, h - timedelta(days=4), None, False)[:2] == ("ATRASADO", 4)
    # o fornecedor estourou a data DELE, mas a obra ainda não precisava
    assert f(h, h + timedelta(days=9), h - timedelta(days=2), True)[:2] == ("FORNECEDOR", 2)
    assert f(h, h + timedelta(days=5), h + timedelta(days=8), True)[:2] == ("VAI_ATRASAR", 3)
    assert f(h, h + timedelta(days=3), None, False)[0] == "EM_RISCO"
    assert f(h, h + timedelta(days=3), h + timedelta(days=2), True)[0] == "NO_PRAZO"
    assert f(h, h + timedelta(days=30), None, False)[0] == "NO_PRAZO"
    assert f(h, None, None, False)[0] == "SEM_DATA"


def test_o_item_anda_pelas_etapas_e_some_quando_chega(base):
    item = base["item_a"]
    linha, _ = _do_plano(base, item)
    assert linha["etapa"] == "EM_COTACAO" and linha["cotacao"] == base["cot"].numero

    pedido = _fechar(base, linhas=[base["linha_a"]], autorizar=False)
    linha, _ = _do_plano(base, item)
    assert linha["etapa"] == "A_AUTORIZAR" and linha["pedido"] == pedido.numero

    svc_ped.autorizar(base["s"], pedido.id, _outro_que_autoriza(base)); base["s"].flush()
    linha, _ = _do_plano(base, item)
    assert linha["etapa"] == "A_CAMINHO"
    assert linha["fornecedor"] == "GRANITOS DO TESTE LTDA"
    assert linha["previsto"] == (hoje() + timedelta(days=10)).isoformat()

    _receber(base, pedido, [(item, 4)])
    linha, _ = _do_plano(base, item)
    assert linha["etapa"] == "EM_PARTE" and linha["saldo"] == 6.0

    _receber(base, pedido, [(item, 6)])
    ids = [i["id"] for i in svc_acomp.planejamento(base["s"], base["u"])["itens"]]
    assert item.id not in ids          # chegou tudo: sai da fila do coordenador


def test_a_fila_vem_ordenada_pelo_pior_prazo_e_depois_pela_prioridade(base):
    no_prazo = _item_solto(base, 1, precisa_em=40)
    risco = _item_solto(base, 2, precisa_em=3)
    atrasado_normal = _item_solto(base, 3, precisa_em=-2)
    atrasado_alta = _item_solto(base, 4, precisa_em=-1, prioridade="ALTA")
    sem_data = _item_solto(base, 5, precisa_em=None)

    d = svc_acomp.planejamento(base["s"], base["u"])
    ordem = [i["id"] for i in d["itens"]]
    posicao = {x.id: ordem.index(x.id) for x in
               (no_prazo, risco, atrasado_normal, atrasado_alta, sem_data)}
    # dentro de "atrasado", a prioridade alta passa na frente do atraso maior
    assert posicao[atrasado_alta.id] < posicao[atrasado_normal.id] < posicao[risco.id] \
        < posicao[no_prazo.id] < posicao[sem_data.id]

    prazos = {p["chave"]: p for p in d["prazos"]}
    assert prazos["ATRASADO"]["itens"] == 2 and prazos["ATRASADO"]["alta"] == 1
    assert prazos["EM_RISCO"]["itens"] == 1 and prazos["SEM_DATA"]["itens"] == 1
    assert {e["chave"]: e["itens"] for e in d["etapas"]}["SEM_COTACAO"] == 5


def test_comprado_com_data_do_fornecedor_depois_do_que_a_obra_precisa(base):
    """A obra precisa em 20 dias; o fornecedor prometeu para 26."""
    pedido = _fechar(base, linhas=[base["linha_a"]],
                     previsao=hoje() + timedelta(days=26))
    linha, _ = _do_plano(base, base["item_a"])
    assert pedido.id == linha["pedido_id"]
    assert linha["prazo"] == "VAI_ATRASAR" and linha["prazo_dias"] == 6


def test_o_registro_completo_inclui_recusado_so_quando_pedido(base):
    pedido = _fechar(base, linhas=[base["linha_a"]], autorizar=False)
    svc_ped.recusar(base["s"], pedido.id, "preço acima do combinado", base["u"])
    base["s"].flush()
    s, u = base["s"], base["u"]
    assert pedido.id not in [p["id"] for p in svc_acomp.painel(s, u)["pedidos"]]
    todos = svc_acomp.painel(s, u, incluir_fechados=True, incluir_sem_efeito=True)
    linha = next(p for p in todos["pedidos"] if p["id"] == pedido.id)
    assert linha["ciclo"] == "SEM_EFEITO" and linha["alertas"] == []
    assert linha["motivo"] == "preço acima do combinado"


def test_a_linha_do_pedido_traz_cotacao_tipo_de_insumo_e_todos_os_itens(base):
    pedido = _fechar(base)
    linha, _ = _linha(base, pedido)
    assert linha["cotacao"] == base["cot"].numero
    assert linha["categorias"] == ["Pedras"]
    assert [i["insumo"] for i in linha["itens"]] == ["Bancada de granito",
                                                     "Peitoril de granito"]
    assert linha["itens"][0]["valor"] == 1000.0


# ---------------------------------------------------------------------------
# A conta a pagar nasce do recebimento (migração 121)
# ---------------------------------------------------------------------------
from app.apps.erp.core.suprimentos import lancamento as svc_lanc  # noqa: E402


def _titulo_solto(base, valor, sp):
    """Um título como a tela de Lançar criaria — sem nota vinculada."""
    s = base["s"]
    cat = s.scalars(select(Categoria)).first()
    if cat is None:
        cat = Categoria(codigo="2.1.98", descricao="Material")
        s.add(cat); s.flush()
    t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE,
               fornecedor_id=base["forn"].id, descricao="granitos",
               valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
               competencia=hoje().replace(day=1), categoria_id=cat.id,
               forma_pagamento=FormaPagamento.BOLETO, status=StatusTitulo.APROVADO,
               solicitante_id=base["u"].id)
    s.add(t); s.flush()
    s.add(Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                  vencimento=hoje() + timedelta(days=30), status=StatusParcela.ABERTA))
    s.flush()
    return t


def test_o_lancamento_vem_preenchido_com_o_que_chegou(base):
    """Chegou só a obra A (R$ 1.000 de R$ 2.000): o lançamento sugere 1.000,
    rateado na obra A, nas duas parcelas da previsão."""
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10)])
    p = svc_lanc.preparar(base["s"], base["u"], pedido.id)
    assert p["fornecedor_id"] == base["forn"].id
    assert p["valor"] == "1000.00" and p["entregue"] is False
    assert p["rateios"] == [{"obra_id": base["obra_a"].id, "categoria_id": None,
                             "valor": "1000.00"}]
    assert [x["valor"] for x in p["parcelas"]] == ["500.00", "500.00"]
    assert p["parcelas"][0]["vencimento"] == (hoje() + timedelta(days=40)).isoformat()
    assert pedido.numero in p["descricao"] and "Bancada de granito" in p["descricao"]
    assert any("não chegou por inteiro" in a for a in p["avisos"])


def test_sem_recebimento_o_lancamento_avisa_e_nao_sugere_valor(base):
    pedido = _fechar(base)
    p = svc_lanc.preparar(base["s"], base["u"], pedido.id)
    assert p["valor"] == "0.00" and p["rateios"] == []
    assert any("não há recebimento" in a for a in p["avisos"])


def test_o_titulo_lancado_do_recebimento_aparece_para_o_coordenador(base):
    """O ponto fraco que ele apontou: antes, só se via o pagamento se alguém
    vinculasse a nota ao pedido na tela de Notas."""
    s = base["s"]
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10), (base["item_b"], 20)])
    linha, _ = _linha(base, pedido)
    assert linha["ciclo"] == "ENTREGUE_SEM_NOTA"

    titulo = _titulo_solto(base, "2000.00", "SP-REC-1")
    svc_lanc.vincular(s, titulo, pedido.id, base["u"])
    linha, _ = _linha(base, pedido)
    assert linha["ciclo"] == "ENTREGUE_A_PAGAR"
    assert linha["pagamento"]["em_titulo"] == 2000.0
    assert linha["nota"]["recebido_sem_nota"] == 0.0     # o lançamento carrega a nota
    assert linha["pagamento"]["titulos"] == ["SP-REC-1"]
    # a previsão foi confirmada: sai da projeção, e o pedido diz qual título
    assert svc_proj.projetar(s, base["u"])["totais"]["FIRME"] == 0.0
    previsoes = svc_ped.detalhar(s, pedido.id)["previsoes"]
    assert all(p["titulo_id"] == titulo.id for p in previsoes)
    # e nada mais a lançar
    assert svc_lanc.preparar(s, base["u"], pedido.id)["valor"] == "0.00"


def test_lancamento_parcial_baixa_so_a_previsao_que_cobre(base):
    s = base["s"]
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10)])
    titulo = _titulo_solto(base, "1000.00", "SP-REC-2")
    svc_lanc.vincular(s, titulo, pedido.id, base["u"])
    previsoes = svc_ped.detalhar(s, pedido.id)["previsoes"]
    assert [bool(p["titulo_id"]) for p in previsoes] == [True, False]
    assert svc_proj.projetar(s, base["u"])["totais"]["FIRME"] == 1000.0
    # chega o resto: o que falta lançar é o resto
    _receber(base, pedido, [(base["item_b"], 20)])
    p = svc_lanc.preparar(s, base["u"], pedido.id)
    assert p["valor"] == "1000.00" and p["entregue"] is True
    assert p["rateios"][0]["obra_id"] in (base["obra_a"].id, base["obra_b"].id)


def test_titulo_de_outro_credor_nao_se_liga_ao_pedido(base):
    s = base["s"]
    pedido = _fechar(base)
    outro = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="71000009000137",
                       razao_social="OUTRO CREDOR LTDA",
                       regime_tributario=RegimeTributario.NAO_INFORMADO,
                       canais_cotacao=[], regioes_atuacao=[])
    s.add(outro); s.flush()
    titulo = _titulo_solto(base, "500.00", "SP-REC-3")
    titulo.fornecedor_id = outro.id
    s.flush()
    with pytest.raises(ErroValidacao, match="não é o fornecedor do pedido"):
        svc_lanc.vincular(s, titulo, pedido.id, base["u"])


def test_a_obra_nao_lanca_conta_de_pedido_de_outra_obra(base):
    from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
    so_b = _fechar(base, linhas=[base["linha_b"]])
    da_a = _da_obra(base, base["obra_a"], "adm.a9@teste.bws.local")
    with pytest.raises(ErroNaoEncontrado):
        svc_lanc.preparar(base["s"], da_a, so_b.id)


# ---------------------------------------------------------------------------
# Jogar a proposta no mapa: o sistema descobre de quem é — ou pergunta
# ---------------------------------------------------------------------------
from app.apps.erp.core.suprimentos import proposta as svc_prop  # noqa: E402


def _leitura_falsa(monkeypatch, lido):
    from app.apps.erp.core.documentos import armazenamento, leitor
    monkeypatch.setattr(leitor, "ler_documento", lambda *a, **k: lido)

    class _Anexo:
        id = None
    monkeypatch.setattr(armazenamento, "salvar", lambda *a, **k: _Anexo())


def test_a_proposta_e_reconhecida_pelo_cnpj_mesmo_vindo_da_filial(base):
    coluna, como = svc_prop.reconhecer_fornecedor(
        base["s"], base["cot"].id, {"emitente_documento": "71.000.005/0002-31",
                                    "emitente_nome": "qualquer coisa"})
    assert coluna == base["coluna"].id and "CNPJ" in como


def test_sem_cnpj_a_proposta_e_reconhecida_pelo_nome(base):
    coluna, como = svc_prop.reconhecer_fornecedor(
        base["s"], base["cot"].id, {"emitente_nome": "Granitos do Teste"})
    assert coluna == base["coluna"].id and "nome" in como


def test_proposta_de_quem_nao_esta_no_mapa_nao_e_chutada(base):
    coluna, como = svc_prop.reconhecer_fornecedor(
        base["s"], base["cot"].id, {"emitente_documento": "11222333000181",
                                    "emitente_nome": "Marmoraria Desconhecida"})
    assert coluna is None and "não traz" in como


def test_jogar_a_proposta_preenche_a_coluna_do_fornecedor_certo(base, monkeypatch):
    _leitura_falsa(monkeypatch, {
        "emitente_documento": "71000005000150", "emitente_nome": "GRANITOS DO TESTE",
        "itens": [{"descricao": "Bancada de granito", "valor_unitario": "95,00"},
                  {"descricao": "Pia de inox", "valor_unitario": "300,00"}]})
    l = svc_prop.ler_no_mapa(base["s"], base["cot"].id, conteudo=b"%PDF",
                             nome_arquivo="proposta.pdf", usuario=base["u"])
    assert l["coluna_id"] == base["coluna"].id
    assert l["fornecedor"] == "GRANITOS DO TESTE LTDA"
    assert [x["cotacao_item_id"] for x in l["sugestoes"]] == [base["linha_a"].id]
    assert [x["descricao"] for x in l["nao_casados"]] == ["Pia de inox"]


# ---------------------------------------------------------------------------
# O pedido em PDF
# ---------------------------------------------------------------------------
def test_o_pdf_do_pedido_tem_um_bloco_por_local_e_as_parcelas(base):
    from app.apps.erp.core.suprimentos import pedido_pdf
    pedido = _fechar(base, locais_entrega=[
        {"obra_id": base["obra_b"].id, "tipo": "SEDE"}])
    d = pedido_pdf.dados(base["s"], pedido.id, base["empresa"], base["u"])
    assert [b["na_obra"] for b in d["blocos"]] == [True, False]
    assert d["blocos"][0]["subtotal"] == Decimal("1000") and d["total"] == Decimal("2000.00")
    assert [p["valor"] for p in d["parcelas"]] == [Decimal("1000.00"), Decimal("1000.00")]
    assert d["empresa"]["cnpj"] == "71.000.001/0001-84"
    assert d["blocos"][0]["itens"][0]["solicitacao"] == "SS-CICLO-1"
    conteudo = pedido_pdf.gerar(base["s"], pedido.id, base["empresa"], base["u"])
    assert conteudo[:5] == b"%PDF-" and len(conteudo) > 1500


def test_o_email_do_pedido_leva_o_pdf_anexo(base, monkeypatch):
    from app.apps.erp.core.comum import email as correio
    saidas = []
    monkeypatch.setattr(correio, "_entregar", lambda empresa, msg, destinos: saidas.append(msg))
    svc_emp.definir_conta_de_email(base["s"], base["empresa"].id, {
        "smtp_servidor": "smtp.exemplo.com", "smtp_porta": 587,
        "smtp_usuario": "compras@bws.exemplo", "smtp_senha": "senha-de-aplicativo"},
        base["u"])
    base["s"].flush()
    pedido = _fechar(base)
    r = svc_envio.disparar_pedido(base["s"], pedido.id, {}, base["u"])
    assert r["ok"] and r["com_pdf"] is True
    anexos = [p for p in saidas[0].iter_attachments()]
    assert [a.get_filename() for a in anexos] == [f"Pedido-{pedido.numero}.pdf"]
    assert anexos[0].get_content_type() == "application/pdf"


# ---------------------------------------------------------------------------
# A cobrança da cotação por WhatsApp — só para quem o cadastro diz que é por lá
# ---------------------------------------------------------------------------
def _pronto_para_cobrar(base, monkeypatch):
    from app.apps.erp.core.comum import email as correio
    from app.apps.erp.core.suprimentos import cobranca
    monkeypatch.setattr(correio, "_entregar", lambda empresa, msg, destinos: None)
    zaps = []
    monkeypatch.setattr(cobranca, "_mandar_whatsapp",
                        lambda telefone, texto: (zaps.append((telefone, texto)) or (True, "")))
    svc_emp.definir_conta_de_email(base["s"], base["empresa"].id, {
        "smtp_servidor": "smtp.exemplo.com", "smtp_porta": 587,
        "smtp_usuario": "compras@bws.exemplo", "smtp_senha": "senha-de-aplicativo"},
        base["u"])
    base["s"].flush()
    return cobranca, zaps


def test_fornecedor_de_email_nao_recebe_whatsapp(base, monkeypatch):
    cobranca, zaps = _pronto_para_cobrar(base, monkeypatch)
    base["forn"].telefone = "(85) 99999-1234"
    r = cobranca.cobrar(base["s"], [base["coluna"].id], base["u"])
    assert len(r["enviados"]) == 1 and r["enviados"][0]["canais"] == ["e-mail"]
    assert zaps == []


def test_fornecedor_de_whatsapp_recebe_pelos_dois_canais(base, monkeypatch):
    cobranca, zaps = _pronto_para_cobrar(base, monkeypatch)
    base["forn"].canais_cotacao = ["EMAIL", "WHATSAPP"]
    base["forn"].telefone = "(85) 99999-1234"
    base["s"].flush()
    r = cobranca.cobrar(base["s"], [base["coluna"].id], base["u"])
    assert r["enviados"][0]["canais"] == ["e-mail", "WhatsApp"]
    assert [z[0] for z in zaps] == ["5585999991234"]
    assert base["cot"].numero in zaps[0][1]
    assert "também por WhatsApp" in r["recado"]
    assert base["coluna"].cobrancas == 1


def test_so_whatsapp_sem_email_tambem_e_cobrado(base, monkeypatch):
    cobranca, zaps = _pronto_para_cobrar(base, monkeypatch)
    base["forn"].canais_cotacao = ["WHATSAPP"]
    base["forn"].telefone = "85 3333-4444"
    base["forn"].email = None
    base["s"].flush()
    r = cobranca.cobrar(base["s"], [base["coluna"].id], base["u"])
    assert r["enviados"][0]["canais"] == ["WhatsApp"] and r["sem_endereco"] == []
    assert zaps[0][0] == "558533334444"


def test_o_pdf_do_mapa_sai_com_o_mapa_e_os_resumos(base):
    from app.apps.erp.core.suprimentos import mapa_pdf
    conteudo = mapa_pdf.gerar(base["s"], base["cot"].id, empresa_nome="BWS",
                              quem="Coordenador")
    assert conteudo[:5] == b"%PDF-"
    assert conteudo.count(b"/Type /Page\n") + conteudo.count(b"/Type /Page ") >= 1


# ---------------------------------------------------------------------------
# Os documentos do recebimento (nota, boleto…) e o "é deste pedido?"
# ---------------------------------------------------------------------------
def _ultimo_recebimento(base, pedido):
    from app.apps.erp.db.models.cadastros import Recebimento
    return base["s"].scalars(select(Recebimento).where(
        Recebimento.pedido_id == pedido.id).order_by(Recebimento.id.desc())).first()


def test_varios_documentos_ficam_no_recebimento_e_chegam_ao_lancamento(base):
    s, u = base["s"], base["u"]
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10)])
    rec = _ultimo_recebimento(base, pedido)
    svc_rec.anexar(s, u, rec.id, b"%PDF-1.4 nota da compra", "nf-1234.pdf", "NOTA")
    svc_rec.anexar(s, u, rec.id, b"%PDF-1.4 boleto da compra", "boleto.pdf", "BOLETO")
    s.flush()
    docs = svc_rec.documentos_do_pedido(s, pedido.id)
    assert [(d["nome"], d["categoria"]) for d in docs] == [("nf-1234.pdf", "NOTA"),
                                                           ("boleto.pdf", "BOLETO")]
    assert rec.anexo_id == docs[0]["id"]            # a nota vira o atalho do recebimento
    p = svc_lanc.preparar(s, u, pedido.id, recebimento_id=rec.id)
    assert [d["nome"] for d in p["documentos"]] == ["nf-1234.pdf", "boleto.pdf"]
    conteudo, nome, _ = svc_rec.conteudo_do_documento(s, u, docs[0]["id"])
    assert nome == "nf-1234.pdf" and conteudo.startswith(b"%PDF")


def test_documento_de_recebimento_de_outra_obra_nao_abre(base):
    from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado
    s = base["s"]
    so_b = _fechar(base, linhas=[base["linha_b"]])
    _receber(base, so_b, [(base["item_b"], 20)])
    rec = _ultimo_recebimento(base, so_b)
    doc = svc_rec.anexar(s, base["u"], rec.id, b"%PDF-1.4 nota", "nf.pdf", "NOTA")
    s.flush()
    da_a = _da_obra(base, base["obra_a"], "adm.a11@teste.bws.local")
    with pytest.raises(ErroNaoEncontrado):
        svc_rec.conteudo_do_documento(s, da_a, doc["id"])
    with pytest.raises(ErroNaoEncontrado):
        svc_rec.anexar(s, da_a, rec.id, b"%PDF-1.4 x", "x.pdf", "OUTRO")


def test_ao_lancar_nota_do_fornecedor_o_sistema_oferece_os_pedidos_dele(base):
    s, u = base["s"], base["u"]
    assert svc_lanc.pedidos_do_fornecedor_a_lancar(s, u, base["forn"].id) == []
    pedido = _fechar(base)
    achados = svc_lanc.pedidos_do_fornecedor_a_lancar(s, u, base["forn"].id)
    assert [(a["numero"], a["a_lancar"], a["chegou"]) for a in achados] == [
        (pedido.numero, "2000.00", False)]
    _receber(base, pedido, [(base["item_a"], 10), (base["item_b"], 20)])
    titulo = _titulo_solto(base, "2000.00", "SP-REC-9")
    svc_lanc.vincular(s, titulo, pedido.id, u)
    # tudo lançado: não há mais o que oferecer
    assert svc_lanc.pedidos_do_fornecedor_a_lancar(s, u, base["forn"].id) == []


# ---------------------------------------------------------------------------
# Receber e lançar num procedimento só
# ---------------------------------------------------------------------------
def _com_conta_do_plano(base):
    """Os insumos do cenário ganham conta do plano — sem ela não há onde lançar."""
    s = base["s"]
    cat = Categoria(codigo="2.1.77", descricao="Material de acabamento")
    s.add(cat); s.flush()
    for insumo in s.scalars(select(Insumo)).all():
        insumo.categoria_id = cat.id
    s.flush()
    return cat


def _pacote(base, pedido, quantidades, **financeiro):
    s = base["s"]
    linhas = {l.suprimento_item_id: l for l in s.scalars(select(PedidoItem).where(
        PedidoItem.pedido_id == pedido.id)).all()}
    return {"data": hoje().isoformat(), "nota_numero": financeiro.get("documento_numero"),
            "itens": [{"pedido_item_id": linhas[i.id].id, "quantidade": str(q)}
                      for i, q in quantidades],
            "financeiro": financeiro}


def test_receber_e_lancar_cria_o_recebimento_e_o_titulo_juntos(base):
    s, u = base["s"], base["u"]
    cat = _com_conta_do_plano(base)
    pedido = _fechar(base)
    r = svc_lanc.receber_e_lancar(s, u, pedido.id, _pacote(
        base, pedido, [(base["item_a"], 10), (base["item_b"], 20)],
        documento_numero="4455", valor="2000,00", forma_pagamento="PIX",
        data_emissao=hoje().isoformat(),
        parcelas=[{"vencimento": (hoje() + timedelta(days=30)).isoformat(),
                   "valor": "2000.00"}]))
    s.flush()
    assert r["titulo"]["numero_sp"]
    titulo = s.get(Titulo, r["titulo"]["id"])
    assert titulo.fornecedor_id == base["forn"].id and titulo.valor_bruto == Decimal("2000.00")
    assert titulo.categoria_id == cat.id
    linha, _ = _linha(base, pedido)
    assert linha["entrega"]["completa"] is True
    assert linha["pagamento"]["em_titulo"] == 2000.0
    assert linha["ciclo"] == "ENTREGUE_A_PAGAR"
    assert svc_proj.projetar(s, u)["totais"]["FIRME"] == 0.0


def test_sem_os_dados_basicos_da_nota_nada_e_gravado(base):
    """A trava dele: não se recebe sem lançar. Faltando o básico, nem o
    recebimento fica — a transação inteira é recusada."""
    _com_conta_do_plano(base)
    pedido = _fechar(base)
    with pytest.raises(ErroValidacao) as erro:
        svc_lanc.receber_e_lancar(base["s"], base["u"], pedido.id, _pacote(
            base, pedido, [(base["item_a"], 10)], forma_pagamento="BOLETO",
            valor="1000,00",
            parcelas=[{"vencimento": (hoje() + timedelta(days=30)).isoformat(),
                       "valor": "1000.00"}]))
    assert "número da nota" in str(erro.value) and "linha digitável" in str(erro.value)


def test_a_nota_nao_veio_exige_motivo_e_fica_a_vista(base):
    pedido = _fechar(base)
    with pytest.raises(ErroValidacao, match="Explique"):
        svc_lanc.receber_e_lancar(base["s"], base["u"], pedido.id, _pacote(
            base, pedido, [(base["item_a"], 10)], sem_lancamento=True, motivo="depois"))


def test_a_nota_nao_veio_com_motivo_registra_so_o_recebimento(base):
    pedido = _fechar(base)
    r = svc_lanc.receber_e_lancar(base["s"], base["u"], pedido.id, _pacote(
        base, pedido, [(base["item_a"], 10)], sem_lancamento=True,
        motivo="o motorista entregou sem a nota; fornecedor manda por e-mail"))
    base["s"].flush()
    assert r["titulo"] is None
    linha, d = _linha(base, pedido)
    assert linha["nota"]["recebido_sem_nota"] == 1000.0
    rec = _ultimo_recebimento(base, pedido)
    assert "SEM LANÇAMENTO NO RECEBIMENTO" in rec.observacoes


def test_insumo_sem_conta_do_plano_recusa_dizendo_o_que_fazer(base):
    pedido = _fechar(base)
    with pytest.raises(ErroValidacao, match="conta do plano"):
        svc_lanc.receber_e_lancar(base["s"], base["u"], pedido.id, _pacote(
            base, pedido, [(base["item_a"], 10)], documento_numero="1", valor="1000,00",
            forma_pagamento="PIX",
            parcelas=[{"vencimento": hoje().isoformat(), "valor": "1000.00"}]))


# ---------------------------------------------------------------------------
# A assinatura de quem manda o pedido
# ---------------------------------------------------------------------------
def _png_de_assinatura():
    import io
    from PIL import Image, ImageDraw
    img = Image.new("RGB", (600, 200), "white")
    ImageDraw.Draw(img).line([(40, 150), (200, 60), (330, 140), (560, 70)],
                             fill=(16, 35, 63), width=6)
    buf = io.BytesIO(); img.save(buf, format="PNG")
    return buf.getvalue()


def test_a_assinatura_desenhada_fica_na_pessoa_e_sai_no_pdf_do_pedido(base):
    import base64
    from app.apps.erp.core.comum import assinatura
    from app.apps.erp.core.suprimentos import pedido_pdf
    s, u = base["s"], base["u"]
    pedido = _fechar(base)
    sem = pedido_pdf.gerar(s, pedido.id, base["empresa"], u)
    assert assinatura.obter(s, u.id) is None
    png = _png_de_assinatura()
    assinatura.salvar(s, u, "data:image/png;base64," + base64.b64encode(png).decode())
    s.flush()
    assert assinatura.obter(s, u.id)
    com = pedido_pdf.gerar(s, pedido.id, base["empresa"], u)
    assert com[:5] == b"%PDF-" and len(com) > len(sem) + 500   # a imagem entrou
    # a assinatura é da pessoa: outra pessoa manda o mesmo pedido sem ela
    outro = _da_obra(base, base["obra_a"], "sem.assinatura@teste.bws.local")
    assert len(pedido_pdf.gerar(s, pedido.id, base["empresa"], outro)) < len(com)


def test_assinatura_vazia_ou_que_nao_e_imagem_e_recusada(base):
    from app.apps.erp.core.comum import assinatura
    with pytest.raises(ErroValidacao):
        assinatura.salvar(base["s"], base["u"], "data:image/png;base64,AAAA")
    with pytest.raises(ErroValidacao):
        assinatura.salvar(base["s"], base["u"], b"isto nao e uma imagem" * 40)


# ---------------------------------------------------------------------------
# Os relatórios de gestão
# ---------------------------------------------------------------------------
from app.apps.erp.core.suprimentos import relatorios as svc_rel  # noqa: E402


def _segundo_fornecedor_mais_caro(base):
    """Um concorrente no mapa: 120 na bancada (contra 100) e 70 no peitoril (contra 50)."""
    s = base["s"]
    caro = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="71000007000131",
                      razao_social="MARMORARIA CARA LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO,
                      canais_cotacao=["EMAIL"], regioes_atuacao=[])
    s.add(caro); s.flush()
    svc_cot.adicionar_fornecedor(s, base["cot"].id, {"fornecedor_id": caro.id}, base["u"])
    s.flush()
    coluna = s.scalars(select(CotacaoFornecedor).where(
        CotacaoFornecedor.cotacao_id == base["cot"].id,
        CotacaoFornecedor.fornecedor_id == caro.id)).one()
    svc_cot.lancar_preco(s, coluna.id, base["linha_a"].id, "120,00", base["u"])
    svc_cot.lancar_preco(s, coluna.id, base["linha_b"].id, "70,00", base["u"])
    s.flush()
    return caro


def test_economia_da_cotacao_mede_contra_a_media_e_o_maior_preco(base):
    _segundo_fornecedor_mais_caro(base)
    pedido = _fechar(base)                      # paga 10×100 + 20×50 = 2.000
    r = svc_rel.gerar(base["s"], "ECONOMIA", base["u"])
    linha = next(l for l in r["linhas"] if l[1] == pedido.numero)
    # pela média: 10×110 + 20×60 = 2.300 → economia 300; pelo maior: 2.600 → 600
    assert linha[7] == 2000.0 and linha[8] == 2300.0 and linha[9] == 300.0
    assert linha[11] == 600.0 and linha[6] == 2
    resumo = {k["rotulo"]: k["valor"] for k in r["resumo"]}
    assert resumo["Economia contra a média"] == 300.0


def test_preco_contra_a_compra_anterior_nao_se_compara_consigo(base):
    """O próprio pedido entra no histórico ao ser autorizado: sem o corte, a
    variação seria sempre zero."""
    s = base["s"]
    pedido = _fechar(base, linhas=[base["linha_a"]])
    r = svc_rel.gerar(s, "HISTORICO", base["u"])
    linha = next(l for l in r["linhas"] if l[1] == pedido.numero)
    assert linha[9] is None and linha[12] is None        # primeira compra: sem base
    from app.apps.erp.db.models.cadastros import PrecoHistorico, TipoPreco
    s.add(PrecoHistorico(insumo_id=base["item_a"].insumo_id, unidade="M2",
                         preco_unitario=Decimal("80"), fornecedor_id=base["forn"].id,
                         tipo=TipoPreco.COMPRADO, data=hoje() - timedelta(days=90)))
    s.flush()
    linha = next(l for l in svc_rel.gerar(s, "HISTORICO", base["u"])["linhas"]
                 if l[1] == pedido.numero)
    assert linha[9] == 80.0 and linha[12] == 25.0        # de 80 para 100: +25%


def test_desempenho_do_fornecedor_conta_prazo_e_entrega_em_partes(base):
    pedido = _fechar(base, previsao=hoje() - timedelta(days=5))
    _receber(base, pedido, [(base["item_a"], 10)], dias_atras=3)
    _receber(base, pedido, [(base["item_b"], 20)])       # completou hoje: 5 dias de atraso
    r = svc_rel.gerar(base["s"], "FORNECEDOR", base["u"])
    linha = next(l for l in r["linhas"] if l[0] == "GRANITOS DO TESTE LTDA")
    assert linha[1] == 1 and linha[3] == 1               # 1 pedido, entregue
    assert linha[4] == 0.0 and linha[5] == 5.0           # 0% no prazo, 5 dias de atraso
    assert linha[6] == 1                                 # veio em partes
    assert linha[8] == 1 and linha[9] == 100.0           # cotado uma vez, respondeu


def test_tempo_do_ciclo_por_tipo_de_insumo_e_por_obra(base):
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10), (base["item_b"], 20)])
    r = svc_rel.gerar(base["s"], "CICLO", base["u"])
    por_grupo = {(l[0], l[1]): l for l in r["linhas"]}
    assert por_grupo[("Tipo de insumo", "Pedras")][2] == 2          # dois itens
    assert por_grupo[("Tipo de insumo", "Pedras")][8] == 2          # os dois recebidos
    assert por_grupo[("Obra", "CICLO-A")][6] == 0.0                 # tudo no mesmo dia
    assert r["resumo"][0]["valor"] == 0.0


def test_relatorio_respeita_o_recorte_de_obra(base):
    so_b = _fechar(base, linhas=[base["linha_b"]])
    da_a = _da_obra(base, base["obra_a"], "adm.a12@teste.bws.local")
    r = svc_rel.gerar(base["s"], "ECONOMIA", da_a)
    assert so_b.numero not in [l[1] for l in r["linhas"]]


# ---------------------------------------------------------------------------
# Material comprado sem passar pelo suprimento
# ---------------------------------------------------------------------------
from app.apps.erp.core.suprimentos import fora_do_fluxo as svc_fora  # noqa: E402


def _outro_que_autoriza(base):
    if "_diretor" not in base:
        s = base["s"]
        u = Usuario(nome="Diretor", email="diretor@teste.bws.local",
                    senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.DIRETOR_FINANCEIRO)
        s.add(u); s.flush()
        base["_diretor"] = u
    return base["_diretor"]


def test_a_trava_nasce_ligada_e_so_desliga_se_alguem_desligar(base):
    """ "A trava da compra por fora é pra estar sempre ligada" (24/11/2026)."""
    s, u = base["s"], base["u"]
    assert svc_fora.estado(s)[0] == "TRAVAR"             # ninguém mexeu: trava
    titulo = _titulo_solto(base, "500.00", "SP-FORA-0")
    with pytest.raises(svc_fora.PrecisaDoMotivo):
        svc_fora.conferir(s, titulo, {}, u)
    svc_fora.ligar(s, u, ""); s.flush()                  # o administrador desligou
    assert svc_fora.estado(s) == (None, None)
    assert svc_fora.conferir(s, titulo, {}, u) is False
    assert titulo.status is StatusTitulo.APROVADO


def test_material_sem_pedido_exige_motivo_bloqueia_e_so_outro_autoriza(base):
    s, u = base["s"], base["u"]
    svc_fora.ligar(s, u, True); s.flush()
    titulo = _titulo_solto(base, "500.00", "SP-FORA-1")
    s.add(Rateio(titulo_id=titulo.id, obra_id=base["obra_a"].id, valor=Decimal("500.00")))
    s.flush()

    with pytest.raises(svc_fora.PrecisaDoMotivo):
        svc_fora.conferir(s, titulo, {}, u)
    assert svc_fora.conferir(s, titulo, {
        "motivo_sem_pedido": "o engenheiro comprou direto na loja por urgência"}, u) is True
    s.flush()
    assert titulo.status is StatusTitulo.BLOQUEADO
    pendentes = svc_fora.listar(s, u)
    assert [(x["numero_sp"], x["obras"]) for x in pendentes] == [("SP-FORA-1", ["CICLO-A"])]

    # reanalisar NÃO destrava: a crítica S1 continua de pé
    from app.apps.erp.core.titulos import service as svc_titulos
    svc_titulos.reanalisar(s, titulo.id, u); s.flush()
    assert titulo.status is StatusTitulo.BLOQUEADO

    # quem lançou não dá a ciência do próprio lançamento — menos o administrador
    # (24/11/2026: "é bom que o administrador possa fazer tudo")
    u.perfil = P.DIRETOR_FINANCEIRO
    with pytest.raises(ErroValidacao, match="não autoriza o próprio"):
        svc_fora.autorizar(s, titulo.id, u)
    u.perfil = P.ADMIN
    svc_fora.autorizar(s, titulo.id, _outro_que_autoriza(base), "ciente; conversar com a obra")
    s.flush()
    assert titulo.status is StatusTitulo.AGUARDANDO_APROVACAO
    # a ciência foi dada; a linha continua, esperando o registro do material
    assert [(x["ciente"], x["regularizado"]) for x in svc_fora.listar(s, u)] == [(True, False)]


def test_lancamento_ligado_a_pedido_nao_e_compra_por_fora(base):
    s, u = base["s"], base["u"]
    svc_fora.ligar(s, u, True); s.flush()
    pedido = _fechar(base)
    _receber(base, pedido, [(base["item_a"], 10)])
    titulo = _titulo_solto(base, "1000.00", "SP-FORA-2")
    svc_lanc.vincular(s, titulo, pedido.id, u)
    assert svc_fora.conferir(s, titulo, {}, u) is False
    assert titulo.status is StatusTitulo.APROVADO


def test_o_que_nao_e_material_nao_passa_pelo_suprimento(base):
    s, u = base["s"], base["u"]
    svc_fora.ligar(s, u, True); s.flush()
    titulo = _titulo_solto(base, "300.00", "SP-FORA-3")
    titulo.tipo = TipoTitulo.T2_SERVICO_NFSE
    assert svc_fora.conferir(s, titulo, {}, u) is False


def test_so_avisar_registra_e_nao_trava_nem_pede_motivo(base):
    """O modo que ele escolheu para começar: "por enquanto avisar, sem travar"."""
    s, u = base["s"], base["u"]
    svc_fora.ligar(s, u, "AVISAR")
    assert svc_fora.estado(s)[0] == "AVISAR"
    titulo = _titulo_solto(base, "500.00", "SP-AVISO-1")
    s.add(Rateio(titulo_id=titulo.id, obra_id=base["obra_a"].id, valor=Decimal("500.00")))
    s.flush()
    assert svc_fora.conferir(s, titulo, {}, u) is True          # sem motivo, sem recusa
    assert titulo.status is StatusTitulo.APROVADO               # nada foi bloqueado
    assert svc_fora.pendente(s, titulo.id) is None              # a análise não enxerga trava
    assert [x["numero_sp"] for x in svc_fora.listar(s, u)] == ["SP-AVISO-1"]
    svc_fora.autorizar(s, titulo.id, _outro_que_autoriza(base), "ciente")
    assert [x["ciente"] for x in svc_fora.listar(s, u)] == [True]
    assert titulo.status is StatusTitulo.APROVADO
    # e passar para TRAVAR depois é só trocar a chave
    svc_fora.ligar(s, u, "TRAVAR")
    assert svc_fora.estado(s)[0] == "TRAVAR"
    svc_fora.ligar(s, u, "")
    assert svc_fora.estado(s) == (None, None)


# ---------------------------------------------------------------------------
# 21/11/2026 (noite) — a solicitação tardia, a previsão pelo último preço,
# o CNO no pedido e o e-mail formatado
# ---------------------------------------------------------------------------
def test_a_solicitacao_tardia_cria_pedido_recebido_e_liga_ao_lancamento(base):
    """O dono: "é exigido o lançamento da solicitação, mesmo que tardia (...)
    até para a gente ter o registro do que está sendo comprado". E: "tem que ir
    para autorização também, mesmo que tardio" — o pedido só nasce com a
    ciência, no nome de quem a deu."""
    from sqlalchemy import text
    from app.apps.erp.db.models.cadastros import PedidoCompra, StatusPedidoCompra
    s, u = base["s"], base["u"]
    svc_fora.ligar(s, u, "AVISAR")
    titulo = _titulo_solto(base, "500.00", "SP-TARDIA-1")
    s.add(Rateio(titulo_id=titulo.id, obra_id=base["obra_a"].id, valor=Decimal("500.00")))
    s.flush()
    svc_fora.conferir(s, titulo, {}, u)
    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    itens = {"itens": [{"insumo_id": insumo, "quantidade": "5", "unidade": "M2",
                        "preco_unitario": "100,00"}]}
    with pytest.raises(ErroValidacao):
        svc_fora.regularizar(s, titulo.id, {"itens": []}, u)
    # 1º tempo: quem lançou informa o material. Nenhum pedido nasce ainda.
    r = svc_fora.regularizar(s, titulo.id, itens, u)
    assert r["aguardando_ciencia"] is True and r["pedido"] is None
    assert s.execute(text("SELECT count(*) FROM pedido_titulos WHERE titulo_id = :t"),
                     {"t": titulo.id}).scalar() == 0
    pendente = svc_fora.listar(s, u)
    assert [(x["ciente"], x["regularizado"]) for x in pendente] == [(False, True)]
    assert pendente[0]["material_informado"][0]["quantidade"] == "5"
    with pytest.raises(ErroValidacao):           # não registra duas vezes
        svc_fora.regularizar(s, titulo.id, itens, u)
    # 2º tempo: a ciência faz o pedido nascer, autorizado no nome de quem a deu
    outro = _outro_que_autoriza(base)
    svc_fora.autorizar(s, titulo.id, outro, "ok")
    pedido_id = s.execute(text("SELECT pedido_id FROM pedido_titulos WHERE titulo_id = :t"),
                          {"t": titulo.id}).scalar()
    pedido = s.get(PedidoCompra, pedido_id)
    assert pedido.status is StatusPedidoCompra.AUTORIZADO
    assert pedido.autorizado_por == outro.id and pedido.fornecedor_id == base["forn"].id
    assert svc_rec.situacao(s, pedido.id)["tudo_recebido"] is True
    assert svc_fora.listar(s, u) == []


def test_a_projecao_estima_o_solicitado_pelo_ultimo_preco(base):
    """O dono: "se eu já tenho preços de insumos (...) eu já consigo extrair
    algum valor, mesmo que a compra não tenha sido fechada"."""
    from app.apps.erp.db.models.cadastros import PrecoHistorico, TipoPreco
    s, u = base["s"], base["u"]
    cat = s.scalars(select(Insumo)).first().categoria_insumo_id
    material = Insumo(codigo="CIC-TARD", descricao="Rodapé de granito",
                      unidade="M2", categoria_insumo_id=cat)
    s.add(material); s.flush()
    insumo = material.id
    sol = s.get(SuprimentoSolicitacao, base["item_a"].solicitacao_id)
    novo = SuprimentoItem(solicitacao_id=sol.id, numero=9, insumo_id=insumo,
                          quantidade=Decimal("4"), unidade="M2", obra_id=base["obra_a"].id)
    s.add(novo); s.flush()
    antes = svc_proj.projetar(s, u, hoje=hoje())
    assert antes["totais"]["SOLICITADO"] == 0.0
    assert antes["fora_da_conta"]["solicitados_sem_cotacao"] == 1     # sem preço conhecido
    s.add(PrecoHistorico(insumo_id=insumo, unidade="M2", preco_unitario=Decimal("90"),
                         tipo=TipoPreco.COMPRADO, data=hoje()))
    s.flush()
    d = svc_proj.projetar(s, u, hoje=hoje())
    assert d["totais"]["SOLICITADO"] == 360.0
    assert d["fora_da_conta"]["solicitados_sem_cotacao"] == 0
    linha = next(l for l in d["linhas"] if l["grau"] == "SOLICITADO")
    assert linha["referencia"] == sol.numero and linha["obra"] == "CICLO-A"


def test_o_pedido_leva_o_cno_da_obra(base):
    """ "Tem que informar a CNO da obra (...) é fundamental." """
    import io
    from PyPDF2 import PdfReader
    from app.apps.erp.core.suprimentos import pedido_pdf
    base["obra_a"].cno = "90.012.34567/89"
    base["s"].flush()
    pedido = _fechar(base)
    conteudo = pedido_pdf.gerar(base["s"], pedido.id, base["empresa"], base["u"])
    texto = " ".join((p.extract_text() or "") for p in PdfReader(io.BytesIO(conteudo)).pages)
    assert texto.count("90.012.34567/89") >= 2       # no bloco da obra e nas instruções da nota


def test_a_cotacao_em_pdf_nao_promete_preenchimento_e_traz_a_hora(base):
    import io
    import re
    from PyPDF2 import PdfReader
    from app.apps.erp.core.suprimentos import cotacao_pdf
    conteudo = cotacao_pdf.gerar(base["s"], base["cot"].id, base["empresa"], usuario=base["u"])
    texto = " ".join((p.extract_text() or "") for p in PdfReader(io.BytesIO(conteudo)).pages)
    assert "colunas em branco" not in texto and "QUEM ESTÁ PEDINDO" not in texto
    assert "Granitos" not in texto                    # o apelido interno da cotação
    assert re.search(r"Emitida em \d{2}/\d{2}/\d{4} às \d{2}:\d{2}", texto)


def test_o_email_formatado_leva_o_texto_simples_junto(base):
    html = svc_envio.corpo_em_html(base["empresa"], "Pedido de compra",
                                   "Prezados,\n\nSegue o pedido <PC-1>.", [("Pedido", "PC-1")])
    assert "&lt;PC-1&gt;" in html and "<script" not in html
    assert (base["empresa"].nome_fantasia or base["empresa"].razao_social) in html


# ---------------------------------------------------------------------------
# 22/11/2026 — a liberação da engenharia e o "recebido" que não se marca à mão
# ---------------------------------------------------------------------------
from app.apps.erp.db.models.cadastros import StatusItemSuprimento  # noqa: E402


def _administrativo_da_obra(base):
    from app.apps.erp.db.models.cadastros import Usuario, UsuarioObra
    s = base["s"]
    adm = Usuario(nome="Administrativo da obra A", email="adm-obra-a@teste.bws.local",
                  senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMINISTRATIVO_OBRA)
    s.add(adm); s.flush()
    s.add(UsuarioObra(usuario_id=adm.id, obra_id=base["obra_a"].id)); s.flush()
    return adm


def test_pedido_do_administrativo_espera_o_ok_da_engenharia(base):
    """ "O compras tem que visualizar, mas não consegue gerar nem mapa de
    cotação, nem fazer pedido de compra." """
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    adm = _administrativo_da_obra(base)
    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    sol = svc_sol.criar(s, {"titulo": "Complemento da fundação", "itens": [
        {"insumo_id": insumo, "obra_id": base["obra_a"].id, "quantidade": "3", "unidade": "M2"}]}, adm)
    item = s.scalars(select(SuprimentoItem).where(SuprimentoItem.solicitacao_id == sol.id)).one()
    assert item.liberacao == "PENDENTE"
    # o comprador ENXERGA...
    assert any(i["id"] == item.id and i["aguarda_liberacao"] for i in svc_sol.listar_itens(s, u))
    # ...mas não cota, não compra direto e não move o item
    with pytest.raises(ErroValidacao):
        svc_cot.criar(s, {"titulo": "Tentativa", "itens": [item.id]}, u)
    with pytest.raises(ErroValidacao):
        svc_ped.fechar_direto(s, {"fornecedor_id": base["forn"].id, "itens": [
            {"suprimento_item_id": item.id, "preco_unitario": "10"}],
            "justificativa_sem_cotacao": "fornecedor único na região"}, u)
    with pytest.raises(ErroValidacao):
        svc_sol.mudar_situacao(s, item.id, "ALMOXARIFADO", u)
    # quem pediu não libera o próprio pedido: ele nem tem a ação
    from app.apps.erp.core.auth.permissoes import pode
    assert not pode(adm, "liberar_solicitacao")
    assert svc_sol.liberar(s, [item.id], u) == 1
    assert item.liberacao == "LIBERADO" and item.liberado_por == u.id
    svc_cot.criar(s, {"titulo": "Agora sim", "itens": [item.id]}, u)


def test_pedido_da_engenharia_nasce_liberado_e_a_recusa_cancela(base):
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    linha = {"insumo_id": insumo, "obra_id": base["obra_a"].id, "quantidade": "1", "unidade": "M2"}
    sol = svc_sol.criar(s, {"titulo": "Pedido da engenharia", "itens": [linha]}, u)
    item = s.scalars(select(SuprimentoItem).where(SuprimentoItem.solicitacao_id == sol.id)).one()
    assert item.liberacao == "LIBERADO"
    adm = _administrativo_da_obra(base)
    sol2 = svc_sol.criar(s, {"titulo": "Pedido do administrativo", "itens": [linha]}, adm)
    item2 = s.scalars(select(SuprimentoItem).where(SuprimentoItem.solicitacao_id == sol2.id)).one()
    with pytest.raises(ErroValidacao):
        svc_sol.recusar_liberacao(s, [item2.id], "", u)
    svc_sol.recusar_liberacao(s, [item2.id], "já tem no almoxarifado", u)
    assert item2.status is StatusItemSuprimento.CANCELADO
    assert "almoxarifado" in item2.observacoes


def test_recebido_nao_se_marca_a_mao(base):
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    item = base["item_a"]
    item.status = StatusItemSuprimento.ENTREGUE; s.flush()
    with pytest.raises(ErroValidacao):
        svc_sol.mudar_situacao(s, item.id, "RECEBIDO", u)
    assert "RECEBIDO" not in next(i for i in svc_sol.listar_itens(s, u) if i["id"] == item.id)["proximas"]


def test_a_compra_tardia_com_a_ciencia_ja_dada_nasce_na_hora(base):
    from app.apps.erp.db.models.cadastros import PedidoCompra
    s, u = base["s"], base["u"]
    svc_fora.ligar(s, u, "TRAVAR")
    titulo = _titulo_solto(base, "200.00", "SP-TARDIA-2")
    s.add(Rateio(titulo_id=titulo.id, obra_id=base["obra_a"].id, valor=Decimal("200.00"))); s.flush()
    svc_fora.conferir(s, titulo, {"motivo_sem_pedido": "urgência na concretagem de sábado"}, u)
    outro = _outro_que_autoriza(base)
    svc_fora.autorizar(s, titulo.id, outro, "ciente")
    assert [(x["ciente"], x["regularizado"]) for x in svc_fora.listar(s, u)] == [(True, False)]
    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    r = svc_fora.regularizar(s, titulo.id, {"itens": [
        {"insumo_id": insumo, "quantidade": "2", "unidade": "M2", "preco_unitario": "100"}]}, u)
    assert r["aguardando_ciencia"] is False
    assert s.get(PedidoCompra, r["pedido_id"]).autorizado_por == outro.id
    assert svc_fora.listar(s, u) == []


def test_quem_fechou_nao_autoriza_e_sem_cotacao_pede_justificativa(base):
    """ "O comprador lança o pedido (...) e alguém da alçada superior vai
    autorizar e disparar." E: "podemos colocar uma justificativa escrita da
    compra sem cotação." """
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    pedido = _fechar(base, autorizar=False)
    u.perfil = P.DIRETOR_FINANCEIRO
    with pytest.raises(ErroValidacao):
        svc_ped.autorizar(s, pedido.id, u)                    # o próprio comprador
    u.perfil = P.ADMIN
    svc_ped.autorizar(s, pedido.id, _outro_que_autoriza(base))
    assert pedido.autorizado_por != pedido.criado_por

    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    sol = svc_sol.criar(s, {"titulo": "Peça de fornecedor único", "itens": [
        {"insumo_id": insumo, "obra_id": base["obra_a"].id, "quantidade": "1", "unidade": "M2"}]}, u)
    item = s.scalars(select(SuprimentoItem).where(SuprimentoItem.solicitacao_id == sol.id)).one()
    direto = {"fornecedor_id": base["forn"].id,
              "itens": [{"suprimento_item_id": item.id, "preco_unitario": "50"}]}
    with pytest.raises(ErroValidacao):
        svc_ped.fechar_direto(s, direto, u)                   # sem dizer por quê
    p2 = svc_ped.fechar_direto(s, {**direto, "justificativa_sem_cotacao":
                                   "só este fornecedor tem a peça na região"}, u)
    assert "só este fornecedor" in svc_ped.detalhar(s, p2.id)["justificativa_sem_cotacao"]
    assert "só este fornecedor" not in (p2.observacoes or "")     # não vai ao fornecedor


def test_a_obra_so_pede_material_para_as_obras_dela(base):
    """ "Quanto às obras, vamos oferecer só as obras da pessoa." """
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s = base["s"]
    adm = _administrativo_da_obra(base)                    # ligado só à obra A
    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    assert svc_sol.obras_para_pedir(s, adm) == {base["obra_a"].id}
    assert svc_sol.obras_para_pedir(s, base["u"]) is None  # quem vê tudo pede para todas
    linha = {"insumo_id": insumo, "quantidade": "1", "unidade": "M2"}
    with pytest.raises(ErroValidacao):
        svc_sol.criar(s, {"titulo": "Para a obra do vizinho",
                          "itens": [{**linha, "obra_id": base["obra_b"].id}]}, adm)
    svc_sol.criar(s, {"titulo": "Para a minha obra",
                      "itens": [{**linha, "obra_id": base["obra_a"].id}]}, adm)


# ---------------------------------------------------------------------------
# 23/11/2026 — o pedido não espera o cadastro do insumo
# ---------------------------------------------------------------------------
def _com_conta_e_categoria(base):
    s = base["s"]
    cat_insumo = s.scalars(select(Insumo)).first().categoria_insumo_id
    conta = s.scalars(select(Categoria)).first()
    if conta is None:
        conta = Categoria(codigo="2.1.97", descricao="Material diverso")
        s.add(conta); s.flush()
    return cat_insumo, conta.id


def test_o_pedido_leva_junto_o_material_que_nao_esta_no_cadastro(base):
    """ "Ele faz o pedido já incluindo aquele cadastro de insumo (...) fica
    pendente, aguardando a confirmação do cadastro. Na hora que liberar, o
    pedido já fica pronto, e liberado para o suprimento." """
    from app.apps.erp.core.suprimentos import insumos as svc_ins
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    adm = _administrativo_da_obra(base)
    conhecido = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    novo = {"descricao": "Manta asfáltica aluminizada", "obra_id": base["obra_a"].id,
            "quantidade": "12,5", "unidade": "M2", "especificacao": "3 mm"}
    comum = {"titulo": "Impermeabilização da laje", "itens": [
        {"insumo_id": conhecido, "obra_id": base["obra_a"].id, "quantidade": "2", "unidade": "M2"}]}
    with pytest.raises(ErroValidacao):               # sem explicar o que é
        svc_sol.criar(s, {**comum, "itens_novos": [{**novo, "explicacao": "manta"}]}, adm)
    sol = svc_sol.criar(s, {**comum, "itens_novos": [{**novo, "explicacao":
        "manta que impermeabiliza a laje, colada a quente; vem em rolo de 10 m"}]}, adm)
    s.flush()
    # o pedido existe com o que já tinha cadastro; o outro espera, à vista da obra
    assert len([i for i in s.scalars(select(SuprimentoItem)).all()
                if i.solicitacao_id == sol.id]) == 1
    espera = svc_ins.esperando_cadastro(s, adm)
    assert [(e["material"], e["quantidade"], e["solicitacao"]) for e in espera] == [
        ("Manta asfáltica aluminizada", 12.5, sol.numero)]
    pendente = next(p for p in svc_ins.listar(s, u, True) if p["id"] == espera[0]["cadastro_id"])
    assert pendente["pedidos_esperando"] and "impermeabiliza" in pendente["justificativa"]
    # o administrador cadastra: o material entra no pedido sozinho
    cat_insumo, conta = _com_conta_e_categoria(base)
    insumo = svc_ins.cadastrar(s, pendente["id"], {
        "categoria_insumo_id": cat_insumo, "categoria_id": conta}, u)
    itens = sorted([i for i in s.scalars(select(SuprimentoItem)).all()
                    if i.solicitacao_id == sol.id], key=lambda i: i.numero)
    assert len(itens) == 2 and itens[1].insumo_id == insumo.id
    assert itens[1].quantidade == Decimal("12.5") and itens[1].especificacao == "3 mm"
    assert itens[1].liberacao == "PENDENTE"          # o ok da engenharia continua valendo
    assert svc_ins.esperando_cadastro(s, adm) == []


def test_pedido_so_com_material_novo_e_a_recusa_do_cadastro(base):
    from app.apps.erp.core.suprimentos import insumos as svc_ins
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    novo = {"descricao": "Perfil cartola galvanizado", "obra_id": base["obra_a"].id,
            "quantidade": "40", "unidade": "M2",
            "explicacao": "perfil metálico em forma de U invertido para fixar o forro"}
    sol = svc_sol.criar(s, {"titulo": "Forro do refeitório", "itens": [], "itens_novos": [novo]}, u)
    s.flush()
    espera = svc_ins.esperando_cadastro(s, u)
    svc_ins.recusar(s, espera[0]["cadastro_id"], "já existe como perfil F530", u)
    depois = svc_ins.esperando_cadastro(s, u)
    assert depois[0]["recusado_motivo"] == "já existe como perfil F530"
    assert not [i for i in s.scalars(select(SuprimentoItem)).all() if i.solicitacao_id == sol.id]


def test_a_conta_do_pedido_nao_chega_ao_financeiro_como_sem_pedido(base):
    """Achado na caminhada de 24/11/2026: o título lançado no recebimento de um
    pedido de compra nascia com a crítica "B1: exige pedido vinculado"."""
    from sqlalchemy import text
    s, u = base["s"], base["u"]
    _com_conta_do_plano(base)
    pedido = _fechar(base)
    saida = svc_lanc.receber_e_lancar(s, u, pedido.id, _pacote(
        base, pedido, [(base["item_a"], 10), (base["item_b"], 20)],
        documento_numero="7788", valor="2000,00", forma_pagamento="PIX",
        data_emissao=hoje().isoformat(),
        parcelas=[{"vencimento": (hoje() + timedelta(days=30)).isoformat(),
                   "valor": "2000.00"}]))
    criticas = s.execute(text("SELECT criticas FROM analises WHERE titulo_id = :t"),
                         {"t": saida["titulo"]["id"]}).scalar() or []
    assert "B1" not in [c["codigo"] for c in criticas]


# ---------------------------------------------------------------------------
# 24/11/2026 — o administrador pode tudo, o almoxarifado fecha, as pendências
# no portal e a conferência de prontidão
# ---------------------------------------------------------------------------
def test_o_administrador_fecha_e_autoriza_o_proprio_pedido(base):
    """ "É bom que o administrador possa fazer tudo (...) pode ser que tenha uma
    obra que tem alguma coisa que tem que autorizar, mas não tem ninguém
    cadastrado ainda." """
    s, u = base["s"], base["u"]
    assert u.perfil is P.ADMIN
    pedido = _fechar(base, autorizar=False)
    svc_ped.autorizar(s, pedido.id, u)
    assert pedido.autorizado_por == u.id == pedido.criado_por


def test_o_material_do_almoxarifado_fecha_quando_a_obra_confirma(base):
    """ "A obra confirma que recebeu, sem nota. É isso mesmo." """
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    adm = _administrativo_da_obra(base)
    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    sol = svc_sol.criar(s, {"titulo": "Tem no estoque", "itens": [
        {"insumo_id": insumo, "obra_id": base["obra_a"].id, "quantidade": "4", "unidade": "M2"}]}, u)
    item = s.scalars(select(SuprimentoItem).where(SuprimentoItem.solicitacao_id == sol.id)).one()
    assert svc_rec.do_almoxarifado(s, adm) == []          # ainda é só um pedido
    svc_sol.mudar_situacao(s, item.id, "ALMOXARIFADO", u); s.flush()
    svc_sol.mudar_situacao(s, item.id, "ENTREGUE", u); s.flush()
    espera = svc_rec.do_almoxarifado(s, adm)
    assert [(e["item_id"], e["ja_saiu"]) for e in espera] == [(item.id, True)]
    # material COMPRADO não fecha por aqui: é com a nota
    with pytest.raises(ErroValidacao):
        svc_rec.confirmar_do_almoxarifado(s, base["item_a"].id, adm)
    svc_rec.confirmar_do_almoxarifado(s, item.id, adm, "chegou completo")
    assert item.status is StatusItemSuprimento.RECEBIDO
    assert item.quantidade_recebida == item.quantidade
    assert svc_rec.do_almoxarifado(s, adm) == []


def test_o_portal_diz_a_cada_um_o_que_espera_por_ele(base):
    """ "Padronizar o portal como local de (...) visualizar o que tem de
    pendente, para todos." """
    from app.apps.erp.core.suprimentos import esperando
    from app.apps.erp.core.suprimentos import solicitacao as svc_sol
    s, u = base["s"], base["u"]
    adm = _administrativo_da_obra(base)
    insumo = s.get(SuprimentoItem, base["item_a"].id).insumo_id
    svc_sol.criar(s, {"titulo": "Pedido do administrativo", "itens": [
        {"insumo_id": insumo, "obra_id": base["obra_a"].id, "quantidade": "1", "unidade": "M2"}]}, adm)
    _fechar(base, autorizar=False)
    diretor = _outro_que_autoriza(base)
    do_diretor = {p["chave"]: p["quantos"] for p in esperando.comigo(s, diretor)}
    assert do_diretor["liberar"] == 1 and do_diretor["autorizar"] == 1
    # quem pediu não tem nada para liberar nem autorizar: não é com ele
    do_adm = {p["chave"] for p in esperando.comigo(s, adm)}
    assert not ({"liberar", "autorizar"} & do_adm)
    assert all(p["link"].startswith("/erp/") and p["texto"] for p in esperando.comigo(s, diretor))


def test_a_conferencia_de_prontidao_aponta_o_que_falta(base):
    from app.apps.erp.core.suprimentos import prontidao
    d = prontidao.conferir(base["s"])
    por_titulo = {i["titulo"]: i for i in d["itens"]}
    assert por_titulo["Conta de e-mail da empresa"]["situacao"] == "FALTA"
    assert d["faltam"] + d["atencao"] + d["prontos"] == len(d["itens"])
    assert all(i["por_que"] and i["onde"] for i in d["itens"])


def test_o_recebimento_grava_a_nota_e_o_financeiro_nao_pede_de_novo(base):
    """ "O recebimento precisa anexar a nota e o sistema gravar a nota. Não tem
    sentido eu fazer isso novamente no financeiro." """
    from sqlalchemy import text
    from app.apps.erp.db.models.financeiro import Titulo as _Titulo
    s, u = base["s"], base["u"]
    _com_conta_do_plano(base)
    pedido = _fechar(base)
    venc = (hoje() + timedelta(days=30)).isoformat()
    fin = dict(documento_numero="9911", forma_pagamento="PIX", data_emissao=hoje().isoformat())
    saida = svc_lanc.receber_e_lancar(s, u, pedido.id, _pacote(
        base, pedido, [(base["item_a"], 10)], valor="1000,00",
        parcelas=[{"vencimento": venc, "valor": "1000.00"}], **fin))
    titulo = s.get(_Titulo, saida["titulo"]["id"])
    nota = s.get(DocumentoFiscal, titulo.documento_fiscal_id)
    assert nota is not None and nota.numero == "9911"
    assert nota.pedido_compra_id == pedido.id and nota.origem == "RECEBIMENTO"
    assert nota.valor_total == Decimal("1000.00")
    criticas = s.execute(text("SELECT criticas FROM analises WHERE titulo_id = :t"),
                         {"t": titulo.id}).scalar() or []
    assert not ({"A10", "B1"} & {c["codigo"] for c in criticas})
    # o pedido não conta a mesma conta duas vezes (nota + título direto)
    conta = svc_acomp.financeiro_do_pedido(pedido, svc_acomp.carregar(s, [pedido]))
    assert conta["em_titulo"] == Decimal("1000.00") and conta["em_nota"] == Decimal("1000.00")
    # e a mesma nota não entra de novo
    with pytest.raises(ErroValidacao, match="já está lançada"):
        svc_lanc.receber_e_lancar(s, u, pedido.id, _pacote(
            base, pedido, [(base["item_b"], 20)], valor="1000,00",
            parcelas=[{"vencimento": venc, "valor": "1000.00"}], **fin))


def test_material_e_o_que_esta_em_3_1_com_nota_ou_sem(base):
    """ "Já tem uma divisão do que é material: tudo que está dentro de 3 ·
    Custos de obra => 3.1 Materiais aplicados" (02/12/2026). Lançar material
    sem o número da nota virava "despesa sem nota" e escapava da trava."""
    s, u = base["s"], base["u"]
    cimento = s.scalars(select(Categoria).where(Categoria.codigo == "3.1.01")).first()
    if cimento is None:
        cimento = Categoria(codigo="3.1.01", descricao="Cimento", subgrupo_codigo="3.1")
        s.add(cimento)
    energia = Categoria(codigo="9.9.77", descricao="Energia elétrica de teste", subgrupo_codigo="9.9")
    s.add(energia); s.flush()
    sem_nota = _titulo_solto(base, "300.00", "SP-MAT-SEM-NOTA")
    sem_nota.tipo = TipoTitulo.T14_EXCECAO_SEM_NOTA
    sem_nota.categoria_id = cimento.id
    luz = _titulo_solto(base, "300.00", "SP-ENERGIA")
    luz.tipo = TipoTitulo.T9_CONCESSIONARIA
    luz.categoria_id = energia.id
    s.flush()
    assert svc_fora.eh_material(s, sem_nota) is True
    assert svc_fora.eh_material(s, luz) is False
    with pytest.raises(svc_fora.PrecisaDoMotivo):          # cimento sem nota: trava
        svc_fora.conferir(s, sem_nota, {}, u)
    assert svc_fora.conferir(s, luz, {}, u) is False        # conta de energia: segue
    # a conta de material numa linha do RATEIO também conta
    misto = _titulo_solto(base, "300.00", "SP-MISTO")
    misto.tipo = TipoTitulo.T2_SERVICO_NFSE
    misto.categoria_id = energia.id
    s.add(Rateio(titulo_id=misto.id, obra_id=base["obra_a"].id, valor=Decimal("300.00"),
                 categoria_id=cimento.id)); s.flush()
    assert svc_fora.eh_material(s, misto) is True
