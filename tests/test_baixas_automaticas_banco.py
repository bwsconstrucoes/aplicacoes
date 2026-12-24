"""Comprovantes e extrato numa tela só (16/12/2026).

O dono: "colar comprovantes ou extratos — sistema analisar e fazer tudo de
forma automática", baixando direto o título do ERP. COM BANCO DE VERDADE: a
trava contra baixar duas vezes e o "já explicado" do extrato moram em
restrição e em consulta.
"""
from __future__ import annotations

import io
from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import como, hoje

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.pagamentos import baixa_automatica, comprovante
from app.apps.erp.core.pagamentos import service as svc_pag
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Fornecedor, Obra, PerfilUsuario as P,
    RegimeTributario, TipoPessoa, Usuario,
)
from app.apps.erp.db.models.financeiro import (
    Anexo, FormaPagamento, Movimentacao, Parcela, Rateio, StatusParcela, StatusTitulo,
    TipoTitulo, Titulo,
)

pytestmark = pytest.mark.banco



def _texto(valor: str, ref: str, doc: str = "11.222.333/0001-81") -> str:
    return (f"Comprovante de Transação Bancária\nPix\n"
            f"Data e Hora: {hoje():%d/%m/%Y} - 10:00:00\nValor: R$ {valor}\n"
            f"Dados de quem recebeu\nCNPJ: {doc}\nDescrição: {ref}")


def _pdf(*paginas: str) -> bytes:
    # PyMuPDF, que está no requirements.txt (o reportlab não está, e o GitHub
    # recusou em 16/12/2026 — aqui na máquina do chat ele existia por acaso).
    import fitz
    doc = fitz.open()
    for texto in paginas:
        pg = doc.new_page()
        y = 60
        for linha in texto.split("\n"):
            pg.insert_text((50, y), linha, fontsize=11)
            y += 16
    return doc.tobytes()


def _ofx(*linhas: tuple[str, str, str]) -> bytes:
    trn = "".join(f"<STMTTRN><TRNTYPE>OTHER<DTPOSTED>{hoje():%Y%m%d}<TRNAMT>{v}"
                  f"<FITID>{i}<MEMO>{m}</STMTTRN>" for i, (v, m, _) in enumerate(linhas))
    return ("OFXHEADER:100\n<OFX><BANKMSGSRSV1><STMTTRNRS><STMTRS>"
            "<BANKACCTFROM><BANKID>0237<ACCTID>0000002-0</BANKACCTFROM>"
            f"<BANKTRANLIST>{trn}</BANKTRANLIST></STMTRS></STMTTRNRS></BANKMSGSRSV1></OFX>"
            ).encode()


@pytest.fixture
def c(sessao_real):
    s = sessao_real
    eu = Usuario(nome="Marcelo Dono", email="baixa1@teste.local", ativo=True,
                 senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    emp = Empresa(razao_social="BWS Baixa Ltda", cnpj="73160455000148")
    forn = Fornecedor(tipo_pessoa=TipoPessoa.PJ, cnpj_cpf="11222333000181",
                      razao_social="CASA DO CONSTRUTOR LTDA",
                      regime_tributario=RegimeTributario.NAO_INFORMADO)
    cat = Categoria(codigo="2.1.91", descricao="Material")
    s.add_all([eu, emp, forn, cat])
    s.flush()
    brad = ContaBancaria(descricao="Bradesco BWS", banco_codigo="237", agencia="1",
                         conta="2", empresa_id=emp.id)
    sicr = ContaBancaria(descricao="Sicredi LC", banco_codigo="748", agencia="1",
                         conta="3", empresa_id=emp.id)
    s.add_all([brad, sicr])
    s.flush()
    o1 = Obra(codigo="OBRAB1", nome="Obra um", empresa_id=emp.id, conta_bancaria_id=brad.id)
    s.add(o1)
    s.flush()

    def titulo(sp, valor, ref=None):
        t = Titulo(numero_sp=sp, tipo=TipoTitulo.T1_MATERIAL_NFE, fornecedor_id=forn.id,
                   descricao="cimento", valor_bruto=Decimal(valor), valor_liquido=Decimal(valor),
                   competencia=hoje().replace(day=1), categoria_id=cat.id,
                   forma_pagamento=FormaPagamento.PIX, status=StatusTitulo.APROVADO,
                   solicitante_id=eu.id, empresa_id=emp.id, ref_pipefy=ref)
        s.add(t)
        s.flush()
        s.add(Rateio(titulo_id=t.id, obra_id=o1.id, valor=Decimal(valor)))
        p = Parcela(titulo_id=t.id, numero=1, valor=Decimal(valor),
                    vencimento=hoje() + timedelta(days=1), status=StatusParcela.ABERTA)
        s.add(p)
        s.flush()
        return t, p

    return {"s": s, "eu": eu, "brad": brad, "sicr": sicr, "o1": o1, "titulo": titulo}


def test_pdf_de_duas_paginas_baixa_as_duas_sem_ia_e_nao_repete(c):
    s = c["s"]
    t1, p1 = c["titulo"]("B101", "100", ref="1234567")
    t2, p2 = c["titulo"]("B102", "250", ref="7654321")
    pdf = _pdf(_texto("100,00", "1234567"), _texto("250,00", "7654321"))

    r = baixa_automatica.processar_arquivos(s, [("lote.pdf", pdf)], usuario=c["eu"])
    assert r["resumo"] == {"BAIXADO": 2}
    assert r["leituras"] == {"sem_ia": 2, "ia": 0}       # nenhuma ida à IA
    assert {x["baixa"]["numero_sp"] for x in r["resultados"]} == {"B101", "B102"}
    # a conta veio da obra — antes caía na primeira conta do cadastro
    assert {x["baixa"]["conta"] for x in r["resultados"]} == {"Bradesco BWS"}
    s.refresh(p1)
    assert p1.status == StatusParcela.PAGA

    de_novo = baixa_automatica.processar_arquivos(s, [("lote (1).pdf", pdf)], usuario=c["eu"])
    assert de_novo["resumo"] == {"DUPLICADO": 2}


def test_pendente_se_confirma_sem_mandar_o_arquivo_de_novo(c):
    s = c["s"]
    ta, pa = c["titulo"]("B111", "300")
    tb, pb = c["titulo"]("B112", "300")        # mesmo valor, mesmo credor: ambíguo
    pdf = _pdf(_texto("300,00", "sem numero"))
    r = baixa_automatica.processar_arquivos(s, [("um.pdf", pdf)], usuario=c["eu"])
    assert r["resumo"] == {"CONFIRMAR": 1}
    pend = comprovante.pendentes(s)
    assert len(pend) == 1 and len(pend[0]["candidatas"]) == 2
    lid = pend[0]["leitura_id"]

    baixa = comprovante.confirmar_leitura(s, leitura_id=lid, parcela_id=pb.id, usuario=c["eu"])
    assert baixa["numero_sp"] == "B112" and baixa["anexo_id"]
    anexo = s.get(Anexo, baixa["anexo_id"])
    assert (anexo.entidade_tipo, anexo.entidade_id) == ("titulo", tb.id)
    assert comprovante.pendentes(s) == []
    with pytest.raises(Exception):
        comprovante.confirmar_leitura(s, leitura_id=lid, parcela_id=pa.id, usuario=c["eu"])


def test_juros_acha_a_parcela_pelo_valor_sem_o_acrescimo(c):
    # Até 16/12/2026 isto ficava para confirmar; o dono decidiu que "a diferença
    # lança como juros", e agora baixa como qualquer comprovante decidido.
    s = c["s"]
    t, p = c["titulo"]("B121", "100", ref="5550001")
    lido = {"valor_total": "110.00", "data_emissao": hoje().isoformat(),
            "emitente_documento": "11222333000181", "referencia": "5550001",
            "acrescimos": "10.00"}
    r = comprovante.processar_comprovante(s, b"papel-com-juros", "j.pdf", lido=lido,
                                          usuario=c["eu"], guardar_pendente=True)
    assert r["situacao"] == "BAIXADO"
    assert r["baixa"]["numero_sp"] == "B121" and r["baixa"]["juros"] == 10.0
    assert "Juros" in r["mensagem"]


def test_comprovante_recusado_pelo_banco_nao_baixa(c):
    s = c["s"]
    c["titulo"]("B131", "100")
    pdf = _pdf("Operação não realizada\n" + _texto("100,00", "x"))
    r = baixa_automatica.processar_arquivos(s, [("nao.pdf", pdf)], usuario=c["eu"])
    assert r["resumo"] == {"RECUSADO": 1}


def test_extrato_descobre_a_conta_concilia_e_lanca_tarifas(c):
    s = c["s"]
    t, p = c["titulo"]("B141", "100")
    svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    ofx = _ofx(("-100.00", "PIX DES: CASA DO CONSTRUTOR LTDA", ""),
               ("-2.50", "TARIFA BANCARIA TRANSF PGTO PIX", ""),
               ("0.37", "RENDIMENTO APLIC AUTOMATICA", ""),
               ("-999.00", "PIX DES: FULANO DE TAL", ""),
               ("5000.00", "TED RECEBIDA CLIENTE", ""))
    r = baixa_automatica.processar_extrato(s, ofx, c["eu"])
    assert r["conta"]["descricao"] == "Bradesco BWS"           # pelo próprio arquivo
    assert r["novas"] == 5 and r["conciliados"] == 1
    assert sorted(x["tipo"] for x in r["tarifas"]["lancados"]) == ["RENDIMENTO", "TARIFA"]
    assert r["tarifas"]["obra"]["codigo"] == "OBRAB1"
    assert [x["valor"] for x in r["sobras"]] == [-999.0]
    assert [x["valor"] for x in r["entradas"]] == [5000.0]
    movs = s.query(Movimentacao).all()
    assert len(movs) == 2 and all(m.obra_id == c["o1"].id for m in movs)
    # 20/12/2026: os números da tabela são DO ARQUIVO e fecham a conta
    assert r["do_arquivo"] == {"linhas": 5, "conciliados": 1, "tarifas": 2, "para_olhar": 2}
    assert r["de_outros_meses"] == 0

    de_novo = baixa_automatica.processar_extrato(s, ofx, c["eu"])
    assert de_novo["novas"] == 0 and de_novo["tarifas"]["lancados"] == []
    assert s.query(Movimentacao).count() == 2
    assert de_novo["do_arquivo"]["linhas"] == 5 and de_novo["de_outros_meses"] == 0

    # A SP do FULANO só é baixada depois: o extrato SEGUINTE concilia a linha
    # antiga, e isso aparece à parte — não infla os números do arquivo novo.
    t2, p2 = c["titulo"]("B142", "999")
    svc_pag.registrar_pagamento(s, parcela_id=p2.id, conta_bancaria_id=c["brad"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    outro = baixa_automatica.processar_extrato(
        s, _ofx(("-7.00", "TARIFA BANCARIA TRANSF PGTO PIX", "")).replace(
            b"<FITID>0<", b"<FITID>99<"), c["eu"])
    assert outro["do_arquivo"] == {"linhas": 1, "conciliados": 0, "tarifas": 1, "para_olhar": 0}
    assert outro["de_outros_meses"] == 1


def test_conta_com_varias_obras_pede_o_centro_de_custo(c):
    s = c["s"]
    s.add(Obra(codigo="OBRAB2", nome="Obra dois", empresa_id=c["o1"].empresa_id,
               conta_bancaria_id=c["brad"].id))
    s.flush()
    r = baixa_automatica.processar_extrato(
        s, _ofx(("-3.00", "TARIFA BANCARIA CESTA", "")), c["eu"])
    assert r["tarifas"]["lancados"] == [] and len(r["tarifas"]["sem_centro"]) == 1
    ids = [x["extrato_id"] for x in r["tarifas"]["sem_centro"]]
    feito = baixa_automatica.lancar_automaticos(s, c["brad"].id, c["eu"], obra_id=c["o1"].id,
                                                extrato_ids=ids)
    assert len(feito["lancados"]) == 1 and feito["sem_centro"] == []


def test_extrato_de_conta_desconhecida_pergunta(c):
    s = c["s"]
    ofx = _ofx(("-1.00", "TARIFA", "")).replace(b"0000002-0", b"99999-9")
    r = baixa_automatica.processar_extrato(s, ofx, c["eu"])
    assert r["precisa_conta"] and {x["descricao"] for x in r["contas"]} >= {"Bradesco BWS"}


def test_rotas(c, app_real):
    s = c["s"]
    t, p = c["titulo"]("B151", "100", ref="8880001")
    cli = como(app_real, c["eu"].id)
    # a tela antiga virou parte da Conciliação (20/12/2026); o endereço leva para lá
    assert cli.get("/erp/baixas").headers["Location"].endswith("/erp/conciliacao")
    assert "comprovantes" in cli.get("/erp/conciliacao").get_data(as_text=True)
    assert cli.get("/erp/api/baixas/comprovantes").get_json()["pendentes"] == []
    r = cli.post("/erp/api/baixas/comprovantes", data={
        "arquivos": (io.BytesIO(_pdf(_texto("100,00", "8880001"))), "c.pdf")},
        content_type="multipart/form-data").get_json()
    assert r["ok"] and r["resumo"] == {"BAIXADO": 1}
    r = cli.post("/erp/api/baixas/extrato", data={"texto": _ofx(
        ("-4.00", "TARIFA BANCARIA CESTA", "")).decode()}).get_json()
    assert r["ok"] and len(r["tarifas"]["lancados"]) == 1 and r["obras"]
    assert cli.post("/erp/api/baixas/tarifas", json={}).status_code == 400
    assert cli.post("/erp/api/baixas/comprovantes/confirmar", json={}).status_code == 400


def test_pago_com_atraso_baixa_a_parcela_e_lanca_juros_que_conciliam(c):
    """Decisão do dono em 16/12/2026: "a diferença lança como juros"."""
    from app.apps.erp.core.pagamentos import conciliacao
    s = c["s"]
    t, p = c["titulo"]("B301", "1000", ref="3013013")
    lido = {"valor_total": "1025.50", "acrescimos": "25.50", "data_emissao": hoje().isoformat(),
            "emitente_nome": "CASA DO CONSTRUTOR LTDA", "emitente_documento": "11222333000181",
            "referencia": "3013013", "origem_leitura": "teste"}
    r = comprovante.processar_comprovante(s, b"comprovante-com-juros", "juros.pdf",
                                          usuario=c["eu"], lido=lido)
    assert r["situacao"] == "BAIXADO", r["mensagem"]
    assert r["baixa"]["valor"] == 1000.0 and r["baixa"]["juros"] == 25.5
    mov = s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").one()
    assert mov.valor == Decimal("25.50") and mov.obra_id == c["o1"].id
    assert mov.conta_origem_id == c["brad"].id and mov.sentido == "SAIDA"
    assert mov.comprovante_anexo_id == r["baixa"]["anexo_id"]

    # no banco sai UMA linha com o total: ela casa com baixa + juros
    imp = svc_pag.importar_ofx(s, _ofx(("-1025.50", "PIX CASA DO CONSTRUTOR", "")), c["brad"].id)
    assert imp["novas"] == 1
    conc = conciliacao.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert conc["conciliados"] == 1
    s.refresh(mov)
    assert mov.extrato_saida_id is not None


def test_confirmar_na_tela_lanca_a_diferenca_como_juros_e_recusa_diferenca_absurda(c):
    s = c["s"]
    ta, pa = c["titulo"]("B311", "500")
    tb, pb = c["titulo"]("B312", "500")        # dois iguais: fica para confirmar
    lido = {"valor_total": "512.00", "acrescimos": "12.00", "data_emissao": hoje().isoformat(),
            "emitente_nome": "CASA DO CONSTRUTOR LTDA", "emitente_documento": "11222333000181",
            "origem_leitura": "teste"}
    r = comprovante.processar_comprovante(s, b"dois-iguais", "d.pdf", usuario=c["eu"],
                                          lido=lido, guardar_pendente=True)
    assert r["situacao"] == "CONFIRMAR"
    pequeno, _ = c["titulo"]("B313", "100")
    p_pequeno = s.query(Parcela).filter_by(titulo_id=pequeno.id).one()
    with pytest.raises(Exception):             # 512 contra 100 não é juros
        comprovante.confirmar_leitura(s, leitura_id=r["leitura_id"], parcela_id=p_pequeno.id,
                                      usuario=c["eu"])
    b = comprovante.confirmar_leitura(s, leitura_id=r["leitura_id"], parcela_id=pb.id,
                                      usuario=c["eu"])
    assert b["valor"] == 500.0 and b["juros"] == 12.0 and "Juros" in b["aviso_juros"]
    assert s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").one().valor == Decimal("12.00")


def test_conciliacao_a_mao_ensina_o_nome_do_banco(c):
    """21/12/2026 (o banco lançou 3 dias depois da baixa: nome estranho e data
    longe somam dúvida). Conciliado à mão 'OUTRO NOME DO BANCO' com a SP da CASA DO
    CONSTRUTOR, a próxima linha com esse nome concilia sozinha."""
    from app.apps.erp.core.pagamentos import conciliacao as C
    from app.apps.erp.db.models.financeiro import Extrato
    s = c["s"]
    _t, p = c["titulo"]("A900", "321.00")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                     data_pagamento=hoje(), usuario=c["eu"])
    e1 = Extrato(conta_bancaria_id=c["brad"].id, data_lancamento=hoje() + timedelta(days=3), valor=Decimal("-321.00"),
                 historico="PIX_DEB LOJAO DO BAIRRO", nome_contraparte="DEB LOJAO DO BAIRRO",
                 hash_linha="apr-1")
    s.add(e1)
    s.flush()
    r = C.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r["conciliados"] == 0, "nome desconhecido: vai para a pessoa"
    C.conciliar_manual(s, pg.id, e1.id, c["eu"])
    assert C.apelidos_aprendidos(s, [_t.fornecedor_id]) == {_t.fornecedor_id: {"LOJAO DO BAIRRO"}}

    _t2, p2 = c["titulo"]("A901", "654.00")
    svc_pag.registrar_pagamento(s, parcela_id=p2.id, conta_bancaria_id=c["brad"].id,
                                data_pagamento=hoje(), usuario=c["eu"])
    s.add(Extrato(conta_bancaria_id=c["brad"].id, data_lancamento=hoje() + timedelta(days=3), valor=Decimal("-654.00"),
                  historico="PIX_DEB LOJAO DO BAIRRO", nome_contraparte="DEB 123 LOJAO DO BAIRRO",
                  hash_linha="apr-2"))
    s.flush()
    r2 = C.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r2["conciliados"] == 1 and not r2["ambiguos"]


def test_linha_maior_que_a_baixa_concilia_com_juros_e_por_que_explica(c):
    """21/12/2026 (dono): 'não conciliou por conta de diferença nos juros'. O
    banco tirou a parcela + juros; a baixa ficou com o valor do título."""
    from app.apps.erp.core.pagamentos import conciliacao as C
    from app.apps.erp.core.pagamentos.conciliacao_comparativo import por_que_sem_par
    from app.apps.erp.db.models.financeiro import Extrato
    s = c["s"]
    _t, p = c["titulo"]("J100", "1000.00")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                     data_pagamento=hoje(), usuario=c["eu"])
    ex = Extrato(conta_bancaria_id=c["brad"].id, data_lancamento=hoje() + timedelta(days=1),
                 valor=Decimal("-1023.40"), historico="PIX_DEB 11222333000181 CASA DO CONSTRUTOR",
                 nome_contraparte="DEB 11222333000181 CASA DO CONSTRUTOR", hash_linha="jur-1")
    s.add(ex)
    s.flush()

    pq = por_que_sem_par(s, pg.id)
    assert any("juros" in a for a in pq["achados"]), pq["achados"]
    assert pq["linhas"][0]["extrato_id"] == ex.id and pq["linhas"][0]["motivo"] == "VALOR_PERTO"

    # sem comprovante lido, a diferença não se presume juros (21/12/2026: sem
    # régua de porcentagem — "os comprovantes têm a informação de juros")
    r = C.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r["com_juros"] == 0
    from sqlalchemy import text
    s.execute(text("""INSERT INTO comprovantes_lidos (hash_conteudo, situacao, pagamento_id, valor,
                      data_pagamento) VALUES ('h-jur-1', 'BAIXADO', :p, 1023.40, :d)"""),
              {"p": pg.id, "d": hoje()})
    r = C.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r["com_juros"] == 1
    mov = s.query(Movimentacao).filter_by(tipo="JUROS_ATRASO").one()
    assert mov.valor == Decimal("23.40") and mov.extrato_saida_id == ex.id
    assert mov.obra_id == c["o1"].id
    assert C.falta_na_linha(s, ex) == 0, "a linha fecha: baixa + juros"


def test_juros_sem_comprovante_fica_para_a_pessoa_e_a_tela_lanca(c):
    from app.apps.erp.core.pagamentos import conciliacao as C
    from app.apps.erp.db.models.financeiro import Extrato
    s = c["s"]
    _t, p = c["titulo"]("J200", "1000.00")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                     data_pagamento=hoje(), usuario=c["eu"])
    ex = Extrato(conta_bancaria_id=c["brad"].id, data_lancamento=hoje(), valor=Decimal("-1150.00"),
                 historico="PIX_DEB CASA DO CONSTRUTOR", nome_contraparte="CASA DO CONSTRUTOR",
                 hash_linha="jur-2")
    s.add(ex)
    s.flush()
    r = C.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r["com_juros"] == 0, "sem comprovante dizendo o total, não se presume juros"
    rel = C.conciliar_manual_com_juros(s, pg.id, ex.id, c["eu"])
    assert rel["juros"] == 150.0 and C.falta_na_linha(s, ex) == 0
    with pytest.raises(Exception):
        C.conciliar_manual_com_juros(s, pg.id, ex.id, c["eu"])


def test_comprovante_lido_vale_mais_que_porcentagem_juros_de_30_por_cento_conciliam(c):
    """21/12/2026 — o dono: 'os comprovantes têm a informação de juros e
    acréscimos, portanto não precisa dessa régua de 10%'."""
    from sqlalchemy import text
    from app.apps.erp.core.pagamentos import conciliacao as C
    from app.apps.erp.db.models.financeiro import Extrato
    s = c["s"]
    _t, p = c["titulo"]("J300", "1000.00")
    pg = svc_pag.registrar_pagamento(s, parcela_id=p.id, conta_bancaria_id=c["brad"].id,
                                     data_pagamento=hoje(), usuario=c["eu"])
    s.execute(text("""INSERT INTO comprovantes_lidos (hash_conteudo, situacao, pagamento_id, valor,
                      data_pagamento) VALUES ('h-jur-3', 'BAIXADO', :p, 1300.00, :d)"""),
              {"p": pg.id, "d": hoje()})
    ex = Extrato(conta_bancaria_id=c["brad"].id, data_lancamento=hoje(), valor=Decimal("-1300.00"),
                 historico="PIX_DEB 11222333000181 CASA DO CONSTRUTOR",
                 nome_contraparte="CASA DO CONSTRUTOR", hash_linha="jur-3")
    s.add(ex)
    s.flush()
    r = C.conciliar_automatico(s, conta_bancaria_id=c["brad"].id, usuario=c["eu"])
    assert r["com_juros"] == 1 and C.falta_na_linha(s, ex) == 0
