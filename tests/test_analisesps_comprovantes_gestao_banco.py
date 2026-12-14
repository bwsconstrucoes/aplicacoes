# -*- coding: utf-8 -*-
"""A gestão dos comprovantes (18/11/2026), com banco de verdade: a lista com
filtros, o link de cada comprovante e a cópia no Drive do que não baixou.

O dono: *"eu queria poder, no sidebar, fazer filtragem (…) aparece uma série de
coisas que deu erro. Aí eu quero entender o que é que deu erro (…) os
comprovantes que não foram baixados (…) deveriam ficar salvos no Google Drive."*"""
import os

import pytest

from tests.test_analisesps_telas import app  # noqa: F401 — a fixture

from tests.test_analisesps_comprovantes import pdf_com

pytestmark = pytest.mark.banco


@pytest.fixture
def lotes(banco_analisesps, tmp_path, monkeypatch):
    from app.apps.analisesps import comprovantes as cp
    from app.apps.analisesps.db import conexao
    monkeypatch.setattr(cp, "PASTA", str(tmp_path))
    with conexao() as conn:
        conn.execute("INSERT INTO analisesps.sps (id, credor, comprovante) VALUES "
                     "('1400000001', 'FULANO', 'https://www.dropbox.com/s/abc/comp.pdf?dl=0')")
        conn.commit()
    um = cp.guardar(pdf_com(3), "Bradesco_18112026.pdf", "marcelo", "MARCELO")
    dois = cp.guardar(pdf_com(1), "Sicredi.pdf", "ana", "ANA")
    with conexao() as conn:
        # Os envios já processados: o "aguardando" do envio dá lugar ao resultado.
        conn.execute("DELETE FROM analisesps.comprovantes_item WHERE situacao = 'AGUARDANDO'")
        cp._gravar_itens(conn, um, [
            {"pagina": 1, "situacao": cp.BAIXADO, "sp_id": "1400000001", "valor": "100,00",
             "recebedor": "FULANO", "motivo": "Baixa confirmada", "conversa_omie": ""},
            {"pagina": 2, "situacao": cp.NAO_LOCALIZADO, "sp_id": "", "valor": "250,00",
             "recebedor": "CICLANO DA SILVA", "motivo": "Não encontrei a SP",
             "conversa_omie": ""},
            {"pagina": 3, "situacao": cp.ERRO, "sp_id": "1400000009", "valor": "80,00",
             "recebedor": "BELTRANO", "motivo": "O Omie respondeu: título não encontrado",
             "conversa_omie": "consultar: FALHOU"}])
        cp._gravar_itens(conn, dois, [
            {"pagina": 1, "situacao": cp.DUPLICADO, "sp_id": "1400000001", "valor": "100,00",
             "recebedor": "FULANO", "motivo": "já baixado", "conversa_omie": ""}])
        conn.commit()
    return um, dois


def _filtro(**kw):
    from werkzeug.datastructures import MultiDict
    from app.apps.analisesps import comprovantes as cp
    return cp.filtros_da_tela(MultiDict({"f": "1", **kw}))


def test_a_lista_traz_cada_pagina_com_o_link_do_comprovante(lotes):
    from app.apps.analisesps import comprovantes as cp
    lista = cp.listar(_filtro())
    assert lista["total"] == 4 and len(lista["itens"]) == 4
    por = {(i["lote_id"], i["pagina"]): i for i in lista["itens"]}
    um, dois = lotes
    assert por[(um, 1)]["link_arquivado"].startswith("https://www.dropbox.com/")
    assert por[(dois, 1)]["link_arquivado"], "o duplicado também mostra o comprovante da SP"
    assert por[(um, 2)]["link_arquivado"] == "" and por[(um, 2)]["no_servidor"]
    assert dict((s, q) for s, _, q in lista["contagem"])[cp.NAO_LOCALIZADO] == 1
    assert lista["quem"] == ["ANA", "MARCELO"]


@pytest.mark.parametrize("filtro,esperado", [
    ({"situacao": ["ERRO", "NAO_LOCALIZADO"]}, {2, 3}),
    ({"busca": "ciclano"}, {2}),
    ({"busca": "1400000009"}, {3}),
    ({"quem": "ANA"}, {"dois"}),
])
def test_os_filtros(lotes, filtro, esperado):
    from werkzeug.datastructures import MultiDict
    from app.apps.analisesps import comprovantes as cp
    um, dois = lotes
    args = MultiDict({"f": "1"})
    for k, v in filtro.items():
        for x in (v if isinstance(v, list) else [v]):
            args.add(k, x)
    itens = cp.listar(cp.filtros_da_tela(args))["itens"]
    achados = {("dois" if i["lote_id"] == dois else i["pagina"]) for i in itens}
    assert achados == esperado
    # A contagem por situação ignora o filtro de situação (é o atalho da tela).
    if "situacao" in filtro:
        assert cp.listar(cp.filtros_da_tela(args))["total"] == 4


def test_o_que_nao_baixou_vai_para_o_Drive_uma_vez_so(lotes, monkeypatch):
    from app.apps.analisesps import beevale, comprovantes as cp, drive
    um, _ = lotes
    subidos = []
    monkeypatch.setattr(beevale, "pasta_do_drive", lambda: ("PASTA", "tela"))
    monkeypatch.setattr(drive, "pasta_filha", lambda pasta, nome: f"{pasta}/{nome}")
    monkeypatch.setattr(drive, "subir_arquivo", lambda conteudo, nome, pasta, **k: (
        subidos.append((nome, pasta, conteudo[:5])) or
        {"id": f"d{len(subidos)}", "link": f"https://drive/{len(subidos)}"}))
    saida = cp.guardar_paginas_no_drive(um)
    assert saida["guardadas"] == 2 and saida["falhas"] == []
    assert {n.split(" - ")[2] for n, _, _ in subidos} == {"pág 2", "pág 3"}
    assert all(p == "PASTA/Comprovantes não baixados" and c == b"%PDF-" for _, p, c in subidos)
    assert cp.paginas_no_drive(um) == {2: "https://drive/1", 3: "https://drive/2"}
    # De novo (ou depois de "Processar de novo"): nada sobe duas vezes.
    assert cp.guardar_paginas_no_drive(um)["guardadas"] == 0 and len(subidos) == 2
    por = {i["pagina"]: i for i in cp.listar(_filtro())["itens"] if i["lote_id"] == um}
    assert por[2]["link_drive"] == "https://drive/1" and por[1]["link_drive"] == ""


def test_falha_no_Drive_nao_derruba_nada(lotes, monkeypatch):
    from app.apps.analisesps import beevale, comprovantes as cp, drive
    um, _ = lotes
    monkeypatch.setattr(beevale, "pasta_do_drive", lambda: ("PASTA", "tela"))
    monkeypatch.setattr(drive, "pasta_filha", lambda *a: 1 / 0)
    assert cp.guardar_paginas_no_drive(um)["falhas"]


def test_a_pagina_ainda_no_servidor_abre(lotes):
    from app.apps.analisesps import comprovantes as cp
    um, _ = lotes
    assert cp.pagina_do_servidor(um, 2).startswith(b"%PDF")
    os.remove(os.path.join(cp.PASTA, f"lote-{um}.pdf"))
    with pytest.raises(cp.ErroDeComprovante):
        cp.pagina_do_servidor(um, 2)


def test_a_tela_mostra_a_lista_os_filtros_e_o_link(lotes, app):  # noqa: F811
    from tests.test_analisesps_telas import _como_mestre
    cliente = _como_mestre(app)
    html = cliente.get("/analisesps/comprovantes?f=1&situacao=BAIXADO").get_data(as_text=True)
    assert 'id="form-filtros-comp"' in html and 'id="tabela-comprovantes"' in html
    assert "ver comprovante" in html and "1400000001" in html
    assert "CICLANO" not in html, "o filtro de situação vale na lista"
    um, _ = lotes
    pagina = cliente.get(f"/analisesps/comprovantes/{um}/pagina/2")
    assert pagina.status_code == 200 and pagina.get_data().startswith(b"%PDF")


# --- baixar de novo (19/11/2026) ----------------------------------------------
def test_baixar_de_novo_manda_as_paginas_num_envio_novo_e_tira_da_conta(lotes):
    from app.apps.analisesps import comprovantes as cp
    from app.apps.analisesps.db import consultar_um
    um, _ = lotes
    por = {(i["lote_id"], i["pagina"]): i for i in cp.listar(_filtro())["itens"]}
    assert por[(um, 2)]["pode_reenviar"] and por[(um, 3)]["pode_reenviar"]
    assert not por[(um, 1)]["pode_reenviar"], "o que baixou não se reenvia"
    feito = cp.reenviar([(um, 2), (um, 3)], "marcelo", "MARCELO")
    assert feito["paginas"] == 2 and feito["faltaram"] == []
    novo = consultar_um("SELECT arquivo, paginas, situacao FROM analisesps.comprovantes_lote "
                        " WHERE id = ?", (feito["lote"],))
    assert novo == ("Reenvio - 2 comprovantes.pdf", 2, "ESPERANDO")
    lista = cp.listar(_filtro())
    contagem = {s: q for s, _, q in lista["contagem"]}
    assert contagem[cp.REENVIADO] == 2 and contagem[cp.ERRO] == 0
    antigo = {i["pagina"]: i for i in lista["itens"] if i["lote_id"] == um}
    assert antigo[2]["rotulo"] == "Mandado de novo" and not antigo[2]["pede_acao"]
    assert f"envio {feito['lote']}" in antigo[2]["motivo"]


def test_sem_o_PDF_no_servidor_a_pagina_vem_do_Drive(lotes, monkeypatch):
    from app.apps.analisesps import beevale, comprovantes as cp, drive
    um, _ = lotes
    monkeypatch.setattr(beevale, "pasta_do_drive", lambda: ("PASTA", "tela"))
    monkeypatch.setattr(drive, "pasta_filha", lambda pasta, nome: "SUB")
    monkeypatch.setattr(drive, "subir_arquivo", lambda conteudo, nome, pasta, **k: {
        "id": "x", "link": f"https://drive.google.com/uc?export=download&id=ARQ{nome.split('pág ')[1][0]}"})
    cp.guardar_paginas_no_drive(um)
    os.remove(os.path.join(cp.PASTA, f"lote-{um}.pdf"))
    pedidos = []
    monkeypatch.setattr(drive, "baixar_arquivo",
                        lambda arquivo_id: pedidos.append(arquivo_id) or pdf_com(1))
    assert {i["pagina"] for i in cp.listar(_filtro())["itens"]
            if i["lote_id"] == um and i["pode_reenviar"]} == {2, 3}
    feito = cp.reenviar([(um, 3)], "marcelo", "MARCELO")
    assert pedidos == ["ARQ3"] and feito["paginas"] == 1


def test_sem_servidor_e_sem_Drive_nao_ha_o_que_reenviar(lotes):
    from app.apps.analisesps import comprovantes as cp
    um, _ = lotes
    os.remove(os.path.join(cp.PASTA, f"lote-{um}.pdf"))
    assert not any(i["pode_reenviar"] for i in cp.listar(_filtro())["itens"])
    with pytest.raises(cp.ErroDeComprovante):
        cp.reenviar([(um, 2)], "marcelo", "MARCELO")


def test_o_botao_da_tela_manda_de_novo(lotes, app, monkeypatch):  # noqa: F811
    from app.apps.analisesps import tarefas
    from tests.test_analisesps_telas import _como_mestre
    disparos = []
    monkeypatch.setattr(tarefas, "disparar", lambda modo, **k: disparos.append(modo) or {})
    cliente = _como_mestre(app)
    um, _ = lotes
    html = cliente.get("/analisesps/comprovantes?f=1").get_data(as_text=True)
    assert f'name="so" value="{um}:2"' in html and "Baixa completa nos marcados" in html
    r = cliente.post("/analisesps/comprovantes/reenviar", data={"so": f"{um}:2"})
    assert r.status_code == 302 and "mandado" in r.headers["Location"]
    assert disparos == ["comprovantes"]


# --- a linha nasce no envio (21/11/2026) ---------------------------------------
def test_ao_mandar_a_pagina_ja_aparece_aguardando_e_e_trocada_pelo_resultado(
        banco_analisesps, tmp_path, monkeypatch):
    """*"Na hora que mandasse para a baixa, ele já alimentasse a tabela e ficasse
    aguardando a baixa."*"""
    from app.apps.analisesps import comprovantes as cp
    monkeypatch.setattr(cp, "PASTA", str(tmp_path))
    monkeypatch.setattr(cp, "guardar_paginas_no_drive", lambda *a, **k: {})
    lote = cp.guardar(pdf_com(12), "novo.pdf", "marcelo", "MARCELO")
    itens = [i for i in cp.listar(_filtro())["itens"] if i["lote_id"] == lote]
    assert len(itens) == 12
    assert {(i["situacao"], i["andamento"]) for i in itens} == {(cp.AGUARDANDO, "na fila")}
    assert not any(i["pede_acao"] or i["pode_reenviar"] for i in itens)

    # A 1ª leva (págs. 1–10) volta só com a 1 baixada; a 2ª (11–12) cai.
    respostas = iter([{"planos": [{"match": {"status": "localizado", "id": "1400000001"},
                                   "pode_executar": True, "acao": "baixar_titulo",
                                   "receipt": {"page": 1, "valor_pago": "10,00"},
                                   "responses": {"omie": [{"step": "baixar",
                                                           "response": {"ok": True}}]}}]}])

    def robo(pedaco, nome, anotar, onde):
        try:
            return next(respostas)
        except StopIteration:
            raise RuntimeError("503 Service Unavailable")
    monkeypatch.setattr(cp, "_mandar_com_paciencia", robo)
    cp.processar_um(lote)
    por = {i["pagina"]: i for i in cp.listar(_filtro())["itens"] if i["lote_id"] == lote}
    assert len(por) == 12, "nenhuma página dobrada nem perdida"
    assert por[1]["situacao"] == cp.BAIXADO
    assert por[2]["situacao"] == cp.ERRO and "não devolveu" in por[2]["motivo"]
    assert por[11]["situacao"] == cp.ERRO and "parou antes" in por[11]["motivo"]
    assert por[11]["pode_reenviar"], "o que ficou para trás pode ser baixado de novo"
    assert {s: q for s, _, q in cp.listar(_filtro())["contagem"]}[cp.AGUARDANDO] == 0


# --- o status da SP e a baixa só na planilha (01/12/2026) ---------------------
# O dono: *"ao lado da SP aparece uma tag com o status dela (…) baixado no Omie e
# não pago na planilha (…) selecionáveis para que eu possa novamente realizar a
# baixa somente na planilha. Seriam dois tipos de baixa, a total e a somente da
# planilha."*
def _status(sp_id, status_pgt, agendado=""):
    from app.apps.analisesps.db import conexao
    with conexao() as conn:
        conn.execute("UPDATE analisesps.sps SET status_pgt = ?, agendado = ? WHERE id = ?",
                     (status_pgt, agendado, sp_id))
        conn.commit()


@pytest.mark.parametrize("pgt, agend, rotulo", [
    ("Pago", "", "Pago"), ("Cancelado", "", "Cancelado"), ("Pagar", "Agendado", "Agendado"),
    ("Pagar", "Agendar", "Agendar"), ("Pagar", "Falha ao agendar", "Falha Agendar"),
    ("Pagar", "", "Pagar")])
def test_o_STATUS_da_SP_ao_lado_do_numero(lotes, pgt, agend, rotulo):
    from app.apps.analisesps import comprovantes as cp
    _status("1400000001", pgt, agend)
    um, _ = lotes
    item = {(i["lote_id"], i["pagina"]): i for i in cp.listar(_filtro())["itens"]}[(um, 1)]
    assert item["status_sp"] == rotulo


def test_OMIE_BAIXADO_e_PLANILHA_NAO_aparece_conta_e_filtra(lotes):
    from app.apps.analisesps import comprovantes as cp
    _status("1400000001", "Pagar", "Agendado")
    um, dois = lotes
    lista = cp.listar(_filtro())
    assert lista["omie_sem_planilha"] == 2, "o baixado e o duplicado da mesma SP"
    so = cp.listar(_filtro(omie_sem_planilha="1"))
    assert {(i["lote_id"], i["pagina"]) for i in so["itens"]} == {(um, 1), (dois, 1)}
    assert all(i["pode_so_planilha"] and i["pode_reenviar"] for i in so["itens"])
    _status("1400000001", "Pago")
    assert cp.listar(_filtro())["omie_sem_planilha"] == 0, "pago na planilha sai da lista"


def test_BAIXA_SO_NA_PLANILHA_so_para_o_que_o_Omie_confirmou(lotes):
    from app.apps.analisesps import comprovantes as cp
    from app.apps.analisesps.db import consultar_um
    _status("1400000001", "Pagar", "Agendado")
    um, _ = lotes
    feito = cp.reenviar([(um, 1), (um, 3)], "marcelo", "MARCELO", so_planilha=True)
    assert feito["paginas"] == 1 and len(feito["faltaram"]) == 1
    assert "Omie não confirmou" in feito["faltaram"][0]
    assert consultar_um("SELECT arquivo FROM analisesps.comprovantes_lote WHERE id = ?",
                        (feito["lote"],))[0].startswith("Só planilha")
    assert cp.e_so_planilha(feito["lote"]) and not cp.e_so_planilha(um)


def test_o_robo_recebe_SEM_OMIE_e_SEM_CARD_e_o_resultado_e_a_planilha(monkeypatch):
    from app.apps.analisesps import comprovantes as cp
    import app.apps.baixabradesco.core as robo
    pedidos = []
    monkeypatch.setattr(robo, "processar_baixabradesco", lambda p: pedidos.append(p) or {})
    cp._mandar_ao_robo(b"%PDF", "x.pdf", so_planilha=True)
    cp._mandar_ao_robo(b"%PDF", "x.pdf")
    assert pedidos[0]["opcoes"]["executar_omie"] is False
    assert pedidos[0]["opcoes"]["atualizar_pipefy"] is False
    assert pedidos[0]["opcoes"]["atualizar_spsbd"] is True
    assert pedidos[1]["opcoes"]["executar_omie"] is True, "a baixa completa não muda"
    plano = {"match": {"status": "ok"}, "pode_executar": True,
             "responses": {"sheets": {"ok": True}}}
    assert cp._situacao_do_plano(plano, so_planilha=True)[0] == cp.BAIXADO
    plano["responses"]["sheets"] = {"ok": False, "erros": ["cota"]}
    situacao, motivo = cp._situacao_do_plano(plano, so_planilha=True)
    assert situacao == cp.ERRO and "cota" in motivo


def test_a_TELA_mostra_o_selo_e_os_dois_botoes(lotes, app, monkeypatch):  # noqa: F811
    from app.apps.analisesps import tarefas
    from tests.test_analisesps_telas import _como_mestre
    monkeypatch.setattr(tarefas, "disparar", lambda modo, **k: {})
    _status("1400000001", "Pagar", "Agendado")
    cliente = _como_mestre(app)
    html = cliente.get("/analisesps/comprovantes?f=1").get_data(as_text=True)
    assert '<span class="selo agendado"' in html
    assert "Omie baixado, planilha não" in html
    assert "Baixa só na planilha nos marcados" in html and "Baixa completa nos marcados" in html
    um, _ = lotes
    r = cliente.post("/analisesps/comprovantes/reenviar?modo=planilha", data={"so": f"{um}:1"})
    assert r.status_code == 302 and "S%C3%93+NA+PLANILHA" in r.headers["Location"]


# --- 02/12/2026: a página baixada fica guardada, abre na janela, e o que a planilha
# tem para baixar ------------------------------------------------------------------
def _drive_falso(monkeypatch, guardado):
    from app.apps.analisesps import beevale, drive
    monkeypatch.setattr(beevale, "pasta_do_drive", lambda: ("PASTA", "tela"))
    monkeypatch.setattr(drive, "pasta_filha", lambda pasta, nome: nome)
    def subir(conteudo, nome, pasta, **k):
        guardado[nome] = conteudo
        return {"id": "INTEIRO", "link": "https://drive.google.com/uc?export=download&id=INTEIRO"}
    monkeypatch.setattr(drive, "subir_arquivo", subir)
    monkeypatch.setattr(drive, "baixar_arquivo", lambda arquivo_id: next(iter(guardado.values())))


def test_o_PDF_INTEIRO_fica_no_Drive_e_a_pagina_BAIXADA_pode_ser_refeita(lotes, monkeypatch):
    """O dono: *"eu não consigo selecionar ele para poder baixar na planilha"* — a
    página baixada saía do servidor e não ficava em lugar nenhum."""
    from app.apps.analisesps import comprovantes as cp
    guardado = {}
    _drive_falso(monkeypatch, guardado)
    _status("1400000001", "Pagar", "Agendado")
    um, _ = lotes
    link = cp.guardar_inteiro_no_drive(um)
    assert link and len(guardado) == 1 and "Comprovantes enviados" not in next(iter(guardado))
    assert cp.guardar_inteiro_no_drive(um) == link and len(guardado) == 1, "uma vez só"
    os.remove(os.path.join(cp.PASTA, f"lote-{um}.pdf"))
    item = {(i["lote_id"], i["pagina"]): i for i in cp.listar(_filtro())["itens"]}[(um, 1)]
    assert item["tem_pagina"] and item["pode_so_planilha"]
    assert cp.pagina_para_ver(um, 1).startswith(b"%PDF")
    feito = cp.reenviar([(um, 1)], "marcelo", "MARCELO", so_planilha=True)
    assert feito["paginas"] == 1


def test_a_copia_das_paginas_nao_apaga_o_INTEIRO(lotes, monkeypatch):
    from app.apps.analisesps import comprovantes as cp
    um, _ = lotes
    cp._gravar_drive_do_lote(um, {"inteiro": "https://drive.google.com/uc?id=X"})
    cp._gravar_drive_do_lote(um, {2: "https://drive.google.com/uc?id=P2"})
    assert cp.inteiro_no_drive(um).endswith("id=X") and cp.paginas_no_drive(um) == {
        2: "https://drive.google.com/uc?id=P2"}


def test_PENDENTES_montar_candidatos_e_o_texto_do_chat():
    from app.apps.analisesps import pendentes_da_baixa as pend
    linhas = pend.montar([
        ["ID", "Nome do Credor", "CPF/CNPJ", "Valor Total", "Vencim.", "Tipo de Pagamento",
         "Agendado", "Conta Pagamento"],
        ["1400000001", "FULANO DE TAL LTDA", "12.345.678/0001-90", "R$ 100,00", "30/11/2026",
         "Boleto", "Agendado", "50024-0"],
        ["1400000002", "OUTRA EMPRESA", "", "R$ 250,00", "01/12/2026", "PIX", "Agendar"],
        ["", "linha vazia"]])
    assert [l["sp"] for l in linhas] == ["1400000001", "1400000002"]
    assert linhas[1]["conta"] == "" and linhas[0]["codigo_barras"] == ""
    por_valor = pend.candidatos(linhas, valor="100,00", nome="CICLANO")
    assert [l["sp"] for l in por_valor] == ["1400000001"] and por_valor[0]["mesmo_valor"]
    por_nome = pend.candidatos(linhas, valor="1,00", nome="Fulano da Silva")
    assert [l["sp"] for l in por_nome] == ["1400000001"] and "fulano" in por_nome[0]["porque"]
    texto = pend.texto_para_o_chat({"arquivo": "x.pdf", "pagina": 2, "valor": "100,00",
                                    "link": "https://drive/x"}, por_valor)
    assert "COMPROVANTE QUE NÃO BAIXOU" in texto and "https://drive/x" in texto
    assert "1400000001\tFULANO DE TAL LTDA" in texto


def test_a_JANELA_dos_pendentes_traz_o_comprovante_e_os_candidatos(lotes, app, monkeypatch):  # noqa: F811
    from app.apps.analisesps import pendentes_da_baixa as pend
    from tests.test_analisesps_telas import _como_mestre
    monkeypatch.setattr(pend, "ler", lambda: [
        {"sp": "1400000077", "credor": "CICLANO DA SILVA ME", "documento": "", "valor": "250,00",
         "vencimento": "", "forma": "PIX", "agendado": "Agendado", "conta": "",
         "codigo_barras": "", "info_pgt": "", "descricao": ""}])
    um, _ = lotes
    cliente = _como_mestre(app)
    html = cliente.get(f"/analisesps/comprovantes/pendentes?lote={um}&pagina=2").get_data(as_text=True)
    assert "O comprovante" in html and "1400000077" in html and "mesmo valor" in html
    assert "Copiar para o chat" in html
    tela = cliente.get("/analisesps/comprovantes?f=1").get_data(as_text=True)
    assert "Por que não baixou?" in tela and "Pendentes de baixa na planilha" in tela
    assert f'data-previa="/analisesps/comprovantes/{um}/pagina/2"' in tela, \
        "o nome do arquivo abre a página na janela"
    assert "Ver só as páginas deste envio" not in tela, "o link do arquivo não filtra mais por envio"
