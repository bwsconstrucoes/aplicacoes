# -*- coding: utf-8 -*-
"""O BALCÃO DE CONSULTA PARA A IA (17/12/2026).

Ele, em 17/12/2026: *"tem como criar uma espécie de conector que dê acesso a
essas informações?"* — cadastro de obras e de colaboradores, só leitura, para
perguntar pelo próprio Claude em vez de mandar consultar uma planilha.

⚠️ O QUE ESTES TESTES PROTEGEM, em ordem de gravidade:

  1. **A PORTA.** Quem tiver o endereço e a chave lê nome, CPF, endereço e
     salário de todo mundo. Sem `CONECTOR_SECRET` configurada o balcão não
     pode abrir — nem "só para testar".
  2. **O QUE SAI DE GRAÇA.** Salário e dados bancários só saem quando a
     pergunta pede o cadastro completo. Resposta curta por padrão não é só
     economia: é não espalhar dado pessoal sem necessidade.
  3. **AS DUAS OBRAS.** A obra do cadastro e a obra onde a pessoa BATEU ponto
     discordam com frequência, e é a segunda que serve para ratear encargo.
     Devolver uma delas sem dizer qual é número certo com rótulo errado.
  4. **O PONTO PODE NÃO RESPONDER.** O schema é de outra área. Falhando, o
     cadastro responde do mesmo jeito e a resposta AVISA — nunca deixa supor.
"""
from __future__ import annotations

import contextlib
import json
from datetime import date, timedelta

import pytest
from sqlalchemy import text

from app.apps.conector import consultas, web

CHAVE = "chave-de-teste-nao-usar-em-producao"


@pytest.fixture(scope="session")
def _schema_ponto(banco):
    """O schema `ponto` pela migração de verdade — a obra onde a pessoa BATEU
    vem de lá. NÃO derruba no fim: outros arquivos da suíte sobem o mesmo
    schema, e com `-n auto` o mesmo trabalhador pode rodar os dois."""
    from app.apps.ponto import migracoes_runner
    resultado = migracoes_runner.aplicar_pendentes()
    assert not resultado["erro"], resultado
    return True


@pytest.fixture
def app_conector(sessao_real, monkeypatch):
    """App só com o conector, usando a mesma sessão real do teste."""
    from flask import Flask

    from app.apps.conector import web
    from app.apps.erp.db import database

    @contextlib.contextmanager
    def _mesma_sessao():
        yield sessao_real
    monkeypatch.setattr(database, "get_session", _mesma_sessao)
    monkeypatch.setenv("CONECTOR_SECRET", CHAVE)

    a = Flask(__name__)
    a.register_blueprint(web.conector_bp)
    return a


def _chamar(app, metodo: str, params=None, *, chave: str = CHAVE,
            cabecalho: str = "Authorization"):
    valor = f"Bearer {chave}" if cabecalho == "Authorization" else chave
    return app.test_client().post(
        "/conector/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": metodo,
              "params": params or {}},
        headers={cabecalho: valor})


def _ferramenta(app, nome: str, argumentos=None) -> dict:
    r = _chamar(app, "tools/call", {"name": nome,
                                    "arguments": argumentos or {}})
    assert r.status_code == 200, r.data
    corpo = r.get_json()["result"]
    assert not corpo.get("isError"), corpo["content"][0]["text"]
    return json.loads(corpo["content"][0]["text"])


# ---------------------------------------------------------------------------
# 1. A PORTA
# ---------------------------------------------------------------------------
pytestmark = pytest.mark.banco


def test_sem_chave_configurada_o_balcao_nao_abre(app_conector, monkeypatch):
    """⚠️ NÃO EXISTE MODO SEM SENHA. Deixar passar "porque ainda não
    configuraram" é deixar a porta encostada: funciona, e um dia alguém entra.
    """
    monkeypatch.delenv("CONECTOR_SECRET", raising=False)
    r = _chamar(app_conector, "tools/list")
    assert r.status_code == 401


def test_chave_errada_recebe_401_seco(app_conector):
    r = _chamar(app_conector, "tools/list", chave="chave-errada")
    assert r.status_code == 401
    # e a resposta não diz o que faltou — nem o tamanho da chave certa
    assert CHAVE not in r.get_data(as_text=True)


def test_a_chave_vale_nos_dois_cabecalhos(app_conector):
    """O Claude manda credencial de conector ora como Bearer, ora num
    cabeçalho próprio. Os dois servem."""
    for cabecalho in ("Authorization", "X-Conector-Chave"):
        r = _chamar(app_conector, "tools/list", cabecalho=cabecalho)
        assert r.status_code == 200, cabecalho


def test_a_chave_nunca_aparece_na_resposta(app_conector):
    r = _chamar(app_conector, "initialize")
    assert CHAVE not in r.get_data(as_text=True)


# ---------------------------------------------------------------------------
# 2. O PROTOCOLO
# ---------------------------------------------------------------------------
def test_o_balcao_se_apresenta_na_versao_que_pediram_quando_atende(app_conector):
    """Pedida uma versão que o balcão atende, ele responde a MESMA — é assim
    que o cliente sabe que foi atendido."""
    r = _chamar(app_conector, "initialize",
                {"protocolVersion": "2025-03-26"})
    res = r.get_json()["result"]
    assert res["protocolVersion"] == "2025-03-26"
    assert res["serverInfo"]["name"]
    assert "tools" in res["capabilities"]
    assert "leitura" in res["instructions"].lower()


def test_versao_que_o_balcao_nao_atende_recebe_a_que_ele_fala(app_conector):
    """⚠️ Até 18/12/2026 aqui se ECOAVA qualquer versão pedida, o que é PROMETER
    falar uma versão que ninguém leu. O certo é devolver a que se fala e deixar
    o cliente decidir se segue."""
    res = _chamar(app_conector, "initialize",
                  {"protocolVersion": "2099-01-01"}).get_json()["result"]
    assert res["protocolVersion"] != "2099-01-01"
    assert res["protocolVersion"] == web.VERSAO_PADRAO


def test_as_tres_ferramentas_estao_na_vitrine(app_conector):
    tools = _chamar(app_conector, "tools/list").get_json()["result"]["tools"]
    nomes = {t["name"] for t in tools}
    assert nomes == {"consultar_obra", "consultar_colaborador",
                     "pessoas_da_obra", "situacao_do_pessoal",
                     "avisos_no_ponto"}
    for t in tools:
        assert len(t["description"]) > 80, (
            f"{t['name']}: descrição curta faz o Claude escolher errado")
        assert t["inputSchema"]["type"] == "object"
        assert "LEITURA" in t["description"]


def test_ferramenta_que_nao_existe_devolve_erro_de_protocolo(app_conector):
    r = _chamar(app_conector, "tools/call", {"name": "apagar_tudo"})
    assert r.get_json()["error"]["code"] == -32602


def test_aviso_do_cliente_e_aceito_com_202_e_sem_corpo(app_conector):
    """⚠️ 202, não 204. O protocolo manda "202 Accepted" sem corpo para aviso
    aceito, e cliente rigoroso desiste da ligação se vier outro número — foi o
    que derrubou a conexão com o Claude em 17 e 18/12/2026."""
    r = _chamar(app_conector, "notifications/initialized")
    assert r.status_code == 202
    assert r.data == b""


def test_metodo_desconhecido_nao_derruba_o_balcao(app_conector):
    r = _chamar(app_conector, "resources/list")
    assert r.status_code == 200 and r.get_json()["error"]["code"] == -32601


# ---------------------------------------------------------------------------
# 3. AS CONSULTAS — com banco de verdade
# ---------------------------------------------------------------------------
@pytest.fixture
def cenario(_schema_ponto, sessao_real):
    """Uma obra com CNO e duas pessoas: uma lotada nela, outra em outra obra."""
    obra = sessao_real.execute(text("""
        INSERT INTO obras (codigo, nome, status, cno, cnpj_cliente, municipio,
                           uf, data_inicio, data_termino)
        VALUES ('CONEC-01', 'Reforma da Praça Central', 'ATIVA',
                '12.345.67890/12', '42.123.456/0001-10', 'Fortaleza', 'CE',
                :ini, :fim)
        RETURNING id"""),
        {"ini": date.today() - timedelta(days=100),
         "fim": date.today() + timedelta(days=100)}).scalar()
    outra = sessao_real.execute(text("""
        INSERT INTO obras (codigo, nome, status, data_inicio, data_termino)
        VALUES ('CONEC-02', 'Creche do Bairro', 'ATIVA', :ini, :fim)
        RETURNING id"""),
        {"ini": date.today() - timedelta(days=100),
         "fim": date.today() + timedelta(days=100)}).scalar()
    cargo = sessao_real.execute(text(
        "INSERT INTO cargos (nome) VALUES ('Pedreiro') RETURNING id")).scalar()
    pessoa = sessao_real.execute(text("""
        INSERT INTO colaboradores (nome, cpf, situacao, etapa, regime,
                                   obra_id, cargo_id, admissao, salario,
                                   pix_chave, municipio)
        VALUES ('João Sebastião Conceição', '111.444.777-35', 'ATIVO',
                'CONCLUIDO', 'CLT', :o, :c, :adm, 2500.00,
                '111.444.777-35', 'Fortaleza')
        RETURNING id"""),
        {"o": obra, "c": cargo, "adm": date.today() - timedelta(days=90)}
        ).scalar()
    sessao_real.flush()
    return {"obra": obra, "outra": outra, "pessoa": pessoa}


def test_acha_a_obra_pelo_codigo_e_traz_o_cno(app_conector, cenario):
    d = _ferramenta(app_conector, "consultar_obra", {"termo": "CONEC-01"})
    assert d["quantas"] == 1
    assert d["obras"][0]["cno"] == "12.345.67890/12"
    assert d["obras"][0]["nome"] == "Reforma da Praça Central"


def test_acha_a_obra_PELO_CNO_mesmo_com_pontuacao_diferente(app_conector,
                                                            cenario):
    """⚑ O CASO DE USO NÚMERO UM DELE: *"pega essa guia aqui de FGTS, olhar a
    CNO, de onde ela é, e já lança na obra correta."* A guia traz o número com
    uma pontuação, o cadastro guarda com outra — a comparação é por dígito."""
    d = _ferramenta(app_conector, "consultar_obra",
                    {"termo": "1234567890 12"})
    assert [o["codigo"] for o in d["obras"]] == ["CONEC-01"]


def test_acha_a_obra_pelo_cnpj_do_cliente(app_conector, cenario):
    d = _ferramenta(app_conector, "consultar_obra",
                    {"termo": "42123456000110"})
    assert [o["codigo"] for o in d["obras"]] == ["CONEC-01"]


def test_acha_a_pessoa_pelo_cpf_sem_pontuacao(app_conector, cenario):
    d = _ferramenta(app_conector, "consultar_colaborador",
                    {"termo": "11144477735"})
    assert d["quantas"] == 1
    p = d["pessoas"][0]
    assert p["nome"] == "João Sebastião Conceição"
    assert p["cargo"] == "Pedreiro"
    assert p["obra_cadastro_codigo"] == "CONEC-01"
    assert p["obra_cadastro_cno"] == "12.345.67890/12"


def test_acha_a_pessoa_pelo_nome_SEM_acento(app_conector, cenario):
    """Ninguém digita "Sebastião" com til numa conversa apressada."""
    d = _ferramenta(app_conector, "consultar_colaborador",
                    {"termo": "sebastiao"})
    assert d["quantas"] == 1


def test_o_salario_nao_sai_sem_pedir(app_conector, cenario):
    """⚠️ Resposta curta por padrão não é economia: é não espalhar dado
    pessoal sem necessidade. Ele mesmo disse que o salário é o que menos
    precisa."""
    d = _ferramenta(app_conector, "consultar_colaborador",
                    {"termo": "sebastiao"})
    p = d["pessoas"][0]
    assert "salario" not in p and "pix_chave" not in p
    assert d["cadastro_completo"] is False


def test_com_completo_vem_o_cadastro_inteiro(app_conector, cenario):
    d = _ferramenta(app_conector, "consultar_colaborador",
                    {"termo": "sebastiao", "completo": True})
    p = d["pessoas"][0]
    assert p["salario"] == 2500.0
    assert p["municipio"] == "Fortaleza"
    assert "pix_chave" in p
    assert d["cadastro_completo"] is True


def test_a_obra_do_ponto_vem_com_os_DIAS_de_cada_uma(app_conector, cenario,
                                                     sessao_real):
    """⚑ É ESTE NÚMERO QUE SUSTENTA O RATEIO. Ele: *"rateia conforme as obras
    que esse pessoal está trabalhando."* Quem passou três dias numa obra e um
    em outra rateia 75/25 — a última batida sozinha diria 0/100."""
    for n, obra in ((1, "obra"), (2, "obra"), (3, "obra"), (4, "outra")):
        nsr = sessao_real.execute(text(
            "SELECT COALESCE(MAX(nsr), 0) + 1 FROM ponto.marcacoes")).scalar()
        sessao_real.execute(text("""
            INSERT INTO ponto.marcacoes
                (nsr, colaborador_id, obra_id, data_referencia,
                 timestamp_servidor, origem, status, hash_encadeado)
            VALUES (:n, :c, :o, :d, now(), 'PWA', 'VALIDA',
                    'hash-de-teste-' || :n)"""),
            {"n": nsr, "c": cenario["pessoa"], "o": cenario[obra],
             "d": date.today() - timedelta(days=n)})
    sessao_real.flush()

    d = _ferramenta(app_conector, "consultar_colaborador",
                    {"termo": "11144477735"})
    batidas = {o["codigo"]: o["dias"] for o in d["pessoas"][0]["obra_do_ponto"]}
    assert batidas == {"CONEC-01": 3, "CONEC-02": 1}


def test_quando_o_ponto_nao_responde_a_resposta_AVISA(app_conector, cenario,
                                                      monkeypatch):
    """⚠️ O schema `ponto` é de outra área e pode não existir. Falhando, o
    cadastro responde do mesmo jeito — mas a resposta diz que a parte do ponto
    ficou de fora, para ninguém SUPOR a obra."""
    from app.apps.conector import consultas

    monkeypatch.setattr(consultas, "_opcional", lambda *a, **k: None)
    d = _ferramenta(app_conector, "consultar_colaborador",
                    {"termo": "sebastiao"})
    p = d["pessoas"][0]
    assert p["obra_do_ponto"] is None
    assert "não respondeu" in p["aviso_do_ponto"]
    assert p["obra_cadastro_codigo"] == "CONEC-01", (
        "o cadastro tem de continuar respondendo")


def test_pessoas_da_obra_mostra_os_dois_lados(app_conector, cenario):
    d = _ferramenta(app_conector, "pessoas_da_obra", {"obra": "CONEC-01"})
    assert d["obra"]["cno"] == "12.345.67890/12"
    assert [p["nome"] for p in d["lotados_no_cadastro"]] == [
        "João Sebastião Conceição"]
    assert d["bateram_ponto_na_obra"] == []


def test_obra_que_nao_existe_explica_como_procurar(app_conector, cenario):
    d = _ferramenta(app_conector, "pessoas_da_obra", {"obra": "NAO-EXISTE"})
    assert "Não achei obra" in d["erro"]
    assert "CNO" in d["erro"]


def test_termo_ambiguo_pergunta_qual_obra(app_conector, cenario):
    """Duas obras servindo ao mesmo termo não pode virar escolha silenciosa:
    ratear na obra errada é erro que ninguém vê."""
    d = _ferramenta(app_conector, "pessoas_da_obra", {"obra": "CONEC"})
    assert "mais de uma obra" in d["erro"]
    assert len(d["candidatas"]) == 2


def test_o_teto_de_linhas_e_respeitado(app_conector, cenario):
    """Resposta tem de caber numa conversa. Pedir 5.000 linhas devolve 50."""
    from app.apps.conector import consultas

    d = _ferramenta(app_conector, "consultar_obra", {"termo": ""})
    assert len(d["obras"]) <= consultas.TETO_DE_LINHAS


def test_nenhuma_ferramenta_escreve_no_banco(app_conector, cenario,
                                             sessao_real):
    """⚠️ SÓ LEITURA É REGRA DO MÓDULO, não detalhe. Se um dia alguém
    acrescentar uma ferramenta que grava, este teste cai — e é para cair."""
    import inspect

    from app.apps.conector import consultas

    fonte = inspect.getsource(consultas).upper()
    for proibido in ("INSERT INTO", "UPDATE ", "DELETE FROM", "DROP ",
                     "ALTER TABLE"):
        assert proibido not in fonte, (
            f"o conector é SÓ LEITURA e apareceu '{proibido.strip()}'")


def test_falha_na_consulta_nao_devolve_o_SQL_para_a_conversa(app_conector,
                                                             monkeypatch):
    """⚠️ ACHADO BATENDO NA PORTA DE VERDADE COM `curl` (17/12/2026), e nenhum
    teste pegaria: a primeira versão devolvia o erro cru do banco — e com ele
    o SQL inteiro e o nome das tabelas — para dentro de uma conversa.

    A regra do ERP já existia (`recado_de_falha`): *"nome de tabela, de coluna
    e caminho de arquivo são a intimidade do sistema"*. O conector é o lugar
    onde isso mais importa, porque a resposta sai da empresa."""
    from app.apps.conector import consultas

    def _explode(*a, **k):
        raise RuntimeError('relation "colaboradores" does not exist\n'
                           'LINE 7: FROM colaboradores c')

    monkeypatch.setattr(consultas, "buscar_colaborador", _explode)
    r = _chamar(app_conector, "tools/call",
                {"name": "consultar_colaborador", "arguments": {"termo": "x"}})
    texto = r.get_json()["result"]["content"][0]["text"]
    assert r.get_json()["result"]["isError"] is True
    assert "colaboradores" not in texto and "FROM" not in texto
    assert "LINE" not in texto


# ---------------------------------------------------------------------------
# 4. O TETO DE LINHAS — cortar calado é entregar número errado
# ---------------------------------------------------------------------------
def test_lista_cortada_no_teto_avisa_que_cortou():
    """⚠️ Defeito real, achado no primeiro uso de verdade em 18/12/2026: pedir
    a lista de obras devolvia 50 linhas e `quantas: 50`, SEM dizer que havia
    mais. Quem perguntasse "quantas obras ativas temos?" receberia 50 com cara
    de resposta certa."""
    cortadas, aviso = consultas._ate_o_teto([1, 2, 3], 2)
    assert cortadas == [1, 2]
    assert aviso and "MAIS" in aviso


def test_lista_que_cabe_no_teto_nao_inventa_aviso():
    cabem, aviso = consultas._ate_o_teto([1, 2], 2)
    assert cabem == [1, 2] and aviso is None


def test_busca_de_obra_no_teto_sai_com_aviso_de_corte(sessao_real, cenario):
    """Com duas obras e teto de uma, a resposta diz que está cortada."""
    d = consultas.buscar_obra(sessao_real, "CONEC", limite=1)
    assert d["quantas"] == 1
    assert d["aviso_de_corte"]


def test_busca_de_obra_folgada_nao_traz_aviso(app_conector, cenario):
    d = _ferramenta(app_conector, "consultar_obra", {"termo": "CONEC-01"})
    assert d["quantas"] == 1 and d["aviso_de_corte"] is None


def test_pessoas_da_obra_no_teto_sai_com_aviso_de_corte(sessao_real, cenario):
    d = consultas.pessoas_da_obra(sessao_real, "CONEC-01", limite=1)
    assert "aviso_de_corte" in d


def test_o_CODIGO_com_numero_acha_so_a_obra_dele(app_conector, cenario, sessao_real):
    """31/12/2026: o "1" de CREPEFLORESTA1 virava busca por CNO contendo "1", e a consulta pelo código respondia
    "achou mais de uma obra" com obras sem nada a ver. Código exato decide; dígito curto não é CNO."""
    sessao_real.execute(text("""
        INSERT INTO obras (codigo, nome, status, cno, data_inicio)
        VALUES ('FLORESTA1', 'Creche Floresta 1', 'ATIVA', NULL, :i),
               ('FLORESTA10', 'Creche Floresta 10', 'ATIVA', NULL, :i)"""), {"i": date.today()})
    sessao_real.flush()
    d = _ferramenta(app_conector, "consultar_obra", {"termo": "FLORESTA1"})
    assert d["obras"][0]["codigo"] == "FLORESTA1"
    assert "CONEC-01" not in [o["codigo"] for o in d["obras"]]     # o CNO dela tem "1", e não é ela
    r = _ferramenta(app_conector, "pessoas_da_obra", {"obra": "FLORESTA1"})
    assert r["obra"]["codigo"] == "FLORESTA1"


def test_a_situacao_do_pessoal_traz_o_ultimo_ponto_e_a_etapa(app_conector, cenario, sessao_real):
    """O operador de IA do DP: dado cru (sem limiar), para ele julgar quem já não trabalha."""
    nsr = sessao_real.execute(text("SELECT COALESCE(MAX(nsr), 0) + 1 FROM ponto.marcacoes")).scalar()
    sessao_real.execute(text("""
        INSERT INTO ponto.marcacoes (nsr, colaborador_id, obra_id, data_referencia, timestamp_servidor, origem,
                                     status, hash_encadeado)
        VALUES (:n, :c, :o, :d, now(), 'PWA', 'VALIDA', 'hash-sit-' || :n)"""),
        {"n": nsr, "c": cenario["pessoa"], "o": cenario["outra"], "d": date.today() - timedelta(days=12)})
    sessao_real.execute(text("""
        INSERT INTO colaboradores (nome, cpf, situacao, etapa, obra_id)
        VALUES ('Maria Sem Ponto', '529.982.247-25', 'ATIVO', 'CONFERENCIA', :o),
               ('Zé Desligado', '390.533.447-05', 'DESLIGADO', 'DESLIGADO', :o)"""), {"o": cenario["obra"]})
    sessao_real.flush()
    d = _ferramenta(app_conector, "situacao_do_pessoal", {"obra": "CONEC-01"})
    por = {p["nome"]: p for p in d["pessoas"]}
    assert set(por) == {"João Sebastião Conceição", "Maria Sem Ponto"} and d["total_ativos"] == 2
    joao = por["João Sebastião Conceição"]
    assert joao["dias_desde_o_ultimo_ponto"] == 12 and joao["obra_do_ultimo_ponto"] == "CONEC-02"
    assert joao["obra_cadastro"] == "CONEC-01"
    assert por["Maria Sem Ponto"]["ultimo_ponto"] is None and por["Maria Sem Ponto"]["etapa"] == "CONFERENCIA"
    p1 = _ferramenta(app_conector, "situacao_do_pessoal", {"obra": "CONEC-01", "por_pagina": 1})
    p2 = _ferramenta(app_conector, "situacao_do_pessoal", {"obra": "CONEC-01", "por_pagina": 1, "pagina": 2})
    assert p1["ultima_pagina"] == 2 and p1["pessoas"][0]["nome"] != p2["pessoas"][0]["nome"]
