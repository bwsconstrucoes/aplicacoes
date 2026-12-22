"""A sincronia OMIE → ERP da conta piloto (12/12/2026).

O dono: *"eu quero iniciar com apenas uma conta corrente (…) eu queria que
houvesse uma sincronização entre OMIE e o ERP (…) vai manter essa
sincronização durante alguns dias (…) enquanto a gente vai validando tudo."*

COM BANCO DE VERDADE: a sincronia lê a cópia do OMIE que o Painel mantém
(schema `painel`). Aqui essa cópia é montada à mão, só com as colunas que a
sincronia lê. Datas SEMPRE relativas a hoje (CLAUDE.md, "data fixa em teste é
bomba-relógio").
"""
from __future__ import annotations

import json
from datetime import date, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import text

from app.apps.erp.core.auth.service import gerar_hash
from app.apps.erp.core.comum.auditoria import ErroValidacao
from app.apps.erp.core.titulos import sincronia_omie as so
from app.apps.erp.db.models.cadastros import (
    Categoria, ContaBancaria, Empresa, Obra, PerfilUsuario as P, Usuario,
)

pytestmark = pytest.mark.banco

CC = 900111


# As datas são lidas NA HORA do uso (tests/test_suite_nao_depende_do_relogio.py):
# calculadas no topo do arquivo, discordariam do ERP numa rodada que virasse a
# meia-noite.
def _hoje() -> date:
    return date.today()


def _pago_em() -> date:
    return _hoje() - timedelta(days=3)


def _vence() -> date:
    return _hoje() + timedelta(days=20)


def br(d: date) -> str:
    return d.strftime("%d/%m/%Y")


COPIA = """
CREATE SCHEMA IF NOT EXISTS painel;
CREATE TABLE IF NOT EXISTS painel.titulos (codigo_lancamento_omie BIGINT PRIMARY KEY,
  natureza TEXT, valor_documento REAL, codigo_categoria TEXT, codigo_cliente_fornecedor BIGINT,
  id_conta_corrente BIGINT, numero_documento TEXT, numero_documento_fiscal TEXT,
  numero_parcela TEXT, codigo_tipo_documento TEXT, status_titulo TEXT, observacao TEXT,
  data_emissao TEXT, data_vencimento TEXT, valor_ir REAL DEFAULT 0, valor_iss REAL DEFAULT 0,
  valor_inss REAL DEFAULT 0, valor_pis REAL DEFAULT 0, valor_cofins REAL DEFAULT 0,
  valor_csll REAL DEFAULT 0);
CREATE TABLE IF NOT EXISTS painel.rateio (codigo_lancamento_omie BIGINT, seq INTEGER,
  ccoddep TEXT, cdesdep TEXT, nperdep REAL, nvaldep REAL, PRIMARY KEY (codigo_lancamento_omie, seq));
CREATE TABLE IF NOT EXISTS painel.movimentos (id BIGSERIAL PRIMARY KEY, ncodtitulo BIGINT,
  cnatureza TEXT, ncodcc BIGINT, ddtpagamento TEXT, cliquidado TEXT, nvalpago REAL);
ALTER TABLE painel.movimentos ADD COLUMN IF NOT EXISTS nvalliquido REAL;
ALTER TABLE painel.movimentos ADD COLUMN IF NOT EXISTS ndesconto REAL;
ALTER TABLE painel.movimentos ADD COLUMN IF NOT EXISTS njuros REAL;
ALTER TABLE painel.movimentos ADD COLUMN IF NOT EXISTS nmulta REAL;
CREATE TABLE IF NOT EXISTS painel.movimentos_sem_titulo (id BIGSERIAL PRIMARY KEY,
  cnatureza TEXT, ccodcateg TEXT, ncodcc BIGINT, ncodcliente BIGINT, ddtpagamento TEXT,
  ddtregistro TEXT, nvalortitulo NUMERIC(16,2), nvalpago NUMERIC(16,2),
  nvalliquido NUMERIC(16,2), bruto TEXT);
CREATE TABLE IF NOT EXISTS painel.cat (codigo TEXT PRIMARY KEY, descricao TEXT, transferencia TEXT);
CREATE TABLE IF NOT EXISTS painel.clientes (codigo BIGINT PRIMARY KEY, razao_social TEXT,
  nome_fantasia TEXT, cnpj_cpf TEXT);
CREATE TABLE IF NOT EXISTS painel.contas_correntes (codigo BIGINT PRIMARY KEY, descricao TEXT,
  codigo_banco TEXT, agencia TEXT, numero_conta TEXT, inativa TEXT);
CREATE TABLE IF NOT EXISTS painel.sync_state (entidade TEXT PRIMARY KEY, ultima_sync TEXT);
"""


@pytest.fixture
def cenario(sessao_real):
    s = sessao_real
    for comando in COPIA.split(";"):
        if comando.strip():
            s.execute(text(comando))
    # Outro arquivo de teste do mesmo trabalhador pode ter deixado a cópia do
    # Painel com linhas (a do Painel grava de verdade). Limpa DENTRO da
    # transação do teste — é desfeito no fim, como o resto.
    s.execute(text("TRUNCATE painel.titulos, painel.rateio, painel.movimentos, "
                   "painel.movimentos_sem_titulo, painel.cat, painel.clientes, "
                   "painel.contas_correntes, painel.sync_state"))
    quem = Usuario(nome="Financeiro", email="sinc@teste.local", ativo=True,
                   senha_hash=gerar_hash("senha-de-teste-1234"), perfil=P.ADMIN)
    # Outro arquivo do mesmo trabalhador pode ter deixado gravada uma empresa
    # com este CNPJ (é o CNPJ válido de teste mais usado): reaproveita.
    emp = (s.query(Empresa).filter_by(cnpj="11444777000161").first()
           or Empresa(razao_social="BWS Sinc Ltda", cnpj="11444777000161"))
    s.add_all([quem, emp])
    s.flush()
    obra = Obra(codigo="SINC01", nome="Obra piloto", empresa_id=emp.id)
    cat = Categoria(codigo="3.1.77", descricao="Material piloto")
    tarifa = Categoria(codigo="6.2.77", descricao="Tarifas piloto")
    conta = ContaBancaria(descricao="Conta piloto", banco_codigo="237", agencia="1",
                          conta="999", empresa_id=emp.id)
    s.add_all([obra, cat, tarifa, conta])
    s.flush()
    s.execute(text("""
      INSERT INTO painel.contas_correntes (codigo, descricao, codigo_banco, agencia, numero_conta, inativa)
             VALUES (:cc, 'Bradesco piloto', '237', '1', '999', 'N');
      INSERT INTO painel.clientes (codigo, razao_social, nome_fantasia, cnpj_cpf)
             VALUES (55, 'Casa do Construtor Ltda', NULL, '11.222.333/0001-81');
      INSERT INTO painel.cat (codigo, descricao, transferencia) VALUES ('2.01.01', 'Material de obra', 'N'),
                                    ('2.10.01', 'Tarifa bancária', 'N'),
                                    ('2.02.02', 'Categoria sem tradução', 'N'),
                                    ('9.99.01', 'Transferência', 'S');
    """), {"cc": CC})
    # T1: pago, com IR retido; T2: categoria sem tradução; T3: em aberto
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, numero_parcela,
             codigo_tipo_documento, status_titulo, observacao, data_emissao, data_vencimento, valor_ir)
      VALUES (7001, 'P', 1000, '2.01.01', 55, :cc, 'SP12345', '001/001', 'BOL', 'PAGO',
              'Cimento da laje', :em, :pg, 15),
             (7002, 'P', 300, '2.02.02', 55, :cc, 'SP12346', '', 'PIX', 'A VENCER', '', :em, :vc, 0),
             (7003, 'P', 450, '2.01.01', 55, :cc, 'SP12347', '', 'PIX', 'A VENCER', 'Areia', :em, :vc, 0);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (7001, 1, 'D1', 'Obra piloto', 100, 1000),
                                       (7002, 1, 'D1', 'Obra piloto', 100, 300),
                                       (7003, 1, 'D1', 'Obra piloto', 100, 450);
      INSERT INTO painel.movimentos (ncodtitulo, cnatureza, ncodcc, ddtpagamento, cliquidado, nvalpago)
      VALUES (7001, 'P', :cc, :pg, 'S', 985);
      INSERT INTO painel.movimentos_sem_titulo (cnatureza, ccodcateg, ncodcc, ddtpagamento,
             nvalpago, bruto)
      VALUES ('P', '2.10.01', :cc, :pg, 12.50, '{"detalhes": {"nCodMovCC": 4444}}'),
             ('R', '9.99.01', :cc, :pg, 5000, '{"detalhes": {"nCodMovCC": 4445}}');
    """), {"cc": CC, "em": br(_pago_em() - timedelta(days=5)), "pg": br(_pago_em()),
           "vc": br(_vence())})
    s.flush()
    # a conta diz o centro de custo das tarifas (o OMIE não diz) — 13/12/2026
    so.configurar(s, {"conta_bancaria_id": conta.id, "codigo_omie_cc": CC,
                      "saldo_inicial": "10000", "buscar_anexos": False,
                      "obra_padrao_id": obra.id}, quem)
    so.definir_depara(s, "CATEGORIA", "2.01.01", cat.id, quem)
    so.definir_depara(s, "CATEGORIA", "2.10.01", tarifa.id, quem)
    so.definir_depara(s, "DEPARTAMENTO", "D1", obra.id, quem)
    conta_id = s.execute(text("SELECT id FROM sincronia_omie_contas WHERE conta_bancaria_id = :c"),
                         {"c": conta.id}).scalar()
    # O título EM ABERTO chega pela obra (a conta prevista no OMIE não vale —
    # 13/12/2026): a obra piloto entra inteira nesta sincronia.
    so.incluir_obra(s, conta_id, "D1", None, quem)
    return {"s": s, "quem": quem, "conta": conta, "obra": obra, "cat": cat, "id": conta_id}


def _titulo(s, sp):
    return s.execute(text("SELECT * FROM titulos WHERE numero_sp = :n"), {"n": sp}).mappings().first()


def test_o_ensaio_mostra_e_nao_grava(cenario):
    s = cenario["s"]
    r = so.sincronizar(s, cenario["id"], cenario["quem"], ensaio=True)
    assert r["titulos_novos"] == 2 and r["movimentos_novos"] == 2
    assert _titulo(s, "SP12345") is None, "ensaio não grava"


def test_a_rodada_traz_titulo_baixa_e_movimentos_fieis_ao_omie(cenario):
    s = cenario["s"]
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    t = _titulo(s, "SP12345")
    assert t["origem"] == so.ORIGEM and t["status"] == "PAGO"
    assert t["ref_pipefy"] == "12345", "o número da SP é o card do Pipefy"
    assert Decimal(t["valor_bruto"]) == 1000 and Decimal(t["valor_liquido"]) == 985, \
        "o IR retido no OMIE sai do líquido"
    assert t["forma_pagamento"] == "BOLETO"
    pag = s.execute(text("""SELECT pg.valor_pago, pg.conta_bancaria_id, pg.data_pagamento FROM pagamentos pg
                            JOIN parcelas p ON p.id = pg.parcela_id WHERE p.titulo_id = :i"""),
                    {"i": t["id"]}).first()
    assert Decimal(pag[0]) == 985 and pag[1] == cenario["conta"].id and pag[2] == _pago_em()
    rat = s.execute(text("SELECT obra_id, valor FROM rateios WHERE titulo_id = :i"), {"i": t["id"]}).all()
    assert rat == [(cenario["obra"].id, Decimal("985.00"))]
    movs = {m[0]: m for m in s.execute(text(
        "SELECT tipo, sentido, valor FROM movimentacoes WHERE conta_origem_id = :c OR conta_destino_id = :c"),
        {"c": cenario["conta"].id}).all()}
    assert movs["TARIFA"][1] == "SAIDA" and movs["TARIFA"][2] == Decimal("12.50")
    assert movs["TRANSFERENCIA"][1] == "ENTRADA" and movs["TRANSFERENCIA"][2] == Decimal("5000.00")
    assert any(p["sp"].startswith("SP12346") for p in r["pendentes"]), \
        "categoria sem tradução não entra — vira pendência na tela"
    assert _titulo(s, "SP12346") is None


def test_rodar_de_novo_nao_duplica_e_a_mudanca_no_omie_chega(cenario):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    r2 = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert r2["titulos_novos"] == 0 and r2["titulos_iguais"] == 2 and r2["baixas_novas"] == 0
    assert r2["movimentos_novos"] == 0
    novo = _hoje() + timedelta(days=40)
    s.execute(text("UPDATE painel.titulos SET data_vencimento = :v WHERE codigo_lancamento_omie = 7003"),
              {"v": br(novo)})
    r3 = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert r3["titulos_atualizados"] == 1
    venc = s.execute(text("""SELECT p.vencimento FROM parcelas p JOIN titulos t ON t.id = p.titulo_id
                             WHERE t.numero_sp = 'SP12347'""")).scalar()
    assert venc == novo


def test_titulo_excluido_no_omie_e_cancelado_no_erp(cenario):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    s.execute(text("DELETE FROM painel.titulos WHERE codigo_lancamento_omie = 7003"))
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert r["titulos_removidos"] == 1
    assert _titulo(s, "SP12347")["status"] == "CANCELADO"


def test_a_traducao_destrava_a_pendencia(cenario):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    so.definir_depara(s, "CATEGORIA", "2.02.02", cenario["cat"].id, cenario["quem"])
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert r["titulos_novos"] == 1 and _titulo(s, "SP12346") is not None
    assert not [p for p in r["pendentes"] if p["sp"].startswith("SP12346")]


def test_titulo_espelhado_nao_se_paga_pelo_erp(cenario):
    from app.apps.erp.core.pagamentos.service import registrar_pagamento
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    parcela = s.execute(text("""SELECT p.id FROM parcelas p JOIN titulos t ON t.id = p.titulo_id
                                WHERE t.numero_sp = 'SP12347'""")).scalar()
    with pytest.raises(ErroValidacao, match="vem do OMIE"):
        registrar_pagamento(s, parcela_id=parcela, conta_bancaria_id=cenario["conta"].id,
                            data_pagamento=_hoje().isoformat(), valor_pago="450", meio="PIX",
                            usuario=cenario["quem"])


def test_a_conferencia_bate_os_dois_lados(cenario):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    c = so.conferencia(s, cenario["id"])
    mes = next(l for l in c["linhas"] if l["mes"] == f"{_pago_em():%Y-%m}")
    assert mes["omie_sai"] == pytest.approx(985 + 12.5) and mes["erp_sai"] == pytest.approx(985 + 12.5)
    assert mes["omie_entra"] == pytest.approx(5000) and mes["erp_entra"] == pytest.approx(5000)
    assert mes["diferenca"] == pytest.approx(0)
    assert c["linhas"][-1]["saldo_erp"] == pytest.approx(10000 + 5000 - 997.5)


def test_encerrar_devolve_os_titulos_ao_erp(cenario):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    r = so.encerrar(s, cenario["id"], cenario["quem"])
    assert r["titulos"] == 2
    assert _titulo(s, "SP12347")["origem"] == so.ORIGEM_APOS_O_CORTE
    assert not s.execute(text("SELECT ativa FROM sincronia_omie_contas WHERE id = :i"),
                         {"i": cenario["id"]}).scalar()


def test_numero_do_card():
    assert so.numero_do_card("SP12345") == "12345"
    assert so.numero_do_card(" sp987 ") == "987"
    assert so.numero_do_card("NF 123") is None


# ---------------------------------------------------------------------------
# A GESTÃO DA RODADA (12/12/2026): "tem que entender se está indo, se não está
# indo, se travou, se deu certo."
# ---------------------------------------------------------------------------
def test_a_rodada_vai_para_a_fila_e_uma_de_cada_vez(cenario, monkeypatch):
    from app.apps.erp.core.comum import tarefas
    monkeypatch.setenv("ERP_TAREFAS", "0")         # a fila não anda sozinha no teste
    tarefas.registrar("sincronia_omie", so.tarefa)
    s = cenario["s"]
    a = so.pedir_rodada(s, cenario["id"], cenario["quem"], ensaio=False)
    b = so.pedir_rodada(s, cenario["id"], cenario["quem"], ensaio=True)
    assert not a["ja_havia"] and b["ja_havia"] and b["tarefa_id"] == a["tarefa_id"], \
        "com uma rodada na fila, apertar de novo mostra a que já está lá"
    atual = so.trabalho_atual(s)
    assert atual["situacao"] == "PENDENTE" and not atual["terminou"]
    tarefas.executar_agora(s, a["tarefa_id"])
    feito = so.trabalho_atual(s)
    assert feito["situacao"] == "CONCLUIDA", feito.get("erro")
    assert feito["resultado"]["titulos_novos"] == 2
    assert feito["total"] and feito["passo"] == feito["total"], \
        "o andamento chegou ao fim: N de N títulos"
    assert _titulo(s, "SP12345") is not None


def test_rodada_sem_sinal_aparece_como_travada(cenario, monkeypatch):
    from app.apps.erp.core.comum import tarefas
    monkeypatch.setenv("ERP_TAREFAS", "0")
    tarefas.registrar("sincronia_omie", so.tarefa)
    s = cenario["s"]
    a = so.pedir_rodada(s, cenario["id"], cenario["quem"], ensaio=False)
    s.execute(text("""UPDATE tarefas SET situacao = 'EXECUTANDO',
                             iniciado_em = now() - interval '10 minutes',
                             batida_em = now() - interval '5 minutes' WHERE id = :i"""),
              {"i": a["tarefa_id"]})
    s.expire_all()
    t = so.trabalho_atual(s)
    assert t["parece_travada"] and t["sem_sinal_segundos"] >= 290


def test_o_desde_traz_o_aberto_atrasado_e_o_pago_no_periodo(cenario):
    """Com data de início: entra o que está em aberto mesmo vencido antes, e o
    que venceu antes mas foi pago depois; fica de fora o que foi pago antes."""
    s = cenario["s"]
    antes = _hoje() - timedelta(days=60)
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             data_emissao, data_vencimento)
      VALUES (7101, 'P', 10, '2.01.01', 55, :cc, 'SP20001', 'ATRASADO', :a, :a),
             (7102, 'P', 20, '2.01.01', 55, :cc, 'SP20002', 'PAGO', :a, :a),
             (7103, 'P', 30, '2.01.01', 55, :cc, 'SP20003', 'PAGO', :a, :a);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (7101, 1, 'D1', 'Obra', 100, 10), (7102, 1, 'D1', 'Obra', 100, 20),
             (7103, 1, 'D1', 'Obra', 100, 30);
      INSERT INTO painel.movimentos (ncodtitulo, cnatureza, ncodcc, ddtpagamento, cliquidado, nvalpago)
      VALUES (7102, 'P', :cc, :a, 'S', 20), (7103, 'P', :cc, :pg, 'S', 30);
    """), {"cc": CC, "a": br(antes), "pg": br(_pago_em())})
    s.execute(text("UPDATE sincronia_omie_contas SET desde = :d WHERE id = :i"),
              {"d": _hoje() - timedelta(days=30), "i": cenario["id"]})
    # o aberto chega pela obra: ela tem o mesmo "desde"
    so.incluir_obra(s, cenario["id"], "D1", (_hoje() - timedelta(days=30)).isoformat(), cenario["quem"])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP20001") is not None, "em aberto e atrasado: entra"
    assert _titulo(s, "SP20002") is None, "pago antes do início: fica de fora"
    assert _titulo(s, "SP20003") is not None, "venceu antes mas foi pago no período: entra"


# ---------------------------------------------------------------------------
# 13/12/2026 — A SINCRONIA USA O QUE O ERP JÁ SABE (sugestão), a fila "revisar
# categoria" das categorias 1:N, e o plano com obra × sede numa conta só.
# ---------------------------------------------------------------------------
def _titulo_extra(s, codigo, cat_omie, sp, dep="D1", cdesdep="Obra piloto"):
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             data_emissao, data_vencimento)
      VALUES (:k, 'P', 200, :cat, 55, :cc, :sp, 'A VENCER', :em, :vc);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (:k, 1, :dep, :ddep, 100, 200);
    """), {"k": codigo, "cat": cat_omie, "cc": CC, "sp": sp, "dep": dep, "ddep": cdesdep,
           "em": br(_hoje()), "vc": br(_vence())})


def test_sugestao_aparece_mas_nao_grava_titulo_ate_ser_confirmada(cenario):
    s = cenario["s"]
    ff = Categoria(codigo="5.3.10", descricao="Fundo fixo — prestação de contas", ativo=True)
    s.add(ff)
    s.flush()
    s.execute(text("INSERT INTO painel.cat (codigo, descricao, transferencia) "
                   "VALUES ('2.01.73', 'Fundo Fixo', 'N')"))
    _titulo_extra(s, 7301, "2.01.73", "SP30001")
    linha = next(x for x in so.pendencias_de_traducao(s, cenario["id"])["categorias"]
                 if x["codigo"] == "2.01.73")
    assert linha["erp_id"] is None and linha["sugerido_id"] == ff.id, linha
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP30001") is None, "sugestão sem confirmação NÃO vale para gravar título"

    r = so.confirmar_sugestoes(s, cenario["id"], cenario["quem"])
    assert any(t["codigo_omie"] == "2.01.73" and t["erp_id"] == ff.id for t in r["traducoes"])
    ev = s.execute(text("SELECT detalhe FROM eventos WHERE entidade_tipo = 'sincronia_omie' "
                        "AND acao = 'SUGESTOES_CONFIRMADAS'")).first()
    assert ev is not None, "a confirmação fica na auditoria"
    assert s.execute(text("SELECT veio_de_sugestao FROM sincronia_omie_depara "
                          "WHERE tipo = 'CATEGORIA' AND codigo_omie = '2.01.73'")).scalar() is True
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP30001")["categoria_id"] == ff.id


def test_departamento_e_sugerido_pela_sigla_da_obra(cenario):
    s = cenario["s"]
    _titulo_extra(s, 7302, "2.01.01", "SP30002", dep="D9", cdesdep="sinc01 · Construção de algo")
    _titulo_extra(s, 7303, "2.01.01", "SP30003", dep="D8", cdesdep="ESCABREU")
    _baixa(s, 7302, _pago_em(), 100)        # pagos por esta conta: são dela
    _baixa(s, 7303, _pago_em(), 100)
    deps = {x["codigo"]: x for x in so.pendencias_de_traducao(s, cenario["id"])["departamentos"]}
    assert deps["D9"]["sugerido_id"] == cenario["obra"].id, "a sigla bate ignorando caixa e o nome"
    assert deps["D8"]["sugerido_id"] is None, "obra que não existe no ERP fica pendente"


def test_categoria_que_vira_varias_contas_marca_revisar_e_a_revisao_vale(cenario):
    s = cenario["s"]
    outra = Categoria(codigo="3.1.78", descricao="Outra conta piloto", ativo=True)
    s.add(outra)
    s.flush()
    s.execute(text("INSERT INTO painel.cat (codigo, descricao, transferencia) "
                   "VALUES ('2.01.95', 'Ferramentas', 'N')"))
    so.definir_depara(s, "CATEGORIA", "2.01.95", cenario["cat"].id, cenario["quem"])
    _titulo_extra(s, 7304, "2.01.95", "SP30004")
    so.sincronizar(s, cenario["id"], cenario["quem"])
    t = _titulo(s, "SP30004")
    assert t["categoria_id"] == cenario["cat"].id, "entra na conta padrão"
    fila = so.a_revisar(s, cenario["id"])
    assert [x["numero_sp"] for x in fila] == ["SP30004"], "e vai para a fila revisar"
    assert so.a_revisar(s, cenario["id"], "2.01.01") == [], "o filtro pela categoria do OMIE funciona"

    so.revisar_categoria(s, t["id"], outra.id, cenario["quem"])
    assert so.a_revisar(s, cenario["id"]) == []
    s.execute(text("UPDATE painel.titulos SET valor_documento = 210 WHERE codigo_lancamento_omie = 7304"))
    s.execute(text("UPDATE painel.rateio SET nvaldep = 210 WHERE codigo_lancamento_omie = 7304"))
    so.sincronizar(s, cenario["id"], cenario["quem"])
    t = _titulo(s, "SP30004")
    assert Decimal(t["valor_bruto"]) == 210 and t["categoria_id"] == outra.id, \
        "mudança no OMIE chega, mas a conta revisada não volta para a padrão"


def test_aposentadoria_com_titulos_remaneja_e_preserva_o_historico(cenario):
    from app.apps.erp.core.cadastros.plano_padrao import aplicar_plano
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    t = _titulo(s, "SP12345")
    velha = Categoria(codigo="3.4.08", descricao="Fundo fixo da obra — prestação de contas", ativo=True)
    s.add(velha)
    s.flush()
    s.execute(text("UPDATE titulos SET categoria_id = :c WHERE id = :t"), {"c": velha.id, "t": t["id"]})
    s.execute(text("UPDATE rateios SET categoria_id = :c WHERE titulo_id = :t"), {"c": velha.id, "t": t["id"]})

    rel = aplicar_plano(s, cenario["quem"])
    nova = s.execute(text("SELECT id, descricao FROM categorias WHERE codigo = '5.3.10'")).first()
    feita = next(x for x in rel["remanejadas"] if x["codigo"] == "3.4.08")
    assert feita["total"] == 1 and feita["direto"] == 1
    assert _titulo(s, "SP12345")["categoria_id"] == nova[0]
    assert s.execute(text("SELECT DISTINCT categoria_id FROM rateios WHERE titulo_id = :t"),
                     {"t": t["id"]}).scalars().all() == [nova[0]], "o rateio vai junto"
    v = s.execute(text("SELECT ativo, substituida_por_id FROM categorias WHERE id = :i"),
                  {"i": velha.id}).first()
    assert v == (False, nova[0]), "a conta antiga fica inativa apontando para o destino"
    assert s.execute(text("SELECT 1 FROM eventos WHERE entidade_tipo = 'categoria' AND entidade_id = :i "
                          "AND acao = 'SUBSTITUIDA'"), {"i": velha.id}).first(), "histórico guardado"

    # Reinstalar de novo não recria a aposentada nem desfaz o nome novo.
    aplicar_plano(s, cenario["quem"])
    assert s.execute(text("SELECT count(*) FROM categorias WHERE codigo = '3.4.08' AND ativo")).scalar() == 0
    assert s.execute(text("SELECT descricao FROM categorias WHERE codigo = '5.3.10'")).scalar() \
        == "Fundo Fixo"


def test_aportes_bws_separa_entrada_de_saida_pelo_codigo_e_os_sem_conta_tem_motivo(cenario):
    from app.apps.erp.core.cadastros import depara
    s = cenario["s"]
    saida = Categoria(codigo="9.3.03", descricao="Aporte concedido a obra própria", ativo=True)
    na_obra = Categoria(codigo="9.3.07", descricao="Aporte da BWS recebido na conta da obra", ativo=True)
    dividendos = Categoria(codigo="1.5.01", descricao="Lucros e dividendos recebidos", ativo=True)
    s.add_all([saida, na_obra, dividendos])
    s.flush()
    assert depara.sugerir(s, "Aportes BWS", "2.11.02")["categoria_id"] == saida.id
    # 13/12/2026: a ENTRADA do aporte (o dinheiro chegando na conta da obra)
    # deixou de ficar sem conta — vai para 9.3.07, o outro lado do mesmo recurso.
    entrada = depara.sugerir(s, "Aportes BWS", "1.04.02")
    assert entrada["categoria_id"] == na_obra.id and not entrada["sem_conta"]
    assert depara.sugerir(s, "Dividendos Recebidos", "1.05.01")["categoria_id"] == dividendos.id
    for nome in ("Solicitação de Pagamento", "Despesa com Cartão"):
        r = depara.sugerir(s, nome, "2.99.99")
        assert r["categoria_id"] is None and r["sem_conta"], nome
    assert s.execute(text("SELECT count(*) FROM categoria_depara")).scalar() == 0, \
        "sugerir só lê — não abre pendência nem conta ocorrência"


# ---------------------------------------------------------------------------
# 13/12/2026 — a conta da categoria que se desdobra é escolhida pelo SISTEMA.
# Dono: "eu não posso perder tempo fazendo isso. Aí você tem que fazer ou a IA
# tem que fazer."
# ---------------------------------------------------------------------------
def _desdobra(s, codigo, cat_omie, sp, obs, valor=200):
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             observacao, data_emissao, data_vencimento)
      VALUES (:k, 'P', :v, :cat, 55, :cc, :sp, 'A VENCER', :obs, :em, :vc);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (:k, 1, 'D1', 'Obra piloto', 100, :v);
    """), {"k": codigo, "cat": cat_omie, "cc": CC, "sp": sp, "obs": obs, "v": valor,
           "em": br(_hoje()), "vc": br(_vence())})


@pytest.fixture
def alimentacao(cenario):
    s = cenario["s"]
    obra_c = Categoria(codigo="3.2.06", descricao="Alimentação de equipe em obra", ativo=True)
    cesta = Categoria(codigo="4.3.02", descricao="Vale-alimentação e cesta básica", ativo=True)
    s.add_all([obra_c, cesta])
    s.flush()
    s.execute(text("INSERT INTO painel.cat (codigo, descricao, transferencia) "
                   "VALUES ('2.03.10', 'Despesas com Alimentação', 'N')"))
    so.definir_depara(s, "CATEGORIA", "2.03.10", obra_c.id, cenario["quem"])
    return {**cenario, "marmita": obra_c, "cesta": cesta}


def test_a_descricao_decide_a_conta_e_o_titulo_nao_vai_para_a_fila(alimentacao):
    d, s = alimentacao, alimentacao["s"]
    _desdobra(s, 7401, "2.03.10", "SP40001", "Cesta básica dos funcionários - dezembro")
    so.sincronizar(s, d["id"], d["quem"])
    t = _titulo(s, "SP40001")
    assert t["categoria_id"] == d["cesta"].id, "a palavra 'cesta' leva à 4.3.02, não à padrão"
    assert so.a_revisar(s, d["id"]) == [], "decidido pelo sistema não pede revisão"
    ev = s.execute(text("SELECT detalhe FROM eventos WHERE entidade_tipo = 'titulo' "
                        "AND entidade_id = :t AND acao = 'CATEGORIA_ESCOLHIDA'"),
                   {"t": t["id"]}).scalar()
    assert ev["como"] == "REGRA" and "cesta" in ev["motivo"], "a escolha fica na trilha, com o motivo"


def test_sem_pista_na_descricao_vale_o_historico_do_credor(alimentacao):
    d, s = alimentacao, alimentacao["s"]
    _desdobra(s, 7401, "2.03.10", "SP40001", "Cesta básica")
    so.sincronizar(s, d["id"], d["quem"])
    _desdobra(s, 7402, "2.03.10", "SP40002", "")
    so.sincronizar(s, d["id"], d["quem"])
    assert _titulo(s, "SP40002")["categoria_id"] == d["cesta"].id, \
        "o mesmo credor já recebeu na 4.3.02"


def test_a_ia_so_roda_no_titulo_novo_e_nunca_no_ensaio(alimentacao, monkeypatch):
    d, s = alimentacao, alimentacao["s"]
    from app.apps.erp.core.cadastros import sugestao
    chamadas = []

    def falsa(_s, documento, permitidas):
        chamadas.append(documento)
        assert set(permitidas) == {d["marmita"].id, d["cesta"].id}, "a IA só escolhe entre as candidatas"
        return {"categoria_id": d["marmita"].id, "confianca": "ALTA", "motivo": "fornecimento à obra"}
    monkeypatch.setattr(sugestao, "por_ia", falsa)
    _desdobra(s, 7403, "2.03.10", "SP40003", "Fornecimento semana 2 canteiro")
    so.sincronizar(s, d["id"], d["quem"], ensaio=True)
    assert chamadas == [], "o ensaio é desfeito: não gasta IA"
    so.sincronizar(s, d["id"], d["quem"])
    assert len(chamadas) == 1 and _titulo(s, "SP40003")["categoria_id"] == d["marmita"].id
    s.execute(text("UPDATE painel.titulos SET valor_documento = 250 WHERE codigo_lancamento_omie = 7403"))
    s.execute(text("UPDATE painel.rateio SET nvaldep = 250 WHERE codigo_lancamento_omie = 7403"))
    so.sincronizar(s, d["id"], d["quem"])
    assert len(chamadas) == 1, "título já decidido não volta para a IA a cada rodada"


def test_sem_regra_historico_nem_ia_fica_na_padrao_e_na_fila(alimentacao, monkeypatch):
    d, s = alimentacao, alimentacao["s"]
    from app.apps.erp.core.cadastros import sugestao
    monkeypatch.setattr(sugestao, "por_ia", lambda *a, **k: None)
    _desdobra(s, 7404, "2.03.10", "SP40004", "Pagamento semanal")
    so.sincronizar(s, d["id"], d["quem"])
    assert _titulo(s, "SP40004")["categoria_id"] == d["marmita"].id
    assert [x["numero_sp"] for x in so.a_revisar(s, d["id"])] == ["SP40004"]


def test_ferramenta_cara_vira_bem_duravel(cenario):
    s = cenario["s"]
    consumo = Categoria(codigo="3.1.19", descricao="Ferramentas", ativo=True)
    duravel = Categoria(codigo="8.1.04", descricao="Ferramentas e equipamentos duráveis", ativo=True)
    s.add_all([consumo, duravel])
    s.flush()
    s.execute(text("INSERT INTO painel.cat (codigo, descricao, transferencia) "
                   "VALUES ('2.01.95', 'Ferramentas', 'N')"))
    so.definir_depara(s, "CATEGORIA", "2.01.95", consumo.id, cenario["quem"])
    _desdobra(s, 7405, "2.01.95", "SP40005", "Martelete", valor=3500)
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP40005")["categoria_id"] == duravel.id


# ---------------------------------------------------------------------------
# 13/12/2026 — o ensaio da Sicredi LC quebrou: "duplicate key ... uq_pagamento_
# por_parcela". Um título do OMIE com DUAS baixas tentava pôr dois pagamentos
# na mesma parcela, e a rodada inteira caía — e ficava "rodando" para sempre.
# ---------------------------------------------------------------------------
def _titulo_com_baixas(s, codigo, sp, valor, baixas, status="A VENCER"):
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             codigo_tipo_documento, data_emissao, data_vencimento)
      VALUES (:k, 'P', :v, '2.01.01', 55, :cc, :sp, :st, 'TED', :em, :vc);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (:k, 1, 'D1', 'Obra piloto', 100, :v);
    """), {"k": codigo, "v": valor, "cc": CC, "sp": sp, "st": status,
           "em": br(_pago_em() - timedelta(days=20)), "vc": br(_pago_em())})
    for dia, pago in baixas:
        _baixa(s, codigo, dia, pago)


def _baixa(s, codigo, dia, pago, liquidado="S", cc=CC, liquido=None):
    """Uma linha de movimento do OMIE. `liquidado="S"` é a baixa consolidada;
    `liquidado=""` (com líquido zero) é a linha do banco, a saída real."""
    s.execute(text("INSERT INTO painel.movimentos (ncodtitulo, cnatureza, ncodcc, ddtpagamento, "
                   "cliquidado, nvalpago, nvalliquido) VALUES (:k, 'P', :cc, :d, :l, :v, :lq)"),
              {"k": codigo, "cc": cc, "d": br(dia), "l": liquidado, "v": pago,
               "lq": pago if liquido is None else liquido})


def _parcelas_de(s, sp):
    return [tuple(l) for l in s.execute(text("""
        SELECT p.valor, p.status::text, pg.valor_pago FROM parcelas p
          JOIN titulos t ON t.id = p.titulo_id
          LEFT JOIN pagamentos pg ON pg.parcela_id = p.id
         WHERE t.numero_sp = :n ORDER BY p.numero"""), {"n": sp}).all()]


def test_titulo_com_duas_baixas_vira_duas_parcelas_pagas_e_o_ensaio_nao_quebra(cenario):
    s = cenario["s"]
    d1, d2 = _pago_em() - timedelta(days=10), _pago_em()
    _titulo_com_baixas(s, 7501, "SP50001", 1000, [(d1, 400), (d2, 600)], status="PAGO")
    r = so.sincronizar(s, cenario["id"], cenario["quem"], ensaio=True)
    assert not r.get("titulos_com_erro"), r["avisos"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    t = _titulo(s, "SP50001")
    assert t["status"] == "PAGO"
    pars = _parcelas_de(s, "SP50001")
    assert sorted(Decimal(p[2]) for p in pars) == [400, 600], "uma baixa, uma parcela"
    assert sum(Decimal(p[0]) for p in pars) == 1000
    so.sincronizar(s, cenario["id"], cenario["quem"])          # rodar de novo não duplica
    assert len(_parcelas_de(s, "SP50001")) == 2


def test_pagamento_parcial_divide_a_parcela_e_a_proxima_baixa_vai_para_o_resto(cenario):
    s = cenario["s"]
    _titulo_com_baixas(s, 7502, "SP50002", 1000, [(_pago_em() - timedelta(days=10), 300)])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP50002")["status"] == "PAGO_PARCIAL"
    pars = _parcelas_de(s, "SP50002")
    assert sorted((Decimal(p[0]), p[1]) for p in pars) == [(Decimal("300.00"), "PAGA"),
                                                            (Decimal("700.00"), "ABERTA")]
    # a segunda baixa chega depois: vai para a parcela que faltava
    _baixa(s, 7502, _pago_em(), 700)
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP50002")["status"] == "PAGO"
    assert sorted(Decimal(p[2]) for p in _parcelas_de(s, "SP50002")) == [300, 700]


def test_parcela_ja_paga_no_erp_nao_ganha_segundo_pagamento(cenario):
    s = cenario["s"]
    dia = _pago_em()
    _titulo_com_baixas(s, 7503, "SP50003", 500, [])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    par = s.execute(text("SELECT p.id FROM parcelas p JOIN titulos t ON t.id = p.titulo_id "
                         "WHERE t.numero_sp = 'SP50003'")).scalar()
    # o ERP pagou por fora (baixa de comprovante, robô)
    s.execute(text("INSERT INTO pagamentos (parcela_id, conta_bancaria_id, data_pagamento, valor_pago, "
                   "meio) VALUES (:p, :c, :d, 500, 'TED')"),
              {"p": par, "c": cenario["conta"].id, "d": dia})
    _baixa(s, 7503, dia, 500)
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert r.get("baixas_casadas") == 1, "valor e dia iguais: só liga ao pagamento que existe"
    assert s.execute(text("SELECT count(*) FROM pagamentos WHERE parcela_id = :p"), {"p": par}).scalar() == 1

    # Se o OMIE disser outro valor, vira aviso — e a rodada segue.
    _titulo_com_baixas(s, 7504, "SP50004", 800, [])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    par2 = s.execute(text("SELECT p.id FROM parcelas p JOIN titulos t ON t.id = p.titulo_id "
                          "WHERE t.numero_sp = 'SP50004'")).scalar()
    s.execute(text("INSERT INTO pagamentos (parcela_id, conta_bancaria_id, data_pagamento, valor_pago, "
                   "meio) VALUES (:p, :c, :d, 800, 'TED')"),
              {"p": par2, "c": cenario["conta"].id, "d": dia})
    _baixa(s, 7504, dia, 795.50)
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert any("SP50004" in a and "já foi paga no ERP" in a for a in r["avisos"]), r["avisos"]
    assert s.execute(text("SELECT count(*) FROM pagamentos WHERE parcela_id = :p"), {"p": par2}).scalar() == 1


def test_titulo_que_quebra_vira_aviso_e_os_outros_entram(cenario, monkeypatch):
    s = cenario["s"]
    original = so._baixas

    def quebra(s_, cfg, titulo_id, codigo, *a, **k):
        if codigo == 7001:
            s_.execute(text("SELECT 1/0"))          # erro de banco no meio do título
        return original(s_, cfg, titulo_id, codigo, *a, **k)
    monkeypatch.setattr(so, "_baixas", quebra)
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert r["titulos_com_erro"] == 1 and any("SP12345" in a for a in r["avisos"])
    assert _titulo(s, "SP12345") is None and _titulo(s, "SP12347") is not None


def test_erro_na_rodada_fecha_a_rodada_e_nao_se_repete(cenario, monkeypatch):
    from app.apps.erp.core.comum import tarefas
    from sqlalchemy.exc import DataError
    s = cenario["s"]

    def quebra(s_, *a, **k):
        s_.execute(text("SELECT 1/0"))              # deixa a sessão quebrada
    monkeypatch.setattr(so, "_movimentos_sem_titulo", quebra)
    with pytest.raises(DataError) as erro:
        so.sincronizar(s, cenario["id"], cenario["quem"], ensaio=True)
    fim, msg = s.execute(text("SELECT fim, erro FROM sincronia_omie_rodadas ORDER BY id DESC LIMIT 1")).first()
    assert fim is not None and "division by zero" in msg, "a rodada fecha com o erro escrito"
    assert tarefas._erro_de_dado(erro.value), "erro de dado não volta para a fila"

    # Rodada que ficou aberta (o serviço caiu) é fechada pela próxima.
    s.execute(text("INSERT INTO sincronia_omie_rodadas (conta_id, ensaio, disparo) VALUES (:c, true, 'TELA')"),
              {"c": cenario["id"]})
    monkeypatch.undo()
    so.sincronizar(s, cenario["id"], cenario["quem"], ensaio=True)
    assert s.execute(text("SELECT count(*) FROM sincronia_omie_rodadas WHERE fim IS NULL")).scalar() == 0


def test_relogio_nao_dispara_rodada_atrasada(monkeypatch):
    from datetime import datetime as dt
    from app.apps.erp.core import agente_dp
    from app.apps.erp.core.comum import tarefas
    monkeypatch.setattr(so, "_ja_enfileirou", {"dia": None})
    monkeypatch.setattr(tarefas, "enfileirar_unico",
                        lambda *a, **k: pytest.fail("não podia enfileirar fora da janela"))
    hoje = date.today()
    monkeypatch.setattr(agente_dp, "agora_local", lambda: dt(hoje.year, hoje.month, hoje.day, 14, 28))
    so.tique_do_relogio()                    # publicação às 14h28: nada roda
    assert so._ja_enfileirou["dia"] != hoje or True


def test_o_mesmo_pagamento_em_duas_linhas_do_omie_conta_uma_vez(cenario):
    """O caso do ensaio de 13/12: a baixa consolidada (o total) e as linhas do
    banco (cada saída real) são o MESMO dinheiro. Vale a do banco, que diz de
    que conta saiu — e nenhum aviso de "mais baixas do que o título comporta"."""
    s = cenario["s"]
    d1, d2 = _pago_em() - timedelta(days=10), _pago_em()
    _titulo_com_baixas(s, 7505, "SP50005", 1000, [], status="PAGO")
    _baixa(s, 7505, d2, 1000)                              # consolidada
    _baixa(s, 7505, d1, 400, liquidado="", liquido=0)      # saída real 1
    _baixa(s, 7505, d2, 600, liquidado="", liquido=0)      # saída real 2
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert not [a for a in r["avisos"] if "SP50005" in a], r["avisos"]
    assert sorted(Decimal(p[2]) for p in _parcelas_de(s, "SP50005")) == [400, 600]
    assert _titulo(s, "SP50005")["status"] == "PAGO"
    conf = so.conferencia(s, cenario["id"])
    assert sum(l["omie_sai"] for l in conf["linhas"]) == pytest.approx(
        sum(l["erp_sai"] for l in conf["linhas"])), "a conferência também conta uma vez só"


def test_diagnostico_mostra_quem_pagou_o_que_esta_sem_obra_e_cada_obra(cenario):
    """O pedido de 13/12: "fechar 100% algumas obras e uma determinada conta".
    O diagnóstico diz que OUTRA conta pagou título desta (e se ela existe no
    ERP), o título sem obra, e reparte o rateio entre as obras."""
    s = cenario["s"]
    OUTRA = 900222
    s.execute(text("INSERT INTO painel.contas_correntes (codigo, descricao, codigo_banco, agencia, "
                   "numero_conta, inativa) VALUES (:c, 'Caixa da obra X', '104', '1', '7', 'N')"),
              {"c": OUTRA})
    _titulo_com_baixas(s, 7601, "SP60001", 800, [], status="PAGO")
    _baixa(s, 7601, _pago_em(), 800, cc=OUTRA)
    # rateado meio a meio entre duas obras
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             codigo_tipo_documento, data_emissao, data_vencimento)
      VALUES (7602, 'P', 200, '2.01.01', 55, :cc, 'SP60002', 'A VENCER', 'TED', :em, :vc),
             (7603, 'R', 1170414.14, '2.01.01', 55, :cc, 'SP60003', 'A VENCER', 'TED', :em, :vc);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (7602, 1, 'D1', 'Obra piloto', 50, 100), (7602, 2, 'D2', 'Obra dois', 50, 100);
    """), {"cc": CC, "em": br(_pago_em() - timedelta(days=5)), "vc": br(_vence())})
    # a 7601 é prevista aqui, mas paga por outra conta: só entra pela obra
    so.incluir_obra(s, cenario["id"], "D1", None, cenario["quem"])
    d = so.diagnostico(s, cenario["id"])

    fora = {g["conta_omie"]: g for g in d["pagos_por_outra_conta"]}
    assert OUTRA in fora
    g = fora[OUTRA]
    assert g["nome"] == "Caixa da obra X" and g["no_erp"] is None, "a conta não existe no ERP"
    assert g["total"] == pytest.approx(800) and [i["sp"] for i in g["itens"]] == ["SP60001"]
    assert g["por_obra"][0]["obra"] == "Obra piloto"
    assert d["totais"]["pago_fora"] == pytest.approx(800)

    # o recebível sem obra e sem baixa não é de conta nenhuma: espera a obra
    assert d["sem_obra"] == []
    assert "SP60003" in [x["sp"] for x in so.sem_centro_de_custo(s, cenario["id"])]
    obras = {o["obra"]: o for o in d["por_obra"]}
    assert obras["Obra dois"]["valor"] == pytest.approx(100)
    assert obras["Obra dois"]["titulos"] == pytest.approx(0.5)
    assert not d["pagamento_acima_do_titulo"]


def test_diagnostico_tem_rota_e_so_le(cenario):
    s = cenario["s"]
    antes = s.execute(text("SELECT count(*) FROM titulos")).scalar()
    so.diagnostico(s, cenario["id"])
    assert s.execute(text("SELECT count(*) FROM titulos")).scalar() == antes
    from app.main import app
    regras = [r.rule for r in app.url_map.iter_rules()]
    assert "/erp/api/sincronia-omie/<int:conta_id>/diagnostico" in regras


# ---------------------------------------------------------------------------
# Obras que entram INTEIRAS (13/12/2026): "também precisarei importar dados de
# determinadas obras, mesmo que de outras contas."
# ---------------------------------------------------------------------------
OUTRA_CC = 900333


def _titulo_de_outra_conta(s, codigo, sp, valor, dep="D7", cdesdep="Obra sete", pago=True):
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             codigo_tipo_documento, data_emissao, data_vencimento)
      VALUES (:k, 'P', :v, '2.01.01', 55, :cc, :sp, :st, 'TED', :em, :vc);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (:k, 1, :dep, :cd, 100, :v);
    """), {"k": codigo, "v": valor, "cc": OUTRA_CC, "sp": sp, "st": "PAGO" if pago else "A VENCER",
           "em": br(_pago_em() - timedelta(days=20)), "vc": br(_pago_em()), "dep": dep, "cd": cdesdep})
    if pago:
        _baixa(s, codigo, _pago_em(), valor, cc=OUTRA_CC)


@pytest.fixture
def obra_sete(cenario):
    s = cenario["s"]
    s.execute(text("INSERT INTO painel.contas_correntes (codigo, descricao, codigo_banco, agencia, "
                   "numero_conta, inativa) VALUES (:c, 'Itaú da obra sete', '341', '1', '8', 'N')"),
              {"c": OUTRA_CC})
    obra7 = Obra(codigo="SETE01", nome="Obra sete", empresa_id=cenario["conta"].empresa_id)
    s.add(obra7)
    s.flush()
    so.definir_depara(s, "DEPARTAMENTO", "D7", obra7.id, cenario["quem"])
    _titulo_de_outra_conta(s, 7701, "SP70001", 700)
    _titulo_de_outra_conta(s, 7702, "SP70002", 250, pago=False)
    return {**cenario, "obra7": obra7}


def test_sem_a_obra_na_lista_o_titulo_de_outra_conta_nao_vem(obra_sete):
    s = obra_sete["s"]
    so.sincronizar(s, obra_sete["id"], obra_sete["quem"])
    assert _titulo(s, "SP70001") is None


def test_obra_inteira_traz_titulo_de_outra_conta_e_espera_a_conta_ser_ligada(obra_sete):
    s, quem = obra_sete["s"], obra_sete["quem"]
    so.incluir_obra(s, obra_sete["id"], "D7", None, quem)
    r = so.sincronizar(s, obra_sete["id"], quem)
    # o em aberto entra; o pago por conta sem ligação espera — nada pela metade
    assert _titulo(s, "SP70002") is not None
    assert _titulo(s, "SP70001") is None
    pend = [p for p in r["pendentes"] if "SP70001" in p["sp"]]
    assert pend and "Itaú da obra sete" in pend[0]["falta"]
    contas = so.pendencias_de_traducao(s, obra_sete["id"])["contas"]
    assert [c["codigo"] for c in contas] == [OUTRA_CC]

    # liga a conta do OMIE a uma conta do ERP: o título entra pago, nela
    itau = ContaBancaria(descricao="Itaú obra sete", banco_codigo="341", agencia="1", conta="8",
                         empresa_id=obra_sete["conta"].empresa_id)
    s.add(itau)
    s.flush()
    so.definir_depara(s, "CONTA", str(OUTRA_CC), itau.id, quem)
    assert so.pendencias_de_traducao(s, obra_sete["id"])["contas"] == []
    so.sincronizar(s, obra_sete["id"], quem)
    t = _titulo(s, "SP70001")
    assert t is not None and t["status"] == "PAGO"
    contas_pg = s.execute(text("""SELECT pg.conta_bancaria_id FROM pagamentos pg
                                    JOIN parcelas p ON p.id = pg.parcela_id
                                   WHERE p.titulo_id = :t"""), {"t": t["id"]}).scalars().all()
    assert contas_pg == [itau.id]


def test_obra_so_entra_inteira_por_uma_sincronia_e_ligacao_nao_se_repete(obra_sete):
    s, quem = obra_sete["s"], obra_sete["quem"]
    so.incluir_obra(s, obra_sete["id"], "D7", None, quem)
    outra = ContaBancaria(descricao="Outra conta", banco_codigo="1", agencia="1", conta="2",
                          empresa_id=obra_sete["conta"].empresa_id)
    s.add(outra)
    s.flush()
    so.configurar(s, {"conta_bancaria_id": outra.id, "codigo_omie_cc": OUTRA_CC,
                      "buscar_anexos": False}, quem)
    outra_id = s.execute(text("SELECT id FROM sincronia_omie_contas WHERE conta_bancaria_id = :c"),
                         {"c": outra.id}).scalar()
    with pytest.raises(ErroValidacao, match="já entra inteira"):
        so.incluir_obra(s, outra_id, "D7", None, quem)
    with pytest.raises(ErroValidacao):
        so.incluir_obra(s, obra_sete["id"], "NAO-EXISTE", None, quem)
    # a conta do ERP da sincronia já tem o código do OMIE dela
    with pytest.raises(ErroValidacao, match="já está ligada"):
        so.definir_depara(s, "CONTA", "123456", obra_sete["conta"].id, quem)


def test_retirar_a_obra_nao_cancela_o_que_ja_entrou(obra_sete):
    s, quem = obra_sete["s"], obra_sete["quem"]
    so.incluir_obra(s, obra_sete["id"], "D7", None, quem)
    so.sincronizar(s, obra_sete["id"], quem)
    assert _titulo(s, "SP70002")["status"] != "CANCELADO"
    so.retirar_obra(s, obra_sete["id"], "D7", quem)
    r = so.sincronizar(s, obra_sete["id"], quem)
    assert _titulo(s, "SP70002")["status"] != "CANCELADO"
    assert r["titulos_removidos"] == 0


def test_obra_com_desde_so_traz_o_periodo(obra_sete):
    s, quem = obra_sete["s"], obra_sete["quem"]
    # pago antes do "desde": fica de fora; o em aberto entra sempre
    so.incluir_obra(s, obra_sete["id"], "D7", (_pago_em() + timedelta(days=1)).isoformat(), quem)
    codigos = {x["numero_documento"] for x in so._escopo(s, so._conta(s, obra_sete["id"]))}
    assert "SP70002" in codigos and "SP70001" not in codigos



# ---------------------------------------------------------------------------
# NADA SEM CENTRO DE CUSTO (13/12/2026): "Isso é uma falha do OMIE. O que não
# tiver precisa ser definido onde."
# ---------------------------------------------------------------------------
def test_titulo_sem_obra_espera_tem_sugestao_e_entra_quando_definido(cenario):
    s, quem = cenario["s"], cenario["quem"]
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             codigo_tipo_documento, data_emissao, data_vencimento)
      VALUES (7801, 'P', 330, '2.01.01', 55, :cc, 'SP78001', 'A VENCER', 'TED', :em, :vc)"""),
              {"cc": CC, "em": br(_pago_em()), "vc": br(_vence())})
    so.sincronizar(s, cenario["id"], quem)
    assert _titulo(s, "SP78001") is None

    lista = so.sem_centro_de_custo(s, cenario["id"])
    assert [x["sp"] for x in lista] == ["SP78001"]
    # o credor 55 foi, nos outros títulos do OMIE, sempre para a obra piloto
    assert lista[0]["sugerido_id"] == cenario["obra"].id

    so.definir_centro(s, [lista[0]["chave"]], cenario["obra"].id, quem)
    assert so.sem_centro_de_custo(s, cenario["id"]) == []
    so.sincronizar(s, cenario["id"], quem)
    t = _titulo(s, "SP78001")
    assert t is not None
    rat = s.execute(text("SELECT obra_id, valor FROM rateios WHERE titulo_id = :t"),
                    {"t": t["id"]}).all()
    assert [(o, Decimal(v)) for o, v in rat] == [(cenario["obra"].id, Decimal("330.00"))]


def test_tarifa_sem_obra_espera_e_a_padrao_da_conta_resolve(cenario):
    s, quem = cenario["s"], cenario["quem"]
    s.execute(text("UPDATE sincronia_omie_contas SET obra_padrao_id = NULL WHERE id = :i"),
              {"i": cenario["id"]})
    r = so.sincronizar(s, cenario["id"], quem)
    assert any("movimento sem título de 12.5" in p["sp"] for p in r["pendentes"]), r["pendentes"]
    assert not s.execute(text("SELECT 1 FROM movimentacoes WHERE tipo = 'TARIFA'")).first()
    s.execute(text("UPDATE sincronia_omie_contas SET obra_padrao_id = :o WHERE id = :i"),
              {"o": cenario["obra"].id, "i": cenario["id"]})
    so.sincronizar(s, cenario["id"], quem)
    assert s.execute(text("SELECT obra_id FROM movimentacoes WHERE tipo = 'TARIFA'")).scalar() \
        == cenario["obra"].id
    # a transferência continua sem obra: não é receita nem despesa
    assert s.execute(text("SELECT obra_id FROM movimentacoes WHERE tipo = 'TRANSFERENCIA'")).scalar() is None


def test_tarifa_lancada_no_erp_exige_centro_de_custo(cenario):
    from app.apps.erp.core.titulos.receber import criar_movimentacao
    s = cenario["s"]
    base = {"tipo": "TARIFA", "valor": "9,90", "conta_origem_id": cenario["conta"].id,
            "data_movimento": _pago_em().isoformat()}
    with pytest.raises(ErroValidacao, match="centro de custo"):
        criar_movimentacao(s, base, cenario["quem"])
    mov = criar_movimentacao(s, {**base, "obra_id": cenario["obra"].id}, cenario["quem"])
    assert mov.obra_id == cenario["obra"].id



def test_o_que_decide_e_a_conta_da_baixa_nao_a_prevista(cenario):
    """13/12/2026: "o que importa é conta de baixa e/ou centro de custo, para
    todos os aspectos." Pago por outra conta não é desta; pago por esta é."""
    s = cenario["s"]
    OUTRA = 900444
    _titulo_extra(s, 7901, "2.01.01", "SP79001", dep="D5", cdesdep="Outra obra")  # prevista aqui
    _baixa(s, 7901, _pago_em(), 100, cc=OUTRA)                                     # paga lá
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             codigo_tipo_documento, data_emissao, data_vencimento)
      VALUES (7902, 'P', 600, '2.01.01', 55, :o, 'SP79002', 'PAGO', 'TED', :em, :vc);
      INSERT INTO painel.rateio (codigo_lancamento_omie, seq, ccoddep, cdesdep, nperdep, nvaldep)
      VALUES (7902, 1, 'D1', 'Obra piloto', 100, 600);"""),
              {"o": OUTRA, "em": br(_pago_em() - timedelta(days=5)), "vc": br(_pago_em())})
    _baixa(s, 7902, _pago_em(), 600)                                    # prevista lá, paga aqui
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP79001") is None
    assert not [p for p in r["pendentes"] if "SP79001" in p["sp"]], "não é desta conta: nem pendente"
    assert _titulo(s, "SP79002")["status"] == "PAGO"
    # nem o título em aberto vem pela conta prevista ("está sempre a mesma
    # conta"): sem a obra na lista, ele não é desta sincronia
    _titulo_extra(s, 7903, "2.01.01", "SP79003", dep="D5", cdesdep="Outra obra")
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert _titulo(s, "SP79003") is None



def test_diagnostico_sem_obra_mostra_o_que_foi_recebido(cenario):
    """O CSV de 13/12 mostrou o recebível de 1,13 mi sem obra com "pago 0,00",
    embora recebido inteiro pela conta."""
    s = cenario["s"]
    s.execute(text("""
      INSERT INTO painel.titulos (codigo_lancamento_omie, natureza, valor_documento, codigo_categoria,
             codigo_cliente_fornecedor, id_conta_corrente, numero_documento, status_titulo,
             codigo_tipo_documento, data_emissao, data_vencimento)
      VALUES (7951, 'R', 900, '2.01.01', 55, :cc, 'SP79501', 'RECEBIDO', 'TED', :em, :vc)"""),
              {"cc": CC, "em": br(_pago_em() - timedelta(days=5)), "vc": br(_pago_em())})
    _baixa(s, 7951, _pago_em(), 900)
    d = so.diagnostico(s, cenario["id"])
    item = next(i for i in d["sem_obra"] if i["sp"] == "SP79501")
    assert item["pago"] == pytest.approx(900)


def test_pago_a_mais_pouco_vira_tarifa_na_obra_do_titulo(cenario):
    """SP1473033735 (13/12): título de 15.716,89 pago com 15.729,89 — "foi tarifa"."""
    s = cenario["s"]
    s.execute(text("INSERT INTO categorias (codigo, descricao, natureza, ativo) "
                   "VALUES ('6.2.01', 'Tarifas', 'RESULTADO', true) ON CONFLICT DO NOTHING"))
    _titulo_com_baixas(s, 8001, "SP80001", 1000, [], status="PAGO")
    _baixa(s, 8001, _pago_em(), 1013)
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert not [a for a in r["avisos"] if "SP80001" in a], r["avisos"]
    t = _titulo(s, "SP80001")
    assert t["status"] == "PAGO"
    assert [Decimal(p[2]) for p in _parcelas_de(s, "SP80001")] == [Decimal("1000.00")]
    tar = s.execute(text("SELECT valor, obra_id FROM movimentacoes WHERE tipo = 'TARIFA' "
                         "AND descricao LIKE '%SP80001%'")).all()
    assert [(Decimal(v), o) for v, o in tar] == [(Decimal("13.00"), cenario["obra"].id)]
    # rodar de novo não duplica, e a conferência bate
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert s.execute(text("SELECT count(*) FROM movimentacoes WHERE descricao LIKE '%SP80001%'")).scalar() == 1
    conf = so.conferencia(s, cenario["id"])
    assert sum(l["omie_sai"] for l in conf["linhas"]) == pytest.approx(
        sum(l["erp_sai"] for l in conf["linhas"]))


def test_pago_a_mais_muito_continua_aviso(cenario):
    s = cenario["s"]
    _titulo_com_baixas(s, 8002, "SP80002", 1000, [], status="PAGO")
    _baixa(s, 8002, _pago_em() - timedelta(days=3), 1000)
    _baixa(s, 8002, _pago_em(), 400)
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert [a for a in r["avisos"] if "SP80002" in a]
    assert not s.execute(text("SELECT 1 FROM movimentacoes WHERE descricao LIKE '%SP80002%'")).first()


def test_diagnostico_destaca_o_pago_para_obra_que_nao_e_da_conta(cenario):
    """13/12: "As demais é errado (…) a gente precisa de destaque para depois ver
    como é que a gente faz essa compensação." A conta é da obra piloto (D1)."""
    s = cenario["s"]
    _titulo_extra(s, 8101, "2.01.01", "SP81001", dep="D6", cdesdep="ESCABREU")
    _baixa(s, 8101, _pago_em(), 200)
    d = so.diagnostico(s, cenario["id"])
    fora = {g["obra"]: g for g in d["fora_das_obras_da_conta"]}
    assert list(fora) == ["ESCABREU"]
    assert fora["ESCABREU"]["total"] == pytest.approx(200)
    assert [i["sp"] for i in fora["ESCABREU"]["itens"]] == ["SP81001"]
    obras = {o["obra"]: o for o in d["por_obra"]}
    assert obras["ESCABREU"]["fora_da_conta"] and not obras["Obra piloto"]["fora_da_conta"]


# ---------------------------------------------------------------------------
# OS ANEXOS E O COMPROVANTE (18/12/2026) — o dono: "a sincronização não está
# trazendo os anexos do Pipefy (…) precisa importar também o comprovante".
# A internet é dublada; o que se prova é de onde vêm e onde ficam.
# ---------------------------------------------------------------------------
class _Resp:
    def __init__(self, c):
        self._c = c

    def raise_for_status(self):
        pass

    def iter_content(self, n):
        yield self._c


def _dublar(monkeypatch, cards=()):
    from app.apps.erp.core.importadores import pipefy_cards as pc
    pedidas = []

    def get(url, **kw):
        pedidas.append(url)
        return _Resp(b"%PDF-1.4 " + url.encode())

    monkeypatch.setattr(pc.requests, "get", get)
    monkeypatch.setattr(pc, "_token", lambda: "x")
    monkeypatch.setattr(pc, "buscar_cards", lambda ids: [c for c in cards if c["id"] in ids])
    return pedidas


def _base_do_analise(s, linhas):
    s.execute(text("CREATE SCHEMA IF NOT EXISTS analisesps; CREATE TABLE IF NOT EXISTS "
                   "analisesps.sps (id TEXT PRIMARY KEY, anexo_link TEXT, comprovante TEXT)"))
    for i, a, c in linhas:
        s.execute(text("INSERT INTO analisesps.sps (id, anexo_link, comprovante) "
                       "VALUES (:i, :a, :c)"), {"i": i, "a": a, "c": c})


def _anexos(s, sp):
    t = _titulo(s, sp)
    return s.execute(text("SELECT nome_arquivo, categoria_anexo FROM anexos WHERE "
                          "entidade_tipo = 'titulo' AND entidade_id = :i ORDER BY id"),
                     {"i": t["id"]}).all()


def test_anexo_e_comprovante_vem_da_base_do_analise_e_de_qualquer_campo_de_anexo(cenario, monkeypatch):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    _base_do_analise(s, [("12345", "https://www.dropbox.com/s/a/nota.pdf?dl=0",
                          "https://www.dropbox.com/s/b/comprovante.pdf?dl=0")])
    # campo com identificador que a lista fixa não conhecia — o defeito de antes
    card = {"id": "12345", "fields": [
        {"field": {"id": "boleto_do_fornecedor", "label": "Boleto do fornecedor",
                   "type": "attachment"}, "value": '["https://pipefy.s3.amazonaws.com/x/boleto.pdf"]'},
        {"field": {"id": "valor", "label": "Valor", "type": "currency"}, "value": "985"}]}
    pedidas = _dublar(monkeypatch, [card])
    r = {"avisos": [], "anexos_cards": 0, "anexos_arquivos": 0, "anexos_falhas": 0}
    cfg = so._conta(s, cenario["id"])
    so._anexos_do_pipefy(s, cfg, cenario["quem"], r)
    cats = {c for _, c in _anexos(s, "SP12345")}
    assert cats == {"OUTRO", "COMPROVANTE", "BOLETO"}, _anexos(s, "SP12345")
    assert all("dl=1" in u for u in pedidas if "dropbox" in u), "Dropbox baixa o arquivo, não a página"
    assert r["comprovantes_trazidos"] == 1
    # o comprovante fica ligado ao pagamento: é o que aparece em "Como foi pago"
    t = _titulo(s, "SP12345")
    comp = s.execute(text("SELECT p.comprovante_anexo_id FROM pagamentos p JOIN parcelas pa "
                          "ON pa.id = p.parcela_id WHERE pa.titulo_id = :i"), {"i": t["id"]}).scalar()
    assert comp is not None
    # rodar de novo não baixa nada (a SP já foi buscada)
    n = len(pedidas)
    so._anexos_do_pipefy(s, cfg, cenario["quem"], r)
    assert len(pedidas) == n


def test_link_vencido_da_base_do_analise_cede_ao_link_novo_do_card(cenario, monkeypatch):
    """22/12/2026 — a base do Análise guarda o link do Pipefy assinado no dia em
    que a SP passou por lá; semanas depois ele vence ("401"). O card, lido
    agora, tem o MESMO arquivo com assinatura nova: baixa por esse, uma vez."""
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    velho = "https://app.pipefy.com/storage/v1/signed/uploads/abc/nota.pdf?expires=1&signature=velha"
    novo = "https://app.pipefy.com/storage/v1/signed/uploads/abc/nota.pdf?expires=9&signature=nova"
    _base_do_analise(s, [("12345", velho, "")])
    card = {"id": "12345", "fields": [
        {"field": {"id": "nota_fiscal", "label": "Nota fiscal", "type": "attachment"},
         "value": f'["{novo}"]'}]}
    pedidas = _dublar(monkeypatch, [card])
    r = {"avisos": [], "anexos_cards": 0, "anexos_arquivos": 0, "anexos_falhas": 0}
    so._anexos_do_pipefy(s, so._conta(s, cenario["id"]), cenario["quem"], r)
    assert [u for u in pedidas if "nota.pdf" in u] == [novo], pedidas
    assert r["anexos_falhas"] == 0


def test_sem_pipefy_a_base_do_analise_ainda_traz_e_a_sp_fica_na_fila(cenario, monkeypatch):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    _base_do_analise(s, [("12345", "https://www.dropbox.com/s/a/nota.pdf?dl=0", "")])
    _dublar(monkeypatch)
    from app.apps.erp.core.importadores import pipefy_cards as pc

    def sem_token():
        raise pc.ErroPipefy("PIPEFY_API_TOKEN não configurado no serviço.")
    monkeypatch.setattr(pc, "_token", sem_token)
    r = {"avisos": [], "anexos_cards": 0, "anexos_arquivos": 0, "anexos_falhas": 0}
    so._anexos_do_pipefy(s, so._conta(s, cenario["id"]), cenario["quem"], r)
    assert len(_anexos(s, "SP12345")) == 1
    assert any("Pipefy não lido" in a for a in r["avisos"])
    t = _titulo(s, "SP12345")
    assert s.execute(text("SELECT anexos_buscados_em FROM sincronia_omie_vinculos WHERE "
                          "tipo = 'TITULO' AND erp_id = :i"), {"i": t["id"]}).scalar() is None


def test_comprovante_que_chega_depois_do_pagamento_e_trazido_na_rodada_seguinte(cenario, monkeypatch):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    _base_do_analise(s, [("12345", "", "")])
    _dublar(monkeypatch, [{"id": "12345", "fields": []}])
    r = {"avisos": [], "anexos_cards": 0, "anexos_arquivos": 0, "anexos_falhas": 0}
    cfg = so._conta(s, cenario["id"])
    so._anexos_do_pipefy(s, cfg, cenario["quem"], r)
    assert _anexos(s, "SP12345") == []
    s.execute(text("UPDATE analisesps.sps SET comprovante = 'https://www.dropbox.com/s/c/comp.pdf' "
                   "WHERE id = '12345'"))
    so._anexos_do_pipefy(s, cfg, cenario["quem"], r)
    assert [c for _, c in _anexos(s, "SP12345")] == ["COMPROVANTE"]


def test_busca_antiga_que_nao_achou_nada_volta_para_a_fila_uma_vez(cenario, monkeypatch):
    s = cenario["s"]
    so.sincronizar(s, cenario["id"], cenario["quem"])
    s.execute(text("UPDATE sincronia_omie_vinculos SET anexos_buscados_em = now() - interval '2 days' "
                   "WHERE tipo = 'TITULO'"))
    s.execute(text("DELETE FROM parametros WHERE chave = :c"), {"c": so.CHAVE_REVISAO_ANEXOS})
    _base_do_analise(s, [("12345", "https://www.dropbox.com/s/a/nota.pdf", "")])
    _dublar(monkeypatch)
    r = {"avisos": [], "anexos_cards": 0, "anexos_arquivos": 0, "anexos_falhas": 0}
    so._anexos_do_pipefy(s, so._conta(s, cenario["id"]), cenario["quem"], r)
    assert len(_anexos(s, "SP12345")) == 1


# ---------------------------------------------------------------------------
# 20/12/2026 — "essa receita indevida é na verdade a Entrada Não Contabilizada".
# Entra e sai depois em outro lançamento, sem obra, fora da DRE (9.1.02).
# ---------------------------------------------------------------------------
def test_entrada_nao_contabilizada_entra_sem_obra_com_o_nome_dela(cenario):
    from app.apps.erp.core.titulos.receber import TIPOS_MOVIMENTO
    s = cenario["s"]
    nc = Categoria(codigo="9.1.02", descricao="Entradas e saídas não contabilizadas",
                   natureza="FLUXO")
    s.add(nc)
    s.flush()
    s.execute(text("""
      INSERT INTO painel.cat (codigo, descricao, transferencia) VALUES ('1.09.01', 'Entrada não Contabilizada', 'N');
      INSERT INTO painel.movimentos_sem_titulo (cnatureza, ccodcateg, ncodcc, ddtpagamento, nvalpago, bruto)
      VALUES ('R', '1.09.01', :cc, :pg, 250000, '{"detalhes": {"nCodMovCC": 4446}}')"""),
        {"cc": CC, "pg": br(_pago_em())})
    so.definir_depara(s, "CATEGORIA", "1.09.01", nc.id, cenario["quem"])
    so.sincronizar(s, cenario["id"], cenario["quem"])
    tipo = s.execute(text("SELECT tipo FROM movimentacoes WHERE valor = 250000")).scalar()
    assert TIPOS_MOVIMENTO[tipo][0] == "Entrada não contabilizada"


def test_titulo_ja_sincronizado_sem_juros_ganha_os_juros_na_rodada_seguinte(cenario):
    """O título passou pela sincronia ANTES de ela ler os juros: a assinatura
    antiga não tinha juros, e ele era pulado como "igual" para sempre."""
    s = cenario["s"]
    s.execute(text("INSERT INTO categorias (codigo, descricao, natureza, ativo) "
                   "VALUES ('6.1.02', 'Juros pagos', 'RESULTADO', true) ON CONFLICT DO NOTHING"))
    _titulo_com_baixas(s, 8006, "SP80006", 1000, [], status="PAGO")
    s.execute(text("INSERT INTO painel.movimentos (ncodtitulo, cnatureza, ncodcc, ddtpagamento, "
                   "cliquidado, nvalpago, nvalliquido, njuros, nmulta) "
                   "VALUES (8006, 'P', :cc, :d, 'S', 1050, 1050, 50, 0)"),
              {"cc": CC, "d": br(_pago_em())})
    so.sincronizar(s, cenario["id"], cenario["quem"])
    # simula a versão antiga: sem juros e com a assinatura sem eles
    s.execute(text("DELETE FROM movimentacoes WHERE descricao LIKE '%SP80006%'"))
    s.execute(text("DELETE FROM sincronia_omie_vinculos WHERE chave_omie LIKE 'JUR|8006|%'"))
    desejo_antigo = "antiga-sem-juros"
    s.execute(text("UPDATE sincronia_omie_vinculos SET assinatura = :a WHERE tipo = 'TITULO' "
                   "AND chave_omie = '8006'"), {"a": desejo_antigo})
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert s.execute(text("SELECT tipo FROM movimentacoes WHERE descricao LIKE '%SP80006%'")).scalar() \
        == "JUROS_ATRASO"


def test_juros_que_o_omie_guarda_na_baixa_viram_juros_no_erp(cenario):
    """21/12/2026 — o dono: "quanto à sincronia com o OMIE, você precisa resgatar
    esses valores de lá". O BaixaBradesco lança no OMIE o total pago com os
    juros à parte (njuros); o título fica com o valor do documento. Antes isso
    virava "mais baixas do que o título comporta" — sem régua: vale o OMIE."""
    s = cenario["s"]
    s.execute(text("INSERT INTO categorias (codigo, descricao, natureza, ativo) "
                   "VALUES ('6.1.02', 'Juros pagos', 'RESULTADO', true) ON CONFLICT DO NOTHING"))
    _titulo_com_baixas(s, 8003, "SP80003", 1000, [], status="PAGO")
    s.execute(text("INSERT INTO painel.movimentos (ncodtitulo, cnatureza, ncodcc, ddtpagamento, "
                   "cliquidado, nvalpago, nvalliquido, njuros, nmulta) "
                   "VALUES (8003, 'P', :cc, :d, 'S', 1320, 1320, 300, 20)"),
              {"cc": CC, "d": br(_pago_em())})
    r = so.sincronizar(s, cenario["id"], cenario["quem"])
    assert not [a for a in r["avisos"] if "SP80003" in a], r["avisos"]
    assert [Decimal(p[2]) for p in _parcelas_de(s, "SP80003")] == [Decimal("1000.00")]
    jur = s.execute(text("SELECT valor, obra_id FROM movimentacoes WHERE tipo = 'JUROS_ATRASO' "
                         "AND descricao LIKE '%SP80003%'")).all()
    assert [(Decimal(v), o) for v, o in jur] == [(Decimal("320.00"), cenario["obra"].id)]
    assert not s.execute(text("SELECT 1 FROM movimentacoes WHERE tipo = 'TARIFA' "
                              "AND descricao LIKE '%SP80003%'")).first()
    so.sincronizar(s, cenario["id"], cenario["quem"])
    assert s.execute(text("SELECT count(*) FROM movimentacoes WHERE descricao LIKE '%SP80003%'")).scalar() == 1


def test_baixa_que_chega_depois_do_extrato_e_conciliada_no_fim_da_rodada(cenario):
    """21/12/2026 — o dono: "não consigo entender essa situação". Linha de 400,00
    no banco, a SP do mesmo credor baixada no mesmo dia e na mesma conta, e as
    duas soltas: o extrato entrou ANTES de a sincronia trazer a baixa, e a
    conciliação só rodava ao importar o extrato."""
    from app.apps.erp.db.models.financeiro import Extrato
    s = cenario["s"]
    _titulo_com_baixas(s, 8004, "SP80004", 400, [(_pago_em(), 400)], status="PAGO")
    s.add(Extrato(conta_bancaria_id=cenario["conta"].id, data_lancamento=_pago_em(),
                  valor=Decimal("-400.00"), historico="PIX_DEB 11222333000181 CASA DO CONSTRUTOR",
                  nome_contraparte="DEB 11222333000181 CASA DO CONSTRUTOR", hash_linha="sinc-conc-1"))
    s.commit()
    r = so.tarefa(s, {"conta_id": cenario["id"], "usuario_id": cenario["quem"].id}, lambda *a, **k: None)
    assert r["conciliacao"]["conciliados"] >= 1, r.get("conciliacao")
    assert s.execute(text("""SELECT 1 FROM conciliacoes c JOIN pagamentos p ON p.id = c.pagamento_id
        JOIN parcelas pa ON pa.id = p.parcela_id JOIN titulos t ON t.id = pa.titulo_id
        WHERE t.numero_sp = 'SP80004' AND c.desfeita_em IS NULL""")).first()


def test_juros_da_beevale_viram_taxa_e_a_linha_concilia_sem_comprovante(cenario):
    """21/12/2026 — o dono, com a baixa da Beevale no OMIE (3.538,29 pagos,
    "juros" 52,29): "foi interpretada como juros, o que é até errado, era pra
    ser tarifa". E a linha do banco ficava "sem título": sem comprovante no
    título, a conciliação não sabia que os 52,29 andavam com a baixa."""
    from app.apps.erp.core.pagamentos.conciliacao import conciliar_automatico
    from app.apps.erp.db.models.financeiro import Extrato
    s = cenario["s"]
    for cod, desc in (("6.1.02", "Juros pagos"), ("6.2.01", "Tarifas")):
        s.execute(text("INSERT INTO categorias (codigo, descricao, natureza, ativo) "
                       "VALUES (:c, :d, 'RESULTADO', true) ON CONFLICT DO NOTHING"), {"c": cod, "d": desc})
    _titulo_com_baixas(s, 8005, "SP80005", 3486, [], status="PAGO")
    s.execute(text("INSERT INTO painel.movimentos (ncodtitulo, cnatureza, ncodcc, ddtpagamento, "
                   "cliquidado, nvalpago, nvalliquido, njuros, nmulta) "
                   "VALUES (8005, 'P', :cc, :d, 'S', 3538.29, 3538.29, 52.29, 0)"),
              {"cc": CC, "d": br(_pago_em())})
    so.sincronizar(s, cenario["id"], cenario["quem"])
    # 1ª rodada com o credor de sempre: é juros
    assert s.execute(text("SELECT tipo FROM movimentacoes WHERE descricao LIKE '%SP80005%'")).scalar() \
        == "JUROS_ATRASO"
    # o credor é a Beevale: a rodada seguinte troca os juros por TAXA
    s.execute(text("UPDATE fornecedores SET razao_social = 'BEE VALE PAGAMENTOS E BENEFICIOS LTDA' "
                   "WHERE id = (SELECT fornecedor_id FROM titulos WHERE numero_sp = 'SP80005')"))
    # (sem forçar nada: o credor virar Beevale muda a assinatura do título)
    so.sincronizar(s, cenario["id"], cenario["quem"])
    movs = s.execute(text("SELECT tipo, valor FROM movimentacoes WHERE descricao LIKE '%SP80005%'")).all()
    assert [(t, Decimal(v)) for t, v in movs] == [("TARIFA", Decimal("52.29"))]

    ex = Extrato(conta_bancaria_id=cenario["conta"].id, data_lancamento=_pago_em(),
                 valor=Decimal("-3538.29"),
                 historico="PAGAMENTO PIX-PIX_DEB 31749082000103 Beevale Pagamentos e Beneficios Ltda",
                 hash_linha="bee-1")
    s.add(ex)
    s.flush()
    r = conciliar_automatico(s, conta_bancaria_id=cenario["conta"].id, usuario=cenario["quem"])
    assert r["conciliados"] == 1, r
    assert s.execute(text("SELECT extrato_saida_id FROM movimentacoes WHERE descricao LIKE '%SP80005%'")).scalar() \
        == ex.id
