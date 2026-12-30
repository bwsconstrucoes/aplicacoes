"""O AVISO PRÉVIO DE VOLTA NÃO É A DOCUMENTAÇÃO RESCISÓRIA — banco de verdade.

30/12/2026 — o DP: *"a DRE endoidou o sistema, quando informamos o aviso, elas
respondem com o aviso e o sistema está entendendo que é a documentação
rescisória (…) chegou o dia de pedir os documentos e o sistema não pede."*

Cobre:
  1. o nome do arquivo (ou o que a leitura diz) separa aviso de rescisão;
  2. voltou só o aviso: o pedido continua esperando, sem gastar a leitura por IA;
  3. o DP desfaz o retorno tomado por rescisão;
  4. o pedido antigo, sem a marca das duas etapas, enviado longe do último
     dia, passa a ter a segunda etapa (as faltas e o pedido da documentação).
"""
from __future__ import annotations

import datetime as dt
import json

import pytest
from sqlalchemy import text

from app.apps.erp.core import contabilidade as svc_ct
from app.apps.erp.core import desligamento_processo as proc
from app.apps.erp.db.models.cadastros import Colaborador
from tests.conftest import hoje


@pytest.mark.parametrize("nome,e_aviso", [
    ("AVISO PREVIO JOAO PAULO DE ARAUJO BEZERRA.pdf", True),
    ("aviso-prévio assinado.pdf", True),
    ("Aviso prévio do trabalhador", True),
    ("TRCT JOAO PAULO.pdf", False),
    ("Termo de rescisão e aviso prévio.pdf", False),
    ("rescisao_joao.pdf", False),
    ("doc1.pdf", False),
    ("", False),
])
def test_o_nome_separa_o_aviso_da_rescisao(nome, e_aviso):
    assert svc_ct.e_so_o_aviso(nome) is e_aviso


def _pedido(s, *, situacao="ENVIADO", limite=None, enviado_ha=0, dados=None) -> int:
    c = Colaborador(nome="JOAO DO AVISO", cpf="52998224725", situacao="ATIVO",
                    etapa="CONCLUIDO", vinculo="CTPS",
                    admissao=hoje() - dt.timedelta(days=700))
    s.add(c)
    s.flush()
    d = dict(dados or {})
    if limite:
        d["data_limite"] = limite.isoformat()
    pid = s.execute(text("""
        INSERT INTO dp_pedidos (numero, template, colaborador_id, situacao, prazo,
                                dados, assunto, corpo, para, documento_esperado)
        VALUES ('CT-09902', 'DESLIGAMENTO', :c, :sit, :pz, CAST(:d AS jsonb),
                '[CT-09902] Desligamento', 'o pedido', ARRAY['contab@x.com'],
                'RESCISAO')
        RETURNING id"""),
        {"c": c.id, "sit": situacao, "pz": limite or hoje(),
         "d": json.dumps(d)}).scalar_one()
    s.execute(text("""INSERT INTO dp_pedido_eventos (pedido_id, tipo, texto, criado_em)
                      VALUES (:p, 'ENVIADO', 'enviado', now() - make_interval(days => :n))"""),
              {"p": pid, "n": enviado_ha})
    return pid


def _situacao(s, pid):
    return s.execute(text("SELECT situacao FROM dp_pedidos WHERE id = :i"),
                     {"i": pid}).scalar()


def test_voltou_so_o_aviso_o_pedido_continua_esperando_sem_ler_por_ia(
        sessao_real, monkeypatch):
    from app.apps.erp.core import conferencia_retorno
    def nao_leia(*a, **k):
        raise AssertionError("o nome já dizia que era o aviso — não precisava da IA")
    monkeypatch.setattr(conferencia_retorno, "ler_retorno", nao_leia)
    pid = _pedido(sessao_real, limite=hoje() + dt.timedelta(days=1), enviado_ha=27)

    r = conferencia_retorno.conferir_e_talvez_concluir(
        sessao_real, pid, None, b"%PDF", "AVISO PREVIO JOAO PAULO.pdf")

    assert r["aviso"] is True and r["concluiu"] is False
    assert _situacao(sessao_real, pid) == "ENVIADO"
    assert sessao_real.execute(text("""SELECT count(*) FROM dp_pedido_eventos
                                        WHERE pedido_id = :p AND tipo = 'AVISO_DEVOLVIDO'"""),
                               {"p": pid}).scalar() == 1


def test_a_leitura_que_diz_aviso_tambem_segura_a_espera(sessao_real, monkeypatch):
    from app.apps.erp.core import agente_dp, conferencia_retorno
    agente_dp.definir(sessao_real, "conferencia", modo_novo="SUGERE")
    monkeypatch.setattr(conferencia_retorno, "ler_retorno", lambda c, n: {
        "nome": "JOAO DO AVISO", "_o_que_e": "Aviso prévio do empregador ao empregado"})
    pid = _pedido(sessao_real, limite=hoje() + dt.timedelta(days=5), enviado_ha=20)
    conferencia_retorno.conferir_e_talvez_concluir(sessao_real, pid, None, b"%PDF", "doc1.pdf")
    assert _situacao(sessao_real, pid) == "ENVIADO"


def test_a_rescisao_de_verdade_continua_fechando_a_espera(sessao_real, monkeypatch):
    from app.apps.erp.core import agente_dp, conferencia_retorno
    agente_dp.definir(sessao_real, "conferencia", modo_novo="SUGERE")
    monkeypatch.setattr(conferencia_retorno, "ler_retorno", lambda c, n: {
        "_o_que_e": "Termo de rescisão do contrato de trabalho"})
    pid = _pedido(sessao_real, limite=hoje(), enviado_ha=1)
    conferencia_retorno.conferir_e_talvez_concluir(sessao_real, pid, None, b"%PDF", "TRCT.pdf")
    assert _situacao(sessao_real, pid) == "RESPONDIDO"


def test_o_dp_desfaz_o_retorno_tomado_por_rescisao(sessao_real):
    pid = _pedido(sessao_real, situacao="RESPONDIDO",
                  limite=hoje() + dt.timedelta(days=1), enviado_ha=27)
    sessao_real.execute(text("UPDATE dp_pedidos SET respondido_em = now() WHERE id = :i"),
                        {"i": pid})
    r = svc_ct.aviso_no_lugar_da_rescisao(sessao_real, pid, None, None, motivo="o DP conferiu")
    assert r["situacao"] == "ENVIADO"
    linha = sessao_real.execute(text("SELECT respondido_em, documento_id FROM dp_pedidos "
                                     "WHERE id = :i"), {"i": pid}).mappings().first()
    assert linha["respondido_em"] is None and linha["documento_id"] is None


def test_so_o_desligamento_espera_a_rescisao(sessao_real):
    pid = _pedido(sessao_real)
    sessao_real.execute(text("UPDATE dp_pedidos SET template = 'ALTERACAO_CARGO' WHERE id = :i"),
                        {"i": pid})
    from app.apps.erp.core.comum.auditoria import ErroValidacao
    with pytest.raises(ErroValidacao):
        svc_ct.aviso_no_lugar_da_rescisao(sessao_real, pid, None, None)


def _ler(s, pid):
    return dict(s.execute(text("SELECT id, situacao, dados FROM dp_pedidos WHERE id = :i"),
                          {"i": pid}).mappings().first())


def test_pedido_antigo_enviado_longe_do_ultimo_dia_ganha_a_segunda_etapa(sessao_real):
    s = sessao_real
    longe = _pedido(s, limite=hoje() + dt.timedelta(days=1), enviado_ha=27)
    assert proc.em_duas_etapas(s, _ler(s, longe)) is True


def test_pedido_enviado_perto_do_ultimo_dia_levou_as_faltas_junto(sessao_real):
    s = sessao_real
    perto = _pedido(s, limite=hoje() + dt.timedelta(days=2), enviado_ha=1)
    assert proc.em_duas_etapas(s, _ler(s, perto)) is False


def test_pedido_ja_respondido_segue_como_estava(sessao_real):
    s = sessao_real
    pid = _pedido(s, situacao="RESPONDIDO", limite=hoje() + dt.timedelta(days=1),
                  enviado_ha=27)
    assert proc.em_duas_etapas(s, _ler(s, pid)) is False


def test_a_marca_continua_valendo(sessao_real):
    s = sessao_real
    pid = _pedido(s, situacao="RESPONDIDO", dados={"duas_etapas": "1"})
    assert proc.em_duas_etapas(s, _ler(s, pid)) is True


# ---------------------------------------------------------------------------
# A resposta lida INTEIRA pela IA (30/12/2026, segunda parte)
# ---------------------------------------------------------------------------
def _doc(s, colaborador_id, nome, tipo="RESCISAO"):
    import uuid
    from app.apps.erp.core.arquivo import catalogo
    catalogo.obter(s, tipo)
    catalogo.obter(s, "AVISO-PREVIO")
    a = s.execute(text("""
        INSERT INTO anexos (entidade_tipo, entidade_id, nome_arquivo,
                            hash_sha256, tamanho_bytes, mime_type, conteudo)
        VALUES ('colaborador', 1, :n, :h, 10, 'application/pdf', '\\x00'::bytea)
        RETURNING id"""), {"n": nome, "h": uuid.uuid4().hex}).scalar_one()
    return s.execute(text("""
        INSERT INTO documentos (tipo_codigo, anexo_id, nome_padronizado, nome_original,
                                colaborador_id, emissao, origem)
        VALUES (:t, :a, :n, :n, :c, CURRENT_DATE, 'TESTE') RETURNING id"""),
        {"t": tipo, "a": a, "n": nome, "c": colaborador_id}).scalar_one()


def _colab(s, pid):
    return s.execute(text("SELECT colaborador_id FROM dp_pedidos WHERE id = :i"),
                     {"i": pid}).scalar()


def _tipo(s, doc):
    return s.execute(text("SELECT tipo_codigo FROM documentos WHERE id = :i"),
                     {"i": doc}).scalar()


@pytest.fixture
def ia_por_nome(monkeypatch, sessao_real):
    """A leitura falsa: decide pela palavra no nome, e conta quantas vezes leu."""
    from app.apps.erp.core import agente_dp, conferencia_retorno
    agente_dp.definir(sessao_real, "conferencia", modo_novo="SUGERE")
    lidas = []
    def ler(conteudo, nome, corpo=""):
        lidas.append((nome, corpo))
        n = nome.upper()
        cat = "RESCISAO" if "TRCT" in n or "XYZ" in n else "AVISO" if "AVS" in n else "OUTRO"
        return {"nome": "JOAO DO AVISO", "_categoria": cat, "_o_que_e": f"documento {cat}"}
    monkeypatch.setattr(conferencia_retorno, "ler_retorno_da_rescisao", ler)
    return lidas


def test_aviso_e_rescisao_no_mesmo_email_vale_a_rescisao(sessao_real, ia_por_nome):
    from app.apps.erp.core import conferencia_retorno
    s = sessao_real
    pid = _pedido(s, limite=hoje(), enviado_ha=3)
    c = _colab(s, pid)
    aviso = _doc(s, c, "AVISO PREVIO.pdf", tipo="AVISO-PREVIO")
    trct = _doc(s, c, "TRCT.pdf")
    conferencia_retorno.conferir_resposta_da_rescisao(
        s, pid, [(aviso, b"%PDF", "AVISO PREVIO.pdf"), (trct, b"%PDF", "TRCT.pdf")],
        "segue a rescisão")
    assert _situacao(s, pid) == "RESPONDIDO"
    assert [x[0] for x in ia_por_nome] == ["TRCT.pdf"], "o aviso pelo nome não gasta IA"
    assert ia_por_nome[0][1] == "segue a rescisão", "o texto do e-mail vai junto"


def test_a_ia_reconhece_o_aviso_sem_pista_no_nome(sessao_real, ia_por_nome):
    from app.apps.erp.core import conferencia_retorno
    s = sessao_real
    pid = _pedido(s, limite=hoje() + dt.timedelta(days=10), enviado_ha=20)
    doc = _doc(s, _colab(s, pid), "doc1-avs.pdf")
    conferencia_retorno.conferir_resposta_da_rescisao(s, pid, [(doc, b"%PDF", "doc1-avs.pdf")])
    assert _situacao(s, pid) == "ENVIADO"
    assert _tipo(s, doc) == "AVISO-PREVIO"


def test_arquivo_que_nao_e_nem_um_nem_outro_vai_para_o_dp(sessao_real, ia_por_nome):
    from app.apps.erp.core import conferencia_retorno
    s = sessao_real
    pid = _pedido(s, limite=hoje(), enviado_ha=3)
    doc = _doc(s, _colab(s, pid), "planilha.pdf")
    conferencia_retorno.conferir_resposta_da_rescisao(s, pid, [(doc, b"%PDF", "planilha.pdf")])
    assert _situacao(s, pid) == "ENVIADO", "na dúvida não fecha mais a espera"
    dados = s.execute(text("SELECT dados FROM dp_pedidos WHERE id = :i"), {"i": pid}).scalar()
    assert dados["retorno_a_conferir"] == str(doc)
    # o DP confere e diz que é a rescisão
    svc_ct.e_a_rescisao(s, pid, None)
    assert _situacao(s, pid) == "RESPONDIDO"
    assert _tipo(s, doc) == "RESCISAO"


def test_os_que_ja_passaram_sao_lidos_de_novo_uma_vez(sessao_real, ia_por_nome):
    from app.apps.erp.core import conferencia_retorno
    from app.apps.erp.core.documentos import armazenamento
    s = sessao_real
    pid = _pedido(s, situacao="RESPONDIDO", limite=hoje() + dt.timedelta(days=1),
                  enviado_ha=27)
    c = _colab(s, pid)
    doc = _doc(s, c, "AVISO PREVIO JOAO.pdf")
    sid = s.execute(text("""
        INSERT INTO dp_solicitacoes (numero, tipo, situacao, colaborador_id, dados)
        VALUES ('SDP-099001', 'DESLIGAMENTO', 'EM_ANDAMENTO', :c, '{}'::jsonb)
        RETURNING id"""), {"c": c}).scalar_one()
    s.execute(text("UPDATE dp_pedidos SET solicitacao_id = :s, documento_id = :d, "
                   "criado_em = now() WHERE id = :i"), {"s": sid, "d": doc, "i": pid})

    r = conferencia_retorno.reconferir_retornos_de_rescisao(s)
    assert r["aviso"] == 1
    assert _situacao(s, pid) == "ENVIADO" and _tipo(s, doc) == "AVISO-PREVIO"
    assert ia_por_nome == [], "o nome bastou"
    # uma vez só
    assert conferencia_retorno.reconferir_retornos_de_rescisao(s)["olhou"] == 0
