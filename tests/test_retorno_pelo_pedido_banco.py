"""O RETORNO DE AFASTAMENTO VALE QUANDO O PEDIDO ENTRA — com banco de verdade.

11/12/2026 — o DP, sobre um retorno do INSS: *"Eu já fiz o processo no portal.
Só que eu acho que ele já deveria voltar o card do rapaz pra concluído e
liberar o ponto dele — ele voltou hoje."* A volta só era registrada no
"Atender" da fila; até lá a pessoa seguia AFASTADA e o ponto recusava.

Cobre:
  1. com o ASO na ficha, o pedido de retorno já devolve a pessoa à ativa;
  2. sem o ASO, nada muda — e o motivo fica gravado e vira alerta vermelho;
  3. volta com data futura espera o dia; a virada do dia a cumpre;
  4. o "Atender" depois disso não quebra (a volta já está na ficha);
  5. a volta travada destrava sozinha na virada quando o ASO chega.
"""
from __future__ import annotations

import datetime as dt
import uuid

import pytest
from sqlalchemy import text

from app.apps.erp.core import dp_alertas
from app.apps.erp.core import pessoal_solicitacoes as svc_sp
from app.apps.erp.core.cadastros import afastamentos as svc_afast
from app.apps.erp.db.models.cadastros import Colaborador, Obra
from tests.conftest import hoje

pytestmark = pytest.mark.banco


@pytest.fixture
def pessoa(sessao_real):
    o = Obra(codigo="OBRRET", nome="Obra do Retorno", status="ATIVA")
    sessao_real.add(o)
    sessao_real.flush()
    c = Colaborador(nome="PEDRO QUE VOLTOU", cpf="52998224725",
                    situacao="ATIVO", etapa="CONCLUIDO", obra_id=o.id,
                    vinculo="CTPS", admissao=hoje() - dt.timedelta(days=900))
    sessao_real.add(c)
    sessao_real.flush()
    svc_afast.abrir(sessao_real, c.id,
                    {"tipo": "INSS",
                     "data_inicio": (hoje() - dt.timedelta(days=60)).isoformat()},
                    None)
    assert sessao_real.get(Colaborador, c.id).situacao == "AFASTADO"
    return c


def _aso(s, colaborador_id: int) -> None:
    anexo = s.execute(text("""
        INSERT INTO anexos (entidade_tipo, entidade_id, nome_arquivo,
                            hash_sha256, tamanho_bytes, mime_type, conteudo)
        VALUES ('colaborador', 1, 'aso.pdf', :h, 10, 'application/pdf',
                '\\x00'::bytea) RETURNING id"""),
        {"h": uuid.uuid4().hex}).scalar_one()
    s.execute(text("""
        INSERT INTO documentos (tipo_codigo, anexo_id, nome_padronizado,
                                colaborador_id, emissao, origem)
        VALUES ('ASO', :a, 'ASO de retorno', :c, :e, 'TESTE')"""),
        {"a": anexo, "c": colaborador_id, "e": hoje()})
    s.flush()


def _pedir_retorno(s, pessoa, quando: dt.date) -> dict:
    return svc_sp.abrir(s, {"tipo": "RETORNO_AFASTAMENTO",
                            "colaborador_id": pessoa.id,
                            "retorno_data": quando.isoformat(),
                            "observacao": "voltou do INSS"}, None)


def test_com_o_aso_o_pedido_ja_devolve_a_pessoa_a_ativa(sessao_real, pessoa):
    _aso(sessao_real, pessoa.id)
    p = _pedir_retorno(sessao_real, pessoa, hoje())

    r = svc_sp.efetivar_retorno(sessao_real, p["id"], None)

    assert r["retorno"] == "registrado"
    c = sessao_real.get(Colaborador, pessoa.id)
    # ⚠️ A situação é o que o PONTO lê: ATIVO é o ponto liberado.
    assert c.situacao == "ATIVO"
    assert c.etapa in ("CONCLUIDO", "NA_CONTABILIDADE")
    assert svc_afast.aberto(sessao_real, pessoa.id) is None
    # O pedido continua na fila do DP: falta comunicar a contabilidade.
    assert svc_sp.ler(sessao_real, p["id"])["situacao"] == "ABERTA"


def test_sem_o_aso_nada_muda_e_o_motivo_vira_alerta(sessao_real, pessoa):
    p = _pedir_retorno(sessao_real, pessoa, hoje())

    r = svc_sp.efetivar_retorno(sessao_real, p["id"], None)

    assert r["retorno"] == "travado" and "ASO" in r["motivo"]
    assert sessao_real.get(Colaborador, pessoa.id).situacao == "AFASTADO"
    dados = sessao_real.execute(text(
        "SELECT dados FROM dp_solicitacoes WHERE id = :i"),
        {"i": p["id"]}).scalar_one()
    assert "ASO" in dados["retorno_travado"]

    fila = [{"id": p["id"], "numero": p["numero"], "tipo": "RETORNO_AFASTAMENTO",
             "situacao": "ABERTA", "criado_em": hoje()}]
    dp_alertas.da_fila(sessao_real, fila,
                       {p["id"]: {"dados_do_pedido": dados}})
    assert fila[0]["gravidade"] == 3
    assert any("ponto está travado" in a["texto"] for a in fila[0]["alertas"])


def test_volta_futura_espera_o_dia(sessao_real, pessoa):
    _aso(sessao_real, pessoa.id)
    p = _pedir_retorno(sessao_real, pessoa, hoje() + dt.timedelta(days=3))

    r = svc_sp.efetivar_retorno(sessao_real, p["id"], None)

    assert r["retorno"] == "agendado"
    assert sessao_real.get(Colaborador, pessoa.id).situacao == "AFASTADO"


def test_a_virada_do_dia_destrava_quando_o_aso_chega(sessao_real, pessoa):
    p = _pedir_retorno(sessao_real, pessoa, hoje())
    assert svc_sp.efetivar_retorno(sessao_real, p["id"], None)["retorno"] == "travado"

    _aso(sessao_real, pessoa.id)
    assert svc_sp.retornos_do_dia(sessao_real) == 1

    assert sessao_real.get(Colaborador, pessoa.id).situacao == "ATIVO"
    dados = sessao_real.execute(text(
        "SELECT dados FROM dp_solicitacoes WHERE id = :i"),
        {"i": p["id"]}).scalar_one()
    assert "retorno_travado" not in dados


def test_atender_depois_nao_quebra(sessao_real, pessoa):
    _aso(sessao_real, pessoa.id)
    p = _pedir_retorno(sessao_real, pessoa, hoje())
    svc_sp.efetivar_retorno(sessao_real, p["id"], None)

    r = svc_sp._registrar_retorno(sessao_real, pessoa.id,
                                  {"retorno_data": hoje().isoformat()},
                                  p, None)
    assert r == {"retorno": "já registrado na ficha"}


def test_outro_tipo_de_pedido_nao_e_tocado(sessao_real, pessoa):
    p = svc_sp.abrir(sessao_real, {"tipo": "DIVERSOS",
                                   "colaborador_id": pessoa.id,
                                   "descricao": "qualquer coisa"}, None)
    assert svc_sp.efetivar_retorno(sessao_real, p["id"], None) == {}


def test_a_volta_por_outra_porta_apaga_o_alerta_do_pedido_travado(sessao_real, pessoa):
    """Pedido travado, e depois a volta registrada pela ficha (ou por um
    segundo pedido, já com o ASO): o alerta vermelho do primeiro não pode
    continuar dizendo que o ponto está travado."""
    p = _pedir_retorno(sessao_real, pessoa, hoje())
    svc_sp.efetivar_retorno(sessao_real, p["id"], None)
    _aso(sessao_real, pessoa.id)

    svc_afast.retornar(sessao_real, pessoa.id,
                       {"data_retorno": hoje().isoformat()}, None)

    dados = sessao_real.execute(text(
        "SELECT dados FROM dp_solicitacoes WHERE id = :i"),
        {"i": p["id"]}).scalar_one()
    assert "retorno_travado" not in dados


# ---------------------------------------------------------------------------
# 17/12/2026 — o afastado SEM afastamento na ficha (veio do sistema antigo).
# Ele: *"Precisamos informar e ter retorno, mas não podemos travar a pessoa
# pra voltar ao trabalho."* O pedido de retorno não fazia nada para essa
# pessoa, e arrastar o cartão para Concluído caía na trava de concluir (falta
# o registro da carteira / pedido à contabilidade em aberto).
# ---------------------------------------------------------------------------

@pytest.fixture
def afastado_antigo(sessao_real):
    o = Obra(codigo="OBRANT", nome="Obra do Antigo", status="ATIVA")
    sessao_real.add(o)
    sessao_real.flush()
    c = Colaborador(nome="JOSE DO SISTEMA ANTIGO", cpf="11144477735",
                    situacao="AFASTADO", etapa="AFASTADO", obra_id=o.id,
                    vinculo="CTPS", admissao=hoje() - dt.timedelta(days=900))
    sessao_real.add(c)
    sessao_real.flush()
    assert svc_afast.aberto(sessao_real, c.id) is None
    return c


def _pedido_a_contabilidade(s, colaborador_id: int) -> None:
    s.execute(text("""
        INSERT INTO dp_pedidos (numero, template, colaborador_id, situacao)
        VALUES (:n, 'RETORNO_AFASTAMENTO', :c, 'ENVIADO')"""),
        {"n": "CT-" + uuid.uuid4().hex[:6], "c": colaborador_id})
    s.flush()


def test_afastado_antigo_volta_pelo_pedido(sessao_real, afastado_antigo):
    p = _pedir_retorno(sessao_real, afastado_antigo, hoje())

    r = svc_sp.efetivar_retorno(sessao_real, p["id"], None)

    assert r["retorno"] == "registrado"
    c = sessao_real.get(Colaborador, afastado_antigo.id)
    assert c.situacao == "ATIVO"          # o ponto libera
    # O pedido continua na fila: a contabilidade ainda vai ser informada.
    assert svc_sp.ler(sessao_real, p["id"])["situacao"] == "ABERTA"


def test_afastado_antigo_volta_pelo_atender(sessao_real, afastado_antigo):
    p = _pedir_retorno(sessao_real, afastado_antigo, hoje())
    r = svc_sp._registrar_retorno(sessao_real, afastado_antigo.id,
                                  {"retorno_data": hoje().isoformat()}, p, None)
    assert r == {"retorno": "registrado na ficha"}
    assert sessao_real.get(Colaborador, afastado_antigo.id).situacao == "ATIVO"


def test_arrastar_para_concluido_nao_espera_a_contabilidade(sessao_real,
                                                             afastado_antigo):
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    _pedido_a_contabilidade(sessao_real, afastado_antigo.id)

    c = svc_pessoas.mover_etapa(sessao_real, afastado_antigo.id, "CONCLUIDO",
                                None)

    # Sem registro de carteira e com pedido em aberto: antes, recusava.
    # Decisão de 17/12: o cartão vai a Concluído; a SDP é que espera.
    assert (c.etapa, c.situacao) == ("CONCLUIDO", "ATIVO")


def test_arrastar_sem_pedido_aberto_vai_a_concluido(sessao_real, afastado_antigo):
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    c = svc_pessoas.mover_etapa(sessao_real, afastado_antigo.id, "CONCLUIDO",
                                None)
    assert (c.etapa, c.situacao) == ("CONCLUIDO", "ATIVO")


def test_com_afastamento_na_ficha_o_arrasto_continua_recusado(sessao_real, pessoa):
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    from app.apps.erp.core.comum.auditoria import ErroValidacao
    with pytest.raises(ErroValidacao, match="Registrar o retorno"):
        svc_pessoas.mover_etapa(sessao_real, pessoa.id, "CONCLUIDO", None)


# 17/12/2026 — ele: *"quando a contabilidade der o ok, ele vai automaticamente
# para concluído? A SDP ela é concluída automaticamente?"*

def _comunicado_do_retorno(s, pessoa, sol_id=None) -> int:
    return s.execute(text("""
        INSERT INTO dp_pedidos (numero, template, colaborador_id, situacao,
                                solicitacao_id)
        VALUES (:n, 'RETORNO_AFASTAMENTO', :c, 'ENVIADO', :s) RETURNING id"""),
        {"n": "CT-" + uuid.uuid4().hex[:6], "c": pessoa.id,
         "s": sol_id}).scalar_one()


def test_o_cartao_vai_a_concluido_e_a_sdp_espera_a_contabilidade(sessao_real,
                                                                 afastado_antigo):
    from app.apps.erp.core import contabilidade as svc_contab
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    p = _pedir_retorno(sessao_real, afastado_antigo, hoje())
    pedido = _comunicado_do_retorno(sessao_real, afastado_antigo, p["id"])
    sessao_real.execute(text("UPDATE dp_solicitacoes SET situacao = 'EM_ANDAMENTO' "
                             "WHERE id = :i"), {"i": p["id"]})
    svc_pessoas.mover_etapa(sessao_real, afastado_antigo.id, "CONCLUIDO", None)
    c = sessao_real.get(Colaborador, afastado_antigo.id)
    assert (c.etapa, c.situacao) == ("CONCLUIDO", "ATIVO")
    assert svc_sp.ler(sessao_real, p["id"])["situacao"] == "EM_ANDAMENTO"

    svc_contab.concluir(sessao_real, pedido, None, motivo="eSocial feito")

    assert svc_sp.ler(sessao_real, p["id"])["situacao"] == "ATENDIDA"


def test_a_volta_pelo_pedido_vai_a_concluido_com_a_data_na_trilha(sessao_real,
                                                                  afastado_antigo):
    _pedido_a_contabilidade(sessao_real, afastado_antigo.id)
    p = _pedir_retorno(sessao_real, afastado_antigo, hoje())
    svc_sp.efetivar_retorno(sessao_real, p["id"], None)
    assert sessao_real.get(Colaborador, afastado_antigo.id).etapa == "CONCLUIDO"
    det = sessao_real.execute(text("""
        SELECT detalhe FROM eventos WHERE entidade_tipo = 'colaborador'
           AND entidade_id = :c AND acao = 'AFASTAMENTO_ENCERRADO'"""),
        {"c": afastado_antigo.id}).scalar()
    assert det["retorno"] == hoje().isoformat()


def test_quem_ficou_em_na_contabilidade_sai_com_o_ok(sessao_real, afastado_antigo):
    """Quem voltou pela regra de 12/12 ficou em "Na contabilidade"."""
    from app.apps.erp.core import contabilidade as svc_contab
    pedido = _comunicado_do_retorno(sessao_real, afastado_antigo)
    sessao_real.execute(text("UPDATE colaboradores SET etapa = 'NA_CONTABILIDADE', "
                             "situacao = 'ATIVO' WHERE id = :i"),
                        {"i": afastado_antigo.id})
    sessao_real.expire_all()
    r = svc_contab.concluir(sessao_real, pedido, None, motivo="eSocial feito")
    assert r["etapa"] == "CONCLUIDO"


def test_outro_pedido_aberto_segura_quem_ficou_em_na_contabilidade(sessao_real,
                                                                   afastado_antigo):
    from app.apps.erp.core import contabilidade as svc_contab
    pedido = _comunicado_do_retorno(sessao_real, afastado_antigo)
    _pedido_a_contabilidade(sessao_real, afastado_antigo.id)   # outro assunto
    sessao_real.execute(text("UPDATE colaboradores SET etapa = 'NA_CONTABILIDADE', "
                             "situacao = 'ATIVO' WHERE id = :i"),
                        {"i": afastado_antigo.id})
    sessao_real.expire_all()
    svc_contab.concluir(sessao_real, pedido, None, motivo="eSocial feito")
    assert sessao_real.get(Colaborador, afastado_antigo.id).etapa == "NA_CONTABILIDADE"


def test_comunicado_do_afastamento_com_a_pessoa_afastada_nao_mexe(sessao_real, pessoa):
    from app.apps.erp.core import contabilidade as svc_contab
    pedido = sessao_real.execute(text("""
        INSERT INTO dp_pedidos (numero, template, colaborador_id, situacao)
        VALUES ('CT-AF0001', 'AFASTAMENTO', :c, 'ENVIADO') RETURNING id"""),
        {"c": pessoa.id}).scalar_one()
    svc_contab.concluir(sessao_real, pedido, None, motivo="eSocial feito")
    c = sessao_real.get(Colaborador, pessoa.id)
    assert (c.etapa, c.situacao) == ("AFASTADO", "AFASTADO")


def test_a_volta_com_a_data_digitada_dia_mes_ano(sessao_real, pessoa):
    """O DP: *"tá lá 19/11/2026 e aparece que a data está em formato inválido,
    use dia/mês/ano."*"""
    _aso(sessao_real, pessoa.id)
    p = svc_sp.abrir(sessao_real, {"tipo": "RETORNO_AFASTAMENTO",
                                   "colaborador_id": pessoa.id,
                                   "retorno_data": hoje().strftime("%d%m%Y"),
                                   "observacao": "sem barras"}, None)
    r = svc_sp._registrar_retorno(sessao_real, pessoa.id,
                                  {"retorno_data": hoje().strftime("%d/%m/%Y")},
                                  svc_sp.ler(sessao_real, p["id"]), None)
    assert r["retorno"] in ("registrado na ficha", "já registrado na ficha")
    assert sessao_real.get(Colaborador, pessoa.id).situacao == "ATIVO"


def test_conferir_de_novo_tira_a_divergencia_de_abreviacao(sessao_real, pessoa):
    import json
    from app.apps.erp.core import contabilidade as svc_contab
    from app.apps.erp.db.models.cadastros import Cargo
    cg = Cargo(nome="AUXILIAR ADMINISTRATIVO")
    sessao_real.add(cg)
    sessao_real.flush()
    c = sessao_real.get(Colaborador, pessoa.id)
    c.cargo_id = cg.id
    sessao_real.flush()
    pid = sessao_real.execute(text("""
        INSERT INTO dp_pedidos (numero, template, colaborador_id, situacao,
                                divergencias)
        VALUES ('CT-ALT001', 'ALTERACAO_CARGO', :c, 'DIVERGENTE', CAST(:d AS jsonb))
        RETURNING id"""), {"c": pessoa.id, "d": json.dumps([
            {"campo": "cargo", "no_erp": "AUXILIAR ADMINISTRATIVO",
             "no_documento": "AUX. ADMINISTRATIVO"}])}).scalar_one()

    r = svc_contab.reconferir(sessao_real, pid, None)

    assert r["situacao"] == "RESPONDIDO"
    svc_contab.concluir(sessao_real, pid, None, motivo="ok")
    assert sessao_real.execute(text("SELECT situacao FROM dp_pedidos WHERE id = :i"),
                               {"i": pid}).scalar() == "CONCLUIDO"
