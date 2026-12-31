"""O ABANDONO DE EMPREGO DENTRO DA SDP — com banco de verdade (17/12/2026).

Pedido dele: *"nós fizemos aqui um procedimento atual de desligamento de
colaborador por abandono. E o trâmite é a gente comunicar via Telegrama ou
carta (…) via Correios, com aviso com AR. 2 vezes. E enviar e-mail ou WhatsApp
(…) eu quero que isso fique registrado (…) para entrar dentro das SDPs."*

O que se confere: a forma nova abre sem aviso prévio e com o último dia em que
a pessoa apareceu; as três convocações são passos do pedido, registráveis ANTES
de atender (com data do passado); atender sem as duas dos Correios é recusado;
o comprovante vai para o Arquivo da pessoa e anexo ao e-mail da rescisão.
"""
from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import text

from app.apps.erp.core import contabilidade as svc_ct
from app.apps.erp.core import desligamento_processo as proc
from app.apps.erp.core import pessoal_solicitacoes as svc
from app.apps.erp.core.cadastros import pessoas as svc_pessoas
from app.apps.erp.core.comum.auditoria import ErroValidacao

pytestmark = pytest.mark.banco

HOJE = dt.date.today()
SUMIU = HOJE - dt.timedelta(days=35)
FORMA = "Justa Causa por Abandono de Emprego"


@pytest.fixture
def mundo(sessao_real):
    from app.apps.erp.core.auth.service import gerar_hash
    from app.apps.erp.db.models.cadastros import Obra, PerfilUsuario as P, Usuario

    def gente(apelido, perfil):
        u = Usuario(nome=apelido, email=f"{apelido}@aband.teste", ativo=True,
                    senha_hash=gerar_hash("senha-de-teste-123"), perfil=perfil,
                    telefone="5585900000000")
        sessao_real.add(u)
        return u

    dp = gente("dp-aband", P.DEPARTAMENTO_PESSOAL)
    obra_user = gente("obra-aband", P.SUPERVISOR_OBRA)
    o = Obra(codigo="ABAND-01", nome="Obra do abandono", status="ATIVA")
    sessao_real.add(o)
    sessao_real.flush()
    pessoa = svc_pessoas.salvar(sessao_real, {
        "cpf": "52998224725", "nome": "Sumido Da Silva",
        "admissao": (HOJE - dt.timedelta(days=400)).isoformat(),
        "obra_id": o.id, "salario": "1800", "vinculo": "CTPS",
        "data_nascimento": "1990-01-01", "pis": "12016254396"}, dp)
    sessao_real.flush()
    return {"s": sessao_real, "dp": dp, "obra_user": obra_user, "obra": o,
            "pessoa": pessoa}


def _abrir(mundo, **extra):
    return svc.abrir(mundo["s"], {
        "tipo": "DESLIGAMENTO", "colaborador_id": mundo["pessoa"].id,
        "forma_desligamento": FORMA,
        "trabalha_ate": SUMIU.isoformat(),
        "continua_prestador": "Não, está saindo da empresa", **extra},
        mundo["obra_user"])


RECIBO = (b"%PDF-1.4 recibo dos correios", "recibo.pdf")


def _convocar(mundo, sid, passo, dias_atras, meio, *, arquivo=RECIBO, **extra):
    return proc.registrar_convocacao(
        mundo["s"], svc.ler(mundo["s"], sid),
        {"passo": passo, "data": (HOJE - dt.timedelta(days=dias_atras)).strftime("%d/%m/%Y"),
         "meio": meio, **extra}, mundo["dp"], arquivo=arquivo)


def _passo(sol, cod):
    return next(x for x in sol["processo"]["passos"] if x["codigo"] == cod)


def test_abre_sem_aviso_previo_e_exige_o_ultimo_dia(mundo):
    p = _abrir(mundo)
    assert p["dados"]["forma_desligamento"] == "ABANDONO"
    with pytest.raises(ErroValidacao):
        svc.abrir(mundo["s"], {
            "tipo": "DESLIGAMENTO", "colaborador_id": mundo["pessoa"].id,
            "forma_desligamento": FORMA,
            "continua_prestador": "Não, está saindo da empresa"}, mundo["obra_user"])


def test_os_passos_aparecem_antes_de_atender_e_o_aviso_e_a_multa_nao_se_aplicam(mundo):
    sol = svc.ler(mundo["s"], _abrir(mundo)["id"])
    assert sol["processo"] is not None
    codigos = [x["codigo"] for x in sol["processo"]["passos"]]
    assert codigos[:4] == ["CONVOCACAO_1", "CONVOCACAO_2", "CONVOCACAO_DIGITAL", "REGISTRADO"]
    assert _passo(sol, "AVISO")["estado"] == "NAO_SE_APLICA"
    assert _passo(sol, "MULTA_PAGA")["estado"] == "NAO_SE_APLICA"
    assert "35 dia" in _passo(sol, "CONVOCACAO_1")["detalhe"]


def test_as_convocacoes_nao_aparecem_nas_outras_formas(mundo):
    p = svc.abrir(mundo["s"], {
        "tipo": "DESLIGAMENTO", "colaborador_id": mundo["pessoa"].id,
        "forma_desligamento": "Demissão com Aviso Indenizado",
        "aviso_previo": HOJE.isoformat(), "trabalha_ate": HOJE.isoformat(),
        "continua_prestador": "Não, está saindo da empresa"}, mundo["obra_user"])
    assert svc.ler(mundo["s"], p["id"])["processo"] is None
    with pytest.raises(ErroValidacao, match="abandono"):
        _convocar(mundo, p["id"], "CONVOCACAO_1", 3, "TELEGRAMA")


def test_atender_sem_as_convocacoes_e_recusado(mundo):
    p = _abrir(mundo)
    with pytest.raises(ErroValidacao, match="convocações"):
        svc.atender(mundo["s"], p["id"], {"dados": {"data_saida": HOJE.isoformat(),
                                                   "ultimo_dia": SUMIU.isoformat()}},
                    mundo["dp"])
    _convocar(mundo, p["id"], "CONVOCACAO_1", 20, "TELEGRAMA", rastreio="AB123BR")
    with pytest.raises(ErroValidacao, match="2ª convocação"):
        svc.atender(mundo["s"], p["id"], {"dados": {"data_saida": HOJE.isoformat()}},
                    mundo["dp"])


def test_as_regras_da_convocacao(mundo):
    sid = _abrir(mundo)["id"]
    with pytest.raises(ErroValidacao, match="1ª convocação antes"):
        _convocar(mundo, sid, "CONVOCACAO_2", 5, "CARTA_AR")
    with pytest.raises(ErroValidacao, match="futuro"):
        _convocar(mundo, sid, "CONVOCACAO_1", -2, "TELEGRAMA")
    with pytest.raises(ErroValidacao, match="anterior ao último dia"):
        _convocar(mundo, sid, "CONVOCACAO_1", 40, "TELEGRAMA")
    with pytest.raises(ErroValidacao, match="Correios"):
        _convocar(mundo, sid, "CONVOCACAO_1", 20, "WHATSAPP")
    with pytest.raises(ErroValidacao, match="não se dispensam"):
        proc.registrar_convocacao(mundo["s"], svc.ler(mundo["s"], sid),
                                  {"passo": "CONVOCACAO_1", "acao": "nao_se_aplica",
                                   "observacao": "não deu tempo"}, mundo["dp"])
    _convocar(mundo, sid, "CONVOCACAO_1", 20, "TELEGRAMA")
    with pytest.raises(ErroValidacao, match="anterior à 1ª"):
        _convocar(mundo, sid, "CONVOCACAO_2", 25, "CARTA_AR")
    # a data aceita dd/mm/aa, como no retorno de afastamento
    proc.registrar_convocacao(mundo["s"], svc.ler(mundo["s"], sid),
                              {"passo": "CONVOCACAO_2", "meio": "CARTA_AR",
                               "data": (HOJE - dt.timedelta(days=10)).strftime("%d/%m/%y")},
                              mundo["dp"], arquivo=RECIBO)
    sol = svc.ler(mundo["s"], sid)
    assert _passo(sol, "CONVOCACAO_2")["quando"] == (HOJE - dt.timedelta(days=10)).isoformat()


def test_o_processo_inteiro_com_o_comprovante_no_arquivo_e_no_email(mundo):
    s = mundo["s"]
    sid = _abrir(mundo)["id"]
    proc.registrar_convocacao(
        s, svc.ler(s, sid),
        {"passo": "CONVOCACAO_1", "meio": "TELEGRAMA", "rastreio": "AB123456789BR",
         "resultado": "ENTREGUE",
         "data": (HOJE - dt.timedelta(days=20)).isoformat(),
         "prazo_retorno": (HOJE - dt.timedelta(days=17)).isoformat()},
        mundo["dp"], arquivo=(b"%PDF-1.4 recibo", "recibo correios.pdf"))
    _convocar(mundo, sid, "CONVOCACAO_2", 10, "CARTA_AR", resultado="SEM_RESPOSTA")
    proc.registrar_convocacao(s, svc.ler(s, sid),
                              {"passo": "CONVOCACAO_DIGITAL", "acao": "nao_se_aplica",
                               "observacao": "não tem telefone nem e-mail no cadastro"},
                              mundo["dp"])
    sol = svc.ler(s, sid)
    c1 = _passo(sol, "CONVOCACAO_1")
    assert c1["estado"] == "FEITO" and c1["anexo_id"]
    assert "AB123456789BR" in c1["detalhe"]
    assert c1["quando"] == (HOJE - dt.timedelta(days=20)).isoformat()
    # o comprovante está no Arquivo da pessoa
    assert s.execute(text("SELECT count(*) FROM documentos WHERE colaborador_id = :c"),
                     {"c": mundo["pessoa"].id}).scalar() >= 1
    # a análise do agente já diz que as convocações estão registradas
    assert any("convocações estão registradas" in a["texto"] for a in sol["analise"])

    r = svc.atender(s, sid, {"dados": {"data_saida": HOJE.isoformat(),
                                       "ultimo_dia": SUMIU.isoformat()}}, mundo["dp"])
    s.flush()
    assert r["situacao"] == proc.EM_ANDAMENTO
    v = svc_pessoas.vinculo_aberto(s, mundo["pessoa"].id)
    forma = (v.forma_desligamento if v else s.execute(text(
        "SELECT forma_desligamento FROM colaborador_vinculos WHERE colaborador_id = :c "
        "ORDER BY id DESC LIMIT 1"), {"c": mundo["pessoa"].id}).scalar())
    assert forma == "ABANDONO"

    ped = proc.montar_rescisao(s, svc.ler(s, sid), mundo["dp"])
    s.flush()
    pid = ped["id"] if isinstance(ped, dict) else ped
    linha = s.execute(text("SELECT corpo, dados FROM dp_pedidos WHERE id = :i"),
                      {"i": pid}).mappings().first()
    assert "Convocações feitas" in linha["corpo"]
    assert "AB123456789BR" in linha["corpo"]
    assert "Justa causa por abandono de emprego" in linha["corpo"]
    assert len(svc_ct.anexos_extras({"dados": linha["dados"]})) == 2  # os dois recibos
    # a rescisão do abandono conta da saída, não do dia em que a pessoa sumiu
    assert svc_ct.ultimo_dia_da_rescisao(s, pid) == HOJE


def test_quem_respondeu_aparece_com_o_alerta(mundo):
    sid = _abrir(mundo)["id"]
    r = _convocar(mundo, sid, "CONVOCACAO_1", 5, "TELEGRAMA", resultado="RESPONDEU")
    assert "cancele" in r["aviso"]
    assert "cancele" in _passo(svc.ler(mundo["s"], sid), "CONVOCACAO_1")["atencao"]


def test_desfazer_a_convocacao(mundo):
    sid = _abrir(mundo)["id"]
    _convocar(mundo, sid, "CONVOCACAO_1", 5, "TELEGRAMA")
    proc.registrar_convocacao(mundo["s"], svc.ler(mundo["s"], sid),
                              {"passo": "CONVOCACAO_1", "acao": "desfazer"}, mundo["dp"])
    assert _passo(svc.ler(mundo["s"], sid), "CONVOCACAO_1")["estado"] == "PENDENTE"


def test_o_comprovante_dos_correios_e_obrigatorio_e_o_print_nao(mundo):
    """17/12/2026, ele: obrigatório o comprovante do 1º e do 2º telegrama; o
    print do WhatsApp ou e-mail, opcional."""
    sid = _abrir(mundo)["id"]
    with pytest.raises(ErroValidacao, match="comprovante dos Correios"):
        _convocar(mundo, sid, "CONVOCACAO_1", 20, "TELEGRAMA", arquivo=None)
    _convocar(mundo, sid, "CONVOCACAO_1", 20, "TELEGRAMA")
    # corrigir depois (o AR voltou) sem mandar arquivo de novo: o anexado vale
    _convocar(mundo, sid, "CONVOCACAO_1", 20, "TELEGRAMA", arquivo=None,
              resultado="ENTREGUE")
    passo = _passo(svc.ler(mundo["s"], sid), "CONVOCACAO_1")
    assert passo["anexo_id"] and "entregue" in passo["detalhe"].lower()
    # a digital passa sem print
    _convocar(mundo, sid, "CONVOCACAO_DIGITAL", 15, "WHATSAPP", arquivo=None)
    assert _passo(svc.ler(mundo["s"], sid), "CONVOCACAO_DIGITAL")["estado"] == "FEITO"
