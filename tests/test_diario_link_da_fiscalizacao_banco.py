# -*- coding: utf-8 -*-
"""O LINK DO DIÁRIO PARA A FISCALIZAÇÃO (01/12/2026).

⚑ O PEDIDO, com as palavras do dono:

    *"A gente precisa disponibilizar para fiscalização o acesso ao diário para
    eles visualizarem o diário e poderem adicionar os comentários da
    fiscalização (…) um link específico para aquele diário, para aquele
    período daquela obra (…) aquele link ele teria um prazo de validade."*

E, escolhendo a forma: *"Era interessante eu acho que só o link mesmo com
prazo. Gerar link do diário com prazo. Acabou (…) expira em, por padrão, 15
dias da geração do link."* Mais: *"contanto que o sistema barre qualquer outra
alteração"* e *"a gente fecha para a empresa, mas a fiscalização poder ainda
colocar essa informação"*.

O QUE ESTE ARQUIVO TRANCA, e a ordem é a da importância:

1. **A porta é estreita.** Quem tem o link lê o período e escreve a observação
   da fiscalização. Mandar `relato` junto não muda o relato — a conferência é
   no servidor, porque campo escondido se mostra com o navegador.
2. **Fora do período não alcança.** Link de março não comenta agosto.
3. **Prazo e revogação funcionam**, e os três "não" (link errado, vencido,
   revogado) são recados diferentes, porque levam a ações diferentes.
4. **Diário FECHADO aceita a observação** — é a parte independente do
   documento, e travá-la pelo fechamento da obra seria impedir justamente ela.
5. **Quem distribui acesso é quem lança o diário**, e só nas obras dele.
"""
from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import text

from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado, ErroValidacao

from conftest import como

pytestmark = pytest.mark.banco

DIA = date(2026, 11, 20)
FORA = date(2026, 10, 5)


@pytest.fixture
def cena(sessao_real):
    from app.apps.erp.core import diario as svc

    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome, contrato) "
        "VALUES ('FISC-1', 'Creche da fiscalização', '77/2026') RETURNING id")).scalar()
    outra = s.execute(text(
        "INSERT INTO obras (codigo, nome) "
        "VALUES ('FISC-2', 'Obra alheia') RETURNING id")).scalar()
    dono = s.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, "
        "                      ve_todas_as_obras, perfil_id) "
        "VALUES ('Marcelo', 'fisc.dono@teste.bws.local', 'x', 'ADMIN', true, true, "
        "        (SELECT id FROM perfis WHERE nome = 'Cargo ADMIN')) "
        "RETURNING id")).scalar()
    s.flush()
    svc.salvar(s, obra, DIA, {"tempo_manha": "BOM", "tempo_tarde": "CHUVOSO",
                              "relato": "Concretagem da laje do bloco A."}, None)
    svc.salvar(s, obra, FORA, {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                               "relato": "Mês anterior."}, None)
    s.flush()
    return {"obra": obra, "outra": outra, "dono": dono}


def _gerar(s, cena, **extra):
    from app.apps.erp.core import diario_fiscal as svc

    dados = {"fiscal_nome": "João da Silva", "fiscal_orgao": "Prefeitura",
             "dias": None}
    dados.update(extra)
    return svc.gerar(s, cena["obra"], date(2026, 11, 1), date(2026, 11, 30),
                     **dados)


# --------------------------------------------------------------- o básico
def test_o_link_nasce_com_quinze_dias(cena, sessao_real):
    """O padrão que ele pediu, dito em número."""
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    assert r["dias"] == svc.DIAS_PADRAO == 15
    assert r["token"]


def test_o_token_nao_fica_guardado(cena, sessao_real):
    """Quem tiver o banco não tem os links — só o resumo deles."""
    r = _gerar(sessao_real, cena)
    guardado = sessao_real.execute(text(
        "SELECT token_resumo FROM diario_links WHERE id = :i"),
        {"i": r["id"]}).scalar()
    assert r["token"] not in guardado
    assert len(guardado) == 64            # SHA-256 em hexadecimal


def test_sem_nome_nao_gera(cena, sessao_real):
    """O nome é o que atribui a observação — sem ele o bloco não vale nada."""
    with pytest.raises(ErroValidacao, match="para quem"):
        _gerar(sessao_real, cena, fiscal_nome="  ")


def test_abrir_traz_o_periodo_e_o_relato(cena, sessao_real):
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    visto = svc.abrir(sessao_real, r["token"], ip="203.0.113.7")
    assert visto["fiscal_nome"] == "João da Silva"
    datas = {d["data"] for d in visto["dias"]}
    assert str(DIA) in datas
    assert str(FORA) not in datas, "o link trouxe dia de fora do período"
    dia = next(d for d in visto["dias"] if d["data"] == str(DIA))
    assert "Concretagem" in dia["relato"]


def test_a_abertura_fica_registrada(cena, sessao_real):
    """É o rastro que sobra num acesso sem login, e por isso é guardado."""
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    svc.abrir(sessao_real, r["token"], ip="203.0.113.7")
    svc.abrir(sessao_real, r["token"], ip="203.0.113.7")
    linha = sessao_real.execute(text(
        "SELECT aberturas, ultimo_ip FROM diario_links WHERE id = :i"),
        {"i": r["id"]}).mappings().first()
    assert linha["aberturas"] == 2
    assert linha["ultimo_ip"] == "203.0.113.7"


# ------------------------------------------------------- escrever, e só isso
def test_a_observacao_grava_com_o_nome_do_link(cena, sessao_real):
    from app.apps.erp.core import diario as d, diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    svc.observar(sessao_real, r["token"], DIA, "Laje conferida. Armadura ok.")
    dia = d.abrir_dia(sessao_real, cena["obra"], DIA)["diario"]
    assert dia["obs_fiscalizacao"].startswith("Laje conferida")
    assert dia["obs_fiscalizacao_por"] == "João da Silva (Prefeitura)"


def test_o_fiscal_nao_mexe_no_relato_da_obra(cena, sessao_real, app_real):
    """⚑ A TRAVA QUE ELE PEDIU, pela porta de fora de verdade.

    A rota pública recebe `data` e `texto`. Mandar `relato` junto não pode
    mudar coisa nenhuma — e isto é conferido pelo HTTP, não chamando a função,
    porque é pelo HTTP que alguém tentaria.
    """
    from app.apps.erp.core import diario as d

    r = _gerar(sessao_real, cena)
    sessao_real.commit()
    resposta = app_real.test_client().post(
        f"/erp/fiscal/{r['token']}/observacao",
        json={"data": str(DIA), "texto": "Visita realizada.",
              "relato": "A OBRA NÃO FEZ NADA", "sem_expediente": True,
              "tempo_manha": "IMPRATICAVEL"})
    assert resposta.status_code == 200, resposta.get_data(as_text=True)[:200]
    dia = d.abrir_dia(sessao_real, cena["obra"], DIA)["diario"]
    assert dia["relato"] == "Concretagem da laje do bloco A."
    assert dia["sem_expediente"] is False
    assert dia["obs_fiscalizacao"] == "Visita realizada."


def test_dia_fora_do_periodo_nao_aceita(cena, sessao_real):
    """Link de novembro não comenta outubro."""
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    with pytest.raises(ErroValidacao, match="fora do período"):
        svc.observar(sessao_real, r["token"], FORA, "Não devia entrar.")


def test_diario_fechado_continua_aceitando_a_fiscalizacao(cena, sessao_real):
    """Pedido dele: *"a gente fecha para a empresa, mas a fiscalização poder
    ainda colocar essa informação."*"""
    from app.apps.erp.core import diario as d, diario_fiscal as svc

    d.fechar(sessao_real, cena["obra"], DIA, None)
    r = _gerar(sessao_real, cena)
    svc.observar(sessao_real, r["token"], DIA, "Visitei depois do fechamento.")
    dia = d.abrir_dia(sessao_real, cena["obra"], DIA)["diario"]
    assert dia["situacao"] == "FECHADO"
    assert dia["obs_fiscalizacao"].startswith("Visitei depois")


# ------------------------------------------------------------ os três "não"
def test_link_errado(cena, sessao_real):
    from app.apps.erp.core import diario_fiscal as svc

    with pytest.raises(ErroNaoEncontrado):
        svc.abrir(sessao_real, "isto-nao-e-um-link")


def test_link_vencido(cena, sessao_real):
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena, dias=1)
    sessao_real.execute(text(
        "UPDATE diario_links SET expira_em = now() - interval '1 day' "
        " WHERE id = :i"), {"i": r["id"]})
    with pytest.raises(ErroValidacao, match="venceu"):
        svc.abrir(sessao_real, r["token"])


def test_link_revogado(cena, sessao_real):
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    svc.revogar(sessao_real, r["id"], None)
    with pytest.raises(ErroValidacao, match="cancelado"):
        svc.abrir(sessao_real, r["token"])


# ------------------------------------------------------- quem pode distribuir
def test_quem_so_olha_o_diario_nao_gera_link(cena, sessao_real, app_real):
    """Distribuir acesso ao diário é de quem lança, não de quem olha."""
    pid = sessao_real.execute(text(
        "INSERT INTO perfis (nome, descricao, ativo) "
        "VALUES ('Só olha o diário', '', true) RETURNING id")).scalar()
    sessao_real.execute(text(
        "INSERT INTO perfil_secoes (perfil_id, secao, nivel) "
        "VALUES (:p, 'obr_diario', 'LER')"), {"p": pid})
    uid = sessao_real.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, "
        "                      ve_todas_as_obras, perfil_id) "
        "VALUES ('Olheiro', 'olheiro@teste.bws.local', 'x', 'CONSULTA', true, "
        "        true, :p) RETURNING id"), {"p": pid}).scalar()
    sessao_real.commit()
    r = como(app_real, uid).post(f"/erp/api/diario/{cena['obra']}/links",
                                 json={"fiscal_nome": "X", "de": "2026-11-01",
                                       "ate": "2026-11-30"})
    assert r.status_code == 403


def test_obra_fora_do_escopo_responde_404(cena, sessao_real, app_real):
    """Fora do escopo é "não encontrado", nunca "sem permissão"."""
    pid = sessao_real.execute(text(
        "INSERT INTO perfis (nome, descricao, ativo) "
        "VALUES ('Lança diário', '', true) RETURNING id")).scalar()
    sessao_real.execute(text(
        "INSERT INTO perfil_secoes (perfil_id, secao, nivel) "
        "VALUES (:p, 'obr_diario', 'EDITAR')"), {"p": pid})
    uid = sessao_real.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, "
        "                      ve_todas_as_obras, perfil_id) "
        "VALUES ('Da obra', 'daobra.fisc@teste.bws.local', 'x', "
        "        'ADMINISTRATIVO_OBRA', true, false, :p) RETURNING id"),
        {"p": pid}).scalar()
    sessao_real.execute(text(
        "INSERT INTO usuario_obras (usuario_id, obra_id) VALUES (:u, :o)"),
        {"u": uid, "o": cena["obra"]})
    sessao_real.commit()
    c = como(app_real, uid)
    assert c.get(f"/erp/api/diario/{cena['obra']}/links").status_code == 200
    assert c.get(f"/erp/api/diario/{cena['outra']}/links").status_code == 404
