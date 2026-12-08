# -*- coding: utf-8 -*-
"""A OBSERVAÇÃO DA FISCALIZAÇÃO: quem escreve, e quem pode apagar (08/12/2026).

⚑ O CASO REAL, contado por ele:

  *"Tem um diário que alguém registrou, alguém que não era da fiscalização fez
  um registro em observações da fiscalização. Esse registro ele só pode estar
  aberto para o administrador e para mais ninguém, apenas para quando a gente
  disponibilizar o link para a fiscalização, para ela fazer a anotação. (…)
  Tem a informação que a obra não edita, ok, está correto, mas eu como
  administrador, eu preciso poder apagar."*

⚠️ **O BURACO ERA DE PERMISSÃO, não de regra.** `core/diario.py` já impedia a
obra de escrever no campo da fiscalização pelo caminho do `salvar` — mas a
ROTA da observação exigia só `ver_diario`, então quem abrisse o diário via a
caixa "escrever como fiscalização" e podia usá-la. O campo inteiro existe
porque a obra não mexe nele; bastava isso para o valor do registro cair.

O QUE ESTE ARQUIVO TRANCA:

1. A ação `observar_fiscalizacao` é **só do ADMIN** — nem quem lança o diário
   a tem.
2. O administrador **apaga**, e o texto apagado **fica na trilha**.
3. Apagar não é editar: ou o registro fica como a fiscalização escreveu, ou
   sai inteiro.
"""
from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import text

from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado, ErroValidacao

pytestmark = pytest.mark.banco


def _hoje() -> date:
    return date.today()


@pytest.fixture
def obra_com_obs(sessao_real):
    """Uma obra com um diário do dia e uma observação já registrada."""
    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome) "
        "VALUES ('OBSFISC', 'Obra da observação') RETURNING id")).scalar()
    from app.apps.erp.core import diario as svc
    svc.salvar(s, obra, _hoje(), {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                                  "relato": "Serviços do dia."}, None)
    svc.observar_como_fiscalizacao(
        s, obra, _hoje(), "Obra embargada por falta de EPI.", None,
        por="Quem não devia ter escrito")
    s.flush()
    return obra


# ---------------------------------------------------------------------------
# 1. QUEM PODE
# ---------------------------------------------------------------------------
def test_escrever_como_fiscalizacao_e_so_do_administrador():
    """⚠️ A AÇÃO ERA `ver_diario`, e era isso que abria a caixa para todo
    mundo que enxergasse o diário."""
    from app.apps.erp.core.auth.permissoes import PERMISSOES
    from app.apps.erp.db.models.cadastros import PerfilUsuario as P

    assert PERMISSOES["observar_fiscalizacao"] == {P.ADMIN}


def test_quem_lanca_o_diario_NAO_escreve_pela_fiscalizacao():
    """O administrativo da obra lança o diário inteiro — e justamente por isso
    não pode assinar no lugar de quem fiscaliza o trabalho dele."""
    from app.apps.erp.core.auth.permissoes import PERMISSOES
    from app.apps.erp.db.models.cadastros import PerfilUsuario as P

    for perfil in (P.ADMINISTRATIVO_OBRA, P.SUPERVISOR_OBRA, P.GESTOR_OBRA):
        assert perfil in PERMISSOES["lancar_diario"], (
            f"{perfil} tem de lançar diário")
        assert perfil not in PERMISSOES["observar_fiscalizacao"], (
            f"{perfil} não pode escrever no lugar da fiscalização")


def test_o_parceiro_tambem_nao_escreve_mais_por_aqui():
    """⚑ Ele entrava por este caminho antes do LINK existir (01/12/2026).
    Hoje a fiscalização entra pelo link nominal com prazo, que não passa por
    permissão nenhuma — e o perfil PARCEIRO continua LENDO o diário."""
    from app.apps.erp.core.auth.permissoes import PERMISSOES
    from app.apps.erp.db.models.cadastros import PerfilUsuario as P

    assert P.PARCEIRO in PERMISSOES["ver_diario"]
    assert P.PARCEIRO not in PERMISSOES["observar_fiscalizacao"]


def test_quem_observa_consegue_abrir_a_tela_do_diario():
    """Marcar alguém e ele não conseguir entrar seria uma armadilha."""
    from app.apps.erp.core.auth.permissoes import ACOES_IMPLICADAS

    assert "observar_fiscalizacao" in ACOES_IMPLICADAS["ver_diario"]


def test_o_administrador_nao_perde_isto_por_migracao_pendente():
    """⚠️ O CASO REAL, poucas horas depois de a ação nascer: ele abriu a tela
    para apagar um registro indevido e **o botão não estava lá**.

    A causa era a ORDEM DAS COISAS, não a regra: o código sobe para o Render
    na publicação, e a seção nova só chega ao perfil "Administrador" quando o
    botão "Aplicar atualizações do banco" é apertado. Entre uma coisa e
    outra, quem decide é o perfil do cadastro — que ainda não tinha a seção.
    O administrador ficou sem a ação justamente na janela em que precisava.

    Deixar o único administrador sem o conserto não é decisão, é acidente —
    o mesmo raciocínio que já protegia `configurar`, `gerir_usuarios` e
    `ver_erp`.
    """
    from app.apps.erp.core.auth.permissoes import (PROTEGIDAS_DO_ADMIN,
                                                   decidir)
    from app.apps.erp.db.models.cadastros import PerfilUsuario as P

    assert "observar_fiscalizacao" in PROTEGIDAS_DO_ADMIN
    # perfil do cadastro SEM a seção nova — a migração ainda não rodou
    perfil_antigo = {"ver_erp", "configurar", "ver_diario", "lancar_diario"}
    assert decidir(P.ADMIN, "observar_fiscalizacao", {}, perfil_antigo)
    # e isso não vaza para mais ninguém
    assert not decidir(P.ADMINISTRATIVO_OBRA, "observar_fiscalizacao", {},
                       perfil_antigo)


# ---------------------------------------------------------------------------
# 2. APAGAR
# ---------------------------------------------------------------------------
def test_o_administrador_apaga_o_registro(sessao_real, obra_com_obs):
    from app.apps.erp.core import diario as svc

    r = svc.apagar_observacao_da_fiscalizacao(
        sessao_real, obra_com_obs, _hoje(), None)
    sessao_real.flush()
    assert "EPI" in r["apagou"]
    dia = svc.abrir_dia(sessao_real, obra_com_obs, _hoje())
    assert dia["diario"]["obs_fiscalizacao"] == ""
    assert dia["diario"]["obs_fiscalizacao_por"] == ""


def test_o_texto_apagado_fica_na_trilha(sessao_real, obra_com_obs):
    """⚠️ Diário é documento. Registro que some sem rastro é pior que registro
    indevido — por isso o evento guarda o texto inteiro e de quem era."""
    import json

    from app.apps.erp.core import diario as svc

    svc.apagar_observacao_da_fiscalizacao(
        sessao_real, obra_com_obs, _hoje(), None)
    sessao_real.flush()
    linha = sessao_real.execute(text(
        "SELECT acao, detalhe FROM eventos WHERE entidade_tipo = 'diario_obra' "
        " ORDER BY id DESC LIMIT 1")).mappings().first()
    assert linha["acao"] == "APAGADA_OBS_FISCALIZACAO"
    dados = linha["detalhe"]
    if isinstance(dados, str):
        dados = json.loads(dados)
    assert "EPI" in dados["texto_apagado"]
    assert dados["era_de"] == "Quem não devia ter escrito"


def test_apagar_onde_nao_ha_nada_e_recusado(sessao_real):
    """Recusa com recado, não com erro de sistema."""
    from app.apps.erp.core import diario as svc

    obra = sessao_real.execute(text(
        "INSERT INTO obras (codigo, nome) VALUES ('OBSFISC2', 'Sem obs') "
        "RETURNING id")).scalar()
    svc.salvar(sessao_real, obra, _hoje(), {"tempo_manha": "BOM",
                                            "tempo_tarde": "BOM",
                                            "relato": "Serviços."}, None)
    sessao_real.flush()
    with pytest.raises(ErroValidacao):
        svc.apagar_observacao_da_fiscalizacao(sessao_real, obra, _hoje(), None)


def test_apagar_em_dia_sem_diario_responde_nao_encontrado(sessao_real,
                                                          obra_com_obs):
    from datetime import timedelta

    from app.apps.erp.core import diario as svc

    with pytest.raises(ErroNaoEncontrado):
        svc.apagar_observacao_da_fiscalizacao(
            sessao_real, obra_com_obs, _hoje() - timedelta(days=400), None)


def test_apagar_um_dia_nao_mexe_no_dia_seguinte(sessao_real, obra_com_obs):
    """"Tem um determinado dia que eu quero apagar" — UM dia."""
    from datetime import timedelta

    from app.apps.erp.core import diario as svc

    outro = _hoje() - timedelta(days=1)
    svc.salvar(sessao_real, obra_com_obs, outro,
               {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                "relato": "Véspera."}, None)
    svc.observar_como_fiscalizacao(sessao_real, obra_com_obs, outro,
                                   "Esta é da fiscalização de verdade.", None,
                                   por="Fiscal do contrato")
    sessao_real.flush()
    svc.apagar_observacao_da_fiscalizacao(sessao_real, obra_com_obs, _hoje(),
                                          None)
    sessao_real.flush()
    assert svc.abrir_dia(sessao_real, obra_com_obs, outro)["diario"][
        "obs_fiscalizacao"] == "Esta é da fiscalização de verdade."


def test_o_relato_da_obra_nao_e_tocado_ao_apagar(sessao_real, obra_com_obs):
    """Apagar a observação da fiscalização é cirúrgico: o diário do dia
    continua inteiro."""
    from app.apps.erp.core import diario as svc

    svc.apagar_observacao_da_fiscalizacao(sessao_real, obra_com_obs, _hoje(),
                                          None)
    sessao_real.flush()
    assert svc.abrir_dia(sessao_real, obra_com_obs, _hoje())["diario"][
        "relato"] == "Serviços do dia."
