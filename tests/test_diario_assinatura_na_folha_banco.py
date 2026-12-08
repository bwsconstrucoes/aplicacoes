# -*- coding: utf-8 -*-
"""OS DOIS LADOS DA FOLHA SAEM IGUAIS — imprimindo de verdade (08/12/2026).

Ele, vendo a janela de quem assina depois da migração 136:

  *"Não tem sentido tratar o mesmo assunto com campos diferentes. A informação
  da empresa difere da da fiscalização. Eu falei. Precisa ter Profissional,
  Título, Conselho (CREA/CAU/RNP) - Registro. Os campos não batem."*

E, fechando o pedido:

  *"Conselho e Registro sai na mesma linha, ok? Não precisa mexer em empresa.
  Reitero, somente Profissional, Título, Conselho e Registro."*

⚠️ **POR QUE ESTE TESTE IMPRIME EM VEZ DE LER O MODELO**, e a lição é do
`test_diario_material_na_folha_banco.py`, de 30/11/2026: ler o template NÃO
prova o que sai na folha. Um nome de campo trocado no Jinja não dá erro — sai
vazio, calado, e a linha da assinatura volta a ficar em branco. Os três
modelos vivem em arquivos diferentes e os três precisam da mesma frase.
"""
from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import text

pytestmark = pytest.mark.banco

# ⚠️ RELATIVA A HOJE, nunca fixa: seis testes desta casa estouraram em 01 e
# 02/12/2026 só porque o calendário andou (ver o `CLAUDE.md`).
def _dia() -> date:
    return date.today()


@pytest.fixture
def obra_assinada(sessao_real):
    s = sessao_real
    obra = s.execute(text(
        "INSERT INTO obras (codigo, nome, cliente, "
        "        responsavel_tecnico, rt_titulo, rt_conselho, rt_registro, "
        "        art_rrt, engenheiro_fiscal, fiscal_titulo, fiscal_conselho, "
        "        fiscal_registro) "
        "VALUES ('ASSIN-FOLHA', 'Obra das assinaturas', 'PREFEITURA DE TAL', "
        "        'Fulano de Tal', 'Engenheiro Civil', 'CREA', 'PE-180.442/D', "
        "        'BR20260012345', "
        "        'Beltrana de Tal', 'Engenheira Civil', 'CAU', 'A12345-6') "
        "RETURNING id")).scalar()
    uid = s.execute(text(
        "INSERT INTO usuarios (nome, email, senha_hash, perfil, ativo, "
        "                      ve_todas_as_obras, perfil_id) "
        "VALUES ('Dono', 'assin.folha@teste.bws.local', 'x', 'ADMIN', true, "
        "        true, (SELECT id FROM perfis WHERE nome = 'Cargo ADMIN')) "
        "RETURNING id")).scalar()
    from app.apps.erp.core import diario as svc
    svc.salvar(s, obra, _dia(), {"tempo_manha": "BOM", "tempo_tarde": "BOM",
                                 "relato": "Serviços do dia."}, None)
    s.flush()
    return {"obra": obra, "usuario": uid}


@pytest.mark.parametrize("modelo", ["bws", "orgao", "completo"])
def test_os_dois_lados_saem_com_titulo_conselho_e_registro(
        obra_assinada, app_real, modelo):
    """Imprime de verdade, nos três modelos.

    ⚑ O QUE ESTAVA TORTO ANTES: a contratada saía com as palavras fixas
    "Responsável técnico" e um "CREA" SUPOSTO na frente do número (o campo
    antigo era texto livre); a fiscalização saía com o título e o conselho
    que a pessoa escolheu. Mesmo assunto, duas descrições, uma ao lado da
    outra na mesma folha.
    """
    from conftest import como

    dia = _dia()
    r = como(app_real, obra_assinada["usuario"]).get(
        f"/erp/obras/diario/papel/{obra_assinada['obra']}"
        f"?de={dia}&ate={dia}&todos=1&modelo={modelo}")
    assert r.status_code == 200
    folha = r.get_data(as_text=True)

    assert "Fulano de Tal" in folha, f"{modelo}: sumiu quem assina pela obra"
    assert "Beltrana de Tal" in folha, f"{modelo}: sumiu quem fiscaliza"
    # Conselho e registro JUNTOS, numa parte só — pedido dele.
    assert "CREA - PE-180.442/D" in folha, (
        f"{modelo}: o conselho e o registro da contratada não saíram juntos")
    assert "CAU - A12345-6" in folha, (
        f"{modelo}: o conselho e o registro da fiscalização não saíram juntos")
    # O TÍTULO dos dois, que antes só a fiscalização tinha.
    assert "Engenheiro Civil" in folha, f"{modelo}: sem o título da contratada"
    assert "Engenheira Civil" in folha, f"{modelo}: sem o título do fiscal"
    # ⚠️ A ART NÃO ENTRA na linha de quem assina. Ele: *"eu falei que era pra
    # ficar o número da ART?"* "Somente" é lista fechada.
    assert "BR20260012345" not in folha, (
        f"{modelo}: a ART voltou para a linha de quem assina")


def test_a_frase_antiga_nao_sobrou_em_nenhum_modelo(obra_assinada, app_real):
    """As palavras fixas "Responsável técnico ·" seguidas de um CREA suposto
    eram o defeito. Se voltarem, os dois lados tornam a divergir."""
    from conftest import como

    dia = _dia()
    for modelo in ("bws", "orgao", "completo"):
        folha = como(app_real, obra_assinada["usuario"]).get(
            f"/erp/obras/diario/papel/{obra_assinada['obra']}"
            f"?de={dia}&ate={dia}&todos=1&modelo={modelo}").get_data(as_text=True)
        assert "Responsável técnico · CREA" not in folha, (
            f"{modelo}: voltou o 'CREA' suposto na frente do número")
