# -*- coding: utf-8 -*-
"""APAGAR UM ADITIVO REGISTRADO ERRADO (08/12/2026).

⚑ O PEDIDO, dele:

  *"Eu adicionei um aditivo, registrei um aditivo numa determinada obra, mas
  eu fiz errado e não consigo excluir."*

O registro existia desde a migração 009 e **nunca teve o par**. E errar ali
não é detalhe: o aditivo muda o VALOR VIGENTE do contrato, que é o número que
a medição, a nota e o relatório da obra usam.

⚠️ **O QUE VOLTA SOZINHO E O QUE NÃO VOLTA** — a diferença é de desenho, e é
o que estes testes trancam:

  · o **valor** vigente é uma SOMA feita na hora (original + aditivos): apagar
    o aditivo conserta o valor sem mais nada;
  · a **vigência**, não: o aditivo de prazo ESCREVE `obras.vigencia_fim`, e a
    data anterior some. O desfazer vai buscá-la no evento do registro (desde
    hoje) ou no aditivo anterior que ainda existe. Não achando, a vigência
    FICA COMO ESTÁ e quem apagou é avisado — inventar data de contrato é pior
    que deixar a pessoa corrigir à mão.
"""
from __future__ import annotations

from datetime import date, timedelta

import pytest
from sqlalchemy import text

from app.apps.erp.core import aditivos as svc
from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado

pytestmark = pytest.mark.banco


def _hoje() -> date:
    return date.today()


@pytest.fixture
def obra(sessao_real):
    return sessao_real.execute(text(
        "INSERT INTO obras (codigo, nome, valor_contrato, vigencia_fim) "
        "VALUES ('ADIT-1', 'Obra do aditivo', 100000, :v) RETURNING id"),
        {"v": _hoje() + timedelta(days=90)}).scalar()


def _aditivo(s, obra_id, **kw):
    campos = {"numero": "01", "tipo": "VALOR", "valor": 0, "dias": 0,
              "nova_vigencia_fim": None, "objeto": None, "anexo_id": None,
              "dias_execucao": 0, "nova_data_termino": None,
              "valor_acrescimo": 0, "valor_supressao": 0, "valor_reajuste": 0}
    campos.update(kw)
    return s.execute(text(
        "INSERT INTO obra_aditivos (obra_id, numero, tipo, valor, dias, "
        "        nova_vigencia_fim, objeto, anexo_id, dias_execucao, "
        "        nova_data_termino, valor_acrescimo, valor_supressao, "
        "        valor_reajuste) "
        "VALUES (:o, :numero, :tipo, :valor, :dias, :nova_vigencia_fim, "
        "        :objeto, :anexo_id, :dias_execucao, :nova_data_termino, "
        "        :valor_acrescimo, :valor_supressao, :valor_reajuste) "
        "RETURNING id"),
        {"o": obra_id, **campos}).scalar()


# ---------------------------------------------------------------------------
# 1. O valor se conserta sozinho
# ---------------------------------------------------------------------------
def test_apagar_o_aditivo_tira_o_valor_dele_da_soma(sessao_real, obra):
    a = _aditivo(sessao_real, obra, valor=25000)
    sessao_real.flush()
    assert _soma(sessao_real, obra) == 25000

    svc.apagar(sessao_real, obra, a, None)
    sessao_real.flush()
    assert _soma(sessao_real, obra) == 0


def _soma(s, obra_id) -> float:
    return float(s.execute(text(
        "SELECT COALESCE(sum(valor), 0) FROM obra_aditivos WHERE obra_id = :o"),
        {"o": obra_id}).scalar())


def test_apagar_um_nao_mexe_nos_outros(sessao_real, obra):
    """"Fiz errado" é UM aditivo, não a lista toda."""
    certo = _aditivo(sessao_real, obra, numero="01", valor=10000)
    errado = _aditivo(sessao_real, obra, numero="02", valor=99999)
    sessao_real.flush()
    svc.apagar(sessao_real, obra, errado, None)
    sessao_real.flush()
    assert _soma(sessao_real, obra) == 10000
    assert sessao_real.execute(text(
        "SELECT numero FROM obra_aditivos WHERE id = :a"),
        {"a": certo}).scalar() == "01"


# ---------------------------------------------------------------------------
# 2. A vigência, que é o caso difícil
# ---------------------------------------------------------------------------
def _vigencia(s, obra_id):
    return s.execute(text("SELECT vigencia_fim FROM obras WHERE id = :o"),
                     {"o": obra_id}).scalar()


def test_a_vigencia_volta_pelo_aditivo_anterior(sessao_real, obra):
    """Dois aditivos de prazo: apagando o último, vale o anterior."""
    primeiro = _hoje() + timedelta(days=120)
    segundo = _hoje() + timedelta(days=200)
    _aditivo(sessao_real, obra, numero="01", tipo="PRAZO", dias=30,
             nova_vigencia_fim=primeiro)
    ultimo = _aditivo(sessao_real, obra, numero="02", tipo="PRAZO", dias=80,
                      nova_vigencia_fim=segundo)
    sessao_real.execute(text("UPDATE obras SET vigencia_fim = :v WHERE id = :o"),
                        {"v": segundo, "o": obra})
    sessao_real.flush()

    r = svc.apagar(sessao_real, obra, ultimo, None)
    sessao_real.flush()
    assert r["vigencia"]["mexeu"] is True
    assert _vigencia(sessao_real, obra) == primeiro


def test_sem_de_onde_tirar_a_vigencia_FICA_e_quem_apagou_e_avisado(
        sessao_real, obra):
    """⚠️ A PARTE QUE NÃO SE INVENTA. Era o primeiro aditivo de prazo, e a
    data original do contrato foi sobrescrita por ele — não existe mais.
    Chutar uma data de contrato é pior que avisar e deixar corrigir."""
    nova = _hoje() + timedelta(days=200)
    a = _aditivo(sessao_real, obra, tipo="PRAZO", dias=110,
                 nova_vigencia_fim=nova)
    sessao_real.execute(text("UPDATE obras SET vigencia_fim = :v WHERE id = :o"),
                        {"v": nova, "o": obra})
    sessao_real.flush()

    r = svc.apagar(sessao_real, obra, a, None)
    sessao_real.flush()
    assert r["vigencia"]["mexeu"] is True
    assert r["vigencia"]["voltou_para"] is None
    assert _vigencia(sessao_real, obra) == nova, (
        "a vigência não pode ser apagada nem chutada — a tela avisa")


def test_aditivo_de_prazo_ja_substituido_nao_puxa_a_vigencia(sessao_real, obra):
    """Quem manda na vigência é o ÚLTIMO que a moveu. Apagar um aditivo de
    prazo antigo não pode trazer a data dele de volta."""
    antigo = _hoje() + timedelta(days=120)
    atual = _hoje() + timedelta(days=200)
    velho = _aditivo(sessao_real, obra, numero="01", tipo="PRAZO",
                     nova_vigencia_fim=antigo)
    _aditivo(sessao_real, obra, numero="02", tipo="PRAZO",
             nova_vigencia_fim=atual)
    sessao_real.execute(text("UPDATE obras SET vigencia_fim = :v WHERE id = :o"),
                        {"v": atual, "o": obra})
    sessao_real.flush()

    r = svc.apagar(sessao_real, obra, velho, None)
    sessao_real.flush()
    assert r["vigencia"]["mexeu"] is False
    assert _vigencia(sessao_real, obra) == atual


def test_aditivo_so_de_valor_nao_encosta_na_vigencia(sessao_real, obra):
    antes = _vigencia(sessao_real, obra)
    a = _aditivo(sessao_real, obra, valor=5000)
    sessao_real.flush()
    r = svc.apagar(sessao_real, obra, a, None)
    sessao_real.flush()
    assert r["vigencia"]["mexeu"] is False
    assert _vigencia(sessao_real, obra) == antes


# ---------------------------------------------------------------------------
# 3. A trilha, e as recusas
# ---------------------------------------------------------------------------
def test_o_aditivo_apagado_fica_inteiro_na_trilha(sessao_real, obra):
    """Contrato é documento: desfazer não pode ser mais silencioso que fazer."""
    import json

    a = _aditivo(sessao_real, obra, numero="07", tipo="SUPRESSAO",
                 valor=-3000, objeto="supressão de serviço")
    sessao_real.flush()
    svc.apagar(sessao_real, obra, a, None)
    sessao_real.flush()
    linha = sessao_real.execute(text(
        "SELECT acao, detalhe FROM eventos WHERE entidade_tipo = 'obra' "
        "   AND entidade_id = :o ORDER BY id DESC LIMIT 1"),
        {"o": obra}).mappings().first()
    assert linha["acao"] == "ADITIVO_APAGADO"
    d = linha["detalhe"]
    if isinstance(d, str):
        d = json.loads(d)
    assert d["numero"] == "07" and d["tipo"] == "SUPRESSAO"
    assert d["objeto"] == "supressão de serviço"


def test_aditivo_de_outra_obra_responde_nao_encontrado(sessao_real, obra):
    """Fora do escopo responde "não encontrado", nunca "sem permissão": dizer
    "existe mas não é seu" já é contar que existe."""
    outra = sessao_real.execute(text(
        "INSERT INTO obras (codigo, nome) VALUES ('ADIT-2', 'Outra') "
        "RETURNING id")).scalar()
    a = _aditivo(sessao_real, outra, valor=1000)
    sessao_real.flush()
    with pytest.raises(ErroNaoEncontrado):
        svc.apagar(sessao_real, obra, a, None)


def test_aditivo_que_nao_existe_responde_nao_encontrado(sessao_real, obra):
    with pytest.raises(ErroNaoEncontrado):
        svc.apagar(sessao_real, obra, 99999999, None)


def test_o_anexo_nao_e_apagado_junto(sessao_real, obra):
    """O documento vive no Arquivo, que tem regra e trilha próprias. Apagar
    aditivo não é apagar o PDF que alguém guardou — a regra nem encosta na
    tabela de arquivos."""
    from pathlib import Path

    a = _aditivo(sessao_real, obra, valor=1000)
    sessao_real.flush()
    r = svc.apagar(sessao_real, obra, a, None)
    assert r["tinha_anexo"] is False
    regra = (Path(__file__).resolve().parents[1]
             / "app/apps/erp/core/aditivos.py").read_text(encoding="utf-8")
    assert "DELETE FROM arquivos" not in regra


# ---------------------------------------------------------------------------
# 4. A TELA: o tipo manda nos campos, e "objeto" virou observação
# ---------------------------------------------------------------------------
def test_o_que_o_aditivo_TEM_decide_os_campos_da_tela():
    """Ele, duas vezes. Primeiro: *"não tem nenhuma relação do tipo de aditivo
    com os campos (…) não precisa de ter todos."* Depois, com um documento na
    mão: *"não tem limite para o que pode ser colocado dentro do aditivo (…)
    um único aditivo ele pode ter acréscimo, pode ter supressão, pode ter
    vigência, execução."*

    ⚠️ Por isso a caixinha de TIPO saiu: ela obrigava a escolher um só.
    """
    from pathlib import Path

    tela = (Path(__file__).resolve().parents[1]
            / "app/apps/erp/templates/erp_obras.html").read_text(encoding="utf-8")
    assert "function aditivoPeloTipo" in tela
    for caixa in ("a-tem-acrescimo", "a-tem-supressao", "a-tem-reajuste",
                  "a-tem-exec", "a-tem-vig"):
        assert caixa in tela, f"falta marcar {caixa}"
    assert 'id="a-tipo"' not in tela, "a caixinha única de tipo voltou"


def test_campo_escondido_nao_viaja_no_aditivo():
    """Um valor digitado antes de trocar o tipo viraria aditivo de valor num
    aditivo de prazo."""
    from pathlib import Path

    tela = (Path(__file__).resolve().parents[1]
            / "app/apps/erp/templates/erp_obras.html").read_text(encoding="utf-8")
    assert 'valor_acrescimo: tem("a-tem-acrescimo")' in tela
    assert 'valor_supressao: tem("a-tem-supressao")' in tela
    assert 'dias: vig ? els("a-dias").value : 0' in tela
    assert 'dias_execucao: exec ? els("a-dias-exec").value : 0' in tela


def test_o_aditivo_nao_fala_mais_em_objeto_do_contrato():
    """Ele: *"precisa objeto? Não vai alterar o objeto do contrato. Acho que
    aqui deveria ser, talvez, a observação."*"""
    from pathlib import Path

    tela = (Path(__file__).resolve().parents[1]
            / "app/apps/erp/templates/erp_obras.html").read_text(encoding="utf-8")
    bloco = tela[tela.index('id="a-titulo-form"'):]
    bloco = bloco[:bloco.index("a-salvar")]
    assert "<label>Observação</label>" in bloco
    assert "<label>Objeto</label>" not in bloco


# ---------------------------------------------------------------------------
# 5. EXECUÇÃO E VIGÊNCIA SÃO DATAS DIFERENTES — migração 140 (08/12/2026)
#
# Ele: *"tem dois tipos de aditivo de prazo. Tem de vigência e de execução. O
# de execução, ele impacta no diário de obras, na contabilidade do término da
# obra. E o de vigência não. E aí não tem essa diferenciação."*
#
# ⚠️ O EFEITO ERA SILENCIOSO: quem aditivava a EXECUÇÃO registrava certo e o
# diário continuava contando contra o término antigo — "dia 234 de 361" e
# "faltam 12 dias" saindo errados na folha que a fiscalização assina.
# ---------------------------------------------------------------------------
def _termino(s, obra_id):
    return s.execute(text("SELECT data_termino FROM obras WHERE id = :o"),
                     {"o": obra_id}).scalar()


def test_o_aditivo_de_execucao_move_o_TERMINO_que_o_diario_conta(sessao_real,
                                                                 obra):
    """ESTE É O TESTE DO PEDIDO: é `data_termino` que o diário lê."""
    from app.apps.erp.core import diario as dsvc

    comeco = _hoje() - timedelta(days=10)
    fim_velho = _hoje() + timedelta(days=20)
    sessao_real.execute(text(
        "UPDATE obras SET data_inicio = :i, data_termino = :f WHERE id = :o"),
        {"i": comeco, "f": fim_velho, "o": obra})
    sessao_real.flush()
    antes = dsvc.cabecalho(sessao_real, obra, _hoje())["prazo"]["faltam"]

    fim_novo = fim_velho + timedelta(days=45)
    a = _aditivo(sessao_real, obra, tipo="PRAZO", dias_execucao=45,
                 nova_data_termino=fim_novo)
    sessao_real.execute(text(
        "UPDATE obras SET data_termino = :f WHERE id = :o"),
        {"f": fim_novo, "o": obra})
    sessao_real.flush()
    assert dsvc.cabecalho(sessao_real, obra, _hoje())["prazo"]["faltam"] \
        == antes + 45

    # e apagando o aditivo, o término volta
    r = svc.apagar(sessao_real, obra, a, None)
    sessao_real.flush()
    assert r["execucao"]["mexeu"] is True


def test_o_aditivo_de_VIGENCIA_nao_mexe_no_termino(sessao_real, obra):
    """A outra metade: estender a validade do contrato não estica a obra."""
    fim = _hoje() + timedelta(days=20)
    sessao_real.execute(text(
        "UPDATE obras SET data_termino = :f WHERE id = :o"),
        {"f": fim, "o": obra})
    nova_vig = _hoje() + timedelta(days=300)
    a = _aditivo(sessao_real, obra, tipo="PRAZO", dias=90,
                 nova_vigencia_fim=nova_vig)
    sessao_real.execute(text(
        "UPDATE obras SET vigencia_fim = :v WHERE id = :o"),
        {"v": nova_vig, "o": obra})
    sessao_real.flush()
    assert _termino(sessao_real, obra) == fim

    r = svc.apagar(sessao_real, obra, a, None)
    sessao_real.flush()
    assert r["execucao"]["mexeu"] is False
    assert r["vigencia"]["mexeu"] is True
    assert _termino(sessao_real, obra) == fim


def test_as_duas_datas_voltam_cada_uma_pela_sua(sessao_real, obra):
    """Um aditivo que estica as duas, e cada uma volta por conta própria."""
    t1 = _hoje() + timedelta(days=30)
    v1 = _hoje() + timedelta(days=60)
    t2 = _hoje() + timedelta(days=90)
    v2 = _hoje() + timedelta(days=150)
    _aditivo(sessao_real, obra, numero="01", tipo="PRAZO",
             nova_data_termino=t1, nova_vigencia_fim=v1)
    ultimo = _aditivo(sessao_real, obra, numero="02", tipo="PRAZO",
                      nova_data_termino=t2, nova_vigencia_fim=v2)
    sessao_real.execute(text(
        "UPDATE obras SET data_termino = :t, vigencia_fim = :v WHERE id = :o"),
        {"t": t2, "v": v2, "o": obra})
    sessao_real.flush()

    svc.apagar(sessao_real, obra, ultimo, None)
    sessao_real.flush()
    assert _termino(sessao_real, obra) == t1
    assert _vigencia(sessao_real, obra) == v1


def test_a_tela_separa_execucao_de_vigencia():
    from pathlib import Path

    tela = (Path(__file__).resolve().parents[1]
            / "app/apps/erp/templates/erp_obras.html").read_text(encoding="utf-8")
    assert "a-tem-exec" in tela and "a-tem-vig" in tela, (
        "execução e vigência têm de poder ser marcadas separadamente")
    assert "Novo término da obra" in tela
    assert "Dias de execução" in tela
    assert "nova_data_termino" in tela


# ---------------------------------------------------------------------------
# 6. CORRIGIR, e não só apagar (08/12/2026)
#
# Ele: *"e o que pode ser apagado é para poder ser editado também. Cadê a
# lógica de sistema, porra?"*
# ---------------------------------------------------------------------------
def test_corrigir_o_aditivo_sem_apagar_e_recadastrar(sessao_real, obra):
    a = _aditivo(sessao_real, obra, numero="01", tipo="VALOR", valor=1000)
    sessao_real.flush()
    svc.editar(sessao_real, obra, a, {"numero": "01", "tipo": "VALOR",
                                      "valor": 2500,
                                      "objeto": "corrigido"}, None)
    sessao_real.flush()
    linha = sessao_real.execute(text(
        "SELECT valor, objeto FROM obra_aditivos WHERE id = :a"),
        {"a": a}).mappings().first()
    assert float(linha["valor"]) == 2500
    assert linha["objeto"] == "corrigido"


def test_corrigir_a_data_de_execucao_move_o_termino(sessao_real, obra):
    """O caso dele: o aditivo 01 era só vigência e passa a ser os dois."""
    v = _hoje() + timedelta(days=200)
    t = _hoje() + timedelta(days=120)
    sessao_real.execute(text(
        "UPDATE obras SET vigencia_fim = :v, data_termino = :t WHERE id = :o"),
        {"v": v, "t": _hoje() + timedelta(days=20), "o": obra})
    a = _aditivo(sessao_real, obra, numero="01", tipo="PRAZO", dias=90,
                 nova_vigencia_fim=v)
    sessao_real.flush()

    svc.editar(sessao_real, obra, a, {
        "numero": "01", "tipo": "PRAZO", "valor": 0, "dias": 90,
        "dias_execucao": 100, "nova_vigencia_fim": v,
        "nova_data_termino": t}, None)
    sessao_real.flush()
    assert _termino(sessao_real, obra) == t, (
        "o término da obra tem de acompanhar — é ele que o diário conta")
    assert _vigencia(sessao_real, obra) == v


def test_tirar_a_data_na_correcao_devolve_a_anterior(sessao_real, obra):
    """Se a data sai do aditivo, a obra volta para o que havia antes."""
    antiga = _hoje() + timedelta(days=100)
    nova = _hoje() + timedelta(days=300)
    _aditivo(sessao_real, obra, numero="01", tipo="PRAZO",
             nova_vigencia_fim=antiga)
    a = _aditivo(sessao_real, obra, numero="02", tipo="PRAZO",
                 nova_vigencia_fim=nova)
    sessao_real.execute(text("UPDATE obras SET vigencia_fim = :v WHERE id = :o"),
                        {"v": nova, "o": obra})
    sessao_real.flush()

    svc.editar(sessao_real, obra, a, {"numero": "02", "tipo": "VALOR",
                                      "valor": 500,
                                      "nova_vigencia_fim": None}, None)
    sessao_real.flush()
    assert _vigencia(sessao_real, obra) == antiga


def test_corrigir_aditivo_antigo_nao_rouba_a_data_do_mais_novo(sessao_real,
                                                               obra):
    """Quem manda na data é o ÚLTIMO que a moveu."""
    antiga = _hoje() + timedelta(days=100)
    atual = _hoje() + timedelta(days=300)
    velho = _aditivo(sessao_real, obra, numero="01", tipo="PRAZO",
                     nova_vigencia_fim=antiga)
    _aditivo(sessao_real, obra, numero="02", tipo="PRAZO",
             nova_vigencia_fim=atual)
    sessao_real.execute(text("UPDATE obras SET vigencia_fim = :v WHERE id = :o"),
                        {"v": atual, "o": obra})
    sessao_real.flush()

    svc.editar(sessao_real, obra, velho, {
        "numero": "01", "tipo": "PRAZO",
        "nova_vigencia_fim": _hoje() + timedelta(days=150)}, None)
    sessao_real.flush()
    assert _vigencia(sessao_real, obra) == atual


def test_a_correcao_guarda_o_antes_e_o_depois(sessao_real, obra):
    """"Fulano mudou o aditivo 01" sem dizer de quê não serve para nada."""
    import json

    a = _aditivo(sessao_real, obra, numero="01", valor=1000)
    sessao_real.flush()
    svc.editar(sessao_real, obra, a, {"numero": "01", "tipo": "VALOR",
                                      "valor": 7000}, None)
    sessao_real.flush()
    linha = sessao_real.execute(text(
        "SELECT acao, detalhe FROM eventos WHERE entidade_tipo = 'obra' "
        "   AND entidade_id = :o ORDER BY id DESC LIMIT 1"),
        {"o": obra}).mappings().first()
    assert linha["acao"] == "ADITIVO_EDITADO"
    d = linha["detalhe"]
    if isinstance(d, str):
        d = json.loads(d)
    assert d["mudou"]["valor"]["de"].startswith("1000")
    assert d["mudou"]["valor"]["para"].startswith("7000")


def test_corrigir_aditivo_de_outra_obra_responde_nao_encontrado(sessao_real,
                                                                obra):
    outra = sessao_real.execute(text(
        "INSERT INTO obras (codigo, nome) VALUES ('ADIT-3', 'Outra') "
        "RETURNING id")).scalar()
    a = _aditivo(sessao_real, outra, valor=1000)
    sessao_real.flush()
    with pytest.raises(ErroNaoEncontrado):
        svc.editar(sessao_real, obra, a, {"numero": "01", "tipo": "VALOR"}, None)


# ---------------------------------------------------------------------------
# 7. ⚠️ A JANELA QUE SÓ CONFIRMA — o defeito de uma linha que derrubou 6 telas
# ---------------------------------------------------------------------------
def test_a_janela_de_confirmar_funciona_sem_campos():
    """Ele: *"tá aparecendo o botão de apagar, mas não apaga."*

    `perguntar()` recebia `campos` sem valor padrão, e `campos.map(...)`
    estourava ANTES de a janela abrir. O efeito era o pior possível: o botão
    não fazia nada — sem erro, sem janela, sem recado. Seis telas chamavam
    assim (obras, empreitas, colaboradores, solicitações do DP,
    contabilidade e cargos).
    """
    from pathlib import Path

    base = (Path(__file__).resolve().parents[1]
            / "app/apps/erp/templates/erp_base.html").read_text(encoding="utf-8")
    assert "function perguntar({titulo, campos = []" in base, (
        "janela que só confirma não tem campo nenhum — o padrão tem de ser []")


# ---------------------------------------------------------------------------
# 8. UM ADITIVO PODE TER DE TUDO AO MESMO TEMPO — migração 142 (09/12/2026)
#
# Ele, com um documento na mão: *"não tem limite para o que pode ser colocado
# dentro do aditivo. (…) recebi um agora que é valor, acréscimo de valor e
# vigência. Então, um único aditivo ele pode ter acréscimo, pode ter
# supressão, pode ter vigência, execução, enfim, pode ser de várias formas."*
# ---------------------------------------------------------------------------
def test_o_liquido_e_acrescimo_mais_reajuste_menos_supressao():
    assert svc.liquido(1000, 300, 50) == 750
    assert svc.liquido(0, 500, 0) == -500
    # as partes entram sempre positivas; quem subtrai é a conta
    assert svc.liquido(1000, -300, 0) == 700


def test_o_tipo_e_derivado_do_que_o_aditivo_tem():
    """`tipo` deixou de MANDAR e passou a DESCREVER."""
    assert svc.tipo_pelo_conteudo(1000, 0, 0, False, False) == "VALOR"
    assert svc.tipo_pelo_conteudo(0, 500, 0, False, False) == "SUPRESSAO"
    assert svc.tipo_pelo_conteudo(0, 0, 90, False, False) == "REAJUSTE"
    assert svc.tipo_pelo_conteudo(0, 0, 0, True, False) == "PRAZO"
    assert svc.tipo_pelo_conteudo(0, 0, 0, False, True) == "PRAZO"
    # o caso dele: acréscimo de valor E vigência
    assert svc.tipo_pelo_conteudo(1000, 0, 0, False, True) == "VALOR_E_PRAZO"
    # e o que não cabia em caixinha nenhuma: acresce, suprime e estica
    assert svc.tipo_pelo_conteudo(1000, 300, 0, True, True) == "VALOR_E_PRAZO"


def test_acrescimo_e_supressao_no_MESMO_aditivo(sessao_real, obra):
    """O documento acresce um serviço e suprime outro — é UM documento, com um
    número só. Antes teria de virar dois aditivos, o que é mentira."""
    a = _aditivo(sessao_real, obra, numero="03", tipo="VALOR_E_PRAZO",
                 valor=svc.liquido(10000, 2500, 0),
                 valor_acrescimo=10000, valor_supressao=2500,
                 nova_vigencia_fim=_hoje() + timedelta(days=120))
    sessao_real.flush()
    linha = sessao_real.execute(text(
        "SELECT valor, valor_acrescimo, valor_supressao FROM obra_aditivos "
        " WHERE id = :a"), {"a": a}).mappings().first()
    assert float(linha["valor_acrescimo"]) == 10000
    assert float(linha["valor_supressao"]) == 2500
    assert float(linha["valor"]) == 7500, "o líquido é o que soma no contrato"
    assert _soma(sessao_real, obra) == 7500
