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


def test_o_cabecalho_traz_a_obra_e_o_periodo(cena, sessao_real):
    """⚑ A TELA PEDE UM DIA POR VEZ desde 02/12/2026.

    Antes havia um `abrir()` que trazia o período INTEIRO com as fotos
    embutidas — medido num mês real: 427 idas ao banco, 2,35 s e 464 KB numa
    tacada. O dono sentiu: *"está bem lento o carregamento."* Hoje a tela é a
    do diário, que pede o dia ao trocar de data no calendário.
    """
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    cab = svc.cabecalho_do_link(sessao_real, r["token"])
    assert cab["fiscal_nome"] == "João da Silva"
    assert cab["de"] == "2026-11-01" and cab["ate"] == "2026-11-30"
    assert cab["obra"]["codigo"] == "FISC-1"
    # e o dia de DENTRO do período responde; o de fora, não
    assert svc.dia(sessao_real, r["token"], DIA)["diario"]["relato"]
    with pytest.raises(ErroValidacao, match="fora do período"):
        svc.dia(sessao_real, r["token"], FORA)


def test_a_abertura_fica_registrada(cena, sessao_real):
    """É o rastro que sobra num acesso sem login, e por isso é guardado.

    Conta-se no CABEÇALHO, que é o primeiro pedido da tela — contar em cada
    dia mediria cliques no calendário, não visitas.
    """
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    svc.registrar_abertura(sessao_real, r["token"], ip="203.0.113.7")
    svc.registrar_abertura(sessao_real, r["token"], ip="203.0.113.7")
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


def test_o_dia_chega_inteiro_para_quem_fiscaliza(cena, sessao_real):
    """⚑ TUDO O QUE ESTÁ PREENCHIDO (02/12/2026), a pedido do dono.

    A primeira versão mandava um resumo, e ele cortou: *"todas as informações
    do Diário que estão preenchidas, cabeçalho, tempo, relato, equipe e
    etc."* Resumo de documento é documento pela metade — quem fiscaliza
    precisa do dia inteiro para assinar embaixo.
    """
    from app.apps.erp.core import diario as svc, diario_fiscal as fiscal

    svc.salvar(sessao_real, cena["obra"], DIA, {
        "tempo_manha": "BOM", "tempo_tarde": "CHUVOSO",
        "relato": "Concretagem da laje do bloco A.",
        "ocorrencias": "Paralisação por chuva das 14h às 17h.",
        "historico": "Estrutura concluída até o 2º pavimento.",
        "horario_trabalho": "7:00 às 17:00",
        "fiscalizacao_esteve": True, "fiscalizacao_quem": "Eng. Ana"}, None)
    r = _gerar(sessao_real, cena)
    visto = fiscal.dia(sessao_real, r["token"], DIA)
    dia = visto["diario"]
    for campo in ("tempo_manha", "tempo_tarde", "relato", "ocorrencias",
                  "historico", "horario_trabalho", "fiscalizacao_quem"):
        assert dia[campo], f"o campo {campo} não chegou à tela do fiscal"
    assert dia["fiscalizacao_esteve"] is True
    # ⚑ É O MESMO CORPO que a tela do diário recebe por dentro — é isso que
    # permite a MESMA tela servir aos dois. Se um dia divergir, a tela do
    # fiscal quebra sem ninguém ter mexido nela.
    for chave in ("diario", "fotos", "efetivo", "tempos", "existe"):
        assert chave in visto, f"a tela do diário espera `{chave}`"


def test_as_fotos_do_dia_chegam_ao_fiscal(cena, sessao_real):
    """*"Visualizar as fotos também."* Embutidas, como no papel."""
    import io as _io

    from PIL import Image

    from app.apps.erp.core import diario_fotos as fotos, diario_fiscal as fiscal

    buf = _io.BytesIO()
    Image.new("RGB", (60, 45), (120, 140, 160)).save(buf, format="JPEG")
    fotos.anexar(sessao_real, cena["obra"], DIA, buf.getvalue(), "laje.jpg",
                 legenda="Laje do bloco A", usuario=None)
    r = _gerar(sessao_real, cena)
    visto = fiscal.dia(sessao_real, r["token"], DIA)
    assert len(visto["fotos"]) == 1
    assert visto["fotos"][0]["legenda"] == "Laje do bloco A"
    # ⚑ A FOTO VEM POR ENDEREÇO, não embutida (02/12/2026). Embutir todas era
    # o que fazia o link do mês pesar 464 KB. A porta dela confere que a foto
    # é DAQUELE diário, naquele período — ver `diario_fiscal.foto`.
    assert "id" in visto["fotos"][0]


def test_a_foto_so_abre_pelo_link_a_que_ela_pertence(cena, sessao_real, app_real):
    """⚑ A PORTA DE MAIOR RISCO DO LINK, e por isso ela é estreita.

    A foto é servida como ARQUIVO, por número. Sem conferência, bastaria
    trocar o número na barra de endereço para o link virar uma porta para o
    arquivo inteiro do ERP. São três perguntas, e as três têm de bater: é foto
    de DIÁRIO, de um diário DAQUELA obra, num dia DENTRO do período.
    """
    import io as _io

    from PIL import Image
    from sqlalchemy import text as _t

    from app.apps.erp.core import diario as d, diario_fiscal as svc, diario_fotos as fotos

    buf = _io.BytesIO()
    Image.new("RGB", (40, 30), (10, 20, 30)).save(buf, format="JPEG")
    minha = fotos.anexar(sessao_real, cena["obra"], DIA, buf.getvalue(), "a.jpg",
                         legenda="Dentro", usuario=None)
    # uma foto de um dia FORA do período, na mesma obra
    d.salvar(sessao_real, cena["obra"], FORA,
             {"tempo_manha": "BOM", "tempo_tarde": "BOM", "relato": "Outro mês."},
             None)
    buf2 = _io.BytesIO()
    Image.new("RGB", (40, 30), (90, 90, 90)).save(buf2, format="JPEG")
    de_fora = fotos.anexar(sessao_real, cena["obra"], FORA, buf2.getvalue(),
                           "b.jpg", legenda="Fora", usuario=None)
    # e um anexo que NÃO é foto de diário
    import hashlib as _h

    outro = sessao_real.execute(_t(
        "INSERT INTO anexos (entidade_tipo, entidade_id, nome_arquivo, "
        "                    mime_type, conteudo, hash_sha256) "
        "VALUES ('titulo', 1, 'nota.pdf', 'application/pdf', :c, :h) "
        "RETURNING id"),
        {"c": b"%PDF-1.4",
         "h": _h.sha256(b"%PDF-1.4").hexdigest()}).scalar()
    sessao_real.flush()

    r = _gerar(sessao_real, cena)
    assert svc.foto(sessao_real, r["token"], minha["id"])[0]
    for alheio, porque in ((de_fora["id"], "dia fora do período"),
                           (outro, "anexo que não é foto de diário")):
        with pytest.raises(ErroNaoEncontrado):
            svc.foto(sessao_real, r["token"], alheio)


def test_a_folha_impressa_e_a_mesma_da_obra(cena, sessao_real, app_real):
    """*"Do mesmo jeito que aparece no outro, mesma situação."*

    Não existe uma segunda folha "do fiscal": é o mesmo `relatorio` e o mesmo
    modelo. Duas folhas com o mesmo nome divergiriam no primeiro ajuste.
    """
    r = _gerar(sessao_real, cena)
    sessao_real.commit()
    resposta = app_real.test_client().get(f"/erp/fiscal/{r['token']}/papel")
    assert resposta.status_code == 200
    folha = resposta.get_data(as_text=True)
    assert "DIÁRIO DE OBRA" in folha
    assert "Imprimir / salvar em PDF" in folha, "sumiu o botão de imprimir"


def test_a_folha_impressa_respeita_prazo_e_revogacao(cena, sessao_real, app_real):
    """A folha é uma porta como as outras — não pode ser a frouxa."""
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    svc.revogar(sessao_real, r["id"], None)
    sessao_real.commit()
    resposta = app_real.test_client().get(f"/erp/fiscal/{r['token']}/papel")
    assert resposta.status_code == 403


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
        svc.cabecalho_do_link(sessao_real, "isto-nao-e-um-link")


def test_link_vencido(cena, sessao_real):
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena, dias=1)
    sessao_real.execute(text(
        "UPDATE diario_links SET expira_em = now() - interval '1 day' "
        " WHERE id = :i"), {"i": r["id"]})
    with pytest.raises(ErroValidacao, match="venceu"):
        svc.cabecalho_do_link(sessao_real, r["token"])


def test_link_revogado(cena, sessao_real):
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    svc.revogar(sessao_real, r["id"], None)
    with pytest.raises(ErroValidacao, match="cancelado"):
        svc.cabecalho_do_link(sessao_real, r["token"])


# ------------------------------------------------- a tela de ver e revogar
def test_a_lista_diz_a_situacao_de_cada_link(cena, sessao_real):
    """Os três estados, que é o que a tela pinta: válido, expirado, revogado."""
    from app.apps.erp.core import diario_fiscal as svc

    vivo = _gerar(sessao_real, cena, fiscal_nome="Ana")
    velho = _gerar(sessao_real, cena, fiscal_nome="Carlos")
    sessao_real.execute(text(
        "UPDATE diario_links SET expira_em = now() - interval '3 days' "
        " WHERE id = :i"), {"i": velho["id"]})
    morto = _gerar(sessao_real, cena, fiscal_nome="Paulo")
    svc.revogar(sessao_real, morto["id"], None)

    por_nome = {l["fiscal_nome"]: l for l in svc.listar_da_obra(sessao_real, cena["obra"])}
    assert por_nome["Ana"]["situacao"] == "válido"
    assert por_nome["Carlos"]["situacao"] == "expirado"
    assert por_nome["Paulo"]["situacao"] == "revogado"


def test_o_link_revogado_traz_a_data_do_cancelamento(cena, sessao_real):
    """⚠️ REVOGADO NÃO VENCEU, e a tela mostrava a data errada.

    Encontrado olhando a tela pronta: um link cancelado hoje exibia "venceu
    em" com o prazo que ele AINDA teria — uma data no futuro. São duas datas
    diferentes e contam histórias diferentes.
    """
    from app.apps.erp.core import diario_fiscal as svc

    r = _gerar(sessao_real, cena)
    svc.revogar(sessao_real, r["id"], None)
    linha = svc.listar_da_obra(sessao_real, cena["obra"])[0]
    assert linha["revogado_em"], "a lista não diz quando o link foi cancelado"
    assert linha["expira_em"] > linha["revogado_em"], (
        "o cenário perdeu a graça: o prazo precisa ser FUTURO para o teste "
        "provar que a tela não pode mostrar 'venceu em'")


def test_a_tela_abre_a_lista_e_nao_o_formulario(app_real):
    """UMA PORTA SÓ — regra da casa, cobrada por ele em 17/09/2026.

    Dois botões lado a lado ("gerar" e "ver os links") obrigariam a pessoa a
    escolher um caminho antes de saber a diferença entre eles.
    """
    from pathlib import Path

    tela = Path("app/apps/erp/templates/erp_diario.html").read_text(encoding="utf-8")
    assert "await painelDosLinks(obra);" in tela
    assert 'id="lk-novo"' in tela, "sumiu o 'gerar um link novo' de dentro da lista"
    assert "revogarLink" in tela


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
