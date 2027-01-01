"""Análise de SPs — o padrão de autorização é NEGAR.

O teste de inventário é a rede que torna a regra durável: quem acrescentar uma
rota sem declarar o que ela exige quebra a suíte, em vez de deixar uma brecha
descoberta em produção. Foi assim que a folha de estilo apareceu bloqueada
antes de qualquer publicação.

Rodam SEM banco. O guarda decide antes de o handler abrir conexão — e é
justamente essa ordem que estes testes fixam: se um dia alguém mover a checagem
para depois, o teste que exige 403 (e não 500) passa a falhar.
"""
from __future__ import annotations

import pytest
from flask import Flask

from app.apps.analisesps import auth, web


SENHA_OPERADOR = "operador-de-teste"
SENHA_CONSULTA = "consulta-de-teste"


@pytest.fixture
def app(monkeypatch):
    """App mínimo, só com este blueprint.

    Não usa `create_app()` de propósito: ele importa os outros 15 blueprints,
    que puxam gspread, dropbox e openai — dependências que este teste não
    precisa e que só o deixariam lento e frágil.
    """
    monkeypatch.setenv("ANALISESPS_SENHA_OPERADOR", SENHA_OPERADOR)
    monkeypatch.setenv("ANALISESPS_SENHA_CONSULTA", SENHA_CONSULTA)
    a = Flask(__name__)
    a.secret_key = "teste"
    a.register_blueprint(web.bp)
    a.config["TESTING"] = True
    return a


def entrar(cliente, senha):
    resposta = cliente.post("/analisesps/entrar",
                            data={"senha": senha, "nome": "MARCELO"})
    assert resposta.status_code in (301, 302), "o login deveria ter funcionado"


# ---------------------------------------------------------------------------
# Inventário — nenhuma rota fica sem declarar
# ---------------------------------------------------------------------------
def test_toda_rota_declara_o_que_exige(app):
    """Sem declaração, o guarda fecha. Este teste garante que ninguém precise
    descobrir isso em produção."""
    sem_declaracao = []
    for regra in app.url_map.iter_rules():
        if not regra.endpoint.startswith("analisesps."):
            continue
        if regra.endpoint == auth.ENDPOINT_ESTILO:
            continue                      # o Flask cria; liberada com motivo
        funcao = app.view_functions[regra.endpoint]
        if not hasattr(funcao, "_analisesps_exigencia"):
            sem_declaracao.append(regra.endpoint)

    assert not sem_declaracao, (
        "Estas rotas não declararam exigência de acesso: "
        + ", ".join(sem_declaracao)
        + ". Ponha @exige_consulta, @exige_operador ou @publica('motivo').")


def test_toda_rota_publica_tem_motivo_escrito(app):
    """Ser pública é decisão, não descuido — e decisão tem justificativa."""
    for regra in app.url_map.iter_rules():
        if not regra.endpoint.startswith("analisesps."):
            continue
        funcao = app.view_functions.get(regra.endpoint)
        exigencia = getattr(funcao, "_analisesps_exigencia", None)
        if isinstance(exigencia, tuple):
            assert exigencia[1].strip(), (
                f"A rota {regra.endpoint} é pública sem motivo escrito.")


# ---------------------------------------------------------------------------
# Sem login não se alcança nada
# ---------------------------------------------------------------------------
# Uma chave de acesso qualquer, com os 44 números que a rota exige. Só
# serve de endereço: a rota recusa antes de procurar o arquivo.
CHAVE_DE_EXEMPLO = "26260910656452007869550010000014301234567890"

TODAS_AS_TELAS = [
    ("GET", "/analisesps/"),
    ("GET", "/analisesps/solicitacoes"),
    ("GET", "/analisesps/sp/123"),
    ("GET", "/analisesps/lote"),
    ("POST", "/analisesps/lote"),
    ("POST", "/analisesps/lote/telegram"),
    ("POST", "/analisesps/api/omie/consultar"),
    ("POST", "/analisesps/api/cancelar-sp/previa"),
    ("POST", "/analisesps/api/cancelar-sp"),
    ("POST", "/analisesps/folha/123/ponto-anual"),
    ("GET", "/analisesps/calendario/dia"),
    ("GET", "/analisesps/faturamento"),
    ("GET", "/analisesps/faturamento/periodos"),
    ("GET", "/analisesps/faturamento/painel"),
    ("POST", "/analisesps/faturamento/atualizar"),
    ("POST", "/analisesps/faturamento/importar"),
    ("GET", "/analisesps/faturamento/nota/123"),
    ("POST", "/analisesps/faturamento/omie"),
    ("POST", "/analisesps/faturamento/completar"),
    ("POST", "/analisesps/faturamento/nota/123/omie"),
    ("POST", "/analisesps/api/omie/marcar-pago"),
    ("POST", "/analisesps/api/encaminhar/previa"),
    ("POST", "/analisesps/api/sp/123/comprovante"),
    ("POST", "/analisesps/api/sp/123/da-planilha"),
    ("GET", "/analisesps/arquivo/ver"),
    ("POST", "/analisesps/api/encaminhar/mensagem"),
    ("POST", "/analisesps/api/encaminhar/enviar"),
    ("POST", "/analisesps/api/c-diarios/atualizar"),
    ("POST", "/analisesps/api/encaminhar/contatos"),
    ("GET", "/analisesps/relatorio"),
    ("GET", "/analisesps/calendario"),
    # A CONCILIAÇÃO mostra o extrato bancário inteiro da empresa — é das telas
    # mais sensíveis do módulo, e este inventário é o que garante que ela não
    # fique aberta sem querer.
    ("GET", "/analisesps/conciliacao"),
    ("GET", "/analisesps/conciliacao/panorama"),
    ("POST", "/analisesps/api/conciliacao/conferir"),
    ("POST", "/analisesps/api/conciliacao/importar"),
    ("POST", "/analisesps/api/conciliacao/marcar"),
    ("POST", "/analisesps/api/conciliacao/anotar"),
    ("POST", "/analisesps/api/conciliacao/conta"),
    ("GET", "/analisesps/api/conciliacao/conta/exclusao"),
    ("POST", "/analisesps/api/conciliacao/conta/excluir"),
    ("GET", "/analisesps/api/conciliacao/fornecedores"),
    ("POST", "/analisesps/api/conciliacao/linha"),
    ("POST", "/analisesps/api/conciliacao/omie/ensaiar"),
    ("POST", "/analisesps/api/conciliacao/omie/lancar"),
    ("POST", "/analisesps/api/conciliacao/omie/tipo"),
    ("POST", "/analisesps/api/conciliacao/desfazer"),
    ("POST", "/analisesps/api/conciliacao/soltar-presas"),
    ("POST", "/analisesps/api/conciliacao/apagar-linha"),
    ("POST", "/analisesps/api/conciliacao/apagar-linhas"),
    ("GET",  "/analisesps/conciliacao/exportar"),
    ("GET",  "/analisesps/conciliacao/comparar"),
    ("POST", "/analisesps/conciliacao/comparar"),
    # A Auditoria de Conciliação (22/12/2026).
    ("GET",  "/analisesps/conciliacao/auditoria"),
    ("GET",  "/analisesps/conciliacao/auditoria/conta"),
    ("GET",  "/analisesps/conciliacao/auditoria/mes"),
    ("GET",  "/analisesps/conciliacao/auditoria/tarefas"),
    ("POST", "/analisesps/conciliacao/auditoria/pedir"),
    ("POST", "/analisesps/conciliacao/auditoria/configurar"),
    ("POST", "/analisesps/conciliacao/auditoria/ancora"),
    ("POST", "/analisesps/conciliacao/auditoria/indisponivel"),
    ("POST", "/analisesps/conciliacao/auditoria/arquivo"),
    ("POST", "/analisesps/conciliacao/auditoria/decidir"),
    ("GET",  "/analisesps/conciliacao/auditoria/exportar"),
    ("GET",  "/analisesps/conciliacao/auditoria/leitura"),
    ("GET",  "/analisesps/folha/rateio"),
    # O CADASTRO mostra nome, CPF e o valor dos auxílios de ~3.500 pessoas. É
    # dado pessoal em volume: esta linha é o que garante que a tela não fique
    # aberta sem querer.
    ("GET",  "/analisesps/folha/colaboradores"),
    # A porta da área: manda para a primeira subtela que a pessoa alcança.
    ("GET",  "/analisesps/folha"),
    ("GET",  "/analisesps/folha/importar"),
    # O ponto dia a dia de uma pessoa (janela do nome): dado pessoal — só logado.
    ("GET",  "/analisesps/api/folha/123/ponto/99713349334"),
    # O analítico do funcionário (e a página de imprimir): dado pessoal.
    ("GET",  "/analisesps/folha/123/pessoa/99713349334"),
    # Por que uma linha da folha não casou com o cadastro (dado pessoal).
    ("GET",  "/analisesps/folha/123/pendente/000013"),
    # A prévia do arquivo de pagamento (nome, CPF e valor): só do mestre.
    ("GET",  "/analisesps/folha/123/previa-pagamento"),
    ("GET",  "/analisesps/folha/previa-direta"),
    ("GET",  "/analisesps/folha/diaristas/relatorio.pdf"),
    ("GET",  "/analisesps/folha/auxilio/relatorio.pdf"),
    ("GET",  "/analisesps/folha/auxilio/auditoria.xlsx"),
    # O relatório da folha em Excel e PDF: dado pessoal.
    ("GET",  "/analisesps/folha/123/relatorio.pdf"),
    # Lançar batidas no Mobponto: grava em sistema de terceiro.
    ("POST", "/analisesps/api/folha/ponto/plano"),
    ("POST", "/analisesps/api/folha/ponto/lancar"),
    ("GET",  "/analisesps/api/folha/ponto/lancar/estado"),
    # A fila do ponto por pessoa (nome e CPF de quem está nela).
    ("GET",  "/analisesps/api/folha/ponto/fila"),
    # A ficha completa e o "Atualizar cadastro" de uma pessoa (dado pessoal).
    ("GET",  "/analisesps/folha/123/pessoa/99713349334/cadastro"),
    ("POST", "/analisesps/api/folha/cadastro/pessoa"),
    ("GET",  "/analisesps/api/folha/ponto/fila/123"),
    ("GET",  "/analisesps/folha/ponto"),
    ("GET",  "/analisesps/folha/calendario"),
    # Alimentação e transporte: mostra nome, CPF e valor de quem recebe.
    ("GET",  "/analisesps/folha/auxilios"),
    ("GET",  "/analisesps/folha/diaristas"),
    ("GET",  "/analisesps/api/conciliacao/procurar"),
    ("POST", "/analisesps/api/folha/auxilio/ajuste"),
    # A gestão da folha da contabilidade: quem entra, quem sai, para qual obra vai
    # o valor — e o fechamento que autoriza o arquivo a sair.
    ("POST", "/analisesps/api/folha/apropriacao/ajuste"),
    ("POST", "/analisesps/api/folha/apropriacao/fechar"),
    # Trazer o ponto de UMA pessoa, e como terminou.
    ("POST", "/analisesps/api/folha/ponto/pessoa"),
    ("GET",  "/analisesps/api/folha/ponto/pessoa/estado"),
    ("POST", "/analisesps/api/folha/auxilio/selecao"),
    ("POST", "/analisesps/api/folha/auxilio/extras"),
    ("POST", "/analisesps/folha/cadastro-planilha"),
    ("GET",  "/analisesps/folha/dc"),
    ("GET",  "/analisesps/folha/dc/relatorio.pdf"),
    ("POST", "/analisesps/api/folha/dc/selecao"),
    ("POST", "/analisesps/api/folha/dc/obra"),
    ("GET",  "/analisesps/folha/avulso"),
    ("GET",  "/analisesps/folha/historico"),
    ("GET",  "/analisesps/folha/auxilio/complementar"),
    ("GET",  "/analisesps/folha/auxilio/complementar/relatorio.xlsx"),
    ("GET",  "/analisesps/folha/auxilio/complementar/relatorio.pdf"),
    ("POST", "/analisesps/api/folha/auxilio/complementar/selecao"),
    ("POST", "/analisesps/api/folha/auxilio/complementar/a-descontar"),
    ("GET",  "/analisesps/folha/historico.xlsx"),
    ("GET",  "/analisesps/folha/avulso/relatorio.pdf"),
    ("POST", "/analisesps/api/folha/avulso/lista"),
    ("POST", "/analisesps/api/folha/avulso/selecao"),
    ("POST", "/analisesps/api/folha/avulso/obra"),
    ("GET",  "/analisesps/folha/gratificados"),
    ("GET",  "/analisesps/folha/via-sp"),
    ("GET",  "/analisesps/folha/gratificados/relatorio.pdf"),
    ("POST", "/analisesps/api/folha/gratificados/selecao"),
    ("POST", "/analisesps/api/folha/gratificados/obra"),
    ("POST", "/analisesps/api/folha/gratificados/ajuste"),
    # Mostra cadastro e ponto de uma pessoa: dado pessoal.
    ("GET",  "/analisesps/api/folha/pessoa/99713349334"),
    # ⚠️ A GERAÇÃO DO PAGAMENTO É A ROTA MAIS SENSÍVEL DA ÁREA: daqui sai o arquivo
    # que vai para o portal do banco. Só do mestre.
    ("GET",  "/analisesps/folha/pagamento"),
    ("POST", "/analisesps/api/folha/pipe/conferir"),
    ("POST", "/analisesps/api/folha/card"),
    ("POST", "/analisesps/api/folha/card/preparar"),
    ("POST", "/analisesps/api/folha/diaristas/selecao"),
    ("GET", "/analisesps/folha/pessoa/99713349334/ficha"),
    ("POST", "/analisesps/api/folha/gerar-direto/resumo"),
    ("POST", "/analisesps/api/folha/gerar-direto"),
    ("POST", "/analisesps/api/folha/arquivos/excluir"),
    ("GET", "/analisesps/folha/pessoa/99713349334/cadastro"),
    ("GET",  "/analisesps/api/folha/procurar-pessoa"),
    ("POST", "/analisesps/api/folha/feriados/levar-ao-ponto"),
    ("POST", "/analisesps/api/folha/feriados/buscar"),
    ("GET", "/analisesps/api/folha/outras-folhas"),
    ("POST", "/analisesps/api/folha/dc/extra"),
    ("GET", "/analisesps/folha/123/complementar"),
    ("GET", "/analisesps/folha/123/complementar/relatorio.pdf"),
    # A conferência das faltas e horas com o ponto (31/12/2026)
    ("GET", "/analisesps/folha/123/conferencia-ponto"),
    ("POST", "/analisesps/api/folha/123/conferencia-ponto"),
    ("GET", "/analisesps/folha/123/conferencia-ponto.xlsx"),
    ("GET", "/analisesps/folha/123/centros-de-custo"),
    ("GET", "/analisesps/folha/123/centros-de-custo.xlsx"),
    ("POST", "/analisesps/api/folha/complementar/selecao"),
    ("POST", "/analisesps/api/folha/complementar/a-descontar"),
    ("POST", "/analisesps/api/folha/a-descontar/descontado"),
    ("GET", "/analisesps/folha/diaristas/complementar"),
    ("GET", "/analisesps/folha/diaristas/complementar/relatorio.pdf"),
    ("POST", "/analisesps/api/folha/diaristas/complementar/selecao"),
    ("POST", "/analisesps/api/folha/diaristas/complementar/a-descontar"),
    ("POST", "/analisesps/api/folha/ferias"),
    ("POST", "/analisesps/api/folha/ferias/apagar"),
    ("POST", "/analisesps/api/folha/ferias/importar"),
    # Dispara a carga do ponto e apaga carga — trabalho longo e destrutivo.
    ("POST", "/analisesps/api/folha/ponto"),
    ("POST", "/analisesps/api/folha/ponto/apagar"),
    # Mostra a folha pessoa por pessoa: nome, CPF e valor de ~500 gente.
    ("GET",  "/analisesps/folha/123"),
    # Recebe a folha de pagamento inteira — nome e valor de ~500 pessoas.
    ("POST", "/analisesps/api/folha/importar"),
    ("POST", "/analisesps/api/folha/apagar"),
    # ⚠️ ESTA SUBSTITUI O RATEIO DO MÊS INTEIRO (desativando o que vale). Rota
    # sem login aqui deixaria qualquer um trocar para onde vai o salário de todo
    # mundo.
    ("POST", "/analisesps/api/folha/rateio/colar"),
    ("POST", "/analisesps/api/folha/rateio"),
    ("POST", "/analisesps/api/folha/rateio/apagar"),
    ("POST", "/analisesps/api/folha/rateio/simular"),
    ("POST", "/analisesps/api/conciliacao/planilha/abas"),
    ("POST", "/analisesps/api/conciliacao/planilha/ler"),
    ("POST", "/analisesps/api/conciliacao/planilha/importar"),
    # O CADASTRO DE ACESSO (25/09/2026). É a rota que cria acesso — se ela
    # ficasse aberta, quem descobrisse o endereço criaria um usuário com todas
    # as telas. Este inventário é o que garante que ninguém a esqueça.
    ("POST", "/analisesps/usuarios"),
    ("GET", "/analisesps/auditoria"),
    ("GET", "/analisesps/ratear"),
    ("GET", "/analisesps/consultas"),
    ("POST", "/analisesps/consultas/misturadas/liberados"),
    ("GET", "/analisesps/operador-ia"),
    ("POST", "/analisesps/operador-ia/caderno"),
    ("POST", "/analisesps/ratear"),
    ("GET", "/analisesps/bradesco"),
    ("POST", "/analisesps/bradesco"),
    ("GET", "/analisesps/fiscal"),
    ("GET", "/analisesps/fiscal?visao=notas"),
    # A nota fiscal desenhada a partir do XML — 17/09/2026. Traz CNPJ,
    # endereço, mercadorias e valores: não é tela pública, e este inventário é
    # o que garante que ninguém a deixe aberta sem querer.
    ("GET", f"/analisesps/nota/{CHAVE_DE_EXEMPLO}"),
    ("POST", "/analisesps/api/fiscal/confirmar"),
    ("POST", "/analisesps/api/fiscal/ia"),
    ("POST", "/analisesps/api/fiscal/mao"),
    ("GET", "/analisesps/api/fiscal/nota"),
    ("POST", "/analisesps/api/fiscal/reconferir"),
    ("GET", "/analisesps/api/fiscal/comparar"),
    ("POST", "/analisesps/notas/importar"),
    ("POST", "/analisesps/certificados/subir"),
    ("POST", "/analisesps/certificados/conferir"),
    ("POST", "/analisesps/certificados/remover"),
    ("GET", "/analisesps/planilha"),
    ("GET", "/analisesps/fiscal?visao=dados_sps"),
    ("GET", "/analisesps/fiscal?visao=dados_notas"),
    ("GET", "/analisesps/credores"),
    ("POST", "/analisesps/credores/aplicar"),
    ("POST", "/analisesps/credores/consultar"),
    ("POST", "/analisesps/credores/sps"),
    ("GET", "/analisesps/comprovantes"),
    ("GET", "/analisesps/comprovantes/1/pagina/1"),
    ("GET", "/analisesps/comprovantes/pendentes"),
    ("GET", "/analisesps/comprovantes/pagos-a-menor"),
    ("POST", "/analisesps/api/pix/gerar"),
    ("GET", "/analisesps/lote/relatorio-completo/destinos"),
    ("POST", "/analisesps/lote/relatorio-completo/" + CHAVE_DE_EXEMPLO + "/enviar"),
    ("POST", "/analisesps/comprovantes/enviar"),
    ("GET", "/analisesps/dda"),
    ("POST", "/analisesps/dda/colar"),
    ("POST", "/analisesps/dda/1/vincular"),
    ("POST", "/analisesps/comprovantes/reenviar"),
    ("GET", "/analisesps/api/comprovantes/estado"),
    ("GET", "/analisesps/agenda"),
    ("GET", "/analisesps/log"),
    ("GET", "/analisesps/codigos"),
    ("GET", "/analisesps/configuracoes"),
    ("GET", "/analisesps/configuracoes/repetidas"),
    ("POST", "/analisesps/folha/dc/limpar-repetidas"),
    ("POST", "/analisesps/configuracoes/repetidas/limpar"),
    ("GET", "/analisesps/configuracoes/fila-validacao"),
    ("POST", "/analisesps/configuracoes/fila-validacao/limpar"),
    ("GET", "/analisesps/exportar"),
    ("GET", "/analisesps/relatorio/exportar"),
    ("GET", "/analisesps/auditoria/exportar"),
    ("GET", "/analisesps/lote/exportar"),
    ("GET", "/analisesps/relatorio/pdf"),
    ("GET", "/analisesps/lote/pdf"),
    ("GET", "/analisesps/lote/grupo/1/pdf"),
    ("POST", "/analisesps/lote/relatorio-completo"),
    ("GET", "/analisesps/lote/relatorio-completo/" + CHAVE_DE_EXEMPLO),
    ("GET", "/analisesps/lote/relatorio-completo/" + CHAVE_DE_EXEMPLO + "/arquivo"),
    ("GET", "/analisesps/lote/grupo/1/excel"),
    ("GET", "/analisesps/lote/excel"),
    ("GET", "/analisesps/lote/excel/todos"),
    ("GET", "/analisesps/api/andamento"),
    ("GET", "/analisesps/api/frescor"),
    ("POST", "/analisesps/api/alterar"),
    ("POST", "/analisesps/api/agendar-banco"),
    ("POST", "/analisesps/api/validar"),
    ("POST", "/analisesps/api/sem-risco"),
    ("POST", "/analisesps/api/enviar-ao-lote"),
    ("POST", "/analisesps/colunas"),
    ("POST", "/analisesps/agenda"),
    ("POST", "/analisesps/api/migrar"),
    ("GET", "/analisesps/beevale/cadastro"),
    ("POST", "/analisesps/beevale/cadastro"),
    ("GET", "/analisesps/beevale/gerar"),
    ("POST", "/analisesps/api/beevale/gerar"),
    ("POST", "/analisesps/api/conferir-drive"),
    ("POST", "/analisesps/api/pasta-drive"),
    ("POST", "/analisesps/api/pessoas"),
    # Reenviar um comprovante dispara baixa no Omie de verdade — 17/09/2026.
    ("POST", "/analisesps/comprovantes/reprocessar"),
    # Aportes no OMIE — 20/09/2026. Mesmo o ENSAIO monta o pacote com conta,
    # categoria e valor; e a gravação cria título no cadastro da empresa.
    # Nenhuma destas pode ficar aberta por esquecimento.
    ("GET", "/analisesps/aportes"),
    ("POST", "/analisesps/aportes/de-para"),
    ("POST", "/analisesps/api/aportes/ensaiar"),
    ("POST", "/analisesps/api/aportes/gravar"),
    ("POST", "/analisesps/api/aportes/conferir"),
    ("GET", "/analisesps/api/aportes/fornecedores"),
    ("GET", "/analisesps/sair"),
]


@pytest.mark.parametrize("metodo,url", TODAS_AS_TELAS)
def test_sem_login_manda_para_a_entrada(app, metodo, url):
    with app.test_client() as cliente:
        resposta = cliente.open(url, method=metodo, json={})
    assert resposta.status_code in (301, 302)
    assert "entrar" in resposta.headers.get("Location", "")


def test_a_lista_de_telas_cobre_todas_as_rotas(app):
    """Este teste é a rede do teste acima: acrescentar uma tela e esquecer de
    conferir que ela exige login passaria despercebido sem ele."""
    testadas = {url for _, url in TODAS_AS_TELAS}
    faltando = []
    for regra in app.url_map.iter_rules():
        if not regra.endpoint.startswith("analisesps."):
            continue
        funcao = app.view_functions.get(regra.endpoint)
        exigencia = getattr(funcao, "_analisesps_exigencia", None)
        if isinstance(exigencia, tuple) or regra.endpoint == auth.ENDPOINT_ESTILO:
            continue                          # pública, com motivo escrito
        caminho = (str(regra).replace("<sp_id>", "123")
                   .replace("<int:folha_id>", "123")
                   .replace("<path:filename>", "x")
                   .replace("<cpf>", "99713349334")
                   .replace("<id_fortes>", "000013")
                   .replace("<formato>", "pdf")
                   .replace("<int:item_id>", "123")
                   .replace("<int:n>", "1")
                   .replace("<int:lote_id>", "1").replace("<int:pagina>", "1")
                   .replace("<int:boleto_id>", "1")
                   .replace("<numero>", "123")
                   .replace("<path:numero>", "123")
                   .replace("<chave>", CHAVE_DE_EXEMPLO))
        if caminho not in testadas:
            faltando.append(caminho)
    assert not faltando, (
        "Estas rotas não estão na lista TODAS_AS_TELAS e portanto ninguém "
        "conferiu que exigem login: " + ", ".join(sorted(faltando)))


def test_sincronizar_sem_segredo_e_sem_sessao_e_recusada(app):
    """A rota da máquina é `@publica` no guarda porque um agendador não tem
    sessão. A autenticação dela acontece dentro — e este teste é o que impede
    que ela vire uma porta aberta se alguém mexer lá."""
    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/api/sincronizar", json={})
    assert resposta.status_code == 403


def test_sincronizar_com_segredo_errado_e_recusada(app, monkeypatch):
    monkeypatch.setenv("ANALISESPS_SECRET", "o-segredo-certo")
    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/api/sincronizar",
                                json={"secret": "chute"})
    assert resposta.status_code == 403


# ---------------------------------------------------------------------------
# Sem senha configurada, ninguém entra — nem com senha em branco
# ---------------------------------------------------------------------------
def test_sem_senha_no_ambiente_ninguem_entra(app, monkeypatch):
    """Falha FECHADO. Uma variável esquecida no Render não pode transformar os
    pagamentos da empresa numa página aberta a quem descobrir o endereço."""
    monkeypatch.delenv("ANALISESPS_SENHA_OPERADOR", raising=False)
    monkeypatch.delenv("ANALISESPS_SENHA_CONSULTA", raising=False)
    assert auth.perfis_configurados() == []
    for tentativa in ("", "qualquer", None):
        assert auth.identificar(tentativa) is None

    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/entrar", data={"senha": ""})
    assert resposta.status_code == 200          # continua na tela de entrada


def test_senha_errada_nao_entra(app):
    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/entrar", data={"senha": "chute"})
    assert resposta.status_code == 200
    assert auth.identificar("chute") is None


def test_cada_senha_leva_ao_seu_perfil(app):
    assert auth.identificar(SENHA_OPERADOR) == auth.OPERADOR
    assert auth.identificar(SENHA_CONSULTA) == auth.CONSULTA


def test_senhas_iguais_dao_o_perfil_de_maior_poder(app, monkeypatch):
    """Se as duas variáveis forem preenchidas com o mesmo valor por descuido,
    quem entra recebe Operador — o perfil que o dono espera ao digitar o que
    ele considera a senha principal. O aviso sai no log."""
    monkeypatch.setenv("ANALISESPS_SENHA_CONSULTA", SENHA_OPERADOR)
    assert auth.identificar(SENHA_OPERADOR) == auth.OPERADOR


# ---------------------------------------------------------------------------
# Consulta vê, mas não altera
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("metodo,url", [
    ("POST", "/analisesps/api/alterar"),
    ("POST", "/analisesps/api/validar"),
    ("POST", "/analisesps/api/sem-risco"),
    ("POST", "/analisesps/api/migrar"),
])
def test_consulta_nao_alcanca_rota_de_operador(app, metodo, url):
    """403, e antes de encostar no banco.

    Se um dia a checagem for movida para depois da consulta, este teste passa a
    receber 500 em vez de 403 e falha — que é exatamente o alarme desejado."""
    with app.test_client() as cliente:
        entrar(cliente, SENHA_CONSULTA)
        resposta = cliente.open(url, method=metodo, json={})
    assert resposta.status_code == 403


def test_consulta_dispara_sincronizacao_e_e_recusada(app):
    with app.test_client() as cliente:
        entrar(cliente, SENHA_CONSULTA)
        resposta = cliente.post("/analisesps/api/sincronizar", json={})
    assert resposta.status_code == 403


def test_sair_apaga_a_sessao(app):
    with app.test_client() as cliente:
        entrar(cliente, SENHA_OPERADOR)
        cliente.get("/analisesps/sair")
        resposta = cliente.get("/analisesps/solicitacoes")
    assert resposta.status_code in (301, 302)
    assert "entrar" in resposta.headers.get("Location", "")


# ---------------------------------------------------------------------------
# O destino depois do login não pode apontar para fora
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("destino", [
    "https://exemplo-malicioso.com",
    "//exemplo-malicioso.com",
    "/erp/configuracoes",
])
def test_login_nao_redireciona_para_fora_do_modulo(app, destino):
    """Sem isto, o login da empresa viraria trampolim: bastaria mandar a alguém
    um endereço de entrada que jogasse noutro lugar depois da senha digitada."""
    with app.test_client() as cliente:
        resposta = cliente.post(f"/analisesps/entrar?proximo={destino}",
                                data={"senha": SENHA_OPERADOR,
                                      "nome": "MARCELO"})
    assert resposta.status_code in (301, 302)
    assert resposta.headers["Location"].endswith("/analisesps/solicitacoes")


def test_a_entrada_nao_pede_mais_nome(app):
    """⚠️ A LISTA DE NOMES DA ENTRADA ACABOU em 25/09/2026.

    Pedido do dono: *"elimine do login o login via Nomes na lista da entrada.
    Vamos ficar somente com os cadastrados."* Quem entra, entra com usuário e
    senha, e o nome que assina o lote e o registro de alterações vem do
    cadastro — não de uma escolha na tela, que nunca foi tranca nenhuma."""
    with app.test_client() as cliente:
        html = cliente.get("/analisesps/entrar").get_data(as_text=True)
    assert 'name="nome"' not in html, "o campo de nome voltou para a entrada"
    assert '<select' not in html, "a lista de nomes voltou para a entrada"
    assert 'name="usuario"' in html and 'type="password"' in html


def test_a_porta_de_emergencia_entra_sem_nome(app):
    """A senha geral do serviço, com o usuário EM BRANCO.

    Ela existe para um caso só: todos os acessos de mestre se perderem. Sem
    ela, isso trancaria todo mundo para fora sem volta — não há e-mail de
    recuperação nem outro administrador."""
    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/entrar",
                                data={"senha": SENHA_OPERADOR})
        assert resposta.status_code in (301, 302), "a emergência não abriu"
        seguinte = cliente.get("/analisesps/solicitacoes")
    assert seguinte.status_code == 200


def test_quem_entra_pela_emergencia_fica_MARCADO_no_registro(app):
    """Quem entra por ali não tem cadastro, e portanto não tem nome de gente.
    Deixar vazio faria a auditoria dizer "—", que não diz nada — escrito assim,
    quem lê sabe na hora por onde a pessoa entrou."""
    from app.apps.analisesps import auth as guarda
    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar", data={"senha": SENHA_OPERADOR})
        with cliente.session_transaction() as sessao:
            assert "emerg" in sessao[guarda.CHAVE_NOME].lower()


def test_senha_errada_sem_usuario_nao_entra(app):
    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/entrar", data={"senha": "chute"})
        assert resposta.status_code == 200, "não podia ter entrado"
        seguinte = cliente.get("/analisesps/solicitacoes")
    assert seguinte.status_code in (301, 302)
    assert "/analisesps/entrar" in seguinte.headers["Location"]


def test_o_nome_escolhido_volta_com_a_grafia_da_lista(app):
    """"marcelo" e "MARCELO" são a mesma pessoa, e o que fica registrado é a
    grafia oficial. Sem isso, o registro de alterações mostraria o mesmo
    colega escrito de três jeitos."""
    from app.apps.analisesps import pessoas
    assert pessoas.da_lista("marcelo") == "MARCELO"
    assert pessoas.da_lista("  Marcelo  ") == "MARCELO"
    assert pessoas.da_lista("Fulano") == ""


def test_o_nome_nao_da_poder_nenhum(app):
    """Quem escolhe qualquer nome da lista com a senha de Consulta continua
    Consulta.

    Está escrito porque é o mal-entendido óbvio: a lista parece login e não é.
    Quem autentica é a senha — o nome só etiqueta o trabalho, e as quatro
    pessoas dividem a mesma senha."""
    with app.test_client() as cliente:
        cliente.post("/analisesps/entrar",
                     data={"senha": SENHA_CONSULTA, "nome": "RAFAEL"})
        resposta = cliente.post("/analisesps/api/alterar",
                                json={"ids": ["1"], "coluna": "status_pgt",
                                      "valor": "Pago"})
    assert resposta.status_code == 403


def test_senha_com_acento_e_recusada_e_nao_derruba_a_tela(app):
    """Defeito real, achado no painel em 05/09/2026 e trazido para cá no mesmo
    dia porque o código era o mesmo.

    `hmac.compare_digest` com TEXTO só aceita ASCII: uma senha com "ç" ou "ã"
    fazia a comparação ESTOURAR, e o login virava erro 500 em vez de "senha
    incorreta". Quem digitou nunca descobriria que só errou a senha — ia achar
    que o sistema caiu. Vale para as três portas que comparam senha: o login,
    o segredo do agendador e a senha de validação."""
    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/entrar",
                                data={"senha": "não-é-a-senha-çãô"})
    assert resposta.status_code == 200, "estourou em vez de recusar"
    assert "Digite o seu usuário e a sua senha" in resposta.get_data(as_text=True)


def test_a_senha_certa_com_acento_entra(app, monkeypatch):
    """O outro lado: corrigir não pode ter quebrado a senha que funciona.
    Se um dia a senha do Render tiver acento, ela precisa valer."""
    from app.apps.analisesps import auth
    monkeypatch.setenv(auth.VARIAVEL_SENHA[auth.OPERADOR], "operação-2026")
    with app.test_client() as cliente:
        resposta = cliente.post("/analisesps/entrar",
                                data={"senha": "operação-2026",
                                      "nome": "MARCELO"})
    assert resposta.status_code in (301, 302), "a senha certa foi recusada"


def test_o_segredo_do_agendador_com_acento_nao_derruba(app):
    """A mesma comparação, na porta que a máquina usa."""
    from app.apps.analisesps import auth
    assert auth.confere("çãõ", "outra") is False
    assert auth.confere("igual-çãõ", "igual-çãõ") is True


def test_saude_responde_sem_login_e_nao_vaza_dado(app):
    """Serve para saber qual versão está no ar. Não pode contar mais que isso."""
    with app.test_client() as cliente:
        resposta = cliente.get("/analisesps/saude")
    assert resposta.status_code == 200
    corpo = resposta.get_json()
    assert corpo["modulo"] == "analisesps"
    assert set(corpo) == {"ok", "modulo", "versao", "senhas_configuradas"}
    assert SENHA_OPERADOR not in resposta.get_data(as_text=True)
