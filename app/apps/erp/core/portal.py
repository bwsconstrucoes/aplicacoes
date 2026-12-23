"""
O MODO CELULAR DO ERP — a porta enxuta de quem pede, dentro do próprio ERP.

**ESTE ARQUIVO MUDOU DE DESENHO EM 07/11/2026, e o motivo importa mais que o
código.** A primeira versão era um portal à parte, pendurado no login do
aplicativo do ponto. O dono olhou e desmontou o argumento:

> *"como é que funciona hoje? Eles têm um portal do Pipefy e lá eles fazem todo
> tipo de solicitações. Financeiro, suprimento, diário de obras, cadastro
> colaboradores, solicitação do departamento pessoal e etc. Só que o Pipe é só
> um formulário de entrada de dados. Por lá não se gerencia nada (…) a solução
> nem pode ser somente como Pipefy (…) o ponto fica só para ponto, e o ERP a
> gente utiliza um outro acesso mais completo. Mas aí, se eu quiser fazer essas
> solicitações rápidas (…) a gente faz acessando o ERP mesmo. O cara vai ter o
> login, acesso do ERP e vai fazer a requisição dele. Aí, só que num ambiente,
> digamos, mais enxuto para utilizar no celular."*

**OS DOIS ERROS DA PRIMEIRA VERSÃO:**

1. **Ela recriava o defeito do Pipefy.** O que torna o Pipefy insuficiente não
   é o formulário — é que o formulário mora num sistema e a gestão mora em
   outro. Um portal separado faz isso de novo: um lugar para pedir, outro para
   acompanhar.
2. **Solicitação não é assunto do DP.** A obra pede de tudo — pagamento,
   material, diário de obra, colaborador, DP. Um portal de DP ou vira quatro
   portais, ou vira um ERP paralelo pela metade.

**O DESENHO QUE FICOU — uma porta só, duas caras:**

| | Quem entra | Como | O que decide |
|---|---|---|---|
| **Ponto** | gente de obra, para bater ponto | CPF + PIN | papéis do ponto |
| **ERP** | TODO o resto, da diretoria ao parceiro | e-mail e senha | perfil → ações → escopo (`core/auth/`) |

O ponto ficou **só para o ponto**. Tudo o mais — inclusive a requisição rápida
no celular — entra pelo ERP, com UM login e UM sistema de permissão. Gente de
fora e parceiro entram pela mesma porta; muda só a permissão. Parceiro, por
decisão dele em 07/11, **só olha**; se precisar que ele peça, nasce um perfil
novo, não uma segunda porta.

**O QUE ESTE ARQUIVO É, ENTÃO:** a tela enxuta de quem só quer pedir e
acompanhar, servida pelo ERP, com a identidade e o alcance do ERP. Não há
login próprio, não há papel próprio, não há recorte próprio — tudo vem de
`core/auth/permissoes.py`, que é o lugar onde essa regra já mora.

**O QUE ELA FAZ, e é pouco de propósito:**
  1. **abrir requisição** — os tipos que o perfil da pessoa alcança;
  2. **acompanhar** o que ela abriu, e o que foi respondido;
  3. **devolver documento** — a rescisão assinada, por exemplo. *"essa devolução
     não pode ser via WhatsApp. Tem que ser via sistema."*

Quem quiser mais que isso não precisa de outra porta: o ERP inteiro está atrás
dela, limitado pelo mesmo perfil.

**O WHATSAPP AVISA E COBRA; O ARQUIVO VOLTA PELO SISTEMA.** Foto de documento em
conversa de WhatsApp não é arquivo: é foto perdida num celular, sem tipo, sem
dono e sem prazo.
"""
from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any, Optional

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.apps.erp.core.comum.auditoria import (
    ErroNaoEncontrado, ErroValidacao, registrar_evento,
)
from app.apps.erp.db.models.cadastros import Colaborador, Usuario

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# AS ÁREAS DO PORTAL
#
# O dono, em 08/11/2026, depois de entrar e ver só pedidos de DP: *"Não
# liberamos ainda os demais, mas precisa estar dividido em áreas não?"*
#
# **SIM, E A ÁREA QUE AINDA NÃO ABRIU TAMBÉM APARECE.** Esconder o que falta faz
# a pessoa achar que o sistema só serve para DP e continuar pedindo material
# pelo WhatsApp — que é exatamente o que se quer acabar. Mostrada e marcada,
# ela diz duas coisas de uma vez: "vai vir" e "por enquanto, peça onde você já
# pede". Promessa escrita é melhor que ausência silenciosa.
#
# `pronta=False` é o estado honesto de hoje: o ERP JÁ TEM a máquina de
# suprimentos e a de financeiro — o que falta é ligar a porta do portal nelas,
# e isso depende de decisão do dono sobre o que a obra pode abrir. O diário de
# obra não existe em lugar nenhum ainda.
# ---------------------------------------------------------------------------
AREAS: tuple[dict[str, Any], ...] = (
    {
        "chave": "pessoal",
        # ⚑ "Colaboradores", e não "Pessoal e DP" (23/11/2026). Ele: "quando
        # você fala Pessoal e DP, vamos chamar de colaboradores, fica melhor."
        "nome": "Colaboradores",
        # ⚑ A EXPLICAÇÃO SÓ PODE PROMETER O QUE A ÁREA TEM. Ela dizia
        # "férias", e férias NÃO É pedido de DP aqui — é do ponto. Ele viu, em
        # 10/11/2026: *"lá no resumo do portal tinha lá férias, e quando você
        # entrava, não tinha solicitação de férias. Estava tudo errado."*
        # Porta que anuncia o que não tem é pior que porta fechada: a pessoa
        # entra, não acha, e deixa de confiar no resto da tela. Há teste
        # conferindo cada palavra daqui contra os tipos da área.
        # ⚑ "readmissão" e "vale-transporte" SAÍRAM DA FRASE em 15/11/2026,
        # junto com os tipos: a readmissão acontece dentro do cadastro (pelo
        # CPF) e o vale-transporte dentro da ajuda de custo. Prometer na porta
        # um tipo que não está na lista é o defeito que esta frase já causou
        # uma vez, com férias.
        "explicacao": "cadastro, desligamento, prestador que vai para a "
                      "carteira, cargo, dados da pessoa, dependente e ajuda "
                      "de custo",
        "pronta": True,
        # ⚑ A AÇÃO QUE ESTA ÁREA EXIGE (18/11/2026) — ver o comentário de
        # `areas()`. Quem não a tem não vê a área, em vez de ver e esbarrar.
        "acao": "solicitar_dp",
    },
    {
        "chave": "suprimentos",
        # ⚑ "SUPRIMENTOS", E FECHADA POR ENQUANTO (23/11/2026). Ele: "eu queria
        # alterar para suprimentos. E eu queria manter desativado por
        # enquanto. Da mesma forma que a parte de pagamentos está desativada."
        #
        # A tela `/erp/portal/material` (pedir, receber e lançar) ESTÁ PRONTA e
        # continua respondendo — é para lá que o ERP manda em "Receber e
        # lançar a nota". O que fechou foi só a PORTA do portal. Para reabrir:
        # `pronta: True`, mais `so_tela: True` e `tela` como estão abaixo.
        "nome": "Suprimentos",
        "explicacao": "pedir material, ver o que está para chegar, receber "
                      "e lançar a nota e o boleto",
        "pronta": False,
        "enquanto_isso": "Continue pedindo material como você pede hoje.",
        "tela_quando_abrir": "/erp/portal/material",
        # Sem `acao` enquanto fechada: aparece para todos, marcada, como
        # Pagamentos. Ao reabrir, volta `"acao": "receber_material"`.
    },
    {
        "chave": "financeiro",
        # ⚑ "FINANCEIRO", E EM TESTE SÓ COM O ADMINISTRADOR (27/11/2026). Ele:
        # *"Pedir Pagamento, Fundo Fixo, Medição de Empreita e o Cadastro dela,
        # Cancelar um Pedido e uma forma de listar e visualizar todos esses
        # lançamentos, devem estar disponíveis no portal"* — e, na véspera:
        # *"vamos deixar ele ativo somente para o administrador."*
        #
        # Para quem não é administrador a área continua aparecendo FECHADA,
        # como antes. Abrir para a obra: `EM_TESTE_SO_ADMIN = False` em
        # `core/titulos/portal_financeiro.py`. Quem decide é `liberado()`, lá.
        "nome": "Financeiro",
        "explicacao": "pedir pagamento, fundo fixo, contrato e medição de "
                      "empreita, e acompanhar o que você pediu",
        "pronta": True,
        "so_tela": True,
        "tela": "/erp/portal/financeiro",
        "liberacao": "financeiro",
        "enquanto_isso": "Continue pedindo pagamento como você pede hoje.",
    },
    {
        "chave": "obra",
        "nome": "Diário de obra",
        "explicacao": "o que aconteceu na obra no dia",
        # ⚑ LIGADO EM 10/11/2026, a pedido dele: *"eu quero deixar ativo no
        # portal o diário de obras também."* Até então estava construído e
        # fechado de propósito (*"eu nem quero que esteja liberado nada além
        # do DP, a gente vai começar pelo DP"*) — e agora o DP andou.
        #
        # ⚑ ESTA ÁREA NÃO TEM TIPO DE SOLICITAÇÃO, e por isso ela não passa
        # pela conta de `TIPOS_POR_AREA`: o diário não é um pedido, é uma
        # TELA. Quem clica vai direto para ela. Ver `so_tela` abaixo.
        "pronta": True,
        "so_tela": True,
        "tela": "/erp/obras/diario",
        # ⚑ O DIÁRIO NÃO PEDE `solicitar_dp`, e é o conserto de 18/11/2026.
        # Ele: *"e para quem vai preencher diário de obra mas não vai acessar
        # DP, como faz?"* — e a resposta de então era ruim: a pessoa perdia o
        # diário junto. Ver `areas()`.
        "acao": "ver_diario",
    },
    {
        "chave": "sps_pipefy",
        # ⚑ SÓ ACOMPANHAMENTO, NUMA ABA NOVA (23/12/2026). Ele: *"dentro do
        # Portal, um botão Solicitações de Pagamento Pipefy (…) apenas para
        # acompanhamento, pois o lançamento continua via Pipefy. Clica e
        # redireciona para nova aba abrindo Solicitações."* Não é tela nova:
        # é a tela de Solicitações do Análise de SPs, que reconhece o login do
        # ERP e mostra só as SPs em que a pessoa é o "Responsável pelo
        # Registro" (`analisesps/web.py::portal`). Quem decide o que aparece é
        # o Análise de SPs, não esta lista.
        "nome": "Solicitações de Pagamento Pipefy",
        "explicacao": "acompanhar as SPs que você registrou no Pipefy, com "
                      "anexos e comprovante — só consulta",
        "pronta": True,
        "so_tela": True,
        "tela": "/analisesps/portal",
        "nova_aba": True,
        "acao": "ver_erp",
    },
)

# OS TIPOS QUE A TELA ENXUTA OFERECE, POR ÁREA. É um subconjunto de propósito:
# desconto em folha, por exemplo, é do DP — a obra não lança desconto no
# salário de ninguém. Quem tem alçada para mais abre pela tela cheia do ERP.
TIPOS_POR_AREA: dict[str, tuple[str, ...]] = {
    # ⚑ READMISSAO E VALE_TRANSPORTE SAÍRAM EM 15/11/2026, e a razão é a
    # mesma dos dois: eles deixaram de existir como tipo.
    #
    #   · readmissão → o pedido de CADASTRO detecta o CPF que já existe e se
    #     converte sozinho. Quem abre não precisa saber de antemão se a pessoa
    #     já passou pela empresa — e era justamente quem NÃO sabia que criava
    #     a segunda ficha dela.
    #   · vale-transporte → virou opção dentro da AJUDA_DE_CUSTO, onde as
    #     categorias de transporte já viviam.
    #
    # Deixá-los aqui seria pior que esquecer: a obra continuaria abrindo pelo
    # portal um tipo que a tela do DP não oferece mais.
    "pessoal": (
        "CADASTRO", "DESLIGAMENTO", "ADMISSAO_PRESTADOR",
        "ALTERACAO_CARGO", "ATUALIZACAO_DADOS", "DEPENDENTE", "AJUDA_DE_CUSTO",
        # 20/11/2026: a obra pede férias (ele: *"o administrativo de obra pode
        # pedir as férias"*) — e também altera e cancela, e pede o
        # cancelamento de um desligamento (ele: *"pode ser que seja a própria
        # obra (…) Ele vai fazer o pedido (…) em cima daquela solicitação de
        # desligamento."*).
        "FERIAS", "ALTERACAO_FERIAS", "CANCELAMENTO_FERIAS",
        "CANCELAR_DESLIGAMENTO",
        # 20/11/2026: a obra comunica o afastamento (o acidente não espera o
        # ponto) e o retorno.
        "AFASTAMENTO", "RETORNO_AFASTAMENTO", "DIVERSOS",
    ),
}

# ⚑ A CAIXINHA AGRUPADA (24/11/2026). Ele, abrindo os tipos: *"tem solicitação
# de férias, alteração de férias, cancelamento de férias. Não tem como agrupar
# melhor isso aqui, não? Colocar o cancelar solicitação de desligamento abaixo
# de desligamento de colaborador."* A ORDEM da caixinha é a destes grupos
# (não a de `TIPOS_POR_AREA`, que diz só O QUE a obra pode pedir), e cada grupo
# vira um título dentro da lista. Tipo que não estiver aqui cai em "Outros".
GRUPOS_DO_PESSOAL: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("Admissão", ("CADASTRO", "ADMISSAO_PRESTADOR")),
    ("Desligamento", ("DESLIGAMENTO", "CANCELAR_DESLIGAMENTO")),
    ("Férias", ("FERIAS", "ALTERACAO_FERIAS", "CANCELAMENTO_FERIAS")),
    ("Afastamento", ("AFASTAMENTO", "RETORNO_AFASTAMENTO")),
    ("Dados e benefícios", ("ALTERACAO_CARGO", "ATUALIZACAO_DADOS", "DEPENDENTE",
                            "AJUDA_DE_CUSTO")),
    ("Outros", ("DIVERSOS",)),
)


def _grupo_e_ordem(chave: str) -> tuple[str, int]:
    """O grupo do tipo e a posição dele na caixinha."""
    pos = 0
    for nome, chaves in GRUPOS_DO_PESSOAL:
        for k in chaves:
            if k == chave:
                return nome, pos
            pos += 1
    return "Outros", 999

# Mantido para quem já usava o nome antigo. É a soma das áreas, não uma
# segunda lista — duas listas para a mesma coisa divergem no primeiro mês.
TIPOS_DO_PORTAL = tuple(
    chave for area in TIPOS_POR_AREA.values() for chave in area)


def areas(s: Session, eu: dict[str, Any]) -> list[dict[str, Any]]:
    """As áreas que ESTA PESSOA pode usar, com quantos tipos cada uma oferece.

    A área que ainda não abriu vem com `pronta: False` e a frase do que fazer
    enquanto isso. A tela não decide nada disso: ela desenha o que vem daqui.

    ⚑ FILTRA PELA PESSOA DESDE 18/11/2026, e a docstring já prometia isso
    antes de o código fazer — `eu` chegava aqui e não era usado.

    O defeito apareceu numa pergunta dele: *"e para quem vai preencher diário
    de obra mas não vai acessar DP, como faz?"* A resposta de então era ruim.
    Tirar "Solicitar ao DP" da pessoa no cadastro fazia a tela esconder o
    BLOCO INTEIRO de abrir — e ela perdia o **diário** junto, que não tem nada
    a ver com o DP. Quem só lança diário ficava sem o botão do diário.

    Agora cada área diz a ação que exige (`acao`) e quem não a tem simplesmente
    não vê aquela área. ⚠️ Não vê — e não vê "fechada": `pronta: False` quer
    dizer "ainda não construímos isso", que é outra conversa. Marcar de fechado
    o que existe e a pessoa é que não alcança seria mentir na porta, o defeito
    que o comentário de "férias" acima descreve.
    """
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    from app.apps.erp.core.auth.permissoes import pode

    quem = eu.get("usuario") if isinstance(eu, dict) else None
    saida = []
    for a in AREAS:
        # A área EM TESTE: aberta só para quem `liberado()` deixa; para os
        # demais, fechada com o aviso de sempre — "vai vir".
        if a.get("liberacao") == "financeiro":
            from app.apps.erp.core.titulos.portal_financeiro import liberado
            saida.append({**a, "tipos": 0,
                          "pronta": bool(quem is not None and liberado(quem))})
            continue
        acao = a.get("acao")
        if acao and quem is not None and not pode(quem, acao):
            continue
        chaves = TIPOS_POR_AREA.get(a["chave"], ())
        quantos = len([k for k in chaves if k in svc_sp.TIPOS])
        saida.append({**a, "tipos": quantos,
                      # Área marcada como pronta mas sem tipo nenhum seria uma
                      # porta que abre para o vazio. Melhor ela se corrigir
                      # sozinha do que mentir.
                      #
                      # ⚑ A exceção é a área que é SÓ TELA (o diário): ela não
                      # oferece pedido nenhum e mesmo assim está pronta —
                      # clicar leva à tela.
                      "pronta": bool(a.get("pronta"))
                                and (quantos > 0 or bool(a.get("so_tela")))})
    return saida


class SemAcesso(Exception):
    """Não há sessão do ERP. Não é erro: é "entre primeiro"."""


def quem_esta(s: Session, usuario: Optional[Usuario]) -> dict[str, Any]:
    """Quem está usando a tela. A IDENTIDADE VEM DE FORA, nunca da sessão.

    O usuário já chega carregado pela rota (`_usuario_logado`), com as
    exceções de permissão do cadastro dentro dele. Isso não é detalhe: `pode()`
    lê essas exceções, e um usuário recarregado aqui pelo ORM viria SEM elas —
    a pessoa que teve uma permissão concedida ou tirada no cadastro passaria a
    ser julgada só pelo cargo, em silêncio.

    E a camada de regra não toca na sessão do navegador: quem conhece Flask é
    a rota. A versão anterior lia a sessão do aplicativo do PONTO aqui dentro,
    e foi assim que nasceu a segunda porta que o dono mandou desfazer em
    07/11/2026.

    Devolve também o COLABORADOR ligado ao usuário, quando existe: é ele que
    diz "por mim mesmo" num pedido. Usuário sem colaborador ligado (gente de
    escritório que nunca foi folha) simplesmente não tem esse atalho — pede
    por outra pessoa, se o perfil deixar.
    """
    u = usuario
    if u is None:
        raise SemAcesso("Entre no sistema para abrir ou acompanhar pedidos.")
    if not u.ativo:
        raise SemAcesso("Este acesso não está mais ativo.")
    # O vínculo com a folha é pelo CPF, que é a identidade da pessoa no ERP
    # inteiro. Sem CPF no usuário, não há como ligar — e não se inventa.
    eu_colaborador = None
    cpf = _digitos(getattr(u, "cpf", None))
    if cpf:
        eu_colaborador = s.scalars(
            select(Colaborador).where(Colaborador.cpf == cpf)).first()
    return {"usuario": u, "usuario_id": u.id, "nome": u.nome,
            "perfil": _perfil(u),
            "colaborador_id": eu_colaborador.id if eu_colaborador else None,
            "pessoa": eu_colaborador}


def _digitos(v: Any) -> str:
    return "".join(c for c in str(v or "") if c.isdigit())


def _perfil(u: Usuario) -> str:
    p = getattr(u, "perfil", None)
    return getattr(p, "value", None) or str(p or "")


def pode_pedir(s: Session, eu: dict[str, Any]) -> bool:
    """Este perfil abre pedido, ou só olha?

    NÃO INVENTO AÇÃO NOVA: é a `solicitar_dp` que o ERP já tem. O PARCEIRO
    (gente de fora, ligada a uma obra) já está de fora dela — então a decisão
    do dono em 07/11/2026, *"Parceria, a princípio, é só visualização. Se eu
    entender que é necessário dar, eu posso criar um perfil diferente"*, já é
    a regra em vigor, sem uma linha de código novo.

    Criar uma ação paralela aqui seria o começo de um segundo sistema de
    permissão — exatamente o que este arquivo deixou de ser.
    """
    from app.apps.erp.core.auth.permissoes import pode

    return pode(eu["usuario"], "solicitar_dp")


def obras_que_alcanca(s: Session, eu: dict[str, Any]) -> Optional[list[int]]:
    """As obras que esta pessoa alcança — a MESMA regra do resto do ERP.

    `None` quer dizer TODAS, e é o que `obras_do_usuario` devolve para quem
    enxerga a base inteira. Não reimplemento o recorte: duas regras de alcance
    que divergem é o pior dos dois mundos.
    """
    # ⚑ 24/11/2026: `obras_no_pessoal`. A equipe, as férias, os
    # termos e os pedidos do portal não têm "quem lançou"; com
    # `obras_do_usuario`, quem enxerga por autoria via a empresa inteira.
    from app.apps.erp.core.auth.permissoes import obras_no_pessoal

    return obras_no_pessoal(s, eu["usuario"])


def pode_pedir_por_outros(s: Session, eu: dict[str, Any]) -> bool:
    """Pede POR OUTRAS pessoas, ou só por si?

    Quem lança para a obra inteira (administrativo de obra, supervisor, gestor,
    DP) pede por quem está no alcance dele. Quem não tem essa alçada pede só
    por si — e para ele a pessoa do outro nem aparece na lista.
    """
    from app.apps.erp.core.auth.permissoes import pode

    # Quem enxerga a base inteira, ou lança para a obra, pede por outros. Quem
    # só enxerga o que ele mesmo lançou pede por si — e para ele a pessoa do
    # outro nem aparece na lista.
    return pode(eu["usuario"], "ver_pessoal") or pode(
        eu["usuario"], "editar_colaboradores")


# ⚑ QUEM PASSOU PELA OBRA NOS ÚLTIMOS 30 DIAS TAMBÉM É DELA (02/12/2026). O
# caso: a pessoa bateu dois dias numa obra e o resto do mês noutra; no dia 1º a
# obra de cadastro mudou sozinha (`obra_do_mes`), e o administrativo da
# primeira não a achava mais no portal — e ainda tinha o que pedir sobre
# aqueles dias. Decisão dele: "pode fazer a 2 com 30 dias". Por até 30 dias as
# duas obras alcançam a pessoa. Sem o ponto no banco, vale só o cadastro.
DIAS_DE_PASSAGEM = 30
_ponto: dict[str, bool] = {}


def _tem_ponto(s: Session) -> bool:
    if "existe" not in _ponto:
        _ponto["existe"] = s.execute(text(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = 'ponto' "
            "AND table_name = 'marcacoes'")).first() is not None
    return _ponto["existe"]


def _da_obra_sql(s: Session, alias: str = "c") -> str:
    """A pessoa é das obras `:obras` pelo cadastro OU por ter batido ponto
    numa delas nos últimos `DIAS_DE_PASSAGEM` dias."""
    base = f"{alias}.obra_id = ANY(:obras)"
    if not _tem_ponto(s):
        return f"({base})"
    return (f"({base} OR EXISTS (SELECT 1 FROM ponto.marcacoes m_ "
            f"WHERE m_.colaborador_id = {alias}.id AND m_.obra_id = ANY(:obras) "
            f"AND m_.status <> 'REJEITADA' "
            f"AND m_.data_referencia >= CURRENT_DATE - {DIAS_DE_PASSAGEM}))")


def _pode_pela_pessoa(s: Session, eu: dict[str, Any],
                      colaborador_id: Optional[int]) -> None:
    """Posso abrir pedido POR esta pessoa?

    Por mim mesmo, sempre. Por outro, só se ele estiver numa obra que eu
    alcanço. Fora disso responde "não encontrado", nunca "sem permissão": os
    números são sequenciais, e confirmar a existência de alguém permitiria
    varrer o cadastro de fora.
    """
    if not colaborador_id or int(colaborador_id) == eu["colaborador_id"]:
        return                      # por mim mesmo, sempre
    if not pode_pedir_por_outros(s, eu):
        # Não é "sem permissão": para quem não é administrativo, a pessoa do
        # outro simplesmente não existe. É a mesma escolha do resto do ERP.
        raise ErroNaoEncontrado("Pessoa não encontrada.")
    outro = s.get(Colaborador, int(colaborador_id))
    if outro is None:
        raise ErroNaoEncontrado("Pessoa não encontrada.")
    alcance = obras_que_alcanca(s, eu)
    # `None` quer dizer TODAS as obras — é o que `obras_do_usuario` devolve
    # para quem enxerga a base inteira. Tratar isso como conjunto vazio
    # proibiria justamente quem pode tudo.
    if alcance is not None and (outro.obra_id is None
                                or int(outro.obra_id) not in set(alcance)):
        # 02/12/2026: quem bateu ponto numa obra dele nos últimos 30 dias
        # também vale (a mesma régua da busca, `_da_obra_sql`).
        if not alcance or s.execute(text(
                f"SELECT 1 FROM colaboradores c WHERE c.id = :i AND {_da_obra_sql(s)}"),
                {"i": outro.id, "obras": list(alcance)}).first() is None:
            raise ErroNaoEncontrado("Pessoa não encontrada.")


# ---------------------------------------------------------------------------
# 1. ABRIR REQUISIÇÃO
# ---------------------------------------------------------------------------
def tipos(s: Session) -> list[dict[str, Any]]:
    """Os tipos que a tela oferece, CADA UM SABENDO DE QUE ÁREA É.

    A área vem no tipo e não numa segunda lista na tela: assim um tipo novo
    nasce na área certa sem ninguém lembrar de mexer no JavaScript.
    """
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp

    saida = []
    for area, chaves in TIPOS_POR_AREA.items():
        for k in chaves:
            if k not in svc_sp.TIPOS:
                continue
            d = svc_sp.TIPOS[k]
            # 26/11/2026: com os campos de cada vínculo — ver `campos_para_desenhar`.
            campos = svc_sp.campos_para_desenhar(d)
            # ⚑ A OBRA SÓ ONDE NÃO HÁ DE ONDE TIRÁ-LA (15/11/2026). Ele: *"a
            # obra está no cadastro. Ignora isso aí, tira isso aí"* — e,
            # perguntado se valia para gente nova: *"admissão nova ou de
            # colaborador demitido tem que ter a obra. Demais não precisa."*
            # Mesma regra da tela do DP, pela mesma razão: pedido sobre quem
            # já tem ficha tira a obra da ficha, e perguntar de novo abre a
            # porta para duas respostas diferentes.
            if not d["exige_pessoa"] and "obra_id" not in campos:
                campos.insert(0, "obra_id")
            grupo, ordem = _grupo_e_ordem(k) if area == "pessoal" else ("", 0)
            saida.append({
                "grupo": grupo, "_ordem": ordem,
                "chave": k, "area": area, "nome": d["nome"],
                "explicacao": d["explicacao"],
                "exige_pessoa": d["exige_pessoa"],
                # 26/11/2026: a diversa pode ser sobre alguém, sem obrigar.
                "pessoa_opcional": bool(d.get("pessoa_opcional")),
                # ⚑ O vínculo que este tipo aceita, quando ele aceita só um
                # (17/11/2026): a busca de pessoa filtra por ele.
                "so_vinculo": d.get("so_vinculo") or "",
                "campos": campos,
                # ⚑ O ASTERISCO E OS PAPÉIS VÊM DA REGRA, que os tirou do
                # Pipe. A tela não decide nem um nem outro — se decidisse,
                # divergiriam do que o servidor exige, e a pessoa descobriria
                # isso só na recusa do envio.
                "obrigatorios": (
                    [x for x in d.get("obrigatorios", ()) if x != "obra_id"]
                    if d["exige_pessoa"]
                    else ["obra_id"] + [x for x in d.get("obrigatorios", ())
                                        if x != "obra_id"]),
                # ⚑ O VÍNCULO DA PESSOA DECIDE OS CAMPOS (desligamento). A
                # obra escolhe a pessoa e o formulário se ajusta: carteira
                # pede forma e aviso prévio; prestador, só a data de saída.
                # A regra é a MESMA que a tela do DP lê — uma fonte só.
                "por_vinculo": {
                    v: {"campos": list(r.get("campos") or d["campos"]),
                        "obrigatorios": list(r.get("obrigatorios")
                                             or d.get("obrigatorios", ()))}
                    for v, r in (d.get("por_vinculo") or {}).items()},
                "documentos": list(d.get("documentos", ())),
                "documentos_se": {c: {v: list(p) for v, p in mapa.items()}
                                  for c, mapa in (d.get("documentos_se") or {}).items()},
                "obrigatorios_se": {c: {v: list(p) for v, p in mapa.items()}
                                    for c, mapa in (d.get("obrigatorios_se") or {}).items()},
                # ⚑ AS CONDIÇÕES DE CAMPO FALTAVAM NO PORTAL (15/11/2026), e
                # isso é buraco e não detalhe: o portal é a tela DA OBRA, e sem
                # elas ele mostrava "tipo de contrato" para quem tem carteira,
                # "valor do mês" para diarista e o valor do auxílio antes de a
                # categoria ser escolhida. A tela do DP tinha o motor; esta,
                # não. Mesma falha das três rodadas anteriores: eu conferi a
                # tela que estava construindo.
                "ocultos_se": {c: {v: list(p) for v, p in mapa.items()}
                               for c, mapa in (d.get("ocultos_se") or {}).items()},
                "visiveis_se": {c: {v: list(p) for v, p in mapa.items()}
                                for c, mapa in (d.get("visiveis_se") or {}).items()},
                # Campo cuja LISTA muda com outra resposta: o tipo de
                # contrato, que tem uma lista para CTPS e outra para
                # prestador (17/11/2026).
                "opcoes_se": {
                    c: {v: {vv: list(pp) for vv, pp in m.items()}
                        for v, m in mapa.items()}
                    for c, mapa in (d.get("opcoes_se") or {}).items()},
                # O rótulo→código: as condições são escritas com o código que
                # o banco guarda, e a caixinha manda o rótulo. Sem isto a
                # condição não dispara — defeito que já aconteceu na tela do
                # DP, com o "Tipo de Contrato".
                "traducoes": {x: dict(svc_sp.DO_PIPE_PARA_O_CODIGO[x])
                              for x in campos
                              if x in svc_sp.DO_PIPE_PARA_O_CODIGO},
                "repete": bool(d.get("repete")),
                "vem_do_documento": dict(d.get("vem_do_documento") or {}),
                # ⚑ O QUE O CADASTRO JÁ TEM não se pergunta de novo. Ele, em
                # 10/11/2026: *"vamos requerer os dados. Se não tivermos, né?
                # Acho que é interessante uma consulta, ver se tem CTPS, se
                # tem PIS."* O mapa diz de qual coluna cada campo vem; a tela
                # preenche ao escolher a pessoa e marca como conferência.
                "ja_no_cadastro": dict(d.get("ja_no_cadastro") or {}),
            })
    # A ordem da caixinha é a dos grupos (24/11/2026); estável dentro da área.
    saida.sort(key=lambda x: (x["area"], x.pop("_ordem", 0)))
    return saida


def listas_fechadas(s: Session | None = None) -> dict[str, list[dict[str, str]]]:
    """As caixinhas do portal, com a chave sendo O NOME DO CAMPO do formulário.

    SEM ISTO O CAMPO VIRA TEXTO LIVRE, e aí a obra digita "acordo", "mandado
    embora" e "pediu pra sair" para a mesma coisa — e o DP passa a traduzir à
    mão o que o sistema já sabe.

    A fonte é o `DA_LISTA` do próprio cadastro, não uma cópia: lista que mudar
    lá muda aqui sozinha. A chave é o nome do campo (`categoria_transporte`),
    nunca o nome da lista (`categoria`) — errar isso faz o campo voltar a ser
    texto livre sem ninguém perceber, porque a tela não reclama.
    """
    from app.apps.erp.core.cadastros import pessoas as svc

    ROTULOS = {
        "sexo": svc.SEXO_ROTULOS, "estado_civil": svc.ESTADO_CIVIL_ROTULOS,
        "escolaridade": svc.ESCOLARIDADE_ROTULOS,
        "vinculo": svc.VINCULO_ROTULOS, "tipo_contrato": svc.TIPO_CONTRATO_ROTULOS,
        "categoria_alimentacao": svc.CATEGORIA_ALIMENTACAO_ROTULOS,
        "categoria_transporte": svc.CATEGORIA_TRANSPORTE_ROTULOS,
        "meio_transporte": svc.MEIO_TRANSPORTE_ROTULOS,
    }
    # FORA DE USO NÃO APARECE para quem está abrindo pedido novo. O cadastro
    # antigo que já tem "cartão" continua lendo — só não se escolhe de novo.
    FORA_DE_USO = {"categoria_transporte": set(svc.CATEGORIAS_TRANSPORTE_FORA_DE_USO)}

    def par(campo, chaves, rotulos):
        fora = FORA_DE_USO.get(campo, set())
        return [{"valor": c, "rotulo": rotulos.get(c, c)}
                for c in chaves if c not in fora]

    listas = {campo: par(campo, chaves, ROTULOS.get(campo, {}))
              for campo, chaves in svc.DA_LISTA.items()}
    # ⚑ TIPO DE CONTRATO: os de CTPS E os de prestador, nesta ordem
    # (17/11/2026). O `DA_LISTA` traz todos os valores aceitos, inclusive os
    # que só servem para LER ficha antiga — esta lista é a de ESCOLHER.
    #
    # Em 15/11/2026 eram só os de prestador, porque "CTPS é sempre CLT". Ele
    # corrigiu a premissa em 17/11/2026: *"Se Jovem Aprendiz é CTPS,
    # precisamos poder selecionar o tipo de contrato entre: CLT (tempo
    # indeterminado), CLT (tempo determinado), Jovem Aprendiz."* Jovem
    # aprendiz tem carteira, então a escolha existe dos dois lados.
    #
    # Quem mostra a metade certa é a TELA, por `opcoes_se` — e não esta
    # lista, que precisa conter as duas para a caixinha nunca ficar sem a
    # opção certa enquanto a pessoa troca de documentação.
    listas["tipo_contrato"] = par(
        "tipo_contrato",
        svc.TIPOS_CONTRATO_CTPS + svc.TIPOS_CONTRATO_PRESTADOR,
        svc.TIPO_CONTRATO_ROTULOS)
    # Estes dois são campos do PEDIDO, não do cadastro, então não estão no
    # `DA_LISTA` — mas a lista é a mesma do cadastro.
    listas["forma_desligamento"] = par(
        "forma_desligamento", svc.FORMAS_DESLIGAMENTO,
        svc.FORMA_DESLIGAMENTO_ROTULOS)
    # 26/11/2026: como o prestador saiu (o desligamento dele não tem as formas da CLT).
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    listas["saida_prestador"] = [{"valor": x, "rotulo": x}
                                 for x in svc_sp.SAIDAS_DE_PRESTADOR]
    listas["parentesco"] = par("parentesco", svc.PARENTESCOS,
                               svc.PARENTESCO_ROTULOS)
    # 24/11/2026: no pedido de demissão, a obra diz se a pessoa sai de
    # imediato ou trabalha o aviso — o mais comum vem primeiro.
    listas["cumpre_aviso"] = [
        {"valor": "0", "rotulo": "Não — sai de imediato (pede dispensa do aviso)"},
        {"valor": "1", "rotulo": "Sim — vai trabalhar os 30 dias do aviso"}]
    listas["pix_tipo"] = [{"valor": v, "rotulo": r} for v, r in (
        ("CPF", "CPF"), ("CNPJ", "CNPJ"), ("EMAIL", "E-mail"),
        ("TELEFONE", "Telefone"), ("ALEATORIA", "Chave aleatória"))]

    # Cargo e convenção vêm do banco: são cadastro, mudam sem código.
    if s is not None:
        listas["cargo_id"] = [
            {"valor": str(l["id"]), "rotulo": l["nome"]}
            for l in s.execute(text(
                "SELECT id, nome FROM cargos WHERE ativo IS NOT FALSE"
                " ORDER BY nome")).mappings().all()]
        listas["convencao_id"] = [
            {"valor": str(l["id"]), "rotulo": l["nome"]}
            for l in s.execute(text(
                "SELECT id, nome FROM convencoes WHERE ativo IS NOT FALSE"
                " ORDER BY nome")).mappings().all()]
        # ⚑ AS EMPRESAS DO GRUPO vêm do CADASTRO, não de uma lista digitada
        # no código. Ele, em 11/11/2026: *"empresa para registro e CNPJ para
        # admissão é campo duplicado. É a mesma informação."* Empresa nova do
        # grupo entra sozinha aqui, sem ninguém lembrar de mexer em código.
        # ⚑ TODAS AS ATIVAS, inclusive a que está sem CNPJ — ela aparece
        # dizendo que está (15/11/2026). O campo é a EMPRESA; o CNPJ é um dado
        # dela. Antes o campo pedia o CNPJ, e por isso a empresa sem CNPJ
        # desaparecia da lista sem explicação.
        from app.apps.erp.core import pessoal_solicitacoes as svc_sp_emp
        listas["empresa_id"] = [
            {"valor": x["id"], "rotulo": x["rotulo"]}
            for x in svc_sp_emp.empresas_para_escolher(s)]
        # ⚑ "Cargo Pleiteado" e "Cargo Deferido" são o nome do Pipe para a
        # MESMA lista de cargos. Sem estas duas linhas eles saíam como texto
        # livre — e ele viu: *"o cargo. Se o cara já tem cargo, já era para
        # estar pré-selecionado aqui."*
        listas["cargo_pleiteado_id"] = listas["cargo_id"]
        listas["cargo_deferido_id"] = listas["cargo_id"]

    # ⚑ AS CAIXINHAS DO PIPE, com as opções exatas. A fonte é o `CATEGORIAS`
    # de `pessoal_solicitacoes`, que as tirou do arquivo exportado — não uma
    # segunda cópia aqui. Campo do Pipe que vira texto livre é a obra
    # digitando a mesma coisa de dez jeitos, que é o que esta tela existe
    # para acabar.
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp

    # ⚑ QUEM VENCE QUANDO OS DOIS TÊM LISTA, e a divisão tem motivo:
    #
    # · O PIPE vence no que é escolha DO PEDIDO. "Parentesco", no pedido, é
    #   Filho ou Cônjuge — é quem dá direito a salário-família, e é o que a
    #   equipe escolhe há anos. O cadastro tem oito parentescos porque o DP
    #   registra enteado e avó depois; isso é do cadastro, não do pedido.
    #
    # · O CADASTRO vence nos BENEFÍCIOS, e por uma razão prática: ele aposenta
    #   opção que não se oferece mais ("Cartão", no transporte). Deixar o Pipe
    #   vencer aqui reabriria a opção aposentada, e alguém escolheria.
    MANDA_O_CADASTRO = {"categoria_alimentacao", "categoria_transporte",
                        "meio_transporte"}
    for campo, opcoes in svc_sp.CATEGORIAS.items():
        if campo in MANDA_O_CADASTRO and campo in listas:
            continue
        listas[campo] = [{"valor": o, "rotulo": o} for o in opcoes]
    return listas


def abrir(s: Session, dados: dict[str, Any],
          usuario: Optional[Usuario]) -> dict[str, Any]:
    """Abre a requisição em nome de quem está no portal.

    Reusa `pessoal_solicitacoes.abrir` — a MESMA função da tela do ERP, com as
    mesmas críticas. Fila com duas portas e duas regras seria fila com dois
    comportamentos, e o DP descobriria a diferença no pior dia.
    """
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp

    eu = quem_esta(s, usuario)
    tipo = str(dados.get("tipo") or "").strip().upper()
    if tipo not in TIPOS_DO_PORTAL:
        raise ErroValidacao(
            "Este tipo de pedido não é aberto pela obra — fale com o DP.")
    # ⚑ A READMISSÃO DE QUEM SAIU DE OUTRA OBRA (19/11/2026). O desligado
    # escolhido na busca da admissão pode ter trabalhado em qualquer obra — é
    # justamente quem volta. Para ele o alcance por obra não vale; para todo
    # o resto, vale como sempre.
    alvo = s.get(Colaborador, int(dados["colaborador_id"])) \
        if dados.get("colaborador_id") else None
    if not (tipo == "CADASTRO" and alvo is not None
            and (alvo.situacao or "").upper() == "DESLIGADO"
            and pode_pedir_por_outros(s, eu)):
        _pode_pela_pessoa(s, eu, dados.get("colaborador_id"))

    r = svc_sp.abrir(s, {**dados, "tipo": tipo,
                         "requerente": eu["nome"]}, usuario=None)
    # QUEM ABRIU É COLABORADOR, não usuário do ERP (migração 091). Sem esta
    # coluna, o pedido do portal ficaria sem autor — e autor é o que permite a
    # pessoa acompanhar o que ela mesma abriu.
    s.execute(text("""UPDATE dp_solicitacoes
                         SET solicitante_colaborador_id = :c,
                             solicitante_id = COALESCE(solicitante_id, :u)
                       WHERE id = :s"""),
              {"c": eu["colaborador_id"], "u": eu["usuario_id"], "s": r["id"]})
    # Quem entra no portal sem ficha de colaborador (gente de escritório) não
    # tem onde pendurar o evento — e o evento sem dono derrubava o pedido
    # inteiro (achado em 19/11/2026, abrindo a admissão como administrador).
    if eu["colaborador_id"]:
        registrar_evento(s, "colaborador", eu["colaborador_id"],
                         "PEDIDO_PELO_PORTAL",
                         {"numero": r.get("numero"), "tipo": tipo}, None)
    s.flush()
    return {**r, "aberto_por": eu["nome"]}


# ---------------------------------------------------------------------------
# 2. ACOMPANHAR
# ---------------------------------------------------------------------------
def meus_pedidos(s: Session, usuario: Optional[Usuario]) -> list[dict[str, Any]]:
    """O que EU abri, e em que pé está. Sem salário, sem dado de ninguém."""
    eu = quem_esta(s, usuario)
    # ⚑ A PESSOA DO PEDIDO, INDIVIDUALIZADA (19/11/2026). Ele: *"uma admissão
    # de colaborador que não existia no sistema ficou sem nome (…) Para
    # individualizar a pessoa, o ideal é que tenha o nome, a obra, CPF e o
    # cargo."* O nome vinha só do cadastro; pedido sem cadastro ligado ficava
    # em branco, mesmo com o nome escrito no pedido.
    # E "o que EU abri" passa a valer também para quem entra sem ficha de
    # colaborador (gente de escritório): pelo usuário.
    linhas = s.execute(text("""
        SELECT sol.id, sol.numero, sol.tipo, sol.situacao, sol.criado_em,
               sol.colaborador_id, sol.dados,
               sol.resposta, COALESCE(c.nome, sol.nome_informado) AS pessoa,
               COALESCE(c.cpf, sol.cpf_informado) AS cpf,
               o.codigo AS obra, COALESCE(gc.nome, gp.nome) AS cargo,
               (sol.situacao = 'RECUSADA' AND NOT EXISTS (
                    SELECT 1 FROM dp_solicitacao_eventos e
                     WHERE e.solicitacao_id = sol.id
                       AND e.acao = :visto)) AS recusa_nao_vista,
               -- 26/11/2026: o resolvido também avisa (só os de agora em
               -- diante — os antigos não viram alerta de uma vez).
               (sol.situacao = 'ATENDIDA' AND sol.atualizado_em >= DATE '2026-11-27'
                AND NOT EXISTS (
                    SELECT 1 FROM dp_solicitacao_eventos e
                     WHERE e.solicitacao_id = sol.id
                       AND e.acao = :visto_ok)) AS resolvido_nao_visto
          FROM dp_solicitacoes sol
          LEFT JOIN colaboradores c ON c.id = sol.colaborador_id
          LEFT JOIN obras o ON o.id = sol.obra_id
          LEFT JOIN cargos gc ON gc.id = c.cargo_id
          LEFT JOIN cargos gp ON gp.id::text = (sol.dados ->> 'cargo_pleiteado_id')
         WHERE (sol.solicitante_colaborador_id = :eu
                OR (:u IS NOT NULL AND sol.solicitante_id = :u))
         ORDER BY sol.id DESC LIMIT 100"""),
        {"eu": eu["colaborador_id"], "u": eu["usuario_id"],
         "visto": RECUSA_VISTA, "visto_ok": RESULTADO_VISTO}).mappings().all()
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    return [{
        "numero": l["numero"],
        # O código e a pessoa: é o que o botão "Pedir o cancelamento" do
        # desligamento usa para abrir o pedido já com a pessoa escolhida.
        "tipo_codigo": l["tipo"], "colaborador_id": l["colaborador_id"],
        "id": l["id"],
        "mudanca_pedida": ((l["dados"] or {}).get("mudanca_pedida") or {}).get("texto", ""),
        "tipo": svc_sp.TIPOS.get(l["tipo"], {}).get("nome", l["tipo"]),
        # O RÓTULO EM PORTUGUÊS, NÃO O CÓDIGO. Quem olha está na obra, no
        # celular: "EM_ANALISE" na tela é defeito, não detalhe. E o rótulo é o
        # MESMO que o DP vê na tela dele — a mesma palavra nos dois lados.
        "situacao": svc_sp.SITUACAO_ROTULOS.get(l["situacao"], l["situacao"]),
        "pessoa": l["pessoa"] or "",
        "cpf": _cpf_inteiro(l["cpf"]) if l["cpf"] else "",
        "obra": l["obra"] or "", "cargo": l["cargo"] or "",
        "quando": str(l["criado_em"]), "resposta": l["resposta"] or "",
        "recusa_nao_vista": bool(l["recusa_nao_vista"]),
        "resolvido_nao_visto": bool(l["resolvido_nao_visto"]),
    } for l in linhas]


# ---------------------------------------------------------------------------
# ⚑ A RECUSA APARECE NA ENTRADA DO PORTAL (25/11/2026). Ele: *"uma recusa é
# algo mais crítico (…) o natural é ser atendido. Aí quando você recusa, o
# ideal é que a pessoa, na hora que ela logasse no portal, ela já se deparasse
# com aquela mensagem, aquele alerta de recusa."*
#
# Antes, a recusa só virava uma etiqueta vermelha no fim da lista "o que você
# pediu" — quem não rolava a tela até lá não sabia. Agora ela fica no ALTO,
# com o motivo, até quem pediu tocar em "Entendi". O "visto" é um evento na
# trilha do pedido (sem coluna nova): o DP enxerga quando a obra viu.
# ---------------------------------------------------------------------------
RECUSA_VISTA = "QUEM_PEDIU_VIU_A_RECUSA"
RESULTADO_VISTO = "QUEM_PEDIU_VIU_O_RESULTADO"   # o "resolvido" (26/11/2026)


# ---------------------------------------------------------------------------
# ⚑ ONDE A RECUSA DE ASSINAR NÃO VALE (25/11/2026). A recusa com duas
# testemunhas é a praxe para documento que a EMPRESA comunica (aviso prévio,
# aviso de férias): a pessoa foi avisada, assinando ou não. Nos documentos que
# são a VONTADE da própria pessoa, recusar é o contrário do documento — e a
# recusa validada contava como "concluído", deixando a rescisão (ou o desconto)
# seguir sem a carta e sem a autorização. Ele, no mesmo dia: *"pedido de
# demissão tem que ter carta de pedido sempre."*
#
# A trava de verdade está em `core/termos.registrar_recusa` (vale também para
# a central do aplicativo do ponto); aqui é só a tela não oferecer a recusa.
# ---------------------------------------------------------------------------
def recusa_nao_vale(tipo: str) -> str:
    """O motivo de a recusa não valer para este tipo de documento, ou "".
    A lista mora em `termos.TIPOS_SEM_RECUSA`, que trava as duas portas."""
    from app.apps.erp.core import termos
    return termos.TIPOS_SEM_RECUSA.get(str(tipo or "").upper(), "")


def ciente_da_recusa(s: Session, solicitacao_id: int,
                     usuario: Optional[Usuario]) -> None:
    """Quem pediu marca que viu a recusa. Pedido de outro: não encontrado."""
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    eu = quem_esta(s, usuario)
    linha = s.execute(text("""
        SELECT situacao FROM dp_solicitacoes
         WHERE id = :i AND (solicitante_colaborador_id = :eu
                            OR (:u IS NOT NULL AND solicitante_id = :u))"""),
        {"i": solicitacao_id, "eu": eu["colaborador_id"],
         "u": eu["usuario_id"]}).first()
    if linha is None or linha[0] not in ("RECUSADA", "ATENDIDA"):
        raise ErroNaoEncontrado("Pedido não encontrado.")
    acao = RECUSA_VISTA if linha[0] == "RECUSADA" else RESULTADO_VISTO
    ja = s.execute(text("SELECT 1 FROM dp_solicitacao_eventos WHERE "
                        "solicitacao_id = :i AND acao = :a"),
                   {"i": solicitacao_id, "a": acao}).first()
    if ja is None:
        svc_sp._evento(s, solicitacao_id, acao,
                       {"nome": eu.get("nome") or ""}, usuario)


def ferias_da_equipe(s: Session, usuario: Optional[Usuario]) -> list[dict[str, Any]]:
    """As férias chegando e em curso de quem esta pessoa cuida (20/11/2026).

    Ele: *"quando estiver se aproximando as férias (…) tanto o DP quanto a
    pessoa que bate o ponto desse colaborador tem que estar ciente."* Quem
    cuida do ponto na obra é quem a alcança — o administrativo de obra, pela
    mesma regra de alcance do resto do portal. Quem pede só por si vê as
    próprias férias.
    """
    from app.apps.erp.core import ferias as svc_ferias
    eu = quem_esta(s, usuario)
    if pode_pedir_por_outros(s, eu):
        lista = svc_ferias.chegando(s, obras=obras_que_alcanca(s, eu))
    elif eu.get("colaborador_id"):
        lista = [f for f in svc_ferias.chegando(s)
                 if f["colaborador_id"] == eu["colaborador_id"]]
    else:
        lista = []
    # Sem o histórico e sem número de pedido do DP: é aviso, não ficha.
    campos = ("colaborador_id", "pessoa", "cargo", "obra", "inicio", "fim",
              "retorno", "dias", "situacao_rotulo", "faltam_dias", "momento")
    return [{**{k: f[k] for k in campos},
             "mudanca": (f["mudanca"] or {}).get("rotulo", "")} for f in lista]


def experiencias_da_equipe(s: Session, usuario: Optional[Usuario]) -> list[dict[str, Any]]:
    """Contratos de experiência da equipe que terminam nos próximos dias
    (20/11/2026). Para quem cuida da obra — o administrativo decide com o DP
    se efetiva, prorroga ou encerra."""
    from app.apps.erp.core import pessoal_experiencia
    try:
        eu = quem_esta(s, usuario)
        if not pode_pedir_por_outros(s, eu):
            return []
        return pessoal_experiencia.terminando(s, obras_que_alcanca(s, eu))
    except SemAcesso:
        return []


def termos_para_assinar(s: Session, usuario: Optional[Usuario]) -> list[dict[str, Any]]:
    """Os documentos que a obra tem de levar para a pessoa assinar (20/11/2026).
    Para quem alcança a obra — o administrativo, que conduz a assinatura."""
    from app.apps.erp.core import termos
    try:
        eu = quem_esta(s, usuario)
        if not pode_pedir_por_outros(s, eu):
            return []
        return termos.pendentes(s, obras_que_alcanca(s, eu))
    except SemAcesso:
        return []


# ---------------------------------------------------------------------------
# 3. A DEVOLUÇÃO DE DOCUMENTO — o fluxo que ele desenhou em voz alta
#
# > *"digamos que eu precise que a obra me mande um determinado documento.
# > Imagina aí, a rescisão chegou, contabilidade fez tal, a gente encaminhou
# > para a obra, para a obra coletar a assinatura das pessoas (…) eu preciso que
# > aquela documentação seja devolvida. E essa devolução não pode ser via
# > WhatsApp. Tem que ser via sistema."*
#
# Então: o DP abre a pendência, o WhatsApp AVISA e COBRA, e o arquivo volta por
# aqui — com tipo, com dono e com prazo.
# ---------------------------------------------------------------------------
def minhas_devolucoes(s: Session, usuario: Optional[Usuario]) -> list[dict[str, Any]]:
    """O que a obra tem de devolver. Aparece para quem alcança a obra."""
    eu = quem_esta(s, usuario)
    obras = obras_que_alcanca(s, eu)
    # TODAS (None) É DIFERENTE DE NENHUMA ([]). Quem enxerga a base inteira
    # recebe None de `obras_do_usuario`; tratar isso como lista vazia
    # esconderia tudo justamente de quem pode ver tudo. Quem enxerga por
    # AUTORIA também recebe None — e para ele o recorte não é a obra, é o
    # `solicitante`, que a consulta de pedidos já aplica.
    if obras is not None and not obras:
        return []
    linhas = s.execute(text("""
        SELECT d.id, d.numero, d.o_que, d.documento_esperado, d.prazo,
               d.situacao, d.cobrancas, d.documento_enviado_id,
               c.nome AS pessoa, o.codigo AS obra,
               t.nome AS documento_nome
          FROM dp_devolucoes d
          LEFT JOIN colaboradores c ON c.id = d.colaborador_id
          LEFT JOIN obras o ON o.id = d.obra_id
          LEFT JOIN documento_tipos t ON t.codigo = d.documento_esperado
         WHERE (:todas OR d.obra_id = ANY(:obras))
           AND d.situacao IN ('ABERTA', 'COBRADA')
         ORDER BY (d.prazo IS NULL), d.prazo, d.id"""),
        {"obras": obras or [], "todas": obras is None}).mappings().all()
    hoje = date.today()
    return [{
        "id": l["id"], "numero": l["numero"], "o_que": l["o_que"],
        "pessoa": l["pessoa"] or "", "obra": l["obra"] or "",
        "documento": l["documento_nome"] or l["documento_esperado"],
        "prazo": str(l["prazo"]) if l["prazo"] else None,
        "atrasada": bool(l["prazo"] and l["prazo"] < hoje),
        "cobrancas": l["cobrancas"],
        "tem_anexo_para_baixar": bool(l["documento_enviado_id"]),
        # ⚑ 30/11/2026: os arquivos que o DP mandou, para a obra baixar e
        # imprimir — antes o portal não mostrava nenhum.
        "arquivos": arquivos_da_devolucao(s, l["id"]),
    } for l in linhas]


_TEM_LISTA: dict[str, bool] = {}


def devolucao_tem_lista(s: Session) -> bool:
    """A migração 133 (vários arquivos por devolução) já foi aplicada?"""
    if "ok" not in _TEM_LISTA:
        _TEM_LISTA["ok"] = bool(s.execute(text("""
            SELECT 1 FROM information_schema.columns
             WHERE table_name = 'dp_devolucoes' AND column_name = 'documentos_enviados'
        """)).first())
    return _TEM_LISTA["ok"]


def arquivos_da_devolucao(s: Session, devolucao_id: int) -> list[dict[str, Any]]:
    """Os documentos que foram para a obra nesta pendência, na ordem."""
    lista = "d.documentos_enviados" if devolucao_tem_lista(s) else "ARRAY[d.documento_enviado_id]"
    return [dict(l) for l in s.execute(text(f"""
        SELECT doc.id AS documento_id, doc.anexo_id,
               COALESCE(doc.nome_original, doc.nome_padronizado) AS nome
          FROM dp_devolucoes d
          JOIN LATERAL unnest({lista}) WITH ORDINALITY AS x(doc_id, ordem) ON TRUE
          JOIN documentos doc ON doc.id = x.doc_id
         WHERE d.id = :d ORDER BY x.ordem"""), {"d": devolucao_id}).mappings().all()]


def arquivo_para_a_obra(s: Session, devolucao_id: int, documento_id: int,
                        usuario: Optional[Usuario]):
    """O arquivo que a obra baixa pelo portal. Só de pendência de obra que ela
    alcança, e só documento que foi mandado nela — fora disso, "não encontrado"."""
    eu = quem_esta(s, usuario)
    linha = s.execute(text("SELECT obra_id FROM dp_devolucoes WHERE id = :d"),
                      {"d": devolucao_id}).mappings().first()
    alcance = obras_que_alcanca(s, eu)
    if linha is None or (alcance is not None and linha["obra_id"] not in set(alcance)):
        raise ErroNaoEncontrado("Arquivo não encontrado.")
    achado = next((a for a in arquivos_da_devolucao(s, devolucao_id)
                   if int(a["documento_id"]) == int(documento_id)), None)
    if achado is None or not achado["anexo_id"]:
        raise ErroNaoEncontrado("Arquivo não encontrado.")
    from app.apps.erp.core.documentos.armazenamento import conteudo_de, obter
    a = obter(s, achado["anexo_id"])
    return conteudo_de(s, a), (a.mime_type or "application/octet-stream"), achado["nome"]


def devolver(s: Session, devolucao_id: int, conteudo: bytes,
             usuario: Optional[Usuario],
             nome_arquivo: str, *, pelo_escritorio: bool = False) -> dict[str, Any]:
    """A obra devolve o documento assinado. Arquiva no Drive e fecha a pendência.

    O TIPO vem da pendência, não do nome do arquivo: "foto.jpg" não diz nada, e
    quem abriu a pendência sabia exatamente o que estava esperando. É isso que
    faz o documento ser ACHÁVEL depois.
    """
    from app.apps.erp.core.arquivo import service as svc_arq

    # ⚑ O PLANO B (23/11/2026). Ele: *"pode ser que uma obra (…) tem um
    # problema, não tem internet (…) a gente tem que ter uma alternativa, plano
    # B."* O papel que chegou ao ESCRITÓRIO (malote, mão, e-mail) o DP anexa
    # daqui: a pendência fecha do mesmo jeito e segue para a validação. A rota
    # é do DP (`atender_dp`); o alcance por obra é o do portal, não se aplica.
    eu = ({"nome": f"{usuario.nome if usuario else '?'} (DP, no escritório)",
           "colaborador_id": None} if pelo_escritorio else quem_esta(s, usuario))
    linha = s.execute(text("""
        SELECT id, numero, obra_id, colaborador_id, documento_esperado, situacao
          FROM dp_devolucoes WHERE id = :d"""),
        {"d": devolucao_id}).mappings().first()
    if linha is None:
        raise ErroNaoEncontrado("Pendência não encontrada.")
    alcance = None if pelo_escritorio else obras_que_alcanca(s, eu)
    if alcance is not None and linha["obra_id"] not in set(alcance):
        raise ErroNaoEncontrado("Pendência não encontrada.")
    if linha["situacao"] not in ("ABERTA", "COBRADA"):
        raise ErroValidacao(
            f"A pendência {linha['numero']} já está "
            f"{linha['situacao'].lower()}.")
    if not conteudo:
        raise ErroValidacao("Escolha o arquivo do documento.")

    d = svc_arq.arquivar(
        s, conteudo, nome_arquivo or "documento",
        tipo_codigo=linha["documento_esperado"],
        colaborador_id=linha["colaborador_id"],
        referencia=(f"{linha['numero']} — recebido no escritório"
                    if pelo_escritorio else f"{linha['numero']} — devolvido pela obra"),
        origem="TELA" if pelo_escritorio else "PORTAL",
        observacao=(f"anexado por {eu['nome']}" if pelo_escritorio
                    else f"devolvido por {eu['nome']} pelo portal"),
        usuario=None)
    s.execute(text("""
        UPDATE dp_devolucoes
           SET situacao = 'DEVOLVIDA', documento_id = :doc, devolvido_em = now(),
               devolvido_por_colaborador = :quem
         WHERE id = :d"""),
        {"doc": d.id, "quem": eu["colaborador_id"], "d": devolucao_id})
    registrar_evento(s, "colaborador", linha["colaborador_id"] or 0,
                     "DOCUMENTO_RECEBIDO_NO_ESCRITORIO" if pelo_escritorio
                     else "DOCUMENTO_DEVOLVIDO_PELO_PORTAL",
                     {"devolucao": linha["numero"], "por": eu["nome"],
                      "documento_id": d.id}, None)
    s.flush()
    return {"devolvida": True, "numero": linha["numero"], "documento_id": d.id}


# ---------------------------------------------------------------------------
# O LADO DO DP: abrir a pendência e cobrar
# ---------------------------------------------------------------------------
def proximo_numero_devolucao(s: Session) -> str:
    n = s.execute(text("SELECT nextval('dp_devolucao_numero_seq')")).scalar()
    return f"DV-{int(n):05d}"


def abrir_devolucao(s: Session, dados: dict[str, Any],
                    usuario: Optional[Any] = None) -> dict[str, Any]:
    """O DP manda algo para a obra fazer e esperar de volta.

    Nasce com PRAZO sempre: pendência sem prazo não é cobrável, e pendência que
    ninguém cobra é a mesma coisa que não existir.
    """
    colaborador_id = int(dados["colaborador_id"]) if dados.get("colaborador_id") else None
    c = s.get(Colaborador, colaborador_id) if colaborador_id else None
    if c is None:
        raise ErroValidacao("Escolha a pessoa de quem é o documento.")
    obra_id = int(dados["obra_id"]) if dados.get("obra_id") else c.obra_id
    if not obra_id:
        raise ErroValidacao(
            "Sem obra não há para quem mandar — informe a obra que vai devolver.")
    o_que = " ".join(str(dados.get("o_que") or "").split())
    if len(o_que) < 5:
        raise ErroValidacao("Escreva o que a obra tem de fazer e devolver.")
    tipo = str(dados.get("documento_esperado") or "").strip().upper()
    if not tipo:
        raise ErroValidacao(
            "Diga qual documento tem de voltar — é o que faz a devolução ser "
            "conferível e achável depois.")
    dias = int(dados.get("dias") or 5)
    numero = proximo_numero_devolucao(s)
    # ⚑ VÁRIOS ARQUIVOS, ESCOLHIDOS PELO DP (30/11/2026, migração 133).
    docs = [int(x) for x in (dados.get("documentos_enviados") or []) if str(x).isdigit()]
    primeiro = docs[0] if docs else dados.get("documento_enviado_id")
    linha = s.execute(text("""
        INSERT INTO dp_devolucoes (numero, pedido_id, colaborador_id, obra_id,
                                   o_que, documento_enviado_id,
                                   documento_esperado, prazo, aberto_por)
        VALUES (:n, :ped, :c, :o, :q, :env, :tipo, :prazo, :u)
        RETURNING id"""),
        {"n": numero,
         "ped": int(dados["pedido_id"]) if dados.get("pedido_id") else None,
         "c": c.id, "o": obra_id, "q": o_que,
         "env": primeiro, "tipo": tipo,
         "prazo": date.today() + timedelta(days=dias),
         "u": usuario.id if usuario else None}).one()
    if devolucao_tem_lista(s):
        s.execute(text("""UPDATE dp_devolucoes SET documentos_enviados = :docs,
                                 solicitacao_id = :sol WHERE id = :i"""),
                  {"docs": docs or ([int(primeiro)] if primeiro else []),
                   "sol": int(dados["solicitacao_id"]) if dados.get("solicitacao_id") else None,
                   "i": linha.id})
    registrar_evento(s, "colaborador", c.id, "DEVOLUCAO_PEDIDA",
                     {"numero": numero, "o_que": o_que, "obra_id": obra_id},
                     usuario.id if usuario else None)
    s.flush()
    return {"id": linha.id, "numero": numero}


def devolucoes_abertas(s: Session, *, atrasadas: bool = False) -> list[dict[str, Any]]:
    onde = ["d.situacao IN ('ABERTA', 'COBRADA')"]
    if atrasadas:
        onde.append("d.prazo < CURRENT_DATE")
    linhas = s.execute(text(f"""
        SELECT d.id, d.numero, d.o_que, d.prazo, d.situacao, d.cobrancas,
               d.documento_esperado, c.nome AS pessoa, c.telefone,
               o.codigo AS obra, o.id AS obra_id
          FROM dp_devolucoes d
          LEFT JOIN colaboradores c ON c.id = d.colaborador_id
          LEFT JOIN obras o ON o.id = d.obra_id
         WHERE {' AND '.join(onde)}
         ORDER BY (d.prazo IS NULL), d.prazo, d.id""")).mappings().all()
    hoje = date.today()
    return [{**{k: (str(v) if k == "prazo" and v is not None else v)
                for k, v in dict(l).items()},
             "atrasada": bool(l["prazo"] and l["prazo"] < hoje),
             "dias_atraso": ((hoje - l["prazo"]).days
                             if l["prazo"] and l["prazo"] < hoje else 0)}
            for l in linhas]


def cobrar_devolucao(s: Session, devolucao_id: int,
                     usuario: Optional[Any] = None, *,
                     pelo_agente: bool = False) -> dict[str, Any]:
    """Cobra a obra por WhatsApp. O ARQUIVO volta pelo portal, não pela conversa.

    Decisão dele sobre os canais (05/11/2026): *"a interação entre os
    requisitores de informação vai ser feita via WhatsApp, que é o pessoal
    administrativo de obra"*, mas *"essa devolução não pode ser via WhatsApp.
    Tem que ser via sistema."* Então a mensagem AVISA e manda o endereço do
    portal; ela nunca pede foto.
    """
    linha = s.execute(text("""
        SELECT d.id, d.numero, d.o_que, d.prazo, d.cobrancas, d.situacao,
               c.nome AS pessoa, c.telefone AS telefone_pessoa, o.codigo AS obra
          FROM dp_devolucoes d
          LEFT JOIN colaboradores c ON c.id = d.colaborador_id
          LEFT JOIN obras o ON o.id = d.obra_id
         WHERE d.id = :d"""), {"d": devolucao_id}).mappings().first()
    if linha is None:
        raise ErroNaoEncontrado("Pendência não encontrada.")
    if linha["situacao"] not in ("ABERTA", "COBRADA"):
        raise ErroValidacao(f"A pendência {linha['numero']} já está "
                            f"{linha['situacao'].lower()}.")
    telefones = _telefones_da_obra(s, devolucao_id)
    if not telefones:
        raise ErroValidacao(
            "Não achei telefone de ninguém da obra para avisar. Cadastre o "
            "telefone do administrativo de obra.")
    texto_ = (
        f"*{linha['numero']} — documento a devolver*\n\n"
        f"{linha['o_que']}\n\n"
        f"Pessoa: {linha['pessoa'] or '—'}\n"
        f"Obra: {linha['obra'] or '—'}\n"
        f"Prazo: {linha['prazo'].strftime('%d/%m/%Y') if linha['prazo'] else '—'}\n\n"
        "Envie o documento assinado pelo *portal* (aplicativo do ponto › "
        "Pedidos ao DP › A devolver). Não mande por aqui: no portal ele fica "
        "arquivado no cadastro da pessoa, com tipo e data.")
    enviados = 0
    for tel in telefones:
        try:
            from app.apps.notificador import notificar
            r = notificar(telefone=tel, mensagem=texto_,
                          finalidade="erp.dp_devolucao")
            enviados += 1 if any((v or {}).get("ok") for v in r.values()) else 0
        except Exception as e:                          # noqa: BLE001
            logger.warning("ERP/portal: não avisei %s — %s", tel, e)
    s.execute(text("""UPDATE dp_devolucoes
                         SET situacao = 'COBRADA', cobrancas = cobrancas + 1,
                             cobrado_em = now() WHERE id = :d"""),
              {"d": devolucao_id})
    s.flush()
    return {"avisados": enviados, "telefones": len(telefones)}


def _telefones_da_obra(s: Session, devolucao_id: int) -> list[str]:
    """Quem avisar na obra: o administrativo de obra dela, pela marcação do
    ponto. Sem ninguém marcado, a própria pessoa do documento."""
    linha = s.execute(text("""
        SELECT d.obra_id, c.telefone
          FROM dp_devolucoes d LEFT JOIN colaboradores c ON c.id = d.colaborador_id
         WHERE d.id = :d"""), {"d": devolucao_id}).mappings().first()
    if linha is None:
        return []
    alvos: list[str] = []
    try:
        from app.apps.ponto import db as ponto_db
        with ponto_db.conexao() as conn:
            for l in conn.execute(text("""
                SELECT col.telefone FROM colaboradores col
                  JOIN ponto.colaborador_config cfg
                    ON cfg.colaborador_id = col.id
                 WHERE cfg.administrativo_obra = TRUE
                   AND col.obra_id = :o AND col.situacao = 'ATIVO'
                   AND col.telefone IS NOT NULL"""),
                {"o": linha["obra_id"]}).mappings().all():
                alvos.append(l["telefone"])
    except Exception as e:                              # noqa: BLE001
        logger.warning("ERP/portal: não achei o administrativo da obra — %s", e)
    if not alvos and linha["telefone"]:
        alvos.append(linha["telefone"])
    return [t for t in dict.fromkeys(alvos) if t]


def pessoas_ao_alcance(s: Session, usuario: Optional[Usuario]) -> list[dict[str, Any]]:
    """Por quem esta pessoa pode abrir pedido.

    Para o administrativo de obra, a gente das obras que ele alcança. Para
    qualquer outro, só ele mesmo — e isso não é restrição por desconfiança: é
    que pedir pelo colega sem responder pela obra dele não existe no processo.
    """
    eu = quem_esta(s, usuario)
    if not pode_pedir_por_outros(s, eu):
        return [{"id": eu["colaborador_id"], "nome": eu["nome"]}]
    obras = obras_que_alcanca(s, eu)
    if obras is not None and not obras:
        return [{"id": eu["colaborador_id"], "nome": eu["nome"]}]
    linhas = s.execute(text(f"""
        SELECT id, nome FROM colaboradores
         WHERE (:todas OR {_da_obra_sql(s, "colaboradores")})
           AND upper(COALESCE(situacao, 'ATIVO')) IN ('ATIVO', 'AFASTADO')
         ORDER BY nome LIMIT 500"""),
        {"obras": obras or [], "todas": obras is None}).mappings().all()
    return [{"id": l["id"], "nome": l["nome"]} for l in linhas]


# ---------------------------------------------------------------------------
# PROCURAR A PESSOA — por nome OU por CPF (10/11/2026)
#
# Ele: *"não está pesquisável o nome da pessoa. Eu até comentei pesquisar
# nome, pesquisar CPF, trazer alguém. Não está pesquisável."*
#
# ⚑ A BUSCA É NO SERVIDOR, e não um filtro na lista que já desceu. A caixinha
# descia com até 500 pessoas, e pôr o CPF de todas no navegador para poder
# filtrar ali seria expor o cadastro inteiro a quem abrir o código da página.
# Aqui só aparece quem já se sabia procurar.
#
# ⚑ E A RESPOSTA TRAZ CARGO E VÍNCULO. Ele, no mesmo dia: *"o cargo. Se o cara
# já tem cargo, já era para estar pré-selecionado aqui, já era para estar
# aparecendo. Eu cliquei na pessoa, cadê o cargo? Quem é? Ela é o que agora?
# (…) Cadê a correlação com a base que já existe?"*
# ---------------------------------------------------------------------------
MINIMO_DA_BUSCA_DE_PESSOA = 3
TETO_DA_BUSCA_DE_PESSOA = 20


def _sem_acento(texto: Any) -> str:
    import unicodedata as _u
    cru = _u.normalize("NFD", str(texto or "").lower())
    return "".join(c for c in cru if _u.category(c) != "Mn")


def _cpf_inteiro(cpf: Any) -> str:
    d = "".join(c for c in str(cpf or "") if c.isdigit())
    return f"{d[:3]}.{d[3:6]}.{d[6:9]}-{d[9:]}" if len(d) == 11 else d


def _cpf_do_fim(cpf: Any) -> str:
    """"…901" — o bastante para conferir que é a pessoa certa, e só isso.

    Mostrar o CPF inteiro numa lista de resultado é espalhar documento de
    gente por tela de celular. Os três últimos dígitos resolvem a dúvida de
    quem já sabe quem está procurando.
    """
    so_digito = "".join(c for c in str(cpf or "") if c.isdigit())
    return ("…" + so_digito[-3:]) if len(so_digito) >= 3 else ""


def vinculo_do_tipo(chave: str) -> str:
    """O vínculo que este tipo de pedido aceita, ou "" para todos.

    ⚑ QUEM DECIDE É A REGRA, não a tela: a tela manda a chave do tipo e o
    servidor olha em `TIPOS`. Se a tela mandasse o vínculo direto, bastaria
    trocá-lo no navegador para a busca voltar a oferecer todo mundo.
    """
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    regra = svc_sp.TIPOS.get(str(chave or "").strip().upper()) or {}
    return str(regra.get("so_vinculo") or "")


# ⚑ QUEM ESTÁ AFASTADO CONTINUA SENDO GENTE DA EMPRESA (02/12/2026). A busca
# oferecia só a situação ATIVO, e o afastado (situação AFASTADO) sumia de todo
# pedido — inclusive do Retorno de Afastamento, que só existe para ele. O
# padrão passa a ser ativo OU afastado; o tipo que vale só para um dos dois
# declara `so_situacao` em `pessoal_solicitacoes.TIPOS`.
SITUACOES_DA_BUSCA = ("ATIVO", "AFASTADO")


def situacoes_do_tipo(chave: str) -> tuple[str, ...]:
    """As situações que a busca do pedido oferece — lidas da regra do tipo,
    no servidor, pelo mesmo motivo de `vinculo_do_tipo`."""
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    regra = svc_sp.TIPOS.get(str(chave or "").strip().upper()) or {}
    return tuple(regra.get("so_situacao") or SITUACOES_DA_BUSCA)


def procurar_pessoas(s: Session, usuario: Optional[Usuario],
                     termo: str, *, so_vinculo: str = "",
                     desligados: bool = False,
                     situacoes: tuple[str, ...] = SITUACOES_DA_BUSCA
                     ) -> list[dict[str, Any]]:
    """Quem bate com o que foi digitado, dentro do alcance de quem procura.

    `so_vinculo`: restringe ao vínculo pedido pelo TIPO de solicitação — ver
    `so_vinculo` em `pessoal_solicitacoes.TIPOS`. É o caso da admissão de
    prestador, que só pode ser feita para quem É prestador (17/11/2026).
    """
    procurado = str(termo or "").strip()
    so_digito = "".join(c for c in procurado if c.isdigit())
    if len(procurado) < MINIMO_DA_BUSCA_DE_PESSOA and len(so_digito) < 3:
        return []
    eu = quem_esta(s, usuario)
    if not pode_pedir_por_outros(s, eu):
        # Quem só pede por si não procura ninguém: devolve a si mesmo.
        return [x for x in pessoas_ao_alcance(s, usuario)
                if procurado.lower() in str(x["nome"]).lower()]
    alvo = (so_vinculo or "").strip().upper()
    obras = obras_que_alcanca(s, eu)
    # ⚑ OS DESLIGADOS, PARA A ADMISSÃO (19/11/2026). Ele: *"se não tiver
    # documento, eu queria poder pesquisar o nome da pessoa (…) ou pelo CPF,
    # ou pelo nome, e mostrar lá a pessoa, e você só selecionar."* Quem volta
    # pode ter trabalhado em qualquer obra, então a obra não recorta — e por
    # isso a busca devolve só nome, cargo e o fim do CPF; o que o cadastro tem
    # de dado pessoal vai como "tem / não tem" (`MARCA_TEM`).
    if desligados:
        obras = None
    elif obras is not None and not obras:
        return []
    # ⚑ AS COLUNAS QUE OS TIPOS CONSULTAM vêm JUNTO com a pessoa, e não numa
    # segunda chamada depois do clique: no celular, na obra, cada ida ao
    # servidor é um tempo em que a tela parece travada. A lista é da regra
    # (`COLUNAS_JA_NO_CADASTRO`), não escrita aqui — tipo novo que consulte
    # outra coluna passa a trazê-la sozinho.
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    extras = tuple(dict.fromkeys(svc_sp.COLUNAS_JA_NO_CADASTRO
                                 + svc_sp.CAMPOS_DA_PESSOA))
    colunas_extras = "".join(f", c.{c} AS ja_{c}" for c in extras)
    linhas = s.execute(text(f"""
        SELECT c.id, c.nome, c.cpf, c.vinculo{colunas_extras},
               COALESCE(NULLIF(btrim(g.nome), ''), NULLIF(btrim(f.nome), ''), '')
                 AS cargo,
               g.id AS cargo_id, c.obra_id
          FROM colaboradores c
          LEFT JOIN cargos  g ON g.id = c.cargo_id
          LEFT JOIN funcoes f ON f.id = c.funcao_id
         WHERE (:todas OR {_da_obra_sql(s) if not desligados else "c.obra_id = ANY(:obras)"})
           AND upper(COALESCE(c.situacao, 'ATIVO')) = ANY(:situacoes)
           AND (:vinculo = '' OR upper(COALESCE(c.vinculo, 'CTPS')) = :vinculo)
           AND (translate(lower(c.nome),
                          'áàâãäéèêëíìîïóòôõöúùûüç',
                          'aaaaaeeeeiiiiooooouuuuc') LIKE :nome
                OR (:digitos <> '' AND regexp_replace(c.cpf, '\\D', '', 'g')
                    LIKE :digitos || '%'))
         ORDER BY c.nome
         LIMIT :teto"""),
        {"obras": obras or [], "todas": obras is None,
         # ⚑ Sem acento dos dois lados, e sem depender da extensão
         # `unaccent` (que não está instalada): quem digita "jose" acha
         # "José", que é como se digita no celular, com pressa.
         "nome": "%" + _sem_acento(procurado) + "%", "digitos": so_digito,
         "vinculo": alvo,
         "situacoes": ["DESLIGADO"] if desligados else list(situacoes),
         "teto": TETO_DA_BUSCA_DE_PESSOA}).mappings().all()
    return [{"id": l["id"], "nome": l["nome"], "cargo": l["cargo"],
             "cargo_id": l["cargo_id"], "vinculo": l["vinculo"],
             "obra_id": l["obra_id"],
             # ⚑ NA READMISSÃO, O CPF INTEIRO (19/11/2026). Ele: *"o que
             # individualiza a pessoa é o CPF. Tem que aparecer o CPF também
             # para a gente saber se é a mesma pessoa."* Nome repete; CPF não.
             "cpf": (_cpf_inteiro(l["cpf"]) if desligados
                     else _cpf_do_fim(l["cpf"])),
             # Só o que ESTÁ preenchido: campo vazio aqui viraria "já no
             # cadastro" na tela, e a pessoa não preencheria o que falta.
             "cadastro": {c: (svc_sp.MARCA_TEM if c in svc_sp.SO_A_MARCA
                              else str(l[f"ja_{c}"]).strip())
                          for c in extras
                          if l[f"ja_{c}"] is not None
                          and str(l[f"ja_{c}"]).strip()},
             "desligado": desligados}
            for l in linhas]


def valores_do_cadastro(s: Session, usuario: Optional[Usuario], tipo: str, *,
                        colaborador_id: Optional[int] = None,
                        cpf: str = "") -> dict[str, str]:
    """⚑ O QUE O CADASTRO JÁ TEM, COM O VALOR, para a tela MOSTRAR e deixar
    corrigir (08/12/2026). Ele: *"era para aparecer e eu poder mudar (…) isso
    vale para os outros dados também. Ele vai puxar o que está no cadastro, mas
    a gente precisa exibir em tela e permitir a edição, porque de repente (…)
    atualizou e precisa atualizar."*

    Isto muda a decisão de 19/11 (o dado pessoal descia só como "tem"), e de
    um jeito estreito: os valores descem para UMA pessoa — a ESCOLHIDA — e não
    na busca, que continua devolvendo só a marca. Quem pede tem de alcançar a
    pessoa (a régua do envio, `_pode_pela_pessoa`); na readmissão (CADASTRO),
    só de quem está desligado, como a busca de desligados."""
    from app.apps.erp.core import pessoal_solicitacoes as svc_sp
    from app.apps.erp.core.cadastros import pessoas as svc_pessoas
    tipo = str(tipo or "").strip().upper()
    if tipo not in svc_sp.TIPOS:
        raise ErroNaoEncontrado("Pessoa não encontrada.")
    eu = quem_esta(s, usuario)
    if tipo == "CADASTRO":
        if cpf:
            achado = svc_pessoas.conferir_cpf(s, cpf)
            colaborador_id = achado.get("colaborador_id") \
                if achado.get("situacao") == "desligado" else None
        else:
            outro = s.get(Colaborador, int(colaborador_id or 0))
            if outro is None or (outro.situacao or "").upper() != "DESLIGADO":
                colaborador_id = None
        if not colaborador_id or not pode_pedir_por_outros(s, eu):
            raise ErroNaoEncontrado("Pessoa não encontrada.")
    else:
        if not colaborador_id:
            raise ErroNaoEncontrado("Pessoa não encontrada.")
        _pode_pela_pessoa(s, eu, int(colaborador_id))
    return svc_sp.o_que_o_cadastro_ja_tem(s, tipo, int(colaborador_id))


def obras_para_escolher(s: Session, usuario: Optional[Usuario]) -> list[dict[str, Any]]:
    """As obras que aparecem na caixinha do pedido — só as que ela alcança."""
    eu = quem_esta(s, usuario)
    obras = obras_que_alcanca(s, eu)
    if obras is not None and not obras:
        return []
    linhas = s.execute(text("""
        SELECT id, codigo, nome FROM obras
         WHERE (:todas OR id = ANY(:obras)) AND status <> 'ENCERRADA'
         ORDER BY codigo"""),
        {"obras": obras or [], "todas": obras is None}).mappings().all()
    # ⚑ O RÓTULO VAI PRONTO. Montar "código — nome" na tela é o defeito que o
    # dono já reclamou duas vezes ("está aparecendo duplicado o nome da obra"):
    # muita obra tem código dentro do nome, e os dois lado a lado parecem erro
    # de digitação. A regra mora em `core/comum/rotulos.py`, num lugar só.
    from app.apps.erp.core.comum.rotulos import rotulo_da_obra
    return [{"id": l["id"], "codigo": l["codigo"], "nome": l["nome"],
             "rotulo": rotulo_da_obra(l["codigo"], l["nome"])} for l in linhas]


def obra_sugerida(s: Session, usuario: Optional[Usuario]) -> Optional[int]:
    """A obra que já vem escolhida no pedido — SUGESTÃO, nunca trava.

    Ele, em 17/11/2026: *"quando eu falei em geolocalização, na verdade eu quis
    dizer mais onde é que a pessoa (…) de qual obra ela está cuidando."* Quem
    sabe responder isso é o PONTO: é o único lugar onde a presença fica
    registrada todo dia. O cadastro envelhece — a pessoa muda de obra e ninguém
    vai atualizar a ficha —, e a batida não.

    A ordem é: a obra onde ela mais bateu ponto nos últimos 60 dias; na falta
    de batida, a obra do cadastro dela; na falta das duas, nenhuma, e a pessoa
    escolhe na lista.

    ⚑ É SUGESTÃO, E A CAIXINHA CONTINUA ABERTA. Travar a obra pelo ponto
    quebraria quem abre pedido para outra obra — e o administrativo faz isso
    (cobre férias de colega em outro canteiro). Sugerir poupa um toque; travar
    cria um impedimento que ninguém consegue contornar pela tela.

    Nunca levanta: ponto fora do ar, sem migração ou sem colaborador ligado ao
    operador devolve `None` e o pedido abre como antes.
    """
    if usuario is None:
        return None
    try:
        linha = s.execute(text(
            "SELECT id, obra_id FROM colaboradores WHERE usuario_id = :u "
            " LIMIT 1"), {"u": int(usuario.id)}).mappings().first()
        if linha is None:
            return None
        from app.apps.ponto import db as ponto_db
        from app.apps.ponto.core import cadastros as ponto_cadastros
        with ponto_db.conexao() as conn:
            obra = ponto_cadastros.obra_pelo_ponto(conn, int(linha["id"]))
        if obra:
            return int(obra["id"])
        return int(linha["obra_id"]) if linha["obra_id"] else None
    except Exception:  # noqa: BLE001
        logger.exception("Portal: falha ao sugerir a obra pelo ponto")
        return None


# ---------------------------------------------------------------------------
# UM CADASTRO SÓ: as marcações do PONTO dentro da ficha do ERP
#
# O dono, em 06/11/2026: *"tem cadastro da pessoa, tem cadastro no ponto. Tem a
# tela de visualizar pessoas num lado, no outro. Não deveria ser assim, né? A
# gente tem que falar a mesma linguagem nos dois lados, afinal é a mesma
# empresa, é o mesmo ERP."*
#
# Então a ficha do ERP passa a LER e ESCREVER as marcações do ponto — chamando
# as funções do próprio ponto, nunca a tabela dele por fora. Se a regra do
# ponto mudar, muda num lugar só; e se o módulo do ponto não estiver no ar, a
# ficha diz isso em vez de mostrar marcação errada.
# ---------------------------------------------------------------------------
def marcacoes_do_ponto(s: Session, colaborador_id: int) -> dict[str, Any]:
    """O que o PONTO sabe desta pessoa, para a ficha mostrar junto.

    Nunca levanta: ponto fora do ar devolve `disponivel: False` e a ficha mostra
    o aviso. Travar a ficha da pessoa porque o ponto não respondeu seria trocar
    um problema pequeno por um grande.
    """
    try:
        from app.apps.ponto import db as ponto_db
        from app.apps.ponto.core import acesso, cadastros, papeis
    except Exception as e:                              # noqa: BLE001
        return {"disponivel": False, "motivo": f"o módulo do ponto não carregou: {e}"}
    try:
        with ponto_db.conexao() as conn:
            if not papeis.disponivel(conn):
                return {"disponivel": False,
                        "motivo": "as atualizações do ponto ainda não foram aplicadas"}
            pessoa = cadastros.colaborador_por_id(conn, colaborador_id)
            if not pessoa:
                return {"disponivel": False,
                        "motivo": "esta pessoa ainda não aparece no ponto"}
            saida = {
                "disponivel": True,
                "bate_ponto": bool(pessoa.get("ativo_no_ponto")),
                "entra_no_app": bool(papeis.entra_no_app(conn, pessoa)),
                "administrativo_obra": bool(papeis.e_administrativo(conn, pessoa)),
                "pede_no_celular": bool(papeis.pede_pelo_proprio_celular(conn, pessoa)),
                "responsavel_pelo_ponto": bool(
                    papeis.responsavel_por_ponto_da_obra(conn, pessoa)),
            }
            try:
                d = acesso.diagnostico(conn, colaborador_id)
                saida["acesso"] = {
                    "telefone": d.get("telefone", ""),
                    "origem_do_telefone": d.get("origem", ""),
                    "tem_pin": bool(d.get("tem_pin")),
                    "impede": list(d.get("impede") or []),
                }
            except Exception:                           # noqa: BLE001
                saida["acesso"] = None
            return saida
    except Exception as e:                              # noqa: BLE001
        logger.warning("ERP/ficha: não li as marcações do ponto — %s", e)
        return {"disponivel": False, "motivo": f"o ponto não respondeu: {e}"}


def definir_marcacoes_do_ponto(s: Session, colaborador_id: int,
                               dados: dict[str, Any]) -> dict[str, Any]:
    """Grava as marcações do ponto a partir da ficha do ERP.

    Chama `papeis.definir` do próprio ponto — a regra, a validação e a tabela
    são dele. O ERP só passa o que a pessoa marcou na tela.
    """
    from app.apps.erp.core.comum.auditoria import registrar_evento

    try:
        from app.apps.ponto import db as ponto_db
        from app.apps.ponto.core import papeis
    except Exception as e:                              # noqa: BLE001
        raise ErroValidacao(f"O módulo do ponto não está no ar: {e}") from e

    def tri(chave: str):
        """None quando a tela não mandou o campo — é o que faz `definir` manter
        o valor que já estava, em vez de zerar o que ninguém mexeu."""
        if chave not in dados:
            return None
        return bool(dados[chave])

    with ponto_db.conexao() as conn:
        try:
            papeis.definir(conn, colaborador_id,
                           pede_no_celular=tri("pede_no_celular"),
                           administrativo_obra=tri("administrativo_obra"))
        except Exception as e:                          # noqa: BLE001
            raise ErroValidacao(str(e)) from e
    registrar_evento(s, "colaborador", colaborador_id, "MARCACOES_DO_PONTO",
                     {k: dados.get(k) for k in
                      ("pede_no_celular", "administrativo_obra")}, None)
    s.flush()
    return marcacoes_do_ponto(s, colaborador_id)
