# ============================================================================
# ERP — core/auth/permissoes.py
# Quem pode o quê, e principalmente QUEM VÊ O QUÊ.
#
# ADMIN                 tudo, inclusive configurações e plano de contas
# FINANCEIRO            opera o sistema inteiro (lança, aprova, paga, concilia),
#                       mas não mexe em configuração
# GESTOR_OBRA           lança e acompanha TODAS as obras; não paga nem configura
# SUPERVISOR_OBRA       lança e acompanha as obras designadas a ele
# ADMINISTRATIVO_OBRA   lança e acompanha o que ELE MESMO lançou — ou tudo das
#                       obras designadas, se assim estiver configurado no
#                       cadastro dele (campo escopo_visao, por PESSOA)
# DEPARTAMENTO_PESSOAL  revisa a despesa com colaborador; enxerga TUDO que é
#                       do mundo dele (despesa com colaborador, RPA, folha,
#                       reembolso), em TODAS as obras e lançado por qualquer
#                       pessoa — e nada além disso. Não aprova, não paga e não
#                       vê dado bancário.
# APROVADOR / LANCADOR / CONSULTA   perfis herdados, mantidos
#
# O escopo não é enfeite de tela: ele entra na consulta, então o que está fora
# do alcance do usuário nem chega ao navegador.
# ============================================================================
from __future__ import annotations

from typing import Any, Optional

from sqlalchemy import false as sql_false, or_, select
from sqlalchemy.orm import Session
from sqlalchemy.sql import Select

from app.apps.erp.core.comum.auditoria import ErroNaoEncontrado, ErroPermissao
from app.apps.erp.db.models.cadastros import (
    EscopoVisao, PerfilUsuario, TipoTitulo, Usuario, UsuarioObra,
)
from app.apps.erp.db.models.financeiro import Rateio, Titulo

P = PerfilUsuario

# ação → perfis autorizados
PERMISSOES: dict[str, set[PerfilUsuario]] = {
    # Leitura geral das telas do ERP. Não é "qualquer um": é a declaração
    # consciente de que a rota é aberta a todo operador, e o que ela devolve
    # é limitado por ESCOPO DE OBJETO, não por alçada. Toda rota tem de
    # declarar alguma ação — esta existe para que "aberto a todos" seja uma
    # escolha escrita, e não o silêncio de quem esqueceu.
    "ver_erp":         {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL,
                        P.APROVADOR, P.LANCADOR, P.CONSULTA, P.PARCEIRO},
    # ---------------------------------------------------------------------
    # AS TELAS QUE ANTES SÓ PEDIAM `ver_erp` (13/09/2026)
    #
    # Decisão do dono, com todas as letras: *"se a pessoa está liberada apenas
    # pra visualizar lançamento financeiro, ela não tem que ver nada do
    # suprimento. Não vai ver cadastro de suprimento, de insumo, pedidos de
    # compra — ela não vai ver nada disso se eu não disponibilizar pra aquele
    # perfil"*.
    #
    # Para uma área SUMIR do menu de quem não a tem, cada tela precisa de uma
    # ação própria: `ver_erp` é a porta de entrada, e esconder por ela
    # esconderia o ERP inteiro. Estas cinco nascem valendo para TODOS os
    # cargos — ou seja, ninguém perde nada no dia da virada; o que muda é que
    # agora dá para tirar, perfil a perfil, na tela.
    # ---------------------------------------------------------------------
    "ver_titulos":     {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL,
                        P.APROVADOR, P.LANCADOR, P.CONSULTA, P.PARCEIRO},
    "ver_fundo_fixo":  {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL,
                        P.APROVADOR, P.LANCADOR, P.CONSULTA, P.PARCEIRO},
    "ver_empreitas":   {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL,
                        P.APROVADOR, P.LANCADOR, P.CONSULTA, P.PARCEIRO},
    "ver_obras":       {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL,
                        P.APROVADOR, P.LANCADOR, P.CONSULTA, P.PARCEIRO},
    "ver_locacoes":    {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL,
                        P.APROVADOR, P.LANCADOR, P.CONSULTA, P.PARCEIRO},
    "lancar":          {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.LANCADOR,
                        P.DEPARTAMENTO_PESSOAL},
    "avalizar":        {P.ADMIN, P.DIRETOR_FINANCEIRO, P.GESTOR_OBRA, P.SUPERVISOR_OBRA},
    "aprovar":         {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.APROVADOR},
    # CANCELAR TÍTULO é ação PRÓPRIA, e não um pedaço de "aprovar", desde
    # 12/09/2026. Decisão do dono: *"liberado o lançamento que não está baixado
    # ou conciliado"* — quem lançou desfaz o próprio engano, sem pedir ao
    # financeiro. Quem tem "lancar" ganha esta por implicação (ACOES_IMPLICADAS
    # logo abaixo); o que ele NÃO ganha é cancelar o lançamento dos outros, e
    # isso quem decide é o serviço, olhando de quem é o título.
    "cancelar_titulo": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.APROVADOR},
    # ENCAMINHAR informação do sistema por WhatsApp/Telegram (12/09/2026).
    # Pedido do dono: *"o pessoal pede informação, você quer encaminhar pra um
    # operador, pra um número que a gente adicionar lá"*.
    #
    # Quem entra: quem já opera o sistema. Quem NÃO entra, e é escolha:
    #   · CONSULTA — existe para olhar, não para redistribuir;
    #   · PARCEIRO — é de fora da empresa; ele vê a obra dele na tela, e
    #     empurrar dado da BWS para fora pelo WhatsApp da empresa é outra
    #     coisa.
    # O que cada um pode encaminhar continua limitado ao que ele VÊ: o envio
    # passa pelo mesmo recorte por obra da tela.
    "encaminhar":      {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                        P.GESTOR_OBRA, P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA,
                        P.DEPARTAMENTO_PESSOAL, P.APROVADOR, P.LANCADOR},
    "pagar":           {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    # HOMOLOGAR A CONTA DO CREDOR (22/09/2026). É a trava contra o golpe da
    # troca de conta: quem lança pode CADASTRAR a conta do credor, mas ela
    # nasce pendente e não paga nada até alguém do financeiro conferir o
    # titular por canal independente. Por isso a ação é própria, e não vem
    # junto de "lancar" — se viesse, quem lança liberaria o destino do
    # próprio dinheiro.
    "homologar_conta_credor": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    "conciliar":       {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    "receber":         {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    "reclassificar":   {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    "desfazer":        {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    "importar":        {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    "ver_dados_pagamento": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                            P.GESTOR_OBRA, P.SUPERVISOR_OBRA, P.APROVADOR},
    "configurar":      {P.ADMIN},
    "gerir_usuarios":  {P.ADMIN},
    # ⚑ LIBERAR O ACESSO AO PORTAL É AÇÃO PRÓPRIA desde 18/11/2026, por decisão
    # dele: *"libera o DP também."*
    #
    # POR QUE NÃO DEI `gerir_usuarios` AO DP, que seria uma linha mais curta:
    # essa ação abre a tela de operadores INTEIRA — criar operador com qualquer
    # perfil, inclusive ADMIN, marcar exceção de alçada de qualquer um, mexer
    # no acesso do financeiro. Ele pediu para o DP resolver UMA fila, não para
    # o DP virar administrador do sistema.
    #
    # O que esta ação libera, e só isso: ver a fila de quem pediu acesso pelo
    # ponto, liberar (o acesso nasce SEMPRE administrativo de obra, preso à
    # obra em que a pessoa bate ponto) e recusar com motivo.
    #
    # ⚠️ A rota IGNORA o perfil que vier do navegador quando quem decide não
    # tem `gerir_usuarios` — senão o DP poderia pedir "perfil ADMIN" na mão e
    # criar um administrador por uma fila de obra. Há teste disso.
    # ⚑ 25/11/2026: LIBERAR É SÓ DO ADMINISTRADOR. Ele: *"o portal não é só
    # para o DP (…) quem é para fazer a liberação tem que ter acesso à parte
    # de operadores (…) dizer o tipo de pessoa, o tipo de obra (…) isso não é
    # o DP quem vai fazer."* E o DP continua VENDO a fila — *"é bom que ele
    # visualize (…) ele só não vai ter o botão (…) pode avisar um
    # administrador"* —, por `ver_pedidos_de_acesso`, abaixo.
    "liberar_acesso_portal": {P.ADMIN},
    "ver_pedidos_de_acesso": {P.ADMIN, P.DEPARTAMENTO_PESSOAL},
    # Uso do sistema por pessoa. DELIBERADAMENTE estreita: ver o que os OUTROS
    # fizeram é informação de gestão de gente, não de operação. Ver a PRÓPRIA
    # semana não passa por aqui — é `ver_erp`, e a rota nem aceita o número de
    # outra pessoa, então não há como uma virar a outra.
    "ver_uso_da_equipe": {P.ADMIN, P.DIRETOR_FINANCEIRO},
    "ver_relatorios":  {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.PARCEIRO},
    # Pessoal: o DP revisa a despesa com colaborador depois do supervisor,
    # porque só ele conhece o cadastro e sabe se a verba é devida
    # ⚑ 26/11/2026 — ABRIR A PESSOA no modal-ponte (o "ambiente da pessoa").
    # Quem vê o pessoal OU o ponto abre; o que aparece dentro (cada aba) segue
    # a permissão de cada tela. Ver `ACOES_IMPLICADAS`.
    "abrir_pessoa":    {P.ADMIN},
    "ver_pessoal":     {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL, P.PARCEIRO},
    "lancar_dc":       {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL},
    "editar_colaboradores": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.DEPARTAMENTO_PESSOAL},
    # ⚑ VER A REMUNERAÇÃO É AÇÃO PRÓPRIA desde 17/11/2026, e ela existe por um
    # pedido dele, ao decidir liberar o ERP para o administrativo de obra:
    #
    #   *"Eles não são DP, eles são administrativos de obra. Então eles vão
    #    visualizar PARCIAL as informações. (…) não é para ter acesso à
    #    documentação dos colaboradores, é para ter um acesso mais restrito."*
    #   *"Visão restrita é os dados básicos mesmo. (…) saber se tem algum dado
    #    tipo demissional, aviso prévio, data de saída, se já botou o telefone,
    #    em que etapa está."*
    #
    # ⚠️ ANTES DISTO, QUEM ABRIA A TELA DE PESSOAL VIA TUDO: salário, valor de
    # diária, auxílios, PIS, chave Pix. `ver_pessoal` era uma porta só, e o
    # administrativo de obra a tinha. Era o achado que travava a liberação.
    #
    # A separação é entre DUAS perguntas diferentes:
    #   `ver_pessoal`     — posso abrir a tela e ver QUEM trabalha aqui?
    #   `ver_remuneracao` — posso ver QUANTO essa pessoa recebe e como?
    #
    # A lista é a de `ver_pessoal` MENOS o administrativo de obra. Nenhum
    # outro perfil perde nada: mexer no alcance de quem já trabalha com isso
    # não foi pedido, e tirar acesso sem pedir quebra o trabalho de alguém.
    "ver_remuneracao": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.DEPARTAMENTO_PESSOAL, P.PARCEIRO},
    # ⚑ "ESTE CPF JÁ TEM CADASTRO?" — AÇÃO PRÓPRIA (15/11/2026).
    #
    # A conferência é usada por DOIS caminhos com pesos diferentes: o DP
    # cadastrando pela tela de Colaboradores, e a OBRA abrindo um pedido de
    # cadastro — que agora se converte em readmissão quando o CPF já existe.
    #
    # Ela estava declarada como `editar_colaboradores`, que a obra não tem: o
    # aviso simplesmente não aparecia para quem mais precisava dele. Declarar
    # uma ação e conferir outra por dentro faria a declaração mentir, então a
    # ação é PRÓPRIA e as duas a implicam (ACOES_IMPLICADAS).
    #
    # O que ela devolve é de propósito o mínimo: existe, o nome, se está ativa
    # ou desligada. Não devolve salário, endereço nem documento — quem só abre
    # pedido não precisa disso, e varrer CPFs não mapearia o cadastro.
    "conferir_cpf_colaborador": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                                 P.GESTOR_OBRA, P.SUPERVISOR_OBRA,
                                 P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL},
    # A FILA DE SOLICITAÇÕES DO DP (05/11/2026). Duas ações, e a divisão vem do
    # pipe que ela substitui: lá o formulário perguntava "requisição solicitada
    # por um terceiro?" porque o encarregado abre pedido para a equipe dele.
    # Abrir é de quem está na obra; ATENDER é do DP — decisão do dono: "todos os
    # pedidos vão para o DP, e quem tiver perfil do DP que vai aprovar".
    "solicitar_dp":    {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.DEPARTAMENTO_PESSOAL},
    "atender_dp":      {P.ADMIN, P.DIRETOR_FINANCEIRO, P.DEPARTAMENTO_PESSOAL},
    # PEDIR À CONTABILIDADE é ato formal para FORA da empresa: manda e-mail em
    # nome da BWS pedindo admissão, rescisão e alteração de contrato. Fica com
    # os mesmos três de `atender_dp` — e de propósito NÃO alcança quem está na
    # obra, que acompanha o pedido mas não fala com a contabilidade.
    "pedir_contabilidade": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.DEPARTAMENTO_PESSOAL},
    # Suprimentos. Não existe cargo de "comprador" no ERP, e não vai existir:
    # pela decisão de 04/09/2026, quem compra e quem autoriza pedido ganham a
    # ação MARCADA no cadastro, uma pessoa de cada vez. O padrão abaixo é
    # deliberadamente estreito — pedir material é de todo mundo da obra,
    # comprar e autorizar não são de ninguém por herança de cargo.
    "ver_suprimentos":     {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                            P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA, P.CONSULTA, P.PARCEIRO},
    "solicitar_suprimento": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.GESTOR_OBRA,
                             P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA},
    "comprar":             {P.ADMIN, P.DIRETOR_FINANCEIRO},
    "autorizar_pedido":    {P.ADMIN, P.DIRETOR_FINANCEIRO},
    # ⚑ LIBERAR A SOLICITAÇÃO PARA COMPRA (22/11/2026). O ok da engenharia:
    # o pedido do administrativo de obra não chega ao comprador como
    # comprável sem ele. O administrativo fica de fora DE PROPÓSITO.
    "liberar_solicitacao": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.GESTOR_OBRA,
                            P.SUPERVISOR_OBRA},
    # ⚑ AUTORIZAR MATERIAL COMPRADO SEM PEDIDO (21/11/2026). Ação própria: é a
    # ciência de que uma compra não passou pelo suprimento, e libera o
    # lançamento para o financeiro. Quem autoriza pedido ganha de graça.
    # ⚑ 22/11/2026 — entraram gestor e supervisor de obra. O dono: "quem é
    # responsável pelo setor, a engenharia, tem que estar ciente de que foi
    # feita uma compra (...) tem que ser dado ciência por alguém."
    "autorizar_compra_fora_do_fluxo": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.GESTOR_OBRA,
                                       P.SUPERVISOR_OBRA},
    # ⚑ RECEBER MATERIAL (20/11/2026). Quem confere o que desceu do caminhão é
    # a OBRA — e até aqui o recebimento morava dentro da tela de Pedidos, que
    # só comprador e diretor abrem. A regra existia; a obra não tinha porta.
    # Ação própria, e não `ver_suprimentos`: registrar recebimento muda o saldo
    # do pedido e é o que diz ao financeiro que há conta a caminho.
    "receber_material":    {P.ADMIN, P.DIRETOR_FINANCEIRO, P.GESTOR_OBRA,
                            P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA},
    "administrar_insumos": {P.ADMIN, P.DIRETOR_FINANCEIRO},
    "administrar_fornecedores": {P.ADMIN, P.DIRETOR_FINANCEIRO},
    # A fila de pedidos serve a DOIS papéis: quem compra acompanha o que fechou,
    # quem autoriza libera. Ver a seção de ações implicadas abaixo.
    "ver_pedidos_compra":  {P.ADMIN, P.DIRETOR_FINANCEIRO},
    # Notas fiscais emitidas contra os CNPJs da empresa. VER é largo de
    # propósito — nota emitida contra a empresa sem ninguém saber é problema
    # fiscal, e mais olhos ajudam. CRUZAR é decisão que muda a contabilidade:
    # fica com o financeiro por cargo, e chega a quem compra pela implicação
    # abaixo, porque é o comprador que sabe de que pedido a nota é.
    "ver_notas":       {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.CONSULTA},
    "cruzar_notas":    {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    # Arquivo da empresa. VER é largo — certidão e contrato social são o tipo de
    # documento que todo mundo precisa e ninguém acha. O que separa quem vê o
    # quê NÃO é esta ação, é o SIGILO do tipo (aberto, restrito, pessoal) e o
    # escopo por obra: folha de pagamento e documento de sócio não aparecem
    # para quem não é do financeiro ou do DP, mesmo com esta ação marcada.
    # ⚑ O ADMINISTRATIVO DE OBRA SAIU DAQUI em 17/11/2026, e ele foi direto ao
    # ponto quando perguntei: *"Tirar o arquivo desse perfil, sim. Visualizar
    # os arquivos da documentação da pessoa, não."*
    #
    # ⚠️ ELE PERDE O ARQUIVO INTEIRO, não só os documentos de pessoa — foi dito
    # e confirmado antes de mexer. O Arquivo é um lugar só, com documento de
    # obra, de empresa, de contrato e de colaborador juntos; não havia como
    # tirar uma gaveta e deixar as outras sem inventar um recorte novo que
    # ninguém pediu.
    "ver_arquivo":     {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA,
                        P.DEPARTAMENTO_PESSOAL, P.APROVADOR, P.CONSULTA, P.PARCEIRO},
    "arquivar":        {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                        P.DEPARTAMENTO_PESSOAL, P.GESTOR_OBRA},
    # Quadro financeiro do contrato: medições, faturamento e recebimento.
    #
    # A lista é DELIBERADAMENTE só de perfis que já enxergam a base inteira
    # (VE_TUDO). O quadro mostra o contrato de ponta a ponta — todas as
    # medições, de todas as obras do contrato — e não há como recortá-lo por
    # obra designada sem mentir no total. Quem é preso a obra ou a autoria
    # fica de fora até existir um recorte que faça sentido; abrir depois é
    # uma linha, fechar depois é conversa constrangedora.
    "ver_contratos":   {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.CONSULTA},
    # Notas que a BWS EMITE contra o cliente. VER é largo dentro do escritório
    # — é dessa tela que sai o relatório da contabilidade. EMITIR (registrar a
    # nota, cancelar) é estreito: número de nota fiscal não se apaga, se
    # explica, e cada linha aqui é documento perante o fisco.
    "ver_notas_emitidas": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                           P.GESTOR_OBRA, P.CONSULTA},
    "emitir_nota":     {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO},
    # A agenda é LARGA de propósito: quase todo perfil tem alguma obrigação com
    # data (o administrativo da obra responde a conferência de equipamento, o
    # DP tem documento vencendo, o financeiro tem o reajuste). Uma agenda que
    # só o administrador enxerga não avisa ninguém — e o que cada um VÊ dentro
    # dela continua limitado pelo escopo de obra, não por esta ação.
    "ver_agenda":      {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA,
                        P.DEPARTAMENTO_PESSOAL, P.APROVADOR, P.CONSULTA, P.PARCEIRO},
    # Marcar como resolvido é afirmação com nome e data. Fica fora de CONSULTA
    # — quem só olha não resolve.
    "tratar_agenda":   {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO, P.GESTOR_OBRA,
                        P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA,
                        P.DEPARTAMENTO_PESSOAL},
    # ACOMPANHAMENTO — aditivo, apostilamento, licença, protocolo (18/09/2026).
    #
    # VER é largo pelo mesmo motivo da agenda: o módulo existe para alguém
    # BATER O OLHO e ver o que está pendente, inclusive quem assumiu o assunto
    # de quem saiu de férias. Uma tela que só o administrador enxerga não
    # cumpre essa função. O que cada um vê continua limitado pelo escopo de
    # obra, não por esta ação.
    #
    # TOCAR (abrir processo, lançar andamento, assumir) fica fora de CONSULTA e
    # de PARCEIRO: andamento é afirmação com nome e data sobre conversa com
    # órgão público, e o parceiro é de fora da empresa.
    "ver_acompanhamento": {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                           P.GESTOR_OBRA, P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA,
                           P.DEPARTAMENTO_PESSOAL, P.APROVADOR, P.CONSULTA,
                           P.PARCEIRO},
    # O DIÁRIO DE OBRA (migração 092). Lido por muita gente, escrito por pouca.
    #
    # ⚑ O PARCEIRO LÊ, e é por ele que a FISCALIZAÇÃO do contratante alcança o
    # diário — ela é gente de fora presa a uma obra, que é exatamente o que
    # esse perfil descreve. É o único lugar do ERP onde o parceiro precisa
    # ESCREVER alguma coisa, e ainda assim ele não ganha `lancar_diario`: a
    # observação da fiscalização é um CAMPO, não uma tela, e quem decide quem
    # escreve nele é `core/obras/diario.py`.
    "ver_diario":        {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                          P.GESTOR_OBRA, P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA,
                          P.DEPARTAMENTO_PESSOAL, P.APROVADOR, P.CONSULTA,
                          P.PARCEIRO},
    # ESCREVER O DIÁRIO É DO ADMINISTRATIVO DA OBRA. Decisão do dono em
    # 08/11/2026: *"quem lança realmente é o administrativo da obra, não é
    # encarregado, não."* O parceiro fica de fora de propósito.
    "lancar_diario":     {P.ADMIN, P.GESTOR_OBRA, P.SUPERVISOR_OBRA,
                          P.ADMINISTRATIVO_OBRA},
    # ⚠️ A OBSERVAÇÃO DA FISCALIZAÇÃO É SÓ DO ADMINISTRADOR — e do LINK, que
    # não passa por aqui porque não tem login. Conserto de 08/12/2026, e o
    # defeito era grave: a caixa de "escrever como fiscalização" aparecia para
    # QUALQUER UM que abrisse o diário (a rota exigia `ver_diario`), e foi
    # assim que alguém de dentro da obra escreveu no campo que existe
    # justamente para registrar a voz de fora.
    #
    # Ele: *"alguém que não era da fiscalização fez um registro em observações
    # da fiscalização. Esse registro ele só pode estar aberto para o
    # administrador e para mais ninguém, apenas para quando a gente
    # disponibilizar o link para a fiscalização."*
    #
    # ⚑ O PARCEIRO SAIU DAQUI de propósito: desde 01/12/2026 a fiscalização
    # entra pelo LINK nominal com prazo, que não exige conta no ERP. Era o
    # perfil PARCEIRO que dava a ela o acesso antes do link existir.
    #
    # A mesma ação governa APAGAR, porque quem pode escrever no lugar da
    # fiscalização pode desfazer o que escreveu ali — e os dois ficam na
    # trilha de auditoria, com o texto que havia antes.
    "observar_fiscalizacao": {P.ADMIN},
    "tocar_processo":     {P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO,
                           P.GESTOR_OBRA, P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA,
                           P.DEPARTAMENTO_PESSOAL},
    # ---------------------------------------------------------------------
    # PONTO ELETRÔNICO (03/10/2026) — a gestão do módulo `ponto` dentro do ERP.
    #
    # Pedido do dono: "gestão de competências — permissões de aprovações". Quem
    # aprova o quê é decidido aqui por cargo e, como todo o resto, ajustado
    # pessoa a pessoa e perfil a perfil (seções "Ponto" em secoes.py):
    #
    #   ver_ponto            ver quem bateu, o espelho, as pendências e os
    #                        alertas — sempre recortado pelas obras da pessoa
    #   tratar_ponto         decidir batida em análise, ajuste de batida e a
    #                        1ª etapa de compensação e folga; mexer na escala e
    #                        nas obras do colaborador; tratar alerta
    #   aprovar_afastamento  o DP: atestado, licença, férias, afastamento e a
    #                        2ª etapa de compensação/folga; banco de horas; e
    #                        ABRIR O ATESTADO (dado de saúde — "só o DP vê")
    #   fechar_competencia   fechar e reabrir o mês do ponto
    #   configurar_ponto     escalas, feriados, aparelhos, telefones do resumo
    #                        e as atualizações do banco do ponto
    # ---------------------------------------------------------------------
    "ver_ponto":          {P.ADMIN, P.DIRETOR_FINANCEIRO, P.GESTOR_OBRA,
                           P.SUPERVISOR_OBRA, P.ADMINISTRATIVO_OBRA,
                           P.DEPARTAMENTO_PESSOAL},
    "tratar_ponto":       {P.ADMIN, P.GESTOR_OBRA, P.SUPERVISOR_OBRA,
                           P.DEPARTAMENTO_PESSOAL},
    "aprovar_afastamento": {P.ADMIN, P.DEPARTAMENTO_PESSOAL},
    "fechar_competencia": {P.ADMIN, P.DEPARTAMENTO_PESSOAL},
    "configurar_ponto":   {P.ADMIN, P.DEPARTAMENTO_PESSOAL},
    # ---------------------------------------------------------------------
    # MENSAGERIA (05/10/2026) — a tela "Mensagens": por onde cada tipo de
    # aviso sai (Telegram, WhatsApp, os dois, desligado), o teto do WhatsApp e
    # o registro do que foi enviado. Pedido do dono: "eu preciso ter gestão
    # sobre quais mensagens vão para o WhatsApp e quais não vão".
    #   ver_mensagens         ver o registro de envios e as políticas
    #   configurar_mensagens  mudar política, ligar o WhatsApp, mexer no teto
    # ---------------------------------------------------------------------
    "ver_mensagens":        {P.ADMIN, P.DIRETOR_FINANCEIRO, P.DEPARTAMENTO_PESSOAL},
    "configurar_mensagens": {P.ADMIN},
}

# Ações que uma pessoa ganha de graça por já ter outra.
#
# Existe por um motivo prático: marcar alguém como comprador e ele não
# conseguir abrir a própria fila de pedidos seria uma armadilha — e a saída
# fácil (a rota declarar uma ação e conferir outra por dentro) é justamente o
# que o teste estrutural proíbe, porque aí a declaração deixa de dizer a
# verdade sobre quem entra.
ACOES_IMPLICADAS: dict[str, tuple[str, ...]] = {
    "ver_pedidos_compra": ("comprar", "autorizar_pedido"),
    # O comprador também registra recebimento: é ele quem fecha o ciclo quando
    # a obra não lançou.
    "receber_material": ("comprar",),
    "autorizar_compra_fora_do_fluxo": ("autorizar_pedido",),
    # Quem compra enxerga as notas e cruza: é ele que sabe de que pedido cada
    # nota é, e o dono deixou em aberto quem confere — a resposta prática é
    # "os dois, na mesma tela", porque a nota tem uma ponta em cada mundo.
    "ver_notas":   ("comprar", "autorizar_pedido", "cruzar_notas"),
    "cruzar_notas": ("comprar",),
    # Quem lança recebimento precisa do quadro do contrato: é lá que ele
    # confere o que já foi medido, faturado e recebido antes de baixar.
    "ver_contratos": ("receber",),
    # Quem emite enxerga a própria tela — do contrário marcar alguém como
    # emissor e ele não conseguir abrir a lista seria uma armadilha.
    "ver_notas_emitidas": ("emitir_nota", "ver_contratos"),
    "ver_agenda": ("tratar_agenda",),
    # Quem toca processo abre a tela dele — marcar alguém como responsável pelo
    # acompanhamento e ele não conseguir entrar seria uma armadilha.
    "ver_acompanhamento": ("tocar_processo",),
    # Quem pode escrever no lugar da fiscalização precisa ABRIR o diário —
    # marcar alguém e ele não conseguir entrar na tela seria uma armadilha.
    "ver_diario": ("observar_fiscalizacao",),
    # Quem lança cancela — o PRÓPRIO lançamento, e só enquanto ninguém baixou
    # nem conciliou. Sem esta linha, corrigir o próprio engano dependeria de
    # interromper o financeiro, e o erro ficaria no ar até alguém ter tempo.
    "cancelar_titulo": ("aprovar", "lancar"),
    # Quem configura as mensagens enxerga a tela delas.
    "ver_mensagens": ("configurar_mensagens",),
    # Quem cadastra colaborador e quem abre pedido ao DP precisam da MESMA
    # resposta: "este CPF já existe?". Ver o comentário da ação, acima.
    "conferir_cpf_colaborador": ("editar_colaboradores", "solicitar_dp"),
    # Quem gere operadores resolve a fila do portal — é o mesmo assunto, e sem
    # esta linha quem administra o sistema perderia uma fila que já enxergava.
    "liberar_acesso_portal": ("gerir_usuarios",),
    # Quem libera também vê a fila.
    "ver_pedidos_de_acesso": ("liberar_acesso_portal", "gerir_usuarios"),
    "abrir_pessoa": ("ver_pessoal", "ver_ponto"),
}


def _implicacoes_das_secoes() -> dict[str, tuple[str, ...]]:
    """QUEM TEM O TRABALHO DA TELA ABRE A TELA — tirado do próprio catálogo.

    ⚑ O DEFEITO QUE ISTO CONSERTA (27/11/2026). O dono: *"to achando que essa
    lista do que pode fazer não condiz muito com a realidade"*, e depois
    *"pelo que to vendo tem que revisar tudo"*. Ele estava certo, e a conta
    mostrou onde: **8 telas não abriam para quem tinha justamente o trabalho
    delas, por 17 marcações diferentes.** Quem podia "Cadastrar e editar
    colaboradores" não abria Pessoal; quem podia "Fechar e reabrir o mês do
    ponto" não abria o Ponto. A tela de cadastro prometia o verbo e fechava a
    porta — sem erro nenhum, só uma área que não existe no menu.

    O PERFIL CADASTRADO nunca teve esse furo: `secoes.acoes_do_nivel` já dá o
    "só olhar" junto com o "olhar e mexer", de propósito (*"perfil que mexe e
    não enxerga abriria a tela vazia"*). O furo estava nos outros DOIS caminhos
    que concedem ação — o cargo em código e a marcação por pessoa (migração
    032) —, que entregam ação solta, sem passar pela seção.

    Por isso a lista nasce do CATÁLOGO, e não da mão: toda ação do "olhar e
    mexer" de uma seção passa a implicar o "só olhar" da mesma seção. Seção
    nova entra já certa, sem ninguém lembrar de acrescentar linha aqui — que é
    exatamente como as 17 ficaram de fora.
    """
    from app.apps.erp.core.auth import secoes as cat

    derivadas: dict[str, set[str]] = {}
    for secao in cat.SECOES:
        for porta in secao["ler"]:
            for verbo in secao["editar"]:
                derivadas.setdefault(porta, set()).add(verbo)
    saida = {acao: set(outras) for acao, outras in ACOES_IMPLICADAS.items()}
    for porta, verbos in derivadas.items():
        saida.setdefault(porta, set()).update(verbos)
    return {acao: tuple(sorted(outras)) for acao, outras in saida.items()}


ACOES_IMPLICADAS = _implicacoes_das_secoes()

# Nome de cada ação em português, para a tela de cadastro do operador. Quem
# marca a caixinha não é programador: "pagar" precisa dizer o que libera.
ACAO_ROTULOS = {
    "ver_erp":              "Entrar no ERP e ver as telas",
    "lancar":               "Lançar título",
    "avalizar":             "Avalizar (1º aval)",
    "aprovar":              "Aprovar título",
    "cancelar_titulo":      "Cancelar título (o próprio, se ninguém baixou)",
    "encaminhar":           "Encaminhar informação por WhatsApp",
    "pagar":                "Dar baixa em pagamento",
    "homologar_conta_credor": "Homologar a conta bancária do credor",
    "conciliar":            "Conciliar extrato",
    "receber":              "Lançar recebimento",
    "reclassificar":        "Reclassificar lançamento",
    "desfazer":             "Desfazer operação",
    "importar":             "Importar extrato e planilha",
    "ver_dados_pagamento":  "Ver dados bancários e chave Pix",
    "configurar":           "Abrir Configurações",
    "gerir_usuarios":       "Cadastrar e editar operadores",
    "liberar_acesso_portal": "Liberar acesso ao portal a quem pediu pelo ponto",
    "ver_pedidos_de_acesso": "Ver quem pediu acesso ao portal (sem liberar)",
    "abrir_pessoa": "Abrir a ficha da pessoa (o que aparece segue cada área)",
    "ver_uso_da_equipe":    "Ver o trabalho da equipe no sistema",
    "ver_relatorios":       "Ver relatórios",
    "ver_titulos":          "Ver a lista de solicitações de pagamento",
    "ver_fundo_fixo":       "Ver o fundo fixo e o cartão",
    "ver_empreitas":        "Ver as empreitas",
    "ver_obras":            "Ver o painel de obras",
    "ver_locacoes":         "Ver as locações de equipamento",
    "ver_pessoal":          "Abrir as telas de Pessoal (colaboradores, despesas, contabilidade)",
    "ver_remuneracao":      "Ver salário, diária e dados de pagamento",
    "lancar_dc":            "Lançar despesa de colaborador",
    "editar_colaboradores": "Cadastrar e editar colaboradores",
    "conferir_cpf_colaborador": "Conferir se um CPF já tem cadastro",
    "solicitar_dp":         "Abrir solicitação ao DP e ver a fila e as férias",
    "atender_dp":           "Atender solicitação do DP",
    "pedir_contabilidade":  "Pedir à contabilidade e cobrar o retorno",
    "ver_suprimentos":      "Ver as telas de Suprimentos",
    "solicitar_suprimento": "Pedir material para a obra",
    "comprar":              "Cotar e fechar pedido de compra",
    "autorizar_pedido":     "Autorizar pedido de compra",
    "liberar_solicitacao":  "Liberar para compra o material pedido pela obra",
    "receber_material":     "Registrar o material que chegou na obra",
    "autorizar_compra_fora_do_fluxo": "Autorizar material comprado sem pedido de compra",
    "administrar_insumos":  "Cadastrar e corrigir insumos",
    "administrar_fornecedores": "Cadastrar e corrigir fornecedores",
    "ver_pedidos_compra":   "Ver a fila de pedidos de compra",
    "ver_notas":            "Ver as notas emitidas contra a empresa",
    "cruzar_notas":         "Cruzar nota com pedido, título e fundo fixo",
    "ver_arquivo":          "Ver o arquivo de documentos da empresa",
    "arquivar":             "Guardar e organizar documento no arquivo",
    "ver_contratos":        "Ver o quadro financeiro dos contratos",
    "ver_notas_emitidas":   "Ver as notas emitidas contra o cliente",
    "emitir_nota":          "Registrar e cancelar nota emitida",
    "ver_agenda":           "Ver a agenda de obrigações",
    "tratar_agenda":        "Resolver, dispensar e anotar na agenda",
    "ver_acompanhamento":   "Ver o acompanhamento de processos da obra",
    "tocar_processo":       "Abrir processo, lançar andamento e assumir",
    "ver_ponto":            "Ver o ponto: quem bateu, espelho e alertas",
    "tratar_ponto":         "Tratar o ponto da obra: batida em análise, ajuste e escala",
    "aprovar_afastamento":  "Aprovar atestado, licença e férias e ver o atestado (DP)",
    "fechar_competencia":   "Fechar e reabrir o mês do ponto",
    "configurar_ponto":     "Configurar o ponto: escalas, feriados e aparelhos",
    "ver_mensagens":        "Ver as mensagens enviadas e por onde cada tipo sai",
    "configurar_mensagens": "Decidir por onde cada tipo de mensagem sai e o teto do WhatsApp",
    "ver_diario":           "Ver o diário de obra",
    "lancar_diario":        "Lançar o diário de obra",
    "observar_fiscalizacao": "Escrever e apagar a observação da fiscalização no diário",
}

ROTULOS = {
    P.ADMIN: "Administrador",
    P.DIRETOR_FINANCEIRO: "Diretor financeiro",
    P.FINANCEIRO: "Administrativo financeiro",
    P.GESTOR_OBRA: "Gestor de obras (todas)",
    P.SUPERVISOR_OBRA: "Supervisor de obras (designadas)",
    P.ADMINISTRATIVO_OBRA: "Administrativo de obra",
    P.DEPARTAMENTO_PESSOAL: "Departamento pessoal",
    P.APROVADOR: "Aprovador",
    P.LANCADOR: "Lançador",
    P.CONSULTA: "Consulta",
    P.PARCEIRO: "Parceiro da obra (só olha)",
}


# Ações que o ADMIN nunca perde, por mais que alguém desmarque no cadastro.
# Sem isso, um clique errado tira do único administrador a tela que conserta o
# erro — e não sobra ninguém para desfazer.
#
# ⚠️ `observar_fiscalizacao` ENTROU AQUI EM 08/12/2026, poucas horas depois de
# a ação nascer, e o motivo é um caso real: o dono abriu a tela para apagar um
# registro indevido na observação da fiscalização e **o botão não estava lá**.
#
# A causa era a ordem das coisas, não um defeito de regra: o CÓDIGO sobe para
# o Render na hora da publicação, e a seção nova só chega ao perfil
# "Administrador" quando o botão "Aplicar atualizações do banco" é apertado
# (migração 139). Entre uma coisa e outra, quem decide é o perfil do cadastro
# — e ele ainda não tinha a seção. Ou seja: o administrador ficou sem a ação
# justamente na janela em que precisava dela.
#
# Vale o mesmo raciocínio das outras três: apagar um registro que não devia
# estar ali é o conserto, e deixar o único administrador sem o conserto não é
# decisão, é acidente. Com ela aqui, nenhuma migração pendente e nenhum clique
# no cadastro tiram isso dele.
PROTEGIDAS_DO_ADMIN = ("configurar", "gerir_usuarios", "ver_erp",
                       "observar_fiscalizacao")

# A porta de entrada do ERP. Mora em `core/auth/secoes.py` com o mesmo nome, e
# é repetida aqui só para não fazer este módulo importar aquele em toda
# decisão — se um dia mudar, muda nos dois (há teste cobrando a igualdade).
ACAO_DE_ENTRADA = "ver_erp"


def excecoes_do_usuario(usuario: Usuario) -> dict[str, bool]:
    """As marcações feitas no cadastro DESTA pessoa (ação → concedida).

    Vem preenchida por quem carregou o usuário (`_usuario_logado`). Objeto sem
    o atributo — construído em teste, ou carregado por um caminho antigo — vale
    como "nenhuma exceção", isto é, exatamente o cargo.
    """
    valor = getattr(usuario, "permissoes_extras", None)
    return valor if isinstance(valor, dict) else {}


def pode_com_banco(s: Session, usuario: Usuario, acao: str) -> bool:
    """A mesma decisão de `pode`, mas sem depender de quem carregou o usuário.

    `pode` lê as marcações do cadastro de um atributo que `_usuario_logado`
    preenche. Funciona nas rotas, e falha calado em qualquer outro caminho: a
    pessoa perde a ação que foi MARCADA para ela e passa a ver menos do que
    devia, sem nada acusar. Como regra de recorte roda também fora de rota
    (relatório agendado, robô, teste), esta versão vai buscar as marcações no
    banco quando elas não vieram junto.

    A decisão em si continua sendo uma só — `decidir` — para não haver duas
    respostas possíveis à mesma pergunta.
    """
    if usuario is None:
        return False
    excecoes = excecoes_do_usuario(usuario)
    if not excecoes:
        excecoes = _excecoes_no_banco(s, usuario.id)
    acoes = getattr(usuario, "acoes_do_perfil", None)
    if acoes is None:
        acoes = acoes_do_perfil_no_banco(s, usuario.id)
    return decidir(usuario.perfil, acao, excecoes, acoes)


def _excecoes_no_banco(s: Session, usuario_id: int) -> dict[str, bool]:
    """As marcações desta pessoa, por SQL direto.

    SQL direto e não ORM pelo mesmo motivo do resto da guarda: enquanto a
    migração 032 não tiver rodado a tabela não existe, e a resposta certa é
    "nenhuma marcação" — o que faz valer o cargo — e não derrubar a tela.
    """
    from sqlalchemy import text as _text

    try:
        linhas = s.execute(
            _text("SELECT acao, concedida FROM usuario_permissoes "
                  "WHERE usuario_id = :i"), {"i": usuario_id}).all()
    except Exception:
        return {}
    return {acao: bool(concedida) for acao, concedida in linhas}


def acoes_do_perfil_no_banco(s: Session, usuario_id: int) -> Optional[set[str]]:
    """As ações que os PERFIS CADASTRADOS desta pessoa concedem.

    Perfil principal (`usuarios.perfil_id`, migração 065) **mais** os perfis
    acrescentados (`usuario_perfis`, migração 095).

    Devolve `None` quando não há o que ler — a tabela ainda não existe, ou nem
    a pessoa foi encontrada. `None` quer dizer "não sei", e aí vale a tabela em
    código, que é o comportamento de antes. ⚑ Desde 27/11/2026 **"não tem
    perfil" NÃO é mais "não sei"**: é conjunto vazio, e a pessoa não entra em
    lugar nenhum — ver `_marcacoes_do_perfil_principal`. Isso é o que
    mantém o ERP de pé na janela entre a publicação e o aperto do botão que
    aplica a migração — a armadilha conhecida deste repositório.

    Note a diferença entre `None` e conjunto VAZIO: vazio quer dizer "perfil
    cadastrado que não concede nada", e aí a pessoa não entra em lugar nenhum.
    É o padrão NADA, e ele tem de ser respeitado.

    ⚑ DOIS PERFIS SOMAM, NUNCA TIRAM (migração 095). Pedido dele em
    09/11/2026: *"pode ser que eu queira que uma pessoa utilize mais de um
    perfil de acesso."* Cada seção fica no MAIOR nível entre os perfis — um
    diz "só olhar", outro diz "olhar e mexer", vale "olhar e mexer". Sem essa
    regra, haveria a pergunta "qual perfil ganha?", e um cadastro que ninguém
    mais entende seis meses depois. Quem TIRA é a marcação por pessoa
    (migração 032), que continua vencendo os perfis.
    """
    from app.apps.erp.core.auth import secoes as cat

    marcacoes = _marcacoes_do_perfil_principal(s, usuario_id)
    extras = _marcacoes_dos_perfis_acrescentados(s, usuario_id)
    if marcacoes is None and not extras:
        return None
    return cat.acoes_do_perfil(_somar_niveis(marcacoes or {}, extras))


def _marcacoes_do_perfil_principal(s: Session,
                                   usuario_id: int) -> Optional[dict[str, str]]:
    """As seções do perfil principal.

    Três respostas diferentes, e a diferença entre elas é o coração da regra:

      · `None`   — **não sei**: a consulta não rodou (a migração 065 ainda não
        foi aplicada) ou nem a pessoa foi encontrada. Só aí vale o cargo
        antigo, e é o que segura o ERP de pé na janela entre publicar e
        apertar o botão do banco.
      · `{}`     — **a pessoa não tem perfil**, ou tem um perfil que não marca
        nada. Isso é resposta, não dúvida: ela não entra em lugar nenhum.
      · o dicionário — as seções marcadas.

    ⚑ ATÉ 27/11/2026, "sem perfil" caía no cargo, e o dono chamou isso pelo
    nome: *"me parece uma gambiarra."* A regra dele é outra, e é simples:
    *"se o cara não fez o cadastramento, ponto final, ele não tem absolutamente
    acesso a nada, ele é apenas um colaborador cadastrado. Ele só iria ter a
    possibilidade de ser liberado a acessar alguma coisa no momento que ele
    solicitasse o acesso e fosse liberado e definido um perfil."*

    Por isso a consulta traz o `perfil_id` junto: é ele que separa "não tem
    perfil" (a pessoa existe, a linha vem, o perfil é nulo) de "não sei"
    (nenhuma linha veio).
    """
    from sqlalchemy import text as _text

    try:
        linhas = s.execute(_text(
            "SELECT u.perfil_id, ps.secao, ps.nivel "
            "  FROM usuarios u "
            "  LEFT JOIN perfis p ON p.id = u.perfil_id AND p.ativo "
            "  LEFT JOIN perfil_secoes ps ON ps.perfil_id = p.id "
            " WHERE u.id = :i"), {"i": usuario_id}).all()
    except Exception:
        return None          # migração 065 ainda não aplicada
    if not linhas:
        return None          # nem a pessoa foi encontrada: não sei
    try:
        return {linha[1]: linha[2] for linha in linhas if linha[1]}
    except (TypeError, IndexError, ValueError):
        # Resposta com formato inesperado (a sessão dublada dos testes é um
        # caso). "Não sei" é a resposta honesta, e ela cai no cargo antigo.
        return None


def _marcacoes_dos_perfis_acrescentados(s: Session,
                                        usuario_id: int) -> dict[str, str]:
    """As seções dos perfis ACRESCENTADOS (migração 095).

    ⚑ CONSULTA SEPARADA, E ISSO É O PONTO. Se ela estivesse junto com a do
    perfil principal, bastaria a migração 095 não ter rodado ainda para a
    consulta inteira falhar — e TODA a empresa cairia no cargo antigo na
    janela entre publicar e apertar o botão. Separada, o que falha aqui é só o
    acréscimo: ninguém perde o que o perfil principal dá.

    Devolve `{}` quando não há tabela ou não há acréscimo, nunca `None`:
    "nenhum perfil a mais" é resposta, não dúvida.
    """
    from sqlalchemy import text as _text

    try:
        linhas = s.execute(_text(
            "SELECT ps.secao, ps.nivel "
            "  FROM usuario_perfis up "
            "  JOIN perfis p ON p.id = up.perfil_id AND p.ativo "
            "  JOIN perfil_secoes ps ON ps.perfil_id = p.id "
            " WHERE up.usuario_id = :i"), {"i": usuario_id}).all()
    except Exception:
        return {}            # migração 095 ainda não aplicada
    try:
        return _somar_niveis(*[{linha[0]: linha[1]} for linha in linhas
                               if linha and linha[0]])
    except (TypeError, IndexError, ValueError):
        return {}


def acoes_e_portal(s: Session, usuario_id: int,
                   cargo: Any) -> tuple[Optional[set[str]], bool]:
    """As ações do perfil E se a pessoa entra pelo portal, NUMA LEITURA SÓ.

    ⚑ Existe por conta: a guarda roda antes de TODA rota, e as duas perguntas
    saem das MESMAS duas consultas (o perfil principal e os perfis somados).
    Perguntadas separado, seriam **duas idas ao banco a mais por página** —
    numa tela que já faz várias, e multiplicado por todo mundo que usa o
    sistema o dia inteiro.
    """
    from app.apps.erp.core.auth import secoes as cat

    marcacoes = _marcacoes_do_perfil_principal(s, usuario_id)
    extras = _marcacoes_dos_perfis_acrescentados(s, usuario_id)
    if marcacoes is None and not extras:
        # NÃO SEI: a tabela ainda não existe, ou a pessoa não foi encontrada.
        # Só neste caso o cargo antigo responde — não é regra de negócio, é a
        # rede que impede o ERP de cair enquanto o banco está atrás do código.
        return None, so_portal(cargo)
    todas = _somar_niveis(marcacoes or {}, extras)
    abertas = {secao for secao, nivel in todas.items() if nivel != cat.NADA}
    if not abertas:
        # SEM PERFIL: não entra em lugar nenhum — nem no portal. Regra dele,
        # 27/11/2026: *"se o cara não fez o cadastramento, ponto final, ele não
        # tem absolutamente acesso a nada, ele é apenas um colaborador
        # cadastrado."* O ADMIN continua alcançando as telas que consertam o
        # sistema (`PROTEGIDAS_DO_ADMIN`), senão a última pessoa capaz de
        # destrancar ficaria trancada do lado de fora.
        return set(), False
    return cat.acoes_do_perfil(todas), _perfil_entra_pelo_portal(s, usuario_id)


def _perfil_entra_pelo_portal(s: Session, usuario_id: int) -> bool:
    """A marcação "entra pelo portal" do perfil principal (migração 130).

    ⚑ É UMA MARCAÇÃO, E NÃO UMA CONTA, e isso custou uma tentativa errada. A
    primeira versão deduzia: "entra pelo portal quem não abre nada além do
    diário". O próprio portal mostra por que não serve — ele lista
    colaboradores e abre solicitação ao DP, então quem trabalha na obra
    PRECISA dessas permissões para usá-lo, e pela dedução deixaria de ser "da
    obra" justamente por ter o que precisa para trabalhar.

    Portal e telas de dentro são duas PORTAS para as mesmas permissões. Qual
    porta a pessoa usa é decisão de quem monta o perfil.

    Enquanto a migração 130 não roda, a coluna não existe: responde "não", e
    aí quem é da obra entra pelas telas de dentro até o botão ser apertado.
    """
    from sqlalchemy import text as _text

    try:
        return bool(s.execute(_text(
            "SELECT COALESCE(p.entra_pelo_portal, false) "
            "  FROM usuarios u JOIN perfis p ON p.id = u.perfil_id AND p.ativo "
            " WHERE u.id = :i"), {"i": usuario_id}).scalar())
    except Exception:
        return False


def entra_pelo_portal(s: Session, usuario_id: int, cargo: Any) -> bool:
    """Esta pessoa entra pelo PORTAL em vez das telas de dentro do ERP?

    ⚑ QUEM DECIDE É O PERFIL, NÃO O CARGO (27/11/2026). Pedido dele, com todas
    as letras: *"o cargo base não deveria influenciar em nada. quem deve mandar
    é o perfil."*

    E o prejuízo que motivou: uma pessoa do DP era levada ao portal toda vez
    que entrava, e o motivo era o **cargo base** do cadastro dela — não o
    perfil de acesso, que abria meio sistema. Nenhuma tela dizia isso; foi
    preciso ler código para descobrir.

    A regra, e ela tem três ramos (ver `acoes_e_portal`, que é quem decide):

      · **perfil que abre só o diário** → entra pelo portal. É o que "ser da
        obra" quer dizer agora.
      · **perfil que abre telas de escritório** → entra pelo ERP.
      · **sem perfil nenhum** → **não entra em lugar nenhum**, nem no portal.
        Era aqui que o cargo respondia até 27/11/2026, e o dono chamou isso de
        gambiarra, com razão.

    O cargo só responde quando a pergunta não pode ser respondida: a tabela de
    perfis não existe ainda, ou a pessoa não foi encontrada.
    """
    return acoes_e_portal(s, usuario_id, cargo)[1]


def _somar_niveis(*conjuntos: dict[str, str]) -> dict[str, str]:
    """Junta marcações de vários perfis ficando com o MAIOR nível de cada seção.

    "Maior" é EDITAR > LER > NADA, e a ordem vem de `secoes.NIVEIS` — não de
    uma lista repetida aqui, que um dia divergiria.
    """
    from app.apps.erp.core.auth import secoes as cat

    peso = {nivel: i for i, nivel in enumerate(cat.NIVEIS)}
    junto: dict[str, str] = {}
    for conjunto in conjuntos:
        for secao, nivel in (conjunto or {}).items():
            if peso.get(nivel, 0) > peso.get(junto.get(secao, cat.NADA), 0):
                junto[secao] = nivel
    return junto


def pode(usuario: Usuario, acao: str) -> bool:
    """Pode esta ação? O PERFIL decide; a marcação no cadastro corrige.

    Ordem: o perfil dá a base, a exceção da pessoa vence, e o ADMIN não pode
    ser trancado para fora das telas que consertam o sistema.
    """
    if usuario is None:
        return False
    excecoes = excecoes_do_usuario(usuario)
    return decidir(usuario.perfil, acao, excecoes,
                   getattr(usuario, "acoes_do_perfil", None))


def decidir(perfil: PerfilUsuario, acao: str, excecoes: dict[str, bool],
            acoes_do_perfil: Optional[set[str]] = None) -> bool:
    """A mesma decisão de `pode`, a partir de valores soltos.

    Existe porque a guarda que roda antes de toda rota lê perfil e exceções por
    SQL direto, sem carregar o objeto Usuario — ver a explicação em
    `routes._guarda_permissao`. Regra num lugar só: se mudar aqui, muda nos dois.

    `acoes_do_perfil` é o conjunto vindo do PERFIL CADASTRADO (migração 065).
    Quando é `None`, vale a tabela em código — o comportamento de antes, e o
    que segura o sistema enquanto a migração não roda.
    """
    excecoes = excecoes or {}
    # DESMARCAR "entrar no ERP" FECHA TUDO para esta pessoa.
    #
    # Enquanto quase toda tela era guardada por `ver_erp`, desmarcar a porta de
    # entrada fechava o sistema na prática. Desde 13/09/2026 cada tela tem ação
    # própria (foi o que fez a área sumir do menu de quem não a tem), e aí a
    # caixinha passaria a fechar só as poucas telas que ainda pedem `ver_erp` —
    # uma marcação que promete uma coisa e faz outra. Quem tira a porta de
    # entrada está desligando a pessoa, e é isso que acontece.
    #
    # O ADMIN continua alcançando as telas que consertam o sistema: trancar a
    # última pessoa que pode destrancar não é decisão, é acidente.
    if excecoes.get(ACAO_DE_ENTRADA) is False:
        return perfil is P.ADMIN and acao in PROTEGIDAS_DO_ADMIN
    base = (acao in acoes_do_perfil if acoes_do_perfil is not None
            else perfil in PERMISSOES.get(acao, set()))
    marcada = excecoes.get(acao)
    efetiva = base if marcada is None else bool(marcada)
    if not efetiva and acao in ACOES_IMPLICADAS and marcada is not True:
        # Desmarcar explicitamente continua valendo (marcada is False fecha),
        # mas quem NÃO tem marcação nenhuma ganha pela ação que já possui.
        if marcada is None:
            efetiva = any(decidir(perfil, outra, excecoes, acoes_do_perfil)
                          for outra in ACOES_IMPLICADAS[acao])
    if not efetiva and perfil is P.ADMIN and acao in PROTEGIDAS_DO_ADMIN:
        return True
    return efetiva


def exigir(usuario: Usuario, acao: str) -> None:
    if not pode(usuario, acao):
        raise ErroPermissao(
            f"Seu perfil ({ROTULOS.get(usuario.perfil, usuario.perfil.value)}) "
            f"não tem permissão para esta operação.")


# Perfis que enxergam a base inteira: nem escopo de obra, nem de autoria.
#
# ENCOLHEU EM 12/09/2026, por decisão do dono: *"com exceção dos perfis de
# diretoria e financeiro, o natural é visualizar somente as obras associadas no
# cadastro do operador"*.
#
# Saíram daqui GESTOR_OBRA, APROVADOR e CONSULTA. Os três passaram a enxergar
# **só as obras marcadas no cadastro deles** — como o supervisor de obra já
# fazia. O gestor ver a empresa inteira contradizia o princípio que o dono
# repetiu desde o começo, e ninguém tinha percebido porque o perfil funcionava.
#
# ⚠️ **CONSEQUÊNCIA OPERACIONAL, e ela morde:** gestor, aprovador ou consulta
# SEM obra marcada no cadastro passa a não ver NADA. Não é defeito — é o padrão
# NEGAR do ERP. Ao publicar isto, cada um desses operadores precisa ter as
# obras dele marcadas em Configurações › Operadores.
#
# ADMIN continua vendo tudo: é quem configura o sistema e destrava os outros.
VE_TUDO = (P.ADMIN, P.DIRETOR_FINANCEIRO, P.FINANCEIRO)

# ---------------------------------------------------------------------------
# O DEPARTAMENTO PESSOAL enxerga por ASSUNTO, não por obra nem por autoria.
#
# Decisão do dono, 07/09/2026, em duas partes. Primeiro: "a trava de
# visualização é semelhante ao do financeiro" — ou seja, ele NÃO pode ficar
# preso ao que ele mesmo lançou, porque a despesa que ele revisa foi lançada
# PELA OBRA, nunca por ele. Depois, refinando: ele alcança no financeiro "as
# coisas relacionadas ao departamento pessoal".
#
# São duas coisas diferentes, e a segunda é mais estreita. Vale a segunda:
# quando a instrução comporta duas leituras, a que mostra MENOS é a que se
# implementa — abrir depois é uma linha, e fechar depois é uma conversa
# constrangedora sobre quem viu o que não devia.
#
# O mundo do DP é, então: todo título que nasceu de uma DESPESA COM
# COLABORADOR (o lote que ele mesmo aprova em cadeia), mais os títulos cuja
# natureza é pessoa — RPA, folha e encargos, reembolso a colaborador. Fica de
# fora T11 (adiantamento a FORNECEDOR), que apesar do nome parecido é compra.
TIPOS_DO_PESSOAL = (
    TipoTitulo.T6_SERVICO_PF_RPA,       # serviço de pessoa física (RPA)
    TipoTitulo.T7_FOLHA_ENCARGOS,       # folha de pagamento e encargos
    TipoTitulo.T12_REEMBOLSO,           # reembolso a colaborador
)

# Perfis cujo alcance é configurável por pessoa (campo escopo_visao). O padrão
# de todos eles é PROPRIOS — ampliar é escolha feita no cadastro do operador.
ESCOPO_CONFIGURAVEL = (P.ADMINISTRATIVO_OBRA, P.LANCADOR)


def escopo_visao(usuario: Usuario) -> EscopoVisao:
    """Alcance configurado para esta pessoa; na dúvida, o mais restritivo.

    Cadastro antigo, objeto recém-instanciado ou valor estranho no banco caem
    todos em PROPRIOS: a ausência de configuração tem de fechar, nunca abrir.
    """
    valor = getattr(usuario, "escopo_visao", None)
    try:
        return EscopoVisao(valor)
    except ValueError:
        return EscopoVisao.PROPRIOS


def _obras_designadas(s: Session, usuario: Usuario) -> list[int]:
    """As obras que esta pessoa alcança — por OBRA, por PROJETO ou por EMPRESA.

    Pedido do dono em 13/09/2026: *"a gente poder adicionar ao usuário a obra,
    ou um projeto, ou todas as obras, ou uma empresa ou outra empresa"*.

    Os três níveis se somam, e o conjunto é resolvido AQUI, na hora da
    consulta — nunca copiado para `usuario_obras` no momento da marcação. É o
    que faz obra nova, pendurada num projeto que a pessoa já tem, entrar
    sozinha no alcance dela: ninguém precisa lembrar de voltar no cadastro.

    A obra segue sendo a unidade do recorte, e por isso todo o resto do ERP
    (títulos, notas, agenda, colaboradores, suprimentos) passou a obedecer
    empresa e projeto sem uma linha a mais em cada lugar.
    """
    from sqlalchemy import text as _text

    diretas = {o.obra_id for o in s.scalars(
        select(UsuarioObra).where(UsuarioObra.usuario_id == usuario.id)).all()}
    try:
        herdadas = s.execute(_text(
            "SELECT o.id FROM obras o "
            " WHERE (o.projeto_id IS NOT NULL AND o.projeto_id IN ("
            "         SELECT projeto_id FROM usuario_projetos WHERE usuario_id = :u))"
            "    OR (o.empresa_id IS NOT NULL AND o.empresa_id IN ("
            "         SELECT empresa_id FROM usuario_empresas WHERE usuario_id = :u))"
            # ⚑ A OBRA ONDE A PESSOA BATE PONTO (23/11/2026). Ele: *"o ideal
            # era isso ser feito de forma dinâmica em relação às obras. A obra
            # que aquela pessoa está batendo ponto, ele já teria acesso."* A
            # obra atual (`colaborador_obra_atual`, recalculada todo dia pela
            # rodada do agente) do cadastro LIGADO a este operador soma-se às
            # marcadas — mudou de obra no ponto, o alcance muda junto, sem
            # ninguém mexer no operador; as marcadas à mão continuam. Mesma
            # consulta, nenhuma ida a mais ao banco.
            "    OR o.id IN ("
            "         SELECT a.obra_id FROM colaborador_obra_atual a"
            "           JOIN colaboradores c ON c.id = a.colaborador_id"
            "          WHERE c.usuario_id = :u AND a.obra_id IS NOT NULL"
            "            AND UPPER(COALESCE(c.situacao, '')) <> 'DESLIGADO')"),
            {"u": usuario.id}).all()
    except Exception:
        # Migração 066 ainda não aplicada: vale só o que está marcado obra a
        # obra, que é exatamente o comportamento de antes dela.
        return sorted(diretas)
    try:
        return sorted(diretas | {linha[0] for linha in herdadas})
    except (TypeError, IndexError):
        return sorted(diretas)          # sessão dublada dos testes


# Perfis presos SEMPRE às obras designadas — sem depender de marcação por
# pessoa. Cresceu em 12/09/2026 com a decisão do dono (ver `VE_TUDO`): gestor,
# aprovador e consulta entraram para cá.
PRESOS_A_OBRA = (P.SUPERVISOR_OBRA, P.PARCEIRO, P.GESTOR_OBRA, P.APROVADOR,
                 P.CONSULTA)


def _ve_por_obra(usuario: Usuario) -> bool:
    """Esta pessoa enxerga por OBRA (e não apenas o que ela mesma lançou)?

    Desde a migração 065 quem responde é o CADASTRO dela, não o cargo: o campo
    "o que esta pessoa enxerga" passou a valer para todo mundo que não enxerga
    todas as obras. Antes, cinco cargos enxergavam por obra por estarem numa
    lista em código, e o campo do cadastro deles nem era lido — a migração
    marca esses cinco como "tudo das obras designadas" para que ninguém perca
    alcance no dia da virada.

    Enquanto a migração não roda, a coluna não existe e vale a lista antiga.
    """
    if getattr(usuario, "ve_todas_as_obras", None) is not None:
        return escopo_visao(usuario) is EscopoVisao.OBRAS_DESIGNADAS
    if usuario.perfil in PRESOS_A_OBRA:
        return True
    return (usuario.perfil in ESCOPO_CONFIGURAVEL
            and escopo_visao(usuario) is EscopoVisao.OBRAS_DESIGNADAS)


def ve_todas_as_obras(usuario: Usuario) -> bool:
    """Esta pessoa enxerga TODAS as obras?

    A resposta passou a morar no CADASTRO DELA em 13/09/2026 (migração 065),
    por decisão do dono. Antes dependia do cargo, numa lista em código — e era
    a causa de a mesma discussão voltar toda semana: para mudar quem enxerga o
    quê era preciso mexer no código.

    Enquanto a migração não roda, a coluna não existe e vale o cargo, como
    antes: é o que segura o ERP na janela entre publicar e apertar o botão.
    """
    marcado = getattr(usuario, "ve_todas_as_obras", None)
    if marcado is not None:
        return bool(marcado)
    return usuario.perfil in VE_TUDO


# ---------------------------------------------------------------------------
# QUEM É DA OBRA SÓ TEM O PORTAL (24/11/2026)
#
# Decisão dele, com as palavras dele: *"tanto a parte do financeiro, pessoal,
# ponto, suprimento, tudo, quem acessa é o pessoal do escritório (…) o que é
# que o pessoal da obra tem acesso? Eles têm acesso ao portal. E o portal é o
# caminho que eles têm para poder fazer solicitações e acompanhar as
# solicitações. Isso em tudo."* E o diário: *"é só para eles lançarem (…)
# olhar somente a obra deles e pode visualizar no calendário."*
#
# ⚑ 27/11/2026 — "SER DA OBRA" DEIXOU DE SER UM CARGO. A decisão acima vale
# igual; o que mudou é quem responde "esta pessoa é da obra?". Era este cargo;
# agora é uma MARCAÇÃO no perfil dela ("esta gente trabalha na obra: entra
# pelo portal", migração 130) — ver `entra_pelo_portal`. Pedido dele: *"o
# cargo base não deveria influenciar em nada. quem deve mandar é o perfil."*
#
# A lista abaixo sobrou para um caso só: quando NÃO DÁ PARA SABER qual é o
# perfil (a tabela ainda não existe, ou a pessoa não foi encontrada). Não a
# use para decidir acesso em código novo.
#
# E a segunda consequência de 24/11 — abrir uma obra é só das obras da pessoa —
# virou regra de todo mundo, não só de quem é da obra: ver `pode_ver_obra`.
# ---------------------------------------------------------------------------
PERFIS_SO_PORTAL = (P.ADMINISTRATIVO_OBRA,)


def so_portal(perfil: Any) -> bool:
    """Este perfil é de quem trabalha na obra — só o portal?"""
    if perfil is None:
        return False
    try:
        return P(getattr(perfil, "value", perfil)) in PERFIS_SO_PORTAL
    except ValueError:
        return False


def obras_do_usuario(s: Session, usuario: Usuario) -> Optional[list[int]]:
    """IDs das obras que o usuário enxerga. None = todas."""
    if ve_todas_as_obras(usuario):
        return None
    if _ve_por_obra(usuario):
        return _obras_designadas(s, usuario)
    return None          # filtra por autoria, não por obra


def obras_no_pessoal(s: Session, usuario: Usuario) -> Optional[list[int]]:
    """As obras que esta pessoa alcança NO PESSOAL (24/11/2026). None = todas.

    ⚑ POR QUE EXISTE. As telas do Pessoal (colaboradores, solicitações, férias,
    pedidos à contabilidade, o portal) usavam `obras_do_usuario`, que devolve
    "sem filtro" para quem enxerga por AUTORIA. Colaborador e solicitação não
    têm "quem lançou" que sirva de recorte — e o administrativo de obra,
    liberado pelo portal, via a fila e a equipe da EMPRESA INTEIRA. Ele: *"estão
    vendo (…) as solicitações do DP (…) 2 desligamentos (…) que ele não tem
    nada a ver."*

    E o mesmo "sem filtro" era o que deixava o DP ver tudo — ele também está
    em autoria. Trocar só por `obras_de_registro_sem_autor` cortaria o DP.
    Daí a regra própria do Pessoal:

      · enxerga todas as obras (cadastro) OU atende o DP (`atender_dp`) → TODAS;
      · qualquer outro → as obras dele (marcadas, projeto, empresa e a obra
        onde bate ponto), e nenhuma se não tiver nenhuma — o padrão NEGAR.
    """
    if ve_todas_as_obras(usuario) or pode_com_banco(s, usuario, "atender_dp"):
        return None
    return _obras_designadas(s, usuario)


def obras_de_registro_sem_autor(s: Session, usuario: Usuario) -> Optional[list[int]]:
    """Obras que a pessoa alcança num registro que NÃO TEM AUTOR.

    Título tem `solicitante_id`, então quem enxerga "só o que eu lancei" tem
    por onde ser filtrado. **Contrato de locação não tem autor nenhum** — e aí
    `obras_do_usuario` devolvia None, que significa "sem filtro de obra", e
    quem enxergava por autoria passava a ver TODOS os contratos da empresa.
    Achado por um teste em 11/09/2026.

    A regra que fica: para registro sem autor, o único recorte possível é a
    OBRA. Quem não enxerga a base inteira vê apenas as obras designadas a ele —
    e **sem obra designada não vê nenhum**, que é o padrão NEGAR do ERP e não
    um efeito colateral de lista vazia.

    Devolve None só para quem enxerga tudo.
    """
    if ve_todas_as_obras(usuario):
        return None
    return _obras_designadas(s, usuario)


def _escopo_por_obras(stmt: Select, usuario: Usuario, obras: list[int]) -> Select:
    """O que a pessoa lançou MAIS o que estiver rateado nas obras dela.

    Sem obra designada sobra só a autoria — quem não foi associado a obra
    nenhuma não passa a ver a base inteira por causa de uma lista vazia.

    O PARCEIRO é a exceção e é de propósito: ele é de fora da BWS e não lança
    nada, então "o que eu lancei" seria uma porta que só existe por descuido.
    Sem obra designada, ele não vê NADA — o padrão NEGAR, dito em voz alta.
    """
    if usuario.perfil == P.PARCEIRO and not obras:
        return stmt.where(sql_false())
    if not obras:
        return stmt.where(Titulo.solicitante_id == usuario.id)
    return stmt.where(or_(
        Titulo.solicitante_id == usuario.id,
        Titulo.id.in_(select(Rateio.titulo_id).where(Rateio.obra_id.in_(obras)))))


def _escopo_do_pessoal(stmt: Select) -> Select:
    """Tudo que é do mundo do Departamento Pessoal, em qualquer obra.

    Duas portas para o mesmo assunto, e as duas precisam estar abertas: o
    título que NASCEU de uma despesa com colaborador (o lote que o DP aprova
    em cadeia) e o título cuja natureza já é pessoa (RPA, folha, reembolso).
    Só a primeira deixaria de fora a folha lançada direto; só a segunda
    deixaria de fora o lote, que pode sair com outro tipo.
    """
    from app.apps.erp.db.models.financeiro import DespesaColaborador
    return stmt.where(or_(
        Titulo.tipo.in_(TIPOS_DO_PESSOAL),
        Titulo.id.in_(select(DespesaColaborador.titulo_id)
                      .where(DespesaColaborador.titulo_id.is_not(None)))))


def condicao_escopo_sql(s: Session, usuario: Usuario,
                        t: str = "t") -> tuple[str, dict[str, Any]]:
    """O MESMO recorte de `aplicar_escopo`, escrito como pedaço de WHERE.

    Existe porque os relatórios somam no banco com SQL escrito à mão (agregar
    milhares de títulos em memória não cabe nos 2 GB da instância) e, por isso,
    não tinham como passar pelo `aplicar_escopo`, que só monta consulta do
    SQLAlchemy. O resultado era grave e silencioso: quem enxerga uma obra via
    o resultado da empresa inteira na tela de Relatórios. Achado em 11/09/2026.

    As duas formas do recorte precisam concordar SEMPRE, e é isso que o teste
    `test_escopo_sql_igual_ao_orm` (em `tests/test_auditoria_financeira_banco.py`)
    prova, perfil a perfil, com banco de verdade. Mudou a regra aqui, muda lá
    em cima — e o teste acusa se só um dos dois mudou.

    `t` é o apelido da tabela de títulos na consulta que vai receber o pedaço.
    """
    if ve_todas_as_obras(usuario):
        return "TRUE", {}

    if usuario.perfil == P.DEPARTAMENTO_PESSOAL:
        tipos = ", ".join(f"'{x.value}'" for x in TIPOS_DO_PESSOAL)
        return (f"({t}.tipo::text IN ({tipos}) OR {t}.id IN "
                f"(SELECT titulo_id FROM despesas_colaborador "
                f"WHERE titulo_id IS NOT NULL))"), {}

    if _ve_por_obra(usuario):
        obras = _obras_designadas(s, usuario)
        if not obras:
            if usuario.perfil == P.PARCEIRO:
                return "FALSE", {}          # parceiro sem obra não vê nada
            return f"{t}.solicitante_id = :escopo_usuario", {"escopo_usuario": usuario.id}
        return (f"({t}.solicitante_id = :escopo_usuario OR {t}.id IN "
                f"(SELECT titulo_id FROM rateios WHERE obra_id = ANY(:escopo_obras)))"
                ), {"escopo_usuario": usuario.id, "escopo_obras": list(obras)}

    return f"{t}.solicitante_id = :escopo_usuario", {"escopo_usuario": usuario.id}


def aplicar_escopo(stmt: Select, s: Session, usuario: Usuario) -> Select:
    """Restringe a consulta de títulos ao que o usuário pode ver.

    Um só caminho para listagem e detalhe: `pode_ver_titulo` passa por aqui,
    então mudar a regra muda os dois de uma vez.
    """
    if ve_todas_as_obras(usuario):
        return stmt
    if usuario.perfil == P.DEPARTAMENTO_PESSOAL:
        return _escopo_do_pessoal(stmt)
    if _ve_por_obra(usuario):
        return _escopo_por_obras(stmt, usuario, _obras_designadas(s, usuario))
    return stmt.where(Titulo.solicitante_id == usuario.id)


# ---------------------------------------------------------------------------
# Escopo de OBJETO
#
# Alçada responde "este perfil pode executar esta ação?". Não responde "pode
# executá-la NESTE registro?". Um supervisor tem a ação de lançar; isso não o
# autoriza a abrir o título da obra de outro. As funções abaixo respondem a
# segunda pergunta, e o fazem passando pelo MESMO `aplicar_escopo` que a
# listagem usa — de modo que detalhe e lista não têm como divergir sem que
# alguém altere os dois.
# ---------------------------------------------------------------------------
def pode_ver_titulo(s: Session, usuario: Usuario, titulo_id: int) -> bool:
    """O título existe E está dentro do escopo deste usuário?"""
    stmt = aplicar_escopo(select(Titulo.id).where(Titulo.id == titulo_id), s, usuario)
    return s.scalar(stmt) is not None


def exigir_titulo_no_escopo(s: Session, usuario: Usuario, titulo_id: int) -> None:
    """Fora do escopo responde igual a inexistente — ver ErroNaoEncontrado."""
    if not pode_ver_titulo(s, usuario, titulo_id):
        raise ErroNaoEncontrado("Título não encontrado.")


def pode_ver_obra(s: Session, usuario: Usuario, obra_id: int) -> bool:
    """A OBRA NÃO TEM AUTOR, então o único recorte possível é a própria obra.

    ⚑ DEIXOU DE PERGUNTAR O CARGO EM 27/11/2026. Antes: "quem é da obra abre só
    as obras dele" — e "ser da obra" era o cargo `ADMINISTRATIVO_OBRA`
    (24/11/2026). Com o cargo fora da decisão, a pergunta certa é outra, e é a
    mesma que `obras_de_registro_sem_autor` já responde há meses: **registro
    sem autor só se recorta por obra**.

    O efeito disso vai além de quem é da obra, e é um aperto: quem enxerga
    "só os próprios lançamentos" passava por aqui com `obras_do_usuario`, que
    devolve `None` (sem filtro) justamente porque o filtro dele é a AUTORIA —
    e obra não tem autor. Na prática, essa pessoa abria o detalhe de
    **qualquer obra da empresa**. Agora abre só as obras marcadas no cadastro
    dela; sem obra marcada, nenhuma — que é o padrão NEGAR do ERP.
    """
    obras = obras_de_registro_sem_autor(s, usuario)
    if obras is None:
        return True                      # perfil que enxerga todas as obras
    return int(obra_id) in set(obras)


def exigir_obra_no_escopo(s: Session, usuario: Usuario, obra_id: int) -> None:
    if not pode_ver_obra(s, usuario, obra_id):
        raise ErroNaoEncontrado("Obra não encontrada.")


def exigir_obra_no_escopo_sem_autoria(s: Session, usuario: Usuario,
                                      obra_id: int) -> None:
    """Como `exigir_obra_no_escopo`, mas para registro SEM autoria útil.

    A diferença não é acadêmica. `pode_ver_obra` usa `obras_do_usuario`, que
    devolve None (= "sem filtro de obra") para quem enxerga por autoria — e aí
    essa pessoa poderia ABRIR um processo numa obra que ela depois não
    consegue LISTAR nem abrir. Criar o que não se pode ver é o tipo de brecha
    que vira suporte, e é a mesma armadilha achada nas Locações em 11/09/2026.
    """
    obras = obras_de_registro_sem_autor(s, usuario)
    if obras is not None and int(obra_id) not in set(obras):
        raise ErroNaoEncontrado("Obra não encontrada.")


def pode_ver_processo(s: Session, usuario: Usuario, processo_id: int) -> bool:
    """O processo existe E está dentro do escopo desta pessoa?

    A regra é a da OBRA, e passa pela mesma `obras_de_registro_sem_autor` que a
    listagem usa — é isso que garante que detalhe e lista não divirjam.

    **`obras_de_registro_sem_autor` e não `obras_do_usuario`**, e a diferença
    morde: para quem enxerga "só o que eu lancei", a segunda devolve None, que
    significa "sem filtro de obra" — e aí o administrativo de obra passaria a
    ver TODOS os processos da empresa. A mesma armadilha já tinha aparecido nas
    Locações em 11/09/2026, e pelo mesmo motivo: processo não é recortável por
    autoria (quem abriu não é quem toca), então o único recorte possível é a
    obra.

    Processo da EMPRESA (certidão, alvará da sede) não é de obra nenhuma: só
    quem enxerga a base inteira o alcança — padrão NEGAR, não esquecimento.
    """
    from app.apps.erp.db.models.cadastros import Processo

    p = s.get(Processo, processo_id)
    if p is None:
        return False
    obras = obras_de_registro_sem_autor(s, usuario)
    if obras is None:
        return True
    return p.obra_id is not None and int(p.obra_id) in set(obras)


def exigir_processo_no_escopo(s: Session, usuario: Usuario,
                              processo_id: int) -> None:
    if not pode_ver_processo(s, usuario, processo_id):
        raise ErroNaoEncontrado("Processo não encontrado.")


def exigir_agendada_no_escopo(s: Session, usuario: Usuario,
                              agendada_id: int) -> None:
    """O relatório automático é DE QUEM O RECEBE, e de mais ninguém.

    Ele roda com a permissão do destinatário, então mexer no de outra pessoa
    seria mexer num recorte que não é seu. Fora do escopo responde "não
    encontrado": dizer "sem permissão" para um número que existe confirma que
    ele existe, e varrer os números mapearia quem recebe o quê.
    """
    from app.apps.erp.db.models.financeiro import PerguntaAgendada

    a = s.get(PerguntaAgendada, agendada_id)
    if a is None or a.usuario_id != usuario.id:
        raise ErroNaoEncontrado("Relatório automático não encontrado.")


def exigir_parcela_no_escopo(s: Session, usuario: Usuario, parcela_id: int) -> None:
    """A parcela herda o escopo do título dela."""
    from app.apps.erp.db.models.financeiro import Parcela

    p = s.get(Parcela, parcela_id)
    if p is None:
        raise ErroNaoEncontrado("Parcela não encontrada.")
    if not pode_ver_titulo(s, usuario, p.titulo_id):
        raise ErroNaoEncontrado("Parcela não encontrada.")


def exigir_entidade_no_escopo(s: Session, usuario: Usuario,
                              entidade_tipo: str, entidade_id: int) -> None:
    """Escopo de qualquer coisa que possa receber anexo.

    Cada tipo é levado até o dono que já tem escopo definido: título ou obra.
    Fornecedor e movimentação não pertencem a uma obra — são do cadastro
    central —, então ficam com quem já enxerga todas as obras. É a leitura
    estrita de "cada perfil vê o que compete à sua função": na dúvida, fecha.
    """
    from app.apps.erp.db.models.financeiro import ContratoMedicao, ContratoServico

    tipo = (entidade_tipo or "").strip()
    if tipo == "titulo":
        exigir_titulo_no_escopo(s, usuario, entidade_id)
        return
    if tipo == "obra":
        exigir_obra_no_escopo(s, usuario, entidade_id)
        return
    # ⚑ A FOTO DO DIÁRIO herda o escopo da OBRA do dia (14/11/2026). Sem
    # isto, quem é preso a uma obra baixaria a foto de qualquer outra — e os
    # números dos anexos são sequenciais, então um laço varreria o acervo.
    if tipo == "diario_foto":
        from sqlalchemy import text as _text
        linha = s.execute(_text(
            "SELECT obra_id FROM diarios_obra WHERE id = :d"),
            {"d": entidade_id}).first()
        if linha is None:
            raise ErroNaoEncontrado("Registro não encontrado.")
        exigir_obra_no_escopo(s, usuario, linha[0])
        return
    if tipo == "contrato_servico":
        c = s.get(ContratoServico, entidade_id)
        if c is None:
            raise ErroNaoEncontrado("Contrato não encontrado.")
        exigir_obra_no_escopo(s, usuario, c.obra_id)
        return
    if tipo == "medicao":
        m = s.get(ContratoMedicao, entidade_id)
        if m is None:
            raise ErroNaoEncontrado("Medição não encontrada.")
        c = s.get(ContratoServico, m.contrato_id)
        if c is None:
            raise ErroNaoEncontrado("Medição não encontrada.")
        exigir_obra_no_escopo(s, usuario, c.obra_id)
        return
    if obras_do_usuario(s, usuario) is not None:
        # perfil preso a obras não alcança cadastro central
        raise ErroNaoEncontrado("Registro não encontrado.")


def exigir_registro_no_escopo(s: Session, usuario: Usuario, tipo: str,
                              registro_id: int) -> None:
    """Escopo de QUALQUER registro que tenha número próprio (22/09/2026).

    Nasceu para o atalho `/erp/ir/<numero>`, que traduz o número que a pessoa
    tem na mão para a tela do registro. Ter a AÇÃO não basta ali: `ver_titulos`
    é de todo mundo, e o que limita cada um é a obra. Sem esta conferência,
    quem mandasse números em sequência descobriria QUAIS existem — e o número
    interno de cada um — sem abrir registro nenhum. É a mesma razão de "fora do
    escopo responde 404, nunca 403".

    Mora aqui, com as irmãs, e não no atalho: escopo é uma regra só, e espalhar
    a decisão é o jeito garantido de um dia as duas divergirem.
    """
    travas = {
        "titulo": exigir_titulo_no_escopo,
        "obra": exigir_obra_no_escopo,
        "empreita": exigir_empreita_no_escopo,
        "locacao": exigir_locacao_no_escopo,
        "despesa_colaborador": exigir_despesa_no_escopo,
        "processo": exigir_processo_no_escopo,
    }
    trava = travas.get((tipo or "").strip())
    if trava is not None:
        trava(s, usuario, registro_id)
        return
    # CADASTRO CENTRAL — insumo, cotação, pedido de compra, pedido de material.
    # Não pertencem a uma obra: quem enxerga por obra não alcança nenhum deles.
    # Mesma leitura do `exigir_entidade_no_escopo`: na dúvida, fecha.
    if obras_do_usuario(s, usuario) is not None:
        raise ErroNaoEncontrado("Registro não encontrado.")


def exigir_despesa_no_escopo(s: Session, usuario: Usuario, despesa_id: int) -> None:
    """Despesa com colaborador pertence a uma obra e segue o escopo dela."""
    from app.apps.erp.db.models.financeiro import DespesaColaborador

    d = s.get(DespesaColaborador, despesa_id)
    if d is None:
        raise ErroNaoEncontrado("Despesa não encontrada.")
    try:
        exigir_obra_no_escopo(s, usuario, d.obra_id)
    except ErroNaoEncontrado:
        raise ErroNaoEncontrado("Despesa não encontrada.")


def exigir_colaborador_no_escopo(s: Session, usuario: Usuario,
                                 colaborador_id: int) -> None:
    """A ficha do colaborador é histórico de pagamento de uma pessoa física:
    fica com quem responde pela obra dela."""
    from app.apps.erp.db.models.cadastros import Colaborador

    c = s.get(Colaborador, colaborador_id)
    if c is None:
        raise ErroNaoEncontrado("Colaborador não encontrado.")
    # ⚑ 24/11/2026: SEM AUTORIA. Colaborador não tem "quem lançou"; com
    # `exigir_obra_no_escopo`, quem enxerga por autoria (o administrativo de
    # obra liberado pelo portal) abria a ficha de QUALQUER pessoa.
    obras = obras_no_pessoal(s, usuario)
    if obras is not None and (c.obra_id is None or int(c.obra_id) not in set(obras)):
        raise ErroNaoEncontrado("Colaborador não encontrado.")


def exigir_empreita_no_escopo(s: Session, usuario: Usuario, contrato_id: int) -> None:
    """Contrato de empreita pertence a uma obra."""
    from app.apps.erp.db.models.financeiro import ContratoServico

    c = s.get(ContratoServico, contrato_id)
    if c is None:
        raise ErroNaoEncontrado("Contrato não encontrado.")
    try:
        exigir_obra_no_escopo(s, usuario, c.obra_id)
    except ErroNaoEncontrado:
        raise ErroNaoEncontrado("Contrato não encontrado.")


def exigir_locacao_no_escopo(s: Session, usuario: Usuario, contrato_id: int) -> None:
    from app.apps.erp.db.models.financeiro import ContratoLocacao

    c = s.get(ContratoLocacao, contrato_id)
    if c is None:
        raise ErroNaoEncontrado("Contrato de locação não encontrado.")
    try:
        exigir_obra_no_escopo(s, usuario, c.obra_id)
    except ErroNaoEncontrado:
        raise ErroNaoEncontrado("Contrato de locação não encontrado.")


def exigir_parcela_locacao_no_escopo(s: Session, usuario: Usuario,
                                     parcela_id: int) -> None:
    """A parcela da locação herda o escopo do contrato dela."""
    from app.apps.erp.db.models.financeiro import LocacaoParcela

    p = s.get(LocacaoParcela, parcela_id)
    if p is None:
        raise ErroNaoEncontrado("Parcela não encontrada.")
    try:
        exigir_locacao_no_escopo(s, usuario, p.contrato_id)
    except ErroNaoEncontrado:
        raise ErroNaoEncontrado("Parcela não encontrada.")


def exigir_anexo_no_escopo(s: Session, usuario: Usuario, anexo_id: int):
    """Anexo herda o escopo da entidade a que está preso.

    Sem isto, os ids são sequenciais e um laço baixa o acervo inteiro.
    """
    from app.apps.erp.db.models.financeiro import Anexo

    a = s.get(Anexo, anexo_id)
    if a is None:
        raise ErroNaoEncontrado("Anexo não encontrado.")
    try:
        exigir_entidade_no_escopo(s, usuario, a.entidade_tipo, a.entidade_id)
    except ErroNaoEncontrado:
        raise ErroNaoEncontrado("Anexo não encontrado.")
    return a


def exigir_pedido_contabilidade_no_escopo(s: Session, usuario: Usuario,
                                          pedido_id: int):
    """O pedido à contabilidade é da OBRA da pessoa — mais o de quem o abriu.

    Quem responde por uma obra acompanha o pedido da gente dela, e é isso que
    acaba com o "e aí, saiu?" por WhatsApp. O que ele NÃO pode é mexer: enviar,
    cobrar e conferir exigem `pedir_contabilidade`, que não alcança a obra.

    Fora do escopo responde "não encontrado", nunca "sem permissão": os números
    são sequenciais (CT-00001…), e dizer "sem permissão" para um que existe
    confirmaria a existência dele.
    """
    from sqlalchemy import text as _text

    linha = s.execute(_text("""
        SELECT c.obra_id, p.aberto_por
          FROM dp_pedidos p
          LEFT JOIN colaboradores c ON c.id = p.colaborador_id
         WHERE p.id = :p"""), {"p": pedido_id}).first()
    if linha is None:
        raise ErroNaoEncontrado("Pedido não encontrado.")
    obra_id, aberto_por = linha[0], linha[1]
    if usuario is not None and aberto_por == usuario.id:
        return
    # 24/11/2026: a regra do Pessoal (ver `obras_no_pessoal`).
    alcance = obras_no_pessoal(s, usuario)
    if alcance is None:
        return
    if obra_id is None or int(obra_id) not in set(alcance):
        raise ErroNaoEncontrado("Pedido não encontrado.")


def exigir_solicitacao_dp_no_escopo(s: Session, usuario: Usuario,
                                    solicitacao_id: int):
    """A solicitação ao DP é da OBRA dela — mais a de quem a abriu.

    A segunda parte não é cortesia: o **pedido de cadastro** não tem obra ligada até
    ser atendido (a pessoa ainda não existe), e sem isso o encarregado que
    pediu não conseguiria acompanhar o próprio pedido.

    Fora do escopo responde "não encontrado", nunca "sem permissão": os números
    são sequenciais (SDP-000001…), e dizer "sem permissão" para um que existe
    confirmaria a existência dele — varrer os números mapearia a fila do DP sem
    abrir um pedido.
    """
    from sqlalchemy import text as _text

    linha = s.execute(_text("""SELECT obra_id, solicitante_id FROM dp_solicitacoes
                                WHERE id = :s"""), {"s": solicitacao_id}).first()
    if linha is None:
        raise ErroNaoEncontrado("Solicitação não encontrada.")
    obra_id, solicitante_id = linha[0], linha[1]
    if usuario is not None and solicitante_id == usuario.id:
        return                      # quem abriu acompanha sempre
    # 24/11/2026: a regra do Pessoal (ver `obras_no_pessoal`).
    alcance = obras_no_pessoal(s, usuario)
    if alcance is None:
        return                      # enxerga todas as obras
    if obra_id is None or int(obra_id) not in set(alcance):
        raise ErroNaoEncontrado("Solicitação não encontrada.")


def exigir_tarefa_no_escopo(s: Session, usuario: Usuario, tarefa_id: int):
    """Trabalho em segundo plano é de quem pediu (migração 055).

    Regra curta de propósito: quem enfileirou vê e mexe no que enfileirou; quem
    já enxerga o sistema inteiro (o mesmo `VE_TUDO` das outras listagens) vê a
    fila inteira, porque é a essas pessoas que se pergunta quando o sistema
    está lento. O que aparece aqui é rótulo e andamento — "importar 37 cards",
    "emitir a nota 412" —, não o conteúdo dos registros; o escopo por obra
    continua valendo lá dentro, quando o trabalho toca em título ou obra.
    """
    from app.apps.erp.db.models.financeiro import Tarefa

    t = s.get(Tarefa, tarefa_id)
    if t is None:
        raise ErroNaoEncontrado("Trabalho não encontrado.")
    if ve_todas_as_obras(usuario) or t.usuario_id == usuario.id:
        return t
    raise ErroNaoEncontrado("Trabalho não encontrado.")


def contexto_permissoes(s: Session, usuario: Usuario) -> dict[str, Any]:
    """O que a tela precisa saber para esconder o que o usuário não pode."""
    obras = obras_do_usuario(s, usuario)
    return {
        "perfil": usuario.perfil.value,
        "perfil_rotulo": ROTULOS.get(usuario.perfil, usuario.perfil.value),
        "pode": {acao: pode(usuario, acao) for acao in PERMISSOES},
        "excecoes": dict(excecoes_do_usuario(usuario)),
        "escopo_obras": obras,
        # ⚠️ `obras is None` quer dizer DUAS coisas — "enxerga todas" e "não
        # filtra por obra, filtra por autoria" —, e a frase antiga desempatava
        # pelo cargo. Com o alcance vindo do cadastro isso passou a mentir:
        # quem só vê os próprios lançamentos lia "todas as obras". Agora quem
        # desempata são as mesmas funções que o SQL usa.
        "escopo_descricao": (
            "todas as obras" if ve_todas_as_obras(usuario)
            else f"{len(obras)} obra(s) designada(s)" if obras
            else "nenhuma obra marcada — peça para marcarem as suas"
            if _ve_por_obra(usuario)
            else "apenas os lançamentos que você fez"),
    }
