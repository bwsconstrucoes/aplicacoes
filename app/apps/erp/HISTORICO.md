# ERP — onde o trabalho está, decisões, incidentes e o que falta

> ## ⚑ 18/11/2026 — ESTE ARQUIVO VIROU O ARQUIVO DO PASSADO
>
> O dono dividiu o chat do ERP em **quatro áreas** (ver `CLAUDE.md`). A partir
> daqui:
>
> | O que você quer | Onde |
> |---|---|
> | **procurar o passado** de qualquer área do ERP | **aqui** — são 12 mil linhas e elas continuam íntegras |
> | **escrever** o que a sua sessão fez | `HISTORICO_PESSOAL.md`, `HISTORICO_SUPRIMENTOS.md`, `HISTORICO_FINANCEIRO.md` ou `HISTORICO_OBRAS.md` |
> | registrar mudança que atravessa DUAS áreas do ERP (permissões, `erp_base.html`, migração em tabela de outra área) | **aqui, além** do histórico da área |
>
> **Este arquivo não foi quebrado, e é decisão com motivo:** repartir doze mil
> linhas de memória por adivinhação perderia contexto, e perder memória é o
> pior estrago possível neste repositório. Vale mais um arquivo grande e
> íntegro que quatro pequenos e mutilados.
>
> ⚠️ Na prática, quase todo o conteúdo daqui é de **Pessoal e DP** — foi onde
> esteve o trabalho de outubro e novembro de 2026.

Este arquivo existe para uma sessão nova (ou uma pessoa nova) pegar o ERP sem
repetir o que já foi discutido e sem repetir o que já deu errado.

- `ROTEIRO.md` é o **backlog**: o que já foi entregue e o que está na fila.
- `CONTEXTO.md` (raiz) §2.1 e §3.8–3.11 explicam **como** o ERP é feito.
- Este aqui diz **em que pé está agora, por que está assim e o que morde**.

Leia os três antes de mexer. Atualize este ao encerrar a sessão.

---



> **23/12/2026 — Portal: área "Solicitações de Pagamento Pipefy" (feito pelo chat do Análise
> de SPs, a pedido do dono — moldura do portal):** nova entrada em `core/portal.py::AREAS`
> (`sps_pipefy`), só tela, com `nova_aba: True` (tratado em `erp_portal.html`: abre numa aba
> nova, o portal fica atrás) e `acao: "ver_erp"`. Leva a `/analisesps/portal`, que reconhece o
> login do ERP pela sessão e mostra as Solicitações do Análise de SPs SÓ PARA CONSULTA, presas
> às SPs em que a pessoa é o "Responsável pelo Registro" (nome normalizado, do usuário ou do
> colaborador ligado). O manual do portal ganhou a parte da área (o PDF não foi regerado).
> Detalhes e decisões: `app/apps/analisesps/HISTORICO.md`, 23/12/2026.

> **20/12/2026 (madrugada) — Financeiro (atravessa áreas):** `erp_base.html` ganhou
> `abrirTituloNaJanela(id)` e o atalho `data-abrir-titulo="N"`: qualquer tela abre a ficha do
> título POR CIMA de si, sem ir para Solicitações (mesmo desenho da ficha da obra, de 08/12).
> `/erp/titulos?titulo=N&embutido=1` serve só a ficha, sem carregar a lista. Ctrl+clique segue
> abrindo em outra aba. Hoje usado na conciliação; calendário, lote, locações e pagamentos ainda
> usam o link antigo (vão para Solicitações) — é trocar o atributo, se o dono quiser.

> **20/12/2026 — Financeiro (atravessa áreas):** migração **154** (`obras_no_financeiro`) e o bloco
> "Obras no financeiro do ERP" em Administração › Configurações › Obras. Marcadas as obras, o Lançar,
> o **portal da obra** e as movimentações só aceitam essas; lista vazia = sem restrição. Detalhes em
> `HISTORICO_FINANCEIRO.md`.

## 21/12/2026 — Migração 155 e o Pipefy completando os títulos (chat ERP · Financeiro)

Tabela nova `pipefy_complemento` (migração **155** — o próximo número livre é 156). Arquivos
compartilhados tocados: `routes.py` (rota `/erp/api/titulos/<id>/completar-pipefy` e
`ref_pipefy` no detalhe do título), `core/comum/trabalhos.py` (tarefa `complemento_pipefy`).
A sincronia do OMIE passa a chamar o complemento no fim de cada rodada. Detalhes em
`HISTORICO_FINANCEIRO.md`.

## 18/12/2026 (tarde) — Migração 153: a linha do extrato deixa de ser "um pagamento só" (chat ERP · Financeiro)

A 153 tira o índice ÚNICO `uq_conciliacao_extrato_vigente` (da 031) e põe um índice comum: uma linha
do extrato pode comprovar vários pagamentos (Pix único de cinco títulos) e se dividir entre
recebimento e movimentação. A corrida entre duas pessoas passou a ser segurada pela trava da conta
bancária (`SELECT … FOR UPDATE` em `contas_bancarias`). Cria também `extrato_arquivos` e
`conciliacao_saldo_inicial`. Cinco rotas novas de conciliação no `routes.py`; o teste da 031 em
`tests/test_concorrencia.py` foi ajustado. Motivo e o resto em `HISTORICO_FINANCEIRO.md`, 18/12/2026
(tarde). **Outra área que concilie à mão** (nenhuma hoje) deve usar `conciliar_manual`, que trava a
conta — inserir em `conciliacoes` direto perdeu a proteção do índice.

## 18/12/2026 — "Abrir" de documento abre na janela, em toda ficha (chat ERP · Financeiro)

`acoesDoDocumento` (no `erp_base.html`) passou a abrir o arquivo na janela (`data-ver-anexo`), com o
botão Baixar dentro dela — a mesma regra de 30/11 ("o arquivo abre no modal"). Vale para a ficha da
SP e para a da obra. Motivo e o resto da entrega (anexos e comprovante da sincronia OMIE) em
`HISTORICO_FINANCEIRO.md`, 18/12/2026.

## 16/12/2026 (tarde) — Solicitações e Lote no jeito do Análise: 3 rotas novas no `routes.py` (chat ERP · Financeiro)

`/erp/api/solicitacoes` (lista filtrada e somada no servidor), `/erp/api/solicitacoes/acao` (Agendado,
Desagendar, Marcar Pago) e `/erp/api/solicitacoes/codigos` (QR/Código). Detalhes e motivos em
`HISTORICO_FINANCEIRO.md`, 16/12/2026 (tarde). O ERP passou a importar `analisesps/pix_brcode.py`.

## 16/12/2026 — Telas do Análise de SPs no ERP, migração 151 (chat ERP · Financeiro)

Atravessa áreas por três pontos: a **migração 151** cria `usuario_preferencias` (filtro e colunas
que cada pessoa deixa numa tela — chave por tela, hoje só "titulos"; serve a qualquer área, via
`core/comum/preferencias.py` e `GET/POST /erp/api/preferencias?chave=`); o **menu do Financeiro**
ganhou Lote, Comprovantes e extrato e Calendário (`MODULOS` no `routes.py`); e a fila de trabalhos
ganhou `avisar_baixas` (`core/comum/trabalhos.py`). Detalhe em `HISTORICO_FINANCEIRO.md`.

## 14/12/2026 — Conta de acerto com o parceiro, migração 149 (chat ERP · Financeiro)

A tabela `contas_bancarias` ganhou `tipo` ('BANCARIA' | 'ACERTO_PARCEIRO') e
`parceiro_fornecedor_id` — **fora do modelo do ORM**, lidas por SQL (`contas.tipos_das_contas`).
Quem lista conta para escolher pode usar `contas.contas_de_acerto(s)` para tirar as de acerto; hoje
só a conciliação tira (a agenda de pagamentos mantém, de propósito). No `routes.py`: `GET
/erp/api/contas/<id>/acerto` e o filtro no painel da conciliação. Detalhe em `HISTORICO_FINANCEIRO.md`.

## 13/12/2026 (noite, 4) — Nada sem centro de custo (chat ERP · Financeiro)

A Conciliação passou a recusar tarifa, rendimento e aporte em obra sem obra, e os formulários
dela ganharam o campo `receber.TIPOS_COM_CENTRO_DE_CUSTO`. A migração 148 ganhou
`sincronia_omie_centro_definido` e `sincronia_omie_contas.obra_padrao_id`. No `routes.py`
(compartilhado): `POST /erp/api/sincronia-omie/centro`, e o GET de `/erp/api/movimentacoes` passou
a devolver as obras. Detalhe em `HISTORICO_FINANCEIRO.md`.

## 13/12/2026 (noite, 3) — Migração 148 e rota de obras da Sincronia OMIE (chat ERP · Financeiro)

Migração `148_sincronia_obras_inteiras.sql` (tabela nova, só da sincronia) e, no `routes.py`
(compartilhado), `POST /erp/api/sincronia-omie/<id>/obras`. A sincronia também passou a gravar
`contas_bancarias.codigo_omie` quando o Financeiro liga uma conta do OMIE a uma do ERP. Detalhe em
`HISTORICO_FINANCEIRO.md`.

## 13/12/2026 (noite, 2) — Rota de diagnóstico da Sincronia OMIE (chat ERP · Financeiro)

`routes.py` (compartilhado) ganhou `GET /erp/api/sincronia-omie/<id>/diagnostico`
(ação `importar`, só leitura). A sincronia passou a contar o pagamento do OMIE uma
vez só, reusando a regra do painel (`painel/sync/fato.py`). Detalhe em
`HISTORICO_FINANCEIRO.md`.

## 13/12/2026 (noite) — Fila de trabalhos não repete erro de dado (chat ERP · Financeiro)

`core/comum/tarefas.py` (comum a todas as áreas): trabalho que falha por erro
de DADO (ErroValidacao, chave duplicada, valor inválido, sessão desfeita) vai
direto para FALHADA, sem as três tentativas — o resultado seria o mesmo. Erro
de rede continua tentando. Também: `pipefy_cards.buscar_cards` busca em lote de
25 (usado pela importação de cards). Detalhe em `HISTORICO_FINANCEIRO.md`.

## 13/12/2026 (tarde) — Botão "Pagamento devolvido" e contas 1.5.01 / 9.3.07 (chat ERP · Financeiro)

Atravessa áreas sem migração: `routes.py` (rota
`POST /erp/api/titulos/<id>/pagamento-devolvido`), `templates/erp_titulos.html`
(o botão), `core/titulos/receber.py` (três tipos novos de movimentação). Detalhe em `HISTORICO_FINANCEIRO.md`, 13/12 tarde.

## 13/12/2026 — Plano financeiro sem "obra × sede" e sugestões na Sincronia OMIE (chat ERP · Financeiro)

Atravessa áreas: **migração 146** (colunas em `sincronia_omie_vinculos` e
`sincronia_omie_depara`, só a Sincronia lê); `routes.py` (prévia do plano,
confirmar sugestões, fila revisar categoria); `templates/erp_config.html`
(a janela de instalar o plano mostra antes quantos títulos cada conta que sai
tem); `core/comum/uso.py`; `core/suprimentos/exemplo.py` ("Material p/ Limpeza"
→ 5.1.05). **`substituir_categoria` agora leva rateio, itens, insumos e
contratos junto** — antes o rateio ficava na conta aposentada. Detalhe em
`HISTORICO_FINANCEIRO.md`, 13/12/2026.

## 10/12/2026 — Configurações ganhou a seção "Etapa em lote" (chat ERP · Pessoal e DP)

Arquivos compartilhados: `erp_config.html` (subaba e cartão novos), `routes.py` (rota `/erp/api/config/etapa-em-lote` e `pagina_config` passando as etapas). Ferramenta de administrador para mudar a etapa de muitas pessoas pelo CPF, sem o processo. Detalhes em `HISTORICO_PESSOAL.md`, 10/12/2026 (4).

## Onde o trabalho está

ERP financeiro em `/erp`, Flask + Postgres no Render, 15 módulos no mesmo
serviço. Contas a pagar completo; Pessoal, Empreitas e Locações em uso;
**Suprimentos construído e nunca operado** — ver `SUPRIMENTOS.md`.

---

## ⚑ PENDENTE AGORA — leia isto antes de qualquer coisa

### ⚑ 12/12/2026 — (chat do Financeiro) SINCRONIA OMIE → ERP; MIGRAÇÃO 145 (registro entre áreas)

- **Migração 145**: `sincronia_omie_contas`, `_depara`, `_vinculos`, `_rodadas`.
- `routes.py`: aba "Sincronia OMIE" no menu Financeiro (ação `importar`) e
  filtro na agenda de pagamentos (título `origem = OMIE_SINCRONIA` fora).
- `core/comum/trabalhos.py`: registra a tarefa `sincronia_omie` e o relógio
  (todo dia às 6h40).
- **Lê (só lê) o schema `painel`** — a cópia do OMIE do Painel. Quem mudar as
  tabelas `painel.titulos`, `rateio`, `movimentos`, `movimentos_sem_titulo`,
  `cat`, `clientes`, `contas_correntes` precisa olhar `core/titulos/sincronia_omie.py`.
Detalhe em `HISTORICO_FINANCEIRO.md`, 12/12/2026.

### ⚑ 24/11/2026 — A TRAVA DA COMPRA POR FORA NASCE LIGADA, E O RECEBIMENTO GRAVA NOTA (registro entre áreas — FINANCEIRO, LEIA)

Duas mudanças do chat de Suprimentos que o **Financeiro** vai sentir:

1. **Toda conta de MATERIAL lançada sem pedido de compra passa a pedir o motivo
   e nasce BLOQUEADA** até alguém dar a ciência (gestor, supervisor, diretor ou
   administrador), em Suprimentos › Painel ou pelo portal. Antes a regra
   existia desligada; decisão do dono: "é pra estar sempre ligada". Vale para o
   que for lançado depois da publicação. Quem chama `/erp/api/lancamento` com
   tipo de material e sem `pedido_compra_id` recebe 409 `precisa_motivo` e tem
   de mandar `motivo_sem_pedido`. O administrador pode mudar em Suprimentos ›
   Painel.
2. **O recebimento de material cria um registro em `documentos_fiscais`**
   (origem `RECEBIMENTO`, situação `DESCONHECIDA`), ligado ao pedido e ao
   título. A tela de Notas vai mostrar essas notas. A mesma nota (emitente +
   número, ou chave) não entra em dois títulos.

### ⚑ 14/12/2026 — O PORTAL TEM UM BLOCO SÓ DE PENDÊNCIAS (registro entre áreas — moldura do portal)

Havia dois: "Esperando por você" (suprimentos e aval, no alto) e "Pendências da
obra" (documentos do DP para assinar e devolver, abaixo dos botões). Nasceram
no mesmo dia, 24/11, em chats diferentes. O dono, depois de eu apontar a
duplicidade: *"junta os dois blocos de pendências do portal num só."*

Ficou **um bloco "Pendências"**, na posição que ele fixou em 24/11 (abaixo dos
botões de solicitação): primeiro as linhas que levam a outra tela, com a
contagem; depois os documentos do DP, recolhidos. O bloco do alto saiu.

**Para as outras áreas:** pendência que se resolve em OUTRA tela entra como
contagem em `core/suprimentos/esperando.py::comigo`; a que se resolve no próprio
portal entra como mais um `<details>` dentro de `#bloco-pendencias`. **Não criar
um terceiro bloco.** Feito pelo chat de Suprimentos.

### ⚑ 24/11/2026 — O PORTAL GANHOU "ESPERANDO POR VOCÊ" — E É DE TODAS AS ÁREAS (registro entre áreas)

Decisão do dono: **o portal é o lugar onde cada pessoa vê o que está pendente
com ela**, de todas as áreas (menos o ponto). Hoje o bloco conta as pendências
de suprimentos e o aval de pagamento. **DP e Financeiro: para a pendência de
vocês aparecer ali, acrescentem uma `linha(...)` em
`core/suprimentos/esperando.py::comigo`** — contagem, texto e link. A rota é
`/erp/api/pendencias-comigo`; a tela (`erp_portal.html`) não precisa mudar.

### ⚑ 24/11/2026 — SUPRIMENTOS MEXEU EM `core/titulos/service.py` (registro entre áreas)

Uma linha, em `criar_titulo`: a exigência de "pedido vinculado" do tipo de
título passou a ser satisfeita também por `pedido_compra_id` (o pedido de
compra do suprimento), e não só pelo campo antigo `pedido_id`. Antes, toda
conta nascida do recebimento de um pedido levava a crítica B1 dizendo que não
tinha pedido. **Para o Financeiro:** a crítica A10 ("exige documento fiscal
vinculado") continua aparecendo nessas contas, mesmo com número de nota e
arquivo anexado — não mexi; é decisão dessa área.

### 07/12/2026 — ⚠️ A `MAIN` ESTÁ VERMELHA NO GITHUB, E NÃO É DE NENHUMA LEVA RECENTE

**Cinco testes falham no GitHub e PASSAM aqui na máquina do chat.** Falharam
igual em `e176d18e` (Análise de SPs), em `836f11d1` (Obras) e no `17a27bbc`
que juntou os dois — ou seja, **já estavam vermelhos antes**. Quem publicar
depois herda o vermelho e não consegue mais distinguir o que quebrou agora;
por isso fica escrito aqui, e não no histórico de uma área só.

São DOIS problemas, de áreas diferentes:

**1. Dois testes procuram um arquivo que só existe na pasta de um chat.**
`tests/test_analisesps_folha_decimo.py` aponta para
`/root/.claude/uploads/…/*.xls` (planilhas do Fortes com dados pessoais, que
de propósito não vão para o repositório). O teste tenta PULAR quando o arquivo
não está lá — mas no GitHub a pasta `/root/.claude` existe e é de outro dono,
então a checagem estoura com "permissão negada" em vez de responder "não
existe". Conserto: uma linha no teste (engolir o erro de permissão como se
fosse arquivo ausente). Área: **Análise de SPs**.

**2. Três testes da CHAVE DE SEGREDOS, e este tem risco de produção.**
`test_chave_de_segredos.py` garante que uma chave colada **com aspas em volta**
ou com lixo no fim continua funcionando. Isso era verdade com a biblioteca
`cryptography` **50**; o GitHub já instala a **51.0.1**, que ficou rígida e
RECUSA. O `requirements.txt` traz `cryptography` **sem versão fixada**, então
o Render pega a 51 na próxima reconstrução do serviço.

⚠️ **Efeito prático:** se o valor de `ERP_CHAVE_SEGREDOS` no Render estiver
com aspas em volta (coisa comum ao copiar e colar), o cofre para de abrir — e
o sintoma é senha de SMTP e token de emissão que não abrem mais. Dá para
conferir sem ver o valor, em **Configurações › Chave de segredos**.

Dois caminhos, e a escolha é do dono: **fixar a versão** da biblioteca no
`requirements.txt` (segura o problema, mas congela correção de segurança) ou
**limpar aspas e lixo antes de usar a chave** (conserto de verdade, e aí o
teste volta a dizer a verdade). O segundo é o recomendado.

### 07/12/2026 — (chat de Obras) ⚠️ `largura` NOS DIÁLOGOS É EM QUARTOS, NÃO EM DOZE AVOS

**Atravessa as quatro áreas: mexe em `erp_base.html`, o ajudante que monta
todo diálogo do ERP.** Relato completo em `HISTORICO_OBRAS.md`; aqui fica o
que morde qualquer tela.

A grade dos diálogos (`.form-grade`) se monta com `auto-fit` de 200px: na
janela de 940px ela cabe em **QUATRO** colunas. Um campo que declara
`largura: 6` ou `largura: 12` **não fica mais largo** — ele OBRIGA a grade a
inventar as colunas que faltam, e as inventadas têm o tamanho do **conteúdo**.

Medido no navegador, na janela "Quem assina o diário desta obra" antes do
conserto: empresa **860px**, responsável técnico **135px**, conselho **55px**
e contratante **1007px** dentro de uma janela de **940** — ou seja, régua de
rolagem na horizontal e campo cortado. Foi assim que o dono encontrou:
*"ficou bem largo (…) está aparecendo bem pequenininho (…) tenho que rolar o
modal."*

**A regra:** `largura` vale **1, 2, 3 ou 4** (um quarto, metade, três quartos,
a linha inteira). Acima de 4, quebra.

⚠️ **ONDE AINDA ESTÁ ERRADO (não foi mexido, é área de outros chats):** 37
campos com largura acima de 4, em `erp_dp_solicitacoes.html` (19),
`erp_colaboradores.html` (6), `erp_acompanhamento.html` (3),
`erp_suprimentos_fornecedores.html` (2), `erp_config.html` (2),
`erp_agenda.html` (2), `erp_dp_contabilidade.html`, `erp_cargos.html` e o
próprio `erp_base.html`. **Quase sempre todos os campos do mesmo diálogo
pedem a MESMA largura, e aí o estrago não aparece** (todos saem com a linha
inteira). A janela só quebra quando MISTURA larguras. Varrer isso depende do
"pode" do dono.

**Novo no ajudante:** `{tipo: "secao", rotulo: "..."}` em `perguntar()` —
título de bloco que ocupa a linha inteira, não tem valor e não viaja de volta.
Serve para separar assuntos dentro de um diálogo longo.

### 27/11/2026 (3) — (chat do DP) ⚠️ SEM PERFIL DE ACESSO, A PESSOA NÃO ENTRA EM NADA

**Atravessa as quatro áreas e muda quem entra no sistema.** Relato completo em
`HISTORICO_PESSOAL.md`, 27/11/2026 (4).

Regra dele, sem meio-termo: *"se o cara não fez o cadastramento, ponto final,
ele não tem absolutamente acesso a nada, ele é apenas um colaborador
cadastrado (…) até então, absolutamente tudo bloqueado."* O cargo antigo
**deixou de conceder acesso**.

| Situação | O que vale |
|---|---|
| tabela de perfis ausente, ou pessoa não encontrada | o cargo — a rede entre publicar e aplicar a migração |
| pessoa existe e **sem perfil** | **nada**, nem o portal |
| ADMIN sem perfil | só entrar, Configurações e Operadores (`PROTEGIDAS_DO_ADMIN`) |

⚠️ **AO PUBLICAR:** quem estiver sem perfil perde o acesso na hora. A lista em
Configurações › Operadores avisa em vermelho quantos são e quem são.

⚠️ **AO ESCREVER TESTE COM BANCO:** não precisa fazer nada — o `conftest.py`
cola um **perfil equivalente ao cargo** em quem for gravado sem perfil
(`perfis_equivalentes_aos_cargos`). Para testar gente SEM perfil, grave o
usuário por **SQL direto**, que passa por fora disso.

⚠️ **APERTO DE ESCOPO NO MESMO DIA:** quem enxerga "só os próprios
lançamentos" abria o detalhe de **qualquer obra**; agora abre só as obras
marcadas no cadastro dela. Obra não tem autor, então o único recorte possível
é a própria obra (`pode_ver_obra`).

### 27/11/2026 (2) — (chat do DP) O CARGO BASE NÃO MANDA MAIS; e a tela de Operadores foi repaginada

**Atravessa as quatro áreas.** Mexe na guarda que roda antes de TODA rota, no
menu, no catálogo de seções e no cadastro do operador — que é o mesmo
formulário usado pela tela de Operadores e pela ficha da pessoa em Pessoal.
Relato completo em `HISTORICO_PESSOAL.md`, 27/11/2026 (2) e (3).

**A mudança de regra**, pedida por ele (*"o cargo base não deveria influenciar
em nada. quem deve mandar é o perfil"*): quem tem **perfil de acesso**
cadastrado tem tudo decidido pelo perfil — inclusive entrar pelo portal ou
pelas telas de dentro. O **cargo** só vale para quem **não tem perfil nenhum**,
e some sozinho quando todos tiverem. "Entrar pelo portal" virou uma **marcação no
perfil** (migração **130**): *"Esta gente trabalha na obra: entra pelo
portal"*. Deduzir pela permissão NÃO serve, e está registrado por quê — o
portal lista colaboradores e abre solicitação ao DP, então quem é da obra
precisa dessas permissões para usá-lo.

⚠️ **MIGRAÇÃO 130 — apertar "Aplicar atualizações do banco" no mesmo momento
da junção.** Enquanto ela não roda, ninguém entra pelo portal.

⚠️ **AO MEXER EM PERMISSÃO, saiba que `so_portal(cargo)` não é mais a
pergunta.** A pergunta é `permissoes.entra_pelo_portal(s, usuario_id, cargo)`.

**A repaginação** (mesmo dia, pedido dele): o cadastro do operador virou quatro
abas (Quem é · O que faz · Onde faz · Limites), passou a mostrar **"o que esta
pessoa vê quando entra"**, e o cadastro de perfil passou a ser agrupado **pelo
menu do ERP**, com o nome das telas que cada marcação abre, níveis em botão
colorido e "o módulo todo" em um clique.

**Arquivos compartilhados mexidos:** `routes.py`, `core/auth/permissoes.py`,
`core/auth/secoes.py`, `templates/erp_config.html`,
`templates/erp_operador_form.html`, `static/erp.css`.

### 27/11/2026 — (chat do DP) AUTORIZAÇÃO: a tela passa a abrir para quem tem o trabalho dela

**Atravessa as quatro áreas — está aqui por isso.** Mexe em
`core/auth/permissoes.py` (a `ACOES_IMPLICADAS`), que decide quem entra em
toda tela do ERP. O relato completo, com os números e o que ficou de fora,
está em `HISTORICO_PESSOAL.md`, 27/11/2026.

**O defeito:** **8 telas não abriam para quem tinha justamente o trabalho
delas**, por **17 marcações** diferentes — quem podia "Cadastrar e editar
colaboradores" não abria Pessoal; quem podia "Fechar e reabrir o mês do ponto"
não abria o Ponto. Sem erro na tela: a área não existia no menu.

**A causa:** há três caminhos que concedem ação, e só um passa pela seção. O
**perfil cadastrado** sempre deu o "só olhar" junto com o "olhar e mexer"
(`secoes.acoes_do_nivel`) — nunca teve o furo. O **cargo em código** e a
**marcação por pessoa** entregam ação solta, e a tabela de implicações estava
escrita à mão desde 13/09/2026, com 17 pares esquecidos.

**O conserto:** a tabela nasce do **catálogo de seções** — toda ação do "olhar
e mexer" implica o "só olhar" da mesma seção. Seção nova entra certa sozinha.
Ninguém ganha verbo novo; desmarcar à mão continua fechando (teste próprio).
Efeito nos cargos: gestor e supervisor de obra passam a ver Suprimentos ›
Pedidos; os outros nove não mudam.

⚠️ **Ao criar seção nova em `core/auth/secoes.py`**, ponha a ação de entrada da
tela no `ler` dela. O teste `test_toda_aba_do_menu_tem_secao_que_a_abre` cobra
isso, e é o que garante que o dono consiga montar o perfil pela tela, sem
código.

**Pendente, e é decisão dele:** o "método mais simples" que ele pediu para a
tela de perfis. Levantamento feito: **59 telas no menu, 28 ações de entrada**
(marcar uma seção do Ponto abre as 15 telas do Ponto) e **8 das 39 seções não
abrem tela nenhuma** — são permissões dentro da tela, e na tela de cadastro
parecem área. Três saídas propostas; nada feito.
### ⚑ 02/12/2026 — (chat da Mensageria) MIGRAÇÃO 135, encaminhamento de comprovantes (registro entre áreas)

A 135 cria duas tabelas no schema `mensageria` (`comprovante_destinos` e
`comprovante_copias`) e não mexe em nada do ERP. Elas leem `public.obras` e
`public.colaboradores` (chave estrangeira para o colaborador, com apagar em
cascata). Detalhe em `app/apps/mensageria/HISTORICO.md`, 02/12/2026.

### ⚑ 27/11/2026 (2) — (chat do Financeiro) ASSINATURA DE CONTRATO À DISTÂNCIA; MIGRAÇÃO 132 (registro entre áreas)

- **Migração 132** (`contrato_documentos`, `contrato_assinaturas`): só tabelas novas.
- **Mensageria:** tipo novo `erp.contrato_assinatura` (WhatsApp) em
  `app/apps/mensageria/core.py`; `tests/test_mensageria.py` sabe dele.
- **Cinco rotas públicas novas** (`/erp/assinar/<token>…`): quem assina é de
  fora e não tem login. `tests/test_permissoes_rotas.py` lista as cinco com o
  motivo.
- `api_aprovar_empreita`: contrato com documento gerado vai para
  `AGUARDANDO_ASSINATURA` no aval (não vigente) e os links saem.
Detalhe em `HISTORICO_FINANCEIRO.md`, 27/11/2026 (2).

### ⚑ 27/11/2026 — (chat do Financeiro) O PORTAL GANHOU A ÁREA FINANCEIRO; `_gravar_lancamento` (registro entre áreas)

- `core/portal.py` (`AREAS`): "Pagamentos" virou **"Financeiro"**, área-tela
  (`/erp/portal/financeiro`), aberta só para quem `portal_financeiro.liberado()`
  deixa — hoje só o ADMIN; para os outros aparece fechada como antes. Manual do
  portal atualizado (a parte 5).
- `routes.py`: o corpo de `api_criar_titulo` virou `_gravar_lancamento`, usado
  pela tela Lançar E pelo portal. Ele confere os campos pelo catálogo
  (`core/titulos/pleitos.py`) e, para quem é da obra, a obra do rateio contra o
  alcance. As rotas de prestação, empreitas (POST) e medição também conferem
  pelo catálogo — **o período da medição passou a ser obrigatório** no ERP.
- `core/titulos/empreita.listar`: quem é da obra vê só os contratos das obras
  dele (via `obras_de_registro_sem_autor`).
- `core/documentos/armazenamento.CATEGORIAS`: + FATURA e RECIBO.
Detalhe em `HISTORICO_FINANCEIRO.md`, 27/11/2026.

### 30/11/2026 — (chat do DP) `erp_base.html`: arquivo abre numa janela por cima (`data-ver-anexo`)

`verArquivoNaJanela(anexoId, nome)` e um ouvinte global: qualquer link com
`data-ver-anexo="<id>"` (e `data-nome`) em qualquer tela abre o arquivo numa
janela, com "Baixar", sem fechar a janela de baixo. Pedido dele: *"o correto é
que ele abra no modal."* Outras áreas podem usar. E no portal (moldura de
"A devolver"), a obra passou a ver e baixar o arquivo que o DP mandou.
Detalhe em `HISTORICO_PESSOAL.md`, 30/11/2026.

### 26/11/2026 (3) — (chat do DP) Relógio na fila de trabalhos (`core/comum/tarefas.py`)

`tarefas.registrar_relogio(f)`: a linha de fundo chama `f` uma vez por minuto,
para rotinas com hora marcada — elas só enfileiram. Primeiro uso: a caixa do
DP de hora em hora fora das batidas do ponto. Regra do dono para TODAS as
áreas: rotina pesada se abstém das batidas (7h, 12h, 13h, 16h, 17h) — ver
`agente_dp.em_janela_de_batida`. Detalhe em `HISTORICO_PESSOAL.md` (12).

### 26/11/2026 (2) — (chat do DP) `erp_base.html`: "Processando…" em todo botão, e o diário do agente

Todo clique que chama o servidor (`api()`) desativa o botão, põe ⏳ e mostra
"Processando…" no alto até a resposta — vale para as quatro áreas. E três
funções novas compartilhadas: `blocoDoQueVoltou`, `desenharAcoesDoAgente` e
`ligarRevisaoDoAgente` (usadas pelo DP). Sem migração de outra área; a 129 é
do DP. Detalhe em `HISTORICO_PESSOAL.md`, 26/11/2026 (10) e (11).

### 26/11/2026 — (chat do DP) O modal-ponte da pessoa atravessa o ERP inteiro

`abrirPessoa` em `erp_base.html`, ação nova `abrir_pessoa` (permissoes.py,
secoes.py — seção Colaboradores), rota `/erp/api/pessoa/<id>/ambiente`, e as
portas de pessoa de Arquivo, Cargos, Títulos, Férias, Regras do DP, Pedidos ao
DP e Configurações › Operadores passam por ele. Detalhe completo em
`HISTORICO_PESSOAL.md`, 26/11/2026 (4).

### ⚑ 25/11/2026 — ACESSO AO PORTAL: SÓ O ADMINISTRADOR LIBERA; MIGRAÇÃO 128 (registro entre áreas)

`liberar_acesso_portal` virou só do ADMIN; `ver_pedidos_de_acesso` (ADMIN e
DP) para ver a fila. Seção `pes_acesso_portal` com LER e EDITAR; migração 128
desce o perfil "Departamento pessoal" para LER. A fila com os botões mora em
Configurações › Operadores; tela de início com cartão para quem libera;
aviso por Telegram/WhatsApp aos ADMIN pelo tipo novo `erp.acesso_portal` da
mensageria. Detalhe em `HISTORICO_PESSOAL.md`, 25/11 (2).

### ⚑ 24/11/2026 — `erp_base.html`: TODA LISTA DE CAIXINHAS LONGA GANHA BUSCA (registro entre áreas)

`aplicarBuscaEmCaixinhas`: `.filtro-opcoes` com mais de 12 itens ganha o campo
de filtro sozinha, em todas as telas do ERP, como já acontecia com `<select>`.
Respeita quem já tem busca própria (campo de busca logo antes ou dentro) e
`data-sem-busca`. Marcado nunca some ao filtrar. Telas de todas as áreas
ganham isso nos filtros laterais longos. Detalhe em `HISTORICO_PESSOAL.md`.

### ⚑ 24/11/2026 — QUEM É DA OBRA SÓ TEM O PORTAL (registro entre áreas — vale para TODOS os módulos)

Decisão do dono: o pessoal da obra usa só o portal, em tudo; o escritório usa o
ERP. `permissoes.PERFIS_SO_PORTAL` (hoje só ADMINISTRATIVO_OBRA) + o
`_guarda_permissao` em `routes.py`: tela do ERP leva ao portal, exceto o
diário, a folha do diário e o anexo (`TELAS_DE_QUEM_E_DA_OBRA`). `pode_ver_obra`
para esse perfil usa as obras dele. Testes ajustados que diziam o contrário:
homologação (títulos, lançar, DC), escopo (administrativo abria qualquer
obra), diário (dono sem obra) e a marcação por pessoa (passou a usar LANÇADOR).
Na tela de Operadores (Configurações), a lista de obras passou a aparecer
também para quem está em "só os lançamentos" (antes sumia), e "Cargo (herança)"
virou "Cargo base". **Quem cria tela nova para a obra:** ela tem de morar em `/erp/portal…` ou
entrar em `TELAS_DE_QUEM_E_DA_OBRA`. Detalhe em `HISTORICO_PESSOAL.md`, 24/11.

### ⚑ 24/11/2026 — PESSOAL: `obras_no_pessoal` em `permissoes.py`, e a MESMA FALHA EM OUTRAS ÁREAS (registro entre áreas)

`obras_do_usuario` devolve "sem filtro" para quem enxerga por AUTORIA. Onde o
registro não tem autor (colaborador, solicitação), isso entregava a empresa
inteira ao administrativo de obra. O Pessoal e o portal passaram a usar
`obras_no_pessoal` (todas para quem vê tudo ou atende o DP; as obras da
pessoa para os demais). **Áreas que ainda usam `obras_do_usuario` em registro
possivelmente sem autor, a conferir por quem cuida delas:** Arquivo, Diário de
obra (usado pelo portal), Suprimentos, lista de obras, agenda, notas e a lista
de despesas com colaborador. Detalhe em `HISTORICO_PESSOAL.md`, 24/11/2026.
Mexi num teste de Obras (`tests/test_diario_de_obra.py::test_o_portal_recebe_
o_rotulo_da_obra_pronto`): ele montava um administrativo SEM obra e esperava
que o portal mostrasse todas — era o vazamento tomado por regra. Agora o
administrativo é ligado à obra do teste e só ela aparece.

### ⚑ 23/11/2026 — O PORTAL DA OBRA FOI REARRUMADO, PELO CHAT DE SUPRIMENTOS (registro entre áreas)

Pedido do dono, olhando o portal. Mexe em `templates/erp_portal.html` e
`core/portal.py`, que são do **Pessoal e DP** — quem abrir aquele chat precisa
saber:

- **"Pessoal e DP" virou "Colaboradores"** na porta do portal. Ele: *"vamos
  chamar de colaboradores, fica melhor."* Só o nome da área; a chave
  (`pessoal`) e os tipos não mudaram.
- **Os avisos desceram e ficaram recolhidos.** "Contratos de experiência
  terminando" e "Férias da equipe" ficavam no alto, abertos, e com muita gente
  empurravam as solicitações para fora da tela. Ele: *"está muito grande a
  informação (...) e estando em cima você se perde no portal."* Agora há um
  bloco **"Avisos da equipe"** DEPOIS de "O que você já pediu", cada aviso só
  com o título e a quantidade; toca e abre. **"Para o colaborador assinar" e
  "Documentos a devolver" continuam no alto** — têm prazo e pedem ação.
  ESCOLHA MINHA; ele só falou do aviso de experiência.
- **A área de material chama "Suprimentos" e está FECHADA na porta**, como
  Pagamentos. Ele: *"manter desativado por enquanto."* A tela
  `/erp/portal/material` continua existindo e respondendo (o ERP manda para
  ela em "Receber e lançar a nota"). Para reabrir: em `AREAS`, `pronta: True`,
  `so_tela: True`, `tela` e `acao: "receber_material"` — está escrito lá.

### ⚑ 23/11/2026 — PESSOAL CONSERTOU O CPF NA TELA DE OPERADORES (registro entre áreas)

A edição de operador (`/erp/api/usuarios/<id>`, Configurações › Operadores)
ignorava o CPF — só o cadastro novo gravava, embora o campo aparecesse aberto.
Agora grava (vazio não apaga; inválido recusa). E salvar um operador mostra a
situação do convite. E `core/auth/permissoes.py` (`_obras_designadas`): o
alcance de quem enxerga por obra passa a incluir a obra onde o cadastro ligado
ao operador bate ponto (`colaborador_obra_atual`) — vale para TODAS as áreas
que recortam por obra. Detalhe em `HISTORICO_PESSOAL.md`, 23/11 (8).

### ⚑ 23/11/2026 — MENSAGERIA MEXEU NO `erp_base.html` E NA TRAVA DE DESLIGADOS (registro entre áreas)

O bloco `mensagensDaPessoa` (a aba "Telegram e mensagens" da ficha, usada pelo
Pessoal e pelo ponto) passou a mostrar SEMPRE o ID do Telegram e ganhou o
"trocar/informar" (nova `trocarIdDoTelegram`, só para `configurar_mensagens`).
E `telegram_cadastro.desligado_da_empresa` passou a tratar como NÃO ativa quem
tem data de saída vencida mesmo com a caixinha ATIVO — fechava um buraco da
janela antes da virada do dia (o teste da virada, do DP, é o que pega isso).
Detalhe em `app/apps/mensageria/HISTORICO.md`, 23/11.

### ⚑ 23/11/2026 — PESSOAL MEXEU NO E-MAIL COMUM (registro entre áreas)

`core/comum/email.py` ganhou `guardar_nos_enviados=False` em `enviar` e a
função `guardar_copia_nos_enviados`: depois de entregar, grava a mesma
mensagem na pasta de enviados da conta por IMAP (só se a caixa configurada em
`email_entrada` for a MESMA conta; Gmail e Outlook/365 já guardam sozinhos e
são pulados). **Só o pedido à contabilidade liga isso** — a cotação de
Suprimentos continua igual (o padrão é desligado). E `email_entrada` passou a
ignorar mensagem cujo Message-ID é de um envio do próprio ERP, para a cópia
nunca ser lida como resposta. Detalhe em `HISTORICO_PESSOAL.md`, 23/11 (7).

### ⚑ 22/11/2026 — SUPRIMENTOS: AÇÃO E SEÇÃO NOVAS DE PERMISSÃO, E A ROTA DE MOVER ITEM (registro entre áreas)

Detalhe em `HISTORICO_SUPRIMENTOS.md`, 22/11 (5ª rodada).
- `core/auth/permissoes.py`: ação `liberar_solicitacao` (admin, diretor, gestor
  e supervisor de obra). `core/auth/secoes.py`: seção `sup_liberar`. A
  migração 124 a inclui nos quatro perfis prontos.
- `db/models/cadastros.py`: `SuprimentoItem` ganhou `liberacao`,
  `liberado_por`, `liberado_em`. **Coluna nova em modelo: sem a migração 124
  aplicada, toda consulta a `suprimento_itens` falha.**
- A rota `/erp/api/suprimentos/itens/<id>/situacao` passou de `ver_suprimentos`
  para `comprar`.
- `autorizar_compra_fora_do_fluxo` passou a incluir gestor e supervisor de obra.
- `PedidoCompra` ganhou `justificativa_sem_cotacao` (migração 124).

### ⚑ 21/11/2026 (noite) — SUPRIMENTOS: A NOTA NÃO ENTRA SOLTA, E O E-MAIL PODE SER FORMATADO (registro entre áreas)

Detalhe em `HISTORICO_SUPRIMENTOS.md`, 21/11 (4ª rodada). O que encosta nas
outras áreas:

- **Financeiro — `api_criar_titulo` (`routes.py`) e `erp_lancar.html`.** Ao
  lançar um título de fornecedor que tem **material recebido e ainda sem
  conta**, o servidor responde **409 `escolher_pedido`** com a lista dos
  pedidos; a tela pergunta de qual é. A pessoa escolhe, ou declara que não é de
  nenhum (`nao_e_de_pedido: true` no envio; evento
  `NOTA_DECLARADA_SEM_PEDIDO`). A procura roda dentro de um ponto de retorno:
  se o suprimento não estiver em uso ou a consulta falhar, o lançamento segue
  como sempre. **Quem chama a rota por fora da tela e bate nesse 409 precisa
  mandar `pedido_compra_id` ou `nao_e_de_pedido`.**
- **`core/comum/email.py`** — `enviar` e `_montar` aceitam `corpo_html`
  (opcional). Sem ele, nada muda. Com ele, a mensagem leva texto puro E a
  versão formatada. Qualquer área pode usar.
- **Rota de recebimento sozinho** (`/pedidos/<id>/recebimento`, POST) passou a
  recusar quem tem a ação `lancar` — esses recebem e lançam juntos.

### ⚑ 20/11/2026 (noite) — SUPRIMENTOS MEXEU NO FINANCEIRO E NO PORTAL (registro entre áreas)

Pedido do dono: a conta a pagar da compra nasce do RECEBIMENTO. Para isso:

- **`templates/erp_lancar.html`** ganhou `?pedido_compra=N&recebimento=M`: a
  tela abre pré-preenchida pelo pedido (`preencherDoPedido`). Sem o parâmetro,
  nada muda. Com ele, a leitura do documento não sobrescreve o rateio por obra.
- **`api_criar_titulo`** (routes.py): se o corpo traz `pedido_compra_id`, depois
  de `criar_titulo` chama `suprimentos.lancamento.vincular` na MESMA transação.
- **Migração 121** — tabela `pedido_titulos` (título × pedido de compra).
- **`core/portal.py`**: a área "suprimentos" abriu como tela
  (`/erp/portal/material`), exigindo `receber_material`.
- **`static/erp.css`**: bloco novo no fim (mapa em planilha, `dialog.largo`).

- **21/11:** a tela de Lançar também pergunta "é deste pedido?" ao escolher um
  credor que tem pedido de compra com conta a lançar (não bloqueia), e traz
  sozinha os documentos anexados no recebimento.

- **21/11 (2ª rodada):** crítica nova **S1** em `core/titulos/analise.py`
  (material sem pedido de compra) — só age com a chave ligada em Suprimentos ›
  Painel, e nasce DESLIGADA. `api_criar_titulo` chama `fora_do_fluxo.conferir`
  e responde 409 `precisa_motivo` quando falta o motivo. **Migração 122.**
  `core/comum/email.py` ganhou `corpo_registrado` (opcional). Ação nova
  `autorizar_compra_fora_do_fluxo`, dentro da seção `sup_autorizar`. A obra
  passou a lançar título pelo portal (`/receber-e-lancar`), pelo mesmo
  `criar_titulo`. Página nova `/erp/assinatura` (de qualquer operador).

Detalhe e motivos em `HISTORICO_SUPRIMENTOS.md`, 3ª rodada e 21/11.

### ⚑ 20/11/2026 — nota para as OUTRAS ÁREAS, vinda de Suprimentos (registro entre áreas)

A **migração 120** (`pedido_entregas` + índices) é de Suprimentos, mas cria um
índice em `titulos (documento_fiscal_id)`. Ação nova **`receber_material`** em
`permissoes.py` (obra + quem compra), posta dentro da seção `sup_solicitar`
em `secoes.py` (quem pede material é quem recebe — nenhum perfil gravado muda).
Três abas novas no menu de Suprimentos (`routes.py`). Para o **Financeiro**:
existe agora **Suprimentos › Projeção de pagamentos**, que mostra o que as
compras ainda vão virar de conta a pagar — ela LÊ `titulos`, `parcelas` e
`documentos_fiscais`, não grava nada. Um título lançado com a nota vinculada
a um pedido passa a ter mais um leitor. Detalhe em `HISTORICO_SUPRIMENTOS.md`.

### ⚑ 19/11/2026 — nota para o FINANCEIRO, vinda do DP (registro entre áreas)

A migração **114** (`dp_desligamento_passos`) é do DP, mas **aponta para
`titulos`**: o processo do desligamento liga a SP da rescisão e a da multa do
FGTS ao pedido, e se cumpre quando o lançamento fica **PAGO**. O DP só LÊ o
lançamento (número da SP e situação) — não cria, não aprova, não paga.
Consequência para quem mexe no Financeiro: um lançamento ESTORNADO ou
CANCELADO faz o passo voltar a pedir SP; e o status `PAGO` passou a ter um
leitor a mais. Detalhe em `HISTORICO_PESSOAL.md`, 19/11/2026.

### ⚑ 18/11/2026 — AFASTAMENTO COM TIPO E RETORNO CONFERIDO (ENTREGUE)

Pergunta dele: *"Colaborador estava afastado e vai retornar ao trabalho. O que
deve ser exigido dele e o que o sistema deve pedir pra travar o simples
retorno?"* — e, no mesmo dia, as respostas que fecharam o desenho.

**O QUE EXISTIA ANTES:** "Afastado" era uma etapa do quadro e NADA MAIS — sem
tipo, sem data de início, sem previsão de volta, sem documento. Voltar era
arrastar o cartão para "Concluído": a situação voltava para ATIVO sozinha, a
pessoa voltava a bater ponto, e nenhuma pergunta era feita. Ficar 10 dias por
atestado e 8 meses por acidente de trabalho eram indistinguíveis.

**AS DECISÕES DELE, que estão no código e não se perguntam de novo:**

| Pergunta | Resposta dele |
|---|---|
| quais afastamentos acontecem na BWS | atestado longo, auxílio-doença do INSS, acidente de trabalho e licença-maternidade — *"sim, temos esses"* |
| há acidente de trabalho em aberto | *"sim, mas a contabilidade conta, mas é interessante termos a informação também"* → o sistema GUARDA e MOSTRA; não se arvora a ser a fonte oficial |
| ASO de retorno trava ou avisa | ***"acho que tem que travar."*** ⚠️ É DIFERENTE da decisão de 10/11 sobre o ASO de ADMISSÃO (*"não vamos colocar ele como obrigatório ainda"*), e **não é contradição**: no retorno o exame é exigido por lei ANTES de a pessoa trabalhar, e pode voltar "apto com restrição" |
| quem move o cartão | *"o DP vai fazer isso depois que alimentar com as informações pertinentes para o retorno"* |

**COMO FICOU:** migração 111 (`colaborador_afastamentos`, um aberto por pessoa
por índice único parcial) + `core/cadastros/afastamentos.py` com os tipos em
CÓDIGO (as regras de cada um são LEI, não preferência da empresa — ao contrário
das licenças do ponto, que são tabela porque a convenção pode dar mais dias).

A trava mora em `pessoas.mover_etapa`, **não na tela**, porque o quadro arrasta
cartão direto e trava de tela o arrasto contorna: entrar em "Afastado" exige o
afastamento registrado; sair exige o retorno tratado. **Desligar continua
livre** — há desligamento que cabe na estabilidade (pedido da pessoa, justa
causa), e a estabilidade é AVISO no diálogo de desligar.

⚠️ **A ORDEM DAS DUAS TRAVAS FOI ACHADA POR UM TESTE:** a do afastamento vem
ANTES da de concluir. Quem está afastado e é de carteira caía primeiro em
"falta o pedido de Assinatura de CTPS" — frase verdadeira e inútil, porque o
caminho dessa pessoa não é concluir, é registrar o retorno.

**O exame que vale é NOVO:** o ASO aceito é o emitido (ou arquivado) a partir
do início do afastamento. O da admissão está arquivado desde sempre, e aceitá-lo
faria a trava passar sem ninguém examinar ninguém.

**O passado não ficou preso:** quem já estava em "Afastado" entrou com tipo
`NAO_INFORMADO` (o único que não exige exame) e a data da última mudança de
etapa. O DP diz a natureza na hora do retorno, e só então a trava tem o que
conferir.

**Achado de passagem, e consertado:** a rotina `vigia` do agente **ANUNCIAVA na
tela** que analisava "ASO e NR vencendo" e o código não consultava nem um nem
outro. O `arquivo.service.vencendo()` que resolve já existia; faltava chamar.
Agora o vigia também avisa da volta que está chegando sem o exame — e há teste
comparando a FRASE da rotina com o CÓDIGO dela, para não voltar a mentir.

**Exercitado no navegador de ponta a ponta** (é o que achou todo defeito
silencioso desta base): afastar, a recusa do arrasto no quadro, a volta recusada
sem ASO, a volta aceita com ASO novo, a estabilidade no cartão e o aviso dela no
diálogo de desligar.

**O que NÃO foi feito, e está em `PERGUNTAS.md`:** o resultado do ASO ("apto" /
"apto com restrição") não é campo — ⚠️ **é a falta mais séria, porque em obra é
segurança**; a data de cessação do benefício do INSS não é guardada; e não
existe template de contabilidade de retorno (o eSocial tem evento e prazo).

⚑ **E A PONTE MAIS BARATA, achada ao conferir o ponto e NÃO construída:** o
ponto já tem `core/afastamento_longo.py` — desde 15/11/2026, atestados que
somam mais de 15 dias em 60 **abrem sozinhos um pedido de AFASTAMENTO esperando
o DP** (decisão dele: *"acima de 15 dias, o sistema abre sozinho"*, porque
*"é justamente aí que escapa"*). Ou seja: o ponto já DETECTA o afastamento do
INSS e já põe na mão do DP.

O que falta é uma linha de ligação: quando o DP aprova essa ocorrência no
ponto, abrir o afastamento no ERP com tipo INSS e as datas que o ponto já tem.
Hoje o DP aprova no ponto e tem de registrar de novo no ERP — duas digitações
do mesmo fato, e a segunda é a que alguém esquece.

⚠️ **Não foi feito porque é obra em DUAS áreas** (ponto e ERP), e as áreas
passaram a ser chats diferentes em 18/11. Quem for fazer: a ligação é no
sentido PONTO → ERP, chamando `afastamentos.abrir`, e tem de ser idempotente
(aprovar duas vezes não pode abrir dois afastamentos — o índice único parcial
já recusaria, então o cuidado é na mensagem).

---

### ⚑ 18/11/2026 — UMA CONTA DE E-MAIL POR ÁREA DA EMPRESA (ENTREGUE)

Pergunta dele: *"A empresa tem áreas diferentes. O que eu vou encaminhar a
partir do DP é uma coisa, é um e-mail. O que eu vou encaminhar a partir do
suprimento é outro e-mail. E a parte de sistema (…) é outro e-mail. E eu acho
que a gente não está tendo essa diferenciação."*

**ELE ESTAVA CERTO, e não era hipótese — estava em produção.** Os eixos eram
EMPRESA (CNPJ) e SISTEMA, e a ÁREA não era eixo nenhum: **a cotação ao
fornecedor e o pedido à contabilidade saíam do mesmo endereço**, e a resposta
dos dois voltava para a mesma caixa — a caixa que o agente do DP lê para casar
resposta com pedido.

**O DESENHO, com as palavras dele:**

| Área | Conta | Mudou? |
|---|---|---|
| **Suprimento** | uma **por empresa** (CNPJ), no cadastro de Empresas | **nada** — *"suprimento é um e-mail por empresa"*, e era o que já havia. A cotação é documento comercial de um CNPJ |
| **DP** | **uma só**, geral, com a caixa de entrada ao lado | **novo** — *"o DP, por enquanto, eu quero um e-mail geral"*; *"eu tenho que associar a caixa própria, configurar isso no próprio DP"* |
| **Sistema** | **uma só**, geral | nada — *"sistema um e-mail geral"*, e era o que já havia |

⚠️ **ELE CORRIGIU UMA LEITURA MINHA:** eu havia proposto "suprimento por área E
por empresa" como se fossem dois eixos. Ele: *"Suprimento é uma área. Uma área
da empresa."* O desenho é o mesmo; a explicação estava errada.

**COMO FICOU:** `core/comum/email_sistema.py` deixou de ser "o e-mail do
sistema" e passou a servir **uma conta por área** (`AREAS`), reusando o que já
fazia para uma: `parametros`, senha cifrada, e um objeto que o `email.py` manda
sem saber a diferença. **Área nova é uma linha, não um módulo.**

⚑ **AS CHAVES DO SISTEMA CONTINUAM `email_sistema_*`** — nada a migrar, e a
conta que já está configurada em produção continua valendo. Trocar o prefixo
por elegância faria o ERP esquecer a conta e o convite parar de sair sem
ninguém relacionar. Há teste disso.

⚑ **A VOLTA PARA A CONTA DA EMPRESA FICOU:** enquanto a conta do DP não
estiver configurada, o pedido à contabilidade sai como saía. Sem isso, publicar
deixaria o DP sem conseguir enviar até alguém preencher uma tela nova — e
ninguém avisaria. A tela diz isso em letras.

**Rota própria, e não um `area` na rota do sistema:** a conta do SISTEMA é do
administrador (`configurar`); a do DP é de quem opera o DP
(`pedir_contabilidade`). Uma rota com duas alçadas por dentro faria a
declaração de permissão mentir — regra do `CLAUDE.md`. A **caixa de entrada**
também passou de `configurar` para `pedir_contabilidade`: ela já era a caixa do
DP na prática, e o DP dependia do administrador para configurá-la.

**A conta de saída e a caixa de entrada ficam LADO A LADO** na mesma tela
(Pessoal › Contabilidade › Caixa de entrada), e a de saída avisa para usar o
mesmo endereço: mandar de um e esperar resposta em outro é o jeito de a
resposta nunca casar com o pedido.

**O que falta decidir com ele:** se cada área ganha caixa de entrada própria
(hoje só o DP tem caixa; o suprimento manda e não lê resposta automática).

### ⚑ 18/11/2026 — LIBERAÇÃO DE ACESSO AO PORTAL: falta UMA decisão dele (quem libera)

Ele perguntou: *"a liberação para o acesso ao portal já tá tudo ok? me orienta
como é."* O fluxo está de pé e foi conferido no código de ponta a ponta. Duas
coisas travam o uso, e a primeira é decisão DELE:

1. **Só ADMIN libera.** `"gerir_usuarios": {P.ADMIN}` em `permissoes.py`. O DP
   enxerga a fila? Não: o cartão da fila só aparece para quem tem
   `gerir_usuarios`. Resultado prático: **hoje só ele próprio consegue
   liberar acesso ao portal**. A pergunta em aberto é se `DEPARTAMENTO_PESSOAL`
   deve ganhar essa alçada — e isto não se muda sem o "pode" dele, porque
   liberar acesso é criar operador do sistema.
2. **O convite precisa da conta de e-mail do sistema** (Configurações ›
   E-mail do sistema). Sem ela, o convite não sai por e-mail — mas o LINK
   agora sempre volta na tela, para entregar por WhatsApp (conserto do mesmo
   dia, abaixo).

**O caminho, para quem nunca viu:** a pessoa, no celular DELA (nunca no
aparelho da obra), entra no ponto com CPF e PIN → menu → "Pedir acesso ao
portal" → informa o e-mail dela. O pedido cai na fila
(`portal_pedidos_de_acesso`, migração 108). Na tela ERP › Pessoal, um cartão
azul no topo lista quem pediu → "Liberar e convidar" cria o acesso como
**administrativo de obra** (abre pedidos da obra; não vê salário nem documento
de ninguém), liga a obra em que a pessoa bate ponto, e manda o convite para ela
escolher a própria senha. "Recusar" pede o motivo, e o motivo volta para o
celular dela.

⚠️ **Migração 108 precisa estar aplicada.** Sem ela o ponto não quebra (mostra
"ainda não disponível"), mas a fila não existe.

### ⚑ 18/11/2026 — o convite que liberava acesso e não deixava ninguém entrar (CONSERTADO)

Achado conferindo o fluxo acima. Sem conta de e-mail configurada,
`convites.enviar` devolvia cedo com `link: ""`. Efeito: a liberação
**acontecia** (operador criado, tela dizia que deu certo) e **ninguém tinha
como entrar** — nem a pessoa, que não recebia nada, nem quem liberou, que não
tinha link para entregar. O mesmo código já fazia a coisa certa dez linhas
abaixo, para o caso do servidor de e-mail fora do ar.

Agora o convite nasce ANTES de tentar o envio, o link sempre volta com o motivo
do não-envio escrito, e a fila do portal mostra o link (a ficha da pessoa já
mostrava). Dois casos com banco de verdade em
`tests/test_pedido_de_acesso_ao_portal_banco.py`: o link volta, e ele funciona
de verdade (serve uma vez, não serve duas).

### ⚑ 18/11/2026 — "AS REGRAS JÁ DEFINIDAS NÃO DEVERIAM SUMIR?" — deveriam, e a culpa era de um desenho meu

Ele, depois de adotar as regras e medir de novo:

> *"Quando eu coloco medir de novo, as regras anteriormente definidas não
> deveriam sumir?"*

**Deveriam.** A tela continuava oferecendo o que ele já tinha respondido — que é
a irritação que este arquivo descreve em três lugares.

#### A causa: a MESMA decisão guardada em três lugares

| Onde eu havia implementado | O que a comparação olhava |
|---|---|
| `OBRIGATORIOS_*`, no cadastro | ❌ não olhava |
| as regras de "não exibir", escritas à mão DENTRO da tela | ❌ não olhava |
| `obrigatorios_se` do formulário do portal | ✅ só este |

Ou seja: eu adotava a regra num lugar e a medição conferia em outro. **Não era
um esquecimento — era um desenho que garantia a divergência.**

#### O conserto: uma declaração por tipo de regra, três leitores

- **`CAMPOS_SO_SE`** (novo) declara "este campo só aparece quando…". Dela leem:
  `o_que_falta` (não cobra campo que a tela não mostra), a tela do cadastro
  (esconde), e a comparação da medição (tira da lista dele).
- A tela **deixou de ter a regra escrita à mão**: ela recebe o mapa do servidor
  e aplica para todo campo declarado. Acrescentar a próxima regra é **uma linha**
  em `pessoas.py`, não três edições espalhadas.

⚠️ **Campo oculto não é campo removido:** continua no documento, só não aparece.
A gravação manda o que está na tela, e remover deixaria o valor antigo intacto
no banco quando a pessoa mudasse de vínculo.

#### ⚠️ Duas assimetrias que só apareceram dirigindo a tela

1. **A mesma regra, perguntada por dois nomes.** A tabela declara "PIS é de
   quem tem CTPS" (por VÍNCULO) e a medição também pergunta por CONTRATO ("PIS
   para CLT tempo determinado?"). São a mesma coisa, mas a comparação por chave
   não via — e ele veria **cinco linhas pendentes de decisões já tomadas**.
   Resolvido com `vinculo_pelo_contrato`, nos dois ramos (obrigatório e não
   exibir).
2. **A medição propôs o oposto de uma decisão dele.** "Não exibir Valor da
   diária para CTPS" — e ele decidiu em **10/11/2026** que *"quem tem carteira
   pode ser pago por dia"*. A diária está vazia em 100% dos CTPS porque é rara,
   não porque é proibida: é o mesmo caso do "valor do mês" que ele recusou.
   **Registrei em `RECUSADAS` citando a decisão dele**, para a tela não oferecer
   o contrário do que ele já disse. ⚠️ Se eu li errado, é tirar as três linhas.

#### O efeito, medido na tela

Com 90 cadastros de amostra: **de 40 propostas misturadas para 7 a decidir**, 35
em "já faz" e 2 em "já decididas por você". As 7 que sobraram são de uma família
só — PIS e CTPS não se aplicam a prestador, e a diária é obrigatória para ele.


### ⚑ 18/11/2026 — CARGO + CONVENÇÃO PREENCHE CATEGORIA, PISO E CBO

Ele: *"No Pipefy eu tenho uma base de dados onde vinculo cargo, convenção,
categoria e salário. Qual sua sugestão pra fazermos aqui também? Preciso de
algo simples de construir. A ideia é que uma vez que o DP preencher a
convenção, o salário e a categoria já ficariam preenchidos, e o CBO."*

#### ⚠️ A BASE JÁ EXISTIA — e é a planilha DELE, importada

Antes de sugerir qualquer coisa, procurei. `cargo_convencao` é exatamente a
tabela "Cargo e Convenção" do Pipefy, importada em 05/11/2026: **63 cargos, 13
convenções, 135 cruzamentos**, com categoria, piso, CBO e **histórico de
dissídio**. A tela existe em Configurações › Cargos e convenções, com importação
que simula antes de gravar.

**Faltava um pedaço só: a tela de cadastro não olhava a base.** Terceira vez na
semana que o diagnóstico é "está construído e inalcançável" — ver a nota de
17/11 sobre procurar antes de concluir que falta.

#### O que foi feito

Escolhido o cargo e a convenção, a ficha mostra **categoria, CBO, piso e
diária** daquela combinação, e preenche o salário e a categoria. Combinação que
não está na base diz isso, com o caminho para cadastrá-la — e o cadastro segue.

**Custo:** a base chega **UMA vez** quando o formulário abre (135 linhas) e fica
em memória. Trocar de cargo ou de convenção não custa ida nenhuma ao banco.
Pedir por combinação custaria uma chamada por clique.

⚠️ **A rota é `/erp/api/cargos` e não a de opções**, de propósito: a de opções é
aberta a quem tem `ver_pessoal` (supervisor de obra, parceiro) e vem SEM o piso.
Mandar a tabela salarial da empresa por ali seria vazá-la — e há teste disso.

#### ⚠️ SALÁRIO E CATEGORIA SE COMPORTAM DIFERENTE, e isso só apareceu na tela

- **Salário é NEGOCIADO.** Ganhar mais que o piso é normal e legítimo. Então ele
  é preenchido quando está vazio e **nunca sobrescrito**: havendo valor
  diferente, a tela mostra os dois e oferece "usar o piso". Trocar em silêncio
  um salário digitado é dinheiro mudando sem ninguém ver, e *"por que ela ganha
  mais que o piso"* é pergunta de auditoria e de sindicato.
- **Categoria NÃO é negociada.** É o que a convenção diz sobre aquele cargo.
  Dirigindo a tela vi que trocar a convenção deixava "PROFISSIONAL" numa
  combinação cuja categoria é "OPERARIO QUALIFICADO" — respeitar o que estava
  ali era guardar dado errado. Ela acompanha o par, e a tela diz que mudou.

#### ⚠️ EU ESTAVA ERRADO SOBRE `convencao_categoria`

Em 17/11 propus **tirar** essa coluna, por achar que era cópia da importação.
Era eu que não sabia para que servia. Ela ganhou campo agora, e fica gravada na
pessoa **de propósito**: a base muda (dissídio, reenquadramento), e a categoria
que valeu quando a pessoa foi admitida é a que a folha daquele mês usou. Ler da
base hoje reescreveria o passado — é o mesmo motivo de o histórico de piso
existir.

**Sobra uma só das duas que eu propus tirar: `regime`**, que continua parecendo
o vínculo com outro nome. Essa pergunta segue aberta.


### ⚑ 18/11/2026 — A TRILHA DO CADASTRO, A JANELA QUE NÃO FECHA MAIS, E AS CONDICIONAIS DECIDIDAS

#### 1. ⚠️ "Alterei um campo e não aconteceu" — a trilha estava furada

Ele: *"Combinamos de toda alteração no cadastro ser registrada. Alterei um
campo e não aconteceu. TUDO precisa estar registrado no histórico. Houve uma
mudança no campo nome, precisa registrar quem e quando e o valor de antes e o
atual."*

**Eram DUAS falhas somadas, e é por isso que ninguém tinha notado:**

1. **O que se gravava era quase nada.** O evento "ALTERADO" guardava o nome
   NOVO e um retrato de **três** campos (cargo, salário, obra) — numa tabela de
   oitenta colunas. Trocar o nome gravava o nome novo e **nenhum valor de
   antes**: o registro existia e não respondia à pergunta dele.
2. **E não havia onde ver.** A aba "Histórico" da ficha mostra vínculos e
   alterações salariais, que são outra coisa. O evento não aparecia em tela
   nenhuma.

**Agora:** retrato de TODAS as colunas antes, retrato depois, e a diferença vai
para a trilha **campo por campo**, com rótulo em português, quem e quando. A
ficha mostra numa tabela em "Histórico › Alterações no cadastro".

⚠️ **Por que o retrato é de todas as colunas:** lista escolhida à mão foi
exatamente o que falhou. Há teste exigindo que toda coluna do cadastro tenha
rótulo em português — sem ele a trilha diria "aux_alimentacao".

⚠️ **O que a trilha NÃO faz:** gravação sem mudança nenhuma não vira linha
(abrir e fechar o formulário encheria o histórico de "alterado" sem nada
alterado), e os carimbos do banco ficam fora. E as alterações **anteriores a
18/11/2026** aparecem dizendo que o sistema ainda não guardava campo por campo
— melhor que linha vazia, porque quem procura entende por que não acha.

#### 2. ⚠️ A janela de trás fechava — e eu havia consertado o caminho ERRADO

Ele, **pela segunda vez**: *"Já havia combinado que eu não estou conseguindo
navegar no cadastro do colaborador. Se eu entro na tela principal do cadastro e
clico no botão Editar o cadastro completo, a tela principal fecha e não consigo
voltar pra ela. Não pode fechar a tela principal pra abrir o modal seguinte."*

Em 17/11 ele disse o mesmo e eu resolvi **a ficha do ERP** (`VOLTAR_PARA_FICHA`,
que reabre a ficha ao fechar o formulário). Mas o caminho que ele usa é **a
janela da pessoa que vem do ponto** (`dlg-unica`), e o código a **fechava de
propósito** antes de abrir o formulário. Fechada, ela não volta por nada — o
`VOLTAR_PARA_FICHA` não a conhece.

**A lição, e ela vale além deste caso:** quando ele repete uma reclamação,
a primeira coisa a conferir é se o conserto anterior pegou o caminho que ELE
percorre. Dois caminhos levam à mesma tela, e eu consertei o que eu usava para
testar.

Agora as duas janelas **empilham**: o formulário nasce por cima, e fechá-lo
revela a pessoa ainda aberta. Se algo foi gravado, a de trás recarrega — senão
mostraria o cadastro velho, que é pior que fechar: ninguém desconfia de uma
tela que está ali. Virou varredura em `test_telas_javascript.py`.

#### 3. As condicionais que o Pipefy não exporta — medidas e DECIDIDAS

Ele rodou a medição nos **660 cadastros** e revisou a lista inteira. O detalhe
de cada regra adotada e recusada está em `PLACAR_DO_DP.md` §5. O que importa
aqui:

- **A tabela de "o que falta para admitir" deixou de ser lista única** e passou
  a ser `OBRIGATORIOS_SEMPRE` + `OBRIGATORIOS_POR_VINCULO` +
  `OBRIGATORIOS_POR_CONTRATO` + `NAO_SE_COBRA`. Lista única não tem onde
  guardar "este campo é só de quem é PJ".
- **O salário passou a ser só de quem tem CTPS** (vazio em 97,3% dos 222
  prestadores). Antes o sistema dizia "falta salário" para todo prestador.
- **Razão social (PJ) e CNPJ (PJ) só aparecem no contrato PJ** — decisão DELE,
  porque a medição viu 10 PJ em 660 e ficou calada. É o caso que mostra para
  que serve o ❓ do placar.

**⚠️ A LIÇÃO QUE MUDA A MEDIÇÃO: "quase nunca" não é "nunca".** Ele recusou
seis propostas de esconder campo, e nas duas famílias pelo mesmo motivo: o
campo é **raro**, não inaplicável. Mensalista de carteira existe (4 em 413);
prestador com ajuda de alimentação existe (1 a 3). Esconder tiraria da tela o
único jeito de registrar esses casos. As recusas estão em `RECUSADAS`, e a tela
**não volta a oferecê-las**.

#### 4. Um defeito meu na própria tela de regras

Ela dizia **"409 discordante(s)"** e listava **4 nomes**. Eu contava sempre os
vazios; numa proposta de "não exibir", o discordante é quem TEM o campo. Ele
leu o número errado e teve de entender sozinho. **Número errado numa tela que
existe para ele confiar em números é o pior lugar possível para um descuido.**
Preso em teste que compara a conta com a lista.

#### ⚠️ O que a medição achou e NÃO é regra: cadastros incompletos em produção

Os discordantes se repetem: **cinco pessoas aparecem em quatro listas
diferentes** e **oito a dez estão sem convenção**. Não são exceções — são
cadastros pela metade, hoje. Convenção faltando é o que a conferência da folha
usa. Os nomes estão na tela, não aqui: é dado pessoal.


### ⚑ 17/11/2026 — O MÉTODO: por que ele estava corrigindo minúcia a minúcia

**A pergunta dele, e é a mais importante do dia:**

> *"Talvez eu não esteja utilizando a melhor estratégia (…) a gente está
> ficando muitos vazios. (…) Eu quero um agente. Eu precisaria de algo pensante
> também, não para ficar cada mínimo detalhe para eu decidir ou corrigir. Eu
> estou tendo que corrigir minúcia a minúcia, porque nada está ficando 100%. E
> está muito desgastante, cansativo e demorado. Eu estou fazendo errado do jeito
> que a gente está fazendo aqui. Tem um método melhor?"*

**A causa, medida e não opinada.** A especificação do Pipefy existe neste
repositório desde 04/11/2026 — `DE_PARA_PIPEFY_DP.md`, a exportação dos dois
pipes pelo GraphQL, com os campos e as fases. O ERP tem 13 dos tipos de pedido.
**E nada, em lugar nenhum, comparava os dois.**

Consequência exata: **o único detector de vão era ele abrir uma tela e sentir
falta.** Um por um, operando, na pior hora. Não era falta de análise nem de
chat — era falta de um *placar*.

#### O que foi feito: `PLACAR_DO_DP.md` + `tests/test_placar_do_dp.py`

Uma linha por coisa que o Pipefy faz, e **um veredito** em cada:
✅ está no ERP · 🔀 está em OUTRO lugar do ERP (de propósito) · ❌ falta ·
⚰️ morre com o Pipefy · ❓ precisa da resposta dele.

**O primeiro placar, medido hoje — 51 itens:**

| | |
|---|---|
| ✅ no ERP | 26 |
| 🔀 em outro lugar (ponto, contabilidade, DC) | 11 |
| ❌ faltam | 6 |
| ⚰️ morrem com o Pipefy | 2 |
| ❓ esperando resposta dele | 7 |

Os **6 que faltam** são de uma família só: 2ª via de cartão (Somapay e vale
transporte) e crachá — cada um aparecendo duas vezes no Pipe, com dois nomes.

O teste recusa **três silêncios**: item do de-para sem linha no placar, linha
sem veredito, e placar dizendo ❌ para o que o ERP já tem. E imprime a conta em
cada rodada da suíte, para o vão deixar de ser sensação e passar a ser número.

⚠️ **O placar não exige que tudo esteja pronto** — ❌ e ⚰️ são vereditos
legítimos. O que ele proíbe é o vão que ninguém mapeou.

#### O que o placar AINDA não mede, e como fechar

A exportação de 04/11 trouxe **campos e fases**, não **automações**. Então
ninguém conferiu: os disparos de e-mail por fase, as condicionais de campo, as
transições automáticas, as 20 opções de "Motivo" do ajuste de ponto e quem era
responsável por cada fase.

**O caminho é o mesmo que já funcionou:** pedir ao Pipefy a exportação das
automações, como foi feito com os campos. É uma coisa que ele faz uma vez e que
cala dezenas de perguntas — e é a diferença entre a próxima sessão trabalhar
sozinha ou devolver minúcia para ele decidir.

#### A mudança de método, escrita para valer nas próximas sessões

1. **Antes de concluir que algo não existe neste ERP, PROCURE.** A chance de
   estar construído e inalcançável é maior que a de não existir. Aconteceu duas
   vezes hoje: a etapa com regra desde 05/11 e sem botão até 17/11, e os
   pedidos à contabilidade inteiros numa tela que ele não achou.
2. **Entregar o PROCEDIMENTO, não a peça nomeada.** Ao mexer em X, perguntar:
   o que alguém faz antes e depois de X, e isso está alcançável? Era o que
   faltava quando a situação saiu do cadastro sem a etapa fechar o laço.
3. **Juntar as decisões dele em UMA passada**, com recomendação em cada, em vez
   de uma pergunta por detalhe. O placar é o formato disso.
4. **Tela se confere no navegador.** Os três defeitos silenciosos de hoje
   (contadores zerados, movimentação morta, recado atrás da janela) não
   apareceram em teste nenhum — apareceram dirigindo a tela.


### ⚑ 17/11/2026 (noite) — O AMBIENTE DA PESSOA, AS DEMANDAS DENTRO DELE, E A TRAVA DE CONCLUIR

**Esta entrada começa com a cobrança dele, porque ela é o conteúdo:**

> *"Embora eu já tenha discutido muito, você não está absorvendo por completo
> as informações e não está visualizando dessa forma como a coisa tem que ser
> feita. Está ficando sempre de forma muito superficial e eu estou tendo que
> fazer muita complementação. Desde manhã cedo nisso aqui, a gente avançou, na
> minha opinião, muito pouco."*

E a pergunta dele que revelou o problema de verdade:

> *"Nós temos lá os templates de requisições que a gente vai fazer à
> contabilidade. E como é que a gente vai disparar isso? Porque eu não vi nada,
> nenhum botão, nenhuma função que me permita fazer isso. Estou com um cadastro
> novo, já olhei, está tudo ok, vou mandar para admissão na contabilidade. E
> aí? Eu faço o que para isso acontecer?"*

#### ⚠️ A DESCOBERTA QUE MUDA O DIAGNÓSTICO: o motor existia inteiro

Antes de responder, li o código de ponta a ponta. **Tudo o que ele descreveu
como ausente estava construído e alcançável:**

| O que ele pediu | Onde já estava |
|---|---|
| modelos de requisição à contabilidade | `core/contabilidade.py`: 7 modelos (CTPS, alteração de cargo, férias, dependente, cônjuge, desligamento, cancelamento) |
| campos obrigatórios por modelo | `o_que_falta_para_pedir` — o pedido não sai sem o que o outro lado precisa |
| disparo de e-mail | `enviar`, pela conta da empresa, com o texto GUARDADO (não recalculado) |
| prazo e cobrança | prazo em dias úteis, nº de cobranças, intervalo, escalada |
| conferir o retorno | `receber` + `_comparar` campo a campo contra o cadastro; divergência não fecha |
| as demandas da obra ao DP | `core/pessoal_solicitacoes.py`: 13 tipos, e `atender` faz o efeito no cadastro NA MESMA TRANSAÇÃO |
| a bifurcação do cadastro | `caminho_depois_da_conferencia`: CTPS → contabilidade, PJ → contrato, prestador → concluído |
| as telas | `ERP › DP › Solicitações` e `ERP › DP › Contabilidade`, com "+ Pedido", enviar, cobrar, receber, concluir |

**Então o diagnóstico não é "falta funcionalidade" — é "falta no lugar onde ele
olha".** Estava tudo numa tela à parte, onde se escolhe a pessoa de novo. De
dentro do cadastro dela, não havia caminho nenhum. Ele disse melhor do que eu:
*"às vezes eu estou olhando uma determinada pessoa e eu não preciso sair para
ir para outra tela, para pesquisar o nome dela de novo. Dentro do ambiente dela
eu já vejo tudo."*

⚠️ **Para a próxima sessão, isto é o que importa:** antes de concluir que algo
não existe neste ERP, PROCURE. A chance de estar construído e inalcançável é
maior que a de não existir. Foi o mesmo padrão da etapa sem botão (05/11 → 17/11).

#### O que foi entregue

**1. O AMBIENTE DA PESSOA — três áreas** (desenho dele). A ficha única tinha
NOVE abas numa fileira, com "Cadastro" e "Configuração do ponto" lado a lado
sendo coisas de mundos diferentes. Agora a fileira de cima diz o ASSUNTO —
**👤 Cadastro pessoal · 🕐 Ponto · 💬 Mensagens** — e a de baixo, o que ver
dentro dele. Nenhum painel mudou, nenhuma permissão mudou: mudou o agrupamento.
Vive em `ponto/templates/ponto/gestao.html` (a ficha única é de lá).

**2. ARQUIVOS VIROU ABA do cadastro** (*"era melhor que tivesse uma outra aba
dessas, arquivos, aí você clicar e uma tabelinha listando toda a documentação
que já foi feito o upload"*). Mesma lista e mesma área de jogar documento que
já existiam — estavam em outra janela, atrás de um botão.

**3. DEMANDAS VIROU ABA do cadastro** — e é a resposta à cobrança dele:
   · os **pedidos à contabilidade** desta pessoa, com situação, prazo, atraso e
     o documento que fecha cada um;
   · os **pedidos que a obra fez ao DP** sobre ela;
   · **"📨 Mandar para a contabilidade…"**, que lista só os modelos que PODEM
     sair com o cadastro como está, e mostra os outros com o que falta em cada
     um — antes de escolher, não depois de recusar;
   · dentro do pedido: o **texto que vai** para a contabilidade, a trilha, e os
     botões que a situação permite (enviar · cobrar · recebi · concluir ·
     aceitar divergência · cancelar).
   Chama as MESMAS rotas da tela de Contabilidade. Não é um segundo jeito de
   pedir, e a tela antiga continua servindo ao que ela é boa: a fila do dia
   inteiro, de todo mundo, com os atrasados em cima.

**4. ⚠️ A TRAVA DE CONCLUIR — e eu causei a falta dela hoje de manhã.**

Ele: *"eu pego aquele cadastro, eu simplesmente concluo ele, jogo para
concluído. Se for uma pessoa que é CLT, fica errado. E aí, tem trava para
isso?"*

Não tinha, e o motivo é meu: de manhã ele pediu que mover de etapa fosse
simples e ganhasse quadro, e **eu tirei a lista de saltos proibidos INTEIRA.**
Li "simples" como "sem trava", e não é a mesma coisa.

A correção não é devolver a lista antiga (ela travava gesto que não precisa de
trava, e isso ensina a contornar). É **uma trava, estreita**: ela não protege a
ordem das etapas, protege a frase **"este cadastro está pronto"**. Recusa
concluir quando:
  · há **pedido à contabilidade em aberto** (qualquer vínculo) — concluir com
    pedido de pé é perder o rastro do que a contabilidade ainda deve;
  · é **CTPS sem o pedido de Assinatura de CTPS concluído** — o caso dele;
  · é **prestador PJ sem o contrato arquivado**.

E **ela diz o que destrava**, com o caminho ("é na aba Demandas do cadastro").
Trava que só recusa ensina a contornar. Se o registro foi feito por fora do
sistema, o caminho é abrir o pedido e concluí-lo com o motivo — fica registrado
que foi por fora, em vez de o cadastro mentir.

Mover entre as outras etapas continua **livre**, como ele pediu de manhã.

#### Três defeitos achados dirigindo a tela (nenhum apareceu em teste)

1. **Recado atrás da janela.** A trava recusava certo, com o recado certo — e
   **o recado não aparecia**: ia para `#mensagem`, que fica na lista, atrás da
   janela do cadastro (e no cadastro aberto dentro do ponto a lista nem é
   desenhada). Para quem usa é o pior desfecho: aperta o botão, nada acontece,
   nenhum erro. Virou o ajudante `recado()` e um teste de varredura.
2. **Campo só de leitura quebrava o diálogo.** O `perguntar()` ganhou campo de
   leitura (para MOSTRAR o texto do e-mail antes de perguntar), e a coleta dos
   campos fazia `els(...).value` num campo que não tem input → a janela ficava
   aberta e o botão não fazia nada, sem erro na tela.
3. **Minha própria promessa no comentário.** Eu havia escrito que a tela
   mostraria o que falta ANTES de escolher o modelo — e o código não fazia. O
   servidor recusava depois. Hoje os modelos já chegam com o que falta nesta
   pessoa, na mesma resposta que a tela já pedia.

#### As abas do cadastro passaram a ter NOME, não número

Eram `0,1,2,3,4,else`, e o botão Salvar aparecia com `ABA_FICHA <= 3`.
Acrescentar aba no meio **renumerava todas em silêncio**. Com duas abas novas
entrando, era defeito marcado para acontecer.

#### O que NÃO foi feito, e fica para ele decidir

- **As demandas do DP ainda abrem na tela de Solicitações** (em outra aba), não
  dentro da aba Demandas. Atender um pedido é um formulário com os campos do
  tipo, e trazê-lo para dentro é trabalho próprio.
- **As etapas por tipo de demanda** que ele descreveu (*"encaminhar para
  coletar assinatura"*, *"aguardando retorno da documentação"*) existem HOJE
  como situação do PEDIDO (rascunho → enviado → cobrado → respondido →
  divergente → concluído), não como etapas do cadastro. Pode ser que ele queira
  as duas coisas; é decisão dele.
- **A saúde do código** está medida na resposta a ele (ver abaixo), com números.


### ⚑ 17/11/2026 — NO DIA DA SAÍDA, TUDO CAI SOZINHO (a outra metade do aviso prévio)

Depois de o conserto do aviso prévio (logo abaixo) parar de desligar na hora
quem tem saída marcada para o futuro, ficou a pergunta: **quem corta no dia?**
Perguntei a ele, com as duas opções, e a resposta foi:

> *"Não, o ideal é cortar tudo, porque aí corre o risco de a gente esquecer.
> Então, se ela precisar de um contracheque, alguma coisa, ela solicita ao DP e
> o DP manda."*

**O que faltava:** o PONTO se resolvia sozinho (compara a data com hoje), mas
três coisas leem a CAIXINHA `situacao`, e nada a virava quando o dia chegava —
o **login no ERP e no portal**, as **mensagens da empresa** e as **listas do
Pessoal**.

#### A virada do dia (`core/cadastros/desligamentos_do_dia.py`)

Uma vez por dia, na **primeira requisição do ERP**: quem tem data de saída
anterior a hoje e ainda está ativo passa a DESLIGADO, a etapa vai para
"Desligado" e **o login da pessoa é desativado**. Com isso **todo leitor acerta
— inclusive os que ninguém lembrou de conferir**, porque o dado gravado volta a
dizer a verdade em vez de cada tela ter de recalcular.

Não há cron neste serviço, e não ter dependência externa é vantagem: nada para
configurar, nada para quebrar em silêncio. É o mesmo desenho da rotina do dia
do ponto. Depois da primeira vez do dia, é a comparação de uma variável — **sem
nenhuma ida ao banco**, que é por que `precisa_rodar()` existe.

**⚠️ A ORDEM DO GANCHO É PARTE DO CONSERTO.** Ele está pendurado ANTES da
guarda de permissão. Então, mesmo que a primeira pessoa a tocar o ERP no dia
seja justamente quem saiu, **a própria requisição dela desliga o cadastro e a
guarda a recusa em seguida** — nenhuma última entrada. Pendurado depois da
guarda, ela entraria uma vez. Tem teste prendendo isso.

**⚠️ ISTO NÃO É O AGENTE DE DP DESLIGANDO NINGUÉM.** A regra nº 1 do agente
(`AGENTE_DP.md` §5) é "não desliga". Aqui não há decisão: **uma pessoa do DP já
registrou o desligamento, com data.** A rotina cumpre, no dia, o que foi
autorizado antes — como um boleto agendado não é o banco decidindo pagar.

#### Dois consertos que vieram com isso

- **A sessão aberta agora cai.** `usuarios.ativo` era conferido **só no
  login**: quem já estava com a tela aberta continuava trabalhando depois de o
  acesso ser cortado. Vale para o desligamento E para o bloqueio feito à mão
  pelo DP. A conferência é a MESMA consulta por SQL direto de `_perfil_bruto`,
  sem ORM e sem coluna de migração nova — essa função roda antes de toda rota,
  e carregar o `Usuario` ali é o impasse circular de 02/09/2026.
- **A janela da manhã, na mensageria.** O resumo por WhatsApp é disparado pela
  **rotina do ponto** (primeira batida depois das 6h), quase sempre ANTES de
  alguém do escritório abrir o ERP — e nessa janela a caixinha ainda diz ATIVO.
  Então `desligado_da_empresa` passou a barrar também por **data de saída
  vencida**. Registrado em `mensageria/HISTORICO.md`.

#### O que NÃO desliga, e ele perguntou exatamente isto

**"Último dia trabalhado" e "aviso prévio" não cortam nada.** São informação
para a rescisão (vão para o pedido na contabilidade e para a conferência da
folha). **Quem decide é a DATA DE SAÍDA, e só ela.** Tem teste com esse nome.

Cadastro com etapa "Cancelado" também não é tocado: é cadastro que nunca virou
gente na empresa.

#### O que fica de pé para ele decidir

Reativar quem foi desligado pela virada é **um clique do DP** no cadastro. Não
há aviso automático para o DP de "estas pessoas saíram hoje" — a lista está na
trilha de cada pessoa (ação DESLIGADO, com `por` = "a virada do dia"), não numa
tela. Se ele quiser esse aviso, é trabalho novo.

**Teste:** `tests/test_virada_do_dia_dos_desligamentos_banco.py`, com Postgres
de verdade — os cinco casos, a trilha, a idempotência, a ordem do gancho, a
sessão que cai e a janela da manhã.


### ⚠️ 17/11/2026 — AVISO PRÉVIO VIRAVA DESLIGAMENTO: o pior defeito do dia

**Ele achou na tela, horas depois de ligar o cadastro do ERP como base do
ponto:** *"pessoas que estavam com último dia trabalhado mesmo depois de hoje e
estavam na fase Solicitações DP, quando ativei o cadastro do ERP foram
considerados desligados. Não sei se todos, mas aconteceu."*

**O estrago é o pior que este sistema sabe fazer: gente cumprindo aviso prévio
parou de conseguir bater ponto.** Quem cumpre aviso prévio trabalha, e a
jornada dela é **registro legal do REP-P** — dia sem batida é buraco na prova
da jornada, e não se conserta depois. Pelo mesmo erro essa gente também **saía
da folha** (`para_folha` descartava quem tinha data de saída, mesmo futura) e
**perdia o acesso ao sistema** no ato.

#### A causa, e ela estava escrita em quatro lugares

Cada um escrevia "DESLIGADO" ao ver que **EXISTIA** uma data de saída, **sem
olhar se ela já tinha chegado**. Uma saída marcada para a semana que vem valia
como saída de ontem:

| Onde | O que fazia |
|---|---|
| `importadores/planilha_dp.py` | fase ≠ "Cadastro Concluído" + data de saída → `situacao = DESLIGADO`. **Foi por aqui que a maioria passou** |
| `cadastros/pessoas.py` › `salvar` | `if c.demissao and situacao == ATIVO: DESLIGADO` |
| `pessoal.py` › `salvar_colaborador` | a mesma linha |
| `arquivo/preenchimento.py` | a mesma linha, ao ler o termo de rescisão |
| `cadastros/pessoas.py` › `desligar` | desligava na hora, com data futura ou não |

E uma quinta régua, diferente das outras: o `cpf` que procura readmissão
comparava `<= hoje`. **Cinco lugares, três réguas.**

#### Por que só apareceu quando a base do ponto virou o ERP

Porque o ponto tinha duas respostas para a mesma pergunta:

| Base do ponto | Como ele decidia "está desligado?" |
|---|---|
| Planilha (Registro de Colaboradores) | **perguntava a data**: `r.data_saida < hoje` |
| Cadastro do ERP | **acreditava na caixinha**: `c.situacao` |

A caixinha estava errada desde a importação. Trocar a base não causou o
defeito — **tornou visível** um dado errado que já estava gravado.

#### O conserto, em três camadas (e nenhuma precisa dele)

1. **Uma régua só:** `pessoas.ja_saiu(demissao)` — e ela é a MESMA do ponto:
   `<` hoje, porque **a pessoa trabalha o último dia**. Saída marcada para hoje
   bate ponto hoje. Os cinco lugares passaram a usá-la.
2. **O ponto pergunta a data nas DUAS bases** (`ponto/core/cadastros.py`,
   `_SITUACAO_DO_ERP`). Isto tem três efeitos que valem mais que o conserto:
   quem está em aviso prévio **volta a bater hoje, sem mexer em dado nenhum**;
   no dia da saída a pessoa sai do ponto **sozinha**, sem ninguém apertar nada
   e sem depender de rotina rodando na hora certa; e o bloqueio automático do
   celular passa a cair no dia certo.
3. **Migração 109** arruma a coluna de quem já estava marcado errado — porque o
   ERP também lê `situacao` nas listas do Pessoal e na folha, e lá não há CASE
   nenhum. Devolve à ativa quem tem saída marcada para hoje ou depois, tira
   quem está trabalhando da coluna "Desligado" do quadro (vai para
   "Solicitações", que é o trabalho pendente que ela é), e **deixa rastro de
   cada pessoa** em `eventos`, ação `SITUACAO_CORRIGIDA`.

**`desligar` com data futura passou a AGENDAR:** grava as datas, mantém a
pessoa ativa, não move a etapa (o cadastro dela é trabalho pendente do DP) e
**não corta o acesso** — quem cumpre aviso prévio ainda precisa do portal e do
"Meu ponto".

#### ⚠️ O que a migração pode trazer de volta sem dever, e ele precisa saber

Alguém que **realmente saiu** e cuja data de saída foi **digitada errada**
(2027 em vez de 2026) volta para a ativa. Isso é erro de cadastro, e aqui ele
passa de invisível a visível: a pessoa reaparece nas listas e no ponto. O
rastro de cada mudança está em `eventos`. Não há como eu contar daqui quantos
são — a conta tem de ser feita no banco de verdade.

#### Dois defeitos achados de passagem, junto

- **Voltar para a ativa jogava a pessoa numa etapa que a tela não mostra.** Era
  `EM_CONFERENCIA`, e essa etapa saiu de circulação hoje (migração 107,
  "Conferência" fundida na "Inicial"): não tem coluna no quadro. Quem voltasse
  à ativa **desaparecia da fila do DP**. Agora vai para "Inicial".
- **A regra da data não valia para cadastro NOVO.** `(c.situacao or "")` em vez
  de `(c.situacao or "ATIVO")`: num cadastro novo a situação ainda é nula em
  memória, a comparação dava falso, e alguém já desligado entrava pela
  importação com a caixinha em ATIVO.

**Presos em teste:** `tests/test_saida_agendada_nao_desliga.py` (a régua, a
folha, o `desligar`, a etapa viva, a importação, e uma guarda que recusa o
sexto lugar comparando data à mão) e
`tests/test_aviso_previo_no_ponto_banco.py` (o ponto com Postgres de verdade,
com a caixinha errada de propósito, mais a migração 109 e o rastro dela).


### ⚑ 17/11/2026 — OS CAMPOS QUE FALTAVAM, O CADASTRO QUE ABRE DENTRO DO PONTO, E UM DEFEITO QUE ESCONDIA AS TRÊS ABAS

Pedido dele, em três partes: *"no cadastro, não vi campo referente à Data de
Aviso Prévio, Saída e Último dia Trabalhado. Faça uma varredura e veja se ainda
tem campo omisso. Outra coisa, quando estou vendo o pessoal pelo ponto e coloco
pra abrir o cadastro ele remete pra página de pessoal, quando deveria apenas
abrir o modal correspondente sem necessidade de ir pra outro lado. Os dados de
cada um tem que estar de fácil acesso e todos correlacionados."*

#### 1. A varredura: onze colunas sem campo, e a pior não era nenhuma das três

Comparei coluna por coluna o que a tabela `colaboradores` guarda (82 colunas)
com o que a ficha manda ao gravar. **Onze** não tinham campo. As três que ele
citou estavam entre elas — mas a mais perigosa era outra:

| Coluna | Por que faltava doer |
|---|---|
| **`data_inicio`** | a folha compara **início × admissão** para decidir se o dia é DIÁRIA ou CTPS (`analisesps/folha_vinculo.py`). O período em que a pessoa trabalhou **antes de ser registrada** era ilegível e inalterável pela tela |
| `banco`, `agencia`, `conta` | há quem receba por depósito, e a ficha não respondia "por onde esta pessoa recebe?" |
| `aviso_previo`, `ultimo_dia`, `demissao` | entravam só pelo pedido de desligamento; corrigir uma data errada exigia abrir outro desligamento |
| `observacoes` | campo de texto livre que a importação preenchia e ninguém via |

Todos ganharam campo em "Vínculo e pagamento", com um recado curto na tela: as
três datas de saída **vêm do desligamento** e aqui se corrigem; a **data de
saída** é o que tira a pessoa do ponto e da folha; e mexer nela **não desliga**
ninguém — quem desliga é a etapa.

**Nove colunas continuam sem campo de propósito**, e cada uma com o motivo
escrito no teste novo (`tests/test_ficha_nao_esconde_campo.py`), que **falha se
alguém acrescentar coluna sem campo nem motivo**. Sete são decisão fechada
(chave da linha, carimbos do banco, foto, `cnpj_admissao` que vem da empresa,
`etapa` e `situacao` que vêm da etapa, `ref_pipefy`, `requerente`,
`responsavel_id`). **Duas são DÚVIDA ABERTA, e ficam para ele decidir:**

- **`regime`** — nasce com "CLT" e parece ser o VÍNCULO com outro nome. Dar
  campo a ela seria criar duas maneiras de dizer a mesma coisa (é a armadilha
  que o campo "Situação" acabou de custar). **Não acrescentei campo e não
  apaguei a coluna**: proponho tirá-la, e a decisão é dele.
- **`convencao_categoria`** — vai para a folha, mas a categoria já vem da
  convenção do cargo (`cargo_convencao.categoria`). Aqui parece cópia da
  importação do Pipefy. Mesma proposta, mesma espera.

#### 2. ⚠️ O DEFEITO QUE A TELA REVELOU: gravar fora da primeira aba não gravava NADA

Achado dirigindo a tela no navegador, e **não era defeito novo** — estava em
produção:

> **Gravar o cadastro em qualquer aba que não fosse "Identificação" respondia
> "Informe o nome completo" e não gravava nada.** Endereço, Vínculo e
> pagamento, Benefícios: três abas inteiras.

**A causa são duas regras certas que se atropelam.** As abas do formulário se
desenham **uma por vez**, então os campos da aba fechada não existem na tela; e
a gravação manda **só o que está na tela** (regra certa, que existe para não
apagar o que a aba fechada guardava). Mas gravar é *"cria ou atualiza pelo
CPF"*, e o servidor exige nome e CPF **em toda** gravação. O CPF já tinha volta
por cima; o **nome não tinha**.

Isso importa duas vezes: além do estrago em si, os campos que ele pediu hoje
**moram na terceira aba** — sem este conserto, teriam sido decoração.

Virou teste no mesmo arquivo: o que o servidor exige sempre tem de ter de onde
vir quando o campo não está na aba aberta.

#### 3. O cadastro abre DENTRO do ponto, sem trocar de tela

O caminho inverso já existia desde 13/11 (a tela de Pessoal mostra a ficha do
ponto dentro dela). Faltava a volta: pelo ponto, "Editar o cadastro completo"
abria **outra aba** na tela de Pessoal.

Agora abre uma janela **em cima** da ficha do ponto, com o **mesmo** formulário
do ERP — não há um segundo cadastro. Gravou, a ficha do ponto se atualiza
sozinha; fechou por dentro, a janela de fora fecha.

**Como foi feito, porque muda o custo:** o ERP ganhou um **modo embutido**
(`erp_base.html`) — a tela chega sem cabeçalho, sem filtro lateral e **sem
carregar a lista**. Abrir o cadastro assim custa **3 chamadas** (obras, funções
e opções do cadastro) contra as **5** da tela inteira, e nenhuma delas traz as
mais de mil pessoas da lista. O caminho antigo (abrir em outra aba) **continua
de pé para os DOCUMENTOS**, porque ler e arquivar papel é trabalho da tela de
Pessoal e aquela janela ainda não sabe aparecer sozinha.

**O que ficou de fora e ele precisa saber:** o modo embutido é um segundo jeito
de dizer o que a ficha do ponto já dizia com estilo próprio dentro dela (desde
13/11). **Não unifiquei os dois** — mexer naquela tela não estava no pedido. A
nota está no código, nos dois lugares.


### ⚑ 17/11/2026 — A FILA DO PORTAL: dois defeitos silenciosos e os campos que ele pediu

**Ele mandou uma fila de doze ajustes** sobre o pedido de cadastro do portal, a
tela de Pessoal e o quadro. Dois itens eram DEFEITO, e os dois do mesmo tipo:
**escrever em português uma coisa que a plataforma lê em inglês, ou comparar
código com rótulo.** Nenhum dos dois dá erro — a tela só não funciona.

**1. "No quadro, não consigo movimentar os cadastros para outras etapas."**

Eu havia escrito `{metodo: "POST", corpo: {...}}`. Esses nomes não existem no
`fetch`: são `method` e `body`. O navegador ignora opção que não conhece,
mandou um **GET sem corpo**, a rota só aceita POST, e a tela dizia "Falha na
operação". Pegou as **três** chamadas: arrastar no quadro, mudar etapa pelo
diálogo e concluir a conferência — ou seja, a movimentação de etapa estava
**inteiramente morta**, e é justamente a funcionalidade que ele mais pediu.

Virou teste: `tests/test_telas_opcoes_do_fetch.py` varre as telas por opção de
fetch com nome em português (`metodo`, `corpo`, `cabecalhos`, `sinal`).

**2. "O campo Tipo de contrato não está exibindo as opções corretamente."**

Pior do que ele viu: com **CTPS não aparecia opção nenhuma**, e com Prestador
só "PJ". A tela traduzia a lista permitida para CÓDIGO e comparava com o valor
da caixinha, que é **RÓTULO** — e "PJ" era o único cujo rótulo é igual ao
código. **O comentário do código afirmava o contrário do que o código fazia**, e
foi ele que escondeu o defeito. O mesmo erro de alfabeto escondia o **Valor da
Diária**, que não aparecia em caso nenhum.

**O que mudou nos campos, tudo a pedido dele:**

| Antes | Agora |
|---|---|
| "Tipo de Documentação para Cadastro" | **"Vínculo"** |
| "Como paga a alimentação / o transporte" | **"Ajuda com Alimentação / Transporte"**, e **obrigatórias** |
| (não havia) | opção **"Não recebe"** nas duas |
| "Meio de Transporte para chegar à Obra?" | **eliminado** |
| Valor da Diária sempre | só **CLT e Autônomo (RPA)** |
| PJ sem os dados da empresa | abre **Razão social (PJ)** e **CNPJ (PJ)** |
| Situação como campo em "Vínculo e pagamento" | **vem da etapa** |

**⚑ "Não recebe" só foi possível junto com "obrigatório".** Antes, exigir a
categoria forçaria a inventar uma para quem não recebe nada. Com a opção
explícita, o campo em branco volta a significar **uma** coisa: falta responder.

**⚠️ E ELA VAI VAZIA PARA A FOLHA**, não com a palavra "Não recebe": a folha
calcula pelo MODO, e "não recebe" não é um modo — é a ausência de auxílio. Mais
que isso: `para_folha` **zera o valor** quando a categoria é essa, senão um
cadastro que tinha valor e passou a "não recebe" mandaria o número velho, e do
outro lado não há nada que o barre.

### ⚑ 17/11/2026 — A SITUAÇÃO VEM DA ETAPA, e o laço que faltava fechar

Ele: *"dentro de vínculo e pagamento, a situação é um reflexo das etapas. Não
precisa ter mais esse campo."* Tinha razão — eram duas maneiras de dizer a
mesma coisa, e elas discordavam: arrastar alguém para "Desligado" no quadro
deixava a situação em ATIVO.

**⚠️ MAS TIRAR O CAMPO, SOZINHO, TERIA SIDO GRAVE.** Até 17/11 `mover_etapa`
**não mexia na situação**. Sem fechar esse laço, o sistema ficaria sem jeito
nenhum de desligar alguém — e `colaboradores.situacao` é o que o **PONTO** lê
para decidir quem bate, e o que a **mensageria** lê para não mandar aviso a
quem saiu. A pessoa movida para "Desligado" no quadro continuaria batendo ponto
e recebendo aviso da empresa.

Então a ordem foi: **primeiro a etapa passou a definir a situação**
(`SITUACAO_DA_ETAPA`), **depois** o campo saiu. A situação continua aparecendo
na ficha e na lista; o que saiu foi o jeito de digitá-la por fora da etapa.

### ⚑ 17/11/2026 — O VÍNCULO: a resposta sobre o impacto no pagamento

Ele pediu: *"renomear Tipo de Documentação para Cadastro = Vínculo. Observar o
impacto disso, pois as nomenclaturas estão diferentes, o ideal é ficar CTPS e
Prestador de Serviço. (…) Ve o impacto disso na parte de pagamento dos
colaboradores de analisesps."*

**A resposta curta: renomear NÃO afeta o pagamento.** São duas listas
separadas, e só uma chega à folha:

| Lista | Para que serve |
|---|---|
| `VINCULO_ROTULOS` | o que a pessoa LÊ na tela — era "Carteira assinada (CTPS)" e "Prestador de serviço" |
| `VINCULO_PLANILHA` | o que VIAJA para a folha — "CTPS" e "Prestador de Serviço" |

Mexi só na primeira, e agora **as duas são a mesma palavra** (fim das três
grafias para dois valores). A segunda tem teste prendendo cada palavra dela
contra o que a folha compara.

**⚠️ MAS OLHANDO O IMPACTO APARECEU COISA PIOR, e esta é a parte que importa.**

`para_folha` devolvia **"CTPS" para qualquer vínculo fora do mapa — inclusive o
VAZIO**. E a folha decide a diária com `tipo == "Prestador de Serviço"` **E**
`contrato == "Autônomo (RPA)"`. Logo: **um autônomo RPA com o vínculo em branco
era pago como CTPS**, sem erro em lugar nenhum. É exatamente o *"pagar
funcionário de forma equivocada"* que ele teme, e acontecia calado.

Agora, faltando o vínculo, **quem responde é o tipo de contrato** — que diz
isso sem ambiguidade (PJ, RPA, autônomo mensalista, estágio e pró-labore são
prestador; as CLTs e o aprendiz, não). Só quando os **dois** estão vazios sobra
o "CTPS", e aí **fica no log**, porque aí é chute.

**⚑ "EQUALIZAR" ERA OUTRA COISA, e ele esclareceu mostrando os dois campos
lado a lado:**

> *"Quando eu falo em equalizar falo em relação aos dois campos abaixo:
> **Vínculo** — Carteira Assinada (CTPS) / Prestador de Serviço;
> **Tipo de Documentação para Cadastro** — Prestador de Serviço / CTPS."*

Não era dado: eram **as OPÇÕES dos dois campos**, que mostravam palavras
diferentes e em ordem invertida para a MESMA coisa. E são a mesma coisa de
verdade — o "Tipo de Documentação" do pedido **vira** o `vinculo` da pessoa
quando o DP atende.

**A causa: duas listas escritas à mão, em dois arquivos.** Uma dizia "Carteira
Assinada (CTPS)", a outra "CTPS", e a ordem não combinava.

**O conserto não foi acertar as duas — foi passar a ter UMA.** As opções do
pedido agora saem do cadastro de pessoas (`VINCULOS` + `VINCULO_ROTULOS`), que
é onde o valor fica gravado. Vale também para "Tipo de Readmissão", que é a
mesma pergunta ("volta como o quê?"). Acertar as duas à mão resolveria hoje e
divergiria de novo no próximo rótulo que alguém mudasse num lado só — tem teste
prendendo a FONTE, não a palavra.

**Sobre "equalizar os já cadastrados" (o que eu havia entendido antes):** a coluna só aceita CTPS ou PRESTADOR —
o cadastro pela tela recusa outro valor e a importação traduz o texto da
planilha para o código. O que pode existir é o vínculo **vazio**, e é
justamente esse caso que o conserto acima resolve sem precisar mexer em dado.
**Não escrevi migração de dados**: não há como eu contar daqui quantos estão
vazios, e reescrever coluna que decide pagamento sem ver o número antes é o
oposto do cuidado que ele pediu.

### ⚑ 17/11/2026 — A CHAVE DE SEGREDOS: o erro estava certo e era inútil

**O que ele viu:** *"fui gravar o email no cadastro da empresa e apareceu: A
chave em ERP_CHAVE_SEGREDOS não tem o formato esperado. Ela é gerada uma única
vez com Fernet.generate_key() — ver o cabeçalho de core/comum/segredos.py."*

**O recado era verdadeiro e, mesmo assim, inútil — por duas razões:**

1. **A tela não avisava ANTES.** `ha_chave()` perguntava só *"a variável
   existe?"*. Com uma chave PRESENTE mas torta, a tela de Empresas não mostrava
   aviso nenhum: ele preencheu a conta inteira, digitou a senha, clicou em
   Salvar, e só então levou o recado. O aviso existia — e estava amarrado à
   pergunta errada.
2. **Mandava rodar um comando de programador.** `Fernet.generate_key()` e "ver
   o cabeçalho de um arquivo .py" são instruções para quem tem terminal. Quem
   opera este sistema não tem — na prática a mensagem dizia "chame alguém".

**O que mudou:**

- **`ha_chave()` agora pergunta "a chave SERVE?"**, não "existe?". Com isso o
  aviso aparece antes de alguém digitar senha que não vai ser guardada.
- **O diagnóstico diz O QUE há de errado**: quantos caracteres tem, quantos
  faltam ou sobram, ou "tem o tamanho certo mas não é uma chave gerada pelo
  sistema". ⚠️ **Nunca mostra a chave**, nem um pedaço — tem teste para isso,
  porque esse recado vai para a tela e para o log, e segredo em log deixa de
  ser segredo.
- **O ERP gera a chave.** Configurações › **Chave de segredos**: um botão
  sorteia uma válida, mostra na tela para copiar para a Environment do Render,
  e avisa quantas senhas a troca invalidaria. ⚠️ **O ERP não guarda a chave** —
  guardá-la no banco desfaria a razão de ela existir.
- **As três telas que guardam segredo** (conta de e-mail da empresa, token de
  emissão, certificado A1) passaram a usar o mesmo recado, com o motivo real e
  um link para onde se resolve. Antes as três diziam "falta a chave" **mesmo
  quando ela existia** — mandando procurar o que já estava lá.

**⚑ DESCOBERTO AO ESCREVER O TESTE, e vale saber:** aspas em volta da chave e
texto colado no fim **não a derrubam** — a decodificação ignora o que não é do
alfabeto e para no `=` final. A primeira versão do diagnóstico dizia "tire as
aspas que resolve" para chaves que já funcionavam. Sobrou o que de fato
derruba: **tamanho errado** (cortada ao copiar) e **chave inventada**.

**Então, para a chave que está hoje no Render:** ela não é nem "com aspas" nem
"com lixo no fim" — é cortada ou não foi gerada pelo sistema. A tela nova diz
qual dos dois.

### ⚑ 17/11/2026 — OS CONTADORES ZERADOS: a armadilha da constante que lê dado que ainda não chegou

**O que ele viu, olhando a tela de Pessoal:** *"eu clico em inicial, o contador
está tudo zerado. Do inicial, do assinar, concluir, está tudo zerado. Eu clico
em quadro, também não está trazendo nada."*

**A causa, em uma linha de código:**

```
const COLUNAS_DO_QUADRO = ETAPAS.map(e => e.valor);
```

`ETAPAS` só é preenchida quando o servidor responde. Essa linha roda ANTES —
quando o arquivo carrega — e nessa hora a lista é `[]`. A constante congelou o
vazio para sempre. Resultado: a função que diz em que coluna cada pessoa está
devolvia "nenhuma" para todo mundo, os sete contadores davam zero e o quadro
desenhava as colunas sem nenhuma caixinha dentro.

**⚠️ POR QUE ISTO É PIOR QUE UM ERRO:** nada quebra. Nenhum aviso no navegador,
o servidor responde 200, o HTML está correto, a suíte inteira passava. A tela
só mostra zero — e quem descobre é quem olha. O defeito foi publicado e ficou
no ar até ele abrir a tela.

**O conserto** foi trocar a constante por uma função (lê na hora de usar) e, o
que importa mais, **prender a classe inteira do defeito num teste**:
`tests/test_telas_constante_de_dado_que_chega_depois.py` varre as 55 telas do
ERP e recusa qualquer `const` de TOPO calculada sobre uma variável que a tela
preenche depois. Conferido: com a linha velha de volta, o teste acusa.

**Duas coisas de tela, no mesmo olhar dele:**

1. **A configuração da caixinha saiu do meio da tela.** Ele: *"esse mostrar na
   caixinha, aqui tá foda. Tu bota no meio da tela essa configuração, isso tem
   que ser no outro canto. Isso tem que ser uma configuração mais escondida."*
   Era uma faixa de sete caixinhas atravessando a tela para uma escolha que se
   faz uma vez. Virou uma engrenagem ao lado de "Quadro", com um painelzinho
   que abre por cima e fecha ao clicar fora.
2. **O filtro "Etapa do cadastro" não fecha mais.** Ele: *"acho que é para
   estar sempre ativo. Porque ele está oculto, aí a situação fica aberta."*
   Fechado por acidente, somem com ele os contadores de cada etapa — que são a
   visão que o quadro do Pipefy dava de graça. Virou rótulo sem botão.

### ⚑ 17/11/2026 — TRÊS LOGINS, E AGORA ELES SE ENXERGAM (ponto · portal · ERP)

**A pergunta dele, que abriu isto:** *"nós temos ponto, nós temos portal e
temos ERP. Para o ERP ou portal, onde é o login? Como é que eu migro de uma
tela para outra? Como é que eu sei que eu estou no portal e do portal vou para
o ERP ou vice-versa? Eu não recordo como é que tá."*

**Ele não recordava porque não havia o que recordar.** O mapa era este, e
estava certo em cada parte e errado no conjunto:

| Tela | Endereço | Como entra | Para quem |
|---|---|---|---|
| Meu ponto | `/ponto/app` | **CPF + PIN de 6 dígitos** (código por WhatsApp) | gente de obra |
| Portal | `/erp/portal` | **e-mail + senha** (o MESMO login do ERP) | quem pede e acompanha |
| ERP | `/erp` | **e-mail + senha** | quem opera o sistema |

O portal e o ERP são a MESMA porta — quem entra num entra no outro. Só que
não havia link nenhum nos dois sentidos, e a tela do portal não dizia onde a
pessoa estava: o portal é o ERP sem o menu, então parecia o ERP quebrado.

**O que mudou (três coisas pequenas e uma grande):**

1. **O portal diz que é o portal.** O cabeçalho virou "Portal da obra".
2. **Link do portal para o ERP** — só para quem tem mais que o portal. Para o
   administrativo de obra que só pede, um botão que abre um menu de 18 telas é
   convite a se perder.
3. **Botão "Portal" no cabeçalho do ERP**, o caminho de volta.
4. **A GRANDE: a pessoa pede o acesso pelo ponto.** Desenho dele: *"que tal a
   partir do ponto eu requerer a liberação do acesso ao portal? Ela já tem o
   cadastro no ponto, e lá pelo ponto ela vai informar o e-mail dela."*

**Por que a 4ª resolve um problema real, e não é enfeite:** o acesso ao ERP só
nasce com e-mail, e **o e-mail da gente de obra o sistema não tem** — ninguém
pede e-mail para contratar peão. O DP não tem como adivinhar, então o acesso
simplesmente não nascia. Quem sabe o e-mail é a pessoa, e ela já está
autenticada no ponto todo dia, com CPF e PIN (que tem bloqueio por tentativa).

**O caminho, ponta a ponta:** no menu do "Meu ponto" aparece "Pedir acesso ao
portal"; ela informa o e-mail; o pedido entra numa fila; o ERP mostra a fila na
tela de Colaboradores; quem libera cria o acesso como **administrativo de
obra**, com a obra **em que ela bate ponto**, e manda o convite de primeira
senha. Recusar guarda o motivo, e **o motivo volta para o celular dela** — sem
isso ela pede de novo amanhã e ninguém sai do lugar.

**⚑ NÃO É UMA PORTA NOVA DE LIBERAR ACESSO, e isso foi decisão explícita.** A
porta é uma só e já existia: "Liberar acesso e convidar", na ficha da pessoa.
O miolo dela saiu da rota e virou a função `_liberar_acesso` — a fila chama
**exatamente a mesma**. Era a cobrança dele do mesmo dia (*"três botões para
importar pessoas (…) às vezes não compreendo a lógica de complicar"*): pedido
novo vira coisa a ACRESCENTAR em vez de alimentar o que já existe. Duas
implementações do mesmo ato divergem — uma manda convite, a outra esquece.

**⚠️ O QUE FALTA DECIDIR, E É DELE:** **quem libera é ADMIN, não o DP.** A ação
`gerir_usuarios` já era de administrador antes desta fila existir, com o motivo
escrito ("criar acesso ao sistema é ato de administrador, não de quem opera o
DP"). A fila respeitou a regra que já havia — mas o efeito prático é que **o DP
vê a fila e não resolve**, e quem opera o DP todo dia não é o ADMIN. Se ele
quiser que o DP libere, é uma linha em `permissoes.py` (acrescentar
`DEPARTAMENTO_PESSOAL` a `gerir_usuarios`) — e aí o DP passa a poder criar
acesso para qualquer um, inclusive para si. Não mexi: é alçada, decisão dele.

**A obra também virou sugestão no pedido do portal.** Ele: *"quando eu falei em
geolocalização, na verdade eu quis dizer mais onde é que a pessoa (…) de qual
obra ela está cuidando."* A caixinha de obra já vem escolhida com a obra em que
a pessoa mais bateu ponto nos últimos 60 dias, com a frase "escolhemos X porque
é onde você vem batendo ponto. Pode trocar". **Sugestão, nunca trava**: quem
cobre colega em outro canteiro abre pedido para a outra obra. O cadastro
envelhece; a batida, não.

**MIGRAÇÃO 108** (`portal_pedidos_de_acesso`) — precisa do botão "Aplicar
atualizações do banco". Até o botão ser apertado, o botão do celular
**simplesmente não aparece** (o código pergunta se a tabela existe) — ninguém vê
erro, só não vê o recurso.

### ⚑ 17/11/2026 — APAGAR CADASTRO: TEM PONTO, DESLIGA. NÃO TEM, EXCLUI.

**A regra, nas palavras dele:** *"Tem Ponto, Desligado. Não tem ponto,
Excluir. É o único impeditivo."*

**Como se chegou nela, porque o caminho é a lição.** Eu publiquei um
apagamento que recusava quem tivesse QUALQUER coisa pendurada — e ele
respondeu, olhando a recusa de uma pessoa que nunca tinha tocado no ERP:

> *"Como se nunca fiz nada no ERP?"*
> *"Quero excluir, já disse. Só quero minha lista."*
> *"Não quero descobrir, quero EXCLUIR."*

**Ele tinha razão duas vezes.** A primeira: o que "segurava" essas pessoas era
**o documento que a própria importação anexou** e a linha que o ponto criou —
chamar isso de "movimento no sistema" é chamar de trabalho o rastro da carga
que ele quer desfazer. A segunda: depois de ele mandar três vezes, insistir em
recusar não é cuidado, **é desobedecer**.

**O que vale agora:**

| Situação | O que acontece |
|---|---|
| Tem batida de ponto | **DESLIGADA**, não apagada. A batida fica |
| Não tem | **APAGADA**, levando junto documento, pedido do DP, título, divergência |

**Por que a exceção do ponto é a certa, e não só a vontade dele:** batida é
**registro legal do REP-P**. Quem bateu ponto trabalhou de verdade — apagar a
marcação destruiria a prova da jornada. Desligar tira a pessoa da operação
(sai da folha, do ponto e das listas) e preserva o que a lei manda guardar.

**Duas decisões de construção, com o motivo:**

1. **As tabelas que apontam para a pessoa são DESCOBERTAS no banco**
   (`pg_constraint`), não escritas numa lista. Lista esquece a tabela criada
   no mês seguinte, e aí o apagamento volta a falhar com um erro que ninguém
   entende.
2. **No lugar da recusa ficou o RELATÓRIO.** `levou_junto` diz, por tabela,
   quanta coisa foi apagada. Se vier número de título ou de despesa, foi
   lançamento contábil junto — e ele vê isso **escrito na tela**, em vez de
   descobrir depois. A auditoria grava o mesmo, antes do apagamento (depois
   não há mais id para registrar).

**A porta estreita continua existindo:** sem `levar_junto`, o banco recusa
como antes. Apagar levando tudo é escolha explícita de quem chama, não padrão.

---

### ⚑⚑⚑ 17/11/2026 — A CONFERÊNCIA QUE AUTORIZA DESLIGAR A PLANILHA

> *"Precisamos fazer de uma forma infalível essa desativação da planilha e a
> leitura do Análise de SPs pela base do ERP. **A gravidade disso é pagar
> funcionários de forma equivocada.**"*

**O roteiro inteiro está em `DESLIGAR_A_PLANILHA.md`, nesta pasta.** Leia-o
antes de mexer em qualquer coisa que toque a folha.

**A decisão de desenho, e ela é a coisa a entender:** "infalível" não se
consegue raciocinando sobre o código — nem com mais um relatório meu dizendo
que está tudo certo. Consegue-se **calculando as duas coisas e comparando**, e
virando a chave só quando a diferença for zero.

Então existe agora uma tela (**ERP › Importar**, primeiro cartão) que compara,
pessoa por pessoa, o que a folha decidiria lendo a PLANILHA com o que ela
decidiria lendo o ERP. Ela é só leitura.

**O item mais grave dela não é um campo: é uma pergunta.** *"Esta pessoa pode
receber?"* — e ela é respondida pela **mesma função do Análise de SPs**
(`situacao_no_pagamento`), alimentada uma vez com cada ficha. Reimplementar
essa regra aqui seria o pior caminho possível: a cópia divergiria da original e
a conferência passaria a comparar o ERP com uma regra que não é a que paga.

A tela dá **um veredicto em uma linha**, e ele só fica verde quando não há
divergência de pagamento, não há gente só na planilha e não há divergência que
mexa em dinheiro.

**⚠️ O que o verde NÃO prova, e está escrito na tela e no roteiro:** que as duas
bases *dizem* o mesmo. Ele não gera folha. O passo que fecha isso é **gerar a
mesma folha duas vezes no Análise de SPs** — uma lendo a planilha, outra lendo
o ERP — e comparar os totais, antes de pagar. Quem tratar o verde como "pode
pagar" pulou um passo.

**Uma carga pesada que a conferência expôs e que vale saber:** a folha lê o
campo `fase` esperando o nome da fase do Pipefy ("Colaboradores Desligados"), e
o ERP manda a SITUAÇÃO ("DESLIGADO"). Funciona — a regra procura os pedaços
"desligad" e "afastad", que estão nas duas formas. Mas é coincidência de
vocabulário, não desenho: se alguém trocar a situação do ERP para "INATIVO", a
folha passa a pagar quem saiu, **em silêncio**. Há teste travando isso
(`test_conferencia_folha.py`).

---

### ⚑⚑ 17/11/2026 — O ERP ESPELHA A FOLHA DO ANÁLISE DE SPs? CONFERIDO, E ACHOU DEFEITO

> *"Toda aquela parte de folha de pagamento do Análise de SPs faz a leitura de
> uma série de colunas para determinar se o pagamento é de diarista, de
> alimentação, de transporte, de gratificado ou mensalista. (…) você tem que
> fazer essa análise e saber se o ERP está correspondente. (…) E aí não pode
> ter falha nenhuma."*

**Por que ele pediu agora:** o objetivo dele é desligar a planilha "Registro
de Colaboradores" e fazer o Análise de SPs ler o ERP. Para isso o ERP tem de
entregar os mesmos campos **com as mesmas palavras** — porque a folha decide
por TEXTO.

**O que a conferência achou — e era defeito de verdade, em silêncio:**

| O ERP mandava | A folha espera | Efeito |
|---|---|---|
| `Vale-transporte` | `Vale Transporte` | **um hífen**, e o auxílio diário não era calculado |
| `Diário e vale-transporte` | `Diário e Vale Transporte` | o mesmo |
| `Cartão (não paga em dinheiro)` | `Cartão` | a proteção contra pagamento em DOBRO não valia |

A causa: `para_folha` mandava o **rótulo da tela**, e rótulo é para pessoa ler.
A folha compara texto depois de tirar acento e caixa — hífen e explicação
colada não passam. **O erro não dava erro**: a pessoa caía em "modalidade não
informada", saía com zero, e — nas palavras do próprio Análise de SPs —
*"ninguém repara num pagamento a menos tão rápido quanto num a mais"*.

Agora existe um mapa próprio (`CATEGORIA_*_PARA_FOLHA`), separado do rótulo da
tela, com a palavra da PLANILHA. Quando a planilha sair, esse mapa é o contrato
entre o ERP e a folha.

**O que já estava certo, e é bom saber que foi conferido:** os 27 campos que a
folha importa da planilha (de `CPF` a `Valor da Diária`), o vínculo
(`Prestador de Serviço`) e o contrato (`Autônomo (RPA)`, as duas CLTs) que
decidem diarista × CTPS dia a dia, e o `"Sim"` que decide gratificados e
pagamento via SP. Todos batem, palavra por palavra.

### ⚠️ DUAS PENDÊNCIAS QUE SÓ ELE DECIDE — e elas travam o desligamento

**1. Quatro categorias de transporte que a folha NÃO entende, nem hoje:**
`Segunda e Sexta` (9 pessoas), `Motocicleta` (9), `Veículo` e `Bicicleta`.

Isto **não** é defeito do ERP: a planilha escreve exatamente essas palavras e a
folha também não as reconhece — **essas pessoas já ficam sem cálculo de
transporte hoje**. A folha só sabe `Mês`, `Mensal`, `Segunda à Sexta`,
`Segunda à Quinta`, `Diário`, `Vale Transporte`, `Diário e Vale Transporte` e
`Cartão`.

Atenção a uma confusão fácil: **"Segunda e Sexta" não é "Segunda à Sexta"**. A
primeira é só a ida e a volta da semana, de quem fica alojado na obra; a
segunda é os cinco dias. A folha conhece a segunda e não a primeira.

Ou a folha aprende as quatro, ou essas pessoas têm outra categoria. É decisão
de negócio.

**2. `Paga por BeeVale`** — a coluna existe na planilha, o Análise de SPs a
importa e guarda, e **nenhuma conta da folha a usa**. O ERP não tem essa
coluna. Se ela vai servir para algo, o ERP precisa do campo; se não, a coluna
morre com a planilha.

**Travado por teste:** `tests/test_erp_espelha_a_folha.py` lê os DOIS lados de
verdade — o `folha_auxilio` do Análise de SPs e o cadastro do ERP — e falha se
divergirem. Não há valor copiado lá dentro: quem mudar um dos lados cai nele.
Dois testes antigos **travavam o defeito** (exigiam o rótulo da tela na folha)
e foram corrigidos.

---

### ⚑ 17/11/2026 — "TEM MAIS GENTE NO ERP DO QUE EU COLOQUEI PRA IMPORTAR"

> *"Tem mais gente no ERP do que eu coloquei pra importar. Só quero os que eu
> coloquei pra importar."*

**Duas causas, e as duas eram minhas:**

1. **Cadastrar quem falta era PADRÃO.** Eu havia ligado isso de manhã, quando
   ele perguntou *"pq não cadastrou a partir da planilha?"* — e deixei ligado
   por padrão. Errado: **criar gente é a única coisa que esta importação faz
   que não se desfaz rodando de novo.** Campo preenchido errado se corrige na
   importação seguinte; pessoa criada por engano fica. Coisa que não se desfaz
   não pode ser padrão. Virou opção, **desmarcada**.
2. **A rota caía na PLANILHA INTEIRA quando não entendia o CPF digitado**, e
   em silêncio. Campo em branco quer dizer "a planilha inteira", e CPF com um
   dígito faltando virava campo em branco: *"importe estas três"* virava
   *"importe as 700"*, sem uma linha de aviso. Agora, **escreveu e eu não
   entendi ⇒ recusa**, dizendo o que fazer. A diferença entre "não pedi
   ninguém" e "pedi e você não entendeu" ficou explícita.

**O conserto do estrago — cartão "Cadastros criados recentemente", em
Importar.** Lista quem NASCEU no cadastro nas últimas horas (lido da
auditoria, não da tabela: é ela que sabe quando cada um nasceu e por quem),
com caixinha para marcar e apagar. Sem isso, a única saída seria apagar gente
no banco à mão.

**Duas decisões dentro dele, com o motivo:**

- **Apaga, não inativa.** Cadastro criado por engano é **lixo, não história**:
  inativá-lo deixaria no sistema alguém que nunca trabalhou aqui, aparecendo
  em busca, em lista e em conferência para sempre.
- **Quem tem movimento não é apagada, e quem decide é o BANCO.** A conferência
  não é uma lista de tabelas escrita no código — é a tentativa de apagar, e a
  recusa das chaves que ligam as tabelas, capturada e traduzida para
  português. Lista escrita à mão esqueceria a tabela criada no mês seguinte;
  o banco não esquece. Quem tem título, documento, pedido do DP ou ponto volta
  na lista de recusadas com o motivo, e o lote segue.

**O rastro fica:** antes de apagar, a auditoria grava `CADASTRO_REMOVIDO` com
nome, CPF e quem apagou — depois do apagamento não há mais id para registrar,
e sem o rastro isto não se defenderia numa conferência.

---

### ⚑ 17/11/2026 — DECIDIDO: AS OITO ETAPAS FICAM, porque o Pipefy sai

Ele perguntou se duas delas eram necessárias — *"Precisa dessas abaixo?
Contrato a assinar / Na contabilidade"* — e, logo depois, respondeu a própria
pergunta sem saber: *"Não vai ter Pipefy mais."*

**Com o Pipefy saindo, as duas ficam, e a razão é só uma:** elas são os dois
lugares onde um cadastro espera ALGUÉM DE FORA — a assinatura do PJ e o
eSocial na contabilidade. Se o ERP não as tiver, "Conferência concluída" passa
a ter um destino só, e o DP perde a diferença entre "falta a assinatura do PJ"
e "nada pendente". Essa diferença hoje mora no quadro do Pipefy; quando ele
for desligado, não mora em lugar nenhum.

**O que é importante saber:** nenhuma fase da planilha cai nessas duas. As
sete fases de lá são Inicial, Solicitações DP, Cadastros Adicionais,
Concluído, Afastados, Desligados e Cancelado. As duas só se enchem quando o DP
aperta **"Conferência concluída"** dentro do ERP — e aí o destino é escolhido
pela REGRA, pelo vínculo (prestador → concluído, PJ → contrato a assinar,
CTPS → contabilidade), nunca à mão.

**Pendente de verdade, e é o que falta para a fila do DP virar cobrança:**
"quanto tempo este cadastro está parado nesta etapa?" O histórico de etapas
guarda a data de cada mudança, mas não há tela nem consulta que mostre "parado
há N dias". Registrado em `PERGUNTAS.md`.

---

### ⚑ 17/11/2026 — A IMPORTAÇÃO DA PLANILHA: SEIS DEFEITOS NUMA TARDE

> *"Veja como é frustrante. Olha quanto tempo tá sendo tomado para uma simples
> importação de dados."*

Ele tem razão, e o registro aqui é para a próxima sessão não repetir o padrão:
**eu entreguei a importação seis vezes como "pronta", e ele a testou seis
vezes achando defeito.** Cada rodada custou horas dele. O que todos os seis
defeitos têm em comum está no fim desta seção.

**O que estava errado, na ordem em que ele achou:**

| O que ficava vazio | A causa de verdade |
|---|---|
| Razão social e CNPJ do PJ | nunca foram mapeados — as colunas chamam-se "Nome Credor" e "Pix CNPJ", nomes que não dizem o que guardam |
| Empresa de registro | eu casava por NOME. A planilha diz "00.079.526/0001-09 - BWS", o ERP diz "BWS CONSTRUÇÕES - 00.079.526/0001-09". Mesma empresa, textos que nunca iam bater |
| Contrato de experiência | a planilha escreve "45 dias, prorrogável por mais 45 dias"; a caixinha do ERP só tem "45+45 dias". O texto entrava cru e a ficha mostrava o campo VAZIO com o dado gravado por baixo |
| Etapa (a fase do Pipefy) | a correlação existia e estava certa — **ligada só na importação pelo Pipefy**. A da planilha, que virou o caminho principal, lia "Fase Atual" apenas para decidir a data de saída |
| Nº, série, UF e emissão da CTPS | **"Nº" e "N°"**. O ordinal masculino e o sinal de grau são indistinguíveis na tela e eram letras diferentes para o código: "Nº CTPS" virava `NOCTPS`, "N° CTPS" virava `NCTPS`. Cabeçalho redigitado por alguém fazia a coluna desaparecer sem erro nenhum |
| 38 pessoas recusadas | PIS com dígito errado derrubava o cadastro INTEIRO — 50 campos de fora por causa de um número de onze dígitos. Ele: *"importa sem o PIS e deixa como pendência"* |

**Mais duas coisas que ele achou na tela, e não na importação:**

- **Não havia como mudar a etapa de ninguém.** A regra de para onde dá para ir
  existia desde 05/11 e a tela não a conhecia — a etapa era um rótulo que
  ninguém conseguia mexer. Ele: *"Como mudo uma pessoa de fase/etapa?"* e, em
  seguida, o que importa: *"as fases do Pipefy é para o DP saber o que fazer;
  aqui ele fica perdido."* Agora a etapa é botão, oferece só os caminhos
  legais, pede o motivo (vai para o histórico), e o cadastro em conferência
  tem o botão **"Conferência concluída"** — o destino é escolhido pela REGRA,
  pelo vínculo, porque no Pipefy deixar escolher à mão fazia prestador cair na
  fila da contabilidade esperando um e-mail que nunca saía.
- **25 pessoas com etapa "Concluído" e situação "Desligado".** Ele: *"Tá
  errado."* Estava. Etapa e situação são campos independentes de propósito
  (etapa = o que falta FAZER; situação = a pessoa está na empresa?), e cada
  importação mexia num sem olhar o outro. Independentes não quer dizer
  livres: agora a **situação arrasta a etapa** no `salvar`, e a migração
  **106** arruma quem já estava assim.

**O que mudou de comportamento, e é decisão dele:**

- **A importação passou a CADASTRAR quem falta** — ele: *"Pq não cadastrou a
  partir da planilha?"* Só quem a planilha mostra como **ativo**: das 3.667
  linhas, ~2.960 são desligados, e trazer essa base morta encheria lista de
  obra, folha e relatório.
- **Cargo e convenção que faltam são criados** pelo nome (o resto se preenche
  nas telas deles). **Obra não**: é cadastro pesado, e obra fantasma é pior
  que código não casado.
- **"Sem Convenção" quer dizer sem convenção**, e não uma convenção chamada
  "Sem Convenção".
- **"Solicitações DP" → Inicial.** Ele apontou que essa fase não tinha par.
  "Inicial" quer dizer "o DP ainda não olhou", que é a descrição que ele deu
  dessa fase. Se quiser etapa própria para ela, é migração.
- **Razão social e CNPJ do PJ só entram para quem é PJ.** As colunas podem
  estar preenchidas para todo mundo ("credor" é quem recebe), e dar razão
  social a um CLT faria a ficha afirmar duas coisas que se contradizem.

### ⚑ O QUE OS SEIS DEFEITOS TÊM EM COMUM — leia antes de mexer em importação

**Todos eram silenciosos.** Nenhum deu erro. A importação dizia "atualizada",
o relatório ficava verde, e o campo ficava vazio. Isso é pior que falhar: ele
só descobria abrindo ficha por ficha.

**Dois consertos de método, para não haver a sétima rodada:**

1. **O relatório agora lista as COLUNAS DA PLANILHA QUE EU NÃO LEIO.** Campo
   vazio tem duas causas que de fora são idênticas — a coluna está vazia, ou a
   coluna existe e eu não a reconheço. Descobrir qual das duas custava uma
   rodada dele, e custou quatro. Agora está na tela.
2. **`_cru` trata "º" e "°" como a mesma coisa**, e os nomes de coluna aceitam
   variações ("Nº CTPS", "Nº da CTPS", "Número da CTPS"). Cabeçalho é texto
   que gente digita; brigar por um caractere invisível perde a coluna inteira.

**E a lição que vale para a próxima importação de qualquer coisa:** de-para
escrito de cabeça é palpite. O que prende o palpite é (a) ler a fonte de
verdade e (b) fazer o relatório dizer o que ele NÃO soube ler. Sem (b), o
defeito vira trabalho do dono.

---

### ⚑ 17/11/2026 — JOVEM APRENDIZ DERRUBOU A REGRA DE 15/11: CTPS ESCOLHE CONTRATO

> *"Uma coisa que você não percebeu. Se Jovem Aprendiz é CTPS, precisamos
> poder selecionar o tipo de contrato entre: CLT (tempo indeterminado), CLT
> (tempo determinado), Jovem Aprendiz."*

**Isto é um conserto de PREMISSA, não de código.** Em 15/11/2026 ele tinha
mandado FECHAR o campo "tipo de contrato" para quem é CTPS, e o motivo era
bom: *"CTPS não abre tipo de contrato, porque já é CLT."* Eu fechei, e a
regra passou duas semanas parecendo certa.

Ela caiu no dia em que a varredura da planilha acusou **9 ativos com "Tipo =
CTPS" e um contrato que eu classificava como de prestador**. Cinco deles eram
jovem aprendiz. Ele: *"CTPS e jovem aprendiz na verdade estão corretos, esse é
o certo. Não tinha previsto esse tipo de contrato formal. Não é CLT mas é
Jovem aprendiz."* Contrato de aprendizagem é formal, tem carteira assinada, e
**não é CLT** — então "CTPS ⇒ CLT" era falso, e com ele caiu o fechamento do
campo.

**O que mudou, em uma frase:** o tipo de contrato agora é **um campo só com
duas listas** — quem é CTPS escolhe entre CLT (tempo indeterminado), CLT
(tempo determinado) e jovem aprendiz; quem é prestador escolhe entre PJ,
autônomo (RPA), autônomo mensalista, estágio e pró-labore.

**Onde vale** (os quatro lugares onde a escolha existe, e por isso os quatro
foram mexidos — um que ficasse para trás gravaria a contradição de volta):

| Onde | O que mudou |
|---|---|
| Ficha do colaborador | o campo volta a aparecer para carteira, com as três opções; trocar de vínculo **apaga** o contrato que não cabe no novo |
| Readmissão e troca de vínculo | duas caixinhas de mesmo nome, uma por vínculo — só a visível é gravada |
| Formulário do DP (admissão) | a caixinha abre depois da documentação e mostra a metade certa; **virou obrigatória para CTPS também** |
| Portal da obra | a mesma coisa, pela mesma regra vinda do servidor |

**O que NÃO mudou, e é o essencial:** continua impossível gravar alguém de
carteira como "PJ". A separação que existia é a mesma; o que mudou é que o
lado CTPS deixou de ser vazio e passou a ter três opções próprias.

**Decisão minha, dita aqui porque ele pode querer diferente:** tornei o campo
**obrigatório também para CTPS** no pedido de admissão. Jovem aprendiz e CLT
mudam a folha, a guia e o prazo do contrato — deixar em branco empurra a
dúvida para o DP adivinhar depois, e adivinhar errado só aparece na rescisão.
Se ele preferir opcional, é uma linha.

**Máquina nova que isto criou:** `opcoes_se` — "a lista deste campo depende da
resposta daquele". Mora no servidor (`pessoal_solicitacoes.TIPOS`), viaja para
as duas telas e é aplicada pelas duas. Já existiam `ocultos_se` e
`visiveis_se` para ESCONDER campo; faltava a de **trocar a lista**, e sem ela
a única saída seria duplicar o campo — dois campos para uma coluna só, que é
o jeito de gravar os dois e não saber qual vale.

**Travado por teste:** sete casos novos em `tests/test_dp_solicitacoes.py`
garantem que nenhum contrato apareça nos dois lados, que toda opção das duas
listas tenha código no banco, e que o campo não nasça antes da documentação
ser escolhida.

---

### ⚑ 17/11/2026 — AS INCOERÊNCIAS DA PLANILHA, VARRIDAS E DECIDIDAS COM ELE

> *"Você devia analisar outras situações discrepantes e me questionar."*

Pedido justo, e é o oposto do que eu vinha fazendo: descobrir um problema por
vez, cada um custando uma rodada dele. Varri as **3.667 linhas** e levei a
lista. Três decisões saíram daí.

#### 1. "Valor do Mês" manda sobre a diária

Ele, no caso da Amanda: *"vai se sobrepor a informação Valor do Mês (…) ela
não tem diária mais, é dado antigo."*

| Na planilha | Quantos | Vira |
|---|---|---|
| só diária | 3.166 | diarista |
| só Valor do Mês | 58 | mensalista |
| **os DOIS** | **53** | **mensalista; a diária NÃO entra** |
| nenhum | 390 | mensalista |

Os 53 são o caso dela: a diária ficou de quando a pessoa era diarista e
ninguém apagou. Trazê-la poria valor morto na ficha de quem é pago por mês —
e é a diária da ficha que a folha usa para pagar dia de fim de semana. Minha
regra anterior ("quem tem diária é diarista") errava exatamente aí.

#### 2. Data de saída: depende da fase, e as duas pontas são dele

Ele: *"quem está em Solicitações DP pode estar com data de saída — é gente
que já saiu e o cadastro não foi finalizado, aguardando documentação. E quem
está com o cadastro concluído NÃO PODE ter data de saída (…) é apagar a data
de saída e manter ativo."*

| Fase | Com data de saída |
|---|---|
| Solicitações DP, Desligados, … | **a data manda: DESLIGADO** |
| **Cadastro Concluído** (6 pessoas) | **a data NÃO entra, a pessoa fica ATIVA**, e o caso é relatado |

São **31** no primeiro caso: sem a regra, entrariam ATIVAS e continuariam
batendo ponto e na folha. E **6** no segundo: ali a data é que está errada —
desligar alguém que está trabalhando tira a pessoa do ponto e da folha, que é
o erro mais caro dos dois.

#### 3. "Tipo" × "Tipo de Contrato" que se contradizem

Eram **57 linhas** na minha primeira conta: prestador com contrato CLT, ou
CTPS com RPA/aprendiz.

⚑ **E 12 delas eram acusação minha, não erro dele.** Ele olhou a lista dos 9
ativos e corrigiu: *"CTPS e jovem aprendiz na verdade estão corretos, esse é
o certo. Não tinha previsto esse tipo de contrato formal. Não é CLT mas é
Jovem aprendiz."* **O contrato de aprendizagem é formal, com carteira
assinada** — casa com "Tipo = CTPS" e não é contradição nenhuma. Sobraram
**45**, e dessas **41 são de gente desligada** (dado velho). As **4 ativas**
(CTPS com Autônomo RPA) ele confirmou que estão erradas e vai corrigir.

A lição: eu classifiquei como "erro da planilha" um tipo de contrato que eu
simplesmente não conhecia. **Antes de chamar um dado de errado, conferir se a
regra é minha ou do negócio** — a lista de contratos com carteira agora está
escrita no código, em vez de deduzida por exclusão.

O **"Tipo" manda**, porque é a coluna que a folha já usa para separar quem
entra nas contas de horas. A contradição é **relatada**, nunca engolida.

#### 4. O PIS do prestador entra

173 prestadores têm PIS de um emprego CLT anterior. Ele: levar — **o PIS é da
pessoa, não do contrato**.

#### O que a varredura também mostrou, e NÃO vira regra

- **1.614 CTPS sem nº de CTPS** e **623 sem PIS** — é o que a importação da
  ficha do Fortes existe para tapar.
- **274 ativos sem centro de custo da contabilidade** — não trava a
  importação; trava a ficha do Fortes achar a obra da pessoa. ⚠️ Ele avisou
  que **parte disso é gente que não é CTPS**, e aí é esperado: quem não é
  registrado não aparece no Fortes.
- **18 ativos sem salário, sem valor do mês e sem diária.**
- **5 sem admissão e sem data de início**; **4 com tipo de Pix sem a chave.**

Ficam escritos aqui porque são trabalho de planilha, não de código — e porque
da próxima vez a pergunta certa é essa lista, não uma pessoa de cada vez.

### ⚑ 17/11/2026 — DUAS PORTAS: DADOS PELA PLANILHA, DOCUMENTOS PELO PIPEFY

> *"Mas por que rodar com o card dela se quero que puxe da planilha?"*

A pergunta expôs um resto de desenho antigo que eu não tinha visto. **O card
servia para DUAS coisas**: achar a pessoa e baixar os documentos. A planilha
tem o CPF — ela acha a pessoa sozinha. Exigir o número do card para trazer
dado que já está na planilha era pedir 575 números para nada.

**Agora são duas portas, na tela de Importar:**

| Porta | O que traz | Precisa de quê |
|---|---|---|
| **Cadastro das pessoas (planilha)** | vínculo, pagamento, contrato, cargo, convenção, obra, salário, diária, auxílios, endereço, RG, pai, mãe, nascimento, Pix… | **nada** — casa pelo CPF |
| **Documentos das pessoas (Pipefy)** | os arquivos anexados ao card | os números dos cards |

**Três travas, e cada uma tem motivo:**

1. **NUNCA cria gente.** Quem está na planilha e não no ERP é contado e
   listado. Criar cadastro em massa a partir de planilha é o engano que se
   descobre depois de 3.000 linhas.
2. **Nome e CPF nunca são trocados** — a identidade da pessoa na folha.
3. **Gravar só depois de conferir**, e dá para pedir **só alguns CPFs** —
   é como se começa: duas pessoas, confere a ficha, depois solta o resto.

**O relatório diz tudo o que aconteceu:** quantas pessoas na planilha, quantas
mudariam, quem não tem cadastro, o que foi recusado, e os valores que eu não
reconheci — com o que está escrito na planilha e o campo que ficou vazio.

⚑ **E o teste-armadilha `test_nomes_indefinidos` pegou um `import re` que
faltava na rota nova.** Vale anotar: sem ele, a rota só quebraria quando
alguém colasse um CPF — e o erro seria "500" sem explicação.

### ⚑ 17/11/2026 — "PARTE DOS DADOS VEM, MAS VÍNCULO E PAGAMENTO CONTINUA EM BRANCO"

A frase dele foi o diagnóstico inteiro, e ela diz duas coisas: a planilha
ESTAVA sendo lida (parte dos dados vinha) e **dois campos específicos nunca
entravam**.

#### A causa, e ela é de uma linha

`vinculo` **NUNCA está vazio**: todo cadastro nasce com `"CTPS"`
(`pessoas.salvar`). E a importação passava tudo pelo filtro "só preenche o que
está VAZIO aqui". Resultado: o vínculo era considerado "já preenchido" e
**pulado — em toda importação, para sempre**. `mensalista` (o pagamento) ia
junto, porque só é deduzido quando há vínculo.

Os outros campos entravam porque estavam mesmo vazios. Daí "parte dos dados
vem": não era aleatório, era exatamente a regra funcionando contra o objetivo.

#### O conserto

**O que vem da PLANILHA não passa mais pelo filtro.** Ela não é palpite: é o
cadastro que a empresa mantém, o espelho do card. Ele já tinha dito isso sobre
o card — *"eu quero que o que vier do pipe preencha o ERP; não adianta eu ter
que já ter uma base e ter que preencher de novo"* — e a planilha é o espelho
desse card. O filtro continua valendo para o que vem do CARD e do DOCUMENTO,
que aí sim podem estar velhos.

#### E a tela passou a mostrar o que está acontecendo

> *"Você precisa me MOSTRAR o que tá acontecendo, como tá fazendo."*

Ele estava certo pela terceira vez no mesmo assunto. A leitura da planilha
podia falhar INTEIRA — credencial, aba renomeada, planilha movida — e a tela
não dizia uma palavra: o erro ia para o log do Render, que ele não abre.
"Não aconteceu nada" e "falhou e eu não te contei" tinham a mesma cara.

Agora o relatório abre com isto, e em vermelho quando falha:

- **quantas pessoas foram lidas da planilha**, de qual aba, quantas colunas;
- **o erro do Google por extenso**, quando houver;
- **quem tem card e não está na planilha** (entra só com documento).

⚑ **A regra: silêncio não é resultado.** Três vezes no mesmo dia um valor
sumiu calado — apelido de campo do Pipefy, valor de coluna da planilha, e
agora um filtro que pulava. Toda vez o custo caiu nele, em rodadas de
tentativa. **Quando um dado não entra, a tela tem de dizer que não entrou e
por quê.**

### ⚑⚑⚑ 16/11/2026 — EU TINHA ACESSO À PLANILHA E NÃO OLHEI

> *"Por que você não consulta a planilha? Você tem acesso:
> 1fqi4QUOVGUd1_4Gg4vK5qP_IMOSgFaw8DD9MDgmM3vo"*
>
> *"Esse erro foi muito infantil seu."*

**Foi.** Três rodadas dele escrevendo o de-para de cabeça, e a planilha estava
a uma chamada de distância. Abri a aba "Dados Documentos" e duas coisas caíram
de uma vez:

#### 1. A planilha tem TUDO — eu tinha dito o contrário, duas vezes

Eu havia escrito aqui, com todas as letras, que RG, nome do pai e da mãe,
sexo, estado civil, escolaridade, naturalidade e endereço **só existiam no
card do Pipefy**. **Estão todos na planilha**, nas 79 colunas da aba. Ele disse
isso desde o começo — *"a planilha é espelho do card"* — e eu respondi com uma
tabela de divisão de trabalho que estava errada.

**Do Pipefy sobra uma coisa só: os DOCUMENTOS (anexos).** Exatamente o que ele
propôs na primeira vez.

#### 2. Os valores não eram o que eu tinha inventado

| O que eu escrevi | O que a planilha escreve |
|---|---|
| "Segunda a Sexta" | **"Segunda à Sexta"** (com crase) |
| (não previ) | **"Motocicleta"**, **"Diário e Vale Transporte"** |
| (não previ) | **"Solteiro (a)"**, **"Casado (a)"** — com o "(a)" |
| (não previ) | **"CLT (tempo Indeterminado)"** — com "I" maiúsculo |

#### O que foi feito, e como fica provado

`core/importadores/planilha_dp.py` foi escrito **com a aba aberta**: cada nome
de coluna e cada valor das listas saiu da planilha de verdade, com a contagem
de quantas pessoas usam cada um. Depois de escrito, rodei o de-para contra as
**3.667 linhas reais**: **54 campos preenchidos e ZERO valores não
traduzidos**. Antes de entregar, não depois.

`tests/test_planilha_dp.py` tranca cada um desses valores, com a contagem
anotada ao lado. Quem mexer no de-para sem olhar a planilha cai lá.

⚑ **E A LEITURA É AO VIVO, não da cópia no banco.** A cópia
(`analisesps.colaborador`) tem **30 das 79 colunas** e fica velha entre uma
atualização e outra — ele atualizou a planilha, importou, e nada mudou, porque
a cópia era de antes. Agora a importação lê a aba na hora, uma vez por rodada.

#### A regra, e desta vez com o mecanismo escrito

**Quando existir a fonte, LEIA A FONTE.** Eu tinha a ferramenta do Google
Drive disponível o tempo todo. Escrever de-para de cabeça é barato e parece
produtivo; custou três rodadas dele e uma frustração que não precisava existir.

**Antes de entregar qualquer de-para: rodar contra o dado real e mostrar
quantos valores não traduziram.** Se não dá para rodar contra o real, o
de-para não está pronto — está adivinhado.

### ⚑⚑ 16/11/2026 — A LIÇÃO MAIS CARA DO DIA: EU LIA OS NOMES DAS COLUNAS E INVENTAVA OS VALORES

> *"Meu Deus do céu, socorro! É só casar informação da planilha vs campo do
> ERP. Tu não tá conseguindo. Já foram várias tentativas. Tu precisa fazer
> algo diferente. O que tu precisa de mim? Quer que diga cada coluna pra cada
> campo?"*

**Ele estava certo, e o erro era sempre o mesmo, em três rodadas seguidas.**

#### O mecanismo, porque entender isto é o que impede a quarta vez

Os **NOMES** das colunas eu li da migração — são verificáveis, e acertei.
Os **VALORES** que essas colunas guardam eu **inventei**: escrevi que o modo
de alimentação viria como "Segunda a Quinta" quando a planilha pode dizer
"Seg a Qui"; que o tipo de contrato viria "Autônomo (RPA)" quando pode vir
escrito de outro jeito.

**E valor que não bate no de-para não dá erro.** O campo fica vazio e cala.
Para ele, isso é indistinguível de "o sistema não funciona" — e foram três
tentativas para descobrir uma coisa que o sistema sabia desde o primeiro
segundo: o que estava escrito na planilha.

É o MESMO defeito que eu já havia diagnosticado de manhã nos apelidos dos
campos do Pipefy ("campo cujo apelido eu não acertei não dá erro: entra vazio
e some") — e repeti à noite, com a planilha, depois de escrever a frase.

#### O conserto: o sistema mostra, ninguém adivinha

O relatório de "Conferir sem gravar" passou a trazer duas coisas:

1. **"Valores da planilha que eu não reconheci"** — pessoa, coluna, o que está
   ESCRITO lá, e o campo que ficou vazio por causa disso. É a lista que acaba
   com a adivinhação: basta olhá-la para saber o que corrigir, no de-para ou
   na planilha.
2. **A linha CRUA da planilha, coluna por coluna**, por pessoa. Serve para
   conferir contra a planilha aberta ao lado — e para ver na hora se a cópia
   está velha (campo cheio lá, vazio aqui ⇒ apertar "Atualizar cadastro" na
   Análise de SPs).

#### ⚑ A REGRA, para quem vier depois

**Nunca traduza um valor de fonte externa sem um caminho que mostre o que não
foi traduzido.** Tabela de-para é palpite até que o dado real a confirme; sem
o relatório, o palpite errado é invisível e o custo cai inteiro no dono, em
rodadas de tentativa. Nome de coluna se lê na migração; **valor de coluna só
o dado real diz.**

### ⚑ 16/11/2026 (noite) — A IMPORTAÇÃO PASSA A LER A PLANILHA, E O PIPEFY FICA SÓ COM OS DOCUMENTOS

Ele viu que **vínculo e pagamento não entravam** e foi direto à raiz:

> *"Todos os dados do card estão na planilha na Dados Documentos, ela é
> espelho do card. Não era mais fácil ler de lá? Trazer do pipefy somente os
> documentos? Que é o que não está lá."*

**Ele tem razão, e a razão é mais forte que "mais fácil".**

#### Por que vínculo e pagamento sumiram, e por que isso ia se repetir

Ler do card exige **adivinhar o apelido interno de cada campo no Pipefy** —
`anexo_ctps_rg_cpf_comprovante_de_endere_o`, `phone_t_tulo`, `select_t_tulo`.
Campo cujo apelido eu não acertei **não dá erro**: entra vazio e some. Vínculo
e pagamento nunca estiveram no de-para, e ninguém tinha como saber, porque "o
card não trouxe" e "eu não sei o nome do campo" têm exatamente a mesma cara.

A planilha "Dados Documentos" **já é lida pela Análise de SPs e já vive no
banco** (`analisesps.colaborador`, 30 colunas, atualizada por botão e de duas
em duas horas). Os nomes das colunas são palavras que uma pessoa escreve e
confere. Não precisa de token, não vai à internet e não adivinha nada.

#### A divisão de trabalho, agora

| Vem da **planilha** (manda) | Vem do **card** | Vem da **ficha do Fortes** |
|---|---|---|
| vínculo, pagamento (diarista × mensalista), tipo de contrato, cargo, convenção, obra, telefone, valor da diária, auxílios (valor e categoria), nascimento, datas, código do Fortes | **os documentos (anexos)** e a identidade que só ele tem: RG, nome do pai e da mãe, sexo, estado civil, escolaridade, naturalidade, endereço | PIS, CTPS, admissão, salário, demissão |

**Quem não está na planilha entra só com o card**, como antes — o espelho é
complemento, não condição.

#### Pagamento: a escolha que eu fiz, porque a planilha não tem a coluna

A planilha **não diz "é mensalista"**. Quem tem **valor de diária cadastrado**
é diarista; quem não tem, mensalista. É a mesma leitura que a folha já faz.
Está escrito aqui porque é dedução, não dado — se ele quiser diferente, muda
num lugar só.

#### ⚠️ E um erro meu que o teste pegou, pela segunda vez no repositório

A consulta à cópia da planilha estava dentro de um `try/except` — e **em
Postgres uma consulta que falha aborta a transação INTEIRA, mesmo pega por
`except`**. Num banco sem a cópia, a rodada inteira de 50 pessoas caía com um
erro que não tinha nada a ver com elas. O conserto é o SAVEPOINT, exatamente
como o `_trazer_um` já fazia e documentava. **Eu caí na armadilha que este
próprio arquivo descreve** — fica registrado para a terceira vez não acontecer.

### ⚑ 16/11/2026 (noite) — O DOCUMENTO ESTAVA LÁ; A FICHA É QUE NUNCA MOSTROU

Ele importou uma pessoa do Pipefy e voltou:

> *"Eu falei que o documento não estava aparecendo no cadastro dele, mas quando
> eu vim aqui na administração arquivo, apareceu. Não sei se isso interfere em
> alguma coisa que foi feita até agora."*

**Interfere no diagnóstico, não no conserto.** A aba "Documentos" da ficha do
colaborador **só oferecia anexar**: ela não listava nada, nunca listou. Tinha
um botão "Abrir o Arquivo — lá dá para filtrar por pessoa", e era esse o
caminho. Então o documento sempre esteve certo, ligado à pessoa certa; o que
faltava era a ficha mostrá-lo.

⚠️ **A conclusão sobre o "JÁ TINHA" continua valendo** (ver a entrada de mais
cedo): aquela trava — só contar como já importado o que AINDA ESTÁ na ficha da
pessoa — é correta e necessária de qualquer forma. O que muda é que o sintoma
que ele relatou (*"não veio nada de documentos"*) tinha ESTA causa, e não
aquela. **A lição é minha: quando ele diz "não aparece", a primeira pergunta é
"aparece onde?" — eu fui consertar a gravação antes de conferir a exibição.**

**O conserto.** A aba agora lista os documentos da pessoa (tipo, arquivo,
validade e quando entrou). A rota do Arquivo passou a aceitar filtro por
colaborador — o serviço já sabia fazer isso, só não havia como pedir.

### ⚑ 16/11/2026 (noite) — DO DOCUMENTO PARA O CADASTRO DO DONO, EM UM CLIQUE

Pedido dele, no mesmo olhar:

> *"Se esse cara aqui é um colaborador, aí tem aqui a informação de quem. Esse
> de quem aqui era para eu clicar e já abrir o cadastro da pessoa. Da mesma
> forma, se é um documento de uma empresa, eu clicar e já abrir o cadastro da
> empresa. Ou o cadastro da obra, se for de obra."*

A coluna "De quem" do Arquivo já trazia o nome — era **texto morto**. Quem via
um documento e queria conferir a pessoa tinha de decorar o nome, trocar de
tela e procurar.

Agora o nome é link e abre a ficha certa: **colaborador, empresa, obra ou
fornecedor**. Lançamento (título, medição) continua texto — não tem ficha
própria para abrir.

⚑ **A tela de Empresas não abria por link e passou a abrir** (`?empresa=`). Era
a única das quatro que faltava; obra, colaborador e fornecedor já abriam.

### ⚑ 16/11/2026 — AS ETAPAS PERDEM A PALAVRA "CADASTRO", E A FASE DO PIPE VIRA ETAPA

#### Os nomes

Ele: *"por exemplo, cadastro inicial. Aí tem cadastro concluído. Mas as outras
você não utilizou cadastro (…) esse nome cadastro pode ser eliminado. Vai
ficar inicial só, concluído, cancelado."*

Tinha razão: a palavra aparecia em **três dos oito** nomes e faltava nos outros
cinco, então não distinguia nada — só fazia a lista parecer duas listas.

| Antes | Agora |
|---|---|
| Cadastro inicial | **Inicial** |
| Em conferência do DP | **Conferência** |
| Cadastro concluído | **Concluído** |
| Cadastro cancelado | **Cancelado** |
| Contrato a assinar, Na contabilidade, Afastado, Desligado | iguais |

⚠️ **O código não mudou** (`CADASTRO_INICIAL` continua `CADASTRO_INICIAL`). Ele
está gravado na coluna `etapa` de cada pessoa e em toda linha do histórico de
etapas; renomeá-lo exigiria migração para ganhar zero, porque ninguém vê o
código. Quem ler `CADASTRO_INICIAL` no banco está lendo "Inicial".

Ele também disse que **depois quer rever se as oito são necessárias** — fica
anotado, não foi mexido.

#### A correlação com o Pipefy, ditada por ele

> *"O que está no Pipefy como colaboradores afastados vai ficar como afastado
> nas etapas do ERP. O que estiver como cadastro cancelado vai ficar como
> cancelado. O que está como colaboradores desligados vai ficar como
> desligado. O que está como cadastro concluído vai ficar como concluído. O
> que está como cadastro inicial vai ficar como inicial. E o que está como
> cadastros adicionais vai ficar em conferência. (…) Na importação você já tem
> que deixar a fase correta, né? Casar a fase com a etapa."*

| Fase no Pipefy | Etapa no ERP | Situação |
|---|---|---|
| Colaboradores Afastados | Afastado | AFASTADO |
| Colaboradores Desligados | Desligado | DESLIGADO |
| Cadastro Cancelado | Cancelado | **DESLIGADO** |
| Cadastros Adicionais | Conferência | ATIVO |
| Cadastro Concluído | Concluído | ATIVO |
| Cadastro Inicial | Inicial | ATIVO |

⚑ **UMA FASE DE LÁ VIRA DUAS COISAS AQUI, e esse é o ponto.** `etapa` responde
"o que falta fazer neste cadastro?" e manda na fila do DP; `situacao` responde
"esta pessoa está na empresa?" e manda na folha e no ponto. A fase do Pipefy
misturava as duas — foi o defeito que a separação em duas colunas corrigiu, e
agora a importação sabe desdobrar.

⚑ **E ISTO FECHA O ÚLTIMO BURACO PARA O PONTO LARGAR A PLANILHA.** A situação
era o único dado que nenhuma importação preenchia (ver a entrada logo abaixo).
Agora preenche.

**Duas decisões minhas, ditas aqui porque ele pode querer diferente:**

1. **Cancelado vira situação DESLIGADO.** Um cadastro cancelado é de alguém que
   nunca chegou a ser da empresa; deixá-lo ATIVO o manteria batendo ponto e
   aparecendo na folha.
2. **Fase que o sistema não reconhece não mexe em nada**, e vai para uma lista
   no relatório ("Fase do card que eu não reconheci"). Chutar a etapa tira a
   pessoa da fila de trabalho do DP sem ninguém perceber — some calado é o
   pior jeito de errar.

A comparação é por pedaço do nome, sem acento e sem caixa ("desligad" pega
singular e plural), porque brigar por maiúscula perderia a pessoa inteira.

### ⚑ DECIDIDO E AINDA NÃO FEITO — O PONTO VAI CORTAR O VÍNCULO COM A PLANILHA

> *"Assim que eu conseguir importar tudo do pipefy e das fichas, quero cortar
> o vínculo com a planilha."* (16/11/2026)

Isto importa para o ERP mesmo sendo do ponto, porque **o que destrava a
decisão é o cadastro daqui ficar completo**. Hoje o ponto usa como base o
Registro de Colaboradores (a planilha do Análise de SPs), e é de lá que saem
nome, celular, cargo, obra, admissão, situação e quem não bate ponto — não do
cadastro do ERP.

Virar a chave é um campo de escolha que já existe (Configuração do ponto,
"Base que o ponto usa"). **O trabalho é encher o cadastro antes.**

**Um buraco continua aberto, e ele é o que falta:**

- **A situação** (ativo / afastado / desligado). A planilha lê da "Fase Atual"
  do Pipefy; a importação de cards NÃO preenche `colaboradores.situacao`.

**O outro já foi tapado no mesmo dia:** quem não bate ponto passou a sair do
**tipo de contrato** do cadastro (PJ e pró-labore não batem; CLT, temporário,
autônomo RPA, autônomo mensalista, jovem aprendiz e estágio batem), mais a
obra ESCRUSSAS. Antes disso, na base ERP, `nao_bate` era nulo e **ninguém
ficava de fora** — PJ bateria ponto no dia da virada.

⚠️ **E eu havia escrito aqui que sem telefone a pessoa não bate. Está errado**,
e ele corrigiu: quem bate é a obra, no aparelho da obra. O telefone serve para
a pessoa CONFERIR o ponto dela e para bater pelo próprio celular, que é
permissão de poucos. Sem telefone, ela bate normalmente.

O detalhe inteiro, com a ordem certa de fazer, está em `CONTEXTO.md` ›
Histórico de decisões, 16/11/2026.

### ⚑ 16/11/2026 (fim do dia) — CARGO E FUNÇÃO VIRAM UMA COISA SÓ, E O CARD PASSA A MANDAR

Duas decisões dele, no mesmo recado.

#### 1. *"Vamos chamar só de cargo e acabou"* — migração 105

Ele perguntou se cargo e função eram a mesma coisa, eu mostrei que não eram
mas se sobrepunham, e ele fechou. **Eram duas tabelas respondendo "o que a
pessoa faz"**, cada uma crescendo por um lado: dava para alguém ser "Pedreiro"
na função e "Servente" no cargo sem ninguém notar.

O `cargo` ganhou a **diária de referência**, que era a única coisa que só a
função tinha. Cada função virou cargo (mesmo nome = mesma coisa), quem tinha
função e não tinha cargo passou a ter o cargo equivalente, e o botão
"+ Função" da tela de Pessoal virou **"+ Cargo"**.

⚑ **O QUE A MIGRAÇÃO NÃO APAGA, E É A PARTE QUE IMPORTA.** Quatro consultas do
**PONTO** e uma do **PORTAL** fazem `LEFT JOIN funcoes f ON f.id = c.funcao_id`
para mostrar o nome. O ponto é aparelho homologado (REP-P) e mexer nele a
partir do ERP seria arriscar o que não precisa ser arriscado. Então:

- **`funcoes` virou uma VISÃO sobre `cargos`** — mesmos ids, mesmos nomes;
- **`colaboradores.funcao_id` virou cópia automática de `cargo_id`**, mantida
  pelo próprio banco (coluna gerada).

Resultado: **nenhuma consulta de outra área precisou mudar uma letra**, e todas
passaram a mostrar o cargo. Quem escreve, escreve só em cargo — o banco recusa
escrita em `funcao_id`, e por isso ela saiu do modelo do ERP.

⚠️ **Para quem mexer no ponto depois:** `funcoes` não é mais tabela, é visão.
`INSERT`/`UPDATE` nela falha. Se um dia o ponto precisar escrever função, ele
tem de escrever `cargos`.

#### 2. *"Eu quero que o que vier do pipe preencha o ERP"*

> *"Não adianta eu ter que já ter uma base e ter que preencher de novo."*

Estava ao contrário: a importação só preenchia campo **vazio**, e a caixinha
"regravar por cima" vinha **desmarcada**. Na carga inicial isso é o pior dos
mundos — **o Pipefy É a base**, e deixar o ERP "ganhar" com um valor pela
metade obriga a redigitar o que já existe.

Agora a caixinha nasce **marcada**: o card manda. **A proteção que fica de pé é
a que importa: NOME e CPF nunca são trocados por importação**, e a diferença
neles vira pergunta na fila. Trocar o nome de alguém na folha por uma leitura
torta só aparece quando o pagamento volta — isso não muda.

Quem quiser o comportamento antigo (só preencher o que está vazio) desmarca.

### ⚑ 16/11/2026 (à tarde) — A IMPORTAÇÃO DO PIPEFY: QUATRO DEFEITOS, UM DELES CRESCENDO SOZINHO

Ele rodou a importação dos cards de verdade, olhou a ficha de uma pessoa
(ALESON) e trouxe quatro coisas. **As quatro eram defeito, e três delas eram
da mesma família: o sistema sabia e não contava.**

#### 1. A data que não batia com ela mesma — e ele acertou o diagnóstico

A tela oferecia, como divergência a DECIDIR:

> Data de nascimento · No ERP **1988-03-30** · No card **30/03/1988**

Ele: *"o que não bateu na crítica ainda foi errada. ERP trabalhando com data em
padrão errado."* É a mesma data. O cadastro guarda data de verdade (e o
Postgres a escreve ano-mês-dia); o card escreve dia/mês/ano. A comparação era
letra por letra, então **toda pessoa com data de nascimento virava pergunta
falsa** — numa carga de 575, são 575 perguntas inventadas, e a divergência de
verdade afunda no meio delas. Uma fila cheia de ruído é uma fila que ninguém lê.

Agora data se compara como data, e **toda data que uma pessoa vê sai em
dia/mês/ano** — na tela e no relatório.

⚠️ **Mesmíssimo defeito que eu havia acabado de consertar na ficha do Fortes,
de manhã, neste mesmo dia.** Em dois importadores diferentes, pela mesma
causa: data que vem como texto comparada com data que vem do banco. Se
aparecer um terceiro importador, é a primeira coisa a conferir.

#### 2. Quatro arquivos recusados: "Tipo de documento desconhecido"

`FOTO-COLABORADOR` e `DOC-PESSOA-OUTRO` não existiam no banco de produção.

**A causa é da família do CREA e do seguro-garantia:** os **69** tipos de
documento moram no CÓDIGO (`core/arquivo/catalogo.py`) e só chegavam ao banco
quando alguém apertava um botão escondido na tela de Arquivo. Tipo novo subia
para o Render e ficava invisível até esse clique — que ninguém sabia que
precisava dar, porque nada avisava. **Banco recém-migrado tem SETE tipos.**

Agora o catálogo é aplicado junto com as migrações, no **mesmo botão
"Aplicar atualizações do banco"** que ele já aperta a cada publicação. Só CRIA
o que falta, nunca apaga nem desativa — tipo desligado à mão continua
desligado. E falhar ali não derruba as migrações, que já foram confirmadas
uma a uma: o catálogo é acessório, e acessório não pode fazer o principal
parecer quebrado.

#### 3. "JÁ TINHA" sete documentos, e a ficha estava vazia

Ele: *"não veio nada de documentos."*

A anotação de controle (`pipefy_importado`) é por **CARD**; o documento é de
uma **PESSOA**. Qualquer coisa que separe os dois depois — documento apagado à
mão, card casado com outra pessoa numa rodada antiga, cadastro refeito —
deixava a anotação de pé e o arquivo não. **E o defeito crescia sozinho:
quanto mais se reimportava, mais o sistema afirmava que estava tudo lá.**

Agora só conta como "já veio" o que AINDA ESTÁ na ficha daquela pessoa. O que
não estiver é baixado de novo — na dúvida, trazer de novo custa um download;
não trazer custa um documento que ninguém sabe que falta.

#### 4. "Me parece que não tá puxando é nada" — e ele não tinha como saber

O relatório mostrava o que ENTROU e calava sobre o resto. Então **"o card veio
vazio", "o ERP já tinha" e "o valor foi recusado" tinham exatamente a mesma
aparência: nenhuma linha.** Silêncio é a pior resposta de uma importação,
porque parece defeito mesmo quando é acerto — e foi o que aconteceu.

Entrou a seção **"Campos que NÃO foram preenchidos"**, com o motivo de cada um
e o que cada fonte diz. E a coluna "Campos" deixou de mostrar nome de banco
(`cargo_id` virou "Cargo").

#### E o cargo, que ele pediu

> *"Queria que o cargo fosse preenchido por essa importação também."*

Estava de fora porque no Pipefy o cargo é um CONECTOR (o card guarda o id de
um registro de lá). Mas o campo devolve o NOME, e nome casa com o cadastro de
cargos daqui.

**O casamento é EXATO, de propósito:** cargo decide piso da convenção, CBO,
riscos e EPI — "parecido" aqui vira salário errado e EPI errado. Ou o nome é o
mesmo (sem acento e sem caixa, que é diferença de digitação), ou não entra e o
relatório diz **o nome que veio no card**, para alguém criar o cargo ou
corrigir a origem. Antes isso seria um beco sem saída: o cargo não vinha e não
havia como saber por quê.

#### O efeito colateral nos testes, para quem vier depois

Aplicar o catálogo junto com as migrações quebrou seis arquivos de teste: eles
criavam à mão tipos que agora JÁ EXISTEM (`CONTRATO-OBRA`, `FOLHA`,
`CERTIDAO`), e o banco recusava a chave duplicada. Passaram a usar `merge` em
vez de `add` — ajusta o que existe, cria o que falta.

⚠️ **E tem uma armadilha no `merge` que custou uma rodada:** ele só sobrescreve
o que o objeto traz ESCRITO. Como no catálogo de verdade o contrato VENCE, o
tipo continuava exigindo validade e o teste falhava por um motivo que não tinha
nada a ver com o que ele defendia. Por isso os testes agora escrevem
`vence=False` de propósito.

#### ⚑ CARGO E FUNÇÃO NÃO SÃO A MESMA COISA — ele perguntou no mesmo dia

> *"Dentro do cadastro existe o campo cargo. Na tela de pessoal existe o botão
> função. São a mesma coisa?"*

| | O que é | O que carrega | Quem usa |
|---|---|---|---|
| **Função** (`funcoes`) | o que a pessoa faz NA OBRA | nome + **diária de referência** | o diário de obra (efetivo do dia) e o pagamento de diarista |
| **Cargo** (`cargos`) | o cargo REGISTRADO | nome + **CBO**, descrição, riscos, EPIs, ligado à convenção | a folha, a contabilidade, o PPRA/EPI |

Não são a mesma coisa, mas **se sobrepõem**, e isso é dívida registrada: as
duas respondem "o que a pessoa faz", e hoje dá para uma pessoa ser "Pedreiro"
na função e "Servente" no cargo sem ninguém notar. A importação preenche o
**cargo**, que é o do registro. **Vale decidir com ele, um dia, se função vira
só um apelido do cargo com diária** — não mexi nisso porque fundir os dois
mexe no diário de obra, que é papel assinado.

### ⚑ 16/11/2026 — A FICHA DO FORTES ENTRA DIRETO DO PDF, SEM IA

Ele mandou a ficha ("Registro de Empregado") que estava devendo e pediu a
reorientação de como fazer as importações. **A ficha mudou a recomendação.**

#### O que eu ia recomendar, e por que caiu

Ia recomendar exportar PLANILHA do Fortes em vez de ler 575 PDFs: leitura por
IA custa dinheiro e erra justamente onde o erro é caro — PIS e CTPS têm onze
dígitos, e um algarismo trocado só aparece quando o INSS reclama.

**Abrindo o arquivo, a recomendação caiu: a ficha é PDF GERADO pelo Fortes,
com camada de texto.** O número está escrito lá, exato. Ler é achar o rótulo e
pegar o que vem depois — custo zero, erro zero. Ele decidiu: *"como eu já tenho
as fichas aqui, eu quero trabalhar com as fichas mesmo."*

⚠️ **Ficha DIGITALIZADA não tem essa camada**, e aí a leitura devolve a página
como ilegível com o número dela, em vez de adivinhar.

#### Quem manda em qual campo — decisão dele, 16/11/2026

| | Quem manda | Palavra dele |
|---|---|---|
| PIS, CTPS, admissão, salário, demissão, código do Fortes | **a ficha** | *"concordo em relação ao Fortes mandar em PIS, CTPS, admissão, salário, demissão"* |
| nome, nome do pai e da mãe, nascimento | **o ERP** — e a ficha é LIDA assim mesmo | *"o ideal é que quem mande seja nós (…) mas eu gostaria que fosse feita a leitura também, para saber, porque às vezes o pessoal pode errar"* |
| **cargo** | o ERP, e a ficha nem é lida | *"o cargo a gente vai utilizar a nossa nomenclatura. A dele está feia"* |
| **telefone** | ninguém — não entra | *"o telefone não é o da contabilidade, eu não sabia nem que eles tinham aí, então ignora isso aí"* |

E o que o ERP não guarda **fica na ficha**: matrícula do eSocial, etnia/raça,
título de eleitor, CIPA, exame médico, jornada, contribuição sindical. Ele:
*"o que a ficha tem a mais que no ERP, deixa na ficha. A gente não precisa."*

⚑ **O TELEFONE TINHA MOTIVO DOBRADO PARA FICAR DE FORA**, e eu havia achado
isso antes de ele decidir: na ficha o DDD está num campo ("Fone: 85") e o
número noutro ("Celular: 89355012"), e o celular tem **oito dígitos** — falta o
9 que entrou em 2016. Importar encheria o cadastro de telefone que não
completa, bem no campo que acabou de virar obrigatório.

#### Como a ficha acha a obra — e a migração 104

Pelo **Setor**: "164.01 - OBRA ESCVARZEA CONST EEM COM 12 SALAS/SETOR". O
número é o centro de custo DA CONTABILIDADE. Ele: *"em relação a setor, eu
criei, está na planilha C. Diários, tem a coluna Centro de Custo da
Contabilidade. E é exatamente esse setor aí. Ou seja, nós vamos continuar com
a nossa nomenclatura e a contabilidade tem a dela também. A gente manter as
duas."*

**Migração 104** põe `obras.centro_custo_contabil`, e a importação da C.
Diários passa a trazer essa coluna — que já existia na planilha e era lida e
descartada por não ter onde morar. Ela é a ponte entre "094" (nosso) e "164.01"
(deles). Casa pelo NÚMERO, nunca pelo nome escrito à mão.

⚠️ **Centro de custo sem obra no ERP não derruba a importação**: a pessoa entra
sem obra e o relatório diz qual número não tem dono. E quando a ficha aponta
uma obra diferente da que o ERP diz, **nada é mudado** — só se avisa que os dois
sistemas discordam.

#### Três erros meus, pegos na primeira leitura da ficha real

Ficam escritos porque são a cara do problema de ler papel por rótulo:

1. **A série da CTPS vinha "00001 DV:"** — o rótulo seguinte colava no valor,
   porque eu só cortava em espaço DUPLO e a ficha usa espaço simples ali.
2. **A UF da CTPS vinha a do EMPREGADOR.** "UF:" aparece SEIS vezes na ficha
   (empregador, naturalidade, endereço, CTPS, RG, órgão de classe) e eu pegava
   a primeira. Todo mundo entraria com a UF da BWS, e ninguém notaria enquanto
   as duas fossem CE.
3. **O salário vinha o último ESCRITO, não o último por DATA.** A ficha escreve
   quatro por linha e a ordem do papel é a de leitura, não a do tempo: a pessoa
   entraria ganhando 2.230,00 (06/2025) quando ganha 2.382,00 (06/2026).

#### Três defeitos pegos exercitando a tela, e nenhum deles aparecia em teste

1. **Data e dinheiro saíam do jeito do banco**: o relatório mostrava
   "2014-03-12" e "2382.00". Quem confere a importação está conferindo CONTRA
   O PAPEL, e o papel diz 12/03/2014 e 2.382,00. **E por trás do feio havia
   coisa pior:** a ficha entrega a data como TEXTO e o cadastro guarda como
   DATA — comparados crus, nunca batiam, e a admissão de todo mundo entrava
   como "mudança" em toda importação. O relatório prometeria 575 mudanças
   onde não havia nenhuma, e quem conferisse deixaria de confiar nele — que é
   a única coisa que protege a gravação.
2. **Campo VAZIO no ERP virava pergunta** — e isso teria sido um desastre
   silencioso. Nome do pai, nome da mãe e nascimento quase nunca estão no
   cadastro; tratá-los como "o ERP manda" abria uma pergunta para cada um, em
   cada ficha: 575 fichas viravam mais de mil perguntas sobre dados que
   ninguém tinha, e a fila de divergências — que existe para o caso raro —
   ficaria inútil. **A regra passou a ser: campo vazio a ficha PREENCHE;
   campo com valor diferente vira pergunta e nada muda.** Não há o que
   defender num campo vazio. A decisão dele ("quem manda somos nós") continua
   valendo inteira onde existem duas respostas.

Fica escrito porque o primeiro é feio e o segundo é caro, e nenhum dos dois
aparece em teste de regra de negócio: só aparece abrindo a tela.

#### ⚑ O HISTÓRICO NÃO VEM, E ISSO ESTÁ DECIDIDO (16/11/2026)

Eu tinha relatado como "o maior desperdício desta entrega" o fato de a ficha
trazer treze mudanças de salário e a importação aproveitar só a última. **Ele
fechou a questão, e a resposta é que não é desperdício nenhum:**

> *"A ficha de cadastro ela vai ter mais dados que a gente precisa. Só da parte
> cadastral mesmo e das informações necessárias para encaminhamento para a
> contabilidade. O sistema que vai armazenar esses históricos de salário, de
> admissões, etc. e tal, é lá. Então, é desnecessário."*

**O ERP guarda o estado de HOJE** de cada pessoa, mais o que é preciso para
encaminhar à contabilidade. **A história fica no Fortes**, que é o sistema de
folha. Não é limitação a vencer depois — é divisão de trabalho, e quem for
mexer aqui não deve "melhorar" isso.

⚑ **Consequência que virou trava de código:** a importação **não escreve** em
`colaborador_alteracoes`. Aquela tabela é o que a BWS DECIDIU — promoção,
transferência, com motivo e justificativa de alguém. Uma importação de 575
fichas despejaria ali 575 "alterações de salário" que ninguém decidiu, e a
lista que é consultada viraria lixo. Já era assim (a importação usa `salvar`,
não `registrar_alteracao`), mas agora **há teste segurando** — porque isto
passou a ser regra dele, e regra sem teste some na primeira refatoração.

#### O que NÃO foi feito, e por quê

**Criar gente nova pela ficha nasce DESLIGADO** (`criar_novos`). A ficha tem o
bastante para criar alguém, mas não traz cargo — ele recusou a nomenclatura do
Fortes —, nem telefone, nem chave Pix, que são obrigatórios no cadastro de
hoje. Quem nascesse por aí ficaria incompleto, e cadastro pela metade é dívida
que ninguém paga. **Quem diz QUEM existe continua sendo a exportação do Pipe**;
a ficha diz o que o Fortes sabe sobre quem já existe. O relatório conta quantas
fichas são de gente que o ERP não tem, para a decisão ser com número na mão.

#### O campo na ficha da obra, acrescentado depois

O centro de custo da contabilidade nasceu vindo só da planilha C. Diários — e
isso deixava um buraco: obra cadastrada À MÃO no ERP nunca teria o número, e
toda ficha daquela obra entraria sem obra, sem ninguém entender por quê. Ele
agora é um campo da ficha da obra (aba Cadastro), com a dica dizendo para que
serve. É a mesma lição do seguro-garantia e do CREA: campo que o sistema USA e
não tem onde ser digitado vira defeito invisível.

#### Onde isto vive

- `core/importadores/fichas_fortes.py` — a leitura e a importação.
- `scripts/migracoes/104_centro_de_custo_da_contabilidade.sql`.
- `core/importadores/obras_cdiarios.py` — passa a trazer a coluna.
- Tela: Colaboradores › **Importar fichas do Fortes (PDF)**, com "conferir sem
  gravar" antes.
- A divergência de nome vai para a fila que JÁ EXISTE (`cadastro_divergencias`,
  migração 102), com `origem = 'FORTES'` — uma segunda lista de pendências
  seria uma segunda lista para alguém esquecer de olhar.
- Testes: `tests/test_fichas_fortes.py`, com a ficha real **anonimizada** em
  `tests/dados/` (teste não guarda CPF, PIS nem RG de pessoa de verdade).
- Ficha da obra: campo "Centro de custo da contabilidade" (`erp_obras.html`),
  gravado e devolvido pela rota da obra.

#### ⚠️ Nota de ambiente, para quem pegar a próxima sessão

A máquina desta sessão foi recriada em 16/11/2026 e perdeu QUASE TODAS as
bibliotecas (requests, boto3, gspread, lxml, dropbox, qrcode, erpbrasil…). A
primeira rodada da suíte deu 512 falhas e 213 erros que **não eram do código**:
eram importações quebradas. Duas armadilhas, porque custaram tempo:

1. **`pip` e `python` apontavam para versões diferentes do Python** (3.13 e
   3.11). `pip install` dizia "instalado com sucesso" e o `python` continuava
   sem achar nada. O certo é `python3 -m pip install`.
2. **`docopt` não compila nesta máquina** (vem junto com o `num2words`) e
   derruba a instalação INTEIRA, porque o pip resolve tudo antes de instalar.
   O jeito: instalar o `requirements.txt` sem o `num2words`, e depois ele
   sozinho com `--no-deps`.

Suíte verde de novo depois disso. **Falha em massa em áreas que você não
tocou é quase sempre ambiente, não código** — vale conferir uma importação
antes de caçar defeito.


### ⚑ 15/11/2026 (terceira olhada dele) — O PORTAL: TEXTO QUE NÃO SE ENTENDE, CPF SEM CRÍTICA E CAMPO QUE NÃO ESPERA

Ele voltou com três coisas, e acertou o diagnóstico da terceira: *"eu acho que
você não viu isso direito"*. As três estavam no **portal** — e o padrão do meu
erro é o mesmo das duas anteriores: eu conferi a tela que estava construindo
(a do DP) e não a que a obra usa.

**1. "Sai do documento" não é explicação.** Ele: *"não dá para compreender o
texto que está. Por exemplo, tem nome completo, aí embaixo tem 'sai do
documento'. Que diabo de explicação é essa?"*

Era taquigrafia minha: eu querendo dizer "não precisa digitar, a leitura do
papel preenche" e escrevendo uma frase que não diz nem uma coisa nem outra.
Reescritos os SEIS recados daquele bloco. Agora: *"não precisa digitar: anexe
o documento de identificação aqui embaixo e este campo se preenche sozinho."*

**2. O CPF não era criticado no portal.** Ele: *"o nome está pesquisável, o
CNPJ, o CPF vai ser criticado se a pessoa já existir?"*

**Não era — e esse é o pior caso:** a obra preenchia o cadastro inteiro,
fotografava os três documentos, e só ao enviar descobria que a pessoa já
existe. Na tela do ERP o aviso chegava no quarto dígito desde 06/11/2026; no
portal, que é por onde a obra trabalha, não chegava nunca.

Entrou `/erp/portal/api/conferir-cpf` (autenticação do portal, 401 para quem
não entrou, devolve só existe/nome/situação) e a crítica aparece embaixo do
campo **dizendo o que vai acontecer**: ativo barra o envio, desligado avisa que
o pedido vai como readmissão, livre segue.

⚑ **O NOME NÃO É PROCURADO, e é escolha.** Duas pessoas podem ter o mesmo
nome, e o mesmo nome se escreve de três jeitos: procurar por nome daria "já
existe" para homônimo e "não existe" para quem foi cadastrado abreviado. Quem
identifica é o CPF.

⚑ **E O PORTAL NÃO TEM O `api()` DO ERP.** Ele é página solta, não estende o
`erp_base.html`, e tem o ajudante próprio (`chamar`). Eu usei o do ERP: o erro
caiu calado no `catch` e a crítica simplesmente não aparecia, sem nada no
console. Só o navegador mostrou.

**3. O desligamento exibia os dois campos.** Ele: *"já exibe data do aviso
prévio e data de saída (…) os campos têm que ser ocultados condicionalmente,
como era no Pipefy."*

Eu escondia o campo do outro vínculo **depois** de escolher a pessoa, e antes
disso deixava os dois à mostra — aviso prévio (de carteira) e data de saída (de
prestador) juntos, como se fossem duas perguntas do mesmo caso. Agora, sem
saber de quem é o pedido, aparece só a escolha da pessoa e a observação; o
resto nasce quando o sistema já sabe quem é. Vale no portal e na tela do DP.

#### Dois defeitos achados ao conferir, os dois do MESMO feitio

E o feitio é o que importa registrar: **rótulo que a tela mostra x código que o
banco guarda.**

- **O tipo de contrato nunca abria.** A condição estava escrita com
  "PRESTADOR" (o código, porque é com ele que o SERVIDOR compara) e a caixinha
  manda "Prestador de Serviço". Em "CTPS" os dois são iguais — e foi por isso
  que passou na conferência. A tela passou a traduzir, e a trava de
  `test_dp_pedidos_condicionais.py` passou a cobrar isso em `visiveis_se`
  também, como já cobrava nos outros dois mapas.
- **A lista dele vinha com as nove opções.** A tela apontava para
  `tipos_contrato` — a lista que serve para LER ficha antiga — em vez de
  `tipos_contrato_prestador`. Agora são seis nas três telas.

#### Uma trava aprendeu a ver mais

`test_telas_javascript.py` acusou dois ids que existem de verdade
(`c-vinculo`, `c-contrato`), porque eles são criados dentro de `lista()` e não
aparecem escritos como `id="..."` no arquivo. Ela passou a reconhecer os ids
que `lista()`, `campoTexto()`, `campoData()` e `sim_nao()` criam. A regra não
afrouxou — o id continua tendo de ser criado em algum lugar; o que mudou é que
ela conhece mais um jeito de criar. Exceção escrita à mão deixaria a próxima
tela errar de novo.

### ⚑ 15/11/2026 (depois de publicar) — DOIS ERROS MEUS QUE ELE VIU NA PRIMEIRA OLHADA

Publiquei, ele abriu, e achou duas coisas em minutos. As duas valem registro
porque o padrão de erro é o mesmo nas duas: **eu consertei o lugar onde fui
olhar, não o lugar onde o defeito morava.**

#### 1. O tipo de contrato aparecia para quem tem carteira

Ele: *"Você ainda errou no tipo de contrato. CTPS não abre tipo de contrato,
porque já é CLT. Então não tem CTPS Pró-labore, PJ. Tá errado. Tem que ocultar
o campo. Abre o campo só se for prestador de serviço."*

**Onde eu tinha consertado:** no formulário de PEDIDO do DP, que era a tela
que eu estava construindo.

**Onde o defeito estava:** também na FICHA DA PESSOA (Colaboradores › Vínculo
e pagamento), que é onde o DP de fato cadastra gente — e lá o campo aparecia
sempre, com as NOVE opções, inclusive as de CLT. Dava para gravar alguém de
carteira com tipo de contrato "PJ", e aí a ficha dizia duas coisas que se
contradizem sobre o mesmo vínculo; quem fosse ler depois (a folha, a
contabilidade, um relatório) não teria como saber qual valia.

**Como ficou:** o campo nasce FECHADO e abre só quando o vínculo é prestador —
nas duas telas. A diferença entre "esconder quando é CTPS" e "só abrir quando
é prestador" parece a mesma e não é: na primeira, o campo fica à mostra
enquanto ninguém escolheu nada, e alguém responde "PJ" antes de dizer que é
CTPS. Trocar para carteira LIMPA o campo, de propósito.

A lista encurtou para os SEIS de prestador, e a fonte é uma só
(`TIPOS_CONTRATO_PRESTADOR`, em `core/cadastros/pessoas.py`). As duas opções
de CLT continuam entre os valores aceitos, para LER ficha antiga.

#### 2. A empresa: a terceira vez que ele cobrou o mesmo assunto

Ele: *"Em relação à empresa, CNPJ da empresa, você continua errando. Você está
pegando do cadastro do colaborador, eu acho. Tem que pegar do cadastro das
empresas do ERP. Lá já estão cadastradas 4 empresas. E continua aparecendo
errado, ou seja, não está sendo usado o cadastro correto. A base correta."*

**A lista VINHA do cadastro de Empresas.** O erro era o **CAMPO**: ele pedia um
CNPJ ("CNPJ para Admissão"), então a consulta só podia oferecer empresa com
CNPJ preenchido — e a **C3 está cadastrada sem CNPJ**. Quatro cadastradas,
três aparecendo.

**O que eu fiz na cobrança anterior, e por que não resolveu:** escrevi embaixo
do campo quem havia ficado de fora e por quê. Isso EXPLICA o sintoma e mantém
o defeito — e o defeito era o campo existir.

**Como ficou:** o campo é a **EMPRESA**, não o CNPJ. O pedido guarda o número
da empresa (`empresa_id`), igual à ficha da pessoa já fazia; o CNPJ é um dado
dela, que o cadastro dela guarda e o sistema busca ao gravar. As quatro
aparecem, e a que está sem CNPJ aparece **dizendo** que está — nas duas telas e
no portal. Cadastrar o CNPJ que falta volta a ser arrumar o cadastro da
empresa, e não condição para abrir um pedido.

⚑ **E A LISTA DE SOCORRO FOI APAGADA.** Havia TRÊS empresas escritas dentro do
código, usadas quando a consulta não achasse nada — e três era exatamente o
número que ele reclamou de ver, nas duas vezes. Nunca confirmei se era isso que
aparecia, mas o risco não se justifica: lista inventada que parece certa é pior
que lista vazia, porque ninguém desconfia dela. Agora, sem cadastro, a lista vem
vazia e a tela diz o que fazer.

#### A lição, porque ela não é destas duas telas

**Campo que pede um dado DERIVADO de um cadastro vai sempre excluir quem está
com esse dado em branco.** "CNPJ para admissão" não é a pergunta: a pergunta é
"por qual empresa?". Quando a pergunta é a entidade, o cadastro dela pode estar
incompleto sem desaparecer da lista.

E: **quando ele reclama de uma tela, a mesma regra provavelmente vive em
outras duas.** O tipo de contrato estava no pedido, na ficha e no portal. Da
próxima vez, procurar as três ANTES de dizer que está pronto.

Testes: `tests/test_dp_pedidos_condicionais.py` ganhou cinco casos sobre a
empresa — entre eles o que exige que a empresa SEM CNPJ apareça na lista, e o
que proíbe CNPJ escrito dentro do código.


### ⚑ 15/11/2026 — OS FORMULÁRIOS DO DP PASSAM A SE AJUSTAR AO CASO

Pedido longo dele, com seis decisões no mesmo texto, e todas atacam o mesmo
defeito: **o formulário perguntava coisa que não se aplicava, ou obrigava a
pessoa a escolher o tipo certo antes de saber a diferença entre eles.**

Ele fechou com *"rode aí tudo, faça as perguntas para esclarecer alguma coisa
que não ficou direito, e vamos para frente"*, e respondeu quatro perguntas:

1. **Obra**: *"admissão nova ou de colaborador demitido tem que ter a obra.
   Demais não precisa."*
2. **Atestado**: acima de 15 dias o sistema abre o afastamento sozinho.
3. **Desligado que vira prestador**: continua demitindo e readmitindo — com
   uma trava para o esquecimento não ser silencioso.
4. **Desligamento**: um tipo só, com os campos saindo do vínculo da pessoa.

#### O que mudou, item por item

**Um desligamento só.** O tipo "Desligamento de Prestador de Serviço" saiu da
caixinha. Escolhida a pessoa, o sistema lê o vínculo dela no cadastro: carteira
mostra forma de desligamento e aviso prévio; prestador mostra só a data de
saída. A regra mora em `TIPOS["DESLIGAMENTO"]["por_vinculo"]` e é lida pelos
três que precisam dela — a tela (para mostrar), o `abrir` (para recusar) e o
checklist (onze passos de rescisão para CTPS, três para prestador).

**Readmissão deixou de ser um tipo.** No cadastro, o CPF decide: se já existe
alguém DESLIGADO com aquele CPF, o sistema oferece a readmissão e o mesmo
pedido se converte — o atendimento reabre o vínculo em vez de criar ficha nova.
Antes era recusa seca, e quem não soubesse que existia um tipo chamado
Readmissão tentava de novo com o nome escrito diferente: nascia a segunda ficha
da mesma pessoa. CPF de quem está ATIVO continua sendo recusa (não há o que
readmitir; há ficha para corrigir).

**Vale-transporte virou opção da ajuda de custo**, que é o que ele já era na
lista de categorias. Entrou a pergunta que faltava: descontar em folha ou a
empresa absorve.

**O cadastro ficou condicional.** CTPS esconde "pagamento" e "valor do mês"
(em carteira o valor é o da convenção) e esconde "tipo de contrato" (é sempre
CLT); prestador passa a exigir o tipo de contrato — PJ, autônomo RPA, autônomo
mensalista, jovem aprendiz, estágio, pró-labore — e diarista/mensalista. "Valor
do mês" só aparece para mensalista. **Telefone, chave Pix e valor da diária
ficaram obrigatórios**, pela mesma razão dos documentos: sem telefone ninguém
avisa a pessoa de nada e sem Pix ela não recebe.

**Cada opção de categoria tem a conta escrita embaixo do campo** — "Mensal" e
"Mês" ficavam lado a lado dando contas diferentes, e nada escrito.

**A obra só é perguntada onde não há de onde tirá-la**: cadastro novo e
readmissão. Nos outros onze tipos ela sai da ficha da pessoa.

#### A trava do bug do ponto

O desligamento de carteira passou a perguntar, **obrigatoriamente**, se a
pessoa continua trabalhando. Respondido "sim, como prestador": o checklist do
DP ganha dois passos ("abrir a readmissão — SEM ela o ponto não aceita a pessoa
no dia seguinte") e a tela de Solicitações mostra, acima da fila, a lista de
**readmissões que ninguém fez** (`readmissoes_esquecidas`).

O mecanismo do bug que ele relatou: desligar corta o acesso ao aparelho da obra
na data de saída; readmissão esquecida = a pessoa aparece para trabalhar e não
consegue bater, e quem descobre é a obra, às sete da manhã, sem saber o motivo.
A pergunta é obrigatória de propósito — pergunta opcional sobre algo que, se
esquecido, deixa alguém sem bater o ponto é pergunta que não foi feita.

#### O atestado de mais de 15 dias (área do PONTO)

`app/apps/ponto/core/afastamento_longo.py`, chamado quando um ATESTADO termina
aprovado. Soma os dias de atestado aprovado da pessoa na janela de 60 dias; se
passou de 15, abre um AFASTAMENTO **aguardando o DP** — não aprovado.

Os primeiros 15 dias são da empresa; do 16º em diante o benefício é do INSS. A
soma pega o caso que escapa: quatro atestados de cinco dias não chamam atenção
nenhum, juntos passam do limite. **Nasce como pedido, e não aprovado**, porque
afastamento aprovado muda o que a folha paga e a soma legal vale para a MESMA
doença — coisa que só quem lê o atestado sabe. Declaração de comparecimento
fica fora da conta (é consulta de horas, não dia de doença).

⚠️ **Isto mexeu em `app/apps/ponto/`**, que é outra área. A mudança é de dois
lugares só: o módulo novo e um `elif` em `core/ocorrencias.py::_aplicar`,
dentro de um `try` — defeito na regra nova não pode desfazer a aprovação do
atestado. Registrado também no `HISTORICO.md` do ponto.

#### Cinco defeitos achados no caminho, e quatro deles só o navegador pegou

1. **A caixinha de obra do DP estava VAZIA** — a tela monta a lista com
   `obras` da rota `/erp/api/colaboradores/opcoes`, e essa chave **nunca
   existiu** lá. Como a obra passou a ser obrigatória em 10/11/2026, **não
   havia como abrir um pedido de cadastro de colaborador desde então**: o
   pedido mais importante da fila estava impossível, e a tela não dizia por
   quê. A rota agora manda as obras, respeitando o recorte de quem é preso a
   obra.
2. **Toda caixinha vinha com a primeira opção já escolhida**, porque faltava a
   opção vazia na frente. Em "Categoria Auxílio Alimentação" isso concedia
   "Segunda à quinta" a todo cadastro novo, calado. Em "Forma de Desligamento"
   era pior: dava para confirmar sem escolher nada e o pedido saía como "A
   pedido do colaborador" — a forma que não paga aviso nem multa.
3. **Duas listas para a mesma categoria de auxílio**: a do DP, com os rótulos
   do Pipe ("Vale Transporte"), e a do cadastro, com os códigos que a coluna
   guarda ("VALE_TRANSPORTE"). A tela usava uma e o pedido gravava a outra, e
   o atendimento não tinha como aplicar o benefício. Agora a fonte é o
   cadastro, que é de onde a folha lê.
4. **Os ouvintes de um diálogo sobravam para o seguinte.** O `perguntar()` do
   `erp_base.html` reaproveitava a mesma janela, e `addEventListener` acumula:
   com campos condicionais, a janela de escolher o tipo e a do formulário
   rodavam as duas regras, a antiga mexendo nos campos da nova pela POSIÇÃO.
   Agora a janela nasce nova a cada pergunta — quem não existe não escuta.
5. **Escolher um prestador escondia o campo de escolher a pessoa**: ele não
   constava da lista de campos do vínculo, e a regra o tratou como campo do
   outro vínculo.

Também saiu de circulação, nas caixinhas de pedido novo, a opção "Cartão" do
transporte, que ele aposentou em 05/11/2026 e continuava à escolha.

#### Onde isto vive

- `core/pessoal_solicitacoes.py` — `por_vinculo`, `ocultos_se`, `visiveis_se`,
  `campos_do_tipo`, `obrigatorios_do_tipo`, `campos_do_dp_do_tipo`,
  `checklist_do_tipo`, `readmissoes_esquecidas`, `EXPLICACAO_DA_OPCAO`.
- `templates/erp_base.html` — o `perguntar()` passou a aceitar campo
  condicional (`mostrar_se`), dica que muda (`dica_de`) e obrigatoriedade que
  muda (`obrigatorio_se`). Mora no ajudante, e não na tela do DP, pela mesma
  razão da máscara de CNPJ: tela nova nasce com isto de graça.
- `templates/erp_dp_solicitacoes.html` — monta as condições do que o servidor
  manda; nenhuma regra escrita na tela.
- `core/auth/permissoes.py` — ação nova `conferir_cpf_colaborador`, implicada
  por `editar_colaboradores` e `solicitar_dp`. Antes a conferência de CPF
  exigia `editar_colaboradores`, que a obra não tem: o aviso não aparecia para
  quem mais precisa dele.
- `app/apps/ponto/core/afastamento_longo.py` — a regra dos 15 dias.
- Testes: `tests/test_dp_pedidos_condicionais.py` (30) e
  `tests/test_ponto_atestado_longo_banco.py` (8).

#### O que ficou de fora, e o que eu assumi

- **"Mês" entrou na lista de transporte** (a alimentação já tinha as duas).
  Sem isso não havia como pagar um valor cheio de transporte: quem quisesse
  escolhia "Mensal" e o valor saía multiplicado pelos dias do mês. É só
  acrescentar valor numa coluna TEXT, sem migração.
- **A pergunta "continua trabalhando?" é obrigatória** no desligamento de
  carteira. Custa um clique no desligamento comum; o esquecimento custa uma
  obra parada às sete da manhã. Se ele achar ruim, troco para opcional com
  "não" pré-marcado.
- **O afastamento aberto pelo sistema começa no dia que estourou a conta** e
  termina no último dia do atestado. Com atestados picados essa data é um
  ponto de partida, não a verdade — o DP ajusta, e é por isso que o pedido
  nasce aberto.
- **Não mexi** em: segunda via de crachá, planilhas de cadastro, contrato/
  etiqueta/termos e documentação de rescisão — ele disse que "não importam".
- **Não verificado em produção**: nada disto rodou com dado real. Rodou na
  cópia local, tela por tela, no navegador.


### ⚑ 15/11/2026 — O CONTRATO DE EXPERIÊNCIA PASSA A CRITICAR O DESLIGAMENTO

Ele: *"se é encerramento de contrato de experiência, nós temos essa
informação, nós temos campo para ela na base de dados (…) a gente pode
contratar 45 mais 45, 30 mais 60, 60 mais 30, ou pode contratar 90 dias direto
(…) eu quero facilitar a seleção do tipo de desligamento."* E: *"quando é
encerramento de contrato de experiência, eu não preciso dar aviso. Então essa
data de aviso já se torna desnecessária, concorda?"*

**Concordo, e é direito, não preferência.** O contrato de experiência acaba
porque o prazo acabou; aviso prévio existe para quem ROMPE antes do fim (CLT,
art. 481). Exigir a data obrigava a pessoa a inventar uma — e data inventada
vira conta errada na rescisão.

**Tudo sai de dois campos que JÁ EXISTIAM e ninguém usava:**
`colaboradores.admissao` e `colaboradores.contrato_experiencia` (migração
086). Sem tabela nova. A regra mora em `core/pessoal_experiencia.py`:

- lê o arranjo pelos NÚMEROS, não pelo texto ("45+45 dias", "45 + 45" e
  "45 dias, prorrogável por mais 45" são a mesma coisa — o cadastro tem as
  três grafias, vindas da planilha, do Pipe e da digitação);
- **o primeiro dia conta**: 45 dias a partir de 1º de março acabam em 14 de
  abril, não em 15. Um dia de erro aqui é a diferença entre encerrar no prazo
  e romper o contrato antes;
- diz a FASE de hoje (primeira parte, prorrogação, ou já venceu) e escreve a
  frase em português, que é a mesma na tela e no papel;
- **contrato vencido avisa que virou prazo indeterminado** — e aí o
  desligamento não é mais encerramento de experiência. É o aviso que evita o
  pedido errado;
- número acima de 90 no cadastro é ignorado: é o teto da CLT, logo é erro de
  digitação, e tratá-lo como prazo faria o sistema avisar a data errada.

**Onde isso aparece:** ao escolher a pessoa em qualquer pedido, a busca passou
a mostrar **vínculo, tipo de contrato, data de início e a situação do contrato
de experiência**. Era outro pedido dele do mesmo dia: *"na hora que selecionar
o colaborador, a gente já sabe que tipo de colaborador ele é — isso o sistema
já tem que informar."*

⚠️ **A TRAVA DO AVISO PRÉVIO MORA NO SERVIDOR**, em `exigencias()`, não só na
tela: tela esconde campo, servidor é que recusa pedido. E `exige_aviso_previo`
aceita **o rótulo e o código** (a tela manda "Encerramento de Contrato de
Experiência", o servidor trabalha com "FIM_EXPERIENCIA") — valer só um dos
dois faria a tela esconder o campo e o servidor continuar exigindo, que é o
pior desfecho: a pessoa não vê onde preencher nem consegue enviar.

**25 provas** em `tests/test_contrato_experiencia.py`, incluindo a virada de
fase dia a dia e a concordância entre tela e servidor.

### ⚑ 15/11/2026 — O DIÁRIO NO CELULAR, e o quadro do mês como porta da tela

Ele abriu o diário no celular: *"ele está abrindo tal qual no computador. Só
que no computador a gente tem uma tela ampla (…) aqui não é local de gestão, é
local apenas de lançamento de informação."* Cinco coisas saíram daí.

**1. O QUADRO DO MÊS virou a tela inicial.** Ele descreveu o que já usa:
*"uma planilha, cada coluna é um dia, dia 1, dia 2, até o final do mês, e cada
dia tem uma marcação dizendo se está ou não preenchido. Você bate o olho e já
visualiza exatamente todos os dias que estão faltando. E a partir dessa
informação, clicar e já ir direto para o dia."* É isso: obras nas linhas, dias
nas colunas, as MESMAS cores do calendário de uma obra, e o clique no quadrado
vermelho abre aquele dia daquela obra. A primeira coluna fica presa ao rolar
para o lado, senão no dia 25 ninguém sabe mais de que obra é a linha.

**2. A TELA NÃO ABRE MAIS NUMA OBRA.** *"Não fica legal entrar na tela já da
primeira obra. Inclusive, no próprio computador também."* Entrando pelo
quadro, não há obra escolhida — e a obra se escolhe pelo dia que falta, que é
o caminho de quem vai preencher.

**3. O MÊS EM PORTUGUÊS.** *"No filtro, o mês está 2026-11. A gente está no
Brasil, então é para ser 11/2026."* O campo `type="month"` escreve no formato
do NAVEGADOR e não há como mandar nele — num aparelho configurado em inglês
sai "2026-11". Viraram duas caixinhas, mês por nome e ano, que escrevem certo
em qualquer aparelho e ainda são mais fáceis de tocar.

**4. A BUSCA DE OBRA FUNCIONA NO CELULAR.** *"Eu botei o nome de uma obra e ele
não… aí eu tenho que clicar. No computador você começa a escrever e já vai
exibindo (…) e no celular não aparece."* A busca da casa filtra as opções
DENTRO do `<select>`, e no celular o `<select>` só mostra a lista depois de a
pessoa tocar nele — digitar parecia não fazer nada. Agora os achados aparecem
na própria coluna e se tocam.

**5. NO CELULAR, O RELATO VEM PRIMEIRO.** *"O cabeçalho, aquilo ali são muitas
informações (…) bastava a obra. Efetivo do dia, de forma mais resumida."* Na
tela estreita a ordem muda — relato, fotos, equipamentos, fiscalização, e só
depois a ficha da obra e o efetivo, os dois recolhidos. No computador nada
mudou: lá a tela é larga e a visão de gestão cabe junto.

⚠️ **OBRA CONCLUÍDA NO QUADRO É DADO, NÃO CÓDIGO.** Ele: *"não era para estar
exibindo as obras que estão concluídas."* O filtro `status <> 'ENCERRADA'` já
existia e continua — obra que aparece ali é obra marcada como **ATIVA** no
cadastro. Encerrar é na tela de Obras. (Se a C. Diários tiver uma coluna de
situação, dá para trazer na importação; eu não sei o nome dela.)

### ⚑ 15/11/2026 — O PEDIDO DO DP MOSTRAVA NOME TÉCNICO E CAIXINHA VAZIA

Ele: *"CNPJ para admissão, ele não está exibindo os CNPJs das obras
cadastradas. Não sei de onde é que ele está pegando essa informação. Está
exibindo 3, quando a gente tem 4 CNPJ cadastrados no ERP."*

**Duas coisas diferentes, e as duas eram defeito:**

1. **A tela do DP tinha a PRÓPRIA lista de rótulos e caixinhas**, escrita
   dentro do template, e ela ficou para trás da lista do servidor. Campo que o
   servidor descreve e a tela não conhecia aparecia com o **nome técnico cru**
   (`cnpj_admissao`, `tipo_documentacao`, `cargo_pleiteado_id`) e como caixa de
   TEXTO vazia — sem as opções que o servidor já mandava prontas. Agora o
   servidor manda e a tela obedece; os mapas de lá viraram socorro. De quebra,
   `cargo_pleiteado_id` deixou de ser texto livre: era pedir "pedreiro" escrito
   à mão e o DP receber algo que não casa com cadastro nenhum.
2. **A quarta empresa sumia em silêncio.** A lista vem do cadastro, sim, mas
   duas condições tiram empresa de lá: estar marcada como **inativa** e estar
   **sem CNPJ**. A regra está certa (campo que É o CNPJ não tem o que oferecer
   sem CNPJ); o defeito era não dizer. Agora a dica embaixo do campo nomeia
   quem ficou de fora e por quê. **Reproduzido**: 4 empresas cadastradas, 3 na
   caixinha, e a tela dizendo "Não aparece aqui: C3 (está sem CNPJ no
   cadastro)".

### ⚑ 14/11/2026 — AS FOTOS DO DIÁRIO, com folha de anexo no papel

Ele: *"era muito interessante a gente poder colocar serviços executados e
fotos, e integrar isso no diário impresso também. (…) A página, sempre quando
tiver foto, mostra na página seguinte. (…) é como se fosse um anexo ao diário,
essa página das fotos, para não interferir no layout que a gente já trabalhou e
já tem. (…) Lembrando que fotos sempre no Google Drive."* E, depois de ver três
exemplos: *"sim, podemos limitar a qtd a 6."*

⚑ **NÃO TEM TABELA NOVA, e isso é decisão de projeto.** O ERP já tem a máquina
inteira de anexo (`core/documentos/armazenamento.py`): comprime a imagem, manda
para o **Google Drive**, cai para o banco quando o Drive não responde, confere
permissão e escopo na entrega, guarda hash contra duplicata e tem a rotina que
leva para o Drive o que ficou no banco. Criar `diario_fotos` com upload próprio
seria ter **duas verdades** sobre onde o arquivo da empresa mora — e a segunda
nasceria sem nenhuma dessas proteções.

Então a foto é um anexo com `entidade_tipo = "diario_foto"` e
`entidade_id = diarios_obra.id`; a **legenda é a `descricao`** do anexo. Entrou
a categoria `FOTO` e o escopo `diario_foto` (que herda a obra do dia) —
**sem o escopo, quem é preso a uma obra baixaria a foto de qualquer outra**,
porque os números dos anexos são sequenciais.

**As regras próprias do diário**, em `core/diario_fotos.py`: teto de 6 por dia,
só imagem, o dia precisa estar gravado, e **depois de FECHADO acrescenta mas
não tira** — o papel já saiu com ela.

**O PAPEL:** folha de anexo própria (`erp_diario_papel_fotos.html`), depois da
folha do dia, **igual nos três modelos** — o RDO do órgão é cláusula de
contrato e não se mexe; o anexo é nosso. Quantas fotos por folha é decidido
pela QUANTIDADE (1–2 grandes, 3–4 em duas colunas, 5–6 em três linhas): quem
anexa escolhe fotos, não formato. A imagem vai **embutida e encolhida a 900px**
— por link dependeria da sessão de quem imprime, e 90 dias × 6 fotos em 1800px
seria um PDF que não passa em e-mail.

**A tela é UMA SÓ, e serve o portal da obra:** o portal não tem diário próprio,
ele manda para `/erp/obras/diario` (`core/portal.py`, área "obra", `so_tela`).
Por isso o campo leva `capture="environment"` — no celular abre a câmera direto.

**Três tropeços que viraram comentário no código:**

1. `loop.parent` não existe nesta versão do Jinja — a numeração da foto na
   segunda folha do anexo quebrava a impressão inteira (erro 500).
2. `<figure>` nasce com **40px de margem lateral** no navegador: a foto saía
   menor que a coluna, com faixa branca dos dois lados, sem motivo aparente.
3. `height: 100%` não preenche o quadro dentro de um item flexível de altura
   automática. A imagem precisa de posição absoluta.

### ⚑ 14/11/2026 — O DIÁRIO: ordem da tela, quem assina, e repetir o dia

Quatro pedidos dele no mesmo dia, todos sobre facilitar o preenchimento.

**1. A ORDEM DA TELA NÃO É A ORDEM DO PAPEL.** Ele: *"a posição do efetivo está
muito… normalmente é muita gente e acaba atrapalhando a visualização da tela
onde a gente faz o preenchimento. E o equipamento de obra está muito embaixo.
(…) a pessoa tende a esquecer os equipamentos porque está muito embaixo."*

A regra que fica: **em cima o que alguém DIGITA, embaixo o que o sistema já
sabe.** Agora é obra → o dia → equipamentos → fiscalização → efetivo →
material. Numa obra com 40 pessoas, a lista do ponto empurrava equipamentos e
fiscalização para fora da tela. **O PAPEL continua na ordem do modelo** — lá a
ordem é cláusula de contrato.

**2. QUEM ASSINA O DIÁRIO.** Ele perguntou de onde vinham empresa, responsável
técnico e registro profissional. Vêm do **cadastro da obra** (a empresa pelo
vínculo com o cadastro de empresas). O que faltava era isto:

- os três **não apareciam** na tela do diário, então ninguém descobria que
  estavam vazios até o papel sair sem assinatura;
- o **CREA não existia no cadastro da obra** — a coluna existia desde a
  migração, o diário JÁ IMPRIMIA o campo, e não havia onde digitá-lo. Mesmo
  defeito do seguro-garantia: o que não está na lista de campos graváveis é
  descartado em silêncio. Entrou agora na tela de Obras e nas duas listas da
  rota (gravar e devolver).

Faltando qualquer um, a tela do diário avisa em destaque e oferece
**"preencher agora"** — que grava **no cadastro da obra**, não no dia. É a
regra do "uma porta só": a informação tem um lugar, e a tela que precisa dela
oferece atalho para lá. Gravado no dia, amanhã estaria vazio de novo.

**3. REPETIR UM DIA EM VÁRIOS DIAS.** Ele: *"esse dia aqui foi igual aos 3
próximos. Ou então esse sábado foi igual a outros 4 sábados."*

Dois atalhos (dias seguidos / mesmo dia da semana), e um segundo passo que
**mostra as datas uma a uma, por extenso**, pedindo a palavra REPETIR. Não é
burocracia: repetir escreve documento em dias que a pessoa não está olhando, e
não há desfazer. Três travas: não sobrescreve dia já escrito, não escreve o
futuro, não escreve fora do prazo da obra — e os pulados voltam ditos, com o
motivo. Teto de 31 dias. Os equipamentos só vão junto se mandarem.

### ⚑ 14/11/2026 — O DEFEITO MAIS CARO DO DIA: POST sem cabeçalho grava NADA e diz "ok"

Construindo o "preencher quem assina", a tela avisou **"Gravado no cadastro da
obra."** e o cadastro continuou em branco.

**A causa:** `fetch` com `JSON.stringify` no corpo e **sem**
`Content-Type: application/json`. O Flask lê com `request.get_json(silent=True)`,
recebe `None`, aplica um dicionário vazio, não grava nada — e responde
`ok: true`. O pior tipo de defeito: silencioso, com confirmação verde em cima.

⚠️ **E NÃO ERA SÓ A TELA NOVA.** A varredura achou o mesmo esquecimento em
**Colaboradores** (a marcação do ponto dentro da ficha da pessoa: *"Marcação
salva no ponto."* sem salvar nada) e em **sete** chamadas do
**DP › Contabilidade** — todas de meses atrás, nenhuma percebida.

**O conserto ficou no ajudante `api()` do `erp_base.html`**, que agora põe o
cabeçalho sozinho quando o corpo é texto. `FormData` fica de fora de propósito:
nele o navegador monta o `boundary`, e fixar o tipo à mão quebra o upload.
`tests/test_telas_mandam_json.py` guarda as duas pontas.
### ✉️ 14/11/2026 — MIGRAÇÃO 103: o cadastro do Telegram (feita pelo chat da Mensageria)

`103_cadastro_do_telegram.sql`: tabelas `mensageria.telegram_cadastros`,
`mensageria.convites` e `mensageria.telegram_tentativas` (com chave estrangeira
para `colaboradores` e `usuarios`) e o tipo "Convite para cadastrar o Telegram"
ligado. **Próxima migração do ERP é a 104.**

E três coisas nos arquivos do ERP, do mesmo pedido:
- `erp_base.html`: a função `mensagensDaPessoa(alvo, colaboradorId)` — o
  Telegram, o último convite e as últimas mensagens de uma pessoa. Uma só, usada
  pela ficha de Colaboradores e pela ficha única do ponto.
- `erp_colaboradores.html`: a aba **Telegram e mensagens** na ficha (só com
  `ver_mensagens`).
- Menu: o módulo Mensagens abre agora no **Painel** (a primeira aba). Nada mudou nas tabelas do ERP; a mensageria só LÊ `colaboradores`
(nome, CPF, telefone, situação, operador) e `usuarios` (nome, CPF, telefone,
ativo). ⚠️ Renomear essas colunas para o convite e o robô do Telegram.
Detalhe em `app/apps/mensageria/HISTORICO.md`.

### ⚑ 13/11/2026 — O EFETIVO DO PONTO NO DIÁRIO ESTAVA ERRADO: TRÊS DEFEITOS

Ele, olhando o diário: *"eu acho que ele está dobrando o efetivo. Eu acho que
ele está contabilizando de forma errada. Talvez pela quantidade de pontos. Aí
está dando um valor acima do que é o normal, do que é o real. E não é nem
dobrando, não. E outra coisa, aí tá aparecendo uns horários esquisitos também.
Tem erro aí nessa importação do ponto."*

**Eram três, e todos no código — nenhum era a "quantidade de pontos".** Uma
pessoa com quatro batidas sempre contou como uma. Mas:

**1. A HORA SAÍA EM UTC.** `ponto.marcacoes.timestamp_servidor` é gravado em
UTC (Render e Postgres rodam em UTC) e a área do ponto converte para Fortaleza
em toda saída (`ponto/horario.py:para_local`). O diário imprimia o valor cru:
**quem bateu 7:00 aparecia às 10:00.** Agora a conversão é feita no banco, com
`AT TIME ZONE`, dentro do próprio MIN/MAX.

**2. O FILTRO DE BATIDA VÁLIDA ERA UMA PALAVRA QUE NÃO EXISTE.** O diário
pedia as batidas "não CANCELADA". Os status de `ponto.marcacoes` são VALIDA,
EM_ANALISE, AJUSTADA e REJEITADA — **cancelada não é um deles**. O filtro não
tirava nada, e **batida REJEITADA contava como gente em obra**. O ponto
inteiro usa "não REJEITADA" (qualidade, folha, espelho, arquivos fiscais); o
diário era o único fora do passo, em três consultas. AJUSTADA fica dentro de
propósito: é a batida que a pessoa esqueceu e o supervisor incluiu.

**3. O EFETIVO DA PLANILHA SOMAVA COM O DO PONTO — e este é o "valor acima do
real".** Os 1.427 diários importados trazem o efetivo do dia em
`diario_efetivo_extra` (origem IMPORTADO). Quando o MESMO dia também tem
batida — e tem, porque a planilha vai até datas em que o ponto já rodava — o
diário somava **os dois registros da mesma gente**: 17 da planilha + 9 do
ponto = 26 numa obra que teve 9. Não dava o dobro exato justamente por serem
contagens diferentes do mesmo dia.

⚑ **A REGRA NOVA, e ela é de documento:** havendo batida, **o ponto manda** —
é a fonte com nome, hora e foto. A lista da planilha continua aparecendo, na
tela e no papel, dita como o que foi informado na época, mas **fora da soma**.
Sem batida (os anos anteriores), a planilha é o único registro que existe e
conta inteira, como sempre contou. Mora em `diario.importado_conta`, num lugar
só, porque a tela e as três folhas usam a mesma resposta.

**Um quarto, defensivo:** a função vinha do Registro de Colaboradores por
`LEFT JOIN analisesps.colaborador` + `GROUP BY …, r.cargo`. Lá o CPF é a chave
**como texto** e o casamento aqui é por dígitos — bastava o mesmo CPF existir
em duas grafias para a mesma pessoa virar duas linhas, e duas pessoas na
conta. Agora vem por subconsulta com LIMIT 1: a contagem de gente em obra não
depende de a tabela vizinha estar limpa.

⚠️ **Por que nada disso aparecia nos testes:** os três defeitos moram no
WHERE, no GROUP BY e no fuso — exatamente o que o dublê de sessão do
`conftest.py` não alcança, e as 108 provas do diário nunca encostaram no
schema `ponto`. O arquivo novo `tests/test_diario_efetivo_do_ponto_banco.py`
sobe o schema do ponto de verdade e bate batidas de verdade: **10 provas, e 8
delas falham se o código antigo voltar** (conferido devolvendo os defeitos de
propósito e rodando).

### ⚑ 13/11/2026 — O MODELO DO ÓRGÃO: "tal qual", não "parecido"

Ele, vendo o RDO impresso: *"o modelo que você digitou aí não está igual não.
As cores. Porque o modelo do órgão, ele tem que ser tal qual, não pode ser
parecido não. Inclusive as cores."* E logo depois: *"estou me referindo só ao
modelo do órgão."*

**Tinha razão, e o custo não é estético: RDO fora do modelo exigido é motivo
de GLOSA em medição.** A versão de 09/11 copiou a ORDEM dos quadros do papel
dele, mas vestiu tudo com a paleta da casa — azul #1b3a5c sobre faixa cinza,
em Helvetica. Ficou bonito e ficou NOSSO, que é exatamente o erro.

**Agora cada traço vem do arquivo dele**, o `RDO.xlsx` de 09/11/2026 (aba
"23.11.2023"), lido célula a célula:

- as oito faixas divisórias são **#1F4E79** — não é um azul escolhido: é o
  `accent1` do tema "Escritório" daquele arquivo (#5B9BD5) com tinta −0,5, o
  "Azul, Ênfase 1, Mais Escuro 50%" do Excel. Ficam nas linhas 3, 8, 10, 14,
  17, 20, 23 e 26, com 4,5pt de altura;
- **todo o resto é preto sobre branco**, em **Arial**, com os títulos de seção
  em negrito e CENTRADOS. Não há fundo cinza nenhum no papel dele;
- moldura externa em traço médio, divisões internas em traço fino, pretas.

⚠️ **Três coisas NÃO vieram do papel dele, e está escrito no arquivo por quê:**
o rodapé de emissão (fica fora da moldura — é a marca de que o papel saiu do
ERP e se ainda é rascunho), os textos em vermelho (são instruções para quem
preenche à mão) e a coluna "Impraticável" (o papel tem três colunas de tempo;
dia impraticável marca "Chuva" e sai "(impraticável)" ao lado, porque é o que
sustenta pedido de prazo).

**Duas armadilhas que custaram tempo e viraram comentário no código:**

1. A faixa azul se chamava `.barra` — e a página JÁ tinha uma `.barra`, a de
   ferramentas do alto, com `@media print { display:none }`. **As oito faixas
   sumiam só na impressão**, e na tela apareciam. Hoje é `.faixa-org`.
2. Com as faixas, a folha passou de 278 mm e o dia saía em DUAS páginas. Os
   quadros encolheram (média 44pt, alta 86pt). **Mexeu nas alturas, gere o PDF
   de um dia comum antes de commitar.**

**Quatro testes de trava** guardam isto em `tests/test_diario_de_obra.py`: o
azul exato, a ausência da paleta da casa, a ordem dos quadros e o fato de que
só o modelo do órgão ganha esse estilo. A tentação de "dar uma melhorada no
visual" volta toda vez que alguém abre o arquivo.

### ⚑ 13/11/2026 — O CABEÇALHO DO DIÁRIO VINHA VAZIO, E NÃO ERA BUG DO DIÁRIO

Ele: *"eu não sei porque a obra — a gente cadastrou as obras, cadastrou assim,
importou lá na planilha C. Diários, tem todas as informações das obras, mas não
está trazendo aqui para o cabeçalho do diário."*

**O cabeçalho estava certo. O cadastro da obra é que estava vazio.** Três
verificações, nesta ordem, e a terceira é a que resolveu:

1. `diario.cabecalho()` lê o CADASTRO da obra e mostra o que achar; achando
   vazio, mostra travessão. Nunca houve nada a consertar aí.
2. A **planilha de diários** que ele mandou (1.427 linhas) tem as colunas
   Contrato, Objeto, Endereço, Município, Ordem de Serviço, Unidade PMF,
   Responsável Técnico, Resp. Fiscalização, Empresa, Data de Início e Data de
   Término — e **todas as onze vêm vazias nas 1.427 linhas**. Conferido coluna
   a coluna. Não era de lá que o dado viria.
3. A **C. Diários** (aba "Centro de Custo") é que tem os dados — e o monorepo
   **já a lê há meses**, na emissão de NFS-e (`app/apps/emissaonf/cdiarios.py`).
   O ERP é que nunca tinha olhado para ela.

**O que foi feito:** `core/importadores/obras_cdiarios.py` + a rota
`/erp/api/obras/cdiarios` + um cartão na tela de **Importar**. Ele baixa a
C. Diários como .xlsx e completa o cadastro das obras.

⚠️ **O QUE A C. DIÁRIOS NÃO TEM, e é metade do valor do relatório:**
responsável técnico, CREA, ART, ordem de serviço e sua data, início e término.
**Sem data de início o diário não mostra o quadro de prazo** ("dia 37 de 180"),
que é o que sustenta pleito de aditivo. A conferência diz quantas obras seguem
sem cada um desses — para ninguém importar e achar que acabou.

**Decisões, com o motivo:**

- **Não cria obra.** A C. Diários tem obras de anos; criar cadastro a partir
  dela seria encher o sistema de duplicata para limpar à mão depois.
- **Não sobrescreve o que já está preenchido** (sem `regravar`). O que alguém
  digitou aqui vale mais que a planilha — mas a divergência é MOSTRADA, com os
  dois lados, porque calá-la seria pior.
- **A coluna "Endereço Cliente" NÃO é aproveitada.** É a sede do contratante;
  no diário o Endereço é onde o serviço acontece. Pôr um no lugar do outro é
  escrever mentira num documento que a fiscalização assina. **O endereço da
  obra continua sem fonte** — é digitado.
- **A coluna "Empresa" também não.** Vem por nome escrito à mão, e casar nome
  com o cadastro de empresas trocaria obra de CNPJ.
- **Casa pelos DOIS códigos da obra** (o primário e o da coluna A), como a
  emissão de NFS-e aprendeu a fazer: o mesmo contrato aparece com um ou outro.

### ⚑ 13/11/2026 — O CALENDÁRIO DO DIÁRIO: mês com setas, e o laranja que mentia

Quatro queixas dele sobre a tela do diário, todas atendidas:

1. *"tem um filtro de dia, sendo que embaixo a gente tem um mês inteiro. Esse
   filtro de dia acaba se tornando meio que sem sentido (…) o que seria mais
   importante é poder colocar aqui o mês e ano, e ter uma setinha, dois botões,
   para poder avançar no tempo. Por mês."* → o campo de data **saiu da coluna**
   (continua existindo escondido, porque é ele que o resto da tela lê) e no
   lugar entrou **◀ mês/ano ▶**. O dia se escolhe clicando no calendário, que é
   onde se enxerga o que falta. A data escolhida passou a aparecer **no título
   do cartão "O dia"** — sem isso, quem folheia o calendário perde de vista que
   dia está editando, e diário escrito no dia errado é estrago calado.
2. *"tem vermelho quando não está preenchido. Aí tem os que estão preenchidos,
   mas está laranja. Esse laranja é porque falta algum dado?"* → **não faltava
   dado nenhum.** O âmbar era "escrito, mas ainda não FECHADO", e diário não
   nasce sem relato (`salvar` recusa). A cor dizia a verdade para quem conhece
   o sistema por dentro e mentia para quem olha. Agora: **verde cheio** =
   fechado, **verde vazado** = escrito e falta fechar, **vermelho** = falta o
   diário — e só o vermelho é alarme. Entrou **legenda na tela**, porque a
   pergunta dele só existiu por a cor não ter onde se explicar.
3. *"a gente normalmente imprime um período e não apenas um dia."* → a folha
   **já sabia imprimir período** desde 08/11 (a rota recebe `de` e `ate`); era
   o botão que mandava o mesmo dia nos dois. Agora ele pergunta o período, já
   sugerindo o mês que está na tela, e oferece imprimir também os dias **em
   branco**, para levar as folhas para a obra.

---

### ⚑ 13/11/2026 — O DADO QUE NÃO BATE VIRA PERGUNTA (migração 102)

Ele: *"em relação a IA errar a leitura, eu acho que pode fazer o seguinte:
quando houver divergência entre o que a IA lê e o que está cadastrado, aí você
questiona. E o humano decide."*

A importação já comparava as três fontes — o cadastro do ERP, o card do Pipefy
e o documento lido pela IA — e mostrava a divergência no relatório. **Só que o
relatório é de uma rodada: fechou a tela, perdeu-se.** Com 575 pessoas, "anote
num papel o que não bateu" não é plano.

Agora a divergência é **guardada** (`cadastro_divergencias`) e aparece numa
fila na tela Importar, com as três versões lado a lado e quatro botões: *o do
documento*, *o do card*, *manter o do ERP*, *ignorar*. A de maior força vem em
negrito — documento > card > cadastro.

**Uma pergunta ABERTA por pessoa e campo.** Ele vai reimportar na carga
inicial; sem essa trava a lista cresceria sem ninguém ter decidido nada.

#### Dois defeitos que os testes e a tela pegaram

1. ⚑ **Decidir o nome não mudava o nome.** `_gravar_campos` força
   `nome = o atual` de propósito — a importação em massa preenche buraco, não
   renomeia gente em lote por uma leitura torta. Mas a DECISÃO é exatamente o
   caso em que o nome deve mudar. Agora há uma porta só para ela
   (`permitir_nome`), e um teste guarda **cada metade**: a decisão muda, a
   importação em massa não. O CPF fica fora das duas.
2. **"CPF inválido" ao decidir o NOME.** A gravação passa pelas conferências
   do cadastro inteiro, então uma pessoa com CPF inválido gravado dava esse
   recado — e quem o lesse procuraria o erro no lugar errado. Agora o recado
   diz o que é e o que fazer.

#### O que continua sendo decisão dele

A IA **não grava sozinha**, e isso é deliberado: ela erra em silêncio, e
trocar o nome de alguém na folha por uma leitura torta só aparece quando o
pagamento volta.

### ⚑ 13/11/2026 (2ª correção) — QUEM LISTA OS CARDS É ELE

Logo depois de publicar a correção da manhã (achar as pessoas varrendo o pipe
e casando pelo CPF), ele usou e derrubou:

> *"Eu prefiro listar os cards, porque você está trazendo card duplicado, só
> que aí tem card que está cancelado, isso aqui não me interessa. Eu vou
> listar os cards que eu quero que você busque. E você faz a pesquisa card a
> card e puxa as informações e grava."*

**Tem razão, e o argumento é forte:** o pipe tem 3.664 cards, com **cancelados
e repetidos** no meio. Separar o que presta exige conhecer o pipe — e quem
conhece é ele, que tem a planilha com os números certos. Varrer tudo e casar
por CPF era eu decidindo no lugar dele, e decidindo pior.

**Como ficou:** uma caixa de texto onde ele cola os números. Um por linha,
separados por vírgula, colados direto de uma coluna da planilha, ou o endereço
inteiro do card — a mesma leitura do importador de SPs, que roda há meses.
Repetido entra uma vez só. O sistema busca **só esses**, card a card, acha a
pessoa pelo **CPF do próprio card**, e grava o número do card no cadastro como
procedência.

⚑ **A VARREDURA DO PIPE FOI REMOVIDA, não desligada.** Deixá-la como "segunda
opção" criaria duas portas para a mesma coisa — o que ele já derrubou no
cadastro de empresa (*"uma porta só"*) e no diário (*"ou é um ou é o outro"*).
Código morto com teste verde é pior que código morto.

**A lição desta — e é a segunda do mesmo dia, sobre o mesmo recurso:** eu
escolhi sozinho DE ONDE vinham os dados (primeiro supondo um campo preenchido,
depois varrendo o pipe inteiro), quando a pergunta "de onde sai essa lista?"
era dele desde o começo. Funcionalidade que depende de um dado de fora começa
perguntando quem é o dono daquele dado.

### ⚑ 13/11/2026 — A IMPORTAÇÃO DO PIPEFY PEDIA UM NÚMERO QUE NÃO EXISTIA

Ele, na primeira vez que usou a tela:

> *"Eu clico em conferir sem gravar e dá uma mensagem lá em cima: nenhuma
> pessoa com número de card do Pipefy nesse filtro. E onde é que eu coloco os
> números do card se não tem campo?"*

**Tinha razão, e o defeito era meu, de desenho.** Eu construí a importação
assumindo que `colaboradores.ref_pipefy` já estava preenchido em produção.
**Não estava** — e, como a tela não tinha onde digitar o número, o botão
**não tinha como funcionar nunca**. A recusa dava a entender que faltava um
filtro; o que faltava era o dado inteiro.

⚑ **E a resposta certa não era criar o campo.** O card tem o CPF, o cadastro
tem o CPF: quem casa os dois é o sistema. Ninguém digita 3.664 números — e um
número digitado errado colaria os documentos de uma pessoa na ficha de outra.

**Como ficou:** quando ninguém tem card, a primeira rodada **varre o pipe**
(50 por página, a mesma paginação do `scripts/exportar_pipefy.py`, trazendo só
o CPF de cada card), casa pelo CPF e **grava o número do card** em quem
casou — então a segunda rodada não varre nada. O número do card virou
**resultado** da importação, não requisito dela.

**Três casos que NÃO entram, e aparecem no relatório em vez de sumir:**

- **card sem CPF** — não há por onde casar;
- **card de quem não está no ERP** — a importação não cria pessoa (decisão de
  antes, mantida); fica a lista para alguém cadastrar;
- ⚑ **dois cards para o mesmo CPF** — e aqui a recusa é deliberada: escolher um
  dos dois seria adivinhar qual é o cadastro bom, e o errado colaria os
  documentos de um período na ficha do outro.

**A tela também mentia por omissão:** dizia "0 pessoa(s) com número de card" e
oferecia o botão assim mesmo. Agora, quando ninguém tem card, ela explica que
**não é preciso digitar nenhum** e que a primeira rodada serve justamente para
achar as pessoas.

⚑ **A LIÇÃO, porque ela não é só desta tela:** eu construí uma tela inteira,
com 17 testes verdes, em cima de uma suposição sobre o estado da PRODUÇÃO que
eu nunca pude conferir daqui — e os testes não pegam isso, porque o mundo de
teste eu mesmo preencho. Funcionalidade que depende de dado já existente
precisa perguntar antes: *esse dado existe mesmo, hoje, lá?*

### ✔️ 13/11/2026 — a junção do Ponto NÃO desfez o campo único de empresa (conferido)

Os dois chats mexeram na MESMA tela (`erp_colaboradores.html`) na mesma
semana: o do ERP em 11/11 (empresa de registro num campo só) e o do Ponto em
13/11 (ficha única). **Conferido depois da publicação deles: o conserto
sobreviveu** — a tela tem um campo só, o texto livre do CNPJ não voltou, e as
cinco travas passam.

⚑ **Fica registrado porque o próximo encontro desses dois pode não ter a mesma
sorte.** O que protege é
`tests/test_caixa_e_portal.py::test_nenhuma_tela_pergunta_a_empresa_duas_vezes`:
se ela ficar vermelha depois de uma junção, **não é teste chato — é o campo
duplicado voltando**, e o conserto é refazer a junção, nunca apagar o teste.

O defeito que ela guarda: *"Empresa do grupo"* e *"CNPJ de admissão"* eram dois
campos para o mesmo fato, e a caixinha de empresa nunca funcionou porque
`pessoas.opcoes()` não devolvia `empresas` — o único jeito de dizer a empresa
era digitar o CNPJ no texto ao lado, e os dois podiam divergir.

### 🔀 13/11/2026 — o Ponto saiu de dentro de Pessoal, e a ficha da pessoa virou UMA (feito pelo chat do Ponto)

**Feito pelo chat do Ponto, com o "pode" do dono para mexer aqui, e PUBLICADO em 13/11/2026** (a nota original
dizia "não publicado ainda"; corrigido pelo chat do ERP depois da publicação). Quem for mexer na tela de
**Colaboradores** ou no **menu**: traga a `main` antes, senão os dois lados se pisam.
**Feito pelo chat do Ponto, com o "pode" do dono para mexer aqui. PUBLICADO em 13/11/2026** (suíte inteira: 11.000
passaram). Se este chat for mexer na tela de **Colaboradores** ou no
**menu**, traga a `main` antes — senão os dois lados vão se pisar.

O dono, 13/11/2026: *"quando a gente juntou ponto dentro de pessoal, a quantidade de telas ficou muito grande (…) era
melhor dividir (…) e tem duas informações que não estão integradas: em Colaboradores eu clico na pessoa e não vejo o
ponto; no ponto, o cadastro parece mais completo (…) eu cliquei no cadastro da pessoa, a partir daquele nome, tudo
que envolve a pessoa eu tenho acesso."*

- **Menu** (`routes.py`): `_juntar_ponto_com_pessoal` virou `_ponto_ao_lado_de_pessoal` — o Ponto volta a ser um
  módulo, logo depois de Pessoal; Pessoal fica com Colaboradores · Solicitações ao DP · Contabilidade e agente ·
  Despesas com colaborador. As abas do Ponto e a ordem delas são do módulo do ponto (`ponto/gestao.py`, `ABAS`).
  Testes ajustados: `test_caixa_e_portal.py` (o Ponto logo depois de Pessoal) e `test_ponto_fase2.py`.
- **Ficha única** (`erp_colaboradores.html`): clicar na pessoa da lista abre `abrirFichaUnica` — a janela da pessoa
  do Ponto (`/erp/ponto/pessoa/<id>`, num quadro dentro da tela), que agora tem as abas **Cadastro** (lê
  `/historico` e `/ficha` daqui — só mostra) e **Pagamentos**, além do ponto inteiro. **Editar o cadastro** e os
  **documentos** continuam sendo o formulário DAQUI: a janela pede (mensagem `bws-ficha`) e esta tela abre
  `abrirFichaCompleta` ou `ficha(id, "documentos")`. Quem NÃO enxerga o ponto continua na ficha de sempre
  (`ficha`), que não foi tirada. A tela também aceita `?editar=`, `?documentos=` e `?pessoa=` no endereço — é por
  onde a janela, aberta numa tela do ponto, manda editar.

### 📥 A IMPORTAÇÃO DAS PESSOAS: pare de pedir "o arquivo"

**Eu estava pedindo a coisa errada, e por um motivo que vale guardar:** o botão
da tela se chamava **"Importar do Pipefy"**, o que fazia parecer que a
importação exigia alguma coisa do Pipefy. Ele perguntou, com razão, em
07/11/2026: *"você tem insistido em arquivo das 575 pessoas, mas esses dados já
estão na planilha (…) quando você diz o arquivo é o quê? São os IDs dos
cards?"*

**Não são IDs de card.** São as linhas das pessoas com os campos. E a fonte é a
**planilha do DP que ele já usa** — o Pipefy é só mais uma origem aceita, não a
única. O botão virou **"Importar pessoas de planilha"**, e a instrução dentro
dele agora diz o caminho (Arquivo › Fazer download › .xlsx) e manda apertar
"Conferir sem gravar" primeiro.

**Lição que fica:** nome de botão não é enfeite. Um rótulo errado fez o dono
procurar durante dias um arquivo que ele não precisava ter.

⚑ **DÚVIDA ABERTA, para a próxima sessão perguntar:** ele chamou a fonte de
**"planilha sediários"**. Esse nome não existe em lugar nenhum deste
repositório — o que está escrito aqui é a aba **"Dados Documentos"**. Se forem
abas diferentes, os nomes das colunas dela precisam entrar no de-para de
`core/importadores/pessoas_planilha.py` (é uma linha por coluna). O
"Conferir sem gravar" diz quais não reconheceu, então ele descobre sozinho —
mas quem pegar esta área depois precisa saber que a pergunta existe.

### 📓 O DIÁRIO EM USO: quatro coisas que ele apontou na tela (10/11/2026)

Ele abriu o diário em produção e mandou quatro recados, de uma vez. Todos
foram atendidos. **Entra com a migração 097** — ver a seção das migrações
pendentes logo abaixo.

**1. A obra aparecia duas vezes — e eu já tinha consertado isso antes.**

Ele: *"a obra ela está aparecendo duplicado. O nome dela, Aero Aracati, tá
aparecendo duas vezes."*

A causa dói de tão boba: eu escrevi `${o.codigo} — ${o.nome}` à mão na tela do
diário, em três lugares, e nos modelos de papel. Existe um ajudante no
`erp_base.html` chamado `rotuloObra` desde **10/09/2026 — criado porque ele
reclamou exatamente disto da primeira vez**: quando o nome da obra já começa
com o código ("081 Aero Aracati"), colar o código de novo produz
"081 — 081 Aero Aracati".

Consertado em dois lugares, porque são dois mundos: `rotuloObra` no JavaScript
e **`rotulo_da_obra()` em `core/diario.py`** para o papel. O `cabecalho()` agora
devolve `"rotulo"` pronto, e a tela não monta mais nada.

**⚑ E ganhou TRAVA**, que é o que impede a terceira vez: o teste
`test_nenhuma_tela_do_diario_escreve_codigo_e_nome_a_mao` varre as telas
procurando código e nome colados à mão. Quem repetir o erro descobre antes de
chegar a ele.

**E a trava achou MUITO MAIS do que o diário.** Quando a varredura passou a
olhar todas as telas do ERP — e não só as do diário —, apareceram **mais onze
lugares com o mesmo defeito**, em seis telas que ele ainda não tinha olhado:
Obras (a lista de projetos, o título do diálogo da obra, a caixinha de projeto
e a escolha de obras do projeto), Relatórios (duas caixinhas e o cabeçalho do
agrupamento), Configurações (as obras e os projetos do operador), Importar,
Compras e **o PORTAL DA OBRA**. Todos consertados.

O portal era o pior deles, porque **nem usa o `erp_base.html`** — não tinha o
ajudante para usar. Por isso a regra saiu do `core/diario.py` e virou
**`core/comum/rotulos.py`**, e o portal agora recebe o rótulo **pronto do
servidor**, em vez de montar nada. Um lugar só sabe a regra.

A única exceção escrita na trava é a **lista de bancos** ("001 · Banco do
Brasil"): ali o código e o nome são coisas diferentes de verdade, e nunca um
contém o outro.

**2. O efetivo não mostrava a função.**

Ele: *"não tem aqui a função da pessoa, tá só o nome. Eu queria que tivesse
aqui o nome e a função. Nome, função, inclusive um resumo. De quantas pessoas e
tal."*

Duas coisas estavam erradas. A primeira: a função **estava** na tela, numa
linha cinzenta pequena embaixo do nome — pequena demais para contar como
estar. Virou coluna, numa tabela `Nome | Função | Horário`.

A segunda era de verdade: eu buscava a função só em `cargos`/`funcoes` do ERP,
e **a função da maioria mora em `analisesps.colaborador.cargo`** — o Registro
de Colaboradores, que é de onde o próprio ponto lê. A consulta passou a tentar
nesta ordem: cargo do ERP → função antiga → Registro. ⚑ E tenta **duas vezes,
protegida por savepoint**: com e sem o `JOIN` no `analisesps`, porque num banco
sem aquele schema a consulta inteira morreria e o diário cairia junto.

O resumo é uma frase montada **na regra, não na tela** — "9 pessoa(s): 1
armador, 1 carpinteiro, 1 pedreiro…" — porque o papel usa a mesma, e duas
versões divergiriam no primeiro ajuste. Sem ninguém no ponto, o resumo é
**vazio**, e não "0 pessoas": resposta onde não há dado é pior que resposta
nenhuma.

**3. Procurar um diário pelo que foi relatado.**

Ele: *"a parte da filtragem, era interessante, será que dá para a gente
pesquisar, eu quero localizar um diário através de alguma informação que eu
relatei?"*

É a pergunta certa a fazer de um diário: ninguém lembra a DATA em que a laje
foi concretada — lembra que foi concretada. Há uma caixa de busca no filtro
lateral que varre relato, ocorrências, histórico, equipamentos, a observação da
fiscalização e **a lista de equipamento**, diz EM QUAL campo achou e mostra o
trecho em volta. Clicar no achado abre aquele dia.

Três decisões que vale guardar:

- **Ignora acento sem depender da extensão `unaccent`** (que não está instalada
  no banco): os dois lados passam por um `translate` que troca as vogais
  acentuadas pelas secas. Quem digita "ocorrencia" acha "ocorrência" — e é
  assim que se digita no celular, com pressa.
- **Acha PEDAÇO de palavra**, não raiz. Quem procura "P12" ou "bloco B" quer o
  trecho. Por isso não é `tsvector`.
- **Respeita o escopo por obra**: quem é preso a obra não acha diário da obra de
  outro — e a resposta diz que não achou, não que existe.

**4. "A parte dos equipamentos."**

A frase dele terminou aí, cortada. **Resolvi com o padrão que os outros três
recados desenham**, e a escolha está escrita aqui para ele poder derrubar:
ele estava descendo a tela apontando o mesmo defeito em cada bloco — **texto
onde devia haver conta**.

Equipamento era UMA LINHA DE TEXTO ("01 caçamba, 01 placa vibratória"). Serve
para escrever e não serve para ler: de trinta dias assim ninguém tira quantos
dias a retroescavadeira ficou na obra, e **é essa conta que sustenta pleito de
prazo e medição de mobilização**.

Virou LISTA, no mesmo molde do efetivo terceirizado: descrição, quantidade e
observação ("parada por manutenção" é informação que vale dinheiro num
pleito), com o mesmo resumo em uma frase. E, como **retroescavadeira não vai
embora à noite**, o dia novo abre oferecendo a lista do último dia que tinha
equipamento, por um botão — pelo mesmo princípio do relato de ontem: **vem
oferecido, nunca gravado sozinho**. Repetir duas vezes é recusado, em vez de
dobrar o parque de máquinas.

**⚑ O CAMPO DE TEXTO NÃO FOI APAGADO DO BANCO.** Diário é documento: o que
foi escrito e assinado antes da lista existir continua escrito, e o papel
imprime o texto quando não houver lista. Apagar a coluna seria reescrever o
passado.

### 🔁 E AÍ ELE OLHOU DE NOVO (ainda 10/11/2026): a duplicidade e a nomenclatura

Duas correções dele sobre o que acabei de entregar, e as duas certas:

> *"Nós temos aqui o campo equipamentos, texto livre, e equipamentos em obra.
> Eles são a mesma coisa, por que teriam os dois textos? Ou é um ou é o outro.
> E eu acho que a opção da forma que ficou equipamentos em obra ficou melhor.
> E esses equipamentos, o ideal é que a gente possa buscar dentro da nossa
> lista de insumos, né? Até por questão de nomenclatura. São os equipamentos
> inclusive categorizados como locáveis."*

**1. O texto livre saiu do formulário.** Eu tinha deixado os dois lado a lado
"para não perder o passado" — e com isso criei exatamente o que o `CLAUDE.md`
proíbe desde 17/09/2026: **dois caminhos para a mesma coisa**, obrigando a
pessoa a escolher antes de saber a diferença.

⚑ **E a saída não foi apagar a coluna, foi PARAR DE MANDÁ-LA.** A tela não
envia mais `equipamentos` no pedido, e `salvar()` ignora campo que não vem. Se
a tela mandasse o campo vazio, **todo diário antigo reaberto perderia o que
tinha escrito** — há teste para os dois lados: um varrendo a tela
(`d-equipamentos` não pode voltar) e outro gravando duas vezes pela regra e
exigindo que o texto antigo continue lá. O texto aparece no cartão, só para
ler, com a etiqueta "escrito à mão neste dia, antes de a lista existir".

**2. O equipamento agora vem do cadastro de insumos** (migração 098), dos
marcados como **locáveis** — a mesma base de Suprimentos. O motivo é a
nomenclatura, e ele é prático: digitado à mão, a mesma máquina vira "retro",
"retroescavadeira" e "Retro-escavadeira", e aí **nenhuma conta de dias-máquina
fecha**.

Três decisões dentro disso:

- **A descrição continua gravada na linha, mesmo vindo do cadastro.** Não é
  redundância: o insumo pode ser renomeado amanhã, e o diário tem de dizer o
  que foi escrito NAQUELE dia. O `insumo_id` serve para **contar**; a
  descrição, para **provar**. Há teste que renomeia o insumo e exige que o
  diário de ontem não mude.
- **Existe saída para o que não está cadastrado**, e ela é o último item da
  caixinha ("não está na lista"). ⚑ **A obra começa às 7 da manhã e não pode
  parar porque uma máquina não foi cadastrada.** O equipamento entra com o
  nome digitado e fica **marcado na tela** ("fora da lista"), para Suprimentos
  cadastrar depois. Se ele preferir fechar essa porta, é uma linha.
- **Cimento não é equipamento**: insumo sem a marca "locável", ou inativo, é
  recusado — e o recado diz onde marcar.

⚑ **Uma consequência de permissão, dita por escrito:** quem só tem o perfil
"Diário de obra" (migração 094) passa a **enxergar a lista de equipamentos
locáveis** ao abrir o diário — é o que a caixinha oferece. Não vai preço nem
nada de Suprimentos junto, só o nome e a unidade, e sem isso a tela não teria
como pedir o equipamento pelo nome certo. Se ele preferir fechar, a lista pode
ficar restrita às obras ou sair de vez, com a saída "não está na lista" virando
o único caminho.

**3. O degrau de "grave o dia primeiro" sumiu.** Com o texto livre fora, ele
viraria uma parede: sem gravar, não havia onde escrever equipamento nenhum.
Agora o botão grava o dia sozinho e segue. Só pede o relato antes, que é a
regra que já existia.

**Dois consertos que vieram de brinde, achados ao exercitar a tela:**

- **Quantidade "0" virava 1 em silêncio**, no equipamento e no efetivo extra —
  `int(x or 1)`. Agora campo em branco é 1 e "0" digitado é erro: são coisas
  diferentes, e um diário que declara "0 betoneira" declara o que não houve.
- **O modelo do órgão imprimia uma SEGUNDA PÁGINA contendo só o rodapé.** Ele
  estourava a folha por poucos milímetros. O rodapé agora é empurrado para o pé
  da folha e o respiro caiu de 7pt para 3pt. Os três modelos foram conferidos
  em PDF de verdade: **uma página cada**. Esse defeito **já estava em
  produção** desde 09/11/2026.

**Como isso foi conferido, e não só testado:** banco Postgres local com as
migrações do ERP e **as do ponto**, nove pessoas batendo ponto numa obra, dois
dias de diário, e a tela dirigida por navegador de verdade — gravar,
acrescentar dois equipamentos, repetir do dia anterior, procurar por
"retroescavadeira" e por "manutencao" sem acento, e imprimir os três modelos em
PDF. Zero erro de console.

### 📥 OS 1.427 DIÁRIOS JÁ ESCRITOS ENTRARAM, E A IA PASSOU A REVISAR O TEXTO (10/11/2026)

Dois pedidos na mesma mensagem, com a planilha anexada.

#### 1. A importação (migração 099)

> *"Eu gostaria de importar essa base que nós temos aí para dentro do diário
> de obras, porque aí a gente poderia dar prosseguimento ao que a gente já
> tem. (…) Nós temos o código da obra, temos o dia, temos questão dos
> colaboradores. Não vai ter, da mesma forma, porque aí não tem nome do
> colaborador, só tem as funções. (…) Pelo código da obra você vai puxar as
> outras informações."*

**O arquivo:** 1.427 linhas, 14 obras, de 01/02/2025 a 09/11/2026. Colunas
úteis: código da obra, data, tempo manhã/tarde, relato, quem informou, efetivo
total e o efetivo por função (`1 - ENGENHEIRO CIVIL`, `17 - SERVENTE`, uma por
linha). As colunas Contrato, Objeto, Endereço, Município e Responsável Técnico
vêm **vazias** — e está certo: isso mora no cadastro da obra, e o diário busca
de lá na hora de mostrar. Comentários da Fiscalização também vêm vazios, o que
poupou a pergunta mais delicada.

**Onde está:** `Importar` › cartão **Diários de obra (planilha)**. Dois botões,
e a ordem é imposta pela tela: *Conferir sem gravar* acende o *Gravar*, e
trocar o arquivo apaga a conferência.

**As cinco decisões que valem mais que o código:**

1. **Dia que já existe no ERP NÃO é sobrescrito, nunca.** Diário é documento.
   A planilha não manda no que o sistema já tem — a linha é devolvida como
   "este dia já tem diário".
2. **A planilha NÃO cria obra.** Código que não casa é devolvido na
   conferência com uma caixinha para o dono apontar qual é. Inventar obra a
   partir de um código encheria o cadastro de duplicata, e ninguém perceberia
   até a primeira medição sair errada. (No arquivo dele, 12 dos 14 códigos
   casaram; `ESCGUARUJA` e `REFORMAETI` ficaram para ele apontar.)
3. **Linha repetida é JUNTADA, não descartada.** 38 pares obra+dia vêm duas
   vezes, e são dois casos diferentes: o mesmo relato enviado duas vezes, e
   **dois relatos diferentes do mesmo dia**. Escolher "o último" jogaria fora
   meio dia de obra sem ninguém perceber. Relato igual vira um; relatos
   diferentes viram um texto com os dois. Do efetivo fica o maior.
4. **Rodar o arquivo duas vezes é inofensivo.** Índice único em
   (origem, id do registro antigo) mais o de obra+dia que já existia. É o
   acidente mais comum de importação: sem isso, o segundo passe dobraria o
   efetivo de 1.380 dias.
5. **O dia sem obra é reconhecido por MARCADOR, e só em relato curto.** A
   mesma coisa aparece como "FOLGA", `"FOLGA"`, "FERIADO - NÃO HOUVE
   EXPEDIENTE", "* SEM ATIVIDADES REALIZADAS NO DIA." e "SEM EXPENDIENTE
   ( CARNAVAL )" — com o erro de digitação. Casamento exato deixaria dezenas
   passando, e cada uma viraria dia trabalhado no papel. ⚠️ **O limite de 60
   caracteres é a trava**: num relato de verdade a palavra "feriado" aparece
   ("concretagem adiantada por causa do feriado"), e marcar aquele dia
   apagaria um dia de trabalho do documento.

**⚠️ E "AGUARDANDO LICENÇA" NÃO É FOLGA.** São 106 linhas do arquivo, e a
diferença vale dinheiro: é obra **parada esperando terceiro**, que é
justamente o que sustenta pleito de prazo. Virar "não houve expediente"
apagaria o pleito.

**O efetivo importado é efetivo PRÓPRIO, não terceirizado.** Ele reusa a
tabela `diario_efetivo_extra` (que já guarda função + quantidade), mas com
`origem = 'IMPORTADO'`, e a tela mostra num bloco separado — "efetivo do
diário antigo, informado por Fulano". ⚑ **No papel ele soma no quadro técnico
como próprio**: sem isso, o RDO de 1.380 dias sairia declarando zero pessoa em
obra. E o selo "vem do ponto" some nesses dias, porque não houve batida
nenhuma.

**Os diários entram ABERTOS**, não fechados — ele ainda vai querer passar a
revisão de texto neles.

**Conferido com o arquivo de verdade:** 1.427 linhas lidas, 40 juntadas, 1.380
diários gravados em **2,8 segundos**; o segundo passe gravou **zero**. Nenhuma
linha de efetivo ficou sem entender, e a soma das funções bateu com o "Efetivo
Total" da planilha em **todas** as 1.427 linhas.

#### 2. A revisão do texto por IA

> *"Eu gostaria que a IA fizesse a leitura do relato, tanto dos serviços como
> não da parte da fiscalização, que a gente não pode alterar, mas outros
> dados, a parte de ocorrência, a parte dos serviços, poder sugerir um melhor
> texto. (…) correção ortográfica, um melhor português, numa linguagem
> inclusive um pouco mais de obra, mais técnica, caso esteja uma linguagem
> ruim. (…) E quando ela sugerisse, eu pudesse editar a sugestão e gravar."*

Um link **✨ melhorar o texto** embaixo do relato, das ocorrências e do
histórico. Abre um diálogo com o texto de hoje de um lado e a sugestão do
outro, **editável**, e o botão põe o texto no campo — **sem gravar**. O Gravar
continua sendo dele.

**⚑ A OBSERVAÇÃO DA FISCALIZAÇÃO NÃO TEM O LINK, e não é só isso:** a recusa
mora na regra (`diario_texto.CAMPOS`, lista fechada), não na tela. Quem
chamar a rota à mão pedindo `obs_fiscalizacao` leva 400. Ele mesmo disse
"que a gente não pode alterar" — e é a regra 1 do diário inteiro: o que dá
valor jurídico ao documento é a parte que a obra NÃO controla.

**A instrução proíbe inventar, com todas as letras**, e isso está testado: o
pedido que viaja diz para não acrescentar serviço, material, quantidade,
medida, local, hora nem data que não esteja no original, e para não remover
nada. **Um diário com um serviço a mais é prova falsa.** Temperatura 0,2 —
revisão de documento não é lugar para criatividade.

Detalhes que a tela cuida: texto com menos de 15 caracteres nem chega a
custar chamada ("FOLGA" não tem o que melhorar); sugestão igual ao original
não abre diálogo; sugestão vazia é recusada, para o pior resultado possível
(trocar o relato por nada) não acontecer; e qualquer falha diz **"o texto que
você escreveu não se perdeu"**, porque é o que a pessoa precisa ouvir.

⚑ **E um buraco antigo foi fechado no caminho:** o `perguntar()` do
`erp_base.html` injetava o valor dos campos **sem escapar**. Nunca tinha dado
problema porque os valores eram curtos e controlados — mas agora o diálogo
recebe RELATO DE OBRA, texto livre de verdade. Um `<` no meio de "laje < 10cm"
fechava a caixa e comia o resto do relato. Vale para **todos** os diálogos do
ERP, que são dezenas.

### ⚠️ MIGRAÇÃO 099 — e as 097 e 098, no mesmo botão

A 099 acrescenta a procedência do diário (`informado_por`, `importado_de`,
`importado_id` com índice único) e a coluna `origem` no efetivo extra. ⚑ **Sem
ela o diário não quebra**, pelo mesmo cuidado das anteriores: as consultas
novas são protegidas por savepoint e o dia abre igual; só a importação fica
indisponível.

### ⚠️ MIGRAÇÕES 085 a 091 — apertar "Aplicar atualizações do banco"

Entraram em 05/11/2026 com o cadastro de pessoas. **Sem elas a tela de
Colaboradores e a de Cargos respondem erro**, porque as colunas e as tabelas não
existem. Nada do que já estava em produção quebra: `funcao_id`, `valor_diaria` e
os auxílios continuam onde estavam, e o cargo novo entra AO LADO da função, não
no lugar.

- **085** cargos, convenções, o cruzamento e o histórico do piso;
- **086** os ~55 campos de admissão no cadastro da pessoa;
- **087** dependentes, vínculos com começo e fim, alterações de salário/cargo;
- **088** a fila de solicitações do DP (11 tipos, checklist e trilha), e as
  ações `solicitar_dp` (abrir, de quem está na obra) e `atender_dp` (o DP);
- **089** as ETAPAS do cadastro, com a trilha de quem moveu o quê e quando;
- **090** os pedidos formais à contabilidade e as rotinas do agente de DP
  — **todas semeadas DESLIGADAS**, e a ação `pedir_contabilidade`;
- **091** a leitura da CAIXA DE ENTRADA (o agente recebendo e-mail), as
  DEVOLUÇÕES da obra e o autor-colaborador da solicitação (o portal).

**E a 097 e a 098, de 10/11/2026**: a lista de equipamento do diário
(`diario_equipamentos`) e o laço dela com o cadastro de insumos
(`insumo_id`). ⚑ **Sem elas o diário NÃO quebra** — foi feito de propósito, porque o
código sobe para o Render antes de alguém apertar o botão: a tela mostra o
cartão vazio, o campo de texto continua valendo e a busca simplesmente não
varre a lista. Depois do botão, o cartão passa a funcionar sozinho.

Depois de apertar o botão do banco, apertar **uma vez** "Instalar o catálogo de
tipos", na tela do Arquivo: ele traz os seis tipos de documento novos (os quatro
de pessoa e os dois que a contabilidade devolve).

### 👥 O CADASTRO DE PESSOAS VAI PARA DENTRO DO ERP — em construção (04 e 05/11/2026)

O dono: *"a gente ainda está usando o Pipefy, e puxando uma planilha (…) isso
está gerando muito conflito (…) é importante a gente colocar logo o cadastro das
pessoas dentro do ERP e começar a trabalhar nele."*

**O apurado inteiro está em `CADASTRO_DE_PESSOAS.md`, nesta pasta** — e desde
04/11/2026 ele já inclui a leitura dos DOIS PIPES e de TRÊS CENÁRIOS DO MAKE que
o dono enviou: o que está morto, as gambiarras que o ERP resolve de graça, o
cadastro campo por campo, os 28 tipos de solicitação com o destino de cada um, e
as decisões que ele já tomou. **Ler de lá, não refazer.** Os campos dos pipes
ficam versionados em `referencia_pipefy/`, porque o Pipefy vai morrer e depois
disso não haverá outra descrição do que o DP coletava.

**As decisões dele, para não serem perguntadas de novo:** Pipefy e planilha
MORREM (e até lá o ERP passa a ALIMENTAR as planilhas de transporte/GM/diaristas
— o sentido inverte); todos os pedidos vão para o DP; colaborador e prestador
são UM cadastro só, mantendo CTPS/Prestador e o tipo de contrato como campos; e
importa-se **só quem está ativo** (~575 pessoas, não 3.664 — os 2.960 desligados
ficam na planilha como base morta).

**O QUE JÁ ESTÁ CONSTRUÍDO (05/11/2026), e nada aplicado ao banco ainda:**
migrações **085 a 088**; `core/cadastros/cargos.py` e `pessoas.py`; os
importadores `cargos_planilha.py` (rodado de verdade: 135 linhas → 62 cargos ×
13 convenções) e `pessoas_planilha.py`; a fila do DP com 13 tipos
(`core/pessoal_solicitacoes.py`); a ficha em seis abas, a tela de cargos e a de
solicitações. **129 testes novos.**

**A IMPORTAÇÃO DAS PESSOAS espera só o arquivo** (Pessoal › Colaboradores ›
"Importar do Pipefy"). Ela confere antes de gravar, reconhece a coluna pelo
nome nos três formatos (rótulo do pipe, aba "Dados Documentos", nome do ERP),
**não sobrescreve quem já está no ERP** — lista o que divergiu — e mostra as
colunas que não reconheceu, porque silêncio aí seria perder dado sem ninguém
ver. Detalhe na seção 7a do `CADASTRO_DE_PESSOAS.md`.

**Dois defeitos achados fazendo, que valem para quem mexer nesta área:**

1. **O PIS repetido da planilha.** O PIS é único no banco (migração 086) e a
   planilha do Pipefy repete — digitado à mão por anos. Sem conferir antes, o
   banco estourava no meio e **todas as linhas seguintes falhavam em cascata**.
   Agora cada linha tem ponto de retorno próprio e o repetido é recusado com o
   nome do outro cadastro.
2. **`autoflush=False` esconde o que acabou de ser criado.** `salvar()` criava o
   primeiro vínculo com `s.add` e não dava `flush`; quem chamasse
   `vinculo_aberto()` na mesma transação (o atendimento de pré-cadastro na fila
   do DP) não o achava e **abriria um segundo vínculo**. Regra geral: nesta
   sessão, objeto novo que vai ser LIDO na mesma transação precisa de `flush`.

**AS DECISÕES DELE DE 05/11/2026, que fecham três perguntas:**

1. **A aba "Dados Documentos" é substituída pela base de colaboradores do ERP**
   (*"Dados Documentos não será substituída pela base de dados dos
   colaboradores do ERP?"* — sim). Quem precisar daquele dado passa a ler o ERP.
   **O que ainda falta é o COMO:** as planilhas de transporte, GM e diaristas, e
   a cópia `analisesps.colaborador` que a folha usa, vão **ler do ERP** ou o
   **ERP vai escrever nelas**? São dois trabalhos diferentes.
2. **Todo papel do cadastro vai para o GOOGLE DRIVE** (*"todo documento, anexo,
   pdf, imagem que for ser salvo dos cadastros dos colaboradores, lembrar de
   salvar no Google Drive"*). É o que o Arquivo do ERP já faz — privado, com
   `GOOGLE_CREDENTIALS_BASE64`. **É uma troca de lugar:** o Pipefy guardava no
   **Dropbox**, em `/BWS DP/FUNCIONÁRIOS/<Nome>`. Esse passivo é trabalho à
   parte. E o catálogo ganhou os quatro tipos que faltavam (comprovante de
   endereço do colaborador, foto, documento de dependente e outro documento da
   pessoa) — entram apertando "Instalar o catálogo de tipos".
3. **Riscos e EPI do cargo estão vazios de verdade** (*"o que foi vazio na
   tabela de cargos é pq tá vazio mesmo"*). Não há o que importar.

**O SENTIDO DA LEITURA FICOU DECIDIDO (05/11/2026), e ele encurta o trabalho:**
*"o analisesps na parte de Folha de PGT, ele fará a leitura das informações e
ponto a partir do ERP pra poder montar os dados de pgt. (…) em breve vamos
migrar todas essas telas de pagamento de colaboradores para o ERP tb, pq o
analisesps tb será desativado. Estamos num processo de migração entre omie,
planilha, pipefy, analisesps para ERP."*

→ **O ERP não escreve em planilha nenhuma.** Quem precisa do cadastro **lê
daqui**. A fase de "inverter o sentido" foi CANCELADA, e no lugar dela entraram
duas peças:

1. **`pessoas.para_folha()`** — o cadastro de quem recebe, com os nomes de campo
   **da tabela `analisesps.colaborador`**, para trocar a ORIGEM sem reescrever a
   folha. É função e não rota HTTP porque os dois módulos rodam no mesmo
   processo e no mesmo banco: rota exigiria segredo novo (proibido pelo
   `CLAUDE.md`) e uma volta de rede dentro da máquina. A rota
   `/erp/api/colaboradores/para-folha` existe para a TELA, com
   `editar_colaboradores` — ela carrega salário, PIS e chave Pix.
   **Para o chat do Análise de SPs:** é só trocar quem alimenta
   `analisesps.colaborador`. Não mexi em nada daquela área.
2. **A conferência lado a lado**, para o período em paralelo que ele pediu
   (*"ficaremos com os dados em paralelo por alguns dias"*). Rodar a importação
   em "Conferir sem gravar" com a planilha do dia mostra os dois lados: o que
   divergiu em quem existe nos dois (tudo o que a folha lê — auxílios, diária,
   cargo, obra, datas, não só nome e salário) e **quem está no ERP e não está na
   planilha**. Nada é mexido, e ninguém é desligado por faltar num arquivo.

⚠️ **ORDEM QUE ELE DEFINIU, e não pode ser invertida:** a leitura da planilha só
é desligada **depois** de o cadastro do ERP estar rodando e testado com gente de
verdade dentro. Até lá, os dois mundos vivos.

**O cenário `Card Movido` chegou e foi lido** (190 módulos, o maior deles): ele
**não escreve nenhuma coluna** que a atualização não escreva, então o mapa das
74 está completo e a importação não precisou de retrabalho. O que ele revelou de
novo está em `referencia_pipefy/cenarios_do_make.md`: o Dropbox como lugar dos
papéis, o **MobPonto** (cadastro e inativação por API, com e-mail ao DP quando
falha) e duas planilhas que só serviam para gerar documento.

⚠️ **Pergunta aberta que não é desta área:** quem cadastra a pessoa no
**MobPonto** quando o Pipefy morrer. O ponto do ERP é REP-P e tem cadastro
próprio; o MobPonto ainda aparece no Análise de SPs.

**O que ainda falta saber** (seção 8 do arquivo): os outros até 6 cenários do
Make — em especial o que ESCREVE a linha nova na aba "Dados Documentos", porque
nenhum dos três que vieram escreve; o conteúdo das tabelas do Pipefy (Cargos,
Colaboradores, Desligados); e o destino dos cinco tipos de pedido que hoje são
manuais.


### 🔗 O PONTO PASSOU A MORAR DENTRO DE PESSOAL (06/11/2026)

> *"a gente tem lá pessoal e tem ponto. Eu tô achando que já seria o momento de
> integrar isso aí. (…) tem cadastro da pessoa, tem cadastro no ponto. Tem a
> tela de visualizar pessoas num lado, no outro. Não deveria ser assim, né? A
> gente tem que falar a mesma linguagem nos dois lados, afinal é a mesma
> empresa, é o mesmo ERP."*

**O MENU** — `_juntar_ponto_com_pessoal()`, no fim do `routes.py`. As 13 abas do
ponto passam para a área **Pessoal** (17 no total), e a ordem é **pelo dia a
dia**, não pela origem: Colaboradores, Quadro, Validações, Espelho, Hoje,
Solicitações ao DP, Contabilidade, Despesas, e o resto atrás. Juntar na ordem
de origem poria "Despesas com colaborador" na frente do Quadro.

⚠️ **POR QUE ISSO VIVE NO ARQUIVO DO ERP e não no do ponto:** o menu é do ERP.
O ponto se registra inserindo o módulo dele na lista (`ponto/gestao.py`,
`_registrar_no_menu`); quem decide como a lista se organiza é o `routes.py`.
Assim a junção **não tocou em nenhum arquivo da área do ponto** — e se o ponto
não carregar, a função não faz nada e o ERP sobe igual. Nenhuma rota mudou,
nenhuma permissão mudou: as telas do ponto continuam no mesmo endereço, só
acendem "Pessoal" lá em cima.

**A aba "Pessoas" do ponto virou "Pessoas no ponto"** — é a tela que ele apontou
como duplicada. Ela continua existindo (é de outra área e tem uso próprio: a
foto de cadastro), mas o nome passa a dizer qual das duas é.

**O FIM DOS DOIS CADASTROS, que é a parte que importa:** a ficha da pessoa no
ERP passa a **ler e gravar as marcações do ponto** — bate ponto, entra no
aplicativo, é administrativo de obra, pede pelo próprio celular, tem PIN, e o
que impede o acesso. Tudo pelas funções do PRÓPRIO ponto (`papeis.definir`,
`acesso.diagnostico`), nunca pela tabela dele por fora: se a regra do ponto
mudar, muda num lugar só. Ponto fora do ar devolve o motivo em português e a
ficha abre igual — travar a ficha porque o ponto não respondeu seria trocar um
problema pequeno por um grande.

### 🚪 O PORTAL DA OBRA GANHOU TELA, E ELA É DO ERP (06/11/2026)

> ⚠️ **SUPERADO EM 07/11/2026.** A tela saiu de pública e passou a exigir o
> login DO ERP, e o laço com o aplicativo do ponto foi desfeito. O ENDEREÇO
> continua `/erp/portal` — cheguei a trocá-lo e o dono preferiu o antigo. O que está escrito abaixo descreve o desenho antigo — fica
> aqui porque o ERRO é instrutivo. Ver a entrada de 07/11 mais abaixo e a §6-ter
> do `AGENTE_DP.md`.

Eu havia deixado a tela do portal pendente do chat do ponto. **Não precisava.**
Ela é uma página só (`/erp/portal`), que **não usa o `erp_base.html`** — quem
abre é gente de obra no celular, sem login do ERP, e o `erp_base` traria o menu
de 17 telas e a sessão do ERP, nada disso existe ali.

Faz as três coisas: **devolver documento** (primeiro na tela, porque é o que tem
prazo), **abrir pedido** (os tipos e os campos vêm da API, nunca duplicados no
JavaScript) e **acompanhar** o que a pessoa abriu. Sem a sessão do aplicativo do
ponto, mostra "entre pelo aplicativo" com o link — nunca erro técnico.

⚠️ **A trava das telas aprendeu uma coisa nova:** `test_telas_javascript.py`
exigia que nenhuma tela redeclarasse os ajudantes da base (`els`, `dataBR`), o
que é certo para quem herda do `erp_base`. A página solta é o contrário: ela
**precisa** declarar os próprios. O teste agora separa as duas, e cobra de cada
uma a regra dela.

~~**O que ainda falta e é do chat do ponto:** um link para `/erp/portal`
dentro do aplicativo.~~ **Isto deixou de existir em 07/11/2026:** o ponto ficou
só para o ponto, e não há mais link nenhum do ponto para o ERP.

### 🧭 A TELA DE COLABORADORES VIROU FERRAMENTA DE GESTÃO (05/11/2026)

Ele abriu a tela que eu havia entregado e cortou, com razão:

> *"para gestão, não está legal. (…) o que é que o DP tem que fazer em relação
> aos colaboradores? Onde é que a gente vai tratar isso? (…) no pipe, como tem
> as fases, a gente tem subdivisões lá que a gente sabe o que é que tem que
> fazer, o que é que tem que cuidar, o que é que está pendente. E aqui, dessa
> forma, não tem. O filtros não, praticamente não tem nada. Super pobre."*

**O que mudou:**

1. **Filtro lateral, o padrão do ERP** (ele: *"eu já tinha falado que isso é
   para ser padrão para todo o ERP"*). Etapa do cadastro, situação, vínculo,
   obra, cargo, convenção, forma de pagamento — e um bloco "o que está
   pendente" com falta de dado, falta de papel, pedido na contabilidade,
   documento na obra, ativo sem obra e sem forma de pagamento.
2. **Painéis de pendência que SÃO filtros.** Número solto não serve: o valor
   está em ir de "12 sem papel" para as 12 pessoas em um clique. A conta de
   cada painel é feita sobre o recorte dos outros filtros, mas ANTES do painel
   escolhido — senão clicar num zeraria a conta dos outros.
3. **A etapa aparece na linha**, com a conta ao lado de cada etapa no filtro.
   É o quadro do Pipefy virado lista: a pergunta "quem está parado e onde" tem
   resposta sem abrir ficha nenhuma.
4. **As pendências aparecem na própria linha** (quantos dados, quantos papéis,
   quantos pedidos), com o detalhe no `title` — o DP vê o que fazer sem clicar.

**A FICHA DA PESSOA VIROU QUATRO ABAS** (Resumo · Ponto e espelho · Pagamentos ·
Documentos), porque ele cobrou: *"o cadastro da pessoa é para bater com o
cadastro ponto, é para ser tudo integrado (…) preciso ver a folha de ponto, ver
espelho, poder exportar os espelhos, poder ver histórico de pagamentos (…) você
aqui está restringindo muita informação."*

⚠️ **O PONTO NÃO É REIMPLEMENTADO AQUI.** A aba chama a API do próprio módulo
(`/erp/api/ponto/espelho/<id>`) e o botão de exportar abre a tela de impressão
dele. Duas contas de ponto divergiriam no primeiro mês, e aí ninguém saberia
qual é a certa. A aba só aparece para quem tem `ver_ponto`.

**DOIS DEFEITOS MEUS, e os dois valem registro:**

1. **Texto branco em fundo branco.** Eu usei a classe das abas da BARRA AZUL
   (`topo-aba`, texto branco) dentro de uma janela branca. Ele viu na hora:
   *"está branco, aí a gente quase não consegue visualizar. Está quase
   apagado."* A classe certa para fundo claro é `subaba`, que passou a servir
   para `<button>` também — antes só estava pensada para `<a>`.
2. **`rollback` que jogava fora o trabalho de quem chamou.** A contagem de
   pendências do DP é protegida (as tabelas podem não existir antes do botão do
   banco), e eu desfazia a sessão inteira no erro — uma tela abrindo
   desfaria uma transação em curso. Agora cada contagem roda no seu ponto de
   retorno. **Regra geral: `except` em consulta de apoio usa `begin_nested`,
   nunca `s.rollback()`.**

**CARGOS E CONVENÇÕES SAIU DO MENU.** Ele: *"foi dado muito destaque a uma tela
dessa. Isso aqui é para estar dentro de uma espécie de configurações."* Está em
**Configurações › Cargos e convenções**, pelo mesmo motivo que Empresas saiu do
topo em 10/09/2026: é tabela que se mexe quando sai dissídio, não trabalho de
todo dia.

**DESPESAS COM COLABORADOR ficou como está, por decisão dele:** *"isso aqui a
gente não vai mexer agora, que isso aqui a gente vai migrar a parte de folha de
pagamento para cá. Ela vai englobar tudo que já tem no Análise de SPs."*

### 🤝 O CICLO DP ↔ CONTABILIDADE, E O AGENTE (05/11/2026)

**A metodologia inteira está em `AGENTE_DP.md`, nesta pasta.** Ler lá antes de
mexer: este resumo não substitui o desenho.

O dono explicou o fluxo que o Pipefy fazia e pediu *"vá além em relação ao
agente de DP. O que ele deveria fazer? Quais rotinas ele deveria cuidar? Quais
interações entre DP, Contabilidade e os administrativos de obra que fazem as
requisições ele deveria fazer, e como?"*

**O FLUXO, agora dentro do ERP:** a obra pede (fila do DP, migração 088) → o DP
confere e completa o que está nos documentos → **o cadastro BIFURCA pelo
vínculo** (migração 089): prestador resolve no DP (PJ gera contrato a assinar;
diarista e autônomo mensalista concluem ali), CTPS vai para a contabilidade → o
ERP **pede, cobra e confere o retorno** (migração 090) → conclui.

**O QUE ESTÁ CONSTRUÍDO:**

- **sete templates de pedido à contabilidade** — assinatura de CTPS (admissão),
  alteração de cargo, férias, dependente, cônjuge, desligamento e cancelamento
  de desligamento. Cada um com o que **espera de volta** (tipo do catálogo), o
  **prazo em dias úteis**, o teto de cobranças e **a lista de campos que têm de
  bater** no documento que voltar. A *documentação rescisória* não é template:
  ela é o RETORNO do desligamento, e foi ele quem disse por quê;
- **o texto do e-mail é guardado, não recalculado** — o modelo muda com o tempo,
  e o pedido de março tem de continuar mostrando o texto de março. É o que
  permite discutir com a contabilidade o que foi pedido;
- **retorno que não bate NÃO conclui**: abre divergência com o de/para campo por
  campo. Para fechar, ou o cadastro é corrigido, ou alguém aceita a divergência
  **com motivo escrito**. Carimbar como certo um documento errado é justamente o
  problema que ninguém pega hoje;
- **as sete rotinas do agente**, cada uma com três modos (DESLIGADA / SUGERE /
  FAZ) e parâmetros próprios. **Todas nascem desligadas** — pedido dele.
  **CINCO das sete não usam IA nenhuma** (triagem, despacho, cobrança, vigia,
  relator): são regra de negócio e conta de calendário. O agente começa útil e
  burro, e fica inteligente depois.

**O PONTO CEGO FOI FECHADO NO MESMO DIA, e eu estava errado sobre o custo.** Eu
havia registrado que o ERP não lê caixa de entrada e que fechar isso exigiria
credencial nova. Ele derrubou: *"Que agente é esse que depende de uma
intervenção humana? Aí não é agente. (…) o ERP precisa estar fazendo a leitura
das caixas de entrada, baixando anexo de forma completamente autônoma."*

E o custo que eu apontei não existia: **`imaplib` e `email` são da biblioteca
padrão** (nenhuma dependência nova) e a senha da caixa fica **cifrada no banco**,
configurada na tela — a mesma mecânica da senha de SMTP das empresas, sem envvar
nova e sem deploy para ligar.

**A leitura casa a resposta com o pedido em três tentativas:** o `Message-ID`
que o ERP gerou ao enviar (o certo), a marca `[CT-00001]` no assunto (quando o
cabeçalho não volta) e o CPF no texto (só com UM pedido aberto da pessoa). Com
dois, **não escolhe** — anexar a rescisão no pedido de férias é pior que não
anexar, e a mensagem fica "sem dono" com o motivo escrito.

**OS CANAIS, decididos por ele:** contabilidade por **e-mail** nos dois
sentidos; administrativo de obra por **WhatsApp** (avisar e cobrar); e a
**devolução de documento pelo SISTEMA, nunca por WhatsApp** — *"foto de
documento em conversa não é arquivo"*. Os dois tipos novos da mensageria
(`erp.dp_devolucao`, `erp.dp_pedido`) nascem no WhatsApp, que é exceção à regra
de 05/10/2026 e está registrada no teste da mensageria com o motivo: quem está
na obra não tem Telegram.

**O PORTAL JÁ EXISTE, E É O APLICATIVO DO PONTO.** Ele perguntou como ficaria o
permissionamento entre ERP, portal e ponto — e a resposta é que não há portal
novo. São TRÊS mundos de acesso que não se misturam: o ERP (e-mail e senha,
perfil → ações → seções), o portal (CPF + PIN do app do ponto, papéis do ponto)
e o aparelho (token do dispositivo). O ERP **lê a sessão** que o app do ponto
abriu — os dois rodam no mesmo processo e dividem o cookie — e **não
reimplementa nenhuma regra de alcance**: quais obras a pessoa alcança e quem
pode pedir por outros vêm de `ponto/core/papeis.py`. Duas regras de alcance que
divergem seria o pior dos mundos.

~~⚠️ **O QUE FALTA PARA O PORTAL APARECER:** a tela dele mora no aplicativo do
ponto.~~ **Desfeito em 07/11/2026.** A tela é do ERP, em `/erp/portal`, com o
login do ERP. O chat do ponto não tem nada a fazer aqui.

**O limite do agente está NO CÓDIGO, não só no documento** (`ROTINAS[...]
["nao_analisa"]`, e um teste que exige a frase): ele não desliga, não admite,
não muda salário nem cargo por conta própria; não manda e-mail sem pedido
registrado com autor humano; não conclui com divergência; não sobrescreve o que
alguém digitou; e tudo o que faz fica marcado como dele.

### ✉️ A TELA MENSAGENS ENTROU NO ERP (05/10/2026) — feita pelo chat da Mensageria

Mesmo encaixe do ponto: as rotas moram em `app/apps/mensageria/gestao.py` e se
penduram no blueprint do ERP por importação protegida no fim de `routes.py`.
Menu **Mensagens** (antes de Administração), abas *Tipos e canais* e
*Enviadas*. O que mudou nos arquivos do ERP, e só isto:

- `core/auth/permissoes.py`: duas ações novas, `ver_mensagens` (Administrador,
  Diretor financeiro, DP) e `configurar_mensagens` (Administrador), com rótulo
  e implicação; `core/auth/secoes.py`: seção `adm_mensagens`;
- migração **083** (`083_mensageria.sql`): schema `mensageria` (tipos, envios,
  parametros) e a seção nos perfis semeados. **Próxima migração do ERP é a 084.**
  ⚠️ Ao publicar, apertar "Aplicar atualizações do banco" no mesmo momento;
- seis chamadas ao notificador (`core/notificacoes.py`, `agente`, `encaminhar`,
  `perguntas/agendadas`, `comum/ia_custo`, `suprimentos/insumos`) ganharam
  `finalidade="erp.<tipo>"` — uma linha cada. **Aviso novo no ERP nasce com
  um tipo no catálogo** (`mensageria/core.py`, `CATALOGO`) e passa
  `finalidade=`; nada de ler `NOTIFICAR_*`.
- `routes.py`: a importação protegida no fim, e só.

Quem decide por onde cada aviso sai é a tela, não mais a variável do Render.
Detalhe em `app/apps/mensageria/README.md`.

### ⏱ O MÓDULO PONTO MORA DENTRO DO ERP (03/10/2026) — feito pelo chat do ponto

A gestão do ponto eletrônico (`app/apps/ponto/`) é um módulo do menu do ERP:
**Ponto**, com sete abas. As rotas moram em `app/apps/ponto/gestao.py` e se
penduram no blueprint do ERP por uma importação protegida no FIM de
`erp/routes.py` — se o ponto quebrar ao carregar, o ERP sobe sem ele. O que mudou
nos arquivos do ERP, e só isto:

- `core/auth/permissoes.py`: cinco ações novas (`ver_ponto`, `tratar_ponto`,
  `aprovar_afastamento`, `fechar_competencia`, `configurar_ponto`) com rótulo;
- `core/auth/secoes.py`: área "Ponto" com quatro seções (`pon_gestao`, `pon_dp`,
  `pon_competencia`, `pon_config`);
- migração **082** (`082_secoes_do_ponto.sql`): os perfis semeados ganham as
  seções do ponto iguais ao cargo. (A 083 é a mensageria — ver acima.)
- `routes.py`: a importação protegida no fim, e só.

**Para quem mexer nesses arquivos:** o ponto chama `routes._contexto`,
`routes._pode_agora`, `routes._usuario_logado`, `routes._exigir_saldo_de_ia`,
`routes.MODULOS`/`_MODULO_DA_ABA`, `permissoes.obras_de_registro_sem_autor` e
`core/documentos/drive.py` / `leitor.py`. Renomear qualquer um quebra o ponto —
os testes `tests/test_ponto_*` acusam.


### UM CADASTRO, UMA PORTA — o documento é atalho DENTRO do formulário

17/09/2026, depois de eu ter posto um botão "Cadastrar pelo Cartão CNPJ" ao lado
do "+ Nova empresa (digitando)":

> *"Não gostei da opção 'cadastrar pelo Cartão CNPJ'. Em nova empresa não
> precisa colocar 'digitando'. Você abre os campos da empresa normal, mas DENTRO
> do cadastro a opção de adicionar o Cartão CNPJ, da mesma forma que a gente
> trabalha (…) igual. Senão não fica intuitivo o uso do sistema. Quando eu
> cadastro a obra, dentro do cadastro já tem a opção de adicionar o contrato e
> fazer a leitura; aqui tem que ser da mesma forma. **Isso tem que replicar para
> todas as outras áreas — o funcionamento do sistema tem que ser similar.**"*

**Esta é uma regra de desenho, não um ajuste de tela.** Vale para todo cadastro
novo daqui para a frente:

> Um cadastro tem **uma porta**: o formulário com os campos. O documento que
> preenche esses campos é um **atalho DENTRO dele** — um bloco no topo,
> "jogue o documento aqui" —, nunca um segundo botão ao lado. Dois caminhos
> paralelos para a mesma coisa obrigam a pessoa a escolher antes de saber a
> diferença, e é aí que o sistema deixa de ser intuitivo.

Onde está: `abrirCadastroDeEmpresa`, no `erp_base.html` — uma função só, usada
pela tela de Empresas e pela criação de obra. Ela monta **diálogo próprio**
(`dlg-empresa`) de propósito: quando é chamada de dentro da criação da obra, o
diálogo da obra está aberto e não pode ser substituído — o que a pessoa
preencheu lá se perderia.

Com arquivo lido, a empresa nasce E o cartão fica arquivado nela, na mesma
transação. Sem arquivo, é o cadastro de sempre. A pessoa não escolhe caminho:
escolhe se tem o papel à mão.


### 🐞 A TAG "SEM EMPRESA" NÃO SUMIA — e o formato do defeito, de novo

23/09/2026, o dono:

> *"atualizei o cadastro da obra com a empresa, mas a crítica de sem empresa
> não saiu"*

**Ele estava certo, e o defeito era pior que "não grava".** A empresa era
gravada, a ficha da obra mostrava certo, e a tag vermelha **"Sem empresa"**
continuava no painel de Obras — para sempre, em TODAS as obras, inclusive nas
que estavam corretas desde o começo.

A causa: o alerta do painel lê o campo da **LISTA** de obras
(`/erp/api/obras`), e a lista nunca mandava `empresa_id`. A ficha
(`/erp/api/obras/<id>`) mandava — por isso o cadastro parecia certo quando se
abria, e errado quando se fechava.

**É a terceira vez que o MESMO formato de defeito aparece** (o código da obra,
a conta de pagamento, o seguro-garantia): *campo gravado e não devolvido*. Aqui
com um agravante — o sistema não ficava calado, ele **afirmava em vermelho uma
coisa falsa** sobre um cadastro correto. Aviso que mente é pior que aviso que
falta: ensina a equipe a ignorar os avisos que valem.

**Consertado devolvendo `empresa_id` na listagem**, com quatro testes de banco
que percorrem o caminho inteiro: obra nasce sem empresa e vem marcada; definir
pelo cadastro apaga a crítica; definir pelo atalho da tela de Empresas
**também**; e tirar a empresa traz a crítica de volta.

### 📎 CORRIGIR E EXCLUIR O DOCUMENTO ANEXADO (23/09/2026)

Na mesma conversa:

> *"vendo em documentos de obra, caso eu adicione um documento de forma
> equivocada e precise alterar, não tem opção pra isso. Ou até mesmo excluir
> algo que esteja errado."*

Também certo. **Fora da tela do Arquivo, anexar era via de mão única**: a lista
de documentos da obra (e a do título, e as fotos da medição) só oferecia
"Abrir". Errar o tipo é o que mais acontece — a caixinha já vem preenchida, e
quem está com o papel na mão clica em Anexar sem trocar.

Curiosidade que explica o buraco: a rota de **excluir anexo já existia** e era
usada só pela tela do Arquivo. As fichas nunca ganharam o botão.

**O que passou a existir:**

- **Corrigir** — troca o tipo e a descrição, com a trilha guardando o de/para.
- **Excluir** — tira o documento e apaga o arquivo (inclusive no Drive), com
  confirmação que diz o nome do arquivo, não um "tem certeza?" que ninguém lê.

**O ARQUIVO EM SI NÃO SE TROCA por baixo do mesmo registro, de propósito.**
Trocar os bytes apagaria a diferença entre "corrigi o rótulo" e "é outro
documento" — e é justamente essa diferença que a trilha precisa guardar.
Documento errado se exclui e se anexa o certo. (A tela do **Arquivo** é a
exceção e continua com "Trocar arquivo": lá o registro tem vida própria —
validade, dono, competência — e perdê-lo custa mais que o arquivo.)

**Mora no `erp_base.html`**, pela regra dele mesmo (*"o funcionamento do sistema
tem que ser similar"*): a tela escreve uma chamada e recebe os botões prontos;
quando o documento muda, o base avisa a tela e ela se redesenha. Vale hoje na
ficha da **obra**, na do **título** e nas **fotos de medição** da empreita.

**O que ficou de fora, e por quê:** trocar o **tipo** de um documento na tela do
**Arquivo** continua sem existir. Lá o tipo decide o nome do arquivo, quem
enxerga e a pasta no Drive — não é a mesma correção barata, e foi deixado de
fora conscientemente desde 17/09/2026. Se incomodar na prática, é trabalho
próprio.

### 🔍 A VARREDURA DOS CAMPOS — e por que ela foi feita num lugar só

22/09/2026, depois de algumas horas usando o sistema:

> *"Acho que precisa dar uma reanalisada nos campos. Às vezes tem campo assim
> que fica comendo as informações, deveria ter uma quebra de linha, não tem (…)
> campo de CPF, CNPJ, como não aparecer a formatação, já deveria aparecer. Os
> campos que têm busca, dá uma melhorada nessa engrenagem das buscas (…) mas
> não só para o que eu citei, de uma maneira geral também. Acho que tem que
> fazer uma varredura mais profunda aí."*

**A decisão que vale registrar não é o que foi consertado, é ONDE.** A queixa
dele foi *"todas as telas têm algum detalhe assim"* — e é verdade. Consertar
tela por tela custaria dias e deixaria de fora a próxima que alguém escrever,
que é exatamente como o problema nasceu. Então **tudo foi para
`erp_base.html`**, e o observador que já existia (o que põe caixa de busca em
lista longa) passou a aplicar também as máscaras.

Resultado: uma tela nova nasce com CNPJ formatado, busca decente e célula que
não come texto, **sem ninguém lembrar de nada**.

**1 · DOCUMENTO, TELEFONE E CEP GANHAM MÁSCARA SOZINHOS.** O campo é
reconhecido pelo NOME (`cnpj`, `cpf`, `documento`, `telefone`, `celular`,
`cep`…), inclusive dentro dos diálogos montados na hora. O banco continua
guardando **só dígitos** — máscara é de leitura e digitação; guardar formatado
faria "11.222.333/0001-81" e "11222333000181" virarem dois cadastros do mesmo
CNPJ.

Duas coisas que o cuidado exigiu:

- **O cursor não pula para o fim** ao corrigir no meio do texto. Sem isso a
  máscara é pior do que não ter.
- **`perguntar()` passou a dar `name` aos campos.** Sem isso, as dezenas de
  diálogos do ERP ficavam de fora — e foi essa a diferença entre consertar uma
  tela e consertar o sistema.

**O defeito que quase passou, e vale mais que o conserto:** a primeira versão do
reconhecedor aceitava só hífen e sublinhado como fronteira do nome. Como o texto
examinado é `"id nome"`, o CNPJ pegava — por causa do `_` em `cnpj_cpf` — e o
**telefone não**. Funcionava o bastante para parecer certo. Só apareceu porque
exercitei a máscara digitando um telefone de verdade no navegador, não por
leitura de código.

**2 · A CÉLULA MOSTRA DUAS LINHAS EM VEZ DE CORTAR NUMA.** A regra antiga estava
certa no problema e apertada demais na solução: nome longo virava uma torre de
quatro linhas, então cortou-se tudo em uma linha com reticências. Só que aí
*"MATERIAL PARA A FUNDAÇÃO DO BLOCO B"* vira *"MATERIAL PARA A FUND…"*, e **o que
distingue um lançamento do outro está no fim da frase**. Duas linhas é o acordo,
e o texto inteiro fica no balãozinho — mas **só quando sobrou**, porque
balãozinho repetindo o que já está escrito faz ninguém ler nenhum.

**3 · A ENGRENAGEM DA BUSCA.** Além da espera e do teto (ver a seção da tela de
lançamento), a comparação passou a ignorar três coisas que ela errava:

- **acento** — "jose" não achava "JOSÉ", e ninguém digita acento com pressa;
- **pontuação de documento** — colar "11.444.777/0001-61" da nota não achava
  nada, porque o cadastro guarda só dígitos;
- **ordem das palavras** — "silva joao" não achava "JOÃO DA SILVA".

E as buscas das próprias telas (Empresas, Colaboradores, Fornecedores) passaram
a achar o documento nas **duas formas** — agora que a tela mostra formatado,
procurar pelo que está escrito na tela tem de funcionar.

**A VARREDURA, medida:** 32 telas abertas no navegador e examinadas campo a
campo — célula cortada sem balãozinho, documento sem formatação, campo sem
máscara, lista longa sem busca, erro de JavaScript. **Zero pendências.** O
teste `tests/test_formato_dos_campos.py` guarda as regras e varre os templates
atrás de documento cru — ele achou três casos que a varredura no navegador não
alcançou, porque estavam em trecho que só aparece depois de um clique.

### 🧰 A TELA DE LANÇAMENTO, POR DENTRO (22/09/2026)

Cinco coisas, todas achadas pelo dono usando o sistema, e a mais importante
delas não era nenhuma das cinco — foi a frase dele no meio: *"putz, mas tô
vendo que tem muitas falhas operacionais pequenas, isso vai dar muito trabalho
pra corrigir. Toda tela existe várias."*

**Vale registrar a resposta, porque ela muda como priorizar:** falha pequena
achada USANDO é barata de consertar e cara de deixar. Cada uma dessas cinco
levou de dez minutos a uma hora. O que custa caro é o que passa despercebido —
como a competência indo para o mês errado, ou a crítica de duplicidade parando
calada. Achar essas coisas com o sistema na mão é o método funcionando, não
falhando.

**1 · A BUSCA TRAVAVA — e o conserto vale para o ERP inteiro.**

> *"Tem algo esquisito na busca pelo nome do credor, ele fica uns segundos meio
> travado quando tentamos digitar, sem aparecer nada. Pensamos que não tá
> funcionando."*

A caixa de filtro que o ERP põe sozinha em lista longa refazia a lista inteira
**a cada tecla**, clonando uma a uma todas as opções que casassem. Com 1.702
credores (e 3.279 insumos na outra tela), digitar "jo" mandava o navegador criar
milhares de elementos, e ele para de responder enquanto faz isso. Quem digita
rápido enfileira uma refação por letra, e o travamento soma.

Duas correções, e nenhuma resolve sozinha: **espera** de 140ms depois da última
tecla (digitar uma palavra refaz uma vez, não cinco) e **teto** de 60 achados,
com uma linha dizendo quantos ficaram de fora. O corte é DITO, nunca silencioso
— lista cortada calada faz a pessoa jurar que o cadastro não existe.

Isso conserta a busca de credor, de insumo, de categoria, de obra e de
colaborador de uma vez só.

**2 · LINHA DIGITÁVEL SÓ QUANDO A FORMA PEDE.** O campo ficava lá em Pix, em TED
e em débito automático, com a dica "somente para boleto ou guia" dentro dele.
Campo que não serve ao caminho escolhido não é neutro: faz parar para decidir se
aquilo é com você, em toda parcela. Agora só aparece em BOLETO (obrigatório) e
GUIA (opcional, porque DARF e GPS nem sempre trazem uma).

**3 · CADASTRAR O CREDOR SEM SAIR DO LANÇAMENTO.**

> *"Se o credor não tem cadastro, o ERP deve avisar e tem que ser permitido o
> cadastro já a partir da tela."*

Mesma regra de "uma porta" que já valia para empresa e obra. Tem botão
**+ Cadastrar credor**, e quando o documento lido traz um emitente que não está
cadastrado, um aviso o nomeia e oferece cadastrar com os dados já preenchidos —
antes a pessoa procurava na lista um nome que não existia.

**4 · A CONTA PENDENTE, E A SAÍDA DO BECO.** Este é o ponto que mais exigiu
decisão.

> *"'Dados bancários vivem no cadastro do credor, nunca no lançamento.' Isso
> não tem sentido se tivermos cadastrando na hora. E ainda tem que prever como
> sairemos da situação que cadastro o credor enquanto lanço e preciso voltar pra
> cadastrar a forma de pgt."*

A homologação em duas pessoas existe contra o golpe da troca de conta: quem
lança não pode ser quem libera o destino do dinheiro. **Deixar o lançador criar
conta já homologada destruiria o controle. Não deixar cadastrar nada obriga a
jogar fora o lançamento e recomeçar.**

A saída é PENDENTE: a conta nasce pendente, o lançamento é **gravado**, o título
nasce **bloqueado** pela crítica C2 — que já existia —, e quem tem alçada
homologa e manda **Reanalisar**. O trabalho não se perde e o controle não cai.

Duas coisas tiveram de mudar para isso funcionar:

- **A recusa no lançamento saiu.** Ela era REDUNDANTE: o motor de análise já
  bloqueava o mesmo caso, e título bloqueado não pode ser aprovado nem pago. O
  que continua recusado é o que é erro de verdade — conta de outro credor, ou
  conta de forma diferente da escolhida.
- **Nasceu o botão Reanalisar**, em Títulos. Sem ele o beco continuava: a
  análise só rodava na criação, então homologar a conta não adiantava nada e o
  título ficava preso para sempre. Reanalisar **não aprova** — devolve o título
  para a fila, e a aprovação continua sendo de outra pessoa.

E a dica que o dono apontou foi reescrita. A regra continua de pé, mas o que ela
quer dizer é outra coisa: o dado bancário fica no CADASTRO do credor — é de lá
que o pagamento sai, homologado por outra pessoa —, não solto dentro do título.
Cadastrar na hora não fere isso.

**5 · VARREDURA DOS CAMPOS**, como ele pediu. Duas incoerências a mais saíram:
a dica da conta dizia *"este credor não tem conta BOLETO cadastrada"* em formas
que não usam conta de credor nenhuma; e o rótulo **"Conta homologada"** passou a
mentir quando a conta está pendente — virou **"Conta do credor"**.

### 🐞 O CÓDIGO DA OBRA NÃO MUDAVA — e o formato do defeito vale mais que ele

22/09/2026:

> *"Tentei alterar o código de uma obra, ele salva, mas quando volta pro
> cadastro não muda."*

**A tela SEMPRE mandou o `codigo`.** A rota de atualização da obra tem uma lista
fixa dos campos que aceita, e `codigo` não estava nela. **O que não está na
lista é descartado sem reclamar** — então o salvamento respondia "ok", a tela
recarregava do banco, e o código voltava o mesmo.

**Erro que responde sucesso é pior que erro que responde erro:** não há o que
investigar, e a pessoa fica achando que fez errado. Vale varrer as outras rotas
com lista fixa de campos procurando o mesmo padrão.

Agora dá para trocar, com três guardas: o código não pode ficar vazio, não pode
ser o de outra obra (o recado diz **qual** obra já usa), e a troca fica
registrada na trilha com o **de → para**. Trocar o código é RENOMEAR: os
lançamentos apontam para o número interno da obra e seguem intactos.

**O que fica de fora, e é decisão sua:** a planilha "C. Diários", que a emissão
de NFS-e lê, casa a obra pelo código escrito nela. Renomear aqui **não** muda a
planilha — se o código for usado lá, acerte nos dois lugares.


### 📅 COMPETÊNCIA SAIU DO LANÇAMENTO — e continua certa

22/09/2026:

> *"No lançamento do título não queria precisar lançar competência, nem usamos
> isso."*

Ela saiu do **formulário**, não do sistema, e a distinção é o ponto: três coisas
dependem da competência e nenhuma aparece naquela tela — o relatório analítico
filtra e agrupa por ela; as críticas de duplicidade comparam *"mesmo valor no
mesmo mês"* (D4) e *"aluguel já lançado neste mês"* (D5) por ela; e a NFS-e
emitida leva a competência dentro do XML.

**A dedução, nesta ordem:**

1. a **emissão do documento**, quando informada — é a resposta contabilmente
   certa, e é campo que a pessoa já preenche (ou que a leitura da nota preenche
   sozinha);
2. o **menor vencimento** entre as parcelas;
3. hoje, como último recurso.

**"Hoje" em primeiro lugar seria o erro fácil e caro:** uma nota de agosto
lançada em outubro cairia no custo de outubro, e a obra fecharia o mês com
despesa que não é dela.

**A armadilha que quase passou:** a crítica de duplicidade é chamada ANTES de
gravar, com o que está na tela. Sem a mesma dedução lá dentro, ela receberia
competência vazia e as regras D4 e D5 parariam de rodar **caladas** — a falha
mais cara que existe, porque ninguém nota que a rede de proteção saiu do ar. A
dedução foi para os dois lados, e há teste exigindo que concordem.

**Se um dia precisar do campo de volta** (nota de dezembro paga em janeiro, por
exemplo), é meia hora de trabalho: o sistema continua aceitando a competência de
quem a mandar — o importador do Pipefy manda.

### ⚠️ MIGRAÇÃO 080 — apertar "Aplicar atualizações do banco"

Liga a **conta bancária a uma empresa** e o **título à empresa que paga**. Sem
ela, a tela de Configurações e a de Pagamentos abrem com erro.


### 🏦 A CONTA BANCÁRIA PASSOU A TER DONA — e o título, a empresa que paga

22/09/2026, o dono olhando a tela de contas:

> *"Uma coisa que acho que precisa fazer, ou não? Associar banco a uma
> empresa."*

**Ele achou um buraco de verdade, e maior do que a pergunta sugeria.** A conta
bancária era uma lista solta — descrição, banco, agência, conta — e não
pertencia a empresa nenhuma. Quem tinha empresa era a OBRA; a conta, não. Três
consequências, todas reais:

1. Em toda tela que escolhe conta — pagar, importar extrato, apontar a conta da
   obra — apareciam as contas de **todos os CNPJs misturadas**, sem nada dizendo
   de quem era cada uma. A única defesa era a pessoa reconhecer pela descrição.
2. Nada impedia **pagar a despesa de uma empresa pelo caixa de outra**. Esse
   erro não se conserta no sistema: o dinheiro saiu do CNPJ errado, vira acerto
   entre empresas e passa por movimentação bancária de verdade.
3. *"Quanto tem em caixa nesta empresa"* não tinha resposta.

**E TEM O OUTRO LADO, que é o que torna a conta-com-empresa útil:** o TÍTULO
também não sabia de que empresa era — ela só existia indiretamente, pela obra
do rateio. Sem os dois lados não há o que comparar na hora de pagar. Por isso a
migração 080 cria as **duas** colunas.

**A premissa que tornou a dedução possível**, e o dono confirmou com todas as
letras ao ser perguntado se existia obra tocada por duas empresas: *"sempre uma
empresa só"*. Com isso, a empresa do título é **dedução, não chute** — e o
histórico foi preenchido na própria migração, pela mesma regra que o código usa
daqui para a frente. Só recebeu empresa o título cujas obras de rateio apontam
todas para a mesma, e nenhuma sem empresa; os demais ficaram em branco de
propósito, porque "a primeira que apareceu" seria um número errado com cara de
certo.

**AVISA, NÃO BLOQUEIA — e a diferença é o coração do desenho.** Pagar por outra
empresa ACONTECE de propósito: é empréstimo entre elas, e precisa ficar
registrado como tal. Então, ao escolher a conta de outro CNPJ, a tela pergunta
uma vez, com os dois nomes na frente, e o pagamento entra **com a observação
escrita na trilha**. Travar de saída faria a pessoa pagar por fora do sistema, e
aí o ERP não saberia de nada.

**O que mais mudou:**

- **Conta nova exige a empresa.** As contas que já existiam ficaram sem dona de
  propósito — atribuir sozinho a empresa padrão seria adivinhar em cima de dado
  bancário. A tela diz quantas faltam e tem o botão *definir empresa* na linha.
- **Título rateado entre obras de EMPRESAS diferentes é recusado no
  lançamento**, com os dois nomes no recado. É o mesmo raciocínio da regra de
  09/09/2026 sobre contas diferentes: um título vira um pagamento só.
- **Na tela de pagar**, as contas ficam em três grupos: as da empresa do título,
  as de outra empresa ("vira acerto entre elas") e as sem empresa definida. Os
  dois últimos são coisas diferentes — uma é decisão, a outra é cadastro pela
  metade — e o texto diz isso.
- **Conciliação e importação de extrato** mostram a empresa junto do nome da
  conta. Importar o extrato na conta de outra empresa suja a conciliação
  inteira, e o erro só aparece depois, quando nada casa.

### 🐛 UM DEFEITO ACHADO NO CAMINHO — o bloco "copiar dados" da conta

Ao ligar a conta à empresa, apareceu um defeito que estava lá desde sempre: o
bloco pronto para colar (razão social, CNPJ, banco, agência, conta) trazia
**sempre a razão social e o CNPJ da empresa PADRÃO**, em cima da agência e conta
de qualquer uma das contas.

Mandar para um cliente o **CNPJ de uma empresa com a conta de outra** é
exatamente o erro que esse bloco existe para evitar — e ele não aparece na
conferência, porque os dois lados estão certos sozinhos. Agora o cabeçalho sai
da empresa DA CONTA, e conta sem dona não empresta o CNPJ de ninguém.

**Obrigado a este defeito por uma lição:** funcionalidade que junta dois
cadastros costuma revelar que um deles vinha do lugar errado.

### 📐 O MODAL DO NOVO PEDIDO NÃO CABIA — e a causa vale para toda tela

21/09/2026, o dono lançando um pedido por lista colada:

> *"Mesmo na tela grande, o modal que abre não cabe as informações do insumo,
> especificação, quantidade, unidade e obra. Visualmente fica ruim. Teria que
> dar uma apertada mais, principalmente no insumo, quebrar linha. Na parte da
> especificação também poder quebrar linha, que a especificação normalmente é
> o que demanda mais texto."*

**A CAUSA, e ela não era a largura do diálogo.** Os itens eram linhas de uma
tabela de sete colunas, e a coluna do insumo era um `<select>` com
`min-width:200px` e nenhum teto. Um `<select>` sem `max-width` cresce até caber
a MAIOR opção da lista inteira — com 3.279 insumos cadastrados, basta um
"VERGALHÃO CA-50 12,5MM X 12M NERVURADO ARCELORMITTAL" para a coluna passar de
600px e empurrar quantidade, unidade e obra para fora do diálogo.

**Isso vale em qualquer tela do ERP**, porque quem manda no tamanho não é o
espaço disponível: é o texto mais longo do cadastro. Tela com `select` dentro de
tabela precisa de `min-width:0` + `max-width:100%`, sempre.

**O que mudou:** cada item deixou de ser linha de tabela e virou um **bloco**.
O nome do insumo escolhido aparece **em texto no alto do bloco, quebrando
linha** — porque `<select>` nunca quebra, ele corta, e nome de insumo é
justamente onde a diferença está no fim ("… 12,5MM" contra "… 10MM"). A
especificação virou campo de **várias linhas que cresce** com o que se escreve.
Em tela estreita os campos empilham em vez de rolar para o lado — rolagem
horizontal dentro de diálogo é onde some o botão de salvar.

Três coisas que vieram de brinde e valem estar escritas:

- **A linha que a IA não reconheceu ficava invisível.** O texto original era
  posto na *dica* do campo de especificação — que some assim que a própria IA
  preenche a especificação. Agora é linha própria, em destaque: *"não reconheci:
  «…» — escolha o insumo"*.
- **As opções passaram a ser montadas UMA vez** por abertura do diálogo. Eram
  3.279 `<option>` por item: uma lista colada com 40 linhas gerava 130 mil
  elementos e a tela travava alguns segundos, justo quando a pessoa espera o
  resultado da leitura.
- **A unidade ganhou `data-sem-busca`.** O ERP põe sozinho uma caixa de filtro
  em lista com mais de 12 opções; são 16 unidades de uma a três letras (UN, M2,
  SC…), e a caixa não cabia numa coluna de 92px — aparecia cortada e custava uma
  linha de altura em cada item.

**Verificado no navegador**, a 1440px e a 760px: nada vaza, o nome comprido
aparece inteiro, o pedido grava com a especificação longa e a renumeração dos
itens continua certa ao tirar um do meio.

### ⚠️ MIGRAÇÃO 079 — apertar "Aplicar atualizações do banco"

Guarda **até onde cada fornecedor vende** (abrangência, UFs e municípios). Sem
ela, a tela de Fornecedores e o disparo automático abrem com erro.


### 🗺️ A REGIÃO VIROU FILTRO DO DISPARO — e passou a ser obrigatória no cadastro

21/09/2026, o dono olhando a tela de fornecedores:

> *"Na cotação automática, eu acho que você não se atentou a isso, da
> importância. Os fornecedores, a gente não pode colocar para disparar uma
> cotação com qualquer fornecedor, tem que ter uma lógica. O fornecedor ele tem
> a região que atende, e existe o local da obra. Porque se não é um fornecedor
> que atenda a nível nacional, eu tenho que buscar na região da obra. Então, da
> forma que está a gente simplesmente escreve de qualquer jeito, sem
> padronização. Como vamos cruzar obra × fornecedor? Então é um item obrigatório
> no cadastro, além do porte e dados para contato. E claro nome, CNPJ."*

**Ele achou um buraco de verdade, e ele estava no lugar mais caro.** Até aqui, a
região de atuação era texto livre — na planilha antiga havia *"CE"*, *"Ceará"*,
*"Nordeste"*, *"NE"*, *"Fortaleza e região metropolitana"*, *"todo o Brasil"*,
*"nacional"*, *"RMF"*, *"Tauá CE"*. Três pessoas escreveram a mesma coisa de
sete jeitos, e nenhum deles dava para comparar com o município da obra.

Pior: no planejamento do disparo, estar na mesma cidade da obra só **somava
pontos**. Um fornecedor de São Paulo entrava numa cotação de obra no Cariri —
atrás dos locais na lista, mas **dentro dela**. Pedir preço a quem não entrega
naquele lugar deixa uma coluna vazia no mapa, e o mapa passa a parecer que teve
menos concorrência do que teve.

**O que mudou, em três partes:**

**1. A região virou campo com forma.** Cada fornecedor passa a ter uma
**abrangência** — NACIONAL, ESTADUAL, REGIONAL ou LOCAL —, mais a lista de UFs
(para o estadual) ou de municípios (para o regional e o local). Não é mais
texto: é dado que o sistema consegue cruzar com o município e a UF da obra.

**2. O que já estava escrito foi traduzido, não jogado fora.** O botão
**"Padronizar as regiões"** lê o texto antigo de cada fornecedor e converte:
*"NE"*, *"Nordeste"* → as 9 UFs; *"RMF"*, *"Grande Fortaleza"* → os 19
municípios da região metropolitana; *"Cariri"* → os 9 do Cariri; *"Tauá CE"* →
município TAUÁ na UF CE; *"nacional"*, *"Brasil"*, *"todo o país"* → NACIONAL.
Quando o texto traz mais de uma coisa, **vence o maior alcance** — quem escreveu
"CE e Nordeste" atende o Nordeste.

Rodado contra a planilha real de 1.702 fornecedores: **100% traduzidos, nenhum
termo desconhecido**. Deu 40% ESTADUAL, 25% LOCAL, 22% NACIONAL, 11% REGIONAL.
O que não der para traduzir fica marcado **"sem região"** e aparece num
quadrinho clicável na tela — não some.

**3. Quem não atende o lugar da obra não é mais sugerido.** No disparo
automático, a região deixou de ser ponto e virou **porta**. E a tela diz o que
ficou de fora e por quê: *"N fornecedor(es) não atendem a região da obra"* e
*"N sem região cadastrada"*. Essa segunda linha é de propósito — enquanto o
fornecedor sem cadastro entrava "porque sim", ninguém tinha motivo para arrumar
o cadastro dele.

**A decisão que eu tomei sozinho e vale conferir:** fornecedor **sem região
cadastrada fica de fora** do disparo, não dentro. O contrário seria mais
confortável (ninguém deixa de ser cotado), mas manteria exatamente o problema
que ele apontou — o sistema continuaria disparando para qualquer um, só que
calado. Se preferir que o sem-região entre no fim da lista com aviso, eu troco.

**No cadastro, agora são obrigatórios:** nome, CNPJ/CPF, porte, até onde ele
vende, quem responde e pelo menos um e-mail ou telefone. Faltando qualquer um,
o cadastro não fecha e diz o que falta, numa frase só — *"falta o CNPJ, a razão
social, o porte, até onde ele vende, quem responde, e-mail ou telefone"* — em
vez de reclamar de um campo por vez.

**Na tela:** o quadrinho "Perto da fábrica" passou a se chamar **"Fábrica"** e a
coluna "Atende" virou **"Região"**, como ele pediu.


### 🚫 DESATIVAR FORNECEDOR — a pergunta dele, e por que não é "apagar"

> *"Outra coisa, como desativo/cancelo um fornecedor?"*

Dava para fazer, mas não dava para **achar**: a situação do fornecedor só mudava
editando o cadastro inteiro. Agora a ficha tem o botão direto — **Desativar** ou
**Reativar**, ao lado do apagar.

**A diferença entre os dois importa, e a tela explica:** *desativar* tira o
fornecedor das listas e do disparo automático e **mantém o histórico** — as
compras, as cotações e os preços que ele já fez continuam lá, e o preço de
referência continua contando com eles. *Apagar* só é oferecido quando o
fornecedor **nunca foi usado em lugar nenhum** (o sistema confere 10 tabelas
antes); se ele já foi usado, o botão explica onde e oferece desativar no lugar.

Cadastro errado recém-criado se apaga. Fornecedor com quem a BWS já comprou se
desativa — apagar levaria junto a memória de preço que é justamente o que o
sistema está começando a construir.

### ⚠️ MIGRAÇÃO 078 — apertar "Aplicar atualizações do banco"

Guarda o **nome oficial do fornecedor na Receita**, quando diferente do
cadastrado. Sem ela, a tela de Fornecedores abre com erro.


### 🔎 O CNPJ PREENCHE O CADASTRO, E O NOME OFICIAL NORMALIZA O QUE JÁ ESTÁ AQUI

21/09/2026:

> *"Preciso normalizar o nome do fornecedor através de consulta CNPJ, e ainda
> que após digitação do CNPJ sejam pesquisados os dados para serem
> pré-preenchidos."* E, esclarecendo: *"quando sigo após a digitação, falo no
> cadastro."*

São duas coisas, e as duas estavam pela metade.

**1. A CONSULTA DENTRO DO FORMULÁRIO.** O cadastro de fornecedor era um
formulário seco: digitava-se tudo à mão. Agora o CNPJ fica em cima e, **ao sair
do campo**, o sistema consulta e preenche razão social, nome fantasia, cidade e
UF. É a mesma regra do Cartão CNPJ da empresa e do contrato da obra — *uma porta
só, e o documento é atalho DENTRO dela*. Não existe "cadastrar pelo CNPJ" ao
lado de "cadastrar digitando".

Três decisões que valem estar escritas:

- **Só preenche o que está VAZIO.** Se a pessoa já digitou, o que ela escreveu
  vale mais que a consulta — ela pode estar corrigindo de propósito.
- **Não traz e-mail nem telefone.** O que está na Receita é o do contador, quase
  nunca o do vendedor, e um e-mail errado faz a cotação sair para o lugar errado.
- **Diz se o CNPJ JÁ está cadastrado**, antes de a pessoa digitar o resto — com
  um botão para abrir o cadastro existente. Sem isso, preenchia-se o formulário
  inteiro para o banco recusar no fim, que foi como nasceu boa parte dos 126
  documentos repetidos da planilha antiga.

E o que a Receita responde nunca trava o cadastro: serviço fora do ar, CNPJ não
encontrado, CPF (que não tem consulta pública) e CNPJ baixado, cada um vira uma
frase e a pessoa segue digitando.

**2. NORMALIZAR OS NOMES QUE JÁ ESTÃO NO SISTEMA.** A consulta em lote
("Acertar o cadastro pela Receita") já comparava o nome — mas o que ela
descobria **morria no relatório**: *"47 têm o nome diferente do da Receita"*, e
quando o aviso saía da tela ninguém sabia mais quais. Não havia onde clicar.

Agora o nome oficial **fica guardado no fornecedor** (migração 078). Isso muda a
divergência de "número num relatório que passou" para **estado do cadastro**:

- filtro e quadrinho **"Nome diferente da Receita"** na tela;
- na ficha, **os dois nomes lado a lado** e o botão *"Usar o nome da Receita"*.

**Por que não troco sozinho, sendo o da Receita o oficial:** "MADEIREIRA SÃO
JOSÉ" no ERP e "J. G. DA SILVA COMÉRCIO DE MADEIRAS EIRELI" na Receita são a
mesma empresa, e o comprador reconhece a primeira. Trocar calado encheria a
lista de cotação de nomes que ninguém liga a ninguém. Ao adotar o oficial, **o
nome antigo vira o nome fantasia** (se este estiver vazio) — ninguém perde a
referência.

**O que NÃO foi verificado:** a consulta de verdade não roda nesta sessão — a
saída para o serviço externo é recusada pelo proxy daqui. A tela foi exercitada
com a consulta dublada, com o formato exato da resposta real. O caminho de rede
é o mesmo que o "Acertar pela Receita" já usa em produção.


### 🔧 SEIS COISAS NA TELA DE INSUMOS E FORNECEDORES (20/09/2026)

O dono passou meia hora usando as telas e trouxe uma lista. Vale guardar o
diagnóstico de cada uma, porque quase todas eram a mesma doença: **a tela
fazia a coisa certa e contava errado**.

**1. O cadastro de insumo eram quatro diálogos em fila.**
> *"Não era melhor uma tela só que a gente já pudesse escrever o nome, colocar
> a categoria, unidades, tudo?"*

Era — e o desenho antigo tinha um efeito pior que a chateação, que é o item 2.
Agora é uma tela: nome, categoria, conta do plano, unidade e "locável", com o
que falta escrito ao lado do botão e o botão travado até estar completo.

**2. "Cadastrei e o insumo não aparece, e o contador não mudou."**
O cadastro estava sendo **RECUSADO** por falta da conta do plano — corretamente
—, mas o recado aparecia atrás do último diálogo e ninguém via. A leitura de
quem estava na frente da tela era "o sistema perdeu o cadastro". Resolvido pelo
item 1: nada vai ao servidor antes de estar completo.

Junto vieram duas coisas que faltavam: ao cadastrar, os **filtros são limpos**
(com "sem conta do plano" ligado, o insumo novo nasceria invisível) e a linha
nova **vai para o topo, destacada**.

**3. "Não pede o plano financeiro. Isso está vinculando automático?"**
Não vincula nada automático — pedia sim, no quarto diálogo. Hoje está à vista,
marcado como obrigatório e com o motivo escrito ("sem ela o pedido de compra
não vira previsão de pagamento apropriada").

**4. ⚠️ O CLIQUE ÚNICO NA CÉLULA TROCAVA A CONTA DO PLANO SEM NINGUÉM VER.**
Este é o grave, e aconteceu com ele enquanto falava:

> *"Alguém pode se enganar e dar dois cliques em cima da categoria, e quando
> você clica já abre a tela e você já consegue selecionar e sem querer pode
> alterar sem nem perceber. (…) Eu cliquei duas vezes na conta do plano,
> selecionei, não lembro qual é o insumo, e alterei a conta. A tela deu um
> refresh e ele sumiu daqui, porque ele não é mais 'sem conta'. **E eu não sei
> qual foi.**"*

Três consertos, porque o estrago tinha três partes:

- **editar agora pede o lápis** (✎ ao lado da célula) — um clique a mais por
  correção, e é o preço de não trocar a conta de um insumo por acidente;
- **toda correção diz o que mudou e oferece Desfazer** — antes o aviso era
  "Corrigido.", que não diz qual insumo, nem o que era antes, nem dá volta;
- **botão "O que mudou"** na barra: as últimas correções de insumo, com quem,
  quando, de → para, e desfazer em cada uma.

O terceiro item merece nota: **a trilha sempre guardou o antes e o depois** de
toda edição de insumo. Existia até uma API de auditoria — e **nenhuma tela a
usava**. O dado estava lá o tempo todo e era inalcançável para quem precisava
dele. Auditoria que só o banco enxerga não serve a quem está na tela.

**5. O KPI "Locáveis" não filtrava.** Os outros quatro eram botões ligados ao
filtro; esse tinha nascido `<div>`. Virou botão.

**6. "Como é que eu excluo? Não estou vendo o botão."**
A regra do sistema é *nada se apaga, desativa-se* — e ela continua valendo para
quem tem passado. Mas estava valendo demais: o cadastro criado por engano, que
nunca foi usado, não tem passado nenhum para preservar. Agora a ficha do
fornecedor **pergunta ao servidor** e mostra um dos dois: o botão **Apagar**
(com confirmação escrita), ou a frase dizendo **onde ele aparece** — *"já
aparece em 1 título, 4 pedidos de compra, 1 cotação, 11 preços no histórico"* —
e mandando desativar. Nunca um botão que recusa depois de clicado.

**Pergunta dele que vale a resposta escrita:** *"'preço conhecido' vai cruzar
com o banco de preços, não é?"* — sim. A coluna "Último preço" e o KPI "com
preço conhecido" saem de `precos_historico`, a mesma tabela que a importação da
planilha antiga alimenta e que a tela de Solicitações lê. Quando o histórico
antigo entrar, esse número sobe sozinho.

**Um defeito meu, achado no teste:** a lista "O que mudou" lia `evento.dados`, e
a coluna se chama `detalhe`. A tela mostrava erro em vez de lista, e eu só vi
porque exercitei no navegador — nenhum teste pegaria, porque o erro estava no
nome do campo que só o Postgres conhece.


### ⚠️ O AVISO DO CNPJ REPETIDO ESTAVA MANDANDO CONSERTAR O QUE ESTÁ CERTO

20/09/2026. O dono importou a planilha nova de fornecedores e recebeu:

> *"69 CNPJ/CPF aparece(m) mais de uma vez no arquivo. Só um cadastro sobra por
> documento — a última linha sobrescreve as anteriores. Conserte na planilha e
> rode de novo."*

**O comportamento estava certo; o aviso é que tinha ficado para trás.** Desde a
migração 075, a segunda linha do mesmo CNPJ **acrescenta um vendedor** e soma
região, canal e categoria; os campos da empresa só preenchem o que está vazio.
Ou seja: o texto mandava consertar exatamente o formato que passou a ser o
esperado — e, pior, num arquivo que eu mesmo gerei naquele formato.

**Lição para não repetir:** ao mudar o COMPORTAMENTO de um importador, procurar
o texto que a tela mostra sobre ele. Aviso velho não quebra teste nenhum e
sobrevive à mudança calado, dando instrução errada com a autoridade de quem
sabe. Foi só o dono usando a tela que pegou.

O que mudou junto: o relatório passou a dizer **quantos vendedores entraram** e
**quantos fornecedores ficaram com mais de um** — o número que a mudança de 075
trouxe e que a tela não mostrava. A lista de CNPJ repetido continua aparecendo,
mas como conferência de outra coisa: o mesmo número com nomes de empresa muito
diferentes é digitação errada, e aí são duas empresas virando uma.

**Segunda lição, esta sobre teste:** a primeira versão do teste desse
comportamento foi escrita no dublê e **passou por motivo errado**. O importador
acha o fornecedor da linha anterior com `WHERE cnpj_cpf = …`, e o dublê ignora
WHERE: ele criava dois fornecedores e o teste, que só contava contatos, dizia
que estava tudo certo. O teste de verdade vive em
`tests/test_fornecedor_contatos_banco.py`, com Postgres.


### 📄 A PLANILHA DO BANCO DE PREÇOS — falta o arquivo

O importador está pronto e testado, mas **o histórico antigo ainda não entrou**:
eu não consegui baixar a aba *Banco de Preços BD* daqui (a exportação desta
sessão traz só a primeira aba da pasta, que é a de pesquisa — veio filtrada por
"arame", 250 linhas).

**O que o dono faz:** Suprimentos › Cadastros › **Importar** › *Histórico de
preços*, e manda **a planilha inteira em Excel** — não precisa separar a aba, o
sistema acha a aba certa pelas colunas. Aperte **"Ver prévia"** primeiro: ela
diz quantos nomes de insumo não bateram com o cadastro, sem gravar nada.
Rodar duas vezes não duplica.


### ⚠️ MIGRAÇÕES 076 e 077 — apertar "Aplicar atualizações do banco"

**076** acrescenta, na coluna do fornecedor no mapa: quando foi **cobrado** e
quantas vezes, **por onde a resposta chegou** (a nuance do WhatsApp), a marca
de **"não vai cotar"**, e o **prazo de entrega** e a **validade** lidos da
proposta. Sem ela, a aba "O que cobrar" abre com erro.

**077** acrescenta ao banco de preços a **chave da linha da planilha** (é o que
impede que importar o mesmo arquivo duas vezes dobre o histórico), a **origem**
(nasceu aqui ou veio da planilha antiga) e **quem cotou**. Traz também dois
índices — sem eles, a tela de Solicitações fica lenta depois que o histórico
antigo entrar.


### ⚠️ MIGRAÇÃO 075 — apertar "Aplicar atualizações do banco"

Acrescenta a **observação do contato**, a marca **cotação automática** no
fornecedor e os **contatos escolhidos** na coluna da cotação. Sem ela, a tela de
fornecedores quebra ao salvar e o disparo não guarda para quem foi.


### FORNECEDORES: um CNPJ, vários vendedores — e o disparo automático (migração 075)

18/09/2026. O dono olhou os 126 CNPJs repetidos da planilha e explicou a
origem, que muda tudo:

> *"Um comprador cadastrou, aí depois um segundo comprador cadastrou de novo.
> Mas veja que tem contatos diferentes — tem fornecedores que têm mais de uma
> pessoa que atende. Um atende entregas num determinado estado, outro entrega
> outro."*

**Não era só sujeira: era um cadastro sem lugar para o segundo vendedor.** A
pessoa resolveu do único jeito que dava — criando a empresa de novo.

**O que mudou:**

1. **O contato ganhou OBSERVAÇÃO** ("do que ele trata"): é o campo que
   diferencia dois vendedores do mesmo fornecedor, e é por ele que se escolhe
   para quem mandar. Editável na ficha, com editar/remover por linha.
2. **O importador SOMA em vez de sobrescrever.** Duas linhas do mesmo CNPJ
   viram um fornecedor com dois contatos; categoria, região e canal são a
   UNIÃO das duas. A união é a direção segura para um filtro — categoria a
   menos significa fornecedor que nunca mais é cotado naquilo, e ninguém
   percebe.
3. **Quem cadastrou vira a observação inicial** do contato, pedido dele com
   todas as letras. Observação escrita por gente vence a automática; a
   automática nunca apaga a escrita.
4. **O disparo da cotação deixa escolher PARA QUEM**, dentro do fornecedor,
   quando há mais de um contato — e grava a escolha na coluna, para o histórico
   dizer para quem foi mesmo que a marca do cadastro mude depois.
5. **Marca "entra no disparo automático"** no fornecedor, para o de compra
   única ficar fora da sugestão sem sair do cadastro.
6. **Botão "Acertar o cadastro pela Receita"**: consulta o CNPJ na BrasilAPI,
   preenche o que está vazio e **RELATA o que discorda** — nunca troca razão
   social por conta própria. Roda na FILA, em lotes de 120, porque a consulta
   pública aceita 3 por minuto e são 1.700 fornecedores.

**DEFEITO GRAVE ACHADO E CORRIGIDO NO CAMINHO:** `core/cadastros/fornecedores`
definia uma classe `ErroValidacao` **própria, homônima** da do
`core/comum/auditoria`. O importador tem `except ErroValidacao` para recusar a
linha ruim e seguir — mas a classe que ele importa é a do `auditoria`, e a que
o cadastro levantava era outra. O `except` não pegava. Resultado: **uma célula
com CNPJ e CPF digitados juntos derrubou a carga inteira de 1.773 linhas**.
Duas classes homônimas é o tipo de coisa que passa por toda revisão — o código
lê igual nos dois lados. Há teste cobrando que uma linha ruim não derrube as
boas.


### O DISPARO AUTOMÁTICO DE COTAÇÃO — o sistema monta, a pessoa confere

18/09/2026, pedido do dono:

> *"A gente poderia receber uma demanda de suprimento e já disparar cotações
> (…) o sistema, através de categoria de fornecedor, já planeja um disparo (…)
> naquela tela eu estou visualizando o que vai ser disparado e para quem, e a
> partir dali eu posso editar (…) ele vai apenas validar aquela sugestão do
> sistema, editar uma ou outra coisa e disparar."*

**Onde está:** Suprimentos › **Planejar cotações**.

O sistema varre tudo que está esperando cotação, agrupa por **categoria de
insumo** e por **município da obra**, sugere **quem vende aquilo** e ordena por
urgência — atrasado primeiro, depois prioridade alta. Cada linha traz o
**porquê**: "a obra pediu para 13/09 e já passou 5 dias", "na mesma cidade da
obra", "fábrica", "⚠ sem e-mail".

**A LINHA QUE ESTA TELA NÃO CRUZA, e é a decisão central do módulo:** o sistema
faz o trabalho BRAÇAL e para. Montar as cotações é um clique; **mandar o
e-mail é outro, na tela de Cotações**. O custo de uma sugestão ruim é
desmarcar; o de um disparo errado é o fornecedor bom parar de responder.

**Por que agrupa assim:** cimento e luminária no mesmo pedido voltam pela
metade dos dois lados (o fornecedor responde o que é dele e ignora o resto); e
preço para duas pontas do estado não é um preço só, porque frete e prazo mudam
com a distância.

**Achado no primeiro teste da tela, e corrigido:** o plano sugeria itens que já
estavam numa cotação ABERTA — nove blocos sugeridos, nove recusados na hora de
montar. O status do item não denuncia isso (um item em SOLICITACAO pode ter
entrado numa cotação hoje de manhã). Agora eles ficam de fora, e o número deles
aparece num quadrinho, para a ausência ser explicada em vez de misteriosa.


### ⚠️ ~~MIGRAÇÕES 073 e 074~~ — publicadas em 18/09/2026

- **073** cria a tabela dos passos sugeridos. Sem ela, **abrir processo falha**.
- **074** cria a tabela dos ofícios **e o tipo de documento OFÍCIO**. Sem ela,
  gerar ofício falha; sem o tipo, o ofício sairia com número e não seria
  arquivado.

O tipo é criado **pela migração**, e não só pelo catálogo em código, de
propósito: o catálogo tem botão próprio em Configurações, e depender dele faria
o primeiro ofício depois da publicação sair sem arquivamento. Hoje o botão que
o dono já aperta basta.


### ~~MIGRAÇÕES 071 e 072~~ — PUBLICADAS em 18/09/2026

Duas, e as duas precisam ser aplicadas **no mesmo momento da publicação**:

- **071** acrescenta `BOLETIM` às origens aceitas na tabela de índices. Sem ela,
  colar o boletim falha (o banco recusa a origem nova); o resto do ERP segue.
- **072** cria as tabelas do **Acompanhamento** e — a parte que se esquece —
  **libera a seção nova nos perfis que já tratam agenda**. Sem ela, a aba
  Acompanhamento não abre para ninguém, nem para o administrador.


### COLAR O BOLETIM DO ÍNDICE, em vez de digitar mês a mês (migração 071)

18/09/2026, o dono mandou o formato em que os índices chegam para ele:

```
Mês/Ano         Índice     Variação No mês  Variação No ano  Variação 12 meses
julho/2025      1210,471   0,91             4,39             7,41
agosto/2025     1216,706   0,52             4,93             7,22
```

Até então alimentar a tabela com esse papel eram **dois trabalhos separados**:
digitar a variação mês a mês, e depois informar o número de UM mês noutro campo
para a régua bater. Ele já tem a tabela inteira copiada da fonte.

Agora, em Configurações › Índices, há uma caixa **"Colar a tabela do boletim"**:
cola, aperta "Conferir antes" (mostra o que entendeu, o que muda e o valor
antigo de cada mês), e grava. A variação entra, o número-índice alinha a régua
pelo **mês mais recente** da colagem, e a origem fica registrada como `BOLETIM`
— distinta de `BCB-SGS` e de `MANUAL`, porque quando um número for contestado a
primeira pergunta é de onde ele veio.

**Duas travas, e as duas já pegaram coisa de verdade:**

1. **O boletim tem de bater consigo mesmo.** Se número ÷ número anterior
   discorda da variação declarada, é aviso na cara. Pegou no primeiro texto que
   o dono mandou: dezembro/2025 dizia 0,27%, mas de 1.225,633 para 1.228,161 a
   variação é 0,21% — a linha de dezembro estava com as três variações iguais
   às de novembro, sinal de cópia errada.
2. **A diferença contra o papel é dita na tela.** Ancorando pelo mês mais
   recente, os meses anteriores saem uns centésimos do impresso, porque o
   boletim publica a variação com duas casas e a volta acumula arredondamento.
   No boletim dele isso dá 0,013% em julho — abaixo da folga, então nem aparece.
   Acima de 0,02% aparece, com os dois números lado a lado.

**Decisão minha, que ele pode querer diferente:** a régua é alinhada pelo mês
MAIS RECENTE da colagem, porque é o que ele acabou de conferir e o que entra
nos reajustes de agora. O custo é a diferença de centésimos nos meses antigos.
A alternativa seria o reajuste passar a usar os números publicados em vez de
acumular as variações — é mais fiel ao papel, mexe no cálculo de dinheiro, e
por isso não fiz por conta própria.


### ACOMPANHAMENTO — PEDAÇO 3: o ofício, o deferimento e a demora (migração 074)

18/09/2026, fechando o módulo. Três entregas.

**1. O OFÍCIO GERADO.** Na ficha do processo, "✉ Gerar ofício": o sistema monta
a epígrafe com o que já sabe (contrato, obra, objeto, local, número do processo)
e o miolo pelo tipo — aditivo de prazo, aditivo de valor, apostilamento,
licença, certidão, protocolo de medição. Sai PDF sóbrio, numerado
`OF 001/2026`, arquivado no Arquivo da obra e lançado como andamento.

Quatro decisões, todas com o mesmo espírito:

- **O texto é SEMPRE editável antes de gerar.** Órgão tem mania, obra tem
  particularidade, e modelo que não se ajusta faz a pessoa voltar para o Word —
  que é pior do que não ter modelo nenhum.
- **O corpo fica guardado COMO FOI ENVIADO.** Regerar a partir do modelo meses
  depois daria outro texto, e aí o papel que está no órgão e o que está no
  sistema divergiriam sem ninguém perceber.
- **A numeração é por empresa e por ano, com restrição única no banco.** Duas
  pessoas gerando ao mesmo tempo sem essa trava produzem dois "OF 012/2026" — e
  número repetido só aparece quando o órgão reclama. O **rascunho não numera**:
  numerar o que vai ser descartado deixaria buraco na sequência, e buraco em
  sequência de ofício é pergunta que o órgão faz.
- **O que o ERP não sabe fica `____________`.** Espaço em branco é pedido de
  atenção; valor inventado passa despercebido.

Se o arquivamento falhar, **o ofício vale assim mesmo** (perder o número por
causa do arquivo seria o rabo abanando o cachorro) — mas a falha vai escrita no
andamento, porque ofício que existe e não está no Arquivo é o que ninguém acha
no dia em que o órgão pergunta.

**2. O DEFERIMENTO QUE FECHA O CICLO.** Em processo de aditivo aparece
"✔ Foi deferido — registrar na obra". O sistema **propõe** (diz o que muda e
qual é a vigência de hoje) e a **pessoa confirma**, digitando o número do termo
assinado. Aí o aditivo é registrado na obra pela MESMA `criar_aditivo` do
Arquivo — e a vigência estende, o que faz o alerta "Vigência vencida" sumir
sozinho do painel de obras.

  **Nunca automático e calado.** Mexer sozinho no prazo ou no valor de um
  contrato é mexer em dinheiro, e um erro silencioso aqui só apareceria numa
  medição recusada meses depois. O número não é adivinhado: ele está no papel,
  e inventar "nº 3" porque existem dois cria divergência com o contrato do
  órgão.

**3. QUANTO CADA ÓRGÃO DEMORA.** Botão "⏱" na barra da lista: média, mais
rápido, mais lento e quantos estão em andamento, por órgão e por tipo.

  Só entra processo **encerrado com data de protocolo** — o que está aberto não
  demorou, está demorando, e misturar os dois puxaria a média para baixo
  justamente por causa dos que travaram. A coluna **confiança** diz em português
  quando é "um caso só — não é média": ler "média 4 dias" de um único caso como
  se fosse regra é o erro que essa coluna existe para evitar.

**Verificado:** suíte completa verde, 24 testes novos com banco de verdade, e a
tela exercitada no navegador de ponta a ponta — ofício gerado, numerado e
arquivado (PDF conferido), deferimento estendendo a vigência da obra de
15/01/2027 para 31/03/2027, e o quadro de demora.


### ACOMPANHAMENTO — PEDAÇO 2: os passos e o aviso que chega sozinho (migração 073)

18/09/2026, logo depois do pedaço 1. Duas entregas:

**1. Cada tipo traz a lista do que costuma ter que ser feito.** O aditivo de
prazo nasce com oito passos (justificativa, cronograma, ofício, protocolo,
parecer, assinatura, publicação, atualizar a vigência no ERP); a licença com
sete; e assim por diante. Quem nunca tocou um aditivo não sabe essa lista, e
quem já tocou esquece um item.

  **É SUGESTÃO, e a prova é uma AUSÊNCIA:** a tabela `processo_passos` não tem
  `obrigatorio`, nem `depende_de`, nem `bloqueia`. Há um **teste estrutural**
  cobrando que essas colunas nunca apareçam — porque o dia em que aparecerem, o
  módulo terá virado o SEI, que foi o contraexemplo que o dono deu. Marcar fora
  de ordem é permitido, e o processo fecha com passo em branco sem reclamar.

  Os passos são LINHAS, e não um JSON fechado no tipo, de propósito: assim cabe
  o passo que só aquela prefeitura pede, e ele não some ao trocar o tipo.

**2. O processo travado entra na AGENDA.** Gerador novo (`geradores.processos`),
com origem `PROCESSO` — "Processo travado" na tela. Gera para três casos, e
apenas esses: exigência a responder, previsão estourada e parado. Encerrado e
em dia não geram nada.

  **Por que na agenda e não numa notificação própria:** a tela do Acompanhamento
  é a de quem JÁ lembrou do assunto; a agenda é a que se abre de manhã. Ela já
  tem escopo por obra, "resolver", "dispensar" e é para onde o dono olha. Um
  segundo canal de avisos seria construir de novo o que existe e dividir a
  atenção dele em dois lugares.

  A chave do evento é `PROCESSO:<id>:<urgência>` — estável, porque a
  sincronização roda todo dia e chave instável empilharia avisos iguais.

**Verificado:** suíte completa verde, 13 testes novos (5 no dublê, 8 com banco),
e a tela exercitada no navegador — processo novo nasce com a lista, marcar fora
de ordem funciona, passo próprio acrescentado, e a barra de progresso aparece na
lista.


### ACOMPANHAMENTO — PEDAÇO 1 CONSTRUÍDO (migração 072)

18/09/2026. O dono aprovou o desenho e mandou seguir: *"publique o que já pode
ser publicado e siga com o pedaço 1"*. O desenho inteiro continua em
`ACOMPANHAMENTO.md`; aqui fica o que existe agora e o que morde.

**Onde está:** Obras › **Acompanhamento**.

**O que já funciona:**

- **Abrir processo** com assunto, tipo e uma obra (ou a empresa). Nada mais é
  obrigatório — exigir órgão e prazo na abertura faria a pessoa deixar para
  depois, e depois é nunca. Numeração `AC-000001`.
- **Lançar andamento numa frase**, com enter. Data e autor entram sozinhos. A
  mesma frase pode mudar, de uma vez, onde o papel está, para quando prometeram
  e a situação — porque quem ligou para o órgão descobre as três coisas juntas.
- **A situação "parado" é CALCULADA**, e o teto é por tipo: aditivo de prazo
  vira parado em 10 dias, licença ambiental em 30. Um teto único acenderia a luz
  nos dois lugares errados.
- **A tela ordena por quem está mais perto de virar problema** — exigência,
  depois o que passou da previsão, depois o parado — e escreve o MOTIVO na
  própria linha. Os cinco quadrinhos do topo são filtro, não enfeite.
- **Botão "Assumir os marcados"**: o caso das férias, resolvido em um clique em
  vez de abrir um por um. A troca fica registrada em cada processo.

**Decisões que valem conhecer antes de mexer:**

- **Nada trava nada.** Não existe transição proibida entre situações (há teste
  percorrendo os casos absurdos: deferido que volta, arquivado que reabre).
  O órgão não segue ordem, e obrigar ordem faria a pessoa mentir para o sistema.
- **O escopo usa `obras_de_registro_sem_autor`, e NÃO `obras_do_usuario`.** A
  segunda devolve None (= "sem filtro de obra") para quem enxerga por autoria, e
  aí o administrativo de obra veria os processos da empresa inteira. É a mesma
  armadilha achada nas Locações em 11/09/2026.
- **Abrir tem o mesmo recorte de listar** (`exigir_obra_no_escopo_sem_autoria`),
  senão a pessoa criaria processo numa obra que depois não consegue abrir.
- **Processo da EMPRESA não aparece para quem é preso a obra.** Certidão da sede
  não é de obra nenhuma — padrão NEGAR, não esquecimento.
- **`tocar_processo` entrou em `ACOES_NA_TELA`.** Sem isso o template recebe a
  permissão indefinida, que é falso, e a tela abriria só de leitura para todo
  mundo — sem erro nenhum para denunciar.

**O que ficou de fora (pedaços 2 e 3):** modelos por tipo com passos sugeridos,
aviso automático por WhatsApp de parado e previsão estourada, ofício gerado e
numerado, deferimento que propõe atualizar a vigência da obra, e indicadores de
demora por órgão.

**Verificado:** suíte completa verde, 26 testes de regra no dublê, 17 de escopo
com banco de verdade (incluindo os 404 pelas rotas), homologação por perfil
verde, e a tela exercitada no navegador de ponta a ponta — abrir, lançar
andamento, histórico, lista e celular.


### O PEDIDO E AS DECISÕES do módulo de ACOMPANHAMENTO

17/09/2026, o dono pediu a gestão burocrática da obra — aditivo de prazo,
apostilamento, licença vencendo, protocolo —, que hoje ele faz no Pipefy
("protocolo e medições"). **O desenho inteiro está em `ACOMPANHAMENTO.md`** e
está registrado na fila do `ROTEIRO.md`. **Ele aprovou em 18/09/2026** e o
pedaço 1 está construído (seção acima).

As três exigências dele mandam no desenho, e quem pegar isto não pode perder de
vista: **rápido de alimentar** (andamento é uma frase e enter, ou ninguém
lança), **não travado** (ele citou o SEI como contraexemplo) e **responder "o
que está pendente"** para quem assume o assunto de alguém de férias.

**A decisão que mais pesava, ele tomou**, e ela vale para o repositório inteiro
(registrada também em `CONTEXTO.md` › Histórico de decisões): *"não vamos usar
nenhum outro recurso (…) 100% toda a movimentação da empresa no ERP (…) não
vamos utilizar Pipe, nem trazer dados antigos de lá — só as coisas novas
mesmo"*. Ou seja: nada de convivência com ferramenta de fora, e o módulo nasce
vazio. **Falta só a data de desligar o quadro do Pipefy.**

**Por que havia obra sem empresa** — ele explicou, e não era defeito de dado:
*"isso é porque foi criado primeiro a obra e depois a empresa"*. O conserto já
existe (campo Empresa na aba Cadastro da ficha); falta ele passar nas obras
antigas.


### TRÊS ACERTOS DE USO, 17/09/2026 (sem migração)

Os três saíram do dono usando o sistema, não de backlog.

**1. Trocar o arquivo errado sem perder o registro.** *"Anexei uma ART e depois
percebi que aquele documento foi o documento errado."* Na tela do Arquivo, o
botão **"Trocar arquivo"** substitui o PDF mantendo o mesmo registro — tipo,
datas, nome padronizado, obra e histórico ficam de pé. O texto é lido de novo
(a busca por conteúdo passa a achar o papel certo), **o anexo antigo é apagado
de propósito** — ele não deveria estar ali — e a troca fica registrada com quem
trocou, o arquivo que saiu, o que entrou e o motivo escrito.

  ⚠️ **Trocar ≠ atualizar.** Trocar é para papel errado. Licença renovada é
  documento NOVO: o antigo tem de continuar existindo, porque prova o que valia
  naquele período. Não use "Trocar arquivo" para renovação.

**2. Empresa da obra editável depois de criada.** *"Depois de criada a obra, tem
como selecionar a empresa fácil?"* Não tinha: o campo só existia na criação, e
as obras que nasceram soltas (antes de ele virar obrigatório) não tinham
conserto pela tela. Agora está na **aba Cadastro** da ficha, com o mesmo "+ Nova"
do resto. A mudança entra no histórico da obra como `EMPRESA_DEFINIDA`.

**3. O selo de alerta virou atalho.** *"Quando a gente está naquelas tags de
alerta do painel de obras (…) seria legal que a partir dali eu já conseguisse
clicar e ser direcionado para a área de anexar o documento (…) rápido e fácil
para a tela apropriada."* Cada selo do painel agora é clicável e abre a ficha
**já na aba que resolve aquilo, com o cursor no campo**:

  | Selo | Abre em | Onde o cursor cai |
  |---|---|---|
  | Sem responsável | Cadastro | a lista de quem responde |
  | Sem empresa | Cadastro | o campo Empresa |
  | Vigência vencida / a vencer | Contrato | fim da vigência |
  | Reajuste vencido / a vencer | Contrato | data-base do orçamento |
  | Sem ISS | Tributação | alíquota de ISS |
  | Sem CNO | Documentos | "jogue o documento aqui" |
  | Gasto > recebido | Movimento | — |

  Sem CNO leva aos **Documentos**, e não ao campo: a matrícula CNO chega como
  papel, e jogar o papel preenche o número sozinho. A mesma linha "Atenção" do
  Resumo da ficha leva aos mesmos lugares.

  Detalhe que morde se alguém mexer: o clique no selo faz `stopPropagation`,
  senão dispararia junto o clique da linha, que abre no Resumo e anularia o
  atalho.


### A EMPRESA NASCE DO CARTÃO CNPJ (sem migração)

**Onde fica, depois de duas correções:** o caminho nasceu só dentro da nova
obra, e o dono foi procurar no lugar óbvio — *"estou na tela da nova empresa mas
não tem como adicionar o cartão CNPJ"*. Botei um segundo botão em Configurações
→ Empresas, e aí ele reprovou os dois botões lado a lado (a regra "uma porta",
acima). **Estado final:** um botão só, "+ Nova empresa", nos dois lugares
(Empresas e criação de obra), abrindo o mesmo formulário — com o bloco de leitura
do Cartão CNPJ dentro dele.

17/09/2026, completando o pedido anterior: *"e eu conseguiria cadastrá-la a
partir do Cartão CNPJ?"*.

Consegue. No campo de empresa da nova obra há **"Ler o Cartão CNPJ"**: joga o
PDF, o sistema lê razão social, nome fantasia, CNPJ e endereço, **mostra para
conferir**, cria a empresa, **arquiva o cartão dentro dela** e já a escolhe para
a obra — tudo numa transação só. Digitar continua valendo, no "+ Digitar", para
quem não tem o arquivo à mão.

Três cuidados que valem a pena conhecer:

- **CNPJ já cadastrado é avisado ANTES**, não na hora de gravar: descobrir
  depois de conferir tudo faz perder o trabalho.
- **Situação cadastral diferente de ATIVA vira aviso** — empresa baixada não
  emite nota, e é melhor saber antes de montar obra em cima dela.
- **Inscrição estadual e municipal não são pedidas à IA**: elas não estão no
  Cartão CNPJ (são de outros órgãos), e inventar inscrição é pior que deixar em
  branco. Continuam sendo preenchidas à mão em Configurações → Empresas.

### INCIDENTE: um teste do Análise de SPs quebrava sozinho e travava publicação

`test_o_arquivo_guardado_NAO_e_legivel` comparava `b"BWS" not in <cifrado>`. O
cifrado é base64 com nonce novo a cada chamada — três letras aparecem por acaso
mais cedo ou mais tarde, e aconteceu no meio de uma publicação do ERP. Passou a
conferir trechos do PRÓPRIO certificado (24 bytes do começo, do meio e do fim),
que é o que realmente se quer provar. **Teste que falha sem defeito nenhum é
pior que teste nenhum**: ensina a equipe a rodar de novo até passar.


### A EMPRESA VEM ANTES DA OBRA — e o campo simplesmente não era lido (sem migração)

17/09/2026: *"eu cadastrei obra, mas não vinculei à empresa. Então eu acho que é
prioritário esse cadastro, anterior inclusive à obra, porque eu tenho que
associar."*

**O defeito era meu, e era feio:** `obras.criar()` nunca leu `empresa_id`. A
coluna existia no banco, a ficha da obra mostrava o campo, mas **toda obra
nascia solta** — por qualquer porta, digitando ou pelo contrato. Só aparecia
depois, quando a nota não saía, a cotação não sabia de qual e-mail sair ou a
tributação não existia.

O que mudou:

- **Empresa é campo obrigatório na criação**, nos dois modos (digitando e pelo
  documento), com um botão **"+ Nova"** que cadastra a empresa na hora (razão
  social, CNPJ, nome curto) e já a escolhe — sem sair da tela e recomeçar.
- **Casa sem empresa nenhuma não trava a primeira obra**: exigir o que não
  existe seria um beco sem saída. Aí vale o aviso.
- **A lista de obras marca "Sem empresa"** em vermelho, à frente de tudo — as
  obras que já nasceram soltas aparecem ali para serem consertadas pela ficha.

⚠️ **As obras já criadas continuam sem empresa até alguém ligar.** Elas estão
listadas em Configurações → Empresas ("obras sem empresa") e marcadas no painel.


### O DRIVE FOI LIGADO EM PRODUÇÃO, E AGORA TEM ÁRVORE DE PASTAS (migração 070)

17/09/2026, o dono: *"quanto ao Drive, eu marquei aqui guardar os documentos
novos no Drive. Eu já cliquei aqui, mover os antigos para o Drive. Aí você
reorganiza, faz um jeito de organizar dentro dessa estrutura. É importante,
senão fica bagunçado. E a gente não ocupa espaço na base de dados, que é o mais
importante. (…) Só tem que ter cuidado para não excluir."*

**Ele ligou o Drive antes de a árvore existir** — então há arquivos que subiram
direto para a pasta raiz configurada. O botão **"Organizar nas pastas"**, em
Configurações → Documentos, arruma isso aos poucos (50 por vez; rode de novo
para continuar).

A estrutura:

    <pasta configurada>
      ├── Obras
      │     └── ESCPE18 - Escola Planalto      (uma por obra, código e nome)
      └── Arquivo
            └── Empresas · Pessoas · Fornecedores · Financeiro · Diversos

Três decisões que ficam de pé:

- **Pasta com o nome certo que já exista é REUSADA.** Se ele criar "Obras" à
  mão, o sistema entra nela. Duas pastas com o mesmo nome é o começo de
  documento sumido.
- **Nada é apagado, nunca.** Reorganizar MOVE — no Drive, mover é trocar o pai
  do arquivo: mesmo id, mesmo histórico, link não quebra. Foi o cuidado que ele
  pediu com todas as letras.
- **Falha do Drive não impede guardar.** Se a árvore não puder ser montada, o
  arquivo vai para a pasta raiz; se o Drive estiver fora, vai para o banco e o
  botão de mover leva depois.

⚠️ **A tabela `drive_pastas` é um caderninho, não a verdade.** Apagar uma linha
dela não apaga nada no Drive — só faz o sistema procurar (ou criar) de novo.

### E O DOCUMENTO COM DATA ERRADA AGORA SE CORRIGE NA TELA DO ARQUIVO

*"Eu vi um contrato que está dando que está vencido, mas na verdade está vencido
porque eu escrevi a validade errado. Eu queria daqui ir para o cadastro e editar
isso direto, como se fosse um pulo."*

Duas coisas na linha do documento, para quem pode arquivar: **Datas**, que abre
emissão, validade, competência e referência (com as travas: tipo que vence não
fica sem validade, e validade não cai antes da emissão), e **Ver a obra**, que
pula direto para a ficha. A correção fica na trilha com o antes e o depois.


### NOVE ACERTOS DE USO, PEDIDOS OLHANDO A TELA (17/09/2026, sem migração)

Tudo do mesmo dia, com o dono usando o sistema e apontando o que incomodava:

1. **A vigência em dias não calculava sozinha.** *"Foi detectada a vigência,
   mas o sistema não calculou. Como ele já sabe a quantidade de dias, dá para
   calcular a partir do início."* A conta só rodava se alguém digitasse no
   campo de dias; agora roda ao abrir a leitura e sempre que a data de partida
   muda.
2. **Destaque invertido no documento.** *"Está dando muito destaque ao nome do
   arquivo e não ao tipo de documento."* Na aba Documentos da obra e na tela do
   Arquivo, o TIPO vem primeiro, em negrito; o nome do arquivo é o detalhe.
3. **O "Outro" que ele via não era o tipo**, era a `categoria_anexo` — campo
   antigo do anexo (nota/boleto/comprovante/outro), que vale OUTRO para todo
   documento arquivado pelo catálogo. Ela saiu da coluna que dizia "Tipo".
4. **Histórico em JSON cru.** A trilha guarda objeto (e deve guardar); a TELA é
   que despejava `{"arquivo":"…","categoria":"OUTRO","co…` cortado no meio.
   Agora vira frase em português (`detalheEmPortugues`, no `erp_base.html`).
5. **Valor do contrato sem formato.** Aparecia "1500000.00" na ficha da obra;
   agora aparece 1.500.000,00 e volta a número na gravação.
6. **Nome da obra repetido na lista.** Obra criada pelo contrato nasce com o
   objeto como nome — e a linha mostrava a mesma frase duas vezes. Agora só
   aparece o que o objeto diz ALÉM do nome.
7. **KPI estourando a caixinha.** *"Os centavos estão passando da tela."* A
   fonte do valor encolhe conforme o tamanho do número.
8. **Topo apertado.** A marca "ERP BWS · Financeiro" batia no botão do módulo;
   abaixo de 1100px sobra só o brasão. E as abas que não cabem agora têm o
   botão **Telas ▾**, que abre todas numa lista — *"quando a tela fica menor,
   os submenus ficam escondidos"*.
9. **Não havia como trocar a própria senha.** *"Eu não encontrei."* Não
   existia mesmo: só ADMIN trocava, pelo cadastro de operadores. Agora há
   **Minha conta** no topo, com troca de senha exigindo a senha atual — sem
   isso, computador destravado vira conta tomada. Sete testes com banco.

Também novo: a lista de obras marca **"Sem responsável"** em vermelho, à frente
dos outros avisos — pedido dele: *"enquanto não tem, ninguém pode fazer nada"*.


### AS DATAS DO DOCUMENTO: UM LUGAR SÓ, COM O NOME DO NEGÓCIO (sem migração)

Segunda rodada, no mesmo dia, depois que ele viu a primeira versão:

> *"Aí tem início da vigência, fim da vigência. Tá invertido, tá ano-traço-mês-
> traço-dia. Tem que ser no formato Brasil, né? Outra coisa: lá em cima tem
> datas do documento, emissão e vale até. Aí tá conflitante com a informação lá
> de baixo, que é vigência. Tá meio esquisito. Você tá me cobrando data do
> documento em cima e a informação da vigência embaixo. E tem nomenclaturas
> diferentes. Não está direito não aqui."*

> *"A vigência, muitas vezes, é colocada em dias (…) deveria poder colocar a
> data exata, que tem contrato que tem a data exata, ou então a quantidade de
> dias. E essas informações existiam no documento que eu li, não sei por que
> não foi identificado: tem a data de assinatura do contrato, no final, e a
> quantidade de dias de vigência, que no caso é 365."*

Três defeitos, os três reais:

1. **Data pedida em formato de banco.** Os campos abertos eram caixa de texto
   com "AAAA-MM-DD". Viraram **campo de data** de verdade — o navegador mostra
   no formato do país (dd/mm/aaaa no computador dele).
2. **A mesma data perguntada duas vezes, com nomes diferentes.** Num contrato,
   "até quando o documento vale" e "fim da vigência" **são a mesma data**. Agora
   a validade do documento **sobe** para o bloco de datas com o nome do negócio
   (Assinatura · Início da vigência · Fim da vigência) e some da lista de baixo.
   O de-para está em `VALIDADE_E_O_CAMPO`, no `preenchimento.py`: contrato →
   `vigencia_fim`, seguro → `seguro_vigencia_fim`. Tipo sem campo equivalente
   (certidão, licença) continua dizendo "Vale até" — inventar nome seria pior.
3. **A leitura não achava o que estava no documento, e havia motivo.** Duas
   causas, não azar:
   - **não existia campo para vigência em DIAS.** Os campos eram
     `vigencia_inicio`, `vigencia_fim` e `prazo_execucao_dias` — e prazo de
     execução é outro número. Contrato que diz "vigência de 365 dias" não tinha
     onde ser guardado, e a instrução manda deixar vazio em vez de inventar
     (comportamento certo, campo faltando). Agora existe `vigencia_dias`;
   - **"emissão" não é palavra de contrato.** A data existe no FECHO, por
     extenso ("Recife, 12 de fevereiro de 2026"), sem rótulo. A instrução agora
     diz isso com todas as letras, e pede `data_assinatura`.

**O prazo em dias é meio de ENTRADA, não dado novo:** dias + data de partida dão
a data final, e é a data final que fica guardada e vira aviso. A tela mostra a
conta ("365 dias a partir de 12/02/2026 dão 12/02/2027") para alguém conferir —
número que vira data sem conferência é erro esperando acontecer. Guardar também
o número 365 exigiria coluna nova; o que foi digitado fica na trilha de
auditoria do preenchimento. ⚠️ **A contagem do dia inicial varia por contrato**,
e a tela avisa: há contrato que conta o próprio dia da assinatura.

### O DOCUMENTO LIDO AGORA ABRE OS CAMPOS QUE A IA NÃO ACHOU (sem migração)

14/09/2026, o dono importando um contrato para criar obra: *"ele fez a leitura,
ok, só que aí não aparece o campo de vigência. E quando eu boto criar obra e
arquivar, aparece 'contrato da obra vence, informe até quando vale' (…) não tem
opção, não aparece o campo, ele leu o contrato, talvez não leu essa informação,
e não permite avançar porque ela é obrigatória. Aí era para abrir os campos,
né?"*

**Era exatamente isso, e o fluxo ficava trancado.** A tela mandava para o
servidor só o que a leitura tinha achado. Contrato que não escreve a vigência
dentro do texto — e há muitos — batia na recusa do arquivamento (a regra é
antiga e está certa: tipo que vence exige até quando vale, senão a agenda não
avisa) **sem ter onde digitar a data cobrada**. Não havia saída pela tela.

O que mudou, nas três telas que leem documento (ficha da obra, obra nova pelo
documento, documento do colaborador):

- **"Datas do documento" aparece sempre** — emissão, "vale até" e competência —,
  preenchida com o que a leitura achou e **editável**. O que o tipo exige vem
  marcado com `*`, e falta de data obrigatória é avisada ALI, antes de mandar,
  em vez de virar recusa no fim.
- **Os campos de cadastro que vieram vazios abrem numa gaveta** ("Preencher o
  que o documento não disse"). Antes, campo sem resposta simplesmente não
  existia na tela. Nada ali entra marcado: o que não for digitado continua
  vazio.
- **"Vale até" espelha no "Fim da vigência"** do cadastro da obra, porque num
  contrato são a mesma data. Digitar duas vezes é convite a digitar diferente,
  e aí a agenda e a ficha da obra passariam a discordar.

⚠️ **No colaborador foram só as datas**, não a gaveta de campos: ali o
preenchimento tem a trava do CPF (documento de pessoa errada preenchendo
cadastro vai parar em holerite) e campos que se resolvem por nome, como a
função. Abrir a gaveta ali pede cuidado próprio — ficou de fora, de propósito.


### A 069 ALINHA O ÍNDICE COM O BOLETIM DO DONO — e ele precisa informar UM número

Publicada a 068, o dono olhou a tela e disse: *"apareceram os índices, mas os
números estão diferentes do que eu costumo ver. Veja o de 08/2026:
305,943822."*

**Ele estava certo, e o número não estava errado — estava noutra régua.** O
Banco Central republica só a VARIAÇÃO mensal do INCC-DI (série 192); a série do
número-índice da FGV é licenciada. Então o sistema acumula o índice sozinho, e
acumular obriga a escolher onde a contagem começa: começava em **100 no mês
mais antigo guardado (01/2010)**. Com essa régua, 08/2026 dá 305,943822 — o
custo da construção multiplicado por 3,059 desde janeiro de 2010. O boletim
dele usa outra base e mostra outro número para o mesmo mês.

A 069 resolve **sem inventar número**: na tela de índices ele digita o índice de
**um** mês, como o boletim dele mostra, e a série inteira se desloca para bater
— para a frente multiplicando pelas variações, para trás dividindo.

- **Nenhum reajuste muda de valor.** O fator é índice final ÷ índice inicial, e
  essa divisão dá o mesmo resultado em qualquer régua. Há teste com banco de
  verdade cobrando exatamente isso (`tests/test_indice_ancora_banco.py`).
- **Uma âncora por índice**, de propósito: duas que não fechem entre si
  partiriam a série em dois trechos incompatíveis, e o fator entre meses de
  lados diferentes sairia errado com cara de certo.
- **O que o sistema não consegue conferir:** se alguém digitar o número de um
  INCC diferente (o -M em vez do -DI), a tela fica plausível e errada. O
  reajuste continua certo — ele não usa o número absoluto —, mas a conferência
  visual passa a mentir.

**Pendente do lado dele:** informar esse número. Enquanto não informar, a tela
diz com todas as letras que a régua é a do sistema e não a do boletim.


### TRAZ AS MIGRAÇÕES 061 A 069 — o botão tem de ser apertado junto com a publicação

**Publicado na `main` em 14/09/2026** (commit `726a985`, autorizado pelo dono:
*"eu falei ajusta e já publica"*). O Render já subiu o código; o botão
**"Aplicar atualizações do banco"**, em Configurações do ERP, precisa ser
apertado por um ADMIN. Enquanto não for, a coluna de índice não aparece e as
telas de perfis/projetos não funcionam.

A **068** acrescenta o **número-índice** à tabela de índices, ao lado da
variação, e já preenche o que está guardado. Não tira nada: a coluna de
percentual continua.


A **067** deixa uma empresa **usar a conta de e-mail de outra**: uma coluna
nova em `empresas`, sem mexer em dado nenhum. Quem já tem conta própria
continua exatamente como está.


A **066** cria o **PROJETO** (um conjunto de obras que se olha somado) e o
**alcance do operador por empresa e por projeto**, além da obra. Acrescenta a
tabela `projetos`, a coluna `obras.projeto_id` e duas tabelas de ligação. Não
tira acesso de ninguém: sem projeto marcado, tudo segue como está.


A **065** é a maior delas: o **perfil de acesso vira cadastro**. Cria as
tabelas `perfis` e `perfil_secoes`, acrescenta duas colunas em `usuarios`
(o perfil apontado e a marca "enxerga todas as obras") e deixa **onze perfis
prontos**, um por cargo de hoje, com exatamente as mesmas permissões — ninguém
ganha nem perde acesso no dia da virada, e há teste com banco de verdade
cobrando isso ação por ação. ⚠️ **São colunas novas em `usuarios`**: entre
publicar e apertar o botão, a tela de operadores falha. Apertar no mesmo
momento fecha o buraco.

A **064** acrescenta o limite de IA ao cadastro do operador e já deixa todo
mundo com US$ 5,00. ⚠️ **É coluna nova em `usuarios`** — a armadilha conhecida
do ERP: entre publicar e apertar o botão, telas que carregam o operador falham.
A leitura do limite no caminho quente é por SQL direto justamente para o ERP
continuar de pé nessa janela, mas **apertar o botão no mesmo momento fecha o
buraco**.

A **063** só acrescenta o perfil PARCEIRO à lista de cargos. Não mexe em dado
nenhum e não pode falhar; enquanto ninguém for cadastrado com ele, é um nome a
mais na caixinha do cadastro de operador.

A varredura adversarial do núcleo financeiro (11/09/2026) achou **nove falhas
reais**, oito delas reproduzidas com teste antes de corrigidas. Três delas são travas no
próprio banco, e vêm nas migrações **061** e **062**. Enquanto não forem
aplicadas, o código novo já está no ar mas a rede de proteção do banco não.

**A 062 é a única que pode falhar por causa do dado que já existe.** Se
falhar, a mensagem diz quantas parcelas têm mais de um pagamento registrado —
isso não é defeito da migração, é dinheiro pago em dobro que já está no banco
e precisa ser conferido no financeiro. Ela está separada da 061 justamente
para que um problema assim não impeça a correção da conciliação de entrar.

---

**Fechamento do dia 11/09/2026.** O dono disse, com estas palavras: *"Por aqui
nós estamos atualizados de implementações. Tudo que foi solicitado foi feito."*
Tudo do ERP está publicado na `main` (último merge do ERP: `e5892ee`), e as
migrações **058, 059 e 060 já foram aplicadas por ele em produção**.

**Nada está pendente do lado do código.** O que segue aberto é de dois tipos:

### 1. Decisões que só o dono pode tomar

| O que falta decidir | Por que trava |
|---|---|
| **"custo da obra"** — competência ou caixa? entra o que está em análise? entra rateio de administração? | Trava o grupo de Obras inteiro nas perguntas. Há teste recusando a pergunta enquanto a palavra não tiver definição. |
| **"obra em andamento"**, **"este mês"**, **"gastei com fulano"**, **"resultado da obra"** | Mesma coisa: cada leitura dá um número diferente, todos com cara de certo. Ver `PERGUNTAS.md` §1. |
| **Por qual empresa sai o e-mail** dos relatórios automáticos | Hoje só vai por Telegram. As credenciais de envio são por CNPJ, e a BWS tem mais de uma. |
| **Vale a pena o índice por significado** nos documentos? | A busca de hoje acha por palavra ("reajuste" acha "reajustar"), não por sentido ("correção monetária"). O caro só se compra quando a lista de perguntas sem resposta mostrar que faz falta. |

### 2. Coisas de operação, que dependem de alguém usar

- **Arquivar os contratos de verdade no Arquivo.** A busca nos documentos está
  pronta e o acervo de produção está vazio de contrato. Sem documento
  arquivado, não há o que procurar.
- **Telefone no cadastro de quem recebe relatório automático.** Sem telefone,
  não há por onde mandar — o sistema registra isso, não some calado.
- **Testar a pergunta por voz no iPhone.** Foi corrigida (era o formato do
  arquivo), mas quem tem iPhone é o dono.
- **Suprimentos continua construído e nunca operado.**

### 3. O que EU deixei anotado para olhar

- ✔ **Recado técnico cru chegando à tela — RESOLVIDO** em 11/09/2026, nas
  148 rotas de uma vez, com varredura na suíte impedindo a volta.
- **Telas que listam obra com valor.** A brecha "quem pode escolher o registro
  ≠ quem pode ver os números dele" foi fechada no painel de Obras, nas
  Locações e nos Relatórios. A varredura mecânica das rotas com número não
  achou outra — mas ela só pega rota com número no endereço, não tela que
  soma sozinha. Continua aberto.
- ✔ **A agenda foi recortada por obra** em 12/09/2026, por decisão sua.
- ✔ **As notas fiscais recebidas foram resolvidas** em 12/09/2026, por decisão
  sua: quem CRUZA vê tudo (inclusive a nota solta), os demais veem só as já
  associadas — e, se presos a obra, só as das obras deles.
- **Cadastrar o primeiro parceiro e conferir na tela.** O perfil está pronto e
  testado, mas nunca foi usado por gente de verdade: vale abrir o ERP com um
  parceiro de teste e olhar tela por tela antes de dar a senha a alguém de
  fora.
- **Desfazer conciliação sozinha não tem botão.** A função existe e agora
  funciona (a migração 061 destravou), mas nenhuma tela chama: só dá para
  desfazer a conciliação junto com a baixa, pelo "Desfazer baixa" do título.
  Se o dono quiser separar as duas coisas, é uma tela a mais, não uma
  reescrita.
- **O extrato importado antes de 11/09/2026 pode ter linha faltando.** A
  correção da identidade da linha vale para importação NOVA; o que já entrou
  ficou como estava. Se o saldo do extrato dentro do ERP divergir do banco em
  algum mês antigo, é quase certo que seja isto: dois pagamentos iguais no
  mesmo dia viraram um. Reimportar o OFX daquele período resolve, porque a
  linha que falta passa a ter identidade própria.

---

**Estado em 14/09/2026 (vigésima quarta entrega):** **o NÚMERO-ÍNDICE do INCC,
ao lado da variação.** **TRAZ A MIGRAÇÃO 068.**

### O pedido

*"Você puxou e colocou a variação de um mês pro outro, mas a gente precisa do
índice mesmo. Não só variação, porque normalmente a gente calcula através do
índice (…) caso a gente queira saber qual índice inicial, qual índice final, a
gente precisa visualizar eles dessa forma. (…) Pode manter a coluna de
percentual, contanto que tenha também a de índice."*

### Como ficou

A tabela em **Configurações › Índices (INCC)** passou a ter a coluna
**Índice**, com seis casas decimais, ao lado da variação — que ficou, como ele
pediu. A previsão de reajuste também passou a mostrar a conta pelos índices:
*"105,403139 ÷ 100,000000 = 1,054031"*, ao lado da conta por percentual.

**De onde vem o número, e a ressalva que precisa estar escrita:** o Banco
Central republica o INCC-DI como VARIAÇÃO mensal (série 192) — o número-índice
da FGV é série licenciada, e não há como puxá-lo de graça. Então o índice é
**acumulado pelo próprio sistema** a partir das variações, com **base 100 no
mês mais antigo guardado**:

> O número absoluto **não é igual ao do boletim da FGV**, porque a base é
> outra. **A razão entre dois meses é idêntica** — e é ela que vira o fator de
> reajuste (índice final ÷ índice inicial). A tela diz isso com todas as
> letras, junto da base.

### Duas decisões de engenharia que valem o registro

1. **A série inteira é refeita a cada coleta ou lançamento**, e não só o mês
   novo. O Banco Central revisa variação passada, e um mês revisado desloca
   todos os seguintes: meia série atualizada daria, entre dois meses de lados
   diferentes do remendo, um fator errado com cara de certo.
2. **O acumulado é feito em precisão cheia e só o valor guardado é
   arredondado.** Arredondar a cada passo empurraria o erro para a frente, mês
   após mês.

A migração já preenche o que está guardado, com a mesma conta escrita em SQL —
conferida contra o cálculo do sistema, dígito por dígito.

### Conferência

- Suíte sem banco: passa.
- `tests/test_numero_indice_banco.py`: 8 casos com Postgres de verdade, e o
  que mais importa é o que prova que **índice final ÷ índice inicial dá
  exatamente o mesmo fator** do acumulado por percentual.
- Tela exercitada no navegador, com uma série de 12 meses.

---

**Estado em 14/09/2026 (vigésima terceira entrega):** **uma conta de e-mail
pode servir várias empresas.** **TRAZ A MIGRAÇÃO 067.**

### A pergunta do dono, e a resposta

*"O ideal seria que a gente continuasse utilizando um e-mail principal para
encaminhar de outras empresas, e de repente usar um alias — mas eu acho que
não dá, né? (…) é e-mail da Locaweb."*

**Dá, e metade disso é fora do ERP** — é a parte que precisa estar escrita,
porque é onde a coisa falha em silêncio:

- **o que o ERP faz:** a empresa deixa de ter conta própria e passa a usar a
  de outra. O e-mail SAI pela conta principal (mesmo servidor, usuário e
  senha) e APARECE com o remetente dela — "Como aparece" e "Responder para"
  continuam sendo da empresa que está mandando;
- **o que o ERP não faz:** o provedor aceitar um remetente de outro domínio.
  Endereço do MESMO domínio (um alias) costuma passar direto; de domínio
  diferente é recusado, ou chega marcado como spam, a menos que aquele
  domínio autorize o servidor no DNS (SPF e DKIM). Isso se acerta na Locaweb.

A tela diz isso com todas as letras no momento em que ele escolhe emprestar, e
a recusa do servidor virou um recado que explica a causa em vez de despejar o
erro do protocolo.

### Como ficou

Em **Configurações › Empresas › (empresa) › Conta de e-mail** há agora a
escolha **"De onde sai o e-mail desta empresa"**: *conta própria* ou *usar a
conta de <empresa>*. Emprestando, os campos de servidor, usuário e senha somem
— não há o que preencher —, e a lista de empresas passa a mostrar "sai pela
conta de X" em vez do usuário.

**Três recusas no cadastro, cada uma por um motivo que morde:** apontar para si
mesma (é conta própria escrita errado), apontar para quem também empresta
(corrente com um elo mexido em outro dia é o "parou de mandar e ninguém sabe
por quê") e apontar para conta incompleta (o erro só apareceria na hora de
disparar a cotação).

### Uma coisa que ele perguntou e ficou anotada

**A logo da empresa é guardada e não é usada em lugar nenhum** além da própria
tela de Empresas — nem no PDF dos relatórios, nem no e-mail da cotação. Ficou
pronta a metade de guardar e faltou a de usar. Está na fila, esperando ele
dizer onde quer.

### Conferência

- Suíte sem banco: passa.
- `tests/test_conta_email_emprestada_banco.py`: 8 casos com Postgres de
  verdade, inclusive o que confere que o cabeçalho da mensagem sai com o
  remetente de quem manda, e não com o da conta que entrou no servidor.
- Tela exercitada no navegador: escolher a conta emprestada, os campos
  sumindo, o aviso aparecendo, salvar, e a lista mostrando "sai pela conta de".

---

**Estado em 13/09/2026 (vigésima segunda entrega):** **projeto agrupa obras, o
alcance do operador ganha três alturas, e o perfil passa a ESCONDER a área que
não libera.** **TRAZ A MIGRAÇÃO 066.**

### O que o dono fechou, nas palavras dele

*"Nós temos o perfil de acesso. O perfil vai dizer quais áreas do sistema
aquela pessoa vai poder acessar, e se ela tem poderes apenas de visualização ou
de edição. Aí nós teremos os usuários: eu associo ele a obras ou não — a uma
obra, ou mais obras, ou a todas."*

E acrescentou o que faltava:

*"No cadastro das obras eu precisaria criar PROJETOS, porque com projetos eu
faço uma associação de algumas obras e coloco todas dentro do projeto (…) tudo
que eu for visualizar em relação a elas — relatórios, resultados, custos — eu
poder visualizar o projeto, ou seja, o somatório daquelas obras. (…) E a gente
poder adicionar ao usuário a obra, ou um projeto, ou todas as obras, ou uma
empresa ou outra empresa."*

E respondeu, de uma vez, a pergunta que voltava:

*"Se a pessoa está liberada apenas pra visualizar lançamento financeiro, ela
não tem que ver nada do suprimento. Não vai ver cadastro de suprimento, de
insumo, pedidos de compra — não vai ver nada disso se eu não disponibilizar pra
aquele perfil."*

### Como ficou

**1. Projeto.** Cadastro em **Obras › ▦ Projetos**: código, nome e quais obras
entram. Obra pertence a **um** projeto só — em dois, o somatório contaria a
mesma obra duas vezes. A obra também escolhe o projeto pela ficha dela. Nos
relatórios entrou **agrupar por projeto** e **filtrar por projeto**; obra fora
de projeto aparece numa linha chamada **"Sem projeto"**, em vez de sumir. O
assistente responde *"quanto custou o projeto X"* somado, nas mesmas duas
visões (comprometido e executado).

**2. O alcance do operador tem três alturas, e elas se somam:** empresa,
projeto e obra. **A obra continua sendo a unidade do recorte** — empresa e
projeto são jeitos de NOMEAR um conjunto de obras, resolvido na hora da
consulta. Duas consequências que valem o registro:

- **obra nova dentro de um projeto já marcado entra sozinha** no alcance de
  quem tem o projeto: ninguém precisa voltar no cadastro de cada pessoa;
- **todo o recorte que já existia** (títulos, notas, agenda, colaboradores,
  suprimentos) passou a obedecer empresa e projeto **sem uma linha a mais em
  cada lugar**, porque tudo passa pela mesma função.

**3. O perfil esconde a área.** O módulo, as abas e o cartão da tela de início
somem para quem o perfil não libera. Para isso, cinco telas que só pediam
"estar no ERP" ganharam **ação própria** (Solicitações, Fundo fixo, Empreitas,
Painel de obras e Locações) — todas nascendo liberadas para os onze perfis
prontos, ou seja, **ninguém perde nada**; o que muda é que agora dá para tirar,
perfil a perfil, na tela. Esconder **não é a trava**: a trava continua sendo a
recusa da rota, e a suíte prova as duas coisas.

### Quatro coisas que apareceram no caminho

1. **A tela de início contava a agenda para quem não tem agenda.** "2
   obrigações vencidas" aparecia para um perfil que não abre a tela — e sem
   poder fazer nada a respeito. Sumiu junto com o módulo.
2. **O botão do módulo apontava para a primeira aba da lista**, que pode ser
   justamente a que a pessoa não abre. Agora aponta para a primeira que ela
   abre.
3. **A lista de projetos não pode entregar o nome das obras.** Ela é aberta a
   quem entra no ERP (o projeto é filtro de tela); quem é preso a uma obra não
   tem por que saber o nome das outras. O detalhe, esse exige `configurar`.
4. **Desmarcar "entrar no ERP" tinha deixado de fechar o ERP** — e isso foi a
   suíte completa com banco que pegou, depois do commit. Enquanto quase toda
   tela pedia `ver_erp`, tirar a porta de entrada fechava o sistema na prática;
   com cada tela tendo ação própria, a caixinha passaria a fechar só as poucas
   que ainda pedem `ver_erp`. Marcação que promete uma coisa e faz outra é pior
   do que não existir: agora desmarcar a porta **desliga a pessoa**, e o ADMIN
   continua alcançando as telas que consertam o sistema — trancar quem
   destranca não é decisão, é acidente.

### Conferência

- Suíte sem banco: passa (inclusive duas travas estruturais novas — toda aba do
  menu tem de ter ação própria, e o botão do módulo tem de levar a uma tela que
  a pessoa abre).
- `tests/test_projetos_e_alcance_banco.py`: 15 casos com Postgres de verdade,
  entre eles o que prova que **obra nova no projeto entra sozinha** no alcance.
- `tests/test_perfis_cadastro_banco.py`: 27 casos, dois deles novos —
  perfil só de financeiro recebe 403 em Suprimentos, Obras e Configurações, e
  não vê esses módulos no menu.
- Telas exercitadas no navegador: criar projeto com obras, filtrar obras por
  projeto, relatório somado por projeto, cadastro do operador com empresa e
  projeto, e a comparação do menu entre o administrador e um perfil só de
  financeiro.

### O que fica pendente do lado do dono

1. **Apertar "Aplicar atualizações do banco" no mesmo momento da publicação**
   (migrações 061 a 066).
2. **Criar os projetos** em Obras › ▦ Projetos e pendurar as obras.
3. **Montar os perfis que ele descreveu** — administrador financeiro,
   comprador, diretoria, diretoria de obras — e apontar cada operador para o
   seu, marcando empresa, projeto ou obras.

---

**Estado em 13/09/2026 (vigésima primeira entrega):** **o perfil de acesso
virou CADASTRO.** **TRAZ A MIGRAÇÃO 065.**

### O que o dono pediu, e a reclamação junto

*"Essa discussão sobre o que se pode visualizar, ela já foi discutida
repetidamente (…) o operador, mais, ele não vai ter acesso a nada. Aí eu vou
agregando ao cadastro dele possibilidades: somente leitura de alguma área,
leitura e edição das áreas. Isso pra uma obra, pra várias obras, pra todas as
obras. (…) Por exemplo, o Banco Bradesco: a gente tanto cadastra o usuário
como cadastra perfil de uso. E dentro daquele perfil, eu incluo pessoas. (…)
Só que tem uma diferença do Bradesco, porque tem a questão da obra, né? Quais
obras a pessoa tem acesso? Então, não era pra gente estar discutindo tanto
isso repetidamente."*

Ele estava certo, e a causa da repetição era estrutural: **quem podia o quê
estava colado ao NOME DO CARGO, escrito em código**. Toda vez que ele dizia
"fulano tem de ver só a obra dele", a resposta era mexer no código e discutir
cargo por cargo. Por isso a mudança não foi mais um remendo — foi trocar o
modelo.

### Como ficou

- **Perfil é cadastro**, em Configurações › **Perfis de acesso**. Para cada
  uma das 23 seções do sistema, o perfil escolhe **Não acessa**, **Só olhar**
  ou **Olhar e mexer**. Perfil novo nasce sem abrir nada.
- **As obras são do OPERADOR**, não do perfil — a diferença que ele apontou.
  No cadastro da pessoa: *todas as obras da empresa* ou *só as marcadas*.
  Duas pessoas do mesmo perfil alcançam obras diferentes.
- **O cargo antigo continua na tabela e no modelo**, e decide para quem ainda
  não tem perfil apontado. Ele sai numa migração futura, quando nada mais o
  ler. Tirá-lo agora derrubaria o ERP na janela entre publicar e apertar o
  botão — a armadilha conhecida desta casa.
- As **marcações por pessoa** (migração 032) continuam valendo POR CIMA do
  perfil: é o "fulano autoriza enquanto o diretor está de férias".

### A guarda não foi reescrita, e isso é escolha

As ações (`lancar`, `pagar`, `ver_arquivo`…) e a guarda de cada rota ficaram
exatamente como estavam. O que mudou é de ONDE sai o conjunto de ações de uma
pessoa: antes de uma tabela em código indexada pelo cargo, agora das seções do
perfil dela. Reescrever a guarda seria trocar a peça mais perigosa do sistema
com toda a suíte apoiada nela. Assim, se a camada nova tiver defeito, ela
concede **de menos** (padrão NADA), nunca de mais.

### O erro que a conferência pegou — e que teria ido para produção

A primeira versão da migração tinha as seções de cada perfil **escritas à
mão**. A conferência contra a tabela antiga, ação por ação, mostrou que ela
teria:

- dado **aprovação de pagamento ao supervisor de obras**, que hoje só
  confirma (as duas coisas estavam na mesma seção — agora são duas);
- dado **configuração do sistema e cadastro de operadores ao diretor
  financeiro**, que hoje não tem;
- **tirado** a agenda de obrigações de quase todo mundo, e as notas emitidas
  do financeiro.

O bloco do `.sql` passou a ser **gerado a partir da própria tabela de cargos**,
e há teste com banco de verdade (`tests/test_perfis_cadastro_banco.py`)
cobrando, para os 11 cargos e todas as ações, que o perfil pronto responda
exatamente o mesmo que o cargo respondia. **Nenhum acesso muda no dia da
virada.**

### Duas armadilhas que apareceram no caminho

1. **`ve_todas_as_obras` como NOT NULL quebrou o cadastro de operador novo.**
   O ORM manda a coluna no INSERT mesmo sem valor, e batia na restrição. A
   coluna passou a aceitar nulo — nulo quer dizer "ninguém disse", e aí vale o
   cargo —, e a migração escreve a decisão de todo mundo, sem deixar nulo
   nenhum. Só o teste com banco de verdade pega isso.
2. **Uma seção do catálogo não concedia ação nenhuma** ("Painel de obras"):
   apareceria na tela como se desse acesso, e não daria. Foi retirada — o
   painel de obras hoje abre para quem entra no ERP, e o que ele edita está
   sob "Configurações".

### Conferência

- Suíte completa sem banco: passa.
- Testes com banco de verdade: os de escopo tiveram a especificação ajustada
  ao modelo novo (o alcance agora vem do cadastro, não do cargo) e passam.
- `tests/test_perfis_cadastro_banco.py`: 15 casos novos, inclusive os três que
  provam que o cadastro **fecha** o que o cargo abria.

### O que fica pendente do lado do dono

1. **Apertar "Aplicar atualizações do banco" no mesmo momento da publicação.**
   A 065 cria tabela e duas colunas em `usuarios`.
2. **Decidir quando apertar o cinto das obras.** Hoje a migração mantém todo
   mundo como está. A conta que ele pediu em 12/09 — *"com exceção dos perfis
   de diretoria e financeiro, o natural é visualizar somente as obras
   associadas"* — já está no cadastro de cada pessoa, mas **quem não tiver
   obra marcada deixa de ver lançamento nenhum**. O caminho seguro é: marcar
   as obras de cada operador em Configurações › Operadores e só depois
   desmarcar "todas as obras" de quem não deve ter.

---

**Estado em 12/09/2026 (décima segunda entrega):** **teto de IA por pessoa**.
**TRAZ A MIGRAÇÃO 064.**

### O que o dono decidiu

*"Pra gente não ter surpresa, vamos limitar aí. Deve ficar no cadastro da
pessoa, com o valor estimado já de cinco dólares. E se eu quiser colocar
diferente pra outras pessoas (…) que seja editável. Se eu quiser colocar
alguém sem limite, eu coloco, ou botar dez dólares."*

E o raciocínio, que explica o valor baixo: *"isso é mais é gestão que vai usar,
pessoal de obra eu não acredito que vai usar muito"*.

### Como ficou

- **US$ 5,00 por mês** é o padrão de quem entra novo. Está escrito em
  `core/auth/service.py`, no lugar que CRIA o operador.
- **Editável um a um**, no cadastro do operador, com um bloco próprio
  ("Inteligência artificial") que mostra o limite e **quanto a pessoa já usou
  no mês**.
- **Campo vazio = sem limite**, e a tela diz isso com todas as letras.
- **Vira o mês, zera.**

### A diferença que importa: este BARRA, o global só avisa

O teto global que já existia manda recado aos administradores e deixa passar —
é termômetro. Este aqui **recusa a chamada**. Teto que só avisa vira aviso que
chega depois da fatura, e o pedido foi "não ter surpresa".

O recado para quem é barrado diz três coisas, porque quem lê não é
programador: **o que acabou** (o limite do mês), **o que continua funcionando**
(telas, relatórios e as perguntas calculadas pelo sistema — nada disso consome
IA) e **a quem pedir** (o administrador, no cadastro dela).

**O que nunca é barrado:** conta do sistema — robô, relatório agendado, agente.
Não é curiosidade de ninguém, e travar rotina sem ninguém entender por quê é
pior que o custo.

### Duas armadilhas que apareceram no caminho

**1. O padrão do modelo desfazia a escolha de "sem limite", em silêncio.** Com
`default=5.00` no modelo, o SQLAlchemy OMITE a coluna do INSERT quando ela está
nula — então apagar o campo para dizer "sem limite" gravava 5,00 do mesmo
jeito. **Quem pegou foi um teste.** O padrão saiu do modelo e foi para o lugar
que cria o operador, onde está escrito e se lê.

**2. A trava não pode ficar dentro do `try`.** São oito rotas que gastam IA, e
todas têm um `except Exception` no fim; ali dentro, a recusa por teto viraria
"falha do sistema" com código de erro, em vez de "seu limite acabou". Ela fica
FORA, e há varredura estrutural na suíte cobrando as duas coisas: que toda rota
que gasta IA confira o teto, e que a conferência esteja fora do `try`. **São
oito hoje; a nona é a que alguém esqueceria.**

### Onde a IA é gasta, para você saber o que o limite alcança

Só duas coisas que a pessoa faz de propósito: **ler documento anexado**
(no lançamento, no Arquivo, na obra, no colaborador, no contrato de locação e
na pergunta com anexo) e **transcrever áudio**. Tudo o mais do ERP — telas,
listas, relatórios, e as perguntas do assistente que o sistema calcula sobre o
banco — **não consome nada**.

---

**Estado em 12/09/2026 (vigésima entrega):** **gestor, aprovador e consulta
passam a enxergar só as obras deles.** Sem migração. ⚠️ **Exige ajuste de
cadastro ANTES de publicar — ver abaixo.**

### A decisão

Palavras do dono: *"com exceção dos perfis de diretoria e financeiro, o natural
é visualizar somente as obras associadas no cadastro do operador"*.

Veio logo depois de eu apontar que o GESTOR_OBRA estava em `VE_TUDO` — coisa
que apareceu por acaso, num teste meu que partiu do contrário e falhou.

### O que mudou

`VE_TUDO` encolheu de seis perfis para **três**: ADMIN, DIRETOR_FINANCEIRO e
FINANCEIRO. Saíram GESTOR_OBRA, APROVADOR e CONSULTA, que entraram para a lista
dos presos às obras designadas, junto com supervisor e parceiro.

O ADMIN fica porque é quem configura o sistema e destrava os outros.

### ⚠️ A CONSEQUÊNCIA OPERACIONAL, e ela morde

**Gestor, aprovador ou consulta SEM obra marcada no cadastro passa a não ver
quase nada** — sobra só o que a própria pessoa lançou, e quem nunca lançou vê
uma tela vazia. Não é defeito: é o padrão NEGAR do ERP, dito em voz alta.

**Antes de publicar, cada operador desses três perfis precisa ter as obras dele
marcadas em Configurações › Operadores.** Foi avisado ao dono, com as duas
opções (publicar e ajustar depois, ou ajustar antes e publicar sem ninguém
sentir).

Isso está testado: a tabela de escopo em `tests/test_escopo_banco.py` — que é a
ESPECIFICAÇÃO do recorte, e não só um teste — ganhou o caso do
`gestor_sem_obra` justamente para a consequência ficar visível a quem ler.

---

**Estado em 12/09/2026 (décima nona entrega):** **"custo da obra" foi
decidido — e o grupo de Obras do assistente destravou.** Sem migração.

### A definição, nas palavras do dono

*"O custo normalmente está associado só às despesas de DRE, nada de fluxo. E é
o custo executado e o custo comprometido — são essas duas visões que a gente
tem em relação ao custo de obra."*

Isso fecha a palavra que estava em aberto desde 11/09 e que travava o grupo
inteiro. Faltava o REGIME, e a resposta dele deu mais do que isso: deu os dois
nomes que a empresa já usa.

| Visão | O que é |
|---|---|
| **Comprometido** | a obrigação já existe, tendo o dinheiro saído ou não |
| **Executado** | o dinheiro já saiu do caixa |

E três regras junto:

1. **Só conta de DRE** (natureza RESULTADO). Transferência entre contas e
   aporte não são custo — é dinheiro mudando de lugar, e somá-los inflaria o
   custo sem nada ter sido consumido.
2. **Rascunho, cancelado, estornado e devolvido não comprometem nada.**
3. Continua valendo a decisão de 11/09: custo é a despesa **direta** da obra;
   rateio da administração não vira custo de obra.

**As duas visões aparecem sempre juntas**, com a diferença numa terceira
coluna ("falta executar"). Mostrar uma só seria escolher pelo dono em
silêncio — e a diferença entre elas é justamente o que ele ainda tem a pagar.

### Como foi feito, e por que assim

A resposta **reusa `core/relatorios.py` inteiro**: mesmo recorte por obra,
mesma conta de rateio, mesma correção da conta redutora, mesmo filtro de
espécie. Uma consulta própria divergiria da tela de Relatórios no dia em que
alguém corrigisse uma das duas — e aí o assistente e o relatório dariam
números diferentes sobre a mesma obra.

### O que apareceu no caminho, e é decisão do dono

⚠️ **O perfil GESTOR_OBRA está em `VE_TUDO`** — ele enxerga TODAS as obras da
empresa, não só as designadas a ele. Descobri porque um teste meu partiu do
contrário e falhou. Quem é preso às obras designadas é o SUPERVISOR_OBRA
(sempre) e o administrativo/lançador (quando marcado assim no cadastro).

Isso pode estar certo — gestor é cargo de gerência — mas **contradiz o
princípio que o dono deu em 12/09/2026**: *"o ideal é sempre limitar as
informações a quem está associado a cada obra"*. Não mudei: quem vê o quê é
decisão de negócio, não ajuste técnico. **Está aqui para ele decidir.**

### Conferência

9 testes novos com banco de verdade; conferi tirando a regra de "só DRE" e
**quatro quebram**. A pergunta foi exercitada no navegador, pelo painel do
assistente: ela aparece na lista, responde as três obras com as duas colunas,
e oferece Excel e PDF.

---

**Estado em 12/09/2026 (décima oitava entrega):** **caixas de diálogo
aparecendo soltas dentro da página, em janela estreita.** Sem migração.

O dono viu logo depois da publicação: *"onde eu estou na tela fica aparecendo
aqui nova chave Pix e encaminhar, mesmo em Configurações"*.

### A causa, e ela é a MESMA armadilha de horas antes

Uma regra de estilo para telefone dizia `dialog { display: flex }`, para a
caixa ocupar a tela e rolar por dentro. Só que **`display:flex` vence o
`display:none` que o navegador dá a toda caixa FECHADA** — e aí TODAS elas
apareciam empilhadas dentro da página, em qualquer janela abaixo de 720px.

Corrigido com `dialog[open]`: a regra passa a valer só para a caixa aberta.

**Por que só apareceu agora:** o defeito estava no estilo desde que a versão
para telefone foi feita, mas cada tela tinha uma ou duas caixas próprias, e o
dono trabalha em janela larga. Ao pôr o diálogo de "Encaminhar" no ESQUELETO
(para servir a mais de uma tela), ele passou a existir em TODAS — e o defeito
saiu do canto para o meio da tela.

⚠️ **É a terceira vez hoje que a mesma armadilha aparece** (a tarja de
gravação, e agora esta). **Regra que fica: toda regra de `display` precisa
dizer a qual ESTADO se aplica** — `[open]`, `:not([hidden])`, o que for.
Layout que esquece o estado fechado do elemento é defeito invisível para a
suíte: 4.710 testes passaram com este no ar. **Estilo só se confere abrindo a
tela — e em janela estreita também.**

---

**Estado em 12/09/2026 (décima sétima entrega):** **os relatórios** — e um
defeito de verdade que apareceu ao olhá-los. Sem migração.

### O DEFEITO: o relatório somava receita com custo

Títulos A RECEBER (medição de obra) moram na MESMA tabela dos títulos a pagar,
com rateio por obra igual. Foi decisão de projeto, e é boa. O que faltou foi o
filtro: **os relatórios nunca olharam a espécie**.

"Totais por obra" devolvia custo + receita num número positivo só. Uma obra que
gastou R$ 10.000 e vai receber R$ 50.000 aparecia com **R$ 60.000**, e quem
lesse não teria como desconfiar.

O DRE sempre esteve certo — ele classifica pela conta do plano (grupo 1 é
receita), não pela espécie. O erro estava no resumo por dimensão e no
analítico. Agora a **espécie é escolha explícita na tela**, com padrão
"a pagar", porque este é um relatório de custo; ela também virou dimensão, para
quem pedir os dois vê-los em linhas separadas.

### O que a tela ganhou, tudo aprovado pelo dono

- **Fluxo de caixa projetado**, semana a semana ou mês a mês: o que entra, o
  que sai, o resultado e o acumulado. **O vencido aparece à parte**, não
  diluído — senão a previsão pareceria melhor do que é. O acumulado parte de
  um saldo que a PESSOA informa: o sistema não sabe o saldo do banco, e
  inventar um faria o número parecer conta bancária sem ser.
- **Curva ABC** por credor, conta ou obra, com o acumulado e as classes A/B/C.
  A régua olha o acumulado **antes** de cada linha: com um fornecedor
  respondendo por 83% do gasto, olhar depois o jogaria para a classe B e a
  classe A ficaria vazia justamente no caso mais óbvio. **Quem pegou isso foi
  um teste.**
- **Consolidado por empresa** — filtro e dimensão. A BWS opera com mais de um
  CNPJ e era a única visão que faltava.
- **Excel e PDF**, como em toda outra tela. Esta era a única do ERP que só dava
  CSV — e era justamente a tela de relatório. Os filtros vão impressos no
  cabeçalho, **a espécie inclusive**: sem ela ninguém saberia se aquele total é
  custo, medição, ou os dois somados.

### Conferência

11 testes novos com banco de verdade; conferi desligando o filtro de espécie e
**cinco quebram**. As duas telas novas foram exercitadas no navegador, e o
Excel baixou de verdade.

---

**Estado em 12/09/2026 (décima sexta entrega):** **encaminhar por WhatsApp** e
**a resposta virando relatório em Excel/PDF**. Sem migração.

### Antes do trabalho: uma reclamação do dono que virou regra

*"Eu já disse dezenas de vezes. Eu passo duas, três tarefas, ao invés de você
executar as duas, três tarefas, você faz uma e para. Aí me pergunta se eu
quero seguir. Se eu já estou dando três tarefas, por que tu não executa as
três?"*

Ele tinha razão: na mesma mensagem ele pediu relatório em PDF/Excel,
encaminhar por WhatsApp e cancelamento de título — eu entreguei o cancelamento
e voltei perguntando a ordem dos outros dois. **A regra entrou no `CLAUDE.md`**
(que toda sessão nova lê) e em `CONTEXTO.md`: pedido com várias tarefas se
executa inteiro; ordem é escolha de quem executa; dúvida de detalhe vira
padrão sensato escrito na resposta. Só publicar na `main` continua exigindo o
"pode" dele.

### Encaminhar informação

O encanamento JÁ EXISTIA e estava ligado: `app/apps/notificador.py` manda por
Telegram e por WhatsApp (Z-API), e é assim que o aviso de pagamento sai hoje.
Faltava o botão manual.

- **No lançamento**, botão "↗ Encaminhar" na ficha: credor, valor, forma de
  pagamento, conta, obra, vencimento de cada parcela, descrição e situação —
  os campos que o pessoal pedia por WhatsApp.
- **No documento do Arquivo**, botão "Enviar".
- Para operadores cadastrados ou número avulso, com recado e anexo opcional.
- **Prévia obrigatória na tela**: enviado não volta.

**As três travas, e o porquê de cada uma:** só se encaminha o que a pessoa
pode ver (senão vira a porta dos fundos do controle de acesso); fica
registrado quem mandou o quê para quem (a mensagem sai do sistema e o ERP não
controla o resto — o que ele pode fazer é dar NOME ao que saiu); número que não
parece telefone é recusado antes de sair.

**Quem NÃO encaminha, e é escolha:** CONSULTA (existe para olhar, não para
redistribuir) e PARCEIRO (é de fora da empresa).

### A resposta virando relatório

A máquina de exportar já existia e é genérica. Bastou ligar: toda resposta com
tabela ganha "⬇ Excel" e "⬇ PDF", no painel e na tela cheia. **Quem monta o
arquivo é o sistema, com os mesmos números da resposta** — não a IA escrevendo
um texto com cara de relatório, que ninguém poderia conferir.

### A falha que apareceu ao ligar isso — e ela era ANTIGA

**O exportador punha o valor debaixo do cabeçalho errado.** Ele pegava
`linha.values()` — os valores na ordem em que o dicionário foi montado, não na
ordem das colunas. Dois jeitos de dar errado, nenhum deles avisa:

- dicionário montado em outra ordem → valor na coluna errada;
- linha faltando um campo → todos os seguintes andam uma casa à esquerda.

O arquivo sai bonito, sem erro, com o número errado no lugar certo. **É o pior
defeito que um relatório pode ter**, porque quem lê não tem como desconfiar.
Agora a coluna casa pela CHAVE quando ela existe; a tela que manda só rótulos
(a maioria das listas) continua como era.

### Conferência

**4.557 testes passando, nenhuma falha** (com banco de verdade). Os 25 novos —
20 do encaminhamento e 5 do alinhamento da planilha — eu conferi desligando a
trava de escopo e a correção do alinhamento, e eles quebram. **As três coisas foram exercitadas no navegador**: o diálogo de
encaminhar mostrando o texto pronto do lançamento, e o Excel baixando de
verdade — tanto do painel do cantinho quanto da tela cheia.

⚠️ **Defeito meu, achado no navegador e não por teste:** eu criei a ação
`encaminhar` mas esqueci de pô-la na lista que a tela consulta
(`ACOES_NA_TELA`), então o botão não aparecia para ninguém. E liguei o botão a
uma variável que não existia naquele ponto do código. Nenhum teste pegaria os
dois — **tela só se confere abrindo**.

---

**Estado em 12/09/2026 (décima quinta entrega):** **cancelar lançamento —
quem lançou desfaz o próprio, e quem lançou é avisado.** Sem migração.

### O que o dono pediu, e o que ele decidiu

Primeiro o pedido: *"pode ser que eventualmente um título financeiro necessite
ser cancelado (…) a gente poder ter um botão lá de cancelar, e botar uma
justificativa obviamente, e a pessoa que lançou vai receber aquela informação
de que o título foi cancelado e qual o motivo"*.

Metade já existia: botão, motivo obrigatório e registro de quem cancelou. O que
não existia era o AVISO. Perguntei se quem lança deveria poder cancelar o
próprio lançamento, e ele decidiu: ***"liberado o lançamento que não está
baixado ou conciliado"***.

### Como ficou

- **Quem lançou cancela o próprio lançamento**, sem depender do financeiro.
  Antes precisava interromper outra pessoa, e o lançamento errado ficava no ar
  até alguém ter tempo.
- **Quem tem alçada de aprovar cancela o de qualquer um** — como era.
- **Quem lançou não cancela o dos outros.** A recusa aí é "sem permissão", e
  não "não encontrado", DE PROPÓSITO: o título é da mesma obra e a pessoa já o
  vê na tela; esconder a existência não esconderia nada, e o recado claro
  evita que ela fique tentando. Fora da obra dela, aí sim é "não encontrado".
- **Quem lançou é avisado**, com o número, o credor, o valor, quem cancelou e
  **o motivo inteiro**. Um aviso que diz "foi cancelado" sem o porquê obriga a
  pessoa a ligar para perguntar — e aí não economizou trabalho nenhum.
- **Quem cancelou não recebe aviso de si mesmo.** Ruído faz a pessoa parar de
  ler os avisos que importam.

**Ação própria, `cancelar_titulo`**, e não um pedaço de "aprovar": quem tem
"lancar" a recebe por implicação (`ACOES_IMPLICADAS`). É a regra do repositório
— a ação declarada tem de decidir sozinha quem entra; quem decide *neste
registro* é o serviço, olhando de quem é o título.

### A falha que apareceu no caminho

**A trava era `parcela.status == PAGA`, e isso não é o mesmo que "tem
pagamento".** Uma parcela pode ter PAGAMENTO registrado sem estar marcada PAGA
— baixa parcial, baixa que o robô lançou e ninguém fechou. Nesses casos o
cancelamento **passava**: a parcela virava CANCELADA e o pagamento ficava
pendurado num título que "não existe mais". Dinheiro que saiu da conta e sumiu
do relatório, sem ninguém perceber.

Agora a trava olha o PAGAMENTO e a CONCILIAÇÃO, que são coisas diferentes e dão
recados diferentes: conciliado diz *"desfaça a conciliação primeiro"*, que é
acionável; pago diz *"use estorno"*. Conciliação já desfeita não impede — senão
o recado seria mentira e a pessoa desfaria à toa.

### Conferência

**4.527 testes passando, nenhuma falha** (com banco de verdade). Os 13 novos
eu conferi desligando as duas travas e o caminho do autor: **seis quebram**. A tela foi exercitada no navegador:
cancelei uma solicitação de verdade no banco de demonstração e vi o contador
cair de 244 para 243.

⚠️ **O aviso sai por TELEGRAM, não por WhatsApp** — é o mesmo caminho do aviso
de pagamento, que já funciona assim. Quem não tem telefone nem CPF no cadastro
fica registrado como "sem destino", e a tela diz quando o aviso não saiu.

---

**Estado em 12/09/2026 (décima quarta entrega):** **perguntar sobre UM
documento do acervo.** Sem migração.

### O que o dono pediu

*"É interessante a gente colocar essa possibilidade de pergunta sobre arquivos
que já estão anexados. (…) Tem um contrato de uma obra e eu quero perguntar
alguma coisa sobre ele, eu acho que é válido."*

### O que já existia, e por que não bastava

O assistente já tinha "O que os documentos dizem sobre um assunto?" (11/09):
busca por PALAVRA no acervo inteiro, e a IA lendo só os pedacinhos que
casaram — umas quarenta palavras. Serve para achar ONDE está escrito. Não
serve para "qual o prazo de garantia deste contrato", porque a resposta
depende de LER o documento, não de encontrar a palavra.

### O buraco de verdade, que ninguém tinha visto

**Só as SEIS primeiras páginas de cada documento ficavam guardadas como
texto** — e só quando a leitura por IA tinha rodado no arquivamento. Duas
consequências que estavam no ar sem ninguém saber:

- contrato de quarenta páginas: 85% invisível, inclusive para a busca por
  palavra que já existia;
- documento arrastado para a tela e cadastrado à mão (o caso mais comum) não
  tinha texto NENHUM guardado. Para a busca, ele não existia.

O teto de seis páginas é da leitura por IA (`core/documentos/leitor.py`), onde
página custa dinheiro e memória — e lá ele está certo. O erro foi ele valer
também para o texto guardado.

### Como ficou

- **Todo documento novo nasce legível.** Extrair a camada de texto do PDF é
  trabalho de biblioteca, **não custa IA nenhuma**, e agora roda em todo
  arquivamento (`core/arquivo/texto.py`, com PyMuPDF — centenas de páginas em
  uma fração do tempo do pdfplumber, que é o certo para o outro caso).
- **O acervo antigo tem botão**, em Configurações › "Documentos legíveis para
  perguntas". Roda em segundo plano, em blocos de 200. Também sem custo de IA.
- **Botão "Perguntar" em cada documento**, na tela do Arquivo. A IA lê o texto
  daquele documento e responde.
- Custo: uns **três centavos de dólar** por pergunta num contrato longo — cabe
  folgado no teto de US$ 5 por pessoa, que esta rota confere como as outras.

### A trava que sustenta tudo: a citação é conferida pelo SISTEMA

A IA devolve a resposta E os trechos de onde tirou. **O código procura cada
trecho dentro do documento antes de mostrar.** Trecho que não está lá é
descartado, e a resposta sai marcada: *"não consegui conferir esta resposta no
texto do documento — trate como pista"*.

Isso não é zelo: é a única coisa que separa "o contrato diz" de "a IA acha que
o contrato diz". Citação inventada é plausível por construção, e é exatamente
o que o dono não tem como conferir. **Há teste com uma citação falsa provando
que ela não chega à tela** — e eu vi os dois desfechos no navegador, o
conferido e o não conferido.

### O que ficou de fora, por decisão do dono

*"Não ler escaneados por hora."* Documento que é foto ou digitalização não tem
camada de texto; o sistema responde **"este documento é uma imagem, não
consigo ler o texto dele"** e a IA nem é chamada (há teste que explode se ela
for). Ler escaneado exigiria IA olhando página por página, o que custa por
documento — é acréscimo à parte, para quando ele quiser.

E, na mesma conversa, ele recusou o outro caminho: anexar um documento novo e
CONVERSAR sobre ele — *"isso fica pra fazer direto com GPT, Claude"*. Um
documento por pergunta, sem memória entre perguntas: é o desenho de propósito.

### Conferência, e um erro meu de leitura

**4.514 testes passando, 129 pulados, nenhuma falha** — duas rodadas seguidas
com banco de verdade, o mesmo número nas duas. Os 17 testes novos eu conferi um
a um desligando a trava que cada um cobre, para vê-los quebrar.

⚠️ **ERRO MEU, registrado para não se repetir:** na mensagem do commit
`ff5875d` eu escrevi que o Postgres deste contêiner tinha caído no meio da
rodada e que parte dos testes de banco fora pulada — e disse isso ao dono. Não
tinha caído. Eu vi muitas marcas de "pulado" passando na tela no meio da
execução e concluí antes de ver o total; os 129 pulados são os de sempre, de
outros módulos. **A lição é a de sempre neste repositório: a conclusão vem do
número final, não do que está passando na tela.**

---

**Estado em 12/09/2026 (décima terceira entrega):** **a tarja de gravação**, e
uma decisão do dono sobre o anexo. Sem migração.

### O defeito da tarja, e como ele escapou

A tarja "Gravando 0:00" ficava visível o tempo todo, com o microfone
desligado — defeito que EU introduzi na entrega anterior, ao criar a própria
tarja. Causa: `display:flex` vence o `hidden` que o navegador aplica sozinho.
A convenção que resolve isso já existia no mesmo arquivo, duas linhas acima,
no painel da IA e no botão de filtros; eu repeti a armadilha mesmo assim.

**A lição é sobre o que a suíte NÃO cobre.** Folha de estilo não tem teste
nenhum: 4.492 testes passaram com o defeito no ar. Só apareceu porque abri a
tela no navegador. Mexeu em aparência — abre a tela e OLHA; não há substituto.

### Anexar e conversar sobre o documento: NÃO vai ser feito

Eu ofereci transformar o anexo em conversa — anexar um documento e continuar
perguntando sobre ele. **O dono recusou**, com estas palavras: *"Acho que não
precisa colocar anexo e perguntar sobre. Isso fica pra fazer direto com GPT,
Claude."*

O que fica de pé, e continua funcionando: anexar um documento na pergunta e
receber UMA leitura, marcada como lida do arquivo e não calculada, sem nada
guardado. **Não reabrir este assunto** sem ele pedir: conversa longa sobre
documento ele faz fora do ERP, de propósito.

---

**Estado em 12/09/2026 (décima primeira entrega):** **duas coisas que o dono
viu na tela, e o primeiro achado da varredura da aritmética.** Sem migração.

### O botão de falar não dizia que estava gravando

Palavras dele: *"tem alguma falha no botão de conversar, você clica, aparece o
x, mas não dá pra saber se está gravando se não está, é só pra gravar e se eu
quiser escrever, como é que funciona"*.

Estava certo. O único sinal era o ícone virar um quadradinho (que no celular
ele leu como "x") e o botão ficar vermelho. Nenhuma palavra, nenhum relógio,
nenhuma pista de que dá para escrever em vez de falar. Botão que não diz o que
está fazendo é botão que ninguém usa duas vezes.

Agora, enquanto grava, aparece uma tarja acima do campo:

> 🔴 **Gravando 0:07** — Toque de novo no botão vermelho para parar. Ou escreva
> no campo abaixo — tanto faz.

E mais quatro coisas que faltavam:

- **relógio correndo**, para a pessoa saber que está sendo ouvida;
- **teto de dois minutos**, com aviso — gravação esquecida no bolso vira
  arquivo enorme, custo de transcrição e, no fim, uma falha sem explicação;
- **"Ouvindo o que você falou…"** enquanto transcreve, em vez de silêncio;
- **o que eu entendi aparece escrito** ("Entendi: …"), com o texto no campo
  para conferir antes de enviar. Transcrição erra, e pergunta mal ouvida
  respondida em silêncio é o pior defeito possível.

A tela cheia (`/erp/perguntar`) já tinha texto nos botões — era só o painel
flutuante que estava mudo.

### A tela de entrada dizia "ERP Financeiro"

Ele viu: *"a tela de login do sistema é ERP Financeiro, tá errado"*. E está: o
resto do sistema se chama **ERP BWS** desde que deixou de ser só contas a
pagar — hoje tem Obras, Pessoal, Suprimentos, Contratos, Locações, Arquivo e
Agenda. Só a porta de entrada tinha ficado para trás, com o nome antigo e o
subtítulo "Contas a pagar". Alinhado com o resto. **Conferido no navegador**,
não só no código.

### Primeiro achado da varredura da aritmética: a medição não batia com as linhas dela

A medição por item somava as linhas SEM arredondar e arredondava só no fim,
enquanto cada linha era GRAVADA arredondada. Com preço de três casas — e a
coluna aceita quatro, porque R$ 12,345 por m² existe — três linhas de R$ 12,345
davam **R$ 37,04 no total e R$ 37,02 nas linhas**.

Não é cosmético. O valor medido é o que consome o saldo do contrato, o que a
retenção de garantia calcula em cima e o que vira título a pagar. Quem confere
a medição soma as linhas na calculadora e encontra outro número — e é aí que se
perde a confiança em TODOS os números, inclusive nos que estão certos.

Agora cada linha é arredondada antes de somar, igual ao que é gravado. E o
preço passou a ser lido em decimal exato, sem o desvio pelo `float` que a tela
usa.

### A locação tinha a MESMA falha — e aqui ela vira conta a pagar

Achada logo depois, pelo mesmo padrão: `valor_periodo` somava os itens sem
arredondar e arredondava no fim, enquanto a ficha do contrato mostra o valor de
CADA equipamento já arredondado. Com diária de R$ 12,3450 (a coluna aceita
quatro casas, e locadora usa), três escoras davam **R$ 37,04 no contrato e
R$ 37,02 na ficha**.

Aqui é pior que na medição, porque esse total vira o `valor_previsto` de cada
parcela — **é o valor que o ERP diz que a BWS deve pagar todo mês**, e que
alguém confere contra o boleto da locadora.

O caso que mostra melhor: devolver uma escora que a ficha diz valer R$ 12,34
derrubava **R$ 12,35** do contrato. A devolução comia um centavo a mais do que
o equipamento valia.

Corrigido do mesmo jeito, e a ficha passou a usar a MESMA função do total —
para não existirem duas contas do mesmo número.

### A despesa de colaborador está certa — e vale dizer por quê

Varri e não achei nada: ali cada item já tem um valor digitado por uma pessoa,
em reais e centavos, e a soma é exata do começo ao fim. Não há multiplicação
no meio, então não há onde o arredondamento entrar. O rateio por obra soma
esses mesmos valores. **Nada a corrigir** — e registro isto porque "varri e
está certo" é informação, não silêncio.

### Dois lugares com a mesma FORMA, que eu NÃO mexi

Encontrei mais dois trechos que somam produto sem arredondar antes: o total do
pedido de compra e a comparação "quanto do pedido já veio em nota". **Não
mexi**, e o motivo é o que vale como regra: não consegui construir um caso em
que eles errem — o segundo tem tolerância de dois centavos justamente para
essa folga, e o primeiro não é mostrado linha a linha arredondado em lugar
nenhum. **Mexer em conta de dinheiro sem um caso que prove a falha é trocar um
erro conhecido por um desconhecido.** Ficam anotados aqui para quem for mexer
naquelas telas um dia.

---

**Estado em 12/09/2026 (décima entrega):** **o princípio do recorte por obra,
aplicado — e o perfil PARCEIRO**. **TRAZ A MIGRAÇÃO 063.**

### O princípio, dito pelo dono

*"O ideal é sempre limitar as informações a quem está associado a cada obra."*

Isso respondeu a pergunta que a parte 2 tinha deixado em aberto (agenda e notas
mostrando a empresa inteira) e virou regra geral do ERP. Três coisas saíram
daí.

### 1. A lista de colaboradores vazava dado pessoal

`listar_colaboradores` nunca recebeu usuário. Quem tem a ação `ver_pessoal` —
e isso inclui supervisor e administrativo, que são presos a obra — via TODO
colaborador da empresa, com **CPF, chave Pix, valor da diária e auxílios**. Não
é número de obra alheia: é dado pessoal de quem trabalha em outra frente.

Agora recorta pelas obras da pessoa. O Departamento Pessoal continua vendo a
folha inteira — ele enxerga por ASSUNTO, é o trabalho dele. Colaborador sem
obra é do escritório e não aparece para quem responde por uma obra.

### 2. A agenda passou a ter recorte, e a bolinha passou a bater

A agenda mostrava a empresa inteira. Agora:

- quem responde por obra vê os avisos DAS OBRAS DELE **mais** os que não são
  de obra nenhuma (certidão da empresa, obrigação fiscal) — esconder a
  certidão vencida de quem vai ao órgão não protege nada, e é a mesma regra
  que o Arquivo já usava;
- o PARCEIRO, que é de fora, vê só as obras dele;
- **a contagem da tela de início usa o mesmo recorte**: bolinha dizendo "12
  avisos" e tela mostrando 3 é defeito que ninguém reporta e todo mundo
  desconfia;
- resolver, dispensar, reabrir e apagar anotação passaram a conferir o mesmo
  recorte, e anotar NA obra de outro foi fechado. Listagem não é trava.

### 3. O perfil PARCEIRO

Pedido do dono: *"tem um perfil que vai precisar ser criado, que é onde
parceiro, e esse parceiro vai estar associado a alguma obra, e o correto é que
ele possa visualizar todas as informações referente à obra — de financeiro, de
DP, de contratos e etcétera — mas não visualizar o restante da empresa"*.

**Três decisões dele, tomadas com o preço na mesa:**

| Pergunta | Resposta |
|---|---|
| Até onde vai o financeiro da obra para ele? | **Todo o custo da obra.** Ele escolheu a leitura larga sabendo do que ela custa: o parceiro passa a enxergar por quanto a BWS compra naquela obra. |
| E os dados das pessoas? | *"Aqui não muda. Não precisa de perfil novo pra isso. Segue os demais perfis."* — ou seja, ele vê a equipe da obra dele com os mesmos campos que um supervisor vê. |
| Ele lança alguma coisa? | **Só olha.** |

**O que ele alcança:** as telas do ERP, os relatórios, a equipe, os
suprimentos, o arquivo e a agenda — tudo recortado pelas obras dele.

**O que ele NÃO alcança, e por quê:**

- **dado bancário** (conta e chave Pix de credor) — não é informação de obra;
- **o quadro financeiro dos contratos** (`ver_contratos`) — aquela tela é o
  contrato entre a BWS e o CLIENTE, pode atravessar várias obras e mostra o
  que a BWS tem a receber. O contrato que interessa ao parceiro é a
  **empreita** dele, e essa ele vê;
- **notas fiscais contra a empresa**, fila de pedidos, uso da equipe,
  configurações e cadastro de operadores;
- **documento sem obra** (certidão, contrato social, seguro da BWS) e
  **documento de faixa pessoal**, mesmo o da obra dele: folha e acordo de
  jornada são da BWS com o empregado dela;
- **qualquer ação que grave.** Há teste percorrendo a tabela de permissões
  inteira e recusando se alguém der escrita ao parceiro um dia.

**E a trava mais importante: sem obra designada, ele não vê NADA.** Escrito em
voz alta, não como efeito colateral de lista vazia — os outros perfis presos a
obra caem em "o que eu mesmo lancei" quando não têm obra, e para o parceiro,
que não lança nada, isso seria uma porta que só existe por descuido.

### As notas recebidas — decidido no mesmo dia

Eu tinha deixado essa em aberto explicando o dilema: recortar a tela por obra
esconderia justamente a nota que ninguém ligou a nada, que é a que importa. O
dono respondeu: *"esse negócio de ver as notas acho que deve ficar restrito ao
pessoal do financeiro. Demais verão notas que já estão associadas"*.

Feito assim, e é melhor do que as duas saídas que eu tinha imaginado:

- **quem CRUZA vê tudo**, inclusive a nota solta — é dele o assunto, porque a
  nota solta ou é compra que ninguém lançou, ou é nota emitida contra a
  empresa sem autorização, e nos dois casos alguém precisa agir;
- **os demais veem só as já associadas** — e, se forem presos a obra, só as
  que alcançam as obras deles. As duas travas valem juntas.

**A trava é a AÇÃO de cruzar, não o cargo.** Hoje ela é do financeiro por
cargo, mas o ERP permite marcá-la numa pessoa, e é justamente o caso do
comprador: é ele quem sabe de que pedido cada nota é. Se eu tivesse amarrado ao
cargo, a regra mentiria no dia em que você marcasse a caixinha para alguém.

**E o resumo da tela conta só o que a pessoa vê** — se ele somasse a base
inteira, o número de "pendentes" entregaria a existência da nota solta que o
recorte acabou de esconder.

**Um achado de brinde, dentro desse mesmo trabalho:** a função que responde
"esta pessoa pode tal ação?" lia as marcações do cadastro de um atributo que só
a rota preenche. Nas telas funciona; em qualquer outro caminho (relatório
agendado, robô, teste) a pessoa perderia calada a ação que foi MARCADA para
ela. Agora existe uma versão que busca a marcação no banco quando ela não veio
junto — com a decisão continuando num lugar só.

---

**Estado em 11/09/2026 (nona entrega):** **varredura adversarial, parte 2 —
fora do financeiro**. Não traz migração; é só código.

### Como esta parte foi feita

Em vez de ler módulo por módulo, esta parte usou o padrão que a parte 1
ensinou: as falhas de escopo têm SEMPRE a mesma forma — *uma rota que recebe
um NÚMERO e não pergunta se aquele número é da pessoa*. Então virou varredura
mecânica: listar toda rota do ERP que tem número no endereço, cruzar com a
lista de quem tem a ação por cargo, e ficar só com as que alcançam perfil
preso a obra ou a autoria.

Das 64 rotas com número, 8 caíram no filtro. Dessas, 5 já conferiam por
dentro (Suprimentos e a fila de aval fazem certo). Sobraram **duas de escopo**
— e uma terceira falha apareceu pelo caminho.

### Os três achados

| # | O que estava errado | O que acontecia na prática |
|---|---|---|
| 1 | **Apagar documento do Arquivo não conferia NADA** | Quem tem a ação "arquivar" apagava qualquer documento pelo número — inclusive de faixa de sigilo que não enxerga na tela. **O FINANCEIRO e o gestor de obra não veem documento PESSOAL (folha, acordo de jornada) e podiam apagar um.** Apagar leva junto o arquivo guardado: não é ver o que não devia, é DESTRUIR o que não devia. |
| 2 | **O aval contava demais na recusa** | A fila de aval já era filtrada — o supervisor nunca via na tela o título de outra obra. Mas quem mandasse o número direto recebia *"este título não é de uma obra sob sua supervisão"*, resposta que CONFIRMA que o título existe. Varrer os números mapearia os lançamentos das outras obras sem abrir nenhum. |
| 3 | **148 rotas devolviam o texto cru da falha para a tela** | Foi o que você viu acontecer: perguntou uma coisa ao assistente e recebeu a lista de colunas de uma tabela do banco. O painel do assistente foi corrigido na hora; a varredura mostrou que o mesmo saía por outras 148 portas. |

### O que mudou

**Apagar documento passou a usar o mesmo recorte da tela.** Não foi escrita
regra nova: a função de apagar agora passa pelo `aplicar_escopo` que a
listagem já usava — o mesmo princípio da parte 1. E a recusa é "não
encontrado", idêntica à de um número que não existe.

**O aval confere o escopo ANTES de qualquer outra coisa**, com o
`exigir_titulo_no_escopo` que já existia. A conferência de quem PODE assinar
continua onde estava; o que mudou é que ela nem chega a ser consultada para um
título que a pessoa não alcança.

**A falha inesperada virou recado em português**, com um código curto. O
código é sempre o mesmo para a mesma falha, então serve para procurar no
registro do servidor — e o registro continua guardando a exceção inteira, que
é o que quem conserta precisa. Tem varredura na suíte proibindo o texto cru de
voltar.

**Com UMA exceção, e ela é importante: o banco atrasado.** Quando falta
aplicar migração, o Postgres responde "coluna não existe" — e essa é a única
falha em que quem lê a tela RESOLVE sozinho. Ali o recado diz exatamente o que
fazer: "o banco está desatualizado, vá em Configurações e aperte Aplicar
atualizações do banco". Esconder isso atrás de "falha do sistema" tiraria a
informação que resolve o problema em dez segundos, e foi esse o impasse que
derrubou o ERP em 02/09/2026. **Quem pegou isso foi um teste que já existia** —
a troca das 148 rotas o quebrou, e ele estava certo.

### Um achado de brinde: a suíte quebra se a rodada virar a meia-noite

Na última conferência desta parte, seis testes falharam — e nenhum deles tinha
a ver com a mudança. A rodada durou sete minutos e **começou dia 11, terminou
dia 12**. Os seis são testes que comparam com "hoje" (atraso em dias, "a pagar
no período", "não se recebe no futuro"): o cenário foi montado num dia e
conferido no outro. Rodando de novo dentro do mesmo dia, os 4.434 passam.

Não é defeito do sistema, é fragilidade da suíte — e importa porque o GitHub
Actions roda a cada envio, inclusive de madrugada. O conserto é congelar o
"hoje" nesses testes em vez de perguntar ao relógio. **Fica anotado, não foi
feito** — mexer nisso no meio de uma varredura misturaria dois assuntos.

### O que esta parte NÃO varreu

- **Somatório de tela contra somatório de relatório** continua não conferido.
- **A agenda e as notas fiscais não têm recorte por obra** — e isso é
  DECISÃO, não defeito: as duas listagens sempre mostraram a empresa inteira,
  e no caso das notas está escrito no código que "ver é largo de propósito".
  Se você quiser que o supervisor veja só a agenda das obras dele, é uma
  mudança de regra, não uma correção. **Fica como pergunta para você.**
- Empreitas, Locações e Pessoal foram varridos só pelo filtro mecânico de
  escopo; a aritmética deles (saldo de item, retenção de garantia) não foi
  conferida.

---

**Estado em 11/09/2026 (oitava entrega):** **varredura adversarial do núcleo
financeiro**. **TRAZ AS MIGRAÇÕES 061 E 062** — apertar "Aplicar atualizações
do banco" no mesmo momento da publicação.

### Por que esta varredura existiu

Pedido do dono, nestas palavras: *"tudo que é muito sensível, né? que é
exatamente a parte financeira, não pode ter falha em hipótese alguma nesse
registro financeiro, nesse somatório, nesses relatórios de resultado. O
casamento das informações bancárias de conciliação, de extratos, com a
informação de baixa, isso aí é extremamente sensível. Tem que ter garantia de
cem por cento que está tudo funcionando."*

**A resposta honesta sobre "cem por cento":** não existe. O que existe é
provar PROPRIEDADE ESPECÍFICA com teste contra banco de verdade. Foi o que foi
feito: cada um dos oito primeiros achados tem um teste que **falha sem a
correção** — isso foi conferido um por um, desligando a correção e vendo o
teste cair. (O nono é código apagado; para isso não há teste, há a conferência
de que nada chamava.) O que os testes não cobrem continua sem garantia, e está
dito no fim desta seção.

### Os nove achados, e o que cada um custava

| # | O que estava errado | O que acontecia na prática |
|---|---|---|
| 1 | **Relatórios não tinham recorte por obra** | O supervisor de UMA obra abria Relatórios e via o custo, os credores e o resultado da empresa inteira. Silencioso: número certo, obra errada. |
| 2 | **"Pago" e "em aberto" olhavam a SITUAÇÃO do título** | Título de duas parcelas com uma paga aparecia com o valor INTEIRO em aberto e zero pago. Quem lia o relatório achava que devia mais do que devia. |
| 3 | **Nada impedia dois pagamentos na mesma parcela** | Dois cliques em "baixar" no mesmo instante — ou o mesmo clique repetido em conexão ruim — registravam a saída duas vezes. A conferência existia, mas em Python, sem trava: as duas liam "em aberto" antes de qualquer uma gravar. |
| 4 | **A baixa não conferia o escopo da parcela** | Quem recebeu a permissão de pagar marcada no cadastro (e é preso a uma obra) podia pagar título de obra alheia. |
| 5 | **Extrato sem FITID perdia linha de verdade** | Dois PIX iguais, no mesmo dia, para o mesmo favorecido viravam UM só no ERP. O segundo era descartado como "duplicado" e a tela dizia "1 duplicada", com ar de tudo certo. O extrato passava a divergir do banco em silêncio — e é justamente o caso que a conciliação foi feita para resolver. |
| 6 | **Conciliação manual aceitava contas diferentes** | A linha do Bradesco podia comprovar um pagamento saído do Itaú, bastando o valor bater. A tela só oferecia candidatos da mesma conta — mas listagem não é trava, e quem grava é a função. |
| 7 | **Linha já conciliada voltava erro de programador** | Duas pessoas casando a mesma linha no mesmo instante: a segunda via `duplicate key value violates unique constraint` na tela. |
| 8 | **"Desfazer conciliação" não funcionava** | A migração 031 prometeu por escrito: *"desfeita, a linha volta a ficar livre"*. As restrições antigas da tabela nunca foram removidas e desmentiam a promessa — o sistema oferecia a linha como livre e o banco recusava. |
| 9 | **Existiam DUAS conciliações no código** | Uma segunda versão, mais antiga, que nenhuma tela chamava — e que já divergia da de verdade (não conferia a conta bancária). Duas versões da escrita mais sensível do sistema é como a errada acaba ligada num botão algum dia. Apagada. |

### O que mudou, por assunto

**O recorte por obra agora vale nos relatórios.** Os relatórios somam com SQL
escrito à mão (agregar milhares de títulos na memória não cabe nos 2 GB da
instância), e por isso nunca passaram pelo recorte que as listagens usam. Em
vez de escrever a regra de novo — o que garantiria divergência com o tempo —
ela ganhou uma segunda escrita ao lado da primeira, em
`core/auth/permissoes.py`, e **um teste percorre perfil por perfil conferindo
que as duas devolvem exatamente os mesmos títulos**. Mudou uma e esqueceu a
outra: o teste acusa.

**"Pago" virou soma de pagamento de verdade**, rateada na mesma proporção do
rateio da obra. Título pago pela metade agora mostra metade paga e metade em
aberto, em vez de tudo em aberto.

**Uma parcela, um pagamento — em dois lugares.** A trava de linha no código
(a segunda pessoa espera a primeira e aí encontra a parcela PAGA) e a restrição
única no banco (migração 062), para o caso de um caminho novo esquecer a
trava. Cinto e suspensório de propósito: dinheiro pago duas vezes não tem
desfazer bonito.

**A identidade da linha do extrato ficou mais fina.** Quando o banco manda o
identificador da transação (FITID), ele continua mandando a verdade. Quando não
manda, entra também a ORDEM da repetição dentro do arquivo: a 1ª e a 2ª linha
iguais recebem identidades diferentes. Continua idempotente — reimportar o
mesmo período reconhece as mesmas linhas e não duplica nada; há teste para os
dois casos, inclusive para extrato de período maior contendo o mês já
importado.

**A conciliação manual ganhou as travas que a tela já tinha:** mesma conta
bancária, e recusa em português quando a linha (ou o pagamento) já está casada.

**O relatório agora EXIGE saber quem pergunta.** O argumento não tem valor
padrão de propósito: com padrão, esquecer de passar devolveria a empresa
inteira em silêncio — que é exatamente a falha nº 1. Sem usuário, o relatório
não roda. A mudança já pegou dois pontos do próprio sistema que chamavam sem
dizer quem era; os dois foram acertados.

**A conciliação passou a existir num lugar só.** A cópia antiga, morta e
divergente, foi apagada de `pagamentos/service.py`, que ficou com a baixa e a
importação de extrato. Não há teste para "código apagado" — o que há é a
conferência de que nenhuma tela, rota ou teste chamava a cópia.

### O que esta varredura NÃO garante

Dito sem enfeite, porque é o que evita confiança demais:

- **Extrato importado ANTES desta correção pode ter linha faltando.** A
  correção vale para importação nova. Ver "PENDENTE AGORA" — reimportar o OFX
  do período resolve.
- **Só o núcleo financeiro foi varrido**: conciliação, baixa, extrato,
  relatórios e o recorte por obra deles. Suprimentos, Empreitas, Locações,
  Pessoal e Contratos não passaram por esta varredura.
- **Somatório de tela não é o mesmo que somatório de relatório.** As telas que
  mostram total próprio (quadro do contrato, painel de obras, medições) não
  foram conferidas contra o relatório correspondente.
- **Simultaneidade só está provada onde há trava ou restrição.** Onde não há,
  continua valendo o que o código lê antes de gravar.

---

**Estado em 11/09/2026 (sétima entrega):** no ramo, **a pergunta vira relatório
que chega sozinho**. **TRAZ A MIGRAÇÃO 060** — apertar "Aplicar atualizações do
banco" no mesmo momento da publicação. ✔ **Aplicada pelo dono.**

### O pedido, e onde o botão ficou

*"Toda segunda-feira me manda determinado tipo de informação. Aí a própria [IA]
agendar essa necessidade minha e fazer aquela ação executar e me mandar. Isso é
muito poderoso."*

O botão **"Me manda isso toda segunda"** fica **embaixo da resposta** que a
pessoa acabou de ver — não numa tela de configuração. Isso é o pedido inteiro:
ele quer PEDIR, não configurar. E o que fica agendado é exatamente a consulta
que ele aprovou olhando.

### As seis regras, e por que cada uma existe

**1. Guarda a CONSULTA, não a frase.** Se o sistema reinterpretasse o texto
toda segunda, o relatório mudaria de critério sozinho — e comparar uma segunda
com a outra, que é para o que ele serve, perderia o sentido.

**2. RODA COM A PERMISSÃO DE QUEM RECEBE.** A regra mais importante daqui.
Sem ela, agendar um relatório para o gestor de uma obra mandaria a ele o número
da empresa inteira. E agendar para OUTRA pessoa exige `gerir_usuarios` — senão
qualquer um agendaria no nome do diretor, e o relatório rodaria com a permissão
DELE. Há teste com banco de verdade espiando com qual usuário a resposta é
calculada.

**3. Compara com a rodada anterior.** "R$ 340 mil a pagar (era R$ 280 mil)" é
gestão; "R$ 340 mil" sozinho é ruído. O total de cada rodada fica guardado.

**4. "Só me avise se houver."** Relatório que chega igual todo mês vira spam e
para de ser lido — e aí o dia em que ele traz algo importante também não é.

**5. Relatório quebrado RECLAMA.** Se a obra acabou ou a conta foi aposentada,
ele manda um aviso dizendo que não conseguiu montar. Zero calado é pior que
erro, porque parece resposta.

**6. Só LÊ.** Nada ali lança, aprova ou paga. Há varredura na suíte recusando
essas chamadas de dentro do agendado. Agendado que AGE sem ninguém olhando é,
segundo o que se vê no mercado, o motivo número um de empresa desligar
assistente — para agir, o caminho continua sendo preparar e esperar a pessoa.

### Onde mora o relógio

**No que já existe**: a rotina diária do agente (`/erp/api/agente/rodar`). Os
relatórios pegam carona nela. Um segundo relógio seria uma segunda coisa para
quebrar e outra para lembrar de configurar. Falha nos relatórios não derruba a
cobrança do agente, que é o que aquela rotina veio fazer.

Rodar duas vezes no mesmo dia não manda duas vezes — a data da última rodada
segura.

### O que ficou de fora, e por quê

⚠️ **Só por Telegram.** O e-mail do ERP sai pela conta de uma EMPRESA (as
credenciais são por CNPJ), e a BWS tem mais de uma. Escolher uma por conta
própria faria o relatório sair pelo remetente errado — é decisão do dono. O
banco já aceita os dois canais; falta só ligar.

⚠️ **Precisa do telefone no cadastro de quem recebe.** Sem telefone nem
e-mail, não há por onde mandar — e isso fica REGISTRADO no relatório, em vez
de sumir.

**Falta ainda:** o "só me avise se passar de X" (hoje é só "se houver algo") e
escolher o dia pela tela (hoje toda combinação é segunda-feira).

### Uma coisa pequena que morde

`desligar` precisa de `flush` explícito. A sessão do ERP não descarrega sozinha
(`autoflush=False`), e sem isso quem desligasse um relatório e tentasse
combiná-lo de novo na mesma tela ouviria "já está combinado" — porque a
consulta ainda enxergaria a linha ligada.

**Estado em 11/09/2026 (sexta entrega):** no ramo, **o assistente responde
sobre o que está ESCRITO nos documentos** da empresa. **TRAZ A MIGRAÇÃO 059** — ✔ aplicada pelo dono em 11/09/2026.

### A pergunta que ele passa a responder

*"o que o contrato diz sobre reajuste"*, *"qual o prazo de garantia"*,
*"procure multa por atraso"*. A resposta traz o **trecho do documento**, com as
palavras marcadas entre « », o nome do documento e **de quem ele é** ("obra
CREPETRIUNFO") — porque "o contrato" não quer dizer nada se não se sabe de qual
obra.

É a única família de respostas do assistente que **não faz conta nenhuma**. O
que o sistema garante aqui não é o número: é a PROCEDÊNCIA.

### As três decisões do dono, e o que cada uma virou

**1. "Quem vê o quê tem que estar associado às suas permissões."** A busca
passa pelo MESMO recorte da tela do Arquivo — faixa de sigilo mais obra
designada. Para isso a regra foi extraída para uma função só
(`arquivo/service.aplicar_escopo`), usada pela tela e pela busca: duas cópias
divergem, e aqui divergir quer dizer alguém ler documento que não devia. A
pergunta ainda exige a ação `ver_arquivo`, e não `ver_erp` — quem não abre o
acervo também não pergunta o que está escrito nele.

Há teste com banco de verdade para os dois vazamentos possíveis: o contrato da
outra obra, e o documento de faixa PESSOAL que fala do assunto procurado.

**2. "Começar do simples, depois a gente decide se parte pro caro."** Busca de
texto do próprio Postgres, com dicionário de PORTUGUÊS — ele entende que
"reajuste", "reajustar" e "reajustados" são a mesma palavra. A coluna de índice
é **gerada pelo banco** (`GENERATED ALWAYS`, migração 059): não existe o passo
de "atualizar o índice", então não há como esquecê-lo. Documento novo já nasce
procurável.

⚠️ O limite, e ele está escrito na tela onde a pessoa lê: **acha por palavra,
não por sentido**. "Reajuste" não acha "correção monetária". Quando não acha, a
resposta diz as DUAS causas possíveis — o documento não está no Arquivo, ou usa
outras palavras —, porque elas pedem coisas diferentes.

**3. Citação sempre.** O trecho vem junto, e é ele a resposta. A frase de
resumo da IA é acréscimo: ela lê **só os trechos achados**, nunca o banco, e
some sem quebrar nada quando a chave falta ou o serviço cai.

### Uma coisa que o banco ensinou no caminho

A coluna `busca` **não está no modelo de propósito**. Ela é `GENERATED ALWAYS`,
e mapeá-la fazia o SQLAlchemy tentar escrever nela em todo arquivamento — o
Postgres recusa, e o arquivamento inteiro morria junto. Ela é citada direto na
consulta que precisa dela. Fica anotado: **coluna gerada pelo banco não entra
no modelo.**

⚠️ **Falta o dono arquivar os contratos de verdade no Arquivo.** Sem documento
arquivado não há o que procurar — a base de teste aqui foi montada à mão.

**Estado em 11/09/2026 (quinta entrega):** no ramo, o **assistente no canto de
toda tela**, a **continuação de conversa** e a correção do **áudio no iPhone**.
**Sem migração.**

### O áudio quebrava no iPhone — e o arquivo não estava corrompido

O dono gravou pelo celular e recebeu *"Audio file might be corrupted or
unsupported"*. A causa: **o Safari do iPhone grava em MP4 e o Chrome do Android
em WebM**, e a tela mandava os dois com o nome `pergunta.webm`. O serviço de
transcrição decide o formato PELO NOME — um MP4 apresentado como WebM é lido
como lixo.

A tela passou a nomear pelo que o navegador realmente gravou. Mas **a correção
que fica é do servidor**: ele confere a assinatura dos primeiros bytes e usa o
formato que o CONTEÚDO diz ser. Nome vem do navegador, e navegador varia; o
conteúdo não mente. Assim o áudio chega certo mesmo que a tela erre de novo ou
que um navegador novo invente outro formato.

### O assistente saiu da aba do Financeiro

Pedido do dono, com estas palavras: *"o perguntar que está na barra lá em cima
é ser acessado de forma geral, e não por exemplo dentro do financeiro. O ideal
é que abra um modal que fique sobre a tela no cantinho, como uma assistente
virtual mesmo."* Ele tem razão — as perguntas já alcançam obras, contratos e
suprimentos.

Agora é um botão redondo no canto de **toda** tela, com um painel que abre por
cima. É também o que se faz lá fora: o padrão tem nome, *ambient copilot* —
presente em toda tela, sempre opcional, sem tirar ninguém do que estava
fazendo.

**Por dentro não é nada novo, e isso é o ponto.** Ele fala com as MESMAS rotas
da tela Perguntar, com as mesmas permissões e o mesmo escopo por obra. Não
existe um segundo caminho até o número — existe uma porta a mais para o mesmo
caminho. Há varredura na suíte recusando endereço novo dentro do assistente.

**Tudo dele começa com `ia` e vive dentro de uma função fechada.** Ele é
carregado junto com as 20 telas: um nome repetido ou apaga a função da tela em
silêncio, ou mata a tela inteira com erro de sintaxe — as duas coisas já
aconteceram neste projeto.

**A conversa fica no navegador (`sessionStorage`), não no banco.** Guardar
pergunta e resposta seria guardar número calculado, que envelhece, e ainda por
cima dado que pode ser de obra que a próxima pessoa não enxerga. Ela atravessa
a troca de tela e some ao fechar a aba. O que o sistema registra, e continua
registrando, é só que a pergunta foi feita — para o relatório de uso.

A tela cheia continua existindo em `/erp/perguntar`, alcançada pelo ⤢ do
painel, para quando a resposta tem tabela grande demais para o cantinho. A aba
"Perguntar" saiu da barra do Financeiro.

### Continuar a conversa: "e da obra Triunfo?"

O dono pediu poder **interagir**, não só disparar perguntas soltas. A forma
mais comum disso é a frase curta que só troca um filtro da anterior. Duas
formas funcionam: dizendo o nome do filtro (*"e da obra Triunfo"*) ou só o
valor (*"e a elétrica?"*, quando a pergunta anterior tem um filtro só).

**A regra que mantém isso honesto: a tela DIZ que repetiu** — *"Repeti a
pergunta anterior — 'Quais insumos estão cadastrados numa categoria?' —
trocando categoria = elétrica"*. Responder outra pergunta em silêncio só porque
a frase era curta seria o pior tipo de erro: o número sai certo, só que de
outra pergunta.

Três travas, todas com teste: pergunta que se reconhece sozinha nunca é
sequestrada; frase com assunto próprio ("o que está sem NOTA da obra X") não é
continuação; e empate continua virando pergunta de volta. Continua **sem IA** —
é trocar um parâmetro numa pergunta que já existe.

⚠️ **Ninguém pode ver SQL.** O recado técnico do servidor apareceu no cantinho
com o nome de todas as colunas de uma tabela. O painel passou a mostrar só a
primeira linha; o recado inteiro continua no log, que é onde serve. **Vale
olhar isso nas outras telas também** — a API devolve `str(e)` em falha
inesperada, e o que apareceu aqui pode aparecer em qualquer lugar.

**Estado em 11/09/2026 (quarta entrega):** no ramo, o quadro **"O que está
ligado"**, em Configurações › Saúde do sistema. **Sem migração.**

**Por que ele nasceu.** O dono disse que a chave da OpenAI *"já existe, talvez
com um nome um pouquinho diferente"*. Aí está o problema inteiro: **credencial
cadastrada com o nome errado não dá erro nenhum.** A função simplesmente não
acontece, recusa com uma frase educada, e todo mundo acha que é assim mesmo. O
Arquivo pode ter passado semanas sem ler documento nenhum por causa de um
sublinhado a mais — e ninguém teria como desconfiar.

O quadro responde três coisas sem ninguém entrar no painel do Render: o que
está ligado, **o nome exato** que o sistema procura, e — quando falta — se
existe no ambiente alguma variável de nome PARECIDO. Esse último é o achado:
*"falta OPENAI_API_KEY, mas o ambiente TEM OPENAI_KEY"* sobe como aviso
amarelo no topo da tela, não como uma linha perdida numa tabela de oito.

**O valor nunca aparece.** Só se está preenchida e os quatro últimos
caracteres — e só em credencial (KEY, TOKEN, SECRET), porque aí serve para
conferir se a chave no ar é a que você tem na mão. Em `DATABASE_URL` o final
seriam as últimas letras do nome do banco: não ajuda a conferir nada e mostra
um pedaço do endereço à toa.

Há varredura recusando que o valor vaze, e outra exigindo que **todo nome
listado seja realmente lido por algum código** — listar variável que ninguém lê
faria o dono configurar à toa.

⚠️ **O que isso revela sobre o passado:** se o nome no Render for mesmo outro,
então a leitura de documento do Arquivo e a sugestão de cadastro **também nunca
funcionaram em produção**. As três coisas usam a mesma chave. Vale o dono abrir
o quadro e conferir.

**Estado em 11/09/2026 (terceira entrega):** no ramo, o **item 3 do assistente
inteiro** — o ERP vira ícone no celular, a pergunta pode ser FALADA, e dá para
ANEXAR um documento. **Sem migração.**

✔ **A chave `OPENAI_API_KEY` ESTÁ configurada em produção**, com esse nome
mesmo. O dono provou mostrando o painel de Consumo de IA com duas chamadas
reais cobradas (gpt-4o e gpt-4o-mini, US$ 0,0153 em 09/2026). Falar e anexar
funcionam assim que a publicação chegar ao Render.

⚠️ **ERRO MEU, registrado para não se repetir:** eu escrevi aqui, e disse ao
dono, que a chave não estava configurada em produção. Eu tinha verificado
apenas que **ela não existe neste contêiner de desenvolvimento** — e concluí
que não existia em produção. São ambientes diferentes. **Deste contêiner não se
enxerga o Render**: não há `DATABASE_URL` de produção nem chave nenhuma aqui,
e ausência local não é prova de ausência lá. Quando a pergunta for "isto está
ligado em produção?", o caminho é PERGUNTAR ao dono ou olhar uma tela que leia
o ambiente de lá — nunca inferir do que falta aqui.

### O ERP no celular, sem loja de aplicativo

O dono perguntou "poderíamos ter um aplicativo?". A resposta honesta é que
aplicativo nativo seriam duas bases de código, duas lojas e revisão da Apple a
cada correção — para mostrar as telas que já existem. O que resolve é o
navegador do celular poder INSTALAR o ERP: vira ícone na tela inicial, abre em
tela cheia sem barra de endereço, e é o mesmo sistema (publicou aqui, chegou no
celular na hora).

⚠️ **A regra que não pode ser afrouxada, e tem varredura guardando.** O jeito
comum de escrever um service worker é guardar as respostas para ficar rápido.
Aqui isso seria perigoso: a pessoa abriria o ERP no celular, veria o "a pagar"
de ontem e decidiria em cima disso, sem nada na tela avisando que o número é
velho. Então o `sw.js` **só guarda a folha de estilo e os ícones**. Sem
internet, a navegação cai numa página que DIZ que está sem internet.
`tests/test_pwa.py` recusa qualquer endereço no cache que não seja
`/erp/static/` — é o tipo de regra que alguém afrouxa de boa-fé.

Duas rotas são públicas por obrigação do navegador (`/erp/manifest.webmanifest`
e `/erp/sw.js`): ele as busca ANTES do login, e um 302 faria a instalação nem
ser oferecida. Nenhuma das duas devolve dado — o teste monta o app SEM banco
nenhum, justamente para provar isso.

O `sw.js` é servido de `/erp/sw.js`, e não de dentro de `/erp/static/`, porque
o alcance de um service worker é a pasta de onde ele vem. De dentro de static
ele só alcançaria os arquivos estáticos, e não funcionaria — sem erro nenhum
na tela.

### Falar a pergunta

O áudio **não responde nada**: vira texto, o texto cai na MESMA caixa de
escrita, e a pessoa lê antes de mandar responder. "A pagar" e "apagar" soam
igual — pergunta mal ouvida respondida em silêncio seria o pior defeito
possível. O botão só aparece onde o navegador deixa gravar.

**O gasto entra no painel de consumo pelo preço por MINUTO**, não por token:
`ia_custo.custo_de_audio`. Sem isso a pergunta falada custaria ZERO no painel,
e o teto mensal que o dono definiu deixaria de valer justamente na função nova.
Modelo fora da tabela de preços custa o dobro do mais caro conhecido — na
dúvida o gasto aparece maior do que é, porque subestimar só se descobre na
fatura.

### Anexar um documento

É o **único** lugar da área de Perguntar em que a resposta vem da IA e não de
código testado, e a tela diz isso num aviso amarelo. Vale porque **o documento
está na mão de quem perguntou**: dá para conferir olhando o papel — diferente
de um total somado sobre dez mil lançamentos. Reusa o mesmo leitor do Arquivo,
não grava nada, e mostra o que a IA declarou não ter conseguido ler.

### Defeito achado no navegador (e que a suíte não pegaria)

A gravação quebrava ao parar: `onstop` roda DEPOIS de `stop()` retornar, e a
primeira versão lia ali a variável global do gravador — que `pararDeGravar` já
tinha zerado. Morria com "Cannot read mimeType of null", calada, com a tela
presa em "Gravando…" para sempre. Corrigido usando a referência local, com
teste que recusa a variável global dentro do `onstop`.

### Duas arrumações de vocabulário

A tela escrevia "NFSE", "2026-09-02", "12480.00" e "11222333000144" — tudo
certo e tudo ilegível. Agora quem formata é o servidor, por
`core/comum/formato.py`, que ganhou `documento_por_extenso` (que morava dentro
do envio de cotação) e `data_br`. O leitor ganhou `ROTULOS_DE_TIPO`, para
"FATURA_CONCESSIONARIA" virar "Fatura de concessionária". E só número e código
saem em fonte de largura fixa — frase em fonte de máquina de escrever fica com
cara de código de sistema.

Junto: textos que diziam "à esquerda" e "ao lado" foram trocados em cinco
telas. No celular a coluna da esquerda é uma gaveta, e mandar a pessoa olhar
para um lado que não existe é pior que não dizer nada. A gaveta também passou
a poder ter nome próprio por tela — na de Perguntar ela se chama "Perguntas",
não "Filtros".

**Estado em 11/09/2026 (segunda entrega):** no ramo, o **grupo de Obras** das
perguntas e duas correções que a construção dele fez aparecer. **Sem migração.**

**As três perguntas de Obras.** "Quais obras não emitem nota hoje por falta de
cadastro" (confere os MESMOS quatro campos que a emissão exige — CNO, código
IBGE, alíquota de ISS e empresa — e diz, obra por obra, o que falta); "qual
seguro garantia está vencido ou perto de vencer" (prazo em dias configurável,
60 por padrão); e "qual obra aberta está com a vigência do contrato vencida".

⚠️ **O grupo nasceu pequeno DE PROPÓSITO, e isto é o mais importante daqui.**
A pergunta mais óbvia do assunto — *"quanto custou a obra tal"* — **não
entrou**. "Custo da obra" ainda não tem uma definição combinada: o que foi
lançado? o que foi pago? entra o que está em análise? entra rateio de
administração? Cada leitura dá um número diferente, **todos com cara de
certo**, e responder hoje seria escolher uma delas pelo dono em silêncio. Um
teste da suíte recusa qualquer pergunta deste grupo que use as palavras
"custo", "resultado", "lucro", "margem" ou "gastou" — quem for construir
esbarra nele e vem combinar a palavra primeiro. **O que falta o dono decidir**
está em `PERGUNTAS.md` §1: "custo da obra", "obra em andamento", "este mês",
"gastei com fulano" e "resultado da obra".

**Efeito colateral bom: "vencido" deixou de ser palavra de uma pergunta só.**
Até aqui só o título vencia. Agora o seguro garantia e a vigência também — e
quem escreve "o que está vencido" recebe a pergunta de volta, com as três
opções. O sistema **não foi ajustado para isso**: ele percebe o empate
sozinho. Tem teste guardando, porque o catálogo vai crescer e cada pergunta
nova pode roubar a exclusividade de uma palavra de outra.

### Duas correções que só apareceram no navegador

**1. A tela decidia sozinha o que era dinheiro e o que era data — e errava.**
A lista das colunas de dinheiro estava escrita DENTRO da tela. Resultado: "Já
pago" saía `4500`, "Último preço" saía `33.9`, e a data de vencimento da
apólice saía `2026-08-30` — formato de banco, não de gente. E o defeito era
reincidente por construção: pergunta nova trazia coluna nova, ninguém lembrava
de ir na tela acrescentar o nome dela, e a tabela ficava bonita mostrando
número americano. **Agora a resposta já diz o tipo de cada coluna** e a tela só
obedece; uma varredura da suíte recusa coluna sem tipo declarado — inclusive as
de texto, porque é o silêncio que esconde defeito.

Junto veio outra: a FASE da obra saía `EM_EXECUCAO`. A lista de fases morava
dentro de `routes.py`; passou para `core/cadastros/obras.py`, que é onde
vocabulário do negócio deve morar — tela, agenda e assistente agora dizem a
mesma coisa, porque leem a mesma lista.

**2. Segunda brecha de escopo, irmã da das Locações.** O painel de Obras
mostrava valor de contrato, gasto, recebido e margem de **todas as obras da
empresa** para quem enxerga "só o que eu lancei". Mesma causa: obra é registro
**sem autor**, e `obras_do_usuario` devolve "sem filtro" para quem é recortado
por autoria.

Só que aqui a correção das Locações **não servia**. A mesma rota alimenta cinco
telas, e em quatro delas ela é a lista de onde se ESCOLHE a obra — fechá-la
deixaria o lançador sem conseguir arquivar um documento. **A separação que
ficou: identificação aberta, números fechados.** E em branco, nunca zero: zero
seria o sistema afirmando que a obra não gastou nada. Pelo mesmo motivo os
totalizadores do topo mostram traço, e não "R$ 0,00", para quem não alcança
obra nenhuma.

**A lição que vale para as próximas telas:** "quem pode ESCOLHER este
registro?" e "quem pode ver os NÚMEROS dele?" são duas perguntas diferentes.
Tratá-las como uma só fecha demais (e quebra o trabalho de alguém) ou abre
demais (e vaza). Vale conferir as outras telas que listam obra com valor.

**Estado em 11/09/2026:** `main` publicada em **`f2d93c8`**. Depois disso, no
ramo e agora publicado: **perguntar escrevendo**. A tela **Perguntar** ganhou
uma caixa de texto livre em cima da lista — a lista continua ali, mas virou
sugestão, não limite. Pedido do dono, com estas palavras: *"o assistant não
pode ficar somente focado nessas perguntas, isso é só um norte"*. **Sem
migração.**

**Como ele responde — e por que são três finais, não dois.** A frase escrita é
comparada com as perguntas que o ERP sabe responder por código. Daí sai uma de
três coisas, e a diferença entre elas é o que evita número errado:

1. **Entendi** — responde, já com os filtros que deu para ler da frase. "insumos
   da categoria hidráulico" traz os 305 daquela categoria, não os 3.279 do
   catálogo inteiro.
2. **Qual delas?** — quando duas perguntas empatam no topo, ele devolve a
   pergunta em vez de escolher. Foi o dono quem ensinou isso, ao explicar que
   "quanto falta receber" tem quatro leituras diferentes e todas legítimas.
3. **Ainda não sei** — diz que não sabe, **guarda a pergunta** e sugere o que
   chegou perto. Nunca inventa consulta.

**A pergunta que ele não soube responder fica registrada** e aparece em
`/erp/api/perguntas/nao-entendidas` (ação `ver_uso_da_equipe`). É a lista do que
construir em seguida, escrita por quem usa o ERP — não por quem adivinha.

Essa camada **não encosta no banco**: ela só compara palavras. É isso que
permite que a rota dela peça apenas `ver_erp` sem mentir — quem responde de
fato é a rota do grupo, que exige a ação daquele grupo.

**Estado em 10/09/2026 (madrugada):** `main` publicada em **`76068fb`**, com a
tela **Perguntar** (as primeiras perguntas respondidas por código), o
**Trabalho no sistema** e o catálogo de perguntas. **Nenhuma delas tem
migração.** No ramo, ainda não publicada: a **régua do recebimento** — "quanto
falta receber" nas três leituras, com o grupo de contratos ganhando rota e
ação próprias.

⚠️ **Incidente de processo, 10/09/2026:** depois de uma publicação eu não
voltei para o ramo, e dois commits foram feitos direto na `main` local. O
`git push` do ramo respondeu sucesso porque empurrou o ramo — que não tinha
mudado —, então os commits ficaram parados, sem chegar a lugar nenhum. **Nada
foi publicado sem autorização** (o erro caiu para o lado seguro) e nada se
perdeu: os commits foram movidos para o ramo e a `main` local voltou a ser
exatamente a publicada. **A lição, para a próxima sessão: depois de juntar na
`main`, VOLTE PARA O RAMO antes de continuar** — e confira em qual ramo o
commit caiu, porque o push do ramo não acusa o erro.

**Estado anterior em 10/09/2026:** `main` publicada em **`668f8ae`**, com as
**oito alterações do plano de contas** e a **importação da base de 3.279
insumos** em Excel, com a marca de locável. **TRAZ A MIGRAÇÃO 058** (coluna
`redutora` em `categorias`) — o dono foi avisado para apertar "Aplicar
atualizações do banco" no mesmo momento. Suíte: **3.891 casos** com banco de
verdade, depois de trazer a `main` (que tinha andado com o Análise de SPs).
As duas seções logo abaixo explicam o que mudou de significado.

⚠️ **Depois desta publicação, na ordem, o dono precisa:**
1. **Aplicar atualizações do banco** (migração 058).
2. **Configurações › Plano financeiro › "Instalar plano padrão BWS"** — e LER a
   janela de pendências que aparece: ela diz quais contas saíram do plano mas
   têm lançamento e continuam ativas até ele remanejar.
3. **Suprimentos › Importações** — trazer o `Insumoss.xlsx`, marcando "criar as
   categorias de insumo".

**Ficou no ramo, para a próxima publicação (SEM migração):** o catálogo de
perguntas do assistente (`PERGUNTAS.md`) com a regra do `CLAUDE.md` que o
mantém vivo, e a tela **Trabalho no sistema** — primeira entrega do plano do
assistente de IA. Ver as duas seções logo abaixo.

**Estado em 10/09/2026 (noite):** `main` publicada em `fd55bd9`, com quatro
entregas: o **endereço no cadastro de obra**, o **lançamento visto de perto**
(seis pontos, dois deles defeito — a descrição que nunca virou multilinha e o
documento que não ficava guardado), o **catálogo de tipos que não tinha como
ser instalado**, e a **conta do plano que nascia sem grupo**. Trouxe junto a
`main` com as correções do Análise de SPs. **Sem migração nova** — a última
continua sendo a 057. Suíte: **3.712 casos** com banco de verdade. Nada
pendente no ramo.

⚠️ **Duas coisas para o dono apertar em produção, nesta ordem:**
1. **Arquivo › "Instalar o catálogo de tipos"** (cartão amarelo no topo) — sem
   isso o Arquivo continua travado.
2. **Configurações › Plano financeiro › "Pôr no grupo certo"** — para a conta
   que ele criou antes da correção voltar para Custos de obra.
3. E confirmar se as migrações **055, 056 e 057** já foram aplicadas.

**Estado anterior, em 10/09/2026 (fim da tarde):** `main` publicada em `da2b1b0`, com
três entregas: a denúncia de campo de anexo desconhecido na importação do
Pipefy, a **obra que nasce do documento** (com um lugar só para cadastrar obra)
e as **seis correções do primeiro uso de verdade** (filtro de obras, conta
bancária com Pix e lista de bancos, zerar obras, contas do operador, perfis
pré-configurados, arrastar documento no Arquivo). **Esta publicação NÃO tem
migração** — a última continua sendo a 057. Suíte: **3.671 casos** com banco de
verdade. Nada pendente no ramo `claude/oi-vjvrn8`.

⚠️ **Confirmar com o dono se as migrações 055, 056 e 057 já foram aplicadas**
pelo botão "Aplicar atualizações do banco" — foram pedidas na publicação
anterior e não houve confirmação.

**Estado anterior, em 10/09/2026 (manhã):** `main` publicada e **banco
atualizado até a migração 054** — o dono apertou "Aplicar atualizações do banco" no mesmo momento da
junção. Nesta publicação foram quatro entregas: as listas com "carregar mais"
(solicitações), a **tela de saúde do sistema** (054), a **ficha do título em
card** com o encadeamento entre telas, e a **leitura do documento por IA no
Arquivo**. Suíte: 2.170 casos sem banco e 1.330 com banco de verdade. **Nada
pendente no ramo `claude/oi-vjvrn8`.**

⚠️ **Duas coisas só se provam em produção e ainda não foram provadas:** a
leitura de documento pela IA no Arquivo (não há chave da OpenAI no ambiente de
desenvolvimento) e a busca do INCC no Banco Central (a saída de internet de lá
é filtrada). Se qualquer uma falhar, é configuração no Render, não código —
mas ninguém confirmou ainda que funcionam.

**Estado anterior, em 05/09/2026 (noite):** `main` com a autorização padrão-NEGAR, o
alcance por operador (029), o consumo de IA com teto (030), as travas de
concorrência (031), a permissão fina por pessoa (032) e o **módulo de
Suprimentos** (033 a 037). Publicado também o **botão de zerar o movimento por área** e a **reforma das
telas de cadastro de Suprimentos** (detalhada abaixo), mais a correção das
três telas que nunca funcionaram (ver Incidentes). Suíte: 2.097 casos com
banco de verdade. **Nada pendente no ramo.**

### Locações viram pergunta — e uma BRECHA DE ESCOPO aparece — 11/09/2026

Três perguntas novas dentro do grupo de Suprimentos: o que está locado e em
qual obra, qual locação já pedia decisão (aluguel que já pagou a compra,
devolução vencida, prazo estourado) e que aluguel venceu sem virar título.
Elas reusam `locacoes.listar`, que já calculava tudo isso — refazer a conta
seria inventar um segundo número sobre a mesma coisa.

#### ⚠️ A brecha, que é ANTERIOR a este trabalho

Ao escrever o teste de "quem não tem a obra não vê o contrato dela", ele
falhou. Investigando, apareceram **duas brechas na tela de Locações**:

1. **Contrato de locação não tem autor.** A listagem usava `obras_do_usuario`,
   que devolve `None` para quem enxerga por AUTORIA — e `None` ali significa
   "sem filtro de obra". Efeito: o **administrativo que só deveria ver o que
   ele mesmo lançou via TODOS os contratos de locação da empresa**.
2. **`painel_por_obra` não recebia usuário nenhum**, e a rota que o serve é
   aberta a todo operador (`ver_erp`). Efeito: **qualquer pessoa via quanto
   CADA obra da empresa tem de aluguel**, inclusive obras fora do alcance dela.

**O conserto ficou em `permissoes.py`, com nome próprio:**
`obras_de_registro_sem_autor`. A regra: *para registro sem autor, o único
recorte possível é a OBRA; quem não enxerga a base inteira vê só as obras
designadas a ele, e sem obra designada não vê nenhum* — que é o padrão NEGAR
do ERP, e não um efeito colateral de lista vazia.

Isso vale para a TELA e para a pergunta, porque as duas passam pela mesma
função. **Quem enxerga tudo continua enxergando tudo** — há teste para os dois
lados.

**A lição que fica:** `obras_do_usuario` devolve `None` com DOIS significados
("vê tudo" e "filtra por autoria, não por obra"). Isso é seguro em título, que
tem autor, e perigoso em qualquer registro que não tenha. Ao escrever escopo
para entidade nova, perguntar antes: **esta tabela tem autor?** Se não tem, é
`obras_de_registro_sem_autor` que se usa. Registrado também em `CONTEXTO.md` ›
Histórico de decisões, porque atravessa áreas.

Sem migração. Suíte: **4.044 casos** com banco de verdade.

### As perguntas de Suprimentos, e duas regras que valem para todas — 10/09/2026

Quatro perguntas novas sob `ver_suprimentos`: os insumos de uma categoria (o
dono pediu esta com estas palavras — *"me manda uma lista dos insumos
cadastrados na categoria tal"*), quanto já se pagou por um insumo, o que a
obra pediu e ainda não foi resolvido, e os insumos sem conta do plano.

**Duas naturezas convivem neste grupo, e confundi-las é o erro caro:** o
CATÁLOGO (insumos, categorias, preços) é cadastro da empresa e **não** se
recorta por obra — recortá-lo esconderia insumo de quem precisa cadastrar. Já
a FILA DE PEDIDOS é da obra, e passa pelo mesmo filtro por pessoa da tela de
Solicitações — não filtrá-la mostraria o pedido de uma obra ao administrativo
de outra.

Vieram junto **duas regras que agora valem para toda resposta do assistente**:

1. **Teto de linhas, com o número continuando verdadeiro.** A base tem 3.285
   insumos; devolver todos travaria o navegador. A resposta mostra 300 e diz
   quantas existem — **a conta é sempre feita sobre tudo**. O perigo seria o
   número passar a ser o do corte: aí a resposta mentiria, e há teste
   exigindo que não.
2. **A busca por texto ignora acento e maiúscula.** Ninguém digita
   "Hidráulico" com acento: escreve "hidra". A primeira versão comparava
   direto e respondia *"nenhum insumo nessa categoria"* sobre uma categoria
   com 305 itens — o pior tipo de resposta errada, porque **parece certa**.

Ensaio na base de demonstração: 3.285 insumos em 57 categorias, 8 sem conta do
plano, 55 itens de material pedidos e em aberto, e "hidraul" (sem acento)
achando 305 insumos.

Sem migração. Suíte: **4.036 casos** com banco de verdade.

### A régua do recebimento — 10/09/2026

O dono desfez ele mesmo a ambiguidade do "quanto falta receber", e mostrou que
ela tem quatro leituras, todas legítimas, todas etapas de uma mesma esteira:

```
CONTRATO (+aditivos)  →  MEDIDO  →  FATURADO (nota)  →  RECEBIDO
```

**A decisão que virou código:** em vez de escolher uma leitura e responder um
número — que estaria certo para uma e errado para as outras três —, a pergunta
mostra **a régua inteira**. Assim a leitura que ele queria já está na tela, e
ele não precisou ter acertado a pergunta. Vale como padrão: **mostrar as
leituras juntas costuma ser melhor que perguntar de volta**; perguntar fica
para quando a escolha mudar o trabalho, não só o número.

Três perguntas novas, no grupo `contratos`: *Quanto falta receber?*, *O que já
foi medido e ainda não virou nota?* e *O que já tem nota emitida e ainda não
entrou?*.

O quadro do contrato ganhou as **duas subtrações que faltavam**
(`vigente − recebido` e `medido − recebido`); as outras duas leituras já
existiam. E a pergunta **reusa o `quadro`** em vez de somar de novo — há teste
exigindo que o número da pergunta e o da tela batam **campo a campo**. Isso não
é zelo: já aconteceu neste mesmo arquivo, com o reajuste, de a lista e o quadro
mostrarem números diferentes sobre o mesmo contrato na mesma sessão.

**Grupo novo, rota e ação próprias.** `ver_contratos` é deliberadamente
estreita — o quadro mostra o contrato de ponta a ponta e não se recorta por
obra designada sem mentir no total. Por isso a rota é `/erp/api/perguntar/
contratos`, separada da do financeiro, e há teste provando que a rota larga do
financeiro **não** responde pergunta de contrato (senão a ação estreita seria
contornada).

Sem migração.

### O assistente começou a responder — sem IA nenhuma — 10/09/2026

Em Financeiro › **Perguntar**: uma lista de perguntas e, para cada uma, a
resposta calculada pelo sistema. **Nenhuma IA envolvida**, e isso é o desenho,
não uma etapa provisória.

O raciocínio, para não se perder: pergunta PREVISTA é respondida por função
escrita e testada — exata, instantânea e sem custar centavo; pergunta
imprevista é que precisaria de consulta inventada na hora, que acerta quase
sempre e **erra em silêncio** no resto. Quando a IA entrar, ela só vai escolher
QUAL destas funções chamar. **A conta é sempre do sistema.**

As cinco primeiras, todas do grupo financeiro:

| Pergunta | O que ela resolve |
|---|---|
| Como está o caixa dos próximos dias? | vencido, hoje e próximos 7 dias, nas três faixas de uma vez — número solto não diz se está sob controle |
| O que tem a pagar num período? | com obra opcional; conta pelo VENCIMENTO e diz isso na resposta |
| O que está vencido e não foi pago? | com os dias de atraso, o mais antigo primeiro |
| O que está parado esperando decisão, e de quem é a vez? | era o pedaço que faltava do relatório de trabalho: ele mostra o que fizeram, esta mostra o que está parado esperando |
| Quais títulos estão sem documento anexado? | o que trava a conferência do contador |

**Três regras valem para toda resposta**, e estão escritas no topo de
`core/perguntas/respostas.py`:

1. **Passa pelo mesmo escopo das telas.** Nenhuma consulta é escrita à mão:
   todas partem de `consulta_de_titulos(..., usuario=...)`, que aplica
   `aplicar_escopo`. Sem isso o assistente seria porta dos fundos para a base
   inteira. Há teste com banco de verdade provando que a SOMA, e não só a
   lista, fica dentro do escopo.
2. **Toda resposta diz de onde veio**, com a tela que reproduz o número.
3. **Pergunta com mais de uma leitura mostra qual foi usada** ("conta pelo
   vencimento e inclui o bloqueado"), em vez de escolher em silêncio.

**A rota é por GRUPO de pergunta**, não uma só que despacha tudo — é o que
permite cada grupo declarar a sua ação e a declaração continuar verdadeira. O
grupo `financeiro` vive sob `ver_erp` + escopo. Grupo novo (suprimentos,
contratos) ganha rota própria com a ação dele.

**Dois defeitos que só a tela mostrou**, e que os testes agora seguram:

- **A data chegava como TEXTO** ("2026-09-10") e a função comparava com
  `date` — estourava na primeira vez que alguém escolhesse um período. A
  conversão passou a ser do catálogo, que é quem conhece o tipo declarado, e
  assim protege todas as perguntas de uma vez.
- **A formatação do dinheiro corrompia a frase.** A troca de ponto por vírgula
  estava sendo aplicada à sentença inteira, e "a pagar de 01/09 a 31/12,
  somando" saía como "31/12. somando". Virou uma função só (`_reais`), com
  teste que procura o caractere intermediário da troca em toda frase.

Sem migração. Suíte: **3.996 casos** com banco de verdade.

### Trabalho no sistema: a trilha de auditoria virou relatório — 10/09/2026

Primeira entrega do plano do assistente, e a mais barata: **não foi preciso
coletar nada**. A tabela `eventos` é append-only (um gatilho no banco recusa
UPDATE e DELETE) e já registrava mais de 140 tipos de ação, com quem, quando,
em qual registro e o detalhe. Faltava só ler.

Em **Administração › Trabalho no sistema**:

- **Cada pessoa vê a própria semana** — primeira e última ação de cada dia,
  quantas ações, e o que fez separado por tipo de trabalho — e pode abrir o
  **passo a passo** de qualquer dia seu. É de todo operador de propósito: quem
  não consegue conferir o que a tela diz sobre ele não tem defesa.
- **Quem tem a ação nova `ver_uso_da_equipe`** (ADMIN e diretor financeiro) vê
  a equipe toda, uma linha por pessoa, e entra nos dias de cada um.

Três decisões que precisam sobreviver a uma reforma de tela:

1. **O dia é o do Ceará, não o do servidor.** O Render roda em UTC. Sem o fuso
   escrito na consulta (`America/Fortaleza`), trabalho das 22h cairia no dia
   seguinte e "começou às 8h" apareceria como 11h. Há teste com banco de
   verdade exigindo isso.
2. **Evento sem dono é do sistema.** `usuario_id` nulo é a fila de segundo
   plano trabalhando sozinha. Sai numa linha à parte — se entrasse na conta de
   alguém, a pessoa apareceria produzindo de madrugada.
3. **Repetição seguida vira uma linha só.** A primeira versão devolveu 76
   linhas de "criou insumo" por causa de um minuto de carga de planilha, e o
   dia inteiro ficava ilegível. Agora sai "insumo criado · 5×, das 10:00 às
   10:04".

⚠️ **E a ressalva, que está na tela E viaja junto com o dado (não só no HTML):**
isto **não é controle de jornada**. Quem passou a manhã lendo contrato, no
telefone com fornecedor ou na obra trabalhou e não gerou evento nenhum. Mede
ENTREGA e se houve movimento no dia. O dono confirmou que é para isso —
*"na verdade não é pra controlar a jornada não, é só pra entender"* — e decidiu
que a tela fica **à vista da equipe**, cada um vendo a própria produção.
**A equipe precisa ser avisada de que o sistema registra.**

Sem migração. O mapa de "entidade + ação → tipo de trabalho" vive em
`core/comum/uso.py`, e há teste que **varre o código atrás de toda ação
registrada** e falha se alguma não estiver classificada — assim funcionalidade
nova não nasce caindo em "Outros".

### Por que o assistente não nasce no WhatsApp — 10/09/2026

O dono desenhou o futuro do sistema numa conversa: *"eu poder fazer qualquer
pergunta ao sistema e, se houver dado daquela pergunta, que ele me retorne"* —
com áudio, com anexo, e podendo também AGIR (cadastrar insumo, lançar título),
sempre dentro da permissão da pessoa. E perguntou qual canal usar.

Ele mesmo desconfiou do WhatsApp, e a desconfiança está certa. Ficando
registrado o porquê, para não se discutir de novo:

- **Passa por terceiro.** Toda mensagem, todo documento e todo áudio passam
  pelos servidores da Meta. Aqui isso significa nota fiscal, folha e título —
  não é um detalhe.
- **A janela de 24 horas.** Fora de uma conversa que a PESSOA começou, só se
  pode mandar modelo de mensagem aprovado previamente. Serve para aviso; não
  serve para conversa livre iniciada pelo sistema.
- **Não tem tela.** Relatório em WhatsApp vira parede de texto ou PDF anexado.
  Sem tabela, sem linha clicável, sem card que expande, sem "ver de onde veio
  este número" — que é justamente a parte que faz o assistente ser confiável.
- **Identifica telefone, não pessoa.** Ligar telefone a operador dá para fazer,
  mas quem estiver com o aparelho está dentro do ERP. É superfície de ataque
  nova para resolver um problema que o login já resolve.

**Onde o WhatsApp ganha de verdade:** o pessoal da obra, que não abre o ERP, e
o AVISO (a metade que falta do `core/notificacoes.py` — o Telegram está pronto).
Por isso ele fica como porta secundária, para aviso e pergunta curta com link,
e não como canal principal.

**A decisão:** o assistente nasce DENTRO do ERP, em painel lateral, e o celular
é resolvido transformando o próprio ERP em PWA — o ícone na tela do telefone
que abre no navegador. Aplicativo nativo seria uma segunda base de código e uma
loja para não ganhar nada que o PWA não dê aqui.

**O risco que manda no desenho, e que precisa ser dito ao dono sempre:**
consulta gerada por IA sobre um banco grande acerta a maior parte das vezes e
erra **em silêncio** no resto. Um número errado com cara de certo é pior que
resposta nenhuma — e o dono não tem como conferir SQL. Daí as três regras:
catálogo de perguntas conhecidas respondido por código primeiro; "não sei"
explícito em vez de chute; e toda resposta com o caminho de volta para os
lançamentos que a formaram.

O plano em nove passos está em `ROTEIRO.md` › "O ASSISTENTE DE IA E O RELATÓRIO
DE TRABALHO".

### O plano de contas depois das oito alterações — 10/09/2026

O dono mandou um documento (`PLANO_CONTAS_alteracoes.md`) com oito assuntos, e
todos foram aplicados em `core/cadastros/plano_padrao.py`. Cada um mudou o
significado de alguma coisa, e é isso que precisa atravessar sessões:

1. **Devolução, estorno e reembolso saíram das receitas.** Estavam em 1.2 e
   inflavam a receita deixando o custo intacto — a margem saía errada dos dois
   lados. Viraram **3.5.01, 3.5.02 e 3.5.03**, no grupo de custos, marcadas
   como **REDUTORAS**: entram no relatório com **sinal negativo**. R$ 10.000 de
   compra e R$ 500 de devolução fecham R$ 9.500 de custo, com as duas linhas
   visíveis no analítico. O lançamento original NÃO é estornado. A **1.2.04
   (multas e indenizações recebidas) continua receita** — ali não houve gasto
   nosso.
2. **A retenção conjunta CSRF/PCC (2.1.06) deixou de existir.** Juntava PIS,
   COFINS e CSLL, com alíquotas e bases diferentes. A guia (DARF 5952) agora é
   **rateada** entre 2.1.04 (PIS), 2.1.05 (COFINS) e 2.2.02 (CSLL), e as três
   descrições dizem isso.
3. **Um tributo, uma conta, aplicado até o fim.** A CSLL retida virou a mesma
   2.2.02 da CSLL apurada — é o mesmo tributo em dois momentos. Idem IRPJ.
4. **A 9.4.03 (principal de parcelamento tributário) foi eliminada.** O
   principal vai para a conta do próprio tributo, no grupo 2; os juros, em
   2.3.02.
5. **O grupo 8 (aquisição de bens) virou RESULTADO.** Razão operacional que
   prevalece sobre a contábil: uma betoneira comprada para obra em parceria
   precisa aparecer no custo daquela obra, senão não há como cobrar a parte do
   parceiro. O rateio obrigatório resolve. A depreciação fica com a
   contabilidade externa. **Com isso o relatório de desembolso por obra deixou
   de ser necessário** — foi o próprio dono quem disse. No relatório, o grupo 8
   passou a entrar na soma das despesas (`relatorios.dre_gerencial`); sem isso
   ele apareceria na lista e sumiria do resultado do período.
6. **Nomenclatura:** 5.1.03 virou "Internet, telefonia e **sistemas**"; 5.1.05
   perdeu o "copa" e virou "Limpeza da sede".
7. **Descrições em toda conta com risco de confusão**, dizendo *quando usar* e
   *com o que não confundir*. Elas aparecem na hora de lançar e são o que
   impede o plano de apodrecer. Todo o grupo 3.1 ganhou descrição, e 3.1.99 e
   5.3.99 dizem, com todas as letras, que são último recurso.
8. **Renomeadas para os nomes da planilha da BWS:** 5.3.01 "Material de
   Escritório", 5.3.03 "Manutenção (Veículos e Máquinas)", 5.3.04 "Manutenção
   (Ferramentas e Equipamentos)", 8.1.01 "Aquisição de Veículos, Máquinas e
   Equipamentos", 3.3.02 e 3.3.03 com as maiúsculas da planilha.
   **Conta nova: 3.3.06 "Locação de Equipamentos"** — a única que a planilha de
   insumos trouxe e o plano não tinha. Ela absorveu a antiga 3.3.05 ("Locação
   de andaimes, escoramentos e formas"), que era um subconjunto dela.

O plano ficou com **138 contas**.

#### O CRITÉRIO DE VALOR que virou decisão nossa, e pode ser mudado

O documento mandou escrever um critério que separe **3.1.19 Ferramentas**
(custo da obra) de **8.1.04 Ferramentas e equipamentos duráveis**
(patrimônio), mas não disse qual. Ficou **R$ 1.200,00 por unidade OU vida útil
menor que um ano** — o critério fiscal de bem de pequeno valor. **É decisão do
dono e ele pode mudar:** o número está em `LIMITE_FERRAMENTA`, no topo do
`plano_padrao.py`, e muda os dois textos de uma vez.

#### A regra que protege o histórico

Instalar o plano padrão **não apaga conta com movimento**. A rotina de
aposentadoria (`_aposentar`) desativa só o que nunca foi usado — e aponta a
sucessora em `substituida_por_id`. Conta com lançamento **continua ativa** e sai
no relatório em `pendentes_de_migracao`, com a contagem e o motivo; a tela de
Configurações mostra isso numa janela própria, porque é a única coisa daquela
tela que exige decisão do dono. O remanejamento é feito pelo botão "Substituir"
da própria conta, que leva os títulos junto.

Duas contas **nunca** são aposentadas sozinhas, porque não têm destino único: a
**2.1.06** (o valor se reparte entre três tributos) e a **9.4.03** (o destino
depende de qual tributo foi parcelado).

⚠️ **Não foi possível conferir os lançamentos da produção**: não há
`DATABASE_URL` no ambiente de desenvolvimento, e não deveria haver. A
conferência acontece sozinha no momento em que o dono apertar "Instalar plano
padrão BWS" — a janela de pendências é que vai dizer o que tem movimento.

#### O que o de-para do Omie ganhou junto

O de-para (`core/cadastros/depara.py`) traduz o plano velho, que chega nos
cards do Pipefy. Além de acompanhar as contas que mudaram de código, sete
traduções **erradas desde 07/09** foram corrigidas: argamassa, estrutura
metálica, cabeamento, gás, granito, serralheria e vidro ainda apontavam para as
contas de antes de as seis contas novas nascerem. Há teste exigindo que nenhuma
tradução aponte para conta extinta.

### A base de 3.279 insumos — 10/09/2026

O dono mandou `Insumoss.xlsx` com a base completa: **3.279 insumos**, **57
categorias de suprimento**, **42 contas do plano** e uma coluna
**Subcategoria** que diz "Locação" em 54 itens.

- **O importador passou a ler Excel (.xlsx) direto** (`planilhas.ler_tabela`).
  O formato é reconhecido pelo **conteúdo**, não pela extensão, e vale a
  primeira aba. Nenhuma biblioteca nova: `openpyxl` já era dependência do
  serviço. Vale para insumos e para fornecedores.
- **"Subcategoria = Locação" liga a marca `locavel`**, que é o que decide quais
  insumos aparecem na tela de Locações — *"pra não ter que aparecer por exemplo
  cimento, que não se loca cimento"*. A marca só é **ligada** pela planilha,
  **nunca desligada**: quem marcou um item à mão na tela não perde a marcação
  porque a planilha veio sem ela.
- **Apelidos de conta** (`APELIDOS`, em `plano_padrao.py`): a planilha escreve
  "Manutenção (Veículos e Máquinas)" e o plano já escreveu "Manutenção de
  veículos e máquinas". Sem isso o insumo entraria sem conta do plano, em
  silêncio. **Nome antigo de conta renomeada entra ali e não se apaga** —
  planilha velha continua sendo importada anos depois.
- O relatório da carga passou a dizer **quantos foram marcados como locáveis** e
  **o nome das contas do plano que não existem** ("2 insumos sem conta" não diz
  o que fazer; o nome, sim).
- **Defeito corrigido de passagem:** a criação de categoria de insumo na carga
  (entregue horas antes, no mesmo dia) nascia **sem código**, e
  `insumo_categorias.codigo` é `NOT NULL`. A carga teria morrido na primeira
  categoria nova em produção — o dublê dos testes não checa restrição de banco
  e não acusou.

**Ensaio com banco de verdade** (cópia do banco de demonstração, com todas as
migrações aplicadas): 3.279 linhas lidas em 2,9 s, **3.251 insumos novos**, 28
atualizados, **51 categorias de insumo criadas**, **54 marcados como locáveis**,
**0 recusados**. Todas as 42 contas do plano foram encontradas.

⚠️ **Duas linhas da planilha vêm sem conta do plano** e entram assim: "Barra
Tirante Roscado Galvanizado 1/4 x 3m" e "Espaçador BE 8". Basta preencher a
coluna na planilha e rodar a carga de novo — rodar duas vezes não duplica.

### A reforma das telas de cadastro (05/09/2026, noite)

O dono abriu Suprimentos pela primeira vez e a tela de Cadastros não serviu.
A reclamação principal **não era de gosto, era um defeito**: não havia como
cadastrar categoria de insumo pelo sistema — e sem categoria não se cadastra
insumo, sem insumo não se pede material. O módulo inteiro estava intransitável
e nada acusava isso.

O que mudou:

| Antes | Agora |
|---|---|
| uma tela "Cadastros" com carga de CSV, condições, unidades, categorias e pedidos de insumo empilhados | quatro sub-telas: **Insumos**, **Fornecedores**, **Categorias/unidades/pagamento** e **Importações** |
| categoria de insumo só existia se viesse de importação | cadastra, renomeia e desativa pela tela |
| insumo só nascia por "pedir → decidir" | quem administra cadastra direto; o pedido continua para quem está na obra |
| a conta do plano oferecia o plano inteiro, receita incluída | só contas de despesa e material, em lista com busca |
| listas longas em caixinha de rolagem | busca em toda lista longa (insumo, conta, fornecedor, categoria) |
| filtros no topo, diferente do resto do ERP | filtros na **barra da esquerda**, como Títulos e Obras |
| sem visão de gestão | telas de insumos e fornecedores tipo planilha: filtro, busca, ordenação por coluna, edição na própria célula, KPIs e exportação do que está na tela |
| a cotação só nascia na tela de Cotações | seleciona-se os itens na tela de **Solicitações** e a cotação nasce dali, já sugerindo quem vende aquelas categorias |
| Configurações com oito blocos empilhados | uma seção por vez, com faixa de navegação (o endereço guarda a seção) |
| caixas de escolha longas em todo o ERP | qualquer `<select>` com mais de 12 opções ganha campo de filtro sozinho, inclusive dentro de janelas — quem não quiser marca `data-sem-busca` |
| quantidade "1.000" para UMA unidade | `quantidadeBR` mostra a casa decimal só quando ela existe |

Também novo: **dados de exemplo** (Importações › Dados de exemplo). Traz dez
categorias, 28 insumos, cinco fornecedores, duas condições e cinco
solicitações, e remove exatamente o que trouxe. **Os insumos, as categorias e
as solicitações são os DE VERDADE**, lidos das planilhas "Cadastro de Insumos"
(aba Cadastrar) e "Solicitação de Suprimentos" (aba Pedidos) — com o material,
a especificação, a quantidade e a obra como foram pedidos. Só os fornecedores
são fictícios, com "EXEMPLO" no nome: usar os reais faria a remoção apagar, um
dia, um cadastro que a importação tornou real. A tradução do plano financeiro
antigo (nome) para o plano do ERP (código) está em `exemplo.PLANO_DA_PLANILHA`
e **precisa da conferência do dono** — errar ali joga a compra na conta de
custo errada.
Os ids do que foi criado ficam guardados em `parametros` — a remoção não usa
heurística de nome, que erraria no dia em que alguém cadastrar "Cimento CP-II"
de verdade. Se algum insumo de exemplo já tiver entrado num pedido de verdade,
a remoção é recusada **inteira**.

Ação nova de permissão: `administrar_fornecedores` (cadastrar e corrigir
fornecedor pela tela de Suprimentos). Como toda ação, pode ser dada ou tirada
pessoa a pessoa no cadastro do operador.

### Empresa (mais de um CNPJ) e o disparo da cotação — 06/09/2026

No ramo `claude/oi-vjvrn8`, **com migração 038**, ainda não publicado.

O dono avisou que a BWS vai operar com mais de um CNPJ, e que a obra tem de
dizer por qual empresa ela corre. Três coisas passam a depender disso: de qual
e-mail a cotação sai, qual logo vai no relatório e, amanhã, qual CNPJ fatura.

| O que entrou | Onde |
|---|---|
| Cadastro de **empresa**: razão social, CNPJ, inscrições, endereço, telefone, e-mail, site e **logo** | Administração › Empresas |
| **Obra ligada à empresa** — e a lista das obras que ainda não têm, na barra da esquerda, para acertar clicando | idem |
| **Conta de e-mail por empresa** (servidor, porta, usuário, senha, segurança, remetente, responder-para) e o **botão de teste** que prova que funciona | idem, aba "Conta de e-mail" |
| **Disparar a cotação**: manda a lista de itens para os fornecedores do mapa, pela conta da empresa da obra | Suprimentos › Cotações |
| **Registro de cada envio**: para quem, quando, por quem, o texto exato e o resultado | tabela `envios_email`; a coluna de cada fornecedor no mapa mostra "enviada" ou o motivo de não ter saído |

Decisões, com o motivo:

- **SMTP da própria empresa, não um serviço de envio.** Porque o fornecedor
  RESPONDE: saindo de compras@ da empresa, a conversa continua onde ela já
  acontece. O custo é que o SMTP conta menos — ver o parágrafo seguinte.
- **"Enviado" quer dizer que o servidor de saída aceitou.** Não quer dizer
  entregue, e muito menos lido. Está escrito assim na tela. Certeza de entrega
  exige serviço de envio com retorno (aviso de entregue/rejeitado), que é
  outra decisão e outro custo — fica anotado como pendência.
- **A senha vai cifrada** (`core/comum/segredos.py`), com a chave em
  `ERP_CHAVE_SEGREDOS` na Environment do Render. **Sem a chave, gravar a senha
  é recusado** com o recado do que falta; o resto do cadastro salva normal.
  Trocar a chave invalida as senhas guardadas — é redigitar.
- **Cotação com obras de empresas diferentes faz o sistema PERGUNTAR**, nunca
  sortear: por qual CNPJ a compra corre é decisão do comprador.
- **Cada fornecedor recebe só a lista de itens, nunca o mapa** — mandar o mapa
  seria entregar ao fornecedor A o preço do fornecedor B.
- **Um fornecedor fora do ar não derruba os outros**: cada um é um envio e um
  registro, e quem falhou fica com o motivo escrito e o botão de reenviar.

⚠️ **A migração 038 acrescenta uma coluna à tabela `obras`.** Enquanto o botão
"Aplicar atualizações do banco" não for apertado, TODA tela que carrega obra
quebra — e obra é carregada em quase tudo. Juntar este ramo e apertar o botão
têm de acontecer no mesmo momento, com o dono na frente do computador.

### Mapa em formato de planilha, unidade destravada e correção do pedido — 06/09/2026

No ramo `claude/oi-vjvrn8`, junto com a empresa/CNPJ e a migração 038. **Sem
migração nova** — nada aqui exige apertar o botão do banco.

O dono viu o mapa de cotação e apontou quatro coisas. As quatro estão feitas:

**1. O mapa ficou parecido com a planilha.** As informações estavam
"espatifadas" e o mapa crescia demais. Agora é tabela densa: letra menor,
linhas zebradas, a coluna do insumo acompanha a rolagem lateral e o cabeçalho
de cada fornecedor cabe em três linhas curtas. Os mesmos 28 itens que ocupavam
1.900 pixels de altura ocupam 1.120 — cabe numa tela.

**2. A situação de cada insumo aparece ao lado dele, colorida.** Quem abre um
mapa de duas semanas atrás vê, sem sair da tela, o que já virou pedido, o que
já chegou e o que ainda está em cotação. Acima da tabela há a contagem por
situação. As 15 situações são exatamente as da planilha "Registro de
Suprimentos" — foram conferidas uma a uma.

**As cores são as da planilha** — resolvido em 06/09/2026, ver a seção
seguinte.

**3. A unidade de medida deixou de ser trava do insumo.** O motivo dele:
cerâmica normalmente se compra por metro quadrado, mas um dia vem por caixa;
cimento normalmente é saco, mas um dia é bag. Agora a unidade do cadastro é
só **sugestão** ("unidade usual") — quem faz o pedido escolhe a unidade
daquele pedido, e "sem unidade usual" deixou de contar como pendência. Quem
pede continua vendo a sugestão preenchida sozinha ao escolher o insumo.

Confirmado com ele o modelo: **cadastro genérico + especificação em texto
livre** ("cimento" no catálogo, "CP-II 50kg cinza" na especificação). Evita
agigantar a base de insumos com subcategoria para cada variação.

**4. O comprador corrige o pedido da obra — com motivo obrigatório.** A obra
pede em saco o que só vem em bag, escreve o material errado, confunde um insumo
com o vizinho. Antes isso voltava por telefone e o pedido ficava parado. Agora
há um botão "corrigir" na lista de Solicitações e um lápis na linha do próprio
mapa: dá para trocar insumo, especificação, quantidade, unidade e obra.

Decisões, com o motivo:

- **O motivo é obrigatório.** Correção sem assinatura vira "eu não pedi isso"
  duas semanas depois. Fica gravado o que era, o que passou a ser, quem mudou
  e quando — na trilha de auditoria, não num registro paralelo que possa
  divergir. A linha ganha a marca "corrigido N×"; clicando, vê-se o histórico.
- **Depois que o pedido de compra sai, corrigir aqui é RECUSADO.** O
  fornecedor recebeu uma coisa; o sistema não pode passar a dizer outra. Vale
  também para item com recebimento já lançado e para item preso a um pedido em
  pé. A tela não oferece o botão nesses casos, e há teste exigindo que a tela e
  o servidor concordem sempre.
- **Trocar o material ou a unidade APAGA os preços já digitados naquela linha
  do mapa aberto**, avisando na tela. Eram preços de outra coisa; deixá-los ali
  fecharia a compra pelo preço errado. Os valores apagados ficam no registro da
  correção. Mapa já fechado é histórico e não é tocado.
- **Corrigir só a especificação não apaga preço** — ajustar a grafia não muda o
  que está sendo comprado.

**Sobre o menor preço**: já funcionava e continua — a célula do menor preço da
linha fica verde, e o rodapé diz qual fornecedor sai melhor no total (com
frete, desconto e acréscimo dentro).

### O documento que o fornecedor recebe — 06/09/2026

Ramo `claude/oi-vjvrn8`, sem migração nova.

O dono perguntou pela ESPECIFICAÇÃO no documento do fornecedor ("o mesmo nome
de insumo com um detalhe diferente já é outra coisa"), pediu para ver como o
documento está, e listou o que ele tem de levar: itens e quantidades, o local
da entrega e a forma/condição de pagamento acertada, "pra firmar a compra".

São DOIS documentos diferentes, e agora os dois saem por e-mail pela conta da
empresa da obra:

| | Cotação | Pedido de compra |
|---|---|---|
| Para quê | pedir preço | FIRMAR a compra |
| Itens com **especificação** | sim (já tinha) | sim (já tinha) |
| Quantidade e unidade | sim | sim |
| **Endereço de entrega**, por obra | **passou a ter** | sim |
| Preço unitário, frete, desconto, TOTAL | **nunca** | **passou a ter** |
| Condição de pagamento | pede que o fornecedor informe | a que foi acertada |
| Prazo | pede retorno até tal dia | precisamos em obra até tal dia |
| CNPJ e endereço da empresa | sim | sim |

Decisões, com o motivo:

- **O endereço vai na cotação** porque o frete depende da distância: pedir
  preço sem dizer onde entregar é receber um preço que muda depois. Itens de
  obras diferentes saem em blocos separados, e a numeração NÃO reinicia (o
  fornecedor cita o número do item na proposta).
- **Obra sem endereço cadastrado diz "Endereço não informado"** em vez de sair
  em branco — em branco, o motorista descobre no caminho.
- **O preço vai no pedido** e não vai na cotação. No pedido é o que impede a
  discussão de nota com valor diferente do combinado; na cotação seria
  entregar ao fornecedor A o preço do fornecedor B.
- **Só sai pedido AUTORIZADO.** Mandar um pedido que ainda está na fila é
  comprar sem alçada: o fornecedor entrega e a conta chega. A tela mostra o
  documento mesmo assim, mas o botão fica desligado com o motivo escrito.
- **O CNPJ sai pontuado** (71.000.001/0001-84). O fornecedor confere esse
  número contra o cadastro dele antes de faturar.
- **Cada envio fica registrado** com o texto exato, como o da cotação — e vale
  a mesma ressalva: "enviado" quer dizer que o servidor de saída aceitou.

A tela de Pedidos deixou de mostrar um texto para copiar e colar: agora mostra
o documento como ele vai sair, diz de qual e-mail sai e para quem, e manda.

### As cores vieram da planilha — 06/09/2026

Estavam na **formatação condicional da coluna de status**, não numa legenda:
"Registro de Suprimentos", aba **Insumos**, coluna **L**, uma regra por status.
Foram lidas do arquivo, não escolhidas.

Como foram lidas, para quem precisar repetir: a planilha principal (1,9 MB) é
grande demais para o Google exportar pelo conector. A cópia **"Registro de
Suprimentos (Natan)"** exporta, carrega a mesma formatação, e foi de lá que
saíram. Baixada como `.xlsx` e lida com `openpyxl`
(`ws.conditional_formatting`) — o texto puro do Google **não** traz cor de
célula, e foi por isso que a primeira tentativa falhou.

| Situação | Fundo | Letra |
|---|---|---|
| SOLICITAÇÃO | `#E06666` vermelho | preta |
| SALA TÉCNICA | `#999999` cinza | preta |
| COTAÇÃO | `#F1C232` ouro | preta |
| ANÁL. PROPOSTAS | `#FFE599` amarelo claro | preta |
| **AUTORIZAÇÃO** | `#FFD966` | preta |
| PEDIDO EMITIDO | `#FDFD17` amarelo forte | preta |
| ALMOXARIFADO | `#F4CCCC` rosa claro | preta |
| AGUARD. COLETA | `#CFE2F3` azul claro | preta |
| AGUARD. ENTREGA | `#6FA8DC` azul médio | preta |
| EM TRÂNSITO | `#0B5394` azul escuro | branca |
| ENTREGUE | `#073763` azul marinho | branca |
| RECEBIDO | `#6AA84F` verde | preta |
| PENDÊNCIA | `#674EA7` roxo | branca |
| CANCELADO | sem cor (a linha fica branca) | cinza, riscado |
| SUSPENSO | `#434343` cinza escuro | branca |

⚠️ **AUTORIZAÇÃO é a única inventada**: a cópia de onde as cores saíram tem 14
status e não tem esse. Ficou num amarelo entre os dois vizinhos dela no fluxo.
**Confirmar com o dono.**

Duas escolhas nossas, ditas às claras: a **letra branca** nos quatro fundos
escuros (preta ali não se lê), e **CANCELADO riscado** — a planilha deixa a
linha inteira branca, o que não cabe numa etiqueta pequena.

A cor passou a aparecer também na **lista de Solicitações** e no **filtro de
situação** da esquerda, e não só no mapa: é onde a equipe procura pelo estado
do item.

### Locações mudou de lugar, e a tela de Solicitações estava morta — 06/09/2026

Ramo `claude/oi-vjvrn8`, sem migração nova.

**Locação de equipamento saiu do Financeiro e foi para Suprimentos.** O motivo,
nas palavras do dono: quem demanda a locação é a obra, e quem atende é
suprimentos — que resolve a mesma necessidade de três formas, remanejando o que
já existe, comprando ou **locando**. O endereço antigo (`/erp/locacoes`)
continua respondendo e redireciona, porque há link salvo e favorito.

**A obrigação de pagar continua sendo do financeiro**, e agora os dois lados se
enxergam:

- o **título** ganhou um bloco "de onde veio": contrato, locadora, obra,
  competência, valor previsto — e o botão "Abrir o contrato em Suprimentos",
  que abre a ficha direto (`?contrato=N`);
- a **parcela do contrato**, depois de lançada, mostra "ver o título ›" e abre
  a ficha do título direto (`?titulo=N`).

Sem isso, a conta de aluguel que chega todo mês é uma despesa órfã: quem
confere não sabe de qual contrato é nem se o valor bate com o que está em obra.

**Defeito corrigido no caminho**: o botão "Lançar título" da locação sempre
falhava quando não havia boleto. O financeiro exige conta HOMOLOGADA escolhida
(dados bancários vivem no cadastro, nunca no lançamento) e o modal nunca
perguntava a conta. Agora o modal oferece as contas homologadas da locadora, e
recusa na tela — dizendo o que fazer — quando não há nenhuma.

### A tela de Solicitações do financeiro estava quebrada — 06/09/2026

⚠️ **Achado grave, e por acaso.** `Financeiro › Solicitações` — a tela central
de contas a pagar — não carregava: mostrava "Não foi possível carregar" e uma
lista vazia. Duas causas somadas, as duas no JavaScript da tela:

1. o estado dos filtros não tinha o conjunto `conta`, e `montarFiltros()` lia
   `F.conta.has(...)`;
2. o painel de filtro `opcoes-conta` **nunca foi escrito no HTML**, e o código
   fazia `els("opcoes-conta").innerHTML = ...`.

Os dois estouravam **dentro de um `try`**, então o `catch` engolia: nada no
console, nenhum erro de servidor, nenhum teste falhando. O filtro também
apontava para um campo `conta_obra` que a API nunca mandou — o certo é
`categoria`. Ficou corrigido e o filtro "Conta do plano" passou a existir de
verdade.

**A brecha de teste foi fechada**: `tests/test_telas_javascript.py` ganhou
`test_a_tela_nao_procura_elemento_que_nao_existe` — todo id pedido por
`els("x")` tem de aparecer como `id="x"` em algum lugar da página. Foi provado
que o teste falha com o defeito de volta e passa sem ele. É a terceira vez que
um defeito só de tela passa por todos os testes; esta classe agora tem guarda.

**Varredura**: as 26 telas do ERP foram abertas num navegador de verdade, uma a
uma, conferindo aviso de erro e erro de JavaScript. Todas carregam.

### Exportar em Excel e PDF, em toda tela — 06/09/2026

Ramo `claude/oi-vjvrn8`, sem migração nova. Sem dependência nova: `openpyxl` e
`fpdf2` já estavam no serviço.

Antes: **duas** telas do ERP inteiro exportavam, e só em CSV. Agora **doze**
telas de lista têm os botões **Excel** e **PDF**, e a próxima tela que alguém
escrever ganha os dois com uma linha.

**Como funciona, e por que assim:** o exportador **lê a tabela já desenhada na
tela**, em vez de cada tela montar a lista de novo. Assim o arquivo não pode
divergir do que a pessoa está vendo — mesmo filtro, mesma ordem, mesmas linhas,
por construção. Ficam de fora a coluna da caixinha de seleção, as colunas
marcadas `sem-exportar`, e botões/listas dentro das células ("mover para…" é
comando, não conteúdo).

Decisões, com o motivo:

- **Os filtros ligados saem impressos no cabeçalho** do arquivo, junto com
  quem exportou e quando. Relatório sem a origem é número sem procedência:
  três meses depois ninguém sabe se aquilo era de uma obra ou de todas.
- **Coluna alinhada à direita vira NÚMERO de verdade** na planilha (é a
  convenção que o ERP já usa). Texto que parece número não soma, não ordena e
  não vira tabela dinâmica — é a reclamação nº 1 de quem recebe arquivo de
  sistema.
- **"Sem valor" continua vazio, nunca zero.** Em compras, "sem preço" e
  "preço zero" são coisas diferentes.
- **O PDF deita sozinho a partir de seis colunas** — pedido do dono olhando o
  mapa de cotação com muitos fornecedores. Dá para forçar em pé ou deitado.
- **O PDF corta em 3.000 linhas e DIZ que cortou**, mandando para o Excel.
  Um PDF de vinte mil linhas ninguém abre, e a instância tem 2 GB dividida com
  outros treze módulos.

Duas armadilhas que custaram tempo e ficaram registradas no código:

1. **`fpdf2` deixa o cursor à direita depois de `multi_cell`** — o subtítulo
   saía cortado na margem e o resto do cabeçalho sumia. Resolve com
   `new_x="LMARGIN", new_y="NEXT"` em toda chamada.
2. **`"1.000"` virava 1, não mil.** Só-ponto é ambíguo. A regra passou a ser a
   MESMA da tela (`paraNumero`, em `erp_base.html`): ponto só separa milhar
   quando sobram exatamente três dígitos depois dele. Tem de ser a mesma regra
   dos dois lados, senão o arquivo sai diferente da tela.

**Telas com exportação hoje**: Solicitações (suprimentos e financeiro), Banco
de preços, Pedidos, Locações, Insumos, Fornecedores, Colaboradores, Obras,
Despesas de colaborador, Empreitas e Receber.

**Ainda não exportam**: o mapa de cotação (vai junto com os quatro relatórios
do mapa), Conciliação, Pagamentos, Confirmar e Prestação de contas.

Verificado baixando os arquivos de verdade num navegador, tela por tela, e
abrindo o `.xlsx` e o `.pdf` produzidos. 21 testes novos.

### PUBLICADO NA MAIN EM 06/09/2026 — e as migrações foram aplicadas

O dono autorizou, confirmou que não havia carga do painel nem sincronização do
Análise de SPs rodando, juntou-se na `main`, e ele apertou "Aplicar
atualizações do banco" logo depois da subida. Ele confirmou: **rodou tudo
certo**. Então, em produção agora:

- migrações **029 a 038** aplicadas (inclusive a 038, que acrescenta a coluna
  de empresa em `obras`);
- empresa por CNPJ, conta de e-mail por empresa, disparo da cotação;
- os dois documentos do fornecedor (cotação e pedido de compra);
- mapa em formato de planilha, com as cores da planilha do dono;
- unidade destravada e a correção do item pelo comprador;
- Locações dentro de Suprimentos, ligada ao financeiro nos dois sentidos;
- exportação em Excel e PDF em doze telas;
- **a tela Financeiro › Solicitações, que estava morta, voltou a funcionar.**

**Ainda não conferido pelo dono na base real** — a lista sugerida a ele foi:
Financeiro › Solicitações (a que estava quebrada), Suprimentos › Cotações (as
cores), Administração › Empresas (cadastrar a BWS) e os botões Excel/PDF em
qualquer lista.

### Os quatro relatórios do mapa, e o mapa em PDF — 06/09/2026

Ramo `claude/oi-vjvrn8`, sem migração nova. **Publicado? NÃO** — este é o
primeiro trabalho depois da publicação da noite.

São os mesmos quatro das abas **R2 a R5** da planilha "Relatório Mapa de
Cotação", que a equipe já usa para decidir a compra. Ficam no botão
"Relatórios do mapa", dentro da tela de Cotações, em quatro abas:

| Aba | Pergunta que responde |
|---|---|
| **Por item** | de quem compro cada coisa pelo menor preço? |
| **Por fornecedor** | então o que compro de cada um? — é a lista de compra |
| **Comprando tudo de um** | e se eu fechar tudo com este aqui? |
| **Comparativo** | quem sai melhor no total, com frete e desconto? |

Decisões, com o motivo:

- **Os quatro saem do MESMO mapa** (`montar_mapa`). Se cada um refizesse a
  conta, um dia dois deles dariam números diferentes para a mesma cotação — e
  aí nenhum serviria para decidir. Há teste exigindo que "por item" e "por
  fornecedor" somem igual.
- **Cada relatório diz o que NÃO está na conta.** O de menor preço avisa que o
  frete de cada fornecedor não está somado; o comparativo avisa que quem cotou
  menos itens aparece com total menor por isso, e não por ser mais barato.
  Número sem essa ressalva engana quem decide.
- **Item que ninguém cotou continua aparecendo**, marcado "não cotado".
  Sumir com ele faria o comprador esquecer de cotá-lo.
- **"Comprando tudo de um" troca de fornecedor sem sair da tela** — é
  comparando "tudo do A" com "tudo do B" que se decide — e avisa quantos itens
  aquele fornecedor deixaria de fora.
- **O mapa inteiro em PDF sai deitado** quando há mais de dois fornecedores.

Três defeitos corrigidos no caminho, os três de formatação — e os três do tipo
que ninguém percebe porque não dá erro:

1. **`numero()` recebia texto e devolvia o texto cru.** A API manda valor como
   string ("38.5000", "945.00"), e `"38.5000".toLocaleString()` devolve a
   própria string. Agora passa por `paraNumero` antes. **Isso conserta toda
   tela do ERP que formatava valor vindo da API.**
2. **No PDF, o cabeçalho não era cortado na largura da coluna** — os nomes dos
   fornecedores se sobrepunham e ficavam ilegíveis. Passou a usar o mesmo
   corte do corpo, e o cabeçalho conta pela metade no cálculo da largura, para
   um nome comprido não roubar espaço de coluna com conteúdo.
3. **Os relatórios saíam com ponto decimal e quatro casas.** Agora saem em
   português (`_dinheiro_br`, `_quantidade_br`), porque vão para o papel.

Verificado: 2.286 testes (33 novos), as quatro abas percorridas num navegador,
o comparativo e o mapa baixados em PDF e abertos, e as 26 telas varridas de
novo — todas carregam.

### Conferência mensal dos equipamentos locados — 07/09/2026

**O problema, nas palavras do dono:** "muitas vezes eles são locados e deixam
de ser utilizados, não são devolvidos". O aluguel corre, ninguém devolve, e
meses depois já se pagou mais do que custaria comprar.

O ERP **já gritava isso** — o alerta "10 meses locado, o aluguel já paga a
compra" existe desde o começo. O que faltava era **alguém ser obrigado a
responder**. É só isso que esta entrega acrescenta, e é por isso que ela é
pequena: uma pergunta por mês, com nome de quem responde.

**Como ficou.** Todo mês abre uma conferência por contrato ativo. Quem
responde é o **administrativo da obra** (se a obra não tiver um, cai no
responsável do contrato). Para cada equipamento: está na obra? está sendo
usado? **onde está e para quê?** e **quando volta**. Marcar "devolver" ou
"remanejar" **faz a movimentação de verdade** no contrato — conferência que
registra intenção e não faz nada é papel, e papel não devolve equipamento.

**A previsão de devolução nasce na contratação**, por equipamento, não por
contrato: a betoneira fica a obra toda, as escoras eram para três semanas — e
é a escora que se esquece na obra. Vencido o prazo, o contrato passa a
mostrar, com o valor: "devolução prevista para 18/08/2026, 20 dias atrás —
cerca de R$ 576,00 de aluguel depois do combinado".

**Quatro decisões, todas do dono, escritas para ninguém desfazer sem saber:**

1. **Mensal**, e quem responde é o administrativo da obra.
2. **Sem foto.** Sem etiqueta no equipamento a foto prova pouco (metadado se
   falsifica e o WhatsApp apaga o que existe) e daria trabalho a todo mundo
   todo mês. O dono recusou etiqueta e foto.
3. **A conferência NÃO bloqueia o pagamento** do aluguel — bloquear trocaria
   equipamento esquecido por multa e briga com a locadora. Ela vira pendência
   e **avisa quem vai lançar a parcela**: "a conferência de 09/2026 está
   aberta com Fulano e ainda não foi respondida", junto do número do título.
4. Passados **10 dias** do fim do mês, a pendência deixa de ser lembrete e
   entra na lista de cobrança — é a base do agente de WhatsApp, que ainda não
   existe.

**Migração 039** — `devolucao_prevista` e `devolucao_prevista_original` por
item (a original fica para se saber que a data foi adiada, e por quem), mais
as tabelas da conferência, com uma por contrato por mês garantida pelo banco.

**Percorrido no navegador**, não só testado: a conferência recusa quem não diz
se o equipamento está na obra, recusa quem não diz onde ele está, mostra o
campo "para qual obra" só quando se escolhe remanejar, e ao confirmar o
gerador saiu do contrato de verdade — com o movimento gravado citando a
conferência. Depois disso a ficha passou a dizer "conferidos pela obra em…".

### Três defeitos achados no caminho, e as varreduras que fecham a classe

Nenhum dos três tem a ver com a conferência; apareceram porque a tela foi
aberta num navegador de verdade. Os três são do mesmo tipo: **silêncio**.

1. **A tela de Locações abria vazia.** A listagem citava um nome de variável
   que não existe ali. Python só reclama disso na hora em que a linha roda —
   e a suíte não rodava aquela linha. Corrigido, e agora
   `tests/test_nomes_indefinidos.py` lê **todo** o código Python das
   aplicações e recusa qualquer nome que o Python não vá encontrar. Passou nos
   266 arquivos; provei que ele pega o defeito reintroduzindo-o.
2. **O campo "conta bancária" do cadastro da obra abria sempre vazio.** A tela
   pedia um endereço que nunca existiu no servidor, e a chamada morria dentro
   de um `try` — sem erro na tela, sem nada vermelho. Criada a rota (leitura
   só, `ver_erp`; criar conta continua exigindo `configurar`), e agora
   `tests/test_telas_chamam_rota_que_existe.py` confere **cada endereço que
   cada tela pede** contra as rotas que o Flask registrou de verdade.
3. **Dinheiro saía em inglês nos alertas da locação** ("R$ 576.00"). Os
   formatadores em português que já existiam no relatório de cotação foram
   para `core/comum/formato.py` e agora servem aos dois — copiar teria feito
   as duas cópias divergirem. De quebra, "Lancada" e "Pendencia" voltaram a
   ter acento em toda tela que usa o rótulo genérico.

Essa é a quinta e a sexta tela morta encontradas assim. O padrão já é claro:
**a suíte prova regra, o navegador prova tela**. As duas varreduras novas são
baratas e rodam junto com o resto.

### O celular, etapa 1: tudo cabe, e o computador não mudou — 07/09/2026

O dono decidiu adaptar o sistema ao celular, e pôs uma condição: *"eu só não
queria mudar o que já está para o computador"*. Esta entrega faz as duas
coisas, e a segunda foi provada, não prometida.

**O que estava errado, medido numa tela de 390px** (e não era o que eu tinha
dito antes — a primeira medição pegou a tela de login 14 vezes seguidas,
porque o Postgres do contêiner tinha caído; a lição está nas "coisas pequenas
que mordem"):

1. **A página inteira tinha 687px de largura.** A culpa era da barra de cima:
   os cinco módulos em linha não cabem, e empurravam o documento todo. Quem
   usava via a página andar de lado e a marca "BWS" cortada.
2. **Os filtros ocupavam 857px de altura ANTES do conteúdo.** Abrir Títulos no
   telefone mostrava uma tela e meia de caixinhas antes da primeira linha da
   lista.
3. **13 de 19 botões tinham menos de 40px** — abaixo do que o dedo acerta.
4. Um nome de fornecedor longo quebrava em quatro linhas e a linha da tabela
   ficava com altura de parágrafo: três títulos e a tela acabava.

**O que ficou.** A barra de cima rola dentro dela mesma. Os filtros viraram
uma **gaveta** que abre por cima, com um botão flutuante que mostra quantos
filtros estão ligados ("Filtros 5") — conteúdo primeiro, filtro quando se
quiser. Alvos de 44px. Cartões de número apertados, dois por linha. Célula em
uma linha só, cortada com reticências, já que a tabela rola de lado — e a
**primeira coluna fica fixa**, para não se perder de qual linha é o número.

**A prova de que o computador não mudou.** Fotografei as 14 telas a 1500px
ANTES e DEPOIS da mudança e comparei os arquivos: **13 são byte a byte
idênticas**. A décima quarta difere em 6 pixels, na curva do canto do campo de
busca, cada um com diferença de 1 em 255 num único canal de cor — invisível, e
nenhum layout se moveu (a imagem tem exatamente a mesma altura). O mesmo
método serve para a próxima vez: guardar a mudança de lado (`git stash`),
fotografar, trazer de volta, fotografar e comparar.

Tudo o que este trabalho acrescentou vive dentro de `@media (max-width:720px)`
no `erp.css`. A única regra fora do `@media` é a que mantém o botão da gaveta
invisível no computador — e é ela que garante que ele nunca vaze para lá.

**Verificado:** 14 telas percorridas no celular, abrindo e fechando a gaveta em
cada uma, sem um único erro de JavaScript; nenhuma tela estoura a largura; e
no computador o botão não aparece em nenhuma delas.

**Ainda NÃO é a etapa 2.** Tabela com 10 colunas continua rolando de lado no
telefone: dá para consultar, não é confortável para operar. As telas que se
opera de pé — responder a conferência da locação, autorizar, consultar um
título — ganham desenho próprio na etapa seguinte.

### O celular, etapa 2: a conferência da locação — 07/09/2026

É a primeira tela desenhada para ser usada de pé, e foi escolhida a dedo: é a
única que **gente de obra** vai abrir todo mês, a partir de um link que chega
por WhatsApp. Se ela não funcionar no telefone, o agente de cobrança não tem
para onde mandar ninguém.

**Dois problemas, e o segundo não era do celular:**

1. **Os campos vazavam pela direita.** A causa era sutil e vale registrar: a
   grade dos formulários usa `auto-fit`, que sozinha já daria uma coluna numa
   tela estreita — mas alguns campos trazem `grid-column: span 3` escrito no
   HTML, e **um item que ocupa três colunas obriga a grade a ter três**. No
   telefone isso espremia "Está sendo usado?" em 42px e cortava "Motivo" na
   borda. Corrigido para TODO formulário do ERP, não só este.
2. **Seis perguntas por equipamento, todas de uma vez** — 3.100px de rolagem
   para cinco equipamentos. Agora só a primeira pergunta aparece ("está na
   obra?"), e as outras nascem conforme a resposta: quem diz "não está mais
   aqui" recebe só o campo de motivo, que é justamente o que a regra exige.
   Caiu para 1.270px, e **no computador a conferência inteira passou a caber
   numa tela só** — cinco equipamentos e o botão de confirmar sem rolar.

Nada foi escondido do resultado: o que está visível é exatamente o que
`responder`, em `core/locacoes_conferencia.py`, vai exigir. Se as duas regras
divergirem, a pessoa preenche o que a tela pede e leva recusa do servidor.

**Percorrido de ponta a ponta num telefone de 390px:** recusa com o nome do
equipamento quando falta resposta, cinco respostas gravadas (quatro ficam, um
saiu da obra com motivo), e o banco conferido depois — `onde_esta` só nos que
ficaram, motivo só no que saiu. Sem um erro de JavaScript.

### O agente que vai atrás de quem tem pendência — 07/09/2026

Pedido do dono: *"vamos pensar numa forma de como a gente teria uma espécie de
agente fazendo esse acompanhamento, cobrando, mandando mensagens… esse agente
ele vai servir pro sistema como um todo"*.

**Ele SÓ AVISA.** Manda texto e um link; não escuta, não interpreta resposta,
não decide nada. A resposta é dada no sistema, completa. As razões estão no
item 13 do pendente.

**A escada, aprovada pelo dono:** dia 5 lembra, dia 10 cobra, dia 15 a lista de
quem não respondeu **sai das mãos de quem não respondeu** e sobe para o dono e
o financeiro. Cada degrau vai UMA vez — quem está com 40 dias está em
ESCALADA, não em LEMBRETE de novo.

**Serve ao sistema todo desde o primeiro dia.** Assunto novo é uma função que
devolve pendências no formato `Pendencia` e se registra em `ASSUNTOS` — sem
tocar no agente. Hoje há um assunto: a conferência de locação, escolhida a dedo
para ser a primeira porque é a única cujo responsável **não fica na frente de
um computador** — é o administrativo da obra, no canteiro. Se funciona aqui,
funciona em qualquer lugar.

**Não vira spam, e a trava tem duas camadas.** O código pergunta antes ("já
mandei este degrau para esta pessoa?") e o banco recusa a repetição por chave
única — a segunda existe porque a primeira sozinha não segura duas execuções ao
mesmo tempo. Ambas provadas com Postgres de verdade.

**Como se roda:** `POST /erp/api/agente/rodar`, sem sessão, protegida por
`ERP_AGENTE_SECRET` no corpo — o mesmo padrão dos outros módulos do monorepo.
Ela **recusa também quando o segredo não está configurado no ambiente**, em vez
de liberar; há teste para as duas recusas, e a rota entrou na lista consciente
de rotas públicas (a suíte acusou quando ela nasceu, como devia).

**`simular: true`** monta tudo e não manda nem grava. É como se confere o que o
agente FARIA hoje — e foi assim que ele foi verificado antes de existir em
produção.

**O que a mensagem leva, e o que não leva.** Leva o que falta e o link. **Não
leva valor de contrato nem dado bancário**, e há teste que quebra se alguém
puser: mensagem de WhatsApp é lida em ônibus, em obra, e por quem pega o
telefone emprestado.

**O link abre a conferência sozinho.** `?conferencia=N` na tela de Locações —
percorrido num telefone de 390px: o endereço da mensagem abre o diálogo certo,
com os cinco equipamentos prontos para responder. Sem isso o agente mandaria
gente para uma lista, e quem está no canteiro não procura nada.

**O que ele já falou fica registrado** (migração 040), com nome, hora, canal e
se saiu mesmo. É a resposta para "o Ruan foi cobrado?" — a pergunta que aparece
quando a obra diz que não sabia.

### Compras: o que cada obra comprou, aberto até o insumo — 07/09/2026

O dono pediu duas coisas na mesma frase: *"de pedido a gente vai conseguir ver
tudo de uma obra"* e *"eu quero ver tudo que foi de cimento, tudo que foi de
cerâmica"*.

São **a mesma consulta lida dos dois lados**, e por isso é UMA tela, não duas —
duas divergiriam no primeiro mês. Um seletor troca o agrupamento: por obra
(abre até o insumo), por insumo (abre até a obra), por categoria ou por
fornecedor. Cada linha abre e fecha: fechada responde "quanto", aberta responde
"em quê", que é a pergunta seguinte, sempre.

**Só conta pedido AUTORIZADO.** Pedido esperando autorização ainda pode não
acontecer, e recusado não aconteceu — somá-los faria o relatório dizer que a
obra gastou o que não gastou. Quem quiser ver o que está em andamento marca a
caixa, e a tela explica por que ela existe.

**A obra e o insumo não vêm do pedido**, vêm da SOLICITAÇÃO que originou cada
linha dele — e a obra é do ITEM, não da solicitação, porque uma mesma
solicitação pede material para obras diferentes.

**O escopo entra na consulta.** Quem enxerga só as obras dele não descobre o
gasto das outras por um relatório — há teste com banco de verdade provando que
nem pelo caminho do insumo ele alcança a obra alheia. Um relatório não pode ser
a porta dos fundos por onde se vê o que a tela de títulos esconde.

Exporta em Excel e PDF **linha a linha**, não a árvore: planilha com hierarquia
não se soma nem se filtra.

### O sexto defeito silencioso — e a varredura que fecha a classe

A tela nasceu com `{% block script %}` em vez de `{% block scripts %}`. Uma
letra. A base não conhece `script`, então o conteúdo foi **jogado fora ao
montar a página**: nenhum erro, nenhum aviso, a tela abriu bonita e a tabela
ficaria vazia para sempre.

Agora `tests/test_telas_blocos.py` lê cada tela, vê de qual página ela herda, e
cobra que todo bloco declarado exista lá — dizendo, quando falha, quais a base
oferece. Provado contra o defeito real.

**E um erro meu do mesmo tipo, no mesmo dia:** os filtros de obra e fornecedor
abriam vazios porque eu li `d.obras` quando a API embrulha tudo em
`d.dados.obras` — e um `try` mudo engoliu a falha. É a terceira vez que um
`try` silencioso esconde um filtro vazio neste ERP. A tela agora **avisa** se
não conseguir carregar uma lista, em vez de fingir que está tudo bem.

### Despesa com colaborador: percorrida de ponta a ponta — 07/09/2026

O dono pediu o mesmo método que usamos em Suprimentos: **testar com dado de
verdade e mostrar as telas**. Foi o que se fez — não com teste, com o
navegador, uma pessoa de cada vez, cada etapa com quem realmente a executa.

**O caminho inteiro, e funciona:**

1. **A obra lança.** Três colaboradores, uma diária e duas produções. A diária
   é calculada do cadastro: 12 dias × R$ 180 = R$ 2.160,00, sem ninguém
   digitar o total.
2. **A conferência antes de enviar** pegou o que devia, com dado real:
   - *"Diária exige a quantidade de dias"* — bloqueio, quando faltou;
   - *"Maria do Socorro Alves não tem dados de pagamento no cadastro"* —
     atenção, e ela **acompanha até a planilha de pagamento**, para quem paga
     ver o problema antes de tentar pagar;
   - *"Antônio já recebeu diárias de R$ 2.160,00 na DC00001 — mesmo valor em
     menos de 10 dias"* — a crítica de repetição, que é a que mais pega erro,
     disparando sozinha na segunda tentativa.
3. **Supervisor aprova** → "agora aguarda departamento pessoal".
4. **Departamento pessoal aprova** → "agora aguarda diretor financeiro". Serviu
   também para confirmar na prática a mudança de visão do DP feita hoje: a
   despesa apareceu para ele, lançada por outra pessoa.
5. **Diretor aprova** → "pronta para faturar".
6. **Vira título:** "Título 000003 gerado (R$ 3.630,50, 1 obra(s))", com o
   aviso de atualizar o QR Code do BeeVale.

As aprovações ficam na ficha com **nome e hora de cada um** — supervisor, DP e
diretor.

**Um defeito de português corrigido:** o meio de pagamento aparecia cru na
tela, "A_DEFINIR", em dois lugares. Agora lê "A definir".

**O que ficou anotado como incômodo, não como defeito:** o envio pede
confirmação por uma caixa do navegador ("Há 1 ponto de atenção. Enviar mesmo
assim?"). Funciona, mas destoa do resto do ERP, que pergunta dentro da própria
tela. Vale trocar quando se mexer nessa tela de novo.

### Quem responde pela obra passa a ser ESCRITO — 07/09/2026

Decisão do dono: *"no cadastro da obra, a gente vai associar uma das pessoas,
um dos operadores, pra responder por aquela obra… e se por acaso tiverem dois,
a gente cadastrar dois, permitir também, os dois recebem"*. E marcável **pelos
dois lados**, *"porque facilita o manuseio do sistema"*.

**Um defeito antigo que nunca deu erro.** Até aqui o sistema ADIVINHAVA quem
responde: procurava, na obra, campos chamados `administrativo_id`,
`responsavel_id` e `encarregado_id` — **que não existem**. Como a busca era
tolerante, nunca houve erro: caía sempre no responsável do CONTRATO. Ou seja, a
cobrança ia para a pessoa errada, em silêncio, para sempre. É o tipo de defeito
que só aparece quando alguém vai conferir de onde veio o nome.

**O que ficou.** A ligação operador↔obra, que já existia para o escopo de
visão, ganhou uma marca: *esta pessoa responde por esta obra*. Aceita mais de
uma; todas recebem a cobrança do agente.

**A armadilha que isso destapou, e o que se fez com ela.** A tela do operador
APAGAVA todos os vínculos dele e recriava a cada salvamento. Marcar o
responsável na tela da obra e depois salvar o operador **apagaria a marca**, sem
erro e sem aviso. Por isso as duas telas passam por **uma função só**
(`core/cadastros/vinculos.py`), pelo mesmo motivo de `aplicar_escopo` ser único:
regra em dois lugares um dia discorda. Há teste com banco de verdade que
reproduz exatamente essa sequência.

**Duas regras de bom senso, escritas:** marcar alguém como responsável **dá a
ele acesso à obra** (quem responde precisa conseguir abrir o que foi cobrado); e
desmarcar **tira a responsabilidade, não o acesso** — tirar visão é outra
decisão e não pode acontecer de raspão.

**Percorrido no navegador, dos dois lados:** marquei duas pessoas pela tela da
obra, a mesma marca apareceu no cadastro do operador, e o agente passou a mandar
o lembrete **para as duas** — quando antes mandava para quem o contrato dizia.

### O plano de contas volta a falar a língua da BWS — 07/09/2026

O dono conferiu o de-para e recusou: *"você misturou algumas contas e renomeou
sem necessidade… as nomenclaturas estão de acordo com a nossa realidade, as
pessoas que lançam já estão acostumadas com elas"*.

Ele está certo, e o erro tem nome: eu tratei o plano de contas como problema de
organização, quando ele é **problema de quem digita**. Quem lança escolhe a
conta numa lista, sob pressão, dezenas de vezes por dia. Se o nome não é o que
essa pessoa tem na cabeça, ela erra — e **erro de conta não aparece na tela,
aparece na contabilidade meses depois**.

**O que estava errado.** As 32 categorias da planilha tinham virado 21 contas:
argamassa junto com cimento, vidro junto com esquadria, gás junto com
hidráulica, estrutura metálica junto com pré-moldado, cabeamento junto com
elétrico, bancada junto com louça. E quase todas renomeadas.

**O que ficou.** As 32 categorias, uma conta cada, **com o nome exato da
planilha**. Sete contas novas (3.1.21 a 3.1.27) para desfazer as junções,
numeradas no fim da sequência de propósito: os títulos já lançados apontam para
os números antigos, e renumerar quebraria o vínculo deles. Nada foi apagado.

**Como se aplica:** botão "Aplicar plano de contas" na tela de Configurações. É
idempotente — rodei duas vezes, a segunda não mexeu em nada — e **contas que
alguém renomeou à mão no ERP são preservadas** (só o que ainda era texto da BWS
foi trocado).

**Regra que fica escrita no código:** nome que existe na planilha da BWS não se
junta com outro e não se "melhora".

### Fundo fixo é dedutível, ponto final — 07/09/2026

Palavras do dono: *"fundo fixo é dedutível, ponto final. Não é só nota que é
dedutiva"*.

**O comportamento do sistema já estava certo** — o tipo T10 nasce dedutível, e
as contas 3.4.08 e 5.3.10 também. O que contradizia era o **texto de orientação
na tela**: "itens sem comprovante = indedutíveis". Era regra inventada aqui
dentro, não regra da empresa, e texto na tela é o que a pessoa lê. Corrigido: a
falta de comprovante é problema de prestação de contas, não de dedutibilidade.

**O que ele ainda quer, e está na fila:** uma tela ou relatório mostrando o que
está sendo dedutível e o que não. E ele deu o critério de onde: *"vai depender
de onde eu estou olhando — se estou analisando notas, vejo lá; se estou pelos
títulos, tenho um título de fundo fixo, vejo por lá também"*. Ou seja, a
dedutibilidade tem de aparecer **nos dois lugares**, não numa tela separada.

### A trava contra baixar o mesmo pagamento duas vezes — 08/09/2026

Pedido do dono, com estas palavras: *"acho que eu tentei colocar alguma trava
na aplicação, não sei se funciona, mas o sistema realmente não pode baixar duas
vezes, precisa barrar"*.

**Ele estava certo em desconfiar.** No ERP não havia trava nenhuma: o mesmo
comprovante processado de novo dava outra baixa, calado. E no `baixabradesco`,
onde havia, a trava tinha cinco buracos — o pior deles: qualquer erro ao ler a
lista de comprovantes já vistos devolvia lista vazia, e o lote inteiro passava
como novo. **Trava que falha liberando é pior que trava nenhuma**, porque dá
confiança falsa.

A trava nova (migração **042**) mora **no banco**, em restrição única, e em
dois níveis:

1. **O arquivo, pelo conteúdo** — e o nome do arquivo NÃO entra na conta.
   "comprovante.pdf" e "comprovante (1).pdf" são o mesmo documento; renomear
   acontece o tempo todo, e era assim que a trava antiga era furada.
2. **O pagamento** — a mesma parcela, com o mesmo valor, no mesmo dia. É o que
   pega o PDF **regerado** pelo banco: bytes diferentes, pagamento igual.

Três decisões que valem ser lembradas:

- **A conferência vem ANTES da leitura por IA.** Comprovante repetido não
  chega a gastar inteligência artificial — o resultado seria jogado fora.
- **O registro é gravado ANTES da baixa**, na mesma transação. Se a restrição
  recusar, a baixa não chega a ser tentada. A trava é o portão, não o aviso
  depois do fato.
- **Falha fechando.** Não conseguiu registrar, não baixa. Baixa que não
  aconteceu é aborrecimento; baixa em dobro é dinheiro saindo duas vezes.

**Pagamento parcial continua possível**: a mesma parcela aceita outra baixa em
outro dia, ou com outro valor. O que a trava barra é a repetição idêntica. E
quando o pagamento foi mesmo em dobro de verdade, a mensagem diz o caminho:
registrar pela tela de pagamentos, com justificativa.

**Provado de ponta a ponta**, com banco de verdade e o mesmo comprovante
entrando quatro vezes por portas diferentes (tela, e-mail, Make):

| tentativa | o que era | resultado |
|---|---|---|
| 1ª | comprovante.pdf, pela tela | **baixou** |
| 2ª | o mesmo arquivo, renomeado, por e-mail | **barrado** (trava do arquivo) |
| 3ª | PDF regerado, pelo Make | sem título: a parcela já estava paga |
| 4ª | PDF regerado, com a parcela reaberta de propósito | **barrado** (trava do pagamento) |

O título terminou com **uma** baixa. A 4ª existe porque é o único jeito de
exercitar a segunda trava: com a parcela paga, a primeira defesa já resolve.

Fica registrado também **tudo que foi lido e não virou baixa** (ilegível, sem
título, precisa confirmar, é tarifa) — assim o mesmo arquivo não é lido duas
vezes nem gasta IA duas vezes, e há onde olhar quando alguém pergunta "o que
aconteceu com aquele comprovante que mandei?".

### Velocidade: o que cresce e o que não cresce — 08/09/2026

O dono perguntou, e a pergunta é boa: *"e quando essa base de dados for
crescendo? Como é que é a estratégia de manter isso rápido?"*. Ele estava
comparando com o Análise de SPs, que anda devagar, e supôs que fosse por ler
uma planilha de 59 mil linhas.

**Não é a planilha, e não é o volume.** O Análise de SPs já lê Postgres, com
índice nas colunas por onde as telas filtram; o ERP tem 73 índices nas dele. 59
mil linhas é POUCO para um banco. A prova de que o gargalo é outro veio dele
mesmo: *"fui fazer um processamento volumoso numa outra aplicação e ficou bem
lento o Análise de SPs"*. Se fosse volume de dados, mexer em outra aplicação
não mudaria nada.

**O gargalo é a máquina compartilhada**: 18 módulos num processo só, 2 GB, e
`--workers 1` obrigatório por causa do estado em memória do `chatbot`. Um
trabalho pesado toma a fila e todo mundo espera.

O que NÃO fica lento crescendo (tem índice): abrir tela filtrada, procurar SP,
abrir título, listar vencimentos, lançar, aprovar, baixar.

O que VAI pesar, em ordem de chegada:
1. **Os anexos dentro do banco** — o que mais cresce em tamanho. Virou item de
   fila por decisão do dono (ver `ROTEIRO.md`).
2. **Os números do topo das telas**, que somam tudo.
3. **A busca "contém" em texto**, que índice comum não acelera.
4. **As listas param em 500 registros e não têm próxima página** — hoje isso é
   o que as mantém rápidas; um dia vira "não alcanço o que é antigo".

**A ordem para resolver, do barato ao caro**, registrada para não se inverter:
separar o trabalho pesado das telas (custo zero) → aumentar o plano do Render
(um botão) → tirar a trava do processo único (senão o plano maior rende pouco)
→ anexos para fora do banco → totais pré-calculados → serviço separado só do
ERP.

**Notícia que muda o horizonte, dada pelo dono no mesmo dia:** *"todas as
outras aplicações vão deixar de ser necessárias depois que o ERP estiver 100%"*.
Ou seja, o problema de vizinhança se resolve sozinho por encolhimento — mas
**dentro do ERP** continuará havendo trabalho pesado (leitura por IA,
importação, relatório, e o assistente virtual que ele quer), e esse é o que
precisa sair da frente das telas.

⚠️ **Não foi medido em produção** — daqui não há acesso a ela. O que foi lido
foi o código e a estrutura do banco. A tela de saúde do sistema (na fila)
existe justamente para trocar palpite por número.

### Os documentos podem morar no Google Drive — 09/09/2026

Decisão do dono, com a conta dele: o plano de banco é de 2 GB e a empresa já
paga 2 TB de Drive no Workspace. Anexo — comprovante, nota, foto de medição —
é o que mais cresce dentro do banco e o que menos precisa estar lá.

**Nada muda para quem usa.** O documento continua sendo aberto pelo endereço do
ERP, que confere permissão e escopo antes de entregar. **O link do Drive nunca
vai para a tela** — se fosse, qualquer um com o endereço abriria holerite e
comprovante bancário sem passar por login. Foi por isso que o jeito do
`emissaonf` (que marca os PDFs como "qualquer pessoa com o link pode ver") NÃO
foi copiado: dali se reaproveita a mecânica, não a permissão.

**Vem desligado.** Em Configurações › "Onde ficam os documentos" o dono cola o
endereço da pasta (pode ser o endereço inteiro, o sistema extrai o código),
testa — o botão escreve um arquivo, lê de volta e apaga, que é a única prova
que vale —, e só então liga. Sem pasta configurada, tudo segue como sempre foi.

**Duas etapas, nunca na mesma transação:** primeiro o documento NOVO passa a ir
para o Drive; depois o botão "mover documentos antigos" leva os antigos em
lotes de 25, e **confere cada cópia no Drive antes de apagar do banco**. Cópia
que não confere não apaga nada e ainda remove o arquivo ruim de lá.

**Falha guardando, não perdendo.** Se o Drive estiver fora do ar na hora de
anexar, o documento é guardado no banco assim mesmo. Perder o comprovante que a
pessoa acabou de anexar seria o pior desfecho; ocupar um pouco de banco é o
menor dos males, e o trabalho de mudança leva esse anexo depois.

**O banco garante que o documento existe em algum lugar** (migração 043): anexo
marcado como do Drive tem de ter o identificador do arquivo; anexo do banco tem
de ter os bytes. Sem essa restrição, um defeito de código produziria anexo que
não está em lugar nenhum — e ninguém descobriria antes de precisar dele.

Provado com banco de verdade e um Drive dublado (13 casos): desligado não toca
no Drive; ligado tira os bytes do banco; a leitura funciona pelos dois
caminhos; Drive fora do ar guarda no banco; cópia que não confere não apaga;
apagar o anexo apaga o arquivo lá; e o endereço colado da barra do navegador
vira o código certo.

⚠️ **Não foi testado contra o Google de verdade** — depende da pasta que o dono
está criando. O botão "Testar a pasta" existe exatamente para isso, e é o
primeiro passo quando a pasta existir.

### A dedutibilidade aparece na tela dos títulos — 09/09/2026

Pedido do dono: *"se estou analisando notas, vejo lá; se estou pelos títulos,
tenho um título de fundo fixo, vejo por lá também"*. Este é o lado dos títulos:
filtro próprio na barra da esquerda (Dedutível, Parcial, Indedutível, Pendente,
com a contagem de cada um) e dois quadrinhos no topo — quanto do que está em
tela é dedutível, e quanto ainda está por decidir. Clicar no quadrinho filtra a
lista.

O lado das NOTAS depende da tela de notas, que ainda não existe — ela é a do
cruzamento, próxima da fila. A dedutibilidade entra nela quando ela nascer.

### A tela do cruzamento de notas fiscais — 09/09/2026

A peça que o dono chamou de vital, ditada por ele em 07/09/2026 e especificada
em `NOTAS_FISCAIS.md`. Está em Financeiro › **Notas fiscais**.

**O que ela responde.** Para cada nota emitida contra um CNPJ da BWS: de que
pedido ela é, qual título paga ela, se ela está dentro de uma prestação de
fundo fixo — ou se não cruza com nada. E o caminho inverso: quanto de cada
pedido já veio em nota e quanto falta.

**Um pedido tem VÁRIAS notas, e isso está no desenho, não no remendo.**
Palavras dele: *"comprei dez carradas de brita e o fornecedor emite a nota por
carrada; aquele pedido não se fecha instantaneamente"*. Por isso a ligação com
o pedido mora do lado da NOTA, e o pedido só aparece como fechado quando as
notas somam o valor dele. Nada aqui casa por valor exato com o pedido — casar
assim perderia justamente esse caso.

**O sistema propõe, a pessoa decide** — o modelo é o da conciliação bancária,
que ele mesmo citou. O botão "cruzar o que der sozinho" casa **só o que é
prova**: a chave de acesso da nota. Mesmo credor e mesmo valor é pista, e pista
vira proposta na tela, nunca casamento automático — casar por indício é errar
igual à conferência manual, só que mais rápido e em silêncio.

**A trava contra contar a mesma despesa duas vezes.** É o ponto mais perigoso
do desenho todo, porque o erro não aparece na tela: aparece na contabilidade,
meses depois. Uma nota não pode ter título próprio E estar dentro de uma
prestação de fundo fixo. O sistema recusa a segunda ligação explicando o
porquê, a tela mostra um alerta vermelho se isso existir por outro caminho, e a
mesma linha de prestação não recebe duas notas (índice único no banco).

**Fundo fixo é dedutível, ponto final** — a tela diz por qual porta cada
despesa entrou (nota ou fundo fixo) e soma quanto do que está em tela é
dedutível. É o lado das NOTAS do pedido dele de ver dedutibilidade "por onde eu
estiver olhando"; o lado dos títulos foi entregue no mesmo dia.

**As notas entram por importação de XML** — soltos ou num .zip, que é o que o
serviço de monitoramento já baixa. A recomendação registrada era essa: o valor
está no cruzamento, não no download, e trocar a fonte depois (SEFAZ direto) não
refaz o cruzamento — vai desembocar no mesmo lugar. Certificado digital,
sequência da SEFAZ e manifestação do destinatário continuam sem decisão dele e
não bloqueiam nada.

**Quem confere:** ficou em aberto na especificação; a resposta prática adotada
foi "os dois, na mesma tela" — o financeiro por cargo, e quem compra pela
implicação de permissão, porque é o comprador que sabe de que pedido a nota é.
Ver é largo (inclui gestor e supervisor); cruzar é estreito.

**Ignorar uma nota exige motivo escrito**, e o banco recusa sem ele. Seis meses
depois ninguém lembra por que aquela nota foi posta de lado — e é exatamente o
que o fisco pergunta.

Provado com banco de verdade (21 casos) e com a tela aberta no navegador: as
três carradas somando até o pedido fechar, a recusa da dupla contagem nos dois
sentidos, a chave casando sozinha, o indício NÃO casando sozinho, e as
restrições do banco recusando situação inventada e "ignorada" sem motivo.

**Efeito colateral consertado no mesmo dia:** o Financeiro passou a ter onze
abas e a última sumia na borda da tela, sem nada indicando que havia mais.
Agora a barra mostra sombra nas pontas quando há o que rolar, rola com a roda
do mouse e traz a aba ativa para um lugar legível. Conferido nas 19 telas.

### O arquivo de documentos da empresa — 09/09/2026

Pedido do dono no mesmo dia, especificado inteiro em `GESTAO_DOCUMENTOS.md`
antes de qualquer código. Nas palavras dele: *"um ambiente onde eu pudesse
simplesmente jogar esse documento, ele fosse interpretado, lido, e a partir
dali categorizado, renomeado e salvo"*.

Entregue nesta rodada: **o catálogo, o arquivamento com nome padronizado e a
tela** (Administração › Arquivo, migração 045). A leitura por IA, os blocos e
os avisos de vencimento são os passos seguintes, e cada um entra sem refazer o
que já existe.

**A taxonomia.** Antes de "que tipo é" vem "a quem pertence": empresa, obra,
pessoa, parceiro ou lançamento — **exatamente um**, garantido pelo banco.
Documento pendurado em dois donos não é achado por nenhum dos dois. A
competência (o mês) não é dono, é recorte — é ela que vai fazer o compilado
fiscal funcionar.

**59 tipos** no catálogo inicial, em sete grupos: cadastrais, certidões,
licitação, obra, fiscal/trabalhista, pessoas e financeiro. O catálogo é
editável pela tela e **nunca apaga tipo** — tipo removido deixaria documento
órfão, que é o problema que o módulo veio resolver. Tipo que não serve mais é
desativado.

**A nomenclatura:** `TIPO_DONO[_REFERENCIA]_DATA.ext`, sem acento e sem espaço.
Não é preciosismo — portal de licitação e sistema de prefeitura ainda engasgam
com acento, e o arquivo volta corrompido ou é recusado. Documento que vence
leva a validade no nome (`val-2026-10-02`): bater o olho e saber até quando
vale é metade do problema. **O nome original nunca se perde** e a tela mostra
os dois — renomear é conveniência, não amnésia.

**Quem vê o quê não depende da permissão de rota**, e sim do SIGILO do tipo
(aberto, restrito, pessoal) mais o escopo por obra. Administrativo de obra vê
certidão e não vê folha de pagamento, mesmo tendo a ação marcada.

**O que o sistema recusa, e por quê:** documento que vence sem validade (senão
nunca avisa), documento de competência sem o mês, e documento sem dono ou com
dois. A competência é sempre gravada no dia 1 — sem isso "agosto" viraria
trinta e um valores diferentes e o compilado nunca fecharia.

**A busca já olha o texto de dentro do documento.** O campo existe e a consulta
usa; o texto passa a ser preenchido quando a leitura por IA entrar. Foi feito
nesta ordem de propósito: guardar o texto no momento da leitura é quase de
graça, e reprocessar dez mil arquivos depois é que sairia caro.

Provado com banco de verdade (27 casos) e com a tela aberta no navegador:
guardar uma certidão que vence em sete dias, ver o nome sair
`CRF-FGTS_BWS_val-…`, e o quadrinho "Vencendo" acender.

### O ERP vai capturar as notas sozinho — 09/09/2026

Resposta do dono a duas perguntas que estavam abertas: *"quanto à captura de
notas, basta avisar; a ideia é deixar de usar o FSist e fazer o trabalho
autônomo integrado"*.

1. **O ERP avisa, não manifesta.** Dizer ao fisco "ciente" ou "desconheço"
   continua sendo ato humano. É a escolha certa: manifestação tem consequência
   e prazo, e robô que manifesta sozinho erra em nome da empresa.
2. **O FSist sai, e a captura passa a ser direto na SEFAZ.** Isso promove o
   certificado digital por empresa de "adiado" a pré-requisito.

⚠️ Duas ressalvas que ficam registradas: a importação de XML **continua
existindo como rede** — desligar o FSist antes da captura própria estar
conferida seria trocar o certo pelo duvidoso; e **o serviço da SEFAZ ainda não
foi estudado por ninguém aqui** (limites, o que acontece ao perder o número de
sequência, se o certificado A1 da BWS tem o perfil necessário). Isso é estudo
antes de código, e antes de prometer data.

### Medições e emissão de nota: o desenho, e a resposta sobre Petrolina — 09/09/2026

Ditado pelo dono. Especificação inteira em `MEDICOES_E_NOTAS.md`; aqui ficam as
decisões que mudam o rumo e a pesquisa que ele pediu.

**O "Protocolos e Medições" do Pipefy vem para o ERP**, como o lado a RECEBER.
Com a ressalva que ele mesmo fez: nem toda coisa a receber é medição — título a
receber é o gênero, medição é a espécie.

**O tipo da medição não pode ser lista fechada.** Foi o ponto mais fácil de
errar. O caso simples é medição 1 e medição 1R (o reajuste dela). Mas ele
descreveu três desvios reais: órgão que numera o reajuste em sequência (virou a
medição 3), órgão que numera em paralelo (1 e 1R correlacionadas), e medições
subsidiárias por fontes diferentes. **Quem manda na nomenclatura é o órgão, não
o ERP** — então o tipo é categoria editável e o número é texto livre. Impor
"1, 2, 3" quebraria no primeiro contrato fora do padrão, e ele já viu isso.

**Entrar pelo CONTRATO, não pela medição.** Ele mudou de ideia no meio da fala e
a segunda ideia é a certa: contrato tem começo, meio e fim; medição é evento
dentro dele. O quadro financeiro do contrato mostra as medições e os totais —
contratado, aditivado, medido, faturado, recebido, a receber, retido.

**Protocolo com número e data** destrava um indicador que hoje não existe:
quantos dias entre protocolar e receber, por obra e por órgão.

**A emissão é por empresa: API ou MANUAL.** Decisão dele. Os dois caminhos
terminam no mesmo lugar. No manual, quem lê o PDF é a mesma IA que já lê nota
de entrada. **O manual vem primeiro de propósito** — não depende de
credenciamento nenhum, funciona no dia seguinte e serve de rede quando a API
falhar.

**Controle de notas emitidas é tela SEPARADA do título a receber**, e a crítica
que ele pediu é esta: uma medição pode virar duas notas (parcial), e uma nota
pode ser cancelada e substituída sem o título mudar. São dois eixos; juntá-los
esconderia justamente os casos que dão trabalho. Ficam duas telas irmãs,
ligadas nos dois sentidos.

**Boa notícia no cadastro:** a obra JÁ tem no modelo CNO, alíquota de ISS, ISS
retido, regime e conta de recebimento. O que falta é a TELA expor. Falta mesmo
só a **chave Pix** na conta bancária — e o uso que ele deu é copiar e mandar
quando alguém pede os dados da empresa.

#### A resposta sobre Petrolina

Ele perguntou se Petrolina/PE tem API como a que ele fez para Eusébio/CE.
**Tem, e é o MESMO fornecedor (E&L).** O endereço segue o mesmo molde
(`{uf}-{municipio}-pm-nfs-backend.cloud.el.com.br`), com padrão ABRASF 2.04 e
autenticação por certificado A1 — igual ao Eusébio.

Portanto **o emissor não precisa ser reescrito**. Hoje o endereço e o código
IBGE estão fixos no código (`el_nfse_abrasf.py`, `el_nfse_nacional.py`,
`job_nacional.py`); o trabalho é torná-los configuração por empresa — o que já
seria necessário de qualquer jeito, porque a BWS opera com mais de um CNPJ.

**E um prazo que muda o planejamento:** a LC 214/2025 tornou o **padrão
nacional obrigatório**, e a convivência com o ABRASF 2.04 está acabando ao
longo de 2026. O sistema já fala o padrão nacional (`el_nfse_nacional.py`).
**A aposta certa é o canal nacional** — investir agora em ABRASF por município
é construir sobre algo com data para acabar.

⚠️ **Depende de providência dele, não de código:** Inscrição Municipal em
Petrolina e credenciamento na Secretaria de Finanças, o token próprio do canal
de lá (o `EL_NFSE_TOKEN` atual é do Eusébio), e os códigos de serviço e a
alíquota de ISS de Petrolina.

⚠️ **Não verificado:** se a BWS já tem Inscrição Municipal em Petrolina, e a
data exata em que o município encerra o ABRASF. As duas se confirmam com a
prefeitura, não com pesquisa.

### Os blocos de documentos — 09/09/2026

Dúvida do dono: *"como é que esses blocos vão se associar a determinados
documentos? Se isso é fácil de resolver."*

**É fácil, e a resposta é a decisão de desenho:** o bloco **aponta para TIPOS,
não para documentos**. Um bloco é uma lista de tipos mais um recorte (esta
obra, esta competência), e o sistema procura. Se apontasse para documentos,
cada competência nova exigiria remontar o bloco à mão — que é o trabalho que
este módulo veio eliminar. Apontando para tipos, o bloco fiscal de agosto e o
de setembro são o **mesmo** bloco.

Cinco blocos nascem prontos (migração 046): **FISCAL** (obra + competência —
conteúdo confirmado por ele como "o que o cliente pede na medição"),
**HABILITAÇÃO**, **CADASTRO DE FORNECEDOR**, **DOSSIÊ DA OBRA** e **MEDIÇÃO**.
Editáveis, e aplicar de novo **não sobrescreve** — o conteúdo de um bloco é
decisão da BWS, e apagar ajuste de quem sabe seria estrago.

**O detalhe que faz o bloco fiscal funcionar:** dentro dele há documentos da
OBRA (folha, guia de FGTS) e da EMPRESA (recibo da DCTFWeb, DARF). Pedindo o
bloco de uma obra, o sistema resolve os itens de empresa **pela empresa daquela
obra**. Sem isso o bloco viria pela metade e ninguém entenderia por quê — na
tela, a empresa aparece sozinha, sem ninguém escolher.

**O zip traz um `CONFERENCIA.txt` como primeiro arquivo**, listando o que veio
e — mais importante — **o que falta**, separando obrigatório de opcional. Bloco
que entrega oito de dez arquivos calado é pior que bloco nenhum. Quando só
falta opcional, o texto diz "Nada OBRIGATÓRIO": o bloco está pronto para
entregar e quem lê precisa saber sem contar linha por linha.

**Vencido não entra**, e vai para a lista de faltas dizendo quando venceu.
Mandar certidão vencida é pior do que não mandar.

**Uma distinção que um caso de teste encontrou**, e que valeu a pena: certidão
é UMA (vai a de validade mais longa — duas válidas do mesmo tipo acontecem, e
mandar as duas confunde), mas aditivo são TODOS (mandar só o último esconderia
o histórico do contrato). O código tratava os dois igual; agora separa pelo
grupo do tipo.

**Quem não pode ver um tipo não recebe "está faltando" dele.** Seria mentira, e
já entregaria que o documento existe.

Provado com banco de verdade (15 casos) e na tela: baixei o bloco fiscal de uma
obra, abri o arquivo compactado e li a conferência.

### A melhoria dos lotes estava morta havia oito dias — 09/09/2026

**Incidente, e dos bons de aprender.**

Em 01/09 a ficha do lote foi melhorada: as fases (Aberto/Enviado/Pago/Cancelado)
saíram porque não existiam no processo real, e entraram os botões **Incluir
SPs** e **Excluir lote**, mais os quadrinhos "Já pagas" e "Em aberto".

O código foi escrito, revisado, publicado — e **nunca apareceu na tela**.

**Por quê:** a versão nova foi acrescentada NO TOPO do bloco de JavaScript, e a
versão antiga das mesmas funções ficou embaixo, sem ser removida. Em
JavaScript, quando duas funções com o mesmo nome são declaradas no mesmo
escopo, **a de baixo vence** — em silêncio, sem erro, sem aviso no navegador.

Oito funções estavam duplicadas na tela de Pagamentos; seis eram cópias
idênticas, e a `abrirLote` tinha duas versões diferentes rodando a errada. Em
06/09 uma sessão chegou a escrever a função `adicionarSPsAoLote` "que nunca
tinha sido escrita" — quando na verdade a chamada morta era da versão VELHA,
que ninguém sabia que estava no comando. Ou seja: o defeito custou trabalho
duas vezes.

A tela de Configurações tinha o mesmo problema, mais brando: `carregarDepara`
duplicada em cópia idêntica.

**A defesa, que é o que fica:** `tests/test_telas_sem_funcao_repetida.py` recusa
qualquer tela que declare a mesma função — ou a mesma constante de primeiro
nível — duas vezes. Roda junto com a suíte, em milésimos, sem navegador.

É a quarta varredura desta família, e todas nasceram do mesmo jeito: defeito
silencioso que só apareceu quando alguém foi usar.

| Varredura | Recusa |
|---|---|
| `test_nomes_indefinidos.py` | função que cita nome que o Python não acha |
| `test_telas_chamam_rota_que_existe.py` | tela que pede endereço que o servidor não tem |
| `test_telas_blocos.py` | `{% block %}` que a base não declara |
| `test_telas_sem_funcao_repetida.py` | função declarada duas vezes na mesma tela |

**A lição, escrita para a próxima sessão:** ao melhorar uma tela, PROCURAR a
versão antiga antes de escrever a nova. Acrescentar por cima não substitui — em
JavaScript, enterra.

Conferido no navegador depois do conserto: a ficha do lote abre com "Incluir
SPs", "Excluir lote" e os quadrinhos novos, sem erro de JavaScript.

### O cadastro que destrava a emissão de nota — 09/09/2026

Passo 1 do `MEDICOES_E_NOTAS.md`, migração **047**. Três coisas que ele pediu, e
uma que mudou de prioridade.

**A chave Pix da conta bancária**, com o motivo que ele deu: *"eventualmente a
gente precisa consultar, e tendo esse cadastro das contas é o local mais fácil"*.
Não é para pagar por ali — é para **copiar e mandar**. Por isso o botão
**"Copiar dados"** monta o bloco inteiro (razão social, CNPJ, banco, agência,
conta e as chaves), pronto para colar num WhatsApp: copiar campo por campo é
onde se erra um dígito, e dígito errado em dado bancário é dinheiro no lugar
errado. Várias chaves por conta, e o formato de cada uma é conferido — CPF com
cinco dígitos é recusado na hora, não meses depois.

**Os dados de emissão POR EMPRESA.** Isto ia ficar para o fim; mudou quando ele
respondeu que *a BWS não tem inscrição municipal em Petrolina, mas outra empresa
que vai operar tem*, e que *uma emite por API e a outra manual*. Ou seja: emitir
em mais de um município virou requisito do primeiro dia. Município, código IBGE,
endereço do serviço, canal, série, alíquota, código de serviço e token saíram do
código e viraram cadastro. Eusébio/CE e Petrolina/PE já vêm na lista — escolher
o município preenche endereço e código sozinho.

**Três defesas, e cada uma tem motivo:**

- **MANUAL é o padrão.** Empresa recém-cadastrada não sai emitindo nota fiscal
  sozinha porque alguém esqueceu de configurar.
- **HOMOLOGAÇÃO é o padrão.** Emitir é irreversível: em produção, cada emissão
  gera documento fiscal de verdade.
- **O token vai cifrado ou não vai.** Sem a `ERP_CHAVE_SEGREDOS` o sistema
  RECUSA gravar, em vez de guardar aberto — token de emissão assina em nome da
  empresa. E ele **nunca volta para a tela**: ela sabe que existe, não recebe o
  valor.

Ligar a API sem endereço e sem município é recusado duas vezes: no código, com
mensagem em português, e no banco, para o caso de um código futuro esquecer. E
quando falta algo, a tela **diz o que falta, item a item** — dizer só "não dá"
faria a pessoa adivinhar.

**O filtro por conta nos Pagamentos**, o incômodo diário que ele citou: *"às
vezes é mais fácil do que filtrar por obra"*. A conta vem da obra; título
rateado entre obras de contas diferentes aparece nos dois filtros, que é o
certo. Quando nenhuma obra tem conta, o filtro **diz isso** em vez de aparecer
vazio.

**Na tela da obra** entraram o regime de tributação e a conta que RECEBE a
medição — diferente da conta que paga, que já existia. Os dois já estavam no
banco; faltava a tela mostrar.

Provado com banco de verdade (22 casos) e no navegador: guardei uma chave Pix,
vi a chave torta ser recusada com a mensagem certa, escolhi Petrolina e vi o
endereço se preencher sozinho, e liguei o filtro por conta nos pagamentos.

### Três correções do dono sobre emissão de nota — 09/09/2026

**1. Por onde a nota sai NÃO se escolhe — se deriva.** Eu tinha apresentado
errado. Palavras dele: *"por onde vamos emitir não é algo que a gente
seleciona. Quem define é o centro de custo a que aquela medição está associada.
Se eu vou emitir um título da obra X, que está na empresa Y, eu vou usar a
solução da empresa Y."*

A cadeia é de mão única e o sistema desce ela sozinho: **medição → obra →
empresa → município, endereço, token, modo**. A tela de cadastro da empresa
existe para dizer UMA VEZ onde ela emite; na hora de emitir, ninguém escolhe.

E quando a cadeia quebra, o certo é **recusar**, não chutar: obra sem empresa
não emite, e o sistema manda arrumar o cadastro. Título rateado entre obras de
empresas diferentes também recusa — seriam duas notas, de CNPJs diferentes.
Emitir pelo CNPJ errado se conserta com cancelamento e carta ao cliente.

**2. O controle da numeração** (migração 048). Ele perguntou se dá para ver o
número da nota antes de emitir e manter a numeração correta. **Dá, e por um
motivo técnico:** no padrão nacional e no ABRASF, **quem numera a DECLARAÇÃO é
quem emite** — a prefeitura devolve o número da NOTA. São dois números:

- `numero_dps` — a sequência da empresa, por série. **O ERP é dono.**
- `numero_nota` — o que a prefeitura devolveu. O ERP só registra.

Três coisas que o sistema passa a garantir: o **duplicado é impossível**
(índice único por empresa, ambiente, série e número — vale mesmo com duas
pessoas emitindo ao mesmo tempo); **teste não queima número de produção**
(homologação tem sequência própria); e o **buraco fica visível**.

A conferência separa duas coisas que parecem iguais e não são: **buraco**
(número que nunca foi reservado — sinal de que alguém emitiu pelo portal da
prefeitura) e **queimado** (reservado, não virou nota, com motivo escrito).
Buraco é o preocupante; queimado tem resposta pronta.

O número é reservado ANTES de emitir e **não volta para a fila se falhar**: a
prefeitura pode ter recebido a declaração e só a resposta ter se perdido, e
reemitir com o mesmo número daria duplicidade do lado dela. Número de nota
fiscal não se apaga — se explica.

⚠️ O ponto de atenção dele é real: **manual e API na MESMA empresa e série** é
onde a numeração se perde. Na BWS não acontece (uma empresa é API, a outra
manual), mas o modo fica guardado em cada linha para a mistura ser visível se
um dia ocorrer.

**3. Título rateado entre obras de contas diferentes: BLOQUEADO.** Decisão
dele, com o argumento que fecha a questão: *"como é que eu vou pagar um boleto
de duas contas bancárias? É impossível."*

A recusa é no LANÇAMENTO de propósito — quem lança ainda pode pedir dois
boletos ao fornecedor; depois de lançado, dividir dá trabalho. A mensagem diz
**quais obras**, **quais contas** e **qual a saída**. Obra sem conta definida
não bloqueia: cadastro incompleto não pode parar o financeiro por um campo em
branco.

**Sobre o reajuste e o INCC** (pedido no mesmo dia, ainda por construir): a
especificação foi escrita em `MEDICOES_E_NOTAS.md` §7-C. O achado que importa é
que **dá para o sistema manter a tabela do INCC sozinho, de graça** — o Banco
Central republica a série no SGS, em API pública sem cadastro (INCC-DI é a
série 192), o que evita depender do FGVDados, que é licenciado.
⚠️ **Não verificado:** a chamada foi bloqueada pela filtragem de saída deste
contêiner; a primeira de verdade acontece no Render. E fica uma pergunta para
ele: os contratos usam INCC-**DI** ou INCC-**M**? São séries diferentes, e
índice errado dá valor errado com cara de certo.

### A medição completa e o quadro do contrato — 09/09/2026

Migração **049** e uma tela nova em **Obras › "Contratos e medições"**.

**O tipo da medição é tabela, não lista no código.** Foi o ponto que o dono
fez questão de detalhar, e o mais fácil de errar: *"às vezes o nosso sistema
não se adequa a cem por cento, porque teve uma medição 1 alguma coisa e outra
medição 1 alguma coisa, por conta de fontes diferentes, e o órgão trata dessa
forma."* Quem manda na nomenclatura é o ÓRGÃO. Por isso o número da medição
continua sendo texto livre ("1", "1R", "3", "1-FONTE-A", "02/2026") e os cinco
tipos que ele confirmou — normal, reajuste, aditivo, subsidiária, complementar
— vivem numa tabela que se edita sem mexer no sistema.

**A correlação do reajuste funciona nos dois jeitos de numerar.** No órgão que
numera em paralelo, o reajuste da medição 1 é a "1R". No que numera em
sequência, o mesmo reajuste é a "medição 3" e entra na fila como se fosse
normal. Em ambos, o reajuste APONTA para a medição que reajusta — e é essa
ligação que permite dizer "a medição 1 rendeu X, mais Y de reajuste". Sem ela
os dois valores ficam soltos e ninguém soma.

O sistema recusa três ligações que dariam valor errado com cara de certo:
reajuste de si mesma, reajuste de medição de OUTRO contrato, e reajuste de
reajuste.

**O protocolo destrava o indicador que ele pediu**: dias entre entregar a
medição no órgão e o dinheiro entrar. Só entra na média o que já foi recebido
— medição protocolada e não paga tem espera, não prazo, e misturar as duas
daria uma média que MELHORA sozinha quando o cliente atrasa.

**O quadro do contrato separa três coisas que costumam virar uma só:**

    medido  ≠  faturado  ≠  recebido

Medir não é faturar; faturar não é receber. São três colunas, e a tela ainda
lista de olho o que foi medido e não virou nota, o que virou nota e não entrou,
e o que não foi protocolado.

**O reajuste NÃO consome saldo do contrato** — é acréscimo por índice, não obra
executada a mais. Um contrato de 1,85 milhão com 1,02 milhão medido, dos quais
28,5 mil de reajuste, tem 855 mil de saldo (e não 826,5 mil).

Um defeito achado ao olhar a tela num navegador: a **lista** de contratos
descontava o reajuste do saldo e o **quadro** não — dois números diferentes
sobre o mesmo contrato, na mesma sessão. Quem visse isso perderia a confiança
nos dois, com razão. Agora a aritmética é a mesma nos dois lugares, e um teste
guarda isso.

**Quem vê:** ação nova `ver_contratos`, dada a administrador, diretor,
financeiro, gestor de obras e consulta. Perfil preso a obra ou a autoria fica
de fora **de propósito** — o quadro mostra o contrato inteiro e não há como
recortá-lo por obra designada sem mentir no total. Abrir depois é uma linha.

**Provado:** 27 testes com banco de verdade (`tests/test_medicao_quadro_banco.py`)
e a tela percorrida num navegador de ponta a ponta — abrir, classificar,
protocolar e voltar, sem um erro de JavaScript.

### A tela de controle das notas emitidas — 09/09/2026

Financeiro › **"Notas emitidas"**. É a tela IRMÃ da de títulos a receber, e a
crítica sobre isso foi o próprio dono quem pediu: *"talvez isso seja a mesma
coisa que o título a receber, ou não, não sei. Aí você vai fazer essa
crítica."*

**Não é a mesma coisa, e a diferença é justamente onde dá trabalho:** uma
medição pode virar DUAS notas (faturamento parcial), e uma nota pode ser
cancelada e substituída sem o título mudar uma vírgula. Título a receber ainda
inclui coisa que não é medição e não tem nota nenhuma. Forçar os dois na mesma
tela esconderia exatamente os casos que precisam aparecer.

**Cada tributo tem SUA coluna** — ISS, IR, INSS, PIS, COFINS, CSLL —, e não vai
tudo somado num "retido". O motivo é prático: a contabilidade lança ISS numa
conta e INSS em outra, e do total ninguém volta atrás. É o relatório que ele
descreveu: *"às vezes a contabilidade precisa gerar um relatório das
informações — valor da nota, tributos e tal."* A tela exporta em Excel e PDF
como todas as outras.

**Nota cancelada fica FORA dos totais, mas continua na lista.** Somar cancelada
com válida é como um relatório fiscal começa a mentir; sumir com ela é como se
perde o rastro de por que faltou um número na sequência.

**A conferência da numeração** responde à pergunta clássica da fiscalização, e
separa duas coisas que parecem iguais: **buraco** (número que nunca foi
reservado — alguém emitiu por fora do ERP) e **queimado** (reservado, não virou
nota, com o motivo escrito). Buraco é o preocupante.

**Registrar a nota que saiu pelo PORTAL** existe por causa disso: enquanto a
emissão automática não estiver de pé para as duas empresas, alguém vai emitir
no site da prefeitura — e se ninguém registrar, a conferência acusa buraco e
não se sabe por quê.

**Cancelar exige motivo, e o número não volta para a fila.** A prefeitura pode
ter recebido a declaração e só a resposta ter se perdido; reusar o número daria
duplicidade do lado dela. Número de nota fiscal não se apaga — se explica.

Um defeito corrigido no caminho: quando o sistema recusava a nota repetida, ele
desfazia a transação INTEIRA, levando junto o que mais estivesse pendente. Uma
recusa não pode apagar trabalho que ninguém mandou apagar. Agora desfaz só a
gravação recusada, e há teste guardando isso.

**Quem vê:** duas ações novas — `ver_notas_emitidas` (larga dentro do
escritório: é dessa tela que sai o relatório) e `emitir_nota` (estreita:
registrar e cancelar, só administrador, diretor e financeiro).

**Provado:** 18 testes com banco de verdade
(`tests/test_notas_emitidas_banco.py`) e a tela percorrida num navegador —
listar, conferir a numeração, registrar do portal, tentar registrar a mesma
nota de novo (recusada com a frase certa) e cancelar com motivo.

### A emissão da nota a partir da medição — modo MANUAL — 09/09/2026

Botão **"Emitir nota"** em cada medição do quadro do contrato. O manual vem
antes do automático de propósito: funciona no dia seguinte, sem credenciamento,
sem certificado e sem token — e continua servindo de rede quando a API falhar
ou a prefeitura estiver fora do ar. A segunda empresa, que vai operar em
Petrolina e ainda nem tem inscrição municipal, emite por aqui desde já.

**O que o ERP faz e o que ele NÃO faz.** Ele monta num bloco só tudo que o
portal pergunta — prestador, CNPJ, inscrição municipal, tomador, discriminação
do serviço e as retenções já calculadas — e a pessoa copia. Quem emite é ela,
no site da prefeitura. O ERP **não reserva número antes**: no manual quem
numera a nota é o portal, e reservar aqui criaria uma sequência paralela que
não existe lá.

**As retenções saem calculadas do cadastro da obra**, pelo mesmo cálculo que o
módulo de emissão já usa: INSS 11% sobre a parcela de serviço, ISS pela
alíquota do município (com dedução de material quando o município aceita), e as
federais conforme o contrato. Numa medição de 265 mil da Escola do Planalto
isso dá ISS 3.975, INSS 14.575, IRRF 3.180 e PCC 12.322,50 — líquido de
230.947,50, sem ninguém abrir calculadora.

**A discriminação vai montada** com medição, período, contrato, objeto e CNO.
É o campo que mais volta corrigido: sem o número da medição e o período, o
setor de empenho do órgão não sabe a que competência a nota se refere e devolve.

**A volta é com o PDF.** A IA lê a nota que a prefeitura devolveu e preenche
número, data, valor e retenções — e a tela diz a confiança da leitura e manda
conferir. É o MESMO leitor do comprovante e da nota de fornecedor: caminho de
leitura novo seria caminho novo para manter.

**Registrar sem informar retenção não grava zero** — usa o cálculo. Zero é uma
afirmação, não uma ausência, e o relatório da contabilidade sairia dizendo que
nada foi retido.

**Um defeito que enganava de verdade**, achado ao ler o bloco na tela: a
alíquota do IRRF saía escrita **"1.200%"**. Em português isso se lê como mil e
duzentos por cento — e a frase ia dentro do texto que a pessoa copia para o
portal. Agora sai "1,2%", e o dinheiro das explicações também saiu do formato
americano ("132500.00" virou "132.500,00").

**Provado:** 16 testes com banco de verdade
(`tests/test_emissao_manual_banco.py`) e o caminho inteiro percorrido num
navegador — abrir a medição, ver o bloco, tentar registrar sem número
(recusado), registrar com número e código de verificação, e ver a nota
aparecer no quadro do contrato e na tela de notas emitidas com cada tributo em
sua coluna.

⚠️ **O que continua faltando para a emissão AUTOMÁTICA** (item 6 do roteiro):
inscrição municipal, credenciamento, token e códigos de serviço da empresa que
vai operar em Petrolina. Nada disso trava o manual.

### O reajuste, e a tabela do INCC que o sistema mantém sozinho — 09/09/2026

Migração **050**. Pedido dele: *"dentro do cadastro do contrato a gente precisa
fazer alguma configuração que permita prever o recebimento de reajustes."*

**A data-base é CAMPO, e não regra — porque muda por contrato.** Ele foi
explícito: pode ser a do orçamento OU a da proposta da licitação. Fixar uma das
duas no código erraria metade dos contratos, e erraria num sentido perigoso: o
valor sairia calculado, com cara de certo, e ninguém confere um número que o
computador deu. Agora o contrato diz qual data é, e **de onde ela veio** — que
é a primeira coisa que o órgão pergunta quando contesta.

Contrato sem data-base própria **herda a da obra**, e a tela diz que herdou.
Sem isso, todo contrato antigo apareceria como "não configurado" mesmo com o
dado já no sistema.

**O direito nasce depois da periodicidade** (12 meses, como ele descreveu, e
configurável). Antes disso o sistema recusa dizendo quantos meses faltam, em
vez de calcular um valor que ainda não é devido.

**A conta acumula mês a mês, e começa no mês SEGUINTE à data-base**: a
data-base é o ponto zero, o mês dela já está dentro do preço contratado, e
incluí-lo cobraria um mês a mais. Dá para conferir a diferença: 1% ao mês por
doze meses é 12,68%, não 12% — e é a diferença entre os dois que aparece na
conta do contrato.

**Mês faltando na tabela vira RECUSA, não número menor.** Se a série do índice
não cobre o período inteiro, o sistema diz quais meses faltam e manda buscar ou
lançar. Calcular com metade da série daria um valor a menos que passaria
despercebido — que é justamente o erro que ninguém pega.

**A conta sai escrita por extenso**, em português: *"INCC-DI acumulado de
02/2025 a 01/2026 (12 meses) = 12,6825%. Reajuste = 100.000,00 × 12,6825% =
12.682,50."* É o que se manda para o órgão quando ele pergunta de onde saiu o
número.

**O valor é EDITÁVEL na hora de virar título**, porque ele avisou: *"pode ser
que o órgão tenha algum entendimento e mude algum centavo"*. O sistema estima;
quem fecha é o órgão. O título guarda o **previsto** ao lado do **lançado**,
então a diferença fica visível em vez de sumir. E o reajuste **não pode ser
gerado duas vezes** — dois cliques cobrariam o reajuste em dobro.

### A tabela do INCC, mantida pelo próprio sistema

Ele pediu: *"já coloque aí dentro da programação do sistema ele fazer essa
busca, atualizar a tabela e permitir todos esses cálculos."*

Está em **Configurações › "Índices (INCC)"**. O INCC é calculado pela FGV, e o
serviço de dados dela é licenciado — contrato, chave e conta a pagar. O **Banco
Central republica a série de graça** no SGS, em API pública e sem cadastro: o
INCC-DI é a série **192**, que é a que ele confirmou como usada nos contratos
da BWS. (O INCC tem três versões — DI, M e 10 —, com apurações diferentes;
usar a errada dá valor errado com cara de certo, então a série está escrita no
código com o nome por extenso.)

Três decisões que valem registro:

- **A busca é pelo BOTÃO, nunca no start do serviço** — mesma regra das
  migrações, e pelo mesmo motivo: uma chamada externa no boot derrubaria o
  monorepo inteiro se o Banco Central estivesse fora do ar.
- **A coleta nunca sobrescreve o que foi lançado à mão.** O INCC-DI do mês só
  sai por volta do dia 25, e num fechamento apertado alguém vai digitar o
  número do boletim da FGV. Se a coleta passasse por cima, apagaria a correção
  sem avisar ninguém. A tabela mostra qual linha é qual.
- **Guarda a variação do mês, não o acumulado.** Quem guarda variação produz o
  acumulado de qualquer período; quem guarda acumulado não consegue voltar — e
  reajuste é discussão com o órgão, então a conta tem de ser reproduzível dois
  anos depois.

⚠️ **A primeira chamada de verdade ao Banco Central só acontece no Render.** A
saída para a internet do ambiente onde o código foi escrito é filtrada e
bloqueia o endereço. O que ficou provado aqui foi o caminho do ERRO — a tabela
continua intacta e a tela explica em português o que houve — e a gravação, com
um dublê no lugar da rede. O caminho de sucesso contra o serviço real, não.

**Dois defeitos corrigidos no caminho**, os dois de leitura: o quadro do
contrato mostrava **"A receber: −R$ 465.000,00"** quando entrava dinheiro sem
nota emitida. Isso não é dívida ao contrário, é outra coisa — e das que a
contabilidade precisa ver. Agora "a receber" nunca é negativo e apareceu um
quadrinho **"Recebido sem nota"**. E o erro do Banco Central despejava dez
linhas de traçado técnico na tela; agora o detalhe vai para o registro e a
pessoa lê uma frase.

**Provado:** 25 testes com banco de verdade (`tests/test_reajuste_banco.py`) e
o caminho inteiro num navegador — informar a data-base, ver a previsão do
contrato, gerar o reajuste de uma medição com valor editado, ver o título
nascer correlacionado e o quadro somar certo, lançar um mês do índice à mão, e
tentar buscar no Banco Central com a rede bloqueada.

### A Agenda do ERP — 09/09/2026

Migração **051**. Está em **Obras › "Agenda"**, e o número aparece na porta de
entrada do ERP.

**Por que ela existe.** Quatro coisas construídas antes dela sabiam calcular a
própria data e não tinham onde AVISAR: o aniversário do reajuste da obra, a
conferência mensal dos equipamentos locados, o vencimento das certidões e o fim
da vigência do contrato. Um alerta que mora dentro da tela que a pessoa só abre
quando já lembrou do assunto não é alerta, é enfeite. O que faltava era um
lugar que se abre de manhã.

**Cada aviso tem prazo próprio, e cada prazo tem motivo:**

| Assunto | Avisa antes | Por quê |
|---|---|---|
| Aniversário de reajuste | 45 dias | dá tempo de juntar índice, calcular e protocolar |
| Fim da vigência | 60 dias | aditivo de prazo não se pede na véspera |
| Certidão | o que o tipo mandar | federal se tira no dia; alvará leva semanas |
| Conferência de locação | no mês | a resposta é sobre aquele mês |

**O aviso deduzido é RECALCULADO, não acumulado.** Cada um tem uma chave
estável, então sincronizar dez vezes no mesmo dia não empilha dez avisos — e o
que deixou de valer (certidão renovada, contrato encerrado) **some sozinho**.
Isso não é detalhe: agenda que acumula aviso velho é agenda que ninguém abre, e
uma agenda em que não se confia é pior que nenhuma, porque dá a sensação de que
alguém está olhando.

**Três coisas nunca somem, cada uma por um motivo diferente:** o RESOLVIDO é
histórico (quem tratou, quando, e o que escreveu); o DISPENSADO é decisão — se
voltasse, a pessoa dispensaria de novo, para sempre; e a ANOTAÇÃO manual
ninguém deduziu, então ninguém pode deduzir que sumiu.

**Dispensar exige motivo.** Três meses depois, "não se aplica" sem explicação é
indistinguível de esquecimento — e é justamente o que alguém vai querer
entender quando o problema aparecer.

**Só a certidão MAIS NOVA de cada tipo conta.** A anterior vencida é histórico;
avisar sobre ela seria avisar sobre um problema já resolvido.

**Um gerador com defeito não derruba a agenda inteira** — o resto dos avisos
continua valendo e a falha fica dita.

**Dois defeitos achados enquanto eu olhava a tela**, e os dois valem a pena
registrar porque a classe se repete:

1. **A opção "ver também o que vem depois" não mostrava nada.** Os geradores
   filtravam pela janela de aviso, então o que ainda não era hora nem chegava
   a existir. Corrigido invertendo a responsabilidade: os geradores descrevem o
   calendário INTEIRO e a leitura decide o que aparece. É o que transforma isto
   num calendário em vez de uma caixa de alarmes.
2. **A recusa do servidor custava o que a pessoa tinha digitado.** Dispensar
   sem motivo era recusado (certo) com a janela já fechada (errado): a mensagem
   aparecia atrás e quem escreveu meia frase começava do zero. Agora a janela
   volta preenchida, com o erro escrito em cima.

**Provado:** 26 testes com banco de verdade (`tests/test_agenda_banco.py`) e a
tela percorrida num navegador contra os dados de demonstração — que já trouxe
três conferências de locação em atraso e um certificado de FGTS vencendo em
sete dias, sem ninguém cadastrar nada para o teste.

⚠️ **A sincronização roda ao abrir a tela da agenda.** Hoje são quatro
consultas curtas e o custo não aparece; se um dia pesar, ela vira tarefa
separada — está no roteiro, junto com o resto do trabalho pesado que precisa
sair das telas.

### Empreita: retenção de garantia e alçada por valor — 09/09/2026

Migração **052**. Duas coisas que estavam no roteiro desde o começo.

**A RETENÇÃO DE GARANTIA** é o costume da construção: guarda-se uma parte de
cada medição — na BWS, 5% — e devolve-se no fim, quando o serviço passou pelo
período de garantia. Serve para o dia em que o empreiteiro some e o reparo
fica com a obra.

O defeito que ela corrige é sempre o mesmo na planilha: retém-se direitinho
por doze medições e, no fim, **ninguém sabe quanto ficou retido nem quando
devolver**. O dinheiro fica parado, o empreiteiro cobra, e alguém refaz a conta
de memória.

Agora o contrato diz o percentual, cada medição desconta sozinha, e o valor a
pagar já sai líquido. Numa empreita de 180 mil com três medições, os 6.750
retidos aparecem num quadrinho próprio, e quando o contrato termina a tela diz
**"o serviço terminou — é hora de devolver"**.

**Três decisões que valem registro:**

1. **A garantia incide sobre o MEDIDO, não sobre o líquido.** Ela é uma parte
   do serviço executado; o adiantamento é dinheiro que já saiu. Calcular sobre
   o líquido faria a retenção encolher justamente na medição que abate
   adiantamento — e no fim do contrato faltaria garantia.
2. **O valor retido fica GRAVADO na medição**, não recalculado pelo percentual
   atual. O percentual pode mudar por aditivo, e a medição de março tem de
   continuar dizendo quanto foi retido em março. Guardar só o percentual faria
   a conta do passado mudar sozinha — que é como se perde uma discussão com o
   empreiteiro.
3. **A devolução vira TÍTULO A PAGAR**, não acerto de planilha: passa pela
   mesma aprovação, a mesma baixa e o mesmo comprovante de qualquer pagamento,
   porque é dinheiro saindo. Não pode ser feita duas vezes, e antes do fim do
   contrato exige motivo escrito — é o caso em que alguém vai perguntar por
   quê, meses depois.

Uma lista nova responde a pergunta que a planilha não responde: **de quem a BWS
ainda está com garantia na mão**, e quais contratos já terminaram.

**A ALÇADA POR VALOR** fecha um buraco: antes dela, uma empreita de oitocentos
reais e uma de oitocentos mil passavam pela mesma porta — qualquer perfil de
obra aprovava as duas. As faixas nascem assim:

| Até | Quem aprova |
|---|---|
| R$ 50.000 | supervisor, gestor, financeiro e direção |
| R$ 200.000 | gestor, financeiro e direção |
| acima | só a direção |

**Elas são TABELA, não número no código**, porque o teto muda com o tamanho da
empresa — e quando mudar, quem muda é o dono. As faixas iniciais reproduzem o
que já valia para o contrato pequeno e só estreitam o de cima: migração que
muda quem pode o quê sem avisar é migração que quebra a operação na segunda de
manhã.

**O aditivo entra na conta**: contrato de 40 mil aditivado para 60 mil sai da
faixa do supervisor. Senão bastaria cadastrar pequeno e aditivar depois.

**Uma coisa que a devolução respeita, e é regra do ERP inteiro:** dado bancário
vive no CADASTRO, nunca no lançamento. Quando o prestador tem uma única conta
homologada, o sistema usa essa; com mais de uma, quem escolhe é a pessoa —
adivinhar aqui é escolher para onde o dinheiro vai.

**Provado:** 19 testes com banco de verdade
(`tests/test_empreita_garantia_banco.py`) e o caminho inteiro num navegador,
contra uma empreita de 180 mil com três medições: ver a garantia acumulada,
devolver, e o título nascer com o valor certo.

### O certificado digital da empresa — 09/09/2026

Migração **053**, em Administração › Empresas › "Emissão de nota".

**O problema, do jeito que ele acontece:** o arquivo .pfx vive no computador
de alguém, com a senha num papel ou numa conversa antiga. Aí ele vence num
sábado, ninguém sabe, e a obra para de faturar na segunda-feira.

Duas coisas já construídas dependiam dele. A **emissão automática** da nota —
no padrão nacional a declaração vai ASSINADA, e sem certificado não há
assinatura. E a **agenda**, onde ele era o quarto aviso prometido que ficou de
fora justamente porque o certificado não tinha onde morar. Agora estão os
cinco.

**Três decisões que valem registro:**

1. **O arquivo e a senha vão CIFRADOS**, com a mesma chave que já protege a
   senha de e-mail — a que mora na Environment do Render e nunca no banco.
   Certificado digital é a **assinatura da empresa**: quem o tem, assina no
   nome dela. Uma cópia do banco não pode bastar. E **sem a chave o sistema
   recusa guardar**: a alternativa — guardar em claro "só desta vez" — é como
   uma assinatura de empresa vaza sem ninguém perceber.

2. **A validade é lida de dentro do arquivo, nunca digitada.** Campo de data
   que a pessoa preenche é campo que ela erra ou esquece de atualizar — e aqui
   o erro só apareceria no dia em que a nota não sai. De quebra, abrir o
   arquivo **prova que a senha está certa**: certificado que não abre não
   entra, e a mensagem diz o que quase sempre é ("confira a senha").

3. **O arquivo nunca volta pela tela.** A tela mostra titular, CNPJ, validade e
   emissor; os bytes só saem por dentro, para quem vai assinar. Não existe rota
   de download — o que não tem porta não é arrombado.

**Duas recusas que evitam erro caro:** certificado de outro CNPJ é recusado
(trocar os arquivos de duas empresas faria a nota sair assinada pelo CNPJ
errado — difícil de descobrir, caro de desfazer), e certificado já vencido não
entra (guardá-lo criaria a impressão de que a empresa está em dia).

**O anterior não é apagado**, vira histórico: a nota assinada em março foi
assinada com AQUELE certificado, e um dia alguém vai perguntar com qual.

**O aviso na agenda sai 45 dias antes**, porque certificado se renova com a
contadora e isso leva dias. Quando o certificado é substituído, o aviso
**fecha sozinho** — não fica um velho ao lado do novo.

**Provado:** 15 testes com banco de verdade
(`tests/test_certificado_banco.py`, que fabrica um A1 de verdade em memória
em vez de versionar um .pfx no repositório — certificado versionado é
certificado vazado, mesmo de teste) e o caminho inteiro num navegador: senha
errada recusada com a frase certa, senha certa guardando, a validade lida do
arquivo aparecendo na tela, e o aviso nascendo na agenda.

**Um defeito corrigido no caminho:** a confirmação "certificado guardado"
aparecia no painel que era redesenhado logo em seguida — a frase morria antes
de ser lida, que é o mesmo que não ter avisado.

### As solicitações passam de 500 — e os números do topo pararam de mentir — 09/09/2026

A tela de Solicitações trazia os **500 títulos mais novos e não dizia**. O
corte em si era o menor dos três problemas.

**O primeiro: o filtro de situação não alcançava o que era antigo.** Ele era
aplicado depois, sobre os 500 já trazidos. Filtrar por "bloqueado" não achava
nada se os 500 mais novos não tivessem nenhum — mesmo havendo um bloqueado
desde o começo do ano. A pessoa concluía que não havia nenhum. Agora o filtro
entra na consulta, que é onde filtro mora.

**O segundo, e o mais grave: os quadrinhos do topo somavam só esses 500 e se
apresentavam como "total".** Uma lista cortada é um incômodo; um total que
soma metade da base e se chama total é um **número que mente** — e ninguém
confere um número que o sistema deu. Hoje os oito quadrinhos somam o filtro
inteiro, e o rótulo diz "no filtro inteiro". Quando você liga um filtro que
acontece na tela (obra, credor, dedutibilidade), eles voltam a contar o que
está visível e o rótulo muda para "no que está na tela" — porque a alternativa
seria mostrar um número que não corresponde à lista embaixo dele.

**O terceiro: as caixinhas do filtro contavam só o carregado.** Uma situação
sem nenhum registro na página aparecia "zerada", em cinza — o que desencoraja
o clique justamente quando existem registros mais antigos. Agora a contagem
vem da base inteira.

**Como a lista cresce agora:** um botão "Carregar mais" que **acrescenta** em
vez de trocar de página. Acrescentar e não paginar foi escolha: os filtros de
obra, credor e dedutibilidade acontecem no navegador, sobre o que está
carregado — trocar de página faria eles enxergarem só a página nova, e o
resultado seria pior que o corte que estamos consertando.

E a tela **diz sempre onde está**: "Mostrando 200 de 240" quando falta, "todas
as 240 estão na tela" quando não falta. O pior de uma lista cortada não é o
corte — é a pessoa não saber que houve corte e decidir achando que viu tudo.

**A regra que ficou escrita** (`core/comum/paginacao.py`): a consulta filtrada
é montada UMA VEZ e serve às três perguntas — a página, a contagem e as somas.
Elas não podem divergir porque não existem separadas. É o mesmo princípio do
escopo de obra: um caminho só. O escopo, aliás, continua valendo nas três — se
valesse só na lista, o total do topo entregaria o valor de obras que a pessoa
não pode ver.

⚠️ **Só a tela de Solicitações foi convertida.** As outras listas continuam
com corte silencioso (Notas fiscais, Notas emitidas, Arquivo, Agenda,
Conciliação e Extratos em 500; Empreitas, Locações, Despesa com colaborador e
Movimentações em 300). Nenhuma incomoda no volume de hoje — a de solicitações
incomodava. Estão listadas no `ROTEIRO.md`, e todas usam o mesmo ajudante
quando chegar a vez.

**Provado:** 15 testes com banco de verdade (`tests/test_paginacao_banco.py`),
incluindo os dois defeitos antigos, o escopo por obra valendo nas três
perguntas e a conferência de que nenhuma página repete ou pula registro. E a
tela percorrida num navegador com 240 solicitações: carregar mais, chegar ao
fim, e filtrar por "bloqueado" achando o mais antigo de todos.

### A tela de saúde do sistema — 10/09/2026

Migração **054**, em Configurações › **"Saúde do sistema"**.

**Por que ela existe.** Em 08/09 o dono perguntou se o sistema aguenta crescer,
e a resposta que dei foi de raciocínio: "o gargalo é a máquina compartilhada,
não o tamanho da base". Era provavelmente certa, mas era um argumento, não uma
medição. E a próxima pergunta dele vai ser sobre **gastar** — trocar de plano
no Render, subir o banco. Decisão de gastar não pode ser palpite.

**O que a tela mostra:** memória em uso contra o teto do plano (com o pico), o
tempo médio de abertura das telas, quantas passaram do limite em que a pessoa
percebe que esperou, quantas falharam, o tamanho do banco e quanto dele é
documento.

**As telas lentas saem ordenadas pelo TEMPO TOTAL, não pela média.** Uma tela
de três segundos aberta uma vez por mês incomoda menos que uma de meio segundo
aberta duzentas vezes por dia. O que se quer consertar é onde a equipe espera
mais no fim das contas — e a média sozinha aponta para o lugar errado.

**Como a medição é feita, e os três cuidados:**

1. **Medir não pode custar mais que o que se mede.** Os tempos se acumulam na
   memória do processo e descem ao banco de minuto em minuto, **agregados por
   dia e por rota**. Uma linha por requisição faria a tabela de medição virar,
   ela mesma, o problema que veio medir.
2. **A gravação SOMA em cima do que já existe**, porque o processo reinicia a
   cada 150 requisições (`--max-requests`) e o dia é montado em pedaços.
3. **A medição nunca derruba uma tela.** Os dois ganchos estão embrulhados: se
   a gravação falhar, o número se perde e a vida segue. Sistema que cai por
   causa do próprio termômetro é pior que sistema sem termômetro.

**Dois defeitos achados enquanto eu olhava a tela:**

- Uma consulta do painel que falhasse **apagava o painel inteiro**: no
  Postgres, uma consulta com erro aborta a transação e todas as seguintes
  falham junto. Uma tabela ainda não criada deixaria a tela em branco — e
  painel vazio faz a pessoa achar que o sistema parou. Agora cada leitura vive
  no seu ponto de salvamento e falta só o pedaço que falhou.
- A contagem de linhas por tabela mostrava **"0 linhas"** para tabelas que o
  Postgres ainda não analisou. Ao lado de uma tabela de 300 KB, "0 linhas" é
  uma afirmação falsa. Agora, quando não se sabe, a tela mostra um traço.

**Nenhuma dependência nova.** A memória é lida de `/proc/self/status`;
acrescentar biblioteca para ler um arquivo de texto seria caro pelo que
entrega.

**Provado:** 17 testes com banco de verdade (`tests/test_saude_banco.py`),
incluindo mil chamadas virando uma linha, o banco fora do ar sendo engolido, e
a ordenação por tempo total. E a tela aberta num navegador **depois de passear
por oito telas de verdade** — os números que apareceram nasceram de uso, não de
dado inventado: 93 aberturas, 35 ms de média, 186 MB de memória de 2 GB.

### Petrolina sai da conta — 10/09/2026

Palavras dele: *"esqueça por enquanto credenciamento Petrolina. É uma empresa
futura."*

O que isso muda, na prática: **a emissão automática de nota deixa de estar
bloqueada.** Ela estava esperando inscrição municipal, credenciamento, token e
códigos de serviço de Petrolina — e nada disso é necessário para a **BWS no
Eusébio**, que já tem os três primeiros e agora tem também o certificado
digital (migração 053).

Fica registrado para não se perder: o desenho de duas empresas em municípios
diferentes, uma por API e outra manual, **continua valendo** e está construído
(migração 047). Ele simplesmente não tem urgência enquanto a segunda empresa
não existir.

⚠️ **O que continua sem verificação:** a primeira chamada real ao serviço do
município só acontece no Render. A saída de internet do ambiente onde escrevo
é filtrada — foi assim com o Banco Central, e será assim com a prefeitura.

### A ficha do título vira card, e as telas passam a se ligar — 10/09/2026

Duas coisas que estavam no ROTEIRO desde o começo e nunca tinham vindo.

**1. O detalhe do título deixou de ser janela.** Ele existia, mas abria numa
janela por cima da tela e **só com clique duplo** — que ninguém adivinha.
Agora um clique na linha expande o card ali mesmo, embaixo dela: quem está
conferindo não perde o lugar da lista, fecha e continua de onde estava. Tudo
que já havia continua: apontamentos, parcelas, pagamentos, rateio, retenções,
anexos, assinaturas e o histórico completo.

A janela **não morreu** — ficou com duas funções que são dela: os formulários
(reclassificar, alterar parcelas, desfazer baixa) e o caso do endereço direto
(`?titulo=N`, que vem da parcela de locação) cair num título que os filtros de
hoje não mostram: aí não existe linha para expandir.

**2. Encadeamento.** O que o dono pediu como *"conexão database do Pipefy"*:
clicar na obra, na conta, no credor ou na compra e ir para o cadastro. Vale na
lista de solicitações (obra e credor) e dentro da ficha (credor, conta, obra,
cada obra do rateio, e o pedido de compra que originou o título). As quatro
telas de destino passaram a aceitar o registro pelo endereço e já abrem nele:
`/erp/obras?obra=N`, `/erp/configuracoes?conta=N#plano`,
`/erp/suprimentos/fornecedores?fornecedor=N`,
`/erp/suprimentos/pedidos?pedido=N`.

**O elo respeita a permissão do destino.** Um financeiro não vê o link para o
pedido de compra, porque a tela de pedidos é de ADMIN e diretoria — link que
responde "sem permissão" é pior que texto puro, promete uma porta que não
abre. A trava continua sendo o `@permissao` da rota; isto é só a tela não
oferecer. O helper é `elo(tipo, id, texto)` no `erp_base.html`, e serve
qualquer tela daqui para frente.

⚠️ **O que isso quebrou e foi consertado na hora:** a tela de INÍCIO não
recebia `pode` no molde dela. Como o `erp_base.html` passou a ler
`pode.ver_suprimentos`, a porta de entrada do ERP inteiro respondeu 500. Quem
pegou foi a homologação com banco de verdade, antes de sair daqui. Está com
teste próprio agora (`test_a_porta_de_entrada_tambem_conhece_as_permissoes`).

### O Arquivo passou a ler o documento — 10/09/2026

Item 3 da gestão de documentos, o que o dono descreveu como *"um ambiente onde
eu pudesse simplesmente jogar esse documento, ele fosse interpretado, lido, e
a partir dali categorizado, renomeado e salvo"*.

Em Administração › Arquivo › Guardar documento: escolhe o arquivo, aperta
**"Ler o documento"** (com uma dica opcional, tipo "é a CND do FGTS da BWS") e
o formulário volta preenchido — tipo, dono, emissão, validade, competência,
referência e o nome padronizado. A pessoa confere e grava.

Decisões que estão no código e não se mudam sem motivo:

- **Ler não é guardar.** A leitura não grava nada. Documento arquivado no tipo
  errado some do conjunto que o cliente pede na medição, e ninguém descobre
  até o dia da entrega.
- **A pergunta sai do catálogo QUE ESTÁ NO BANCO**, não de uma lista fixa no
  código. Tipo novo criado pela empresa hoje entra na leitura de amanhã.
- **Não achar o dono é resposta válida.** A comparação exige CNPJ/CPF igual ou
  nome que se contenha — nunca "o mais parecido". Quando não acha, a tela diz
  qual nome o documento traz e manda escolher. Pendurar no parecido faria o
  documento sumir da busca de quem procura.
- **Validade anterior à emissão é leitura trocada**: descartada, com a
  confiança rebaixada. Gravá-la faria o aviso de vencimento nascer errado.
- **A leitura diz o que ela mesma não resolveu** ("falta você preencher: até
  quando vale"). Sugestão que se apresenta como certeza é pior do que campo em
  branco, porque ninguém confere.
- **O texto do documento é guardado junto.** Extrair na entrada é barato;
  reprocessar depois, para poder buscar dentro do documento, seria caro. A
  busca do Arquivo já olhava esse campo — agora ele vem preenchido.

Dois buracos que apareceram no caminho e foram fechados: os tipos de documento
de **PESSOA** e de **PARCEIRO** não tinham lista de dono na tela (dizia "este
tipo ainda não tem lista aqui"), então metade do catálogo não tinha onde ser
pendurada. Agora têm, por um endereço próprio do Arquivo — e a **lista de
colaboradores só sai para quem enxerga documento PESSOAL**, a mesma faixa de
sigilo do módulo.

⚠️ **O que NÃO foi verificado:** a chamada real ao serviço de IA. Não há chave
da OpenAI neste ambiente. O caminho de erro foi exercitado no navegador (a
tela diz "leitura automática indisponível — preencha os campos manualmente" e
nada quebra), e o caminho de sucesso foi exercitado ponta a ponta com a IA
dublada: ler → preencher → guardar com o nome padronizado → achar o documento
buscando por uma palavra de DENTRO dele. O que falta provar é o acerto do
modelo contra documento de verdade, e isso só acontece no Render.

### A fila de trabalho pesado — 10/09/2026 (migração 055)

Nasceu da pergunta do dono em 08/09/2026 sobre o sistema aguentar crescer. A
resposta que rende mais não é máquina maior: é **parar de fazer trabalho
pesado enquanto alguém espera a tela**.

O que era trabalho pesado no clique: importar cem cards do Pipefy (cada um com
consulta e anexos para baixar) e recalcular a agenda inteira ao abri-la. Cada
um desses segurava UMA das quatro linhas de atendimento do serviço — que é o
mesmo serviço dos outros treze módulos. O sistema ficava pesado para todo
mundo e ninguém entendia por quê.

Agora o clique enfileira e volta na hora. Decisões que estão no código:

- **A fila vive no BANCO.** O serviço se reinicia sozinho de tempos em tempos
  (a faxina de memória do gunicorn). Fila na memória perderia o trabalho no
  meio, calada.
- **Uma linha de trabalho só.** Duas fariam duas importações grandes disputar a
  mesma máquina de 2 GB — o problema que viemos resolver, com outro nome.
- **Quem morre no meio volta para a fila.** O sinal de vida (`batida_em`) é o
  que separa "está trabalhando" de "morreu". Sem ele um trabalho ficaria
  "executando" para sempre.
- **Tentativa tem teto** (três), e há trabalho que **não repete nenhuma vez**:
  emitir nota. Repetir criaria duas notas de verdade na prefeitura.
- **A agenda abre com o que já está calculado** e manda recalcular por trás;
  quando termina, a lista se refaz sozinha. E dez pessoas abrindo a agenda não
  criam dez recálculos iguais.

Acompanhamento em Configurações › "Trabalhos em segundo plano": o que está na
fila, o que terminou, o que falhou, e o botão de tentar de novo.

⚠️ **A linha de fundo fica DESLIGADA na suíte** (`ERP_TAREFAS=0` no
`tests/conftest.py`): ela atravessaria os testes mexendo no banco por fora da
transação que cada teste desfaz. A fila continua sendo provada — os testes
enfileiram e mandam executar na hora.

### A nota fiscal sai sozinha — 10/09/2026 (migração 056)

Item 6 de `MEDICOES_E_NOTAS.md`, destravado quando Petrolina saiu da conta.
Botão **"Emitir agora"** na medição, dentro do quadro do contrato.

A ordem importa e está no código:

1. **Confere o cadastro ANTES de tocar em número.** Descobrir no meio que falta
   o CNO obrigaria a queimar um número por erro de cadastro. A tela mostra a
   lista do que falta, em português, com onde resolver.
2. **Reserva o número da declaração**, que é NOSSO — no padrão nacional quem
   numera a DPS é quem emite; a prefeitura devolve o número da NOTA.
3. **Assina com o certificado A1 da empresa, em memória.** O `.pfx` nunca vira
   arquivo em disco: arquivo escrito para "só assinar uma nota" sobrevive ao
   processo, entra em backup e vaza a assinatura da empresa.
4. **Envia pelo canal NACIONAL** (o ABRASF tem data para acabar) e guarda o
   número da nota, a chave de acesso, o identificador de processamento e o
   **XML anexado ao título**.
5. **Falhando, o número fica QUEIMADO com o motivo** e não volta para a fila. A
   prefeitura pode ter recebido a declaração e só a resposta ter se perdido.

Duas mensagens de erro, de propósito: o motivo GRAVADO guarda o texto técnico
inteiro (é o que se manda para o suporte da prefeitura); a frase que vai para a
TELA é em português. Despejar "ProxyError: Max retries exceeded" na cara de
quem está faturando não ajuda ninguém a decidir o que fazer.

**O que entrou junto, porque a declaração exigia:** o endereço do tomador. O
cadastro do cliente só tinha município e UF — bastava para pagar, não para
emitir. Agora tem CEP, logradouro, número, bairro e código IBGE, e a **consulta
de CNPJ na Receita preenche sozinha** ("Buscar na Receita" no cadastro do
fornecedor). Ela completa o que está em branco e **não sobrescreve** o que
alguém corrigiu à mão.

⚠️ **A primeira conversa real com a prefeitura só acontece no Render.** Aqui o
serviço do município é dublado nos testes, e no navegador o caminho de erro foi
exercitado de ponta a ponta: número reservado, emissão recusada pela rede
bloqueada, número queimado com motivo, e a tela de notas emitidas mostrando
"Falhou". O caminho de sucesso contra o serviço de verdade, não.

### O documento que nunca foi arquivado — 10/09/2026 (migração 057)

Itens 6 e 7 de `GESTAO_DOCUMENTOS.md`. O aviso que existia olhava para
documento que VAI VENCER. Faltava o outro lado, e é o que faz perder licitação
e atrasar medição: o documento que **nunca entrou**.

A diferença importa. Certidão vencida pelo menos existe e o sistema sabe de
quando é. A ausência é silêncio — ninguém repara até o dia em que o cliente
pede a pasta da medição e ela sai pela metade.

Agora o recálculo da agenda percorre obra por obra e empresa por empresa,
conferindo o bloco FISCAL das duas últimas competências e a HABILITAÇÃO de cada
empresa ativa, e avisa dizendo QUAIS documentos faltam. Só é viável porque o
recálculo passou a rodar em segundo plano (migração 055).

Detalhe que quase passou batido: a conferência do sistema roda **com todas as
faixas de sigilo**. Sem isso ela enxergaria só a faixa aberta e diria que a
pasta fiscal está completa quando está vazia — quase tudo nela é restrito. O
que sai daí é o NOME DO TIPO que falta ("folha de pagamento"), que é entrada de
catálogo, não conteúdo; nenhum documento, nome de pessoa ou valor atravessa.

**Os botões saíram da tela do Arquivo e foram para onde a pessoa está:** na
ficha do título (documentação fiscal daquela obra e competência, medição,
dossiê da obra), na aba Documentos da obra, e na ficha da empresa (habilitação
e cadastro como fornecedor).

⚠️ **Um defeito antigo apareceu no caminho e foi consertado:** quando o
certificado digital virou aviso (migração 053), a lista de origens do filtro da
agenda ficou para trás e o aviso novo não tinha como ser filtrado. Nada
quebrou, então ninguém viu. Agora a lista sai do servidor, de um lugar só.

### Cadastro e arquivo, num gesto só — 10/09/2026

Pedido do dono, e mais do que um pedido: um princípio para o sistema inteiro.
*"Matariamos duas ações. Assim não precisaria cadastrar dados e noutra
circunstância arquivar documentos. (…) Cadastros e arquivo estarem associados
quando fizer sentido."*

A obra é o primeiro caso. Na aba Documentos da obra existe agora uma área de
**jogar o documento**: o sistema lê, arquiva com nome padronizado e mostra, na
mesma tela, o que ele preencheria no cadastro — campo a campo, com um botão só
no fim ("Arquivar e preencher").

Três regras estão no código e não se mudam sem motivo:

1. **Cada tipo de documento só preenche o que ele PROVA.** Uma licença
   ambiental não define valor de contrato, por mais que a IA leia um número lá
   dentro. A lista por tipo é uma TRAVA: o que não está nela não é gravado nem
   que a tela mande. Matrícula → CNO e endereço; ART → ART, responsável
   técnico e CREA; contrato → número, valor, objeto, contratante, vigência,
   prazo, data-base, índice, retenção; OS → ordem de serviço e início; apólice
   → seguro e vigência. Diário de obra e projeto não preenchem nada, e a tela
   diz isso em vez de ficar calada.
2. **O que já está preenchido não é sobrescrito sozinho.** Campo em branco
   entra marcado; campo com valor diferente vira CONFLITO, entra desmarcado e
   mostra os dois lados. Trocar calado o que a pessoa digitou é a maneira mais
   rápida de o sistema perder a confiança dela. Valor igual escrito de outro
   jeito ("AV. BRASIL, 100" e "Av Brasil 100") nem aparece para decidir.
3. **Quem grava é a pessoa**, e com o valor que ELA confirmou — ela pode ter
   corrigido a caixinha antes de gravar.

**O termo aditivo é caso à parte:** vira REGISTRO de aditivo, não sobrescreve o
contrato. O valor vigente é o original mais os aditivos, e é essa história que
o órgão pergunta quando questiona a medição. A vigência, sim, se atualiza —
porque é ela que manda nos alertas. Aditivo sem número é recusado, e o mesmo
número duas vezes também.

**Arquivar e preencher acontecem na MESMA transação.** Guardar o arquivo e
deixar o cadastro pela metade seria o pior dos dois mundos: a pessoa acharia
que fez e não teria feito.

Detalhe pequeno que foi consertado no caminho: a prévia do nome do arquivo
prometia um nome e o arquivamento entregava outro (a leitura resolvia o dono
pelo NOME da obra, e o padrão usa o CÓDIGO). Agora a prévia sai da obra em que
a pessoa está.

⚠️ **A chamada real à IA continua sem prova aqui** — não há chave neste
ambiente. O caminho inteiro foi exercitado no navegador com a leitura dublada:
ler um contrato, ver treze campos propostos (oito marcados, cinco em conflito),
gravar, e conferir no banco que só os oito entraram e que o documento ficou
arquivado com texto e trilha.

**Colaboradores entrou logo depois, no mesmo dia**, pelo mesmo caminho. Na
ficha da pessoa há a mesma área de jogar o documento: RG, carteira de trabalho,
ficha de registro, contrato de trabalho, termo de rescisão.

Duas regras são próprias do lado das pessoas, e existem porque aqui o erro caro
não é preencher campo errado — é preencher o cadastro da PESSOA ERRADA:

- **O CPF é CONFERIDO e nunca gravado.** Ele é a identidade: trocá-lo
  repontaria pagamento, despesa e histórico para outra pessoa. Quando o CPF do
  documento não bate com o do cadastro, a tela grita, nada entra marcado e o
  preenchimento fica **trancado** até alguém confirmar, numa caixinha, que
  aquele documento é daquela pessoa. O arquivo, esse, pode ser guardado assim
  mesmo — guardar não afirma nada sobre o cadastro.
- **Função só entra se já estiver cadastrada.** Criar função a partir de uma
  leitura multiplicaria "PEDREIRO", "Pedreiro" e "Pedreiro(a)" em um mês — e a
  diária de referência, que mora na função, viraria três diárias diferentes.
  Quando a função lida não existe, a tela diz o nome e manda cadastrar antes.

Duas coisas a mais que ficaram no comportamento: **ASO, certificado de NR e
ficha de EPI não alimentam cadastro nenhum** — eles valem pela VALIDADE, que já
vira aviso na agenda —, e o **termo de rescisão que traz a demissão fecha a
situação junto**, porque cadastro com data de demissão e situação ATIVO mente
para quem monta a folha do mês seguinte.

A área só aparece para quem pode arquivar **e** enxerga documento de sigilo
PESSOAL. O financeiro arquiva, mas não vê holerite: oferecer a ele "arquive o
ASO" seria oferecer o que ele não conseguiria abrir depois.

**O que ainda não foi feito, do mesmo princípio:** o lado do FORNECEDOR (cartão
CNPJ e contrato social preenchendo o cadastro do parceiro). Menos urgente — a
consulta à Receita, que entrou junto com a emissão automática, já resolve a
maior parte.

### A importação do Pipefy, antes de o dono migrar de verdade — 10/09/2026

Ele avisou que vai começar a usar: revisar cadastros, cadastrar empresa, contas
e obras, e **importar entre 50 e 70 títulos** das obras deste ano — com os
ANEXOS, que é o que ele pediu desde o começo. E perguntou se está tudo certo.

Fui ler o código em vez de responder de memória. O que achei:

**A busca dos anexos EXISTE e está ligada por padrão.** Ela lê o campo de
anexo do card, baixa cada arquivo e guarda preso ao título, com categoria (a
DANFE vira NOTA, o comprovante vira COMPROVANTE). Falha de um arquivo não
interrompe a importação — fica relatada com o motivo.

**Mas ela não tinha teste nenhum.** Um caminho que ninguém prova é um caminho
em que ninguém confia, e este ia ser exercitado pela primeira vez numa
migração de verdade. Agora tem: `tests/test_importacao_anexos_banco.py`, 21
casos, com o download dublado (não se baixa da internet numa suíte).

**O risco de verdade, e o que foi feito com ele.** A lista de campos de anexo
(`CAMPOS_ANEXO`) é FIXA: "anexos", "danfe", "comprovante"… Se o pipe tiver um
campo de anexo com outro identificador, os arquivos daquele campo simplesmente
não viriam — e o relatório diria "0 anexos" sem nada parecer errado. Silêncio
é o pior resultado possível numa migração: a SP entra parecendo completa e a
nota fiscal dela ficou para trás.

Agora o importador DENUNCIA campo de anexo desconhecido: o relatório mostra o
card, o rótulo do campo, quantos arquivos e o identificador técnico — que é o
que se precisa para incluí-lo. A denúncia só aparece se a pessoa pediu para
trazer anexos; quem desmarcou escolheu não trazer.

**O que ficou provado de comportamento, e vale saber:**

- O mesmo arquivo em dois campos do card vira UM anexo só: o armazenamento
  guarda por hash e não duplica dentro da mesma entidade.
- Arquivo acima de 20 MB é recusado com motivo, sem derrubar nada.
- Nome com "%20" na URL chega limpo; espaço vira sublinhado ao guardar.
- PDF e imagem são comprimidos antes de ir para o banco.

⚠️ **O que continua sem prova, e é honesto dizer:** nada aqui encostou no
Pipefy de verdade. `PIPEFY_API_TOKEN` precisa estar no Render, e a primeira
importação real é o teste. Recomendado a ele: começar com **três a cinco
cards** de uma obra, conferir os anexos na ficha do título, e só então soltar
os 70.

### Um lugar só para cadastrar obra, e a obra que nasce do documento — 10/09/2026

Ele foi cadastrar a primeira obra e esbarrou em duas coisas ao mesmo tempo.

**A primeira era um defeito de organização.** Havia DOIS formulários de "nova
obra": um em Configurações, com oito campos, e outro no painel de Obras, com
cinco. A mesma obra nascia completa ou pela metade conforme a porta de
entrada, e quem entrava pela porta curta nem sabia que a outra existia. Ele
resolveu na hora: *"se a gente tem o painel de obras, não tem mais que ter
obras em administração."*

Agora **só o painel de Obras cria obra**. O cartão "Obras" de Configurações
virou um ponteiro para lá — a âncora `#obras` continua existindo para não
quebrar link antigo. O formulário do painel ganhou o cadastro de identificação
inteiro (código, nome, contratante, CNPJ, contrato, objeto, município, UF,
CNO, valor e ISS) e, depois de criar, **abre a ficha da obra** para completar
vigência e tributação em vez de deixar a pessoa procurá-la na lista.

**A segunda era um pedido antigo, que ele lembrou aqui:** *"nós havíamos
conversado sobre a criação de obras a partir de um documento, da leitura de um
documento. Então isso ficaria associado a obras."* É o mesmo princípio de
"cadastro e arquivo juntos", só que sem cadastro para completar: com cadastro
para NASCER.

"+ Nova obra" abre em **A partir de um documento**. Manda o contrato (ou a
matrícula CNO, a ART, a ordem de serviço), o sistema lê, mostra o que entendeu
e, num clique, cria a obra e guarda o documento dentro dela. A aba
**Digitando** continua ali para quem não tem documento à mão.

Três decisões que sustentam isso:

1. **O CÓDIGO NÃO SE INVENTA.** "ESCPE18" é convenção da casa e não sai de
   documento nenhum. O sistema pergunta, mostrando os últimos códigos usados
   para a pessoa seguir o próprio padrão. Adivinhar geraria código plausível e
   errado — e código de obra entra em rateio, medição e nota fiscal; trocar
   depois é caro. O **nome**, sim, vem sugerido: sai do objeto do contrato
   (primeira oração) ou do contratante, e dá para editar antes de criar.
2. **OBRA DUPLICADA É PIOR QUE OBRA FALTANDO.** Duas obras para o mesmo
   contrato partem o histórico em dois: metade dos títulos numa, metade na
   outra, e nenhum relatório fecha. A criação **para** quando encontra obra com
   a mesma matrícula CNO (comparando só os dígitos, porque cada documento
   pontua de um jeito) ou o mesmo número de contrato. Para, mas não decide pela
   pessoa: contrato guarda-chuva com duas obras existe, e há uma caixinha "sei
   que é outra obra". A guarda confere o que VAI ser gravado, não o que a IA
   sugeriu — a pessoa pode ter corrigido o CNO na tela.
3. **A trava por tipo continua valendo**, igual à do preenchimento: documento
   que não prova um campo não grava esse campo, nem que a tela mande. E tudo
   acontece na MESMA transação — obra sem o contrato que a criou, ou contrato
   guardado numa obra que não chegou a existir, seriam os dois piores
   resultados possíveis.

⚠️ **Um defeito de verdade apareceu no caminho, e não era o assunto.** A tabela
de obras carrega DUAS colunas de alíquota de ISS: `aliquota_iss_pct`, que a
tributação, a tela de tributação e o cálculo da medição leem, e `aliquota_iss`,
mais antiga. O formulário de Configurações escrevia na **antiga**; a tela de
tributação escreve na **nova**; e a **emissão automática da nota lia justamente
a antiga**. Consequências, que ainda não chegaram a acontecer porque a BWS
segue em emissão MANUAL: obra cadastrada pela tela de tributação seria recusada
por "sem alíquota de ISS", e obra com as duas preenchidas diferentes mandaria à
prefeitura um percentual que ninguém viu na tela. Agora a emissão lê a nova e
só cai na antiga para obra que nunca passou pela tela de tributação, e obra
criada pelo painel nasce com as duas iguais. Sem migração: é código.

**O que ficou provado:** `tests/test_obra_do_documento_banco.py`, 21 casos com
banco de verdade e a leitura dublada — a rota antiga de Configurações não
existe mais, quem não configura não cria obra, código repetido é recusado, ler
não grava nada, criar e arquivar acontecem juntos, campo recusado não deixa
obra nem documento para trás, CNO pontuado de outro jeito é reconhecido como a
mesma obra, e a confirmação destrava.

⚠️ **A chamada real à IA continua sem prova aqui** — não há chave neste
ambiente, então a leitura é dublada em toda a suíte e no navegador.

**No navegador, com banco de verdade e a leitura dublada**, o caminho inteiro
foi percorrido: Configurações sem botão de nova obra e com o ponteiro; o painel
abrindo em "A partir de um documento"; onze campos na aba "Digitando"; o
documento lido propondo dezessete campos; a recusa por falta de código; a obra
criada com o documento guardado como
`CONTRATO-OBRA_CRECHEEUS26_268-2025_val-2027-01-15.pdf`; o mesmo documento de
novo travando por "mesmo número de contrato"; e a confirmação destravando.
Nenhum erro de JavaScript. Suíte inteira: **3.627 casos** com banco de verdade.

**Esta entrega NÃO tem migração** — as duas colunas de ISS já existiam. Nada a
apertar no botão do banco por causa dela.

### O primeiro contato de verdade com os cadastros — 10/09/2026 (tarde)

O dono foi usar o sistema e mandou seis coisas de uma vez. Ficam aqui porque
cada uma tem uma decisão dentro.

**1. O filtro de obras parecia repetir o nome.** *"Creche Swap, Espaço Creche
Swap."* Três telas escreviam código e nome colados, sem separador — e o código
da casa costuma SER o nome abreviado. Agora, quando um já contém o outro,
aparece só o mais completo; quando dizem coisas diferentes, os dois aparecem
com um "·" no meio. Vale para Contratos e medições, Agenda e Notas emitidas
(as outras telas já usavam o mesmo rótulo).

**2. O cadastro de conta bancária mostrava menos do que a tabela ao lado.** A
chave Pix aparecia na listagem e não no formulário — ficava para um segundo
momento que quase nunca chega. Agora entra junto. E o **banco deixou de ser
digitado de cabeça**: escolhe-se pelo nome numa lista de 118 instituições.

A lista **mora dentro do código** e funciona sem internet nenhuma — banco não
pode depender de o Banco Central estar no ar. Um botão em Configurações troca
essa base pela relação oficial de participantes do STR, e o que vier de lá fica
guardado no banco de dados. A lista embutida continua por baixo: se a relação
oficial de um dia não trouxer um código que já está numa conta cadastrada, o
nome não some da tela. Falha na busca não estraga nada: a lista que existe
continua valendo e a mensagem diz isso em português.

⚠️ **A lista embutida não é a relação oficial completa** — são os bancos e
instituições de pagamento que aparecem em conta e comprovante no Brasil. Banco
que faltar: aperta o botão, ou digita o código de três dígitos à mão, que
continua permitido. E o código é normalizado para três dígitos ("1" vira
"001"), senão a mesma conta apareceria com dois códigos conforme quem cadastrou.

⚠️ **O botão só se prova em produção** — este ambiente não alcança o
`bcb.gov.br`, exatamente como no INCC.

**3. Zerar as obras em Banco e limpeza.** *"Na parte de banco e limpeza eu vou
precisar zerar essas obras."* Isso apaga CADASTRO, e o botão até então
prometia o contrário. O desenho:

- As obras saíram da lista de "nunca sai" e ganharam **área própria**, que só
  ela as alcança. Nenhuma área de movimento leva obra junto, nem por engano de
  quem editar o arquivo amanhã — há teste para isso.
- A tela ficou com **dois blocos**: movimento em cima, e um bloco **vermelho**
  embaixo com o cadastro, dizendo com todas as letras que refazer custa horas.
- **O colaborador não sai junto.** Ele não é da obra: está numa obra hoje. A
  limpeza DESFAZ a ligação (colaborador → obra) e mantém a pessoa. A prévia
  mostra quantas pessoas serão soltas, antes de qualquer coisa.
- A recusa continua valendo: com título, medição ou documento apontando para a
  obra, a limpeza para e diz quais áreas faltam marcar.
- Entraram também as áreas que faltavam para isso ser alcançável: agenda,
  notas emitidas, contratos de obra, e as conferências de locação; a área de
  anexos passou a levar o catálogo de documentos junto.

**4 e 5. O cadastro do operador.** Duas reclamações, e a segunda escondia um
defeito antigo.

A primeira: marcar um grupo de contas funcionava, mas *"se eu tiver lá em cima,
não tem nada que me confirme que aquelas despesas estão marcadas"*. Agora o
cabeçalho do grupo É a caixinha, fica **verde** quando o grupo está todo
marcado e **âmbar** quando está pela metade, com a contagem ("47/48") ao lado,
e um resumo no alto ("83 de 140 marcadas"). Marcar o grupo com um filtro
digitado marca só o que está visível — do contrário incluiria conta que a
pessoa nem viu.

A segunda: *"dá uma melhoradazinha nessa listagem, elas estão muito espaçadas,
está ruim de visualizar"*. **Não era espaçamento: era um defeito de estilo.**
Toda caixinha de marcar dentro de um campo virava BLOCO — o quadradinho em cima
e o texto embaixo, duas linhas por opção — e o quadradinho ainda esticava para
a largura inteira do diálogo (860 pixels de "input"). Valia para a lista de
contas, a de obras designadas e a de permissões. Corrigido no estilo, num lugar
só. Com isso as contas passaram a caber em três colunas.

**6. Perfis de obra pré-configurados.** *"Toda a vida que eu selecionar o
administrativo de obra, que é o que mais tem rotatividade, já aparece isso."*
Administrativo de obra, supervisor de obra e gestor de obras já nascem com
custos de obra, pessoal e despesas administrativas marcados e o fundo fixo
liberado.

A receita mora **na tela**, não no servidor, e isso é decisão: assim tudo fica
à vista antes de salvar, desmarcar é um clique, e mudar a exceção de uma pessoa
não exige mexer no código. Ao EDITAR alguém, o que está marcado é o dela e só
muda se trocarem o perfil — e, quando troca, a tela diz o que pré-configurou.

**7. Arrastar o documento para dentro da tela do Arquivo.** *"Arrasto o
documento pra dentro daquele local e é feita a leitura do arquivo já, e aberta
a tela com as informações que você detectou."* Soltar o arquivo em **qualquer
lugar** da tela do Arquivo abre o formulário e dispara a leitura. A zona é a
tela inteira de propósito: com o arquivo no ar, procurar o retângulo certo é o
que faz a pessoa desistir e voltar para o botão. Um arquivo por vez — se
soltarem cinco, o primeiro entra e a tela DIZ que os outros ficaram de fora.

**Provado:** `tests/test_bancos.py` (27 casos) e os casos novos de
`tests/test_manutencao_limpeza_banco.py`, mais o caminho inteiro no navegador
com banco de verdade: filtro, cadastro de conta com Pix, pré-configuração por
perfil, grupo virando verde e âmbar, a prévia da limpeza de obras recusando e
dizendo o que falta, o véu do arrastar e a leitura disparando sozinha.

**Esta entrega não tem migração.** A lista de bancos mora numa linha da tabela
de parâmetros, que já existe.

### O endereço no formulário de nova obra — 10/09/2026 (noite)

*"Eu estou achando tão pouco campo ainda. Não tem, por exemplo, endereço, ou é
porque aparece no campo posterior? Porque é um campo importantíssimo."*

Ele estava certo nas duas pontas: o endereço **existia** (na ficha da obra, aba
Cadastro, com logradouro, número, bairro, CEP, município, UF e até
latitude/longitude), mas **não estava** no formulário de criação — e é o campo
que ele mais precisa na hora de abrir a obra, porque vira local de entrega nas
compras e endereço da prestação na nota.

O formulário à mão passou a ter três blocos: **Identificação**, **Onde é a
obra** (CEP, logradouro, número, bairro, município, UF) e **Obra e fiscal**.
Quinze campos numa grade lisa viram parede; em bloco, lê-se. Só código e nome
continuam obrigatórios.

O CEP é guardado **só com dígitos**: digitado de três jeitos, viraria três CEPs
diferentes na hora de comparar ou de mandar para a prefeitura.

Pelo caminho do **documento** o endereço já vinha desde a entrega anterior —
contrato, matrícula CNO, ART e licença todos preenchem endereço.

⚠️ **Ficou uma pergunta em aberto, do lado do dono:** ele mencionou que o pipe
de obras do Pipefy tem mais informação que o ERP. **Essa estrutura não está no
repositório** e nenhum chat lembra dela — se houver campo que falta, ele
precisa mandar a lista de novo. O que o ERP guarda hoje sobre uma obra são 34
campos, listados na resposta a ele.

### O lançamento visto de perto — 10/09/2026 (noite)

O dono lançou um título de verdade e mandou uma lista. Duas das coisas que ele
encontrou eram defeito, não gosto.

**1. Empresas saiu da aba do topo.** *"A gente vai cadastrar três empresas,
quatro empresas, é uma coisa de configuração e são poucas. Não tem sentido
ficar uma aba lá na parte superior do aplicativo só pra isso."* A tela é a
mesma e os dados também; ela só passou a pertencer a Configurações, com uma
faixa para ir e voltar. O menu de Administração ficou com dois itens em vez de
três.

**2. ⚠️ A descrição do título nunca tinha virado campo de várias linhas.** Ele
já havia pedido isso antes, e o HTML tinha ficado **pela metade**: um `<input>`
fechado com `</textarea>`. O navegador engole essa mistura sem reclamar, então
o campo continuou de uma linha só e ninguém percebeu. Agora é caixa de texto de
verdade, a quebra de linha é guardada e a ficha do título mostra a descrição
inteira com as quebras — `white-space: pre-wrap`, senão o HTML junta tudo numa
linha e a organização se perde.

**3. ⚠️ O documento do lançamento NÃO FICAVA GUARDADO.** Este é o achado
grande. A tela dizia "Anexo", a pessoa escolhia a nota, o sistema lia e
preenchia — e o arquivo ia embora. Nada era anexado ao título. Ninguém tinha
percebido porque a leitura funciona bem e o formulário fica certo; o que
faltava só apareceria no dia em que alguém procurasse a nota no título e não
achasse.

Agora o cartão é **1 · Documentos**, no plural:

- dá para escolher vários de uma vez ou ir acrescentando (*"eu botei a nota,
  pô, esqueci o boleto"*);
- cada um pode ser **lido** ou **só arquivado** — comprovante não precisa de
  leitura, boleto vale muito a pena (traz vencimento, valor e linha digitável);
- **todos sobem como anexo** depois que o título nasce. Se um anexo falhar, o
  título NÃO é desfeito: ele já foi analisado e numerado. A tela diz quais
  ficaram de fora e manda anexar pela ficha.

**O segundo documento só preenche o que está vazio.** Se o boleto traz um valor
diferente do da nota, quem vale é a nota — trocar calado um valor já conferido
é como se perde a confiança na leitura. Parcela que veio de documento entra
**travada**, para o "dividir" não passar por cima do que o boleto diz.

Entraram também as categorias de anexo **BOLETO** e **GUIA**: sem elas o par
nota + boleto ficava como "outro, outro", apagando justamente a diferença que
interessa na hora de procurar.

**4. Parcelas que se preenchem sozinhas.** *"Se eu adicionar mais parcelas, ele
já dividisse. E os vencimentos: se eu já coloquei o primeiro, jogar o próximo
pra trinta dias."* A primeira nasce com o líquido inteiro; acrescentar divide;
cada vencimento novo cai um mês depois do anterior (dia 31 em mês de 30 vai
para o último dia, que é o que o boleto faz).

A regra que evita o pior defeito possível aqui — apagar o que a pessoa digitou
— é a **marca**: campo preenchido pelo sistema fica marcado como automático, e
digitar nele derruba a marca. Recálculo por mudança de valor só mexe no que
continua automático. A exceção é o botão **acrescentar parcela**: ali a pessoa
está pedindo para dividir, então a divisão vale para todas.

**5. O rateio por conta do plano já existia — a tela é que não dizia.** *"E se
tiver mais de uma categoria eu não consigo adicionar mais uma."* Conseguia: é
só acrescentar uma linha com a mesma obra e outra conta. Mas o cartão se
chamava "Rateio por obra e conta", o botão dizia "+ Adicionar obra" e a conta
parecia acessório. Agora o botão é "+ Adicionar linha", a linha nova **já vem
com a obra da anterior** (o caso comum é partir a mesma obra em duas contas),
há um "dividir igualmente", e a dica explica em uma frase.

**6. Importar as categorias de insumo.** A carga de insumos nunca criou
categoria, de propósito — inventar categoria na importação é como a base começa
a apodrecer. O dono quer trazer as dele de uma planilha, então virou uma
**marcação na tela**, desligada por padrão: ligada, cria as que faltam e o
relatório diz quais nasceram; a prévia mostra tudo sem gravar. Nome escrito de
dois jeitos ("Areia" e "AREIA") vira UMA categoria — mas "Areia" e "Areia
lavada" viram duas, e a tela avisa disso antes.

**O que ficou provado:** os 5 casos novos de
`tests/test_suprimentos_importacao.py`, e o caminho inteiro no navegador com
banco de verdade e a leitura dublada — dois documentos na lista, a nota
preenchendo o cabeçalho, o boleto completando só o vencimento e a linha
digitável sem mexer na descrição, 1000 virando 500+500 e depois
333,33+333,33+333,34 com vencimentos mensais, o rateio repetindo a obra e
dividindo, e o título nascendo com **os dois anexos**, um como NOTA e o outro
como BOLETO.

**Esta entrega não tem migração.**

### O catálogo que não tinha como ser instalado — 10/09/2026 (noite)

O dono abriu o Arquivo em produção pela primeira vez e leu:

> *"O catálogo de tipos de documento está vazio — instale o catálogo antes de
> usar a leitura automática."*

A mensagem estava certa. **O problema é que não havia como instalar.** A rota
`POST /erp/api/arquivo/tipos/aplicar` existia desde que o Arquivo foi feito, e
**nenhuma tela a chamava**. O Arquivo inteiro ficava inútil, pedindo uma coisa
que ninguém tinha como fazer sem mexer no banco por fora.

A varredura achou mais duas do mesmo tipo:

- `/erp/api/arquivo/blocos/aplicar` — os conjuntos prontos (documentação fiscal
  da medição, habilitação, dossiê da obra). Sem eles, "Baixar um conjunto" fica
  vazio.
- `/erp/api/medicoes/tipos/aplicar` — os tipos que classificam a medição do
  contrato. Sem eles, a tela de Contratos e medições fica sem a lista.

**O que passou a existir:**

1. **Na tela do Arquivo**, um cartão em cima de tudo quando o catálogo está
   vazio, com o botão junto — e, para quem não pode instalar, a frase que diz a
   quem pedir. Instalar traz o catálogo E os conjuntos prontos: um sem o outro
   deixaria a tela pela metade, porque o conjunto aponta para os tipos.
2. **Em Configurações**, uma seção "Catálogos que se instalam uma vez", com os
   dois catálogos, o estado de cada um e os botões. Fica achável depois — é
   também por onde se atualiza quando uma versão nova traz tipo novo.

⚠️ **E um teste que impede a volta:** `tests/test_botao_de_instalacao_existe.py`
percorre as rotas `*/aplicar` do ERP e exige que cada uma apareça em alguma
tela. É a mesma família do teste que já existia pelo outro lado (a tela pedir
endereço que o servidor tem); faltava este sentido. Ele foi verificado
falhando: com o botão dos tipos de medição escondido, acusa o nome da rota.

**Provado no navegador, com o catálogo apagado de propósito num banco
descartável:** o aviso aparece, o botão instala 59 tipos e 5 conjuntos, o aviso
some, o filtro de tipos e a lista de conjuntos se enchem, e Configurações passa
a dizer "59 tipos e 5 conjuntos prontos".

**Para o dono, em produção: é apertar o botão uma vez.** Arquivo › o cartão
amarelo em cima, ou Administração › Configurações › Tipos de documento.

### A conta do plano que nascia sem grupo — 10/09/2026 (noite)

*"Cadastrei a categoria do plano financeiro dentro de custo de obra e ela não
aparece. Mas ele cadastrou, porque acusa que aquela numeração está sendo
utilizada. Então é erro de visualização."*

O diagnóstico dele estava certo, e a causa é esta: o plano da BWS tem **três
níveis** — "3.1.01" é a conta 01 do subgrupo 3.1 (Materiais aplicados), dentro
do grupo 3 (Custos de obra) —, e o cadastro pela tela **não preenchia grupo nem
subgrupo**. A conta ficava gravada com grupo vazio.

Efeito: a tela mostra por grupo, e a API traduz grupo vazio para "Sem grupo".
A conta ia parar num bloco "Sem grupo" no ALTO da lista — longe de "Custos de
obra", que é onde quem a criou foi procurar. E nos relatórios ela ficava fora
dos totais por grupo, que é o estrago silencioso.

**O conserto tem três partes:**

1. **A conta nova deduz o lugar pelo próprio código.** "3.1.97" entra no grupo
   3 e no subgrupo 3.1. Os NOMES saem de uma conta irmã — senão a conta nova
   entraria com rótulo diferente do das vizinhas, que é outro jeito de parecer
   sumida. Sem irmã, fica o código como nome: feio, mas visível e corrigível.
2. **Código sem ponto não deduz nada.** Chutar o código inteiro como grupo
   criaria um grupo de uma conta só — pior que deixar em branco, porque parece
   certo.
3. **As que já nasceram tortas têm conserto.** A tela agora DIZ quantas contas
   estão sem grupo e oferece o botão "Pôr no grupo certo", que deduz pelo
   código e relata uma a uma. Não encosta em conta que já está no lugar.

Junto veio uma correção pequena e importante: conta feita à mão nasce
**personalizada**, então "Instalar plano padrão" não reescreve a descrição que
o dono escolheu.

**Provado:** `tests/test_categoria_no_grupo.py`, 9 casos com banco de verdade
(precisa ser banco: tudo aqui depende de `WHERE` — achar a irmã, achar a maior
ordem do subgrupo, recusar código repetido). E no navegador: o aviso apareceu
com a conta órfã, o botão a pôs em "3 · Custos de obra", e uma conta nova
cadastrada em seguida já nasceu no grupo certo, na ordem certa.

### O que está pendente AGORA

1. **RESOLVIDO em 08/09/2026 — `ERP_CHAVE_SEGREDOS` está definida no Render.**
   É ela que cifra a senha da conta de e-mail das empresas. ⚠️ **Nunca trocar
   essa chave depois que houver senha guardada**: as senhas antigas viram lixo
   e têm de ser digitadas de novo.
2. **`EL_NFSE_TOKEN` SAIU DA URGÊNCIA (07/09/2026).** Ele pertence ao módulo
   `emissaonf`, que emite nota de serviço e está **em espera** por decisão do
   dono — ver item 15. Enquanto o módulo não for retomado, a variável não faz
   falta a ninguém: o único efeito de não defini-la é o script de consulta de
   NFS-e parar e explicar. **Trocar o token na origem está BLOQUEADO**: o dono
   informou que outra aplicação usa o mesmo token e trocá-lo derrubaria a
   outra junto. Ele segue legível no histórico do Git (`fa985ab`) e apagar do
   histórico não resolveria — quem já clonou continua com ele. Enquanto não
   puder ser trocado, o que reduz o risco é quem tem acesso ao repositório.
   Reabrir quando a outra aplicação puder ter um token próprio.
3. **Definir o teto mensal de IA** em Configurações › Consumo de IA.
4. **Homologação por perfil**: a parte mecânica (o que abre e o que é
   recusado, tela a tela, perfil a perfil) roda sozinha no GitHub a cada envio
   (`tests/test_homologacao_banco.py`). Para o olho humano ficou só o roteiro
   reduzido: visual, leitura de documento por IA, avalizar/pagar com dado real.
5. **RESOLVIDO em 07/09/2026 — o plano de contas fala a língua da BWS.** O
   dono conferiu o de-para, recusou as junções e os nomes novos, e o plano foi
   refeito com os 32 nomes da planilha dele, um para um. **Falta ele apertar
   "Aplicar plano de contas"** em Configurações — o código já está publicado, e
   sem esse botão as contas em produção continuam com os nomes antigos.
6. **Como começar a operar Suprimentos**: construído e com as telas de cadastro refeitas, mas
   **ainda não operado contra a base real** — é o que o dono precisa fazer
   primeiro. Caminho sugerido: Cadastros › Importações › **Dados de exemplo**
   para simular o fluxo inteiro sem digitar nada, e depois `Remover os dados
   de exemplo` antes de trazer os 111 fornecedores e os 115 insumos de
   verdade (exportar a aba da planilha como CSV e usar a prévia antes de
   gravar). **A carga não cria categoria de insumo** — cadastre as categorias
   primeiro, senão os fornecedores entram sem saber o que vendem e não
   recebem cotação nenhuma.
7. **Decidido em 06/09/2026**: o e-mail sai por SMTP da própria empresa, e
   cada empresa tem a sua conta. Falta o dono preencher servidor, porta,
   usuário e senha de aplicativo em Administração › Empresas, e apertar
   "Mandar mensagem de teste". **Continua em aberto**: se um dia a empresa
   quiser saber que o fornecedor RECEBEU (e não só que o servidor aceitou),
   isso exige um serviço de envio com retorno — outro custo, outra decisão.
8. **RESOLVIDO em 07/09/2026 — AUTORIZAÇÃO é BRANCA.** O dono confirmou: "não
   tinha porque era branco". Era a única das 15 cores inventada por mim. O selo
   ficou branco com um fio de contorno, senão sumiria no fundo claro da tela.
   As 15 cores agora vêm todas da planilha dele.
9. **Fila combinada com o dono**. Entregues: (a) os quatro relatórios do mapa
   — R2 resumo por item, R3 por fornecedor, R4 melhor fornecedor único, R5
   comparativo — mais o mapa em PDF deitado (publicado em 06/09); (b) previsão
   de devolução por equipamento e a conferência mensal de locação (07/09,
   **ainda em ramo, não publicado**). Falta, nesta ordem: (c) **o celular**, que
   passou à frente em 07/09 porque o agente manda link e o link tem de cair
   numa tela usável; (d) o agente de cobrança por WhatsApp — ele vai atrás de
   quem não respondeu a conferência, e depois serve ao sistema todo; (e)
   relatório de compras por obra, abrindo até o insumo; (f) despesa com
   colaboradores, testada e mostrada como se fez em Suprimentos.
10. **DECIDIDO em 07/09/2026 — o sistema vai ser adaptado ao celular.** O dono
   respondeu "é melhor adaptar o sistema ao uso via celular também". Não é
   mais um "se": virou dependência do item 13, porque a conferência da locação
   vai ser respondida NO SISTEMA, a partir de um link que chega por WhatsApp —
   e quem recebe esse link está no canteiro, com o telefone na mão. Ordem
   combinada: primeiro fazer as telas atuais caberem no celular (nada quebra,
   tudo fica legível), depois telas próprias para o punhado de coisas que se
   fazem mesmo de pé: responder a conferência, autorizar, consultar. Medição
   de partida: seis telas testadas ocupam 687px numa tela de 390px.
11. **RESOLVIDO em 07/09/2026 — o Departamento Pessoal enxerga O MUNDO DELE.**
   A decisão veio em duas partes, e a segunda corrigiu a primeira. Primeiro:
   "a trava de visualização é semelhante ao do financeiro" — ou seja, ele não
   pode ficar preso ao que ele mesmo lançou, porque a despesa que ele revisa
   foi lançada PELA OBRA, nunca por ele. Eu implementei isso como "vê tudo".
   Ele então perguntou: "o departamento pessoal me chega no financeiro das
   coisas relacionadas ao departamento pessoal, é isso?" — que é mais estreito
   do que eu tinha feito. **Vale o mais estreito**: ele enxerga folha e
   encargos, RPA, reembolso a colaborador e todo título nascido de uma despesa
   com colaborador, em TODAS as obras e lançado por QUALQUER pessoa. Compra de
   material não é assunto dele. Regra geral que ficou: instrução que comporta
   duas leituras se implementa pela que mostra MENOS — abrir depois é uma
   linha; fechar depois é conversa constrangedora sobre quem viu o que não
   devia. **Enxergar não é poder**: continua sem `aprovar`, `pagar`,
   `conciliar` e `ver_dados_pagamento`, com teste que quebra se alguém ampliar
   a alçada junto com a visão.
12. **RESOLVIDO em 08/09/2026 — as duas já estão no Render.** Ficam descritas
   abaixo para quem precisar entender o que cada uma faz (07/09/2026):
   `ERP_AGENTE_SECRET` (qualquer texto longo e secreto — sem ela a rotina
   recusa, de propósito) e `ERP_URL_PUBLICA` (o endereço do ERP, ex.
   `https://erp.bwsconstrucoes.com.br`) — sem esta o link da mensagem sai
   relativo e não abre no WhatsApp. **E falta agendar a chamada diária** de
   `POST /erp/api/agente/rodar` com `{"secret": "…"}` no corpo. Antes de soltar,
   rodar uma vez com `{"simular": true}` e ler o que ele mandaria.
13. **Marcar quem responde por cada obra, e pôr o telefone dele.** A tela
   existe desde 07/09 (no cadastro da obra e no do operador, dá no mesmo). Sem
   ninguém marcado, a conferência abre sem dono; sem telefone, o agente pula a
   pessoa dizendo o nome dela. **Precisa da migração 041**, que vai nesta
   publicação.
14. **RESOLVIDO — a migração 039 foi aplicada em 07/09/2026.** O dono
   confirmou. Fica a lição de operação: logo depois de publicar, o botão pode
   não mostrar migração nenhuma, porque o Render ainda está subindo o código
   novo. Esperar um ou dois minutos e olhar de novo. **A 040 (o agente) entra
   junto com esta publicação e precisa do botão de novo.**
15. **DECIDIDO em 07/09/2026 — o agente SÓ AVISA, e a escada está fechada.**
   A resposta é dada no sistema, completa, não por mensagem. Razão do dono:
   "responder as perguntas mais completas, até porque, por obra, sei lá, se
   tiver cinco, dez contratos de locação é algo que dá pra ser feito". **A
   escada de cobrança foi aprovada como proposta**: lembrete no dia 5 do mês
   seguinte, cobrança no dia 10, e no dia 15 a lista de quem não respondeu
   sobe para o dono e para o financeiro. Ficam de fora, por consequência:
   interpretar texto livre de mensagem (uma leitura errada de "acho que dá pra
   devolver" mexeria no contrato de verdade), depender de número de telefone
   para saber quem respondeu, e deixar o sistema escutando mensagem de fora.
16. **DECIDIDO em 07/09/2026 — quem responde a conferência sai do CADASTRO DA
   OBRA.** O dono: "no cadastro da obra, a gente vai associar uma das pessoas,
   um dos operadores, pra responder por aquela obra… e se por acaso tiverem
   dois, a gente cadastrar dois, permitir também, os dois recebem". E a
   associação tem de poder ser feita **pelos dois lados** — pelo cadastro do
   operador ou pelo cadastro da obra —, "porque facilita o manuseio do
   sistema". Ainda não construído; é o próximo trabalho.
17. **NOVO E VITAL — as três conciliações de entrada**, escritas inteiras em
   `ENTRADAS.md`, nesta pasta: baixa pelo comprovante de pagamento (duas
   portas: e-mail e tela do ERP), monitoramento das caixas de compras e
   financeiro (boleto, nota de débito, nota fiscal, cobrança — com o e-mail
   marcado como tratado na própria caixa e confirmação humana antes de valer),
   e o cruzamento das notas. As três seguem o mesmo desenho da conciliação
   bancária: casa o que é certo, expõe o duvidoso, alerta o que não casou com
   nada. **`app/apps/baixabradesco/` já resolve o casamento do comprovante** —
   com parsers de Bradesco, Sicredi, BeeVale e SomaPay — mas escreve no mundo
   antigo (Omie, Pipefy, planilha): o que se aproveita são os parsers e a
   lógica, não o destino, e ele NÃO pode ser quebrado, está em produção.
18. **NOVO E GRANDE — o cruzamento de notas fiscais.** Ditado pelo dono em
   07/09/2026 e escrito inteiro em `NOTAS_FISCAIS.md`, nesta pasta. Em uma
   frase: capturar todas as notas emitidas contra os CNPJs da empresa e cruzar
   cada uma com pedido de compra, título financeiro e prestação de fundo fixo,
   no espírito da conciliação bancária — o sistema casa o que consegue e expõe
   o duvidoso para uma pessoa confirmar. **O que não pode ser esquecido:** um
   pedido gera N notas (dez carradas de brita são dez notas e dez boletos), e
   qualquer desenho que assuma um-para-um nasce errado. Depende de certificado
   digital por empresa (cifrado, como a senha de e-mail) e traz junto a agenda
   de alertas. Quatro perguntas ainda esperam o dono — estão no §9 de lá.
19. **RETOMADA em 09/09/2026 — a emissão de NFS-e saiu da espera**, com
   desenho próprio ditado pelo dono e escrito em `MEDICOES_E_NOTAS.md`. Ela
   deixa de ser "o módulo antigo" e passa a nascer do lado a RECEBER: a
   medição do contrato emite a nota. O texto abaixo é de 07/09/2026 e fica
   como registro do que era antes. É
   módulo antigo do monorepo (`app/apps/emissaonf/`), que emite nota de
   SERVIÇO da empresa para o cliente dela — coisa diferente do cruzamento do
   item 14, que captura nota que o FORNECEDOR emite contra a empresa. Nunca
   foi trabalhado nestes chats e não foi verificado por mim. O
   `EL_NFSE_TOKEN` pertence a esse módulo parado, e por isso saiu da lista de
   urgências. Retomar quando ele pedir.

20. **RESOLVIDO em 08/09/2026 — as quatro variáveis foram criadas no Render
   pelo dono, e o deploy foi feito.** `ERP_CHAVE_SEGREDOS`,
   `ERP_AGENTE_SECRET`, `ERP_COMPROVANTE_SECRET` e `ERP_URL_PUBLICA` estão
   definidas. Falta conferir, quando o agente rodar pela primeira vez, se o
   link que chega na mensagem abre a tela certa — é o único jeito de saber se
   a `ERP_URL_PUBLICA` está com o endereço certo.

21. **RESOLVIDO em 09/09/2026 — as migrações 042 a 053 foram aplicadas**, em
   duas publicações no mesmo dia: a 042–051 primeiro, a 052 e a 053 em
   seguida. O dono publicou e apertou o botão no mesmo momento das duas
   vezes.

   Do que cada uma trouxe, para consulta: 042 a trava contra baixa em
   duplicidade; 043 o documento morando no Drive; 044 o cruzamento de notas;
   045 o arquivo de documentos; 046 os blocos; 047 a chave Pix e os dados de
   emissão por empresa; 048 o controle da numeração das notas; 049 o tipo da
   medição, a correlação do reajuste e o protocolo; 050 a data-base do
   reajuste e a tabela do INCC; 051 a agenda de obrigações.

23. **Criar a pasta do Drive e colar o endereço** em Configurações › "Onde
   ficam os documentos", apertar "Testar a pasta" e só então ligar a chave.
   Pasta num Drive compartilhado da empresa, com a conta de serviço do sistema
   como editor. Enquanto isso não acontecer, tudo segue guardando no banco,
   como sempre foi.

22. **Apontar o cenário do Make** para o endereço de lote dos comprovantes. A
   senha (`ERP_COMPROVANTE_SECRET`) já está no Render; falta o Make usá-la.

---

## 30/11/2026 — O sistema estava lento, e a medição apontou o dedo (atravessa áreas)

Registrado aqui, e não só no histórico de uma área, porque os três consertos
são de áreas diferentes e o quarto (as threads) é de todo mundo. Detalhe de
cada um: `HISTORICO_FINANCEIRO.md`, `app/apps/ponto/HISTORICO.md` e
`CONTEXTO.md` §9.

**A queixa dele:** *"eu continuo achando aqui muito lento o sistema como um
todo. E principalmente nessas horas que começa a bater o ponto (…) o
financeiro trabalhando aí nas solicitações. E não é legal trabalhar no sistema
dessa forma."*

**A medição que resolveu a discussão** foi a tela de **Configurações › Saúde do
sistema**, que ele mandou. Ela mostrou que o tempo do ERP não está em CÁLCULO,
está em **ESPERA** — e isso muda o que adianta fazer. As três piores, por
tempo total de pista:

| Rota | Chamadas | Média | Pista |
|---|---|---|---|
| `api_dados_lancamento` (Lançar) | 234 | 7.337 ms | 1.716,90 s |
| `ponto_api_validacoes` (DP) | 51 | 14.768 ms | 753,20 s |
| `api_dp_caixa_acao` (ler a caixa) | 4 | 39.672 ms | 158,70 s |

**As duas primeiras eram o MESMO defeito em lugares diferentes:** uma consulta
ao banco por item, dentro de um laço.

- **Lançar** pedia as contas de cada fornecedor, uma por uma: **318 idas ao
  banco** numa chamada só, com 300 fornecedores. Virou **19** (`selectinload`).
- **Validações do ponto** perguntava as obras de cada pessoa, duas consultas
  por ocorrência: até **2.000 por abertura de tela**. Virou **uma leitura em
  bloco**.
- **A caixa do DP** fazia a rodada inteira de e-mail dentro do clique — 39,7 s
  de média, 106 s no pior caso, segurando um quarto do sistema. Agora o botão
  **enfileira** o trabalho que já lia essa caixa de hora em hora e devolve a
  tela na hora.

Os três estão travados em `tests/test_telas_pesadas_banco.py`, que conta
consultas em vez de medir tempo — tempo depende da máquina; a conta não.

**E a quarta coisa, que é de configuração: `--threads` 4 → 6.** Faz sentido
justamente porque o gargalo é espera (IA lendo documento, Drive, caixa de
e-mail): thread que espera solta o processador para as outras. Não faria
sentido se fosse cálculo. ⚠️ **Seis é o teto confortável** — o limite é o pool
de 10 conexões (`pool_size=5 + max_overflow=5`), consumido pelas threads da web
mais a fila de segundo plano e o relógio: 6 + 2 = 8 de 10. O dono trocou o
Start Command do Render no mesmo dia (os dois lugares com 6). Detalhe e o
caminho de volta em `CLAUDE.md` › Gunicorn.

**RELATADO E NÃO CONSERTADO** (é decisão dele, e os números estão medidos):

1. **Toda página do ERP paga 16 idas ao banco**, das quais **5 são repetidas** —
   a mesma pergunta de permissão feita várias vezes no mesmo pedido.
2. **`CREATE TABLE IF NOT EXISTS _migracoes` roda a cada página carregada.**
   Com o item 1, é cerca de **um terço** das idas ao banco de cada página.

**PARADO POR ESCOLHA DELE em 30/11/2026** — as duas formas de usar o segundo
núcleo da máquina (hoje `--workers 1` usa 1 de 2): **(a)** um segundo SERVIÇO no
Render, roteando por endereço (o webhook do WhatsApp, por exemplo), sem uma
linha de código; **(b)** 2 workers, que exige tirar da memória quatro estados
(sessão do chatbot, anti-repetição, `_sps_em_andamento` do botão do Pipefy e os
trabalhos do Análise de SPs).

**A conferência que falta, e ela é dele:** reabrir Saúde do sistema em um ou
dois dias e ver se `api_dados_lancamento` saiu do topo, se `ponto_api_validacoes`
caiu dos 14,8 s e se `api_dp_caixa_acao` desapareceu.

## 25/11/2026 — O manual do Portal da Obra (atravessa áreas)

Registrado aqui porque o portal é a porta de **todas** as áreas, e o manual
descreve as quatro (o resto está em `HISTORICO_PESSOAL.md`):

- Página fixa em `app/apps/erp/manual_portal/` (FORA de `static/`, que é
  público), aberta em
  `/erp/portal/manual/`, com PDF em `/erp/portal/manual.pdf`. Mesmo desenho do
  manual do ponto (`app/apps/ponto/HISTORICO.md`, 15/10/2026).
- **Quatro rotas novas** no `routes.py`, **todas exigindo login** (`ver_erp`)
  — decisão dele no mesmo dia: *"não fica exposto esse manual. Só para quem
  tem acesso."* ⚠️ Por isso o manual **não pode voltar para `static/`**: o
  `static/` do blueprint é servido sem login, e o manual ficava aberto por
  `/erp/static/manual_portal/...` (conferido: respondia 200). Há teste
  travando isso em `tests/test_permissoes_rotas.py`.
- O manual tem parte própria para **Suprimentos**, **Pagamentos** e **Diário
  de obra**, inclusive fechadas. **Quem abrir uma dessas áreas precisa revisar
  a parte dela** — `tests/test_manual_do_portal.py` quebra se a área ou um
  tipo de pedido novo não aparecerem no manual, mas não lê o texto.
- Dois utilitários para o manual não envelhecer:
  `scripts/semear_manual_portal.py` (remonta o portal cheio num banco com
  "teste" no nome — recusa os outros) e `scripts/imprimir_manual_portal.js`
  (reimprime o PDF da própria página).

## 20/11/2026 — Mudança do ERP · Pessoal que encosta em arquivos comuns

Registrada aqui porque atravessa áreas (o resto está em `HISTORICO_PESSOAL.md`):
- `core/comum/trabalhos.py` ganhou o executor `agente_dp_dia` (a rodada diária
  do agente de DP, enfileirada na primeira requisição do dia pelo gancho do
  `routes.py`, ao lado da virada dos desligamentos).
- `core/contabilidade.py`: o e-mail do pedido passa a levar ANEXO os documentos
  assinados da solicitação (aviso prévio, autorização de desconto) — uma
  leitura do arquivo por documento.
- `core/cadastros/desligamentos_do_dia.py`: a virada SEGURA quem tem
  cancelamento de desligamento pedido e não atendido.
- Migrações **116** e **117** (`ferias_programadas`, `dp_termos`,
  `ferias_controle`, rotinas do agente ligadas em SUGERE).
- O ERP lê o **PIN do ponto** (`ponto.core.acesso.entrar`) para a assinatura
  do aviso no portal — só leitura, a mesma função do app do ponto.

## O SISTEMA PARA ANTES DE MANDAR — e quem mandou isso foi o dono

18/09/2026. Eu havia escrito que o passo seguinte do "sistema inteligente" era
disparar e cobrar sozinho. Ele discordou, e a razão dele vale mais que a minha
proposta:

> *"Disparar sozinho eu acho que nem é o ideal. O sistema pode ter até a
> inteligência de fazer isso, mas se a gente fizer isso corre o risco de, enfim,
> tem algumas nuances que só o humano sabe o que deve ser feito. Então eu acho
> que realmente não deve ser disparado nada sozinho. A cobrança também não deve
> ser feita sozinha, mas eu quero que o sistema SUGIRA o que deve ser cobrado."*

**A linha, escrita para quem nunca viu esta conversa:** o sistema faz o trabalho
braçal — varrer o que está pendente, agrupar, achar quem vende, perceber quem
não respondeu — e **para no clique**. Montar a cotação é um clique; mandar o
e-mail é outro; cobrar é outro. Nenhum deles acontece sozinho, hoje nem depois.

### A NUANCE DO WHATSAPP, que decide o desenho da cobrança

> *"De repente o fornecedor não respondeu pelo e-mail, respondeu pelo WhatsApp.
> Aí o comprador ainda não alimentou o sistema, e na verdade o fornecedor já
> respondeu."*

O sistema **não sabe** se o fornecedor respondeu. Ele sabe uma coisa bem menor:
que nenhum preço foi lançado naquela coluna. A distância entre as duas é o
WhatsApp do comprador, a ligação, o vendedor que passou na obra.

Por isso a aba **"O que cobrar"** (dentro de *Planejar cotações*) não afirma
"não respondeu": cada linha diz o que o sistema sabe — *"disparada há 6 dias,
nenhum preço lançado"* — e traz **dois botões de saída** ao lado do "cobrar":

- **"já respondeu"** → pergunta por onde chegou (WhatsApp, e-mail, telefone,
  pessoalmente). Tira da cobrança na hora, mesmo antes de os preços serem
  digitados;
- **"não vai cotar"** → o fornecedor avisou que não participa. **Não conta
  contra ele** no histórico: quem avisa respondeu; quem some é que não
  respondeu. Contar as duas juntas diria, daqui a um ano, que o fornecedor
  atencioso é relapso.

Quem entra na lista: cotação **aberta**, e-mail **efetivamente enviado**, mais
de **2 dias** sem preço e sem marca de resposta, e **não cobrado nas últimas
24 h**. Envio que FALHOU não gera cobrança — silêncio depois de um e-mail que
nunca saiu é problema nosso.

Onde está: `core/suprimentos/cobranca.py`, aba nova em
`templates/erp_suprimentos_planejar.html`, testes em
`tests/test_cobranca_cotacao.py` (17 casos — metade deles prova que a lista
sabe ficar calada).


## A PROPOSTA LIDA POR INTEIRO — preços E condições

18/09/2026. Ele corrigiu uma afirmação minha, e estava certo:

> *"Em relação a ler a resposta do fornecedor e preencher o mapa sozinho, nós já
> tínhamos discutido sobre isso (…) A resposta que a gente recebesse por e-mail,
> um anexo, ou um texto com informação, eu poder colar no sistema e o sistema
> fazer a leitura. Isso aí não está assim, não? Porque você colocou já um X aí
> grande e, na verdade, isso já deveria estar parcialmente."*

**Estava mesmo — e eu errei ao dizer que não.** `core/suprimentos/proposta.py`
já lia o texto colado e casava os itens com o mapa desde a fase 3 de
Suprimentos. O que faltava eram duas coisas, e as duas foram feitas agora:

1. **O ARQUIVO.** A rota já aceitava anexo; a tela só oferecia colar texto. O
   diálogo agora tem o campo de arquivo junto do de texto — uma porta só, como
   manda a regra dos cadastros. O PDF/foto fica arquivado no mapa como prova.
2. **AS CONDIÇÕES ESTRUTURADAS.** Antes voltavam como uma frase solta que
   ninguém transportava para os campos. Agora a leitura devolve, separados:
   forma de pagamento (já casada com a condição CADASTRADA), valor do frete,
   **CIF ou FOB**, prazo de entrega em dias e validade da proposta. A tela abre
   um formulário com tudo preenchido, para a pessoa **conferir e confirmar**.

**Por que não grava sozinho:** frete e forma de pagamento entram no TOTAL do
mapa. Uma leitura errada aqui não deixa um campo feio — **troca o vencedor da
cotação**, e o comprador fecha com quem não era o mais barato acreditando que
era.

O que a leitura entende de CIF/FOB sem que ninguém escreva CIF nem FOB: "posto
obra", "frete incluso", "frete grátis", "entrega" → o fornecedor entrega; "a
retirar", "retirada na loja", "coleta", "balcão" → nós retiramos. Proposta com
**as duas opções** volta em branco de propósito — escolher uma seria inventar a
decisão do comprador. Testes em `tests/test_proposta_condicoes.py` (21 casos).

**O que ele mesmo previu e continua verdade:** *"para funcionar, eu acho que não
é tão simples, porque não existe padrão, cada fornecedor responde de uma forma.
E ainda tem aquele detalhe: a gente cota o insumo, a nomenclatura do fornecedor
é diferente."* É por isso que tudo volta como sugestão, com o que não casou
escrito na tela.


## A MEMÓRIA QUE TORNA O SISTEMA INTELIGENTE

18/09/2026, e esta é a decisão mais importante desta leva:

> *"A gente não já pode deixar ele pronto para isso? Enquanto não tem
> inteligência, ele trabalha de forma automática (…) aí você já tem que deixar
> ele pronto para se tornar inteligente: os dados que a gente vai trabalhar já
> estarem sendo guardados, para que os compradores vão aos poucos
> alimentando."*

**Ele está certo sobre a ordem, e vale entender por quê:** um sistema que ordena
fornecedor por regra fixa ("mesma cidade vale 3 pontos") está chutando com
educação. Um que ordena por resultado ("respondeu 9 das últimas 10, entregou no
prazo em 8") está medindo. A diferença NÃO é o algoritmo — é o histórico. E
histórico não se compra: só se acumula, a partir do dia em que alguém começa a
guardar. Esse dia é hoje.

**O que passou a ser guardado, sem ninguém digitar nada:**

| O quê | De onde sai |
|---|---|
| convites | a cotação foi disparada para ele (`envios_email`) |
| respostas | preço lançado, ou a marca "respondeu por WhatsApp" |
| dias para responder | envio → resposta |
| recusas | "não vai cotar" |
| pedidos ganhos | `pedidos_compra` |
| entregou no prazo | previsão do pedido × data do recebimento |

O carimbo novo que fechou o circuito: **lançar o primeiro preço numa coluna
marca `respondido_em`** (`core/suprimentos/cotacao.py`). Sem ele, o tempo de
resposta não existiria.

**A TRAVA, que é a parte que impede o número bonito e mentiroso:** abaixo de
**3 cotações** o histórico devolve `confiavel=False` e **não mexe em nada** — a
sugestão segue pela regra fixa do cadastro. Um fornecedor chamado uma vez que
respondeu tem 100% de resposta, e ordenar por isso poria o desconhecido na
frente de quem atende a empresa há dois anos. A partir de três, o histórico
entra na pontuação sozinho, **sem ninguém trocar chave nenhuma**.

Quem nunca responde **cai** na lista (pontos negativos), não apenas deixa de
subir: já teve três chances, é pior que o desconhecido.

Onde está: `core/suprimentos/desempenho.py` (nada é guardado — tudo é calculado
na hora; nota gravada envelhece e mente), a frase "Como ele se comporta" na
ficha do fornecedor, e a pontuação em `planejamento.py`. Testes em
`tests/test_desempenho_fornecedor.py` (10 casos).


## O BANCO DE PREÇOS ANTIGO — importador e o preço ao lado do item

18/09/2026:

> *"Como a gente já tem um histórico de banco de preços (…) vai tentar já criar
> o nosso banco de informações de preços (…) Eu quero ter o histórico de tudo
> que eu comprei (…) isso é interessante inclusive para quando a gente está na
> tela das solicitações já poder estar visualizando: ó, o insumo, onde está o
> último menor preço, qual o fornecedor, qual o valor."*

**Feito, com uma pendência de arquivo — ver "Pendente AGORA".** A planilha é a
*Banco de Preços (Principal)*, aba **Banco de Preços BD**. Eu **não consegui
baixar essa aba daqui**: a exportação disponível nesta sessão traz só a primeira
aba da pasta, que é a de pesquisa (veio filtrada por "arame", 250 linhas). O
caminho certo, e que é o definitivo, é **ele importar pela tela**: Suprimentos ›
Cadastros › Importar › *Histórico de preços*. Não precisa separar a aba — o
sistema acha a aba certa pelas colunas.

**A regra dura deste importador, e o porquê:** ele grava dezenas de milhares de
linhas que depois viram a frase "o menor preço deste insumo foi R$ 12,90". Se
casar o insumo errado, ninguém percebe, e o comprador passa a negociar contra um
preço que nunca existiu para aquele material. Então:

- casa por descrição **exata** (ignorando acento, caixa e o espaço rígido que
  vem colado do Google Sheets);
- casa por **semelhança** só a partir de 0,90 **e com os números iguais** —
  "Vergalhão CA50" e "Vergalhão CA60" são 95% iguais como texto e são materiais
  diferentes; o que os separa é sempre o número (CA50/CA60, BWG 18/BWG 14,
  CPII/CPIV, 6mm/8mm). **Este caso foi pego por teste, não por revisão.**
- abaixo disso **não importa e não cria insumo**: a linha vai para uma lista na
  tela, para o dono corrigir o nome ou cadastrar o insumo.

O **fornecedor** é mais tolerante de propósito (CNPJ, depois nome, depois
semelhança; não achou, o preço entra sem fornecedor): preço sem fornecedor ainda
responde "quanto custou"; preço no insumo errado não responde nada.

**Reimportar não duplica** — cada linha tem chave única (mapa + insumo +
fornecedor + valor + data + quantidade) com índice único no banco. Alguém VAI
importar duas vezes: na primeira ninguém confia.

**Na tela de Solicitações**, embaixo do nome do material, agora aparece: *"último
R$ 11,03 (Almeida) em 12/12/2025 · menor no ano R$ 9,09 (Gerdau) · 14 cotação(ões)
no último ano"*. Janela de **12 meses** — preço de dois anos atrás não é
referência, é curiosidade; preço mais velho que isso aparece com o aviso colado.

Isso NÃO reusa `cotacao.historico_de_precos`, e por um motivo que importa: aquela
função carrega a tabela inteira na memória e filtra em Python. Com o histórico
antigo dentro são dezenas de milhares de linhas, e a tela precisa do resumo de
vários insumos de uma vez. O novo (`core/suprimentos/precos.py`) faz a conta no
BANCO, e por isso tem teste com Postgres de verdade
(`tests/test_precos_referencia_banco.py`) — o dublê ignora WHERE e devolveria o
preço de outro material com cara de certo.


## A CADEIA INTEIRA PERCORRIDA DE PONTA A PONTA — e o buraco que ela achou

22/09/2026. Pedido do dono, com todas as letras:

> *"Você já conversou tudo? Já fez várias simulações? Consegue simular desde o
> cadastro de um cnpj à um cadastro de obra, lançamento de pedido, cotação,
> pedido, autorização, acompanhamento de suprimento, recebimento, lançamento
> financeiro e acompanhamento até conciliação, lançamento, autorização, baixa,
> conciliação?"*

A resposta honesta na hora foi **não**: até ali cada pedaço tinha sido testado
sozinho, e a cadeia inteira nunca. Foi feita agora, e é por isso que este
registro existe — **o que a leitura de código não pega, a cadeia pega.**

### Como foi feita, para repetir

Banco `erp_ponta_a_ponta` **criado do zero**: `schema.sql` + as 81 migrações,
102 tabelas, três usuários. Depois, 37 passos por HTTP, como as telas fazem,
com três sessões diferentes (dono, comprador, financeiro) — porque parte do que
se quer provar é justamente que **uma pessoa não consegue fazer os dois lados**.

Os passos: plano financeiro → empresa (CNPJ) → conta bancária da empresa → obra
ligada à empresa → conta apontada na obra → fornecedor → categoria de insumo →
insumo → fornecedor ligado à categoria → pedido de material → fila do comprador
→ disparo automático → cotação → mapa → preço → fechamento do pedido →
autorização → acompanhamento → recebimento na obra → conta Pix do credor →
homologação por OUTRA pessoa → lançamento do título → fila de aprovação →
aprovação → agenda de pagamento → baixa → importação do extrato OFX →
conciliação automática → título PAGO.

Hoje passa inteiro, 0 falhas. Antes desta leva, **parava no passo 23.**

### O buraco: a homologação da conta do credor não tinha porta

`homologar_conta` existia em `core/cadastros/fornecedores.py` desde sempre e
**não tinha um único chamador** — nem rota, nem botão, nem teste. Cada peça,
lida sozinha, estava certa; o vão entre elas é que não existia.

O efeito num banco novo: todo título pago por **Pix ou TED** nasce BLOQUEADO
pela crítica C2 enquanto a conta do credor não for homologada; nenhuma conta
podia ser homologada; logo, **nenhum pagamento por Pix ou TED chegava ao fim**.
E a tela não dizia por quê — dizia "homologue no cadastro do credor", onde não
havia nada.

O que foi feito:

- **Rota e fila** (`/erp/api/credores/contas/pendentes` e
  `/erp/api/credores/contas/<id>/homologar`), com ação própria
  `homologar_conta_credor` e **seção própria** no cadastro de perfis
  (`fin_homologar_conta`, migração **081**). Ela NÃO vem junto de "pagar" de
  propósito: conferir para onde o dinheiro vai e soltar o dinheiro são duas
  decisões, e o dono precisa poder dar uma sem a outra.
- **O botão fica na própria crítica C2**, dentro da ficha do título, e já manda
  reanalisar na mesma ida. Mandar a pessoa sair da ficha, achar o credor,
  homologar e voltar era onde o trabalho era abandonado — o beco continuava
  beco mesmo depois de existir o "reanalisar".
- **A fila aparece na tela de Pagamentos**, porque é ali que a pendência custa
  dinheiro parado. Sem ela a pendência era invisível.

### A trava que estava escrita e não estava no código

A docstring de `homologar_conta` prometia: *"Segregação (F2): quem homologa não
pode ser quem cadastrou a conta"*. **O código não conferia isso.** A promessa
existia, a trava não — e é exatamente o controle contra o golpe da troca de
conta bancária.

Agora confere, lendo **quem criou a conta na trilha de auditoria** (evento
`CRIADA`) — sem coluna nova, e usando a mesma fonte que a tela mostra: se
divergissem, a tela contaria uma história e a trava obedeceria a outra. Quem
cadastrou recebe 403 com recado que diz o que fazer, e a fila já mostra o botão
apagado para ele, antes do clique.

### Quatro defeitos menores que a cadeia mostrou

1. **A conta bancária da obra era gravada e nunca devolvida.** O formulário
   remontava a caixinha vazia, e o salvamento seguinte — que manda o campo em
   branco — **apagava a conta sem ninguém pedir**. Mesmo defeito do código da
   obra (consertado na leva anterior), só que pior, porque perdia informação em
   silêncio. Faltava `conta_bancaria_id` na lista de campos que a rota devolve.
2. **Credor que já existe, mas sem forma de pagamento**, tinha a conta digitada
   **descartada em silêncio**: a rota devolvia o cadastro existente e ignorava o
   Pix/TED que a pessoa acabou de digitar. É a situação que o dono descreveu —
   *"preciso voltar pra cadastrar a forma de pgt"*. Agora a conta é criada
   (pendente, como sempre), e a mesma conta digitada duas vezes não vira duas
   pendências.
3. **Três erros 500 com o recado de "falha do sistema"** onde cabia um recado
   claro: situação de título que não existe no filtro (um link velho bastava),
   item nulo na cotação e parcela nula na baixa (tela recarregada no meio, com
   a seleção perdida).
4. **A crítica C2 mandava para o lugar errado** — "homologue no cadastro do
   credor". Agora aponta para o botão que está logo abaixo dela.

### O elo que AINDA FALTA — decisão do dono

**Suprimentos e Financeiro não se encontram.** O pedido de compra gera a
`previsao_pagamento`, e o sistema chega a avisar: *"Material recebido e a
parcela ainda não virou título no financeiro. Falta lançar a nota."* Mas não há
caminho da previsão para o lançamento: nenhuma rota, nenhum botão. Quem lança
**redigita tudo**, e o título nasce sem ligação com o pedido.

Pior: o campo `titulos.pedido_id` aponta para a tabela **`pedidos`** (a antiga,
importada do Pipefy/Omie), **não** para `pedidos_compra` (a de Suprimentos). Por
isso a crítica **B1** — *"título do tipo exige pedido vinculado"* — aparece em
TODO título de compra, e sempre vai aparecer enquanto o elo não existir.

Isto é funcionalidade nova, não conserto: fica para o dono decidir. As perguntas
que ela destravaria estão em `PERGUNTAS.md` §3u.

### O que a simulação NÃO cobriu

Empreitas, medições, locações, fundo fixo, notas fiscais emitidas e o
acompanhamento de processos. A cadeia percorrida é a de **compra de material**,
que era a que o dono pediu. As outras continuam cobertas só pela suíte.

### O roteiro fica fora do repositório, e por quê

O script (`cadeia.py`) fala com um ERP de verdade rodando, num banco que ele
mesmo recria — não é teste automatizado, é uma varredura para rodar à mão
quando se quer conferir a costura entre as áreas. O que ele achou virou teste
de verdade: `tests/test_homologar_conta_do_credor.py` (15 casos) e três casos
novos em `tests/test_credor_no_lancamento.py`.


## VARREDURA DE USO — alguém usando o sistema, tela por tela

22/09/2026, pedido do dono: *"Faça e busque por erros operacionais. Simule
alguém utilizando o sistema. Me ajude."*

Foi montado um ERP com dados de empresa em uso — 2 empresas, 5 obras, 5
credores com conta homologada, 11 títulos em situações diferentes (em
aprovação, aprovados, pagos), colaboradores, extrato conciliado — e percorrido
de quatro jeitos:

1. **Todas as 37 telas**, no navegador, escutando erro de JavaScript, chamada
   que volta com falha e tela presa em "carregando".
2. **Grava e relê**: escrever em cada cadastro pela mesma rota que a tela usa e
   reler pela mesma rota que a tela lê — é a peneira do defeito que o dono mais
   achou.
3. **Entrada ruim** em 53 tentativas contra 14 rotas que gravam: campo vazio,
   data que não existe, valor negativo, texto de 5 mil letras, número de
   registro inventado.
4. **Sete perfis diferentes** abrindo dezesseis telas cada um.

### O achado mais caro: `/favicon.ico` saía à internet e respondia erro

O encurtador de links tem uma rota curinga `/<codigo>` que pega **qualquer**
endereço de um pedaço só que nenhum dos 18 módulos reconheceu. Ela consultava
a planilha do Google **pela internet**, sem cache, e devolvia **erro 500**
quando a consulta falhava.

Quem caía nela, todo dia: `/favicon.ico` — o ícone que o navegador pede
sozinho ao abrir a tela de entrada. E também qualquer endereço digitado
torto, qualquer link velho, qualquer robô de busca.

O custo não aparece em lugar nenhum e é real: a produção roda com **1 processo
e 4 linhas de atendimento**; cada endereço errado prendia uma delas numa ida à
internet. Três coisas mudaram:

- **peneira por forma** no curinga: o que tem ponto (arquivo) ou é nome de
  serviço conhecido nunca chega à planilha — responde 404 em 2 milésimos;
- **planilha fora do ar vira 404**, não 500: quem clicou pediu um link, e o
  link não foi achado — não é falha do sistema;
- **cache de 60 segundos** da planilha, para uma rajada de cliques custar uma
  leitura só (link recém-criado continua valendo na hora: quem grava limpa o
  cache);
- e a **tela de entrada ganhou o `rel="icon"`** que faltava só nela, o que
  corta a ida na origem.

### Quatro campos da obra que a tela mostrava e o sistema nunca gravou

**Seguro-garantia (apólice)**, **seguro válido até**, **caução (%)** e
**código do departamento no Omie**. A pessoa preenchia na aba Contrato, o
sistema respondia "Salvo.", e nada era gravado — os quatro não estavam na
lista de campos que a rota aceita, e o que não está na lista é descartado sem
reclamar. É o defeito do código da obra, quatro vezes.

E era pior que "não grava": como também não voltavam na leitura, o formulário
remontava vazio e **o salvamento seguinte mandava o vazio de volta**. O
departamento do Omie é único no banco, então ganhou trava de repetido com
recado ("já está na obra X") em vez de estourar como erro de banco.

### Colaborador: o tipo da chave Pix e a impossibilidade de tirar da obra

- **O tipo da chave Pix não voltava na leitura.** A caixinha remontava sempre
  em "CPF", o primeiro da lista — então quem tinha chave de telefone ou e-mail
  via o tipo **trocado para CPF no primeiro salvamento**, sem pedir. Chave com
  tipo errado é pagamento que não sai.
- **Escolher "—" em obra ou função não desligava nada.** O código usava
  `dados.get(campo)`, e valor vazio caía fora do `if`: não havia como tirar um
  colaborador da obra pela tela.
- **Data impossível virava vazio em silêncio.** Admissão "2026-13-45" era
  aceita, guardada como nada, e a pessoa lia "salvo".

### Cinco respostas de "falha do sistema" onde cabia explicar

Erro 500 aparece para quem usa como *"Não consegui concluir. Isso é falha do
sistema"* — assusta e não ensina. Viraram recado:

- data no formato brasileiro ou dia que não existe no cadastro da obra;
- prazo de execução negativo (era aceito e virava "-5 dias");
- seleção estragada na aprovação em lote (tela recarregada no meio);
- conciliação manual sem os dois lados escolhidos.

### A tela que o perfil não abre mostrava JSON cru

Quem abria uma tela fora do seu acesso via **isto ocupando a janela inteira**:

    {"erro":"Seu perfil não tem permissão para esta operação.","ok":false}

Sem menu, sem caminho de volta, com cara de defeito. Agora é uma página que
diz qual é o acesso da pessoa, que nada deixou de ser gravado, onde pedir
liberação, e tem botão de voltar. **Chamada de API continua respondendo
JSON** — quem fala com o sistema por programa precisa do JSON; quem está na
frente da tela precisa de gente.

De quebra, o mesmo cartão branco passou a valer para a tela de "banco
desatualizado", que tinha o mesmo problema de leitura (texto escuro no fundo
escuro).

### O QR do Pix vem da internet, e agora avisa quando não vem

O desenho do QR é uma biblioteca carregada de fora. Quando não carrega — rede
da obra, firewall, site fora do ar — o quadrado ficava em branco e a dica ao
lado continuava mandando "leia o QR": a pessoa esperava uma imagem que não
vinha. Agora ela é avisada, e o botão de copiar e colar, que não depende de
nada externo, continua ali.

### O que a varredura NÃO achou — e vale saber

- **Dinheiro está firme.** Pagar valor negativo, zero, valor diferente da
  parcela, conta que não existe, parcela já paga: tudo recusado com recado
  claro. Foi o único bloco que passou sem nenhum ajuste.
- **Formato de tela está limpo.** A varredura procurou data americana,
  dinheiro sem ponto e nome técnico em caixa alta no texto visível de 28
  telas: achou uma ocorrência, e legítima (o nome de uma variável de ambiente
  numa instrução de configuração). O trabalho da leva do dia 22 segurou.
- **Todas as 37 telas abrem para todos os 7 perfis**, sem erro 500 e sem ficar
  presas em "carregando".

### Como repetir

Os roteiros ficam em `/tmp` de propósito (falam com um ERP rodando e não são
teste automatizado). O que eles acharam virou teste de verdade:
`tests/test_varredura_de_uso.py`, 18 casos. Foi conferido que eles pegam o
defeito: desfazendo os consertos, três falham na hora.


## O NÚMERO VIRA LINK — /erp/ir/<numero>

22/09/2026, pedido do dono:

> *"Cada lançamento, cadastro, uma obra, um título a pagar, uma medição, um
> pedido de compra — a gente tem uma numeração, e essa numeração a gente tem um
> link que a gente possa acessar (…) da mesma forma que eu consigo acessar um
> card do Pipefy. Porque de repente eu encaminho via celular o número de um
> registro, e a pessoa só clica e puf, abre o sistema."*

### O que já existia, e por que não bastava

Oito telas já abriam direto num registro — mas só pelo **número interno do
banco** (`/erp/titulos?titulo=57`), que ninguém vê, ninguém decora e não está
em papel nenhum. O que a pessoa tem na mão é o número que o sistema imprime:
**000123**, **PC-0001**, **CRECHE01**.

Agora existe **um endereço só**: `/erp/ir/<numero>`. Ele descobre que registro é
aquele e leva à tela certa, já aberta nele. Funciona para dez tipos:
lançamento, pedido de material, cotação, pedido de compra, empreita, locação,
despesa de colaborador, processo do acompanhamento, insumo e obra.

Aceita o número sujo, do jeito que chega: `SP 000123`, `nº 000123`, `000123`,
`123` (sem os zeros da frente), maiúscula ou minúscula.

### O que quase matou a ideia: o login jogava todo mundo no início

**Era o defeito que tornava tudo inútil.** Quem clicasse no link sem estar
logado entrava e caía na tela inicial — tendo de caçar o registro na mão, que é
exatamente o trabalho que o link deveria poupar.

Agora o destino atravessa o login: a tela de entrada guarda para onde a pessoa
ia, avisa *"Entre para abrir o registro que te mandaram"*, e depois de entrar
leva até lá. **Só caminho que começa em `/erp/` passa** — aceitar qualquer
endereço abriria o golpe clássico de um link que atravessa a tela de entrada da
BWS e joga a pessoa, já convencida de que está no sistema, num site de fora
pedindo a senha.

### O botão de copiar, e o link na mensagem de WhatsApp

Na ficha do lançamento, da obra, do pedido de compra e da empreita há um
**"🔗 Copiar link"**. Ele copia o número, a descrição e o endereço juntos —
pronto para colar:

    000001 — MADEIREIRA DO CEARA LTDA
    https://<o endereço do sistema>/erp/ir/000001

E a mensagem que o ERP já mandava por WhatsApp (o "Encaminhar" do título)
passou a levar o link no fim. Antes ela contava o que era e parava aí.

### Dois defeitos que só apareceram usando

1. **O link de um pedido de compra já recebido dizia "não está na lista de
   agora"** em vez de abrir. A tela chega filtrada em "aguardando autorização",
   e pedido que andou sai dela — mas quem clica num link quer ver AQUELE
   registro, não a lista de hoje. A conferência contra a lista foi removida: a
   ficha é buscada no servidor, que é quem decide se pode mostrar.
2. **Fornecedor desativado** dava "não está mais no cadastro". Agora a tela
   recarrega incluindo os inativos antes de desistir.

O lançamento já tinha a saída certa (abre em janela quando não está na lista) —
foi o que serviu de modelo.

### A BRECHA QUE A GUARDA DO REPOSITÓRIO PEGOU

A primeira versão do atalho conferia só a AÇÃO — e passou verde em tudo que eu
tinha escrito. Quem pegou foi `tests/test_permissoes_rotas.py`, a guarda que
exige escopo de objeto em rota que recebe o número de um registro:

> *"Rota recebe o número de um registro e é aberta a perfil restrito, mas não
> confere se o registro é dele."*

**Ela estava certa, e o furo era real.** `ver_titulos` é de TODO MUNDO — o que
limita cada um é a obra. Sem conferir o escopo, um supervisor preso a uma obra
mandava números em sequência e descobria QUAIS existem e o número interno de
cada um, sem abrir registro nenhum. É exatamente o que "fora do escopo responde
404, nunca 403" existe para impedir.

A trava virou `exigir_registro_no_escopo`, em `core/auth/permissoes.py` — junto
das irmãs, e não dentro do atalho: escopo é uma regra só, e espalhar a decisão é
o jeito garantido de um dia as duas divergirem. Ela leva cada tipo à trava que o
resto do ERP já usa; insumo, cotação e pedido de compra são cadastro central, e
quem enxerga por obra não alcança nenhum deles.

**Vale como lição de desenho:** o teste que pegou não é de negócio, é
ESTRUTURAL — lê o código das rotas e cobra a regra. Foi a segunda vez nesta
sessão que uma guarda dessas achou o que a leitura não achou.

### Número que não existe e número que não se pode ver respondem IGUAL

De propósito, e é a mesma regra do escopo: dizer *"existe, mas você não pode"*
já entrega que o número existe, e varrer números mapearia o sistema sem abrir
um registro. As duas respostas são a mesma tela, byte a byte — tirando o número
que a própria pessoa digitou. **Há teste comparando as duas.**

### Onde mexer quando aparecer registro novo

Tudo vive em `core/comum/atalho.py`, numa tabela só: o tipo, a tabela, a coluna
do número, a tela e a ação que o perfil precisa ter. Tipo novo é uma linha ali
— e dois testes conferem que toda tela apontada existe e que toda ação
declarada existe de verdade, porque qualquer um dos dois errado fecharia o
atalho em silêncio.

**O pedido de material é a exceção que vale explicar:** a tela dele lista
ITENS, não pedidos. Então `/erp/ir/SS-0001` não abre ficha — deixa a lista
filtrada naquele pedido, que é o que se quer ver: as linhas dele e em que pé
cada uma está.

### O que ficou de fora

- **Medição** ainda não tem número próprio único (ela é numerada dentro do
  contrato), então não entrou. Para chegar nela, o caminho é o contrato.
- **Link para quem não tem conta no sistema** não existe, e foi escolha: hoje
  todo link exige login. Abrir para fora significaria link com senha embutida —
  e um título carrega dado bancário de fornecedor. Se o dono quiser isso um
  dia, é decisão dele, e muda o desenho.


## Regras que não se discutem

### 1. Nada que rode antes de toda rota depende do ORM
A guarda de permissão (`before_request`) e o login leem o perfil por **SQL
direto** (`_perfil_bruto`). Motivo: em 02/09/2026 o código subiu com uma coluna
nova no modelo `Usuario` antes da migração ser aplicada; a guarda carregava o
`Usuario` pelo ORM e estourava em toda tela — inclusive na do botão que
aplicaria a migração. Impasse circular; ERP fora do ar. Há teste que segura.

### 2. Migração só pelo botão, nunca no boot
Uma migração com defeito no boot derrubaria os 15 módulos. E ao juntar ramo com
migração, o dono aperta o botão **no mesmo momento**.

### 3. Autorização: o padrão é NEGAR
Toda rota declara a ação; rota com id de registro confere escopo; fora do
escopo responde 404, nunca 403. Dois testes estruturais derivam isso do código.
Detalhe em `CONTEXTO.md` §3.9.

### 4. Escopo é UM caminho só
Listagem e detalhe passam pelo mesmo `aplicar_escopo`. Provado com banco de
verdade em `tests/test_escopo_banco.py`.

### 5. A produção não é alcançável a partir dos testes
`ERP_TEST_DATABASE_URL` só é aceita local e com "teste" no nome.

### 6. Como falar com o dono
Ele não é programador. Português simples, efeito antes de implementação, risco
e escolha sempre explícitos. Ver o topo do `CLAUDE.md`.

---

## Decisões já tomadas — não reabrir sem motivo novo

- **Alcance do operador é configuração por pessoa**, não regra do cargo
  (`escopo_visao`: PROPRIOS ou OBRAS_DESIGNADAS). Padrão: o mais restritivo.
- **Consumo de IA registra no ponto único do leitor**, em sessão própria, e
  o teto **só avisa** (Telegram aos ADMIN a 80% e a 100%). Nunca bloqueia.
- **Banco de teste no GitHub Actions**, não no PC nem num segundo banco no
  Render. Único caminho que também funciona para sessões do Claude na nuvem.
- **Fora do escopo = 404.** 403 num id que existe seria um oráculo.

---

## Incidentes

- **18/11/2026 — o e-mail não saía, e o sintoma acusava o inocente.** Ao
  configurar a conta do sistema e a do DP, as duas recusaram com *"o servidor
  recusou o(s) endereço(s): <endereço de destino>"*. A suspeita natural — e a
  minha — foi o provedor não liberar envio externo. **Ele desmontou com um
  dado que só ele tinha:** *"esses e-mails usamos há muito tempo e não [há]
  restrição nenhuma."*

  **A causa era nossa, e eram dois erros somados.** A tela pede *"como aparece
  para quem recebe"* e a dica do diálogo da conta do DP dizia *"ex.: DP — BWS
  Construções"* — então quem lê escreve um NOME. E `remetente_de` devolvia esse
  texto cru para o cabeçalho `From`. Um `From` sem `@` não é endereço: o
  `smtplib` tira dele o remetente do envelope, manda um envelope torto, e o
  servidor recusa o **DESTINATÁRIO**. Por isso a frase falava do endereço de
  destino, que estava certo o tempo todo.

  **A lição, que vale além deste caso:** campo de tela que convida a escrever
  uma coisa e código que espera outra é defeito, mesmo que cada metade pareça
  razoável sozinha. E quando o erro de um sistema de fora acusa um valor que a
  gente controla, desconfiar primeiro do que a gente mandou.

  **Consertado:** `remetente_de` sempre devolve algo com endereço dentro (nome
  puro ganha o endereço da conta; nome com endereço é respeitado), e a recusa
  de destinatário passou a trazer o código e o texto do servidor em vez de só
  o endereço — a informação estava na exceção e era jogada fora.
  Testes: `tests/test_remetente_sempre_tem_endereco.py`.

- **02/09/2026 — ERP fora do ar por banco atrasado.** Ver regra 1. Causa:
  outro chat juntou o ramo na `main` sem apertar o botão. Corrigido no mesmo
  dia; a tela "banco desatualizado" (503) substitui a página branca.
- **02/09/2026 — juntar na `main` matou a carga do painel OMIE.** Publicar
  reinicia o serviço. Regra em `app/apps/painel/HISTORICO.md`: perguntar
  antes de juntar.
- **05/09/2026 — três telas de Suprimentos nunca funcionaram, e ninguém viu.**
  Cotações, Pedidos e Banco de preços declaravam `function moeda(...)` por
  cima do `const moeda` da base. Em JavaScript isso é **erro de sintaxe**: o
  bloco inteiro de script da tela deixa de rodar, e ela abre só com o
  cabeçalho. O servidor respondia 200 com o HTML certo, então **nenhum dos
  2.000 testes via nada** — o erro só existe no navegador. Era isso que estava
  por trás do "não tem nada de mapa de cotação eu acho" do dono. Junto vieram
  `data(...)` em Pedidos e `adicionarSPsAoLote(...)` em Pagamentos: duas
  funções chamadas e nunca escritas.
  **Como se acha isso:** subir a aplicação num banco local e percorrer as
  telas num navegador de verdade, ouvindo o console. Meia hora. Está descrito
  em "Olhar as telas num navegador", abaixo.
- **05/09/2026 — publiquei o Banco de preços com erro 500.** Faltou um
  `{% endblock %}`. A homologação por perfil percorria só quatro perfis do
  roteiro e nenhum deles tem "comprar", então para essa tela ela conferia
  apenas o 403 — a página nunca chegava a ser desenhada. Corrigido no mesmo
  dia, com um caso por tela (`test_toda_tela_e_desenhada_por_quem_pode_abrir`)
  que abre cada uma das 27 telas com um perfil que PODE abri-la. Lição: teste
  que só confere recusa não prova que a tela existe.
- **05/09/2026 — inventei dados de exemplo em vez de ler as planilhas do
  dono.** Ele pediu "veja a minha planilha de novo de solicitações, veja os
  insumos"; eu escrevi cimento, areia e brita de cabeça. Refeito com os dados
  de verdade. Lição: quando o pedido cita uma fonte, a fonte é para ser lida.
- **05/09/2026 — Suprimentos entregue intransitável.** Não havia tela para
  criar categoria de insumo, e sem categoria não se cadastra insumo. A suíte
  passava inteira: ela cobria as regras de cada peça, nenhum teste percorria
  o caminho de quem chega numa base vazia. Corrigido no mesmo dia, com um
  teste que faz exatamente esse percurso contra Postgres de verdade
  (`tests/test_suprimentos_cadastro_banco.py`). Lição: regra testada não é
  fluxo testado — falta o caso do primeiro dia, com a base vazia.
- **01/09/2026 — painel de consumo de IA nunca funcionou.** A função de
  registro não existia e o painel não tinha lugar na tela. Lição: entrega que
  ninguém abriu na tela não foi entregue.

---

## O que falta (além do pendente AGORA)

- Consistência transacional: os quatro casos da `AUDITORIA_TRANSACIONAL.md`
  ganharam trava de linha (FOR UPDATE) e restrições únicas no banco
  (migração 031) em 03/09/2026. Ficaram de fora, ainda sem olhar: fechamento
  da prestação do fundo fixo, parcelas de locação, estorno, importação OFX,
  cancelamento em lote.
- Retenção de garantia na empreita; BeeVale/SomaPay; Suprimentos; Agenda —
  ver `ROTEIRO.md`.

## Olhar as telas num navegador

A suíte não abre tela nenhuma no navegador, e foi por aí que três telas mortas
chegaram à produção. Vale meia hora antes de publicar mudança de tela:

```
# 1. um Postgres descartável e um banco com o plano, um ADMIN e umas obras
initdb / pg_ctl start -o '-p 5433'   &&  createdb erp_olhada
DATABASE_URL=...erp_olhada  python  (schema.sql + aplicar_pendentes + aplicar_plano)

# 2. a aplicação apontada para ele
DATABASE_URL=...erp_olhada ERP_SECRET_KEY=qualquer PORT=5055 python app/main.py

# 3. o navegador, ouvindo o console
#    (Chromium já vem instalado em /opt/pw-browsers/chromium)
playwright: page.on("pageerror") e page.on("console") → qualquer erro é defeito
```

O que só isso mostra: erro de JavaScript que mata a tela inteira, tela que
carrega em branco, botão que não responde, número formatado errado. Nenhuma
dessas coisas aparece num teste que só olha o HTML que o servidor mandou.

## 06/11/2026 — AS FOTOS DO PORTAL ACHARAM CINCO DEFEITOS QUE A SUÍTE NÃO VIA

O dono pediu *"quero telas"* do portal da obra. Montei uma maquete que usa o
**template de verdade** e a **folha de estilo de verdade**, só com o `fetch`
dublado, e fotografei a 390 px de largura (celular). Olhar a foto achou cinco
defeitos que nenhum teste pegava, porque todos eram de APARÊNCIA, não de
lógica:

1. **Campo de lista fechada virando texto livre.** `listas_fechadas()` devolvia
   a chave `categoria`, mas o campo do formulário se chama
   `categoria_transporte`. A tela não reclama: desenha uma caixa de texto. Sete
   campos estavam assim (`tipo_contrato`, `pix_tipo`, `uf`,
   `categoria_alimentacao`, `categoria_transporte` em dois pedidos,
   `meio_transporte`). A obra ia digitar "moto", "motinha" e "veículo próprio"
   para a mesma coisa, e o DP ia traduzir à mão.
2. **22 campos saindo com o nome do banco** — "aux transporte", "conceder",
   "categoria transporte" — porque o `ROTULO` só cobria os campos que eu tinha
   olhado.
3. **`admissao` e `data_nascimento` caindo como texto**, sem abrir calendário.
   Data em texto livre volta "12/3", "12-03-26" e "ontem".
4. **Campo de sim/não como texto livre** (`conceder`, `dependente_ir`,
   `salario_familia`): voltaria "s", "sim", "SIM" e "pode".
5. **A situação do pedido chegando na obra como `EM_ANALISE`**, em vez de
   "Em análise". O portal mandava `sol.situacao` cru.

**O conserto de fundo, e é ele que importa:** `listas_fechadas()` passou a ser
montada a partir do `DA_LISTA` do próprio cadastro (`cadastros/pessoas.py`),
com a chave sendo o NOME DO CAMPO. Lista que mudar no cadastro muda no portal
sozinha, e não há mais duas listas para manter de acordo. Cargo e convenção vêm
do banco. A opção fora de uso (cartão do transporte) não aparece para quem abre
pedido novo, mas o cadastro antigo que já a tem continua lendo.

**Cinco travas novas em `tests/test_caixa_e_portal.py`**, porque todos esses
erros eram silenciosos: campo de lista fechada sem caixinha, lista que é cópia
em vez da do cadastro, opção fora de uso aparecendo, campo de data sem
calendário, campo sem rótulo em português, e a situação em código. As travas
percorrem a lista de campos dos tipos de pedido — não a minha memória.

**O que a foto NÃO prova:** o campo de data apareceu como `mm/dd/yyyy` nas
fotos. Isso é do navegador do contêiner (o Chromium sem interface ignora o
idioma na hora de desenhar o campo nativo de data); no celular em português
sai `dd/mm/aaaa`. Não dá para o site mandar nesse formato — quem manda é o
aparelho.

**Como refazer as fotos:** o gerador da maquete e o script do Playwright ficam
no bloco de rascunho da sessão; são 20 linhas cada, e o importante é o método —
**usar o template de verdade, nunca uma cópia escrita à mão.** Uma maquete
escrita à mão mostra os defeitos que eu inventei, não os que estão no código.

## 06/11/2026 (tarde) — AS TELAS DO CADASTRO, E OS CINCO DEFEITOS QUE ELAS MOSTRARAM

Ele pediu as telas do cadastro de colaborador. Desta vez não foi maquete: subi
um **banco descartável de verdade** (`erp_olhada` na 5433, schema + as 91
migrações + 20 pessoas semeadas + um ADMIN), rodei a aplicação na porta 5055 e
fotografei com o Playwright, logado. É o método que o próprio `HISTORICO.md`
recomenda, e ele achou cinco coisas que a suíte inteira não via:

1. **O botão "+ Colaborador" NÃO FAZIA NADA.** `formulario()` montava o
   diálogo inteiro e nunca chamava `showModal()`; só `abrirFichaCompleta`
   abria. Sem erro no console, sem nada na tela — o botão simplesmente não
   respondia. Agora quem preenche a janela abre a janela.
2. **A tela PROMETIA o bloco de jogar documento no cadastro novo e não tinha
   bloco nenhum.** O caminho só existia para quem já estava cadastrado. Isso
   feria a regra dele de 17/09 ("uma porta só, o documento entra DENTRO").
   Construído o que faltava: rota `/erp/api/colaboradores/documento/ler` (irmã
   das que já existiam para obra nova e empresa nova),
   `preenchimento.sugerir_para_nova_pessoa()` e o bloco no topo da aba
   Identificação. **Diferença em relação à pessoa que já existe:** aqui o CPF
   lido PREENCHE o campo (é o que falta), mas se já houver cadastro com ele a
   tela para e oferece abrir o existente — é assim que nasce pessoa duplicada.
3. **"Na contabilidade" aparecia duas vezes com números diferentes:** o painel
   contava PEDIDOS abertos, o filtro lateral contava PESSOAS na etapa. Lado a
   lado, 0 e 1. O painel virou "Pedido em aberto / esperando a contabilidade".
4. **"Choose File / No file chosen" em inglês** em todo o ERP, e cortado no
   celular. Não dá para traduzir o campo nativo — quem manda é o aparelho. A
   base agora o envolve num rótulo `.escolher` em português e mostra o nome do
   arquivo escolhido. **Mora no `erp_base.html` e no `erp.css`**, junto da
   máscara e da busca: vale para as 18 telas e tela nova nasce certa. O portal
   deixou de ter a cópia dele.
5. **Duas janelas mortas** (`erp_agenda.html` e `erp_notas_emitidas.html`):
   `<dialog id="dlg">` declarado, com botão de fechar, e nunca aberto por
   ninguém. Removidas.

**E um acabamento:** a busca automática entrava nas 27 UFs (passam do limite de
12), virando um campo de filtro em cima de um `<select>` órfão, sem rótulo. A
base agora pula listas em que toda opção tem até 4 letras — sigla se acha de
olho; o limite existe para lista de NOME (obra, fornecedor, pessoa).

**Três travas novas em `tests/test_telas_javascript.py`**, e duas delas
acharam sozinhas as janelas mortas:

- tela que declara `<dialog>` precisa chamar `showModal()` nele em algum lugar;
- função que escreve em `dlg-corpo` precisa abrir a janela ela mesma (separar
  as duas coisas foi exatamente o defeito do "+ Colaborador": um chamador
  abria, o outro não);
- tela que convida a "jogar o documento" precisa ter campo de arquivo.

**O que as fotos NÃO provam:** a leitura do documento na pessoa nova não foi
exercitada com documento de verdade — não há um RG neste contêiner. O caminho
é o mesmo que já funciona para obra e para empresa, mas isso é raciocínio, não
teste.

**Uma fragilidade encontrada de raspão, e deixada em aberto:** o banco aceita
`colaboradores.etapa` com valor que não existe em `ETAPAS` — descobri porque o
meu dado semeado gravou `AGUARDANDO_CONTABILIDADE` e a tela mostrou o código
cru. Pelo sistema isso não acontece (o serviço valida); só por SQL direto. Uma
trava `CHECK` no banco resolveria, mas é migração nova — perguntei ao dono e
está esperando resposta.

**Como refazer as fotos** (vale meia hora antes de publicar mudança de tela):
banco descartável + schema + `migrar.py` + semear + `seed_admin` + aplicação na
5055 + Playwright logado, ouvindo `pageerror` e `console`. Os scripts ficam no
bloco de rascunho da sessão.

## 06/11/2026 (noite) — O E-MAIL DA CONTABILIDADE VIRA CAMPO DE TELA

Ele, com todas as letras: *"o e-mail da contabilidade eu acho que tem que ser
colocado no aplicativo. Porque tem algum canto ali nas configurações (…) deixa
o campo, cria um local para eu poder adicionar essa informação."*

Está certo, e a parte de baixo já existia — o endereço sempre foi lido de
`parametros['contabilidade_emails']`, nunca de variável de ambiente. **O que
não existia era o campo.** Agora existe: `definir_enderecos()` em
`core/contabilidade.py`, a rota `/erp/api/dp/contabilidade/emails` e um bloco
na tela.

**Onde o bloco ficou, e por quê:** em Pessoal › Contabilidade, **acima dos
pedidos**, não num menu de configurações. Sem esse endereço preenchido nenhum
pedido sai, e quem vai descobrir isso é justamente quem está tentando enviar.
Vazio, o bloco fica VERMELHO e diz o que falta; preenchido, mostra para onde
vão os pedidos, com um botão "Trocar".

**Três decisões que valem registro:**

- **Aceita mais de um endereço** (vírgula ou ponto e vírgula). Contabilidade
  costuma ter mais de uma pessoa no assunto, e mandar só para uma faz o pedido
  parar nas férias dela.
- **O feitio é conferido ANTES de gravar.** Endereço torto
  ("contabilidade@escritorio", "fulano@gmail,com") só apareceria semanas
  depois, num pedido que a contabilidade nunca recebeu e que o ERP ficou
  cobrando de ninguém.
- **Trocar fica registrado em `eventos`.** Esse endereço desvia TODO pedido
  novo; um desvio silencioso seria descoberto tarde.

**Um erro meu que o teste pegou na hora:** chamei `registrar_evento` passando
o objeto `Usuario` onde vai o `usuario_id`, e a chave do parâmetro (texto)
onde `entidade_id` é BIGINT. O banco recusou. A chave passou para dentro do
`detalhe` e o id ficou 0. Vale a nota: `entidade_id` é NÚMERO, e parâmetro é
identificado por texto.

**E um defeito de layout que a foto mostrou:** a aba ativa aparecia CORTADA na
borda da barra azul. Causa: o cálculo que traz a aba ativa para a vista roda
antes de as fontes carregarem — mede com a fonte do sistema, que é mais
estreita, conclui "cabe", e quando a fonte de verdade chega tudo cresce. Agora
ele roda de novo em `document.fonts.ready` e no `resize`. Isso só apareceu
porque **Pessoal passou a ter 14 abas** depois que o Ponto entrou nela
(06/11, de manhã) — com 4 abas o erro de medida não dava para ver.

**Fica anotado para decisão do dono:** 14 abas numa barra só é muito, mesmo com
rolagem e com o botão "Telas". Vale repensar o agrupamento de Pessoal — mas
isso é escolha dele sobre o menu dele, não conserto.

## 07/11/2026 — UMA PORTA SÓ: o portal separado foi desfeito

**A decisão mais importante desta área até agora, e ela é dele.** Eu tinha
construído um portal à parte, pendurado no login do aplicativo do ponto. Ele
entrou, olhou, e desmontou:

> *"eu entrei aqui no portal e acho que você não compreendeu bem como é que é
> a ideia (…) como é que funciona hoje? Eles têm um portal do Pipefy e lá eles
> fazem todo tipo de solicitações. Financeiro, suprimento, diário de obras,
> cadastro colaboradores, solicitação do departamento pessoal e etc. Só que o
> Pipe é só um formulário de entrada de dados. Por lá não se gerencia nada
> (…) o ponto fica só para ponto, e o ERP a gente utiliza um outro acesso mais
> completo (…) o cara vai ter o login, acesso do ERP e vai fazer a requisição
> dele. Aí, só que num ambiente, digamos, mais enxuto para utilizar no
> celular."*

**Os dois erros que eu cometi, e eles são do mesmo tipo:**

1. **O portal separado recriava o defeito do Pipefy.** O que torna o Pipefy
   insuficiente não é o formulário — é que o formulário mora num sistema e a
   gestão mora em outro. Um portal à parte faz isso de novo.
2. **Solicitação não é assunto do DP.** A obra pede de tudo. Um portal de DP ou
   vira quatro portais, ou vira um ERP paralelo pela metade.

O erro comum: **otimizei a entrada e esqueci o acompanhamento.** Formulário é a
parte fácil; o que falta na empresa é saber em que pé está o que foi pedido.

### O que ficou decidido (por ele, em 07/11)

- **O ponto é só para o ponto.** CPF e PIN, para bater ponto. Nada mais.
- **Todo o resto entra pelo ERP**, com um login e um sistema de permissão.
- **Gente de fora e parceiro entram pela mesma porta**, mudando só a permissão.
- **PARCEIRO só olha**, por enquanto: *"Se eu entender que é necessário dar, eu
  posso criar um perfil diferente."*
- **O Pipefy sai de uma vez, sem paralelo.**

### O que mudou no código

| Antes | Agora |
|---|---|
| `/erp/portal`, pública | `/erp/portal`, com `@login_obrigatorio` e ação declarada |
| identidade: sessão do app do ponto | identidade: sessão do ERP (`usuario_id`) |
| alcance: `papeis.obras_recentes` do ponto | alcance: `obras_do_usuario`, o do ERP |
| autoridade: `papeis.e_administrativo` | autoridade: a ação `solicitar_dp`, que já existia |
| 4 rotas na lista de públicas | **lista de públicas voltou a ter só 7** |

**A melhor parte é o que SUMIU:** a ponte carregava uma segunda regra de
alcance e uma segunda marcação de autoridade. As duas foram apagadas. **Nenhuma
ação nova foi criada** — e o `PARCEIRO` já estava fora de `solicitar_dp`, então
a decisão dele já era a regra em vigor, sem uma linha de código novo. Duas
regras de permissão em paralelo divergem no primeiro mês; agora há uma.

### O que a tela faz com quem só olha

Quem não tem `solicitar_dp` não vê o formulário — só a lista do que existe.
**Esconder o botão não é a segurança**: a rota recusa igual. É só não oferecer
o que vai ser negado.

### As travas

- `test_permissoes_rotas.py` cobrava a lista de públicas e **pegou as quatro
  rotas saindo** — era para isso que ela existia. Ganhou também um teste de que
  `/erp/portal` responde 404: rota pública esquecida é porta aberta que ninguém
  lembra de fechar.
- `test_caixa_e_portal.py` ganhou o teste de que o `PARCEIRO` não abre pedido —
  para que ninguém conceda sem perceber, e para que o dia em que ele decidir o
  contrário seja uma mudança consciente.
- E um teste de que a tela **não manda mais ninguém para `/ponto/app`**.

### 🩹 E A TELA ESTAVA SEM ESTILO EM PRODUÇÃO DESDE 06/11

Achado ao abrir a tela de verdade no navegador: ela pedia
`url_for('static', …)` — o `static` DA APLICAÇÃO — mas o `erp.css` mora no
blueprint do ERP, que é `erp.static`. **A página subiu em produção sem folha de
estilo nenhuma**, e nada acusou: o servidor responde 200 na página, o 404 é só
do arquivo, e isso não aparece em teste que olha HTML.

**O pior é por que eu não vi:** a maquete que usei para fotografar carregava
uma CÓPIA LOCAL do `erp.css`. A foto saía bonita enquanto a página de verdade
estava pelada. **Maquete com arquivo local esconde exatamente este erro** — e é
por isso que a foto desta vez foi tirada da aplicação no ar, com banco de
verdade, e não de maquete.

Virou trava: `test_telas_javascript.py` recusa `url_for('static', …)` em
qualquer tela do ERP.

### ⚑ O QUE DEPENDE DELE, e trava o corte do Pipefy

Como **não vai haver paralelo**, antes do corte os tipos de pedido das outras
áreas — financeiro, suprimentos, diário de obra — precisam existir aqui. **Hoje
só os do DP existem.** Os exports que chegaram a este repositório são só os
pipes do DP (`CADASTRO_COLABORADORES` e `SOLICITAÇÕES DP`).

**Perguntar a ele, no começo da próxima sessão:** quais são os tipos de pedido
do portal do Pipefy, e quais três ou quatro a obra mais usa — esses têm de
estar prontos primeiro.

## 08/11/2026 — O PORTAL DIVIDIDO POR ÁREAS, e a conversa que eu devia ter puxado

Ele entrou no portal publicado e viu só pedidos de DP:

> *"Não liberamos ainda os demais, mas precisa estar dividido em áreas não?
> Havia comentado pra discutirmos a melhor forma de fazer mas acho que isso não
> aconteceu."*

**As duas coisas estão certas, e a segunda é a que importa.** Ele pediu, em
07/11, que discutíssemos a melhor forma. Eu respondi sobre o ACESSO (login,
permissão, uma porta só), ele concordou, e eu fui implementar — **a estrutura
dos pedidos em si nunca foi discutida.** O erro não é de desenho, é de
processo: respondi a parte da pergunta que eu sabia responder e tratei a
conversa como encerrada.

### O que foi feito agora (porque isso ele já afirmou)

- A tela deixou de se chamar "Pedidos ao DP" e virou **Solicitações**;
- **escolhe-se a ÁREA antes do tipo** — lista corrida com quatro áreas
  misturadas obriga a ler tudo para achar o seu;
- **a área que ainda não abriu APARECE, marcada**, e diz onde pedir enquanto
  isso. Esconder o que falta ensina que o sistema só serve para DP — e aí o
  material continua indo por WhatsApp, que é o que se quer acabar;
- **"O que você já pediu" é UMA lista, de todas as áreas.** A pessoa quer saber
  o que está parado, não caçar área por área.

As áreas vivem em `portal.AREAS`, e **cada tipo sabe de que área é**
(`TIPOS_POR_AREA`) — não há segunda lista no JavaScript, senão um tipo novo
nasce fora de qualquer área e ninguém nota.

### O QUADRO DE VERDADE, que muda o tamanho do trabalho

Fui olhar o que o ERP já tem, e é melhor do que parecia:

| Área | O que já existe |
|---|---|
| **Pessoal e DP** | 11 tipos, prontos e no portal |
| **Material e compras** | `suprimentos/solicitacao.py` — vários itens, acompanhamento POR ITEM. Pronta, fora do portal |
| **Pagamentos** | o título com solicitante, aval e aprovação. Pronto, fora do portal |
| **Diário de obra** | **não existe em lugar nenhum** |

**Não são quatro sistemas a construir: são duas portas a ligar no que já
funciona, e um sistema novo.**

### ✅ AS TRÊS DECISÕES — RESPONDIDAS POR ELE EM 08/11/2026

**O portal tem QUATRO coisas, e só elas:** lançar solicitação de pagamento,
lançar solicitação de suprimento, lançar diário de obra, e as requisições de
DP. *"Todo o resto, quem tem o acesso via ERP, vai poder fazer lá de forma mais
ampla e mais completa."*

**E nada além do DP é liberado agora:** *"eu nem quero que esteja liberado nada
além do DP. A gente vai começar pelo DP."*

**1. Pagamento — a obra LANÇA de verdade, não é pedido convertido.** Minha
proposta estava errada: *"a obra ela faz o lançamento realmente. Lança nota,
lança boleto, lança categoriza, lança obra e tudo mais."* Com duas exigências
juntas: **usar IA** para facilitar o preenchimento, e **associar ao pedido de
compra** — o sistema tenta casar a nota/boleto com o pedido. O Pipefy já faz
essa associação hoje.

**2. Material — é o mesmo do suprimentos, sem segunda versão.** *"É para ser
igual ao do suprimento. É a listagem lá dos insumos, quantidade, tudo.
Aproveitando o sistema, não tem porque que tá criando duas coisas se já existe
uma."* Catálogo, e ponto.

**E uma coisa que faltava no meu levantamento:** como nem todo mundo pode
cadastrar insumo, existe a **requisição de cadastro de insumo novo**. É um tipo
de pedido, não um cadastro direto.

**3. Diário de obra — fica para depois de construir, mas o desenho foi dado**
(ver a seção dele abaixo).

**O QUE NÃO ENTRA NO PORTAL, por decisão dele:** a área de **engenharia**
(comercial, controle de documentação, protocolo de documentos, medição, geração
de título). *"Não necessariamente precisa estar no portal, porque as pessoas
vão utilizar diretamente o sistema."*

**QUEM LANÇA É O ADMINISTRATIVO DA OBRA**, não o encarregado. *"Quem lança
realmente é o administrativo da obra, não é encarregado, não."*

**A REGRA GERAL QUE FECHA O DESENHO:** celular = ambiente simples para as
requisições do dia a dia; computador = o ERP completo, conforme o
permissionamento, para ver com detalhe, acompanhar, gerar relatório. O ponto
fica separado dos dois.

**O escopo do Pipefy ENCOLHEU** com isso: *"o Pipefy, ele tinha toda aquela
limitação, porque ele era só entrada de dados, ele não era gestão. Mas hoje a
gente faz a gestão pelo ERP."*

### ✅ A SEGUNDA RODADA DE RESPOSTAS DELE (10/11/2026)

Respondeu as seis perguntas que tinham sobrado no `MANUAL_DP.md`. Cinco
viraram código no mesmo dia; uma ficou esperando um arquivo dele.

**1. A OBRA É OBRIGATÓRIA EM TODO PEDIDO.** *"Eu quero que seja obrigatória,
porque a gente não sabe de onde é que está vindo aquela pessoa, para onde
está indo trabalhar."* ⚑ **A ordem das duas fontes é a parte que importa: o
que o PEDIDO diz vence, e só na falta dele vale a obra do cadastro.** O caso
que define isso é a TRANSFERÊNCIA — a obra que pede é a de DESTINO, e deixar o
cadastro vencer mandaria o pedido para a obra de onde a pessoa está saindo.

A obra entra em todos os tipos por `tipos_para_tela()`, **não copiada em cada
um**: esquecer de copiá-la no tipo número doze seria o defeito garantido, e ele
só apareceria quando alguém tentasse abrir justamente aquele pedido, com tudo
já digitado. Há trava. No portal, quem alcança **uma obra só** já a vê
escolhida — perguntar o que tem uma resposta só é um toque a mais no celular.

**2. "REQUERENTE" SAIU DE USO.** *"Requerente era assim: eu solicito por
alguém; aí esse alguém é o requerente. Mas vamos deixar de fora por
enquanto."* ⚑ **A COLUNA FICA, e isso é escolha:** há pedidos e cadastros
gravados com ela, e apagá-los tiraria a resposta de "quem pediu isto?" de
registros que já existem. O que saiu foi PERGUNTAR. E a coluna da planilha
entrou em `IGNORADAS_DE_PROPOSITO` no importador — coluna que o sistema deixa
de guardar tem de aparecer no relatório com o motivo, senão o dado some da
planilha para o ERP sem ninguém ver.

**3. O NÚMERO DO CARD DO PIPEFY não é mais campo de cadastro.** Ninguém digita
nem vê. ⚠️ **O valor continua saindo para a folha enquanto o Pipefy viver:** o
Análise de SPs monta com ele o link para o card, e zerá-lo hoje quebraria esse
link para quem veio da importação. Ele morre junto com o Pipefy.

**4. O VALOR DA DIÁRIA FICA À VISTA PARA TODO MUNDO**, inclusive CTPS: *"pode
deixar à vista"*. Quem é CTPS às vezes trabalha no fim de semana e recebe
diária por esse dia (hoje a empresa prefere hora extra, mas o caso existe).
Esconder o campo obrigaria a trocar o tipo da pessoa para preenchê-lo.

**5. A GRATIFICAÇÃO NÃO PRECISA DE CAMPO NOVO.** Eu tinha perguntado se
faltava dizer a periodicidade; não falta. A regra, nas palavras dele: *"se ela
é parcela única, é paga apenas no final do mês; quando não é, é dividida entre
a quinzena e o final do mês."* ⚑ **A marca "parcela única" já diz as duas
coisas** — e `analisesps/gratificados.partes_do_mes()` já fazia exatamente
isso desde 17/10. Conferi antes de propor campo novo; **a pergunta era minha,
não uma lacuna do sistema.**

**6. O ID FORTES POR ARQUIVO fica esperando:** *"depois eu mando o modelo."*

**ANOTADO PARA DEPOIS, por ele:** *"mais na frente, a rescisão vai gerar um
rateio baseado no ponto da pessoa. Mas aí depois a gente pensa nisso."* Nada
começado — fica aqui para não se perder.

### 🔓 A CONFERÊNCIA DO DP NÃO TRAVA O PONTO, e os acréscimos viraram configuração (10/11/2026)

**DUAS DECISÕES, e a primeira é das que mudam o desenho.**

**1. "A obra pediu, libera."** Ele:

> *"Eu não quero que a conferência impacte no ponto, porque eu quero que a
> pessoa cadastre e, a partir daquele dia, ele já consiga bater ponto no ato
> do cadastro. Fica lá para o DP terminar de conferir (…) **quem diz que é
> para admitir ou não é a obra.** O DP vai intermediar ali para ver se a
> pessoa está no cargo correto, se o dia da assinatura vai ser aquele mesmo
> ou um pouquinho mais na frente. Mas a obra pediu, libera."*

**Conferi: já era assim.** O ponto olha a **situação** (ativo/desligado/
afastado), nunca a **etapa** — a distinção ETAPA ≠ SITUAÇÃO, que nasceu em
05/11, é exatamente o que torna isso possível. Quem é cadastrado hoje nasce
ATIVO e bate hoje.

⚑ **MAS HAVIA UM BURACO, E ELE IA MORDER NESSE CENÁRIO EXATO.** O caminho que
lê o cadastro DO ERP usava **só `c.admissao`** para saber quando o contrato
começa. Na descrição dele, o DP pondera a data da assinatura — e empurrar essa
data faria **quem já vinha batendo ponto PARAR DE BATER**, sem ninguém
entender por quê. Agora é `LEAST(c.data_inicio, c.admissao)`: o primeiro dia
em que a pessoa trabalhou. ⚠️ **O caminho que lê a PLANILHA já fazia assim**
(`registro.py`) — era o do ERP que divergia, e ele é justamente o que fica
quando a planilha morrer. Defeito que só apareceria depois do desligamento da
planilha, quando ninguém mais lembrasse de procurar aqui.

**Virou trava estrutural** (`tests/test_diarias_e_ponto_liberado.py`): se
alguém escrever "etapa" na regra de quem bate ponto — por zelo, achando que
cadastro não conferido não devia bater —, a suíte quebra. Conferido injetando
o defeito de volta.

**2. Os acréscimos da diária saíram do código.** Ele: *"esses números ainda
valem atualmente, mas isso é algo que deva ficar dentro de uma configuração."*
Eram constantes em `analisesps/folha_diaristas.py` (20 feriado, 10 sábado, 20
domingo, vigia fora): mudar um número de negócio exigia programador e deploy.

Agora: **Configurações › Diárias**, em `core/diarias.py`. ⚑ **Os padrões são
exatamente os números de hoje**, e isso não é detalhe — configuração nova que
muda o resultado no primeiro dia é armadilha: o número muda, ninguém mexeu em
nada, e a desconfiança cai no sistema inteiro. Duas regras que o módulo
guarda e têm teste: **feriado vence o dia da semana e não soma com ele**
(feriado no sábado paga feriado, e só) e **"VIGIA NOTURNO" continua recebendo
diária** (igualdade, nunca "começa com" — trocar isso tiraria o pagamento de
um turno inteiro).

⚑ **A CONFIGURAÇÃO MORA NO ERP e a conta continua no Análise de SPs**, que lê
daqui. Mora aqui porque o cadastro está aqui e a folha está vindo para cá —
parâmetro guardado no sistema que vai ser desligado mudaria de casa duas
vezes. E a leitura **nunca levanta**: sem resposta, valem os padrões e fica o
aviso no log. Folha não pode parar por causa de um parâmetro.

### 📗 A CRÍTICA DELE AO MANUAL — o que eu tinha errado (10/11/2026)

Ele leu o `MANUAL_DP.md` e devolveu uma lista. **Quatro erros meus**, e cada
um vale guardar porque o mecanismo se repete.

**1. O "pré-cadastro" era invenção minha, e não do Pipefy.** Eu tinha
escrito no manual que copiei a ideia do pipe. Ele: *"nunca existiu
pré-cadastro. O pipe de cadastro de colaboradores é COMPLETÍSSIMO, ele tem
todas as informações."* ⚑ **O mecanismo do erro:** vi um pipe com 7 fases,
li "Cadastro Inicial" no nome da primeira e concluí que o cadastro entrava
pela metade. O nome da fase descreve **em que pé está a conferência**, não
quanta informação chegou. Atribuí ao sistema dele um desenho que era meu.

**2. Eu propus cortar campos de PAGAMENTO achando que eram enfeite.** Tinha
listado *cesta básica extra*, *adicional de transferência*, *parcela única*,
*recebe via SP* e *id_fortes* como candidatos a sumir. Ele desfez e deu a
régua certa: *"tem muita coluna no Pipe porque na planilha tem informações
que não têm nada a ver, apenas para movimentação dentro do processo (…) o
importante são os campos cadastrais. Aí tem campos que refletem no
pagamento, que não são obrigatórios, são opcionais, que a pessoa pode não
ter."* ⚑ **A régua não é "quantos campos", é QUEM USA O CAMPO:** campo que
alimenta cálculo de pagamento fica, mesmo que só 20 pessoas o preencham;
campo que existia para mover card sai.

**3. O ID Fortes era o pior da minha lista, e é a chave do sistema.** Ele:
*"é o registro do colaborador na contabilidade. Na folha da contabilidade
não tem CPF: ele usa o ID e o nome. Se houver um homônimo, vai ser
distinguido através do ID."* O Análise de SPs **já depende dele** — sem o
de/para, gente cadastrada aparece na folha como "fora do cadastro", sem
pagamento. Falta a atualização em lote por arquivo, que ele deixou para
depois.

**4. ASO e CTPS obrigatórios eram zelo meu.** *"ASO seria o correto, mas não
vamos colocar como obrigatório ainda"*; *"carteira de trabalho para quem não
é prestador não fica mais obrigatório"*. ⚑ **Obrigatoriedade que a empresa
não pratica vira aviso que todo mundo aprende a ignorar — e aí o aviso de
verdade some junto.** Os três (com a foto) continuam no catálogo e continuam
sendo arquivados; o que saiu foi o "falta isto para admitir".

**O QUE FOI LIDO NO ANÁLISE DE SPs**, a pedido dele (*"você verifica na
Análise de SPs o que é necessário lá"*), e está no manual §2.3-ter: **são SEIS
folhas**, cada uma puxando campos distintos — contabilidade (CTPS), diaristas,
auxílio-alimentação, auxílio-transporte, gratificados/mensalistas e pagamento
via SP. Três descobertas que mudam o desenho: **o vínculo é decidido POR DIA,
não por pessoa** (daí data de início E data de admissão serem campos
diferentes); **"Cartão" no transporte quer dizer NÃO pagar em dinheiro** (foi
origem de pagamento em dobro); e **o autônomo mensalista não entra em folha
nenhuma** — gera registro de pagamento, como PJ.

**O QUE FOI CONSTRUÍDO NO MESMO DIA:**

- **A foto vem do PONTO** (`pessoas.foto_do_ponto`): a escolhida na tela do
  ponto, ou, não havendo escolha, **a primeira que a pessoa bateu** — que é o
  que ele descreveu. ⚑ **Só LEITURA, e protegida por savepoint:** o schema do
  ponto é de outra área e pode não existir; em Postgres, consulta que falha
  aborta a transação inteira mesmo pega por `except`. E o ERP **não grava** no
  ponto — fixar a escolha lá é mudança na área dele.
- **A busca de pessoa** (`/erp/api/colaboradores/buscar`): três letras ou o
  CPF, no máximo oito resultados, com escopo por obra. ⚑ Substituiu um
  `<select>` que carregava **o cadastro inteiro** na página — bastava abrir o
  código para copiar os 575 nomes. Preocupação dele: *"talvez pela LGPD a
  gente não possa expor uma lista de funcionários."* O campo `tipo: "pessoa"`
  do `perguntar()` é novo e serve a qualquer tela.
- **"Esqueci minha senha"** (`/erp/esqueci-a-senha`): *"é necessário. Não
  deixar a autonomia."* ⚑ **Três cuidados, e cada um fecha um buraco:** a
  resposta é **idêntica** exista a conta ou não (senão a tela vira máquina de
  descobrir quem trabalha na empresa); **um pedido a cada dez minutos** por
  pessoa (senão qualquer um enche a caixa de alguém — e, pior, cada pedido
  invalida o link anterior, então bastaria repetir para impedir a pessoa de
  entrar); e **conta bloqueada não recebe link**.
- **`AGENTE_DP.md` §6-quater e §6-quinquies**: a escala de autonomia que ele
  ditou (dependente, dado cadastral e cobrança o agente faz sozinho; cadastrar,
  desligar, mexer em cargo/salário e encaminhar rescisória exigem pessoa) e
  **como a documentação da contabilidade é conferida**. ⚑ A resposta à
  pergunta dele sobre o tipo do documento: **o sistema não adivinha** — o tipo
  vem do PEDIDO que originou a resposta. E o ERP **confere, não recalcula**: um
  número meu divergindo da contabilidade por centavos criaria uma discussão por
  mês.

**E UMA MUDANÇA DE CALENDÁRIO:** *"eu sei que a gente vai sair do Pipefy aos
poucos, mas na totalidade (…) a cada maturação de cada processo a gente vai
liberando."* Antes estava registrado que o Pipefy sairia **de uma vez**, o que
obrigava financeiro e suprimentos a existirem aqui antes do corte. **Saindo
por processo, o DP pode sair sozinho** assim que estiver maduro — como já
aconteceu com o MobPonto. Isso destrava o calendário.

### 📘 O MANUAL DO DP, e as três correções que ele trouxe (09/11/2026, migração 096)

**Há um arquivo novo para ler antes de mexer no DP: `MANUAL_DP.md`.** Ele
nasceu de um pedido dele, e o pedido vale ser lido inteiro porque explica para
que serve:

> *"Eu quero entender o que foi que você depreendeu de tudo aquilo e como é
> que está funcionando a parte das fases (…) como é que a gente está enviando
> essas informações para a contabilidade (…) o que é que a gente precisa fazer
> para deixar os e-mails ativos e funcionando, como é que eu faço para testar
> (…) até para eu já fazer alguma crítica antes de colocar em prática."*

Ele diz, em português e sem código: as três contas de e-mail e o que cada uma
faz, como sai o pedido à contabilidade (com o texto do e-mail inteiro), como a
resposta é lida, **os cinco passos para ligar e como testar cada um**, os
campos e as duas listas de obrigatoriedade, as etapas, e — a parte que mais
importa — **"o que eu assumi e você precisa confirmar"**, com 11 perguntas
abertas. Quando ele responder, as respostas entram aqui e no manual.

**TRÊS COISAS ELE CORRIGIU NO MESMO PEDIDO:**

**1. Não existe "pré-cadastro".** *"Você colocou lá pré-cadastro colaborador,
não existe esse pré-cadastro, existe o cadastro, ponto final. O cadastro já
tem que vir com documentação e tudo mais."* O tipo da fila dizia "a obra manda
o nome e o CPF; o DP completa" — eu tinha copiado do Pipefy. ⚑ **A diferença
não é de palavra, é de quem faz o quê:** daquele jeito o DP ficava perseguindo
documento por WhatsApp, que é o trabalho que a fila existe para acabar. Agora
é `CADASTRO`, a obra abre COM os papéis, e o DP CONFERE. A migração renomeia
as linhas já gravadas — tipo renomeado no código e linha velha no banco seria
um pedido que some da tela sem ninguém apagar.

**2. Colaborador e usuário do sistema não se conheciam.** *"É para haver uma
correlação entre isso aí (…) quando uma pessoa for desativada do cadastro, for
demitido, sair da empresa, a gente precisaria automaticamente bloquear o
acesso dela."* Agora `colaboradores.usuario_id` liga os dois, e **desligar
bloqueia o acesso sozinho**. ⚑ É o tipo de esquecimento que NÃO aparece: o
ex-colaborador continua entrando e vendo obra, pagamento e gente, e nada
quebra para denunciar. O login é **bloqueado, nunca apagado** — apagar levaria
junto a autoria de tudo o que a pessoa lançou.

⚑ **A LIGAÇÃO FICA NO COLABORADOR, e não no usuário**, de propósito: nem todo
operador do ERP é colaborador da BWS (o parceiro da obra, a fiscalização, o
contador). Pôr a coluna no usuário obrigaria todo mundo a ter um colaborador
do outro lado.

**3. O primeiro acesso agora é por CONVITE** — desenho dele: *"eu vou
cadastrar o e-mail da pessoa, configurar o perfil, e disparar um e-mail para
ela gravar a senha dela."* Operador cadastrado **sem senha** recebe um link e
escolhe a própria. ⚑ **Isso é melhor por SEGURANÇA, não só por comodidade:**
hoje alguém escolhe a senha pela pessoa e manda por WhatsApp — a senha passa
por um terceiro, fica escrita numa conversa que ninguém apaga, e quase nunca é
trocada. Com o convite, **ninguém além da pessoa conhece a senha dela**.

**O que protege o link:** 32 bytes sorteados, guardado no banco **só como
resumo SHA-256** (um backup vazado não abre conta nenhuma), **uso único**,
**7 dias**, convite novo mata o anterior, e **convite não ressuscita acesso
bloqueado** — sem essa última, bastaria um link velho no e-mail para o
demitido voltar a entrar. Tudo isso tem teste.

**A OITAVA ROTA PÚBLICA DO ERP**, e a primeira em muito tempo: a tela de
definir senha. Ela é pública pelo único motivo que justifica — *quem abre o
link ainda não tem senha*, então não existe login a exigir. A trava
`test_permissoes_rotas` tem a lista fechada, e a entrada dela foi deliberada.

**E A CONTA DE E-MAIL DO SISTEMA** (Configurações › E-mail do sistema), que
ele pediu junto: *"a gente vai ter e-mail do DP, e-mail do compras, e-mail do
sistema."* ⚑ **Por que não a de uma empresa:** as contas das empresas falam em
nome de um CNPJ; o convite não é nem compras nem DP — quem fala é o sistema, e
sair por `compras@` faria a pessoa achar que compras mandou e responder para
lá. E, pendurada numa empresa, arquivar aquela empresa derrubaria o convite de
acesso da casa inteira sem ninguém relacionar as duas coisas.

**Três telas mexidas:** o cadastro do operador (bloco do convite + aviso de
deixar a senha em branco), a ficha do colaborador (bloco "Acesso ao ERP") e
Configurações (a aba nova).

### 📓 O DIÁRIO DE OBRA — CONSTRUÍDO em 08/11/2026 (migração 092)

Ele olhou a maquete, ajustou quatro coisas e disse *"vamos para frente"*. Está
construído e **no ERP, em Obras › Diário de obra**. No portal a área existe mas
está FECHADA, por decisão dele: *"eu nem quero que esteja liberado nada além do
DP."* Ligar é trocar um `False` em `portal.AREAS`.

**Os ajustes dele sobre a maquete:**

- ❌ **"Deu para trabalhar?" saiu.** Eu tinha proposto; ele cortou.
- ✅ **A chuva da estação meteorológica entra** — *"eu acho que é interessante
  sim colocar"*. A coluna `clima_medido` (jsonb) existe e está vazia: falta
  ligar o serviço, que é dependência nova e ainda não entrou.
- ✅ **"Serviços executados" virou "Relato diário"** — *"eu acho que fica
  melhor"*. O nome da COLUNA segue o nome que ele usa: `relato`.
- ✅ **O cruzamento com Suprimentos fica.**

**O que ele acrescentou e virou código:**

- **O calendário de pendências**, *"até lembrando um pouco o ponto"*: por obra,
  mês a mês, verde = feito, vermelho = falta, cinza = descanso. Mais o painel
  "onde está faltando", que ordena as obras por quantos dias devem.
- **Fim de semana e feriado nascem "sem expediente"** — *"a menos que seja
  digitado alguma coisa"*. ⚑ **MAS SE ALGUÉM BATEU PONTO, NÃO NASCE ASSIM**:
  obra que trabalhou no sábado tem diário de sábado. O vigia sozinho não conta
  como expediente; dois ou mais, conta.
- **O relato de ontem volta para reaproveitar** — *"é muito comum o relato do
  dia anterior ser similar ao do dia seguinte"*. Vem num botão, nunca
  preenchido sozinho: preenchido sozinho, o diário vira cópia-cola e deixa de
  ser relato. E o resgate **pula o fim de semana** (sexta → segunda).
- **O relatório com MODELOS** — ✅ **feito em 09/11/2026**: ele mandou os
  dois dele, e agora são três modelos de folha (ver a seção da migração 093).

**O princípio:** o diário pergunta SÓ o que ninguém sabe além de quem esteve
lá. Todo o resto o sistema já tem — e digitar o que o sistema sabe é onde o
diário vira trabalho chato e acaba preenchido de qualquer jeito.

**O que o sistema preenche sozinho:**

- **A obra**, do cadastro: contrato, ordem de serviço, início, término
  previsto, objeto, responsável técnico e CREA. Mais a conta do prazo — *"o
  sistema vai entender aí a data de início (…) e contabilizar o tempo de
  execução, quantos dias falta para terminar"*.
- **O EFETIVO, DO PONTO.** Exigência dele, e é a melhor parte: *"hoje a gente
  tem um ponto. Então a gente não precisaria colocar quantidade de pessoas e
  função. Na hora que fosse abrir o dia, já está ali listado (…) já traria do
  ponto que é quem trabalhou."* Com o botão de **acrescentar quem não bate
  ponto ali** — *"às vezes você tem um fornecedor terceirizado que também está
  trabalhando, um pintor terceirizado que não é funcionário"*.
- **Material recebido no dia**, das entregas lançadas em Suprimentos (meu
  acréscimo: diário registra material recebido, e o dado já existe).

**O que a pessoa escreve:**

- **O tempo**, por período. ⚑ Ele disse *"período manhã, tempo do período
  noturno"*; eu desenhei manhã/tarde. **Confirmar com ele.**
- **"Deu para trabalhar?"** separado do clima (meu acréscimo, e importa): o
  que justifica prazo depois não é o clima, é a PARADA.
- **Os serviços executados**, narrados. Com opção de DITAR — quem está na obra,
  de luva, não digita três parágrafos no celular.
- **Ocorrências**: se a fiscalização esteve, quem, e o que disse.

**Duas regras que vieram dele e que dão valor jurídico ao registro:**

1. **O bloco da fiscalização é DELA.** *"a gente poder conceder acesso a, por
   exemplo, a fiscalização, para a fiscalização fazer observações."* Ela entra
   com o acesso dela e escreve; **a obra não edita**. Diário que a própria obra
   reescreve não prova nada.
2. **Assinatura do responsável técnico**, que vem do cadastro da obra — *"no
   cadastro também da obra vai ter o responsável técnico, e já ter campo para
   assinatura dele"*. E (meu acréscimo) **depois de fechado só se corrige com
   registro de quem corrigiu e por quê**: diário é documento, não rascunho.

**OS MODELOS.** *"Existem modelos de diário. A gente tem um nosso modelo, mas
tem órgão que requer um modelo específico."* Os dados são os mesmos; muda a
impressão. Em 09/11 ele pediu o contrário primeiro (*"antes de eu lhe mandar os
modelos, eu queria que você gerasse um seu (…) gere aí um modelo para eu
avaliar"*) e, no mesmo dia, **mandou os dois dele**. ✅ **Resolvido** — ver a
seção da migração 093 mais abaixo.

### 📄 O RDO — o modelo que eu propus (09/11/2026)

`erp_diario_papel.html` e `diario.relatorio()`. Está em
`/erp/obras/diario/papel/<obra>?de=&ate=`, e é **página de impressão**, sem o
`erp_base.html`.

**⚑ POR QUE IMPRESSÃO DO NAVEGADOR e não PDF gerado no servidor** — a decisão
que mais importa aqui: o RDO tem tabela, caixa, quebra de página e bloco de
assinatura. Montar isso no `fpdf` que o ERP usa seria posicionar cada elemento
em milímetro, e **cada órgão exige um modelo diferente** — trocar de modelo
viraria trabalho de milímetro de novo. Em HTML, **modelo é folha de estilo**.

**O custo, e ele é real:** o sistema NÃO produz o arquivo sozinho. Quem gera é
a pessoa (Ctrl+P › Salvar como PDF), então o RDO ainda não dá para anexar em
e-mail automático nem guardar no Drive sem alguém apertar. Se isso virar
requisito, é outro passo.

**As decisões do modelo, para quem for mexer:**

- **O número do RDO é o DIA DA OBRA** (dia 228 de 361), não uma sequência
  própria. Sequência própria divergiria do prazo no primeiro diário esquecido,
  e o papel passaria a contar outra história que o contrato. ⚑ O cabeçalho é
  recalculado POR DIA — um relatório com o mesmo número em todas as páginas
  seria um relatório errado, e isso tem teste.
- **O efetivo sai por FUNÇÃO E QUANTIDADE, sem nome** (decisão dele), separando
  PRÓPRIO de TERCEIRIZADO. Além da preferência dele, é boa prática: o RDO
  circula fora da empresa, e a fiscalização precisa saber quantos pedreiros
  havia, não quem eram.
- **Um dia por folha, com o cabeçalho inteiro repetido.** Folha solta de RDO
  vai parar anexada a ofício e a processo: ela tem de se sustentar sozinha.
- **Só os dias escritos saem** por padrão (`so_escritos`). Relatório mensal com
  30 folhas em branco não é relatório.
- **A correção depois do fechamento SAI NO PAPEL**, numa tarja. Esconder seria
  o mesmo que não registrar.
- **"RASCUNHO" no rodapé** enquanto o diário não foi fechado. Papel que sai do
  sistema sem esse aviso vira documento sem querer.

**Um defeito de layout que só a prova em PDF mostrou:** as duas colunas (tempo
e efetivo) fechavam em alturas diferentes, deixando uma caixa aberta no meio da
folha — num papel que vai assinado, parece erro de impressão. `align-items:
stretch` resolveu. **Nenhum teste pegaria isso**; só gerar o PDF e olhar.

⚑ **TRÊS PERGUNTAS QUE FORAM A ELE COM O MODELO:** se falta "Equipamentos em
obra" (o ERP não sabe disso hoje — seria campo digitado); se as assinaturas são
duas (contratada e contratante) ou três (com preposto); e a confirmação do
número do RDO.

**E ele disse como o relatório vai diferir da tela:** *"provavelmente a gente
vai visualizar em tela o nome das pessoas, mas eu acredito que talvez a gente
não vá relacionar nome a nome no diário, vai colocar só quantidade e função."*
Por isso `efetivo_do_ponto` já devolve as duas coisas — a lista com nomes E a
contagem `por_funcao`. O relatório escolhe.

### 📑 OS TRÊS MODELOS DE DIÁRIO — ele mandou os dele (09/11/2026, migração 093)

Ele mandou **dois modelos**: o PDF que a BWS usa hoje e a planilha (RDO.xlsx)
que a **Prefeitura de Abreu e Lima exige em contrato**. E decidiu:

> *"Tem um determinado contrato que a gente vai precisar utilizar esse modelo
> específico de diário de obra. Veja que ele é mais amplo (…) como ele é mais
> amplo, a gente pode tentar adaptar logo o nosso para esse aí (…) se os dados
> que a gente estiver coletando estiverem mais amplos, vamos incorporar
> também. Acho que quanto mais amplo, melhor."*

**Agora são TRÊS modelos de folha**, e a escolha é do CONTRATO:

| modelo | o que é |
|---|---|
| `completo` | o nosso, ampliado — padrão de quem não escolheu |
| `bws` | o que a empresa usa hoje (o PDF dele) |
| `orgao` | o RDO em quadros que a Prefeitura exige |

**⚑ OS TRÊS LEEM O MESMO DADO.** Nenhum modelo pergunta nada que os outros não
perguntem: o que varia é o que o papel mostra e como. Foi por isso que valeu
"adaptar o nosso para o mais amplo" — um diário por contrato seriam três telas
de preenchimento, e a obra preencheria mal as três. O que o modelo antigo não
tem espaço para mostrar **não some**: no modelo `bws`, equipamentos, histórico,
ocorrências e material entram como parágrafos marcados dentro de "Anotações da
contratada".

**A escolha mora no CADASTRO DA OBRA, aba Contrato** — não numa tela de
impressão. Modelo de diário é cláusula; se fosse escolha de quem imprime, um
dia sairia o papel errado para a fiscalização, e RDO fora do modelo exigido é
motivo de glosa. A barra no alto da folha troca o modelo **só para ver**, e não
grava nada (há teste).

**O QUE A MIGRAÇÃO 093 ACRESCENTOU:**

- Em `diarios_obra`: **`horario_trabalho`**, **`equipamentos`** e
  **`historico`** — os três campos que o modelo do órgão tem e o nosso não
  tinha.
- Em `obras`: **`contratante_unidade`** (a linha abaixo do órgão, "Secretaria
  de Obras e Defesa Civil"), **`contratante_logo`** + mime, e
  **`diario_modelo`**.

**O HORÁRIO VEM PREENCHIDO, por dia da semana** — pedido dele: *"o normal é 7
às 17. Ou 7 às 16 na sexta-feira (…) como se fosse pré-preenchido, a depender
do dia da semana. E se necessário, a pessoa que estiver preenchendo o diário
muda."* ⚑ **É sugestão de TELA, não verdade gravada:** dia gravado sem horário
fica sem horário no papel. Preencher a jornada por conta própria num documento
que sustenta pedido de prazo seria inventar prova. Sábado e domingo não sugerem
horário nenhum.

**POR QUE TRÊS CAMPOS DE TEXTO E NÃO UM.** O modelo do órgão separa, e a
separação tem sentido: SERVIÇOS EXECUTADOS é o que foi feito; OCORRÊNCIAS é o
que saiu do normal (reunião, visita técnica, acidente); HISTÓRICO é o resumo do
andamento. Juntar os três e tentar separá-los na impressão seria adivinhar.

**AS LOGOS.** *"Dentro do cadastro da empresa (…) colocar logo da empresa para
ela ser colocada dentro do diário também. Tanto a logo da empresa, quanto
outras logos (…) no caso, nós temos a logo da prefeitura."* A da **empresa** já
existia (cadastro de Empresas). A do **contratante** é nova e fica **na obra**,
porque a mesma empresa atende prefeituras diferentes e cada contrato tem o seu
cabeçalho. Ela entra pelo formulário do contrato — regra de 17/09: uma porta
só, o documento é atalho dentro dela.

⚑ **AS LOGOS VÃO EMBUTIDAS NA FOLHA, não buscadas por endereço**, e isso
resolve dois problemas de uma vez: (1) a rota que serve a logo da empresa exige
"configurar", que o administrativo de obra **não tem** — o cabeçalho sairia
quebrado justamente para quem imprime todo dia; (2) o PDF vai por e-mail e
abriria sem logo na mão de quem recebeu. A imagem entra **uma vez** no
documento, numa regra de estilo: repetir num relatório de 90 folhas faria
dezenas de megabytes. Acima do teto (512 KB, o mesmo do cadastro — há teste
amarrando os dois números) a folha sai **sem** a logo, nunca com erro.

**O VISUAL, refeito.** Ele: *"achei ele meio grosseiro, as cores. Dá uma
melhorada no visual, na formatação. Vê se consegue fazer algo mais bonito."* A
primeira versão usava faixa **preta com letra branca** em cada seção. Agora é
tinta azul-escura sobre cinza-claro, com fio fino — leitura de documento, não
de cartaz.

**UMA FOLHA SÓ.** *"O ideal é que o diário esteja sempre em uma única página
(…) se precisar reduzir margens, cabeçalho, rodapé e nas laterais para caber
mais coisa dentro."* Margens de 9 mm, corpo de 8,6 pt, e a folha é uma coluna
que ocupa a página inteira com as assinaturas empurradas para o pé (sem isso, a
linha de assinatura flutuava no meio da folha e o papel parecia cortado).
**Conferido em PDF nos três modelos: uma página.** Com um relato de 14
parágrafos repetidos, ainda uma página, e o texto inteiro lá.

⚑ **O QUE NÃO FOI FEITO, de propósito:** cortar texto para caber. Relato muito
longo transborda para uma segunda folha. Sumir com três linhas do que a obra
escreveu — num documento que sustenta pedido de prazo — é pior que uma folha a
mais.

**O DEFEITO QUE DEIXOU TRAVA, e ele é típico desta tela:** as três folhas
respondiam **500**. A folha pedia o número dela com `loop.index`, e **o número
do laço não atravessa para o pedaço incluído** do template. Nada disso aparece
lendo o arquivo nem rodando a regra de negócio — só renderizando. Virou teste
que PEDE A PÁGINA nos três modelos e confere que o conteúdo do dia chegou ao
papel; conferido injetando o defeito de volta, e ele quebra.

**O que foi conferido de verdade nesta leva:** os três modelos impressos em
PDF com dado real (uma página cada, inclusive com relato longo), a numeração
"folha 1/4 … 4/4" num período de quatro dias, o envio e a retirada da logo pela
tela, e as telas do diário e do cadastro do contrato abertas no navegador.
**Não conferido:** impressão em impressora de papel (só PDF do navegador), e
nenhum dos modelos foi visto por um fiscal de órgão.

### ❓ TRÊS PERGUNTAS DELE SOBRE ACESSO, respondidas em 09/11/2026 (migração 094)

**1. "O relato que se repete de um dia para o outro — a gente vai ter esse
vínculo?"** ✅ **Tem, desde 08/11.** A tela oferece *"↩ trazer o relato de
04/11/2026"* num botão. ⚑ **Nunca preenche sozinho** — preenchido sozinho o
diário vira cópia-cola e deixa de ser relato, e aí não sustenta nada. E o
resgate **pula o fim de semana** (sexta → segunda).

**2. "A gente pode ter um perfil só para diário de obras?"** ✅ **Pode, e já
vem pronto**: a migração 094 cria o perfil **"Diário de obra"**, que abre a
tela do diário e **nada mais** — nem título, nem pagamento, nem pessoal.
Não é "de sistema": dá para editar e apagar em Configurações › Perfis.
⚑ **As OBRAS continuam sendo do cadastro da pessoa**, não do perfil: duas
pessoas com este mesmo perfil alcançam obras diferentes.

**3. "Posso vincular mais de um perfil de acesso à mesma pessoa? Digamos que
ela é do financeiro, mas eu quero que acesse diário de obras."**

✅ **FEITO, migração 095** — e vale registrar o caminho, porque ele mostra
como a conversa deve funcionar. **Eu recomendei o contrário:** disse que a
marcação ação a ação (migração 032) já resolvia e que dois perfis trariam a
ambiguidade de "qual deles ganha". Ele ouviu e respondeu **"ainda assim
prefiro"**. É decisão dele, e é a melhor para o uso real: *"esta pessoa é
Financeiro + Diário de obra"* é uma frase que ele escreve, confere e entende
seis meses depois; vinte caixinhas marcadas à mão, não.

**Como ficou:** no cadastro do operador há **"Também com o acesso de"**, com a
lista de perfis. O principal continua sendo um; os outros são acréscimos.

⚑ **A AMBIGUIDADE FOI RESOLVIDA NA REGRA, NÃO ADIADA: perfil SÓ SOMA acesso,
nunca tira.** Quem tem dois perfis fica com o **maior nível de cada seção** —
um diz "só olhar", o outro "olhar e mexer", vale "olhar e mexer". Assim não
existe a pergunta "qual deles ganha". Quem TIRA continua sendo a marcação por
pessoa, que vence os perfis. A ordem final: **os perfis somam → a marcação da
pessoa corrige → o ADMIN não se tranca para fora.** Essa ordem já existia; só
o primeiro passo passou de "um perfil" para "a soma dos perfis".

⚑ **A LEITURA DOS ACRÉSCIMOS É UMA CONSULTA SEPARADA, e isso é o cuidado que
mais importa aqui.** Se ela estivesse junto com a do perfil principal,
bastaria a migração 095 não ter rodado ainda para a consulta inteira falhar —
e **a empresa toda cairia no cargo antigo** na janela entre publicar e apertar
o botão. Separada, o que falha é só o acréscimo. Há teste disso, com uma
sessão que recusa a tabela.

**O que a tela diz, com todas as letras:** que perfil só soma, e que para
TIRAR alguma coisa o caminho é o ajuste fino. Sem essa frase, alguém um dia
marcaria um perfil pequeno achando que **restringe** a pessoa — e estaria
dando acesso.

### 🖼️ AS DUAS LOGOS NO CADASTRO DA OBRA (09/11/2026)

Ele, olhando a folha: *"lembrar de colocar local para a gente fazer isso no
cadastro da obra. Que isso, inclusive, vai servir para o futuro, para outros
documentos que a gente for criar a partir do sistema."*

Na aba **Contrato** da obra ficam as duas, lado a lado — e a tela diz que são
**de donos diferentes**:

- **Logo do contratante (órgão)**: é **desta obra**. Cada contrato tem o seu.
- **Logo da empresa**: é do **cadastro da empresa** e vale para **todas as
  obras daquele CNPJ** e para os documentos que o sistema vier a emitir. Dá
  para enviar daqui por comodidade, mas o aviso na tela é explícito.

⚑ **UMA ROTA SÓ PARA MOSTRAR, e ela existe por um motivo de permissão:** a
rota da logo da empresa exige **"configurar"**, que o administrativo de obra
não tem. Se a ficha da obra buscasse a imagem por lá, apareceria um quadrado
quebrado justamente para quem imprime o diário todo dia. Então há
`/erp/api/obras/<id>/logo-empresa`, **só GET**, com conferência de escopo da
obra: quem pode ver a obra vê o cabeçalho que vai sair no diário dela; trocar
continua sendo coisa do cadastro da empresa. Há teste das duas pontas.

### ⚑ AS TRAVAS QUE ESTE TRABALHO DEIXOU, e todas nasceram de erro meu

1. **`tests/test_migracoes_nomes_de_perfil.py`** — eu dei a seção do diário ao
   perfil `'Parceiro'`. Ele se chama **"Parceiro da obra"**. O `INSERT ...
   JOIN perfis ON nome` **não casou e não inseriu nada, sem erro nenhum** — e
   justamente o perfil por onde a FISCALIZAÇÃO entra ficou sem acesso. O mesmo
   arquivo trazia `'Financeiro'`, que também não existe (virou "Administrativo
   financeiro" na migração 065). ⚑ **E a primeira versão da trava PASSOU com o
   defeito injetado de propósito**, porque ela lia as DESCRIÇÕES dos perfis
   como se fossem nomes. Rede que não pega nada é pior que rede nenhuma: ela
   dá a sensação de que pega.
2. **`test_campo_de_momento_nao_vai_para_o_ajudante_de_data`** — a tela
   mostrava *"fechado em 08 17:50:45.327771+00:00/11/2026"*. `dataBR` parte no
   hífen e inverte; com hora junto, embrulha. O `erp_base.html` tem
   `momentoBR` para isso, **e o comentário dele avisa com todas as letras** —
   usei o errado mesmo assim. A trava achou **mais três** na tela de
   Contabilidade, que eu tinha escrito dias antes. ⚑ A primeira versão dela
   chutava pelo NOME (`*_em`) e deu metade de alarme falso: `protocolado_em` e
   `retencao_liberada_em` são DATE. Agora ela LÊ O TIPO DA COLUNA do schema e
   das migrações.

### ⚑ O DEFEITO QUE MAIS IMPORTA DESTE TRABALHO: o savepoint

Em Postgres, **uma consulta que falha ABORTA A TRANSAÇÃO INTEIRA**. Tudo o que
vier depois responde "current transaction is aborted" — **mesmo tendo sido
pego por `except`**. Então `try/except` em volta de um SELECT NÃO BASTA: ele
engole o erro e deixa a sessão quebrada para o resto do pedido.

Foi exatamente o que aconteceu: num banco sem o schema do ponto, a busca do
efetivo falhava, o `except` devolvia lista vazia "com elegância", e a busca do
material logo abaixo morria com um erro que não tinha nada a ver. **O diário
inteiro caía por causa de uma consulta opcional.**

`_consulta_opcional` em `core/diario.py` abre um SAVEPOINT (`begin_nested`): o
que falha dentro dele volta sozinho e a transação de quem chamou segue viva. É
o mesmo conserto que o importador de pessoas precisou quando um PIS repetido
derrubava todas as linhas seguintes. **Toda consulta a `ponto.*` ou a tabela
que pode não existir passa por lá.**

### ⚑ O QUE AINDA ESTÁ COM ELE

1. **O pedido de pagamento da obra é um TÍTULO ou um PEDIDO que o financeiro
   converte?** O título tem classificação, centro de custo, aval e aprovação; o
   encarregado não tem esse dado nem essa alçada. Minha proposta: a obra abre
   um pedido simples (de quem, quanto, por quê, a foto da nota) e o financeiro
   transforma em título.
2. **No material, a obra escolhe do catálogo ou escreve livre?** Catálogo dá
   preço e histórico; livre gera "cimento", "cimento CP-II" e "saco de cimento"
   como três coisas. Minha proposta: busca no catálogo com a opção de escrever
   o que não achou, e o escrito livre vira pendência para suprimentos
   cadastrar.
3. **O diário de obra entra agora?** É o único que não existe. Se entrar,
   falta saber o que ele tem hoje (efetivo, clima, ocorrências, fotos).

### ⚑ E A PERGUNTA QUE CONTINUA TRANCANDO O CORTE DO PIPEFY

**Quais tipos de pedido existem no portal do Pipefy, e quais a obra mais usa.**
Sem paralelo (decisão dele), todos precisam existir aqui antes de desligar. Os
exports que chegaram a este repositório são só os dois pipes do DP.

## 10/11/2026 (noite) — O FORMULÁRIO PARA DE PERGUNTAR O QUE O SISTEMA JÁ SABE

Três pedidos dele, na mesma mensagem:

> *"Desligamento de colaborador. Não precisa de chave Pix mais. Admissão de
> prestador de serviço. Vamos requerer os dados. Se não tivermos, né? Acho que
> é interessante uma consulta, ver se tem CTPS, se tem PIS. Dados cadastrais
> pode ser telefone, chave Pix, endereço, né? Acho que faltou endereço aí.
> Desconto em folha, ok, deixa assim, mas não vou publicar agora."*

**Está tudo no ramo `claude/oi-vjvrn8`. NÃO foi publicado** — ele disse com
todas as letras que não ia publicar agora.

### 1. O desligamento perdeu a chave Pix

Ela existe no Pipe, para as verbas rescisórias. Aqui ela JÁ ESTÁ no cadastro
da pessoa — e perguntar de novo não é só um campo a mais: é a porta para
alguém digitar uma chave diferente da cadastrada bem na hora de pagar a
rescisão, que é o pagamento que não dá para refazer sem dor.

### 2. A admissão de prestador consulta o cadastro antes de exigir

A pessoa JÁ EXISTE neste pedido (é um prestador virando carteira assinada), e
o cadastro dela pode já ter o PIS e o número da CTPS. Agora:

- a regra do tipo declara **de qual coluna cada campo vem**
  (`ja_no_cadastro`, em `core/pessoal_solicitacoes.py`);
- a **busca de pessoa do portal** traz essas colunas JUNTO com a pessoa — não
  numa segunda ida ao servidor depois do clique, porque no celular, na obra,
  cada ida é um tempo em que a tela parece travada;
- ao escolher a pessoa, o campo **nasce preenchido** e o recado vira *"já está
  no cadastro — confira se bate com o documento"*;
- quem **não** tem continua sendo perguntado, com o recado de sempre;
- **trocar de pessoa limpa o valor da anterior** — senão o pedido sairia com o
  PIS de outro.

O campo fica **editável**: carteira velha com número errado no cadastro
existe, e quem está com o papel na mão é quem corrige.

⚑ **O mapa é do servidor, nunca da tela.** Se a tela decidisse de onde vem
cada campo, ela e o servidor divergiriam — e a pessoa descobriria a diferença
só na recusa do envio. A lista de colunas (`COLUNAS_JA_NO_CADASTRO`) nasce da
regra, e o formato do nome é conferido **na importação do módulo**: tipo novo
que escreva uma coluna estranha quebra ali, e não em produção, porque esse
nome entra em SQL por interpolação (não dá para parametrizar nome de coluna).

### 3. Atualização de dados ganhou o endereço — e o nome

CEP, rua, número, bairro, cidade e estado. Os rótulos saíram do Pipe
("Endereço (Logradouro)", "Município", "UF (Endereço)") e foram trocados pelas
palavras que o resto do ERP já usa (**Rua, Cidade, Estado**): duas palavras
para o mesmo campo em duas telas é o tipo de diferença que faz alguém achar
que são coisas diferentes.

⚑ **E achei um defeito do mesmo tipo do "férias no portal":** a explicação
deste tipo diz *"telefone, chave Pix, endereço, nome"* — e **nome não tinha
campo**. Agora tem (`nome_novo`, "Nome completo (só se mudou)"). Ele tem nome
próprio de propósito: `nome` solto no corpo do pedido seria o nome ANTIGO
voltando por cima do atual no atendimento.

**O atendimento também foi acertado:** ele chamava `salvar` forçando
`nome=c.nome`, então um nome novo seria ignorado em silêncio. Agora o nome
muda **só** quando o pedido traz um; o **CPF nunca muda** — é a identidade da
pessoa no sistema e é por ele que o pagamento a acha.

### As travas que este trabalho deixou

- toda coluna de `ja_no_cadastro` **existe** em `colaboradores` (teste com
  banco de verdade — coluna errada derrubaria a busca de pessoa INTEIRA, não
  só o tipo que consulta);
- todo campo consultado no cadastro **é campo do próprio tipo** (consulta para
  campo que o formulário não tem é consulta que nunca aparece, e nada
  reclama);
- o que o servidor expõe para a tela **é igual** ao que a regra declara;
- a busca devolve **só o que está preenchido** (campo vazio virando "já no
  cadastro" faria a pessoa deixar de preencher o que falta);
- o endereço **chega ao cadastro** no atendimento, e o nome só muda com
  `nome_novo`.

⚑ **E um recado que mentia:** a tela dizia *"preenchido à mão"* para o número
que tinha vindo do cadastro. Recado mentiroso é pior que recado nenhum — quem
lê para de conferir. Agora cada caso tem a sua frase.

### Conferido na tela, não só no teste

iPhone 13, no aplicativo de olhada: João Batista (prestador com PIS, sem CTPS)
abre o pedido com o PIS preenchido e em verde, a CTPS vazia pedindo o
documento, e o botão dizendo *"Falta: obra, nº ctps e mais 3"*. Trocando para
a Ana Cláudia (tem os dois), os dois vêm preenchidos. Desligamento sem Pix,
dados cadastrais com os seis campos de endereço e o estado em caixinha.

### O que ficou de fora, e por quê

- **Não foi publicado.** Decisão dele.
- **"Desconto em folha, ok, deixa assim"** — nada mexido ali.
- **Continua sem decisão dele** o destino de três tipos do Pipe: *Gerar
  Crachá*, *Planilhas de Cadastro (DP)* e *Contrato/Etiqueta/Termos (DP)*.
- **A leitura de documento por IA continua sem teste com chave de verdade** —
  não há chave neste ambiente.

## 10/11/2026 (noite, depois de publicar) — TRAZER DO PIPEFY O QUE FICOU LÁ

Ele, olhando o cadastro das pessoas:

> *"Olhando os cadastros, a planilha lá, dados e documentos, tem o número do
> card do pipe, certo? Então, tu não consegue fazer logo essa importação, não?
> Faz a leitura do card, baixa os documentos, importa para o ERP. Só das
> pessoas que você já sabe que tem que estar."*

Ele está certo nas duas pontas: o número do card já está em
`colaboradores.ref_pipefy`, e o pipe guarda os documentos que o ERP não tem.

**Está no ramo `claude/oi-vjvrn8`. NÃO foi publicado.**

### Onde isso roda, e por que não aqui

Eu comecei querendo ler um card de verdade do ambiente de desenvolvimento, e
pedi o token numa janela segura. **Não deu**: a sessão já estava longa demais
para guardar credencial, e `api.pipefy.com` não está liberado no ambiente de
desenvolvimento.

⚑ **E o desenho ficou melhor por causa disso.** A importação roda **dentro do
ERP, em produção**, onde o `PIPEFY_API_TOKEN` **já existe** — o BaixaBradesco,
o Análise de SPs e a Emissão de NF-e usam esse mesmo token há meses. Não se
criou variável nova (regra do `CLAUDE.md`), e ele pode repetir a importação
quando quiser, sem depender de mim.

### A dúvida que eu ia resolver no chute, e o repositório respondeu

O campo de anexo do Pipefy devolve ora o endereço completo do arquivo, ora só
um caminho. Eu ia **montar** o endereço a partir do caminho, chutando a raiz
do armazenamento.

Não foi preciso: **este monorepo já baixa anexos do Pipefy em produção**
(`core/importadores/pipefy_cards.py`), e o código que funciona há meses aceita
**só o que começa com http**. Nesta conta, o anexo vem com o endereço
completo. Então a regra aqui é a mesma, e o que não for endereço completo vira
**linha do relatório**, não endereço inventado — chutar a raiz daria um
endereço que ou não responde, ou responde OUTRA COISA, e aí o arquivo de
alguém entraria no cadastro de outra pessoa. Há teste disso.

### As quatro regras

1. **Conferir sem gravar, depois gravar.** Igual aos diários: a simulação lê
   tudo, monta o relatório e **não baixa um arquivo sequer**. O botão de
   gravar nasce travado e só abre depois de uma conferência — e **mudar o
   filtro trava de novo** (conferir 50 e gravar 300 seria o engano exato que a
   trava existe para evitar).
2. **Nunca sobrescrever.** Só entra em campo **vazio**. O cadastro daqui foi
   conferido por gente; o card pode ter dois anos e um endereço antigo.
3. **Só quem tem que estar.** O padrão é **pessoa ativa com card**. O pipe tem
   3.664 cards.
4. **O que não entrou é dito**, com o motivo, pessoa por pessoa.

### O que entra, e o que ficou de fora de propósito

**Entram** oito tipos de documento: identificação, CTPS (as duas páginas),
CPF, comprovante de endereço, foto, documento de dependente e documentos
diversos. E os campos simples que estiverem em branco (PIS, nº e série da
CTPS, RG, nome da mãe e do pai, matrícula, endereço, telefone, datas, e as
caixinhas).

**Ficaram de fora, e cada um por um motivo:**

- **O ASO.** Ele vence, e o card não diz até quando vale. Inventar essa data
  criaria um aviso que não significa nada.
- **Cargo, obra, função, município, convenção e empresa.** No Pipefy são
  CONECTORES: guardam o id de um registro de lá, não o nome. Casar isso com o
  cadastro daqui é adivinhação, e adivinhação em cargo vira salário errado.
- **Dinheiro** (salário, diária, auxílios). O valor do card pode ser de dois
  anos atrás, e salário errado no cadastro vira folha errada. É o único campo
  onde "preencher o que está vazio" deixa de ser inofensivo.
- **Criar pessoa.** A importação atende quem **já está** no ERP. Criar gente a
  partir de card é outra decisão, e é dele.

### Três defeitos que este trabalho achou

1. **Eu comparava os textos das caixinhas "parecendo"** (sem acento, sem
   caixa, aceitando começo igual). Isso traduziu *"Divorciado em 2020"* como
   DIVORCIADO e *"Masculino"* como **M** — este último **por acaso**, porque M
   é o começo de Masculino. ⚑ Acertar por acaso é pior que errar: funciona no
   teste e erra no dado real. As opções dos dois lados são fechadas e
   conhecidas, então agora a tradução é uma **tabela escrita**, e o que não
   estiver nela não entra.
2. **Os três tipos de documento da migração 100 só existiam na migração**, não
   no catálogo escrito (`core/arquivo/catalogo.py`). Como é do catálogo que
   sai a ordem dos tipos na tela — e é ele que recria o que falta —, esses
   três sumiriam de qualquer banco criado do zero. A trava da importação pegou
   isso.
3. **Os botões ficariam travados para sempre** quando o trabalho demorasse
   demais ou falhasse: havia `return` dentro do `try` e o destravamento estava
   solto depois dele. Virou `finally`.

### Repetir não traz nada duas vezes — e sem baixar de novo

O ERP já recusava guardar duas vezes o mesmo arquivo da mesma pessoa (compara
o conteúdo, não o nome). ⚑ **Só que, para comparar, precisa TER BAIXADO.** Com
575 pessoas e até oito anexos cada, a segunda passada seriam ~4.600 downloads
para concluir que nada mudou. A migração 101 (`pipefy_importado`) responde
"esse já veio" **antes** de sair baixando — e é também o relatório de qual
card e qual campo deu origem a cada documento.

### Cada arquivo no seu savepoint

Mesma lição do `_consulta_opcional` do diário: em Postgres, uma consulta que
falha **aborta a transação inteira**, mesmo pega por `except`. Sem savepoint
por arquivo, um anexo problemático derrubaria as 49 pessoas seguintes da
mesma rodada, com um erro que não tem nada a ver com elas.

### O que NÃO foi verificado, e é o risco desta entrega

**Nenhum card de verdade foi lido.** Não há token nem rede para o Pipefy no
ambiente de desenvolvimento. Os 17 testes rodam com cards de mentira e cobrem
a regra, o de-para e as falhas — mas **a primeira leitura real vai ser a dele**.

Por isso a conferência sem gravar é o padrão, e por isso ela **não baixa
nada**: se o formato vier diferente do esperado, a simulação mostra isso sem
ter tocado em nenhum cadastro.

## 11/11/2026 — O CADASTRO NÃO PERGUNTAVA POR QUAL EMPRESA

Ele: *"uma coisa a mais. na readmissão ou no cadastro de colaborador pergunta
qual empresa?"*

Fui olhar: **a readmissão perguntava; o cadastro não.** E é justamente o
cadastro que CRIA a pessoa. O DP recebia um colaborador novo sem saber por
qual das três empresas registrar (MATRIZ/CE, INFRADENDE ou C3), e ia perguntar
por fora do sistema — que é exatamente o tipo de ida e volta que este ERP
existe para acabar.

**No Pipe o campo está no formulário de ABERTURA**, ou seja, é de quem pede —
não é decisão do DP, como convenção e matrícula são. Então entrou igual à
readmissão: caixinha fechada com os três CNPJs, obrigatória.

⚑ **UM campo só, e não dois.** No Pipe há "Empresa para Registro" E "CNPJ para
Admissão", mas as três empresas SÃO os três CNPJs. Perguntar as duas coisas é
a duplicidade que ele já derrubou no diário (*"ou é um ou é o outro"*).

**A trava é por CLASSE, não por tipo:** todo pedido que registra alguém numa
empresa tem de dizer em qual, e nenhum pode perguntar isso duas vezes. Tipo
novo do mesmo feitio nasce com a pergunta ou quebra a suíte.

## 11/11/2026 (tarde) — "EMPRESA" E "CNPJ DE ADMISSÃO" ERAM O MESMO CAMPO

Ele, depois do conserto da manhã: *"empresa para registro e CNPJ para admissão
é campo duplicado. É a mesma informação. confirma se tá tudo ok."*

**Estava certo, e era PIOR do que ele viu.** Três camadas do mesmo defeito:

1. **A ficha do colaborador tinha os dois lado a lado** — uma caixinha
   "Empresa do grupo" e um campo de TEXTO LIVRE "CNPJ de admissão". Dava para
   escolher a MATRIZ na caixinha e digitar o CNPJ da INFRADENDE ao lado, e o
   sistema guardava as duas coisas.
2. ⚑ **A caixinha NUNCA FUNCIONOU.** A lista de empresas não era mandada para
   a tela (`pessoas.opcoes()` não devolvia `empresas`), então ela estava
   **sempre vazia** — e o único jeito de dizer a empresa era digitar o CNPJ no
   texto ao lado. Era por isso que os dois campos conviviam: um deles estava
   morto, e ninguém percebeu porque o outro resolvia.
3. **A lista dos três CNPJs do pedido estava DIGITADA no código**, enquanto o
   cadastro de Empresas tinha as mesmas empresas com razão social e CNPJ.
   Empresa nova do grupo precisaria ser escrita dentro do código.

E o próprio código já confessava: `core/contabilidade.py` faz
`c.empresa_id or c.cnpj_admissao` — tenta uma coluna e cai na outra, porque
não sabe qual está preenchida.

### Como ficou

- **A ficha tem UM campo**: "Empresa de registro", caixinha que agora vem
  cheia, com a razão social e o CNPJ juntos no rótulo.
- **O CNPJ segue a empresa**: escolhida a empresa, `cnpj_admissao` é
  preenchido do cadastro dela, no servidor. Não se digita mais.
- **Quem já tinha só o CNPJ gravado continua vendo o que está lá**, com o
  recado de escolher a empresa para ligar ao cadastro. Nada foi apagado.
- **Quem manda só o CNPJ continua funcionando**: a importação de planilha, a
  do Pipefy e o pedido vindo da obra não têm `empresa_id`. Quebrar isso seria
  trocar um defeito por três.
- **A lista do pedido sai do cadastro de Empresas** (`opcoes_de_empresa`), com
  as três de antes como socorro para quando a tela é montada sem banco.

### As travas

- a ficha **recebe** as empresas (sem isso a caixinha nasce vazia de novo);
- escolher a empresa **preenche o CNPJ sozinho**;
- quem manda **só o CNPJ** continua gravando;
- a lista do pedido **sai do cadastro**, e empresa nova aparece sozinha;
- e uma trava de TEXTO na tela: o campo de CNPJ **não pode voltar** a ser
  digitável na ficha, nem voltar a ser enviado junto com a empresa.

## Coisas pequenas que mordem

- **⚠️ DATA FIXA EM FIXTURE DE TESTE É BOMBA-RELÓGIO.** Em 07/11/2026, na hora
  de publicar, um teste quebrou sem nada no código ter mudado: a admissão do
  fixture era `"2026-11-01"`, e naquele dia ela completou 6 dias. O aviso "a
  admissão foi há N dias e o registro só está sendo pedido agora" (regra de 5
  dias, em `avisos_do_pedido`) passou a disparar, um evento `AVISO` entrou no
  meio da trilha do pedido, e o teste da ORDEM dos eventos falhou. O
  calendário virou, só isso. **A regra:** data de fixture que a regra de
  negócio compara com `date.today()` vai RELATIVA a hoje
  (`date.today() - timedelta(days=N)`), nunca escrita à mão. E a regra que
  olha o calendário ganha teste próprio com as datas explícitas, dos dois
  lados do limite — era o que faltava aqui: ninguém testava aquele aviso, e
  por isso ninguém sabia que ele entrava na trilha. Não vale proibir data fixa
  em todo teste (são 66 lugares, a maioria legítima): o perigo é só perto de
  um limite que o tempo atravessa.

- `pip install -r requirements-dev.txt` falha com o pip antigo do sistema
  (`docopt` não compila). Num venv com pip atualizado funciona.
- `pytest -q` na linha de comando vira `-qq` (o `pytest.ini` já tem `-q`) e
  esconde a linha de resumo. Rode sem `-q`.
- A sessão dublada dos testes ignora `WHERE`: regra de escopo nova ganha um
  caso em `tests/test_escopo_banco.py`, não só no dublê.
- **Antes de acreditar numa medição de tela, confira se está logado.** Uma
  varredura inteira mediu a tela de LOGIN 14 vezes e disse "está tudo certo",
  porque o Postgres do contêiner tinha caído e o login falhava em silêncio. O
  que salvou foi abrir a captura de tela e olhar. Medida sem foto engana.
- **O Postgres do contêiner cai sozinho** (memória). Religar com
  `pg_ctl -D /var/lib/postgresql/erpteste -o '-p 5433 …' start`.
- **Nome que não existe, endereço que não existe.** Duas varreduras rodam
  junto com a suíte e recusam as duas coisas:
  `tests/test_nomes_indefinidos.py` (nenhuma função pode citar um nome que o
  Python não vá achar) e `tests/test_telas_chamam_rota_que_existe.py` (nenhuma
  tela pode pedir um endereço que o servidor não tem). As duas nasceram de
  defeito que chegou à produção calado.
- **Dinheiro e número escritos pelo servidor** saem por
  `core/comum/formato.py` (`_dinheiro_br`, `_quantidade_br`); na tela, por
  `moeda` e `numero` do `erp_base.html`. Não escrever `f"R$ {v:.2f}"` — isso é
  formato americano, e o dono lê o sistema em português.
- **Ao melhorar uma tela, PROCURE a versão antiga antes de escrever a nova.**
  Acrescentar a função nova por cima não substitui a velha: em JavaScript a
  declaração DE BAIXO vence, calada, e a melhoria vira código morto. Foi assim
  que a ficha do lote ficou oito dias com o comportamento antigo. Agora
  `tests/test_telas_sem_funcao_repetida.py` recusa isso.
- **Nunca declare na tela um nome que a base já declara** (`moeda`, `numero`,
  `els`, `api`, `dataBR`…). Não é "a última vence": é erro de sintaxe e a tela
  inteira morre. `tests/test_telas_javascript.py` recusa isso agora.
- O encurtador trata `/favicon.ico` como código curto e vai ao Google Sheets a
  cada pedido do navegador. Não derruba nada, mas é uma ida à rede por aba
  aberta. Fica anotado — é outra área.
