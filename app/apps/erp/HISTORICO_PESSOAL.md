# HISTÓRICO — ERP · Pessoal e DP

Memória **desta área**. O chat é descartável; isto não.

⚑ **ESTE ARQUIVO NASCEU EM 18/11/2026**, quando o dono dividiu o chat do ERP em
quatro. O pedido dele, com as palavras dele:

> *"Talvez assim separar mais: a parte de pessoal eu trato no chat, a parte de
> suprimento eu trato no outro chat, porque assim uma coisa que eu vejo numa
> área eu jogo lá, e a outra coisa que eu vejo na outra área eu jogo no outro
> chat. Eu acho que tem como evoluir mais rápido dessa forma."*

⚠️ **O PASSADO DESTA ÁREA NÃO ESTÁ AQUI — está em `HISTORICO.md`**, que até
18/11/2026 guardava o ERP inteiro (12 mil linhas). Ele **não foi quebrado**, de
propósito: repartir doze mil linhas de memória por adivinhação perderia
contexto, e perder memória é o pior estrago possível neste repositório. Então:

- **procurar o passado** → `HISTORICO.md`, buscando por "colaborador", "DP", "etapa", "contabilidade", "portal", "agente"
- **escrever o novo** → aqui

**Leitura desta área, além do `HISTORICO.md`:** `CADASTRO_DE_PESSOAS.md`,
`MANUAL_DP.md`, `AGENTE_DP.md`, `COMO_O_AGENTE_TRABALHA.md`,
`PLACAR_DO_DP.md`, `DE_PARA_PIPEFY_DP.md`, `DESLIGAR_A_PLANILHA.md`,
`PERGUNTAS.md`.

---



## 31/12/2026 — A redução do aviso (7 dias) ia como falta para a rescisão — corrigido no ponto

Ver `app/apps/ponto/HISTORICO.md`, 31/12/2026. Do lado do DP: a sugestão do atendimento do desligamento (aviso
trabalhado) já vem com **7 dias** marcado — o dono: *"em regra, são 7 dias"* —, o texto das faltas da rescisão
mostra meia falta, DSR estimado e os dias da redução que não contaram, e o balcão de consulta tem `avisos_no_ponto`
para o operador de IA reconferir as rescisões já enviadas.

## 31/12/2026 — A CAIXA DE E-MAIL ESCONDIA A RESPOSTA QUE ALGUÉM ABRISSE ANTES — corrigido

**Achado** ao escrever o manual do operador de IA: a leitura da caixa pedia ao servidor **só as não lidas**. Se
alguém do DP abrisse no webmail a resposta da contabilidade antes da rodada, ela ficava lida e o agente **nunca
mais a via** — pedido sem retorno, contabilidade cobrada à toa, e nenhum erro na tela. O dono: *"isso aí é grave.
O agente tem que ler o e-mail mesmo que esteja lido. Ele tem que saber o que é que ele leu, o que é que ele não
leu, e descarta. Isso tem que ser corrigido imediatamente."*

**Conserto:** a busca agora pega tudo dos últimos 30 dias, lido ou não. O "já li" é o registro do próprio sistema
(o Message-ID de toda mensagem processada fica em `email_entrada_mensagens`, casada ou não) — que já existia e já
descartava as repetidas. A marca "lida" do servidor continua sendo só da pessoa: o agente não mexe nela no que não
é dele. Efeito colateral bom: respostas dos últimos 30 dias que tinham se perdido assim entram na primeira rodada
depois de publicar (no máximo 40 por rodada, até zerar). **Recuperação de 90 dias, uma vez** (pedido dele, aceitando o risco de um papel que o DP já anexou à mão
aparecer de novo): enquanto a marca `email_entrada_recuperacao_90d_feita` não existir em `parametros`, a janela é
de 90 dias e a rodada lê até 120 mensagens; a rodada que não achar mais nada novo grava a marca e tudo volta aos 30
dias / 40 mensagens. ⚠️ Só acontece com a caixa do agente em modo **FAZ** — em "sugere" ela só simula e não
dispara a recuperação.

## 31/12/2026 — O OPERADOR DE IA DO DP: o Claude no Chrome operando Pessoal e Ponto

**O pedido**, com as palavras dele: o DP *"falha muito na parte de cadastro (…) não dá vazão (…) não cobra o que
precisa ser cobrado"* — naquele dia ele achou 4 pessoas que deviam estar desligadas e não estavam. Robô e script não
resolvem: *"se não for a IA operando e fazendo a crítica, não é a mesma coisa"*. Quer o Claude na extensão do
Chrome, como um operador do DP, deixando tudo em dia (cadastro, ponto, e-mails lidos pelo agente, prazos da
contabilidade, o próprio DP, a pasta do Dropbox).

**Decisões dele que moldaram tudo (não perguntar de novo):**
- **sem limiar fixo.** *"Eu não queria precisar tomar decisão em relação a quantos dias sem ponto (…) o próprio robô
  buscar informações, entender como é que as coisas estão sendo operacionalizadas (…) e a partir dessa análise ele
  vai ganhando conhecimento"*. O sistema entrega o fato; o operador julga e anota o que aprendeu;
- **custo não é critério.** *"Se fosse necessário passar 12 horas rodando (…) compensa"*; o plano dele é o de
  R$ 1.000 e sobra. Não economizar rodada à custa de qualidade;
- **tem de se atualizar daqui** (do Claude Code), porque o ERP muda sempre;
- **Dropbox: "organiza, fica"** — pode arrumar a pasta do DP (mover/renomear; apagar de vez, não).

**Como ficou:**
- **o manual mora no repositório** (`agente_dp/MANUAL.md`) e o ERP o serve em Pessoal › **Operador de IA**
  (`/erp/dp/operador-ia`). O skill que vai para a conta do Claude (`agente_dp/skill/operador-dp/SKILL.md`) é só a
  porta: "abra a página e siga". **Mudou uma tela ou regra do DP/ponto → atualize o `MANUAL.md` no mesmo ramo**;
  publicou, o operador já lê o novo;
- **o caderno** (o que ele aprende entre rodadas) fica na mesma página, gravado em `parametros`
  (`operador_ia_dp_caderno`), com a versão anterior ao lado e botão de voltar — sem migração;
- **o balcão de consulta ganhou `situacao_do_pessoal`**: todo ativo com etapa e desde quando, obra do cadastro,
  último ponto, onde e há quantos dias — paginado, sem corte calado. É o que acha "as 4 que deviam estar
  desligadas" num passe, em vez de abrir cadastro por cadastro;
- **limites** (sugeridos, ele não objetou): o operador corrige o que tem documento, avança etapa cuja regra está
  cumprida, organiza o Dropbox e anota. **Não** desliga, não muda salário, não manda nada à contabilidade nem
  apaga — monta o caso para alguém do DP confirmar. Entra com usuário próprio, **Agente DP** (perfil DP), para a
  auditoria separar o que foi ele.

**Pendente com o dono:** criar o usuário "Agente DP" (Configurações › Operadores, perfil Departamento Pessoal) e
salvar o login no Chrome; subir o skill na conta (ou colar o texto dele como instrução da rotina do Chrome, se a
extensão não usar os skills da conta — não verificado); primeira rodada acompanhada.

## 01/12/2026 — (feito pelo chat do Ponto) O mês fechado do ponto passou a ser o da folha: do 26 ao 25

A pedido do dono, no chat do Ponto. Mexe em `app/apps/ponto/core/competencias.py`, onde este chat fez hoje o
fechamento parcial, o automático do dia 10 e a liberação de 30 minutos: fechar 11/2026 trava de 26/10 a 25/11 (antes,
01 a 30/11), e o automático fecha a folha de um mês no dia N do mês seguinte. O resto das travas não mudou. Detalhe em
`app/apps/ponto/HISTORICO.md`, 01/12/2026 (6).

## 30/11/2026 — (feito pelo chat do PONTO) Os 7 dias de folga do aviso antecipam o último dia trabalhado

O dono, no chat do ponto: *"quando há redução de jornada, isso aí deveria impactar no ponto (…) e no último dia
trabalhado"*. O campo `reducao_jornada` (DUAS_HORAS / SETE_DIAS) já existia no atendimento do desligamento; mudou:
- `dp_analise.sugestoes_do_desligamento`: no AVISO_TRABALHADO com SETE_DIAS, o último dia sugerido é o 30º dia do
  aviso menos 7 (a saída projetada não muda), com a explicação.
- `desligamento_processo` (o texto do aviso): com SETE_DIAS, "trabalhado por 30 dias, até <30º dia> (…) O último
  dia de trabalho é <…>".
- **O ponto passou a ler a redução** (2 h abonadas por dia do aviso, ou os 7 dias abonados) e a parar no
  `ultimo_dia` do cadastro, e não na data de saída projetada — ver `app/apps/ponto/HISTORICO.md`, 30/11 (9).
- ⚠️ A sugestão é calculada com o que está no pedido quando a janela abre: se o DP escolher "7 dias" no mesmo
  atendimento, confira o último dia (ou reabra a janela).

## Onde o trabalho está

Cadastro de pessoas, as etapas do DP (a fila de trabalho dele),
afastamentos e retorno, solicitações que a obra faz ao DP, pedidos à
contabilidade, o agente de DP, o portal da obra, cargos e convenções.

**É a área onde esteve quase todo o trabalho de outubro e novembro de
2026**, então o `HISTORICO.md` antigo é, na prática, o histórico dela.

---

## ⚑ PENDENTE AGORA — leia isto antes de qualquer coisa

**PUBLICADO em 27/11/2026 (lote 10, 11 e 12)** — ⚠️ confirmar com ele que apertou
"Aplicar atualizações do banco" (129). Antes:
**NO RAMO, SEM PUBLICAR (26/11/2026, lote 10 e 11)** — decisão dele: *"Não vamos
publicar, vamos juntar aí com as novas respostas e fazer tudo de uma vez."*
Caixa de entrada sem marcar lido + pasta Agente, aviso de "processando", fichas
antigas apagadas, o agente autônomo (confere, conclui, envia dependente e
afastamento, avisa quem pediu), o diário com ✔/✘, a marca "🤖 agente", a tela
única e o número único. **Migração 129** — apertar "Aplicar atualizações do
banco" no momento da junção. Ver "Decisões", 26/11 (10) e (11).

**⚠️ EM OBRA NO CHAT DO PONTO (aviso dele em 23/11/2026):** a central única de
assinaturas do colaborador vai para o aplicativo do ponto, usando
`core/termos.py` como base. **Não mexer em `termos.py`** até ele avisar que
publicou; migração nova do ERP: 127 em diante (124–126 tomadas). Pedi a ele que
toda assinatura chame `pessoal_solicitacoes.termo_voltou` (fecha as férias e
despacha a rescisão/desconto) e preserve `termos.concluido` e o lacre.

**PUBLICADO (21/11/2026):** ASO sem travar (admissional reconhecido e com
alerta; demissional pedido junto com a rescisão) e o agente cobrando e lendo o
e-mail no automático — migração **123**. ⚠️ Confirmar com ele que apertou
"Aplicar atualizações do banco" e se a conta de e-mail do DP está configurada
(sem ela a leitura não faz nada).

**PUBLICADO (20/11/2026, noite, 8):** o contrato que vira indeterminado
sozinho ao fim da experiência (sem migração; a primeira rodada diária depois
da publicação alcança o estoque).

**PUBLICADO (20/11/2026, noite, 6 e 7):** a obra do mês automática (migração
**119**, que também cancela as transferências abertas sozinhas) e as regras do
cadastro (autônomo sem convenção, readmissão sem experiência). ⚠️ Confirmar
que ele apertou "Aplicar atualizações do banco" (119).

**PUBLICADO (20/11/2026, noite, 3 a 5):** experiência avisada à obra, obra
atual pelo ponto (migração **118**), afastamento do ponto virando solicitação
e transferência de obra. ⚠️ Confirmar com ele que apertou "Aplicar
atualizações do banco" (118).

**PUBLICADO em 20/11/2026 (noite)** — ele: *"Vamos ficar com esses
procedimentos por enquanto, pode publicar."* ⚠️ Confirmar com ele que apertou
"Aplicar atualizações do banco" (115, 116 e 117). Os procedimentos que faltam
(13º, ASO demissional, prorrogação da experiência, advertência, transferência,
fechamento do ponto, afastamento formal, pensão) ficaram para depois, por
decisão dele. A cobrança e a caixa do agente seguem desligadas.

**(Histórico do que estava para publicar)** a admissão
dentro da Solicitação (migração **115**), os nomes novos das telas e o lote de
20/11 (alteração, dependente, férias e cancelamento pela contabilidade). ⚠️
Uma atualização de banco: apertar "Aplicar atualizações do banco" no mesmo
momento da junção. **E a 116 (programação de férias) e a 117 (aviso assinado,
controle de férias, agente ligado).** Três atualizações de banco no total.

**Publicado (19/11/2026, tarde):** a Admissão de Colaborador (ver "Decisões",
19/11 tarde). Sem migração. ⚠️ **Pendente:** acompanhar a primeira admissão de
verdade — a leitura por IA dos documentos não pôde ser testada aqui (sem
chave de IA no ambiente de teste).

**Publicado em 19/11/2026** (ramo `claude/busy-shannon-w5pp5o`, migração
**114**): o processo do desligamento, a continuidade como prestador, a faixa do
afastamento e a ida e volta da documentação assinada. As migrações 112 e 113,
do ramo `claude/oi-vjvrn8`, já tinham sido publicadas por outro chat antes.
⚠️ Confirmar com ele que apertou "Aplicar atualizações do banco".

**Respostas dele, 19/11/2026, que fecham as perguntas deste trabalho:**

- *"O arquivo precisa ser cobrado pelo Agente e recebido. Imagino que o ideal
  é enviar via solicitação DP, o agente analisa e o DP valida o recebimento."*
  → feito: ver "Decisões", 19/11 (a ida e a volta da assinatura).
- *"Desligamento de prestador acho não precisa. Ele vai receber o pgt baseado
  no ponto nas quinzenas e pronto."* → continua fechando no atendimento.
- *"Os desligamentos antes de hoje já estão em Desligados, não vamos
  exigir."* → ficam como estão; o processo vale do dia 19/11 em diante.

**Falta publicar (18/11/2026).** Está tudo no ramo `claude/oi-vjvrn8`, testado,
e **espera o "pode" dele**:

- migração **112** (as listas de conferência do DP, configuráveis pela tela);
- migração **113** (o primeiro acesso pelo portal: códigos e a marca de
  identidade confirmada);
- a liberação de acesso que também configura perfil e obras (sem migração).

⚠️ **São duas atualizações de banco.** Ao juntar, ele tem de apertar "Aplicar
atualizações do banco" em Configurações **no mesmo momento**.

**Ainda sem resposta dele:**

- ~~o endereço de produção para o PDF de orientação~~ — resolvido em
  23/11/2026: o guia novo usa `aplicacoes.bwsconstrucoes.com.br/erp/portal`, o
  mesmo endereço que as mensagens do ERP já usam (ver `orientacao/`). O PDF e a
  mensagem de 18/11 nunca tinham sido salvos no repositório;
- se o diário de obra deve esconder também obra cuja **fase** está encerrada
  (hoje ele filtra só por `status <> 'ENCERRADA'` e **ignora a fase**, então
  obra marcada "Concluída" continua aparecendo na lista do diário).

**Aprovado por ele e ainda não construído:**

- caixa de entrada de e-mail do Suprimento (a mesma conta que envia, uma por
  empresa);
- campo do resultado do ASO ("apto" / "apto com restrição");
- a ponte ponto → **Solicitações DP** no afastamento. Correção dele, que
  manda: aprovar afastamento no ponto **não** leva o cadastro para Afastado;
  tem de abrir uma solicitação ao DP, porque a informação vai para a
  contabilidade.

O que estava pendente antes da divisão dos chats está em `HISTORICO.md`, na
seção "PENDENTE AGORA".

⚠️ **Perguntar ao dono** se o que está escrito lá já aconteceu — o estado do
mundo muda entre uma sessão e outra, e ele é a única fonte disso.

---

## 30/12/2026, 13h15 (Fortaleza) — PUBLICADO: o aviso no lugar da rescisão, a leitura pela IA e o .ps centesimal (com o "pode" do dono; `main` em `3e10a79`) — SEM MIGRAÇÃO

## Decisões desta área

### 01/12/2026 — (feito pelo chat de Obras, a pedido do dono) Bomba de calendário na triagem de desligamento

`test_a_triagem_aponta_desligamento_de_quem_ja_saiu` quebrava na virada do mês,
e estava vermelho na `main` publicada: ele desligava a pessoa em **30/11/2026**,
data fixa no código, enquanto a fixture a admite **hoje**. No dia 1º de dezembro
a saída passou a ser anterior à entrada e o banco recusou, com razão
(`colaborador_vinculos_check`: demissão >= admissão).

As datas passaram a ser relativas a hoje.

⚑ **E a lição já estava escrita três linhas acima, na própria fixture:** *"data
fixa em teste é bomba-relógio: ela não falha quando o código erra, falha quando
o tempo passa, e o estrago aparece justamente no dia de publicar."* Foi escrita
em 07/11/2026, pelo mesmo motivo, e não foi seguida no teste logo abaixo. É a
quinta desta família nesta base.

### 27/11/2026 (4) — SEM PERFIL, SEM ACESSO A NADA: a ponte do cargo caiu

**Ele leu a ressalva que eu tinha deixado e chamou pelo nome:** *"me parece uma
gambiarra esse comentário que você fez."* E deu a regra, que é mais simples que
a minha ressalva:

> *"Era para simplesmente desconectar isso a cargos. Por exemplo, se o cara não
> fez o cadastramento, ponto final, ele não tem absolutamente acesso a nada, ele
> é apenas um colaborador cadastrado. Ele só iria ter a possibilidade de ser
> liberado a acessar alguma coisa no momento que ele solicitasse o acesso e
> fosse liberado e definido um perfil. Até então, absolutamente tudo
> bloqueado."*

**Ele estava certo, e o meu erro tinha nome:** eu tratava *"a pessoa não tem
perfil"* e *"não consigo ler a tabela de perfis"* como a mesma resposta — as
duas devolviam "não sei", e as duas caíam no cargo antigo. São coisas
diferentes:

| Situação | Antes | Agora |
|---|---|---|
| a tabela de perfis não existe, ou a pessoa nem é encontrada | cargo | **cargo** — é a rede que impede o ERP de cair entre publicar e apertar o botão do banco |
| a pessoa existe e **não tem perfil** | cargo | **nada. Não entra em lugar nenhum** |
| a pessoa tem perfil que não marca nada | portal | **nada** — nem o portal |

**A exceção que FICA, e ela não é gambiarra:** o ADMIN continua alcançando as
três telas que consertam o sistema (`PROTEGIDAS_DO_ADMIN`: entrar, abrir
Configurações e mexer em operadores). Sem isso, um administrador sem perfil
trancaria a si mesmo do lado de fora — e ninguém mais poderia dar perfil a
ninguém. Tem teste.

**O que a tela passou a dizer**, porque uma regra dura sem aviso vira chamado
de telefone:

1. **A lista de Operadores avisa em vermelho**, no alto: *"N pessoa(s) ativa(s)
   sem perfil de acesso — elas não entram no sistema"*, com os nomes. E a
   coluna do perfil, que mostrava o cargo em cinza, agora mostra **"sem
   perfil · não entra no sistema"**.
2. **O cadastro da pessoa avisa** na aba "O que faz", e o campo Cargo base
   passou a dizer a verdade: *"não libera acesso nenhum"*.
3. **Quem for barrado vê o motivo certo**: *"Seu acesso ainda não foi
   liberado — você está cadastrado, mas ainda sem perfil"*, com só o botão
   Sair (mandar essa pessoa "voltar ao início" seria mandá-la para outra
   recusa).

⚠️ **O RISCO DESTA MUDANÇA, e ele é real e imediato:** quem estiver sem perfil
**perde o acesso no instante da publicação** — inclusive gente de obra que usa
o portal hoje. Não dá para saber daqui quantas pessoas são; só a lista de
Operadores da produção responde. A lista avisa, e o conserto é escolher o
perfil de cada uma — um minuto por pessoa.

**UM APERTO DE ESCOPO VEIO JUNTO, e ele vale ser lido com atenção.** Quem
enxerga **"só os próprios lançamentos"** abria o detalhe de **qualquer obra da
empresa**. O motivo era honesto e passava despercebido: o filtro dessa pessoa é
a AUTORIA, e **obra não tem autor** — então a função devolvia "sem filtro".
Desde 24/11 isso estava tapado só para o cargo "administrativo de obra"; com o
cargo fora da decisão, a tapagem passou a valer para todo mundo: **quem não
enxerga todas as obras abre só as obras marcadas no cadastro dela**, e quem não
tem obra marcada não abre nenhuma. É o padrão NEGAR, e é mais apertado do que
era ontem para quem está em "só os próprios lançamentos".

**A suíte precisou mudar junto, e em dois lugares:**

1. **Os 3.300 casos de homologação** montavam usuários **com cargo e sem
   perfil** — todos passariam a não abrir nada. Agora conferem o que a pessoa
   **realmente tem** pelo perfil, e não o que o cargo daria.
2. **109 arquivos de teste** criam gente no banco de verdade. Pedir perfil a
   cada um seria trabalho repetido em 109 lugares e pegadinha em todo teste
   novo. Em vez disso, o `conftest.py` cria **um perfil equivalente por
   cargo**, uma vez por sessão, e **cola automaticamente** em quem for gravado
   sem perfil. ⚠️ Isso esconde a regra do teste comum, e é escolha consciente:
   a regra tem testes próprios, que criam gente por SQL direto justamente para
   passar por fora do automatismo.

**Duas limpezas de passagem:** uma fixture `operadores` duplicada (a primeira
nunca rodava, sombreada pela segunda) e o caso do portal no roteiro, que agora
usa um operador de perfil só-diário em vez do cargo.

**O que ele dispensou:** o buraco do perfil que só aprova. *"Esse perfil só
confirmar ou só aprovar não vai ter não. Ele vai estar dentro de uma
supervisão, gestão, parceria."* Não mexi.

### 27/11/2026 (2) — O CARGO BASE DEIXOU DE MANDAR: quem manda é o perfil

**Pedido dele, com todas as letras:** *"o cargo base não deveria influenciar em
nada. quem deve mandar é o perfil."*

**O que o cargo base decidia até hoje, escondido:** se a pessoa entrava pelo
**portal** ou pelas telas de dentro (`PERFIS_SO_PORTAL`, o "administrativo de
obra"), que telas o menu mostrava, e que obras ela alcançava num registro sem
autor. O perfil de acesso podia abrir meio sistema que não adiantava — e foi
isso que prendeu uma pessoa do DP fora do ERP por dias, sem aviso em tela
nenhuma.

**A regra agora** (`permissoes.entra_pelo_portal`):

| A pessoa | Quem decide |
|---|---|
| **tem perfil de acesso** | **o perfil, e só ele.** O cargo é ignorado |
| **não tem perfil nenhum** | o cargo, porque não há outra coisa — e a tela passa a dizer isso |

E "entrar pelo portal" deixou de ser uma propriedade do cargo: virou uma
**marcação no perfil** — *"Esta gente trabalha na obra: entra pelo portal"*
(migração **130**).

⚠️ **TENTEI DEDUZIR ANTES, E NÃO SERVE — fica registrado para ninguém repetir.**
A primeira versão calculava: "entra pelo portal quem não abre nada além do
diário". O próprio portal derruba a conta: ele **lista colaboradores e abre
solicitação ao DP**, então quem trabalha na obra PRECISA dessas permissões
para usá-lo — e pela dedução deixaria de ser "da obra" justamente por ter o
que precisa para trabalhar. Portal e telas de dentro são **duas portas para as
mesmas permissões**; qual porta a pessoa usa é decisão de quem monta o perfil,
não uma conta.

⚠️ **POR QUE A PONTE DO CARGO FICOU, e não é preguiça:** quem tem cargo
"administrativo de obra" e **nenhum** perfil cadastrado passaria, sem ela, a
enxergar **40 telas** — é o que a tabela em código dá a esse cargo. A ponte
morre sozinha quando todo mundo tiver perfil.

⚠️ **TEM MIGRAÇÃO (130):** ao juntar na `main`, apertar **"Aplicar
atualizações do banco"** no mesmo momento. Enquanto ela não roda, a coluna não
existe e a marcação responde "não" — ou seja, **ninguém entra pelo portal** até
o botão ser apertado. Depois disso, marque o perfil da gente de obra.

**Mexeu em:** `core/auth/permissoes.py`, `core/auth/secoes.py`, `routes.py` (a
guarda que roda antes de toda rota, o menu e o link do portal), o modelo e o
serviço de perfis, e os textos do cadastro. Testes com banco de verdade em
`tests/test_quem_entra_pelo_portal_banco.py` (9 casos): cargo de obra + perfil
de escritório fica no ERP; cargo de escritório + perfil marcado vai para o
portal; dois perfis com AS MESMAS permissões e marcações diferentes vão para
portas diferentes; perfil vazio não entra em lugar nenhum; sem perfil, nada; e
o ADMIN sem perfil ainda abre Configurações. Conferido também no navegador.

### 27/11/2026 (3) — A tela de Operadores repaginada

**Pedido dele, em três mensagens seguidas:** *"essa tela de operadores é bem
ruim. Acho ela bagunçada e desorganizada. A forma de seleção das coisas é ruim.
A divisão dessas seções tá totalmente solta, sem conexão entre cada área e cada
tela"* e *"essa tela precisa de uma repaginação completa. a experiência de uso
dela é péssima."*

**O que estava ruim, medido:**

| Onde | O que havia |
|---|---|
| cadastro da pessoa | **um** formulário em rolagem única com ~90 controles — nome, perfil, obras, cargo, senha, fundo fixo, limite de IA, contas do plano, empresas, projetos, obras de novo e 64 caixinhas |
| as 64 caixinhas | em ordem **alfabética**: "Fechar o mês do ponto" caía entre "Encaminhar por WhatsApp" e "Guardar documento no arquivo" |
| perfil de acesso | 39 linhas com um **menu suspenso** em cada uma |
| as áreas do perfil | digitadas à mão, e **não batiam com os módulos**: "Notas emitidas" ficava em Obras no cadastro e em Financeiro no menu; "Mensagens" é módulo no menu e era linha de Administração |
| o que cada marcação abria | **não estava escrito em lugar nenhum** |

**O que ficou:**

1. **O cadastro em quatro abas** — *Quem é* (nome, login, senha, convite),
   *O que faz* (perfil, perfis somados, cargo, o que ela vê, ajuste fino),
   *Onde faz* (obras, empresas, projetos, alcance) e *Limites* (fundo fixo, IA,
   contas do plano). Um botão Salvar só, para as quatro.
2. **"O que esta pessoa vê quando entra"** — a lista dos módulos e telas que
   aquela pessoa abre, calculada na hora pelo mesmo código do menu. É a
   pergunta que quem cadastra faz de verdade, e o cadastro nunca respondia.
3. **O perfil agrupado pelo MENU**, não por área digitada
   (`secoes.para_a_tela_pelo_menu`): cada linha diz **quais telas abre**, em
   azul. Onde uma marcação abre o módulo inteiro — o Ponto são 15 telas — a
   linha diz isso em vez de listar quinze nomes.
4. **Os três níveis viraram botão com cor** (cinza fecha, azul olha, verde
   mexe), e cada módulo tem *"o módulo todo: Não acessa · Só olhar · Olhar e
   mexer"* em um clique.
5. **Um placar vivo**: "este perfil abre 6 telas em 1 módulo, com edição em 4".
6. **As 8 seções que não abrem tela** (aval, aprovar, homologar conta, salário,
   acesso ao portal, encaminhar, trabalho da equipe, operadores) saíram da
   lista de telas e foram para um bloco próprio, dizendo **dentro de que tela**
   cada uma vale. Tratá-las como área era parte da bagunça.
7. **O ajuste fino agrupado por módulo**, com a conta de quantas ações a pessoa
   tem em cada um e quantas são ajuste.

**O que NÃO mudou, de propósito:** nenhuma permissão foi tirada ou dada por
causa da repaginação; as chaves das seções continuam as mesmas (sem migração);
e o cadastro continua sendo um só, usado pela tela de Operadores **e** pela
ficha da pessoa em Pessoal (`erp_operador_form.html`).

**Arquivos compartilhados mexidos — vale avisar outro chat:**
`routes.py`, `core/auth/permissoes.py`, `core/auth/secoes.py`,
`templates/erp_config.html`, `templates/erp_operador_form.html`,
`static/erp.css`.

### 27/11/2026 — A tela abre para quem tem o trabalho dela (8 telas fechadas, 17 marcações)

**Como apareceu:** uma pessoa do DP era jogada para o portal toda vez que
entrava no ERP (causa: o campo **Cargo base** do cadastro dela, que é o que
decide o desvio — não o perfil de acesso). O dono ajustou o cargo, o desvio
parou, e aí veio o sintoma de verdade: *"agora a pessoa só tá vendo a tela
pessoas no ponto"*. Ele olhou a lista de permissões dela e disse o que
importa: *"to achando que essa lista do que pode fazer não condiz muito com a
realidade"*, e depois *"pelo que to vendo tem que revisar tudo. essas seções
não condizem muito com o que vemos. deveria ter um método mais simples."*

**A conta deu razão a ele, e o número é este: 8 telas não abriam para quem
tinha justamente o trabalho delas, por 17 marcações diferentes.**

| A pessoa podia | E não abria |
|---|---|
| Cadastrar e editar colaboradores · Lançar despesa de colaborador · Pedir à contabilidade | **as 4 telas de Pessoal** |
| Fechar e reabrir o mês do ponto · Configurar o ponto · Tratar o ponto · Aprovar atestado | **as 15 telas do Ponto** |
| Cancelar título · Reclassificar | Financeiro › Solicitações e Confirmar |
| Pedir material · Liberar solicitação · Cadastrar insumo/fornecedor | as 7 telas de Suprimentos |
| Lançar o diário de obra | Obras › Diário de obra |
| Guardar documento no arquivo | Administração › Arquivo |
| Atender solicitação do DP | Pessoal › Solicitações e Férias |
| Autorizar compra fora do fluxo | Suprimentos › Pedidos |

Sem erro nenhum na tela: a área simplesmente **não existia no menu** dela.

**POR QUE ACONTECEU, e é o que impede a repetição:** há **três** caminhos que
concedem ação, e só um deles passa pela seção.

1. **perfil cadastrado** (migração 065) — `secoes.acoes_do_nivel` já dá o "só
   olhar" junto com o "olhar e mexer", de propósito, com o motivo escrito no
   código: *"perfil que mexe e não enxerga abriria a tela vazia"*. **Este
   caminho nunca teve o furo.**
2. **cargo em código** (a tabela `PERMISSOES`) — entrega ação solta.
3. **marcação por pessoa** (migração 032) — entrega ação solta. **Foi por aqui
   que a pessoa do DP ficou com 16 verbos e nenhuma porta.**

Em 13/09/2026 cada tela ganhou ação própria (foi o que fez a área sumir do
menu de quem não a tem). A `ACOES_IMPLICADAS` foi atualizada **à mão** naquele
dia, e à mão ficaram 17 pares de fora. Ninguém percebeu porque o perfil
cadastrado — o caminho que o dono usa para montar perfil novo — estava certo.

**O conserto:** a `ACOES_IMPLICADAS` passou a **nascer do catálogo de seções**,
e não da mão: toda ação do "olhar e mexer" de uma seção implica o "só olhar" da
mesma seção. Seção nova entra já certa. Um teste parametrizado percorre os 23
pares (`tests/test_telas_abrem_para_quem_trabalha.py`) — e ele foi conferido
reintroduzindo o defeito, que o faz falhar em 4 lugares.

**O que o conserto NÃO faz, e é de propósito:** ninguém ganha verbo novo, só a
tela onde o verbo que já tinha se exerce. E **desmarcar à mão continua
fechando** — a marcação explícita por pessoa vence a implicação, com teste
próprio. Nos cargos o efeito é quase nulo: gestor e supervisor de obra passam a
ver **Suprimentos › Pedidos** (eles autorizam compra fora do fluxo, que mora
nessa fila); os outros nove cargos não mudam em nada.

**Dois rótulos que mentiam, corrigidos no mesmo passo:**

| Ação | Dizia | Diz agora |
|---|---|---|
| `ver_pessoal` | "Ver despesas de colaborador" | "Abrir as telas de Pessoal (colaboradores, despesas, contabilidade)" |
| `solicitar_dp` | "Abrir solicitação ao DP" | "Abrir solicitação ao DP e ver a fila e as férias" |

O primeiro é o que mais confundiu: a ação abre **quatro** telas de Pessoal, e o
nome falava de despesa — colado ao de `lancar_dc` ("Lançar despesa de
colaborador"), que é outra coisa.

**O QUE FICOU DE FORA, e é decisão dele** (relatado na resposta, sem obra): o
"método mais simples" que ele pediu. Os números do levantamento, para quem
retomar: **59 telas no menu e só 28 ações de entrada** — marcar uma seção do
Ponto abre as 15 telas do Ponto, marcar uma de Pessoal abre as 4. E **8 das 39
seções não abrem tela nenhuma** (aval, aprovar, homologar conta, salário,
acesso ao portal, encaminhar, trabalho da equipe, operadores): são permissões
DENTRO da tela, mas na tela de cadastro parecem área. As três saídas propostas
a ele: (a) a tela de perfil espelhar o MENU, uma linha por tela que ele vê, e
dizer quais abrem juntas; (b) separar as ações para a marcação ser tela por
tela — 31 ações novas, mexe na guarda, risco de trancar gente; (c) um botão "o
que esta pessoa vê" no cadastro, que lista os módulos e telas daquela pessoa e
o motivo de cada uma. Nada disso foi feito.

### 27/11/2026 — O assistente deixa de ser um menu de 20 pratos (começando pelo Pessoal)

**O que aconteceu:** ele perguntou *"quantos funcionários temos hoje na obra de
CRECHESUAPE?"* e recebeu de volta duas opções sem relação nenhuma — *"o que tem
a pagar num período?"* e *"quais obras não emitem nota hoje por falta de
cadastro?"*. Reproduzi a frase no `entender`: as duas empataram em **0,40** de
confiança, acima do mínimo de 0,34, cada uma por **duas palavras genéricas**
(*hoje*, *obra*). A palavra que decidia tudo — **"funcionário"** — não existe em
lugar nenhum do catálogo, **e nada penaliza isso**.

**A causa de fundo, que é maior:** o catálogo tinha **20 perguntas**, em cinco
assuntos (financeiro, contratos, suprimentos, obras, documentos). **Nenhuma
sobre gente.** E o `PERGUNTAS.md` já tinha **219 perguntas escritas**. Nove por
cento implementado, e a distância crescendo — cada coisa nova que o ERP ganha
nasce invisível para o assistente, porque alguém precisaria escrever a consulta
dela à mão.

#### A virada, e foi ele quem a enxergou

> *"A pergunta que a gente vai fazer é algo meio que infinito. Não tem como ser
> previsto tudo (…) eu não queria perder tempo tendo que digitar alguma
> pergunta que na verdade vai surgir no momento. Então nessa lógica nunca vai
> funcionar. (…) Eu estava pensando se a gente não poderia construir algo
> dinâmico."*

Ele está certo, e isso derruba o caminho de "me diga as dez perguntas que você
faria" que eu tinha proposto na véspera. **Em vez de uma lista de PERGUNTAS, um
MAPA do que existe** — e a consulta montada na hora contra o mapa.

**O catálogo escrito à mão NÃO SAIU**, e não deve sair: pergunta conhecida é
código testado, exata, instantânea e **sem custo de IA**. Ele é tentado
primeiro. O mapa cobre o resto, que é o infinito.

#### As quatro peças

| Peça | O que é |
|---|---|
| `core/perguntas/mapa.py` | as **visões** do Pessoal — `pessoas`, `solicitacoes`, `ferias`, `presenca_na_obra` — com as colunas explicadas em português de negócio e **o recorte da pessoa já aplicado dentro** |
| `core/perguntas/consulta.py` | **as travas**: um SELECT só, só as visões do mapa, lista de palavras proibidas, prazo de 8 s, teto de 200 linhas |
| `core/perguntas/na_hora.py` | pede a consulta à IA e devolve a resposta **com o caminho à mostra** |
| `scripts/varrer_perguntas.py` | a **varredura dos papéis** — a ideia dele |

⚠️ **POR QUE VISÕES E NÃO AS 144 TABELAS.** Entregar o banco inteiro para a IA
escrever SQL seria mais rápido de fazer e errado por três motivos: a pessoa só
pode ver as obras dela (o assistente viraria a porta dos fundos do controle de
acesso); `situacao`, `etapa`, `vinculo` e `regime` parecem a mesma coisa e não
são (a IA escolheria errado **em silêncio**); e com 144 tabelas não há como
testar o que ela monta. Com quatro visões, há — e há.

⚠️ **O RECORTE É O MESMO DAS TELAS** (`obras_no_pessoal`), aplicado dentro da
visão. Não há regra nova: se o assistente tivesse recorte próprio, mudar a
permissão numa tela o deixaria para trás. **Há teste com banco provando que
quem alcança uma obra não conta a gente da outra** — inclusive quando a
consulta montada tenta filtrar pela obra alheia.

#### A resposta mostra o caminho, e isso não é enfeite

O dono **não tem como conferir o número** — ele não lê SQL e não deve precisar.
Então toda resposta montada na hora vem com **o que eu entendi**, **onde olhei**
e **o que filtrei**, em português, e diz com todas as letras que **foi montada
na hora**, ao contrário das do catálogo. É a mesma regra que a resposta sobre
documentos segue desde 11/09/2026: *sem a citação, é a IA falando*.

**E os três "não sei" passaram a ser três**, porque a saída de cada um é outra:
*não entendi a pergunta* (reescreva), *entendi mas o sistema não guarda isso*
(falta construir) e *entendi mas você não alcança* (falta permissão). Antes
viravam todos a mesma sugestão aleatória.

#### A varredura dos papéis — e o que ela NÃO é

Ideia dele: *"se colocar no papel de um diretor (…) de um coordenador de
suprimento ou de um supervisor de obras (…) uma IA, para poder fazer esses
questionamentos."*

⚠️ **Ela não treina nada, e dizer o contrário seria vender fumaça.** Nenhum
modelo aprende; nada fica mais esperto sozinho. O que ela faz é **gerar a lista
de perguntas no lugar dele** e medir quanto o sistema responde hoje: o que o
catálogo já pega, o que o mapa monta, e **o que não dá — separando "o dado não
existe" de "o mapa não alcança"**, que são dois trabalhos diferentes.

**É ela que casa com o sistema em mudança**, que foi a última frase dele:
cresceu uma área, mudou um campo? Roda de novo e a diferença mostra o que o
assistente perdeu. Recusa banco sem "teste" no nome e recusa rodar sem chave de
IA.

#### O que fica em aberto, dito para não parecer pronto

1. **O MODELO nunca foi exercitado contra este mapa — e só ele.** O resto do
   caminho tem teste: `na_hora.responder` ganhou um `montador` injetável, e a
   suíte percorre tudo trocando **só a ida à OpenAI** por um dublê (31 casos
   com banco). Prova que uma consulta boa chega à resposta, que uma proibida
   vira recado em português em vez de estourar a tela, que "o mapa não
   alcança" é resposta e não falha, e que seis consultas do tipo que um
   modelo competente escreveria — com `GROUP BY`, `ILIKE`, `date_trunc` e
   filtro pelos rótulos em português — rodam contra o mapa.

   **O que continua sem prova:** que o modelo ESCOLHE a visão certa. Isso só
   se mede com chave e internet, pela varredura dos papéis. Para medir:
   a chave da OpenAI entra nas configurações do ambiente de nuvem (em
   *Network secrets*, ou como variável `OPENAI_API_KEY`), e a sessão
   seguinte já a enxerga.
2. **A trava de leitura é conferência de TEXTO, não um usuário de banco
   só-leitura.** Um usuário próprio, sem permissão de escrita, seria mais
   forte. Enquanto não existe, o que segura são as travas de `consulta.py`.
3. **Não há aprendizado ainda.** Pergunta respondida bem não vira pergunta
   conhecida, e pergunta sem resposta não entra numa fila. Era a terceira
   camada do desenho e **não foi feita** — precisa de migração e de tela.
4. **Só Pessoal.** Financeiro, Suprimentos e Obras continuam só com o
   catálogo. O mapa deles é o mesmo trabalho, área por área.

**Arquivos compartilhados mexidos:** `routes.py` (rota nova
`/erp/api/perguntar/pessoal`, ação `ver_pessoal`) e
`templates/erp_perguntar.html`. **Sem migração de banco.**

---
### 30/12/2026 — O AVISO PRÉVIO DE VOLTA NÃO É A DOCUMENTAÇÃO RESCISÓRIA

**O relato (DP, via dono).** *"a DRE endoidou o sistema, quando informamos o
aviso, elas respondem com o aviso e o sistema está entendendo que é a
documentação rescisória (…) chegou o dia de pedir os documentos e o sistema não
pede."* A contabilidade disse que não recebeu pedido de documentação de DEZ
desligamentos (SDP-000096 e outros).

**As duas causas.**
1. Qualquer anexo na resposta ao pedido de desligamento fechava a espera da
   RESCISÃO: o pedido virava "respondido", a cobrança parava e o passo "a
   contabilidade devolveu" ficava marcado. O arquivo era arquivado com o tipo
   esperado (termo de rescisão), mesmo sendo o aviso.
2. Os desligamentos enviados antes de 10/12 (a regra das duas etapas) não
   tinham a marca `duas_etapas`; o passo das faltas dizia "foram junto" de quem
   saiu com 28 dias de aviso pela frente — a segunda etapa (faltas + pedido da
   documentação) nunca abriria.

**O conserto.**
- `contabilidade.e_so_o_aviso`: pelo NOME do arquivo (fala de aviso e de nada
  da rescisão) ou pelo que a leitura diz que o documento é. Na caixa de
  entrada, o anexo-aviso é arquivado como AVISO-PREVIO; se só o aviso voltou,
  `aviso_no_lugar_da_rescisao` deixa o pedido esperando (ENVIADO/COBRADO),
  com o evento AVISO_DEVOLVIDO — e o nome já basta, sem gastar a leitura por
  IA. Na dúvida (nome sem pista, leitura vazia) vale como rescisão, como antes.
- Botão do DP no passo "a contabilidade devolveu": **"não é a rescisão, é só o
  aviso…"** — desfaz o retorno, reclassifica o arquivo e o pedido volta a
  esperar. É ASSIM que os dez já marcados se corrigem (um clique cada; não fiz
  correção em lote no banco).
- `desligamento_processo.em_duas_etapas`: sem a marca, vale a conta — enviado
  mais longe do último dia que a janela (7 dias) e documentação ainda não
  voltou. Usada no passo das faltas, na confirmação das faltas e na cobrança do
  agente (que espera o e-mail das faltas sair, como nos novos).

**Segunda parte, no mesmo dia — A RESPOSTA LIDA INTEIRA PELA IA.** Ele: *"Será
que a gente não poderia usar a IA para a leitura desses e-mails?"* e *"pode
fazer, e se tiver como sanar a pane lá das SDP também"*.
- `conferencia_retorno.conferir_resposta_da_rescisao`: na resposta a pedido de
  DESLIGAMENTO, TODOS os anexos são lidos (antes, só o primeiro), com o texto
  do e-mail junto. Cada um vira RESCISAO, AVISO ou OUTRO. Algum é rescisão →
  é o retorno; todos aviso → continua esperando; o resto → **não assume mais
  que é rescisão**: fica "a conferir" no passo, com o botão **"É a documentação
  rescisória"** (e o "só o aviso"). Custo: uma leitura por anexo; o nome que já
  diz "aviso" poupa a leitura. Com a conferência desligada, só o nome decide.
- **O conserto dos dez:** `reconferir_retornos_de_rescisao`, chamado na rodada
  diária do agente (junto do reconferir dos divergentes). Lê de novo, UMA vez
  (marca `retorno_reconferido` no pedido), todo desligamento "respondido" cuja
  documentação ainda não foi para a obra. Aviso → volta a esperar; dúvida → "a
  conferir"; rescisão → fica como está. Os da DRE têm "AVISO PREVIO" no nome do
  arquivo, então nem gastam IA.

**Arquivos compartilhados:** `routes.py` (as ações `so_o_aviso` e
`e_a_rescisao`, entre as do DP).
Mexeu também em `comum/email_entrada.py`, `conferencia_retorno.py`,
`contabilidade.py`, `agente_dp.py`. Teste novo:
`tests/test_aviso_no_lugar_da_rescisao_banco.py`.

### 24/12/2026 — O QUADRO DAS SOLICITAÇÕES: abas por assunto, colunas pelo andamento

**O pedido.** A pessoa que opera o DP vinha do Pipefy e não se achou na lista.
Ele propôs "fases por assunto, como no Pipe" e decidiu: *"tem que manter as duas
telas (…) É igual a parte de cadastro dos colaboradores (…) Férias é pouco
usado (…) pode colocar em diversas também."*

**O que entrou.** Em Pessoal › Solicitações, os botões **Lista | Quadro** (como
em Colaboradores; a escolha fica guardada no navegador, e o Quadro é o padrão).
No Quadro:

- **Abas por assunto** (Tudo, Admissão, Desligamento, Afastamento, Mudanças no
  contrato e no cadastro, Benefícios e descontos, Diversas e férias), cada uma
  com o número de pedidos em aberto. A divisão mora num lugar só:
  `pessoal_solicitacoes.ASSUNTOS`. Tipo novo que não entrar lá cai em Diversas,
  e um teste cobra que todo tipo tenha aba.
- **Colunas pelo andamento** (`dp_alertas.COLUNAS_DO_QUADRO`): A atender · Com o
  DP · Esperando a obra · Esperando a contabilidade · Concluídas (15 dias).
  A coluna é **lida do próximo passo do processo**, e não arrastada: o passo
  AGUARDANDO de quem é "contabilidade" (ou com e-mail ENVIADO/COBRADO) põe o
  pedido em Contabilidade; o de quem é "obra", em Obra; o resto fica com o DP.
  Passo opcional (o ASO) não segura a coluna.
- O cartão mostra pessoa, número, tipo, obra, há quantos dias está aberto, o
  próximo passo e até dois alertas. Clicar abre o mesmo pedido da lista.

**Decisões.** Sem arrastar, porque arrastar deixaria dizer "a contabilidade
devolveu" sem ela ter devolvido. O filtro de Situação fica apagado no Quadro (as
colunas já são a situação); os demais filtros valem nos dois modos.

**Custo.** O Quadro abre com a MESMA consulta da lista de abertas — nada a
mais. As concluídas só vêm quando alguém aperta "Mostrar as concluídas" na
coluna (pedido dele: *"podem não serem carregados de imediato, só se precisar
exibir"*); trocar de modo volta a esconder.

**Arquivos compartilhados:** nenhum. Mexeu em `pessoal_solicitacoes.py`,
`dp_alertas.py`, `erp_dp_solicitacoes.html` e no teste novo
`tests/test_quadro_das_solicitacoes.py`.

### 17/12/2026 (6) — O abandono de emprego dentro da SDP de desligamento

**O pedido.** Ele: *"nós fizemos aqui um procedimento atual de desligamento de
colaborador por abandono. E o trâmite é a gente comunicar via Telegrama ou
carta (…) via Correios, com aviso com AR. 2 vezes. E enviar e-mail ou WhatsApp
(…) Nós demos início ao procedimento, mas fora do sistema. E eu quero que isso
fique registrado (…) para entrar dentro das SDPs também."*

**O que foi feito — uma forma nova, não um tipo novo de pedido.** O abandono é
um desligamento: mesma SDP, mesma cadeia (contabilidade, documentação,
assinatura, rescisão paga). O que muda é a forma e o começo do processo.

- **Forma "Justa causa por abandono de emprego"** (código `ABANDONO`) na lista
  do portal e do DP. Ela esconde o aviso prévio e EXIGE o "último dia em que
  trabalhou" (é dele que se contam os dias de ausência).
- **Três passos novos, ANTES do registro da saída:** 1ª convocação pelos
  Correios, 2ª convocação pelos Correios, convocação por WhatsApp ou e-mail.
  Cada uma guarda data (pode ser do passado — o procedimento pode ter começado
  fora), meio, rastreio/AR, resultado, prazo dado para voltar, observação e o
  comprovante (vai para o Arquivo da pessoa e ANEXO ao e-mail da rescisão).
  Aparecem desde a abertura do pedido, não só depois de atender.
- **A trava:** atender (aplicar a justa causa) exige as duas dos Correios. A
  digital pode ser dispensada com motivo (sem telefone nem e-mail); as dos
  Correios, não — são a prova se a pessoa for à Justiça.
- **O aviso prévio** do processo fica "não se aplica"; a **multa do FGTS**
  também ("justa causa não gera multa").
- **O agente confere:** dias de ausência (alerta abaixo de 30 — a convenção dos
  tribunais, Súmula 32 do TST por analogia; não é trava), as convocações que
  faltam, e lembra o que a justa causa paga e não paga.
- **No atendimento**, o último dia sugerido é o que a obra informou; a saída
  sugerida é hoje (a data da justa causa).
- **A rescisão conta da SAÍDA**, não do último dia: no abandono o último dia é
  o dia em que a pessoa sumiu, semanas antes. A 1ª cobrança à contabilidade
  fala "data do desligamento por justa causa", não "último dia trabalhado".
- **"A pessoa respondeu"** é um resultado possível: a linha ganha o alerta
  "cancele este pedido se ela vai voltar".

**O comprovante dos Correios é OBRIGATÓRIO** (decisão dele, no mesmo dia: *"o
comprovante a gente sempre vai ter, então ele tem que ser arquivado (…) pode
colocar como obrigatório esse comprovante do primeiro telegrama, do segundo
(…) os prints das mensagens de WhatsApp (…) não precisa ser obrigatório"*).
Sem o recibo ou o AR anexado, a convocação dos Correios não se registra; ao
corrigir depois (o AR que volta), o anexo já guardado vale. O print da digital
é opcional. O sistema não confirma o envio sozinho — confiaria só no que o DP
digita; a prova é o papel.

**Escolhas feitas sem perguntar (trocáveis):** quem registra as convocações é o
DP (a obra abre o pedido, não registra telegrama); os 30 dias são alerta, não
trava; a 2ª convocação não pode ser anterior à 1ª nem nenhuma anterior ao
último dia trabalhado.

**O que ficou de fora:** o agente não cobra o DP quando o prazo dado na
convocação vence sem a 2ª ser registrada (dá para pôr no alerta diário); o
sistema não manda o telegrama (é pelos Correios, por fora) nem a mensagem de
WhatsApp de convocação.

**Arquivos compartilhados mexidos:** `routes.py` (ação `convocacao` na rota das
solicitações, aceita formulário com arquivo). **Sem migração** — os passos
usam a tabela `dp_desligamento_passos` (114), que guarda o código como texto.

**Testes:** `tests/test_abandono_de_emprego_banco.py` (8 casos) e um caso novo
em `test_cobranca_da_rescisao_banco.py`. Tela conferida no navegador: o
registro da 1ª convocação com o comprovante, e a janela de atendimento com as
datas sugeridas.

---
### 17/12/2026 (5) — Abreviação de cargo não é divergência; a data da volta como gente escreve

**A divergência de nomenclatura.** Ele: *"a gente pediu auxiliar
administrativo. A contabilidade respondeu e dentro da ficha tem AUX.
ADMINISTRATIVO. O agente detectou uma diferença (…) só por uma mera
nomenclatura (…) fica travado e a gente não consegue concluir."*
- Cargo e nome agora se comparam **palavra a palavra**: igual, ou abreviação
  com 3 letras ou mais (AUX → AUXILIAR, ADM → ADMINISTRATIVO); "de/da/do" não
  contam. **Número e nível têm de ser iguais** (PEDREIRO I ≠ PEDREIRO II), e
  palavra a mais ou a menos é diferença (`contabilidade.mesmo_nome`).
- Botão **"Conferir de novo"** no e-mail divergente (na SDP): compara com a
  ficha de hoje e, batendo, deixa pronto para concluir. Serve também para
  depois de corrigir a ficha (`contabilidade.reconferir`).
- O agente **reconfere sozinho** os divergentes todo dia, antes de cobrar —
  mesmo com a cobrança desligada, porque o erro era nosso.
- **O caso que está travado hoje** sai sozinho na próxima rodada do agente, ou
  na hora com "Conferir de novo". "Aceitar a divergência" continua para o que
  a régua não pega.

**A data da volta.** O DP: *"tá lá 19/11/2026 e aparece que a data que a
pessoa voltou está em formato inválido, use dia/mês/ano."* A volta só aceitava
2026-11-19 (o formato do campo de data do navegador), e a mensagem pedia o
formato que ela mesma recusava. Agora aceita 19/11/2026, 19/11/26, 19112026,
19-11-2026 e o do navegador (`afastamentos.ler_data`) — no pedido, no Atender,
na virada do dia e na ficha.

**Arquivos compartilhados mexidos:** `routes.py` (uma ação a mais na rota do
pedido à contabilidade: `reconferir`). **Sem migração.**

---
### 17/12/2026 (4) — A data de cada passo do desligamento, e o "voltou diferente" explicado

**A data em cada passo.** Ele: *"cada ação dessa, nem sempre aparece a data
(…) o DP analisou e registrou a saída, mas não tem a data que isso
aconteceu."* Só o passo marcado à mão mostrava data. Agora todo passo
**cumprido** mostra o dia **ao lado do título**, lido de onde o sistema já
guarda: o atendimento (registrou a saída), a assinatura do aviso, o envio do
e-mail à contabilidade (o da rescisão e o das faltas), a volta da
documentação, a ida para a obra, a assinatura validada, o ASO, o pagamento da
SP (`desligamento_processo._quando`). Passo sem registro do dia fica sem data,
sem quebrar a tela. Conferido no navegador.

**O alerta "SDP tal voltou diferente do cadastro".** O de/para campo a campo
já ficava guardado no pedido, mas **não aparecia em lugar nenhum** — nem no
alerta, nem no e-mail aberto na SDP. Agora:
- o alerta diz o quê: *"data de saída — no cadastro 06/01/2027, no documento
  25/12/2026"* (`dp_alertas.o_que_divergiu`);
- o e-mail aberto na SDP ganhou o quadro **"O que não bateu com o cadastro"**,
  com os três caminhos (aceitar com motivo, corrigir a ficha e anexar de novo,
  pedir o documento certo).

**Provável causa do caso dele (não confirmado — o pedido real não foi
aberto):** a conferência da rescisão comparava a **data de saída** do
documento só com a data de saída do cadastro. Com aviso trabalhado, o papel da
contabilidade pode trazer o **último dia trabalhado** — e aí acusava
diferença no certo. Agora as duas datas valem (`contabilidade._comparar`).
⚠️ O pedido que já está marcado como diferente **não se desfaz sozinho**: o DP
abre, vê o que não bateu e, estando certo, aceita a divergência com o motivo.

---
### 17/12/2026 (2) — A rescisão só se cobra a partir do último dia trabalhado

**Ele:** *"entrou de aviso dia 25/11. A data de saída vai ser 06/01 e o
último dia trabalhado é 25/12. Hoje é 17 e ele sequer terminou o aviso, e a
contabilidade já foi cobrada 2 vezes pela documentação rescisória. A primeira
cobrança a gente quer que seja no último dia trabalhado (…) se cobrar antes, o
colaborador vai ter quinzena nesse intervalo e vai misturar (…) a segunda
depois de 5 dias."*

**Por que a regra de 10/12 não bastou (lido no código; o pedido real não foi
aberto):** ela só punha o PRAZO do envio no último dia. Pedido enviado antes
dela ficou com o prazo velho, e cada resposta nossa à contabilidade recomeçava
o prazo em dias úteis, sem olhar o último dia. O agente cobra pelo prazo, então
cobrava no meio do aviso.

**A régua agora é a DATA do último dia** (`contabilidade.rescisao_a_cobrar`;
vale para a rescisão e para o e-mail das faltas):
- **antes do último dia, a rescisão não se cobra — nunca**, seja qual for o
  prazo gravado;
- **no último dia, a 1ª cobrança**, com texto próprio: "hoje foi o último dia
  trabalhado de FULANO, corre o prazo de 10 dias para o pagamento (CLT 477
  §6º), solicitamos a documentação rescisória";
- depois, **de 5 em 5 dias corridos**, até 3 cobranças; então o agente para e
  avisa (é hora de ligar);
- **cobranças feitas antes do último dia não contam** — a conta recomeça;
- o prazo velho é **alinhado ao último dia** pelo agente, para a fila não
  mostrar "contabilidade atrasada" de quem ainda cumpre aviso;
- resposta nossa à contabilidade não faz mais o prazo cair antes do último dia.

**Ponto de atenção que ficou com ele:** 3 cobranças de 5 em 5 dias caem no
último dia, no 5º e no 10º — a terceira no dia em que vence o prazo de
pagamento. E o agente não cobra em fim de semana nem sabe de feriado: no caso
dele, 25/12 é Natal (sexta), e a cobrança sai nesse dia.

**Testado:** `tests/test_cobranca_da_rescisao_banco.py` (5 casos, banco de
verdade); um caso antigo do processo de desligamento foi ajustado à régua nova.

---
### 17/12/2026 (3) — Afastamento: o cartão vai a Concluído; quem espera a contabilidade é a SDP

**Ele:** *"o DP informar a data de retorno para gravar no histórico. O card
automaticamente vai para concluído, mas fica a SDP aguardando o retorno da
contabilidade. Só para a contabilidade confirmar que fez a leitura da
informação e qualquer ação no eSocial."* **Troca a decisão de 12/12** (que
deixava em "Na contabilidade" quem tinha pedido aberto).

- A data do retorno **já existia**: é obrigatória no pedido de retorno (portal
  e DP) e no "Registrar o retorno" da ficha, e vai para a trilha da ficha
  ("Voltou do afastamento · volta dd/mm"). O afastado sem registro passou a
  gravar o mesmo evento.
- A volta vai **sempre para "Concluído"** (`afastamentos.destino_da_volta`),
  por qualquer porta: pedido, Atender, ficha, arrasto no quadro.
- A **SDP de retorno** segue o caminho de sempre: o DP atende (sai o e-mail),
  ela fica Em andamento e vira **Atendida sozinha** quando o pedido à
  contabilidade é concluído — pelo agente, se o documento que volta bate com
  o cadastro e a conferência está em "faz sozinho", ou pelo DP.
- Quem ficou em "Na contabilidade" pela regra velha sai para "Concluído"
  quando o pedido de afastamento/retorno for concluído, se não houver outro
  pedido aberto.

---
### 17/12/2026 — A volta do afastamento não espera a contabilidade

**Ele:** *"o retorno de afastamento tá exigindo retorno da contabilidade, mas
isso trava a liberação do ponto do colaborador. Precisamos informar e ter
retorno, mas não podemos travar a pessoa pra voltar ao trabalho."*

**Onde travava (lido no código; o caso de produção não foi aberto):** o
conserto de 11/12 só funcionava para quem tinha o **afastamento registrado na
ficha**. Quem está na etapa "Afastado" **sem registro** — veio do sistema
antigo ou do lote de 10/12 — passava batido: o pedido de retorno respondia "já
registrado na ficha" e não fazia nada, e o Atender também não. Sobrava
arrastar o cartão para "Concluído", e aí a **trava de concluir** (17/11)
cobrava o registro da carteira (pedido de Assinatura de CTPS concluído) e
recusava se houvesse pedido à contabilidade em aberto. A pessoa ficava na
obra com o ponto recusando, à espera da contabilidade.

**O que mudou:**
- Afastado sem registro **volta pelo pedido de retorno** (na entrada do
  pedido, no Atender e na virada do dia), como o afastado com registro
  (`afastamentos.voltar_sem_registro`).
- **Arrastar de "Afastado" para "Concluído" não passa mais pela trava de
  concluir.** O cadastro já estava concluído antes do afastamento; voltar
  não é concluir de novo.
- (Substituído no mesmo dia pela entrada "(3)": a volta vai sempre para
  "Concluído".) As duas etapas **liberam o ponto**. O pedido de retorno continua
  na fila para o DP comunicar à contabilidade e cobrar a resposta.

**O que continua travando, de propósito:** o **ASO de retorno** de quem tem
afastamento registrado de 30 dias ou mais (decisão dele de 18/11). Não é a
contabilidade: é o exame que a lei exige antes de voltar. Para o afastado sem
registro não há exame a conferir, porque não se sabe o tipo nem a duração.

**Testado:** 5 casos novos em `tests/test_retorno_pelo_pedido_banco.py`
(banco de verdade) e a suíte da área, RC=0.

**A segunda metade, no mesmo dia** — ele: *"quando a contabilidade der o ok,
ele vai automaticamente para concluído? A SDP ela é concluída
automaticamente?"* A SDP **já fechava** sozinha (vira Atendida quando o pedido
à contabilidade é concluído, `contabil_processo.fechar_pelo_pedido`). O
cadastro **não**: os modelos "Afastamento" e "Retorno de afastamento" não
movem etapa, e a pessoa ficava para sempre em "Na contabilidade", ocupando a
fila do DP. Agora, ao concluir um desses pedidos, quem está ATIVO, em "Na
contabilidade", sem afastamento em curso e sem outro pedido aberto vai para
**"Concluído"** (`contabilidade.concluir`). Outro pedido aberto (a assinatura
da carteira, por exemplo) segura — quem fecha é ele. Mais 3 casos no mesmo
arquivo de teste.

**Arquivos compartilhados mexidos:** nenhum (`pessoas.py`, `afastamentos.py`,
`pessoal_solicitacoes.py`). **Sem migração de banco.**

---
### 16/12/2026 — O vigia já entra configurado no ponto, ao atender a admissão

**A pergunta dele:** *"quando uma pessoa é cadastrada como vigia, a escala dele
já entra automático ou não? (…) ele está entrando como produção?"* **Estava.**
Gente nova nasce sem escala própria e o ponto a julga pela escala padrão
(produção, semanal): a noite do plantão virava hora extra e a folga do 12x36
virava falta, até alguém lembrar de mexer na tela do ponto.

**A decisão dele:** *"o DP, por obrigatoriedade, ele vai selecionar a escala, o
padrão de batidas e se tem ronda (…) escala sugerida a 2x36 [12x36], padrão de 2
batidas e noturno e ronda sim. Já fica pré-marcado (…) na hora que ele atender,
já atende, já configurado."*

**O que ficou:**
- Na janela "Atender" de uma **Admissão de Colaborador** cujo cargo é vigia
  (qualquer cargo com "VIGIA" no nome), aparecem três campos obrigatórios, já
  marcados: **escala** (a 12x36 ativa cuja entrada é a partir das 17h; se não
  houver, a primeira 12x36), **padrão de batidas** (2 batidas, vigia da noite) e
  **faz ronda** (sim). Trocando o cargo na própria janela, os campos somem ou
  aparecem.
- Ao atender, o sistema grava no ponto, **na mesma transação**: a escala a
  partir da data de início, o padrão de batidas e a ronda. Usa as funções do
  próprio ponto, não uma cópia. Falhou o ponto → o atendimento é recusado com o
  motivo (é obrigatório).
- Fica na trilha da ficha: "Ponto configurado (vigia)", com o que foi gravado.
- **O ciclo do 12x36 (dias pares ou ímpares) não se pergunta**: o ponto descobre
  pelas batidas, como já fazia na tela de escalas.
- Readmissão de vigia pela admissão também reconfigura o ponto.
- Quem não é vigia: nada muda, segue na escala padrão.

**Interpretação registrada:** "2x36" foi lido como **12x36** (a escala de vigia
que o ponto tem). Se houver de fato uma escala diferente, ela aparece na lista e
o DP escolhe.

**Custo:** uma consulta a mais ao abrir o pedido (a lista de escalas) e três
escritas no ponto ao atender — só quando o cargo é vigia.

**Arquivos:** `core/vigia_no_ponto.py` (novo), `core/pessoal_solicitacoes.py`,
`core/cadastros/pessoas.py` (rótulo do evento), `templates/erp_dp_solicitacoes.html`,
`tests/test_vigia_no_ponto_banco.py`. **Nenhum arquivo compartilhado, sem
migração.** O código do ponto não foi alterado — só chamado.

**Os vigias que já estavam no ponto** (pedido dele no mesmo dia): em Ponto ›
Configuração › Escalas, filtrar Funções = vigia, marcar todos e aplicar. A janela
de confirmação do lote passou a levar também o padrão de batidas e a ronda, já
marcados como na admissão. Registrado no `app/apps/ponto/HISTORICO.md`.

---
### 14/12/2026 — Prestador achado em "Desligado": a trilha escondia, a readmissão travava

**O que o DP relatou:** um prestador (RPA, pintor, admitido em 23/11) apareceu
em "Desligado" sem ninguém saber como, e sem nada no histórico da ficha. O DP o
trouxe de volta; o pedido de readmissão então recusava com *"ainda está com
vínculo aberto desde 23/11. Desligue antes de readmitir"*. E a janela de
atender pedia **convenção e salário** de um prestador, que é pago por diária
ou valor do mês (o que explica a "alteração" de 09/12 com convenção 2 e
salário 2.406,80 no cadastro dele).

**O que estava errado — três coisas:**
1. **A trilha da ficha mostrava só três tipos de evento** (criado, alterado,
   lido de documento). Mudança de etapa, desligamento pela data, desligamento
   no lugar de exclusão (quando a pessoa tem batida), readmissão, afastamento:
   tudo GRAVADO e nada VISÍVEL. Agora a trilha mostra todos, em português
   (`pessoas.alteracoes_do_cadastro`, `ROTULO_DO_EVENTO`).
2. **Dois caminhos desligavam sem fechar o vínculo**: a virada do dia pela
   data de saída (`desligamentos_do_dia`) e a exclusão recusada por haver
   batida de ponto. Os dois passaram a fechar o vínculo na mesma data. E a
   readmissão ficou tolerante ao estado incoerente que já existe:
   - cadastro em Desligado com vínculo aberto → fecha o vínculo (na data de
     saída do cadastro, ou na véspera da readmissão) e segue, com registro;
   - pessoa já ATIVA que voltou de Desligado pelo quadro → não abre segundo
     vínculo: o que o pedido trouxe atualiza o cadastro, e a trilha diz;
   - pessoa ativa que nunca saiu → continua recusado (readmitir é engano).
3. **Prestador na janela de atender** (admissão e readmissão): sai convenção e
   salário, entra o valor da diária ou do mês que a obra informou. O servidor
   também não grava mais convenção/salário em prestador readmitido.

**O que NÃO se sabe:** como o pintor foi para Desligado. Não há acesso ao banco
de produção daqui. Com a publicação, a trilha da ficha dele passa a mostrar o
evento — a resposta estará lá. Suspeitas pelo código: a exclusão de um
cadastro com batida de ponto (o cadastro dele nasceu "pelo sistema" em 08/12,
cara de importação) ou o quadro de etapas.

**Testado:** `test_cadastro_de_pessoas.py` (3 casos novos, um reescrito) e a
ficha aberta no navegador com a trilha completa.

**Arquivos compartilhados mexidos:** nenhum (`pessoas.py`, telas do DP e de
colaboradores, `desligamentos_do_dia.py`). **Sem migração de banco.**

---
### 11/12/2026 — O retorno de afastamento vale quando o pedido entra

**O que o DP relatou:** um retorno do INSS. *"Eu já fiz o processo no portal.
Só que eu acho que ele já deveria voltar o card do rapaz pra concluído e
liberar o ponto dele — ele voltou hoje."*

**Por que não liberava (lido no código, não no banco de produção):** o pedido
de retorno só registrava a volta quando alguém do DP clicava em **Atender** na
fila. Até lá a pessoa continuava AFASTADA, e o ponto recusa quem está
afastado. E havia uma segunda trava: afastamento de 30 dias ou mais (o do INSS
sempre) exige o **ASO de retorno** na ficha, e o formulário do portal **não
tinha onde anexar o exame**. Então, mesmo atendendo, o DP batia na trava se o
ASO não tivesse sido jogado antes na aba Arquivos.

**O que mudou:**
- O pedido de retorno (portal ou tela do DP) **registra a volta assim que
  entra**, com as mesmas travas de sempre (`pessoal_solicitacoes.efetivar_retorno`).
  O pedido continua na fila: o Atender ainda confere o exame e comunica a
  contabilidade. A diferença é que a pessoa já está trabalhando.
- O portal ganhou o campo **"ASO de retorno ao trabalho"** no pedido de retorno.
  Com ele, a volta vale na hora; o recado depois de enviar diz se o ponto
  liberou ou o que o segura.
- Travada, a volta **não some**: o motivo fica gravado no pedido e a fila
  mostra em vermelho *"voltou, mas o ponto está travado"* (`dp_alertas`).
- **A virada do dia** (primeira requisição do ERP no dia) cumpre as voltas
  marcadas para o futuro e destrava as que estavam presas quando o ASO chegou
  à ficha depois (`retornos_do_dia`, chamado por `desligamentos_do_dia`).
- Volta registrada por qualquer porta apaga o alerta dos pedidos de retorno
  da pessoa (`afastamentos.retornar`).

**Decisão que ficou com ele:** para onde a pessoa vai depois da volta. A
regra de 18/11 continua: sem pedido à contabilidade em aberto vai para
**Concluído**; com pedido em aberto (o próprio comunicado do afastamento, se a
contabilidade não respondeu) vai para **Na contabilidade**. O ponto libera nos
dois casos. Ele esperava "Concluído"; não foi mudado sem perguntar.
**Respondido em 12/12/2026: manter como está** — com pedido aberto à
contabilidade, a pessoa fica em "Na contabilidade".

**O caso de produção** (o rapaz do INSS): o conserto só age em pedido novo, ou
na virada do dia para pedido ainda aberto. Hoje, até publicar, o caminho é o
DP jogar o ASO na aba Arquivos da ficha e clicar em Atender na fila.

**Testado:** `tests/test_retorno_pelo_pedido_banco.py` (7 casos, banco de
verdade) e o portal aberto no navegador: sem ASO, recado de "ponto continua
travado"; com ASO, "já pode bater ponto", situação ATIVO.

**Arquivos compartilhados mexidos:** `routes.py` (as duas rotas que abrem
pedido chamam a volta). **Sem migração de banco.**

---
### 10/12/2026 (7) — Solicitações: a fila virou uma tela só, com os alertas na linha

Ele: *"essa tela está quebrada em duas (…) a gente está meio que repetindo as
informações (…) precisa visualmente enxergar o que é que está crítico, o que é
urgente, o que precisa de uma ação humana."*

- O quadro azul "desligamentos em andamento" **saiu** de cima. A coluna
  "Checklist" virou **"Andamento e alertas"**: passos cumpridos, o próximo, e
  etiquetas (vermelho crítico, âmbar atenção, ✋ precisa de alguém). A linha
  crítica ganha uma faixa vermelha à esquerda, e os abertos vêm do mais grave
  para o menos grave.
- Dois cartões novos que filtram: **Críticos** e **Precisam de alguém**.
- A regra mora em `core/dp_alertas.py` (vale para todo processo, não só
  desligamento): prazo legal da rescisão (10 dias do último dia, CLT 477 §6),
  e-mail à contabilidade que não saiu, contabilidade sem retorno (cobrada 2x
  = crítico; o agente parou de cobrar = "é hora de ligar"), retorno divergente,
  documento que voltou e precisa ser validado, continuidade de prestador,
  obra atrasada com a rescisão assinada, pedido parado há mais de 3/7 dias.
- O quadro das **readmissões esquecidas ficou em cima**: não é pedido em
  andamento, é gente que o ponto vai recusar amanhã.
- ⚠️ Não detecta e-mail que SAI e volta (endereço errado): só falha no envio.
- Custo: os passos de cada pedido em andamento (3 a 6 idas ao banco cada —
  antes só os desligamentos pagavam isso, agora todos os processos) + uma
  consulta para os e-mails da fila inteira. O quadro antigo saiu, e com ele a
  segunda leitura dos desligamentos.

### 10/12/2026 (10) — Juntar cargos repetidos

Ele: *"tem servente, servente de obra e servente de obras. Era para ter só um.
Não sei porquê."*

**Por que repetiu:** os caminhos que criam cargo comparavam o nome de jeitos
diferentes — a importação ignorava acento; o cadastro rápido
(`/erp/api/funcoes`) e a junção de função com cargo (migração 105) só caixa e
espaço; e nenhum sabe que "obra" e "obras" são a mesma coisa.

**O que foi feito:** Configurações › Cargos › **"Juntar cargos repetidos"**
(`core/cadastros/cargos_juntar.py`, ação `configurar`). Mostra os grupos
parecidos (sem acento, sem "de/da/do", sem plural, sem "obra/obras/civil"),
com pessoas ativas e total por cargo; em cada grupo, marca-se o que FICA e os
que se juntam. Passam para o que fica: cadastro das pessoas, histórico de
vínculos, alterações de cargo, pisos por convenção (se o que fica já tem a
convenção, o do que sai é desativado) e os cargos guardados nos pedidos do DP.
Os que saem ficam **inativos, não apagados**; a trilha guarda quem foi movido.
Há também "outro caso" — juntar dois cargos que o sistema não achou parecidos.

O cadastro rápido de cargo passou a comparar sem acento, como a importação.
⚠️ Não desfaz sozinho: desfazer é à mão, pela trilha (`CARGOS_JUNTADOS`).

### 10/12/2026 (9) — O e-mail do desligamento em duas etapas

Ele: *"está gerando uma confusão (…) esse e-mail está informando a
contabilidade que aquela pessoa entrou de aviso prévio (…) ela tem que fazer o
registro da demissão futura, e no momento oportuno retorne a documentação
rescisória (…) quando estiver chegando próximo à data de saída, aí a gente vai
informar das faltas e cobrar a documentação rescisória (…) o agente pode fazer
esse levantamento das faltas (…) o DP vai confirmar e enviar."*

**Como ficou:**

| Quando o pedido sai | O que vai |
|---|---|
| último dia a **mais de 7 dias** | 1º e-mail: "Aviso prévio — registrar o desligamento futuro". Diz que a documentação AINDA NÃO é para mandar, e a data limite. Sem faltas. |
| a 7 dias do último dia | o passo novo **"Faltas confirmadas e documentação rescisória pedida"** abre; a fila mostra "✋ confirmar faltas e pedir a rescisão". O DP aperta, o agente levanta as faltas no ponto (mesma conta do atendimento), o DP confirma ou corrige, e sai o 2º e-mail (`DESLIGAMENTO_FALTAS`) com as faltas e o pedido da documentação até a data limite |
| último dia a **7 dias ou menos** (indenizado, saída imediata) | um e-mail só, como antes, com as faltas e a data limite |

- **Data limite = o último dia trabalhado** (ou a saída, sem ele). Se já
  passou, 2 dias úteis a partir do envio. É o prazo do pedido — a cobrança
  não começa antes dele.
- **O agente não cobra a rescisão enquanto as faltas não foram** (a vez é
  nossa); quem é avisado é o DP, pelo alerta. Mandadas as faltas, cobra.
- **Cobrança de 1 em 1 dia útil** (era de 3 em 3): depois do último dia a
  empresa tem 10 dias para pagar.
- Se o último dia chega e as faltas não foram, o alerta fica vermelho.
- O DP pode pedir antes da hora ("pedir agora…"), para quem sai antes.
- Pedidos já enviados antes disto continuam como estavam (o passo novo aparece
  como cumprido, "pedida junto").
- O passo "Rescisão pedida à contabilidade" virou "Desligamento comunicado à
  contabilidade".

⚠️ Escolhas que são dele e podem mudar: a janela de **7 dias** e as faltas
contadas **até a véspera** do envio (os dias depois dele não entram; se houver
falta na última semana, vai na observação ou num e-mail à parte).

### 10/12/2026 (8) — Assinar carteira de prestador: "não tem vínculo aberto"

SDP-000105. A pessoa era prestador ativo, mas veio pela importação e nunca
ganhou a linha do vínculo no histórico — a troca recusava com "use a
readmissão", para quem nunca saiu. Agora o vínculo de antes nasce a partir do
cadastro (mesma solução que "continua como prestador" já usava). Quem está
desligado de verdade continua indo à readmissão, com a data na mensagem.

### 10/12/2026 (6) — Desligamento: a SP da rescisão/multa não gravava

Ele: *"a gente informa [o número da SP], aí tem o botão Ligar (…) mas ele não
está gravando a informação e a gente não está conseguindo finalizar."*
Três causas, três consertos (`core/desligamento_processo.py`,
`erp_dp_solicitacoes.html`):

1. **O número.** O ERP guarda `000123`; quem digitava `123` ou `SP 123` levava
   "não achei". Agora a busca compara os dígitos sem os zeros da frente.
2. **A SP de fora.** Enquanto o financeiro roda no Pipefy/Omie, a SP pode não
   existir no ERP — e a recusa era um beco sem saída. Agora a tela pergunta
   ("foi lançada fora? o pagamento foi conferido?") e, confirmado, grava o
   número e dá o passo por cumprido, marcado "lançada fora do ERP".
3. **O erro invisível.** O recado aparecia no alto da janela, fora da vista de
   quem estava rolado até os passos. Agora a janela rola até ele.

Mais: o botão virou **"Gravar"**, e o passo com SP do ERP ainda não paga ganhou
"já foi paga (conferido por fora)…", com motivo obrigatório — antes ele só
fechava quando o título do ERP ficasse PAGO.

⚠️ Risco aceito: a SP "de fora" é palavra de quem gravou; o sistema não confere
o pagamento. Quando o financeiro estiver todo no ERP, essa porta deve sair.

### 10/12/2026 (5) — Seguro: a ordem da obra para quem não bateu ponto no mês

Ele: *"foi cadastrado numa obra, mas passou a bater em outra (…) deixou de bater ponto. A obra que é para ele se manter seria essa, a última obra que ele vinha batendo. Se não tiver nem essa, vai para a obra de cadastro. E se não tiver obra de cadastro, aí a gente coloca manual. Ou ajusta no cadastro."*

A ordem agora é: **1)** a obra de mais dias no ponto no mês da competência; **2)** a ÚLTIMA obra em que vinha batendo (régua: os 30 dias que terminam na última batida até o fim da competência; empate, a mais recente); **3)** a obra do cadastro; **4)** a definida à mão — só para quem não tem nenhuma das anteriores. Sem nenhuma: vermelho "sem obra — defina ou acerte o cadastro".

Consequências: o alarme "a definir" encolhe para quem não tem obra NENHUMA; o seletor de obra só aparece para MANUAL/sem obra (os outros acertam no cadastro, clicando no nome); quem já tinha obra definida à mão E tem obra no cadastro passa a ir pelo cadastro, com o aviso "tinha obra definida à mão; agora vale esta". Números novos: "Sem ponto · última obra", "Sem ponto · pelo cadastro", "Sem obra · a definir" (e "Sem obra · à mão" só se houver). Nesta leva saiu também "Desativar" desmarcado — desfeito logo depois (ver (4)).

**PDF do seguro (mesmo dia)**: ele reclamou que obra e admissão se invadiam e que não dava para ver a troca de projeto. Larguras refeitas (somam a página), texto que não cabe ganha letra menor (até 6,5) e só então é cortado com "...", e cada projeto abre com uma faixa azul-escura com nome e vidas, repetida com "(continuação)" quando vira a página; linhas zebradas; resumo em tabela.

Obs.: a "obra atual" (`core/obra_atual.py`, últimos 15 dias até HOJE) não é usada aqui de propósito — a régua do seguro é presa à competência, para o relatório de um mês passado não mudar com batidas de depois.

## 10/12/2026 (4) — Etapa "Desativar" e "Etapa em lote" (Configurações)

**Etapa nova "Desativar"**, logo depois de Concluído. Ele: *"a gente corriqueiramente identifica colaboradores que deixaram de trabalhar (…) não foi solicitado desligamento, eles simplesmente sumiram."* É a fila de quem precisa ser desligado. A situação continua ATIVO (o desligamento ainda não aconteceu — o ponto continua aceitando a pessoa). Sai para Desligado ou de volta a Concluído. Não precisou de migração: a coluna `etapa` é texto livre, sem trava no banco.

No **seguro de vida** ela tem destaque próprio em laranja (o afastado é roxo): selo "DESATIVAR", linha laranja-clara, número "Desativar" no topo (clicável, filtra). Como o afastado, não entra no alarme vermelho "a definir obra". Começa MARCADA, como o afastado. ⚠️ Houve um vai-e-volta: o "deixa o desativar desmarcado no seguro, não!" dele foi lido como pedido para desmarcar e foi publicado assim; ele corrigiu: *"os desativados têm carteira assinada, mas deixaram de trabalhar (…) ainda estão com vínculo com a empresa, então a gente precisa deixar ele marcado."* Lição: frase com "não!" no fim é ambígua — perguntar.

**Etapa em lote** — Configurações › Etapa em lote (`core/cadastros/etapa_em_lote.py`, rota `/erp/api/config/etapa-em-lote`, ação `configurar`). Ele: *"desligar dezenas de colaboradores. Desligar, que eu digo, é só mudar a fase. Só que sem processo (…) colar o CPF das pessoas e designar a fase."* Cola os CPFs (com ou sem pontuação; CPF que perdeu o zero na planilha é completado), escolhe a etapa, vê a PRÉVIA (vão mudar / já estão / não mudam / CPF não encontrado / não parece CPF) e só então aplica, com motivo obrigatório. Cada mudança passa por `mover_etapa` com `sem_travas=True` (parâmetro novo: pula a trava de Concluir e a do afastamento) e fica no histórico da pessoa com "Mudança em lote por <nome>: <motivo>".
  · **Não faz o processo**: Desligado por aqui não manda aviso, não pede nada à contabilidade e NÃO grava data de saída.
  · **Afastado fica de fora** da lista (precisa do tipo e da data); quem tem afastamento em curso não sai dele em lote para etapa ativa — só para Desligado ou Cancelado.
  · **Afastado entrou no lote no mesmo dia** (ele: *"pessoas afastadas (…) do sistema antigo, preciso só colocar em afastado. Também em lote"*): vai SEM registro de afastamento (sem tipo, sem data); a volta dessas pessoas é mover de novo (quadro ou lote), porque não há afastamento em curso para "Registrar o retorno". Afastamento novo continua pela ficha.
  · Teto de 500 CPFs por vez. Custo: uma consulta para achar todos e uma para os afastamentos; uma gravação por pessoa mudada.

## 10/12/2026 (3) — Seguro: a lista se refaz ao salvar o cadastro; janela mais larga

O dono marcou "Seguro de vida: Não", salvou o cadastro aberto por cima da lista, e a pessoa continuou lá: a lista não se refazia. Agora ela se refaz sozinha quando o cadastro grava ou quando a janela dele fecha (só se for a prévia, não um salvo aberto). A janela do seguro passou de largura fixa para até 1400 px, porque cortava a coluna Saída.

No mesmo dia, a pedido dele: cada projeto recolhe e expande (com "expandir todos / recolher todos"; a escolha sobrevive quando a lista se refaz), e no fim aparece, em cinza, quem ficou fora por "Seguro de vida: Não" — com o nome clicável, para desfazer engano.

Ainda em 10/12, três pedidos: (1) **escolher a obra "travava"** — cada escolha refazia a lista inteira ("carregando…" e a tela voltando ao topo); agora a rota da obra devolve só a linha daquela pessoa (`seguro_vida.uma_pessoa`) e a tela a muda de grupo no lugar, sem perder a rolagem; (2) **coluna Etapa** na tela (não vai para o Excel/PDF da seguradora — decisão minha, ela não precisa disso; se quiser, entra); (3) **Afastado em destaque**: selo roxo, número próprio, e afastado sem ponto NÃO entra no alarme vermelho "a definir" (ficar sem ponto é o esperado; continua pela obra do cadastro, com a escolha à mão disponível).

Depois de publicado, ele pediu a **etapa também no Excel** (coluna "Etapa" no fim de cada aba de projeto; o PDF ficou como estava). Os 4 testes com data vencida do Análise de SPs foram avisados ao chat daquela área.

E o **tipo de contrato ao lado do nome** (selo azul: o tipo do prestador — PJ, Autônomo (RPA)… —, ou "CTPS"/"Prestador de Serviço" quando não há tipo). Só na tela.

**Números que filtram** (ele: "muitas pessoas sem obra (…) muita gente que precisa ser desligada. Preciso filtrar somente eles — clicar no KPI e a tela filtrar"): cada número do topo do seguro mostra só as pessoas dele; clicar de novo ou em "Exibidos" volta a todos. O filtro só esconde linhas — a seleção, o salvar e o arquivo continuam valendo para a lista inteira.

**Quem some do seguro virou regra do servidor** (ele: *"quem é que não é para aparecer? Pessoas desligadas, pessoas canceladas e as que a gente cadastrou como não no benefício de seguro. (…) Os demais têm que aparecer"* — e o afastado entra). Antes a tela ignorava a Situação de propósito (regra da competência: quem saiu no meio do mês entrava); agora `seguro_vida.montar` tira quem tem situação ou etapa DESLIGADO e etapa CANCELADO, e a tela diz quantos saíram por isso. ⚠️ Consequência: quem trabalhou parte do mês e já foi desligado não vai no arquivo daquele mês — decisão dele. O filtro "Só ativos" da tela continua sem efeito no seguro (ele tiraria o afastado). E a coluna **Empresa** (de registro) entrou na tela.

## 10/12/2026 (2) — "Seguro de vida?" no cadastro da pessoa

**Publicado em 10/12/2026, às 07h55**, com a **migração 144**.

Ele: *"preciso que dentro do cadastro do funcionário exista um campo que pergunte Seguro de Vida? Daí eu
possa colocar Não e essa pessoa não aparecer na lista de seguro. Todo cadastro poderia registrar com
Sim."*

- Coluna `colaboradores.seguro_vida` (padrão **Sim** para todos). No formulário do cadastro, bloco de
  auxílios: **"Seguro de vida?"**. O "—" da caixinha não mexe no que está gravado.
- **Fora do modelo `Colaborador` do ORM, de propósito:** o código sobe antes de o botão ser apertado, e
  coluna no modelo sem a coluna no banco derrubaria as telas do Pessoal nesse intervalo. A coluna é lida e
  gravada por SQL direto (`pessoas.tem_seguro_vida` e `gravar_seguro_vida`, com registro no histórico da
  pessoa). Sem a migração, vale Sim para todos.
- No relatório, quem está com **Não** não entra. Um número no alto, **"Fora · Seguro de vida: Não"**,
  mostra quantos e, ao passar o mouse, quem.
- Teste: `test_seguro_de_vida_nao_no_cadastro_tira_da_lista`.

### 10/12/2026 — Seguro de vida: saída e quem já saiu, nome abre o cadastro, números de diagnóstico, salvar a tela

**Publicado em 09/12/2026, às 23h40**, com a **migração 143** (o dono aperta "Aplicar atualizações do banco"). Na suíte, só as 4 falhas do Análise de SPs que já falham na `main` (data fixa vencida no teste da ciência de NF-e, área do Análise de SPs).

Ele, usando a primeira versão: a data de demissão e alerta para quem já saiu (começando desmarcado);
clicar no nome e abrir o cadastro (com o ponto); números no alto para diagnóstico; *"tem muita gente
aparecendo sem ponto"*; e *"salvar a tela (…) iniciar um trabalho de seleção (…) depois precisar voltar ou
algum dia abrir a competência e entender o que foi informado e gerado na época."*

- **Saída:** coluna "Saída" com a data. Quem **já saiu** (saída antes de hoje) tem linha avermelhada,
  "⚠️ já saiu", e **começa desmarcado**; ele marca se deve entrar.
- **Nome** abre o modal da pessoa (cadastro, ponto…), por cima da janela do seguro.
- **Números:** exibidos, selecionados, fora, com ponto, sem ponto (à mão / a definir), sem projeto, já
  saíram. Atualizam a cada caixinha.
- **"Sem ponto" diz o porquê:** PJ/pró-labore (não batem por regra, 16/11), obra que não bate (ESCRUSSAS),
  "última batida em …" ou "nunca bateu ponto no sistema". A causa provável do "muita gente sem ponto" é
  essa (PJ, pró-labore, quem nunca usou o ponto). Não deu para medir na produção daqui; o motivo na tela é
  o diagnóstico.
- **Salvar (migração 143, `seguro_vida_salvos`):**
  - **💾 Salvar seleção** grava um RASCUNHO: a lista e os desmarcados. Reaberto, remonta com os dados de
    hoje.
  - **Gerar Excel/PDF** registra um GERADO com o **retrato** do que saiu, congelado. Reaberto, mostra a
    época e baixa o mesmo arquivo de novo.
  - Os dois aparecem em "Salvos desta competência", com quem e quando (hora de Fortaleza).
- Rotas: `POST /erp/api/dp/seguro-vida/salvos`, `GET /erp/api/dp/seguro-vida/salvos/<id>`
  (`?formato=` baixa o gerado). Teste: `test_saida_motivo_sem_ponto_e_salvar_a_tela`.

### 09/12/2026 (3) — Seguro de vida: a obra é a do PONTO; quem não bate ponto tem a obra definida à mão e gravada

**Publicado em 09/12/2026, às 10h.** Com a **migração 141** (o dono aperta "Aplicar atualizações do banco"). Na mesma leva: a competência em MM/AAAA (lista de meses).

Ele: *"a lista do seguro precisa se basear na obra do ponto, e não na do cadastro"* e *"as pessoas
que não baterem ponto precisam ter destaque pra então podermos definir em qual obra elas entram e
precisa ainda fazer de uma forma que essa informação fique gravada pro mês seguinte. São pessoas com
menos rotatividade. Precisa definir manual, mas precisa acompanhar."*

- **A obra do seguro, em ordem:**
  1. a do **ponto** no mês da competência (a obra com mais dias batidos; empate, a mais recente);
  2. se não bateu ponto, a **definida à mão** (tabela `seguro_obra_definida`, **migração 141**), que
     vale de um mês para o outro até alguém trocar;
  3. sem nenhuma das duas, a do **cadastro**, com destaque vermelho "sem ponto no mês — defina a obra".
- Na janela, um aviso no alto diz quantos não bateram ponto e quantos ainda estão sem obra definida. Cada
  um tem uma caixinha de obra; escolher grava (com quem e quando), e a pessoa muda de projeto na hora.
  Quem bateu ponto e tinha definição à mão segue o ponto, e a tela avisa.
- Rota `POST /erp/api/dp/seguro-vida/obra` (`editar_colaboradores`, alcance da pessoa). Testes:
  `test_seguro_vida_banco` (manual e mês seguinte) e `test_seguro_vida_ponto_banco` (a obra do ponto).
- ⚠️ **Migração 141**: apertar "Aplicar atualizações do banco" ao publicar. Sem ela o relatório funciona,
  mas não grava a escolha, e a tela diz isso.

### 09/12/2026 (2) — O texto do "Mensal" passa a dizer a conta que é feita

Ele: *"em relação à regra do menos 3, mantenha."* A dica embaixo da categoria dizia "o valor vezes os
dias do mês (30 ou 31)", mas o Análise de SPs paga **dias do mês menos 3** na alimentação e trata o
"Mensal" do **transporte** como valor do mês, sem multiplicar (decisão dele de 03/10/2026). As duas
dicas foram corrigidas; o cálculo não mudou. A pendência do e-mail de rescisão cancelado foi
**encerrada por ele** ("ignora").

### 09/12/2026 — Relatório do seguro de vida por projeto (e o filtro de Empresa em Colaboradores)

**Publicado em 09/12/2026.** Sem migração. Sem admissão (prestador), vale a data de início (pedido dele no mesmo dia).

Ele: *"preciso gerar um relatório para seguro de vida dos colaboradores separado (…) por projeto (…)
para efeito de apropriação financeira e pagamento correto (…) visualizar isso em tela antes de gerar (…)
a partir das filtragens eu poderia eliminar alguém."* Cada projeto vai à seguradora e vira um boleto. A
prévia (imagens de como ficaria) foi aprovada por ele antes da construção: *"CONSTRUA"*.

- **Onde:** Pessoal › Colaboradores, botão **"🛡️ Seguro de vida…"** ao lado do Excel/PDF. Filtro novo
  **Empresa** na barra lateral (nenhuma marcada = todas), que vale também para a lista.
- **Quem entra (regra dele):** a competência é o **mês anterior**, trocável na janela. Entra quem esteve
  contratado em algum dia do mês: início até o último dia, sem saída antes do primeiro. Quem saiu no meio
  do mês entra, com "(saiu em …)". Os filtros da tela valem (empresa, obra, cargo, vínculo, convenção,
  pagamento, busca), **menos situação e etapa**, que a regra da competência substitui.
- **Projeto:** o da obra de cadastro **no mês da competência** (a obra do mês, `colaborador_obra_mes`,
  quando já calculada; senão a de hoje). Obra sem projeto cai no grupo **"Sem projeto"**, com as obras
  listadas para ele associar.
- **Colunas:** nome, CPF, nascimento, função, obra, admissão. Sem valor e sem conta de pagamento (ele:
  não precisa).
- **Conferência:** uma janela agrupada por projeto, com uma caixinha por pessoa (desmarcar tira) e a conta
  de vidas e o resumo se ajustando na hora. **Excel:** aba de resumo e uma aba por projeto. **PDF:** uma
  seção por projeto, cada uma em página nova, mais o resumo.
- Código: `core/seguro_vida.py`, rota `POST /erp/api/dp/seguro-vida` (`ver_pessoal`, alcance pelas obras
  do Pessoal). Custo: duas consultas ao banco, nada de internet.
- Teste: `tests/test_seguro_vida_banco.py`. Perguntas em `PERGUNTAS.md`. Sem migração. Arquivo
  compartilhado: `routes.py`.

### 08/12/2026 — O que o cadastro já tem aparece preenchido e se edita (e o "já está no cadastro" que travava)

**Publicado em 08/12/2026, às 17h40.** Sem migração.

Ele: *"está dizendo que já tem no cadastro, empresa para registro, mas ao mesmo tempo critica (…) era
para aparecer e eu poder mudar (…) isso vale para os outros dados também. Ele vai puxar o que está no
cadastro, mas a gente precisa exibir em tela e permitir a edição."*

- **O defeito:** a tela escondia o campo ("✓ já está no cadastro — não precisa digitar") e o mandava
  **vazio**. O servidor completava com o cadastro só o campo que **não vinha** (`setdefault`), e o que vinha
  em branco era recusado por "Falta preencher: Empresa para registro". Agora vazio também é completado
  (`abrir`).
- **A tela não esconde mais nada.** Escolhida a pessoa (pela busca, pelo nome ou pelo CPF na readmissão),
  os valores do cadastro vêm para os campos com "✓ veio do cadastro — confira; se mudou, corrija aqui". O
  que se digitar ou o documento ler vale mais que o cadastro, e atualiza o cadastro no atendimento.
- ⚠️ **Muda a decisão de 19/11** ("dado pessoal desce só como 'tem'"), e de forma estreita:
  - os valores (RG, mãe, endereço) descem só da pessoa **escolhida**, por uma consulta própria
    (`portal.valores_do_cadastro`, rota `/erp/portal/api/cadastro-da-pessoa`);
  - essa consulta exige a mesma régua do envio (alcançar a pessoa); na readmissão, só de quem está
    desligado;
  - a **busca** continua mandando só a marca, então procurar um nome não traz o RG de ninguém.
- Readmissão: a empresa e a função do cadastro antigo também vêm, como sugestão editável.
- Testes: `test_o_que_o_cadastro_tem_aparece_e_o_campo_vazio_nao_trava`,
  `test_os_valores_do_cadastro_so_descem_de_quem_se_alcanca`. Sem migração.

### 04/12/2026 (3) — A categoria "Mês" do auxílio virou "Valor Único Mensal"

**Publicado em 04/12/2026, às 17h.** Sem migração.

Ele: *"ela gera confusão, porque a gente tem a outra que é mensal (…) Valor Único Mensal."* Também pediu
a mudança "na base de dados de todos os que estejam com a informação Mês".

- O banco guarda o **código** `MES`, não a palavra "Mês". Por isso trocar o nome (rótulos da tela e a
  palavra que vai à folha, em `cadastros/pessoas.py`) já faz **todas** as fichas que tinham "Mês"
  aparecerem como "Valor Único Mensal". Não houve regravação nem migração, e o resultado para ele é o
  mesmo que regravar.
- Vale para a alimentação e para o transporte (os dois tinham "Mês"). Os importadores (planilha,
  Pipefy) aceitam os dois nomes.
- **Análise de SPs** ajustado aqui mesmo, com a decisão dele de "encaminhar direto": o cálculo reconhece
  as duas palavras. Registrado em `analisesps/HISTORICO.md`, com a divergência da conta do "Mensal"
  achada de passagem.

### 04/12/2026 (2) — Desligamento sem trabalhar o aviso: a obra informa o último dia trabalhado

**Publicado em 04/12/2026, às 17h.** Sem migração.

Ele: *"o problema é quando não se vai trabalhar o aviso ou quando o aviso é indenizado (…) impacta no
último dia trabalhado. Consequentemente, impacta em alimentação e transporte (…) a pessoa está
encerrando as atividades naquele dia que está sendo avisada."*

**O que já estava certo:** a conta do DP (`dp_analise.sugestoes_do_desligamento`) põe o último dia no
dia do aviso no indenizado e no pedido com saída imediata. O ponto para pelo último dia trabalhado desde
30/11 (`LEAST(demissao, ultimo_dia)`). O auxílio de alimentação e transporte do Análise de SPs também
usa o último dia, não a data de saída.

**O buraco:** o sistema **supunha** que a pessoa trabalhava o dia do aviso. Quem é avisado de manhã e
vai embora não trabalha, e só a obra sabe disso. O dia a mais vira ponto cobrado e auxílio pago.

- Pergunta nova da obra: **"Último dia em que trabalhou (ou vai trabalhar) na obra"** (`trabalha_ate`).
  Aparece e é obrigatória no **aviso indenizado** e no **pedido de demissão com saída imediata**. Some no
  pedido em que a pessoa trabalha os 30 dias, no aviso trabalhado e no fim de experiência.
- A janela de atendimento do DP já vem com esse dia no "último dia trabalhado", e a explicação diz que
  foi a obra que informou. No pedido sem aviso, a data de saída é o mesmo dia. No indenizado, a saída
  continua sendo a projeção do aviso.
- A conferência do agente compara com o dia da obra, e avisa se a obra informar um dia **depois** do
  aviso.
- Testes: `test_sem_trabalhar_o_aviso_a_obra_diz_o_ultimo_dia_trabalhado`,
  `test_no_pedido_de_demissao_que_trabalha_o_aviso_a_pergunta_nao_e_exigida`. Sem migração.

### 04/12/2026 — "Assinar Carteira de Prestador" não montava o pedido à contabilidade

**Publicado em 04/12/2026, às 08h56.** Sem migração.

A operadora do DP, contado por ele: *"assinar carteira de prestador não tá criando o pedido à
contabilidade."* Reproduzido no teste: o atendimento registrava "o agente não montou o pedido à
contabilidade: falta no cadastro cargo, empresa de registro", e o botão "Montar" dava o mesmo erro.

Eram duas causas somadas:
1. **`pessoas.trocar_vinculo`** gravava empresa, cargo, convenção, obra e matrícula só no **vínculo
   novo** (o histórico), e o cadastro da pessoa ficava com os de antes. No prestador eles quase sempre
   estão vazios, e o pedido de Assinatura de CTPS lê o cadastro. Agora o que o vínculo novo diz passa a
   valer no cadastro. Vale para toda troca de vínculo.
2. **O pedido não perguntava** a empresa de registro nem a função, ao contrário da Admissão de
   Colaborador. Entraram `empresa_id` e `cargo_pleiteado_id`, obrigatórios, mas só perguntados quando o
   cadastro não tem (`ja_no_cadastro`). A função informada vira o cargo, se o DP não trocar ao atender.

- Teste: `test_assinar_carteira_de_prestador_monta_o_pedido_a_contabilidade`; dois testes antigos ganharam
  empresa e cargo. Sem migração. Arquivo compartilhado: `core/cadastros/pessoas.py`.
- ⚠️ Os pedidos já atendidos antes da correção continuam com o cadastro sem empresa e cargo. Para eles:
  preencher os dois na ficha da pessoa e clicar em "Montar o pedido à contabilidade" na SDP.

### 02/12/2026 (10) — Saiu o "Já trabalhou conosco?": quem já trabalhou aqui aparece nos próprios campos Nome e CPF

**Publicado em 03/12/2026, às 07h16** (depois da batida das 7h, como ele pediu). Sem migração.

Ele: *"pode tirar o 'Já trabalhou conosco?' (…) na parte do CPF, na hora de digitar o CPF também, aí ou o
nome, ele já relacionar as pessoas. Fica melhor (…) Vamos botar no campo normal."*

- O bloco à parte saiu da Admissão de Colaborador. A procura foi para os campos do próprio formulário
  (`ligarReadmissao`, no `erp_portal.html`):
  - com 3 letras no **Nome**, ou de 3 a 10 números no **CPF**, aparecem embaixo do campo as pessoas
    **desligadas** que batem, com o CPF inteiro para conferir;
  - tocar numa delas faz a admissão seguir como readmissão, igual a antes: o nome vira o do cadastro, o
    pedaço de CPF digitado sai, e os campos que o cadastro já tem somem com "já está no cadastro";
  - com o CPF inteiro continua valendo a crítica do CPF (ativo barra; desligado vira readmissão).
- O nome é **sugestão, nunca decisão**: homônimo existe, por isso a escolha é de quem preenche, com o CPF à
  vista. A regra de 15/11 ("o nome não é procurado") muda só nisso: o nome passa a sugerir, mas quem decide
  é a pessoa.
- Manual do portal atualizado. Sem mudança no servidor, sem migração.

### 02/12/2026 (9) — Portal: quem bateu ponto na obra nos últimos 30 dias também aparece para o administrativo dela

**Publicado em 02/12/2026**, junto com (7) e (8). Sem migração.

O caso: a pessoa bateu dois dias numa obra (23 e 24/11) e o resto do mês noutra. No dia 01/12 a obra de
cadastro mudou sozinha (`obra_do_mes`: a obra com mais dias no mês anterior), e o administrativo da primeira
obra não achava mais a pessoa no portal, embora ainda tivesse o que pedir sobre aqueles dias. A busca olhava
só a obra de cadastro. Decisão dele: *"pode fazer a 2 com 30 dias"*.

- `portal._da_obra_sql`: a pessoa é da obra pelo cadastro **ou** por ter batida válida nela nos últimos
  `DIAS_DE_PASSAGEM` = 30 dias. Vale na busca do pedido (`procurar_pessoas`), na lista de quem se alcança
  (`pessoas_ao_alcance`) e na conferência do envio (`_pode_pela_pessoa`), para a tela e o servidor
  concordarem. A busca de desligados (readmissão) continua como era.
- Custo aceito: por até 30 dias, duas obras conseguem abrir pedido para a mesma pessoa.
- Teste: `tests/test_portal_passagem_pela_obra_banco.py`.

### 02/12/2026 (8) — "Continua como prestador": os campos mínimos passam a ser obrigatórios

**Publicado em 02/12/2026.** Sem migração.

Ele: *"pergunta o tipo de vínculo, mas não coloca como obrigatório. Aí você coloca confirmar, pensa que
resolveu e na verdade não resolveu. Não fica ticado, mas gera dúvida."* O servidor já recusava sem o tipo
de contrato, mas o recado ficava atrás da janela.

- A janela "continua como prestador?" começa em "escolha…". Com **Sim**, aparecem e passam a ser exigidos
  o primeiro dia como prestador, o tipo de contrato e **um** dos dois valores (diária ou mês). Com **Não**,
  esses campos nem aparecem.
- O servidor (`confirmar_continuidade`) diz tudo o que falta de uma vez: o tipo de contrato, o valor e o
  primeiro dia (este só quando não há o padrão, o dia seguinte ao último de carteira).
- Teste: `test_passar_a_prestador_exige_os_minimos_de_uma_vez`. Sem migração.

### 02/12/2026 (7) — Ponto: aviso na troca de escala (registrado em `ponto/HISTORICO.md`)

**Publicado em 02/12/2026.** Sem migração.

A escala "Escritório 4 horas" seguia dando falta porque a troca valia "a partir de hoje", e os dias já batidos
ficavam pela escala antiga. A troca agora avisa e oferece valer desde o começo do período em aberto.

### 02/12/2026 (6) — Responder a contabilidade de dentro da SDP; o agente não cobra quando a vez é nossa; filtro de situação; "Mandar para a obra" sem o campo estranho

**Publicado em 02/12/2026.** Sem migração.

- **Responder pelo ERP** (`contabilidade.responder`, ação `responder_email`). Ele: *"esse e-mail que
  ela solicitou dúvida, eu queria responder ele a partir da plataforma (…) tem que estar gravada
  dentre os e-mails enviados, sair da mesma forma que sai um e-mail tradicional, e ela responderia
  aqui nele de novo."*
  - Cada mensagem que chegou, na "conversa com a contabilidade" da SDP, ganhou **Responder…**: texto e
    um anexo opcional.
  - A resposta sai pela conta do DP, para quem mandou, com "Re:" e o número no assunto, e com
    In-Reply-To/References apontando para a mensagem dela, para o leitor de e-mail juntar na mesma
    conversa (`email.enviar(em_resposta_a=…)`). A mensagem dela vai citada embaixo.
  - A resposta fica na pasta Enviados e na conversa da SDP. O prazo do pedido recomeça.
- **O agente não cobra quando a vez é nossa** (`contabilidade.a_vez_e_nossa`, filtro em
  `agente_dp.rodar_cobranca`). Se a última mensagem da conversa é dela (uma dúvida), cobrar é
  indevido: foi o caso que ele viu. A SDP mostra o aviso "a contabilidade escreveu por último — a vez é
  nossa".
- **Filtro de situação em Solicitações.** "Só as abertas" trazia abertas e em andamento juntas, e
  "Desligamentos em andamento" pegava QUALQUER pedido em andamento (admissão inclusive), apesar do
  nome. Agora as opções são:
  - Abertas e em andamento (o padrão: a fila de trabalho);
  - Abertas (ainda não atendidas);
  - Em andamento;
  - Todas, Atendidas, Recusadas e Canceladas, como antes.
- **"Mandar para a obra assinar…"** perdeu o campo "Sem arquivo marcado: não mandar / mandar assim
  mesmo". Ele: *"a gente marca o que quer e envia."* Só se nada for marcado a tela pergunta uma vez,
  na hora.
- Teste: `test_responder_a_contabilidade_de_dentro_da_sdp`. Sem migração. Arquivo compartilhado:
  `core/comum/email.py` (parâmetro novo, opcional).

### 02/12/2026 (5) — A SDP abre por cima da Contabilidade, sem sair da tela

**Publicado em 02/12/2026.** Sem migração.

Ele, no Diário do Agente: *"quando eu clico na SDP, ele está remetendo para a tela de solicitações
(…) quando deveria abrir o modal com a SDP aqui dentro mesmo."*

- `abrirSolicitacaoNaJanela(id)` e o atalho `data-abrir-sdp`, no `erp_base.html` (arquivo compartilhado).
  Abrem a MESMA tela de Solicitações em modo `embutido` (`?embutido=1`) dentro de uma janela. É a regra
  de 17/11 da ficha da pessoa: reusar a tela, não fazer outra. No modo embutido a janela do pedido ocupa
  o quadro todo, e fechar o pedido fecha a janela de fora (mensagem `bws-sdp`).
- Ligado no Diário do Agente e na Caixa de entrada da tela Contabilidade e agente. Outra tela que
  mostre o número de uma SDP pode ganhar o mesmo comportamento com `data-abrir-sdp="<id>"`.

### 02/12/2026 (4) — Desligamento: o aviso prévio corre em paralelo com a rescisão; papel para imprimir; "lembrar a obra"

**Publicado em 02/12/2026.** Sem migração.

Pedido dele, num caso real de aviso esperando assinatura:

- **"Gerar de novo" virou "lembrar a obra".** Ele clicou sem querer e perguntou o que fazia. Fazia isto:
  cancelava o aviso que estava com a obra e criava outro, com número novo. *"Como é uma coisa de
  sistema, no máximo é alertar a pessoa novamente, não precisa gerar outro."* Agora:
  - **lembrar a obra** manda o aviso de novo a quem pediu (WhatsApp ou Telegram), com o mesmo documento e
    o mesmo número (ação `lembrar_termo`, registrada na trilha);
  - **refazer o documento…** continua existindo para quando a data ou a forma mudou, e pergunta antes,
    explicando que cancela o atual.
- **Papel para imprimir** (`termos.papel_para_imprimir`). É o mesmo texto do termo, com linhas para local
  e data, para o colaborador e para o empregador, mais o número e o lacre. Fica no DP (link "baixar
  TA-… para imprimir", rota `/erp/api/dp/termos/<id>/imprimir`) e no portal da obra (bloco "Assinar no
  papel", rota `/erp/portal/api/termos/<id>/imprimir`). Só lê o termo: não muda número nem situação.
- **A volta do papel já existia pelos dois lados**, e foi o que eu disse a ele: a obra envia a foto no
  mesmo documento pelo portal (e o DP valida), e o DP anexa pelo "Chegou no papel? Anexar…" (já entra
  validado).
- **O aviso prévio não trava mais a rescisão.** Isto muda a decisão de 20/11 ("já com o aviso assinado").
  Ele: *"enquanto a gente aguarda a assinatura do aviso, a gente já poder mandar um e-mail à
  contabilidade solicitando a rescisão."*
  - O e-mail da rescisão sai com a linha "Aviso prévio: está com a obra para a assinatura (TA-…) — segue
    assinado em seguida".
  - O despacho do agente monta a rescisão já no atendimento.
  - Quando o aviso volta: se a rescisão ainda é rascunho, a linha vira "Aviso prévio assinado: … (segue
    anexo)" e o anexo vai junto. Se já foi enviada, nasce o complemento **AVISO_ASSINADO**: rascunho
    para o DP ler e enviar, que leva o aviso anexo e fecha ao sair, sem esperar resposta. Ele aparece
    como passo extra do processo.
  - **O pedido de demissão continua esperando a carta** (decisão de 25/11).
  - Regra em `desligamento_processo.aviso_corre_em_paralelo` / `aviso_em_coleta` /
    `complemento_do_aviso`.
- Testes: `test_o_aviso_nasce_no_atendimento_e_corre_em_paralelo_com_a_rescisao` (substitui o "trava a
  rescisão"), `..._em_rascunho_troca_a_linha`, `test_o_pedido_de_demissao_continua_esperando_a_carta`,
  `test_o_papel_para_imprimir_...`. Sem migração.

### 02/12/2026 (3) — Retorno de Afastamento não achava o afastado; a "página com a foto" explica que depende da resposta

**Publicado em 02/12/2026.** Sem migração.

- **A busca de pessoa do pedido só oferecia situação ATIVO**, e o afastado tem situação AFASTADO
  (`SITUACAO_DA_ETAPA`). Ele: *"coloco o CPF dele ou o nome, ele não reconhece (…) está dentro da etapa
  afastado."* Por isso o afastado sumia de todos os pedidos, inclusive do Retorno de Afastamento, que só
  existe para ele. Agora a busca oferece ativo ou afastado (`portal.SITUACOES_DA_BUSCA`). O tipo que vale
  só para um dos dois declara `so_situacao`: o Retorno só oferece afastados, e a Comunicação de
  Afastamento só oferece ativos. A regra é conferida no servidor (`situacoes_do_tipo`), igual ao
  `so_vinculo`. Teste: `test_o_retorno_de_afastamento_acha_quem_esta_afastado`.
- **Assinar Carteira: "continua aparecendo CTPS, página com foto".** A regra funcionava: respondendo
  "Digital", a linha sai (conferido na tela). O problema era a ordem. A lista de documentos fica no alto
  e a pergunta "A carteira de trabalho é…" fica mais abaixo; sem a resposta, a linha parecia obrigatória
  para todos. Agora, enquanto não há resposta, a linha diz: "só se a carteira for de papel — responda
  abaixo; sendo digital, esta linha sai".
- **"Já trabalhou conosco?" na Admissão de Colaborador:** ele achou que eu tinha mexido. Não mexi: o
  bloco é de 19/11/2026, a pedido dele, para readmitir sem mandar os documentos de novo. Ele agora acha
  desnecessário, porque o CPF dos documentos já identifica quem volta. Perguntei se tira.

### 02/12/2026 (2) — "Assinar Carteira de Prestador" e o filtro "Sem ID Fortes"

- **Nome do pedido.** "Admissão de Prestador de Serviço" virou **"Assinar
  Carteira de Prestador"** (nome dele). O nome do Pipe dava a entender
  "admitir alguém como prestador", que é a Admissão de Colaborador com vínculo
  prestador. Só o texto muda: o código continua `ADMISSAO_PRESTADOR`, e os
  pedidos antigos aparecem com o nome novo. Manual do portal acompanhou.
- **Os tipos de admissão, combinados com ele:** Admissão de Colaborador (o
  formulário pergunta o vínculo, CLT ou prestador; se o CPF é de alguém
  desligado, vira readmissão sozinho, desde 15/11), Assinar Carteira de
  Prestador (quem já é prestador passa à CLT). Readmissão não é tipo à parte
  (`oculto`).
- **Documentos do Assinar Carteira:** ele confirmou que identidade, CPF e
  comprovante já são exigidos na Admissão de Colaborador (os dois vínculos),
  então não se exigem de novo. Ressalva dita a ele: prestador que entrou antes
  do ERP (vindo do Pipefy) pode não ter esses papéis no Arquivo.
- **Colaboradores › "O que está pendente" › Sem ID Fortes** (só na tela; não
  mexe em servidor).
- **Ponto › Relatórios › Ausências justificadas** ganhou o dia trabalhado da
  compensação e passou a incluir a compensação pelo dia trabalhado (registrado
  em `ponto/HISTORICO.md`).

**Publicado em 02/12/2026.** Sem migração.

### 02/12/2026 — CTPS digital: sem a "página com a foto"

**Publicado em 02/12/2026.** Sem migração.

Ele: *"tá exigindo CTPS página com foto, mas como a maioria das CTPS são
digital, essa página não existe."* Valia nos dois pedidos: Admissão de
Colaborador (vínculo CTPS) e Admissão de Prestador de Serviço (prestador que
passa à carteira).

- Pergunta nova **"A carteira de trabalho é…"** (Digital / De papel), campo
  `ctps_digital`. Digital: só "CTPS — página com as informações (na digital:
  o PDF ou print do aplicativo)". De papel **ou sem resposta**: as duas
  páginas, como antes — pedido sem a resposta não trava nem muda
  (`exigencias`). A resposta vai para o cadastro (`ctps_digital`).
- A mesma regra na tela do portal (`papeisExigidos`).

### 01/12/2026 (7) — Pedido que corrige outro só vai à contabilidade se o outro foi; saída à mão

**Publicado em 01/12/2026 às 17h15** (hora pedida por ele, depois da batida do ponto). Sem migração.

O caso: SDP-000083 (desligamento) nunca foi à contabilidade (0/8 passos); o
SDP-000092 (cancelar o desligamento) foi atendido e ficou EM ANDAMENTO
esperando a contabilidade confirmar — com o e-mail montado e sem sentido
enviar. Ele: *"Se não foi mandado nada para a contabilidade, não tem nada que
ser retornado da contabilidade"* e *"outras inter-relações e correlações devem
existir em outras solicitações (…) você tem que estar atento a isso."*

- **A regra** (substitui o "sempre, para CTPS" de 20/11 no cancelamento de
  desligamento): o pedido que corrige ou desfaz outro — cancelar desligamento,
  alterar férias, cancelar férias, retorno de afastamento — só vai à
  contabilidade se o original foi. `contabil_processo.nunca_foi`: é "nunca
  foi" só quando o original ESTÁ NO ERP (há a solicitação) e o e-mail dele
  nunca saiu. Original que veio de fora (férias marcadas no Pipefy,
  desligamento comunicado por telefone) não tem solicitação aqui → VAI, que é
  o lado seguro (um teste de 20/11 pegou exatamente isso).
- **Os que já estão presos** (o 092 e iguais): fecham sozinhos no primeiro
  acesso ao ERP depois de publicar (`fechar_cancelamentos_sem_contabilidade`,
  no mesmo gancho das readmissões): o e-mail montado é cancelado e o pedido
  vira ATENDIDA com o motivo.
- **Saída à mão para o caso não previsto:** "fechar sem mandar à
  contabilidade…" no pedido em andamento cujo e-mail nunca saiu — com motivo
  obrigatório; cancela o e-mail montado e fecha como atendido. Depois que o
  e-mail saiu, não: aí quem fecha é o retorno.
- Outras correlações conferidas e que já estavam certas: retificação e
  "cancelar o pedido em andamento" só geram e-mail à contabilidade se o
  original foi enviado.

### 01/12/2026 (6) — Contabilidade e agente: aba ⚙️ Configurações; caixa pesquisável e ligada à SDP; cobrança no Diário

**Publicado em 01/12/2026 às 17h15** (hora pedida por ele, depois da batida do ponto). Sem migração.

Ele: *"de onde o DP manda, para onde a resposta volta, isso aqui devia ser uma
espécie de configurações (…) não precisa estar aqui"*; *"a partir da caixa
(…) clicar e abrir a solicitação"*; *"o e-mail aqui deveria ser pesquisável
(…) pelo número da SDP, remetente"*; e *"a cobrança que o agente fez (…) não
apareceu [no Diário]. Qual é a diferença?"*

- Aba nova **⚙️ Configurações**: o e-mail da contabilidade, a conta de envio do
  DP e a caixa que o agente lê. Saíram do alto as explicações longas e o
  "Para onde vão os pedidos".
- **Caixa de entrada** só com a lista: coluna "Solicitação" (link que abre a
  SDP) e a pessoa; barra lateral com busca (assunto, remetente, texto, SDP,
  CT, devolução, pessoa), situação e período (`email_entrada.listar_mensagens`,
  uma consulta).
- **O que o agente sugere**: uma linha diz o que Aplicar e Recusar fazem.
- **Diário**: a cobrança do agente passou a entrar (COBROU, com a cópia em
  Enviados; ESCALOU quando as cobranças acabam; NAO_COBROU se o e-mail não
  saiu; COBROU_OBRA na devolução cobrada por WhatsApp). Antes só entrava o que
  ele fazia pelo retorno (conferir, concluir, enviar, avisar). A cobrança de
  01/12 de manhã, anterior a isto, não está no Diário — está no histórico do
  e-mail do pedido.
- **E-mail sem dono não vira mais sugestão** (com o "pode" dele, 01/12): eram
  uma linha por e-mail que não é do DP, 15–20 por dia, sem nada a aplicar. As
  acumuladas são recusadas na próxima leitura da caixa. O e-mail continua não
  lido na caixa do DP e aparece na aba Caixa de entrada, filtro "Sem dono".

### 01/12/2026 (5) — A cobrança fica nos Enviados; prazo em dd/mm/aaaa; a admissão vai com o cadastro completo

**Publicado em 01/12/2026.** Sem migração.

Ele: *"a contabilidade foi cobrada via e-mail hoje, mas (…) na pasta enviadas
(…) não tem essa cobrança"*; *"cujo prazo era, aí tá 2026-11-30"*; e
*"precisamos colocar dados mais completos na admissão (…) Nome, RG, CPF,
emissão, endereço. Pode mandar."*

- `contabilidade.cobrar`: passou a pedir a cópia em Enviados
  (`guardar_nos_enviados=True`) — só o primeiro envio pedia. O texto diz o
  prazo em dd/mm/aaaa (`_data_br`).
- Admissão (ASSINATURA_CTPS): depois dos "Dados do colaborador" vem "Dados
  pessoais": mãe, pai, sexo, estado civil, escolaridade, naturalidade, RG
  (órgão/UF e emissão), CTPS (UF, emissão, digital), primeiro emprego,
  endereço, telefone, e-mail, conta/Pix. Só sai o que está preenchido.
  **A data de início na obra NÃO vai** — decisão dele de 25/11: para a
  contabilidade vale a admissão.
- De passagem: "CTPS: série" saía sozinho quando não havia número; não sai mais.

### 01/12/2026 (4) — A rescisão que voltou POR FORA não é mais cobrada da contabilidade

**Publicado em 01/12/2026.** Sem migração.

Ele, num desligamento: o DP marcou à mão "A documentação foi para a obra colher
a assinatura" (*"enviados via WhatsApp e também recebidos, devidamente
assinados, pelo mesmo canal"*), mas o passo anterior seguia "esperando a
contabilidade, prazo 04/12" — e o agente cobraria a contabilidade ao vencer.

- `desligamento_processo`: se o passo da obra (ENCAMINHADA) ou o da assinada
  (ASSINADA) está feito, "A contabilidade devolveu" conta FEITO ("voltou por
  fora do sistema"); ao marcar um desses à mão, o e-mail da rescisão vira
  RESPONDIDO com o evento "retorno recebido por fora do sistema"
  (`retorno_por_fora`).
- `agente_dp.rodar_cobranca`: antes de cobrar uma rescisão vencida, olha o
  processo; se a documentação já foi para a obra, dá como devolvida e NÃO
  cobra (é o que resolve o caso que já estava marcado antes do conserto).

### 01/12/2026 (3) — Colaboradores: busca e coluna pelo ID Fortes

Ele: *"consigo consultar alguém pelo ID Fortes?"* e *"consigo gerar um
relatório que sai nome, CPF, id?"* A busca da lista achava só nome, CPF e
empresa (o campo dizia "matrícula" e não achava). Agora acha também pela
matrícula e pelo ID Fortes, com ou sem os zeros ("4031" acha "004031"), e a
lista tem a coluna "ID Fortes" ao lado do CPF — o Excel e o PDF, que saem da
tabela da tela, levam a coluna junto.

### 01/12/2026 (2) — O agente coleta o ID Fortes; o Análise de SPs lê o ID do ERP

**Publicado em 01/12/2026**, junto com o agente dos ajustes críveis e as travas do ponto. Sem migração.

Ele: *"O agente deve coletar e atualizar sim o ID."* O ID Fortes é o código da
pessoa no Fortes; a folha da contabilidade só traz o código, e é por ele que o
Análise de SPs cruza com o cadastro. Vinha da planilha, digitado à mão — quem
foi admitido pelo ERP aparecia "fora do cadastro".

- `conferencia_retorno.codigo_no_documento` / `gravar_id_fortes`: no retorno da
  contabilidade, (1) se for a FICHA DE REGISTRO do Fortes em PDF, o "Código:"
  se lê exato e sem IA (`importadores.fichas_fortes`), conferindo que o CPF da
  ficha é o da pessoa — vale mesmo com a conferência desligada; (2) em outro
  documento, a leitura do retorno (IA) agora pede também o código, e ele só
  vale se o CPF lido no mesmo documento for o da pessoa. Grava com 6 dígitos;
  o Fortes manda (decisão de 16/11): diferente, troca. Diário: ATUALIZOU_ID,
  com o antes e o depois.
- `analisesps/colaboradores.de_para_do_fortes` completa a planilha com o ID do
  ERP (o ERP vence no mesmo código). Uma consulta por carga.
- **Confirmado por ele (01/12):** depois do registro a contabilidade devolve a
  ficha do Fortes — o caminho exato, sem IA, é o que vale no dia a dia.
- Quem já está na casa sem ID: a importação das fichas do Fortes (PDF com
  todas) completa de uma vez.

### 01/12/2026 — O agente aprova o ajuste de batida crível (ponto)

Decisão dele: *"os ajustes críveis a gente pode deixar já pelo agente e marcar
que o agente fez."* Rotina nova "ajuste_crivel" no agente (nasce em FAZ,
`modo_padrao`), aprovação anotada no Diário. Detalhe em `ponto/HISTORICO.md`,
01/12/2026.

### 30/11/2026 — E-mail para a pasta Agente de verdade; nome original dos anexos; arquivo abre na janela; mandar para a obra escolhendo os arquivos (migração 133)

**Publicado em 30/11/2026** (com o "pode" dele). Migração **133** aplicada por ele no mesmo dia. Falta conferir na próxima leitura da caixa se o e-mail da rescisão foi para a pasta Agente.

Ele, olhando a primeira rescisão que voltou pela caixa: o agente conferiu e
marcou o retorno, mas (1) *"o e-mail não foi movido para a pasta agente"* (a
pasta foi criada, ficou vazia); (2) os 4 anexos ficaram com o MESMO nome no
ERP — *"a nomenclatura original se perdeu (…) tem que abrir um por um"*; (3)
*"o correto é que ele abra no modal"*; (4) em "Mandar para a obra assinar"
*"ninguém sabe o que é que vai ser enviado (…) era para aparecer a lista dos
arquivos aqui, eu selecionar (…) quem é que vai receber isso aqui? (…) e que
isso seja ampliado para todas as outras demandas"*.

- **(1) A pasta:** a causa provável é que o sistema perguntava ao servidor se
  ele sabe MOVER antes do login (o `imaplib` guarda a lista da conexão) e
  muitos servidores só contam isso depois — então nunca movia. Agora tenta
  MOVE; recusado, COPIA para a pasta e apaga da entrada só as copiadas (UID
  EXPUNGE; sem ele, EXPUNGE comum, que apaga de vez o que já estava marcado
  como apagado na entrada). E **as que casaram e ficaram para trás** (a da
  rescisão incluída) vão para a pasta na próxima leitura
  (`_mover_as_que_ficaram`: só procura no servidor se o banco disser que há).
  ⚠️ Não testado contra o servidor de verdade — conferir na próxima leitura.
- **(2) Nomes:** o nome original do anexo entra no nome do arquivo guardado
  (vai na "referência": "CT-… — retorno da contabilidade — TRCT"), e a tela
  mostra o nome original. Os 4 da rescisão que JÁ entraram continuam com o
  nome antigo no Arquivo, mas na tela do pedido aparecem pelo nome original
  (que estava guardado).
- **(3) Janela:** `verArquivoNaJanela` (erp_base): qualquer link com
  `data-ver-anexo` abre o arquivo numa janela por cima, com "Baixar".
- **(4) Mandar para a obra:** UMA janela para a rescisão e para qualquer
  pedido ("Mandar documentos para a obra…" dentro da solicitação): lista os
  documentos da pessoa ligados ao pedido (os da contabilidade primeiro e já
  marcados), cada um com "ver"; diz **quem recebe** (no Portal da obra X,
  para quem pediu e quem cuida da obra; quem pediu recebe WhatsApp na hora);
  prazo e recado. Só documento da própria pessoa é aceito pelo servidor.
- **Achado de passagem, corrigido:** o portal mostrava a pendência "A devolver"
  mas **não mostrava o arquivo para a obra baixar e imprimir**. Agora mostra
  ("📄 Para imprimir"), por uma rota do portal que confere a obra
  (`/erp/portal/api/devolucoes/<id>/arquivo/<doc>`).
- **A revisão das outras ações (pergunta dele: "isso vale para todas as outras
  ações dentro de solicitações. Você revisou?")** — o que manda algo para a obra
  ou devolve algo a ela, e como ficou:
  · rescisão para assinar → a janela com a lista (acima);
  · qualquer pedido → "Mandar documentos para a obra…" (a mesma janela);
  · ASO demissional → é pendência sem arquivo (a obra é que traz o ASO): sem
    lista, mas aparece na SDP com as outras devoluções;
  · documento para a pessoa assinar pelo PIN (aviso prévio, aviso de férias,
    autorização de desconto) → não há arquivo a escolher (é um texto gerado);
    o que faltava era AVISO: agora quem pediu recebe WhatsApp na hora
    (`avisar_quem_pediu_que_tem_assinatura`);
  · o DP devolve à obra (documentação recusada, documento do PIN recusado) →
    quem pediu recebe WhatsApp com o motivo (`avisar_quem_pediu_que_voltou`);
  · e-mail à contabilidade → já tinha a lista "Vai junto" com tirar/anexar;
    ganhou "ver" em cada anexo acrescentado.
- **Migração 133:** `dp_devolucoes.documentos_enviados` (vários arquivos) e
  `solicitacao_id` (a pendência aparece na SDP sem adivinhar). Sem ela o
  código segue com um arquivo só.

### 27/11/2026 (2) — A readmissão pedida já bate ponto; a saída antiga fica no histórico

**Publicado em 27/11/2026** (com o "pode" dele). Sem migração.

Ele: *"Como a pessoa está desligada, ela tem uma data de saída registrada (…)
Isso aí está impactando na batida do ponto, mesmo que a pessoa tenha
solicitado. (…) Essa data de saída ela tem que ficar no histórico, mas na hora
que a pessoa solicitar a admissão, ela tem que sumir (…) E assim a pessoa já
começa a poder bater ponto imediatamente."* (Vale para readmissão como
prestador e como CLT — as duas são o pedido "Admissão de Colaborador" com CPF
de desligado.)

- **No pedido** (`pessoas.liberar_ponto_na_readmissao`, chamado no `abrir`):
  a saída vai para o VÍNCULO (a história — se a pessoa não tinha vínculo
  gravado, ele é criado com as datas do cadastro); o cadastro fica ATIVO, sem
  saída/último dia/aviso, com início e admissão do pedido (provisórios — o DP
  confirma ao atender) e na etapa Inicial. O que havia antes vai para o pedido
  (`saida_anterior`, escondido da tela).
- **Recusado ou cancelado** (`voltar_a_saida`): volta tudo como era — DESLIGADO,
  a saída de antes, a etapa de antes; o ponto volta a recusar.
- **Os pedidos abertos antes desta mudança** são liberados sozinhos, uma vez,
  no primeiro acesso ao ERP depois de publicar
  (`liberar_readmissoes_ja_pedidas`, gancho no `routes.py`).
- ⚠️ **O celular pessoal** que o ponto bloqueou quando a pessoa saiu continua
  bloqueado: ela bate no aparelho da obra na hora; para o "Meu ponto" no celular
  dela, o aparelho precisa ser aprovado de novo (regra do ponto, não mexi).
- ⚠️ Se o ponto estiver usando a planilha "Registro de Colaboradores" como base
  (e não o ERP), a saída da planilha continua mandando — não verifiquei qual
  base está ligada em produção.

### 27/11/2026 — Tudo da solicitação no mesmo canto: os e-mails, a devolução pela obra e a conversa inteira

Ele: *"Pra eliminar essa tela, eles teriam que estar todos dentro de cada SDP,
todo o histórico"* e *"A devolver pela obra é melhor ficar dentro da SDP
também. E lá ficar o histórico de mensagens enviadas e obviamente as respostas
(…) pra não precisar ir em nenhum outro canto pra tratar de uma mesma SDP."*

O defeito que ele viu: o e-mail à contabilidade só aparecia na solicitação
como PASSO do processo, e só enquanto o processo estava aberto — solicitação
atendida ou antiga não mostrava nada.

- `pessoal_solicitacoes.tudo_que_saiu_e_voltou` (no `ler` da solicitação):
  **E-mails à contabilidade** (todos, inclusive cancelados; clicar abre o
  e-mail com cobrar/concluir), **A devolver pela obra** (com "cobrar a obra" e
  os links do que foi e do que voltou) e **A conversa com a contabilidade**
  (cada e-mail que saiu — pedido, reenvio, cobrança — e cada resposta casada,
  em ordem, com o texto). 4 leituras ao banco, nenhuma ida à internet.
- E-mail/devolução ANTIGO sem vínculo gravado entra pela mesma regra que o
  processo já usava: mesma pessoa, até 60 dias depois da solicitação; a tela
  marca "da mesma pessoa, sem vínculo gravado".
- A conversa (texto dos e-mails) só vai para quem tem `pedir_contabilidade`
  — a obra vê o pedido, não a correspondência.
- Resposta que chegou antes de 26/11 aparece sem o texto (ele não era guardado).
- Horas na tela no horário de Fortaleza (`quandoBR`, erp_base) — antes o
  diário mostrava UTC, 3 h adiantado.

**Tirados no mesmo dia, com o "pode tirar e publicar" dele:** as abas "Todos
os e-mails à contabilidade" e "A devolver pela obra" e o botão "+ Pedido" de
"Contabilidade e agente". Ficaram Diário, rotinas, caixa e sugestões. O que se
perdeu, e ele sabia: o e-mail avulso antigo (feito pelo "+ Pedido", sem
solicitação) não tem mais lista própria — continua no banco e no caixa. As
rotas da API continuam (a criação de pedido ainda é usada pelo processo).

### 26/11/2026 (12) — O agente lê a caixa de hora em hora, nos dias úteis, fora das batidas do ponto

Ele: *"de hora em hora, mas sempre protegendo o horário de batida do ponto
(…) 7 horas, meio-dia, 13 horas, 16 horas ou 17 horas. (…) qualquer rotina que
exija processamento (…) se abstenha desses horários (…) não precisa no final
de semana."*

- **Caixa** (ler → casar → conferir → concluir): seg a sex, 8h30, 9h30,
  10h30, 11h30, 14h30, 15h30 e 18h30 (hora de Fortaleza). 12h30 e 16h30
  ficaram de fora por estarem entre duas batidas. Cada horário vale 50 min
  (se o serviço reiniciava na hora, pega a vez); a marca fica em `parametros`
  (`agente_dp.caixa_em`), então reiniciar não repete.
- **Rodada diária** (obra atual, ponte do ponto, cobrança, vigia): deixou de
  rodar "no primeiro acesso do dia" — que caía na batida das 7h — e roda a
  partir das 8h30, nunca a menos de 20 min de uma batida.
- **Quem dispara:** um relógio na linha de trabalho em segundo plano
  (`tarefas.registrar_relogio`, uma checagem por minuto), não a tela de
  ninguém. Só enfileira; a fila tem uma linha só, então a caixa nunca roda ao
  mesmo tempo que outro trabalho pesado. ⚠️ A linha liga no primeiro acesso ao
  ERP depois de o serviço reiniciar — se ninguém abrir o ERP depois de um
  reinício, o relógio fica parado até alguém abrir.
- **Custo de uma leitura:** 1 conexão ao e-mail + 1 busca + 1 leitura de
  cabeçalhos; por e-mail NOVO, 1 download; por anexo de retorno, 1 envio ao
  Drive + 1 leitura por IA. Sem e-mail novo, são 3 idas ao servidor de e-mail
  e nada mais. 7 por dia.

### 26/11/2026 (11) — O agente trabalha sozinho, com diário revisável; uma tela e um número só

Ele: *"eu quero um agente que trabalhe como um humano (…) as ações que o agente
fez de forma autônoma ficasse todo o histórico (…) opa, essa aqui deu errado."*
Decisões dele (*"concordando com o ABC"*): **envia sozinho** dependente (sim),
afastamento (só se o agente ler e estiver tudo certo), férias (não), alteração
de cargo (não); **conclui sozinho** quando o documento que volta bate — *"mas é
bom dar destaque tudo que for feito pelo agente (…) na própria listagem tem
alguma tag"*; **tela única e número único, sim** — *"você tem que manter o
casamento"* dos e-mails que já saíram com CT.

- **Conferência do retorno** (`conferencia_retorno.py`): o anexo que volta pela
  caixa (ou que o DP anexa no pedido) é lido por IA (nome, CPF, cargo,
  salário, admissão, saída) e comparado com o cadastro. Bate → conclui o
  pedido e fecha a solicitação; diverge → DIVERGENTE, para o DP; não deu para
  ler → fica para o DP. **Desligamento e Diversos nunca concluem sozinhos.** A
  rotina "conferencia" nasce em FAZ pela migração 129 (só se estava
  DESLIGADA).
- **Envio sozinho** (`pessoal_solicitacoes.enviar_sozinho_se_pode`):
  DEPENDENTE e AFASTAMENTO, depois do atendimento do DP, se a análise do
  agente não acusou nada (afastamento exige natureza, início e o atestado).
- **Aviso a quem pediu** (`avisar_quem_pediu`): ao fechar a solicitação, cartão
  verde "✅ Pedido resolvido" na entrada do portal (some no "Entendi") e
  mensagem pelo Telegram/celular (tipo `erp.pedido_resolvido` na mensageria).
  ⚠️ **Ele não respondeu como quer o aviso**; escolhi portal + Telegram.
- **Diário do agente** (`agente_diario.py`, tabela `dp_agente_acoes`, 129):
  cada coisa que ele fez sozinho, com ✔ Certo / ✘ Errado (o errado exige dizer
  o que era para ter feito). **O agente não aprende sozinho com a revisão, de
  propósito** — o "errado" vira conversa no chat e ajuste de regra. Aparece
  dentro da solicitação e na aba "Diário do agente".
- **Marca "🤖 agente"** na lista de Solicitações e cartão "Feito pelo agente"
  (clicável, filtra) — some quando todas as ações daquela solicitação são
  revisadas.
- **Tela única:** dentro da solicitação, o e-mail à contabilidade agora também
  cobra, recebe o documento que chegou por fora (anexar → arquiva na pessoa →
  o agente confere), conclui, aceita divergência e cancela. "Contabilidade e
  agente" virou configuração: Diário (abre primeiro), rotinas, caixa,
  sugestões, e-mail da contabilidade no alto. **A lista "Todos os e-mails à
  contabilidade" e "A devolver pela obra" ficaram** (não pedi para tirar —
  há CT antigo sem solicitação e o "+ Pedido" avulso vive ali).
- **Número único:** e-mail novo de solicitação sai com `[SDP-000003]` no
  assunto (`[SDP-000003/2]` no 2º e-mail da mesma, ex.: retificação). O CT
  continua por dentro como chave. A caixa casa por In-Reply-To, depois
  `[SDP-…]` (procura no assunto gravado), depois `[CT-…]` (os antigos), depois
  CPF. A tela mostra a marca (`contabilidade.marca_do_pedido` / SQL
  `substring(assunto …)`); CT sem solicitação continua mostrando o CT.

**Decidido por ele (27/11/2026):** resposta só em texto, sem documento, NÃO
conclui — *"O normal é sempre ter retorno. Mera ciência não faz nada."* Fica
como está: o agente guarda a resposta na conversa da solicitação e o DP decide.
Não perguntar de novo.

**O que ficou de fora / não verificado:** a leitura por IA do retorno não roda
aqui (sem chave); resposta só em texto (sem anexo) não conclui nada — o
cancelamento confirmado por e-mail continua pedindo o clique do DP; o agente
roda uma vez por dia, no primeiro acesso (não há horário fixo).

### 26/11/2026 (10) — Caixa de entrada: só o que o agente casou vai para a pasta "Agente"; o resto fica NÃO LIDO; o pedido mostra a resposta; aviso de "processando"; fichas antigas apagadas

Ele: *"quando a gente coloca ler, ele está lendo toda a caixa de e-mail. Só que
outros e-mails que não tem nada a ver com os assuntos, ele está deixando lido.
(…) Olha o perigo disso. (…) criar uma pasta agente (…) tudo que ele não
identificasse, ele mantinha na caixa de entrada como não lido."* E: *"a gente
clica (…) não vê o que é que a contabilidade respondeu, não vê o que é que ela
anexou."* E: *"Você clica no botão e você fica na dúvida se está havendo algum
processamento ou não."*

**O que o levantamento achou (e foi corrigido):** a leitura baixava com RFC822
(marca lida no servidor) as 40 primeiras não lidas — TODAS, de qualquer
assunto; o "ler sem gravar" também marcava; o texto da resposta não era
guardado; o evento dizia "os dados batem com o cadastro" sem ler o documento;
o "Ler agora" exigia `configurar` (o DP via o botão e levava 403); o recado do
resultado sumia porque a tela era redesenhada em seguida.

- `email_entrada.rodada`: busca por UID, só não lidas dos últimos 30 dias;
  lê o Message-ID de todas com PEEK e descarta as já vistas (senão as que não
  casam, que agora ficam não lidas, tomariam as 40 vagas para sempre); baixa
  com `BODY.PEEK[]`. O que CASOU com pedido/devolução vai para
  `INBOX.Agente` (criada e assinada na 1ª vez; nome pelo LIST — Locaweb usa
  "INBOX."), lido, via `UID MOVE`. Servidor sem MOVE: ficam lidas onde estão
  (não se copia-e-apaga). O resto fica intocado, NÃO lido.
- Migração **129**: `email_entrada_mensagens.corpo` (o texto, até 20 mil
  caracteres) e `movida_para`. Sem a migração, o código segue sem gravar o
  texto (`_tem_coluna_corpo`).
- `contabilidade.o_que_voltou` + `blocoDoQueVoltou` (erp_base): o pedido (na
  tela da Contabilidade e no pedido ao DP) mostra "O que a contabilidade
  respondeu" — o texto de cada resposta e os documentos que vieram (que já iam
  para o Arquivo da pessoa, com a referência "CT-… — retorno").
- `receber` sem leitura diz "o documento voltou — o conteúdo ainda não foi
  conferido pelo sistema" (a conferência de conteúdo não existe ainda).
- `/erp/api/dp/caixa/<acao>` passou a `pedir_contabilidade`.
- `api()` (erp_base): todo clique que chama o servidor desativa o botão, põe
  ⏳ e mostra "Processando…" no alto até a resposta (0,3 s de tolerância).
- Fichas antigas apagadas (ele: *"é lixo"*): `dlg-unica` e o que a servia em
  Colaboradores, `dlg-ponto` em Pedidos ao DP, `dlg-ficha` em Mensagens, e as
  funções dos botões que saíram (alteração, readmissão, troca, desligamento,
  retorno, afastar, mandar à contabilidade, + Solicitação, cancelar
  desligamento, alterar/cancelar férias). Testes que protegiam as fichas
  antigas foram reescritos para proteger o modal-ponte.

**Não há horário 21h/0h no código do agente:** a rodada é uma por dia, puxada
pelo primeiro acesso ao ERP. Ver a resposta a ele sobre isso.

### 26/11/2026 (9) — A Solicitação Diversa: pessoa opcional e, se o DP quiser, à contabilidade em texto

Ele, sobre o reajuste só de salário (que ficou sem porta quando "Registrar
alteração" saiu): *"Eu acho que é melhor colocar em solicitação diversa. É
algo que é muito raro de acontecer. Permitir que a solicitação diversa
opcionalmente seja encaminhada à contabilidade com a demanda, textual mesmo,
sem problema. E o DP edita o cadastro da pessoa manualmente. E essa opção serve
para outras possibilidades também que venham a surgir."*

- `TIPOS["DIVERSOS"]`: `pessoa_opcional` (o portal mostra "Colaborador (se o
  pedido for sobre alguém)", sem asterisco; o alcance continua conferido por
  `portal._pode_pela_pessoa`) e o campo do DP `encaminhar_contabilidade`
  ("Não — o DP resolve aqui" vem marcado; "Sim — mandar o texto à
  contabilidade").
- "Sim": o pedido fica Em andamento e o pedido à contabilidade nasce com o
  modelo novo `DIVERSOS` (`contabilidade.TEMPLATES`): "Solicitamos o que
  segue:" + o texto do pedido; espera de volta a alteração contratual (o DP
  conclui à mão se a resposta for só o e-mail). Sem pessoa ligada, o
  atendimento com "Sim" é recusado com a explicação.
- "Não": fecha na hora, como antes. O cadastro não muda sozinho em nenhum dos
  dois — quem edita é o DP.
Conferido no navegador: o portal com a pessoa opcional (pedido enviado) e a
janela de atender com a pergunta.

### 26/11/2026 (8) — "Todo pleito é pelo portal", agora sem exceção — inclusive o do DP

Ele: *"conforme eu falei, todo pleito ele é feito no portal. Então, qualquer
coisa que eu não tenha citado, para não dar conflito na tentativa de
operacionalizar pelo ERP, então vamos fazer pelo portal. Inclusive o próprio
DP, se precisar fazer de alguma coisa, ele também acessa o portal e faz o
pleito. E aquele pleito vai entrar em solicitações."*

Saíram, com uma frase de "peça pelo Portal da obra" no lugar:
- Cadastro › Histórico: **Registrar alteração, Readmitir, Trocar o vínculo,
  Desligar** (ficam "Conferência concluída" e "Mudar a etapa" — trabalho do DP
  sobre o cadastro, não pedido);
- **↩️ Registrar o retorno…** (na faixa do afastado e na aba Demandas);
- Pedidos ao DP: **+ Solicitação** (virou "Abrir pedido pelo portal") e
  **Pedir o cancelamento deste desligamento…**;
- Férias: **Pedir alteração / Pedir cancelamento**.
Cobertura conferida: o portal tem cada um desses tipos, e o DP pede por
qualquer pessoa (`portal.pode_pedir_por_outros`). As funções por trás ficaram
no código, sem porta. Teste: `test_cadastro_so_pelo_portal_banco.py`.

**Lacuna dita a ele:** reajuste SÓ de salário (sem troca de cargo) não tem
tipo no portal — "Alteração de Cargo" exige o cargo pleiteado. Era o
"Registrar alteração" que fazia isso.

### 26/11/2026 (7) — Todo pleito é pelo portal: saem "+ Colaborador", "Mandar para a contabilidade…" e "Afastar…"

Ele: *"Dentro do sistema, tem o botão Mais Colaborador (…) As regras de
cadastro não batem com as regras do portal (…) ficou faltando um bocado de
informação (…) Vamos eliminar essa possibilidade de cadastro colaborador
dentro do ERP e deixar apenas no portal. E a gente concentra o regramento todo
lá."* E, na aba Demandas: *"botei solicitar férias. Aí ele montou um rascunho
(…) não tem campo para preencher (…) férias de quando? (…) esse botão não está
casando com a metodologia do portal (…) Tira esse botão aqui (…) também não é
para ter esse botão [Afastar] (…) Todo pleito é pelo portal. Se fizer por
aqui atrapalha, porque aqui não está sincronizado com o portal."*

- `erp_colaboradores.html`: saíram o "+ Colaborador" (no lugar, a frase "pessoa
  nova entra pelo Portal da obra"), o "📨 Mandar para a contabilidade…" da aba
  Demandas e o "🏥 Afastar…" do bloco de afastamento — cada um com a frase de
  onde o pedido nasce agora.
- Servidor: `_so_quem_ja_existe` em `/erp/api/colaboradores/completo` e em
  `/erp/api/colaboradores` (POST) — pelo ERP só se EDITA quem existe; pessoa
  nova responde "entra pelo Portal da obra". As importações (planilha,
  Fortes) e o pré-cadastro do portal seguem por outro caminho e não mudaram.
- As funções por trás (`mandarParaAContabilidade`, `afastar`, `formulario(null)`)
  ficaram no código, sem porta.

**NÃO tirei, e perguntei a ele:** no Histórico do cadastro ainda há
"Registrar alteração", "Readmitir", "Trocar vínculo" e "Desligar"; e o
"↩️ Registrar o retorno…" do afastamento. Pela regra "todo pleito é pelo
portal" seriam candidatos — mas tirar funcionalidade é decisão dele
(CLAUDE.md, 17/11: *"eu não pedi pra tirar"*).

### 26/11/2026 (6) — Desligamento a pedido: o portal exigia "vai trabalhar o aviso?" e não mostrava a pergunta

Ele: *"está como obrigatório, mas esse campo não apareceu aqui. Aí a pessoa
está bloqueada, não consegue enviar o pedido, porque está perguntando uma coisa
que o sistema não está permitindo preencher."*

**Causa:** os campos que só existem num VÍNCULO (`cumpre_aviso`, da carteira;
`saida_prestador`, do prestador — este de hoje cedo) moravam só no ramo
`por_vinculo`, e o portal (`portal.tipos`) e a tela do DP
(`tipos_para_tela`) desenhavam só os `campos` do tipo. O campo nunca existia
na tela; o servidor o exigia. Os testes de 24/11 cobriam o servidor, e a tela
"não foi vista no navegador" — estava escrito no registro de 24/11 (5).

**Conserto:** `campos_para_desenhar(regra)` — os do tipo + os de cada ramo, no
lugar do vizinho — usado pelas duas telas. Conferido no navegador: com "À
Pedido do Colaborador" a pergunta aparece e o pedido sai. Teste novo: para
TODO tipo, o que pode ser exigido (por vínculo ou por outra resposta) está
entre os campos desenhados.

### 26/11/2026 (5) — O ASO travava a admissão pelo portal: a validade agora é calculada

Relato da obra, trazido por ele: *"Quando a gente coloca pra concluir o
cadastro no novo app dá essa msg pedindo o vencimento do exame médico… só que
não tem onde colocar no app e no exame também não tem o vencimento."* A
mensagem: *"Atestado de saúde ocupacional vence — informe até quando vale."*

**Causa:** o tipo ASO está marcado como "vence" no catálogo, e
`arquivo.service.arquivar` recusa documento que vence sem validade. O portal
não pergunta validade (nem deveria: o papel não traz). No pedido de admissão,
pedido e papéis gravam na mesma transação — o ASO derrubava o pedido inteiro.
O mesmo valia para a devolução de ASO (demissional/retorno) pelo portal.

**Decisão minha, a confirmar com ele:** `VALIDADE_PADRAO_MESES = {"ASO": 12}`
— em branco, a validade é a data do exame (ou a do envio, quando não há) +
12 meses, gravada com a observação "validade estimada… corrija se o PCMSO
disser outro prazo". Por quê 12: NR-7, o periódico é anual para quem tem risco
ocupacional, que é o caso da obra; o aviso de vencimento continua funcionando.
As telas do ERP (Documentos da pessoa e Arquivo) deixaram de exigir a data
para o ASO e dizem a regra. Os outros tipos que vencem continuam exigindo.

### 26/11/2026 (4) — O MODAL-PONTE DA PESSOA: uma janela, todas as abas, de qualquer tela

**Ele, cobrando pela terceira vez o mesmo assunto (13/11, 17/11, 18/11):**

> *"a conexão entre as telas de cadastro continua ruim (…) todas as telas que
> têm relação com a pessoa, eu poder abrir de um único local, e esse ambiente
> ser partilhado em todas as áreas que se relacionem com o colaborador (…)
> Eu já havia pedido isso, mas ainda não tá bom, tá cheio de furos."*
> E: *"Em resumo essa nova tela seria apenas uma ponte para as demais telas.
> Abre um modal com todas as abas (…) Mas tudo abrindo dentro do mesmo modal."*
> E: *"na parte de operadores (…) não é todo mundo quem pode visualizar. Isso
> tem que estar atrelado ao perfil do usuário."*

**POR QUE OS CONSERTOS ANTERIORES NÃO FECHARAM:** havia TRÊS fichas da mesma
pessoa (a do ponto, em `gestao.html`, mostrada num quadro; a `ficha()` de
Colaboradores, com Resumo/Pagamentos/Documentos/Mensagens/Operador; e o
formulário completo `formulario()`), e CADA TELA tinha a sua própria cópia de
"janela com quadro" + escuta de mensagens. Cada conserto acertava um caminho e
deixava os outros. Um levantamento achou 15 furos: links com `target=_blank`
(Pedidos ao DP, Regras, Cargos), navegação para outra página (Arquivo,
Mensagens sem ponto), "Editar"/"Documentos" da ficha do ponto MORTOS em
Pedidos ao DP e em Mensagens, "Ver ficha" de Títulos sem o número da pessoa,
Operador inexistente na ficha do ponto e dependente de `configurar`, os
botões do ponto no alto de todas as áreas, `?pedido=` ignorado.

**O QUE FOI FEITO — UMA porta só:**
- `abrirPessoa(id, aba, extra)` em `erp_base.html` (vale em TODA tela do ERP,
  do ponto e da mensageria): um `<dialog>` com o nome e o resumo da pessoa no
  alto e as abas **Cadastro · Documentos · Demandas · Ponto · Pagamentos ·
  Mensagens · Operador**. Cada aba é a tela que JÁ EXISTE, embutida (sem
  menu), num quadro que fica carregado enquanto o modal está aberto. Atalho
  em HTML: `data-abrir-ambiente="ID"` (+ `data-ambiente-aba`).
- `GET /erp/api/pessoa/<id>/ambiente` (ação nova `abrir_pessoa`, implicada
  por `ver_pessoal` ou `ver_ponto`; catálogo: seção Colaboradores): o
  cabeçalho e QUAIS abas quem olha pode abrir — a regra de cada aba é a da
  tela dela (Operador = `gerir_usuarios`; Ponto = `ver_ponto`; Mensagens =
  `ver_mensagens`; Cadastro editável = `editar_colaboradores`, senão o
  resumo). Teste: o DP não vê Operador.
- Colaboradores embutida aceita `?mostrar=` e `?ambiente=1`:
  `/erp/colaboradores/cadastro/<id>` (cadastro | arquivos | demandas — o
  formulário sem as abas que viraram abas do modal) e a rota nova
  `/erp/colaboradores/pessoa/<id>` (resumo | documentos | pagamentos |
  mensagens | operador, para quem só vê). Dentro do modal, o que levava a
  outra tela troca de aba (`pedirAoAmbiente`): liberar acesso → Operador;
  "abrir o cadastro completo" → Cadastro; "ver o ponto" → Ponto.
- A ficha do ponto com `?area=ponto` vira a aba Ponto: só as abas do ponto
  (+ "Documentos assinados"), sem nome, sem "Fechar"; e, em qualquer modo, os
  botões do ponto (ajustar, compensação, atestado…) só aparecem na ÁREA do
  ponto — não mais em Mensagens/Cadastro (queixa dele).
- Entradas ligadas ao modal: lista e quadro de Colaboradores e `?editar=` /
  `?documentos=` / `?pessoa=`; Pedidos ao DP (abrir o cadastro, abrir os
  documentos para anexar, o nome da pessoa, "Ver o ponto" do desligamento);
  TODAS as telas do ponto (`abrirPessoaPainel` → modal, na aba Ponto e na
  sub-aba pedida); Mensagens; Arquivo; Regras do DP; Cargos; Títulos ("Ver
  ficha", agora com a pessoa); Férias (as duas listas); Configurações ›
  Operadores ("👤 ver a pessoa" — a lista de operadores passou a trazer o
  `colaborador_id`).
- Operador: a aba deixou de quebrar para quem gere operadores sem
  `configurar` (as obras vêm de `/erp/api/lancamento/dados`).
- Pedidos ao DP aceita `?pedido=ID` (a aba Demandas manda para lá).

**O que ficou como estava, e por quê:** o "abrir" de um pedido dentro de
Demandas ainda abre a tela de Pedidos numa aba nova (é outro objeto, não a
pessoa — agora pelo menos cai no pedido). "Imprimir o espelho" e "ver tudo no
painel das mensagens" também abrem aba nova (impressão e painel geral). O
aplicativo do celular (`ponto/app.html`) não usa o modal — é outra tela. As
fichas antigas (`dlg-unica`, `dlg-ponto`, `dlg-ficha`) ficaram no código como
reserva, sem porta que leve a elas; tirar é proposta, não feito.

Conferido no navegador com banco de teste: as sete abas, a entrada por
Pedidos ao DP, pelo Ponto, por Operadores e pela lista, sem erro de
JavaScript e sem aba nova aberta.
### 26/11/2026 (4) — ⚠️ A fila de acesso ao portal não aparecia em Operadores

**Ele:**

> *"Algo errado na parte de operadores. Aparece a pendência em Pessoal, clico,
> sou remetido pra Operadores, mas não abre a tela pra liberação e confirmação
> do perfil. Tampouco se eu clicar em adm e operadores, não vejo quem tá
> pendente."*

**A causa, e ela é de UMA LINHA:** `carregarFilaDoPortal()` — a chamada que
busca a fila — tinha ido parar **dentro do "Salvar" do formulário de PERFIS**,
em `erp_config.html`. O cartão "Pedidos de acesso ao portal" só nascia se
alguém abrisse um perfil de acesso e salvasse. Em toda abertura normal da tela
a fila simplesmente **não era buscada**.

⚠️ **E não havia erro nenhum.** O cartão nasce com a classe `oculto` e só sai
dela quando a fila chega; sem a chamada, ele ficava invisível, em silêncio. A
tela parecia funcionar. Foi preciso o dono tropeçar para alguém notar — e isso
levou **um dia inteiro** desde a publicação (25/11).

**O segundo sintoma era outro defeito, não o mesmo:** o link "Liberar em
Operadores" era `/erp/configuracoes#usuarios`, **igual para todas as pessoas da
fila**. Mesmo com o cartão aparecendo, quem clicava na pendência de alguém
chegava numa lista e tinha de achar a pessoa de novo. Agora o link leva o
número do pedido (`?pedido=N`) e, do outro lado, a confirmação **abre sozinha**:
confere o e-mail, cria o acesso, manda o convite e abre o cadastro do operador
para escolher perfil e obras — que é o que ele pediu em 24/11.

#### A lição que vale mais que o conserto

**Este é o terceiro defeito desta classe em três dias**, e os três têm a mesma
cara: uma ou mais linhas coladas **dentro de uma função**, quando deveriam
estar na abertura da tela. Começam na coluna zero, o arquivo continua válido, o
navegador não reclama — e o código simplesmente não roda.

Há um irmão ainda de pé, encontrado de passagem e **não consertado** (não foi
pedido): em `erp_config.html`, as linhas `carregarDepara()`,
`carregarOperadores()`, o registro do botão **"+ Novo operador"**, o do
**"Instalar de-para"** e `carregar()` existem **duas vezes** — uma correta, na
abertura, e outra **dentro do clique de "Aplicar atualizações do banco"**.
Efeito: depois de aplicar as migrações, "+ Novo operador" abre **dois**
diálogos, porque ganhou um segundo ouvinte. É pequeno, mas é real.

**O teste que ficou** (`tests/test_tela_da_fila_de_acesso.py`) trava os dois
defeitos: a fila tem de ser carregada na sequência de abertura, não pode estar
dentro do Salvar de perfis, e o link de Pessoal tem de levar o pedido.

⚠️ **O que o teste NÃO faz, e está escrito nele:** ele não entende JavaScript.
Escrevi primeiro um contador de profundidade de chaves e **ele não funcionou**
neste arquivo — o template mistura Jinja, crases com HTML dentro e expressões
regulares, e a conta sai errada. **Provado: com o defeito de volta, o contador
dizia que estava tudo bem.** Troquei pela conferência simples, e provei que
essa pega (2 testes falham com o defeito, 3 passam sem ele). Uma conferência
que mente é pior que nenhuma.

**Arquivos compartilhados mexidos:** `templates/erp_config.html` (a tela de
Configurações, que todas as áreas usam) e `templates/erp_colaboradores.html`.
**Sem migração de banco.**

---

### 26/11/2026 (3) — Autônomo mensalista exige o salário do mês; salário e diária em destaque no atendimento

Ele: *"para o colaborador Autônomo Mensalista, o campo Salário do Mês se torna
obrigatório, pois ele recebe não é por diárias, mas sim por um valor
pré-determinado por mês (…) Exibir esse campo e dar destaque a ele, pois é uma
informação sensível. Dar destaque também ao Valor da Diária, que também deve
aparecer na tela de atendimento do autônomo (RPA)."*
- `obrigatorios_se` CADASTRO: `AUTONOMO_MENSALISTA` → `valor_mes`; a pergunta
  "diarista ou mensalista" some para ele (`ocultos_se`) e `traduzir_do_pipe`
  grava `pagamento = MENSALISTA`. O rótulo `valor_mes` virou "Salário do Mês".
- Tela do DP: faixa amarela com "Salário do mês" e/ou "Valor da diária" no
  alto do pedido e dentro da janela de Atender (`destaqueDoValor`).
- Pedido já aberto de autônomo mensalista sem o valor: não é barrado
  retroativamente; o DP corrige pelo "Corrigir os dados".

### 26/11/2026 (2) — Os diaristas da Análise de SPs passam a ver quem foi admitido pelo ERP

Fecha a lacuna de 25/11/2026 (6). Feito a pedido dele neste chat; o registro
completo está em `analisesps/HISTORICO.md` (26/11/2026). Aqui no ERP só mudou
`pessoas.para_folha`, que ganhou o filtro `cpfs`.

### 26/11/2026 — Subtítulo nos pedidos; o desligamento de prestador diz como saiu

Ele: *"quando se trata de admissão, a gente colocar o tipo de vínculo e o tipo
de contrato como subtítulo, só para você bater o olho (…) desligamento,
colocar o tipo de desligamento (…) eu clico e não aparece, só diz assim, data
de saída e observações."* Na alteração de cargo: *"é um pleito pequeno, tá ok."*
- `pessoal_solicitacoes.resumo`: admissão/readmissão/admissão de prestador →
  vínculo · contrato; desligamento → a forma (e, no pedido de demissão, "sai de
  imediato"/"trabalha o aviso"; "continua como prestador" quando for). Aparece
  embaixo do título do pedido e embaixo do tipo na LISTA de solicitações (sem
  consulta a mais: `d.dados` vem na mesma leitura).
- **O porquê de "só data de saída e observações":** o pedido era de
  PRESTADOR, e o ramo PRESTADOR do desligamento não perguntava a forma (as da
  CLT não servem). Ganhou `saida_prestador` (obrigatório): "A pedido do
  prestador", "Pela empresa", "Fim do serviço ou do contrato". Pedido antigo de
  prestador fica sem — o subtítulo só não aparece.

### 25/11/2026 (8) — As testemunhas da recusa assinam na tela, com CPF; a trava da recusa passa a valer nas duas portas

Ele: *"faz as testemunhas assinarem na tela com CPF."* Ao fazer, achei que a
central de assinaturas do APLICATIVO DO PONTO (`ponto/app_documentos.py`)
também chama `termos.registrar_recusa` — a trava de (7), posta só na rota do
portal, era contornável por lá. As duas regras foram para
`core/termos.registrar_recusa`, que serve às duas portas:
- `TIPOS_SEM_RECUSA` (pedido de demissão, autorização de desconto) — o portal
  só lê a lista para não oferecer a opção.
- `_testemunhas`: duas, cada uma com nome completo, CPF válido e assinatura com
  o dedo; CPFs diferentes entre si e diferentes do de quem recusou. O PDF da
  recusa traz nome, CPF e a assinatura de cada uma; o banco guarda nome e CPF
  (a imagem vai só no PDF).
- Telas: o portal (`erp_portal.html`) e o aplicativo do ponto (`ponto/templates/
  ponto/app.html`, aba "Recusou" dos documentos da equipe) ganharam, por
  testemunha, CPF e um quadro de assinatura.
⚠️ `core/termos.py` e a tela do aplicativo do ponto são arquivos que o chat do
PONTO também mexe — registrado no `ponto/HISTORICO.md`. As telas não foram
vistas num celular; o servidor tem teste (inclusive o PDF com as duas
assinaturas).

### 25/11/2026 (7) — A recusa de assinar não vale no pedido de demissão nem na autorização de desconto; guia do PIN

Ele perguntou se a recusa de assinatura já existia. Existia (portal: motivo +
nome de duas testemunhas; o DP valida), mas valia para QUALQUER documento — e a
recusa validada conta como "concluído" (`termos.concluido`). No pedido de
demissão isso deixava a rescisão ir à contabilidade sem a carta (contra a
decisão do mesmo dia), e na autorização de desconto deixava o desconto seguir
sem autorização (CLT art. 462). Agora `portal.TERMOS_SEM_RECUSA` trava os dois:
a rota recusa, e a tela troca a opção por "avise o DP". A trava NÃO está em
`core/termos.py` porque a central de assinaturas do ponto usa o mesmo arquivo.
Não conferi se já existe em produção alguma recusa validada desses dois tipos.

Limite que ficou dito a ele: as testemunhas da recusa são só NOMES digitados —
não assinam, não têm CPF. Proposta (não feita): assinatura das testemunhas na
tela ou o caminho do papel com as assinaturas delas.

Guia do PIN em `orientacao/` (página 1 para o colaborador, página 2 para o DP e
o administrativo; PDF, imagem e texto de WhatsApp), mais uma mensagem curta
sobre a importância do PIN (`mensagem_importancia_do_pin.txt`).

### 25/11/2026 (6) — A admissão NÃO é mais lançada na planilha nem no Pipefy

Confirmado pelo dono: *"não lança mais"*. Consequência: o cálculo dos
diaristas da Análise de SPs, que lê só a cópia da planilha
(`analisesps.colaborador`), não enxerga quem foi admitido só pelo ERP — os dias
entre o início e a admissão ficam sem pagamento pelo sistema. O ponto não tem
o problema (lê `public.colaboradores`). A troca de fonte é da área da Análise
de SPs (`pessoas.para_folha` já entrega as duas datas); ficou como tarefa
sugerida ao dono, não feita aqui.

### 25/11/2026 (5) — Alteração de cargo com convenção e piso; a recusa vira alerta na entrada do portal

**Alteração de cargo.** Ele: *"a obra faz o pleito de alteração, ela vai
indicar o cargo e no DP, na hora de ele encaminhar para a contabilidade, ele tem
que selecionar a convenção e automaticamente aparecer valor (…) Cargo,
convenção e valor."* Os campos do DP eram só "cargo deferido" e "salário" — sem
convenção, a janela não tinha de onde puxar o piso (a mesma mecânica da
admissão, que já funcionava). Entrou `convencao_id` nos campos do DP; a janela
abre com o cargo pleiteado e a convenção ATUAL da pessoa (`pessoa_convencao_id`
no `ler`), e o piso entra sozinho. O e-mail à contabilidade ganhou a linha
"Convenção" (`contabil_processo._dados_do_pedido` → `convencao_nova`).

**Recusa.** Ele: *"uma recusa é algo mais crítico (…) o natural é ser atendido.
(…) o ideal é que a pessoa, na hora que ela logasse no portal, ela já se
deparasse com aquela mensagem, aquele alerta de recusa."* Antes: a recusa só
virava etiqueta vermelha no fim de "o que você pediu", com o motivo — sem
alerta, sem aviso. Agora: caixa vermelha no ALTO do portal, com o pedido, a
pessoa e o motivo, até quem pediu tocar em "Entendi". O "visto" é um evento na
trilha (`QUEM_PEDIU_VIU_A_RECUSA`, sem migração); o DP vê, no pedido, "quem
pediu viu a recusa em…" ou "ainda não abriu o portal desde a recusa". Só quem
abriu o pedido vê o alerta e marca o visto (`portal.ciente_da_recusa`; de outro,
404). Aviso no celular na recusa NÃO foi feito — ficou como oferta a ele.

### 25/11/2026 (4) — Data de início ≠ data de admissão: o DP confirma a admissão ao atender

Ele: *"não necessariamente a data de início ela é igual à data de admissão, por
questões de fechamento de folha (…) a gente gosta de admitir no primeiro dia ou
no 16º dia, para poder a pessoa entrar dentro da quinzena. E aqueles dias entre
a data de início e a admissão a pessoa paga na diária."* E: *"o que vale para a
contabilidade (…) é a data de admissão. A data de início não importa."* (A
mensagem dele chegou cortada em "a data de admissão pode vir já pré-preenchida
com a…" — entendi "com a data de início", e foi o que fiz.)

**O que estava errado:** o pedido só tem a data de início; o pré-cadastro e a
readmissão copiavam essa data para a admissão, e o DP não tinha onde trocá-la
no atendimento. O e-mail de registro da carteira saía com a data de início.

**O que mudou:**
- "Data de admissão (a da carteira — vale para a contabilidade)" entrou nos
  campos do DP ao atender a Admissão de Colaborador, a readmissão e a Admissão
  de Prestador (prestador → CTPS). Vem preenchida com o início; a dica mostra
  o início e o próximo dia 1º ou 16 ("os dias entre um e outro são diária").
  Não aparece para quem entra como prestador.
- O cadastro guarda as duas: `data_inicio` (da obra) e `admissao` (do DP).
  `pessoas.readmitir` deixou de forçar as duas iguais. `pessoas.salvar`, ao
  trocar a admissão, leva junto o vínculo aberto que tinha a data antiga
  (senão férias e rescisão contariam do dia errado).
- O e-mail à contabilidade já usava `admissao` — agora ela é a certa.

**A conferência que ele pediu, no cálculo dos diaristas (Análise de SPs):**
está certo. A regra é dia a dia (`analisesps/folha_vinculo.classificar_dia`,
tradução da fórmula da coluna AH da Mobponto): do início até a véspera da
admissão é DIÁRIA; da admissão em diante é CTPS e sai da lista dos diaristas.
Sem pagamento dobrado, sem dia perdido. **MAS ela lê a planilha "Registro de
Colaboradores"** (cópia em `analisesps.colaborador`, alimentada pelo Pipefy),
**não o ERP.** A admissão feita só pelo ERP não chega lá sozinha — a
pergunta ao dono sobre isso está na resposta deste dia. Quando o ERP virar a
fonte, `pessoas.para_folha` já entrega as duas datas (`data_inicio`,
`data_admissao`). Não mexi na Análise de SPs.

Pontos de atenção do cálculo, registrados para quando o ERP virar a fonte:
dia de ponto ANTES do início cai como CTPS e é descartado sem aviso; a diária
de CTPS só sai se o "Tipo" for exatamente "CTPS"; sem admissão e CLT, os dias
ficam "sem decidir".
### 25/11/2026 (4) — O manual do Portal da Obra: online e em PDF

**Ele:**

> *"Preciso criar um manual do portal de solicitações com o que temos até
> então. No padrão do manual do ponto. Clique pra visualizar online e ainda
> possibilidade de baixar pdf. Subdividir ele pelas áreas e explicar pra que
> serve e como ele funciona."*

**O que existe agora**, no mesmo desenho do manual do ponto (que está de pé
desde 15/10/2026 e já provou que funciona):

| | Onde |
|---|---|
| A página | `/erp/portal/manual/` (e `/erp/portal/manual`, que redireciona) |
| O PDF | `/erp/portal/manual.pdf` — 23 páginas A4 |
| Os arquivos | `app/apps/erp/manual_portal/` (index.html + `telas/` + o PDF) |
| Os links | **📖 Manual** na barra azul do portal (sem rolar) e no pé da página |

#### ⚑ ELE MUDOU DUAS COISAS NO MESMO DIA, e as duas são a mesma frase

> *"Eu não entendi bem exatamente onde é que está o link para acesso ao
> manual. Mas eu acho que o ideal é na tela depois do login, né? Você loga,
> aí a tela de entrada e nela a coisa, porque não fica exposto esse manual.
> Só para quem tem acesso."*

**1. O link subiu para o alto.** Ele estava só no PÉ da página, e o dono não
achou. Link que a pessoa precisa procurar é link que não existe. Agora está na
barra azul, visível na primeira tela depois de entrar — e continua no pé, para
quem rolou a página inteira e ficou com dúvida. São dois caminhos para a mesma
porta, na mesma tela: não é o "cardápio de portas" que a regra proíbe.

**2. O manual DEIXOU DE SER PÚBLICO.** Nasceu público, no desenho do manual do
ponto. As quatro rotas passaram a exigir login (`ver_erp`, a ação mais baixa
que existe: qualquer um que entre no sistema lê). O link saiu da tela pública
de **criar o acesso**, que é de quem ainda não entrou.

⚠️ **A TRAVA DE VERDADE NÃO É O DECORADOR — É A PASTA.** O manual morava em
`static/manual_portal/`, e o `static/` do blueprint é servido pelo Flask em
`/erp/static/...` **sem passar por login nenhum** (é onde vivem o CSS e os
ícones). Enquanto esteve lá, `/erp/static/manual_portal/index.html` respondia a
qualquer um, e o login das rotas seria encenação. **Conferido no navegador:
respondia mesmo, 200.** Por isso a pasta mudou para `app/apps/erp/manual_portal/`,
fora do `static/`, e há teste travando o retorno dela.

⚠️ **O QUE ISSO CUSTA, e está dito porque é real:** quem está criando o
primeiro acesso **não consegue mais ler o manual** — e é a parte 1 que explica
justamente aquela tela. Quem travar na porta depende de alguém mandar o PDF.
Foi escolha dele, com o motivo dele: o manual conta como a empresa trabalha por
dentro, e isso não precisa ficar aberto na internet.

**Por que o manual do PONTO continua público e isso não é incoerência:** lá o
manual ensina o primeiro acesso de quem nunca teve senha — não há login a
exigir. Aqui o acesso já existe antes de a pessoa precisar do manual.

#### Dois defeitos que a homologação pegou ao fechar o manual

Nenhum dos dois tem a ver com o pedido dele — apareceram porque, ao exigir
login, o manual passou a ser **tela do ERP** e entrou nos testes que toda tela
do ERP enfrenta. Valem registro porque custariam caro soltos:

1. **A página não tinha `<body>`.** Ela nasceu copiando o esqueleto do manual
   do ponto, que também não tem — o navegador fecha sozinho e ninguém nota. A
   homologação exige, e está certa. Agora o manual tem `</head><body>…</body>`.
2. **O teste de homologação quebrava no PDF.** Ele lê toda resposta como texto
   UTF-8 e procura `<body`; o PDF é binário e estourava no primeiro byte. Não
   era defeito do manual: o teste supunha que toda rota de TELA devolve
   página. Agora ele olha o `Content-Type` e, no que não é HTML, confere o que
   faz sentido (abriu 200, não jogou ninguém para o login). **Mexe num
   arquivo que serve o ERP inteiro** — vale para qualquer rota futura que
   entregue arquivo.

**Subdividido pelas áreas, como ele pediu**, e as fechadas entram também: 1
entrar · 2 a tela inicial · **3 Colaboradores (os 14 pedidos, grupo a grupo)**
· **4 Suprimentos** · **5 Pagamentos** · **6 Diário de obra** · 7 pendências
(assinar e devolver) · 8 avisos · 9 acompanhar · 10 quem vê o quê · 11 pode e
não pode · 12 mensagens da tela · 13 dúvidas.

⚑ **Por que a área FECHADA ganhou parte própria no manual:** é a mesma razão
pela qual ela aparece no portal (`core/portal.py`). Manual que pula Suprimentos
faria a obra achar que nunca vai existir — e continuar pedindo material por
WhatsApp, que é o que se quer acabar. A parte dela diz uma frase: *continue
pedindo como você pede hoje*.

**As 17 telas são de um banco de teste**, com nomes, CPFs e obra **inventados**
— nenhuma pessoa de verdade entra no repositório.

#### O que foi feito para o manual NÃO envelhecer em silêncio

É o risco de verdade deste trabalho, e o manual do ponto já viveu isso
(*"ao mudar uma tela ou uma regra que o colaborador vê, o manual fica velho"*).
Três coisas, porque lembrar não é um plano:

1. **`tests/test_manual_do_portal.py`** quebra quando uma **área** nova ou um
   **tipo de pedido** novo não aparecem no manual, quando a conta de pedidos
   escrita nele não bate com a tela, quando uma imagem citada não existe, e
   quando uma área fechada é descrita como aberta. Já pegou uma tela sobrando
   na pasta.
2. **`app/apps/erp/scripts/semear_manual_portal.py`** monta de novo o portal
   cheio (obra, equipe, pedidos em quatro situações, pendências, avisos e um
   aviso prévio para assinar) num banco de teste. **Recusa qualquer banco sem
   "teste" no nome.** Sem ele, refotografar custa meia hora de dado montado à
   mão — e é esse custo que faz manual morrer.
3. **`app/apps/erp/scripts/imprimir_manual_portal.js`** reimprime o PDF da
   própria página. O PDF é cópia: mudar a página e não reimprimir deixa os
   dois diferentes, e **nada acusa** — está anotado em `PERGUNTAS.md` como
   limite conhecido.

#### O que o teste NÃO alcança, e fica dito

Ele confere **nomes e contas**, não redação. Tela que muda de jeito sem mudar
de nome passa batida — por exemplo, se o botão "Enviar o pedido" virar outra
coisa, ou se a ordem dos blocos do portal mudar de novo (mudou em 23 e em
24/11). Quem mexer no portal continua tendo de olhar a parte correspondente.

⚑ **O manual já nasceu tendo de alcançar a `main` — e isso prova o risco
acima.** Entre escrever e publicar, outros chats publicaram três mudanças que
a obra VÊ, e as três entraram no texto antes de o manual subir: **quem libera
o acesso ao portal é o ADMINISTRADOR** (era "o DP libera", e o teste de nomes
não pegaria isso), a **carta do pedido de demissão** passou a ser sempre
exigida, e a leitura de documentos passou a aceitar **PDF, foto grande, foto
de iPhone e a certidão de nascimento do dependente**. As 17 telas foram
refotografadas contra a `main` e comparadas pixel a pixel com as antigas:
três tinham mudado.

**Arquivos compartilhados mexidos** (importa para quem roda outro chat do
ERP): `routes.py` (quatro rotas novas, junto da `pagina_portal`),
`tests/test_permissoes_rotas.py` e `PERGUNTAS.md`. Mexidos também
`templates/erp_portal.html` (o link no pé) e
`templates/erp_primeiro_acesso_portal.html` (o link antes de entrar).
**Sem migração de banco.**

---

### 25/11/2026 (3) — Três decisões dele: carta sempre, ponto na hora, foto de iPhone

Ele: *"Pedido de demissão tem que ter carta de pedido sempre, seja pelo painel,
seja anexado. A admissão pedida pelo portal, sim, o cara imediatamente já pode
bater ponto. Foto de iPhone no portal, sim, tem que aceitar também."*

- **Carta sempre** (fecha a "decisão minha, a confirmar" de 24/11 (5)). As
  duas portas continuam: a carta anexada pela obra, ou o texto que a pessoa
  assina pelo portal (ou no papel, fotografado — plano B do termo). O que
  mudou é que **não há terceira**: no pedido de demissão, o passo "Pedido de
  demissão assinado" não aceita mais "feito por fora do sistema" nem "não se
  aplica" (`desligamento_processo.marcar` recusa; a tela esconde o link pelo
  `sem_marca_manual`), e a trava da rescisão diz "a carta ainda não voltou".
  O texto do portal deixou de dizer "(opcional)": diz que uma das duas é
  obrigatória. Marca manual feita ANTES disto continua valendo (não mexi em
  dado gravado).
- **Ponto na hora:** já era assim — o pré-cadastro da admissão pedida pela obra
  bate ponto antes de o DP atender. Nada mudou no código; fica registrado que
  é a decisão dele, não um descuido. Quem não for admitido sai pelo
  "Cancelado", que conta como desligado e corta o ponto.
- **Foto de iPhone (HEIC):** dependência nova `pillow-heif`, com o ok dele.
  `core/comum/fotos.py` converte para JPG na chegada dos quatro envios do
  portal; o leitor por IA também abre HEIC. Ver `CONTEXTO.md` §9, 25/11/2026.
  Não testado com um iPhone de verdade: o teste gera um HEIC na hora.

### 25/11/2026 (2) — Liberar o acesso ao portal é do administrador; o DP só vê a fila

Ele: *"o portal não é só para o DP (…) quem é para fazer a liberação tem que
ter acesso à parte de operadores (…) dizer o tipo de pessoa, o tipo de obra
(…) isso não é o DP quem vai fazer"*; e, ajustando a proposta: *"o DP pode ser
avisado. É bom que ele visualize (…) ele só não vai ter o botão (…) para o
administrador, tanto no aviso no celular como na tela de início do ERP."*
- `liberar_acesso_portal` → só ADMIN (e quem gere operadores, por
  implicação). Ação nova `ver_pedidos_de_acesso` (ADMIN e DP) para VER a fila.
  A seção "Acesso ao portal" ganhou LER (ver) além de EDITAR (liberar).
  **Migração 128**: o perfil pronto "Departamento pessoal" desce de EDITAR
  para LER nessa seção.
- **Configurações › Operadores** tem agora, no topo, o bloco "Pedidos de
  acesso ao portal (N)" com Liberar (confirma o e-mail e abre o cadastro do
  operador já com a pessoa, para perfil e obras) e Recusar (com motivo).
- **Colaboradores** (DP): a fila continua aparecendo, só leitura, com
  "quem libera é o administrador" (para o ADMIN, um link "Liberar em
  Operadores").
- **Tela de início**: cartão "N pedidos de acesso ao portal esperando
  liberação", só para quem libera, levando a Operadores.
- **Aviso no celular**: `pedidos_de_portal.avisar_administradores`, no pedido
  NOVO (repetido e correção de e-mail não avisam), a cada ADMIN ativo com
  telefone ou CPF, pela mensageria com o tipo novo `erp.acesso_portal`
  (`mensageria/core.py` — registrado lá).

### 25/11/2026 — Dependente com certidão de nascimento: reconhecida, guardada como do dependente e lida para o quadro dele

Ele, cadastrando uma criança: *"ele só tem certidão de nascimento e o sistema
tá exigindo RG"*; e *"o sistema tá identificando como se fosse documento do
titular (…) e ele não tá lendo o documento e preenchendo também não."*
Três defeitos juntos:
- A leitura em lote (`documentos_de_pessoa.ler_varios`) não conhecia certidão:
  `TIPOS_RECONHECIDOS` e a instrução ganharam DOC-DEPENDENTE (certidão de
  nascimento ou casamento), e a instrução diz que na certidão o nome é o de
  quem nasceu, não o dos pais.
- O "diga o que é este arquivo" do portal escondia "Documento do dependente";
  agora aparece no pedido de dependente. Nesse pedido, um RG também conta
  como documento do dependente — e é GUARDADO como DOC-DEPENDENTE, não como a
  identidade do titular.
- A leitura preenchia só os campos do formulário comum; o dependente vive em
  quadros repetidos. Agora o que a leitura achou vai para o primeiro quadro
  sem nome (nome, nascimento e, pela certidão, parentesco Filho/Cônjuge), só
  em campo vazio, e o recado pede para conferir. Não toca nos dados do
  colaborador.
- **Vários dependentes de uma vez** — ele: *"pode ser que eu esteja
  cadastrando mais de um dependente."* No pedido de dependente cada documento
  é lido SOZINHO (a leitura em lote supõe uma pessoa só) e preenche o quadro
  de um dependente. Custo: uma leitura de IA por documento, e não uma por lote.
- **O funcionário pela certidão** — ele: *"o ideal era que ele conseguisse
  buscar o nome do funcionário na hora que eu colocasse o documento. Aí, se
  não, a pessoa fazia a pesquisa e selecionava."* A certidão traz mãe e pai;
  nome IGUAL a um só colaborador do alcance de quem pede → escolhido; parecido
  ou vários → a lista aparece; nada → a busca de sempre. Nunca troca quem já
  foi escolhido. Um recado só no fim diz o que foi preenchido.
- **E a leitura nem acontecia** (mesmo dia, ele: *"a IA não tá conseguindo
  fazer a leitura"*, com "não consegui ler"): as duas leituras de
  `documentos_de_pessoa` mandavam o arquivo CRU como imagem. PDF cru a IA
  recusa (certidão chega muito em PDF), e foto de celular inteira estoura o
  tamanho. Agora usam o preparo do `documentos/leitor.py`: PDF vira PNG (até 2
  páginas por arquivo) e foto é reduzida a 1800 px. Isso vale também para a
  admissão. NÃO coberto: foto HEIC de iPhone (o Pillow não abre sem uma
  biblioteca a mais — dependência nova, perguntar) e o teto de IA da pessoa
  (se ele estourar, a leitura também volta "não consegui ler").
- Conferido no navegador com respostas simuladas (dois documentos, dois
  quadros preenchidos com parentesco Filho, a mãe achada). Não verificado com
  uma certidão de verdade (a leitura usa a IA).

### 24/11/2026 (5) — Pedido de demissão: "sai de imediato ou trabalha o aviso" é da obra; a carta anexada vale como assinada

Ele: *"o mais comum é que o colaborador peça para sair de imediato (…) o campo
data do aviso prévio está obrigatório (…) vamos ajustar para poder a gente
trabalhar de uma forma ou de outra"*; *"pode ser que a pessoa na obra já tenha
feito a cartinha e a gente vai anexar ao pedido"*; e sobre o texto gerado
para assinar: *"acho que esse fluxo não se encaixa bem aqui, já que é o
colaborador que está pedindo."*
- No pedido de demissão (e só nele, `visiveis_se`), a obra responde **"O
  colaborador vai trabalhar o aviso?"** — "Não — sai de imediato (pede
  dispensa do aviso)" vem primeiro. Obrigatório nessa forma. Saiu dos campos
  do DP (o DP corrige se precisar). A data passou a se chamar "Data do aviso
  prévio (no pedido de demissão, a data do pedido)" — ela continua
  obrigatória: é o dia em que a pessoa pediu, base da rescisão.
- **A carta** (portal, opcional, só no pedido de demissão): anexada, entra
  como documento "Pedido de demissão assinado" do pedido. No atendimento,
  `desligamento_processo.gerar_termo` acha a carta e a registra como o
  documento assinado (no papel, já validado pelo DP que atendeu) — a pessoa
  NÃO assina de novo e o processo segue (`termo_voltou`). Sem carta, o
  sistema gera o texto e a obra colhe a assinatura no portal, como antes.
- **Decisão minha, a confirmar com ele:** mantive o texto gerado para quando
  não há carta. A lei pede o pedido escrito e assinado pela pessoa; o texto
  gerado é o "papel pronto" que ela lê e assina no celular. A alternativa
  seria exigir a carta sempre.
- A tela do formulário no portal NÃO foi vista no navegador (o mecanismo de
  mostrar/esconder é o mesmo dos outros pedidos; o servidor tem teste).

### 24/11/2026 (5) — Aba "Operador" na ficha da pessoa, com o MESMO formulário

**Ele:**

> *"Quando eu entro no cadastro de um colaborador em pessoal, eu queria ter
> acesso à parte de operadores, para editar o cadastro dele, ou seja, ter a
> aba lá, operadores (…) da mesma forma que tem lá cadastro, ponto,
> mensagens, aí ter operador, aí clicar e abrir o cadastro operador. **Mas sem
> fechar o modal inicial**, permitindo voltar para ver as outras configurações
> da pessoa."*

**O que mudou:** a ficha da pessoa ganhou a aba **Operador**, ao lado de
Resumo, Ponto, Pagamentos, Documentos e Mensagens. Ela abre o cadastro de
operador inteiro — perfil, perfis acrescentados, obras, cargo, fundo fixo,
senha, situação — **dentro da ficha**. Salvar **não fecha nada**: o aviso
aparece ali e dá para voltar para as outras abas.

**Só para quem gere operadores.** É a mesma alçada que a tela de
Configurações exige; não pode ser menor só porque o caminho é outro.

#### ⚑ A DECISÃO QUE IMPORTA: é o MESMO formulário, não uma cópia

O formulário morava dentro do `erp_config.html` (470 linhas). Copiá-lo daria
**duas telas de cadastro de operador**, e no primeiro ajuste uma ficaria para
trás — a regra dele de 17/11 ("um cadastro, uma porta") e a mesma lição da
tela de fases que nasceu e morreu em 24/11.

Então ele saiu para **`erp_operador_form.html`**, e as duas telas fazem
`{% include %}` do mesmo arquivo. Ganhou dois parâmetros:

- `alvo` — onde desenhar (sem ele, a janela de Configurações, como sempre);
- `aoSalvar` — o que fazer depois (antes chamava `carregarOperadores()`
  direto, função que só existe numa das telas: seria "is not defined" na
  outra).

**Há teste travando isso** (`test_o_formulario_do_operador_mora_num_lugar_so`):
ele acusa se alguém declarar `formOperador` fora do arquivo compartilhado, ou
se uma das duas telas deixar de incluí-lo.

#### A aba NÃO vira uma segunda porta para criar acesso

Pessoa sem operador ligado vê um recado explicando e um botão para o cadastro
completo — **liberar acesso continua sendo só na aba Endereço**, onde está o
e-mail que vira o login. Duas portas para criar acesso é exatamente o que ele
cobrou em 17/11.

#### Dois consertos que vieram de arrasto

1. **A ficha não sabia se a pessoa tem acesso.** O `usuario_id` não vinha no
   que a ficha carrega, então a aba achava que ninguém tinha operador.
   Achado dirigindo a tela, não por teste.
2. **As vigias de tela não enxergavam `{% include %}`.** Elas liam o arquivo
   cru, então o formulário incluído era invisível para elas e toda vigia
   acusava "chama função que não existe". Agora resolvem o include **no
   lugar** — importa que seja no lugar, e não no fim: o include fica DENTRO
   de um `<script>`, e jogado no fim cairia fora de qualquer bloco.

**Arquivos compartilhados mexidos** (importa para quem roda outro chat do
ERP): `erp_config.html`, `tests/test_telas_javascript.py` e
`core/pessoal.py`. Nasceu `templates/erp_operador_form.html`.

⚑ **A junção com a `main` teve de ser feita à mão, e isto vai acontecer de
novo:** enquanto este formulário mudava de lugar, dois commits da `main` (a
entrada (3) e a (4), logo abaixo) mexiam DENTRO dele — "cargo base", "a obra
do ponto + as marcadas", "confere equipamentos" e a lista de obras que volta a
aparecer. O Git não tinha como casar as duas coisas: um lado trocou 504 linhas
por um `include`, o outro editou aquelas 504 linhas. As quatro mudanças deles
foram levadas para dentro de `erp_operador_form.html` uma a uma, com os
comentários que explicam cada decisão. **Quem for mexer no cadastro do
operador agora mexe num arquivo só** — era justamente esse o ganho.

---

### 24/11/2026 (4) — Toda lista de caixinhas longa ganha busca; "responde" vira "confere equipamentos"; "a obra do ponto + as marcadas"

Ele: *"isso aí já é básico e já é para estar assim, nas regras gerais do
sistema (…) As obras não é pesquisável."* A busca automática da base só
cobria `<select>`. `erp_base.html` ganhou `aplicarBuscaEmCaixinhas`: toda
`.filtro-opcoes` com mais de 12 itens ganha o campo de filtro, sozinha, em
qualquer tela do ERP (quem já tem busca própria logo antes ou dentro é
respeitado; exceção com `data-sem-busca`). O que está marcado nunca some ao
filtrar. Isso alcança também os filtros laterais que não tinham busca
(credor, obra, conta nos títulos e pagamentos, etc.).

"Responde", ao lado de cada obra no operador — ele: *"é um termo que ninguém
nem entende"* — virou **"confere equipamentos"**, com a explicação: marcar a
obra é enxergar; conferir é receber todo mês a conferência dos equipamentos
locados daquela obra (e marca a obra junto). No cadastro da obra o bloco
continua "Quem responde por esta obra" (área de Obras, não mexi).

E o alcance: *"É a obra do ponto mais as obras marcadas abaixo."* — é o que
o sistema já faz; a opção dizia "Só as obras marcadas abaixo" e enganava.
Agora: "A obra onde bate ponto + as marcadas abaixo".

### 24/11/2026 (3) — Operadores: a lista de obras some de quem está em "só os lançamentos"; o "cargo (herança)" fica

Ele: *"no perfil da pessoa, não aparece a lista das obras para selecionar (…)
eu não consigo adicionar mais obras."* A tela só mostrava as obras com "tudo
das obras marcadas" — o administrativo de obra nasce em "só os lançamentos".
Isso fazia sentido quando a obra só valia para o financeiro; desde 24/11 ela
vale para o Pessoal, o portal e o diário. Agora a lista (e empresa/projeto)
aparece sempre que a pessoa não vê todas as obras, com o aviso de que no
financeiro continua valendo "só os lançamentos". O servidor já gravava as
obras em qualquer caso.

Ele também pediu para excluir o "Cargo (herança)", *"se não tiver outra
coisa"*. Tem: é ele que diz escritório × obra (`PERFIS_SO_PORTAL`) e decide o
acesso de quem não tem perfil escolhido. Ficou, com o nome "Cargo base" e a
explicação disso na tela.

### 24/11/2026 (2) — Portal: os botões no alto, as pendências agrupadas; a caixinha de tipos por assunto

Ele: *"Sempre manter os botões para solicitação na parte superior. E logo
abaixo (…) os avisos, o que já foi solicitado, o que tem pendente (…) para o
colaborador assinar (…) similar ao aviso da equipe. Para estar agrupado e a
gente poder expandir."* E: *"solicitação de férias, alteração de férias,
cancelamento de férias. Não tem como agrupar melhor (…)? Colocar o cancelar
solicitação de desligamento abaixo de desligamento."*
- Ordem do portal: **Abrir uma solicitação** → **Pendências da obra**
  (novo bloco; "Para o colaborador assinar" e "Documentos a devolver"
  recolhidos, com a quantidade em destaque) → **Avisos da equipe** → **O que
  você já pediu**. Antes, assinar e devolver ficavam abertos ACIMA dos botões.
  (O chat de Suprimentos tinha posto os dois "no alto" em 23/11; a decisão do
  dono agora é outra.)
- A caixinha "O que você precisa" vem com títulos (`portal.GRUPOS_DO_PESSOAL`):
  Admissão · Desligamento (o cancelamento logo abaixo) · Férias (as três) ·
  Afastamento · Dados e benefícios · Outros. A ordem é a dos grupos.
- Conferido com a tela montada no navegador (dados de exemplo).

### 24/11/2026 — ⚠️ VAZAMENTO: o administrativo de obra via o Pessoal da empresa inteira

Ele, depois de liberar administrativos pelo portal: *"estão vendo (…) as
pendências, as solicitações do DP. Uma determinada pessoa passou a informação
de 2 desligamentos (…) que ele não tem nada a ver."*

**A causa:** as telas do Pessoal usavam `obras_do_usuario`, que devolve "sem
filtro" para quem enxerga por AUTORIA ("só o que eu lancei"). Colaborador e
solicitação não têm autor que sirva de recorte, então o administrativo de
obra (padrão PROPRIOS) via a fila de solicitações, a lista e a FICHA de
qualquer colaborador, férias e pedidos à contabilidade da empresa inteira — e
o portal também. O aviso "readmissões não foram feitas" ia sem recorte
nenhum para qualquer um. É a mesma armadilha achada nas Locações em
11/09/2026 (`obras_de_registro_sem_autor`).

**O conserto:** `permissoes.obras_no_pessoal` — quem enxerga todas as obras
OU atende o DP (`atender_dp`) vê tudo; os demais, as obras deles (marcadas,
projeto, empresa, a do ponto). NÃO dava para usar só
`obras_de_registro_sem_autor`: o DP também está em autoria, e o "sem filtro"
era o que o deixava ver tudo — teria sido cortado. Conferido perfil a perfil:
só o ADMINISTRATIVO_OBRA muda. Aplicado em: fila e detalhe de solicitações,
readmissões pendentes, lista/busca/ficha de colaboradores, opções de obras do
cadastro, fila do cadastro, férias e períodos, pedidos à contabilidade, e o
portal inteiro (`portal.obras_que_alcanca`). Teste com banco reproduz o caso
(falha sem o conserto).

**Ainda com a mesma armadilha, em OUTRAS áreas (não mexi):** Arquivo
(`api_arquivo_donos`, `core/arquivo/service.py`), Diário de obra (quadro,
procurar, pendências — o portal usa), Suprimentos (`core/suprimentos/
solicitacao.py`, `compras.py`), lista de obras, agenda, notas e a lista de
despesas com colaborador (`core/pessoal.py::listar`). Cada uma precisa da
decisão da área: lá pode haver autor que sirva de recorte.

**E a decisão maior, no mesmo dia** — ele: *"tanto a parte do financeiro,
pessoal, ponto, suprimento, tudo, quem acessa é o pessoal do escritório (…) o
pessoal da obra (…) têm acesso ao portal (…) Isso em tudo."* E o diário: *"é
só para eles lançarem (…) olhar somente a obra deles e pode visualizar no
calendário."*
- `permissoes.PERFIS_SO_PORTAL = (ADMINISTRATIVO_OBRA,)` e `so_portal()`.
  No `_guarda_permissao`, TELA do ERP (GET fora de `/erp/api/` e de
  `/erp/portal`) para esse perfil leva ao portal, exceto
  `TELAS_DE_QUEM_E_DA_OBRA` (o diário, a folha do diário e o anexo). As APIs
  seguem pela ação de cada uma — é o que o portal chama.
- `pode_ver_obra` para esse perfil usa as obras dele (nunca o "sem filtro" da
  autoria): o diário, o calendário e a logo só da obra dele.
- O portal esconde "ERP completo"; a tela do diário, aberta pelo portal, não
  mostra os módulos do escritório.
- ⚠️ NÃO feito por perfil no banco: o cadastro de perfis junta, na mesma
  seção, "pedir ao DP pelo portal" e "abrir Solicitações no ERP". Separar
  mexeria em todas as áreas; a porta por perfil resolve sem isso.
- ⚠️ O que o administrativo PERDE: Contas a pagar / Lançar / Despesas com
  colaborador no ERP (o roteiro de homologação dizia que abriam). Se alguém
  lança pagamento por lá hoje, deixa de conseguir — o portal ainda não tem a
  área de pagamentos. Avisado ao dono.
- As LISTAS das outras áreas (suprimentos, títulos) mantêm a regra delas
  (a autoria recorta de verdade lá) — tentei trocar no `obras_do_usuario` e o
  teste de Suprimentos "quem só vê os próprios" mostrou que mudaria regra
  alheia. Supervisor e gestor de obra NÃO entraram na lista — ele, 24/11:
  *"depois a gente decide, ainda não tem nenhum cadastrado."* Publicado em
  24/11/2026.

### 23/11/2026 (9) — O guia do portal virou o guia de ACESSO, numa página

Ele: *"não precisa avisar o que é que vai ser solicitado lá pela parte do DP
(…) É só avisando como é que a pessoa faz o cadastramento (…) tem a
solicitação de liberação de acesso. Aí o pedido vai chegar, aí a
administração vai liberar para a pessoa então receber o link."*
`orientacao/guia_do_portal.html` (fonte) → `Acesso ao Portal da Obra.pdf` e
`guia_portal_1.png`, mais `mensagem_whatsapp.txt`. Três etapas com quem faz
cada uma (VOCÊ pede → ESCRITÓRIO libera → VOCÊ cria a senha e entra), o que
fazer se der problema e os cuidados com senha e código. A página 2 (o que dá
para pedir ao DP) saiu. Textos conferidos contra as telas e o e-mail do
convite (código 15 min; link 7 dias, uma vez).

### 23/11/2026 (8) — Liberar o portal: o CPF vem do cadastro, a edição grava o CPF, e o recado diz o próximo passo

Ele, liberando da fila do portal uma pessoa com pré-cadastro: *"O CPF já era
para ele buscar e preencher automaticamente, não aconteceu"*; *"coloquei (…)
salvei, e o CPF não ficou preenchido"*; *"depois que eu liberei, eu não vi
informação nenhuma (…) Eu fiquei boiando."*
- Dois defeitos: `_liberar_acesso` copiava nome, e-mail e telefone do
  cadastro, mas não o CPF; e a edição do operador (`/erp/api/usuarios/<id>`)
  IGNORAVA o CPF — a tela mostrava o campo aberto, só o cadastro novo gravava.
  Os dois corrigidos (vazio não apaga; CPF inválido recusa).
- Ao salvar um operador, o recado diz em que pé está o convite: "próximo passo
  é dela: abrir o e-mail, criar a senha (vale até…)", "já criou a senha", ou
  "o convite venceu".
- **O alcance acompanha o ponto** (decisão dele no mesmo dia: *"o ideal era
  isso ser feito de forma dinâmica (…) A obra que aquela pessoa está batendo
  ponto, ele já teria acesso"*). `permissoes._obras_designadas` soma às obras
  marcadas a obra atual (`colaborador_obra_atual`, recalculada todo dia) do
  cadastro LIGADO ao operador — na mesma consulta de projeto e empresa, sem
  ida a mais ao banco. Mudou de obra no ponto, o alcance muda; as marcadas à
  mão ficam. Vale para todo operador que enxerga por obra e tem cadastro de
  colaborador ligado. A tela de operadores ainda NÃO mostra essa obra que vem
  do ponto (só as marcadas).

### 23/11/2026 (7) — Checklists enxutos; cópia em "Enviados" e "Reenviar o mesmo e-mail"

**Checklists**, revisados com ele item a item: ficam só com o que o sistema
não acompanha. Desligamento de carteira: só "Conferir as faltas no espelho do
ponto" (eram os 11 do Pipefy — o resto é passo do processo). Ele: *"Não
existe sistema para ativar e desativar (…) quando você coloca rescisão [no
SomaPay], automaticamente ele desativa (…) O que precisa é lançar o
pagamento"* — que já é o passo "Rescisão (TRCT) lançada e paga". E: *"basta
informar a quantidade de faltas na rescisão"* — sem espelho anexo nem malote.
Todo item de "sistema de pagamento" saiu de todos os tipos; o que o
atendimento já grava (cadastro, dependente, alteração) também. Readmissão
ficou sem checklist. Só vale para pedidos abertos daqui em diante; se ele
tiver ajustado um tipo na tela "⚙️ Passos de cada tipo", o dele vale.

**E-mail.** Ele: *"os e-mails que eu envio via sistema, eles não ficam salvos
no e-mail (…) não estou localizando (…) se de repente eu precisar reenviar,
eu não tenho essa opção."*
- O SMTP só entrega; quem guarda em "Enviados" é o programa de e-mail. Agora
  o ERP grava a cópia na pasta de enviados por IMAP (ver `HISTORICO.md`,
  23/11, registro entre áreas). Condição: a caixa de e-mail configurada no
  ERP (a que o agente lê) tem de ser a MESMA conta que envia. Se não for, o
  envio sai igual e a mensagem diz que a cópia não ficou e por quê.
- A caixa do DP é da **Locaweb**, a MESMA conta para enviar e receber (ele
  confirmou). Ela tem duas pastas de enviados: `INBOX.enviadas` (a do
  webmail, onde ele procura) e `INBOX.Sent` (criada pelo Thunderbird). A
  escolha da pasta prefere o nome em português; depois a marcada como
  enviados; depois nomes conhecidos.
- **"Reenviar o mesmo e-mail"** no pedido já enviado (na solicitação e na
  tela de Contabilidade): mesmo texto, anexos e destinatários; o prazo de
  volta não muda (reenviar não é cobrar); fica "REENVIADO" na trilha.
- ⚠️ O que eu NÃO verifiquei: qual provedor e qual conta ele usa. Os dois
  e-mails que ele não achou podem ter saído pela conta da EMPRESA (a volta
  automática quando a conta do DP não está configurada, 18/11) — aí estão
  nos enviados de outra caixa. Ele perguntou *"que caixa da empresa é essa?
  (…) Fica alguma coisa em sistema?"*: desde então a trilha do pedido diz
  "enviado DE <conta> PARA <contabilidade>", e a janela do e-mail mostra a
  trilha ("O que aconteceu com este e-mail"). Os envios anteriores não têm o
  "de" — a trilha deles só diz para quem foi.

### 23/11/2026 (6) — O e-mail à contabilidade se lê, se corrige, ganha anexo e sai da própria solicitação

Ele: *"Eu clico [montar o pedido], aí eu vou para outra tela ainda de
contabilidade para poder enviar (…) é para eu ler o e-mail, ver se eu
concordo, para poder enviar (…) permitir até anexar alguma coisa"*; *"todas
as outras solicitações (…) precisam trabalhar da mesma forma (…) A gente quer
velocidade e agilidade."* E sobre os nomes: *"como o que foi mandado, se nem
foi mandado ainda (…) E aí a situação rascunho. Não fica estranho?"*

- **Montar o pedido abre o e-mail na hora**, numa janela por cima da
  solicitação: para quem vai, assunto e texto EDITÁVEIS, o que vai junto
  (os documentos assinados pela pessoa entram sozinhos), "Anexar arquivo…",
  "Enviar à contabilidade" e "Guardar o texto e enviar depois". Vale para
  todo tipo que gera pedido (desligamento, admissão, férias, alteração,
  afastamento…) — um botão só, `verPedidoContabil`. O link "abrir em
  Contabilidade" saiu; o passo agora diz "Ler e enviar o e-mail PC-…".
- Servidor: `contabilidade.editar_rascunho`, `anexar_ao_rascunho` (o arquivo
  fica também no cadastro da pessoa, tipo "Outro documento do colaborador"),
  `tirar_anexo`; `enviar` manda os anexos extras junto; ações `editar`,
  `anexar`, `tirar-anexo` na rota do pedido, que passou a conferir o escopo
  também nas ações. Os extras ficam em `dp_pedidos.dados.anexos_extras` —
  sem migração. Depois de enviado, o texto não muda mais.
- **Nomes:** "RASCUNHO" virou "Ainda não enviado" em todas as telas; o bloco
  "O que foi mandado" diz "O e-mail que vai sair (ainda não foi enviado)"
  enquanto não sai.
- O agente no modo SUGERE continua montando o pedido sozinho; quem envia é o
  DP, agora da própria solicitação — não precisa ir à tela do agente.

### 23/11/2026 (5) — Atender a admissão: sem matrícula, cargo e convenção da lista, piso sozinho; rescisão de quem veio sem vínculo

Ele, atendendo uma admissão de verdade: *"a matrícula é para ser o número do
CPF e não é nem para aparecer aqui (…) a convenção precisa ser uma lista
selecionável (…) o cargo já é para ele identificar dentre os cargos já
cadastrados e automaticamente, quando eu colocar a convenção, ele já vai
buscar o salário."*

- A matrícula saiu da janela de Atender (só da TELA: o servidor continua
  gravando o CPF quando ela está vazia, e na readmissão a antiga fica).
- Cargo e convenção viraram listas do cadastro (`/erp/api/cargos`); o cargo
  vem marcado com o cargo pleiteado pela obra. Escolhidos os dois, o salário
  recebe o piso daquele cargo naquela convenção, com a explicação embaixo; se
  o cruzamento não existe ou está sem piso, a explicação diz isso e manda
  para Administração › Cargos e convenções. O DP pode mudar o salário.
- Defeito, no mesmo dia: "Montar o pedido à contabilidade" da rescisão
  travava com "falta (…) forma do desligamento" para quem foi importado sem
  histórico de vínculo — a forma só era procurada lá. Agora a forma escrita
  no pedido também vale (`contabilidade.o_que_falta_para_pedir(pedido=)`).

### 23/11/2026 (4) — Convenções: quem está em cada uma, excluir e a planilha modelo

Ele, antes de importar a tabela completa: *"eu queria um exemplo da planilha
de como eu devo importar os dados (…) visualizar quem são os colaboradores
para cada convenção (…) se todas que foi cadastrada tem alguém ou se não.
Inclusive, até excluir alguma que não precise estar aqui."*

- **Quadro "Convenções"** no topo de Administração › Cargos e convenções:
  UF, mês da data-base (marca "falta" quando vazio), cargos (e quantos sem
  piso), pessoas ativas (clicável: nome, cargo, obra, vínculo — o nome abre o
  cadastro) e desligados. Uma consulta agrupada.
- **Excluir…** com três travas (`cargos.excluir_convencao`): com gente ativa,
  RECUSA (troque a convenção das pessoas primeiro); só com desligados ou
  histórico de vínculo/alteração, DESATIVA (some das listas, o histórico de
  quem saiu continua dizendo a convenção); nunca usada, APAGA com os cargos e
  pisos dela. Fica registrado na auditoria.
- **"Baixar a planilha"**: o modelo JÁ VEM com o que está cadastrado — ele
  completa e importa de volta. Colunas: Cargo, CBO, Convenção, UF, Mês da
  data-base, Categoria, Salário, Valor diária, Status; aba "Como preencher".
  A importação passou a ler UF e mês da data-base (o mês alimenta o alerta
  dos 30 dias antes da data-base, Lei 7.238). A planilha do Pipefy continua
  aceita.
- Importar **não apaga** nada que não esteja na planilha — tirar convenção é
  só pelo Excluir.

### 23/11/2026 (3) — Plano B: o papel assinado que chega ao escritório

Ele: *"e se de repente aconteceu uma circunstância que a pessoa assinou num
papel e encaminhou para cá para a gente anexar? (…) Isso vale para outras
circunstâncias de sistema também (…) a obra (…) não tem internet (…) a gente
tem que ter uma alternativa, plano B."*

**O que já havia:** pelo portal, a OBRA tinha três saídas para o documento
que a pessoa assina — assinar na tela (PIN), mandar a foto do papel, ou
registrar a recusa com duas testemunhas. O que faltava era o lado do
ESCRITÓRIO: o papel que chegou por malote, mão ou e-mail não tinha por onde
entrar — só pelo celular da obra.

**O que entrou** (`pessoal_solicitacoes.papel_no_escritorio`, ações
`termo_papel` e `devolucao_papel` da rota do DP):
- **"Chegou no papel? Anexar…"** em todo documento para assinar ainda aberto
  — aviso prévio, pedido de demissão, aviso de férias, autorização de
  desconto. Entra como "assinado no papel" e JÁ VALIDADO (quem anexa é o DP,
  olhando o papel); o processo segue igual: a rescisão à contabilidade é
  montada, as férias fecham.
- **"Chegou no escritório? Anexar…"** no que a obra devia devolver pelo
  portal — documentação rescisória assinada e ASO demissional. A pendência
  fecha (o agente para de cobrar a obra) e o arquivo vai para a validação.
- O arquivo fica no cadastro da pessoa marcado "recebido no escritório",
  separado do que veio pelo portal.

**Decisão de detalhe:** o papel substitui o documento do sistema enquanto ele
está ABERTO. Se já foi assinado na tela e o papel chegar depois, o papel vai
para a ficha como documento a mais — não troca o assinado, que tem lacre.

**Outros planos B que já existiam** (conferidos agora): o DP abre a
solicitação pela tela dele quando a obra não consegue; o passo que foi feito
por fora tem "feito por fora do sistema…"; o ponto guarda batida sem
internet; a pessoa sem PIN assina no papel pela obra.

### 23/11/2026 (2) — O atendimento do desligamento chega preenchido

Ele, ao atender um pedido de demissão de verdade: *"As faltas a descontar, eu
gostaria que já fosse coletada do ponto a título de sugestão. Do dia 26 do mês
anterior em diante."* E: *"tem campo redução de jornada e cumpre aviso, mas é
campo de texto livre, não deveria ter opções?"* E sobre as datas: *"se você
souber, você já calcula a partir da data do aviso."*

- **Defeito, não escolha:** "redução de jornada" e "cumpre aviso" têm opções
  desde 20/11, mas as opções só eram mandadas para os campos do DP do TIPO,
  e esses dois só existem no ramo CTPS do desligamento. Agora vão as dos
  ramos também (`_campos_do_dp_todos`).
- **A janela de Atender chega preenchida** (`dp_analise.sugestoes_do_desligamento`,
  rota `GET .../sugestoes`, só quando o DP aperta Atender): último dia e saída
  pela forma — trabalhado (30 dias; saída = projeção de 30 + 3/ano, até 90),
  indenizado (último = aviso; saída = projeção), pedido de demissão (30 dias,
  nunca proporcional; dispensado = sai no dia), fim de experiência (o fim do
  contrato), pedido durante a experiência (sem aviso). Cada campo traz a conta
  por escrito embaixo. O DP muda o que quiser.
- **Faltas pelo espelho do ponto**, a mesma conta do fechamento
  (`fechamento.falta_do_dia`): do dia seguinte ao corte (o parâmetro do ponto,
  25 hoje) até o último dia — ou até ontem, se ele ainda não chegou, e a
  explicação avisa para conferir de novo. O número é só de DIAS INTEIROS sem
  justificativa; as horas a menos aparecem na explicação, fora do número.
  Custo: um espelho de uma pessoa (~6 consultas), só no clique.
- Redução de jornada no pedido de demissão: a explicação diz para deixar em
  branco (art. 488 é de quem foi dispensado). Isto é a leitura majoritária;
  não travei nada.
- **"Ver o ponto de MM/AAAA"** dentro da janela de Atender (um botão por mês
  do período das faltas). Primeiro saiu como a folha de impressão numa aba
  nova; ele corrigiu no mesmo dia: *"era verificar a tela de sistema e não
  baixar o arquivo (…) abrir outro modal com o ponto da pessoa, da mesma forma
  que a gente vê o ponto lá dentro de ponto."* Agora é a FICHA ÚNICA do ponto
  (`/erp/ponto/pessoa/<id>?aba=mes&competencia=`), a mesma que Colaboradores
  mostra, numa janela por cima da de atender — dá para abonar e lançar
  atestado ali. A rota da folha de impressão saiu. Para isso, a ficha do ponto
  passou a aceitar `?aba=` e `?competencia=` (uma linha em `gestao.html`,
  arquivo do PONTO — registrado lá).

### 23/11/2026 — O guia do Portal da Obra para liberar o acesso

Ele: *"preciso liberar as solicitações do DP, o acesso do portal (…) para os
administrativos de obra (…) um mini manual com orientações para o cadastro no
portal, bem como instruções de como utilizar a parte de solicitações (…) o
pessoal já estava antes acostumado com o Pipefy."*

- `app/apps/erp/orientacao/`: `guia_do_portal.html` (a fonte),
  `Guia do Portal da Obra.pdf` (A4, 2 páginas), `guia_portal_1.png` e `_2.png`
  (as mesmas páginas como imagem, para o WhatsApp) e `mensagem_whatsapp.txt`.
  `gerar_guia.js` refaz PDF e imagens a partir do HTML (Playwright, Node).
- Conteúdo conferido contra as telas: os nomes dos botões ("Criar o meu
  acesso", "Mandar o código", "Confirmar"), as quatro áreas do portal
  (Pagamentos ainda fechada), os 15 pedidos e os rótulos de situação.
- ⚠️ **Mudou a tela, muda o guia** — editar o HTML e rodar o gerador.

### 23/11/2026 — (feito pelo chat do PONTO) Os documentos do DP passam a ser assinados pelo aplicativo do ponto

⚠️ **Mexeu em arquivo desta área sem ser o chat dela, a pedido do dono** (*"faça por aqui mesmo (…) e avisa ao chat
do DP"*; avisado no mesmo dia). Detalhe em `app/apps/ponto/HISTORICO.md`, 23/11/2026.

- **`core/termos.py`** (`dp_termos`) virou a base da CENTRAL DE ASSINATURAS: a pessoa assina o próprio documento,
  logada no "Meu ponto" (`assinar(..., pela_pessoa=True)`; a regra "quem conduz não assina o próprio" continua para
  quem conduz); `abrir(..., origem, origem_ids)`; `pendentes(..., colaborador_id=, pessoas=)`; `da_pessoa`,
  `painel_dp`, `da_origem`. Nada do que já existia mudou de comportamento: o atendimento, o portal da obra e a
  validação continuam iguais.
- **Migração 126** (`126_termos_origem.sql`): `origem`, `origem_ids`, `assinado_pela_pessoa` e o tipo
  TERMO-COMPENSACAO no Arquivo. **A próxima livre é a 127** (124 e 125 são de Suprimentos).
- **Documento novo:** o termo de acordo de compensação nasce sozinho da compensação aprovada no ponto.
- **Onde o DP gere agora:** ERP › Ponto › Assinaturas (pendentes, a validar, assinados) — inclusive os documentos que
  nascem aqui, no atendimento (aviso prévio etc.).

### 21/11/2026 (2) — O agente cobra e lê o e-mail sozinho; o ASO alerta

Ele, depois de entender as duas rotinas: *"sim, vamos deixar as rotinas
automáticas. E quanto ao ASO, vamos alertar, só não vai ser obrigatório por
enquanto."*

- **Migração 123** (era 120; renumerada porque o chat de Suprimentos usou 120–122 no mesmo dia): cobrança e leitura do e-mail em **FAZ**. A cobrança manda
  e-mail à contabilidade quando o pedido vence (até o teto; depois escala para
  o DP) e WhatsApp à obra pela devolução vencida; não cobra no fim de semana.
  A leitura liga a resposta ao pedido, arquiva o anexo e marca respondido — não
  conclui. Rodam uma vez por dia. ⚠️ A leitura depende da conta de e-mail do
  DP configurada no ERP — não verificado daqui.
- **ASO admissional:** a análise do pedido passou de lembrete a ATENÇÃO (⚠️)
  quando não veio; a lista de pendências avisa quando a admissão começa em até
  2 dias sem ASO. Continua sem travar.
- O mapa (artefato "Mapa do Pessoal") trocou "vigia" por "lista de
  pendências", que é o que ele entende.

### 21/11/2026 — O ASO entra sem travar; folha e 13º para depois

Ele, sobre os buracos do mapa (artefato "Mapa do Pessoal"): *"fechamento de
folha (…) ainda vai integrar a parte do ponto com os pagamentos, então não vou
mexer ainda (…) 13º salário é uma vez por ano, também não precisa. Exame
admissional e demissional: a gente pode deixar preparar para receber ele junto
com os demais documentos (…) por enquanto sem travar. O demissional já pode
ficar como cobrança do retorno junto com a documentação assinada rescisória,
mas por enquanto não é obrigatório."*

- **ASO admissional:** a leitura por IA reconhece o ASO entre os documentos da
  admissão; o portal mostra "ASO admissional — opcional por enquanto"; a
  análise do pedido lembra quando não veio. Nada trava.
- **ASO demissional:** ao mandar a documentação rescisória para a obra
  assinar, abre-se junto uma pendência "Exame demissional (ASO)", devolvida
  pelo portal e cobrada como as outras. Passo próprio no desligamento, marcado
  opcional: não entra no "falta" nem segura o encerramento.
- **Fechamento da folha e 13º:** ficam para depois, por decisão dele.

### 20/11/2026 (noite, 7) — As regras dele na tela de Regras do cadastro

Comentários dele sobre a medição:
- *"Autônomo não tem convenção. Apenas se define o valor da diária."* → a
  convenção SAIU do obrigatório do prestador (tinha entrado por suposição
  minha em 18/11, sustentada só pelos 207 de 207 preenchidos — sobra do
  Pipefy); a convenção só aparece para CTPS; o autônomo RPA passa a exigir a
  diária. A medição registra a proposta antiga como recusada, com o motivo.
- *"CNPJ PJ e Razão Social PJ são obrigatórios para o Tipo de Contrato PJ"* →
  já valia no formulário; a medição parou de listá-los como "campos que
  ninguém preenche" (são poucos PJ, abaixo do mínimo da medição).
- *"se o colaborador sair e retornar num prazo de um ano, na readmissão o
  contrato tem que ser indeterminado (…) não entra em período de experiência"*
  → `pessoas.readmitir`: carteira → carteira em até 365 dias grava CLT por
  prazo indeterminado e "Sem contrato de experiência", com evento; a análise
  do pedido avisa; a medição não conta essas pessoas como discordantes.
  ⚠️ **A lei (CLT art. 452) fala em 6 meses**, não 1 ano; a regra da empresa é
  mais protetora e está dentro da lei. Dito a ele.

**Feito a pedido dele (*"quero que altere sozinho o contrato"*):** a rodada
diária troca "CLT (tempo determinado)" por "CLT (tempo indeterminado)" — no
cadastro e no vínculo aberto, com evento — de quem já passou do fim da
experiência (`pessoal_experiencia.virar_indeterminado`). Na primeira rodada
alcança o estoque (havia 353 "determinado"). Quem está "determinado" sem
contrato de experiência legível fica como está. O Análise de SPs trata os dois
CLT igual: não muda pagamento. Não vai à contabilidade (a experiência que
acaba vira indeterminado sozinha também no eSocial).

### 20/11/2026 (noite, 6) — A transferência vira AUTOMÁTICA: a obra do mês

Ele, desfazendo a Transferência de Obra como pedido (publicada horas antes):
*"Isso é um trabalho a mais para o DP (…) não quero que o DP tenha trabalho
numa coisa que o sistema pode detectar automaticamente (…) a gente vai
considerar um mês trabalhado (…) na obra que ela mais trabalhou. Porque isso,
em relação a cálculo de FGTS, INSS, é o que deve ser levado em consideração
(…) trabalhou 15 dias numa obra, 5 dias na outra (…) a obra que ela trabalhou
os 15 dias. E todo mês isso a gente faz essa alteração. Não vamos botar nada
para o DP."*

- `core/obra_do_mes.py` + migração **119**: conta DIAS trabalhados por obra no
  mês (dia com batida válida), vence a de mais dias (empate: a do dia mais
  recente). No começo do mês a rodada diária calcula o mês que acabou e troca a
  **obra de cadastro sozinha**; cada mês fica guardado com os dias de cada obra
  e a obra de antes — a base do relatório de lotação para a contabilidade
  (ainda por fazer). Uma vez por mês.
- **Escolha minha, a confirmar:** o mês é o do CALENDÁRIO (competência das
  guias). Se for o período do fechamento (26 a 25), troca-se num lugar só.
- A Transferência de Obra saiu da caixinha (tipo oculto) e parou de nascer do
  ponto; a migração 119 **cancela as que o sistema abriu sozinho** e ninguém
  atendeu.
- A obra ATUAL (últimos 15 dias, migração 118) continua: é onde a pessoa está
  agora — para onde vão os avisos do portal e o documento para assinar.

### 20/11/2026 (noite, 5) — Transferência de obra vai à contabilidade; a folha recebe a obra atual

Ele: *"O fechamento do ponto quem faz somos nós e enviamos à contabilidade
para receber de volta a folha. O que falta é criarmos os relatórios de
fechamento de folha ainda. Obra atual em análisesps alimenta obra atual do
colaborador (…) isso altera custo de obra, mas ainda vamos migrar toda a parte
de pagamento de colaboradores de analisesps pra dentro do ERP. A transferência
será informada também à contabilidade, pois impacta diretamente na geração
das guias de FGTS e tributos. Demanda outro relatório a ser criado também."*

- **Transferência de Obra** (tipo novo): nasce sozinha quando o ponto mostra a
  pessoa uma semana noutra obra (`obra_atual.abrir_transferencias`, uma por
  episódio), ou a obra/DP abre. Atender troca a obra de CADASTRO; de carteira,
  vai à contabilidade com obra de origem e de destino (código, CNO, município)
  e fecha com o retorno. Apoio temporário: o DP recusa. O alerta de "obra
  diferente do cadastro" virou esta solicitação.
- **A folha** (`pessoas.para_folha`, o contrato que o Análise de SPs vai ler):
  `obra_codigo` passa a ser a obra ATUAL (do ponto); `obra_cadastro`, a de
  cadastro.

**PENDENTE, dito por ele, ainda sem construir:**
- os **relatórios de fechamento da folha** (nós fechamos o ponto, mandamos à
  contabilidade, ela devolve a folha) — o ponto já gera planilha e arquivos
  `.ps`; falta o relatório que ele quer e o pedido com retorno;
- o **relatório de transferências** para a contabilidade (guias de FGTS e
  tributos por obra);
- a **migração do pagamento de colaboradores** do Análise de SPs para o ERP.

### 20/11/2026 (noite, 4) — O afastamento do ponto vira solicitação ao DP, e vai à contabilidade

Ele, sobre o alerta "afastamento aprovado no ponto que não chegou ao
cadastro": *"Não é para ser (…) um lançamento via ponto que gera um
afastamento. Eu acho que ele automaticamente gera uma solicitação do DP para
ser dado o devido tratamento junto à contabilidade (…) acidente de trabalho
também (…) Mesma coisa para maternidade (…) tudo que demandar ação do DP e
contabilidade no mesmo modelo."* E: *"afastamento e férias (…) pode deixar
que a contabilidade tenha o controle (…) eles utilizam o Fortes."*

- Tipos novos: **Comunicação de Afastamento** e **Retorno de Afastamento**
  (só carteira). Atender registra na ficha (se ainda não estiver) e vai à
  contabilidade, fechando com o retorno dela. A natureza (INSS, acidente,
  maternidade) o DP confirma ao atender — o ponto não a registra; a soma de
  atestados acima de 15 dias (que o ponto já abre sozinho) chega marcada INSS.
- **Ponte do ponto** (`core/ponte_do_ponto.py`): afastamento lançado no ponto
  desde 20/11/2026 vira a solicitação sozinho (ao abrir a fila do DP e na
  rodada diária); negado ou cancelado no ponto, a solicitação que não andou
  cai. Só LÊ o ponto.
- **Pela ficha também:** afastar ou registrar a volta direto no cadastro abre
  a solicitação, para nada ir à contabilidade por fora.
- **Acidente:** o e-mail pede a CAT (1 dia útil) e o agente cobra todo dia até
  o pedido sair. O alerta antigo "afastamento só no ponto" saiu (virou a ponte).
- **Não feito, de propósito (ele):** zerar férias por afastamento longo e
  contar benefício — é a contabilidade, no Fortes.

### 20/11/2026 (noite, 3) — Fim da experiência avisado à obra; obra atual pelo ponto

Ele: *"Prorrogação da experiência. Entendo que DP e o administrativo de obra
devam ser alertados (…) Poucos dias antes. Transferência de obra (…) teremos a
obra de cadastro e a obra atual. Para a obra atual, vamos buscar a informação
do ponto. Uma rotina que atualize essa informação."*

- **Experiência terminando** (`pessoal_experiencia.terminando`): 10 dias antes
  do fim da 1ª parte (que se prorroga sozinha) e da prorrogação (que vira
  indeterminado). O DP já recebia pelo agente; a obra passa a ver no portal
  ("Contratos de experiência terminando"), com o que acontece se ninguém fizer
  nada e como encerrar no prazo.
- **Obra atual** (migração 118, `core/obra_atual.py`): onde a pessoa mais
  bateu ponto nos últimos 15 dias; recalculada todo dia antes da rodada do
  agente (uma consulta só). A obra de cadastro continua sendo do DP. A ficha
  mostra as duas; cada mudança fica registrada (`colaborador_obra_mudancas`);
  uma semana numa obra diferente da do cadastro vira alerta de transferência
  no agente. Os avisos do portal (férias, experiência) e o documento para
  assinar vão para a obra ATUAL.
- ⚠️ **Não mexido, decisão dele:** a folha do Análise de SPs tem os campos
  "obra" e "obra do cadastro" (`pessoas.para_folha`), e hoje os dois recebem
  a obra do cadastro. Pôr a obra atual no primeiro muda o rateio do custo.
  Também em aberto: a transferência de quem é de carteira vai à contabilidade?

### 20/11/2026 (noite, 2) — Nome e endereço não vão à contabilidade; aviso de férias assinado na tela

Ele: *"Troca de nome e endereço não mandar pra contabilidade. Aviso de férias
em tela."*

- **Atualização cadastral** voltou a se resolver só no cadastro (desfeito o
  envio à contabilidade do lote anterior; o modelo "Atualização cadastral"
  saiu).
- **Aviso de férias na tela** (entendido como: a pessoa assina o aviso no
  celular, como o aviso prévio — se era outra coisa, ajustar): quando a
  contabilidade devolve as férias (ou a alteração), o sistema gera o **Aviso de
  férias** com as datas confirmadas e manda para a obra colher a assinatura
  (PIN da pessoa; ou foto do papel — inclusive do aviso que a contabilidade
  mandou). O pedido de férias **só fecha com o aviso assinado** (CLT art. 135:
  ciência por escrito, 30 dias antes).
- Conserto achado no caminho: com uma correção esperando a ciência da
  contabilidade, o retorno dela deixava de confirmar as férias. Agora confirma
  sempre; só o FECHAR espera a ciência.

### 20/11/2026 (noite) — A contabilidade como ponte; o aviso assinado; corrigir e cancelar com ciência; o agente ligado

O que ele explicou, e que muda o desenho de tudo (vale para os próximos chats):

> *"O que a contabilidade faz? Ela faz toda a gestão junto ao eSocial e cálculo
> da folha (…) hora extra, aplicação das faltas, cálculo das DSR (…) admissão,
> demissões (…) baseado nas informações que nós alimentamos. Na gestão do
> carteira assinada, nosso sistema funciona como uma ponte, mas tudo é fechado
> lá (…) E a gente requer sempre o retorno de tudo. Quem não é CLT, aí tudo se
> resolve internamente (…) ajuda de custo, de alimentação, de transporte também
> é conosco."*

> *"O DP serve para intermediar o que as obras demandam e a contabilidade (…)
> pode ser que venha um pedido incoerente (…) a ideia de futuro é que o DP
> apenas olhe e dê o ok (…) o agente junto com a contabilidade resolva tudo."*

**Regra que sai disso:** pedido de quem é CLT que muda o que a contabilidade
informa ao eSocial ou calcula na folha **vai a ela e espera retorno**; o resto
(prestador, ajuda de custo, telefone, Pix) se resolve aqui.

- **Desconto em folha** de CLT passou a ir à contabilidade
  (`contabil_processo`). (A atualização cadastral também foi, e ele desfez no
  mesmo dia — ver a entrada seguinte.)
- **Desconto em folha** exige a **autorização assinada** pela pessoa (CLT art.
  462) antes de ir à contabilidade.
- **Aviso prévio assinado** (`core/termos.py`, migração 117): o DP analisa e
  atende → o aviso (ou o pedido de demissão) é gerado com as datas aprovadas →
  vai para o portal da obra → a pessoa **assina com o dedo e o PIN dela** (o do
  ponto), como a folha de ponto; sem PIN, foto do papel; recusa, com duas
  testemunhas → o DP valida o papel/a recusa → **só então a rescisão vai à
  contabilidade, com o aviso anexo no e-mail**. Encerramento de experiência não
  tem aviso. Ele: *"o DP só confere e libera para a obra."*
- **Análise do agente em todo pedido** (`core/dp_analise.py`, regra escrita,
  sem IA): experiência (encerrar no prazo × romper antes, art. 479), aviso
  proporcional (Lei 12.506), último dia e data de saída com a projeção (Súmula
  380, OJ 82), a **data-base da convenção** (indenização adicional — Lei
  7.238/84; é o "paga em dobro" dele), afastamento e estabilidade; férias
  (período aquisitivo, início antes do descanso, fracionamento, 30 dias de
  aviso, prazo de concessão); redução de salário, piso, vigência retroativa;
  admissão no prazo do eSocial e menor de idade; peso da parcela do desconto.
- **Corrigir e cancelar depois de atendido** (`contabil_processo`): o pedido à
  contabilidade em rascunho é refeito; já enviado, nasce um pedido de
  **Correção** ou de **Cancelamento** a ela, e a solicitação **só fecha com a
  ciência**. A obra pode **pedir** para cancelar ou corrigir pelo portal; o DP
  faz. Desligamento continua desfeito pelo cancelamento de desligamento.
- **Controle de férias** (migração 117): até quando as férias de cada pessoa
  estão quitadas. As de antes do sistema o DP informa uma vez (tela Férias ›
  Períodos); as confirmadas no sistema quitam os períodos sozinhas. O agente
  avisa 90 dias antes do vencimento (férias vencidas = em dobro, art. 137).
- **O agente** (ele: *"Vamos botar para funcionar"*): análise, despacho,
  vigia e relatório ligados em SUGERE; **rodada diária sozinha** (fila de
  trabalhos, `trabalhos.agente_dp_dia`); vigia novo: fim da experiência em 10
  dias, férias vencendo/vencidas, documento parado na obra, pedido de mudança
  da obra parado, correção sem ciência, **afastamento aprovado no ponto que não
  chegou ao cadastro** (a ponte que ele aprovou, como alerta). A
  **conferência** saiu de "promessa": não liga até existir.
- **Defeito do lote da tarde corrigido:** o e-mail de alteração e de
  cancelamento de férias saía sem dizer o que se pedia (só os dados da pessoa).

⚠️ **Não verificado e a confirmar:**
- A assinatura com PIN não pôde ser testada de ponta a ponta aqui (o banco de
  teste local não tem o ponto); a conferência do PIN é a mesma função do ponto.
- **A validade jurídica** da assinatura no celular (Lei 14.063/2020) é a mesma
  base da folha de ponto — falta o advogado confirmar, como lá.
- A cobrança e a leitura da caixa do agente **continuam desligadas** até ele
  decidir (mandam e-mail/WhatsApp).
- O texto do aviso usa a razão social do cadastro da empresa; pessoa sem
  empresa sai "A empresa".

**Procedimentos que faltam** (levantados a pedido dele, ainda não construídos —
ver a resposta do dia): prorrogação/efetivação da experiência com termo
assinado; advertência e suspensão; transferência de obra; ASO demissional no
processo de desligamento; fechamento mensal do ponto para a folha (área do
ponto); afastamento formal com a contabilidade (a ponte do ponto); 13º salário
(1ª parcela até 30/11); pensão alimentícia por ofício.

### 20/11/2026 (tarde) — Programação de férias; alterar e cancelar férias; o cancelamento de desligamento sempre avisa a contabilidade

Ele: *"o sistema precisa ter a programação dessas férias (…) a gente pede à
contabilidade, confirma o que foi registrado. O sistema registra. Lembrando
que tem que pensar na possibilidade de alteração e cancelamento."* E do
cancelamento de desligamento: *"Imagina desligar uma pessoa que vai continuar
trabalhando. É uma falha grave (…) todo mundo envolvido tem que estar
avisado."*

- **Migração 116 + `core/ferias.py`:** a programação de férias. Atender o
  pedido de férias cria a linha "aguardando a contabilidade"; o retorno da
  contabilidade a confirma. Tela nova **Pessoal › Férias**.
- **Alteração e Cancelamento de Férias** viraram tipos de pedido (portal e
  tela Férias). Passam pela contabilidade; **a data só muda com o retorno**
  — até lá a linha mostra a mudança pedida ao lado da data que vale.
  Férias marcadas antes do sistema (sem linha) não travam a alteração: a
  linha nasce no retorno.
- **Avisos de férias chegando:** no portal, "Férias da equipe" para quem
  alcança a obra (15 dias antes e durante); no agente, férias chegando (7
  dias), sem confirmação a 30 dias, mudança sem retorno, pedido de férias
  ainda não atendido.
- **Cancelamento de desligamento:** de carteira, **sempre** vai à
  contabilidade (antes, só se a rescisão já tinha sido enviada). Pode ser
  pedido em cima do desligamento — botão no portal ("O que você já pediu") e
  na tela de Solicitações. Quem pediu o desligamento lê no portal que ele foi
  cancelado. **A virada do dia segura** quem tem cancelamento pedido e não
  atendido, e o DP pode atender depois da data se o pedido foi aberto antes
  dela. O agente cobra todo dia até a contabilidade confirmar.

⚠️ **O que ficou de fora, e é decisão dele:**
- **O ponto corta o acesso pela data de saída**, sozinho (é do app do ponto,
  outra área). A trava da virada protege o ERP; o ponto, não. O agente avisa
  "atender hoje".
- **Férias confirmadas não viram lançamento de férias no ponto.** Hoje o DP
  lança à mão no ponto; o agente lembra 7 dias antes. Ligar os dois é mexer
  no ponto.
- Aviso por WhatsApp/Telegram das férias chegando: hoje o aviso é na tela
  (portal e agente).

### 20/11/2026 — Alteração de cargo, dependente, férias e cancelamento passam pela contabilidade; admissão de prestador também

Ele: *"A alteração de cargo (…) tem todo o procedimento de encaminhamento
para contabilidade, acompanhamento, retorno, o agente tem que acompanhar. A
mesma coisa vale para o dependente (…) salário de família (…) E a mesma coisa
serve para as férias. Se as férias não estão em solicitações, tem que entrar
também, porque o administrativo de obra pode pedir as férias. E o DP tem que
fazer a mesma coisa, solicitar a contabilidade, aguardar retorno e etc. Para
então finalizar."*

- `core/contabil_processo.py` (novo): o mesmo desenho da admissão. Atender
  **não fecha**: o pedido fica **Em andamento** com três passos — DP atendeu →
  pedido à contabilidade montado (botão "Montar o pedido à contabilidade", que
  já preenche com o que veio da obra) → contabilidade devolveu. **Fecha
  sozinho** quando o pedido à contabilidade é concluído
  (`contabilidade.concluir` chama `fechar_pelo_pedido`).
- Vale para: **Alteração de cargo/salário**, **Dependente** (só quando marca
  salário-família ou dependente de IR — dependente só para o plano não vai à
  contabilidade), **Férias** e **Cancelar desligamento** (este só quando já
  havia pedido de rescisão enviado; rascunho é só cancelado).
- **Férias virou tipo de solicitação** (`FERIAS`), aberto pelo portal da obra
  e pelo DP: início, quantos dias, vender 1/3, adiantar o 13º, observação. Só
  para carteira.
- **Alteração de cargo não alterava o cargo** (defeito encontrado na revisão):
  os nomes dos campos do pedido não batiam com os da ficha. Corrigido; cargo
  deferido vale sobre o pleiteado.
- **Cancelar desligamento passou a fazer algo:** limpa demissão, aviso e
  último dia do cadastro e do vínculo, cancela o desligamento em aberto e
  recusa se a pessoa já saiu (aí é readmissão).
- **Admissão de prestador (prestador → CTPS):** o cadastro volta para Inicial
  e o pedido fica em andamento até o registro da carteira voltar da
  contabilidade, igual à admissão comum. Antes fechava no atendimento sem
  registro nenhum.
- **O agente vigia, com os prazos da lei:** registro sem pedido à
  contabilidade a 2 dias do início (eSocial exige antes do 1º dia); férias sem
  aviso a 30 dias do início; pedido em andamento parado; rescisão sem retorno
  depois de 10 dias da saída (prazo de pagamento).

**Não feito, e é decisão dele:** o pagamento das férias como passo (o "e etc."
dele) — hoje o processo termina no retorno da contabilidade.

### 19/11/2026 (noite, 4) — A admissão caminha dentro da Solicitação; "Assinar" sai do caminho do PJ

Ele: *"as solicitações, elas devem ser tratadas em solicitações. O passo a
passo (…) ela vai avançando dentro da parte de solicitações, até a conclusão
(…) Quando uma admissão for concluída (…) é o momento dela sumir."* E as
respostas que fecharam o desenho: fecha **sozinha** quando o cadastro chega a
Concluído; os pedidos já atendidos e não concluídos **voltam à fila**; o passo
do PJ é **anexar o contrato de prestação**, *"não tem nada a ver com assinar"*.

- `core/admissao_processo.py`: atender a admissão só fecha o pedido se o
  cadastro já puder ser concluído (prestador comum conclui na hora). Senão,
  **Em andamento**, com os passos: CTPS → pedido de Assinatura de CTPS →
  registro de volta; PJ → contrato anexado; e "Cadastro concluído".
- **Fecha sozinho:** `pessoas.mover_etapa` chama `fechar_concluidas` quando a
  etapa vira Concluído — por qualquer caminho (retorno da contabilidade, DP
  concluindo na ficha).
- **O quadro acompanha:** abrir o pedido de Assinatura de CTPS leva o cartão
  de Inicial para Contabilidade.
- **PJ não vai mais para "Assinar":** vai para Concluído, e a trava de
  concluir exige o contrato anexado (sem ele, fica na Inicial com o recado). A
  etapa "Assinar" continua existindo para quem já está nela.
- **Migração 115:** pedidos de admissão "Atendida" cujo cadastro está em
  Inicial, Assinar ou Contabilidade voltam a "Em andamento", com um evento
  dizendo por quê. Ele perguntou de onde saem: é exatamente essa consulta.
- **Nomes:** a tela virou "Solicitações"; a etapa "Solicitações" virou
  "Contabilidade" e foi para antes de "Concluído".

**Próximo passo combinado:** quando as pendências antigas do Pipefy acabarem,
"Assinar" e "Contabilidade" saem do quadro (só com o "pode" dele).

### 19/11/2026 (noite, 3) — Dinheiro no padrão do Brasil; a pessoa do pedido individualizada; "quem pediu"

- **Valor com vírgula e milhar** enquanto se digita no portal (123456 →
  1.234,56) e "R$ 1.234,56" na tela do atendimento.
- **"O que você já pediu" (portal) e a fila do DP mostram nome, CPF, obra e
  cargo.** ⚠️ O nome vinha só do cadastro: a admissão sem cadastro ligado
  ficava em branco, mesmo com o nome no pedido.
- **"Pediu" virou "Quem pediu"** e ⚠️ vinha VAZIO para o DP em pedido aberto
  pelo portal: o autor era guardado como colaborador e a coluna lia só o
  usuário. Agora lê os dois, e o portal grava também o usuário. Pedidos
  antigos de quem não tem ficha de colaborador continuam sem autor (não havia
  o dado para recuperar).

### 19/11/2026 (noite, 2) — Readmissão enxuta; a tela do atendimento legível e editável

Testando a readmissão, ele foi item por item:
- **Checklist da readmissão:** de sete itens para um ("Conferir os dados e os
  documentos"). Saída anterior, admissão, obra, cargo, convenção, matrícula,
  ponto e pagamento — tudo já resolvido pelo sistema ou inaplicável.
  ⚠️ Pedido JÁ ABERTO guarda o checklist antigo (é copiado na abertura); vale
  para os próximos.
- **Readmissão de prestador vai para Concluído** ao atender (o ponto reativa
  sozinho). De carteira vai para Inicial (falta o registro da CTPS). ⚠️ Antes
  ia para "EM_CONFERENCIA", etapa fora de circulação — a pessoa sumia da fila.
  A saída anterior sai do cadastro (fica no histórico de vínculos).
- **Matrícula na readmissão:** só vira o CPF se estiver em branco; a que já
  existia fica.
- **O pedido em linguagem de gente** (`dados_legiveis`): nome do cargo, da
  empresa e da obra; rótulo da opção; dd/mm/aaaa; CPF, CNPJ, CEP e telefone
  pontuados.
- **"Corrigir os dados"** na tela do atendimento: os mesmos campos da
  abertura, preenchidos; no pré-cadastro a correção vai para o cadastro junto;
  rastro de/para no histórico do pedido.
- **Documento abre numa janela** por cima do pedido, com Baixar e "abrir em
  outra aba".

### 19/11/2026 (noite) — A admissão nasce com PRÉ-CADASTRO; documentos à vista; caixa alta

Ele testou a admissão publicada e cobrou: *"eu pensei que a pessoa já
apareceria na fase inicial (…) Se eu atender (…) gera o cadastro inicial? Não
tem sentido. (…) conferir se a documentação veio completa, mas cadê a
documentação? (…) não existe um cadastro ou pré-cadastro dessa pessoa já."*

- **A pessoa nova nasce no cadastro NA HORA DO PEDIDO**, etapa **Inicial**, com
  os dados e os papéis. Atender passa a ser completar o que é do DP
  (matrícula, convenção, cargo, salário); recusado ou cancelado, o
  pré-cadastro vai para **Cancelado**. A readmissão continua como era: volta à
  ativa só quando o DP atende.
- **A tela do pedido mostra os documentos enviados** (com link para abrir) e o
  link para o cadastro.
- ⚠️ **Defeito achado:** o atendimento passava o pedido ao cadastro com quatro
  nomes diferentes — vínculo, cargo, CTPS e PIS se perdiam (o prestador nascia
  CTPS e sem cargo). `para_o_cadastro` traduz.
- **Caixa alta e sem acento** em nome, mãe, pai, órgão, endereço e
  naturalidade — lido ou digitado. Ele: *"tudo caixa alta, que na leitura da
  IA fosse removido a acentuação."*
- **Busca de quem volta mostra o CPF inteiro.** Ele: *"o que individualiza a
  pessoa é o CPF."* (As outras buscas do portal continuam com o fim do CPF.)
- **Telefone com máscara** (85) 98888-7777 no portal; o banco guarda só os
  números.
- **Prestador esconde CTPS e PIS**; o que a leitura achar continua sendo
  guardado.
- **A leitura grava o que achar além do formulário** — pai, sexo, estado civil,
  naturalidade, série/UF/emissão da CTPS, PIS (`EXTRAS_DA_LEITURA`). Órgão
  emissor fora da lista do cadastro não é gravado (fica para escolher).
- **Um PIS inválido não trava a admissão**: fica no pedido e não entra no
  cadastro.

⚠️ **O pedido que ele já abriu antes desta versão** não tem pré-cadastro: ao
atender, o cadastro nasce do jeito antigo (agora com o vínculo e o cargo
certos), e os papéis passam para a pessoa.

### 19/11/2026 (noite) — "Não recebe" esconde o valor; o PIS deixa de ser obrigatório

- *"Quando coloca ajuda com alimentação, ajuda com transporte, não recebe,
  oculta o campo valor."* Feito na admissão e no pedido de ajuda de custo
  (`ocultos_se`); o desconto do VT some junto.
- *"O PIS (…) pode fazer a leitura, se encontrar, mas não tornar item
  obrigatório, porque o cadastro social é feito com o CPF."* Saiu de TODOS os
  lugares que o exigiam: a admissão (CTPS), a admissão de prestador, o "falta
  para admitir" da ficha, e o pedido de Assinatura de CTPS à contabilidade. A
  medição de regras não volta a propor (`RECUSADAS`). O campo continua, e a
  leitura dos documentos o preenche quando acha.

### 19/11/2026 (tarde) — "Cadastro de Colaborador" vira ADMISSÃO DE COLABORADOR

**O pedido, com as palavras dele:** *"eu quero trocar por admissão de
colaborador. Porque dessa forma, eu tanto atendo quem não tem cadastro conosco,
quem já teve cadastro conosco. A gente precisa atender no cadastro as
exigências do E-Social e os dados mínimos para o SomaPay."*

**Os campos obrigatórios, a lista é dele:**

| Para quê | Campos |
|---|---|
| eSocial | nome, nome da mãe, data de nascimento, CPF |
| SomaPay | RG, data de emissão, órgão emissor, estado de emissão, data de início, telefone, tipo de contrato, **matrícula = CPF** |
| Interno | endereço (CEP, rua, número, bairro, cidade, estado; complemento opcional) |

Moram em `pessoal_solicitacoes.CAMPOS_DA_PESSOA`, com o nome das COLUNAS do
cadastro (o atendimento copia sem tradução). Valem também na **Admissão de
Prestador** (virar CTPS é entrar no eSocial e no SomaPay) — lá, o que a ficha
já tem não se pergunta.

**Matrícula = CPF:** só para quem entra daqui em diante (admissão e
readmissão). Decisão dele: *"Não mudar os antigos."* O DP pode digitar outra
no atendimento; a dele vence.

**Os documentos: uma área só, vários arquivos, uma leitura.** Ele: *"esse
campo deveria ser um campo onde você pode jogar o documento dentro (…) a
pessoa coloca o RG e o RG é uma imagem da frente e uma imagem do verso."*
Arrasta (ou tira foto, ou escolhe vários); o lote vai numa **única chamada de
IA** (`documentos_de_pessoa.ler_varios`), que diz o que cada arquivo é e
preenche os campos vazios. Um arquivo pode cobrir dois papéis (a CNH é
identificação E CPF). O que a leitura não reconhecer, a pessoa diz numa
caixinha. Todos os campos ficam à vista para conferir; o que não foi lido
fica para digitar, e o pedido não sai sem.

**Quem já teve cadastro:** ele: *"se tratar-se de um funcionário que já tenha
cadastro, o sistema precisa cruzar também e informar."*
- Pelo CPF digitado (como já era) **ou** pela busca nova "Já trabalhou
  conosco?", que procura só desligados, em qualquer obra.
- Aviso na tela: o cadastro já existia, segue como readmissão, o histórico
  fica, e o que vier agora atualiza o cadastro.
- **Documento opcional** na readmissão (decisão dele); o que o cadastro antigo
  já tem some da tela ("já está no cadastro"), e só o que falta é pedido —
  *"a obra digita na hora? Sim!"*.
- No atendimento, os dados novos atualizam o cadastro antigo (só o que veio;
  vazio não apaga), com o de→para na trilha.

⚠️ **Dado pessoal não desce para o celular.** A busca de pessoa devolve o RG,
a mãe e o endereço só como a marca "tem" (`SO_A_MARCA`, `MARCA_TEM`): quem
procura um nome não lê o documento de outra pessoa. O valor fica no servidor,
que o junta ao pedido.

#### ⚠️ O DEFEITO MAIS GRAVE ACHADO NO CAMINHO: os papéis nunca eram guardados

O portal **lia** cada documento anexado e mandava ao servidor só a **lista de
tipos** ("anexei o RG"). O arquivo ficava no celular. A coluna para isso
(`documentos.dp_solicitacao_id`, migração 100, de 10/11/2026) existia e
ninguém escrevia nela. Ou seja: **desde o começo, o DP recebia o pedido de
cadastro sem papel nenhum** — e a regra "não sai sem os documentos" conferia
uma lista de nomes, não arquivos.

Agora o pedido e os arquivos vão **na mesma requisição** e são gravados na
mesma transação: pessoa que já existe recebe o papel direto no cadastro;
pessoa nova recebe quando o DP atende (`transferir_papeis`).

**De passagem:** abrir pedido no portal com um login SEM ficha de colaborador
(gente de escritório, o próprio administrador) dava erro de sistema — o evento
de auditoria ficava sem dono. Consertado.

**Custo, contado:** a leitura é **1 chamada de IA por lote** de até 8 arquivos
(antes: 1 por arquivo). O envio é 1 requisição com tudo. Guardar cada arquivo
é 1 gravação no banco por arquivo.

**Exercitado no navegador** (banco local, sem chave de IA — então a leitura
caiu no "não consegui ler" e o fluxo de digitar à mão foi o que se testou): a
área de arrastar, a lista de arquivos com o tipo a escolher, a busca do
desligado, o "já está no cadastro", e o envio com arquivo chegando ao cadastro.
⚠️ **A leitura por IA em si não foi testada aqui** — precisa ser vista em
produção com documento de verdade.

### 19/11/2026 — O desligamento de carteira vira processo; quem continua não é mais desligado

**O pedido, com as palavras dele:** *"É feita a solicitação, o DP analisa, o
DP encaminha o pedido para contabilidade (…) A contabilidade retorna a
documentação rescisória, aí o DP vai encaminhar para quem solicitou, essa
pessoa (…) vai apresentar para o colaborador a documentação, colher assinaturas
e devolver para o DP. E o DP (…) gera o lançamento financeiro (…) da rescisão,
como também (…) a multa rescisória. Vai ser feito esses dois lançamentos pagos,
e só então a solicitação se encerra."*

**O que acontecia:** "Atender" gravava as datas e **fechava** o pedido na
hora. O resto vivia num checklist que ninguém era obrigado a marcar.

**O que acontece agora** (`core/desligamento_processo.py`, migração 114):
atender o desligamento de CTPS abre o processo — situação **"Em andamento"** —
e o pedido só se encerra com os passos cumpridos. O servidor recusa encerrar
antes. Os passos, e de onde vem a prova de cada um:

| Passo | Como se cumpre |
|---|---|
| O DP registrou a saída | ao atender |
| Confirmar se continua como prestador (só quando o pedido disse "sim") | o DP confirma, depois do último dia |
| Rescisão pedida à contabilidade | **lido**: o pedido ligado (ou o da pessoa aberto depois) foi enviado |
| Documentação rescisória de volta | **lido**: o pedido voltou (respondido/concluído) |
| DP mandou a documentação para quem pediu | marcado pelo DP |
| Voltou assinada | marcado pelo DP |
| Rescisão (TRCT) paga | o DP informa a SP; cumpre-se quando o lançamento estiver **pago** |
| Multa do FGTS paga | idem; **não se aplica** sozinho no pedido de demissão e no fim de experiência |

**Decisões tomadas por mim, e que ele pode trocar:**

1. **O sistema lê a prova antes de pedir marcação.** Passo lido pelo sistema
   só se marca à mão com o motivo escrito ("mandei pelo e-mail pessoal") —
   para nada travar quando algo for feito por fora, sem a marcação virar
   formalidade.
2. **O checklist continua**, e é outra coisa: o checklist é a lista de
   tarefas configurável do DP (migração 112); os passos são o portão do
   encerramento. A única mudança no checklist: saiu "abrir a readmissão como
   prestador".
3. **Uma SP não paga dois passos.** Rescisão e multa são dois lançamentos.
4. **Prestador continua fechando no atendimento** — não tem contabilidade,
   rescisão nem multa. Pergunta aberta (acima).
5. **Em andamento não se cancela pelo próprio pedido**: a saída já foi gravada;
   desfazer é o pedido de "cancelamento de desligamento".

**O "sim, continua" — e isto SUBSTITUI a decisão de 15/11/2026** ("continua
desligando e readmitindo — dois pedidos"). Ele: *"Quando eu coloco sim (…) O
ponto dele continua ativo, ele continua ativo. Mas o DP precisa validar (…) o
contrato de trabalho da pessoa precisa mudar (…) A data de saída dele vai ser
apagada (…) As outras informações têm que estar registradas, mas no
histórico."*

- **Ao atender:** a data de saída **não vai para o cadastro** — é ela que corta
  o ponto, o acesso e a folha. Fica no pedido. Último dia e aviso vão (não
  cortam nada).
- **Confirmar "sim"** (só a partir do dia seguinte ao último dia): o vínculo de
  carteira fecha **no histórico** com saída, aviso, forma e salário; abre o de
  prestador; o cadastro fica sem data de saída, sem salário de carteira, com o
  tipo de contrato e a diária/valor do mês informados. A trilha "Alterações no
  cadastro" mostra cada campo.
- **Confirmar "não"** (a qualquer momento — *"no meio do caminho decidiu-se
  que ele não continua mais"*): vira desligamento comum, com a data do pedido.
- **Sem confirmação, a pessoa segue ativa como CTPS.** É o risco que sobra, e
  está à vista em três lugares: no alto de Solicitações, no vigia do agente e
  no relatório.

**O primeiro dia como prestador é o dia seguinte ao ÚLTIMO DIA trabalhado, não
à data de saída** — no aviso indenizado a saída é projetada um mês à frente, e
quem continua trabalha no dia seguinte ao último dia. A tela mostra e o DP pode
trocar.

**Dois defeitos achados de passagem, e consertados:**

1. **Concluir o pedido de rescisão na contabilidade movia o cadastro para
   "Desligado" mesmo com a saída no futuro** — o mesmo defeito do aviso prévio
   de 17/11, por outra porta: a rescisão que volta antes do último dia tirava
   do ponto quem ainda trabalha. Agora só move se a data já passou.
2. **Achado DIRIGINDO A TELA:** depois de confirmar "continua", o pedido de
   rescisão à contabilidade era recusado ("falta o último dia") e sairia com a
   admissão do PRESTADOR. A rescisão agora lê a carteira que fechou
   (`contabilidade.carteira_que_saiu`).

**O agente:** o vigia passou a avisar a continuidade não confirmada, o
desligamento parado ou atrasado e o pronto para encerrar.

**Exercitado no navegador** com banco local: fila, processo, confirmação da
continuidade, montar o pedido à contabilidade, faixa do afastamento e retorno.

### 19/11/2026 — A documentação assinada vai e volta pelo sistema

**O pedido, com as palavras dele:** *"O arquivo precisa ser cobrado pelo
Agente e recebido. Imagino que o ideal é enviar via solicitação DP, o agente
analisa e o DP valida o recebimento da documentação."*

**Não precisou de peça nova para a ida e a volta: ela já existia e ninguém
ligava ao desligamento.** É a DEVOLUÇÃO do portal (migração 091): o DP manda
um documento para a obra, com prazo; a obra baixa no portal, devolve assinado
pelo portal, e o arquivo cai no cadastro da pessoa. E a rotina de cobrança do
agente JÁ cobrava devolução atrasada por WhatsApp.

O que entrou:

1. **"Mandar para a obra assinar"** dentro do desligamento: abre a devolução
   ligada ao pedido de rescisão, levando o arquivo que a contabilidade
   devolveu. Sem o arquivo, recusa — salvo se o DP disser que o papel vai por
   outro caminho.
2. **O agente confere o que volta — sem IA, sem custo de rede:** o arquivo
   chegou, não é minúsculo, o CPF da pessoa está no texto, a palavra
   "rescisão" aparece, e se o arquivo tem exatamente o tamanho do que foi
   enviado (sinal de que voltou sem assinatura). ⚠️ **E diz o limite: ele não
   enxerga assinatura.** Escaneado sem texto aparece como "não deu para ler —
   confira à mão".
3. **O DP valida ou recusa.** Recusar devolve a pendência à obra com o motivo
   e prazo novo. O passo só se cumpre com a validação.
4. Tipo de documento novo: **"Documentação rescisória assinada"**
   (`RESCISAO-ASSINADA`, sigilo pessoal), para o termo assinado não se
   confundir com o que a contabilidade mandou.
5. O vigia avisa a documentação assinada que chegou e espera validação.

### 19/11/2026 — A faixa do afastamento na janela da pessoa

Ele procurou como voltar um afastado para "Concluído" e não achou: *"não existe
a aba demandas"*. Existia, dentro do cadastro completo, dois cliques abaixo de
uma janela que não dizia que a pessoa estava afastada. Agora a janela da pessoa
(a do ponto e a ficha do ERP) mostra no alto "Afastado desde…", o que falta e
o botão **Registrar o retorno**, que abre direto o diálogo.

E o **afastamento antigo** (migração 111) tinha a data de início **estimada** —
para quem veio pela importação, a admissão. Com ela, o sistema cobrava ASO de
quem ficou uma semana fora. No retorno, a data passa a ser corrigível — **só no
afastamento antigo**; o novo teve a data informada na hora. Fica rastro
(`AFASTAMENTO_INICIO_CORRIGIDO`).

**Mexeu em arquivo compartilhado:** `routes.py` (só a rota de ações da
solicitação do DP ganhou três ações). Nada em `erp_base.html`, `permissoes.py`
ou `conftest.py`.

### 18/11/2026 — Liberar o acesso leva direto para configurar o acesso

**O pedido, com as palavras dele:** *"no ato da liberação já abrir a tela de
configurações do cadastro da pessoa. No caso é o administrador que vai ter
poderes para isso. Aí lá será designado o perfil dela, obras de acesso e etc.
E pronto."*

**O que acontece agora:** quem administra operadores confirma a liberação e
**cai direto em Configurações › Usuários, com o cadastro da pessoa aberto** —
perfil de acesso, perfis acrescentados, obras, cargo, fundo fixo e situação.
O resultado da liberação (inclusive o link do convite, quando o e-mail não
sai) aparece **dentro** dessa janela. Vale para as duas portas: a fila de
pedidos do portal e a ficha da pessoa.

Quem resolve a fila mas **não** administra operadores (o DP) não sai da tela
de Pessoal: libera, vê o aviso ali mesmo, e o acesso nasce com o padrão
seguro — administrativo de obra, preso à obra do cadastro.

**⚠️ O CAMINHO ERRADO QUE FOI DESFEITO NO MESMO DIA, e o motivo vale guardar:**
a primeira entrega foi uma **janelinha** na tela de Pessoal perguntando perfil
e obras. Estava certa no pedido anterior dele (*"tem que definir o acesso dele,
o perfil, as obras"*) e errada no desenho: virou **uma segunda tela com metade
dos campos** da tela de operadores que já existe. É exatamente a terceira porta
de que ele reclamou em 17/11 (*"era só para equalizar e complementar os
dados"*) — e um dia as duas divergiriam.

**A regra que isso confirma:** quando a resposta a "onde isso se configura?" já
existe numa tela, **leve a pessoa até ela**. Não recrie um pedaço dela onde a
ação começou.

**O que veio junto, e fica:**

1. **A resposta da fila emagreceu.** Ela mandava a lista de perfis e de cargos
   para desenhar aquela janelinha — uma consulta por abertura da tela de
   Pessoal, para uma lista que acabou morando em outro lugar. Agora manda só
   se a pessoa administra o acesso ou não.
2. **A trava do DP continua no servidor.** Nenhuma tela manda perfil ou obra,
   mas a rota segue recusando esses campos de quem não administra operadores —
   quem souber montar o pedido na mão não passa. Há teste.
3. **O recado não viaja escrito na URL.** Só uma marca conhecida e o link; o
   texto é montado na tela de destino, porque o aviso escreve HTML na página
   de quem administra o sistema.

**Mexeu em arquivo compartilhado** (importa para quem roda outro chat do ERP):
`routes.py`, `templates/erp_base.html` (ganhou um tipo de campo novo no
diálogo, uma lista de caixas de marcar — nasceu para a janelinha desfeita, mas
é genérico e qualquer tela pode usar) e `templates/erp_config.html`.

---

## Incidentes

(vazio)
