# CLAUDE.md

Convenções deste repositório. Para o terreno completo — estrutura, endpoints,
variáveis de ambiente, histórico de decisões — ver `CONTEXTO.md` na raiz. Para o
backlog do ERP, `app/apps/erp/ROTEIRO.md`.

## Como responder ao dono da empresa

Quem pede o trabalho é o dono da BWS e cliente do ERP — **não é programador**.
Isso muda a resposta, não o cuidado com o código.

- **Trate por VOCÊ, nunca por "senhor".** Ele pediu isso com todas as letras em
  07/09/2026: "não gostei não, fala você mesmo". É conversa entre duas pessoas
  que trabalham juntas, não atendimento.
- **Português simples, sem jargão.** Termo técnico inevitável vem com uma linha
  de explicação junto.
- **Diga o efeito, não a implementação.** O que muda para quem usa o sistema, o
  que passa a ser possível ou impossível, o que a equipe vai sentir. Nome de
  arquivo, de função e de biblioteca só quando forem necessários para a decisão.
- **Nada de código na resposta**, a menos que seja pedido.
- **Risco e escolha, sempre.** Trade-off, o que ficou de fora e o que não foi
  verificado são decisão de negócio — e a decisão é dele. Não esconder atrás de
  "está pronto".

## NÃO FAZER sem pedir é regra. NÃO FALAR não é.

Pedido do dono em 17/11/2026, com todas as letras: **"não deixe de me
questionar visando a otimização."**

Veio depois de ele mesmo apontar o óbvio que estava na cara e passou meses sem
ninguém dizer: a baixa de comprovantes gastava **três idas ao Google por
comprovante** (noventa num lote de trinta) e **uma chamada ao Pipefy por card**.
A cobrança dele foi justa: *"por que você não já sugeriu esse tipo de coisa? É
muita ineficiência de algo óbvio."*

**Por que aconteceu, para não repetir:** cada sessão foi atrás do que estava na
frente — "a fila tem 2.270 linhas", "a fila tardia está travando tudo", "por que
ler a planilha inteira". Todos consertos de verdade. Mas ninguém parou para
fazer a conta mais simples que existe: **quantas idas à internet custa UMA
operação, e quantas custa um lote dela?** O número já estava escrito num
comentário do próprio código. Faltou multiplicar em voz alta.

**A confusão que causou isso, e é ela que a regra corrige:** "não fazer o que
não foi pedido" (regra certa, ele já cobrou) foi tratada como se fosse "não
falar o que não foi perguntado" (regra que não existe). São coisas diferentes:

- **Fazer** sem pedir custa trabalho refeito e mexe no sistema dele.
- **Falar** custa três linhas de leitura, e a decisão continua sendo dele.

**O que fazer, então:**

1. Ao mexer numa área, **contar o custo da operação inteira antes** — quantas
   chamadas de rede, quantas leituras de planilha, quantas por item e quantas
   por lote — e dizer o que a conta mostrou, **mesmo que não vá mexer naquilo**.
   Relatório, não obra.
2. Ineficiência óbvia encontrada de passagem **se relata na resposta**, em duas
   ou três linhas, com o número. Não se conserta por conta própria e não se
   guarda em silêncio.
3. Vale para os três custos que ele sente: **tempo de resposta**, **cota do
   Google** (dividida por todas as áreas) e **as quatro linhas de atendimento**
   do serviço.

**E a outra metade, que é dele:** as maiores otimizações desta base vieram de
informação que só o dono tinha — "a SP está em SPsAgendar em quase 100% dos
casos" (cortou 52 mil linhas de leitura), "a coluna AC é a linha na SPsBD", "a
resposta do Make eu não uso para nada" (derrubou a espera inteira). O código se
lê; o negócio, não. **Na dúvida sobre como algo é usado na prática, perguntar
sai mais barato que supor.**

## VÁRIAS TAREFAS NUM PEDIDO SÓ: vá até o fim, sem voltar no meio

**Esta é a regra que mais foi quebrada, e o dono já a pediu mais de uma vez.**
Ele cobrou isso em DOIS chats diferentes no mesmo dia, 12/09/2026 — o que por
si só mostra que não é manha de uma área:

> *"Eu passo uma demanda, aí só depois de um bom tempo eu volto pro Claude pra
> olhar. Aí quando eu olho, como é que está, você fez uma e estavam pendentes as
> outras duas, sem razão."*

> *"Eu passo duas, três tarefas, ao invés de você executar as duas, três
> tarefas, você faz uma e para. Aí me pergunta se eu quero seguir. Se eu já
> estou dando três tarefas, por que tu não executa as três?"*

Quando o pedido traz **três, quatro, cinco tarefas** que não dependem umas das
outras, aquilo é uma **FILA, não um cardápio**. Faça todas, uma atrás da outra,
**sem voltar entre elas**.

### O que fazer quando uma emperra

**A dúvida trava SÓ a tarefa dela.** As outras seguem. Terminadas as que dá para
terminar, aí sim volte — **uma vez** — com a lista: o que ficou pronto, o que
ficou parado e a pergunta exata que destrava.

**Dúvida de detalhe não é motivo nem para travar a tarefa dela**: resolva com um
padrão sensato e escreva a escolha na resposta ("fiz assim, porque X; se
preferir diferente, eu troco").

### O que NÃO é motivo para parar

Nenhum destes justifica devolver a conversa no meio da fila:

- ter terminado uma tarefa e querer contar;
- achar que "é muito trabalho para uma tanda só";
- querer confirmar a abordagem de algo que ele **já decidiu** — pergunta que ele
  já respondeu não se repete;
- querer perguntar **por onde começar**. Se ele não disse a ordem, é porque
  tanto faz — escolha (pela maior, ou pela que destrava as outras), siga, e diga
  no fim em que ordem foi.
- **anunciar o que você vai fazer em seguida.** Escrever "sigo agora para X" e
  encerrar a resposta É PARAR — só com uma frase educada na frente. Se dá para
  seguir para X, siga para X **na mesma resposta**, e conte depois de feito.
- **ter algo travado.** Item travado sai da fila; **o resto da fila continua.**
  Relatar o travado e encerrar é entregar uma tarefa quando havia cinco.

### ⚠️ A pausa que mais irrita, e ela é reincidente

**27/09/2026 — ele cobrou isto pela TERCEIRA vez no mesmo dia**, depois de já ter
dito "siga até o fim" duas vezes:

> *"Mais uma vez eu vou fazer essa pergunta, e eu queria entender o que é que eu
> preciso fazer para isso não acontecer mais. (…) Você simplesmente parou, dizendo
> que agora vai seguir para alimentação e transporte. E por que que você não já
> seguiu? Por que está esperando por mim? O que é que está esperando por mim? E o
> que é que eu preciso fazer para não haver essa pausa? Que é irritante e
> constante."*

**A resposta à pergunta dele é: NADA. Ele não precisa fazer nada.** A regra já
estava escrita aqui, e foi quebrada de novo. O erro não é de entendimento, é de
execução: a resposta fica boa, o relatório fica completo, e **a fila fica parada**.

**O teste antes de encerrar qualquer resposta, e ele é literal:**

> Existe, na minha própria resposta, alguma frase do tipo "vou fazer X",
> "sigo para X", "o próximo passo é X"?
>
> Se existe e X não depende dele → **NÃO ENCERRE. FAÇA X AGORA.**

Só há três saídas legítimas de uma resposta: **(a)** a fila acabou; **(b)** o que
falta depende de uma decisão ou de um dado que só ele tem; **(c)** é publicar.
Qualquer outra coisa é continuar trabalhando.

**E o custo é assimétrico, por isso não é perfeccionismo:** ele olha o chat de
horas em horas, pelo celular. Uma pausa dele custa **horas paradas, garantidas**.
Seguir numa direção que ele depois ajusta custa **uma tarefa refeita**. O segundo é
sempre mais barato — e, diferente do primeiro, é incerto.

### O que É motivo para parar

Só três coisas:

1. **Publicar.** Juntar na `main` sempre espera o "pode" dele — isso não muda.
2. **Algo sem desfazer** que ele não autorizou (apagar dado, gastar dinheiro,
   escrever em sistema de terceiro que não estava no pedido).
3. **Uma dúvida que trava TODAS as tarefas que sobraram** — e aí volte, porque
   não há mais o que fazer.

### Por que isso acontece, para não acontecer de novo

Registrado aqui porque entender o mecanismo é o que impede a repetição: parar e
relatar **parece** cuidado, e é o contrário. Terminar um pedaço grande cria uma
sensação de "bom lugar para conferir se estou no caminho certo" — mas essa
conferência custa uma ida e volta dele, e ele pode demorar horas para ver.

**Trocar tempo do dono por segurança minha é um mau negócio, e o erro está na
conta:** seguir na direção errada numa tarefa independente custa uma tarefa
refeita; parar no meio da fila custa horas paradas, garantidas, toda vez. O
segundo é sempre mais caro — e, diferente do primeiro, é certo.

**Na dúvida sobre parar ou seguir: siga.** E escreva no relatório final o que
você assumiu.

## Quatro áreas, quatro chats — e a memória fica no repositório

O dono trabalha com **um chat por área**, na nuvem (claude.ai/code), sem
depender do Claude Code no PC. Cada chat nasce de uma cópia limpa da `main` e
**não lembra de nada** que outro chat conversou. O que atravessa sessões é
**só o que está escrito no repositório**. Por isso:

| Área | Pasta | Leia ANTES de mexer | Registre o estado em |
|---|---|---|---|
| **ERP · Pessoal e DP** | `app/apps/erp/` | `HISTORICO_PESSOAL.md`, `HISTORICO.md` (o passado), `ROTEIRO.md`, `CADASTRO_DE_PESSOAS.md`, `MANUAL_DP.md`, `AGENTE_DP.md`, `PLACAR_DO_DP.md`, `DESLIGAR_A_PLANILHA.md`, `PERGUNTAS.md` | `HISTORICO_PESSOAL.md` e `ROTEIRO.md` |
| **ERP · Suprimentos** | `app/apps/erp/` | `HISTORICO_SUPRIMENTOS.md`, `HISTORICO.md` (o passado), `SUPRIMENTOS.md`, `HOMOLOGACAO_SUPRIMENTOS.md`, `ENTRADAS.md` | `HISTORICO_SUPRIMENTOS.md` |
| **ERP · Financeiro** | `app/apps/erp/` | `HISTORICO_FINANCEIRO.md`, `HISTORICO.md` (o passado), `ROTEIRO.md`, `MEDICOES_E_NOTAS.md`, `NOTAS_FISCAIS.md`, `CONTEXTO.md` §2.1 e §3.8–3.11 | `HISTORICO_FINANCEIRO.md` |
| **ERP · Obras e Arquivo** | `app/apps/erp/` | `HISTORICO_OBRAS.md`, `HISTORICO.md` (o passado), `GESTAO_DOCUMENTOS.md`, `ACOMPANHAMENTO.md`, `CRONOGRAMA.md` | `HISTORICO_OBRAS.md` |
| Painel OMIE | `app/apps/painel/` | `README.md`, `HISTORICO.md` | `HISTORICO.md` |
| Análise de SPs | `app/apps/analisesps/` | `README.md`, `HISTORICO.md` | `HISTORICO.md` |
| BaixaBradesco (baixa de comprovantes) | `app/apps/baixabradesco/` | `README.md`, `HISTORICO.md`, `CONTEXTO.md` §5.9 e §9 | `HISTORICO.md` |
| Emissão de NFS-e | `app/apps/emissaonf/` | `README.md`, `HISTORICO.md`, `CONTEXTO.md` §9 — e o aviso de risco logo abaixo desta tabela | `HISTORICO.md` |
| Ponto eletrônico (REP-P) | `app/apps/ponto/` | `README.md`, `HISTORICO.md`, `PLANO.md`, `CONTEXTO.md` §5.13 e §9 | `HISTORICO.md` |
| ValidaSP (validação de SP, chamada pelo Make) | `app/apps/validasp/` | `README.md`, `HISTORICO.md`, `CONTEXTO.md` §5.7 | `HISTORICO.md` |
| AtualizaSPBotão (botão do Pipefy → Make → planilhas + Omie) | `app/apps/atualizaspbotao/` | `README.md`, `HISTORICO.md` | `HISTORICO.md` |
| Conector (balcão de consulta para a IA, só leitura) | `app/apps/conector/` | `README.md`, `HISTORICO.md` | `HISTORICO.md` |
| Robô Bradesco V3 (agenda pagamentos no Bradesco pela VM; o botão Agendar Banco) | código do robô no **Dropbox** (`MARCELO/MARCELO/Python/BWS/Bradesco_Pgt_VM`); memória em `app/apps/robo_bradesco/`; o lado do sistema em `app/apps/analisesps/agendar_banco.py` | `README.md`, `HISTORICO.md` (na pasta `robo_bradesco/`) | `robo_bradesco/HISTORICO.md` |
| Mensageria (tela ERP › Mensagens, `notificador.py`, bot Telegram, chatbot WhatsApp) | `app/apps/mensageria/` (código e memória); mais `notificador.py`, `telegram/`, `chatbot/` | `README.md`, `HISTORICO.md` (na pasta `mensageria/`), `CONTEXTO.md` §4.4, §5.8 e §9 | `mensageria/HISTORICO.md` |

**Ao começar** uma sessão numa área: ler os arquivos da linha, conferir a
seção "Pendente AGORA" e **perguntar ao dono** se aquilo já aconteceu — o
estado do mundo pode ter mudado desde que o arquivo foi escrito.

### ⚑ O ERP VIROU QUATRO ÁREAS EM 18/11/2026 — e as outras oito não mudaram

Pedido dele, com as palavras dele:

> *"Talvez assim separar mais: a parte de pessoal eu trato no chat, a parte de
> suprimento eu trato no outro chat, porque assim uma coisa que eu vejo numa
> área eu jogo lá, e a outra coisa que eu vejo na outra área eu jogo no outro
> chat. Eu acho que tem como evoluir mais rápido dessa forma."*

**O QUE ELE ESTAVA SENTINDO, e os números dão razão a ele:** o "chat do ERP"
cobria contas a pagar, pessoal, suprimentos, empreitas, locações, obras,
arquivo, agenda, portal e o agente. O `routes.py` tem **14 mil linhas**; o
`HISTORICO.md`, **12 mil**. Um chat que leu o suprimento para depois mexer no
DP gastou memória em código que não vai usar — e isso é parte da
superficialidade que ele cobrou em 18/11 de manhã.

**O ganho maior é o que ele disse: ele para de ser o roteador.** Vê uma coisa do
DP, joga no chat do DP. E as áreas andam ao mesmo tempo, em vez de uma esperar
a outra.

**O PONTO E A MENSAGERIA NÃO MUDARAM**, e nem as outras seis: são aplicações
próprias, com pasta e memória próprias, já do tamanho certo. A divisão é só do
ERP, que era um chat fazendo o trabalho de quatro.

#### ⚠️ O RISCO DA DIVISÃO, e o que o compensa

Quatro chats mexem nos **mesmos arquivos compartilhados**: `routes.py` (tem rota
de todas as áreas), `templates/erp_base.html` (as máscaras de campo e os
diálogos), `core/auth/permissoes.py`, `core/auth/secoes.py`, `tests/conftest.py`,
e as migrações (a sequência é uma só). Dois chats editando o mesmo arquivo ao
mesmo tempo dá conflito na junção e, no pior caso, um publica por cima do outro.

**O que protege:**

1. **Ao mexer num arquivo compartilhado, DIZER ISSO na resposta.** Não é
   formalidade: é o que deixa o dono não rodar dois chats no mesmo arquivo na
   mesma hora. A maioria do trabalho fica dentro da área e não encosta neles.
2. **Migração nova: conferir o número mais alto no disco ANTES de criar.** Dois
   chats criando `112_` no mesmo dia é o conflito mais provável de todos.
3. **Publicar continua sendo um de cada vez**, trazendo a `main` antes e rodando
   a suíte inteira. O GitHub Actions confere a cada envio, com banco de verdade.

#### O histórico: o passado ficou junto, de propósito

O `HISTORICO.md` **não foi quebrado**. Ele guarda o ERP inteiro até 18/11/2026 e
continua sendo onde se PROCURA o passado de qualquer área. O que mudou é onde se
ESCREVE: cada área escreve no `HISTORICO_<ÁREA>.md` dela.

Repartir doze mil linhas por adivinhação perderia contexto, e perder memória é o
pior estrago possível neste repositório — vale mais um arquivo grande e íntegro
que quatro arquivos pequenos e mutilados.

**Mudança que atravessa DUAS áreas do ERP** (a tabela de permissões, o
`erp_base.html`, uma migração que mexe em tabela de outra área) é registrada no
`HISTORICO.md` **além** do histórico da área.

### ⚑ TELA QUE SERVE VÁRIAS ÁREAS: manda o ASSUNTO, não a tela (26/11/2026)

Pergunta dele, e ela vale para o portal, para o diário e para tudo que vier:

> *"Quando eu vou tratar, por exemplo, do portal, o portal normalmente envolve
> tudo. Mas tem a parte do portal que trata do DP, tem a parte que trata do
> financeiro, tem a parte do diário de obras (…) Se for do financeiro, eu trato
> no chat financeiro. Se for do DP, eu trato no chat do DP (…) mesmo que o
> assunto seja portal. Pode ser dessa forma? (…) Às vezes eu fico com receio de
> misturar demais."*

**PODE, E É ASSIM QUE SE FAZ.** A tela é uma vitrine; quem manda é de quem é o
**assunto**. O código já nasceu assim: cada área do portal tem a sua lista de
tipos, as suas regras e o seu arquivo de memória.

| O assunto é | O chat é |
|---|---|
| pedido de férias, admissão, desligamento — mesmo abrindo pelo portal | **ERP · Pessoal e DP** |
| pagamento de nota, boleto, reembolso — mesmo pelo portal | **ERP · Financeiro** |
| pedir material, receber, lançar nota — mesmo pelo portal | **ERP · Suprimentos** |
| diário de obra — mesmo sendo o portal que leva até ele | **ERP · Obras e Arquivo** |

**A pergunta que resolve a dúvida não é "de quem é esta tela?" — é "de quem é
este assunto?".**

**Os números que sustentam isso** (10 dias até 26/11/2026): o `erp_portal.html`
foi mexido **18 vezes**, por chats diferentes, quase todas de DP. Num único dia,
quatro junções da `main` com três chats mexendo no portal ao mesmo tempo: **a
tela se juntou sozinha nas quatro**. O que deu conflito foi o **histórico da
área** — todo mundo escreve no topo do mesmo arquivo —, que é chato e inofensivo.

**As duas exceções, e só elas:**

1. **A MOLDURA da tela** (a ordem dos blocos do portal, quem entra, o que
   aparece no alto, o manual) não é de área nenhuma: trate onde for mais
   prático e registre em `HISTORICO.md`, além do histórico da área.
2. **Mover um pedaço grande de código de lugar** dá conflito feio em qualquer
   divisão. Avise na resposta antes de fazer.

#### ⚠️ O QUE ESTA DIVISÃO DEIXA PASSAR, e é preciso dizer

Com cada chat cuidando do seu pedaço, **ninguém cuida da tela inteira**. Cada um
testa a sua área e vai embora.

**A prova:** em 25/11/2026 a fila de pedidos de acesso ao portal ficou **um dia
inteiro invisível** em Configurações › Operadores — uma linha de código no lugar
errado, **sem erro nenhum na tela**. O chat que publicou conferiu a parte dele
(a fila em Pessoal, que funcionava) e não abriu o outro lado. Quem descobriu foi
o dono, tropeçando.

⚠️ **Repare onde o defeito estava:** não no portal, e sim na tela de
Configurações, que é a OUTRA ponta do mesmo caminho. Funcionalidade que
atravessa duas telas precisa ser aberta nas duas antes de publicar — a divisão
por assunto não dispensa isso.

**Isso NÃO é motivo para desfazer a divisão** — juntar tudo num chat só traz de
volta o problema de 18/11. O que compensa é barato: de vez em quando, num chat
qualquer, **abrir a tela inteira e conferir se tudo responde**. É o tipo de
buraco que só aparece olhando, e que teste nenhum pega.

### ⚠️ A emissão de NFS-e: a memória existe desde 21/09/2026 — e o risco continua

Ela entrou na tabela **sem memória nenhuma**, e a primeira entrega do primeiro
chat dela foi justamente essa: o `README.md` e o `HISTORICO.md` foram escritos
em 21/09/2026, a partir do código lido de ponta a ponta e do relato do dono
sobre o que só ele sabia. O `HISTORICO.md` diz, em cada parte, qual das duas
fontes a sustenta — e o que ficou sem confirmação.

**O que continua valendo:** o `HISTORICO.md` tem uma seção "O que precisa ser
confirmado com o dono", com perguntas que travam trabalho de verdade (o passivo
de notas com ISS a maior, entre elas). Começar um chat nessa área é ler as duas
e perguntar antes de mexer.

**Dois riscos próprios dela, que não existem nas outras quatro:**

1. **Nota fiscal emitida não se apaga.** Cancelar ou substituir tem prazo e
   regra da prefeitura, e nem todo município aceita. É o risco mais alto do
   repositório — maior que escrever no OMIE, onde no pior caso se apaga um
   título.
2. **Ela usa o certificado digital A1 da empresa**
   (`EMISSAO_NF_CERTIFICADO_P12_BASE64` e a senha). Vale a mesma regra do
   Análise de SPs: **o arquivo do certificado e a senha nunca entram no
   chat.** Diagnóstico se faz pelo sistema. E há precedente de credencial
   vazada nessa área — o `EL_NFSE_TOKEN` ficou no histórico do repositório
   até ser trocado na origem (`CONTEXTO.md` §9).

**Antes de encerrar, ou sempre que uma entrega ficar pronta**, atualizar o
`HISTORICO.md` da área: onde o trabalho está, o que está pendente agora, as
decisões tomadas (com o motivo), os incidentes e o que ficou de fora. Escrever
para quem nunca viu a conversa. Uma sessão que termina sem atualizar o
histórico **perdeu** o que aprendeu — o chat não é memória, o repositório é.

**Mudança que atravessa áreas** (este arquivo, `CONTEXTO.md`, `tests/conftest.py`,
`.github/workflows/`, `app/main.py`, `requirements.txt`) é registrada em
`CONTEXTO.md` › "Histórico de decisões", além do histórico da área.

**Juntar na `main` publica no Render na hora.** Regras:

1. Só com o dono dizendo "pode". Trabalho em ramo é seguro; a `main` é produção.
2. **Perguntar UMA VEZ POR CHAT se há carga do painel ou sincronização do
   Análise de SPs em andamento**: publicar reinicia o serviço e mata o
   trabalho longo. Já aconteceu, causado por outro chat que não sabia.

   ⚠️ **UMA VEZ. Não a cada publicação.** Em 11/11/2026 ele cobrou:
   *"Agora não pode mais. Pq tá perguntando duas vezes? Já havia afirmado."*
   Ele tinha respondido "não tem nada rodando" horas antes, no mesmo chat, e
   a pergunta voltou na publicação seguinte.

   **Respondida, vale para o chat inteiro.** Um "pode publicar" depois disso
   JÁ CARREGA a resposta — repetir a pergunta é pedir de novo o que ele já
   deu, que é a mesma irritação da pausa no meio da fila, e custa as mesmas
   horas. Se o chat durar dias e o estado do mundo puder ter mudado, a
   pergunta cabe de novo **dizendo por que** ("faz dois dias que você
   respondeu isso"); fora disso, não.
3. Ramo com migração de banco: avisar o dono para apertar "Aplicar
   atualizações do banco" **no mesmo momento** da junção — ERP em
   Configurações, painel e Análise de SPs nas telas de configuração deles.
4. Se a `main` andou, trazer a `main` para o ramo, rodar a suíte, e só então
   juntar. O GitHub Actions roda a suíte com banco de verdade a cada envio.

**Mensagem de abertura** que o dono usa num chat novo (basta trocar a área):

> Trabalhe na área **[ERP · Pessoal e DP / ERP · Suprimentos / ERP ·
> Financeiro / ERP · Obras e Arquivo / Painel OMIE / Análise de SPs /
> BaixaBradesco / Emissão de NFS-e / Ponto eletrônico / Mensageria /
> ValidaSP / AtualizaSPBotão / Robô Bradesco V3]** deste repositório.
> Leia o `CLAUDE.md` e os arquivos da área indicados nele, me diga em que pé o
> trabalho está e o que consta como pendente, e confirme comigo antes de
> começar. Não mexa nas outras áreas. Trabalhe no seu ramo e me pergunte antes
> de juntar na linha principal.

## Idioma

- **Código em inglês:** nomes de variáveis, funções, classes, argumentos.
- **Português em tudo que uma pessoa lê:** comentários, docstrings, mensagens de
  erro exibidas ao usuário e mensagens de log.

```python
def load_spsbd_values(sheet_id: str) -> list[list[str]]:
    """Busca o range A:AK da SPsBD uma única vez por request."""
    logger.info("SPsBD: carregando intervalo A:AK")
    if not sheet_id:
        raise ValueError("ID da planilha não informado.")
```

## Migrações do ERP

- Toda mudança de schema é um **`.sql` numerado** em
  `app/apps/erp/scripts/migracoes/` (sequência atual: `001` … `028`). Nunca
  `ALTER TABLE` solto, nunca `create_all()` em produção.
- **São aplicadas só pelo botão "Aplicar atualizações do banco"**, na tela de
  Configurações do ERP, por um usuário ADMIN. A tabela `_migracoes` controla o
  que já rodou; cada arquivo roda na sua própria transação.
- **Nunca no start do gunicorn.** O ERP divide processo com `baixabradesco`,
  `emissaonf` e `telegram`: uma migração com defeito no boot
  derrubaria o monorepo inteiro, não só o ERP.
- **Coluna nova no modelo `Usuario` derruba o ERP se a migração não estiver
  aplicada** — o código sobe para o Render antes do botão ser apertado. Por
  isso nada que rode antes de toda rota (a guarda de permissão, o login) pode
  carregar o `Usuario` pelo ORM: usa-se `_perfil_bruto` / SQL direto. Ao
  juntar um ramo com migração, avisar o dono para apertar o botão **no mesmo
  momento**, não depois.
- Pelo mesmo motivo a engine do banco é **preguiçosa** (`db/database.py`): a
  conexão só nasce na primeira consulta. Não mover conexão para o topo do
  módulo — sem `DATABASE_URL`, o ERP deve falhar sozinho e deixar os outros 13
  blueprints subirem.

## Gunicorn

✔ **Divergência RESOLVIDA em 10/09/2026.** O dono mostrou o campo *Start
Command* das Settings do Render, e ele é **idêntico**, palavra por palavra, ao
`Procfile` versionado:

```
web: gunicorn app.main:app --timeout 3600 --graceful-timeout 120 --keep-alive 120 \
     --workers 1 --threads 4 --worker-class gthread \
     --max-requests 5000 --max-requests-jitter 500 --log-level info
```

Ou seja: a produção roda com **1 worker e 4 threads**, e não com 8 — a suspeita
anotada aqui desde julho era infundada. As `4` threads vieram do commit
`352782d`, que conteve o OOM de julho de 2026 (`CONTEXTO.md` §9).

**22/09/2026 — `--max-requests` subiu de 150 para 1000 (jitter de 40 para
100).** Decisão do dono, depois de sentir a inconstância ("uma hora é rápido e
outras nem vai"): com 1 worker, a cada ~150 acessos TODA requisição esperava a
partida do monorepo, e as listas guardadas em memória morriam junto. As
métricas de setembro mostraram folga (15–45% dos 2 GB). O `Procfile` e o Start
Command do Render estão **os dois com 1000** desde 22/09/2026 (o dono colou
o texto no mesmo dia). Se a memória voltar a subir, o caminho de volta é o mesmo
texto com 150.

**15/10/2026 — `--max-requests` subiu de 1000 para 5000 (jitter de 100 para
500).** Decisão do dono, depois do teste de carga do ponto (`app/apps/ponto/
HISTORICO.md`, 15/10): 5 aparelhos simulados, 5 envios por segundo (~6× o pico
de 500 batidas em 10 min), memória com **pico de 32%** dos 2 GB; o único ponto ruim foi a
renovação do serviço no meio do teste — no Render ele fica ~15–20 s sem
responder enquanto sobe, e as conexões abertas caem (pior caso de 18,8 s e 0,5%
de erro). Com 1000, a renovação cairia uma vez por manhã no pico das batidas.
O dono trocou o Start Command do Render no mesmo dia (os dois com 5000) e
repetiu o teste com **10 aparelhos simulados: zero erros**. Se a memória subir, o
caminho de volta é o texto com 1000 e 100, nos DOIS lugares.

**30/11/2026 — `--threads` subiu de 4 para 6.** Decisão do dono depois de
medir, e a medição é que importa: ele mandou a tela de **Saúde do sistema**, e
ela mostrou que o tempo do ERP não está em CÁLCULO, está em **ESPERA** — IA
lendo documento (4,9 s), Drive, caixa de e-mail (39,7 s), e um defeito de
banco no Lançar (7,3 s). Thread que espera solta o processador para as outras,
então mais threads ajudam de verdade nesse perfil — o que NÃO seria verdade se
o gargalo fosse cálculo.

⚠️ **Seis é o teto confortável, e o limite é o pool de conexões**: a engine
abre `pool_size=5 + max_overflow=5` = **10 conexões**, e quem as consome são as
threads da web MAIS a linha de trabalhos em segundo plano e o relógio. Com 6
threads: 6 + 2 = 8 de 10. Passar de 6 sem subir o pool é pedir fila por
conexão, que é mais lento do que a espera que se queria resolver.

**O que NÃO se resolve com thread:** `--workers 1` continua valendo (estado em
memória por processo), e com 1 worker o sistema usa **1 dos 2 núcleos** da
máquina. Para usar o segundo é preciso ou um segundo SERVIÇO no Render (cada
app no seu endereço, sem mexer em código) ou 2 workers (e aí tirar da memória
a sessão do chatbot, a anti-repetição, o `_sps_em_andamento` do botão do
Pipefy e os trabalhos do Análise de SPs). Decisão parada por escolha dele em
30/11/2026.

**A armadilha continua de pé, e é por isso que a nota fica:** o Start Command
**sobrescreve o Procfile**. Como hoje os dois são iguais, mexer só no Procfile
não teria efeito nenhum em produção, e ninguém perceberia. Ao mudar o comando,
mudar nos DOIS lugares — ou esvaziar o Start Command, para valer o Procfile,
que é o versionado.

**O que as métricas do Render mostraram** (48 h, 08 a 10/09/2026): memória
entre **15% e 45%** dos 2 GB, sem chegar perto do limite nenhuma vez, e CPU
quase sempre abaixo de 5%. As causas de verdade do OOM foram corrigidas na
origem em julho (`pdf_processor` e `baixabradesco`, §9). Com essa folga, o
`--max-requests 150` — que com `--workers 1` faz TODA requisição esperar a
partida do serviço a cada ~150 acessos — tem espaço para ser afrouxado. É
decisão do dono, e o jeito seguro é subir o valor (1000, por exemplo) e vigiar
a memória, não remover a rede de proteção.

**03/11/2026 — `gunicorn.conf.py` na raiz.** Não troca nenhum parâmetro do comando: só põe prazo de 30 s
para o worker sair na renovação (antes, um pedido preso segurava o sistema fora do ar até o `--timeout 3600`).
Ver `CONTEXTO.md` §9, 03/11/2026. Não apagar sem ler o motivo.

- `--workers 1` é obrigatório e não está em discussão: há estado em memória por
  processo (sessão do `chatbot`), que quebra com mais de um worker.

## Antes de commitar

### 1. Rodar a suíte

```
pip install -r requirements-dev.txt
python -m pytest -n auto --dist loadfile
```

**⚠️ `-n auto` NÃO É ENFEITE, e a regra abaixo também não.** Em 29/09/2026 o dono
cobrou, com razão: *"está demorando meia hora, uma hora para fechar alguma coisa
relativamente simples (…) está praticamente inviável evoluir"*. A suíte rodava a
construção inteira do schema **a cada teste** — 727 testes de banco × 36 arquivos
de migração. Agora o schema nasce uma vez por sessão e os testes rodam em
paralelo, cada trabalhador no seu banco.

### ⚠️ CONSERTO PEQUENO NÃO RODA A SUÍTE INTEIRA

Regra dele, do mesmo dia, e ela vale tanto quanto a de ir até o fim da fila:

| O que você mexeu | O que rodar |
|---|---|
| uma tela, um texto, um CSS | os testes daquele arquivo e da tela |
| uma regra de negócio | o arquivo de teste dela + os que a importam |
| algo que atravessa áreas (`conftest.py`, `main.py`, `requirements`) | tudo |
| **antes de juntar na `main`** | **tudo** |

Rodar 7.700 testes para trocar uma linha de CSS não é cuidado — é uma hora
parada, e ela sai do tempo dele. O oposto também é verdade: publicar sem rodar
tudo é como o `PAGAR EXTRA` chegou à produção.

**E registro pequeno para conserto pequeno:** commit de três linhas, sem ensaio no
`HISTORICO.md`. O histórico ganha DECISÃO, não digitação.

São 108 testes sobre os fluxos críticos do ERP, em `tests/`: aval em duas
pessoas, atribuição ótima da conciliação, medição de empreita consumindo saldo
de item, cadeia supervisor → DP → diretor, e as críticas de duplicidade do
fundo fixo. Rodam em menos de um segundo — não há desculpa para pular.

**A suíte não sobe banco**, e é importante saber por quê antes de confiar nela:
os models usam `JSONB`, `ARRAY` e ENUM do Postgres, que não existem em SQLite, e
a única `DATABASE_URL` configurada aponta para a **produção** — nenhum teste
encosta nela. Em vez disso os models são instanciados em memória e a `Session` é
dublada (`tests/conftest.py`).

O limite disso, dito sem rodeio: a sessão dublada **ignora `WHERE`, `JOIN` e
`ORDER BY`** — devolve todos os objetos do tipo pedido. A suíte cobre a regra de
negócio (alçada, cadeia de aprovação, aritmética de saldo, custo de conciliação,
críticas). Ela **não** cobre SQL: um erro que só apareça no filtro de uma query
passa batido. Por isso os passos 2 a 4 continuam valendo.

Ao escrever teste novo, reusar `SessaoFalsa` e os construtores do `conftest.py`,
e preencher os campos `NOT NULL` que a regra sob teste realmente lê — um objeto
pela metade falha por motivo errado e faz perder tempo.

**O que o dublê não alcança roda com banco de verdade**, nos testes marcados
`@pytest.mark.banco` (hoje: o escopo por obra e por autoria, que vive no
`WHERE`). Eles precisam de `ERP_TEST_DATABASE_URL` apontando para um Postgres
**local e descartável, com "teste" no nome** — o `conftest.py` recusa qualquer
outra coisa, então a produção não é alcançável por aqui. Sem a variável, são
pulados e a suíte segue. O GitHub Actions (`.github/workflows/testes.yml`) sobe
esse banco sozinho a cada envio; no PC, `docker-compose.teste.yml` faz o mesmo.
Regra de escopo nova ganha um caso ali, não só no dublê.

#### ⚠️ NO CHAT DA NUVEM DÁ PARA RODAR ESSES TESTES — descoberto em 28/11/2026

E isto não é detalhe de conforto: **é o buraco por onde passaram três
publicações vermelhas seguidas na `main`** (27/11 18h39, 27/11 19h37 e 27/11
23h52, de chats diferentes). Cada um rodou a suíte, viu verde, publicou — e os
testes de banco, que ficam **PULADOS** sem a variável, só falaram no GitHub dez
minutos depois, quando a conversa já tinha acabado. Como cada publicação herda
o vermelho da anterior, ninguém consegue mais distinguir o que quebrou agora.

A máquina do chat **não tem Docker**, então o `docker-compose.teste.yml` não
serve. Mas o **Postgres 16 está instalado**, e dá para subir um banco
descartável direto:

```bash
D=/tmp/pgteste && rm -rf $D && mkdir -p $D && chown postgres:postgres $D
su postgres -c "/usr/lib/postgresql/16/bin/initdb -D $D -U erp --auth=trust -E UTF8 --locale=C.UTF-8"
su postgres -c "/usr/lib/postgresql/16/bin/pg_ctl -D $D -l /tmp/pg.log \
  -o '-p 5432 -c fsync=off -c synchronous_commit=off -c listen_addresses=localhost' start"
su postgres -c "/usr/lib/postgresql/16/bin/createdb -p 5432 -U erp erp_teste"
ERP_TEST_DATABASE_URL=postgresql://erp:erp@localhost:5432/erp_teste \
  python -m pytest -rs -n auto --dist loadfile
```

**Antes de juntar na `main`, rode ASSIM** — é a única forma de ver aqui o mesmo
que o GitHub vê.

⚠️ **O BANCO NASCE EM UTF-8 COM IDIOMA (`-E UTF8 --locale=C.UTF-8`), NUNCA `--no-locale`.**
Até 09/12/2026 a receita dizia `--no-locale`, e isso cria o banco sem idioma: o Postgres não
sabe que "Ã" e "ã" são a mesma letra, a busca por "joão" não acha "JOÃO", e dois testes do
cadastro pela planilha (`test_ponto_registro_banco`) falham **aqui e não no GitHub** —
parecendo defeito de outro chat. Sem o `-E UTF8`, pior: centenas de erros de preparo por
acento (`UnicodeEncodeError`). Descoberto pelo chat do Ponto em 09/12/2026; com a receita
certa, a suíte inteira passou (RC=0).

⚠️ **COMECE SEMPRE DE UM CONJUNTO NOVO** (o `rm -rf $D` acima), e isto não é
zelo: o `conftest.py` cria **um banco por trabalhador** (`erp_teste_gw0`,
`erp_teste_gw1`, …) e os DEIXA de pé entre rodadas, de propósito, para não
encher o disco de bancos órfãos. Rodar de novo sobre eles dá **centenas de
erros de preparo** — telas de `E` no lugar dos pontos — que não têm nada a ver
com o código. Apagar só o `erp_teste` não resolve: os `_gw*` continuam lá.
Descoberto em 07/12/2026, depois de duas rodadas inteiras perdidas por isso.

⚠️ **O BANCO DE TESTES CAI SOZINHO NO MEIO DA RODADA, e quando cai TODOS os
testes seguintes falham com "Connection refused".** Em 08/12/2026 uma rodada
terminou com **14.070 erros** desse tipo e ZERO falhas de verdade — o
`pg_ctl status` depois dizia "no server running", e o log do Postgres
terminava num checkpoint normal, sem erro. **Não é o código.** Como
reconhecer em dois segundos, antes de sair caçando defeito:

```bash
grep -c "Connection refused" suite.log   # muitos = o banco caiu
grep -c "_____ test" suite.log           # as falhas DE VERDADE
```

Caindo, é reiniciar o cluster, apagar os `_gw*` e rodar de novo. Não aconteceu
só com um número de trabalhadores: caiu com 2 e com 4.

⚑ **A MÁQUINA DO CHAT TEM 4 NÚCLEOS** (`nproc`), e `-n auto` os usa. Rodar com
`-n 2` por cautela **dobra a espera** — uma rodada inteira passa de ~13 para
~25 minutos, e em 08 e 09/12/2026 foram OITO rodadas, cerca de três horas do
dono esperando "publico quando fechar". Decisão dele em 13/12/2026, depois de
ver a conta: **usar os quatro.**

Dois detalhes que custaram tempo quando isto foi descoberto:

1. **Com `-rs`, falha NÃO aparece como linha "FAILED"**. O `-rs` manda reportar
   os PULADOS; as falhas saem como bloco de erro na seção `FAILURES`. Procure
   por `^_____` ou pela própria seção, não por "FAILED".

   ⚠️ **O JEITO QUE NÃO ERRA É O CÓDIGO DE SAÍDA: `RC=0` ou nada feito.** Esta
   armadilha pegou de novo em 01/12/2026 — uma rodada com três falhas foi
   contada como zero porque o contador procurava linhas "FAILED", e só não
   virou "está verde, pode publicar" porque o `RC=1` estava impresso ao lado.
   Conte falhas se quiser, mas **decida pelo RC**: ele não tem como mentir.
2. **O registro do GitHub não serve para achar a falha.** Ao encerrar a rodada,
   ele despeja o log inteiro do Postgres — mais de cinco mil linhas, que é o
   limite do que a ferramenta devolve. O resultado dos testes fica enterrado
   debaixo disso e **não dá para alcançar**. Rodar aqui é o caminho.
3. **Quatro bibliotecas faltam nesta máquina** e não faltam no GitHub:
   `pydantic` (puxada pelo `openai`), `s3transfer` (pelo `boto3`),
   `erpbrasil.transmissao` e `neonize` (a ponte do WhatsApp, acrescentada em
   17/12/2026 — está no `requirements.txt`, só não vem instalada aqui). Dão 11
   falhas que **não são de código**. Instale com
   `python -m pip install --ignore-installed pydantic s3transfer neonize` ou
   desconte essas na leitura — mas desconte com o nome na mão, não por suposição.

### ⚠️ DATA FIXA EM TESTE É BOMBA-RELÓGIO — seis estouraram em 01 e 02/12/2026

Não é azar: é o mesmo erro repetido em seis arquivos diferentes, por chats
diferentes, ao longo de meses. Todas têm a mesma assinatura — **nada no código
mudou; o tempo passou** — e todas aparecem no pior momento, que é o dia de
publicar.

| O que o teste fazia | Quando estourou |
|---|---|
| vencimento padrão `date(2026, 12, 1)` | virou passado no dia 02/12, e 40 títulos "aprovados" contaram como atrasados |
| desligar em `"2026-11-30"` com admissão hoje | no dia 1º a saída ficou antes da entrada |
| "dias úteis deste mês antes de hoje" | no dia 1º não existe nenhum |
| obra que "começou há dois dias" | no dia 1º o início cai no mês anterior |
| admissão em data fixa | ao completar 6 dias, um aviso novo entrou na trilha |
| "o diário de ontem" perto da virada | mês errado |

#### ⚠️ A SEGUNDA FORMA DA BOMBA: data relativa que cai num dia DIFERENTE

**Três estouraram em 07/12/2026, todas no Ponto, e nenhuma tinha data fixa.**
Usavam "os últimos dias úteis antes de hoje" — relativo, como manda a regra
acima — e mesmo assim quebraram, porque **nem todo dia útil é igual**:

| O que o teste fazia | Por que quebrou |
|---|---|
| batia 7, 11, 12 e 17 e esperava "dia normal" | a escala da obra é 9 h de segunda a quinta e mais curta na SEXTA: as mesmas batidas numa sexta viram 1 h de hora extra, e o dia muda de lista |
| pedia ajuste da saída às 17:00 e esperava "crível" | numa sexta o mesmo horário cria extra — e ajuste que gera extra não é crível |
| fechava `seg.strftime("%Y-%m")` | a folha não fecha por mês do calendário, fecha por COMPETÊNCIA: dia depois do corte (25) já é do mês seguinte, e "a segunda passada" caiu no dia 30 |

**A regra que falta, então:** data relativa não basta. Pergunte também **de
que TIPO de dia o teste precisa** — e peça esse tipo, não "um dia qualquer":

- precisa de jornada cheia? **segunda a quinta** (`dias_da_semana=(0,1,2,3)`),
  porque sexta tem escala diferente;
- precisa de um mês fechado? pergunte a **competência** ao código que a
  calcula, nunca `%Y-%m` da data;
- precisa de dias seguidos? sexta e segunda não são seguidos para quem mede
  "o dia e o seguinte".

⚑ **Como reconhecer:** o teste passa meses e quebra sozinho num dia específico
do mês ou da semana. **Nada no código mudou — o calendário andou.** O
`KeyError` costuma ser de um dia que EXISTE, só que na lista errada.

**A regra, e ela é curta: em teste, data é SEMPRE relativa a hoje.**
`date.today() + timedelta(days=30)` para o futuro, `- timedelta(days=3)` para o
passado. Data fixa só quando o teste for JUSTAMENTE sobre aquela data (um
feriado, uma regra que mudou numa data) — e aí com um comentário dizendo por
quê.

⚑ **E o motivo de isto estar aqui e não só num arquivo de teste:** a lição já
estava escrita, em português claro, dentro de uma fixture — e o teste três
linhas abaixo usava data fixa mesmo assim. Lição que mora onde só quem já
conhece o problema vai ler não impede nada.

### 2. A aplicação sobe?

`python app/main.py` (porta 5000 por padrão). Uma importação quebrada em
qualquer módulo derruba os 14 blueprints juntos, então isso não é formalidade —
e é justamente o que a suíte, sozinha, não garante.

### 3. Exercitar a tela ou a rota que você tocou

Com dado real de verdade. Se mexeu no ERP, aplicar as migrações pendentes pelo
botão e conferir que a tela afetada carrega. Migração nova roda uma vez — reler
o `.sql` antes, porque metade aplicada dá trabalho para desfazer.

### 4. Se mexeu em memória ou em leitura de planilha

Ver `CONTEXTO.md` §3.7. Nada de `get_all_values()` em aba grande, nada de
download sem teto. Esse caminho não tem teste automatizado nenhum.

Commitar só o que foi verificado. Se algo não deu para testar, dizer isso na
mensagem do commit em vez de deixar implícito.

## Autorização no ERP: o padrão é NEGAR

Rota nova no ERP tem **duas** obrigações. Esquecer qualquer uma quebra a suíte
antes de chegar à produção — é de propósito.

1. **Declarar a ação exigida**, com `@permissao("pagar")` — ou por método,
   `@permissao(GET="ver_erp", POST="configurar")`, quando ler e escrever têm
   pesos diferentes. Rota sem declaração é recusada pelo guard, não liberada.
   Rota realmente pública usa `@permissao_publica("motivo")`, com o motivo
   escrito.
2. **Conferir o escopo do objeto**, quando a rota recebe o número de um
   registro (`<int:titulo_id>`, `<int:obra_id>`, …) e a ação é ampla o
   bastante para alcançar perfil preso a obra ou a autoria. Use o
   `exigir_*_no_escopo` correspondente, em `core/auth/permissoes.py`.

As duas coisas são diferentes: a primeira responde "este perfil pode esta
ação?"; a segunda, "pode NESTE registro?". Ter alçada para lançar não autoriza
a mexer no título da obra de outro.

**A ação declarada tem de decidir sozinha quem entra.** Rota que declara uma
ação e confere outra por dentro faz a declaração mentir — e a homologação com
banco de verdade acusa isso. Quando duas ações diferentes precisam abrir a
mesma tela, crie uma ação própria e registre a implicação em `ACOES_IMPLICADAS`
(ex.: quem tem `comprar` ou `autorizar_pedido` ganha `ver_pedidos_compra`).

**A alçada do perfil pode ser ajustada por pessoa** (migração 032): a tabela
`usuario_permissoes` guarda exceções marcadas no cadastro — concede o que o
cargo não dá, ou tira o que ele daria. Ao criar ação nova, dê a ela um nome em
português em `ACAO_ROTULOS`, senão ela aparece na tela de cadastro com o nome
técnico. A decisão vive em `pode()` e `decidir()`, que têm de concordar sempre —
há teste percorrendo perfil × ação × marcação.

**Fora do escopo responde 404 "não encontrado", nunca 403 "sem permissão".**
Dizer "sem permissão" para um número que existe confirma a existência dele, e
varrer os números mapearia o sistema sem abrir um registro. Levante
`ErroNaoEncontrado` e deixe o errorhandler do blueprint responder — se a rota
tiver um `except Exception`, reerga a exceção antes dele.

Nunca escreva escopo novo à mão: `pode_ver_titulo` passa pelo mesmo
`aplicar_escopo` da listagem, e é isso que garante que detalhe e lista não
divirjam. Se a regra de escopo mudar, muda num lugar só.

## Funcionalidade nova traz as perguntas que ela responde

O ERP vai ganhar um assistente que responde perguntas em português. O desenho
dele depende de uma coisa: pergunta PREVISTA é respondida por código escrito e
testado — exata e sem custo de IA; pergunta imprevista cai numa consulta
inventada na hora, que acerta quase sempre e **erra em silêncio** no resto. Um
número errado com cara de certo é pior que resposta nenhuma, e o dono não tem
como conferir.

Por isso, **desde 10/09/2026, funcionalidade nova só está pronta quando as
perguntas que ela torna possíveis entram em `app/apps/erp/PERGUNTAS.md`** —
pedido do dono, com todas as letras: *"a cada nova funcionalidade que nós
temos, você já gera uma lista de possíveis perguntas (…) pra que a gente
minimize a possibilidade de alguma falha."*

Ao acrescentar perguntas ali:

- Escreva **como o dono perguntaria**, não como o banco guarda.
- Marque a pergunta que depende de uma palavra ambígua ("a pagar", "este mês",
  "custo da obra") — a lista dessas palavras está no topo do arquivo e é a
  parte que mais evita número errado.
- Marque a pergunta cuja resposta **muda conforme quem pergunta** (escopo por
  obra ou por autoria).
- Registre também a pergunta que o sistema **ainda não consegue** responder, e
  o que falta. O assistente deve dizer "não sei, falta X" — nunca chutar.

## Um cadastro, uma porta — o documento é atalho DENTRO do formulário

Pedido do dono em 17/09/2026, depois de ver dois botões para cadastrar empresa
("+ Nova empresa (digitando)" e "Cadastrar pelo Cartão CNPJ"):

> *"Não gostei (…) você abre os campos da empresa normal, mas DENTRO do cadastro
> a opção de adicionar o Cartão CNPJ, da mesma forma que a gente trabalha.
> Senão não fica intuitivo o uso do sistema. Quando eu cadastro a obra, dentro
> do cadastro já tem a opção de adicionar o contrato e fazer a leitura; aqui tem
> que ser da mesma forma. **Isso tem que replicar para todas as outras áreas —
> o funcionamento do sistema tem que ser similar.**"*

A regra, para todo cadastro novo:

- **Uma porta só:** o formulário com os campos. Nada de um botão "digitando" e
  outro "pelo documento" lado a lado — isso obriga a pessoa a escolher um
  caminho antes de saber a diferença entre eles.
- **O documento entra DENTRO**, como um bloco no topo do formulário ("jogue o
  documento aqui — ele preenche os campos abaixo"). Quem tem o arquivo joga e
  confere; quem não tem, digita. A pessoa não escolhe caminho: escolhe se tem o
  papel à mão.
- **O que a leitura preenche fica editável e vai para conferência.** Nada é
  gravado sem alguém olhar — documento escaneado torto acontece.
- **Documento lido é arquivado no cadastro que ele criou**, na mesma transação.

Já vale em: obra (contrato, matrícula CNO, ART, OS), colaborador e empresa
(Cartão CNPJ — `abrirCadastroDeEmpresa`, no `erp_base.html`, usada pela tela de
Empresas e pela criação de obra).

## ⚠️ O ERP VAI SUBSTITUIR A PLANILHA, O PIPEFY E O OMIE

**Ele teve de dizer isto duas vezes no mesmo dia, 17/11/2026** — a primeira
depois de eu oferecer "continuar controlando no Pipefy" como se fosse uma
opção viva:

> *"Não vai ter Pipefy mais. Preciso dizer de novo?"*

> *"O ERP vai substituir planilha e Pipefy e Omie."*

Não precisava repetir. A informação estava na conversa e não no repositório —
e chat novo nasce sem saber. **Esta é a frase mais importante deste arquivo
para entender PARA QUE o ERP está sendo construído**, e ela vale para as nove
áreas, não só para o ERP:

| Sai | O que ele faz hoje | Quem assume |
|---|---|---|
| **Pipefy** | cadastro de colaboradores, SPs, fluxos do DP | ERP |
| **Planilhas** (Registro de Colaboradores, C. Diários, SPsBD) | a base que o Make alimenta e que meio sistema lê | ERP |
| **OMIE** | financeiro — títulos, contas a pagar e a receber | ERP |

**O ERP não é um espelho desses três, nem um relatório sobre eles: é o lugar
onde o dado passa a viver.** Ele já havia dito, em 16/11: *"assim que eu
conseguir importar tudo do Pipefy e das fichas, quero cortar o vínculo com a
planilha."*

**O que isso decide, e não precisa ser perguntado de novo:**

| Coisa | O que vale |
|---|---|
| Importação pelo Pipefy, pela planilha e do OMIE | **ferramenta de mudança, não de operação.** Serve para trazer o que já existe. Não desenhe funcionalidade que dependa dela para sempre |
| Integração de ida (o ERP ESCREVENDO em OMIE/planilha) | caminho que vai morrer. Antes de criar mais uma, pergunte se não é o ERP que deveria ser a fonte |
| As ETAPAS do cadastro (Inicial, Conferência, Contrato a assinar, Na contabilidade, Concluído, Afastado, Desligado, Cancelado) | **ficam, e ganham importância.** Eram "a fase do card"; passam a ser a única fila de trabalho do DP. Ele: *"as fases do Pipefy é para o DP saber o que fazer; aqui ele fica perdido"* |
| Toda etapa precisa ser ALCANÇÁVEL pela tela | se o DP não consegue mover alguém, a fila congela. Isto já falhou: a regra de transição existia desde 05/11 e a tela não tinha botão até 17/11 |
| Entrada de cadastro novo | o formulário do ERP (portal da obra → pedido do DP), **não** o card |
| "Está no Pipefy" | **nunca é resposta** para onde um dado deve morar, nem justificativa para o ERP não ter algo |

**A pergunta que substitui "como está no Pipefy / na planilha / no OMIE?":**
se os três fossem desligados amanhã, isto que estou entregando deixaria a
equipe conseguir trabalhar? Se a resposta for não, falta coisa — e falta no
ERP.

⚠️ **Isto NÃO é autorização para desligar nada, nem para apagar integração
que está de pé.** A ordem dos desligamentos, e quando, é decisão dele —
ver a regra "o que ela SUBSTITUI?" logo abaixo. Hoje o OMIE, o Pipefy e as
planilhas estão em produção e a empresa depende deles.

---

## Funcionalidade nova pergunta: o que ela SUBSTITUI?

Cobrança dele em 17/11/2026, e ela é a continuação direta da regra "um
cadastro, uma porta" logo acima:

> *"Às vezes não compreendo a lógica de complicar. As pessoas já estão todas
> no sistema (…) era só para equalizar e complementar os dados."*

O que ele encontrou: **três** botões para importar pessoas — um por arquivo
`.xlsx` (09/11), um por PDF do Fortes (16/11) e um pela planilha do Google ao
vivo (17/11). Cada um nasceu respondendo ao que ele pediu naquele dia, e cada
um estava certo sozinho. Juntos viraram um cardápio, e ele teve de perguntar
duas vezes qual era o certo.

**A causa, dita sem rodeio: pedido novo é tratado como coisa a ACRESCENTAR.**
Acrescentar é barato para quem escreve — um botão novo não exige entender nem
desmontar o que já existe. O custo não cai em quem escreve: cai nele, toda vez
que abre a tela e precisa escolher entre caminhos sem saber a diferença.

**A pergunta obrigatória, antes de entregar qualquer caminho novo:**

> Isto é uma porta NOVA ou é a porta CERTA para algo que já tem porta?
> Se é a certa, a antiga sai — ou, no mínimo, a resposta diz que ela ficou e
> por quê.

E quando a antiga fica, a tela tem de dizer **para que serve cada uma**, em
português, sem obrigar ninguém a descobrir pela tentativa.

### ⚑ REUSAR NÃO É IMITAR — e eu precisei que ele dissesse três vezes

Em 02/12/2026, ao fazer a tela que a FISCALIZAÇÃO abre pelo link, entreguei
**duas telas inventadas** antes de entender o pedido. Ele disse:

> 1ª: *"Não precisa ter construído tudo novo."*
> 2ª: *"Diário é diário (…) deve aparecer um sidebar, pode ser inclusive igual."*
> 3ª: *"Eu ainda não entendi porque que você inventou tanta moda. A gente já
> tem uma plataforma pronta, que na minha opinião era para ter utilizado ela
> como referência."*

**O mecanismo do erro, que é o que interessa:** na primeira vez tratei "tela
para quem é de fora" como tela NOVA. Na segunda, corrigi as CORES e a
ESTRUTURA — e continuei escrevendo uma tela nova, só que parecida. **Imitar a
aparência parece reuso e não é.** Reusar é servir A MESMA TELA, com um modo.

O conserto final foram três coisas, e nenhuma delas é uma tela: um guard na
moldura (`modo_fiscal` esconde o menu), as permissões em falso (a tela já sabe
se desenhar só de leitura) e **um** lugar que troca o endereço das chamadas.

**E a conta que isso custou**, porque o desenho errado sempre cobra: a tela
inventada carregava o período inteiro com as fotos embutidas — **427 idas ao
banco, 2,35 s e 464 KB** num mês. A tela de verdade pede um dia: **30 ms e
3 KB**. Ele sentiu antes de eu medir: *"está bem lento o carregamento."*

**A pergunta que evita isto, antes de escrever a primeira linha de uma tela:**

> Isto que eu vou escrever já existe no sistema? Se existe, o que falta é um
> MODO, não uma tela.

---

**⚠️ Mas "a antiga sai" NÃO é autorização para apagar.** No mesmo dia, ao ver
que eu ia tirar o botão antigo, ele cortou: *"eu não pedi pra tirar."* Tirar
funcionalidade é mudança com risco — pode ser o caminho que alguém usa, ou o
único que faz algo que o novo não faz. Então: **proponha, explique o que o
novo cobre e o que se perde, e espere o "pode".** O que não se faz é entregar
a terceira porta calado e deixá-lo descobrir sozinho que há três.

---

## Padrões que já existem — reusar, não recriar

- Resposta JSON: `{'ok': True, ...}` / `{'ok': False, 'erro': '...'}`.
- Credencial Google: sempre `GOOGLE_CREDENTIALS_BASE64`. Não criar envvar nova
  para credencial.
- Autenticação: secret por módulo (`<MODULO>_SECRET`) no payload. O ERP é a
  exceção — usa sessão, porque tem gente operando pela tela.
- Módulo novo de integração é blueprint em `app/apps/<nome>/` registrado no
  `app/main.py`. Mas **área nova do ERP** (Suprimentos, Agenda, Contratos) entra
  dentro do `erp`, não como blueprint paralelo: lá já existem navegação, login,
  permissão e auditoria.
- **Formato de campo é do `erp_base.html`, não da tela.** Máscara de CNPJ/CPF,
  telefone e CEP, caixa de busca em lista longa e célula que não corta texto já
  valem sozinhas: o campo é reconhecido pelo NOME (`cnpj`, `cpf`, `documento`,
  `telefone`, `cep`), inclusive nos diálogos montados na hora — por isso todo
  campo de `perguntar()` leva `nome`. Tela nova nasce certa sem lembrar de
  nada; a exceção se marca no campo (`data-sem-mascara`, `data-sem-busca`).
  Não recriar máscara dentro de tela.
- Regra de negócio do ERP mora em `core/<dominio>/`, nunca no `routes.py`.
- Não introduzir dependência nova sem avisar.
