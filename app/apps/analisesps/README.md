# Análise de SPs

Blueprint do monorepo, em **`/analisesps`**. As solicitações de pagamento da
BWS: o que está a pagar, o que já foi pago, o que tem pendência.

Era um programa em Streamlit que rodava no computador do dono, lendo uma base
local de 60 MB. Isto aqui é a mesma coisa online, no serviço que já existe —
sem Streamlit, sem arquivo, com login.

## Por que virou blueprint, e não um serviço só dele

Havia um `render.yaml` propondo um serviço separado, com disco pago, mantendo
o Streamlit. O número que decidiu: **cada pessoa conectada ao Streamlit segura
162 MB de tabela na memória do servidor** — medido sobre as 59.055 SPs reais,
com pico de 195 MB. É por pessoa, porque o Streamlit dá a cada sessão a sua
própria cópia.

Com quatro pessoas isso não cabe, e um serviço novo ainda seria assinatura à
parte: o plano de 2 GB que a empresa paga vale para o serviço do monorepo, não
para outro. Aqui quem soma é o Postgres, e a tela recebe as 200 linhas da
página. O custo extra é zero.

## Como está montado

```
web.py             rotas e telas
auth.py            login (senha do Render ou cadastro), telas por pessoa, padrão NEGAR
consultas.py       as perguntas que as telas fazem ao banco
auditoria.py       as sete checagens da tela de Auditoria
lote.py            o lote de trabalho: agrupar, extrair SPs, guardar
agenda.py          calendário de compromissos que se repetem
calendario.py      a grade de mês do calendário das SPs (outra coisa da agenda)
conciliacao.py     a conciliação bancária: contas, extrato, marcar e anotar
conciliacao_ofx.py a leitura do arquivo OFX (⚠️ usa o parser do ERP — ver dentro)
conciliacao_planilha.py  a leitura da planilha antiga, aba por aba
conciliacao_omie.py  lancar tarifa/rentabilidade no OMIE a partir do extrato
colunas.py         o mapeamento da aba SPsBD (A:AL) — fonte única
tabela.py          as colunas da lista — espelha o GRID_COLS do Streamlit
preferencias.py    o que cada pessoa deixou do jeito dela (filtro, colunas)
formatos.py        "6.750,00" e "31/12/2026" <-> número e data
credenciais.py     Google pelo padrão do emissaonf
db.py              conexão com o Postgres + adaptador de compatibilidade
horario.py         hora de Brasília (o servidor roda em UTC)
sincronizacao.py   a ponte com a planilha, nos dois sentidos
tarefas.py         a carga em segundo plano, com andamento e retomada
executar_sync.py   o processo separado que faz o trabalho longo
exportar.py        o CSV que o Excel em português abre com dois cliques
lote_excel.py      o lote em .xlsx de verdade — valor somável, código como texto
pagamento_omie.py  consultar títulos no Omie e equalizar a SPsBD pelo card (Marcar Pago completo)
faturamento.py     a tela de Faturamento: notas emitidas (Base Faturamento + C. Diários; migração 053)
telegram_lote.py   o robô do Telegram alimenta o grupo "WhatsApp" do lote (migração 052)
pdf.py             os relatórios em PDF (fpdf2, que o serviço já tem)
migracoes/         .sql numerados; aplicados por botão, nunca no boot

a folha de pagamento (tela "Folha PGT"; ver docs/FOLHA_DE_PAGAMENTO.md):
  colaboradores.py            o cadastro espelhado da planilha do Pipefy
  folha_arquivo.py            a Folha Sintética da contabilidade, guardada
  folha_sintetica.py          a LEITURA do arquivo da contabilidade (sem banco)
  ponto.py                    a carga do ponto do Mobponto, dia por dia
  folha_calendario.py         feriados (nacional × por obra) e férias
  folha_auxilio.py            alimentação e transporte, mês por mês
  gratificados.py             gratificados e mensalistas (arquivo) e pagamento via SP (uma SP por pessoa)
  folha_vinculo.py            CTPS × diária, dia por dia
  folha_rateio.py             as regras de rateio de quem não bate ponto
  folha_apropriacao.py        ⚠️ a conta pura: de quem é o dinheiro. SEM banco
  folha_apropriacao_guardada.py  o ajuste dele + o resultado congelado
  folha_geracao.py            os layouts BeeVale/SomaPay e a divisão em lotes
  folha_pagamento.py          orquestra: lê, gera, sobe no Drive, registra
  folha_cards.py              os cards do Pipefy (campos lidos do pipe)

reaproveitados do Streamlit, quase sem mudança:
  pagamentos.py    QR Pix e código de barras
  pix_brcode.py    montagem do BR Code e o dígito verificador
  bradesco.py      conferência do extrato (só a varredura mudou)
  rateio.py        o rateio que fecha 100% com o menor erro
```

**Não há mais nada aqui além disso.** Em 03/09/2026 o Streamlit original saiu
desta pasta, junto com os atalhos `.bat` que o abriam e a base local de 60 MB.
Ele não era importado por nada do serviço, nunca subiu para o Render e ainda é
o que o dono usa no computador dele — por isso foi **movido**, não apagado, para
uma pasta irmã fora do repositório (`analise-sps-streamlit-pc/`), onde continua
funcionando como antes. Saiu também o `render.yaml`, que já se declarava
inerte: era o registro da ideia abandonada de um serviço separado, e essa
história está contada logo acima.

O critério, daqui em diante: **nesta pasta só entra o que roda no Render.**

## O critério, depois de 04/09/2026: faça como o Streamlit fazia

O dono usou o programa em Streamlit por anos. A conversão trocou coisas que
ele não pediu — nomes de botões, o caminho do link da SP, a ficha que era
modal e virou página, regras de negócio que sumiram sem ninguém notar. Ele
apontou isso na primeira navegação, e o critério passou a ser este:

> **Em dúvida, copie o Streamlit.** Ele está no histórico do Git:
> `git show 285d236:app/apps/analisesps/app/app.py`. Compare antes de inventar.

Diferença proposital é bem-vinda — mas é *decidida*, não acidental, e fica
escrita no `HISTORICO.md`.

## Quem é quem — TODO MUNDO ENTRA PELO CADASTRO

Desde 25/09/2026 a entrada é **só usuário e senha** (migrações 023 e 024). A
lista de nomes ao lado da senha acabou — pedido do dono: *"elimine do login o
login via Nomes na lista da entrada. Vamos ficar somente com os cadastrados."*

### O cadastro

Feito em **Configurações › Quem tem acesso**, por um mestre. Cada pessoa tem
login, senha (guardada embaralhada, ninguém lê depois — só troca), a marcação
de **poder alterar** ou só ver, a marcação de **mestre**, e a lista de **telas
que ela abre**.

### O MESTRE é uma marcação, não uma senha

Quem é mestre vê **todas** as telas, abre Configurações, aplica migração, mexe
no certificado digital, lança aporte no OMIE e cadastra gente. As telas
marcadas para um mestre não importam — ele alcança todas, e por isso entra
mesmo sem nenhuma marcada.

**O último mestre não pode ser apagado, desativado nem desmarcado.** Ficaria um
sistema sem ninguém que administre, e o conserto passaria pela porta de
emergência.

### ⚠️ A PORTA DE EMERGÊNCIA — a senha do Render

| Perfil | O que faz | Variável no Render |
|---|---|---|
| **Consulta** | vê tudo e exporta; não altera nada | `ANALISESPS_SENHA_CONSULTA` |
| **Operador** | tudo o que o Consulta faz, mais alterar | `ANALISESPS_SENHA_OPERADOR` |

Entra-se por ela na tela de entrada **deixando o campo de usuário em branco**.
Quem entra assim é mestre, e o registro de alterações marca "MESTRE
(emergência)" — não há cadastro por trás, logo não há nome de gente.

**Ela existe para dois casos, e só:** criar o **primeiro** mestre (logo depois
da migração, quando ainda não há nenhum) e **destravar** o sistema se todos os
acessos de mestre se perderem.

Por que não foi eliminada, embora o pedido tenha sido "só os cadastrados": sem
ela, perder o último mestre tranca todo mundo para fora **sem volta** — não há
e-mail de recuperação nem outro administrador. Está dita na tela de entrada, e
tirá-la é decisão do dono, sabendo o preço.

⚠️ **Três regras que falham fechado:**

1. **Sem tela marcada, a pessoa não entra.** Lista vazia quer dizer NENHUMA,
   nunca "todas".
2. **Quem tem cadastro não abre Configurações**, não aplica migração, não
   encosta no certificado, não lança aporte no OMIE e **não cria outro
   acesso** — a última é a que faz as outras valerem.
3. **O padrão de "pode alterar" é NÃO.** Subir o poder de alguém é marcação
   consciente.

As permissões são lidas do banco **a cada pedido**: tirar uma tela de alguém
vale na hora, não quando ele fechar o navegador.

### Onde a permissão é decidida

Num lugar só: `auth.exigir_login()`, com o mapa `auth.TELA_DA_ROTA` dizendo de
que tela é cada rota. **Rota que ninguém classificou não abre** para quem tem
cadastro, e há teste de inventário exigindo que toda rota esteja classificada —
é o que impede a próxima tela de nascer com brecha ou com 404 inexplicável.

## Toda rota declara o que exige

`@exige_consulta`, `@exige_operador` ou `@publica("motivo")`. **Rota que
esquece de declarar é recusada pelo guarda, não liberada** — a regra do ERP,
pela mesma razão: o esquecimento é o modo de falha mais comum.

Isso não é teoria. Na primeira execução o guarda bloqueou a própria folha de
estilo, que é o único endpoint criado pelo Flask e não tinha onde receber a
declaração. Está liberada nominalmente em `auth.py`, com o motivo escrito.

## Onde os dados moram

No **mesmo Postgres do ERP** (`DATABASE_URL`), num **schema separado** chamado
`analisesps`. O ERP tem tabelas de nome genérico (`titulos`, `categorias`,
`rateios`) e a colisão seria real. Um teste confere que nenhuma tabela ou
índice é criado fora do schema.

A tabela `sps` guarda cada coluna **duas vezes**: o texto que a planilha manda
("6.750,00", "31/12/2026") e a mesma informação já convertida para número e
data. A convertida é o que filtra, ordena e soma; a crua fica porque é a
verdade da planilha, para conferir quando a conversão errar num caso esquisito.

A base é regenerável — sai da planilha. O que **não** é regenerável, e por isso
mora no banco e não em arquivo, é a **fila de escrita** e o **registro de
alterações**. O disco do Render é apagado a cada reinício.

## O caminho de uma alteração

Quando o operador marca "Pago" em vinte SPs:

1. grava no banco na hora — quem está na tela vê o efeito imediatamente;
2. põe cada célula na **fila de escrita** para a planilha;
3. registra no log, com o valor anterior;
4. dispara o processo separado que devolve para a planilha.

Se a internet cair no passo 4, a alteração continua na fila e sobe sozinha
depois. Nada se perde. Reescrever a mesma célula substitui o valor pendente —
sem isso, duas trocas seguidas viriam como duas gravações, e a antiga poderia
chegar depois da nova e desfazê-la.

Só duas colunas são alteráveis por aqui: **Status Pgt** e **Agendado**. A
planilha é dona do resto. Tentar alterar outra é recusado.

## A carga da planilha

`sincronizacao.py` faz três trabalhos, todos no **processo separado**:

- **carga inicial** — as 59 mil SPs, em blocos de 5.000, retomável;
- **sincronização** — lê só as colunas A e V, descobre quem mudou pelo carimbo
  e busca apenas essas linhas. É o que faz a atualização custar segundos;
- **fila** — devolve para a planilha o que foi alterado nas telas.

**Nunca dentro do gunicorn.** O serviço sobe com `--workers 1
--max-requests 150`: o processo se recicla a cada ~150 requisições e leva junto
qualquer thread de fundo. No painel isso matou três cargas seguidas sem que a
causa aparecesse. Aqui a carga roda destacada, o andamento vai para o banco, e
a tela lê de lá — por isso ela continua certa depois de um reinício, e de
outro aparelho.

**Memória:** a planilha inteira nunca é aberta de uma vez. `get_all_values()`
numa aba de 59 mil linhas por 38 colunas devolve mais de dois milhões de
textos. Os blocos mantêm o pico em poucos MB.

## Credenciais

Pelo padrão do `emissaonf`, sem inventar nada: a service account vem de
`GOOGLE_CREDENTIALS_BASE64`, que **já existe no Render**, e os tokens saem da
aba "Credenciais" da mesma planilha que os outros módulos usam. Variável de
ambiente ganha da planilha.

Nenhum arquivo `credenciais.json` no servidor, nenhum "Secret File". O
contêiner do Render é apagado a cada reinício: um arquivo de credencial ali
seria ou perdido, ou versionado por engano.

## Variáveis de ambiente

| Variável | Para quê |
|---|---|
| `ANALISESPS_SENHA_OPERADOR` | senha de quem altera. **Sem ela, ninguém opera** |
| `ANALISESPS_SENHA_CONSULTA` | senha de quem só olha. **Sem ela, ninguém consulta** |
| `ANALISESPS_SECRET` | autoriza a chamada do agendador |
| `ANALISESPS_AVISO_TELEFONE` | para quem vai o WhatsApp quando a carga do ponto PARA (vários números, separados por vírgula). **Opcional**: sem ela valem os dois números do aviso do BaixaBradesco — o financeiro e o dono |
| `MOBPONTO_RESPONSAVEL_CPF` / `MOBPONTO_RESPONSAVEL_NOME` | quem assina, no Mobponto, a batida incluída pela janela do funcionário na folha ("corrigir" no dia). São os mesmos CPF e nome que o script de ajuste do ponto usa. **Sem elas, o quadro de corrigir diz o que falta e não grava.** Não são senha, mas o CPF é dado pessoal: vão direto no Render |
| `ANALISESPS_HOOK_OMIE` | gancho do Make dos botões "Consulta" e "Atualizar" da ficha. **Opcional**: sem ela os dois botões não aparecem |
| `ANALISESPS_CHAVE_COFRE` | frase secreta que cifra os certificados digitais no banco. **Sem ela, o sistema recusa guardar certificado** — e sem certificado a busca de notas na Receita não roda. ⚠️ **Trocar a frase torna ilegível o que já foi guardado**: os certificados teriam de ser subidos de novo |
| `DATABASE_URL` | Postgres — já existe, é o do ERP |
| `GOOGLE_CREDENTIALS_BASE64` | leitura da planilha — já existe |
| `OMIE_KEY` / `OMIE_SECRET` | credencial do OMIE — já existem, são as do painel |
| `PAINEL_SENHA_ESCRITA` | senha pedida na hora de GRAVAR um aporte no OMIE, por cima do login. **Sem ela, dá para conferir mas não para gravar** |

Opcionais, com valor embutido: `ANALISESPS_SHEET_SPS`,
`ANALISESPS_SHEET_FISCAL`, `ANALISESPS_SHEET_CREDENCIAIS`.

Opcionais da ciência da operação (17/09/2026), as duas com padrão sensato:

| Variável | Para quê |
|---|---|
| `DRIVE_FOLDER_NOTAS` | pasta do Drive só para os XMLs das notas. Sem ela, valem a pasta geral (`DRIVE_FOLDER_ID`) e a que estiver colada na tela de credenciais. Pode ser pasta comum, desde que compartilhada com o e-mail personificado — ver `drive.py` |
| `ANALISESPS_DRIVE_IMPERSONAR` | em nome de quem a conta de serviço grava no Drive (padrão `contato@bwsconstrucoes.com.br`). Vazio = entra como a própria conta de serviço, o que só funciona em Drive Compartilhado |
| `ANALISESPS_CIENCIAS_POR_RODADA` | quantas notas recebem ciência por vez (padrão **40**). Subir esse número aproxima do bloqueio por consumo indevido da Receita |

## Qual versão está no ar

`GET /analisesps/saude` responde o commit publicado (`RENDER_GIT_COMMIT`) e
quantas senhas estão configuradas. Serve para responder "a correção já subiu?"
sem abrir nada nem perguntar a ninguém. Não devolve dado da empresa.

## O que os testes cobrem

- **acesso** — o inventário que quebra quando uma rota esquece de declarar; os
  dois perfis; falha fechada sem senha; o destino do login não apontar para
  fora do módulo;
- **formatos** — a conversão comparada, SP a SP, com a do Streamlit sobre a
  base real: os valores bateram na casa do centavo (R$ 250.061.950,39 nos
  dois);
- **filtros** — a montagem do SQL: todo valor vindo de fora entra como
  parâmetro, e a coluna dos filtros é escolhida por nós, não por quem chama;
- **sql portável** — construção de SQLite que sobrou, e o `%` sobrevivendo à
  tradução dos marcadores (um `LIKE '%falha%'` mal traduzido volta vazio, sem
  erro nenhum — silencioso, que é o pior tipo);
- **telas** — cada página monta, com os números em português;
- **banco** (`@pytest.mark.banco`) — o SQL contra um Postgres de verdade: as
  migrações, o `ON CONFLICT`, as cinco situações, o fuso de Brasília, a
  paginação, a fila, as somas do relatório, as sete checagens da auditoria, o
  lote e a agenda;
- **lote, rateio e agenda** — o agrupamento do lote, a extração de SPs de
  mensagens, o rateio fechando 100% em qualquer combinação, e o calendário:
  Páscoa, feriados móveis, ajuste para dia útil e o "dia 31 = último dia do
  mês".

E dois testes que valem por muitos: **nenhuma tela pode devolver erro 500 com o
banco fora do ar** (uma tela que estoura é justamente a que ninguém consegue
usar para descobrir o que houve), e **toda tela precisa dizer o que houve** em
vez de abrir vazia — abrir vazia faria alguém concluir que não há contas a
pagar.

## Duas coisas que a base real ensinou

**1.664 SPs** têm a data de autorização gravada em duplicidade, separada por
quebra de linha (`24/07/2024\n24/07/2024`) — alguma automação escreveu duas
vezes. O conversor lê a primeira metade; sem isso, essas 1.664 autorizações
apareceriam em branco. **857 datas** que o Streamlit hoje mostra vazias passam
a ser lidas.

**Cinco SPs** têm o ano digitado errado na planilha: 202, 203, 204, 260, 2925.
São recusadas de propósito. Um vencimento no ano 202 encabeça qualquer lista
ordenada por data, e um no ano 2925 nunca vence — os dois envenenariam todo
filtro por período sem ninguém notar. Recusadas, aparecem em branco: visível, e
cobrável de quem preencheu.

## As telas

| Tela | O que responde |
|---|---|
| Solicitações | a lista, com todos os filtros e as ações em lote |
| Lote | a remessa que está sendo tratada agora, em grupos |
| Relatório | quanto, por obra, projeto, tipo, conta e credor |
| Conciliação › Panorama | o que falta em cada conta: buraco de extrato, atraso, o que falta conciliar. Responde "no que eu não posso confiar" |
| Conciliação | o extrato bancário conta a conta: solta o OFX (ele descobre a conta sozinho), confere ANTES de gravar, marca o conciliado e anota pendência. Dá para **desfazer uma importação** inteira e para **apagar uma linha solta** (com confirmação e motivo; a que já foi lançada no OMIE não sai). Controle paralelo ao OMIE, a pedido do dono |
| Conciliação › Auditoria | o histórico inteiro (2021 em diante), banco × OMIE, **conta a conta e mês a mês**: em que mês a diferença de saldo nasceu e que lançamentos a explicam. Tabelas próprias (`auditoria_*`), só leitura no OMIE, tudo guardado com a data da leitura. Ver `auditoria_conciliacao.py` |
| Calendário | o MESMO filtro do Relatório e das Solicitações (**menos as datas** — quem manda aqui é o mês aberto), espalhado nos dias do mês, com uma linha colorida por situação (vermelho vencido, laranja a vencer, azul pago); o dia clicado abre a lista daquele dia |
| Auditoria | sete checagens do que está errado na base |
| Ratear | o JSON que atualiza o título no Omie |
| Bradesco | o extrato colado, cruzado com as SPs |
| Agenda | calendário do mês e os lembretes que se repetem, já ajustados a dia útil — e é aqui que se cadastram |
| Log | toda alteração feita por aqui, e se já subiu |
| Configurações | migrações do banco e a sincronização |
| Aportes | lançar aporte e devolução de aporte no OMIE (dentro de Configurações) |
| **Folha PGT** | a folha de pagamento inteira, em subtelas (ver abaixo) |

Mais a **ficha de cada SP** e a tela de **códigos de pagamento**, que monta o
QR Pix ou o código de barras das SPs marcadas — substitui abrir card por card
no Pipefy para copiar a chave.

**Nas Solicitações, a SP que já está num lote sai marcada** com um selo
pequeno colado no número — azul quando é o SEU lote (o balãozinho diz o
grupo), âmbar quando é o lote de OUTRA PESSOA (e diz de quem). O âmbar é o que
importa: cada um tem o seu lote desde 04/09, e duas pessoas separarem a mesma
SP sem saber é o caminho para pagar duas vezes. A marca olha o lote de todo
mundo, e some sozinha se o banco estiver fora — perder a marca é aceitável,
perder a tela não.

## Folha PGT — as subtelas

Uma entrada no menu e, por dentro, o caminho do trabalho. Correção do dono em
27/09/2026: *"eles têm que estar dentro de uma tela só (…) senão vai ficar tela
demais, fica até misturado com o restante, que tem mais a ver com o financeiro."*

| Subtela | O que responde |
|---|---|
| Folha da contabilidade | a folha aberta pessoa por pessoa; na lateral, os números, os alertas, a caixa de trazer outra folha e a lista do que já veio; a divisão por obra (e o já pago do mês, todas as verbas) abre numa janela. Casa com o cadastro pelo **ID Fortes**, nunca pelo nome. (O "Panorama" saiu em 30/09/2026: *"tá sem sentido"*) |
| Ponto | traz o ponto do Mobponto, mês a mês, e **mostra os nomes dos campos que vieram** — ver "O ponto, sozinho e sem estragar" abaixo |
| Colaboradores | o cadastro espelhado, com link para o card do Pipefy e botão de atualizar |
| Feriados e férias | lança feriado (nacional ou por obra) e o período de férias de cada pessoa |
| Alimentação e transporte | a conta das duas verbas, com o caminho inteiro à vista e o ajuste de mão |
| Rateio das obras | só do mestre: quem não bate ponto e para quais obras vai o valor |
| Gerar pagamento | só do mestre: os arquivos BeeVale/SomaPay, o log com o link e o card |

### O ponto: se parar, retoma e avisa; e traz sozinho todo dia (29/09/2026)

Pedido do dono: *"caso a carga pare, que possa ser retomada de onde parou e que
sejamos avisados"*.

**Se a carga parar no meio** (rede, Mobponto fora do ar, o serviço reiniciando
numa publicação), **o mês continua valendo a carga anterior** — a nova nasce
"em andamento" ao lado da antiga e só a substitui quando termina, na mesma
transação. Cada página é gravada por inteiro, na sua transação, com o andamento
anotado na carga. **A próxima chamada do mês — botão ou automático — continua
da página em que parou**, se a tentativa tem menos de 24 horas (depois disso o
Mobponto mudou demais e recomeça). A página é gravada por pessoa, então quem
mudar de página entre as duas tentativas não duplica; pode faltar, e isso fica
escrito nos avisos da carga — a próxima carga completa do mês refaz tudo. Na
tela do Ponto a tentativa aparece como "parou na página N — retoma na próxima
carga".

**Quem cuida é avisado por WhatsApp** (`avisos_ponto.py`) quando o ponto para —
por erro ou porque o serviço reiniciou no meio —, com o mês, a página e o que
acontece em seguida. Só o que parou avisa. Destinatários em
`ANALISESPS_AVISO_TELEFONE`; sem ela, o financeiro e o dono, como no aviso do
BaixaBradesco. A folha também avisa, em vermelho, quando a carga do mês
terminou com menos páginas do que a API prometeu.

Tudo isso depende da **migração 037**; antes do botão, a carga continua
entrando do jeito antigo (apaga antes, não retoma) e diz isso num aviso.

**Ninguém precisa apertar o botão todo dia.** O modo `ponto_diario` traz o mês
corrente — e, até o dia 10, o anterior também (a mesma régua da competência
sugerida) — em duas tentativas, a segunda retomando de onde a primeira parou.
É para o agendador, pela mesma porta da sincronização:

```
POST https://<o serviço>/analisesps/api/sincronizar
Content-Type: application/json
{"modo": "ponto_diario", "secret": "<ANALISESPS_SECRET>"}
```

**Na madrugada, pelo cron-job.org — decisão do dono em 15/10/2026** (*"prefiro o
cronjob e configurar na madrugada"*; um disparo pela tela aberta chegou a ser
feito e foi desfeito antes de publicar). Horário recomendado, fuso
America/Sao_Paulo: **02:00, 03:00 e 04:00** — a primeira traz, as outras duas
retomam se algo cair e, se já entrou, pulam. Não publicar nesse horário: a
publicação reinicia o serviço e corta a carga (a chamada seguinte retoma).

Cada chamada, mês a mês: **retoma** a
carga que parou no meio, **traz** o mês se ele ainda não entrou hoje, e **pula**
o que já entrou inteiro hoje — então o mês é refeito uma vez por dia, e uma
queda é retomada em até uma hora, sem ninguém apertar nada. É o "não mata o
job" do script da planilha (que tenta de novo a cada minuto), com um relógio
mais folgado. Um mês que falhe não impede o outro, e a falha aparece em
Configurações e no WhatsApp. **Ele não substitui o botão**: um mês antigo que precise ser
refeito continua sendo trazido pela tela do Ponto.

⚠️ **Três coisas que não se mexem sem ler o `docs/FOLHA_DE_PAGAMENTO.md`:**

1. **A apropriação é função pura** (`folha_apropriacao.py`): sem banco, sem tela. É
   a conta que decide o dinheiro de ~500 pessoas por quinzena, e conta que só se
   verifica abrindo tela não é verificada.
2. **Só se gera pagamento de apropriação FECHADA**, e o resultado fica congelado.
   Recalcular mudaria a história de um dinheiro que já saiu.
3. **O SomaPay não aceita o mesmo CPF duas vezes** — é trava, não preferência. O
   BeeVale aceita, se a natureza da verba for outra, e é isso que permite juntar
   alimentação e transporte num pagamento só.

## Levar o que está na tela

Toda tela que mostra número deixa levar o número:

| Tela | CSV | PDF |
|---|---|---|
| Solicitações | sim | — |
| Relatório | sim | **sim** |
| Auditoria (cada checagem) | sim | — |
| Lote | sim | **sim** |

O CSV sai com **BOM, ponto e vírgula e vírgula nos centavos** — os três
detalhes que fazem o Excel em português abrir com dois cliques, sem passar pelo
assistente de importação. As regras vivem num lugar só (`exportar.py`); repetir
em cada tela é como elas passam a divergir.

O PDF usa o `fpdf2`, que **já está no serviço** — nenhuma dependência nova.

**A armadilha do PDF, para quem mexer nele depois:** com as fontes embutidas, o
`fpdf2` só escreve o que couber em **latin-1**, e o que não couber ele não
avisa — ele ESTOURA no meio da geração. Latin-1 cobre o português inteiro
(ç, ã, õ, é); o que ele não cobre são os sinais tipográficos que entram sem
ninguém perceber: o travessão "—", as aspas curvas, as reticências de um
caractere só. Por isso todo texto passa por `_texto()` antes de ir para a
página. Um teste confere que "Solicitação" continua com cedilha e que o
travessão vira hífen, não "?".

## Quem entra, e onde fica o que é de cada um

Na entrada escolhe-se o nome numa **lista** (MARCELO, THIAGO, KARLA, RAFAEL,
editável em Configurações). Não é cadastro de usuário: as quatro pessoas usam a
**mesma senha**, e é a senha que decide o que se pode fazer. O nome só diz de
quem é o lote, de quem são os filtros e quem alterou o quê.

Era campo livre até 09/09/2026, e virou lista por um motivo concreto: digitar
"Marcelo" hoje e "Marcelo Leitão" amanhã dava duas pessoas, e a segunda abria o
Lote vazio sem entender por quê.

### O armário de reserva — leia antes de mexer no lote ou nas preferências

A tabela `preferencias` e a coluna `lote.pessoa` nascem na **migração 003**, que
só entra quando alguém aperta "Aplicar atualizações do banco". Enquanto isso não
acontecia, o filtro **não era guardado** e o lote voltava a ser um só, de todo
mundo — em silêncio, por dias.

Por isso há um segundo lugar: `analisesps.meta`, que existe desde a migração
001. Chave `pref:<pessoa>:<chave>`. É para lá que vai o que ainda não tem tabela
própria, e é de lá que o conteúdo é **trazido para a tabela boa na primeira
leitura** depois que ela aparece — sem essa passagem, apertar o botão pareceria
apagar os filtros e os lotes de todo mundo.

Quem for simplificar isto um dia: os dois caminhos têm teste, inclusive o da
passagem. A lição que ficou escrita no histórico é que **depender de um botão
para algo que a pessoa espera que "só funcione" é um jeito de nunca funcionar**.

## Os dois caminhos que escrevem fora daqui

Tudo o mais neste módulo grava na planilha SPsBD e no banco. **Dois caminhos
saem disso**, e os dois mexem em sistema de terceiro sem desfazer automático:
o **BeeVale** (Drive + Pipefy) e os **Aportes** (OMIE). Ver a seção dos
aportes mais abaixo.

### BeeVale

O BeeVale sobe arquivo no Google Drive e **reescreve o card no Pipefy**, e
isso não tem desfazer. São três arquivos: `beevale.py` (as regras e os dois `.xlsx`),
`pipefy.py` (o pouco que se lê e escreve lá) e `drive.py` (a subida).

São **duas telas com riscos muito diferentes**, e vale não confundi-las:

| | O que faz | Escreve fora? |
|---|---|---|
| **Cadastro BeeVale** | cola-se e-mails/CPFs, sai a planilha para baixar | **não** |
| **Gerar BeeVale** | monta, sobe no Drive, escreve nos cards | **sim, sem desfazer** |

A segunda tem uma tela de conferência antes: quem está pronto, quem está
impedido e por quê, com o valor do card ao lado do valor da base — duas
origens diferentes, e é ali que uma divergência aparece antes de virar recarga
errada. E a ordem das operações é fixa, com teste: **Drive primeiro, Pipefy
por último.** Se o arquivo não sobe, nenhum card é tocado.

### Aportes no OMIE — o caminho que CRIA coisa lá fora

`aportes.py` (a regra), `aportes_de_para.py` (do nome para o código) e
`aportes_omie.py` (a escrita). A tela mora dentro de Configurações.

É o **primeiro lugar do repositório que cria registro** num sistema de
terceiro — o outro caminho de escrita no OMIE (`painel/sync/omie_escrita.py`)
só altera categoria e departamento de título que já existe. Quatro cuidados,
e cada um responde a um jeito conhecido de dar errado:

| Cuidado | O que ele evita |
|---|---|
| **Nenhum código de categoria ou de conta escrito no programa** — todos saem de um de-para conferível, descoberto pela descrição em `painel.cat` | o dono mexe no plano financeiro e o sistema passa a lançar na categoria errada **sem nada denunciar** |
| **O de-para não é um passo**: o que é inequívoco se resolve sozinho, e o bloco de ajuste só aparece quando há decisão a tomar | clique de confirmação que se repete vira clique automático — pior do que não ter conferência, porque parece que alguém olhou |
| **A conta é de cada lançamento, não de um cadastro** — a operação decide o papel, o sentido e a categoria; o dono diz só qual conta faz aquele papel desta vez | travar uma conta como "a parceria" quando há mais de uma parceria, e a mesma conta faz papéis diferentes |
| **Descrição ambígua ou ausente PARA a tela** em vez de escolher uma | o mesmo, pela porta do palpite |
| **Ensaio obrigatório antes de gravar**, mostrando o pacote exato | escrever no OMIE algo que ninguém leu |
| **Os dois títulos nascem amarrados**: falhando o segundo, o primeiro é desfeito; não dando para desfazer, o número do órfão vai para a tela | meio aporte no OMIE — nenhum relatório fecha e ninguém percebe |

⚠️ **A tela pergunta UMA coisa para começar** — o que está sendo lançado — e a
resposta desenha o resto: contas, sentido de cada lado, categoria e tipo de
título. Um campo de conta por lado, com a pergunta inteira no rótulo ("De qual
conta o dinheiro sai?") e o papel ao lado — nunca "origem"/"destino" soltos.
Conta de origem só existe quando existe: no aporte do parceiro o dinheiro vem
de fora, e a tela escreve isso. **Não há nada a configurar**: as categorias se
resolvem pela descrição e a conta é escolhida na hora.

⚠️ **CINCO situações, CINCO categorias diferentes** (21/09/2026). O plano
financeiro tem `Aportes BWS` (2.08.97, sai da provedora) e `Aporte BWS`
(1.02.94, entra na parceria): **uma letra de diferença, códigos que não têm
nada a ver, e são os dois lados do mesmo aporte**. Por isso cada situação tem
chave própria, só casamento EXATO de descrição se resolve sozinho (um nome
*parecido* nunca vira certeza — seria pegar a categoria do lado oposto), e a
tela mostra a explicação de cada uma. O lado de fora chama-se **Provedora**,
não matriz: o que o define é ser a conta de onde o dinheiro vem.

⚠️ **Lançamento em lote:** a tela aceita várias linhas de data e valor, com o
resto igual para todas. **Dentro** de um lançamento os dois títulos seguem
amarrados; **entre** lançamentos eles são independentes — um que falha não
para os outros, e cada um tem grupo e número próprios. Teto de 50 por vez
(cada linha são até quatro chamadas ao OMIE), e um cliente só para o lote,
porque é ele que carrega o controle de excesso de chamadas. Lote que entra
pela metade **diz isso**, em vez de um "deu erro" que levaria a relançar o que
já entrou.

⚠️ **Bloqueio do OMIE para o lote inteiro** (21/09/2026). Linha que falha por
motivo próprio não leva as outras; bloqueio, sim — é o OMIE dizendo "pare", e
tentar a próxima o prolonga. A gravação reusa o `TETO_DE_ESPERA_NA_TELA` do
cliente compartilhado (30 s), não um teto próprio: o serviço tem um worker e
quatro vias de atendimento, divididas com o ERP.

A ordem das operações é fixa, com teste: **os dois títulos primeiro, as baixas
por último**. Baixa que falha deixa título correto em aberto, que é chato e
visível; título que falha deixaria meia operação, que é o que não pode existir.

⚠️ **"Não estou vendo no OMIE" ≠ "não está no OMIE"** (21/09/2026). Um
lançamento que a tela do OMIE não mostrava por causa do filtro dela custou uma
tarde de investigação. Do lado de cá não há como distinguir as duas coisas — só
perguntando a ele. É para isso que serve o botão **"Conferir no OMIE"** na
lista de lançamentos: lê os títulos de volta e mostra conta, categoria, valor e
baixa, ao lado do que foi mandado. É leitura pura; pode ser usado à vontade.

⚠️ **O que não foi conferido contra a API de verdade:** os campos da baixa e
da exclusão. A documentação do OMIE não é alcançável do ambiente onde isto foi
escrito; os campos da INCLUSÃO vieram de `app/apps/atualizaspbotao/omie.py`,
que inclui conta a pagar em produção há meses, e esses são firmes. Por isso a
sequência combinada com o dono é ensaio → **UM** lançamento conferido por ele
dentro do OMIE → uso normal.

### A armadilha da pasta do Drive

A conta de serviço do Google **não tem espaço de armazenamento próprio**.
Entrando como ela mesma, o Google recusa a gravação em pasta comum do "Meu
Drive" — mesmo compartilhada com ela como Editor — com `storageQuotaExceeded`,
que parece falta de espaço e não é.

**Há duas saídas, e até 22/09/2026 este módulo conhecia só uma.** A que ele
mandava na tela era mover a pasta para um Drive Compartilhado. A outra é
**personificar uma pessoa de verdade** (delegação em todo o domínio, no Admin
do Google): a conta de serviço age como `contato@bwsconstrucoes.com.br`, que
tem cota, e o arquivo nasce dono dele numa pasta comum. É o que o `emissaonf`
faz desde sempre — e é o que explica a pergunta do dono, *"eu tenho várias
automações que gravam em pastas compartilhadas, por que essa não pode?"*.

Hoje este módulo personifica, como as outras automações. A pasta pode ser
comum; o que ela precisa é estar compartilhada com **o e-mail personificado**,
não com o endereço da conta de serviço. `ANALISESPS_DRIVE_IMPERSONAR=""`
desliga a personificação, e aí volta a valer a exigência do Drive
Compartilhado.

**A pasta é colada em Configurações**, num campo próprio — aceita o endereço
inteiro copiado da barra do navegador e guarda só o identificador, na tabela
`meta`. O que é colado ali **ganha** do `DRIVE_FOLDER_ID` do Render e da aba
Credenciais; é o contrário da regra geral da casa, e de propósito: um campo que
aceita e ignora seria pior do que campo nenhum. A tela diz de onde veio o valor
que está valendo, e tem um botão que confere a pasta **sem escrever nada** nela.

O `PIPEFY_TOKEN` continua no Render ou na aba Credenciais — esse é segredo de
verdade, e a tela só diz se está configurado, nunca o mostra.

## Por que a tela é rápida, e o que quebra isso

Medido com 59.055 SPs num Postgres local: a tela custava **376 ms e 15 idas ao
banco** por clique. Hoje custa **162 ms e 8 idas**. Duas coisas fazem isso, e
as duas são fáceis de desfazer sem perceber:

- **As sete listas do filtro ficam guardadas até a próxima carga** da planilha
  (194 ms por clique, era o pedaço mais caro). Cada uma varre a tabela inteira,
  e o índice não ajuda porque a consulta limpa o texto antes de agrupar —
  índice de expressão foi tentado e o Postgres continuou preferindo a
  varredura. A chave do que fica guardado é o carimbo da última sincronização,
  o que faz a invalidação funcionar **entre processos** de graça.
- **O resumo e a divisão do agendamento saem numa consulta só.** Eram duas
  varreduras das mesmas linhas. Juntar as duas somas (por conta e por forma)
  também foi tentado e ficou PIOR — não repita.

Há testes que falham se qualquer uma das duas for desfeita.

E, desde 09/09, mais quatro coisas — todas com o mesmo princípio, **uma
varredura em vez de várias**, e todas com teste que prende a forma da consulta:

- **A página vai comprimida** (`after_request` do módulo, biblioteca padrão).
  A tela de Solicitações são 430 KB de HTML cru e viram 27 KB. Foi a maior
  diferença de todas: o banco pode responder em 100 ms, mas meio megabyte
  ainda leva segundos numa internet ruim. Ficam de fora o que sai em fluxo
  (a exportação CSV), o que já vem comprimido e o que é pequeno demais.
- **O painel do Lote** sai de duas consultas, não oito (`row_number`).
- **O Relatório** soma as dimensões juntas (`GROUPING SETS`). **Cuidado ao
  mexer nessa consulta:** os parâmetros seguem a ordem do TEXTO do SQL, e o
  mesmo `CASE` aparece duas vezes (no `SELECT` e dentro do `GROUPING`), com o
  `WHERE` só depois. Trocar essa ordem faz a tela abrir sem filtro e estourar
  com filtro — foi o incidente de 10/09/2026. Há onze testes com banco de
  verdade prendendo isso.
- **A Auditoria** conta as quatro condições numa consulta (`FILTER`).

E, desde 10/09, três achados que vieram da tela de rede do navegador do dono
— a primeira medição de PRODUÇÃO que esta área teve:

- **A folha de estilo e o javascript eram reconferidos a cada tela**: dois
  "não mudou nada" de ~400 ms cada, quase um segundo por navegação. Agora
  valem um ano e `immutable` (o navegador nem pergunta), e o endereço deles
  carrega a versão publicada — publicação nova, endereço novo, busca sozinho.
  Sem a versão no endereço, guardar por um ano seria armadilha: uma correção
  de tela levaria um ano para chegar.
- **O ícone da aba dava 404 em toda página.** Uma linha no cabeçalho resolve.
- **A rotina que pergunta a hora da base levava 1,4 s** — ela chamava a
  contagem da base inteira sem precisar. Hoje lê só o carimbo: 6 ms.

E a maior de todas para quem está do outro lado:

- **A base é contada uma vez por carga, e não uma vez por tela.** "Quantas SPs
  há na base" é `count(*)`, e no Postgres isso percorre a tabela inteira — em
  TODA visita a qualquer tela. Na produção o dono mediu, em 09/09, a rotina
  que só pergunta a hora da base: **1,4 segundo**, e ela não fazia nada além
  desta contagem. Aqui, com a mesma quantidade de SPs, custa 5 ms; a diferença
  é o banco de lá, que recebe a base reescrita a cada carga e acumula linhas
  mortas.

  Agora quem conta é a carga (e a sincronização), no processo separado onde um
  segundo a mais não incomoda ninguém, e o número fica guardado em
  `analisesps.meta` junto da hora a que se refere. Nenhuma tela percorre a
  tabela para isso — há teste conferindo. O limite: linha acrescentada ou
  apagada POR FORA da carga deixa o número velho até a próxima. Hoje ninguém
  faz isso — a fila de volta altera SPs que já existem, não cria nem remove.

### Ratear: colar uma tabela em vez de escolher trinta obras

Pedido do dono em 10/09/2026. Uma caixa fechada em cada cartão aceita duas
colunas coladas do Excel — o nome numa, o valor na outra — e vira as linhas da
tabela.

**A interpretação é no servidor** (`rateio.interpretar_colagem`), e não no
navegador, de propósito: um rateio na obra errada o Omie aceita sem reclamar,
e o que roda no navegador esta suíte não alcança. Aqui tem teste.

**A regra que governa tudo: nunca adivinhar.** Nome que não bate não entra, e
toda interpretação que não seja o nome exato aparece no recado. A comparação
por nome parcial é **por começo**, com desempate pelo mais longo — nunca "um
contém o outro", que casava "OBRA-1" com "OBRA-12". Há teste com duas obras de
nome parecido conferindo que a colagem RECLAMA em vez de escolher.

Detalhes que se desfazem fácil e têm teste: interpretar um lado não apaga o
outro; apertar Enter num campo continua **gerando** (há um botão escondido de
"gerar" antes de todos, porque o navegador usa o primeiro botão de envio do
formulário); o texto colado volta para a caixa.

### O banco não é reescrito à toa

Achado em 10/09/2026 na aba de consultas do banco de produção, e é a maior
economia que esta área já teve: `INSERT INTO analisesps.sp_fiscal` era **a
consulta mais chamada de todo o banco — 14,3 milhões de vezes**, para uma
tabela de uns 15 a 20 mil registros. A etapa de apoio regravava todas as
linhas a cada sincronização, e a sincronização é disparada de 5 em 5 minutos.

**A regra que fica, e vale para qualquer gravação em laço:** no Postgres,
regravar uma linha com o mesmo valor deixa a versão antiga como lixo, que
engorda a tabela até ela não caber na memória do banco. Todo
`ON CONFLICT DO UPDATE` daqui precisa de
`WHERE <tabela>.coluna IS DISTINCT FROM EXCLUDED.coluna`. Há teste prendendo
isso nas duas gravações de apoio.

**E quando uma planilha de apoio não vem, a tela DIZ POR QUÊ.** As listas do
rateio dependem de abas e colunas com nomes exatos ("C. Diários" com "Obra" e
"Código"; "Plano Financeiro" com "Categoria" e "Código"). Antes, nome trocado
ou aba vazia viravam lista vazia e um aviso no log do serviço — e o botão
dizia "concluída". Agora o motivo vai para a mensagem da execução, que
Configurações mostra: qual aba, qual coluna, e **quais existem de verdade** na
planilha. Regra que fica: **botão que a tela manda apertar não pode falhar
calado.**

E as planilhas de apoio (documentação fiscal, contas, agenda, rateio) passam a
ser relidas **no máximo de hora em hora** no disparo automático — antes eram a
cada cinco minutos, e cada passagem baixa a planilha inteira do Google. **O
botão e o modo "Só as planilhas de apoio" continuam imediatos**, e há teste
para isso. O custo aceito: um documento fiscal novo pode levar até uma hora
para aparecer sozinho.

### O teto que o código não vence

O banco de produção tem **0,1 CPU e 0,25 GB de memória** para ~430 MB de
dados (métricas de 10/09/2026). Os dados não cabem na memória, então toda
varredura vai ao disco, com um décimo de um núcleo. É por isso que
`SELECT count(*)` custa 1,4 s lá e 5 ms aqui.

**Isso muda a estratégia:** tirar varreduras vale muito mais neste banco do
que valeria num banco folgado — mas nenhuma otimização de consulta torna
rápida uma leitura de disco com 0,1 CPU. Antes de gastar mais esforço em
consulta, subir o plano do banco tem efeito maior. Está registrado em
`CONTEXTO.md` › "Histórico de decisões".

### A tela fica guardada no navegador por 5 minutos

Trocar de aba não refaz as consultas: a volta a Solicitações aparece na hora,
com o filtro, a rolagem e as caixinhas marcadas. Foi escolha do dono, com o
risco na frente — se **outra pessoa** alterar algo, o estado anterior pode
aparecer por até cinco minutos (o relógio no alto e o aviso de 90 s cobrem,
com atraso).

**A lista de telas guardadas é fechada e tem teste:** Solicitações, Relatório,
Calendário, Auditoria, Log **e o Lote**. **Não entram** Agenda, Ratear, Bradesco nem a
ficha da SP — as três primeiras recebem alterações no PRÓPRIO endereço, e
guardá-las mostraria o estado anterior à mudança que a pessoa acabou de fazer;
a ficha mostra o status atual e tem botões que agem sobre ele. Antes de pôr
uma tela nova nessa lista, confira essas duas coisas.

**O Lote entrou depois, com uma ressalva própria**, porque ele também recebe
alteração no próprio endereço — e era metade da ida e volta que o dono
reclamava. O que o torna seguro são duas coisas:

1. A tela que volta de uma salvada traz `?aviso=` e **não** é guardada; senão
   o recado de "salvo" reapareceria minutos depois.
2. A tela carrega a **hora em que o lote foi salvo**, e o navegador compara
   com a última que viu: se a cópia guardada for anterior à última salvada,
   ela se recarrega sozinha. A regra do HTTP já manda o navegador apagar a
   cópia depois de um POST — mas o preço de ele não cumprir seria a pessoa
   salvar por cima do próprio trabalho, e isso não se aposta.

A recarga só dispara quando a tela veio DO CACHE (conferido pelo tamanho
transferido). Sem essa condição, a tela que volta de uma salvada — que é nova
e traz hora nova — se recarregaria à toa a cada salvamento.

`Sair` manda `Clear-Site-Data` para apagar o que ficou guardado — num
computador compartilhado, Voltar mostraria a tela da pessoa anterior.

A rolagem e as marcações ficam no `sessionStorage`, com o endereço inteiro
(filtro incluído) na chave e meia hora de validade.

## O que ficou de fora, e por quê

- **Cancelar SP no Pipefy.** O botão abre o formulário deles, como no
  Streamlit — quem cancela é o Pipefy, não este módulo.
- **Exportação em `.xlsx`.** Exigiria uma biblioteca nova; a regra da casa é
  não acrescentar sem combinar. O CSV cobre a necessidade prática.
- **Enviar comprovante por e-mail.** Depende de SMTP configurado no serviço.

O Streamlit continua rodando no computador do dono enquanto isso, intocado —
agora fora do repositório, em `analise-sps-streamlit-pc/`.
