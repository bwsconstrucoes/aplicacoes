# HISTÓRICO — ERP · Obras e Arquivo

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

- **procurar o passado** → `HISTORICO.md`, buscando por "obra", "contrato", "diário", "arquivo", "documento", "agenda", "acompanhamento"
- **escrever o novo** → aqui

**Leitura desta área, além do `HISTORICO.md`:** `GESTAO_DOCUMENTOS.md`,
`ACOMPANHAMENTO.md`, `CRONOGRAMA.md`.

---

## Onde o trabalho está

Cadastro de obra (contrato, matrícula CNO, ART, OS), diário de obra,
o Arquivo (catálogo de documentos, validade, sigilo), agenda e
acompanhamento de processos.

---

## ⚑ PENDENTE AGORA — leia isto antes de qualquer coisa

### 21/12/2026 — o que a tela de Saúde mostrou, e o que ela NÃO mostra

Do relatório exportado de 21/12 às 16:48 (7 dias). **Nada disto foi
consertado** — fica anotado porque o número já está levantado e some quando o
chat acabar.

**Dois itens são desta área:**

1. **Baixar anexo: 1 s por clique × 435 cliques = 453 s em sete dias.** Barato
   por vez, caro no total. É documento vindo do Drive. Não foi investigado se
   a ida ao Drive se repete por documento ou se dá para guardar.

2. ⚠️ **A medição de Saúde só enxerga o ERP, e isso não está escrito na
   tela.** O registro acontece apenas nas rotas do ERP — ponto, chatbot,
   encurtador, processarnovasp e os outros aplicativos só aparecem quando
   passam pelo ERP. **Quem ler o relatório como "o sistema inteiro" vai tirar
   conclusão errada**, e o travamento de 21/12 é a prova: a rota que segurou
   as seis linhas da web (`processarnovasp`) **não aparece em lugar nenhum do
   relatório**. Fazer a medição valer para o monorepo inteiro é obra pequena
   (é onde o registro é chamado), mas não foi pedida.

**O resto foi relatado ao dono por área** (Mensageria, Análise de SPs, Ponto,
Pessoal e DP), com os números, e não foi mexido. Os maiores: as consultas do
Análise de SPs somam mais de 1.200 s em sete dias, com uma devolvendo 71
milhões de linhas; o reconhecimento de rosto do ponto tem média de 73 s e pior
caso de 208 s.

⚑ **E uma decisão que é dele, não de chat nenhum:** quatro aplicativos em
produção **não têm linha na tabela de áreas do `CLAUDE.md`** e portanto não têm
chat dono — `processarnovasp` (a causa do travamento de hoje), `encurtador`,
`pdf_processor` e `email_financeiro`. Achado nesses quatro fica órfão.


### 16/12/2026 — corrigir a legenda da foto depois de o dia fechar

Pedido dele: *"preciso poder editar as descrições das fotos inseridas no
diário."*

⚑ **O QUE REALMENTE FALTAVA, e quase virou obra nova:** a função de legendar
existe desde 14/11/2026, o campo na tela também, e a rota aceitava a mudança
inclusive com o dia fechado. Quem escondia o campo era **a tela**, no momento
em que o dia fechava — e o dia fecha justamente antes de imprimir, que é
quando se descobre a legenda trocada. Não era funcionalidade faltando: era uma
condição a mais do que devia (`podeMexer && !fechado` onde bastava
`podeMexer`).

⚠️ **AS DUAS COISAS TÊM REGRAS DIFERENTES DE PROPÓSITO**, e isto é para não se
confundir no futuro (tem teste vigiando as duas):

| depois de fechado | pode? | por quê |
|---|---|---|
| acrescentar foto | **sim** | só soma prova |
| **corrigir legenda** | **sim, desde hoje** | muda a DESCRIÇÃO da prova, que segue ali para conferência |
| tirar foto | **não** | some com a prova de um documento que alguém assinou |

**O preço disso, e é ele que torna a permissão aceitável:** correção em dia
fechado fica **registrada** na trilha de auditoria — quem mudou, quando, o
texto de antes e o de depois (`legenda_corrigida_apos_fechar`). Com o dia
ABERTO não se registra nada: ali legendar é digitar, e um evento por correção
encheria a trilha de poeira.

**De quebra, duas coisas que estavam ruins na mesma tela:**

1. **A legenda gravava recarregando o dia inteiro.** Corrigir as seis legendas
   de uma folha custava **seis recarregamentos** e ainda tirava o cursor do
   lugar de quem corrige uma atrás da outra. Agora grava sozinha.
2. **Não havia sinal nenhum de que gravou.** Sem o recarregamento isso ficaria
   pior ainda — e campo que grava calado parece campo quebrado (foi assim que
   o botão de apagar do aditivo passou por quebrado em 08/12). A borda fica
   verde por um segundo e meio, vermelha quando falha.

**A fiscalização continua sem poder editar:** a mesma galeria serve a tela do
link, e lá ela é chamada com permissão falsa. Tem teste.

**Verificado:** 24 testes (os 7 novos de banco, os da tela e os antigos das
fotos), RC=0. **Não exercitei a tela clicando** — a conferência foi por teste
e por leitura do código.

**Arquivos compartilhados mexidos:** `erp.css`. (A rota e o `routes.py` não
precisaram de mudança nenhuma.)

### 15/12/2026 — a tela de Saúde ganhou HORA A HORA, as consultas do banco e um relatório para colar

⚠️ **ATRAVESSA ÁREAS:** mexe em `routes.py`, `erp_config.html` e
`core/comum/saude.py`, e traz a **migração 150**. Registro também em
`CONTEXTO.md`.

**De onde veio.** Ele abriu a tela às 13h47 de uma segunda, viu *"4 das 20
linhas com o banco ocupadas"* e perguntou se dava para aumentar o pool. A
resposta honesta foi que aquilo era **uma foto de um instante** — o pico das
batidas é cedo e no fim da tarde. Daí a pergunta dele: *"tem algo a mais a ser
colocado nela? (…) seria legal se a gente pudesse gerar um relatório dessa
tela (…) e colava aqui para você fazer análise de tudo (…) o objetivo é
entender onde é que estão os gargalos."*

**O que entrou, e por quê:**

1. **HORA A HORA (migração 150, tabela `saude_horas`).** A média do dia
   esconde a hora que dói: dia que vai bem de manhã e trava às 17h tem média
   boa e equipe irritada. Guarda 24 linhas por dia (~500 KB/ano) com
   aberturas, média, pior, lentas, erros e o **pico de linhas com o banco**
   daquela hora — número que o painel do Render não dá, porque lá só se vê o
   agora. Não guarda a rota de propósito: com rota seriam 9.600 linhas/dia.

2. **AS CONSULTAS MAIS PESADAS DO BANCO**, lidas de `pg_stat_statements` —
   as mesmas "Top Queries" do painel do Render, agora dentro do sistema. Foi
   essa lista que achou as três maiores ineficiências em 15/12 (uma gravação
   repetida 979 mil vezes para 582 linhas úteis). **Nenhuma delas aparecia
   como tela lenta** — o tempo estava espalhado em milhares de chamadas
   rápidas. Sem a extensão, a tabela explica o que falta em vez de ficar
   vazia. Mostra o sistema INTEIRO, não só o ERP.

3. **O RELATÓRIO EM TEXTO** (botão "Copiar relatório completo"). Texto puro
   porque o destino é uma conversa: PDF teria de ser aberto e convertido de
   volta. Leva tudo que a tela mostra, com período e unidade em cada número, e
   termina dizendo **em que ordem olhar** para achar gargalo.

4. **Avisos novos:** a hora que mais dói quando ela passa de 1,5 s; o pico de
   linhas com o banco acima de 80% em alguma hora; e a consulta rápida
   chamada mais de 100 mil vezes — a ineficiência que não aparece como
   lentidão.

⚠️ **O DEFEITO QUE QUASE FOI PUBLICADO, e o jeito como apareceu importa mais
que ele:** o servidor do Render roda em **UTC**, três horas à frente de
Fortaleza. A medição por hora ia sair inteira deslocada — o pico das 17h
apareceria às 20h, e a leitura "a equipe sofre no fim da tarde" viraria
"sofre à noite", quando não tem ninguém trabalhando. **Nenhum teste pegaria
isso**: o número estava certo, o rótulo é que mentia. Apareceu porque eu
mandei o relatório imprimir e LI — ele dizia "gerado em 16:58" quando aqui
eram 13:58. Ficou teste cobrando o fuso, e as janelas de dias também passaram
a contar pelo dia de Fortaleza.

**Verificado:** 26 testes novos e antigos da Saúde, RC=0; o sistema sobe e a
rota `/erp/api/saude/relatorio` responde.

**O que ficou de FORA, de propósito:** medir quanto tempo cada integração
(IA, Drive, caixa de e-mail) gasta esperando — hoje a tela diz se estão
ligadas, não quanto custam. Era a origem da lentidão de 30/11 e continua
invisível. Pede instrumentar as chamadas externas uma a uma, e não foi
pedido.

### 15/12/2026 — o diário impresso: a foto encolhe sem decodificar o que será jogado fora

A tela de Saúde mostrou `pagina_diario_papel` com **44,6 s de média** (pior
73,3 s) em 8 impressões numa semana. O peso está nas FOTOS: a folha lê cada
original em tamanho cheio e encolhe uma a uma, em série, num servidor de um
processo.

**O que entrou agora (sem migração, uma linha):** `draft` avisa ao leitor de
JPEG o tamanho que queremos, e ele decodifica direto em 1/2, 1/4 ou 1/8, sem
montar a imagem inteira na memória. **Medido aqui**, com foto de celular de
4,4 MB e os ajustes reais do papel (900 px, qualidade 72):

| | por foto | folha de 60 fotos |
|---|---|---|
| antes | 188 ms | 11,7 s |
| agora | **84 ms** | **4,9 s** |

O arquivo final tem o MESMO tamanho (215 KB contra 214 KB) — o `resize` com
LANCZOS continua chegando ao tamanho exato; o `draft` só evita decodificar
pixel que seria descartado.

**E a foto encolheu de verdade, a pedido dele** (*"pode reduzir o tamanho da
foto da impressão"*): o maior lado saiu de **900 px para 720 px**, mesma
qualidade. Medido com a mesma foto:

| lado | KB por foto | ms por foto | folha de 60 fotos |
|---|---|---|---|
| 900 (antes) | 215 | 129 | 16,7 MB |
| **720 (agora)** | **144** | **76** | **11,2 MB** |

**Por que 720 e não menos:** o que decide se a foto sai boa no papel não é o
arquivo, é a largura impressa. Na folha cheia — 4 ou 6 fotos, que é o caso que
pesa no relatório de três meses — a foto ocupa 9,3 cm, e 720 px ali dão
**quase 200 dpi**, acima do que gráfica pede para documento.

⚠️ **O que PIOROU, e é justo dizer:** a folha de UMA foto deitada, que ocupa a
largura inteira (14,7 cm), caiu de 155 para **124 dpi** — dá para ver o
serviço, mas de perto fica mais macia que antes. Se isso incomodar no papel, o
número a subir é um só (`LADO_NO_PAPEL`), e cada 80 px de volta custa ~1,5 MB
a cada 60 fotos.

⚠️ **O QUE AINDA FALTA, e é o maior pedaço.** A folha continua **lendo o
original inteiro do banco a cada impressão** — 60 fotos de 4 MB são ~250 MB
puxados para a memória de um serviço que já teve OOM em julho/2026. O
conserto de verdade é **guardar a miniatura uma vez** (encolhe na primeira
impressão, ou na hora do envio, e nunca mais): a partir da segunda, a folha
pula a leitura pesada E o encolhimento. Isso pede **migração** e ficou de
fora de propósito — o dono priorizou as outras áreas (*"a impressão do diário
não é algo feito com tanta frequência"*), e são 8 impressões por semana.

⚑ **E o lugar mais certo ainda é ANTES:** encolher na HORA DO ENVIO resolveria
a impressão, o tamanho do banco e o backup de uma vez. As fotos já gravadas
continuariam grandes, então os dois caminhos se somam.

### 15/12/2026 — a lentidão geral: o pool de conexões (atravessa áreas)

Relato completo em `CONTEXTO.md` › Histórico de decisões. Em uma linha: o
banco aceita 100 conexões, o uso real é 12 a 18, e o sistema se amarrava em
**10** — quem não achava linha livre **esperava**, e o sintoma era "tudo
lento com a máquina tranquila". Passou a **20**, ajustável por
`ERP_POOL_CONEXOES`. A tela de Saúde ganhou o medidor.

⚠️ **O que ficou PENDENTE e é de outras áreas** — os três textos foram
entregues ao dono para despachar: a busca das Solicitações (Análise de SPs,
até 8 varreduras por busca), o `/app/api/eu` e dois índices faltando (Ponto),
e 1,5 milhão de inserções uma a uma (Painel OMIE).

⚑ **E o que é NOSSO e ficou de fora por decisão dele:** `pagina_diario_papel`
leva **44,6 s em média** (pior 73,3 s), e as quatro rotas do diário somam 16
minutos de servidor em 7 dias. Ele: *"a impressão do diário não é algo feito
com tanta frequência, então a gente pode focar logo nos outros"* — são 8
impressões em 7 dias. **Fica anotado para quando as outras áreas estiverem
resolvidas.** O peso está na impressão COM FOTOS: o relatório em si já foi
otimizado em 07/12 (de 783 idas ao banco para 19), e estes números são de
depois disso.

### 14/12/2026 (2ª volta) — a nota da planilha antiga saiu do papel, e o rodapé não vai mais sozinho

Ele gerou de novo depois da primeira correção: *"melhorou, mas ainda saindo
algumas páginas somente com rodapé"*. E sobre a nota embaixo do efetivo
("Informado na planilha antiga para este dia, fora da contagem acima…"): *"essa
informação é completamente desnecessária."*

- **A nota saiu da folha**, nos três modelos. Ela existia desde 13/11 para "não
  esconder registro" — interpretação de chat, não pedido dele. O dado continua
  guardado no diário e a tela ainda mostra; só não vai para o papel.
- **O rodapé nunca fica sozinho numa página.** A primeira correção resolvia os
  dias que cabiam por pouco. Sobravam os dias MAIORES que a página por pouco:
  nenhum quadro tinha mais o que ceder. Agora as assinaturas não se partem e o
  rodapé não se separa delas — se o dia precisa de duas páginas, passam para a
  segunda as assinaturas COM o rodapé.
- **Modelo da Prefeitura:** o bloco de assinaturas se partia no meio (o nome
  numa página, o resto do carimbo na outra). Também não se parte mais.

**Medido com uma varredura, imprimindo em PDF:** 276 combinações por modelo
(efetivo de 0 a 20 funções × relato de 1 a 46 linhas). Página só de rodapé:
**zero** nos três modelos. A mesma varredura SEM a regra nova acusa 5 casos no
BWS ampliado — a medição enxerga o defeito. Os roteiros da varredura ficaram no
rascunho da sessão (`varrer_diario.js`, `ler_varredura.py`), não no repositório.

**O que NÃO foi medido:** dia com material recebido, com histórico, com
ocorrência longa ou com anexo de fotos. A regra é de quebra de página e vale
para qualquer conteúdo, mas a varredura só variou efetivo e relato.

### 14/12/2026 — o diário saía com uma página só de rodapé depois de cada dia (feito pelo chat de SUPRIMENTOS)

O dono mandou o PDF de um período no chat errado e pediu para ver ali mesmo:
*"saíram muitas páginas desse jeito (...) ficou só um rodapé mínimo ocupando
uma página inteira."* No modelo "BWS ampliado", cada dia virava duas páginas.

**Causa, medida imprimindo:** a página útil tem 278 mm; a folha do dia dava de
277 a 284 mm. Os quadros tinham altura mínima fixa (relato 92 pt, ocorrências e
fiscalização 46 pt), e a soma passou da página depois que o carimbo da
fiscalização ganhou linhas (07/12) e o efetivo passou a trazer a nota da
planilha antiga. É o MESMO defeito que o modelo da Prefeitura já teve.

**Conserto (`templates/erp_diario_papel.html`, só CSS):** mínimos menores
(60/30/22 pt) e a sobra de página repartida entre os quadros. Dia curto: a
folha continua cheia. Dia cheio: os quadros encolhem e devolvem uns 22 mm.

**Medido depois:** efetivo de 8 funções com a nota e relato de 4 e de 9 linhas
→ 1 página. Efetivo de 14 funções ou relato de 30 linhas → 2 páginas, de
conteúdo (aí é legítimo).

**Não coberto por teste automático:** contar páginas exige imprimir com
navegador, que a suíte não tem. Mexeu nas alturas da folha, imprima e conte.

### 09/12/2026 — ⚠️ ABRIR UM PROJETO E SALVAR ESVAZIAVA O PROJETO

Ele: *"não consigo remover uma obra de um projeto."* A queixa era o sintoma
pequeno; o defeito atrás dela era **silencioso e destrutivo**.

**A causa, e ela é de desenho:** a LISTAGEM de projetos não traz a lista
nominal das obras — de propósito, porque ela é aberta a quem entra no ERP e
quem é preso a uma obra não tem por que saber o nome das outras. Só que o
formulário de editar abria com **o objeto da listagem**. Então `p.obras`
vinha vazio, e daí:

1. as obras **do próprio projeto** apareciam desmarcadas e **desabilitadas**,
   com o rótulo "já está em outro projeto" — não dava para desmarcar o que já
   estava marcado, porque nada estava marcado;
2. ⚠️ **e salvar dali mandava `obras: []`, o que ESVAZIA o projeto.** Quem
   abrisse só para corrigir o nome perdia todas as obras dele, **sem aviso**.

**O conserto tem duas metades, e a segunda é a que importa de verdade:**

- o formulário **busca o detalhe** (`GET /erp/api/projetos/<id>`) ao abrir;
- e a tela **só manda `obras` se a lista tiver vindo**. Sem ela, o projeto é
  salvo sem tocar em quem está dentro. Mandar lista vazia porque ela não
  chegou é o que destruía — e um dia a listagem pode voltar a vir sem as
  obras.

⚑ **A lição:** quando um endereço devolve MENOS do que o outro de propósito
(aqui, por sigilo), usar o objeto errado não dá erro — dá uma tela que mente.
E se essa tela grava uma LISTA COMPLETA, o campo que faltou vira apagamento.


### 09/12/2026 — UM ADITIVO PODE TER DE TUDO AO MESMO TEMPO (migração 142)

⚠️ **ERA A 141 E VIROU 142**, e vale guardar porque é o conflito que o
`CLAUDE.md` prevê como o mais provável de todos: o chat de **Pessoal**
publicou uma `141_seguro_obra_definida_a_mao.sql` enquanto esta aqui estava
pronta no ramo. Os dois arquivos existiriam com o mesmo número e a ordem de
aplicação ficaria indefinida. Renumerada antes de publicar; **conferir o
número mais alto NO DISCO, depois de trazer a `main`**, não quando se começa.

⚠️ **TEM MIGRAÇÃO (141): apertar "Aplicar atualizações do banco" no mesmo
momento da publicação.**

Ele, com um documento na mão:

> *"Não tem limite para o que pode ser colocado dentro do aditivo. Aí eu
> recebi um agora que é valor, acréscimo de valor e vigência. Então, um único
> aditivo ele pode ter acréscimo, pode ter supressão, pode ter vigência,
> execução, enfim, pode ser de várias formas."*

**O QUE ESTAVA ERRADO:** `tipo` era UMA caixinha (VALOR, PRAZO,
VALOR_E_PRAZO, REAJUSTE, SUPRESSAO) e **ela decidia quais campos existiam**.
Um documento que acresce um serviço, suprime outro e ainda estica a vigência
não cabia em caixinha nenhuma — teria de virar dois ou três aditivos, o que
**é mentira**: é um documento só, com um número só.

⚠️ **E repare que o conserto de ONTEM piorou isso.** Em 08/12 eu liguei os
campos ao tipo, atendendo *"se eu boto prazo, abrir os campos de data"* — e
ao fazer isso transformei uma caixinha decorativa numa **trava**. A lição:
quando a regra é "mostre só o que faz sentido", a pergunta seguinte é
**"e quantos deles podem valer ao mesmo tempo?"**

**Como ficou:** marca-se **o que o aditivo tem** (acréscimo, supressão,
reajuste, prazo de execução, prazo de vigência), em qualquer combinação, e só
os campos marcados aparecem — e só eles viajam.

| Coluna | O que guarda |
|---|---|
| `valor_acrescimo` | quanto acresce, **sempre positivo** |
| `valor_supressao` | quanto suprime, **sempre positivo** — quem subtrai é a conta |
| `valor_reajuste` | quanto reajusta, **sempre positivo** |
| `valor` | **o LÍQUIDO** = acréscimo + reajuste − supressão |

⚑ **`valor` continua sendo o líquido de propósito:** é ele que a soma do
contrato vigente usa, em cinco lugares (lista de obras, KPI, ficha, relatório
e medição). Mudar o significado dele obrigaria a mexer nos cinco e quebraria
o que já está gravado.

⚑ **`tipo` deixou de MANDAR e passou a DESCREVER** — é derivado do conteúdo.
Fica porque a tela, os relatórios e os aditivos antigos o leem.

**O que já estava gravado:** a supressão era gravada NEGATIVA; virou supressão
positiva, e o líquido não mudou. Nenhum valor de contrato se altera.


### 08/12/2026 (tarde) — o cadastro da obra abre POR CIMA do diário, não em outra aba

Ele: *"quando eu clico abrir o cadastro desta obra, ele está abrindo uma nova
aba para poder abrir o modal, quando ele deveria abrir o modal aqui mesmo, em
cima da tela do diário."*

⚠️ **É A MESMA QUEIXA DE 17/11/2026**, a que criou o **modo embutido** — ali
era o ponto mandando para a tela de Pessoal. A obra tinha ficado de fora, e
ninguém notou por três semanas: o defeito não dá erro, a tela abre, só abre
no lugar errado.

**Reusou o que já existia**, não inventou tela nova: a PRÓPRIA tela de Obras,
servida com `?embutido=1` dentro de um quadro, exatamente como a solicitação
do DP (02/12). São três telas com o mesmo mecanismo agora — pessoa,
solicitação e obra. **Quem escrever a quarta copia, não inventa outro.**

⚑ Um teste novo (`test_telas_abrem_sem_sair_da_tela.py`) guarda isso, porque
nenhum teste olhava: ele cobra o `data-abrir-obra` e proíbe o `target=_blank`
de volta.

**Sem migração.**


### 08/12/2026 — ADITIVOS: apagar, campos por tipo, e EXECUÇÃO ≠ VIGÊNCIA (migração 140)

⚠️ **TEM MIGRAÇÃO (140): apertar "Aplicar atualizações do banco" no mesmo
momento da publicação.**

Três coisas, as três apontadas por ele na mesma conversa:

**1. Não dava para apagar um aditivo.** *"Registrei um aditivo numa
determinada obra, mas eu fiz errado e não consigo excluir."* O registro
existia desde a migração 009 e **nunca teve o par** — e errar ali não é
detalhe: o aditivo muda o VALOR VIGENTE, que a medição e a nota usam.

O apagar tem uma sutileza que vale guardar: **o valor volta sozinho, a data
não.** O valor vigente é uma SOMA feita na hora (original + aditivos); a
vigência e o término são ESCRITOS na obra, e o que havia antes some. Então o
desfazer procura a data anterior, nesta ordem: (a) o evento do registro, que
desde hoje a guarda; (b) a data do aditivo anterior que ainda existe. Não
achando, **a data fica como está e a tela avisa** — inventar data de contrato
é pior que deixar corrigir à mão.

**2. O formulário não tinha relação com o tipo.** *"Se eu boto prazo, aí abrir
os campos de data. Se eu boto valor, abrir o campo de valor."* Agora os campos
seguem o tipo, e campo escondido não viaja (valor digitado antes de trocar o
tipo viraria aditivo de valor num aditivo de prazo).

**3. "Objeto" virou "Observação".** *"Precisa objeto? Não vai alterar o objeto
do contrato."* Ele tem razão — a COLUNA continua `objeto` por herança da 009;
o que mudou é o que a pessoa lê.

### ⚠️ E A MAIOR DAS TRÊS: EXECUÇÃO E VIGÊNCIA NÃO SÃO A MESMA COISA

> *"Tem dois tipos de aditivo de prazo. Tem de vigência e de execução. O de
> execução, ele impacta no diário de obras, na contabilidade do término da
> obra. E o de vigência não. E aí não tem essa diferenciação."*

**O defeito era SILENCIOSO, e é por isso que durou:** o aditivo de prazo
escrevia só `obras.vigencia_fim`. Quem aditivava a EXECUÇÃO registrava
certinho e o diário continuava contando contra o término antigo — **"dia 234
de 361" e "faltam 12 dias" saindo errados na folha que a fiscalização
assina**, sem nada acusar.

| | Coluna da obra | Quem usa |
|---|---|---|
| **Execução** | `data_termino` | o **diário de obra**: dia de obra, quanto falta, o que é pendência |
| **Vigência** | `vigencia_fim` | até quando o contrato vale — medir e faturar |

Um aditivo pode esticar uma, a outra, as duas ou nenhuma, **com datas
diferentes** — por isso são duas colunas (`nova_data_termino` e
`nova_vigencia_fim`) e não uma chavinha "é de execução": chavinha obrigaria a
registrar dois aditivos para um documento só.

⚑ **Os aditivos JÁ GRAVADOS não mudaram de sentido:** o que estava em
`nova_vigencia_fim` continua sendo vigência. Se algum deles era, na verdade,
de execução, o término da obra precisa ser corrigido à mão no cadastro — o
sistema não tem como adivinhar qual era qual.


### 08/12/2026 — ⚠️ QUALQUER UM PODIA ESCREVER NA OBSERVAÇÃO DA FISCALIZAÇÃO

**Achado por ele, com um caso real:**

> *"Tem um diário que alguém registrou, alguém que não era da fiscalização fez
> um registro em observações da fiscalização. Esse registro ele só pode estar
> aberto para o administrador e para mais ninguém, apenas para quando a gente
> disponibilizar o link para a fiscalização (…) eu como administrador, eu
> preciso poder apagar."*

⚠️ **O BURACO ERA DE PERMISSÃO, E A REGRA DE NEGÓCIO ESTAVA CERTA** — por isso
passou. `core/diario.py` já impedia a obra de escrever naquele campo pelo
caminho do `salvar`, e há teste guardando isso desde sempre ("o teste mais
importante do arquivo"). Mas a ROTA da observação exigia apenas `ver_diario`:
**quem abrisse o diário via a caixa "escrever como fiscalização" e podia usá-la.**

O campo inteiro vale alguma coisa porque a obra não mexe nele. Bastava a rota
larga para esse valor cair — e ninguém percebeu porque a regra, lida sozinha,
estava correta.

**O que mudou:**

1. **Ação nova `observar_fiscalizacao`, só do ADMIN.** Nem quem lança o diário
   a tem — é justamente quem não pode assinar no lugar de quem o fiscaliza.
   O PARCEIRO também saiu: desde 01/12 a fiscalização entra pelo **link**
   nominal com prazo, que não passa por permissão nenhuma.
2. **O administrador APAGA** (rota DELETE), de um dia por vez.
3. **O texto apagado vai inteiro para a trilha**, com de quem era e quem
   mandou apagar. Diário é documento: registro que some sem rastro é pior que
   registro indevido.
4. **Não existe EDITAR.** Ou fica como a fiscalização escreveu, ou sai
   inteiro — meio-termo abriria a porta que a regra existe para fechar.

⚑ **A ação NÃO entrou na seção "Diário de obra" do cadastro de operadores**,
de propósito: o "editar" daquela seção é `lancar_diario`, e entregá-la ali
daria o campo exatamente a quem não pode tê-lo. Quem precisar recebe pessoa a
pessoa, pela exceção do cadastro (migração 032).

**Sem migração nesta parte.**


### 08/12/2026 — OS DOIS LADOS DA FOLHA COM OS MESMOS QUATRO CAMPOS (migração 137)

⚠️ **TEM MIGRAÇÃO: o dono precisa apertar "Aplicar atualizações do banco" no
mesmo momento da publicação.**

Ele, vendo a janela de quem assina no dia seguinte à 136:

> *"Não tem sentido tratar o mesmo assunto com campos diferentes. A informação
> da empresa difere da da fiscalização. Eu falei. Precisa ter Profissional,
> Título, Conselho (CREA/CAU/RNP) - Registro. Os campos não batem."*

E, depois de eu mostrar como sairia na folha:

> *"Conselho e Registro sai na mesma linha, ok? Não precisa mexer em empresa.
> Reitero, somente Profissional, Título, Conselho e Registro."*

**O QUE ESTAVA TORTO, e fui eu quem torceu na véspera:** a 136 deu à
FISCALIZAÇÃO título, conselho e registro separados — e deixou a CONTRATADA
como estava desde a migração 009: um nome e **um campo de texto solto**
(`crea_obra`) com conselho e número digitados juntos. No papel, lado a lado:

| Antes | |
|---|---|
| contratada | `Responsável técnico · CREA PE-180.442/D · ART …` (as palavras fixas, e o "CREA" **suposto**) |
| fiscalização | `Engenheira Civil · CAU A12345-6 · RNP …` (o título e o conselho escolhidos) |

**Agora**, nos dois lados, o carimbo em TRÊS LINHAS, do jeito que ele
desenhou:

```
Fulano de Tal                      Beltrana de Tal
Engenheiro Civil                   Engenheira Civil
CREA - PE-180.442/D                CAU - A12345-6
```

### ⚠️ ELE TEVE DE DIZER QUATRO VEZES — e o erro foi de LEITURA, não de código

Isto fica escrito porque é a parte que se repete, não o SQL.

| Ele disse | Eu fiz | Ele respondeu |
|---|---|---|
| *"somente Profissional, Título, Conselho e Registro"* | mantive **empresa, ART e contratante** na janela | *"meu, tu errou de novo. Eu falei que era pra ficar a empresa?"* |
| (de novo, ao ver o conserto) | tirei a empresa, **deixei a ART** na linha impressa | *"eu falei que era pra ficar o número da ART?"* |
| *"Quero o carimbo desse jeito: Nome / Título / Conselho - Registro"* | fiz as três linhas — e deixei a **empresa e o órgão** embaixo delas | *"cacete, ainda tá saindo a empresa e o órgão?"* |
| *"coloca a quarta linha como opcional. Daí caso eu queira, coloco o órgão ou a empresa"* | (agora sim) | — |

**O carimbo, final:**

```
Marcelo J. Leitão                  Beltrana de Tal
Engenheiro Civil                   Engenheira Civil
CREA - PE-180.442/D                CAU - A12345-6
[4ª linha, livre e opcional]       [4ª linha, livre e opcional]
CONTRATADA                         CONTRATANTE · FISCALIZAÇÃO
```

⚑ **A QUARTA LINHA É CAMPO LIVRE, não uma chavinha "mostrar a empresa"** —
ele disse *"o órgão OU a empresa"*, e amanhã pode ser o contrato ou nada.
Chavinha obriga a prever; campo livre não. São DOIS campos (migração 138),
um por lado, porque os dois lados são de donos diferentes.

⚠️ **E O MODELO DO ÓRGÃO NÃO TINHA CARIMBO NENHUM — tinha uma FICHA.** Ele
mandou a foto: *"meu Deus, o carimbo no modelo do órgão tá saindo errado (…)
várias linhas pra assinar, não tá como um carimbo."* Era um traço por campo,
com o rótulo na frente — "Empresa: ___", "Responsável técnico: ___", "Nº de
Registro profissional: ___" —, o que **pedia três assinaturas de cada lado**.

Agora é **um traço para assinar e o carimbo embaixo**, igual aos outros dois
modelos. Os rótulos de ficha saíram, inclusive o "Empresa:" — tentei salvá-lo
ligando-o à 4ª linha, e ainda era ficha. Um teste conta os traços: dois no pé
da folha, um de cada lado, nos TRÊS modelos.

⚑ **E a lição, que é a mesma das outras três:** eu vinha encaixando a
informação certa nos rótulos ERRADOS, porque os rótulos já estavam lá. O
formulário do órgão ser de terceiro justifica manter o que ELE exige — não
justifica manter uma ficha onde o pedido era um carimbo.

**O mecanismo do erro, para não repetir:** eu li *"não precisa mexer em
empresa"* como "deixa o campo onde está", li *"é da obra, não da pessoa"*
como razão para a ART continuar na linha, e depois mantive a empresa e o
órgão embaixo do carimbo porque **já estavam lá**. As três leituras servem a
quem escreve o código — nenhuma delas estava no pedido.

⚠️ **"JÁ ESTAVA ASSIM" NÃO É ARGUMENTO** quando o pedido descreve o resultado
inteiro. Ele desenhou o carimbo em três linhas; tudo que não fosse aquelas
três linhas estava fora, tivesse ou não entrado antes.

⚑ **"SOMENTE" É LISTA FECHADA.** Campo que ele não listou não fica por
conveniência minha. Que um dado seja da obra e não da pessoa é razão para ele
morar no CADASTRO DA OBRA — não para continuar aparecendo onde ele mandou
tirar.

**O que mudou, item a item:**

1. **Três colunas novas** (`rt_titulo`, `rt_conselho`, `rt_registro`). A 137
   aproveita o que estava em `crea_obra`: começando com "CREA" ou "CAU", o
   conselho se separa do número; o resto vira registro **sem conselho** — que
   é melhor que um conselho chutado numa folha que sai assinada.
2. **O RNP virou OPÇÃO DE CONSELHO** (`CREA`, `CAU`, `RNP`), e isso DESFAZ
   parte da 136, onde ele era um quarto campo impresso depois do registro.
   Quem tinha só o RNP preenchido passou a ter conselho `RNP` e o número no
   registro. ⚠️ **Quem tivesse os DOIS** (registro do conselho e RNP) ficou
   com o do conselho, e o RNP continua guardado na coluna `fiscal_rnp`, que
   não é mais lida pela tela nem pelo papel.
3. **A ART/RRT SAIU da folha e da janela.** Continua no cadastro da obra,
   onde sempre esteve; o que mudou é que ela não aparece mais na linha de
   quem assina. Mesma coisa com a empresa e o contratante na janela — eles
   seguem impressos no ALTO da folha, que é onde sempre estiveram.
4. **O campo antigo "CREA/CAU do responsável" saiu da tela de cadastro da
   obra.** A coluna `crea_obra` NÃO foi apagada.
5. **Dois escritores apontavam para o campo velho e foram redirecionados:** a
   leitura de ART no Arquivo (`preenchimento.py`) e a importação da C. Diários
   (`obras_cdiarios.py`). Sem isso, ler uma ART gravaria o número num campo
   que não aparece em lugar nenhum.

**O que guarda isso:** `tests/test_diario_assinatura_na_folha_banco.py`
imprime a folha de verdade nos três modelos e confere as duas linhas — ler o
template não prova o que sai no papel (lição de 30/11). Mais os testes de
simetria em `test_diario_quem_assina_banco.py`.

⚠️ **Conserto achado ao imprimir:** no modelo do órgão, conselho e registro
estavam em linhas diferentes do Jinja e saíam no HTML com um punhado de
espaços no meio. Na tela não aparecia (o navegador junta), mas o documento
tinha "CREA" e o número separados — e ele pediu os dois na MESMA linha.

---


**NADA FALTA PUBLICAR NESTA ÁREA (07/12/2026, fim do dia).** Foram para a
`main`, **sem migração nenhuma**, três coisas pedidas por ele em sequência:

1. **O modelo da folha se escolhe na HORA DE GERAR.** Ele cortou a ideia de
   amarrar obra a modelo: *"eu não preciso que você associe obra a modelo.
   Nós temos modelos e a gente escolhe o modelo que quiser na hora de gerar."*
2. **A falta do fiscal virou AVISO, não impedimento.** Ele: *"quero que a
   gente consiga visualizar isso com alguma facilidade (…) como se fosse um
   alerta, mas que não seja obrigatório. Caso eu entenda que não seja para
   gerar, porque de repente eu vou imprimir o diário para o fiscal carimbar."*
3. **O relatório do diário ficou 41× mais barato**: de **783 idas ao banco e
   3,7 s** para **19 idas e 0,01 s** num relatório de 43 dias. A conta antiga
   era por DIA (cabeçalho, extras, equipamentos, correções, material, efetivo,
   um de cada por dia); agora é por PERÍODO. Um teste novo mede o custo de 5
   dias contra o de 20 e falha se voltar a crescer com o tamanho do período.

4. **A janela "Quem assina o diário desta obra" cabe na tela** (07/12, à
   noite). Ele: *"empresa contratada ficou bem largo (…) o responsável técnico
   (…) está aparecendo bem pequenininho (…) tenho que rolar o modal."*

   ⚠️ **A CAUSA É UMA ARMADILHA DA CASA INTEIRA, e está escrita aqui porque
   vai morder de novo:** a grade dos diálogos (`.form-grade`) se monta com
   `auto-fit` de 200px — na janela de 940px cabem **QUATRO** colunas. Campo que
   pede `largura: 6` ou `12` **não fica mais largo**: obriga a grade a inventar
   as colunas que faltam, e as inventadas têm o tamanho do CONTEÚDO. Medido no
   navegador, antes: empresa **860px**, responsável técnico **135px**, conselho
   **55px**, contratante **1007px** dentro de uma janela de **940** — daí a
   régua de rolagem. Depois: 4 colunas de 217px, cinco linhas, nada vazando.

   **`largura` é em QUARTOS de linha (1 a 4), nunca em doze avos.**

   Junto veio um `tipo: "secao"` no ajudante compartilhado (`erp_base.html`):
   título de bloco que ocupa a linha inteira. Serve a esta janela, que tem dois
   lados — contratada e fiscalização —, e garante que cada bloco comece em
   linha nova existam 8, 9 ou 10 campos.

   ⚠️ **O MESMO DESCUIDO EXISTE EM OUTRAS 9 TELAS** (37 campos com largura
   acima de 4: solicitações do DP, colaboradores, acompanhamento, fornecedores,
   configurações, agenda, contabilidade, cargos e o próprio `erp_base`). Ali
   quase todos os campos do mesmo diálogo pedem a MESMA largura, e aí o estrago
   não aparece — **a janela só quebra quando MISTURA larguras**, como esta
   misturava. Não foi mexido: é área de outros chats, e a varredura precisa do
   "pode" dele.

**(antes, no mesmo dia)** Foi para a `main` **quem
assina a folha**: o fiscal do contrato com título, conselho, registro e RNP
(**migração 136 — o dono precisa apertar "Aplicar atualizações do banco"**), e
a porta estreita que deixa quem LANÇA o diário preencher isso sem depender do
administrador.

✔ **A `MAIN` ESTÁ VERDE DE NOVO (07/12/2026, à tarde).** A suíte tinha fechado
com quatro vermelhos do **PONTO**, e o dono mandou consertar (*"conserta e
publica"*). **Nenhum era defeito de código, e nenhum tinha data fixa** — todos
usavam "os últimos dias úteis antes de hoje". Faltava a segunda metade da
regra: **nem todo dia útil é igual** (a escala é mais curta na sexta, e a
folha fecha por competência, não pelo mês do calendário). Consertados nos
TESTES; detalhe em `app/apps/ponto/HISTORICO.md` e a regra nova no
`CLAUDE.md`. Suíte inteira depois: **13.697 passados, 274 pulados, zero
falhas**.

---

**(antes, 04/12/2026)** Foi para a `main` o
**download do diário em Excel**: no formulário da Prefeitura de Fortaleza para
as obras marcadas com o modelo `pmf`, e igual ao PDF nas demais. Um dia por
página, já configurado para impressão. **Sem migração** (a 135 é da
mensageria). Suíte inteira depois de trazer a `main`: **13.645 passados, 274
pulados, zero falhas**.

⚠️ **DUAS COISAS ESPERAM O DONO, e sem elas a entrega não serve:**

1. **Marcar as duas obras da Prefeitura de Fortaleza** no cadastro, no modelo
   "PMF — Prefeitura de Fortaleza". Sem isso o Excel delas sai no modelo da
   casa. **Perguntar a ele quais são** e marcar, se ele preferir.
2. **Decidir se o PDF dessas obras também sai no formulário do PMF.** Hoje só
   o Excel está — o PDF continua no BWS ampliado, e isso está dito no rótulo
   do modelo, dentro do cadastro.

---

**(antes, 03/12/2026)** A última leva foi para a
`main`: o **bloco único com cara de documento** na tela da fiscalização e a
**foto do anexo que nunca mais é cortada**, com a regra nova de quantas cabem
por folha. **Sem migração nova** — a 134 (`diario_links`) foi publicada antes e
ele já apertou o botão; a **135 é da mensageria**, não desta área. A `main`
tinha andado duas vezes (Análise de SPs e mensageria); as duas vieram para o
ramo sem conflito, e a suíte inteira com banco de verdade deu **13.611
passados, 274 pulados, zero falhas (RC=0)**.

**JÁ PUBLICADO, mas ainda esperando UMA AÇÃO DELE (de 24/11/2026):** o espelho
da C. Diários — a aba corrigida, treze campos novos e a fase — está na `main` e
no ar. O código não falta mais; o que falta é ele rodar a importação.

**⚠️ ELE PRECISA RODAR A IMPORTAÇÃO** em Importar ›
Cadastro das obras (C. Diários): apertar "Conferir sem gravar" — **não precisa
baixar nada, a leitura é online** — e, se bater, "Completar o cadastro".
**Nada muda sozinho.** Esperado: ~179 obras mudam de fase e **98 somem do
diário**.

Publicado e no ar: o filtro de fase no diário (19/11) e, de 24/11, a mudança
de fase como função de serviço (`core/cadastros/obras.mudar_fase`).

**Dito a ele e ainda não decidido:**

- **Ele vai enxugar as fases.** Palavras dele, em 19/11: *"depois eu vou dar
  até uma enxugada nessas fases."* Quando isso vier, mexe em `FASES_OBRA` e em
  `FASES_ENCERRADAS`, em `core/cadastros/obras.py`, e na lista repetida dentro
  do `erp_diario.html` (`FASES_FORA`) — os três juntos.
- **A mesma régua vale para outras telas?** O filtro de fase hoje é só do
  diário. A caixinha de obra do **pedido ao DP** (`portal.py`,
  `obras_para_escolher`) e a tela de **Obras** continuam mostrando tudo. Para
  o pedido ao DP isso parece certo (desligar alguém de obra que acabou é caso
  real), mas é decisão dele.
- **Ineficiência relatada, não consertada:** o painel "onde está faltando
  diário" faz **uma consulta ao banco por obra**, mais uma — com 80 obras são
  81 idas. O quadro do mês, ao lado, já resolve a mesma conta em uma consulta
  só. Esconder as concluídas cortou o número, mas a forma continua errada.

O que estava pendente antes da divisão dos chats está em `HISTORICO.md`, na
seção "PENDENTE AGORA".

⚠️ **Perguntar ao dono** se o que está escrito lá já aconteceu — o estado do
mundo muda entre uma sessão e outra, e ele é a única fonte disso.

---

## Decisões desta área

### 21/12/2026 — A tela de saúde mostrava O DOBRO da memória, e um teste verde segurava o defeito

**Como apareceu:** o dono mandou o relatório de saúde das 16h48. Ele dizia
*"memória 686,7 MB de 2.048 MB do plano (33,5%) · pico 1.801,2 MB"* — ou seja,
pico de 88% do plano, num sistema cujo pior incidente foi um estouro de memória.

**Era mentira, e pela metade:** o teto estava escrito **fixo** como 2048 MB, e a
instância do Render **tem 4 GB desde 15/10/2026**. Os números de verdade são
**17% agora e pico de 44%**. O aviso automático de memória, que dispara em 80%,
estava disparando aos 40% reais.

**O conserto:** o teto virou `ERP_MEMORIA_TETO_MB` (padrão 4096). Mudança de
plano agora se acerta no Render, sem publicar nada.

⚠️ **E a parte que interessa mais que o conserto: por que durou dois meses.**
O defeito estava escrito no `CONTEXTO.md` §9 desde outubro, com o que fazer —
e **havia um teste VERDE afirmando o número errado**: `assert m["teto_mb"] ==
2048`. Enquanto ele passava, o defeito tinha carimbo de aprovado.

⚑ **Teste que repete a constante do código não protege nada — ele CONGELA o
defeito.** O de agora trava a relação com o mundo: exige que o teto seja pelo
menos o plano de verdade, e o texto dele diz o que fazer se o plano mudar. É a
mesma família do alarme de lentidão que achava que eram 4 linhas sendo 6 (ver
`CONTEXTO.md` §9, 21/12/2026) — **número que mora em dois lugares separa-se
sozinho; o teste tem de ser a ponte entre os dois, não a cópia de um deles.**

**Também mudou uma palavra no relatório:** onde dizia "pico", agora diz **"pico
deste processo"**. O pico é o máximo desde que o processo subiu e zera a cada
reinício — a cada 5.000 acessos e a cada publicação. Pico alto em processo de 20
minutos é bem mais grave que o mesmo pico em processo de um dia, e sem essa
palavra os dois se pareciam. Foi exatamente a leitura errada que eu quase fiz.

### 07/12/2026 (2) — Modelo escolhido na hora, aviso do fiscal, e o diário 41× mais barato

Três pedidos dele numa mensagem só.

**1. O modelo não se amarra mais à obra.** Ele: *"não preciso que você associe
obra a modelo. Nós temos modelos e a gente escolhe o modelo que quiser na hora
de gerar."* O diálogo de gerar ganhou **Modelo da folha**, já vindo marcado
com o do cadastro da obra, e vale para PDF e Excel. Com isso **some a
necessidade de marcar as duas obras da Prefeitura de Fortaleza** — basta
escolher "PMF" na hora.

⚠️ **O aviso da glosa continua de pé**, e por isso o cadastro segue sendo o
padrão: o modelo é cláusula do contrato, e RDO fora dele é motivo de glosa em
medição. Quem troca, troca sabendo. O texto da folha impressa dizia *"trocar
aqui é só para ver"* — virou mentira no mesmo dia e foi corrigido.

**2. A falta do fiscal virou AVISO, não cobrança.** Ele: *"eu quero que a
gente consiga visualizar isso com alguma facilidade (…) como se fosse um
alerta, mas que não seja obrigatório. Caso eu entenda que não seja para gerar,
porque de repente eu vou imprimir o diário para o fiscal carimbar."*

⚑ **A diferença entre os dois avisos é de DONO, e é ela que decide o tom:** o
responsável técnico é da BWS e a falta dele é descuido NOSSO; o fiscal é do
contratante, e a linha em branco pode ser o certo — o órgão ainda não designou
ninguém, ou a folha vai para ele carimbar na hora.

**3. O relatório do diário ficou 41× mais barato.** Ele: *"vamos deixar ele
mais eficiente, claro."*

| | antes | depois |
|---|---|---|
| 43 dias | **783 idas ao banco, 3,7 s** | **19 idas, 0,01 s** |

Eram seis coisas perguntadas **dia a dia**: o efetivo do ponto, os extras, os
equipamentos, o material, as correções e — a mais boba — o **prazo**, que
refazia o cabeçalho INTEIRO da obra (com junção de empresa) só para
recalcular "dia 234 de 361". As datas da obra são as mesmas todo dia; o que
muda é a subtração.

Agora é **uma consulta por assunto, para o período inteiro**, e o prazo é
conta em memória. O `efetivo_do_ponto` de um dia passou a sair da mesma
função do período — duas versões da contagem de gente em obra divergiriam no
primeiro ajuste, e esse número é o que a fiscalização confere.

⚠️ **O que protege isso de degradar:** `tests/test_diario_relatorio_eficiente_banco.py`
compara o custo de 5 dias com o de 20. Quem acrescentar um bloco ao papel vai
sentir vontade de perguntar "só mais uma coisinha" dentro do laço — e o teste
cai antes de a conta voltar às centenas, porque o papel continuaria saindo
certo e ninguém notaria.

⚠️ **Teto que mudou de lugar:** o material recebido tinha limite de 100 itens
POR DIA; agora é 3.000 por período. Relatório de três meses com mais que isso
cortaria o final — se acontecer, o caminho é paginar, não subir o número às
cegas.

⚠️ Mexeu em `routes.py`, `core/diario.py`, `templates/erp_diario.html`,
`templates/erp_diario_papel.html` e `static/erp.css` (compartilhados).

---

### 07/12/2026 — Quem assina a folha: o fiscal existia e o diário não o lia

Ele, em três mensagens seguidas:

> *"A gente consegue cadastrar o responsável técnico da empresa. Tem onde
> cadastrar o responsável pela fiscalização também? (…) eu quero poder
> preencher os dados da fiscalização. Como é que a gente faz? Já tem? Não
> tem? Onde é?"*

⚑ **A RESPOSTA ERA "JÁ TEM, E NÃO FUNCIONA".** O campo existe desde a
**migração 009** — "Fiscal do contrato" (`engenheiro_fiscal`), no cadastro da
obra — e a importação da C. Diários o preenche. **O diário nunca o leu.** A
linha da fiscalização saía em branco em TODAS as folhas, com o nome
cadastrado logo ali.

⚠️ **ISSO NÃO SE CONSERTA PARA TRÁS:** folha já impressa e assinada saiu sem
o nome. Daqui em diante sai com.

**As três informações, e elas são dele:**

> *"Nós temos o nome, o título da pessoa — engenheiro civil — e o registro
> profissional. São as 3 informações. Ou então, nome da pessoa, fiscal de
> obras e o registro profissional. Com um detalhe: o registro pode ser do
> CREA, pode ser do CAU (…) e o nacional, né? RNP. Preveja isso aí também."*

**Migração 136:** `fiscal_titulo`, `fiscal_conselho`, `fiscal_registro` e
`fiscal_rnp`. O conselho é **lista** (CREA, CAU, CFT, Outro), não texto livre
— digitado à mão, a mesma obra sairia com "crea", "CREA/PE" e "Crea" em
folhas diferentes, e é uma folha que a fiscalização assina. O **RNP fica
separado** do registro do conselho: é o número nacional, acompanha a pessoa
quando ela troca de estado, e nunca substitui o local.

A frase que sai embaixo do nome é montada **num lugar só**
(`diario.qualificacao_do_fiscal`) — ela aparece nos três modelos de papel, no
Excel da casa e no formulário do PMF, e cinco versões divergiriam.

**E a terceira mensagem mudou QUEM pode preencher:**

> *"Os campos responsável técnico, registro profissional, e os campos que
> fazem referência à fiscalização, quem manipula o diário de obra deveria
> poder também editar (…) para não ficar essa informação dependendo do
> administrador, visto que é já algo mais da prática da obra."*

⚑ **PORTA ESTREITA, E NÃO A CHAVE DO CADASTRO.** Nasceu
`/erp/api/diario/<obra>/assinaturas`, com `lancar_diario`, que grava **oito
campos e mais nenhum**. Dar `configurar` a quem lança o diário resolveria o
pedido e abriria junto o valor do contrato, a tributação e o centro de custo —
que não é prática da obra. O escopo por obra continua valendo, e há teste
provando que `valor_contrato` e `diario_modelo` mandados pela porta estreita
são **ignorados**.

**Também, a pedido dele:** da ficha da obra dentro do diário dá para
**abrir o cadastro da obra** direto (só para quem configura) — *"era
interessante ser remetido, se for o administrador, direto para o cadastro da
obra, caso esteja faltando alguma informação."*

**O que NÃO foi feito, e é decisão dele:** o aviso "o papel vai sair sem
assinatura identificada" continua olhando só o lado da CONTRATADA. Obra sem
fiscal cadastrado não acusa em lugar nenhum — e isso pode ser certo, porque
a fiscalização é do contratante e o órgão pode ainda não ter designado
ninguém.

**Como foi conferido:** gravado pela porta estreita no navegador e aberta a
folha logo depois — saiu *"Eng. Beltrana de Tal | Engenheira Civil · CREA
CE-123.456/D · RNP 9876543210 | CONTRATANTE · FISCALIZAÇÃO"*. 11 testes em
`tests/test_diario_quem_assina_banco.py`.

⚠️ **MIGRAÇÃO 136 — ele precisa apertar "Aplicar atualizações do banco" no
mesmo momento da publicação.**

⚠️ Mexeu em `routes.py`, `core/diario.py`, `templates/erp_diario.html`,
`templates/erp_obras.html`, `static/erp.css` e nos três modelos de papel
(compartilhados).

---

### 04/12/2026 (2) — O RDO da Prefeitura de Fortaleza: FORMULÁRIO SE PREENCHE

Ele, depois de eu entregar o Excel "igual ao PDF":

> *"A fiscalização, esse modelo que eu mandei em Excel, ele é específico de 2
> obras. E o pessoal lá já deixou bem claro que a gente precisa fazer igual ao
> modelo deles (…) quando eu falo igual, é em tudo. É em cores, é em bordas, é
> em alinhamento, altura das informações, tudo tem que ser idêntico, não é
> parecido não, é idêntico."*

⚑ **EU NÃO SABIA QUE ESSE ARQUIVO EXISTIA, e ele estava no Drive da empresa:**
`Diário Modelo PMF.xlsx`. Achei procurando no Drive e abri célula a célula.
**É um formulário diferente de todos os três que o ERP tinha** — não é o do
Abreu e Lima (o nosso modelo `orgao`): é o da **Prefeitura de Fortaleza**,
com rótulos laterais girados 90°, Times New Roman no miolo, Arial nos
títulos, quadro de subempreiteiras no pé e o brasão no alto.

⚑ **A REGRA QUE NASCE DAQUI, e ela vale para qualquer papel de terceiro:**

> **Formulário se PREENCHE, não se redesenha.**

Eu tinha tentado redesenhar DUAS vezes no mesmo dia, e as duas saíram
"parecidas". Redesenhar garante divergir: na primeira vez porque a gente erra
um traço, e depois porque o papel deles muda e o nosso não.

**Como ficou:** o formulário em branco deles virou
`app/apps/erp/modelos/diario_pmf.xlsx` (191 KB — tirei as outras abas, as
5.520 linhas dos outros dias, as colunas de controle e **todas as fórmulas**;
ficaram o texto fixo, as bordas, as fontes, as alturas, as larguras, as
margens e o brasão). O `core/diario_planilha_pmf.py` **abre esse arquivo e
escreve dentro**. Cada dia é uma cópia das 60 linhas do bloco, com estilo,
altura e mesclagem, e uma quebra de página no fim.

**Pronto para imprimir, sem ninguém ajustar nada** — ele pediu com todas as
letras. Papel, orientação e margens vêm do arquivo deles; o que o código
acrescenta é a quebra por dia, o encaixe na largura e a área de impressão.

⚠️ **O QUE AINDA NÃO ESTÁ FEITO, e está dito no rótulo do modelo:** o `pmf`
vale **só para o Excel**. O PDF dessas obras continua saindo no BWS ampliado
até a folha do PMF existir em HTML. Prometer no cadastro o que a impressão não
faz seria pior que a espera.

⚠️ **E FALTA ELE MARCAR AS DUAS OBRAS** no cadastro (Obras › aba do diário,
modelo "PMF — Prefeitura de Fortaleza"). Sem isso o Excel delas continua
saindo no modelo da casa.

**Dois defeitos achados OLHANDO a folha convertida**, nenhum visível no
código: a lista da equipe saía grudada ("6 - PEDREIRO9 - SERVENTE") porque
quebra de linha no Excel só aparece com a quebra automática ligada; e o bloco
copiado precisava levar mesclagem e altura, senão o segundo dia saía sem
formulário nenhum.

**Como foi conferido:** o arquivo deles convertido para PDF e aberto; o nosso
gerado com 10 dias, convertido e aberto página a página — 1 folha de brasão
mais um dia por folha, com o formulário inteiro em cada uma. 10 testes em
`tests/test_diario_planilha_pmf_banco.py`, que olham para o que veio do
arquivo deles (texto fixo, rotação, traço médio, mesclagem, margens): se
alguém trocar o preenchimento por um desenho nosso, eles caem.

---

### 04/12/2026 — O diário em Excel: o MESMO VISUAL do PDF, em duas voltas

Ele: *"preciso que os diários tb possam ser baixados em Excel."*

⚑ **ERREI DUAS VEZES ANTES DE ACERTAR, e o registro é do mecanismo.**

| Entrega | O que eu fiz | O que ele disse |
|---|---|---|
| 1ª | uma linha por dia, 17 colunas — planilha de ANÁLISE | *"eu quero o diário em Excel da mesma forma que sai o PDF"* |
| 2ª | o documento, mas com visual reinventado: faixas azul-escuro, quadros empilhados | *"não quero uma lista de informações (…) preciso que o diário saia em Excel imprimível exatamente no mesmo visual que sai no PDF"* |

**O mecanismo, nas duas:** eu traduzi o pedido para o que a FERRAMENTA é boa
em fazer, em vez de copiar o que já existe. É o mesmo de 02/12 na tela do
fiscal. A lição do `CLAUDE.md` — **"REUSAR NÃO É IMITAR"** — ganha uma irmã:

> **Copiar não é "parecido", é IGUAL.** Faixa cinza é faixa cinza; dois
> quadros lado a lado são lado a lado.

⚑ **E o jeito de não errar isso é olhar, não ler.** O que me fez enxergar foi
gerar o Excel, **converter para PDF com o LibreOffice e abrir ao lado do PDF
de verdade**. Lendo o código os dois pareciam iguais.

**O que existe agora:** `core/diario_planilha.py` é uma **cópia do
`erp_diario_papel.html`** — as cores saem do `:root` dele, com o nome da
variável do CSS ao lado de cada uma; os tamanhos de letra são os mesmos; a
grade de 13 colunas (seis de cada lado e uma estreita no meio) é o `.duas` do
papel. Uma folha **por dia**, na ordem do modelo que o contrato da obra exige
(`completo`, `bws` ou `orgao`), quebra de página entre os dias e a página já
em A4 retrato.

⚠️ **MEXEU NO PAPEL? MEXE AQUI TAMBÉM.** Os dois documentos divergindo é
exatamente o que ele não quer.

**Quatro cortes de texto que só apareceram na folha convertida**, nenhum
visível no código: o número do "dia de obra" (15pt numa linha de 13pt), o
rótulo "HORÁRIO DE TRABALHO", a nota "vem do ponto eletrônico" e o rodapé de
emissão. Célula mesclada no Excel **corta** o que não cabe — não transborda
como no HTML.

**Uma porta só:** não nasceu botão novo. O "Imprimir / salvar em PDF" virou
**"Imprimir / baixar"** e o formato é um campo do diálogo que já perguntava o
período.

**A única diferença entre os dois arquivos, e ela está escrita na tela:** o
**anexo das fotos só sai no PDF**. Medido: um dia com 6 fotos custa **576 KB
e 0,50 s** com as imagens embutidas, contra **3 KB e 0,01 s** sem. Um
trimestre com 86 fotos viraria um Excel que o computador da obra não abre.

**A conta que o `CLAUDE.md` manda fazer, e ela achou coisa:**

⚠️ **INEFICIÊNCIA RELATADA, NÃO CONSERTADA:** o relatório do diário custa
**~18 idas ao banco POR DIA** — medido: 43 dias deram **783 consultas** e
3,7 s; um trimestre cheio passa de **1.100 idas**. São o efetivo do ponto, os
extras, os equipamentos, o material e as correções, cada um perguntado dia a
dia. O caminho é uma consulta por ASSUNTO para o período inteiro, e depois
repartir em memória — cairia para umas 10 idas no total. **Vale para o PDF
também**, que paga a mesma conta hoje.

**Como foi conferido:** os três modelos gerados num banco descartável,
convertidos para PDF e **olhados ao lado do PDF de verdade**; a tela dirigida
no navegador com login; **obra fora do alcance responde 404**, nunca 403. 13
testes em `tests/test_diario_planilha_banco.py` — um deles tranca justamente
os dois quadros **lado a lado**, que foi o que ele viu de primeira.

⚠️ **Mexeu em `routes.py`, `core/diario.py` e `templates/erp_diario.html`**
(compartilhados), e acrescentou `core/diario_planilha.py`. Perguntas
registradas em `PERGUNTAS.md` § 3y.

---

### 02/12/2026 (4) — A foto do anexo nunca mais é cortada, e a folha cede antes dela

Ele, imprimindo um diário com fotos:

> *"A foto está saindo cortada. A gente não pode cortar a foto (…) as
> informações de geolocalização não aparecem, a própria foto não aparece por
> completo."*

**A causa:** a foto era esticada até ENCHER o quadro, e o que sobrava era
jogado fora (`object-fit: cover`). Como o carimbo da geolocalização é uma
tarja no PÉ da imagem, ele era sempre o primeiro a morrer. Medido em folha A4
de verdade:

| Fotos na folha | Foto em pé | Foto deitada |
|---|---|---|
| 1 ou 2 | perdia **57%** da altura — carimbo inteiro | perdia 24% da largura |
| 3 ou 4 | perdia 12% — parte do carimbo | perdia **36%** da largura — o nome da obra e parte da coordenada |
| 5 ou 6 | perdia **42%** — carimbo inteiro | perdia 2% |

**A SEGUNDA medição é a que mais vale guardar**, porque ela desmancha a
intuição: o que define o tamanho impresso de uma foto **não é o formato dela
— é quantas FILEIRAS a folha tem**. A foto em pé é limitada pela ALTURA da
fileira, não pela largura; por isso ela sai do mesmo tamanho numa folha de 2
e numa de 4 (8,3 × 11,1 cm), e só despenca na de 6 (5,2 × 7,0 cm). A deitada
é igual em 4 e em 6.

⚑ **O que isso derruba:** eu havia proposto AGRUPAR as fotos por formato (as
em pé numa folha, as deitadas em outra) e avisado que a ordem poderia se
perder. **A pergunta dele foi o que obrigou a conta certa** — *"e se tiver uma
foto em pé e uma deitada, o que acontece?"*. Não precisa agrupar nada: as duas
cabem na mesma folha, inteiras e grandes. **A ordem das fotos nunca muda**, e
não deve mudar: a sequência conta a história do dia.

**A regra escolhida por ele** — *"faz assim, mais folha e foto maior"* — está
em `core/diario_fotos.folhas_do_anexo`, com a tabela da medição no docstring:

- folha que tem **ao menos uma foto em pé** para em **4**;
- folha só de **fotos deitadas** vai até **6**;
- 1 ou 2 fotos continuam saindo grandes, uma por fileira.

Seis fotos misturadas, que antes saíam numa folha só com as em pé do tamanho
de foto de carteira, agora saem em duas folhas com 11,1 cm de altura.

**O formato de cada foto sai de graça:** a imagem já é aberta para ser
encolhida (`_menor`), e é lá que se lê se ela está em pé. Foto que não abriu
conta como em pé — o lado seguro, porque supor "deitada" poria seis numa
folha e encolheria uma foto que ninguém conferiu.

**Como foi conferido:** folha impressa de verdade, com seis fotos (três em pé
e três deitadas, alternadas), aberta no navegador pela rota do link do fiscal.
Duas folhas de anexo (4 e 2), numeração de 1 a 6 na ordem, **nenhuma foto
cortada**, e os tamanhos batendo com a medição: 83,2 × 110,9 mm em pé,
93,9 × 70,4 mm deitada, 147,8 × 110,9 mm na folha de duas. Mais 10 testes
novos em `tests/test_diario_folhas_do_anexo.py`.

⚠️ **Mexeu em `core/diario.py` e nos modelos de papel** — o anexo é o mesmo
nos três modelos (BWS, BWS ampliado e o do órgão), então a mudança vale para
os três.

---

### 02/12/2026 (3) — A tela do fiscal virou UM bloco, com cara de documento

Pedido dele depois de ver a tela já reusando o diário:

> *"Existem vários blocos na tela (…) o que eu queria? Que tivesse mais com
> cara de diário final (…) é como se a gente fosse condensar, colocando as
> informações todas num bloco só, como se fosse o bloco do dia (…) o cabeçalho
> com os dados da obra mais resumido também, conforme similar ao que aparece
> no diário impresso, dando destaque apenas ao bloco do registro da
> fiscalização como já está (…) tirar as cores."*

**O que mudou:** no modo fiscal a tela monta **dois cartões** em vez de sete —
o diário inteiro como documento e, embaixo, a caixa da fiscalização. A ordem
dentro do bloco é a do papel (`erp_diario_papel_bws.html`): identificação
curta, depois relato, histórico, equipamentos, ocorrências, material e
efetivo. O efetivo sai resumido como no papel ("equipe composta por 22" mais a
contagem por função em duas colunas); nome e horário ficam recolhidos.

**Por que o modo de LANÇAMENTO continua com sete blocos:** é neles que moram
os botões (acrescentar equipamento, acrescentar quem não bate ponto, repetir o
dia). Condensar a tela de quem escreve esconderia esses botões.

**Sem cor é regra, não falta de capricho:** num documento a cor é hierarquia.
O azul de "preenchido pelo sistema" e o âmbar da fiscalização servem a quem
DIGITA — dizem onde se escreve e onde não. Quem lê o diário pronto não digita
em lugar nenhum, então a única cor que sobra é a da fiscalização, que tem
outro dono. Tirar as outras é o que faz a dela significar alguma coisa.

**Dois defeitos achados OLHANDO a tela, não lendo o código:**

1. A ficha de identificação usa `auto-fit`, e com isso a última linha quase
   nunca fecha — o vão de 1px entre células virava uma **faixa cinza vazia**
   atravessando a ficha. O fio passou a ir em cada célula.
2. O recado *"o ponto não respondeu, o efetivo pode ser acrescentado à mão"*
   estava aparecendo **para quem fiscaliza**. É instrução interna da BWS: num
   documento que o órgão lê, isso é defeito nosso vestido de informação da
   obra. Some no modo fiscal.

**Também:** o prazo agora aparece em obra sem data de término no cadastro (só
o decorrido), como o papel já fazia.

**Como foi conferido:** banco descartável semeado com obra, diário completo e
link; página aberta no navegador em 1280px e em 390px (celular) — dois
cartões, sem erro de JavaScript nem resposta 4xx. Testes de diário, telas e
assistente com banco de verdade: RC=0.

⚠️ **Mexeu em `templates/erp_diario.html` e `static/erp.css`** (compartilhados).

---

### 02/12/2026 (2) — A tela do fiscal É a tela do diário. Eu inventei duas antes de entender

**Ele teve de dizer TRÊS vezes**, e as três estão aqui porque o erro é meu e é
de um tipo que se repete:

> 1ª: *"Não precisa ter construído tudo novo."*
> 2ª: *"Diário é diário (…) deve aparecer um sidebar, pode ser inclusive igual."*
> 3ª: *"Eu ainda não entendi porque que você inventou tanta moda. A gente já
> tem uma plataforma pronta, que na minha opinião era para ter utilizado ela
> como referência. A única diferença é que as informações, na tela de
> preenchimento, não estariam da forma que é apresentada hoje — não seriam
> mais campos, seriam já o diário meio que preenchido. E a caixa lá para
> registrar as informações da fiscalização, com o calendário no sidebar do
> mesmo jeito, mostrando o período que está liberado no link. Aí você cria uma
> situação diferente e que está lento de carregar."*

⚑ **O MECANISMO DO ERRO, escrito para não voltar:** na primeira vez eu tratei
"tela para quem é de fora" como **tela nova**. Na segunda, corrigi as CORES e a
ESTRUTURA — e continuei escrevendo uma tela nova, só que parecida. Reusar não é
imitar: é **servir a mesma tela**.

A pergunta que teria evitado as duas voltas: *"isto que eu vou escrever já
existe no sistema?"* O diário com calendário no sidebar existia desde sempre.

#### Como ficou: `modo_fiscal`, e só isso

A rota `/erp/fiscal/<token>` **renderiza `erp_diario.html`**. Não existe tela
do fiscal. Três coisas mudam:

| | |
|---|---|
| **A moldura** | `erp_base.html` esconde o menu, o Sair, o Portal e o assistente quando `modo_fiscal`. O resto do base — estrutura, gaveta no celular, `api()`, `perguntar()`, as máscaras — vale igual |
| **As permissões** | `PODE_LANCAR` é falso, então a tela **já sabe** se desenhar só de leitura. Zero código novo para isso |
| **As portas** | `enderecoDaVez()` troca `/erp/api/diario/<obra>...` por `/erp/fiscal/<token>/...`. **Fica num lugar só**, de propósito: espalhar `if (MODO_FISCAL)` pelas vinte chamadas seria pedir para a vigésima primeira esquecer |

Somem do sidebar: escolher obra (é uma), o quadro do mês (é uma obra) e a
busca por texto (varre a obra inteira, e o link vale um período). **Fica o
calendário**, que era o pedido.

#### ⚑ SÓ LEITURA PASSOU A MOSTRAR O DIÁRIO PREENCHIDO

*"Não seriam mais campos, seriam já o diário meio que preenchido."* Virou um
ajudante (`lido()`) e uma classe (`.campo-lido`, no `erp.css`).

**O ganho não é só do fiscal**, e é por isso que a mudança é na tela e não num
modo: campo desabilitado é um convite que não abre — a pessoa clica, não
acontece nada, e a tela parece quebrada. **Quem só OLHA o diário dentro do ERP
ganha o mesmo.** Campo vazio aparece como traço: num documento, o branco é
informação.

Saíram da vista de quem é de fora, também: o aviso "o papel vai sair sem
assinatura identificada" (é cobrança do CADASTRO, interna), as dicas de
preenchimento e a menção ao Google Drive.

#### A LENTIDÃO — ele sentiu antes de eu medir

A tela inventada carregava **o período inteiro de uma vez, com todas as fotos
embutidas em base64**, porque mostrava tudo empilhado numa página. Medido num
mês real com 86 fotos:

| | Tela inventada | Tela do diário |
|---|---|---|
| idas ao banco | **427** | 17 por dia |
| tempo | **2,35 s** | **30 ms** |
| tamanho | **464 KB** | **3 KB** |

E eram fotos de teste; com foto de celular de verdade seriam megabytes. **A
causa era o desenho, não o código:** a tela do diário nunca teve esse problema
porque sempre carregou um dia.

A rota `/erp/fiscal/<token>/dados` foi **removida** — deixá-la seria manter a
porta lenta aberta.

#### A porta nova de maior risco: a FOTO

A foto é servida como arquivo, por número (`/erp/fiscal/<token>/anexo/<id>`).
Sem conferência, bastaria trocar o número no endereço para o link virar porta
para o arquivo inteiro do ERP. São **três perguntas, e as três têm de bater**:
é foto de DIÁRIO, de um diário DAQUELA obra, num dia DENTRO do período. Falhou
uma, é "não encontrado" — nunca "sem permissão", que confirmaria o número.
Travado em teste, inclusive com um anexo que não é foto de diário.

#### O que foi exercitado no navegador

Abrir pelo link, trocar de dia **pelo calendário**, ver as 4 fotos carregarem
de verdade, registrar a observação, e um dia fora do período sendo recusado
com recado em português. Zero campos editáveis na tela, 7 campos lidos.

⚠️ **Arquivos compartilhados mexidos:** `erp_base.html` (o guard da moldura),
`erp_diario.html`, `routes.py` e `erp.css`. É a maior superfície compartilhada
que este chat tocou — vale não rodar outro chat nesses arquivos na mesma hora.

### 02/12/2026 — A tela do fiscal refeita no padrão da casa, e o porquê de ela ter nascido errada

**Ele abriu o link de um mês e cortou:**

> *"Não tá legal a apresentação do diário. Diário é diário. Eu fiz link de um
> mês e fica tudo junto, um abaixo do outro. **Não precisa ter construído tudo
> novo.** Acho que deve aparecer um sidebar, pode ser inclusive igual, com as
> informações da obra, os dias lançados e tudo mais. Além disso todas as
> informações do diário que estão preenchidas: cabeçalho, tempo, relato, equipe
> etc. (…) E você alterou as cores. Aqui tá verde, isso não é o nosso padrão."*

⚑ **A CAUSA, e ela é a mesma das três queixas:** eu tratei "tela para quem é de
fora" como **tela nova**, e inventei paleta, estrutura e formato. Nada disso
precisava existir — o ERP já tem os três. A regra "um cadastro, uma porta" tem
uma irmã que não estava escrita e agora está: **tela nova não inventa aparência;
veste a do sistema.**

| O que eu tinha feito | O que vale |
|---|---|
| paleta própria (verde `#0f766e`) | **`erp.css`**, com o azul da casa. A paleta vem de graça |
| um rolo com o mês inteiro, um dia embaixo do outro | **`.corpo` + `.filtros` + `.principal`**, a mesma estrutura do ERP: a esquerda lista os dias, a direita mostra UM |
| um resumo do dia | **o dia inteiro**: tempo, horário, efetivo, equipe por função, relato, ocorrências, histórico, equipamentos e se a fiscalização esteve |
| sem fotos | **fotos na tela**, e clicar abre grande |
| sem impressão | **"Imprimir / salvar em PDF"**, abrindo a MESMA folha que a obra imprime |
| "Guardar a observação" | **"Registrar observação"** — o mesmo rótulo de dentro do diário |

**A folha impressa é a mesma, e isso é decisão, não preguiça:** `/erp/fiscal/
<token>/papel` chama o mesmo `relatorio` e o mesmo modelo do contrato da obra.
Desenhar uma segunda folha "do fiscal" criaria dois documentos com o mesmo
nome, e no dia em que divergissem ninguém saberia qual vale. Ela respeita prazo
e revogação como as outras portas — link revogado responde 403.

**O que continua sem `erp_base.html`**, e continua de propósito: quem abre é de
outro órgão. O menu de 38 telas, o assistente e a barra do ERP não são dele. As
duas regras que o base dava (`.desc` e `.cartao h3`) moram na própria tela — são
duas linhas; puxar o base inteiro traria o ERP para dentro da porta estreita.

⚠️ **DUAS ARMADILHAS ACHADAS OLHANDO, que teste nenhum pegaria:**

1. **`url_for('static', …)` dá 404** — a folha de estilo mora no blueprint do
   ERP, então é `url_for('erp.static', …)`. A tela abria sem estilo nenhum.
2. **A classe `.vazio` já existe no `erp.css`** e é o ESTADO VAZIO de uma tela
   inteira: centralizado, com 40 px de altura. Usada como "campo sem valor",
   esticou a célula do efetivo para **140 px** com um tracinho no meio. Medido
   no navegador, não adivinhado. Renomeada para `.sem-valor`.

**A lista traz os dias LANÇADOS** (as palavras dele: *"os dias lançados"*) — o
mesmo recorte do papel. Cada dia tem uma marca: azul escrito, verde fechado
pela obra, âmbar você já registrou.

**Travado em `tests/test_diario_link_da_fiscalizacao_banco.py`** (21 casos, mais
5 novos nesta leva). **Exercitada no navegador de ponta a ponta:** abrir, trocar
de dia, ver as três fotos, ampliar uma, registrar a observação e ver a marca do
dia virar âmbar na lista.

### 01/12/2026 — O link do diário para a fiscalização

**O pedido dele:** *"A gente precisa disponibilizar para fiscalização o acesso
ao diário para eles visualizarem o diário e poderem adicionar os comentários
da fiscalização (…) um link específico para aquele diário, para aquele período
daquela obra (…) aquele link ele teria um prazo de validade."*

**A escolha entre link e conta, e ela foi dele:** *"Era interessante eu acho
que só o link mesmo com prazo. Gerar link do diário com prazo. Acabou (…)
Vamos só com link; mais código, mais coisa, fica muita coisa. Eu quero uma
coisa realmente simples (…) expira em, por padrão, 15 dias da geração do
link."*

#### Por que link e não conta

O fiscal é de outro órgão e rotaciona. Conta significa criar, senha esquecida
e remover quando ele sai — a BWS viraria o suporte de informática da
prefeitura. E conta entra no ERP; o link abre **uma obra, um período, ler e
comentar**.

**O padrão já existia na casa:** a assinatura do contrato de empreita
(27/11/2026) manda link para o empreiteiro, que é de fora e não tem login.
Daí vieram o token aleatório, o resumo SHA-256 no lugar do token e o teto por
endereço de internet. O que NÃO veio foi o código de 6 dígitos — ver abaixo.

#### O que o link faz, e a porta é estreita de propósito

| Quem tem o link | |
|---|---|
| **lê** | o diário dos dias daquele período, daquela obra, com as fotos |
| **escreve** | a observação da fiscalização de cada um desses dias |
| **não alcança** | mais nada do ERP |

A conferência é no `core/diario_fiscal.py`, **nunca na tela**: campo escondido
se mostra com o navegador. Há teste batendo na rota pública com `relato`,
`sem_expediente` e `tempo_manha` no corpo — e o diário da obra não muda.

**Diário FECHADO continua aceitando a observação**, a pedido dele: *"a gente
fecha para a empresa, mas a fiscalização poder ainda colocar essa
informação."* O fechamento é da obra sobre o relato da obra; a fiscalização
costuma visitar depois. A função `observar_como_fiscalizacao` já era assim
desde que nasceu — o link só a alcançou.

#### ⚠️ O QUE O LINK NÃO PROVA, e ele decidiu sabendo

**Sem código de confirmação, quem abre é quem tem o endereço** — e endereço se
repassa num grupo de WhatsApp. Eu propus o código de 6 dígitos (o mesmo da
assinatura do contrato) e ele recusou, com razão de uso: *"o máximo que ele vai
colocar é uma informação da fiscalização"*.

**O que segura, no lugar disso, é a atribuição vir de FORA:**

1. o link nasce **nominal** — quem gera diz para QUEM está gerando (campo
   obrigatório, e a tela explica por quê);
2. a observação é gravada com esse nome, não com "fiscalização";
3. ficam registrados quem gerou, quando, quantas aberturas, a última e o
   endereço de internet de cada acesso.

**O caminho de volta está desenhado:** ligar o código de 6 dígitos é
acrescentar duas rotas e reusar o módulo da assinatura — nada do que está aqui
precisaria ser refeito. Fica anotado para o dia em que um órgão exigir.

#### Os números e os limites

| | |
|---|---|
| Prazo padrão | **15 dias** da geração (pedido dele) |
| Prazo máximo | 180 dias — link que vale um ano não é link, é conta sem senha |
| Período por link | 92 dias, o mesmo teto do diário impresso |
| Custo de abrir | uma consulta para achar o link + as do período. **Zero** ida à internet, **zero** leitura de planilha |

**O token não fica guardado** — só o resumo SHA-256. Quem tiver o banco não
tem os links, e quem perder o link gera outro (mais barato que poder
recuperá-lo). A tela diz isso ao mostrar o link, porque ele aparece uma vez só.

#### Onde está

| | |
|---|---|
| migração | `134_link_do_diario_para_a_fiscalizacao.sql` — tabela `diario_links` |
| regra | `core/diario_fiscal.py` |
| rotas de dentro | gerar e listar (`/erp/api/diario/<obra>/links`), revogar — exigem `lancar_diario` **e** a obra no escopo: quem só OLHA o diário não distribui acesso a ele |
| rotas de fora | `/erp/fiscal/<token>` e duas de apoio, públicas com o motivo escrito |
| tela do fiscal | `erp_diario_fiscal.html` — **sem `erp_base.html` e sem `erp.css`**, de propósito: quem abre é de outro órgão, e o menu de 38 telas não é dele |
| tela de dentro | botão "Link para a fiscalização" na coluna do diário, ao lado do Imprimir — é a mesma decisão: o que eu faço com o diário deste período |

**Travado em `tests/test_diario_link_da_fiscalizacao_banco.py`** (14 casos).

#### O que ficou de fora, para não parecer pronto

1. **Não existe aceite da fiscalização.** O sistema guarda a observação dela,
   não uma concordância com o diário. Aceite é assinatura, e o caminho para
   isso existe (o da assinatura do contrato) — não foi pedido.
2. **O link não é enviado pelo sistema.** Ele é copiado da tela e mandado por
   quem gerou, por WhatsApp ou e-mail. Mandar sozinho exigiria cadastrar
   telefone e e-mail do fiscal, e ele não pediu isso.
3. ~~A lista de links tem rota mas ainda não tem tela.~~ **FEITA no mesmo dia,
   a pedido dele.** Ver abaixo.

#### A tela de ver e revogar (01/12/2026, no mesmo dia)

⚑ **UMA PORTA SÓ**, e isso é regra da casa desde 17/09/2026: o botão "Link
para a fiscalização" **não abre o formulário de gerar** — abre o ESTADO DOS
LINKS daquela obra, e o "gerar um link novo" fica dentro. Dois botões lado a
lado obrigariam a pessoa a escolher um caminho antes de saber a diferença
entre eles, que foi exatamente a queixa dele sobre o cadastro de empresa.

E há um motivo de uso além da regra: **antes de gerar o terceiro link para o
mesmo fiscal, é bom ver que os outros dois já existem.**

A lista traz, por link: para quem (e o órgão), o período, a situação com a
data, quantas **aberturas** e quando foi a última. **Revogado e vencido ficam
na lista** de propósito — sumir com eles apagaria o registro de quem teve
acesso a quê, que é metade do valor de guardar isto.

Revogar pede confirmação e **não tem volta**, e a janela diz isso: quem
revogou por engano gera outro link; o que não dá é ressuscitar um endereço que
já foi cancelado.

⚠️ **UM DEFEITO ACHADO OLHANDO A TELA PRONTA, e ele é do tipo que teste não
pega:** o link revogado mostrava *"venceu em 16/12/2026"* — uma data no
**futuro**. A tela usava o prazo para os dois casos, e revogado não venceu:
foi cancelado. São duas datas diferentes e contam histórias diferentes. O
servidor passou a devolver `revogado_em` e a tela escolhe qual mostrar.

**Exercitada no navegador de verdade**, do login ao fim: abrir a lista com os
três estados, clicar em revogar, confirmar, e ver a linha virar "revogado ·
cancelado em 01/12/2026" com o botão sumindo.

### 30/11/2026 (3) — Três achados dele na tela do diário, numa tacada

Tudo encontrado pelo dono usando o sistema, e os três têm a mesma assinatura:
**a tela oferecia o que o servidor depois recusava**, ou mostrava o que não
devia.

#### a) A folha de fotos saía esticada na tela

Ele: *"a página com fotos ficou completamente esticada. Ela não respeitou uma
página normal (…) ficou só as fotos esticadas, ocupando a tela toda de uma
ponta a outra."*

A causa, medida com navegador de verdade: o bloco `@media screen` do
`erp_diario_papel.html` desenhava a **página branca de A4 só para `.folha`**, e
o anexo fotográfico usa `.anexo-foto`. Medido antes: folha **794 px**, fundo
branco, centralizada; anexo **1172 px**, fundo transparente, colado na borda.
Depois: as duas idênticas.

⚑ **SÓ A TELA ESTAVA ERRADA.** Na impressão o anexo sempre respeitou a página
(`@page A4 portrait` mais `page-break-before`) — o PDF saía certo enquanto a
tela mentia. Isso NÃO torna o defeito pequeno: é pela tela que alguém decide se
pode mandar o documento, e tela que parece quebrada é documento não enviado.

As duas classes agora compartilham a regra, para folha nova nascer com página.

#### b) Tempo passou a ser exigido junto com o relato

Ele: *"o tempo, eu acho que deveria ser obrigatório para gravar, o tempo e o
relato (…) sem eles não grava."* Tem razão de sobra no RDO: **o tempo é o que
sustenta pleito de prazo por chuva**. Diário sem tempo não serve para a única
coisa que ninguém consegue provar depois.

A exceção é a mesma do relato: **dia sem expediente** não tem tempo a informar.
E a conferência olha o que JÁ ESTÁ GRAVADO, não só o que veio no pedido — sem
isso, corrigir uma vírgula exigiria redigitar o dia.

Na tela, **asterisco vermelho** nos três campos e uma legenda ao lado do
Gravar. O asterisco é o aviso ANTES do erro: sem ele a pessoa escreve tudo,
aperta Gravar e só então descobre o que faltava. A marca (`.exigido`) foi para
o `erp.css`, não para a tela do diário — formato de campo é do estilo comum.

⚠️ **O QUE ISSO CUSTA, dito para ninguém se assustar:** diário ANTIGO importado
da planilha sem tempo só volta a ser gravável preenchendo o tempo. Nada se
perde — a regra vale na gravação, não no que está guardado —, mas quem for
corrigir um antigo vai ter de dizer o tempo. **E o tamanho disso foi medido
sem querer: 76 chamadas da suíte gravavam diário sem tempo.** Era o normal.

#### c) "Fechar o dia" aparecia num dia que ninguém escreveu

Ele: *"uma pessoa estava tentando fechar o dia de um diário que não tinha sido
feita a gravação inicial (…) o botão fechar o dia não era nem para aparecer.
Porque senão dá esse conflito."*

⚑ **E a causa é uma funcionalidade dele mesmo.** A tela pedia só que o dia
EXISTISSE (`DIA.existe`) — e desde 26/11/2026 a **FOTO cria o dia**, de
propósito, para quem fotografa na obra antes de escrever (`comecar_o_dia`).
Então: anexa foto → o dia existe → o botão aparece → fechar bate na recusa do
servidor ("não dá para fechar um dia sem relato"). O servidor estava certo; a
tela é que oferecia o que não dava.

Agora a tela faz a mesma conta do servidor: dia sem expediente fecha; com
expediente, precisa de relato.

#### E uma bomba-relógio desarmada de passagem

`test_o_quadro_nao_cobra_diario_fora_do_prazo_da_obra` quebrava **todo dia 1º e
2 de cada mês**: ele cria uma obra que "começou há dois dias" e exigia uma
célula "fora" no quadro — mas nos dias 1 e 2 esse início cai no mês ANTERIOR, e
aí todo dia do mês está dentro do prazo. Provado pré-existente rodando contra a
`main` publicada. É a quarta bomba de calendário encontrada nesta base.

**Travado em `tests/test_diario_exigencias_banco.py`** (9 casos), que inclui o
caminho da foto reproduzido pela raiz. Toda a bateria do diário: **461 testes,
zero falhas**.

### 30/11/2026 — (achado pelo dono) O diário oferecia obras que ele mesmo recusava

**O que ele viu:** uma pessoa com perfil de diário de obra não conseguia
imprimir o diário; ele testou como administrador e funcionava. O recado que
apareceu: **"Obra não encontrada"**.

**NÃO ERA PERMISSÃO**, e isso foi medido antes de mexer em nada: com um perfil
que só tem a seção "Diário de obra", a folha de impressão responde
**exatamente igual** à tela do dia, em todas as combinações testadas (seção em
LER e em EDITAR, com e sem a caixa "entra pelo portal", com e sem obra
marcada). Perfil nenhum abre uma e fecha a outra.

**Era ESCOPO DE OBRA, e o diário tinha QUATRO portas largas** — a que ele
tropeçou e três que foram achadas varrendo as outras:

1. **A caixa de escolher obra oferecia o que o diário recusava.** A lista vem
   de `/erp/api/obras`, que é larga **de propósito** desde 11/09/2026: ela
   alimenta cinco telas e em quatro delas serve para escolher onde ARQUIVAR
   documento — fechá-la deixaria o lançador sem conseguir arquivar nada. Mas
   abrir o dia e imprimir exigem outra coisa: as obras marcadas no cadastro da
   pessoa. Medido num caso real: a caixa oferecia **2 obras e o diário aceitava
   0**. A pessoa escolhia, clicava, e levava "Obra não encontrada" — que não
   explica nada a quem está na frente da tela.

2. **O quadro do mês e as pendências mostravam a empresa inteira** — e isto
   é brecha, não incômodo. Os dois usavam `obras_do_usuario`, que devolve
   `None` (= "sem filtro de obra") para quem o cadastro marca como "só o que
   eu lancei". Resultado: essa pessoa via o estado do diário, e a cobrança de
   diário atrasado, de **todas as obras da BWS**. O docstring do quadro até
   dizia "⚑ RESPEITA O ESCOPO" — e não respeitava.

3. **A BUSCA POR TEXTO, e esta é a pior das quatro.** Mesmo defeito, só que
   esta rota não devolve o ESTADO do dia: devolve o que foi **ESCRITO**.
   Procurar por "acidente", "atraso", "embargo" ou pelo nome de um fiscal
   varria o relato, as ocorrências, o histórico e a observação da fiscalização
   de todas as obras da empresa. Ninguém reclamou porque ninguém sabia que
   dava.

**A causa de fundo é a mesma de duas outras vezes:** diário é registro **sem
autor** (quem escreve o dia não é dono do dia), então autoria não serve de
recorte e o único possível é a obra. É a armadilha das Locações (11/09/2026) e
do detalhe da obra (27/11/2026), no terceiro lugar.

**O conserto, em três pontas:**

| Onde | O que mudou |
|---|---|
| `routes.py` › `api_diario_quadro` | `obras_do_usuario` → `obras_de_registro_sem_autor` |
| `routes.py` › `api_diario_pendencias` | o mesmo |
| `routes.py` › `api_diario_procurar` | o mesmo — a busca por texto |
| `routes.py` › `api_listar_obras` | passou a dizer, por obra, `no_meu_alcance` — mesmo cálculo que os números já faziam, zero consulta nova. **A lista continua larga**: quem arquiva documento não perdeu nada |
| `erp_diario.html` | a caixa filtra por `no_meu_alcance`, e **lista vazia diz por quê**: "Nenhuma obra liberada para você — precisa marcar a sua obra no seu cadastro, em Configurações › Operadores" |

Antes, a caixa vazia não existia: a pessoa escolhia e o erro vinha depois.

**Travado em `tests/test_diario_so_as_obras_da_pessoa_banco.py`** (11 casos,
banco de verdade). Rodado contra o código publicado: **4 dos 11 falham** — as
quatro portas acima. Os outros 7 passam nos dois, que é a prova de que o
perfil nunca foi o problema.

⚠️ **Uma porta larga FICOU larga, de propósito:** `/erp/api/arquivo/donos`, a
lista de onde se escolhe onde ARQUIVAR documento. Ela devolve só código e nome
da obra — a identificação, que é a parte deliberadamente aberta desde
11/09/2026 —, e fechá-la deixaria quem arquiva sem conseguir arquivar. Foi
conferida e deixada como está.

⚠️ **O QUE ISTO NÃO CONSERTA, e é o que destrava a pessoa dele hoje:** se a
obra não está marcada no cadastro do operador, ele continua sem alcançar o
diário — só que agora a tela diz isso em vez de dar erro. Marcar é em
**Configurações › Operadores › a pessoa › obras** (ou marcar "enxerga: tudo das
obras designadas"). O sistema não pode adivinhar de quem é qual obra.

### 30/11/2026 (2) — "Material recebido" nunca mostrou nada, por uma palavra

Achado de passagem no teste acima, consertado no mesmo dia com o "pode" dele.

Em `core/diario.py` (`material_recebido`) a consulta pedia `insumos.nome`, e a
coluna é `insumos.descricao` — **nunca existiu coluna `nome` nessa tabela**. O
erro era engolido por `_consulta_opcional`, então o bloco **"Material
recebido" saía vazio todo dia, em toda obra**, desde que existe. **Sem erro
nenhum na tela.**

⚑ **E A FOLHA IMPRESSA MOSTRA SIM — nos TRÊS modelos.** Fica escrito com
ênfase porque eu errei isto duas vezes no mesmo dia, e a segunda vez foi pior
que a primeira: ao responder a pergunta dele *"precisarei fazer algo em
relação aos diários?"*, procurei "material" **só no `erp_diario_papel.html`**
(a moldura), não achei, e disse a ele que a folha não tinha o quadro. Os três
modelos vivem em arquivos **incluídos** — `_bws`, `_orgao` e `_completo` — e
**os três têm o quadro**. A afirmação original estava certa; a "correção",
errada. Corrigido aqui no mesmo dia.

⚠️ **A CONSEQUÊNCIA, que é o que o dono precisava saber:** reimprimir o diário
de um dia passado em que houve entrega lançada em Suprimentos passa a sair com
um quadro **"Material recebido"** que a via já assinada pela fiscalização não
tem. A folha de hoje em diante é a certa — é a via antiga que estava
incompleta. Se isso for problema com algum órgão, é decisão dele; o sistema
não guarda cópia do que foi impresso, a folha é sempre montada na hora.

**A LIÇÃO, e ela vale para qualquer tela com modelos incluídos:** ler o
modelo não prova o que sai na folha. **Montar o dado e imprimir, prova.** É o
que faz `tests/test_diario_material_na_folha_banco.py`: monta a corrente
inteira de Suprimentos (insumo, fornecedor, solicitação, item, pedido
autorizado, recebimento com nota) e exige o item nas três folhas.

⚑ **O QUE ESCONDEU O DEFEITO ERA UMA PROTEÇÃO CERTA, e é essa a parte que
interessa para o futuro.** `_consulta_opcional` engole a falha de propósito:
o diário lê de Suprimentos e do ponto, e esses podem não ter sido usados neste
banco — derrubar a tela do diário porque Suprimentos está vazio seria pior.
Só que ela não distinguia dois casos que não têm nada a ver um com o outro:

| A consulta falhou porque | É |
|---|---|
| a tabela ou o schema não existe | o caso que a proteção cobre. Segue engolido, e está certo |
| nome de coluna errado, função inexistente, erro de sintaxe | **defeito de código** — entrega um bloco que nunca mostra nada e não avisa ninguém |

**Travado em `tests/test_diario_consultas_opcionais_banco.py`**, que abre um
dia de diário e exige que NENHUMA consulta protegida tenha falhado por coluna
inexistente. Tabela ausente continua tolerada. Contra o código publicado, os
dois casos falham.

⚠️ **Vale para quem escrever consulta protegida daqui em diante**, no diário ou
em qualquer outro lugar: proteção contra "o módulo vizinho não foi usado" não
pode virar proteção contra erro de digitação. Se o `except` é largo, alguém
precisa conferir que a consulta está certa — e esse alguém é um teste.

### 26/11/2026 (2) — No celular, o diário abre com os filtros à mostra

Ele tinha deixado a dúvida em aberto de manhã (*"na hora que abre, ele abre no
quadro do mês. Aí eu tenho que clicar em filtros para poder pesquisar para o
específico (…) eu não sei se essa seria a melhor tela"*) e decidiu à tarde:

> *"Quando abrir no celular, eu acho melhor o quadro do filtro."*

**O que mudou:** no telefone (até 720 px), a tela abre com a **gaveta de
filtros aberta** — e a primeira coisa à mão é *"Qual obra"*. Quem abre o diário
no celular quase sempre vem fazer **um dia de uma obra**, não olhar o panorama;
com a gaveta fechada, chegar na obra custava um toque escondido atrás de um
botão flutuante.

**O quadro do mês NÃO saiu de baixo.** Ele continua sendo a tela; a gaveta é uma
camada por cima, e tocar fora dela fecha e revela o panorama. **Trocar a porta
de entrada seria decisão maior, e ele não pediu isso** — ele pediu o filtro à
mão, não o quadro fora do caminho.

**Duas condições, e as duas têm teste:** só no celular (no computador a coluna
de filtros já está sempre à vista — a gaveta nem existe acima de 720 px) e só
quando **nenhuma obra está escolhida** (quem chegou com obra já sabia aonde ia).

**Decisão minha, dita para ele poder derrubar:** o campo *"Qual obra"* **não
recebe o cursor sozinho**. Receber abriria o teclado do celular por cima de
tudo, toda vez que a tela abre — inclusive para quem só queria olhar o quadro.
Se ele preferir o teclado já aberto, é uma linha.

**Arquivo mexido:** `templates/erp_diario.html`. A gaveta em si é do
`erp_base.html` e **não foi tocada** — a tela só liga a classe que já existe.
Sem migração.

---

### 26/11/2026 — A foto abre o dia; o quadro cabe no celular; a obra se clica

**Três coisas que ele viu usando, no telefone**, e as três viraram conserto:

> *"Eu não consigo adicionar uma foto. (…) Por que eu não adiciono a foto e
> automaticamente aquela foto já grava? (…) Se a pessoa quiser colocar uma foto
> na hora, no dia, e alimentar imediatamente, ela vai abrir o dia, adicionar a
> foto. E depois vai fazer o relato, concluir o diário. E da forma que tá, não
> tá assim."*
>
> *"Na hora que abre, ele abre no quadro do mês (…) não é boa a visualização no
> mês. Aliás, no celular. A tela ficou um pouquinho maior do que deveria."*
>
> *"A gente deveria poder clicar na obra do quadro do mês e já ir para a obra.
> Que tal? A gente já vai para o mês mais recente daquela obra. Facilita."*

#### 1. A FOTO ABRE O DIA — e o dia nasce **começado**

Anexar foto num dia sem diário era **recusado** ("grave o diário primeiro").
Ele está certo: quem está na obra **fotografa primeiro e escreve depois**.
Exigir o relato antes da foto obriga a pessoa a inventar um texto só para poder
guardar a imagem — ou a guardar a foto no celular e esquecer.

⚠️ **E AQUI ESTAVA O PERIGO, que não era óbvio:** se a foto criasse um diário
vazio, o dia deixaria de ser cobrado. O quadro mostraria preenchido, a
pendência sumiria, e **ninguém teria escrito o relato**. É exatamente o buraco
que a regra "dia com expediente precisa de relato" existe para tapar.

**A saída foi um estado novo, "COMEÇADO"** (`diario.estado_do_dia`): o dia
existe, aparece em **âmbar** no quadro e no calendário, e **continua contando**
como dia devendo diário — no quadro, no calendário e nas pendências por obra.
A foto adianta o trabalho; não o conclui. Escrever o relato é que fecha.

- Quem cria o dia assim é só o **anexar** (`diario_fotos._diario(comecar=True)`).
  Legendar e tirar foto continuam exigindo o dia — não se legenda o que não
  existe, e criar um dia para remover uma foto inexistente seria absurdo.
- **A recusa vem antes de criar:** arquivo vazio ou que não é imagem é barrado
  primeiro. Senão, um envio recusado deixaria um diário vazio para trás — que
  passaria a ser cobrado.
- O **Gravar continua exigindo relato**. `comecar_o_dia` não é atalho para o
  `salvar`: lá a pessoa diz "terminei", aqui diz "comecei".

#### 2. O QUADRO DO MÊS CABE NO CELULAR

A conta explica o que ele sentiu: a coluna da obra pedia 150–190 px e cada dia,
22 px. Um mês de 31 dias dava **~680 px numa tela de 368 px úteis** — apareciam
**7 dias**, e o resto só rolando uma faixa estreita. Quem abria no telefone via
a primeira semana e achava que era isso.

Agora, abaixo de 640 px: a coluna da obra mostra só o **código** (o nome
inteiro fica no toque e no `title`), o número de dias em falta por obra sai da
linha (ele já está somado no alto do cartão) e o dia vira uma barrinha de 8 px.
**O mês inteiro cabe.** Conferido no navegador a 400 px: 30 de 30 dias à vista.

#### 3. O NOME DA OBRA ABRE A OBRA

Clicar num quadradinho já levava ao DIA. Faltava o caminho de quem quer a
**obra**: agora o nome é botão e leva ao mês do **último diário** dela
(`ultimo_diario`, uma consulta a mais para o quadro inteiro — não uma por
obra). Obra sem diário nenhum fica no mês que está à vista.

No celular, esse botão é o alvo grande da linha: os quadradinhos de um mês
inteiro cabem, mas são finos demais para o dedo. A pessoa toca na obra e cai no
calendário, onde os dias têm tamanho de dedo.

⚠️ **Um defeito nasceu aqui e só apareceu no navegador:** o botão herdava o
espaçamento do `.link-btn`, ficava mais alto que a linha de 18 px do celular e
**transbordava por cima da linha de baixo** — a obra de cima ficava impossível
de clicar, porque o botão da obra seguinte recebia o toque. Pego dirigindo a
tela, não pelos testes.

#### O que ficou de fora, e por quê

Ele também perguntou: *"na hora que abre, ele abre no quadro do mês (…) eu não
sei se essa seria a melhor tela (…) aí eu tenho que clicar em filtros para
poder pesquisar para o específico."* **Não mexi na tela de abertura** — é
decisão dele qual deve ser, e trocar a porta de entrada do diário por conta
própria seria grande demais para uma dúvida em voz alta. Está perguntado na
resposta.

**Arquivos mexidos:** `core/diario.py`, `core/diario_fotos.py`,
`templates/erp_diario.html` e `static/erp.css` (**folha compartilhada** — as
regras novas são todas dentro de `.quadro-mes` e `.cal-dia`, mas quem mexer no
CSS em outro chat precisa saber). **Sem migração de banco.**

---

### 24/11/2026 — A foto do diário sabe onde foi tirada; e o clima saiu da gaveta

**Ele, cobrando o que tinha sido prometido e não feito:**

> *"Você disse que ia trazer baseado no registro do tempo, né? (…) E eu não vi
> em canto nenhum no diário. Isso aqui ficou feito?"*

Não tinha ficado. A coluna `clima_medido` nasceu na migração 092 em
08/11/2026, com a decisão dele (*"a chuva da estação meteorológica entra — eu
acho que é interessante sim colocar"*), e o próprio `HISTORICO.md` registrava:
*"falta ligar o serviço, que é dependência nova e ainda não entrou."* Ficou
**dezesseis dias** só como lugar vazio. Agora foi ligado.

#### ⚠️ O DEFEITO DE BASE DAS FOTOS, que ninguém tinha visto

Para caber no PDF, a foto era reduzida e **regravada** — e regravar **apaga o
EXIF**, que é onde o celular grava a hora e o GPS. Ou seja: **a informação
chegava e era destruída no envio**, desde 14/11. Não era "falta fazer": era
coisa sendo jogada fora todo dia.

**O conserto é a ORDEM**, e é o que o teste `test_o_local_sobrevive_ao_envio`
guarda: **ler → carimbar → guardar**. Invertida, a leitura acontece depois da
recompressão e não acha nada.

#### Os cinco itens que ele mandou fazer

1. **Ler o que a foto traz dentro** (hora e GPS), antes de qualquer redução.
2. **Pedir a posição ao aparelho** no envio, como REFORÇO.
3. **Mostrar o local na legenda**, na tela e no papel.
4. **Carimbar na imagem.**
5. **Ligar o clima** pela coordenada da obra.

#### ⚑ A FOTO SEMPRE GANHA DO APARELHO, e é a decisão mais importante daqui

O local honesto é **onde a foto foi tirada**, que está gravado dentro dela —
não onde está quem envia. Foto da galeria mandada três dias depois tem o local
certo dentro; a posição do celular naquele instante seria a do escritório.

Por isso a procedência viaja junto e aparece escrita:

- **"local gravado pela câmera"** (EXIF) — prova onde a foto foi tirada;
- **"local informado pelo aparelho no envio"** — prova onde estava quem
  enviou, que é outra coisa;
- **sem local** — e aí **não se carimba**.

⚠️ **Carimbo em foto sem local seria o sistema AFIRMANDO o que não sabe**, num
papel que a fiscalização assina. Foto sem localização entra igual, sem
carimbo, e a tela diz por quê.

#### O carimbo: véu, não tarja

A primeira maquete foi uma tarja preta embaixo. Ele corrigiu:

> *"O carimbo ele fica sobre a foto, mas ele não apaga os dados da foto. Ele
> fica como se fosse uma… não é uma marca d'água, porque a marca d'água
> normalmente ela é meio transparente, mas é como se fosse uma marca d'água
> viva sobre a imagem. Pelo menos é assim que as pessoas têm feito aqui
> quando eles tiram uma foto."*

Então: véu escuro de pouca opacidade e texto cheio com contorno por cima. O
que estava na foto continua visível. **O teste `test_o_carimbo_nao_apaga_a_foto`
prova isso objetivamente**: conta as cores na faixa do carimbo — tarja sólida
teria uma só.

#### O clima

Open-Meteo: gratuito, **sem cadastro nem chave** (chave seria mais um segredo
para guardar e renovar, contra a regra da casa). **Não é dependência nova de
código** — usa o `requests`, que já existe. ⚠️ **É host novo de saída**:
`archive-api.open-meteo.com`.

- **uma consulta por obra e por dia, UMA VEZ NA VIDA** — medido, fica
  guardado e não se pergunta de novo;
- **não mede o futuro** (previsão não é prova) nem **obra sem coordenada**
  (chutar pelo município poria a medição a quilômetros do canteiro);
- **não substitui o tempo informado pela obra** — são duas colunas, e quando
  divergem isso é informação, não erro;
- **nunca derruba a tela**: serviço fora do ar vira "não mediu".

⚑ **A coordenada da obra veio da C. Diários**, na importação publicada no
mesmo dia. A peça que faltava para o clima entrou por outro caminho.

**Na tela o clima agora se lê em português.** Antes a linha despejava o JSON
cru — e ninguém nunca viu, porque a coluna jamais foi preenchida.

**Migração 127.** Arquivo compartilhado mexido: `routes.py`.

---


### 24/11/2026 (fim do dia) — A planilha se lê ONLINE; download era trabalho à toa

**Ele, e é a terceira correção de rumo do mesmo dia:**

> *"Pra que eu vou fazer download de planilha se a planilha é online? Qual o
> sentido de eu ficar fazendo download para fazer importação? Por que tu não
> atualiza direto a planilha que está online?"*

**Razão nenhuma.** E o pior: **a emissão de NFS-e já lia ESTA MESMA planilha
ao vivo há meses** (`app/apps/emissaonf/cdiarios.py`), e a importação de
pessoas do DP também (`planilha_dp.carregar`, desde 16/11). Só esta pedia
arquivo. Terceiro lugar lendo a mesma planilha, e o único que obrigava
trabalho manual.

**Agora:** o botão "Conferir" lê a aba C. Diários direto do Google. Sem
baixar, sem subir. Uma leitura por importação — não uma por obra — com a
credencial que o monorepo já usa (`GOOGLE_CREDENTIALS_BASE64`), na cota
dividida com o painel, o Análise de SPs e a emissão de nota.

**O arquivo .xlsx ficou**, dobrado atrás de *"Google fora do ar? Mandar o
arquivo à mão"*, e a tela diz para que serve. Não é gosto: sem ele, uma pane
no Google ou uma credencial vencida deixariam o cadastro das obras sem
nenhum caminho. Escolhido um arquivo, ele manda — quem abriu aquela gaveta
fez por um motivo.

**Duas decisões que valem mais que o código:**

1. **A RÉGUA É UMA SÓ.** Entender o cabeçalho, casar coluna, ler data, partir
   coordenada e traduzir a fase mora em `_entender()`, e as duas fontes
   passam por ela. Há teste provando que online e arquivo devolvem
   **exatamente** a mesma coisa — duas leituras divergiriam no primeiro
   ajuste e ninguém perceberia até um campo entrar errado.
2. **O ERRO VOLTA POR EXTENSO PARA A TELA.** É a lição de 17/11/2026, que já
   custou uma rodada dele (*"Meu, não tá funcionando. Você precisa me mostrar
   o que tá acontecendo"*): credencial faltando, planilha renomeada, aba
   trocada — tudo isso viraria "não aconteceu nada" se ficasse só no log.
   Verificado na tela, sem credencial: aparece a frase inteira dizendo que a
   `GOOGLE_CREDENTIALS_BASE64` não está definida.

**O id da planilha** fica em `PLANILHA_ID`, com a variável
`ERP_CDIARIOS_SHEET_ID` para trocar sem mexer no código. É a mesma planilha
que a emissão de NFS-e abre.

⚠️ **Conferir e gravar são duas leituras.** Lendo online, a planilha pode
mudar entre uma e outra — por isso gravar relê, e o relatório que volta é o
do que foi gravado de verdade, não o da conferência.

---

### 24/11/2026 (tarde) — A C. Diários passa a ser espelhada, e a aba estava errada

**⚠️ O DEFEITO DE RAIZ, e ele é maior que a fase:** a aba da planilha se chama
**"C. Diários"**. A leitura aqui só aceitava **"Centro de Custo"** e, não
achando, **caía na PRIMEIRA aba do arquivo** — que no arquivo inteiro baixado
do Google é `ClientesOmie`. A importação lia a planilha errada, não casava
obra nenhuma e devolvia "nenhuma obra encontrada" sem ninguém entender por
quê. **É isto que deixou o cadastro das obras pela metade.**

A emissão de NFS-e lê a MESMA planilha e já tolerava os dois nomes há meses
(`app/apps/emissaonf/worker.py`, `ABA_CDIARIOS`). Dois lugares lendo a mesma
planilha com régua diferente, e o errado era o novo.

**Agora RECUSA em vez de adivinhar:** não achando a aba, a leitura para e diz
quais abas viu. Cair na primeira é ler a planilha errada calado.

#### O que a planilha tem e o ERP ignorava

Conferido na planilha de verdade (183 obras, 40 colunas, lida em 24/11/2026).
**Cinco campos estavam escritos no código como "nenhuma planilha traz"** —
responsável técnico, ART, ordem de serviço, início e término. Essa frase vinha
da planilha de DIÁRIOS (a de 1.427 linhas), onde vêm vazios mesmo, e nunca
tinha sido conferida contra a C. Diários. **São justamente os que fazem o
quadro de prazo do diário aparecer.**

Passaram a entrar: **fase**, endereço da obra, início, término, ordem de
serviço, responsável técnico, fiscalização, início e fim de vigência, ART,
órgão resumido, data base de reajuste e coordenadas. Sobraram só **CREA** e
**data da ordem de serviço** como digitados no cadastro.

#### A fase: os oito valores, contados

`Status da Obra` (coluna V), preenchida em 183 de 183:

| Na planilha | No ERP | Obras |
|---|---|---|
| Em Execução | EM_EXECUCAO | 80 |
| Concluída | CONCLUIDA | 50 |
| Acervo Técnico | ACERVO_TECNICO | 31 |
| Concluída com Dívida | CONCLUIDA_COM_DIVIDA | 14 |
| Distratada | DISTRATADA | 3 |
| Criação Centros | CRIACAO | 3 |
| Aguardando O.S | AGUARDANDO_OS | 1 |
| Especial | CONCLUIDA | 1 |

**"Especial" vira Concluída** — decisão dele no mesmo dia, depois de ver a
pergunta na tela: *"Especial tratar como obra Concluída tb, que não aparece
mais diário."* É 1 obra, e o que ele quer é que ela saia do diário.

⚠️ **A trava continua de pé para valor NOVO**: status que ninguém mapeou não
vira fase nenhuma — a obra fica com a que tem e o relatório pede a tradução.
Chutar mexeria no que aparece no diário.

⚑ **O histórico de fase guarda o texto da planilha** ("C. Diários: Especial").
Seis meses depois, *"por que esta obra está Concluída?"* se responde abrindo
o histórico dela.

⚠️ **Três fases do ERP nunca vêm daqui**: Paralisada, Recebimento provisório e
Recebimento definitivo não existem na planilha. Quem usar essas marca na mão.

⚑ **98 das 183 obras estão em fase de conclusão** (concluída, com dívida,
acervo técnico, distratada). É o que o filtro do diário de 19/11 vai esconder
assim que isto rodar.

#### Espelhar virou o padrão

> *"Os dados reais e atualizados estão lá (…) qualquer outro dado ele deve ser
> atualizado para o ERP, porque de repente tem alguma coisa que a gente mudou,
> porque estava mal escrito, porque precisou alterar o endereço (…) lá o
> trabalho manual já foi feito lá. Eu quero só replicar ele pro ERP. Porque
> senão o ERP vai nascer desatualizado."*

A caixinha "trocar o que já está preenchido" **nasce marcada** e se chama
**"Espelhar a planilha"**. Era o contrário: a regra 2 deste importador dizia
que o ERP vence a planilha, escrita quando se supunha que o ERP já era a
fonte. **O código da obra nunca é trocado** — é por ele que a obra é achada.

⚠️ **Isto se inverte quando o Pipefy sair.** O ERP passa a ser a fonte e esta
importação deixa de existir. É ferramenta de transição, com data para morrer.

#### Três decisões de implementação

1. **A FASE NÃO É UM UPDATE SOLTO.** Passa por `obras.mudar_fase`, que guarda
   histórico, trilha de auditoria e as datas de conclusão e recebimento.
   Escrita junto dos outros campos, perderia tudo isso em 183 obras de uma vez.
2. **Fase que já está certa não vira registro.** Rodar a sincronização duas
   vezes não pode encher o histórico de fase de toda obra com uma mudança que
   não houve.
3. **A fase tem bloco próprio no relatório**, com o rótulo em português. É ela
   que decide o que aparece no diário; misturada numa lista de campos, "179
   obras mudam de fase" passaria sem ninguém ver.

**Respondido por ele no mesmo dia:** "Especial" é Concluída.

---

### 24/11/2026 — A fase nunca veio nas importações; o caminho é sincronizar

**Ele, e a pergunta é o diagnóstico:** *"quando importei as obras pro sistema,
o sistema não copiou as informações de fase, e estão todas desatualizadas.
Essa importação deve ter sido da planilha C. Diários, como fazer pra
atualizar?"*

**Conferido: nenhuma das duas importações de obra traz fase.**

- o CSV de obras (`core/importadores/planilhas.py`) lê
  `codigo, nome, cno, municipio, uf, codigo_omie_depto` — e só;
- a C. Diários (`core/importadores/obras_cdiarios.py`) traz contrato, objeto,
  município, UF, CNO, cliente, CNPJ, valor, ISS e tributação. **A coluna da
  fase existe na planilha e o importador nunca olhou para ela.**

Toda obra nasceu no **padrão da coluna no banco, `CRIACAO`** — "Criação /
cadastro" — e lá ficou.

⚠️ **Isso também explica por que o filtro de 19/11 não escondeu nada:**
CRIACAO é uma das quatro fases "em andamento". Enquanto as fases não forem
acertadas, o diário continua mostrando todas as obras — os dois assuntos são
o mesmo.

#### ⚠️ UMA TELA FOI FEITA E DESFEITA NO MESMO DIA — e o motivo fica escrito

A primeira entrega foi um botão "Acertar as fases" na tela de Obras, para
escolher a fase de cada obra na mão e gravar em lote. **Ele desfez, em duas
cobranças:**

> *"Eu havia feito apenas uma pergunta."*

> *"Eu acho que a tela que você fez é desnecessária. Quando eu falo em
> sincronizar, isso só vai acontecer enquanto o ERP não está definitivo, uma
> vez que ainda estamos atualizando via pipe."*

E depois, fechando o desenho:

> *"Não é o Pipefy que entrega. O Pipefy sincroniza com a planilha C.
> Diários, e lá temos todos os dados das obras atualizados. Inclusive as
> fases."*

**Os dois erros, para não repetir:**

1. **Pergunta não é pedido.** Ele perguntou "como fazer pra atualizar?" e
   recebeu uma funcionalidade. A resposta certa era a conta — "a fase está na
   planilha, o importador não a lê, dá para ler" — e esperar.
2. **Trabalho na mão quando existe fonte.** Oitenta caixinhas para escolher à
   mão um dado que já está atualizado numa planilha, automaticamente, é a
   ineficiência óbvia que ele cobra desde 17/11. A pergunta que faltou:
   *de onde esse dado vem hoje?*

**O que FICOU da tela desfeita, e é bom que tenha ficado:** `mudar_fase` saiu
do `routes.py` para `core/cadastros/obras.py`, com teste. Quem trouxer a fase
de fora chama a mesma função, e o histórico de fase, a trilha de auditoria e
as datas automáticas saem iguais venha de onde vier.

**Dois cuidados achados ali que valem para a sincronização**, e os testes
guardam os dois:

- **regravar a fase que já está lá não faz nada.** Sem isso, cada rodada da
  sincronização escreveria no histórico de fases de TODA obra uma mudança que
  não houve — e esse histórico é documento;
- **data de conclusão não se reescreve.** Só é preenchida quando está vazia.
  Obra que acabou ano passado não pode receber a data de hoje porque a
  sincronização passou por ela. É o estrago mais silencioso dessa área.

#### O desenho combinado (ainda não construído)

A fase passa a vir da **C. Diários**, pelo importador que já existe. É
**ferramenta de transição, com data para morrer**: ele foi explícito que a
sincronização vale *"enquanto o ERP não está definitivo"*, porque a equipe
ainda move card no Pipefy e o Pipefy alimenta a planilha. Quando o Pipefy
sair, a fase passa a viver no ERP e esta leitura é desligada.

⚠️ **A fase é a ÚNICA coisa em que a planilha ganha do ERP.** Para todo o
resto, o importador não sobrescreve o que já está preenchido (regra 2 do
`obras_cdiarios.py`). Para a fase é o contrário, de propósito — senão a
segunda rodada não faz nada.

**Pendente:** o nome exato da coluna e os valores que ela usa. O mapa entre o
que a planilha escreve e as dez fases do ERP é onde isto erra em silêncio, e
é informação que só ele tem. Perguntado em 24/11/2026.

---

### 19/11/2026 — O diário esconde obra em fase de conclusão (e não proíbe)

**O defeito, e ele é dos que passam despercebidos por meses:** o diário dizia,
na própria tela, que obra concluída não aparecia. **Era mentira pela metade.**
O filtro era só `status <> 'ENCERRADA'` e **a fase era ignorada** — e ninguém
encerra o cadastro de uma obra no mesmo dia em que ela acaba na prática. Então
obra marcada "Concluída", "Recebimento definitivo" ou "Distratada" continuava
no quadro do mês, acumulando dias vermelhos que ninguém ia preencher.

**O que ele pediu, com as palavras dele:**

> *"As fases iniciais da obra, que são as fases que tem sentido você lançar
> diário (…) criação/cadastro, aguardando a ordem de serviço, em execução, ou
> paralisada. Daí em diante, as demais fases são todas fases associadas à
> conclusão da obra. (…) Não tem sentido eu fazer diário de uma obra que está
> concluída, (…) concluída com dívida, (…) aguardando recebimento provisório
> ou recebimento definitivo, (…) acervo técnico, ou que foi destratado."*

**E a forma, que é a parte importante:**

> *"Eu não digo nem que proíba a confecção do diário, mas que pelo menos a
> exibição não fique na tela inicial. (…) A tela inicial exibe só as obras
> ativas. As obras concluídas ficam ocultas. Aí eu altero o filtro e visualizo
> todas, se eu quiser. Porque senão fica aquela lista imensa de obras que
> deveriam estar concluídas."*

**O que foi feito:** a tela do diário ganhou o filtro **"Quais obras"**, com
duas opções — *Só as obras em andamento* (o padrão) e *Todas, inclusive as
concluídas*. Ele vale ao mesmo tempo para o quadro do mês, para a caixinha de
escolher obra, para a busca por digitação e para o painel de pendências.

**ESCONDE, NÃO PROÍBE, e isso é decisão registrada:** lançar diário em obra
concluída continua permitido. Quem tem diário atrasado de obra que já acabou
troca o filtro e chega nela. Há teste cobrando isso, para ninguém "melhorar"
a regra depois e virar trava sem ele pedir.

**Onde a régua mora:** `FASES_ENCERRADAS`, em `core/cadastros/obras.py` — a
mesma lista que o assistente já usava. ⚠️ Ela está **repetida** dentro do
`erp_diario.html` (`FASES_FORA`), porque a lista de obras que a tela já tem em
mãos traz a fase de cada uma, e buscar a régua no servidor seria uma ida de
rede só para isso. Os dois nomes são parecidos de propósito: **fase nova muda
nos dois lugares.** Há um teste que trava a composição da lista, então
acrescentar uma fase ao sistema obriga alguém a decidir de que lado ela fica.

**O que ficou de fora, de propósito:** a tela de Obras, o Arquivo, a Agenda,
os Contratos e a caixinha de obra do pedido ao DP continuam mostrando tudo.
São listas em que obra concluída ainda faz sentido.

**Não mexeu em arquivo compartilhado além do `routes.py`** (duas rotas do
diário).

---

## Incidentes

(vazio)
