# HISTÓRICO — ERP · Financeiro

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

- **procurar o passado** → `HISTORICO.md`, buscando por "título", "aval", "aprovação", "conciliação", "pagamento", "empreita", "locação", "OMIE"
- **escrever o novo** → aqui

**Leitura desta área, além do `HISTORICO.md`:** `MEDICOES_E_NOTAS.md`,
`NOTAS_FISCAIS.md`, `PLANO_CONTAS_alteracoes.md`,
`AUDITORIA_TRANSACIONAL.md`, `CONTEXTO.md` §2.1.

---

## Onde o trabalho está

Títulos, contas a pagar e a receber, o aval em duas pessoas, a
conciliação do extrato, pagamentos, empreitas, locações e o que ainda
conversa com o OMIE.

**É a parte mais antiga e mais usada do ERP** — contas a pagar está
completo e em operação. Mexer aqui mexe em dinheiro que sai.

---

## ⚑ PENDENTE AGORA — leia isto antes de qualquer coisa

### 22/12/2026 (tarde) — ARQUIVO GRANDE É REDUZIDO, NÃO RECUSADO — no ramo, sem migração

**Ele:** *"esses arquivos estão ficando no Google Drive. Por que seria problema baixar anexos
maiores?"* e *"você não vai otimizar e reduzir o tamanho? (…) é uma foto numa resolução absurdamente
alta sem necessidade nenhuma."* O risco nunca foi o Drive: era o arquivo inteiro passar pela
memória do serviço (2 GB divididos com ponto, mensageria, painel), várias vezes.

- Acima de 25 MB (até 200 MB), o download termina em ARQUIVO TEMPORÁRIO no disco e é reduzido:
  PDF rasterizado página a página a 150 dpi (JPEG 75), foto com o lado maior em 2400 px
  (decodificada já pequena). O resultado, pequeno, segue o caminho de sempre (Drive).
- Medido: PDF de 186 MB só de ruído (o pior caso, que não comprime) → +125 MB de memória no pico,
  13 s. Sem esvaziar o depósito interno da biblioteca a cada página, o pico era 470 MB — por isso
  o `store_shrink`, que NÃO pode sair.
- Se nem reduzido couber em 25 MB, recusa dizendo os dois tamanhos (fica na lista de pendências).
- Não é PDF nem foto (planilha, zip) acima de 25 MB: continua recusado.
- Vale só para o que vem do Pipefy/Dropbox. Link do Google Drive continua com teto de 25 MB (a
  biblioteca do Drive entrega o arquivo inteiro na memória).
- Perda conhecida: PDF reduzido assim vira imagem — o texto deixa de ser selecionável. Para
  nota/boleto/comprovante escaneado não muda nada; para PDF nativo de 25 MB+ (raro em SP), muda.

### 22/12/2026 — COMPLETAR PELA LISTA, E OS ARQUIVOS QUE "NÃO VINHAM" — no ramo, sem migração

**Ele, olhando a lista publicada (24 "não entraram", 355 arquivos):** *"tem como preparar essa tela
pra lançar a partir dela? (…) complementar o que falta pra lançar o registro e lançar ele a partir
daí"*.

- **Completar e lançar, na própria lista:** cada "não entrou" ganha, ao lado, o que falta — a obra
  (sem centro de custo), a conta da categoria, a obra do departamento — e o botão "Completar e
  lançar". Grava pelo MESMO caminho dos quadros "Sem centro de custo" e "A tradução" (nada novo por
  baixo); entra na rodada seguinte (botão "Sincronizar agora" ali mesmo). Tradução de categoria ou
  departamento vale para todos os títulos dela, como no quadro 3. Conta não ligada continua no quadro 3.
- **O que o OMIE diz do movimento** passa a aparecer no texto: entrada/saída, categoria, cliente,
  observação. Ele achava que vinha "do banco" — vem do OMIE, que não tem o departamento.
- **Arquivos — causa achada:** o complemento lia os 500 cards de uma vez e baixava depois, um por
  um; o link do Pipefy é assinado e VENCE — os últimos da fila chegavam vencidos ("401
  Unauthorized", provavelmente também os "416"). Piorou quando subiu de 100 para 500 (21/12). Agora:
  lê 25, baixa os arquivos desses 25, lê os próximos. Mesmo número de chamadas.
- **E na busca da sincronia:** a base do Análise guarda o link do Pipefy assinado no dia em que a SP
  passou por lá (vencido semanas depois). Quando o card traz o mesmo arquivo, vale o link novo do card.
- **Teto do download 20 → 25 MB**, o mesmo de quem guarda (que comprime o PDF depois). E o download
  juntava os pedaços copiando o arquivo inteiro a cada 64 KB (~3 GB de cópia num PDF de 20 MB):
  agora não.
- As pendências de arquivo antigas saem SOZINHAS quando a rodada seguinte baixar o arquivo (mesma
  chave, sem a assinatura). O que continuar depois disso é defeito do arquivo na origem.

- **"Ver no OMIE"** em cada "não entrou" (ele: *"acho que no OMIE tem mais coisa"*): abre TUDO o que a
  cópia guardou do lançamento — favorecido, CPF/CNPJ, documento fiscal, número, observação, valores,
  departamentos, categorias —, com nome em português nos campos conhecidos e o nome do OMIE nos outros.
  Só lê a cópia (o movimento inteiro já é guardado desde a migração 021 do Painel); nenhuma ida ao OMIE.

Não feito, para ele decidir: arquivo acima de 25 MB (comprimir antes de guardar exige carregar o
PDF inteiro na memória do serviço — risco de derrubar o monorepo com um arquivo de 80 MB).

### 21/12/2026 — A LISTA FIXA DE PENDÊNCIAS DA SINCRONIA — no ramo, migração 157

**Ele, depois de ler o relatório de uma rodada:** *"esses avisos tinham que ficar todos
registrados em algum canto pra eu saber que precisam ser tratados, né? Inclusive dos anexos que
não deram certo."* Antes, cada aviso morava só no resumo da rodada — e a rodada do relógio (6h40)
jogava pendentes e avisos fora. Quem não abria a rodada certa perdia o aviso.

O que entrou (tabela `sincronia_pendencias`, `core/titulos/pendencias_sincronia.py`, quadro
"Pendências da sincronia" no alto da tela Sincronia OMIE):
- **Não entraram no ERP** (tradução, conta não ligada, sem centro de custo, sem CNPJ) — sai
  SOZINHA quando a rodada completa da conta não acusa mais. Não tem "Resolvido" à mão de
  propósito: só some quando a causa some.
- **Arquivos que não vieram** (acima de 20 MB, link vencido, recusado) — da busca de anexos, do
  comprovante que chega depois e do complemento pelo Pipefy. Sai sozinho quando o MESMO arquivo
  (mesmo título) vier depois; ou à mão.
- **Avisos para conferir** — da rodada da conta: saem sozinhos quando somem; do complemento pelo
  Pipefy (que lê cards diferentes a cada vez): só à mão.
- O mesmo problema na rodada seguinte não duplica: soma "vezes". O que foi marcado à mão não volta.
- "Ver as que já saíram" mostra como saiu (sozinha / à mão, por quem, quando).
- Custo: só banco, nenhuma ida à internet a mais. Ensaio não grava nada na lista.
- Gravar na lista nunca derruba a rodada (cada gravação no seu ponto de retorno).

Decidido por ele (21/12): a busca de anexos da sincronia (40 SPs/rodada, 1.071 na fila) CONTINUA lendo também as SPs que o complemento pelo Pipefy já leu — "se for pra baixar na completude, deixa rodar": ela traz os anexos que só existem na base do Análise. Não propor de novo.

Pendente: ele aplicar a migração 157 ao publicar (sem ela a sincronia roda igual, a tela pede a
atualização). A lista começa vazia — enche a partir da primeira rodada depois de publicar.

### 21/12/2026 (madrugada) — GESTÃO EM CIMA DO EXTRATO, E A TAXA DA BEEVALE — no ramo, migração 156

**Ele, cobrando pela segunda vez:** *"Olha a riqueza de informações que a tela de lá [Análise de
SPs] traz. A qtd de possibilidade de filtros, kpis, dashboard. Aqui não temos nada daquilo. Não
consigo fazer gestão em cima do extrato."* A lição: "trazer o que há de bom" era a TELA DE GESTÃO
(indicadores, recortes, panorama), não só as regras de casamento — que é o que eu vinha trazendo.

O que entrou (inventário da tela de lá feito antes, item por item):
- **Indicadores clicáveis** contando o RECORTE INTEIRO no banco (não só as linhas na tela):
  saldo da conta, saldo conciliado, falta conciliar, já conciliado %, sem título (saiu/entrou),
  em parte, movimentações, com observação, o recorte (entrou/saiu/período).
- **Recorte no banco**: período (com atalhos), valor de/até, sentido, procurar (vírgula = "e";
  "1.608,18" acha pelo valor). Antes a tela trazia as 800 mais recentes e filtrava em cima delas.
  Filtros guardados por pessoa (preferência `conciliacao.filtros`).
- **Tabela**: Entrada/Saída separadas, **saldo corrido** (com conta escolhida), ordenar clicando
  na coluna, filtro por coluna, **observação por linha** (migração 156, `extrato_observacoes`),
  seleção com soma (entradas, saídas, total), **Exportar Excel** do recorte.
- **"Não acha um lançamento?"** — procura por valor/texto em TODAS as contas.
- **Panorama das contas** (aba nova): conta a conta com a faixa dos 12 meses (buraco no meio em
  vermelho, mês que não veio em amarelo), o recado do que cada conta precisa (o pior primeiro —
  lá no Análise a ordem saía alfabética e o pior ficava por último), idade do que falta
  conciliar, os 10 maiores sem conferência, mês a mês com GRÁFICO, quem conciliou.
- Custo: tudo SQL, zero ida à internet. Panorama = 7 consultas fixas (lá: ~15 + 4 por conta).

**Beevale (Pix de 3.538,29 "sem título" com SP e baixa no OMIE):** a Beevale cobra 1,5% por cima
(3.538,29 = 3.486,00 × 1,015). O OMIE guardou a baixa com "juros 52,29". Três consertos:
1. a sincronia passa a lançar esse "juros" como **TARIFA** (6.2.01, "Taxa da Beevale") quando o
   credor é a Beevale — ele: *"era pra ser tarifa"*. Chave do vínculo ganha "|BEE", então o que já
   tinha entrado como juros é trocado na próxima rodada (se não estiver conciliado);
2. a conciliação liga a baixa aos juros/taxa dela **pelo vínculo do OMIE** (mesmo título, mesmo
   dia), não só pelo comprovante — sem comprovante, a linha ficava "sem título". Vale para
   QUALQUER baixa com juros do OMIE sem comprovante, não só Beevale;
3. passada nova: linha da Beevale + baixa no valor ÷ 1,015 (baixa feita sem os 1,5%) → concilia
   e lança a diferença como taxa. E a pista do "sem título" procura o valor ÷ 1,015.

Pendente: ele aplicar a migração 156 ao publicar (sem ela tudo funciona, menos a observação).

### 21/12/2026 (noite) — 12 DÚVIDAS IGUAIS, E A BAIXA QUE CHEGA DEPOIS DO EXTRATO

1. **"12 lançamentos iguais"** (print dele): ele soltou vários OFX da mesma conta; cada um roda
   a conciliação na CONTA INTEIRA e devolve as mesmas dúvidas, e a tela juntava todas. Agora a
   tela tira as repetidas (mesmas linhas + mesmas SPs).
2. Naquele print o par era EDINALDO (banco) × SP de RENÉE, e a caixinha vinha MARCADA: par 1×1
   de confiança baixa (nome diverge) era pré-marcado, e "Conciliar os marcados" o levaria sem
   olhar. Agora vem desmarcado, com "nome diferente do credor — confira".
3. **EDVALDO, 400,00 em 15/09** (ele: "não consigo entender"): banco e SP do mesmo CPF, mesmo
   dia, mesma conta, soltos. A conciliação só rodava ao importar extrato ou no botão; a baixa
   veio pela sincronia do OMIE DEPOIS do extrato. Agora a rodada da sincronia (6h40 e botão)
   termina conciliando as contas ligadas ao OMIE, depois do Pipefy (só banco de dados).
   Até publicar, o botão "Conciliar automaticamente" resolve esses.

### 21/12/2026 — SEM RÉGUA DE 10%: VALE O COMPROVANTE; A SINCRONIA TRAZ OS JUROS DO OMIE — no ramo

Ele, depois da publicação: *"os comprovantes têm a informação de juros e acréscimos, portanto
não precisa dessa régua de 10%. Quanto à sincronia com o OMIE, você precisa resgatar esses
valores de lá"* — e mandou confirmar no BaixaBradesco. Confirmado: os leitores do Bradesco e
da Sicredi tiram juros + multa do comprovante, e a baixa no OMIE é lançada com o TOTAL pago e
`juros` à parte; o título no OMIE fica com o valor do documento.

1. **Sincronia do OMIE** (`_baixas`): `njuros + nmulta` da baixa consolidada saem da baixa e
   viram movimentação "Juros e multa por atraso" (vínculo `JUR|…`, 6.1.02, obra do título). A
   parcela fica com o valor do documento. Antes essa diferença virava "tarifa" (até R$ 50) ou
   aviso "mais baixas do que o título comporta". Os juros pegam o comprovante da baixa quando
   ele chega (`_ligar_comprovante`) — é por ele que a conciliação soma baixa + juros.
   ⚠️ Títulos já sincronizados: a baixa antiga muda de valor; se não estava conciliada, é
   refeita sozinha na próxima rodada; se estava, vira aviso para conferir.
2. **Leitura do comprovante pelo número da SP**: juros só quando os acréscimos DO COMPROVANTE
   explicam a diferença (qualquer tamanho). Sem acréscimo no comprovante (Pix, por exemplo), a
   diferença pede confirmação — não se presume juros. `JUROS_AUTOMATICO` ficou fora de uso.
3. **Conciliação, 4ª passada**: sem porcentagem; concilia baixa + juros quando o comprovante
   lido daquela baixa diz que saiu exatamente o valor da linha do banco. O resto fica no
   Resolver / "Por quê?" (um clique).

### 21/12/2026 — O PIPEFY COMPLETA O QUE O OMIE NÃO TRAZ (MIGRAÇÃO 155) — ✔ PUBLICADO em 20/12 à noite (apertar "Aplicar atualizações do banco")

Ele: *"essa sincronia [do OMIE] está pobre. Tem que complementar com a sincronia do Pipe (…)
anexo que não tenha vindo, comprovante, descrição se não tiver completa, número de nota (…)
para ficar tudo 100% (…) em lote."* Módulo `core/titulos/complemento_pipefy.py`.

- **O que completa, só se faltar:** descrição (quando a do ERP está vazia, é a genérica
  "… (OMIE)" ou é um pedaço da do card — corrigida à mão fica), número da nota (acrescenta à
  lista), anexos e comprovante que ainda não vieram (o comprovante vai para a baixa que não
  tinha), e **juros**: "Total em acréscimos" do card, ou "Valor total pago" − baixas,
  descontado o que o ERP já explica (tarifa da sincronia do OMIE, juros já lançados) → uma
  movimentação JUROS_ATRASO ligada ao comprovante. É isso que faz a conciliação casar a linha
  única do banco (parcela + juros) sozinha.
- **Juros só com comprovante e com o título quitado.** Sem comprovante, a conciliação não acha
  os juros pela baixa e lançaria de novo (4ª passada); espera a rodada seguinte. Baixa já
  conciliada sem juros, ou juros acima de 50% das baixas: aviso, não lança.
- **Quando roda:** no fim de toda rodada da sincronia do OMIE (a das 6h40 e o botão), até 100
  títulos por vez; e o botão "↻ Completar pelo Pipefy" na ficha do título (um card).
- **Quem entra:** título com card nunca lido; título que ganhou baixa depois da última leitura;
  baixa sem comprovante, relida uma vez por dia por até 10 dias.
- **Custo:** cards em lotes de 25 por chamada (100 títulos = 4 chamadas). Cada arquivo que falta
  é uma ida (Pipefy/Dropbox/Drive); o já trazido fica anotado pelo caminho (o link do Pipefy
  muda de assinatura a cada leitura) e não é baixado de novo.
- **A sincronia do OMIE não desfaz a descrição do Pipefy** (ela regravava a cada mudança lá).
- Sem token ou com o Pipefy fora, nada é marcado como lido — volta na rodada seguinte.
- ⚠️ **Não verificado contra o Pipefy de verdade** (esta máquina não alcança o Pipefy). O campo
  "Total em acréscimos" é achado pelo RÓTULO (qualquer campo com "acresc" no nome): o
  identificador dele não está escrito em lugar nenhum do repositório. Primeiro teste real: o
  botão da ficha numa SP paga com juros.
- **Na publicação, a suíte travou (aqui e no GitHub)** — não por este código: o teste da Saúde
  (`test_a_gravacao_desce_as_horas_para_o_banco`) usava a hora 17 de HOJE; das 17h às 18h o
  próprio sistema grava essa hora por outra conexão e as duas se esperavam para sempre. Bomba-
  relógio de horário (a mesma família das datas fixas do CLAUDE.md). Desarmada: dia de dez
  anos atrás e limpeza pela mesma via da gravação.
- Tabela `pipefy_complemento` (migração 155), e não coluna em `titulos`, para o ERP não cair
  entre a publicação e o botão do banco. Sem a migração, o complemento só não roda.

### 21/12/2026 — QUADRO DE DÚVIDA EM TABELA ÚNICA, CNPJ CASA CREDOR, PISTA DO "SEM TÍTULO" — ✔ PUBLICADO junto (com juros e "Por quê?")

Depois da publicação de 20/12 o dono viu o quadro novo ("visualmente terrível", uma caixa por
valor, botão "abrir título" em cada uma, nada de marcar/desmarcar todos) e várias dúvidas 1×1
que eram óbvias ("RIO DOCE COMBUSTIVEIS" × SP do "POSTO TVC", "CEF MATRIZ" × "CAIXA").

1. **O CNPJ do histórico do banco casa com o do cadastro do credor** (inteiro, ou a raiz de 8
   dígitos — matriz × filial). Casando, o nome divergente deixa de pesar: esses pares conciliam
   sozinhos (`_mesmo_documento`, `_custo(..., doc)`). Teste `test_cnpj_no_historico_*`.
2. **"Precisa da sua decisão" virou UMA tabela**: caixinha · data · valor · linha do banco · SP
   (o número abre a ficha por cima, sem botão) · credor · baixa · "Conciliar" por linha. No alto:
   Marcar todos, Desmarcar todos, contador e "Conciliar os marcados". Valor com várias SPs vira
   uma escolha na própria linha. "Marcar todos" só marca linha que tem SP escolhida.
3. **"Sem título" agora diz se existe SP do mesmo valor**: em aberto (falta a baixa) ou baixada
   e não conciliada (inclusive por outra conta), com o mesmo CNPJ primeiro. Duas consultas por
   carga da lista. Resposta à pergunta dele: "sem título" = nenhuma BAIXA ligada à linha; não
   quer dizer que a SP não existe.
4. A caixinha das linhas "Sem título" (que só serve para o par que se anula) ganhou explicação
   ao passar o mouse e um aviso ao marcar a primeira.

5. **O sistema aprende o nome que o banco usa** (pergunta dele: "à medida que a gente fosse
   validando, ele poderia aprender?"). Sem tabela nova: toda conciliação feita À MÃO (método
   MANUAL) ensina "este nome no banco é deste credor" (sem os números e sem DEB/CRED/PIX na
   frente). Na rodada seguinte, o mesmo nome conta como o mesmo credor. Desfazer a conciliação
   desfaz o aprendizado. Uma consulta a mais por rodada. Não aprende das automáticas (para não
   reforçar erro) nem das agrupadas/divididas (uma linha para vários credores ensinaria errado).
   ⚠️ Observado no teste, comportamento antigo: valor igual, MESMO DIA e candidato único concilia
   sozinho mesmo com nome nada a ver (confiança ~75%). Na prática acerta quase sempre; se o dono
   quiser mais rigor, é subir o `CONFIANCA_AUTO` (0,70).

6. **Juros: linha do banco MAIOR que a baixa** (ele: "não conciliou por conta de diferença nos
   juros. E agora?"). A causa está na sincronia do OMIE: ela traz a baixa pelo valor da parcela
   e só entende sobra de até R$ 50 como tarifa — juros de boleto atrasado não vêm. Agora:
   - **sozinho** (4ª passada da conciliação): saída do banco maior que a baixa, até **10%** a
     mais, mesma conta, até 5 dias, mesmo credor (nome, CNPJ ou nome aprendido) e par ÚNICO →
     concilia e lança a diferença como movimentação "Juros e multa por atraso" (JUROS_ATRASO),
     na obra do maior rateio do título, ligada à mesma linha do banco. Método AUTOMATICA_JUROS.
   - **à mão**: no Resolver, marcar UMA baixa menor que a saída pergunta "Conciliar com juros";
     e no botão "Por quê?" (abaixo) há o botão "Conciliar com juros de R$ X".
   - A régua de 10% é decisão a confirmar com ele (`JUROS_AUTOMATICO`).
7. **"Por quê?" em cada baixa sem par no banco** (ele: "baixada no ERP e não visto no banco…
   tem inclusive o comprovante… e não existe"). Abre um diagnóstico: linha de mesmo valor na
   mesma conta (até 60 dias — fora da janela de 5?), em OUTRA conta (baixa na conta errada?),
   valor perto (até 10% para menos/mais e até 50% para mais = juros), extrato que não cobre o
   dia ou tem buraco, baixa em dobro no mesmo título, de onde a baixa veio (OMIE, robô, ERP) e
   o que o comprovante lido diz (data/valor diferentes). Com botões para conciliar ali mesmo.
   Umas 6 consultas por clique, nada por carga da tela.

**Pagamento de fim de semana** (SP baixada 19/12 sábado, banco 21/12): a janela de casamento é
de 5 dias, não atrapalha. Aquele par caiu na dúvida pelo nome (o banco diz LC ENGENHARIA, a SP
é da BWS MATRIZ), não pela data. Linha com data futura no OFX = agendamento que o banco já
mostra; se o agendamento for cancelado, a linha some do próximo extrato mas fica no ERP.


### 20/12/2026 (madrugada) — CONCILIAÇÃO: DÚVIDAS, NÚMEROS DO ARQUIVO, DEVOLUÇÃO E FICHA DO TÍTULO — no ramo, sem migração

Cinco coisas que o dono viu olhando a conciliação com o extrato da Sicredi LC (jan a dez):

1. **Grupo de 7 SPs × 7 linhas de R$ 1.146,18 caindo em "Precisa da sua decisão"** com os
   nomes batendo um a um. A causa estava numa regra de desempate: quando havia empate
   entre atribuições, ela olhava o GRUPO inteiro, e bastava o grupo ter dois credores
   diferentes para tudo virar dúvida — mesmo quando o empate era só a troca entre dois
   homônimos (os dois CRISTIANO). Agora a pergunta é a certa: as atribuições empatadas
   mandam alguma linha para OUTRO credor? Se não, concilia sozinho
   (`_resolver_grupo`, testes `test_dois_homonimos_*` e `test_homonimos_nao_escondem_*`).
   O nome no histórico (PIX_DEB 0956… NOME) JÁ era lido — a hipótese de que não era
   lido foi conferida e descartada.
2. **O cartão de dúvida virou lista de pares**: cada linha do banco com data e valor, a
   SP sugerida já escolhida (só quando o nome da linha aponta para ela — sem nome não há
   palpite, de propósito), a baixa e o valor da SP, e um botão "Conciliar os pares
   marcados". Ele sugeriu arrastar setas; a lista com a sugestão marcada faz o mesmo em
   um clique e funciona no celular. Se ele quiser as setas, é troca de tela, não de regra.
3. **Tabela do extrato importado: "novos 256, conciliados 254, para olhar 194"** — as duas
   últimas colunas contavam a CONTA inteira (a conciliação roda na conta toda, e "para
   olhar" acumulava todos os meses). Agora contam só as linhas DO ARQUIVO, e fecham:
   conciliados + tarifas + para olhar = linhas do arquivo. O que a rodada conciliou de
   meses anteriores aparece à parte ("+N de outros meses").
4. **Devolução de Pix** ("DEVOLUCAO PIX-PIX_CRED <CNPJ> …"): o Resolver da linha procura a
   saída que ela desfaz — mesmo CNPJ no histórico (o banco repete), mesmo valor, até 120
   dias antes. Se a saída pagou um título: botão "Devolução no título", que usa o
   "Pagamento devolvido" que já existia (13/12, conta 9.1.04, fora da DRE) e já liga a
   entrada à linha do banco. Se não tinha título: "Par que se anula" (o par neutro que já
   existia). Título vindo do OMIE continua com a regra de antes: devolver no OMIE.
   **Só sugere — não casa sozinho**, porque mexe no custo da obra.
5. **Clicar na SP abria a tela de Solicitações**: agora abre a ficha do título POR CIMA da
   conciliação (mesmo jeito da ficha da obra: a própria tela de Solicitações em modo
   embutido, sem carregar a lista). Na linha conciliada: 🧾 abre o comprovante, 📎 diz
   quantos anexos o título tem e abre a ficha. Vale para qualquer tela que use
   `data-abrir-titulo` (está no `erp_base.html`). Custo: uma consulta de contagem de
   anexos por página do extrato.

**Perguntas abertas ao dono (não mexidas):**
- As entradas grandes "TED … PMCSA PAG FORN" (R$ 679.884,04, R$ 471.952,97 em 08/2026)
  estão no OMIE como **Estorno de Pagamento**, e entraram assim no ERP. PMCSA PAG FORN é
  a Prefeitura do Cabo pagando fornecedor — parece RECEITA (medição), não estorno. Ele
  mesmo achou estranho. Precisa dizer o que eram antes de reclassificar.
- A movimentação de R$ 10.022,14 da Sicredi LC para a BWS (PIX_DEB 00079526000109 BWS
  CONSTRUCOES) veio do OMIE como Transferência. Entre empresas do grupo (LC → BWS), é
  transferência mesmo — mas se ele trata como empréstimo/aporte, o tipo muda.


### 20/12/2026 (noite) — SÓ 5 OBRAS NO FINANCEIRO DO ERP (MIGRAÇÃO 154) — no ramo

Ele: *"vou iniciar a utilização com 5 obras (…) na parte de fazer lançamentos, escolher a obra, a gente
poder manusear somente essas 5 obras. As outras obras não estariam disponíveis. Embora tenha a obra
cadastrada."* E sobre onde: *"lá na parte de administração, configurações do sistema."*

Feito: Administração › Configurações › Obras › "Obras no financeiro do ERP" (marcar exige `configurar`).
Tabela própria `obras_no_financeiro` (migração 154), lida por SQL com conferência de existência — coluna
nova em `obras` derrubaria o ERP antes do botão. **Lista vazia = todas liberadas** (nada muda até marcar).
Vale para: o Lançar (a lista de obras e a gravação), o portal da obra (mesma gravação), as movimentações
(lista e gravação) e o seletor de obra das tarifas na conciliação. NÃO vale (pendente de decisão dele):
título que nasce sozinho em outra área — folha/DP, medição de empreita, locação — e a sincronia do OMIE.

### 20/12/2026 (noite) — DIFERENÇA DE VALOR: AJUSTAR O TÍTULO, E A BAIXA AUTOMÁTICA PELO NÚMERO

Decisões dele: *"desconto não necessariamente tem que ser desconto (…) a gente altera o valor do título
(…) não queria que entrasse na DRE (…) fica registrado lá no histórico (…) quem vai fazer isso é o
financeiro. Então não precisa dessa trava e aval."* E: *"vem um comprovante que o valor não bateu
integralmente com o título e ele baixou parcial porque casou a informação do título (…) e quando a
diferença é pequena, o sistema automaticamente já entende como juros e lança."*

Feito: (1) no comprovante solto no título, a opção "Ajustar o valor do título" (para mais ou menos): o
título passa a valer o que foi pago, o rateio acompanha na proporção, evento VALOR_AJUSTADO no histórico,
sem lançamento à parte e sem novo aval. (2) Na baixa automática (Conciliação): comprovante com o NÚMERO de
um título (SP ou card) e valor diferente — a menos → baixa PARCIAL sozinha (o resto vira parcela nova);
a mais até 10% da parcela → juros sozinho (`JUROS_AUTOMATICO`); acima disso, ou CNPJ divergente, vai para
"confirmar". (3) Defeito antigo consertado: confirmar um comprovante MENOR na lista "para confirmar"
baixava a parcela INTEIRA; agora recusa e manda para a ficha do título. Os 10% são escolha minha — a
BaixaBradesco não tem limite (ela sempre altera o valor no OMIE para o pago menos os acréscimos).

### 20/12/2026 (noite) — COMPROVANTE SOLTO DENTRO DO TÍTULO, COM CRÍTICA E BAIXA PARCIAL

Ele: *"tenho um título que não foi detectado via comprovante, daí eu poder abrir esse título, jogar o
comprovante nele, o sistema critica (…) e se houver diferença de valor, vamos ajustar valor do título ou
aplicar juros ou desconto ao título, ou baixar parcial."*

Feito no ramo (`core/pagamentos/comprovante_titulo.py`, rota `/erp/api/titulos/<id>/comprovante`, bloco
na ficha do título, só para quem pode pagar): solta → lê (sem IA quando o texto do banco basta) → critica
(título não aprovado/espelhado/sem parcela aberta TRAVA; CNPJ ou favorecido diferente, nº de outra SP,
data futura, conta de outra empresa AVISAM e exigem "conferi"; atraso grande informa) → a pessoa escolhe
parcela e conta → baixa. Pagou a mais = juros (6.1.02, como já era). Pagou a menos = baixa parcial: a
parcela fica com o pago e o resto vira parcela nova, mesmo vencimento — o custo do título não muda.
Comprovante já usado é recusado (mesma trava do banco).

**Ficou de fora, esperando decisão dele:** DESCONTO e AJUSTAR O VALOR DO TÍTULO. Os dois mudam o custo da
obra (a DRE soma o rateio) e o segundo mexe em valor que já passou pelo aval em duas pessoas. Perguntas:
desconto entra como receita financeira (conta própria, "descontos obtidos") ou reduz o custo da obra? E
ajustar valor do título para MAIS precisa de novo aval?

### 20/12/2026 (tarde) — "COMPROVANTES E EXTRATO" DEIXA DE SER TELA E VIRA PARTE DA CONCILIAÇÃO

Ele, ao ver as duas telas: *"Não precisa separar dessa forma. No sidebar de conciliação pode ficar o
local de jogar os arquivos. Dentro de conciliação ficam todas as informações pertinentes a essa
subárea."* Feito no ramo: a área da barra lateral aceita OFX E comprovante (PDF/foto) juntos — o arquivo
diz o que é; comprovante é processado antes, para o extrato que vem junto já conciliar com a baixa. A
lista "Comprovantes para confirmar" mora dentro da Conciliação. A aba saiu do menu e o endereço
`/erp/baixas` leva para a Conciliação. Diferença: a escolha manual "Conta que pagou" da tela antiga não
veio — a conta sai do comprovante, do lote ou da obra (era só para forçar). Também no ramo: botão
Desfazer na linha conciliada e o aviso "mostrando 800 de N" com "carregar mais".

### 20/12/2026 — SOLTAR O EXTRATO NA PRÓPRIA CONCILIAÇÃO; O QUE FALTA PARA ALCANÇAR O ANÁLISE DE SPs

Publicado em 20/12 (merge `18789ebf`), junto com a renomeação abaixo e a `signxml` fixada.

Cobrança dele: *"o botão de importar extrato OFX tá abrindo a tela de importar. nada a ver. o que
deveria ter é uma área para soltar os extratos pro sistema realizar a conciliação. A sensação é que a
parte de conciliação (…) tá bem aquém da conciliação de analisesps."*

**Feito:** na barra lateral da conciliação, uma área de soltar (vários `.ofx`, clique ou colar o
texto). Usa o mesmo `processar_extrato` da tela de Baixas: descobre a conta (quando não reconhece,
PERGUNTA — nunca chuta), importa, concilia e lança tarifas; o resultado aparece por arquivo, com a
escolha de obra para tarifa sem centro de custo. De quebra, um defeito antigo: o cartão "Precisa da sua
decisão" era apagado logo depois de aparecer (o aviso de pares neutros escrevia no mesmo lugar). Agora
tem lugar próprio.

**O que o Análise tem e o ERP não** (comparação lida nos dois códigos, ordem do que ele mais sente):
1. saldo corrido por linha e saldo real da conta (o ERP soma só as linhas carregadas);
2. observação em cada linha, escrita ali mesmo, e que entra na busca;
3. desfazer conciliação pela tela (a função existe no código, sem botão);
4. filtros de período, valor e por coluna; 5. páginas — o ERP corta em 800 linhas SEM avisar;
6. os números do topo como filtro; 7. total das linhas marcadas;
8. **conferir antes de gravar** e **desfazer uma importação**; 9. excluir linha com motivo;
10. "não acha um lançamento?" em todas as contas; 11. panorama de todas as contas (extrato que falta);
12. exportar Excel/PDF; 13. data de início por conta.
O que o ERP já faz melhor: casar sozinho com título, pagamento agrupado com juros, dividir linha, pares
neutros, comparativo banco × ERP.

### 20/12/2026 — "RECEBIMENTO INDEVIDO" PASSA A SE CHAMAR ENTRADA NÃO CONTABILIZADA; A DRE SOMA MOVIMENTAÇÃO

**O que ele disse, em duas mensagens** (a segunda corrige a leitura da primeira):

> *"Entrada não contabilizada é um recurso que só entra e contabiliza na DRE. Da mesma forma deveríamos
> ter a saída não contabilizada. Se isso ficou como Recebimento Indevido, não é uma boa nomenclatura."*

> *"Essa receita indevida é na verdade a Entrada Não Contabilizada. Só que essa nomenclatura não tá boa.
> E ela não pode exigir centro de custo, pois não tá associada a nenhuma obra. Dinheiro entra e dinheiro
> depois sai noutro lançamento. (…) Entrou um dinheiro, parte dele é receita de obra e parte dele não
> deve ser contabilizado."*

⚠️ **A primeira mensagem foi lida errado** ("contabiliza na DRE" virou "é resultado") e cheguei a criar
duas contas de resultado (1.2.05 e 5.3.11) com centro de custo obrigatório. A segunda mensagem desfez
isso — **nunca foi publicado**. Lição: "não contabilizada" para ele é **fora do resultado**, sem obra; o
dinheiro entra e sai depois. É o que o documento dele de 13/12 já dizia (9.1.02).

**O que ficou:**
- Conta **9.1.02** renomeada para **"Entradas e saídas não contabilizadas"** (FLUXO, fora da DRE, sem
  centro de custo). A descrição diz que pode ser só PARTE de uma entrada.
- Tipos de movimentação: **"Recebimento indevido" → "Entrada não contabilizada"** e **"Devolução de valor
  recebido por engano" → "Saída não contabilizada"**. Só o NOME mudou: a chave interna
  (`RECEBIMENTO_INDEVIDO`/`DEVOLUCAO_INDEVIDO`) é a mesma, porque já está gravada. Continuam "neutras":
  pedem uma linha de motivo e aparecem como ponta solta até a saída ser registrada.
- O caso "parte receita de obra, parte não contabilizada" é o **Dividir esta linha** da Conciliação
  (18/12): recebimento do título da obra + movimentação "Entrada não contabilizada". Teste cobre.
- **A DRE gerencial soma movimentação de RESULTADO** (`_filtros_movimentacao` em `relatorios.py`).
  Achado de passagem: a DRE só lia TÍTULO, e tarifa, rendimento e juros por atraso (inclusive os
  rateados no Pix único) não apareciam nela. FLUXO continua fora (transferência, aporte, empréstimo,
  não contabilizada). Filtro por credor ou "só pagos" não alcança movimentação; quem vê por obra vê só
  a movimentação das obras dele. **A DRE dele vai mudar** — para mais certa.

**Não mexido (relatado):** "custo por obra" e o assistente também somam só título; a mesma correção
cabe lá, se ele quiser. E o par "entrou × saiu" é um para um: se a saída sair em vários lançamentos, a
ponta solta não fecha sozinha — o saldo da 9.1.02 é que mostra o que falta sair.

### 18/12/2026 (tarde) — UMA LINHA DO EXTRATO, VÁRIOS LANÇAMENTOS; BANCO × ERP LADO A LADO

**O pedido dele:** jogar os extratos para conciliar o que a sincronia trouxe do OMIE, "para ficar
100%"; uma **tela comparativa** ("interessante visualmente"); pescar o que prestar da conciliação do
Análise de SPs; uma **entrada de 1 milhão** que é 750 mil de receita de obra + 250 mil de outra coisa
("no OMIE não tem como resolver isso"); e **cinco títulos atrasados pagos num Pix só**, com os juros
"distribuídos proporcionalmente a cada um". Pergunta dele: *"Isso já é possível?"* — **não era**: um
índice único no banco (migração 031) dizia "uma linha do extrato = um pagamento".

**O que mudou:**

- **Migração 153** (`153_conciliacao_varios_por_linha.sql`): tira o índice único da linha (fica um
  índice comum), cria `extrato_arquivos` (período, saldo declarado de cada OFX importado) e
  `conciliacao_saldo_inicial`. ⚠️ **Precisa do botão "Aplicar atualizações do banco" na hora da
  junção.** ✔ Aplicada pelo dono em 18/12/2026, logo após a publicação. Sem ela o código sobe e funciona como antes (as tabelas novas são lidas só se existirem).
- **A regra nova de "linha explicada":** a soma, com sinal, de tudo ligado a ela (pagamentos,
  recebimentos, movimentações, juros da baixa por comprovante) tem de dar o valor da linha. Falta
  alguma coisa → estado **"Em parte"**, com o que falta. Quem segura duas pessoas ligando a mesma
  linha ao mesmo tempo passou a ser a **trava da conta** (`_travar_contas`), não mais o índice.
- **Resolver ganhou três saídas:** vincular VÁRIOS pagamentos já baixados (soma corrente na tela);
  **pagar vários títulos com esta linha** (prévia com os juros rateados por título; linha menor que
  a soma é recusada — desconto não se presume; juros acima de 10% dão alerta); **dividir a linha**
  (recebimento de título a receber + movimentação; só grava se fechar ao centavo, senão nada fica).
- **O automático ganhou dois passes:** liga movimentação já lançada (tarifa espelhada do OMIE) à
  linha igual em até 3 dias — **sem isso a tarifa ia ser lançada duas vezes** (uma pela sincronia,
  outra pelo lançamento automático do extrato); e casa **uma linha com um grupo** de pagamentos do
  mesmo dia (±1) que somam exatamente o valor (até 12 candidatos; duas combinações possíveis =
  vai para "precisa da sua decisão", nunca chuta).
- **Banco × ERP, lado a lado** (botão no topo da Conciliação): saldo inicial, saldo pelo banco (e o
  conciliado), saldo pelo ERP, a diferença, o saldo que o banco DECLAROU no arquivo × o que o
  extrato soma, o **buraco de extrato**, tabela por mês/dia (clique abre os dois lados do período,
  com "Resolver" na linha sem par) e a lista **"Baixado no ERP e não visto no banco"**.
- **Pescado do Análise de SPs:** saldo inicial "no fim de um dia", saldo conciliado ao lado do total,
  o buraco de extrato. **Não trouxe:** a conciliação por planilha e o "desfazer importação" (o ERP
  já ignora linha repetida pelo identificador do banco; desfazer importação fica para quando ele
  pedir).

**Custo:** só leitura do banco do ERP — três consultas por conta no comparativo, uma por período no
detalhe. Nenhuma ida à internet. O automático lê o que já lia, mais as movimentações da janela.

**O que ficou para ele decidir:** não existe tipo de movimentação "entrada não contabilizada". Os
250 mil do exemplo hoje entram como Aporte recebido, Empréstimo captado ou Recebimento indevido —
falta ele dizer o que aquilo é, para criar o tipo certo (com a conta do plano dele).

**Arquivos compartilhados tocados:** `routes.py` (5 rotas novas de conciliação), migração 153,
`tests/test_concorrencia.py` (o teste da 031 agora espera o índice comum).

### 18/12/2026 — A SINCRONIA NÃO TRAZIA OS ANEXOS; O COMPROVANTE NÃO VINHA; ANEXO ABRE NA JANELA

**O pedido dele:** *"a sincronização não tá trazendo os anexos do Pipefy. Vê por que e confirma como
eles serão gravados. Eles devem abrir num modal, conforme abre em analisesps. Precisa importar também
o comprovante de pagamento."*

**Por que não vinham — três defeitos somados, todos em silêncio** (não foi possível ver a produção
daqui; a leitura é pelo código):

1. Os campos de anexo do card eram procurados por uma **lista fixa de identificadores**
   (`CAMPOS_ANEXO`: "anexos", "danfe", "comprovante"…) escrita sem o pipe na frente. Campo com outro
   identificador era ignorado — e a sincronia, ao contrário do importador, nem denunciava.
2. A SP que vinha sem nada era **marcada como "buscada" e nunca mais tentada**.
3. O token: o ERP só lê `PIPEFY_API_TOKEN`/`PIPEFY_TOKEN` do Render; o Análise lê também da aba
   Credenciais. Se o token só estiver na planilha, o ERP não lia o Pipefy (aparecia em Avisos).

**O conserto:**

- **Primeira fonte: a base do Análise de SPs** (`analisesps.sps`, mesmo banco) — colunas Anexo e
  Comprovante, os mesmos links que o Análise abre. Custo: **uma consulta ao banco por rodada, zero
  idas ao Pipefy**. Dropbox baixa com `dl=1`; Drive pela conta de serviço; link que devolve página de
  login é recusado (não vira "nota fiscal").
- **Segunda fonte: o card**, em lotes de 25 por chamada como antes, agora pegando **todo campo do tipo
  anexo**; a categoria sai da lista quando o campo está nela, senão do rótulo (comprovante, boleto,
  nota/DANFE/XML, prestação de contas, guia, contrato, outro).
- **Comprovante:** entra como COMPROVANTE e é **ligado ao pagamento** — aparece em "Como foi pago" e
  no ícone 🧾 da lista. SP paga DEPOIS da primeira busca: toda rodada confere, só pelo banco, os
  pagamentos desta conta sem comprovante (até 40 downloads por rodada).
- Sem Pipefy (token/fora do ar), a base do Análise ainda traz o que tem e a SP **fica na fila**. Falha
  de download também deixa na fila e vira aviso com o nome do arquivo.
- **Uma vez só** (chave `sincronia_anexos_revistos_em` em `parametros`): as SPs que a busca antiga
  marcou como buscadas e ficaram sem anexo voltam para a fila. Sem migração.
- O resumo da rodada mostra comprovantes trazidos e quantas SPs ainda estão na fila (40 por rodada).

**Como são gravados** (não mudou): baixados, reduzidos (PDF e imagem), presos à SP com a categoria.
Com a gravação no Drive ligada, vão para a pasta da obra/gaveta; senão, ou se o Drive falhar na hora,
ficam no banco e a rotina de mudança leva depois.

**Janela:** clipe 📎, recibo 🧾, "ver" do comprovante e "Abrir" dos anexos na ficha abrem na janela
(baixar fica dentro dela). Com VÁRIOS arquivos (pedido dele, no meio do trabalho), a janela ganha ‹ › , a lista "1/3 — nome" e as setas do teclado; da lista vão todos os arquivos da SP (mesmo os que não viraram ícone), da ficha vão anexos e comprovantes juntos. O "Abrir" mexeu em `acoesDoDocumento` do `erp_base.html` (compartilhado):
vale também para a ficha da obra.

**Ficou de fora / não verificado:** o importador avulso de cards continua com a lista fixa (ele já
denuncia campo desconhecido); não vi um card real do pipe nem a produção — se depois de publicado a
rodada ainda disser "0 anexos", o aviso da rodada diz o motivo.

### 17/12/2026 — MIGRAR O FINANCEIRO DE 4 OBRAS ANTES DO SUPRIMENTO — decisão dele; selo de risco consertado

**A pergunta dele:** migrar só o financeiro de 4 obras, com os pedidos de compra ainda no sistema antigo
(nota fiscal sem pedido no ERP). **O que ele esclareceu:** as 4 obras pagam por UMA conta, e ela vai
ficar só no ERP — "não vou misturar nada". (Antes de ele esclarecer, alertei: conta dividida entre ERP e
OMIE quebraria a conciliação do OMIE todo dia, e a sincronia + importação de extrato na mesma conta
lançaria tarifa em dobro — a importação de extrato NÃO confere se a conta está espelhada. Continua
valendo para qualquer conta que um dia fique nos dois.)

**O roteiro do corte, combinado na conversa:**
1. Antes: desligar a trava "compra sem pedido" em Suprimentos › Painel (é UMA chave para a empresa
   inteira; ligada, toda conta de material — plano 3.1 — sem pedido nasce bloqueada pedindo motivo).
2. Antes: o que está em aberto dessas obras entra no ERP.
3. No dia: SP nova dessas obras só no ERP (nada no Pipefy); a conta fora da sincronia com o OMIE
   ("encerrar", se estiver ligada); o extrato dessa conta importado no ERP.
4. Efeitos: o Painel OMIE deixa de mostrar as 4 obras; nota × pedido continua manual no antigo; a nota
   entra como número na SP (registro em Financeiro › Notas só nasce com pedido).

**Consertado (pedido dele: "Sim"):** material sem pedido ganha "B1: exige pedido" e "A10: exige
documento fiscal" (15 pontos cada) — e o selo "Risco" das Solicitações e do Lote, que acende a partir
de 15, acenderia em TODA conta de material. Agora o selo, a coluna Risco e o filtro Situação › Risco
contam a última análise SEM essas duas (`solicitacoes.risco_sem_transicao`, uma consulta por tela).
⚠️ **Elas continuam contando para o bloqueio automático** (40 pontos): B1 + A10 = 30, e mais um
apontamento médio (possível duplicidade, conta do credor nova) bloqueia a SP. Isso NÃO foi mexido —
é regra da análise e é decisão dele. O filtro "Risco de duplicidade" passou a se chamar "Risco
(análise automática)", que é o que ele mede.

---

### 16/12/2026 (tarde) — SOLICITAÇÕES E LOTE "O MAIS PARECIDO POSSÍVEL" COM O ANÁLISE — ✔ PUBLICADO em 16/12 (sem migração)

**O pedido, nas palavras dele:** *"eu gostaria que ficasse o mais parecido com as solicitações, pq como
disse, já estou habituado. Achei muito diferente. Primeiro analise e compreenda melhor o método de uso."*
Depois da comparação, pedi a opinião dele sobre o que copiar; ele: *"concordo, pode fazer tudo e
publicar no final"*. A lista combinada, e o que foi feito de cada item:

**Copiado como está:**
1. Barra de ações PARADA no alto, com o total da seleção grande no meio e a quebra por conta embaixo.
   A seleção ATRAVESSA AS PÁGINAS (marca na 1, vai à 2, soma tudo). No celular a barra deixa de ficar
   parada (ocupava meia tela).
2. Colunas **Status Pgt** (Pagar, Pago Parcial, Pago, Cancelado, e "Em aprovação" — a fase que o Análise
   não tinha) e **Status Agend** (Agendar, Agendado, Pago).
3. Colunas padrão na ordem e com os nomes do Análise: SP, Vencimento, Credor, Descrição, Tipo de
   Despesa, Valor, Obra, Status Pgt, Status Agend, Forma, Conta Corrente, Alertas. As outras (Autorização,
   CPF/CNPJ, Projeto, Competência, Data Pgt, NF, Responsável, Risco) ficam no ☰ Colunas.
4. Descrição em 2 linhas + botão "▤ Descrição" para esconder/mostrar (guardado por pessoa).
5. Selos ao lado do número (lote, aguardando autorização, vence hoje) e ícones 📎/🧾 que abrem o anexo
   e o comprovante direto. Coluna Alertas: Atualizar Pix, Atualizar SP (sem obra), Boleto inválido,
   Boleto duplicado, Risco, Sem NF.
6. A ficha abre numa JANELA por cima da lista (dois cliques na linha, ou clique no número). Um clique na
   linha MARCA, como lá. ⚠️ Antes a ficha abria embaixo da linha — mudou por ser o costume dele.
7. Quadros de baixo: agendamento, Σ por conta corrente, Σ por forma.
8. **Filtro, contagem e soma NO SERVIDOR, sobre a base inteira, 200 por página** (Anterior/Próxima). A
   tela antiga trazia 500 e filtrava obra/credor/forma SÓ no que trouxe — com mais de 500 em aberto,
   filtrar uma obra podia mostrar parte dela com um total que parecia o total. Código:
   `core/titulos/solicitacoes.py`; rota `GET /erp/api/solicitacoes`.
9. Filtros Status Agend e **Situação** (pendências, risco de duplicidade, cadastro incompleto, boleto
   sem linha digitável, boleto duplicado), mais Autorização e Tipo de despesa. O número ao lado de cada
   caixinha é o que aparece se você marcá-la (os outros filtros já aplicados).
10. Relatório do mesmo filtro: botões "Relatório Excel/PDF" nas Solicitações trazem TODAS as SPs do
    filtro (não só a página), com os totais no alto. ⚠️ **Decisão minha, para ele conferir:** a tela
    Relatórios (DRE, fluxo, ABC) NÃO passou a usar o filtro das Solicitações — ela trabalha por
    competência e com outros cortes; o relatório "do filtro" do Análise ficou nas próprias Solicitações.
11. Lote com a MESMA tabela e a mesma barra; por grupo: SPs, total, a pagar, agendadas e pagas (com
    valor), "Marcar grupo" e **relatório completo do grupo** (Excel/PDF). Clicar na linha marca.

**Copiado com ajuste:**
12. **Marcar Pago** abre uma janela com a conta já sugerida (a mais comum entre as marcadas: a do lote
    ou a da obra) e a data de hoje. Baixa as parcelas em aberto; a SP que não pode (não liberada)
    volta com o motivo e as outras seguem. Data futura é recusada. Também no Lote.
13. À vista só os botões do dia a dia: Agendado, Desagendar, Marcar Pago, Enviar ao lote, Encaminhar,
    Anexos, QR/Código. O resto (Liberar, Devolver, Reanalisar, Cancelar, Reclassificar, Pagamento
    devolvido, Desfazer baixa, com o campo de motivo) foi para "Mais…".
14. Quadros do alto: SPs no filtro, Valor total, A pagar, Atrasados (clicar filtra os atrasados). Os de
    dedutibilidade e de aprovação saíram desta tela (a dedutibilidade continua no filtro).
15. Clique no número da SP abre a ficha.
16. A tela abre em **Pagar + Pago Parcial**. A preferência guardada da tela antiga é IGNORADA uma vez
    (versão 2): todo mundo começa no padrão novo e daí em diante a tela lembra.
- **Agendado só agenda SP liberada** — no lugar do "Validar" com senha do Análise. A aguardando
  autorização volta com o motivo.
- **QR / Código:** linha digitável do boleto, ou Pix copia e cola + QR (pela chave da conta do credor),
  com botão de copiar. Usa o gerador de Pix do Análise de SPs (`analisesps/pix_brcode.py`) — o ERP
  passou a DEPENDER desse arquivo; se o Análise for desligado, ele precisa ser copiado para o ERP.
- **Anexos:** baixa os anexos e comprovantes das marcadas, um por vez (o navegador pode pedir
  permissão para vários downloads).
- **Encaminhar:** uma SP por vez (como já era).

**Não copiado (combinado):** Pago Parcial como botão; Validar com senha; Falha Agendar (vem com o robô);
Abrir cards, Consultar Omie, Atualizar da planilha; select "Ordenar por" (ordena clicando no
cabeçalho, e quem ordena é o servidor — vale para a base inteira); Lote em texto livre; BeeVale (vem
com a Folha).

**Custo, contado:** 7 idas ao banco por clique de filtro, qualquer que seja o tamanho da base (1
consulta magra + 5 em lote + 1 contagem do Status Pgt) e mais 4 para montar os 200 da página. O que
cresce é o TAMANHO da resposta: o recorte padrão é de centenas; marcar "Pago" traz o histórico inteiro e
fica mais pesado. Marcar Pago: 1 baixa por parcela (cada uma com o seu aviso e o envio ao Drive, como
qualquer baixa). QR/Código: 0 idas à internet (o QR nasce no servidor).

**O que NÃO foi verificado:** com a base de produção (milhares de títulos) — o tempo do clique com
"Pago" marcado só se mede lá. Se ficar lento, o caminho é limitar o "Pago" a um período.

**Arquivos compartilhados tocados:** `routes.py` (3 rotas: `/erp/api/solicitacoes`, `/acao`,
`/codigos`). Sem migração.

---

### 16/12/2026 — AS TELAS DO ANÁLISE DE SPs DENTRO DO ERP — ✔ PUBLICADO em 16/12 (migração 151: botão apertado)

**O pedido, nas palavras dele:** *"Atualmente eu venho tratando o financeiro via analisesps. Lá temos uma
diversidade de telas que foram com o tempo sendo modeladas para o nosso uso, e eu gostaria que o ERP fosse
adaptado para o que já estamos habituados. A princípio as telas de Solicitações e Lote são as principais.
(…) Os comprovantes/conciliação poderiam ser uma única tela com subtelas com espaço pra colar comprovantes
ou extratos. Sistema analisar e fazer tudo de forma automática. A tela de calendário dá uma visão
interessante (…) e a de Relatório é interessante também. (…) Uma muito importante mas precisa ser vista com
mais calma é a de folha PGT."*

**Regra seguida: REUSAR, não imitar.** Cada tela nova usa o miolo que o ERP já tinha (baixa por
comprovante, conciliação automática, lotes, relatórios); o que mudou foi o JEITO de usar.

**1. Solicitações (a lista de títulos)** — colunas escolhidas por pessoa (☰ Colunas), filtros novos
(forma, conta corrente, lote meu/de outro/fora, solicitante, projeto, vencimento e pagamento de/até), e
os dois ficam GRAVADOS POR PESSOA (migração 151, `usuario_preferencias`). Barra de seleção com o total
em destaque e a quebra por conta. Botão "➜ Enviar ao lote". Coluna Conta: a que pagou → a do grupo do
lote → a da obra.

**2. Lote (Financeiro › Lote)** — o lote de cada pessoa em GRUPOS (cada grupo é um lote aberto do ERP),
mesma tabela em todos, totais por grupo; Agendado/Desagendar, mover entre grupos, remover pagos e
cancelados, organizar por conta, colar SPs de uma mensagem, **Compartilhar**, Excel/PDF. Seletor
"Lote de" para VER o lote de outra pessoa (só leitura — coisa que o Análise não tinha).
- ⚠️ **CORRIGIDO NO MESMO DIA, a pedido do dono.** A primeira versão prendia a SP a um lote aberto só e
  trocou "Compartilhar" por "Passar para outra pessoa". Ele cobrou: *"uma solicitação de pagamento só
  pode estar em um lote de uma pessoa por vez. Isso vai de encontro a um método de organização nosso
  (…) Por que não mantém o que já está?"* A trava veio do lote ANTIGO do ERP (pensado como remessa ao
  banco) e não era necessária: pagar duas vezes já é barrado na baixa (parcela paga não aceita outro
  pagamento). **Agora é igual ao Análise:** a mesma SP pode estar no lote de várias pessoas; só não
  entra duas vezes no MESMO grupo. "Compartilhar" (SPs marcadas, ou "Compartilhar o lote" inteiro)
  COPIA para o topo do lote da outra pessoa — grupo "Enviado por X em dd/mm hh:mm" — e, se pedido,
  tira do meu. Cada SP mostra o selo âmbar **"também: Ana"** quando está em outro lote (o aviso contra
  dois agendarem no banco), e em Solicitações o selo vira "lote+1" com os nomes no passar do mouse.
  Agendar, mover e tirar mexem só nos MEUS grupos.
- **Defeito antigo consertado:** apagar lote quebrava sempre (importava classe que não existe).

**3. Comprovantes e extrato (Financeiro › Comprovantes e extrato)** — uma tela, duas abas, espaço para
soltar ou colar (`core/pagamentos/baixa_automatica.py`):
- **Comprovantes:** vários arquivos de uma vez; PDF com vários comprovantes vira um por página. Bradesco e
  Sicredi com texto são lidos **sem IA** (os leitores do `baixabradesco`); foto e PDF escaneado continuam
  com a IA. Baixa direto no título, anexa o comprovante, avisa quem lançou (na fila, em segundo plano).
- **Conta da baixa:** a escrita no comprovante → a do grupo do lote → a da obra. **Antes, sem conta
  escolhida, caía na PRIMEIRA conta do cadastro** — certo só por coincidência.
- **Pago com juros (decidido pelo dono no mesmo dia: "a diferença lança como juros"):** acha a parcela
  pelo valor sem o acréscimo; a baixa registra o valor da PARCELA e a diferença vira movimentação
  `JUROS_ATRASO` (conta 6.1.02 "Juros e multas por atraso a fornecedores"), na conta da baixa, na obra
  de maior rateio do título, com o MESMO anexo do comprovante. Segue a régua normal de confiança
  (decidido baixa sozinho). Na confirmação manual, a diferença total − parcela vira juros; diferença
  maior que metade da parcela é recusada (é parcela errada, não juros). **A conciliação soma baixa +
  juros ligados pelo anexo**, porque no banco sai uma linha só com o total. Título sem obra: baixa e
  avisa para lançar os juros à mão.
- "Operação não realizada" não baixa.
- **Para confirmar:** o que não baixou sozinho fica na lista COM o arquivo guardado — confirma ou
  descarta sem mandar de novo (antes, o mesmo arquivo dava "já processado" e não tinha como concluir).
- **Extrato OFX:** descobre a conta pelo próprio arquivo, importa, concilia e lança **tarifa, IOF e
  rendimento** sozinho na obra da conta. Conta com várias obras: a pessoa escolhe o centro de custo uma
  vez e todas entram (nada fica sem centro de custo). Mostra o que saiu sem baixa e as entradas a explicar.

**4. Calendário (Financeiro › Calendário)** — grade do mês com total do dia e da semana, faixas
vencido/a vencer/agendado/pago/não aprovado; recortes "tudo", "falta pagar" e "pago" (pela data do
banco); clique no dia lista as SPs; feriados em cinza.

**5. Relatórios** — novo primeiro relatório "Contas a pagar: atraso e maiores credores": indicadores,
faixas de atraso (1-7 … >90) e os 30 maiores credores **somados por CNPJ/CPF**; nos recortes "falta
pagar" e "pago no período". Os filtros de competência, grupo e natureza da barra lateral não se aplicam a
ele (obra, projeto, empresa e credor, sim).

**As telas antigas ficaram:** Pagamentos (com o cartão "Baixa por comprovante" e "Lotes de
acompanhamento") e Conciliação continuam como estavam. Tirar ou não é decisão do dono — ver abaixo.

**Custo, contado:** Solicitações +4 consultas por página; Lote ~5 consultas; Calendário 2; Relatório 3;
extrato 0 idas à internet; comprovante com texto 0 idas à IA (antes, 1 por arquivo) — foto continua 1.
Cada baixa ainda guarda o comprovante no Drive quando ele está ligado (1 envio por baixa) e manda o aviso.

**Perguntas abertas, para o dono:**
1. ~~Juros/multa~~ — **respondido 16/12:** a diferença lança como juros (feito, ver acima).
2. **"Falha agendar"** — **respondido 16/12:** vem do ROBÔ que faz os agendamentos no banco; vai ser
   integrado depois. Não criar estado no ERP antes de olhar o robô.
3. **Contas espelhadas do OMIE** — quando virar a chave: **ele vê depois** (16/12).
4. **Tirar** o cartão "Baixa por comprovante" e "Lotes de acompanhamento" da tela Pagamentos, e a tela
   antiga de Conciliação, agora que há porta nova? (Não foi tirado nada.)
5. **Folha PGT:** combinado ver depois, com calma.

**Arquivos compartilhados tocados:** `routes.py` (abas e rotas novas), `core/comum/trabalhos.py` (aviso de
baixas na fila), migração 151.

---

### 14/12/2026 — A CONTA DE ACERTO COM O PARCEIRO — ✔ PUBLICADO em 14/12 (migração 149: apertar o botão)

**O pedido, nas palavras dele:** *"Essa conta de distribuição a gente não vai ligar no ERP. E vai só
utilizar essa conta de acerto com o parceiro em situações bem específicas. Até porque o que ficou para
trás ficou."*

**O que é:** um TIPO de conta, dentro do mesmo cadastro (Configurações › Contas bancárias › "+ Nova
conta" › Tipo de conta). Não é banco: não tem banco, agência, conta, Pix nem "copiar dados", e **não
aparece na escolha de conta da conciliação** (não tem extrato). Aparece, sim, na escolha de conta para
pagar — é por ela que se registra que o PARCEIRO pagou uma conta da BWS do bolso dele.

- O que o parceiro pagou **sai** dela (pagamento normal da SP, com fornecedor e rateio por obra).
- O que a BWS devolveu **entra** nela (transferência da conta do banco para a de acerto; a perna do
  banco se concilia normalmente no extrato do banco).
- **"Ver acerto"** mostra pago pelo parceiro, devolvido, quanto falta devolver, o total **por obra**
  (o pagamento se reparte pelo rateio do título) e os lançamentos com saldo corrido.

**Decisões:**
- **Uma conta por parceiro, não por obra** — ele disse que o parceiro pode pagar coisa de uma obra ou
  de várias; a obra mora em cada lançamento.
- A coluna `tipo` **não entrou no modelo do ORM**: é lida por SQL, conferindo se a 149 já rodou. O
  código sobe antes do botão, e `ContaBancaria` é lido por meio sistema.
- O parceiro pode ser ligado a um cadastro de fornecedor (`parceiro_fornecedor_id`), mas **a tela
  ainda não oferece esse campo** (não há um seletor de fornecedor reaproveitável na tela de
  configurações); por ora o nome dele vai na descrição. A regra e o extrato já aceitam.

**O que ficou de fora, de propósito:** nada do passado é refeito (a "Distribuição" do OMIE continua
desligada). Consequência que ele precisa saber: a SP1446742305 (Leonardo, R$ 2,1 mi) **fica pendente
para sempre na sincronia**, porque 500 mil dela saíram pela Distribuição. Opção oferecida a ele, não
construída: marcar a Distribuição como "conta histórica, não ligar" para a sincronia aceitar esses
títulos só com as pernas das contas ligadas.

**Custo:** o extrato faz 3 consultas ao banco por abertura; nenhuma ida à internet.

### 13/12/2026 (noite, 8) — O DIAGNÓSTICO DA SICREDI LC, OBRAS DA CONTA, TARIFA NA BAIXA — ✔ PUBLICADO em 14/12 (sem migração)

**O que o diagnóstico real mostrou** (o CSV que ele mandou, depois das correções de hoje):

- Os cerca de 160 avisos viraram 3 casos: 1 pagamento por outra conta, 1 diferença de R$ 13 e 1 recebimento
  sem obra. O resto era a contagem em dobro e a conta prevista.
- Por obra, a Sicredi LC movimentou cerca de R$ 21 mi. ESCPE18, CRECHESUAPE, ESCPLANALTO e ESCALFREDAO
  somam R$ 19,9 mi. A ESCGUARUJA, a quinta obra dela, tem R$ 191 mil. Mais oito obras somam cerca de R$ 20 mil.

**O que ele respondeu**, e cada resposta virou uma regra:

1. *"As obras que digo realmente são as 5 (PE18, Suape, Planalto, Alfredão e Guarujá). As demais é errado
   (…) foi pago errado. Isso aí a gente precisa de destaque para depois ver como é que a gente faz essa
   compensação."*
   - O cartão "Obras que entram inteiras" virou **"Obras desta conta"**, com as mesmas regras, mais uma.
   - **A regra nova:** o que a conta pagou para obra FORA da lista aparece no diagnóstico como
     "Pago por esta conta para obra que NÃO é dela — a compensar". Vem por obra, com as SPs, e entra na planilha.
   - No resumo por obra, essas obras levam a marca "não é obra desta conta".
   - Lista vazia: nada se destaca.
   - **Reusa a lista em vez de criar outra:** as obras da conta são as mesmas que ele quer fechar 100%.
2. *"Esses R$ 13 a mais, na verdade foi tarifa (…) para pagamento de funcionário (SomaPay)."*
   - Quando a baixa do OMIE passa do título em **até R$ 50**, a baixa fica com o valor do título.
   - A diferença vira uma **movimentação TARIFA** (6.2.01), na mesma conta e no mesmo dia, na obra principal
     do rateio do título. O extrato e a conferência continuam batendo.
   - O vínculo é `TAR|…`, que a limpeza dos movimentos sem título não toca.
   - Acima de R$ 50 continua sendo aviso, porque aí é pagamento em dobro, não tarifa.
   - Só vale para conta a pagar. **O limite de R$ 50 foi escolha minha**, e ele pode mudar.
3. *"Esse recebimento sem obra (…) tem que ficar tipo pendente."* Já está assim: ele está na lista
   "Sem centro de custo" e não entra até a obra ser dita.
4. **O título de R$ 2,1 mi (SP1446742305, Leonardo Arruda Costa):**
   - **Os R$ 1.647.962,93 saídos da Sicredi LC são DEVOLUÇÃO ao parceiro**, feita em cerca de 5
     transferências.
   - **Os R$ 500 mil** foram pagos por ele "de outra forma". No OMIE, isso foi lançado pela conta improvisada
     **"Distribuição"**, que ele chama de gambiarra e que foi usada em muitas situações diferentes.
   - **A causa da confusão:** o parceiro pagou cerca de 40 contas da obra, e a devolução foi em 5
     transferências que não casam com elas.
   - **Proposta feita (NÃO construída, esperando o "pode" e duas respostas): conta de acerto com o parceiro.**
     - Não é conta bancária: não tem extrato, não entra na conciliação nem no caixa.
     - Uma conta por PARCEIRO, não por obra. Cada lançamento nela leva a sua obra pelo rateio, então serve a
       uma ou a várias obras.
     - O que ele pagou pela obra é saída dela, com fornecedor, categoria e obra de verdade.
     - A devolução da BWS e o que ele recebeu em nome da obra são entradas.
     - O saldo é o acerto: ele deve à obra, ou a obra deve a ele. As 40 contas e as 5 transferências não
       precisam casar uma a uma, porque o saldo fecha.
   - **Resposta dele (14/12):** o entendimento dos R$ 2,1 mi está certo. *"Essa conta de distribuição a
     gente não vai ligar no ERP. E vai só utilizar essa conta de acerto com o parceiro em situações bem
     específicas. Até porque o que ficou para trás ficou."*

### 13/12/2026 (noite, 7) — O QUE DECIDE É A CONTA DA BAIXA, NÃO A PREVISTA — ✔ PUBLICADO em 13/12 (sem migração)

**O pedido:** *"Uma coisa que não importa (…) o que importa é conta de baixa e/ou centro de custo,
para todos os aspectos."*

**O que mudou:**

- **Título pago:** entra na sincronia da conta só se a conta de onde o dinheiro saiu (ou por onde
  entrou) for ela. A conta *prevista* no título do OMIE (`id_conta_corrente`) deixou de valer para
  isso; a regra está em `_da_conta`, que usa as linhas reais do `_pernas_reais`.
  - **Antes:** um título previsto na Sicredi LC e pago por outra conta entrava e ficava pendente
    ("pago pela conta X, não ligada").
  - **Agora:** ele não é da Sicredi LC; vem só se a obra dele estiver em "obras inteiras".
  - **O contrário também mudou:** título previsto em outra conta e pago pela Sicredi LC agora entra.
- **Título sem nenhum pagamento:** também NÃO vem pela conta prevista. Ele explicou, no mesmo dia:
  *"a conta prevista no OMIE está sempre a mesma conta, então ela vai dar uma informação errada."*
  O aberto chega **pela obra**, em "obras inteiras".
- **O aberto sem obra no OMIE não fica invisível.** Ele não chega por conta nenhuma (não tem baixa)
  nem por obra (não tem departamento). Por isso aparece na lista "Sem centro de custo" de toda
  sincronia. Depois que a obra é definida, ele entra pela sincronia que tem essa obra inteira: a
  definição vale como rateio (`_escopo`).
- **Diagnóstico:** saiu o grupo "pago aqui, previsto em outra" e a coluna "Prevista em", inclusive
  da planilha.

**Custo:** uma consulta a mais à cópia local por rodada (os movimentos dos candidatos). Nenhuma ida
à internet.

**Na suíte inteira, uma falha que NÃO é desta mudança:**
`test_tarefas_banco::test_quem_enxerga_o_sistema_inteiro_ve_a_fila_toda`. Durante esse teste, a
rodada diária do agente de DP entrou na fila por causa do horário em que rodou. O arquivo sozinho
passa, e a segunda rodada inteira deu RC=0. É teste que depende da hora: fica para o chat do DP.

### 13/12/2026 (noite, 6) — NADA SEM CENTRO DE CUSTO — ✔ PUBLICADO em 13/12 (MIGRAÇÃO 148: confirmar que ele apertou o botão)

**O pedido:** *"Preciso colocar uma regra no ERP: nada pode ficar sem centro de custo. Isso é uma
falha do OMIE. O que não tiver precisa ser definido onde."*

**O que já valia antes:** o título lançado no ERP já exige rateio por obra (`service.py`: "todo gasto
precisa de centro de custo"), e a medição exige a obra. Os buracos estavam em dois lugares.

1. **A sincronia.** O título do OMIE sem departamento ficava pendente PARA SEMPRE: não havia onde
   dizer a obra. Agora existe o cartão **"Sem centro de custo"** na tela da Sincronia:
   - mostra a lista dos títulos que estão parados por falta de obra;
   - cada título tem uma caixa para escolher a obra;
   - dá para marcar vários e mandar todos de uma vez para a mesma obra;
   - traz uma **sugestão**, que vem do próprio credor. Ele só sugere quando o credor foi para a mesma obra
     em 80% ou mais dos outros títulos do OMIE, e tem o botão "Confirmar as sugestões".
     Sugestão não vale até ser confirmada; é a mesma regra da tradução.
   - A definição fica na tabela `sincronia_omie_centro_definido` (migração 148), vale para as próximas
     rodadas e gera o evento CENTRO_DE_CUSTO_DEFINIDO.
2. **Tarifa, rendimento e aporte em obra.** Isso vale para os tipos APORTE_CONCEDIDO_PARCERIA e
   APORTE_BWS_NA_OBRA, e para o lançamento manual na Conciliação. Antes, esses lançamentos entravam
   sem obra, e a tela nem tinha o campo. Agora:
   - Esses quatro tipos estão em `receber.TIPOS_COM_CENTRO_DE_CUSTO`. O ERP recusa o lançamento sem obra,
     e o campo "Centro de custo (obra ou sede)" aparece nos dois formulários só para esses tipos.
   - Na sincronia, a obra do movimento sem título vem, nesta ordem:
     - do departamento que o OMIE mandou no movimento, lido pela mesma função do painel
       (`_departamentos_do_bruto`); se houver vários, vale o maior;
     - da definição feita no ERP;
     - do novo campo da conta "Centro de custo das tarifas e rendimentos" (`obra_padrao_id`).
   - Sem nenhum dos três, o movimento fica pendente.

**Escolha que fiz e que é dele mudar:** transferência entre contas, aplicação, resgate, empréstimo e as
movimentações neutras continuam SEM centro de custo. São dinheiro mudando de lugar, não receita nem
despesa, e não entram no custo de nenhuma obra. Se ele quiser também nelas, basta pôr o tipo no conjunto.

**O que NÃO foi feito:** procurar, no banco de produção, o que já está gravado sem centro de custo
(títulos antigos e movimentações). Não há acesso por aqui. Fica oferecido como próximo passo: uma lista
na tela, com o mesmo jeito de definir em lote.

**Custo:** zero idas à internet. A lista "sem centro de custo" usa três consultas à cópia local por
carregamento da tela.

### 13/12/2026 (noite, 5) — OBRAS QUE ENTRAM INTEIRAS NA SINCRONIA + CONTAS DO OMIE LIGADAS — ✔ PUBLICADO em 13/12 (MIGRAÇÃO 148)

**O pedido, com as palavras dele:** *"Na sincronização, também precisarei importar dados de
determinadas obras, mesmo que de outras contas. Para isso, claro, precisarei criar elas. A
sincronização precisa prever isso também."*

**O que foi feito:**

- **Obras inteiras.** Cada sincronia de conta ganhou uma lista "Obras que entram inteiras",
  gravada na tabela `sincronia_omie_obras`, migração 148. Cada obra da lista traz TODOS os
  títulos com rateio naquele departamento do OMIE, de qualquer conta. Isso vem além do que já
  passou pela própria conta. Cada obra pode ter o seu "desde"; em branco, vem a obra inteira.
- **Uma obra pertence a uma sincronia só.** A chave da tabela é o departamento. Assim, duas
  sincronias não disputam o mesmo título.
- **Conta do OMIE ligada a conta do ERP.** O dinheiro de um título de obra pode ter saído de
  outra conta. Na tradução apareceu a seção "Contas do OMIE que pagaram estes títulos e não estão
  no ERP", com uma caixa para escolher a conta do ERP. Escolher grava o `contas_bancarias.codigo_omie`.
  Valem as mesmas travas do `configurar`: uma conta do OMIE para uma conta do ERP, e vice-versa.
  A conta que ainda não existe ele cadastra em Contas bancárias e depois liga.
- **Nada pela metade.** Título pago por conta do OMIE que ainda não está ligada agora fica
  PENDENTE, com o nome da conta. Antes ele entrava sem a baixa e só gerava um aviso, que era
  exatamente o "ficar à parte" que ele recusou.
- **Retirar uma obra não cancela nada.** Ao retirar uma obra da lista, os títulos que já
  entraram ficam como estão: só deixam de ser atualizados. O "remover sumidos" agora só cancela
  o título que o OMIE apagou de fato, ou seja, que não está mais na cópia. Antes cancelava tudo o
  que saía do alcance da rodada.
- **O alcance vale em todo lugar.** A tradução (categorias, departamentos e contas) e o
  diagnóstico usam o mesmo alcance da rodada: a conta mais as obras.

**O que fica de fora, e é preciso saber:**

1. A conta ligada que NÃO tem sincronia própria recebe no ERP só os pagamentos desses títulos. O
   extrato dela no ERP não fica completo: faltam as tarifas, as transferências e os títulos de
   outras obras. Para fechar a conta também, ela precisa da sua própria sincronia.
2. Movimento sem título (tarifa, transferência) não tem obra no OMIE, então "obra inteira" não o
   traz. Ele só vem pela sincronia da conta.
3. A conferência mês a mês continua sendo da conta (o extrato). A obra se confere no
   diagnóstico, na seção "Por obra".

**Custo:** zero idas à internet. Por rodada, uma consulta a mais por grupo de obras com o mesmo
"desde". A tela consulta a lista de departamentos uma vez.

Arquivos: `core/titulos/sincronia_omie.py`, `templates/erp_sincronia_omie.html`, `routes.py`
(compartilhado: `POST /erp/api/sincronia-omie/<id>/obras`, ação `importar`),
`scripts/migracoes/148_sincronia_obras_inteiras.sql`, `tests/test_sincronia_omie_banco.py`.

### 13/12/2026 (noite, 4) — O MESMO PAGAMENTO EM DUAS LINHAS DO OMIE + DIAGNÓSTICO DA CONTA — ✔ PUBLICADO em 13/12

**O que ele mandou:** o ensaio da Sicredi LC ("se gravasse: 1315 títulos, 1323 baixas, 23
transferências"), com cerca de 160 avisos de dois tipos — "a baixa saiu de uma conta do OMIE
que não está no ERP" e "o OMIE tem mais baixas do que o valor do título comporta" — e 5
pendentes. Nas palavras dele: *"isso é um problemão do ponto de vista financeiro (…) Preciso
fechar 100% algumas obras e uma determinada conta (…) tem que estar detalhado para a gente
entender o que é que está acontecendo e sanar a pane."*

**A descoberta, e ela explica a maior parte dos "mais baixas do que o título":** o OMIE guarda
o MESMO pagamento em mais de uma linha de movimento:

- a **previsão** (sem data, `cliquidado='N'`);
- a **baixa consolidada** (`cliquidado='S'`, o total, na conta do título);
- as **linhas do banco** (`cliquidado` vazio, `nvalliquido=0`), uma por saída real, na conta de onde
  o dinheiro saiu de fato.

Somar tudo dobra o valor. O **painel já tinha resolvido isso** (`painel/sync/fato.py ·
_escolher_recebimentos`): prefere as linhas do banco quando elas fecham com a consolidada, senão
fica com a consolidada. A sincronia agora **reusa essa mesma regra** (`_pernas_reais`), não uma cópia.
Isso vale para as baixas, para o "está quitado?" e para a conferência mês a mês, que também contava
em dobro.

**"Quitado" ficou mais estrito:**

- o status do OMIE "parcial" nunca conta como quitado;
- pago, recebido, conciliado e liquidado contam;
- fora disso, exige a baixa consolidada E as saídas reais, somadas ao desconto, cobrindo o líquido.

**O diagnóstico da conta (novo, só lê):** um cartão na tela da Sincronia, botão "Gerar o diagnóstico",
com download em planilha. Ele mostra:

1. Títulos desta conta que OUTRA conta pagou, agrupados por conta, dizendo se ela existe no ERP e,
   se não existir, o código do OMIE para cadastrar. Mostra ainda por obra e a lista de SPs.
2. O que esta conta pagou mas estava previsto em outra.
3. Pagamento maior que o título, já descontadas as linhas repetidas, com cada movimento do OMIE.
4. Títulos sem obra (departamento).
5. Resumo por obra, com o rateio repartido: valor, pago por esta conta, pago por outras e em aberto.

**Por que aparecem tantas obras numa conta:** a seleção é "título previsto nesta conta OU com
movimento nela". A conta pagou ou recebeu por todos esses departamentos, e o resumo por obra mostra isso.

**Custo:** zero idas à internet. O diagnóstico lê só a cópia local do OMIE (o schema `painel`),
num punhado de consultas, qualquer que seja o tamanho da conta.

**O que ficou para decisão dele (não construído):** "fechar 100% algumas obras" pede sincronizar
por DEPARTAMENTO, ou seja, todos os títulos da obra, de qualquer conta, e não só pela conta. Isso
muda o desenho e exige cadastrar as outras contas no ERP. Perguntado a ele quais obras e se as
outras contas entram.

Arquivos: `core/titulos/sincronia_omie.py`, `templates/erp_sincronia_omie.html`, `routes.py`
(compartilhado: rota `GET /erp/api/sincronia-omie/<id>/diagnostico`, ação `importar`),
`tests/test_sincronia_omie_banco.py`.

### 13/12/2026 (noite, 3) — ENSAIO DA SICREDI LC QUEBRAVA COM "PAGAMENTO DUPLICADO" — ✔ PUBLICADO em 13/12 (sem migração)

Pedido escrito dele (ensaio falhou 3× às 14h40: `uq_pagamento_por_parcela`,
parcela 45, TED de R$ 895,24 em 08/06/2026). Três itens, feitos em fila.

**1. A causa e o caso.** A sincronia nunca casa título do OMIE com título que
já existia no ERP (só pelo vínculo dela) e cada parcela do OMIE vira um título
de UMA parcela — então não era (a) nem (c): era **(b), título do OMIE com duas
baixas**, as duas indo para a mesma parcela, que só aceita um pagamento (062).
A SP não dá para ver daqui (sem acesso ao banco de produção); depois do deploy
o próprio ensaio a nomeia — agora o título entra certo, e se algo não couber
vira aviso com a SP. **O conserto:** cada baixa ganha a sua parcela (a de valor
igual, senão a de vencimento mais próximo); pagamento menor que a parcela a
divide em duas (a paga e o resto em aberto) — é o "pago em partes" que o modelo
permite; parcela já paga pelo ERP não ganha segundo pagamento: valor e dia
iguais → a baixa só se liga ao pagamento existente (vínculo com assinatura
CASADA, que nunca apaga o pagamento do ERP se a baixa sumir do OMIE); diferente
→ aviso. E **cada título roda no seu ponto de retorno**: o que quebrar vira
aviso "SP X: não entrou nesta rodada — motivo", e a rodada segue.
`_parcelas`, `_acertar_parcelas`, `_baixas` em `core/titulos/sincronia_omie.py`.

**2. Rodada pendurada e "tentativa 3".** Depois do erro a sessão ficava
quebrada e o registro do erro falhava — a rodada ficava sem fim. Agora: a
rodada é gravada no histórico assim que começa, o erro desfaz a sessão antes de
ser escrito, e **toda rodada aberta é fechada quando a próxima começa** (as três
de hoje se fecham no primeiro ensaio depois do deploy). Na fila de trabalhos
(`core/comum/tarefas.py`, arquivo comum): erro de DADO (regra recusada, chave
duplicada, valor inválido) não volta para a fila — vale para todo trabalho.

**3. A rodada das 14h28.** O relógio disparava a rodada de qualquer hora depois
das 6h40 se o dia ainda não tivesse uma, e ele recomeça do zero a cada
publicação — a publicação das 14h28 disparou a rodada "perdida". Agora só na
janela das 6h40 às 7h (antes das batidas do ponto); perdeu, fica para o dia
seguinte ou para a tela. Não há mais rodada automática fora da hora.

### 13/12/2026 (noite, 2) — PIPEFY EM LOTE NA SINCRONIA — ✔ PUBLICADO em 13/12 (sem migração)

Ele: *"como é que vai ser as chamadas de API do Pipefy? O ideal é que não seja
uma por uma."* Não era: a busca de anexos da sincronia fazia UMA chamada por
card (até 40 por rodada, com 0,25 s de espera entre elas = 10 s parados).
`pipefy_cards.buscar_cards` passou a pedir 25 cards por chamada (apelidos do
GraphQL): 40 cards = 2 chamadas. Card apagado faz o Pipefy recusar o lote; aí
só aquele lote é refeito um a um. Vale também para a importação de cards do
ERP (`trabalhos.py`), que usa a mesma função. O que continua sendo um por um:
o DOWNLOAD de cada arquivo anexo (cada um tem o seu endereço — não há como
juntar). Os módulos do Análise de SPs, BaixaBradesco e o cliente Pipefy do ERP
já buscavam em lote; a Emissão de NFS-e busca um card por nota (é uma nota por
vez, não cabe lote).

### 13/12/2026 (noite) — NOMES DO OMIE DE VOLTA + CONTA DESDOBRADA ESCOLHIDA PELO SISTEMA — ✔ PUBLICADO em 13/12 (sem migração)

**Nomes.** Ele: *"não sei por que o Claude Code criou essa nomenclatura tão
diferente do que vínhamos usando. Isso não é bom (…) O nome antigo já atende,
não? Fica mais fácil pra operar."* 33 contas voltaram ao nome do OMIE (4.3.01
"Despesas com Transporte" e as 32 em que o nome do OMIE tem o mesmo sentido —
Receita de Obras, Fundo Fixo, Encargos Sociais FGTS, Taxas, Tarifas Bancárias
e IOF…). Onde o nome do OMIE enganaria (Bonificações, Seguro de Vida,
Consultoria, Cesta Básica, Imposto de Renda, Aportes BWS, Fretes e Postagens,
Despesas com Alimentação…) e onde a conta junta dois nomes (Férias e 13º),
**ficou o nome do ERP — decisão dele: "pode manter"**. Os nomes anteriores
ficaram em APELIDOS. A 4.3.01 passou a cobrir também a van/ônibus da equipe.

**Conta desdobrada.** Pergunta dele: com categoria do OMIE que vira várias
contas, como a sincronia decide? E a regra: *"eu não posso perder tempo fazendo
isso. Aí você tem que fazer ou a IA tem que fazer."* `core/titulos/desdobrar.py`
escolhe, nesta ordem: (1) REGRA — palavra na descrição do lançamento no OMIE
("cesta", "RPA", "multa", "passagem"…) ou dado do título (credor pessoa física
→ RPA; ferramenta acima de R$ 1.200 → bem durável); (2) HISTÓRICO do credor
entre as contas candidatas; (3) IA, só entre as candidatas, **só no título
novo e nunca no ensaio**; (4) nada resolveu → conta padrão e fila "Revisar
categoria", como antes. Decidido pelo sistema sai da fila e fica na trilha do
título (evento CATEGORIA_ESCOLHIDA, com o motivo). Custo: zero chamada de rede
nos casos 1 e 2; no máximo UMA chamada de IA por título novo das 14 categorias
desdobradas, e nenhuma nas rodadas seguintes.

Depois do deploy: reinstalar o plano (nomes).

### 13/12/2026 (tarde) — DIVIDENDOS, APORTE NA CONTA DA OBRA, BOTÃO "PAGAMENTO DEVOLVIDO", EXPLICAÇÃO EM TODA CONTA — ✔ PUBLICADO em 13/12 (sem migração)

**O que espera dele:** (1) o "pode publicar"; (2) depois do deploy,
**reinstalar o plano** e **reinstalar o de-para padrão** de novo (criam 1.5.01 e
9.3.07 e passam a sugerir Dividendos e a ENTRADA do Aporte BWS).

**As decisões dele, com as palavras dele, e o que foi feito:**

- **Dividendos recebidos** — *"isso é possível acontecer. Não é comum, mas é
  possível."* Conta nova **1.5.01 Lucros e dividendos recebidos**, no subgrupo
  novo 1.5 "Participações em outras empresas" (receita, entra na DRE, mas fora
  da receita de obra). O de-para "Dividendos Recebidos" → 1.5.01 voltou.
- **Aporte BWS** — *"um é saída e outro é entrada. E é o mesmo recurso (…)
  veja aí qual é a melhor forma de fazer, inclusive em termos de
  nomenclatura."* Ficou: SAI da conta da BWS em **9.3.03** (obra própria) ou
  **9.3.04** (parceria); ENTRA na conta bancária da obra em **9.3.07 Aporte da
  BWS recebido na conta da obra** (nova). As duas fora da DRE; somando as duas
  contas bancárias, o aporte se anula. **Por que NÃO é "transferência entre
  contas" (9.9):** a transferência é neutra e some dos relatórios, e o que ele
  quer ver é quanto a BWS pôs em cada obra — em parceria isso é a parte dela no
  negócio. Aporte do PARCEIRO entrando na conta da obra continua em 9.3.02. No
  de-para, `NA_ENTRADA_VAI_PARA` leva "Aportes BWS" de código 1.x para 9.3.07
  (`SEM_CONTA_NA_ENTRADA` ficou vazio). Movimentações ganharam os tipos
  `APORTE_CONCEDIDO_PARCERIA`, `APORTE_BWS_NA_OBRA` e `PAGAMENTO_DEVOLVIDO`.
- **Pagamento devolvido, total ou parcial** — *"senão não atende todas as
  possibilidades"*. Botão **↩ Pagamento devolvido** na lista de títulos, ao
  lado de Reclassificar (permissão `reclassificar`, escopo do título). Pede
  quanto voltou, o dia, a conta em que entrou e o motivo. Efeito: a parte
  devolvida sai das linhas de custo do rateio (na proporção de cada obra, o
  centavo do arredondamento na maior) e vira linha **9.1.04** na mesma obra;
  cria a movimentação de ENTRADA em 9.1.04 na conta escolhida; registra na
  trilha do título o rateio antes e depois. Saída e volta ficam na mesma conta,
  fora da DRE, e se anulam; só o que de fato foi gasto continua como custo.
  Recusa: valor acima do que ainda pode voltar, título não pago, motivo vazio
  e **título espelhado da sincronia** (esse se registra no OMIE enquanto a
  sincronia durar). `core/titulos/ajustes.py::pagamento_devolvido`.
- **Explicação de cada conta** — *"o que significa cada coisa dessa é
  importante estar registrado (…) revisa para poder instruir melhor o operador
  financeiro."* 32 contas que tinham explicação curta ou nenhuma ganharam texto
  completo (quando usar, quando NÃO usar e qual a conta vizinha certa). Teste
  novo: nenhuma conta do plano com explicação abaixo de 60 letras. O texto
  aparece no Plano de contas e no lançamento — é o "manual" que ele pediu.

**Defeito achado pelo teste, antes de chegar a ele:** a segunda devolução no
mesmo título não enxergava a primeira quando as duas corriam na mesma conexão
(lia a lista de rateio guardada). Corrigido lendo do banco.

**Conferido:** testes novos (`test_pagamento_devolvido_banco.py`, três do plano,
o de Aportes atualizado), suíte inteira com banco novo, e o botão dirigido no
navegador (R$ 1.000 pago, R$ 300 devolvido → 700 em custo, 300 em 9.1.04, uma
movimentação de entrada, sem erro na tela).

### 13/12/2026 — PLANO SEM "OBRA × SEDE", 9.1.04, SUGESTÕES NA SINCRONIA — ✔ PUBLICADO em 13/12 (MIGRAÇÃO 146: confirmar o botão)

**O que espera dele:** (1) apertar o botão da **146** (publicado em 13/12);
(2) depois do deploy, **reinstalar o plano** em Configurações — a janela de
confirmação mostra, ANTES, quantos títulos cada conta que sai tem (é a contagem
que ele pediu; daqui não há acesso ao banco de produção); (3) **reinstalar o
de-para padrão**, para os códigos do OMIE (2.01.73, 2.01.93) passarem a levar à
conta nova; (4) ✔ decididos em 13/12 à tarde: Aportes BWS de ENTRADA (9.3.07) e
Dividendos (1.5.01) — ver o item acima.

### 12/12/2026 — A SINCRONIA OMIE → ERP DA CONTA PILOTO — ✔ PUBLICADO em 12/12 (MIGRAÇÃO 145: confirmar que ele apertou o botão)

**O que espera dele:** (1) apertar "Aplicar atualizações do banco" (145) —
sem isso a tela da Sincronia avisa que falta a atualização;
(2) dizer QUAL conta corrente é a piloto e, se quiser, o saldo do banco no dia
de início; (3) na primeira rodada, traduzir as categorias e departamentos que
aparecerem e conferir o mês a mês contra o OMIE.

## 13/12/2026 — PLANO FINANCEIRO × SINCRONIA OMIE (pedido escrito do dono, quatro blocos)

O pedido veio num arquivo ("Pedido para o Claude Code — plano financeiro e
sincronia OMIE"), depois de ele revisar à mão as 115 categorias ativas do OMIE
da conta piloto **Sicredi LC** contra o plano do ERP. Regra dele: tudo o que é
dado mora no CÓDIGO (`plano_padrao.py`, `depara.py`), e reinstalar o plano não
pode desfazer nada.

### Bloco 1 — obra × sede deixou de ser separado no plano

Decisão dele: separar a mesma despesa em "da obra" e "da sede" não faz sentido;
**quem diz de quem é a despesa é o centro de custo do rateio** (a sede tem o
seu). **Revoga o item 6 de `PLANO_CONTAS_alteracoes.md`** ("casa de apoio em
3.3.04", "ART/RRT na 3.4.06") — anotado lá.

| Fica (nome novo) | Sai (aposentada, com destino) |
|---|---|
| 5.1.01 Aluguéis e condomínios | 3.3.04 |
| 5.1.02 Água e energia | 3.4.01 |
| 5.3.02 Combustíveis | 3.4.02 |
| 5.3.10 Fundo fixo — prestação de contas | 3.4.08 |
| 5.2.04 Cartórios, CREA, taxas, licenças e ART/RRT | 3.4.06 |
| 5.1.05 Limpeza (material e serviço) | 3.2.05 |
| 5.1.06 Segurança e vigilância | 3.2.07 |

- Nomes antigos (das que ficam e das que saem) em `APELIDOS`; a conta que fica
  aceita a **união** dos tipos de documento das duas; a descrição de uso diz
  "vale para obra e sede, quem separa é o rateio".
- **Reinstalar o plano agora SOMA tipos** (antes só preenchia lista vazia — a
  5.2.04 nunca ganharia o tipo da 3.4.06). Nunca tira tipo.
- As sete saem com **remanejamento já decidido** (`REMANEJAR_AO_APLICAR`): ao
  reinstalar, os lançamentos vão para o destino e a conta antiga fica inativa
  apontando para ele, com evento `SUBSTITUIDA` (quantos e onde). A regra geral
  ("conta com lançamento não some sozinha") continua para as outras.
- **`substituir_categoria` passou a levar TUDO**, não só a conta do título:
  rateio (é o que soma o custo da obra), itens, movimentações, itens de
  prestação, insumos, contratos de locação e de empreita, as traduções do
  Pipefy e da Sincronia, e libera no destino quem podia lançar na antiga.
  ⚠️ Era um defeito de antes: a "Aposentar conta" da tela deixava o rateio
  apontando para a conta morta.
- **Contagem de títulos por conta aposentada:** não dá para contar daqui (sem
  acesso à produção). A janela de "Instalar plano padrão" agora mostra, antes
  do "continuar?", quantos títulos cada uma tem (direto e só no rateio) e quais
  serão remanejadas — rota nova `GET /erp/api/config/plano/previa`.
- `conta_por_nome` segue a conta aposentada até a viva (sem isso, "Material p/
  Limpeza" acharia a 3.2.05 morta antes do apelido para a 5.1.05).

**O que dependia do grupo 3 — conferido:**

| Ponto | O que fazia | O que mudou |
|---|---|---|
| `duplicidade.py` D5 (recorrente) | subgrupo 3.3 ou nome com "alug"/"loca" | + código 5.1.01 explícito (não depende do nome) |
| `prestacao.py` (fundo fixo sem conta) | caía em 3.4.08 | cai em 5.3.10 |
| `enquadramento.py` (fundo fixo "já certo") | 3.4.08 ou 5.3.10 | igual (3.4.08 fica para títulos antigos) |
| `suprimentos/exemplo.py` (insumo "Material p/ Limpeza") | 3.2.05 | 5.1.05 — **arquivo da área Suprimentos** |
| `suprimentos/fora_do_fluxo.py` | subgrupo 3.1 (material) | nada: nenhuma conta de 3.1 mudou |
| custo da obra (pergunta ao assistente, relatório por obra) | natureza RESULTADO **pelo rateio, todos os grupos** | nada — certo como estava |
| **DRE gerencial** (`relatorios.py`) | linha "Custos" = grupos 2 e 3; "Despesas" = 4 a 8 | **NÃO mexido — decisão dele.** O RESULTADO do período não muda, mas aluguel de canteiro, água, combustível, fundo fixo, taxas/ART, limpeza e vigilância **passam da linha "Custos" para "Despesas"**. Ele pediu aviso antes de mudar |

### Bloco 2 — pagamento devolvido e valores de terceiros (fluxo, fora da DRE)

- **9.1.04 Pagamentos devolvidos** (FLUXO, tipo EXC) — despesa que NUNCA
  aconteceu; a 3.5.02 (abatimento, despesa que existiu) aponta para ela e
  vice-versa. A 9.1.03 não foi reaproveitada.
- **9.1.02** ampliada: vale também para recurso de terceiro que passa pela
  conta a pedido (entra e sai igual).
- De-para: "Pagamento Estornado"/"Estorno de Pagamento" → 9.1.04; "Entrada/Saída
  não Contabilizada" → 9.1.02.

**Como fica HOJE reclassificar o pagamento original quando o dinheiro volta**
(relatado, NÃO construído — pedido dele):
- Existe **Reclassificar** (`core/titulos/ajustes.py`): troca a conta de um
  título PAGO e conciliado sem mexer na baixa. Serve para a volta TOTAL: o
  título vai inteiro para 9.1.04 e a entrada do dinheiro é lançada em 9.1.04.
- ⚠️ **Trava:** Reclassificar recusa conta que não aceita o tipo do título. A
  9.1.04 aceita só EXC (como ele pediu) — um título de material (T1) ou de
  serviço (T2) **não pode** ir para ela. Decisão dele: 9.1.04 aceitar todos os
  tipos (lista vazia), ou Reclassificar ignorar o tipo quando o destino é FLUXO.
- **Volta PARCIAL não tem caminho simples:** o Reclassificar troca a conta do
  título inteiro e o rateio só por obra. O banco JÁ aceita conta por linha de
  rateio (`rateios.categoria_id`, e a DRE já respeita). **Proposta:** botão
  "Pagamento devolvido" no título pago, que pergunta o valor e a data da volta,
  divide o rateio (a parte devolvida vai para 9.1.04, mesma obra) e lança a
  entrada em 9.1.04 — o saldo da 9.1.04 fecha em zero sozinho.

### Bloco 3 — a Sincronia usa o que o ERP já sabe

- **Sugestão** (`depara.sugerir`, só LÊ — não abre pendência nem conta
  ocorrência, diferente de `resolver`). Ordem: tradução da BWS (USUARIO) →
  sem conta de propósito → mapa por nome → mapa por código do OMIE → tabela →
  apelidos do plano → nome parecido (≥ 86%). Conta aposentada é seguida até a
  viva.
- Na tela: select já vem com a conta e a marca **sugerido**; sugestão **não
  grava título** até confirmar; botão **"Confirmar todas as sugestões"** grava
  em `sincronia_omie_depara` (`veio_de_sugestao`) com evento
  `SUGESTOES_CONFIRMADAS` (uma linha por tradução). Tradução feita à mão também
  passou a ser auditada (`TRADUCAO_DEFINIDA`).
- **Departamento → obra pela sigla** (sem caixa, sem acento, sem o que vem
  depois de " · "); duas obras com a mesma sigla = não sugere.
- **Categorias 1:N** (`UM_PARA_VARIOS`, as 13 da lista dele): entram na conta
  padrão e vão para a fila **"Revisar categoria"** na própria tela, filtrável
  pela categoria do OMIE. A conta escolhida na revisão vale daí em diante (a
  próxima rodada não volta para a padrão). Não existia marca parecida no título;
  ela mora no vínculo da Sincronia (**migração 146**), e não em coluna nova de
  `titulos` (derrubaria o ERP antes do botão).
- **Sem conta de propósito, com motivo na tela:** Despesa com Cartão,
  Solicitação de Pagamento, Dividendos Recebidos, e Aportes BWS de ENTRADA
  (separado da saída pelo código do OMIE: "1." é entrada, "2." é saída).
- Select de obra mostra **só a sigla**; o nome comprido vai na dica.

### Bloco 4 — de-para

Serviços de Terceiros → 3.2.01 (+ revisar); Alimentação → 3.2.06 (+ revisar);
Fundo Fixo → 5.3.10; Material p/ Limpeza → 5.1.05; estornos → 9.1.04;
Entrada/Saída não Contabilizada → 9.1.02; Devolução de Aportes BWS → 9.3.05;
Aportes BWS de entrada sem conta; códigos 2.01.73 → 5.3.10 e 2.01.93 → 5.1.05.
**Reinstalar o de-para agora ATUALIZA a linha do código** (antes só inseria: o
2.01.73 continuaria levando à 3.4.08) e tira a conta do padrão antigo de quem
ficou sem conta de propósito. Tradução feita pelo usuário nunca é tocada.

### ⚠️ O que não foi verificado

- **A conta da Sicredi LC** ("todas traduzidas ou sugeridas menos quatro; 12
  departamentos sugeridos") não dá para conferir daqui — depende da cópia real
  do OMIE. A tela vai mostrar na primeira abertura depois do deploy.
- Quantos títulos as sete contas aposentadas têm em produção (ver acima).

### Arquivos de outras áreas mexidos (registrado em `HISTORICO.md`)

`routes.py` (4 rotas novas), `templates/erp_config.html` (prévia antes de
instalar o plano), `core/comum/uso.py` (classificação das ações novas),
`core/suprimentos/exemplo.py` (Suprimentos), migração 146.

### Verificação

- Suíte inteira com banco, de um banco novo: **RC=0**.
- Testes novos: sugestão sem confirmação não grava título; confirmação grava
  com auditoria; departamento pela sigla; 1:N marca revisar e a revisão vale na
  rodada seguinte; aposentadoria com título remaneja título + rateio, deixa a
  conta inativa apontando para o destino e guarda o evento, e reinstalar de novo
  não recria nem renomeia; Aportes BWS entrada × saída; testes do plano
  reescritos para a decisão nova.
- Tela percorrida no navegador (banco descartável): sugestões marcadas,
  "Confirmar todas" (5 de uma vez), select de obra estreito com o nome na dica,
  fila "Revisar categoria" com o título na conta padrão.

## 12/12/2026 — A SINCRONIA OMIE → ERP DE UMA CONTA, COM OS ANEXOS DO PIPEFY

### O pedido, com as palavras dele

> *"eu quero iniciar com apenas uma conta corrente (…) eu queria que houvesse
> uma sincronização entre OMIE e o ERP (…) as informações não estão somente no
> Pipe, nem somente no OMIE. São os dois em conjunto. Os títulos financeiros
> têm os anexos (…) dentro do Pipe. Mas a parte de conciliação bancária é feita
> no OMIE. Então vai ter alguns registros que não vão estar no Pipe, como (…)
> transferências, tarifas (…) vai manter essa sincronização durante alguns
> dias, talvez uma semana, 2 semanas, enquanto a gente vai validando tudo (…)
> o número do título, a gente chama de SP, e o número do registro no Pipefy
> (…) do Pipe, eu acho que é só a questão dos anexos."*

E o contexto que define o tamanho: a conta começou a ser usada **este ano**;
as outras obras continuam no OMIE e no Pipefy até terminarem, "provavelmente
ano que vem" ele encerra o OMIE e o Pipe para estas.

### O desenho (`core/titulos/sincronia_omie.py`, tela Financeiro › Sincronia OMIE)

- **Mão única, OMIE → ERP.** Durante a sincronia quem lança, paga e concilia é
  o OMIE; o ERP é onde se confere. Dois sistemas escrevendo no mesmo título
  seria divergência garantida.
- **A fonte é a cópia do OMIE que o Painel já mantém** (schema `painel`,
  atualizada toda madrugada pelo cron-job.org). **Custo de rede da sincronia:
  zero chamadas ao OMIE.** O único custo é o Pipefy: **uma chamada por card**,
  só na primeira vez que o título aparece (teto de 40 cards por rodada), mais
  o download de cada anexo.
- **O que vem:** os títulos da conta (e os pagos por ela), com retenções do
  OMIE (IR, ISS, INSS, PIS+COFINS+CSLL → PCC), rateio por departamento → obra,
  a baixa (data e valor reais do movimento), e os **movimentos sem título**
  da conta (transferências, tarifas, rendimentos) como movimentações.
- **A SP liga os três:** "SP12345" no OMIE → card 12345 no Pipefy (a mesma
  regra do link do Painel). Os anexos do card vão para o título.
- **Repetível:** `sincronia_omie_vinculos` guarda cada chave do OMIE e um resumo;
  rodar de novo pula o igual, atualiza o mudado e trata o que sumiu (título
  vira CANCELADO com o motivo; baixa e movimento saem, menos o já conciliado,
  que vira aviso).
- **Nada pela metade:** título sem tradução de categoria ou de departamento NÃO
  entra — vira pendência listada na tela até alguém traduzir (tabela
  `sincronia_omie_depara`; vale também o `codigo_omie` que o cadastro já tem).
- **O espelho não se paga pelo ERP** (`origem = OMIE_SINCRONIA`): fora da
  agenda de pagamentos, dos lotes e do casamento de comprovantes, e a baixa
  manual é recusada com o motivo. Senão alguém pagaria pelo ERP o que já está
  sendo pago pelo OMIE.
- **Ensaio:** roda tudo e desfaz — mostra o que mudaria.
- **Conferência:** mês a mês, o que entrou e saiu na conta segundo o OMIE
  (cópia) e segundo o ERP, com a diferença e o saldo dos dois lados a partir
  do saldo de abertura informado. É a tela da validação que ele quer fazer.
- **Todo dia às 6h40** (depois da cópia da madrugada, antes das batidas das 7h)
  uma rodada automática, pela fila de trabalhos (`trabalhos.py` registra).
- **O corte:** "Encerrar" desliga a sincronia e os títulos trazidos viram do ERP
  (`origem = OMIE`): voltam à agenda e aceitam baixa.

### ESCOLHA MINHA, para ele confirmar

1. **Número da SP no ERP = o documento do OMIE** ("SP12345"; parcela 2 de 3 vira
   "SP12345-002/003"). Não usa a numeração do ERP, para não colidir com ela.
2. **Tipo interno** sai da categoria (não muda número nenhum); título a receber
   usa o mesmo tipo do "Receber" do ERP.
3. **Forma de pagamento** pelo tipo de documento do OMIE (BOL→boleto, PIX,
   guia, débito; o resto TED) — **não conferido contra dado real**: ver na
   primeira rodada.
4. **Fornecedor que não existe no ERP é cadastrado** com o que a cópia tem
   (nome e CNPJ/CPF), sem conta bancária (o pagamento é no OMIE).
5. **Título vencido antes do "desde"** fica de fora (entra se o "desde" ficar em
   branco — o padrão, já que a conta é deste ano).
6. **Baixa feita por outra conta do OMIE** que não está no ERP: o título fica
   pago sem essa baixa, com aviso.

### ⚠️ Riscos e o que não foi verificado

- **Sem dado real do OMIE aqui.** O teste e a tela rodaram sobre uma cópia
  montada à mão com as mesmas colunas. O formato real (tipo de documento,
  status, departamento vazio) só aparece na primeira rodada — por isso existe
  o **Ensaiar**.
- **A cópia do Painel é de madrugada**: o que for lançado no OMIE durante o dia
  só chega no dia seguinte (ou depois de "Atualizar" no Painel + "Sincronizar
  agora" aqui).
- **Os anexos do Pipefy** não foram exercitados contra o Pipefy de verdade.
- **Editar no ERP um título espelhado** é perdido na próxima mudança vinda do
  OMIE — durante a sincronia, o OMIE manda.

### A GESTÃO DA RODADA (12/12/2026, segunda parte)

A pergunta dele, depois do "pode": *"existe alguma gestão em cima dela? (…)
tem que entender se está indo, se não está indo, se travou, se deu certo."*
Antes era um botão que segurava a tela até acabar. Agora:

- **A rodada vai para a fila de trabalhos em segundo plano** (a mesma das outras
  tarefas longas do ERP). A pessoa pode fechar a tela; a rodada segue.
- **A tela mostra ao vivo:** na fila / rodando, com barra "título 37 de 120",
  a etapa (títulos, excluídos, transferências e tarifas, anexos do Pipefy card
  k de K) e "último sinal há N s".
- **Travou?** Sem sinal há mais de 2 minutos, a tela avisa em vermelho que
  parece travada. A fila também recupera sozinha o trabalho órfão (10 min).
- **Deu certo / deu erro:** o resumo aparece no fim; o histórico de rodadas
  mostra ✅ terminou, ❌ deu erro (com o erro), ⏳ rodando, ⚠️ interrompida
  (o serviço reiniciou no meio), e quanto tempo levou.
- **Uma de cada vez:** apertar de novo com uma rodada na fila mostra a que já
  está lá, em vez de abrir outra.
- **Cópia do OMIE velha:** se a cópia do Painel tem mais de 30 h, a tela avisa
  (o cron da madrugada falhou e a sincronia estaria trazendo dado velho).
- ⚠️ **A fila tenta de novo uma rodada que falhou, até 3 vezes** (é regra da
  fila). Aqui é seguro — a rodada é idempotente —, mas o histórico pode mostrar
  ❌ seguido de ✅.

**Mudança de desenho que veio junto, e por quê:** a rodada DE VERDADE deixou de
rodar dentro de um ponto de retorno — cada título gravado fica, e uma rodada
que cair no meio é completada pela seguinte (vínculo + assinatura impedem
duplicar). Sem isso o andamento não podia aparecer ao vivo: o sinal de vida da
fila grava no banco, e gravar fechava o ponto de retorno. O **Ensaiar**
continua num ponto de retorno e desfaz tudo; por isso ele só dá sinal no
começo e no fim (é rápido, só lê a cópia).

**Defeito achado e corrigido no filtro "desde":** com data de início, só
entravam títulos com vencimento a partir dela. Ficavam de fora o que está **em
aberto** com vencimento anterior (atrasado) e o que **venceu antes mas foi pago
depois**. Agora entram: vencimento ≥ início, OU ainda em aberto, OU pago a
partir do início. Fica de fora só o que já estava pago antes do início.

**Resposta dada a ele: entram TODOS os títulos**, não só os pagos — a pagar
(como APROVADO, fora da agenda de pagamentos do ERP), pagos com a baixa,
parcialmente pagos, a receber e cancelados.

**Defeito que só a tela mostrou:** um trecho do JavaScript do histórico
(cifrão seguido de duas chaves) era lido pelo Jinja como expressão dele e a
página caía com erro 500 — com a suíte inteira verde. Corrigido, e criado
`tests/test_telas_compilam.py`, que compila todas as telas do ERP.

### Arquivos de outras áreas mexidos (registrado em `HISTORICO.md`)

`routes.py` (aba nova no menu Financeiro, 7 rotas, filtro na agenda de
pagamentos), `core/comum/trabalhos.py` (registra a rodada diária), e leitura
— só leitura — do schema `painel` (área Painel OMIE).

### Verificação

- `tests/test_sincronia_omie_banco.py`: 12 testes com banco (+3 da gestão:
  fila e uma de cada vez; travada sem sinal; o filtro "desde") (ensaio não grava;
  título, IR, rateio, baixa e movimentos fiéis; rodar de novo não duplica;
  mudança no OMIE chega; excluído vira cancelado; tradução destrava;
  espelho não se paga; conferência bate; encerrar devolve ao ERP).
- Tela percorrida no navegador contra banco descartável: configurar, traduzir,
  ensaiar, sincronizar, conferência com diferença zero; título nas
  Solicitações e fora da agenda de pagamentos.


### 02/12/2026 — (feito pelo chat de Obras, a pedido do dono) Bomba de calendário na soma dos quadrinhos

`test_todos_os_quadrinhos_saem_da_mesma_conta` passou a falhar sozinho, e
estava vermelho na `main`: o ajudante `_titulo` criava a parcela com vencimento
**fixo** em `01/12/2026`. No dia 02/12 essa data virou passado, os 40 títulos
"aprovados" do teste passaram a contar como **atrasados**, e a conta deu 41
onde esperava 1.

Não é defeito da soma — `somar_titulos` estava certo. O vencimento padrão
passou a ser `hoje + 30 dias`, que é o que o teste sempre quis dizer ("não
vencido") em qualquer dia em que ele rode. Quem precisa de vencido continua
passando a data, como o caso do BLOQUEADO já fazia.

⚑ É a **sexta** desta família em dois dias. A regra geral foi para o
`CLAUDE.md` › "Antes de commitar": em teste, data é sempre relativa a hoje.

### 27/11/2026 (2) e (3) — CONTRATO GERADO E ASSINADO, CONTRATOS DA OBRA, EMPREITEIRO PELO DOCUMENTO — ✔ PUBLICADO

Publicado na `main` em 27/11/2026 com o "pode" dele. **Tem a migração 132** —
avisado para apertar "Aplicar atualizações do banco" no mesmo momento.
✔ **Ele confirmou em 12/12/2026 que aplicou a 132** — a assinatura pelo sistema
está no ar. Pendências que continuam com
ele: advogado no texto do contrato, contador na retenção de INSS de PF, e se
quer limitar quem pode assinar por cada empresa.

### 27/11/2026 — O FINANCEIRO NO PORTAL E A REGRA DOS CAMPOS — ✔ PUBLICADO

**Publicado na `main` em 27/11/2026**, com o "pode" dele (*"não tem nada
rodando, pode publicar"* — a pergunta da carga do painel e do Análise de SPs
já foi respondida neste dia). **Sem migração.** Suíte inteira com banco de
verdade verde (só `test_chave_de_segredos[lixo-no-fim]`, que falha igual sem
esta mudança por falta da chave no ambiente de teste).

**O que espera dele:**
1. Revisar `PLEITOS_FINANCEIRO.md` (o mapa de tipos, subtipos, campos e
   condições). Ele pediu exatamente isso: *"faça um mapeamento dos tipos,
   subtipos e campos e condições para que eu possa revisar a lógica"*.
2. Responder as decisões marcadas **ESCOLHA MINHA** abaixo.
3. Testar no portal como administrador (só ele vê a área por enquanto).

---

## 27/11/2026 (3) — O EMPREITEIRO PELO DOCUMENTO (Cartão CNPJ, RG, CNH)

Ele: *"vamos usar a mesma lógica de todo o resto do ERP, que é a importação de
informações a partir da leitura dos documentos (…) utilizar um cartão CNPJ,
uma identidade, RG."*

- **Bloco "Empreiteiro"** no cadastro do contrato (portal e ERP, a mesma peça em
  `_contrato_gerado.html`): pessoa física ou empresa; procura quem já está no
  cadastro (abre preenchido); joga-se o documento no alto — RG/CNH/comprovante
  pelo MESMO leitor da admissão (`documentos_de_pessoa.ler_varios`), Cartão
  CNPJ pelo MESMO leitor das empresas (`arquivo.leitura`) — e ele preenche
  CPF/CNPJ, nome, RG, endereço, telefone e e-mail, tudo editável.
- **Ao cadastrar o contrato**, o empreiteiro é criado ou COMPLETADO com o que foi
  conferido, e os documentos lidos ficam arquivados no cadastro dele
  (`core/titulos/empreiteiro.py`). Substituiu a caixinha "Prestador" do ERP e a
  busca de credor do portal — **é a mesma porta, agora com o documento dentro.**
- **O RG SAIU no mesmo dia.** Ele: *"quando eu falei RG, na verdade eu me
  referi a documento da pessoa de maneira geral (…) o documento para se fazer
  esse tipo de coisa é o CPF e CNPJ."* Quem identifica é o CPF/CNPJ; qualquer
  documento da pessoa serve para a LEITURA (dele saem CPF, nome, endereço) e
  fica arquivado no cadastro. Não há campo de RG nem RG no contrato.
- O dado do credor é procurado pelo **CPF/CNPJ**, não pelo número interno — a
  vigia de escopo pegou: número em sequência no endereço permitiria varrer o
  cadastro de credores.
- Testes: 5 novos em `tests/test_contrato_assinatura_banco.py`. Percorrido no
  navegador (preencher à mão, escolher do cadastro, RG no texto). **A leitura
  com a IA de verdade não foi exercitada aqui** (sem a chave) — dublada no teste.

## 27/11/2026 (2) — O CONTRATO DE EMPREITA GERADO E ASSINADO À DISTÂNCIA; OS CONTRATOS DA OBRA

**Publicado em 27/11/2026. Tem migração: 132** (`contrato_documentos` e
`contrato_assinaturas` — só tabelas novas, nenhuma coluna em tabela existente:
sem o botão apertado, contrato, aval e medição funcionam como antes; só a
assinatura pelo sistema fica indisponível, e a tela diz isso).

### O pedido e as decisões dele (no mesmo dia)

> *"a gente precisaria coletar uma assinatura (…) do empreiteiro (…) duas
> pessoas assinariam. Seria o de fora e um de dentro."*

| Pergunta | Resposta dele |
|---|---|
| quem assina pela empresa | *"uma pessoa do cadastro de colaboradores (…) só selecionar quem é (…) aproveitar já o telefone que tem lá"* |
| por onde vai | *"Vai ser o WhatsApp mesmo. WhatsApp e e-mail"* — e o WhatsApp do sistema **está ligado** (eu tinha dito que nascia desligado; ele corrigiu) |
| o texto | *"A parte jurídica do contrato você faz aí. Botar alguma coisa selecionável (…) e dê espaço também pra gente fazer a digitação (…) a IA deveria dar uma ajustada"* |
| quem acompanha | *"ele vê todos os contratos. Da obra. É aquela mesma lógica do ponto"* |
| fotos | *"fotos dos serviços, para poder demonstrar que aquele serviço está sendo executado"* |

### Como ficou

- **`core/titulos/contrato_assinatura.py`**: o texto-base (10 cláusulas, a partir
  do rascunho `MODELO_CONTRATO_EMPREITA.md`), 8 cláusulas para marcar (multa por
  atraso com o %, entregar limpo, não repassar, ajudantes identificados,
  equipamento emprestado com a lista, material do empreiteiro, nota a cada
  medição, autoriza fotos), dois prazos editáveis (pagar a medição em até X
  dias, aviso de rescisão), o espaço livre que a IA revisa (ela sugere e aponta
  risco — vínculo de emprego, contradição; a pessoa aceita ou mantém o dela).
  Os dados vêm do cadastro: a empresa é a da OBRA, quem assina é um colaborador.
- **O caminho:** cadastro (o documento nasce junto, na mesma gravação — se não
  puder ser gerado, o contrato também não fica) → aval (os links saem AGORA, e
  o contrato vai para **"Esperando as assinaturas"** em vez de vigente) →
  cada um abre `/erp/assinar/<link>` no celular, sem login, pede o código de 6
  dígitos (WhatsApp ou e-mail), confirma o CPF/CNPJ e assina com o dedo →
  com as duas, o PDF final (texto + registro de cada assinatura: hora, canal,
  IP, lacre SHA-256) vai para o arquivo do contrato e ele fica **vigente**.
  Contrato "já tenho assinado" continua como sempre (aval = vigente); no portal
  ele exige o documento anexado.
- **Defesas da página pública:** token de 24 bytes guardado só como resumo e
  trocado a cada reenvio; código vale 15 min, 5 tentativas, 5 códigos/hora;
  CPF/CNPJ conferido; lacre conferido no momento de assinar (texto mudado =
  recusa); teto por IP. Link inválido e vencido respondem igual.
- **Portal › aba Contratos:** todos os contratos das obras da pessoa (saldo,
  % medido, situação da assinatura com "reenviar o link", o texto do contrato,
  os documentos, e cada medição com os serviços, as observações e as fotos).
- **Medição:** foto e observação **por serviço**; com "exige foto", cada serviço
  medido precisa da sua foto (a foto vai como anexo da medição, com a legenda
  "Serviço: …").
- **ERP › Empreitas:** a mesma peça no "Novo contrato" (é UM arquivo,
  `templates/_contrato_gerado.html`, incluído nas duas telas) e o quadro da
  assinatura na ficha, com "reenviar o link".

### ⚠️ O que está escrito para ele ver

- **Validade jurídica**: é assinatura eletrônica (Lei 14.063/2020, MP
  2.200-2/2001 art. 10 §2º), aceita pelas partes na própria cláusula final — a
  mesma base do ponto e dos termos do DP. **Não passou por advogado.** O texto
  da cláusula de natureza civil não protege se a prática for de empregado.
- **Retenção de INSS** do empreiteiro pessoa física: não tratada — confirmar
  com o contador.
- **A busca de quem assina pela empresa** procura qualquer colaborador ativo
  pelo nome (devolve só nome e cargo). Não há lista de "quem pode assinar por
  qual empresa"; se ele quiser restringir, é uma marcação nova no cadastro.
- **A IA da revisão** usa a mesma chave da leitura de documentos
  (OPENAI_API_KEY) e conta no teto de IA de cada pessoa. Não exercitada aqui.

### Mexi em arquivo de outras áreas (registrado em `HISTORICO.md`)

`app/apps/mensageria/core.py` (tipo novo `erp.contrato_assinatura`, WhatsApp),
`tests/test_mensageria.py` e `tests/test_permissoes_rotas.py` (as listas
fechadas: o tipo novo por WhatsApp e as 5 rotas públicas da assinatura, com o
motivo escrito).

### Verificação

- 8 testes novos com banco (`tests/test_contrato_assinatura_banco.py`): o texto
  puxa o cadastro e as cláusulas, o caminho inteiro até vigente com PDF, código
  errado, CPF errado, texto mudado, reenvio invalida o link antigo, contrato sem
  documento continua vigente no aval.
- Percorrido no navegador (celular) contra banco descartável, com o WhatsApp
  gravando em arquivo: cadastro com o contrato gerado → aba Contratos → aval
  por outra pessoa → os dois links saem → cada um pede o código, confirma o
  documento e assina → "assinado pelas duas partes", PDF baixa → contrato
  vigente → medição recusada sem a foto do serviço, aceita com ela → a foto e a
  observação aparecem na ficha do contrato.

**Achado de passagem, de outra área:** desde as migrações 130/131 (chat do DP),
usuário **sem perfil cadastrado** não entra em lugar nenhum — nem ADMIN. É a
regra nova deles e está certa; anoto porque derrubou o meu teste no navegador
até eu dar perfil aos usuários de teste.

---

## 27/11/2026 — O FINANCEIRO NO PORTAL, E OS CAMPOS COERENTES NAS DUAS PORTAS

### O pedido, com as palavras dele

> *"Pedir Pagamento, Fundo Fixo, Medição de Empreita e o Cadastro dela, Cancelar
> um Pedido e uma forma de listar e visualizar todos esses lançamentos, devem
> estar disponíveis no portal. O Administrativo de Obra fará esses lançamentos.
> É importante revisar toda a lógica de condicionais dos campos (…) Não tem
> sentido por exemplo exibir campo de boleto quando o tipo de pagamento for
> pix."*

E, no meio do trabalho, duas mensagens que mudaram o tamanho dele:
*"a mesma lógica deve ser aplicada ao ERP também nos casos em que se mantenha
lançamentos em ambos lugares"* e *"essa lógica e condições dos campos nunca foi
revisada no ERP"*. Na véspera (26/11): *"vamos deixar ele ativo somente para o
administrador."*

### O desenho: UM catálogo, três leitores

`core/titulos/pleitos.py` é a fonte única dos pleitos do financeiro: as formas
de pagamento (o que cada uma pede), os subtipos de pagamento (tipo interno,
formas que servem, nº e data do documento, campos próprios, documentos
exigidos), o fundo fixo, o contrato e a medição de empreita, e o cancelamento.
Quem lê:

- **o portal** (`templates/erp_portal_financeiro.html`) desenha os formulários
  a partir dele, sem decidir campo nenhum;
- **a tela Lançar do ERP** recebe o catálogo em `/erp/api/lancamento/dados` e
  ganhou o campo **"O que está sendo pago"** — ele filtra as formas, nomeia e
  torna obrigatórios o nº e a data do documento, mostra a referência, a
  justificativa e a chave de acesso só onde servem, filtra as contas do plano
  pelo tipo e lista os documentos exigidos (cada arquivo agora diz o que é);
- **o servidor** confere pelas `conferir_*` nas DUAS portas — campo que não
  aparece para a escolha feita é DESCARTADO, obrigatório em branco é recusado
  com a lista do que falta.

`PLEITOS_FINANCEIRO.md` é **gerado** do catálogo
(`python -m app.apps.erp.core.titulos.pleitos`), e há teste que recusa o
arquivo diferente do código — mapa velho é revisar regra que não existe.

### O que a obra faz no portal (área "Financeiro", antes "Pagamentos")

| Pleito | Como grava |
|---|---|
| Pedir pagamento (7 subtipos) | rota própria `/erp/portal/api/financeiro/pagamento`, que leva os documentos **na mesma gravação** do título e passa por `_gravar_lancamento` — o MESMO caminho da rota do ERP (separado de `api_criar_titulo` para isso) |
| Fundo fixo | a rota do ERP `/erp/api/prestacao` |
| Contrato de empreita | a rota do ERP `/erp/api/empreitas` (nasce esperando o aval) |
| Medir empreita | a rota do ERP `/erp/api/empreitas/<id>/medicoes` + fotos |
| Cancelar | a rota do ERP `/erp/api/titulos/<id>/cancelar` (só o que é dele, sem dinheiro encostado) |
| O que pedi | `/erp/portal/api/financeiro/lancamentos` e `/titulo/<id>`: pagamentos, fundo fixo, contratos e medições numa lista só, com filtro, o detalhe, **por que está parado** e o cancelamento |

**Em teste: só o ADMIN.** `portal_financeiro.EM_TESTE_SO_ADMIN = True`; para
os demais a área continua aparecendo fechada, com o aviso de sempre. Abrir para
a obra é trocar para `False` — aí vale a ação `lancar`, que o administrativo de
obra já tem.

### O que mudou no ERP (é o que ele vai sentir)

- **Lançar:** "O que está sendo pago" é obrigatório; as formas e os campos
  seguem o subtipo; a conta do credor passou a ser **obrigatória** em Pix/TED
  (conta pendente serve — o beco de 22/09 continua resolvido pelo "+ Cadastrar
  credor"); os documentos exigidos são conferidos pela etiqueta de cada arquivo.
- **Empreitas › Novo contrato:** "por medição" exige a planilha de serviços,
  com unidade; "em parcelas" esconde a planilha e passa a pedir valor total e
  nº de parcelas (antes o valor era a soma dos serviços nos dois casos).
- **Empreitas › Medir:** o período passou a ser **obrigatório** — é ele que
  pega medir duas vezes o mesmo serviço (crítica M3).
- **Fundo fixo:** na prestação de **adiantamento** o período é obrigatório.

### ⚠️ Buracos de alcance fechados de passagem (não foram pedidos, mas são defeito)

- `_gravar_lancamento`: quem é da obra (`PERFIS_SO_PORTAL`) só lança em obra
  dele. O rateio não era conferido contra o alcance.
- `api_criar_prestacao`: a obra de cada despesa, idem.
- `api_empreitas` (POST): o contrato não conferia a obra contra o alcance.
- `empreita.listar`: para quem é da obra usava `obras_do_usuario`, que devolve
  "todas" para quem enxerga por autoria — o administrativo de obra via os
  contratos da empresa inteira. Passou a usar `obras_de_registro_sem_autor`.
- `/erp/api/lancamento/dados` continua devolvendo **todas** as obras e todos
  os credores (não toquei; quem é da obra não abre a tela, mas a API responde).

### Decisões — ESCOLHA MINHA, para ele confirmar

1. **Os subtipos do portal:** nota de material, nota de serviço, frete,
   pessoa física (RPA), conta de consumo, guia, despesa sem nota. **Só no ERP:**
   folha/encargos, financiamento, adiantamento a fornecedor. Locação fica no
   caminho da Locação (o enquadramento já recusa lançar por fora).
2. **Formas por subtipo** (o mapa tem a tabela): pessoa física só Pix/TED;
   guia só Guia; conta de consumo Boleto, Débito automático ou Pix.
3. **Documentos obrigatórios:** a nota (e o boleto, se a forma for boleto); o
   RPA assinado; a fatura; a guia; na despesa sem nota, recibo OU comprovante.
4. **Comprovante de cada despesa do fundo fixo continua NÃO obrigatório** —
   vira crítica para o financeiro, como já era (decisão dele de 07/09/2026
   trata a falta como problema de prestação de contas). Pergunta aberta.
5. **O portal não lança retenção.** O pedido nasce com o valor do documento;
   retenção (ISS, INSS do RPA) o financeiro acerta. No RPA isso quer dizer que
   o líquido do pedido sai maior que o devido até alguém ajustar.
6. **Cancelar** mantém o mínimo de 5 letras do motivo (regra de 12/09/2026).

### Verificação

- 28 testes novos em `tests/test_pleitos_financeiro.py` (regra, coerência do
  catálogo, mapa, área só do admin).
- Suíte das áreas tocadas com banco de verdade (Postgres local descartável):
  verde. Suíte inteira: ver o commit.
- **Percorrido no navegador**, em tamanho de celular, contra um banco
  descartável: Pix mostra a conta e esconde a linha digitável, boleto o
  contrário; credor sem conta → cadastra a chave na hora; sem a nota anexada →
  "Falta anexar: Nota fiscal"; com ela → pedido criado; aparece em "O que
  pedi", abre o detalhe e cancela. Fundo fixo de adiantamento sem período →
  recusado; com período → criado. Contrato sem unidade → recusado; com → criado
  esperando aval (e quem cadastrou **não** consegue aprovar). Medição sem foto
  e sem período → recusada; com → registrada. No ERP, o Lançar com os seis
  subtipos e o contrato "em parcelas" conferidos.
- **NÃO verificado:** a leitura de documento por IA (não há chave aqui) — o
  preenchimento automático pelo documento lido não foi exercitado de verdade.

**Conserto achado pelo próprio teste:** a conferência da medição pedia o
contrato no formulário, mas ele vem no endereço da rota — teria travado TODA
medição do ERP. Corrigido antes do commit.

⚠️ **Perguntar ao dono** se o que está escrito lá já aconteceu — o estado do
mundo muda entre uma sessão e outra, e ele é a única fonte disso.

---

## Decisões desta área

(vazio — a primeira decisão desta área entra aqui, com a data, o motivo e o que
ficou de fora)

---

## Incidentes

(vazio)
