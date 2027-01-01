# HISTÓRICO — ProcessarNovaSP

Memória desta área entre chats. Ler antes de mexer; atualizar antes de encerrar.
O que o módulo faz está no `README.md` ao lado.

⚠️ **Este arquivo nasceu em 21/12/2026, depois do segundo travamento do dia.**
O módulo existia desde maio de 2026 **sem memória nenhuma** e sem linha na
tabela de áreas do `CLAUDE.md` — ou seja, nenhum chat era mandado ler nada antes
de mexer nele. Isso é parte da razão de o mesmo defeito do botão do Pipefy ter
ficado aqui meses depois de consertado lá.

---

#### 01/01/2027 — Contas misturadas, etapa 1: a regra única e a observação — publicado em 01/01/2027

`contas_misturadas.py` (novo, puro) é a regra única da mistura de contas — usada por todos os
pontos das próximas etapas. `core._executar_com_prazo` passou a chamar
`_observar_contas_misturadas` DEPOIS da SP criada (rotas padrão e parcelada; transferência fora):
só grava no banco da Análise de SPs o que a regra TERIA feito; nunca levanta, não muda card,
planilha nem Omie. Detalhes e decisões em `analisesps/HISTORICO.md` (01/01/2027).

## 29/12/2026 — A previsão nasce na conta da OBRA, não na 7011

**Publicado em 30/12/2026**, com o "pode" do dono. **Falta conferir no Omie de verdade:**
uma SP nova e um clique no Atualiza Título, em obra que não use a 7011.

**Pedido do dono:** *"todas as previsões de conta corrente estão indo para Bradesco
7011… Para cada obra existe uma conta de pagamento."*

**Causa:** o número da conta (`583772104`) vinha FIXO do Make nos três caminhos: SP
nova (3962373 → esta rota), botão Atualiza Título (643699 → `atualizaspbotao`) e SP
parcelada (3964665, módulos 48 e 195, que falam direto com o Omie).

**Conserto:** `conta_da_obra.py`, usado aqui e no botão. Obra → "Conta de Pagamento"
da aba C. Diários → "Código Conta Omie" da aba BaseBancos (planilha Bases de Dados
Pipefy). O número que o Make manda virou reserva.

**Escolhas:**
- SP rateada segue a PRIMEIRA obra do card (o título do Omie tem uma conta só); sem
  centro no card, a maior fatia do rateio múltiplo;
- obra sem conta, obra desconhecida ou planilha fora do ar NÃO impedem o lançamento:
  fica a conta que o Make mandou, com aviso `[conta_da_obra]` no log;
- obra que não está em "Centro de Custo" é procurada em "Código Primário", na mesma
  leitura. O card manda o nome AGRUPADO (`QUADRASBJD`, `CEIPETRO`) e a primeira coluna
  tem as obras separadas (`QUADRABJDHILDA`…): sem isso, elas ficavam na 7011 em vez da
  50024. Achado em 30/12/2026 conferindo com SPs reais. Grupo com contas DIFERENTES
  entre as obras não é adivinhado: fica a do Make, com aviso (hoje não existe nenhum);
- "Bradesco Aplicação" tem o mesmo número da conta corrente e é ignorada.

⚠️ **PARCELADA** (Make 3964665): os módulos 48 e 195 têm a 7011 fixa. O dono autorizou em
30/12/2026: rota nova `POST /conta-da-obra` (ver README), chamada UMA vez por compra, entre
os módulos 1 e 116; 48 e 195 passam a usar a resposta, com a 7011 de reserva. **O Make só
muda depois da rota no ar.** Tabela de contas dentro do Make foi descartada: seria uma
segunda lista, e obra nova cairia na 7011 em silêncio.

---

## 25/12/2026 — PARCELADAS: a linha passa a ser gravada por aqui (Make ainda NÃO trocado)

**Rota publicada em 25/12/2026. A troca no Make está PENDENTE**, com horário a combinar
com o dono. Até lá, parcelada continua podendo repetir.

**Decisão do dono:** o Make deixa de acrescentar a linha da parcela e pede a este
sistema, que confere antes. Nova rota `POST /gravar-parcela` (ver README).

**Escolhas:**
- o Make manda as células JÁ prontas, um campo por coluna. As contas (vencimento,
  autorização, chave Pix) continuam lá: refazê-las aqui seria outro projeto;
- formulário, não JSON: a descrição tem aspas e quebra de linha;
- sem conseguir conferir, NÃO grava e devolve erro. Quem repete é o Make, e a
  tentativa anterior pode ter entrado;
- parcela sem número de SP (o Pipefy não devolveu o card) entra como sempre entrou,
  sem proteção, com aviso no log. Provável origem das linhas "Parcela 2/2" sem número
  achadas em 24/12 — não confirmado.

**A troca no Make (cenário 3964665), só com o dono combinado:** os módulos 125 e 209
(Google Sheets, acrescentar linha) viram HTTP para esta rota, com os MESMOS valores,
letra por letra. São ponta de caminho: nada depende da saída deles. Manter os Breaks
126 e 210 (9 vezes, de minuto em minuto), que passam a ser inofensivos. Diferença
entre os dois: P vem do módulo 49 num e do 196 no outro, e o link (R) tem formato
diferente. Guardar a configuração antiga antes, para poder voltar.

**Ordem obrigatória:** publicar, conferir a rota no ar, trocar no Make, testar com
UMA parcelada de verdade.

---

## 24/12/2026 — SP REPETIDA NA SPsBD: o Google gravava, respondia erro, e insistíamos

**Publicado em 25/12/2026.** Suíte completa com uma única falha, que não é daqui:
`test_ferias_vencendo_aparecem_e_o_controle_informado_vale` (DP) quebra só em 25/12,
porque a conta cai em 29/02/2024; com o relógio em 26/12 passa. O dono autorizou.
**Ainda não conferido com SP de verdade** na planilha do Google.

**O que o dono viu:** 47 SPs com duas ou três linhas na SPsBD (limpas no mesmo dia).
As sete de 20 e 21/12 rastreadas no Make tiveram UMA execução cada, todas com a
chamada desta rota estourando os 5 minutos: a repetição nascia aqui.

**Causa:** o `append_row` da SP era repetido às cegas pelas duas camadas de
insistência. Repetir leitura é inofensivo; repetir ACRÉSCIMO de linha, não: num 5xx
a linha pode ter entrado.

**Conserto (`gravacao_spsbd.py`, usado também pelo botão):**

- cada tentativa manda uma vez só e, antes de mandar de novo, confere se a SP já
  entrou. Sem conseguir conferir, não manda;
- espera pelo menos 5 s antes de conferir (a linha pode estar entrando);
- 429 é exceção: o Google recusa ANTES de executar, então repete sem conferir;
- `vez_da_sp`: uma gravação por vez na mesma SP (prazo `SPSBD_ESPERA_VEZ_S`, 60 s).

Custo: uma leitura curta a mais por SP (as últimas 3.000 linhas da coluna A).

**O que continua podendo repetir SP, fora deste código:** o cenário do Make
"Processar SP Parcelado" acrescenta a linha ele mesmo (módulos 125 e 209) e tenta
até 9 vezes, de minuto em minuto, sem conferir; o "Novo Card" faz o mesmo por um
Apps Script para "Movimentacao" (907 e 924). E sobra uma fresta teórica aqui: o
Google confirmar a linha mais de 5 s depois de ter dado erro.

**Ficou de fora:** os acréscimos em SPsDDA e FalhaProcessar têm a mesma fraqueza
(linha repetida lá não vira pagamento). Se a SP já estava na SPsBD (reprocessada),
a linha NÃO é atualizada: quem atualiza é o botão.

---

## 21/12/2026 — CINCO DAS SEIS LINHAS DE ATENDIMENTO, por 13 minutos

**O que o dono mandou:** o log do Render das 13:34 às 13:42, depois de o sistema
ficar lento. Não foi o botão do Pipefy (consertado às 12:15 do mesmo dia, e sem
uma única linha nesse log). Foi esta rota.

**O que o log mostrava**, com as idades crescendo a cada aviso:

| 13:35 | 13:38 |
|---|---|
| 613 s | **778 s (13 min)** |
| 438 s | 603 s |
| 255 s | 419 s |
| 245 s | 409 s |
| 73 s | 238 s |

Cinco chamadas de `POST /api/processarnovasp/executar` ocupando cinco das seis
linhas. **O sistema não caiu** — o ponto e o diário de obras responderam normal
pela sexta —, mas era uma linha fazendo o trabalho de seis. Efeito em cadeia
visível no mesmo log: o ValidaSP remarcando *"SP não encontrada na SPsBD"* para
90, 180 e 300 s, porque as SPs que ele procura eram justamente as presas aqui.

### ⚑ A CAUSA PRINCIPAL SÓ APARECEU LENDO O CÓDIGO: insistência EMPILHADA

O `com_retry` deste módulo tenta **5 vezes**, com espera de até 65 s. E cada
chamada que ele faz ao Google **já insiste 6 vezes por dentro**, no patch do
gspread (`emissaonf/gspread_retry.py`), que vale para o monorepo inteiro.

**As duas camadas se multiplicam: até 5 × 6 = 30 tentativas para UMA leitura.**
Somando as esperas das duas, uma única leitura de aba passa de 6 minutos — e são
várias leituras por SP. Nenhuma das duas camadas sabia da outra.

⚠️ **Lição que vale para o repositório todo:** re-tentativa dentro de
re-tentativa não soma, multiplica. Ao embrulhar uma chamada que já tem
insistência própria, ou se tira uma das duas, ou as duas compartilham um prazo.

### Os três consertos

**1. Teto de tempo na rota inteira** (`PROCESSARNOVASP_PRAZO_TOTAL_S`, 180 s).
Usa o mesmo mecanismo criado de manhã para o botão
(`gspread_retry.prazo`), e **o `com_retry` daqui passou a olhar o mesmo
relógio** — sem isso, pôr teto só na camada de fora não adiantaria: a de dentro
continuaria dormindo. Passado o prazo, a espera não acontece e o erro sobe.

**2. Chamada repetida da mesma SP é recusada com 409.** Cópia do que o botão
ganhou em 13/11/2026 e esta rota nunca teve. Cada SP aqui leva minutos; se o
Make desistir de esperar e mandar de novo, a mesma SP roda duas vezes, **cada
cópia segurando uma linha de atendimento** — e ainda arrisca gravar duas vezes
no Omie. A SP sai da lista num `finally`, inclusive quando dá erro (senão uma
falha a bloquearia para sempre).

⚑ Vale só dentro de UM processo. Hoje o sistema roda com `--workers 1`, então
cobre tudo; com mais de um worker, deixa de cobrir.

**3. SPs que chegam juntas leem a mesma aba UMA vez.** O cache por tempo já
existia, mas a leitura acontecia **fora** da tranca: cinco SPs simultâneas davam
cinco leituras de aba inteira das MESMAS abas, na mesma conta do Google — o
caminho mais curto para estourar a cota por minuto e cair justamente nas esperas
de 30 e 65 s. Agora a primeira lê e as outras aproveitam.

⚠️ **E essa espera tem prazo** (`PROCESSARNOVASP_ESPERA_CARGA_S`, 20 s), de
propósito: tranca **sem** prazo em volta de uma leitura do Google é exatamente o
defeito que travou o botão de manhã. Estourado o prazo, quem esperava lê por
conta própria — volta ao comportamento antigo, nunca pior.

### O que isso custa, dito sem rodeio

- **SP que hoje terminaria em 5 minutos de teimosia passa a ser recusada em 3**,
  e alguém manda de novo. Com o Google doente, insistir raramente resolve.
- **Se o teto morder no meio da gravação, a SP fica pela metade.** Não é defeito
  novo: hoje, ao esgotar as 30 tentativas, ela já termina assim. O que muda é
  acontecer em 3 minutos em vez de 13.
- **Com o Google doente, a espera pela leitura de outra SP acrescenta até 20 s**
  antes de ler por conta própria. Com o Google saudável, corta 4 de 5 leituras.
- Os três prazos se ajustam pelo Render, sem publicar nada:
  `PROCESSARNOVASP_PRAZO_TOTAL_S`, `PROCESSARNOVASP_ESPERA_CARGA_S` e, do lado
  do botão, `ATUALIZASP_PRAZO_TOTAL_S`.

### O que NÃO foi feito, e continua de pé

**A causa raiz é a mesma do botão: a SP segura uma linha de atendimento da web
do começo ao fim.** O certo é responder ao Make na hora e trabalhar por trás.
Aqui o impedimento é menor que no botão (esta rota é chamada por subcenário do
Make e devolve só JSON, sem página para quem apertou), mas continua sendo mudança
no combinado com o Make — decisão do dono.

**Também não foi mexido:** as três leituras de aba inteira
(`get_all_values` em `lookups.py`, `boleto.py` e `pedidos.py`). O `CLAUDE.md`
desaconselha isso em aba grande. O conserto de hoje faz cinco SPs juntas
custarem UMA leitura em vez de cinco, mas essa UMA continua trazendo a aba toda.

---

## Pendente AGORA

1. **Publicado em 21/12/2026** (teto, recusa de repetida, leitura compartilhada).
2. **Ver no Render, no próximo aperto, se 180 s é um bom teto.** Linhas a
   procurar: `desistindo agora em vez de dormir` (as duas camadas),
   `chamada repetida recusada` e `aproveitada da leitura de outra SP`.
3. **Esta área não tem linha na tabela do `CLAUDE.md`.** Enquanto não tiver,
   nenhum chat é mandado ler este arquivo antes de mexer aqui. Relatado ao dono
   em 21/12/2026; é decisão dele, porque muda como ele organiza os chats.
4. **Medir quantas idas ao Google custa UMA SP.** Não foi contado: sabe-se que
   são várias (rateio, boleto, pedidos, Omie, Pipefy, SPsBD), não quantas.
