# HISTÓRICO — AtualizaSPBotão

Memória desta área entre chats. Ler antes de mexer; atualizar antes de
encerrar. O que o módulo faz está no `README.md`.

## 29/12/2026 — O botão usa a conta de pagamento da obra

O Make manda a conta do Omie FIXA (7011); cada clique devolvia o título para ela. Agora
vale a conta da obra, pela mesma regra do lançamento: `processarnovasp/conta_da_obra.py`
(motivo e escolhas no HISTORICO de lá). Mudar a regra é mudar nos dois ao mesmo tempo.

## 24/12/2026 — SP REPETIDA E LINHA DE OUTRA SP SOBRESCRITA

**Publicado em 25/12/2026.** Suíte completa com uma única falha, que não é daqui:
`test_ferias_vencendo_aparecem_e_o_controle_informado_vale` (DP) quebra só em 25/12,
porque a conta cai em 29/02/2024; com o relógio em 26/12 passa. O dono autorizou.
**Ainda não conferido com SP de verdade** na planilha do Google.

**1. O botão também criava SP repetida**, pela mesma insistência cega do
ProcessarNovaSP. Agora usa `processarnovasp/gravacao_spsbd.py` (ver o HISTORICO de
lá). Procurar e gravar é um passo só por SP, e o botão é **recusado (409) enquanto a
SP ainda está sendo criada**. O Make repete a chamada recusada sozinho, 9 vezes, de
minuto em minuto (módulo 578 do cenário "Botão").

**2. Duas linhas com os dados da SP de baixo** (1433431095 e 1447261105, corrigidas à
mão). O que se apurou:

- **O defeito existe no código, provado em teste:** o número da linha era descoberto
  antes e usado depois, inclusive durante minutos de insistência com o Google fora.
- **O estrago combina com o botão:** o corpo que o Make manda vem com pagamento,
  agendamento e comprovante vazios, e o botão pula os vazios. Só ele e o Apps Script
  antigo (módulo 495, "Transferência de Recursos") gravam a linha quase inteira por
  número.
- **NÃO está provado que foi isso naquelas duas.** O Make guarda 30 dias, o carimbo
  foi regravado na limpeza e a planilha não tem histórico acessível. Atingir a linha
  de CIMA exige que uma linha tenha ENTRADO no meio da planilha entre achar e gravar;
  apagar linha produz o contrário. Quem inseriu não se sabe.

**Conserto (`_gravar_na_linha_da_sp`):** confere a linha logo antes, manda uma vez por
tentativa, procura a SP de novo antes de repetir, confere depois e **nunca regrava a
coluna A**. Custo por aperto: 4 leituras de poucas células a mais, 1 leitura da coluna
A inteira a menos.

**O que NÃO cobre:** a fração de segundo entre conferir e gravar. Se acontecer, a SP
atingida fica com o número dela e a página do botão diz qual é (apertar o botão nela
conserta). Não cobre quem grava por fora: Make, Apps Script e pessoas.

**Quem mais grava na SPsBD por número de linha:**

| Quem | Colunas | Confere antes? |
|---|---|---|
| BaixaBradesco | O, V, X, AG, AK | sim, a linha; insiste com o mesmo número se o Google falhar |
| ValidaSP | AH | não; relê só a AH, não de quem é a linha |
| Análise de SPs (fila, Agendar Banco) | poucas, por célula | não; lê a coluna A e grava em seguida |
| Análise de SPs (limpar repetidas) | APAGA linhas | sim, mas a insistência pode apagar DE NOVO (abaixo) |
| Make: Botão, Card Concluído, Baixa, Agendamento | O, X, AB, AG, AK… | não |

Nenhum desses grava a linha inteira, então nenhum explica as duas SPs.

⚠️ **Achado grave, NÃO consertado (área do Análise de SPs):** `repetidas_planilha.limpar`
apaga por número de linha dentro de `com_retry`. Se o Google apagar e responder erro, a
repetição apaga as linhas que subiram para o lugar: SPs boas. Não usar o botão "limpar"
até consertar.

---

## 21/12/2026 — O TRAVAMENTO QUE PAROU A EMPRESA, e a tranca sem prazo

**O que o dono viu:** "sistema ficou lento", e mais cedo o serviço **precisou ser
reiniciado**. Reiniciar era mesmo o único jeito rápido de soltar.

**A corrente inteira, na ordem:**

1. O Google respondeu **503 serviço indisponível** (quatro vezes no log de
   10:27 a 10:40). Externo, sem conserto do nosso lado.
2. Cada leitura de planilha **insiste 6 vezes**, esperando até 65 s entre elas
   (`emissaonf/gspread_retry.py`). Com o Google fora, UMA leitura leva minutos.
3. **Achar uma vaga livre custa 5 leituras** — `_reservar_slot` pergunta vaga por
   vaga (`LINHAS_DADOS = [4, 10, 16, 22, 28]`). São 5 idas ao Google só para
   descobrir onde escrever; com 503, são 5 × 6 tentativas.
4. ⚠️ **E tudo isso com a tranca da fila na mão.** `_SLOT_LOCK` era pedido com
   `with`, **sem prazo nenhum** — enquanto uma SP procurava vaga, nenhuma outra
   podia tentar. Uma delas *"esperou 131,1 s na fila da planilha de cálculo"*.
5. Cada SP esperando **segura uma LINHA DE ATENDIMENTO da web**. Seis esperando =
   as seis linhas tomadas = conciliação, ERP, portal, tudo na fila.
6. A pior chamada: **1.159,9 s (19 min 20 s)**, e ainda terminou em erro 500.
   Nesse tempo aquela linha teria atendido umas 1.700 telas.

### ⚑ O CONSERTO JÁ ESTAVA ESCRITO E DESLIGADO

`LOCK_WAIT_S = 30` existia neste arquivo desde sempre e **nunca tinha sido
ligado**. Alguém teve a ideia certa e não terminou. Agora a tranca é pedida com
`acquire(timeout=LOCK_WAIT_S)`, ajustável por `ATUALIZASP_ESPERA_FILA_S`, e
devolvida num `finally`.

**O que o prazo faz e o que NÃO faz, dito sem rodeio:** ele **não** acelera quem
segura a tranca — essa SP continua podendo demorar 19 minutos. Ele troca "as seis
linhas mortas por 20 minutos" por "uma linha morta por 20 minutos", e as outras
cinco voltam a atender, com recado claro para o Make em vez de silêncio.

⚠️ **O prazo pode recusar SP legítima em lote grande.** Com o Google saudável,
uma SP leva alguns segundos ali dentro; quatro ou cinco na fila já encostam nos
30 s. Se começar a recusar demais, subir `ATUALIZASP_ESPERA_FILA_S` no Render —
sem publicar nada. Foi escolhido 30 porque é o número que o autor original
escreveu e o dono aprovou.

### O que NÃO foi feito, e é a causa raiz

**A SP continua segurando uma linha de atendimento da web do começo ao fim.** O
certo é responder ao Make na hora e trabalhar por trás — aí planilha fora do ar
nunca mais derruba o sistema. Não foi feito porque muda o combinado com o Make,
e isso é decisão do dono.

**Também não foi feito:** procurar a vaga com UMA leitura do bloco inteiro em vez
de cinco. São 5× menos idas ao Google por SP — num lote de 30 SPs, 150 leituras
viram 30. Relatado ao dono em 21/12; ele mandou fazer só os dois consertos de uma
linha.

⚑ **FEITO no mesmo dia, na rota 1 — ver a seção seguinte.** O dono viu a proposta
e escolheu a rota do prazo.

---

## 21/12/2026 — ROTA 1: prazo no Google e UMA leitura no lugar de cinco

**Continuação direta do travamento acima.** Foram apresentadas duas rotas ao
dono; ele escolheu a **rota 1**, que não mexe em nada do combinado com o Make.
A rota 2 (responder ao Make na hora e trabalhar por trás) **ficou de fora por
escolha dele** — está descrita no fim desta seção, com o custo que a trava.

### O que mudou, e por quê

**1. Achar vaga custa 1 leitura, não 5.** `_reservar_slot` lia linha por linha
(`row_values` × 5). Agora lê a faixa inteira (`A4:V28`) de uma vez e ignora as
linhas de resultado que vêm no meio. **Efeito direto:** metade das idas ao
Google desta etapa somem (eram 8 chamadas por SP: 5 de busca + gravar + ler +
limpar; agora são 4). Num lote de 30 SPs, **150 leituras viram 30** — e a cota
do Google é dividida com todas as outras áreas.

⚠️ **Detalhe que quebraria em silêncio:** o Sheets **corta linhas e células
vazias do fim** da faixa pedida. Faixa toda vazia volta como lista vazia. Ler
"não voltou" como "ocupado" faria o botão recusar SP à toa — há teste para isso
(`test_faixa_cortada_pelo_sheets_conta_como_vaga_livre`).

**2. As re-tentativas do Google agora podem ter PRAZO.** Esta é a parte que
ataca os 19 minutos. `emissaonf/gspread_retry.py` ganhou
`with gspread_retry.prazo(60):` — dentro do contexto, quando a próxima espera
não cabe no que sobra do prazo, a re-tentativa **não acontece** e o erro do
Google sobe na hora. O botão embrulha nisso todo o trecho que fala com a
planilha de cálculo (`ATUALIZASP_PRAZO_PLANILHA_S`, padrão 60 s).

⚑ **O prazo é OPCIONAL e, por padrão, NÃO EXISTE.** Insistir seis vezes
dormindo até 65 s é o comportamento CERTO para trabalho de fundo (emissão de
nota, baixa de comprovante, ponto) — ali ninguém está esperando na tela.
Errado é insistir assim **dentro de um pedido da web**. Nenhum outro app mudou
de comportamento, e há teste guardando isso
(`test_sem_prazo_o_comportamento_antigo_continua_igual`).

⚠️ **Onde o prazo MORA, e por que não é numa variável do módulo:** o
`gspread_retry.py` é alcançável por dois nomes no monorepo (`gspread_retry`,
porque o emissaonf põe a pasta dele no `sys.path`, e
`app.apps.emissaonf.gspread_retry`). Dois nomes = duas cópias do módulo = duas
variáveis separadas, e quem pusesse o prazo numa cópia não seria ouvido pela
outra — falha silenciosa. O prazo é guardado na **classe do gspread**, que é
uma só. (Na subida de verdade só uma cópia é carregada; a proteção é para não
depender disso.)

**3. O BOTÃO INTEIRO ganhou teto, não só esta etapa.** Faltava metade do
conserto: o prazo de 60 s cobre a planilha de cálculo, mas o boleto/DDA e a
SPsBD também falam com o Google e também insistem seis vezes dormindo. Sem teto
no botão inteiro, o travamento voltaria pelas outras etapas com os mesmos 19
minutos. `executar()` agora roda debaixo de `ATUALIZASP_PRAZO_TOTAL_S`
(180 s, generoso de propósito — só morde na catástrofe). Prazo dentro de prazo
vale o mais apertado, então a etapa da planilha continua com os seus 60 s.

⚠️ **O que esse teto custa:** se ele morder no meio da escrita da SPsBD, a SP
fica pela metade. **Não é defeito novo** — a chamada de 1.159,9 s de 21/12
terminou exatamente assim, em erro 500 com estado parcial. O que muda é que
isso passa a acontecer em 3 minutos em vez de 19.

**4. A vaga é sempre devolvida, e o motivo de verdade sempre aparece.** A
limpeza da linha tem prazo próprio e menor (20 s), porque se o prazo principal
estourou a linha ainda precisa ser liberada — senão some das vagas em silêncio.
E a falha da limpeza é **engolida de propósito**, com registro em log de erro:
ela não pode esconder o erro que realmente aconteceu.

### O que isso custa, dito sem rodeio

- **Uma SP que hoje, com muita paciência, acabaria dando certo em 3 ou 4
  minutos passa a ser recusada em 1.** A pessoa aperta de novo. Com o Google
  devolvendo erro, insistir raramente resolve — mas é uma troca, não ganho puro.
- Se começar a recusar demais, os dois prazos sobem pelo Render sem publicar
  nada: `ATUALIZASP_PRAZO_PLANILHA_S` e `ATUALIZASP_PRAZO_LIMPEZA_S`.
- Pior caso medido no papel: a etapa da planilha cai de **~760 s para ~60 s** e
  o botão inteiro de **1.159,9 s (o medido em 21/12) para ~180 s**. Esses
  números **não foram medidos com o Google fora do ar de verdade** — só o
  próximo 503 confirma. O que foi medido são os testes: cada conserto falha
  quando é removido (prova feita um a um).

### Achado de passagem, NÃO consertado

**As cinco vagas da planilha não servem para nada hoje.** A tranca
(`_SLOT_LOCK`) serializa o trecho inteiro, então só UMA SP usa a planilha por
vez e ela sempre pega a linha 4. As cinco vagas são herança do Apps Script, que
não tinha tranca. Não foi mexido: mexer ali é desenhar de novo a etapa, e com a
leitura única o custo das cinco já virou zero.

### A rota 2, que o dono NÃO escolheu, e o que a trava

Responder ao Make na hora e trabalhar por trás — é a causa raiz de verdade. O
impedimento descoberto lendo o código: **este módulo só CALCULA as etiquetas do
Pipefy; quem as aplica é quem chamou a rota** (o Make, com a resposta). Se o
botão responde "recebi" antes de terminar, não há o que o Make aplicar — então
a rota 2 obriga **o sistema a passar a escrever no Pipefy sozinho**, um pedaço
de trabalho que sai do Make e entra aqui. É um passo da aposentadoria do Make
(`CLAUDE.md`), não um conserto de lentidão.

### O mesmo defeito, maior, em outra área

O **ProcessarNovaSP** tem a mesma forma e, no log de 21/12, segurou **quatro**
das seis linhas (765 / 439 / 401 / 75 s) — o botão segurou uma. O prazo criado
aqui serve lá sem mudança nenhuma: basta embrulhar o trecho. **Não foi feito** —
é outra área, e o dono não pediu.

---

## Pendente AGORA

1. **Publicado em 13/11/2026** (desligamento do Log, botão e SP nova; medição por etapa; recusa de clique repetido).
2. **Depois de publicar, ler no Render as linhas `[atualizaspbotao]`** do
   próximo botão lento: elas dizem a etapa que segura e se o clique se repetiu.
3. **Saber o que o dono quer mudar no botão.** Já se sabe que o "do Render" é
   este mesmo módulo (ver "Como o botão é disparado"); falta o objetivo do
   trabalho.
4. **Ver no Render, no próximo 503 do Google, se os prazos são bons.** As
   linhas a procurar: `desistiu da planilha de cálculo depois de N s` (botão) e
   `desistindo agora em vez de dormir` (camada do gspread). Recusa demais →
   subir `ATUALIZASP_PRAZO_PLANILHA_S` ou `ATUALIZASP_PRAZO_TOTAL_S`; ainda
   trava → baixar. Os três prazos mudam pelo Render, sem publicar nada.
5. **Levar o prazo para o ProcessarNovaSP**, que segurou quatro linhas no mesmo
   travamento. Outra área; depende do dono pedir.

## Como o botão é disparado (fonte: relato do dono, 24/09/2026)

**Pipefy → Make → Render.** A pessoa aperta o botão no card da SP no Pipefy;
o Pipefy dispara um webhook (aviso automático) para um cenário do **Make**; o
Make chama `/api/atualizaspbotao/executar` neste serviço do Render. O objetivo,
nas palavras do dono: levar as informações do card do Pipefy para o **Omie** e
para a planilha **Registros de SP** (abas `SPsBD` e `Log`).

Consequências:

- O "atualizaspbotao do Render" que o dono pediu para trazer **é este
  módulo** — não existe outro serviço.
- A senha da rota e as chaves do Omie ficam guardadas **no cenário do Make**.
- As etiquetas do Pipefy que este módulo calcula são, ao que tudo indica,
  aplicadas no card pelo próprio Make (este código não chama o Pipefy) — **não
  confirmado**.
- O dono **não conhece** o Apps Script de que o código foi traduzido. Ele deve
  ter sido o caminho usado antes de 25/04/2026; se o Make ainda aponta para ele
  em algum ramo do cenário, existem dois caminhos gravando a mesma SP — **não
  confirmado**.

## Linha do tempo (dos commits — fonte: `git log`)

| Data | O que mudou |
|---|---|
| 25/04/2026 | Tradução do Apps Script para Python (`99e769b`). No mesmo dia: pedido ao Omie corrigido para ficar igual ao cenário do Make.com; resposta passou a trazer a página HTML |
| 27/04/2026 | `Log` passou a usar `append_rows` (estourava o limite de linhas da aba); centro de custo `[]` deixou de virar linha no Log |
| 06/05/2026 | Centros de custo do Log passaram a ser tirados do rateio múltiplo quando vêm vazios |
| 13/05/2026 | Conserto automático "alterar → incluir" quando o Omie diz que o título não existe (erro Client-103); números com até 10 casas decimais |
| 22/06/2026 | Carimbo de data/hora de Fortaleza na coluna V da SPsBD |
| 24/09/2026 | README e este HISTÓRICO criados (nenhuma mudança de código) |
| 13/11/2026 | Escrita na aba `Log` desligada (pedido do dono); medição por etapa e recusa de clique repetido na mesma SP |

## 24/09/2026 — primeira sessão desta área

**Pedido do dono:** trazer para cá um "atualizaspbotao" que roda no Render.

**O que foi apurado:**

- O módulo **já existe neste repositório** desde 25/04/2026 e já está no ar
  em `/api/atualizaspbotao/executar`, no mesmo serviço do Render que roda o
  resto (`srv-d167o5qli9vc73cvq83g`, `CONTEXTO.md`).
- **Não há ramo** com esse nome aqui, e **não há repositório** com esse nome
  entre os que a conta do GitHub enxerga. A conta vê três: `aplicacoes`, `erp`
  e `app-bws`. Os dois últimos foram abertos e **não** contêm este código
  (`app-bws` é o encurtador de links de abril/2025; `erp` é o ERP antigo).
- O arquivo `main_atualizado.py` é o `main.py` que veio junto da tradução em
  abril — prova de que o código foi escrito fora e colado aqui. Ele não é
  usado por nada.
- A origem, pelos comentários, é um **Apps Script** (arquivos `.gs`) e um
  cenário do **Make.com**. É possível que o "do Render" seja, na verdade, um
  desses dois — ou este mesmo módulo.

**Pontos de atenção achados na leitura** (não corrigidos — só registrados,
porque não foram pedidos e mexem em produção):

1. **Senha vazia passa.** Se `ATUALIZASPBOTAO_SECRET` não estiver configurada
   no Render, uma chamada com `"secret": ""` é aceita. Com a variável
   configurada, não há problema. Conferir no Render que ela existe.
2. **A chave do Omie viaja em cada chamada** (`omieAppKey`/`omieAppSecret` no
   corpo). Quem chama a rota guarda a chave; ela não está no Render. Se a chave
   do Omie for trocada, é lá (no chamador) que se atualiza.
3. **Hora da aba `SPsDDA` em UTC.** A linha nova do DDA usa a hora do servidor
   sem fuso — no Render, 3 horas à frente de Fortaleza. A coluna V da SPsBD já
   foi corrigida para Fortaleza em junho; esta ficou para trás.
4. **Leitura da coluna A inteira.** Cada chamada lê a coluna A da SPsBD
   (~52 mil linhas) duas vezes e a do Log uma vez. É leve (uma coluna só),
   mas é o lugar a olhar se o botão ficar lento.
5. **Trava da planilha-calculadora vale por processo.** Funciona porque o
   Render roda 1 worker; com mais de um, dois botões simultâneos poderiam
   disputar a mesma linha.

## 13/11/2026 — aba Log desligada

**Pedido do dono:** "Desative a atualização da aba Log."

**O que mudou:** `sheets.py` ganhou `CONFIG['LOG_ATIVO'] = False`. Desligado,
o botão não abre a aba Log, não lê a coluna A dela e não grava nada; a SPsBD
segue igual. A página de resposta passa a dizer só "Banco de dados
atualizado". Para religar: `True` e publicar.

**Economia por clique** (contada num teste com planilha simulada, não medida
em produção): 3 a 4 chamadas ao Google a menos — abrir a aba, ler a coluna A
inteira do Log e 1 ou 2 gravações. Num clique típico com rateio, são ~16 a 17
chamadas ao Google no total, então ~20% delas. Em tempo, a estimativa é de 1
a 2 s a menos num clique de ~6 a 10 s; o maior peso continua sendo a espera
fixa de 2 s da planilha de cálculo e as chamadas ao Omie.

**Efeito colateral avisado ao dono:**

- Primeiro desligamento: só o botão. SP nova ainda entrava pelo
  `processarnovasp`.
- **No mesmo dia o dono pediu para desligar também a SP nova** ("não precisa
  mais"): `processarnovasp/sheets.py` ganhou `LOG_ATIVO = False`. `inserir_log`
  volta "pulado" sem abrir a planilha; na rota de transferência, o cálculo de
  rateio — que só servia ao Log — também deixou de rodar (uma passagem a menos
  na planilha de cálculo). Nas rotas padrão e pagamento futuro o rateio
  continua, porque alimenta o Omie e a checagem de duplicidade do boleto.
- **Resultado: nenhuma automação do Render escreve mais na aba Log.** Ela fica
  congelada no estado de 13/11/2026, a menos que outro escritor fora deste
  repositório (scripts do Google dentro das Análises, cenário do Make) siga
  gravando — não verificado.
- O `sync_logs` copia a aba Log para as planilhas "Análises de Pagamentos"
  (`docs/sync_logs.md`). Se ele estiver ligado, essas cópias também congelam.
  Se elas ainda são usadas, ficou como pergunta ao dono.

## 13/11/2026 — botão lento e disparando muito

**O que o dono mostrou** (log do Render, 18:39–18:40): três chamadas do botão
abertas ao mesmo tempo (78 s, 72 s e uma nova), uma terminando em **155 s**, e
as 4 linhas do serviço ocupadas — 3 delas pelo botão. Pergunta dele: "não sei
pq o atualizasp tá disparando tanto".

**O que o log não diz:** se as três chamadas eram da mesma SP (gente clicando
de novo porque a página demora) ou de SPs diferentes, nem em que etapa foram
os 155 s. O código não registrava nenhuma das duas coisas.

**O que entrou (ramo, não publicado):**

1. **Medição por etapa** — uma linha `[atualizaspbotao] SP N: terminou em X s —
   abrir planilha …, boleto …, planilha de cálculo …, SPsBD …, Omie …` por
   chamada; cada chamada ao Omie registra seu tempo e status; espera de mais
   de 1 s na fila da planilha de cálculo também é registrada (essa fila
   serializa todos os botões — um por vez).
2. **Clique repetido na mesma SP é recusado** enquanto a primeira chamada não
   termina: resposta 409 com a página "A SP N já está sendo atualizada.
   Aguarde…", sem tocar em planilha nem Omie. SPs diferentes seguem em
   paralelo. **Risco não verificado:** como o cenário do Make trata a resposta
   409 — o botão já devolvia 400/500 em erro, então o Make já recebe respostas
   de erro hoje; se o cenário estiver configurado para desligar após erros,
   o clique repetido conta como um.

**Suspeitas a confirmar com a medição:** Omie lento (cada chamada pode esperar
até 30 s, e o fluxo faz até 3 — cliente, inclusão, conserto automático) e a
fila da planilha de cálculo (espera fixa de 2 s por botão, um por vez).

**`sync_logs`:** o dono informou que o agendamento do cron-job.org **já
estava desligado**. A aba Log congelada não tem efeito nas "Análises de
Pagamentos" além do que já existia.

## 14/11/2026 — quem mais dispara o "atualizatitulo"

O dono viu chegar ao Make o aviso `{"id": "…", "acao": "atualizatitulo"}` no
gancho `hook.us1.make.com/ssvbu6…` e perguntou se outra aplicação do Render o
dispara. **Sim:** a ficha da SP no **Análise de SPs** tem o botão **"Atualizar"**
(`analisesps_ficha.html`), um link para `ANALISESPS_HOOK_OMIE?id=<SP>&acao=atualizatitulo`
— o mesmo formato. O endereço fica só na variável do Render (não no código);
se for o `ssvbu6…`, cada clique ali dispara o botão. O mesmo endereço vinha do
Streamlit do PC do dono, que pode ainda estar em uso. Além disso, os links dos
cards do Pipefy usam o mesmo padrão `?cardid=…&acao=…` (ver
`erp/DE_PARA_PIPEFY_DP.md`, outro gancho, do DP).

Como separar as origens no Make (ligar "Get request headers" no webhook): o
`Referer` diz de onde veio o clique — `aplicacoes.bwsconstrucoes.com.br/...`
é a ficha do Análise de SPs; `app.pipefy.com` é o card; vazio pode ser o
Streamlit, e-mail ou robô. Nada mudou no código do Análise de SPs (outra
área).

## 14/11/2026 — mais de 400 disparos num fim de semana

O dono procurou `ANALISESPS_HOOK_OMIE` no Render e **não encontrou** — logo o
botão "Atualizar" da ficha do Análise de SPs nem aparece, e não é a origem.
Mais de 400 disparos de sábado para domingo, com a empresa parada, não é gente
clicando: é automático. Suspeita principal, **não confirmada**: um ciclo — o
botão responde, o Make grava no card do Pipefy (etiquetas, código do Omie), uma
automação do Pipefy "campo atualizado → webhook" dispara o botão de novo.

**O que entrou (ramo):** pedido da mesma SP com os **mesmos dados** dentro de
15 minutos depois de uma atualização bem-sucedida devolve o resultado anterior,
sem tocar em planilha nem no Omie. Cada pedido grava uma impressão curta dos
dados no log (`SP N: pedido recebido (dados abc123)`), e cada repetição
devolvida, `pedido IDÊNTICO`. Isso protege o Omie e as planilhas, mas **não
para os disparos** — o Make continua gastando operações. A origem se corta no
Pipefy ou no Make.

**❌ Retirada antes de publicar (14/11/2026), decisão do dono:** a devolução
do resultado anterior para pedido idêntico em 15 min nunca foi ao ar. Motivo,
nas palavras dele: *"eu posso ter a necessidade de atualizar a mesma SP mais
uma vez em menos de 15 minutos"*. **Não recolocar.** Fica só a recusa do clique
enquanto a MESMA SP ainda está rodando (publicada em 13/11), que não impede
atualizar de novo logo depois de terminar.

**Descartado pelo dono (14/11/2026): não existe automação no Pipefy** — o
ciclo pelo Pipefy está fora. Restam: outro cenário do Make chamando o gancho,
o Streamlit no PC do dono, um Apps Script antigo com gatilho de tempo (o código
deste módulo foi traduzido de um), ou o próprio cenário reenviando. O
User-Agent do webhook no Make separa os quatro.

**Scripts do Google conferidos (14/11/2026):** os 16 projetos de Apps Script
avulsos do Drive da conta `contato@` foram baixados e lidos (só leitura) —
**nenhum** contém o gancho `ssvbu6…` nem "atualizatitulo", e nenhum chama
webhook do Make. O script original do botão ("FIN - Solicitações Financeiro -
Botão (SPsBD, Log, Boleto)") só recebe pedidos. Ficaram de fora os scripts
**presos a planilhas** (o Drive não os lista) — esses só aparecem em
script.google.com › Meus acionadores / Execuções.

**✔ Origem achada e desligada pelo dono (14/11/2026):** era um script do
Google com agendamento **de hora em hora** disparando o gancho. O dono desativou
o agendamento. Nome do script e se ele está preso a alguma planilha: não
informados. Se os disparos voltarem, procurar outro agendamento antes de
mexer no código.

**Para achar a origem, no log do Render:** se as linhas mostram as mesmas
poucas SPs voltando a cada poucos minutos, é ciclo; se são SPs diferentes e
antigas, é algo varrendo a base (outro cenário do Make, script). No Make, os
cabeçalhos do webhook (User-Agent) dizem quem chamou.

## O que precisa ser confirmado com o dono

Respondido em 24/09/2026: quem chama a rota (Pipefy → Make → Render) e que o
"do Render" é este módulo. O dono não conhece o Apps Script de origem.

Em aberto:

1. **O que se quer mudar no botão?** (o motivo de abrir esta área)
2. **No cenário do Make, o endereço chamado é só o do Render?** Basta abrir o
   módulo HTTP do cenário e ver se o endereço tem `onrender.com` (ou o domínio
   do serviço). Se aparecer `script.google.com`, o Apps Script antigo ainda roda.
3. **Quem aplica as etiquetas no card do Pipefy** — o Make, com o que este
   módulo devolve?
4. **Corrigir os pontos 1 (senha vazia) e 3 (hora da SPsDDA)** da lista de
   atenção acima?
