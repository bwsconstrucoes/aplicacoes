# BaixaBradesco — o robô que dá baixa nos comprovantes bancários

Este arquivo explica **o que a aplicação faz e como ela é**. O `HISTORICO.md` ao
lado explica **por que ela é assim** e o que já deu errado. Leia os dois antes de
mexer.

---

## Em uma frase

Chega o PDF do comprovante de um pagamento; o robô descobre a qual Solicitação
de Pagamento (SP) aquele comprovante pertence, dá a baixa do título no Omie,
marca a SP como paga na planilha, move o card no Pipefy, guarda o comprovante no
Dropbox e, se pedirem, avisa por WhatsApp.

Antes disso tudo era um cenário do Make.com montado peça por peça. A aplicação
substituiu esse cenário.

## Quem chama

| Quem | O que chama | Quando |
|---|---|---|
| Cenário do **Make.com** (comprovante que chega por e-mail) | `POST /api/baixabradesco/executar` → **vira linha na aba Comprovantes** e quem baixa é o processo dela (desde 24/12/2026) | a cada lote de comprovantes que chega |
| **Grupo de WhatsApp** (ponte da Mensageria, desde 18/12/2026) | pela fila da aba Comprovantes do Análise de SPs (mesmo caminho do arraste) | a cada PDF mandado no grupo; aparece na aba e o resultado volta no grupo |
| **cron-job.org** | `POST /api/baixabradesco/processar-fila-tardia` | de 5 em 5 minutos, para retomar o que ficou parado |
| Quem estiver investigando | `POST /api/baixabradesco/diagnostico` | quando um comprovante não casou e ninguém sabe por quê |
| Quem estiver investigando | `POST /api/baixabradesco/reprocessar-fila` | para tentar de novo o que falhou depois do casamento |
| Quem estiver investigando | `GET /api/baixabradesco/fila-resumo` | para contar a fila de falhas por situação |
| Quem estiver investigando | `GET /api/baixabradesco/conferir-omie` | para comparar a SPsBD com o Omie e achar baixa pela metade |
| Quem estiver investigando | `GET /api/baixabradesco/titulos-rebaixados` | para listar as SPs pagas por valor MENOR que o pedido — o estrago anterior à baixa parcial (duas leituras de planilha, **nenhuma** chamada ao Omie) |
| Monitor | `GET /api/baixabradesco/health` | sinal de vida |

### ⚑ OS TRÊS CAMINHOS DE ENTRADA TERMINAM NO MESMO LUGAR (24/12/2026)

A tela, o grupo de WhatsApp e o e-mail pelo Make hoje **todos** criam linha na
aba Comprovantes do Análise de SPs, e é o processo dela que dá a baixa. Antes, o
comprovante que chegava por e-mail era baixado dentro da própria requisição e
**não deixava linha nenhuma** — não dava para ver, reenviar nem responder nada
sobre ele.

Isso deixou de ser só conforto quando entrou a **baixa parcial**: a pergunta
"é baixa parcial ou o valor do título foi reduzido?" é feita NA TELA. Sem linha,
um comprovante que pagasse menos ficaria esperando resposta sem ninguém ver.

A baixa continua automática no caso de sempre. `opcoes.registrar_na_tela: false`
volta ao caminho antigo (baixa dentro da requisição, sem linha), para
diagnóstico. E se a tela não puder receber — banco fora do ar —, a rota cai
sozinha no caminho antigo: **perder uma baixa seria pior que não ter linha**.

Ninguém abre tela aqui: **não existe interface**. A aplicação só responde a
chamadas de máquina.

### ⚠️ O Make NÃO espera a baixa terminar — 17/11/2026

`POST /executar` responde **na hora**, com `recebido: true`, e a baixa continua
rodando no servidor. Quem quiser o resultado olha o **Telegram**: ao terminar,
o robô manda uma linha por comprovante (arquivo, página, valor, SP, o que
aconteceu).

Foi decisão do dono, e o motivo era concreto: a baixa de um lote grande leva
minutos, o módulo HTTP do Make desiste em 300 segundos e o cenário tem um
"break" que **remanda o lote inteiro** — o que fazia duas execuções do mesmo
arquivo rodarem juntas, ocupando duas das quatro linhas de atendimento do
serviço. Ele foi claro: *"no Make eu não preciso de resposta para cada baixa.
O cenário manda e acabou-se."*

Três coisas sustentam isso:

- **O lote é gravado em disco antes da resposta** e só sai quando a baixa
  termina. Se o trabalhador do gunicorn renovar no meio, o arquivo continua lá
  e o disparo periódico termina o serviço. ⚠️ Uma **publicação** apaga a `/tmp`
  inteira — contra isso não há proteção, e o Make não reenvia porque já recebeu
  "ok".
- **Lote repetido é recusado na porta** (`ja_em_andamento: true`), pela
  impressão digital dos arquivos. Nada é refeito.
- **No máximo 6 lotes ao mesmo tempo.** Acima disso a rota responde
  `recusado_por_lotacao` e pede para reenviar em alguns minutos.

**Isto vale SÓ para a rota.** Quem chama a função por dentro do serviço — a
tela do Análise de SPs e a fila de adiados — continua recebendo o resultado
completo, porque as duas dependem dele (uma para mostrar "baixado", a outra
para decidir se apaga o adiado). Nenhuma das duas ocupa linha de atendimento,
então nenhuma tem o problema que isto resolve.

Para acompanhar um lote em andamento: `GET /api/baixabradesco/fila-resumo`
traz `baixas_em_andamento` com os arquivos e há quantos segundos cada um roda.

### Página que não é comprovante — 18/11/2026

Comprovante pode sair em mais de uma folha. O boleto pago pelo **Sicredi** sai
em duas: a segunda tem só os telefones de SAC e ouvidoria do banco.

Agora a página é descartada **antes de tentar qualquer coisa** quando nada que
identifique um pagamento foi lido (valor, data, número da SP, autenticação,
código de barras, conta de origem, chave PIX, documento de quem recebeu) **e** o
texto é curto — até 400 caracteres. A folha 2 do Sicredi tem 106.

Isso economiza mais do que parece: por ser "não localizada", aquela folha fazia
o robô ler as **52 mil linhas da SPsBD** procurando uma SP paga com Omie
pendente. Em todo boleto do Sicredi.

⚠️ **A trava do tamanho existe para o caso contrário:** página cheia de texto
que o leitor não entendeu continua aparecendo como "não baixou", porque ali pode
haver pagamento de verdade.

**Página sem texto nenhum** (comprovante fotografado ou escaneado) também
aparece no relatório, com destaque: a aplicação **não tem OCR** e não lê imagem.
Antes de 18/11/2026 ela era pulada em silêncio absoluto — o pagamento não
baixava e ninguém ficava sabendo.

As duas aparecem no relatório do Telegram em linha resumida (`N página(s) de
rodapé ou continuação`), e na resposta em `paginas_sem_pagamento`.

### Ver a fila na linha do comprovante — contrato para a tela (28/11/2026)

Pedido do dono: *"deveria ter algo relacionado à essa fila na tela de
comprovantes. Uma coluna na própria linha avisando que tava na fila e ainda ia
baixar na planilha. Assim eu sei que aquela informação vai baixar corretamente
ainda, ou até forçar a baixa."*

**A tela mora no Análise de SPs**, que é outra área. O que mora aqui é a
resposta. Quem for montar a coluna usa estas duas chamadas:

**1. Consultar (só lê):**

```
GET  /api/baixabradesco/situacao?sps=123,456&secret=...
POST /api/baixabradesco/situacao   {"sps": ["123","456"], "secret": "..."}
```

No máximo 200 SPs por chamada. `conferir_omie=0` dispensa a leitura do registro
de comprovantes baixados (uma leitura a menos, e aí `omie_confirmado` vem
`null`).

Resposta, por SP:

| Campo | O que é |
|---|---|
| `omie_confirmado` | `true` se o Omie já aceitou a baixa (vem da `LogBaixaBradesco`); `null` quando não foi conferido |
| `na_fila` | tem pendência esperando reprocessamento |
| `etapas_pendentes` | `omie`, `sheets`, `pipefy`, `zapi` |
| `desistiu` | esgotou as tentativas (`FALHOU`): **não entra sozinho** |
| `pendencias` | uma por linha da fila: etapa, situação, tentativas, próxima tentativa, tipo de falha, arquivo, página, erro |
| `em_portugues` | **frase pronta para a coluna da tela** |

A frase já diz a coisa certa em cada caso — "Baixado no Omie. Falta a gravação
na planilha — está na fila e entra sozinho. Próxima tentativa às 14:10." ou
"DESISTIU de … Não vai entrar sozinho: force a baixa ou resolva na mão."

**2. Forçar a baixa de um comprovante:**

```
POST /api/baixabradesco/reprocessar-fila   {"sps": ["123"]}
```

Com `sps` (ou `sp`), o padrão inverte de propósito: **ignora a próxima
tentativa e inclui o que já desistiu** — é um botão apertado por alguém olhando
aquela linha. Sem `sps`, nada muda: a drenagem automática continua respeitando
o relógio e não insiste no que falhou cinco vezes.

Repetir é seguro: a consulta ao Omie devolve "já pago" e nada é pago duas vezes.

**O que a tela já tem e NÃO precisa pedir aqui:** se a planilha está "Pago" —
isso está no banco do próprio Análise de SPs. Esta rota responde o que só a fila
sabe.

**Custo:** uma leitura das colunas de controle da fila, mais uma da
`LogBaixaBradesco` quando `conferir_omie`. Não lê a SPsBD.

⚠️ **A resposta nunca traz a coluna N da fila**, que guarda o pedido original do
Make — com a chave e o segredo do Omie e os tokens do Z-API dentro.

### Folha da SomaPay: casa pelo arquivo de pagamento — 16/12/2026

O comprovante da folha é **sempre maior que a SP**: a SomaPay cobra **R$ 1,00
por colaborador** e a SP traz só o líquido. Por valor, nenhuma busca acha — e
por isso toda folha ficava "não localizada".

O que acha é o **arquivo de pagamento**: a chave Pix da SP traz
`PAYMENT_FILE_798104` e o comprovante traz o mesmo na Descrição. **Esta busca
roda antes das que dependem de valor**, porque identificador ganha de
semelhança — inclusive de uma SP cujo valor seja igual ao do comprovante.

A conta da taxa é **conferência**: diferença = R$ 1,00 × colaboradores (a
quantidade está na descrição da SP). Fechando, o título é levado ao **valor
pago** — folha + tarifa numa linha só. Não fechando, **não baixa**: fica
pendente com os números na mensagem.

⚠️ Na SP o número do arquivo não termina com separador: a chave é um código EMV
com campos colados. O tamanho vem nos dois dígitos antes do rótulo.

⚠️ A tarifa **não** entra como juros — decisão do dono em 16/12/2026. Ela some
dentro do valor do título, que passa a ser folha + tarifa. Ver o `HISTORICO.md`
se um dia a contabilidade quiser a tarifa separada.

### A execução é por fase, não por comprovante

Também de 17/11/2026, e pelo mesmo motivo (tempo): cada etapa trata o lote
inteiro de uma vez.

| Etapa | Custo por lote de 30 comprovantes |
|---|---|
| Planilha SPsBD | **3 idas ao Google** (eram 3 por comprovante = 90) |
| Pipefy | **6 mutations**, de 5 cards cada (eram 30) |
| Impressões digitais | **1 gravação** (eram 30) |
| Omie | **60 a 90 chamadas** — a API baixa um título por chamada, não dá para agrupar |

O que falha vai para a fila **sozinho**: um comprovante que o Pipefy recusou
não leva os outros quatro do mesmo pedaço junto.

### Senha de entrada

Todas as rotas conferem a senha `BAIXABRADESCO_SECRET`, que vem no corpo do
pedido (campo `secret`) ou no cabeçalho `X-BaixaBradesco-Secret`. ⚠️ **Se a
variável estiver vazia no Render, a porta fica aberta**: o código libera a
passagem quando não há senha configurada.

### O freio de mão: `modo_teste`

O padrão é **`modo_teste: true`** — o robô lê tudo, decide tudo e devolve o
relatório do que faria, **sem escrever em lugar nenhum**. Para valer, o Make
precisa mandar `modo_teste: false` explicitamente. Além disso dá para ligar e
desligar cada etapa: `executar_omie`, `atualizar_spsbd`, `atualizar_pipefy`,
`enviar_whatsapp`, `salvar_comprovante`, e escolher a pasta do Dropbox em
`pasta_dropbox`.

## De onde vêm os dados

**O comprovante** chega dentro do próprio pedido, de uma de duas formas: o PDF
codificado em texto (`base64`) ou um endereço para baixar (`url`). Baixa por
endereço tem teto de 50 MB — acima disso o pedido é recusado em vez de a
instância morrer de falta de memória.

Um PDF pode ter várias páginas, e **cada página é tratada como um comprovante
separado**.

**As bases de consulta** são três planilhas do Google, lidas uma vez por lote:

| Planilha / aba | Para que serve |
|---|---|
| **SPsBD** (aba `SPsBD`, ~52 mil linhas) | a fonte da verdade das SPs: valor, credor, conta, status, código de barras |
| **SPsAgendar** (mesma planilha) | as SPs que ainda estão na fila de agendamento |
| **BaseBancos** (planilha própria) | de qual conta bancária saiu o dinheiro e qual é o código dessa conta no Omie e no Pipefy |
| **LogBaixaBradesco** (aba na SPsBD) | o registro do que já foi processado, para não pagar duas vezes |
| **BaixaBradescoFila** (aba na SPsBD) | a fila de falhas para tentar de novo |

Da SPsBD o robô carrega só duas fatias, e não a planilha inteira:

- as SPs **a pagar e agendadas** (coluna O = `Pagar`, coluna AB entre
  `agendar`, `agendado` e `falhaagendar`) — é onde ele procura o comprovante;
- as SPs **já marcadas como pagas mas sem data de pagamento e com comprovante
  guardado** — são as que a planilha já resolveu e o Omie ficou para trás.

## Como ele descobre de qual SP é o comprovante

Esta é a parte onde um erro custa dinheiro: casar o comprovante com a SP errada
baixa o título errado. As tentativas acontecem nesta ordem, e a primeira que
resolver ganha:

1. **O número da SP escrito no comprovante** (o campo "Descrição"). É o caminho
   mais confiável. Um cuidado: o QR Code do Pix começa com `000201` e já foi
   confundido com número de SP — números assim são ignorados de propósito.
4. **BeeVale** (vale-alimentação): por valor, aceitando o valor da SP com 1,5%
   de acréscimo (é a taxa da BeeVale) ou o valor exato.
5. **FGTS/Caixa**: por valor, entre as SPs a pagar e agendadas; se não achar,
   tenta por palavra-chave no nome do credor.
6. **Boleto**: pelo código de barras, comparado só pelos números, mais o valor.
7. **Valor + conta + tipo de pagamento**, entre as SPs a agendar.
8. **Valor + conta + status agendado**, na SPsBD. Se sobrar mais de uma
   candidata, o desempate procura o nome do credor **no texto bruto do PDF**.
   ⚠️ Este é o **único** caminho que exige o status exatamente `agendado`: uma
   SP em `falhaagendar` não é encontrada por aqui. Todos os outros aceitam
   `agendar`, `agendado` e `falhaagendar`.
9. **Última tentativa**: as SPs que a planilha já marcou como pagas e que o Omie
   não baixou. Aqui ele executa **só o Omie** e não mexe em mais nada.

**Se sobrar mais de uma candidata e o desempate não resolver, ele não executa
nada** — marca como `pendente_validacao` e alguém precisa olhar. Com uma exceção,
abaixo.

### Comprovantes iguais para SPs iguais: ele distribui

Duas rescisões do mesmo valor, das duas pessoas, ambas agendadas — e dois
comprovantes daquele valor no mesmo PDF. Um a um, cada comprovante vê duas SPs
possíveis e para. Olhando o PDF inteiro, são **dois pagamentos para duas SPs**:
dá para baixar as duas.

Qual comprovante fica com qual SP **não importa**: são do mesmo valor, do mesmo
dia, da mesma conta, e o comprovante de transferência nem traz o nome do
funcionário. O que importa é baixar. Vale para dois, três, quantos forem.

Três travas, e as três são necessárias:

1. **Mesma quantidade dos dois lados.** Dois comprovantes para três SPs não
   distribui — sobraria uma SP paga sem ter sido.
2. **Pagamentos comprovadamente diferentes.** Cada comprovante traz um
   identificador próprio — no Bradesco o `Identificador` ou o `Documento`; no
   Sicredi o `ID da transação`, a `Autenticação Eletrônica` ou o
   `Número de Controle`. Se eles se repetem, é o mesmo comprovante mandado duas
   vezes, e distribuir baixaria duas SPs para um pagamento só. Sem
   identificador, também não distribui.
   ⚠️ Os rótulos de "controle" ficam por último na busca: no Bradesco esse
   número é do **lote inteiro** e se repete entre as páginas; no Sicredi muda a
   cada pagamento. Mesma palavra, semânticas opostas.
3. **Emparelhamento estável.** Página na ordem, SP na ordem — o mesmo lote
   reprocessado dá sempre o mesmo resultado.

⚠️ **Só enxerga o PDF atual.** Dois comprovantes do mesmo valor em arquivos
separados, ainda que no mesmo envio, não se encontram e continuam pendentes.

Quando a distribuição **não** acontece, os comprovantes entram no aviso com a
explicação do porquê — quantidades diferentes, ou identificador repetido —, e não
com o motivo técnico do casador.

### A Somapay não tem mais tratamento próprio — removida em 16/10/2026

Havia **dois** caminhos com regra própria, e os dois saíram, por decisão do
dono:

| O que era | O que é agora |
|---|---|
| comprovante do Bradesco transferindo para a Somapay: o robô lançava a **transferência** no Omie e depois baixava na conta Somapay | comprovante comum do Bradesco — baixa na conta que o comprovante debitou, **sem transferência nenhuma** |
| comprovante emitido pela própria Somapay: casado por nome do beneficiário + valor, baixado na conta Somapay achada pelo nome do depositante | a empresa **parou de usar** esse comprovante |

As palavras dele: *"o comprovante faz a baixa dentro da regra normal dos outros
comprovantes Bradesco, vamos remover essa regra especial"* e *"o comprovante
emitido pelo próprio Soma não vai ser mais usado, remova a regra também"*.

⚠️ **O que mudou no Omie, e é a parte que importa:** a transferência entre
contas **não é mais lançada** pelo robô, e a baixa passou a acontecer na conta
do **Bradesco**, não na Somapay. Se a transferência precisar aparecer no Omie,
ela vem pela conciliação bancária, não daqui.

⚠️ **Se um comprovante emitido pela Somapay chegar assim mesmo**, ele **não
baixa**: aquele papel não traz a conta da empresa, só a do funcionário, e sem
conta o robô deixa pendente de validação em vez de escolher uma. Isso é o
comportamento desejado — baixar numa conta chutada jogaria o dinheiro na
contabilidade errada, e ninguém percebe olhando a tela.

**Não reintroduza um atalho "se for Somapay, faz diferente".** Há um arquivo de
teste inteiro (`test_baixabradesco_somapay_removido.py`) que falha se alguém
voltar a criar tipo próprio, estratégia de casamento própria ou passo de
transferência. Os dois comprovantes de exemplo continuam no repositório e são
lidos lá — é a prova de que passam pelo caminho comum.

## O que ele escreve quando casa

Nesta ordem:

1. **Omie**: consulta o título, altera (para garantir que o valor lançado é o
   valor real do comprovante, mesmo que alguém tenha digitado errado) e baixa.
   Juros e multa vão como acréscimo, não como valor do documento. Se o título já
   estiver pago, ele para e registra que já estava.
2. **Registro na LogBaixaBradesco**, para aquele mesmo comprovante não voltar.
3. **SPsBD**: coluna O = `Pago`, V = carimbo de hora, X = data do pagamento,
   AG = link do comprovante no Dropbox, AK = número da conta que pagou.
4. **Pipefy**: preenche os campos do card e move para a fase "Pago/Alimentar
   Omie".
5. **WhatsApp** (Z-API), só se pedirem. Falha de WhatsApp nunca derruba a baixa.

O comprovante **só é guardado no Dropbox depois de casar** com uma SP — assim
não se acumulam arquivos órfãos de comprovante que ninguém sabe de quem é. Se a
SP já tiver comprovante, o link antigo é reaproveitado e nada novo é enviado.

Qualquer falha depois do casamento (Omie, Pipefy ou WhatsApp) vai para a aba
**BaixaBradescoFila**, para ser tentada de novo pela rota de reprocessar.

## Quando o Google diz "chega"

A planilha tem cota por minuto, e a mesma conta de serviço é usada por todos os
módulos do monorepo. Quando o Google recusa por excesso de pedidos, o robô
**não devolve erro para o Make** — grava o pedido em disco (`/tmp`), responde
"recebido, adiado" e o cron reprocessa a cada 5 minutos, até 10 tentativas.

⚠️ O que está em `/tmp` **se perde quando o serviço reinicia** (ou seja, a cada
publicação). Foi aceito assim: o Make pode reenviar.

### O que acontece se o mesmo comprovante for enviado de novo

Antes de tudo: o robô **não consulta o Omie** para saber se a baixa está lá. Se
o comprovante trouxer o **número da SP**, o reenvio funciona sempre — ele vai
direto ao Omie por aquele número. Sem o número, ele depende de achar a SP na
planilha, e aí valem as regras abaixo.

O robô confere **só a lista dele** — a aba `LogBaixaBradesco`, pela impressão
digital da página. Ele **não** consulta o Omie nem lê a linha da SP para saber
se a baixa está lá.

Isso importa porque a baixa acontece em duas etapas separadas: primeiro o Omie,
depois a planilha. A impressão digital é registrada assim que o Omie aceita.

| O que falhou | O reenvio resolve? |
|---|---|
| **O Omie falhou** (planilha não foi tocada) | **Sim** — nada foi registrado, o comprovante passa normalmente |
| **A planilha já dizia Pago e o Omie ficou pendente** | **Sim** — existe um caminho próprio, que executa só o Omie. ⚠️ Até 13/09/2026 ele só enxergava SP **sem data de pagamento**; hoje enxerga também as pagas nos últimos **30 dias** |
| **O Omie baixou e a planilha falhou** | **Sim, desde 13/09/2026** — antes era barrado como repetido, e a SP ficava "Pagar" para sempre |

E a gravação na planilha **deixou de falhar em silêncio**: erro ali vai para a
fila de tentativas, como já acontecia com o Pipefy, e aparece no aviso.

### As planilhas que ele escreve, e como a gravação é garantida

Ele escreve em **uma planilha só** — a *Registro de SPs* (a mesma da SPsBD) — e
dentro dela em **três abas**:

| Aba | O que ele grava |
|---|---|
| `SPsBD` | a baixa: status Pago, carimbo, data, link do comprovante e conta |
| `LogBaixaBradesco` | a impressão digital do comprovante já baixado |
| `BaixaBradescoFila` | a falha, quando alguma etapa não foi |

A **BaseBancos** e a **SPsAgendar** ele só **lê** — nunca escreve.

**A gravação na SPsBD é confirmada antes de a resposta sair** (desde 07/10/2026):
ele grava, **lê de volta** a coluna de status e só então segue. Se não confirmar,
tenta outra vez; se falhar de novo, vai para a fila e entra no aviso.

⚠️ Três coisas que **não** podem voltar, porque eram a causa da não-atualização
silenciosa:

1. **Gravar em thread solta.** A resposta saía antes da gravação terminar, e o
   trabalhador do serviço é reciclado a cada mil pedidos (e reinicia a cada
   publicação) — a thread morria no meio, sem erro em lugar nenhum.
2. **Não conferir.** O comando de gravação não reclama quando a escrita não
   vale.
3. **Deixar a fila parada.** Ela só andava se alguém chamasse a rota à mão.
   Agora cada lote drena cinco pendências junto — e o acumulado se zera pela
   rota de reprocessar com `limite` alto (ver a seção da fila, abaixo).

## A fila de falhas: como contar e como drenar

A aba `BaixaBradescoFila` guarda **tudo** que já passou por ela, concluído
inclusive. Então o número de linhas da aba **não** é o número de pendências — e
essa diferença é a primeira coisa a saber antes de mandar drenar.

| O que você quer | Como |
|---|---|
| saber quantas pendências de verdade existem | `GET /api/baixabradesco/fila-resumo` |
| drenar o acumulado | `POST /api/baixabradesco/reprocessar-fila` com `limite` alto |
| drenar incluindo o que esgotou as cinco tentativas | o mesmo, com `incluir_falhados: true` |
| drenar só uma etapa (o dinheiro primeiro) | o mesmo, com `etapas: ["omie"]` |
| limpar o acumulado de avisos antigos | o mesmo, com `etapas: ["zapi"]` |
| dispensar tudo que é anterior a uma data | `POST /api/baixabradesco/zerar-fila-antiga` com `antes_de` |

**As duas respostas trazem um campo `em_portugues`**, com uma frase dizendo o que
os números querem dizer — quem lê isto costuma estar no celular. A frase vem
junto com os números, nunca em lugar deles.

O **resumo** não grava nada e não reprocessa nada: conta por situação
(`PENDENTE` vencido, `PENDENTE` agendado para depois, `FALHOU`, `CONCLUIDO`),
por etapa, por tipo de falha, diz a data do registro mais antigo e quantos lotes
de cinco seriam necessários no ritmo automático.

**Quem anda com a fila, hoje:**

1. **O cron de 5 em 5 minutos** (`/processar-fila-tardia`, que já existia e já
   era autenticado). Ele drena **por etapa, na ordem da importância** — `omie`
   (dinheiro), `sheets` (planilha), `pipefy` (cartão), `zapi` (recado) —, 15, 15,
   15 e 10 por disparo. Dá ~180 itens por hora sem encostar na cota.
2. **Cada lote de comprovantes**, cinco itens, para pendência nova não
   envelhecer.
3. **Uma chamada à mão** com `limite` alto, para zerar acumulado.

⚠️ **A ordem das etapas não é alfabética, e não pode virar.** Em 08/10/2026 a
fila tinha 1.943 recados de WhatsApp na frente de 238 baixas no Omie. Drenar na
ordem da planilha deixaria o dinheiro para o fim.

⚠️ **Aviso vencido é DISPENSADO, não deixado pendente.** Esta é a correção de um
limbo real: a regra "aviso com mais de três dias não é reenviado" fazia a
drenagem apenas **pular** esses itens — não enviava e não marcava. Eles ficavam
pendentes **para sempre**, e em 08/10/2026 a fila travou em 121 pendências, 116
delas exatamente isso. **Pendência que não anda é pior que pendência: parece
trabalho a fazer e não é.** A regra certa é a conclusão da outra — se o aviso
nunca mais vai ser enviado, ele está resolvido do ponto de vista da fila, e a
linha tem de dizer isso. Vale **só** para aviso: dinheiro não envelhece.

**O cron não carrega o aviso velho para a drenagem.** Aviso com mais de três dias
nem é carregado por ela — e isso tem de acontecer na **escolha** das linhas, não
depois. A fila é lida em ordem: com 1.943 avisos de junho na frente, pedir "dez
avisos" devolvia sempre os dez mais velhos, que seriam descartados por idade, e
o aviso de ontem nunca era alcançado. A fila entupia com o que ela mesma ia
jogar fora. Marcar 1.943 linhas de uma vez é decisão
do dono — pede-se explicitamente, com `etapas: ["zapi"]`, e aí a marcação sai em
blocos de 50 linhas por chamada, não uma por linha.

**As credenciais que a drenagem automática usa vêm do ambiente do Render**, não
do pedido — o cron não manda credencial nenhuma. São `OMIE_KEY` / `OMIE_SECRET`
(confirmados no Render em 08/10/2026), `PIPEFY_API_TOKEN` e as três `ZAPI_*`. O
nome da variável é parte do contrato: trocar em silêncio pararia a drenagem
inteira, e há teste travando cada um.

⚠️ **Parada por configuração: escreve o motivo, reagenda longe, não gasta
tentativa.** A distinção entre *tentativa* e *agendamento* é o ponto todo, e
errar em qualquer direção custa: contar como tentativa marcaria o item como
fracassado em cinco passadas, apagando pendência de verdade; não reagendar faria
a varredura insistir de cinco em cinco minutos e esconder as pendências que de
fato andam. Antes a linha não recebia **nada** — nem motivo, nem próxima
tentativa —, e foi assim que cinco baixas apareceram paradas com zero tentativa e
sem explicação nos números de 08/10/2026.

⚠️ **Falta de credencial NÃO consome tentativa.** Era o jeito mais rápido de
apagar a fila sem resolver nada: cinco passadas sem credencial marcariam as 238
baixas como `FALHOU`. Hoje a linha fica intacta e o relatório diz o que falta
configurar (`o_que_falta_configurar`).

⚠️ **A cota do Google é por minuto e é do mesmo usuário de serviço que o ERP, o
painel e o Análise de SPs usam.** Por isso, em lote grande:

- entra **pausa entre itens** (1,2 s acima de 20 itens; `pausa_ms` muda isso);
- a varredura **para sozinha** na terceira recusa seguida por cota, devolve o
  que fez e deixa o resto `PENDENTE` para a próxima passada — insistir aqui
  tiraria os outros sistemas do ar.

**O que a fila lê da planilha:** só as colunas A:L para filtrar, e o payload
(coluna N, um JSON por linha) apenas das linhas escolhidas. Antes ela lia a aba
inteira a cada chamada — com duas mil linhas isso era megabytes por chamada, e
é justamente o que `CONTEXTO.md` §3.7 proíbe.

**Aviso de WhatsApp parado na fila há mais de três dias não é reenviado.** Ele
avisaria de um problema provavelmente já resolvido na mão, e iria para dois
celulares; sai da fila com o motivo escrito na linha. Quem quiser o contrário
manda `reenviar_avisos_antigos: true`. A trava vale **só** para aviso: baixa de
dois meses atrás continua sendo baixa.

**Repetir uma baixa não baixa duas vezes.** O reprocessamento do Omie consulta o
título primeiro e, se já estiver `PAGO`, dá a pendência por resolvida sem lançar
nada.

### A nova tentativa do Omie TERMINA o serviço

⚠️ **Não é opcional, e esquecer isso foi um furo real.** Em 08/10/2026 o dono
relatou *"várias baixas que não aconteceram na planilha"*, e a contagem mostrava
182 pendências de `omie` com **zero** de `sheets`. As duas coisas são o mesmo
fato: a baixa falha no Omie **antes** de a planilha ser gravada — então a
planilha nunca foi escrita, e nunca houve pendência de planilha para enfileirar.
A nova tentativa resolvia o Omie, marcava concluído, e deixava a planilha
desatualizada **para sempre**.

Hoje, quando o título está pago (inclusive quando já estava, pela conciliação
bancária), a nova tentativa segue o resto do plano:

| Etapa | Segura o item na fila? | Por quê |
|---|---|---|
| gravar a planilha | **sim** | é o registro do pagamento, e é o que o dono lê |
| mover o cartão do Pipefy | não — ganha pendência própria | registro certo nos dois sistemas não fica preso por um cartão |

**Repetir é seguro**, e é isso que sustenta o desenho: a consulta ao Omie no
início devolve "já pago" e não lança nada de novo, e a regravação escreve os
mesmos valores nas mesmas células.

### Zerar o que ficou para trás

`POST /api/baixabradesco/zerar-fila-antiga` com `antes_de: "01/10/2026"` dispensa
as pendências registradas antes dessa data. Opcionalmente `etapas` e `limite`.

**Nada é apagado.** A linha fica onde está, marcada concluída, com o motivo e a
data da decisão escritos — quem abrir a planilha depois entende por quê.

`antes_de` é **obrigatório**: um "zerar tudo" sem data é fácil de disparar por
engano, e desfazer linha por linha seria trabalho de horas. A rota é **só POST**
pelo mesmo motivo — um endereço que o navegador ou a prévia de um aplicativo de
mensagem possa buscar sozinho dispararia isso por acidente.

A razão de existir, registrada porque é decisão de negócio: o dono faz
**conciliação bancária diária**, então o que ficou para trás já foi resolvido na
mão — a pendência é de registro, não de dinheiro.

**O cron já faz isso sozinho**, em blocos de 500 por disparo, com corte fixo em
`01/10/2026` (`ZERAR_ANTES_DE` em `fila_tardia.py`, ou a variável de ambiente
`BAIXABRADESCO_ZERAR_ANTES_DE`; vazia desliga). E ele **zera antes de drenar** —
senão a drenagem gastaria a passada inteira nas linhas que vão ser dispensadas
dois segundos depois.

**O mutirão avisa quando acabou.** Na resposta do cron, `atraso_zerado.concluido`
vira verdadeiro e a frase em português diz para esvaziar
`BAIXABRADESCO_ZERAR_ANTES_DE`. Até alguém fazer isso, a varredura continua
custando uma leitura da faixa de controle a cada cinco minutos, à toa.

⚠️ **A data é fixa de propósito, não "o mês corrente".** O dono autorizou zerar
o que estava para trás *naquele dia*. Uma regra que andasse com o calendário
dispensaria pendência nova todo dia primeiro — a forma mais silenciosa possível
de perder trabalho. É um mutirão que se encerra sozinho: depois que as linhas
antigas estão marcadas, nenhuma casa com o critério.

### ⚠️ O cabeçalho da fila: `update('A1:O1')`, nunca `append_row`

`append_row` acrescenta no **fim** da aba, não na linha 1. Em 08/10/2026
apareceram três linhas com Status = "STATUS" no meio da fila, contadas como
pendência: bastou a leitura de `A1:O1` voltar vazia uma vez — um soluço de rede —
para nascer lixo. E leitura que falha **não** autoriza escrita nenhuma: escrever
por cima do que não se conseguiu ler é como o lixo nasceu. A seleção também
ignora linha cujo Status seja "STATUS", para o estrago não voltar a contar.

## A aba enxuta: a SPsBD inteira deixou de ser o caminho normal

Era a causa de fundo da lentidão. O robô baixava a SPsBD completa — **52 mil
linhas × 37 colunas** — a cada lote de comprovantes, para usar algumas dezenas
de linhas. Nos registros de 13/11/2026, `/api/baixabradesco/executar` levou
**162 s**; com quatro linhas de atendimento, isso derrubava quem estava usando a
tela.

**Por que era "inteira":** o Google Sheets não tem filtro. Não existe pedir "só
as linhas em que a coluna O é Pagar" — a API entrega faixa de células, não
resultado de consulta. `A:AK` limita as colunas, nunca as linhas.

**A solução foi do dono** (14/11/2026): ele criou a aba **`baixabradesco`**, que
espelha a SPsAgendar com **as mesmas colunas da SPsBD**. Ela tem dezenas de
linhas, não 52 mil.

**A aba é alimentada por uma fórmula QUERY** (o dono confirmou em 14/11/2026),
logo é instantânea e espelha exatamente o conjunto filtrado.

⚠️ **E QUERY devolve `#N/A` em dois casos que chegam com a mesma cara:** fórmula
quebrada **e** nenhum resultado. Por isso o sinal de "a aba respondeu" é o
**índice ter conteúdo**, não a leitura ter devolvido algo — `[['#N/A']]` devolve
algo e não serve para nada. Índice vazio (por `#N/A`, `#REF!`, só cabeçalho ou
aba ausente) manda o robô ler a SPsBD. **Fórmula quebrada deixa a baixa lenta,
nunca cega** — sem isso, uma QUERY com erro pararia todas as baixas em silêncio,
já que o plano B enxugado não reconstrói o índice operacional. Isso tem uma consequência
que vale entender antes de mexer: **reler a SPsBD com o MESMO filtro não pode
achar nada novo.** Esse pedaço saiu do código — era baixar 52 mil linhas para
confirmar o que a aba já disse.

| Quando | O que o robô lê |
|---|---|
| sempre | a aba **`baixabradesco`** (dezenas de linhas) |
| só quando o comprovante não casou com nada | a SPsBD, uma vez por lote, **e só para as SPs já marcadas "Pago" com o Omie pendente** |

⚠️ **Reenvio NÃO dispara a leitura das 52 mil linhas**, e isso é decisão de
desenho, não esquecimento. O dono: *"reenvio é algo que acontece com alguma
frequência, pq às vezes mandamos um arquivo com alguns comprovantes e de repente
algum já havia sido baixado."* Comprovante já baixado tem a SP em "Pago", e SP
paga **não está** na aba enxuta — se a ausência ali disparasse a leitura
completa, quase todo lote com um repetido pagaria o preço, e a otimização
morreria no caso mais comum.

Então a aba enxuta decide: **SP nela = baixa pela metade** (o reenvio passa e
conclui); **SP fora dela = baixa completa** (o reenvio é barrado como repetido).

O que se perde no caso raro — a aba não espelhou uma SP ainda aberta: o reenvio
é recusado e a SP continua "Pagar". **Não há perda de dinheiro, e fica visível**:
o número da SP vai no motivo, com o pedido de avisar se ela ainda estiver como
"Pagar".

O retorno traz `fonte_das_sps`. **É por aí que se mede se a aba está
cobrindo** — se a leitura grande aparecer com frequência, ou os comprovantes
estão chegando para SPs fora dos três status de agendamento, ou a fórmula da aba
parou de cobrir alguma coisa.

### A coluna AC, e por que ela economiza a segunda leitura gigante

A coluna **AC da aba enxuta diz em que linha aquele registro está na SPsBD**.
Com isso, a gravação não precisa mais varrer a coluna A inteira (52 mil valores)
só para achar onde escrever.

⚠️ **Mas a linha é tratada como PISTA, nunca como verdade.** A aba é um espelho,
e espelho pode estar velho. Gravar numa linha errada marcaria **a SP errada como
paga**, e ninguém perceberia olhando a tela. Então: lê **uma célula** para
confirmar que o ID esperado está ali; se não estiver — ou se a leitura falhar —
cai na varredura de sempre.

Linha sem AC preenchida, ou com lixo, fica **sem número**, e a gravação busca
pelo ID. Número chutado seria pior que número nenhum.

### Se a aba for renomeada ou apagada

O robô volta a ler a SPsBD inteira. Mais lento, mas funcionando: **baixa devagar
vale mais que baixa parada.**

## A fila tardia: onde fica, como ver, como limpar

São **duas** filas, e confundi-las dá diagnóstico errado:

| Fila | Onde fica | O que guarda | Sobrevive a publicação? |
|---|---|---|---|
| **Fila tardia** | arquivo no servidor, em `/tmp/baixabradesco_fila_tardia` | o pedido inteiro do Make, quando a **cota do Google** estourou e nem deu para ler as bases | **não** |
| **BaixaBradescoFila** | aba na planilha *Registro de SPs* | a falha de uma etapa **depois** de o comprovante já ter sido casado com a SP | **sim** |

A tardia existe para o caso em que o robô não conseguiu nem começar: o Google
recusou a leitura por excesso de pedidos no minuto. Em vez de devolver erro ao
Make e perder o comprovante, ele guarda o pedido em arquivo, responde "adiado" e
o cenário do Make segue. O disparo de 5 em 5 minutos retoma.

⚠️ **Publicar ou reiniciar o serviço APAGA essa fila.** É perda aceita de
propósito (o comprovante pode ser reenviado pelo Make), mas "pode ser reenviado"
é trabalho de alguém, e só se alguém perceber. Em 08/10/2026 houve sete
publicações em poucas horas; se havia comprovante adiado em alguma delas, foi
embora sem deixar rastro na planilha.

### ⚠️ Três limites que não podem sair

A fila tardia chegou a **travar o serviço**, e o dono descreveu o sintoma antes
de eu achar a causa (12/11/2026): *"manda um comprovante, aí manda de novo, fica
na fila tardia, aí aquilo vai comendo processamento. A gente tem quatro threads
e essa baixa leva muito tempo: tá ocupando as linhas todas (…) e tá tentando
fazer baixa de coisa que nem precisaria mais."*

Eram três defeitos somados, e cada um multiplicava o outro:

| Defeito | Por que derrubava | O limite que ficou |
|---|---|---|
| a soma das etapas de carona segurava uma linha por minutos | a passada também **zera o atraso, dispensa aviso vencido e drena a fila em 4 etapas**: ~6 leituras da aba de controle e dezenas de chamadas de rede. Em 13/11/2026 um disparo ficou **283 s** no ar | **teto de TEMPO de 40 s** para a requisição inteira (`ORCAMENTO_SEG`); o que não couber fica para o disparo seguinte |
| não havia como desligar sem publicar | — | **`BAIXABRADESCO_CARONA=0`** no Render desliga a carona na hora; `BAIXABRADESCO_ORCAMENTO_SEG` aperta o teto |
| o laço não tinha limite | um disparo reprocessava **todos** os adiados numa requisição, e cada um custa a carga inteira da SPsBD (A:AK, ~52 mil linhas) | **1 por disparo** (`LIMITE_POR_DISPARO`) |
| nada impedia disparos sobrepostos | o cron dispara de 5 em 5 minutos; passada mais lenta que isso fazia a seguinte começar junto, lendo os mesmos arquivos e refazendo o mesmo trabalho — com 4 linhas de atendimento, duas ou três sobrepostas tomam o serviço | **uma passada por vez**, com marca que expira em 15 min se o serviço reiniciar no meio |
| o mesmo comprovante reenviado entrava várias vezes | reenviar durante a crise de cota criava um arquivo novo a cada envio, e todos eram processados | **impressão digital do pedido na entrada** |
| — | adiado de dias atrás já foi reenviado ou resolvido na mão | **descarte acima de 2 dias** (`IDADE_MAXIMA_DIAS`) |

**Por que a trava de duplicidade que já existia não resolvia:** ela funciona,
mas decide **depois** da carga pesada. O trabalho inútil era pago antes de ser
reconhecido como inútil. A impressão digital do pedido é calculada só com o que
já está na mão — nenhuma leitura de planilha.

| O que você quer | Como |
|---|---|
| ver o que está adiado | `GET /api/baixabradesco/fila-tardia` |
| tentar processar os adiados | `POST /api/baixabradesco/processar-fila-tardia` (é o que o cron faz) |
| descartar os adiados | `POST /api/baixabradesco/limpar-fila-tardia` com `confirmar: true` |

⚠️ **A listagem NUNCA devolve o pedido guardado.** Ele vem do Make e carrega
dentro dele a **chave e o segredo da API do Omie** e os tokens do Z-API — é
assim que essas credenciais chegam hoje. Uma rota de diagnóstico que devolvesse
aquilo cru estaria publicando as credenciais da empresa para quem tivesse o
endereço. O resumo traz só nome de arquivo, data, tentativas e o erro.

⚠️ **Limpar exige `confirmar: true`.** Sem ele a rota só mostra o que sairia, e o
relatório lista item por item — isso joga fora comprovante que ainda **não foi
baixado**, e a lista é o que diz quais precisam ser reenviados pelo Make. A rota
é só POST pelo mesmo motivo das outras que escrevem: um endereço que o navegador
ou a prévia de um aplicativo de mensagem busque sozinho dispararia isso por
acidente.

## O conferidor SPsBD × Omie

São **duas** direções, e elas não valem o mesmo. O dono explicou por quê em
08/10/2026: *"fazemos conciliação bancária diária. No sistema Omie vai estar tudo
atualizado. O furo pode ser mais na planilha e na movimentação do card."*

| Direção | O que significa | Probabilidade |
|---|---|---|
| **Omie pago, planilha não** | o dinheiro saiu, o Omie sabe, e a SP continua aparecendo como "a pagar" para quem usa a planilha | **o furo de verdade** |
| **Planilha paga, Omie aberto** | baixa pela metade: o dinheiro saiu e o título não baixou | menos provável, pela conciliação diária |

A primeira direção **não aparece em lugar nenhum** sem este conferidor: a fila de
falhas tinha ZERO pendências de planilha, porque a gravação morria antes de
chegar nela — o sistema não tinha como saber que deixou de gravar. Ela também era
invisível para a primeira versão deste módulo, que partia das linhas marcadas
"Pago"; o furo mora justamente nas linhas marcadas "Pagar".

`GET /api/baixabradesco/conferir-omie` faz a comparação. Parâmetros, todos
opcionais, aceitos pela barra do navegador: `dias` (janela, 60 por padrão),
`limite` (consultas ao Omie por chamada e **por direção**, 50 por padrão),
`pular` (continua de onde a chamada anterior parou), `sentido` (`ambos`,
`omie_pago` ou `planilha_paga`) e `apenas_contar=1`.

⚠️ **`pular` não é conveniência, é correção.** O conferidor não grava nada, então
nada sai do conjunto entre uma chamada e a seguinte: sem `pular`, chamar de novo
reconsultaria as mesmas primeiras linhas, para sempre. A resposta devolve
`proximo_pular` pronto, e a frase em português já traz o número.

**Ele não grava nada.** Nem na planilha, nem no Omie. É relatório. Corrigir é
decisão de quem lê — um conferidor que também corrigisse erraria em silêncio na
primeira divergência de valor, e aí seria pior que não ter conferidor.

O relatório separa quatro coisas que **não** são a mesma:

| No relatório | O que é | O que fazer |
|---|---|---|
| `planilha_atrasada` | Omie pago, planilha não | **o furo apontado pelo dono** — a SP aparece como a pagar sem ser; traz o link do cartão do Pipefy junto |
| `divergentes` | planilha paga, Omie aberto | **é a baixa pela metade** — dinheiro saiu, título não baixou |
| `titulos_nao_encontrados` | o código de integração não existe no Omie | cadastro errado na planilha, outro problema |
| `erros_de_consulta` | a chamada falhou (rede, cota) | tentar de novo |

Misturar os quatro faria o relatório mentir, e só os dois primeiros têm a ver com
dinheiro.

⚠️ **As duas janelas usam datas diferentes, e têm de usar.** A direção
"planilha paga" tem data de pagamento na planilha. A direção "Omie pago" não tem
— a planilha nem sabe que foi paga —, então a janela é pelo **vencimento**. Sem
janela seriam ~52 mil consultas ao Omie. Vencimento muito à frente também fica de
fora: título que vence no ano que vem não é planilha atrasada.

**O conferidor não consulta o Pipefy.** Seria outra volta de API por item; ele
entrega o link do cartão para quem for olhar.

**Ele lê só nove colunas da SPsBD** (A, C, D, G, O, P, R, X, AG). Ler `A:AK`
inteiro custa 150–250 MB e foi assim que o serviço caiu por memória em julho de
2026.

`apenas_contar=1` mede o tamanho do problema **sem** gastar uma consulta ao Omie
por linha — é por onde começar quando a janela é grande.

## O aviso do que NÃO foi baixado

Comprovante que baixa normalmente não gera aviso nenhum — é o esperado. O que
**não** baixa gera: no fim de cada lote, o robô manda **uma** mensagem pelo
Telegram com a lista do que ficou de fora e o motivo de cada um.

Cada linha traz a página, o valor, o nome de quem recebeu (quando o comprovante
tem), e **o número da SP** — o escolhido, quando já se sabe qual é, ou a lista
das candidatas, quando o robô parou justamente por não saber. É por esse número
que se procura na planilha e no Omie.

Entram no aviso:

- comprovante que não achou SP, ou achou mais de uma e parou;
- comprovante que o banco não efetivou;
- baixa que falhou no Omie (foi para a fila de nova tentativa).

**Não** entram, de propósito: o que baixou (é o esperado) e o que foi barrado por
já ter sido baixado (a trava fez o trabalho dela). Aviso demais faz a pessoa
parar de ler, e aí o que importava se perde.

⚠️ **O resultado do aviso diz QUEM recebeu, e por onde** — e isso não era
visível antes. O envio devolvia sucesso quando **qualquer** canal entregava, e o
Telegram do dono entrega quase sempre; então o WhatsApp podia falhar para o
financeiro, que não tem Telegram, e tudo reportava sucesso. É o mesmo defeito da
gravação silenciosa, com outra roupa — e num aviso de falha ele é pior, porque
falha em silêncio justamente quando algo já deu errado.

⚠️ **O caminho sem credencial Z-API é provavelmente o da produção**, e ele
mentia. As credenciais Z-API chegam **dentro do pedido do Make**; o serviço
automático não tem pedido nenhum, então ele cai sempre no notificador comum — que
devolve um resultado **por canal**, sem um "deu certo" no topo. Devolver aquilo
cru fazia o relatório dizer "nenhum canal entregou" mesmo quando o Telegram tinha
entregado, e zerava o `ok` do aviso inteiro. Hoje a resposta do notificador é
traduzida para o mesmo formato dos outros envios.

Hoje a resposta traz `entregues_no_whatsapp`, `so_pelo_telegram` e `sem_entrega`,
com um alerta em português quando alguém ficou só no Telegram. **E credencial
presente com envio falhando ganha segunda tentativa** pelo notificador comum —
antes a segunda tentativa só existia quando a credencial estava *ausente*, então
instância do Z-API fora do ar significava financeiro sem aviso e sem retentativa.

É **um aviso por lote**, não um por comprovante, com no máximo dez itens
listados — acima disso ele diz quantos ficaram de fora.

**Por onde vai:** WhatsApp, pelo mesmo envio que o robô já usa para avisar o
responsável pela SP — aquele funciona em produção e aceita as credenciais Z-API
vindas dentro do próprio pedido do Make, que é como elas chegam hoje. O
Telegram vai junto, de espelho. Se as credenciais não vierem nem no pedido nem
no ambiente, cai no notificador comum, que tem as suas próprias.

**Para quem vai:** **dois números** — o do financeiro, que é quem resolve, e o
do dono, que é quem decide se a regra muda. Os dois recebem a mesma mensagem, e
falha em um não impede o outro. `BAIXABRADESCO_AVISO_TELEFONE` substitui a lista
inteira e aceita vários números separados por vírgula ou ponto e vírgula.

**Só esses dois.** Não confundir com o WhatsApp que o
robô manda ao **responsável pela SP** quando a baixa dá certo — aquele é outra
coisa, existe desde antes, vai para quem pediu o pagamento e não tem relação com
este aviso. Há teste travando os dois destinos separados.

Falha de aviso nunca derruba a baixa: ela já aconteceu.

## Variáveis de ambiente

| Variável | Para quê | Sem ela |
|---|---|---|
| `BAIXABRADESCO_SECRET` | senha das rotas | **as rotas ficam abertas** |
| `BAIXABRADESCO_DEBUG` | devolve o rastro do erro na resposta | erro sai só com a mensagem |
| `GOOGLE_CREDENTIALS_BASE64` | acesso às planilhas | nada funciona |
| `OMIE_KEY` / `OMIE_SECRET` | acesso ao Omie. **São estes os nomes no Render.** `OMIE_BWS_APP_KEY`/`OMIE_BWS_APP_SECRET` são apelidos antigos, também aceitos. Pelo Make as chaves vêm no próprio pedido; pela tela do Análise de SPs, vêm daqui | a baixa no Omie para antes de começar, dizendo qual variável falta |
| `PIPEFY_API_TOKEN` | acesso ao Pipefy | o card não é atualizado |
| `DROPBOX_APP_KEY` / `DROPBOX_APP_SECRET` / `DROPBOX_REFRESH_TOKEN` | guardar o comprovante | o comprovante não é salvo |
| `ZAPI_INSTANCE_ID` / `ZAPI_API_TOKEN` / `ZAPI_CLIENT_TOKEN` | WhatsApp | o aviso é pulado |
| `NOTIFICAR_WHATSAPP` | desliga o WhatsApp de vez | ligado |
| `BAIXABRADESCO_AVISO_TELEFONE` | para quem vai o aviso do que não baixou | usa `CHATBOT_MASTER_PHONE` |
| `NOTIFICAR_TELEGRAM` | desliga o aviso de vez | ligado |

## Serviços que ele toca

Google Sheets (leitura e escrita), **Omie** (títulos a pagar e lançamento em
conta corrente), **Pipefy** (cards), **Dropbox** (arquivo do comprovante),
**Z-API** (WhatsApp).

## Os arquivos

| Arquivo | Papel |
|---|---|
| `routes.py` | as quatro rotas e a senha |
| `core.py` | o maestro: lê o PDF, casa, executa, monta o relatório |
| `parser_pdf.py` | tira o texto de cada página do PDF |
| `parser_bradesco.py` | entende o comprovante do Bradesco |
| `parser_sicredi.py` | entende o comprovante do Sicredi (ver a ressalva abaixo) |
| `matcher.py` | decide de qual SP é o comprovante |
| `omie.py` | as chamadas ao Omie: consultar o título, alterar se preciso, baixar |
| `pipefy.py` | busca e atualização dos cards |
| `sheets.py` | leitura e escrita nas planilhas, e o mapa das colunas |
| `storage.py` | Dropbox |
| `zapi.py` | WhatsApp |
| `fila.py` | fila de falhas depois do casamento |
| `fila_tardia.py` | fila de pedidos adiados por cota do Google |
| `diagnostico.py` | analisa sem executar |
| `models.py` | os formatos de dado que circulam entre os arquivos |
| `utils.py` | conversões de dinheiro, data, conta e texto |

## Cuidados que não são opcionais

- **Memória.** Esta aplicação divide 2 GB com os outros 15 blueprints do monorepo e já derrubou o
  serviço inteiro em julho de 2026. Nunca voltar a ler a planilha inteira
  (`get_all_values()`), nunca baixar arquivo sem teto, nunca duplicar a leitura
  da SPsBD. Detalhe no `CONTEXTO.md` §9.
- **Trabalhar sempre em cima do arquivo que está publicado.** Já se perderam
  correções por aplicar remendo sobre versão velha.
- **Comparar status da planilha sempre normalizado** (`Agendado` e `agendado`
  são a mesma coisa; tratar como diferentes já custou dias).
- **Conferir o mapa de colunas com o dono**, pelo cabeçalho de verdade — nunca
  contando células de uma linha copiada.

## Ressalvas do código de hoje (conferidas em 04/09/2026, na `main`)

**O leitor do Sicredi está ligado** (desde 13/09/2026). O robô escolhe o leitor
pelo formato do papel: comprovante com cooperativa + conta de origem vai para o
leitor do Sicredi, o resto vai para o do Bradesco. ⚠️ A palavra "sicredi"
sozinha **não** manda para lá: ela aparece em comprovante do Bradesco quando o
destino é uma conta Sicredi, e ler com o leitor errado pode sair com valor
errado.

Duas coisas foram corrigidas em 04/09/2026 e estão descritas no `HISTORICO.md`:

1. **Comprovante recusado pelo banco.** Antes, só a frase exata "Operação Não
   Realizada" barrava. Um comprovante real que dizia "Transação Não Realizada"
   passava como boleto comum. Hoje a recusa é uma lista de frases
   (`FRASES_RECUSA` no `parser_bradesco.py`), conferida **antes** de extrair
   qualquer campo — um comprovante recusado não entrega nem valor nem código de
   barras ao casador — e o que foi barrado aparece no resumo da resposta, em
   `recusados_nao_efetivados`.
2. **A trava contra pagar duas vezes.** A lista de comprovantes já baixados é
   lida **uma vez por lote** e conferida página a página; o que foi barrado
   aparece em `duplicados_ja_baixados`.
   **Com uma exceção importante (13/09/2026):** se a SP daquele comprovante
   ainda estiver como "Pagar" na planilha, a baixa anterior ficou pela metade —
   o Omie baixou, a planilha não — e o reenvio **passa**, para concluir. O Omie
   responde "título já pago", o robô pula essa parte e termina o que faltava.
   Esses casos aparecem em `baixas_concluidas`.
   ⚠️ Nunca trocar essa leitura única por uma consulta por página: um lote de
   dez comprovantes viraria dez leituras da mesma coluna, que é o padrão que
   derrubou a instância em julho de 2026.

Um limite que fica, e é bom saber: a impressão digital do comprovante é feita
com o conteúdo do arquivo **mais o nome dele**. O mesmo PDF reenviado com outro
nome conta como comprovante novo. Quem segura, nesse caso, é o Omie respondendo
"título já pago".
