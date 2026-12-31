# Perguntas que o assistente precisa saber responder

> ⚠️ **ESTA LISTA É UM NORTE, NÃO UM LIMITE.** O dono corrigiu o rumo em
> 11/09/2026: *"o assistant não pode ficar somente focado nessas perguntas,
> né? Isso é só um norte"*. Desde então a tela tem um **campo de escrever**, e
> o que ela não entende é **guardado** — é essa lista de perguntas sem resposta
> que decide o que entra aqui em seguida. O catálogo é o chão, não o teto.
>
> **Para que serve este arquivo.** O dono pediu em 10/09/2026: *"a cada nova
> funcionalidade que nós temos, você já gera uma lista de possíveis perguntas,
> coisas mais óbvias, (…) pra que a gente minimize a possibilidade de alguma
> falha."*
>
> A razão é a do desenho do assistente: pergunta PREVISTA é respondida por
> código escrito e testado — exata, instantânea e sem custar IA. Pergunta
> imprevista cai numa consulta inventada na hora, que acerta quase sempre e
> **erra em silêncio** no resto. Cada linha deste arquivo é uma pergunta que
> deixa de correr esse risco.
>
> **REGRA QUE PASSA A VALER:** funcionalidade nova só está pronta quando as
> perguntas que ela torna possíveis entram aqui. Está escrito no `CLAUDE.md`.

---

## 1. Antes das perguntas: as PALAVRAS que precisam de uma definição só

Esta é a parte mais importante do arquivo, e a que mais evita número errado.
Quase toda pergunta do dono usa uma palavra do dia a dia que, nos dados, tem
mais de um significado possível. Se cada pergunta escolher um significado
diferente, dois relatórios sobre a mesma coisa vão discordar — e ninguém vai
saber qual está certo.

Cada palavra abaixo precisa de **uma definição escolhida e escrita**. Enquanto
não estiver decidida, o assistente **pergunta de volta** em vez de escolher.

| A palavra | Os significados possíveis | Decisão |
|---|---|---|
| **"a pagar"** | por vencimento da parcela, ou por competência do título? Inclui BLOQUEADO? Inclui o que ainda não foi aprovado? | ⬜ a decidir |
| **"custo da obra"** | o que entra na conta? | ✔ **FECHADO em 12/09/2026: despesa DIRETA de DRE, nas visões COMPROMETIDO e EXECUTADO** — ver abaixo |
| **"obra em andamento"** | pela situação no cadastro, pela data de término, ou por ter tido movimento nos últimos N dias? | ⬜ a decidir |
| **"quanto falta receber"** | são QUATRO leituras, todas legítimas — ver a régua abaixo | ✔ **decidido: o assistente PERGUNTA de volta** |
| **"resultado da obra"** | inclui rateio da administração? inclui os tributos? | ✔ **decidido 11/09/2026: receita − custo direto** — ver abaixo |
| **"gastei com fulano"** | pelo título lançado ou pelo pagamento feito? | ⬜ a decidir |
| **"este mês"** | mês da competência, do vencimento ou do pagamento? | ⬜ a decidir |

### Custo e resultado da obra — decidido em 11/09/2026

Palavras do dono: *"quando eu pergunto o que é o custo da obra são as despesas
diretas da obra. Esse é o custo da obra. O resultado, eu abato a receita."*

Então:

- **Custo da obra = despesas DIRETAS da obra.** O que foi rateado naquela obra.
  **Fica de fora** o rateio da administração da empresa — despesa de escritório
  não vira custo de obra.
- **Resultado da obra = receita da obra − custo direto da obra.**

### O regime — FECHADO em 12/09/2026

Faltava dizer o regime, e o dono fechou, com estas palavras: *"o custo
normalmente está associado só às despesas de DRE, nada de fluxo. E é o custo
executado e o custo comprometido — são essas duas visões que a gente tem"*.

Então a pergunta **"quanto custou a obra X"** responde assim, e sempre com os
dois números juntos:

| Visão | O que é | O que entra |
|---|---|---|
| **Comprometido** | a obrigação já existe, tendo o dinheiro saído ou não | todo título lançado que ainda vale |
| **Executado** | o dinheiro já saiu do caixa | a soma dos pagamentos |

E três regras que vêm junto:

1. **Só conta de DRE** (natureza *resultado*). Transferência entre contas,
   aporte e principal de empréstimo **não são custo** — é dinheiro mudando de
   lugar, e somá-los inflaria o custo sem nada ter sido consumido.
2. **Rascunho, cancelado, estornado e devolvido não comprometem nada.**
3. **Continua valendo a despesa DIRETA**: rateio da administração da empresa
   não vira custo de obra.

A diferença entre comprometido e executado é, por definição, **o que ainda
falta sair do caixa** — e a resposta mostra essa terceira coluna também.

### A regra geral, decidida pelo dono em 10/09/2026

Diante de uma palavra ambígua, o assistente **não escolhe: pergunta de volta**.
Palavras dele: *"talvez valesse a pena questionar, se não tivesse sido bem
específica"*. Ou seja, a pergunta vaga é devolvida com as opções; a pergunta já
específica ("quanto falta receber do que já foi faturado") é respondida direto,
sem enrolação.

### A régua do recebimento — o caso que ensinou a regra

O dono desfez o "quanto falta receber" em quatro leituras, e todas as quatro
existem de verdade. Elas são etapas de uma mesma esteira:

```
CONTRATO (+aditivos)  →  MEDIDO  →  FATURADO (nota emitida)  →  RECEBIDO
```

| A pergunta, do jeito dele | A conta |
|---|---|
| "quanto falta receber do contrato inteiro, tendo sido medido ou não" | vigente − recebido |
| "quanto falta receber do que já está medido" | medido − recebido |
| "quanto falta receber do que já foi emitido nota" | faturado − recebido |
| "do que está medido, com nota ou sem nota" | medido sem nota, e faturado sem receber, separados |

✔ **FEITO em 10/09/2026.** As duas subtrações que faltavam
(`vigente − recebido` e `medido − recebido`) entraram no quadro do contrato, e
a pergunta **Quanto falta receber?** mostra a régua inteira, contrato a
contrato. Ela reusa o `quadro` da tela em vez de somar de novo — é o que
impede o número da pergunta e o da tela divergirem, e há teste exigindo que os
dois batam campo a campo.

**Como o assistente responde:** mostra **a régua inteira de uma vez**, com as
quatro linhas, em vez de um número solto. Assim a leitura que o dono queria já
está na tela, e ele não precisa ter acertado a pergunta. Só pergunta de volta
quando ele pedir explicitamente UM número.

Esse formato vale para toda pergunta com mais de uma leitura legítima:
**mostrar as leituras juntas costuma ser melhor que perguntar** — perguntar
fica para quando as opções mudarem o trabalho, não só o número.

**Três definições já estão fechadas** e o assistente pode usar sem perguntar:

- **Conta REDUTORA abate, não soma** (devolução, estorno, reembolso — grupo
  3.5). Todo total de custo já sai líquido.
- **O grupo 8 (compra de bens) É custo** desde 10/09/2026, e entra rateado na
  obra que o bem serve.
- **Fora do escopo responde "não encontrado"**, nunca "sem permissão" — vale
  também para o assistente. Dizer "sem permissão" sobre um número que existe já
  entrega que ele existe.

---

## 2. As perguntas, por área

Marcação: ⚠️ = a pergunta depende de uma palavra ainda sem definição, então o
assistente tem de confirmar antes de responder. 🔒 = a resposta muda conforme
quem pergunta (escopo por obra ou por autoria).

### Financeiro — títulos e pagamentos

✅ = **já responde**, em Financeiro › **Perguntar**. São funções escritas e
testadas, não consulta inventada na hora: todas passam pelo mesmo escopo por
obra e por autoria das telas, e cada resposta mostra de onde veio.

- ✅ **Como está o caixa dos próximos dias?** (vencido, hoje e os próximos 7,
  nas três faixas de uma vez) 🔒
- ✅ **O que tem a pagar num período?** — com obra opcional. Conta pelo
  VENCIMENTO da parcela, e a resposta diz isso 🔒
- ✅ **O que está vencido e não foi pago?** — com os dias de atraso 🔒
- ✅ **O que está parado esperando decisão, e de quem é a vez?** 🔒
- ✅ **Quais títulos estão sem documento anexado?** 🔒
- Quanto vou pagar para o fornecedor Y este mês? ⚠️
- Quanto já paguei este mês? E no mês passado?
- Quais títulos foram pagos duas vezes, ou têm risco de duplicidade?
- Quais títulos estão marcados como indedutíveis, e quanto somam?
- Qual o total por conta do plano, no período? ⚠️
- Quais lançamentos caíram em "Outros materiais" ou "Outras despesas"?
  (a pergunta que impede o plano de apodrecer)
- Quanto esta obra gastou em cimento este ano? 🔒
- Qual foi o maior gasto da obra X no mês? 🔒

#### Cancelamento de lançamento — perguntas abertas em 12/09/2026

Desde 12/09/2026 quem lançou cancela o próprio lançamento (enquanto ninguém
baixou nem conciliou), e quem lançou é avisado com o motivo. Isso torna
possíveis perguntas que antes nem faziam sentido — e **nenhuma delas responde
ainda**, porque o cancelamento vive no registro de eventos e não numa consulta
pronta:

- ❌ **Quais lançamentos foram cancelados este mês, e por quê?** 🔒
  Falta: uma resposta que leia o registro de eventos do título, trazendo quem
  cancelou, quando e o motivo escrito.
- ❌ **Quem cancelou a SP tal, e qual foi o motivo?** 🔒
- ❌ **Algum lançamento meu foi cancelado?** 🔒 — a resposta muda conforme quem
  pergunta, por definição.
- ❌ **Quanto foi cancelado em valor, por obra?** 🔒 — cuidado com a palavra:
  "cancelado" não é perda nem economia; é lançamento que não devia existir.
  Somar isso como se fosse dinheiro poupado seria número errado com cara de
  certo.
- ❌ **Quem mais cancela lançamento?** — é pergunta de qualidade do
  lançamento, não de culpa. Muita coisa cancelada na mesma obra costuma
  significar processo confuso, não pessoa desatenta.

⚠️ **A palavra ambígua aqui é "cancelado".** Um título CANCELADO nunca foi
pago; um ESTORNADO foi pago e desfeito. São coisas diferentes no dinheiro e no
imposto, e qualquer resposta sobre "cancelados" tem de dizer qual das duas está
contando.

#### Lote, comprovantes, calendário e atraso (16/12/2026)

- "O que tem no meu lote hoje, e quanto?" / "O que está no lote da Ana?" — Lote, grupo a grupo.
- "Quais SPs liberadas ninguém pegou para pagar?" — "Liberadas fora de qualquer lote".
- "Esta SP está no lote de quem?" / "Tem SP no meu lote que também está no da Ana?" — selo "também:"
  no Lote e "lote+N" em Solicitações. ⚠️ **muda conforme quem pergunta:** "meu lote" é o de quem
  olha; a mesma SP pode estar em vários lotes ao mesmo tempo (de propósito, como no Análise).
- "Quanto vence nesta semana / no dia 20?" — Calendário (total do dia e da semana).
  ⚠️ **"vence" × "foi pago":** o recorte "pago" usa a data em que SAIU DO BANCO, não o vencimento.
- "Quanto está vencido, e há quanto tempo?" — Relatórios › Contas a pagar (faixas 1-7 … >90).
  ⚠️ **"a pagar" aqui inclui o que ainda não foi aprovado** (está em aberto); o calendário separa
  como "não aprovado".
- "Com quem a gente mais deve?" / "Quem mais recebeu no mês?" — 30 maiores credores, somados por
  CNPJ/CPF (o mesmo credor cadastrado duas vezes vira uma linha).
- "Quais comprovantes ficaram sem baixar?" — Comprovantes e extrato › Para confirmar.
- "Quanto pagamos de juros por atraso neste mês / nesta obra?" — movimentações `JUROS_ATRASO`
  (conta 6.1.02), lançadas pela baixa do comprovante desde 16/12/2026. ⚠️ **antes disso** os juros
  pagos no ERP não foram lançados (a baixa registrava só a parcela); os do OMIE estão no OMIE.
- "Quanto o banco cobrou de tarifa neste mês?" — as tarifas lançadas pelo extrato são movimentações
  tipo TARIFA, por obra. ⚠️ Só as que passaram pela tela nova (ou foram lançadas à mão).
- 🔒 Tudo isso exige a ação "pagar" (o extrato, "conciliar"); o relatório segue o recorte por obra.
- ~~❌ "quanto pagamos de juros por atraso?"~~ — respondido: a diferença vira juros desde 16/12/2026
  (ver a pergunta dos juros acima).

#### Solicitações no jeito do Análise (16/12/2026, tarde)

- "Quanto falta pagar?" / "Quanto está atrasado?" — quadros do alto das Solicitações, sobre o filtro
  INTEIRO (não só a página). ⚠️ **"a pagar"** aqui é Status Pgt Pagar + Pago Parcial (LIBERADAS);
  o que ainda está em aprovação fica fora, ao contrário do relatório de atraso.
- "Quantas SPs faltam agendar?" / "Quanto está agendado?" — quadro Agendamento, embaixo.
- "Quanto sai de cada conta?" — Σ por conta corrente (filtro inteiro) e, para o que está marcado, a
  quebra embaixo do total na barra do alto. ⚠️ A conta é a que pagou → a do lote → a da obra.
- "Quanto vai em Pix, quanto em boleto?" — Σ por forma.
- "Quais SPs estão com cadastro incompleto / boleto inválido / boleto duplicado?" — filtro Situação.
  ⚠️ "Boleto duplicado" = a mesma linha digitável em outra SP não cancelada.
- "Qual a linha digitável / o Pix desta SP?" — QR / Código. 🔒 exige "pagar" e ver dados de pagamento.
- "Me dá a lista completa deste filtro" — Relatório Excel/PDF (todas as SPs, não só as 200 da página).
- 🔒 **Muda conforme quem pergunta:** tudo segue o escopo de quem olha (obra / autoria), e "no meu
  lote" é o lote de quem olha.


### Obras, contratos e medições

- Quais obras estão em andamento? ⚠️
- Qual o resultado da obra X hoje? ⚠️ 🔒
- Quanto já foi medido na obra X, e quanto falta do contrato? 🔒 ⚠️
- Quais medições estão aprovadas e ainda não foram faturadas?
  (candidata a virar aviso proativo, não pergunta)
- ✅ **Quanto falta receber?** — responde com a RÉGUA inteira: do contrato, do
  medido e do faturado, lado a lado (§1)
- ✅ **O que já foi medido e ainda não virou nota?** — o serviço foi feito, o
  custo já saiu, e a cobrança nem começou
- ✅ **O que já tem nota emitida e ainda não entrou?**
- Quais notas emitidas ainda não foram recebidas, e há quantos dias?
- Quanto de reajuste a obra X tem a receber? Quais medições entram na conta?
- Quais contratos vencem nos próximos 60 dias?
- ✅ **Quais obras não emitem nota hoje por falta de cadastro?** — confere os
  MESMOS quatro campos que a emissão exige (CNO, código IBGE, alíquota de ISS
  e empresa) e diz, obra por obra, o que falta em cada uma. Acha o cadastro
  pela metade antes de ele travar a emissão 🔒
- ✅ **Qual seguro garantia está vencido ou perto de vencer?** — o prazo em
  dias é seu (60 por padrão). Dias negativos são apólices que JÁ venceram.
  Obra sem data preenchida **não aparece**, e a resposta avisa: não aparecer
  não é o mesmo que estar em dia 🔒
- ✅ **Qual obra aberta está com a vigência do contrato vencida?** — as que
  precisam de aditivo de prazo ou de encerramento. "Aberta" aqui é a FASE
  gravada no cadastro, e a resposta diz isso com todas as letras 🔒
- Qual a margem da obra X? Como ela mudou nos últimos 3 meses? ⚠️

> **Por que "quanto custou a obra tal" não está com ✅.** É a pergunta mais
> óbvia deste assunto, e é justamente a que falta. "Custo da obra" ainda não
> tem uma definição escolhida (§1): o que foi lançado? o que foi pago? entra o
> que está em análise? entra rateio de administração? Cada leitura dá um
> número diferente, **todos com cara de certo**. Responder hoje seria escolher
> uma delas por você, em silêncio. A suíte tem um teste que recusa qualquer
> pergunta do grupo de Obras que use as palavras "custo", "resultado",
> "lucro", "margem" ou "gastou" — quem for construir esbarra nele e vem
> combinar a palavra primeiro.

### Suprimentos

- ✅ **Quais insumos estão cadastrados numa categoria?** — sem categoria dita,
  o catálogo inteiro com a contagem por categoria. A busca **ignora acento**
- ✅ **Quanto já pagamos por um insumo?** — o último preço, quando e de onde veio
- ✅ **O que a obra pediu e ainda não foi resolvido?** 🔒
- ✅ **Quais insumos estão sem conta do plano financeiro?**
- Quais cotações estão abertas e quais fornecedores ainda não responderam?
- Qual o melhor preço já pago pelo insumo X, e quando, e de quem?
- Este preço que estão me cobrando está acima do que costumamos pagar?
- Quanto esta obra comprou de material este mês? 🔒
- Quais pedidos de compra foram feitos e não foram recebidos?
- Quais fornecedores atendem a categoria X e na região Y?

### Locações (dentro do grupo de Suprimentos)

- ✅ **O que está locado agora, e em qual obra?** — com o custo por período 🔒
- ✅ **Qual locação já pedia decisão (comprar ou devolver)?** — junta os três
  avisos: aluguel que já pagou a compra, devolução vencida e prazo estourado 🔒
- ✅ **Que aluguel já venceu e ainda não virou título?** 🔒

### Pessoal

- Quantos colaboradores estão alocados na obra X? 🔒
- Quanto custou a folha da obra X este mês? 🔒 ⚠️
- Quais colaboradores estão com exame ocupacional vencido?
- Quanto foi gasto com EPI na obra X?

### Acesso: quem entra, e no quê (27/11/2026)

Nasceram da repaginação da tela de Operadores e da mudança que tirou o **cargo
base** da decisão. São perguntas que o dono fez de verdade nesta semana, e que
custaram um dia de trabalho por não terem resposta na tela.

- Quais telas o fulano abre quando entra no sistema? — **o cadastro responde
  agora**, na aba "O que faz"
- Por que o fulano cai no portal em vez das telas de dentro? — porque o perfil
  dele não abre nenhuma tela de escritório; sem perfil, porque o cargo base é
  de obra
- Quem está sem perfil de acesso escolhido? ⚠️ — **o sistema ainda não
  responde**: falta uma coluna ou um filtro na lista de operadores. Enquanto
  isso, a lista mostra o perfil de cada um
- Quantas telas este perfil abre? — o cadastro do perfil mostra o placar
- Quais pessoas estão neste perfil? — a lista de perfis mostra a contagem
- Quem tem ajuste de permissão fora do perfil, e qual? ⚠️ — **o sistema ainda
  não responde por pessoa toda de uma vez**: hoje é preciso abrir cada
  cadastro. O dado existe em `usuario_permissoes`
- Quem pode aprovar título hoje? / Quem pode liberar pedido de compra? 🔒
- Quem mexeu na permissão de fulano, e quando? — está na auditoria
  (`PERMISSOES_AJUSTADAS`), mas **não há tela que mostre isso** ⚠️

### Ponto eletrônico (módulo `ponto`, fase 1 — 03/10/2026)

O dia de uma batida é a `data_referencia`, não a hora do relógio: para o vigia
noturno, batida antes das 10h pertence ao dia anterior. "Trabalhou" aqui quer
dizer "tem batida"; presença, horas e faltas são regra da fase 3.

- O rosto do Fulano está sendo conferido em todas as batidas? Por quê? 🔒 (o nível da conferência que se adapta, na ficha: Em observação 100 %, Boa 50 %, Ótima 25 %, Exemplar 10 %; quem falhou ou é novo confere tudo — `core/confianca.py`)
- Quem é reincidente na foto do ponto? 🔒 ⚠️ ("reincidente" = 2 falhas ou mais em 60 dias, com os números da Configuração; rosto que não conferiu e o DP aprovou NÃO é falha)
- Quantas fotos deixaram de ser conferidas este mês para economizar, e quanto isso poupou? (dispensadas pelo nível × US$ 0,001; "este mês" = mês do calendário)
- Quem pediu este ajuste (ou entregou este atestado) do Fulano — foi ele mesmo ou alguém por ele? 🔒 (Validações › "Pedido por": a própria pessoa pelo celular ou no aparelho da obra, o responsável da obra por ela, ou o DP pelo ERP)
- Quantos pedidos o encarregado X lançou pela equipe este mês? 🔒 ⚠️ ("este mês" = mês do calendário; ainda não há contagem pronta — hoje só a busca de Validações, que mostra só os pendentes)
- Quem não bateu ponto hoje (ou ontem)? 🔒 ⚠️ (Quadro › "Sem nenhuma batida"; separar de "Falta": dia de descanso, feriado, atestado e férias também não têm batida e NÃO são falta)
- Quem está sem a batida de saída hoje? 🔒 (Quadro › "Falta a batida: Saída" — só quem bateu parte do dia)
- Quantas pessoas bateram o ponto completo esta semana, e quantas ficaram com buraco? 🔒 ⚠️ ("completo" = todas as batidas que a escala previa; "esta semana" = de segunda até hoje)
- Quais batidas foram incluídas em lote pela gestão, por quem e por quê? 🔒 (o pedido de ajuste com "incluída em lote pela gestão": motivo e quem aprovou ficam no pedido e na batida)
- Em que dia houve mais buraco no ponto este mês? 🔒 ⚠️ (Quadro › Resumo por dia, até 31 dias de uma vez)
- Quais vigias estão sem ronda surpresa ligada, ou sem celular liberado? 🔒 (Quadro › Tipo de pessoa › "Vigia com pendência"; "vigia" = jornada de vigia no ponto ou função com VIGIA no cadastro)
- Quantas horas foram abonadas por declaração de comparecimento este mês? 🔒 ⚠️ (Relatórios › Ausências justificadas: "horas abonadas" — só as aprovadas com "só o período"; as de "o dia todo" contam como dia; as de "nada" ficam registradas e não abonam; CID e documento só para o DP)
- O Fulano entregou declaração e faltou o resto do dia — foi descontado? 🔒 (o dia mostra a declaração e a escolha do DP: "só o período" desconta o resto; "o dia todo" abona; "nada" desconta tudo)
- Quantos ajustes de batida estão esperando, e quantos são críveis? 🔒 ⚠️ (Validações › Confiança do ajuste; "crível" é a sugestão do sistema, com os motivos — não é aprovação)
- Por que o ajuste do Fulano está pedindo atenção? 🔒 (os motivos aparecem na linha do pedido: dia sem batida, foto, fora da área, obra diferente, longe da escala, pedido tardio, muitos ajustes, negado recente)
- O feriado de PE vale para quais obras? Quais obras estão sem UF? (Configuração › Feriados: o número de obras ativas alcançadas e a lista das sem UF; a UF vem da coluna AC da C. Diários e, sem ela, do cadastro do ERP)
- Quantas batidas estão em conferência por rosto, por internet, por estar fora da área? 🔒 (Validações › Motivo; a categoria sai do texto do motivo — o que não casar é "Outro motivo")
- Quais tipos de abono e de licença existem, e quais abonam as horas? (Configuração › Licenças e abonos; `ponto.tipos_abono` e `ponto.tipos_licenca`, coluna `abona`)
- Quantos dias de "Treinamento externo" (ou outro abono da empresa) o Fulano teve? 🔒 ⚠️ (Relatórios › Ausências justificadas › Abonos; o que NÃO abona aparece com 0 dia abonado — as horas foram descontadas)
- Quais pedidos tiveram a obra corrigida pelo DP, de qual para qual, e por quê? 🔒 (`ponto.ocorrencia_alteracoes`, campo "obra"; também na janela do pedido)
- Quantos ajustes pedem uma obra em que a pessoa não bate? 🔒 ⚠️ (Validações › Motivo › "Obra em que a pessoa não bate": nos últimos 30 dias ela bateu, mas nunca nessa obra)
- Quais pedidos foram negados esta semana, e por quê? 🔒 ⚠️ ("esta semana" = de segunda até hoje; status NEGADA com `motivo_negativa`; a data é a da decisão, `atualizado_em`, não a do dia pedido)
- O Fulano ficou sabendo que o pedido dele foi negado? 🔒 (WhatsApp: `negativa_whatsapp` diz se quem negou mandou, e a fila `envios` tipo NEGATIVA diz se saiu; no aplicativo: `negativa_vista_em` preenchido = ele tocou no aviso; quem pediu por ele, `negativa_vista_solicitante_em`)
- Quem pediu este ajuste pelo Fulano? 🔒 (a partir da migração 014 do ponto, `solicitado_colaborador_id`; antes dela, só o nome em `solicitado_por`)
- Quantos negados foram pedidos de novo depois? (ainda não sei: o pedido novo não aponta para o negado — falta ligar um ao outro para contar)
- Quanto eu trabalhei este mês, e quanto ficou de débito? (aplicativo › Espelho do ponto: o da própria pessoa; "este mês" = mês do calendário, contado a partir de 16/10/2026; o mês aberto ainda pode mudar)
- Qual o espelho do Fulano, da minha obra? 🔒 (aplicativo › Consultar o ponto › a pessoa › "Espelho do ponto": só o responsável e o administrativo, e só de quem é da obra ou bateu nela; no ponto da obra, só da pessoa consultada pelo CPF)
- Qual o espelho do Fulano de 01/10 a 15/10? 🔒 (aplicativo › Espelho do ponto › "Um período": até 62 dias, a folha diz "Totais do período"; desde 29/10/2026)
- Quem baixou ou imprimiu o espelho de quem? (ainda não sei: a abertura da folha de outra pessoa fica só no log do servidor — falta guardar no banco para responder)
- Quais batidas foram corrigidas pelo DP (obra ou hora), por quem e por quê? 🔒 (a corrigida é AJUSTADA com `marcacao_origem_id`; a original fica REJEITADA, com "corrigida (X às HH:MM → Y às HH:MM): motivo" em `marcacao_decisoes`)
- Quantas batidas o Fulano bateu na obra errada este mês? 🔒 ⚠️ ("obra errada" = batidas corrigidas de obra pelo DP; a que ninguém corrigiu não aparece)
- Por que o Fulano está "em observação" na conferência do rosto? 🔒 (a janela da pessoa › Conferência do rosto: a frase do nível e as últimas conferências)
- Quem está com a foto de cadastro sem rosto (e por isso dá "sem rosto" em toda batida)? 🔒 (Fotos de cadastro › "Provavelmente errada", ou conferências SEM_CADASTRAL com "a foto de CADASTRO não tem")
- Quais batidas deste mês foram feitas pela busca do nome, e por quem? 🔒 (no aparelho da obra, a batida identificada pelo nome fica com "identificada pelo nome no aparelho da obra — <responsável conectado>" em quem registrou; ela sempre passa pela conferência do rosto)
- Alguma batida feita pelo nome reprovou na conferência do rosto? 🔒 (cruzar as identificadas pelo nome com o resultado da conferência; reprovação = alguém pode ter batido por outro)
- Quem mais esquece o CPF e bate pelo nome? 🔒 ⚠️ ("esquece" = bateu pela busca do nome; não sabemos se a pessoa estava sem o QR ou só não lembrou o CPF)
- Quantas vezes cada aparelho da obra usou a busca pelo nome? (ainda não sei: cada busca fica só no log do servidor, não numa tabela — falta guardar a busca no banco para contar)
- Quais pedreiros e serventes estão com batida faltando hoje? 🔒 (Quadro › Funções: PEDREIRO e SERVENTE marcadas + "Com batida faltando"; o filtro de funções aceita várias)
- Que alertas estão abertos da obra X? 🔒 (Quadro › "Com alerta aberto" + obra; só os alertas de uma pessoa e um dia — o alerta da obra inteira fica na tela de Alertas)
- Qual a qualidade do ponto dos vigias esta semana? 🔒 ⚠️ (Quadro › Tipo de pessoa: Vigia › visão Qualidade; "esta semana" = de segunda até hoje)
- O que vai para a contabilidade na folha de novembro? ⚠️ (Relatórios › Fechamento da folha: "folha de novembro" = do dia 26/10 ao 25/11; 26 a 31/10 é o "mês anterior", em planilha; 1 a 25/11 vai no .ps — só o inteiro — e o quebrado em planilha; o dia de corte é o parâmetro `fechamento.dia_corte`, nasce 25)
- Quantas horas extras inteiras foram no arquivo do Fortes, e quantos minutos ficaram para lançar à mão? (o Resumo do Excel do fechamento; o .ps leva o total do período por pessoa e percentual, com a data do dia 25)
- Quem ficou fora do arquivo do Fortes, e por quê? (aba Conferência do fechamento: sem ID Fortes, ID com mais de 6 dígitos, banco de horas, afastado)
- A hora extra de sábado na obra X é de quanto? ⚠️ (Configuração › Jornada e feriados › Percentual da hora extra: a regra da obra vence a do estado, que vence a padrão; "sábado" = o dia do calendário; feriado vence o dia da semana)
- Quais estados ou obras têm percentual de hora extra diferente do padrão? (a mesma tabela; desde 29/10/2026)
- Quantas horas extras cada funcionário fez em cada obra, dia a dia, na folha de novembro? 🔒 ⚠️ (Fechamento › "Horas extras por obra" — a obra é a do dia em que bateu, não a do cadastro; "folha de novembro" = 26/10 a 25/11; inclui quem tem banco de horas, marcado)
- Quantas faltas parciais o Fulano teve, e quantas horas faltaram? 🔒 ⚠️ (Relatórios › Faltas, desde 29/10/2026: "falta parcial" = dia com batida faltando ou só meio período batido; vale o período da escala com as duas pontas batidas, o resto é débito; o ajuste aprovado desfaz — o número muda até o fechamento)
- Quantas faltas cada um teve em outubro? 🔒 ⚠️ (Relatórios › Faltas: só falta SEM justificativa, pelas contas do espelho; "outubro" = do início do ponto, 16/10, ao fim do mês; quem não tem escala nem segue a padrão não tem falta — não é julgado)
- Quem teve atestado este mês, e quantos dias? 🔒 ⚠️ (Relatórios › Ausências justificadas › Atestado: só pedidos APROVADOS; "dias" = os que caem no período; CID só para o DP)
- Quantas horas extras a obra X fez na semana passada? 🔒 ⚠️ (Relatórios › Horas extras com o filtro de obra do CADASTRO — não há ainda extra por obra da batida; separa dia de trabalho, descanso e feriado)
- Quem está na escala de vigia? Quem está sem escala própria? 🔒 (Configuração › Escalas: "sem escala própria" segue a escala padrão da empresa, se escolhida)
- Quantos dias de viagem a serviço o Fulano teve? 🔒 (abono "Viagem a serviço"; Relatórios › Ausências justificadas › Abonos)
- Qual foto de cadastro está errada? 🔒 (Mosaico › Fotos de cadastro › "Provavelmente errada": das últimas 5 batidas conferidas, a maioria — e ao menos 2 — deu "outra pessoa")
- O atestado do Fulano bate com o que foi lançado? 🔒 (Validações: o confronto da leitura com o lançado — só depois de "ler com IA", e só o DP vê)
- Quem aprovou a batida das 17h do Fulano, e quem pediu? 🔒 (janela da batida › "O pedido que criou esta batida": quem pediu e por onde, cada etapa e quem aprovou; batida feita no aparelho não tem pedido)
- Quais batidas foram desconsideradas este mês, por quem e por quê? 🔒 ⚠️ ("este mês" = mês do calendário; ficam com situação REJEITADA e a decisão em `marcacao_decisoes` com o motivo começando por "desconsiderada:"; não há lista pronta — hoje só a janela de cada batida)
- Quem bateu fora do horário da escala ontem? 🔒 (Quadro › "Com batida fora do horário da escala": batida que não casa com nenhum horário previsto, até 2 h; quem não tem escala nunca entra — não há com que comparar)
- Quantas faltas foram abonadas em lote, e por quê? 🔒 ⚠️ (abonos do DP, um por pessoa e dia, com o motivo; não há contagem pronta por "em lote" — o abono em lote é igual ao individual)
- Quem está sem escala? 🔒 ⚠️ (Quadro › situação "Sem escala"; com a escala padrão da empresa escolhida, só quem tem escala própria com data futura fica sem — "sem escala" ≠ "escala padrão")
- Onde tem mais gente batendo ponto hoje (ou esta semana)? 🔒 ⚠️ (Quadro › Mapa e a lista "Onde tem mais gente": pessoas DIFERENTES que bateram na obra, não batidas; "esta semana" = de segunda até hoje)
- Quantas pessoas bateram na obra X no dia 20? 🔒 (Quadro › Mapa › dia 20 › bolha da obra; a obra é a da BATIDA, não a do cadastro)
- Em que obra o ponto está mais incompleto? 🔒 ⚠️ (a cor da bolha: % de dias completos ou com batida, sobre os dias que a escala julga; obra sem coordenada não aparece no mapa — está na lista embaixo)
- Quem da obra X não bateu nenhuma vez no período? 🔒 (janelinha da obra › "da obra sem nenhuma batida" e "Ver as pessoas"; "da obra" = obra do cadastro)
- Quantas batidas foram feitas fora da cerca esta semana, e onde? 🔒 (Quadro › Mapa › "mostrar onde cada batida foi feita": vermelho = fora; até 4.000 pontos, acima disso só os mais recentes)
- Quem bateu ponto no aparelho do Fulano ontem? 🔒 (janela da pessoa › Dia — só para quem responde por ponto da obra ou de equipe)
- Onde o Fulano estava quando bateu às 7h, e era dentro da obra? 🔒 (janela da pessoa › Dia › Mapa: a obra da batida, a cerca e a distância)
- De onde vem o ponto que a folha de outubro usa? ⚠️ (base mista: até 15/10/2026 o MobPonto; do início do ponto em diante, o ponto eletrônico — SÓ se a chave "A folha lê o ponto eletrônico" estiver ligada em Ponto › Configuração; desligada, tudo do MobPonto)
- Desde quando o ponto vale? (16/10/2026, ou a data de Ponto › Configuração › "Início do ponto"; o que vem antes foi teste da implantação — fica guardado e não conta em nada: espelho, folha, banco de horas, qualidade, mosaico, alertas)
- Quantas batidas o Fulano tem em 10/10/2026? ⚠️ (antes do início do ponto a resposta certa é "nenhuma que conte": havia batidas de TESTE, que não entram em resposta nenhuma — o assistente não deve somá-las)
- Quem bateu ponto hoje na obra X? 🔒
- Quantos dias o Fulano trabalhou em setembro? ⚠️ (dia com batida, não jornada cumprida)
- Quais batidas estão em análise, e por quê? (fora da cerca, obra sem coordenada, relógio, pessoa afastada)
- Quais aparelhos estão pendentes de aprovação?
- Por que o código do primeiro acesso não chegou para o Fulano? 🔒 (ficha da pessoa › "Código não chegou?": celular usado e de onde vem, o que impede, e o resultado do envio de cada código)
- Quem pediu a aprovação deste aparelho? (o pedido, desde 14/10/2026, só sai depois de entrar com CPF e PIN, e leva o nome de quem pediu; aparelho "sem nome" é de antes disso)
- Por que o Fulano não aparece no ponto? 🔒 (a busca de Pessoas responde: falta no ERP, desligado pela data de saída ou pela fase do Pipefy, CPF inválido, "não bate ponto", ou fora da cópia do Registro)
- Quantas horas extras pequenas ficaram fora do fechamento? ⚠️ (Fechamento › número "HE de até N min desconsideradas" e o Resumo do Excel; "pequena" = a hora extra do DIA de até N minutos, o N escolhido na tela; só o fechamento — o espelho mostra a hora extra como ela é)
- Quanto de atraso foi abatido das horas extras de fulano no fechamento? ⚠️ (Fechamento com "Abater os atrasos" ligado › coluna Saldo do calendário e o Resumo; "atraso" = só "Atraso ou saída antecipada", nunca falta parcial nem falta inteira; abate dentro do mesmo período, menor percentual primeiro; desligado = nada abatido)
- Quem teve horas a menos no período do fechamento? 🔒 ⚠️ (calendário de horas extras, em vermelho; "período" = 26 a 25; muda conforme a obra de quem pergunta)
- Qual o saldo de horas extras de fulano depois dos atrasos? ⚠️ (só existe com o abatimento ligado; com ele desligado, a resposta é "as extras são pagas inteiras e os atrasos descontados à parte")
- O vigia do 12x36 que trabalhou no feriado ganha hora extra? ⚠️ (na noite do ciclo, só o que passou do turno, pelo percentual do dia comum — o feriado é compensado na escala, art. 59-A; na folga do ciclo, a noite inteira é extra e o DP decide; "feriado" = o da obra em que ele bateu; a convenção coletiva pode mudar isso)
- Em que dia fica o turno da noite do vigia? (no dia em que ele ENTRA: a batida antes das 10h vai para a véspera — e, até o meio-dia, a que fecha o turno da véspera que ficou aberto quando a escala da véspera passa da meia-noite, ou com a jornada "vigia noturno"; "dia" = dia de trabalho, não o dia do relógio)
- Quais noites o vigia do 12x36 trabalha e quais folga? ⚠️ (automático, pelas batidas: a paridade em que ele mais trabalhou nos 30 dias anteriores — primeiro as noites a até 6 dias, antes e depois (acompanha quem muda de paridade); sem nenhuma por perto, a conta de 30 dias; o dia informado ao dar a escala só vale antes da primeira batida)
- Quem trabalhou noite fora do ciclo 12x36 este mês? 🔒 ⚠️ (alerta "Noite fora do ciclo" e a aba Conferência do fechamento; "este mês" = período do fechamento 26→25 na Conferência, mês do calendário nos alertas; não diz se foi troca ou extra — isso o DP decide)
- Algum vigia bateu no meio do turno da noite? 🔒 (aviso "Batida no meio do turno da noite"; a batida do meio não conta como saída — o turno vale da primeira à última; para saber se ele saiu de fato, olhar as rondas da noite)
- Quem pode consultar ou pedir pelas pessoas da obra X no aplicativo? (o responsável pelo ponto da obra; o administrativo de obra que está nela ou bateu nela na última semana; e quem o DP liberou para a obra — "liberado pelo DP"; mais quem foi liberado para pessoas específicas dela)
- Quem fulano alcança no aplicativo? De quem ele pode ver o ponto ou pedir ajuste? (janela da pessoa › Cadastro › "👥 Quem ela alcança no app": por obra, com a origem e se só consulta ou também pede; é o alcance do celular dele, de qualquer lugar — no ponto da obra ou dentro da cerca, o administrativo vê também a obra em que está)
- Quem tem acesso geral (todas as obras) no aplicativo? 🔒 (janela da pessoa › Cadastro › linha "No aplicativo": "liberado em todas as obras"; ainda não há uma lista de todas essas pessoas numa tela só — falta uma consulta que junte)
- Quem da minha obra está com o ponto em dia e quem precisa corrigir? (aplicativo › "Ponto da minha equipe": responde conforme quem pergunta — o responsável pelo ponto da obra vê quem bateu no aparelho dele; o administrativo e o liberado, o alcance da consulta; "este mês" = do dia 1 até ontem)
- Quem faltou ou está com batida faltando, por obra, para mandar no grupo? 🔒 (Relatórios › Fechamento › "Resumo dos problemas (WhatsApp)": marcar os tipos; "período" = o do fechamento, 26→25, ou só o mês corrente; a obra é a do dia, onde a pessoa bateu)
- Quem trabalhou em cada dia do período, com ou sem hora extra? 🔒 (Relatórios › Fechamento › "Calendário geral" ligado: o ✓ é o dia trabalhado no horário; "período" = o do fechamento, 26→25; não entra quem não trabalhou dia nenhum nem faltou)
- Quem da empresa X trabalhou em obra de outra empresa no período? 🔒 ⚠️ (Relatórios › Fechamento, com a empresa escolhida: as obras de outras empresas vêm no fim, na parte "Funcionários da X que também trabalharam em obras de outras empresas"; "da empresa X" = a empresa do CADASTRO da pessoa (sem ela, a da obra do cadastro); a obra é a do dia, onde a pessoa bateu; desde 25/11/2026; ❌ quem é de OUTRA empresa e trabalhou numa obra da X não aparece nesse recorte)
- Que dias do Fulano foram corrigidos por ajuste? 🔒 (Relatórios › Fechamento › Horas extras por obra: o ✎ ao lado do dia; na janela da pessoa, as batidas "AJUSTADA"; desde 25/11/2026)
- O que foi aprovado (ou negado) nas Validações na semana passada, e por quem? 🔒 (Validações › "Já decididos": a data é a da DECISÃO, não a do pedido; pedidos e batidas em conferência; desde 30/11/2026; muda conforme quem pergunta)
- O que exatamente foi abonado na declaração do Fulano no dia X? 🔒 (o espelho › clique na declaração: o horário da declaração e o abono — dia todo, só o período, N horas ou nada)
- O Fulano está no aviso com redução de jornada? Qual? 🔒 (o pedido de desligamento › "Redução da jornada no aviso trabalhado"; no espelho, os dias do aviso dizem "Aviso prévio — 2 horas a menos por dia" ou "7 dias corridos de folga no fim"; desde 30/11/2026)
- Quem tem banco de horas sem o acordo assinado? 🔒 (Ponto › Banco de horas: "⚠ acordo pendente"; alerta "Banco de horas sem o acordo assinado"; desde 30/11/2026 o acordo não trava o cadastro)
- Quanto do banco do Fulano venceu e foi pago? 🔒 (Ponto › Banco de horas › a pessoa: os lançamentos "Pagamento" feitos por "sistema (crédito vencido do banco)"; vão para o fechamento como hora extra; desde 30/11/2026)
- Quem vai sair com saldo no banco de horas? 🔒 (alerta "Vai sair com saldo no banco de horas"; e a Conferência do fechamento; "sair" = data de saída marcada no cadastro)
- A hora extra de domingo do Fulano foi para o banco? ⚠️ (não: desde 30/11/2026, domingo e feriado vão para a folha com o percentual do dia, mesmo para quem tem banco; o total aparece na janela do banco da pessoa)
- Quais faltas parciais deste fechamento são provavelmente batida esquecida? 🔒 (Fechamento › Conferência: "⏱️ PROVÁVEL BATIDA ESQUECIDA … NÃO DESCONTADA" = número ímpar de batidas no dia, fora do desconto até alguém conferir; o quadro "Para conferir" diz quantas; ligando "Descontar também as prováveis batidas esquecidas" elas voltam às faltas, marcadas; desde 01/12/2026. ⚠️ "provável" — o sistema não sabe se a pessoa trabalhou; com número par, como só a manhã, pode ser meia falta de verdade)
- A falta parcial do Fulano no dia X foi de manhã ou de tarde? 🔒 (o nome diz: "Falta parcial (manhã)", "(tarde)", "(noite)" ou "(dia todo)" — o período da escala que ficou sem uma das pontas batidas; no calendário, a letra M/T/N; desde 01/12/2026)
- O abono da declaração do Fulano foi corrigido? Por quem, de quanto para quanto? 🔒 (o pedido mostra "Abono corrigido pelo DP": o que era, o que ficou, quem, quando e o motivo; desde 01/12/2026)
- Que horários foram tirados do ranking por falha do sistema, e por quem? 🔒 (Ponto › Qualidade › "Horários desconsiderados no ranking": dia, das/às, o motivo e quem cadastrou; dentro deles, batida faltando, ajuste, foto e batida fora da obra não contam no ranking de ninguém — a folha não muda; desde 09/12/2026)
- Alguém tentou bater ponto e foi recusado por causa do celular? Quem, quando? 🔒 (alerta "Tentou bater por celular não liberado": por pessoa e dia, com o código do aparelho; aparelho pendente, bloqueado, vencido ou desconhecido; desde 30/11/2026 — as recusas de antes estão gravadas, mas só aparecem no alerta se caírem na janela dele)
- Alguma batida de vigia está no dia errado (a manhã do plantão contada como saída da noite de folga)? 🔒 (não há lista pronta; o DP aperta Ponto › Pessoas › "🔄 Refazer o dia das batidas de todos os vigias" e a resposta diz quantas batidas mudaram e de quem — últimos 62 dias, mês fechado não muda; desde 30/11/2026. O sistema ainda NÃO sabe responder "quais estão erradas" sem refazer)
- Que permutas de plantão foram lançadas ou aprovadas este mês? 🔒 ⚠️ (pedidos "Permuta de plantão" — compensação com subtipo PERMUTA e o colega; aprovada, os dois lados estão aprovados; as de antes de 31/10 são "Troca de plantão com …"; "este mês" = mês das noites, não do pedido)
- Que permutas o sistema achou e ninguém aplicou? 🔒 (Validações › "Permutas que o sistema identificou nas batidas": últimos 35 dias, só vigias do 12x36; é sugestão — pode ter sido hora extra de fato)
- Quem bate ponto por exceção (fora da regra da planilha)? 🔒 (janela da pessoa › Cadastro › "Bate ponto?": "Sim, por exceção", com o motivo, quem e quando; ainda não há uma lista que junte só esses — falta uma consulta)
- Quem não bate ponto mas entra no aplicativo? 🔒 (desde 31/10/2026: Pessoas › botão "Não bate ponto" + filtro "Foge do padrão" › Administrativo de obra / Liberado pelo DP; na janela de cada um, a linha "Entra no aplicativo?")
- Quais vigias trocaram o plantão este mês? 🔒 ⚠️ (as trocas "prováveis" — identificadas pelas batidas, ainda não confirmadas — estão na Conferência do fechamento e na janela de cada um; as CONFIRMADAS são as compensações "Troca de plantão com …"; "este mês" = período do fechamento 26→25 na Conferência, mês do calendário na janela)
- Por que fulano não recebeu o código (ou o QR) do ponto? (ERP › Mensagens, filtro pelo tipo ou pelo CPF: "Barrado na origem" / "Sem destinatário" / "Falhou" com o motivo; e a janela da pessoa › "🔑 código de acesso" com os últimos 5 códigos — CPF digitado errado aparece como "CPF não encontrado")
- Quais obras só batem entrada e saída (intervalo pré-assinalado)? (Configuração › Obras e cerca › "Batidas por dia" = 2; o almoço é o da escala, mostrado em itálico no espelho — não é batida registrada)
- Fulano teve feriado no dia X? ⚠️ (vale o feriado da obra em que ele trabalhou: a da batida do dia; sem batida, a do dia com batida mais perto; sem batida no mês, a do cadastro — não necessariamente a obra do cadastro do ERP)
- Qual a obra de fulano? ⚠️ (duas respostas: a do PONTO — onde mais bateu nos últimos 60 dias, a que a janela da pessoa e o espelho mostram — e a do CADASTRO do ERP; sem batida, só a do cadastro; dizer qual das duas)
- Qual o % de ajustes da obra X (ou de fulano) este mês? 🔒 ⚠️ (Qualidade › coluna "% de ajustes"; "% de ajustes" = batidas que entraram por pedido de ajuste ÷ todas as batidas válidas do mês — NÃO é o número de pedidos, um pedido pode incluir várias batidas; a incluída em lote pela gestão não conta; "este mês" = mês do calendário até ontem)
- Quais as 10 melhores obras e os 20 melhores funcionários do ponto no mês? 🔒 (Qualidade › "Mensagem para o WhatsApp"; só quem entra no ranking: obra com 10 funcionários ou mais, funcionário com 10 dias de trabalho ou mais; muda conforme as obras de quem pergunta)
- Quanto a declaração de comparecimento do Fulano abonou? 🔒 (o dia mostra: "o dia todo", "só o período" — só a parte dentro do expediente, desde 30/10/2026 —, "Xh abonadas" ou "não abonada"; Relatórios › Ausências justificadas, coluna "Horas abonadas")
- Quais compensações ainda estão a cumprir, e quais não foram cumpridas? 🔒 (a cumprir: aba Conferência do fechamento e o espelho; não cumpridas: o aviso "compensação não cumprida" no espelho, no Quadro e nos alertas — a folga vira falta ou falta parcial quando o dia trabalhado veio ANTES dela; quando vem DEPOIS, a falta cai no dia trabalhado (desde 21/11/2026); desde 30/10/2026; ❌ ainda não há uma lista só das compensações)
- Que horas extras foram negadas na conferência, por quem e por quê? 🔒 (Fechamento › Horas extras por obra: riscadas; o motivo no passar do mouse; `ponto.horas_extras_negadas` — desde 29/10/2026, migração 019; ❌ ainda não há uma lista só das negadas)
- O Fulano entra na conta de horas extras e faltas? ⚠️ (só quem é CTPS na coluna "Tipo" da planilha de colaboradores; prestador de serviço bate ponto, mas fica fora do fechamento e dos relatórios de Faltas, Horas extras e Banco — desde 29/10/2026)
- Quem pediu o abono do Fulano, e quem aprovou? 🔒 (Validações e a janela da pessoa: o pedido guarda quem pediu — o supervisor no ERP, o responsável ou o administrativo no aplicativo, ou a própria pessoa — e cada etapa de aprovação; desde 29/10/2026 o abono é pedido como os outros pedidos)
- Quem foi marcado como "não bate ponto", por quem e por quê? 🔒 (Pessoas › botão "Não bate ponto": a coluna "No ponto" traz "marcado no ponto: <motivo>"; a janela diz quem marcou e quando — desde 29/10/2026, migração 018; antes disso a marcação não guardava o porquê)
- Quem não bate ponto por ser PJ, pró-labore ou da obra ESCRUSSAS? 🔒 (desde 29/10/2026, pela planilha de colaboradores: colunas AY "Tipo de Contrato" e AA "obra"; Configuração › Geral › Base de pessoas dá o número; Pessoas › botão "Não bate ponto" lista os nomes, com "pela planilha de colaboradores: <tipo>" na coluna "No ponto")
- Quantos afastados há hoje, e eles batem ponto? (Configuração › Base de pessoas, "Afastados" = Fase Atual da planilha, coluna AX; não batem e não aparecem nas listas, mas entram no aplicativo para mandar atestado)
- Quantas batidas foram recusadas esta semana, e de que aparelho?
- Que obras tiveram batida ontem, e quantas pessoas bateram em cada uma? 🔒 (a pessoa é da obra quando tem batida nela no dia; batida rejeitada não conta)
- Quem bateu na obra X neste mês? 🔒 ⚠️ ("bateu na obra" = tem batida nela no mês; quem bateu em duas obras aparece nas duas — não é a obra do cadastro)
- Em que obra o Fulano bateu em cada dia do mês? 🔒 (coluna Obra do espelho)
- Qual obra bate o ponto mais completo este mês? E a pior? 🔒 ⚠️ ("completo" = dia em dia: todas as batidas previstas na hora, sem ajuste — `core/qualidade.py`; a falta conta na obra em que a pessoa mais bateu)
- Quem são as pessoas que mais precisam de atenção no ponto? 🔒 (aba Qualidade, "Precisam de atenção": menores pontos)
- Quem pediu mais ajustes que o limite neste mês? 🔒 (limite configurável, nasce em 3; os negados contam)
- Como está a equipe do responsável pelo ponto da obra X? 🔒 ⚠️ ("equipe" = quem bateu nos aparelhos dele no mês, não a obra do cadastro)
- Quantos pontos o Fulano fez no mês, e por quê? 🔒 (70% índice + 30% fotos boas − 5 por ajuste pedido, desde o primeiro, − 5 por dia com batida faltando — desde 29/10/2026; antes, só o ajuste acima do limite tirava ponto)
- Qual é a melhor obra do ranking deste mês? ⚠️ ("melhor" = mais pontos, e os pontos da obra são a média das pessoas pesada pelos dias de cada uma nela; só entram obras com 10 funcionários ou mais no mês; "este mês" = a competência do calendário, do dia 1 até hoje — não o período de fechamento da folha)
- Quem são os 25 melhores funcionários no ponto este mês? (aplicativo › 🏆 Ranking do ponto, ou a aba Qualidade; só entra quem tem 10 dias de trabalho ou mais; no empate, à frente quem pediu menos ajustes, depois menos batidas faltando, menos faltas e mais dias)
- Em que posição eu estou no ranking? 🔒 (cada pessoa vê a sua no aplicativo; quem tem menos de 10 dias de trabalho vê quantos dias tem e quantos faltam — a posição dos outros não sai do servidor)
- Por que a obra X não aparece no ranking? (menos de 10 funcionários com batida no mês: ela aparece abaixo da linha, sem posição, com o asterisco)
- Quando o ranking foi calculado? (a tela diz a hora; é refeito de 2 em 2 horas, das 6h às 20h, e o mês passado uma vez por dia — um ajuste aprovado agora só entra na próxima conta)
- Quem foi o primeiro do ranking do mês passado? (aplicativo › Ranking › "Mês passado"; guardado em `ponto.parametros`, chave `ranking.AAAA-MM`; ❌ ainda não sei de meses antes de 29/10/2026 sem refazer a conta — o ranking guardado começa nesse dia)
- Quantas pessoas do cadastro batem ponto, não batem, estão afastadas ou desligadas? 🔒 (Pessoas: os botões em cima da lista trazem a contagem de cada grupo, para a busca e os filtros escolhidos; "afastado" e "desligado" vêm do cadastro ou da planilha; muda conforme as obras de quem pergunta)
- Quantos atestados a IA leu sozinha este mês, e quanto custou? (painel de IA do ERP, operação `ponto_atestado_automatico`; o "ler com IA" manual é `ponto_atestado`; "este mês" = mês do calendário)
- Qual atestado a IA não conseguiu ler? ❌ (ainda não há lista: a falha fica só no registro do servidor e o pedido aparece sem leitura nas Validações — falta guardar a falha no pedido)
- Quem dobrou o plantão este mês? 🔒 (Validações: batida "possível plantão dobrado"; depois de validada, o dia de descanso com trabalho e extra no espelho; ❌ ainda não há lista só dos plantões dobrados; "este mês" = mês do calendário)
- As horas que a turma fez a mais num dia, compensadas saindo mais cedo no outro, entram como hora extra? ⚠️ (sem nada lançado, SIM: o dia longo é extra e o curto fica devendo; com a **Compensação de horas** aprovada — dia das horas a mais + dia mais curto —, as horas a mais pagam as a menos pelas batidas: o que sobra continua extra, o que falta continua devendo; a turma toda pelo Quadro › "Compensar horas…"; desde 06/11/2026; "hora extra" = o que passou do previsto da escala)
- Quem tem hora extra no mês e está devendo horas no mesmo período? ⚠️ (Fechamento › Conferência, "hora extra com horas devendo", por pedaço da folha; e Relatórios › Horas extras › por pessoa, coluna "Devendo no período"; "devendo" = atraso, saída antes e falta parcial — a falta do dia inteiro NÃO entra; quem tem banco de horas não aparece)
- Quem ainda não assinou a folha de ponto do mês? 🔒 (aplicativo › "Assinaturas da folha", por quem conduz a equipe; Alertas › "Folhas de ponto sem assinatura", por obra, do dia 10 do mês seguinte em diante; "o mês" = o mês da folha, já fechado; prazo dia 20 do mês seguinte; muda conforme a equipe de quem pergunta)
- Onde está a folha assinada do Fulano de outubro? (ERP › janela da pessoa › Pedidos › "Folhas de ponto assinadas" › abrir o PDF)
- Quem ainda não assinou o termo do ponto? 🔒 (Ponto › Pessoas › filtro "Termo do ponto: Falta assinar", e a coluna "Termo"; Alertas › "Termo do ponto sem assinatura", um por obra do cadastro, com os nomes; no aplicativo, "Termo do ponto" para quem conduz a equipe; só quem bate ponto precisa; quem é admitido já entra faltando; desde 07/11/2026; muda conforme as obras de quem pergunta)
- O Fulano assinou o termo do ponto? Quando, e como? (janela da pessoa › Pedidos › "Termo do ponto": no próprio celular, ou com quem conduziu — com o PIN dela ou com a foto dela na hora — e o PDF)
- Quem se recusou a assinar o termo, e por quê? (Ponto › Pessoas › filtro "Termo do ponto: Recusou"; o motivo aparece passando o mouse no selo e na janela da pessoa)
- Quantos já assinaram o termo do ponto? (Ponto › Pessoas › a contagem ao lado de cada opção do filtro "Termo do ponto", no grupo "Bate ponto"; ⚠️ se o texto do termo mudar, quem assinou o antigo volta a contar como "falta")
- Onde tiro o AFD e o AEJ para a fiscalização? (Ponto › Configuração › "Arquivos da fiscalização": uma empresa e um período; a empresa é a da obra em que a pessoa bateu; precisa do nº de registro no INPI preenchido; ❌ ainda sem o .p7s da assinatura digital)
- Quais aparelhos da obra estão com a câmera travando? (Alertas › Tipo de alerta "Câmera do aparelho travada": a mesma imagem para pessoas diferentes no mesmo aparelho; e as batidas com o motivo "a câmera do aparelho da obra travou"; desde 06/11/2026; ❌ ainda não há uma lista por aparelho — o alerta diz a pessoa e a obra)
- Quantos funcionários bateram ponto este mês, e quantas batidas foram? ⚠️ (Ponto › Painel, "Este mês × o anterior"; "este mês" = do dia 1 até ONTEM; muda conforme as obras de quem pergunta; desde 11/11/2026)
- Quantas batidas foram corrigidas por ajuste na quinzena, e isso melhorou? ⚠️ (Ponto › Painel, "Esta quinzena × a anterior": o cartão "Batidas corrigidas por ajuste" com a diferença; quinzena = 1 a 15 ou 16 ao fim do mês; com tamanhos diferentes, a comparação é por dia; a inclusão em lote da gestão não conta)
- Que obras pioraram no ponto do mês passado para este? (Ponto › Painel, tabela das obras: "piorou" = a nota caiu mais de 3 pontos; as que pioraram aparecem primeiro; muda conforme as obras de quem pergunta)
- Quantos atestados houve no mês, e quantos dias? (Ponto › Painel, cartão "Atestados": os aprovados que tocam o período, os dias contados só dentro dele; as declarações de comparecimento à parte)
- Que batidas faltam ao Fulano entre tal e tal dia, pela escala? 🔒 (janela da pessoa › "📅 Completar o período pela escala" › "Ver o que vai entrar": a prévia dia a dia, sem gravar nada; até 31 dias; só quem trata o ponto; desde 13/11/2026)
- Quantas batidas a gestão incluiu em lote para o Fulano? (ajustes com o motivo "incluída em lote pela gestão" — no espelho e nos pedidos da pessoa; ❌ ainda não há um relatório só dessas)
- O Fulano compensou a folga do dia X? Quanto faltou? (espelho do dia da folga: "Compensação incompleta — <dia trabalhado> cobriu Xh das Yh; faltam Zh", ou "Compensação não cumprida — nada coberto"; a regra é hora por hora: a folga fica paga no que o dia trabalhado rendeu além do previsto dele; desde 13/11/2026 os dois avisos são separados)
- O Fulano folgou no recesso e ainda vai pagar com sábado — onde isso aparece? 🔒 (no dia da folga: "Compensação (a pagar com o trabalho em DD/MM/AAAA)"; na folha de ponto do mês da folga, em "Observações — compensações", o combinado; enquanto o sábado não chega, a Conferência do fechamento avisa "ainda a cumprir"; desde 21/11/2026)
- Quem não pagou o sábado da compensação? Que falta foi lançada por isso? 🔒 ⚠️ (desde 21/11/2026, na folga paga DEPOIS a falta cai NO SÁBADO, no mês dele — "Compensação não cumprida — este dia pagaria a folga de DD/MM/AAAA" —, e a folga continua folga no mês dela; o relatório de faltas mostra o motivo na coluna "Motivo"; se o sábado foi trabalhado em parte, é falta parcial do que faltou; "este mês" = o mês do sábado, não o da folga)
- Quais prestadores de serviço da empresa X faltaram (ou fizeram hora a mais) no mês? 🔒 ⚠️ (Ponto › Relatórios, "Quem entra: Prestadores de serviço" e "Empresa"; desde 25/11/2026; ⚠️ "prestador" = quem bate ponto sem carteira — autônomo, estágio…; PJ e pró-labore não batem ponto; "empresa" = a do cadastro da pessoa, ou a da obra dela)
- Me dá as folhas de ponto dos prestadores da empresa X. 🔒 (Relatórios › monte o relatório com o vínculo e a empresa › "Folhas de ponto do recorte": uma por pessoa, até 150)
- Quem ainda não assinou o termo de compensação? E o aviso prévio? 🔒 (ERP › Ponto › Assinaturas, "Documentos para assinar": cada documento do DP aberto, com o prazo e se venceu; desde 23/11/2026 o termo de compensação nasce sozinho da compensação de dia aprovada — um por pessoa por lançamento)
- O que está esperando o DP validar? 🔒 (Ponto › Assinaturas, "Esperando o DP validar": o papel assinado por foto e a recusa com testemunhas — só valem depois de aceitos; o assinado na tela com o PIN vale sozinho)
- Quem não assinou a folha de ponto do mês? 🔒 ⚠️ ("o mês" = o último mês FECHADO dos dois anteriores; Ponto › Assinaturas › Folha de ponto, por obra; ⚠️ conta quem tem assinatura guardada — uma folha assinada que mudou depois, com o mês reaberto, ainda aparece como assinada ali; o aplicativo de quem conduz refaz essa conta)
- O que o Fulano já assinou? Me mostra o documento. 🔒 (a ficha › 📄 Documentos: os documentos do DP, as folhas de ponto assinadas e o termo do ponto, cada um com o PDF; a folha que falta não aparece ali)
- A compensação já vale antes de o termo ser assinado? (sim — decisão do dono, 23/11/2026: o lançamento vale; o termo é cobrança; havendo discordância, o DP cancela a compensação em Ponto › Assinaturas e o termo cai junto)
- Quem está no recesso de fim de ano, e com que sábados paga cada folga? 🔒 (os pedidos de compensação cuja descrição começa com "Recesso" — lançados pelo Quadro › "Recesso — folgas a compensar…", um por pessoa e por dia de folga; desde 22/11/2026; ❌ ainda não há uma lista só do recesso: hoje é pela Validação/pedidos de cada pessoa ou pelo espelho)
- A pessoa assinou que ia compensar? 🔒 (a folha de ponto assinada tem as observações de compensação junto: a do mês da folga diz o combinado, a do mês do sábado diz se foi cumprido; desde 21/11/2026 elas entram no lacre da folha — ❌ isso NÃO é o acordo escrito que a lei pede para compensar fora do mês: o sistema não guarda esse acordo)
- Que rondas foram feitas sem foto, e de quem? (Alertas › Tipo "Ronda registrada sem foto", um por ronda, com o motivo; e nas telas Rondas / Quadro › Rondas o chip "· sem foto"; desde 17/11/2026; a localização sempre foi gravada)
- Quais alertas do mês passado ainda estão abertos? (Alertas › Período "Mês anterior", Situação "Abertos"; "mês passado" = o DIA do alerta no mês anterior, não o dia em que o alerta foi criado; desde 10/11/2026)
- Quantos alertas a obra X tem abertos? (Alertas › filtro "Obra", com a contagem de cada; muda com o período, o tipo e a gravidade escolhidos, e com as obras de quem pergunta)
- Quantos alertas de cada tipo estão abertos? (Alertas › filtro "Tipo de alerta", com a contagem de cada; muda com a situação e a gravidade escolhidas, e com as obras de quem pergunta)
- Como tiro o espelho da equipe inteira de uma vez? 🔒 (aplicativo › Ponto da minha equipe › "📄 Espelhos da equipe (PDF)": um arquivo com uma folha por pessoa, as MESMAS pessoas do resumo; para uma obra só, escolha a obra no resumo antes; até 150 folhas por vez; desde 05/11/2026; ❌ ainda não há no ERP — lá é uma pessoa por vez, em Espelho › Imprimir)
- Por que o celular do Fulano aparece bloqueado? 🔒 (a ficha › Aparelhos: cada aparelho com o código, a situação e o motivo do bloqueio — "trocado por outro celular da mesma pessoa" é o mais comum; o celular mostra o mesmo código)
- Quem foge do padrão no ponto (celular, pedidos pelo celular, administrativo, liberado, ronda, banco, exceção à planilha)? 🔒 (Pessoas › filtro "Foge do padrão", com a contagem de cada um; antes ficava em Configuração › Pessoas › Exceções, que deixou de existir em 31/10/2026)
- Quem está batendo numa obra diferente da do cadastro? 🔒 (Pessoas, "Batendo em" em destaque; últimos 30 dias)
- Por que o celular do Fulano está bloqueado, e quem bloqueou? (`dispositivos.motivo_bloqueio` e `bloqueado_em`; "arquivado por X" = excluído da lista com batidas; "trocado por outro celular" = aprovaram outro aparelho dele)
- Quais batidas foram feitas sem internet, e quanto tempo demoraram para chegar? 🔒 (`marcacoes.sem_internet`; a hora da batida é `timestamp_servidor`, a chegada é `recebida_em` — desde 16/10/2026, só no ponto da obra)
- Que obras ficam sem internet com frequência? ⚠️ ("frequência" = dias com batida guardada sem internet no período; depende de o aparelho ter batido nelas)
- Por que a batida sem internet do Fulano está em conferência? (hora não comprovada — o aparelho reiniciou ou o relógio foi mexido —, ou CPF fora da lista do aparelho; o motivo está na batida)
- O aparelho da obra X tem batida guardada esperando internet? — **o sistema ainda não sabe**: a fila mora no próprio aparelho e só aparece quando chega. Falta o aparelho avisar quantas guarda quando se conecta.
- Qual foi a última batida da Maria? Em que obra?
- Quais fotos de batida ainda não subiram para o Drive?
- Quantas horas extras a obra X fez no mês? 🔒 ⚠️ ("extra" = o que passou da escala, depois da tolerância de 5/10 min da CLT; o adicional em dinheiro é da folha)
- Quem faltou ontem sem justificativa? 🔒
- Quem está de atestado / de férias esta semana? 🔒 (o motivo médico só o DP vê)
- Quantos atestados esperam o DP? Quantos ajustes esperam o encarregado? 🔒
- Qual o saldo do banco de horas do Fulano? O que vence nos próximos 30 dias? 🔒 (só quem tem banco; falta de dia inteiro não entra no banco)
- Quem atrasa sempre no mesmo dia da semana? 🔒
- Quem bateu ponto em dois lugares longe em poucos minutos? 🔒
- O mês de setembro do ponto já foi fechado? Quem fechou?
- Quem ainda não criou o PIN do celular? 🔒
- Quais aparelhos estão bloqueados, e por quê?

**QR Code, mosaico e sinais de fraude (migração 003 do ponto, 03/10/2026):**

- Quem bateu por QR Code e quem digitou o CPF hoje na obra X? 🔒 (a batida guarda
  como a pessoa foi identificada: celular dela, CPF no tablet, QR do WhatsApp ou QR
  do "Meu ponto")
- Quem ainda não recebeu o QR Code? Quando troca o QR do Fulano? 🔒
- Quantas mensagens de QR saíram hoje? Quantas estão na fila? Alguma falhou?
- Alguém mostrou QR Code antigo no tablet esta semana? 🔒 ⚠️ (QR antigo = já
  trocado por um mais novo que a pessoa usou, ou vencido há 3 dias; é sinal de
  cópia, não prova)
- O mosaico de ontem da obra X foi conferido? Por quem? Quantas fotos foram
  marcadas como suspeitas? 🔒
- Quais obras têm mosaico obrigatório, e quem é o responsável de cada uma?
- Quem bateu sem foto esta semana? Quem teve foto escura ou sem rosto? 🔒
- Tem foto repetida (a mesma imagem em batidas diferentes)? 🔒 ⚠️ ("repetida" =
  a mesma imagem mandada de novo, não "parecida"; foto nova da mesma pessoa no
  mesmo lugar não conta)
- Algum tablet teve fila rápida demais (5 ou mais pessoas com menos de 4 s entre
  uma e outra)? 🔒 ⚠️ (é convite a abrir o mosaico, não prova de fraude)

**Ronda surpresa dos vigias noturnos (migração 011 do ponto, 13/10/2026):**

- O vigia Fulano fez as rondas ontem à noite? Quantas de quantas? 🔒 ⚠️ ("ontem à
  noite" = o turno que COMEÇOU ontem, à tarde ou à noite, e terminou hoje de manhã;
  a ronda fica no dia da entrada)
- Quem perdeu ronda esta semana? Em que obra, a que horas? 🔒
- A ronda do Fulano foi feita na obra, ou longe? A quantos metros? 🔒 ⚠️ ("na
  obra" = dentro da cerca da obra do turno; a distância é a do GPS do celular)
- Quem está marcado como vigia (faz ronda)? 🔒
- Quantas rondas não saíram por falta de telefone ou WhatsApp fora? 🔒
- Por que o vigia não recebeu ronda na noite X? (sem entrada batida não há ronda —
  folga, falta, ou entrada fora da faixa das 15h às 23h)
- **Ainda não responde:** "o vigia ficou na obra a noite toda?" — a ronda prova
  presença em 4 momentos sorteados, não o tempo todo. O sistema deve dizer isso, e
  não "sim".
- Algum tablet recebeu muitos CPFs que não são de ninguém? 🔒
- Quem tentou bater ponto fora da área da obra esta semana? A quantos metros?
  🔒 ⚠️ ("fora da área" = fora da cerca de TODAS as obras ativas com
  coordenada; desde 04/10/2026 essa batida é recusada, não entra no espelho)
- Quais obras estão sem coordenada (e por isso não detectam nem bloqueiam)?
- Quais pedidos de ajuste de batida estão esperando o encarregado, e por qual
  motivo (celular quebrado, sem internet, esqueci…)? 🔒
- Quem mais pede ajuste de batida no mês? 🔒 ⚠️ ("pedido" conta os horários:
  um dia com duas batidas esquecidas são dois pedidos)
- Quais batidas foram feitas com a obra escolhida na lista (não detectada), e
  com que justificativa? 🔒
- O que está esperando validação hoje? De quem? Há quanto tempo? 🔒 ⚠️ (depende de
  quem pergunta: o encarregado vê só as obras dele; "esperando validação" junta
  pedidos, batidas em conferência, mosaicos e aparelhos)
- Quem valida o ajuste de batida? E a compensação? (a regra está na Configuração;
  atestado é sempre do DP)
- Qual pedido está parado há mais de 3 dias? 🔒
- Quantas pessoas estão ativas no Registro de Colaboradores? Quantas faltam no ERP?
  ⚠️ ("ativo" = critério da Análise de SPs: sem saída já chegada e sem fase
  "desligado"; a resposta é tão nova quanto o último "Atualizar cadastro")
- Quem bateu ponto e não está no Registro? 🔒
- Qual o raio da cerca da obra X? Ela bloqueia ou manda para conferência?
- Quais obras aparecem no ponto hoje? E quais foram escondidas? ⚠️ ("aparecer" =
  está na aba C. Diários com status que não começa por "Conclu"/"Distrat",
  enquanto a planilha for a base de obras; com o ERP como base, status ATIVA)
- Quais obras ativas estão sem coordenada, ou com a coordenada escrita errada?
  (a tela da Base de obras lista, com a linha da planilha e o motivo)
- A coordenada da obra X veio da planilha ou do ERP?
- Quando a C. Diários foi lida pela última vez? Deu erro?
- De que coluna da planilha o status está sendo lido? Ela parece ser a certa?
  (03/11/2026 — a coluna **V** manda, porque é a que o dono declarou; o nome do
  cabeçalho é a rede de segurança e a tela avisa quando o status mudou de lugar,
  quando a maioria das linhas vem sem status, ou quando nenhuma obra aparece
  como concluída na planilha inteira)
- Quais obras a planilha diz concluída e o ERP ainda tem como ativa? 🔒
  (03/11/2026 — normalmente NENHUMA: a leitura da planilha encerra no ERP
  sozinha. A lista nominal e o botão ficam na Base de obras para o que concluiu
  antes de isto virar automático)
- Quantas obras foram encerradas no ERP na última leitura da planilha? Quais?
  (fica nos "Detalhes da última leitura", na Base de obras)
- Quem encerrou esta obra, e por quê? ⚠️ (obra encerrada pelo botão da Base de
  obras tem na trilha a origem `PONTO_C_DIARIOS`, o texto exato da planilha e a
  fase anterior — é o que permite desfazer quando a linha estava errada)
- Quem pode bater no próprio celular? Quem tem banco de horas? Em que aparelho
  alguém bate por outros? 🔒 (o padrão não se cadastra: a resposta é a lista de
  EXCEÇÕES; quem não está nela bate só no aparelho da obra e não tem banco)
- Quais celulares tentaram bater sem ser exceção? (recusas "celular próprio sem
  exceção cadastrada")
- Quais aparelhos param de bater nos próximos 15 dias? Quais já pararam por
  liberação vencida? Quais estão sem batida há 30 dias? (todo aparelho se renova
  a cada 90 dias; o de grupo, 15) — Validações › "Aparelho a renovar ou desativar"
- Quem está num grupo e não bate mais nele?
- Quantas licenças de casamento/luto/doação de sangue houve no ano? Quem já usou
  a doação de sangue nos últimos 12 meses? ⚠️ ("no ano" = últimos 12 meses para o
  limite da lei; "ano civil" é outra conta)
- Quantos pedidos vieram do aparelho da obra, do responsável no ERP e do próprio
  celular? (origem do pedido)
- Quais batidas foram para conferência por fila rápida ou foto que não deixa
  ver? De quem foi trocado o QR por sinal de fraude?
- Quem foi desligado e ainda tinha celular aprovado ou QR valendo? (o ponto fecha
  sozinho; a resposta é o que foi fechado e quando)
- Quem não tem escala própria e está sendo julgado pela escala padrão? 🔒
- Quanto a conferência do rosto gastou este mês? Quantas fotos não conferiram?
  De quem? ⚠️ ("este mês" = mês civil, horário de Fortaleza; o custo é o gravado
  em cada conferência, não a fatura da AWS) 🔒
- Quais obras, dias e horários estão fora da conferência do rosto?
- Quem ainda não tem foto cadastral (e vai ganhar a da primeira batida)?
- Quem é o responsável por cada aparelho do ponto? Quais aparelhos estão com o
  Fulano? (07/10/2026: todo aparelho tem responsável — no celular pessoal é o
  dono; no ponto da obra e no de equipe, quem fica com ele) ⚠️ ("aparelho da
  obra" pode ser o celular da empresa OU o próprio de alguém designado — o tipo
  é "Ponto da obra", não quem pagou o celular)
- Quais aparelhos foram bloqueados porque o responsável saiu da empresa?
- Quem é administrativo de obra? Quem faz pedidos pelo próprio celular? (08/10/2026)
- Quantas batidas fora da obra (com explicação) foram para conferência este mês,
  de quem, com que motivo, e a que distância? ⚠️ ("este mês" = mês civil) (09/10/2026)
- Quem pediu aprovação de celular novo já tendo um aprovado (troca de celular)?
- Quantos pedidos foram lançados no ponto da obra, pela consulta por CPF, e para quem? (10/10/2026)
- **Ainda não responde:** "quem consultou o ponto do Fulano no aparelho da obra?" — a consulta por CPF não é registrada, só o pedido que nasce dela.
- Quais obras batem só entrada e saída (intervalo pré-assinalado)? (09/10/2026) ⚠️
  nelas "batida faltando" e "intervalo curto" não valem para o dia de duas
  batidas — o intervalo é o da escala
- Quantos pedidos foram lançados pelo administrativo ou pelo responsável da obra
  em nome de outra pessoa, e por quem? (origem "pelo responsável")
- O administrativo Fulano pode ver o ponto do Beltrano agora? ⚠️ muda conforme ONDE
  ele está (a cerca da obra, ou as obras em que bateu na última semana) e o mês consultado — a
  resposta é "hoje, aqui", não um "sim" fixo
- **Ainda não responde:** "quem consultou a folha do Fulano?" — a consulta não é
  registrada, só o pedido que nasce dela.
- Quantos pontos da obra, celulares pessoais e pontos de equipe estão valendo
  hoje, por obra?
- **Ainda não responde:** "o celular da obra é da empresa ou da pessoa?" — o
  sistema não guarda de quem é a propriedade do aparelho, só o tipo e o
  responsável.
- "A pessoa da foto é mesmo o Fulano?" — só com a conferência do rosto (AWS)
  ligada, e só nas batidas que entram na regra dela: a resposta é "conferiu" ou
  "não conferiu" com a cadastral, nunca certeza; sem ela, quem confere é gente,
  no mosaico. **Ainda não responde:** "quantas pessoas
  usaram o QR de outra" — o sistema vê o QR antigo e o rosto no mosaico, não a
  troca de celular em si.

### Conciliação e banco

**Comprovante solto no título e baixa parcial (20/12/2026):**

- Quais títulos foram pagos em parte, e quanto ainda falta de cada um?
  (título "pago em parte" com parcela em aberto nascida de baixa parcial — a
  trilha guarda BAIXA_PARCIAL com o pago e o que restou)
- Quais baixas foram feitas apesar de um aviso (favorecido ou CNPJ diferente
  do credor)? ⚠️ ainda NÃO: o "conferi os avisos" não fica guardado por aviso;
  falta registrar quais avisos a pessoa aceitou.
- Quanto pagamos de juros por atraso este mês, e em quais títulos?
  ("este mês" = data do pagamento; juros são movimentações JUROS_ATRASO)

**Juros, "Por quê?" e o nome que o banco usa (21/12/2026):**

- Quantas baixas conciliaram com juros, e quanto de juros a conciliação
  lançou sozinha? (conciliações com método AUTOMATICA_JUROS; os juros são
  JUROS_ATRASO ligados à mesma linha do banco — ⚠️ juros também nascem pelo
  comprovante do título; para "quanto pagamos de juros" some os dois)
- Por que esta SP está baixada e não aparece no banco? (o "Por quê?" da
  baixa: linha em outra conta, fora da janela, valor com juros, extrato com
  buraco, baixa em dobro)
- Quais baixas vieram do OMIE sem os juros que o banco debitou? ⚠️ ainda
  NÃO como lista: só baixa a baixa, pelo "Por quê?".
- Que nomes o banco usa para este credor? (aprendido das conciliações À MÃO;
  as automáticas não ensinam)

**Pendências da sincronia (21/12/2026):**

- O que a sincronia deixou pendente e ninguém resolveu? (`sincronia_pendencias`
  com `resolvida_em` vazio, por tipo: não entrou / arquivo / aviso)
- Quais arquivos do Pipefy não vieram, e por quê? (tipo ARQUIVO — o motivo vem
  no texto: acima de 20 MB, link vencido, recusado)
- Há quanto tempo esta pendência existe, e quantas rodadas a acusaram?
  (`primeira_vez`, `vezes`)
- Quem marcou como resolvido, e quando? (resolvida_como A_MAO, resolvida_por)
- ⚠️ "resolvida" tem dois sentidos: SOZINHA (a causa sumiu) e A_MAO (alguém
  olhou e dispensou — a causa pode continuar lá). Perguntando "quantas foram
  resolvidas", separar as duas.
- O que o OMIE diz deste movimento que não entrou? (o texto da pendência, depois
  de "no OMIE:": entrada/saída, categoria, cliente, observação)
- Quem completou a obra de um lançamento pela lista? (evento
  CENTRO_DE_CUSTO_DEFINIDO / a tradução, com quem e quando)
- ⚠️ ainda NÃO: pendência anterior a 21/12/2026 — a lista começa vazia na
  publicação; o passado só está no resumo de cada rodada.

**Gestão em cima do extrato e Beevale (21/12/2026):**

- Quais contas estão com buraco no extrato este ano? (mês sem nenhuma linha
  ENTRE dois meses com linhas — panorama › faixa dos meses)
- Há quanto tempo não chega extrato da conta X? (último lançamento × hoje)
- Quanto falta conciliar, e há quanto tempo? (⚠️ "falta conciliar" = linhas
  SEM TÍTULO + EM PARTE; o valor é o que falta explicar, com sinal; idade
  pela data do BANCO, não da importação)
- Quais são os maiores lançamentos sem conferência? (top 10 por valor que
  falta explicar, todas as contas e anos)
- O que está anotado como pendência? (observação na linha — migração 156)
- Qual é o saldo da conta X e quanto dele está conciliado? (⚠️ depende do
  saldo inicial: sem ele, o "saldo" é só a soma do extrato)
- Quem conciliou mais este ano? (⚠️ conta LINHAS ligadas por pessoa; o
  automático aparece como "o sistema")
- Quanto pagamos de taxa à Beevale? (TARIFA com descrição "Taxa da Beevale")
- ⚠️ ainda NÃO: "quanto entrou/saiu por categoria no extrato" — a linha do
  banco não tem categoria própria; vem do título ou da movimentação ligada.

**Complemento pelo Pipefy (21/12/2026):**

- O que o Pipefy completou neste título, e quando? (trilha do título:
  COMPLETADO_PELO_PIPEFY; tabela `pipefy_complemento`)
- Quantos títulos ainda não foram lidos no Pipefy? (ref_pipefy preenchido e
  sem linha em `pipefy_complemento`)
- Quais baixas continuam sem comprovante mesmo depois do Pipefy? (pagamento
  sem comprovante e título já lido 10 vezes)
- Quanto de juros veio do Pipefy? ⚠️ "juros" aqui = JUROS_ATRASO lançados
  pelo complemento (evento com "juros"); some com os da conciliação e do
  comprovante para o total.

**Devoluções e o extrato de cada arquivo (20/12/2026):**

- Quais devoluções de Pix entraram e ainda não foram ligadas a pagamento
  nenhum? (linhas de entrada "Sem título" classificadas como devolução)
- Esta devolução é de qual pagamento? (mesmo CPF/CNPJ no histórico da saída e
  da volta, mesmo valor, até 120 dias antes — é SUGESTÃO, não certeza)
- Quanto voltou de pagamentos este ano, e de quais títulos? (conta 9.1.04 —
  fora da DRE)
- Do extrato de dezembro, quantas linhas ainda falta olhar? ⚠️ "do extrato
  de dezembro" = linhas DAQUELE arquivo, não da conta inteira.

- Quantos títulos ainda não estão conciliados? Quanto somam?
- Quais lançamentos do extrato não têm título correspondente?
- Qual o saldo de cada conta bancária?
- Quais pagamentos foram feitos pela conta errada e ainda não foram
  ressarcidos? (é a conta 9.1.03 com saldo diferente de zero)

**Perguntas que a varredura de 11/09/2026 tornou possíveis — e que valem como
conferência do próprio sistema:**

- O extrato importado bate com o saldo do banco naquele mês?
  ⚠️ **Se der diferença em mês ANTIGO, provavelmente é linha perdida na
  importação** — dois pagamentos iguais no mesmo dia viravam um só até
  11/09/2026. Reimportar o OFX do período resolve.
- Alguma parcela tem mais de um pagamento registrado? (a partir da migração
  061 o banco não deixa mais entrar; a pergunta serve para o que entrou antes)
- Quais linhas do extrato foram conciliadas e depois desfeitas, e por quê?
- Quanto já foi PAGO e quanto ainda está em aberto, por obra?
  ⚠️ **Depende de quem pergunta** — cada pessoa vê só as obras dela.
  📌 Desde 11/09/2026 "pago" é a soma dos pagamentos de verdade, rateada pela
  obra; antes o relatório olhava a situação do título e mostrava título pago
  pela metade como inteiramente em aberto.

**Perguntas que o banco × ERP de 18/12/2026 tornou possíveis** (tela
Conciliação › "Banco × ERP, lado a lado"):

- O saldo da conta X no ERP bate com o do banco? Quanto é a diferença?
  ⚠️ **Depende do SALDO INICIAL** — a comparação parte do saldo "no fim de um
  dia" definido na tela (ou, sem ele, do que a sincronia com o OMIE gravou).
  Sem saldo inicial, os dois partem de zero e só a DIFERENÇA vale.
- Em que mês (ou dia) o banco e o ERP começaram a divergir?
- O que o ERP baixou e o banco não mostrou? (só dentro do período que os
  extratos cobrem — fora dele, quem falta é o extrato)
- O que passou pelo banco e não tem nada no ERP?
- Faltou importar extrato de algum período? (o "buraco de extrato")
- O saldo que o banco declarou no arquivo bate com o que o extrato soma?
  (não batendo, faltou linha na importação)
- Quais linhas do extrato estão explicadas só EM PARTE, e quanto falta?
- Esse Pix pagou quais títulos? Quanto foi de juros em cada um?
  📌 Juros de pagamento agrupado são rateados pelo valor de cada título e
  lançados como JUROS_ATRASO ligados à linha do extrato.
- Quanto entrou "não contabilizado" e ainda não saiu?
  📌 É o saldo da conta 9.1.02 "Entradas e saídas não contabilizadas" (até
  20/12/2026 o tipo se chamava "Recebimento indevido"). Fica fora da DRE e não
  tem obra.
- A DRE inclui tarifa, rendimento e juros? Sim, desde 20/12/2026 (antes só
  somava título e esses ficavam de fora).
- ❌ **Ainda não responde:** "quanto pagamos de juros por atraso, por credor"
  só soma direito o que entrou pelo ERP; o que veio do OMIE não traz juros
  separados.

### Quem vê o quê (perguntas que o recorte por obra tornou possíveis)

Desde 12/09/2026 o padrão do ERP é **limitar a informação a quem está
associado à obra**. Isso muda a resposta de quase toda pergunta conforme quem
pergunta — e cria perguntas novas sobre o próprio acesso:

- Quais obras eu enxergo?
- Quem tem acesso à obra X? (e quem é de fora da empresa nessa lista)
- O parceiro fulano enxerga o quê, exatamente?
  ⚠️ **Depende de quem pergunta** — só quem cadastra operador alcança isso.
- Tem alguém cadastrado sem obra nenhuma associada? (essa pessoa não vê nada,
  e provavelmente é cadastro pela metade)
- 📌 **Toda pergunta de dinheiro, de equipe e de documento já responde
  recortada** pelas obras de quem pergunta. Duas pessoas fazendo a MESMA
  pergunta recebem números diferentes, e isso é o certo — não é defeito.

### Uso do sistema (o relatório de trabalho)

- O que fulano fez no sistema hoje? E esta semana?
- Quantos títulos cada pessoa lançou este mês?
- Onde a fila está parada — quem tem mais coisa esperando decisão?
- Quanto gastamos de IA este mês, e por pessoa?
- Quem entrou no sistema hoje, e a que horas foi a primeira e a última ação?
  ⚠️ **Nunca apresentar isto como jornada de trabalho** — ver o porquê no
  `ROTEIRO.md`.

---

## 3. Perguntas que o sistema AINDA NÃO consegue responder

Vale mais do que parece: é a lista do que falta, escrita na forma como o dono
pergunta. O assistente deve responder "isto eu não sei, e é porque falta X" —
nunca chutar.

| A pergunta | O que falta |
|---|---|
| "Quanto esta obra deu de lucro depois de tudo?" | rateio da administração sobre as obras — não existe regra definida |
| "Este orçamento está batendo com o realizado?" | não há orçamento por obra cadastrado no ERP |
| "Quanto tempo leva do pedido até a entrega?" | o recebimento existe, mas não há medida de prazo montada |
| "Quem é o melhor fornecedor?" | não há nota de desempenho (prazo, qualidade, recusa) |
| "Quanto vou precisar de caixa nos próximos 90 dias?" | previsão existe por título; falta juntar com o previsto a receber |
| "Quanto o Fulano vai receber de extra / adicional noturno em reais?" | o ponto dá os MINUTOS (extra, noturno reduzido); o valor em dinheiro é regra da folha e da convenção coletiva |
| "Qual o arquivo AFD/AEJ do mês para a fiscalização?" | os arquivos fiscais são a fase 3 do ponto; a estrutura já guarda o que eles precisam |
| "Quem está na obra agora?" (presença física) | o ponto sabe quem bateu, não quem saiu sem bater; "bateu e ainda não saiu" é o mais perto disso |

---

## 3b. Perguntar escrevendo — e os três finais possíveis

A tela tem um campo de texto. O que a pessoa escreve passa por
`core/perguntas/entender.py`, que **não toca no banco** — só diz QUAL pergunta
a frase é. Ser uma operação de texto pura é o que permite essa rota ser aberta
a todo operador sem mentir: quem responde continua sendo a rota do grupo, com
a ação dela.

Três finais, e os três são honestos:

| Final | Quando | O que a tela faz |
|---|---|---|
| **Entendi** | uma pergunta ganha das outras com folga | responde, já com os filtros que a frase disse |
| **Qual delas?** | duas ou mais empatam no topo | mostra as empatadas e deixa escolher |
| **Ainda não sei** | nada casa | diz isso, guarda a pergunta e sugere as parecidas |

**O empate vira pergunta de volta, não escolha.** É a regra que o próprio dono
deu: *"talvez valesse a pena questionar, se não tivesse sido bem específica"*.
Sem ela, "o que está sem nota" — que empata entre três perguntas, porque
**"nota" quer dizer duas coisas no ERP** (a que recebemos, anexada ao título, e
a que emitimos ao cliente) — seria respondida com uma delas, com ar de certeza.

**A frase também diz os filtros.** "Me manda a lista dos insumos da categoria
hidráulico" tem a categoria escrita ali; respondê-la com o catálogo inteiro
seria ignorar metade do que a pessoa falou. (Aconteceu na primeira versão:
3.285 insumos em vez de 305.)

**Ainda é casamento por PALAVRAS, não IA** — e isso é escada, não teto. Quando
a chave da OpenAI existir em produção, a IA entra exatamente aí, escolhendo a
mesma chave com mais jeito, e o resto não muda uma linha. O que nem ela
entender continua caindo no mesmo lugar honesto: "isto eu não sei".

## 3c. Perguntar FALANDO, e perguntar sobre um DOCUMENTO

Desde 11/09/2026 a pergunta pode entrar de três jeitos. Os três terminam no
mesmo lugar — **menos um**, e a diferença é o que esta seção existe para
deixar clara.

| Como você pergunta | Quem responde | Dá para conferir? |
|---|---|---|
| Escrevendo | código escrito e testado | sim, a resposta diz de onde veio |
| **Falando** | código escrito e testado | sim — idem |
| **Anexando um documento** | **a IA lendo o arquivo** | sim, olhando o papel |

### Falar

O áudio **não responde nada**: ele vira texto, o texto cai na mesma caixa de
escrita, e **você lê antes de mandar responder**. Isso não é burocracia: "a
pagar" e "apagar" soam igual, e uma pergunta mal ouvida respondida em silêncio
seria o pior defeito que essa tela poderia ter.

O botão do microfone só aparece onde o navegador deixa gravar. Recusar o
microfone não quebra nada — a caixa de escrita continua ali.

### Anexar

Este é o **único** ponto da área de Perguntar em que a resposta vem da IA, e a
tela avisa em amarelo. Por que é aceitável aqui e não no resto: **o documento
está na sua mão.** Se a IA ler R$ 1.248,00 onde está R$ 12.480,00, você vê no
papel. Um total somado sobre dez mil lançamentos, não — e é por isso que aquele
é código e este pode ser IA.

Duas coisas que a tela deixa explícitas, de propósito:

- **Nada é gravado.** Ler não é arquivar. Para guardar o documento, o caminho
  continua sendo o Arquivo.
- **O que a IA não conseguiu ler, ela declara** — e isso aparece, em vez de
  ficar escondido atrás de uma tabela com cara de completa.

### Os dois dependem da chave de IA — e ela está ligada

Falar e anexar são as duas únicas coisas desta tela que usam IA, e portanto as
duas únicas que dependem da chave do serviço (`OPENAI_API_KEY`). **Ela está
configurada em produção**, com esse nome, e aparece em Configurações › Saúde do
sistema › "O que está ligado".

Se um dia ela sair do ar, os dois botões recusam com uma frase dizendo isso, e
**todo o resto da tela continua igual** — as perguntas sobre o que já está no
ERP são respondidas por código escrito e testado, sem IA nenhuma e sem custo.

## 3d. Onde se pergunta, e como se continua

Desde 11/09/2026 o assistente está no **canto de toda tela** — botão redondo,
painel que abre por cima. Não é mais uma aba do Financeiro: as perguntas já
alcançam obras, contratos e suprimentos, e ficar lá dava a entender que era
coisa de um módulo só.

A tela cheia continua em `/erp/perguntar` (o ⤢ do painel leva até ela), para
resposta com tabela grande.

### Dá para continuar a conversa

| Você escreve | O que acontece |
|---|---|
| "o que tem a pagar hoje" | responde |
| "e da obra Triunfo?" | **repete a anterior** trocando a obra — e diz isso |
| "e a elétrica?" | idem, quando a pergunta anterior tem um filtro só |
| "o que está sem nota da obra X" | **não** é continuação: tem assunto próprio |

A frase *"Repeti a pergunta anterior — X — trocando obra = Triunfo"* aparece
em cima da resposta, sempre. Sem ela, você acharia que ele entendeu a pergunta
nova — e não entendeu: ele repetiu a anterior.

Quando a frase curta empata entre duas perguntas, ele continua perguntando de
volta em vez de escolher.

## 3e. O que está ESCRITO nos documentos

Desde 11/09/2026 o assistente também responde sobre o que está nos documentos
arquivados — contrato, edital, norma —, e não só sobre os números do banco.

- ✅ **O que os documentos dizem sobre um assunto?** — "o que o contrato diz
  sobre reajuste", "qual o prazo de garantia", "procure multa por atraso" 🔒

**Esta é a única família de perguntas que não faz conta nenhuma.** A resposta é
um pedaço de texto que já estava escrito, e o que o sistema garante não é o
número: é **de qual documento saiu e em que trecho**. As « » marcam onde as
suas palavras aparecem.

### Três coisas que valem a pena você saber

**1. Só aparece o que você já podia ver.** A busca passa pelo mesmo recorte da
tela do Arquivo — faixa de sigilo e obra designada. Quem é preso a uma obra não
lê o contrato da outra; quem não alcança documento de pessoal não o encontra
aqui. Decisão sua, com todas as letras: *"quem vê o quê tem que estar associado
às suas permissões"*.

**2. A busca é por PALAVRA, não por sentido.** Ela entende família de palavra —
"reajuste" acha "reajustar" e "reajustados" — e ignora as palavras de ligação.
Mas **não** acha "correção monetária" quando você procura "reajuste". Quando
não achar, são duas causas bem diferentes, e a resposta diz as duas: ou o
documento não está no Arquivo, ou ele usa outras palavras.

O passo seguinte, se isso incomodar, é o índice por significado — que acha
mesmo com outras palavras e custa por documento. Decisão sua: *"vamos começar
do simples, depois a gente decide se parte pro caro"*.

**3. Quando aparecer uma frase de resumo em cima, ela foi escrita pela IA
lendo SÓ os trechos de baixo.** Ela não consulta o banco e não lembra de nada
por fora. Os trechos continuam ali, e são eles a resposta — a frase é só a
leitura em voz alta. Sem chave de IA, a frase some e os trechos ficam.

## 3f. Perguntar sobre UM documento — o contrato da obra, por exemplo

Desde 12/09/2026, pedido seu: *"tem um contrato de uma obra e eu quero
perguntar alguma coisa sobre ele"*. No Arquivo, cada documento tem o botão
**Perguntar**. Você aponta o documento e a IA lê o texto DELE.

**A diferença para a busca de cima, e ela é grande.** Lá você procura uma
palavra no acervo inteiro e recebe os trechos que casaram. Aqui você pergunta
sobre um documento só, e a IA lê o documento — não a palavra.

Perguntas que passam a funcionar (e não funcionavam antes):

- ✅ **Qual o prazo de garantia deste contrato?** 🔒
- ✅ **Como é o reajuste, e a partir de quando?** 🔒
- ✅ **Qual a multa por atraso?** 🔒
- ✅ **O que este contrato exige na entrega da medição?** 🔒
- ✅ **Quem são as partes e qual o objeto?** 🔒
- ✅ **Tem cláusula de retenção de garantia? De quanto?** 🔒
- ✅ **Esta certidão vale até quando?** 🔒
- ✅ **Este documento fala em multa? O que exatamente?** 🔒

🔒 = **a resposta depende de quem pergunta.** O documento passa pelo mesmo
recorte do Arquivo: quem é preso a uma obra não pergunta sobre o contrato da
outra — e ouve "documento não encontrado", nunca "sem permissão", porque dizer
"sem permissão" confirmaria que aquele documento existe.

### As três coisas que decidem se dá para confiar

**1. A resposta nunca vem sozinha.** Embaixo dela ficam os trechos do
documento, na íntegra. E o sistema PROCURA cada trecho dentro do documento
antes de mostrar: trecho que a IA escreveu mas que não está lá é descartado, e
a resposta sai marcada como **não conferida** — "trate como pista, não como
resposta". É a única defesa real contra um número inventado com cara de
citação.

**2. Documento que é FOTO ou digitalização não é lido.** Decisão sua em
12/09/2026: *"não ler escaneados por hora"*. O sistema responde "este documento
é uma imagem, não consigo ler o texto dele" — ele não chuta. Ler escaneado
exigiria IA olhando página por página, e isso custa por documento; é um
acréscimo à parte, para quando você quiser.

**3. Documento muito longo entra pelos trechos que falam do assunto**, não
inteiro — e a tela avisa quando isso acontece. É o que mantém o custo em
centavos por pergunta.

### O que ainda NÃO dá

- ❌ **"Compare este contrato com o da outra obra"** — hoje é um documento por
  pergunta. Falta poder apontar dois.
- ❌ **"Continue perguntando sobre o mesmo documento"** — cada pergunta é
  independente; ela não lembra da anterior.
- ❌ **Perguntar sobre documento escaneado** — falta a leitura por imagem, que
  custa por documento (acima).
- ❌ **"Qual dos meus contratos tem a multa mais alta?"** — isso é varrer o
  acervo comparando cláusulas, não ler um documento. Precisaria do índice por
  significado.

## 3g. A resposta vira RELATÓRIO — Excel e PDF

Desde 12/09/2026, pedido seu: *"se eu quiser, olha, gera um relatório em PDF de
um determinado assunto, gera um relatório em Excel com essas informações"*.

Toda resposta que tem TABELA ganha dois botões embaixo dela: **⬇ Excel** e
**⬇ PDF**. Vale no painel do cantinho e na tela cheia.

**Quem monta o arquivo é o sistema, não a IA.** São os mesmos números da
resposta, exportados — e isso é o que importa: relatório escrito por IA é
relatório que ninguém pode conferir.

Três coisas que valem saber:

- **O arquivo leva TODAS as linhas que a resposta trouxe**, mesmo quando a
  tela mostra só as primeiras. Exportar só o que está visível seria uma
  armadilha silenciosa.
- **O cabeçalho do arquivo diz de onde veio**: a frase da resposta, a tela de
  origem e quem gerou, com data. Planilha sem procedência é número sem origem,
  e três meses depois ninguém sabe o que era.
- **Resposta sem tabela não vira arquivo** — o botão nem aparece. É o caso do
  trecho de contrato: ele é texto, não planilha.

## 3h. Encaminhar a informação por WhatsApp

Desde 12/09/2026, pedido seu: *"às vezes a gente quer encaminhar alguma
informação pra alguém (…) referente a um título financeiro"*.

- **No lançamento** (Financeiro › Solicitações, abrindo a ficha): botão
  **↗ Encaminhar**. Vai credor, valor, forma de pagamento, conta, obra,
  vencimento de cada parcela, descrição e situação.
- **No documento** (Arquivo): botão **Enviar** — o nome do documento, o tipo e
  até quando vale.
- Para **operadores cadastrados** (a lista aparece pronta) ou para um **número
  avulso** com DDD. Dá para mandar o arquivo junto e escrever um recado.

**As três travas, para você saber o que está protegido:**

1. **Ninguém encaminha o que não pode ver** — passa pelo mesmo recorte por obra
   da tela. Sem isso, encaminhar seria a porta dos fundos do controle de acesso.
2. **Fica registrado quem mandou o quê para quem, e quando.** A mensagem sai do
   sistema e o ERP não controla o que acontece depois; o que ele pode fazer é
   dar nome ao que saiu.
3. **Número que não parece telefone é recusado** antes de sair, e a tela mostra
   o texto inteiro antes do disparo. Enviado não volta.

⚠️ **O que NÃO vai, nunca:** senha, chave de acesso e dado bancário completo.
Mensagem de WhatsApp é o lugar mais fácil de vazar que existe na empresa.

Perguntas que isso torna possíveis, e que **ainda não respondem**:

- ❌ **O que foi encaminhado deste lançamento, e para quem?** 🔒 — o registro
  existe; falta a consulta pronta.
- ❌ **Quem mais encaminha informação para fora?** — pergunta de processo, não
  de culpa: muito encaminhamento costuma significar que falta alguém ter
  acesso à tela.

## 3i. Os relatórios — e a palavra que faltava separar

Em 12/09/2026 a tela de Relatórios ganhou **fluxo de caixa projetado**, **curva
ABC**, **consolidado por empresa** e a exportação em **Excel e PDF** (era a
única tela do ERP que só dava CSV).

⚠️ **E uma palavra entrou para a lista das ambíguas: "total da obra".**

Até então, "totais por obra" somava o que a obra vai **RECEBER** com o que ela
**CUSTOU**, num número positivo só — porque a medição a receber e a nota a
pagar moram na mesma lista. Uma obra que gastou 10 mil e vai receber 50 mil
aparecia com "60 mil". Agora a **espécie** é escolha explícita na tela, e o
padrão é **a pagar**, porque este é um relatório de custo.

Perguntas que passam a funcionar:

- OK **Quanto eu tenho a pagar por semana, nas próximas 13 semanas?**
- OK **Em que semana o caixa fica negativo?** — a partir do saldo que você
  informar; o sistema **não sabe** o saldo do banco.
- OK **Quais fornecedores respondem por 80% do que eu gasto?**
- OK **Quanto cada empresa do grupo gastou no período?**
- OK **Quanto esta obra vai receber, separado do que ela custa?**

Todas mudam conforme quem pergunta (recorte por obra).

O que ainda **nao** responde:

- FALTA **"Este gasto esta dentro do previsto?"** — falta orcamento por obra.
  E a pergunta que o sistema inteiro ainda nao sabe responder, e a que mais
  muda uma decisao.
- FALTA **"Como esta este mes comparado com o mes passado?"** — nenhum
  relatorio compara periodos.
- FALTA **"Quanto esta vencido ha mais de 60 dias?"** — o fluxo mostra o
  vencido num total so, sem faixas.

## 3j. Perfil de acesso virou cadastro — e o que dá para perguntar sobre ele

Em 13/09/2026 o **perfil deixou de ser um nome de cargo escrito em código** e
virou **cadastro**, do jeito que o dono descreveu: cria-se o perfil, diz-se o
que ele abre em cada tela (**não acessa / só olhar / olhar e mexer**), e a
pessoa entra dentro do perfil. As **obras continuam sendo do cadastro da
pessoa**, e não do perfil — foi a diferença que ele mesmo apontou.

Perguntas que passam a funcionar:

- OK **Quem está no perfil X?**
- OK **O que este perfil abre, tela por tela?**
- OK **Quantas pessoas ficariam sem acesso se eu arquivar este perfil?** — o
  sistema recusa arquivar com gente dentro e diz quantas são.
- OK **Quem enxerga TODAS as obras da empresa?** — é uma marca no cadastro de
  cada pessoa, não mais uma lista em código.
- OK **Quem está sem obra nenhuma marcada?** — essa pessoa não enxerga nada,
  e quase sempre é cadastro pela metade.
- OK **Fulano pode pagar? E por quê — veio do perfil ou foi marcado nele?**
  ⚠️ **Depende de quem pergunta**: só quem cadastra operador alcança isso.

Desde 13/09/2026 o perfil também **esconde a área que não libera**: quem não
tem Suprimentos não vê o módulo, nem as abas dele, nem a tela de início
oferecendo — decisão do dono, com estas palavras: *"se a pessoa está liberada
apenas pra visualizar lançamento financeiro, ela não tem que ver nada do
suprimento"*. Esconder não é a trava (a trava é a recusa da rota), é para o
menu não oferecer o que vai responder "sem permissão".

⚠️ **Palavra ambígua que entrou junto: "acesso".** Ela quer dizer duas coisas
diferentes, e a resposta muda conforme a que se pediu:

- **o que a pessoa FAZ** — vem do perfil (lançar, pagar, aprovar…);
- **ONDE ela faz** — vem das obras marcadas no cadastro dela.

Alguém pode ter o perfil mais completo da empresa e não enxergar lançamento
nenhum, por não ter obra marcada. Não é defeito: é o padrão NEGAR.

O que ainda **não** responde:

- FALTA **"O que mudou no acesso de fulano no último mês?"** — cada mudança
  fica registrada, mas não há pergunta pronta que leia esse histórico.
- FALTA **"Este perfil está sobrando?"** — ninguém mede quais seções de um
  perfil nunca foram usadas por quem está nele.

## 3k. PROJETO: um punhado de obras olhado somado

Em 13/09/2026 nasceu o **projeto**: um conjunto de obras que se olha junto.
A hierarquia do sistema passou a ser **empresa › projeto › obra**, e obra sem
projeto continua sendo o caso comum.

Perguntas que passam a funcionar:

- OK **Quanto custou o projeto Creches 2026?** — vem SOMADO, não obra a obra,
  nas mesmas duas visões: comprometido e executado.
- OK **Quanto cada projeto comprometeu no ano?**
- OK **Quais obras estão no projeto X?**
- OK **Qual obra está fora de qualquer projeto?**
- OK **Quanto esta empresa do grupo gastou?** — já existia; agora convive com
  o projeto na mesma tela de relatórios.

⚠️ **Duas palavras para não confundir**, e a diferença muda o número:

- **empresa** é o CNPJ que executa a obra;
- **projeto** é um agrupamento que VOCÊ define, e pode até misturar obras de
  empresas diferentes.

Somar "projeto" achando que é "empresa" dá um número que parece certo e não é.
Por isso a linha das obras sem projeto aparece com o nome **"Sem projeto"** —
número que some é pior que número errado, porque ninguém procura o que não
sabe que falta.

O que ainda **não** responde:

- FALTA **"Este projeto está dentro do orçamento?"** — continua faltando
  orçamento, que é a resposta que mais muda uma decisão.
- FALTA **"Qual o resultado do projeto?"** — depende de fechar a palavra
  "resultado da obra", que segue indefinida.

## 3l. De onde sai o e-mail de cada empresa

Em 14/09/2026 uma empresa passou a poder **usar a conta de e-mail de outra**:
o envio sai pela conta principal e aparece com o remetente de quem manda.

Perguntas que passam a funcionar:

- OK **Qual empresa manda e-mail por qual conta?**
- OK **Alguma empresa está sem conta de e-mail?** — ela não dispara cotação, e
  a tela de Empresas já conta quantas estão assim.
- OK **Quando foi o último teste de envio que deu certo, por empresa?**
- OK **O que falta na conta desta empresa?**

⚠️ **Palavra ambígua: "o e-mail da empresa".** São três coisas diferentes, e
confundi-las dá resposta errada com cara de certa:

- **a conta que entra no servidor** (usuário e senha) — pode ser de outra
  empresa;
- **como aparece para quem recebe** (o remetente) — é sempre da empresa que
  manda;
- **o e-mail do cadastro**, que é só contato e não manda nada.

O que ainda **não** responde:

- FALTA **"Este e-mail chegou ou caiu no spam?"** — o ERP registra o que ele
  entregou ao servidor; o que acontece depois é do provedor de quem recebe.
- FALTA **"Este domínio está com SPF e DKIM certos?"** — é DNS, fora do ERP.
  O que dá para fazer é mandar a mensagem de teste e olhar onde ela caiu.

## 3m. O índice do reajuste, e não só a variação

Em 14/09/2026 a tabela de índices ganhou o **número-índice** ao lado da
variação mensal.

Perguntas que passam a funcionar:

- OK **Qual o índice do INCC em tal mês?**
- OK **Qual o índice inicial e o final deste reajuste?** — a previsão da
  medição mostra os dois e a divisão entre eles.
- OK **De quanto foi o reajuste acumulado da data-base até aqui?**
- OK **Quais meses faltam na tabela do INCC?**

⚠️ **Palavra ambígua: "o índice".** São duas coisas, e confundi-las dá erro de
ordem de grandeza:

- **a variação do mês** — 0,42%, que é o que o Banco Central publica;
- **o número-índice** — 105,403139, que só serve dividido por outro.

⚠️ **Palavra ambígua: "a régua".** No mesmo dia 14/09/2026, vendo a coluna
nova, o dono disse: *"apareceram os índices, mas os números estão diferentes do
que eu costumo ver — veja o de 08/2026, 305,943822"*. O número estava certo e
noutra base. Desde então a tabela pode ser **alinhada ao boletim dele**: ele
informa o índice de UM mês, como o boletim mostra, e a série inteira se desloca.

Perguntas que isso acrescenta:

- OK **A tabela do INCC está alinhada com o meu boletim?** — a tela de índices
  diz qual régua está valendo e de onde veio o número.
- OK **Quem alinhou a tabela, quando, e com qual número?** — fica na auditoria.
- OK **Alinhar a tabela muda algum reajuste já calculado?** — não muda, e há
  teste cobrando isso: o fator é razão entre dois meses, e razão não sente
  mudança de base.

O que ainda **não** responde:

- FALTA **"Qual o índice publicado pela FGV neste mês?"** — a série do
  número-índice da FGV é licenciada; o Banco Central republica só a variação.
  O alinhamento resolve a leitura (os números passam a bater), mas quem informa
  o ponto de partida é uma pessoa, com o boletim na mão.
- FALTA **"O número que está na tela ainda bate com o boletim de hoje?"** — o
  sistema não tem como conferir sozinho contra a FGV. Se o Banco Central
  revisar uma variação passada, a série inteira se desloca a partir da âncora,
  e só quem olha o boletim percebe.
- ⚠️ **Marcar a régua com o índice ERRADO não é detectável pelo sistema.** Se
  alguém digitar o número de um INCC diferente (o -M em vez do -DI), os números
  da tela ficam plausíveis e errados. O reajuste continua certo — ele não usa o
  número absoluto —, mas a conferência visual passa a mentir.

## 3n. O documento arquivado e o que ele deixou em branco

Em 14/09/2026 as telas que leem documento passaram a **abrir os campos que a
leitura não achou** — as datas do documento e os campos de cadastro sem
resposta. Antes, o que a IA não extraía não existia na tela.

Perguntas que passam a funcionar:

- OK **Quais documentos estão sem data de validade?** — hoje nenhum de tipo que
  vence: a tela não deixa arquivar sem ela.
- OK **Quais obras estão sem fim de vigência no cadastro?** 🔒 (escopo por obra)
- OK **O que vence nos próximos 30 dias?** — já existia, e agora tem menos buraco,
  porque a data deixou de depender de a IA tê-la encontrado.
- OK **Quem informou esta data: o documento ou uma pessoa?** — a origem da
  leitura fica registrada com o documento.

⚠️ **Palavra ambígua: "vigência".** São duas datas próximas e diferentes:

- **a validade do DOCUMENTO** — até quando o papel vale, e é dela que sai o
  aviso da agenda;
- **o fim da vigência da OBRA** — campo do cadastro, que é o que o contrato
  determina.
  Num contrato de obra as duas coincidem, e por isso a tela pergunta **uma vez
  só**, com o nome do negócio. Em aditivo NÃO coincidem: o aditivo estende a
  vigência da obra sem mudar a validade do contrato original.

⚠️ **Palavra ambígua: "prazo".** Também são dois números diferentes, e trocá-los
dá data errada com cara de certa:

- **prazo de VIGÊNCIA** — por quanto tempo o contrato vale (365 dias, por
  exemplo). Vira a data final;
- **prazo de EXECUÇÃO** — por quanto tempo há obra para fazer. Costuma ser
  menor, e não define até quando o contrato vale.

O que ainda **não** responde:

- FALTA **"Este contrato tem reajuste, e por qual índice?"** respondido a partir
  do documento sozinho. O campo *Índice de reajuste* existe no cadastro da obra
  e o contrato pode preenchê-lo, mas quando o contrato descreve a fórmula em
  texto corrido a leitura não converte isso em regra de cálculo — quem decide
  data-base, índice e periodicidade continua sendo uma pessoa.

## 3o. Trocar o documento errado, ligar a obra à empresa, e o alerta que leva ao lugar

Três mudanças de 17/09/2026, todas nascidas de uso: o dono anexou uma ART
errada e não tinha como trocar; criou obra sem empresa e não tinha onde
consertar depois; e via os alertas do painel de obras sem poder clicar neles.

Perguntas que passam a funcionar:

- OK **Quais documentos já foram substituídos, e por quem?** — a troca fica no
  histórico do documento, com o arquivo que saiu, o que entrou e o motivo.
- OK **Quais obras estão sem empresa?** 🔒 (escopo por obra) — antes a resposta
  seria sempre "nenhuma", porque a obra nem nascia ligada; hoje é uma lista de
  verdade e o alerta do painel leva direto ao campo.
- OK **Quantas obras tenho em cada empresa?** 🔒 (escopo por obra)
- OK **Quais obras estão com alguma pendência de cadastro?** — sem empresa, sem
  responsável, sem ISS, sem CNO, vigência ou reajuste vencidos. É a mesma
  lista dos selos do painel.
- OK **Quem trocou este arquivo, e quando?** — o registro guarda a pessoa, a
  hora e o motivo escrito.

⚠️ **Palavra ambígua: "trocar o documento".** São duas coisas diferentes:

- **trocar o ARQUIVO** — o papel estava errado (foi a ART de outra obra). O
  registro continua o mesmo, com as mesmas datas e o mesmo tipo; só o PDF muda,
  e o antigo é apagado de propósito, porque ele não deveria estar ali;
- **ATUALIZAR o documento** — o papel venceu e veio uma via nova (licença
  renovada). Aí são dois documentos, e o antigo precisa continuar existindo,
  porque ele prova o que valia naquele período. Esse caso se resolve
  arquivando o novo, não trocando o arquivo do velho.

⚠️ **Palavra ambígua: "empresa da obra".** Na obra pública há duas empresas na
mesma conversa: a **contratante** (o órgão, que no cadastro chama-se *cliente*)
e a **contratada** (uma das empresas da casa, que assina e emite a nota). O
campo *Empresa* é sempre a segunda. Pergunta com "empresa" solta deve dizer qual
das duas usou.

O que ainda **não** responde:

- FALTA **"Quais obras mudaram de empresa depois de criadas?"** — a mudança fica
  registrada como evento no histórico da obra, mas não existe consulta que leia
  o histórico; hoje só dá para abrir obra por obra.

## 3q-bis. O CADASTRO DE PESSOAS dentro do ERP (05/11/2026)

O cadastro saiu do Pipefy. Isto é o que passa a ser possível perguntar — e a
maior parte **nunca foi respondível**, porque o dado vivia numa planilha de 78
colunas sem histórico.

**Sobre quem está cadastrado:**

- OK **Quem está sem PIS, sem CTPS ou sem endereço completo?** (é a lista "o que
  falta para admitir", calculada por pessoa; prestador não é cobrado de PIS nem
  de CTPS)
- OK **Quantas pessoas ativas temos, por vínculo e por tipo de contrato?** 🔒
  (escopo por obra) ⚠️ ("ativo" = situação ATIVA e sem demissão já passada)
- OK **Quem está com o cadastro parado, e em que etapa?** (é a fila do DP:
  Inicial = ninguém olhou; Conferência = o DP está olhando; Contrato a assinar
  = PJ esperando assinatura; Na contabilidade = eSocial em andamento) ⚠️
  (palavra decisiva: **etapa não é situação**. Etapa responde "o que falta
  FAZER neste cadastro"; situação responde "esta pessoa está na empresa".
  Misturar as duas foi o defeito que gerou 25 pessoas "Concluído + Desligado",
  corrigido em 17/11/2026)
- OK **Tem alguém com etapa e situação se contradizendo?** (deve dar ZERO
  desde a migração 106: quem saiu da empresa tem etapa "Desligado", quem está
  afastado tem "Afastado". Se aparecer alguém, algo escreveu direto no banco)
- OK **Quanto tempo cada cadastro está parado na mesma etapa?** — FALTA: o
  histórico de etapas guarda a data de cada mudança, mas não há tela nem
  consulta que mostre "parado há N dias". É o que transformaria a fila do DP
  em cobrança
- OK **Quantos jovens aprendizes temos, e em que obras?** ⚠️ (palavra
  decisiva: jovem aprendiz é CTPS — carteira assinada — mas NÃO é CLT.
  Contar "CLT" e esperar que o aprendiz entre no número é o erro que já
  aconteceu, em 17/11/2026, e ele teve de corrigir)
- OK **Quem tem carteira assinada mas não é CLT?** (é a lista dos aprendizes;
  a pergunta existe porque a cota de aprendizagem é fiscalizada)
- OK **Quantos são CLT por tempo DETERMINADO, e quando cada contrato vence?**
  ⚠️ (contrato por tempo determinado tem prazo; quem deixa vencer sem avisar
  vira indeterminado sozinho) — FALTA: o ERP guarda o tipo de contrato, mas
  não guarda a DATA DE FIM do contrato determinado. Sem ela, a segunda metade
  da pergunta não tem resposta, e o assistente deve dizer isso
- OK **Alguém de carteira está cadastrado com contrato de prestador (PJ, RPA)?**
  (deve dar ZERO desde 17/11/2026: as duas listas são separadas e o sistema
  não deixa mais escolher o contrato do outro lado. Se aparecer alguém, é
  ficha antiga, anterior à separação — e é para corrigir)
- OK **Quem tem dependente no salário-família? Quantos dependentes no total?**
  ⚠️ (salário-família e dependente de IR são marcas DIFERENTES — a resposta
  precisa dizer qual das duas foi usada)
- OK **Quem usa transporte coletivo para chegar à obra?** (o campo existe para
  dimensionar o vale)
- OK **Quem recebe transporte como "Cartão"?** ⚠️ (palavra decisiva: "Cartão"
  quer dizer que NÃO se paga em dinheiro — somar o valor dessas pessoas no
  pagamento é pagar duas vezes)

**Sobre cargo, convenção e salário — tudo novo:**

- OK **Qual o piso de PEDREIRO em cada convenção?** (o mesmo cargo tem 11 pisos
  diferentes na base de hoje)
- OK **Quem ganha ABAIXO do piso da convenção dele?** ⚠️ (depende da data: o
  piso de 2025 não é o de 2026, e a resposta tem de usar o piso **vigente na
  data** — é para isso que o histórico existe)
- OK **Qual era o piso deste cargo em março do ano passado?** (confere a folha
  de um mês fechado)
- OK **Quem mudou de salário este ano, de quanto para quanto e por quê?**
  (mérito, promoção, dissídio, enquadramento ou correção)
- OK **Quem mudou de cargo e continuou com o mesmo salário?**
- OK **Quais convenções têm data-base neste mês?** (é quando o piso muda, e hoje
  ninguém é avisado)
- FALTA **"Quanto a folha sobe se o dissídio de CE-Fortaleza der 5%?"** — a
  conta é possível com o que existe, mas não há função escrita.

**Sobre a história da pessoa — nada disso o Pipefy guardava:**

- OK **Quantas vezes esta pessoa já trabalhou aqui?** (cada passagem é um
  vínculo, e a readmissão aponta para a anterior)
- OK **Quem foi readmitido este ano?**
- OK **Quem era prestador e virou CTPS? Em que data?** ⚠️ (o período de
  prestador continua valendo para o INSS — a resposta tem de dar as duas datas,
  não só a atual)
- OK **Quem saiu, quando e como?** (a pedido, fim de experiência, aviso
  trabalhado ou indenizado)
- OK **Quem está com aviso prévio correndo?**

⚠️ **Palavra ambígua: "admissão".** Três datas convivem no cadastro, e elas
divergem de propósito: **data de início** (quando a pessoa começou a trabalhar),
**data de admissão** (o que vai na carteira) e a **admissão do vínculo atual**
(que muda na readmissão e na troca de prestador para CTPS). Pergunta com
"admissão" solta deve dizer qual.

⚠️ **Palavra ambígua: "salário".** São três coisas: o **piso** da convenção (o
mínimo do cargo), o **salário da pessoa** (que pode ser maior) e o **valor do
mês** / **valor da diária** (como ela recebe). Somar os três é inventar número.

⚠️ **Palavra ambígua: "cargo".** O cargo é um (PEDREIRO); a **categoria**
(PROFISSIONAL, QUALIFICADO, SERVENTE) é o nível DENTRO da convenção e é ela que
fixa o piso. Duas pessoas no mesmo cargo em convenções diferentes têm pisos
diferentes — e isso é certo, não erro.

**Sobre as etapas do cadastro e a contabilidade (05/11/2026):**

- OK **Quais cadastros estão parados, em que etapa e há quantos dias?** 🔒
  (escopo por obra) — é o quadro do Pipefy virado lista
- OK **Quem está esperando a contabilidade?** (etapa *Na contabilidade*)
- OK **Que pedidos à contabilidade estão atrasados, e há quantos dias?**
- OK **Que retornos da contabilidade vieram com dado diferente do cadastro?**
  (a divergência, campo por campo — ninguém conclui até alguém olhar)
- OK **Quem foi admitido e ainda não tem ficha de registro?** ⚠️ (quer dizer
  que o cadastro está concluído aqui dentro e a pessoa pode não existir no
  eSocial — é o pior dos silêncios)
- OK **Quem saiu e não tem documentação rescisória arquivada?**
- OK **Quantas cobranças já foram mandadas neste pedido, e por quem?** (a
  trilha separa o que foi gente do que foi o agente)
- OK **Que rotinas do agente estão ligadas, e em que modo?**
- FALTA **"Quanto tempo a contabilidade leva, em média, para cada tipo de
  pedido?"** — os dados existem (pedido, envio, retorno), a conta não está
  escrita. É o número que daria para negociar prazo com eles.
- FALTA **"Este pedido já foi respondido no e-mail?"** — o ERP não lê caixa de
  entrada. Quem registra o retorno é o DP.

⚠️ **Palavra ambígua: "etapa" × "situação".** `situação` responde "esta pessoa
está na empresa?" e manda na folha; `etapa` responde "o que falta fazer neste
cadastro?" e manda na fila do DP. Pergunta com "status" solta tem de dizer qual
— e confundir as duas foi exatamente o defeito do Pipefy.

⚠️ **Palavra ambígua: "concluído".** *Cadastro* concluído é a etapa (não falta
mais nada a fazer). *Pedido* concluído é o retorno da contabilidade conferido e
arquivado. Dá para ter cadastro concluído com pedido aberto, e o contrário.

**Sobre a folha lendo do ERP (05/11/2026):**

- OK **Quem entra no pagamento deste mês, com cargo, obra, salário, diária,
  auxílios e as datas?** 🔒 (é a leitura que a folha passa a usar; desligado
  fica fora por padrão)
- OK **Quem recebe transporte como "Cartão"?** ⚠️ (a palavra chega inteira —
  "não paga em dinheiro" — porque tratar como valor foi o que pagou em dobro)
- OK **Quantos dependentes de salário-família esta pessoa tem?** ⚠️ (é a marca
  de salário-família, não a de dependente de IR — contar as duas pagaria a mais)
- OK **O que está diferente entre a planilha e o ERP, hoje?** (a conferência da
  importação, sem gravar, nos dias em que os dois mundos ficam vivos)
- OK **Quem está ativo no ERP e não está na planilha?** (pode ser admissão nova
  aqui, ou gente que saiu lá e continua ativa aqui — a segunda a folha pagaria)
- FALTA **"Qual o total da folha deste mês pelo cadastro do ERP?"** — a soma
  depende do ponto e das regras de cada auxílio, que hoje moram no Análise de
  SPs. Vem quando as telas de pagamento migrarem.

⚠️ **Palavra ambígua: "tipo" do colaborador.** A planilha tinha uma coluna
"Tipo" que pode significar **o vínculo** (CTPS ou prestador) ou **a forma de
pagamento** (diarista ou mensalista). A leitura manda as duas coisas separadas,
de propósito — quem monta a folha escolhe, e a resposta tem de dizer qual usou.

**Sobre os papéis da admissão (05/11/2026):**

- OK **Quem está sem o comprovante de endereço, sem a foto ou sem o ASO?** 🔒
  (a ficha lista os papéis que faltam, lendo o Arquivo; prestador não é cobrado
  de CTPS)
- OK **Esta pessoa tem todos os documentos de admissão arquivados?** 🔒
- FALTA **"Quantas pessoas da obra X estão sem ASO?"** — a conta existe por
  pessoa, não há tela que a mostre por obra.

⚠️ **Palavra ambígua: "falta CTPS".** São duas coisas: o **número** da carteira
(campo do cadastro) e a **imagem** dela (papel no Arquivo). A ficha mostra as
duas listas separadas de propósito — uma é digitação que falta, a outra é papel
que ninguém pediu à pessoa.

**Sobre a importação da planilha do Pipefy (05/11/2026):**

- OK **Quantas pessoas entraram na última importação, e quantas já existiam?**
  (o relatório fica na tela no momento da importação)
- OK **Quem está na planilha com dado diferente do que está no ERP?** (a
  conferência lista a divergência de nome, matrícula e salário; nada é
  sobrescrito)
- OK **Que cargos a importação vai criar?** (aparecem na conferência ANTES de
  gravar, para erro de digitação ser consertado na planilha)
- OK **Que obras da planilha não existem no ERP?** (quem estava nelas entra sem
  obra, e o relatório diz quem)
- FALTA **"Quais das 575 pessoas ativas do Pipefy ainda NÃO estão no ERP?"** — a
  resposta só existe depois da importação; hoje a comparação é feita por ela, e
  não há tela que a mostre depois.
- FALTA **"Quem entrou pela importação e quem foi cadastrado na tela?"** — não
  há marca de origem no cadastro da pessoa. Se isso virar necessário para
  auditoria, é uma coluna nova.

⚠️ **Palavra ambígua: "importar".** São duas coisas diferentes: a **planilha de
cargos** (que cria cargo, convenção e piso) e a **planilha de pessoas** (que
cria gente). A de cargos tem de rodar primeiro, senão a pessoa entra sem piso —
e a importação avisa isso linha por linha.

⚠️ **O PIS repetido.** A planilha do Pipefy tem PIS digitado à mão, e repetido.
A importação **recusa** a segunda pessoa com o mesmo PIS e diz de quem é o
outro cadastro — ela não escolhe qual está certo, porque adivinhar aqui erra o
FGTS de alguém.

🔒 **Tudo o que é dado pessoal** (endereço, RG, PIS, filiação, dependentes,
salário) só responde para quem tem `editar_colaboradores` — hoje ADMIN, diretor
financeiro e DP. Quem tem apenas `ver_pessoal` recebe nome, obra, função e
situação, que é o que já via.

## 3o-bis. Documento corrigido e documento excluído (23/09/2026)

Pedido do dono, olhando os documentos de uma obra: *"caso eu adicione um
documento de forma equivocada e precise alterar, não tem opção pra isso. Ou até
mesmo excluir algo que esteja errado."* Corrigir a etiqueta (tipo e descrição) e
excluir passaram a existir nas fichas — e as duas coisas ficam na trilha.

Perguntas que passam a funcionar:

- OK **Quais documentos foram excluídos, de qual obra e por quem?** 🔒 (escopo
  por obra) — a exclusão registra o arquivo, o tipo e quem apagou.
- OK **Quem trocou o tipo deste documento, e o que ele era antes?** — a
  correção guarda o de/para.

⚠️ **Palavra ambígua: "alterar o documento".** De novo as três coisas que já
brigavam entre si, agora com uma quarta:

- **corrigir a ETIQUETA** — o papel está certo, o rótulo está errado (entrou
  como "Outro" e é o contrato). É o que passou a existir agora;
- **trocar o ARQUIVO** — o papel está errado. Só na tela do Arquivo, onde o
  registro tem vida própria;
- **ATUALIZAR** — veio uma via nova. São dois documentos, e o velho continua;
- **EXCLUIR** — não deveria estar ali. Apaga o arquivo junto, sem desfazer.

O que ainda **não** responde:

- FALTA **"Quantos documentos foram excluídos este mês, no sistema todo?"** — os
  eventos existem por obra e por título, mas não há consulta que os some.
- FALTA **trocar o TIPO de um documento na tela do Arquivo** — lá o tipo decide
  o nome do arquivo, quem enxerga e a pasta no Drive; não é a mesma correção
  barata da ficha, e continua de fora.

## 3p. O ACOMPANHAMENTO: processos que correm fora da BWS

Construído em 18/09/2026 (migração 072, pedaço 1). Guarda assunto burocrático
que depende de terceiro — aditivo de prazo, apostilamento, licença, protocolo —
com andamento em uma frase, situação e responsável.

Perguntas que passam a funcionar:

- OK **O que está parado?** 🔒 (escopo por obra) — e o "parado" é do SISTEMA, não
  de alguém marcar: sai dos dias sem andamento, com teto por tipo.
- OK **O que passou da previsão?** 🔒 — prometeram uma data e ela venceu.
- OK **O que está com exigência a responder?** 🔒 — é o único estado em que o
  órgão está esperando a BWS, e não o contrário.
- OK **Quais processos estão com fulano?** 🔒 — e é a pergunta que alguém faz na
  véspera das férias dele.
- OK **Esta obra tem processo aberto?** 🔒
- OK **Onde está o aditivo de prazo da obra X?** 🔒 — o "está com" é atualizado
  pelo próprio andamento.
- OK **Há quantos dias este processo não anda?** 🔒

⚠️ **Palavra ambígua: "processo".** No ERP ela já significava outras duas coisas
— o **processo administrativo do ÓRGÃO** (o número que vem no contrato) e o
processo judicial. O módulo chama-se **Acompanhamento** na tela por causa disso,
e pergunta com "processo" solto tem de dizer qual das três usou.

⚠️ **Palavra ambígua: "parado".** Aqui é *sem andamento lançado*, e não *sem
andamento real*: o órgão pode ter mexido sem ninguém da BWS ter ligado para
saber. A resposta mede o que o sistema sabe, que é o registro — e é justamente
por isso que ela serve de cutucão.

⚠️ **Palavra ambígua: "em dia".** Significa apenas "não está vencido, parado nem
com exigência". Não significa que vai sair no prazo.

Com os passos (pedaço 2, migração 073), mais estas:

- OK **Quanto já andou este processo?** 🔒 — quantos passos de quantos.
- OK **O que falta neste aditivo?** 🔒 — os passos ainda não marcados.
- OK **Quais processos nem começaram?** 🔒 — nenhum passo marcado e nenhum
  andamento lançado.

⚠️ **Palavra ambígua: "falta".** Um passo não marcado pode significar duas
coisas bem diferentes: *ainda não foi feito* ou *foi feito e ninguém marcou*. A
lista é lembrete, não controle — a resposta mede a marcação, não o mundo.

Com o pedaço 3 (migração 074), mais estas:

- OK **Quanto tempo a prefeitura X demora para publicar um aditivo?** 🔒 — média,
  mais rápido e mais lento, por órgão e por tipo.
- OK **Quantos ofícios já mandei para este órgão?** 🔒
- OK **Qual foi o último ofício expedido, e sobre o quê?** 🔒
- OK **Quais aditivos vieram de um processo de acompanhamento?** 🔒

⚠️ **Palavra ambígua: "demora".** A conta é de **protocolo até encerramento**, e
não do dia em que a BWS começou a preparar o pedido. O tempo que a própria BWS
levou para montar a documentação fica de fora — de propósito, porque a pergunta
é sobre o órgão.

⚠️ **Palavra ambígua: "média".** Só processos ENCERRADOS entram. Um órgão com
três aditivos travados há meses pode aparecer com média baixa: são os
concluídos que contam, e a coluna "em andamento" é que mostra o resto.

O que ainda **não** responde:
- FALTA **"O que costuma travar mais?"** — exige histórico de vários processos
  encerrados, e o módulo nasceu vazio por decisão do dono (nada de importar do
  Pipefy). A resposta melhora sozinha com o uso.

## 3q. Fornecedores com vários vendedores, e o disparo automático

Construído em 18/09/2026 (migração 075), depois de o dono explicar de onde
vinham os 126 CNPJs repetidos: não era só sujeira, era cadastro sem lugar para
o segundo vendedor.

Perguntas que passam a funcionar:

- OK **Quais fornecedores têm mais de um vendedor?**
- OK **Quem atende esta região neste fornecedor?** — pela observação do contato.
- OK **Quais fornecedores estão fora do disparo automático?**
- OK **Quais fornecedores não estão ATIVOS na Receita?** — depois de rodar o
  "Acertar o cadastro pela Receita".
- OK **Quais fornecedores têm nome diferente do da Receita?** — a consulta
  relata, não troca.
- OK **O que está esperando cotação, e há quanto tempo?** 🔒 (escopo por obra)
- OK **Quantos itens estão parados por falta de categoria no insumo?**

⚠️ **Palavra ambígua: "fornecedor duplicado".** Depois desta mudança há duas
coisas diferentes: o **CNPJ repetido** (que agora vira um cadastro só com vários
contatos) e o **fornecedor com nome parecido e CNPJ diferente** (que são duas
empresas de verdade, ou um CNPJ digitado errado — e o sistema não tem como
saber qual).

⚠️ **Palavra ambígua: "não recebe cotação".** São três coisas: o fornecedor
INATIVO, o que está FORA do disparo automático (mas entra na cotação montada à
mão), e o CONTATO com "recebe cotação" desmarcado. A resposta tem de dizer qual.

O que ainda **não** responde:

- ~~FALTA "Qual fornecedor responde mais rápido?"~~ — **feito em 18/09/2026**,
  ver 3r abaixo.

## 3r. A cobrança sugerida, a proposta lida por inteiro e a memória do fornecedor

Construído em 18/09/2026 (migrações 076 e 077).

Perguntas que passam a funcionar:

**Cobrança**

- OK **O que eu preciso cobrar hoje?** 🔒 (escopo por obra) — cotação aberta,
  e-mail enviado, mais de 2 dias sem preço lançado e sem marca de resposta.
- OK **Há quantos dias este fornecedor está com a nossa cotação?**
- OK **Quantas vezes já cobramos este fornecedor nesta cotação?**
- OK **Quais fornecedores responderam por fora do e-mail?** — pelo canal
  marcado (WhatsApp, telefone, pessoalmente).
- OK **Quem avisou que não vai cotar, e por quê?**

**Memória do fornecedor**

- OK **Qual fornecedor responde mais rápido?** — média de dias entre o envio e
  a resposta.
- OK **Quem responde às nossas cotações e quem some?** — quantas de quantas.
- OK **Quem entrega no prazo?** — previsão do pedido × data do recebimento,
  contando só pedido que chegou INTEIRO.
- OK **Por que o sistema sugeriu este fornecedor?** — a linha do porquê já vem
  escrita na tela de planejamento.

**Banco de preços**

- OK **Qual foi o último preço deste insumo, e de quem?**
- OK **Qual o menor preço deste insumo no último ano, e quem deu?**
- OK **Quantas vezes cotamos este insumo no último ano?**
- OK **Quanto este insumo variou de preço?** — menor, maior e média da janela.

⚠️ **Palavra ambígua: "não respondeu".** O sistema **não sabe** se o fornecedor
respondeu — sabe que nenhum preço foi lançado. Toda resposta sobre cobrança tem
de dizer isso com estas palavras, porque a diferença é o WhatsApp do comprador.

⚠️ **Palavra ambígua: "último preço".** São três: o último **cotado** (pode ter
sido recusado), o último **comprado** (o que a empresa aceitou pagar) e o último
**da planilha antiga** (importado, sem cotação no sistema). A resposta tem de
dizer qual, e a origem está gravada (`origem` = SISTEMA ou PLANILHA).

⚠️ **Palavra ambígua: "menor preço".** O menor da janela de **12 meses**, que é
o que a tela mostra, não é o menor de todos os tempos. Preço de dois anos atrás
não é referência — mas continua no banco e aparece no Banco de preços.

⚠️ **Palavra ambígua: "bom fornecedor".** Pode ser o mais barato, o que responde
mais rápido, o que entrega no prazo ou o que a empresa mais comprou. São quatro
respostas diferentes e o sistema mede as quatro separadas.

O que ainda **não** responde:

- FALTA **"Quanto a gente economizou comprando do mais barato?"** — exigiria
  comparar o preço fechado com as alternativas do mesmo mapa, e decidir o que
  fazer quando não houve mapa (compra direta).
- FALTA **"Este preço está caro?"** com resposta de sim/não — hoje o sistema
  mostra os números e quem julga é o comprador. Um "está caro" automático
  precisaria de correção pela inflação do período (o INCC já está no sistema) e
  ainda assim erraria em material sazonal.
- FALTA **"Quem deu o melhor preço nesta CATEGORIA no último ano?"** — o dado
  existe, mas a soma por categoria (e não por insumo) ainda não foi escrita.

## 3s. O que mudou no cadastro, e quem mudou

Construído em 20/09/2026, depois de o dono trocar a conta do plano de um insumo
sem querer e não saber qual tinha sido.

Perguntas que passam a funcionar:

- OK **O que mudou nos insumos hoje?** — e nos últimos dias.
- OK **Quem alterou este insumo, e o que ele era antes?**
- OK **Alguém trocou a conta do plano de algum insumo?**
- OK **Este fornecedor pode ser apagado?** — e, se não, **onde ele aparece**.

⚠️ **Palavra ambígua: "excluir".** São duas coisas: **apagar** (só para quem
nunca foi usado — some do banco) e **desativar** (sai das listas de escolha e o
histórico fica). A resposta tem de dizer qual das duas é possível para aquele
cadastro.

⚠️ **Palavra ambígua: "preço conhecido".** É o último preço do `precos_historico`
— que junta o cotado nas cotações daqui, o comprado nos pedidos, e o histórico
antigo importado da planilha. Não é "preço de tabela do fornecedor", que o
sistema não tem.

- OK **Quais fornecedores têm nome diferente do da Receita?** — e quais são os
  dois nomes.
- OK **Este CNPJ já está cadastrado?** — respondida no meio do cadastro, antes
  de a pessoa digitar o resto.

⚠️ **Palavra ambígua: "nome do fornecedor".** São três: a **razão social**
cadastrada (a que o comprador digitou), a **razão social na Receita** (a
oficial) e o **nome fantasia** (por onde a obra o conhece). A resposta tem de
dizer qual está usando — e, depois de alguém adotar o oficial, o nome antigo
passa a ser o fantasia.

- OK **Quais fornecedores atendem a obra X?** — cruzando o município e a UF da
  obra com a abrangência do fornecedor.
- OK **Quantos fornecedores estão sem região cadastrada?** — e quais.
- OK **Por que este fornecedor não foi sugerido na cotação?** — a tela do
  disparo separa "não atende a região" de "sem região cadastrada".
- OK **Quais fornecedores atendem todo o Brasil?** / **só o Ceará?** / **só a
  Grande Fortaleza?**

- OK **De qual empresa é esta conta bancária?** — e quais contas ainda estão
  sem dona.
- OK **De qual empresa é este título?** — vem da obra do rateio.
- OK **Que pagamentos saíram pela conta de outra empresa?** — a trilha guarda o
  recado com os dois nomes, em `detalhe.outra_empresa`.

- OK **Quais títulos estão bloqueados, e por quê?** — a crítica que bloqueou
  fica gravada na análise, com o código e o recado.
- OK **Quais credores têm conta bancária esperando homologação?**
- OK **Quem cadastrou este credor, e quando?** — a trilha guarda, inclusive
  quando o cadastro nasceu de dentro do lançamento.

⚠️ **Palavra ambígua: "conta do credor".** Uma conta PENDENTE existe no
cadastro mas não paga nada. Responder "o credor tem conta" sem dizer o status
faria alguém contar com um pagamento que o sistema vai bloquear.

⚠️ **Palavra ambígua: "conta".** São três coisas diferentes no ERP: a **conta
bancária** (de onde o dinheiro sai), a **conta do plano financeiro** (a
classificação do gasto) e a **conta do fornecedor** (onde ele recebe). A
resposta tem de dizer qual das três está usando.

⚠️ **Palavra ambígua: "quanto tem em caixa".** Por empresa ou somando todas? A
pergunta só passou a ter resposta por empresa depois da migração 080 — e o que
estiver em conta sem dona não entra em nenhuma das duas.

O que ainda **não** responde:

- FALTA **"qual o saldo da conta"** — o ERP guarda o extrato importado, não o
  saldo do banco. Somar os lançamentos daria um número parecido e errado nos
  dias em que faltar extrato.
- FALTA **"quanto a empresa A deve para a B"** por causa dos pagamentos
  cruzados. Cada um fica registrado, mas ninguém soma — e somar sem combinar o
  que conta como acerto daria um número que não bate com o do contador.

⚠️ **Palavra ambígua: "região do fornecedor".** São duas coisas diferentes: a
**cidade onde ele fica** (o endereço dele) e **até onde ele vende** (a
abrangência). Um fornecedor de São Paulo pode atender o Brasil inteiro, e um de
Fortaleza pode só entregar na Grande Fortaleza. Quem decide a cotação é a
segunda, nunca a primeira.

⚠️ **Palavra ambígua: "atende a região".** NACIONAL atende qualquer obra;
ESTADUAL, as obras nas UFs listadas; REGIONAL e LOCAL, só os municípios
listados. Quem está como NÃO INFORMADA **não atende ninguém** para efeito de
disparo — é falta de cadastro, não abrangência zero, e a resposta tem de dizer
isso com essas palavras.

⚠️ **Resposta muda conforme quem pergunta:** a lista de fornecedores por obra
respeita o escopo por obra — quem não alcança a obra não vê o cruzamento dela.

O que ainda **não** responde:

- FALTA **"qual fornecedor entrega em tal bairro / com tal prazo"** — o sistema
  guarda município, não bairro, e o prazo só existe depois de uma proposta.
- FALTA **"adotar o nome oficial de todos de uma vez"** — hoje é um a um, de
  propósito: cada troca é uma decisão sobre um fornecedor que alguém reconhece
  pelo nome antigo.
- FALTA **"o que mudou nos OUTROS cadastros"** (fornecedor, obra, colaborador)
  — a trilha guarda, mas só a tela de insumos lista. Vale repetir nas outras
  onde houver correção em linha.
- FALTA **"desfazer" para mais de uma alteração de uma vez** — hoje é uma por
  vez, e para o uso normal basta.

## 3t. A conta do credor: quem confere, e o que está parado esperando

Construído em 22/09/2026, depois de percorrer a cadeia inteira do ERP num banco
recém-criado — do cadastro do CNPJ até a conciliação. A homologação da conta do
credor existia como regra e não tinha porta nenhuma: num banco novo, nenhum
pagamento por Pix ou TED chegava ao fim, e nada na tela dizia por quê.

Perguntas que passam a funcionar:

- OK **Quais contas de credor estão esperando conferência?** — e há quanto tempo.
- OK **Quem cadastrou esta conta bancária?** — e quem a homologou depois.
- OK **Por que este título está bloqueado?** — quando é a conta, a resposta diz
  o que falta e quem pode liberar.
- OK **Que títulos estão parados esperando a conta do credor ser conferida?**
- OK **Este credor tem forma de pagamento cadastrada?**

⚠️ **Palavra ambígua: "conta do credor".** São duas coisas no mesmo nome: a
**conta bancária para onde o credor recebe** (é esta, que se homologa) e a
**conta do plano financeiro** em que a despesa dele é classificada. A resposta
tem de dizer qual das duas está respondendo.

⚠️ **Palavra ambígua: "liberar".** Também são duas: **homologar a conta**
(conferir o titular, o que destrava o título) e **aprovar o título** (liberar o
pagamento). Homologar NÃO aprova — são duas pessoas, de propósito.

⚠️ **Muda conforme quem pergunta.** Quem cadastrou a conta não pode homologá-la;
para essa pessoa a resposta tem de dizer que a conferência é de outra pessoa do
financeiro, e não só "não pode".

- FALTA **"quanto dinheiro está parado por causa de conta não conferida"** — dá
  para somar os títulos bloqueados por C2, mas ainda não existe a resposta
  pronta.
- FALTA **"avisar sozinho quem confere quando entra conta nova"** — hoje a fila
  aparece na tela de Pagamentos, e alguém precisa olhar.

## 3u. O elo que ainda falta: do pedido de compra ao título

Achado na mesma simulação de 22/09/2026, e é a maior lacuna que ela mostrou. O
pedido de compra gera a **previsão de pagamento** e o sistema até avisa —
*"Material recebido e a parcela ainda não virou título no financeiro"* —, mas
não existe caminho da previsão para o lançamento. Quem lança redigita tudo, e o
título nasce sem ligação com o pedido que o originou.

- FALTA **"lançar o título a partir do pedido de compra"** — o que hoje obriga a
  redigitar credor, valor, vencimento e obra.
- FALTA **"este pedido já virou título?"** — a previsão sabe, a tela do título
  não mostra.
- FALTA **"o que comprei e ainda não foi lançado no financeiro"** — a lista
  existe por pedido, não no conjunto.
- FALTA **"o valor pago bate com o pedido autorizado?"** — sem o elo, não há
  como comparar.

⚠️ **Cuidado com "pedido" na resposta.** O ERP tem DOIS: o **pedido de compra**
de Suprimentos (`pedidos_compra`, PC-0001) e o **pedido** antigo importado do
Pipefy/Omie (`pedidos`), que é o que o título guarda hoje. Responder um pelo
outro dá número errado com cara de certo.

## 3v. O contrato da obra: seguro, caução e prazo

Passaram a ser guardados de verdade em 22/09/2026 — apareciam na tela e nunca
eram gravados.

- OK **Qual o seguro-garantia desta obra, e até quando vale?**
- OK **Que obras estão com o seguro-garantia vencendo?**
- OK **Quanto foi retido de caução nesta obra?** — a porcentagem; o valor
  retido continua vindo das medições.
- OK **Qual o departamento desta obra no Omie?**

⚠️ **Palavra ambígua: "caução".** São duas: a **caução do contrato com o
cliente** (percentual que o órgão retém da BWS, este campo) e a **retenção de
garantia da empreita** (o que a BWS retém do empreiteiro). Trocar uma pela
outra inverte quem deve a quem.

- FALTA **"avisar quando o seguro-garantia estiver perto de vencer"** — a data
  agora existe; o aviso na agenda ainda não.

## 3w. O número que alguém mandou: que registro é esse?

Construído em 22/09/2026, junto com `/erp/ir/<numero>`. São as perguntas que
aparecem quando chega um número solto por WhatsApp.

- OK **Que registro é o número X?** — o sistema reconhece dez tipos pelo
  formato e diz qual é.
- OK **Abrir o registro de número X** — leva direto à tela dele.
- OK **Qual o link deste lançamento / desta obra / deste pedido?**

⚠️ **Palavra ambígua: "número".** No ERP são vários, e trocá-los dá resposta
errada com cara de certa: o **número da SP** (000123, o lançamento), o **número
do documento** (a nota fiscal do fornecedor), o **número do pedido de compra**
(PC-0001) e o **número interno** (o do banco, que ninguém vê). Quando alguém
diz só "o número", quase sempre é a SP.

⚠️ **Muda conforme quem pergunta.** O mesmo número pode abrir para uma pessoa e
não abrir para outra — e a resposta para quem não pode é a MESMA de número que
não existe, de propósito.

- FALTA **"achar pelo número da nota fiscal do fornecedor"** — hoje o atalho
  entende os números que o ERP gera, não os que vêm de fora.
- FALTA **medição** — ela é numerada dentro do contrato, e ainda não tem número
  único próprio. Para chegar nela, o caminho é o contrato.

## 3x. O documento que cria a pessoa, e o cadastro repetido (06/11/2026)

Perguntas que o bloco de jogar documento DENTRO do cadastro de pessoa nova
torna possíveis. Escritas como o dono perguntaria.

**Respondidas por código escrito:**

- "Esse RG que eu joguei, de quem é?" — o CPF lido é comparado com a base
  ANTES de preencher qualquer coisa.
- "Já tem alguém cadastrado com esse CPF?" — e, se tiver, o sistema para e
  oferece abrir o cadastro existente em vez de criar o segundo.
- "O que esse documento conseguiu preencher?" — a tela diz quantos campos
  foram preenchidos e qual o tipo reconhecido.
- "Quais papéis ainda faltam no Arquivo desta pessoa?"
- "O que falta para eu poder admitir?"
- "Quantas pessoas estão paradas em cada etapa do cadastro?"
- "Quem está esperando a contabilidade?" — ⚠️ **palavra ambígua**: pode ser
  *pessoa na etapa* `NA_CONTABILIDADE` ou *pedido aberto esperando resposta*.
  São números diferentes, e a tela já os separa ("Na contabilidade" é a etapa;
  "Pedido em aberto" é o pedido). O assistente tem de perguntar qual.

**Dependem de quem pergunta (escopo por obra ou autoria):**

- "Quantas pessoas eu tenho na obra?" — o administrativo de obra vê só a dele.
- "Quem está com documento a devolver?" — a obra vê a dela; o DP vê todas.

**O sistema AINDA NÃO responde, e o que falta:**

- "Esse documento é legível ou está torto?" — a leitura devolve uma confiança,
  mas não há número comparável entre documentos. Falta registrar a confiança
  por leitura para poder perguntar "quais leituras ficaram duvidosas".
- "Quantas pessoas foram cadastradas por documento e quantas digitadas?" —
  falta marcar a origem no cadastro. Hoje não dá para medir se o atalho está
  sendo usado.
- "Quanto tempo uma pessoa fica em cada etapa?" — a tabela
  `colaborador_etapas` guarda as passagens, mas não há função que calcule a
  permanência. É a pergunta que diria onde o cadastro emperra.

## 3y. O DIÁRIO DE OBRA (08/11/2026)

Perguntas que o diário torna possíveis. Escritas como o dono perguntaria.

**Respondidas por código escrito:**

- "Quais obras estão com diário atrasado?" — e quantos dias cada uma deve.
  ⚠️ **A RESPOSTA MUDA CONFORME QUEM PERGUNTA, e isto foi consertado em
  30/11/2026**: até então a cobrança de diário vinha da empresa inteira para
  quem o cadastro marca como "só o que eu lancei". Agora vem só das obras
  marcadas no cadastro da pessoa — e, sem obra marcada, de nenhuma. Quem
  responde isso ao assistente tem de dizer de QUANTAS obras está falando.
- "Faltou diário em que dias da obra 081 este mês?"
- "Por que esta pessoa não consegue abrir (ou imprimir) o diário da obra tal?"
  — ⚠️ **a resposta quase nunca é permissão**. Perfil decide se a pessoa vê a
  TELA do diário; quais OBRAS ela alcança é outra coisa, e mora no cadastro do
  operador (obras marcadas, projeto, empresa, a obra onde bate ponto, ou
  "enxerga todas"). Sem obra alcançada, o diário responde "Obra não
  encontrada" — 404 de propósito, nunca "sem permissão", porque dizer "sem
  permissão" confirmaria que aquele número de obra existe.
- "Quantas pessoas trabalharam na obra tal dia?" — vem do ponto, não digitado.
- "Quem trabalhou na obra naquele dia, e fazendo o quê?" — **passou a trazer a
  FUNÇÃO em 10/11/2026**, e ela vem de três lugares, nesta ordem: o cargo do
  cadastro do ERP, a função antiga, e o cargo do Registro de Colaboradores (o
  mesmo que o ponto usa). ⚠️ **pessoa sem nenhum dos três aparece sem função**
  — a resposta deve dizer "sem função no cadastro", nunca inventar uma.
- "Em que diário eu falei de concretagem da laje?" — **passou a ser respondida
  em 10/11/2026**: a busca varre relato, ocorrências, histórico, equipamentos
  e o que a fiscalização escreveu, ignorando acento e maiúscula, e diz em qual
  campo achou. ⚠️ **ela acha PEDAÇO de palavra** ("P12", "bloco B"), e por
  isso termo com menos de 3 letras é recusado em vez de devolver tudo.
- "O que foi feito na obra na semana passada?"
- "Em que dias choveu na obra?" — ⚑ hoje só o que a pessoa marcou; a medição
  da estação ainda não está ligada.
- "Quantos dias a obra parou por chuva?" — ⚠️ **palavra ambígua**: "parou"
  pode ser o dia inteiro ou parte dele. Hoje o diário guarda o TEMPO por
  período, não a parada: o campo que eu tinha proposto para isso foi cortado
  por ele. **O assistente tem de dizer que não sabe responder.**
- "A fiscalização esteve na obra quantas vezes?"
- "O que a fiscalização observou?"
- "Que material chegou na obra naquele dia?" — vem de Suprimentos.
- "Quem corrigiu o diário depois de fechado, e por quê?"
- "Me manda o diário da obra 081 em Excel." / "Dá para baixar o diário em
  planilha?" — **passou a ser possível em 04/12/2026**. Sai do mesmo botão de
  imprimir, escolhendo o formato. ⚑ **É o MESMO documento do PDF**: um dia por
  página, com os mesmos quadros, na mesma ordem do modelo que o contrato da
  obra exige, e a folha já configurada em A4 retrato. O que o Excel acrescenta
  é poder **corrigir um texto antes de mandar**.
- "O Excel do diário é igual ao PDF?" — **é, menos o anexo das fotos**, que só
  sai no PDF. O motivo é tamanho: um dia com 6 fotos custa 576 KB embutidas;
  um trimestre com 86 viraria um arquivo que o computador da obra não abre.
  ⚠️ Se alguém pedir "o diário com as fotos", é o PDF.
- "Por que a planilha tem menos dias que o mês?" — porque, por padrão, dia sem
  diário escrito fica de fora. Quem quer todos os dias escolhe "Incluir em
  branco" no mesmo diálogo.
- "Dá para eu somar quantos dias choveu, ou o efetivo do mês, na planilha?" —
  **hoje não**, e o assistente deve dizer isso em vez de chutar. A planilha é
  o DOCUMENTO, um dia por página — não é uma tabela de uma linha por dia. Uma
  planilha de análise já foi feita e foi trocada por esta, a pedido dele:
  *"eu quero o diário em Excel da mesma forma que sai o PDF."* Se a conta for
  o que se quer, é funcionalidade nova, e aí a pergunta vira: a conta deve ser
  respondida pelo próprio ERP, em vez de mandar a pessoa somar na mão?
- "Quem assina o diário desta obra?" / "Quem é o fiscal do contrato da obra
  081?" — **passou a ser respondida em 07/12/2026**: nome, título, conselho,
  registro e RNP de quem fiscaliza, e o responsável técnico da contratada com
  o CREA/CAU. ⚠️ **O campo do fiscal existia desde a migração 009 e o diário
  não o lia** — folha antiga saiu com a linha da fiscalização em branco, e
  isso não se conserta retroativamente no papel já assinado.
- "Quais obras estão sem o fiscal cadastrado?" — **o sistema ainda não
  responde**, e deve dizer isso. Hoje o aviso de assinatura faltando só olha
  o lado da CONTRATADA (empresa, responsável técnico e registro); a falta do
  fiscal não acusa em lugar nenhum. ⚑ Se um dia acusar, lembrar que **a
  fiscalização é do contratante**: obra sem fiscal cadastrado pode ser obra
  cujo órgão ainda não designou ninguém, e não descuido da BWS.
- "Quem mudou quem assina a folha, e quando?" — fica em `eventos`, ação
  `assinaturas_do_diario`, com os campos que mudaram.
- "Qual modelo de folha sai para esta obra?" — o do cadastro dela é o padrão,
  **mas desde 07/12/2026 quem gera escolhe outro na hora**, e isso vale só
  para aquele arquivo. ⚠️ **Palavra ambígua: "o modelo da obra"** pode ser o
  cadastrado (o que o contrato exige) ou o que saiu da última impressão. A
  resposta deve dizer qual dos dois.
- "Esta obra está sem o fiscal cadastrado?" — **passou a aparecer na tela em
  07/12/2026**, como aviso que NÃO impede gerar. ⚠️ Falta de fiscal **não é
  pendência da BWS**: a fiscalização é do contratante, e a folha pode estar
  indo justamente para ele assinar à mão.
- "Quais links de diário estão abertos para a fiscalização agora?" — e para
  quem, de que período, até quando. **Passou a ser possível em 01/12/2026**,
  com o link do diário (`diario_links`).
- "A fiscalização já abriu o link que eu mandei?" — fica gravado quantas
  aberturas, quando foi a última e de que endereço de internet. ⚠️ **Isso diz
  que o LINK foi aberto, não QUEM o abriu**: sem código de confirmação, quem
  abre é quem tem o endereço, e endereço se repassa. A resposta deve dizer
  isso, nunca afirmar que a pessoa do link entrou.
- "Quem escreveu esta observação da fiscalização?" — o nome vem do link, dito
  por quem o gerou, e não de um login. Mesma ressalva acima.
- "Que links venceram sem ninguém abrir?" — é a pergunta que mostra link que
  não chegou ao destino.
- ⚠️ **AINDA NÃO SE RESPONDE:** "a fiscalização concordou com o diário?" — o
  sistema guarda a observação dela, não um aceite. Aceite da fiscalização é
  assinatura no papel, e isso seria outra funcionalidade (o caminho existe: é
  o mesmo da assinatura do contrato de empreita).
- "Que equipamento estava na obra naquele dia?" — **passou a ser uma LISTA em
  10/11/2026** (migrações 097 e 098): descrição, quantidade, observação e o
  **laço com o cadastro de insumos** (os marcados como locáveis). O campo de
  texto livre saiu da tela no mesmo dia, mas **os diários antigos ainda o
  usam**, então a resposta tem de olhar os DOIS.
  ⚠️ **não é consulta de frota**: se ninguém lançar, a resposta é "não
  informado", e não "nenhum equipamento esteve na obra".
- "Quantos dias a retroescavadeira ficou na obra 081?" — **agora dá para
  contar**, nos dias lançados pela lista. ⚠️ **a conta só vale a partir do dia
  em que a obra passou a usar a lista**: dia com equipamento escrito no texto
  livre não entra na soma, e a resposta tem de dizer isso em vez de devolver um
  número menor com cara de certo.
- "Em que diário aparece a betoneira?" — **passou a ser respondida em
  10/11/2026**: a busca por texto do diário varre também a lista de
  equipamento e a observação dela ("parada por manutenção").
- "Que equipamento ficou parado, e em que dias?" — ⚠️ **depende de alguém ter
  escrito o motivo na observação**. O sistema não sabe sozinho que uma máquina
  parou; ele guarda o que a obra escreveu.
- "Em quais obras a retroescavadeira esteve este mês?" — **passou a dar para
  responder sem erro de nome** (098): o equipamento escolhido na lista carrega
  o número do insumo, então contar não depende de alguém ter digitado igual.
  ⚠️ **mas só conta o que veio da lista**: equipamento lançado como "não está
  na lista" entra marcado e fica de fora da soma por insumo. A resposta tem de
  dizer quantos ficaram de fora, nunca devolver só o número.
- "Que equipamento foi lançado sem estar no cadastro?" — dá para listar, e é a
  pergunta que mantém a nomenclatura limpa: cada um desses é um insumo que
  Suprimentos precisa cadastrar como locável. Ainda não há função pronta.
- "Em que horário a obra trabalhou naquele dia?" — ⚠️ **palavra ambígua**: o
  campo vem **pré-preenchido** com o padrão do dia da semana (7 às 17, e 7 às
  16 na sexta) e a pessoa pode trocar. Um dia gravado SEM horário não tem
  jornada afirmada, e o assistente não deve completar com o padrão.

- "Gere o diário no modelo que a Prefeitura de X exige" — **passou a ser
  respondida em 09/11/2026**: há três modelos de folha (o nosso ampliado, o
  da BWS e o do órgão), e a escolha sai do cadastro da obra, aba Contrato.
- "Qual modelo de diário este contrato exige?" — está no cadastro da obra.
- "Que obras ainda estão sem a logo do órgão no diário?" — ⚠️ dá para
  consultar, mas não há função pronta; hoje se vê abrindo o cadastro.

- "O que foi feito na obra em março do ano passado?" — **passou a ter resposta
  em 10/11/2026**, com a importação dos 1.427 diários da planilha antiga
  (fevereiro de 2025 em diante). ⚠️ **a cobertura é desigual**: são 14 obras, e
  o que não estava na planilha continua sem diário. Antes de responder "não
  houve obra nesse dia", o assistente tem de saber distinguir **não houve** de
  **não foi importado**.
- "Este diário foi escrito aqui ou veio da planilha antiga?" — fica gravado
  (`importado_de`), e importa para ler o resto: num dia importado **não há
  batida de ponto nenhuma**, e o efetivo é o que a obra declarou por função.
- "Quem informou este diário?" — nos importados, o nome de quem preencheu no
  sistema antigo, que **não é** um usuário do ERP.
- "A IA pode melhorar este relato?" — pode, no relato, nas ocorrências, no
  histórico e nos equipamentos. ⚠️ **Nunca na observação da fiscalização**, e
  isso não é configuração: a recusa é por lista fechada na regra. A sugestão
  **não grava** — vai para o campo e a pessoa decide.

**Dependem de quem pergunta (escopo por obra):**

- "Como está o diário das minhas obras?" — o administrativo de obra vê as
  dele; o gestor vê as designadas.
- "Em que diário eu falei de concretagem?" — a busca por texto só varre as
  obras que quem procura alcança. Quem é preso a obra não acha diário da obra
  de outro, e a resposta **não diz que existe** — diz que não achou.

**O sistema AINDA NÃO responde, e o que falta:**

- "Quantos dias de prazo eu posso pedir por chuva?" — falta a medição da
  estação (`clima_medido` existe e está vazia) e falta o conceito de PARADA,
  que foi cortado. Sem os dois, qualquer número seria chute.
- "Qual o resumo do andamento da obra?" — o campo HISTÓRICO existe desde
  09/11/2026 e é escrito dia a dia, mas não há função que junte os históricos
  de um período numa resposta só.
- "Qual o efetivo médio da obra no mês?" — dá para contar, mas não há função
  que some; e a resposta mudaria conforme contar ou não o terceirizado.
- "Este relato é parecido com o de ontem?" — o sistema OFERECE o relato
  anterior, mas não compara nem avisa quando dez dias seguidos são idênticos.
  Seria o sinal de diário preenchido no automático.
- "Quantos dias-máquina a obra consumiu no mês?" — a lista de equipamento tem
  a quantidade por dia, mas não há função que multiplique e some o período.
  ⚠️ **e a conta tem uma armadilha**: o equipamento é repetido do dia anterior
  com um botão, então um dia em que ninguém lançou nada **não quer dizer** que
  a máquina saiu da obra — quer dizer que ninguém lançou. Somar sem dizer isso
  daria um número menor com cara de certo.
- "A obra parou quantos dias esperando licença?" — os 106 dias de "AGUARDANDO
  LICENÇA" da planilha antiga estão lá, e **de propósito não foram marcados
  como "sem expediente"**: obra parada esperando terceiro é pleito de prazo,
  não folga. Mas não há função que some esses dias por obra.
- "Quantos dias esta obra ficou sem expediente?" — dá para contar o campo,
  mas ⚠️ **nos diários importados a marca veio de uma leitura do texto**
  ("FOLGA", "FERIADO - NÃO HOUVE EXPEDIENTE"), não de alguém ter clicado. A
  resposta tem de dizer isso.
- "Alguma máquina está lançada há semanas sem aparecer no relato?" — seria o
  sinal de equipamento esquecido na lista, repetido todo dia pelo botão depois
  de já ter ido embora. Não há função que cruze as duas coisas.

## 3z. O PEDIDO QUE JÁ VEM PREENCHIDO (10/11/2026)

Três mudanças pequenas nas solicitações do DP, e todas mexem no mesmo lugar:
**o que o sistema já sabe deixa de ser perguntado.**

1. **Desligamento não pede mais a chave Pix.** Ela já está no cadastro da
   pessoa. Pedir de novo abria a porta para digitarem uma chave diferente da
   cadastrada bem na hora de pagar a rescisão.
2. **Admissão de prestador consulta o cadastro** antes de exigir CTPS e PIS:
   quem já tem o número vê o campo preenchido, com o recado "já está no
   cadastro — confira se bate com o documento"; quem não tem continua sendo
   perguntado.
3. **Atualização de dados cadastrais ganhou o endereço** (CEP, rua, número,
   bairro, cidade, estado) e o **nome** — que a própria explicação do tipo já
   prometia e o formulário não tinha.

### O que dá para perguntar agora

- "Quantas pessoas estão sem PIS no cadastro?" — e a mesma para o número de
  CTPS. É a conta que diz quanto a consulta ao cadastro está economizando de
  digitação, e quanto ainda falta preencher.
- "Quem mudou de endereço este mês?" — pelos pedidos de atualização de dados
  atendidos que traziam CEP.
- "Quantos desligamentos foram atendidos sem a chave Pix no cadastro da
  pessoa?" — ⚠️ **esta é a pergunta que vigia a mudança 1**: se houver gente
  desligada sem chave no cadastro, tirar o campo do formulário transferiu o
  problema para o DP em vez de resolvê-lo.
- "Esta pessoa tem o cadastro completo para entrar na folha?" — CPF,
  documento de identidade, comprovante de endereço, PIS e, para CTPS, os
  dados da carteira. É a lista que ele definiu em 10/11/2026.

### ⚠️ Palavras que mudam a resposta aqui

- **"sem PIS"** pode ser *nunca preenchido* ou *preenchido com número
  inválido*. O cadastro recusa PIS inválido desde o começo, mas os registros
  importados da base antiga entraram antes dessa conferência.
- **"mudou de endereço"** é o pedido ATENDIDO, não o aberto. Pedido aberto é
  intenção; o cadastro só mudou quando o DP atendeu.

### O que o sistema ainda NÃO responde

- "O endereço desta pessoa confere com o comprovante que ela anexou?" — o
  comprovante é exigido e fica arquivado, mas ninguém compara o que está
  escrito nele com o que está no cadastro.
- "Quantas vezes o número de CTPS do pedido veio diferente do que estava no
  cadastro?" — seria o sinal de cadastro errado (ou de pessoa errada
  escolhida na busca). O campo é editável de propósito, mas a divergência não
  é registrada em lugar nenhum.

## 3z-bis. O QUE VEIO DO PIPEFY (10/11/2026)

⚠️ **Corrigido em 13/11/2026:** eu tinha escrito que *"o número do card já
estava no cadastro"*. **Não estava** — e por isso a importação não funcionava.
Agora **ele cola a lista** dos cards que quer; o sistema lê card a card, acha a
pessoa pelo **CPF do próprio card**, baixa os documentos e preenche o que está
em branco — e, principalmente, **sabe dizer de onde cada coisa veio**.

### O que dá para perguntar agora

- "Quantas pessoas já tiveram os documentos trazidos do Pipefy?" — e quantas
  ainda faltam.
- "De onde veio a CTPS desta pessoa: alguém fotografou ou foi a importação?"
  — está em `pipefy_importado` e em `documentos.origem`.
- "Quais arquivos não desceram, e por quê?" — é a lista que precisa de mão
  humana, e é a pergunta que impede "importação concluída" de esconder trinta
  falhas.
- "Quantas pessoas ativas ainda estão sem número de card?" — depois da
  importação, é por aí que se descobre quem entrou no ERP por fora do Pipefy.
  ⚠️ **Antes da importação a resposta é "todas"**, e isso não quer dizer nada:
  o número do card só existe no cadastro DEPOIS de a pessoa ter sido trazida.
- "Esta pessoa está com o cadastro documental completo?" — CPF, documento de
  identificação, comprovante de endereço e, no caso CTPS, as duas páginas.

### ⚠️ Palavras que mudam a resposta aqui

- **"importado"** pode ser *o card foi lido* ou *o documento foi guardado*. Um
  card lido cujos oito anexos falharam conta como lido e não trouxe nada.
- **"já veio"** é por (card, campo, arquivo) — não por pessoa. Pessoa com seis
  documentos pode ter cinco guardados e um pendente.
- **"todas as pessoas"**: a importação traz **o que ele listar**, e só. O pipe
  tem 3.664 cards, com cancelados e repetidos no meio — separar isso é dele,
  que conhece o pipe, e não do sistema. Ele, em 13/11/2026: *"eu vou listar os
  cards que eu quero que você busque."*

### O que o sistema ainda NÃO responde

- "O documento que veio do Pipefy está legível?" — ele é guardado como veio.
  Foto torta ou ilegível entra do mesmo jeito, e ninguém confere.
✔️ **"O que está no card diverge do que está no cadastro?" — isto JÁ É
  respondido** (13/11/2026). A importação confronta as três fontes (cadastro ×
  card × documento lido), guarda o que não bate em `cadastro_divergencias` e
  mostra na tela de Importar, para uma pessoa decidir. Pedido dele: *"quando
  houver divergência entre o que a IA lê e o que está cadastrado, aí você
  questiona. E o humano decide."* O que continua valendo é que a importação
  **não troca nada sozinha** quando há divergência.
- "Quantas pessoas do pipe não existem no ERP?" — a importação não cria
  pessoa, então quem está só no Pipefy é invisível aqui. Responder isso
  exigiria ler os 3.664 cards, que é outra operação.
- "O ASO desta pessoa está válido?" — o ASO **não é importado**: ele vence, e
  o card não diz até quando vale. Continua sendo anexado à mão, com a data.

## 3z-ter. O CABEÇALHO DO DIÁRIO E A C. DIÁRIOS (13/11/2026)

Ele, olhando o diário: *"a gente cadastrou as obras, importou lá na planilha
C. Diários, tem todas as informações das obras, mas não está trazendo aqui para
o cabeçalho do diário."*

⚠️ **O cabeçalho não estava errado — o cadastro é que estava vazio.** O
cabeçalho lê o CADASTRO DA OBRA e mostra o que achar; achando vazio, mostra
travessão. E a planilha de DIÁRIOS, apesar de ter as colunas Contrato, Objeto,
Endereço, Município, Ordem de Serviço e Responsável Técnico, veio com **todas
elas vazias nas 1.427 linhas** (conferido coluna a coluna). Quem tem esses
dados é a **C. Diários** — a mesma planilha que a emissão de NFS-e já lê há
meses. Agora o ERP também lê, pela tela de Importar.

### O que dá para perguntar agora

- "Quantas obras estão com o cabeçalho do diário incompleto?" — e quais campos
  faltam em cada uma.
- "Quais obras ainda não têm responsável técnico / CREA / ART?" — a importação
  **não traz esses**, e a conferência diz quantas obras seguem sem eles.
- "Quais obras não têm data de início?" — é a pergunta que mais importa, porque
  **sem ela o diário não mostra o prazo** ("dia 37 de 180"), e é o prazo que
  sustenta pleito de aditivo.
- "Onde a C. Diários diverge do nosso cadastro?" — contrato, objeto, município,
  cliente. A importação não troca o que já está preenchido; mostra os dois
  lados para alguém decidir.
- "Quais obras da C. Diários não existem no ERP?" — a importação **não cria
  obra**, então a lista é devolvida para ele cadastrar.

### ⚠️ Palavras que mudam a resposta aqui

- **"a planilha tem os dados da obra"**: depende de QUAL planilha. A de
  diários, não tem (colunas vazias). A C. Diários, tem — mas só uma parte.
- **"cadastro completo"** da obra: completo para o DIÁRIO são onze campos, dos
  quais a C. Diários preenche seis. Dizer "importei, está completo" é o engano
  que a conferência existe para evitar.
- **"município"**: a C. Diários escreve "Aracati-CE" numa coluna só; o cadastro
  guarda município e UF separados, que é como o papel imprime.
- **"endereço"**: no diário é **onde o serviço acontece**. A coluna "Endereço
  Cliente" da C. Diários é a sede do contratante — por isso ela NÃO é
  aproveitada. O endereço da obra continua sendo digitado.

### O que o sistema ainda NÃO responde

- "De onde vem o endereço da obra?" — não vem de lugar nenhum ainda. Nem a
  planilha de diários nem a C. Diários o têm; é digitado no cadastro.
- "Qual empresa executa esta obra?" — a C. Diários tem a coluna Empresa, mas
  por nome escrito à mão. Casar nome com o cadastro de empresas trocaria obra
  de CNPJ, então ficou de fora: a empresa se escolhe no cadastro da obra.
- "A obra tem aditivo de prazo?" — o cadastro tem uma data de término só. Obra
  que ganha aditivo precisa da data trocada à mão, e o histórico do aditivo
  não existe.

### O quadro do mês do diário (15/11/2026)

- "Quantos dias de diário faltam neste mês, e em quais obras?" — é o que o
  quadro mostra de um olhar, e a conta vem pronta por obra.
- "Em que dias a obra X não tem diário?" — as células vermelhas da linha dela.
- ⚠️ **"obra"** no quadro é obra **não encerrada**. Obra concluída que ainda
  aparece está marcada como ATIVA no cadastro — a resposta certa é "está
  aparecendo porque o cadastro dela não foi encerrado", nunca "o sistema
  errou".
- ⚠️ **"falta diário"** já desconta fim de semana, feriado, dia antes do
  início e depois do término da obra, e o futuro. Sábado com ponto batido
  conta como dia útil — porque teve trabalho.

### As fotos do diário (14/11/2026)

- "Quais dias desta obra estão sem foto?" — dá para responder: a foto é anexo
  do dia, e dia sem anexo é dia sem foto.
- "Quantas fotos tem este mês?" / "Quanto espaço as fotos da obra ocupam?" —
  o tamanho de cada uma está guardado.
- ⚠️ **"as fotos estão no Drive?"** — nem sempre. Quando o Drive não responde
  na hora do envio, a foto fica **no banco** e vai para o Drive depois, pela
  rotina de mudança. A tela diz isso em cada foto, e a resposta tem de dizer
  também: "12 fotos, 2 ainda no banco" é diferente de "12 fotos no Drive".
- ⚠️ **"foto do dia"** é o anexo do diário (teto de 6). **Não** é a foto do
  ponto (a do reconhecimento facial, que é de pessoa) nem o documento da obra
  (que fica no Arquivo). Três coisas diferentes com o mesmo apelido.

#### O que o sistema ainda NÃO responde

- "Esta foto é mesmo deste dia?" — não há conferência de data da imagem; vale
  o dia em que foi anexada ao diário.
- "O que aparece na foto?" — a legenda é digitada por gente. Ninguém lê a
  imagem.

### Quem assina o diário, e o dia repetido (14/11/2026)

- "Quais obras estão sem responsável técnico, sem registro profissional ou sem
  empresa?" — é o que faz o papel sair com a assinatura em branco. A tela do
  diário avisa por obra; a resposta geral ainda é varredura no cadastro.
- "Este diário foi escrito ou foi repetido de outro dia?" — ⚠️ **o sistema NÃO
  responde isso.** O dia repetido nasce como diário comum, criado pela pessoa
  que mandou repetir. Se isso passar a importar (e numa auditoria de medição
  pode importar), é coluna nova.
- **"igual"**, quando ele diz "esse dia foi igual aos 3 próximos": é o relato,
  as ocorrências, o histórico, o tempo e o horário. **Não** é o efetivo (vem do
  ponto, dia a dia) nem o material (vem de Suprimentos). Os equipamentos só vão
  se mandarem.

### ⚠️ O efetivo do dia: três palavras que mudam a resposta (13/11/2026)

Ele achou o defeito olhando o número: *"eu acho que ele está dobrando o
efetivo (…) está dando um valor acima do que é o real."* Estava — e as três
palavras abaixo são a razão. Quem for responder pergunta sobre efetivo
**precisa** saber qual delas está em jogo.

- **"quantas pessoas trabalharam no dia"**: é gente DISTINTA, nunca batida.
  Jornada normal tem quatro batidas por pessoa; contar batida daria quatro
  vezes mais. Hoje há teste fechando isso.
- **"o efetivo do dia"** num diário antigo: pode ser DUAS listas. A da
  planilha importada (por função, sem nome) e a do ponto (com nome e hora).
  Quando as duas existem, **são a mesma gente** — e só o ponto conta. Somar
  era o defeito. Pergunta como "qual o efetivo médio da obra" tem de dizer de
  qual fonte está falando quando o período atravessa a virada da planilha para
  o ponto.
- **"bateu ponto"**: batida REJEITADA não é presença. AJUSTADA é (é a batida
  que a pessoa esqueceu e o supervisor incluiu) e EM_ANALISE também.

E **toda hora de batida é de Fortaleza**, nunca a do banco: o banco guarda UTC.
Resposta que mostre hora tem de converter — foi o que faltava no diário, e
aparecia como "horário esquisito" três horas adiantado.

#### O que dá para perguntar agora

- "Quantas pessoas trabalharam nesta obra neste dia?" — e quem são, com função
  e horário de entrada e saída.
- "Em que dias o efetivo do diário não bate com o do ponto?" — é a pergunta que
  acha diário mal preenchido e transferência não avisada.
- "Quem é lotado nesta obra e bateu ponto em outra?" — já respondido, e aparece
  como aviso na própria tela do diário.

#### O que o sistema ainda NÃO responde

- "Quantas HORAS a obra teve no dia?" — o diário mostra entrada e saída, mas
  não soma jornada nem desconta intervalo. Isso é conta do ponto, e o diário
  não a busca.
- "O efetivo da planilha antiga bate com o do ponto no mesmo dia?" — as duas
  listas aparecem, mas ninguém compara função a função; a planilha não tem
  nome, então a comparação possível é só pela soma.

### O calendário do diário, e o que cada cor diz

Pergunta dele no mesmo dia: *"esse laranja é porque falta algum dado?"*
**Não faltava.** O âmbar queria dizer "escrito, mas ainda não FECHADO" — e
diário não nasce sem relato. Agora:

| Cor | Quer dizer |
|---|---|
| verde cheio | fechado — é documento, corrigir pede motivo |
| verde vazado | escrito, falta fechar |
| **vermelho** | **falta o diário** — o único "tem trabalho aqui" |
| cinza | fim de semana, feriado ou dia sem expediente |

- "Quantos dias desta obra estão escritos mas não fechados?" — é o verde
  vazado, e é trabalho de conferência, não de redação.
- "Em quais obras falta diário este mês?" — já respondido pelo "Onde está
  faltando".

## 3z-quater. QUEM TEM TELEGRAM, E O CONVITE A QUEM NÃO TEM (14/11/2026)

Ele: *"tem muita gente fazendo solicitações, mas não está recebendo mensagens
porque não tem cadastro no Telegram (…) a pessoa receber as orientações de como
proceder para se cadastrar (…) e a gente visualizar esse cadastramento dentro
do mensageria."* A resposta mora em **ERP › Mensagens › Cadastro do Telegram**
(`app/apps/mensageria/telegram_cadastro.py`).

### O que dá para perguntar agora
- Quem ainda não tem Telegram cadastrado? (só colaborador não desligado e
  operador do ERP **com telefone** — quem não tem telefone no cadastro não entra
  na conta)
- Quem deixou de receber mensagem por não ter Telegram nos últimos 30 dias, e
  quantas? (filtro "Sem Telegram e com mensagem que não chegou")
- Fulano recebeu o convite? Quando? Abriu o link? Se cadastrou pelo convite?
- Quantos convites saíram hoje / esta semana, automáticos e pela tela? (aba
  Enviadas, tipo "Convite para cadastrar o Telegram")
- Quantas pessoas se cadastraram no Telegram este mês?
- O aviso que o Make mandou para fulano chegou? (aba Enviadas, tipo "Envio
  externo pelo Telegram" — desde 14/11/2026 o `/telegram/enviar` também anota)
- Tem Telegram ligado a alguém que não está no ERP? ("Cadastros a conferir")
- Quem tentou se cadastrar no Telegram e o número não bateu? (fila do DP, na
  aba Cadastro do Telegram — a regra é rígida desde 14/11/2026)
- Quais colaboradores ativos estão sem telefone no cadastro?
- Quantas mensagens saíram hoje / nesta semana, pelo Telegram e pelo WhatsApp?
  Quantas não chegaram? (ERP › Mensagens › Painel)
- Que mensagens fulano recebeu, e quantas? De que tipo? Pelo quê? (Painel,
  filtro Pessoa; ou a aba "Telegram e mensagens" na ficha do colaborador)
- Em que hora do dia / dia da semana sai mais mensagem?
- Que tipo de mensagem mais sai? Qual mais falha?
- Quanto WhatsApp o ponto gastou este mês? (Painel, De onde vem = Ponto, canal
  WhatsApp)

### ⚠️ Palavras que mudam a resposta aqui
- **"não recebeu"**: aqui é "o Telegram respondeu que a pessoa não tem
  cadastro" (SEM_DESTINO). Mensagem que o Telegram aceitou e a pessoa não leu
  conta como entregue — o sistema não sabe se foi lida.
- **"convidado"**: convite que SAIU. Convite barrado no teto do WhatsApp ou com
  o WhatsApp desligado fica anotado, mas não conta para a espera entre convites.
- **"tem Telegram"**: tem cadastro ativo no ERP. Antes de alguém apertar "Migrar
  da planilha", quem se cadastrou pela planilha aparece como "não tem".
- **"entregue"** (Painel): o Telegram ou o WhatsApp ACEITOU. Não quer dizer lida.
- **"barrada"** (Painel): o sistema segurou antes de sair (tipo ou WhatsApp
  desligado, teto, ou o ponto barrou na origem). Não é o mesmo que "não chegou".

### O que o sistema ainda NÃO responde
- "Fulano leu a mensagem?" — o Telegram não devolve leitura para robô.
- "Quem bloqueou o robô?" — só aparece quando um envio falha ("Falhou"), não
  numa lista.
- Fornecedor ou terceiro sem cadastro no ERP não recebe convite, por decisão
  do dono (só colaborador com telefone).

### Acrescentadas em 23/11/2026 (telefone sem DDD e o ID editável na ficha)
- Qual é o ID do Telegram de fulano? Desde quando? Foi informado à mão na
  ficha ou veio do robô? (ficha da pessoa › Telegram e mensagens; origem
  `FICHA` = à mão)
- Quem trocou o ID do Telegram de fulano, e qual era o anterior? (a
  observação do cadastro guarda quem, a conta do Telegram e o ID antigo; o log
  do servidor também)
- Quem recebe pelo Telegram mas está com o telefone sem DDD no cadastro?
  (Cadastro do Telegram, veredito "Recebe (número diferente)" + telefone
  curto) — ⚠️ é a lista que o DP precisa completar.
- Quem ficou de fora da migração da planilha, e por quê? (relatório da
  migração, "Fora do ERP"; a tabela só passou a aparecer em 23/11 — antes
  lia chaves erradas)
- Quantas pessoas voltaram ao "Migrar de novo"? (o aviso da tela e o
  relatório: "entraram agora" × "já estavam")
- Que mensagens saíram para fulano (pelo nome)? (aba Enviadas, busca pelo
  nome — o nome vem do cadastro pelo CPF, telefone ou ID do Telegram; número
  que não é de ninguém do ERP aparece sem nome)

### Encaminhar comprovantes (02/12/2026)
- Quem recebe a cópia do comprovante da obra X? (Mensagens › Encaminhar
  comprovantes, filtro por obra)
- De quais obras o grupo Y recebe comprovante?
- Quantas cópias o grupo Y recebeu nos últimos 30 dias? Quando foi a última?
- A cópia do comprovante da SP 123 saiu? Para quem? (Enviadas, tipo "Cópia de
  comprovante para a obra", busca pelo número da SP no texto)
- Por que a cópia não chegou? (Enviadas: tipo desligado, WhatsApp desligado,
  teto, sem Telegram, colaborador sem telefone completo)
- ⚠️ "da obra X" aqui é **pelo centro de custo da SP**. SP de centro de custo que
  não bate com nenhuma obra do ERP não gera cópia, e o sistema ainda NÃO lista
  quais SPs ficaram sem cópia por isso. Falta: anotar a SP sem obra reconhecida.

### Ponte do WhatsApp: mensagens guardadas e grupos ligados (22/12/2026)
- Quantas mensagens estão guardadas do número X? Desde quando? (Números do WhatsApp; guarda 90 dias)
- O que fulano escreveu no grupo Y na semana passada? (Ver o número › conversa; só os últimos 90
  dias, e nada de antes de um "zerar")
- A que destino está ligado o grupo Y (Baixa, Robô Bradesco, robô por pasta, endereço)? Qual foi o
  último envio e o resultado? (Números do WhatsApp › grupos)
- ⚠️ NÃO dá para responder: o que foi conversado há mais de 90 dias, ou antes do último "zerar".

### Contracheque do 13º pelos robôs (01/12/2026), o que NÃO dá para responder
- "Quem já pegou o contracheque do 13º?" — os robôs não registram as
  entregas de contracheque em lugar nenhum (nem as do mês). Falta: anotar a
  entrega no registro da Mensageria.
- "O 13º de 2026 já está disponível para os funcionários?" — dá, olhando a
  pasta do Dropbox (2026.13.pdf ou 2026.13-1/-2.pdf); o ERP não mostra isso.

### ⚠️ Palavra que mudou de sentido em 23/11
- **"telefone bate"**: com DDD, o número inteiro (com ou sem 55 e o nono
  dígito). SEM DDD no cadastro, o final do número confirmado pelo Telegram —
  e de uma pessoa só. Duas pessoas com o mesmo final = ninguém.

## 3z-quinquies. O PEDIDO QUE SE AJUSTA AO CASO, E O ATESTADO LONGO (15/11/2026)

Seis decisões dele num pedido só: desligamento único, readmissão detectada pelo
CPF, vale-transporte dentro da ajuda de custo, formulário condicional, a trava
do desligado que continua como prestador, e o atestado de mais de 15 dias.

### ⚠️ Três palavras novas que precisam de uma definição só

| A palavra | Os significados possíveis | Decisão |
|---|---|---|
| **"readmissão"** | o pedido de cadastro que se converteu (tipo CADASTRO com `readmissao`), ou o antigo tipo READMISSAO, ou qualquer segundo vínculo da pessoa? | ⬜ a decidir — hoje há as três coisas no banco, e contar as três juntas é o certo para "quantas readmissões houve"; para "readmissões pendentes" valem só as cobradas pela trava |
| **"dias de atestado"** | dias de calendário COBERTOS, ou a soma do tamanho de cada atestado? | ✔ **FECHADO: dias cobertos.** Dois atestados sobrepostos somariam o mesmo dia duas vezes e empurrariam alguém para o INSS sem motivo |
| **"afastado"** | quem tem AFASTAMENTO aprovado, ou quem tem pedido de afastamento aberto (inclusive o que o sistema abriu sozinho)? | ⬜ a decidir — o pedido aberto pelo sistema NÃO é afastamento ainda; o DP pode negar |

### Perguntas que já dão resposta exata

**Sobre o desligamento**

- Quantos desligamentos foram pedidos este mês? E quantos eram de prestador?
- Quais desligamentos de carteira estão esperando o DP?
- Quantos desligamentos foram por encerramento de contrato de experiência?
- Quem foi desligado dizendo que **continua trabalhando**? *(a lista da trava)*
- **Tem alguém sem conseguir bater o ponto por readmissão esquecida?** —
  `readmissoes_esquecidas`; é a pergunta que o dono vai fazer de manhã
- Quantos dias, em média, o DP leva para fechar um desligamento?
- Quais desligamentos têm checklist começado e não terminado?

**Sobre cadastro e readmissão**

- Quantos cadastros de colaborador foram pedidos este mês?
- **Quantos desses eram readmissão** (o CPF já existia)?
- Quem foi readmitido este ano? Por qual empresa?
- Quais pedidos de cadastro estão parados por falta de documento?
- Quantos cadastros entraram como CTPS e quantos como prestador?
- Dos prestadores, quantos são PJ, RPA, mensalista, aprendiz, estágio,
  pró-labore?
- Quem foi cadastrado sem telefone ou sem chave Pix? *(resposta certa hoje:
  ninguém novo — os dois são obrigatórios desde 15/11/2026; a pergunta serve
  para achar os ANTIGOS)*

**Sobre benefícios**

- Quem tem vale-transporte? E de quem a empresa absorve o desconto?
- Quantas pessoas têm auxílio alimentação em cada categoria?
- Qual a diferença de custo entre "Mensal" e "Mês" no transporte? ⚠️ *depende
  da palavra: "Mensal" multiplica pelos dias do mês, "Mês" é valor cheio*
- Quais pedidos de ajuda de custo estão abertos?

**Sobre o atestado longo (área do ponto)**

- Quantos dias de atestado o fulano tem nos últimos 60 dias?
- Quem passou dos 15 dias de atestado e devia estar no INSS?
- Quais afastamentos o sistema abriu sozinho e ainda esperam o DP?
- Quantos afastamentos abertos pelo sistema o DP negou? ⚠️ *se este número for
  alto, a regra está errando e precisa ser revista — é o termômetro dela*
- Quem tem atestado picado somando perto do limite? *(a pergunta que previne,
  em vez de reagir)*

### Perguntas cuja resposta MUDA conforme quem pergunta

- "Quais desligamentos estão abertos?" — quem é preso a obra vê os da obra
  dele, mais o que ele mesmo abriu.
- "Tem readmissão pendente?" — a lista da trava hoje **não** é recortada por
  obra, porque é alerta do DP. Se ela for para a tela da obra, precisa do
  recorte.
- Atestado e afastamento são **sigilosos** (LGPD, art. 11): CID, médico, CRM e
  o papel só saem para quem aprova afastamento. Pergunta sobre "quem está de
  atestado" responde os dias, nunca a doença.

### Perguntas que o sistema AINDA NÃO responde, e o que falta

- **"Esse atestado é da mesma doença do anterior?"** — falta comparar CID, e a
  soma legal dos 15 dias vale para a mesma doença. Hoje o sistema soma TUDO e
  manda o DP conferir. É a limitação mais importante desta entrega.
- **"Quanto a empresa já pagou de atestado este ano?"** — falta ligar o
  atestado ao valor do dia na folha.
- **"Essa pessoa já foi desligada e readmitida quantas vezes?"** — o dado
  existe (`colaborador_vinculos`), falta a função.
- **"Quanto tempo a pessoa ficou fora entre um vínculo e o outro?"** — idem.
- **"O prestador que virou CTPS ficou quantos dias sem vínculo?"** — é o buraco
  que gera o bug do ponto; a trava avisa, mas ninguém mede.

---

## 3z-septies. A IMPORTAÇÃO DO PIPEFY, DEPOIS DOS CONSERTOS (16/11/2026)

### ⚠️ Duas palavras que pareciam uma só

| A palavra | Os significados possíveis | Decisão |
|---|---|---|
| **"cargo"** | o cargo registrado ou a função na obra? | ✔ **FECHADO em 16/11/2026, migração 105: não há mais duas coisas.** Ele: *"vamos chamar só de cargo e acabou."* `funcoes` virou visão de `cargos`, e o cargo carrega a diária. "Função" e "cargo" são a MESMA resposta |
| **"não veio"** | o card não trouxe, o ERP já tinha, ou o valor foi recusado? | ✔ **FECHADO:** são três coisas diferentes e o relatório agora diz qual |
| **"etapa"** vs **"situação"** | "em que pé está o cadastro?" ou "a pessoa está na empresa?" | ✔ **FECHADO e são DUAS coisas.** A fase do Pipefy misturava as duas; desde 16/11 a importação desdobra. Pergunta sobre fila de trabalho responde pela ETAPA; pergunta sobre folha e ponto responde pela SITUAÇÃO |

### Perguntas que já dão resposta exata

- Qual o cargo do fulano, e qual a diária de referência dele? *(uma coisa só
  desde 16/11; "função" é sinônimo e responde igual)*
- Quais cargos vieram nos cards e não existem no nosso cadastro de cargos?
- Quantos documentos do Pipefy ainda não entraram, e de quem?
- Quais tipos de documento o código tem e o banco não tem? *(depois do
  conserto de 16/11 a resposta deve ser sempre "nenhum")*
- Para quem a importação não preencheu nada, e por quê?
- Quantas divergências abertas são de data? ⚠️ *se voltar a crescer, a
  comparação de data quebrou de novo*
- Quantos cadastros estão em cada etapa, e há quanto tempo parados?
- Quais fases do Pipefy entraram sem virar etapa? ⚠️ *a resposta deve ser
  "nenhuma"; fase nova no pipe aparece aqui antes de virar problema*
- Quem está com situação diferente da etapa? *(ex.: etapa Desligado e situação
  ATIVO — é o que faria a pessoa continuar batendo ponto)*
- Quais documentos esta pessoa já tem, e quais faltam? *(a ficha passou a
  listar em 16/11; antes só o Arquivo mostrava)*
- De quem é este documento, e como abro o cadastro dele? *(o nome do dono
  virou link no Arquivo)*
- De onde veio cada campo deste cadastro: da planilha, do card ou da ficha do
  Fortes? ⚠️ *três fontes é o desenho, não um acidente — ver a tabela no
  `HISTORICO.md` de 16/11*
- Quem está na planilha "Dados Documentos" e não está no ERP? E o contrário?
- Quantas pessoas ficaram sem vínculo ou sem pagamento depois de importar?
  ⚠️ *se for muita gente, é sinal de que a cópia da planilha está velha —
  aperte "Atualizar cadastro" na Análise de SPs antes de importar*

### Perguntas que o sistema ainda não responde, e o que falta

- **"Este documento é o mesmo que já está na ficha?"** — a comparação é por
  card e campo, não pelo conteúdo do arquivo. Dois arquivos iguais vindos de
  campos diferentes entram duas vezes.
- **"O cargo do card é o mesmo que o da ficha do Fortes?"** — a ficha do
  Fortes não tem o cargo lido (decisão do dono: a nomenclatura é nossa).

---

## 3z-sexies. A FICHA DO FORTES, E AS DUAS NOMENCLATURAS DA OBRA (16/11/2026)

A ficha de registro do Fortes entrou por leitura direta do PDF, e com ela veio
o centro de custo da contabilidade no cadastro da obra.

### ⚠️ Duas palavras novas que precisam de uma definição só

| A palavra | Os significados possíveis | Decisão |
|---|---|---|
| **"obra"** | o código da BWS ("094") ou o centro de custo da contabilidade ("164.01")? | ✔ **FECHADO: as DUAS ficam.** Ele: *"nós vamos continuar com a nossa nomenclatura e a contabilidade tem a dela também. A gente manter as duas."* Quem pergunta pela obra fala o código da BWS; quem vem da contabilidade fala o centro de custo. O assistente aceita os dois e responde com o da BWS |
| **"salário"** | o do cadastro do ERP ou o último do histórico do Fortes? | ✔ **FECHADO: o do Fortes manda**, e a importação atualiza o do ERP. Se os dois discordam, quem está certo é quem emitiu o holerite |

### Perguntas que já dão resposta exata

- Quantas pessoas estão sem o código do Fortes no cadastro?
- Qual o centro de custo da contabilidade da obra 094? E qual obra é a 164.01?
- Quais obras estão sem centro de custo da contabilidade? ⚠️ *é a pergunta que
  explica por que uma ficha entrou sem obra*
- Quem está no Fortes e não está no ERP? E o contrário?
- Quais nomes estão diferentes entre o ERP e a ficha do Fortes? *(a fila de
  divergências, com `origem = 'FORTES'`)* ⚠️ *só o que DISCORDA entra aí:
  campo vazio no ERP a ficha preenche, sem virar pergunta*
- Quantas fichas foram recusadas na importação, e por quê?
- Para quem o Fortes diz uma obra e o ERP diz outra? ⚠️ *o sistema não decide:
  avisa que os dois discordam*
- Quem está sem PIS ou sem CTPS no cadastro? *(depois da importação, deve ser
  quem não tem ficha)*

### ⚠️ Perguntas que o ERP NÃO vai responder, e isso está decidido

**FECHADO em 16/11/2026, por ele, com todas as letras:** *"a ficha de cadastro
ela vai ter mais dados que a gente precisa. Só da parte cadastral mesmo e das
informações necessárias para encaminhamento para a contabilidade. O sistema que
vai armazenar esses históricos de salário, de admissões, etc. e tal, é lá.
Então, é desnecessário."*

O ERP guarda **o estado de hoje** de cada pessoa e o que é preciso para
encaminhar à contabilidade. **A história fica no Fortes**, que é o sistema de
folha. Isto não é limitação a ser vencida depois — é divisão de trabalho.

| Pergunta | Quem responde |
|---|---|
| "Qual era o salário do fulano em 2019?" | **o Fortes.** A ficha traz treze mudanças de 2014 a 2026; a importação aproveita a última de propósito |
| "Quantas vezes o fulano mudou de cargo?" | **o Fortes** — e aqui há razão a mais: a nomenclatura de cargo dele foi recusada |
| "Quantas admissões o fulano teve?" | **o Fortes** |

⚑ **E há uma consequência que é regra de código, não só de conversa:** a
importação **não escreve** na tabela de alterações do ERP
(`colaborador_alteracoes`). Aquela lista é o que a BWS DECIDIU — promoção,
transferência, com motivo e justificativa assinados por alguém. Uma importação
de 575 fichas despejaria ali 575 "alterações de salário" que ninguém decidiu, e
a lista que é consultada viraria lixo. Há teste travando isso.

**O que o assistente responde quando perguntarem pelo histórico:** "isso está no
Fortes, o ERP guarda o quadro de hoje" — não "não sei".

### Perguntas que o sistema ainda não responde, e o que falta

- **"Este atestado é da mesma doença do anterior?"** — continua aberta (falta
  comparar CID).
- **"Qual a jornada contratual do fulano?"** — está na ficha e não é lida; a
  escala de verdade é a do ponto.

## 3z-octies. QUEM ENTRA EM QUE TELA, E QUEM PEDIU ACESSO (17/11/2026)

Nasceu da pergunta dele: *"nós temos ponto, nós temos portal e temos ERP. Para
o ERP ou portal, onde é o login? Como é que eu migro de uma tela para outra?"*
— e do que veio em seguida: a pessoa pede o acesso ao portal pelo celular do
ponto, informando o e-mail dela.

**⚠️ PALAVRA AMBÍGUA NOVA: "ACESSO".** São três coisas diferentes, e misturá-las
dá número errado:

| Se ele disser | Quer dizer | Onde mora |
|---|---|---|
| "acesso ao ponto" | CPF + PIN de 6 dígitos, no celular | `ponto.colaborador_acesso` |
| "acesso ao sistema" / "ao portal" / "ao ERP" | e-mail + senha (é O MESMO para portal e ERP) | `usuarios`, ligado por `colaboradores.usuario_id` |
| "pedido de acesso" | a fila de quem pediu e ainda não foi liberado | `portal_pedidos_de_acesso` |

**Na dúvida, a resposta diz qual dos três está contando.** "14 pessoas têm
acesso" sem dizer a qual é a resposta que ele não tem como conferir.

### Perguntas que o sistema responde

- **"Quem pediu acesso ao portal e ainda não foi liberado?"** — a fila, com
  nome, e-mail informado e a obra em que a pessoa bate ponto.
- **"Faz quanto tempo que o fulano está esperando acesso?"** — `criado_em` do
  pedido.
- **"Quantas pessoas pediram acesso neste mês?"** / **"quantas foram
  recusadas, e por quê?"** — o motivo fica gravado.
- **"Quem tem acesso ao sistema?"** / **"quem é colaborador E tem login?"** —
  `colaboradores.usuario_id` preenchido e `usuarios.ativo`.
- **"Quem tem login e já foi desligado?"** — é a pergunta que mais importa:
  acesso de quem saiu da empresa. A ligação do cadastro ao login (migração
  096) existe exatamente para isso.
- **"O fulano já criou a senha dele?"** — o convite tem `usado_em`; sem ele, o
  convite foi enviado e a pessoa não entrou ainda.
- **"O convite do fulano saiu mesmo?"** / **"por que ele não recebeu?"** — o
  envio fica registrado, e desde 18/11/2026 o LINK do convite sempre existe:
  quando o e-mail não sai (conta do sistema não configurada, servidor fora do
  ar), a tela mostra o link para entregar por WhatsApp. "Liberado" e "recebeu"
  são duas coisas, e a resposta precisa dizer qual das duas.
- **"Quem pode liberar acesso ao portal?"** — desde 18/11/2026, quem tem a ação
  `liberar_acesso_portal`: ADMIN e DEPARTAMENTO_PESSOAL por padrão, mais quem
  tiver a seção "Pessoal › Acesso ao portal" marcada no cadastro. ⚠️ **não
  confundir com `gerir_usuarios`**, que é a tela de operadores inteira e
  continua só do ADMIN — quem resolve a fila não cria operador com perfil
  escolhido.
- **"Quem liberou o acesso do fulano?"** — fica em `decidido_por` no pedido, e
  na trilha do operador criado.

---

## Afastamento e retorno (18/11/2026)

Nasceu da pergunta dele: *"Colaborador estava afastado e vai retornar ao
trabalho. O que deve ser exigido dele e o que o sistema deve pedir pra travar o
simples retorno?"*

### ⚠️ As palavras ambíguas desta área

| Palavra | O que pode querer dizer |
|---|---|
| **"afastado"** | ① a ETAPA do quadro (o cartão está na coluna Afastado); ② a SITUAÇÃO que o ponto lê para não deixar bater; ③ a ocorrência de **AFASTAMENTO do PONTO**, que tem data de início e fim e é aprovada pelo DP. ⚠️ **As três não conversam entre si** — ver `HISTORICO.md`. Resposta que misture está errada |
| **"quanto tempo afastada"** | do início do afastamento até HOJE (se em curso) ou até a VOLTA (se encerrado). São números diferentes |
| **"estável"** | estabilidade no emprego por acidente de trabalho (12 meses da volta) ou por maternidade (5 meses do parto). ⚠️ **O sistema não é a fonte oficial** — ele: *"a contabilidade conta, mas é interessante termos a informação também"* |
| **"atestado"** | ① o tipo de afastamento de até 15 dias; ② o documento; ③ a ocorrência do ponto. Pergunta sobre "atestados do mês" quase sempre é ③ |
| **"exame"** | o **ASO de retorno** (que trava a volta) ou o ASO admissional (que **não** trava a admissão, decisão dele de 10/11) |

### Perguntas que o sistema responde

- **"Quem está afastado hoje?"** / **"desde quando?"** / **"por quê?"** — a
  tabela de afastamentos, com tipo, início e previsão de volta.
- **"Quem volta de afastamento esta semana?"** — pela previsão de retorno.
- **"Quem está para voltar e ainda não tem o exame de retorno?"** — é a
  pergunta que o vigia do agente responde todo dia, e a que evita a pessoa
  aparecer na obra e não poder trabalhar.
- **"Falta algo para o fulano voltar?"** — três listas separadas: o que
  IMPEDE, o que apenas AVISA e o que a volta ACARRETA.
- **"Quem está com estabilidade no emprego, e até quando?"** — ⚠️ a resposta
  tem de dizer que quem calcula o prazo oficial é a contabilidade.
- **"Dá para desligar o fulano?"** — ⚠️ **a resposta nunca é só "sim"**: se há
  estabilidade, ela entra na resposta. O sistema não impede o desligamento (há
  caso em que cabe: pedido da pessoa, justa causa), mas não pode deixar de
  avisar.
- **"Quantos dias de afastamento tivemos este ano?"** / **"por tipo?"** /
  **"por obra?"** — soma dos afastamentos encerrados mais os em curso. ⚠️ diga
  qual dos dois está contando.
- **"Quem já se afastou mais de uma vez?"** — o histórico guarda todos.
- **"O afastamento do fulano passou de 6 meses?"** — importa porque o período
  de férias dela recomeça.
- **"Quem está afastado com NR vencida?"** — quem ficou meses fora pode ter
  voltado com treinamento vencido, e ninguém olhava.
- **"Quem foi afastado sem o tipo registrado?"** — são os afastamentos que já
  existiam quando o tipo passou a ser pedido (migração 111).
- **"O fulano voltou e o ponto está liberado, mas a contabilidade já
  respondeu?"** — são duas perguntas, e desde 17/12/2026 têm respostas
  separadas: o ponto libera com a volta registrada; a resposta da
  contabilidade é a SDP de retorno (Em andamento até ela responder). O
  cartão vai a "Concluído" na volta (decisão de 17/12). ⚠️ "Concluído" nunca
  quer dizer "a contabilidade já sabe".
- **"Quem voltou e ainda espera a contabilidade?"** — as SDPs de retorno Em
  andamento. Concluído o pedido à contabilidade, a SDP vira Atendida.
- **"Em que dia foi cada passo do desligamento do fulano?"** — cada passo
  cumprido traz o dia (atendimento, envio à contabilidade, volta da
  documentação, ida à obra, assinatura, pagamento). ⚠️ Passo cumprido sem
  registro do dia aparece sem data — diga isso, não invente.
- **"Quais retornos da contabilidade estão parados como diferentes?"** — os
  pedidos DIVERGENTE. ⚠️ Abreviação (AUX. ↔ AUXILIAR) não conta mais como
  diferença; nível (I, II) conta.
- **"Por que a SDP tal voltou diferente do cadastro?"** — o de/para campo a
  campo do pedido. ⚠️ Data de saída: o último dia trabalhado também vale.
- **"Quando a contabilidade vai ser cobrada pela rescisão do fulano?"** — no
  último dia trabalhado (a 1ª), e de 5 em 5 dias depois, até 3; antes do
  último dia, nunca. ⚠️ "Último dia" é o último TRABALHADO, não a data de
  saída do aviso.
- **"Quem está em Afastado sem afastamento registrado?"** — os que vieram do
  sistema antigo (e do lote de 10/12): etapa Afastado, sem tipo nem data. A
  volta deles não confere ASO, porque não há tipo que diga se ele é devido.

### Perguntas que o sistema AINDA NÃO responde, e o que falta

- **"A pessoa voltou apto ou apto COM RESTRIÇÃO?"** — ⚠️ **a mais importante
  desta lista, e em obra ela é segurança.** O ASO é arquivado como documento;
  o resultado dele não é um campo. Hoje só se sabe pela observação que alguém
  escreveu à mão. **Falta** ler o resultado do ASO (ou um campo "apto / apto
  com restrição / inapto" no retorno) e mostrar a restrição para quem escala a
  pessoa.
- **"O benefício do INSS dela já cessou?"** — o sistema não conversa com o
  INSS e não guarda a data de cessação. **Falta** registrar a alta.
- **"Quantas pessoas estão afastadas pelo PONTO e não pelo cadastro?"** —
  responderia a incoerência entre os dois mundos, mas eles não conversam.
  ⚠️ E o ponto JÁ detecta: `ponto/core/afastamento_longo.py` abre sozinho um
  pedido de afastamento quando os atestados somam mais de 15 dias em 60.
  **Falta** só a ligação: aprovar lá abrir o afastamento aqui.
- **"A contabilidade foi avisada do retorno?"** — não existe modelo de pedido
  de retorno de afastamento (são sete, nenhum é este). **Falta** o modelo.
- **"Quanto custou o afastamento?"** — o ERP não registra o que o INSS pagou
  nem o que a empresa pagou nos 15 primeiros dias.
- **"Quem tem acesso e nunca entrou?"** — convite não usado + nenhum evento.
- **"De qual obra o fulano está cuidando?"** — ⚠️ **a resposta vem do PONTO**
  (onde ele mais bateu nos últimos 60 dias), não do cadastro. O cadastro
  envelhece. Se as duas discordarem, a resposta diz as duas.
- **"Quem é administrativo de obra?"** — e aqui a palavra tem DOIS lugares: o
  perfil no ERP (`usuarios.perfil = ADMINISTRATIVO_OBRA`) e a marcação no
  ponto (`ponto.colaborador_config.administrativo_obra`). Não são a mesma
  coisa e podem divergir; a resposta diz qual está contando.

### Perguntas cuja resposta MUDA conforme quem pergunta

- **"Quanto o fulano ganha?"** — quem não tem `ver_remuneracao` (o
  administrativo de obra, desde 17/11/2026) **não recebe o número**, nem na
  tela nem na resposta. O corte é no servidor.
- **"Quais os documentos do fulano?"** — o administrativo de obra não vê
  arquivo de pessoa nenhuma.

### Perguntas que o sistema ainda NÃO responde, e o que falta

- **"Quem está esperando acesso há mais de X dias?"** — o dado está lá, falta
  a pergunta virar função (e, se ele quiser, um aviso ao DP).
- **"Quantas pessoas de obra deveriam ter portal e não têm?"** — depende de
  uma definição que só ele tem: quem "deveria" ter. Hoje o sistema não sabe.
- **"O fulano entrou no portal esta semana?"** — não há registro de último
  acesso em `usuarios`. Faltaria uma coluna e a gravação no login.

### A trilha completa da ficha (14/12/2026)

- "Como o fulano foi parar em Desligado?" → a trilha da ficha (eventos
  DESLIGADO e ETAPA_MUDOU, com quem e o motivo). ⚠️ Antes de 14/12 o evento
  existia e não aparecia na tela — a pergunta tinha resposta, a tela é que
  escondia.
- "Quem tem vínculo aberto e o cadastro diz desligado?" → `colaborador_vinculos`
  com `demissao` nula e `colaboradores.situacao = 'DESLIGADO'`. É incoerência
  herdada; a readmissão já corrige uma a uma.

### O retorno pelo pedido (11/12/2026)

- "O fulano voltou do INSS — o ponto dele já está liberado?" → olhar a
  SITUAÇÃO (ATIVO = libera), não a etapa. ⚠️ Pode estar em "Na contabilidade"
  e com o ponto liberado ao mesmo tempo.
- "Quem voltou e continua com o ponto travado?" → pedidos de retorno abertos
  com `retorno_travado` (o alerta vermelho da fila). O motivo está escrito.
- "Por que a volta do fulano não liberou?" → o `retorno_travado` do pedido:
  quase sempre o ASO de retorno que não está na ficha.
- "Quantas voltas estão marcadas para os próximos dias?" → pedidos de retorno
  abertos com data futura e a pessoa ainda AFASTADA.
- ⚠️ Ainda NÃO responde: "o ASO de retorno disse apto com restrição?" — o
  sistema confere que o exame EXISTE, não o que ele diz.


## O desligamento como processo, e quem sai da carteira e continua (19/11/2026)

Nasceu do pedido dele: *"É feita a solicitação, o DP analisa, o DP encaminha o
pedido para contabilidade (…) a contabilidade retorna a documentação rescisória
(…) colher assinaturas e devolver para o DP (…) o lançamento financeiro da
rescisão, como também (…) a multa rescisória. Vai ser feito esses dois
lançamentos pagos, e só então a solicitação se encerra."* E do "sim, continua":
*"o DP precisa validar aquela informação (…) o contrato de trabalho da pessoa
precisa mudar (…) de CLT para prestador de serviço."*

### ⚠️ As palavras ambíguas desta área

| Palavra | O que pode querer dizer |
|---|---|
| **"desligado"** | ① o CADASTRO desligado (a data de saída passou — é o que corta o ponto e o acesso); ② o PEDIDO de desligamento encerrado (rescisão e multa pagas). ⚠️ **Desde 19/11 são coisas diferentes:** a pessoa fica desligada no dia seguinte à saída, e o pedido continua "em andamento" até o último pagamento. Resposta que misture está errada |
| **"atendido"** | para o desligamento de carteira, **"atendido" agora quer dizer "encerrado"** — tudo cumprido. O DP ter registrado a saída é "em andamento" |
| **"em andamento"** | ① a SITUAÇÃO do pedido de desligamento em processo; ② o número do alto da tela que conta checklist pela metade (que passou a se chamar "Checklist pela metade" por isso) |
| **"saiu"** (de quem continua) | saiu da CARTEIRA — continua trabalhando como prestador. ⚠️ Não está desligado e não deve aparecer em lista de desligados |
| **"data de admissão"** (de quem continua) | a da CARTEIRA (no histórico de vínculos) ou a do PRESTADOR (a do cadastro hoje). Para rescisão, FGTS e eSocial é a da carteira |
| **"a multa"** | a multa de 40% do FGTS da demissão sem justa causa. ⚠️ Não existe no pedido de demissão nem no fim de experiência — ali o passo aparece "não se aplica" |

### Perguntas que o sistema responde

- **"Quais desligamentos estão em andamento?"** / **"em que pé está o do
  fulano?"** — a lista no alto de Solicitações ao DP: passos cumpridos, total e
  o próximo passo de cada um.
- **"Quais estão esperando a contabilidade?"** — passo "documentação
  rescisória" em AGUARDANDO; e **"quais estão atrasados?"** — o prazo do pedido
  à contabilidade venceu.
- **"A rescisão do fulano foi paga?"** / **"e a multa?"** — o passo diz o
  número da SP e se ela está paga (o sistema lê do próprio lançamento).
- **"Qual SP pagou a rescisão do fulano?"** — o número ligado ao passo.
- **"Quem mandou a documentação para a obra, e quando?"** / **"já voltou
  assinada?"** / **"está atrasada?"** — a devolução ligada ao desligamento
  (número DV, prazo, quantas cobranças) e a validação do DP.
- **"Quem saiu da carteira e ainda não teve a continuidade confirmada?"** — ⚠️
  a mais importante: enquanto não confirma, o cadastro segue dizendo CTPS.
  Está no alto da tela, no vigia do agente e no relatório.
- **"Quem passou de CTPS para prestador este mês?"** — o histórico de vínculos
  (CTPS fechado + PRESTADOR aberto no dia seguinte) e o evento VINCULO_TROCADO.
- **"Até quando o fulano foi CTPS?"** — a data de saída no vínculo de carteira
  fechado.
- **"Por que este passo não se aplica?"** — o motivo é obrigatório e fica
  escrito no passo.

### Perguntas que o sistema AINDA NÃO responde, e o que falta

- **"A documentação assinada está assinada mesmo?"** — o agente confere o
  arquivo (CPF no texto, tamanho, se não voltou igual ao enviado), mas **não
  enxerga assinatura**. Quem responde é o DP, na validação; o sistema só
  responde "validado por fulano em tal dia".
- **"Quanto custou o desligamento?"** — o sistema sabe as SPs ligadas, mas não
  soma rescisão + multa + verbas num número. **Falta** a conta.
- **"Quanto falta pagar de rescisões?"** — os lançamentos ligados e não pagos
  dão a lista; o total por mês ainda não é uma consulta.
- **Desligamentos atendidos ANTES de 19/11/2026** — fecharam no atendimento,
  sem os passos. Para eles não há como responder "a multa foi paga?" pelo
  pedido; só procurando o lançamento.

### Perguntas cuja resposta MUDA conforme quem pergunta

- **"Em que pé está o desligamento?"** — quem é preso a obra vê só os da obra
  dele (a lista é recortada pela fila que ele já enxerga). Marcar passo,
  confirmar a continuidade e encerrar são do DP (`atender_dp`).

## 3z-nonies. A CHAVE QUE CIFRA AS SENHAS (17/11/2026)

Nasceu de um tropeço real dele, gravando a conta de e-mail de uma empresa.

### Perguntas que o sistema responde

- **"Por que não consigo salvar a senha do e-mail?"** — a tela diz o motivo
  concreto (chave ausente, cortada, ou inventada) e onde se resolve.
- **"A chave de segredos está certa?"** — Configurações › Chave de segredos.
- **"Quantas senhas estão guardadas cifradas?"** — e é a pergunta que importa
  antes de trocar a chave: trocar invalida todas.
- **"Quais empresas ainda não têm conta de e-mail configurada?"** — já existia,
  no painel de Empresas.

### ⚠️ O que o sistema NUNCA responde, de propósito

- **"Qual é a chave?"** / **"qual é a senha do e-mail da empresa X?"** /
  **"qual é a senha do certificado?"** — o sistema guarda cifrado e só usa na
  hora de enviar. Nem a tela, nem o log, nem o assistente devolvem esses
  valores. Se alguém pedir, a resposta é "não mostro; posso dizer se está
  configurada e se funciona".

## 3z-decies. QUEM RECEBE AS MENSAGENS DA EMPRESA (17/11/2026)

Nasceu de ele olhar a tela de Mensagens com as 49 pessoas importadas e não
conseguir responder "por que esta pessoa não está recebendo?".

**⚠️ PALAVRA AMBÍGUA: "CADASTRADO".** São duas coisas:

| Se ele disser | Quer dizer |
|---|---|
| "cadastrado no sistema" | tem ficha de colaborador no ERP |
| "cadastrado no Telegram" | ligou o Telegram ao robô da BWS e por isso recebe aviso |

Quase todo mundo é a primeira e não é a segunda. **A resposta diz qual das duas
está contando.**

### Perguntas que o sistema responde

- **"Quem recebe mensagem pelo Telegram?"** / **"quantos dos nossos já
  cadastraram?"**
- **"Por que o fulano não está recebendo?"** — a resposta é um veredito: sem
  Telegram · sem telefone no cadastro · telefone incompleto · recebe, mas com
  número diferente.
- **"Qual o ID do Telegram do fulano?"** — é identificador do robô, não
  segredo, e serve exatamente para conferir quando algo dá errado.
- **"Quem está com problema?"** — todo mundo cujo veredito não é "Recebe".
- **"Quem perdeu mensagem nos últimos 30 dias, e quantas?"**
- **"Quem foi convidado e não se cadastrou?"** / **"quem abriu o link e parou
  no meio?"**
- **"Quais colaboradores não têm telefone no cadastro?"** — é a pergunta que
  destrava todas as outras, porque sem telefone não há convite possível.
- **"Quem da obra X não recebe?"** — a obra e o cargo vêm do cadastro do ERP.
- **"Quem tem Telegram ligado e não é mais da empresa?"** — "Cadastros a
  conferir". ⚠️ O sistema **não desliga sozinho**: quem saiu ainda costuma
  precisar do último contracheque pelo robô.

### Perguntas que o sistema ainda NÃO responde, e o que falta

- **"Esta pessoa leu a mensagem?"** — nem o Telegram nem o Z-API devolvem
  leitura para o sistema. O registro sabe que **saiu**, não que foi lida, e
  essa diferença tem de aparecer na resposta.
- **"Quanto tempo o fulano levou para se cadastrar depois do convite?"** — os
  dois carimbos existem (convite e cadastro); falta a conta.
- **"Quem nunca recebeu NADA desde que entrou na empresa?"** — dá para
  deduzir, mas não há pergunta pronta.

---

## 3z-undecies. AS DATAS DA SAÍDA, O INÍCIO ANTES DO REGISTRO E A CONTA BANCÁRIA (17/11/2026)

Os campos que a varredura de 17/11 trouxe para a ficha tornam estas perguntas
possíveis — e **antes dela nenhuma tinha resposta pela tela**, porque o dado
existia no banco e não aparecia em lugar nenhum.

### O que dá para perguntar agora

- **"Quem está em aviso prévio hoje?"** — as pessoas com `aviso_previo`
  preenchido e sem data de saída ainda.
- **"Quando foi o último dia trabalhado do fulano?"** — e ⚠️ ele é **diferente
  da data de saída**: o último dia é o que a pessoa de fato trabalhou; a data
  de saída é a que tira do ponto e da folha. Toda resposta que misturar os dois
  está errada.
- **"Quem saiu neste mês?"** — por `demissao` (data de saída).
- **"Quem começou a trabalhar antes de ser registrado, e por quantos dias?"** —
  a diferença entre **data de início** e **data de admissão**. ⚠️ É a pergunta
  que mais vale a pena conferir: **é esse intervalo que a folha usa para decidir
  se o dia é pago como DIÁRIA ou como CTPS** (`analisesps/folha_vinculo.py`).
  Resposta errada aqui é pagamento errado.
- **"Quem recebe por depósito e não por Pix?"** — quem tem banco, agência e
  conta e não tem chave Pix.
- **"Que gente tem dados bancários pela metade?"** — banco sem agência, agência
  sem conta. ⚠️ Vale perguntar porque **nada no sistema barra isso**.

### As palavras ambíguas desta parte

| Palavra | As duas leituras |
|---|---|
| **"saiu"** | pela **data de saída** (`demissao`) ou pela **etapa Desligado**? Desde 17/11 a etapa define a situação, mas a DATA é digitada à parte — e as duas podem discordar |
| **"último dia"** | último dia **trabalhado** ou último dia **de vínculo**? São campos diferentes |
| **"entrou na empresa"** | **data de início** (começou a trabalhar) ou **admissão** (foi registrado)? |

### O que o sistema ainda NÃO responde

- **"Em quantos casos a data de saída e a etapa discordam?"** — a conta dá, mas
  não há pergunta pronta, e é justamente onde um erro de digitação se esconde:
  alguém com data de saída preenchida e etapa ainda em Concluído **continua
  batendo ponto**.
- **"Esta pessoa recebeu tudo o que devia na saída?"** — o sistema não tem a
  rescisão; ela mora no Fortes.

---

## 3z-duodecies. AVISO PRÉVIO: quem está saindo mas ainda trabalha (17/11/2026)

Esta parte nasceu de um defeito, e as perguntas abaixo existem para que ele não
volte sem ninguém notar. O defeito: **data de saída marcada para o futuro
valia como saída de ontem** — e quem cumpria aviso prévio parava de bater ponto
e saía da folha.

### A palavra que precisava de definição, e é a mais perigosa daqui

| Palavra | As leituras possíveis |
|---|---|
| **"desligado"** | ① a caixinha `situacao` diz DESLIGADO; ② a **data de saída já passou**; ③ a etapa do cadastro é "Desligado". **As três podem discordar**, e discordavam |

**A régua do sistema, decidida em 17/11/2026 e igual em todo lugar:** desligado
é quem tem **data de saída ANTERIOR a hoje**. Saída marcada para hoje ainda é
gente ativa hoje — **a pessoa trabalha o último dia**, e a batida desse dia é o
que a rescisão usa.

### O que dá para perguntar

- **"Quem está cumprindo aviso prévio?"** — tem data de saída marcada que ainda
  não chegou. ⚠️ Essa gente **está ativa**: bate ponto, entra na folha e tem
  acesso ao sistema.
- **"Quem sai nos próximos 15 dias?"** — a lista que o DP precisa para preparar
  rescisão.
- **"Quantos saíram de verdade neste mês?"** — só os de data já passada.
- **"Tem alguém marcado como desligado que ainda está trabalhando?"** — a
  pergunta que acha o defeito de novo: situação DESLIGADO com data de saída de
  hoje ou depois. **Hoje a resposta certa é zero.**
- **"Tem alguém na coluna Desligado do quadro com a situação ativa?"** — a
  mesma incoerência, pelo outro lado.

### Perguntas que mudam de resposta conforme quem pergunta

- **"Quantas pessoas a obra X tem hoje?"** — quem está em aviso prévio **conta**:
  está trabalhando. Resposta que a exclui está errada.

### O que o sistema ainda NÃO responde, e o que falta

- **"Quantas pessoas têm data de saída digitada errada?"** — não dá. Uma data
  no futuro distante (2027 em vez de 2026) é indistinguível de um aviso prévio
  longo. O sinal possível seria "saída marcada para mais de 90 dias", que não
  existe como pergunta nem como alerta.
- **"Quem perdeu batida de ponto no período em que foi marcado desligado por
  engano?"** — esta é a conta do estrago, e ela importa: dia sem batida é
  buraco na prova da jornada. Os dados existem (as marcações e as datas), mas
  a conta não está escrita.

---

## 3z-terdecies. QUEM SAIU HOJE, E O QUE CAIU COM ELE (17/11/2026)

A virada do dia dos desligamentos torna estas perguntas possíveis — e a
primeira delas é a que o DP vai querer todo dia.

### O que dá para perguntar

- **"Quem saiu hoje?"** — quem a virada do dia desligou nesta data. ⚠️ A
  resposta vem da **trilha** de cada pessoa (ação "Desligado", com o motivo
  "a virada do dia: a data de saída chegou"), **não de uma tela** — hoje não
  existe um painel "saíram hoje", e fazer um é trabalho novo.
- **"Quem perdeu o acesso ao sistema por ter saído?"** — a trilha do usuário
  registra "Acesso bloqueado" com o motivo.
- **"Tem alguém com data de saída vencida e ainda ativo?"** — **a resposta
  certa é zero**, e se não for, a virada do dia não está rodando. É a pergunta
  que vigia o mecanismo.
- **"Quem foi reativado depois de ter sido desligado pela data?"** — as duas
  marcas estão na trilha, em ordem.

### A palavra ambígua desta parte

| Palavra | As duas leituras |
|---|---|
| **"cortar o acesso"** | ① o **ponto** (bater, Meu ponto, PIN, QR, celular) — cai pela data, sozinho; ② o **login no ERP e no portal** — cai na virada do dia. São mecanismos diferentes, e uma resposta que os misture está errada |

### O que o sistema ainda NÃO responde, e o que falta

- **"Quantos dias a pessoa ficou com acesso depois de ter saído?"** — a conta
  dá (a data de saída e o carimbo do bloqueio existem), mas não está escrita. É
  a pergunta que mediria se a virada do dia está atrasando.
- **"O DP foi avisado de que estas pessoas saíram hoje?"** — **não há aviso
  nenhum.** A virada desliga em silêncio, e isso é escolha dele ("corta tudo"),
  não esquecimento. Se um dia ele quiser o aviso, é trabalho novo.

---

## 3z-quaterdecies. AS DEMANDAS EM VOLTA DE UMA PESSOA (17/11/2026)

A aba Demandas, dentro do cadastro, torna estas perguntas possíveis — e elas
são as que o DP faz todo dia, sobre uma pessoa específica.

### O que dá para perguntar

- **"O que está pendente com a contabilidade desta pessoa?"** — os pedidos em
  aberto, com prazo e com o documento que fecha cada um.
- **"Este pedido está atrasado?"** — o prazo é em dias ÚTEIS a partir do envio.
- **"O que já foi pedido à contabilidade sobre esta pessoa, e quando?"** — a
  trilha de cada pedido, com o texto que foi mandado (guardado, não
  recalculado: o pedido de março mostra o que foi pedido em março).
- **"Por que não consigo concluir este cadastro?"** — a trava responde com o
  motivo e o caminho.
- **"Que pedidos a obra fez sobre esta pessoa?"** — e em que pé estão.
- **"Quais pedidos à contabilidade eu POSSO abrir para esta pessoa agora?"** —
  a lista já exclui os que não podem sair, dizendo o que falta em cada um.

### As palavras ambíguas desta parte, e são três

| Palavra | As leituras |
|---|---|
| **"pedido"** | ① o que a obra pede ao DP (`dp_solicitacoes`, nº DP-…); ② o que o DP pede à contabilidade (`dp_pedidos`, nº CT-…). **São filas diferentes** e uma resposta que as some está errada |
| **"pendente"** | esperando a contabilidade? esperando o DP? esperando documento da pessoa? |
| **"concluído"** | ① o PEDIDO concluído; ② o CADASTRO na etapa Concluído. O segundo depende do primeiro, mas não são a mesma coisa |

### O que o sistema ainda NÃO responde, e o que falta

- **"Quanto tempo a contabilidade leva, em média, por tipo de pedido?"** — os
  carimbos existem (aberto, enviado, respondido, concluído); a conta não está
  escrita. É a pergunta que diria se o prazo de 2 ou 3 dias úteis é realista.
- **"Que cadastros estão travados, e por quê?"** — a trava responde um por um,
  quando alguém tenta. Não há lista de "os travados e o motivo".
- **"Atender o pedido do DP aqui dentro"** — a aba mostra e leva para a tela de
  Solicitações. Atender ainda é lá.

---

## 3z-quindecies. QUEM TEM ACESSO AO SISTEMA, COM QUE PERFIL E EM QUE OBRAS (18/11/2026)

Nasceu de quando a liberação passou a levar quem administra **direto para a
tela de configuração do operador**, onde o perfil e as obras são designados.
Antes a resposta era sempre a mesma ("administrativo de obra, a obra do
cadastro") e ninguém perguntava; agora cada pessoa liberada pode ter um
desenho próprio de acesso — e aí vale perguntar qual é.

### As palavras ambíguas desta parte

| Palavra | Por que trava a resposta |
|---|---|
| **"tem acesso"** | ① existe operador ligado ao cadastro; ② o operador está **ativo**; ③ a pessoa já **criou a senha** (o convite pode nunca ter sido aberto). As três são diferentes, e a terceira é a que diz se ela consegue entrar de fato |
| **"perfil"** | ① o perfil **cadastrado** (tela de Perfis de acesso, é onde a alçada se edita hoje); ② o **cargo** antigo, que ainda existe na ficha do operador. Quem tem perfil cadastrado, é ele que manda |
| **"vê a obra"** | ① está marcada na lista de obras dela; ② ela vê **todas** (a marca "todas as obras" ignora a lista); ③ o perfil dela nem alcança a tela onde a obra apareceria |
| **"liberou"** | ① quem apertou o botão; ② quem **aprovou** o pedido na fila. Hoje são a mesma pessoa, mas o pedido pode ter vindo do portal dias antes |

### O que dá para perguntar

- **"Quem tem acesso ao sistema hoje?"**
- **"Quem foi liberado esta semana, e por quem?"** — a liberação fica na
  trilha de auditoria.
- **"Com que perfil fulano entra?"**
- **"Que obras fulano enxerga?"** / **"Fulano vê todas as obras?"**
- **"Quem enxerga todas as obras?"** — a pergunta de segurança, e ela é a mais
  importante daqui: é a lista de quem não tem recorte nenhum.
- **"Quem foi liberado sem obra nenhuma?"** — desde 18/11 isso é uma escolha
  possível (o acesso de escritório), então vira pergunta legítima.
- **"Quem pediu acesso pelo portal e ainda não foi liberado?"**
- **"Que pedidos de acesso vieram COM identidade confirmada?"** — quem acertou
  o código no WhatsApp do telefone do cadastro.
- **"Quem foi liberado SEM confirmação de identidade?"** — a liberação feita na
  mão, sem o código. É a pergunta de auditoria do caminho novo.
- **"Quem recebeu convite e nunca criou a senha?"**

### Perguntas cuja resposta MUDA conforme quem pergunta

Todas, e aqui a regra é mais dura que no resto do ERP: **a lista de quem tem
acesso e com que perfil é informação de administração.** Quem não gere
operadores não deve receber essa resposta — nem sobre si mesmo, além do próprio
perfil. Se o assistente responder isso para um perfil de obra, ele entrega o
mapa do sistema a quem não precisa dele.

### O que o sistema ainda NÃO responde, e o que falta

- **"Quem tem acesso e não trabalha mais aqui?"** — o desligamento já derruba o
  acesso sozinho; a lista de conferência não está escrita.
- **"Quem nunca entrou desde que foi liberado?"** — falta guardar a data da
  última entrada de cada operador.
- **"Esse perfil dá acesso a quê, em português?"** — a tabela de permissões
  existe e tem rótulo por ação, mas não há resposta pronta que descreva um
  perfil inteiro em uma frase.

---

## 3z-sexdecies. EM QUE PÉ ESTÁ CADA OBRA, E QUEM DEVE DIÁRIO (19/11/2026)

Nasceu do filtro do diário. Até aqui a pergunta "quais obras estão ativas?"
tinha uma resposta só, e ela estava errada: valia o campo `status`, que quase
nunca muda, enquanto a **fase** é o que a empresa de fato acompanha.

### ⚠️ A palavra ambígua desta parte, e ela é a mais perigosa do módulo de obras

| Palavra | Por que trava a resposta |
|---|---|
| **"obra ativa"** | ① `status = 'ATIVA'` — o cadastro não foi encerrado. Quase toda obra da base é assim, inclusive as que acabaram há anos; ② **fase em andamento** — criação/cadastro, aguardando ordem de serviço, em execução ou paralisada. É o que ele quer dizer quando fala "ativa", e é a régua do diário desde 19/11/2026; ③ "tem gente trabalhando nela esta semana" — nenhuma das duas responde isso: é o ponto que sabe |
| **"obra concluída"** | as SEIS fases de conclusão (concluída, concluída com dívida, recebimento provisório, recebimento definitivo, acervo técnico, distratada), e não só a primeira. Uma resposta que olhe só "CONCLUIDA" erra nas outras cinco |
| **"deve diário"** | obra em fase de andamento que ficou sem diário em dia útil. Obra concluída **não** deve nada — cobrar dela é cobrança falsa |

### O que dá para perguntar

- **"Quais obras estão em andamento?"** — as quatro fases iniciais.
- **"Quais obras já acabaram?"** / **"Quantas obras estão em cada fase?"**
- **"Que obras estão paralisadas?"** — a fase que mais vale vigiar: a obra
  não acabou, mas também não anda.
- **"Quem está devendo diário, e quantos dias?"** — já responde, e desde
  19/11 **sem** contar obra concluída.
- **"Quantos dias de diário faltam neste mês?"** — o número do quadro.
- **"Qual foi o último diário da obra X?"**
- **"Tem obra concluída com diário sendo lançado ainda?"** — não é erro: a
  tela permite, de propósito, para quem lança atrasado. Mas é coisa de olhar.

### Perguntas cuja resposta MUDA conforme quem pergunta

Todas as de lista: quem é preso a obras só deve receber as obras dele. A
régua de escopo é a mesma da tela — não se escreve escopo novo.

### O que o sistema ainda NÃO responde, e o que falta

- **"Há quanto tempo esta obra está nesta fase?"** — a data da troca de fase
  é guardada (`fase_desde` e a tabela de fases), mas a conta não está escrita.
  É a pergunta que acharia obra "em execução" há dois anos sem diário nenhum.
- **"Quais obras nunca tiveram a fase acertada?"** ⚠️ — pergunta de 24/11/2026,
  e por enquanto a resposta é quase todas. A coluna da fase existe na C.
  Diários, mas o importador nunca a leu: toda obra importada nasceu em
  "Criação / cadastro". O sinal existe no banco (fase = CRIACAO **e**
  `fase_desde` vazio quer dizer "ninguém nunca mexeu"), mas não há resposta
  pronta. **Enquanto a fase não vier da planilha, toda pergunta sobre fase
  devolve número errado** — e o filtro do diário não esconde nada.
- **"De quando é a fase desta obra?"** ⚠️ — enquanto o Pipefy existir, a fase
  do ERP é um retrato da C. Diários na última sincronização, não o que está
  no card agora. Quem perguntar tem de saber disso.
- **"Quais obras deveriam estar concluídas e ninguém marcou?"** — hoje
  ninguém avisa. Um sinal possível: obra sem diário nem gasto há N meses,
  ainda em fase de andamento.
- **"Quanto tempo leva, em média, da ordem de serviço à conclusão?"** — os
  carimbos existem; a conta não.

---

## 3z-septdecies. A FOTO, O LOCAL E O CLIMA DO DIÁRIO (24/11/2026)

### ⚠️ As palavras ambíguas desta parte

| Palavra | Por que trava a resposta |
|---|---|
| **"onde a foto foi tirada"** | ① o que a **câmera gravou** dentro da foto (EXIF) — prova onde ela foi tirada; ② o que o **aparelho informou no envio** — prova onde estava quem enviou, que é outra coisa; ③ a coordenada da **obra** no cadastro, que não é da foto. Uma resposta que some as três está errada |
| **"choveu na obra"** | ① o que o encarregado **informou** (`tempo_manha`/`tempo_tarde`); ② o que a **estação mediu** (`clima_medido`). Divergir é normal, e é informação — num pleito de prazo vale a segunda |
| **"foto do dia"** | a foto está presa ao **diário**, não à data: dia não gravado não tem onde prender foto |

### O que dá para perguntar

- **"Quantas fotos esta obra tem no mês?"** / **"Quais dias estão sem foto?"**
- **"Quais fotos têm localização confirmada?"** — e a pergunta de verdade:
  **"quais foram gravadas pela câmera e quais só pelo aparelho de quem
  enviou?"**
- **"Em que dias choveu nesta obra, segundo a estação?"**
- **"Quantos milímetros choveu no mês, e em quantos dias?"**
- **"Em que dias a obra informou tempo bom e a estação registrou chuva?"** —
  a pergunta que acha diário preenchido no automático.
- **"Que dias têm chuva medida acima de X mm?"** — o começo de um pleito de
  prazo.

### Perguntas cuja resposta MUDA conforme quem pergunta

Todas as de lista: quem é preso a obras só recebe as dele, pela mesma régua
de escopo da tela.

### O que o sistema ainda NÃO responde, e o que falta

- **"Quantos dias de chuva justificariam prorrogação?"** — a medição existe,
  o critério contratual não está escrito em lugar nenhum. É regra de
  contrato, e muda de obra para obra.
- **"Esta foto é mesmo desta obra?"** — a coordenada da foto e a da obra
  existem, mas ninguém compara. Daria para avisar "esta foto foi tirada a 40
  km da obra", que é o sinal de foto trocada de pasta.
- **"Quais obras estão sem coordenada?"** — sem ela não há clima medido nem
  conferência de foto. Hoje ninguém avisa.

---

## 3z-duodevicies. O MANUAL DO PORTAL DA OBRA (25/11/2026)

O manual é **página fixa**, não banco. Entra aqui porque muda o que o agente
deve responder: pergunta de **"como eu faço"** agora tem um lugar certo para
onde apontar, com endereço e parte numerada — em vez de o agente explicar de
memória e arriscar descrever uma tela que mudou.

### ⚠️ As palavras ambíguas desta parte

| Palavra | Por que trava a resposta |
|---|---|
| **"o manual"** | ① o do **ponto** (`/ponto/app/manual/`), para bater ponto; ② o do **portal** (`/erp/portal/manual/`), para pedir ao escritório. São sistemas e senhas diferentes — mandar a pessoa para o errado faz ela perder a viagem |
| **"o portal"** | ① o **Portal da Obra** do ERP; ② o portal do **Pipefy**, que ele vai substituir; ③ o portal da **prefeitura**, na emissão de nota. Só o primeiro tem manual |
| **"como peço X"** | ① como se pede **pelo portal** (o manual responde); ② qual a **regra** de X — prazo, direito, valor (o manual não responde, e não deve fingir que responde) |

### O que dá para perguntar

- **"Onde fica o manual do portal?"** / **"Tem manual para a obra?"** —
  responder com o endereço e dizer que dá para baixar em PDF.
- **"Como a obra pede férias pelo portal?"** / **"Como peço uma admissão?"**
  — a parte 3 do manual, por grupo de assunto.
- **"Como a pessoa assina o aviso prévio?"** — parte 7.
- **"Como devolvo a rescisão assinada?"** — parte 7, e a regra que importa:
  **não por WhatsApp**.
- **"Por que não consigo pedir material pelo portal?"** — partes 4 e 5: a
  área existe e ainda não abriu.
- **"Por que não acho fulano na busca do portal?"** — parte 10, alcance.

### Perguntas cuja resposta MUDA conforme quem pergunta

- **"O que eu posso pedir?"** — depende do perfil: quem não tem `solicitar_dp`
  não vê o bloco de abrir; quem só tem `ver_diario` vê o portal com o diário e
  mais nada. O manual descreve o caso cheio, do administrativo de obra.

### O que o sistema ainda NÃO responde, e o que falta

- **"Esta parte do manual ainda está certa?"** — há teste conferindo que toda
  **área** e todo **tipo de pedido** aparecem no manual, e que a conta de
  pedidos bate (`tests/test_manual_do_portal.py`). Ninguém confere o TEXTO:
  uma tela que muda de jeito sem mudar de nome passa batida.
- **"Quantas pessoas abriram o manual?"** — não há contagem de acesso. Sem
  ela, não dá para saber se o manual está sendo usado ou ignorado.
- **"O manual em PDF está igual à página?"** — o PDF é impresso da página à
  mão, quando alguém lembra. Publicar a página sem reimprimir o PDF deixa os
  dois diferentes, e nada acusa.

---

## 3z-undevicies. O DIA COMEÇADO — foto sem relato ainda (26/11/2026)

Estado novo no diário: o dia existe porque alguém mandou uma foto, mas ninguém
escreveu o relato. Ele **conta como pendente**. Entra aqui porque cria uma
pergunta que antes não existia — e uma armadilha de contagem.

### ⚠️ As palavras ambíguas desta parte

| Palavra | Por que trava a resposta |
|---|---|
| **"dia preenchido"** | ① tem LINHA no banco (inclui o começado, que não tem relato); ② tem RELATO escrito; ③ está FECHADO. Somar os três dá um número que parece melhor do que a realidade |
| **"faltam X diários"** | o começado **conta como faltando**. Quem responder pela contagem de linhas vai achar que falta menos |
| **"a obra está em dia"** | só se todo dia útil tem relato ou está marcado sem expediente. Foto não põe em dia |

### O que dá para perguntar

- **"Quais dias têm foto mas não têm relato?"** — a fila de trabalho de quem
  fotografou na obra e precisa terminar.
- **"Quantos dias começados cada obra tem?"**
- **"Há quanto tempo este dia está começado?"** — começado e esquecido é pior
  que vazio: parece que alguém cuidou dele.

### O que o sistema ainda NÃO responde, e o que falta

- **"Quem começou este dia?"** — fica na trilha de auditoria (evento
  `COMECADO`), mas nenhuma tela mostra.
- **"Avise quem mandou a foto que o relato ainda falta."** — não existe
  cobrança própria do dia começado; ele só aparece em âmbar no quadro.

---

## 3z-vicies. ⚑ ESTE ARQUIVO MUDOU DE PAPEL (27/11/2026)

Ele tinha **219 perguntas escritas** e o assistente respondia **20**. O dono
desmontou a lógica: *"a pergunta que a gente vai fazer é algo meio que
infinito. Não tem como ser previsto tudo (…) nessa lógica nunca vai
funcionar."*

**O que mudou:** o assistente passou a montar a consulta na hora contra um
**mapa** (`core/perguntas/mapa.py`), começando pelo Pessoal. A pergunta não
precisa mais estar escrita aqui para ser respondida.

**Então para que este arquivo continua servindo?** Para a parte que o mapa NÃO
resolve, e que é a mais valiosa dele:

- **as PALAVRAS AMBÍGUAS.** "A pagar" quer dizer três coisas; "custo da obra",
  duas; "situação" e "etapa" parecem a mesma e não são. **É isto que vira o
  campo `cuidados` de cada visão do mapa** — e é o que impede o número errado
  com cara de certo. Ao descrever uma visão nova, as ambiguidades daqui vão
  junto.
- **a pergunta que o sistema AINDA NÃO responde, e o que falta.** Continua
  valendo, e agora com uma fonte melhor: a varredura dos papéis
  (`scripts/varrer_perguntas.py`) gera essa lista sozinha, pelo uso, em vez de
  por adivinhação.

**O que este arquivo deixou de ser:** a fila do que precisa virar código. Uma
pergunta escrita aqui **não** precisa mais de uma função própria para ser
respondida.

---

## 4. Como esta lista vira código

Cada pergunta daqui vira uma função em `core/perguntas/respostas.py`, com nome,
parâmetros e teste — não uma consulta escrita pela IA. O assistente, quando
existir, só escolhe QUAL função chamar e com quais parâmetros; a conta é sempre
do sistema. O registro fica em `core/perguntas/catalogo.py`.

**A rota é POR GRUPO de pergunta.** Hoje só existe o grupo `financeiro`, que
vive sob `ver_erp` + escopo: todo operador pode perguntar, e cada um recebe a
conta feita apenas sobre o que já veria na tela de Títulos. Grupo novo
(suprimentos, contratos) ganha **rota própria com a ação própria dele** — uma
rota só, respondendo perguntas de pesos diferentes, obrigaria a conferir
permissão por dentro, e aí a ação declarada na rota mentiria.

**A resposta tem TETO de linhas** (`TETO_DE_LINHAS`, hoje 300), e isto tem uma
sutileza que não pode se perder: **a conta é sempre feita sobre TUDO** — o teto
corta só o que viaja para a tela, e a resposta continua dizendo quantas linhas
existem de verdade. Se um dia o número passar a ser o do corte, a resposta
mentirá. Há teste exigindo isso.

**A busca por texto ignora acento e maiúscula** (`_casa`). Ninguém digita
"Hidráulico" com acento: escreve "hidra". A primeira versão comparava direto e
respondia "nenhum insumo nessa categoria" sobre uma categoria com 305 itens —
o pior tipo de resposta errada, porque parece certa.

**Toda resposta devolve `de_onde_veio`** (a tela que reproduz o número) e, quando
a pergunta tem mais de uma leitura possível, uma `observacao` dizendo qual foi
usada. Isso não é enfeite: número sem caminho de volta não dá para auditar, e a
primeira resposta errada derruba a confiança em todas as outras.

Quando uma pergunta imprevista aparecer e for boa, ela entra neste arquivo e
vira função na sessão seguinte. É assim que a cobertura cresce e o caminho da
consulta inventada vai sendo usado cada vez menos.


## Admissão de colaborador (19/11/2026)

### ⚠️ As palavras ambíguas desta área

| Palavra | O que pode querer dizer |
|---|---|
| **"admissão"** | o PEDIDO "Admissão de Colaborador" (que cobre gente nova E readmissão) ou a ADMISSÃO da carteira (a data). O pedido de prestador virando CTPS é outro: "Admissão de Prestador" |
| **"matrícula"** | desde 19/11/2026, para quem entra, é o CPF. Quem já estava antes mantém a antiga — "a matrícula do fulano" pode ser um número antigo |
| **"data de entrada" / "quando começou"** | desde 25/11/2026 são DUAS datas: o **início** (o dia em que pisou na obra, informado pela obra) e a **admissão** (a da carteira, confirmada pelo DP — costuma ser dia 1º ou 16). Para a contabilidade vale a admissão; para os dias de diária, o intervalo entre as duas. Na dúvida, pergunte qual |
| **"cadastro completo"** | completo para o eSocial/SomaPay (a lista de `CAMPOS_DA_PESSOA`) ou para o DP concluir (`o_que_falta`)? São listas diferentes |

### Perguntas que o sistema responde

- **"Quem foi admitido este mês?"** / **"quantos eram readmissão?"** — os
  pedidos de admissão atendidos; o pedido guarda se foi readmissão.
- **"Quem está sem RG, emissão ou órgão no cadastro?"** — é o que o SomaPay
  recusa; consulta direta nas colunas.
- **"Quem entrou com matrícula diferente do CPF?"** — quem entrou antes de
  19/11/2026, ou quem o DP digitou outra.
- **"Quantos dias o fulano recebeu como diarista antes de ser fichado?"** —
  os dias de ponto entre a **data de início** e a **data de admissão** da
  ficha (desde 25/11/2026 as duas ficam guardadas). ⚠️ O cálculo que PAGA
  esses dias hoje é o da Análise de SPs, que lê a planilha "Registro de
  Colaboradores", não o ERP — se as duas fontes divergirem, vale a que pagou.
- **"Quem foi admitido com data diferente da que começou?"** — ficha de
  carteira com admissão ≠ início.
- **"Quais solicitações diversas foram à contabilidade?"** — desde 26/11/2026
  o atendimento guarda a escolha ("Encaminhar à contabilidade?") e o pedido à
  contabilidade nasce com o modelo "Solicitação diversa". ⚠️ É texto livre:
  "quantos reajustes de salário houve" não sai daqui com certeza — depende do
  que foi escrito.
- **"Quantos prestadores saíram a pedido este mês?"** — desde 26/11/2026 o
  desligamento de prestador diz como saiu ("A pedido do prestador", "Pela
  empresa", "Fim do serviço ou do contrato"). ⚠️ Os anteriores não têm a resposta.
- **"A obra já viu que recusei o pedido X?"** — desde 25/11/2026: o pedido
  guarda quando quem pediu tocou em "Entendi" no alerta do portal.
- **"Quais recusas a obra ainda não viu?"** — pedidos RECUSADA sem o evento de
  visto. ⚠️ "Viu" é "tocou em Entendi", não "corrigiu e pediu de novo".
- **"Os documentos da admissão do fulano chegaram?"** — sim desde 19/11/2026:
  ficam no cadastro dele, com a origem PORTAL e o número do pedido.

### Perguntas que o sistema AINDA NÃO responde

- **"Os documentos de admissões ANTERIORES a 19/11/2026 estão no sistema?"** —
  ⚠️ **Não estão.** O portal lia e não guardava. O que existe deles está no
  celular de quem mandou, ou no Pipefy.
- **"A leitura acertou?"** — o sistema guarda o que foi enviado no pedido, mas
  não separa o que veio da leitura do que foi digitado. Falta guardar a origem
  de cada campo.

## O que passa pela contabilidade: alteração, dependente, férias (20/11/2026)

### ⚠️ As palavras ambíguas desta área

| Palavra | O que pode querer dizer |
|---|---|
| **"atendida"** | o DP atendeu (o pedido pode estar **Em andamento**, esperando a contabilidade) ou o pedido terminou (situação Atendida). Para "o que falta", usar Em andamento |
| **"férias marcadas"** | o pedido de férias aberto, o aviso pedido à contabilidade, ou o retorno dela. São três momentos |
| **"dependente"** | dependente para salário-família/IR (vai à contabilidade) ou só para plano (não vai) |

### Perguntas que o sistema responde

- **"Quem tem férias pedidas para o mês que vem?"** — pedidos `FERIAS` pelo
  início das férias. Muda conforme quem pergunta (a obra vê só as dela).
- **"Quais pedidos estão esperando a contabilidade?"** — os Em andamento cujo
  próximo passo é "a contabilidade devolveu".
- **"A alteração de cargo do fulano já voltou da contabilidade?"** — o passo
  de retorno do pedido dele.
- **"Quem vai sair de férias sem aviso pedido?"** — é o alerta do agente (30
  dias antes do início).
- **"Algum registro de carteira está atrasado para o eSocial?"** — alerta do
  agente: início em até 2 dias sem pedido à contabilidade.
- **"Quais rescisões passaram do prazo de pagamento?"** — alerta do agente:
  mais de 10 dias da saída sem retorno.

### Perguntas que o sistema AINDA NÃO responde

- **"As férias do fulano foram pagas?"** — o processo termina no retorno da
  contabilidade; o pagamento não é um passo. Falta decidir se entra.
- **"Quantos dias de férias o fulano ainda tem?"** — o sistema não calcula o
  período aquisitivo. Falta o controle de períodos.

## A programação de férias e o cancelamento de desligamento (20/11/2026, tarde)

### ⚠️ As palavras ambíguas desta área

| Palavra | O que pode querer dizer |
|---|---|
| **"férias marcadas"** | programadas no sistema (aguardando a contabilidade) ou **confirmadas** por ela. A tela Férias mostra as duas, com a situação |
| **"data das férias"** | a que vale (confirmada) ou a pedida numa alteração ainda sem retorno. A que vale é a confirmada |
| **"cancelado"** (desligamento) | o pedido de desligamento cancelado (situação Cancelada, com o motivo) ou o cancelamento ainda pedido e não atendido (a saída continua gravada, segurada pela virada) |

### Perguntas que o sistema responde

- **"Quem está de férias agora?"** / **"quem sai de férias nas próximas duas
  semanas?"** — a programação (tela Férias; no portal, "Férias da equipe").
  Muda conforme quem pergunta: a obra vê só as dela.
- **"As férias do fulano foram confirmadas pela contabilidade?"** — a
  situação da linha.
- **"Tem alteração ou cancelamento de férias esperando a contabilidade?"** —
  linhas com mudança pendente.
- **"Quando o fulano volta?"** — o dia seguinte ao fim.
- **"Algum desligamento foi cancelado e a contabilidade ainda não
  confirmou?"** — pedidos de cancelamento Em andamento (o agente lista).
- **"Tem pessoa com saída vencida segurada por cancelamento?"** — pedido de
  cancelamento aberto com data de saída já passada.

### Perguntas que o sistema AINDA NÃO responde

- **"Quantos dias de férias o fulano ainda tem?"** — não há controle de
  período aquisitivo.
- **"As férias de antes do sistema?"** — só as pedidas a partir de
  20/11/2026 (ou alteradas depois disso) estão na programação.
- **"As férias já estão lançadas no ponto?"** — a programação e o ponto não
  conversam; o lançamento no ponto é à mão.

## O aviso assinado, a análise do agente e as férias vencendo (20/11/2026, noite)

### ⚠️ As palavras ambíguas desta área

| Palavra | O que pode querer dizer |
|---|---|
| **"aviso"** | o aviso PRÉVIO (do desligamento, que a pessoa assina) ou o aviso de FÉRIAS (da contabilidade) |
| **"assinado"** | assinado no celular com PIN (vale sozinho), no papel (vale depois que o DP olha) ou recusa com testemunhas |
| **"férias vencidas"** | período cujo prazo de gozo já passou (em dobro) ou período completo ainda não gozado (no prazo). O sistema chama o primeiro de "vencida" e o segundo de "em aberto" |
| **"cancelado"** | cancelado aqui (nada tinha ido à contabilidade) ou "em cancelamento" (esperando a ciência dela) |

### Perguntas que o sistema responde

- **"O aviso prévio do fulano já foi assinado?"** — o passo do desligamento e
  o documento TA-… no cadastro dele.
- **"Quais documentos estão na obra esperando assinatura?"** — muda conforme
  quem pergunta (a obra vê só os dela).
- **"Quem tem férias vencendo nos próximos 3 meses?"** / **"quem já está com
  férias vencidas?"** — tela Férias › Períodos (depende do "quitadas até"
  informado).
- **"De quem o sistema não sabe as férias?"** — "sem informação".
- **"Quem termina a experiência nos próximos 10 dias?"** — alerta do agente.
- **"Tem pedido corrigido ou cancelado que a contabilidade ainda não
  confirmou?"** — alerta do agente / passos do pedido.
- **"Esta demissão cai na data-base?"** — a análise do pedido (precisa do mês
  da data-base na convenção).

### Perguntas que o sistema AINDA NÃO responde

- **"Quanto vai custar esta rescisão?"** — o cálculo é da contabilidade; a
  análise só confere datas e regras.
- **"Quem está grávida / é da CIPA?"** — o sistema não sabe; a análise lembra.
- **"O salário-família ainda cabe no salário dele?"** — falta o teto do ano.
- **"O fulano já assinou o aviso de férias?"** — o último passo do pedido de
  férias (desde 20/11/2026, noite); o pedido só fecha com ele.

## A obra atual e o fim da experiência (20/11/2026, noite)

| Palavra | O que pode querer dizer |
|---|---|
| **"a obra do fulano"** | a obra de CADASTRO (o DP muda) ou a obra ATUAL (onde ele mais bateu ponto nos últimos 15 dias). Para custo e rateio, hoje vale a de cadastro |

- **"Quem está trabalhando numa obra diferente da do cadastro?"** — alerta do
  agente (uma semana ou mais) e a ficha.
- **"Quem foi transferido este mês?"** — as mudanças de obra que o ponto
  mostrou (`colaborador_obra_mudancas`), desde 20/11/2026.
- **"De quem acaba a experiência nos próximos dias?"** — portal da obra e
  agente (10 dias). Muda conforme quem pergunta.

## O afastamento como solicitação (20/11/2026, noite)

- **"Quem está afastado e a contabilidade já confirmou?"** — as Comunicações de
  Afastamento atendidas; em andamento = esperando a contabilidade.
- **"Teve acidente de trabalho este mês? A CAT saiu?"** — afastamentos de
  natureza acidente e o pedido à contabilidade de cada um.
- **AINDA NÃO:** "quanto o INSS está pagando" e "quando as férias de quem
  ficou afastado reiniciam" — é a contabilidade (Fortes), por decisão dele.



## 3ae. O QUE ESPERA POR MIM, O ALMOXARIFADO E A PRONTIDÃO (24/11/2026)

- "O que está pendente comigo?" — `esperando.comigo`. ⚠ A RESPOSTA MUDA
  INTEIRA conforme quem pergunta: é por ação e por obra. Hoje cobre
  suprimentos e aval; pendência de DP ainda não entra — o assistente deve dizer.
- "O que veio do almoxarifado para a obra X e ainda não foi confirmado?" —
  `recebimento.do_almoxarifado`.
- "Quanto material a obra recebeu do estoque este mês?" — evento
  `RECEBIDO_DO_ALMOXARIFADO`. ⚠ É quantidade, não valor: **não há controle de
  estoque nem custo do material de almoxarifado** — o assistente não deve
  inventar valor.
- "O que falta para o suprimento rodar?" — `prontidao.conferir`.

## 3ad. MATERIAL PEDIDO QUE ESPERA O CADASTRO DO INSUMO (23/11/2026)

Sem pergunta escrita no assistente; responde-se pelo portal (Em andamento) e
por Suprimentos › Configurações.

- "Quais pedidos estão parados esperando cadastro de insumo?" —
  `suprimento_itens_esperando_insumo` sem `item_id` e sem recusa. ⚠ muda
  conforme quem pergunta (recorte por obra).
- "Há quanto tempo o material tal espera o cadastro?" — da criação da linha.
- "Que cadastro de insumo foi recusado, e por quê?" — `recusado_motivo`.
- ⚠ PALAVRA AMBÍGUA: "quanto a obra pediu de X" — o que espera cadastro AINDA
  NÃO É item do pedido, e não entra na soma do que foi solicitado. A resposta
  tem de dizer isso.

## 3ac. O OK DA ENGENHARIA NO PEDIDO DA OBRA (22/11/2026)

Sem pergunta escrita no assistente ainda; responde-se pela tela de Solicitações.

- "O que está esperando liberação da engenharia?" — itens com `liberacao =
  'PENDENTE'`. ⚠ muda conforme quem pergunta (recorte por obra).
- "Quem liberou a compra do material tal, e quando?" — `liberado_por`,
  `liberado_em` do item.
- "O que a engenharia não liberou este mês, e por quê?" — itens cancelados com
  o evento `LIBERACAO_RECUSADA`; o motivo está no evento e na observação.
- "Há quanto tempo o pedido da obra X espera o ok?" — da criação do item até
  hoje, enquanto pendente.
- **AINDA NÃO RESPONDE:** "a obra está comprando mais do que o contrato
  prevê?" Falta o quantitativo previsto de material por obra — adiado pelo
  dono para quando a parte de engenharia for trabalhada. O assistente deve
  dizer que não há previsto para comparar.

## 3ab. COMPRA POR FORA REGISTRADA E PREVISÃO DO QUE NEM FOI COTADO (21/11/2026)

Ainda **sem pergunta escrita no assistente**; hoje se responde pela tela
(Suprimentos › Painel e Suprimentos › Projeção de pagamentos).

- "Quanto a obra X comprou por fora do suprimento este mês?" — ⚠ muda conforme
  quem pergunta (escopo por obra). ⚠ "este mês": do lançamento, não da compra.
  Sai de `compras_fora_do_fluxo` + rateio do título.
- "Quais compras por fora ainda estão sem o material registrado?" — as linhas
  com `pedido_id` vazio. "E sem ciência?" — `autorizado_em` vazio.
- "O que o engenheiro comprou naquela nota?" — depois do registro tardio, os
  itens estão no pedido de regularização ligado ao título.
- "Quanto vou gastar com material nos próximos meses?" — ⚠ PALAVRA AMBÍGUA:
  "vou gastar" soma quatro certezas diferentes (comprado, a autorizar, em
  cotação, solicitado). A resposta tem de dizer cada parcela, nunca um número só.
- "Quanto vale o que a obra pediu e ainda não foi cotado?" — o grau
  SOLICITADO, pelo último preço conhecido.
- **AINDA NÃO RESPONDE:** o valor do que foi solicitado e **nunca foi comprado
  antes** (sem preço anterior). Falta: importar o histórico de preços da
  planilha, ou um preço de referência no cadastro do insumo. O assistente deve
  dizer quantos itens ficaram de fora — a Projeção já conta.
- "De qual pedido é a nota tal?" — `pedido_titulos`. Nota declarada como "não
  é de nenhum pedido" tem o evento `NOTA_DECLARADA_SEM_PEDIDO` no título.

## 3aa. O CICLO DA COMPRA: entrega, nota e pagamento cruzados (20/11/2026)

Nasceram com o painel **Acompanhar compras**, a **Projeção de pagamentos** e a
tela **Receber material**. As respostas saem de `core/suprimentos/acompanhamento.py`
e `core/suprimentos/projecao.py` — ainda **sem pergunta escrita no assistente**;
hoje se responde pela tela.

| Como o dono perguntaria | De onde sai | Atenção |
|---|---|---|
| Quais pedidos estão com a entrega atrasada? | `acompanhamento.painel`, ciclo `ENTREGA_ATRASADA` | depende de o pedido ter previsão de entrega |
| O que chegou incompleto e está pendente com o fornecedor? | `painel` → `pendentes` | só conta pedido com ao menos um recebimento |
| Quanto de material já chegou e ainda não tem nota lançada? | `painel` → `destaques.recebido_sem_nota` | ⚠ "nota lançada" = nota VINCULADA ao pedido em Financeiro › Notas, não o número digitado no recebimento |
| Esse pedido já foi pago? | `painel` → `pagamento` | o caminho é pedido → nota vinculada → título com aquela nota; título lançado sem a nota não é enxergado |
| Quais pedidos já fecharam o ciclo? | ciclo `FECHADO` | fechado = entregue inteiro + nota + pago |
| Quanto as compras vão custar em dezembro? | `projecao.projetar` → `meses` | ⚠ palavra ambígua: **"vão custar"** tem três graus (comprado, a autorizar, em cotação) — dizer qual; e NÃO inclui o que já virou título |
| O que já deveria ter virado conta a pagar e não virou? | `projetar` → `vencido_sem_conta` | parcela prevista com data vencida e sem título |
| O que tem para chegar na minha obra? | `recebimento.a_receber` | **muda conforme quem pergunta** (obras da pessoa) |

**Mudam conforme quem pergunta** (recorte por obra, `obras_de_registro_sem_autor`):
todas as desta seção.

**O que o sistema AINDA NÃO responde, e o que falta:**

- *"Quanto tempo leva entre pedir e receber?"* — as datas existem (solicitação,
  pedido, recebimento); falta a soma escrita.
- *"O fornecedor X costuma entregar incompleto?"* — o dado nasce agora com os
  recebimentos parciais; `desempenho.py` ainda não o lê.
- *"Esta nota confere com o pedido item a item?"* — o cruzamento é por valor
  total; não há conferência item a item da nota.
- *"Quanto está previsto para pagar no total (compras + o resto)?"* — a
  projeção de compras e o contas a pagar são telas separadas; falta a visão
  somada no Financeiro.

**Acrescentadas em 20/11/2026 (2ª rodada), com o Painel de suprimentos**
(`acompanhamento.planejamento`):

| Como o dono perguntaria | De onde sai | Atenção |
|---|---|---|
| O que já deveria ter chegado e não chegou? | prazo `ATRASADO` | ⚠ **"atrasado"** tem dois sentidos: a data que a OBRA pediu passou (`ATRASADO`) ou a data que o FORNECEDOR prometeu passou (`FORNECEDOR`). Dizer qual |
| O que é prioridade alta e está em risco? | filtro prioridade + prazo | "em risco" = faltam 7 dias ou menos e sem pedido autorizado |
| O que vai chegar depois do que a obra precisa? | prazo `VAI_ATRASAR` | compara a data do pedido de compra com a da solicitação |
| O que ainda está sem cotação? | etapa `SEM_COTACAO` | muda conforme quem pergunta (obras da pessoa) |

**Ainda NÃO responde:** *"vai dar tempo de comprar isto?"* — falta o prazo de
entrega típico por tipo de insumo, que o sistema não tem.

**Acrescentadas em 20/11/2026 (3ª rodada):**

| Como o dono perguntaria | De onde sai | Atenção |
|---|---|---|
| Esse pedido já tem conta a pagar lançada? Qual? | `acompanhamento.painel` → `pagamento.titulos` | agora enxerga o título lançado a partir do recebimento (`pedido_titulos`), além do que veio pela nota vinculada |
| Quanto falta lançar deste pedido? | `lancamento.preparar` → `valor` | é o valor do que CHEGOU e ainda não virou conta — não o saldo do pedido |
| De qual pedido de compra é esta conta a pagar? | `pedido_titulos` | só para título lançado pelo caminho do recebimento |
| O que tem para chegar na minha obra? E o que ainda está em cotação? | `recebimento.a_receber` + `acompanhamento.planejamento` | muda conforme quem pergunta |
| Para quem a cobrança da cotação foi mandada, e por qual canal? | retorno de `cobranca.cobrar` (`canais`) | ⚠ o WhatsApp NÃO fica registrado em `envios_email`; só o e-mail guarda o texto |

**Ainda NÃO responde:** *"quais propostas chegaram e ninguém leu?"* — o sistema
não lê a caixa de e-mail; a proposta só existe para ele depois de jogada no mapa.

**Acrescentadas em 21/11/2026:**

| Como o dono perguntaria | De onde sai | Atenção |
|---|---|---|
| Quanto a gente economizou cotando? | `relatorios.gerar("ECONOMIA")` | ⚠ **"economia"** = contra a MÉDIA do mapa (há também contra o maior preço). Só itens; sem frete |
| Esse material subiu de preço? | `relatorios.gerar("HISTORICO")` | compara o mesmo INSUMO, sem olhar especificação nem inflação |
| Qual fornecedor mais atrasa? Quem entrega incompleto? | `relatorios.gerar("FORNECEDOR")` | o atraso é medido pelo recebimento que a OBRA registra |
| Quantos dias leva do pedido da obra até chegar? | `relatorios.gerar("CICLO")` | só o que já chegou por inteiro |
| Tem compra feita sem pedido esperando autorização? | `fora_do_fluxo.listar` | só existe com a regra ligada |
| Quem autorizou essa compra por fora, e por quê? | `compras_fora_do_fluxo` + evento `COMPRA_FORA_DO_FLUXO_AUTORIZADA` | |
| Por que esse recebimento não teve conta lançada? | `recebimentos.observacoes` ("SEM LANÇAMENTO NO RECEBIMENTO: …") | |

**Ainda NÃO responde:** *"a obra gastou mais do que o previsto em material?"* —
não há orçamento de material por obra no ERP.

## Atendimento do desligamento: datas e faltas sugeridas (23/11/2026)

- Quantas faltas a pessoa tem desde o último fechamento do ponto? *(conta do
  dia seguinte ao corte; "falta" = dia inteiro sem justificativa — horas a
  menos são outra pergunta)*
- Qual o último dia e a data de saída de quem recebe aviso hoje? *(depende da
  forma: trabalhado, indenizado, pedido de demissão, fim de experiência)*
- Quantos dias de aviso essa pessoa tem? *(30 + 3 por ano completo, até 90 —
  só quando a empresa dispensa; no pedido de demissão, sempre 30)*
- A data que o DP gravou bate com a conta? *(a análise do pedido aponta a
  diferença)*
- **Ainda não sabe:** se o contrato de experiência tem cláusula de rescisão
  antecipada (art. 481) — o sistema não guarda isso.

## Convenções e quem está nelas (23/11/2026)

- Quantas pessoas estão em cada convenção? *(ativas = não desligadas;
  afastado conta)* — **muda conforme quem pergunta**: precisa de
  `editar_colaboradores`.
- Tem convenção cadastrada sem ninguém?
- Quais convenções estão sem mês da data-base? *(sem ele, o alerta de demitir
  nos 30 dias antes não funciona)*
- Quantos cargos de cada convenção estão sem piso?
- **Ainda não sabe:** a vigência da convenção (início e fim do acordo) — só o
  mês da data-base é guardado.

## Pedido de demissão (24/11/2026)

- Quantos pedidos de demissão foram com saída imediata e quantos cumpriram o
  aviso? *(campo `cumpre_aviso` do pedido: 0 = imediato, 1 = trabalha)*
- Quais pedidos de demissão vieram com a carta do colaborador e quais foram
  assinados pelo portal? *(documento PAPEL "carta anexada pela obra" × assinado
  na tela)*


## Financeiro no portal e os subtipos de pagamento (27/11/2026)

Os subtipos, as formas e os campos de cada um estão em `PLEITOS_FINANCEIRO.md`
(gerado de `core/titulos/pleitos.py`). O subtipo não fica gravado à parte: ele
se lê pelo **tipo interno** do título (T1 nota de material, T2 nota de
serviço, T3 frete, T6 pessoa física, T8 guia, T9 conta de consumo, T14 sem
nota…), que é 1 para 1.

- Quantos pedidos de pagamento a obra X abriu este mês, e de que tipo? *("este
  mês" = mês do pedido, `criado_em`, não o vencimento)* — **muda conforme quem
  pergunta**: quem é da obra vê só o que ele mesmo pediu.
- Quanto em despesa **sem nota** (exceção) cada obra lançou no mês, e com que
  justificativa? *(tipo T14; é o que custa até 34% a mais em imposto)*
- Quais pedidos estão **parados** e por quê? *(status BLOQUEADO + a crítica
  que bloqueou na última análise; o mais comum é conta do credor sem
  homologar)*
- Quais pedidos a obra **cancelou**, quem cancelou e com que motivo?
- Quais pagamentos por **boleto** chegaram sem o boleto anexado? *(antes de
  27/11/2026 a tela não exigia; depois, o envio recusa)*
- Quantas contas de credor foram **informadas pela obra** e esperam
  homologação? *(contas PENDENTE criadas pelo lançamento ou pelo portal)*
- Quantas prestações de fundo fixo de **adiantamento** e quantas de
  **reembolso** cada pessoa fez no trimestre, e de quanto?
- Que medições a obra registrou e ainda **esperam a autorização**? *(medição
  com status MEDIDA)* — e há quanto tempo?
- Que contratos de empreita a obra cadastrou e ainda **esperam o aval**?
- Quantos pedidos de pagamento entraram pelo **portal** e quantos pela tela do
  ERP? *(campo `origem` do título: "PORTAL" para o portal, desde 27/11/2026;
  a prestação de fundo fixo, o contrato e a medição do portal usam as rotas do
  ERP e **não** marcam a porta)*

## O agente que trabalha sozinho, o diário e o número único (26/11/2026)

### ⚠️ As palavras ambíguas desta área

- **"o agente fez"** — só o que ele fez SOZINHO (diário `dp_agente_acoes`).
  Sugestão aprovada por gente (modo SUGERE) não é ação dele.
- **"revisado"** — alguém marcou ✔ ou ✘. Sem marca, a solicitação leva "🤖 agente".
- **"o número do pedido"** — para o e-mail novo é o da solicitação (SDP-…,
  com /2 no segundo e-mail); o CT é só chave interna. Pedido antigo (antes de
  26/11) e pedido sem solicitação mostram o CT.

### Perguntas que o sistema responde

- O que o agente fez sozinho esta semana? *(diário, por data)*
- Tem coisa feita pelo agente que ninguém conferiu? Quantas?
- Quais pedidos o agente concluiu sozinho? E em quais achou diferença?
- O agente já errou? O que a gente marcou como errado, e o que era para ter feito?
- Por que o agente não mandou sozinho o pedido do fulano? *(NAO_ENVIOU, com o motivo)*
- Quem pediu já foi avisado que o pedido foi resolvido? *(AVISOU; e o "Entendi" no portal)*
- A resposta da contabilidade com "[SDP-000123]" é de qual pedido?

### Perguntas que o sistema AINDA NÃO responde

- Quanto tempo o agente economizou? — falta medir o tempo do DP antes/depois.
- O agente está acertando mais com o tempo? — dá para contar ✔/✘ por mês, mas
  não há tela; e o agente não aprende sozinho (de propósito).

## Contratos de empreita assinados pelo sistema (27/11/2026)

- Quais contratos estão **esperando assinatura**, de quem, e há quantos dias o
  link foi enviado? *(contrato AGUARDANDO_ASSINATURA + `contrato_assinaturas`)*
  — **muda conforme quem pergunta**: quem é da obra vê só as obras dele.
- O empreiteiro **abriu o link** e não assinou? *(`aberto_em` preenchido,
  `assinado_em` vazio)*
- Quem assinou pela empresa este contrato, quando, e por qual canal veio o
  código? *(o registro no PDF final e em `contrato_assinaturas`)*
- Que contratos têm **multa por atraso**, ou equipamento emprestado? *(as
  escolhas do documento, `contrato_documentos.escolhas`)*
- Quanto falta medir de cada serviço do contrato X? *(saldo por item)*
- Que medições têm foto de cada serviço medido, e quais não têm?
- **Ainda não sabe:** quem PODE assinar por cada empresa — não há essa lista;
  qualquer colaborador ativo pode ser escolhido.

## Mandar documentos para a obra (30/11/2026)

### Perguntas que o sistema responde

- O que o DP mandou para a obra assinar no pedido X? Quais arquivos? *(dentro da SDP)*
- A obra já devolveu? Está atrasada? Quantas vezes foi cobrada?
- Quem recebeu o aviso de que tinha documento para assinar? *(quem pediu, se tem telefone)*
- ⚠️ muda conforme quem pergunta: a obra só vê as pendências das obras que alcança.

### Perguntas que o sistema AINDA NÃO responde

- A obra abriu/baixou o arquivo? — não se registra o download.

## Fechamento do ponto: parcial, automático e liberação (01/12/2026)

- Até que dia o ponto está fechado? O mês X está fechado? Quem fechou?
- O fechamento automático está ligado? Em que dia?
- Quem liberou o ponto fechado, quando e para quê? *(histórico do fechamento)*
- ⚠️ "fechado" tem três sentidos: o mês fechado à mão, o fechado sozinho no dia
  N e o fechamento parcial até uma data — responder dizendo qual.

## ID Fortes (01/12/2026)

- Qual o código no Fortes de fulano? Quem está sem código?
- O agente gravou ou trocou o código de alguém? De quanto para quanto? *(diário)*
- Por que fulano aparece na folha como "fora do cadastro"? — sem ID Fortes no
  ERP nem na planilha, ou o código da folha é outro.

## Quem assina o diário: os dois lados com os mesmos campos (08/12/2026)

Pedido dele: *"não tem sentido tratar o mesmo assunto com campos diferentes
(…) Precisa ter Profissional, Título, Conselho (CREA/CAU/RNP) - Registro."*
São quatro campos por lado — contratada e fiscalização — e eles passaram a
existir separados no banco (antes a contratada tinha um campo de texto só).

### Perguntas que o sistema responde

- Quem assina o diário da obra X, pela contratada e pela fiscalização?
- Quais obras estão **sem o profissional da contratada** cadastrado? E sem o
  título ou o registro? *(é o que faz a folha sair com a linha em branco)*
- Quais obras estão **sem o fiscal do contrato**? ⚠️ **falta de fiscal é
  AVISO, não impedimento** — pode ser que o órgão ainda não tenha designado
  ninguém, ou que a folha vá justamente para ele carimbar.
- Quem mudou quem assina a obra X, quando? *(fica em eventos, ação
  `assinaturas_do_diario`)*
- Quantas obras usam CREA, quantas CAU e quantas RNP?
- Quais obras têm a **4ª linha do carimbo** preenchida, e com o quê? *(é
  livre: pode ser a empresa, o órgão, a unidade ou outra coisa)*

### ⚠️ Palavras que mudam a resposta

| Palavra | O que pode significar |
|---|---|
| **"responsável técnico"** | o profissional da CONTRATADA (nosso). O do contratante é o **fiscal** — a mesma pessoa nunca é os dois |
| **"registro"** | o número no conselho (CREA/CAU) ou o RNP, que é o nacional. Desde 08/12/2026 a pessoa escolhe UM: o conselho diz qual |
| **"ART"** | é da OBRA, não da pessoa — e **não sai mais no carimbo da assinatura** desde 08/12/2026. Continua no cadastro da obra |
| **"está faltando assinatura"** | faltar o CADASTRO de quem assina (o sistema sabe) × faltar a assinatura de próprio punho no papel (o sistema não sabe) |

### Perguntas que o sistema AINDA NÃO responde

- Se o registro informado existe mesmo no CREA ou no CAU — não há consulta aos
  conselhos; o que se digita é o que sai no papel.
- Se quem assinou o papel é a mesma pessoa cadastrada — a folha é assinada à
  mão, fora do sistema.


## Quem escreveu na observação da fiscalização (08/12/2026)

### Perguntas que o sistema responde

- Quais diários têm observação da fiscalização, e de quem?
- **Quem apagou uma observação da fiscalização, quando, e o que estava
  escrito?** *(fica na trilha, evento `APAGADA_OBS_FISCALIZACAO`, com o texto
  inteiro)*
- Quem pode escrever no lugar da fiscalização hoje? *(só o ADMIN, mais quem
  tiver a marcação pessoa a pessoa)*

### ⚠️ Palavras que mudam a resposta

| Palavra | O que pode significar |
|---|---|
| **"a fiscalização registrou"** | escreveu pelo LINK (o caminho normal) × alguém de dentro escreveu pela tela do ERP. O nome em "registrado por" diz qual |
| **"apagar o diário"** | apagar a OBSERVAÇÃO DA FISCALIZAÇÃO de um dia (existe, é do admin, fica na trilha) × apagar o diário inteiro (**não existe**) |

### Perguntas que o sistema AINDA NÃO responde

- Se quem escreveu pelo link é mesmo a pessoa para quem o link foi feito — o
  link é nominal, mas quem o abre não se identifica de novo.


## Aditivos: execução, vigência e o que foi apagado (08/12/2026)

### ⚠️ Palavras que mudam a resposta — e esta é das importantes

| Palavra | O que pode significar |
|---|---|
| **"prazo da obra"** | **execução** (`data_termino`, até quando se trabalha — é o que o DIÁRIO conta) × **vigência** (`vigencia_fim`, até quando o contrato vale). Um aditivo pode mexer numa, na outra ou nas duas |
| **"dias aditivados"** | dias de EXECUÇÃO × dias de VIGÊNCIA. São dois números diferentes desde a migração 140 |
| **"valor do contrato"** | o ORIGINAL × o VIGENTE (original + aditivos). O vigente é somado na hora |

### Perguntas que o sistema responde

- Quantos dias de **execução** e quantos de **vigência** a obra X já aditivou?
- Quais obras tiveram aditivo de execução, e quanto o término andou?
- Qual o valor vigente da obra X, e quanto veio de aditivos?
- **Quem apagou um aditivo, quando, e o que ele dizia?** *(fica na trilha,
  evento `ADITIVO_APAGADO`, com número, tipo, valor, dias e observação)*
- Quais aditivos são de supressão (reduzem o contrato)?

### Perguntas que o sistema AINDA NÃO responde

- Se um aditivo gravado ANTES de 08/12/2026 era de execução ou de vigência —
  até essa data havia um campo só, e tudo caiu em vigência. Obra cujo término
  tenha ficado errado precisa de correção à mão no cadastro.

## Seguro de vida por projeto (09/12/2026)

- Quantas vidas vão para o seguro de **novembro** no projeto P-01? ⚠️ "novembro" é a **competência**
  (quem esteve contratado em algum dia do mês), não "quem está ativo hoje".
- Quem entra no seguro do mês passado da empresa X? *(muda conforme quem pergunta: só as obras que a
  pessoa alcança no Pessoal)*
- Quais obras estão sem projeto e por isso caem em "Sem projeto"?
- Fulano entra no seguro de novembro? Ele saiu em 11/11. *(⚠️ mudou em 10/12/2026: se o desligamento já foi feito no sistema — situação ou etapa Desligado — NÃO entra, regra dele; se só tem a data de saída e ainda não foi desligado, aparece com o alerta "já saiu", desmarcado)*
- Quem NÃO entra no seguro? *(desligados, cancelados e "Seguro de vida: Não"; afastados entram)*
- Qual a empresa de registro de cada vida do seguro?
- Quem está marcado para desativar (sumiu sem pedir desligamento)? Quantos estão no seguro deste mês?
- Quem mudou a etapa do Fulano em lote, quando e com que motivo? *(histórico de etapas: "Mudança em lote por …")*
- Quantas pessoas foram desligadas em lote, sem processo, e não têm data de saída? *(⚠️ desligado em lote não tem data de saída gravada)*
- Qual o total de vidas do mês, somando todos os projetos?
- Quem não bateu ponto em novembro e ainda está sem obra definida para o seguro?
- Em que obra o Fulano entra no seguro, e por quê? *(desde 10/12/2026: ponto do mês › última obra em que bateu › cadastro › definida à mão)*
- Quem não bateu ponto no mês e está no seguro pela última obra em que bateu? Até quando bateu?
- Quem definiu à mão a obra do seguro do Fulano, e quando?
- Quantas vidas foram mandadas à seguradora em novembro, e quem gerou o arquivo? *(o GERADO salvo, congelado)*
- Quem foi tirado do seguro de novembro na hora de gerar? *(os desmarcados do salvo)*
- Por que o Fulano aparece "sem ponto"? *(PJ/pró-labore, obra que não bate, última batida, nunca bateu)*
- Quantos afastados estão no seguro de novembro, e em que projeto? *(afastado tem seguro e não tem ponto — é o esperado)*
- Em que etapa do cadastro está cada vida do seguro?
- Quem está com "Seguro de vida: Não" no cadastro e por isso ficou fora?

### Perguntas que o sistema AINDA NÃO responde

- Quanto custa o seguro de cada projeto: o relatório não tem valor por vida (decisão dele, 09/12/2026).
- Por qual conta cada projeto paga o boleto: o projeto não guarda a conta (decisão dele, 09/12/2026).
- (resolvido em 10/12/2026: a seleção e cada geração ficam salvas — migração 143)

## Os alertas da fila de solicitações do DP (10/12/2026)

Respondidas por `core/dp_alertas.py` (cada pedido da fila traz `andamento`,
`alertas`, `gravidade` e `precisa_de_alguem`).

- "Quais pedidos do DP estão críticos agora?" — vermelho: prazo legal da
  rescisão vencido, e-mail à contabilidade que não saiu, contabilidade cobrada
  2x sem retorno (ou o agente parou de cobrar), retorno com divergência, SP
  cancelada, continuidade de prestador não confirmada, obra que não devolveu a
  rescisão assinada mesmo cobrada 2x, pedido esperando o DP há mais de 7 dias.
- "O que só anda se alguém do DP mexer?" — a marca ✋ (`precisa_de_alguem`).
  ⚠ "atrasado" ≠ "precisa de alguém": atraso que o agente está cobrando é âmbar
  sem ✋.
- "Quantos dias faltam para pagar a rescisão de Fulano?" — 10 dias corridos do
  ÚLTIMO DIA (ou da saída, sem ele). ⚠ No aviso indenizado a saída do cadastro
  é PROJETADA; a conta usa o último dia trabalhado.
- "Qual o próximo passo do desligamento de Fulano?" — `andamento.proximo`.
- ⚑ AINDA NÃO RESPONDE: "o e-mail chegou mesmo à contabilidade?" — o sistema
  sabe se o e-mail SAIU (falha no envio); e-mail que sai e volta do outro lado
  (endereço errado, caixa cheia) não é lido. Falta ler as devoluções na caixa.
- ⚑ Escopo: a fila já é recortada pela obra de quem pergunta; os contadores
  "Críticos" e "Precisam de alguém" contam só o que a pessoa enxerga.

## O aviso que voltou no lugar da rescisão (30/12/2026)

- A contabilidade já mandou a documentação rescisória de fulano? ⚠️ "mandou"
  = voltou a RESCISÃO; aviso prévio de volta não conta (evento AVISO_DEVOLVIDO).
- Quais desligamentos têm arquivo da contabilidade esperando o DP conferir?
  (pedido com `retorno_a_conferir`; o passo diz "abra o e-mail e confira")
- Quantos retornos a IA leu como aviso, e não como rescisão? (eventos
  AVISO_DEVOLVIDO no pedido; diário do agente)
- Já pedimos as faltas e a documentação de fulano? (passo das faltas; pedido
  antigo, sem marca, também entra na regra das duas etapas)

## O quadro das solicitações (24/12/2026)

- Quantos pedidos de desligamento estão parados esperando a contabilidade?
  (aba Desligamento, coluna "Esperando a contabilidade")
- O que está com a obra agora — assinatura de aviso, termo, documento?
- Quantos pedidos de admissão ninguém atendeu ainda? ⚠️ "atendeu" = saiu de
  ABERTA/EM_ANALISE; o que está em andamento já foi atendido.
- Em qual assunto o DP tem mais coisa acumulada? (o número de cada aba)
- O que fechou nos últimos 15 dias? ⚠️ o Quadro só mostra 15 dias de
  concluídas; para mais, a Lista com "Atendidas".
- Pergunta que o sistema **ainda não responde**: "quanto tempo o pedido ficou
  em cada coluna". A coluna é calculada na hora, não gravada — falta guardar o
  dia em que cada passo virou AGUARDANDO.

## O abandono de emprego (17/12/2026)

- "Quem está em processo de abandono?" — SDPs de desligamento com forma
  `ABANDONO` ainda abertas ou em andamento.
- "Já mandamos o segundo telegrama de Fulano?" — passo "2ª convocação pelos
  Correios": data, meio, rastreio e resultado ficam no passo.
- "Qual o código de rastreio do telegrama de Fulano?" — o `rastreio` da
  convocação. ⚠ Pode ser o número ou o e-mail usado, na digital.
- "Há quantos dias Fulano não aparece?" — hoje menos o "último dia em que
  trabalhou" do pedido. ⚠ "não aparece" é o que a OBRA informou, não o ponto.
- "Por que não consigo atender o abandono de Fulano?" — faltam as duas
  convocações pelos Correios (a digital pode ser dispensada com motivo).
- "Fulano respondeu à convocação?" — o resultado "A pessoa respondeu".
- Ainda NÃO responde: "o AR do telegrama já voltou?" (o sistema só sabe se o DP
  registrou); "qual convocação está com o prazo vencido?" (o prazo fica
  guardado, mas ninguém cruza ainda).

## O desligamento em duas etapas (10/12/2026)

- "A contabilidade já sabe do aviso de Fulano?" — o 1º e-mail (registro do
  aviso) saiu: passo "Desligamento comunicado à contabilidade".
- "Já mandamos as faltas de Fulano?" — passo "Faltas confirmadas e
  documentação rescisória pedida"; o número fica em `faltas_a_descontar`.
- "Até quando a contabilidade tem de devolver a rescisão de Fulano?" — a
  data limite: o último dia trabalhado (⚠ não a saída projetada do
  indenizado). Se já passou ao enviar, 2 dias úteis.
- "Quem precisa ter as faltas confirmadas esta semana?" — o passo das faltas
  aberto (`na_janela`), alerta ✋ na fila.
- ⚑ AINDA NÃO RESPONDE: faltas da última semana (depois do 2º e-mail) — não
  são levantadas de novo sozinhas.

## Cargos repetidos (10/12/2026)

- "Quais cargos parecem repetidos?" — `cargos_juntar.listar` (sugestões).
  ⚠ "parecido" é pelo NOME: "MESTRE DE OBRAS" e "MESTRE" caem juntos — a
  pessoa decide.
- "Quem estava no cargo X antes de juntar?" — a trilha `CARGOS_JUNTADOS`
  guarda os ids das pessoas movidas.

## A conta piloto sincronizada com o OMIE (12/12/2026)

- O ERP e o OMIE batem na conta piloto? Em que mês não batem, e por quanto?
  *(a conferência mês a mês; "bater" = entradas e saídas da conta nos dois)*
- Quais títulos do OMIE ainda não entraram no ERP, e por quê? *(pendências de
  tradução de categoria ou departamento)*
- Quanto foi gasto em tarifa bancária na conta piloto este mês? *("este mês" =
  data do movimento; movimentações tipo TARIFA da conta)*
- Quais títulos da conta piloto vieram sem anexo do Pipefy? *(título com
  `ref_pipefy` e nenhum anexo)*
- Quando foi a última sincronia, e o que ela trouxe? *(as rodadas)*
- Quantos títulos da sincronia estão esperando revisão de categoria? E de qual
  categoria do OMIE? *(fila "Revisar categoria")*
- Quais traduções foram confirmadas a partir de sugestão do ERP, e por quem?
  *(evento SUGESTOES_CONFIRMADAS; `veio_de_sugestao`)*
- Quanto tem de pagamento devolvido pendente? *(saldo da 9.1.04 — ⚠️ só faz
  sentido quando as duas pontas são lançadas; diferente de zero = devolução
  que não voltou)*
- Por que este título da sincronia caiu nesta conta? *(evento CATEGORIA_ESCOLHIDA:
  regra da descrição, histórico do credor ou IA, com o motivo)*
- Quantos títulos a IA classificou na sincronia, e quantos ficaram para revisar?
  *(eventos CATEGORIA_ESCOLHIDA com como=IA; fila "Revisar categoria")*
- Quanto do que estava previsto na conta X foi pago por OUTRA conta, e por qual?
  *(Sincronia › Diagnóstico, grupo 1; mostra se a outra conta existe no ERP)* — ⚠️ a resposta
  vem da cópia do OMIE, não do ERP: vale ANTES de gravar
- Na obra Y, quanto foi pago por esta conta e quanto por outras? *(Diagnóstico › Por obra;
  título rateado entra pela parte da obra)* — ⚠️ "por esta conta" depende da conta escolhida
- Quais títulos do OMIE estão pagos acima do valor, e por quais movimentos? *(Diagnóstico,
  grupo 3; já sem as linhas repetidas consolidada + banco)*
- Quais títulos desta conta estão sem obra no OMIE? *(Diagnóstico, grupo 4)*
- A obra Y está 100% no ERP, de todas as contas? *(Sincronia › "Obras que entram inteiras";
  pendentes da rodada com "pago pela conta … não ligada" dizem o que falta)* — ⚠️ só vale para
  obra incluída na lista; movimento sem título (tarifa, transferência) não tem obra no OMIE
- Quais contas do OMIE pagaram títulos desta sincronia e ainda não estão no ERP? *(tradução ›
  "Contas do OMIE…")*
- Quais títulos do OMIE estão sem centro de custo, e quem definiu a obra dos que estavam?
  *(Sincronia › "Sem centro de custo"; evento CENTRO_DE_CUSTO_DEFINIDO)*
- De qual obra é a tarifa / o rendimento X? *(movimentacoes.obra_id — obrigatório desde 13/12/2026
  para tarifa, rendimento e aporte em obra)* — ⚠️ transferência não tem obra, de propósito
- ❌ AINDA NÃO: "o que já está gravado no ERP sem centro de custo?" — não há lista pronta
- Quanto a conta X pagou para obras que não são dela, e quais SPs? *(Sincronia › diagnóstico, grupo 2
  "a compensar"; depende da lista "Obras desta conta")* — ⚠️ lista vazia = nada destacado
- Quais tarifas entraram embutidas em baixa do OMIE? *(movimentações TARIFA com descrição "Tarifa paga
  junto com SP…"; até R$ 50 por título)*
- A conta X do OMIE é qual conta no ERP? *(`contas_bancarias.codigo_omie`; evento CONTA_OMIE_LIGADA)*
- Quanto voltou de pagamento devolvido este mês, e de quais SPs? *(movimentações
  tipo PAGAMENTO_DEVOLVIDO; evento PAGAMENTO_DEVOLVIDO no título, com motivo)*
- Quanto do pagamento da SP X continua como custo depois da devolução?
  *(rateio do título fora da 9.1.04)*
- Quanto a BWS já aportou na obra em parceria Y? *(9.3.04 na conta da BWS
  com o centro de custo da obra; ⚠️ NÃO somar com a 9.3.07 da conta da obra —
  é o mesmo dinheiro, somar conta duas vezes)*
- Quanto o parceiro aportou na obra Y? *(9.3.02 — diferente da 9.3.07, que é
  o dinheiro da BWS)*
- Quanto a BWS recebeu de lucro de outras empresas/consórcios? *(1.5.01)*
- Quanto a obra X gastou de aluguel / água / combustível? *(⚠️ desde
  13/12/2026 é a MESMA conta da sede — a resposta tem de filtrar pelo CENTRO DE
  CUSTO do rateio, nunca pela conta. "Custo da obra" na DRE: aluguel, água,
  combustível e fundo fixo aparecem em "Despesas" (grupo 5), não em "Custos")*
- Qual o saldo da conta piloto segundo o ERP? *(saldo de abertura informado +
  entradas − saídas; **só vale a partir do dia informado** e só se o saldo de
  abertura tiver sido digitado)*
- **Ainda não sabe:** o saldo do banco de verdade em cada dia — o ERP só sabe o
  que o OMIE lançou e o saldo de abertura digitado. Para o saldo do banco,
  falta importar o extrato (OFX) na conciliação.

## A ponte do WhatsApp (13/12/2026)

- O WhatsApp da BWS está conectado agora? Desde quando? *(situação do número na
  ponte; "conectado" = a ponte está com a conexão aberta, não que o celular esteja ligado)*
- Quais números estão na ponte, e quais caíram? *(⚠ responde só a quem tem
  `configurar_mensagens`: o número pessoal do dono está ali)*
- Quantas mensagens chegaram pelo número X hoje? Qual foi a última? *("hoje" =
  hora da mensagem no WhatsApp, fuso de Fortaleza; só conta se a guarda estiver ligada)*
- As mensagens estão saindo pela ponte ou pelo Z-API? *(variável `ZAPI_BASE_URL`)*
- **Ainda não sabe:** o que foi CONVERSADO num grupo ou com uma pessoa, por
  assunto — a leitura das conversas é do conector dos chats, que não existe ainda.
  Nem se uma mensagem enviada foi LIDA (a ponte não guarda recibo de leitura).


- "Manda para o João da PRF que o processo saiu" — pelo conector do Claude (16/12/2026): busca o
  contato pelo nome, mostra a mensagem e envia depois do OK.
- "O que o João me respondeu?" — `ler_conversa`; ⚠️ só o que passou pela ponte desde que o número foi
  conectado. Conversa mais antiga: **não sei, falta histórico** (a ponte não importa o passado).
- "Quem falou comigo hoje?" — `conversas_recentes`.

## A conta de acerto com o parceiro (14/12/2026)

- "Quanto a BWS ainda deve ao Leonardo?" → a conta de acerto dele, "Falta devolver".
- "Quanto o parceiro pagou de contas da obra PE18?" → extrato da conta de acerto, por obra.
  ⚠️ Palavra ambígua: **"pagou"** — aqui é o que ELE pagou pela BWS, não o que a BWS pagou a ele.
- "Quanto já devolvemos ao parceiro, e quando?" → as transferências que entraram na conta de acerto.
- "Quais SPs foram pagas pelo parceiro?" → os pagamentos que saíram da conta de acerto.

### Perguntas que o sistema AINDA NÃO responde

- "Quanto o parceiro pagou pela antiga conta Distribuição do OMIE?" — a Distribuição não foi ligada
  ao ERP, por decisão do dono ("o que ficou para trás ficou"). A resposta está só no OMIE.


## Ponto: quem bate estando de atestado (15/12/2026)

- "Quem bateu o ponto estando de atestado este mês?" → os dias "Abonado" com o aviso "bateu em dia abonado" no
  espelho (alerta `BATIDA_EM_DIA_ABONADO`). ⚠️ **"de atestado"** aqui inclui afastamento, licença e férias aprovados;
  a declaração de comparecimento fica de fora (é de horas). ⚠️ Muda conforme quem pergunta (escopo por obra).
- "O responsável da obra e o DP foram avisados de que o João bateu de atestado?" → a fila de mensagens do ponto,
  tipo `ABONADO` (uma por atestado e por destinatário), e a tela Mensagens (tipo "Batida de quem está de atestado").
- "O atestado do João foi encerrado antes? Quem encerrou e por quê?" → as alterações do pedido, campo "período"
  ("de 07/12 a 15/12 para 07/12 a 08/12 (voltou em 09/12)"), com nome e motivo.
- "Em que dia a pessoa voltou a bater dentro do atestado?" → a primeira batida do período (aparece no próprio pedido).
- **Ainda não sabe:** se a pessoa tinha liberação do médico do trabalho — isso só aparece se o DP escreveu no motivo.
- "Esse afastamento que o sistema abriu sozinho é mesmo do INSS?" → a descrição do pedido traz a "COMPARAÇÃO DO
  CID": se os atestados somados são da mesma doença, de doenças diferentes ou se falta CID. ⚠️ **"mesma doença"** aqui
  é a mesma categoria do CID; lesão e causa externa (S, T, V–Y) contam como um acidente só. Quem decide é o DP.
- **Ainda não sabe:** se o acidente foi no trajeto ou em serviço (muda para acidente de trabalho) — só a pessoa diz.


## Ponto: a troca de escala programada (15/12/2026, a redução da jornada)

- "A troca para 42 horas já está ligada? Desde que dia?" → Ponto › Configuração › Escalas › Trocas de escala
  programadas: situação (ligada/desligada) e a data.
- "Quantas pessoas passaram para a escala nova? Quem ainda está na antiga?" → na troca: "N pessoa(s) na escala nova" e
  "N ainda na antiga (entraram depois)". ⚠️ **"estar na escala"** é na DATA da troca, não hoje.
- "Quem ficou de fora da troca, e por quê?" → "fora: …" — já tinham outra troca de escala marcada para o mesmo dia.
- "Qual era a escala do João em novembro e qual é a de agora?" → o histórico de escalas da pessoa (a troca programada
  aparece com a marca "TROCA PROGRAMADA nº N").
- **Ainda não sabe:** se a escala nova respeita o limite da lei — o sistema mostra as horas por semana de cada escala,
  mas não compara com as 42 h (40 h a partir de 16/12/2027) nem avisa.

## A saúde do sistema hora a hora (15/12/2026)

O ERP passou a medir o movimento **por hora** (tabela `saude_horas`, migração
150), a ler as **consultas mais pesadas do banco** (`pg_stat_statements`) e a
gerar um **relatório em texto** da tela de Saúde.

⚠️ **Palavra ambígua que decide a resposta: "lento".** Pode ser (a) tela que
demora a abrir, (b) hora do dia em que tudo demora, (c) consulta que gasta
tempo do banco espalhado em muitas chamadas, ou (d) pedido ESPERANDO por linha
livre com o banco, que é lentidão sem esforço nenhum da máquina. São quatro
medidas diferentes, e a resposta tem de dizer qual delas está respondendo.

⚠️ **"Hoje" aqui é o dia de Fortaleza**, não o do servidor — que roda em UTC,
três horas à frente. Pergunta sobre "a última hora" perto da meia-noite muda
de dia conforme o fuso que se usa.

### Responde hoje

- Que horas o sistema fica mais lento?
- Qual é a hora de mais movimento? É a mesma que a mais lenta?
- No pico, quantas conexões com o banco chegaram a ficar ocupadas ao mesmo tempo?
- O sistema está apertado de conexão, ou sobra linha?
- Quais telas gastaram mais tempo no total nos últimos 7 dias? E nos últimos 30?
- Qual é a tela mais lenta por abertura? (é outra pergunta: a mais lenta por
  abertura pode ser aberta uma vez por mês e não ser gargalo nenhum)
- Quantas aberturas de tela passaram de 1,5 segundo, e que fatia do total é isso?
- Quais consultas mais gastam tempo do banco?
- Tem alguma consulta rápida sendo chamada centenas de milhares de vezes?
- Quanto o banco está ocupando, e quais tabelas pesam mais?
- Quanta memória o serviço está usando, e qual foi o pico?
- Há quanto tempo esta versão está no ar, e qual é ela?
- O movimento está piorando com o tempo? (dia a dia, últimos 14 dias)
- Quais integrações estão ligadas e quais faltam?

### Muda conforme quem pergunta

- Nada aqui: a tela inteira exige `configurar` (ADMIN). Não há recorte por obra
  nem por autoria — é diagnóstico do sistema, não dado de negócio.

### Ainda NÃO responde, e o que falta

- **"Quanto tempo o sistema gasta ESPERANDO a IA, o Drive e a caixa de
  e-mail?"** A tela diz se essas integrações estão ligadas, não quanto cada
  chamada custa. Foi exatamente a causa da lentidão de 30/11/2026 (IA lendo
  documento 4,9 s; caixa de e-mail 39,7 s) e continua invisível na tela. Falta
  cronometrar cada chamada externa.
- **"Quanto tempo os pedidos passaram na FILA esperando linha de banco?"** Hoje
  se vê o pico de linhas ocupadas, que é indício, não a espera em si.
- **"Quais foram os 50 erros, e em que tela?"** A contagem por tela existe; a
  mensagem do erro não é guardada.
- **"Quantas vezes o serviço reiniciou hoje?"** Cada reinício custa 15 a 20
  segundos fora do ar, e não há contagem.
- **"Quem chamou esta consulta pesada?"** O banco mostra a consulta, não o
  trecho de código que a dispara.

## A legenda da foto corrigida depois de fechar (16/12/2026)

Corrigir a legenda de uma foto passou a ser possível **com o diário já
fechado** — e toda correção nessa situação fica registrada na trilha.

⚠️ **Palavra ambígua: "mudou o diário".** Pode ser (a) o relato, (b) uma foto
acrescentada, (c) uma legenda corrigida, ou (d) a observação da fiscalização.
São quatro coisas diferentes, e só a (c) e a (d) mexem em documento fechado.

### Responde hoje

- Quem corrigiu a legenda desta foto depois que o diário fechou?
- O que estava escrito antes da correção?
- Quantas legendas foram corrigidas depois do fechamento nesta obra?
- Algum diário fechado foi alterado neste mês? Quais e por quem?

### Ainda NÃO responde, e o que falta

- **"A legenda foi corrigida antes ou depois de a fiscalização assinar?"** A
  trilha guarda a hora da correção, mas a comparação com a assinatura ainda não
  é feita por ninguém.
- **"Esta folha impressa saiu com a legenda velha ou com a nova?"** Não há
  registro de quando cada folha foi impressa.

## O vigia configurado no ponto ao ser admitido (16/12/2026)

Ao atender a admissão de um vigia, o DP confirma escala, padrão de batidas e
ronda (vêm pré-marcados: 12x36 da noite, 2 batidas noturno, ronda sim), e isso
é gravado no ponto. Fica na trilha da ficha como "Ponto configurado (vigia)".

⚠️ **Palavra ambígua: "vigia".** O sistema reconhece pelo NOME do cargo (tem
"VIGIA" no nome). Porteiro, guarda ou "segurança" não entram — se a empresa
tiver esses cargos fazendo plantão 12x36, eles precisam ser tratados à parte.

### Responde hoje

- Este vigia entrou em qual escala no ponto, desde quando, e quem configurou?
- Ele faz ronda?
- Quais vigias admitidos este mês já entraram configurados?

### Ainda NÃO responde, e o que falta

- **"Quais vigias estão na escala errada?"** Vigia admitido ANTES de 16/12/2026
  não passou por isto. Precisa de um cruzamento cargo × escala no ponto, que
  ninguém faz hoje.


## Conferência da folha da contabilidade (Análise de SPs › folha › Faltas e horas, 31/12/2026)

- "A contabilidade lançou todas as faltas que mandamos?" — sim/não por pessoa, na conferência (exige a folha analítica
  importada; sem ela, **não sei**).
- "Quem ela lançou falta a mais / a menos?" — a aba Divergências. ⚠️ "falta do mês" inclui as meias faltas (meio dia
  cada, no evento 321); quem está no DESATIVAR leva 30 dias e não é erro.
- "As horas extras do mês passado entraram?" — eventos 157/144/162/143. ⚠️ "mês passado" = do dia 26 ao fim do mês
  anterior, não o mês do calendário.
- "Quem está na obra errada na folha?" — não é esta conferência: é a aba "Centros de custo" da mesma folha
  (11/11/2026).
- "Quando foi conferida, e por quem?" — fica guardado com a folha; conferir de novo substitui.
- "Quem mandamos e não está na folha?" — aba Fora da folha (desligado, outra folha ou código do Fortes errado — o
  sistema não sabe dizer qual dos três).
- **Ainda não responde:** se o valor em reais do desconto está certo (confere quantidade, não dinheiro); atestados e
  licenças (não viram evento conferível); o DSR descontado.

## O operador de IA do DP (Pessoal › Operador de IA, 31/12/2026)

- "Quem está ativo e não bate ponto há tempo?" — `situacao_do_pessoal` no balcão (último ponto e dias). **Não há
  número fixo de dias** (decisão do dono): quem julga é o operador, cruzando com afastamento, férias e e-mail.
- "Quais cadastros estão parados na mesma etapa, e desde quando?" — mesma consulta (etapa e `etapa_desde`).
- "Quem está lotado numa obra e bate ponto em outra?" — mesma consulta (obra do cadastro × obra do último ponto).
- "O que o operador de IA aprendeu / deixou em aberto?" — o caderno, na mesma tela (com data e quem gravou).
- "O que o operador alterou?" — pela auditoria, filtrando o usuário **Agente DP**. ⚠️ Só funciona se ele entrar
  com o usuário próprio.
- Ainda **não sei**: quanto tempo a contabilidade costuma levar para responder cada tipo de pedido — é o operador
  quem vai medir e anotar no caderno.


## Ponto: o afastamento e as férias do cadastro no espelho (31/12/2026)

- "Por que fulano ficou com falta nos dias em que estava afastado?" — até 31/12/2026 o ponto não lia o afastamento
  aberto em Pessoas: com a volta registrada, os dias viravam falta. Agora o dia SEM batida dentro do afastamento
  aparece como "Afastamento (INSS) — do cadastro". ⚠️ "afastado" = do início até a VÉSPERA da data da volta.
- "Fulano estava de férias nesses dias?" — as férias da programação do ERP (só as CONFIRMADAS pela contabilidade) e
  as da folha do Análise de SPs aparecem no espelho como "Férias — da programação" / "Férias — da folha".
- "Ele bateu ponto durante o afastamento?" — o dia com batida NÃO é justificado pelo cadastro: aparece com as horas
  trabalhadas. ⚠️ responde diferente de "estava afastado?" — o cadastro diz que sim, o ponto diz que trabalhou.
- **Ainda não responde:** o afastamento antigo (de antes de 18/11/2026) cuja data de início ficou estimada pela
  ADMISSÃO não justifica nada até o DP corrigir a data na volta — a pergunta sobre ele cai em "não sei, falta a
  data de início". O relatório "Faltas justificadas" lista só o que foi lançado NO PONTO; o que vem do cadastro
  aparece no espelho e no fechamento, não nesse relatório.

## A redução do aviso prévio no ponto (31/12/2026)

- "Quais rescisões foram com faltas a mais por causa dos 7 dias do aviso?" — `avisos_no_ponto` no balcão
  (`diverge_do_enviado`). ⚠️ Só compara com o número que foi gravado no pedido.
- "Esta pessoa teve 7 dias ou 2 horas?" — a opção do pedido; sem opção marcada, **7 dias presumidos** (alerta no
  espelho). A resposta certa está no aviso assinado.
- "Quais dias da redução não contaram como falta?" — a mesma consulta, e o espelho (declaração "Redução do aviso").
