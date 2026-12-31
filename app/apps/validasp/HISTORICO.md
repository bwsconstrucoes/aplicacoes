# ValidaSP — decisões, estado e o que falta

Para uma sessão nova pegar o trabalho sem refazer a leitura. O `README.md` ao
lado explica **como** funciona; este explica **por quê** e **onde parou**.

## Pendente AGORA

1. ✔ Publicado em 17/10/2026 e a migração 084 aplicada (o log de 21/12 mostra
   "na fila (banco, …)"). A tela de 21/12 (Análise de SPs › Configurações) foi publicada em 21/12/2026, sem migração nova.
2. **Conferir com o dono se algo dependia do campo "Validação da SP" no
   Pipefy** (uma automação que muda o card de fase, um relatório, outro cenário
   do Make). O validasp parou de marcar esse campo; se alguma coisa lia ele, vai
   parar de andar.
3. **As SPs que já ficaram sem validação antes desta mudança não voltam
   sozinhas.** A fila só guarda o que chega a partir da publicação. As antigas
   estão (com sorte) na aba `FalhaProcessar` como "Validar" — ou em lugar
   nenhum, se o serviço reiniciou no meio. Precisam de uma conferência na mão
   ou de uma reentrada pela fila (não existe rota para isso ainda).

## 21/12/2026 (tarde) — SP que não está na SPsBD: desiste em 1 dia, não em 7

A tela recém-publicada mostrou ao dono **16 SPs** com "SP não encontrada na
SPsBD", entre 81 e 229 tentativas cada (3 ainda esperando, 13 já desistidas,
de 20/10 a 18/12). Perto de 2.460 validações no período, então ~0,6%.

**A causa provável, lida no código e NÃO confirmada na planilha** (esta
máquina não tem a credencial do Google): o `processarnovasp` não grava na
SPsBD a SP que o OMIE recusa como "Lançamento já cadastrado" (rota B, só roda
quando não é duplicidade), e também pode ter falhado a gravação depois das
retentativas. Essas SPs nunca vão chegar à planilha — tentar por 7 dias é
inútil, e cada tentativa relia a coluna A inteira da SPsBD (~60 mil células).
A busca da SP é a mesma do resto do sistema (coluna A, texto exato), então não
é formato. Para confirmar: abrir a ficha de uma delas no Análise de SPs — se
ela não existe lá, não está na SPsBD.

**Decisão (feita sem perguntar, para o dono ajustar se quiser):** erro "não
encontrada" desiste depois de **24 h** (`PRAZO_NAO_ENCONTRADA_H`), e anota na
FalhaProcessar como antes. Erro do Google continua com 7 dias. As 3 que
estavam esperando desistem na próxima volta do vigia.

**E a frequência (pedido do dono: "precisa diminuir"):** para "não
encontrada", as esperas passaram a 5 min, 30 min, 2 h, 6 h e 12 h
(`ESPERAS_NAO_ENCONTRADA_S`). Tentativas em 1,5 min, 6,5 min, 37 min, 2,6 h,
8,6 h, 20,6 h e 32,6 h, quando desiste: **7 tentativas**, contra ~29 com o
teto de 1 dia e ~200 antes. Erro do Google segue com a escada antiga.

**Ler só o fim da coluna A em vez dela inteira: avaliado e não feito.** A cota
do Google conta PEDIDOS, não células — ler 60 mil ou 5 mil é o mesmo pedido.
O ganho seria só de tempo e de tamanho da resposta, e a leitura parcial erra
se a aba tiver linhas vazias no fim. Não compensa o risco.

**Notado e não mexido:** o número de tentativas ficou ~20% acima do que as
esperas explicam (~1,2 por hora). Pode ser o vigia rodando nos dois processos
durante a renovação do serviço. Barato; ficou anotado.

## 21/12/2026 — a fila ganhou tela e limpeza

**Pedido do dono**, vendo no log do Render "SP 1493285992 na fila (banco,
pendência 2463)": *"como eu limpo essa fila? (…) eu quero limpar, já disse (…)
vou poder visualizar elas? numa tela, numa lista?"*

O "2463" era o número de ordem (a 2.463ª validação desde outubro), não o
tamanho da fila — mas as validações já gravadas ficavam guardadas para sempre
como "feita", e não havia tela nenhuma para ver o que esperava.

**O que mudou:**

- **Tela no Análise de SPs › Configurações › Ver a fila de validação**:
  contagem, a lista do que espera ou foi desistido (SP com link para a ficha,
  desde quando, tentativas, próxima tentativa, último motivo) e o **Limpar**.
  ⚠️ Primeiro saiu no ERP (Administração) e o dono corrigiu na hora: *"isso
  aqui não tem nada a ver com o ERP. isso é de analisesps."* A SP, a SPsBD e
  a validação são assunto do Análise de SPs; o ERP voltou como estava.
- **Limpar** pergunta o que apagar: "só as terminadas" (gravadas e
  desistidas — não perde nada) ou "TUDO", que apaga também as que esperam;
  essas ficam SEM o "Sim" para sempre, a menos que alguém valide de novo.
  Fila vazia, a numeração volta a 1.
- **Faxina automática**: uma vez por hora o vigia apaga as já gravadas. A
  linha do log continua (é o registro de cada validação entrando).
- Rota `/api/validasp/fila/limpar` (com o secret) faz o mesmo de fora.

**Testado:** testes da fila com banco de verdade, a tela aberta pelo Análise de
SPs nos testes e no navegador (lista, janela de confirmação, limpeza). **Não testado:**
com a fila real de produção.

## 17/10/2026 — a validação não se perde mais; o Pipefy saiu

**Pedido do dono:** *"eu não quero mais fazer nenhuma alteração no card do
Pipefy. Quero apenas marcar na planilha SPsBD o sim. (…) tem aparecido SPs que
não estão validadas (…) se a pessoa sabe que validou, precisamos garantir que a
validação aconteça."*

**O que estava errado** (lido no código, não visto em log):

- O "Sim" era gravado por uma tarefa solta na memória do serviço: 90 s de
  espera, uma tentativa, mais 90 s, outra. Se o Render reiniciasse nesse meio
  (publicação, renovação do `--max-requests`, queda), a tarefa sumia **sem
  deixar rastro em lugar nenhum** — e a página já tinha dito "Base de dados em
  atualização".
- Falhando as duas, ela escrevia na `FalhaProcessar` — que mora no **mesmo
  Google** que acabara de falhar. Google fora = as duas escritas caem juntas.
- A gravação nunca era conferida: `update_cell` sem erro era tratado como feito.

**O que mudou:**

- A validação entra numa **fila no banco** (Postgres do ERP, schema `validasp`)
  **antes** de qualquer mensagem sair. O banco não depende do Google.
- Um **vigia** dentro do serviço insiste até gravar, e só dá por feito depois de
  **ler a célula de volta**. Reinício não perde nada: a fila está no banco e o
  vigia liga de novo na subida.
- Banco fora: a fila vai para um arquivo do serviço e passa para o banco quando
  ele voltar. É a segunda linha de defesa (uma publicação apaga o disco).
- Desiste só depois de 7 dias sem achar a SP na SPsBD — aí escreve na
  `FalhaProcessar`, como antes.
- **Saiu:** a marcação no Pipefy e a mensagem de "erro no Pipefy" que ia por
  WhatsApp quando ela falhava. O resto (link de anuência, mensagens ao
  responsável, requerente e anuente) ficou igual.

**Por que no banco e não numa aba da planilha, como a fila da BaixaBradesco:**
a `BaixaBradescoFila` é uma aba do Google — quando o Google cai, a fila cai
junto. Aqui o problema É o Google falhar, então a fila tem de morar fora dele.
O padrão seguido é o das filas do ponto e da mensageria (tabela no banco do ERP,
migração pelo botão, código que responde "ainda não existe" sem estourar).

**Por que um vigia dentro do serviço e não o cron-job.org** (que a BaixaBradesco
usa): o cron é um sistema de terceiro que o dono teria de configurar; o vigia
não precisa de nada. A rota `/fila/processar` existe para quem quiser acionar
de fora mesmo assim.

**Testado:** 14 testes novos (10 sem banco, 4 com Postgres de verdade, migração
084 aplicada pelo mesmo caminho da produção) e a suíte inteira verde. **Não
testado:** contra a planilha real e o Make real — os testes usam uma planilha
dublada.

## O que ficou de fora

- Reentrada em massa das SPs antigas que ficaram sem validação (ver Pendente 3).
- Aviso ativo (Telegram/WhatsApp) quando uma SP passa muito tempo pendente ou é
  desistida. Hoje só o log e a rota `/fila` dizem.
- Os envios de Z-API próprios do validasp continuam fora do notificador
  (decisão já registrada em `mensageria/HISTORICO.md`).
