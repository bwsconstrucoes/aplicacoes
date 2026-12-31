# HISTÓRICO — Conector (balcão de consulta para a IA)

Memória **desta área**. O chat é descartável; isto não.

---

## Onde o trabalho está

**NO AR E LIGADO desde 18/12/2026.** Publicado na `main` em 17/12 (suíte
inteira verde, RC=0, sem migração); no dia 18 o dono criou a `CONECTOR_SECRET`
no Render e adicionou o conector no Claude dele. Conectou. Falta só o uso com
pergunta de verdade — ver "Pendente agora".

---

## ⚑ PENDENTE AGORA

1. **Experimentar com pergunta de verdade** — uma guia de FGTS com CNO, uma
   pessoa pelo CPF — e dizer o que faltou. As descrições das ferramentas são
   o que faz o Claude escolher certo; é aí que o ajuste fino acontece. **Esta é
   a única pendência que sobrou**, e ela só anda com o dono usando.
2. **Decidir se as 20 perguntas do catálogo entram** (`core/perguntas/`): "o que
   tem a pagar hoje", "o que está vencido", "custo da obra". Ficaram de fora de
   propósito — elas calculam conforme QUEM pergunta (escopo por obra e por
   autoria) e o balcão não tem operador logado. Ligar exige decidir **como qual
   operador** o conector responde.

### ✔ Feito em 18/12/2026 (era pendência 1 e 2)

A `CONECTOR_SECRET` foi criada no Render e o conector foi adicionado no Claude
do dono. O endereço é `https://aplicacoes.bwsconstrucoes.com.br/conector/mcp`
— ⚠️ **sem `/erp` no meio**: o balcão é blueprint irmão do ERP, e com `/erp`
responde 404. Na tela do Claude: login por **"API key"**, chave crua, e
**"Authorization: Bearer"** em *Send as* — o Claude põe a palavra `Bearer`
sozinho, não se digita cabeçalho à mão.

⚑ **E dá para conferir isto de dentro do chat**: o host
`aplicacoes.bwsconstrucoes.com.br` foi liberado na rede do ambiente padrão da
nuvem em 18/12. Um POST sem chave em `/conector/mcp` tem de responder 401
`{"error": "não autorizado"}`; um endereço inventado responde 404. Foi assim que
se provou que o balcão subiu e que o `/erp` estava errado.

---

## 31/12/2026 — (chat do DP) `situacao_do_pessoal` e a busca pelo código que errava

- **Quarta ferramenta, `situacao_do_pessoal`**, para o operador de IA do DP (ver `erp/HISTORICO_PESSOAL.md`,
  31/12): todo ativo com etapa e desde quando, obra do cadastro, último ponto (obra e dias desde então).
  Paginada — o operador percorre até a última página. **Sem limiar**, por decisão do dono: o balcão dá o fato.
- **Defeito achado usando:** `pessoas_da_obra` com `CREPEFLORESTA1` respondia "achou mais de uma obra" e listava
  obras sem relação. O "1" do código virava busca por CNO contendo "1". Agora só se procura por dígitos com 6 ou
  mais (cara de CNO/CNPJ), e o código exato vem primeiro e decide sozinho.

## 18/12/2026 — o PRIMEIRO USO DE VERDADE, e o defeito que ele achou

Ligado o conector, ele apareceu **no próprio chat que o construiu** — então o
teste de verdade foi feito aqui, com dado de produção, em vez de ficar esperando.

**O que funcionou, com caso real:**

| Teste | Resultado |
|---|---|
| CNO digitado **sem pontuação nenhuma** (`900296719076`) | achou a obra certa — é o caso da guia de FGTS |
| pessoas de uma obra | 13 lotadas no cadastro × **17 que bateram ponto**; quatro bateram numa obra onde não estão lotadas |
| uma pessoa, pelo nome sem acento | **quatro obras em 60 dias: 33, 32, 3 e 3 dias** — rateio pronto |

⚑ **O número das batidas é o que sustenta o rateio, e a prova veio sozinha:**
pela última batida aquele encarregado seria 100% de uma obra só. Pelos dias, ele
é 48% / 46% / 4% / 4%.

### ⚠️ O DEFEITO: a lista vinha cortada em 50 e dizia `quantas: 50`, CALADA

Pedir a lista de obras devolvia 50 linhas sem nenhum aviso. A empresa tem mais
que isso — dava para ver porque a lista parava no "E" do alfabeto, e outra
consulta trouxe três obras ativas em "ESC" que não estavam nela.

**Por que isto é o pior defeito possível aqui:** quem perguntasse *"quantas obras
ativas temos?"* receberia **50**, com cara de resposta certa e sem jeito de
desconfiar. Número errado com cara de certo é pior que resposta nenhuma — é o
risco que o `CLAUDE.md` descreve para o assistente, e ele apareceu no balcão.

**O conserto:** cada consulta pede **uma linha A MAIS** que o teto. Se ela vier,
há mais, e a resposta sai com `aviso_de_corte`. A apresentação do balcão manda o
cliente repassar esse aviso e não usar a contagem como total. Vale para as três
ferramentas.

⚑ **E repare de onde veio:** não de teste, não de leitura de código. Veio de
**usar**. A suíte tinha 25 testes verdes sobre este mesmo arquivo.

### Pendente de decisão do dono

O teto de 50 por resposta continua. Dá para subir, ou fazer a listagem geral vir
enxuta (só código e nome) e aí cabem todas. Depende de como ele vai usar; não foi
mexido.

**Não testado ainda:** a busca por CPF (só por nome) e o `completo=true`, que traz
salário e dados bancários — não se puxou dado de salário de gente de verdade sem
necessidade.

---

## 18/12/2026 — a ligação com o Claude falhava, e eram DOIS defeitos no aperto de mão

**O sintoma:** o conector ficava configurado, mas toda tentativa voltava erro —
primeiro 502, depois "não consegui fazer a ligação". ⚑ **O erro NUNCA dizia que a
chave foi recusada**, e foi essa pista que levou ao lugar certo: o problema não
estava na tranca, estava no protocolo.

**Causa 1 — o número errado no aviso de "estou pronto" (esta é a que derrubava).**
O aperto de mão tem três passos: o cliente se apresenta (`initialize`), o balcão
responde, e o cliente manda `notifications/initialized`. O balcão respondia **204**
a esse aviso. A especificação manda **202 Accepted sem corpo**, e é um MUST —
cliente rigoroso trata outro número como recusa e desiste **logo depois da
apresentação**, que é exatamente onde a ligação morria.

⚠️ **E havia um TESTE verde conferindo o 204.** Ele provava a coisa errada. Só
apareceu quando se foi ler a especificação em vez de confiar no próprio código.
**Teste escrito pela mesma cabeça que escreveu o defeito não acha o defeito** —
protocolo de terceiro se confere na fonte dele.

**Causa 2 — a versão do protocolo era ECOADA às cegas.** O balcão devolvia
qualquer versão que o cliente pedisse, com a ideia de "nunca ficar para trás". É o
contrário: devolver uma versão é **PROMETER falar aquela versão**. Agora há
`VERSOES_ATENDIDAS`; fora da lista, devolve-se a que o balcão fala e o cliente
decide se segue. Versão nova entra depois de alguém ler o que mudou.

**Como se achou:** subindo o sistema aqui e refazendo o aperto de mão por HTTP com
os cabeçalhos que o Claude manda. O dublê de teste não pega isso.

### ⚑ TODA PUBLICAÇÃO DERRUBA O BALCÃO POR ~20 SEGUNDOS

E quem publica são os doze chats, não só este. No Render o serviço fica 15 a 20 s
sem responder enquanto sobe, e nessa janela o conector volta **502**. O serviço
também se renova sozinho a cada 5.000 acessos, com o mesmo efeito.

**Então: 502 no conector é para tentar de novo, não para investigar.** Só insistir
depois de um minuto é defeito. O primeiro 502 de 17/12 foi exatamente isto — a
publicação deste mesmo trabalho, na hora em que o dono testava.

⚑ **Dá para melhorar** (fazer o Render só tirar a versão velha depois que a nova
responde), mas é configuração do serviço, não código. Não foi mexido: é decisão
dele.

### Como conferir o balcão de dentro do chat

Com o host liberado na rede (ver `CONTEXTO.md` §9, 18/12/2026):

| O que bater | O que TEM de voltar |
|---|---|
| `POST /conector/mcp` sem chave | 401 `{"error": "não autorizado"}` |
| `POST /conector/mcp` com chave errada | 401 igual |
| `GET /` (raiz do serviço) | 200, e a lista de módulos **tem de citar `conector`** |
| `POST /erp/conector/mcp` | 404 — o endereço certo não leva `/erp` |

⚠️ **O que NÃO dá para saber de fora:** se a `CONECTOR_SECRET` está mesmo
configurada no Render. Chave ausente e chave errada dão a MESMA resposta (401),
de propósito. Para saber, é o painel do Render.

⚑ **A lista de módulos da raiz virou marcador de versão**: ela só cita `conector`
a partir de 18/12/2026, então ver `conector` ali prova que a versão nova subiu.
(Até 18/12 o conector não estava na lista — esquecimento de quem criou a área.)

---

## 17/12/2026 — o balcão nasceu

**Pedido dele**, depois de explicar como trabalhava com o Pipefy espelhado em
planilha: *"tem como criar uma espécie de conector que dê acesso a essas
informações? (…) me diz se isso é viável e se esse é o caminho de fazer."*

**O que ficou decidido na conversa:**

| Decisão | Motivo |
|---|---|
| conector, e **não** planilha espelho | espelho é o que o ERP está substituindo; cria segunda verdade e gasta cota do Google |
| **só leitura** | escolha dele. Lançar título pelo chat é outro risco — errado ali é dinheiro |
| obras e colaboradores primeiro | *"inicialmente somente isso"* |
| cadastro **completo**, com CPF | *"eu preciso de um acesso completo de informações"*. O que ele mais usa: **nome, CPF e a obra onde a pessoa está trabalhando** |
| a obra vem dos **dois** lados | *"tem a questão da obra que atualiza via ponto"* — e é a do ponto que serve para ratear |
| da obra, o que importa é **código e CNO** | a guia de FGTS traz o CNO, e a pergunta é de que obra ela é |

**Como a chave funciona:** `CONECTOR_SECRET`, no padrão `<MODULO>_SECRET` do
repositório. Sem ela o balcão não abre — não há modo sem senha nem para teste.
Comparação com `compare_digest`; erro responde 401 seco, sem dizer o que
faltou. A chave nunca entra em conversa nem no repositório.

**O que foi medido/verificado:** 23 testes (a porta, o protocolo e as
consultas com Postgres de verdade), o sistema sobe com 20 blueprints e as duas
rotas aparecem no mapa.

⚠️ **O que NÃO foi verificado:** o balcão nunca falou com o Claude de
verdade — só com o cliente de teste. A conferência do protocolo foi feita
contra a documentação pública, não contra o produto. **O primeiro teste real é
o dele**, ao adicionar o conector.

⚑ **A versão do protocolo é ecoada, não fixada.** A numeração do MCP é uma
data e muda do lado de lá; devolver a que o cliente pediu é o que mantém o
balcão funcionando quando ela avançar sem ninguém aqui saber.

---

## O que ficou de FORA, de propósito

- **As 20 perguntas do catálogo do ERP** (`core/perguntas/`): "o que tem a
  pagar hoje", "o que está vencido", "custo da obra". Elas já existem e já
  são testadas, mas calculam a resposta **conforme quem pergunta** (escopo por
  obra e por autoria), e o balcão não tem operador logado. Ligar isso exige
  decidir **como qual operador** o conector responde. É o próximo passo
  natural, e é decisão dele.
- **Escrever** (lançar título, criar rateio). Ele pediu só leitura por ora.
- **Registro de quem consultou o quê.** Hoje só o log do servidor. Se o
  conector passar da conta dele, isso vira necessidade.
- **Limite de chamadas.** Não há. Com uma conta só usando, não faz falta.
