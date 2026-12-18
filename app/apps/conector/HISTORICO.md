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
