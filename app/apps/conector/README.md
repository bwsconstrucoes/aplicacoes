# Conector do ERP — o balcão de consulta para a IA

**O que é:** um endereço no ERP que o Claude (ou outro assistente que fale o
mesmo protocolo) consulta para responder perguntas sobre **obras** e
**colaboradores**. Só leitura.

**Para que nasceu**, nas palavras do dono (17/12/2026):

> *"Comumente eu preciso disponibilizar informações, por exemplo, de cadastro
> de colaboradores (…) Como é que eu trabalhava? Com o Pipefy, e as
> informações eram espelhadas numa planilha. Aí eu dizia: consulte a planilha
> tal. (…) Só que não existe uma planilha, as informações estão na base de
> dados."*

E o para quê, que decidiu o formato das respostas:

> *"chegou aqui umas 10 guias para pagar (…) pega essa guia aqui de FGTS,
> olhar a CNO, de onde ela é, e já lança na obra correta."*
> *"pega esse relatório aqui, tem um funcionário aqui e gera um título
> financeiro para pagar isso aqui, rateia conforme as obras que esse pessoal
> está trabalhando."*

---

## ⚑ Por que NÃO é uma planilha espelho

Foi a primeira ideia, e seria andar para trás: espelho é a arquitetura que o
ERP está substituindo. Gasta cota do Google (dividida com todas as áreas),
fica velho entre uma gravação e outra e cria uma **segunda verdade** sobre o
mesmo dado — no dia em que as duas discordarem, ninguém sabe qual vale.

Aqui a pergunta chega e o ERP consulta o banco na hora. Sempre atual, sem
cópia, sem cota.

---

## As três ferramentas

| Ferramenta | Responde | Serve para |
|---|---|---|
| `consultar_obra` | código, nome, **CNO**, cliente, CNPJ do cliente, município, status, datas, centro de custo, código OMIE | descobrir de que obra é uma guia, uma nota ou um boleto |
| `consultar_colaborador` | nome, CPF, cargo, situação, admissão, **obra de cadastro** e **obras onde bateu ponto, com dias em cada** | achar a pessoa e saber onde ela trabalha de verdade |
| `pessoas_da_obra` | quem está lotado na obra **e** quem bateu ponto nela, com dias | ratear encargo entre obras |

### ⚠️ A obra tem DUAS respostas, e as duas saem juntas

- **obra de cadastro** (`colaboradores.obra_id`) — onde o DP lotou a pessoa;
- **obra do ponto** (`ponto.marcacoes.obra_id`) — onde ela bateu, de verdade.

As duas discordam com frequência, e é a segunda que serve para ratear.
Devolver só uma, sem dizer qual, seria número certo com rótulo errado.

O cadastro completo (documentos, endereço, filiação, **salário**, dados
bancários) só sai quando a pergunta pede `completo`. Resposta curta por
padrão não é economia: é não espalhar dado pessoal sem necessidade.

---

## Como ligar

1. **No Render**, criar a variável `CONECTOR_SECRET` com um texto longo e
   aleatório. Sem ela o balcão responde 401 a tudo — não existe modo sem
   senha.
2. **No Claude** (Configurações › Conectores › adicionar conector
   personalizado): o endereço é `https://<endereço-do-ERP>/conector/mcp`, e a
   chave vai no campo de cabeçalhos, como `Authorization: Bearer <a chave>`
   (o cabeçalho `X-Conector-Chave` também serve).

⚠️ **A chave é uma senha.** Quem tiver o endereço e a chave lê o cadastro
inteiro, CPF e endereço incluídos. Ela não entra em conversa, não entra no
repositório, e trocá-la é só mudar a variável no Render.

---

## O que este módulo NÃO faz

- **Não escreve.** Nenhuma ferramenta altera dado. Há teste varrendo o código
  atrás de `INSERT`, `UPDATE` e `DELETE` — e ele cai se alguém acrescentar.
- **Não responde as perguntas do catálogo do ERP** (`core/perguntas/`, as 20
  perguntas de pendência financeira e de suprimentos). Elas calculam a
  resposta **conforme quem pergunta** (escopo por obra e por autoria), e o
  balcão não tem operador logado. Ligar isso exige decidir *como qual
  operador* o conector responde — decisão do dono, ainda não tomada.
- **Não tem registro de quem consultou o quê.** Hoje só o log do servidor.

---

## Arquivos

| Arquivo | O que tem |
|---|---|
| `web.py` | o protocolo (MCP sobre HTTP, em JSON-RPC), a chave e a vitrine de ferramentas |
| `consultas.py` | as consultas de leitura — obras, colaboradores, quem está na obra |
| `tests/test_conector_mcp.py` | 23 testes: a porta, o protocolo e as consultas com banco de verdade |
