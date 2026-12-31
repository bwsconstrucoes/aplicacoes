# O carteiro da ponte do WhatsApp — contrato com o Apps Script

Escrito em 16/12/2026 para o app de gestão de obra em Google Apps Script.
Decisão do dono: **"a lógica toda fica no Apps Script; aqui só entra um
carteiro"** — e quem define o contrato é a ponte. Este arquivo É o contrato:
o Apps Script segue o que está aqui.

## Como funciona

1. Na tela **ERP › Mensagens › Números do WhatsApp**, no número conectado,
   "grupos com Apps Script" › **Ligar um grupo**: escolhe-se o grupo e cola-se o
   endereço do Apps Script (a implantação do app da web, terminando em `/exec`).
   A ponte gera um **token** e o mostra ali.
2. Toda mensagem nova nesse grupo que for **comprovante** (PDF, JPG, PNG ou
   WEBP) ou **texto** vira um `POST` ao endereço.
   - Inclui o que o próprio dono do número mandar do celular (`deMim: true`).
   - **Não** inclui o que a própria ponte postou (as respostas do Apps Script).
   - Áudio, vídeo, figurinha e documento que não seja PDF/imagem não vão.
3. O Apps Script responde JSON com as mensagens a postar; a ponte posta cada
   uma no grupo, na ordem. A primeira sai como resposta citando a original
   (dá para desligar na tela).

Mensagens do **mesmo grupo** são entregues **uma de cada vez, na ordem** em
que chegaram: o "OK" nunca chega antes do comprovante a que ele responde.

## O que a ponte manda (POST, `Content-Type: application/json`)

| Campo | Tipo | O que é |
|---|---|---|
| `versao` | número | `1`. Muda se o contrato mudar. |
| `token` | texto | O token da tela. **Confira e recuse se for diferente.** |
| `tipo` | texto | `"comprovante"`, `"texto"` ou `"teste"` (botão "testar" da tela) |
| `msgId` | texto | Identificador da mensagem no WhatsApp. **Único — use para não processar duas vezes.** |
| `grupo` | texto | O grupo, ex.: `"120363012345678901-group"` |
| `grupoNome` | texto | O nome do grupo quando foi ligado |
| `remetenteJid` | texto | Quem mandou: o telefone (`"5585999990000"`) ou, quando o WhatsApp esconde o número, um código terminado em `@lid` |
| `remetenteNome` | texto | O nome que a pessoa usa no WhatsApp (pode vir vazio) |
| `deMim` | sim/não | `true` quando foi o dono do número que mandou |
| `momento` | texto | Data e hora em ISO 8601 com fuso, ex.: `"2026-12-16T15:00:00+00:00"` |
| `texto` | texto | O texto da mensagem; num comprovante, a legenda (pode vir vazia) |
| `arquivoB64` | texto | **Só em comprovante:** o arquivo inteiro em base64 |
| `mime` | texto | **Só em comprovante:** `application/pdf`, `image/jpeg`, `image/png` ou `image/webp` |
| `nomeArquivo` | texto | **Só em comprovante:** o nome do arquivo (imagem sem nome ganha `<msgId>.jpg`) |

Teto do arquivo: 20 MB (acima disso não é mandado e a tela registra).

## O que o Apps Script responde

Sempre **HTTP 200** com JSON (`ContentService` com `MimeType.JSON`):

```json
{ "mensagens": ["Comprovante de R$ 1.234,56 para Fulano. Confirma? 1 = sim, 2 = não"] }
```

- `mensagens`: lista de textos, postados um a um no grupo (no máximo 10).
  Aceita `*negrito*` e `_itálico_` do WhatsApp. Lista vazia ou ausente = não
  posta nada (é o certo para mensagem que não interessa, como conversa solta).
- Token errado: responda `{"mensagens": []}` (ou erro 4xx). A ponte não posta nada.
- No `tipo: "teste"`, responda qualquer coisa curta, ex.:
  `{"mensagens": ["Apps Script OK"]}` — a tela mostra, **o grupo não recebe**.

## Tempo e nova tentativa

- A ponte espera até **60 segundos** pela resposta.
- Em erro **5xx** ou falha de rede, tenta **mais uma vez** depois de 3 s.
  **Por isso o Apps Script deve guardar os `msgId` já processados e ignorar o
  repetido** (a primeira tentativa pode ter sido processada e só a resposta
  ter se perdido). `CacheService` por algumas horas basta.
- Em erro 4xx não há nova tentativa.
- O resultado de cada envio aparece na tela ("ok, 1 resposta(s)", "o Apps
  Script respondeu 500"…), na coluna "Último envio".

## Implantação do Apps Script

- **Implantar › Nova implantação › App da Web**, executar como **você**,
  acesso **"Qualquer pessoa"** (a ponte não faz login no Google; quem protege
  é o token).
- O endereço muda a cada **nova** implantação; ao atualizar o código, prefira
  "Gerenciar implantações › editar › nova versão", que mantém o endereço.
- O Google responde ao POST com um redirecionamento para outro endereço; a
  ponte segue sozinha. Não é preciso fazer nada.

## Mensagens que o Apps Script queira mandar SEM ter recebido nada

Fora do vaivém acima (ex.: um lembrete às 18h), o Apps Script pode mandar
pela porta comum da ponte, no formato do Z-API, com a instância e a senha do
número (não o token do carteiro):

`POST https://<serviço>/ponte/instances/<instancia>/token/<senha>/send-text`
com `{"phone": "<grupo>", "message": "texto"}`.

Use com parcimônia: a senha do número envia para qualquer pessoa.

## O que a ponte NÃO faz (de propósito)

- Não guarda pendência nem estado da conversa — é do Apps Script.
- Não interpreta "OK", "1", "2", "cancelar" — repassa como `tipo: "texto"`.
- Não filtra remetente: todo mundo do grupo é repassado; quem decide quem
  pode confirmar é o Apps Script (`remetenteJid`, `deMim`).
