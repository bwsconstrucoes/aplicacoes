# Robô por pasta do Dropbox — o contrato

Criado em 22/12/2026, a pedido do dono: *"eu quero poder criar essas conexões a partir
do mensageria"* — sem precisar do Claude Code para cada robô novo.

**Na tela:** Mensagens › números › **grupos** › **+ Ligar um grupo** › destino
**Robô por pasta do Dropbox** › a pasta do robô (ex.: `/MARCELO/MARCELO/Python/Robo_Ticket`).
O botão **testar** confere se a pasta existe, se tem `fila/` e, se houver, lê o estado do robô.

O sistema **não entende comando nenhum**: leva a mensagem do grupo, como veio, para a
pasta do robô, e devolve ao grupo o que o robô responder. Quem decide o que fazer é o robô.

## As pastas (dentro da pasta do robô)

| Pasta | Quem escreve | O quê |
|---|---|---|
| `fila/` | o sistema | um `<id>.json` por mensagem do grupo (o PEDIDO) |
| `entrada/` | o sistema | o arquivo (PDF ou imagem) que veio com a mensagem, quando houver |
| `resultados/` | **o robô** | `<id>.json` com a RESPOSTA — o mesmo `<id>` do pedido |
| `estado/status.json` | o robô (opcional) | o "estou vivo"; o botão testar mostra o campo `resumo` |

O robô pode mover o pedido de `fila/` para onde quiser depois de ler (ex.: `concluidos/`).

## O pedido — `fila/<id>.json`

```json
{
  "versao": 1,
  "origem": "whatsapp",
  "id": "wpp_20261222_101500_a1b2c3",
  "tipo": "mensagem",
  "texto": "o que a pessoa escreveu no grupo",
  "remetente": "Nome no WhatsApp",
  "remetente_jid": "5585999990000@s.whatsapp.net",
  "de_mim": false,
  "grupo": "120363012345678901@g.us",
  "grupo_nome": "Robô Ticket",
  "msg_id": "id da mensagem no WhatsApp",
  "momento": "2026-12-22T10:15:00-03:00"
}
```

Com arquivo, `tipo` é `"arquivo"` e vêm também `"arquivo": "entrada/<id>.pdf"` (caminho
dentro da pasta do robô), `"mime"` e `"nome_arquivo"`. Só PDF e imagem, até 20 MB.

## A resposta — `resultados/<id>.json`

```json
{
  "mensagens": ["primeira mensagem para o grupo", "segunda (opcional)"],
  "imagens": ["prints/tela_101530.png"]
}
```

- Também vale `{"mensagem": "…"}`, `{"resposta": "…"}` ou `{"texto": "…"}` para uma só.
- Até 10 mensagens. `imagens` são caminhos dentro da pasta do robô; a primeira mensagem
  vira a legenda da primeira imagem.
- Sem resposta em **15 minutos**, o grupo recebe "⏳ O robô ainda não respondeu" e o
  sistema para de esperar. O pedido continua na fila do robô.
- Se o robô não quiser responder um pedido, escreva `{"mensagens": []}`: o sistema para
  de esperar sem postar nada.

## Três cuidados para quem faz o robô

1. **O `id` é único**: use-o para não executar o mesmo pedido duas vezes.
2. **Quem está no grupo comanda o robô**: o sistema não filtra pessoa. Se o robô faz algo
   sério (pagar, aprovar), ele mesmo deve pedir confirmação.
3. **Se o robô posta avisos no grupo por um número dele**, comece o texto com 🤖: mensagem
   que começa com 🤖 não volta para ele como pedido.

## Custo

Por mensagem: 1 envio ao Dropbox (+1 com arquivo). Esperando a resposta: 1 leitura a cada
10 s nos 2 primeiros minutos e a cada 30 s até 15 min (no máximo ~38). Robô que responde
em segundos custa 2 ou 3 leituras.
