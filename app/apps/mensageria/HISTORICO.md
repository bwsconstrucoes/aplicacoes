# Mensageria — decisões, estado e o que falta

Este arquivo existe para uma sessão nova pegar o trabalho sem repetir o que já
foi lido e discutido. O `README.md` ao lado explica **como** o chatbot, o bot
do Telegram e o notificador funcionam. Este aqui explica
**em que pé estão**, o que o dono quer deles e o que ainda depende dele.

---

## 22/12/2026 — as mensagens guardadas da ponte: 90 dias, e um botão para zerar

Ele, com quase 5.000 guardadas: *"devia ter um botão para limpar, não? Ou tem um prazo
(…) ou elas ficam eternamente aqui?"* Ficavam para sempre ("sem faxina ainda", decisão
de 13/12). Decisão dele: **"90 dias é um bom prazo, e coloco um botão também para
zerar."** E: *"eu consigo visualizar essas mensagens em algum canto?"* Sim: Mensagens ›
**Números do WhatsApp** › "Ver o número" (conversas, mensagens e busca), que já existia.

**O que foi feito (`ponte/armazem.py`):**
- **Faxina diária**: apaga as mensagens com mais de 90 dias. Roda na primeira mensagem
  que chega no dia, porque o serviço não tem relógio.
- **"apagar todas as mensagens guardadas deste número"**, no painel "Ver o número", com
  confirmação. Rota `/erp/api/mensagens/ponte/mensagens/zerar`, exige
  `configurar_mensagens`.

⚠️ **A armadilha, e por que não é só um DELETE:** a mensagem guardada é também a memória
de "já vi esta". `guardar_mensagem` diz se é nova, e só a nova vai ao carteiro (robôs,
Baixa, Apps Script) e ao repasse. O WhatsApp REENVIA mensagens ao reconectar: com a
memória apagada, um "agendar 123" antigo iria ao robô de novo. Por isso há um **corte**:
mensagem com hora anterior a 90 dias, ou anterior ao último "zerar" do número (guardado
em `parametros`, `ponte.zerado_em.<id>`), não é guardada nem levada a lugar nenhum.

**Ficou de fora:** número com "Guardar as mensagens = Não" não tem memória de "já vi" nem
o corte (como antes). O prazo é fixo em 90 dias para todos; não é ajustável por número,
porque ele não pediu.

## 22/12/2026 — "Robô por pasta do Dropbox": o dono liga QUALQUER robô a um grupo pela tela

Ele: *"eu quero criar outra, Robô Ticket (…) como faço pra criar essa conexão no
mensageria, sem necessidade do claude code? (…) Eu quero poder criar essas conexões a
partir do mensageria."* E, recapitulando: *"eu posso criar destino um appscript, um
endereço, ou um webhook (…) uma pasta Dropbox (…) qualquer desses canais para usar como
ponte. É isso?"* É isso.

**O que mudou na tela de grupos (Mensagens › números › grupos):**
- **Destino novo, "Robô por pasta do Dropbox"** (`ponte/robo_pasta.py`). Guardado como
  `dropbox:<pasta>` no campo do endereço, sem migração. Não entende comando nenhum: cada
  mensagem do grupo vira `fila/<id>.json` na pasta do robô (arquivo em `entrada/`), e o
  que o robô deixar em `resultados/<id>.json` volta no grupo (textos e imagens). O
  contrato está em `mensageria/ROBO_POR_PASTA.md`, para quem faz ou adapta o robô. O
  "testar" confere a pasta, a `fila/` e o `estado/status.json` (se houver).
- **"Apps Script" virou "Endereço na internet"** (Apps Script, webhook do Make, n8n…):
  era genérico por baixo, só o nome não dizia. Endereço que responde sem JSON
  ("Accepted") agora conta como entregue, sem nada a postar. Antes ficava anotado como
  erro.

**Decisões, com o motivo:**
- **Espera de 15 min pela resposta**, lendo a cada 10 s nos 2 primeiros minutos e a cada
  30 s depois (no máximo ~38 leituras do Dropbox por pedido). Passou disso, o grupo recebe
  "⏳ ainda não respondeu" e o pedido segue na fila do robô.
- **Mensagem que começa com 🤖 não vira pedido**: é como o robô posta os próprios avisos no
  grupo sem que eles voltem para ele.
- **Quem está no grupo comanda**: confirmação ao ligar, como no Robô Bradesco.
- **A mesma conta do Dropbox** da Baixa e do Robô Bradesco. A pasta do robô tem de estar
  nela.

**Publicado em 22/12/2026.** **Não verificado contra o Dropbox de verdade nem com o Robô
Ticket.** O primeiro pedido real é a prova. O Robô Ticket precisa ler o formato do contrato: se ele já segue o
modelo fila/resultados do Bradesco, é um ajuste do lado dele.

## 20/12/2026, noite — Robô Bradesco: "desagendar" pelo grupo (feito pelo chat do Robô Bradesco V3)

`ponte/robo_bradesco.py`: o comando *desagendar 123 456* responde na hora, sem lote e sem ir ao robô.
Só desagenda o que NÃO foi ao banco (Agendar, falhaagendar, "Agendando" que a planilha já devolveu);
Agendado e "verificar" são recusados com o motivo (exclua no banco e desagende pelo Análise de SPs).
A regra mora em `analisesps/agendar_banco.desagendar`. Pedido do dono.

## 20/12/2026, 19h — Robô Bradesco: resposta ao desafio de imagens pelo grupo (feito pelo chat do Robô Bradesco V3)

`ponte/robo_bradesco.py`: quando o robô está esperando o desafio de imagens do banco, uma
mensagem só de números ("1 4 7") ou "0/outra" vai ao robô pelo Dropbox. Fora disso, é
conversa e fica sem resposta. Detalhes em `app/apps/robo_bradesco/HISTORICO.md` (20/12, 19h).

## 20/12/2026, noite — Robô Bradesco: agendar sem "SIM", por número solto ou mensagem encaminhada, em lote (feito pelo chat do Robô Bradesco V3)

`ponte/robo_bradesco.py`: o agendar vai direto (pedido do dono: "mandou, atendeu os
critérios, agenda"). Número de SP solto ou mensagem padrão encaminhada também agenda — só
os números que existem na base. Mensagens de 40 s viram um lote só (até 100 SPs). Mensagem
do próprio robô é ignorada. Detalhes e riscos em `app/apps/robo_bradesco/HISTORICO.md`
(20/12, noite).

## 20/12/2026, fim de tarde — Robô Bradesco: o "SIM" do agendar não fica mais esperando o resultado (feito pelo chat do Robô Bradesco V3)

O grupo do robô ("agendador bradesco") tem também o número do Z-API do próprio robô, que
já avisa início e resumo do agendamento. Por isso `robo_bradesco._agendar_de_verdade`
deixou de consultar `resultados/` por até 90 min e de postar o resumo (saía repetido).
Os avisos do robô no grupo não viram comando (teste novo). Detalhes em
`app/apps/robo_bradesco/HISTORICO.md` (20/12, 16h55).

## 20/12/2026 — o carteiro ganha um TERCEIRO destino: "Robô Bradesco" (feito pelo chat do Robô Bradesco V3)

Grupo ligado com destino `interno://robobradesco` (guardado no campo do endereço, como a
Baixa — sem migração): texto do grupo vira comando ao robô do banco (status, print, login,
extrato, agendar com "SIM", pausar, retomar, reiniciar, ajuda). Código em
`ponte/robo_bradesco.py`; o carteiro só desvia (`carteiro.DESTINO_ROBO`); a tela
(`templates/ponte.html`) ganhou a opção e um aviso ao ligar; `armazem._url_https` aceita o
destino. Testes em `tests/test_mensageria_robo_bradesco.py`. O porquê e as decisões estão
em `app/apps/robo_bradesco/HISTORICO.md` (20/12, 16h). Qualquer pessoa do grupo comanda
(decisão do dono) — por isso a tela pede confirmação ao ligar.

## 18/12/2026, tarde — o PDF do grupo passa pela ABA COMPROVANTES do Análise de SPs

O dono, logo depois do grupo estrear ("deu certo"): *"seria interessante que o que
enviarmos via grupo aparecer na aba comprovantes, pq lá temos gestão sobre o
comprovante e tem histórico."*

**O que mudou:** o carteiro não chama mais a Baixa Bradesco direto. O PDF entra na
MESMA fila de quem arrasta o arquivo na aba Comprovantes (`comprovantes.guardar` +
`tarefas.disparar("comprovantes")`). Na aba, o envio aparece na hora como
"Aguardando a baixa", com "quem" = `WhatsApp · <grupo> · <quem mandou>`. O
resultado fica no histórico. O que não baixou vai para o Drive e ganha o "Baixar
de novo". A espera pela cota do Google também passa a ser a da aba.

**O grupo continua recebendo resposta:** "📥 Recebido — envio nº X" na hora e,
quando o envio termina, uma linha por página (✅ baixado, ☑️ já baixado, ⚠️ o que
pede ação, com o motivo). Para isso o carteiro consulta o banco a cada 20 s, até
40 min. Passou disso, responde "ainda na fila; o resultado fica na aba". Se o
serviço reiniciar no meio, a resposta no grupo se perde, mas a baixa segue na aba.
Essa é a parte que antes não se recuperava.

**Saiu:** a chamada direta e o desvio próprio para a fila tardia da Baixa
Bradesco (`_adiar`). A fila da aba cobre isso. Sem migração.

## 18/12/2026 — grupo de comprovantes → BAIXA BRADESCO (o carteiro ganhou um segundo destino)

**Pedido do dono:** *"Não tem script, não tem o conector [do Apps Script], que não existe. Eu criei o grupo.
Agora você tem que criar uma conexão desse grupo com a baixa Bradesco."* O plano do Apps Script de
16/12 ficou sem uso; o carteiro e o contrato (`CARTEIRO.md`) continuam valendo para quando houver um.

**O que foi feito:** o carteiro aceita o destino **Baixa Bradesco**, gravado no lugar do endereço como
`interno://baixabradesco` (sem migração nova). Na tela, o botão passou a se chamar **"grupos"** e, ao
ligar um grupo, escolhe-se o destino. PDF no grupo → `processar_baixabradesco` chamado por dentro do
serviço (sem internet, sem Make), com `modo_teste: False` → o resultado (o mesmo relatório do Telegram)
volta no grupo. O Telegram continua recebendo, como sempre.

**Decisões, com o motivo (o dono não escolheu; ficam escritas para ele trocar se quiser):**
- **Resultado volta no grupo**, além do Telegram: quem mandou vê na hora se virou baixa.
- **Texto no grupo é ignorado**: a Baixa Bradesco só entende comprovante.
- **Foto é recusada com aviso** ("mande o PDF do banco"): a Baixa Bradesco não lê imagem (não há OCR).
- **Sem segundo plano da Baixa Bradesco**: quem espera é a linha do carteiro, não uma linha de
  atendimento; e é assim que o resultado volta ao grupo. A contrapartida: uma publicação no meio da
  baixa interrompe aquele comprovante (o da rota do Make fica guardado em disco; este não).
- **Sem cota do Google**: o comprovante vai para a fila de adiados da Baixa Bradesco (a mesma do Make)
  e o grupo é avisado.
- **Confirmação ao ligar**: é baixa de verdade no Omie; o grupo deve ter só quem pode fazer isso.

**Custo, contado:** por PDF, 1 ida ao WhatsApp para baixar + a baixa inteira (a mesma do Make) + 2
mensagens no grupo ("recebido" e o resultado).

**Não verificado:** com um comprovante de verdade — o primeiro PDF no grupo é o teste.

## 16/12/2026 (noite) — o número não religava depois da publicação: faltava um campo (RawAgent)

Depois de publicar, o número do dono ficou "com erro": `EncodeError: Message neonize.JID is missing
required fields: RawAgent`. **Causa:** ao religar um número JÁ pareado, a ponte monta o "quem sou eu"
a partir do aparelho guardado, e esquecia um campo obrigatório. No primeiro arranque (pareamento novo,
pelo QR Code) esse caminho não é usado — por isso só apareceu na primeira reinicialização com o número
pareado. **O pareamento NÃO se perdeu**: está guardado no banco; com o conserto, religa sem QR Code.
**Lição:** "religa sozinho depois da publicação" foi dito ao dono sem nunca ter sido exercitado — o teste
dublava a biblioteca justamente nesse ponto. Agora há teste que monta o campo de verdade.

## 16/12/2026 (noite) — O CARTEIRO: grupo do WhatsApp → Apps Script → resposta no grupo (migração 152)

**Pedido do dono:** um app de gestão de obra em Google Apps Script recebe comprovantes num grupo de
WhatsApp, lê com IA e pede confirmação ("OK", "1", "2", "cancelar"). *"A lógica toda fica no Apps
Script; aqui só entra um carteiro."* E: **"é você quem vai decidir qual é a melhor forma dele fazer"** —
o contrato é da ponte, escrito em `mensageria/CARTEIRO.md`, e é ele que vai para o chat do Apps Script.

**O grupo:** o dono vai criar um grupo só para isso, com ele e talvez mais uma pessoa. O número da ponte
é o PESSOAL dele — então o que ele manda do próprio celular no grupo chega como "de mim", e precisa ser
levado; e as respostas do Apps Script saem pelo mesmo número. **A armadilha:** sem cuidado, a resposta
postada voltaria ao carteiro e viraria conversa infinita. A conexão guarda os ids das últimas 500
mensagens que ELA mandou (`pela_ponte`), e o carteiro ignora essas.

**O que foi feito:** migração 152 (`mensageria.ponte_carteiros`: número, grupo, endereço, token, citar,
ligado, último resultado); `ponte/carteiro.py` (decide o que leva, baixa o arquivo, entrega, posta a
resposta); o gerente passa as mensagens de grupo ao carteiro; a tela ganhou "grupos com Apps Script"
em cada número (ligar grupo, testar sem postar no grupo, editar, apagar, ver o último resultado).

**Decisões, com o motivo:**
- **Token gerado pela ponte**, mostrado na tela: um segredo a menos para o dono inventar.
- **Uma mensagem por vez, na ordem, por grupo**: o "OK" não pode passar na frente do comprovante.
- **Roda fora da linha da conexão**: o Apps Script leva segundos (IA); não pode segurar o WhatsApp.
- **Nova tentativa só em 5xx/rede, e o Apps Script ignora `msgId` repetido** — a primeira pode ter
  sido processada e só a resposta se perdido.
- **Teto de 10 respostas e 20 MB de arquivo**: Apps Script com defeito não inunda o grupo.
- **Configuração na tela, não em variável do Render**: mudar grupo ou endereço não reinicia o serviço.

**Custo, contado:** por mensagem do grupo, 1 envio ao Apps Script (+1 em erro 5xx); arquivo, +1 ida ao
WhatsApp para baixar; cada resposta, 1 envio ao WhatsApp. A lista de carteiros é relida do banco no
máximo uma vez por minuto (e na hora em que a tela muda algo).

**Não verificado:** contra o WhatsApp e o Apps Script de verdade. Em particular, se o WhatsApp entrega
ao aparelho conectado o que o dono manda do próprio celular no grupo (deveria: é assim que o WhatsApp
Web mostra) e o redirecionamento do Google na resposta do Apps Script.

## 16/12/2026 (tarde) — O CONECTOR DO CLAUDE: o WhatsApp do dono em vários chats ao mesmo tempo

**O objetivo primeiro da ponte, nas palavras do dono:** ele usa o Claude com a extensão do Chrome, em
vários projetos e chats (um por área: PRF, empresa…), e o WhatsApp Web só vive numa aba — então um chat
por vez. Ele quer que **cada chat consiga mandar mensagem pelo WhatsApp dele**, sem aba.

**O que foi feito:** `ponte/conector.py` — um servidor MCP (o protocolo dos conectores do Claude) no
endereço `/ponte/mcp/<instancia>/<senha>`. Sem dependência nova: o protocolo foi escrito à mão, só com
POST e resposta JSON (sem fluxo contínuo; a especificação permite). Ferramentas: `buscar_contato` (agenda
do celular + grupos + quem já conversou, sem acento), `enviar_mensagem`, `enviar_arquivo` (de endereço
https ou base64), `ler_conversa` e `conversas_recentes` (essas duas só do que a ponte guardou).

**Decisões, com o motivo:**
- **Senha embutida no endereço** — escolha do dono. É o mais simples de colar no Claude; o risco é quem
  tiver o endereço mandar mensagem pelo número pessoal dele. Trocar a senha na tela invalida o endereço.
- **O endereço vai nas configurações de conectores do Claude, não nas instruções do projeto nem num
  skill**: o conector é o que dá as ferramentas; instrução e skill guardam o COMO (que contatos são de
  qual área, tom, confirmar antes). Senha em instrução de projeto fica à vista de quem abrir o projeto.
- **Confirmar antes de enviar** vai nas instruções que o próprio conector entrega ao Claude: a mensagem
  sai em nome do dono e não se apaga.
- A tela da ponte passou a mostrar o endereço do conector junto da senha — só aparece quando a senha é
  gerada (ela não é guardada). Para o número pessoal já cadastrado: gerar senha nova.

**Custo, contado:** enviar = 1 ida ao WhatsApp (+1 na primeira vez por telefone). Buscar contato lê a
agenda do banco da sessão (0 idas) e os grupos (1 ida a cada 10 min, guardada). Ler conversa e
recentes = só banco.

**Não verificado:** a agenda do celular chega ao servidor algum tempo depois do pareamento (é o celular
que manda); se a busca não achar alguém da agenda, procurar pelo telefone. Nem testado contra o Claude de
verdade antes de publicar — o protocolo foi conferido pela especificação e pelos testes.

## 16/12/2026 — o iPhone CONECTOU; o envio falhava com "no LID found"

Na segunda tentativa (três dias depois da recusa), o número pessoal do dono
**pareou**. O castigo do WhatsApp tinha passado; nada mudou no motor.

O teste de envio falhou: `recipient is not on WhatsApp: no LID found for
5585988429542`. **Causa:** linha antiga está registrada no WhatsApp SEM o nono
dígito (558588429542). O Z-API corrige isso sozinho; a ponte mandava a grafia
discada. **Conserto:** antes de enviar a um telefone, a ponte pergunta ao
WhatsApp "está aí?" pelas duas grafias de uma vez e usa a registrada. A resposta
fica guardada na conexão: **uma ida ao WhatsApp por destino novo**, não por
mensagem (some na renovação do serviço — aí é uma ida de novo por destino).
A conversa da mensagem enviada é guardada com a grafia registrada, para casar
com as mensagens recebidas da mesma pessoa.

## 13–14/12/2026 — o iPHONE NÃO PAREIA com o motor da ponte; decisão adiada pelo dono

**Linha do tempo:**
1. Primeira subida no Render: a ponte não abria a sessão. `pq: unrecognized configuration
   parameter "pool_max_conns"`: o motor fala com o Postgres pelo `lib/pq`, que repassa ao banco todo
   parâmetro do endereço. Corrigido e publicado (só o `search_path` ficou). **Sem teto de conexões
   do motor agora**: quantas ele abre não foi medido.
2. Com o QR Code aparecendo, o celular (**iPhone**, número **antigo**, um único aparelho conectado)
   recusou na PRIMEIRA leitura: *"não é possível conectar novos dispositivos no momento, tente mais
   tarde"*. Não é excesso de tentativas.

**O que a pesquisa mostrou** (whatsmeow #1199 e #1212; Baileys #2422, #2705, #2737):
- iPhone recusando este motor é caso conhecido. Mudar como o aparelho se apresenta (Os,
  PlatformType) e parear por CÓDIGO em vez de QR **foram tentados por quem relatou e não
  resolveram**. Por isso as duas mudanças que eu tinha proposto (e ele autorizou) **NÃO foram
  publicadas**: a evidência apareceu antes.
- O que resolveu para UMA pessoa foi o aperto de mão da conexão igual ao de um navegador
  (permessage-deflate, cabeçalhos, cookies). Isso fica dentro da peça compilada do motor; a proposta
  foi recusada pelo autor do whatsmeow. Ninguém além do autor confirmou.
- O Baileys (motor da Evolution API) tem falhas parecidas, inclusive QR com iPhone. Trocar de motor
  não resolve.
- Depois de uma recusa, o WhatsApp segura novas tentativas por um tempo sem prazo conhecido.

**O que ele já disse que NÃO dá:** mudar esse número para o Z-API, ou para um Android.

**As saídas em aberto (ele: "todas as opções são ruins"; "amanhã decidimos"):**
1. **Esperar uma versão nova da `neonize`/whatsmeow** que resolva o iPhone. Sem prazo. Ofereci
   conferir semanalmente e avisar. Sem resposta.
2. **Montar o motor nós mesmos** com a correção do relato #1199. A montagem leva horas, mas cada teste é
   uma publicação mais uma leitura dele, com espera entre recusas. Pode levar dias, sem garantia, e
   manutenção nossa para sempre. Ofereci UMA tentativa com a receita mais completa.
3. **A via oficial (API da Meta)**: o número no WhatsApp Business (existe para iPhone), ligado à API
   oficial mantendo o app (o "coexistence" de 2025; **não confirmado como está hoje**). Sem risco de
   bloqueio. Custa por mensagem iniciada pela empresa, exige modelo aprovado e verificação do CNPJ na
   Meta. **Grupos: incerto.** Pode inviabilizar o "agente nos grupos". Perguntei para que serve o
   segundo número (atender/avisar pessoas × acompanhar grupos). **Sem resposta: é a pergunta que
   decide.**

**Resposta dele (14/12):** *"É o meu número pessoal. E quero fazer um monitoramento completo dele
com várias vertentes."* Isso **descarta a via oficial** (exige WhatsApp Business e não lê as
conversas e grupos de um número pessoal) e pede leitura de TUDO, grupos inclusive. Saída nova
proposta: **um navegador de verdade no servidor abrindo o WhatsApp Web** (o mesmo que a extensão do
Chrome usa hoje, e que já pareia com o iPhone dele), no lugar do motor `neonize`. Mais pesado
(memória) e talvez exija serviço separado no Render. Não verificado se o Chromium roda no serviço
atual.

**Estado agora:** o número deve ficar **desligado** na tela (para a ponte não gerar QR à toa). O
Z-API, o Make e o resto seguem intactos. A ponte publicada funciona com Android (não testado).

**Uma lição registrada:** ele perguntou por que a tela mostra "ZAPI_BASE_URL / ZAPI_INSTANCE_ID" se
não é o Z-API, e eu mudei a tela sem ele pedir. Ele: *"Eu não pedi para mudar nada, eu só fiz
perguntar."* Desfeito antes de publicar. **Pergunta se responde; não se transforma em obra.**

---

## 15/12/2026 — (feito pelo chat do Ponto) tipo novo no catálogo: "Batida de quem está de atestado"

Só uma entrada no `CATALOGO` (`ponto.batida_em_abono`, política WhatsApp): o aviso ao responsável da obra e ao DP
quando alguém de atestado bate o ponto. Nada mais da mensageria mudou. Detalhes em `app/apps/ponto/HISTORICO.md`,
15/12/2026.

## 13/12/2026 (tarde) — o Z-API FICA; a ponte é para os OUTROS números, um por área; ver por número

**O que ele decidiu, com as palavras dele:**
- *"Inicialmente vou trabalhar um segundo número. Não é o número que eu trabalho no ZAPI."*
- **O Z-API não sai agora:** *"tem mensagens que eu mando utilizando o make.com. E o make.com, ele
  não sabe dessa solução do ERP. Então, eu não posso simplesmente desligar."* → `ZAPI_BASE_URL`
  NÃO deve ser posta no Render enquanto o Make mandar pelo Z-API. A troca continua pronta para o dia
  em que o Make sair.
- **Um número por área:** *"o número do financeiro, o número do suprimento e etc"*, cada um com as
  suas automações e rotinas.
- **Ver por número:** *"eu tenho que cadastrar um número e definir qual é o número que eu quero
  analisar, até para poder ver."*
- **Ideia para depois, ainda não pedida como obra:** um número "agente" nos grupos, que acompanha o
  que chega e responde quem pede uma informação. Não é o do Telegram nem o do contracheque.

**O que foi feito em seguida:** cada número ganhou uma **área** (texto livre: Financeiro,
Suprimentos, Agente, Pessoal…), e a aba ganhou **"Ver o número"**: as conversas daquele número
(com o nome do grupo, buscado no WhatsApp no máximo a cada 10 min) e as mensagens, por conversa ou
todas, com busca por trecho, nome ou arquivo. Um número de cada vez, nunca todos misturados.

**O que NÃO foi feito, e por quê:** fazer as mensagens automáticas do ERP saírem por um número
escolhido (hoje tudo que o ERP manda sai pelo Z-API). Isso é escolher, para cada tipo de mensagem
da tela "Tipos e canais", POR QUAL número ele sai — decisão dele, tipo a tipo. O Painel e Enviadas
da mensageria só ganham filtro por número quando isso existir.

**A migração virou 147:** o Financeiro publicou a 146 na `main` no mesmo dia.

**PUBLICADA em 13/12/2026**, com o "pode" dele ("não tem nada rodando"). Suíte inteira com banco de
verdade antes de juntar: RC=0. **Pendente AGORA, com ele:** apertar "Aplicar atualizações do banco"
(147), pôr `PONTE_WHATSAPP=1` no Render, cadastrar o segundo número com a área e ler o QR Code. A
primeira conexão real é a prova que falta — conferir se a tela mostra "conectado", mandar um teste
pela tela e ver uma mensagem recebida aparecer em "Ver o número".

---

## 13/12/2026 — A PONTE PRÓPRIA DO WHATSAPP: números conectados sem o Z-API (em ramo, não publicada)

**O pedido, com as palavras dele:** *"eu gostaria que essa ponte fosse construída
e hospedada na própria conta de aplicações (…) prevendo que eu possa adicionar
novos números, e inclusive me livrando do Z-API, que é um custo a menos."* E no
meio do trabalho: *"lembrando que a gente precisaria também permitir o envio de
mensagens, né? Mensagens, imagens, etc."*

**De onde veio:** ele usa o WhatsApp pessoal pelos chats do Claude através da
extensão do Chrome, e só cabe uma aba do WhatsApp aberta. Quer os chats
acessando o WhatsApp sem aba, organizar contatos e grupos por assunto, e mais
adiante um vigia que avise de mensagens importantes. A conversa antes do pedido
desenhou três peças: **ponte** (esta entrega), **conector para os chats** e
**vigia**. As duas últimas não foram feitas.

**O que ficou pronto:** a ponte, descrita no `README.md` (seção "A ponte do
WhatsApp"). Em uma frase: números pareados pelo QR Code na tela ERP › Mensagens
› Números do WhatsApp, conectados dentro do serviço, com um endereço que imita
os caminhos do Z-API — texto, imagem, documento, áudio e vídeo.

**A descoberta que encolheu a troca:** o sistema inteiro usa só QUATRO caminhos
do Z-API (`send-text`, `send-image`, `send-document`, `chats`; o `status` também
foi feito). Com a ponte respondendo igual, largar o Z-API é trocar três
variáveis no Render, e voltar é desfazer as três. Os cinco arquivos que tinham
o endereço `api.z-api.io` escrito à mão (notificador, chatbot, baixa Bradesco,
ValidaSP, emissão de NFS-e) passaram a perguntar a `app/apps/zapi_base.py`.
**Sem a variável `ZAPI_BASE_URL`, o endereço é idêntico ao de antes** (há teste).

**Pendente AGORA (tudo depende dele):**
1. Publicar (o "pode" dele) e apertar "Aplicar atualizações do banco" (147).
2. `PONTE_WHATSAPP=1` no Render.
3. Cadastrar um número de TESTE primeiro (não o pessoal, não o da BWS), parear,
   e mandar texto, imagem e PDF pela tela e pelo endereço. **Nada disso foi
   visto funcionando com WhatsApp de verdade**: a máquina do chat não alcança
   o WhatsApp.
4. Só então decidir se o número da BWS sai do Z-API (as três variáveis) e se o
   pessoal entra.

**Decisões tomadas sem perguntar (padrão sensato, ele pode trocar):**
- a tela exige `configurar_mensagens` até para abrir (o pessoal dele passa ali);
- as mensagens são guardadas por padrão (desliga por número), sem faxina ainda;
- a biblioteca é a `neonize` 0.12.4, fixa no `requirements.txt` (dependência
  nova, avisada a ele nesta entrega);
- com a ponte, as credenciais que o Make manda no corpo são ignoradas.

**O que fica para a próxima, na ordem combinada:** o conector para os chats do
Claude (ler conversas por assunto, mandar com confirmação) e o vigia (regras e
aviso pelo Telegram). A organização "por assunto" vai morar no sistema, porque
WhatsApp comum não tem etiqueta.

---

## 10/12/2026 — cópias para o grupo "uns chegam, outros não": três causas, consertadas

Ele: *"no grupo que a gente criou (…) não chega tudo. Uns chegam, outros não
chegam."* E nada aparecia em Enviadas para os que não chegavam.

1. **A cópia morria junto com o processo.** A baixa pela tela de Comprovantes
   do Análise de SPs roda em `analisesps/executar_sync.py`, um processo
   separado que ENCERRA ao fim do lote. A cópia saía numa thread de fundo
   ("para não atrasar a baixa") e morria com ele, antes de registrar qualquer
   coisa. Chegavam as do meio do lote, sumiam as do fim. **Conserto:** a cópia
   sai NA HORA, dentro da baixa (`encaminhar` deixou de usar thread). Custo:
   alguns segundos por destinatário, a mesma espera do aviso a quem pediu a SP.
2. **SP paga em mais de um comprovante** (parcelas): a trava contra repetição
   era por SP, e o segundo comprovante nunca era copiado. **Conserto:** a
   trava passou a ser por SP + impressão digital do PDF (`comprovante=`).
   O mesmo PDF processado de novo continua não repetindo.
3. **Centro de custo que não vira obra** ficava sem cópia e sem rastro.
   **Conserto:** fica anotado (os 40 mais recentes, no parâmetro
   `comprovantes.sem_obra`) e aparece na aba Encaminhar comprovantes, em
   "Centros de custo que não viraram obra". Se lá aparecer o centro de uma obra
   que tem grupo, o código da obra no ERP está diferente.

De passagem: um destinatário com erro não impede mais os outros (cada envio
tem a própria proteção).

**Não verificado com uma baixa real.** A prova é o próximo lote: os
comprovantes do FIM do lote também têm de chegar ao grupo.

## 09/12/2026 — quem pede a SP não recebia a "Informação de Pagamento"; e o teste vermelho resolvido

**O relato:** um colaborador *"recebe msg do telegram, mas não recebe a
informação de pagamento das SPs"*.

**A causa, que vale para TODOS e não só para ele:** a tela de Comprovantes do
Análise de SPs faz a baixa com `enviar_whatsapp: False` desde 13/09/2026. O
motivo escrito era "mandar mensagem para fornecedor é efeito para fora da
empresa", e a premissa estava errada: a "Informação de Pagamento" vai para
QUEM PEDIU A SP ("Responsável pela Solicitação" do card) e para o requerente,
gente da BWS. Com a baixa feita por essa tela, ninguém era avisado, nem pelo
Telegram, que é o espelho dentro do mesmo envio.

**Conserto:** a opção passou a `True` em `analisesps/comprovantes.py` (outra
área, registrado no histórico dela). O canal é o de sempre da baixa: Telegram;
o WhatsApp só se `NOTIFICAR_WHATSAPP` estiver ligada no Render (hoje está `0`).
Não foi verificado com uma baixa real.

**Ficou de fora, e é custo (relatado ao dono, não mexido, porque é da área
BaixaBradesco):** quando quem pediu NÃO tem Telegram, a falha vai para a fila
de novas tentativas da baixa, que mora numa PLANILHA do Google. São uma linha
escrita e até 5 novas tentativas, cada uma atualizando a planilha. Falta de
cadastro no Telegram não se resolve tentando de novo; é cota do Google gasta à
toa. A fila já teve 1.943 linhas (08/10/2026).

**O teste vermelho de 03/12** (recado do chat da Emissão de NFS-e):
`test_teste_de_envio_valida_canal_e_telefone`. Fiz a leitura 2 sugerida por
ele: menos de 5 algarismos não é telefone nem ID de Telegram, então a rota
recusa pelo FORMATO antes de consultar o banco. Conserta o teste (que dependia
da ordem da suíte) e a produção (banco fora + valor errado dava "erro
interno").

---

## 02/12/2026 (tarde) — a cópia NÃO SAÍA pela tela de Comprovantes do Análise de SPs; e o "Enviar ao grupo"

**O defeito, achado pelo dono no primeiro uso:** grupo cadastrado, teste
chegou, comprovante baixado e pago, e nenhuma cópia, nem registro dela em
Enviadas. **Ele suspeitou do nome da obra (ERP com nome + objeto, Análise de SPs
só com o código). Não era isso.** A tela de Comprovantes do Análise de SPs
manda a baixa com `enviar_whatsapp: False` (de propósito: não manda mensagem a
fornecedor). E a cópia estava pendurada DENTRO da fase do WhatsApp, então não
rodava. Sem rodar, não registrava nada, e por isso Enviadas estava vazia.

**Conserto:**
- A cópia virou a **fase 6** da baixa: roda para toda SP confirmada, com
  qualquer valor de `enviar_whatsapp`.
- **A obra também vem do centro de custo da SPsBD** (o código, como o Análise
  de SPs usa), além do card do Pipefy. Na baixa "só na planilha" o card nem é
  lido. A célula da SPsBD pode ter várias obras ("A, B", ";" ou "/"), e o
  separador é o mesmo do Análise de SPs.
- A descrição da mensagem cai para a da SPsBD quando o card não foi lido.

**"Enviar ao grupo" a partir do registro pago** (pedido dele, mesmo dia). O
BOTÃO é do Análise de SPs, e o dono leva a instrução ao chat dele. O ENVIO é
daqui:
- `comprovantes.quem_recebe(centros)`: com a lista vazia, o botão não aparece;
- `comprovantes.enviar_agora(sp=, centros=, mensagem=, arquivo_url=, por=)`:
  manda já, inclusive para quem já recebeu, e devolve o resultado por
  destinatário;
- o texto vem de `baixabradesco.zapi.texto_informacao_de_pagamento(...)`, um
  lugar só para a baixa, a cópia e o botão.

## 02/12/2026 — ENCAMINHAR COMPROVANTES: a cópia do comprovante para quem acompanha a obra (migração 135)

Ele: *"para algumas obras específicas, eu gostaria de que toda vida que fosse
encaminhado um comprovante (…) esse comprovante também fosse enviado pelo
WhatsApp para um determinado grupo."* Três jeitos de receber, como ele
descreveu: **colaborador do cadastro** (Telegram ou WhatsApp, escolhido na
busca), **pessoa de fora** (nome e telefone, só WhatsApp) e **grupo do
WhatsApp** (nome e o ID do grupo).

**Decisões (com o motivo):**
- **Cadastro POR DESTINATÁRIO, com as obras dele.** Recomendação aceita: "este
  grupo acompanha as obras A e B" é como se pensa na prática. A tela filtra por
  obra para responder "quem recebe da obra A?".
- **A obra vem do CENTRO DE CUSTO da SP** (o texto do card do Pipefy, campos
  "Centro de Custo 1–5"): pelo código da obra, pelo nome igual ou por um pedaço
  do nome. O pedaço só vale com 6 letras ou mais e se apontar UMA obra. Centro
  de custo que não vira obra = sem cópia.
- **Uma mensagem por destinatário**: o PDF com o texto do pagamento na legenda.
  O responsável recebe duas (texto + PDF); a cópia gasta metade do teto do
  WhatsApp e não enche o grupo.
- **O texto é EXATAMENTE o do responsável**: a baixa passou a montá-lo numa
  função só (`baixabradesco/zapi.dados_do_pagamento`). Se ele ajustar o texto,
  muda para os dois. ⚠️ A linha "Solicitante" leva o telefone de quem pediu a
  SP, e ele vai para o grupo junto. Mostrado na tela e dito a ele.
- **Não passa pelo `notificador.notificar`**, porque ele deixa só dígitos no
  destino e o ID do grupo termina em "-group". Usa as peças de baixo, com o
  mesmo registro, o mesmo teto e a mesma trava de desligados.
- **Interruptor:** o tipo "Cópia de comprovante para a obra" (Tipos e canais),
  nascendo "Telegram ou WhatsApp". Desligado para tudo. O canal de cada
  destinatário é o do cadastro. Depende também do WhatsApp ligado na tela.
- **Sem cópia repetida:** `comprovante_copias` guarda (SP, destinatário).
  Processar o mesmo comprovante de novo não manda de novo.
- **Botão "testar"** em cada destinatário: manda um texto de teste pelo mesmo
  caminho. É o jeito de saber se o ID do grupo está certo e se o número da BWS
  está no grupo.
- **Quando sai:** no mesmo momento em que a baixa manda o comprovante ao
  responsável (fase 5 da baixa, `enviar_whatsapp` ligado no pedido do Make),
  em segundo plano. Nunca atrasa nem derruba a baixa. Sai mesmo se o
  responsável não tiver telefone.

**Sobre o bloqueio do WhatsApp**, a leitura dele: o que mais bloqueia é
mandar para desconhecido que nunca interagiu. Grupo em que o número da BWS
está é "conhecido". Ele vai aumentar o teto por hora e por dia.

**Descobrir o ID do grupo** (pergunta dele no mesmo dia: *"antigamente eu
utilizava um webhook do make.com (…) tem outra forma de eu descobrir o ID do
grupo?"*). O robô do WhatsApp (webhook "ao receber" do Z-API →
`/api/chatbot/webhook`) IGNORA mensagem de grupo, de propósito, para não
responder no grupo. Por isso o ID não aparece por ali. O botão **"Grupos do
número da BWS"** pergunta ao Z-API as conversas do número (`GET /chats`, até 5
páginas de 200) e lista só os grupos, com "usar", que já preenche nome e ID.
Uma ida ao Z-API por clique. ⚠️ **Não verificado contra o Z-API de verdade:**
o formato da resposta foi suposto (lista com `phone`/`name`/`isGroup`). Se
vier diferente, a tela mostra o erro em vez de inventar.

**Custo:** por comprovante, algumas leituras do banco (centros → obras →
destinatários). Por destinatário, UMA mensagem. Obra sem destinatário não
custa nada além da leitura.

**Arquivos de outras áreas tocados:** `baixabradesco/zapi.py` (o texto foi
para `dados_do_pagamento`, sem mudar uma letra) e `baixabradesco/core.py` (uma
chamada protegida depois do envio ao responsável). Migração 135 (sequência
comum do ERP).

### Pendente AGORA
1. ✔ Publicado em 02/12/2026 (~13h35 UTC), depois da publicação do chat do DP,
   como ele pediu. Falta ELE apertar **"Aplicar atualizações do banco"** (135).
2. Cadastrar os grupos e usar **testar** em cada um.
3. Ele aumentar o teto do WhatsApp (Tipos e canais).
4. ✔ **Verificado em produção em 02/12/2026:** depois da correção da fase 6,
   o dono confirmou "deu certo", ou seja, a cópia do comprovante chegou ao grupo
   pelo Z-API. A lista "Grupos do número da BWS" também funcionou com o Z-API de
   verdade (foi por ela que ele cadastrou o grupo).
5. **Quando a baixa for feita no próprio ERP** (sem Pipefy), ligar a mesma cópia
   ali: a regra é por obra do ERP e serve igual.

## 01/12/2026 — O CONTRACHEQUE DO 13º NOS DOIS ROBÔS

Ele: *"Quero que os robôs de contracheque (Telegram e WhatsApp) entreguem o
contracheque do 13º."* Antes, o robô procurava `ano.mês.pdf` e recusava o mês
13.

**Os nomes na pasta** (a mesma: BWS DP › FOLHA DE PAGAMENTO › CONTRACHEQUES).
Recomendação dada a ele, porque um nome só para cada coisa evita o robô
adivinhar:
- `2026.13.pdf`: o 13º num arquivo só (parcela única);
- `2026.13-1.pdf` (1ª parcela, adiantamento) e `2026.13-2.pdf` (2ª): quando
  saem separadas.

Tolerância para o que ele descreveu ("`2026.13.pdf` = parcela única OU 2ª
parcela"): com `13-1` na pasta e sem `13-2`, o `2026.13.pdf` vale como 2ª.

**O que o robô faz** (`chatbot/decimo_terceiro.py`, comum aos dois):
- **Pedido:** aceita "13/2026", "13º 2026", "décimo terceiro 2026",
  "13-1/2026" e "adiantamento"/"2ª parcela" no texto. Sem ano: o ano
  corrente; de janeiro a março, o anterior se o do corrente não existe. O
  pedido do 13º é lido ANTES do mês, e pedido de mês nunca vira 13º.
- **Menu:** "• `13/2026` — 13º salário" só quando o arquivo está na pasta, e só
  de novembro a março. De abril a outubro o menu não consulta nada a mais.
  Se o Dropbox não responder, a linha some e o menu do mês segue igual.
- **Duas parcelas:** pergunta qual (1 ou 2). Com uma só na pasta, entrega
  direto. Pediu a 2ª e ela não saiu: "A 2ª parcela do 13º de 2026 ainda não
  está disponível."
- **Textos:** arquivo `Contracheque_13º_salário_2026[_1ª_parcela]_NOME.pdf`,
  legenda "📄 Contracheque 13º salário 2026 — Nome". Sem arquivo: "O
  contracheque do 13º de 2026 ainda não está disponível." Dropbox fora do ar:
  "Não consegui consultar a pasta…", e NÃO "não está disponível", para não
  mentir.

**Custo:** uma listagem da pasta no Dropbox por pedido de 13º (e no menu, só
de novembro a março), guardada por 5 minutos. Mais um download, igual ao do
mês.

**O contracheque do mês não mudou:** `paystub.parsear_competencia`,
`dropbox_client.baixar_pdf` e o recorte seguem iguais. O 13º tem funções
próprias (`baixar_arquivo`, `listar_nomes`). O menu do mês só ganha a linha
do 13º quando ela existe.

### Pendente AGORA
1. **O formato do PDF do 13º (item 5 dele):** o recorte ainda é o do mês, dois
   contracheques por página, cortando ao meio. Ele vai mandar o arquivo para
   conferir. Se o 13º vier com um por página, ou em outra posição, o recorte
   precisa de ajuste. **Não foi verificado com arquivo real.**
2. Publicar (espera o "pode").

## 26/11/2026 (3) — (chat do DP) Tipo novo `erp.pedido_resolvido` (Telegram)

Quando a solicitação ao DP fecha (pelo DP ou pelo agente), quem pediu recebe
"✅ Pedido resolvido" pelo Telegram (`pessoal_solicitacoes.avisar_quem_pediu`).
Nunca derruba o fechamento: falha no envio só vai para o log. Ver
`erp/HISTORICO_PESSOAL.md`, 26/11/2026 (11).

## 26/11/2026 (2) — (chat do DP) A janela antiga da ficha (`dlg-ficha`) saiu de `mensagens.html`

O dono mandou apagar as fichas antigas ("é lixo"). `abrirFicha` agora só chama `abrirPessoa(id, "mensagens")`.

## 26/11/2026 — (feito pelo chat do DP) O nome da pessoa abre o modal-ponte

`templates/mensagens.html`, `abrirFicha`: abre `abrirPessoa(id, "mensagens")` (erp_base.html), o modal único da
pessoa, já na aba Mensagens. Detalhe em `erp/HISTORICO_PESSOAL.md`, 26/11/2026 (4).

## 25/11/2026 — o "55" repetido que vem do Make, e o nome de quem está sem DDD

Dois casos que o dono trouxe da aba Enviadas.

1. **Wyllyan "não recebe nada"**, mas o teste da ficha chegou no Telegram
   dele. O aviso de SP CANCELADA, que vem do Make pelo `/telegram/enviar`,
   chegou para `55555581984262674`: o 55 do país três vezes. Nenhuma busca
   achava a pessoa, e o aviso caiu em "sem Telegram cadastrado". Quem repete
   o 55 é o cenário do Make, que não se mexe (regra do dono). Do nosso lado:
   `sem_55_repetido` no robô e na mensageria, ou seja, número com mais de 13
   dígitos que começa com 55 perde os 55 da frente. O DDD 55 (RS) não se
   confunde. Não deu para ver no banco quantas outras pessoas foram afetadas;
   na aba Enviadas são as linhas "Envio externo" com número começando por
   5555.
2. **"Esse tem cadastro, mas não envia"**: o aviso de SP VALIDADA (ValidaSP)
   sai para DOIS telefones, o do responsável e o do requerente. A cópia do
   Anthonny chegou. A que falhou era para OUTRO número, (82) 99102-1992, sem
   nome na tela. A aba Enviadas não dava nome a quem tem telefone SEM DDD no
   cadastro, e agora dá (pelo final do número, de uma pessoa só).

## 25/11/2026 — (feito pelo chat do Pessoal) Tipo novo `erp.acesso_portal`

Uma linha em `core.py` (TIPOS): "Pedido de acesso ao portal", política
TELEGRAM, aviso aos ADMIN quando alguém pede acesso ao Portal da Obra. Quem
manda é `erp/core/auth/pedidos_de_portal.avisar_administradores`. Detalhe em
`app/apps/erp/HISTORICO_PESSOAL.md`, 25/11 (2).

## ⚑ 23/11/2026 — O MANOEL PAROU DE RECEBER (telefone sem DDD), O BOTÃO QUE "NÃO APARECE" E O ID EDITÁVEL NA FICHA

Quatro pedidos do dono numa mensagem só, todos feitos.

### 1. O bug: quem tinha telefone sem DDD foi deixado de fora da migração

**Ele, com o diagnóstico certo:** *"Essa pessoa (…) anteriormente recebia
mensagens do telegram. Atualmente, depois de alguma atualização do mensageria,
deixou de receber. Vi que o telefone dela no cadastro de pessoas estava sem o
DDD. Acho que isso desincronizou alguma coisa."*

**A causa:** o `migrar_planilha` (14/11) cruzava a aba TelegramID só com a
`pessoas_elegiveis`, que exige telefone completo — é a régua do CONVITE, que
vai por WhatsApp. Quem tinha telefone sem DDD não estava nessa lista, então a
linha dele na planilha caiu em "fora" **mesmo com o CPF batendo**, não foi
trazida, e depois da migração o robô e os envios só olham o ERP. A pessoa
sumiu. Não verifiquei no banco de produção quantos foram (o relatório da
migração está no parâmetro `telegram.relatorio_migracao`, lista "fora").

**O conserto:**
- **Pelo CPF, a pessoa é achada com qualquer telefone** (a nova
  `pessoas_sem_telefone_completo`). CPF digitado no robô continua NÃO
  cadastrando — a regra rígida de 14/11 não mudou; o CPF só identifica na
  migração e no DP.
- **Pelo telefone, o número sem DDD do cadastro vale como FINAL do número que
  o Telegram confirmou**, com e sem o nono dígito (`final_bate`), e **só se for
  de uma pessoa**. Dois cadastros com o mesmo final = ninguém. Isso vale no
  botão 📱 do robô, no envio pelo telefone do cadastro (`chat_id_de`) e na
  trava de desligados (quem está sem DDD e ativo não é barrado).
- **"Migrar de novo" ficou seguro, e é ele que traz o Manoel de volta.** Antes,
  rodar de novo REATIVAVA o que alguém tinha desligado na tela, e — pior — se a
  pessoa tinha trocado de conta do Telegram depois, a conta velha da planilha
  voltava e DESLIGAVA a nova. Agora só entra quem ainda não está no ERP
  (contagem "já estavam").
- **O relatório da migração na tela nunca mostrou as listas**: lia
  `divergentes`, `telefone` e `detalhe`, chaves que o relatório não tem.
  Corrigido; agora aparecem "telefone diferente ou sem DDD" e "fora do ERP".

**De passagem, um buraco que já existia:** a trava de desligados perguntava
primeiro "está ativa?" pela caixinha `situacao`. Quem estava ATIVO com data de
saída vencida (a janela antes da virada do dia) e TINHA telefone era achado
ali e escapava da trava. Agora "ativa" exclui saída vencida (`_saida_vencida`).
A suíte pegou isto quando a busca por CPF ficou mais larga.

### 2. O botão "Compartilhar meu número" que não aparece

As mensagens que ele recebeu eram **encaminhadas** pelo Wilson — e mensagem
encaminhada nunca leva o botão. Isso explica o que ele viu, mas não garante
que o Manoel tenha visto o botão. Outros dois motivos reais: o Telegram recolhe
o botão atrás do ícone ⌨️ quando a pessoa abre o teclado, e no computador o
compartilhar número não funciona.

- Teclado com `is_persistent` (fica à vista) e sem `one_time_keyboard` (que
  escondia o botão depois do primeiro toque — quem tinha o número recusado
  ficava sem ele). O robô continua tirando o botão quando o cadastro dá certo.
- `DICA_BOTAO` em toda mensagem que pede o botão: o ícone ⌨️ e "só no celular".
- O texto PADRÃO do convite por WhatsApp ganhou "faça isso no celular". ⚠️ Se o
  texto foi personalizado na tela, a mudança não aparece — o personalizado vale.

### 3. A ficha abre por cima, em vez de levar ao Pessoal

Ele: *"dentro de mensagens quando pesquiso alguém e quero abrir o cadastro da
pessoa, ele remete pra aba pessoal ao invés de simplesmente abrir o modal."*
O nome e o "ficha" da aba Cadastro do Telegram abrem a ficha única
(`/erp/ponto/pessoa/<id>`) numa janela por cima. Quem não tem `ver_ponto`
continua indo à tela de Colaboradores.

### 4. O ID do Telegram na ficha, visível e editável

Ele: *"gostaria de poder ver esse ID e, se tiver sentido, alterar ele."*

- O ID aparece SEMPRE na ficha (antes, só quando havia cadastro) — "nenhum"
  quando não há.
- "trocar"/"informar", para quem tem `configurar_mensagens` (hoje só o
  Administrador — a mesma alçada do "desligar" da aba Cadastro do Telegram).
  Rota `POST /erp/api/mensagens/pessoa/<id>/telegram`, em duas passadas.
- **O ID é conferido no Telegram (`getChat`) antes de gravar**, e a tela mostra
  de quem é a conta e pede o "é ela". Um número digitado errado ligaria a
  pessoa à conversa de outra — e por ali sai contracheque. Se o Telegram não
  conhece a conversa, a pessoa nunca abriu o robô, e ligar não adiantaria:
  recusa dizendo isso. ID que já é de outra pessoa ativa: recusa, nomeando.
- **Entra SEM número confirmado** (origem `FICHA`): no próximo /start o robô
  pede o número e confere com o cadastro, como sempre. Apagar o ID desliga.
- A fila do DP ganhou a coluna "ID do Telegram" — é de onde se tira o ID de
  quem tentou se cadastrar.

### 5. (mesmo dia, depois de publicado) A aba Enviadas diz PARA QUEM foi

Ele: *"não aparece o nome da pessoa para a qual a gente está mandando aquela
mensagem. Era interessante que aparecesse e esse nome fosse clicável e abrisse
o cadastro."* A coluna "Para" mostra o nome acima do número; o nome abre a
ficha por cima (a mesma janela do item 3). Quem dá o nome é a `Pessoas` do
Painel (`painel.envios_com_pessoa`), para as duas abas não discordarem. A busca
com letras passou a achar pelo nome também. Custo: 4 leituras do banco por
carga da aba, nenhuma ida à internet. Número que não é de ninguém do ERP
continua só com o número.

### ⚠️ Arquivo compartilhado tocado

`erp_base.html` (o bloco `mensagensDaPessoa` e a nova `trocarIdDoTelegram`) —
registrado também no `erp/HISTORICO.md`.

### O que está pendente AGORA (pelo dono)
1. **Publicar** (espera o "pode").
2. Depois de publicar: **Mensagens › Convite e migração › Migrar de novo.** Traz
   de volta quem ficou de fora pelo telefone sem DDD (o Manoel entre eles), sem
   mexer em quem já está. Alternativa para um caso só: o ID na ficha.
3. O DP completar o DDD de quem aparece como "telefone incompleto" ou
   "número diferente".

---

## ⚑ 17/11/2026 — O AVISO NÃO VAI MAIS PARA QUEM SAIU ONTEM (feito pelo chat do ERP/DP)

⚠️ **Mexi na mensageria vindo de outra área.** Um arquivo, uma consulta:
`telegram_cadastro.py` › `desligado_da_empresa`.

**O que mudou:** o bloqueio de mensagem para quem saiu passou a barrar também
por **data de saída vencida**, não só pela caixinha `situacao` do cadastro.

**Por que, e é uma janela de horas que ninguém veria:** no mesmo dia o ERP
ganhou uma "virada do dia" que marca como desligado quem tem data de saída
vencida (decisão dele: *"o ideal é cortar tudo, porque aí corre o risco de a
gente esquecer"*). Ela roda na **primeira requisição do ERP** de cada dia. Mas
o resumo da manhã por WhatsApp é disparado pela **rotina do ponto**, na
primeira batida depois das 6h — **quase sempre ANTES de alguém do escritório
abrir o ERP**. Nessa janela a caixinha ainda dizia ATIVO, e quem saiu ontem
receberia o aviso da empresa.

**⚠️ A régua é "anterior a hoje", igual à do resto do sistema:** quem sai HOJE
ainda trabalha hoje e **continua recebendo** os avisos do dia. Não é detalhe —
são justamente os avisos de que ela precisa no último dia.

**O que NÃO mudou:** o robô **respondendo** a quem pede continua funcionando
para quem saiu (o contracheque pelo Telegram sai por outro caminho,
`telegram_bot._tg_enviar`). Essa separação é o que faz o bloqueio não virar um
problema novo, e ela segue de pé — ele reforçou isso de novo hoje: *"se ela
precisar de um contracheque, alguma coisa, ela solicita ao DP e o DP manda."*

**Teste:** em `tests/test_virada_do_dia_dos_desligamentos_banco.py` (ficou lá
porque a história é a mesma), dois casos: o aviso barrado para quem saiu ontem
**com a caixinha ainda em ATIVO**, e o aviso seguindo para quem sai hoje.

---

## ⚑ 17/11/2026 — A GESTÃO DOS CADASTROS, reconstruída (feito pelo chat do ERP/DP)

⚠️ **Mexi na mensageria vindo de outra área.** Arquivos tocados:
`telegram_cadastro.py`, `gestao.py` e `templates/mensagens.html`. Mais
`tests/test_mensageria_telegram_banco.py` (10 casos novos).

**O que ele disse, olhando a aba "Cadastro do Telegram" com as 49 pessoas
importadas:**

> *"Aqui está dizendo a data do cadastro, mas não aparece, por exemplo, o ID do
> Telegram. Por que que não aparece aqui nessas informações? Até para a gente
> comparar, de repente se der algum problema."*

> *"Tem uma pessoa aqui que está dizendo que não está recebendo mensagens. Aí
> eu não sei o que é que está acontecendo."*

> *"A tela, eu estou achando que está meio poluída, porque está misturando o
> cadastro com o convite pelo WhatsApp. Aí tem a migração da planilha, está
> meio bagunçado. E assim, poucos filtros, pouca informação, pouca correlação
> com o cadastro de colaboradores do ERP. Tem que estar mais integrado isso
> aqui para entender. Eu preciso ter alguma gestão e compreender pessoas que
> estão cadastradas, não estão cadastradas, estão com problema. Melhorou a
> parte do painel e tudo, mas a gestão dos cadastros está pobre."*

**Ele estava certo nos três, e a causa é a mesma:** a tela tinha todos os
PEDAÇOS (tem Telegram? quantas mensagens falharam? o telefone bate?) e deixava
a CONCLUSÃO para quem olhava. Pedaço é dado; gestão é conclusão.

### O que mudou

| Antes | Agora |
|---|---|
| Uma página com 6 blocos: migração, totais, fila do DP, convite (config + texto), lista, sem telefone, a conferir | **Duas abas.** "Cadastro do Telegram" = gestão de todo dia. **"Convite e migração"** = o que se ajusta uma vez |
| O ID do Telegram não subia para a tela | Aparece na lista e em "a conferir", e **é buscável** |
| A lista dava pedaços | **Coluna "Recebe?"** com veredito em português E o que fazer |
| Abria filtrada em "sem Telegram e com mensagem que não chegou" | Abre em **Todos**, com 8 recortes, cada um com a sua contagem ao lado |
| Sem obra, sem cargo | **Obra e cargo do cadastro do ERP**, e os dois são filtro. Link "ficha" abre a pessoa em Pessoal |
| Quem não tem telefone ficava numa tabela no pé | **Entra na lista**, com veredito próprio — é quem nunca vai receber nada |
| Tabela "sem telefone" separada | Virou o filtro "Sem telefone no cadastro" |

**Os vereditos** (`DIAGNOSTICOS`, em `telegram_cadastro.py`):

- **Recebe** — tem Telegram ligado.
- **Recebe (número diferente)** — chega (o sistema acha pelo CPF), mas o número
  confirmado no Telegram não é o do cadastro. ⚑ Dizer "não recebe" aqui seria
  mentira; dizer só "recebe" esconderia trabalho do DP.
- **Não recebe: sem Telegram** — pode ser convidada.
- **Não recebe: sem telefone no cadastro** / **telefone incompleto** — o DP
  acerta o cadastro ANTES; convidar não resolve, porque o convite vai por
  WhatsApp.

### Duas decisões de desenho que vale não desfazer

1. **`pessoas_elegiveis` e `pessoas_do_erp` são funções diferentes, de
   propósito.** A primeira responde "a quem o sistema PODE mandar convite?" —
   e exige telefone, porque o convite é por WhatsApp; ela é usada pelo envio e
   pelo robô. A segunda responde "quem a empresa tem, e como cada um está?".
   Juntar as duas faria o sistema tentar convidar quem não tem como receber, ou
   esconder da gestão exatamente quem mais precisa de atenção.
2. **Os números do cabeçalho são os filtros.** Tem teste conferindo que cada
   contagem bate com a lista que ela abre — número que não bate com a tela é
   pior que número nenhum.

### O teste de envio passou a aceitar o ID do Telegram

Ele, na mesma conversa: *"quando eu boto o Telegram, o canal, fica até
incompatível a digitação do ID. (…) Eu gostaria de poder botar também o ID.
Tipo assim, você botar o ID ou o telefone, porque fica mais uma opção, mais
direta de teste."* Natural: ele acabou de ganhar a coluna do ID na lista, então
o caminho é copiar de lá e colar no teste.

**O "incompatível a digitação" era defeito meu:** o campo se chamava
`telefone`, e o `erp_base.html` põe máscara de telefone pelo NOME do campo — a
máscara brigava com a digitação do ID. Agora o campo leva `data-sem-mascara`.

**⚑ COMO O SISTEMA SABE QUAL É QUAL, e é a parte que erraria em silêncio:** um
ID do Telegram tem 9 ou 10 dígitos e um telefone com DDD tem 10 ou 11 — eles
**se sobrepõem**. Contar dígitos mandaria mensagem para o lugar errado sem
avisar. Então o sistema **procura o valor entre os IDs cadastrados**: achou, é
ID (e a resposta diz de quem); não achou, é telefone. ID de grupo é negativo e
aí não há ambiguidade nenhuma. No WhatsApp o ID não vale — ali ele não quer
dizer nada.

**E a resposta diz para onde foi** ("Teste enviado para o ID 123456 (Bia
Rocha)"), que é a pergunta que o teste existe para responder. Um campo só, não
dois lado a lado: a pessoa não escolhe caminho, cola o que tem na mão.

### ⚑ A TRAVA DE QUEM SAIU DA EMPRESA — ele decidiu, e está feita

**Ele voltou ao assunto e fechou a decisão:** *"essa correlação entre o ERP e as
pessoas é fundamental, tendo em vista a questão do bloqueio de envio de
mensagens para as pessoas desligadas. Por isso que tem que estar tudo
correlacionado."*

**O que passou a valer:** com a trava ligada (e ela **nasce ligada**), nenhum
aviso do sistema sai para quem está DESLIGADO no cadastro de colaboradores —
nem por Telegram nem por WhatsApp. A mensagem não sai e fica no registro como
**BARRADO**, com o nome de quem foi e a data da saída. Nada em silêncio.

**⚑ ONDE A TRAVA MORA, e por que ali:** em `notificador.notificar` e nos dois
atalhos (`enviar_telegram`, `enviar_whatsapp`). São **sete** módulos chamando o
notificador — ERP, ponto, Análise de SPs, BaixaBradesco, ProcessarNovaSP,
ValidaSP e o bot. Trava espalhada por sete lugares é trava que um deles
esquece.

**⚠️ O QUE ELA NÃO BARRA, E ISSO RESOLVE A RESSALVA QUE EU TINHA LEVANTADO:** o
robô **respondendo** a quem pede. O contracheque pelo Telegram sai por
`telegram_bot._tg_enviar`, que **não passa pelo notificador** — então quem
acabou de sair continua conseguindo pedir o último contracheque. A trava barra
o que a EMPRESA MANDA; não barra a pessoa procurando a empresa. Os dois pedidos
dele (bloquear, e não deixar a pessoa sem o contracheque) caem em lados
diferentes dessa linha, e por isso não há conflito.

**A ordem das perguntas é o que evita barrar quem não devia**, e é a parte com
mais teste:

1. Esta pessoa está **ativa em algum lugar** (colaborador não desligado OU
   operador do ERP ativo)? Se sim, **não barra**. Cobre o parceiro da obra e o
   contador (operam o sistema e não são colaboradores) e o **recontratado** cujo
   vínculo antigo ficou na tabela.
2. Só então: existe colaborador **DESLIGADO** com este CPF ou telefone? Barra.
3. Não achou ninguém? **Não barra.** Fornecedor, contabilidade, número que não é
   de colaborador — barrar o desconhecido fecharia metade dos avisos.

**A chave está na tela** (Mensagens › Tipos e canais › "Quem saiu da empresa"),
para o dia em que ele precisar avisar alguém que já saiu, sem esperar código
novo. Desligar pede confirmação, e a tela avisa em vermelho enquanto estiver
desligada.

### ⚑ A FICHA DA PESSOA PASSOU A RESPONDER "POR QUE NÃO RECEBE?"

Ele: *"a partir do cadastro da pessoa, a gente conseguir ver as mensagens para
aquela pessoa. Não sei se vai clicar no canto e abrir alguma coisa. Porque tem
uma determinada pessoa que está cadastrada e ele está relatando que não está
recebendo mensagem. E eu não consigo nem entender, a princípio. (…) Precisa ter
um ambiente."*

**O bloco já existia** — aba **Mensagens** na ficha da pessoa, em Pessoal, e na
ficha única do ponto, o mesmo código no `erp_base.html`. Ele não achou, e
achando não resolveria, por três buracos:

1. **O motivo estava no banco e não na tela.** O sistema já guardava, em
   português, por que a mensagem não chegou — *"a pessoa bloqueou o robô da BWS
   no Telegram (ela precisa desbloquear e tocar em Iniciar)"*, *"o Telegram não
   acha esta conversa"*. A coluna mostrava o TEXTO da mensagem e **não o
   `detalhe`**. A resposta que ele procurava estava gravada e escondida. **É o
   conserto mais importante desta rodada.**
2. **Não havia veredito.** A ficha dava pedaços. Agora conclui, com o **mesmo**
   `diagnosticar()` da tela de gestão — há teste provando que as duas nunca
   discordam.
3. **Não havia como testar na hora.** Agora tem **"Mandar um teste agora"**: em
   vez de deduzir pelo histórico, manda uma e mostra o que o Telegram
   respondeu. Usa o mesmo endereço do teste da tela Mensagens, não um segundo
   caminho de enviar.

Mais o **ID do Telegram** e o número confirmado, na própria ficha.

### ⚠️ A pergunta dele que precisa ficar registrada

> *"Eles são colaboradores, né? Se não for colaborador, ele desliga automático,
> né?"*

**O CADASTRO não se desliga sozinho — mas O ENVIO passou a ser barrado**, e são
coisas diferentes que vale não confundir:

| | O que acontece |
|---|---|
| **O cadastro** (a linha em `telegram_cadastros`) | continua ativo. Quem saiu cai em "Cadastros a conferir", com um botão de desligar. **Isto é de propósito:** é esse cadastro que deixa a pessoa pedir o último contracheque ao robô |
| **O envio** (o que a empresa manda) | **barrado**, desde a decisão dele de 17/11 — ver a seção da trava, acima |

Quem é desligado da empresa sai da lista de gestão, mas o Telegram dela
continua ligado e ela cai em **"Cadastros a conferir"**, com um botão de
desligar.

O motivo de não ser automático: **quem acabou de sair ainda costuma precisar do
último contracheque pelo robô.** Cortar o Telegram no momento do desligamento
tiraria isso dela — e o robô entrega contracheque a quem pede, não é aviso que
a empresa manda. A tela agora explica isso em voz alta, no próprio cartão.

Se ele decidir que quer automático, é uma mudança pequena, **mas é decisão
dele** e tem esse custo junto.

---

## Como esta memória nasceu — 05/10/2026

O dono abriu um chat para estas aplicações e pediu duas coisas:

1. **Trazê-las para o mesmo jeito de trabalhar das outras áreas** — um chat
   por área, memória no repositório, evolução pelo Claude Code.
2. **Uma análise, com cautela, sobre juntar as três numa só** ("dentro do
   chatbot ter o gateway do Telegram e o gateway do WhatsApp"), sem quebrar
   nada.

E deixou claro o que quer no fim: **usar o WhatsApp para algumas coisas e
manter no Telegram o chatbot e os envios que já existem lá.**

Os dois arquivos foram escritos **a partir do código, lido de ponta a ponta**
(cerca de 3.300 linhas nas três pastas, mais o notificador e os seis módulos
que falam com o WhatsApp). O que está no mundo fora do repositório — o que há
nas variáveis do Render, se a Evolution foi instalada, se o Z-API continua
contratado, para onde o Make aponta — **não foi possível conferir daqui**, e
virou pergunta (abaixo).

**Antes desta sessão a área não tinha memória nenhuma:** o `CONTEXTO.md` dizia
"ainda não documentado aqui" para o `telegram` desde julho, e "detalhar quando
precisar mexer" para o `chatbot`. O histórico do git também não ajuda: as três
pastas entraram no repositório num commit só (29/09/2026), então **não há
registro de quando cada coisa foi escrita nem por quê** além dos comentários
no próprio código.

---

## 17/11/2026 — "Falhou" passa a dizer POR QUÊ

O dono viu dois avisos da baixa Bradesco como "Falhou" no Telegram (13/11 e 16/11) e perguntou o motivo. A tela não
sabia: o robô recebia a resposta do Telegram, escrevia só no log do servidor e mandava "falha no envio" ao registro.
Agora `_tg_enviar` guarda a recusa traduzida (bloqueou o robô, conta apagada, conversa que não existe mais, excesso de
mensagens) e o notificador a anota na coluna de detalhe. Recusa definitiva (403, chat não encontrado) não é mais
repetida três vezes. "Sem destinatário" continua sendo outra coisa: a pessoa não tem cadastro.

## 14/11/2026 (tarde) — REGRA RÍGIDA, FIM DAS PLANILHAS, PAINEL E A FICHA DA PESSOA

O dono perguntou se o número do Telegram era conferido com o do cadastro. Era,
mas com duas brechas: o CPF digitado cadastrava mesmo sem o número bater, e o
link do convite que eu tinha acabado de fazer aceitava outro chip. Decisão dele:
*"ser rígido. Se a pessoa não tiver o telefone batendo com o do cadastro, ele
tem que atualizar o telefone do cadastro. E isso tem que solicitar o DP.
Eliminar essas planilhas (…) deixar tudo funcionando com os dados que nós temos
dos colaboradores do DP (…) embutir o ID do Telegram no cadastro de cada um (…)
uma espécie de dashboard com monitoramento, com o tipo de mensagem, para quem e
o que, com filtragens na sidebar (…) com gráficos (…) por dia, por período, por
horário."* E: *"você já cruza as informações, vê se tem alguém que está faltando.
Acredito que você consegue acessar a base de dados."*

**PUBLICADO em 14/11/2026, com o "pode" do dono** ("estamos migrando do Make e
Pipefy para o ERP; se der problema depois resolveremos"). Falta ele apertar
"Aplicar atualizações do banco" (103) e "Migrar da planilha agora".

**Feito:**
1. **Regra rígida no robô**: número diferente do cadastro não cadastra; CPF
   digitado não cadastra; troca de número só se o novo estiver no cadastro. A
   pessoa é mandada ao DP e a tentativa entra na **fila do DP** (tabela nova
   `mensageria.telegram_tentativas`, na própria migração 103).
2. **Fim das planilhas**, com uma chave só: o botão **Migrar da planilha**.
   Ele copia a aba TelegramID cruzando com o ERP (confere / telefone diferente /
   fora do ERP) e guarda o relatório. Depois dele: o robô só reconhece e grava
   pelo ERP; a busca do chat dos avisos só olha o ERP; o contracheque do Telegram
   e o do chatbot de WhatsApp leem o colaborador do ERP; "Pendências Telegram"
   virou a fila do DP. Antes dele, tudo segue como era — publicar não muda nada
   até alguém apertar.
3. **Painel** (primeira aba do módulo): filtros na barra da esquerda, números do
   topo, gráficos por dia, hora e dia da semana, tipos, pessoas e as últimas
   mensagens com o texto.
4. **A ficha do colaborador** ganhou a aba **Telegram e mensagens** (Pessoal ›
   Colaboradores e a ficha única do ponto).
5. Na aba Cadastro do Telegram: a fila do DP, quem está sem telefone, o aviso
   de Telegram com número diferente, e o relatório da migração.

**O cruzamento que o dono pediu NÃO foi feito por mim:** este contêiner não
alcança o banco de produção nem a planilha (sem credenciais, e não deve ter). Ele
roda NO SERVIDOR, quando alguém aperta "Migrar da planilha", e o resultado fica
na tela. É o mesmo cruzamento, com os dados de verdade.

**Decisões minhas, com o motivo:**
- Quem estava na planilha com o telefone diferente do ERP **entra ativo** e vai
  para a lista do DP acertar — cortar quem já recebe não era o objetivo. A regra
  rígida vale para cadastro novo e troca de número. Se o dono quiser rígido
  também para esses, é desligar na tela, um a um, ou eu mudo a migração.
- Quem estava na planilha e não é mais colaborador ativo **não entra**.
- O "ID do Telegram" não virou coluna nova na tabela de colaboradores: fica na
  tabela do cadastro do Telegram, ligada ao colaborador, e APARECE na ficha dele.
  Assim o ERP não ganha coluna que só a mensageria usa, e o operador (quem entra
  no sistema) também pode ter Telegram.
- O painel é a primeira aba do módulo, porque é o que mais se abre.

**Verificado:** suíte inteira com banco de verdade; fluxo com banco: migração
(1 confere, 1 telefone diferente, 1 fora), número errado recusado e na fila do
DP, CPF recusado, DP acerta o telefone e o cadastro passa, contracheque pelo ERP,
e depois da migração nenhuma planilha foi tocada (o teste falharia). Telas
fotografadas (painel com 420 mensagens de duas semanas, cadastro, ficha).

### O que está pendente AGORA (pelo dono) — substitui a lista abaixo
1. "Pode" para publicar; **apertar "Aplicar atualizações do banco"** (103) no
   mesmo momento. Publicar sozinho não muda o robô: ele continua nas planilhas.
2. **ERP › Mensagens › Cadastro do Telegram › "Migrar da planilha agora"**, e ler
   o relatório: quem tem telefone diferente (o DP acerta) e quem ficou de fora.
3. Ver a lista "Colaboradores sem telefone no cadastro" — essas pessoas não
   conseguem se cadastrar até o DP preencher.
4. Dizer se algum cenário do Make lê a aba TelegramID direto (sem chamar o
   sistema): se sim, ele precisa passar a usar o `/telegram/enviar`.

## 14/11/2026 — O CADASTRO DO TELEGRAM VEIO PARA O ERP, e quem não recebe é convidado pelo WhatsApp

**O pedido**, nas palavras do dono: *"tem muita gente fazendo solicitações, mas
não está recebendo mensagens porque não tem cadastro no Telegram (…) o
mensageria identifica que a mensagem não foi entregue, aí ele manda uma
mensagem no WhatsApp explicando (…) que ela precisa fazer o cadastro (…) essa
questão dessa planilha, trazer para dentro do sistema também, e a gente
visualizar esse cadastramento dentro do mensageria."* Quem pode: *"os
colaboradores (…) que têm telefone"*. E, no meio do trabalho: *"na primeira
mensagem que não dá certo, a gente encaminha o WhatsApp. Mas não a cada
mensagem que der errada (…) depois de algumas outras mensagens, aí manda mais
uma (…) senão a gente pode correr o risco de ser banido de novo."*

**Feito no ramo `claude/amazing-wright-f8g0bm`** (não publicado):

1. **Aba Cadastro do Telegram** em ERP › Mensagens: quem pode se cadastrar,
   quem tem e quem não tem, quantas mensagens não chegaram em 30 dias, o último
   convite (automático ou pela tela, se abriu o link, se se cadastrou), convidar
   um ou até 50, desligar um Telegram, e "Cadastros a conferir" (Telegram que
   não bate com ninguém do ERP). Configuração do convite na mesma aba.
2. **Migração 103 do ERP**: `mensageria.telegram_cadastros` e
   `mensageria.convites`; o tipo `telegram.aviso_cadastro` passa de Desligado
   para Só WhatsApp (só se ninguém mexeu nele na tela).
3. **O convite automático** (primeira falha; depois só após mais 5 falhas E 7
   dias; no máximo 3 por pessoa) pelo notificador e pelo `/telegram/enviar`.
4. **O robô**: acha a pessoa no ERP antes das planilhas; grava no banco e na
   planilha; entende o link pessoal (`/start c_<código>`) antes do lote do
   Análise de SPs; aceita o número de outro chip quando veio de um convite;
   a planilha fora do ar não derruba mais um cadastro já gravado no ERP.
5. **O registro** passou a anotar o que chega pelo `/telegram/enviar`.
6. As perguntas que isto responde entraram no `erp/PERGUNTAS.md` (3z-quater).

**Verificado:** suíte inteira com banco de verdade (Postgres local descartável
neste contêiner), e o fluxo de ponta a ponta com banco: mensagem perdida → um
convite (a segunda perdida logo depois não gera outro) → link → número de outro
chip → cadastrado → a mensagem seguinte chega pelo Telegram. Tela fotografada.
**Não verificado:** envio real pelo Z-API e pelo Telegram (sem credenciais aqui).

**Decisões tomadas por mim, com o motivo** (o dono pode trocar):
- Números das travas: 5 mensagens, 7 dias, 3 automáticos por pessoa. Pela
  tela: um por dia por pessoa, até 50 por vez com 20–45 s entre eles.
- Convidar e trazer a planilha é do Administrador (`configurar_mensagens`);
  Diretor financeiro e DP só veem. Se o RH for convidar, é dar a seção a ele.
- Link pessoal com o número ainda confirmado no Telegram: o link facilita, o
  número prova. Vale 30 dias e é de uso único.

### O que está pendente AGORA (pelo dono)
1. "Pode" para publicar; ao juntar, **apertar "Aplicar atualizações do banco"**
   (a 103) no mesmo momento.
2. Em ERP › Mensagens › Cadastro do Telegram, apertar **Trazer da planilha
   TelegramID** uma vez. Até lá, quem já tinha Telegram aparece como "não tem" —
   e o convite automático NÃO vai para essas pessoas, porque o robô ainda acha o
   cadastro delas na planilha.
3. Conferir que a chave geral do WhatsApp está ligada (aba Tipos e canais) e ler
   o texto do convite.

## 31/10/2026 — uma situação nova no registro, vinda do chat do Ponto: "Barrado na origem"

O dono, no chat do Ponto: *"preciso que essas mensagens mesmo que bloqueadas apareçam no mensageria, pq assim tenho
como resolver a pane e visualizar a tentativa"* (uma pessoa pedia o PIN e não recebia, e o teste da tela Mensagens ia).
- O **ponto** passou a anotar no registro (`mensageria.envios`, por `notificador._registrar`, `origem = "ponto"`) o que
  ele mesmo segura antes do WhatsApp: **"Sem destinatário"** (SEM_DESTINO, já existente) quando não há celular com DDD
  no cadastro; **"Barrado na origem"** (BARRADO, novo) quando o CPF não foi achado, a pessoa está desligada, ou passou
  do teto de pedidos (código de acesso: 3 por hora; QR: 3 por dia). O detalhe diz o motivo.
- Aqui, só a tela: a situação "Barrado na origem" no filtro e na etiqueta (`templates/mensagens.html`). Nada mudou na
  regra, nos tetos nem na política.
- O que é decidido aqui já era anotado (enviada, falhou, tipo desligado, teto do WhatsApp).

## 29/10/2026 — um tipo novo no catálogo, vindo do chat do Análise de SPs: "Encaminhar SP"

- O dono pediu que a janela Encaminhar (Solicitações e Lote) ENVIE a mensagem, em
  vez de abrir o WhatsApp de quem clica. O envio passa pelo `notificador` com a
  finalidade `analisesps.encaminhar` (módulo "Análise de SPs", política
  **Só WhatsApp**): obedece à chave geral do WhatsApp e ao teto da tela, e fica no
  registro. Com a chave geral desligada, NÃO sai — a janela manda ligar aqui.
- Só a linha no `CATALOGO` (`core.py`) e o teste do catálogo; nada mais desta área
  mudou. Detalhes: `app/apps/analisesps/HISTORICO.md`, leva 243.

## 28/10/2026 — um tipo novo no catálogo, vindo do chat do Ponto: "Pedido do ponto negado"

Mudança pequena, feita pelo chat do Ponto e registrada aqui porque o catálogo é desta área: a
linha `ponto.pedido_negado` em `mensageria/core.py` (política "Só WhatsApp", como todo tipo do
ponto, pela decisão de 05/10/2026). É o aviso à pessoa — e a quem pediu por ela — de que o
ajuste, atestado ou licença foi negado, com o motivo (`ponto/core/negativas.py`). Sai pela fila
do ponto, no ritmo dela; a mensageria decide o canal como para os outros tipos. Sem o WhatsApp
ligado na tela Mensagens, não sai — e o aviso no aplicativo continua valendo. O teste
`test_a_fila_do_ponto_diz_o_tipo_de_cada_mensagem` passou a conferir também que todo tipo da
fila do ponto está no catálogo.

## 08/10/2026 — o robô do Telegram passou a alimentar o lote do Análise de SPs

Mudança feita pelo chat do Análise de SPs, com o "pode" do dono para mexer no
robô. O que mudou AQUI: o webhook (`telegram_bot.telegram_webhook`) pergunta
primeiro ao `analisesps.telegram_lote.receber` se a mensagem é dele —
`/start lote_<código>` (o link de ligar, gerado na tela Lote) ou texto com
número de SP (10 dígitos) vindo de conversa ligada. Se for, responde e para;
se não, o robô segue o caminho de sempre (cadastro, contracheque). Um erro do
Análise de SPs vira uma frase ao usuário e nunca derruba o robô
(`_lote_analisesps`). CPF (11 dígitos) não é confundido com SP. O motivo, o
desenho e os testes estão no `analisesps/HISTORICO.md` (leva 200).

## Onde o trabalho está

**05/10/2026, noite — a TELA MENSAGENS está PUBLICADA** (junção `25cf488`, com o
"pode" do dono; suíte verde local e no GitHub Actions com banco). O dono disse "pode fazer assim, vamos criar essa tela de
mensageria, vamos para frente", com três condições: não mexer em nada que
impacte o Análise de SPs e o Make; começar usando o WhatsApp pelo ponto; e
testar. O que foi feito:

1. **Módulo `mensageria` com código** (`core.py`, `gestao.py`, `db.py`, tela
   `templates/mensagens.html`), pendurado no ERP como o ponto: menu
   **Mensagens**, abas *Tipos e canais* e *Enviadas*. Ações `ver_mensagens`
   (Administrador, Diretor financeiro, DP) e `configurar_mensagens`
   (Administrador); seção `adm_mensagens`; **migração 083 do ERP** (schema
   `mensageria`: `tipos`, `envios`, `parametros`, e as seções nos perfis).
2. **Política por tipo** (Só Telegram · Telegram, WhatsApp para quem não tem ·
   Só WhatsApp · Desligado), **chave geral do WhatsApp** (nasce desligada) e
   **teto** por hora/dia para a empresa inteira, com aviso aos ADMIN por
   Telegram uma vez por hora. **Registro** de 90 dias de tudo que o
   notificador tentou, inclusive o que não saiu e por quê.
3. **O notificador obedece à tela.** Com `finalidade=` e a mensageria no
   banco, a política manda; sem ela (antes da 083, sem banco, módulos
   antigos sem tipo), valem as variáveis como antes — nada muda para o
   Análise de SPs, a baixa Bradesco, o ValidaSP, o ProcessarNovaSP e o Make,
   que não foram tocados. Os envios deles ainda assim aparecem no registro
   como "sem_tipo".
4. **O ponto e o ERP dizem o tipo de cada mensagem** (`ponto.qr`,
   `ponto.codigo_acesso`, `ponto.mosaico`, `ponto.aviso_foto`,
   `ponto.resumo_dia`; `erp.titulo_pago`, `erp.encaminhamento`,
   `erp.agente_cobranca`, `erp.pergunta_agendada`, `erp.teto_ia`,
   `erp.insumos`). A fila do ponto só liga se a mensageria liberar o QR por
   WhatsApp. Mudança de UMA linha em cada chamada do ERP.
5. **A Evolution saiu** (detalhe mais abaixo).
6. **Testes**: `tests/test_mensageria.py` (sem banco) e
   `tests/test_mensageria_banco.py` (com banco; roda no GitHub Actions — este
   contêiner não tem Postgres). A suíte inteira rodou e o monorepo sobe.

**A tela foi testada aqui só por código** (as páginas abrem com sessão dublada,
as rotas negam quem não pode, a decisão e o teto têm teste). **Não foi aberta
num navegador com banco de verdade** — isso é o passo 3 do dono, abaixo.

### O que está pendente AGORA

**Pelo dono, nesta ordem:**

1. ~~Dizer "pode"~~ — feito; publicado em 05/10/2026.
2. **Agora**, ERP › Configurações › "Aplicar atualizações
   do banco" (a **083**). Até apertar, a tela Mensagens abre e explica o que
   falta, e os envios seguem as variáveis (WhatsApp desligado).
3. Abrir **ERP › Mensagens**: conferir que os tipos aparecem, que o ponto está
   "Só WhatsApp", **ligar a chave geral do WhatsApp** e mandar uma mensagem de
   teste para o próprio celular, pelos dois canais. Depois pedir um QR Code ou
   o código do PIN pela tela do ponto e conferir na aba *Enviadas*.
4. A variável `NOTIFICAR_WHATSAPP_PONTO` que foi sugerida de manhã **não é
   mais necessária** — a tela substitui. `NOTIFICAR_WHATSAPP=0` pode ficar: só
   vale quando a mensageria não alcança.

**Próximos passos de código (ordem sugerida):**

- **O cadastro do Telegram no ERP** (entrega 2 do plano): o bot reconhecer a
  pessoa pelo cadastro do ERP e gravar o id do chat lá, com a planilha
  `TelegramID` como reserva na transição. Hoje "Só Telegram" para quem não se
  cadastrou vira "sem destinatário" e o ERP não sabe quem falta.
- Quando os módulos antigos forem desligados, a camada das variáveis e os
  envios próprios de Z-API deles somem junto.

---

## Como a tarde começou — 05/10/2026, tarde: o dono respondeu, e a área ganhou código

**O dono respondeu, e a área ganhou código.** As respostas,
nas palavras dele: o Z-API está ativo; `NOTIFICAR_WHATSAPP` está em `0`; a
Evolution "eu nem sei o que é isso (…) vamos excluir"; o Z-API bloqueava
porque eram muitas mensagens, por isso os avisos migraram para o Telegram e o
WhatsApp ficou em poucos cenários do Make; e o ponto precisa de WhatsApp, mas
no teste dele "não chegou nada". As variáveis que existem no Render (só os
nomes): `NOTIFICAR_TELEGRAM`, `NOTIFICAR_WHATSAPP`, `TELEGRAM_BOT_TOKEN`,
`TELEGRAM_SECRET_TOKEN`, `ZAPI_API_TOKEN`, `ZAPI_CLIENT_TOKEN`,
`ZAPI_INSTANCE_ID`, `CHATBOT_MASTER_PHONE`, `CHATBOT_WEBHOOK_SECRET`.
**Não existe** `ZAPI_INSTANCE_TOKEN`, nem variável da Evolution, nem
`TELEGRAM_BOT_LINK` (vale o padrão `t.me/bwsconstrucoesbotbot`).

O que foi feito, no ramo `claude/amazing-wright-f8g0bm` (não publicado):

1. **A Evolution saiu.** A pasta `whatsapp_gateway/` foi apagada e o
   `app/main.py` deixou de registrá-la (18 blueprints). Era isto: uma
   alternativa ao Z-API, de código aberto, que rodaria como um segundo
   serviço no Render; o gateway era a peça que faria o Make falar com ela sem
   mudar de endereço. Nunca saiu do plano, ninguém a usava, nenhuma variável
   dela existia. Código morto com cinco rotas públicas só confunde.
2. **O WhatsApp do ponto não chegava por DOIS motivos, e os dois estão
   tratados.** O ponto conferia o token pelo nome `ZAPI_INSTANCE_TOKEN`, que
   não existe no Render — então a fila de QR Code nem ligava, e o código do
   PIN saía com "não configurado". E, mesmo que ligasse, `NOTIFICAR_WHATSAPP=0`
   calaria tudo. Agora o notificador aceita os dois nomes de token, lê as
   credenciais a cada chamada, e o ponto pergunta a ele.
3. **Liga/desliga por finalidade.** `NOTIFICAR_WHATSAPP_PONTO=1` liga o
   WhatsApp só para o ponto, com o geral em `0`. Vale para qualquer canal e
   qualquer finalidade (`NOTIFICAR_<CANAL>_<FINALIDADE>`); a decisão fica num
   lugar só, o `notificador.py`. O aviso "cadastre-se no Telegram" que saía
   por WhatsApp sem olhar botão nenhum passou a obedecer também
   (`AVISO_CADASTRO_TELEGRAM`).
4. **Primeiros testes da área**, `tests/test_notificador.py` (12 casos). A
   suíte inteira passou (o `main.py` mudou, então rodou tudo), e o monorepo
   sobe.

### O que está pendente AGORA

**No Render, pelo dono (nada disso dá para fazer daqui):**

1. Criar a variável **`NOTIFICAR_WHATSAPP_PONTO` = `1`**. Sem ela, mesmo
   depois de publicar, o ponto continua calado — e é o certo: a geral está em
   `0` de propósito.
2. Publicar o ramo (juntar na `main`), com o "pode" dele. Não há migração de
   banco.
3. **Testar de novo o envio do ponto** — pedir um QR Code ou o código do PIN
   pela tela do ponto. Se não chegar, os lugares para olhar, nesta ordem: a
   tela de gestão do ponto diz "WhatsApp configurado"? (é o `whatsapp_pronto()`),
   o `resultado` da fila `ponto.envios` (mostra a resposta do Z-API), e a cota
   do Z-API.

**Cuidado que continua valendo, dito pelo dono:** o Z-API bloqueia pelo
volume. A fila do ponto já tem ritmo (30–90 s entre mensagens, 40/hora,
200/dia, seg.–sáb. 7h30–17h30). Ligar outras finalidades no WhatsApp é
decisão caso a caso, e cada uma ganha a sua variável.

**Próximo passo de código (decisão tomada, execução pendente):** unificar no
notificador os envios próprios de Z-API do `validasp`, `baixabradesco`,
`emissaonf` e `chatbot`, dando a cada um a sua finalidade. Hoje eles obedecem
só à variável geral e cada um tem a sua cópia do envio. É mudança em quatro
áreas de uma vez; vale um pedido próprio, com os testes de cada módulo.

---

## Como a sessão começou — a leitura (05/10/2026, manhã)

O que o dono acreditava sobre as aplicações e o que o código dizia divergiam
em três pontos, e isso foi corrigido antes de decidir:

| O dono lembra | O que o código mostra |
|---|---|
| "O chatbot usa o Telegram" | O **chatbot é de WhatsApp** (Z-API). O Telegram tem uma **cópia** do fluxo de contracheque dentro do `telegram_bot.py`, que importa os módulos do chatbot e troca só o envio |
| "Tem algo em algum canto que desativa o WhatsApp, e acho que está desativado" | O botão é a variável **`NOTIFICAR_WHATSAPP=0`** no Render. Ela desliga o WhatsApp no notificador, no ValidaSP, no BaixaBradesco, na emissão de NFS-e e no ponto. **Não** desliga as respostas do chatbot nem o aviso "cadastre-se no Telegram" — esses dois não olham a variável. Se está em `0` hoje, só o Render diz |
| "São três aplicações separadas que trabalham juntas" | São **quatro peças**, e a quarta é a mais usada: o `notificador.py`, importado por seis módulos. E o gateway **não trabalha com ninguém** por enquanto: nenhum módulo Python o chama, e ele só tem efeito se a Evolution estiver no ar e o Make apontar para ele |

### As perguntas feitas ao dono (respondidas no mesmo dia — ver acima)

1. **O Z-API continua contratado e ativo?** Todo envio de WhatsApp do
   repositório passa por ele. Se foi cancelado, "usar o WhatsApp" começa por
   escolher outro provedor (ver análise).
2. **Qual destas duas variáveis existe no Render: `ZAPI_API_TOKEN`,
   `ZAPI_INSTANCE_TOKEN`, ou as duas?** São dois nomes para o mesmo token.
   O chatbot, o ValidaSP, o BaixaBradesco e a emissão de NFS-e leem a
   primeira; o notificador, o ponto e o aviso do Telegram leem a segunda.
   **Se só uma existir, metade dos envios de WhatsApp falha em silêncio** —
   e o ponto (QR Code, PIN) está nessa metade. A resposta é olhar a tela de
   variáveis do Render; o nome basta, **o valor não entra no chat**.
3. **`NOTIFICAR_WHATSAPP` está em `0` hoje?** Mesmo lugar.
4. **A Evolution API foi instalada como segundo serviço no Render?**
   `WHATSAPP_GATEWAY_INSTANCES` foi preenchida? Algum cenário do Make já
   aponta para `aplicacoes.bwsconstrucoes.com.br/instances/...`? Em julho isso
   estava "pendente"; não há registro posterior.
5. **O webhook do Z-API ainda aponta para `/api/chatbot/webhook`?** Ou seja:
   alguém ainda pede contracheque pelo WhatsApp, ou isso já migrou de vez para
   o Telegram? Decide se o chatbot de WhatsApp é algo a manter ou a aposentar.
6. **Quais coisas vão para o WhatsApp?** Hoje a escolha é por módulo, no
   código (tabela do `README.md`), e o botão `NOTIFICAR_WHATSAPP` é **um só
   para tudo**. "Algumas coisas pelo WhatsApp" exige dizer quais: QR e PIN do
   ponto (já são só WhatsApp), aviso de título pago (hoje só Telegram),
   falhas da baixa, nota emitida, validação de SP…

---

## A análise: juntar as três numa só?

Pedida pelo dono em 05/10/2026. Resposta curta: **juntar as pastas é possível
e não exige mudar nenhum endereço externo — mas é a mudança que menos resolve
o que ele quer.** O que desorganiza a área não é haver três pastas; é haver
**seis códigos de envio de WhatsApp**, **dois nomes para o mesmo token**, **um
botão só** para ligar e desligar tudo, e **um gateway sem ninguém do lado de
dentro usando**.

### O que um "juntar" físico mudaria, e o que não mudaria

- **Endereços externos não precisam mudar.** O Z-API, o BotFather, o Make e a
  Evolution apontam para rotas (`/api/chatbot/webhook`, `/telegram/webhook`,
  `/telegram/enviar`, `/instances/...`). Um blueprint pode mudar de pasta e
  manter as rotas iguais. Então mover código **não** obriga a reconfigurar
  nada fora — a preocupação do dono com "alterar redirecionamentos" não se
  confirma, desde que as rotas sejam preservadas à risca.
- **O que quebra ao mover são as importações internas.** O notificador importa
  funções privadas do `telegram_bot` (com underline, isto é, não feitas para
  serem importadas); o Telegram importa cinco módulos do chatbot; seis
  módulos importam o notificador; e a emissão de NFS-e chama `/telegram/enviar`
  por HTTP com a URL **gravada no código**. É tudo rastreável e a suíte não
  cobre nada disso — um nome errado só aparece em produção, na hora de
  enviar.
- **O ganho é só de arrumação.** Uma pasta em vez de três. Nenhum
  comportamento muda, nenhuma pergunta do dono é respondida.

### O que realmente organiza (recomendação)

A separação que faz sentido não é por aplicativo, é por **papel**:

| Papel | Hoje | Como deveria ser |
|---|---|---|
| **Canal** — como se fala com o WhatsApp e com o Telegram | WhatsApp em 6 lugares; Telegram em 1 (bem feito) | **Um** lugar para cada canal. Todo mundo chama "mande isto para este telefone" e não sabe se por trás é Z-API, Evolution ou outro |
| **Conversa** — o que o bot diz e pergunta | O "cérebro" no `chatbot/`, uma cópia do fluxo dentro do `telegram_bot.py` | Um fluxo só, que recebe "chegou esta mensagem de fulano por este canal" e responde pelo mesmo canal |
| **Avisos** — quem recebe o quê e por onde | Decidido no código de cada módulo + um botão global | Uma regra por **tipo de aviso** (QR do ponto, título pago, nota emitida…) dizendo o canal e se está ligado — e aí sim "WhatsApp para algumas coisas" vira configuração, não publicação |

Isso se faz **em fases, cada uma segura sozinha, sem mexer em pasta**:

1. **Primeiro, as respostas do dono** (lista acima). Sem saber o que está no
   Render e se a Evolution existe, qualquer mudança no envio é chute.
2. **Um envio de WhatsApp só**, dentro do `notificador.py`, aceitando os dois
   nomes de token e respeitando o botão; os seis módulos passam a chamar ele.
   É mudança de código em seis áreas — pequena em cada uma, mas **atravessa
   áreas** e precisa do teste de cada módulo. Ganha teste próprio (hoje não há
   nenhum). ⚠️ Efeito colateral a avisar: se hoje só um dos nomes de token
   existe no Render, metade dos envios está falhando em silêncio; aceitar os
   dois nomes **faz esses envios passarem a sair**. É bom — mas é mensagem
   chegando no celular de colaborador que hoje não chega, e o dono precisa
   saber antes.
3. **Botão por tipo de aviso** em vez de um global — o que o dono pediu de
   fato.
4. **Decidir o provedor de WhatsApp.** Se a Evolution está no ar, o gateway
   ganha um segundo cliente (o próprio notificador, além do Make) e o Z-API
   pode ser aposentado como estava planejado. Se não está, o gateway é código
   parado e a decisão é instalá-la ou removê-lo.
5. **Só no fim, e só se o dono quiser a arrumação:** mover as três pastas para
   uma (`app/apps/mensageria/`, esta mesma, que por enquanto só guarda a
   memória), mantendo todas as rotas. A essa altura as importações já
   estariam concentradas, e mover seria barato.

### O que ficou de fora de propósito

- Não se mexeu em código, nem nos consertos pequenos e seguros (aceitar os
  dois nomes de token, fazer o chatbot respeitar o botão): cada um deles **muda
  o que chega no celular de alguém**, e isso depende das respostas acima.
- Não se tentou falar com Z-API, Telegram, Evolution, Google ou Dropbox: a
  sessão não tem credenciais, e não deve ter.

---

## Decisões registradas

- **13/10/2026 — dois tipos novos no catálogo, do ponto (chat do Ponto):**
  `ponto.ronda` ("Ronda surpresa do vigia") e `ponto.ronda_perdida` ("Aviso de
  ronda perdida"), os dois nascendo "Só WhatsApp". São os primeiros que saem de
  MADRUGADA de propósito — a ronda surpresa do vigia noturno; poucas por noite,
  fora da fila com ritmo do QR. Só a linha do catálogo foi mexida aqui.

- **05/10/2026 — A área ganhou memória antes de ganhar código.** Mesma regra
  da emissão de NFS-e (21/09/2026): área sem `README.md`/`HISTORICO.md` não
  entra na tabela do `CLAUDE.md` apontando para arquivos que não existem. A
  memória vive numa pasta própria, `app/apps/mensageria/`, porque cobre
  quatro peças em quatro lugares — e porque, se um dia as pastas forem
  unidas, é para cá que vêm.
- **05/10/2026 — Recomendação: não juntar as pastas agora.** Motivos na
  análise acima. A decisão é do dono.
- **05/10/2026 — A Evolution foi removida, não guardada.** O dono não a
  reconheceu e pediu para excluir. Fica no git se um dia o Z-API bloquear de
  vez; o `CONTEXTO.md` §9 (10/07/2026) guarda o porquê da escolha original.
- **05/10/2026 — Liga/desliga por finalidade, não por módulo.** A variável
  leva o nome do uso (`PONTO`), não do módulo que envia, porque é assim que o
  dono pensa ("o ponto precisa de WhatsApp"). E fica no notificador, para
  que todo canal e todo uso obedeça à mesma regra. Variável ausente ou vazia
  = segue a geral, para não mudar comportamento de quem não pediu.
- **05/10/2026 — O token do Z-API tem um nome, `ZAPI_API_TOKEN`.** O outro é
  apelido aceito, não documentado como opção. Novo código lê o nome do Render.
- **05/10/2026 — A gestão é uma TELA, não variável.** Variável no Render é
  invisível: não se vê a lista, não se vê o que saiu. A tela mostra os tipos,
  decide por tipo, e o registro mostra o que aconteceu. As variáveis viram
  rede de segurança.
- **05/10/2026 — A mensageria mora no ERP, não numa função solta.** Porque é
  no ERP que tudo vai se concentrar (palavras do dono: "vamos concentrar e
  focar tudo no ERP"); os módulos antigos vão sumir e não ganharam adaptação.
- **05/10/2026 — Política por tipo, com a opção "Telegram; WhatsApp para quem
  não tem".** É a que gasta WhatsApp só com quem ainda não se cadastrou — o
  jeito de alcançar todo mundo sem alimentar o bloqueio do Z-API.
- **05/10/2026 — A chave geral do WhatsApp nasce DESLIGADA.** Mandar WhatsApp
  é escrever em sistema de terceiro, e o Z-API bloqueia; quem liga é o dono,
  na tela, com confirmação.
- **05/10/2026 — O aviso de teto vai aos ADMIN do ERP, não ao telefone master
  da variável.** O papel já existe no cadastro; e vai direto pelo Telegram,
  sem passar pela política, para nunca cair no próprio teto.
- **05/10/2026 — Os módulos antigos não foram tocados** (condição do dono:
  "não quero mexer em absolutamente nada que impacte no Análise de SPs, tudo
  que está no Make"). Eles continuam decidindo pelas variáveis; só o registro
  passou a vê-los.

---

## Incidentes conhecidos (do próprio código — sem data no `CONTEXTO.md`)

- **16/07/2026 — preview de link do Telegram disparava ações.** O robô do
  Telegram fazia um GET na URL para montar o preview e isso **executava links
  de ação de um clique** (validação/anuência de SP) antes de a pessoa clicar.
  Conserto: todo envio vai com preview desligado (`_tg_enviar`). Está só no
  comentário do código; registrado aqui para não se perder.
- **Loop de eco no bloqueio do chatbot.** Telefone bloqueado por CPF errado
  recebia resposta a cada nova mensagem, inclusive a callbacks de status do
  Z-API reentrando no webhook — gastava cota e girava em círculo. Conserto:
  bloqueado não recebe resposta nenhuma. Sem data.
- **Token do Dropbox guardado para sempre.** O chatbot usava um cache sem
  validade e, depois de ~4 h de processo de pé, todo download falhava com
  `401 expired_access_token`. Conserto: cache com expiração. Sem data.
- **Make quebrava JSON com aspas** na mensagem do `/telegram/enviar`.
  Conserto: a rota aceita formulário e upload, além de JSON, e destrava `\n`
  literal. Sem data.

## 27/11/2026 — (chat do Financeiro) tipo novo `erp.contrato_assinatura`

Política **WhatsApp**: leva o link do contrato de empreita e o código de 6
dígitos para quem assina — o empreiteiro, que é de fora e não tem o Telegram
do bot, e o colaborador que assina pela empresa. Decisão do dono: *"vai ser o
WhatsApp mesmo. WhatsApp e e-mail"*. Quem manda é
`app/apps/erp/core/titulos/contrato_assinatura.py`. Detalhe em
`app/apps/erp/HISTORICO_FINANCEIRO.md`, 27/11/2026 (2).
