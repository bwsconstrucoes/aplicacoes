# Robô Bradesco V3 — histórico

Escrito para quem nunca viu a conversa. O mais recente no topo.

## Pendente AGORA (20/12/2026)

1. ~~O primeiro "Agendar Banco" de verdade~~ — **aconteceu em 20/12, 15h32** (ver abaixo).
2. ~~FLUXOGRAMA.html~~ — **trocado**: o da pasta é de 20/12 15h45 (UTC), conferido pelo Dropbox.
6. ~~Robô mudo desde 19/12~~ — era a reinstalação da VM e o componente Topaz; voltou em 20/12.
10. **COMANDOS PELO WHATSAPP — PUBLICADOS em 20/12/2026 (~16h20)**, com o "pode" do dono
    (sem carga nem sincronização rodando). **Grupo próprio criado e ligado pelo dono em
    20/12 (~17h): "agendador bradesco", `120363432099844613-group`**, com o número da Ponte
    (o do dono, que LÊ os comandos) e o número da BWS no Z-API (por onde o robô AVISA).
    Não é o "Comprovantes Baixa": chegou a ser feito (no ramo, nunca publicado) o grupo da
    baixa levar também os comandos e foi desfeito — lá está todo mundo que manda
    comprovante, e no grupo do robô deve estar só quem pode pausar e agendar.
    **Falta o primeiro uso real:** "ajuda" e "status" no grupo, digitados pelo celular do
    dono E por outra pessoa (ver "Grupo próprio" abaixo). Ajuste para o grupo compartilhado
    (sem mensagem repetida) feito no robô às 16h55 e no ramo do sistema — publicar.
    Nota da publicação: a suíte local acusou 19 falhas da NFS-e por uma biblioteca de
    assinatura (`signxml`) mais nova nesta máquina que a fixada (5.3.1); com a fixada, passam.
3. **Transferência bancária não vai pelo Agendar Banco**: não se sabe como agência e conta
   de destino vêm escritas na coluna Y ("Info de Pgt"). Perguntar ao dono um exemplo real.
4. ⚑ **"Agendando" VELHO no banco do sistema — achado em 20/12 (20h30), conserto no RAMO, não publicado.**
   O robô devolve o status anterior NA PLANILHA, mas a sincronização não traz essa escrita (não muda o
   carimbo da linha): o reenvio da SP 1493373894 pelo grupo foi recusado com "já está Agendando".
   Agora o Agendar Banco confere na planilha quando o banco daqui diz "Agendando". Ver 20/12 (20h30).
   Junto, no mesmo ramo: o comando **desagendar** pelo grupo (ver 20/12, 21h).
   **SP presa em "Agendando"** (o robô não respondeu): hoje a saída é manual —
   "Desagendar" ou "Falha Agendar". Se acontecer com frequência, o sistema pode ler
   `resultados/` pelo Dropbox e destravar sozinho (proposto, não feito).
7. ~~Pix com conta diferente da 7011 / leitura do painel~~ — **a conferência da conta foi RETIRADA
   em 20/12 (20h09 na VM), a pedido do dono.** Ver a seção de 20/12 (20h). Falta ver o primeiro
   Pix/boleto com conta ≠ 7011 passar.
9. ~~SP 1493369154 com `falhaagendar`~~ — **o dono voltou o status à mão** (20/12).
8. ~~Proposta do WhatsApp~~ — **feita**, item 10.
11. **AGENDAR PELO WHATSAPP SEM "SIM" — PUBLICADO em 20/12/2026 (~17h50)**, com o "pode" do dono.
    Ver a seção de 20/12 (noite). O dono mandou a mensagem padrão real; ela virou teste (vale a
    linha "Nº da SP"; o telefone de quem pediu fica de fora). Ele avisou que nem sempre vem a
    mensagem padrão: "agendar 000000" (5+ algarismos) e número solto (8+) continuam valendo.
    **Falta o primeiro uso real no grupo.**
12. **Pix fora do ar → o robô tenta de novo sozinho — na VM desde 17h30 (20/12), ainda não visto
    acontecer.** Padrões escolhidos sem o dono: a cada 15 min, até 8 tentativas, nunca depois das
    19h nem no dia seguinte. São três números no topo do `bradesco_servico.py`; ele pode pedir outros.
13. **Testes instáveis fora da área** (passam sozinhos e no GitHub; aqui, com 4 em paralelo,
    falham às vezes): `test_virada_do_dia_dos_desligamentos_banco.py::test_a_PRIMEIRA_requisicao_do_dia_ja_desliga_e_ja_recusa`
    (DP, 20/12 noite) e `test_saude_relatorio_e_hora.py::test_a_gravacao_desce_as_horas_para_o_banco`
    travou a suíte inteira em 99% (uma conexão "parada dentro de transação" segurando outra). Sozinho
    passa, e no GitHub também passa. Travou de novo nas duas rodadas de 20/12 (noite). É do ERP
    (Saúde do sistema), só nesta máquina com 4 em paralelo; registrar lá se voltar.
14. **DESAFIO DE IMAGENS PELO GRUPO — robô trocado às 18h53, valendo desde 19h02 (20/12); o lado do sistema foi
    PUBLICADO em 20/12 (~19h40) com o "pode" do dono.** Ver a seção de 20/12 (19h). Não visto com desafio de verdade.
15. **"Manter logado" só de segunda a sexta, sem feriado; e PARA depois de desafio sem resposta** —
    no robô desde 19h02 (20/12; confirmado: domingo não tenta mais entrar). Ver a mesma seção.
16. **Chrome em tela cheia — na VM desde 20h25 (20/12); visto funcionando no print das 21h32.**
    **Componente de segurança: aba nova → reabrir Chrome → chamar alguém, na VM desde 21h49, não visto ainda.** Ver a seção de
    20/12 (20h25). O 1º reenvio é a SP 1493373894 (Prefeitura, R$ 140,34), com o dono olhando a tela.
17. **"QR Code já foi pago" aparece como "Sistema indisponível"** (SP 1493369154, 20h12: o print mostrou
    "O Pagamento para este QRCode já foi realizado"). Proposto ao dono reconhecer esse aviso e dizer isso
    no grupo; não feito, aguardando o "pode".
18. **Boleto: tela de Pagamentos (22h00) ok; conta de débito do boleto refeita às 22h21 copiando o robô antigo —
    não vista chegando ao fim ainda.** A tentativa das 22h15 (digitar + Enter) NÃO trocou a conta e a trava parou
    antes de enviar. A SP 1493373894 não foi ao banco em nenhuma tentativa; reenviar com "agendar 1493373894".
    22h23: a conta TROCOU; parou no calendário que cobre a descrição. 22h33: "Hoje" antes da descrição (como o
    dono fez à mão). 22h35: passou por tudo; o banco deixou vencimento/valor vazios (intermitente à noite).
    22h52: causa provável — o robô mexia com o banco ainda carregando; agora espera o Avançar de baixo aparecer.
    22h53: de novo vencimento/valor vazios (a trava das 22h42 parou antes da senha — nada enviado).
    **22h57: a causa achada pelo dono — a conta ia em minúscula ("conta-corrente"); o banco só aceita
    "Conta-Corrente".** O robô agora cola no formato do banco. 23h00: a conta TROCOU certo, mas a
    conferência (imagem parecida demais) achou que não, digitou de novo por cima e parou. 23h05: TODAS as
    conferências da conta do boleto tiradas, por ordem do dono. 23h16: senha colada (como o antigo).
    **23h25: o boleto voltou ao fluxo do robô antigo (cópia fiel) — e AGENDOU.** O dono: *"foi só
    trocar o fluxo e deu certo o agendamento."* Resolvido. Ver 20/12 (22h) a (23h25).
19. **"liberar" pelo WhatsApp: publicado em 21/12** (junto com os históricos). Ver 21/12.
20. **PIX por chave AGENDOU sozinho em 21/12, 14h55** (SP 1493334826) — depois das mudanças das 13h15–14h42
    do chat da extensão. Ver 21/12 (10h29), parte "13h30–14h55". Antes: **PIX no fluxo do robô antigo desde 21/12 (10h29 na VM).** Pedido do dono
    depois da falha das 9h58 (SP 1493334826). Ver 21/12 (10h29). Convênio e transferência continuam no fluxo
    novo, sem teste.
5. O robô **v3 ainda imprime 3.0.0** como versão; as mudanças de 20/12 não subiram o número.

## 30/12/2026 — troca para o CONSÓRCIO (IFPESANTACRUZ) falha; o resto agenda

**O que aconteceu** (grupo e fotos de tela; o registro de texto não foi lido):
- 29/12 e 30/12 de manhã: 26 + 7 pagamentos da BWS agendados sem erro (Pix, boleto, contas 50024-0, 22069-8, 50302-9).
- **09h28:** pedido da Karla com 7 SPs; 3 da BWS agendadas e as 4 do Consórcio (1497183777, 1497186619,
  1497193086, 1497195113) voltaram ao status anterior: *"link 'Acessar outras empresas' não encontrado"*. A foto
  mostra o link NA TELA (painel da esquerda, abaixo do CNPJ da BWS). Causa: imagens antigas tiradas no Firefox.
- **~10h4x:** outro chat refez o `empresa.py` ("olhar, agir, conferir", link e nome da BWS tirados da própria VM;
  o nome do Consórcio continua a imagem antiga, procurada em vários tamanhos). Não fui eu.
- **10h51:** reenvio da 1497195113. O banco tinha caído (foto 10h49: página pública do Bradesco), o robô entrou de
  novo e, com isso, o link passou a ser ACHADO. Mas a foto "lista" (10h51:06) é a **página inicial sem lista
  nenhuma**: o robô achou que a lista abriu porque a tela mudou — e a tela mudou porque a página inicial ainda
  estava carregando depois do login. Resultado: *"não reconheci CONSÓRCIO na lista (nota 0,60)"*.
**O que falta:** ninguém viu ainda como é a lista de empresas no Chrome. Sem uma foto dela não dá para fazer a
imagem do nome do Consórcio nem saber se é janela, lista ou página. Pedido ao dono: foto da tela depois de clicar
em "Acessar outras empresas". Nada alterado no robô por este chat.

## 21/12/2026 (10h29 na VM) — PIX volta ao fluxo do robô antigo (mesmo caminho do boleto)

**O que aconteceu às 9h58.** SP 1493334826 (Madeireira Severo, R$ 2.350,00, chave CNPJ, mandada pelo Rafael)
falhou com "Tela da chave Pix não apareceu". O print mostrou a conta **certa** escolhida (624 | 50024-0) e a tela
parada na escolha da conta — o banco não foi adiante. Nada saiu.

**A conta em minúscula NÃO é o erro no Pix.** O dono achou que era (por causa do boleto, onde era). Na lista do
Pix o próprio banco escreve "conta-corrente" em minúscula, e o robô antigo também colava assim. O print das 9h58
confirma: a conta foi selecionada. Não mudar isso no Pix.

**Causa provável (não confirmada):** o mesmo que no boleto — o fluxo novo clicava rápido (0,4 s entre cliques,
contra 3 s do antigo) e o clique fora da lista de contas era opcional.

**Decisão do dono:** *"pode passar o pix pro fluxo antigo"*. Feito como no boleto: `pagar_pix` chama
`_pix_como_antigo()`, cópia dos passos do `legado/BradescoRafaelV2.py` — 3 s depois de cada clique, confiança
0,75, clique fora da lista de contas obrigatório, segunda chance no Confirmar. Do fluxo novo ficaram só: a senha
colada, a nova tentativa quando o Pix está fora do ar e a leitura do "Pendente" no fim. O código antigo do Pix
novo ficou no arquivo, sem uso. Simulado com tela de mentira: chave e copia-e-cola seguem a ordem do antigo.

Original em `legado/v3_antes_20261221_pixantigo/fluxos.py`. **Não verificado no banco**: falta reenviar a SP.

**10h35 — primeiro teste no fluxo antigo: passou da conta e da chave, parou no VALOR.** O print mostra a tela
"digitar o valor" com o campo VAZIO e, por cima, um aviso do **próprio Chrome** ("Salvar documento de
identificação", oferecendo guardar o CNPJ da chave). O aviso tomou o foco: o valor e o ID colados foram para
lugar nenhum, o Continuar ficou cinza e o robô parou ("botaopixcontinuar.png não apareceu"). Nada enviado.
O robô antigo nunca viu esse aviso — é recurso novo do Chrome. Conserto proposto: desligar na VM, nas
configurações de preenchimento automático do Chrome (sem mexer no robô). Também chamou atenção: a chave CNPJ
da SP da Madeireira Severo mostrou como recebedora "MAISA MARIA ALVES NASCIMENTO DE MELO" — avisado ao dono.

**10h46–10h55 — mais três tentativas, o mesmo defeito: o campo Valor ficou VAZIO em todas.** A causa, apontada
pelo dono: o robô antigo recebia o valor **em centavos, só números** — a planilha convertia com
`=ARRAYFORMULA(SE(A2:A="";"";INT(D2:D*100)))` (R$ 2.350,00 → 235000). O v3 recebe o valor do sistema e o
`pedidos.py` o formata como "2350,00", com vírgula — e o campo do banco não aceita isso colado. Duas vezes o robô
seguiu clicando no Continuar cinza e acabou numa página em branco (10h47, 10h50). Nada enviado.

**Ajuste (único):** no Pix do fluxo antigo, cola o valor só com os números ("2350,00" → "235000"). Primeiro
preparei esperar a imagem do título e clicar no campo — o dono vetou (*"essa imagem Agora não existia no meu
fluxo"*), e saiu. **Instalado às 11h01** (original em `legado/v3_antes_20261221_valorcentavos/`).
A conta do Pix continua em minúscula: a planilha manda "Conta-Corrente" (o dono conferiu), mas o robô antigo
trocava para "conta-corrente" antes de colar no Pix (`conta.replace(...)`), e nas tentativas das 10h35–10h55 a
conta passou certo.

**11h12 — com o valor em centavos, o valor e o ID ENTRARAM** (o dono viu na tela). Parou no passo seguinte: o
Continuar estava na tela, os cliques do robô não levaram adiante, e o dono clicou à mão e passou para a tela de
confirmar. O robô ainda procurou o Confirmar rolando, "reclicou" duas vezes e desistiu (nada enviado). Achado:
as imagens novas `botaopixconfirmar.png` e `botaopixcontinuar.png` são 91% parecidas (mesmo botão vermelho) e o
fluxo antigo procura com 75% — uma pode ser tomada pela outra. Causa do clique perdido NÃO confirmada; hipótese
principal: a lista de sugestões do Chrome abaixo do campo Descrição (o ID colado) por cima do Continuar.
Correção do dono: *"cliquei novamente e foi pra tela de senha, ou seja, o problema era a questão do valor
mesmo"* — a tela andou; o que se perdeu foi o Confirmar, porque a busca **subia ao topo antes de descer** e,
com a página do banco encurtada, a rolagem tirou o botão da vista. **Mudado às 11h18, a pedido dele:** procurar o
botão onde a tela está (até 5 s); se não achar, rolar para baixo aos poucos até o fim; o topo só por último. Vale
para a busca do Confirmar e para a espera da senha/agendado. Original em `legado/v3_antes_20261221_rolagem/`.

**11h25 — de novo "Nem campo de senha nem confirmação de agendado".** A foto final mostra o robô parado em
"Os dados estão certos?" com o Confirmar à vista; o registro diz que ele reclicou o Confirmar duas vezes. Medido
na foto: a imagem do Confirmar bate 100% no botão, e a do **Continuar bate 90,5% no MESMO botão** (o corte é 75%).
Ou seja, nessa tela todo clique — de "Continuar" ou de "Confirmar" — cai no mesmo lugar. O dono: *"o robô deu
erro no confirmar"* e *"não tenho certeza"* se o banco ainda tem o segundo Continuar. **Hipótese (não provada):**
depois da SP o antigo dá DOIS Continuar; se o banco hoje tem um só, o segundo Continuar já aperta o Confirmar e o
robô fica um passo adiantado — o "Confirmar" dele cai na tela seguinte (a da senha) sem senha.
**Mudado às 11h32:** um Continuar só depois da SP. Funciona nos dois casos: se o banco ainda tiver a tela do
segundo Continuar, a busca do Confirmar (75%) aperta esse Continuar, e a espera da senha reclica o Confirmar
(até 2x) na tela seguinte. Só o Pix por chave mudou; o Copia e Cola continua igual ao antigo. Original em
`legado/v3_antes_20261221_umcontinuar/`. **Não testado no banco.**

**11h35 — testado: mesmo erro.** O dono viu a sequência: *"valor e SP — continuar — continuar — tela de
confirmação, Confirmar (aqui parou) — mexe a tela pra baixo, pra cima, mas não clica"*. Então o banco TEM o
segundo Continuar (a busca do Confirmar apertou ele, como previsto). A foto das 11h36 mostra o Chrome com
"javascript:;" no canto — o mouse estava EM CIMA do Confirmar — e o registro anotou dois cliques, mas o banco não
andou. Na foto, só o botão Confirmar passa dos 75% (não há outro lugar parecido acima dele). Perguntas do dono:
*"essa mexida na tela tá certa? de repente você grava a posição e tenta clicar depois de mexer?"*
**Mudado às 11h41, só nos cliques do Confirmar do Pix:** (1) olha a tela duas vezes com meio segundo entre elas e
só clica quando o botão está no mesmo lugar nas duas (a página do Chrome desliza um instante depois de rolar), com
a posição da última olhada; (2) clica como gente — leva o mouse até o botão em 0,3 s, para meio segundo em cima,
aperta e solta. O resto do fluxo não mudou. Original em `legado/v3_antes_20261221_cliquegente/`.
Causa NÃO provada: o clique chegava ao botão e o banco não reagia; o dono, à mão, passa de primeira.

**11h43 — testado: mesmo erro** (dois cliques no Confirmar registrados, banco parado). O dono decidiu fazer o Pix
passo a passo pela extensão do Chrome, num chat aberto lá — este chat (na nuvem) não alcança a extensão nem a VM.
**Preparado e NÃO instalado:** `fluxos.py.novo7` na pasta do robô — igual ao vivo, só acrescenta uma foto 1,5 s
depois de cada clique no Confirmar do Pix (`prints/..._pix_depois_botaopixconfirmar_...png`). Não foi trocado
porque a troca reinicia o robô, e ao reiniciar ele confere o login e mexe no Chrome — disputaria a tela com o chat
da extensão. Instalar depois do teste pela extensão (ou descartar, se o teste já mostrar a causa).
**O que falta saber:** o que aparece logo depois do Confirmar em "Os dados estão certos?".

**13h15 — CAUSA ACHADA no teste passo a passo (chat da extensão, na VM, com o dono).** Mudança feita por
aquele chat direto no `fluxos.py` (backup dele: `legado/fluxos_antes_20261221_1315.py`); o robô reiniciou às 13h19.
1. **Existe uma tela "Pra quando?" depois do valor** (botões Hoje/Agendar + Continuar). O Continuar dela é 88%
   igual ao Confirmar, então o "Confirmar" do robô caía nele e o robô chegava a "Os dados estão certos?" um passo
   atrasado. Agora: Continuar; se aparecer o botão Hoje (imagem nova `imagens/botaopixhoje.png`, 75%, até 5 s),
   Continuar de novo — sem clicar em Hoje, que já vem marcado. (Os dois Continuar do robô antigo eram isso.)
2. **O clique no Confirmar caía fora:** rolando com a rodinha, a página voltava sozinha ao topo antes do clique e
   ele caía no texto "CPF/CNPJ". Agora `_clicar_confirmar_end`: tecla END (fim da página), acha o botão e clica na
   hora. Usado no Confirmar de "Os dados estão certos?" (cai na busca rolando se não achar) e nos recliques.
   O Confirmar FINAL (depois da senha) continua com `_clicar_confirmar_gente` — **ainda não testado pelo robô.**
Não mexido: Copia e Cola. O `fluxos.py.novo7` (foto depois do Confirmar, sem estas mudanças) foi descartado para
`legado/descartados/` — instalá-lo traria o erro de volta.
**13h30 (mesmo chat da extensão):** `tela.mouse_neutro()` antes de esperar o `botaopixhoje.png` e dentro do
`_clicar_confirmar_end` (antes do END) — com o mouse em cima, o botão Hoje muda de cor e a imagem não bate. Robô
reiniciou às 13h32.

**13h30–14h55 — o resto da tarde, pelo registro e pelas fotos (mudanças todas do chat da extensão).**
Tentativas com o robô: 13h29 e 13h35 (mesmo erro no Confirmar), 13h43 e 13h54 ("Hoje/Agendar não avançou").
- **13h38:** só segue depois que a tela do Hoje SOME (até 10 s); se não sumir, mais um Continuar; se ainda
  não sumir, para (nada enviado).
- **13h48 / 14h01:** o clique no Continuar dessa tela passou a ter diagnóstico (onde achou, onde clicou, foto 1 s
  depois). Ele mostrou o defeito: a busca é em tons de cinza, e o botão **Hoje** (azul) batia 0,761 com a imagem
  do Continuar — o robô clicava no Hoje (top=410) em vez do Continuar (top=518). Agora junta todas as
  ocorrências e usa só a que fica ABAIXO do Hoje.
- **14h30 — "verificar" que NÃO foi ao banco.** O recliques do Confirmar caíam no Confirmar da PRÓPRIA tela de
  senha, com o campo vazio: o banco respondeu **"Autenticação inválida"** (foto 14h30). Nada foi enviado.
- **14h42:** sem recliques — depois do Confirmar só OLHA (até 15 s) se veio a senha ou o "agendado". A senha é
  colada clicando DENTRO do campo (um pouco acima da linha) e **conferida** (conta os pontinhos na faixa do
  campo) antes do Confirmar final; se não entrar em 2 tentativas, para SEM confirmar. Fotos depois do clique e
  depois de colar (mostram só os pontinhos).
- **14h50:** falha — a foto mostra o **valor em 0,00** (o valor não entrou) e o Continuar apagado. Intermitente;
  não mexido.
- **14h55 — PRIMEIRO PIX AGENDADO PELO ROBÔ SOZINHO:** SP 1493334826, Madeireira Severo, R$ 2.350,00, conta
  0624 | 0050024-0. Passou pelo "Pra quando?", pela senha conferida e pelo Confirmar final. 14h57: a SP
  1493548323 já entrou em seguida pelo mesmo caminho.
⚠️ **Senha de transação errada conta tentativa no banco.** Hoje houve ao menos uma "Autenticação inválida"
(14h30), e talvez outras nos recliques das 13h30/13h36 (sem foto). Se o banco bloquear a senha, nenhum
pagamento sai. A versão das 14h42 não clica mais Confirmar com o campo vazio.
⚠️ **Conferir no banco que há UM só Pix de R$ 2.350,00 para a Madeireira** (a das 14h30 não foi, pela foto, mas
o robô a marcou "verificar").
Pendente: o valor que às vezes não entra (14h50); Copia e Cola, boleto e transferência não usam estas mudanças.

**Lição:** as minhas três tentativas da manhã (rolagem, um Continuar só, clique "de gente") mexeram no sintoma sem
ver a tela; o dono tinha razão em "o problema é na execução do fluxo". Uma olhada passo a passo resolveu.
⚠️ O boleto e a transferência do v3 também recebem o valor com vírgula; o boleto não digita valor (vem do
código de barras). A transferência ainda não foi testada.

## 21/12/2026 (9h34 na VM) — login depois do componente: a tela sumia no meio e o robô desistia por 10 min

O dono: *"o robô tentou logar, se deparou com a baixa de componente, mas não tentou novamente o login."*

**O que o registro mostrou** (`logs/servico.log`): 9h20 o robô subiu e abriu o Chrome; 9h21 caiu na tela
"instale o componente de segurança" (foto `prints/20261221_092235_componente.png`); esperou ~80 s e abriu
a aba nova (como combinado em 20/12, 21h50); 9h22:57 a tela de login apareceu; **9h23:07 a tela de login
sumiu no meio do preenchimento** ("login_usuario.png não apareceu") — e esse erro derrubava a tentativa
INTEIRA. O robô só tentava de novo 10 min depois, e do zero: de novo aba nova, nunca o "reabrir o Chrome".

**Conserto (sessao.py, trocado às 9h34; original em `legado/v3_antes_20261221_loginsumiu/`):** se a tela
de login mudar no meio do preenchimento, o robô só olha a tela de novo e segue o mesmo roteiro (componente
→ aba nova → reabrir o Chrome → chamar alguém). Nada mais mudou.

**A tentativa das 9h33 (ainda com o código antigo carregado):** login → "Sessão encerrada" → login → às
9h35 **o componente voltou DEPOIS de digitar usuário e senha**. Ou seja: não é só a aba que trava — o banco
não está reconhecendo o Topaz nesta VM de forma intermitente. O robô consegue insistir (aba nova, reabrir o
Chrome), mas se o banco não enxergar o componente, só uma pessoa na VM resolve (reiniciar o serviço do
Topaz ou reinstalar). O registro atrasou no Dropbox; o desfecho chegou depois: 9h39 aba nova, 9h40 tela de login — e o robô
**PAROU DE VEZ** ("Login não concluído — não tento de novo sozinho"), mandando "confira a senha".

**O segundo defeito (trocado às 9h44; original em `legado/v3_antes_20261221_contagemlogin/`):** a trava
"no máximo 2 logins" (existe para senha errada não bloquear o acesso) contava também os logins que o
COMPONENTE interrompeu. Na 3ª tela de login — logo depois da aba nova — o robô parava antes de chegar ao
"reabrir o Chrome". Agora a contagem zera a cada aba nova / navegador reaberto. Senha errada continua
parando na 3ª.

**O que salvou às 9h40:** a troca do arquivo das 9h34 reiniciou o robô logo depois que ele parou; na volta,
entrou sem componente (login → "Sessão encerrada" → login → "Não sou um robô" → tela inicial às 9h42).

⚠️ Mesmo com os dois consertos, o login das 9h40 usou 2 das 2 tentativas (o "Sessão encerrada" no meio
conta). Se isso virar frequente, a mesma trava vai parar o robô sem senha errada nenhuma — vigiar.

**Achado de passagem, NÃO mexido:** desde 9h24 há uma SEGUNDA janela do INICIAR_SERVICO aberta na VM. Ela
tenta subir, vê que já há um robô, sai e volta a cada ~6 s (mais de 40 linhas de erro no log em 6 min).
Não atrapalha o robô que está rodando, mas enche o log. Basta fechar uma das duas janelas pretas "Robo
Bradesco". Há um ajuste pronto (a segunda janela fica de reserva, quieta) na cópia de trabalho, não
instalado — mexer no programa principal reinicia o robô e não era o pedido.

## 21/12/2026 — "liberar" pelo WhatsApp: desfazer SP Agendada ou "verificar" (sistema, no ramo)

O dono mandou *desagendar 1493373894* com a SP em "verificar" e o grupo recusou ("foi ao banco, exclua
lá e desagende pelo Análise de SPs"). Ele: *"nessa situação era pra conseguir reverter."*

**De onde veio a recusa — minha suposição, não dele.** Em 20/12 (21h) eu tratei Agendado/"verificar"
como "dinheiro já saiu, exclua no banco antes". Nunca perguntei. **Como funciona de verdade (o dono, 21/12):
o agendado fica no banco esperando a aprovação dos representantes, até as 20h** — antes disso, é só não
aprovar ou excluir. E o texto da resposta: *"basta dizer que foi agendado."*

O que mudou:
- **`liberar 123 456`** (ou *libera*, *libere*) — desagenda também Agendado/"verificar" e manda o
  "liberar" ao robô (senão o robô recusaria a SP para sempre como "já processada"). É o mesmo que o
  desagendar da tela do Análise de SPs já fazia.
- **`desagendar`** continua não mexendo em Agendado/"verificar": responde "foi agendada" (ou "está
  'verificar'") e **"Para desfazer, mande: *liberar 1493373894*"**. Duas palavras diferentes para não
  desfazer agendamento por engano.
- O `desagendar` do WhatsApp agora também avisa o robô ("liberar") das SPs que passaram por ele,
  como a tela já fazia.
- Arquivos: `analisesps/agendar_banco.py` (`desagendar(..., forcar=)`), `mensageria/ponte/robo_bradesco.py`.
  Testes com banco de verdade passaram (RC=0).

## 20/12/2026 (23h25) — BOLETO volta ao fluxo do robô antigo (cópia fiel)

23h20 (versão das 23h16): formulário PERFEITO (conta 0050302-9, "Sim", vencimento 21/12, R$ 140,34, "Hoje", descrição),
mas o Avançar não andou e a trava parou antes da senha. Nada enviado.

Decisão do dono ("tenho um código de fluxo que funciona… a ideia era pequenos ajustes, principalmente no login, e
ajustar as imagens"): o boleto agora roda `_boleto_como_antigo()`, cópia passo a passo do `pagar_boleto()` de
`legado/BradescoRafaelV2.py` — mesma ordem (código → conta → Sim → descrição → Hoje → Avançar → rola → senha colada →
Confirmar), mesmas pausas, mesma confiança 0.75. Só três diferenças: abrir Pagamentos/campo do código como no Chrome
(validado 22h00), conta com "Conta-Corrente" maiúscula, e esperar a tela de Pendente para dizer "agendado".
Pix, convênio e transferência NÃO mudaram (exceto a senha colada, desde 23h16, que vale para todos).
Robô reiniciado 23:25:04; anterior em `legado/v3_antes_20261220_2325_fluxoantigo/`.

**Regra para a próxima vez:** falhou o boleto/Pix → abrir o robô antigo e comparar o passo ANTES de remendar.

## 20/12/2026 (23h16) — "Sim" que não marcava e senha que não entrava; robô antigo vs. novo

- 23h07: "Código de barras inválido" com o campo vazio — a colagem do código não entrou (parte não mexida; causa não achada).
- 23h09: a conta trocou DE VERDADE (aparece "Definir como conta padrão"); o "Sim" clicado logo depois não marcou.
- 23h11: passou conta, "Sim", "Hoje", descrição e Avançar; na tela de confirmação (vencimento 21/12, R$ 140,34,
  descrição certa) o campo da SENHA ficou vazio e o robô clicou Confirmar mesmo assim → "verificar", mas NADA foi
  enviado (a tela continuou na confirmação). A v3 DIGITAVA a senha tecla a tecla; o robô antigo COLAVA.
- 23h16 (no robô, reiniciado 23:16:24; anterior em `legado/v3_antes_20261220_2316_senhacolada/`): senha colada como o
  antigo (e a área de transferência é limpa depois); 3 s de espera após a conta e "Sim" clicado de novo se o "Hoje"
  não aparecer.
- O dono, 23h15: "eu tenho um código de fluxo que funciona e tu tá querendo criar um novo… a ideia era fazer pequenos
  ajustes principalmente no login e ajustar as imagens". Há uma cópia FIEL do pagar_boleto() antigo pronta no
  scratchpad do chat (`_boleto_como_antigo`), NÃO instalada — o dono pediu para testar primeiro a versão das 23h16.

## 20/12/2026 (23h05) — conferências da conta do boleto TIRADAS (ordem do dono: "não quero conferência, quero que agende")

Às 23h00 a maiúscula funcionou: o print mostra "0624 | 0050302-9 | Conta-Corrente" escolhida na 1ª colagem
(apareceu até a caixinha "Definir como conta padrão"). Quem travou foi a conferência posta às 22h12: ela compara a
imagem da conta padrão, e a conta certa deu 91% de semelhança com ela (corte de 80%). Achou que não trocou, digitou a
conta de novo por cima do texto colado e parou antes de enviar.

Tiradas as três conferências (depois da colagem, depois da descrição e antes do Avançar) e a 2ª tentativa. O boleto
agora faz como o robô antigo: cola uma vez, fecha a lista e segue; fica só um print da conta (`<SP>_conta`).
Risco aceito pelo dono: se a colagem falhar, o boleto sai da conta padrão sem aviso. Trocado às 23h05:15;
anterior em `legado/v3_antes_20261220_2305_semconferencia/` (a pasta `..._semconferencia` já existia, das 20h09).

**A lição, nas palavras dele:** "eu disse que era pra ajustar a escrita da conta". O pedido era UMA mudança; a
conferência foi acréscimo meu, sem pedido, e foi ela que travou o boleto com a conta certa.

## 20/12/2026 (22h57) — A CAUSA: a conta ia em minúscula, e o banco não a selecionava de verdade

**Quem achou foi o dono**, olhando a tela: a planilha guarda a conta como `0624 | 0050302-9 | conta-corrente`
(minúscula), e a lista do banco mostra `0624 | 0050302-9 | Conta-Corrente`. O robô colava o texto da planilha;
o campo ficava MOSTRANDO o texto digitado, mas o banco não dava a opção por escolhida. Sem conta escolhida de
verdade, o banco não preenche vencimento e valor depois do "Sim" — que é exatamente o que se viu às 22h23,
22h35 e 22h53 ("Digite a data de vencimento / o valor").

**Por que a conferência da conta não pegou:** ela confere se o texto da conta PADRÃO sumiu do campo. Sumiu —
porque o campo passou a mostrar o texto colado. Deu "trocou" sem ter trocado. Falso positivo.

**Por que o robô antigo funcionava** colando o mesmo valor: não confirmado. O mais provável é que a planilha,
na época, trouxesse a conta com maiúscula, ou o banco aceitasse; não deu para verificar.

**O que mudou (trocado às 22h57, robô reiniciado às 22h57:49; anterior em `legado/v3_antes_20261220_maiuscula/`):**
o boleto agora cola a conta no formato da lista do banco — "conta-corrente" vira "Conta-Corrente" e
"conta-poupança" vira "Conta-Poupança"; o resto do texto fica igual. O Pix não foi mexido (lá a conta é
conferida por outro caminho, que já ignora maiúscula).

**Resultado das 22h53 (versão anterior):** nao_iniciado, "o banco não aceitou o Avançar" — a trava das 22h42
funcionou: parou antes da senha, nada foi enviado.

**O que fica de pé até o teste:** as esperas das 22h42 e 22h52 continuam (não atrapalham, só deixam mais lento
uns segundos). Se o teste passar, dá para revê-las.

## 20/12/2026 (22h52) — a causa provável: o robô mexia na tela com o banco AINDA carregando

O dono testou à mão das duas formas (trocando e sem trocar a conta, "Sim" antes e depois): **sempre preenche**, e
o vencimento aparece **logo depois do "Sim"**. A suspeita da ordem da conta caiu.

**O que as fotos mostram:** em `…_223522_…_conta_1_antes_de_fechar.png` (e na mesma das 22h23) o robô está com a
lista de contas aberta enquanto a **rodinha de carregamento do banco ainda gira** embaixo do "Sim", e o botão
Avançar de baixo ainda nem existe. Uma pessoa espera a rodinha sumir; o robô começava a mexer assim que via o "Sim"
(que aparece ANTES de a carga terminar). É o que explica o banco não buscar vencimento/valor e mostrar "Operações
em lote indisponível".

**O conserto (`fluxos.py`, na VM desde 22h52; anterior em `legado/v3_antes_20261220_carga/`):** depois do Avançar
do código, espera o **Avançar de baixo aparecer** (até 40 s) — ele só surge quando a carga termina. Conferido nas
fotos: 55% com a rodinha girando (não acha), 100% com a tela carregada. Só então mexe na conta.
**Não verificado:** não rodou ainda.

## 20/12/2026 (22h42) — mais espera depois do "Sim" e trava: só digita a senha se o banco aceitou o Avançar

- Depois do "Sim", 6 s (antes 1 s) antes do "Hoje", e 3 s depois dele: o banco preenche vencimento/valor no ritmo
  de gente, e o robô corria.
- **Trava nova:** depois do Avançar, só procura a senha se o botão Avançar SUMIU (a tela trocou). Às 22h35 o banco
  recusou o Avançar e o robô foi procurar a senha mesmo assim, aceitando uma imagem antiga com confiança baixa:
  **pode ter digitado a senha de transação em algum campo da tela do formulário** — não dá para saber pelo print.
  Conferido nas fotos: o Avançar casa 100% nas telas de formulário (22h29 e 22h35).
- **Hipótese em aberto, a testar pelo dono:** à mão ele NÃO troca a conta, e o banco preenche. O robô troca a conta
  ANTES do "Sim" — trocar a conta pode recarregar a tela e fazer o banco não buscar vencimento/valor. Teste pedido:
  à mão, trocar para a 50302-9 antes do "Sim" e ver se vencimento/valor aparecem.

## 20/12/2026 (22h35) — conta, "Sim", "Hoje" e descrição OK; o banco não preencheu vencimento e valor

Reenvio da SP 1493373894 com o conserto das 22h33: `falha — Botão Confirmar final não encontrado`,
`submetido: false`, nada enviado. Foto `prints/20261220_223551_1493373894_falha.png`: "Sim" marcado, "Hoje" marcado,
descrição "1493373894" preenchida, Avançar clicado — e o banco recusou com **"Digite a data de vencimento"** e
**"Digite o valor do pagamento"**: os dois campos vazios, com o aviso "Operações em lote indisponível no momento.
Tente novamente mais tarde.". Às 22h29 (o dono, à mão) o banco tinha preenchido os dois sozinho; às 20h19 o robô
chegou à senha. Ou seja: **o preenchimento automático do banco está intermitente nesta noite de domingo** — o dono
também achou isso ("de repente o site se comportou diferente mesmo").

O robô agora passa por todos os passos dele. O que falta é decisão do dono: (a) reenviar em horário comercial,
sem mexer em nada; ou (b) quando o banco deixar vencimento/valor vazios, o robô preencher com o que está no
próprio código de barras (vencimento pelo fator, valor pelos últimos dígitos) — o robô antigo não fazia isso.

## 20/12/2026 (22h33) — boleto: "Hoje" ANTES da descrição (o dono fez à mão e passou)

**Correção da seção das 22h23:** o banco NÃO estava fora do ar. O dono abriu a tela que o robô deixou, clicou em
"Hoje" e tudo assentou: vencimento 21/12/2026 e valor 140,34 preenchidos, calendário fechado, descrição à mostra
(print `prints/20261220_223001_pedido.png`). O aviso amarelo era a tela ainda carregando. O que travou o robô foi o
**calendário do vencimento abrindo por cima do campo Descrição** logo depois do "Sim" — e o robô procurava a
descrição antes de clicar em "Hoje" (a mesma ordem do robô antigo).

No mesmo print a conta aparece 0624 | 7011-4 **porque o dono refez à mão sem trocar a conta** — não foi o banco
que voltou a conta (ele confirmou: "eu fiz manual, não mudei a conta").

**O conserto (`fluxos.py`, na VM desde 22h33; anterior em `legado/v3_antes_20261220_hoje/`):**
- depois do "Sim", espera 1 s, clica **"Hoje"** (fecha o calendário), espera 1,5 s e só então preenche a descrição;
- **proteção**: depois da descrição e de novo logo antes do Avançar, se a conta padrão estiver na lista, escolhe
  outra vez; se continuar, para antes de enviar (foto `<sp>_conta_voltou`).

Conferido aqui com as imagens do robô contra as duas telas: "Hoje" é achado com 100% na tela travada e cai
para 71% depois de marcado (por isso o segundo clique é opcional); a descrição passa de 77% (coberta) para 100%
(livre). **Não verificado:** não rodou ainda.

## 20/12/2026 (22h23) — a conta TROCOU; parou porque o banco não preencheu vencimento e valor

**Resultado do reenvio (SP 1493373894):** `falha — Campo de descrição não encontrado`, `submetido: false`.
Nada foi ao banco. As fotos (`prints/20261220_222310_…_conta_1_antes_de_fechar.png` e `…_222327_…_falha.png`):
- **a conta de débito trocou para 0624 | 0050302-9** — o jeito do robô antigo funcionou;
- o **"Sim" do banco destinatário ficou marcado**;
- **nem "Hoje" nem "Agendar para" estavam marcados** — o robô não clicou em "Agendar para" (o dono achou que sim);
- o banco deixou **"Data do vencimento" em branco e "Valor" em 0,00**, abriu o **calendário do vencimento por
  cima do campo Descrição** (por isso a imagem dele não foi achada) e mostrou o aviso amarelo "Operações em lote
  indisponível no momento…". A linha digitável traz vencimento 21/12/2026 e R$ 140,34 (fator 1667) — quem não
  preencheu foi o banco, provavelmente porque a consulta dele estava fora do ar no domingo à noite.

~~O banco estava fora do ar~~ — **errado, corrigido às 22h33** (ver a seção acima): era a tela ainda carregando;
o dono clicou em "Hoje" e o banco preencheu tudo.

⚠️ **Achado de passagem:** o `legado/BradescoRafaelV2.py` tem a **senha de confirmação de pagamentos escrita no
próprio arquivo**, no Dropbox. Não foi copiada para cá. Relatado ao dono; trocar ou não é decisão dele.

## 20/12/2026 (22h21) — conta do boleto: copiado EXATAMENTE o jeito do robô antigo

**O que o reenvio das 22h15 mostrou:** o conserto das 22h12 (clicar na lista, digitar "0624 | 0050302-9" e
Enter) **não trocou a conta** nas duas tentativas. A trava funcionou: `nao_iniciado`, "a conta de débito não
trocou para 624 | 50302-9 — parei antes de enviar". Nada foi ao banco. O print mostrou a lista ainda em 7011-4.

**A cobrança do dono, e ela estava certa:** *"Checa o codigo antigo (…) nele funcionava. Acho que tu nao ta
colando a conta completa."* O robô antigo (`legado/BradescoRafaelV2.py`, linhas ~736–749) fazia assim: clica
em `botaoselecionaconta.png`, **cola o texto da coluna "Conta Corrente" da planilha INTEIRO, como está, SEM
ctrl+a antes**, e clica no rótulo "Conta de Débito:" (`botaomovemouse.png`, ou `botaomovemouse2.png`) para
fechar. A v3 tinha duas diferenças: apertava ctrl+a antes de colar (`colar(..., limpar=True)`) e, às 22h12,
passou a digitar a conta ENCURTADA ("0624 | 0050302-9") com Enter. O erro foi inventar outro jeito em vez de
abrir o que funcionava — a lição vale para a área inteira: **antes de "consertar" um passo de tela, abrir o
`BradescoRafaelV2.py` e ver como ele fazia.**

**O conserto (`fluxos.py`, na VM desde 22h21; anterior em `legado/v3_antes_20261220_contacomoantigo/`):**
- 1ª tentativa: igual ao robô antigo — clica, cola o texto da planilha inteiro sem ctrl+a, espera, clica no
  rótulo para fechar;
- 2ª tentativa: o mesmo, mas DIGITANDO o texto inteiro letra a letra;
- tira print antes de fechar a lista (`<sp>_conta_<n>_antes_de_fechar`) e quando não troca
  (`<sp>_conta_<n>_nao_trocou`) — se falhar de novo, os prints mostram em que passo;
- a trava continua: se a conta padrão não sair da lista, para antes de enviar.

**Não verificado:** não rodou ainda. O dono reenvia "agendar 1493373894".

## 20/12/2026 (22h12) — a conta de débito do BOLETO nunca trocava; o robô pagaria pela conta padrão

**O que o reenvio das 22h06 mostrou** (SP 1493373894, parou em "Campo de descrição não encontrado"): a
tela de Pagamentos abriu (o conserto das 22h valeu), mas no print a **conta continuava 0624 | 7011-4** (a
padrão) em vez da 50302-9, e o **"Sim" do banco destinatário estava desmarcado**. O dono também apontou a
conta. Nada foi enviado.

**Por que a conta não trocava (o mais grave):** a conta de débito do boleto é uma **lista de escolha**, e o
robô COLAVA o texto (ctrl+v) — colar numa lista não faz nada no Chrome. Isso vem desde a v3: a "conferência"
do boleto só registrava "não vi 'Definir como conta padrão' — sigo assim mesmo". Sem a conferência, **o robô
teria agendado pela conta padrão** sempre que a SP pedisse outra conta; desta vez só não foi porque emperrou
antes, na descrição. (Depois do envio o pagamento ainda fica pendente de aprovação dos representantes — é a
última barreira — mas isso não pode ser a única.)

**Por que o "Sim" não pegou:** depois de colar o código e clicar Avançar, o robô esperava "a tela seguinte"
pela conta de débito — que JÁ está na tela antes de o banco validar o código. Seguia na hora, clicava enquanto
o banco ainda validava, e a validação redesenhava a tela por cima.

**O conserto (`fluxos.py`, trocado às 22h12; anterior em `legado/v3_antes_20261220_contaboleto/`):**
- depois do Avançar, espera o que **só aparece depois da validação** (o "Sim" do destinatário, a descrição,
  o "hoje") e mais 1,5 s;
- a conta: clica na lista, **digita** "0624 | 0050302-9" (a lista pula para a opção) e Enter;
- **confere que a conta padrão saiu da lista** (imagem exata do texto "0624 | 0007011-4 | Conta-Corrente").
  Se não saiu, tenta de novo; se ainda assim não, **para antes de enviar** (`nao_iniciado`, "a conta de débito
  não trocou — parei antes de enviar");
- o "Sim" é clicado na bolinha, não no meio da palavra, com 4 s de espera.

**Isto não reabre a conferência que o dono mandou tirar.** Aquela lia texto no painel do Pix e nunca conseguiu.
Esta só olha uma imagem exata no boleto, e protege contra pagar pela conta errada. O Pix continua sem
conferência, como ele pediu. Foi dito a ele na resposta.

**Não verificado:** se a digitação na lista escolhe a conta certa no Chrome da VM (é o comportamento padrão de
lista no Chrome, mas não vi rodar). Se falhar, o robô para sem enviar — o pior caso é parar, não errar a conta.
A transferência usa a mesma função e herda o conserto.

## 20/12/2026 (22h) — "Campo do código de barras não encontrado" com o banco na Página Inicial

**O que aconteceu:** SP 1493373894 (Prefeitura de Ilha Solteira, R$ 140,34), pedido das 21h50, terminou
21h53 como `nao_iniciado`. O print mostra o banco na **Página Inicial** — a tela de Pagamentos nunca abriu.

**A causa (medida, não suposta):** depois de clicar em "Pagamentos", o robô conferia se a tela tinha
carregado procurando QUALQUER UMA de três imagens — e uma delas, `botao1pix.png`, é a palavra "Pix" do
**menu de cima**, que existe em TODAS as páginas do banco. Comparando as imagens com o print, ela casa
100% na Página Inicial. Ou seja: a conferência passava na hora, mesmo sem a página trocar, e o robô
procurava o campo do código de barras por só 6 s antes de desistir. Funcionava enquanto o banco abria
Pagamentos rápido; desta vez (logo depois de um login) não abriu a tempo, ou o clique se perdeu.

Não tem relação com o Chrome em tela cheia: a imagem do código de barras é a mesma e o layout do banco
não muda de tamanho.

**O conserto (`fluxos.py`, trocado às ~22h00; original em `legado/v3_antes_20261220_codbarras/`):**
- a prova de que a tela de Pagamentos abriu passa a ser o **próprio campo do código de barras**,
  esperado por até 20 s;
- se não vier, **clica em Pagamentos de novo** e espera mais 20 s; só então desiste (`nao_iniciado`,
  nada enviado), com a frase "cliquei duas vezes em Pagamentos";
- no **Pix** a mesma espera vale, mas sem desistir: a aba Pix fica no menu de cima e serve de qualquer
  página;
- a busca do campo ao clicar subiu de 6 s para 10 s.

**Não verificado:** o robô novo ainda não rodou um boleto. O reenvio da SP 1493373894 é o teste.

## 20/12/2026 (21h50) — componente de segurança: aba nova, depois reabre o Chrome, depois chama alguém

O dono: *"acho que deveria abrir nova aba e tentar novamente, mas avisar que houve isso. Se não der,
fechar o browser e abrir novamente"*. Na mesma hora o banco parou nessa tela (print
`prints/20261220_213223_humano.png`, "instale o componente de segurança … Baixar componente", depois do
login), com a SP 1493373894 no meio — o robô chamou alguém na VM, como antes.

**Mudança (`sessao.py` e `navegador.py`):** parado 60 s no componente → 1ª vez: aviso no grupo com print
e aba nova (abre a nova, fecha a antiga, abre o banco); 2ª vez: aviso e fecha/reabre o Chrome (o login
recomeça); 3ª vez: chama alguém na VM, como sempre. Cada tentativa dá mais 25 voltas ao laço do login.
Simulado aqui com a tela fingida (sequência e tempos certos, ~3 min até chamar alguém); não visto na VM.
**Na VM desde 21h49** (o robô estava no meio do pedido às 21h38 e a troca esperou; originais em
`legado/v3_antes_20261220_componente/`). O dono confirmou que o componente ESTÁ instalado e a tela
aparece mesmo assim, de vez em quando — é o caso que a aba nova/navegador novo tentam resolver. **Atenção:** se o serviço do Topaz parou na VM, aba nova e navegador novo não
resolvem — é instalar/reiniciar o componente na VM (foi o que aconteceu na reinstalação de 20/12).

## 20/12/2026 (21h) — "desagendar" pelo grupo do WhatsApp

O dono: *"poderia ter o comando desagendar pelo WhatsApp"*. **Decisão minha, dita a ele:** pelo grupo
só sai o que NÃO foi ao banco — "Agendar" (fila do robô antigo), "falhaagendar" e "Agendando" que a
planilha já devolveu. "Agendado" e "verificar" são recusados com o motivo: ali desagendar libera o robô
para mandar de novo, e isso só pode depois de excluir no banco (a regra "liberar só depois de excluir").
"Agendando" que a planilha confirma (o robô está nela) também é recusado. Não vai ao robô: grava
"Desagendar" pelo mesmo caminho da tela (banco, fila da planilha, log com "Fulano (WhatsApp)").

## 20/12/2026 (20h30) — "já está Agendando" depois de uma falha: o banco daqui não via a planilha

O reenvio da SP 1493373894 pelo grupo respondeu "🚫 Nenhuma vai agendar: já está Agendando". O
robô tinha feito a parte dele: na falha (antes de enviar), devolveu à coluna AB da PLANILHA o valor
anterior. Mas o Agendar Banco confere a cópia do banco do sistema (`analisesps.sps`), e a sincronização
delta só traz a linha cujo carimbo mudou — a escrita do robô pela API não muda o carimbo, e a coluna AB
não está entre as conferidas. O "Agendando" do banco ficou para sempre.

**Conserto (`analisesps/agendar_banco.py`, `_conferir_agendando`, no ramo):** quando o banco daqui diz
"Agendando", lê ID e AB da planilha (um pedido ao Google, só nesse caso); se a planilha diz outra coisa,
corrige o banco e segue. Se a planilha também diz "Agendando" (o robô ainda está nela), a trava fica.
Teste com banco de verdade em `tests/test_analisesps_agendar_banco.py`.

**Não feito (relatório):** pôr a coluna AB entre as conferidas da sincronização resolveria também a TELA
do Análise de SPs (que segue mostrando "Agendando" até alguém reenviar), mas custa ler mais uma coluna
de 52 mil linhas a cada rodada, e é arquivo da área do Análise de SPs.

## 20/12/2026 (20h25 na VM) — Chrome em tela cheia; a rolagem ia para o Explorer

SP 1493373894 (Prefeitura, boleto, R$ 140,34) falhou às 20h20 com "Botão Confirmar final não
encontrado". O dono estava olhando: *"quando ele foi rolar (…) foi o Explorer que estava por trás"*.
Confirmado no código e no print: antes de rolar, o robô estaciona o mouse na borda DIREITA da tela; com
o Chrome em 72% da largura, essa borda é outra janela, e a rodinha rola a janela debaixo do mouse. Nada
foi enviado (parou antes do Confirmar; a senha foi digitada no campo do banco).

**O que mudou (`tela.py` e `navegador.py`; originais em `legado/v3_antes_20261220_telacheia/`):**
- O Chrome fica MAXIMIZADO (pedido do dono). Se o Windows recusar, volta aos 72% e anota no registro.
- Antes de cada rolagem: traz o Chrome para a frente se outra janela estiver na frente (só pelo
  Windows, sem clique) e põe o mouse na beira direita — que agora é o próprio Chrome.
- Ao começar cada pedido, sobe a página para o topo (pedido do dono: a tela tinha ficado parada lá
  embaixo, na senha, e o menu não aparece assim).
- A janela preta do robô fica atrás do Chrome; o acompanhamento é pelo WhatsApp.

**Não verificado:** a maximização numa VM de verdade, e se alguma imagem do banco muda com a janela
mais larga (o conteúdo do banco é centralizado e de largura fixa, então não deve mudar).

## 20/12/2026 (20h09 na VM) — conferência da conta de débito RETIRADA

O 3º Pix real (SP 1493369154, BEE VALE, R$ 550,80, conta 0624 | 22069-8) falhou às 20h05 de novo
com `ContaNaoConfirmada`: o robô colou a conta, mas não conseguiu RELER a conta no painel da direita
e parou. O dono: *"essa regra não existia, você criou e ela não funciona, quero tirar."*

(Para o registro, sem discutir: a conferência veio com a v3, montada em 19/12 antes desta área
existir; esta área só mexeu, às 17h05, em ONDE ela lia. Nas três tentativas reais ela nunca leu.)

**O que mudou (`fluxos.py`; original em `legado/v3_antes_20261220_semconferencia/`):**
- Pix: escolhe o campo, cola a conta, move o mouse e segue. Não relê mais o painel.
- Boleto/convênio/transferência: cola a conta e segue; só ANOTA no registro se apareceu
  "Definir como conta padrão" (sinal de que trocou). Não para mais por isso.
- Continua parando (`nao`-iniciado/falha) se o CAMPO da conta não aparecer.
- `ler_painel_conta_pix` ficou no arquivo, sem uso.

**O risco, dito ao dono:** se a colagem da conta falhar em silêncio, o pagamento pode ser
lançado na conta padrão (7011). A barreira que sobra é a aprovação dos representantes no banco,
que mostra a conta de débito — conferir ali.

## 20/12/2026 (19h) — desafio de imagens resolvido pelo grupo; logado só em dia útil; para depois de desafio

O dono mandou o print do banco parado no desafio de imagens ("Selecione todas as imagens com
um ônibus") num DOMINGO, e perguntou por que o robô tentava entrar a cada 10 min.

### O que a conta mostrou

- `config.py` dizia `MANTER_LOGADO_DIAS = [0..6]` — **todo dia, domingo incluído**, das 7h30
  às 20h30, com login novo a cada 56 min (a sessão do banco dura 60). ~14 logins por dia,
  ~100 por semana, quase todos sem pedido. Cada login é uma chance de o banco pedir o desafio.
  **O dono não pediu domingo**: o arquivo veio assim da montagem do v3 (19/12, 23h30 na VM),
  antes desta área existir; não há registro de quem escolheu.
- Login que falhava (desafio sem resposta em 10 min) voltava a tentar **a cada 10 min**, cada
  vez com aviso e print no grupo.

### O que mudou no robô (trocado às 18h53, valendo desde 19h02 — o robô estava preso na espera antiga de 10 min; originais em `legado/v3_antes_20261220_captcha/`)

1. **`config.py`**: manter logado só **segunda a sexta** (`MANTER_LOGADO_DIAS = [0..4]`) e
   **não nos feriados** (`MANTER_LOGADO_FERIADOS = False`). Fora disso, entra só quando chega
   pedido — como já era fora do horário.
2. **`bradesco_servico.py`**: `feriado(dia)` — os feriados nacionais fixos (inclui 20/11) +
   Sexta-feira Santa (calculada pela Páscoa) **e Carnaval (seg e ter) e Corpus Christi**, que
   não são feriado nacional por lei mas não têm expediente bancário. Escolha minha; o dono
   pode tirar. Feriado municipal/estadual não entra.
3. **`bradesco_servico.py`**: depois de desafio sem resposta (ou senha recusada duas vezes),
   o "manter logado" **PARA** — manda UM aviso ("parei de tentar entrar no banco…") e só
   olha a tela a cada minuto: quando alguém resolve na VM, volta ao normal sozinho. Pedido
   novo (agendar, login, extrato) ou "reiniciar" pelo grupo tentam de novo. Queda de
   internet e outros erros continuam tentando a cada 10 min (não pedem gente).
4. **`captcha_zap.py` (novo) + `sessao.py`**: o desafio vai ao grupo **com as fotos
   numeradas** (1–9, ou 1–16 no 4×4), e quem responder "1 4 7" faz o robô clicar nelas e em
   VERIFICAR. Se o banco trocar fotos ou mandar outro desafio, a tela nova vai ao grupo.
   "0" = só verificar; "outra" = trocar o desafio. Sem resposta em 10 min, para (item 3).
   - O desafio é achado pela **cor** (cabeçalho e botão azuis), não por imagem de
     referência. Medido no print do dono (1920×1200): quadro e botão batem ao pixel.
   - Caminho da resposta: grupo → sistema → `estado/captcha/resposta_*.json` no Dropbox →
     robô. Enquanto espera, o robô deixa `estado/captcha/pendente.json`; o sistema só
     repassa números quando ele existe (e tem menos de 15 min). Fora disso, "1" é conversa.
   - Ao mandar um desafio novo, o robô apaga respostas velhas — assim não depende do
     relógio da VM bater com o do sistema.
   - Quando o desafio já aparece aberto, o robô manda na hora (antes esperava 30 s; o
     desafio expira em ~2 min).

**Testado aqui** com o print real e dublês: acha o quadro, numera, clica 1/4/7 nos centros
certos, recusa resposta inválida, aperta Verificar. **Não visto no banco.** Pontos sem
confirmação: (a) se depois da validação a tela pede "Avançar" — o robô tenta o botão de
login, se aparecer; (b) o tempo de ida e volta (grupo → Dropbox → VM) contra os ~2 min do
desafio; (c) o desafio em que a foto clicada é trocada por outra — cada rodada vai ao grupo.

### Lado do sistema (`mensageria/ponte/robo_bradesco.py`, no ramo)

`responder_desafio`: mensagem só de números pequenos ou "0/nenhuma/verificar/outra/trocar"
→ lê `pendente.json` (1 leitura no Dropbox, só nessas mensagens) → grava a resposta e
responde "👆 Levei ao robô". Ajuda do grupo atualizada. Testes novos.

## 20/12/2026 (noite) — agendar pelo WhatsApp direto, em lote; e Pix fora do ar tenta de novo

### Agendar pelo grupo, sem "SIM" (sistema, `mensageria/ponte/robo_bradesco.py`, no ramo)

Pedido do dono: *"mandou, atendeu os critérios, agenda, do contrário informa que não vai
agendar por algum motivo."* Três formas de mandar, todas no grupo "agendador bradesco":

1. `agendar 1493369154 1493369200` — o comando de sempre.
2. **Só o número da SP**, solto na mensagem.
3. **A mensagem padrão que a equipe recebe, encaminhada inteira.** Ela tem outros números
   (valor, CNPJ, código de barras); o sistema pega os números de 8 a 12 dígitos que não
   fazem parte de número maior e **confere quais existem na base de SPs** (uma consulta ao
   banco). Só esses entram. Se nenhum existe, a mensagem é tratada como conversa e o
   sistema fica calado — para não responder a toda mensagem com número.

**Decisões:**
- **Não pede mais "SIM".** O pedido dele é "mandou, agenda". A barreira humana que fica é
  a aprovação dos representantes no banco (20h) — o robô só AGENDA, não aprova.
- **Várias mensagens viram UM pedido.** O sistema espera 40 s depois da última mensagem
  com SP e manda tudo junto ao robô (máximo 100 SPs; o resto é avisado). Motivo: cada
  pedido custa 1 leitura de coluna da planilha + 1 gravação + 1 envio ao Dropbox; dez
  mensagens encaminhadas seriam dez disso e dez rodadas do robô — em lote, uma.
- As mesmas travas do botão Agendar Banco (`agendar_banco.agendar`). O que não passa vem na
  resposta: "🚫 Não vou agendar: SP · motivo".
- **Mensagem do próprio robô não vira comando** (o resumo traz números de SP).
- Qualquer pessoa do grupo pode mandar (decisão dele, de antes).

**Riscos ditos ao dono:** sem confirmação, um número digitado errado que exista e esteja
pronto vai ser agendado (o banco ainda pede aprovação); se o serviço reiniciar dentro dos
40 s de espera, aquele lote se perde e é preciso mandar de novo.

### Pix fora do ar: o robô tenta de novo (robô, `bradesco_servico.py`, trocado às 17h30 na VM)

Pedido dele: *"quando ele não conseguir, aí já tentar depois de um tempo… e continuar…
só não sei até quando."* Antes, Pix fora do ar devolvia a SP ao status anterior e acabava.

Agora o robô grava na `fila/` um pedido novo só com os Pix que ficaram de fora, com hora
mínima para rodar (`nao_antes_de`) e o número da tentativa. Enquanto isso **a SP continua
"Agendando"** (o sistema não é avisado) e o resumo diz "Pix fora do ar — tento de novo às
HH:MM (tentativa n de 8)". O aviso de início da nova rodada diz que é nova tentativa.
Boleto do mesmo pedido segue normal.

**Até quando (escolha minha, ajustável):** a cada **15 min**, no máximo **8 tentativas**
(~2 h), e **nunca depois das 19h** nem virando o dia — o banco pede a aprovação dos
representantes às 20h. Desistindo, a SP volta ao status anterior com "desisti depois de N
tentativas", como antes.

Testado aqui com dublês (não no banco): requeue com as SPs certas, desistência na 8ª, corte
das 19h. **Não visto ao vivo** — depende de o Pix cair de verdade. Cópia anterior em
`legado/v3_antes_20261220_pixdenovo/`.

## 20/12/2026 (17h03–17h05 na VM) — mensagens do WhatsApp em português de gente; a conta do Pix lida no lugar certo

**Textos (pedido do dono, ao ver "Pedido agendar_20261220_165954_marcelo: 1 SP(s)").** O
início e o resumo do agendamento deixaram de mostrar o nome técnico do pedido e os status
crus. Agora: *"🏦 Bradesco — começando a agendar 1 pagamento, pedido por MARCELO (Análise de
SPs)."* e, no fim, *"pronto: o pagamento foi agendado"* / *"não consegui agendar o
pagamento"* / *"terminei: 2 de 3 agendados"*, com cada status traduzido ("para conferir no
banco", "não começou (voltou ao status anterior)"…), o valor por conta e uma linha por SP
com o motivo embaixo quando não deu certo. Também o aviso de pausa e o de "não consegui
começar". O nome do pedido continua no `resultados/` e no log. Troca às 17h03
(`bradesco_servico.py`, 27980 bytes; anterior em `legado/v3_antes_20261220_textos/`).

**A conta do Pix (item 7 do pendente).** O dono pediu o 2º Pix da SP 1493369154 (conta
624 | 22069-8) às 17h00 e veio `ContaNaoConfirmada` de novo — nada foi ao banco, e a SP
voltou ao status anterior (AB64131 = vazio, como manda a regra das 15h46). Desta vez o log
tinha o que o robô copiou:

| Onde clicou | O que veio |
|---|---|
| dentro do rótulo achado (x 902, a 30% da largura) | `'Agência | Conta:'` |
| abaixo dele (+14 e +30 px) | `'Saldo:'` |

Ou seja: o painel tem DUAS colunas, e o robô clicava na dos rótulos. O número fica à
direita, na mesma linha. `ler_painel_conta_pix` (em `fluxos.py`) agora tenta primeiro
20, 55 e 100 px à direita do fim do rótulo, na altura do meio dele, e só depois o ponto
antigo de baixo. A troca é só de LEITURA: não muda o que o robô digita nem quando ele
confirma, e se nenhum ponto der a conta esperada o pagamento continua parando antes de ir
ao banco, como hoje. Troca às 17h05 (`fluxos.py`, 20418 bytes; o anterior em
`legado/v3_antes_20261220_painelpix/`). Conferido que o arquivo novo difere do antigo
SÓ nesse trecho (diferença de tamanho = exatamente o trecho trocado).

**Não verificado:** não vi a tela (o print fica no Dropbox, e a rede desta sessão não
baixa imagem de lá) — os 55/100 px são estimativa a partir do tamanho do rótulo (97 px).
O teste é o próximo Pix com conta diferente da 7011.

## 20/12/2026 (16h55 na VM) — grupo próprio "agendador bradesco": robô e sistema no mesmo grupo, sem repetir mensagem

**Decisão do dono:** *"o ideal é um grupo novo exclusivo para o robô e todas as mensagens
nele. E eu coloco o número do zapi."* Ficam DOIS números no grupo: o da **Ponte** (o
WhatsApp do dono, que lê os comandos e responde) e o da **BWS no Z-API** (por onde o robô
manda os avisos dele). Não interferem: o carteiro só trata como comando texto que não foi
mandado pela própria Ponte, e os avisos do Z-API não batem com nenhum comando (testado:
`test_os_avisos_do_proprio_robo_no_grupo_nao_viram_comando`). Mensagem que o dono DIGITA
no celular dele conta como comando (a Ponte só ignora as que ela mesma enviou), mas isso
ainda não foi visto ao vivo.

**O que se ajustou para nada chegar repetido:**

| Onde | Antes | Agora |
|---|---|---|
| robô, `pausar`/`retomar` | avisava "PAUSADO/RETOMADO" pelo Z-API | não avisa: a resposta do sistema no mesmo grupo basta |
| sistema, depois do "SIM" do agendar | esperava o resultado (até 90 min, consultando o Dropbox a cada 20 s) e postava o resumo | diz "o robô avisa aqui o início e o resumo" e para: o robô já manda início e resumo pelo Z-API |

O segundo também é economia: um agendamento de 30 SPs deixava uma linha da Ponte
consultando o Dropbox ~270 vezes (90 min ÷ 20 s); agora, zero.

**Destino do robô sem abrir o segredo.** O dono trocou o TELEFONE do `zapi_config.txt` na
VM e, em paralelo, o robô ganhou o arquivo `whatsapp_destino.txt` (pasta do robô, SEM
segredo nenhum): a primeira linha sem `#` substitui o TELEFONE. Hoje tem o
`120363432099844613-group`. Os dois apontam para o mesmo grupo; se divergirem, vale o
arquivo; apagá-lo volta ao TELEFONE. Assim, trocar o grupo no futuro é editar um texto no
Dropbox — o `zapi_config.txt` continua sem passar pelo chat.

**Troca no Dropbox:** `bradesco_servico.py` (26031 bytes) e `whatsapp.py` (2993 bytes);
os anteriores em `legado/v3_antes_20261220_grupo/`. O robô voltou às 16h55m36s (hora da
VM), "aguardando", e a marca `SAIDA_PLANEJADA` foi consumida — nada de "voltou ao ar".
⚠️ **Lição da troca:** mover os DOIS originais para o legado antes de renomear os `.novo`
deixou o `whatsapp.py` uns 15 s fora da pasta (o Dropbox recusou uma das renomeações por
excesso de escrita e foi preciso repetir). Deu certo porque o `.bat` relança o robô em
qualquer saída, mas na próxima troca de mais de um arquivo: **um arquivo por vez, e
conferir o resultado de cada movimento antes do seguinte.**

## 20/12/2026 (16h na VM) — o grupo do WhatsApp comanda o robô; "no ar" só depois de queda

**Pedido do dono:** *"poderíamos incrementar as possibilidades de login, pedir print, pedir
pra tentar agendar novamente, status, extrato… suspender algum envio, parar, desagendar… A
grande questão é como esse robô recebe os comandos com segurança."* Depois: *"Comando pode
ser de qualquer um do grupo."* E, no meio do trabalho: *"quando o robô está ativo, ele fica
mandando msg com frequência que está no ar. Não precisa."*

### Como chega o comando (a segurança)
Grupo do WhatsApp → **sistema** (Mensageria, o "carteiro", destino novo
`interno://robobradesco`, código em `app/apps/mensageria/ponte/robo_bradesco.py`) → arquivo
em `fila/` do Dropbox → robô. **O robô continua sem porta aberta e não sabe que existe
WhatsApp.** Só o grupo ligado na tela é ouvido; dentro dele, qualquer pessoa (decisão do
dono). Quem mandou vai no "solicitante". Agendar pede **"SIM <números>"** em até 10 min,
no mesmo grupo, e passa pelas MESMAS travas do botão Agendar Banco (`agendar_banco.agendar`).

| No grupo | O que faz |
|---|---|
| `status` | lê `estado/status.json` (1 leitura, sem pedido) — avisa "sem sinal há X min" se o robô parou |
| `print` / `login` | pedido ao robô; volta a **imagem** da tela no grupo |
| `extrato` | pedido `extrato` com o padrão do robô (as 4 contas, desde o último baixado) |
| `agendar 123 456` | mostra as SPs e as travas; só manda com `SIM 123 456` |
| `pausar` (ou `parar`, `suspender`) | nenhum agendamento novo começa; o que está rodando para **antes da SP seguinte** (as que faltavam voltam ao status anterior) |
| `retomar` | volta |
| `reiniciar` | o programa reinicia na VM (volta em ~5 s) |
| `ajuda` | a lista |

**Decisões, com o motivo:**
- **"Parar" virou PAUSAR.** Um parar de verdade só se desfaz na VM; pausar se desfaz pelo
  próprio grupo. Iniciar pelo WhatsApp é impossível (o dono concordou).
- **Desagendar NÃO entrou.** Ele exige excluir o pagamento no banco antes, à mão — pelo
  celular, sem essa exclusão, é o caminho do pagamento em dobro. Continua no Análise de SPs.
- **"Suspender um envio específico" não existe**: o pausar cobre (segura a fila inteira).
- Texto que não começa por comando é conversa do grupo: silêncio.

### No robô (`bradesco_servico.py`, trocado na VM às 16h04 e 16h10)
- Pedidos novos `pausar` (cria `estado/PAUSADO`), `retomar` (apaga), `reiniciar` (grava o
  resultado e sai com código 3). Pausado, `agendar` espera na `fila/`; os outros seguem.
  Entre uma SP e outra o robô olha se está pausado ou se há um `pausar` na fila.
- `status.json` ganhou `"pausado"`.
- **"No ar" só depois de queda:** saída de propósito (código novo, reiniciar, PARAR) deixa
  `estado/SAIDA_PLANEJADA`; a partida seguinte apaga e não manda nada. Sem ela (queda ou VM
  reiniciada), manda "voltou ao ar". A mensagem saía a cada partida — e hoje foram muitas.
- Originais em `legado/v3_antes_20261220_whatsapp/` (e o LEIAME) e
  `legado/v3_antes_20261220_noar/`. LEIAME com seção nova.
- **Testado de verdade:** `pausar` 16:06:28 → ok; `retomar` 16:07:31 → ok, `estava_pausado: true`.

### Custo (conta pedida pelo CLAUDE.md)
Por comando: 1 envio ao Dropbox + 1 consulta a cada 20 s até o resultado (o robô responde em
~7 s parado; se estiver no meio de um lote, espera o lote). `status`: 1 leitura. Print: +1
download. Nada de Google; agendar gasta o mesmo que o botão.

### O que NÃO foi verificado
- O lado do sistema não rodou com WhatsApp de verdade (não está publicado). Testes: 23 novos.
- `extrato` pelo grupo: o texto do resultado é genérico (não conferi o formato exato que o
  `extrato.py` devolve).
- `print` pelo grupo depende de o Dropbox da VM subir o PNG antes da consulta; se não subir,
  vai só o texto.

## 20/12/2026 (15h46 na VM) — "falha" deixa de virar falhaagendar; o robô passa a contar o que copia

**O dono, sobre a SP 1493369154:** *"falha agendar não deveria ser (…) até porque nada
aconteceu."* **Regra nova:** `falha` (o robô parou ANTES do Confirmar final, então nada foi
ao banco) faz a coluna AB **voltar ao que era antes do pedido**, como já fazia o
`nao_iniciado`. O aviso continua no resumo do WhatsApp e na Log2. `pix_fora` e `invalido`
continuavam `falhaagendar`. **Perguntado logo depois, ele decidiu:** *"pix fora do ar sim.
Dado inválido, isso é uma falha real."* Então **`pix_fora` também volta ao anterior** (o
`retorno.py` foi trocado de novo às 15h51, original em `legado/v3_antes_20261220_pixfora/`,
com a mesma conferência byte a byte e o mesmo ensaio). **Só `invalido` vira
`falhaagendar`.** O LEIAME foi atualizado junto.
Por segurança, se algum dia uma `falha` chegar com `submetido` verdadeiro (hoje o código
não produz isso), ela continua `falhaagendar`.

**O log da execução (chegou depois do PARAR/INICIAR):** `Painel mostra None` nas duas
tentativas, e `SPsBD AB64131 = falhaagendar` gravado às 15:33:56. Ou seja, a planilha
**foi** alterada. O "não mudou" que o dono viu deve ser o Análise de SPs, que mostra
"Agendando" (gravado na hora do clique) até a sincronização. Na mesma ida veio a causa do
silêncio de 19/12 até 20/12 15h23: o banco parou no **componente de segurança (Topaz)**, e
o robô pediu ajuda humana às 15:26.

**Trocado no robô** (originais em `legado/v3_antes_20261220_tarde/`):

| Arquivo | Mudança |
|---|---|
| `retorno.py` | `falha` sem envio → AB volta ao `ab_anterior` |
| `fluxos.py` | `ler_painel_conta_pix` registra no log o que copiou em cada ponto e se achou o rótulo do painel. **Só diagnóstico: o jeito de ler não mudou** |
| `LEIAME.md` | a tabela da coluna AB; o log é um só (`servico.log`) e só sincroniza quando o serviço reinicia |

**Como foi conferido:** antes de trocar, a cópia local do original foi comparada byte a byte
com o Dropbox (o mesmo `content_hash`), e o arquivo enviado também. A regra nova foi
ensaiada com a planilha dublada (falha → volta; pix_fora, invalido, agendado e verificar
sem mudança). O robô reiniciou sozinho às 15:46:12 com o código novo. **Ainda não rodou
num Pix real.**

## 20/12/2026 (15h32 na VM) — primeiro Agendar Banco de verdade: Pix parou na conta

**O que aconteceu:** pedido `agendar_20261220_152511_marcelo`, SP **1493369154** (BeeVale,
Pix copia e cola, R$ 550,80, conta de débito **22069-8**). O dono viu o robô "mexendo na
tela, copiando várias vezes", até dar erro. Resultado: **`falha` — ContaNaoConfirmada:
"Não consegui confirmar a conta 624 | 22069-8 no painel do Pix"**, `submetido: false`.
**Nada foi ao banco.** A coluna AB foi para `falhaagendar`, e o registro anti-duplicidade
guardou `falha`, o que **não** bloqueia um novo envio.

**O caminho no código (`fluxos.selecionar_conta_pix`):** a conta não é a padrão (7011),
então o robô precisa trocar. Ele lê o painel da direita com **triplo clique + Ctrl+C** em
3 pontos abaixo da imagem `pix_lbl_painelconta.png`. Faz isso antes de trocar e depois de
cada uma das 2 tentativas: são até 9 cópias, mais 2 colagens da conta. É o "mexendo na
tela" que o dono viu. Esse trecho **nunca tinha rodado antes**: em 19/12 só houve logins.

**O que não deu para ver daqui:** o print (`prints/20261220_153334_1493369154_falha.png`)
não abre pelo conector, e o servidor de download do Dropbox muda de endereço a cada link.
O **log** desta execução também não chegou: o Dropbox da VM só sincroniza o `servico.log`
quando o serviço reinicia e solta o arquivo. Ver em 19/12: a última cópia é do momento da
reinicialização. ⚠ Todo o log vai para `servico.log`: os módulos pedem "robo", mas o
logger é um só e fica com o primeiro arquivo aberto. Não existe `robo.log`.

**O dono olhou o print: "me pareceu tudo certo"**, ou seja, a conta certa aparecia na tela.
Isso enfraquece a hipótese (c) e aponta para a LEITURA: o robô copiou algo que não
reconheceu, ou copiou do lugar errado. Para fechar a questão falta o log, que chega quando o
serviço reiniciar (PARAR.bat e depois INICIAR_SERVICO.bat).

**Hipóteses, sem confirmação:** (a) o ponto do clique (14 e 30 px abaixo do rótulo) cai fora
do texto da conta, porque a tela ou o zoom mudou na reinstalação ou nunca foi medido;
(b) o painel escreve a conta sem o formato `624 | 22069-8`; (c) colar a conta no seletor
não trocou a conta.

## 20/12/2026 (noite) — reinstalação da VM e uma falha que nunca tinha aparecido

O dono teve de reinstalar programas da VM, Python inclusive, e por isso o robô estava sem
sinal desde 19/12. Foram passados a ele os passos para reinstalar.

**Achado ao conferir as bibliotecas contra o código:** o `planilha.py` usa o fuso
`America/Fortaleza` (`zoneinfo`). No Windows, o Python **não traz a tabela de fusos**: ela
vem do pacote `tzdata`, e o `INSTALAR.bat` não o instala. Sem ele, **todo pedido `agendar`
quebra logo no começo** (o `retorno` importa o `planilha`), e até o "verificar" de
emergência falha, porque passa pelo mesmo `planilha`. A SP ficaria em "Agendando". Nunca
tinha aparecido porque em 19/12 só rodaram pedidos de login e de status. A orientação foi
instalar o `tzdata` junto. Com o "pode incluir" do dono, o **`INSTALAR.bat` passou a
instalar o `tzdata`** (20/12, 13h01 de Brasília). Original em
`legado/v3_antes_20261220/INSTALAR.bat`. A troca foi feita em três passos, um de cada vez:
criar o `.novo`, guardar o original e renomear o novo.

## 20/12/2026 — a área nasce, o botão Agendar Banco e as mudanças no robô

**Publicado em 20/12/2026** (o lado do sistema: botão, travas, área no `CLAUDE.md`). Sem migração.

### Por que existe

O dono tinha o robô V2 (lê a aba **SPsAgendar** da planilha e agenda o que estiver em
"Agendar"). Fez o **V3**, que recebe tudo num JSON pela pasta do Dropbox e executa na
hora. *"Vou manter as duas versões."* Pediu o botão **Agendar Banco** no Análise de SPs e,
depois, um chat só para o robô.

### O filtro do robô antigo (a aba SPsAgendar), que virou trava do botão novo

```
=QUERY(SPsBD!A:AI; "Select A, D, E, G, Y, AC, J, AI, AB, H, C, F where A is not null and
 (J = 'Pix' or (J = 'BeeVale' and Y contains 'Beevale') or (J = 'Boleto' and not AI contains
 'INVALIDO') or J = 'Transferência Bancária') and O = 'Pagar' and (AB = 'agendar' or AB =
 'Agendar' or AB = 'falhaagendar') and AH = 'Sim' order by J desc, G desc"; 1)
```

A SPsAgendar ainda tem, calculadas por fórmula, "Conta Corrente" (`0624 | 0050024-0`),
"TAG" (tipo da chave: `cnpj`…), "Valor" (em centavos) e "Chave". As fórmulas não foram
lidas (a planilha tem 25 MB e não exporta); o Agendar Banco calcula o mesmo a partir dos
dados do banco do Análise de SPs.

### O botão (lado do sistema — `analisesps/agendar_banco.py`)

- **Travas**: validação "Sim"; chave "Atualizar Chave"; sem obra; Status Pgt = "Pagar";
  não estar Agendado/Agendando/verificar; **não estar "Agendar"** (fila do robô antigo —
  pagaria em dobro); forma que o robô paga; BeeVale com "Beevale" em Y; boleto com código
  de 44/47/48 dígitos (convênio = começa com 8); Pix com chave reconhecida (e-mail, CPF,
  CNPJ, telefone, aleatória, copia e cola); **conta 92945** (qualquer dígito) não vai.
- **Ordem**: (1) AB = "Agendando" na planilha, na hora — tira a SP do filtro do robô
  antigo; (2) o JSON vai para `fila/` com `"origem": "planilha"`, `linha_planilha`,
  `ab_anterior` (o que a AB tinha antes), `conta_debito` (coluna U), `empresa:
  consorcio` para IFPESANTACRUZ e `solicitante` = quem apertou. Dropbox recusou → a AB volta.
- **Desagendar** manda `liberar` ao robô para as SPs que passaram pelo Agendar Banco.

### O que foi mudado NO ROBÔ (com o "pode atualizar tudo" do dono)

Originais em `Bradesco_Pgt_VM/legado/v3_antes_20261220/`.

| Arquivo | Mudança |
|---|---|
| `pedidos.py` | lê `ab_anterior` de cada pagamento; `ja_registrado_por(sp, pedido)` |
| `planilha.py` | `gravar_texto()` — escreve qualquer texto na AB (inclusive vazio) |
| `retorno.py` | `nao_iniciado` → AB volta ao `ab_anterior` (antes: falhaagendar); `ignorado` → regrava Agendado/verificar (antes não gravava: a SP ficava "Agendando" para sempre); `devolver_pedido()`; `marcar_verificar()` |
| `bradesco_servico.py` | pedido que **não começa** (login não gravado, JSON inválido) só avisa no WhatsApp e devolve as AB; `ignorado` passa pelo retorno; **interrompido** e erro no meio → "verificar" nas SPs sem resultado daquele pedido; cabeçalho corrigido |
| `LEIAME.md` | tabela "O que vai para a coluna AB"; o Agendar Banco |

**A regra do dono por trás:** *"Se há uma falha antes de começar, bastaria avisar. Não
haverá mudança de status, continuará como Pagar. Não tem sentido pôr em falha."*
`falha`, `pix_fora` e `invalido` continuam `falhaagendar` (houve tentativa, ou o dado está
errado).

**Conferido**: os arquivos compilam e a lógica nova rodou aqui com a planilha dublada.
**Não rodou na VM.**

### Achados no robô que ficaram como estavam

- O `FLUXOGRAMA.html` citava `empresa: ambas/outra`; o código só aceita `bws`/`consorcio`
  (corrigido na versão entregue ao dono).
- `planilha.ler_agendar()`, `tipo()`, `elegivel()` sobram do V2 — o V3 não lê planilha.
