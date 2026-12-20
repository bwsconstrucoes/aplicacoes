# Robô Bradesco V3 — histórico

Escrito para quem nunca viu a conversa. O mais recente no topo.

## Pendente AGORA (20/12/2026)

1. **O primeiro "Agendar Banco" de verdade ainda não aconteceu.** Nada do que está abaixo
   rodou na VM. Conferir no primeiro clique: o pedido aparece em `fila/`, o robô o pega,
   a coluna AB da SPsBD sai de "Agendando" para o resultado, e o WhatsApp mostra o
   solicitante.
2. ~~FLUXOGRAMA.html~~ — **trocado**: o da pasta é de 20/12 15h45 (UTC), conferido pelo Dropbox.
6. **O robô está mudo desde 19/12 ~24h (hora da VM)** — conferido em 20/12 pelo Dropbox:
   `estado/status.json` parou no batimento de 19/12 23:59:52 e o `servico.log` termina em
   19/12 23:52 (última reinicialização). Os arquivos trocados em 20/12 (12h32 de Brasília)
   **não** geraram a linha "Código atualizado — reiniciando", então a VM ainda roda o
   código de 19/12 ou está parada. Causa não conhecida daqui (VM desligada, Dropbox da VM
   sem sincronizar ou serviço fechado). Enquanto não voltar, um Agendar Banco deixa a SP
   em "Agendando" sem ninguém para pegar.
3. **Transferência bancária não vai pelo Agendar Banco**: não se sabe como agência e conta
   de destino vêm escritas na coluna Y ("Info de Pgt"). Perguntar ao dono um exemplo real.
4. **SP presa em "Agendando"** (o robô não respondeu): hoje a saída é manual —
   "Desagendar" ou "Falha Agendar". Se acontecer com frequência, o sistema pode ler
   `resultados/` pelo Dropbox e destravar sozinho (proposto, não feito).
7. **Pix com conta diferente da 7011 não passa** (ver 20/12, 15h32). O log confirmou que o
   robô leu **None** nas duas tentativas. Desde 20/12, 15h46, ele registra o que copia em
   cada ponto do painel. **O próximo Pix com conta diferente da 7011 vai mostrar no log
   (depois de PARAR e INICIAR) o texto copiado**, e daí sai o conserto.
9. ~~SP 1493369154 com `falhaagendar`~~ — **o dono voltou o status à mão** (20/12).
8. **PROPOSTA (dono, 20/12): falar com o robô pelo WhatsApp, num GRUPO**, com outro
   número, que já está ligado à Mensageria. Comandos que ele citou: **login, print,
   agendar de novo, status, extrato, suspender um envio, parar e desagendar**.
   **A segurança, que foi a pergunta dele:** o robô continua obedecendo SÓ à pasta `fila/`
   do Dropbox, sem nenhuma porta aberta na VM. O WhatsApp chega ao SISTEMA (Mensageria),
   que confere o número numa lista de autorizados daquele grupo e só então grava o pedido
   na `fila/`, como o botão Agendar Banco faz hoje. Os comandos que mexem em dinheiro
   (agendar de novo, desagendar) pedem uma confirmação ("responda SIM <SP>"). Status,
   print, login e extrato vão direto. "Suspender" e "parar" precisam de pedido novo no
   robô (hoje só existe o arquivo `estado/PARAR`, que desliga o serviço inteiro).
   **Iniciar pelo WhatsApp não dá** (robô desligado não lê a `fila/`), e o dono concordou.
   Reiniciar dá (o `INICIAR_SERVICO.bat` religa em 5 s). Proposta: **"pausar"/"retomar"**
   no lugar de "parar", porque um "parar" completo só se desfaz na VM.
   O código fica na **Mensageria**, que é outra área. Nada foi feito ainda.
5. O robô **v3 ainda imprime 3.0.0** como versão; as mudanças de 20/12 não subiram o número.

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
