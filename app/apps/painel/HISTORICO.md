# Painel OMIE — decisões, incidentes e o que falta

Este arquivo existe para uma sessão nova (ou uma pessoa nova) pegar o trabalho
sem repetir o que já foi discutido e sem repetir o que já deu errado.

O `README.md` ao lado explica **como o painel é**. Este aqui explica **por que
ele é assim**, e o que aconteceu no caminho. Leia os dois antes de mexer.

---

## Onde o trabalho está

O painel financeiro do OMIE rodava em Streamlit, no computador do dono, lendo
arquivos de uma pasta de 153 MB. Virou módulo Flask do monorepo, em `/painel`,
com login próprio e os dados no Postgres do ERP (schema `painel`).

**Dez telas convertidas**, todas conferidas contra a versão original com dados
reais: Visão Geral, DRE, Despesas Analítico, Receita de Obra, Fluxo de Caixa,
Resultado por Obra, Comprometido × Executado, Necessidade de Caixa, Prestação de
Contas e os Cenários de rateio — mais o relatório em PDF, o **Explorador** e o
**Rateio da Administração**.

**Estado em 13/09/2026:** a conversão terminou e o painel já passou do que o
Streamlit fazia. Em 09/09 (`07b026a`) subiram o Explorador, a **alteração de
classificação no OMIE** e o **Rateio da Administração**; o dono aplicou as
migrações 007 e 008 e criou a `PAINEL_SENHA_ESCRITA` no Render. Em 13/09 o
Explorador foi **reprovado por ele e refeito**: filtros na barra da esquerda,
com busca e marcação de vários, e **uma lista só**, editável linha a linha ou
em lote — ver a seção própria mais abaixo.

### O que está pendente AGORA

**Nada de código.** O que falta é conferência com dado real, e duas coisas
merecem destaque:

1. **A primeira escrita no OMIE nunca aconteceu.** O caminho que grava foi
   testado só contra dublê. Protocolo: ensaio → **um** título conferido dentro
   do OMIE com os olhos → só então lote.
2. **O saneamento da base em si** — os empréstimos classificados fora do lugar,
   os títulos sem obra. A ferramenta está pronta; o trabalho é de quem conhece
   as obras.

O resto está em "O que falta", no fim deste arquivo.

<details>
<summary>O que já foi publicado nesta leva (04/09/2026)</summary>

**Decidir se o `painel-duas-datas` vai ao ar.** Ele responde ao item 2 de "O que
falta": vencimento e pagamento viram colunas próprias no Despesas Analítico, com
o atraso em dias entre as duas, seletor de por qual data a faixa filtra, e as
duas datas na planilha.

O que a publicação dele exige, e que os ramos anteriores não exigiam:

- **Tem migração de banco** (`006_duas_datas_no_fato.sql`). Ao juntar, apertar
  "Aplicar atualizações do banco" **no mesmo momento**.
- **A migração cria as colunas vazias.** Quem preenche é a próxima atualização
  do fato — a carga da madrugada resolve sozinha; para ver no mesmo dia, é
  Configurações › "Só refazer os números" (não baixa nada do OMIE). Enquanto
  estiverem vazias, a tela avisa, com o caminho escrito.
- Sem dependência nova.

Verificado em 04/09/2026, com a `main` de hoje já dentro do ramo: **1140 testes
passando com Postgres de verdade** (75 pulados, todos por decisão registrada no
próprio teste de homologação do ERP), aplicação subindo com os 16 blueprints
registrados, e as seis migrações do painel aplicadas do zero num banco limpo,
uma a uma, sem erro.

O que **não** foi verificado, e é o risco a dizer em voz alta: o número que sai
na tela com a base real. As colunas novas nunca viram dado do OMIE de verdade —
os testes provam que o vencimento vem do título e o pagamento vem do movimento,
mas nenhum deles olha a base da empresa.

Três coisas continuam sem conferência contra dado real, e as três dependem de
alguém abrir a tela publicada:

1. o **bloco de aportes** do DRE, que nunca viu a base de verdade;
2. **quanto o painel ficou mais rápido.** O rodapé agora mostra o tempo da tela
   e quantas consultas foram — é ler o número no Analítico e comparar com a
   sensação de antes. Se continuar lento com poucas consultas, o gargalo não é
   o código.
3. as **duas datas e o atraso**, depois de refeito o fato.

</details>

### 08–09/09/2026 — a passagem do painel Streamlit

O dono continuou evoluindo o painel Streamlit depois que a conversão começou, e
trouxe um documento de passagem com o que foi feito lá de 04 a 08/09. Ele pediu
para consolidar tudo aqui, seguindo os quatro itens sem parar.

**O que já estava pronto aqui** (conferido antes de refazer): a seção 5 inteira
do documento — a Necessidade de Caixa, com caixa reconstruído, saldo inicial,
leitura automática, composição dos conjuntos e empréstimo tomado no mês.

**A pendência 4.1 dele existia aqui também.** Rótulo começando com "=" vira
FÓRMULA no Excel: "= RESULTADO", "= Receita Líquida" e "= Total
Custos/Despesas" chegavam na planilha do DRE como fórmula inválida, mostrando
erro no lugar do rótulo — justamente nas três linhas que se procura primeiro.
Corrigido, e vale para +, − e @ pelo mesmo motivo.

**Item 1 — o código da categoria e um rótulo só.** A `categoria` do fato é a
descrição; para ALTERAR no OMIE é preciso o código, que existia no espelho e
parava ali. Migração 007, com a marca `REFAZER-O-FATO`. E os cinco literais
"(sem obra)" viraram uma constante `SEM_OBRA = "(não apropriado)"` — é por esse
rótulo que se procura o que precisa ser saneado, e dois nomes para a mesma
coisa fariam a busca não achar nada.

**Item 2 — o Explorador.** A diferença dele para todas as outras telas: olha a
base INTEIRA, não só o DRE. É assim que se acha o lançamento na análise errada,
o aporte lançado como despesa e o título sem apropriação. **Fora do menu
principal**, a pedido do dono: *"uma tela mais escondida, para não ser algo tão
exposto"*. Chega-se a ela por Configurações, e há teste exigindo as duas coisas
— que não esteja no menu e que o link exista.

**Item 3 — alterar no OMIE. A única parte do painel que escreve num sistema de
fora.** O dono: *"é realmente algo sério, eu não posso falhar nem errar"*.
Quatro proteções, cada uma com teste que acusa se for desfeita:

1. **Senha própria** (`PAINEL_SENHA_ESCRITA`), diferente da de entrar. Sem ela
   no ambiente, alterar fica **desligado** — o ensaio continua funcionando.
2. **Simulação por padrão.** Só sai do ensaio quem marca E acerta a senha.
3. **Trava do rateio.** Trocar o departamento põe 100% no novo e apaga o rateio
   anterior. Título dividido entre obras é **recusado antes mesmo de ser
   consultado no OMIE**, a menos que quem altera diga explicitamente que sabe.
4. **Registro de tudo no banco** — inclusive dos envios que deram errado, que é
   quando o registro importa. Migração 008. **Em tabela e não em arquivo**: o
   painel Streamlit gravava num `.jsonl`, e aqui o disco do Render é apagado a
   cada reinício.

Mais um teto de 200 títulos por vez: não é limite técnico, é para um engano de
seleção não virar um estrago de mil títulos antes de alguém perceber.

**O que continua NÃO verificado, e é do documento original:** a escrita nunca
foi testada contra a API real do OMIE. O protocolo é **ensaio → UM título
conferido no OMIE → lote**, e está escrito na própria tela.

**Item 4 — Rateio da Administração.** Simulação: como o custo da matriz se
divide entre dois lados da empresa, mês a mês. **Duas repartições diferentes**,
e confundi-las seria o erro caro:

- o **custo da matriz** vai pelo CRITÉRIO (faturamento ou pessoal, numa janela
  de meses): quem produziu mais carrega mais estrutura;
- os **juros do banco** vão pelo DÉFICIT: quem estava com o caixa negativo
  naquele mês. Juros não é estrutura, é o preço de faltar dinheiro.

Sem circularidade: o déficit que decide quem paga os juros é medido **antes**
dos juros. Há teste exigindo isso.

A matriz fica fora dos dois lados — ela é o bolo, não um pedaço dele — e o bolo
nunca vira positivo: matriz que num mês recebeu mais do que gastou não
distribui lucro, e uma sobra dessas viraria caixa fantasma nas obras.

Reusa `pesos_do_conjunto` e `meses_do_periodo` da Necessidade de Caixa, como o
próprio documento sugere. Também fora do menu, em Configurações.

**Conferido com dado montado, na tela:** matriz de −20.000/mês por 12 meses,
CASA faturando 90.000 e PONTE 30.000. O critério manda 75% do bolo para A
(−180.000) e 25% para B (−60.000). Mas A nunca ficou negativa e B ficou nos 12
meses — então **100% dos juros foram para B**, contra os 75% que o critério
mandaria. É exatamente a distinção que a tela existe para mostrar, e ela
apareceu certa na imagem.

### 08/09/2026 — os juros que sumiam do resultado

O dono comparou duas telas da mesma obra: **Visão Geral R$ 931.718,04** contra
**DRE R$ 888.419,91**. A diferença, **R$ 43.298,13**, era exatamente a linha
"Juros e Multas Pagos".

**A causa:** de todo o `consultas.py`, só o **DRE** e o **Analítico** somavam os
encargos. Visão Geral, Resultado por Obra, Comprometido × Executado, o gráfico
do DRE, as três telas de caixa e — o mais grave — a **base da Prestação de
Contas** somavam só o principal. O resultado saía maior do que é, e o que se
dividia entre os sócios também.

**Não foi defeito da conversão.** O Streamlit original fazia igual: `Encargo`
aparece em duas linhas do arquivo de referência, as duas dentro do DRE. A
Visão Geral dele calculava `desp = Comprometido.sum()`, sem encargo. Confirmado
lendo `referencia_streamlit/telas_streamlit.py` antes de mexer.

**A decisão foi do dono**, com a pergunta posta e o custo dito: *"eu considero
que seja despesa também"*, *"não pode dar uma visão de resultado de obras sem
essa informação"*, e **"todas as telas, prestação incluída"** — sabendo que o
resultado dividido entre os sócios diminui e passa a discordar de acerto feito
com número antigo.

**Como ficou:** duas medidas novas, `COMPROMETIDO_COM_ENCARGO` e
`EXECUTADO_COM_ENCARGO`, mais `MOVIMENTO_DE_CAIXA` para as telas de caixa (juros
pago sai da conta como qualquer pagamento). **Use-as em qualquer soma de
despesa** — o `COMPROMETIDO` cru só serve para receita.

**O que NÃO mudou, de propósito:**
- **a aba Despesas por grupo/categoria**: encargo não tem categoria no plano de
  contas do OMIE, e a decisão de 03/09 (linha própria só na planilha) continua;
- **o lado da receita**: juros recebido é receita financeira, outra conversa;
- **o custo de pessoal do rateio**: é peso de proporção, não total.

**A conferência que vale:** há teste com banco de verdade exigindo que Visão
Geral, DRE, Resultado por Obra, Comprometido × Executado, Top Credores, caixa e
Prestação de Contas **deem o mesmo número** sobre a mesma base. É a classe do
problema, não o caso — qualquer tela que volte a somar só o principal quebra a
suíte.

E os **R$ 999 de juros previstos** num título em aberto continuam fora: encargo
só entra quando foi pago. Isso já era assim e o teste guarda.

**Custou 15 testes atualizados**, cada um por 25 centavos-de-cenário a mais de
despesa. Nenhum deles era código quebrado — era a regra mudando, e o número
antigo virou o número errado.

### 08/09/2026 — o gráfico que engolia a tela

O dono mandou uma foto da Visão Geral filtrada numa obra: o gráfico ocupava
**620px de altura** e as barras eram blocos de ~157px de largura. "Veja a
desproporcionalidade."

**Duas causas, somadas:**

1. **Sem teto de altura.** O desenho é 900×320 e o CSS mandava `width:100%`.
   Numa tela de 2000px isso vira 1740px de largura — e, como a proporção é
   mantida, **620px de altura**. Quanto maior o monitor, pior.
2. **Sem teto de largura da barra.** Com poucos períodos (uma obra filtrada tem
   3 ou 4 anos), cada barra ficava com um terço da fatia e virava paredão.

**A tentativa que NÃO serviu, e por quê.** A saída óbvia era deitar o desenho
(1500×320) para ele preencher a largura sem crescer para baixo. Medido antes de
aceitar: num notebook de 1366px o desenho encolhe para 69% e **o texto do eixo
cai para 7,6px** — ilegível. **Tudo escala junto, inclusive o texto.** Com
900×320 e o teto de altura, o texto fica entre 12,6px e 13,1px em qualquer tela,
do notebook ao ultrawide. O preço é uma folga nas laterais em monitor largo, que
é só espaço em branco.

**Resultado:** gráfico de 1069×380px, barras de ~52px. Conferido com foto da
tela de verdade, não só por número.

**A armadilha do teste, que quase passou.** A primeira versão do teste comparava
a largura da barra com a **própria constante** que ela deveria vigiar — subir a
constante para o infinito deixava o teste passar. Agora a medida é contra a
largura do gráfico: uma barra não pode passar de 6% dele. **Teste que se mede
pela régua que deveria vigiar não vigia nada.**

### A leva de 04/09/2026 (noite) — quatro defeitos que o uso real mostrou

O dono foi usar o Despesas Analítico de verdade e trouxe quatro coisas. As duas
primeiras são graves porque **mentem sobre número**.

**1. A tela dizia 481 lançamentos e o arquivo baixado tinha 316.** Os botões de
download faziam `url_for(..., **request.args)`. O `**` sobre um MultiDict pega
**um valor por chave** — e ano, projeto e obra são múltiplos. Quem filtrava três
obras baixava o arquivo de **uma**, sem aviso nenhum: o arquivo abre, só vem
incompleto. Valia para **os dez** botões de download do painel.

A correção é um ajudante `link_baixar()` no `web.py`, que usa
`to_dict(flat=False)` — o mesmo cuidado que o `pagina_link` ao lado já tomava
desde sempre. E há teste varrendo **todos os templates** atrás de `**request.args`
num link de download: é a classe inteira do problema, não o caso.

**2. A "Visão" do Analítico não filtrava.** Escolher "Só a pagar" e clicar em
Aplicar devolvia a mesma lista, com as contas quitadas no meio mostrando zero na
coluna. A visão só decidia **por qual coluna ordenar** — o rótulo prometia um
recorte que não existia. Agora ela entra no `WHERE`. "Só pagas" inclui a linha
em que só os encargos foram pagos: juros quitados são dinheiro que saiu.

**3. A coluna Documento aparecia com o dado duplicado.** Quando a observação não
traz medição, a chave de agrupamento cai no **próprio documento**
(`DOC:<numero>`), e o rótulo dela vira o número. A tela mostrava o documento e,
embaixo, o mesmo número como "medição". Agora a medição fica vazia quando é eco
do documento — e vazio ali quer dizer o que tem de querer: esta despesa não está
amarrada a nenhuma medição. Vale para a tela, a planilha e o PDF.

**4. O rodapé da paginação não dizia quantas páginas existem.** O total só
estava no `max` do campo, que ninguém vê: quem chegava lá embaixo digitava um
número sem saber até onde ia. Agora diz "de N" e quantos lançamentos são.

**A lição que atravessa as três primeiras:** nenhuma delas quebra a tela. Todas
devolvem 200 e um número plausível. Teste que só confere status não pega nada
disso — é a mesma lição do filtro que não pegava, em 03/09, e é a terceira vez
que ela aparece neste arquivo.

### A queda de 04/09/2026 — a senha com acento

O dono abriu o painel e recebeu a tela de erro com **"comparing strings with
non-ASCII characters is not supported"**.

**O que aconteceu de verdade:** ele estava **errando a senha**, e o que digitou
tinha acento. Em vez de "senha incorreta", levou a tela de erro. A senha
configurada não tem acento — **ninguém ficou trancado fora**, e não houve
indisponibilidade.

**Causa:** o `hmac.compare_digest` do Python, usado para conferir a senha em
tempo constante, **recusa texto com qualquer caractere fora do ASCII** — e não
devolve `False`: levanta `TypeError`. Basta o texto DIGITADO ter acento para
derrubar a tela.

**O caso pior, que não aconteceu mas era possível:** se a `PAINEL_SENHA`
configurada tivesse acento, ninguém entraria nunca, nem sabendo a senha. Fica
registrado porque a correção fecha os dois casos, e porque trocar a senha para
uma com acento era uma armadilha esperando.

**Correção:** comparar **bytes** em vez de texto. O `compare_digest` aceita
bytes de qualquer conteúdo e continua sendo tempo constante. Vale também para o
`PAINEL_SECRET` — um acento ali derrubaria a carga da madrugada, e a falha
apareceria de noite, sem ninguém olhando.

Junto veio a **normalização NFC**: "ç" pode ser gravado como um caractere ou
como "c" mais a cedilha, dependendo do teclado. Os dois são iguais na tela e
diferentes em bytes, então a mesma senha digitada no celular e no computador
podia não bater. É o que a RFC 8265 recomenda para senha, e não afrouxa nada:
texto idêntico continua idêntico depois de normalizado.

**Por que nenhum teste pegou:** todos os testes de login usavam
`"segredo-de-teste"` — ASCII puro. **Cenário de teste sem o caractere que
importa não testa o caractere que importa**, e é a segunda vez que essa mesma
lição aparece neste arquivo (a primeira foi o `juros` zerado, em 03/09). Agora
há cinco testes com acento, inclusive o do segredo do agendador.

**O MESMO DEFEITO EXISTE NO ANÁLISE DE SPs**, em três lugares
(`analisesps/auth.py` linhas 120 e 271, `analisesps/web.py` linha 628). Não foi
mexido daqui — é outra área, outro chat. **Foi avisado ao dono.** O ERP não tem
o problema: lá a comparação é entre hashes, que são sempre ASCII.

### A leva de 04/09/2026 — as duas datas no ar, e duas pendências fechadas

**As duas datas foram publicadas** (junção `0bfa75b`) e o dono aplicou a
migração. As colunas nasceram vazias, como estava previsto, e ele teve de
apertar "Só refazer os números" — o que o incomodou, com razão. Fica a lição:
**entrega que exige um clique do dono para valer é entrega pela metade.**
Migração que cria coluna derivada deveria deixar a reconstrução agendada
sozinha. Proposto a ele e não decidido.

**Quanto o painel ficou rápido: medido.** O dono leu o rodapé — **478 ms de
tela, 8 consultas, 443 ms delas no banco**. Ou seja **93% do tempo é banco**, e
o código gasta 35 ms. Isso encerra a dúvida que estava aqui desde 03/09: não
adianta mexer em Python para acelerar; o que sobra está nas consultas.

Medido aqui também, com banco de verdade, quantas consultas cada tela faz:
Analítico 7, Visão Geral 7, DRE 6, Fluxo 4, Resultado por Obra 4. Dessas, no
Analítico, **3 eram a mesma pergunta trivial repetida** — o carimbo da última
carga, que o `_lembrando` consultava a cada chamada.

**Corrigido no fim do dia:** o carimbo passou a ser perguntado **uma vez por
requisição**, guardado no `g` do Flask (que morre junto com a requisição, então
não há risco de carimbo velho sobreviver a uma carga nova). Fora de requisição —
na carga, que roda em processo separado e vive horas — não guarda nada e
pergunta sempre. **O Analítico caiu de 7 para 5 consultas.** Há teste contando
as idas ao banco numa mesma tela, e outro exigindo que carga nova continue
jogando fora a lista velha.

**A mensagem duplicada em Configurações, corrigida.** A causa era pior que
"texto repetido": cargas mortas acontecem em série (a causa é o serviço
reiniciar, e toda publicação reinicia), então a linha "Última atualização" e a
caixa vermelha mostravam a **mesma frase sobre duas execuções diferentes** —
quem lia procurava dois problemas onde havia um. Agora, com a caixa na tela, a
linha de cima passa a responder outra pergunta: quando a base foi atualizada de
verdade. E parou de dizer "Nenhuma atualização feita ainda" quando houve
atualização e ela morreu.

Para isso a execução encerrada pelo faxineiro de órfãs passou a ser
**reconhecível**: quem termina sozinho zera a `etapa`, quem morreu a mantém.
Isso já acontecia por acaso; agora é de propósito, escrito e com teste.

**Cenários de rateio: convertidos.** Era o item 5 da lista de pendências e a
penúltima tela do Streamlit sem equivalente. A pessoa mexe em **%**, **escopo**,
**vigência** e **liga/desliga** de cada regra, clica em Recalcular, e vê obra a
obra o que mudaria — com os quatro números do topo (rateado e não rateado, dos
dois lados), a tabela de diferenças e um gráfico do Δ Resultado. Nada toca o
banco até apertar Gravar, atrás de uma confirmação.

Três decisões que valem registro:

- **O cenário viaja na URL, não numa sessão.** O serviço roda com um worker e
  reinicia a cada ~150 requisições: estado de simulação em memória não
  sobreviveria. Na URL sobrevive, e o link dá para mandar para o contador.
- **Gravar é UPDATE por id, não DELETE + INSERT.** A tela antiga apagava todas
  as regras e reinseria — os ids mudavam a cada gravação. E só os parâmetros são
  gravados: grupos e categorias continuam sendo da tela de Regras, onde existe a
  lista para escolher.
- **Uma leitura do banco para as duas contas.** A tela roda a apuração duas
  vezes (gravado e cenário) sobre os mesmos dados. Ler duas vezes varreria o
  fato em dobro; a primeira versão fazia isso e custava 17 consultas por tela.
  Agora são 8.

O que **não** foi convertido do original, de propósito: **acrescentar regra
nova** dentro do cenário. O editor antigo permitia, mas com as colunas de grupo
e categoria desabilitadas — uma regra nascia sem saber o que pega. Criar regra
continua sendo na tela de Regras, e a tela diz isso.

**O PDF do DRE: a conversão terminou.** Era o ultimo item sem equivalente, e
ficou por ultimo por um motivo concreto — o gerador original usa `reportlab`,
que **não está no serviço**. Feito com `fpdf2`, que já está: **nenhuma
dependência nova**.

A decisão que faz o relatório ser confiável: **o PDF recebe as MESMAS abas que o
Excel**. Quem monta o relatório completo é a rota de download, num lugar só. Não
há um montador por formato — se houvesse, o dia em que os dois discordassem
ninguém saberia qual está certo. A única diferença é o teto: o PDF corta cada
seção em 2.500 linhas (como o original fazia) e **escreve na página** que
cortou, com o caminho para a planilha.

Duas armadilhas resolvidas, e ambas com teste que acusa se alguém as desfizer:

- **O acento.** Com a fonte embutida, o `fpdf2` só escreve latin-1 — e o que não
  couber **estoura no meio da geração**, sem avisar. O português inteiro cabe;
  os sinais tipográficos não (travessão, aspas curvas, reticências), e eles
  estão espalhados pelos textos deste projeto. Todo texto passa por `_texto()`.
  É o mesmo caminho que o `emissaonf` e o `analisesps` já usam — **e o código
  não é compartilhado de propósito**: cada área é mexida por uma sessão que não
  conhece as outras, e o relatório do painel não pode quebrar porque alguém
  ajustou o PDF de outro módulo.
- **O texto que não cabe na coluna.** Sem cortar, o `fpdf2` escreve por cima da
  coluna vizinha e a tabela vira mancha justamente nas linhas mais longas.

**O gráfico do PDF usa a geometria do `graficos.py`** — a mesma que desenha o
SVG na tela, redesenhada com as primitivas do `fpdf2`. Recalcular aqui abriria a
porta para o gráfico do PDF e o da tela contarem histórias diferentes.

**Memória medida**, porque é o recurso escasso: o pior caso que o teto permite
(oito seções de 2.500 linhas, 20 mil linhas) gera um PDF de 1,2 MB com **pico de
32,5 MB**. Para comparar: o painel antigo gastava 179 MB só para abrir a
primeira tela.

**Ainda sem conferência contra a base real:** os números do cenário. A conta foi
conferida à mão num caso montado (CASA −750, PREDIO −250, PONTE +1.000, com o
resíduo caindo do lado certo) e há teste com banco de verdade exigindo esses
valores — mas nenhum deles olhou a base da empresa.

### A leva de 03/09/2026 — o que o uso real mostrou

Publicado o DRE, o dono usou o painel de verdade pela primeira vez. Saiu daí:

**Um defeito que nenhum teste pegaria e que estava em duas telas.** Escolher um
valor no filtro e clicar em Aplicar não fazia nada — a tela voltava ao que era,
sem erro. O formulário mandava o mesmo campo **duas vezes**: escondido com o
valor velho (para "levar os filtros adiante") e na lista com o valor novo. Vira
`?visao=comprometido&visao=aberto`, e o Flask fica com o primeiro. Valia para
qualquer campo que já tivesse valor, no Analítico **e** no DRE.

A lição: um filtro que não pega é invisível para teste que só confere status
200. `tests/test_painel.py` agora varre **todos os formulários de todas as
telas** atrás de nome repetido — a classe inteira, não o caso.

**Oito varreduras da base para mostrar uma tela.** Abrir qualquer tela varria
as 185 mil linhas cinco vezes antes de chegar na consulta que interessa:
`base_vazia()` fazia `COUNT(*)` para saber se existia UMA linha, e as listas de
Ano/Projeto/Obra (mais Grupo/Categoria no Analítico) eram refeitas a cada
clique para devolver sempre a mesma coisa. Agora ficam guardadas na memória do
processo, com o carimbo da última carga como chave.

**Por que o carimbo é seguro:** toda atualização, nos quatro modos, abre e
fecha uma linha em `execucoes` (`tarefas.py`). O fato não muda sem isso, então
lista velha depois de carga nova não é possível. Nos **testes** é, porque eles
trocam o banco na mão — daí a fixture `autouse` no `conftest.py`.

**E um cronômetro, porque "está lento" não é acionável.** O rodapé mostra o
tempo da tela, quantas consultas foram e quanto delas foi banco; consulta acima
de 1 segundo sai no log com o começo do SQL. Sem número, otimizar é adivinhar —
e este ramo melhora o que dava para provar que era desperdício, não o que
parecia lento.

**Os pedidos de quem usa:** filtro que sobrevive à troca de aba (antes as abas
do topo iam para a tela limpa); rótulos de data que não se amontoam no Fluxo
Financeiro (o gráfico de linhas já pulava rótulos, o de barras não); faixa de
data no Analítico; e — porque o dono perguntou "que data é essa?" — está
escrito na tela que a data é a do pagamento quando quitado e a do vencimento
quando em aberto.

**Quatro dados que estavam no banco e não apareciam em tela nenhuma:** situação
do vencimento (quitado / vencido / a vencer), pedido de compra, medição e o
número do lançamento no OMIE. Vale procurar por outros antes de inventar
coluna nova.

### A lição de 02/09/2026 — fidelidade vem antes de gosto

A primeira versão do DRE tinha metade da tela antiga. Eu havia decidido por
conta própria que as abas de Receitas, Top Credores e o bloco inteiro de
Aportes não eram necessárias, e reescrevi os rótulos das linhas. O dono abriu
a tela e disse, com razão:

> *"Levei muito tempo pra construir o que tinha, pra simplesmente mudar. Tô
> achando que era melhor ter deixado o Streamlit tal qual estava."*

Ele chegou a pedir para voltar ao Streamlit. **Converter não é redesenhar.**
Quando a tela nova tira coisa da antiga, quem perde é quem já sabia usá-la — e
o ganho técnico não compra isso. O que se pode melhorar é o que ele reclamou:
o filtro de obras com mais de cem itens, que não tinha busca.

Antes de mexer numa tela, abra a original em `referencia_streamlit/` e confira
item por item. O que sair, sai porque **ele** decidiu, não porque pareceu
supérfluo.

### Erro numérico que isso escondeu

Na pressa de simplificar, a linha **"Juros e Multas Pagos"** ficou de fora do
DRE. Não era só uma linha a menos na tela: os encargos sumiam do total de
custos, e o resultado saía maior do que é. Está de volta.

### A planilha voltou a fechar com o DRE

Os encargos entram no DRE mas **não têm categoria** no plano financeiro do
OMIE. Por isso a planilha antiga acrescentava, de propósito, uma linha
"Juros e Multas Pagos" na aba de categorias — sem ela, duas abas do mesmo
arquivo mostram totais diferentes, e quem soma a de categorias acha que a
despesa é menor do que o próprio arquivo diz.

Essa linha não tinha sido convertida. Voltou (03/09/2026), **só na planilha**:
na tela a aba de despesas continua sendo o que veio do plano de contas, como no
Streamlit. Há teste com banco de verdade exigindo que as duas abas fechem.

### E o teste que deveria ter pego isso não rodava no PC

Ao mudar o formato do DRE, o teste `test_dre_fecha_de_cima_a_baixo` ficou lendo
o formato antigo e quebrou — mas ele é `@pytest.mark.banco`, e **sem Postgres
local é pulado calado**. A suíte no PC deu tudo verde; quem acusou foi o GitHub
Actions, que sobe o banco.

Duas consequências práticas, que valem para qualquer mudança aqui:

- **Verde no PC não é verde.** São ~158 testes pulados sem banco, e são
  justamente os que olham o SQL. Antes de pedir para publicar, conferir o
  resultado do GitHub Actions do ramo — ou subir o `docker-compose.teste.yml`.
- **Cenário de teste com campo zerado não testa o campo.** O `juros` e a
  `multa` do cenário eram zero em todas as linhas, então o SQL novo dos
  encargos não era exercitado por nenhum teste com banco de verdade. Agora o
  cenário tem encargo pago (entra) e encargo previsto num título em aberto
  (não entra).

---

## Regras que não se discutem

Cada uma custou horas. Não são preferências.

### 0. A autorização permanente para publicar FOI REVOGADA — 13/09/2026

Em 04/09/2026 o dono havia autorizado publicar sozinho com a suíte verde. **Em
13/09/2026 ele cancelou essa autorização, com todas as letras:**

> *"só publique algo se eu autorizar."*

Cancelou porque eu publiquei antes de ler o resultado da suíte — que já estava
vermelha — e o Explorador ficou fora do ar em produção. A regra hoje é simples e
não tem exceção: **nada vai para a `main` sem ele dizer "pode".**

Junto com isso ele pediu duas coisas:

- *"nao publique nada pq analisesps tá publicando"* — confirmar que não há outra
  área publicando nem carga rodando (regra 1 abaixo);
- *"me avise quando tiver aguardando minha autorizacao"* — terminar o trabalho no
  ramo e **avisar** que está pronto, em vez de ficar calado esperando.

### 1. Não publique na `main` enquanto uma carga estiver rodando

Publicar reinicia o serviço no Render, e o reinício mata a carga. Isso já
aconteceu **duas vezes**, uma delas causada por outra sessão do Claude
trabalhando no ERP, que juntou um ramo na main sem saber que havia carga em
curso.

**Pergunte antes de publicar. Sempre.** Trabalhar num ramo é seguro; juntar na
main não é.

### 2. Trabalho longo não roda dentro do gunicorn

O serviço sobe com `--workers 1 --max-requests 150`. O gunicorn **reinicia o
processo** a cada ~150 requisições — proteção contra vazamento de memória, posta
depois do OOM de julho de 2026. Com um worker só, esse reinício leva junto
qualquer thread de fundo.

Três cargas morreram por isso, sem deixar rastro. E a própria tela de
acompanhamento, consultando de 5 em 5 segundos, era parte do que as matava.

A saída **não** é mexer no `--max-requests`: ele protege os outros 14 módulos.
A saída está em `executar_sync.py` — processo separado e destacado.

### 3. Nada de abrir a base inteira em memória

A instância tem 2 GB, divididos com 14 módulos, e já teve OOM. O painel antigo
abria um arquivo de 4 MB que virava **179 MB** na memória. Hoje a reconstrução
inteira usa **14,6 MB** porque quem soma é o Postgres.

### 4. Tabelas em schema próprio

O ERP tem tabelas chamadas `titulos`, `categorias` e `rateios`. O espelho do
OMIE tem tabelas com esses mesmos nomes e significado completamente diferente.
Schemas separados são o que faz as duas conviverem.

### 5. O SQL é Postgres, não SQLite

O código do espelho nasceu falando com SQLite. **Três** construções que só
existem lá chegaram em produção, cada uma custando uma carga inteira:
`GROUP BY <apelido>`, `conn.cursor()` sem tradução, e `MAX(a, b)`.

`tests/test_painel_sql_portavel.py` varre a classe inteira desse problema.
Rode-o sempre que tocar em SQL.

### 6. A produção não é alcançável a partir dos testes

O `.env` da raiz aponta para o banco de **produção** — é assim que se
desenvolve local. Um teste que esqueça de dublar a conexão vai lá; aconteceu.
`db.py` agora recusa qualquer banco que não seja local e com "teste" no nome
enquanto o pytest roda.

### 7. Como falar com o dono

Ele não é programador. Português simples, o efeito e não a implementação, e o
risco sempre explícito. Nada de esconder o que não foi testado atrás de
"está pronto".

---

## Decisões já tomadas — não reabrir sem motivo novo

| Decisão | Por quê |
|---|---|
| Postgres do ERP, schema `painel` | O disco do Render é apagado a cada reinício; a configuração da prestação de contas não é regenerável |
| Módulo do serviço que já existe, não serviço novo | Sem custo adicional; reusa login, deploy e banco |
| Gráficos em SVG desenhado na página | O Plotly custava 3 MB de JavaScript por tela |
| Exportação em `.xlsx` (`openpyxl`), **não** CSV | Revertida em 03/09/2026: o relatório tem oito abas, e em CSV isso vira oito arquivos soltos. O dono pediu Excel. Escreve célula a célula, sem `pandas` |
| `pandas` não é dependência do painel | A única parte que o usava foi feita em Python puro |
| Migrações aplicadas por botão, nunca no boot | Uma migração com defeito no start derrubaria os 15 módulos juntos |
| Hora convertida para Brasília **na fonte** | O servidor roda em UTC; se cada tela convertesse, uma esqueceria |

---

## A conferência dos números

Cada tela foi comparada com a original, sobre a base real:

- a tabela `fato`: **185.422 linhas nas duas**, diferença máxima de **R$ 4,60**
  em R$ 343 milhões — arredondamento para centavos ao gravar;
- a prestação de contas, sócio a sócio: diferença máxima de **R$ 0,22** em
  R$ 11 milhões.

Se alguma tela for mexida, refaça a comparação. As telas originais estão em
`referencia_streamlit/` justamente para isso.

---

## O banco de produção recusou conexão em 03/09/2026 — passou

Na manhã de 03/09 o Postgres respondeu:

    FATAL: role "erp_admin" is not permitted to log in

Não era senha errada: era o servidor recusando o usuário. Na tarde do mesmo dia
o dono confirmou que painel e ERP voltaram a abrir. Fica registrado porque, se
acontecer de novo, **ERP e painel caem juntos** — usam o mesmo banco — e o lugar
de olhar é a instância do Postgres no Render, não a senha.

O que aquele dia deixou pendente continua pendente: o SQL do **bloco de aportes
nunca rodou contra a base real**. Ele passou pelo parser do Postgres, pelo teste
de portabilidade e pelos testes com dublê — nenhum dos três olha o número que
sai.

## A gravação no fato: de uma linha por comando para mil — 15/12/2026

**PUBLICADO em 15/12/2026, 18:43 UTC (15:43 em Fortaleza)** (`d15f2045`). O dono
disse "pode publicar ÀS 15:30"; a `main` andou exatamente nessa hora e a suíte
foi rodada de novo antes (14.329 passaram, nenhuma falha). Sem migração.
**Conferir:** na próxima Top Queries do Render, o INSERT no fato deve cair de
~185 mil chamadas por recálculo para algumas centenas.

Veio do chat de Obras, olhando as Top Queries do Render: duas formas do mesmo
`INSERT INTO painel.fato` entre as cinco consultas mais chamadas da base
inteira — 785.313 + 718.752 chamadas, uma linha cada, ~1 ms cada, **33 minutos
de banco**. (As duas "formas" são o mesmo comando: com os valores escritos no
texto, um `NULL` numa coluna muda o desenho da consulta para o Render.)
1,5 milhão de linhas ≈ 8 recálculos inteiros de ~185 mil.

**A causa:** `db._em_lote` usava `execute_batch`, que junta 500 comandos numa
ida ao banco — mas cada um ainda é um INSERT de UMA linha, que o banco lê,
planeja e executa sozinho. **O conserto:** o INSERT simples (só marcadores `?`,
nada depois do VALUES) vira UM comando de até 1.000 linhas (`execute_values`).
Vale para tudo que grava assim: fato, recebimentos, movimentos.

**O que ficou como estava, de propósito:** DELETE, UPDATE e o INSERT com
`ON CONFLICT`. Num comando de muitas linhas, a mesma chave duas vezes faz o
`ON CONFLICT DO UPDATE` dar erro — e uma página do OMIE pode repetir título.
Há teste para os dois lados.

**Medido aqui** (42 mil linhas, banco na mesma máquina): só a gravação, 6,1 s →
4,1 s. O recálculo inteiro quase não mudou aqui (11,9 → 11,7 s), porque o tempo
dele está em MONTAR as linhas, não em gravá-las. **No Render não foi medido**: lá
cada comando ainda paga a ida à rede; o número a olhar é a mesma Top Queries,
que deve trocar ~185 mil chamadas por recálculo por ~185.

**O que sobra, e não foi mexido (fica como relatório):**

- **O fato tem 18 índices** — cada linha gravada atualiza os 18. É o grosso dos
  4 s que sobraram na gravação. Alguns parecem se sobrepor (`ix_fato_pago`,
  `ix_fato_pago_ano`, `ix_fato_pago_data`); tirar índice exige ver quais telas
  usam cada um. Não estudado.
- **Sobre o ponto esperar na fila:** a atualização roda em PROCESSO SEPARADO,
  com conexões próprias — ela não ocupa as 10 conexões do serviço web. Mas
  divide o MESMO banco (processador e disco): enquanto ela grava, o resto fica
  mais lento. A madrugada é a hora dela; recálculo de dia ("Só refazer os
  números", "Atualizar agora") é o que pode ser sentido.

## "Atualizar só as receitas" — o botão rápido — 14/12/2026

**PUBLICADO em 14/12/2026, 23:05 UTC** (`5095c01f`), com o "pode" do dono. Sem
migração. Suíte local inteira, com a `main` dentro: 14.255 passaram, nenhuma
falha.

⚠️ **Lição deste dia, para quem começar num computador novo:** a cópia do
repositório pode vir com o histórico CORTADO (`git rev-parse
--is-shallow-repository` = true). Com ele cortado, a junção com a `main` deu
conflito em dezenas de arquivos de outras áreas e pareceu que a `main` tinha
sido reescrita — não tinha. `git fetch --unshallow origin` antes de juntar.

O dono: *"queria um botão que eu pudesse atualizar somente receitas, que é
rápido."* A atualização do dia lê os títulos a pagar (a maior parte da base),
um mês de pagamentos das duas naturezas, o cadastro de fornecedores, a
planilha de projetos e as obras dos lançamentos de conta, e refaz o fato
inteiro (~8 min só o recálculo, pela dica da própria tela).

### O que foi feito

Modo novo `receitas` (botão "Atualizar só as receitas", em Configurações, logo
depois de "Atualizar agora"), com processo separado e etapas na tela como os
outros:

1. **Títulos a receber** alterados no OMIE — o mesmo caminho da atualização do
   dia (`espelho._incremental_de_titulos`, extraído de `sync_incremental` sem
   mudar nada nele).
2. **Recebimentos** da mesma janela de um mês (`espelho.sync_so_receitas`):
   apaga na janela SÓ os movimentos de natureza R e regrava os que o OMIE
   devolver, na mesma transação. Pagamentos e lançamentos sem título ficam.
3. **Recálculo só das receitas** (`fato.reconstruir_so_receitas`): apaga e
   regrava as linhas de títulos a receber; despesas e lançamentos de conta
   corrente (`MARCA_LANCAMENTO_CC`) não são tocados; a tabela de recebimentos é
   refeita (ela é só de receitas).

E o **cabeçalho de toda tela**, quando a última atualização foi esta, diz as
duas datas: "Receitas de [data]" e "o resto de [data da última inteira]" — senão
"Dados de 14:00" faria parecer que tudo foi atualizado às 14:00.

### O que ele NÃO atualiza (fica para a atualização do dia)

- títulos a pagar e pagamentos;
- receita lançada **direto na conta**, sem título (rendimento, por exemplo): tem
  leitura de obra própria, que este botão não faz;
- cadastro de clientes (cliente novo pode aparecer sem nome até a do dia);
- planilha de projetos (obra nova pode aparecer "sem projeto" até a do dia);
- não avança o marcador da janela de pagamentos (ela não foi relida inteira).

### Não verificado

- ⚠️ **O filtro de natureza (`cNatureza`) da listagem de movimentos do OMIE não
  foi confirmado** contra o OMIE real. Se o OMIE recusar o campo na primeira
  página, a leitura segue sem ele (mais páginas, mesmo resultado: quem grava
  separa de novo). Há teste para os dois casos.
- **Tempo na base real não medido.** Base de teste com 40 mil despesas e 2 mil
  receitas: recálculo inteiro 6,3 s, só receitas 0,7 s. A leitura do OMIE é a
  parte que mais pesa na do dia, e esta lê uma fração dela.

## O "Total" do analítico sem juros e multa, e a conta do cenário guardada — 24/11/2026

**PUBLICADO em 24/11/2026, 18:14 UTC** (`bc0e6aa7`), com o "pode" do dono. Sem
migração. Suíte local inteira, com a `main` dentro: 12.869 passaram, nenhuma
falha.

### 1. A coluna "Total" do Despesas Analítico não somava juros e multa

O dono, com o relatório completo aberto, filtrando só o pago: *"quando eu somo
pago, juros e multa, bate com o total de custos e despesas no executado. Mas a
coluna que fala total não está somando o pago mais os juros mais a multa."*

Era verdade, na planilha, no PDF **e na tela**: o total de cada LINHA era só
`pago + a pagar`, enquanto o total do alto da tela (e o DRE) sempre contou os
encargos pagos. Agora o total da linha é `pago + a pagar + juros e multa pagos`,
e a soma dos totais das linhas dá o total da tela (há teste com banco).

**Decisão tomada junto, e que o dono pode reverter:** um título ainda EM ABERTO
pode trazer juros e multa PREVISTOS. O painel inteiro só conta encargo pago;
então nas colunas Juros e Multa passou a aparecer só o que foi pago — senão a
linha em aberto voltaria a ter um Total que não é a soma das vizinhas. O
previsto continua na linha (`encargo_previsto`), sem coluna. O valor que se
compara com a conta corrente (`valor_extrato`) segue com os números crus, como
era. **Não verificado:** se a base real tem título em aberto com juros previsto
(o cenário de teste tem, de propósito).

### 2. A conta do cenário fica guardada em memória

Pergunta dele: *"quando eu abro uma determinada obra, ele vai montar a ficha e
isso demora. Quando eu fecho e volto, tem que fazer todo o recálculo. A gente
não poderia gravar temporariamente esse cálculo? (…) se for mexer muita coisa,
deixa assim mesmo."*

Mexia pouco, e o ganho é maior que a ficha: Resultado, Por sócio, Evolução, a
ficha de cada obra e os relatórios pedem TODOS a mesma conta
(`web._calcular_cenario`), e cada clique a refazia do zero. Agora ela é guardada
(`consultas.lembrando_o_grande`) e vale enquanto NADA de que ela depende mudar:

- **a base** — o carimbo da última carga, o mesmo das listas pequenas; e
  `esquecer_listas`, que as alterações de classificação pelo painel já chamam;
- **as regras** — a chave é uma impressão (`_impressao_do_cenario`) do cenário
  inteiro, dos parâmetros gerais, dos sócios e dos ajustes: mudou qualquer um,
  a chave muda sozinha, sem ninguém precisar lembrar de invalidar;
- **prazo de 30 minutos**, como rede de segurança para um caminho de alteração
  que escape das duas travas de cima;
- **teto de 3 contas guardadas** (a mais antiga sai): a chave muda a cada regra
  alterada, e sem teto uma tarde de ajustes encheria a memória do serviço.

⚠️ **Quem usa o resultado de `_calcular_cenario` NÃO PODE alterá-lo** — o mesmo
dicionário é entregue a todos os pedidos. Conferido nos usos de hoje; código
novo que ordenar ou acrescentar em cima dele tem de copiar antes.

**Não medido na base real.** No banco de teste (minúsculo) a ficha foi de 89 ms
para 26 ms; o ganho de verdade depende do tamanho da base. Vale só dentro do
serviço: reiniciou (publicação, renovação), a primeira abertura refaz.

## Resultado por sócio, ficha da obra e conta corrente no DRE — 24/11/2026

**PUBLICADO em 24/11/2026, 14:00 UTC** (`3b550e92`), com o "pode" do dono. **Sem
migração.**

⚠️ **Foi publicado com o GitHub Actions VERMELHO, e não por causa do painel.** A
suíte do GitHub falhava na `main` desde 23/11 (duas publicações de outras áreas
antes desta) num teste do ERP:
`tests/test_manutencao_limpeza_banco.py::test_nenhuma_area_de_movimento_leva_obra_junto`
— o "zerar" tenta `DELETE FROM eventos` e o gatilho da tabela recusa ("eventos é
append-only"). **Só aparece com o banco de teste criado do zero**, que é como o
GitHub roda; num banco de teste já usado ele passa — por isso a suíte local
dava verde. Reproduzido aqui apagando os bancos de teste: 1 falha, essa.
Com o banco já usado: 12.818 passaram, nenhuma falha. O chat do painel NÃO
mexeu nisso (é do ERP); o dono foi avisado para passar ao chat do ERP.

**Lição para quem publica:** a ferramenta de ler o log do GitHub só devolve o
FIM do log (teto de 5.000 linhas), e o fim é um despejo do Postgres — o nome do
teste que falhou fica fora do alcance. Para descobrir, apagar os bancos
`erp_teste_gw*` e rodar a suíte inteira local: é a condição do GitHub.

O dono pediu três coisas, viu um desenho clicável com números inventados (página
privada dele no claude.ai, fora do repositório) e confirmou: *"Quanto à tela 1,
ok, pode ser daquela forma"* — a visão que abre é a de **antes da estrutura e
dos juros**; a outra é o resultado final. Sobre a ficha e o DRE: *"já dá para
imaginar, está mais ou menos no rumo"*. Foi lido como confirmação das três.

### O que foi feito

1. **Tela "Por sócio"** (`/painel/prestacao/por-socio`, botão novo no menu da
   prestação): a grade obra × sócio. Em cada obra, a parte de cada um — verde ou
   vermelha, com o percentual dele embaixo —, agrupada por projeto. No fim, a
   passagem: soma do resultado direto, (−) estrutura apropriada, (−) juros
   apropriados, (±) taxa de administração das parcerias (só se houver obra com
   parceiro) e = resultado final de cada um. Planilha e PDF (`baixar/por_socio`).
2. **Ficha da obra, em janela por cima da tela** (ele pediu modal): abre ao
   clicar no nome da obra em "Por sócio", no Resultado e na Evolução (ali, um
   "ficha ↗" ao lado do nome). Quatro partes: resumo (receita, despesas por
   grupo e categoria, resultado direto, estrutura, juros, final, parte de cada
   sócio), mês a mês, **por conta corrente**, e **conferir com o DRE**. Relatório
   da obra em PDF e planilha (`baixar/obra`).
3. **No DRE**, o quadro de despesas ganhou a terceira opção de "Quebrar por":
   **Conta corrente** (além de Grupo e Categoria), com o número de pagamentos e
   o total.

### As decisões de construção, e o motivo

- **Nenhuma das três faz conta nova.** `prestacao.quotas_por_obra` passou a
  devolver as quatro PARCELAS de cada quota (`parte_direto`, `parte_estrutura`,
  `parte_juros`, `parte_taxa`), que somam a quota — a conta da quota não mudou.
  A grade (`por_socio.py`) só as arruma. A ficha (`ficha_obra.py`) usa os
  totais do cenário e o detalhe de `consultas.detalhe_da_obra`, que tem a MESMA
  régua de `apuracao_por_obra_mes` (mesmas linhas, mesma medida, encargo dentro
  da despesa), agrupada por categoria. Há teste conferindo que as categorias
  somam a despesa da prestação, nas duas medidas.
- **A ficha diz quando NÃO fecha**, em vez de esconder: se a soma das categorias
  não der a despesa, ou se a prestação divergir do DRE da obra, aparece em
  vermelho. Obra com corte no cenário ("só até tal mês") diverge do DRE de
  propósito, e a ficha explica.
- **No DRE a conta corrente virou opção de "Quebrar por", não um quadro a mais**
  — é o mesmo quadro, o mesmo dinheiro, agrupado de outro jeito; o total fecha
  com "Pagas (executado)" das outras quebras. O desenho mostrava um quadro
  separado; ficou assim por ser mais simples de achar e de conferir.
- **Conta corrente só existe no que foi pago ou recebido.** Na quebra por conta a
  visão é sempre a das pagas. Na ficha de um cenário pelo comprometido, o quadro
  de conta avisa que soma menos que a despesa do resumo. Imposto retido pelo
  cliente não entra nos recebimentos (nunca passou pela conta).
- **Um pagamento rateado em várias obras conta UMA vez** no número de
  pagamentos do DRE (conta-se título + dia, não linha).
- **Quem só lê a prestação vê tudo** — a coluna de todos os sócios e a ficha de
  qualquer obra —, pela decisão de 16/11 ("quem vê só leitura, vê também"). Mas
  **os lançamentos por trás da ficha só abrem para o administrador**, como na
  Evolução.
- **A ficha vem inteira num pedido só** (as quatro partes; a troca é na tela):
  abrir uma obra custa UMA conta do cenário, não quatro.
- **A última linha da grade NÃO tem os ajustes** (retiradas, aportes): é a soma
  das quotas. Os ajustes continuam na "posição de cada um", no Resultado, e a
  tela diz isso.

### Pessoal, caixa e analítico na ficha — pedido logo depois de publicar (24/11/2026)

**PUBLICADO em 24/11/2026, 15:38 UTC** (`29bea5e2`), com o "pode" do dono. Sem
migração. Suíte local inteira, com a `main` dentro: 12.829 passaram, nenhuma
falha. O GitHub Actions ainda rodava na hora — e segue vermelho na `main` pelo
teste de limpeza do ERP descrito acima, que não é do painel.

O dono abriu a ficha no ar e pediu: *"o custo com despesa com pessoal, mês a
mês, bem como o caixa da obra (…) isso preciso que saia na planilha também, e
no relatório e planilha eu queria que também saísse o analítico das despesas e
receitas, que aí fica mais completo."*

- **Mês a mês** ganhou três colunas: "— da qual, pessoal" (a parte da despesa
  que foi mão de obra: está DENTRO da despesa, não soma de novo), "Caixa do
  mês" e "Caixa acumulado". O caixa é o MESMO da Evolução — o que a obra
  recebeu menos o que pagou (com aporte), e o acumulado já descontada a
  estrutura, que é o que decide os juros. A coluna "Acumulado" virou
  "Resultado acumulado" para não confundir com a de caixa.
- **Relatório e planilha da obra** ganharam duas abas no fim: "Receitas -
  analitico" e "Despesas - analitico", lançamento a lançamento
  (`consultas.lancamentos_da_obra`, a mesma régua da apuração; há teste
  conferindo que a soma dá a despesa e a receita da ficha). O imposto retido
  aparece na lista de receitas marcado como "Retido na fonte" e fica fora do
  total. **O analítico NÃO aparece na tela** — ele pediu no arquivo; na tela o
  administrador já abre os lançamentos pelo nome do grupo ou da categoria.
- No PDF, lista com mais de 2.500 lançamentos sai cortada (com aviso) e
  completa na planilha — regra que o PDF do painel sempre teve.

### O que NÃO foi verificado

- **Nunca rodou contra a base real.** Testado com dados inventados e com a suíte.
- **Título pago em mais de uma conta:** cada parte paga é uma linha do `fato`
  com a conta dela, então a soma por conta deve fechar — mas isso não foi visto
  com um caso real.
- O tempo de abrir a ficha com a base real: é uma conta do cenário inteira por
  obra aberta, como trocar de obra na Evolução.

## O extrato conferível — dia a dia, com saldo — 24/11/2026

**PUBLICADO em 24/11/2026, 19:25 UTC** (`578d19de`), com o "pode" do dono. Suíte
local inteira, com a `main` dentro: 12.883 passaram, nenhuma falha. **TEM
MIGRAÇÃO (029):** ele foi avisado para apertar "Aplicar atualizações do banco"
em Configurações — se a tela disser "falta aplicar as atualizações", é isso. Sem
ela a tela abre do mesmo jeito (só não deixa informar saldo nem marcar dia) —
testado, por causa da queda de Configurações em 11/11.

O dono pediu para ver o extrato de uma conta **dia a dia, com o saldo do dia**,
cada lançamento dizendo a que se refere, o rateado abrindo por obra — para pôr
ao lado do extrato do banco: *"isso traz mais credibilidade ao que está
lançado"*. Viu um desenho, e sobre a única dúvida que travava respondeu: *"vai
precisar ser informado o saldo inicial, para poder bater."*

### O que foi feito

É uma **terceira visão da tela "Extrato de Conta"**, não uma tela nova: "Dia a
dia, com saldo", ao lado de "Lista de lançamentos" (a de sempre, renomeada) e
"Transferências entre contas". **O administrador, com UMA conta escolhida na
barra, passa a cair nela**; a lista continua a um clique.

- **Uma conta e um período** (sem período: o mês corrente até hoje).
- **Saldo antes do período, depois de cada movimento e no fim de cada dia.**
- **Uma linha por movimento do banco**: o mesmo título no mesmo dia é uma linha,
  com o valor que saiu ou entrou, e abre nas obras (ou categorias) quando rateado.
- Em cada linha: tipo (receita, despesa, transferência, fora do resultado), quem,
  CNPJ, categoria e grupo, obra, documento, número no OMIE, observação, Pipefy.
- **"Conferi com o banco" por dia** (fica verde e conta num placar).
- **Planilha e PDF** do mesmo extrato, com o resumo por dia.

### As decisões, e o motivo

- **O saldo de UM dia é informado** (tabela `extrato_saldo_informado`, uma linha
  por conta: o saldo AO FIM do dia, como o banco imprime) e o dos outros sai
  dele, para frente e para trás. O painel sabe o que andou na conta, não quanto
  havia nela; e o saldo que o OMIE informa nunca teve o formato confirmado
  (`conferencia_saldo.py`). Sem saldo informado a coluna mostra a variação, e
  a tela diz isso. Saldo negativo é aceito; saldo em branco é erro, não zero.
- **A régua é a da conferência de saldo**: o que foi pago ou recebido, COM juros
  e multa, SEM o imposto retido pelo cliente, e sem corte de DRE (transferência,
  aporte, tarifa e rendimento aparecem). A "Lista de lançamentos" antiga usa só
  `pago_recebido` — por isso as duas visões podem diferir em centavos de juros.
- **Só o administrador.** Quem tem login próprio vê a conta recortada nas obras
  dele, e saldo de conta pela metade não é saldo. Ele continua na lista. Os dois
  pontos de gravação são `painel.api_extrato_*`, que o prefixo `api_` já fecha.
- **Sem busca nem filtro de categoria nesta visão**: filtrar linhas quebraria o
  saldo. Para procurar, a lista.
- **Teto de 6.000 linhas por período**, cortando em dia inteiro (metade de um
  dia daria saldo do dia errado), com aviso para encurtar.

### O que ela NÃO consegue, e a tela diz

- **Lote:** se o banco debitou vários títulos num lançamento só, ele mostra uma
  linha e o painel uma por título — o OMIE não guarda o vínculo.
- **Ordem dentro do dia:** é a do número do lançamento, não a do banco. O que se
  confere é o saldo no fim do dia.
- **Não confere sozinho com o banco**: é para o olho. Ler o arquivo do banco
  (OFX) e casar linha a linha seria o passo seguinte, se ele pedir.

### O que NÃO foi verificado

- **Nunca rodou contra a base real.** Testado com dados inventados e com a suíte.
- Se na base real o mesmo título aparece mais de uma vez no mesmo dia e na mesma
  conta por motivo que NÃO seja rateio (duas parcelas, por exemplo): viraria uma
  linha só, com o valor somado.

## A evolução do rateio para os sócios — tela e relatório — 16/11/2026

**PUBLICADO em 16/11/2026, 22:30 UTC** (`b2eaa1e4`), com o "pode" do dono, junto
com os cenários por pessoa. **Não tem migração própria** (a 028 é da leva dos
cenários — o dono foi avisado para apertar "Aplicar atualizações do banco").

O dono mostrou a prestação a um dos sócios e saiu com o pedido: **o número final
não basta**. *"Os sócios não vão se conter apenas com o cálculo final, sem
compreender na minúcia como é que aqueles valores estão chegando e sendo
apropriados (…) precisa poder observar por obra, por projeto, por estrutura."*
Ele pediu para VER uma tela antes de construir; viu um desenho clicável com
números inventados (página privada dele no claude.ai, fora do repositório) e
respondeu as quatro perguntas:

| Pergunta | Decisão dele |
|---|---|
| Período | **a vida toda** — "a prestação de contas é global, então vamos ver tudo" |
| Quem só lê a prestação | **vê também** |
| Obra fora da prestação | **não se exibe** |
| Tela primeiro, relatório depois? | **tudo junto** |

### O que foi feito

- **Tela "Evolução"** (`/painel/prestacao/evolucao`, botão novo no menu da
  prestação): o caminho do dinheiro (matriz → fica / é da BWSFILIAL / rateia;
  filial; juros → quanto cada estrutura absorveu, e se a conta fecha); colunas
  mês a mês; a árvore **estrutura › projeto › obra** (ou por projeto, ou por
  obra); a **ficha mês a mês** de qualquer nó; e, ao clicar num mês, **a conta
  dele em palavras**, passo a passo.
- **Relatório** (`/painel/baixar/evolucao`, planilha e PDF): as mesmas tabelas.
  Da empresa inteira, ou o recorte de uma estrutura, de um projeto ou de uma
  obra (`ver=`). O PDF tem uma versão "com a ficha de cada obra"
  (`obras=todas`), que é escolha de quem baixa.

### As decisões de construção, e o motivo

- **NÃO HÁ CONTA NOVA.** `evolucao.py` só reorganiza o que
  `web._calcular_cenario` devolve. Para isso `prestacao.calcular_rateio_do_cenario`
  e `alocar_juros_por_deficit` passaram a devolver um `detalhe` (as parcelas de
  cada obra em cada mês, as partes do mês, o custo por grupo, o buraco de cada
  obra) — **sem mudar nenhum número de `alocacoes`**. Há teste conferindo que a
  soma das parcelas dá a alocação e que a árvore fecha com o Resultado. Uma
  segunda conta ao lado da primeira seria um segundo número para o mesmo fato.
- **Custo absorvido é dito positivo** ("absorveu R$ 41.239"), como na página
  "Como é feita"; o caixa mantém o sinal.
- **O lado principal abre direto nas obras** — ele É um projeto só; abrir
  "projeto" dentro dele repetiria a linha. No relatório, a ficha de um projeto
  que é a estrutura inteira também não se repete.
- **Sem projeto principal não há visão "por estrutura"**: cai para "por projeto".
- **Os lançamentos por trás de um mês só abrem para o administrador.** A tela de
  lançamentos segue as obras liberadas a cada pessoa, e a matriz (onde está a
  folha) não é obra de ninguém. Liberar isso a quem só lê é decisão do dono —
  ficou perguntado.
- **O PDF com a ficha de cada obra é opção, não padrão.** Medido com 174 obras
  × 60 meses: ~12 s de processador para montar (o padrão, com estruturas e
  projetos, leva ~1 s). Roda dentro do gunicorn; se pesar no uso real, o
  caminho é mandá-lo para processo separado, como o "Só refazer os números".
- **A ficha abre na própria página, não em janela por cima** — no celular a
  janela esconde a tabela de onde se veio. A árvore abre e fecha sem ir ao
  servidor; trocar de nó recarrega a página (refaz a conta, como o Resultado).
- De carona: os botões do menu da prestação **não quebravam linha no celular**
  e empurravam a página 62 px para o lado, nas quatro telas. Consertado no
  `painel_prestacao_nav.html`.

### O que NÃO foi verificado

- **Nunca rodou contra a base real.** Testado com um ano de dados inventados
  (5 obras, 2 estruturas) e com a suíte. O tempo da tela com as ~174 obras e
  os ~6 anos reais é desconhecido — ela faz a mesma conta do Resultado mais a
  montagem da árvore.
- O gráfico mensal com ~80 meses foi desenhado para rolar de lado; só foi visto
  com 12.

### A consultoria pedida no mesmo dia (resumo — a íntegra ficou no chat)

O dono pediu uma análise contábil, financeira e jurídica do modelo, para saber
se o defende numa discussão entre sócios. **Veredito dado:** a lógica do rateio
é defensável (o que tem dono vai para o dono, só o comum é rateado; mão de obra
mês a mês captura a DURAÇÃO da obra, que faturamento não captura; juros para
quem estava no vermelho). **O que está frágil não é a fórmula:**

1. não há acordo assinado entre os sócios — e ele é sócio, administrador e
   autor das regras;
2. os percentuais por período ("50% em 2022") são estimativa sem fato escrito
   que os sustente;
3. a régua mede REAIS do grupo de pessoal da obra, não quantidade de gente
   (rescisão infla o mês; empreiteiro fora do grupo não pesa; obra no começo ou
   encerrada demanda sem ter folha);
4. uma régua só para custos de natureza diferente;
5. a prestação é pelo PAGO e o balanço é por competência — só se distribui
   lucro que existe no balanço;
6. dinheiro sem dono declarado (receita da matriz desconsiderada, obras fora,
   sobras, não apropriado);
7. obra com caixa sobrando financia a outra de graça (só juro de banco é
   repartido); e o juro do buraco de obra encerrada passa para as outras;
8. os números se mexem (a conta é refeita do OMIE) e a base tem pendências.

**Sugerido e NÃO construído (só se ele pedir):** campo de MOTIVO por regra;
comparação de réguas lado a lado; **fechamento** que congela a versão aprovada.

**As respostas dele, no mesmo dia (16/11/2026):**

- A **BWSNE é filial do mesmo CNPJ** — uma empresa só, um balanço só.
- **Há acordos assinados que regem a distribuição do resultado** ("todo o
  rateio está documentado").
- **Empreiteiro e terceirizado NÃO entram na despesa com pessoal** — ficam em
  categoria à parte. Logo a régua de mão de obra mede só a folha própria.
- **A prestação vai gerar a EQUALIZAÇÃO entre os sócios** — ou seja, dinheiro
  vai mudar de mão por causa destes números.
- **Não há combinado anterior** sobre o critério (entendimento do chat: a
  frase veio truncada pelo ditado — "Nada do sabão. Nenhum combinado anterior").

**Duas decisões dele que ENCERRAM pontos da análise — não reabrir:**

1. **A divisão entre os sócios não é problema.** *"O rateio entre os sócios,
   isso não é problema. Esqueça isso. (…) Já é um acordo consolidado."* O que
   está parametrizado no painel segue o acordo. O chat tinha perguntado se os
   acordos diziam COMO a matriz e os juros entram no resultado da obra; ele
   respondeu que o assunto está resolvido entre eles.
2. **Empreiteiro NÃO entra na régua, e é de propósito.** O motivo, dele: o
   empreiteiro pode ter dez funcionários, mas para a matriz é **uma pessoa só
   que se paga**; compras é da obra, não do empreiteiro; a sala técnica não tem
   relação com ele. *"Quanto mais empreiteiro, a obra se torna mais fácil — e
   essas obras mais fáceis são as mais rápidas. Meio que uma coisa corresponde
   à outra."* A comparação de réguas contando empreiteiro, que o chat tinha
   sugerido, **foi dispensada**.

**O motivo da régua NÃO vai escrito na página "Como é feita".** O chat pôs dois
parágrafos lá por conta própria (por que mão de obra e não faturamento; por que
empreiteiro não entra) e o dono mandou tirar no mesmo dia: *"não quero isso"*.
Tirado antes de publicar. Texto para os sócios lerem só entra a pedido dele.

## Cada pessoa com os próprios cenários, a partir do que já existe — 13/11/2026

**PUBLICADO em 16/11/2026, 22:30 UTC** (`b2eaa1e4`), com o "pode" do dono. **Tem
migração (028):** ele foi avisado para apertar "Aplicar atualizações do banco"
no mesmo momento — se algo da prestação falhar, conferir primeiro se apertou.

O dono: *"a prestação de contas está meio como se estivesse vinculada a apenas
um usuário (…) eu queria que cada usuário que tem acesso à prestação possa
fazer suas edições, do jeito que ele quiser. Todavia, que ele pudesse
aproveitar o que já está editado — eu já criei um cenário e tudo, aí eu queria
que o próximo usuário fizesse a partir dali."*

**O desenho: cada cenário tem DONO** (`cenario.dono_id`, migração 028; vazio =
do administrador).

- Quem tem a caixinha da prestação no cadastro de acesso **vê** os cenários do
  administrador (sem alterar) e os **dele**. No cenário do administrador
  aparece "Criar a minha cópia para editar": a cópia leva a régua, todas as
  regras das contas (com período e valor fixo), quem recebe, quem divide e o
  que está fora — e passa a ser dele. Também pode criar um do zero e apagar
  os dele.
- **O cenário de uma pessoa não aparece para outra.** O administrador vê os de
  todos, com o nome de quem é, e pode alterar qualquer um.
- **Os Cadastros continuam só do administrador** (sócios, ajustes, fora da
  análise geral, projeto das obras, centros de custo da matriz e da filial,
  categorias de juros): valem para todo cenário, e "projeto das obras" muda
  quem enxerga cada obra. A pessoa os vê, não altera.
- O nome do cenário passou a ser único **por dono** (era na tabela inteira).
- Apagar o acesso da pessoa apaga os cenários dela (ON DELETE CASCADE).

**Quem garante:** `auth.exigir_login` deixa a pessoa chegar a
`painel.cenario_gravar`; **a rota** confere o dono antes de qualquer ação
(`cenarios.altera / enxerga`) e responde "não encontrado" para cenário de
outro. `apagar_participacao` passou a exigir que a participação seja do
cenário do pedido (antes apagava pelo número, de qualquer cenário). Sem a
migração 028, só o administrador grava — como era.

**Decisão minha, dita a ele:** não criei uma segunda caixinha. A que existia
("só ver") passa a dar também os cenários próprios — a cópia de uma pessoa não
altera nada de ninguém e mostra o mesmo dado que ela já via. O rótulo mudou.
A chave continua `prestacao_leitura`.

### Achado e consertado junto: baixar o cenário dava erro

O teste da cópia achou: **desde 12/11 (período com fim), baixar a planilha ou
o PDF de um cenário COM regra por período respondia erro 500** — o trecho que
escreve os parâmetros (`_abas_do_cenario`) ainda lia a regra no formato de
antes das três partes. Estava no ar; o dono não tinha reclamado. O teste de
download que existia usava um cenário sem regra nenhuma, e por isso passou.
Agora há um com período fechado, só "até", "a partir de" e valor fixo.

## A baixa com desconto puxava o recebimento inteiro para a data dela — 12/11/2026

**PUBLICADO em 12/11/2026, 15:49 (UTC)** — `fe87630b`, com o "pode" do dono e
a bateria completa verde aqui (10.996) e no GitHub. Sem migração.
**O conserto só aparece depois de refazer os números** (Configurações › "Só
refazer os números", que não baixa nada do OMIE — ou a carga da madrugada): é
em como o `fato` é montado. Avisado ao dono.

**Perguntar ao dono no próximo chat:** se, depois de refazer os números, a
medição dele voltou para 2020/2021 na Receita de Obra e no fluxo. Se não
voltou, pedir a obra e a medição e ler as pernas do título.

O dono: uma medição recebida em parcelas em 2020 e 2021, com R$ 5.000 que
ficaram faltando; em 06/06/2026 ele deu um desconto e baixou o resto — e o
painel passou a mostrar **o recebimento inteiro em junho de 2026** (no fluxo
financeiro também). Efeito direto nos juros: a obra ficou "no vermelho" por
seis anos na régua do déficit.

**O que o código fazia** (`sync/fato._escolher_recebimentos`): o OMIE guarda a
baixa em duas pernas — a consolidada, com o **desconto dentro** do valor
quitado (é por isso que o realizado do título é "quitado − desconto"), e os
créditos bancários, só com o dinheiro que entrou. As duas somas eram
comparadas cruas; com desconto, deixavam de fechar pelo valor dele, e a regra
caía na consolidada: **uma linha só, na data da última baixa**.

**O conserto:** compara-se DINHEIRO (valor − desconto). Os créditos valem
quando fecham com a consolidada em dinheiro, ou com o realizado do título; e,
quando ficam as consolidadas, cada uma vale pelo dinheiro dela — a perna que é
só desconto não vira recebimento. A soma do título não muda.

**O que NÃO foi verificado:** eu não vi as pernas reais desse título no
espelho. O teste reproduz o sintoma com as duas formas em que o OMIE costuma
guardar (uma consolidada com o total; ou uma perna liquidada por baixa) e
falha sem o conserto — mas se esse título tiver uma terceira forma, o
problema continua. Para conferir: depois de refazer os números, olhar a
medição na Receita de Obra e o fluxo da obra; se ainda estiver tudo em 2026,
pedir ao dono o número do título e ler as pernas pela conferência
"de onde veio a conta de um título" (`painel.conta_do_titulo`).

**Alcance:** vale para todo título, a receber ou a pagar, baixado com
desconto. Outras obras podem mudar de mês em receita/despesa depois de refazer
os números — é o conserto, mas muda número que já foi visto.

## Um VALOR FIXO que fica no BWSCE antes dos percentuais — 12/11/2026

**PUBLICADO em 12/11/2026, 15:19 (UTC)** — `bd3a3d75`, com o "pode" do dono e
a bateria completa verde aqui (10.991) e no GitHub, já com a `main` dos outros
chats. Foi junto a janela de receitas do DRE (seção abaixo).

**Fica com o dono:** apertar **"Aplicar atualizações do banco"** (migração
027) — sem ela o painel funciona, mas recusa gravar o valor fixo.

**Perguntar ao dono no próximo chat:** se o valor fixo deu o número que ele
esperava com os dados reais; o que as "outras receitas" da matriz são; e a
resposta sobre os 13.796.222,19 (ver "Ainda em aberto com o dono", abaixo).

O dono: *"num determinado período, eu quero desconsiderar do rateio um
determinado valor. (…) tenho 2 milhões de custo, deixarei 500 mil
exclusivamente na matriz e farei rateio de 50/50 no resto. Dessa forma a
matriz absorve 1.250 mil e a filial 750 mil."* É o pró-labore dos sócios, que
ele não quer ratear.

- Cada **linha de período** ganhou o campo **"antes, ficam R$"** (coluna
  `valor_fica`, migração 027). O valor sai do total que segue a linha no
  período e fica inteiro no BWSCE; os percentuais valem para o que sobra.
- **Como entra na conta** (`prestacao.partes_com_valor_fixo`): o total do
  período é um só, então o valor vira um percentual efetivo aplicado igual a
  todos os meses dele — o valor fixo se espalha na proporção do custo de cada
  mês. Por isso `calcular_rateio_do_cenario` e `_contas_da_matriz` passaram a
  rodar em **duas passadas** (primeiro o total de cada linha de regra).
- O exemplo dele é teste: 2 mi, 500 mil destacados, 50 fica / 50 filial →
  1.250 mil e 750 mil. **Atenção ao "50/50":** no exemplo ele quis 50% no
  BWSCE e 50% na BWSFILIAL (os dois campos preenchidos). Se ele deixar o
  segundo em branco, os outros 50% **rateiam entre todas** — que é outra
  conta. Avisei.
- Valor maior que o total do período: fica tudo, e a linha avisa em vermelho.
- Só o valor, sem percentual, também é regra (o resto rateia inteiro).
- O valor é do total **que segue a linha**: na linha do grupo, não conta a
  categoria com regra própria nem o lançamento marcado um a um, nem os juros.
- Só existe nas linhas de período (com data) — não na linha principal da conta.

## A janela de receitas do DRE não fechava com a linha do DRE — 12/11/2026

Publicado em 12/11/2026 junto com a seção de cima. Sem migração própria.

O dono abriu as receitas da matriz no DRE: a linha dizia R$ 459.464,10 de
receita bruta e a janela somava R$ 68.343,21 (6 títulos). **Causa, lida no
código:** a janela lista as MEDIÇÕES (`RECEITA_DE_OBRA` — categoria "Receita
de Obras" e o retido dela); a linha do DRE soma **toda** receita de análise
DRE — também rendimento, estorno, devolução. Os R$ 391.120,89 que faltam são
"outras receitas". **O que elas são eu não vi**: a janela nova é que mostra.

- A janela ganhou o quadro **"Outras receitas — não são medição"**, um título
  por linha (`consultas.outras_receitas_titulos`), e a conta **"Para bater com
  o DRE: medições + outras receitas = Receita Bruta"**.
- Limite conhecido: a janela do "executado" lista os títulos QUITADOS; o DRE
  soma também o recebido em parte de título ainda aberto. Se um dia a conta
  de baixo não fechar por isso, é esse o motivo — não mexi.

**Ainda em aberto com o dono (12/11):** ele disse que "ainda aparece valor
diferente nos custos da matriz" (13.796.222,19). Duas leituras, e eu perguntei:
(a) ele compara com a última linha do DRE, que é resultado — a decisão dele
foi DESCONSIDERAR a receita, e aí o custo é mesmo 13.796.222,19; para dar
13.337.568,09 a receita teria de ABATER o custo; (b) falta o "CONS -
Escritório Central" na lista da MATRIZ: os números dele dão 13.349.966,79 −
13.337.568,09 = 12.398,70 entre o DRE dos dois centros e o do projeto BWS, o
que é compatível com esse centro não estar no projeto BWS nem na matriz. Não
conferido.

## Custo × resultado do DRE, e a linha de totais por obra — 12/11/2026

**PUBLICADO em 12/11/2026, 12:49 (UTC)** — `e7ce80f7`, com o "pode" do dono e
a bateria completa verde aqui (10.967) e no GitHub. Sem migração.

**Perguntar ao dono no próximo chat:** o que o quadro "Conferir com o DRE"
mostrou para as outras duas diferenças (12.398,70 entre o filtro por obra e o
por projeto; 29,48 no BWSNE) — eu supus que fosse receita, e não conferi.

O dono, já pelo executado, colou os números que não batiam:

| O que ele olhou | Valor |
|---|---|
| "Como é feita": a matriz custou | 13.796.222,19 |
| DRE — BWS Construções + CONS - Escritório Central | 13.349.966,79 |
| DRE — projeto BWS | 13.337.568,09 |
| "Como é feita": a filial (BWSNE) custou | 700.857,01 |
| DRE — obra BWSNE | 700.827,53 |

**O que os números dele mostram, sem eu ver a base:** 13.796.222,19 −
13.337.568,09 = **458.654,10**, que é, ao centavo, a "= Receita Líquida" do
projeto BWS no DRE que ele tinha colado na véspera. Ou seja: ele comparou o
**custo** (o que a prestação divide — a linha "= Total Custos/Despesas") com o
**resultado** (a última linha do DRE, que desconta a receita lançada ali). As
outras duas diferenças (12.398,70 entre o filtro por obra e o por projeto;
29,48 no BWSNE) têm a mesma cara — receita — mas **eu não conferi**: a tela
nova é que mostra, com o dado dele.

**O que foi feito:**

- O quadro da montagem virou **"Conferir com o DRE, centro de custo por centro
  de custo"**: custo, receita líquida e resultado de cada centro de custo da
  matriz e de todo centro que tenha lançamento do projeto dela — pela coluna
  `projeto` da linha, a mesma que a tela do DRE filtra
  (`consultas.despesa_e_receita_por_centro`). Diz, em palavras, quando o DRE
  desconta receita. A filial e a "Como é feita" ganharam a mesma frase.
- **Linha de totais** no "Resultado por Obra" do menu e no quadro por obra da
  prestação (*"eu olho na DRE geral e olho aqui, os valores têm que estar
  batendo"*).

**DECISÃO DO DONO — a receita lançada na matriz é DESCONSIDERADA.** Há
receita nos centros de custo da matriz (458 mil, pelo DRE dele). Expliquei os
três destinos possíveis (corrigir a obra no OMIE, abater o custo, linha à
parte para os sócios) e ele respondeu, em 12/11/2026: *"essa receita gostaria
que fosse desconsiderada."* Fica como estava: **não vai para obra nenhuma e
não abate o custo que se divide**. As telas dizem isso com essas palavras.
Consequência que ele aceitou ao decidir: o resultado somado da prestação fica
menor que o do DRE geral nesse valor. Não reabrir sem motivo novo.

## Período com começo e FIM, o dinheiro de cada período e a lacuna — 12/11/2026

**PUBLICADO em 12/11/2026, 01:04 (UTC)** — `82ee622f`, com o "pode" do dono e
a bateria completa verde aqui (10.965) e no GitHub, já com a `main` do outro
chat (Análise de SPs) trazida para o ramo. Foi junto a prestação só para
leitura (seção abaixo).

**Fica com o dono, e eu não tenho como conferir daqui:**
1. apertar **"Aplicar atualizações do banco"** (migração 026) — sem ela o
   painel funciona, mas recusa gravar o "até";
2. trocar a **Base do cálculo** do cenário dele para Executado (passo 5), se
   é pelo executado que ele quer trabalhar — o cenário que já existe não muda
   sozinho;
3. marcar a caixinha "Prestação de Contas — só ver" para quem ele quiser.

**Perguntar ao dono no próximo chat:** se "a matriz gastou" bateu com o
executado do DRE do BWS (13.795.975,61 na conta dele), se os valores por
período fazem sentido, e se o acesso só de leitura ficou como ele queria.

O dono, usando a tela já publicada: *"nas regras de período não tem ATÉ (…)
era melhor a gente definir o período de tanto a tanto, não só a partir de. Ou
você botava o período exato, ou então até determinada data"*; *"queria saber
quanto ficou para cada uma, já na mesma linha, por cada período"*; *"e se
ficar uma lacuna? O sistema acusa?"*

- **Cada linha de período tem "de" e "até"** (coluna `ate`, migração 026).
  Só o "de" = dali em diante; só o "até" = do início até ali (gravado com
  começo `0001-01`, para não brigar na chave com a linha da conta, `1900-01`).
- **Qual vale num mês** (`prestacao.regra_da_conta`): o período que cobre o
  mês; se mais de um cobre, o que começou por último; se nenhum cobre, a
  linha da conta; sem ela, o nível de cima.
- **Sobreposição de dois períodos com fim é recusada** ao salvar, com o nome
  da conta. Fim antes do começo, também.
- **Lacuna não é erro, é aviso**: os meses entre dois períodos que nenhum
  outro cobre aparecem em vermelho na conta ("⚠ lacuna") e num aviso no topo
  do passo 2, dizendo que neles vale a linha da conta.
- **Cada linha de período mostra o dinheiro que a segue**: o total do período
  e quanto fica, quanto é da BWSFILIAL e quanto rateia. Na linha do GRUPO
  entra só o que segue a regra do grupo — categoria com regra própria fica
  na linha dela. Juro de empréstimo não entra (régua do déficit).
- Sem a migração, o painel lê e grava como antes; só o "até" é recusado, com
  o aviso de aplicar a atualização.

**Executado × comprometido.** Ele viu "a matriz gastou −14.699.912,50" e
disse que o valor "não existe": é o COMPROMETIDO (pago + a pagar) — bate com a
terceira coluna do DRE do BWS que ele mesmo colou. *"Gostaria de trabalhar com
o executado."* A escolha já existia (passo 5 › Base do cálculo); agora o
quadro diz qual das duas está valendo, com o atalho para trocar, e **cenário
novo nasce pelo executado**. O cenário que ele já tem só muda se ele trocar.

## A prestação compartilhada, só para leitura — 11/11/2026 (noite)

Publicado em 12/11/2026, 01:04 (UTC), junto com a seção de cima. Sem migração
própria.

O dono: *"compartilhar prestação de conta com um determinado usuário: ele vai
poder visualizar parâmetros etc., mas não pode mexer em nada."*

De manhã a prestação tinha virado só do administrador (ela mostra a empresa
inteira e a parte de cada sócio). Volta como **decisão dele, pessoa por
pessoa, e só como leitura**:

- No cadastro de acesso (Configurações) há a caixinha **"Prestação de Contas —
  só ver (mostra a empresa inteira e a parte de cada sócio)"**. O rótulo diz o
  que ela entrega porque **ela não respeita as obras marcadas** da pessoa.
- Quem a tem abre, **só com GET**: o resultado, "Como é feita", a montagem e
  os cadastros (`auth.LEITURA_DA_PRESTACAO` — lista fechada, por nome; rota
  nova da prestação nasce fechada). Baixa o relatório do cenário. **Qualquer
  gravação responde "não encontrado"** — é o servidor que garante.
- Nas telas, um aviso "modo de leitura", os campos travados e os botões de
  gravar escondidos (`painel_so_leitura.html`). Isso é só para a pessoa não
  ver botão que não funciona; a proteção não depende disso.
- **Entra sem obra marcada**: um sócio que só vê a prestação não precisa de
  obra. Nesse caso o menu dele tem só a Prestação de Contas.

**A chave é nova de propósito** (`prestacao_leitura`, não `prestacao`). Quem
tinha a prestação ANTIGA marcada continua com `prestacao` gravado no banco;
reaproveitar a chave daria a essas pessoas a empresa inteira sem ninguém
decidir. A chave antiga não abre nada.

**Fica com o dono:** marcar a caixinha para quem ele quiser, em Configurações
› acessos. **Não decidido:** se algum dia alguém além dele vai poder ALTERAR
a prestação — hoje, ninguém.

## Cada conta da matriz em TRÊS PARTES — 11/11/2026 (noite)

**PUBLICADO em 11/11/2026, 21:15 (UTC)** — `5afe2908`, com o "pode" do dono,
a bateria completa verde aqui (10.953) e no GitHub. Foi junto tudo o que está
nas duas seções abaixo (matriz × filial, o 500 do Salvar tudo, sócios, "Quem
divide" abrindo nas obras, juros numa linha).

**Fica com o dono, e eu não tenho como conferir daqui:**
1. apertar **"Aplicar atualizações do banco"** (migração 025) — sem ela o
   painel funciona, mas recusa gravar a parte "é da BWSFILIAL";
2. em Cadastros › Parâmetros gerais, pôr na MATRIZ o BWS Construções e o
   CON - Escritório Central, e na FILIAL o BWSNE;
3. conferir, no passo 2 da montagem, as linhas que ele já tinha gravado (foram
   convertidas) e se "a matriz gastou" agora bate com o DRE do projeto BWS.

**Perguntar ao dono no próximo chat:** se os três itens acima aconteceram, e
se o Salvar tudo voltou a gravar.

**Incidente da própria publicação (21:15 → 21:37 UTC):** com a migração 025
pendente, **Configurações não abria** — "cannot access local variable
'obras_cc'" — e é lá que fica o botão de aplicar a migração. O defeito era de
horas antes (a variável `obras_cc` só ganhava valor no ramo "sem migração
pendente") e nunca tinha aparecido porque não havia migração a aplicar. O
dono avisou, o conserto (`7e3ef08d`) foi publicado com o "pode" dele às 21:37
(UTC), com a bateria verde aqui e no GitHub.
**A lição:** publicação com migração tem de abrir Configurações COM a
migração pendente antes de ir ao ar — a suíte só abria a tela com o banco em
dia. Agora há um teste que a abre com uma pendente
(`test_configuracoes_abre_com_migracao_pendente`); variável nova nessa rota
entra nos DOIS ramos.

O dono explicou a regra três vezes, a última com exemplos, e fechou os nomes:

- **BWS** — custos da matriz (rateável entre tudo);
- **BWSCE** — as obras da matriz (o projeto principal);
- **BWSNE** — custos da filial (rateável só entre as obras da filial);
- **BWSFILIAL** — *"todas as obras que não são obras da BWSCE"*. É o nome do
  lado; está em `prestacao.NOME_DOS_DEMAIS`.

Cada grupo, categoria ou lançamento do BWS tem **três destinos que somam 100%**:

| Parte | Para onde vai |
|---|---|
| **fica no BWSCE** | só entre as obras do BWSCE, pela régua |
| **é da BWSFILIAL** | só entre as demais obras, pela régua |
| **rateia** (o que falta para 100) | entre TODAS as obras, dos dois lados |

Os exemplos dele, que viraram teste: "X: ratear 100%"; "Y: jogar 20% para
BWSNE e ratear 80%"; "Z: jogar 100% para BWSNE"; "de 20.000, 10.000 ficam em
BWSCE e os outros 10.000 se rateiam — BWSCE recebe 10.000 mais a cota dele".

**O que a conta fazia, e por que estava errado:** "% que entra" (o que não
entrava **sumia**) e "para o BWSCE" (do que entrava, o resto ia **só para os
demais**). Nenhum dos dois é o que ele descreveu.

**Decisões:**

- **Vale a regra do nível mais específico** (lançamento › categoria › grupo ›
  padrão do cenário), e ela **substitui** a de cima — não se combinam. Ele
  confirmou o caso que importava: "metade de 2022 fica em BWSCE" vale para o
  grupo Despesas com Pessoal, porque no começo a filial não tinha estrutura.
- **A regra pode mudar com o tempo** em cada nível; a linha da conta é a regra
  "desde o início" (`1900-01`) e as outras valem a partir de um mês.
- **"Fica de fora" deixou de existir.** O padrão do cenário abaixo de 100 e o
  lançamento marcado com menos de 100 (formato antigo, "quanto rateia")
  deixam o resto **no BWSCE**. O batimento continua com a coluna, sempre zero.
- **O que já estava gravado é convertido pelo que ele disse que queria** — não
  pelo que a conta antiga fazia: o que não entrava fica no BWSCE; "para o
  BWSCE p%" fica nele; o resto **rateia entre todas** (antes ia só para os
  demais). Mesma fórmula na migração 025 e em
  `cenarios.partes_do_formato_antigo`, que lê a linha enquanto a migração não
  foi aplicada. **Os números de cenário já montado mudam** — avisado a ele.
- **Sem a migração, o painel continua de pé**: lê tudo no formato antigo e
  grava o que couber nele; só a parte "é da BWSFILIAL" é recusada, com o
  aviso de aplicar a atualização.
- A linha de regra em branco **não é enviada** pela tela (era o grosso do
  envio que estourava o servidor).

**Onde está:** `prestacao.partes_da_conta` (a regra), `calcular_rateio_do_cenario`
(a conta), `cenarios.periodos / gravar_periodos / conferir_periodos` (o banco),
`web._contas_da_matriz` (a árvore, com fica / filial / rateia em reais),
`painel_cenario.html` passo 2 (dois campos por conta e o "rateia" calculado na
hora), `painel_cenario_como.html` passo 2 (para os sócios).

**Não verificado com dado real:** nenhum número da base dele. A regra está
conferida à mão nos testes, com valores pequenos.

**Achado de passagem:** o leitor de `multipart` do Werkzeug 3.1.9 se perde com
vários campos **vazios** seguidos (lê o cabeçalho do campo seguinte como
valor). A montagem não manda mais nesse formato; se algum dia uma tela do
painel voltar a mandar formulário grande em `multipart`, é por aí que quebra.

## MATRIZ × FILIAL: a regra que a conta do cenário tinha perdido — 11/11/2026 (fim da tarde)

Publicado em 11/11/2026, 21:15 (UTC), junto com a seção de cima.

O dono colou dois números que não batiam — "a matriz gastou" 15.514.876,82 na
montagem contra 14.699.912,50 no DRE do projeto BWS — e depois, olhando os
Parâmetros gerais, disse a regra com todas as letras:

> *"Centro de custo da estrutura (1) é o que será rateado entre BWSCE e demais
> obras que selecionarmos, só que ele na verdade são dois centros: o BWS
> Construções e o CON - Escritório Central. Ambos formam o projeto BWS. (…)
> Centro de custo da estrutura (2) é totalmente rateável apenas entre demais
> obras, fora BWSCE."*

Eram **dois defeitos**, e nenhum era da tela:

1. cada campo só aceitava **um** centro de custo — o "CON - Escritório
   Central" não tinha onde entrar, e o BWSNE estava somado no lugar dele (é a
   diferença dos 815 mil; a configuração da produção era `BWS Construções` +
   `BWSNE`, vista no print dele);
2. a conta do cenário **juntava matriz e filial num bolo só** — a filial
   também era dividida com o projeto principal. O modelo antigo (Streamlit,
   regras com escopo) separava; o cenário, quando nasceu, perdeu isso.

**O que mudou:**

- `depto_admin_matriz` e `depto_admin_filial` guardam **listas**, separadas
  por ";" na mesma chave (`prestacao.centros_da_matriz / centros_da_filial /
  centros_da_estrutura`). Um nome só continua valendo. **Sem migração.**
- **Matriz** = o que se divide entre o projeto principal e os demais, pelos
  percentuais da árvore. **Filial** = entra inteira (os percentuais da árvore
  não mexem nela) e vai **só para as obras dos demais**, pela régua
  (`calcular_rateio_do_cenario(..., so_dos_demais=)`). Mês sem obra dos demais
  recebendo: o custo da filial vira "custo sem dono", à vista — **não** passa
  para o principal (a regra "nada fica sem dono entre os lados" é da matriz).
- A árvore do passo 2 e os lançamentos marcados um a um são **só da matriz**;
  a filial aparece numa linha própria, com o valor. "A matriz gastou" passa a
  ser, por construção, o DRE dos centros de custo da matriz.
- **Conferência na tela** (`_estrutura_contra_o_projeto`): os centros de custo
  da matriz contra todos os do projeto a que pertencem, com valor. Se a lista
  difere, a tela mostra qual centro falta ou sobra; se bate, diz "✔ bate com o
  DRE do projeto".
- Os **juros de empréstimo** continuam indo pela régua do déficit, somando os
  da matriz e os da filial. **Decisão minha, não confirmada com o dono:** o
  juro lançado na filial pode cair em obra do projeto principal que estava no
  vermelho. Se ele quiser o juro da filial só nos demais, é mudança pequena em
  `alocar_juros_por_deficit`.

**O que o dono precisa fazer depois de publicado:** em Cadastros › Parâmetros
gerais, acrescentar "CON - Escritório Central" na MATRIZ e deixar o BWSNE na
FILIAL. Enquanto não fizer, a montagem acusa a diferença com o nome do centro.

**Os números do resultado MUDAM** com esta publicação (BWSCE deixa de receber
parte do BWSNE) e de novo quando ele acertar os centros de custo. É o
conserto, mas é para ser dito antes de alguém comparar com um relatório já
tirado.

### O mesmo dia, antes disso

- **"Não salvou: o servidor respondeu 500"** no Salvar tudo. Reproduzido: a
  montagem mandava a página inteira em `multipart`, e o Werkzeug recusa acima
  de 1.000 campos (cada conta leva 34, quase todos de linhas de período em
  branco). O erro genérico do painel transformava o 413 em 500. Agora a tela
  manda em texto simples, sem as linhas em branco (3.988 campos → 745 no
  ensaio); o painel aceita formulário grande (`TETO_DE_CAMPOS`); o 413 tem
  mensagem própria; e, se falhar, a barra mostra o **motivo** que o servidor
  deu. Não vi o log da produção — a causa foi reproduzida aqui, não lida lá.
- **Sócios**: botão **Excluir** (recusado para quem tem ajuste lançado —
  ajuste é dinheiro registrado; os percentuais vão junto) e **posição** por
  setas ▲▼. A posição fica em `config` (`ordem_dos_socios`), não em coluna
  nova, para não pedir atualização do banco; vale nas colunas do "Quem
  divide", na página "Como é feita" e nos quadros do resultado.
- **"Quem divide"** abre cada projeto nas obras dele, como o passo 1; a obra
  em branco mostra em cinza o percentual que está valendo (do projeto ou de
  "Todas as obras").
- **Os juros na montagem** viraram valor e categoria (o dono: "essas
  informações geram confusão"). O quadro grande ficou só em Configurações ›
  Conferências — e passou a somar os juros e multas pagos, como a conta: eram
  R$ 3.039.343,02 num quadro e R$ 3.030.809,67 no outro. A causa (o encargo)
  está no código; a diferença exata de 8.533,35 **não foi conferida na base**.
- **Armadilha de teste achada:** teste que grava `config` e não devolve deixa
  o banco do trabalhador do xdist sujo **entre execuções** (os bancos
  `erp_teste_gwN` não são recriados). Um teste antigo falhou por isso, uma
  vez. Quem mexer em `config` num teste devolve no `finally`.

## "Onde estão as configurações de rateio dos grupos e categorias?" — 11/11/2026 (tarde)

O dono: *"só vejo a parte de juros de empréstimo."* Ele estava em Cadastros
(a antiga Parâmetros), onde a aba "Regras de rateio" tinha saído com a
prestação antiga; os percentuais ficam na montagem, passo 2 — e o caminho até
lá era um botão pequeno ("← Montar") no resultado.

- **A mesma barra nas quatro telas da prestação** (`painel_prestacao_nav.html`):
  Resultado · Como é feita · Montar o cenário · Cadastros, cada botão dizendo
  o que tem dentro ("percentuais dos grupos e categorias" está escrito no de
  Montar). Os botões soltos de ir de uma tela a outra saíram.
- Cadastros abre com um aviso que leva direto ao passo 2 da montagem.
- A árvore vazia diz por quê (nenhuma despesa nos centros de custo da
  estrutura, e quais são) em vez de aparecer só o cabeçalho.

## A tarifa que o OMIE "bloqueou", e o projeto que abre nas obras — 11/11/2026 (tarde)

**1. Trocar a obra de uma tarifa (lançamento de conta) — primeira tentativa
real.** O dono tentou o 11307316641 e leu só: *"A Omie bloqueou as chamadas por
consumo excessivo e pediu 59 segundos."* A consulta tinha funcionado (a tela
mostrou "Departamento: — → 10691072391"); o bloqueio veio na gravação.

O que o código mostrava (a causa não foi confirmada — o log do servidor não
abre daqui): uma resposta 500 do OMIE que não estivesse na lista de "erros
definitivos" era tratada como passageira e a MESMA chamada era repetida. O
OMIE pune a repetição com "consumo redundante, aguarde 59 segundos" — e a
primeira resposta, que é o motivo de verdade, ficava só no log. É o mesmo
enredo de 21/09/2026 (período contábil fechado). E o que era enviado tinha
bloco que a gravação provavelmente não aceita.

Conserto:
- **Gravação não se repete** (`_call(uma_vez=True)` em alterar/excluir título
  e alterar lançamento de conta): uma chamada, e o erro do OMIE como veio.
- **O bloqueio conta o que veio antes**: `OmieBloqueada` leva o texto do OMIE
  e a primeira recusa.
- **`AlterarLancCC` só manda o que é da gravação**: saem `diversos` (os dados
  da conciliação), `nCodAgrup`, `info`, a transferência sem conta de destino e
  a lista vazia de categorias.
- A tela diz "Nada foi alterado no OMIE" em vez de "0 alterados — e já no
  painel".
**CONTINUA NÃO VERIFICADO** se o OMIE aceita `AlterarLancCC` com esse formato,
e se deixa alterar lançamento conciliado. A próxima tentativa do dono mostra o
erro de verdade, se houver. Outra hipótese, que não exclui a primeira: o
"Ler as obras dos lançamentos de conta" rodando ao mesmo tempo consome a
mesma API.

**2. "No fora da análise, deveria podermos expandir o projeto e ver as obras
e editar cada obra de dentro do projeto."** No passo 1 da montagem (e em
Cadastros › Fora da análise) cada projeto abre (▸) nas obras DELE; já vem
aberto quando alguma obra tem situação própria. Obra de projeto que está fora
aparece como "fora — pelo projeto". Procurar uma obra mostra o projeto dela em
cima. "Abrir todos os projetos" no lugar de "mostrar todas as obras". A obra
sem projeto fica no fim, solta.

## Publicado em 11/11/2026, 18:08 (UTC) — e uma falha de CI não explicada

Foi para a `main` (`4625cb9b`): o passo 1 "o que entra", o Salvar tudo, os
vários períodos, o custo da matriz aberto por centro de custo, o quadro dos
juros reescrito — com a `main` de outros chats trazida antes.

**Fica anotado:** a verificação do GitHub FALHOU no commit `386dc5cc` (antes de
trazer a `main`) e o teste que falhou não foi identificado — o registro que a
ferramenta devolve é só o fim do job, que é o log do Postgres. Não reproduziu:
a suíte inteira passou aqui (com a biblioteca de imagens consertada nesta
máquina: `python3 -m pip install --ignore-installed Pillow`) e passou no
GitHub no commit seguinte (`4625cb9b`, com a `main` dentro). Se voltar a
falhar sem motivo, o primeiro suspeito é teste que depende da ordem dos
arquivos no mesmo trabalhador — a montagem passou a lembrar a despesa da
matriz até a próxima carga (`consultas._lembrando`), e teste que grava no
`fato` sem chamar `consultas.esquecer_listas()` leria o guardado de outro.

**Pendente do dono depois desta publicação:** apertar "Ler as obras dos
lançamentos de conta" (ele viu um de 03/01/2025, R$ 79.346,96, como "(obra
ainda não lida do OMIE)" — nunca tinha apertado); conferir em Cadastros ›
Parâmetros gerais os dois centros de custo da estrutura (ele entende que são
"BWS Construções" e "Escritório Central"; de fábrica o segundo é "BWSNE").

## A montagem depois de o dono usar: o que entra primeiro, Salvar tudo, de onde vem o custo — 11/11/2026 (noite)

O dono, usando a versão publicada às 01:55:
- *"Fora da análise era para ser uma das primeiras perguntas. Na hora que eu
  colocar fora, não era mais nem para aparecer em quem divide o resultado,
  quem recebe o custo da matriz. A gente tira num canto, aí ele fica
  aparecendo no outro."*
- *"A gente grava, aí ele some e fica só um textozinho (…) o ideal é manter o
  quadro com a obra e a condição que está."* e *"considerar não é a regra? Tá
  esquisito."*
- *"Eu tenho que gravar um por um. Por que eu não posso abrir várias
  caixinhas (…) e depois gravar tudo de uma vez? Isso vale para tudo."*
- *"O projeto BWS é exatamente os custos da matriz, não é? Acho que não era
  para ele aparecer aqui."*
- *"A matriz gastou 15,4 milhões (…) os dois centros de custo que compõem
  [a estrutura] dão 13,2 executado e 14,19 comprometido. De onde é que está
  sendo puxado esse outro valor?"*

**O que mudou:**
1. **Passo 1 = "Quais projetos e obras entram"** (era o 4, "Fora da análise").
   Um quadro que não some: TODOS os projetos sempre à vista, com a situação
   escrita (entra / fora / entra só até MM/AAAA); as obras aparecem quando têm
   situação própria ou ao procurar. Entrar é a regra e não se escolhe: a linha
   tem uma caixinha "Tirar da análise" e um mês opcional "ou entra só até".
   O que foi tirado em Cadastros (vale para todo cenário) aparece no mesmo
   quadro, travado. Campos: `fora_chave`, `fora_total`, `fora_ate`.
2. **O que está fora some dos passos seguintes**: "quem recebe" e "quem
   divide" só listam o que entra (`_projetos_e_obras_da_montagem`). A regra de
   "quem recebe" e a participação de quem saiu NÃO são apagadas — voltam se o
   projeto voltar (`_gravar_quem_recebe` preserva as regras que não vieram no
   formulário).
3. **Projeto que é só a estrutura não aparece**: só entra nas listas o projeto
   com ao menos uma obra que não seja centro de custo da estrutura. Era só
   aparência — projeto sem obra nunca recebeu nem dividiu nada.
4. **"Salvar tudo"**: barra fixa no pé da montagem. Grava os cinco passos num
   envio só (`acao=tudo`); o botão de qualquer passo faz o mesmo. Confere o
   que pode recusar (mês faltando, percentual inválido) ANTES de gravar
   qualquer seção. Avisa em quais passos há alteração não salva e volta para
   onde a tela estava.
5. **Vários períodos antes de salvar**: "＋ outro período" abre até seis linhas
   novas por conta. Sócios: "＋ mais linhas" (até 20 novos por salvada).
6. **De onde vem "a matriz gastou"**: a tela agora escreve — a soma das
   despesas (DRE) dos DOIS centros de custo configurados como estrutura, cada
   um com o seu valor, a medida (comprometido/executado), o período (todos os
   anos) e o que está sem data, com link para o DRE filtrado por eles.
   **Suspeita não confirmada** (a base não abre daqui): a configuração de
   fábrica é "BWS Construções" + "BWSNE" (migração 002), e ele descreveu a
   estrutura como "BWS Construções" + "Escritório Central". Os dois campos de
   Parâmetros gerais deixaram de ser texto livre: viraram lista dos centros
   de custo da base ("Centro de custo da estrutura (1) e (2)").

## "Onde estão os juros de empréstimo": o quadro reescrito — 11/11/2026 (noite)

O dono colou o quadro ("o que a prestação conta hoje: R$ 2.358.331,00", um
parágrafo sobre DRE × Fluxo de Caixa, e "Fora desta lista: −R$ 1.960.842,91
de juros e multa por atraso") e escreveu: *"Não entendi!"*. A categoria dele
é uma só: Despesas Financeiras › Juros sobre Empréstimos.

Dois defeitos no quadro:
- o número do topo somava a categoria na EMPRESA INTEIRA (matriz, filial e
  obras, só o pago). A prestação só distribui pelo caixa o juro lançado na
  matriz/filial; o lançado direto numa obra já é despesa dela
  (`prestacao.separar_juros`). O número não era o que a conta usa;
- o texto explicava o mecanismo (DRE, Fluxo de Caixa, "contada") em vez de
  dizer o que acontece com o dinheiro.

Agora (`consultas.conferencia_dos_juros(configuradas, deptos_admin)`): quais
categorias contam, e três números com uma frase cada — **lançado na matriz e
na filial** (é o que se distribui), **lançado direto numa obra** (fica nela) e
**juros e multa por atraso** (não é juro de empréstimo; fica na obra que
atrasou). A tabela categoria por categoria ficou recolhida ("Conferir"), com
as colunas "na matriz/filial" e "direto em obra". Categoria marcada que o OMIE
não trata como despesa ganha um aviso vermelho próprio.

NÃO VERIFICADO com os números dele: quanto dos R$ 2,36 milhões está na
matriz/filial e quanto está direto em obra — é o que o quadro novo vai dizer.

## A prestação de contas ANTIGA saiu — 11/11/2026 (noite)

O dono: *"eu não sei o que é essa prestação de conta antiga. Se não tá
servindo (…) se não interessa mais, pode tirar."*

**O que era:** a aba "Prestação de Contas" do menu abria uma conta PARALELA à
do cenário — com as suas regras (Parâmetros › Regras de rateio) e as suas
participações por projeto (Parâmetros › Participações), mais um simulador
("cenários de rateio", `/prestacao/cenarios`). Dois caminhos para a mesma
pergunta, com números que podiam divergir; e tudo o que ele pediu desde 09/11
(BWS CE × demais, por período, juros por lado, batimento) só existe no cenário.

**O que mudou:**
- A aba **"Prestação de Contas" abre o resultado do cenário** (sem cenário,
  a montagem). Os endereços antigos (`/prestacao/cenarios`, e as abas
  `participacoes` e `regras` de Parâmetros) redirecionam para a montagem.
- Saíram: as telas `painel_prestacao.html` e `painel_prestacao_cenarios.html`,
  as abas Participações e Regras de rateio de Parâmetros (inclusive a árvore
  de regras feita na manhã do mesmo dia — nunca foi publicada), as planilhas
  "posicao"/"quotas" e as funções da conta antiga no `web.py`
  (`_calcular_prestacao`, `_apurar_com`, `_base_da_prestacao`,
  `_cenario_do_pedido`).
- Parâmetros ficou com os cadastros de apoio: Sócios, Ajustes, Fora da
  análise, Projeto das obras, Parâmetros gerais. A montagem ganhou o botão
  "⚙ Cadastros".
- **NADA FOI APAGADO DO BANCO:** as tabelas `regras` e `participacoes`
  continuam com o que tinham. As funções de cálculo em `prestacao.py`
  (`calcular_rateio`, `quotas_por_socio`…) e as de dados em
  `prestacao_dados.py` ficaram, com os testes delas — voltar é religar a tela.

**⚠️ MUDANÇA DE ACESSO, dita ao dono antes de publicar:** a tela antiga era
liberável a quem tem login próprio (a caixinha "Prestação de Contas" no
cadastro de acesso) — e mostrava a empresa inteira, sem filtro de obra. O
cenário é só do administrador. Então quem tinha essa tela marcada **deixa de
ver a aba**; a caixinha saiu do cadastro (`usuarios.TELAS`) e a aba não
aparece mais no menu de quem não é o administrador
(`web.ABAS_SO_DO_ADMINISTRADOR`). Se um parceiro precisar ver a parte dele, é
uma tela nova, com filtro — não a volta da antiga.

## "Como é feita", a montagem em passos e a obra fora que ainda aparecia — 11/11/2026 (noite)

O dono: *"vá além do que eu comentei na parte da facilitação (…) eu quero
mostrar essa tela para os outros sócios, para eles entenderem como é que a
coisa está sendo feita. Eles precisam bater o olho e entender."* E: *"queria
parâmetro para não exibir uma determinada obra na tela da prestação (…) acho
que desconsidera para efeito de rateio, mas ainda aparece na tela. Não quero
que apareça."* E perguntou se já existe projeto que entra no rateio do custo
da matriz só até uma data.

- **Página nova, só de leitura: "Como esta prestação é feita"**
  (`/painel/prestacao/como`, `_explicacao_do_cenario`). O cenário dito em
  português, na ordem em que a conta acontece, com os valores: (1) quanto a
  estrutura custou e quanto entra; (2) quanto de cada despesa vai para o
  projeto principal e quanto para os demais, por período, com as categorias
  que fogem do grupo; (3) a régua dentro de cada lado e quem não recebe ou só
  recebe até um mês; (4) os juros; (5) quem divide, por projeto e por obra;
  (6) o que fica de fora (só a contagem; os nomes recolhidos). Tem "Imprimir".
  Não calcula nada novo: lê a mesma árvore da montagem.
- **A obra fora aparecia, sim** — ele tinha razão: o nome ficava num aviso no
  topo do resultado ("Fora da análise neste cenário: …"), e a obra de projeto
  que "não recebe" saía pelo nome na lista de juros por obra (o caixa dela
  conta nos juros). Agora os nomes ficam recolhidos ("N obra(s) fora desta
  prestação — ver quais"), a lista de juros junta as de fora numa linha sem
  nome, e o gráfico nunca abre numa obra de fora. NÃO foi criado um parâmetro
  novo: "Fora totalmente" já é "não considerar E não mostrar".
- **A montagem em passos numerados**, na ordem em que se configura, com um
  índice fixo no topo: 1 O que se divide · 2 Quem recebe · 3 Quem divide o
  resultado · 4 Fora da análise · 5 Régua e juros (foi para o fim: escolhe-se
  uma vez). Os cartões são os mesmos, reordenados.
- **Parâmetros:** as abas "Participações" e "Regras de rateio" foram para o
  fim do menu com "(prestação antiga)" no nome. Não foram apagadas — o dono
  não respondeu se aposenta a Prestação de Contas antiga.
- **Projeto que recebe só até uma data:** já existia (passo 2, "recebe só no
  período", com De/Até) e foi confirmado ao dono. Diferença para "Fora da
  análise › considerar só até": lá a obra sai da prestação inteira depois do
  mês; aqui ela só deixa de receber custo da matriz e continua no resultado.

## A parte do BWS CE à vista, quem divide por projeto, sócios em lote — 11/11/2026 (noite)

O dono, depois de usar: *"eu vou incluir um sócio, clica, demora um tempo para
cadastrar, e vai isso de um por um (…) tem uns 10 projetos, um projeto às
vezes tem 4 sócios, eu tenho que adicionar de um por um (…) eu boto 100 pro
grupo, mas se eu botar uma categoria específica, meio a meio, vai funcionar?
(…) o grupo de pessoal eu vou variar o percentual por ano (…) vou definir o
período e o percentual do BWS CE naquele período — **e eu nem enxerguei isso
aí**. Eu tenho que completar todos os períodos, né?"*

**O que já existia e ele não achou:** na montagem do cenário, o grupo tem o
percentual, a categoria em branco segue o grupo, a categoria preenchida ganha
dele, e cada conta pode ter períodos "a partir de MM/AAAA" com a parte do
projeto principal. Estava atrás de um link pequeno, "📅 por período".

**O que mudou:**
- **Coluna "Para o BWS CE"** em "O que se divide": mostra por extenso o que a
  linha tem ("50% desde 01/2021 · 40% desde 01/2022") e é o botão que abre os
  períodos; sem nada, "＋ definir"; na categoria, "segue o grupo ✎".
- A linha de período pede primeiro a parte do principal; o "entra no rateio"
  já vem com o percentual que a linha divide hoje. **Mês em branco = desde o
  início** (`cenarios.DESDE_O_INICIO` = "1900-01") — o caso de um percentual
  só não pede mês. A dica diz desde quando a matriz tem custo e que NÃO é
  preciso completar todos os períodos: cada linha vale até a próxima começar.
- **Quem divide por PROJETO** (cálculo novo): a grade do cenário ganhou uma
  linha por projeto, sempre à vista. Precedência: obra nomeada > projeto >
  "Todas as obras". Sem migração: a participação do projeto é gravada com a
  obra `projeto:NOME` (`prestacao.PROJETO_NA_PARTICIPACAO`).
- **Sócios em lote:** a aba virou uma lista com um "Salvar tudo" — os
  existentes editam na linha, e cinco linhas em branco cadastram vários de uma
  vez. Nome repetido não grava nada.
- **Mais rápido de salvar:** a aba de Parâmetros lia, a cada salvada de
  QUALQUER aba, duas listas que varrem a base inteira (grupos e categorias);
  agora só na aba que usa, e lembradas até a próxima carga. A despesa da
  matriz (que a montagem relê a cada Salvar) também fica lembrada. NÃO MEDIDO
  em produção quanto isso tira da espera.

**Duas telas, e qual usar (dito ao dono):** a montagem do cenário é onde vale
"grupo 100, categoria diferente, parte do BWS CE por período". Parâmetros ›
Regras de rateio e Parâmetros › Participações alimentam só a Prestação de
Contas antiga. Decisão que fica com ele: aposentar a antiga.

## Regras de rateio em árvore, e regra e ajuste editáveis — 11/11/2026

O dono: *"na hora de criar regras de rateio não tá tendo correlação entre o
grupo e a categoria. Tá terrível. Na verdade toda a parte de parâmetros ficou
super complicada de configurar, considerando que são várias regras, vários
projetos, vários sócios, várias participações. Tá muito complicado de lançar
cada ajuste."*

- **Regras:** as duas listas soltas (todos os grupos numa, todas as categorias
  na outra) viraram uma ÁRVORE — cada grupo abre nas categorias dele, com o
  valor ao lado (matriz + filial). Marcar o grupo pega todas as categorias
  (elas aparecem marcadas e travadas; só o grupo é gravado). Busca por grupo
  ou categoria. Só aparecem as despesas dos departamentos administrativos, que
  é o que a regra alcança. O período virou campo de mês (MM/AAAA).
- **Regra editável:** botão "Editar" na lista abre a regra no formulário, com a
  árvore já marcada. O que ela marca e não existe mais na base aparece num
  grupo à parte, para não sumir ao salvar. Antes: apagar e refazer.
- **Ajuste editável na linha** (data, sócio, tipo, valor, descrição).
- Com isto, e com o que entrou hoje (participações em grade, sócio na linha,
  fora da análise numa lista), toda aba de Parâmetros edita no lugar. O que NÃO
  foi feito: juntar tudo num assistente só / importar de planilha. Se ainda
  estiver pesado, a pergunta para o dono é em qual aba ele gasta mais tempo.

## Fora da análise: totalmente, ou só até um mês — 11/11/2026

O dono: *"o fora da análise não tá direito (…) colocar totalmente fora da
análise ou colocar até determinado período. É isso que eu preciso em relação a
considerar a obra ou projeto, ou não."*

- Cada projeto e cada obra escolhe, numa lista só com um Salvar: **Considerar**,
  **Fora totalmente** ou **Considerar só até MM/AAAA**. Vale em Parâmetros ›
  Fora da análise (para tudo) e na montagem de cada cenário (só para ele).
- "Só até 06/2024" = entra com o que aconteceu até 06/2024, inclusive; dali em
  diante sai da apuração (receita e despesa), da régua (pessoal ou
  faturamento) e do caixa dos juros. Lançamento SEM DATA de obra com corte
  também sai. Obra nomeada por ela e pelo projeto: vale o mês mais cedo.
- Sem migração: o mês vai no próprio item — `obra:CASA@2024-06`
  (`prestacao.ler_item_fora`). O item sem mês continua sendo "fora totalmente",
  então o que já estava gravado segue valendo igual.
- As telas de resultado (prestação e cenário) avisam quais obras estão
  "consideradas só até".
- NÃO PERGUNTADO ao dono, assumido: "até determinado período" = considerar ATÉ
  o mês e tirar depois (obra que saiu da sociedade/encerrou). Se for o
  contrário (fora até o mês, e entra depois), é trocar o sinal em
  `depois_do_corte` — e o texto da tela.

## "Painel muito lento hoje" — 11/11/2026

**Achado e confirmado em teste:** o recálculo ("Recalculando os números do
painel", que fecha toda atualização) esvaziava o fato com `TRUNCATE` dentro da
transação. TRUNCATE trava a tabela INTEIRA até o commit: durante os minutos do
recálculo, toda tela que lê o fato ESPERA — o dono: *"cliquei Receitas na DRE
e já tá há muito tempo rodando e não mostra a tela"*. Com 4 vias de
atendimento, quatro telas presas param o serviço inteiro (ERP junto). O
comentário da função prometia que as telas continuavam vendo o fato antigo;
com TRUNCATE não viam. Agora é `DELETE` (fato e recebimentos): a leitura
concorrente volta na hora, com os números de antes. Teste:
`test_as_telas_leem_o_fato_antigo_durante_o_recalculo` (falha com TRUNCATE,
passa com DELETE). Preço: linhas mortas até o autovacuum passar. Não confirmado
que era ESTA a lentidão dele hoje — mas casa com atualizações tentando rodar
o dia todo.

Com a releitura de todos os pagamentos tentando terminar a cada atualização.
Não medido em produção (a causa não está confirmada). Feito o que é seguro: o
processo da atualização entra com prioridade baixa (`os.nice(10)`, em
`executar_sync`) — divide o servidor com as telas e com o ERP. Não alivia o
BANCO; se a lentidão vier dele, o rodapé de cada tela ("Tela montada em X ms
— N consultas, Y ms delas") mostra.

## O juro de empréstimo contado duas vezes — 11/11/2026

O dono: *"não sei se tô certo, mas tô achando que o juro de empréstimo tá
sendo contado duas vezes, dentro de rateio recebido e em juros de
empréstimo"*. **Estava certo, num caso, reproduzido em teste:** o lançamento
de juro com percentual PRÓPRIO na árvore do cenário (marcado um a um ou em
lote). `separar_juros` tirava o juro do agregado e o mandava para a régua do
déficit, mas a exceção (o lançamento marcado) entrava no bolo do rateio do
mesmo jeito. No teste: matriz com 900 + 300 + 600 de juro, o juro marcado a
100% — o rateio distribuía 1.800 em vez de 1.200, e os juros mais 600.

A árvore da tela já mostrava certo (juro na coluna dos juros, fora do
"entra"); só a conta errava — o resultado não batia com a árvore.

**Conserto:** `prestacao.tirar_juros_das_excecoes` — com o juro pelo déficit
ligado, lançamento de categoria de juro não entra como exceção no rateio.
Teste: `test_juro_marcado_um_a_um_nao_e_contado_duas_vezes`.
NÃO VERIFICADO com o cenário real dele: se o caso dele é esse (juro marcado na
árvore) ou outro. Outra causa possível, que não é contagem dupla: categoria de
juro que NÃO está marcada na lista de juros (Parâmetros gerais) vai para o
rateio pela régua da estrutura, e não para o déficit.

## Sócios e participações: editar na linha, e a grade — 11/11/2026

O dono: *"as participações e os sócios não podem ser editadas"* e, em
seguida, *"tá muito difícil e lento de configurar as participações"*. Era uma
participação por envio (escolher projeto/obra, sócio, percentual, salvar,
esperar a página) e nada se editava: para mudar um percentual, remover e
cadastrar de novo; sócio não se renomeava.

**O que mudou:**
- **Participações viraram uma GRADE**, nas duas telas: linhas = projetos
  (Parâmetros › Participações) ou obras ("Quem divide" do cenário, com
  "Todas as obras" na primeira linha), colunas = sócios ativos, **um "Salvar
  tudo"**. Célula vazia = não participa (apaga a que havia). A soma de cada
  linha aparece ao lado, verde em 100%, vermelha fora disso. Busca por nome;
  "só os que já têm percentual" (no cenário vem marcado — são ~150 obras, e
  procurar uma mostra a linha dela mesmo vazia). Em Parâmetros, "Copiar a 1ª
  linha nas vazias". No cenário NÃO há copiar: preencher uma obra a tira da
  regra geral, e copiar em massa criaria 150 exceções.
- A grade confere TUDO antes de gravar: um percentual inválido (texto, fora de
  0–100) volta para a tela com o aviso e nada é gravado.
- **Sócio edita na linha**: nome e tipo, com Salvar por linha; nome repetido é
  recusado. Desativado ganha **Reativar** (antes não tinha volta).
- Os campos da grade são `linha` (o nome, na ordem) e `pct_<i>_<sócio>` — o
  nome da obra não vai no nome do campo (tem espaço, barra, acento).

## "Tento, tento e nunca fecha": a releitura de pagamentos passa a ser mês a mês — 11/11/2026

O dono rodou "Reler os pagamentos" e a tela mostrou "2021: página 324 de 378 —
depois dele, mais 5 ano(s)", e o passo das obras dos lançamentos de conta com
✖. *"Fica impossível assim. Tento, tento e nunca fecha."*

**O que o código mostra (a mensagem de erro da execução não chegou a ser
vista — pedida ao dono):**
- a releitura gravava ANO A ANO, cada ano numa transação: 2021 tem 378
  páginas. Se a execução morre no meio (reinício do serviço, espera do OMIE
  maior que 10 min, publicação), o ano inteiro volta para a página 1;
- a releitura aberta e não terminada TRAVA o recálculo de todas as
  atualizações (regra de 06/10/2026: recalcular com pagamentos faltando
  mostraria o painel errado). Então toda atualização — inclusive a da
  madrugada — tentava terminar 2021 e os 5 anos seguintes;
- escolher anos na tela não troca uma releitura aberta: ela é terminada
  primeiro. Por isso "mais 5 anos" mesmo que o dono tenha marcado só dois;
- a tela pôs o texto da releitura ("2021: página 324") no passo das obras:
  o sinal de vida das chamadas ao OMIE repetia o texto da última etapa
  anunciada pela leitura.

**O que mudou:**
1. A releitura grava **mês a mês** (`CHAVE_MESES_RELIDOS`): cada mês é apagado
   e regravado numa transação, com a marca junto. Um corte custa no máximo o
   mês em que estava; a tentativa seguinte (inclusive a retomada automática e
   a atualização da madrugada) segue do mês seguinte. A releitura aberta hoje
   em produção (anos sem marca de mês) recomeça 2021 de janeiro — mas agora
   cada mês fica.
2. Mudar de etapa troca também o texto que o sinal de vida repete.

## "(não apropriado)" no painel, apropriado no OMIE — 10/11/2026

O dono achou o lançamento 709.793.529 (28/12/2020, tarifa do Cartão Brasil,
R$ 1.280,31) como "(não apropriado)" no painel e apropriado no OMIE —
*"situação gravíssima"*. Lembrou também que "em algum momento não tínhamos
tantos não apropriados, depois surgiu muitos".

**O que se sabe, e o que não.** A base de produção não abre daqui, então a
causa DESTE lançamento não está confirmada. O que o código mostra:
- desde 07/10/2026 os lançamentos feitos direto na conta entram no painel —
  antes nem apareciam. É isso que bate com "depois surgiu muitos";
- a obra deles vem de uma consulta ao OMIE, uma por lançamento. As
  atualizações comuns perguntam até 600 por vez, do mais recente para trás, e
  só "Reler os pagamentos" de 1 ou 2 anos pergunta todos daquele ano. Um
  lançamento de 2020 pode simplesmente nunca ter sido perguntado;
- quem o OMIE recusou 3 vezes deixava de ser perguntado para sempre;
- e o painel mostrava TUDO isso como "(não apropriado)" — o mesmo nome de
  "o OMIE disse que não tem obra". Era o painel afirmando o que não sabia.

**O que mudou:**
1. Rótulo próprio: **"(obra ainda não lida do OMIE)"** para o lançamento que
   não foi perguntado (ou foi recusado). "(não apropriado)" passa a ser só o
   que o OMIE respondeu sem obra. Na prestação os dois valem igual (sem lado).
2. Botão novo, **"Ler as obras dos lançamentos de conta"**: pergunta TODOS os
   que faltam, de todos os anos, inclusive os recusados 3 vezes, e refaz os
   números. Só lê do OMIE. Pode parar e continuar (o respondido fica guardado).
   NÃO MEDIDO: quantos são em produção, nem quanto tempo leva — o quadro novo
   (abaixo) diz quantos faltam antes de apertar.
3. Em Configurações › Conferências, o quadro dos lançamentos de conta diz
   quantos estão com obra lida, sem obra pelo OMIE, não perguntados (por
   ano), recusados e sem número.
4. No cartão "Baixar um lançamento de conta corrente", o botão **"O que o
   painel tem dele"**: o movimento, a resposta guardada (ou o erro) e as
   linhas do painel, com uma frase dizendo por que está assim. Não chama o
   OMIE. É como se confirma a causa do 709.793.529.
5. A resposta é guardada pelo número PERGUNTADO (nCodMovCC) e a linha leva o
   nCodLanc. Hoje são iguais (confirmado em produção em 07/10), mas o fato
   agora procura pelos dois — uma diferença futura não some em silêncio.

**Reler os pagamentos também resolve, se for de 1 ou 2 anos por vez**: essa
releitura pergunta a obra de TODOS os lançamentos de conta daqueles anos, sem
o teto de 600 (é por isso que 2026, relido sozinho, ficou certo). Relendo
"todos os anos" de uma vez, vale o teto. O botão novo faz só a parte da obra,
de todos os anos, sem reler os pagamentos. As linhas SEM número ("—" no
Explorador) só se resolvem relendo os pagamentos do período.

O dono, na mesma conversa: *"foram feitas mudanças na interpretação dos
títulos. Esses títulos estão apropriados e antes não tinha esse problema."*
O que o código diz sobre "antes": até 07/10/2026 o pagamento que o OMIE manda
SEM título ligado (é o único que ganha a marca "[lançamento de conta
corrente]") não entrava no painel — nem como "(não apropriado)", nem em
número nenhum. Teste combinado para confirmar com dado: "Baixar um lançamento
de conta corrente do OMIE" com 709793529 — se vier com a obra, é lançamento de
conta apropriado que o painel ainda não perguntou; se o OMIE disser "não
cadastrado", a leitura acima está errada e é preciso olhar o dia cru
(28/12/2020).

**CONFIRMADO no mesmo dia.** O dono baixou o 709793529 e o OMIE devolveu o
lançamento com `departamentos: [{cCodDep: 583753491, nPerDep: 100, nValDep:
1280.31}]` (origem EXTP, conciliado em 08/03/2021). É lançamento de conta,
apropriado no OMIE, que o painel nunca tinha perguntado. A resposta real virou
teste (`test_painel_explorador_lancamento_cc.py`, `RESPOSTA_REAL`), e é a
primeira vez que se vê o formato inteiro da consulta: `nCodAgrup`,
`detalhes.aCodCateg` (categoria múltipla — tirada ao trocar a categoria),
`transferencia`, `diversos` (dados da conciliação) e `info`.

## O Explorador e as tarifas: trocar a obra de lançamento de conta — 10/11/2026

O dono filtrou "Taxas, Tarifas Bancárias e IOF" (~600 linhas, quase todas
"(não apropriado)") para pôr tudo numa obra só, e trouxe três coisas:

1. **"Tem horas que você marca um e ele marca vários."** Duas causas. Uma é de
   propósito: o título (ou lançamento) dividido entre obras aparece em várias
   linhas, e no OMIE é um registro só. A outra era defeito: o lançamento de
   conta lido antes da migração 021 está guardado **sem número**, e a linha saía
   com o número "None" — todas as sem número viravam "o mesmo título". Agora a
   linha sem número não tem caixa de marcar nem é editável (a dica diz: releia
   os pagamentos do período e o número aparece).
2. **Trocou a obra de uma tarifa e o OMIE respondeu "Lançamento não cadastrado
   para o Código [11266605823]".** Nada foi alterado. A tarifa é lançamento
   feito direto na conta corrente, não título, e o painel perguntava por ela no
   endereço dos títulos. Agora o lançamento de conta (reconhecido pela marca
   na observação do fato) vai pelo endereço dele: consulta `ConsultaLancCC`
   (a mesma da apropriação, conferida em produção) e grava com
   **`AlterarLancCC`** — partindo do lançamento consultado, com a obra inteira
   em VALOR (`cCodDep` + `nValDep`, o formato do `IncluirLancCC` que o Make do
   dono usa). **NÃO CONFERIDO contra o OMIE real:** o nome do método e se o
   OMIE aceita o lançamento inteiro de volta. Protocolo: ensaio → UMA tarifa
   → conferir no OMIE → lote. Também não se sabe se o OMIE deixa alterar
   lançamento já conciliado; se recusar, o motivo aparece na coluna Resultado.
   - A trava do rateio vale para ele (dividido entre obras é recusado, salvo
     "aceito desfazer"); "(não apropriado)" não conta como obra.
   - **Excluir recusa lançamento de conta**: o número dele, mandado ao
     endereço dos títulos, poderia apagar o título que tivesse o mesmo número.
3. **"Qual atualização eu faço para aparecer no painel?"** Para o lançamento de
   conta a resposta antiga era pior que "uma atualização": nenhuma trazia — a
   apropriação guardada nunca é perguntada de novo. Agora o que o OMIE aceita
   **vai para o painel na hora** (`saneamento.refletir_no_painel`): obra,
   projeto e categoria nas linhas do fato; no lançamento de conta também a
   apropriação guardada (o lançamento COMO FOI ENVIADO — consultar de novo em
   segundos é "consumo redundante" para o OMIE) e a categoria do movimento,
   para "Só refazer os números" não desfazer nada. Título continua com o
   espelho antigo até a "Atualização do dia", que relê os alterados.

**Lote acima de 200:** o teto continua 200 por envio (decisão antiga: engano de
seleção não vira estrago de mil). Mas agora o envio manda os 200 primeiros (com
aviso) em vez de recusar tudo, e "mudar a obra dos marcados" pula quem já está
na obra escolhida. Para 600 tarifas: marcar todos → mudar a obra → alterar;
repetir três vezes — as já enviadas saem sozinhas, porque a lista volta com a
obra nova.

## O Explorador foi reprovado e refeito — 13/09/2026

O dono abriu a primeira versão e reprovou, com razão. Três defeitos, e nenhum
deles era detalhe:

1. **Os filtros estavam no alto da tela**, e em todas as outras telas do painel
   eles ficam na barra da esquerda. Quem usa o painel todo dia tropeça.
2. **Escolher dois grupos ou duas categorias era, na prática, impossível.** Eram
   listas de rolagem `<select multiple>`: aceitavam vários itens, sim, mas só
   segurando Ctrl — e uma dica escrita embaixo não conserta uma interação que
   ninguém descobre. Vale a frase dele: *"eu posso buscar só um grupo ou só uma
   categoria, assim não funciona"*.
3. **Havia DUAS listas de lançamentos**: a de procurar, embaixo, e outra dentro
   do bloco "Alterar no OMIE", com as caixas de marcar. Quem achava o lançamento
   numa tinha de reencontrá-lo na outra. *"Basta uma lista e a gente vai
   trabalhar em cima dessa lista."*

### Como ficou

**Os filtros foram para a esquerda**, na mesma barra do resto do painel, e
viraram listas de marcar com busca: análise, grupo, categoria, obra, projeto,
conta corrente e situação. Marca-se quantos quiser em cada uma, a busca ignora
acento, o que está marcado sobe para o topo, e há "marcar os que aparecem". Nada
disso foi inventado: é a mesma peça que a barra padrão já usava — ela saiu de
dentro do `painel_filtros.html` e virou `painel_filtros_lista.html` mais
`static/filtros.js`, usados pelas duas. Uma cópia de cada lado divergiria na
primeira correção.

**Sobrou uma lista só, e é nela que se edita.** Dois jeitos de trabalhar, os
dois que o dono descreveu:

- **Um a um:** clicar na célula de Categoria ou de Obra de qualquer linha e
  escolher a nova no seletor que abre ali.
- **Em lote:** marcar várias linhas e usar os botões do alto — "Mudar a
  categoria dos marcados", "Mudar a obra dos marcados" —, que valem para todas
  de uma vez.

Os dois se misturam à vontade: dá para mandar trinta títulos para uma obra e
depois corrigir dois deles individualmente, tudo antes de enviar.

### O que se decidiu no caminho

**Nada é enviado enquanto se edita.** O que se monta na tela é um *rascunho*:
a célula mostra `valor de hoje → valor novo`, a linha fica amarela, e um contador
diz quantos títulos estão pendentes. Só o Ensaiar e o Alterar de verdade falam
com o OMIE. Sem isso, um clique errado numa célula seria um envio.

**Só a célula que mudou aparece riscada.** A primeira versão riscava a linha
inteira — quem trocasse só a categoria via a obra riscada também, e a tela
estava mentindo sobre o que o botão ia fazer. Apareceu em captura de tela do
navegador, não em teste: número nenhum pega isso.

**Um título rateado em três obras aparece em três linhas, mas é UM cadastro no
OMIE.** Então marcar qualquer uma das linhas marca as três, editar uma edita as
três, e o envio manda **uma** chamada. O contador diz "1 título marcado", não
"3 linhas". Fingir que são registros separados seria mentir sobre o que o botão
faz — e mandaria o mesmo título três vezes para o OMIE.

**O servidor passou a aceitar um destino POR TÍTULO** (`normalizar_alvos`, em
`saneamento.py`), em vez de um valor único para todos. A forma antiga continua
valendo, e não por preguiça: é ela que funciona com o JavaScript travado, e é
ela que os testes exercitam desde o começo.

**O seletor de categoria é um só na tela inteira**, que se move para perto de
quem o chamou. São centenas de categorias: desenhar a lista dentro de cada uma
das até 3.000 linhas seriam centenas de milhares de elementos. Este painel já
morreu de falta de memória uma vez (§9 do `CONTEXTO.md`) — não é hipótese.

**O teto de 200 títulos por envio agora avisa enquanto se edita**, não só depois
de enviar. Descobrir o limite depois de montar duzentas alterações seria cruel.

### O que ficou de fora, e por quê

**O ensaio depende do OMIE estar no ar.** A recusa por rateio é calculada pelo
espelho do próprio painel e não precisaria de rede nenhuma, mas hoje ela só
aparece depois de o painel conseguir falar com o OMIE. Se a API estiver fora, o
ensaio inteiro falha em vez de ao menos listar os títulos rateados. Não mexi
nisso agora: é o caminho que escreve, e alargá-lo sem pedido não vale o risco.

**A escrita continua sem nunca ter tocado a API de verdade.** Nada nesta leva
mudou isso. O protocolo segue igual: ensaio → **um** título conferido dentro do
OMIE com os olhos → lote.

### O que foi conferido antes de publicar

Suíte completa com banco de verdade, já com o Análise de SPs junto na `main`:
**5038 passaram, 129 pulados**. Os treze testes novos foram conferidos
quebrando o código de propósito, um a um — inclusive o da trava do rateio, que
passava sem provar nada até ganhar a asserção de que a mudança pedida acontece
mesmo. A tela foi exercitada em navegador de verdade: editar uma linha, marcar
três e mudar todas, desfazer, e o título rateado virando um envio só. Publicado
em `86636c7`, sem migração.

## O empréstimo que devolveu mais do que entrou — 09/09/2026

A base diz que a empresa pagou **R$ 9,25 milhões** de principal contra
**R$ 9,08 milhões** tomados. Isso não fecha sozinho: ninguém paga principal de
dinheiro que não tomou. Só há duas explicações — parte dos empréstimos é
anterior ao período que a base cobre, ou há título de empréstimo classificado em
outra categoria no OMIE.

A segunda explicação é a cara: um empréstimo classificado como despesa comum
**vira custo de obra em todas as telas**, não só na Necessidade de Caixa. O
resultado da obra fica pior do que é, e ninguém desconfia, porque o número
sai limpo.

**O que foi feito:** a leitura em português da Necessidade de Caixa passou a
dizer isso quando acontece, com os dois valores e a conclusão, e a apontar o
Explorador como o lugar de corrigir. O que **não** foi feito — porque não é
código — é sanear a base: isso é olhar os lançamentos das categorias de
empréstimo no Explorador e reclassificar o que estiver errado.

A escolha foi deliberada: o painel não deve adivinhar nem "consertar" o número
por dentro. Um ajuste automático esconderia o erro de classificação em vez de
mostrá-lo, e o erro continuaria contaminando as outras telas em silêncio.

## A tarde de 13/09/2026: um centavo custou uma tarde

O dono quis conferir as devoluções de aporte de uma empresa contra a tela do
OMIE. Sete lançamentos lá, dois no painel. Levantei **cinco** explicações e ele
derrubou **quatro**, sempre com dado:

1. *"A data do painel é outra"* → ele: está conciliado em 24/12, na data certa.
2. *"É lançamento de conta corrente, não título"* → ele: os dois foram lançados
   igual, e abriu os dois para conferir.
3. *"A janela da carga de pagamentos não alcança data retroativa"* → ele tirou o
   filtro de data e continuou sem aparecer.
4. *"O nome do fornecedor está vazio"* → o recálculo já tinha a correção e não
   mudou nada. (E eu ainda errei o fuso ao comparar os horários, e o fiz
   recalcular à toa.)
5. *"O título está rateado, então cada linha tem uma fração"* → ele: não é
   rateado.

**A causa real:** o lançamento estava no painel o tempo todo. A busca por valor
comparava por **igualdade exata**, e o valor guardado é `784.647,06` — o OMIE
mostra `784.647,07`. Um centavo. A busca errava por um centavo e afirmava que o
lançamento não existia.

### Por que falta esse centavo — e onde mais ele falta

Todas as colunas de dinheiro do espelho (`titulos`, `movimentos`, `rateio`) são
**`REAL`**: ponto flutuante de 4 bytes, ~7 dígitos significativos. Acima de
**R$ 131.072** o menor passo representável passa de um centavo, e o valor gravado
deixa de ser o valor real. Não é só o `valor_documento`: é o valor pago, juros,
multa, os impostos retidos e os valores do rateio.

A tabela `fato` usa `NUMERIC(16,2)`, exata — mas ela é **calculada a partir
das colunas `REAL`**, então guarda com precisão um número que já veio errado.
Ou seja: **as telas carregam esse erro de centavos em todo título grande.**

**O tamanho, medido e não estimado no susto:** centavos por título, e só nos
grandes. Um título de R$ 8 milhões pode estar até ~50 centavos fora. Somada a
base inteira, a diferença deve ficar em poucos reais. Não move decisão de
negócio nenhuma. **Atrapalha exatamente uma coisa: bater o painel com o OMIE no
centavo** — que era o que o dono estava tentando fazer.

### O que foi feito, e o que não foi

**Feito:** toda busca por valor (no Explorador e na conferência da base crua)
compara com **meia unidade de folga**, não por igualdade. Há teste provando que
a folga acha o centavo perdido e que não confunde dois títulos próximos.

**Não feito, e é decisão de negócio:** trocar as colunas para `NUMERIC`. Não
adianta converter o que está gravado — a precisão se perdeu na escrita, o número
certo não está mais lá. Seria migração **mais uma carga completa do OMIE**, que
pelo próprio código leva horas. Recomendei não fazer agora: o dano prático era a
busca, e ele está resolvido. Fica como dívida conhecida. No dia em que for
preciso conferir no centavo, é isso que tem de ser feito.

### A lição que vale mais que o conserto

Gastei a tarde inteira raciocinando sobre o código sem enxergar a base do dono,
e cada hipótese custou uma ida e volta com ele. **A ferramenta que resolveu — o
campo "procurar na base crua", em Configurações — levou vinte minutos para ser
feita e respondeu na primeira tentativa.** Devia ter sido a primeira coisa, não
a sexta. Quando o dado está do outro lado, construir o instrumento é mais barato
que adivinhar.

## A madrugada de 20/09/2026 — o extra derrubou o essencial

A atualização automática das 03:45 terminou assim:

    remove: path should be string, bytes or os.PathLike, not NoneType

**O erro em si é bobo.** No fim da varredura de títulos excluídos, os arquivos
de checkpoint são apagados; um dos caminhos vinha vazio, e `os.remove(None)`
levanta `TypeError` — que **não é `OSError`**, então passava direto pelo
`except (FileNotFoundError, OSError)` que existia ali para tolerar exatamente
esse tipo de coisa.

**O estrago não foi o erro, foi onde ele caiu.** A varredura de excluídos roda
ANTES da etapa que refaz os números das telas. Estourando ali, a carga inteira
foi para o `except` de cima e o recálculo **não rodou**. Resultado: a base do
OMIE atualizou e as telas continuaram mostrando número velho — sem ninguém
perceber, porque a tela dizia "falhou" num erro que parecia de arquivo temporário.

Dois consertos, e o segundo é o que importa:

1. `_ckpt_remover` ignora caminho vazio e engole qualquer exceção. Limpeza de
   arquivo temporário nunca derruba carga.
2. **A varredura de excluídos virou etapa não essencial.** Se ela falhar, a
   falha é registrada e a carga **segue** para o recálculo. A mensagem final
   ganha um `ATENÇÃO: ...` dizendo o que não foi feito — "concluída" não pode
   virar meia-verdade.

A regra que fica: **achar título apagado no OMIE é um extra semanal; refazer os
números é o que faz a tela valer. O extra nunca mais custa o essencial.**

Três testes em `tests/test_painel_carga.py` seguram isso: o caminho vazio, o
arquivo que existe continuando a ser apagado (tolerar vazio não pode virar
tolerar tudo) e a varredura falhando sem impedir o recálculo. Os três foram
conferidos ao contrário — com o conserto desfeito, os três quebram.

## O botão das conferências em silêncio — 20/09/2026

O dono: *"EU JÁ havia tentado rodar mas não tava apresentando resultado."*

A tela não tinha como contar o que houve. As quatro conferências rodavam em
sequência dentro da mesma requisição; qualquer erro numa delas levava a página
inteira para a tela de erro do painel — e sem dizer qual das quatro foi. Pior:
o teste que existia trocava as quatro por dublê, então provava que **o botão
chama**, nunca que **o resultado chega**. Um erro de SQL em qualquer uma passava
verde aqui e só aparecia na tela dele.

O que mudou:

- cada conferência roda por si. A que falhar aparece **nomeada**, em vermelho,
  com o erro escrito na tela; as outras três seguem. Elas só leem — falha de
  uma é informação, não motivo para esconder as outras;
- a caixa "Conferências da base" fica sempre visível, diz quando elas acabaram
  de rodar e traz **"Rodar de novo"**;
- o botão leva âncora: a página volta já no lugar dos quadros;
- se as quatro voltarem vazias **sem erro**, a tela diz isso — antes, vazio e
  quebrado eram indistinguíveis.

Um teste novo aperta o botão **com banco de verdade e sem dublê** e exige que os
quadros cheguem; outro quebra uma de propósito e exige a tela de pé com o nome
da que falhou.

A lição, que é a mesma do centavo de 13/09: **dublê prova que o caminho existe,
não que ele entrega.** Onde o dono aperta um botão, o teste tem de apertar o
mesmo botão.

## A devolução de R$ 784.647,07 — era o AGRUPAMENTO, 20/09/2026

Fim da caçada que durou de 13 a 20/09. A cascata de conferência, rodada com a
base real, deu o veredito:

| Corte | Devolvido | Quanto levou |
|---|---|---|
| Tudo com categoria de aporte | R$ 2.745.993,08 | — |
| Só o que entra no saldo | R$ 2.745.993,08 | — |
| Tirando transferências | R$ 2.745.993,08 | — |
| Tirando o que não é pago | R$ 2.745.993,08 | — |

**Corte nenhum come nada.** O dinheiro está na base e entra na soma geral — o
que o escondia era o **agrupamento**. O bloco somava por razão social, e a mesma
empresa com dois cadastros no OMIE (ou com o nome escrito de dois jeitos) virava
duas linhas, cada uma menor do que a empresa é. Os R$ 567 mil que ele via eram
uma das linhas; a de R$ 784.647,07 estava logo ali, com outra grafia do mesmo
nome.

O conserto: **a identidade passou a ser o CNPJ/CPF, só os dígitos** — assim
"12.345.678/0001-90" e "12345678000190" são a mesma empresa. O nome virou só
rótulo. Sem documento, cai no nome em maiúsculas, que é o que dava antes —
nunca pior. Vale para o recorte por sócio, por obra e para o quadro de
dividendos.

E, para o dono poder **corrigir no OMIE** em vez de só conviver, a conferência
ganhou a tabela "Devoluções por contraparte", que mostra quantas grafias
diferentes cada documento tem e marca em vermelho as repetidas.

Dois testes com banco de verdade: um cria a mesma empresa com duas grafias e o
mesmo CNPJ e exige uma linha só, com a soma certa; o outro exige que a tela
DENUNCIE a repetição — juntar em silêncio não basta, senão o cadastro errado
nunca é arrumado no OMIE.

### O que a mesma rodada de conferência revelou, e ainda espera decisão

- **R$ 96.750,00 em 2 títulos com status ATRASADO** que a carga deu por pagos e
  nenhuma tela conta. A carga aceita "liquidado" na baixa; as telas leem só o
  texto do status. Corrigir faz o DRE e a Visão Geral subirem — é migração e
  decisão do dono.
- **0 de 120.772 títulos têm a observação do OMIE.** O dono desconfiou em 17/09
  e estava certo: o `backfill_observacoes` nunca rodou. São ~120 mil consultas,
  uma por título. Os 2.137 a receber sairiam em minutos.

## A varredura dos dados errados — 20/09/2026

O dono, depois de ver as conferências: *"faça tudo que for necessário pros dados
ficarem o mais correto possível. nao posso trabalhar com dados errados."* Quatro
frentes, todas fechadas nesta leva.

### 1. O centavo (migração 010) — a causa raiz de sete dias de caçada

As colunas de dinheiro do espelho nasceram **REAL**, float de 4 bytes, que
guarda ~7 algarismos significativos. **Acima de R$ 131.072,00 o centavo não
cabe.** Foi assim que R$ 784.647,07 virou R$ 784.647,06 — e por isso a busca por
valor exato nunca o achava. A `fato` já era NUMERIC, mas é CALCULADA a partir
dessas colunas: guardava com precisão o número errado.

Agora são NUMERIC(16,2) em `titulos`, `movimentos`, `rateio.nvaldep` e
`ajustes.valor`. Percentuais ficaram REAL de propósito: valem no máximo 100 e
nunca chegam perto do limite.

**Trocar o tipo NÃO devolve o centavo perdido** — ele só existe no OMIE. Por
isso a tela ganhou um aviso vermelho que só some quando uma **carga inicial**
terminar bem depois da migração, e o botão "Primeira carga", que ficava
escondido enquanto houvesse base, passou a aparecer sempre.

Detalhe de implementação que vai morder quem mexer: NUMERIC volta como `Decimal`
no Python, e Decimal não soma com float. As leituras passaram a pedir
`::float8` — o banco guarda exato, o transporte usa float de 8 bytes, que tem
dígitos de sobra para centavo.

### 2. "Foi pago?" passou a ter uma resposta só (migração 011)

A carga considerava quitado quem tivesse status pago/recebido/conciliado **ou**
baixa liquidada no OMIE. As telas olhavam só a primeira metade. Título baixado
cujo status ficou "ATRASADO" era dado por pago pela carga e **não era contado
por tela nenhuma** — R$ 96.750,00 em 2 títulos na base do dono.

O conserto não foi repetir a regra da carga nas telas: regra repetida diverge de
novo. A carga já grava a decisão em `situacao_vencimento`; a coluna `pago` passou
a ser essa decisão, e nada mais. A conferência das duas regras continua na tela
como guarda — se um dia voltar a acusar algo, é porque alguém criou uma segunda
regra outra vez.

### 3. O agrupamento por documento

Ver a seção própria acima. Resumo: o bloco somava por nome; agora soma por
CNPJ/CPF.

### 4. As observações viraram um modo da atualização

0 de 120.772 títulos tinham a observação do OMIE. O trabalho que as busca
existia desde sempre, mas só pela linha de comando — ou seja, nunca rodava.
Virou o modo **"Buscar as observações"**, com botão e barra de andamento.

Ele só LÊ do OMIE (há teste que falha se alguém puser Alterar/Incluir ali). Os
títulos a receber (~2 mil, as medições) vão inteiros na primeira rodada; os a
pagar vão em blocos de 8 mil, cerca de uma hora cada, porque 120 mil consultas
são mais de 15 horas e nenhuma publicação de código sobreviveria a isso. É
retomável de verdade: cada título consultado fica marcado e não volta.

### O que continua fora, e é decisão dele

**Movimento de conta corrente sem título nunca entra no painel.** O painel é
montado a partir dos títulos; movimento lançado direto na conta, sem título, não
tem de onde vir. O dono já notou isso ("era pra aparecer todos os lançamentos
igual o relatório de conta corrente do OMIE"). Trazer esses movimentos é fonte
de linha nova, com risco real de contar dinheiro duas vezes — precisa de desenho
e de decisão, não de um remendo.

## O movimento sem título saiu do escuro — 20/09/2026

O dono, depois de eu dizer que isso ficava de fora: *"esse movimento sem titulo,
eu não sei exatamente quem sao e de qual forma afeta. como saber?"*

**Não dava para saber, e a culpa era do código:** a carga descartava esses
movimentos ANTES de gravar (`gravar_movimentos` contava e seguia), então o
número só existia numa linha de log que ninguém lê. Pergunta legítima sem
resposta possível.

Agora eles são guardados em `painel.movimentos_sem_titulo` (migração 012) e há
um quadro na conferência: total, entrou × saiu, por conta, por categoria, por
ano, e os 50 maiores um a um, com data, conta, categoria e contraparte.

**Essa tabela não entra em número de tela nenhum**, e há teste que falha se
entrar. Ela existe para ser olhada. O caminho normal de correção é criar o
título no OMIE — aí o lançamento entra sozinho na atualização seguinte.

Dois casos diferentes, separados na tela porque têm causas diferentes:

1. **movimento sem título nenhum** — lançado direto na conta corrente. É
   dinheiro que o painel não conhece;
2. **movimento que aponta para um título que o painel não tem** — título
   excluído no OMIE depois, ou que a carga não trouxe. Some com uma atualização
   completa.

Cuidado que já está coberto por teste: a atualização do dia apaga a janela de
datas nas DUAS tabelas antes de rebaixar. Sem isso, os sem título seriam
reinseridos toda madrugada e o número cresceria sozinho — erro que só apareceria
semanas depois.

**A tabela só tem conteúdo depois da próxima rebaixa de movimentos.** Enquanto
isso, zero ali quer dizer "ainda não olhei", e a tela diz isso com todas as
letras em vez de mostrar um zero tranquilizador.

## A carga passou a retomar POR PÁGINA — 20/09/2026

**Incidente, e a culpa é minha.** O dono começou a Primeira carga às 18:51 e eu
publiquei código em cima dela. Publicação reinicia o serviço no Render, e o
reinício mata a carga — é a regra 1 deste arquivo, escrita justamente por isso,
e eu passei por cima dela duas vezes no mesmo dia sem perguntar se havia carga
rodando.

**O estrago foi maior do que precisava ser.** A marca de retomada só existia
para etapa INTEIRA, e as contas a pagar — 118 mil títulos, a mais longa das sete
— não tinham terminado. Horas de download jogadas fora. O dono: *"melhor, visto
que posso iniciar e dar outro problema"* — e preferiu esperar o conserto a
recomeçar e arriscar de novo. Ele estava certo.

### Como ficou

A página em que cada etapa está também é gravada, na mesma `sync_state` e com o
mesmo prefixo — então "começar do zero" continua sendo um lugar só.

**As duas etapas longas retomam de jeitos diferentes, e a diferença é o que mais
importa aqui:**

| | Título | Movimento |
|---|---|---|
| Tem chave? | sim, o código do OMIE | **não** |
| Regravar a mesma página | atualiza | **duplica dinheiro** |
| Retoma em | uma página ANTES da salva | exatamente na seguinte |
| Zera a tabela | nunca (é upsert) | só quando começa da página 1 |

O passo atrás do título existe porque o OMIE pode criar títulos entre uma
tentativa e outra, e aí as páginas se deslocam: retomar exatamente na seguinte
poderia **pular** alguns. Regravar uma página não custa nada quando há chave.

No movimento esse truque seria o desastre: sem chave, regravar é somar de novo.

### A defesa que não depende de eu ter acertado

No fim de cada etapa a carga **conta**: o OMIE informa o total de registros, e a
base tem de ter isso. Se faltar (ou, no movimento, se sobrar — sinal de
duplicata), **a etapa é refeita do zero, uma vez**. Se nem assim fechar, a
mensagem final da tela ganha um `ATENÇÃO: ...` dizendo quanto a base tem e
quanto o OMIE diz existir.

Carga que termina com título faltando não pode se anunciar como "concluída" e
mais nada — ninguém teria como desconfiar.

### Um vazamento de memória que estava ali do lado

A etapa de títulos guardava os 118 mil registros numa lista só para calcular, no
fim, a marca d'água do incremental. Isso é exatamente o que a regra de memória
(`CONTEXTO.md` §3.7) proíbe numa instância de 2 GB. A função que grava a marca
já compara com o valor guardado, então passou a ser chamada por página — mesmo
resultado, sem a lista.

## Os aportes, refeitos sobre o plano financeiro — 21/09/2026

O dono mandou os números que espera e os que a tela mostra:

| | Esperado | Painel mostrava |
|---|---|---|
| Aportado | 4.113.536,46 | 3.786.327,89 |
| Devolvido | 3.348.891,66 | **887.000,00** |
| Saldo | 764.644,80 | 2.899.327,89 |

E mandou junto a regra de verdade, que eu não tinha: **o plano financeiro por
código**, e a instrução que muda tudo.

### 1. O lado provedor não conta — e era isso que duplicava a lista

```
CONTA PROVEDORA (quem manda)       CONTA DA PARCERIA (a obra)
  saída   2.08.97 Aportes BWS        entrada 1.02.02 Aportes Parceiros
  entrada 1.02.95 Devolução BWS      entrada 1.02.94 Aportes BWS
                                     saída   2.08.02 Devolução de Aportes
```

> *"Ocorre que para efeitos de aporte, não devemos considerar os lançamentos da
> conta provedora, senão fica meio duplicado os lançamentos."*

E ele mostrou: R$ 10,00 de 04/09/2025 aparecendo **duas vezes** na lista — +10
entrando na 22069, −10 saindo da 7011. Somar dava certo (os sinais se anulavam),
mas **listar mostrava dobrado**, e quem lê a lista conclui que o painel erra.

Agora o lado provedor é excluído **pelo código da categoria**, e some do bloco
inteiro — inclusive da lista. Quanto ele representa aparece à parte, em vez de
virar o próximo mistério.

### 2. O corte de transferência estava engolindo o bloco

**É quase certo que era aqui que estavam os R$ 2,4 milhões de devolução.** Todas
as telas descartam `analise = 'TRF'` por padrão, e com razão. Mas **o bloco de
aportes é a exceção, e é a exceção porque o assunto dele é exatamente esse
dinheiro**: aporte da BWS para a obra ANDA entre contas da empresa. Se a
categoria estiver marcada como transferência no plano financeiro do OMIE — e
depois da carga inicial as categorias vieram com as marcas novas —, o corte
levava tudo.

O que impedia a duplicação era esse corte. Hoje quem impede é a exclusão do lado
provedor, que é o jeito certo: tira o espelho e mantém a operação.

### 3. Quem aportou sai da contraparte, não do rótulo

> *"A diferença de Aportes BWS e Aportes Parceiros é somente a nomenclatura (…)
> e há várias situações que o pessoal do financeiro fez o lançamento trocado e
> não colocou Aportes BWS. Veja pra isso não prejudicar a análise."*

No exemplo dele, a entrada estava como "Aportes Parceiros" e a contraparte era
BWS CONSTRUÇÕES LTDA (MATRIZ) — dinheiro da casa com nome de parceiro. O rótulo
erra; a contraparte não. Então a categoria decide **se é aporte ou devolução**, e
a contraparte decide **de quem é o dinheiro**.

A heurística da casa é o nome conter "BWS" (`PADRAO_EMPRESA_DA_CASA`). É um
palpite razoável e o dono pode corrigir.

### 4. E o aviso que faltava: o filtro da tela

Eu passei dias comparando a conferência das Configurações — que roda **sem
filtro** — com o bloco do DRE, que roda **com os filtros da barra lateral**, e
concluindo que faltava dinheiro. Não tinham por que bater. Um ano selecionado na
lateral já explica uma devolução "sumida".

O bloco agora diz, na cara: quanto está vendo, quanto é na base inteira, quanto
está fora **por causa do filtro**, e um link para tirar o filtro. E a cascata
pode ser aberta **dentro do bloco, com os mesmos filtros da tela** — nunca mais
comparar dois recortes diferentes.

## O resto estava sem obra — 21/09/2026

Com a tela na mão (ele mandou o bloco inteiro colado), a conta fechou o
diagnóstico:

```
devolvido, filtrado em MERCADOBARBALHA ....  R$   887.000,00
devolvido, base inteira ..................  R$ 5.491.600,35
fora do filtro de obra ...................  R$ 4.604.600,35
o que ele esperava a mais ................  R$ 2.461.891,66
```

**O dinheiro está na base.** Ele cabe folgado nos R$ 4,6 milhões que o filtro de
obra deixa de fora. Ou seja: são aportes e devoluções que existem, estão
classificados certo, foram reconhecidos como pagos — e **não estão apropriados a
obra nenhuma**. O filtro por obra os descarta, e a tela não dizia por quê.

A devolução de R$ 784.647,07 que ele caçou por uma semana é um desses.

Por isso o bloco ganhou, dentro do próprio aviso de filtro, a quebra
**obra por obra na base inteira**, com a linha `(não apropriado)` à vista. É a
linha que ele conserta — no OMIE ou pelo Explorador —, e depois dela o número
entra sozinho na obra certa.

**A lição, que vale para o resto do painel:** quando um número parece faltar, a
tela tem de mostrar ONDE ele está, não só quanto falta. "O filtro esconde X" não
resolve nada se a pessoa não souber para onde olhar.

## O lote que travou o sistema — 21/09/2026

O dono mandou um lote grande de apropriações pela tela de saneamento e o painel
inteiro ficou lento por horas. O log do Render contou a história:

```
HTTP 500 (tent. 1/8): O período contábil de Dezembro de 2023 foi bloqueado
                      por Integração em 01/07 Qua às 06:00.
HTTP 500 (tent. 2/8): (a mesma coisa)
HTTP 500 (tent. 3/8): Consumo redundante detectado. Aguarde 57 segundos.
...
[425] API bloqueada por consumo indevido. Tente novamente em 664 segundos.
```

**Quatro defeitos empilhados, e o primeiro causou todos os outros.**

### 1. Período contábil fechado era tratado como erro passageiro

A Omie devolve isso como HTTP 500, e HTTP 500 dela costuma ser transitório —
por isso o código retentava. Só que **título de período fechado nunca vai ser
alterado**: repetir é impossível de dar certo. Foram 8 tentativas por título, e
na terceira a própria Omie já acusava *"Consumo redundante detectado"* — ou
seja, a repetição da MESMA requisição. Daí veio o bloqueio geral.

Agora entra na lista de erros definitivos: aborta na primeira.

### 2. O tempo que a Omie pede não era entendido

O código conhecia só `"Aguarde N segundos"`. A mensagem do bloqueio usa outra
redação: `"Tente novamente em N segundos"`. Sem reconhecer, caía no backoff
normal — 8 tentativas somando 112 s, todas DENTRO de um bloqueio de 664 s, cada
uma prolongando-o.

### 3. Esperar dentro da tela trava o sistema inteiro

Dois tetos agora, porque são dois mundos. A **carga** roda num processo
separado, sozinha, e esperar 10 minutos ali é melhor que abortar 120 mil
títulos. A **tela** roda no processo que atende todo mundo, com 4 vias de
atendimento: uma espera de um minuto prende uma das quatro e trava o painel — e
o ERP junto, que divide o mesmo processo. Na tela o teto é 30 s: acima disso,
para e diz quanto falta esperar.

**É quase certo que era isto por trás da lentidão que ele relatou como "clico e
demora minutos".**

### 4. Alteração que não alterava nada

`Departamento: 1651586723 → 1651586723 (100%)`. Gastava uma chamada e, ao
falhar, mais oito. Agora responde "já está assim" sem tocar na Omie.

### E o lote para no primeiro bloqueio

Insistir no próximo título cai no mesmo bloqueio e o prolonga. A tela passa a
dizer quanto esperar e quais títulos **não foram tentados** — nada fica pela
metade: cada um ou foi gravado ou nem começou.

**Como parar um lote em andamento, se acontecer de novo:** só reiniciando o
serviço no Render. O trabalho roda dentro da requisição; fechar a aba não para
nada. Publicar também reinicia, então publicar um conserto já dá o stop.

## Excluir título no OMIE, pelo Explorador — 21/09/2026

O dono pediu um botão para excluir os títulos marcados. Perguntei antes de
fazer, porque "excluir" tinha dois sentidos muito diferentes com o mesmo nome, e
um deles não tem volta. As escolhas dele, registradas:

- **apagar no OMIE mesmo** (não só esconder do painel);
- **título com baixa vai do mesmo jeito** — quem decide é o OMIE, não o painel.

### As travas

| | Alterar | Excluir |
|---|---|---|
| Teto por lote | 200 | **50** |
| Senha de execução | sim | sim |
| Ensaio por padrão | sim | sim |
| Palavra digitada à mão | — | **EXCLUIR** |
| Registro no banco | sim | sim |

O teto menor não é capricho: alterar 200 errado custa alterar 200 de volta;
excluir 200 errado custa **redigitar 200** — quando se sabe o que havia.

A palavra digitada existe porque **marcar uma caixinha por engano acontece;
digitar EXCLUIR por engano, não**.

Título com baixa não é recusado, mas **aparece marcado em vermelho no ensaio**,
antes de confirmar. Recusar é uma coisa; esconder é outra.

### O título sai do painel na hora, e só depois do OMIE confirmar

Excluir no OMIE **não** chega pela atualização do dia: ela pergunta "o que
mudou?", e um título apagado não aparece numa lista de mudanças. Quem nota é a
varredura de excluídos, que só roda na **Atualização completa** — no caso do
dono, toda madrugada.

Então quem exclui pelo botão tira o título da base local no mesmo movimento.
Sem isso ele apagaria, olharia a tela, veria o título lá e concluiria que não
funcionou. **Mas só depois de o OMIE confirmar**: apagar aqui antes seria perder
de vista um título que continua existindo lá.

### Um detalhe de tela que estava faltando desde sempre

A caixa de marcar das linhas não tinha `name`: a marcação só existia na memória
do navegador, e o servidor nunca ficava sabendo. Funcionava para a alteração
porque o JavaScript monta campos escondidos com o que foi editado — mas marcar
sem editar não chegava a lugar nenhum. Agora chega, que é o que a exclusão
precisa.

## A conta do relatório era a da PREVISÃO, não a da baixa — 21/09/2026

O dono:

> *"No OMIE existe a conta de previsão de pagamento e existe a conta onde
> efetivamente foi realizado o pagamento. A informação que está sendo colocada
> nesse relatório analítico é exatamente a primeira. E a primeira é errada."*

Ele está certo, e o erro era **silencioso**. A coluna saía do título
(`id_conta_corrente`), que é onde se **previu** pagar. Quem previu pagar pelo
Bradesco e pagou pelo Itaú aparecia no Bradesco, e nenhuma análise por conta
dava sinal.

Agora sai do **movimento de baixa** (`ncodcc`). Título ainda em aberto não tem
baixa — aí a previsão é a única informação que existe e continua valendo, o que
é diferente de estar errada.

Quando há mais de uma baixa, vale a do **maior valor liquidado**; empate, a mais
recente. Não existe resposta certa para um título pago metade em cada conta — a
linha do relatório é uma só —, e a escolha está escrita no código para ninguém
ter de adivinhar.

**Efeito colateral bom:** a lista de aportes mostrava as devoluções na conta
7011-4. Parte disso pode ter sido a previsão; depois de refazer os números, a
conta exibida passa a ser a de onde o dinheiro saiu de verdade.

**Pega por três testes**, um deles reproduzindo a frase dele: previsto na conta
7, pago na conta 9, o relatório tem de dizer 9. Sem o conserto, a mensagem de
falha é literalmente *"o relatório mostrou 'Bradesco (previsão)'"*.

Basta **"Só refazer os números"** — os movimentos já estão na base, não precisa
baixar nada do OMIE.

**Correção em 22/09/2026:** o conserto acima trocou a fonte mas lia a perna
errada do movimento, e a tela não mudou. Ver *"A conta da baixa continuava
errada"*, mais abaixo.

## Título pago em parcelas: UMA LINHA POR BAIXA — 21/09/2026

O dono, no mesmo dia e sobre o mesmo relatório:

> *"Ele foi pago em duas parcelas, em 2 dias diferentes e valores diferentes. Só
> que no relatório de despesa analítica aparece um único lançamento (…) do total
> do título. Se você for olhar no extrato, dá uma coisa. Aí você olha no
> relatório analítico, dá outro valor. Isso confunde."*

Os dois erros que ele achou hoje são **o mesmo defeito**: a `fato` montava
**uma linha por título**, quando o certo é **uma linha por baixa**.

**O painel já fazia certo do lado das receitas.** `montar_recebimentos` abre uma
medição recebida em três parcelas em três linhas, cada uma com sua data e seu
valor. Nas despesas esse caminho nunca tinha sido ligado. Agora vale para as
duas, e reusa o mesmo `_escolher_recebimentos` — que é quem sabe desmontar a
armadilha do OMIE de guardar a mesma baixa em duas pernas (a consolidada e os
créditos bancários). Regra repetida divergiria; reusada, não.

### O que muda, e o que não muda

**Não muda:** o total do título. Cada parcela é escalada por
`realizado / soma_das_baixas`, e juros e multa vão pela mesma proporção — as
pernas de crédito bancário vêm com encargo zerado, e usar o de cada uma faria o
total encolher sem ninguém notar.

**Não muda:** título pago de uma vez, que é a esmagadora maioria. Continua uma
linha só, idêntica à de antes.

**MUDA, e o dono foi avisado antes:** um título pago metade em março e metade em
abril contava **inteiro em abril**; agora conta **metade em cada mês**. Meses já
olhados podem mudar de valor. Não é o painel ficando errado — é ele parando de
estar.

**Cuidado que estava fácil de errar:** o saldo em aberto é do TÍTULO, não de
cada baixa. Repeti-lo em cada linha multiplicaria o "a pagar" pelo número de
parcelas — um erro que cresceria com o uso, silencioso. Ele vai numa linha só, e
há teste para isso.

E a retenção de imposto também: uma linha por título, mesmo com várias baixas.

### De quebra

O teste "pago em duas contas" mudou de resposta para melhor. Antes valia a conta
do maior valor, porque a linha era uma só; agora **cada parcela mostra a conta
dela**. A regra do maior valor ficou só para quando as baixas não dão para
separar.

Basta **"Só refazer os números"**.

## Acesso por pessoa, preso a obras e a telas — 21/09/2026

O dono: *"quero poder criar acesso a um usuário para ele entrar e ver somente
determinada ou determinadas obras no painel."* E, sobre o que liberar:
*"queria poder selecionar quais telas. Gostaria era de liberar a princípio DRE,
Despesas Analítico, mas se de repente entender que seja necessário liberar outra
tela, já estaria configurado."*

Até aqui o painel tinha **uma senha só** e quem entrava via tudo.

### Como ficou

| | Senha do dono (`PAINEL_SENHA`) | Usuário e senha próprios |
|---|---|---|
| Vê | tudo | só as obras marcadas |
| Telas | todas | só as marcadas |
| Configurações e Explorador | sim | **nunca** |
| Escreve no OMIE | sim | **nunca** |
| Baixa Excel/PDF | tudo | só das obras dele |

Cadastro na tela de Configurações: usuário, nome, senha, as obras e as telas.
DRE e Despesas Analítico já vêm marcadas; as outras ficam prontas.

### O que sustenta isso: UM lugar só

O escopo é aplicado em `_filtros_do_pedido`, por onde **toda tela, todo
download e todo gráfico passam** para saber o que mostrar. Amarrar ali
significa que nenhuma tela pode esquecer — que é exatamente como esse tipo de
coisa vaza quando se protege tela por tela.

A linha que mais importa é um `or`: se a pessoa não escolheu obra (ou escolheu
uma que não é dela), o filtro vira **a lista dela** — e nunca "sem filtro".
Sem isso, bastava apagar a obra da barra de endereço para ver a empresa inteira.
Há teste para os dois ataques óbvios: apagar o filtro e escrever a obra do
vizinho.

### Falhar FECHADO, em todo lugar

- **sem obra marcada, não entra.** Lista vazia quer dizer nenhuma, nunca todas —
  um cadastro pela metade não pode virar acesso total;
- **sem tela marcada, não entra;**
- **tela não liberada responde 404**, não 403. Dizer "sem permissão" confirmaria
  que a tela existe, e varrer os endereços mapearia o sistema sem abrir nada
  (mesma regra do ERP);
- **tirar a obra de alguém vale na hora**, não quando ele fechar o navegador: a
  sessão só guarda o número da pessoa, e o escopo é relido a cada pedido;
- a barra lateral **não lista as obras dos outros** — o nome delas é informação
  que ele não teria de outro jeito;
- as abas do topo mostram **só o que abre**: aba que responde "não encontrado"
  ao ser clicada é pior que aba nenhuma.

### Um vazamento que o teste pegou antes de existir

A lista de áreas proibidas é por prefixo de rota, e `painel.usuarios` tinha
ficado **de fora**. Resultado: uma pessoa presa a uma obra conseguia **criar
outro acesso** — inclusive um com todas as obras. O teste que tenta abrir
Configurações, Explorador e o cadastro pegou na hora.

A lição, que vale para a próxima rota: **a lista por prefixo só protege o que
está escrito nela.** Rota nova numa área sensível precisa entrar lá, e o jeito
de não esquecer é ter um teste que tenta abrir.

### A senha

Guardada embaralhada (PBKDF2 com sal, do `werkzeug` que o Flask já traz). Nem o
dono lê a senha de alguém depois — só troca. Este banco tem o financeiro inteiro
da empresa.

## Extrato de Conta Corrente — 21/09/2026

O dono: *"seria até similar com o relatório analítico, só que ao invés de ser o
da obra, seria o da conta corrente (…) e ali só iriam poder ser vistos os
lançamentos que aconteceram na conta corrente."* Para poder conferir lado a lado
com o extrato do próprio OMIE.

### O que separa esta tela do Analítico

1. **Só o que virou dinheiro.** Título em aberto não entra — extrato é caixa,
   não compromisso. Por isso **não há coluna de vencimento**: ele disse com
   todas as letras que ali ela não interessa.
2. **As duas pontas juntas**, entrada e saída, na ordem da data — como o banco
   mostra e como dá para comparar.
3. **NÃO filtra por DRE**, e este é o ponto. Tarifa bancária e rendimento ficam
   de fora do resultado porque o plano financeiro do OMIE não lhes dá conta de
   DRE (ver a seção sobre isso). No extrato eles **aparecem**, porque saiu e
   entrou dinheiro de verdade — era exatamente o que ele não estava conseguindo
   achar quando foi olhar as tarifas do Mercado Barbalha.
4. Transferência entre contas também aparece: sai do resultado, não sai do
   extrato.

Colunas, como ele ditou: data, cliente/fornecedor, CNPJ, conta, categoria, obra,
documento, observação, valor e o link do Pipefy. Filtros de período, categoria e
busca (nome, CNPJ, documento ou observação), com download.

### O acesso por conta (migração 014)

*"eu queria poder disponibilizar essa tela para um determinado usuário, mas
definir qual conta e quais contas ele poderia visualizar."*

`usuario_contas`, tabela separada de `usuario_obras` de propósito: são recortes
independentes. Alguém pode ver a obra inteira e só uma das contas por onde ela
passa — e o contrário também.

Mesma regra das obras: **sem conta marcada, não vê conta nenhuma no Extrato.**
Com uma diferença: conta liberada é opcional. Quem não tem nenhuma simplesmente
não usa o Extrato, e as outras telas seguem normais.

O escopo é aplicado no mesmo `_filtros_do_pedido` — o único lugar por onde toda
tela passa. Pedir a conta de outro na barra de endereço não funciona, e há teste.

### As transferências, com os dois lados juntos

Logo depois de ver a tela, o dono perguntou: *"se eu quiser filtrar, eu quero
ver todas as transferências num determinado período da conta tal para a conta
tal. Consigo visualizar isso aí?"*

Não conseguia, e o motivo é do OMIE: **uma transferência são DOIS lançamentos
separados**, um saindo de uma conta e outro entrando na outra, **sem nada que
ligue um ao outro**. Filtrando a conta de origem via-se a saída, nunca o destino.

O Extrato ganhou uma segunda visão que **pareia os dois lados por mesma data e
mesmo valor**, e mostra "saiu de X, entrou em Y". Dá para filtrar por período e
por conta de destino, e a conta filtrada na barra aparece nos **dois sentidos** —
"as transferências desta conta" são as que saem e as que entram.

**O limite está escrito na tela**, não escondido: se duas transferências do mesmo
valor acontecerem no mesmo dia, o par pode trocar de destino. Não há como fazer
melhor sem um vínculo que o OMIE não guarda, e inventar um vínculo que não existe
seria pior que mostrar o que se sabe.

Cuidado que virou teste: **cada entrada serve a UMA saída**. Sem isso, duas
saídas do mesmo valor no mesmo dia casariam com a mesma entrada e o total
dobraria.

**O que NÃO pareia é a parte mais útil da tela.** Saída sem entrada do outro lado
quase sempre quer dizer que o lançamento do outro lado **não está classificado
como transferência** — e então ele está entrando no resultado como se fosse
receita ou despesa. Aparece num quadro à parte, com o número do OMIE.

E quem só pode ver certas contas **não descobre o nome das outras por aqui**: o
destino que ele não pode ver vira "(outra conta)". Ele vê que o dinheiro foi
para algum lugar; para onde, não.

### Detalhes que quase passaram

- **`pagina_link` apontava para o Analítico com o nome escrito.** Virar a página
  do extrato jogaria a pessoa para dentro do analítico, com o filtro de conta
  junto — mostrando uma tela que não é a que ela está lendo. Passou a usar a
  tela atual.
- **A observação só aparece depois do "Buscar as observações"**, e a tela diz
  isso em vez de mostrar travessão e deixar parecer que o dado não existe.

## Os juros de empréstimo passam a ser pagos por quem demandou o caixa — 21/09/2026

O dono parou e disse, em bom português, o que o painel ainda não faz — e que é
o motivo de existir:

> *"As telas que eu estou basicamente usando: DRE, analítica e o extrato. Todas
> as outras telas juntas, elas têm sido uma tentativa ainda frustrada de
> realizar a prestação de contas da empresa (…) a gente precisa entender o
> resultado final e quanto é de direito para cada envolvido."*

E apontou o que trava, na ordem em que ele mesmo colocou: (1) os aportes — já
quase resolvidos; (2) os **percentuais de cada sócio e parceiro**, que só ele
tem; (3) **o ponto mais crítico: pulverizar o custo da matriz nas obras**, com
dois detalhes:

> *"Quando a gente fala em custo de juros de empréstimo (…) a gente tem que
> utilizar a necessidade de caixa da obra. Quem é que paga aquele juro de
> empréstimo mês a mês? É a obra que está demandando caixa. Essa é a forma
> justa. Se a obra não demanda caixa, não tem por que estar pagando um juro de
> empréstimo. Esse juro de empréstimo, eles estão consolidados dentro do custo
> da matriz."*

> *"Segundo, dividir o custo das obras do Ceará com as demais obras. Por quê?
> As obras do Ceará demandaram mais do que as outras obras."*

### O que já existia, e por que não resolvia

As duas metades do que ele pede já moravam no repositório — em telas
**diferentes, que não se falavam**:

- o **Rateio da Administração** já alocava os juros pelo déficit de caixa, que
  é exatamente a régua dele. Mas só divide em **dois lados** (A e B): não fala
  de obra individual nem de sócio, e o resultado não entra na prestação;
- a **Prestação de Contas** já pulverizava o custo da matriz **obra a obra** e
  já dividia entre sócios, com o caso do sócio externo. Mas jogava o juro
  dentro do bolo da estrutura, repartido pelo **custo de pessoal**.

Ou seja: quem sabia alocar juro direito não sabia falar de obra; quem falava de
obra alocava juro errado. Obra que se paga sozinha pagava juro só por ter
gente; obra que viveu de dinheiro emprestado pagava de menos.

### O que mudou

Na Prestação de Contas, o juro de empréstimo **sai do bolo da estrutura antes
do rateio** e ganha régua própria:

1. reconstrói-se o caixa acumulado de cada obra, mês a mês, **incluindo o
   rateio da estrutura que coube a ela** — a administração que a obra consumiu
   é dinheiro que ela fez a empresa gastar;
2. o juro de cada mês é dividido entre as obras que estavam **com o acumulado
   negativo naquele mês**, na proporção do tamanho do buraco;
3. não há circularidade: o déficit que serve de régua é o de **antes** do juro.

O buraco **não se apaga num mês sem movimento** — só quando a obra recupera o
dinheiro. Sem isso, bastaria a obra ficar parada um mês para deixar de pagar o
juro que ela mesma provocou.

**Juro lançado direto numa obra não passa por aqui**: já é despesa dela, e
mexer nisso seria tirar de quem o assumiu. O que se realoca é só o que está
consolidado nos departamentos administrativos — que é onde ele está, como o
dono disse.

**Na divisão entre sócios o juro entra na base de TODOS**, inclusive do sócio
externo — diferente do rateio da estrutura, que volta só para os internos. A
razão: estrutura é overhead da construtora, e por ela se cobra a taxa de
administração; juro é o preço do dinheiro que financiou **aquela obra**, e quem
participa do resultado dela participa do custo de bancá-la. A soma das quotas
continua fechando com o resultado do projeto — há teste para isso.

### Três chaves novas (migração 015)

- `categoria_juros` — o nome exato da categoria no OMIE (padrão *Juros sobre
  Empréstimos*). É por ele que o juro é separado do resto do custo da matriz;
- `juros_por_deficit` — `1` liga a régua nova, `0` volta ao comportamento
  antigo. Sai ligada;
- `juros_sem_deficit` — o que fazer com o juro de um mês em que **ninguém**
  estava no vermelho: `sobra` (fica visível como custo sem dono, o padrão) ou
  `estrutura` (segue a régua da estrutura).

Todas editáveis em Prestação de Contas › Parâmetros › Geral.

### O que a tela mostra agora

Uma coluna **Juros de empréstimo** separada do **Rateio recebido** no resultado
por projeto — juntá-las esconderia justamente a diferença que interessa. Abaixo,
um bloco com o juro que coube a cada obra e uma **memória mês a mês** (juro
pago, quantas obras no vermelho, o buraco somado, a maior devedora e qual régua
valeu) para a conta poder ser conferida em vez de acreditada.

### O que ficou de fora, e por quê

- **Os percentuais de cada sócio e parceiro** continuam vazios. O cadastro
  existe e a conta existe; falta o dado, que só o dono tem. Sem ele não há
  visão global.
- **A divisão do custo das obras do Ceará com as demais** não foi feita: a
  frase dele admite duas leituras muito diferentes — o **prejuízo** do Ceará
  espalhado nas outras obras, ou apenas o **custo do caixa** que elas
  demandaram, que a régua nova já resolve sozinha. Perguntado, não chutado.
- **Aporte recebido pela obra não abate a necessidade de caixa dela.** Hoje o
  déficit é o da operação, tenha ele sido tapado pelo banco ou pelo sócio. Se o
  dono quiser que aporte abata, é uma linha de configuração a mais — está na
  pergunta que foi devolvida a ele.

## O login trancou o dono para fora — 22/09/2026

**O relato:** *"Com a criação de usuários não tô mais conseguindo acessar o
painel."*

**A causa, e ela é traiçoeira o bastante para ficar escrita:** quando a tela de
login ganhou o campo *Usuário*, o caminho da entrada passou a ser escolhido por
esse campo estar **vazio**. Só que o gerenciador de senhas do navegador tinha a
senha do dono guardada de quando a tela tinha **um campo só** — e, ao ganhar o
segundo, passou a preenchê-lo sozinho. O pedido saía com usuário preenchido,
caía no caminho da pessoa presa a obra, e a resposta era "usuário ou senha
incorretos" **com a senha certa digitada**. Do lado de fora não havia como
adivinhar.

**O conserto:** quem decide é a **senha**. Se ela for a senha mestre, entra como
administrador, tenha o campo de usuário o que tiver. Isso não afrouxa nada —
quem conhece a senha mestre já é o administrador.

A única brecha que isso abriria: uma pessoa presa a obra com a **mesma senha do
dono** passaria a entrar como administrador. Fechada onde custa nada — o
cadastro recusa a senha mestre como senha de alguém.

**A lição geral:** *decidir um caminho de autenticação por um campo estar vazio
é frágil*, porque quem preenche o campo nem sempre é a pessoa. Decida pelo que
confere, não pelo que falta.

## O download passava por fora da proteção das telas — 22/09/2026

Achado ao acrescentar o arquivo do cenário: a rota `/painel/baixar/<assunto>`
**não conferia assunto nenhum**. Cada tela era protegida uma a uma e o download
passava por fora.

A maioria dos arquivos se monta a partir de `_filtros_do_pedido`, que já prende
a pessoa às obras dela — esses estavam certos **por acidente**. Mas `quotas`,
`posicao`, `rateio_admin` e o `cenario` não passam por ali: leem a empresa
inteira, porque a pergunta que respondem é sobre a empresa inteira. **Quem
tinha acesso a uma obra podia baixar a divisão de lucro entre os sócios.**

Agora o arquivo segue a tela (`TELA_DO_DOWNLOAD`, em `auth.py`), e os quatro
que abrem a empresa inteira são só do dono. Assunto novo que ninguém mapear
nasce **fechado**. Há teste para cada um dos seis.

## O cenário da prestação de contas — 22/09/2026

O dono, depois de olhar o que existia espalhado em quatro telas:

> *"Todas as outras telas juntas, elas têm sido uma tentativa ainda frustrada de
> realizar a prestação de contas da empresa (…) eu queria trazer para uma tela
> de prestação de conta, onde dentro dela eu vou nomear os parceiros, os sócios,
> os percentuais, vou definir se vai ser baseado na mão de obra ou no
> faturamento, quais contas da matriz eu vou dividir, em quais percentuais (…)
> e importantíssimo, auditável."*

E, sobre a operação — a parte em que a tela antiga falhou:

> *"Não adianta uma coisa que eu tenho que digitar coisa por coisa para sair
> colocando. Tem que ser um negócio realmente fácil de fazer."*

### O CENÁRIO é o objeto

Tudo o que muda o resultado vive dentro dele: a régua do rateio, os percentuais
de cada conta da matriz, a régua dos juros, a taxa de administração e quem
divide. Trocar de cenário troca o resultado inteiro — e o anterior fica
intacto. **Duplicar** um cenário é o que torna barato perguntar "e se fosse
faturamento?": parte-se do pronto e troca-se uma coisa só.

### Por que os percentuais são uma HIERARQUIA, e não uma lista de regras

A tela antiga pedia um cadastro por regra, com nome, escopo e vigência. Aqui a
conta da matriz herda o percentual padrão do cenário; marcar o **grupo**
sobrepõe; marcar a **categoria** sobrepõe o grupo; marcar um **lançamento**
sobrepõe a categoria. Configurar é tocar em poucas linhas, não em todas.

Duas sutilezas que têm teste porque custariam caro:

- **vazio e zero são coisas diferentes.** Zero é "esta conta não se divide";
  vazio é "segue o nível de cima". Por isso apagar o campo APAGA a marcação em
  vez de gravar zero;
- **lançamento marcado sai do balde da categoria.** Se entrasse com percentual
  próprio sem sair do agregado, o mesmo dinheiro contaria duas vezes.

### A régua: mão de obra ou faturamento

O padrão é mão de obra, e o motivo é do dono:

> *"O custo de despesas com o pessoal é um indicador da quantidade de energia
> que aquela obra requer (…) o DP vai ter mais trabalho, a engenharia vai ter
> mais trabalho. É uma obra normalmente mais complexa do que uma que usa pouca
> mão de obra e muito maquinário."*

Trocar para faturamento vira a conta, e é justamente a comparação que ele quer
poder fazer. Há uma **janela** (1, 3, 12 meses ou acumulado) para escolher entre
reagir rápido e ser estável.

### Quem divide: por OBRA, não por projeto

Diferente da prestação antiga. A razão: ele fala de "as obras do Ceará", e
parceiro entra em **obra**, não na construtora. Quem participa de tudo entra uma
vez só, com a obra em branco; quem for nomeado numa obra específica
**substitui** a lista geral naquela obra. É assim que entra o parceiro de uma
obra só sem refazer o resto.

Na obra com parceiro, a conta é a mesma de antes — taxa de administração sobre
a receita bruta, crédito da taxa e da estrutura só para os internos — com uma
diferença: **o juro entra na base de todos**, inclusive do parceiro, porque não
é estrutura da construtora, é o preço do dinheiro que financiou aquela obra. A
soma das quotas continua fechando com o resultado da obra, e há teste.

### Auditável, que era a outra palavra sublinhada

A tela de resultado abre a conta: estrutura por obra e mês a mês (com o bolo do
mês, quantas obras entraram e quem levou mais), juros por obra e mês a mês (com
quantas estavam no vermelho e o buraco somado), a quota de cada um obra a obra,
e o que ficou **sem dono**. O mesmo sai em planilha e em PDF, com os
**parâmetros do cenário na primeira aba** — memória de cálculo sem as escolhas
que a geraram não se confere seis meses depois.

E o gráfico que ele pediu: **a vida de uma obra**, mês a mês — o caixa
acumulado (já com a estrutura que ela recebeu), onde ele fica abaixo de zero, e
a mesma linha depois do juro absorvido. Uma obra por vez, porque 174 linhas
sobrepostas não se leem.

### O que NÃO mudou

A Prestação de Contas antiga continua funcionando, com as regras antigas, e é
ela que roda hoje. O cenário é uma porta nova, com um aviso na tela velha. Nada
foi trocado sem o dono ver — e aposentar a tela antiga é decisão dele, depois de
conferir que a nova bate.

### O que ainda falta

- **Comparar dois cenários lado a lado** numa tela só. Hoje compara-se trocando
  o cenário no seletor. A tela antiga de cenários faz isso para as regras
  antigas e serve de modelo;
- **A divisão do custo das obras do Ceará com as demais.** Continua
  perguntada, não chutada — a frase dele admite duas leituras (o prejuízo
  espalhado nas outras obras, ou só o custo do caixa que elas demandaram, que a
  régua dos juros já resolve sozinha);
- **Os percentuais de cada sócio e parceiro.** O cadastro existe e a conta
  existe; falta o dado, que só ele tem.

## A conta da baixa continuava errada — 22/09/2026

O dono: *"refiz os números do painel, mas o problema das contas permaneceu"*.

**O que tinha acontecido.** O conserto de 21/09 trocou a **fonte** da conta —
do título (`id_conta_corrente`) para o movimento de baixa (`ncodcc`). Só que o
OMIE guarda cada baixa em **duas pernas**, e o código estava lendo a errada:

- a **consolidada** (`cLiquidado = 'S'`) é o *resumo do título* — e carrega a
  conta **do título**, a da previsão. Era dela que a conta saía. Trocar de
  tabela e continuar lendo essa perna deu exatamente o mesmo número de antes;
- a **bancária** (`cLiquidado` vazio, `nValLiquido = 0`, uma por conta que o
  dinheiro tocou) é a única que sabe **por onde o dinheiro saiu**.

O `_escolher_recebimentos` já sabia dessa armadilha — é ele quem desmonta as
duas pernas para não dobrar o caixa — e o título pago em parcelas já usava a
conta de cada perna bancária. Só o título pago **de uma vez** (a esmagadora
maioria) caía no atalho da consolidada.

**O conserto:** `_conta_de_onde_saiu`, no `fato.py`. Entre as pernas que o
`_escolher_recebimentos` escolhe, vale a de maior valor; empate, a mais
recente. Sem perna com conta, fica a consolidada, e depois a previsão — a
linha nunca perde a informação. Um teste reproduz a cena: previsto na 7,
resumo na 7, dinheiro saiu da 9, o relatório tem de dizer 9.

**E uma conferência nova, "Conta de onde o dinheiro saiu"**, em Configurações,
porque desta vez eu não tenho como olhar a base real: ela conta, no espelho,
quantas pernas bancárias existem e em quantas a conta é diferente da do
título — e quantas consolidadas diferem (a aposta é: quase nenhuma). Se a
base **não tiver** perna bancária nenhuma, a caixa fica vermelha e diz o que
isso significa: a conta real não está no espelho, refazer os números não muda
nada, e ela teria de vir de outra listagem do OMIE com uma carga nova.

**O que o dono precisa fazer:** depois de publicado, **"Só refazer os
números"** de novo — o espelho já tem as duas pernas, nada precisa ser baixado
do OMIE. E rodar as conferências para ler a caixa nova.

**Lição:** um conserto "confirmado por teste" pode confirmar só a leitura do
código, não a do mundo. O teste de 21/09 modelava a conta na perna consolidada
porque eu assumi que era lá que ela estava. Quando o dono diz que não mudou,
a primeira pergunta é *de qual pedaço do dado* o número está vindo.

## Analítico: filtro pela conta de pagamento e o relatório com abas — 22/09/2026

O dono: *"coloque no despesas analítico filtro pra conta de pagamento. Gostaria
ainda que você melhorasse o relatório, tá muito pobre. Acho que pode ter outras
abas."*

**O filtro já existia — e sumia.** A barra lateral tem a lista de contas desde
o Extrato (21/09), e o Analítico já a respeitava. Mas o formulário da própria
tela não levava a conta adiante: quem escolhia uma conta na barra lateral e
clicava em **Aplicar** via o filtro desaparecer, sem aviso. O DRE tinha o mesmo
defeito. Os dois foram consertados, e o Analítico ganhou uma caixa própria,
**"Conta de pagamento"** — uma conta só; várias marcadas na barra lateral
viajam escondidas e a caixa avisa quantas são, em vez de mostrar só a primeira.

A conta é **a de onde o pagamento saiu**, não a prevista no título — vale a
correção da perna bancária, mais acima.

**O relatório passou a ter oito abas**, todas somadas **a partir das mesmas
linhas da aba de lançamentos** — e não por consultas próprias. É de propósito:
assim cada resumo fecha com a lista, com os mesmos filtros (inclusive os desta
tela: grupo, credor, busca, faixa de data), e ninguém precisa explicar por que
a soma por conta deu diferente da lista.

1. **Resumo** — os filtros aplicados (para o arquivo dizer o que ele é) e os
   totais;
2. **Por grupo**, 3. **Por categoria**, 4. **Por credor**,
5. **Por conta de pagamento**, 6. **Por obra** — cada um com lançamentos,
   pago, a pagar, juros e multa, total e % do total, do maior para o menor;
7. **Por mês** — em ordem cronológica, o sem-data por último;
8. **Lançamentos** — a lista de sempre.

E o botão de **PDF** ao lado do Excel, que já existia para o resto e não para
esta tela.

Sete testes com banco de verdade: o recorte, a caixa, as duas contas que não
se perdem, o DRE, as abas fechando com a lista, o filtro escrito no arquivo e
o PDF.

## "Falha gravíssima": a medição que valia oito vezes o título — 22/09/2026

O dono:

> *"CREPEBELEM | Medição 1, doc. PM1339984827 — R$ 664.875,43 bruto. No OMIE
> tenho para o mesmo título o valor bruto de 86.828,71. Vi outra obra
> (MERCADOBARBALHA) e estava correto. Outra tem valores corretos e errados."*

**O que a linha é.** A Receita de Obra junta numa linha todos os títulos cuja
**observação** diz a mesma medição da mesma obra (`OBRA|Medição No: N`) — de
propósito, desde a conversão: uma medição é faturada em várias notas (principal
e reajuste, fontes de recurso diferentes), e a linha mostra a medição inteira.
MERCADOBARBALHA bate porque lá cada medição é uma nota só.

**O que estava errado na tela.** Ela mostrava **um** documento para o grupo
inteiro (`MAX(numero_documento)`) — e não dizia que era um grupo. O dono pegou
esse documento, conferiu no OMIE, achou R$ 86 mil, e concluiu, com razão, que
o número não tinha pé nem cabeça. **Um número que não dá para conferir é um
número errado**, mesmo quando a soma está certa.

**A decisão do dono, ao ver a composição:** *"não fica legal agrupado,
confunde, tem que separar mesmo os títulos."* Então a linha da Receita de Obra
passou a ser **o título**, não a medição:

- **um título por linha**, com o documento dele, o valor dele e o nº no OMIE.
  A medição continua escrita ao lado, como rótulo — mas o número é o do
  título, que é o que se confere no OMIE;
- o detalhe (`/receita/titulo/<nº>`) mostra o título e os recebimentos dele,
  e recusa com "não encontrado" quem está preso a outra obra;
- o rodapé conta títulos. O agrupamento por medição sobrevive só no rótulo e
  na Receita Analítico (que já abria por recebimento);
- a lista passou a sair **por data**, mais recente primeiro. Era por valor, e o
  dono viu "aleatório";
- **as outras receitas saíram da lista de medições.** Rendimento, estorno e
  devolução apareciam misturados com as medições (a lista era "toda receita do
  DRE"); agora a lista é só receita de obra e o imposto retido dela
  (`RECEITA_DE_OBRA`), e o resto fica só no bloco "Outras receitas", embaixo.
  O total do rodapé segue a mesma régua. *"Não misturar com a receita de
  obra"* — o dono, três vezes na mesma hora.

**O que NÃO dá para saber daqui:** se os outros títulos de "CREPEBELEM |
Medição 1" são mesmo dessa medição (notas da mesma medição) ou títulos com a
observação errada. O detalhe novo é o que responde — e a resposta é dele.

**Se ele confirmar que o OMIE está certo e o painel errado** mesmo depois de
ver a composição, a suspeita seguinte é duplicação de movimentos na retomada
por página (`espelho.py`): a página gravada sem a marca salva seria regravada.
Não foi investigado porque a composição explica o caso relatado; fica anotado.

## O bloco de Aportes levava dois minutos para abrir — 22/09/2026

O dono, com o número na mão: *"Tela montada em 126753 ms — 15 consultas ao
banco, 126743 ms delas."*

**A causa.** Cada consulta do bloco decidia, **linha a linha**, se o lançamento
era aporte e de que tipo: tirar acento da categoria, testar dez expressões
regulares e procurar "bws" na contraparte. Para 185 mil linhas, quinze vezes
por tela. A decisão não muda entre uma tela e outra — muda quando a base é
refeita.

**O conserto: decidir uma vez, na montagem do fato** (`tipo_aporte`, migração
017). `''` quer dizer "não é aporte"; `NULL` quer dizer "linha anterior à
migração, ainda não recalculada" — e para essas a consulta cai na expressão
antiga, lenta mas certa. Depois do primeiro **"Só refazer os números"** não
sobra NULL nenhum e cada consulta lê um texto pronto.

**O que precisa acontecer para valer:** apertar "Aplicar atualizações do
banco" (017) **e** rodar "Só refazer os números". Só a migração não acelera
nada.

**Medido pelo dono, em produção, no mesmo dia:** *"Tela montada em 252 ms —
12 consultas ao banco, 241 ms delas."* De 126.753 ms para 252 ms: **500 vezes
mais rápido**. Fica o número aqui para a próxima vez que alguém pensar em
decidir coisa cara linha a linha dentro de uma consulta.

**E três pedidos do dono na mesma hora, no mesmo bloco:**

- *"Essa informação não deveria aparecer aqui, tem que colocar em
  Configurações."* A comparação com a base inteira ("na base inteira são X
  aportados… estão fora do que você está vendo") e a cascata "de onde vem
  cada número" **saíram do DRE**. Estão em Configurações › Conferências, num
  bloco próprio ("Aportes na base inteira — e onde está o resto"). O DRE
  perdeu quatro consultas pesadas com isso;
- *"Essa tela por tipo tá errada, acho que nem precisa dela — tô achando os
  dados em duplicidade."* A tabela **Por tipo** saiu do bloco e da planilha.
  Era a mesma soma do "Por obra" aberta por outro eixo;
- *"Na por obra poderia ter só o somatório embaixo."* Tem: linha de total com
  aportado, devolvido e saldo.

**De passagem, um erro meu:** ao remover o bloco do DRE cortei junto a tabela
"Por sócio ou parceiro" — um teste do dublê pegou antes de sair daqui.

## Alterar um título logo depois de ensaiá-lo NUNCA funcionava — 22/09/2026

O dono, ao alterar **um** título pelo Explorador:

> *"0 título(s) alterado(s). A Omie bloqueou as chamadas por consumo excessivo
> e pediu 59 segundos."*

**A causa.** O fluxo da tela é ensaio → executar. Cada um **consultava o
título no OMIE** — a mesma chamada, com os mesmos parâmetros, com segundos de
diferença. É exatamente o que a Omie chama de *consumo redundante*, e ela
bloqueia por um minuto. Como o teto de espera na tela é 30 s, o lote parava
antes de enviar. Um título só, e nunca dava certo. **É provavelmente por isso
que "a primeira escrita no OMIE nunca aconteceu"** — estava anotado como
pendência desde 13/09.

**O conserto.** O cadastro lido no ensaio fica guardado por cinco minutos e o
envio usa o que o ensaio leu: a única chamada nova é a alteração, que é
outra chamada. Depois de alterado, o cadastro guardado é esquecido.

**O preço, dito:** se alguém mexer no título no OMIE nesses cinco minutos, o
envio parte do cadastro de antes. Curto o bastante para ser raro; longo o
bastante para ler o ensaio e clicar.

**O que o dono precisa fazer agora:** esperar o minuto que a Omie pediu, e
mandar de novo — ensaio e executar. Se ainda bloquear, é outra coisa
consumindo o OMIE ao mesmo tempo (uma atualização da base, ou o Análise de
SPs), e aí é esperar ela acabar.

## O Explorador levava seis minutos quando se procurava por valor — 22/09/2026

O dono: *"Tela montada em 373542 ms — 5 consultas ao banco, 373530 ms delas."*

**A causa** é da mesma família do bloco de Aportes: uma decisão cara refeita
linha a linha. A busca por valor precisa achar o título cuja **soma** (todas
as obras juntas) bate com o número digitado — e fazia isso com uma subconsulta
dentro do `OR` do WHERE (`codigo_lancamento IN (SELECT … GROUP BY … HAVING …)`).
Com 120 mil títulos o resultado não cabe na memória de trabalho do banco, e o
Postgres deixa de guardá-lo numa tabela de hash: passa a **refazer a soma da
base inteira para cada uma das 185 mil linhas**. Três consultas montam o mesmo
WHERE (a lista, os totais e o resumo) — seis minutos.

**O conserto:** a soma por título vira **uma consulta só, antes**
(`_titulos_com_o_valor`), com o resultado guardado no próprio pedido, e os
títulos entram na condição como lista pronta. A busca por texto e por número
do título continuam iguais.

**Não medido em produção ainda** — o dono vai mandar o "Tela montada em" da
mesma busca.

**Ainda pesa, e fica anotado:** a busca por texto varre a base inteira com
`ILIKE` em três colunas, sem índice. Numa base de 185 mil linhas são alguns
segundos, não minutos; se incomodar, o caminho é um índice de trigramas
(`pg_trgm`), que depende de a extensão existir no Postgres do Render.

## O PDF do DRE dava "página não encontrada" para o usuário — 22/09/2026

O dono, no acesso de um usuário preso a obra: clicou em PDF no DRE e caiu em
"Página não encontrada", com o texto genérico mandando ir a Configurações —
que ele nem pode abrir.

**A causa:** os dois botões do DRE (Excel e PDF) baixavam o relatório
**completo** — que cruza todas as telas e, desde a manhã do mesmo dia, é só do
dono (`SO_DO_DONO_PARA_BAIXAR`). O bloqueio estava certo; o botão, não.

**O conserto:** o contexto das telas passou a dizer quem é o dono
(`administrador`), e para quem está preso a obra os botões do DRE baixam o
**DRE** — o mesmo recorte da tela. Dois testes com banco: o parceiro baixa o
PDF dele, o dono continua com o completo.

## Por que a mesma tela é rápida numa hora e lenta na outra — 22/09/2026

O dono: *"queria entender onde está a inconstância na velocidade. Uma hora é
rápido e outras nem vai."* Três causas, todas conhecidas, nenhuma aleatória:

1. **O serviço reinicia a cada ~150 acessos** (`--max-requests 150`, com
   `--workers 1`). Quem cai na reinicialização espera a partida inteira do
   monorepo (18 módulos), e as primeiras telas depois disso pagam de novo as
   listas guardadas em memória (`_lembrando`), que morrem com o processo. É a
   causa mais provável do "nem vai". Afrouxar para 1000 é decisão do dono e
   exige mudar **em dois lugares** — o `Procfile` e o *Start Command* do
   Render, que o sobrescreve (ver `CLAUDE.md` › Gunicorn). **Decidido e aplicado em
   22/09: 1000**, no `Procfile` e no Start Command do Render, os dois no mesmo
   dia. A memória fica em observação nos próximos dias.
2. **Estatísticas velhas depois de refazer os números.** "Só refazer os
   números" esvazia e regrava o `fato` inteiro; até o autovacuum passar, o
   planejador do Postgres escolhe os caminhos das consultas com os números de
   antes — e escolhe errado. Consertado: `ANALYZE` logo depois de regravar,
   no `fato` e nos recebimentos.
3. **Uma carga ou atualização rodando ao mesmo tempo.** O serviço tem 4
   threads; uma carga toma uma delas por horas e disputa o banco com as telas.

## Cenário: obras fora da análise, e onde estão os juros — 22/09/2026

Três pedidos do dono, juntos, com a frase que dói: *"tá muito foda isso. Não
consigo ter confiança no painel. Pra todo lado que olho tem erro."*

1. **Tirar obras ou projetos da análise.** Cada cenário tem a sua lista
   ("obra:NOME" / "projeto:NOME", migração 018). O que sai não recebe
   estrutura nem juros, não entra na quota de ninguém e não pesa na régua. A
   estrutura (matriz e filial) nunca entra nessa lista, mesmo que esteja no
   projeto tirado — o teste pegou isso. Duplicar leva a lista junto.

2. **"Na controladoria tem 1,6 milhão de juros de empréstimo, no painel só
   vejo 191 mil."** Não chutei: uma conferência nova, "Onde estão os juros de
   empréstimo na base" (na montagem do cenário e em Configurações), lista
   toda categoria cujo nome fala em juro, empréstimo, financiamento, IOF,
   encargo ou amortização, com a análise em que o OMIE a põe (DRE ou Fluxo de
   Caixa), quanto foi pago, e marca a que a prestação conta. As hipóteses,
   nesta ordem:
   - a configuração alcançava **um nome só** ("Juros sobre Empréstimos");
     agora aceita vários, separados por ponto-e-vírgula;
   - **parcela de empréstimo lançada inteira** (principal e juro juntos)
     fica no Fluxo de Caixa — não é despesa para o painel, e o juro que
     está dentro dela **não aparece em lugar nenhum**. Se for isso, o
     conserto é no OMIE (separar o juro) ou é uma tabela de amortização —
     decisão do dono;
   - filtro de ano na tela.
   A conferência diz qual das três é.

   **Confirmado pelo dono em 22/09/2026:** "Juros sobre Empréstimos" **é** a
   categoria certa — a de resultado (DRE). A outra, de amortização, é o
   pagamento do **principal** e fica no Fluxo de Caixa, fora do resultado.
   Ou seja: a configuração está certa, e o que falta entender é por que a
   controladoria enxerga 1,6 milhão. A conferência publicada mostra quanto a
   base inteira tem nessa categoria; se for 191 mil, a diferença está fora
   do painel (outro período, principal somado ao juro, ou lançamento que a
   carga não traz) — o próximo passo é o dono comparar os dois números na
   conferência, não mudar a categoria.

3. **"(sem projeto)" com 90 mil ao lado de "(não apropriado)" com 7 mil —
   "sem projeto só pode ser coisa não apropriada."** São duas coisas, e a
   tela agora explica e nomeia: **(não apropriado)** é lançamento sem obra
   nenhuma; **(sem projeto)** é obra que existe mas não está ligada a projeto
   no cadastro do OMIE — dado para corrigir lá, e a tela lista as obras pelo
   nome. Na prestação antiga e no cenário.

## "Pago numa conta, mas o comprovante diz outra" — de onde veio a conta — 23/09/2026

O dono, no Calendário, filtrando a Bradesco 7011-4: *"está dizendo que esse
pagamento foi pago numa conta quando, no comprovante, foi pago noutra"* —
SH FORMAS ANDAIMES E ESCORAMENTOS, Locação de Equipamentos, MERCADOBARBALHA,
SP1343985444, −R$ 13.291,28.

**O painel não inventa a conta**: lê o espelho do OMIE, nesta ordem — a
**baixa bancária** (o débito que o OMIE lança na conta por onde o dinheiro
saiu), senão a **baixa consolidada** (o resumo do título, que repete a conta
do título), senão a conta **prevista** no título. Não dá para ver a base
daqui, então em vez de chutar a causa entrou a ferramenta:

- **No Calendário, na janela do dia, a conta virou link (só para o dono)**:
  clicar mostra a conta prevista no título, a conta no painel, **todas as
  pernas da baixa no espelho** com conta, data e valor, qual delas valeu, e
  a regra usada — com a explicação do que fazer em cada caso:
  - regra "baixa bancária": o OMIE registrou a baixa naquela conta. Se o
    comprovante diz outra, a baixa foi lançada errada **no OMIE** — estornar e
    baixar de novo na conta certa; a próxima atualização acompanha;
  - regra "baixa consolidada": o OMIE não tem a baixa bancária, só o resumo
    com a conta do título — falta a baixa na conta certa lá;
  - regra "conta prevista": não há baixa nenhuma no espelho.
- Rota `/painel/titulo/<n>/conta`, só do administrador. Mesma regra da carga
  (`_escolher_recebimentos`), então o que a janela diz é o que a carga fez.

**O dono conferiu no OMIE: o pagamento está na 22069.** O painel está
errado nesse título. **A causa NÃO foi confirmada.** Na primeira resposta eu
afirmei que a baixa tinha sido estornada e refeita — e o dono corrigiu, com
razão: *"isso é mera suposição sua. Quem disse que houve alteração nesse
lançamento? Como é baixa antiga, acredito que não houve."* Não havia dado
nenhum sustentando a alteração; foi hipótese dita como fato. Lição anotada:
**causa só se afirma com o dado na mão.**

As causas possíveis que o código permite, sem saber qual é a deste título:

1. **A baixa foi alterada no OMIE depois de lida** (estorno e nova baixa com
   a data antiga) — a atualização só relia dois dias. Foi alargada para 30
   dias (180 na completa); a mudança é boa em si, mas NÃO está provado que
   seja o caso deste título.
2. **O painel tem a perna bancária na 22069, mas escolheu a consolidada**: a
   regra (`_escolher_recebimentos`) só usa as pernas bancárias quando a soma
   delas FECHA com a consolidada. Se não fecha (juros, multa, desconto,
   centavos), fica com a consolidada — que repete a conta do título, 7011. A
   regra foi feita para acertar o VALOR; para a CONTA, qualquer perna
   bancária seria melhor que a consolidada. Possível defeito do painel,
   independente de alteração no OMIE.
3. **A perna bancária chegou sem o número do título** e foi para
   `movimentos_sem_titulo` — o painel fica só com a consolidada (7011).

**Como decidir, sem suposição**: no Calendário, dia do pagamento, clicar na
conta do lançamento (mostra as pernas que o painel TEM e qual valeu) e em
"Conferir este dia com o OMIE" (mostra o que o OMIE tem AGORA). Se o painel
tem a 22069 e não a usou → causa 2, conserto no código. Se o painel não tem
a 22069 e o OMIE tem → causa 1 ou 3 (a conferência diz se a perna do OMIE
tem título).

**CONFIRMADO pela leitura do dono (23/09/2026) — causa 2, defeito do painel.**
A ferramenta mostrou, para o título 11204772585:

| Data | Perna | Conta | Valor |
|---|---|---|---|
| 11/05/2026 | baixa consolidada | Bradesco 7011-4 | 13.218,90 |
| 11/05/2026 | baixa bancária | Bradesco 22069-8 | 13.291,28 |

O painel TINHA a bancária na 22069 e escolheu a consolidada. A diferença de
R$ 72,38 é o que o painel registra como juro/multa desse título (o Calendário
mostrava −13.291,28 = 13.218,90 de principal + 72,38 de encargo). A conta era
escolhida junto com o VALOR, e a regra do valor só aceita as bancárias quando
a soma fecha com a consolidada — com juro, nunca fecha. **Todo título pago
com juro ou multa mostrava a conta prevista, não a de onde saiu.** Não
houve alteração nenhuma no OMIE; o dono estava certo.

**Conserto**: a conta passou a ter decisão própria
(`escolher_perna_da_conta` em `sync/fato.py`): havendo perna bancária, é
dela a conta, feche o valor ou não. O valor continua pela regra de antes. A
mesma decisão vale para a linha única, para as parcelas e para as receitas
(`montar_recebimentos`), e a ferramenta "de onde veio a conta" usa a mesma
função. Vale depois de "Só refazer os números".

**A janela de 30/180 dias** (causa 1) ficou provado que não era a causa
deste título. Foi mantida como margem contra baixa retroativa; custa páginas a
mais de leitura no OMIE. Voltar aos dois dias é decisão do dono.

A ferramenta também dizia, errado, "o OMIE não tem a baixa bancária" quando
tinha — era a mensagem da regra "consolidada", e a regra saía consolidada
mesmo com bancária presente. Com a decisão separada, "consolidada" só aparece
quando de fato não há bancária.

## A pergunta de fundo: "por que todo dia aparece um dado que não é lido?" — 07/10/2026

O dono: *"a gente baixa toda a informação do OMIE (...) por que reiteradamente
a gente está tendo problema de interpretação do dado? (...) Toda vida que eu vou
analisar uma obra, eu descubro alguma coisa que não está sendo vista."* E,
comparando com a Controladoria (um BI que lê o OMIE uma vez por dia): *"o que
a gente precisa fazer para ficar em caráter definitivo?"*

**Causas, ditas a ele:** (1) o espelho guarda uma SELEÇÃO de campos (~30 por
título, 19 por pagamento) e descarta o resto na entrada — cada surpresa é um
campo que não estava na lista; (2) o modelo é o TÍTULO, e o que não é título
(lançamento de conta, transferência, aporte por transferência) ficou de fora
ou foi encaixado por regra caso a caso; (3) não há conferência automática
contra o OMIE — quem confere é ele, obra por obra; (4) erros meus de afirmar
sem conferir no código.

**Plano definitivo proposto (aguardando o primeiro dado):**
1. Guardar o JSON INTEIRO de tudo o que vem do OMIE.
2. UMA fonte para o dinheiro: o movimento financeiro do OMIE (ListarMovimentos),
   se ele trouxer conta, categoria e rateio por departamento em cada movimento —
   título ou lançamento de conta, igual. Sem costurar peças com regra.
3. Conferência diária de saldo por conta, painel × OMIE, no quadro de
   atualizações.
4. Base nova LADO A LADO com a atual, comparada obra a obra; troca só quando
   bater.

**O dado que decide o item 2:** o arquivo cru do dia ("⬇ O que o OMIE mandou",
na conferência do dia, Calendário — rota `/painel/conferir/dia/json`, só do
administrador). Pedido ao dono o de 09/01/2026 (o lançamento da Sicredi).

**Item 3 começado no mesmo dia (o dono: "precisa ser feito isso, sim"):**
"Conferir o saldo das contas com o OMIE", em Configurações (`conferencia_saldo.py`,
rotas `/painel/conferir/saldo` e `/saldo/json`, só do administrador). Por mês,
conta a conta: OMIE = saldo final − saldo anterior do extrato (`ListarExtrato`,
em `financas/extrato/`); painel = soma do pago/recebido com encargos, sem
retenção, naquela conta. **Formato da resposta do extrato NÃO confirmado** (a
documentação do OMIE é bloqueada daqui; a busca confirmou só que o método
existe): os saldos são achados pelo NOME do campo, e cada linha tem "⬇ cru"
para ajustar com a resposta real. Por ora é manual; vira automática na
madrugada depois de confirmado o formato. A busca também indicou que o
`ListarMovimentos` traz `departamentos` (cCodDepartamento, nDistrPercentual,
nDistrValor, nValorFixo) e `categorias` por movimento — a confirmar no arquivo
cru.

## Lançamentos de conta corrente ENTRAM no painel; "Atualizar um período" — 07/10/2026

O dono mostrou um lançamento de conta corrente na Sicredi LC (09/01/2026,
R$ 100.000,01, 50% CRECHESUAPE / 50% ESCPE18, com baixa, conciliação e
favorecido no OMIE) que não aparecia em tela nenhuma: *"tem algo errado"*. Eu
tinha sugerido que talvez fosse o mesmo dinheiro do título do Leonardo
(Bradesco 50302) e perguntado se ele QUERIA que o painel contasse esse tipo de
lançamento — ele cortou as duas: a 50302 não tem relação, e o painel tem de
contar. Anotado: **não oferecer como escolha o que é defeito.**

**Causa:** o painel lia esses movimentos (sem título) e os guardava à parte
(`movimentos_sem_titulo`, migração 012), fora de todo número, sem a
apropriação.

**Conserto:**
- Migração 021: `movimentos_sem_titulo.bruto` — o movimento inteiro como o OMIE
  mandou (departamentos, favorecido, número do lançamento). Código tolera a
  coluna ausente.
- `fato.gerar_linhas_lancamentos_cc`: cada lançamento vira linha realizada
  (Quitado) na data e conta dele, com categoria e favorecido, **rateada pela
  apropriação** (percentual ou valor; o centavo que sobra vai na última parte).
  Sem apropriação, "(não apropriado)". Marca "[lançamento de conta corrente]"
  na observação. Fora: previsão (`cliquidado = 'N'`) e o que repete perna
  bancária de título na mesma conta, dia e valor (para nunca contar em dobro).
- **"Atualizar um período"** (modo `periodo`): um dia ou até 3 meses — títulos
  alterados + pagamentos SÓ do período, numa transação, e refaz os números.

**NÃO VERIFICADO — o ponto que decide:** se o `ListarMovimentos` do OMIE manda
os `departamentos` desses lançamentos. Os nomes de campo foram escritos pelos
dois vocabulários do OMIE (`cCodDepartamento`/`nDistrPercentual` e
`cCodDep`/`nPerDep`/`nValDep`). Se depois de "Atualizar um período" em
09/01/2026 o lançamento aparecer como "(não apropriado)", o OMIE não manda por
essa consulta, e o próximo passo é ler pela API de lançamentos de conta corrente
(`ListarLancCC`). O `bruto` guardado mostra o que veio.

**Efeito nos números:** tudo que andou na conta sem título (tarifas, aportes
por transferência, o que a conciliação do Análise de SPs lança) passa a contar
no DRE, no fluxo e no resto, depois do próximo recálculo.

## O arquivo cru respondeu: a apropriação NÃO vem nos pagamentos — 07/10/2026

O dono mandou o arquivo cru de 09/01/2026 ("⬇ O que o OMIE mandou") e a
conferência do dia em planilha. O que mostraram, sem interpretação:

- **Os 193 movimentos do dia vêm só com "detalhes" e "resumo". Nenhum traz
  departamento nem categoria rateada** — nem título, nem lançamento de conta.
  A busca na internet dizia o contrário (seção anterior); o dado real decide.
  Logo, o item 2 do plano definitivo ("uma fonte só, o movimento financeiro")
  **não se sustenta sozinho para as obras**: o dinheiro vem dele, a obra não.
- O lançamento da Sicredi está lá: origem `EXTR` (lançamento de extrato),
  grupo `CONTA_CORRENTE_REC`, categoria 1.02.01, conta 11203364651, favorecido
  1304759743 (CNPJ 38.240.209/0001-03), 100.000,01, conciliado em 06/10/2026,
  número do movimento (`nCodMovCC`) **11309733447**, sem título.
- Os outros sem título do dia: 4 tarifas (`EXTP`, 2.05.04), 4 entradas `EXTR`
  1.02.99 e 4 pares de transferência entre contas (`TRAP`/`TRAR`, categorias
  0.01.02/0.01.01).
- Na planilha da conferência, a aba de diferenças veio vazia: para esse dia,
  o que o painel tinha batia com o OMIE nos títulos.

**O que foi feito:**
- Migração **022**: tabela `apropriacao_lancamentos_cc` — a resposta INTEIRA
  da consulta de cada lançamento de conta corrente no OMIE, uma linha por
  número. Não é apagada quando a janela de pagamentos é relida (para não
  perguntar de novo o que já foi respondido).
- `sync/apropriacao_cc.py`: a cada atualização (do dia, completa, releitura e
  período) pergunta ao OMIE (`financas/contacorrentelancamentos/`,
  `ConsultaLancCC` com `nCodLanc` = `nCodMovCC`) pelos lançamentos que ainda
  não têm resposta — do mais recente para o mais antigo, no máximo 600 por
  atualização (o período, todos os dele). Não pergunta por transferência
  entre contas. Três tentativas por lançamento. **Para sozinho se as cinco
  primeiras perguntas falharem**, e diz por quê na tela ("Concluída, com
  aviso"): é o sinal de que o número ou o método estão errados, e evita
  milhares de chamadas inúteis.
- O fato rateia o lançamento pela apropriação guardada. A lista de
  departamentos é procurada pelo nome (`departamentos`/`distribuicao`) em
  qualquer nível da resposta, com percentual ou valor.
- **Transferência entre contas da empresa vai para TRF** (origem TRAP/TRAR,
  tipo TRA ou categoria 0.01.x), mesmo que a categoria não esteja no plano de
  contas guardado. Antes disto, desde a publicação de `2769e76`, essas pernas
  entravam no fato com a análise que a categoria desse — se o plano de contas
  guardado não tinha 0.01.x, caíam na heurística. Somam zero entre as duas
  contas, mas aparecem como entrada e saída por conta.
- Em Configurações, "Baixar um lançamento de conta corrente do OMIE": digita o
  número e baixa a resposta crua (rota `/painel/conferir/lancamento-cc/json`,
  só do administrador).

**NÃO VERIFICADO, e é o que decide se funciona:** (1) o nome do método — se o
OMIE recusar `ConsultaLancCC` dizendo que o método não existe, tenta
`ConsultarLancCC` sozinho; (2) se o `nCodMovCC` do movimento é o mesmo número
do lançamento (`nCodLanc`). O teste é o dono baixar o 11309733447 pela tela
nova: se vier o lançamento com CRECHESUAPE e ESCPE18, está certo.

## "Parou de dar sinal" nos cadastros; ícone; mês em MM/AAAA — 07/10/2026

O dono rodou "Atualizar um período" às 15:37 e a tela disse que ela parou de
dar sinal no passo "atualizando o plano de contas e os cadastros".

**O que o código mostrou (sem o log do Render, a causa da parada não está
provada):** esse passo lia o plano de contas, os milhares de fornecedores e
clientes e as contas correntes SEM dar sinal de vida nenhum — só um aviso no
começo. Passou de 10 minutos calado, a tela e o vigia a dão por morta, e o
vigia dispara OUTRA atualização do mesmo tipo, possivelmente por cima da que
ainda rodava. Se o processo tinha mesmo morrido (reinício, memória), só o log
diz.

**Conserto:**
- Os cadastros dão sinal a cada página ("fornecedores e clientes: página 3
  de 20").
- Toda chamada ao OMIE dá sinal de vida, sem mudar o texto da tela —
  nenhum trecho que só conversa com o OMIE fica calado.
- **Calada não é morta:** antes de dar uma atualização por morta, o painel
  procura o processo dela na máquina (`executar_sync.processo_vivo`, lendo
  `/proc`). Se está de pé, ela segue "rodando" e o vigia não dispara outra.
  O lado ruim, aceito: um processo travado de verdade não é mais retomado
  sozinho — mas, com sinal a cada chamada ao OMIE, travar calado ficou
  difícil.

**Ícone:** o painel ganhou ícone próprio (fundo azul-escuro, três barras
subindo em azul e amarelo), na aba do navegador e no atalho do celular.

**Campos de mês e de período (`static/campos_data.js`, para toda tela do
painel):** o dono recusou as duas listas que fiz primeiro — quer *"clica,
abre, ou escrever 01/…"*, e reclamou que no calendário do navegador *"a gente
só visualiza um mês, não tem como colocar início e fim"*.
- Mês: campo "MM/AAAA" que aceita digitação (a barra entra sozinha) e, ao
  clicar, abre os 12 meses com o ano em cima (‹ 2026 ›).
- Período (todo par de datas "de"/"até": Analítico, Explorador, Extrato,
  "Atualizar um período"): dois campos "dd/mm/aaaa" que aceitam digitação e,
  ao clicar em qualquer um, abrem UM calendário de dois meses lado a lado —
  primeiro clique é o início, segundo é o fim, o meio fica pintado — com
  atalhos (Hoje, Este mês, Mês passado, Este ano, Limpar). No celular, um mês.
- O campo original fica escondido com o valor de sempre (AAAA-MM /
  AAAA-MM-DD): o servidor não mudou. Conferido num navegador de verdade:
  digitar, clicar, atalho, valor posto por script e envio do formulário.

## O aporte da Sicredi apareceu; "o resto deste ano" — 07/10/2026 (noite)

O dono confirmou: **o aporte de 09/01/2026 apareceu** depois de "Atualizar um
período" — ou seja, a consulta do lançamento de conta corrente no OMIE e o
número (`nCodMovCC` = `nCodLanc`) funcionaram. Pediu em seguida: *"como
resolver o resto agora? São dados apenas deste ano que preciso hoje."*

**O que impedia o resto do ano:** o lançamento de conta lido ANTES da migração
021 está guardado sem o movimento inteiro — sem o número dele, não há como
perguntar a obra. Só entra quando o pagamento daquele dia é relido. E as
atualizações comuns liam no máximo 600 apropriações por vez.

**Conserto:**
- "Reler os pagamentos" de UM ou DOIS anos lê, na mesma rodada, a apropriação
  de TODOS os lançamentos de conta daquele(s) ano(s), sem o teto de 600. Todos
  os anos continua com o teto (seriam milhares de consultas numa rodada).
- "Conferir o saldo das contas com o OMIE" ganhou **"Conferir o ano
  inteiro"** (o ano do mês escolhido, até hoje se for o corrente): uma
  consulta por conta. A conta que não bate no ano é aberta mês a mês.
  NÃO VERIFICADO: se o extrato do OMIE aceita um período de um ano numa
  consulta só; se recusar, a linha mostra o erro.

**Caminho combinado para 2026:** Reler os pagamentos só de 2026 → Conferir o
ano inteiro → abrir mês a mês só a conta que não bater.

## Aportes e dividendos: a régua dos dividendos, agrupar, nomes — 07/10/2026 (noite)

Com os aportes da Sicredi já aparecendo, o dono leu o bloco de aportes e achou
confuso — *"gera desconfiança na informação; talvez até esteja errado"*.

**Estava errado num ponto:** "O dinheiro da obra" mostrava dividendos de
R$ 120.002,00 e o "Resultado × dividendos", logo abaixo, R$ 1,00. O segundo
cortava o que é classificado como transferência, e os R$ 120 mil (24/07/2026,
pagos por lançamento de conta corrente) caíam nesse corte. Agora os dois
contam o dividendo pela mesma régua (sem cortar transferência), e o clique no
número abre os mesmos lançamentos.

**O que mudou na tela:**
- Os lançamentos de aporte e dividendo aparecem um por lançamento; o dividido
  entre obras mostra "▸ 2 obras" e abre as partes (mesmo agrupamento do
  Analítico). O Excel continua uma linha por obra.
- "O dinheiro da obra, com os sócios" virou **"O dinheiro da obra"**, e
  "Saldo com os sócios" virou **"Saldo da obra"**, com a explicação: é o que a
  obra gerou e ainda está nela NO PERÍODO DOS FILTROS — não é o saldo do banco
  (o banco começa com o saldo de antes, guarda dinheiro de mais de uma obra e
  não enxerga transferência entre contas). Para comparar com o banco, a
  conferência de saldo.
- O aviso de "distribuído a mais do que o resultado" agora distingue o caso
  em que o resultado do conjunto é negativo (obras com prejuízo no período
  puxando o total) — que era o caso dele: ESCALFREDAO e ESCPLANALTO só com
  despesas no filtro.
- "Não achou um aporte ou dividendo?" saiu do DRE e foi para Configurações
  (*"não é para estar na apresentação"*).

## Pagamento dividido: sempre agrupado, sem o selo de "partes" — 08/10/2026

O dono, sobre o selo "2 partes · no extrato R$ X": *"fica esquisito (…)
ninguém que opere esse painel vai entender"*; e *"no extrato tá aparecendo
mesmo em coisa não paga — se não tá pago, não pode tá no extrato"*.

- Analítico e Calendário abrem SEMPRE agrupados: o pagamento dividido entre
  obras é uma linha com "▸ N obras", que abre as partes. A caixa "Agrupar
  como no extrato" saiu das duas telas.
- O selo "N partes · no extrato R$ X" saiu. O único aviso que ficou é quando
  o filtro esconde alguma das obras do pagamento: "+1 obra fora do filtro"
  (passando o mouse, o valor inteiro) — sem ele, o valor da linha pareceria o
  pagamento inteiro.

## O PDF de duas páginas; as contas da obra na barra — 08/10/2026

**"O relatório PDF tá saindo só as duas primeiras páginas, e o gráfico da
primeira não" — e o Excel também.** Reproduzido aqui com o administrador: o
completo sai inteiro (15 páginas, 14 abas). O que sai com duas páginas e sem
gráfico é o PDF do DRE — que é o que o botão "(tudo)" baixava para quem entra
por USUÁRIO (o completo era só da senha geral, desde 22/09/2026), sem dizer
nada. A pergunta seguinte do dono ("preciso marcar as contas na
configuração?") confirma que ele estava num acesso de usuário.
- Quem tem TODAS as telas que o completo junta (DRE, Analítico, Receita,
  Fluxo, Resultado por obra) agora baixa o completo, com o gráfico — cada
  pedaço preso às obras dele, como nas telas (`auth.TELAS_DO_COMPLETO`).
- O botão diz o que baixa: "(tudo)" ou "do DRE".

**Contas na barra lateral:** o dono não quer marcar conta por conta. A lista
de contas passa a mostrar as contas por onde andou dinheiro da obra/projeto
escolhido na barra (`consultas.contas_do_recorte`, lembrado até a próxima
carga); sem obra escolhida, o administrador vê todas. Para o usuário sem
conta marcada, as contas das obras dele. Conta marcada no cadastro continua
sendo LIMITE (só ela) — isso não mudou.

## Título com duas categorias (empréstimo: principal + juros) — 09/10/2026

O dono: títulos de empréstimo divididos no OMIE entre duas categorias — a
devolução do principal (fluxo) e os juros (DRE) — "não estão aparecendo nada,
nem a porção de juros nem a do principal".

**O que o código mostrou:** o espelho guardava UMA categoria por título; com
mais de uma, `_categoria_principal` ficava com a de maior valor e o título
INTEIRO ia para ela. Os juros nunca chegavam ao DRE. Se a categoria de maior
valor (o principal) estiver marcada como transferência no OMIE, o título todo
caía em TRF — fora das telas com o filtro padrão "sem transferências", o que
explicaria "nada aparece". NÃO verificado com o título real (falta o número).

**Conserto:**
- Migração **023**: `titulo_categorias` — a lista de categorias do título
  quando são duas ou mais, com percentual e valor, gravada a cada leitura do
  título (apaga e regrava; quem volta a ter uma categoria só, some dela).
- O fato divide o título entre as categorias na proporção do OMIE
  (percentual; sem ele, valor), cada parte com a análise dela (DRE, fluxo,
  TRF) e o tipo de aporte dela. Rateio por obra × categoria se combinam.
- Modo novo **"Reler todos os títulos"**: a categoria dividida só chega
  quando o título é relido, e a atualização do dia relê só o que mudou.
  Página a página, anotando em `config` (`releitura_titulos_pagina`); um corte
  retoma de uma página antes. Não mexe na marca da atualização do dia.

## Percentual por grupo, a categoria afinando — 05/11/2026

O dono, em Parâmetros › Regras de rateio: *"eu queria que tivesse os grupos, e
ao lado eu já pudesse definir o percentual. Se expandir o grupo, aí eu afino a
categoria (…) não um a um, senão complica muito."*

**Isso já existia** — é a montagem do cenário (`/painel/prestacao/montagem`,
22/09/2026): grupo com percentual, categoria em branco segue o grupo, e dá até
para descer ao lançamento. O que atrapalhava era a operação: cada linha tinha o
seu "ok", e abrir um grupo recarregava a página (perdendo o que tinha sido
digitado e não salvo).

- A árvore inteira virou **um formulário só**, com "Salvar percentuais" em
  cima e embaixo; só o que mudou é gravado (`cenarios.marcar_pesos_da_arvore`).
  Campo apagado desmarca (vazio ≠ zero, como antes).
- O grupo **abre ali mesmo**, sem recarregar; a categoria em branco mostra o
  que vai herdar ("segue o grupo (50%)"), já com o que acabou de ser digitado.
- O que foi alterado e não salvo fica amarelo, a barra conta quantos, e sair
  da página avisa.
- Em Parâmetros › Regras, um aviso leva à montagem.

**Decisão que continua com o dono:** a Prestação de Contas antiga roda pelas
REGRAS; o cenário tem o resultado próprio. Aposentar as regras é dele, depois
de conferir que o cenário bate.

## Percentual que muda com o tempo — 09/11/2026

O dono: *"o rateio vai variar no tempo (…) 50-50 em 2021, 60-40 em 2022. Não
em todas as contas, não em todos os grupos (…) para não estender demais as
possibilidades, e fácil de executar."*

- Migração **024** (`cenario_peso_periodo`): numa conta da matriz (grupo,
  categoria ou lançamento) do CENÁRIO, linhas "a partir de AAAA-MM, X%". Cada
  uma vale até começar a seguinte — sem data de fim, para não haver buraco
  nem sobreposição. Antes do primeiro período vale o percentual fixo da
  linha; sem ele, o nível de cima. Lido como "% da conta que entra no
  rateio" (o resto fica de fora), que é o que o percentual da montagem já é.
- `prestacao.peso_da_conta` recebe o mês; `calcular_rateio_do_cenario` e a
  árvore da montagem (Entra / Fica de fora) passam a contar mês a mês.
- Tela: "📅 por período" em cada grupo e categoria abre a lista ali mesmo;
  salva junto com os percentuais ("Salvar percentuais"). A linha mostra o
  resumo ("50% desde 01/2021 · 60% desde 01/2022") e "varia" em "Divide hoje".
- Duplicar o cenário leva os períodos; a planilha do cenário lista os
  períodos nos parâmetros.
- Só no cenário. As REGRAS antigas (Parâmetros) já tinham vigência por regra.

**Os dois lados e quem recebe (mesmo dia, antes de publicar).** O dono
corrigiu o entendimento: o custo da matriz vai para DOIS lados — o projeto
principal (BWS CE) e os demais projetos — e *"num determinado período, 40%
ficou para a BWS CE, os demais 60% para os outros projetos que recebem. Nada
fica sem dono. Alguns projetos não entram, outros entram até determinada data.
Não existe terceiro grupo."*
- Na mesma migração 024 (ainda não aplicada em produção quando foi ampliada):
  `cenario_peso_periodo.pct_principal` (a parte do principal no período; em
  branco = sem separar, todas as obras pela régua) e `cenario_projeto`
  (o principal, e por projeto: não recebe / recebe só de-até).
- O cálculo (`calcular_rateio_do_cenario`, `lado_de` e `recebe`): o bolo do
  mês se separa em "livre", "principal" e "demais"; cada parte se divide pela
  régua só entre as obras daquele lado que RECEBEM no mês. Lado sem ninguém
  recebendo passa a parte para o outro (decisão do dono: nada sem dono). Só
  vira sobra se ninguém, dos dois lados, receber no mês.
- Principal padrão: o `projeto_matriz` da configuração da prestação.
- "Não recebe" ≠ "fora da análise": o projeto continua no resultado e nas
  quotas; só não recebe a estrutura.
- Tela: quadro "Quem recebe o custo da matriz" na montagem; na linha do
  período, "entra X% · para o BWS CE Y%".
- Logo depois, o dono: *"os projetos que não receberam nenhum percentual não
  precisam aparecer, porque realmente não interessa"*. Projeto "não recebe"
  passou a sair da prestação do cenário como "fora da análise" (sem
  estrutura, sem juros, fora das quotas). O que "recebe só no período"
  continua no resultado.

## Categorias dos juros: uma lista para marcar — 09/11/2026

O dono: *"quanto à categoria, coloca dentro dos parâmetros para eu definir
quais seriam"*. O campo existia (Parâmetros › Geral), mas era texto com os
nomes exatos separados por ponto-e-vírgula. Virou uma lista das categorias de
despesa da base para marcar, com busca; as que têm cara de juro (juros, IOF,
empréstimo, financeira, banco, tarifa) vêm primeiro, e as marcadas no topo.
Grava no mesmo formato ("a; b; c") que o cálculo já lia — nada mudou na conta.
Sobre "mês em que ninguém estava no vermelho": o dono observou que, se há
empréstimo, alguma obra estava no vermelho; a opção ficou como está.

## Revisão da conta do cenário contra o que o dono pediu — 10/11/2026

Pedido do dono: revisar o desenho e a conta (05 a 09/11), **sem mexer em
código**. Nada foi alterado; o que segue é o que a revisão achou, conferido
rodando `prestacao.py` com números pequenos. O que foi feito com cada um
está logo abaixo, em "O que o dono decidiu".

Dá número errado (confirmado na conta):

1. **Lançamento marcado um a um é descontado duas vezes** quando a mesma
   categoria, no mesmo mês, existe nos dois departamentos administrativos
   (matriz e filial). `calcular_rateio_do_cenario` guarda o desconto por
   (mês, grupo, categoria), mas `despesa_administrativa` devolve uma linha por
   departamento — e o desconto sai de cada uma. Ex.: 1.000 + 300, lançamento de
   400 marcado com 100% → rateia 900 em vez de 1.300. A árvore da montagem
   soma certo, então tela e conta divergem.
2. **Afinar a categoria faz ela perder os dois lados.** A parte do principal
   só vem do período que deu o percentual (`peso_e_divisao`). Categoria com
   percentual fixo, ou com período próprio sem a parte do principal, ou
   lançamento marcado, dentro de um grupo "40% BWS CE", vira "sem separar" —
   em branco ali não quer dizer "segue o grupo", ao contrário do percentual.
3. **O que "fica de fora" não vai para ninguém** — nem para sobra. Com
   "entra" abaixo de 100% (ou percentual padrão do cenário abaixo de 100), o
   resto some do resultado. O dono disse "nada fica sem dono".
4. **Lado sem obra na régua no mês entrega a parte ao outro lado**, sem
   aviso (ex.: nenhuma obra do BWS CE com mão de obra naquele mês → 100% para
   os demais). Foi lido de "nada fica sem dono"; ele não pediu isso com essas
   palavras. Com régua de faturamento e janela de 1 mês acontece mais.

Decisão dele, não defeito:

5. Projeto "não recebe" sai também da régua dos **juros** — o buraco dele não
   conta e as outras obras pagam.
6. Obra encerrada no prejuízo fica no vermelho para sempre e segue levando
   juro todo mês. "(não apropriado)" entra como obra: recebe estrutura e juro.
7. Aporte não abate o buraco da obra (pendência de 21/09, ainda sem resposta).

Menores: participações que não somam 100% não têm aviso; "(nenhum)" no
projeto principal volta para o `projeto_matriz`; sem principal nenhum, a parte
separada some sem virar sobra; a memória mês a mês não mostra quanto foi para
cada lado; sem a migração 024 aplicada, os períodos digitados não são gravados
e a tela não avisa.

### O que o dono decidiu, e o que foi feito — 10/11/2026 (mesmo dia)

> *"O que fica de fora some. Tem que somar 100%, né? Se não somou, tem que ser
> criticado para ajustar. Todo mês vai ter mão de obra, então não se preocupe
> em relação ao 4. O projeto que terminou com prejuízo, acho que ele tem que
> encerrar. A gente tem que fazer um ponto de corte. Terminou de gastar com
> mão de obra, terminou de receber juros. E é muito importante esse batimento
> (…) o próprio sistema fazer esse somatório e identificar que bate com o valor
> global (…) e a gente, com o relatório, poder fazer a checagem manual também."*

- **Itens 1 e 2 consertados** (`calcular_rateio_do_cenario` soma a conta
  antes de tirar o lançamento marcado; em `peso_e_divisao` a parte do
  principal em branco segue o nível de cima). Sem projeto principal, a parte
  separada volta para a régua comum em vez de sumir.
- **Item 3 — critica, não bloqueia.** A conta passa a guardar o que ficou de
  fora (por mês e por conta). A montagem avisa em vermelho quando há valor de
  fora; o batimento do resultado diz "não fecha" enquanto houver. Não foi
  proibido salvar abaixo de 100%: *interpretação minha* de "criticado para
  ajustar" — se ele quiser impedir, é trocar o aviso por recusa.
- **Item 4 — fica como está**, por decisão dele.
- **Item 6 — ponto de corte dos juros** (`corte_dos_juros`): a obra deixa de
  receber juro depois do último mês com custo de pessoal. Obra que nunca teve
  pessoal usa o último mês com movimento de caixa (*escolha minha*, para ela
  não ficar isenta para sempre). Vale no cenário **e na Prestação antiga** —
  os números de juros por obra das duas telas mudam. Juro de mês em que
  ninguém mais conta vira "sem dono", visível.
- **Batimento** (`prestacao.batimento`): custo global da matriz = estrutura
  para o principal + para os demais + juros nas obras + sem dono + ficou de
  fora, mês a mês, com tolerância de R$ 1,00 por mês (centavos da divisão).
  Quadro novo na tela de resultado do cenário, e duas abas na planilha
  ("Batimento" e "Ficou de fora"). Critica também participações que não somam
  100%. O "custo global" sai da mesma leitura da conta (departamentos
  administrativos, análise DRE) — a conferência de fora é comparar esse número
  com o DRE filtrado pelos dois departamentos.
- Itens 5 e 7: respondidos logo depois — ver a seção seguinte.
- Sem migração. **Não verificado:** a tela com a base real — só testes.

### O caixa é de cada lado, e aporte abate o buraco — 10/11/2026 (mesmo dia)

A resposta do dono aos itens 5 e 7:

> *"O caixa gerado em BWSCE dá suporte a obras que ainda não receberam de um
> lado. E do outro lado, todos os demais projetos se ajudam, ou seja, o caixa
> gerado pelas obras serve para cobrir o buraco de obra que ainda não recebeu,
> e aporte abate buraco sim."*

Como foi lido, e feito (`alocar_juros_por_deficit`, parâmetro `lado_de`):

- **O que demanda dinheiro emprestado é o buraco LÍQUIDO de cada lado** — a
  soma do caixa acumulado de todas as obras do lado, as que sobram cobrindo as
  que faltam. O juro do mês se reparte entre os dois lados pela falta líquida
  de cada um; dentro do lado, entre as obras no vermelho, pelo buraco de cada
  uma. **Lado que se cobre sozinho não paga juro**, mesmo com obra no
  vermelho dentro dele. Se os dois se cobrem, o juro do mês fica "sem dono".
- **Aporte abate:** o aporte líquido da obra (entrou menos devolveu, pela
  MESMA regra do bloco de aportes do DRE — `consultas.aporte_mensal_por_obra`)
  soma no caixa dela. O gráfico da vida da obra passa a mostrar o caixa já
  com o aporte.
- **Projeto que "não recebe" volta a contar nos juros:** continua fora do
  resultado e das quotas, mas o caixa das obras dele entra na conta do lado
  (ajuda quando sobra, pesa quando falta). Se uma obra dele estiver no
  vermelho, o juro que cabe a ela aparece na lista de juros por obra e numa
  nota do batimento — não some. "Fora da análise" continua fora de tudo.
- A memória mês a mês dos juros (planilha) ganhou a falta de caixa de cada
  lado. Vale também na Prestação antiga (matriz × filial são os dois lados).

*Escolhas minhas, a confirmar:* (a) **dividendo pago não reduz o caixa da
obra** — só aporte e devolução de aporte entram; obra que lucrou e distribuiu
continua aparecendo como "sobrando" e cobrindo as outras; (b) a sobra de obra
já encerrada continua ajudando o lado, o buraco dela não conta (ponto de
corte); (c) obra sem projeto e "(não apropriado)" ficam no lado dos demais.

**Não coberto por teste:** o caminho do projeto "não recebe" dentro dos juros
(a base de teste tem um projeto só). **Não verificado:** nada disto com a base
real — é provável que o total de juros "sem dono" suba, e é o primeiro número
a olhar no batimento.

### As três escolhas, respondidas pelo dono — 10/11/2026 (noite)

> *"O dividendo pago diminui caixa. E a obra encerrada, a sobra continua
> ajudando. (…) Não apropriado não fica em canto nenhum. Não apropriado eu
> tenho que analisar e apropriar. E obra sem projeto não é para ter (…) todos
> é para ter projeto."*

- **Dividendo pago diminui o caixa da obra** na régua dos juros (só o que
  SAI, critério do quadro de dividendos) — em `aporte_mensal_por_obra`.
- **Sobra de obra encerrada continua ajudando o lado** — já era assim.
- **"(não apropriado)" e obra sem projeto não ficam em lado nenhum** (só no
  cenário): aparecem no resultado para serem vistas e corrigidas, mas não
  recebem estrutura nem juros, não pesam na régua e o caixa delas não entra em
  lado nenhum. O aviso da tela de resultado diz isso. O dono vai conferir se
  existe obra sem projeto — "não é para ter".

**Estado:** tudo no ramo `claude/exciting-wright-0zlwmj`, **não publicado**;
sem migração. Falta o dono conferir o batimento com a base real e dizer "pode".

## Transferência entre contas saiu do "(não apropriado)"; o ramo do outro chat — 10/11/2026

**O ramo do outro chat.** A revisão da prestação (seção "Revisão da conta do
cenário…", 10/11) foi feita num chat paralelo, no ramo
`claude/exciting-wright-0zlwmj`, e NÃO tinha sido publicada nem trazida para
este. O dono pediu para resgatar: o ramo foi juntado aqui, sem conflito, com
todos os testes do painel passando. Ao começar uma sessão nesta área, conferir
se há ramo de outro chat com trabalho do painel por publicar.

**As transferências no "(não apropriado)".** O dono, no Explorador: *"muita
coisa que é saída de transferência e entrada de transferência (…) não é uma
simples transferência? Como é que isso vai estar apropriado? Antes isso nunca
tinha acontecido."* Causa: desde 07/10/2026 os lançamentos de conta corrente
entram no fato, e as transferências entre contas da empresa (TRAP/TRAR, tipo
TRA, categoria 0.01.x) entravam sem obra — logo como "(não apropriado)", a
lista do que alguém precisa apropriar. Agora levam o rótulo
`(transferência entre contas)`, sem projeto, e esse rótulo não aparece na
lista de obras da barra lateral. Continuam TRF (fora das telas no filtro
padrão). Vale depois do próximo recálculo ("Só refazer os números" basta).

## Reler os pagamentos de um ano, de alguns ou de todos — 07/10/2026

O dono, vendo a releitura retomada em "2025 (11 de 12 anos, 10 já feitos
antes)": *"deveria poder eu selecionar o ano ou fazer tudo"*. O botão virou
"Reler os pagamentos", com os anos para marcar (nenhum = todos). Por baixo, a
mesma marca da retomada: os anos não escolhidos entram como "já feitos"
(`espelho.preparar_releitura`). **Com uma releitura pela metade, a escolha não
a troca: ela é terminada primeiro** (o buraco não pode ficar para trás), e a
tela diz quais anos faltam. O andamento passou a dizer "2025: página 69 de 506
— depois dele, mais 1 ano(s)".

## ⚠️ INCIDENTE: a janela de pagamentos NÃO era atômica — 06/10/2026

**Eu (Claude) afirmei ao dono, mais de uma vez, que a leitura de pagamentos
"apaga e regrava na mesma transação: se cair no meio, nada se perde". Era
falso.** `_apagar_movimentos_janela` e `gravar_movimentos` davam `commit` cada
um: a janela era apagada e confirmada, e regravada página a página. A releitura
desde 2015, cortada na página 247 de 2716 (pela publicação que ele autorizou),
deixou o espelho SEM a maior parte dos pagamentos desde 2015. Os números das
telas não chegaram a ser refeitos com isso (o fato da 18:44 seguia de pé), mas
qualquer "Só refazer os números" — ou a atualização da madrugada — mostraria
título pago como em aberto. A lição é a de sempre: afirmar só o que foi lido
no código, não o que o comentário promete.

**Consertos:**
- `confirmar=False` nas duas funções quando são parte de uma janela; quem
  chama confirma no fim (atualização do dia, releitura, "Trazer este dia").
- **Releitura ano a ano** (`reler_pagamentos_por_ano`): cada ano é a sua
  janela, gravada e marcada junto (`config.releitura_pagamentos_anos`); a
  próxima tentativa pula os anos feitos. Pergunta do dono: *"não aproveita o
  que já tinha lido?"* — agora aproveita, por ano.
- **Trava** (`tarefas._releitura_pendente`): nenhuma atualização refaz os
  números com releitura incompleta — termina a releitura antes. Reconhece a
  campanha pela marca e, para a de 06/10 (de antes da marca), por uma "Reler
  todos os pagamentos" não concluída sem nenhuma concluída depois.

## "O que aconteceu nas atualizações" — a história de cada uma — 06/10/2026

O dono: *"essa tela de atualizar os dados era para ter mais informativo (…) o
que atualizou, até onde, onde interrompeu, quantas páginas, quantas linhas, o
que ficou pendente, qual foi a última tentativa (…) e qual ação eu preciso
fazer. Ninguém entende direito."* E: *"os cron jobs de madrugada nunca dão
problema; quando eu atualizo pela aplicação, é muito frequente dar."*

**Migração 020** (`execucao_passos`): um registro por passo de cada
atualização — quando começou, último sinal, último andamento ("página 37 de
420"). Gravado pelo mesmo carimbo que mantém a execução viva; a MUDANÇA de passo
vai na hora (o intervalo de 10 s não engole passo curto). Sem chave estrangeira
de propósito (os testes fazem TRUNCATE em `execucoes`). O código tolera a
tabela ausente.

**Os passos têm nome** (`andamento.py`, os mesmos textos que a atualização
grava): títulos a pagar, títulos a receber, pagamentos, plano de contas e
cadastros, planilha de projetos, títulos excluídos (só a completa), recálculo.

**O quadro novo em Configurações:** "Agora" (a última, onde parou, o que fazer),
"Cada tipo de atualização" (última que terminou bem × última tentativa — p.ex.
"Reler todos os pagamentos: nunca terminou") e as últimas 15, cada uma abrindo
os passos com ✔ feito / ✖ parou aqui / ○ não chegou, e a ação. O quadro do
"Atualizando…" mostra a sequência ao vivo.

**Madrugada × botão — explicação, não prova:** em 06/10/2026 a `main` recebeu
12 mudanças entre 0h e 19h (todas as áreas); cada uma reinicia o serviço e corta
a atualização em curso. De madrugada ninguém publica. Somava-se o alarme falso
das leituras longas sem sinal (já consertado).

## A releitura "interrompida" que talvez estivesse viva; o vigia; o PDF do DRE — 06/10/2026

**O alarme.** O dono disparou "Reler todos os pagamentos" às 19:05 e a tela
disse "interrompida, parou de dar sinal há 14,6 min, na etapa baixando o que
mudou no OMIE". **Causa provável (não confirmada):** a atualização do dia não
dava sinal de vida DURANTE a leitura dos títulos e dos pagamentos — só ao
mudar de etapa. A releitura inteira passa de 10 minutos nessa leitura, e a
tela dá por morta a execução sem sinal há 10 min. A publicação daquela tarde
não foi: o botão só existia na versão nova, já no ar às 19:05.

**Consertos:** sinal de vida a cada página na leitura de títulos e
pagamentos, na varredura de excluídos e no recálculo dos números (que também
não dava); o aviso diz QUAL atualização era (`tarefas.ROTULOS`); e um **vigia**
(thread no serviço, só sob o gunicorn, de 5 em 5 min) retoma sozinho a
execução sem sinal, com o mesmo modo, `disparo = 'retomada'`, **no máximo duas
vezes seguidas** — a terceira morte para de insistir (`RETOMADAS_SEGUIDAS`).
Seguro porque toda etapa grava numa transação só.

**PDF do relatório completo (DRE):** o gráfico do comprometido ia até 2031
(títulos com vencimento longe). Agora vai **no máximo 12 meses à frente** —
no PDF e no gráfico da tela, que é o mesmo (`ate_um_ano_a_frente`). As contas
e tabelas não mudam. E o relatório completo (PDF e Excel) ganhou as seis abas
de **aportes e dividendos**.

## "Reler todos os pagamentos" — baixa de mais de 6 meses — 06/10/2026

O dono fez muitos lançamentos e ajustes de aportes, rodou a completa (terminou
17:10, levou 53 min) e eles não apareciam no Extrato. Expliquei as três causas
possíveis (lançou depois que a completa começou a ler; lançamento direto na
conta, sem título; baixa com data antiga). Ele: *"tem coisa de mais de 6
meses, como resolve?"*

**Por quê:** os títulos vêm pela data de ALTERAÇÃO (pegam tudo), mas os
pagamentos vêm por janela de DATA DE PAGAMENTO — 30 dias na do dia, 180 na
completa. Baixa lançada hoje com data de 2025 nunca entrava; o título ficava
"em aberto" no painel.

**O que entrou:** modo **"Reler todos os pagamentos"** em Configurações. É a
mesma atualização, com a janela desde 01/01/2015
(`espelho.PRIMEIRO_DIA_DOS_PAGAMENTOS`): apaga e regrava os pagamentos NA MESMA
TRANSAÇÃO — se cair no meio, nada se perde. Sem a varredura de excluídos.
Para um dia só, o "Conferir/Trazer este dia" do Calendário continua valendo.

**Não medido:** quanto tempo leva na base real (a completa relê 6 meses em
~53 min; a releitura inteira deve levar mais). Rodar fora do horário de uso.

## "Não achou um aporte ou dividendo?" — conferência por obra — 06/10/2026

O dono, olhando outro projeto depois do Mercado Barbalha: *"embora esteja
lançado no OMIE, os aportes de uma obra desse projeto não estão aparecendo (…)
o que pode estar acontecendo e o que posso fazer para identificar?"* — e o
mesmo com dividendos pagos.

**Não sei qual é o caso dele** (não alcanço a produção). Por isso, em vez de
apostar numa causa, o bloco de aportes do DRE ganhou uma conferência: escolhe
a obra (ou digita o Nº no OMIE) e cada lançamento com cara de aporte ou
dividendo aparece com o veredito, **na mesma ordem em que o bloco corta**:
1. categoria do lado PROVEDOR (2.08.97 / 1.02.95) — espelho, fica fora;
2. categoria não reconhecida como aporte/dividendo;
3. não quitado (o bloco só mostra caixa);
4. sentido errado (aporte saindo, devolução entrando, dividendo entrando);
5. entra — mas sem obra, ou escondido pelo filtro de ano, de projeto (com o
   caso da OBRA SEM PROJETO apontado) ou de obra da barra lateral.

Ignora os filtros da tela de propósito, mas diz quando um deles é o culpado.
Lançamento que nem aparece = não chegou ao painel ou está em outra obra (a
busca pelo número acha em qualquer obra e categoria). Quem está preso a obras
só confere as dele.

**Suspeita principal, não confirmada:** as 24 obras sem projeto (corrigíveis
desde 05/10 em Parâmetros › Projeto das obras) somem do bloco quando a tela é
filtrada por projeto.

## Um pagamento, várias obras: agrupar como no extrato — 06/10/2026

O dono: *"o mesmo título, dividido para duas obras — visualmente a gente
enxerga dois lançamentos, mas na conta corrente eles somam o valor. Seria
interessante ver de forma consolidada e expandido."*

**A chave:** título + dia + conta é UM débito no banco (em aberto: título +
vencimento + conta prevista). O `fato` tem uma linha por título × obra × baixa.

**Onde entrou:**
- **Calendário, detalhe do dia:** "Agrupar como no extrato" (ligado por padrão,
  lembrado no navegador). O pagamento dividido vira uma linha com "▸ N obras",
  que abre as partes. Desligado, cada linha mostra o selo "N partes · no
  extrato R$ X".
- **Despesas Analítico:** caixa "Agrupar como no extrato". Agrupado, a
  **página passa a ser de pagamentos** (um débito nunca fica partido entre duas
  páginas) e a ordenação vale para o pagamento inteiro. Aberto, a linha
  filtrada numa obra diz "2 partes, 1 fora do filtro · no extrato R$ X".

**Decisões:** o "no extrato" vem da base INTEIRA, não do filtro — é o número
que se compara com o banco. **Exceção: quem está preso a obras** só conta as
partes que já vê (somar a da obra de outro revelaria quanto foi para ela). A
linha de imposto retido não entra (nunca passa pela conta). Planilha e PDF
continuam uma linha por obra.

## Projeto das obras em Parâmetros — 05/10/2026

O dono, diante do aviso "Obras sem projeto no OMIE: AREACA · ARESOBRAL · …
(24 obras)": *"quero poder corrigir isso dentro de parâmetros e regras"*.

**O aviso estava errado sobre a origem.** O projeto de cada obra NÃO vem do
cadastro do OMIE: vem da planilha "C. Diários" (AJ = código da obra no OMIE,
AK = projeto), lida a cada atualização (`sync/projetos.py`). O texto mandava
corrigir no OMIE, onde mexer não muda nada. Corrigido nas duas telas
(prestação e resultado do cenário).

**O que entrou:** aba **Parâmetros › Projeto das obras**. Lista as obras sem
projeto, com um campo para escolher um projeto existente ou digitar um novo, e
a lista do que foi dado ali (trocar, tirar, e o que a planilha diz ao lado).

**Decisões, com o motivo:**
- **A tela vale por cima da planilha.** É decisão tomada por alguém olhando o
  painel; se a planilha disser outra coisa, a tela mostra as duas.
- **Guardado na `config` (chave `projeto_da_obra`, JSON {código: projeto}),
  não na `depto_projeto`.** Assim não se mistura com o que a planilha disse, e
  a leitura da planilha nunca apaga a escolha. **Sem migração** — nada de
  botão para apertar ao publicar.
- **Por código da obra no OMIE, não pelo nome.** O nome muda (há obra com dois
  nomes no rateio); o código não.
- **Vale na hora:** grava e já troca o projeto no `fato` e no
  `fato_recebimentos` em todos os nomes daquele código, e esquece as listas
  guardadas em memória. Sem isso a correção só apareceria no dia seguinte. A
  carga seguinte chega ao mesmo resultado (`fato.carregar_catalogos`).
- **Tirar** devolve a obra ao projeto da planilha (ou a nenhum).

**Brecha fechada junto:** `prestacao_parametros` e `prestacao_cenarios` não
estavam na lista do administrador nem nas abas — quem tinha acesso a uma obra
abria e GRAVAVA sócios, participações e regras da empresa inteira. Com o
projeto das obras ficaria pior (mudar o projeto muda quem enxerga a obra pelo
acesso por projeto). Agora respondem 404 para quem está preso; há teste.

**Não verificado com dado real:** a lista vem do rateio inteiro agrupado por
obra — rápida no banco de teste; na produção, conferir se a aba abre ligeiro.

## O PDF espremia os números — 01/10/2026

**Publicado em 01/10/2026** (`a374570`), junto com dois consertos da suíte
que derrubavam o GitHub Actions também na `main` (driver do banco no
`conftest.py` — ver `CONTEXTO.md` §9 — e o arquivo real da folha do Análise de
SPs). Pendente: o dono gerar um PDF com dado real e dizer se algo ainda aperta.

O dono: *"na parte mais analítica fica muito imprensado e não aparece; em
coluna de valor sai só o R$ e não sai o número."* Reproduzido: o Despesas
Analítico tem 23 colunas, e o PDF repartia a folha deitada entre todas, pela
contagem de letras. A coluna de valor ficava com ~11 mm e o corte escrevia
"-R$ 3." no lugar de "-R$ 3.000,00"; a data saía "01/0."; os títulos das
colunas invadiam o vizinho.

**Conserto (vale para todo PDF do painel, `pdf.py`)**:
- **Dinheiro, data e número nunca são cortados.** A coluna ganha a largura
  do maior valor dela, MEDIDA na fonte do PDF (`get_string_width`), e se por
  algum motivo não couber a letra diminui só naquela célula.
- **O texto divide o que sobra**, com um mínimo de 21 mm, e é cortado medindo
  — não estimando por letra.
- **Não cabendo, saem colunas de detalhe** numa ordem fixa
  (`ORDEM_DE_SAIDA`: CNPJ, observação, pedido, medição, situação do
  vencimento, projeto, …) e só no fim a letra desce (6,5 → 6 → 5,5). Uma nota
  no topo da seção diz o que ficou de fora; a planilha continua com tudo.
- **O título da coluna quebra em até duas linhas** em vez de invadir.
- **O nº do título no OMIE sai sem ponto de milhar**, como se digita lá.

No Analítico com valores na casa do milhão, saem do PDF: CNPJ, observação,
pedido, medição, situação do vencimento e projeto. Teste com 60 linhas
pesadas confere que nenhum valor nem data sai cortado.

## Dividendos: clicar no valor e ver os lançamentos — 24/09/2026

O dono: *"não tem nenhum canto que eu clique e me sejam listados os
dividendos. Não sei qual é o título, a data, nada — só tem um valor."*

Todo valor de dividendo do bloco de Aportes e Dividendos do DRE virou botão:
o distribuído e o "entrou com nome de dividendo" de cada sócio; a coluna de
dividendos de cada obra e o total em "O dinheiro da obra, com os sócios"; e o
número e a coluna por obra do "Resultado × dividendos". A janela lista data,
sócio (com CNPJ), obra, categoria (e a análise, quando não é DRE), documento
com link do Pipefy e observação, conta, nº no OMIE e valor.

O sócio é filtrado pelo documento (`_SOCIO_ID`), não pelo nome — o mesmo
agrupamento do quadro, então a lista fecha com o número. O "Resultado ×
dividendos" corta transferência e os outros quadros não; o clique leva o corte
do quadro de onde veio (`com_trf`). Teste com banco: cada janela soma o que o
quadro mostra. (`lancamentos_de_dividendo`, rota `painel.dre_dividendos`.)

## Calendário: as cores do dono — 24/09/2026

*"Verde para recebimento, azul para pago, vermelho para vencido e laranja a
vencer."* Vale na grade, nos números do alto, na janela do dia e nas
legendas. O dia com conta vencida ganha borda vermelha (era laranja). O
número único "A pagar no mês" virou dois: **Vencido no mês** (vermelho) e **A
vencer no mês** (laranja, de hoje em diante), cada um com a contagem de
títulos. As cores são só desta tela: no resto do painel vermelho continua
sendo "valor negativo" e verde "positivo".

## DRE: despesas e retenções num clique; Calendário: setas de dia — 23/09/2026

O dono: *"fazer isso [a janela das medições] para as despesas também, clicar
e abrir uma janelinha com as despesas; no resultado não tem o que pôr link;
e nas retenções, o detalhamento de cada tributo"*. E no Calendário: *"quando
abrir um dia, um botão para ir ao próximo dia, ou ao anterior"*.

- **DRE, despesas**: os três números de cada grupo de despesa, e do "= Total
  Custos/Despesas", abrem a janela com os lançamentos (a mesma consulta do
  Despesas Analítico, com os filtros da tela, os 300 maiores), totais de
  pago, a pagar, juros/multa, e o botão para o Analítico já filtrado no
  grupo. "Juros e Multas Pagos" e "= RESULTADO" não abrem: não têm lista
  própria. Teste com banco: o principal da janela fecha com a linha do grupo.
- **DRE, retenções**: os números de "(−) Retenções na fonte" abrem a janela
  título a título, aberta em **IR, ISS, INSS, PIS, COFINS e CSLL**, com o
  total de cada tributo no alto. O retido vem do fato (filtros, rateio); a
  abertura por tributo vem do cadastro do título no espelho do OMIE, e em
  título rateado cada tributo segue a proporção do que coube ao recorte.
  Título sem cadastro no espelho aparece como "sem detalhe".
  (`retencoes_por_tributo`, rota `painel.dre_retencoes`, tela DRE.)
- **Calendário**: setas ‹ › ao lado do dia na janela, e as setas do teclado,
  vão ao dia anterior/seguinte — um dia de calendário por vez, atravessando
  o mês se for o caso.

## Conferir um dia com o OMIE, na hora — 23/09/2026

O dono: *"era interessante uma forma de extrair a informação completa da base
e a do OMIE — consultando o OMIE e podendo confrontar os dados pra entender
onde há diferença."*

**Por dia, no Calendário** (só o dono): na janela do dia, "Conferir este dia
com o OMIE" lê no OMIE, naquele momento, todos os pagamentos e recebimentos
com aquela data (a mesma consulta da carga, `ListarMovimentos` por data de
pagamento, lida pela mesma função que grava o espelho) e compara perna a
perna — título, conta, valor, baixa consolidada ou bancária — com o espelho.
Mostra os títulos diferentes, cada um com o que o painel tem e o que o OMIE
tem agora; baixa a planilha com três abas (diferenças, o lado do painel
inteiro, o lado do OMIE inteiro); e oferece **"Trazer este dia do OMIE para o
painel"**, que apaga e regrava o dia no espelho (nada muda no OMIE) e dispara
"Só refazer os números".

**Por que por dia, e não a base inteira**: ler tudo do OMIE é a carga
inicial — horas. Um dia é uma ou duas páginas e cabe numa tela. Para
corrigir em massa, a atualização relê 30 dias (180 na completa).

A leitura do OMIE fica guardada 150 s: conferir e baixar a planilha seriam
duas chamadas iguais em segundos, e a OMIE recusa a repetida ("consumo
redundante"). Módulo `conferencia_omie.py`; rotas `painel.conferir_*` na
lista do administrador; download "conferencia" só do dono. Testes com banco e
com um OMIE de mentira.

**Despesas Analítico**: a tabela da tela ganhou as colunas **Conta de
pagamento** e **Nº no OMIE** (a planilha já as tinha) — pedido do dono para
"um confronto de informações".

## Calendário: filtro "DRE ou fluxo" — 23/09/2026

O dono: *"é importante poder visualizar os lançamentos de fluxo, e somente
os pagamentos e recebimentos — as contas de fluxo e de DRE. Tudo junto
atrapalha."* Filtro novo no alto do Calendário: **DRE e fluxo** (padrão),
**Só DRE** (entra no resultado) e **Só fluxo** (empréstimo, aporte,
dividendo, aplicação — e transferência quando a barra lateral a inclui).
Vale no mês, nos KPIs, no laranja do a pagar, na janela do dia (que marca o
lançamento de fluxo com um selo) e na planilha (coluna "DRE ou fluxo"), e
viaja nos botões de mês. Teste com banco: um empréstimo recebido no mesmo dia
de uma receita — DRE mais fluxo dá o total.

## A planilha de projetos passa a ser lida todo dia — 23/09/2026

O dono: *"os projetos são puxados da planilha C. Diários? Em qual momento?
Toda vez que o painel abre?"*

Não é ao abrir: o painel lê só o banco. O de-para obra → projeto vem da
aba "C. Diários" da planilha "Bases de Dados Pipefy" (colunas AJ e AK: o
código do departamento no OMIE e o projeto), gravado na tabela
`depto_projeto` — e **só era lido na primeira carga**. Obra nova no OMIE
chegava "(sem projeto)" até alguém rodar a carga inicial de novo. Com o
acesso por projeto isso ficaria pior: a obra nova ficaria fora do acesso de
quem tem o projeto.

Agora **toda atualização (a do dia e a completa) lê a planilha** antes de
refazer os números. É uma faixa de duas colunas, custa segundos. Se a
planilha falhar (credencial, planilha fora do ar), a atualização segue e a
tela de Configurações diz "ATENÇÃO: a planilha de projetos não foi lida".
"Só refazer os números" continua sem ler nada de fora.

## As medições por trás do número do DRE, num clique — 23/09/2026

O dono: *"num clique, visualizar a receita executada; num clique, a receita
em aberto — no modal, as medições. Não vai sobrecarregar?"*

Não: nada é lido ao abrir o DRE. Nas linhas **Receita Bruta** e **Receita
Líquida**, os três números (executado, em aberto, comprometido) viraram
botões; clicar busca, na hora, a mesma lista da Receita de Obra (um título
por linha, os 300 mais recentes, com os filtros da barra lateral) e abre a
janela: medição, cliente, obra, documento (link do Pipefy), data, recebido,
retido, a receber, bruto e situação, com os totais no alto e o botão "Ver
na Receita de Obra" com os mesmos filtros. Quem não tem a tela Receita de
Obra abre a janela (é parte do DRE), mas sem os links para lá. O endereço
novo é da tela DRE para a autorização, e passa pelo mesmo filtro de obra.

## A retenção do título em aberto aparecia como executada — 23/09/2026

O dono, nos KPIs do DRE: *"tem o executado e tem as retenções; no que está
em aberto não aparecem as retenções. No comprometido aparece só o que já
foi executado. Esses tributos estão lançados — você tem essa informação."*

Tinha. **A carga gravava a linha de retenção sempre como realizado**, mesmo
com o título ainda a receber. Efeito: retenção de medição não recebida
entrava em "Executado", "Em aberto" ficava sem retenção nenhuma, e
"Comprometido" parecia mostrar só as executadas.

**Agora a linha de retenção segue o estado do título**: quitado, realizado;
em aberto, em aberto — junto com o líquido do mesmo título. O bruto continua
líquido + retido, nas três leituras. Nas telas de receita (Receita de Obra,
medição, título, receita por obra), **"Retido"** passou a ser o
comprometido da linha (o já retido e o que ainda vai ser retido) e **"A
receber"** é só o líquido — o retido nunca vai entrar na conta.

**Para valer na base é preciso refazer os números**: a mudança está na
montagem do fato. Depois de publicar, Configurações › **"Só refazer os
números"** (não baixa nada do OMIE). Até lá as retenções continuam como
antes. O que muda nos números: parte do "Executado" da receita bruta
migra para "Em aberto"; o comprometido não muda; o resultado não muda.

## O filtro de conta sumia ao mudar de mês no Calendário — 23/09/2026

O dono: *"aplico um filtro de conta corrente, mudo o mês, ele perde o
filtro"*. Os botões de mês passam pelo mesmo `com_filtros` que as abas do
topo usam — e ele levava ano, projeto, obra e transferências, **mas não a
conta**, que entrou na barra lateral depois dele (21/09). Agora leva. Vale
para toda troca de tela: quem está numa conta no Extrato e vai ao Calendário
chega na mesma conta. Teste cobre o botão de mês e a aba do topo.

## Acesso por projeto, além de por obra — 23/09/2026 (migração 019)

O dono: *"tanto define por obra como por projeto, porque pode ser que eu
queira dar acesso ao projeto como um todo"*.

- **No cadastro de acesso** (Configurações › Acesso por pessoa) há agora
  "Projetos inteiros" ao lado de "Obras, uma a uma". Marcar um projeto libera
  **todas as obras dele, inclusive as que ainda vão entrar na base** — o
  projeto se abre em obras na hora de entrar, não na hora de marcar. Dá para
  combinar: o projeto BETA mais a obra avulsa X.
- **A tranca é a mesma**: toda tela continua lendo a lista de obras da pessoa
  (`_filtros_do_pedido`); o que mudou é que essa lista passou a ser as obras
  marcadas **mais** as obras dos projetos liberados, calculada a cada
  pedido. Sem obra nenhuma (marcada ou vinda de projeto), não entra — um
  projeto ainda sem obra na base não abre nada.
- **A barra lateral** de quem está preso passou a mostrar só os projetos
  dele (os liberados, ou os das obras dele). Antes listava todos os projetos
  da empresa para qualquer pessoa — o nome vazava.
- **Editar a pessoa não congela o projeto**: regravar o cadastro guarda as
  obras marcadas uma a uma, nunca as efetivas — senão a obra futura do
  projeto deixaria de entrar.
- **Custo**: a lista obra → projeto (uma varredura do fato) passou a ser
  lembrada até a próxima carga; sem isso, quem tem projeto pagaria essa
  varredura a cada clique.
- **Migração 019** cria `usuario_projetos`. Ao publicar, apertar "Aplicar
  atualizações do banco" no mesmo momento: o cadastro de acesso lê a tabela.

## O Calendário ganhou o terceiro número: a pagar, em laranja — 23/09/2026

O dono: *"gostaria de visualizar o que está a pagar de cada dia também, um
terceiro número, em outra cor — laranja. Se eu vejo laranja numa data que já
passou, venceu; num dia que não aconteceu ainda, é a vencer. E entra no
KPI."*

- **O número**: o título **a pagar em aberto**, no dia do **vencimento**
  (a coluna de vencimento; quando o OMIE não a trouxe, a data de sempre, que
  no título em aberto já é o vencimento). Só contas a pagar — o a receber em
  aberto não entra, e o caixa (verde e vermelho) não muda.
- **Dia passado com laranja = vencido**: o quadradinho ganha borda laranja e
  o texto diz "venc."; dia futuro diz "a pagar". O KPI "A pagar no mês" abre
  em vencido e a vencer, com a contagem de títulos.
- **Na janela do dia** os títulos em aberto aparecem em laranja, como
  "Vencido" ou "A pagar", e ficam **fora do líquido** — líquido é caixa.
- **"Mostrar"** ganhou "Só a pagar"; "Só pagamentos" e "Só recebimentos"
  escondem o laranja. A planilha do mês leva as duas colunas.
- Teste com banco: o título 3 do cenário (250, vence 30/06) aparece no dia
  30, vencido visto de julho, a vencer visto de junho; o a receber de
  setembro não entra.

## Dividendos: o critério, o negativo de Barbalha, e o dinheiro da obra com os sócios — 23/09/2026

O dono: *"como é que você está fazendo aquela distribuição de dividendos,
qual é o critério? Na obra Mercado Barbalha aparece uma distribuição de
dividendos NEGATIVA e eu nem compreendi. Só deve ser informado o que
efetivamente foi distribuído. E seria legal visualizar ali: positivo são
receitas e aportes; negativo, despesas, devolução de aportes e distribuição
de lucros."*

**O critério** (inalterado, agora escrito na tela): é dividendo todo
lançamento **pago ou recebido** cuja categoria tenha "dividendo" ou
"distribuição de lucro(s)" no nome — qualquer conta com esse nome, inclusive
as marcadas como transferência. Nada além do nome da categoria.

**O negativo de Barbalha**: o quadro somava "pago − recebido" por sócio. Se
entra dinheiro com categoria de dividendo (a matriz recebendo da parceria,
um estorno, ou categoria trocada no OMIE), o "recebido" passa do "pago" e o
líquido fica negativo — sem a tela explicar. **Agora o quadro mostra só o
distribuído** (o que saiu), e, quando há entrada com esse nome, uma coluna
à parte e um aviso: não foi somado nem abatido, confira e corrija no OMIE
se for o caso. O quadro "Resultado × dividendos" já usava só o que saiu.
(Eu não vi o lançamento de Barbalha — a base não é alcançável daqui. A
hipótese acima é a única que produz um negativo; o aviso na tela mostra a
linha.)

**"O dinheiro da obra, com os sócios"** — quadro novo no bloco de Aportes e
Dividendos do DRE, obra por obra e no total: receitas recebidas (sem
retenções) + despesas pagas = resultado; + aportes que entraram − devoluções
que saíram − dividendos pagos = **saldo com os sócios**. Tudo em caixa. Vai
na planilha do bloco como aba "Caixa com Socios". Teste com banco cobre a
soma, o dividendo que entrou (fica fora do saldo) e a igualdade com o
"Resultado" do quadro ao lado.

**Uma correção de passagem**: o "Resultado realizado" do quadro "Resultado ×
dividendos" somava as retenções de receita (dinheiro que nunca entrou). Agora
segue a mesma régua do Fluxo de Caixa. Obra com retenção vai mostrar
resultado um pouco menor do que antes — é o certo.

## O rateio da matriz: afunilar até o lançamento, e ver o que entra — 23/09/2026

O dono, explicando a dificuldade que sobrou na prestação de contas: *"dentro
dos custos da matriz não é tudo que entra (...) só informar um grupo fica
muito complicado para quem quiser analisar depois — o que é que está dentro
daquele grupo? De repente eu quero eliminar parcial, olhar de forma analítica,
um lançamento específico com 0% (...) preciso poder afunilar isso em tela e
não pode ser difícil."*

**O afunilar já existia** desde 22/09 (grupo › categoria › lançamento, com
percentual em cada nível e marcação em lote), mas a tela não dizia **quanto
dinheiro** cada escolha punha ou tirava do bolo, e não havia um lugar que
listasse tudo que foi marcado. Agora:

- **"Entra" e "Fica de fora" em dinheiro**, em cada grupo e categoria, já
  descontando as exceções marcadas lá embaixo — o mesmo cálculo da conta
  (`_contas_da_matriz` e `calcular_rateio_do_cenario` têm de concordar, e há
  teste provando). Rodapé com o total da matriz, e quatro números no alto:
  gastou, entra, fica de fora, juros (régua própria).
- **As categorias de juros aparecem marcadas** como "não entram aqui: seguem
  a régua do déficit", em vez de parecerem coisa que se divide por aqui.
- **Na lista de lançamentos**: busca (fornecedor, documento, observação),
  marcar todos os visíveis, botões **"Não entra (0%)"** e **"Entra inteiro
  (100%)"** para os marcados, "Voltar a herdar", e cada linha diz o que
  divide de fato — **próprio** ou **herdado** da categoria — e quanto entra.
  O documento abre no Pipefy quando há cartão.
- **"O que você marcou"**: a lista de toda exceção do cenário (grupo,
  categoria, lançamento com fornecedor e documento), com valor e percentual,
  cada uma com link para o lugar onde se muda. É a trilha para quem for
  auditar.
- Selo "N exceção(ões)" no grupo e na categoria que têm lançamento marcado
  por dentro, para não passar despercebido.

Sem migração: é a mesma gravação de antes, só a leitura ficou mais rica.

## O Calendário, e o menu que quebrava na tela pequena — 23/09/2026

Ideia do dono em 22/09/2026, à noite: *"um calendário grande na tela (...)
cada dia tem um resuminho dentro do dia de valores pagos ou recebidos (...)
você bate o olho e já vê toda a evolução dia após dia. Quando clicar no dia,
ele expande com o detalhamento: fornecedor, categoria, valor — e dali abrir
o Pipefy. Dois botões para o mês anterior e o seguinte, e KPIs."*

**Como ficou** — a tela "Calendário", no menu, depois do Fluxo de Caixa:

- **A régua é a do Fluxo de Caixa**, de propósito: só o que foi pago ou
  recebido de fato, pela data em que aconteceu, com juros e multa pagos e
  sem as retenções de receita. O total do mês do calendário **fecha com a
  linha do mesmo mês no Fluxo de Caixa** — há teste com banco de verdade
  provando isso. Título em aberto não aparece: calendário é caixa, não
  compromisso. Se um dia ele quiser "o que vence", é outra visão, não esta.
- **Filtros**: os da barra lateral (projeto, obra, conta, transferências) e
  os próprios da tela, como no Analítico: busca, grupo, categoria e "mostrar"
  (tudo, só recebimentos, só pagamentos). **O ano da barra lateral não vale
  aqui** — o mês manda; senão "mês seguinte" atravessaria a virada do ano e
  acharia um calendário vazio sem explicação.
- **Cada dia é um botão** com o que entrou (verde), o que saiu (vermelho) e
  quantos lançamentos. Dia sem nada fica apagado. Ao clicar, abre uma janela
  com a lista (tipo, quem, categoria, obra, documento, conta, valor) e o
  documento vira link para o Pipefy quando há cartão. A janela pede o dia ao
  servidor **com os mesmos filtros da tela** — a soma dela fecha com o
  número do quadradinho.
- **KPIs**: recebido no mês (e o maior dia), pago no mês (e o maior dia),
  líquido, dias com movimento e quantidade de lançamentos.
- **Planilha do mês**: duas abas, o dia a dia e os lançamentos do mês.
- **Escopo**: é tela de dado como as outras — só abre para quem tem
  "Calendário" marcado no cadastro, e o detalhe do dia (outro endereço) passa
  pelo mesmo filtro de obra. Testado com usuário preso a uma obra.
- **Na tela do celular** os valores viram "7 mil" / "−1,2 mil": o valor
  inteiro não cabe no quadradinho.

**Custo**: uma consulta agrupada por dia (no máximo 31 linhas) para montar o
mês; o detalhe só é lido quando alguém clica.

**O menu de cima na tela pequena.** O dono: *"quando a tela encolhe fica
uma barra de rolagem, fica ruim de encontrar as telas"*. Agora as abas
**quebram linha** em vez de rolar, e o topo deixa de ser fixo abaixo de 900
px de largura — fixo, com três linhas de abas, comeria a tela do celular.
A data da base some do topo nessa largura (continua no rodapé das telas).

**Uma armadilha que custou uma hora**: a classe `entrada` já existia no
CSS, para a **tela de login** (ocupa a tela inteira, fundo azul-escuro).
Usada num valor do calendário, o quadradinho virou um bloco de 900 px de
altura. As classes do calendário levam o prefixo `cal-` por isso.

## Fora da análise em Parâmetros, e a prestação por obra — 22/09/2026

Duas perguntas do dono, no mesmo dia, depois de ver o cenário: *"tem a visão
de projetos, mas dá para ver por obra também?"* e *"na parte de configurações
da prestação de conta, pra eu poder eliminar projetos e/ou obras dessa
análise"*. Ele esperava a exclusão nos Parâmetros — e ela estava só dentro
de cada cenário.

1. **A lista "Fora da análise" agora vive em Parâmetros** (aba própria), na
   configuração da prestação (`fora_da_analise`, itens "obra:NOME" e
   "projeto:NOME" separados por ponto-e-vírgula — **sem migração**: é uma
   chave a mais na tabela `config`). É aplicada na base, antes de qualquer
   conta, e por isso vale para **tudo**: a Prestação de Contas, os cenários
   de rateio e todo cenário. A lista de cada cenário **soma-se** a ela — nunca
   a substitui. "Tirar o Ceará de tudo" se faz uma vez; "e se sem a obra X?"
   continua sendo coisa de um cenário só. A montagem do cenário mostra o que
   já está fora por Parâmetros, e avisa que só volta por lá.

2. **A Prestação de Contas ganhou "Resultado por obra"**, logo abaixo do
   resultado por projeto: a mesma conta obra a obra, com o projeto ao lado,
   pior primeiro, com linha de total. A planilha da prestação (botão "Baixar
   planilha") leva as duas abas — por projeto e por obra.

O que ficou de fora, de propósito: a lista geral não entra no Rateio
administrativo (a simulação antiga, tela própria) — ele tem os filtros dele.

## O Explorador ganhou o link do Pipefy — 22/09/2026

Pedido do dono: *"quero que seja adicionado o link pra acessar o Pipefy quando
pertinente"*. O link já existia na base (é o mesmo do Analítico e do Extrato,
montado a partir do número do documento); o Explorador não o mostrava. Agora o
documento vira link quando há cartão no Pipefy, com "↗", e a planilha do
Explorador ganhou a coluna.

**E os relatórios também** (*"aproveita e coloca nos relatórios os links para
acessar o Pipefy quando houver"*): na planilha, o endereço vira uma célula
**clicável** ("Abrir no Pipefy") — Analítico, Extrato, Receita de Obra e
Explorador; no PDF, a célula diz "Pipefy" em azul e o clique abre o cartão.

## O que falta

Atualizado em **14/09/2026**, no fim da sessão que caçou uma devolução de aporte
a tarde inteira.

### Esperando decisão do dono

1. **As duas regras de "foi pago" divergem** — a carga considera pago o título
   cujo status diga *pago/recebido/conciliado* **ou** cuja baixa do OMIE diga
   liquidado; as telas olham só o texto do status. **Medido na base real:
   R$ 96.750,00 em 2 títulos** estão marcados como pagos e não são contados por
   tela nenhuma. A conferência vive em Configurações e não altera nada.
   O conserto é as telas lerem `situacao_vencimento = 'Quitado'`, que é a
   decisão que a própria carga já grava — e a regra passa a existir num lugar
   só. **Falta o dono dizer se pode**, porque números do DRE e da Visão Geral
   vão subir (no máximo esse valor).

   Para orientar o conserto, falta ler na conferência **quais palavras de
   situação** estão escapando e **em quais categorias** — está tudo na tela.

2. **Os valores do bloco Aportes e Dividendos do DRE parecem errados**, disse o
   dono em 13/09. Não foi atacado: ele não chegou a dizer **quais** números
   estão errados nem o que esperava ver. Sem isso só dá para levantar hipótese,
   e a tarde de 13/09 mostrou o custo disso. **É o item mais importante da
   lista** — este bloco nunca foi conferido contra dado real.

### Buracos conhecidos, sem conserto ainda

3. **Lançamento de conta corrente não entra no painel.** A carga lê Contas a
   Pagar e a Receber; movimento sem título é descartado na gravação
   (`gravar_movimentos` conta os ignorados e segue). Na conferência do dono, os
   lançamentos de "Débito em Conta Corrente" de R$ 3,00 e R$ 1,00 não aparecem
   por isso — e não vão aparecer por recálculo nenhum. Trazê-los exige decidir
   antes se entram nas contas: somá-los junto com o título que eles quitam
   contaria o mesmo dinheiro duas vezes. Provavelmente devem aparecer no
   Explorador e ficar **fora** dos totais.

4. **As colunas de dinheiro do espelho são `REAL` e perdem centavos acima de
   R$ 131.072.** Ver a seção própria acima. Consertar é migração mais carga
   completa (horas). O dono decidiu em 14/09 **não fazer agora** — o dano
   prático era a busca, e ele está resolvido.

5. **O ensaio da alteração no OMIE depende de a API estar no ar.** A recusa por
   rateio sai do espelho do próprio painel e não precisaria de rede, mas hoje só
   aparece depois que o painel fala com o OMIE.

### Conferência com dado real (só o dono consegue)

6. **A primeira escrita no OMIE nunca aconteceu.** Protocolo: ensaio → **um**
   título conferido dentro do OMIE com os olhos → só então lote.
7. **O PDF contra a planilha** do mesmo recorte.
8. **Os cenários de rateio**, contra a intuição de quem conhece as obras.

### Fora desta área

9. **O mesmo defeito da senha com acento existe no Análise de SPs**
   (`analisesps/auth.py` 120 e 271, `analisesps/web.py` 628). Avisado em 04/09.

### Melhorias possíveis, nenhuma urgente

10. **O que sobrou de lentidão está no banco, não no código.** Medido pelo dono
    em 04/09: 478 ms de tela, 443 deles no banco — 93%.

## Coisas pequenas que mordem

- Nunca deixe um arquivo chamado `app.py` solto numa pasta: ele sombreia o
  pacote `app` do projeto. Aconteceu com `referencia_streamlit/app.py`, hoje
  renomeado.
- `/painel/saude` mostra a versão publicada (`RENDER_GIT_COMMIT`). Use isso
  para saber se uma correção já subiu, em vez de clicar e torcer.
- Banco fora do ar dá erro em 10 segundos, não trava a tela. Antes travava.
- A carga inicial **retoma de onde parou**, por etapas marcadas no banco. Uma
  carga concluída apaga as marcas — senão a próxima pularia tudo e não faria
  nada.
