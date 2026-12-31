# CONTEXTO — App Flask Render

> Documento de referência da aplicação. Mantém estrutura, convenções, recursos
> externos e ganchos de extensão pra que conversas futuras com Claude entrem
> direto no problema, sem ter que re-explicar o terreno.

---

## 1. Identificação

- **Nome do projeto:** Aplicações (monorepo Flask)
- **Hospedagem:** Render
- **Domínios customizados configurados:**
  - `link.bwsconstrucoes.com.br` → módulo `encurtador`
  - `pdf.bwsconstrucoes.com.br` → rotas de PDF (`/compilar`, `/pdf2texto`)
  - `aplicacoes.bwsconstrucoes.com.br` → app geral. **É por aqui que o ERP é
    acessado** — confirmado pelo dono e testado de fora em 18/12/2026
- **URL pública padrão Render:** ⚠️ preencher (ex.: `https://aplicacoes-xxx.onrender.com`)
- **Plano Render:** Pago (serviço não hiberna — confirmado 2026-07). Instância com **4 GB de RAM e 2 CPUs desde 15/10/2026** (antes, 2 GB e 1 CPU — o limite que causava OOM, ver §9).
- **Service ID Render:** `srv-d167o5qli9vc73cvq83g`
- **Repositório Git:** `https://github.com/bwsconstrucoes/aplicacoes.git` (branch principal `main`)
- **Branch deploy automático:** `main` (juntar na `main` publica na hora)
- **Região Render:** ⚠️ preencher

---

## 2. Stack e estrutura

- **Linguagem:** Python (pelo `pdfplumber==0.11.4` e `pypdf==5.1.0` provavelmente 3.10+)
- **Framework:** Flask + gunicorn (worker `gthread`, 1 worker / 4 threads)
- **Padrão:** factory pattern via `create_app()` em `app/main.py`
- **Comando de start (desde 2026-07-14, ajustado p/ conter OOM):**
  ```
  gunicorn app.main:app --timeout 3600 --graceful-timeout 120 --keep-alive 120 --workers 1 --threads 4 --worker-class gthread --max-requests 5000 --max-requests-jitter 500 --log-level info
  ```
  (150 em julho; 1000 em 22/09/2026; 5000 em 15/10/2026 — `CLAUDE.md` › Gunicorn.)
- ⚠️ **IMPORTANTE — Start Command vs Procfile:** o campo **Start Command nas
  Settings do Render SOBRESCREVE o Procfile**. Houve um período em que o campo
  estava preenchido com o comando antigo e o Procfile era ignorado (descoberto
  2026-07-14). Ao mudar o comando do gunicorn, alterar nos DOIS lugares — ou
  deixar o Start Command em branco pra valer o Procfile (preferido, versionado).
- ✔ **Conferido em 2026-09-10** (o dono mostrou o campo): o Start Command é
  **idêntico** ao `Procfile` acima, palavra por palavra. A suspeita anotada no
  `CLAUDE.md` de que a produção rodasse com **8 threads** era infundada — são
  4. A armadilha do "mexer só no Procfile não tem efeito" continua valendo,
  porque o campo continua preenchido.
- **Entry-point real:** `app/main.py` (NÃO é `app.py` na raiz — esse é legado do
  pdf-processor que ainda existe no monorepo).

### Estrutura de pastas

```
aplicacoes/
├── Procfile
├── README.md
├── requirements.txt
├── app.py                    ← LEGADO (pdf-processor antigo, ainda funcional?)
├── data/
│   └── links.json            ← usado pelo encurtador
└── app/
    ├── __init__.py
    ├── main.py               ← entry-point real (create_app)
    └── apps/
        ├── pdf_processor/    ← rotas /compilar, /pdf2texto, /token-status
        ├── encurtador/       ← /encurtador/* + redirect global /<codigo>
        ├── email_financeiro/ ← /api/email_financeiro/*
        ├── sheets_sync/      ← /api/sheets_sync/sincronizar
        ├── atualizaspbotao/  ← /api/atualizaspbotao/executar
        ├── validasp/         ← /api/validasp/*
        ├── chatbot/          ← /api/chatbot/* (WhatsApp via Z-API; memória em `mensageria/`)
        ├── baixabradesco/    ← /api/baixabradesco/* (routes, core, sheets, parser_*, omie, pipefy, zapi, storage, fila, matcher, models, utils, diagnostico)
        ├── processarnovasp/  ← /api/processarnovasp/executar (⚠️ existe em produção, ainda não documentado aqui)
        ├── sync_logs/        ← /api/sync_logs/* (⚠️ ainda não documentado aqui)
        ├── emissaonf/        ← /emissao/* (emissão de NFS-e; ver `emissaonf/README.md` e `HISTORICO.md`)
        ├── telegram/         ← /telegram/* (bot / autocadastro / envio; memória em `mensageria/`)
        ├── notificador.py    ← `notificar()` / `enviar_telegram()`, usado por ERP, ponto, analisesps,
                                baixabradesco, processarnovasp e validasp (memória em `mensageria/`)
        ├── mensageria/       ← por onde cada aviso sai: catálogo de tipos, política, teto do WhatsApp,
                                registro (schema `mensageria`, migração 083 do ERP) e a tela ERP › Mensagens
                                (pendurada no blueprint do ERP, como o ponto). Memória da área em README/HISTORICO
        ├── ponto/            ← /ponto/* — ponto eletrônico próprio (REP-P); schema `ponto`
                                no banco do ERP, cadastros do ERP (ver §5.13 e `ponto/README.md`)
        └── erp/              ← /erp/* — ERP (ver §2.1 e §5.12). NÃO é um blueprint
                                de arquivo único: tem camadas próprias
```

### Padrão de blueprint

Cada módulo em `app/apps/<nome>/` segue:
- `__init__.py` → `from .routes import bp`
- `routes.py` → cria `bp = Blueprint('<nome>', __name__)` e define rotas
- Outros arquivos auxiliares: `core.py`, `sheets.py`, `utils.py`, etc.
⚠️ **Exceção:** o `pdf_processor` NÃO segue o padrão — o módulo inteiro
(blueprint + rotas + helpers) vive no próprio `__init__.py`, sem `routes.py`.
Funciona porque `main.py` importa `bp` de lá do mesmo jeito.

⚠️ **Exceção (outra direção):** o `erp` vai muito ALÉM do padrão — tem `core/`,
`db/`, `templates/`, `static/` e `scripts/` próprios (ver §2.1). É o único
módulo com banco relacional e o único que serve HTML de tela cheia em vez de só
JSON. Ao mexer nele, siga a camada: regra de negócio em `core/`, nunca no
`routes.py`.

Registro centralizado em `app/main.py`:

```python
from app.apps.<nome> import bp as <nome>_bp
app.register_blueprint(<nome>_bp, url_prefix="/api/<nome>")
```

⚠️ **`pdf_processor`, `encurtador`, `telegram` e `erp` são
registrados SEM `url_prefix`** — expõem rotas na raiz (`/compilar`, `/<codigo>`). No caso do `telegram` e do `erp` isso é deliberado: as rotas
já trazem o prefixo (`/telegram`, `/erp`) embutido no próprio módulo, então o
`url_prefix` duplicaria o caminho.

### 2.1 Estrutura interna do ERP (`app/apps/erp/`)

É o único módulo com arquitetura em camadas — os demais são um `routes.py` mais
alguns helpers. Vale a pena conhecer o desenho antes de mexer:

```
erp/
├── routes.py              ← blueprint: telas HTML + API JSON (~3.4k linhas)
├── ROTEIRO.md             ← backlog vivo do ERP (entregue / em andamento / fila)
├── db/
│   ├── database.py        ← engine SQLAlchemy única, inicialização PREGUIÇOSA
│   └── models/            ← 48 tabelas (cadastros.py, financeiro.py)
├── core/                  ← regra de negócio, por domínio
│   ├── auth/              ← autenticação e permissões (quem vê o quê)
│   ├── titulos/           ← ciclo do título: análise, aval, empreita, prestação,
│   │                        receber, enquadramento, duplicidade, estorno
│   ├── pagamentos/        ← boleto, OFX, comprovante, conciliação, lotes
│   ├── cadastros/         ← obras, fornecedores, plano de contas, de-para, Receita
│   ├── documentos/        ← leitura por IA (foto/PDF), NFe, armazenamento
│   ├── importadores/      ← cards do Pipefy, planilhas
│   ├── comum/             ← auditoria, migrações, custo de IA
│   ├── locacoes.py  pessoal.py  relatorios.py  notificacoes.py
├── scripts/
│   ├── migracoes/         ← .sql numerados (001…028), aplicados pela interface
│   └── migrar.py, seed_admin.py, criar_schema.py, resetar_senha.py
├── templates/             ← 19 telas (erp_base.html + uma por aba)
└── static/erp.css
```

Três decisões estruturais que se repetem no código:

1. **Migrações nunca no boot.** `core/comum/migracoes.py` aplica os `.sql`
   pendentes por um botão do ADMIN, com tabela de controle `_migracoes` e uma
   transação por arquivo (se a terceira falhar, as duas primeiras ficam). É
   deliberado: o ERP divide processo com `baixabradesco`, `emissaonf`,
   `telegram` e o gateway — uma migração ruim não pode derrubar todo mundo.
2. **Permissão é cláusula de consulta, não enfeite de tela.**
   `core/auth/permissoes.py` mapeia ação → perfis e injeta o escopo no `SELECT`,
   então o que está fora do alcance do usuário nem chega ao navegador. São 9
   perfis, de ADMIN a ADMINISTRATIVO_OBRA (que só enxerga o que ele lançou).
3. **Auditoria append-only.** `core/comum/auditoria.py::registrar_evento` grava
   na tabela `eventos` com detalhe em `jsonb`; todos os services chamam.

O estado do título é um enum de 11 valores (`StatusTitulo`, em
`db/models/financeiro.py`): RASCUNHO → EM_ANALISE → AGUARDANDO_AVAL →
AGUARDANDO_APROVACAO → APROVADO → PAGO_PARCIAL → PAGO, mais DEVOLVIDO,
BLOQUEADO, CANCELADO e ESTORNADO.

A navegação é por **MÓDULOS** (constante `MODULOS` no topo do `routes.py`):
Financeiro (11 abas), Obras, Pessoal e Administração — a barra de abas mostra só
o módulo em que a pessoa está. O sistema não é um financeiro com apêndices.

---

## 3. Convenções de código

### 3.1 Credenciais Google

- **Variável:** `GOOGLE_CREDENTIALS_BASE64` (JSON da service account em base64)
- **Padrão de uso:**
  ```python
  import os, json
  from base64 import b64decode
  import gspread
  from google.oauth2.service_account import Credentials

  SCOPES = [
      'https://www.googleapis.com/auth/spreadsheets',
      'https://www.googleapis.com/auth/drive',
  ]

  def _get_gc():
      creds_b64 = os.getenv('GOOGLE_CREDENTIALS_BASE64', '')
      if not creds_b64:
          raise RuntimeError('GOOGLE_CREDENTIALS_BASE64 não configurado.')
      creds_dict = json.loads(b64decode(creds_b64).decode('utf-8'))
      creds = Credentials.from_service_account_info(creds_dict, scopes=SCOPES)
      return gspread.authorize(creds)
  ```

⚠️ **Não criar nova envvar pra credencial.** Reusar `GOOGLE_CREDENTIALS_BASE64`.

### 3.2 Cliente Google Sheets

- **Biblioteca padrão:** `gspread==6.1.4` (não `google-api-python-client` direto, embora também esteja no requirements).
- Abrir planilha: `gc.open_by_key(spreadsheet_id)` → retorna spreadsheet
- Acessar aba: `ss.worksheet('NomeAba')` → retorna worksheet
- Ler tudo: `ws.get_all_values()`
- Escrever: `ws.update('A1', dados, value_input_option='USER_ENTERED')`
- Limpar range: `ws.batch_clear(['A1:F'])`
⚠️ **Regra de memória (aprendida no OOM de 2026-07, ver §9):** NUNCA usar
`get_all_values()` / `ws.get('A:AK')` em abas grandes (SPsBD tem ~52k linhas ≈
150-250 MB em RAM por fetch) quando só se precisa de poucas colunas ou de
localizar uma linha. Preferir `batch_get(['A2:A'])` das colunas necessárias e
`batch_update` pra gravar. Se precisar do range largo, buscar UMA vez por
request e compartilhar (padrão `load_spsbd_values` no baixabradesco).

### 3.3 Logging

```python
import logging
logger = logging.getLogger(__name__)
```

Usado em todos os módulos. `gunicorn --log-level info` no Procfile.

### 3.4 Autenticação por secret

Padrão: cada módulo crítico tem sua própria envvar `<MODULO>_SECRET`. Validação
no início da rota:

```python
def validar_payload(payload: dict):
    if payload.get('secret') != CONFIG['SECRET']:
        raise ValueError('Secret inválido.')
```

Exemplos: `ATUALIZASPBOTAO_SECRET`, `BAIXABRADESCO_SECRET`, `CHATBOT_WEBHOOK_SECRET`.

### 3.5 Formato padrão de resposta

```python
# Sucesso
return jsonify({'ok': True, ...dados}), 200

# Erro de validação
return jsonify({'ok': False, 'erro': 'mensagem'}), 400

# Erro de servidor
return jsonify({'ok': False, 'erro': str(e)}), 500
```

`atualizaspbotao` adicionalmente retorna campo `response` com HTML (resposta
visual pra exibir no portal) — não é padrão obrigatório.

(O `whatsapp_gateway`, que devolvia o formato do Z-API de propósito, foi
removido em 05/10/2026 — ver §9.)

### 3.6 Idioma e estilo

- Código em inglês (variáveis, funções).
- Comentários e docstrings em PT-BR.
- Mensagens de erro pra usuário em PT-BR.
- Logs em PT-BR.

### 3.7 Regras de memória (instância de 4 GB desde 15/10/2026; eram 2 GB)

Padrões obrigatórios pra qualquer código novo (origem: incidente OOM 2026-07):

- **Download externo:** sempre `requests.get(url, stream=True, timeout=60)` com
  teto de tamanho (padrão da casa: 50 MB, constante `MAX_*_BYTES` no módulo).
  Nunca `r.content` direto pra arquivos de tamanho desconhecido.
- **PyMuPDF (fitz):** todo `fitz.open()` precisa de `doc.close()` (usar
  `try/finally`); pixmaps devem ser soltos (`pix = None`) logo após uso.
- **Buffers grandes:** `del` + `gc.collect()` ao fim de requests pesados.
- **Threads em background:** nada de disparar N threads que fazem fetch pesado
  de planilha — o consumo multiplica e estoura o worker.

### 3.8 Acesso ao banco (só o ERP)

- **Sessão sempre pelo contexto:** `with get_session() as s:` (de
  `app/apps/erp/db/database.py`). Ele faz rollback no erro e fecha sempre.
- **A engine é preguiçosa de propósito.** Nada de banco acontece no import: a
  conexão só é criada na primeira chamada de `obter_engine()`. É o que permite o
  monorepo subir mesmo sem `DATABASE_URL` configurada — se o ERP conectasse no
  import, um problema de banco derrubaria os outros 13 blueprints junto.
  **Não mover conexão para o topo do módulo.**
- **Toda escrita relevante registra evento** via `registrar_evento(...)` — a
  trilha de auditoria é append-only e não se apaga.
- **Mudança de schema é migração numerada** em `erp/scripts/migracoes/`, nunca
  `ALTER TABLE` solto nem `create_all()` em produção.
- Pool pequeno de propósito (`pool_size=5, max_overflow=5`): o serviço tem 2 GB
  e divide espaço com os demais módulos.

### 3.9 Autorização do ERP (padrão NEGAR)

Vale só para o `erp` — os demais módulos são chamados por máquina e usam secret
próprio (§3.4). Aqui há gente operando, com perfis diferentes.

São **duas** camadas, e confundi-las é o erro clássico:

- **Alçada** — "este perfil pode esta ação?". Declarada em cada rota com
  `@permissao("pagar")`. O `before_request` do blueprint recusa endpoint que
  não esteja no registro, então **esquecer fecha a rota**, não abre.
- **Escopo de objeto** — "pode NESTE registro?". Um supervisor tem a ação de
  lançar; isso não o autoriza a abrir o título da obra de outro. Os
  `exigir_*_no_escopo` respondem isso, e todos passam pelo **mesmo**
  `aplicar_escopo` que a listagem usa — de modo que detalhe e lista não têm
  como divergir sem que alguém altere os dois.

Fora do escopo responde **404 "não encontrado", nunca 403**: o 403 num id que
existe seria um oráculo — bastaria varrer os ids para mapear o sistema sem
abrir um único registro.

Dois testes estruturais sustentam isso e não dependem de lista escrita à mão:
um exige declaração em toda rota registrada; o outro deriva do código as rotas
que recebem id com ação ampla e exige que cada uma confira escopo.

**O alcance de quem lança é por PESSOA, não por cargo** (migração 029). O
cadastro do operador tem o campo `escopo_visao`:

- `PROPRIOS` — só o que a própria pessoa lançou. É o **default**, inclusive
  para todo cadastro anterior à migração.
- `OBRAS_DESIGNADAS` — o que ela lançou **mais** o que estiver rateado nas obras
  associadas a ela em `usuario_obras`.

Vale para `ADMINISTRATIVO_OBRA` e `LANCADOR` — os perfis que filtravam por
autoria. Quem já enxergava tudo continua enxergando, e o `SUPERVISOR_OBRA`
mantém a regra dele. Campo vazio, cadastro antigo ou valor estranho no banco
caem todos em `PROPRIOS`: **a ausência de configuração fecha**. Quem está em
`OBRAS_DESIGNADAS` sem nenhuma obra associada enxerga só a autoria — uma lista
vazia não pode virar "vê tudo".

**A alçada também é ajustável por PESSOA** (migração 032). O cargo continua
sendo a base — é ele que responde por tudo que já está no ar —, e a tabela
`usuario_permissoes` guarda só as **exceções** marcadas no cadastro de alguém:
`concedida=TRUE` acrescenta uma ação que o cargo não dá, `concedida=FALSE` tira
uma que o cargo daria. Sem linha, vale o cargo, e a tabela nascer vazia não muda
o comportamento de ninguém.

Motivo prático, nas palavras do dono: "de repente o diretor sai de férias e eu
quero deixar outra pessoa responsável por autorizar alguma coisa" — sem
inventar um cargo novo para cada arranjo.

Três cuidados que sustentam isso:

- a decisão mora em **um lugar só**: `pode()` (com o objeto `Usuario`) e
  `decidir()` (com valores soltos, para a guarda) aplicam a mesma regra, e um
  teste percorre perfil × ação × marcação exigindo que as duas concordem;
- o **ADMIN não se tranca para fora**: `configurar`, `gerir_usuarios` e
  `ver_erp` não podem ser desmarcadas dele, senão um clique errado deixaria o
  sistema sem ninguém que consertasse;
- as exceções são lidas por **SQL direto**, como o perfil, e se a tabela ainda
  não existir a leitura falha em silêncio e vale o cargo. Pelo mesmo motivo do
  §3.8: o botão que aplica as migrações não pode depender da migração.

### 3.10 Consumo de IA: um ponto de registro, um teto que só avisa

Toda leitura por IA passa por `documentos/leitor._chamar_ia`, e é **ali** que o
consumo é gravado em `ia_uso` — não em cada tela. Quem chama só declara a
operação com `ia_custo.contexto(operacao="fatura_cartao")`; o usuário vem do
`before_request` do blueprint; o leitor sabe os tokens. Tela nova que use o
leitor já nasce contabilizada (sem declarar, cai em `leitura_documento`).
Falha da OpenAI também é registrada (`sucesso=False`) — a chamada pode ter
custado, e o painel precisa mostrar que a leitura está quebrando.

O registro roda em **sessão própria, com commit**: perder uma linha do painel
é aceitável, perder um lançamento não. Por isso ele sobrevive a um rollback da
operação principal — é intencional.

Teto mensal (`parametros.ia_teto_mensal_usd`, tela de Configurações): ao
passar de 80% os ADMIN com telefone/CPF recebem um Telegram; ao estourar,
outro. Uma vez por nível por mês (`parametros.ia_alerta_enviado`). **Nada é
bloqueado** — o aviso existe para a decisão ser tomada antes da fatura, não
para travar quem está lançando.

Preços em `PRECOS` (US$/milhão de tokens). Modelo fora da tabela é cobrado
pelo `PRECO_PADRAO` e aparece no painel como "preço estimado".

### 3.11 Testes com banco de verdade

A suíte sem banco (`SessaoFalsa`) cobre regra; **não cobre SQL** — e o escopo
por obra/autoria é um `WHERE`. Por isso há uma segunda camada, marcada
`@pytest.mark.banco`, que roda contra um Postgres **descartável**:

- `ERP_TEST_DATABASE_URL` é a única entrada. O `conftest` **recusa** host que
  não seja local e banco cujo nome não contenha "teste". A produção não tem
  como ser alcançada por engano.
- O banco é reconstruído do zero a cada sessão da suíte: `DROP SCHEMA`,
  `schema.sql`, depois as 30 migrações pelo mesmo `aplicar_pendentes` do
  botão de Configurações. Se uma migração quebrar em banco vazio, é aqui que
  aparece.
- Cada teste roda numa transação desfeita no fim (savepoint por `commit`).
  As rotas do Flask usam a **mesma** sessão do teste (`app_real`), então o
  que a rota grava também some.
- `.github/workflows/testes.yml` sobe o Postgres a cada push e roda tudo;
  `docker-compose.teste.yml` sobe o mesmo no PC (porta 5433).

---

## 4. Variáveis de ambiente

### 4.1 Globais (toda a aplicação)

- `PORT` — porta do servidor (Render injeta automaticamente, fallback 5000)
- `MALLOC_ARENA_MAX=2` — tuning do glibc (adicionada 2026-07-13, anti-OOM).
  Limita as arenas do malloc; sem isso, com threads o glibc criava dezenas de
  arenas que retinham memória liberada e inflavam o RSS. **Não remover.**
- `MALLOC_TRIM_THRESHOLD_=100000` — tuning do glibc (idem, o underscore final
  faz parte do nome). Força devolução de memória ao SO. **Não remover.**

### 4.2 Google

- `GOOGLE_CREDENTIALS_BASE64` — JSON da service account em base64 (usado em todos os módulos que acessam Sheets/Drive)
- `GOOGLE_FOLDER_ID` — pasta padrão do Drive (usado em `pdf_processor/compilar`)
- `GDRIVE_FOLDER_ID` — pasta do Drive (email_financeiro)
- `SPREADSHEET_ID` — ID da planilha do email_financeiro

### 4.3 Dropbox

- `DROPBOX_APP_KEY`
- `DROPBOX_APP_SECRET`
- `DROPBOX_REFRESH_TOKEN`

### 4.4 Z-API (WhatsApp) — o único provedor de WhatsApp (a migração p/ Evolution foi abandonada em 05/10/2026)

- `ZAPI_INSTANCE_ID`
- `ZAPI_API_TOKEN` — **o nome que existe no Render.** O `notificador.py` aceita
  `ZAPI_INSTANCE_TOKEN` como apelido, porque ele, o `ponto` e o aviso de
  cadastro do `telegram` liam só esse outro nome até 05/10/2026 — e por isso o
  WhatsApp do ponto nunca saiu (ver `mensageria/HISTORICO.md`)
- `ZAPI_CLIENT_TOKEN`
- `NOTIFICAR_WHATSAPP` / `NOTIFICAR_TELEGRAM` — `"0"` desliga o canal no
  notificador e nos módulos que o espelham (não nas respostas do chatbot).
  **Em produção `NOTIFICAR_WHATSAPP=0`** desde que o Z-API passou a bloquear
  pelo volume e os avisos foram para o Telegram.
- `NOTIFICAR_WHATSAPP_<TIPO>` / `NOTIFICAR_TELEGRAM_<TIPO>` — liga/desliga
  por tipo de mensagem (`ponto.qr` → `NOTIFICAR_WHATSAPP_PONTO_QR`), mandando
  sobre a geral quando existe. ⚠️ **Desde a tela ERP › Mensagens (05/10/2026,
  migração 083) estas variáveis e a geral só valem quando a mensageria não
  alcança** — sem banco, antes da migração, ou para módulos que não dizem o
  tipo. A gestão é a tela (`mensageria/README.md`).

### 4.5 Omie

- `OMIE_KEY` — a `app_key` da API. **É este o nome cadastrado no Render.**
- `OMIE_SECRET` — o `app_secret`.

⚠️ `OMIE_BWS_APP_KEY` / `OMIE_BWS_APP_SECRET` são **apelidos antigos**, aceitos
para não quebrar `.env` local. Esta seção listava só eles, e isso custou dois
dias em 16/09/2026: o `baixabradesco` procurava **apenas** pelo apelido antigo,
não achava a credencial no Render, mandava o pedido com a chave vazia, e o Omie
respondia *"A chave de acesso não está preenchida ou não é válida"* — mensagem
que parece falar da chave do TÍTULO. Os três módulos que falam com o Omie
(`painel`, `emissaonf`, `baixabradesco`) aceitam os dois nomes, na mesma ordem.

### 4.6 Pipefy

- `PIPEFY_API_TOKEN`

### 4.7 Secrets de módulos

- `ATUALIZASPBOTAO_SECRET`
- `BAIXABRADESCO_SECRET`
- `BAIXABRADESCO_DEBUG` (opcional, "1"/"true"/"sim"/"yes")
- `CHATBOT_WEBHOOK_SECRET`
- `CHATBOT_MASTER_PHONE` (default `5585987846225`)
- `PONTO_API_KEY` — chave dos sistemas que falam com o ponto (`X-API-Key`). Sem
  ela, toda rota com chave responde 503 (falha fechado)
- `PONTO_DRIVE_PASTA` — pasta do Drive para as fotos de batida; sem ela as fotos
  esperam na fila do banco. `PONTO_DRIVE_IMPERSONAR` (padrão
  `contato@bwsconstrucoes.com.br`) é em nome de quem a conta de serviço grava

### 4.8 Outros

- `OCR_ENABLED` ("TRUE"/"FALSE", email_financeiro)

### 4.9 (vago — era o WhatsApp Gateway/Evolution, removido em 05/10/2026)

### 4.10 ERP

- `DATABASE_URL` — connection string do Postgres do ERP (painel do Render >
  Database > Connect, **Internal Database URL**). Prefixo `postgres://` ou
  `postgresql://` é normalizado para `postgresql+psycopg2://` no
  `db/database.py`. Sem ela o ERP levanta `RuntimeError` na primeira consulta —
  mas o resto do monorepo continua de pé (ver §3.8).
- `ERP_SECRET_KEY` — assinatura da sessão do login. Lida em `app/main.py`, com
  cascata `ERP_SECRET_KEY` → `SECRET_KEY` → literal de desenvolvimento
  (ver a pendência em §10).
- `OPENAI_API_KEY` — leitura de documento por IA, sugestão de categoria,
  leitura de contrato de locação e **a pergunta por voz** (11/09/2026).
  **Está configurada em produção com esse nome** — confirmado em 11/09/2026
  pelo painel de Consumo de IA, com chamadas reais cobradas.
- `ERP_MODELO_IA` — modelo de texto (padrão `gpt-4o-mini`).
- `ERP_MODELO_IA_VISAO` — modelo de visão, para foto e PDF ruim (padrão `gpt-4o`).
- `ERP_MODELO_IA_AUDIO` — modelo de transcrição da pergunta falada (padrão
  `gpt-4o-mini-transcribe`). Existe como variável justamente para poder ser
  trocado sem publicar, caso a conta não alcance esse modelo.
- `ERP_MODO_TRANSICAO` — **padrão ligado** ("1"). Desligar com "0"/"false".
- `PIPEFY_API_TOKEN` / `PIPEFY_TOKEN` — importador de cards do Pipefy (o módulo
  aceita os dois nomes; o restante do monorepo usa `PIPEFY_API_TOKEN`).

O aviso de título pago sai pelo helper `app/apps/notificador.py`, que tem
chaves próprias: `NOTIFICAR_TELEGRAM`, `NOTIFICAR_WHATSAPP` e as `ZAPI_*`.

---

## 5. Endpoints expostos

### 5.1 Raiz / health

| Método | Rota | Função |
|---|---|---|
| GET | `/` | Lista módulos ativos |
| GET | `/token-status` | Verifica token Dropbox (existe no `pdf_processor` e no `app.py` legado) |

### 5.2 PDF Processor (sem prefixo)

| Método | Rota | Função |
|---|---|---|
| POST | `/compilar` | Compila múltiplos PDFs/imagens em 1 PDF, salva no Dropbox/GDrive |
| POST | `/pdf2texto` | Extrai texto página a página de PDFs |

Flags do `/compilar` (payload): `attachments`/`links`, `nome_arquivo`, `destino`
(dropbox|googledrive), `pasta`, `salvar`, `deletar`+`auto_delete`, e
`incluir_texto` (default true; mandar `false` quando o make não usa o campo
`texto` — economiza memória/banda; adicionado 2026-07-14).
Downloads por URL têm teto de 50 MB (`MAX_DOWNLOAD_BYTES` no módulo) — arquivo
maior é ignorado com log `❌ Ignorado (excede ...)`.

### 5.3 Encurtador (sem prefixo)

| Método | Rota | Função |
|---|---|---|
| GET | `/<codigo>` | Redireciona para URL longa |
| POST | `/encurtador/novo` | Cria link curto (visto nos logs; demais rotas administrativas a detalhar) |

### 5.4 Email Financeiro (`/api/email_financeiro`)

⚠️ Detalhar quando precisar mexer.

### 5.5 Sheets Sync (`/api/sheets_sync`)

| Método | Rota | Função |
|---|---|---|
| POST | `/sincronizar` | Sincroniza abas configuradas em `config.py` |

**Body:**
```json
{
  "spreadsheet_id": "ID_DESTINO",
  "spreadsheet_name": "Nome (substring que bate em PLANILHAS)"
}
```

**Planilhas suportadas hoje** (em `sheets_sync/config.py`):
- "Mapa de Cotação"
- "Cotação de Suprimentos"
Suporta 2 modos de cópia: `continuo` (sequencial) e `gap` (blocos com colunas vazias no meio, preservando colunas com fórmulas).

### 5.6 AtualizaSPBotão (`/api/atualizaspbotao`)

| Método | Rota | Função |
|---|---|---|
| POST | `/executar` | Atualiza Log + SPsBD + integra com Omie + Pipefy + valida boleto DDA |

**Body:** payload completo (mesmo formato enviado ao Apps Script). Campo `secret` obrigatório.

**Planilha:** `1lrP1HOvwqyXiVdP2kuTgG7sJjl2QXl0WT4lwkd392DA` (Registros de SP).

Retorna `response` com HTML pronto pra exibir.

### 5.7 ValidaSP (`/api/validasp`)

Validação de SP chamada pelo Make: guarda a validação numa fila no banco
(`validasp.pendencias`, migração 084), manda o link de anuência e os WhatsApps,
e um vigia dentro do serviço grava `Sim` na coluna AH da SPsBD, conferindo por
leitura, até conseguir. **Não mexe no Pipefy desde 17/10/2026.** Rotas, fila e
variáveis em `app/apps/validasp/README.md`; decisões em `HISTORICO.md` ao lado.

### 5.8 Chatbot (`/api/chatbot`)

WhatsApp via Z-API — assistente de contracheque. Rotas, fluxo, variáveis e
riscos em `app/apps/mensageria/README.md` (desde 05/10/2026). Lá também estão
o bot do Telegram (`/telegram/*`) e o notificador.

### 5.9 BaixaBradesco (`/api/baixabradesco`)

| Método | Rota | Função |
|---|---|---|
| POST | `/executar` | Processa comprovantes Bradesco: parse do PDF → match com SP (SPsBD/SPsAgendar) → baixa Omie → atualiza SPsBD → Pipefy → WhatsApp opcional |
| GET | `/health` | Health check (`version: 2.0`) |
| POST | `/diagnostico` | Analisa sem executar |
| POST | `/reprocessar-fila` | Reprocessa falhas enfileiradas |

Auth: `secret` no payload ou header `X-BaixaBradesco-Secret` (`BAIXABRADESCO_SECRET`).
`modo_teste` default **true** (produção exige `modo_teste: false`).
Opções: `executar_omie`, `atualizar_spsbd`, `atualizar_pipefy`, `enviar_whatsapp`,
`salvar_comprovante`, `pasta_dropbox`.

Arquitetura interna (arquivos): `routes.py` → `core.py` (orquestra) →
`sheets.py` (SPsBD/BaseBancos/LogBaixaBradesco), `parser_pdf.py`,
`parser_bradesco.py`, `matcher.py`, `omie.py`, `pipefy.py`, `zapi.py`,
`storage.py` (Dropbox), `fila.py`, `models.py`, `utils.py`, `diagnostico.py`.

Pontos de memória (pós-correção 2026-07-14):
- `load_spsbd_values()` busca o range A:AK da SPsBD **uma vez por request** e é
  compartilhado por `load_spsbd_operacional` + `load_spsbd_omie_pendente`
  (loaders aceitam `values=` pré-carregado; sem o argumento, buscam sozinhos).
- `execute_spsbd_updates` localiza a linha via `batch_get` **só das colunas de
  filtro** (ex.: `A2:A`) e grava com `batch_update` único — NUNCA voltar ao
  `get_all_values()` ali (rodava em thread por comprovante e multiplicava
  ~200 MB por lote).
- Download de comprovante por URL: streaming com teto de 50 MB
  (`MAX_ATTACHMENT_BYTES` no core.py); estouro vira erro 400, não OOM.

### 5.10 ProcessarNovaSP (`/api/processarnovasp`)

| Método | Rota | Função |
|---|---|---|
| POST | `/executar` | ⚠️ Existe em produção (logs 2026-07) mas ainda não documentado; detalhar quando mexer |

### 5.11 (vago — era o WhatsApp Gateway/Evolution, removido em 05/10/2026; ver §9)

### 5.12 ERP (sem prefixo — as rotas já trazem `/erp`)

São 126 rotas no total, das quais 104 são a API JSON consumida pelas telas.
Não vale a pena listar uma a uma aqui; o que interessa é o mapa das telas, que
segue os MÓDULOS do §2.1. Autenticação é por **sessão** (login em `/erp/entrar`),
não por secret no payload — é a exceção ao §3.4, porque tem gente usando pela
tela, não máquina chamando.

| Método | Rota | Função |
|---|---|---|
| GET | `/erp/` e `/erp/inicio` | Entrada: escolha de módulo |
| GET/POST | `/erp/entrar`, `/erp/sair` | Login por sessão |
| GET | `/erp/health` | Health check |
| GET | `/erp/lancar` | Lançamento (categoria-first, rateio por obra) |
| GET | `/erp/titulos` | Solicitações de pagamento |
| GET | `/erp/confirmar` | Fila de aprovação, com as críticas destacadas |
| GET | `/erp/pagamentos` | Agenda, baixa em lote, Pix |
| GET | `/erp/prestacao` | Fundo fixo e cartão de crédito |
| GET | `/erp/empreitas`, `/erp/locacoes` | Contratos, medições e locações |
| GET | `/erp/conciliacao` | Conciliação linha a linha por conta |
| GET | `/erp/receber` | Títulos a receber e medições |
| GET | `/erp/relatorios` | Totais por 8 dimensões, DRE gerencial, CSV |
| GET | `/erp/importar` | Importador (Pipefy, OFX, planilhas) |
| GET | `/erp/obras` | Módulo Obras: contrato, aditivos, fases, tributação |
| GET | `/erp/dc`, `/erp/colaboradores` | Módulo Pessoal |
| GET | `/erp/configuracoes` | Plano de contas, operadores, migrações, auditoria |
| GET | `/erp/meu-cadastro` | Dados do próprio operador |
| GET | `/erp/anexo/<id>` | Serve anexo guardado **no banco** (não no Dropbox) |

⚠️ **Anexos do ERP não vão para o Dropbox.** Comprovantes, notas e documentos
ficam no Postgres, comprimidos — decisão consciente, diferente do resto do
monorepo (§6.2). Ao mexer em anexo do ERP, não procure `storage.py`.

### 5.13 Ponto eletrônico (sem prefixo — as rotas já trazem `/ponto`)

Ponto eletrônico próprio (REP-P, Portaria 671/2021), substituto do Mobponto.
Detalhe completo em `app/apps/ponto/README.md`. Fase 1 (03/10/2026): schema,
API e importadores — sem tela.

| Método | Rota | Credencial | Função |
|---|---|---|---|
| GET | `/ponto/health` | — | módulo no ar, fuso, chave, migrações pendentes, fotos na fila |
| POST | `/ponto/api/dispositivo/registrar` | — (teto por IP) | celular entra como PENDENTE e recebe o token dele |
| POST | `/ponto/api/marcacao` | token do aparelho ou `X-API-Key` | a batida (cerca, NSR, hash encadeado, foto) |
| GET | `/ponto/api/marcacoes` | `X-API-Key` | marcações por período/CPF/obra/status (até 62 dias) |
| GET | `/ponto/api/colaboradores`, `/ponto/api/obras` | `X-API-Key` | cadastros, lidos do ERP |
| GET/POST | `/ponto/api/dispositivos[...]` | `X-API-Key` | fila de aparelhos; aprovar, bloquear, autorizar |
| POST | `/ponto/api/ajustes` | `X-API-Key` | pedido de ajuste com justificativa |
| GET | `/ponto/api/recusas` | `X-API-Key` | batidas recusadas e o motivo |
| GET/POST | `/ponto/api/admin/migracoes`, `/migrar`, `/fotos/enviar-pendentes` | `X-API-Key` | migrações do schema `ponto`; fila de fotos para o Drive |

**Fase 2 (03/10/2026):** a GESTÃO é o módulo **Ponto** do menu do ERP
(`/erp/ponto`, `/erp/api/ponto/*`, rotas em `ponto/gestao.py`, ações
`ver_ponto` · `tratar_ponto` · `aprovar_afastamento` · `fechar_competencia` ·
`configurar_ponto`), e o colaborador usa o **Meu ponto** em `/ponto/app`
(CPF + PIN criado com código por WhatsApp). Ver `ponto/README.md`.

**QR Code e mosaico (migração 003 do ponto, 03/10/2026):** no tablet da obra a
pessoa se identifica por **CPF ou QR Code** (câmera sempre ligada, foto tirada
sozinha; sem foto, a batida vai para análise). O QR vai para o WhatsApp da
pessoa e troca a cada 7–14 dias, por uma **fila com ritmo** (`ponto.envios`:
30–90 s entre mensagens, 40/hora, 200/dia, seg.–sáb. 7h30–17h30) — a API de
WhatsApp da casa não é a oficial. O envio automático nasce **desligado**.
Mosaico de fotos por obra (opcional; obrigatório com responsável) e alertas de
fraude por foto. **Primeira biblioteca de navegador do ponto:** jsQR (Apache
2.0), servida pelo próprio módulo (`ponto/static/jsQR.js`), sem CDN.
**Desde 04/10/2026 a cerca BLOQUEIA** (decisão do dono): a obra da batida é a da
cerca em que o aparelho está, e fora de todas a batida é recusada — por obra dá
para voltar ao jeito antigo (ANALISAR). Obra sem coordenada no ERP não bloqueia.
**Base de pessoas, desde 04/10/2026: o Registro de Colaboradores** (a cópia em
`analisesps.colaborador`), com o cadastro do ERP de reserva — ver §9.

**Cadastros são do ERP**: o ponto lê `obras` e `colaboradores` e guarda só o que
o ERP não tem (raio da cerca, jornada, aparelhos, marcações). **Foto vai para o
Google Drive** pela rotina de anexos do ERP (`erp/core/documentos/drive.py`,
importada); no banco fica só a ficha. **Juntar na `main` publica**, e o módulo
precisa de `PONTO_API_KEY` no Render e da migração aplicada depois do deploy.

---

## 6. Recursos externos

### 6.1 Planilhas Google Sheets

| ID | Nome | Função |
|---|---|---|
| `1lrP1HOvwqyXiVdP2kuTgG7sJjl2QXl0WT4lwkd392DA` | **Registros de SP** (SPsBD) | Fonte da verdade das SPs. **~52k linhas** na aba `SPsBD` (cuidado com memória!). Abas: `Log`, `SPsBD`, `SPsAgendar`, `LogBaixaBradesco` (controle de duplicatas do baixabradesco). Acessada por `atualizaspbotao` e `baixabradesco`. Mapa de colunas da SPsBD documentado em `baixabradesco/sheets.py::row_to_sp_record` (A=ID ... AK=Conta Pagamento). |
| `1C7MWQmr5uFGWuJ18osUNDapiojVXzQ_GxMMDQqxPsBk` | **Base Bancos** | Aba `BaseBancos`: mapa conta bancária → código Omie/Pipefy. Usada pelo `baixabradesco`. |
| `1em1QlCKx1MeleAUqUi3hbpH2Z69p2wyVlNlHMg76-N0` | **Análise de Pagamentos** | Planilha de operação. Existem 5 cópias estruturalmente idênticas, uma por operador. |
| `1PvecWVPcqMmj1o056ZErevt0cjna6ggz48uNFTahu_M` | **SS Espelho** (Suprimentos) | Origem das abas SSEspelho, SSEspelhoRecebidos, SSEspelhoCotações, SSEspelhoRecebimentoPedidos |
| `1JKhvjAUlTuqt2yMbqZNnzk4IGJ57Cx0MwMU4hGH_ajY` | **Registros de Cotação** | Origem da aba Registros |

⚠️ **Outras Análises** (4 cópias da Análise de Pagamentos): IDs ainda a registrar.

⚠️ **Service Account email:** preencher (formato `xxx@xxx.iam.gserviceaccount.com`). Necessário pra confirmar permissões em planilhas novas.

### 6.2 APIs externas

| API | Uso | Módulos |
|---|---|---|
| **Omie** | Cadastro/atualização de títulos a pagar | `atualizaspbotao`, `baixabradesco` |
| **Pipefy** | Movimentação de cards, criação de SPs | `atualizaspbotao`, `baixabradesco` |
| **Z-API** | Envio de WhatsApp (único provedor; bloqueia quando o volume sobe) | `notificador.py` (ERP, ponto, analisesps, processarnovasp), `chatbot`, `validasp`, `baixabradesco`, `emissaonf`, `telegram` (aviso de cadastro) |
| **Dropbox** | Armazenamento PDFs | `pdf_processor`, `chatbot`, `baixabradesco`, `app.py` legado |
| **Google Drive** | Armazenamento PDFs | `pdf_processor`, `email_financeiro` |
| **OpenAI** | Leitura de documento (foto/PDF), sugestão de categoria, leitura de contrato | `erp` |
| **Receita Federal (CNPJ)** | Consulta no cadastro do fornecedor; trava BAIXADA/INAPTA | `erp` |
| **Telegram** | Aviso de título pago, com comprovante | `erp` (via `notificador.py`), `telegram` |

### 6.3 Banco de dados

⚠️ Esta seção mudou com a chegada do ERP. Antes dele valia "não há banco
estruturado"; hoje convivem três situações **diferentes** no mesmo serviço:

- **ERP → Postgres no Render (`erp-db`).** Banco relacional de verdade, 48
  tabelas, acessado via SQLAlchemy por `app/apps/erp/db/database.py`. É a fonte
  da verdade do ERP: títulos, obras, fornecedores, plano de contas, auditoria e
  também os **anexos** (guardados como bytes comprimidos, não no Dropbox).
  Schema evolui por migrações `.sql` numeradas (§3.8).
- **Demais módulos → planilhas Google + `data/links.json`.** Nada mudou:
  `atualizaspbotao`, `baixabradesco` e companhia continuam com a SPsBD como
  fonte da verdade. **O ERP não lê nem escreve nessas planilhas** — são dois
  mundos, ligados só pelo importador do Pipefy e pelo trabalho de migração.
- **Postgres externo (Neon/Supabase)** — foi planejado só para a Evolution API,
  que nunca foi instalada (removida em 05/10/2026). Não existe.

O "considerar Supabase pro app no futuro" foi respondido pelo caminho: o ERP
resolveu com Postgres no próprio Render.

---

## 7. Diretrizes pra adicionar novo módulo

Pra criar um novo blueprint (ex.: `sync_logs`):

1. Criar pasta `app/apps/sync_logs/`
2. Arquivos mínimos:
   - `__init__.py` → `from .routes import bp`
   - `routes.py` → cria `bp = Blueprint('sync_logs', __name__)` e rotas
3. Reusar credenciais Google de `GOOGLE_CREDENTIALS_BASE64`.
4. Auth via secret próprio (ex.: `SYNC_LOGS_SECRET`).
5. Registrar em `app/main.py`:
   ```python
   from app.apps.sync_logs import bp as sync_logs_bp
   app.register_blueprint(sync_logs_bp, url_prefix="/api/sync_logs")
   ```
6. Não precisa mexer em `requirements.txt` se usar só libs já instaladas.
7. **Seguir as regras de memória do §3.7** (instância de 4 GB desde 15/10/2026 — continua sendo o recurso escasso).

⚠️ **Isto vale para módulo de integração** (recebe payload, fala com API/planilha,
devolve JSON). Se o que você quer é uma **área nova do ERP** — Suprimentos,
Agenda, Contratos —, não crie blueprint novo: entre pelo `erp`, acrescentando um
módulo na constante `MODULOS`, a regra em `core/<dominio>/` e a migração em
`scripts/migracoes/`. O ERP tem navegação, login, permissão e auditoria próprios;
um blueprint paralelo ficaria fora de tudo isso.

---

## 8. Diretrizes pra Claude em conversas futuras

Quando eu pedir nova feature ou adaptação:

1. **Antes de codar**, considere o que já existe (este documento + arquivos do
   knowledge base do Project). Não duplique.
2. **Reuse padrões** — credenciais, blueprint, formato de erro, logging.
3. **Não introduza novas envvars** sem motivo claro. Reusar as existentes
   sempre que possível.
4. **Não introduza novas dependências** sem avisar.
5. Se faltar info crítica, pergunte UMA vez objetivamente e siga.
6. Português BR em respostas, comentários e logs. Inglês em código.
7. **Foco em deltas:** se for adicionar módulo, mostrar só o módulo novo + a
   linha a adicionar em `main.py`. Não regerar arquivos que não mudaram.
8. **Lembrar:** plano Render pago → serviço não hiberna. Estado persistente
   entre requests ainda deve ir pra planilha auxiliar ou Postgres externo.
9. **Memória é o recurso escasso** (4 GB desde 15/10/2026, eram 2 GB; histórico de OOM — ver §9). Aplicar
   sempre as regras do §3.7.
10. **Se o assunto for o ERP, leia antes `app/apps/erp/ROTEIRO.md`.** É o
    backlog vivo do módulo, dividido em entregue / em andamento / fila, com os
    princípios que valem para tudo ("amplitude, não recorte"; "nada sem
    categoria, nada sem obra"; "dedutibilidade é do documento") e uma tabela de
    decisões já tomadas. Este CONTEXTO diz como o ERP é feito; o ROTEIRO diz o
    que falta e por quê. Ao entregar um item de lá, marcar `[x]` com o commit.

---

## 9. Histórico de decisões arquiteturais

**21/12/2026 — a tela de saúde mostrava O DOBRO do consumo de memória, por dois
meses** (`app/apps/erp/core/comum/saude.py`). O teto do plano estava escrito fixo
como 2048 MB e **a instância do Render tem 4 GB desde 15/10/2026**: o relatório
de 21/12 dizia "33,5% · pico de 88%" onde o real era **17% e 44%**, e o aviso de
memória disparava na metade do caminho — num sistema cujo pior incidente foi um
OOM (julho de 2026), mostrar memória inflada é o caminho para a decisão errada.
Agora o teto vem de `ERP_MEMORIA_TETO_MB` (padrão 4096), então uma mudança de
plano se acerta no Render sem publicar nada.

⚠️ **Por que durou dois meses, e esta é a parte que vale guardar:** o defeito
estava escrito neste próprio arquivo desde outubro, E HAVIA UM TESTE VERDE
AFIRMANDO O NÚMERO ERRADO (`assert m["teto_mb"] == 2048`). ⚑ **Teste que repete
a constante do código não protege nada — ele CONGELA o defeito.** O que um teste
tem de travar é a relação com o mundo: hoje ele exige que o teto seja pelo menos
o plano de verdade, e explica no texto o que fazer se o plano mudar. Mesma
família do alarme de lentidão que achava que eram 4 linhas sendo 6.

⚑ **E o relatório passou a dizer "pico deste processo"**: o pico é o máximo desde
que o processo subiu (`VmHWM`) e zera a cada reinício — a cada 5.000 acessos e a
cada publicação. Pico alto em processo de 20 minutos é mais grave que o mesmo
pico em processo de um dia, e sem essa palavra os dois se parecem.

**21/12/2026 — RE-TENTATIVA DENTRO DE RE-TENTATIVA NÃO SOMA, MULTIPLICA**
(descoberto no ProcessarNovaSP; a lição vale para o repositório inteiro). O
segundo aperto do dia: cinco chamadas de `/api/processarnovasp/executar` tomaram
**cinco das seis linhas de atendimento** da web, a mais velha por 13 minutos
(778 s), deixando uma linha para a empresa toda (nada caiu — o ponto e o diário
responderam por ela). A causa principal não estava no log, e sim no código:
o `com_retry` daquele módulo tenta **5 vezes**, e cada chamada que ele faz ao
Google **já insiste 6 vezes por dentro**, no patch global do gspread. ⚑ **As
duas camadas se multiplicam: até 30 tentativas para UMA leitura**, com esperas
de até 65 s nas duas — minutos por leitura, e são várias por SP. Nenhuma sabia
da outra. **Ao embrulhar uma chamada que já tem insistência própria: ou se tira
uma das duas, ou as duas compartilham um prazo.** Consertado com o mecanismo
criado no mesmo dia (`gspread_retry.prazo`), que agora as DUAS camadas leem;
mais a recusa de chamada repetida da mesma SP (409, que o botão tinha desde
13/11 e esta rota nunca teve) e o compartilhamento das leituras de aba inteira
entre SPs simultâneas. Números, custo e o que ficou de fora em
`app/apps/processarnovasp/HISTORICO.md`.

⚠️ **E o buraco de processo que isto expôs:** o ProcessarNovaSP existia desde
maio de 2026 **sem `HISTORICO.md` e sem linha na tabela de áreas do
`CLAUDE.md`** — nenhum chat era mandado ler coisa alguma antes de mexer nele.
É parte da razão de o mesmo defeito do botão do Pipefy ter sobrevivido meses aqui
depois de consertado lá. O histórico foi criado em 21/12/2026; a linha na tabela
é decisão do dono, porque muda como ele organiza os chats.

**21/12/2026 — as re-tentativas do Google podem ter PRAZO, e por padrão não
têm** (`app/apps/emissaonf/gspread_retry.py`, arquivo que TODOS os apps que
falam com planilha usam, porque o patch é instalado na classe do gspread
quando o monorepo sobe). Continuação do travamento do mesmo dia: a camada de
re-tentativas insiste 6 vezes dormindo até 65 s entre elas, o que é o
comportamento **certo** para trabalho de fundo (emissão de nota, baixa de
comprovante, ponto) e **errado** dentro de um pedido da web, onde segura uma
linha de atendimento. Agora existe `with gspread_retry.prazo(60):` — dentro do
contexto, a espera que não cabe no prazo simplesmente não acontece e o erro do
Google sobe na hora. ⚑ **É opcional: fora do `with`, nada mudou para ninguém**,
e há teste guardando isso. ⚠️ **O prazo é guardado na classe do gspread, não
numa variável do módulo**, porque este arquivo é alcançável por dois nomes no
monorepo (`gspread_retry` e `app.apps.emissaonf.gspread_retry`) — duas cópias
com variáveis separadas dariam falha silenciosa. Quem usa até agora: o botão do
Pipefy — a etapa da planilha de cálculo com 60 s e o botão inteiro com teto de
180 s, porque as outras etapas dele também falam com o Google. O
ProcessarNovaSP tem o mesmo problema e **não** foi mexido (outra área). Detalhes e números em `app/apps/atualizaspbotao/HISTORICO.md`.

**21/12/2026 — o alarme de lentidão achava que eram 4 linhas, e são 6 desde
30/11/2026** (`app/lentidao.py`, arquivo compartilhado por todas as áreas). Ele
disparava na QUARTA linha de atendimento, com duas ainda livres, e escrevia
"AS 4 LINHAS OCUPADAS" listando SEIS pedidos. ⚠️ **Isso levou a conclusão errada
na investigação do travamento do mesmo dia** — por alguns minutos se acreditou
que o sistema tinha menos capacidade do que tem. Corrigido para 6, e agora há
**teste que lê o `--threads` do Procfile e compara** (`tests/
test_atualizaspbotao_fila_da_planilha.py`): número que mora em dois lugares
separa-se sozinho, e quem avisa passa a ser o teste, não a próxima emergência.
⚑ **Ao mudar `--threads` no Procfile e no Start Command do Render, mudar
`LENTIDAO_LINHAS` também** — ou o teste reprova, de propósito.

**21/12/2026 — a fila da planilha do botão do Pipefy ganhou prazo, e o
travamento que motivou isso parou a empresa.** O Google respondeu 503; cada
leitura insiste 6 vezes esperando até 65 s; achar vaga custa 5 leituras; e tudo
isso rodava com a tranca global na mão, **pedida sem prazo nenhum**. Resultado:
uma SP presa 19 min 20 s, as outras empilhadas atrás, **as seis linhas de
atendimento tomadas e o sistema inteiro parado** — só reiniciar soltou.
⚑ O prazo (`LOCK_WAIT_S`, 30 s, ajustável por `ATUALIZASP_ESPERA_FILA_S`) já
estava escrito no arquivo e nunca tinha sido ligado. Ele não acelera quem segura
a tranca: troca seis linhas mortas por uma. **A causa raiz continua de pé** — a
SP segura uma linha de atendimento da web do começo ao fim, em vez de responder
ao Make na hora e trabalhar por trás. Detalhes e números em
`app/apps/atualizaspbotao/HISTORICO.md`.

**20/12/2026 — `signxml` fixada em 5.3.1 (atravessa áreas: `requirements.txt`; a área é a Emissão de
NFS-e).** A conferência do GitHub ficou VERMELHA a partir de 19/12/2026 ~19h, com 21 testes da emissão
falhando, sem ninguém ter mexido na emissão. A causa: a `signxml` 5.5 saiu e passou a recusar assinatura
SHA1 (*"SHA1-based algorithms are not supported for signing"*) — e o padrão da NFS-e (nacional e ABRASF)
EXIGE RSA-SHA1. O `requirements.txt` não fixava versão, então o GitHub e **cada publicação no Render**
instalam a mais nova. ⚠️ **Provável que a emissão de nota em produção tenha parado** desde a primeira
publicação depois disso (BaixaBradesco, 19/12 ~19h) — não dava para conferir daqui. Testado à parte:
5.3.1 assina; 5.5.1 recusa, com qualquer versão da `cryptography`. Descoberto pelo chat ERP · Financeiro
ao ir publicar. **Lição:** biblioteca que assina ou transmite documento fiscal não fica sem versão.

**20/12/2026 — área nova: Robô Bradesco V3.** Pedido do dono, para tratar num chat só o
robô que agenda pagamentos no Bradesco pela VM e o botão **Agendar Banco** do Análise de
SPs. O código do robô mora no **Dropbox** (é de lá que a VM roda), não neste repositório;
a memória fica em `app/apps/robo_bradesco/` (`README.md`, `HISTORICO.md`). O lado do
sistema é `app/apps/analisesps/agendar_banco.py`, que passa a ser desta área. Linha nova
na tabela de áreas do `CLAUDE.md` e na mensagem de abertura. Chats na nuvem não alcançam o
Chrome da VM (a extensão só está no chat do Claude desktop do dono).

**18/12/2026 — o conector entrou no ar e foi LIGADO.** A chave
(`CONECTOR_SECRET`) foi criada no Render pelo dono e o conector personalizado foi
adicionado no Claude dele, apontando para
`https://aplicacoes.bwsconstrucoes.com.br/conector/mcp`. ⚠️ **O endereço NÃO leva
`/erp`** — o balcão é blueprint irmão do ERP, não rota de dentro dele; com `/erp`
responde 404. Na tela do Claude: método de login **"API key"**, com a chave crua e
**"Authorization: Bearer"** em *Send as* (o próprio Claude acrescenta a palavra
`Bearer`; não se digita cabeçalho à mão).

**18/12/2026 — este repositório pode CONFERIR A PRODUÇÃO de dentro do chat.**
O host `aplicacoes.bwsconstrucoes.com.br` foi liberado na rede do ambiente
padrão da nuvem (aprovado pelo dono), então **qualquer chat de qualquer área**
consegue bater numa rota do sistema no ar e ver o que ela responde. Antes só
dava para ler código e supor. ⚑ Isso NÃO dá acesso a dado: o ERP continua
exigindo login e o chat não tem usuário nem chave — serve para diagnóstico
("esta rota existe?", "está recusando certo?", "a versão no ar é a de hoje?").
Foi assim que se provou, em 18/12, que o balcão tinha subido e que o endereço
com `/erp` estava errado.

**17/12/2026 — nasceu o CONECTOR: um balcão de consulta do ERP para a IA
(`app/apps/conector/`, blueprint novo em `app/main.py`).** Pedido dele: ele
precisava "disponibilizar informações de cadastro" para perguntar ao Claude, e
o jeito antigo era o Pipefy espelhado numa planilha ("consulte a planilha
tal"). ⚑ **A decisão de arquitetura foi NÃO espelhar**: espelho é o que o ERP
está substituindo, gasta cota do Google e cria uma segunda verdade. O balcão
consulta o banco na hora. Fala o protocolo de conector do Claude (MCP sobre
HTTP) em `/conector/mcp`, com três ferramentas de LEITURA — obra (por código,
nome, **CNO** ou CNPJ), colaborador (nome ou CPF, com a obra do cadastro **e**
as obras onde bateu ponto, com dias em cada) e quem está na obra pelos dois
lados. ⚠️ **A porta é uma chave só**: `CONECTOR_SECRET`, no padrão
`<MODULO>_SECRET`; sem ela o balcão responde 401 a tudo, e não há modo sem
senha. Salário e dados bancários só saem quando a pergunta pede o cadastro
completo. As 20 perguntas do catálogo (`core/perguntas/`) ficaram de fora
porque calculam resposta conforme QUEM pergunta, e o balcão não tem operador
logado — ligar isso exige decidir como qual operador ele responde.

**15/12/2026 — a tela de Saúde passou a medir HORA A HORA, a ler as consultas
mais pesadas do banco e a gerar relatório em texto (migração 150).** Pedido
dele depois de ver a tela num instante de pouco movimento: a média do DIA
esconde a hora que dói. A tabela `saude_horas` guarda 24 linhas por dia
(~500 KB/ano) com o movimento e o **pico de conexões** de cada hora; as
consultas pesadas vêm de `pg_stat_statements` e mostram o sistema inteiro, não
só o ERP. O relatório sai em texto puro (`/erp/api/saude/relatorio`) porque o
destino é uma conversa. ⚠️ Achado no caminho: **o servidor roda em UTC**, três
horas à frente de Fortaleza — a medição por hora sairia deslocada e nenhum
teste pegaria, porque o número estava certo e o rótulo é que mentia. A saúde
agora conta as horas e os dias pelo fuso `America/Fortaleza`.

### 15/12/2026 — as linhas com o banco eram 10, e a trava era NOSSA (atravessa áreas)

O dono mandou o log do Render num pico de almoço. O que ele mostrou:

> `AS 4 LINHAS OCUPADAS: GET /analisesps/solicitacoes há 84 s; há 79 s; há 39 s; há 10 s`

e, meia hora depois, **37 pedidos acima de 3 s em 39 segundos**, todos do
ponto. Batida de tablet levando **7,3 s** e **8,8 s** sem defeito nenhum no
ponto: ele estava na FILA.

⚠️ **O NÚMERO QUE FECHOU O DIAGNÓSTICO** veio do painel do banco no Render:
**limite de 100 conexões, uso real parado em 12 a 18 o dia inteiro** — e o
sistema se amarrando em **10** (`pool_size=5` mais 5 de folga). Uma central
de 100 ramais com 10 habilitados, dividida por ERP, ponto, Análise de SPs,
Painel, chatbot, trabalhos de fundo e relógio. E há rota que toma DUAS de uma
vez (`ponto/app_documentos.py` abre a conexão do ponto e, com ela aberta,
pede a do ERP).

**Quando as 10 acabam, o pedido seguinte NÃO dá erro: ele ESPERA**, segurando
uma das 6 linhas de atendimento do gunicorn. O sintoma é exatamente o que ele
vinha descrevendo desde 31/10: tudo lento ao mesmo tempo, CPU e memória
tranquilas.

**O que mudou:** o pool passou a **20** (10 fixas + 10 de folga) e virou
**ajustável pelo ambiente** — `ERP_POOL_CONEXOES`, padrão 10, com piso 2 e
teto 50. O teto existe porque número absurdo ali derruba o BANCO, não o ERP.
Ajustável porque o número confortável depende do PLANO do banco, que muda sem
passar por código.

⚑ **O QUE ISTO RESOLVE E O QUE NÃO, e a distinção é a parte importante:**
acaba com a fila POR CONEXÃO. **Consulta lenta continua lenta** — com 20
linhas cabem 20 consultas lentas ao mesmo tempo. O alívio é de quem só queria
uma coisa rápida e estava na fila atrás delas. As causas de verdade ficaram
registradas e foram despachadas para os chats das áreas:

| O quê | Quanto | Área |
|---|---|---|
| `INSERT analisesps.sp_fiscal` | **979.271 chamadas** para gravar **582 linhas** | Análise de SPs |
| busca livre das Solicitações | até **8 varreduras completas** por busca (concatena 10 colunas, inclusive `analise_ia TEXT`) | Análise de SPs |
| `SELECT ... information_schema.columns` | **574.251 chamadas**, 23m48s (é o `tem_coluna` do ponto) | Ponto |
| `SELECT DISTINCT obra_id FROM ponto.marcacoes` | **0,4 s por chamada**, 41m49s | Ponto |
| `/app/api/eu` | uma consulta **por obra**, e lista as obras duas vezes | Ponto |
| `INSERT INTO painel.fato` | **1,5 milhão** de inserções uma a uma, 33 min | Painel OMIE |

**E a tela de Saúde ganhou o medidor** (`core/comum/saude.py`, função
`conexoes`): quantas o banco aceita, quantas estão abertas nele, quantas o
nosso pool reserva e quantas estão ocupadas agora — com aviso aos 80%. Antes
disso não dava para ver nada disso sem entrar no painel do Render, e o
diagnóstico de 31/10 ficou um mês e meio sendo suposição.

⚠️ **Decisão de plano, do dono, no mesmo dia:** o banco era `Basic-256mb`.
Com 256 MB, 20 linhas era o teto confortável — cada conexão consome memória
do lado do banco. Ele optou por subir o plano (1 GB), o que torna 20
tranquilo e dá cache de verdade para as tabelas quentes.

### 13/12/2026 — a ponte própria do WhatsApp entra no serviço (atravessa áreas; em ramo)

Pedido do dono: largar o Z-API e conectar números de WhatsApp pelo próprio sistema
(detalhe em `app/apps/mensageria/HISTORICO.md` e no README da mensageria). O que
encosta em arquivo compartilhado:

- **`requirements.txt`**: dependência nova, `neonize==0.12.4` (motor do WhatsApp em
  Go, ~20 MB, importado só quando um número conecta; precisa da `libmagic` do
  sistema). Conferido: instala junto com o resto sem conflito (`pip check` limpo).
- **`gunicorn.conf.py`**: gancho `post_worker_init` liga a ponte (só com
  `PONTE_WHATSAPP=1`); o `worker_exit` a derruba antes do cronômetro de saída.
  Nenhum parâmetro do comando mudou.
- **`app/main.py`**: o endereço `/ponte/…` entra por importação protegida, como o
  painel e o ponto.
- **`app/apps/zapi_base.py`** (novo): o único lugar que decide se "o Z-API" é o
  Z-API ou a ponte. Os cinco clientes do Z-API (notificador, chatbot, baixa
  Bradesco, ValidaSP, emissão de NFS-e) passaram a perguntar a ele — uma linha em
  cada. Sem `ZAPI_BASE_URL`, o endereço é o mesmo de antes.
- **`tests/conftest.py`**: a `neonize` traz a `linkpreview`, que instala no Python
  uma pasta `tests` com `__init__.py` — e ela tomava o lugar da nossa (~600 testes
  com "No module named tests.conftest", aqui e no GitHub). O `conftest.py` agora
  afirma que `tests` é a pasta do repositório.
- **Migração 147** e o schema `ponte_sessoes`, que a biblioteca preenche sozinha
  (exceção cercada à regra das migrações numeradas).

### 10/12/2026 — o limite da conferência do GitHub subiu de 15 para 25 minutos (atravessa áreas)

A suíte passou de 13 minutos de testes, e a rodada da publicação `2416e96c` foi interrompida
pelo limite de 15 minutos sem acusar falha nenhuma — e rodada interrompida não diz se algo
quebrou. `.github/workflows/testes.yml` passou a `timeout-minutes: 25`, com a autorização do dono.
Nenhum código do sistema mudou. Se voltar a encostar no limite, olhar o que está deixando a suíte
lenta antes de subir de novo.

### 09/12/2026 — a receita do banco de teste criava o banco sem idioma (atravessa áreas)

O `CLAUDE.md` mandava criar o Postgres de teste com `initdb --no-locale`. Isso o deixa sem idioma
(e, sem `-E UTF8`, em ASCII): "JOÃO" e "joão" não batem, e dois testes do cadastro pela planilha
(`test_ponto_registro_banco`) falhavam no chat e não no GitHub — o chat do Ponto chegou a suspeitar
de defeito de outra área. Conferido com um banco criado em `C.UTF-8`: os 7 testes passam, e a suíte
inteira também. A receita passou a `-E UTF8 --locale=C.UTF-8`, com a autorização do dono. Nenhum
código mudou.

### 08/12/2026 — a chave de segredos e a biblioteca que ficou rígida (atravessa áreas)

⚠️ **Achado por acaso, e tinha risco de produção.** Três testes garantiam que
aspas em volta de `ERP_CHAVE_SEGREDOS` e lixo colado no fim **não
atrapalhavam**. Era verdade com a `cryptography` **50**, que ignorava o que
não fosse do alfabeto e parava na "=" do fim. O GitHub já instala a **51**,
que recusa — e o `requirements.txt` **não fixa a versão**, então o Render
pega a 51 na próxima reconstrução do serviço.

**O que ia acontecer sozinho:** chave colada com aspas no Render (coisa comum
ao copiar e colar) e o cofre parando de abrir numa reconstrução qualquer, sem
ninguém mexer em nada. O sintoma seria senha de e-mail e token de emissão de
nota deixando de funcionar, com a causa escondida num detalhe invisível de
uma variável de ambiente. Dá para conferir sem ver o valor, em
**Configurações › Chave de segredos**.

**O conserto foi na ORIGEM, não no teste:** `core/comum/segredos.py` agora
limpa o que veio antes de usar — espaço, um par de aspas, e o que passar dos
44 caracteres. Chave CURTA continua recusada (limpeza não completa o que
falta), e o diagnóstico passou a medir a chave já limpa, senão diria "a chave
tem 46 caracteres" para duas aspas que o próprio sistema tira.

⚑ **A ordem das tentativas é de propósito:** o pedaço exato de 44 vem ANTES do
texto inteiro, para a 50 e a 51 usarem exatamente a mesma chave — o sistema
não pode mudar de comportamento numa reconstrução.

**A versão da biblioteca NÃO foi fixada**, de propósito: congelar
`cryptography` congela correção de segurança junto. O conserto tira o risco
em vez de adiá-lo.

⚑ **E a lição que vale além deste caso:** teste que passa porque uma
biblioteca é TOLERANTE não está testando o sistema — está testando a
biblioteca. Os três antigos olhavam o resultado final; os novos olham o TEXTO
que o sistema entrega ao cofre, e não dependem de versão nenhuma.


### 07/12/2026 — A `main` está vermelha porque vários testes de banco DEPENDEM DA DATA DE HOJE (atravessa áreas)

> ✔ **RESOLVIDO em 07/12/2026, à tarde** (chat de Obras, a mando do dono:
> *"conserta e publica"*). Os quatro vermelhos desta rodada eram do PONTO e
> **nenhum tinha data fixa** — todos usavam "os últimos dias úteis antes de
> hoje". O que faltava era a segunda metade da regra: **nem todo dia útil é
> igual.** A escala da obra é 9 h de segunda a quinta e mais curta na SEXTA,
> então as mesmas batidas numa sexta viram hora extra e o dia muda de lista;
> e a folha fecha por COMPETÊNCIA, não pelo mês do calendário (do dia 26 em
> diante o dia já é do mês seguinte). Os consertos foram **nos testes** —
> nenhuma regra do Ponto mudou. A lição virou seção no `CLAUDE.md`: *data
> relativa não basta; pergunte de que TIPO de dia o teste precisa.* Detalhe
> em `app/apps/ponto/HISTORICO.md`, 07/12/2026.


Correção de um diagnóstico meu de 28/11, que dizia "ou são instáveis ou
dependem do ambiente". **São dependentes do calendário**, e a prova é a lista
de falhas mudando sozinha entre duas rodadas do MESMO código:

| Rodada | Falhas reais |
|---|---|
| 28/11 (sábado) | 2 de `test_relatorios_especie_banco.py` + 2 do ponto |
| 07/12 (segunda) | `test_contabilidade_e_agente.py`, `test_paginacao_banco.py`, `test_ponto_fechamento_calendario_banco.py`, `test_ponto_relatorios_banco.py` + 2 do ponto. **As duas de `relatorios_especie` passaram.** |

O sinal mais claro está em `test_ponto_relatorios_banco.py::test_faltas_sugeridas_no_desligamento_vem_do_espelho`:
o valor ESPERADO por ele mudou de `['2026-11-23','2026-11-24']` para
`['2026-11-30','2026-12-01']` entre as duas rodadas. Ou seja, o teste calcula a
expectativa a partir de **hoje** — e em alguns dias ela bate com a janela que o
código usa, em outros não. O `test_ponto_fechamento_calendario_banco.py` falha
com `KeyError: '2026-12-04'`, que era a sexta passada.

**Por que isso é pior que teste quebrado:** a bateria fica vermelha e verde sem
ninguém mexer em nada, então a cor para de significar algo — e foi assim que
quatro publicações seguidas passaram sem ninguém notar. Já houve precedente
nesta base: um teste da fila tardia do BaixaBradesco quebrou sozinho dois dias
depois de escrito, por descarte por idade, e foi corrigido em 14/11 para derivar
a data de hoje em vez de fixá-la.

**A regra que vale para teste novo:** data fixa no teste envelhece. Derive de
hoje — e, se a regra sob teste depende de dia útil, feriado ou virada de mês,
**fixe o calendário no teste** (congele a data) em vez de confiar no dia em que
a bateria roda.

**Nada disso é do BaixaBradesco** — a área passou inteira nas duas rodadas. As
áreas donas foram avisadas em 28/11 (chats "erp ponto" e "erp financeiro"); o
aviso falava de instabilidade, e a explicação certa é esta.

### 03/12/2026 — Um teste da Mensageria vermelho na `main`, e o dublê de banco engolindo rotinas do ERP (atravessa áreas)

Achado pelo chat da **Emissão de NFS-e** ao rodar a suíte inteira antes de
publicar. Nenhum dos dois é da emissão, e **nada foi mexido** — registrado aqui
porque atravessa áreas, e o aviso detalhado ficou no histórico de cada uma.

**1. Teste vermelho (Mensageria), e já estava.**
`tests/test_mensageria.py::TestEncaixeNoErp::test_teste_de_envio_valida_canal_e_telefone`
espera 400 e recebe 500. Conferido numa árvore limpa em `origin/main`: falha
igual, sem alteração nenhuma da emissão. A rota `/erp/api/mensagens/teste`
consulta a `mensageria.telegram_cadastros` para decidir se o valor digitado é ID
de Telegram ou telefone; sem banco, `_montar_url()` levanta e a rota devolve 500.
O teste dubla `mdb.disponivel`, mas não `mdb.conexao`. Detalhe e as duas saídas
possíveis em `app/apps/mensageria/HISTORICO.md`, no topo.

**2. O dublê de banco não tem `.mappings()`, e isso esconde rotinas do ERP.**
Não derruba teste nenhum — é pior que isso: derruba em silêncio. Rodando qualquer
teste de tela do ERP aparecem dois avisos,

```
ERP/desligamentos: a virada do dia não rodou
ERP/readmissão: a liberação dos pedidos antigos não rodou
AttributeError: 'ResultadoFalso' object has no attribute 'mappings'
```

porque `desligamentos_do_dia.aplicar` e `pessoal_solicitacoes.liberar_readmissoes_ja_pedidas`
passaram a usar `.mappings().all()` e o `ResultadoFalso` do `tests/conftest.py`
não implementa isso. As duas rodam **antes de toda rota do ERP**, e as duas são
engolidas pelo `except` que registra o aviso. Ou seja: **nenhum teste exercita
essas duas rotinas**, e um erro dentro delas passa batido até produção.

⚠️ **Isto é do chat do ERP**, e o arquivo é compartilhado (`tests/conftest.py`).
Acrescentar `mappings()` ao `ResultadoFalso` é mudança que atravessa áreas —
decidir e medir o estrago é de lá.


### 01/12/2026 — Contar falhas pela linha "FAILED" mente; o código de saída não (atravessa áreas)

Continuação direta da entrada de 28/11 logo abaixo, e pelo mesmo mecanismo:
**a suíte estava vermelha e foi lida como verde.**

A rodada tinha **três falhas** e o contador devolveu **zero**, porque procurava
linhas começando com `FAILED` — e com `-rs` as falhas não saem assim, saem como
bloco na seção `FAILURES`. Só não virou "está verde, pode publicar" porque o
`RC=1` estava impresso ao lado.

⚠️ **A regra que fica, e ela é de uma linha: decida pelo RC.** `RC=0` ou nada
feito. Contar falhas serve para saber QUANTAS; para saber SE, só o código de
saída, que não tem como mentir. Anotado em `CLAUDE.md` › "Antes de commitar".

**As três falhas, para o registro:** uma era ação nova sem tipo de trabalho
classificado (a trava do relatório de uso, funcionando); as outras duas eram
**bombas de calendário já publicadas**, de outras áreas, que estouraram na
virada do mês — ver `app/apps/ponto/HISTORICO.md` e `HISTORICO_PESSOAL.md`.
São a quarta e a quinta desta família nesta base, e todas têm a mesma
assinatura: **nada no código mudou; o tempo passou.**

### 28/11/2026 — A `main` ficou TRÊS publicações vermelha sem ninguém ver, e agora dá para rodar os testes de banco no chat (atravessa áreas)

**O que aconteceu:** as rodadas do GitHub em `1982f5e0` (27/11 18h39, Análise de
SPs), `8d8ec64e` (27/11 19h37) e `f64262a4` (27/11 23h52) falharam, de chats
diferentes, e nenhum percebeu. O mecanismo é sempre o mesmo: o chat roda a
suíte, os testes marcados `banco` são **pulados** por falta de
`ERP_TEST_DATABASE_URL`, tudo fica verde, ele publica e encerra. A rodada do
GitHub — que sobe Postgres de verdade — só responde dez minutos depois.

E o estrago se acumula: **cada publicação nova herda o vermelho da anterior**,
então a cor deixa de dizer qualquer coisa sobre a última mudança.

**As duas falhas de verdade** (as outras eram bibliotecas faltando no ambiente
do chat) estão em `tests/test_ponto_registro_banco.py` e vêm da mudança de
27/11 que fez o cadastro de colaboradores vir do ERP em vez da planilha: a busca
por quem não está no cadastro passou a devolver um motivo novo, e os dois testes
ainda esperam o texto antigo ("ESC RUSSAS", lista vazia). **Área do Ponto /
Análise de SPs — não consertado aqui, de propósito.**

**O que fica, e é a parte reaproveitável:** a máquina do chat não tem Docker,
mas **tem o Postgres 16 instalado** — dá para subir um banco descartável em
três comandos e rodar exatamente a suíte do GitHub. O passo a passo entrou no
`CLAUDE.md`, na seção "Antes de commitar", junto com duas armadilhas na leitura
do resultado (com `-rs` a falha não sai como linha "FAILED"; e o registro do
GitHub é inútil para isso, porque o despejo do log do Postgres no fim enterra o
resultado dos testes).


### 28/11/2026 — A fila do BaixaBradesco fica VISÍVEL na tela de comprovantes (atravessa áreas: BaixaBradesco e Análise de SPs)

**Metade feita, metade pendente.** O dono, no dia em que religou o disparo
automático: *"eu reativei, mas por outro lado não tenho onde ver se tem algo na
fila ou se não tem (…) deveria ter algo na tela de comprovantes. Uma coluna na
própria linha avisando que tava na fila e ainda ia baixar na planilha (…) ou
até forçar a baixa (…) pode ter até um indicador de cada comprovante se foi
baixado no omie e planilha."*

**O problema:** quando o Omie baixa e a planilha não (cota do Google, serviço
reiniciado no meio, linha não encontrada), o robô registra a pendência e ela se
resolve sozinha no disparo seguinte. Só que isso era invisível — para saber,
abrir a planilha e procurar a linha. A pendência parecia perda, e a reação
natural é refazer à mão, que é o caminho mais perigoso.

**FEITO (BaixaBradesco):** `GET/POST /api/baixabradesco/situacao` responde, por
SP, se o Omie confirmou, se há pendência na fila, em qual etapa, com que erro,
quando é a próxima tentativa — e uma frase pronta em português para a coluna.
E `POST /reprocessar-fila {"sps": [...]}` força aquela SP agora, ignorando o
relógio e incluindo o que já desistiu. Contrato completo em
`app/apps/baixabradesco/README.md`.

**PENDENTE (Análise de SPs):** a coluna na tela de comprovantes, o indicador
por comprovante (Omie / planilha) e o botão de forçar. A tela é de lá; o status
da planilha ("Pago") já está no banco do próprio Análise de SPs, então de cá ela
só precisa do que a fila sabe.


### 27/11/2026 — O cadastro de colaboradores passa a vir do ERP; a planilha "Registro de Colaboradores" sai (atravessa Análise de SPs, ponto e ERP)

O dono: *"a planilha já está hoje desatualizada (…) o cadastro é o ERP (…) Se eu já
disse que a planilha já está desatualizada e desativada."*

- A cópia `analisesps.colaborador` CONTINUA, mas quem a enche é o ERP
  (`analisesps/colaboradores.py › atualizar_do_erp`), de 15 em 15 minutos pela tela
  aberta (`tarefas.cadastro_se_preciso`, na pista "cadastro") e pelo botão "Atualizar
  cadastro". Grava só o que mudou; tira quem saiu do ERP (com trava de 50%).
- **Quem lê a cópia passa a ver o ERP sem mexer no código:** as telas de pagamento do
  Análise de SPs, o **ponto** (`ponto/core/registro.py` e `fechamento.py` — nome,
  celular e o ID Fortes) e o **ERP** (`core/diario.py` — cargo; `conferencia_folha.py`).
  A conferência da folha do ERP (`conferencia_folha.py`), que compara ERP × "a cópia da
  planilha", passa a comparar o ERP com ele mesmo — o chat do ERP deve olhar.
- O mapa coluna a coluna (planilha → campo do ERP), confirmado pelo dono, e a regra da
  etapa (Desligado e Cancelado não recebem; Afastado sem alimentação e transporte):
  `app/apps/analisesps/CADASTRO_PLANILHA_X_ERP.md`.
- A coluna `fase` da cópia guarda a ETAPA do ERP ("Concluído", "Desligado"…); a
  `obra_codigo`, a OBRA DE CADASTRO (não a obra atual do ponto).

### 30/11/2026 — DESEMPENHO: as três telas que seguravam o sistema, e 6 threads

O dono: *"eu continuo achando aqui muito lento o sistema como um todo. E
principalmente nessas horas que começa a bater o ponto."* Ele mandou a tela de
**Saúde do sistema**, e ela respondeu melhor que qualquer palpite — inclusive
derrubando o meu, que era "o gargalo é cálculo".

| Rota | Chamadas | Média | Tempo de pista | O que era |
|---|---|---|---|---|
| `api_dados_lancamento` | 234 | 7,3 s | **1.716,9 s** | uma consulta por fornecedor (`f.contas` no laço) |
| `ponto_api_validacoes` | 51 | 14,8 s | 753,2 s | duas consultas por ocorrência (as obras da pessoa) |
| `api_dp_caixa_acao` | 4 | **39,7 s** | 158,7 s | a leitura da caixa de e-mail DENTRO do clique |

Os dois primeiros eram o mesmo defeito em lugares diferentes, e viraram
`selectinload` e `cadastros.obras_de_varias_pessoas`. Medido: **318 → 19**
consultas na tela de Lançar. O terceiro passou a enfileirar na fila que já lia
essa caixa de hora em hora.

**O que a medição ensinou, e vale para a próxima vez:** o tempo do ERP está em
**espera** (IA, Drive, e-mail, banco), não em cálculo. Por isso `--threads`
subiu de 4 para 6 — ver `CLAUDE.md` › Gunicorn, inclusive o teto imposto pelo
pool de 10 conexões. E por isso **a foto da batida não era o problema**: 74 ms
de CPU, 6% de um núcleo no pico das 500 batidas.

⚠️ **A batida nem aparece entre as 25 rotas mais caras.** O que pesa no
horário do ponto (07, 12, 13, 17 e 16 na sexta) é a tela de **validações**, que
o DP abre — não as pessoas batendo.

**Testes em `tests/test_telas_pesadas_banco.py`, e eles contam CONSULTAS, não
tempo:** tempo depende da máquina; consulta, não. É assim que esse defeito não
volta calado.

### 27/11/2026 — AUTORIZAÇÃO: o acesso vem SÓ do perfil cadastrado

⚠️ **A mudança mais larga do dia, e ela tranca gente:** o **cargo deixou de
conceder acesso**. Regra dele: *"se o cara não fez o cadastramento, ponto
final, ele não tem absolutamente acesso a nada, ele é apenas um colaborador
cadastrado (…) até então, absolutamente tudo bloqueado."*

O que sobrou do cargo são duas coisas, e nenhuma é regra de negócio: a rede
para quando **a tabela de perfis não pode ser lida** (banco atrás do código, a
armadilha conhecida deste repositório — §9, 02/09/2026) e as três telas que o
**ADMIN** precisa para consertar o sistema (`PROTEGIDAS_DO_ADMIN`).

⚠️ **Para quem escrever teste com banco:** o `conftest.py` cola um perfil
equivalente ao cargo em quem for gravado sem perfil. Para testar gente **sem**
perfil, grave por SQL direto.

**Veio junto um aperto de escopo:** quem enxerga "só os próprios lançamentos"
abria o detalhe de qualquer obra da empresa — obra não tem autor, e o filtro
dessa pessoa é a autoria. Agora vale a regra que já estava escrita para
registro sem autor: só as obras marcadas no cadastro.

### 27/11/2026 — AUTORIZAÇÃO: quem manda é o PERFIL, e a tela abre para quem tem o trabalho dela

Duas mudanças no mesmo dia, na peça que decide quem entra onde. Relato
completo em `app/apps/erp/HISTORICO_PESSOAL.md`, 27/11/2026.

**1. A tela abre para quem tem o trabalho dela.** Havia **8 telas** que não
abriam para quem tinha justamente o trabalho delas, por **17 marcações**
diferentes — quem podia "Cadastrar e editar colaboradores" não abria Pessoal.
A causa: três caminhos concedem ação (perfil cadastrado, cargo em código,
marcação por pessoa) e só o primeiro passava pela seção, que sempre deu o "só
olhar" junto com o "olhar e mexer". A `ACOES_IMPLICADAS` era escrita à mão e
ficou para trás em 13/09/2026. Agora ela **nasce do catálogo de seções**.

**2. O cargo base deixou de mandar** (*"o cargo base não deveria influenciar em
nada. quem deve mandar é o perfil"*). Quem tem perfil cadastrado tem tudo
decidido por ele, inclusive entrar pelo **portal** ou pelas telas de dentro,
que virou uma **marcação do perfil** (migração 130). ⚠️ Deduzir isso da
permissão não serve: o portal lista colaboradores e abre solicitação ao DP, e
quem é da obra precisa dessas permissões para usá-lo — portal e telas de
dentro são duas PORTAS para as mesmas permissões.

⚠️ **`so_portal(cargo)` não é mais a pergunta** — é
`permissoes.entra_pelo_portal(s, usuario_id, cargo)`, e na guarda
`permissoes.acoes_e_portal`, que responde as duas coisas numa leitura só (sem
ela seriam **duas consultas a mais por página**).

A tela de Operadores foi repaginada no mesmo dia: cadastro em quatro abas,
"o que esta pessoa vê quando entra", e o perfil agrupado **pelo menu do ERP**,
com o nome das telas que cada marcação abre.

### 27/11/2026 — O assistente passa a montar a consulta na hora, contra um MAPA

Decisão do dono, e ela muda o desenho do assistente para TODAS as áreas:

> *"A pergunta que a gente vai fazer é algo meio que infinito. Não tem como ser
> previsto tudo (…) nessa lógica nunca vai funcionar (…) se a gente não poderia
> construir algo dinâmico."*

**O número que deu razão a ele:** o `PERGUNTAS.md` tinha 219 perguntas escritas
e o catálogo respondia 20 — nove por cento, e a distância crescendo, porque
cada funcionalidade nova nasce invisível para o assistente.

**O desenho:** em vez de uma lista de PERGUNTAS, um **MAPA** de visões com as
colunas explicadas em português de negócio e o recorte da pessoa já aplicado
dentro; a IA monta a consulta contra o mapa; travas conferem o SQL antes de
executar. **O catálogo escrito à mão continua** e é tentado primeiro: é exato e
não custa IA.

**Feito só para o PESSOAL** (`core/perguntas/mapa.py`, `consulta.py`,
`na_hora.py`, rota `/erp/api/perguntar/pessoal`). Financeiro, Suprimentos e
Obras seguem só com o catálogo — o mapa de cada uma é o mesmo trabalho, área
por área, e **quem fizer deve seguir este desenho em vez de inventar outro**.

**Entra aqui, e não só no histórico do Pessoal, por três razões:** vale para
todas as áreas; abre um caminho em que **texto de IA vira SQL executado no
banco da empresa** (as travas de `consulta.py` são a defesa, e são de leitura
de texto, não um usuário só-leitura do Postgres — isso fica como o reforço
seguinte); e cria um custo novo de IA por pergunta não catalogada.

⚠️ **O caminho da IA nunca foi exercitado contra um modelo de verdade**: o
ambiente de desenvolvimento não tem chave nem alcance de rede até a OpenAI. O
que tem teste com banco é tudo o que acontece **depois** que ela responde — as
travas, o recorte, a execução, o corte de linhas.

### 26/11/2026 — Tela que serve várias áreas: manda o ASSUNTO, não a tela

Decisão do dono, em resposta a uma dúvida dele próprio: *"o portal normalmente
envolve tudo (…) Se for do financeiro, eu trato no chat financeiro. Se for do
DP, eu trato no chat do DP (…) mesmo que o assunto seja portal. Pode ser dessa
forma?"* Pode — e a regra ficou escrita no `CLAUDE.md`, com a tabela de qual
chat trata o quê, as duas exceções (a MOLDURA da tela e mover código de lugar)
e o que a divisão deixa passar.

**Por que entra aqui, e não só no histórico de uma área:** a regra vale para
toda tela compartilhada (o portal hoje; a tela de início e o `erp_base.html`
amanhã), e muda o comportamento de TODOS os chats.

**O dado que a sustenta:** em 10 dias o `erp_portal.html` foi mexido 18 vezes
por chats diferentes; num único dia, quatro junções da `main` com três chats no
mesmo arquivo — e a tela se juntou sozinha nas quatro. O conflito recorrente é
o histórico da área, não o código.

**O custo conhecido, registrado junto:** ninguém cuida da tela inteira. Em
25/11/2026 a fila de pedidos de acesso ficou um dia invisível em Configurações ›
Operadores — a OUTRA ponta de um caminho que começa em Pessoal. Quem publicou
conferiu só a ponta de cá.

### 26/11/2026 — A folha de diaristas lê o ERP para quem não está na planilha (atravessa ERP e Análise de SPs)

A admissão deixou de ir à planilha (o dono, 25/11/2026). `analisesps/
colaboradores.para_a_folha` completa a cópia da planilha com
`erp/core/cadastros/pessoas.para_folha` (novo filtro `cpfs`): quem não está na
cópia, ou voltou pelo ERP com história mais nova, vem do ERP. A troca total da
fonte segue como decisão do dono. Ver `analisesps/HISTORICO.md`, 26/11/2026.

### 25/11/2026 — Dependência nova: `pillow-heif` (foto de iPhone)

Com o ok do dono: *"foto de iPhone no portal, sim, tem que aceitar também. É
comum o pessoal ter iPhone."* Entrou no `requirements.txt`. Tem pacote pronto
para Linux (não compila nada no Render). O uso fica em
`app/apps/erp/core/comum/fotos.py`: o HEIC vira JPG **na chegada** dos quatro
envios do portal (leitura de documentos, pedido com papéis, devolução assinada,
papel do termo), e o leitor de documentos do ERP (`documentos/leitor.py`, usado
por várias áreas) passa a abrir HEIC na leitura por IA. Sem a biblioteca, nada
quebra: o arquivo segue como veio, como antes.

### 17/11/2026 — Os três logins passam a se enxergar, e a pessoa pede o acesso pelo ponto (atravessa ERP e ponto)

**A pergunta que abriu isto:** *"nós temos ponto, nós temos portal e temos ERP.
Para o ERP ou portal, onde é o login? Como é que eu migro de uma tela para
outra? Como é que eu sei que eu estou no portal?"*

**O mapa, que estava certo em cada parte e errado no conjunto:**

| Tela | Endereço | Entra com | Autenticação |
|---|---|---|---|
| Meu ponto | `/ponto/app` | CPF + **PIN de 6 dígitos** | própria, código por WhatsApp |
| Portal | `/erp/portal` | **e-mail + senha** | sessão do ERP (`ver_erp`) |
| ERP | `/erp` | **e-mail + senha** | sessão do ERP |

Portal e ERP são a MESMA porta. Faltava dizer isso na tela e ligar os dois —
agora o portal se identifica ("Portal da obra"), tem link para `/erp` (só para
quem tem mais que o portal) e o ERP tem o botão "Portal" de volta.

**A decisão de arquitetura:** **o pedido de acesso nasce no ponto, a decisão
continua no ERP.** Motivo: o acesso ao ERP só nasce com e-mail, e o e-mail da
gente de obra o sistema não tem — ninguém pede e-mail para contratar. O DP não
adivinha. A pessoa sabe, e já está autenticada no ponto todo dia.

- **A fila é `public.portal_pedidos_de_acesso`** (migração **108 do ERP**), não
  uma tabela do schema `ponto`. Quem decide é o ERP e o resultado da decisão é
  uma linha em `usuarios` — tabela do ERP. Pôr a fila no ponto obrigaria a
  apertar DOIS botões de migração para uma coisa só funcionar.
- **A regra mora num lugar só**: `app/apps/erp/core/auth/pedidos_de_portal.py`.
  O ponto chama essa função (`app/apps/ponto/core/portal_do_erp.py`) e não tem
  SQL da tabela — duas cópias da mesma regra divergem.
- **`ON DELETE CASCADE` no colaborador, de propósito:** pedido de acesso não é
  movimento da pessoa no sistema, então não pode entrar na lista do que impede
  apagar um cadastro (a regra de 17/11: tem ponto, desliga; não tem, exclui).
- **Criar acesso tem UMA implementação**, `routes._liberar_acesso`. A ficha da
  pessoa e a fila do portal chamam a mesma. Era a cobrança dele do mesmo dia
  sobre os três botões de importar: caminho novo que faz "quase a mesma coisa"
  divergindo em silêncio.
- **Funciona antes do botão da migração.** O ponto pergunta se a tabela existe;
  sem ela, a opção não aparece no menu. Errar para o lado de esconder.

⚠️ **Em aberto, e é alçada dele:** quem libera é **ADMIN** (`gerir_usuarios`),
não o DP. A regra já era essa antes da fila. O efeito prático é que o DP vê a
fila e não resolve — mudar é uma linha em `permissoes.py`, com a consequência de
o DP passar a poder criar acesso para qualquer um, inclusive para si.

### 17/11/2026 — A chamada do Make não espera mais a baixa; e "questionar visando a otimização" virou regra (atravessa áreas)

**A parte do BaixaBradesco** (detalhe em `app/apps/baixabradesco/HISTORICO.md`):
o módulo HTTP do Make dava "This module timed out" o tempo todo, e o "break" do
cenário **remandava o lote inteiro** — duas execuções do mesmo arquivo lado a
lado, ocupando duas das quatro linhas de atendimento (registros do Render de
16/11: 162 s, 194 s, 246 s, 460 s, 522 s, 602 s na mesma rota). Decisão do dono:
*"no Make eu não preciso de resposta para cada baixa. O cenário manda e
acabou-se."* Agora `POST /api/baixabradesco/executar` responde na hora, o lote é
gravado em disco antes da resposta (garantia de que a baixa acontece), lote
repetido é recusado na porta, e o relatório por comprovante vai para o
**Telegram**. A execução virou por fase: planilha e Pipefy agrupam o lote
inteiro; o Omie não, porque a API baixa um título por chamada.

⚠️ **Só a ROTA responde assim.** Quem chama `processar_baixabradesco` por dentro
do serviço — `analisesps/comprovantes.py` e a fila de adiados — continua
recebendo o resultado completo, porque as duas dependem dele. O parâmetro é
`em_segundo_plano`, e o padrão é **não**.

**A parte que atravessa tudo:** o dono pediu *"não deixe de me questionar
visando a otimização"*, depois de apontar que a ineficiência estava escrita no
próprio código havia meses. A regra entrou no `CLAUDE.md`: contar o custo da
operação (chamadas de rede, leituras de planilha, por item e por lote) antes de
mexer numa área, e **relatar** o que a conta mostrar — mesmo sem mexer. Não
fazer sem pedir continua valendo; não FALAR sem ser perguntado nunca foi regra.

### 16/11/2026 — DECIDIDO: O PONTO VAI CORTAR O VÍNCULO COM A PLANILHA (atravessa áreas: Ponto, ERP e Análise de SPs)

**Ainda NÃO foi feito.** Fica registrado porque é decisão tomada, com condição
escrita, e quem pegar qualquer uma das três áreas precisa saber que ela existe.

Ele, depois de descobrir que o cargo que o ponto mostra pode vir de uma
terceira lista: *"assim que eu conseguir importar tudo do pipefy e das fichas,
quero cortar o vínculo com a planilha."*

**O QUE É O VÍNCULO.** O ponto usa como base o **Registro de Colaboradores** —
a cópia da planilha do Análise de SPs (`analisesps.colaborador`) — e não o
cadastro do ERP. Quando a pessoa está lá, a planilha MANDA em: nome, celular
(o WhatsApp do PIN e do QR), **cargo**, obra, admissão, data de saída, a
situação (ativo/afastado/desligado, lida da "Fase Atual" do Pipefy) e **quem
não bate ponto** (PJ e pró-labore pelo tipo de contrato, mais a obra ESCRUSSAS).

**CORTAR O VÍNCULO É UM CAMPO DE ESCOLHA, JÁ CONSTRUÍDO**, na Configuração do
ponto: *"Base que o ponto usa"* → **ERP** em vez de Registro
(`registro.gravar_fonte`, parâmetro `pessoas.fonte`). Não precisa de código.

⚠️ **O QUE PRECISA SER VERDADE ANTES, e é aqui que mora o risco.** Virando a
chave, tudo o que a planilha preenchia passa a sair do cadastro do ERP. Para
cada pessoa que bate ponto o ERP precisa ter:

| O que | Quem preenche hoje |
|---|---|
| nome, CPF, obra | já vem |
| telefone | a importação do Pipefy. ⚠️ **NÃO é impeditivo para bater ponto** — ver a correção abaixo |
| **cargo** | a importação do Pipefy, desde 16/11 (só quando o nome casa) |
| admissão | Pipefy e ficha do Fortes |
| **situação** (ativo / afastado / desligado) | ⚠️ **NINGUÉM.** A planilha lê da "Fase Atual" do Pipefy; o ERP tem `colaboradores.situacao` e a importação não a preenche |
| **quem não bate ponto** (PJ, pró-labore, obra ESCRUSSAS) | ✔ **RESOLVIDO em 16/11/2026** — ver abaixo |

#### ⚠️ CORREÇÃO: O TELEFONE NÃO IMPEDE NINGUÉM DE BATER PONTO

Eu havia escrito que quem ficasse sem telefone não bateria. **Está errado**, e
ele corrigiu no mesmo dia:

> *"Uma coisa é não ter telefone, outra coisa é não conseguir acessar. Então
> não é para ser impeditivo o telefone. É impeditivo para ele verificar o
> ponto dele. Mas outro colaborador vai conseguir bater o ponto. Ele não vai
> conseguir bater o ponto próprio, se ele for liberado para isso, que é
> minoria."*

Quem bate ponto é a obra, no aparelho da obra. O telefone serve para **a
pessoa conferir o ponto dela** e para bater pelo próprio celular — que é
permissão dada a poucos. Sem telefone, a pessoa bate normalmente; ela só não
acompanha sozinha.

**O que decide quem não bate ponto é o TIPO DE CONTRATO**, e nada mais.

#### ✔ A REGRA DE QUEM NÃO BATE, ditada por ele e já implementada

> *"Quando é prestador de serviço, quem é que bate ponto? É o autônomo RPA e o
> autônomo mensalista. Os demais não batem ponto (…) PJ não bate ponto,
> pró-labore não bate ponto, estagiário bate ponto, jovem aprendiz bate
> ponto."*

Os nove tipos do cadastro:

| Batem ponto | Não batem |
|---|---|
| CLT (determinado e indeterminado), Temporário, Autônomo RPA, Autônomo mensalista, Jovem aprendiz, Estágio | **PJ, Pró-labore** |

Mais a obra **ESCRUSSAS**, que não bate ponto seja qual for o contrato, como
já era pela planilha. A **exceção marcada pelo DP** (migração 025) continua
passando por cima de tudo isso.

Implementado em `ponto/core/cadastros.py` (`TIPOS_CONTRATO_SEM_PONTO`), com
teste em `tests/test_ponto_nao_bate_pelo_contrato_banco.py`. **Antes disto,
usando o cadastro do ERP como base, NINGUÉM ficava de fora** — PJ e pró-labore
passariam a bater ponto no dia da virada, e ponto de PJ é o registro que não
se quer ter, porque parece vínculo de emprego.

#### ✔ A SITUAÇÃO TAMBÉM FOI RESOLVIDA, no mesmo dia

Era o último buraco. A **fase do card do Pipefy** passou a virar, na
importação, a **etapa** do cadastro E a **situação** da pessoa:

| Fase no Pipefy | Etapa | Situação |
|---|---|---|
| Colaboradores Afastados | Afastado | AFASTADO |
| Colaboradores Desligados | Desligado | DESLIGADO |
| Cadastro Cancelado | Cancelado | DESLIGADO |
| Cadastros Adicionais | Conferência | ATIVO |
| Cadastro Concluído | Concluído | ATIVO |
| Cadastro Inicial | Inicial | ATIVO |

Fase não reconhecida não mexe em nada e é relatada. **Com isto, tudo o que a
planilha preenchia passa a existir no cadastro do ERP** — falta só rodar as
importações.

**A ordem certa, quando chegar a hora:** (1) terminar as importações; (2)
conferir na Configuração do ponto os números que já existem ali — "Faltam no
ERP", "Estão só no ERP", "Sem obra reconhecida" —, todos em zero; (3) conferir
por amostragem que a situação das pessoas ficou certa; (4) só então virar a
chave. **Virar
com gente sem obra reconhecida ou com a situação errada é o que derruba a
batida**, e isso aparece na manhã seguinte, com gente parada no portão.

---

---

### 16/11/2026 — `scripts/testes.sh -q` rodava a suíte SEM paralelismo (atravessa áreas)

O dono, esperando uma publicação: *"JESUS, é tempo demais (…) precisamos otimizar
esses testes."* A causa estava no próprio script: QUALQUER argumento desligava o
`-n auto`, para que `scripts/testes.sh tests/test_x.py` rodasse um arquivo só. Mas
`scripts/testes.sh -q` (ou `-p no:warnings`) também caía ali, e a suíte inteira
rodava teste a teste: **~40 minutos em vez de ~8**, medido no mesmo contêiner de 4
processadores. O chat do Análise de SPs fez isso por dias sem perceber.

Agora só ALVO (arquivo, pasta, `-k`, `-m`) roda sem paralelismo; opções soltas vão
junto da suíte paralela. Medido depois: suíte inteira em 490 s, sem falha. Nenhum teste
isolado domina (o mais lento, 12 s); o tempo é o volume. **Para rodar a suíte inteira:
`scripts/testes.sh` (com ou sem opções) — nunca `python -m pytest` sem `-n auto`.**

### 16/11/2026 — CARGO E FUNÇÃO VIRAM UMA COISA SÓ (atravessa áreas: ERP, Ponto e Portal)

Decisão do dono: *"em relação a cargo e função, vamos chamar só de cargo e
acabou."* Havia duas tabelas respondendo "o que a pessoa faz" — `funcoes`
(nome + diária) e `cargos` (nome + CBO, riscos, EPIs, convenção) —, e dava
para alguém ser "Pedreiro" numa e "Servente" na outra sem ninguém notar.

**Migração 105.** O cargo ganhou a diária; cada função virou cargo pelo nome;
quem tinha só função passou a ter o cargo equivalente.

⚑ **O QUE TODO MUNDO PRECISA SABER, E É O PONTO DESTA ENTRADA.** Quatro
consultas do **PONTO** (`core/mosaico.py`, `core/dispositivos.py`,
`core/confianca.py`, `core/alertas.py`) e uma do **PORTAL** fazem
`LEFT JOIN funcoes f ON f.id = c.funcao_id`. **Nenhuma delas precisou mudar**,
porque a migração não apagou nada:

- **`funcoes` agora é uma VISÃO sobre `cargos`** (mesmos ids e nomes);
- **`colaboradores.funcao_id` agora é uma coluna GERADA**, cópia automática de
  `cargo_id`, mantida pelo banco.

⚠️ **A armadilha, para quem for mexer depois:** `funcoes` **não é mais tabela**.
`INSERT`/`UPDATE`/`DELETE` nela falham, e escrever em `colaboradores.funcao_id`
também — o banco recusa escrita em coluna gerada. Quem precisar gravar o que a
pessoa faz grava em `cargos` / `colaboradores.cargo_id`. Por isso `funcao_id`
saiu do modelo do ERP e a classe `Funcao` deixou de existir.

O ponto é aparelho homologado (REP-P): a forma desta migração foi escolhida
justamente para **não exigir mudança nenhuma no código dele**.

---

### 15/11/2026 — O ATESTADO DE MAIS DE 15 DIAS ABRE O AFASTAMENTO SOZINHO (atravessa áreas: DP e Ponto)

O assunto nasceu no chat do **DP**, num pedido longo do dono sobre os
formulários de solicitação, e a mudança caiu na área do **Ponto** — por isso
fica registrada aqui, além dos dois `HISTORICO.md`.

Ele escolheu entre três caminhos (sempre manual, sempre automático, ou acima de
um limite) e decidiu: *"Acima de 15 dias, o sistema abre sozinho."*

**A razão dos 15 dias:** os primeiros 15 dias de atestado são da EMPRESA — ela
paga e abona as faltas. Do 16º em diante o benefício é do INSS, e aí deixa de
ser abono de falta e passa a ser AFASTAMENTO. A mesma conta vale com atestados
PICADOS: a lei soma os dias da mesma doença dentro de 60 dias, e quatro
atestados de cinco dias não chamam atenção nenhum — juntos passam do limite.
Ninguém do DP vai somar isso à mão para 575 pessoas.

**O que mudou, por área:**
- **Ponto**: `core/afastamento_longo.py` (arquivo novo) e **um `elif`** em
  `core/ocorrencias.py::_aplicar`, dentro de um `try` — defeito na regra nova
  não pode desfazer a aprovação do atestado. Nenhuma migração, nenhuma coluna,
  nenhuma tela mexida. Testes: `tests/test_ponto_atestado_longo_banco.py`.
- **ERP/DP**: nada do atestado em si; a decisão veio do pedido de lá.

**⚑ O AFASTAMENTO NASCE `AGUARDANDO_DP`, NÃO APROVADO.** Afastamento aprovado
muda o que a folha paga, e a soma legal vale para a MESMA doença — coisa que só
quem lê o CID sabe. Aberto como pedido, com a conta escrita na descrição, o
pior caso é o DP negar. É a única razão pela qual uma regra automática pôde
entrar aqui sem risco de dinheiro errado.

**A limitação, dita por escrito:** o sistema **não compara CID**, então soma
atestados de doenças diferentes. A descrição do pedido avisa o DP disso. Se o
número de afastamentos NEGADOS pelo DP for alto, é sinal de que a regra está
errando e precisa do CID — é o termômetro dela.


### 14/11/2026 — O CADASTRO DO TELEGRAM ENTRA NO ERP, e quem não recebe é convidado pelo WhatsApp (atravessa áreas)

O dono viu muita gente pedindo coisas e não recebendo a resposta, porque não tem
Telegram cadastrado. Pediu: identificar quem não recebe, orientar por WhatsApp
como se cadastrar, trazer o cadastro da planilha para o sistema e enxergá-lo na
Mensageria — só para colaborador com telefone. E o convite **não** a cada
mensagem perdida ("senão a gente pode correr o risco de ser banido de novo").

**O que mudou, por área:**
- **Mensageria**: aba ERP › Mensagens › Cadastro do Telegram;
  `mensageria/telegram_cadastro.py`; convite automático com três travas (primeira
  falha; depois só após mais 5 falhas E 7 dias; máximo 3 por pessoa) e manual.
- **ERP**: migração **103** (schema `mensageria`; lê `colaboradores` e `usuarios`).
- **Telegram** (`telegram_bot.py`): acha a pessoa no ERP antes das planilhas,
  grava no banco e na aba `TelegramID`, entende o link pessoal do convite
  (`/start c_<código>`, tratado ANTES do lote do Análise de SPs), e o
  `/telegram/enviar` passou a anotar no registro da Mensageria. **A resposta ao
  Make não mudou.**
- **Notificador**: quando o Telegram responde "não cadastrado" e nada mais
  entregou, pede o convite à Mensageria.

**A regra que fica:** o cadastro do Telegram é do ERP.

**No mesmo dia, à tarde — regra rígida e fim das planilhas.** O dono decidiu:
o número do Telegram tem de bater com o telefone do cadastro do ERP (CPF não
cadastra; quem não bate vai para a fila do DP atualizar o telefone), e as
planilhas do cadastro do Telegram e de consulta (TelegramID, Pendências
Telegram, Dados Documentos e Colaborador (Cartões), NO QUE TOCA ao robô e ao
chatbot) deixam de ser usadas depois do botão "Migrar da planilha" (tela
Mensagens), que cruza a TelegramID com o ERP. Também: aba **Painel** (monitoramento
com gráficos e filtros), e a aba **Telegram e mensagens** na ficha do colaborador
(ERP e ficha única do ponto), por um bloco único no `erp_base.html`. As outras
áreas que leem "Dados Documentos" para outros fins (Análise de SPs, baixa,
emissão) **não foram tocadas**. Detalhe em `mensageria/HISTORICO.md`.

### 13/11/2026 — AtualizaSPBotão: memória própria e aba Log desligada (atravessa áreas)

`app/apps/atualizaspbotao/` entrou na tabela de áreas do `CLAUDE.md`, com
`README.md` e `HISTORICO.md`. No mesmo ramo, a pedido do dono, o botão deixou de
escrever na aba `Log` da Registros de SP (`CONFIG['LOG_ATIVO']`), e o
`processarnovasp` deixou de gravar SP nova lá (`LOG_ATIVO` em `sheets.py`) —
"não precisa mais", nas palavras dele. Nenhuma automação do Render escreve mais
na aba Log; as cópias que o `sync_logs` faz dela para as "Análises de
Pagamentos" congelam junto.

### 12/11/2026 — o "processar nova SP" do Make passa a rodar UM POR VEZ

O dono: *"tá super lento"*, com o log do Render mostrando as 4 linhas de
atendimento (`--workers 1 --threads 4`) tomadas por automações:
`POST /api/baixabradesco/processar-fila-tardia` há 124 s e três
`POST /api/processarnovasp/executar` juntos (6 a 30 s cada). Com as quatro
ocupadas, toda tela de toda área espera (ver `app/lentidao.py`).

**Feito pelo dono, no Make, no mesmo dia:** o cenário que chama
`/api/processarnovasp/executar` ficou com *Sequential processing* — uma
chamada por vez, uma linha só. As SPs novas podem demorar um pouco mais para
serem processadas; o resto do sistema deixa de travar por causa delas.

**Ficou para o chat do BaixaBradesco:** a fila tardia processa a fila INTEIRA
numa requisição só (`fila_tardia.processar_fila_tardia`) — limitar o trabalho
por chamada. **E em aberto, decisão do dono:** subir de 4 para 8 threads
(Procfile E Start Command do Render, os dois — ver `CLAUDE.md` › Gunicorn); e
investigar por que o `processarnovasp` leva até 30 s (módulo sem área nem
documentação).

### 11/11/2026 — a pergunta da publicação é UMA POR CHAT

Ele: *"Agora não pode mais. Pq tá perguntando duas vezes? Já havia afirmado."*

A regra de perguntar se há carga do painel ou sincronização do Análise de SPs
em andamento antes de juntar na `main` estava escrita sem dizer **quantas
vezes** — e eu a repeti na segunda publicação do mesmo chat, horas depois de
ele já ter respondido "não tem nada rodando".

**Respondida, vale para o chat inteiro.** Um "pode publicar" seguinte já
carrega a resposta; repetir é pedir de novo o que ele já deu, que é a mesma
irritação da pausa no meio da fila. Corrigido em `CLAUDE.md` › "Juntar na
`main`", item 2.

⚠️ **E tem um custo concreto nesta vez:** a publicação foi cancelada por causa
da pergunta repetida. O trabalho ficou pronto e verde no ramo, esperando.

### 10/11/2026 — Duas mudanças que ATRAVESSAM ÁREAS (ERP ⇄ ponto ⇄ Análise de SPs)

**Em ramo, não publicado.** Registradas aqui porque tocam arquivo de outra
área — o que é exceção neste repositório.

**1. `app/apps/ponto/core/cadastros.py`: o início do contrato é a MENOR das
duas datas.** Uma linha: `"admissao": "LEAST(c.data_inicio, c.admissao)"` no
mapa `_DO_ERP`.

*Por quê:* o dono decidiu que **a conferência do DP não trava o ponto** —
*"a pessoa cadastre e, a partir daquele dia, já consiga bater ponto (…) a obra
pediu, libera"*. O DP, ao conferir, pondera *"se o dia da assinatura vai ser
aquele mesmo ou um pouquinho mais na frente"*; com a regra antiga, empurrar
essa data fazia **quem já vinha batendo ponto parar de bater**.

⚑ **NÃO É REGRA NOVA: é alinhamento.** O caminho que lê o Registro de
Colaboradores (a planilha) **já fazia o `LEAST`** desde sempre
(`ponto/core/registro.py`). Quem divergia era o caminho que lê o ERP — e ele é
justamente o que fica quando a planilha morrer. O defeito só apareceria depois
do desligamento da planilha, quando ninguém mais lembrasse de procurar aqui.

Trava: `tests/test_diarias_e_ponto_liberado.py`, que também quebra se alguém
escrever "etapa" na regra de quem bate ponto.

**2. `app/apps/analisesps/folha_diaristas.py`: os acréscimos da diária passam
a ser lidos do ERP.** Eram constantes no código (20 feriado, 10 sábado, 20
domingo, vigia fora); o dono pediu que virassem configuração. A configuração
mora em `app/apps/erp/core/diarias.py` (tela: Configurações › Diárias) e a
folha a lê por `acrescimos_configurados()`.

⚑ **A LEITURA NUNCA LEVANTA, e os padrões são os números de antes.** Sem
resposta do ERP, valem os padrões e fica o aviso no log — folha de ~500
pessoas não pode parar por causa de um parâmetro. E, como os padrões são
exatamente o que já valia, ligar isto **não muda nenhum centavo** até alguém
abrir a tela.

*Por que a configuração mora no ERP e não no Análise de SPs, que é quem
calcula:* porque o cadastro mora no ERP, a folha está migrando para lá, e
parâmetro guardado no sistema que vai ser desligado mudaria de casa duas
vezes. Os dois módulos rodam no mesmo processo e no mesmo banco.


### 06/11/2026 — O Ponto passa a morar dentro de Pessoal (menu e cadastro)

**Em ramo, não publicado.** Decisão do dono: *"a gente tem lá pessoal e tem
ponto (…) tem cadastro da pessoa, tem cadastro no ponto (…) a gente tem que
falar a mesma linguagem nos dois lados, afinal é a mesma empresa, é o mesmo
ERP."*

**Atravessa áreas, mas NÃO toca em arquivo de outra área.** A junção vive em
`_juntar_ponto_com_pessoal()`, no fim de `app/apps/erp/routes.py`: as 13 abas do
módulo "ponto" passam para "pessoal" (17 no total, ordenadas pelo dia a dia) e o
mapa aba → módulo reaponta. O ponto continua se registrando como antes
(`ponto/gestao.py`, `_registrar_no_menu`); quem reorganiza a lista é o ERP,
porque o menu é dele. Protegida por `try`: se o ponto não carregar, o ERP sobe
igual, com os dois módulos separados.

**E a ficha da pessoa no ERP passa a ler e gravar as marcações do ponto**
(`erp/core/portal.py`: `marcacoes_do_ponto`, `definir_marcacoes_do_ponto`),
chamando `ponto/core/papeis.definir` e `ponto/core/acesso.diagnostico` — nunca a
tabela `ponto.colaborador_config` por fora. Se a regra do ponto mudar, muda num
lugar só.

⚠️ **Uma rota pública nova**, `erp.pagina_portal` (`/erp/portal`): a TELA do
portal da obra, servida pelo ERP. É HTML sem dado dentro; quem confere quem é
são as três rotas de API do portal. Declarada em `_ENDPOINTS_PUBLICOS` e provada
em `tests/test_permissoes_rotas.py`.

⚠️ **`tests/test_telas_javascript.py` passou a separar dois tipos de tela:** a
que herda do `erp_base.html` (não pode redeclarar `els`, `dataBR`…) e a
**página solta** (tem de declarar os próprios ajudantes). O portal é a primeira
página solta do ERP.

### 05/11/2026 — O ERP passa a RECEBER e-mail, e o portal da obra é o app do ponto

**Em ramo, não publicado.** Duas decisões do dono que atravessam áreas, no dia
em que ele desenhou o ciclo DP ↔ contabilidade (detalhe em
`app/apps/erp/AGENTE_DP.md`).

**1. O ERP lê caixa de entrada** (`app/apps/erp/core/comum/email_entrada.py`).
Ele: *"Que agente é esse que depende de uma intervenção humana? Aí não é
agente."* Usa `imaplib` e `email`, da **biblioteca padrão** — nenhuma
dependência nova — e a senha da caixa fica **cifrada na tabela `parametros`**
(mesma mecânica da senha de SMTP das empresas, `core/comum/segredos.py`):
**nenhuma envvar nova para credencial**, como manda o `CLAUDE.md`. O módulo de
e-mail passou a **gerar o próprio `Message-ID`** (coluna nova em
`envios_email`), porque é por ele que a resposta é casada com o que a originou.
Tetos para não derrubar o monorepo: 25 MB por anexo e 40 mensagens por rodada.

**2. O PORTAL DA OBRA É O APLICATIVO DO PONTO** (`app/apps/erp/core/portal.py`).
Ele perguntou como ficaria o permissionamento entre ERP, portal e ponto. Não há
portal novo: o ERP **lê a sessão do app do ponto** (os dois blueprints rodam no
mesmo processo e dividem o cookie) e **não reimplementa regra de alcance** —
quais obras a pessoa alcança e quem pode pedir por outros vêm de
`app/apps/ponto/core/papeis.py`. São três mundos de acesso que não se misturam:
ERP (sessão + perfil), portal (CPF+PIN do ponto) e aparelho (token).

⚠️ **Três rotas públicas novas** (`erp.api_portal_inicio`,
`erp.api_portal_abrir`, `erp.api_portal_devolver`), declaradas em
`_ENDPOINTS_PUBLICOS` e provadas no `tests/test_permissoes_rotas.py`: públicas
porque quem entra não tem login do ERP, e **não abertas** — a primeira linha de
cada uma exige a sessão do ponto e responde 401 sem ela, **antes de abrir
conexão de banco** (rota pública que abre conexão antes de saber quem é vira
porta de esgotar o pool).

⚠️ **Dois tipos novos no catálogo da mensageria** (`app/apps/mensageria/
core.py`): `erp.dp_devolucao` e `erp.dp_pedido`, e eles nascem **no WhatsApp** —
exceção à decisão de 05/10/2026 ("ponto no WhatsApp, o resto no Telegram"),
porque quem está na obra não tem Telegram. Registrada no
`tests/test_mensageria.py` com o motivo.

### 05/11/2026 — Busca automática de feriados numa base pública (`ponto/core/feriados_busca.py`)

**Publicado em 05/11/2026.** Primeira fonte externa de
feriados: os arquivos JSON da base pública **feriados-brasil** (GitHub
`joaopbini/feriados-brasil`, MIT), baixados de `raw.githubusercontent.com` com teto de 15 MB
por arquivo (§3.7). Sem dependência nova (`requests` já existe) e sem credencial. Grava em
`ponto.feriados` só para UFs e municípios de obras ativas, nunca antes do mês anterior, sem
sobrescrever e sem recriar o que foi excluído à mão. Disparada pela etapa de apoios do Análise
de SPs (de hora em hora) e pela leitura da base de obras do ponto. Detalhe no `HISTORICO.md`
do ponto.

### 04/11/2026 — Uma base só de feriados: a do ponto (Análise de SPs lê `ponto.feriados`)

**Publicado em 04/11/2026.** Pedido do dono: *"a parte de
feriados deve vir do ponto. Dessa forma ficaremos somente com uma base de feriados."* A
folha do Análise de SPs (auxílio alimentação, adicional de feriado dos diaristas, lançar
batidas) passa a ler `ponto.feriados` com a regra do próprio ponto
(`ponto/core/feriados.Calendario`), por `analisesps/folha_calendario.FeriadosDoPonto`.
`analisesps.feriado` fica no banco sem uso (o que o ponto não cobre pode ser levado por
botão). Mudar a regra de feriado do ponto muda a folha junto — é a intenção. Detalhe nos
históricos das duas áreas.

### 03/11/2026 — Prazo para o worker sair na renovação (`gunicorn.conf.py`, na raiz)

**Publicado em 03/11/2026** (com o "pode" do dono). O dono: *"só voltou depois que eu resetei no
render"*. O log mostrava `Autorestarting worker after current request.` → `Worker exiting` e nenhum
`Booting worker` depois. Causa, reproduzida com o gunicorn 26.2: na renovação do `--max-requests`, o
worker espera o `--graceful-timeout` (120 s) e encerra, mas o Python, ao sair, espera TODA thread de
trabalho terminar — inclusive a de um pedido que ainda está rodando. Com `--workers 1`, o mestre só sobe o
substituto quando o antigo morre, e quem o mata é o `--timeout 3600`: até uma hora fora do ar.
O `gunicorn.conf.py` (lido sozinho pelo gunicorn da pasta onde ele inicia, sem mexer no Procfile nem no
Start Command do Render) acrescenta o gancho `worker_exit`: se o processo não sair em 30 s, escreve no log
`saída forçada. Threads presas: …` com onde cada thread estava, e força a saída. Custo aceito: o pedido que
ainda estiver rodando depois dos 120 s + 30 s é cortado (ele já seria abandonado pelo gunicorn; a diferença
é que o resto do sistema não fica junto com ele). O gancho não faz nada quando é chamado no processo mestre.
Testes em `tests/test_gunicorn_conf.py`. Se a linha `saída forçada` aparecer no log, a pilha logo abaixo diz
qual rota prendeu — é por ela que se ataca a causa de fundo.

### 31/10/2026 — A medição da lentidão (`app/lentidao.py`, ligada no `app/main.py`)

**Publicado em 31/10/2026** (com o "pode" do dono). O dono: *"lentidão no ERP de maneira geral (…) memória
ok, CPU ok, mas tá super lento. Às vezes até fica meio parado."* Com 1 processo e 4 linhas de atendimento (§
Gunicorn do `CLAUDE.md`), memória e CPU baixas com tudo lento é linha ESPERANDO (banco, Google, OMIE, WhatsApp):
quatro pedidos demorados juntos e o quinto, de qualquer área, fica na fila. O módulo só escreve no log do Render:
`LENTA: <método> <caminho> — N s` para pedido acima de 3 s (`LENTIDAO_LIMITE_S`), e `AS 4 LINHAS OCUPADAS: …`
(no máximo a cada 30 s) com o caminho e o tempo de cada linha tomada. Não muda nenhuma tela, não guarda nada,
não derruba pedido (todo erro dele é engolido). Se `--threads` mudar no Procfile e no Render, mudar
`LENTIDAO_LINHAS` junto.

### 22/10/2026 — Peça nova no front-end: Leaflet (mapa), guardada no repositório

**Publicado em 22/10/2026.** O mapa do Quadro do ponto usa o
**Leaflet 1.9.4** (licença BSD-2), com os arquivos em `app/apps/ponto/static/leaflet/` e
servidos pela rota `/erp/ponto/leaflet/<arquivo>` (login e `ver_ponto`), carregados só quando
alguém abre o mapa. Não entrou no `requirements.txt` (é JavaScript, não Python). O fundo do mapa
vem de `tile.openstreetmap.org` (gratuito, sem chave, com limite de uso justo); trocar de
provedor é mudar um endereço no `gestao.html` do ponto. Se outra área quiser mapa, reusar
estes arquivos em vez de baixar outra cópia.

### 21/10/2026 — A base mista do ponto na folha do Análise de SPs (atravessa áreas)

**Publicado em 22/10/2026, DESLIGADO.** Pedido do dono
no chat do ponto: a folha do Análise de SPs lê o MobPonto até 15/10/2026 e o ponto
eletrônico do ERP do dia 16 em diante. O ponto entrega o dia no formato que a folha já lê
(`app/apps/ponto/core/para_folha.py`); em `app/apps/analisesps/ponto.py` as funções de
leitura juntam as duas bases (`juntar_dias`, `carga_para_a_folha`), e `folha_gestao.py` e
`folha_diaristas.py` passaram a pedir a carga por `carga_para_a_folha`. A chave fica em
Ponto › Configuração › Geral (parâmetro `folha.le_o_ponto`). O que o chat do Análise de
SPs precisa saber está no topo do `HISTORICO.md` dele. **Arquivos tocados fora do ponto:**
`analisesps/ponto.py`, `analisesps/folha_gestao.py`, `analisesps/folha_diaristas.py`,
`analisesps/HISTORICO.md` (só o aviso).

### 21/10/2026 — Incidente: o Render inteiro parou na hora da saída do ponto (atravessa áreas)

Por volta das 17h o aplicativo do ponto — e todo o serviço — deixou de carregar; o dono
reiniciou. **Memória 30 %, CPU 20 %, ~350 requisições no pico: não foi excesso de uso, o
serviço estava ESPERANDO.** Causa mais provável (detalhe em `app/apps/ponto/HISTORICO.md`,
item 0a): o pedido de código de acesso do ponto mandava o WhatsApp dentro da requisição, e
`notificador.py` espera o Z-API **até 60 s, 3 tentativas** (`_wa_post`). Com o WhatsApp
falhando, poucos pedidos de código prendiam as 4 linhas do gunicorn e as conexões do banco
(pool de 5 + 5 para o monorepo inteiro). O ponto já mudou (envio em segundo plano), publicado em 21/10/2026 (`878ec81`).

**Pendente para o chat da Mensageria (decisão do dono):** o `notificador` ainda espera 60 s ×
3. Qualquer área que o chame DENTRO de uma requisição herda o mesmo risco. Caminhos: tempo
de espera curto (5–10 s) para quem chama de dentro de uma tela, ou tudo pela fila em
segundo plano. **Regra que fica, para qualquer área:** nada que dependa de serviço de fora
(WhatsApp, Drive, AWS, Pipefy) roda dentro da requisição de uma tela que muita gente abre no
mesmo minuto — e conta pesada também não.

### 17/10/2026 — ValidaSP: a validação vai para uma fila no banco, e o Pipefy sai (atravessa áreas)

Pedido do dono: parar de mexer no card do Pipefy e **garantir** o "Sim" na
SPsBD, porque apareciam SPs validadas sem a marcação. A tarefa que gravava
vivia só na memória do serviço (um reinício a apagava sem rastro) e o plano B
era escrever no mesmo Google que tinha falhado. Agora a validação entra numa
tabela do banco do ERP antes da resposta e um vigia insiste até ler o "Sim" de
volta. Atravessa áreas por um motivo só: a tabela nasce na **migração 084 do
ERP** (`084_validasp_fila.sql`), aplicada pelo botão. O validasp ganhou
`README.md` e `HISTORICO.md` e uma linha na tabela de áreas do `CLAUDE.md`.

### 17/10/2026 — `tests/conftest.py`: o ponto "vale desde 2000" nos testes (atravessa áreas)

**Publicado em 17/10/2026** (junção `71ed2e2`). O dono decidiu que o ponto vale
a partir de 16/10/2026 e que tudo antes é desconsiderado (`app/apps/ponto/core/vigencia.py`,
registrado em `app/apps/ponto/HISTORICO.md`). Os testes do ponto usam datas antigas; para
não caírem todos em "antes do ponto", o `conftest.py` ganhou uma linha:
`PONTO_VALE_A_PARTIR_DE=2000-01-01` (só vale enquanto ninguém grava a data na
Configuração). Nenhuma outra área lê essa variável. Em produção ela não existe: vale
16/10/2026, ou o que a Configuração do ponto gravar.

### 05/10/2026 (noite) — A TELA MENSAGENS: a gestão de por onde cada aviso sai mora no ERP (atravessa áreas)

**Publicado em 05/10/2026** (junção `25cf488`). Migração 083 a aplicar pelo botão.

O dono, de tarde: *"eu preciso ter gestão sobre quais mensagens vão para o
WhatsApp e quais não vão (…) a prioridade de envio é Telegram; por enquanto,
ponto permitido no WhatsApp"*, e depois: *"vamos concentrar e focar tudo no
ERP (…) o Make vai sumir"*. E, ao aprovar: não mexer em nada do Análise de SPs
e do Make; começar pelo ponto; testar.

**O que nasceu:** o módulo `app/apps/mensageria/` com código, pendurado no ERP
como o ponto (menu **Mensagens**, abas *Tipos e canais* e *Enviadas*). Um
**catálogo de tipos** de mensagem declarado no código, com a **política**
escolhida na tela para cada um (Só Telegram · Telegram, WhatsApp para quem não
tem · Só WhatsApp · Desligado), a **chave geral do WhatsApp** (nasce desligada),
o **teto** por hora/dia para a empresa inteira com aviso aos ADMIN, e o
**registro** de 90 dias de tudo que o notificador tentou. Migração **083** do
ERP (schema `mensageria`, e a seção `adm_mensagens` nos perfis). Ações
`ver_mensagens` e `configurar_mensagens`.

**O que mudou fora da área, e só isto:** `notificador.py` pergunta à
mensageria antes de mandar (com `finalidade=`; sem ela ou sem banco, valem as
variáveis, como antes); o ponto diz o tipo de cada mensagem e a fila só liga
se a mensageria liberar; seis chamadas do ERP ganharam `finalidade=` (uma
linha cada); `erp/routes.py` ganhou a importação protegida no fim;
`permissoes.py` e `secoes.py` ganharam as duas ações e a seção. **Análise de
SPs, BaixaBradesco, ProcessarNovaSP, ValidaSP e Make: intocados** — seus
envios só passaram a aparecer no registro como "sem_tipo".

**A regra que isto cria:** aviso novo no ERP ou no ponto nasce com um tipo no
catálogo da mensageria e passa `finalidade=` ao notificador. Nada de ler
`NOTIFICAR_*` em módulo novo. As variáveis são rede de segurança, não gestão.

**O que o dono precisa fazer ao publicar:** apertar "Aplicar atualizações do
banco" (083) no mesmo momento; abrir ERP › Mensagens, ligar a chave do
WhatsApp e testar; a variável `NOTIFICAR_WHATSAPP_PONTO` sugerida de manhã não
é mais necessária.

### 05/10/2026 (tarde) — O WHATSAPP GANHOU LIGA/DESLIGA POR FINALIDADE, e a Evolution saiu (atravessa áreas)

Com as respostas do dono (Z-API ativo; `NOTIFICAR_WHATSAPP=0` em produção
porque o Z-API bloqueava pelo volume e os avisos migraram para o Telegram;
Evolution nunca instalada; o ponto precisa de WhatsApp e "não chegou nada" no
teste dele), a área ganhou código:

- **A Evolution/`whatsapp_gateway` foi removida.** Era uma alternativa ao
  Z-API que ficou só no plano: nenhum módulo a usava, nenhuma variável dela
  existia no Render, e manter código morto com cinco rotas públicas só
  confunde. O `app/main.py` registra 18 blueprints. A decisão de 10/07/2026
  (mais abaixo) fica como história. Se um dia o Z-API bloquear de vez, o
  caminho segue válido — mas começa do zero, conscientemente.
- **Por que o WhatsApp do ponto não chegava, e são DOIS motivos:** o ponto
  conferia um nome de token (`ZAPI_INSTANCE_TOKEN`) que **não existe no
  Render** (lá só há `ZAPI_API_TOKEN`), então a fila nem ligava; e, mesmo que
  ligasse, `NOTIFICAR_WHATSAPP=0` calaria o envio. O `notificador.py` agora
  aceita os dois nomes e lê as credenciais a cada chamada, e o ponto pergunta
  a ele em vez de olhar as variáveis por conta própria.
- **Liga/desliga por finalidade** (`NOTIFICAR_<CANAL>_<FINALIDADE>`), decidido
  num lugar só, o `notificador.py`. É o que o dono pediu: WhatsApp desligado
  para tudo e ligado só para o ponto, **sem publicar código** — basta
  `NOTIFICAR_WHATSAPP_PONTO=1` no Render. O aviso "cadastre-se no Telegram"
  que saía por WhatsApp também passou a obedecer (finalidade
  `AVISO_CADASTRO_TELEGRAM`); antes ignorava o botão.
- **A área ganhou os primeiros testes** (`tests/test_notificador.py`):
  credenciais pelos dois nomes, finalidade vencendo a geral nos dois
  sentidos, o ponto seguindo o notificador, o aviso do Telegram calando com o
  botão desligado. O POST ao Z-API é dublado — nada sai do contêiner.

O que ficou de fora de propósito: os envios próprios de Z-API do `validasp`,
`baixabradesco`, `emissaonf` e `chatbot` continuam como estão. Funcionam, e
unificá-los é mexer em quatro áreas de uma vez por ganho de arrumação.
Registrado como próximo passo em `mensageria/HISTORICO.md`.

### 05/10/2026 — A MENSAGERIA VIROU A SÉTIMA ÁREA, e ganhou memória antes de código (atravessa áreas)

O dono abriu um chat para o chatbot, o bot do Telegram e o gateway de WhatsApp,
pediu para trazê-los ao jeito de trabalhar das outras áreas e uma análise
sobre juntar os três numa aplicação só. Entraram na tabela do `CLAUDE.md`
como **Mensageria**, com a memória numa pasta própria,
`app/apps/mensageria/` (só `README.md` e `HISTORICO.md`; o código continua em
`chatbot/`, `telegram/`, `whatsapp_gateway/` — removido horas depois, acima — e `notificador.py`).

**Por que uma pasta só de memória:** a área cobre quatro peças em quatro
lugares, e a quarta — o `notificador.py` — é a mais usada do grupo (seis
módulos importam). Pôr a memória dentro de uma das três pastas de código
esconderia as outras. E, se um dia as pastas forem unidas, é para
`mensageria/` que vêm.

**O que a leitura do código mostrou, e que muda a conversa:**

- O chatbot é de **WhatsApp**; o Telegram tem uma cópia do fluxo de
  contracheque que importa os módulos do chatbot.
- Há **seis** códigos de envio de WhatsApp no repositório, e **dois nomes**
  para o mesmo token do Z-API (`ZAPI_API_TOKEN` em quatro módulos,
  `ZAPI_INSTANCE_TOKEN` em três, o ponto entre eles). O que faltar no Render
  deixa metade dos envios falhando em silêncio. A §4.4 abaixo lista só o
  primeiro nome — corrigida nesta mesma data.
- O botão `NOTIFICAR_WHATSAPP` é **um só para tudo**, e o chatbot e o aviso
  de cadastro do Telegram **não o respeitam**.
- O gateway Evolution **não tem cliente dentro do repositório** — só o Make,
  e só quando a Evolution estiver no ar (sem registro de que esteja).
- **Nenhuma das três aplicações tem teste automatizado.**

**Recomendação registrada (decisão é do dono):** não juntar as pastas agora.
Juntar não exige mudar endereço externo nenhum (as rotas podem ser mantidas),
mas só arruma; o que organiza é concentrar o envio por canal num lugar só,
ter botão por tipo de aviso em vez de um global, e decidir o provedor de
WhatsApp (Z-API × Evolution). Fases e perguntas em `mensageria/HISTORICO.md`.

Nada de código mudou. Só o `CLAUDE.md`, este arquivo e a pasta nova.

### 04/10/2026 — O PONTO PASSA A LER AS PESSOAS DO REGISTRO DE COLABORADORES, pela cópia da Análise de SPs (atravessa áreas)

Pedido do dono: *"gostaria por enquanto de utilizar como base de colaboradores a
planilha de Registro de Colaboradores. Tem critério de uso dela de exibição no
processo de Análise de SPs."*

O ponto **lê** `analisesps.colaborador` — a cópia da aba "Dados Documentos" que
o botão "Atualizar cadastro" da Análise de SPs mantém — e não a planilha: ler
3.500 linhas a cada pergunta não cabe na instância. Nome, celular, cargo, obra
(pelo código), admissão, saída e a situação passam a vir de lá quando a pessoa
está nela, com o **mesmo critério** da Análise de SPs (desligado = saída já
chegou ou fase "desligad"; afastado = fase "afastad"). A identidade continua
sendo a linha de `public.colaboradores` (batidas, escalas e pedidos penduram
nela); quem falta no ERP entra por um botão na Configuração do ponto, que cria
só nome, CPF e obra — a mesma escrita do importador do Mobponto.

⚠️ **AMARRA ENTRE ÁREAS:** se a Análise de SPs renomear a tabela ou as colunas
`cpf`, `nome`, `celular`, `cargo`, `fase`, `data_saida` (e, opcionais,
`obra_codigo`, `data_admissao`, `data_inicio`), o ponto volta sozinho para o
cadastro do ERP — as colunas são conferidas antes de usar (`ponto/core/registro.py`)
— e `tests/test_ponto_registro_banco.py` acusa. O ponto não escreve nada no schema
`analisesps`. A chave na Configuração do ponto devolve a base ao ERP quando ele
quiser.

**05/10/2026 — e o ponto passa a PEDIR a atualização da cópia.** De 2 em 2 horas
(6h–20h) o ponto chama `analisesps.tarefas.disparar("colaboradores")` — a mesma
tarefa do botão "Atualizar cadastro", no processo separado e com a trava do
banco de lá. Se outra tarefa da Análise de SPs estiver rodando, o pedido é
recusado e o ponto tenta depois; nada do que está em andamento é interrompido.
Desliga em Ponto › Configuração › "Manter a base em dia sozinha".

**05/10/2026 — AS OBRAS DO PONTO VÊM DA ABA "C. DIÁRIOS" (atravessa áreas).**
Pedido do dono: usar temporariamente as obras da C. Diários (planilha "Bases de
Dados Pipefy", a mesma que o painel lê por `PAINEL_SHEET_PROJETOS` e a emissão de
NFS-e lê para a tributação), escondendo as de status (coluna V) "Concluída",
"Concluída com Dívida" e "Distratada", com a coordenada na coluna AM
("Coordenadas Geográficas"). O ponto lê a faixa A:AZ de 2 em 2 horas e guarda
uma cópia em `ponto.obras_planilha`, por cima de `public.obras`.
⚠️ **Escrita no ERP:** obra ATIVA na planilha que não existe em `public.obras` é
**criada lá** com código, nome e status ATIVA (a escrita que o importador do
ponto já fazia) — a batida precisa de uma linha de obra. Nada mais do ERP é
alterado: nem status, nem coordenada (a da planilha vence só na leitura do
ponto). Inserir coluna antes da V na aba muda o status lido — a tela do ponto
mostra o título da coluna usada. A chave em Ponto › Configuração › Base de obras
devolve a base ao ERP.

**06/10/2026 — DEPENDÊNCIA NOVA `boto3` (atravessa áreas: `requirements.txt`).**
Pedido do dono: conferir o rosto das batidas do ponto pelo Amazon Rekognition
(`ponto/core/rosto.py`). Credencial PRÓPRIA da AWS — `AWS_ACCESS_KEY_ID` e
`AWS_SECRET_ACCESS_KEY`, os nomes padrão da biblioteca — porque não há como usar
a credencial do Google para isso. Importada só quando a conferência roda; sem a
biblioteca ou sem as chaves, nada muda nas outras áreas. Custo por foto, com teto
mensal na tela do ponto.

### 03/10/2026 — A GESTÃO DO PONTO ENTROU NO ERP, e quem aprova o quê virou cadastro (atravessa áreas)

O dono pediu o ambiente completo: gestão (cadastros, espelho, pendências),
"meu ponto" no celular, atestado com documento e aprovação, compensação, banco
de horas só para quem pode e alertas. Decisões dele: horários configuráveis,
**gestão dentro do ERP**, "gestão de competências — permissões de aprovações",
**só o DP vê atestado**. Plano em `app/apps/ponto/PLANO_FASE2.md`.

O que isso mexeu FORA da pasta do ponto, e por quê:

1. **As telas do ponto são rotas do blueprint do ERP**, registradas por
   `app/apps/ponto/gestao.py` através de uma importação protegida no fim de
   `erp/routes.py`. Assim herdam login, guarda NEGAR, menu e recorte por obra
   sem recriar nada; se o ponto falhar ao carregar, o ERP sobe sem o menu dele.
2. **Cinco ações e quatro seções novas** (`permissoes.py`, `secoes.py`) e a
   migração **082** do ERP, que dá as seções aos perfis semeados. É o que torna
   "quem aprova o quê" configurável perfil a perfil e pessoa a pessoa, como o
   resto do ERP — em vez de uma regra fixa no código do ponto.
3. **Atestado tem rota própria** de quem aprova afastamento: a ação declarada
   decide sozinha quem entra (regra do CLAUDE.md), e o papel de saúde não passa
   pela porta comum de documentos.

⚠️ **DUAS ATUALIZAÇÕES DE BANCO NA PUBLICAÇÃO**, em telas diferentes: a 082 do
ERP (Configurações › Aplicar atualizações do banco) e a 002 do ponto (Ponto ›
Configuração › Aplicar atualizações do ponto). Sem a 082, a tela do ponto não
abre para ninguém que tenha perfil cadastrado; sem a 002 do ponto, as telas
respondem "aplique as atualizações" em vez de quebrar.

### 03/10/2026 — O PONTO ELETRÔNICO virou a sexta área, e os cadastros são do ERP (atravessa áreas)

A empresa vai sair do Mobponto e bater ponto num sistema próprio (REP-P,
Portaria 671/2021). A especificação de partida pedia um módulo com cadastros
próprios de obra e de pessoa (`ponto_obras`, `ponto_colaboradores`). Foi
confrontada com o repositório antes do código, e três coisas mudaram o desenho:

1. **Obras e colaboradores já existem no ERP** (`obras` com latitude/longitude
   desde a migração 024; `colaboradores` desde a 026). Criar cópias seria a
   segunda cópia de obras e a TERCEIRA de pessoas (a Análise de SPs espelha o
   Pipefy em `analisesps.colaborador`). Com a decisão de 18/09 ("100% no ERP,
   nada de sistema paralelo"), o ponto **lê os cadastros do ERP** e guarda só o
   que o ERP não tem, no schema `ponto`. É a segunda amarra entre áreas depois
   do OFX de 24/09, protegida do mesmo jeito: um teste de contrato
   (`tests/test_ponto_banco.py::test_contrato_com_o_erp`) acusa se o ERP
   renomear uma coluna lida — ou mudar `erp/core/documentos/drive.py`, que o
   ponto também importa para as fotos. **Para quem mexer nesses arquivos: há um
   consumidor fora do ERP.**
2. **O ponto é a fonte da verdade do ponto** — decisão do dono, com todas as
   letras: *"não temos que adaptar o que temos ao Mobponto; é o inverso. Criamos
   uma solução robusta, definitiva, e as outras se conectam a ela."* A consulta
   da API devolve o formato do ponto (uma linha por batida); a folha da Análise
   de SPs vai se adaptar a ler daqui quando chegar a hora de migrar.
3. **Foto no Google Drive, não no banco** — decisão dele no mesmo dia ("lá o
   espaço é virtualmente infinito; na base de dados não"), e o disco do Render
   nunca foi opção. Se o Drive falhar, a batida não falha: a foto espera numa
   fila no banco e é reenviada depois.

O que a lei muda no desenho, e vale saber: a Portaria 671 veda impedir a
marcação do empregado. Por isso **batida fora da cerca da obra é ACEITA e
marcada "em análise"**, não recusada; recusa só por identidade (aparelho não
aprovado, pessoa não autorizada). E a marcação já nasce com NSR sem furo e hash
encadeado — o que o arquivo fiscal (AFD, fase 3) vai exigir.

### 01/10/2026 — a suíte em paralelo caía inteira no GitHub (driver do banco)

Desde a mudança de 29/09 (cada trabalhador do `-n auto` no seu banco), o
GitHub Actions falhava na `main` com 7.889 erros de preparação: o
`_banco_do_trabalhador` do `tests/conftest.py` abria a conexão com
`postgresql://` puro, e o SQLAlchemy 2.1 passou a ler isso como o driver
`psycopg` (versão 3), que não está no `requirements.txt` — só o `psycopg2`.
Rodando sem `-n`, o caminho nem é usado; por isso passou despercebido. Agora
o driver vai explícito, como o `db.py` de cada área já faz. A produção não foi
afetada: as três áreas com banco convertem a URL para `psycopg2` antes de
conectar. Achado e corrigido pelo chat do painel.

### 29/09/2026 — o FITID do Bradesco é um contador do arquivo (aviso para o ERP)

Achado no Análise de SPs (`HISTORICO.md`, leva 123): o Bradesco escreve no
`<FITID>` um contador que cresce de 22 em 22 dentro do arquivo e **recomeça a
cada download** — dois extratos baixados em dias diferentes repetem os mesmos
FITIDs para transações diferentes. O parser compartilhado
(`app/apps/erp/core/pagamentos/ofx.py`) usa o FITID como identidade sempre que
ele aparece uma vez só no arquivo, e isso produz dois estragos silenciosos:
linha nova tratada como "já importada" (36 de 53 num extrato real) e a mesma
transação importada duas vezes.

**O Análise de SPs deixou de usar a identidade do parser** e calcula a dele
pelo conteúdo (`conciliacao_ofx.identidade_da_linha`). **O parser do ERP não foi
tocado** — é outra área, e mudar a identidade lá muda o que o ERP já gravou. O
chat do ERP precisa decidir se a importação de extrato dele
(`core/pagamentos/service.py`) sofre do mesmo problema com o Bradesco e, se
sim, aplicar a mesma regra com uma refeitura das identidades já gravadas.

### 17/11/2026 — PARA QUE o ERP existe: substituir planilha, Pipefy e OMIE

Ele disse isto duas vezes no mesmo dia, a segunda depois de eu tratar o Pipefy
como opção viva:

> *"Não vai ter Pipefy mais. Preciso dizer de novo?"*

> *"O ERP vai substituir planilha e Pipefy e Omie."*

**Está registrado aqui, e não só no histórico do ERP, porque muda o desenho de
TODAS as áreas** — e porque chat novo não lembra de conversa, só do que está
escrito. O detalhe prático está no `CLAUDE.md`, na seção de mesmo nome.

**O que vira o quê:**

| Sai | Quem assume |
|---|---|
| Pipefy (cadastro de colaboradores, SPs, fluxos do DP) | ERP |
| Planilhas (Registro de Colaboradores, C. Diários, SPsBD) | ERP |
| OMIE (títulos, contas a pagar e a receber) | ERP |

**A consequência para quem for mexer em qualquer área:** importação de
Pipefy, de planilha e do OMIE é **ferramenta de mudança, não de operação** —
serve para trazer o que já existe, e não se desenha funcionalidade
dependendo dela para sempre. Integração de IDA (o ERP escrevendo em OMIE ou
em planilha) é caminho que vai morrer: antes de criar mais uma, perguntar se
não é o ERP que deveria ser a fonte.

⚠️ **E isto NÃO autoriza desligar nem apagar nada.** Os três estão em
produção e a empresa depende deles hoje; a ordem e o momento de cada
desligamento são decisão dele.

---

### 17/11/2026 — a suíte caiu de ~8 min para ~5 min, e o gargalo era UM arquivo

**Segunda cobrança dele sobre o mesmo assunto** (16/11/2026): *"eu havia
comentado da demora dos testes (…) precisa otimizar eles."* A primeira foi em
29/09, logo abaixo nesta lista — e o conserto de lá continua valendo. O que
apareceu agora é outro gargalo, criado depois.

**Onde estava:** a homologação por perfil (`tests/test_homologacao*_banco.py`)
tinha crescido para **1.659 casos num arquivo só**. A suíte roda com
`--dist loadfile`, que mantém os testes de um mesmo arquivo no MESMO
trabalhador — de propósito, para as fixtures de sessão não serem refeitas. O
efeito colateral: um processo trabalhava 8 minutos sozinho enquanto os outros
três ficavam ociosos. O arquivo ERA a suíte.

**Dois consertos, nenhum deles afrouxando regra:**

1. **Dividido em quatro arquivos** — leituras, telas, escritas e o roteiro — com
   o que é comum em `tests/homologacao.py`, que **não** é arquivo de teste (não
   começa com `test_`), é a peça que os quatro leem. Agora o paralelismo os
   alcança. Os mesmos casos continuam sendo conferidos, contra o mesmo Postgres.
2. **A senha de teste passou a ser embaralhada uma vez**, não uma por caso: eram
   1.659 × 63 ms para produzir sempre o MESMO texto. Embaralhar senha é caro de
   propósito — é o que torna inviável adivinhar senha por tentativa —, e em
   produção esse custo é a proteção. Nestes testes é desperdício puro: nenhum
   deles faz login por senha; todos entram pela sessão.

**Medido:** 11.500 testes, de ~491 s para **306 s** com quatro trabalhadores.

**A armadilha, para quem vier depois:** com `--dist loadfile`, um arquivo de
teste gigante é um gargalo invisível — a suíte "demora" sem que nenhum teste
individual seja lento. Se a demora voltar, o primeiro lugar a olhar é
`--durations=20`, procurando um ARQUIVO que concentra casos, não um teste caro.

---

### 29/09/2026 — a suíte de testes, de inviável a um comando

**Cobrança do dono, e procedente:** *"está demorando meia hora, uma hora para
fechar alguma coisa relativamente simples (…) está praticamente inviável
evoluir"*.

Três causas medidas, em ordem de custo:

1. **O schema era reconstruído A CADA TESTE.** Doze arquivos de teste faziam
   `DROP SCHEMA analisesps` e executavam os 36 arquivos de migração, por teste.
   São 727 testes de banco — cerca de **26 mil execuções de arquivo SQL por
   rodada**, todas construindo a mesma coisa. Agora o schema nasce **uma vez por
   sessão** (`banco_analisesps`, no `tests/conftest.py`) e as tabelas são
   esvaziadas entre os testes. Os cinco testes que apagam tabela de propósito
   (para provar que a tela avisa quando falta migração) usam
   `banco_analisesps_mutilado`, que reconstrói no fim.
2. **O banco de teste engordava até travar.** Aquele refaz-tudo deixava arquivos
   órfãos: 1,4 milhão deles. Com tanta coisa no diretório, a consulta que mede o
   tamanho do banco passou a levar **14 segundos por teste** — 83 s só no
   `test_saude_banco.py`. Recriado, caiu para 3 s. E a limpeza entre testes virou
   `DELETE` em vez de `TRUNCATE`, porque o `TRUNCATE` cria um arquivo novo por
   tabela: a sujeira por rodada caiu de 1,4 milhão para ~47 mil.
3. **Rodava tudo em um processo só.** Agora roda em paralelo (`pytest-xdist`,
   dependência NOVA e só de teste), **um banco por trabalhador** — e o que escolhe
   o banco é a própria **variável de ambiente**, porque vários testes a leem
   direto em vez de passar pela fixture. Trocar só a fixture derrubou 16 testes do
   painel na primeira tentativa, nenhum deles com defeito.

**Resultado:** a suíte inteira roda em **um comando, ~5min30s, 7.559 passando e
145 pulados**. Antes precisava ser quebrada em seis pedaços para caber no limite
de tempo de um comando.

⚠️ **A regra vale tanto quanto o conserto** (está no `CLAUDE.md`): **conserto
pequeno roda teste pequeno.** Rodar 7.700 testes para trocar uma linha de CSS não
é cuidado, é uma hora parada — e ela sai do tempo dele. A suíte inteira roda antes
de juntar na `main`, e quando se mexe em algo que atravessa áreas.

⚠️ **O Postgres de teste roda sem durabilidade** (`fsync=off`, `synchronous_commit=off`,
`full_page_writes=off`), no GitHub Actions e no `docker-compose.teste.yml`. É um
banco descartável: pagar por segurança de disco ali é comprar garantia que ninguém
usa. **Nunca em produção** — com fsync desligado, uma queda de energia corrompe o
banco.

⚠️ **E um teste que passava por acidente apareceu quando a suíte ficou rápida:**
`test_sem_a_tabela_a_tela_recebe_vazio_em_vez_de_estourar` dependia de outro teste
ter derrubado o schema antes. Agora ele diz a própria condição (sem
`DATABASE_URL`). Suíte lenta esconde teste frágil.


### 28/09/2026 — O FITID nem sempre identifica: 207 lançamentos perdidos em silêncio (atravessa áreas)

**O que o dono viu:** importou um extrato OFX da conta SOMABWS 22005 (banco
**520**), com período de 01/09 a 28/09, e a tela disse:

> *"Li 4 lançamento(s): 0 já estavam aqui e 4 são novos."*

**O arquivo tinha 211 transações.** 207 foram descartadas, sem nenhum aviso.

**A causa.** O parser (`app/apps/erp/core/pagamentos/ofx.py`) usa o `FITID` como
identidade da linha quando o banco o manda — premissa correta para Bradesco,
Itaú, BB, Caixa e Santander. **O banco 520 usa o FITID como CÓDIGO DO TIPO da
transação:**

| FITID | O que é | Quantas linhas no arquivo |
|---|---|---|
| `3121` | "Liberação de folha" | **110**, com valores e datas diferentes |
| `3029` | "Recebimento Pix" | **95**, idem |
| `7101` | — | 4 |
| `3074` | — | 2 |

Quatro FITIDs para 211 transações. O parser via "FITID repetido" e descartava
como duplicata — comportamento que estava até **escrito num teste** como se
fosse a verdade (*"quando o banco MANDA o identificador, ele manda a verdade"*).

**A regra nova, e ela é conservadora de propósito:** o FITID continua mandando
**enquanto se comportar como identificador**. Só quando o MESMO FITID aparece com
**conteúdo diferente** (outra data, outro valor, outro histórico) é que ele deixa
de ser identidade — porque aí, por definição, ele não identifica transação
nenhuma, e vale o mesmo caminho de quem não manda FITID (data+valor+histórico, com
a ordem da repetição).

⚠️ **Banco de FITID único não sente diferença alguma** — a identidade das linhas
dele continua byte a byte a mesma. Isso não é detalhe: se mudasse, **todo extrato
já importado voltaria a entrar em duplicidade** na próxima importação. Há teste
travando exatamente isso.

### A lição que vale mais que o conserto: a receita estava em DOIS lugares

`conciliacao_ofx.impressao_da_linha`, no Análise de SPs, **recalculava** a
identidade — `fitid or (data|valor|memo|doc)` — porque na leitura a conta ainda
não é conhecida. Era uma segunda cópia da regra, com a mesma suposição errada.
**Consertar só o parser não teria adiantado:** aquela cópia recolapsaria as 211
linhas em 4 de novo, e o defeito voltaria com cara de outro defeito.

É exatamente o risco registrado na decisão de 24/09/2026 (importar em vez de
copiar), só que uma cópia havia sobrado. Agora o parser devolve a identidade
pronta no campo `LancamentoOFX.identidade`, e quem grava só acrescenta a conta.
**Uma regra, um lugar.**

### E a rede de proteção, que é o que impede a próxima

O que custou a investigação não foi perder as linhas: foi **a tela não avisar**.
"Li 4 lançamento(s)" com ar de tudo certo é pior que um erro, porque convence.

Entrou `contar_transacoes()` no parser: quantos blocos `<STMTTRN>` o arquivo TEM,
antes de qualquer decisão. A conferência compara com o que foi reconhecido e,
quando os dois não batem, a tela mostra **em vermelho, antes de qualquer botão de
gravar**: *"o arquivo tem 211 transações e eu só reconheci 4"*. Enquanto baterem,
não aparece nada.

### 27/09/2026 — A regra da FILA no `CLAUDE.md` ganhou dentes (atravessa áreas)

O dono cobrou **três vezes**, em chats diferentes, a mesma coisa: quando ele passa
três, quatro tarefas num pedido só, aquilo é uma **fila, não um cardápio**. A
terceira vez foi com irritação explícita:

> *"O que é que eu preciso fazer para não haver essa pausa? Que é irritante e
> constante."*

A resposta honesta é **nada — a falha é do assistente**. O `CLAUDE.md` já tinha a
seção da fila; faltava o gatilho concreto, porque a pausa acontece por um motivo que
parece cuidado: anunciar "agora vou fazer X" **sente-se** como transparência, e é
uma ida e volta dele, que pode demorar horas.

Entraram no `CLAUDE.md`: dois itens novos em "O que NÃO é motivo para parar"
(**anunciar o que você vai fazer em seguida** e **ter algo travado**) e um teste
literal antes de enviar qualquer resposta:

> *"Existe, na minha própria resposta, alguma frase do tipo 'vou fazer X'? Se existe
> e X não depende dele → NÃO ENCERRE. FAÇA X AGORA."*

Fica aqui, e não só no `CLAUDE.md`, porque **é comportamento das cinco áreas**: o
mesmo erro foi cobrado no chat do ERP e no do Análise de SPs no mesmo dia.

### 24/09/2026 — O Análise de SPs passou a IMPORTAR código do ERP (atravessa áreas)

A Conciliação Bancária nova (`app/apps/analisesps/conciliacao*.py`) lê extrato
OFX. Um parser de OFX **já existia**, no ERP:
`app/apps/erp/core/pagamentos/ofx.py` — funções puras, sem banco, sem
dependência externa, rodando em produção desde julho.

**A decisão foi IMPORTAR, e não copiar.** O motivo não é economia de linhas: é
que aquele arquivo já pagou o preço de duas armadilhas que ninguém descobre de
novo sem se machucar — o FITID como identidade da linha, e a ORDEM da
repetição quando o banco não manda FITID (sem ela, dois PIX iguais de R$ 1.500
no mesmo dia viravam UM, e o extrato passava a divergir do banco em silêncio;
achado em 11/09/2026). Uma cópia começaria certa e divergiria calada na
primeira correção que só um dos lados recebesse.

**O preço, e ele é real: existe agora uma amarra entre duas áreas.** Se o chat
do ERP mover, renomear ou mudar a forma daquele arquivo, a tela de Conciliação
para de ler extrato. Duas proteções:

1. **Um teste guarda o contrato** — `tests/test_analisesps_conciliacao.py`
   importa o parser e confere os campos que a Conciliação lê. A quebra aparece
   na suíte do GitHub Actions, e não na tela do dono no meio de uma
   conferência.
2. **Está escrito no alto dos dois arquivos** que usam a importação, com o
   porquê.

**Para quem mexer no `erp/core/pagamentos/ofx.py`:** ele tem um segundo
consumidor fora do ERP. Mudança de assinatura ou de campo do `LancamentoOFX`
precisa olhar o `analisesps/conciliacao_ofx.py` junto.


### 22/09/2026 — O CURINGA DO ENCURTADOR NÃO PEGA MAIS TUDO (atravessa áreas)

Achado numa varredura de uso do ERP: a rota `/<codigo>` do encurtador é um
curinga que pega **qualquer** endereço de um pedaço só que nenhum dos 18
módulos reconheceu — e consultava a planilha do Google **pela internet**, sem
cache, respondendo **erro 500** quando a consulta falhava.

Quem caía nela todo dia era `/favicon.ico`, que o navegador pede sozinho ao
abrir a tela de entrada do ERP. Também caía qualquer endereço digitado torto,
link velho ou robô de busca.

**Por que importa mais do que parece:** a produção roda com `--workers 1
--threads 4`. Cada endereço errado prendia uma das quatro linhas de
atendimento numa ida à internet. Não aparecia em lugar nenhum — só no log,
como um 500 entre outros.

O que mudou, em `app/apps/encurtador/`:

- **peneira por FORMA** no curinga: código curto é uma palavra sem ponto;
  arquivo tem extensão. O que tem ponto, ou é nome de serviço conhecido
  (`favicon`, `robots`, `sitemap`, `health`…), responde 404 em 2 milésimos sem
  sair da máquina;
- **planilha fora do ar vira 404**, não 500 — quem clicou pediu um link, e o
  link não foi achado;
- **cache de 60 segundos** das linhas da planilha, com limpeza ao gravar um
  link novo (senão ele demoraria até um minuto para funcionar).

**Vale para quem for criar rota curinga em qualquer módulo:** rota que casa
com tudo tem de peneirar antes de fazer trabalho caro, e falha de serviço de
fora nunca deve virar erro 500 para quem está na frente da tela.

O restante da varredura — quatro campos da obra que não gravavam, o tipo da
chave Pix do colaborador, cinco "falha do sistema" que viraram recado, e a
tela recusada que mostrava JSON cru — está em `app/apps/erp/HISTORICO.md`.


### 22/09/2026 — PERCORRER A CADEIA INTEIRA É UM TIPO DE PROVA QUE A SUÍTE NÃO DÁ

O dono pediu para simular tudo, do cadastro do CNPJ à conciliação. Feito num
banco criado do zero (`schema.sql` + as 81 migrações), 37 passos por HTTP, com
três sessões diferentes — parte do que se quer provar é que **uma pessoa
sozinha não consegue fazer os dois lados de um controle**.

**Achou uma função de regra de negócio sem nenhum chamador**: `homologar_conta`
existia, e nem rota, nem botão, nem teste a chamavam. Num banco novo isso
travava o ERP inteiro — nenhum pagamento por Pix ou TED chegava ao fim, e a
tela não dizia por quê. Cada peça, lida sozinha, estava certa; **o vão entre
elas é que não existia**, e vão não aparece em revisão de código nem em teste
de unidade.

**Achou também uma trava que estava na docstring e não no código**: a promessa
de que quem cadastra a conta bancária não a homologa — o controle contra o
golpe da troca de conta. Comentário não é trava.

**A decisão que fica:** quando uma área passa a conversar com outra, percorrer a
cadeia inteira num banco limpo é obrigatório antes de dizer que está pronto. O
que a varredura achar vira teste de verdade; o roteiro em si não entra no
repositório, porque ele fala com um ERP rodando e não é teste automatizado.

O detalhe de tudo que foi achado está em `app/apps/erp/HISTORICO.md`, e a maior
lacuna — Suprimentos e Financeiro ainda não se encontram — em
`app/apps/erp/PERGUNTAS.md` §3u.


### 22/09/2026 — FORMATO DE CAMPO É DO `erp_base.html` (mexe no `CLAUDE.md`)

O dono, depois de horas usando o ERP: *"todas as telas têm algum detalhe assim
(…) acho que tem que fazer uma varredura mais profunda."* Máscara de CNPJ
faltando, célula comendo o fim da descrição, busca travando ao digitar.

**A decisão não foi O QUE consertar, foi ONDE.** Tela por tela custaria dias e
deixaria de fora a próxima que alguém escrever — que é como o problema nasceu.
Então máscara, formatação e busca passaram a viver no `erp_base.html`, e o
observador que já punha caixa de busca em lista longa passou a aplicar também
as máscaras, reconhecendo o campo pelo NOME.

**Vale para quem for escrever tela nova, em qualquer área que use o
`erp_base.html`:** não recriar máscara dentro da tela. Dê ao campo um nome que
diga o que ele é (`cnpj`, `cpf`, `documento`, `telefone`, `cep`) e a formatação
vem sozinha; a exceção se marca no campo (`data-sem-mascara`).

**O defeito que quase passou merece ficar escrito**, porque é o tipo que
sobrevive a revisão de código: o reconhecedor aceitava só hífen e sublinhado
como fronteira do nome, e como o texto examinado é `"id nome"`, o CNPJ pegava
(pelo `_` de `cnpj_cpf`) e o telefone não. **Funcionava o bastante para parecer
certo.** Só apareceu ao digitar um telefone de verdade no navegador.


### 09/10/2026 — A TELA DE FATURAMENTO É DO ANÁLISE DE SPs (atravessa áreas)

**Para o chat do Análise de SPs, que é quem vai construir a tela.** O dono pediu
uma tela de **Faturamento** para fazer a gestão das notas emitidas — ver
faturamento, baixar a nota, gráfico de evolução, filtros — em vez de trabalhar
na planilha "Notas BWS", que ele chama de bagunça.

**A base de dados dela já existe e já está no ar.** Foi construída na área
`emissaonf` em 09/10/2026, porque é o emissor que produz o dado:

- **aba `Base Faturamento`**, na planilha das notas (`1NOEzey3…PpEbU`), 64
  colunas, **uma linha por nota**;
- o emissor grava nela a cada emissão (e continua gravando na "Notas BWS"
  também, por decisão do dono, até a base nova estar conferida);
- a tela `/emissao/faturamento` traz as notas antigas, em lotes;
- a tela `/emissao/omie` confere os tributos contra o título do Omie.

> 📄 **Leia `app/apps/emissaonf/FATURAMENTO.md` antes de começar a tela.** Está
> lá: o nome e o significado de cada uma das 64 colunas, de onde cada uma vem,
> **o que está vazio e por quê**, e as regras que não dá para adivinhar.

**Os três pontos que mais importam para quem monta a tela:**

1. **A C. Diários NÃO está na base, de propósito.** Obra, contrato, tributação,
   município, **empresa** e **SCP** são atributos da obra — a tela cruza pela
   coluna `obra_codigo`. Nem toda obra é faturada no CNPJ da BWS, e algumas são
   SCP com CNPJ próprio: é um eixo de visualização que ele quer.
2. **Cada tributo aparece duas vezes:** o que a nota declarou e o que está no
   título do Omie, mais os campos `divergencia_tributos` e
   `divergencia_recebimento`. Eles ficam **vazios** quando não há com o que
   comparar — vazio não é zero, e mostrar "conferido" ali seria mentira.
3. **O número da nota tem 13 dígitos no padrão nacional** (ano + sequencial).
   Há a coluna `nota_sequencial` com o número curto, que é por onde o dono
   procura.

### 07/10/2026 — A PREFEITURA DESLIGOU O MODELO DA NOTA (atravessa áreas)

A prefeitura de Eusébio desativou o modelo ABRASF, por causa da obrigatoriedade
do IBS/CBS, e passou a aceitar só a DPS do padrão nacional. A emissão de NFS-e
ficou parada e foi migrada no mesmo dia. O detalhe está no `HISTORICO.md` da
área; aqui fica o que atravessa áreas.

**1. O `el_nfse_nacional.py` deixou de ser código só do ERP.** Ele vivia na pasta
do `emissaonf` sem ninguém de lá o importar — existia porque o ERP o usa na
emissão automática (ver a entrada de 10/09/2026). Agora ele é **o coração da
emissão do `emissaonf`**, e continua sendo usado pelo ERP. Mexer nele atinge as
duas áreas, e isso tem de estar escrito em algum lugar que as duas leiam.

**2. O ERP tem uma inversão do ISS retido, e ela NÃO foi corrigida aqui.** O
campo `tpRetISSQN` do layout nacional significa **1 = NÃO retido** e **2 =
retido pelo tomador**. O `emissaonf` estava invertido e foi consertado. O ERP
tem a mesma inversão, em
`app/apps/erp/core/notas_emitidas/automatica.py` (`tp_ret_issqn=(1 if obra.iss_retido else 2)`),
e não foi mexido porque a regra do `CLAUDE.md` é não mexer nas outras áreas.

**Por que isso é sério e não um detalhe:** uma nota com ISS retido que declare
"não retido" diz à prefeitura que o imposto é devido pela empresa, e não pelo
tomador que já descontou. Em nota fiscal, que não se apaga. **Atenuante:** a
emissão automática do ERP pode nunca ter sido usada em produção — conferir antes
de tratar como incidente.

**2-B. E o ERP tem o MESMO defeito do grupo de obra (08/10/2026) — também não
corrigido aqui.** A plataforma nacional **exige o grupo de obra** quando o código
do serviço é de construção civil (erro **E0370**, treze subitens, entre eles o
**07.02.02**). O `emissaonf` descobriu isso do jeito caro: a nota 3281 foi aceita
pelo município e recusada no nacional, e a recusa só apareceu numa tela de
pendências do portal, um dia depois. O `emissaonf` foi consertado — passou a
mandar o CNO da obra.

O ERP monta o `DadosDPS` na mesma função que tem a inversão do ISS
(`app/apps/erp/core/notas_emitidas/automatica.py`), com
`c_trib_nac=COD_TRIB_NAC_EMPREITADA` e **sem o grupo de obra**. O campo novo
`DadosDPS.obra` nasce `None`, então o ERP continua funcionando exatamente como
antes — e exatamente como antes ele vai levar E0370 na primeira emissão real de
serviço de construção.

**O que o chat do ERP precisa fazer:** preencher `obra=GrupoObra(c_obra=<CNO>)`.
O ERP tem onde guardar — o cadastro de obra já prevê a matrícula CNO. E vale
notar: **nenhum teste de schema pega isso**, porque no XSD o grupo é opcional; a
obrigatoriedade é regra de negócio da plataforma.

**2-C. ⚠️ A credencial do OMIE está em texto claro no Apps Script da planilha
(09/10/2026).** Ao mandar o projeto do Apps Script da planilha "Controle de
Impostos e Emissão de Nota" para análise, apareceu que o arquivo
`OmieRateiroeConsulta.gs` traz, em texto claro, as chaves que o código chama de
`OMIE_APP_KEY` e `OMIE_APP_SECRET` — e também a URL do webhook do Make
(`WEBHOOK_BASE`). Quem abre o editor de script da planilha tem a credencial do
OMIE da empresa.

**Os valores não entram aqui, e não entraram no repositório** — conferido: não
estão em nenhum arquivo nem no histórico do git. **A ação é do dono: trocar na
origem**, no painel do OMIE, e passar a ler de onde o repositório já lê.

No repositório o padrão sempre foi outro: `app/apps/emissaonf/omie.py` lê
`OMIE_KEY` e `OMIE_SECRET` da aba Credenciais. É o mesmo tipo de incidente do
`EL_NFSE_TOKEN` (§9) — e, como lá, o que resolve é a troca na origem, não apagar
o arquivo.

**3. Os schemas oficiais da NFS-e nacional entraram no repositório**
(`app/apps/emissaonf/xsd_nacional/`). São 240 KB de `.xsd` do pacote que a
prefeitura distribui. Não é documentação: é a regra que o teste aplica. Foi
assim que as duas armadilhas da migração apareceram **antes** de qualquer nota
sair. Se o ERP for emitir pelo mesmo caminho, vale usar o mesmo teste.

**4. Nenhuma dependência nova.** `lxml`, `signxml` e `cryptography` já estavam
no serviço.

**A lição que vale para fora desta área:** quando a única prova de que um código
funciona custa um ato irreversível, a conferência tem de ser trazida para dentro
— um schema oficial versionado, uma resposta de servidor montada à mão, um
ambiente de ensaio. Nesta migração as três coisas pegaram erro real: a inversão
do ISS e a dedução de material que teria recriado o incidente de setembro.


### 21/09/2026 — A EMISSÃO DE NFS-e GANHOU MEMÓRIA (atravessa áreas)

No mesmo dia em que entrou na tabela sem `README.md` nem `HISTORICO.md` (ver a
entrada logo abaixo), a área ganhou os dois. Por isso o `CLAUDE.md` mudou: a
linha da tabela deixou de avisar que os arquivos não existem e passou a apontar
para eles, e o aviso abaixo da tabela deixou de pedir "a primeira entrega é a
memória" e passou a apontar a seção de perguntas em aberto.

**Duas coisas do jeito como isso foi feito merecem virar regra para a próxima
área sem memória:**

1. **O histórico diz de onde cada parte veio.** Metade saiu do código, lido de
   ponta a ponta; a outra metade saiu do relato do dono sobre o que só ele
   sabia — incidentes, valores, o que já foi consertado no mundo. São duas
   fontes com confiabilidade diferente, e misturá-las sem dizer qual é qual
   faria a próxima sessão confiar demais no que é lembrança.
2. **O histórico tem uma seção de perguntas em aberto**, separada das
   pendências. Pendência é trabalho que se sabe fazer; pergunta em aberto é
   trabalho que **não se pode** fazer sem uma resposta do dono, porque o estado
   do mundo mudou desde o último chat.

**Uma correção que esse levantamento produziu, e que vale registrar porque era
uma decisão de negócio errada:** o relato do dono dizia que o conserto do
`ValorDeducoes` (o ISS que a prefeitura calculava sobre o valor cheio) estava
esperando para subir, e que nenhuma nota nova deveria ser emitida antes disso.
Conferido no código da `main`: ele subiu em 11/09/2026, no commit `f2d93c8`. O
que continua pendente é o **passivo** — as notas emitidas com dedução de ISS
antes daquela data estão com ISS a maior na prefeitura e precisam ser
substituídas.

Também mudou uma linha de código da área, por causa de um card que não abria: a
C. Diários identifica a obra por **dois** códigos (primário e secundário), e a
emissão só procurava pelo primário. Detalhe no `HISTORICO.md` da área.


### 15/10/2026, 14:49 — Falta de memória (OOM) no Render: o ponto medido, não é ele (atravessa áreas)

O serviço caiu por memória ("Ran out of memory (used over 2GB)"), e o dono viu
um pico de **77%** no gráfico num horário SEM batida de ponto (só cadastros).
- **O ponto foi medido e não acumula:** gunicorn igual ao da produção, 3.000 fotos
  tratadas seguidas (o trabalho de um dia de batidas) — memória do processo de
  191 MB para 216 MB, e parou. Com `MALLOC_ARENA_MAX=2`, 188 → 211 MB (sem
  diferença que justifique mexer).
- **O que rodava nos 2 minutos antes da queda (log do dono):** Análise de SPs
  lendo comprovantes ("cota do Google em sicredi_…pdf — nova tentativa"), envio ao
  Dropbox, `/compilar` (PDF, pelo Make), `/api/processarnovasp/executar`,
  `/api/validasp/executar`. A Análise de SPs roda suas tarefas em PROCESSO
  SEPARADO (`tarefas.disparar` → `executar_sync`), que carrega o sistema de novo e
  soma memória dentro dos MESMOS 2 GB do serviço. Suspeita principal: PDFs e
  imagens dessas tarefas (e do `pdf_processor`) ao mesmo tempo.
- **Decidido pelo dono no mesmo dia:** o plano do Render subiu para **4 GB e 2 CPUs**
  (de US$ 25 para 85/mês) — o ponto começa a valer em 16/10, e uma queda derruba a
  batida também. Pode voltar para 2 GB depois que a causa for tratada na raiz.
- **Ainda em aberto:** nos chats da Análise de SPs / pdf_processor, medir o pico de
  memória de cada tarefa pesada e não deixar duas rodarem juntas.
- ✔ **FEITO em 21/12/2026:** a tela de saúde (`erp/core/comum/saude.py`) calculava
  a porcentagem sobre um teto FIXO de 2048 MB — com 4 GB, mostrava **o dobro** do
  real e o aviso de 80% disparava na metade do caminho. Agora o teto vem de
  `ERP_MEMORIA_TETO_MB` (padrão 4096). ⚠️ **Durou dois meses porque um teste
  VERDE afirmava `teto_mb == 2048`** — teste que repete a constante do código não
  protege nada; o de agora trava a relação com o plano de verdade.
- ⚠️ No mesmo log, o `secret` do webhook do chatbot aparece na URL
  (`/api/chatbot/webhook?secret=…`): fica gravado no log do Render. Levar ao chat
  da Mensageria — trocar o segredo e passá-lo fora da URL.

### 15/10/2026 — O serviço reinicia a cada 5000 acessos, não 1000 (atravessa áreas)

`--max-requests 1000 --max-requests-jitter 100` virou `5000` e `500` no
`Procfile`, decisão do dono depois do teste de carga do ponto na produção (5
aparelhos simulados, ~6× o pico de batidas): memória com pico de 32% dos 2 GB, e a renovação
do serviço — ~15–20 s sem resposta no Render, com as conexões abertas caindo —
era o único ponto ruim; com 1000 ela cairia uma vez por manhã no pico das
batidas. **O Start Command do Render sobrescreve o Procfile**: o dono trocou lá o
mesmo texto no mesmo dia, e o teste repetido com 10 aparelhos simulados deu zero
erros. Caminho de volta: 1000 e 100, nos dois lugares.

### 22/09/2026 — O serviço reinicia a cada 1000 acessos, não 150 (atravessa áreas)

`--max-requests 150 --max-requests-jitter 40` virou `1000` e `100`, no
`Procfile`. Com `--workers 1`, o reinício a cada ~150 acessos fazia TODA
requisição esperar a partida do monorepo inteiro e apagava as listas guardadas
em memória do painel — o dono sentiu como "uma hora é rápido e outras nem
vai". As métricas de 08–10/09 mostraram memória entre 15% e 45% dos 2 GB, com
folga para afrouxar. Decisão do dono, em 22/09.

**O Start Command do Render sobrescreve o Procfile**: o dono colou o mesmo texto lá
no próprio dia 22/09 — os dois estão iguais (`CLAUDE.md` › Gunicorn tem o
comando inteiro).
Se a memória voltar a subir, o caminho de volta é o mesmo texto com 150.
`--workers 1` continua obrigatório: há estado em memória por processo.

### 21/09/2026 — A EMISSÃO DE NFS-e VIROU A QUINTA ÁREA (atravessa áreas)

O dono decidiu abrir um chat próprio para o `emissaonf` e pediu que ele
entrasse na tabela de áreas do `CLAUDE.md`, para todo chat novo já nascer
sabendo que ele existe.

**Por que isto merece registro, e não é só uma linha numa tabela:** a área
entrou **sem memória**. É a única das cinco sem `README.md` e sem
`HISTORICO.md` — ~7.000 linhas em 48 arquivos, e a dívida está anotada neste
mesmo arquivo há meses (*"ainda não documentado aqui"*, *"documentar na
próxima vez que mexer"*).

Botá-la na tabela apontando para arquivos que não existem seria pior do que
deixá-la de fora: o chat novo leria a linha, não acharia nada e começaria a
programar às cegas. Então a linha **diz que eles não existem** e o `CLAUDE.md`
ganhou um aviso logo abaixo da tabela: **a primeira entrega de quem abrir um
chat nessa área é a memória, não código.**

**Dois riscos próprios dela ficaram escritos junto, porque não existem nas
outras quatro:**

1. **Nota fiscal emitida não se apaga.** Cancelar ou substituir tem prazo e
   regra da prefeitura, e nem todo município aceita. É o risco mais alto do
   repositório — maior que escrever no OMIE, onde no pior caso se apaga um
   título.
2. **Ela usa o certificado digital A1 da empresa.** Vale a mesma regra do
   Análise de SPs: o arquivo e a senha nunca entram no chat. E há precedente
   de credencial vazada justamente aqui — o `EL_NFSE_TOKEN` ficou no histórico
   do repositório até ser trocado na origem (ver neste mesmo §9).

Nada de código mudou. Só o `CLAUDE.md` e este arquivo.


### 18/09/2026 — O SISTEMA SUGERE; QUEM MANDA É GENTE (atravessa áreas)

Ao ver o disparo automático de cotação funcionando, e depois de eu propor que o
passo seguinte fosse mandar e cobrar sozinho, o dono fechou a questão:

> *"Disparar sozinho eu acho que nem é o ideal. O sistema pode ter até a
> inteligência de fazer isso, mas se a gente fizer isso corre o risco de, enfim,
> tem algumas nuances que só o humano sabe o que deve ser feito. Então eu acho
> que realmente não deve ser disparado nada sozinho. A cobrança também não deve
> ser feita sozinha, mas eu quero que o sistema SUGIRA o que deve ser cobrado."*

**A regra, para qualquer área:** automação do ERP vai até **montar e apontar**.
O ato que sai da empresa — e-mail ao fornecedor, cobrança, protocolo, envio de
documento a terceiro — **espera um clique de gente**. Não é limitação técnica:
é que o custo de uma sugestão ruim é desmarcar, e o de um envio errado é a
relação com quem recebeu.

**O corolário que decide o desenho das telas:** quando o sistema aponta algo,
ele diz **o que sabe**, não o que deduz. Na cobrança de cotação, ele sabe que o
e-mail saiu e que nenhum preço foi lançado; **não sabe** se o fornecedor
respondeu — pode ter respondido por WhatsApp, e o comprador ainda não digitou.
Por isso toda lista de "pendências" ganha uma saída de "isso já foi resolvido
por fora", com o mesmo peso do botão de agir.

### 18/09/2026 — INTELIGENTE DEPOIS, MAS GUARDANDO DESDE JÁ (atravessa áreas)

> *"A gente não já pode deixar ele pronto para isso? Enquanto não tem
> inteligência, ele trabalha de forma automática (…) os dados que a gente vai
> trabalhar já estarem sendo guardados, para que os compradores vão aos poucos
> alimentando."*

**A decisão, e por que ela vale para toda área:** um sistema que decide por
regra fixa está chutando com educação; um que decide por resultado medido está
medindo. A diferença não é o algoritmo — é o histórico, e histórico não se
compra, só se acumula. Então funcionalidade nova **guarda desde o primeiro dia
os carimbos que um dia permitirão medir**, mesmo sem nenhuma inteligência
ligada: quando aconteceu, quem respondeu, por qual canal, quanto demorou,
cumpriu o prazo.

Duas travas, também gerais:

1. **Derivar, não guardar nota.** Indicador se calcula na hora a partir dos
   fatos (`core/suprimentos/desempenho.py`). Nota gravada envelhece e mente.
2. **Amostra mínima antes de mandar em qualquer coisa.** Abaixo dela o
   indicador existe, é mostrado, e **não pesa** — vale a regra fixa. Sem isso,
   quem foi chamado uma vez e respondeu aparece com "100%" e passa na frente de
   quem atende a empresa há dois anos.

### 18/09/2026 — TUDO no ERP: nada de sistema paralelo, nada de dado antigo

Ao aprovar o módulo de Acompanhamento (`app/apps/erp/ACOMPANHAMENTO.md`), o dono
fechou duas questões que estavam em aberto desde o começo do projeto:

> *"Não vamos usar nenhum outro recurso. A ideia é a gente fechar **100% toda a
> movimentação da empresa no ERP**. E o que ele não estiver atendendo, a gente
> vai ajustar para poder atender. Não vamos utilizar Pipe, **nem trazer dados
> antigos de lá** — só as coisas novas mesmo."*

**O que isso decide, e vale para toda área:**

1. **Não existe convivência com ferramenta de fora.** Buraco no ERP não é motivo
   para voltar ao Pipefy (nem a planilha, nem Asana): é motivo para ajustar o
   ERP. Propor "enquanto isso, continue no X" deixou de ser uma saída aceitável.
2. **Módulo novo nasce vazio.** Não se importa histórico do Pipefy. Isso poupa
   importação suja e, mais importante, evita que a tela de pendências nasça
   cheia de assunto que ninguém vai tocar — que é o jeito mais rápido de ela
   perder credibilidade.
3. **Migração de dado antigo continua valendo onde já existe** (fornecedores,
   insumos, plano de contas, obras): a decisão é sobre o ACOMPANHAMENTO e sobre
   ferramenta paralela, não sobre cadastro que o ERP precisa para funcionar.

Junto veio uma exigência de forma que vale para tela nova: *"é interessante
também que tenha um visual agradável das informações"*. Numa tela feita para ser
olhada de relance, tabela crua não cumpre a função — a pessoa abre um por um e o
módulo não trabalha.

### 17/09/2026 — um cadastro, uma porta (regra de desenho, atravessa áreas)

O dono, ao ver dois botões para cadastrar empresa: *"não gostei (…) você abre os
campos normal, mas DENTRO do cadastro a opção de adicionar o Cartão CNPJ (…)
isso tem que replicar para todas as outras áreas — o funcionamento do sistema
tem que ser similar"*.

A regra ficou escrita no `CLAUDE.md`: **um cadastro tem uma porta** (o
formulário), e o documento que o preenche é um atalho DENTRO dele, no topo,
nunca um segundo botão ao lado. Dois caminhos paralelos obrigam a pessoa a
escolher antes de saber a diferença — e é assim que um sistema deixa de ser
intuitivo sem que ninguém consiga apontar onde.

A peça compartilhada é `abrirCadastroDeEmpresa`, no `erp_base.html`.


### 17/09/2026 — um teste do Análise de SPs quebrava sozinho (atravessa áreas)

`tests/test_analisesps_certificados.py::test_o_arquivo_guardado_NAO_e_legivel`
conferia `b"BWS" not in <cifrado>`. O cifrado é base64 com nonce novo a cada
chamada: três letras aparecem por acaso num texto desse tamanho mais cedo ou
mais tarde — e apareceram, travando uma publicação do ERP que não tinha nada a
ver com certificados.

Passou a conferir **trechos do próprio certificado** (24 bytes do começo, do
meio e do fim), que é o que o teste realmente quer provar: nenhum pedaço
reconhecível sobrevive à cifra. A garantia continua de pé e o resultado deixa de
depender de sorte.

**A regra que fica:** teste que falha sem defeito nenhum é pior do que teste
nenhum — ensina a equipe a rodar de novo até passar, e no dia do defeito de
verdade ninguém acredita nele.


> Lista para manter contexto de decisões já tomadas.

- **2026-09-13 — PROJETO agrupa obras, e o alcance do operador tem três
  alturas (migração 066).** Pedido do dono: *"com projetos eu faço uma
  associação de algumas obras e coloco todas dentro do projeto (…) eu poder
  visualizar o projeto, ou seja, o somatório daquelas obras"*, e *"poder
  adicionar ao usuário a obra, ou um projeto, ou todas as obras, ou uma empresa
  ou outra empresa"*. A hierarquia do sistema passou a ser **empresa › projeto
  › obra**, com o projeto opcional.
  **Regra de engenharia que fica: a OBRA continua sendo a unidade do recorte.**
  Empresa e projeto são apenas jeitos de NOMEAR um conjunto de obras, e esse
  conjunto é resolvido na CONSULTA (`permissoes._obras_designadas`), nunca
  copiado para `usuario_obras` no momento da marcação. Duas consequências: obra
  nova dentro de um projeto já marcado entra sozinha no alcance de quem tem o
  projeto; e todo o recorte que já existia passou a obedecer empresa e projeto
  sem uma linha a mais em cada tela.

- **2026-09-13 — O PERFIL ESCONDE A ÁREA QUE NÃO LIBERA.** Decisão do dono:
  *"se a pessoa está liberada apenas pra visualizar lançamento financeiro, ela
  não tem que ver nada do suprimento"*. Módulo, abas e cartão da tela de início
  passaram a ser filtrados pela ação que CADA TELA declara — lida do próprio
  `@permissao`, e não de uma segunda lista. Para isso, cinco telas que só
  pediam `ver_erp` ganharam ação própria (`ver_titulos`, `ver_fundo_fixo`,
  `ver_empreitas`, `ver_obras`, `ver_locacoes`), todas nascendo liberadas para
  os onze perfis prontos. **Regra que fica: aba de menu tem ação própria — se
  ficar só com `ver_erp`, ela aparece para todo mundo, e há teste estrutural
  cobrando isso.** Esconder não é trava: a trava segue sendo a recusa da rota.

- **2026-09-13 — O PERFIL DE ACESSO VIROU CADASTRO (migração 065).** Pedido do
  dono, no modelo do banco dele: *"eu cadastro usuários e cadastro perfil. O
  perfil eu digo: esse perfil tem acesso a isso, aquilo e aquilo outro. E o
  usuário está dentro daquele perfil (…) só que tem uma diferença do Bradesco,
  porque tem a questão da obra"*. Ele veio com uma reclamação junto — *"não era
  pra gente estar discutindo tanto isso repetidamente"* —, e a reclamação era
  procedente: quem podia o quê estava colado ao NOME DO CARGO, em código, e
  qualquer ajuste exigia programador.
  **Como ficou:** perfil é cadastro, com um nível por seção (**NADA / LER /
  EDITAR**) nas 23 seções do sistema, em `core/auth/secoes.py`; as **obras
  continuam sendo do operador**, não do perfil, porque duas pessoas do mesmo
  perfil acompanham obras diferentes. **A guarda de rota NÃO foi reescrita** —
  as ações e o `@permissao` de cada rota são os mesmos; só mudou de onde sai o
  conjunto de ações de uma pessoa. Se a camada nova falhar, ela concede de
  MENOS, nunca de mais.
  **O cargo (`usuarios.perfil`) continua existindo** e decide para quem ainda
  não tem perfil apontado; sai numa migração futura. **Regra que fica: o
  arquivo `.sql` que semeia os perfis é GERADO a partir da tabela de cargos, e
  há teste com banco real cobrando que cada perfil pronto responda igual ao
  cargo, ação por ação** — a versão escrita à mão dava aprovação de pagamento a
  quem só confirma, e foi essa conferência que pegou.

- **2026-09-12 — Só diretoria, financeiro e ADMIN enxergam a base inteira.**
  Palavras do dono: *"com exceção dos perfis de diretoria e financeiro, o
  natural é visualizar somente as obras associadas no cadastro do operador"*.
  `VE_TUDO` encolheu de seis perfis para três; GESTOR_OBRA, APROVADOR e
  CONSULTA passaram a enxergar só as obras marcadas no cadastro deles.
  ⚠️ **Quem estiver sem obra marcada não vê quase nada** — sobra só a própria
  autoria. É o padrão NEGAR, e exige ajuste de cadastro ao publicar.
  **Regra que fica: enxergar a empresa inteira é exceção, e a exceção tem
  nome.**

- **2026-09-12 — Dependência nova: `erpbrasil.edoc` e `erpbrasil.assinatura`.**
  Para a busca automática de notas na Receita, no Análise de SPs. **Autorizada
  pelo dono**, que perguntou se "biblioteca" era código de terceiro, ouviu que
  sim e mandou fazer. O que ela resolve é a **assinatura digital do pedido com
  o certificado A1** — a parte onde escrever do zero custa caro, porque o erro
  volta como "recusado" sem dizer por quê. Ela **não** cobre CT-e: esse pedido
  é montado à mão, reusando o transporte dela. ~~Três variáveis novas no
  Render: `ANALISESPS_CERT_A1_BASE64`, `ANALISESPS_CERT_A1_SENHA` e
  `ANALISESPS_CNPJS`.~~ **Substituídas no mesmo dia** pelo cofre de
  certificados (decisão seguinte). ⚠️ **O A1 vence em um ano** e a busca para
  no dia seguinte — o motivo fica gravado no ponteiro, que é o que a tela
  mostra.

- **2026-09-12 — Credencial sensível entra pela TELA e fica cifrada no banco;
  a chave mora no ambiente.** Dependência nova: `cryptography` (já era
  dependência indireta de várias, agora é declarada). Motivo do dono: o
  certificado digital A1 **vence todo ano**, e em variável de ambiente cada
  troca é mexer no Render e reiniciar o serviço — além de uma variável por
  empresa. Agora ele sobe pela tela de Configurações do Análise de SPs e fica
  na tabela `analisesps.certificados`, com **arquivo e senha cifrados**
  (Fernet, chave derivada de `ANALISESPS_CHAVE_COFRE`). **Regras que ficam,
  para qualquer credencial guardada assim:** (1) a chave que cifra vive FORA
  do banco, senão cifrar não protege de nada; (2) **sem a chave, recusa-se a
  guardar** — nunca "em texto puro por enquanto"; (3) **não existe rota que
  devolva** o segredo, só uso interno; (4) o que identifica a credencial
  (titular, validade) é **lido de dentro do arquivo**, não digitado; (5)
  remover apaga a linha, não marca um campo. ⚠️ **Trocar
  `ANALISESPS_CHAVE_COFRE` torna ilegível o que já foi guardado** — não há
  rotação implementada; seria preciso subir os certificados de novo. E a lista
  de CNPJs vigiados pela busca da Receita **saiu de variável**: é quem tem
  certificado válido guardado, para duas listas não divergirem.

- **2026-09-12 — "CUSTO DA OBRA" tem definição fechada: despesa DIRETA de DRE,
  nas visões COMPROMETIDO e EXECUTADO.** Palavras do dono: *"o custo
  normalmente está associado só às despesas de DRE, nada de fluxo. E é o custo
  executado e o custo comprometido"*. Comprometido = a obrigação já existe,
  tendo o dinheiro saído ou não; executado = o dinheiro já saiu. Conta de
  FLUXO (transferência, aporte, principal de empréstimo) **não é custo** — é
  dinheiro mudando de lugar. Rascunho, cancelado, estornado e devolvido não
  comprometem nada. Rateio da administração não vira custo de obra
  (decisão de 11/09). **As duas visões aparecem sempre juntas**, com a
  diferença numa terceira coluna. Isto destravou o grupo de Obras do
  assistente, que estava parado esperando a palavra. **Regra que fica: a
  resposta mostra as duas leituras legítimas lado a lado em vez de escolher
  uma em silêncio.**

- **2026-09-12 — Teto de IA é POR PESSOA, fica no cadastro dela, e BARRA.**
  Migração 064. US$ 5,00 de padrão para quem entra novo, editável um a um, e
  **vazio = sem limite**. A diferença para o teto global é o ponto: o global
  avisa os administradores e deixa passar (termômetro); este recusa a chamada.
  *"Teto que só avisa vira aviso que chega depois da fatura"*, e o pedido do
  dono foi "não ter surpresa". **Conta do sistema (robô, relatório agendado,
  agente) nunca é barrada** — não é curiosidade de ninguém, e travar rotina
  sem explicação é pior que o custo. **Regra que fica: limite que protege
  dinheiro recusa; limite que só informa é relatório, não limite.**

- **2026-09-12 — Padrão de valor NÃO vai no modelo quando "vazio" é uma
  escolha.** Com `default=` no `mapped_column`, o SQLAlchemy omite a coluna do
  INSERT quando ela está nula — e aí apagar o campo para dizer "sem limite"
  gravava o padrão do mesmo jeito, desfazendo a escolha da pessoa em silêncio.
  Achado por teste em 12/09/2026. O padrão foi para o lugar que CRIA o
  registro, onde está escrito e se lê. **Regra que fica: se o vazio quer dizer
  alguma coisa, o modelo não pode ter padrão.**

- **2026-09-12 — Trava de custo fica FORA do `try`.** As rotas do ERP terminam
  em `except Exception`; uma recusa por teto levantada lá dentro viraria
  "falha do sistema" com código de erro, em vez de "seu limite acabou". Há
  varredura estrutural cobrando as duas coisas: toda rota que gasta IA confere
  o teto, e a conferência fica fora do `try`. **Regra que fica: recusa
  ESPERADA não passa por tratamento de falha inesperada.**

- **2026-09-12 — Pedido com várias tarefas é FILA, não cardápio.** O dono
  cobrou isto em DOIS chats no mesmo dia, e nenhuma das duas vezes foi a
  primeira: *"eu passo uma demanda, aí só depois de um bom tempo eu volto pro
  Claude pra olhar. Aí quando eu olho, você fez uma e estavam pendentes as
  outras duas, sem razão."* / *"Se eu já estou dando três tarefas, por que tu
  não executa as três?"* **Regra que fica** (detalhada no `CLAUDE.md`, que toda
  sessão nova lê): tarefas independentes num pedido só são executadas todas,
  uma atrás da outra, sem devolver a conversa no meio. Ordem é escolha de quem
  executa, não pergunta. Dúvida de detalhe vira padrão sensato escrito na
  resposta; dúvida de verdade trava SÓ a tarefa dela, e as outras seguem. Só
  três coisas param a fila: publicar, algo sem desfazer que ele não autorizou,
  e uma dúvida que trava tudo o que sobrou. **A causa, escrita para não se
  repetir:** parar e relatar parece cuidado e é o contrário — seguir errado
  numa tarefa independente custa uma tarefa refeita; parar no meio custa horas
  paradas do dono, garantidas.

- **2026-09-12 — Botão que muda de estado tem de dizer o estado EM PALAVRAS.**
  O microfone do assistente só trocava o ícone e ficava vermelho; o dono, no
  celular, viu "um x" e não soube se estava gravando. Agora há tarja com
  relógio correndo, o que fazer para parar, e o lembrete de que escrever
  continua valendo. **Regra que fica: ícone sozinho não é aviso** — quem usa
  não decora símbolo, e botão que não diz o que faz vira botão que ninguém
  aperta duas vezes. Vale para qualquer estado que dure mais que um piscar:
  gravando, enviando, calculando.

- **2026-09-12 — Soma de dinheiro arredonda LINHA A LINHA, nunca no fim.** A
  medição por item somava sem arredondar e arredondava o total; cada linha era
  gravada arredondada. Com preço de três casas, o total da medição divergia da
  soma das próprias linhas em centavos — e esse total consome saldo de
  contrato, retém garantia e vira título a pagar. **Regra que fica: o número
  que a pessoa consegue conferir na calculadora é o que manda; o sistema soma
  do mesmo jeito que mostra.** Vale para rateio, parcela, medição e item de
  pedido. E preço nunca passa por `float` no caminho do dinheiro — o `float`
  é da tela.

- **2026-09-12 — O padrão do ERP é RECORTAR POR OBRA.** Dito pelo dono com
  todas as letras: *"o ideal é sempre limitar as informações a quem está
  associado a cada obra"*. Deixou de ser regra do financeiro e virou regra do
  sistema. Consequências já aplicadas: a lista de colaboradores (que mostrava
  CPF, chave Pix e diária de TODA a empresa a quem responde por uma obra) e a
  agenda inteira, listagem e ações. **Ao criar tela nova, a pergunta não é "dá
  para recortar?" — é "por que não estou recortando?".** A exceção precisa de
  motivo escrito, como o das notas fiscais recebidas (recortar por obra
  esconderia justamente a nota que ninguém ligou a nada, que é a que importa).

- **2026-09-12 — Na tela de notas recebidas, quem CRUZA vê a nota solta; os
  demais veem só as já associadas.** Decisão do dono. A nota que não casa com
  nada ou é compra que ninguém lançou, ou é nota emitida contra a empresa sem
  autorização — quem não pode cruzar não pode fazer nada com ela, e para essa
  pessoa seria só ruído. **A trava é a AÇÃO (`cruzar_notas`), não o cargo**,
  de propósito: hoje ela é do financeiro por cargo, mas o ERP permite marcá-la
  numa pessoa (migração 032), e é o caso do comprador — é ele quem sabe de que
  pedido cada nota é. Amarrar ao cargo faria a regra mentir no dia em que a
  caixinha fosse marcada. Sobre o que resta, vale o recorte por obra, pelos
  dois caminhos que a nota tem até uma obra: pela linha da prestação
  (nota → item → título → rateio) e pelo pedido de compra
  (nota → pedido → item do suprimento → obra). **Regra que fica: quando uma
  tela tem "o que precisa de ação" e "o que é só consulta", quem age vê as
  duas e quem consulta vê a segunda.**

- **2026-09-12 — `pode()` depende de quem carregou o usuário; fora de rota,
  use `pode_com_banco()`.** As marcações de permissão por pessoa vinham de um
  atributo preenchido só pelo `_usuario_logado` das rotas. Em qualquer outro
  caminho — relatório agendado, robô, teste — a pessoa perdia CALADA a ação
  que tinha sido marcada para ela, e passava a ver menos do que devia. Falha
  fechada, e por isso mesmo invisível. A nova função busca a marcação no banco
  quando ela não veio junto; a decisão continua só em `decidir()`, para não
  haver duas respostas possíveis à mesma pergunta.

- **2026-09-12 — Número de bolinha usa o MESMO recorte da tela que ele
  resume.** A contagem da agenda na tela de início não passava pelo recorte.
  Bolinha dizendo "12 avisos" e tela mostrando 3 é defeito que ninguém reporta
  e todo mundo desconfia — e desconfiança de número é mais cara que número
  errado, porque contamina os que estão certos.

- **2026-09-12 — O perfil PARCEIRO: de FORA da empresa, preso a obra, só
  olha.** Migração 063. Enxerga o financeiro, a equipe, os suprimentos, o
  arquivo e a agenda das obras designadas a ele, e nada do resto. Três
  decisões do dono estão no código: **todo o custo da obra** (ele escolheu a
  leitura larga sabendo que o parceiro passa a ver por quanto a BWS compra);
  **dados de pessoal seguem os demais perfis**, sem regra especial; e **só
  olha** — há teste percorrendo a tabela de permissões e recusando qualquer
  ação de escrita para ele. **A trava que importa: sem obra designada, não vê
  NADA** — escrito em voz alta, e não como efeito colateral de lista vazia,
  porque os outros perfis presos a obra caem em "o que eu mesmo lancei", e o
  parceiro não lança nada. **Regra que fica: perfil de gente de FORA nega por
  escrito, não por acidente.**

- **2026-09-12 — Teste não calcula data no topo do arquivo.** Seis testes
  falharam sem nada ter mudado: a rodada com banco dura sete minutos, começou
  num dia e terminou no outro, e o `HOJE = date.today()` do topo do módulo
  (calculado na importação) passou a discordar do ERP, que pergunta as horas
  na hora de executar. Agora existe `hoje()` no `conftest`, lido no momento do
  uso, e uma varredura estrutural recusando o cálculo no topo. **Importa
  porque rodada vermelha sem causa real ensina a equipe a ignorar rodada
  vermelha** — e aí a vermelha de verdade passa batida.

- **2026-09-11 — Falha inesperada NUNCA devolve o texto da exceção para a
  tela.** Toda rota do ERP devolvia `str(e)` numa falha não prevista — e o
  dono viu o resultado: perguntou uma coisa ao assistente e recebeu a lista de
  colunas de uma tabela do banco. Agora existe `recado_de_falha()`
  (`core/comum/formato.py`): fala português, não cita nada de dentro do
  sistema (tabela, coluna, caminho) e carrega um **código curto e estável**
  derivado da própria falha, que casa com a linha do registro do servidor — o
  log continua com a exceção inteira, porque quem precisa do detalhe é quem
  conserta, não quem usa. Há varredura estrutural na suíte proibindo o texto
  cru de voltar. **Regra que fica: mensagem de erro é parte da interface;
  vazar a intimidade do sistema é defeito, não conveniência de depuração.**
  **A exceção, e ela importa: o BANCO ATRASADO.** "Coluna não existe" é a
  única falha em que quem lê a tela resolve sozinho, e ali o recado diz o que
  fazer (Configurações → "Aplicar atualizações do banco") — esconder isso
  recriaria o impasse de 02/09/2026. A troca das 148 rotas quebrou o teste que
  já protegia esse caso, e o teste estava certo.

- **2026-09-11 — Falha de escopo tem UMA forma só, e por isso se acha por
  varredura.** A parte 2 da varredura adversarial não leu módulo por módulo:
  listou toda rota com NÚMERO no endereço (64), cruzou com quem tem a ação por
  cargo, e ficou com as que alcançam perfil preso a obra ou a autoria (8).
  Cinco já conferiam por dentro; duas não — e uma delas APAGAVA documento sem
  conferir nada. **Regra que fica: rota que recebe número é suspeita até provar
  que pergunta de quem é o número, e isso se confere por varredura, não por
  leitura.** Vale repetir a varredura quando entrar área nova.

- **2026-09-11 — O recorte por obra tem DUAS escritas, e um teste que as
  obriga a concordar.** A varredura adversarial do financeiro achou que os
  relatórios (`core/relatorios.py`) somavam a empresa inteira para quem
  enxerga uma obra só: eles agregam com SQL escrito à mão — de propósito,
  porque carregar milhares de títulos na memória não cabe nos 2 GB da
  instância — e por isso nunca passaram pelo `aplicar_escopo`, que só monta
  consulta do SQLAlchemy. **Escrever a regra de novo garantiria divergência
  com o tempo**, então ela ganhou uma segunda forma (`condicao_escopo_sql`)
  colada à primeira, no mesmo módulo, e um teste com banco de verdade percorre
  perfil por perfil conferindo que as duas devolvem exatamente os mesmos
  títulos. **Quem mudar o escopo e esquecer uma das duas, o teste acusa.**
  Consulta agregada nova segue a mesma regra: pega o pedaço de WHERE dali,
  nunca escreve o recorte à mão.

- **2026-09-11 — "Pago" é soma de pagamento, não situação do título.** O
  relatório dizia pago/em aberto olhando `status = 'PAGO'`, e título de duas
  parcelas com uma paga aparecia com o valor INTEIRO em aberto. Agora a conta
  soma os pagamentos de verdade e distribui na proporção do rateio. **A regra
  que fica: situação é rótulo, dinheiro é soma — número de relatório sai da
  soma.**

- **2026-09-11 — Dinheiro tem trava em dois lugares: no código e no banco.**
  Migração 062. Nada impedia dois pagamentos na mesma parcela: a conferência
  existia em Python, mas lê antes de gravar, e dois cliques simultâneos
  passavam os dois. Agora há trava de linha (`FOR UPDATE`) na baixa E restrição
  única no banco. **Cinto e suspensório de propósito**, porque dinheiro pago
  duas vezes não tem desfazer bonito e porque um caminho novo sempre pode
  esquecer a trava. A migração 061, separada de propósito, removeu as
  restrições antigas de `conciliacoes`, que desmentiam a promessa escrita da
  migração 031 ("desfeita, a linha volta a ficar livre") e faziam o banco
  recusar o que o sistema oferecia como possível. **São dois arquivos porque a
  062 é a única que pode falhar por causa do dado que já existe** (parcela
  paga duas vezes no passado) — e um problema de dado não pode impedir a
  correção da conciliação de entrar. **Regra que fica: migração que depende do
  dado antigo vai sozinha no arquivo, e recusa com mensagem em português em
  vez de erro de restrição.**

- **2026-09-11 — A identidade da linha do extrato inclui a ORDEM da repetição
  quando o banco não manda FITID.** Dois PIX iguais, no mesmo dia, para o
  mesmo favorecido viravam UMA linha só: o segundo era descartado como
  "duplicado" e o extrato divergia do banco em silêncio — justamente o caso
  que a conciliação por atribuição ótima existe para resolver. Com FITID, ele
  continua mandando a verdade. Sem FITID, a 1ª e a 2ª ocorrência idênticas
  recebem identidades diferentes, o que mantém a reimportação idempotente
  (mesmo período → mesmas linhas). **Regra que fica: "parece repetido" não é
  "é repetido" — descartar dado do banco em silêncio é pior que importar
  demais.**

- **2026-09-11 — Uma regra sensível existe num lugar só; cópia morta se
  apaga.** Havia duas implementações de "conciliar" no código: a viva, em
  `pagamentos/conciliacao.py`, e uma antiga em `pagamentos/service.py` que
  nenhuma tela chamava — e que **já divergia** (não conferia se o extrato era
  da mesma conta bancária do pagamento). Código morto que faz a mesma coisa de
  um jeito diferente não é inofensivo: é a versão errada esperando ser ligada
  num botão. Foi apagada. **A regra que fica: ao encontrar duas escritas para
  a mesma coisa, uma das duas some — não se "mantém as duas em dia".**

- **2026-09-11 — Listagem não é trava.** A tela de conciliação só oferecia
  candidatos da mesma conta bancária, mas a função que GRAVA aceitava
  qualquer par com o valor batendo — a linha do Bradesco podia comprovar
  pagamento saído do Itaú. Vale para o ERP inteiro: **a regra mora em quem
  escreve, não em quem lista**; o que a tela mostra é conveniência, não
  autorização. Mesmo motivo pelo qual a rota de baixa passou a conferir o
  escopo da parcela, e não só a alçada de "pagar".

- **2026-09-11 — Relatório agendado roda com a permissão de QUEM RECEBE.**
  Migração 060 (`perguntas_agendadas`): a pergunta que o dono aprovou vira
  relatório que chega sozinho, pendurado no relógio que já existe (a rotina
  diária do agente — um segundo relógio seria outra coisa para quebrar).
  **A regra de arquitetura:** a resposta é calculada com o usuário
  DESTINATÁRIO, nunca com quem criou; e agendar para outra pessoa exige
  `gerir_usuarios`. Sem isso o agendamento vira um furo no escopo por obra.
  Guarda-se a CONSULTA (chave + filtros), não a frase — reinterpretar o texto
  a cada rodada faria o critério mudar sozinho. O agendado **só lê**: há
  varredura recusando lançar, aprovar, pagar ou emitir de dentro dele.

- **2026-09-11 — O assistente passa a ler os DOCUMENTOS, e o escopo do acervo
  vira função única.** Migração 059: coluna `busca` em `documentos`, gerada
  pelo próprio banco (`GENERATED ALWAYS`) com o dicionário de português, mais
  índice GIN. A busca do assistente e a listagem da tela do Arquivo passam
  pelo MESMO `arquivo/service.aplicar_escopo` (faixa de sigilo + obra
  designada) — decisão do dono: *"quem vê o quê tem que estar associado às
  suas permissões"*. A pergunta exige `ver_arquivo`, não `ver_erp`.
  **Escolha do índice:** busca por palavra do Postgres, e não índice por
  significado (vetor) — *"começar do simples, depois a gente decide se parte
  pro caro"*. O limite (não acha sinônimo) está escrito na resposta.
  **Regra que fica:** resposta vinda de documento traz SEMPRE o trecho; a
  frase da IA lê só os trechos achados e é acréscimo, nunca a resposta.

- **2026-09-11 — Coluna gerada pelo banco NÃO entra no modelo.** A `busca` é
  `GENERATED ALWAYS`; mapeá-la no SQLAlchemy fazia todo INSERT tentar escrever
  nela, e o Postgres recusa — o arquivamento inteiro morria junto. Quem precisa
  dela cita a coluna direto na consulta (`literal_column`).

- **2026-09-11 — O assistente é uma PORTA a mais, nunca um caminho novo.**
  Ele saiu da aba do Financeiro e virou botão no canto de toda tela
  (`erp_base.html`), como se faz lá fora — o padrão se chama *ambient
  copilot*. A regra de arquitetura: ele fala com as MESMAS rotas de resposta,
  que carregam a permissão e o escopo por obra de cada grupo. **Uma rota só,
  respondendo tudo, teria de conferir permissão por dentro — e a ação
  declarada nela mentiria.** Há varredura recusando endereço novo dentro do
  bloco dele. Tudo o que ele declara começa com `ia` e vive numa função
  fechada: a base é carregada junto com as 20 telas, e nome repetido ou apaga
  a função da tela em silêncio, ou mata a tela com erro de sintaxe.

- **2026-09-11 — Formato de arquivo se descobre olhando o CONTEÚDO.** O áudio
  gravado no iPhone (MP4) ia com nome `.webm`, e o serviço de transcrição, que
  decide pelo nome, recusava como "corrompido". A correção que fica é conferir
  a assinatura dos primeiros bytes: nome vem do navegador e navegador varia; o
  conteúdo não mente. **Vale para todo arquivo que chega de fora.**

- **2026-09-11 — Deste contêiner NÃO se enxerga a produção.** Eu afirmei, aqui
  e ao dono, que a `OPENAI_API_KEY` não estava configurada em produção. O que
  eu tinha verificado era outra coisa: que **ela não existe neste contêiner de
  desenvolvimento**. Não há chave nenhuma nem `DATABASE_URL` de produção aqui —
  é assim de propósito. **Ausência local não é prova de ausência no Render.**
  Quando a pergunta for "isto está ligado em produção?", pergunte ao dono ou
  olhe uma tela que leia o ambiente de lá (hoje: Configurações › Saúde do
  sistema › "O que está ligado"); nunca conclua do que falta aqui. O mesmo vale
  para qualquer afirmação sobre o estado do mundo lá fora — quanto tem no
  banco, o que já foi aplicado, quem está cadastrado.

- **2026-09-11 — Credencial com o nome trocado não dá erro, e por isso o ERP
  passou a MOSTRAR o nome que procura.** Configurações › Saúde do sistema ganhou
  o quadro "O que está ligado": o que está configurado, **sob qual nome exato**,
  e — quando falta — se o ambiente tem alguma variável de nome parecido (o caso
  de "está lá, com outro nome"), que vira aviso no topo. O valor nunca aparece;
  só os quatro últimos caracteres, e só em KEY/TOKEN/SECRET. **Ao criar
  integração nova, acrescente a variável em `saude.INTEGRACOES`** — há
  varredura exigindo que todo nome listado seja lido por algum código, e a
  regra do repositório continua sendo UM nome por credencial (nada de aceitar
  apelidos, que é como se perde o controle de qual está valendo).

- **2026-09-11 — O ERP instalável no celular, e o cache que NÃO pode existir.**
  O ERP passou a poder ser instalado como ícone no celular (manifesto +
  service worker em `/erp/`, servidos por rotas públicas porque o navegador os
  busca antes do login). **A decisão que importa não é essa, é a de não
  guardar dado no aparelho:** o caminho normal de um service worker é cachear
  as respostas, e num ERP isso faria a pessoa ver o "a pagar" de ontem sem
  nada avisando. Só a folha de estilo e os ícones entram no cache; sem
  internet, a tela diz que está sem internet. `tests/test_pwa.py` recusa
  qualquer outro endereço no cache. **Aplicativo nativo foi descartado**: duas
  bases de código e duas lojas para mostrar as telas que já existem.

- **2026-09-11 — IA que se cobra por MINUTO não cabe na conta de tokens.**
  A transcrição de áudio (pergunta falada) é cobrada por tempo, não por
  token. `ia_custo` ganhou `PRECOS_POR_MINUTO` e `custo_de_audio`, e
  `registrar` passou a aceitar um `custo_usd` já calculado. Sem isso a
  pergunta falada apareceria custando ZERO no painel de consumo, e o teto
  mensal deixaria de valer justamente na função nova. **Serviço de IA novo
  que não cobre por token precisa entrar por aqui** — não basta chamá-lo.

- **2026-09-11 — Onde a IA pode responder, e onde não pode.** Regra que passa
  a valer para o assistente inteiro: a IA responde quando **quem perguntou tem
  como conferir a resposta na fonte**. Documento anexado, sim (o papel está na
  mão dele, e a tela avisa em amarelo que aquilo foi LIDO e não calculado).
  Total somado sobre o banco, não — ninguém recalcula dez mil lançamentos de
  olho, e um número errado com cara de certo é pior que resposta nenhuma.

- **2026-09-11 — Escolher o registro e ver os números dele são duas
  permissões diferentes.** Segunda brecha da mesma família, no **painel de
  Obras**: quem enxerga "só o que eu lancei" via valor de contrato, gasto,
  recebido e margem de todas as obras da empresa. A correção das Locações —
  fechar a lista — **não servia aqui**: a mesma rota alimenta cinco telas, e em
  quatro delas ela é a lista de onde se ESCOLHE a obra (arquivar documento,
  marcar compromisso, filtrar contrato e nota). Fechá-la deixaria o lançador
  sem conseguir arquivar nada. O que ficou: **identificação aberta, números em
  branco** — em branco e não zero, porque zero seria o sistema afirmando que a
  obra não gastou nada; pelo mesmo motivo os totalizadores mostram traço.
  **Ao dar escopo a uma tela de lista, pergunte as duas coisas separadamente:**
  quem pode escolher este registro, e quem pode ver os números dele.

- **2026-09-11 — Escopo de registro que NÃO TEM AUTOR.** `obras_do_usuario`
  devolve `None` com dois significados diferentes: "enxerga tudo" e "filtra por
  autoria, não por obra". Em título isso é seguro, porque ele tem
  `solicitante_id` e o filtro de autoria entra depois. Em **contrato de
  locação, que não tem autor nenhum**, o `None` virava "sem filtro" e vazava a
  base inteira para quem só deveria ver o que lançou — e o painel por obra, que
  nem recebia usuário, mostrava o aluguel de todas as obras a qualquer
  operador. Ambas as brechas foram fechadas em `core/auth/permissoes.py`, com
  regra de nome próprio: `obras_de_registro_sem_autor`. **Ao escrever escopo
  para entidade nova, a pergunta é: esta tabela tem autor?** Se não tem, é essa
  função que se usa — nunca `obras_do_usuario`.

- **2026-09-10 — Funcionalidade nova passa a trazer as perguntas que ela
  responde.** Regra acrescentada ao `CLAUDE.md`, a pedido do dono, por causa do
  assistente de IA que o ERP vai ganhar: pergunta prevista é respondida por
  código escrito e testado, e pergunta imprevista cai numa consulta inventada
  pela IA, que acerta quase sempre e erra EM SILÊNCIO no resto. Como o dono não
  tem como conferir a consulta, cada pergunta antecipada é um erro que deixa de
  acontecer. O catálogo vive em `app/apps/erp/PERGUNTAS.md`, e a parte mais
  importante dele não são as perguntas: é a lista das PALAVRAS ambíguas ("a
  pagar", "este mês", "custo da obra") que precisam de uma definição só, senão
  dois relatórios sobre a mesma coisa discordam e ninguém sabe qual está certo.

- **2026-09-10 — Devolução e estorno deixaram de ser receita e viraram CUSTO
  NEGATIVO.** Devolução de material, estorno de despesa e reembolso de custas
  estavam no grupo 1 do plano financeiro do ERP. O efeito era o pior possível
  para quem lê o relatório: a obra aparecia com receita a mais e o custo
  intacto, e a margem saía errada dos dois lados. Foram para o grupo 3 como
  contas REDUTORAS — a migração 058 acrescentou a coluna `categorias.redutora`,
  e `core/relatorios.py` soma essas contas com sinal negativo. **O lançamento
  original nunca é estornado:** as duas linhas continuam visíveis no analítico,
  e é só o total que fecha certo. Isto muda o significado de todo relatório do
  ERP e por isso está aqui, não só no histórico da área. Junto veio a decisão
  de que o **grupo 8 (aquisição de bens) passa a ser RESULTADO**: um bem
  comprado para uma obra em parceria precisa aparecer no custo dela, senão não
  há como cobrar a parte do parceiro. A depreciação fica com a contabilidade
  externa, no balanço.

- **2026-09-10 — Instalar o plano padrão não apaga conta com movimento.** O
  botão "Instalar plano padrão BWS" ganhou uma rotina de aposentadoria, e ela
  desativa APENAS a conta que nunca foi usada, apontando a sucessora. Conta com
  lançamento continua ativa e sai num relatório para o dono remanejar pela
  tela, que leva o histórico junto. A regra existe porque a alternativa —
  desativar tudo que saiu do plano — esconderia lançamento do relatório sem
  ninguém ter pedido, e o ERP não tem como saber o que a produção já lançou:
  o ambiente de desenvolvimento não tem (nem deve ter) `DATABASE_URL` de
  produção.

- **2026-09-10 — Os importadores de planilha passaram a ler Excel (.xlsx).**
  `core/importadores/planilhas.ler_tabela` reconhece o formato pelo CONTEÚDO
  (assinatura "PK"), não pela extensão, e vale a primeira aba. O passo do
  "salvar como CSV" era o que ninguém lembrava de fazer, e quando fazia
  estragava acento e separador. **Sem dependência nova:** `openpyxl` já estava
  no `requirements.txt` por causa do relatório do painel em Excel.

- **2026-09-10 — A suíte roda com a fila de trabalho em segundo plano
  DESLIGADA.** O ERP ganhou uma fila para o que não cabe no tempo de um clique
  (migração 055): importar cards, recalcular a agenda, emitir nota. Ela tem
  uma linha de trabalho de fundo que anda sozinha. Nos testes essa linha
  atravessaria tudo, mexendo no banco por FORA da transação que cada teste
  desfaz no fim — e o resultado seria falha intermitente, do tipo que se culpa
  o acaso. Por isso `tests/conftest.py` define `ERP_TAREFAS=0` antes de
  qualquer import do ERP. A fila continua sendo provada: os testes enfileiram e
  mandam executar na hora (`tarefas.executar_agora`). **Em produção a variável
  não existe, e o padrão é LIGADO** — se um dia alguém a definir como `0` no
  Render, os trabalhos entram na fila e não andam; a tela de Configurações ›
  Trabalhos avisa isso em letras grandes.

- **2026-09-10 — O ERP passou a reusar o emissor de NFS-e do `emissaonf`.**
  A emissão automática (migração 056) importa `el_nfse_nacional` e a tabela
  `municipios_ibge` daquele módulo, em vez de recriar os dois. É reuso, não
  acoplamento novo: os dois vivem no mesmo serviço e o padrão nacional é um só.
  O cuidado que ficou: os imports são LOCAIS, dentro das funções, para que um
  defeito no `emissaonf` não derrube o ERP no boot — e com ele os catorze
  blueprints. O que o ERP NÃO reusa é o jeito de carregar o certificado: lá ele
  é lido de um ARQUIVO em disco; aqui vem cifrado do banco e é aberto em
  memória (`core/cadastros/certificado.chave_e_certificado_pem`).

- **2026-09-07 — Duas varreduras que valem para o repositório inteiro.**
  Cinco telas já chegaram à produção mortas, e sempre em silêncio: um nome de
  variável errado, um `import` faltando, um endereço de API que não existe.
  Nada disso aparece na suíte, porque ela não roda aquela linha, e nada
  aparece na tela, porque a chamada morre dentro de um `try`. Foram criadas
  duas varreduras baratas, sem dependência nova (`symtable` e o próprio
  casador de rotas do Flask): `tests/test_nomes_indefinidos.py` lê todo o
  código Python de `app/` e recusa nome que o Python não vá encontrar;
  `tests/test_telas_chamam_rota_que_existe.py` lê cada endereço que cada tela
  pede e confere contra as rotas registradas. As duas foram provadas contra os
  defeitos reais que as motivaram. Elas cobrem os módulos de TODAS as áreas,
  não só o ERP — quem mexer em painel, análise de SPs ou baixabradesco também
  passa por elas.

- **2026-09-04 — Permissão fina por pessoa, sem refazer a matriz de perfis.**
  O dono pediu que cada pessoa tenha uma função principal e, além dela,
  permissões marcadas uma a uma no cadastro. Duas saídas eram possíveis:
  substituir o perfil global por uma matriz área × nível, ou manter o perfil e
  acrescentar exceções. Escolhida a segunda (migração 032, tabela
  `usuario_permissoes`), porque a primeira exigiria refazer a proteção das 125
  rotas antes de o dono ter homologado a que acabou de ser endurecida — e o
  ganho prático que ele descreveu ("deixar outra pessoa autorizando enquanto o
  diretor está de férias") já sai da segunda. Detalhes em §3.9. A dívida está
  escrita: um dia as áreas viram estrutura, não exceção.
- **2026-09-05 — Suprimentos construído, das fases 1 a 5.** Migrações 033 a
  037: cadastros (unidades, condições de pagamento como regra, fornecedor com
  região/porte/cotador, solicitação de cadastro de insumo), solicitação com
  obra por item e 15 situações, mapa de cotação com banco de preços, pedido
  com autorização e previsão de pagamento, e recebimento com pendência como
  saldo do item. O que NÃO entrou, e por quê: o disparo da cotação por e-mail
  (o monorepo não tem envio de e-mail, e a conta é decisão do dono) e a
  conversão da previsão em título (passa pelas regras fiscais do ERP e não
  deve ser contornada por dentro do suprimento). Detalhes e pendências em
  `app/apps/erp/SUPRIMENTOS.md`.
- **2026-09-05 — A ação declarada decide sozinha quem entra.** Uma tela nova
  declarava uma ação e conferia outra por dentro; a homologação com banco
  acusou. Regra registrada no CLAUDE.md: quando duas ações precisam abrir a
  mesma tela, cria-se ação própria com a implicação em `ACOES_IMPLICADAS`.
- **2026-09-04 — Suprimentos: especificação antes de código.** As seis
  planilhas em uso foram lidas e confrontadas com o ditado do dono; o resultado
  está em `app/apps/erp/SUPRIMENTOS.md`, com as decisões dele e o plano em
  cinco fases. O `tests/conftest.py` ganhou o dublê das exceções de permissão
  (`permissoes_por_usuario`) — mudança que atravessa áreas.

- **2026-07-10 — WhatsApp: Z-API → Evolution API (self-hosted).** Escolhida a
  Evolution API (open source, multi-instância, envia mídia) em vez do WAHA
  (grátis limita a 1 número e sem mídia). Estratégia de transição: blueprint
  `whatsapp_gateway` que espelha o dialeto HTTP do Z-API, então no make.com
  troca-se **só o domínio base** da URL. Evolution roda como 2º Web Service no
  Render (Starter, ~US$7/mês) + Postgres externo grátis (Neon/Supabase).
  Detalhes completos no doc `whatsapp_gateway.md`. Sem novas dependências
  (usa `requests`). Código testado localmente (smoke test 17/17); pendente
  deploy da Evolution + criação das instâncias.
- **2026-07-13/14 — Incidente OOM e correções (instância 2 GB).**
  **Sintoma:** instância morria com "Ran out of memory (used over 2GB)" — em
  13/07 a cada ~4 minutos sob carga; após primeira leva de correções, caiu pra
  ~1 falha/dia (pico pontual).
  **Causas identificadas:**
  1. glibc criava arenas demais (container enxerga cores do host) → RSS
     inflado com memória "liberada mas não devolvida".
  2. Worker gunicorn nunca reciclava (sem `--max-requests`) + 8 threads
     dividindo os 2 GB.
  3. `pdf_processor`: downloads inteiros em RAM (`r.content`), documentos
     fitz nunca fechados (`doc.close()` ausente), pixmaps retidos.
  4. `baixabradesco` (o pico residual): (a) range A:AK da SPsBD (~52k linhas,
     ~150-250 MB) baixado **2x por request** pelos dois loaders; (b) pior:
     `execute_spsbd_updates` fazia `get_all_values()` da planilha INTEIRA só
     pra achar 1 linha pelo ID — e rodava em **thread por comprovante**, então
     um lote de N comprovantes disparava N downloads simultâneos da planilha
     (perfil exato do pico de OOM); (c) download de comprovante por URL sem
     teto.
  **Correções aplicadas:**
  1. Envvars `MALLOC_ARENA_MAX=2` + `MALLOC_TRIM_THRESHOLD_=100000` (Render).
  2. Start Command/Procfile: `--threads 8→4`, adicionado
     `--max-requests 150 --max-requests-jitter 40`. (Descoberto que o Start
     Command das Settings sobrescreve o Procfile — ver §2.)
  3. `pdf_processor/__init__.py`: helper `_baixar_para_bio` (streaming +
     timeout 60s + teto 50 MB), `doc.close()` em try/finally, pixmap solto
     após uso, `del`+`gc.collect()` ao fim, flag `incluir_texto`.
  4. `baixabradesco/sheets.py`: nova `load_spsbd_values()` (fetch único de
     A:AK compartilhado pelos loaders); `execute_spsbd_updates` reescrito com
     `batch_get` só das colunas de filtro + `batch_update` único (mesma
     semântica: 1ª linha com match exato, `USER_ENTERED`).
     `baixabradesco/core.py`: fetch compartilhado + `del` após uso; download
     de comprovante em streaming com teto 50 MB (`MAX_ATTACHMENT_BYTES`).
  **Efeito observado:** config (itens 1-2) reduziu de ~15 OOM/hora pra 1/dia.
  Itens 3-4 atacam o pico residual. Se AINDA ocorrer OOM após isso, próximos
  suspeitos: `processarnovasp` (não auditado), `validasp` (não auditado), ou
  subir instância pra 4 GB.
- **2026-09-10 — Métricas do Render lidas pela primeira vez, e o Start Command
  conferido.** Origem: a caça à lentidão do Análise de SPs. Três achados que
  valem para o monorepo inteiro, não só para aquela área:
  1. **O Start Command das Settings é idêntico ao `Procfile`** (o dono mostrou
     o campo). A suspeita de 8 threads em produção era infundada — são 4,
     como no arquivo. Ver §2.
  2. **Memória em 48 h: 15% a 45% dos 2 GB**, sem encostar no limite, e CPU
     quase sempre abaixo de 5%. As causas de verdade do OOM de julho foram
     atacadas na origem (itens 3-4 do incidente abaixo), e o efeito aparece
     aqui: a folga é grande. Com isso, o `--max-requests 150` — que, com
     `--workers 1`, faz TODA requisição esperar a partida do serviço a cada
     ~150 acessos (1,7 s só para importar os 18 módulos, medido) — passa a
     custar mais do que protege. **Não foi mexido**: é decisão do dono, e o
     caminho seguro é subir o valor e vigiar a memória, não remover a rede.
  3. **O gargalo do Análise de SPs não é a instância web.** Com CPU perto de
     zero e memória sobrando, o tempo é ESPERA — e o suspeito é o banco:
     `SELECT count(*)` sobre 59 mil SPs levou **1.463 ms** em produção
     (medido pelo dono na tela de rede do navegador) contra 5 ms num Postgres
     local. A contagem foi tirada de todas as telas
     (`analisesps/HISTORICO.md`, 22ª leva), mas as outras varreduras
     continuam — e o item seguinte diz por que elas doem.
- **2026-09-10 — O BANCO `erp-db` É O GARGALO, e o motivo é o plano dele.**
  O dono mostrou as métricas do serviço de banco. Os limites do plano
  atual são:

  | | Limite | Uso observado |
  |---|---|---|
  | CPU | **0,1 CPU** (um décimo de um núcleo) | picos de 0,06 a 0,08 — **60% a 80% do limite** |
  | Memória | **0,25 GB** | 100 a 230 MB — **encostando no teto** |
  | Disco | 1 GB | ~430 MB |

  **Os três números juntos explicam a lentidão inteira, sem sobrar nada:**

  - Há **430 MB de dados** para uma memória de **250 MB**. Os dados NÃO cabem
    na memória do banco, e o Postgres ainda precisa de parte dela para
    conexões e ordenações. Ou seja: toda varredura da tabela de SPs vai ao
    **disco**, sempre — não há cache que a segure.
  - E vai ao disco com **um décimo de um núcleo**. Para comparar: a mesma
    contagem custa 5 ms numa máquina de 4 núcleos a 2,8 GHz com o dado quente
    na memória. 1.463 ms em produção é exatamente a ordem de grandeza que se
    espera de "ler do disco com 0,1 CPU".
  - Os picos de CPU chegando a 80% do limite significam que o banco está sendo
    **estrangulado** (throttled) nos momentos de uso: as consultas entram em
    fila.

  **A consequência atravessa as áreas:** este banco serve o **ERP**, o
  **Análise de SPs** e o **painel**. Nenhuma otimização de consulta compensa um
  décimo de núcleo com os dados fora da memória — dá para diminuir o número de
  varreduras (e foi feito), não para torná-las rápidas.

  **A recomendação, e a decisão é do dono:** subir o plano do banco é o que tem
  maior efeito por real gasto neste sistema hoje — mais do que qualquer
  mudança de código pendente. Um plano com ~1 GB de memória faria os 430 MB
  caberem inteiros, e mais CPU tira a fila.

  **A ordem importa, e foi combinada com o dono em 10/09:** publicar a
  correção das gravações inúteis (item abaixo) → faxina no banco num horário
  sem ninguém usando (ela TRANCA as tabelas, e com 0,1 CPU demora) → medir o
  tamanho de verdade → só então escolher o plano. Parte dos 430 MB é lixo
  gerado pelo próprio defeito corrigido; dimensionar o plano pela sujeira é
  pagar por ela todo mês.

  **O DISCO é uma pressão separada da memória, e vem do ERP:** a migração 010
  do ERP guarda os anexos DENTRO do banco (`anexos.conteudo`, BYTEA) —
  comprovante, nota, contrato, ART, seguro. Com 1 GB de limite e 430 MB já
  ocupados, o ERP em uso de verdade encheria isso em poucos meses.
  **DECIDIDO pelo dono em 10/09/2026: os anexos do ERP vão para o Google
  Drive**, e não para o banco. Quem for implementar isso no ERP precisa saber
  que a coluna `conteudo` existe e é o caminho atual.

  **Não verificado:** os números vieram da tela do Render, lida por mim numa
  imagem. Não há acesso ao banco de produção a partir dos testes (§ regra),
  então o tamanho de cada tabela lá dentro não foi conferido.
- **2026-09-10 — 14,3 MILHÕES de gravações inúteis, achadas na aba de
  consultas do banco.** A lista de "quem mais chama" mostrou
  `INSERT INTO analisesps.sp_fiscal` com **14.328.805 chamadas** e 34 min 30 s
  de processador — vinte e uma vezes mais que a gravação das próprias SPs, e
  para uma tabela de uns 15 a 20 mil registros.

  **Causa:** a etapa que traz as planilhas de apoio regravava TODAS as linhas
  a cada passagem (`ON CONFLICT DO UPDATE` sem condição), e essa etapa roda em
  toda sincronização — disparada de 5 em 5 minutos por quem estiver com a tela
  aberta.

  **A lição que vale para o monorepo inteiro, e não só para esta área:**
  no Postgres, **regravar uma linha com o mesmo valor não é de graça** — deixa
  a versão antiga como lixo, que engorda a tabela até ela não caber mais na
  memória do banco. Num banco com 0,25 GB e 0,1 CPU (item acima), isso é a
  diferença entre rápido e inutilizável, e o sintoma se alimenta da causa.
  **Todo `ON CONFLICT DO UPDATE` que roda em laço deve ter
  `WHERE <tabela>.col IS DISTINCT FROM EXCLUDED.col`.** Os outros módulos que
  gravam em laço (`painel`, com `rateio`, `titulos`, `fato` e `movimentos` na
  lista das mais chamadas) **não foram auditados** — é o próximo lugar a
  olhar, e é área de outro chat.

  **Corrigido no Análise de SPs** (`analisesps/HISTORICO.md`, 22ª leva): a
  condição nas duas gravações de apoio, e a releitura das planilhas de apoio
  passa a ser de hora em hora no disparo automático — o botão continua
  imediato.
- **2026-08-30 — Nasce o ERP como blueprint do monorepo** (`0976b8f`, primeiro
  de 50 commits até 2026-09-01). Decisões que vieram junto:
  1. **Hospedar dentro do serviço `aplicacoes`**, não em serviço novo — sem
     custo adicional. A contrapartida é dividir os 2 GB com os outros 13
     blueprints, o que explica o pool pequeno e a regra das migrações abaixo.
  2. **Interface HTML própria servida pelo Flask; Streamlit abandonado.** A
     linguagem visual é a dos painéis: topo com abas, filtros laterais, KPIs,
     tabela densa em cartão, detalhe que expande como card.
  3. **Banco relacional próprio (Postgres no Render).** É o primeiro módulo do
     monorepo com banco — daí a §3.8 e a reescrita da §6.3.
  4. **Sistema novo, sem herdar vícios do Omie**: cadastro de fornecedor
     próprio por consulta de CNPJ e plano de contas novo. Nada é importado.
- **2026-08-30 — Migrações por botão, nunca no start do gunicorn.** Uma migração
  que falhasse no boot derrubaria `baixabradesco`, `emissaonf`, `telegram` e o
  gateway junto com o ERP. Então o ADMIN aplica pela tela de Configurações, uma
  transação por arquivo, com a tabela `_migracoes` controlando o que já rodou.
  Pelo mesmo motivo a engine é preguiçosa: sem `DATABASE_URL` o ERP falha
  sozinho e o resto do monorepo sobe normal. **Mesma família de decisão do
  Start Command (§2): nada que seja específico de um módulo pode ter o poder de
  derrubar o processo inteiro.**
- **2026-09-01 — Autorização do ERP invertida para o padrão NEGAR.** Uma
  auditoria das 125 rotas achou 94 sem verificação alguma: qualquer pessoa com
  login baixava qualquer anexo (comprovantes bancários inclusive, por ids
  sequenciais), via chave Pix e código de barras de qualquer parcela, cancelava
  títulos em lote, mexia no plano de contas e entrava na lista de avisos de
  título alheio — passando a receber o comprovante por Telegram.
  **Causa raiz:** `permissoes.exigir()` existia e era bem escrito, mas a
  autorização era *opt-in* por rota, e a maioria não tinha optado. A correção
  não foi tapar 94 buracos: foi inverter o default, para que o esquecimento
  feche em vez de abrir. Detalhe em §3.9.
  **Decisão de negócio que guiou:** cada perfil só vê o que compete à sua
  função, e o detalhe de um registro respeita exatamente o mesmo escopo que a
  listagem — sem exceções de leitura entre obras.
- **2026-09-02 — ERP fora do ar por banco atrasado: a guarda de permissão
  passou a ler o perfil por SQL direto.** A migração 029 acrescentou uma
  coluna ao modelo `Usuario`; o código subiu para o Render antes de alguém
  apertar "Aplicar atualizações do banco". A guarda (`before_request`)
  carregava o `Usuario` pelo ORM em TODA rota, o SELECT pedia a coluna
  inexistente e estourava em "Internal Server Error" — inclusive na tela de
  Configurações, onde fica o botão. O `_perfil_bruto` já existia para o
  caminho de manutenção, mas a guarda do bloco 0 não o usava. **Regra que
  fica:** nada que rode antes de toda rota pode depender do ORM; e erro de
  "coluna não existe" agora vira tela de "banco desatualizado" (503) com a
  instrução, em vez de página branca. Teste estrutural segura os dois.
- **2026-09-02 — Banco de teste descartável no GitHub Actions.** O dono
  pediu para cobrir com banco real o que o dublê não alcança. Avaliação:
  Postgres/Docker no PC exigem instalação e alguém lembrar de rodar; um
  segundo banco no Render custa e fica a um erro da produção. GitHub Actions
  sobe o banco sozinho a cada push, de graça, e é o único caminho que também
  funciona para as sessões do Claude (que não têm Docker). A trava de URL
  (§3.11) foi a primeira coisa escrita.
- **2026-09-02 — O registro de consumo de IA nunca funcionou; corrigido.** O
  commit `fd7e306` criou a tabela, o painel e a tabela de preços — mas a
  função que grava (`_registrar_consumo`) nunca foi escrita: a sugestão de
  conta por IA a importava, a importação falhava dentro de um `except
  Exception`, e o resultado era descartar uma resposta que já tinha custado
  dinheiro. E o painel escrevia num `div` que não existia no HTML. Correção:
  registro no ponto único do leitor (§3.10), operação declarada por contexto,
  cartão na tela, teto mensal com aviso. Lição: funcionalidade "entregue" que
  ninguém abriu na tela não foi entregue — o roteiro de homologação vale para
  isso também.
- **2026-09-02 — Alcance do operador virou configuração, não regra de cargo.**
  A pergunta em aberto era se o administrativo de obra devia ver a obra inteira
  ou só o que ele mesmo lançou. **Resposta do dono: depende da pessoa** — o
  administrativo de uma obra grande precisa da obra inteira, o de outra não. Em
  vez de escolher um dos dois para todo mundo, o alcance virou campo do cadastro
  (§3.9). **A decisão que importa é o default:** quem já está cadastrado fica no
  mais restritivo, e ampliar exige alguém escolher, operador por operador. Uma
  migração que ampliasse alcance sozinha seria um vazamento silencioso.
- **2026-09-02 — Senha do banco trocada no Render e usuário antigo apagado.** O
  `.gitignore` estava com marcadores de conflito de merge commitados dentro
  dele; foi reescrito. A varredura do histórico não achou senha de banco em
  lugar nenhum, mas achou um token da prefeitura colado no código
  (`emissaonf/consultar_status.py`, commit `fa985ab`) — o código passou a ler de
  `EL_NFSE_TOKEN`, e o token continua no histórico até ser trocado na origem.
- **2026-09-01 — Navegação por MÓDULOS** (`9ee893d`). O ERP deixou de ser "um
  financeiro com apêndices": Financeiro, Obras, Pessoal e Administração viraram
  áreas próprias, cada uma com suas telas, e a barra mostra só a do módulo
  corrente. Obras deixou de ser um cadastro e virou área (`43e85e1`).
- **2026-09-03 — `openpyxl` entra no `requirements.txt`** (ramo
  `painel-dre-fiel`). O painel voltou a exportar `.xlsx` em vez de CSV: o
  relatório completo tem oito assuntos, e em CSV isso vira oito arquivos
  soltos. A decisão anterior — "não acrescentar dependência sem combinar" —
  foi revista pelo dono, que pediu Excel. `openpyxl` escreve célula a célula,
  **sem `pandas`**, então não recria o problema de memória da §9 (o painel
  antigo estourava 179 MB só para abrir uma tela). Como mexe no
  `requirements.txt`, atinge os 18 blueprints: publicar reinicia o serviço
  inteiro, e vale a pergunta de sempre sobre carga do painel ou sincronização
  do Análise de SPs em andamento.

- **2026-09-04 — O `baixabradesco` vira a quarta área com chat próprio, e ganha
  memória escrita.** Até aqui a aplicação que dá baixa nos comprovantes
  bancários era a única em produção sem `README.md` nem `HISTORICO.md`: tudo o
  que se sabia dela vivia em resumos de chat, fora do repositório. Passou a ter
  os dois, e entrou na tabela do `CLAUDE.md` (por isso o registro aqui — o
  `CLAUDE.md` atravessa as áreas). O `§5.9` continua sendo o mapa de endpoints;
  o `README.md` da pasta é o detalhe.
- **2026-09-04 — Comprovante que o banco NÃO efetivou passava como pagamento
  feito.** O leitor barrava apenas a frase exata "Operação Não Realizada". Um
  comprovante real de 16/06/2026 dizia **"Transação Não Realizada"** (saldo
  insuficiente, pendente de aprovação) e era lido como boleto normal: valor,
  data, conta de débito e código de barras completos — tudo o que o casador
  precisa para achar a SP de verdade, baixar o título no Omie e marcar a SP
  como paga. Um pagamento que nunca saiu do banco viraria baixa.
  **Correção:** a recusa passou a ser uma lista de frases (`FRASES_RECUSA` em
  `baixabradesco/parser_bradesco.py`), comparada contra o texto já normalizado,
  cobrindo "operação/transação/pagamento não realizada/efetivada/efetuada",
  "não foi efetuada", "pendente de aprovação", "aguardando aprovação" e
  "cancelada". A checagem passou a rodar **antes** de qualquer extração, então
  um comprovante recusado não entrega nem valor nem código de barras. O leitor
  do Sicredi ganhou a mesma trava. E o que era ignorado em silêncio agora
  aparece no resumo da resposta (`recusados_nao_efetivados`), para o Make e para
  quem investiga. Coberto por `tests/test_baixabradesco_recusa.py`, com o
  comprovante real anonimizado como exemplo — inclusive o teste ao contrário,
  que garante que o rodapé "Cancelamentos, Reclamações" de todo comprovante
  Bradesco não barre um pagamento bom.

- **2026-09-04 — A trava contra baixa em duplicidade estava solta, e o Sicredi
  saiu de cena.** A impressão digital de cada página de comprovante era gravada
  na aba `LogBaixaBradesco` e **nunca conferida**: a função existia, era
  importada pelo `core.py` e não era chamada. Quem segurava pagamento repetido
  era o Omie respondendo "título já pago" — proteção de terceiro. Agora a lista
  é lida **uma vez por lote** (`load_fingerprints_processados`) e conferida em
  memória, antes de procurar a SP; a página processada entra na lista do próprio
  lote, cobrindo o PDF repetido dentro do mesmo pedido; o que foi barrado
  aparece no retorno em `duplicados_ja_baixados`. **A leitura única é
  obrigatória**: uma consulta por página recriaria o padrão que derrubou a
  instância em julho de 2026 (§9, item 4b) — há teste segurando isso. Limite
  aceito: a impressão digital inclui o nome do arquivo, então o mesmo PDF
  reenviado com outro nome conta como novo; mudar invalidaria o registro
  histórico. **Na mesma conversa o dono decidiu que a empresa não usa mais o
  Sicredi**: o `parser_sicredi.py` continua no repositório sem ligação com o
  fluxo, e ligar o desvio exige cobrir com teste antes.

---

## 10. Pendências conhecidas

- `app.py` na raiz é legado do pdf-processor antigo. As rotas dele (`/compilar`,
  `/pdf2texto`) parecem duplicadas com `app/apps/pdf_processor/`. Decidir se
  remove um.
- Field `last_row` em `sync.py:105` referencia método `getLastRow()` (camelCase
  típico de Apps Script, não gspread). Provavelmente é dead code, conferir.
- IDs das 4 outras Análises de Pagamentos não registrados aqui.
- ~~**WhatsApp/Evolution**~~ — encerrado em 05/10/2026: a Evolution nunca foi
  instalada e o gateway foi removido. O Z-API é o provedor. Pendência que
  sobrou (em `mensageria/HISTORICO.md`): unificar os envios próprios de Z-API
  de `validasp`, `baixabradesco`, `emissaonf` e `chatbot` no `notificador`.
- **`processarnovasp`:** módulo existe em produção mas não está documentado nem
  foi auditado pra memória. Documentar/auditar na próxima vez que mexer.
- **`validasp`:** não auditado pra memória.
- **Pós-OOM (validar em produção):** na primeira baixa real do `baixabradesco`
  após deploy de 2026-07-14, conferir na SPsBD que O/V/X/AG/AK foram gravados
  (único caminho de ESCRITA alterado). Observar logs por mensagens de teto:
  `❌ Ignorado (excede ...)` (pdf_processor) e `Comprovante excede o limite`
  (baixabradesco) — se aparecerem pra arquivos legítimos, subir os 50 MB.
- **`requirements.txt`:** 4 libs de PDF (PyMuPDF, PyPDF2, pdfplumber, pypdf) —
  consolidar um dia (pdf_processor usa só fitz+PyPDF2). Não mexer sem mapear
  quem usa o quê nos outros módulos.
- O doc `main.py` deste Project está desatualizado em relação à produção.
  A árvore do §2 foi conferida contra o `app/main.py` real em 2026-09-01 e hoje
  são **14 blueprints** registrados; `sync_logs`, `emissaonf`, `telegram` e
  `erp` faltavam aqui.
- **`sync_logs`:** registrado em produção, mas sem seção própria no §5.
  Documentar na próxima vez que mexer. (O `telegram` saiu desta lista em
  05/10/2026 — está em `mensageria/README.md`.)
- **`emissaonf`:** continua sem seção própria no §5, mas a dívida maior está
  paga — ele ganhou `README.md` e `HISTORICO.md` em 21/09/2026, e a lista de
  rotas está no README da área. A ligação com o ERP já existe desde 10/09/2026
  (ver §9).

### 10.1 ERP

O backlog detalhado é o `app/apps/erp/ROTEIRO.md` — 19 itens abertos, com o
porquê de cada um. Não duplicar a lista aqui; o que vale registrar neste
documento é o que atravessa o monorepo:

- **Módulos ainda não iniciados:** Suprimentos (pedido de compra, three-way
  match, cadastro de insumos) e Agenda do ERP (calendário de obrigações, que é
  pré-requisito do alerta de reajuste de obra).
- **Migração do `spsbd`:** geração BeeVale, as checagens de auditoria que ainda
  não vieram e adaptar o robô Bradesco para dar baixa pelo core do ERP em vez
  da planilha. ⚠️ A pasta `app/apps/spsbd_app/` existe na máquina local, é a
  origem desse trabalho e **não está versionada** — não é blueprint registrado
  e não vai para produção.
- **Integração com o `emissaonf`:** emitir a nota fiscal a partir da medição do
  ERP. É o primeiro ponto em que os dois mundos da §6.3 se encostam.
- **Cruzamento estilo tela do Bradesco:** conferir conta e credor do Pix contra
  o que foi lançado.
- **Open Finance / API bancária:** extrato e DDA automáticos (marcado como
  futuro no ROTEIRO).
- ⚠️ **Chave de sessão com fallback fixo.** `app/main.py` resolve
  `app.secret_key` como `ERP_SECRET_KEY` → `SECRET_KEY` → o literal
  `"bws-erp-dev"`. Se as duas envvars faltarem no Render, o login do ERP passa a
  assinar sessão com uma string conhecida e versionada. Confirmar que
  `ERP_SECRET_KEY` está setada em produção — e, quando for mexer, considerar
  falhar na subida em vez de cair no literal.
- **Aviso de pagamento pela metade:** o Telegram está pronto
  (`core/notificacoes.py`, para quem lançou e para os interessados, idempotente
  por pessoa), o WhatsApp não. O caminho já existe — `app/apps/notificador.py`
  expõe `notificar()`, que cobre os dois canais, enquanto o ERP chama só
  `enviar_telegram`.
