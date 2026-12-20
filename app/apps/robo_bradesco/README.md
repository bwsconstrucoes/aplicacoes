# Robô Bradesco V3 — a área

Criada em 20/12/2026, a pedido do dono: *"o cenário ideal seria eu criar um chat aqui no
Claude Code que especificamente transitasse entre o analisesps e o robô V3, pra tratarmos
tudo relacionado a ele nesse chat específico."*

## O que é

Um serviço Python que roda numa **máquina virtual Windows** e agenda pagamentos no
**Bradesco Net Empresa** (Pix, boleto, convênio, transferência) e baixa extratos OFX,
clicando de verdade no Chrome (PyAutoGUI). Todo pagamento fica **pendente de aprovação**
dos representantes legais no banco.

**Ninguém acessa a VM pela internet.** O único canal é uma pasta do Dropbox:

| Pasta (`Dropbox/MARCELO/MARCELO/Python/BWS/Bradesco_Pgt_VM/`) | Para quê |
|---|---|
| `fila/` | **entrada**: cada `.json` é um pedido |
| `processando/` | o pedido em execução |
| `resultados/` | **saída**: `<nome do pedido>.json` |
| `concluidos/` | o pedido original, depois de executado |
| `estado/status.json` | batimento do serviço (vivo? ocupado? qual SP?) |
| `estado/agendamentos.json` | o registro anti-duplicidade (SP já agendada/verificar não é refeita) |
| `logs/`, `prints/` | log detalhado e prints de erro |
| `legado/` | o robô antigo (V2, Firefox) e backups do V3 |

## ⚠️ ONDE MORA O CÓDIGO

**O código do robô NÃO está neste repositório — está no Dropbox**, na pasta acima. É de
lá que a VM roda, e o serviço **reinicia sozinho** quando um `.py` muda (quando está
livre). Este repositório guarda só a MEMÓRIA da área (este arquivo e o `HISTORICO.md`).

Os documentos do próprio robô, na pasta: `LEIAME.md` (campos, pastas, status) e
`FLUXOGRAMA.html` (o desenho completo, com modelos de JSON).

O lado do SISTEMA que fala com o robô está aqui:
- `app/apps/analisesps/agendar_banco.py` — o botão **Agendar Banco** (Análise de SPs).
- a rota `/analisesps/api/agendar-banco` e o aviso `liberar` no Desagendar (`analisesps/web.py`).
- testes: `tests/test_analisesps_agendar_banco.py`.

## Como um chat desta área trabalha

- **Ler e mudar o robô**: pelo conector do Dropbox (ler com `fetch`; para trocar um
  arquivo que já existe, o conector não sobrescreve: cria-se `<nome>.novo`, move-se o
  original para `legado/<backup>/` e só DEPOIS — esperando a primeira mudança terminar —
  renomeia-se o novo). ⚠️ Em 20/12/2026 as duas mudanças foram mandadas juntas, a
  segunda rodou antes e falhou: os arquivos ficaram ~15 s fora do lugar. Uma de cada vez.
- **Antes de trocar código do robô**: ler `estado/status.json` (o robô não pode estar
  "executando"), conferir que o original não mudou desde a leitura, compilar e ensaiar a
  lógica aqui com planilha/banco dublados. **Nada roda na VM daqui** — o primeiro teste
  real é sempre o primeiro pedido.
- **O que este chat NÃO alcança**: a tela da VM e o Chrome (a extensão Claude in Chrome
  só está no chat do Claude desktop do dono). Ação no navegador fica com ele.
- **Segredos**: `credenciais.json` (Google), `zapi_config.txt` (WhatsApp) e o cofre do
  login do banco (`%LOCALAPPDATA%\RoboBradesco\login.dat`, só na VM) **nunca** se abrem,
  se copiam nem entram no chat.

## Regras que não mudam

- **O mouse e a tela da VM são do robô.** Ninguém (nem a extensão) mexe no Chrome dela
  com o robô executando.
- **"verificar" nunca vira "falha" sozinho**: o robô clicou Confirmar e não viu "Pendente"
  — o pagamento pode existir. Reenviar sem conferir no banco é pagar em dobro.
- **Liberar só depois de excluir no banco.**
- Publicar o lado do sistema (Análise de SPs) segue as regras do `CLAUDE.md`.
