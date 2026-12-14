-- ============================================================================
-- Migração 147 — a PONTE DO WHATSAPP: os números conectados pelo próprio
-- sistema, sem o Z-API
--
-- Pedido do dono em 13/12/2026: "eu gostaria que essa ponte fosse construída e
-- hospedada na própria conta de aplicações (…) prevendo que eu possa adicionar
-- novos números, e inclusive me livrando do Z-API, que é um custo a menos."
--
-- O código mora em app/apps/mensageria/ponte/. O que nasce aqui:
--
--   mensageria.ponte_numeros    um número de WhatsApp conectado pela ponte
--                               (o da empresa, o pessoal do dono, os que vierem).
--                               Cada um tem o seu endereço e a sua senha de uso
--                               (`instancia` e o resumo do `token`), no mesmo
--                               formato do Z-API: quem hoje fala com o Z-API
--                               passa a falar com a ponte trocando o endereço.
--   mensageria.ponte_mensagens  o que chegou e saiu por cada número, guardado
--                               para leitura posterior (por número, dá para
--                               desligar a guarda).
--
--   schema ponte_sessoes        VAZIO de propósito. Quem o preenche é a própria
--                               biblioteca que conversa com o WhatsApp
--                               (as tabelas `whatsmeow_*`: chaves de criptografia,
--                               aparelho pareado, contatos). Ela cuida das
--                               próprias atualizações dessas tabelas, e por isso
--                               ficam num schema só dela, separado do ERP —
--                               é a ÚNICA exceção à regra "toda mudança de schema
--                               é um .sql numerado", e ela fica cercada aqui.
--                               Apagar este schema desconecta todos os números
--                               (cada um precisa ler o QR Code de novo).
-- ============================================================================
CREATE SCHEMA IF NOT EXISTS mensageria;
CREATE SCHEMA IF NOT EXISTS ponte_sessoes;

CREATE TABLE IF NOT EXISTS mensageria.ponte_numeros (
    id                  SERIAL PRIMARY KEY,
    apelido             TEXT NOT NULL UNIQUE,              -- "BWS", "Marcelo pessoal"
    -- Para que serve o número (13/12/2026, pedido do dono: "o número do
    -- financeiro, o número do suprimento…", e um "agente" nos grupos). Texto
    -- livre por enquanto; é por ele que a tela agrupa e filtra.
    area                TEXT NOT NULL DEFAULT '',
    instancia           TEXT NOT NULL UNIQUE,              -- identificador público, vai no endereço
    token_resumo        TEXT NOT NULL,                     -- sha256 do token; o token só é mostrado uma vez
    telefone            TEXT NOT NULL DEFAULT '',          -- preenchido ao conectar
    -- O aparelho pareado ("5585999990000:12@s.whatsapp.net"). É por ele que a
    -- ponte acha, entre as sessões guardadas em ponte_sessoes, a DESTE número
    -- ao religar. Vazio: ainda não foi pareado (ou saiu), precisa de QR Code.
    sessao_jid          TEXT NOT NULL DEFAULT '',
    nome_no_whatsapp    TEXT NOT NULL DEFAULT '',
    ligado              BOOLEAN NOT NULL DEFAULT TRUE,     -- desligado: a ponte não conecta este número
    guardar_mensagens   BOOLEAN NOT NULL DEFAULT TRUE,
    situacao            TEXT NOT NULL DEFAULT 'NOVO'
                        CHECK (situacao IN ('NOVO', 'AGUARDANDO_QR', 'CONECTADO', 'DESCONECTADO',
                                            'SAIU', 'BANIDO', 'ERRO')),
    detalhe             TEXT NOT NULL DEFAULT '',
    -- Para onde a ponte repassa cada mensagem RECEBIDA, no formato do Z-API
    -- (é o que o chatbot do contracheque espera). Vazio: não repassa.
    webhook_recebidas   TEXT NOT NULL DEFAULT '',
    criado_em           TIMESTAMPTZ NOT NULL DEFAULT now(),
    criado_por          TEXT NOT NULL DEFAULT '',
    conectado_em        TIMESTAMPTZ,
    ultima_mensagem_em  TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS mensageria.ponte_mensagens (
    id               BIGSERIAL PRIMARY KEY,
    numero_id        INTEGER NOT NULL REFERENCES mensageria.ponte_numeros (id) ON DELETE CASCADE,
    mensagem_id      TEXT NOT NULL,                        -- o ID que o WhatsApp deu
    conversa         TEXT NOT NULL DEFAULT '',             -- 5585999990000 ou 120363…-group
    eh_grupo         BOOLEAN NOT NULL DEFAULT FALSE,
    remetente        TEXT NOT NULL DEFAULT '',
    remetente_nome   TEXT NOT NULL DEFAULT '',
    de_mim           BOOLEAN NOT NULL DEFAULT FALSE,
    tipo             TEXT NOT NULL DEFAULT 'texto',        -- texto | imagem | documento | audio | video | outro
    texto            TEXT NOT NULL DEFAULT '',
    nome_arquivo     TEXT NOT NULL DEFAULT '',
    momento          TIMESTAMPTZ NOT NULL DEFAULT now(),   -- a hora da mensagem, no WhatsApp
    guardado_em      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (numero_id, mensagem_id)
);
CREATE INDEX IF NOT EXISTS ponte_mensagens_conversa
    ON mensageria.ponte_mensagens (numero_id, conversa, momento DESC);
CREATE INDEX IF NOT EXISTS ponte_mensagens_momento
    ON mensageria.ponte_mensagens (numero_id, momento DESC);
