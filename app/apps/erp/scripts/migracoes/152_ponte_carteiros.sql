-- ============================================================================
-- Migração 152 — os CARTEIROS da ponte do WhatsApp (16/12/2026)
--
-- Pedido do dono: um grupo de WhatsApp onde se mandam comprovantes, e um app
-- de Google Apps Script (gestão de obra) que os lê com IA e pede confirmação.
-- "A lógica toda fica no Apps Script; aqui no conector só entra um carteiro."
--
-- Cada linha liga UM grupo de UM número da ponte a UM endereço do Apps Script:
-- o que chega no grupo (comprovante em PDF/imagem, ou texto) é levado ao
-- endereço, e o que o endereço responde é postado de volta no grupo. Sem
-- estado aqui: quem guarda pendência é o Apps Script. O contrato do envio está
-- em app/apps/mensageria/CARTEIRO.md.
--
-- `token` é a senha que o Apps Script confere em cada envio (gerada pela
-- ponte e mostrada na tela). Fica em texto porque a ponte precisa mandá-la;
-- não é senha da ponte — vazada, só permite falar com o Apps Script.
-- ============================================================================
CREATE TABLE IF NOT EXISTS mensageria.ponte_carteiros (
    id               SERIAL PRIMARY KEY,
    numero_id        INTEGER NOT NULL REFERENCES mensageria.ponte_numeros (id) ON DELETE CASCADE,
    grupo            TEXT NOT NULL,                 -- "120363…-group", como a ponte guarda a conversa
    grupo_nome       TEXT NOT NULL DEFAULT '',
    url              TEXT NOT NULL,                 -- https://script.google.com/macros/s/…/exec
    token            TEXT NOT NULL,
    citar            BOOLEAN NOT NULL DEFAULT TRUE, -- responder citando a mensagem original
    ativo            BOOLEAN NOT NULL DEFAULT TRUE,
    criado_em        TIMESTAMPTZ NOT NULL DEFAULT now(),
    criado_por       TEXT NOT NULL DEFAULT '',
    ultimo_envio_em  TIMESTAMPTZ,
    ultimo_resultado TEXT NOT NULL DEFAULT '',      -- "ok, 2 respostas" / "o Apps Script respondeu 500"
    UNIQUE (numero_id, grupo)
);
