-- 151 — Preferências de tela por pessoa (16/12/2026)
--
-- O dono quer o ERP com o jeito das telas do Análise de SPs, e lá o filtro e
-- as colunas escolhidas ficam GUARDADOS por pessoa: sai da tela e volta, está
-- como deixou ("eu estava em por nota… era pra voltar pra por nota").
-- Guardado no servidor, e não no navegador, para valer no celular e no PC.

CREATE TABLE IF NOT EXISTS usuario_preferencias (
    usuario_id    BIGINT NOT NULL REFERENCES usuarios(id) ON DELETE CASCADE,
    chave         TEXT   NOT NULL,
    valor         JSONB  NOT NULL DEFAULT '{}'::jsonb,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (usuario_id, chave)
);
