-- ============================================================================
-- Migração 157 — a lista fixa de pendências da Sincronia OMIE / Pipefy
--
-- Pedido do dono, 21/12/2026: "esses avisos tinham que ficar todos registrados
-- em algum canto pra eu saber que precisam ser tratados, né? Inclusive dos
-- anexos que não deram certo."
--
-- Até aqui cada rodada escrevia os avisos no seu resumo — e a rodada das 6h40
-- nem isso: jogava fora. Quem não abria a rodada certa na hora certa perdia o
-- aviso. Agora cada problema vira UMA linha, pela chave (o mesmo problema na
-- rodada seguinte só soma "vezes"), e fica até ser resolvido:
--   * SOZINHA — a causa sumiu (a tradução foi cadastrada, o arquivo veio);
--   * A_MAO   — alguém olhou e marcou "resolvido" na tela.
--
-- Não depende de dado nenhum: aplica sempre. Não apaga nada. Sem esta tabela
-- a sincronia roda igual, só não guarda a lista.
-- ============================================================================
CREATE TABLE IF NOT EXISTS sincronia_pendencias (
    id              BIGSERIAL PRIMARY KEY,
    tipo            TEXT NOT NULL,          -- PENDENCIA, ARQUIVO, AVISO
    chave           TEXT NOT NULL UNIQUE,
    conta_id        BIGINT REFERENCES sincronia_omie_contas(id) ON DELETE CASCADE,
    titulo_id       BIGINT REFERENCES titulos(id) ON DELETE SET NULL,
    sp              TEXT,
    o_que           TEXT NOT NULL,
    primeira_vez    TIMESTAMPTZ NOT NULL DEFAULT now(),
    ultima_vez      TIMESTAMPTZ NOT NULL DEFAULT now(),
    vezes           INTEGER NOT NULL DEFAULT 1,
    resolvida_em    TIMESTAMPTZ,
    resolvida_como  TEXT,                   -- SOZINHA, A_MAO
    resolvida_por   BIGINT REFERENCES usuarios(id)
);
CREATE INDEX IF NOT EXISTS ix_sincronia_pendencias_abertas
    ON sincronia_pendencias (tipo, ultima_vez DESC) WHERE resolvida_em IS NULL;
