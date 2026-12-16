-- ===========================================================================
-- 143 — O RELATÓRIO DO SEGURO DE VIDA, SALVO (10/12/2026, chat de Pessoal e DP)
--
-- O dono: *"gostaria ainda de poder de repente salvar a tela, pq pode ser que
-- eu inicie um trabalho de seleção do que vai pro relatório final e depois
-- precise voltar ou algum dia abrir a competência e entender o que foi
-- informado e gerado na época."*
--
-- Duas situações na mesma tabela:
--   · RASCUNHO — a seleção em andamento (quem estava na lista e quem foi
--     desmarcado). Reaberta, a lista é montada de novo com os dados de hoje.
--   · GERADO   — o que saiu para a seguradora, CONGELADO em `retrato` (os
--     grupos e as pessoas exatamente como foram no arquivo). Reaberto, mostra
--     a época, não o dado de hoje.
-- ===========================================================================
CREATE TABLE IF NOT EXISTS seguro_vida_salvos (
    id           BIGSERIAL PRIMARY KEY,
    competencia  DATE        NOT NULL,
    situacao     TEXT        NOT NULL CHECK (situacao IN ('RASCUNHO', 'GERADO')),
    filtros      TEXT,                         -- os filtros da tela, em português
    ids          JSONB       NOT NULL DEFAULT '[]'::jsonb,   -- quem estava na lista
    tirados      JSONB       NOT NULL DEFAULT '[]'::jsonb,   -- quem foi desmarcado
    retrato      JSONB,                        -- só no GERADO: o que saiu
    formato      TEXT,                         -- xlsx / pdf (GERADO)
    vidas        INTEGER     NOT NULL DEFAULT 0,
    salvo_por    TEXT,
    salvo_em     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_seguro_vida_salvos_comp
    ON seguro_vida_salvos (competencia, salvo_em DESC);
