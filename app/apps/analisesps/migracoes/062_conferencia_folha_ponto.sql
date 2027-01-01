-- ===========================================================================
-- 062 — A CONFERÊNCIA DA FOLHA COM O PONTO (31/12/2026)
--
-- O dono: "um comparador que confirme que todas as faltas, todas as horas foram
-- aplicadas" — a folha analítica que a contabilidade devolve × o que mandamos
-- (o .ps das faltas, o .ps das horas do mês, o relatório da DRE). E, no mesmo
-- dia: "acho melhor em análise sps (…) essa tela fica salva?". Fica: o último
-- resultado de cada folha, para reabrir sem conferir de novo.
--
-- Ligada pela COMPETÊNCIA E PELO TIPO, como a analítica (043): reimportar a
-- sintética não solta a conferência. Conferir de novo SUBSTITUI a anterior.
-- O resultado é um JSON lido sempre inteiro, só para mostrar.
-- ===========================================================================
CREATE TABLE IF NOT EXISTS analisesps.folha_conferencia_ponto (
    id          SERIAL PRIMARY KEY,
    ano         INTEGER      NOT NULL,
    mes         INTEGER      NOT NULL,
    tipo        VARCHAR(20)  NOT NULL,
    feito_por   VARCHAR(120) NOT NULL DEFAULT '',
    feito_em    TIMESTAMP    NOT NULL DEFAULT NOW(),
    resultado   TEXT         NOT NULL DEFAULT '{}'
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_folha_conferencia_ponto_competencia
    ON analisesps.folha_conferencia_ponto (ano, mes, tipo);
