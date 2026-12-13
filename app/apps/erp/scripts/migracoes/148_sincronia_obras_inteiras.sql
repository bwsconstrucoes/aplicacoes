-- 148 · Sincronia OMIE: obras que entram INTEIRAS (13/12/2026, chat ERP · Financeiro)
--
-- O dono: "Na sincronização, também precisarei importar dados de determinadas
-- obras, mesmo que de outras contas." A sincronia era só por conta corrente;
-- agora cada sincronia pode trazer também TODOS os títulos de um departamento
-- (obra) do OMIE, de qualquer conta. Uma obra entra inteira por UMA sincronia
-- só (a chave é o departamento), para duas não brigarem pelo mesmo título.
CREATE TABLE IF NOT EXISTS sincronia_omie_obras (
    codigo_dep      TEXT PRIMARY KEY,
    conta_id        BIGINT NOT NULL REFERENCES sincronia_omie_contas(id),
    descricao       TEXT,
    desde           DATE,
    incluida_por    BIGINT REFERENCES usuarios(id),
    incluida_em     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_sincronia_obras_conta ON sincronia_omie_obras (conta_id);
