-- 146 — Sincronia OMIE: a fila "revisar categoria" (13/12/2026).
--
-- Algumas categorias do OMIE viram MAIS DE UMA conta no ERP ("Serviços de
-- Terceiros", "Despesas com Alimentação", "Ferramentas"…). A Sincronia grava o
-- título na conta PADRÃO e o marca para revisão; quem revisa escolhe a conta
-- certa, e a escolha vale daí em diante (a próxima rodada não a desfaz).
--
-- A marca mora no VÍNCULO da Sincronia, e não no título, de propósito: coluna
-- nova na tabela de títulos derruba o ERP se o código chegar antes do botão.
-- Aqui, só a Sincronia lê, e por SQL direto.

ALTER TABLE sincronia_omie_vinculos
    ADD COLUMN IF NOT EXISTS revisar_categoria      BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS categoria_omie         TEXT,
    ADD COLUMN IF NOT EXISTS categoria_revisada_id  BIGINT REFERENCES categorias(id),
    ADD COLUMN IF NOT EXISTS revisada_por           BIGINT REFERENCES usuarios(id),
    ADD COLUMN IF NOT EXISTS revisada_em            TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_sincronia_vinculos_revisar
    ON sincronia_omie_vinculos (conta_id) WHERE revisar_categoria AND categoria_revisada_id IS NULL;

-- Quem confirmou a tradução e se ela veio de uma SUGESTÃO do ERP.
ALTER TABLE sincronia_omie_depara
    ADD COLUMN IF NOT EXISTS veio_de_sugestao BOOLEAN NOT NULL DEFAULT FALSE;
