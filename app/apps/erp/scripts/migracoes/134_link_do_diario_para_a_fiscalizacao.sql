-- ============================================================================
-- 134 — O LINK DO DIÁRIO PARA A FISCALIZAÇÃO (01/12/2026)
--
-- ⚑ O PEDIDO, com as palavras do dono:
--
--   *"A gente precisa disponibilizar para fiscalização o acesso ao diário para
--   eles visualizarem o diário e poderem adicionar os comentários da
--   fiscalização (…) de repente a gente gerava um link específico para aquele
--   diário, para aquele período daquela obra (…) aquele link ele teria um
--   prazo de validade."*
--
-- E, decidindo a forma depois de pesar conta de usuário contra link:
--
--   *"Era interessante eu acho que só o link mesmo com prazo. Gerar link do
--   diário com prazo. Acabou. (…) Vamos só com link; mais código, mais coisa,
--   fica muita coisa. Eu quero uma coisa realmente simples. O máximo que ele
--   vai colocar é uma informação da fiscalização (…) expira em, por padrão, 15
--   dias da geração do link."*
--
-- POR QUE LINK E NÃO CONTA: o fiscal é de outro órgão e rotaciona. Conta
-- significa criar, senha esquecida e remover quando ele sai — a BWS viraria o
-- suporte de informática da prefeitura. E conta entra no ERP; o link abre UMA
-- obra, UM período, ler e comentar.
--
-- ⚠️ O QUE O LINK NÃO PROVA, e o dono decidiu assim sabendo: sem código de
-- confirmação, quem abre é quem tem o endereço — e endereço se repassa. A
-- atribuição vem de FORA: o link nasce nominal (`fiscal_nome`), e a observação
-- é gravada com esse nome. Quem gerou, para quem, quando, e de que endereço de
-- internet veio cada acesso ficam registrados aqui.
--
-- O TOKEN NÃO É GUARDADO. Só o resumo SHA-256 dele, como já se faz na
-- assinatura do contrato de empreita: quem tiver o banco não tem os links.
-- ============================================================================
CREATE TABLE IF NOT EXISTS diario_links (
    id             BIGSERIAL PRIMARY KEY,
    obra_id        BIGINT NOT NULL REFERENCES obras(id),
    de             DATE   NOT NULL,
    ate            DATE   NOT NULL,
    -- o resumo do token; o token em si só existe no link que saiu
    token_resumo   TEXT   NOT NULL UNIQUE,
    fiscal_nome    TEXT   NOT NULL,
    fiscal_orgao   TEXT,
    expira_em      TIMESTAMPTZ NOT NULL,
    revogado_em    TIMESTAMPTZ,
    revogado_por   BIGINT REFERENCES usuarios(id),
    criado_por     BIGINT REFERENCES usuarios(id),
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- o rastro do uso: quantas vezes abriu, quando foi a última e de onde
    aberturas      INTEGER NOT NULL DEFAULT 0,
    ultimo_acesso  TIMESTAMPTZ,
    ultimo_ip      TEXT,
    CONSTRAINT ck_diario_links_periodo CHECK (ate >= de)
);

-- A busca que a abertura do link faz, e é a única consulta quente aqui.
CREATE UNIQUE INDEX IF NOT EXISTS ix_diario_links_resumo
    ON diario_links (token_resumo);

-- A lista da obra, na tela do diário: os links vivos primeiro.
CREATE INDEX IF NOT EXISTS ix_diario_links_obra
    ON diario_links (obra_id, criado_em DESC);
