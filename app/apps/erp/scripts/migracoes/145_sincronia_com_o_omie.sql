-- 145 — A SINCRONIA OMIE → ERP DE UMA CONTA CORRENTE (12/12/2026).
--
-- O dono: "eu quero iniciar com apenas uma conta corrente (…) eu queria que
-- houvesse uma sincronização entre OMIE e o ERP (…) vai manter essa
-- sincronização durante alguns dias, talvez uma semana, 2 semanas, enquanto a
-- gente vai validando tudo (…) do Pipe (…) é basicamente coletar esses anexos
-- e vincular eles ao título."
--
-- O caminho é de MÃO ÚNICA: o OMIE manda, o ERP espelha. A fonte é a cópia do
-- OMIE que o Painel já mantém (schema `painel`, atualizada toda madrugada) —
-- nenhuma chamada nova ao OMIE. Ver `core/titulos/sincronia_omie.py`.
--
-- Só tabelas novas; nenhuma coluna em tabela existente (o código no ar não
-- depende desta migração para nada além da própria sincronia).

-- A conta sincronizada: qual conta do ERP espelha qual conta do OMIE, desde
-- quando, e o saldo de abertura nessa data (o ERP não sabe o saldo do banco).
CREATE TABLE IF NOT EXISTS sincronia_omie_contas (
    id                  BIGSERIAL PRIMARY KEY,
    conta_bancaria_id   BIGINT NOT NULL UNIQUE REFERENCES contas_bancarias(id),
    codigo_omie_cc      BIGINT NOT NULL UNIQUE,
    desde               DATE,
    saldo_inicial       NUMERIC(16,2),
    ativa               BOOLEAN NOT NULL DEFAULT TRUE,
    buscar_anexos       BOOLEAN NOT NULL DEFAULT TRUE,
    criado_por          BIGINT REFERENCES usuarios(id),
    criado_em           TIMESTAMPTZ NOT NULL DEFAULT now(),
    ultima_rodada_em    TIMESTAMPTZ
);

-- A tradução do que o OMIE chama de categoria e de departamento para o que o
-- ERP chama de categoria e de obra. Tabela própria, e não o `codigo_omie` do
-- cadastro: lá o código é único, e duas categorias do OMIE podem cair na mesma
-- do ERP (o plano do ERP é mais enxuto).
CREATE TABLE IF NOT EXISTS sincronia_omie_depara (
    tipo                TEXT NOT NULL CHECK (tipo IN ('CATEGORIA', 'DEPARTAMENTO')),
    codigo_omie         TEXT NOT NULL,
    erp_id              BIGINT NOT NULL,
    definido_por        BIGINT REFERENCES usuarios(id),
    definido_em         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tipo, codigo_omie)
);

-- O que já foi trazido: a chave do OMIE → o registro do ERP. É o que torna a
-- rodada repetível sem duplicar nada. A `assinatura` (resumo do que veio) diz
-- se o registro mudou no OMIE desde a última vez.
CREATE TABLE IF NOT EXISTS sincronia_omie_vinculos (
    tipo                TEXT NOT NULL CHECK (tipo IN ('TITULO', 'BAIXA', 'MOVIMENTO')),
    chave_omie          TEXT NOT NULL,
    erp_id              BIGINT NOT NULL,
    conta_id            BIGINT NOT NULL REFERENCES sincronia_omie_contas(id),
    assinatura          TEXT,
    anexos_buscados_em  TIMESTAMPTZ,
    criado_em           TIMESTAMPTZ NOT NULL DEFAULT now(),
    atualizado_em       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tipo, chave_omie)
);
CREATE INDEX IF NOT EXISTS idx_sincronia_vinculos_erp ON sincronia_omie_vinculos (tipo, erp_id);

-- Cada rodada: quando, quem, o que mudou e o que ficou pendente.
CREATE TABLE IF NOT EXISTS sincronia_omie_rodadas (
    id                  BIGSERIAL PRIMARY KEY,
    conta_id            BIGINT NOT NULL REFERENCES sincronia_omie_contas(id),
    inicio              TIMESTAMPTZ NOT NULL DEFAULT now(),
    fim                 TIMESTAMPTZ,
    ensaio              BOOLEAN NOT NULL DEFAULT FALSE,
    disparo             TEXT NOT NULL DEFAULT 'TELA',
    usuario_id          BIGINT REFERENCES usuarios(id),
    resumo              JSONB NOT NULL DEFAULT '{}'::jsonb,
    erro                TEXT
);
CREATE INDEX IF NOT EXISTS idx_sincronia_rodadas_conta ON sincronia_omie_rodadas (conta_id, inicio DESC);
