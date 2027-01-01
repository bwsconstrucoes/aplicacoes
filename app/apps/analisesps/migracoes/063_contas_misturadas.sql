-- 063 — CONTAS MISTURADAS, ETAPA 1: a regra roda SÓ EM LEITURA (01/01/2027).
--
-- O dono: SP com obras de contas de pagamento diferentes faz uma conta pagar despesa
-- de outra; "fica uma coisa atrelada à outra (…) tudo rastreável". Antes de barrar,
-- avisar e gerar ressarcimento, a regra única (`processarnovasp/contas_misturadas.py`)
-- observa as SPs novas e guarda aqui o que TERIA acontecido.
--
-- Guardado no Postgres porque a SPsBD PERDE as obras do Rateio Múltiplo (a coluna H
-- vira "CONS").

-- Por SP e obra: a conta da obra, o valor e o percentual (fecha no centavo).
CREATE TABLE IF NOT EXISTS analisesps.sp_contas (
    sp_id          TEXT NOT NULL,
    obra           TEXT NOT NULL,
    conta          TEXT NOT NULL DEFAULT '',        -- '' = obra sem conta cadastrada
    valor          NUMERIC(14,2) NOT NULL DEFAULT 0,
    percentual     NUMERIC(7,2) NOT NULL DEFAULT 0,
    calculado_em   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sp_id, obra)
);

-- Uma linha por SP observada: o veredito da regra, para a tela "o que teria sido
-- barrado". `resumo` guarda a resposta inteira (contas, obras, motivo).
CREATE TABLE IF NOT EXISTS analisesps.sp_mistura_observada (
    sp_id               TEXT PRIMARY KEY,
    observada_em        TIMESTAMPTZ NOT NULL DEFAULT now(),
    origem              TEXT NOT NULL DEFAULT '',   -- criacao | atualiza_titulo | agendamento
    procedimento        TEXT NOT NULL DEFAULT '',
    responsavel         TEXT NOT NULL DEFAULT '',
    credor              TEXT NOT NULL DEFAULT '',
    valor_total         NUMERIC(14,2) NOT NULL DEFAULT 0,
    conta_paga          TEXT NOT NULL DEFAULT '',
    regra_conta_paga    TEXT NOT NULL DEFAULT '',
    misturada           BOOLEAN NOT NULL DEFAULT FALSE,
    incerta             BOOLEAN NOT NULL DEFAULT FALSE,
    responsavel_liberado BOOLEAN NOT NULL DEFAULT FALSE,
    barraria            BOOLEAN NOT NULL DEFAULT FALSE,
    motivo              TEXT NOT NULL DEFAULT '',
    resumo              JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS ix_mistura_obs_quando
    ON analisesps.sp_mistura_observada (observada_em DESC);

-- O ressarcimento (Frente C). Criada agora, para a estrutura nascer de uma vez; NADA
-- grava nela nesta etapa. A chave única (origem + conta que sai) é o que impede duplicar.
CREATE TABLE IF NOT EXISTS analisesps.sp_ressarcimento (
    id                  SERIAL PRIMARY KEY,
    sp_origem           TEXT NOT NULL,
    sp_ressarcimento    TEXT NOT NULL DEFAULT '',
    conta_sai           TEXT NOT NULL,              -- a conta da obra (que deve)
    conta_entra         TEXT NOT NULL,              -- a conta que pagou
    valor               NUMERIC(14,2) NOT NULL DEFAULT 0,
    situacao            TEXT NOT NULL DEFAULT 'pendente',
    liberado_por        TEXT NOT NULL DEFAULT '',
    liberado_em         TIMESTAMPTZ,
    motivo              TEXT NOT NULL DEFAULT '',
    criado_em           TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (sp_origem, conta_sai)
);

-- Quem pode lançar SP misturada (o dono, 01/01/2027: três pessoas do financeiro).
-- EDITÁVEL pela tela — não fica fixo no Make nem no código. Compara pelo ID do
-- registro do Pipefy (aba "Colaborador (Cartões)") quando vier; senão, pelo telefone.
CREATE TABLE IF NOT EXISTS analisesps.mistura_liberados (
    id              SERIAL PRIMARY KEY,
    registro_id     TEXT NOT NULL DEFAULT '',
    telefone        TEXT NOT NULL DEFAULT '',
    nome            TEXT NOT NULL DEFAULT '',
    criado_em       TIMESTAMPTZ NOT NULL DEFAULT now()
);
