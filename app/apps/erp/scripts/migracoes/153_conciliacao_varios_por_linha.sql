-- ============================================================================
-- Migração 153 — uma linha do extrato pode comprovar VÁRIOS lançamentos
--
-- Pedido do dono, 18/12/2026, com dois casos da vida real:
--   · "5 títulos que seriam pagos separados (…) o credor pediu um único
--     pagamento (…) casar um único lançamento do extrato com os 5 títulos,
--     e vai ter um juro (…) distribuir proporcionalmente";
--   · "uma entrada de 1 milhão: 250 mil é uma entrada não contabilizada e 750
--     mil é receita de obra (…) um lançamento do extrato para 2 no sistema".
--
-- O índice da 031 dizia "uma linha do extrato comprova no máximo UM
-- pagamento". Ele sai. O que continua valendo, e é o que importa:
--   · um PAGAMENTO continua em uma linha só (`uq_conciliacao_pagamento_vigente`,
--     da 061) — o mesmo dinheiro não é comprovado duas vezes;
--   · a SOMA do que está ligado a uma linha não passa do valor dela — regra
--     do código (`conciliacao.py`), que trava a CONTA bancária (FOR UPDATE)
--     antes de ligar, para duas pessoas não encherem a mesma linha juntas.
--
-- Não depende de dado nenhum: aplica sempre. Não apaga nada.
-- ============================================================================

DROP INDEX IF EXISTS uq_conciliacao_extrato_vigente;

CREATE INDEX IF NOT EXISTS idx_conciliacao_extrato_vigente
    ON conciliacoes (extrato_id) WHERE desfeita_em IS NULL;

-- ---------------------------------------------------------------------------
-- O SALDO DO BANCO × O SALDO DO ERP (mesmo pedido): o arquivo OFX diz o
-- período que cobre e o saldo que o banco declara no fim dele. Guardar isso é
-- o que permite dizer "o saldo não bate" e "faltou extrato desses dias".
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS extrato_arquivos (
    id                  BIGSERIAL PRIMARY KEY,
    conta_bancaria_id   BIGINT NOT NULL REFERENCES contas_bancarias(id),
    inicio              DATE,
    fim                 DATE,
    saldo_declarado     NUMERIC(16,2),
    saldo_em            DATE,
    transacoes          INTEGER,
    novas               INTEGER,
    importado_em        TIMESTAMPTZ NOT NULL DEFAULT now(),
    importado_por       BIGINT REFERENCES usuarios(id)
);
CREATE INDEX IF NOT EXISTS idx_extrato_arquivos_conta ON extrato_arquivos (conta_bancaria_id, fim);

-- O ponto de partida da comparação: o saldo da conta NO FIM de um dia (o
-- mesmo conceito do Análise de SPs). O que veio até esse dia já está dentro
-- dele; a comparação começa no dia seguinte.
CREATE TABLE IF NOT EXISTS conciliacao_saldo_inicial (
    conta_bancaria_id   BIGINT PRIMARY KEY REFERENCES contas_bancarias(id),
    saldo               NUMERIC(16,2) NOT NULL,
    em                  DATE NOT NULL,
    definido_por        BIGINT REFERENCES usuarios(id),
    definido_em         TIMESTAMPTZ NOT NULL DEFAULT now()
);
