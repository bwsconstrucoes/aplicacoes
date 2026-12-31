-- ============================================================================
-- Migração 155 — o que o Pipefy já completou em cada título
--
-- Pedido do dono, 21/12/2026: "essa sincronia [do OMIE] está pobre. Tem que
-- complementar com a sincronia do Pipe (…) busca algum anexo que não tenha
-- vindo ainda, bota o comprovante também se não tiver vindo ainda, ajusta a
-- descrição da despesa se não tiver completa, e outras informações, número de
-- nota e etc, para ficar tudo 100%."
--
-- Uma linha por título lido no Pipefy: quando foi lido, a fase do card, os
-- arquivos que já vieram (para não baixar de novo) e a descrição que o card
-- tem — a sincronia do OMIE regrava a descrição a cada mudança lá, e é por
-- esta coluna que ela não desfaz o que o Pipefy completou.
--
-- Tabela à parte, e não coluna em `titulos`, de propósito: o modelo `Titulo`
-- é carregado em quase toda tela, e coluna nova nele derrubaria o ERP entre a
-- publicação e o botão "Aplicar atualizações do banco". Sem esta tabela o
-- complemento simplesmente não roda; nada mais muda.
--
-- Não depende de dado nenhum: aplica sempre. Não apaga nada.
-- ============================================================================
CREATE TABLE IF NOT EXISTS pipefy_complemento (
    titulo_id         BIGINT PRIMARY KEY REFERENCES titulos(id) ON DELETE CASCADE,
    card              TEXT NOT NULL,
    conferido_em      TIMESTAMPTZ NOT NULL DEFAULT now(),
    vezes             INTEGER NOT NULL DEFAULT 1,
    fase              TEXT,
    tinha_pagamento   BOOLEAN NOT NULL DEFAULT false,
    descricao_pipefy  TEXT,
    arquivos          TEXT[] NOT NULL DEFAULT '{}',
    resultado         JSONB
);

CREATE INDEX IF NOT EXISTS ix_pipefy_complemento_conferido
    ON pipefy_complemento (conferido_em);
