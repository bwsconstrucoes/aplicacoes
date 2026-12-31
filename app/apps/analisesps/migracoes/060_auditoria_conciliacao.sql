-- 060 — AUDITORIA DE CONCILIAÇÃO (22/12/2026).
--
-- O dono: reimportar do zero o histórico de extratos (2021 em diante), buscar o
-- mesmo período no OMIE, casar os dois lados e PROVAR O SALDO mês a mês, conta a
-- conta — e GUARDAR o que foi lido, com a data da leitura, para reler um período
-- só quando ele quiser: *"à medida que eu for sanando as pendências (…) eu esqueça
-- aquele período e não mexo mais nele."*
--
-- ⚠️ TABELAS PRÓPRIAS, de propósito (regra 1 da especificação): nada aqui lê,
-- grava ou altera os lançamentos, as marcações ou os saldos da conciliação do dia
-- a dia. Apagar tudo que começa com `auditoria_` não mexe em nada fora dela. A
-- única ligação é o CADASTRO da conta (`conciliacao_conta`), que diz qual é a
-- conta — nome, números do OFX e código no OMIE.
--
-- Valores em NUMERIC, nunca em ponto flutuante.

-- A conta na auditoria: a pasta do Dropbox, desde quando auditar, e a base do
-- saldo (com ou sem as aplicações automáticas como movimento).
CREATE TABLE IF NOT EXISTS analisesps.auditoria_conta (
    conta_id            INTEGER PRIMARY KEY
                        REFERENCES analisesps.conciliacao_conta(id),
    pasta               TEXT NOT NULL DEFAULT '',
    auditar_desde       DATE,
    -- TRUE: "APLIC.INVEST FACIL"/"RESGATE INVEST FACIL" entram como movimento
    -- da conta corrente (é como o extrato do banco mostra o saldo da conta).
    incluir_aplicacoes  BOOLEAN NOT NULL DEFAULT TRUE,
    ativa               BOOLEAN NOT NULL DEFAULT TRUE,
    atualizado_em       TIMESTAMPTZ NOT NULL DEFAULT now(),
    atualizado_por      TEXT NOT NULL DEFAULT ''
);

-- O saldo do banco conhecido no FIM de um dia — é dele que a corrente de saldos
-- parte. O OFX do Bradesco não traz saldo por dia; a âncora vem de quem sabe.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_ancora (
    id          SERIAL PRIMARY KEY,
    conta_id    INTEGER NOT NULL REFERENCES analisesps.conciliacao_conta(id),
    data        DATE NOT NULL,
    saldo       NUMERIC(16,2) NOT NULL,
    origem      TEXT NOT NULL DEFAULT '',
    quem        TEXT NOT NULL DEFAULT '',
    criada_em   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_aud_ancora ON analisesps.auditoria_ancora (conta_id, data);

-- Cada arquivo visto na pasta. O hash do conteúdo diz se ele já foi lido.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_arquivo (
    id              SERIAL PRIMARY KEY,
    conta_id        INTEGER NOT NULL REFERENCES analisesps.conciliacao_conta(id),
    caminho         TEXT NOT NULL DEFAULT '',
    tamanho         BIGINT NOT NULL DEFAULT 0,
    modificado_em   TIMESTAMPTZ,
    hash            TEXT NOT NULL DEFAULT '',
    formato         TEXT NOT NULL DEFAULT '',
    periodo_ini     DATE,
    periodo_fim     DATE,
    -- O banco declarou um período de verdade (DTSTART < DTEND)? O Bradesco não:
    -- escreve ali o dia do download, e o período sai das datas das linhas.
    periodo_declarado BOOLEAN NOT NULL DEFAULT FALSE,
    -- O dia a que o saldo do arquivo se refere, quando ele vale (DTASOF certo).
    saldo_em        DATE,
    -- lido | recusado | erro | ignorado
    situacao        TEXT NOT NULL DEFAULT 'lido',
    avisos          TEXT NOT NULL DEFAULT '',
    linhas          INTEGER NOT NULL DEFAULT 0,
    saldo_arquivo   NUMERIC(16,2),
    lido_em         TIMESTAMPTZ NOT NULL DEFAULT now(),
    lido_por        TEXT NOT NULL DEFAULT ''
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_aud_arquivo
    ON analisesps.auditoria_arquivo (conta_id, caminho, hash);

-- As linhas de CADA arquivo, como vieram. A consolidação (abaixo) sai daqui.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_banco_bruto (
    id          SERIAL PRIMARY KEY,
    arquivo_id  INTEGER NOT NULL REFERENCES analisesps.auditoria_arquivo(id)
                ON DELETE CASCADE,
    conta_id    INTEGER NOT NULL,
    data        DATE NOT NULL,
    valor       NUMERIC(16,2) NOT NULL,
    documento   TEXT NOT NULL DEFAULT '',
    historico   TEXT NOT NULL DEFAULT '',
    chave       TEXT NOT NULL,
    fitid       TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS ix_aud_bruto ON analisesps.auditoria_banco_bruto (conta_id, data);

-- O extrato do banco CONSOLIDADO: de várias cópias sobrepostas, uma só.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_banco (
    id          SERIAL PRIMARY KEY,
    conta_id    INTEGER NOT NULL,
    data        DATE NOT NULL,
    valor       NUMERIC(16,2) NOT NULL,
    documento   TEXT NOT NULL DEFAULT '',
    historico   TEXT NOT NULL DEFAULT '',
    chave       TEXT NOT NULL,         -- a identidade da linha, com a ordem (#2…)
    arquivo_id  INTEGER
);
CREATE INDEX IF NOT EXISTS ix_aud_banco ON analisesps.auditoria_banco (conta_id, data);

-- Cada leitura do OMIE, com a resposta crua. Toda reanálise usa a guardada.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_omie_leitura (
    id              SERIAL PRIMARY KEY,
    conta_id        INTEGER NOT NULL,
    de              DATE NOT NULL,
    ate             DATE NOT NULL,
    resposta        JSONB,
    lido_em         TIMESTAMPTZ NOT NULL DEFAULT now(),
    lido_por        TEXT NOT NULL DEFAULT '',
    saldo_anterior  NUMERIC(16,2),
    saldo_final     NUMERIC(16,2),
    -- ok | nao_fecha | erro
    situacao        TEXT NOT NULL DEFAULT 'ok',
    avisos          TEXT NOT NULL DEFAULT '',
    linhas          INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ix_aud_leitura ON analisesps.auditoria_omie_leitura (conta_id, de, ate);

CREATE TABLE IF NOT EXISTS analisesps.auditoria_omie (
    id              SERIAL PRIMARY KEY,
    leitura_id      INTEGER NOT NULL REFERENCES analisesps.auditoria_omie_leitura(id)
                    ON DELETE CASCADE,
    conta_id        INTEGER NOT NULL,
    data            DATE NOT NULL,
    valor           NUMERIC(16,2) NOT NULL,     -- como o OMIE mostra (título)
    acrescimo       NUMERIC(16,2) NOT NULL DEFAULT 0,  -- juros + multa − desconto
    detalhe         TEXT NOT NULL DEFAULT '',
    cliente         TEXT NOT NULL DEFAULT '',
    documento       TEXT NOT NULL DEFAULT '',
    categoria       TEXT NOT NULL DEFAULT '',
    situacao        TEXT NOT NULL DEFAULT '',
    saldo           NUMERIC(16,2),
    chave           TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_aud_omie ON analisesps.auditoria_omie (leitura_id);
CREATE INDEX IF NOT EXISTS ix_aud_omie_conta ON analisesps.auditoria_omie (conta_id, data);

-- Casamentos. Os automáticos e as sugestões são refeitos a cada reanálise; o que
-- uma pessoa decidiu (confirmado, manual, rejeitado) fica.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_casamento (
    id          SERIAL PRIMARY KEY,
    conta_id    INTEGER NOT NULL,
    mes         DATE NOT NULL,
    regra       TEXT NOT NULL DEFAULT '',
    -- auto | sugestao | confirmado | manual | rejeitado
    situacao    TEXT NOT NULL DEFAULT 'auto',
    diferenca   NUMERIC(16,2) NOT NULL DEFAULT 0,
    dias        INTEGER NOT NULL DEFAULT 0,
    quem        TEXT NOT NULL DEFAULT '',
    em          TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- a decisão humana ficou sem sentido (uma das linhas sumiu numa releitura)
    orfao       BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS ix_aud_casamento ON analisesps.auditoria_casamento (conta_id, mes);

CREATE TABLE IF NOT EXISTS analisesps.auditoria_casamento_item (
    casamento_id    INTEGER NOT NULL REFERENCES analisesps.auditoria_casamento(id)
                    ON DELETE CASCADE,
    lado            TEXT NOT NULL,         -- banco | omie
    chave           TEXT NOT NULL,
    data            DATE,
    valor           NUMERIC(16,2)
);
CREATE INDEX IF NOT EXISTS ix_aud_cas_item ON analisesps.auditoria_casamento_item (casamento_id);

-- O que sobrou sem par, com a causa provável. A situação é decisão de gente e
-- sobrevive à reanálise (pela chave da linha).
CREATE TABLE IF NOT EXISTS analisesps.auditoria_pendencia (
    id          SERIAL PRIMARY KEY,
    conta_id    INTEGER NOT NULL,
    mes         DATE NOT NULL,
    lado        TEXT NOT NULL,             -- banco (lacuna) | omie (possível erro)
    chave       TEXT NOT NULL,
    data        DATE NOT NULL,
    valor       NUMERIC(16,2) NOT NULL,
    historico   TEXT NOT NULL DEFAULT '',
    causa       TEXT NOT NULL DEFAULT '',
    evidencia   TEXT NOT NULL DEFAULT '',
    gravidade   INTEGER NOT NULL DEFAULT 1,
    -- aberta | a_corrigir | corrigido | justificado
    situacao    TEXT NOT NULL DEFAULT 'aberta',
    responsavel TEXT NOT NULL DEFAULT '',
    observacao  TEXT NOT NULL DEFAULT '',
    quem        TEXT NOT NULL DEFAULT '',
    em          TIMESTAMPTZ,
    ativa       BOOLEAN NOT NULL DEFAULT TRUE   -- FALSE: a linha não sobra mais
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_aud_pendencia
    ON analisesps.auditoria_pendencia (conta_id, lado, chave);

-- O resultado de cada mês de cada conta.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_mes (
    conta_id        INTEGER NOT NULL,
    mes             DATE NOT NULL,
    extrato         TEXT NOT NULL DEFAULT '',   -- completo | parcial | sem_extrato | antes | indisponivel
    dias_descobertos TEXT NOT NULL DEFAULT '',
    saldo_banco     NUMERIC(16,2),
    prova_banco     TEXT NOT NULL DEFAULT '',   -- provado | calculado | nao_fecha | sem_ancora
    prova_detalhe   TEXT NOT NULL DEFAULT '',
    saldo_omie      NUMERIC(16,2),
    omie            TEXT NOT NULL DEFAULT '',   -- ok | nao_fecha | nao_lido
    omie_lido_em    TIMESTAMPTZ,
    mov_banco       NUMERIC(16,2) NOT NULL DEFAULT 0,
    mov_omie        NUMERIC(16,2) NOT NULL DEFAULT 0,
    diferenca       NUMERIC(16,2),
    variacao        NUMERIC(16,2),
    residuo         NUMERIC(16,2),
    casados         INTEGER NOT NULL DEFAULT 0,
    so_banco_qtd    INTEGER NOT NULL DEFAULT 0,
    so_banco_valor  NUMERIC(16,2) NOT NULL DEFAULT 0,
    so_omie_qtd     INTEGER NOT NULL DEFAULT 0,
    so_omie_valor   NUMERIC(16,2) NOT NULL DEFAULT 0,
    valor_dif_qtd   INTEGER NOT NULL DEFAULT 0,
    valor_dif_valor NUMERIC(16,2) NOT NULL DEFAULT 0,
    sugestoes       INTEGER NOT NULL DEFAULT 0,
    situacao        TEXT NOT NULL DEFAULT '',
    mudou_omie      TEXT NOT NULL DEFAULT '',
    calculado_em    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (conta_id, mes)
);

-- O saldo de CADA DIA dos dois lados — o "saldo a saldo" que o dono pediu.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_dia (
    conta_id    INTEGER NOT NULL,
    data        DATE NOT NULL,
    mov_banco   NUMERIC(16,2) NOT NULL DEFAULT 0,
    mov_omie    NUMERIC(16,2) NOT NULL DEFAULT 0,
    saldo_banco NUMERIC(16,2),
    saldo_omie  NUMERIC(16,2),
    qtd_banco   INTEGER NOT NULL DEFAULT 0,
    qtd_omie    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (conta_id, data)
);

-- Mês cujo extrato não há como obter: fica fora da análise, mas visível.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_indisponivel (
    conta_id    INTEGER NOT NULL,
    mes         DATE NOT NULL,
    motivo      TEXT NOT NULL DEFAULT '',
    quem        TEXT NOT NULL DEFAULT '',
    em          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (conta_id, mes)
);

-- A fila de trabalho em segundo plano: uma coisa por vez, com o progresso salvo.
CREATE TABLE IF NOT EXISTS analisesps.auditoria_tarefa (
    id              SERIAL PRIMARY KEY,
    tipo            TEXT NOT NULL,          -- pasta | omie | analise
    conta_id        INTEGER NOT NULL,
    parametros      JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- na_fila | rodando | feita | erro
    situacao        TEXT NOT NULL DEFAULT 'na_fila',
    progresso       TEXT NOT NULL DEFAULT '',
    passos          JSONB NOT NULL DEFAULT '{}'::jsonb,
    tentativas      INTEGER NOT NULL DEFAULT 0,
    erro            TEXT NOT NULL DEFAULT '',
    esperar_ate     TIMESTAMPTZ,
    quem            TEXT NOT NULL DEFAULT '',
    criada_em       TIMESTAMPTZ NOT NULL DEFAULT now(),
    iniciada_em     TIMESTAMPTZ,
    batida_em       TIMESTAMPTZ,
    terminada_em    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_aud_tarefa ON analisesps.auditoria_tarefa (situacao, id);
