-- ============================================================================
-- Migração 135 — ENCAMINHAMENTO DE COMPROVANTES (Mensageria, 02/12/2026)
--
-- O dono: *"para algumas obras específicas, eu gostaria de que toda vida que
-- fosse encaminhado um comprovante (…) esse comprovante também fosse enviado
-- pelo WhatsApp para um determinado grupo. (…) eu pudesse cadastrar obra e um
-- determinado telefone ou colaborador cadastrado."*
--
-- Nasce, no schema `mensageria`:
--
--   comprovante_destinos  QUEM recebe a cópia do comprovante, e DE QUAIS
--                         obras. Três jeitos de ser destinatário:
--                           COLABORADOR  do cadastro, por Telegram ou WhatsApp
--                           PESSOA       de fora: nome e telefone, só WhatsApp
--                           GRUPO        grupo de WhatsApp: nome e o ID do grupo
--   comprovante_copias    a cópia de cada SP para cada destinatário — a trava
--                         que impede mandar duas vezes a mesma cópia quando o
--                         comprovante é processado de novo.
--
-- Só cria tabela; não mexe em nada que existe.
-- ============================================================================
CREATE TABLE IF NOT EXISTS mensageria.comprovante_destinos (
    id              BIGSERIAL PRIMARY KEY,
    tipo            TEXT NOT NULL CHECK (tipo IN ('COLABORADOR', 'PESSOA', 'GRUPO')),
    colaborador_id  INTEGER REFERENCES public.colaboradores(id) ON DELETE CASCADE,
    canal           TEXT NOT NULL CHECK (canal IN ('TELEGRAM', 'WHATSAPP')),
    nome            TEXT NOT NULL DEFAULT '',
    destino         TEXT NOT NULL DEFAULT '',      -- telefone (55+DDD+número) ou ID do grupo
    obras           INTEGER[] NOT NULL DEFAULT '{}',
    ativo           BOOLEAN NOT NULL DEFAULT TRUE,
    criado_por      TEXT NOT NULL DEFAULT '',
    criado_em       TIMESTAMPTZ NOT NULL DEFAULT now(),
    atualizado_por  TEXT NOT NULL DEFAULT '',
    atualizado_em   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (tipo <> 'COLABORADOR' OR colaborador_id IS NOT NULL),
    CHECK (tipo = 'COLABORADOR' OR canal = 'WHATSAPP')
);
CREATE INDEX IF NOT EXISTS comprovante_destinos_obras_idx
    ON mensageria.comprovante_destinos USING gin (obras);

CREATE TABLE IF NOT EXISTS mensageria.comprovante_copias (
    sp          TEXT NOT NULL,
    destino_id  BIGINT NOT NULL REFERENCES mensageria.comprovante_destinos(id) ON DELETE CASCADE,
    status      TEXT NOT NULL DEFAULT '',
    detalhe     TEXT NOT NULL DEFAULT '',
    criado_em   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sp, destino_id)
);
