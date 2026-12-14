-- ============================================================================
-- 133 — A DEVOLUÇÃO PELA OBRA LEVA VÁRIOS ARQUIVOS, ESCOLHIDOS PELO DP
-- (30/11/2026, chat do DP)
--
-- O dono, sobre "Mandar para a obra assinar": *"ninguém sabe o que é que vai
-- ser enviado aqui (…) era para aparecer a lista dos arquivos aqui, eu
-- selecionar o que é para mandar, porque de repente pode enviar alguma coisa
-- que não é para mandar."* A contabilidade devolve a rescisão em 4 arquivos;
-- a pendência guardava UM (`documento_enviado_id`) — e o portal nem mostrava
-- esse um para a obra baixar.
--
-- · `documentos_enviados`: os documentos escolhidos, na ordem. O antigo
--   `documento_enviado_id` continua (é o primeiro), para o que já o lê.
-- · `solicitacao_id`: a solicitação de onde a pendência nasceu — o que faz ela
--   aparecer dentro da SDP sem adivinhar pela pessoa e pela data.
-- ============================================================================
ALTER TABLE dp_devolucoes
    ADD COLUMN IF NOT EXISTS documentos_enviados BIGINT[] NOT NULL DEFAULT '{}';
ALTER TABLE dp_devolucoes
    ADD COLUMN IF NOT EXISTS solicitacao_id BIGINT REFERENCES dp_solicitacoes(id);
CREATE INDEX IF NOT EXISTS ix_dp_devolucoes_solicitacao
    ON dp_devolucoes (solicitacao_id) WHERE solicitacao_id IS NOT NULL;

UPDATE dp_devolucoes
   SET documentos_enviados = ARRAY[documento_enviado_id]
 WHERE documento_enviado_id IS NOT NULL AND documentos_enviados = '{}';
