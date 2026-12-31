-- ============================================================================
-- Migração 156 — observação na linha do extrato
--
-- Pedido do dono, 21/12/2026: "trazer o que há de bom da conciliação do
-- Análise de SPs (…) não consigo fazer gestão em cima do extrato." Lá, cada
-- linha aceita uma anotação ("pendências anotadas"), e a tela filtra e conta
-- as linhas anotadas. É o que transforma "linha sem título" em "linha sem
-- título que alguém já sabe o que é e está esperando o documento".
--
-- Tabela à parte (e não coluna em `extratos`): a observação é de quem opera,
-- não do banco; e a tela funciona sem ela até a migração ser aplicada.
--
-- Não depende de dado nenhum: aplica sempre. Não apaga nada.
-- ============================================================================

CREATE TABLE IF NOT EXISTS extrato_observacoes (
    extrato_id     BIGINT PRIMARY KEY REFERENCES extratos(id) ON DELETE CASCADE,
    texto          TEXT NOT NULL,
    atualizado_por BIGINT REFERENCES usuarios(id),
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);
