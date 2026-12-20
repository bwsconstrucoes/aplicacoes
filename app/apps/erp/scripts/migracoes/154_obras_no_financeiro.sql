-- ============================================================================
-- Migração 154 — as obras que o FINANCEIRO do ERP opera
--
-- Pedido do dono, 20/12/2026: "vou começar a utilização com 5 obras (…) na
-- parte de fazer lançamentos, escolher a obra, a gente poder manusear somente
-- essas 5 obras. As outras obras não estariam disponíveis. Embora tenha a obra
-- cadastrada, mas por enquanto não estaria disponível."
--
-- Tabela à parte, e não coluna em `obras`, de propósito: o modelo `Obra` é
-- carregado em quase toda tela, e coluna nova no modelo derrubaria o ERP no
-- intervalo entre a publicação e o botão "Aplicar atualizações do banco".
--
-- Lista VAZIA = sem restrição (todas as obras liberadas), que é como o ERP
-- funciona hoje. A restrição só passa a valer quando a primeira obra é marcada.
-- Não depende de dado nenhum: aplica sempre. Não apaga nada.
-- ============================================================================
CREATE TABLE IF NOT EXISTS obras_no_financeiro (
    obra_id      BIGINT PRIMARY KEY REFERENCES obras(id) ON DELETE CASCADE,
    liberada_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    liberada_por BIGINT REFERENCES usuarios(id)
);
