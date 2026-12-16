-- ===========================================================================
-- 141 — A OBRA DO SEGURO DE VIDA, DEFINIDA À MÃO, PARA QUEM NÃO BATE PONTO
-- (09/12/2026, chat de Pessoal e DP)
--
-- O dono: *"a lista do seguro precisa se basear na obra do ponto, e não na do
-- cadastro (…) as pessoas que não baterem ponto precisam ter destaque pra então
-- podermos definir em qual obra elas entram e precisa ainda fazer de uma forma
-- que essa informação fique gravada pro mês seguinte. São pessoas com menos
-- rotatividade. Precisa definir manual, mas precisa acompanhar."*
--
-- Uma linha por pessoa: a obra em que ela entra no seguro quando NÃO bateu
-- ponto no mês. Vale de um mês para o outro até alguém trocar. Quem bateu
-- ponto segue o ponto, e a tela avisa se havia definição à mão.
-- ===========================================================================
CREATE TABLE IF NOT EXISTS seguro_obra_definida (
    colaborador_id BIGINT PRIMARY KEY REFERENCES colaboradores(id) ON DELETE CASCADE,
    obra_id        BIGINT NOT NULL REFERENCES obras(id),
    definido_por   TEXT,
    definido_em    TIMESTAMPTZ NOT NULL DEFAULT now()
);
