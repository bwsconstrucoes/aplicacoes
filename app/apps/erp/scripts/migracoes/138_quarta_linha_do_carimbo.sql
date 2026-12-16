-- ===========================================================================
-- A QUARTA LINHA DO CARIMBO, OPCIONAL (08/12/2026)
--
-- O dono, depois de ver a empresa e o órgão saindo embaixo do carimbo:
--
--   "Cacete, ainda tá saindo a empresa e o órgão? (…) Presta atenção no que
--    tô dizendo. Preciso repetir como quero o carimbo? Faz uma coisa. Coloca
--    a quarta linha como opcional. Daí caso eu queira, coloco o órgão ou a
--    empresa."
--
-- ⚑ O CARIMBO SÃO TRÊS LINHAS — nome, título, "Conselho - Registro" —, e a
-- empresa e o órgão NÃO entram sozinhos. Eles vinham embaixo porque sempre
-- tinham vindo, e eu os mantive em duas rodadas de conserto achando que
-- "já estava assim" fosse razão.
--
-- ⚑ POR QUE UM CAMPO LIVRE E NÃO UMA CHAVINHA "mostrar a empresa": porque
-- ele disse "o órgão OU a empresa" — e amanhã pode ser o número do contrato,
-- a unidade, ou nada. Chavinha obriga a prever; campo livre não.
--
-- ⚑ POR QUE DOIS CAMPOS E NÃO UM: os dois lados da folha são de donos
-- diferentes. A contratada pode querer a razão social; a fiscalização, a
-- secretaria. Um campo só obrigaria a mesma linha nos dois.
--
-- Em branco — que é o padrão — o carimbo sai com três linhas, e nada muda
-- para quem não mexer.
-- ===========================================================================
ALTER TABLE obras
    ADD COLUMN IF NOT EXISTS rt_linha_extra      TEXT,
    ADD COLUMN IF NOT EXISTS fiscal_linha_extra  TEXT;

COMMENT ON COLUMN obras.rt_linha_extra IS
    'Quarta linha do carimbo da contratada, livre e opcional (ex.: a razão social).';
COMMENT ON COLUMN obras.fiscal_linha_extra IS
    'Quarta linha do carimbo da fiscalização, livre e opcional (ex.: o órgão).';
