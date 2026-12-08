-- ===========================================================================
-- ADITIVO DE PRAZO: EXECUÇÃO E VIGÊNCIA SÃO COISAS DIFERENTES (08/12/2026)
--
-- O dono, olhando a tela:
--
--   "Tem dois tipos de aditivo de prazo. Tem de vigência e de execução. O de
--    execução, ele impacta no diário de obras, na contabilidade do término da
--    obra. E o de vigência não. E aí não tem essa diferenciação. Pelo menos eu
--    não identifiquei isso."
--
-- ⚠️ O QUE ESTAVA ERRADO, e o efeito era silencioso: o aditivo de prazo
-- escrevia SÓ `obras.vigencia_fim`. Quem aditivava a EXECUÇÃO registrava
-- certo e o diário de obra continuava contando contra o término antigo —
-- "dia 234 de 361" e "faltam 12 dias" saíam errados na folha que a
-- fiscalização assina, sem nada acusar.
--
--   · VIGÊNCIA  → `obras.vigencia_fim`. É até quando o CONTRATO vale.
--   · EXECUÇÃO  → `obras.data_termino`. É até quando se TRABALHA, e é essa
--                 que o diário usa para contar o dia de obra e o que falta.
--
-- As duas podem andar juntas (o aditivo que estica as duas) ou separadas (o
-- que só estende a vigência para dar tempo de faturar e medir, sem mudar o
-- prazo de obra).
--
-- ⚑ POR QUE DUAS COLUNAS DE DATA E NÃO UMA CHAVINHA "é de execução": porque
-- as duas datas podem ser DIFERENTES no mesmo aditivo. Uma chavinha obrigaria
-- a registrar dois aditivos para um documento só.
--
-- `nova_vigencia_fim` já existia (migração 009) e continua significando a
-- mesma coisa — nada do que está gravado muda de sentido.
-- ===========================================================================
ALTER TABLE obra_aditivos
    ADD COLUMN IF NOT EXISTS nova_data_termino  DATE,
    ADD COLUMN IF NOT EXISTS dias_execucao      INTEGER NOT NULL DEFAULT 0;

COMMENT ON COLUMN obra_aditivos.nova_data_termino IS
    'Novo término da EXECUÇÃO. Move obras.data_termino, que o diário usa.';
COMMENT ON COLUMN obra_aditivos.dias_execucao IS
    'Dias acrescidos à EXECUÇÃO. `dias` continua sendo os dias de vigência.';

COMMENT ON COLUMN obra_aditivos.dias IS
    'Dias acrescidos à VIGÊNCIA do contrato (desde 08/12/2026 é só isso).';
