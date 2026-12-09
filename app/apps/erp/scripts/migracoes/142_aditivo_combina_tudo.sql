-- ===========================================================================
-- UM ADITIVO PODE TER DE TUDO AO MESMO TEMPO (09/12/2026)
--
-- O dono, com um aditivo novo na mão:
--
--   "Não tem limite para o que pode ser colocado dentro do aditivo. Aí eu
--    recebi um agora que é valor, acréscimo de valor e vigência. Então, um
--    único aditivo ele pode ter acréscimo, pode ter supressão, pode ter
--    vigência, execução, enfim, pode ser de várias formas. Então tem que
--    readequar aí para poder permitir isso aí também."
--
-- ⚠️ O QUE ESTAVA ERRADO: `tipo` era UMA caixinha (VALOR, PRAZO,
-- VALOR_E_PRAZO, REAJUSTE, SUPRESSAO) e ela decidia quais campos existiam.
-- Um documento que acrescia um serviço, suprimia outro e ainda esticava a
-- vigência não cabia em caixinha nenhuma — teria de virar dois ou três
-- aditivos, o que é mentira: é UM documento, com um número só.
--
-- ⚑ AGORA O ADITIVO É A SOMA DAS PARTES QUE ELE TEM. Três colunas de valor,
-- cada uma com o seu sinal natural (todas positivas; quem subtrai é a conta):
--
--     valor = valor_acrescimo + valor_reajuste - valor_supressao
--
-- `valor` CONTINUA SENDO O LÍQUIDO, e isso é de propósito: é ele que a soma
-- do contrato vigente usa, em cinco lugares diferentes (a lista de obras, o
-- KPI, a ficha, o relatório e a medição). Mudar o significado dele obrigaria
-- a mexer nos cinco e quebraria o que já está gravado.
--
-- `tipo` também FICA, derivado do que o aditivo tem — é o rótulo curto que a
-- tela e os relatórios mostram, e aditivo antigo continua lendo igual.
-- ===========================================================================
ALTER TABLE obra_aditivos
    ADD COLUMN IF NOT EXISTS valor_acrescimo  NUMERIC(14,2) NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS valor_supressao  NUMERIC(14,2) NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS valor_reajuste   NUMERIC(14,2) NOT NULL DEFAULT 0;

COMMENT ON COLUMN obra_aditivos.valor_acrescimo IS
    'Quanto o aditivo ACRESCE. Sempre positivo.';
COMMENT ON COLUMN obra_aditivos.valor_supressao IS
    'Quanto o aditivo SUPRIME. Sempre positivo — quem subtrai é a conta.';
COMMENT ON COLUMN obra_aditivos.valor_reajuste IS
    'Quanto o aditivo REAJUSTA. Sempre positivo.';
COMMENT ON COLUMN obra_aditivos.valor IS
    'O LÍQUIDO: acréscimo + reajuste - supressão. É o que soma no contrato.';

-- ---------------------------------------------------------------------------
-- O QUE JÁ ESTÁ GRAVADO VIRA A PARTE QUE ELE SEMPRE FOI
--
-- Até aqui cada aditivo tinha um valor só, e o `tipo` dizia o que ele era. A
-- supressão era gravada NEGATIVA (o servidor invertia o sinal), então vira
-- supressão positiva. Nada muda no líquido — e é o líquido que soma.
-- ---------------------------------------------------------------------------
UPDATE obra_aditivos SET valor_supressao = abs(valor)
 WHERE tipo = 'SUPRESSAO' AND valor <> 0 AND valor_supressao = 0;

UPDATE obra_aditivos SET valor_reajuste = valor
 WHERE tipo = 'REAJUSTE' AND valor > 0 AND valor_reajuste = 0;

UPDATE obra_aditivos SET valor_acrescimo = valor
 WHERE tipo NOT IN ('SUPRESSAO', 'REAJUSTE') AND valor > 0
   AND valor_acrescimo = 0;
