-- ===========================================================================
-- QUEM FISCALIZA: NOME, TÍTULO E REGISTRO PROFISSIONAL (07/12/2026)
--
-- O dono, olhando a linha de assinatura do diário:
--
--   "Nós temos o nome, o título da pessoa — por exemplo, nome da pessoa tal,
--    aí o título, engenheiro civil, e o registro profissional. São as 3
--    informações. Ou então, nome da pessoa, fiscal de obras e o registro
--    profissional. Com um detalhe: o registro pode ser do CREA, pode ser do
--    CAU. Então era interessante a gente poder botar também isso. E o
--    nacional, né? RNP. Preveja isso aí também."
--
-- O NOME já existia: é o `engenheiro_fiscal`, campo "Fiscal do contrato",
-- criado na migração 009 e preenchido pela importação da C. Diários. O que
-- faltava eram as outras duas informações — e o diário nem o nome usava,
-- então a linha da fiscalização saía em branco em TODAS as folhas.
--
-- ⚑ POR QUE TRÊS COLUNAS E NÃO UM CAMPO DE TEXTO SÓ: o papel imprime as três
-- em lugares diferentes (nome em cima da linha, título e registro embaixo, em
-- letra miúda), e o modelo do órgão separa "Responsável técnico" de "Nº de
-- Registro profissional" em linhas próprias. Um campo só obrigaria a adivinhar
-- onde começa o registro — e documento que adivinha é documento que erra.
--
-- ⚑ POR QUE O CONSELHO É COLUNA E NÃO PARTE DO NÚMERO: é ele que diz qual
-- lei habilita a pessoa. CREA e CAU são conselhos diferentes, com registros
-- que se parecem. O RNP é o número NACIONAL, que acompanha o profissional
-- mesmo quando ele troca de estado — por isso fica separado do registro do
-- conselho, nunca no lugar dele.
-- ===========================================================================
ALTER TABLE obras
    ADD COLUMN IF NOT EXISTS fiscal_titulo    TEXT,
    ADD COLUMN IF NOT EXISTS fiscal_conselho  TEXT,
    ADD COLUMN IF NOT EXISTS fiscal_registro  TEXT,
    ADD COLUMN IF NOT EXISTS fiscal_rnp       TEXT;

COMMENT ON COLUMN obras.fiscal_titulo IS
    'Título de quem fiscaliza: "Engenheiro Civil", "Fiscal de obras".';
COMMENT ON COLUMN obras.fiscal_conselho IS
    'Conselho do registro de quem fiscaliza: CREA, CAU ou outro.';
COMMENT ON COLUMN obras.fiscal_registro IS
    'Número do registro no conselho, como a pessoa assina.';
COMMENT ON COLUMN obras.fiscal_rnp IS
    'Registro Nacional de Profissionais — acompanha a pessoa entre estados.';
