-- ===========================================================================
-- OS DOIS LADOS DA FOLHA COM OS MESMOS CAMPOS (08/12/2026)
--
-- O dono, vendo a janela "Quem assina o diário desta obra" depois da 136:
--
--   "Não tem sentido tratar o mesmo assunto com campos diferentes. A
--    informação da empresa difere da da fiscalização. Eu falei. Precisa ter
--    Profissional, Título, Conselho (CREA/CAU/RNP) - Registro. Os campos não
--    batem."
--
--   E, fechando: "Conselho e Registro sai na mesma linha, ok? Não precisa
--    mexer em empresa. Reitero, somente Profissional, Título, Conselho e
--    Registro."
--
-- ⚑ O QUE ESTAVA TORTO, e a 136 é quem torceu: ela deu à FISCALIZAÇÃO título,
-- conselho e registro separados — e deixou a CONTRATADA como estava desde a
-- migração 009: um nome (`responsavel_tecnico`) e UM campo de texto solto
-- (`crea_obra`) com conselho e número digitados juntos. Resultado no papel:
-- de um lado "Engenheiro Civil · CREA CE-45.678/D"; do outro, as palavras
-- fixas "Responsável técnico" e um número com "CREA" suposto na frente. Dois
-- profissionais, o mesmo assunto, descrições diferentes.
--
-- ⚑ O RNP VIRA OPÇÃO DO CONSELHO, não um campo próprio. Foi decisão dele hoje
-- ("Conselho (CREA/CAU/RNP)"), e muda o que a 136 tinha feito: lá o RNP era
-- uma quarta informação, impressa DEPOIS do registro do conselho. Agora a
-- pessoa escolhe sob qual registro ela assina. A coluna `fiscal_rnp` NÃO é
-- apagada — o que estiver nela é aproveitado abaixo e o resto fica guardado,
-- porque apagar dado é o que não tem volta.
-- ===========================================================================
ALTER TABLE obras
    ADD COLUMN IF NOT EXISTS rt_titulo    TEXT,
    ADD COLUMN IF NOT EXISTS rt_conselho  TEXT,
    ADD COLUMN IF NOT EXISTS rt_registro  TEXT;

COMMENT ON COLUMN obras.rt_titulo IS
    'Título de quem assina pela contratada: "Engenheiro Civil", "Arquiteto".';
COMMENT ON COLUMN obras.rt_conselho IS
    'Conselho do registro de quem assina pela contratada: CREA, CAU ou RNP.';
COMMENT ON COLUMN obras.rt_registro IS
    'Número do registro, como a pessoa assina. Sai na mesma linha do conselho.';

-- ---------------------------------------------------------------------------
-- O QUE JÁ ESTAVA DIGITADO NÃO SE PERDE
--
-- `crea_obra` guardava o registro da contratada em texto livre. Três formas
-- apareciam: "CREA PE-180.442/D", "CAU A12345-6" e só o número. As duas
-- primeiras dizem o conselho na frente e dá para separar sem adivinhar; a
-- terceira vira registro sem conselho — que é melhor que um conselho chutado,
-- porque o papel sai assinado e conselho errado ali é informação falsa.
-- ---------------------------------------------------------------------------
UPDATE obras
   SET rt_conselho = 'CREA',
       rt_registro = NULLIF(regexp_replace(crea_obra, '^\s*CREA[\s:/-]*', '', 'i'), '')
 WHERE rt_registro IS NULL
   AND crea_obra ~* '^\s*CREA';

UPDATE obras
   SET rt_conselho = 'CAU',
       rt_registro = NULLIF(regexp_replace(crea_obra, '^\s*CAU[\s:/-]*', '', 'i'), '')
 WHERE rt_registro IS NULL
   AND crea_obra ~* '^\s*CAU';

UPDATE obras
   SET rt_registro = NULLIF(btrim(crea_obra), '')
 WHERE rt_registro IS NULL
   AND NULLIF(btrim(crea_obra), '') IS NOT NULL;

-- ---------------------------------------------------------------------------
-- O RNP DE QUEM FISCALIZA ENTRA COMO CONSELHO, quando é o único registro que
-- existe. Quem tiver os dois preenchidos fica com o do conselho local, que é
-- o que se confere na obra — e o RNP continua guardado na coluna dele.
-- ---------------------------------------------------------------------------
UPDATE obras
   SET fiscal_conselho = 'RNP',
       fiscal_registro = btrim(fiscal_rnp)
 WHERE NULLIF(btrim(COALESCE(fiscal_rnp, '')), '') IS NOT NULL
   AND NULLIF(btrim(COALESCE(fiscal_registro, '')), '') IS NULL;
