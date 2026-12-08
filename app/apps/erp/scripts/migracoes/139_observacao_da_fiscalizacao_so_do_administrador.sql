-- ===========================================================================
-- A OBSERVAÇÃO DA FISCALIZAÇÃO É DO ADMINISTRADOR (08/12/2026)
--
-- O dono, com um caso real na mão:
--
--   "Tem um diário que alguém registrou, alguém que não era da fiscalização
--    fez um registro em observações da fiscalização. Esse registro ele só
--    pode estar aberto para o administrador e para mais ninguém, apenas para
--    quando a gente disponibilizar o link para a fiscalização, para ela fazer
--    a anotação. (…) Eu como administrador, eu preciso poder apagar."
--
-- ⚠️ O BURACO ERA DE PERMISSÃO, E A REGRA DE NEGÓCIO ESTAVA CERTA — por isso
-- durou. O `core/diario.py` já impedia a obra de escrever naquele campo pelo
-- caminho do `salvar`, e há teste guardando isso. Mas a ROTA da observação
-- exigia apenas `ver_diario`: quem abrisse o diário via a caixa "escrever
-- como fiscalização" e podia usá-la. O campo inteiro vale alguma coisa porque
-- a obra NÃO mexe nele; bastava a rota larga para esse valor cair.
--
-- ⚑ POR QUE SEÇÃO PRÓPRIA E NÃO O "editar" DO DIÁRIO: o "editar" da seção do
-- diário é `lancar_diario`, do administrativo da obra — exatamente quem não
-- pode assinar no lugar de quem fiscaliza o trabalho dele. Seção própria, sem
-- LER, como as de Confirmar e Aprovar: é um "pode fazer isto", não uma tela.
--
-- ⚑ SÓ O ADMINISTRADOR recebe. Quem precisar dela depois recebe pessoa a
-- pessoa, pela exceção do cadastro (migração 032) — e o caminho normal da
-- fiscalização continua sendo o LINK nominal com prazo (01/12/2026), que não
-- passa por permissão nenhuma porque não tem conta no ERP.
-- ===========================================================================
INSERT INTO perfil_secoes (perfil_id, secao, nivel)
SELECT p.id, v.secao, v.nivel
  FROM perfis p
  JOIN (VALUES
    ('Administrador', 'obr_obs_fiscal', 'EDITAR')
  ) AS v(perfil, secao, nivel) ON v.perfil = p.nome
ON CONFLICT (perfil_id, secao) DO NOTHING;
