-- 061 — BUSCA SEM ACENTO E SEM ESPAÇO SOBRANDO (28/12/2026).
--
-- O dono: "na tela eu vejo ele, na hora que eu coloco o nome dele específico, ele
-- desaparece da filtragem". A busca livre comparava o texto cru da planilha, que
-- traz nome com dois espaços seguidos, espaço "duro" (colado do Pipefy ou do banco)
-- e acento; a tela esconde isso (o navegador mostra dois espaços como um).
--
-- Limpar na hora da busca custou 2,5 s por clique com 60 mil SPs (eram 0,14 s):
-- o `translate` linha a linha é caro. Por isso o texto limpo fica GUARDADO aqui,
-- calculado pelo próprio banco quando a SP entra ou muda — e a busca volta a ser
-- um LIKE simples. Os campos e a limpeza são os de `consultas.CAMPOS_BUSCA` e
-- `consultas.normalizar_busca`: mudou lá, muda aqui numa migração nova.
--
-- Reescreve a tabela das SPs uma vez (poucos segundos). Ninguém grava nesta coluna:
-- é GERADA, e a sincronização lista as colunas que grava.
ALTER TABLE analisesps.sps ADD COLUMN IF NOT EXISTS busca_norm TEXT
  GENERATED ALWAYS AS (
    regexp_replace(lower(translate(coalesce(id,'') || ' ' || coalesce(credor,'') || ' ' || coalesce(documento,'') || ' ' || coalesce(descricao,'') || ' ' || coalesce(tipo_despesa,'') || ' ' || coalesce(centro_custo,'') || ' ' || coalesce(responsavel,'') || ' ' || coalesce(nf,'') || ' ' || coalesce(pedido,''), 'áàâãäéèêëíìîïóòôõöúùûüçñÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑ', 'aaaaaeeeeiiiiooooouuuucnAAAAAEEEEIIIIOOOOOUUUUCN')), '[[:space:]' || chr(160) || ']+', ' ', 'g')
  ) STORED;
