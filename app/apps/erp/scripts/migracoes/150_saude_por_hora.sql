-- ===========================================================================
-- 150 — A SAÚDE DO SISTEMA HORA A HORA (15/12/2026)
--
-- POR QUE ESTA TABELA EXISTE, e o motivo veio de uma conversa real:
--
-- O dono abriu a tela de Saúde às 13h47 de uma segunda-feira e viu "4 das 20
-- linhas com o banco ocupadas". A conclusão parecia óbvia — "está tranquilo"
-- —, e eu tive de dizer que aquilo era uma FOTO DE UM INSTANTE: o pico das
-- batidas do ponto é cedo e no fim da tarde, e às 13h47 ninguém está batendo.
--
-- A tela media por DIA. Um dia que vai bem das 8h às 11h e trava das 17h às
-- 18h tem média boa e equipe irritada — e a média de dia esconde exatamente
-- o momento em que o sistema dói.
--
-- ⚑ POR QUE NÃO É UMA COLUNA NOVA EM `saude_tempos`: lá a chave é (dia,
-- rota). Acrescentar a hora multiplicaria as linhas por 24 — hoje são até
-- 400 rotas por dia, o que daria 9.600 linhas/dia e milhões por ano, numa
-- tabela cujo dono é o próprio termômetro. Aqui NÃO se guarda a rota: são 24
-- linhas por dia, 8.760 por ano, uns 500 KB. A pergunta desta tabela é "QUE
-- HORAS o sistema sofre", e para isso a rota não faz falta — quem tem a rota
-- é a `saude_tempos`.
--
-- `pico_conexoes` é a maior quantidade de linhas com o banco ocupadas ao
-- mesmo tempo naquela hora. É o número que o painel do Render não dá: lá se
-- vê o agora, aqui se vê o pior momento de cada hora.
-- ===========================================================================
CREATE TABLE IF NOT EXISTS saude_horas (
    dia            date    NOT NULL,
    hora           int     NOT NULL CHECK (hora BETWEEN 0 AND 23),
    chamadas       bigint  NOT NULL DEFAULT 0,
    ms_total       bigint  NOT NULL DEFAULT 0,
    ms_maior       int     NOT NULL DEFAULT 0,
    lentas         bigint  NOT NULL DEFAULT 0,
    erros          bigint  NOT NULL DEFAULT 0,
    pico_conexoes  int     NOT NULL DEFAULT 0,
    atualizado_em  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dia, hora)
);

CREATE INDEX IF NOT EXISTS ix_saude_horas_dia ON saude_horas (dia DESC);
