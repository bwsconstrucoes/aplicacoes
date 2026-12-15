-- 030 — Os índices do APARELHO em ponto.marcacoes (15/12/2026)
--
-- Por quê: no Top Queries do Render, a consulta mais cara da base inteira era
-- do tablet — "as obras em que este aparelho bateu nos últimos 30 dias"
-- (papeis.alcance_do_aparelho, chamada a cada volta da tela inicial): 6.128
-- chamadas, 0,4 s cada, 41 min de banco. E logo atrás, "quem bateu neste
-- aparelho nos últimos segundos" (o sinal de fila rápida, a cada batida no
-- tablet): 5.126 chamadas, 92 ms cada. Nenhum índice de marcacoes começava por
-- dispositivo_id — as duas liam a tabela inteira.
--
-- ⚠️ Criar índice trava a GRAVAÇÃO de batidas enquanto ele é montado (segundos,
-- pelo tamanho da tabela). Aplicar fora do pico (não às 7h, 11h-13h ou 17h): a
-- batida que chegar nesse intervalo ESPERA, não se perde.

CREATE INDEX IF NOT EXISTS ix_ponto_marcacoes_aparelho_dia
    ON ponto.marcacoes (dispositivo_id, data_referencia);

CREATE INDEX IF NOT EXISTS ix_ponto_marcacoes_aparelho_hora
    ON ponto.marcacoes (dispositivo_id, timestamp_servidor);
