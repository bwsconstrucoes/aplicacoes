-- 029 — o aviso de quem bate o ponto estando de atestado (15/12/2026).
--
-- A fila do WhatsApp do ponto ganha o tipo ABONADO: o responsável da obra e o DP
-- recebem um aviso quando alguém de atestado, afastamento, licença ou férias bate
-- o ponto (core/batida_em_abono.py). Sem esta migração a batida continua
-- funcionando normalmente; só o aviso não sai.
ALTER TABLE ponto.envios DROP CONSTRAINT IF EXISTS envios_tipo_check;
ALTER TABLE ponto.envios ADD CONSTRAINT envios_tipo_check
    CHECK (tipo IN ('QR', 'MOSAICO', 'AVISO_FOTO', 'NEGATIVA', 'ABONADO'));
