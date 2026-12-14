-- 149 — Conta de acerto com o parceiro (14/12/2026)
--
-- Pedido do dono depois do diagnóstico da Sicredi LC: no OMIE, a conta
-- "Distribuição" foi uma gambiarra para registrar o que o PARCEIRO pagou de
-- contas da obra sem existir uma conta dele. No ERP isso vira uma conta de
-- verdade, de um TIPO diferente: não é banco, não tem extrato, não entra na
-- conciliação nem no "copiar dados". O saldo dela é o acerto com o parceiro.
--
-- Decisão dele: o passado fica como está (a Distribuição não é ligada), e a
-- conta de acerto é para "situações bem específicas" daqui para a frente.

ALTER TABLE contas_bancarias
    ADD COLUMN IF NOT EXISTS tipo TEXT NOT NULL DEFAULT 'BANCARIA';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'ck_contas_bancarias_tipo') THEN
        ALTER TABLE contas_bancarias ADD CONSTRAINT ck_contas_bancarias_tipo
            CHECK (tipo IN ('BANCARIA', 'ACERTO_PARCEIRO'));
    END IF;
END $$;

-- O parceiro é um cadastro de fornecedor (é para ele que se devolve o
-- dinheiro). Opcional: o nome na descrição já basta para começar.
ALTER TABLE contas_bancarias
    ADD COLUMN IF NOT EXISTS parceiro_fornecedor_id BIGINT REFERENCES fornecedores(id);
