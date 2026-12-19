-- 005_reconciliation_details: statement ingestion bookkeeping, idempotent
-- discrepancy rows, alerts, and unique system accounts.

ALTER TABLE external_transactions
    ADD COLUMN seq          bigserial,
    ADD COLUMN direction    text NOT NULL DEFAULT 'OUT' CHECK (direction IN ('IN', 'OUT')),
    ADD COLUMN recon_status text NOT NULL DEFAULT 'NEW' CHECK (recon_status IN ('NEW', 'MATCHED', 'QUARANTINED', 'UNMATCHED')),
    ADD COLUMN match_tier   int CHECK (match_tier IN (1, 2)),
    ADD COLUMN batch_id     text,
    ADD COLUMN line_no      int;

-- Re-ingesting the same statement batch is a no-op.
CREATE UNIQUE INDEX external_tx_batch_line_uniq ON external_transactions (batch_id, line_no) WHERE batch_id IS NOT NULL;
CREATE INDEX external_tx_new_idx ON external_transactions (seq) WHERE recon_status = 'NEW';

-- Re-running reconciliation never duplicates a discrepancy.
CREATE UNIQUE INDEX recon_disc_ext_type_uniq ON recon_discrepancies (external_transaction_id, discrepancy_type)
    WHERE external_transaction_id IS NOT NULL;
CREATE UNIQUE INDEX recon_disc_entry_type_uniq ON recon_discrepancies (journal_entry_id, discrepancy_type)
    WHERE journal_entry_id IS NOT NULL AND external_transaction_id IS NULL;

CREATE TABLE alerts (
    id             uuid PRIMARY KEY,
    severity       text NOT NULL CHECK (severity IN ('HIGH', 'CRITICAL')),
    kind           text NOT NULL,
    discrepancy_id uuid REFERENCES recon_discrepancies (id),
    message        text NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    acked_at       timestamptz
);

-- One system account per (owner, asset, sub_type), e.g. system:TREASURY / USD.
CREATE UNIQUE INDEX accounts_system_uniq ON accounts (owner_id, asset_code, sub_type) WHERE owner_id LIKE 'system:%';
