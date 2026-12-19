-- 003_reconciliation: external statements, discrepancies, corridor circuit breakers.

-- Duplicate (partner_id, external_ref, idempotency_ref) rows are deliberately
-- allowed: the engine must be able to ingest and classify duplicate settlements.
CREATE TABLE external_transactions (
    id               uuid PRIMARY KEY,
    partner_id       text NOT NULL,
    external_ref     text NOT NULL,
    idempotency_ref  text,
    asset_code       text NOT NULL REFERENCES assets (code),
    amount           numeric(38,0) NOT NULL CHECK (amount > 0),
    fee_amount       numeric(38,0) NOT NULL DEFAULT 0 CHECK (fee_amount >= 0),
    settled_at       timestamptz NOT NULL,
    raw_payload      jsonb NOT NULL,
    matched_entry_id uuid REFERENCES journal_entries (id),
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX external_tx_ref_idx ON external_transactions (partner_id, external_ref);
CREATE INDEX external_tx_idem_idx ON external_transactions (idempotency_ref) WHERE idempotency_ref IS NOT NULL;

CREATE TABLE recon_discrepancies (
    id                      uuid PRIMARY KEY,
    external_transaction_id uuid REFERENCES external_transactions (id),
    journal_entry_id        uuid REFERENCES journal_entries (id),
    discrepancy_type        text NOT NULL CHECK (discrepancy_type IN
        ('IN_TRANSIT_LAG','FEE_VARIANCE','GHOST_CREDIT','DUPLICATE_SETTLEMENT','CRITICAL_BREAK','UNMATCHED_INTERNAL')),
    status                  text NOT NULL CHECK (status IN
        ('OPEN','AUTO_RESOLVED','QUARANTINED','APPROVAL_REQUIRED','RESOLVED')),
    resolution_entry_id     uuid REFERENCES journal_entries (id),
    delta                   numeric(38,0) NOT NULL,
    created_at              timestamptz NOT NULL DEFAULT now(),
    resolved_at             timestamptz
);

CREATE TABLE circuit_breakers (
    corridor    text PRIMARY KEY,
    open        boolean NOT NULL DEFAULT false,
    reason      text,
    opened_at   timestamptz,
    approved_by text[] NOT NULL DEFAULT '{}'
);
