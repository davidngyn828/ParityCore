-- 004_saga_details: payout details on sagas, outbox error tracking, claim index.

ALTER TABLE sagas
    ADD COLUMN rail                 text,
    ADD COLUMN destination          text,
    ADD COLUMN asset_code           text REFERENCES assets (code),
    ADD COLUMN amount               numeric(38,0) CHECK (amount > 0),
    ADD COLUMN available_account_id uuid REFERENCES accounts (id),
    ADD COLUMN locked_account_id    uuid REFERENCES accounts (id),
    ADD COLUMN treasury_account_id  uuid REFERENCES accounts (id),
    ADD COLUMN last_error           text;

ALTER TABLE outbox_events ADD COLUMN last_error text;

-- Relay claims PENDING rows and PROCESSING rows whose lease has expired.
CREATE INDEX outbox_claim_idx ON outbox_events (available_at) WHERE status IN ('PENDING', 'PROCESSING');
