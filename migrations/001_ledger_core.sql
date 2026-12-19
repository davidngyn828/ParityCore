-- 001_ledger_core: assets, accounts, immutable journal, balances.
-- Amounts are NUMERIC(38,0) minor units. No floating point anywhere.

CREATE TABLE assets (
    code        text PRIMARY KEY,
    asset_class text NOT NULL CHECK (asset_class IN ('FIAT', 'CRYPTO')),
    scale       int  NOT NULL CHECK (scale >= 0)
);

CREATE TABLE accounts (
    id             uuid PRIMARY KEY,
    owner_id       text NOT NULL,
    account_type   text NOT NULL CHECK (account_type IN ('ASSET','LIABILITY','EQUITY','REVENUE','EXPENSE','SUSPENSE')),
    sub_type       text NOT NULL CHECK (sub_type IN ('AVAILABLE','LOCKED','IN_TRANSIT')),
    asset_code     text NOT NULL REFERENCES assets (code),
    allow_negative boolean NOT NULL DEFAULT false,
    version        bigint NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (id, asset_code)
);

CREATE TABLE journal_entries (
    id                uuid PRIMARY KEY,
    idempotency_key   text NOT NULL UNIQUE,
    reference_type    text NOT NULL CHECK (reference_type IN ('DEPOSIT','SWAP','WITHDRAWAL','FEE_ADJUSTMENT','REVERSAL')),
    reverses_entry_id uuid REFERENCES journal_entries (id),
    created_at        timestamptz NOT NULL DEFAULT now()
);

-- Lifecycle of an entry; append-only so journal_entries itself never changes.
CREATE TABLE entry_events (
    id               bigserial PRIMARY KEY,
    journal_entry_id uuid NOT NULL REFERENCES journal_entries (id),
    status           text NOT NULL CHECK (status IN ('PENDING','POSTED','VOIDED')),
    created_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE postings (
    id               uuid PRIMARY KEY,
    journal_entry_id uuid NOT NULL REFERENCES journal_entries (id),
    account_id       uuid NOT NULL,
    direction        text NOT NULL CHECK (direction IN ('DEBIT','CREDIT')),
    amount           numeric(38,0) NOT NULL CHECK (amount > 0),
    asset_code       text NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    -- A posting's asset must equal its account's asset.
    FOREIGN KEY (account_id, asset_code) REFERENCES accounts (id, asset_code)
);
CREATE INDEX postings_entry_idx ON postings (journal_entry_id);
CREATE INDEX postings_account_idx ON postings (account_id, created_at);
CREATE INDEX entry_events_entry_idx ON entry_events (journal_entry_id);

CREATE TABLE account_balances (
    account_id      uuid PRIMARY KEY REFERENCES accounts (id),
    posted_balance  numeric(38,0) NOT NULL DEFAULT 0,
    pending_balance numeric(38,0) NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- Immutability: ledger tables are append-only.
CREATE FUNCTION reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger is append-only: corrections are only allowed via offsetting reversal entries'
        USING ERRCODE = 'restrict_violation';
END;
$$;

CREATE TRIGGER journal_entries_immutable BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER journal_entries_no_truncate BEFORE TRUNCATE ON journal_entries
    FOR EACH STATEMENT EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER postings_immutable BEFORE UPDATE OR DELETE ON postings
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER postings_no_truncate BEFORE TRUNCATE ON postings
    FOR EACH STATEMENT EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER entry_events_immutable BEFORE UPDATE OR DELETE ON entry_events
    FOR EACH ROW EXECUTE FUNCTION reject_mutation();
CREATE TRIGGER entry_events_no_truncate BEFORE TRUNCATE ON entry_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_mutation();

-- Zero-sum: at commit, every asset in an entry must balance, and an entry
-- must have at least one posting.
CREATE FUNCTION check_entry_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    eid uuid;
    bad record;
    n   bigint;
BEGIN
    IF TG_TABLE_NAME = 'journal_entries' THEN
        eid := NEW.id;
    ELSE
        eid := NEW.journal_entry_id;
    END IF;

    SELECT count(*) INTO n FROM postings WHERE journal_entry_id = eid;
    IF n = 0 THEN
        RAISE EXCEPTION 'journal entry % has no postings', eid;
    END IF;

    SELECT asset_code,
           SUM(CASE direction WHEN 'DEBIT' THEN amount ELSE 0 END)  AS debits,
           SUM(CASE direction WHEN 'CREDIT' THEN amount ELSE 0 END) AS credits
      INTO bad
      FROM postings
     WHERE journal_entry_id = eid
     GROUP BY asset_code
    HAVING SUM(CASE direction WHEN 'DEBIT' THEN amount ELSE 0 END)
        <> SUM(CASE direction WHEN 'CREDIT' THEN amount ELSE 0 END)
     LIMIT 1;

    IF FOUND THEN
        RAISE EXCEPTION 'journal entry % is unbalanced for asset %: debits % <> credits %',
            eid, bad.asset_code, bad.debits, bad.credits;
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER postings_zero_sum AFTER INSERT ON postings
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_entry_balanced();
CREATE CONSTRAINT TRIGGER journal_entries_zero_sum AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_entry_balanced();
