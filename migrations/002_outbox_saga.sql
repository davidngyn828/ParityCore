-- 002_outbox_saga: transactional outbox, saga state, API idempotency.

CREATE TABLE outbox_events (
    id           uuid PRIMARY KEY,
    aggregate_id uuid NOT NULL,
    event_type   text NOT NULL,
    payload      jsonb NOT NULL,
    status       text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','PROCESSING','DONE','FAILED')),
    attempts     int NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    created_at   timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz
);
-- Relay polls: SELECT ... WHERE status='PENDING' AND available_at <= now() FOR UPDATE SKIP LOCKED
CREATE INDEX outbox_pending_idx ON outbox_events (available_at) WHERE status = 'PENDING';

CREATE TABLE sagas (
    id                    uuid PRIMARY KEY,
    saga_type             text NOT NULL,
    state                 text NOT NULL CHECK (state IN ('STARTED','RESERVED','SETTLED','COMPENSATED','FAILED')),
    reservation_entry_id  uuid NOT NULL REFERENCES journal_entries (id),
    settlement_entry_id   uuid REFERENCES journal_entries (id),
    compensation_entry_id uuid REFERENCES journal_entries (id),
    corridor              text NOT NULL,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_idempotency (
    key             text PRIMARY KEY,
    request_hash    text NOT NULL,
    response_status int NOT NULL,
    response_body   jsonb NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);
