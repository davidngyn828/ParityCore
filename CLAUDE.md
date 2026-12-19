# ParityCore — Immutable Multi-Asset Double-Entry Ledger & Autonomous Reconciliation Engine

Financial core for fintech / digital-asset MVPs: strict ACID double-entry across fiat and crypto, race-free concurrency, Saga-based settlement, automated reconciliation.

## Working agreements
- Stay on the current branch (`main`). **Never commit or push**; give the user a commit message instead.
- Go and Postgres run in Docker (`make up`, `make migrate`, `make test`). No local Go install.
- Design: `docs/superpowers/specs/`; plans: `docs/superpowers/plans/`. Milestones: (1) scaffold + migrations, (2) ledger core + concurrency tests, (3) outbox/saga, (4) reconciler + chaos + REST + CLI reporter (no web UI).

## Stack
Go 1.23+, `pgx/v5` with raw SQL (no ORM), PostgreSQL 16, Redis (compose), Docker Compose (`postgres`, `redis`, `parity-api`, `outbox-worker`, `recon-engine`).

## 1. Data model (never FLOAT; amounts are `NUMERIC(38,0)` minor units; `*big.Int` in Go)
- `assets`: code, asset_class (FIAT|CRYPTO), scale (USD=2, USDC=6, BTC=8, ETH=18).
- `accounts`: id (UUIDv7), owner_id, account_type (ASSET|LIABILITY|EQUITY|REVENUE|EXPENSE|SUSPENSE), sub_type (AVAILABLE|LOCKED|IN_TRANSIT), asset_code, allow_negative (false for user wallets, true for system/treasury), version.
- `journal_entries` (append-only): id, idempotency_key UNIQUE, reference_type (DEPOSIT|SWAP|WITHDRAWAL|FEE_ADJUSTMENT|REVERSAL), reverses_entry_id, created_at. Lifecycle (PENDING|POSTED|VOIDED) lives in append-only `entry_events`.
- `postings` (append-only): id, journal_entry_id, account_id, direction (DEBIT|CREDIT), amount > 0, asset_code, created_at.
- `account_balances` (hot): account_id PK, posted_balance, pending_balance, updated_at.
- Guardrails: append-only triggers (corrections only via offsetting reversal entries); deferred constraint trigger: per journal_entry and asset, SUM(debits) == SUM(credits).

## 2. Concurrency
- Sort account_ids ASC, then `SELECT ... FROM account_balances WHERE account_id = ANY($1) ORDER BY account_id FOR UPDATE` (prevents deadlocks).
- Standard transfers: READ COMMITTED + pessimistic locks. Batch settlement / EOD: SERIALIZABLE with exponential-backoff retry on SQLSTATE 40001.
- Solvency check inside the lock: `posted_balance + delta >= 0` for accounts with allow_negative = false.
- Every API write needs `Idempotency-Key`; same key + same payload hash → cached response, different payload → 409.

## 3. Distributed settlement (never hold a row lock across HTTP/RPC)
1. Reservation (local tx): AVAILABLE → LOCKED entry + `outbox_events` row (EXTERNAL_PAYOUT_REQUESTED, PENDING).
2. Relay: workers read outbox with `FOR UPDATE SKIP LOCKED`; Saga orchestrator calls partner adapter (mock fiat rail with latency/failure; mock crypto custody RPC).
3. Success: LOCKED → treasury EXTERNAL_OUTFLOW. Failure/timeout: compensating reversal LOCKED → AVAILABLE, saga COMPENSATED.

## 4. Reconciliation
Normalize partner statements into `external_transactions`. Tier 1 exact (idempotency_key/external_ref + amount + asset); Tier 2 fuzzy (amount within fee tolerance + asset + time window: ±15 min crypto, ±3 business days ACH); Tier 3 unmatched → `recon_discrepancies`.

| Discrepancy | Automated action |
| --- | --- |
| In-transit timing lag | finalize LOCKED → EXTERNAL_OUTFLOW |
| Fee/gas variance within threshold (≤ $0.50 / ≤ 0.0001 ETH) | post balancing entry to `system:FEE_VARIANCE_EXPENSE`, AUTO_RESOLVED |
| Ghost external credit | post to `system:SUSPENSE_UNALLOCATED`, high-priority ops alert |
| Duplicate partner settlement | quarantine second as DUPLICATE_SETTLEMENT, park in SUSPENSE, trigger refund workflow |
| Critical / over-threshold break | open corridor circuit breaker, alert, require two-person approval |

## 5. Chaos harness
1. Double-Spend Gauntlet: $1,000 balance, 200 concurrent $10 withdrawals → exactly 100 succeed, 100 INSUFFICIENT_FUNDS, balance $0, sum(debits)==sum(credits).
2. Deadlock Torture: 100 workers A↔B simultaneously → zero 40P01 errors.
3. Chaos Recon: 1,000 internal txs + 5 dropped, 10 fee variances, 3 duplicate webhooks, 2 ghost deposits → 100% classified, correct suspense/variance accounting.

## API
`POST /v1/accounts`, `POST /v1/transfers`, `POST /v1/sagas/payouts`, `GET /v1/accounts/{id}/statement`, `POST /v1/reconciliation/ingest`, `POST /v1/reconciliation/run`, `POST /v1/chaos/run-gauntlet` (returns TPS, P99, invariant check).
