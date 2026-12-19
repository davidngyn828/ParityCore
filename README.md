# ParityCore

Immutable multi-asset double-entry ledger with race-free concurrency, saga-based
settlement and autonomous reconciliation. See `CLAUDE.md` for the full spec.

## Quickstart

Go and Postgres run in Docker; no local Go install needed.

```sh
make up        # start postgres + redis
make migrate   # apply migrations/*.sql
make test      # run all tests against real PostgreSQL 16
make psql      # open a psql shell
make down
```

Run the outbox relay + saga worker against mock rails: `make migrate && make worker`.
`make race` runs the suite under the race detector.

## API and CLI

```sh
make migrate && make serve     # REST API on :8080 (no auth: run behind a trusted gateway)
make report                    # CLI report: balances, sagas, breakers, discrepancies, alerts
make recon                     # reconciliation engine loop (PARITY_RECON_INTERVAL, default 30s)
```

Endpoints: `POST /v1/assets`, `POST /v1/accounts`, `POST /v1/transfers`, `POST /v1/sagas/payouts`,
`GET /v1/sagas/{id}`, `GET /v1/accounts/{id}/statement`, `POST /v1/reconciliation/ingest`
(CSV or JSON; `?partner_id=&batch_id=`), `POST /v1/reconciliation/run`,
`POST /v1/reconciliation/breakers/{corridor}/approve` (two distinct approvers close a breaker),
`POST /v1/chaos/run-gauntlet`, `GET /v1/report` (`?format=text`), `GET /healthz`.
Writes require an `Idempotency-Key` header; amounts are integer minor units.
