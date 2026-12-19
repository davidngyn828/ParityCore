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
