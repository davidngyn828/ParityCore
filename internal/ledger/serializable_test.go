package ledger_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var errSerialization = &pgconn.PgError{Code: "40001"}

func TestRunSerializableRetries40001(t *testing.T) {
	e := newEnv(t)
	calls := 0
	err := e.svc.RunSerializable(context.Background(), func(tx pgx.Tx) error {
		calls++
		if calls < 3 {
			return errSerialization
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestRunSerializableDoesNotRetryOtherErrors(t *testing.T) {
	e := newEnv(t)
	calls := 0
	boom := errors.New("boom")
	err := e.svc.RunSerializable(context.Background(), func(tx pgx.Tx) error { calls++; return boom })
	if !errors.Is(err, boom) || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestRunSerializableGivesUp(t *testing.T) {
	e := newEnv(t)
	calls := 0
	err := e.svc.RunSerializable(context.Background(), func(tx pgx.Tx) error { calls++; return errSerialization })
	if err == nil || calls != 6 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestRunSerializableUsesSerializableIsolation(t *testing.T) {
	e := newEnv(t)
	var level string
	err := e.svc.RunSerializable(context.Background(), func(tx pgx.Tx) error {
		return tx.QueryRow(context.Background(), `SHOW transaction_isolation`).Scan(&level)
	})
	if err != nil || level != "serializable" {
		t.Fatalf("level=%q err=%v", level, err)
	}
}
