package ledgerschema_test

import (
	"context"
	"testing"

	"github.com/paritycore/paritycore/internal/testdb"
)

func TestSagaPayoutColumns(t *testing.T) {
	f := seed(t, testdb.NewMigrated(t))
	ctx := context.Background()
	e := committedEntry(t, f, "res")
	if _, err := f.pool.Exec(ctx, `INSERT INTO sagas (id, saga_type, state, reservation_entry_id, corridor,
		rail, destination, asset_code, amount, available_account_id, locked_account_id, treasury_account_id)
		VALUES (gen_random_uuid(),'PAYOUT','RESERVED',$1,'ACH','fiat','acct-9','USD',100,$2,$3,$3)`, e, f.a, f.b); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO sagas (id, saga_type, state, reservation_entry_id, corridor, amount)
		VALUES (gen_random_uuid(),'PAYOUT','RESERVED',$1,'ACH',0)`, e); sqlState(err) != "23514" {
		t.Fatalf("zero amount must fail: %v", err)
	}
}
