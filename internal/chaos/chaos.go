// Package chaos runs the live concurrency proofs (double-spend gauntlet and
// deadlock torture) against the real ledger and reports throughput and latency.
package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
)

const asset = "CHAOSUSD"

type Stage struct {
	Ops       int     `json:"ops"`
	Succeeded int     `json:"succeeded"`
	Rejected  int     `json:"rejected_insufficient_funds"`
	Errors    int     `json:"errors"`
	Deadlocks int     `json:"deadlocks"`
	TPS       float64 `json:"tps"`
	P99Millis float64 `json:"p99_ms"`
	Pass      bool    `json:"pass"`
	Detail    string  `json:"detail,omitempty"`
}

type Result struct {
	DoubleSpend  Stage `json:"double_spend"`
	Deadlock     Stage `json:"deadlock_torture"`
	InvariantsOK bool  `json:"invariants_ok"`
	Pass         bool  `json:"pass"`
}

// Run executes both stages on fresh accounts (asset CHAOSUSD) in the live database.
func Run(ctx context.Context, led *ledger.Service, pool *pgxpool.Pool) (Result, error) {
	var res Result
	if _, err := pool.Exec(ctx, `INSERT INTO assets (code, asset_class, scale) VALUES ($1,'FIAT',2) ON CONFLICT DO NOTHING`, asset); err != nil {
		return res, err
	}
	run := uuid.NewString()
	treasury, err := led.CreateAccount(ctx, ledger.AccountSpec{OwnerID: "chaos:" + run, AccountType: "ASSET", SubType: "AVAILABLE", AssetCode: asset, AllowNegative: true})
	if err != nil {
		return res, err
	}
	mkUser := func() (uuid.UUID, error) {
		return led.CreateAccount(ctx, ledger.AccountSpec{OwnerID: "chaos:" + run, AccountType: "LIABILITY", SubType: "AVAILABLE", AssetCode: asset})
	}
	move := func(key string, from, to uuid.UUID, n int64) ledger.Transfer {
		return ledger.Transfer{IdempotencyKey: key, ReferenceType: "WITHDRAWAL", Postings: []ledger.Posting{
			{AccountID: from, Direction: ledger.DebitDir, Amount: big.NewInt(n)},
			{AccountID: to, Direction: ledger.CreditDir, Amount: big.NewInt(n)},
		}}
	}
	fund := func(user uuid.UUID, n int64, key string) error {
		_, err := led.Post(ctx, move(key, treasury, user, n))
		return err
	}

	// Stage 1: $1,000.00 and 200 simultaneous $10.00 withdrawals.
	user, err := mkUser()
	if err != nil {
		return res, err
	}
	outflow, err := led.CreateAccount(ctx, ledger.AccountSpec{OwnerID: "chaos:" + run, AccountType: "ASSET", SubType: "IN_TRANSIT", AssetCode: asset, AllowNegative: true})
	if err != nil {
		return res, err
	}
	if err := fund(user, 100_000, run+":seed"); err != nil {
		return res, err
	}
	res.DoubleSpend = stage(200, func(i int) error {
		_, err := led.Post(ctx, move(fmt.Sprintf("%s:ds:%d", run, i), user, outflow, 1000))
		return err
	})
	final, err := led.Balance(ctx, user)
	if err != nil {
		return res, err
	}
	ds := &res.DoubleSpend
	ds.Pass = ds.Succeeded == 100 && ds.Rejected == 100 && ds.Errors == 0 && final.Sign() == 0
	ds.Detail = fmt.Sprintf("final balance %s", final)

	// Stage 2: 100 workers x 20 opposing transfers between A and B.
	a, err := mkUser()
	if err != nil {
		return res, err
	}
	b, err := mkUser()
	if err != nil {
		return res, err
	}
	if err := fund(a, 1_000_000, run+":fa"); err != nil {
		return res, err
	}
	if err := fund(b, 1_000_000, run+":fb"); err != nil {
		return res, err
	}
	const workers, per = 100, 20
	res.Deadlock = stage(workers*per, func(i int) error {
		w, k := i/per, i%per
		from, to := a, b
		if (w+k)%2 == 1 {
			from, to = b, a
		}
		rng := rand.New(rand.NewSource(int64(i)))
		_, err := led.Post(ctx, move(fmt.Sprintf("%s:dl:%d", run, i), from, to, int64(1+rng.Intn(100))))
		return err
	})
	ba, _ := led.Balance(ctx, a)
	bb, _ := led.Balance(ctx, b)
	dl := &res.Deadlock
	dl.Pass = dl.Errors == 0 && dl.Deadlocks == 0 && new(big.Int).Add(ba, bb).Int64() == 2_000_000
	dl.Detail = fmt.Sprintf("A+B = %s", new(big.Int).Add(ba, bb))

	res.InvariantsOK = led.VerifyInvariants(ctx) == nil
	res.Pass = ds.Pass && dl.Pass && res.InvariantsOK
	return res, nil
}

// stage fires ops goroutines at once and measures latency and throughput.
// Worker concurrency is bounded by the connection pool, not by this function.
func stage(ops int, fn func(i int) error) Stage {
	var ok, rejected, errs, deadlocks atomic.Int64
	lat := make([]time.Duration, ops)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < ops; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			t0 := time.Now()
			err := fn(i)
			lat[i] = time.Since(t0)
			var pgErr *pgconn.PgError
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, ledger.ErrInsufficientFunds):
				rejected.Add(1)
			default:
				errs.Add(1)
				if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
					deadlocks.Add(1)
				}
			}
		}(i)
	}
	t0 := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(t0)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p99 := lat[(len(lat)*99)/100-1]
	return Stage{Ops: ops, Succeeded: int(ok.Load()), Rejected: int(rejected.Load()), Errors: int(errs.Load()),
		Deadlocks: int(deadlocks.Load()), TPS: float64(ops) / elapsed.Seconds(), P99Millis: float64(p99.Microseconds()) / 1000}
}
