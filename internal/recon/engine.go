package recon

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/saga"
)

// AdvisoryLockKey serializes reconciliation runs across processes.
const AdvisoryLockKey = 727274001

var (
	ErrRunInProgress  = errors.New("recon: another reconciliation run is in progress")
	ErrBreakerNotOpen = errors.New("recon: circuit breaker is not open")
)

// Config wires the engine to its system accounts and thresholds. Maps are keyed
// by asset code. Convention: external partner_id == rail name == sagas.corridor.
type Config struct {
	Treasury, Suspense, FeeVariance map[string]uuid.UUID
	Tolerance                       map[string]*big.Int // max variance auto-resolved
	Class                           map[string]string   // FIAT | CRYPTO
	CryptoWindow                    time.Duration       // tier-2 window for crypto
	FiatBusinessDays                int                 // tier-2 window for fiat
	DroppedGrace                    time.Duration       // wait before flagging settled payouts missing from statements
}

// DefaultTolerance: FIAT $0.50 (5*10^(scale-1) minor units); CRYPTO 0.0001 units (10^(scale-4)).
func DefaultTolerance(class string, scale int) *big.Int {
	ten := big.NewInt(10)
	switch {
	case class == "FIAT" && scale >= 1:
		return new(big.Int).Mul(big.NewInt(5), new(big.Int).Exp(ten, big.NewInt(int64(scale-1)), nil))
	case class == "CRYPTO" && scale >= 4:
		return new(big.Int).Exp(ten, big.NewInt(int64(scale-4)), nil)
	}
	return new(big.Int)
}

// Bootstrap finds or creates the per-asset system accounts and derives
// tolerances from the assets table.
func Bootstrap(ctx context.Context, led *ledger.Service, pool *pgxpool.Pool) (Config, error) {
	cfg := Config{Treasury: map[string]uuid.UUID{}, Suspense: map[string]uuid.UUID{}, FeeVariance: map[string]uuid.UUID{},
		Tolerance: map[string]*big.Int{}, Class: map[string]string{}, CryptoWindow: 15 * time.Minute, FiatBusinessDays: 3}
	rows, err := pool.Query(ctx, `SELECT code, asset_class, scale FROM assets ORDER BY code`)
	if err != nil {
		return cfg, err
	}
	type asset struct {
		code, class string
		scale       int
	}
	var assets []asset
	for rows.Next() {
		var a asset
		if err := rows.Scan(&a.code, &a.class, &a.scale); err != nil {
			rows.Close()
			return cfg, err
		}
		assets = append(assets, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return cfg, err
	}
	for _, a := range assets {
		var err error
		if cfg.Treasury[a.code], err = led.EnsureSystemAccount(ctx, "system:TREASURY", "ASSET", "AVAILABLE", a.code); err != nil {
			return cfg, err
		}
		if cfg.Suspense[a.code], err = led.EnsureSystemAccount(ctx, "system:SUSPENSE_UNALLOCATED", "SUSPENSE", "AVAILABLE", a.code); err != nil {
			return cfg, err
		}
		if cfg.FeeVariance[a.code], err = led.EnsureSystemAccount(ctx, "system:FEE_VARIANCE_EXPENSE", "EXPENSE", "AVAILABLE", a.code); err != nil {
			return cfg, err
		}
		cfg.Tolerance[a.code] = DefaultTolerance(a.class, a.scale)
		cfg.Class[a.code] = a.class
	}
	return cfg, nil
}

type Engine struct {
	pool *pgxpool.Pool
	led  *ledger.Service
	orch *saga.Orchestrator
	cfg  Config
}

func NewEngine(pool *pgxpool.Pool, led *ledger.Service, orch *saga.Orchestrator, cfg Config) *Engine {
	return &Engine{pool: pool, led: led, orch: orch, cfg: cfg}
}

// Report summarizes one run.
type Report struct {
	Processed      int            `json:"processed"`
	Tier1          int            `json:"tier1_matched"`
	Tier2          int            `json:"tier2_matched"`
	Quarantined    int            `json:"quarantined_duplicates"`
	Unmatched      int            `json:"unmatched_external"`
	Discrepancies  map[string]int `json:"discrepancies"` // type -> created this run
	BreakersOpened []string       `json:"breakers_opened"`
}

type extRec struct {
	ID        uuid.UUID
	Partner   string
	Ref       string
	Idem      *string
	Asset     string
	Amount    *big.Int
	At        time.Time
	Direction string
	Seq       int64
}

// Run classifies every NEW external transaction, then flags settled internal
// payouts the partner never reported. Safe to re-run: processed records are
// never revisited and every posting uses a deterministic idempotency key.
func (e *Engine) Run(ctx context.Context) (Report, error) {
	rep := Report{Discrepancies: map[string]int{}}
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		return rep, err
	}
	defer conn.Release()
	var got bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, int64(AdvisoryLockKey)).Scan(&got); err != nil {
		return rep, err
	}
	if !got {
		return rep, ErrRunInProgress
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, int64(AdvisoryLockKey)) //nolint:errcheck

	exts, err := e.loadNew(ctx)
	if err != nil {
		return rep, err
	}
	for _, x := range exts {
		if err := e.processOne(ctx, x, &rep); err != nil {
			return rep, fmt.Errorf("external %s (%s): %w", x.ID, x.Ref, err)
		}
		rep.Processed++
	}
	if err := e.flagUnmatchedInternal(ctx, &rep); err != nil {
		return rep, err
	}
	return rep, nil
}

func (e *Engine) loadNew(ctx context.Context) ([]extRec, error) {
	rows, err := e.pool.Query(ctx, `SELECT id::text, partner_id, external_ref, idempotency_ref, asset_code, amount::text,
		settled_at, direction, seq FROM external_transactions WHERE recon_status = 'NEW' ORDER BY seq`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []extRec
	for rows.Next() {
		var x extRec
		var id, amt string
		if err := rows.Scan(&id, &x.Partner, &x.Ref, &x.Idem, &x.Asset, &amt, &x.At, &x.Direction, &x.Seq); err != nil {
			return nil, err
		}
		x.ID, _ = uuid.Parse(id)
		x.Amount, _ = new(big.Int).SetString(amt, 10)
		out = append(out, x)
	}
	return out, rows.Err()
}

func (e *Engine) processOne(ctx context.Context, x extRec, rep *Report) error {
	dup, err := e.isDuplicate(ctx, x)
	if err != nil {
		return err
	}
	if dup {
		rep.Quarantined++
		return e.quarantine(ctx, x, rep)
	}
	if x.Direction == "OUT" {
		c, tier, err := e.match(ctx, x)
		if err != nil {
			return err
		}
		if c != nil {
			if tier == 1 {
				rep.Tier1++
			} else {
				rep.Tier2++
			}
			return e.resolveMatched(ctx, x, *c, tier, rep)
		}
	}
	rep.Unmatched++
	return e.resolveUnmatchedExternal(ctx, x, rep)
}

func (e *Engine) isDuplicate(ctx context.Context, x extRec) (bool, error) {
	if x.Idem == nil {
		return false, nil
	}
	var dup bool
	err := e.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM external_transactions o
		WHERE o.partner_id = $1 AND o.idempotency_ref = $2 AND o.seq < $3)`, x.Partner, *x.Idem, x.Seq).Scan(&dup)
	return dup, err
}
