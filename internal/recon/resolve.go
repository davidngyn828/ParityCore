package recon

import (
	"context"
	"fmt"
	"math/big"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/paritycore/paritycore/internal/ledger"
)

func account(m map[string]uuid.UUID, asset, what string) (uuid.UUID, error) {
	id, ok := m[asset]
	if !ok {
		return uuid.Nil, fmt.Errorf("no %s account configured for asset %s", what, asset)
	}
	return id, nil
}

// post appends a two-leg entry inside tx with a deterministic key.
func (e *Engine) post(ctx context.Context, tx pgx.Tx, key, ref string, debit, credit uuid.UUID, amt *big.Int) (uuid.UUID, error) {
	res, err := e.led.PostTx(ctx, tx, ledger.Transfer{IdempotencyKey: key, ReferenceType: ref, Postings: []ledger.Posting{
		{AccountID: debit, Direction: ledger.DebitDir, Amount: amt},
		{AccountID: credit, Direction: ledger.CreditDir, Amount: new(big.Int).Set(amt)},
	}})
	return res.EntryID, err
}

func markExt(ctx context.Context, tx pgx.Tx, id uuid.UUID, status string, tier int, matched *uuid.UUID) error {
	var t, m any
	if tier > 0 {
		t = tier
	}
	if matched != nil {
		m = matched.String()
	}
	_, err := tx.Exec(ctx, `UPDATE external_transactions SET recon_status=$2, match_tier=$3, matched_entry_id=$4 WHERE id=$1`,
		id.String(), status, t, m)
	return err
}

// insertDisc records a discrepancy; inserted=false if it already existed.
func (e *Engine) insertDisc(ctx context.Context, tx pgx.Tx, rep *Report, ext *uuid.UUID, entry *uuid.UUID, typ, status string,
	delta *big.Int, resolution *uuid.UUID) (uuid.UUID, bool, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, false, err
	}
	str := func(u *uuid.UUID) any {
		if u == nil {
			return nil
		}
		return u.String()
	}
	tag, err := tx.Exec(ctx, `INSERT INTO recon_discrepancies (id, external_transaction_id, journal_entry_id, discrepancy_type, status,
			resolution_entry_id, delta, resolved_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7::numeric, CASE WHEN $5 IN ('AUTO_RESOLVED','RESOLVED') THEN now() END)
		ON CONFLICT DO NOTHING`, id.String(), str(ext), str(entry), typ, status, str(resolution), delta.String())
	if err != nil {
		return uuid.Nil, false, err
	}
	if tag.RowsAffected() == 1 {
		rep.Discrepancies[typ]++
		return id, true, nil
	}
	return uuid.Nil, false, nil
}

func alert(ctx context.Context, tx pgx.Tx, severity, kind string, disc uuid.UUID, msg string) error {
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO alerts (id, severity, kind, discrepancy_id, message) VALUES ($1,$2,$3,$4,$5)`,
		id.String(), severity, kind, disc.String(), msg)
	return err
}

func openBreaker(ctx context.Context, tx pgx.Tx, rep *Report, corridor, reason string) error {
	var wasOpen bool
	if err := tx.QueryRow(ctx, `SELECT COALESCE((SELECT open FROM circuit_breakers WHERE corridor=$1), false)`, corridor).Scan(&wasOpen); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO circuit_breakers (corridor, open, reason, opened_at, approved_by)
		VALUES ($1, true, $2, now(), '{}')
		ON CONFLICT (corridor) DO UPDATE SET open = true, reason = EXCLUDED.reason, opened_at = now(),
			approved_by = CASE WHEN circuit_breakers.open THEN circuit_breakers.approved_by ELSE '{}' END`, corridor, reason); err != nil {
		return err
	}
	if !wasOpen {
		rep.BreakersOpened = append(rep.BreakersOpened, corridor)
	}
	return nil
}

// critical flags a break that needs two-person approval: discrepancy, breaker, alert.
func (e *Engine) critical(ctx context.Context, tx pgx.Tx, rep *Report, ext, entry *uuid.UUID, typ, corridor string, delta *big.Int, msg string) error {
	id, inserted, err := e.insertDisc(ctx, tx, rep, ext, entry, typ, "APPROVAL_REQUIRED", delta, nil)
	if err != nil || !inserted {
		return err
	}
	if err := openBreaker(ctx, tx, rep, corridor, msg); err != nil {
		return err
	}
	return alert(ctx, tx, "CRITICAL", "CRITICAL_BREAK", id, msg)
}

func (e *Engine) quarantine(ctx context.Context, x extRec, rep *Report) error {
	suspense, err := account(e.cfg.Suspense, x.Asset, "suspense")
	if err != nil {
		return err
	}
	treasury, err := account(e.cfg.Treasury, x.Asset, "treasury")
	if err != nil {
		return err
	}
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := markExt(ctx, tx, x.ID, "QUARANTINED", 0, nil); err != nil {
		return err
	}
	// The partner moved money twice: park the extra movement in suspense.
	debit, credit, ref := suspense, treasury, "WITHDRAWAL"
	if x.Direction == "IN" {
		debit, credit, ref = treasury, suspense, "DEPOSIT"
	}
	entry, err := e.post(ctx, tx, "recon:"+x.ID.String()+":dup", ref, debit, credit, x.Amount)
	if err != nil {
		return err
	}
	id, inserted, err := e.insertDisc(ctx, tx, rep, &x.ID, nil, "DUPLICATE_SETTLEMENT", "QUARANTINED", x.Amount, &entry)
	if err != nil {
		return err
	}
	if inserted {
		if err := alert(ctx, tx, "HIGH", "REFUND_WORKFLOW", id,
			fmt.Sprintf("duplicate settlement %s (%s %s) parked in suspense; request partner refund", x.Ref, x.Amount, x.Asset)); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (e *Engine) resolveUnmatchedExternal(ctx context.Context, x extRec, rep *Report) error {
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := markExt(ctx, tx, x.ID, "UNMATCHED", 0, nil); err != nil {
		return err
	}
	if x.Direction == "IN" { // ghost external credit: park in suspense so treasury matches the bank
		treasury, err := account(e.cfg.Treasury, x.Asset, "treasury")
		if err != nil {
			return err
		}
		suspense, err := account(e.cfg.Suspense, x.Asset, "suspense")
		if err != nil {
			return err
		}
		entry, err := e.post(ctx, tx, "recon:"+x.ID.String()+":ghost", "DEPOSIT", treasury, suspense, x.Amount)
		if err != nil {
			return err
		}
		id, inserted, err := e.insertDisc(ctx, tx, rep, &x.ID, nil, "GHOST_CREDIT", "AUTO_RESOLVED", x.Amount, &entry)
		if err != nil {
			return err
		}
		if inserted {
			if err := alert(ctx, tx, "HIGH", "GHOST_CREDIT", id,
				fmt.Sprintf("unattributed credit %s %s (ref %s) held in suspense; manual attribution required", x.Amount, x.Asset, x.Ref)); err != nil {
				return err
			}
		}
		return tx.Commit(ctx)
	}
	// Unmatched debit at the partner: needs a human.
	if err := e.critical(ctx, tx, rep, &x.ID, nil, "CRITICAL_BREAK", x.Partner, x.Amount,
		fmt.Sprintf("unmatched partner debit %s (%s %s)", x.Ref, x.Amount, x.Asset)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (e *Engine) resolveMatched(ctx context.Context, x extRec, c candidate, tier int, rep *Report) error {
	lag := c.State == "RESERVED"
	if lag { // partner settled but we still show LOCKED: finalize the saga (idempotent)
		if err := e.orch.Settle(ctx, c.SagaID); err != nil {
			return err
		}
	}
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := markExt(ctx, tx, x.ID, "MATCHED", tier, &c.Reservation); err != nil {
		return err
	}
	if lag {
		var settlement uuid.UUID
		var s string
		if err := tx.QueryRow(ctx, `SELECT settlement_entry_id::text FROM sagas WHERE id=$1`, c.SagaID.String()).Scan(&s); err != nil {
			return err
		}
		settlement, _ = uuid.Parse(s)
		if _, _, err := e.insertDisc(ctx, tx, rep, &x.ID, nil, "IN_TRANSIT_LAG", "AUTO_RESOLVED", new(big.Int), &settlement); err != nil {
			return err
		}
	}

	variance := new(big.Int).Sub(x.Amount, c.Amount) // >0: partner charged more than we recorded
	if variance.Sign() == 0 {
		return tx.Commit(ctx)
	}
	abs := new(big.Int).Abs(variance)
	tol := e.cfg.Tolerance[x.Asset]
	if tol != nil && abs.Cmp(tol) <= 0 {
		fv, err := account(e.cfg.FeeVariance, x.Asset, "fee variance")
		if err != nil {
			return err
		}
		debit, credit := fv, c.Treasury
		if variance.Sign() < 0 {
			debit, credit = c.Treasury, fv
		}
		entry, err := e.post(ctx, tx, "recon:"+x.ID.String()+":variance", "FEE_ADJUSTMENT", debit, credit, abs)
		if err != nil {
			return err
		}
		if _, _, err := e.insertDisc(ctx, tx, rep, &x.ID, nil, "FEE_VARIANCE", "AUTO_RESOLVED", variance, &entry); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if err := e.critical(ctx, tx, rep, &x.ID, nil, "CRITICAL_BREAK", c.Corridor, variance,
		fmt.Sprintf("variance %s %s on %s exceeds tolerance", variance, x.Asset, x.Ref)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// flagUnmatchedInternal flags settled payouts the partner never reported.
func (e *Engine) flagUnmatchedInternal(ctx context.Context, rep *Report) error {
	rows, err := e.pool.Query(ctx, `SELECT s.id::text, s.reservation_entry_id::text, s.amount::text, s.corridor, s.asset_code
		  FROM sagas s
		 WHERE s.state = 'SETTLED' AND s.updated_at <= now() - make_interval(secs => $1::float8)
		   AND NOT EXISTS (SELECT 1 FROM external_transactions m
		                    WHERE m.matched_entry_id = s.reservation_entry_id AND m.recon_status = 'MATCHED')
		 ORDER BY s.created_at`, e.cfg.DroppedGrace.Seconds())
	if err != nil {
		return err
	}
	type item struct {
		saga, entry, corridor, asset string
		amount                       *big.Int
	}
	var items []item
	for rows.Next() {
		var it item
		var amt string
		if err := rows.Scan(&it.saga, &it.entry, &amt, &it.corridor, &it.asset); err != nil {
			rows.Close()
			return err
		}
		it.amount, _ = new(big.Int).SetString(amt, 10)
		items = append(items, it)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, it := range items {
		entry, _ := uuid.Parse(it.entry)
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			return err
		}
		if err := e.critical(ctx, tx, rep, nil, &entry, "UNMATCHED_INTERNAL", it.corridor, it.amount,
			fmt.Sprintf("payout %s (%s %s) settled internally but absent from partner statements", it.saga, it.amount, it.asset)); err != nil {
			tx.Rollback(ctx) //nolint:errcheck
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}
