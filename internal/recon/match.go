package recon

import (
	"context"
	"math/big"
	"time"

	"github.com/google/uuid"
)

type candidate struct {
	SagaID, Reservation, Treasury uuid.UUID
	State, Corridor               string
	Amount                        *big.Int
	CreatedAt                     time.Time
}

const candidateSQL = `
SELECT s.id::text, s.state, s.amount::text, s.reservation_entry_id::text, s.treasury_account_id::text, s.corridor, s.created_at
  FROM sagas s
  JOIN journal_entries je ON je.id = s.reservation_entry_id
 WHERE s.state IN ('RESERVED', 'SETTLED') AND s.asset_code = $1
   AND NOT EXISTS (SELECT 1 FROM external_transactions m
                    WHERE m.matched_entry_id = s.reservation_entry_id AND m.recon_status = 'MATCHED')`

func (e *Engine) queryCandidates(ctx context.Context, sql string, args ...any) ([]candidate, error) {
	rows, err := e.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []candidate
	for rows.Next() {
		var c candidate
		var id, amt, res, tr string
		if err := rows.Scan(&id, &c.State, &amt, &res, &tr, &c.Corridor, &c.CreatedAt); err != nil {
			return nil, err
		}
		c.SagaID, _ = uuid.Parse(id)
		c.Reservation, _ = uuid.Parse(res)
		c.Treasury, _ = uuid.Parse(tr)
		c.Amount, _ = new(big.Int).SetString(amt, 10)
		out = append(out, c)
	}
	return out, rows.Err()
}

// match runs tier 1 (reference + asset) then tier 2 (amount within tolerance
// and time window, best 1:1 candidate).
func (e *Engine) match(ctx context.Context, x extRec) (*candidate, int, error) {
	refs := []string{x.Ref}
	if x.Idem != nil {
		refs = append(refs, *x.Idem)
	}
	t1, err := e.queryCandidates(ctx, candidateSQL+` AND (s.id::text = ANY($2::text[]) OR je.idempotency_key = ANY($2::text[]))
		ORDER BY s.created_at LIMIT 1`, x.Asset, refs)
	if err != nil {
		return nil, 0, err
	}
	if len(t1) > 0 {
		return &t1[0], 1, nil
	}

	tol := e.cfg.Tolerance[x.Asset]
	if tol == nil {
		tol = new(big.Int)
	}
	t2, err := e.queryCandidates(ctx, candidateSQL+` AND abs(s.amount - $2::numeric) <= $3::numeric ORDER BY s.created_at`,
		x.Asset, x.Amount.String(), tol.String())
	if err != nil {
		return nil, 0, err
	}
	var best *candidate
	var bestGap *big.Int
	var bestDT time.Duration
	for i := range t2 {
		c := &t2[i]
		if !e.withinWindow(x.Asset, c.CreatedAt, x.At) {
			continue
		}
		gap := new(big.Int).Abs(new(big.Int).Sub(c.Amount, x.Amount))
		dt := x.At.Sub(c.CreatedAt)
		if dt < 0 {
			dt = -dt
		}
		if best == nil || gap.Cmp(bestGap) < 0 || (gap.Cmp(bestGap) == 0 && dt < bestDT) {
			best, bestGap, bestDT = c, gap, dt
		}
	}
	if best != nil {
		return best, 2, nil
	}
	return nil, 0, nil
}

func (e *Engine) withinWindow(asset string, a, b time.Time) bool {
	if e.cfg.Class[asset] == "CRYPTO" {
		d := b.Sub(a)
		if d < 0 {
			d = -d
		}
		return d <= e.cfg.CryptoWindow
	}
	return businessDaysBetween(a, b) <= e.cfg.FiatBusinessDays
}

// businessDaysBetween counts weekdays in (earlier date, later date].
func businessDaysBetween(a, b time.Time) int {
	if b.Before(a) {
		a, b = b, a
	}
	a, b = a.UTC(), b.UTC()
	day := time.Date(a.Year(), a.Month(), a.Day(), 0, 0, 0, 0, time.UTC)
	end := time.Date(b.Year(), b.Month(), b.Day(), 0, 0, 0, 0, time.UTC)
	n := 0
	for day.Before(end) {
		day = day.AddDate(0, 0, 1)
		if wd := day.Weekday(); wd != time.Saturday && wd != time.Sunday {
			n++
		}
	}
	return n
}
