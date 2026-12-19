package ledger

import (
	"context"
	"math/big"
	"time"

	"github.com/google/uuid"
)

type StatementLine struct {
	EntryID       uuid.UUID
	Direction     Direction
	Amount        *big.Int
	Running       *big.Int // account's natural balance after this posting
	ReferenceType string
	At            time.Time
}

// Statement returns the account's postings in order with running balances.
// Posting ids are UUIDv7, so ordering by id is chronological.
func (s *Service) Statement(ctx context.Context, id uuid.UUID) ([]StatementLine, error) {
	if _, err := s.Balance(ctx, id); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT p.journal_entry_id::text, p.direction, p.amount::text, je.reference_type, p.created_at,
		       (SUM(CASE WHEN (p.direction = 'DEBIT') = (a.account_type IN ('ASSET','EXPENSE')) THEN p.amount ELSE -p.amount END)
		          OVER (ORDER BY p.id))::text
		  FROM postings p
		  JOIN journal_entries je ON je.id = p.journal_entry_id
		  JOIN accounts a ON a.id = p.account_id
		 WHERE p.account_id = $1
		 ORDER BY p.id`, id.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StatementLine
	for rows.Next() {
		var l StatementLine
		var eid, dir, amt, run string
		if err := rows.Scan(&eid, &dir, &amt, &l.ReferenceType, &l.At, &run); err != nil {
			return nil, err
		}
		l.EntryID, _ = uuid.Parse(eid)
		l.Direction = Direction(dir)
		l.Amount, _ = new(big.Int).SetString(amt, 10)
		l.Running, _ = new(big.Int).SetString(run, 10)
		out = append(out, l)
	}
	return out, rows.Err()
}
