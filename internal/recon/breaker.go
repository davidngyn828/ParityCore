package recon

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ApproveBreak records approver on an open breaker; the second distinct
// approver closes it (two-person rule). Returns whether the breaker closed.
func ApproveBreak(ctx context.Context, pool *pgxpool.Pool, corridor, approver string) (bool, error) {
	if approver == "" {
		return false, errors.New("approver is required")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	var open bool
	var approvers []string
	err = tx.QueryRow(ctx, `SELECT open, approved_by FROM circuit_breakers WHERE corridor = $1 FOR UPDATE`, corridor).Scan(&open, &approvers)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !open) {
		return false, ErrBreakerNotOpen
	}
	if err != nil {
		return false, err
	}
	seen := false
	for _, a := range approvers {
		if a == approver {
			seen = true
		}
	}
	if !seen {
		approvers = append(approvers, approver)
	}
	closed := len(approvers) >= 2
	if _, err := tx.Exec(ctx, `UPDATE circuit_breakers SET approved_by = $2, open = $3 WHERE corridor = $1`, corridor, approvers, !closed); err != nil {
		return false, err
	}
	return closed, tx.Commit(ctx)
}
