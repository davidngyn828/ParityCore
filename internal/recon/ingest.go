package recon

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Ingest stores normalized records for a partner statement batch in one
// transaction. Re-ingesting a batch id inserts nothing. Returns rows inserted.
func Ingest(ctx context.Context, pool *pgxpool.Pool, partnerID, batchID string, recs []Record) (int, error) {
	if partnerID == "" || batchID == "" {
		return 0, errors.New("partner_id and batch_id are required")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	inserted := 0
	for i, r := range recs {
		id, err := uuid.NewV7()
		if err != nil {
			return 0, err
		}
		raw := r.Raw
		if len(raw) == 0 {
			raw = []byte(`{}`)
		}
		tag, err := tx.Exec(ctx, `INSERT INTO external_transactions
			(id, partner_id, external_ref, idempotency_ref, asset_code, amount, fee_amount, settled_at, raw_payload, direction, batch_id, line_no)
			VALUES ($1,$2,$3,$4,$5,$6::numeric,$7::numeric,$8,$9,$10,$11,$12)
			ON CONFLICT (batch_id, line_no) WHERE batch_id IS NOT NULL DO NOTHING`,
			id.String(), partnerID, r.ExternalRef, r.IdempotencyRef, r.Asset, r.Amount.String(), r.Fee.String(),
			r.SettledAt, raw, r.Direction, batchID, i+1)
		if err != nil {
			return 0, err
		}
		inserted += int(tag.RowsAffected())
	}
	return inserted, tx.Commit(ctx)
}
