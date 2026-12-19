package ledger

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// EnsureSystemAccount returns the id of the system account for (owner, asset,
// subType), creating it (allow_negative = true) on first use. Safe under
// concurrency: the unique index makes racing creators converge on one row.
func (s *Service) EnsureSystemAccount(ctx context.Context, owner, accountType, subType, asset string) (uuid.UUID, error) {
	if !strings.HasPrefix(owner, "system:") {
		return uuid.Nil, fmt.Errorf("system accounts must have an owner starting with \"system:\", got %q", owner)
	}
	find := func() (uuid.UUID, error) {
		var txt string
		err := s.pool.QueryRow(ctx, `SELECT id::text FROM accounts WHERE owner_id=$1 AND asset_code=$2 AND sub_type=$3`,
			owner, asset, subType).Scan(&txt)
		if err != nil {
			return uuid.Nil, err
		}
		return uuid.Parse(txt)
	}
	if id, err := find(); err == nil {
		return id, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, err
	}
	id, err := s.CreateAccount(ctx, AccountSpec{OwnerID: owner, AccountType: accountType, SubType: subType, AssetCode: asset, AllowNegative: true})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return find()
	}
	return id, err
}
