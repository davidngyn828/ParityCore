// Package ledger implements the double-entry posting engine.
//
// Balance convention: account_balances.posted_balance is the account's
// natural balance. Debit-normal accounts (ASSET, EXPENSE) grow on DEBIT; all
// other types (LIABILITY, EQUITY, REVENUE, SUSPENSE) grow on CREDIT.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Direction string

const (
	DebitDir  Direction = "DEBIT"
	CreditDir Direction = "CREDIT"
)

type Posting struct {
	AccountID uuid.UUID
	Direction Direction
	Amount    *big.Int
}

type Transfer struct {
	IdempotencyKey  string
	ReferenceType   string
	ReversesEntryID *uuid.UUID
	Postings        []Posting
}

type Result struct {
	EntryID  uuid.UUID
	Replayed bool
}

type AccountSpec struct {
	OwnerID       string
	AccountType   string
	SubType       string
	AssetCode     string
	AllowNegative bool
}

type Service struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

// CreateAccount provisions an account (UUIDv7) with a zero balance row.
func (s *Service) CreateAccount(ctx context.Context, spec AccountSpec) (uuid.UUID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if _, err := tx.Exec(ctx, `INSERT INTO accounts (id, owner_id, account_type, sub_type, asset_code, allow_negative)
		VALUES ($1,$2,$3,$4,$5,$6)`, id.String(), spec.OwnerID, spec.AccountType, spec.SubType, spec.AssetCode, spec.AllowNegative); err != nil {
		return uuid.Nil, fmt.Errorf("create account: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO account_balances (account_id) VALUES ($1)`, id.String()); err != nil {
		return uuid.Nil, err
	}
	return id, tx.Commit(ctx)
}

// Balance returns the account's posted (natural) balance.
func (s *Service) Balance(ctx context.Context, id uuid.UUID) (*big.Int, error) {
	var txt string
	err := s.pool.QueryRow(ctx, `SELECT posted_balance::text FROM account_balances WHERE account_id = $1`, id.String()).Scan(&txt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAccountNotFound
	}
	if err != nil {
		return nil, err
	}
	n, ok := new(big.Int).SetString(txt, 10)
	if !ok {
		return nil, fmt.Errorf("bad balance %q", txt)
	}
	return n, nil
}
