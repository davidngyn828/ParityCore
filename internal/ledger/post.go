package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var maxAmount = new(big.Int).Sub(new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil), big.NewInt(1))

type lockedAccount struct {
	balance       *big.Int
	debitNormal   bool
	asset         string
	allowNegative bool
}

// Post appends a balanced journal entry atomically. Account rows are locked in
// ascending id order (deadlock-free); solvency is checked on net deltas while
// the locks are held; a repeated idempotency key replays the stored result.
func (s *Service) Post(ctx context.Context, t Transfer) (Result, error) {
	if err := validate(t); err != nil {
		return Result{}, err
	}
	tx, err := s.pool.Begin(ctx) // READ COMMITTED + explicit row locks
	if err != nil {
		return Result{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	res, err := s.PostTx(ctx, tx, t)
	if err != nil {
		return Result{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Result{}, err
	}
	return res, nil
}

// PostTx is Post inside a caller-owned READ COMMITTED transaction, so that a
// posting can commit atomically with other writes (e.g. a saga and its outbox
// event). The caller commits or rolls back.
func (s *Service) PostTx(ctx context.Context, tx pgx.Tx, t Transfer) (Result, error) {
	if err := validate(t); err != nil {
		return Result{}, err
	}
	hash := hashTransfer(t)

	// 1. Claim the idempotency key. A concurrent claimant blocks here until the
	// first transaction finishes, then sees its committed row.
	tag, err := tx.Exec(ctx, `INSERT INTO api_idempotency (key, request_hash, response_status, response_body)
		VALUES ($1, $2, 0, '{}') ON CONFLICT (key) DO NOTHING`, t.IdempotencyKey, hash)
	if err != nil {
		return Result{}, err
	}
	if tag.RowsAffected() == 0 {
		var storedHash string
		var body []byte
		if err := tx.QueryRow(ctx, `SELECT request_hash, response_body FROM api_idempotency WHERE key = $1`,
			t.IdempotencyKey).Scan(&storedHash, &body); err != nil {
			return Result{}, err
		}
		if storedHash != hash {
			return Result{}, ErrIdempotencyConflict
		}
		var resp struct {
			EntryID uuid.UUID `json:"entry_id"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return Result{}, err
		}
		return Result{EntryID: resp.EntryID, Replayed: true}, nil
	}

	// 2. Lock balances in deterministic ascending order.
	accts, err := lockAccounts(ctx, tx, t.Postings)
	if err != nil {
		return Result{}, err
	}

	// 3. Balance per asset and net delta per account.
	perAsset := map[string]*big.Int{}
	deltas := map[uuid.UUID]*big.Int{}
	for _, p := range t.Postings {
		a := accts[p.AccountID]
		signed := new(big.Int).Set(p.Amount)
		if p.Direction == CreditDir {
			signed.Neg(signed)
		}
		if perAsset[a.asset] == nil {
			perAsset[a.asset] = new(big.Int)
		}
		perAsset[a.asset].Add(perAsset[a.asset], signed) // debit +, credit -

		d := new(big.Int).Set(p.Amount)
		if (p.Direction == DebitDir) != a.debitNormal {
			d.Neg(d)
		}
		if deltas[p.AccountID] == nil {
			deltas[p.AccountID] = new(big.Int)
		}
		deltas[p.AccountID].Add(deltas[p.AccountID], d)
	}
	for _, sum := range perAsset {
		if sum.Sign() != 0 {
			return Result{}, ErrUnbalanced
		}
	}

	// 4. Solvency inside the lock.
	newBalance := map[uuid.UUID]*big.Int{}
	for id, d := range deltas {
		a := accts[id]
		nb := new(big.Int).Add(a.balance, d)
		if nb.Sign() < 0 && !a.allowNegative {
			return Result{}, fmt.Errorf("%w: account %s", ErrInsufficientFunds, id)
		}
		newBalance[id] = nb
	}

	// 5. Append the entry, postings and POSTED event; update balances.
	entryID, err := uuid.NewV7()
	if err != nil {
		return Result{}, err
	}
	var reverses any
	if t.ReversesEntryID != nil {
		reverses = t.ReversesEntryID.String()
	}
	if _, err := tx.Exec(ctx, `INSERT INTO journal_entries (id, idempotency_key, reference_type, reverses_entry_id)
		VALUES ($1,$2,$3,$4)`, entryID.String(), t.IdempotencyKey, t.ReferenceType, reverses); err != nil {
		return Result{}, err
	}
	for _, p := range t.Postings {
		pid, err := uuid.NewV7()
		if err != nil {
			return Result{}, err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO postings (id, journal_entry_id, account_id, direction, amount, asset_code)
			VALUES ($1,$2,$3,$4,$5::numeric,$6)`, pid.String(), entryID.String(), p.AccountID.String(),
			string(p.Direction), p.Amount.String(), accts[p.AccountID].asset); err != nil {
			return Result{}, err
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO entry_events (journal_entry_id, status) VALUES ($1,'POSTED')`, entryID.String()); err != nil {
		return Result{}, err
	}
	for id, nb := range newBalance {
		if _, err := tx.Exec(ctx, `UPDATE account_balances SET posted_balance = $2::numeric, updated_at = now() WHERE account_id = $1`,
			id.String(), nb.String()); err != nil {
			return Result{}, err
		}
	}

	body, _ := json.Marshal(map[string]string{"entry_id": entryID.String()})
	if _, err := tx.Exec(ctx, `UPDATE api_idempotency SET response_status = 201, response_body = $2 WHERE key = $1`,
		t.IdempotencyKey, body); err != nil {
		return Result{}, err
	}
	return Result{EntryID: entryID}, nil
}

func validate(t Transfer) error {
	if t.IdempotencyKey == "" {
		return errors.New("idempotency key required")
	}
	if t.ReferenceType == "" {
		return errors.New("reference type required")
	}
	for _, p := range t.Postings {
		if p.Amount == nil || p.Amount.Sign() <= 0 || p.Amount.Cmp(maxAmount) > 0 {
			return ErrInvalidAmount
		}
		if p.Direction != DebitDir && p.Direction != CreditDir {
			return fmt.Errorf("invalid direction %q", p.Direction)
		}
	}
	if len(t.Postings) < 2 {
		return ErrUnbalanced
	}
	return nil
}

func hashTransfer(t Transfer) string {
	lines := make([]string, 0, len(t.Postings))
	for _, p := range t.Postings {
		lines = append(lines, fmt.Sprintf("%s|%s|%s", p.AccountID, p.Direction, p.Amount))
	}
	sort.Strings(lines)
	rev := ""
	if t.ReversesEntryID != nil {
		rev = t.ReversesEntryID.String()
	}
	sum := sha256.Sum256([]byte(t.ReferenceType + "\n" + rev + "\n" + strings.Join(lines, "\n")))
	return hex.EncodeToString(sum[:])
}
