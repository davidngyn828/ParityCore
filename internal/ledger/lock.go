package ledger

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// lockAccounts locks the account_balances rows for every account touched by the
// postings, in ascending account_id order. A single global acquisition order
// makes cyclic lock waits (deadlocks) impossible between concurrent posts.
func lockAccounts(ctx context.Context, tx pgx.Tx, postings []Posting) (map[uuid.UUID]*lockedAccount, error) {
	seen := map[uuid.UUID]bool{}
	var ids []uuid.UUID
	for _, p := range postings {
		if !seen[p.AccountID] {
			seen[p.AccountID] = true
			ids = append(ids, p.AccountID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	strs := make([]string, len(ids))
	for i, id := range ids {
		strs[i] = id.String()
	}

	rows, err := tx.Query(ctx, `
		SELECT b.account_id::text, b.posted_balance::text, a.account_type, a.asset_code, a.allow_negative
		  FROM account_balances b
		  JOIN accounts a ON a.id = b.account_id
		 WHERE b.account_id = ANY($1::uuid[])
		 ORDER BY b.account_id ASC
		   FOR UPDATE OF b`, strs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[uuid.UUID]*lockedAccount, len(ids))
	for rows.Next() {
		var idTxt, balTxt, typ, asset string
		var allowNeg bool
		if err := rows.Scan(&idTxt, &balTxt, &typ, &asset, &allowNeg); err != nil {
			return nil, err
		}
		id, err := uuid.Parse(idTxt)
		if err != nil {
			return nil, err
		}
		bal, ok := new(big.Int).SetString(balTxt, 10)
		if !ok {
			return nil, fmt.Errorf("bad balance %q", balTxt)
		}
		out[id] = &lockedAccount{balance: bal, debitNormal: typ == "ASSET" || typ == "EXPENSE", asset: asset, allowNegative: allowNeg}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) != len(ids) {
		return nil, ErrAccountNotFound
	}
	return out, nil
}
