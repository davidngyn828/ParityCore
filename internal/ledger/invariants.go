package ledger

import (
	"context"
	"fmt"
)

// VerifyInvariants checks the ledger's global truths:
//  1. for every asset, SUM(debit postings) == SUM(credit postings);
//  2. every account_balances.posted_balance equals the balance derived from postings.
func (s *Service) VerifyInvariants(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `
		SELECT asset_code,
		       SUM(amount) FILTER (WHERE direction = 'DEBIT')::text,
		       SUM(amount) FILTER (WHERE direction = 'CREDIT')::text
		  FROM postings GROUP BY asset_code
		HAVING COALESCE(SUM(amount) FILTER (WHERE direction = 'DEBIT'), 0)
		    <> COALESCE(SUM(amount) FILTER (WHERE direction = 'CREDIT'), 0)`)
	if err != nil {
		return err
	}
	var problems []string
	for rows.Next() {
		var asset string
		var d, c *string
		if err := rows.Scan(&asset, &d, &c); err != nil {
			rows.Close()
			return err
		}
		problems = append(problems, fmt.Sprintf("asset %s: debits %v != credits %v", asset, deref(d), deref(c)))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	rows, err = s.pool.Query(ctx, `
		SELECT a.id::text, b.posted_balance::text, COALESCE(SUM(
		         CASE WHEN (p.direction = 'DEBIT') = (a.account_type IN ('ASSET','EXPENSE')) THEN p.amount ELSE -p.amount END), 0)::text
		  FROM accounts a
		  JOIN account_balances b ON b.account_id = a.id
		  LEFT JOIN postings p ON p.account_id = a.id
		 GROUP BY a.id, b.posted_balance
		HAVING b.posted_balance <> COALESCE(SUM(
		         CASE WHEN (p.direction = 'DEBIT') = (a.account_type IN ('ASSET','EXPENSE')) THEN p.amount ELSE -p.amount END), 0)`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, stored, derived string
		if err := rows.Scan(&id, &stored, &derived); err != nil {
			return err
		}
		problems = append(problems, fmt.Sprintf("account %s: stored balance %s != derived %s", id, stored, derived))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(problems) > 0 {
		return fmt.Errorf("ledger invariants violated: %v", problems)
	}
	return nil
}

func deref(s *string) string {
	if s == nil {
		return "0"
	}
	return *s
}
