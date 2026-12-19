package ledger

import "errors"

var (
	ErrInsufficientFunds   = errors.New("INSUFFICIENT_FUNDS")
	ErrIdempotencyConflict = errors.New("IDEMPOTENCY_CONFLICT: key reused with a different payload")
	ErrInvalidAmount       = errors.New("INVALID_AMOUNT: must be an integer between 1 and 10^38-1")
	ErrUnbalanced          = errors.New("UNBALANCED: debits must equal credits per asset, with at least two postings")
	ErrAccountNotFound     = errors.New("ACCOUNT_NOT_FOUND")
)
