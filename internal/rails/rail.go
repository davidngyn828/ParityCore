// Package rails defines the external payout rail abstraction (bank / chain
// custody) that sagas call, plus mock implementations.
package rails

import (
	"context"
	"errors"
	"math/big"
)

type Status string

const (
	StatusSettled  Status = "SETTLED"
	StatusRejected Status = "REJECTED"
	StatusPending  Status = "PENDING"
	StatusNotFound Status = "NOT_FOUND"
)

var (
	// ErrRejected is a definite failure: the rail will never execute this ref.
	ErrRejected = errors.New("rail: payout rejected")
	// ErrTimeout is ambiguous: the payout may or may not have executed.
	ErrTimeout = errors.New("rail: timeout")
)

type PayoutRequest struct {
	Ref         string // idempotency reference (saga id)
	Asset       string
	Destination string
	Amount      *big.Int
}

// Rail is an external settlement partner. Payout must be idempotent per Ref.
type Rail interface {
	Payout(ctx context.Context, r PayoutRequest) error
	Status(ctx context.Context, ref string) (Status, error)
}
