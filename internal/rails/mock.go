package rails

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Outcome int

const (
	OutcomeSettle          Outcome = iota // money moves, caller sees success
	OutcomeReject                         // nothing moves, definite failure
	OutcomeTimeoutExecuted                // money moves, caller sees a timeout
	OutcomeTimeoutLost                    // nothing moves, caller sees a timeout
)

type MockOptions struct {
	Latency     time.Duration // 0 = rail default
	RejectRate  float64       // probability of OutcomeReject
	TimeoutRate float64       // probability of a timeout (executed or lost, 50/50)
	Seed        int64
	// Decide overrides the random outcome. attempt is 1-based per ref.
	Decide func(ref string, attempt int) Outcome
	// Hook runs at the start of every Payout call (tests probe DB locks here).
	Hook func(ctx context.Context, r PayoutRequest)
	// StatusErr makes Status fail (simulates the partner status API being down).
	StatusErr error
}

// MockRail simulates an external partner with configurable latency and failures.
type MockRail struct {
	name string
	opts MockOptions

	mu       sync.Mutex
	rng      *rand.Rand
	attempts map[string]int
	executed map[string]int
	rejected map[string]bool
}

// NewFiatRail simulates a bank rail (default latency 20ms).
func NewFiatRail(o MockOptions) *MockRail { return newMock("fiat", 20*time.Millisecond, o) }

// NewCryptoCustody simulates a custody/chain RPC (default latency 50ms).
func NewCryptoCustody(o MockOptions) *MockRail { return newMock("crypto", 50*time.Millisecond, o) }

func newMock(name string, defLatency time.Duration, o MockOptions) *MockRail {
	if o.Latency == 0 {
		o.Latency = defLatency
	}
	return &MockRail{name: name, opts: o, rng: rand.New(rand.NewSource(o.Seed)),
		attempts: map[string]int{}, executed: map[string]int{}, rejected: map[string]bool{}}
}

func (m *MockRail) Payout(ctx context.Context, r PayoutRequest) error {
	if m.opts.Hook != nil {
		m.opts.Hook(ctx, r)
	}
	select {
	case <-time.After(m.opts.Latency):
	case <-ctx.Done():
		return fmt.Errorf("%w: %v", ErrTimeout, ctx.Err())
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts[r.Ref]++
	if m.rejected[r.Ref] {
		return ErrRejected
	}
	// The scripted outcome applies to every attempt, but money moves at most
	// once per ref: a retry of an executed payout never executes again.
	execute := func() {
		if m.executed[r.Ref] == 0 {
			m.executed[r.Ref]++
		}
	}
	switch m.decide(r.Ref, m.attempts[r.Ref]) {
	case OutcomeSettle:
		execute()
		return nil
	case OutcomeReject:
		if m.executed[r.Ref] > 0 {
			return nil // already paid; a late reject cannot undo it
		}
		m.rejected[r.Ref] = true
		return ErrRejected
	case OutcomeTimeoutExecuted:
		execute()
		return fmt.Errorf("%w: %s rail did not answer", ErrTimeout, m.name)
	default:
		return fmt.Errorf("%w: %s rail did not answer", ErrTimeout, m.name)
	}
}

func (m *MockRail) decide(ref string, attempt int) Outcome {
	if m.opts.Decide != nil {
		return m.opts.Decide(ref, attempt)
	}
	x := m.rng.Float64()
	switch {
	case x < m.opts.RejectRate:
		return OutcomeReject
	case x < m.opts.RejectRate+m.opts.TimeoutRate:
		if m.rng.Intn(2) == 0 {
			return OutcomeTimeoutExecuted
		}
		return OutcomeTimeoutLost
	default:
		return OutcomeSettle
	}
}

func (m *MockRail) Status(ctx context.Context, ref string) (Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.opts.StatusErr != nil {
		return "", m.opts.StatusErr
	}
	switch {
	case m.executed[ref] > 0:
		return StatusSettled, nil
	case m.rejected[ref]:
		return StatusRejected, nil
	default:
		return StatusNotFound, nil
	}
}

// Executions is how many times money actually moved for ref (should be <= 1).
func (m *MockRail) Executions(ref string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.executed[ref]
}

// Attempts is how many times Payout reached the rail for ref.
func (m *MockRail) Attempts(ref string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.attempts[ref]
}

// SetStatusErr changes the status-API failure at runtime (tests).
func (m *MockRail) SetStatusErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.opts.StatusErr = err
}
