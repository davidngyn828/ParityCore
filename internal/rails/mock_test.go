package rails_test

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/paritycore/paritycore/internal/rails"
)

func req(ref string) rails.PayoutRequest {
	return rails.PayoutRequest{Ref: ref, Asset: "USD", Destination: "d", Amount: big.NewInt(100)}
}

func TestMockRailIdempotentByRef(t *testing.T) {
	r := rails.NewFiatRail(rails.MockOptions{Latency: time.Millisecond})
	for i := 0; i < 3; i++ {
		if err := r.Payout(context.Background(), req("a")); err != nil {
			t.Fatal(err)
		}
	}
	if r.Executions("a") != 1 || r.Attempts("a") != 3 {
		t.Fatalf("executions=%d attempts=%d", r.Executions("a"), r.Attempts("a"))
	}
}

func TestMockRailOutcomes(t *testing.T) {
	cases := []struct {
		outcome rails.Outcome
		payErr  error
		status  rails.Status
		execs   int
	}{
		{rails.OutcomeSettle, nil, rails.StatusSettled, 1},
		{rails.OutcomeReject, rails.ErrRejected, rails.StatusRejected, 0},
		{rails.OutcomeTimeoutExecuted, rails.ErrTimeout, rails.StatusSettled, 1},
		{rails.OutcomeTimeoutLost, rails.ErrTimeout, rails.StatusNotFound, 0},
	}
	for _, c := range cases {
		c := c
		r := rails.NewCryptoCustody(rails.MockOptions{Latency: time.Millisecond,
			Decide: func(string, int) rails.Outcome { return c.outcome }})
		err := r.Payout(context.Background(), req("x"))
		if !errors.Is(err, c.payErr) {
			t.Fatalf("outcome %v: err=%v want %v", c.outcome, err, c.payErr)
		}
		st, serr := r.Status(context.Background(), "x")
		if serr != nil || st != c.status || r.Executions("x") != c.execs {
			t.Fatalf("outcome %v: status=%v err=%v execs=%d", c.outcome, st, serr, r.Executions("x"))
		}
	}
}

func TestMockRailLatencyHonorsContext(t *testing.T) {
	r := rails.NewFiatRail(rails.MockOptions{Latency: 2 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := r.Payout(ctx, req("slow"))
	if !errors.Is(err, rails.ErrTimeout) || time.Since(start) > time.Second {
		t.Fatalf("err=%v after %v", err, time.Since(start))
	}
}

func TestMockRailStatusError(t *testing.T) {
	boom := errors.New("status down")
	r := rails.NewFiatRail(rails.MockOptions{StatusErr: boom})
	if _, err := r.Status(context.Background(), "z"); !errors.Is(err, boom) {
		t.Fatalf("err=%v", err)
	}
}
