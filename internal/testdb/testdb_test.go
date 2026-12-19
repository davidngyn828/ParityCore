package testdb

import (
	"context"
	"strings"
	"testing"
)

func TestNewCreatesIsolatedDatabases(t *testing.T) {
	a, b := New(t), New(t)
	var an, bn string
	if err := a.QueryRow(context.Background(), "SELECT current_database()").Scan(&an); err != nil {
		t.Fatal(err)
	}
	if err := b.QueryRow(context.Background(), "SELECT current_database()").Scan(&bn); err != nil {
		t.Fatal(err)
	}
	if an == bn {
		t.Fatalf("databases not isolated: %s", an)
	}
	if !strings.HasPrefix(an, "parity_") || !strings.HasPrefix(bn, "parity_") {
		t.Fatalf("unexpected names %s %s", an, bn)
	}
}
