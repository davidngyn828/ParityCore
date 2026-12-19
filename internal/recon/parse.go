// Package recon ingests partner statements and reconciles them against the ledger.
package recon

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"strings"
	"time"
)

// Record is one normalized partner statement line.
type Record struct {
	ExternalRef    string
	IdempotencyRef *string
	Asset          string
	Amount         *big.Int // minor units, > 0
	Fee            *big.Int // minor units, >= 0
	SettledAt      time.Time
	Direction      string // OUT (partner paid out / debit) or IN (credit received)
	Raw            json.RawMessage
}

var (
	digits    = regexp.MustCompile(`^[0-9]+$`)
	maxAmount = new(big.Int).Sub(new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil), big.NewInt(1))
)

func parseAmount(s string, allowZero bool) (*big.Int, error) {
	s = strings.TrimSpace(s)
	if !digits.MatchString(s) {
		return nil, fmt.Errorf("amount %q must be a non-negative integer in minor units", s)
	}
	n, _ := new(big.Int).SetString(s, 10)
	if n.Cmp(maxAmount) > 0 {
		return nil, fmt.Errorf("amount %q exceeds 38 digits", s)
	}
	if n.Sign() == 0 && !allowZero {
		return nil, errors.New("amount must be greater than zero")
	}
	return n, nil
}

type rawFields struct {
	ExternalRef, IdempotencyRef, Asset, Amount, Fee, SettledAt, Direction string
}

func build(f rawFields, raw json.RawMessage) (Record, error) {
	var r Record
	if strings.TrimSpace(f.ExternalRef) == "" {
		return r, errors.New("external_ref is required")
	}
	if strings.TrimSpace(f.Asset) == "" {
		return r, errors.New("asset is required")
	}
	amt, err := parseAmount(f.Amount, false)
	if err != nil {
		return r, err
	}
	fee := new(big.Int)
	if strings.TrimSpace(f.Fee) != "" {
		if fee, err = parseAmount(f.Fee, true); err != nil {
			return r, fmt.Errorf("fee: %w", err)
		}
	}
	ts, err := time.Parse(time.RFC3339, strings.TrimSpace(f.SettledAt))
	if err != nil {
		return r, fmt.Errorf("settled_at %q must be RFC3339", f.SettledAt)
	}
	dir := strings.ToUpper(strings.TrimSpace(f.Direction))
	if dir == "" {
		dir = "OUT"
	}
	if dir != "IN" && dir != "OUT" {
		return r, fmt.Errorf("direction %q must be IN or OUT", f.Direction)
	}
	r = Record{ExternalRef: strings.TrimSpace(f.ExternalRef), Asset: strings.TrimSpace(f.Asset), Amount: amt, Fee: fee,
		SettledAt: ts, Direction: dir, Raw: raw}
	if ir := strings.TrimSpace(f.IdempotencyRef); ir != "" {
		r.IdempotencyRef = &ir
	}
	return r, nil
}

// ParseCSV parses a statement with header
// external_ref,idempotency_ref,asset,amount,fee,settled_at,direction
// (idempotency_ref, fee and direction columns may be omitted). The whole file
// is rejected on the first bad row; errors name the 1-based file line.
func ParseCSV(r io.Reader) ([]Record, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("line 1: %w", err)
	}
	idx := map[string]int{}
	for i, h := range header {
		idx[strings.ToLower(strings.TrimSpace(h))] = i
	}
	for _, need := range []string{"external_ref", "asset", "amount", "settled_at"} {
		if _, ok := idx[need]; !ok {
			return nil, fmt.Errorf("line 1: missing column %q", need)
		}
	}
	get := func(row []string, col string) string {
		if i, ok := idx[col]; ok && i < len(row) {
			return row[i]
		}
		return ""
	}
	var out []Record
	for line := 2; ; line++ {
		row, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		f := rawFields{get(row, "external_ref"), get(row, "idempotency_ref"), get(row, "asset"), get(row, "amount"),
			get(row, "fee"), get(row, "settled_at"), get(row, "direction")}
		raw, _ := json.Marshal(map[string]string{"external_ref": f.ExternalRef, "idempotency_ref": f.IdempotencyRef,
			"asset": f.Asset, "amount": f.Amount, "fee": f.Fee, "settled_at": f.SettledAt, "direction": f.Direction})
		rec, err := build(f, raw)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		out = append(out, rec)
	}
}

type jsonRecord struct {
	ExternalRef    string          `json:"external_ref"`
	IdempotencyRef string          `json:"idempotency_ref"`
	Asset          string          `json:"asset"`
	Amount         json.RawMessage `json:"amount"`
	Fee            json.RawMessage `json:"fee"`
	SettledAt      string          `json:"settled_at"`
	Direction      string          `json:"direction"`
}

func rawNumber(m json.RawMessage) string {
	s := strings.TrimSpace(string(m))
	if s == "null" {
		return ""
	}
	return strings.Trim(s, `"`)
}

// ParseJSON parses a JSON array of statement objects (amounts as strings or
// integers). Errors name the 1-based record number.
func ParseJSON(r io.Reader) ([]Record, error) {
	var items []json.RawMessage
	if err := json.NewDecoder(r).Decode(&items); err != nil {
		return nil, fmt.Errorf("record 0: invalid JSON array: %w", err)
	}
	out := make([]Record, 0, len(items))
	for i, it := range items {
		var jr jsonRecord
		dec := json.NewDecoder(bytes.NewReader(it))
		if err := dec.Decode(&jr); err != nil {
			return nil, fmt.Errorf("record %d: %w", i+1, err)
		}
		rec, err := build(rawFields{jr.ExternalRef, jr.IdempotencyRef, jr.Asset, rawNumber(jr.Amount), rawNumber(jr.Fee),
			jr.SettledAt, jr.Direction}, it)
		if err != nil {
			return nil, fmt.Errorf("record %d: %w", i+1, err)
		}
		out = append(out, rec)
	}
	return out, nil
}
