package recon_test

import (
	"strings"
	"testing"

	"github.com/paritycore/paritycore/internal/recon"
)

const goodCSV = `external_ref,idempotency_ref,asset,amount,fee,settled_at,direction
ext-1,idem-1,USD,10000,25,2026-12-01T10:00:00Z,OUT
ext-2,,USD,500,0,2026-12-01T11:00:00Z,IN
`

func TestParseCSV(t *testing.T) {
	recs, err := recon.ParseCSV(strings.NewReader(goodCSV))
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 || recs[0].ExternalRef != "ext-1" || recs[0].IdempotencyRef == nil || *recs[0].IdempotencyRef != "idem-1" ||
		recs[0].Amount.Int64() != 10000 || recs[0].Fee.Int64() != 25 || recs[0].Direction != "OUT" {
		t.Fatalf("rec0 = %+v", recs[0])
	}
	if recs[1].IdempotencyRef != nil || recs[1].Direction != "IN" || len(recs[0].Raw) == 0 {
		t.Fatalf("rec1 = %+v", recs[1])
	}
}

func TestParseCSVRejectsBadRowsWithLineNumber(t *testing.T) {
	head := "external_ref,idempotency_ref,asset,amount,fee,settled_at,direction\n"
	cases := map[string]string{
		"fractional": "e,,USD,1.5,0,2026-12-01T10:00:00Z,OUT",
		"negative":   "e,,USD,-5,0,2026-12-01T10:00:00Z,OUT",
		"zero":       "e,,USD,0,0,2026-12-01T10:00:00Z,OUT",
		"garbage":    "e,,USD,abc,0,2026-12-01T10:00:00Z,OUT",
		"exp":        "e,,USD,1e3,0,2026-12-01T10:00:00Z,OUT",
		"empty":      "e,,USD,,0,2026-12-01T10:00:00Z,OUT",
		"hugefee":    "e,,USD,5,100000000000000000000000000000000000000,2026-12-01T10:00:00Z,OUT",
		"badtime":    "e,,USD,5,0,yesterday,OUT",
		"baddir":     "e,,USD,5,0,2026-12-01T10:00:00Z,SIDEWAYS",
		"noref":      ",,USD,5,0,2026-12-01T10:00:00Z,OUT",
	}
	for name, row := range cases {
		_, err := recon.ParseCSV(strings.NewReader(head + "ok,,USD,5,0,2026-12-01T10:00:00Z,OUT\n" + row + "\n"))
		if err == nil || !strings.Contains(err.Error(), "line 3") {
			t.Fatalf("%s: want error naming line 3, got %v", name, err)
		}
	}
}

func TestParseCSVRequiresHeaderColumns(t *testing.T) {
	if _, err := recon.ParseCSV(strings.NewReader("a,b\n1,2\n")); err == nil {
		t.Fatal("missing columns must fail")
	}
}

func TestParseJSON(t *testing.T) {
	in := `[{"external_ref":"e1","idempotency_ref":"i1","asset":"USD","amount":"10000","fee":0,"settled_at":"2026-12-01T10:00:00Z"},
	        {"external_ref":"e2","asset":"BTC","amount":250,"settled_at":"2026-12-01T10:00:00Z","direction":"IN"}]`
	recs, err := recon.ParseJSON(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 || recs[0].Amount.Int64() != 10000 || recs[0].Direction != "OUT" || recs[1].Amount.Int64() != 250 || recs[1].Direction != "IN" {
		t.Fatalf("recs = %+v", recs)
	}
}

func TestParseJSONRejectsBadAmounts(t *testing.T) {
	for _, amt := range []string{`"1.5"`, `1.5`, `-3`, `"abc"`, `1e3`, `null`, `"0"`} {
		in := `[{"external_ref":"ok","asset":"USD","amount":5,"settled_at":"2026-12-01T10:00:00Z"},
		         {"external_ref":"e","asset":"USD","amount":` + amt + `,"settled_at":"2026-12-01T10:00:00Z"}]`
		_, err := recon.ParseJSON(strings.NewReader(in))
		if err == nil || !strings.Contains(err.Error(), "record 2") {
			t.Fatalf("amount %s: want error naming record 2, got %v", amt, err)
		}
	}
}
