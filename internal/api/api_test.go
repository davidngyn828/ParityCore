package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/api"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/rails"
	"github.com/paritycore/paritycore/internal/saga"
	"github.com/paritycore/paritycore/internal/testdb"
)

type client struct {
	t    *testing.T
	url  string
	pool *pgxpool.Pool
}

func newClient(t *testing.T) *client {
	t.Helper()
	pool := testdb.NewMigrated(t)
	led := ledger.New(pool)
	orch := saga.New(pool, led, map[string]rails.Rail{"fiat": rails.NewFiatRail(rails.MockOptions{Latency: time.Millisecond})}, time.Second)
	ts := httptest.NewServer(api.New(api.Deps{Pool: pool, Ledger: led, Orch: orch}).Handler())
	t.Cleanup(ts.Close)
	return &client{t: t, url: ts.URL, pool: pool}
}

func (c *client) do(method, path string, headers map[string]string, body string) (int, map[string]any) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if out == nil {
		out = map[string]any{"_raw": string(raw)}
	}
	return resp.StatusCode, out
}

func idem(k string) map[string]string { return map[string]string{"Idempotency-Key": k} }

func (c *client) mustPost(path string, h map[string]string, body string) map[string]any {
	c.t.Helper()
	code, out := c.do("POST", path, h, body)
	if code >= 300 {
		c.t.Fatalf("POST %s -> %d %v", path, code, out)
	}
	return out
}

// setup provisions USD, a user account and a treasury account; funds the user with 100000.
func (c *client) setup() (user, treasury string) {
	c.mustPost("/v1/assets", nil, `{"code":"USD","asset_class":"FIAT","scale":2}`)
	user = c.mustPost("/v1/accounts", nil, `{"owner_id":"alice","account_type":"LIABILITY","sub_type":"AVAILABLE","asset_code":"USD"}`)["id"].(string)
	treasury = c.mustPost("/v1/accounts", nil, `{"owner_id":"bank","account_type":"ASSET","sub_type":"AVAILABLE","asset_code":"USD","allow_negative":true}`)["id"].(string)
	c.mustPost("/v1/transfers", idem("fund"), transfer("DEPOSIT", treasury, user, `"100000"`))
	return
}

func transfer(ref, debit, credit, amount string) string {
	return `{"reference_type":"` + ref + `","postings":[{"account_id":"` + debit + `","direction":"DEBIT","amount":` + amount +
		`},{"account_id":"` + credit + `","direction":"CREDIT","amount":` + amount + `}]}`
}

func TestHealthz(t *testing.T) {
	c := newClient(t)
	if code, out := c.do("GET", "/healthz", nil, ""); code != 200 || out["status"] != "ok" {
		t.Fatalf("%d %v", code, out)
	}
}

func TestTransferRequiresIdempotencyKey(t *testing.T) {
	c := newClient(t)
	user, tr := c.setup()
	code, out := c.do("POST", "/v1/transfers", nil, transfer("WITHDRAWAL", user, tr, `"100"`))
	if code != 400 || out["code"] != "IDEMPOTENCY_KEY_REQUIRED" {
		t.Fatalf("%d %v", code, out)
	}
}

func TestTransferLifecycleAndErrors(t *testing.T) {
	c := newClient(t)
	user, tr := c.setup()

	code, first := c.do("POST", "/v1/transfers", idem("w1"), transfer("WITHDRAWAL", user, tr, `"30000"`))
	if code != 201 || first["entry_id"] == "" || first["replayed"] != false {
		t.Fatalf("first: %d %v", code, first)
	}
	code, again := c.do("POST", "/v1/transfers", idem("w1"), transfer("WITHDRAWAL", user, tr, `"30000"`))
	if code != 200 || again["entry_id"] != first["entry_id"] || again["replayed"] != true {
		t.Fatalf("replay: %d %v", code, again)
	}
	if code, out := c.do("POST", "/v1/transfers", idem("w1"), transfer("WITHDRAWAL", user, tr, `"30001"`)); code != 409 || out["code"] != "IDEMPOTENCY_CONFLICT" {
		t.Fatalf("conflict: %d %v", code, out)
	}
	if code, out := c.do("POST", "/v1/transfers", idem("big"), transfer("WITHDRAWAL", user, tr, `"999999"`)); code != 422 || out["code"] != "INSUFFICIENT_FUNDS" {
		t.Fatalf("insufficient: %d %v", code, out)
	}
	for _, bad := range []string{`"1.5"`, `1.5`, `"-5"`, `"abc"`, `0`, `null`, `"1e3"`} {
		if code, out := c.do("POST", "/v1/transfers", idem("bad"+bad), transfer("WITHDRAWAL", user, tr, bad)); code != 400 || out["code"] != "INVALID_AMOUNT" {
			t.Fatalf("amount %s: %d %v", bad, code, out)
		}
	}
	unbalanced := `{"reference_type":"DEPOSIT","postings":[{"account_id":"` + tr + `","direction":"DEBIT","amount":"10"},{"account_id":"` + user + `","direction":"CREDIT","amount":"9"}]}`
	if code, out := c.do("POST", "/v1/transfers", idem("unb"), unbalanced); code != 422 || out["code"] != "UNBALANCED" {
		t.Fatalf("unbalanced: %d %v", code, out)
	}
	if code, _ := c.do("POST", "/v1/transfers", idem("junk"), `{not json`); code != 400 {
		t.Fatalf("invalid json: %d", code)
	}
	if code, out := c.do("POST", "/v1/transfers", idem("nf"), transfer("DEPOSIT", tr, "00000000-0000-0000-0000-000000000001", `"5"`)); code != 404 || out["code"] != "ACCOUNT_NOT_FOUND" {
		t.Fatalf("not found: %d %v", code, out)
	}
}

func TestStatementEndpoint(t *testing.T) {
	c := newClient(t)
	user, tr := c.setup()
	c.mustPost("/v1/transfers", idem("w"), transfer("WITHDRAWAL", user, tr, `"30000"`))
	code, out := c.do("GET", "/v1/accounts/"+user+"/statement", nil, "")
	lines, _ := out["lines"].([]any)
	if code != 200 || len(lines) != 2 {
		t.Fatalf("%d %v", code, out)
	}
	last := lines[1].(map[string]any)
	if last["running_balance"] != "70000" || lines[0].(map[string]any)["running_balance"] != "100000" {
		t.Fatalf("running balances: %v", lines)
	}
	if code, _ := c.do("GET", "/v1/accounts/not-a-uuid/statement", nil, ""); code != 400 {
		t.Fatalf("bad id: %d", code)
	}
	if code, _ := c.do("GET", "/v1/accounts/00000000-0000-0000-0000-000000000001/statement", nil, ""); code != 404 {
		t.Fatalf("unknown account: %d", code)
	}
}

func TestPayoutAndCircuitBreaker(t *testing.T) {
	c := newClient(t)
	user, tr := c.setup()
	locked := c.mustPost("/v1/accounts", nil, `{"owner_id":"alice","account_type":"LIABILITY","sub_type":"LOCKED","asset_code":"USD"}`)["id"].(string)
	body := `{"available":"` + user + `","locked":"` + locked + `","treasury":"` + tr + `","rail":"fiat","destination":"acct-1","amount":"5000"}`

	code, out := c.do("POST", "/v1/sagas/payouts", idem("p1"), body)
	if code != 202 || out["saga_id"] == "" {
		t.Fatalf("payout: %d %v", code, out)
	}
	id := out["saga_id"].(string)
	if code2, again := c.do("POST", "/v1/sagas/payouts", idem("p1"), body); code2 != 202 || again["saga_id"] != id {
		t.Fatalf("replay: %d %v", code2, again)
	}
	if code, st := c.do("GET", "/v1/sagas/"+id, nil, ""); code != 200 || st["state"] != "RESERVED" || st["amount"] != "5000" {
		t.Fatalf("saga: %d %v", code, st)
	}
	if code, _ := c.do("GET", "/v1/sagas/00000000-0000-0000-0000-000000000001", nil, ""); code != 404 {
		t.Fatalf("unknown saga: %d", code)
	}
	if code, _ := c.do("POST", "/v1/sagas/payouts", nil, body); code != 400 {
		t.Fatalf("missing key: %d", code)
	}
	if _, err := c.pool.Exec(context.Background(), `INSERT INTO circuit_breakers (corridor, open, reason) VALUES ('fiat', true, 'test')`); err != nil {
		t.Fatal(err)
	}
	if code, out := c.do("POST", "/v1/sagas/payouts", idem("p2"), body); code != 423 || out["code"] != "CIRCUIT_OPEN" {
		t.Fatalf("breaker: %d %v", code, out)
	}
	if code, out := c.do("POST", "/v1/reconciliation/breakers/fiat/approve", nil, `{"approver":"alice"}`); code != 200 || out["closed"] != false {
		t.Fatalf("approve 1: %d %v", code, out)
	}
	if code, out := c.do("POST", "/v1/reconciliation/breakers/fiat/approve", nil, `{"approver":"bob"}`); code != 200 || out["closed"] != true {
		t.Fatalf("approve 2: %d %v", code, out)
	}
	if code, _ := c.do("POST", "/v1/reconciliation/breakers/fiat/approve", nil, `{"approver":"carol"}`); code != 409 {
		t.Fatalf("approve closed: %d", code)
	}
}

func TestIngestRunAndReport(t *testing.T) {
	c := newClient(t)
	c.setup()
	csv := "external_ref,idempotency_ref,asset,amount,fee,settled_at,direction\nghost-1,,USD,5000,0,2026-12-01T10:00:00Z,IN\n"
	code, out := c.do("POST", "/v1/reconciliation/ingest?partner_id=fiat&batch_id=b1", map[string]string{"Content-Type": "text/csv"}, csv)
	if code != 200 || out["inserted"] != float64(1) {
		t.Fatalf("ingest: %d %v", code, out)
	}
	if code, out := c.do("POST", "/v1/reconciliation/ingest?partner_id=fiat&batch_id=b1", map[string]string{"Content-Type": "text/csv"}, csv); code != 200 || out["inserted"] != float64(0) {
		t.Fatalf("re-ingest: %d %v", code, out)
	}
	bad := strings.Replace(csv, "5000", "50.5", 1)
	if code, out := c.do("POST", "/v1/reconciliation/ingest?partner_id=fiat&batch_id=b2", map[string]string{"Content-Type": "text/csv"}, bad); code != 400 || !strings.Contains(out["error"].(string), "line 2") {
		t.Fatalf("bad csv: %d %v", code, out)
	}
	js := `{"records":[{"external_ref":"ghost-2","asset":"USD","amount":"700","settled_at":"2026-12-01T10:00:00Z","direction":"IN"}]}`
	if code, out := c.do("POST", "/v1/reconciliation/ingest?partner_id=fiat&batch_id=b3", map[string]string{"Content-Type": "application/json"}, js); code != 200 || out["inserted"] != float64(1) {
		t.Fatalf("json ingest: %d %v", code, out)
	}
	if code, _ := c.do("POST", "/v1/reconciliation/ingest?batch_id=x", map[string]string{"Content-Type": "text/csv"}, csv); code != 400 {
		t.Fatalf("missing partner: %d", code)
	}

	code, rep := c.do("POST", "/v1/reconciliation/run", nil, "")
	disc, _ := rep["discrepancies"].(map[string]any)
	if code != 200 || rep["processed"] != float64(2) || disc["GHOST_CREDIT"] != float64(2) {
		t.Fatalf("run: %d %v", code, rep)
	}

	code, full := c.do("GET", "/v1/report", nil, "")
	if code != 200 || full["invariants_ok"] != true {
		t.Fatalf("report: %d %v", code, full)
	}
	resp, err := http.Get(c.url + "/v1/report?format=text")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	txt, _ := io.ReadAll(resp.Body)
	if !bytes.Contains(txt, []byte("CIRCUIT BREAKERS")) || !bytes.Contains(txt, []byte("alice")) {
		t.Fatalf("text report: %s", txt)
	}
}

func TestChaosEndpoint(t *testing.T) {
	c := newClient(t)
	code, out := c.do("POST", "/v1/chaos/run-gauntlet", nil, "")
	ds, _ := out["double_spend"].(map[string]any)
	if code != 200 || out["pass"] != true || ds["succeeded"] != float64(100) || ds["rejected_insufficient_funds"] != float64(100) {
		t.Fatalf("%d %v", code, out)
	}
}
