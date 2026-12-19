// Package api is the REST interface to the ledger, sagas, reconciliation and
// chaos harness. It has no authentication: run it behind a trusted gateway.
package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paritycore/paritycore/internal/chaos"
	"github.com/paritycore/paritycore/internal/ledger"
	"github.com/paritycore/paritycore/internal/recon"
	"github.com/paritycore/paritycore/internal/report"
	"github.com/paritycore/paritycore/internal/saga"
)

type Deps struct {
	Pool   *pgxpool.Pool
	Ledger *ledger.Service
	Orch   *saga.Orchestrator
}

type Server struct{ d Deps }

func New(d Deps) *Server { return &Server{d: d} }

const maxBody = 10 << 20

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("POST /v1/assets", s.createAsset)
	mux.HandleFunc("POST /v1/accounts", s.createAccount)
	mux.HandleFunc("GET /v1/accounts/{id}/statement", s.statement)
	mux.HandleFunc("POST /v1/transfers", s.transfer)
	mux.HandleFunc("POST /v1/sagas/payouts", s.payout)
	mux.HandleFunc("GET /v1/sagas/{id}", s.getSaga)
	mux.HandleFunc("POST /v1/reconciliation/ingest", s.ingest)
	mux.HandleFunc("POST /v1/reconciliation/run", s.runRecon)
	mux.HandleFunc("POST /v1/reconciliation/breakers/{corridor}/approve", s.approveBreaker)
	mux.HandleFunc("POST /v1/chaos/run-gauntlet", s.gauntlet)
	mux.HandleFunc("GET /v1/report", s.report)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{"code": code, "error": msg})
}

// ledgerErr maps domain errors to HTTP responses; returns false if err is not a known domain error.
func ledgerErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ledger.ErrInsufficientFunds):
		writeErr(w, 422, "INSUFFICIENT_FUNDS", err.Error())
	case errors.Is(err, ledger.ErrIdempotencyConflict):
		writeErr(w, 409, "IDEMPOTENCY_CONFLICT", err.Error())
	case errors.Is(err, ledger.ErrInvalidAmount):
		writeErr(w, 400, "INVALID_AMOUNT", err.Error())
	case errors.Is(err, ledger.ErrUnbalanced):
		writeErr(w, 422, "UNBALANCED", err.Error())
	case errors.Is(err, ledger.ErrAccountNotFound):
		writeErr(w, 404, "ACCOUNT_NOT_FOUND", err.Error())
	case errors.Is(err, saga.ErrCircuitOpen):
		writeErr(w, 423, "CIRCUIT_OPEN", err.Error())
	default:
		writeErr(w, 500, "INTERNAL", err.Error())
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeErr(w, 400, "BAD_REQUEST", "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func idemKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	k := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if k == "" {
		writeErr(w, 400, "IDEMPOTENCY_KEY_REQUIRED", "the Idempotency-Key header is required")
		return "", false
	}
	return k, true
}

var (
	digitsOnly = regexp.MustCompile(`^[0-9]+$`)
	maxAmount  = new(big.Int).Sub(new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil), big.NewInt(1))
)

// amount is a JSON string or integer holding minor units; fractional,
// negative, exponent and non-numeric values are rejected.
type amount struct{ v *big.Int }

func (a *amount) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	if !digitsOnly.MatchString(s) {
		return ledger.ErrInvalidAmount
	}
	n, _ := new(big.Int).SetString(s, 10)
	if n.Sign() <= 0 || n.Cmp(maxAmount) > 0 {
		return ledger.ErrInvalidAmount
	}
	a.v = n
	return nil
}

// decodeLedger decodes a body whose amounts may be invalid, mapping that to INVALID_AMOUNT.
func decodeLedger(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		if errors.Is(err, ledger.ErrInvalidAmount) {
			writeErr(w, 400, "INVALID_AMOUNT", ledger.ErrInvalidAmount.Error())
		} else {
			writeErr(w, 400, "BAD_REQUEST", "invalid JSON body: "+err.Error())
		}
		return false
	}
	return true
}

func parseID(w http.ResponseWriter, s string) (uuid.UUID, bool) {
	id, err := uuid.Parse(s)
	if err != nil {
		writeErr(w, 400, "BAD_ID", "invalid UUID: "+s)
		return uuid.Nil, false
	}
	return id, true
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	if err := s.d.Pool.Ping(r.Context()); err != nil {
		writeErr(w, 503, "DB_DOWN", err.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

func (s *Server) createAsset(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Code, AssetClass string
		Scale            int
	}
	var raw struct {
		Code       string `json:"code"`
		AssetClass string `json:"asset_class"`
		Scale      int    `json:"scale"`
	}
	if !decode(w, r, &raw) {
		return
	}
	b.Code, b.AssetClass, b.Scale = raw.Code, raw.AssetClass, raw.Scale
	_, err := s.d.Pool.Exec(r.Context(), `INSERT INTO assets (code, asset_class, scale) VALUES ($1,$2,$3)`, b.Code, b.AssetClass, b.Scale)
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		writeJSON(w, 201, map[string]any{"code": b.Code, "asset_class": b.AssetClass, "scale": b.Scale})
	case errors.As(err, &pgErr) && pgErr.Code == "23505":
		writeErr(w, 409, "ASSET_EXISTS", "asset already exists")
	case errors.As(err, &pgErr) && pgErr.Code == "23514":
		writeErr(w, 400, "BAD_REQUEST", "asset_class must be FIAT or CRYPTO and scale >= 0")
	default:
		writeErr(w, 500, "INTERNAL", err.Error())
	}
}

func (s *Server) createAccount(w http.ResponseWriter, r *http.Request) {
	var b struct {
		OwnerID       string `json:"owner_id"`
		AccountType   string `json:"account_type"`
		SubType       string `json:"sub_type"`
		AssetCode     string `json:"asset_code"`
		AllowNegative bool   `json:"allow_negative"`
	}
	if !decode(w, r, &b) {
		return
	}
	if b.OwnerID == "" || b.AccountType == "" || b.SubType == "" || b.AssetCode == "" {
		writeErr(w, 400, "BAD_REQUEST", "owner_id, account_type, sub_type and asset_code are required")
		return
	}
	id, err := s.d.Ledger.CreateAccount(r.Context(), ledger.AccountSpec{OwnerID: b.OwnerID, AccountType: b.AccountType,
		SubType: b.SubType, AssetCode: b.AssetCode, AllowNegative: b.AllowNegative})
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		writeJSON(w, 201, map[string]string{"id": id.String()})
	case errors.As(err, &pgErr) && (pgErr.Code == "23514" || pgErr.Code == "23503"):
		writeErr(w, 400, "BAD_REQUEST", "invalid account_type, sub_type or unknown asset_code")
	default:
		writeErr(w, 500, "INTERNAL", err.Error())
	}
}

func (s *Server) statement(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r.PathValue("id"))
	if !ok {
		return
	}
	lines, err := s.d.Ledger.Statement(r.Context(), id)
	if err != nil {
		ledgerErr(w, err)
		return
	}
	out := make([]map[string]string, 0, len(lines))
	for _, l := range lines {
		out = append(out, map[string]string{"entry_id": l.EntryID.String(), "direction": string(l.Direction), "amount": l.Amount.String(),
			"running_balance": l.Running.String(), "reference_type": l.ReferenceType, "at": l.At.UTC().Format("2006-01-02T15:04:05.000Z")})
	}
	writeJSON(w, 200, map[string]any{"account_id": id.String(), "lines": out})
}

func (s *Server) transfer(w http.ResponseWriter, r *http.Request) {
	key, ok := idemKey(w, r)
	if !ok {
		return
	}
	var b struct {
		ReferenceType string `json:"reference_type"`
		Postings      []struct {
			AccountID uuid.UUID `json:"account_id"`
			Direction string    `json:"direction"`
			Amount    amount    `json:"amount"`
		} `json:"postings"`
	}
	if !decodeLedger(w, r, &b) {
		return
	}
	t := ledger.Transfer{IdempotencyKey: key, ReferenceType: b.ReferenceType}
	for _, p := range b.Postings {
		t.Postings = append(t.Postings, ledger.Posting{AccountID: p.AccountID, Direction: ledger.Direction(p.Direction), Amount: p.Amount.v})
	}
	res, err := s.d.Ledger.Post(r.Context(), t)
	if err != nil {
		ledgerErr(w, err)
		return
	}
	status := 201
	if res.Replayed {
		status = 200
	}
	writeJSON(w, status, map[string]any{"entry_id": res.EntryID.String(), "replayed": res.Replayed})
}

func (s *Server) payout(w http.ResponseWriter, r *http.Request) {
	key, ok := idemKey(w, r)
	if !ok {
		return
	}
	var b struct {
		Available   uuid.UUID `json:"available"`
		Locked      uuid.UUID `json:"locked"`
		Treasury    uuid.UUID `json:"treasury"`
		Rail        string    `json:"rail"`
		Destination string    `json:"destination"`
		Amount      amount    `json:"amount"`
	}
	if !decodeLedger(w, r, &b) {
		return
	}
	id, err := s.d.Orch.RequestPayout(r.Context(), saga.PayoutRequest{IdempotencyKey: key, Available: b.Available, Locked: b.Locked,
		Treasury: b.Treasury, Rail: b.Rail, Destination: b.Destination, Amount: b.Amount.v})
	if err != nil {
		ledgerErr(w, err)
		return
	}
	writeJSON(w, 202, map[string]string{"saga_id": id.String()})
}

func (s *Server) getSaga(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(w, r.PathValue("id"))
	if !ok {
		return
	}
	var state, rail, dest, asset, amt string
	var lastErr *string
	err := s.d.Pool.QueryRow(r.Context(), `SELECT state, COALESCE(rail,''), COALESCE(destination,''), COALESCE(asset_code,''),
		COALESCE(amount::text,''), last_error FROM sagas WHERE id=$1`, id.String()).Scan(&state, &rail, &dest, &asset, &amt, &lastErr)
	if errors.Is(err, pgx.ErrNoRows) {
		writeErr(w, 404, "SAGA_NOT_FOUND", "no such saga")
		return
	}
	if err != nil {
		writeErr(w, 500, "INTERNAL", err.Error())
		return
	}
	out := map[string]any{"id": id.String(), "state": state, "rail": rail, "destination": dest, "asset": asset, "amount": amt}
	if lastErr != nil {
		out["last_error"] = *lastErr
	}
	writeJSON(w, 200, out)
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	partner, batch := r.URL.Query().Get("partner_id"), r.URL.Query().Get("batch_id")
	if partner == "" || batch == "" {
		writeErr(w, 400, "BAD_REQUEST", "partner_id and batch_id query parameters are required")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		writeErr(w, 400, "BAD_REQUEST", err.Error())
		return
	}
	var recs []recon.Record
	if strings.HasPrefix(r.Header.Get("Content-Type"), "text/csv") {
		recs, err = recon.ParseCSV(bytes.NewReader(body))
	} else {
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) > 0 && trimmed[0] == '{' {
			var wrap struct {
				Records json.RawMessage `json:"records"`
			}
			if err = json.Unmarshal(trimmed, &wrap); err == nil {
				trimmed = wrap.Records
			}
		}
		if err == nil {
			recs, err = recon.ParseJSON(bytes.NewReader(trimmed))
		}
	}
	if err != nil {
		writeErr(w, 400, "BAD_STATEMENT", err.Error())
		return
	}
	n, err := recon.Ingest(r.Context(), s.d.Pool, partner, batch, recs)
	if err != nil {
		writeErr(w, 400, "INGEST_FAILED", err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"inserted": n, "received": len(recs)})
}

func (s *Server) runRecon(w http.ResponseWriter, r *http.Request) {
	cfg, err := recon.Bootstrap(r.Context(), s.d.Ledger, s.d.Pool)
	if err != nil {
		writeErr(w, 500, "INTERNAL", err.Error())
		return
	}
	rep, err := recon.NewEngine(s.d.Pool, s.d.Ledger, s.d.Orch, cfg).Run(r.Context())
	switch {
	case errors.Is(err, recon.ErrRunInProgress):
		writeErr(w, 409, "RUN_IN_PROGRESS", err.Error())
	case err != nil:
		writeErr(w, 500, "INTERNAL", err.Error())
	default:
		writeJSON(w, 200, rep)
	}
}

func (s *Server) approveBreaker(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Approver string `json:"approver"`
	}
	if !decode(w, r, &b) {
		return
	}
	closed, err := recon.ApproveBreak(r.Context(), s.d.Pool, r.PathValue("corridor"), b.Approver)
	switch {
	case errors.Is(err, recon.ErrBreakerNotOpen):
		writeErr(w, 409, "BREAKER_NOT_OPEN", err.Error())
	case err != nil:
		writeErr(w, 400, "BAD_REQUEST", err.Error())
	default:
		writeJSON(w, 200, map[string]any{"corridor": r.PathValue("corridor"), "closed": closed})
	}
}

func (s *Server) gauntlet(w http.ResponseWriter, r *http.Request) {
	res, err := chaos.Run(r.Context(), s.d.Ledger, s.d.Pool)
	if err != nil {
		writeErr(w, 500, "INTERNAL", err.Error())
		return
	}
	writeJSON(w, 200, res)
}

func (s *Server) report(w http.ResponseWriter, r *http.Request) {
	rep, err := report.Build(r.Context(), s.d.Pool, s.d.Ledger)
	if err != nil {
		writeErr(w, 500, "INTERNAL", err.Error())
		return
	}
	if r.URL.Query().Get("format") == "text" || strings.Contains(r.Header.Get("Accept"), "text/plain") {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		report.Render(w, rep)
		return
	}
	writeJSON(w, 200, rep)
}
