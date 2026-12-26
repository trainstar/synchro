package synchroapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/trainstar/synchro/api/go/internal/jsonnumber"
)

const (
	maxJSONBodyBytes    = 1_048_576
	maxJSONNestingDepth = 128
)

func (h *Handler) admitSyncRequest(
	w http.ResponseWriter,
	r *http.Request,
	route, userID, clientID string,
	isRebuild bool,
) (func(), bool) {
	if h.draining.Load() {
		if h.observer != nil {
			h.observer.ObserveRequest(RequestMetrics{Route: route, Status: http.StatusServiceUnavailable, RejectedBy: "draining"})
		}
		writeRetryAfterError(w, http.StatusServiceUnavailable, "temporary_unavailable", "server is shutting down", 5)
		return nil, false
	}
	if h.admission == nil {
		return func() {}, true
	}
	release, retryAfter, status, code, ok := h.admission.Acquire(r.Context(), userID, clientID, isRebuild)
	if !ok {
		if h.observer != nil {
			h.observer.ObserveRequest(RequestMetrics{Route: route, Status: status, RejectedBy: code})
		}
		msg := "service temporarily unavailable"
		if code == "retry_later" {
			msg = "request rate exceeded"
		}
		writeRetryAfterError(w, status, code, msg, retryAfter)
		return nil, false
	}
	return release, true
}

func (h *Handler) withRequestBudget(ctx context.Context) (context.Context, context.CancelFunc) {
	budget := h.requestTimeout
	if budget <= 0 {
		budget = DefaultRequestTimeout
	}
	return context.WithTimeout(ctx, budget)
}

func extractStringMember(members map[string]json.RawMessage, name string) (string, bool) {
	raw, exists := members[name]
	if !exists {
		return "", false
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil || value == "" {
		return "", false
	}
	return value, true
}

// serveConnect handles POST /sync/connect.
func (h *Handler) serveConnect(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONMediaType(w, r) {
		return
	}

	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeJSONError(w, http.StatusUnauthorized, "missing user identity")
		return
	}

	reqCtx, cancel := h.withRequestBudget(r.Context())
	defer cancel()

	raw, members, ok := decodeJSONBodyObject(w, r, connectRequestMembers...)
	if !ok {
		return
	}

	if !requireStringMember(w, members, "client_id") {
		return
	}
	clientID, _ := extractStringMember(members, "client_id")
	release, admitted := h.admitSyncRequest(w, r, "/sync/connect", userID, clientID, false)
	if !admitted {
		return
	}
	defer release()

	resp, err := h.queryJSONB(
		reqCtx,
		"SELECT synchro.synchro_connect($1, $2::pg_catalog.jsonb)",
		userID,
		string(raw),
	)
	if err != nil {
		mapSQLErrorWithContext(r.Context(), w, err)
		return
	}
	if ok, compressed := writeSyncResponse(w, r, resp, h.capabilitiesHeader); ok && h.observer != nil {
		h.observer.ObserveRequest(RequestMetrics{Route: "/sync/connect", Status: http.StatusOK, Duration: time.Since(started), Compressed: compressed})
	}
}

// servePull handles POST /sync/pull.
func (h *Handler) servePull(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONMediaType(w, r) {
		return
	}

	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeJSONError(w, http.StatusUnauthorized, "missing user identity")
		return
	}

	reqCtx, cancel := h.withRequestBudget(r.Context())
	defer cancel()

	raw, members, ok := decodeJSONBodyObject(w, r, pullRequestMembers...)
	if !ok {
		return
	}

	if !requireStringMember(w, members, "client_id") {
		return
	}
	clientID, _ := extractStringMember(members, "client_id")
	release, admitted := h.admitSyncRequest(w, r, "/sync/pull", userID, clientID, false)
	if !admitted {
		return
	}
	defer release()

	resp, err := h.queryJSONB(
		reqCtx,
		"SELECT synchro.synchro_pull($1, $2::pg_catalog.jsonb)",
		userID,
		string(raw),
	)
	if err != nil {
		mapSQLErrorWithContext(r.Context(), w, err)
		return
	}
	if ok, compressed := writeSyncResponse(w, r, resp, ""); ok && h.observer != nil {
		h.observer.ObserveRequest(RequestMetrics{Route: "/sync/pull", Status: http.StatusOK, Duration: time.Since(started), Compressed: compressed})
	}
}

// servePush handles POST /sync/push.
func (h *Handler) servePush(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONMediaType(w, r) {
		return
	}

	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeJSONError(w, http.StatusUnauthorized, "missing user identity")
		return
	}

	reqCtx, cancel := h.withRequestBudget(r.Context())
	defer cancel()

	raw, members, ok := decodeJSONBodyObject(w, r, pushRequestMembers...)
	if !ok {
		return
	}

	if !requireStringMember(w, members, "client_id") {
		return
	}
	if atomic, exists := members["atomic"]; exists && !bytes.Equal(atomic, []byte("true")) {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	clientID, _ := extractStringMember(members, "client_id")
	release, admitted := h.admitSyncRequest(w, r, "/sync/push", userID, clientID, false)
	if !admitted {
		return
	}
	defer release()

	var resp []byte
	var err error
	if h.preparePush == nil {
		resp, err = h.queryJSONB(
			reqCtx,
			"SELECT synchro.synchro_push($1, $2::pg_catalog.jsonb)",
			userID,
			string(raw),
		)
	} else {
		queryTimeout := h.queryTimeout
		if queryTimeout <= 0 {
			queryTimeout = DefaultDatabaseQueryTimeout
		}
		queryContext, cancelQuery := context.WithTimeout(reqCtx, queryTimeout)
		defer cancelQuery()

		tx, beginErr := h.db.BeginTx(queryContext, nil)
		err = beginErr
		if err == nil {
			defer func() { _ = tx.Rollback() }()
			err = h.preparePush(queryContext, tx)
			if err == nil {
				err = tx.QueryRowContext(
					queryContext,
					"SELECT synchro.synchro_push($1, $2::pg_catalog.jsonb)",
					userID,
					string(raw),
				).Scan(&resp)
			}
			if err == nil {
				err = tx.Commit()
			}
		}
		if err != nil && r.Context().Err() == nil && queryContext.Err() == context.DeadlineExceeded {
			err = fmt.Errorf("%w: %w", errAdapterQueryTimeout, err)
		}
	}
	if err != nil {
		mapSQLErrorWithContext(r.Context(), w, err)
		return
	}
	if mapPGError(w, resp) {
		return
	}

	// The push result is the stored canonical response TEXT, and a replay
	// returns those exact bytes (losslessly gzipped on the wire when negotiated).
	compressed := writeNegotiatedJSON(w, r, http.StatusOK, resp)
	if h.observer != nil {
		h.observer.ObserveRequest(RequestMetrics{Route: "/sync/push", Status: http.StatusOK, Duration: time.Since(started), Compressed: compressed})
	}
}

// serveRebuild handles POST /sync/rebuild.
func (h *Handler) serveRebuild(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	if !requireJSONMediaType(w, r) {
		return
	}

	userID := UserIDFromContext(r.Context())
	if userID == "" {
		writeJSONError(w, http.StatusUnauthorized, "missing user identity")
		return
	}

	reqCtx, cancel := h.withRequestBudget(r.Context())
	defer cancel()

	raw, members, ok := decodeJSONBodyObject(w, r, rebuildRequestMembers...)
	if !ok {
		return
	}

	if !requireStringMember(w, members, "client_id") || !requireStringMember(w, members, "scope") {
		return
	}
	clientID, _ := extractStringMember(members, "client_id")
	release, admitted := h.admitSyncRequest(w, r, "/sync/rebuild", userID, clientID, true)
	if !admitted {
		return
	}
	defer release()

	query := "SELECT synchro.synchro_rebuild($1, $2::pg_catalog.jsonb)"
	if h.rebuildWire {
		query = "SELECT synchro.synchro_rebuild_wire($1, $2::pg_catalog.jsonb)"
	}
	resp, err := h.queryJSONB(reqCtx, query, userID, string(raw))
	if err != nil {
		mapSQLErrorWithContext(r.Context(), w, err)
		return
	}
	if ok, compressed := writeRebuildResponse(w, r, resp, h.rebuildWire); ok && h.observer != nil {
		h.observer.ObserveRequest(RequestMetrics{Route: "/sync/rebuild", Status: http.StatusOK, Duration: time.Since(started), Compressed: compressed})
	}
}

// Match the native clients' decompressed JSON limit.
const maxRebuildResponseBytes = 64 << 20

func writeRebuildResponse(w http.ResponseWriter, r *http.Request, raw []byte, wire bool) (bool, bool) {
	if !wire {
		if mapPGError(w, raw) {
			return false, false
		}
		body, err := jsonnumber.CanonicalizeObject(raw)
		if err != nil {
			return writeCanonicalResponse(w, r, nil, err)
		}
		raw = body
	}
	if len(raw) == 0 || len(raw) > maxRebuildResponseBytes {
		return writeCanonicalResponse(w, r, nil, errors.New("invalid rebuild response size"))
	}
	// In canonical v3 JSON only error envelopes start with the error
	// member. Success starts with checksum (final) or cursor (partial).
	if wire && !bytes.HasPrefix(raw, []byte(`{"checksum":`)) && !bytes.HasPrefix(raw, []byte(`{"cursor":`)) {
		if mapPGError(w, raw) {
			return false, false
		}
		return writeCanonicalResponse(w, r, nil, errors.New("invalid rebuild envelope"))
	}
	return writeCanonicalResponse(w, r, raw, nil)
}

// serveSchema handles GET /sync/schema.
func (h *Handler) serveSchema(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}

	raw, err := h.queryJSONB(r.Context(), "SELECT synchro.synchro_schema_manifest()")
	if err != nil {
		mapSQLErrorWithContext(r.Context(), w, err)
		return
	}

	writeJSONBResponse(w, r, raw)
}

// serveTables handles GET /sync/tables.
func (h *Handler) serveTables(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}

	raw, err := h.queryJSONB(r.Context(), "SELECT synchro.synchro_tables()")
	if err != nil {
		mapSQLErrorWithContext(r.Context(), w, err)
		return
	}

	writeJSONBResponse(w, r, raw)
}

// queryJSONB executes one extension function call and scans its result as raw bytes.
// pgx also scans the stored push TEXT and binary rebuild BYTEA into []byte.
func (h *Handler) queryJSONB(ctx context.Context, query string, args ...any) ([]byte, error) {
	queryTimeout := h.queryTimeout
	if queryTimeout <= 0 {
		queryTimeout = DefaultDatabaseQueryTimeout
	}
	queryContext, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	var raw []byte
	err := h.db.QueryRowContext(queryContext, query, args...).Scan(&raw)
	if err != nil {
		if ctx.Err() == nil && queryContext.Err() == context.DeadlineExceeded {
			return nil, fmt.Errorf("%w: %w", errAdapterQueryTimeout, err)
		}
		return nil, err
	}
	return raw, nil
}

// writeSyncResponse keeps the error envelope and retry headers intact. Most
// responses need only the validated token scan, even if rows contain "error".
func writeSyncResponse(w http.ResponseWriter, r *http.Request, raw []byte, capabilities string) (bool, bool) {
	body, possibleError, err := jsonnumber.CanonicalizeTokensAndCheckMember(raw, "error")
	if possibleError && mapPGError(w, raw) {
		return false, false
	}
	if capabilities != "" && err == nil {
		w.Header().Set("X-Synchro-Capabilities", capabilities)
	}
	return writeCanonicalResponse(w, r, body, err)
}

// writeJSONBResponse writes a successful JSONB function result.
// PostgreSQL prints JSONB numbers as numeric text, for example 1e-7 as 0.0000001.
// Native clients accept only RFC 8785 number text, so the writer replaces each
// number token that differs and keeps every other byte.
func writeJSONBResponse(w http.ResponseWriter, r *http.Request, raw []byte) (bool, bool) {
	body, err := jsonnumber.CanonicalizeTokens(raw)
	return writeCanonicalResponse(w, r, body, err)
}

func writeCanonicalResponse(w http.ResponseWriter, r *http.Request, body []byte, err error) (bool, bool) {
	if err != nil {
		log.Printf("[synchro] JSONB response rejected: %v", err)
		writeProtocolError(w, http.StatusInternalServerError, "sync_integrity_failure", "sync operation failed", false)
		return false, false
	}
	return true, writeNegotiatedJSON(w, r, http.StatusOK, body)
}

// writeRawJSON writes pre-encoded JSON bytes as an HTTP response.
func writeRawJSON(w http.ResponseWriter, status int, data []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.WriteHeader(status)
	n, err := w.Write(data)
	if err != nil {
		log.Printf("[synchro] writeRawJSON error: wrote %d/%d bytes, err=%v", n, len(data), err)
	} else if n != len(data) {
		log.Printf("[synchro] writeRawJSON partial write: wrote %d/%d bytes", n, len(data))
	}
}

func decodeJSONBodyObject(w http.ResponseWriter, r *http.Request, allowedMembers ...string) ([]byte, map[string]json.RawMessage, bool) {
	requestBody := r.Body
	if requestBody == nil {
		requestBody = http.NoBody
	}
	raw, err := io.ReadAll(io.LimitReader(requestBody, maxJSONBodyBytes+1))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return nil, nil, false
	}
	if len(raw) > maxJSONBodyBytes {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return nil, nil, false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return nil, nil, false
	}
	if !utf8.Valid(raw) || validateJSONObjectJSON(raw) != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return nil, nil, false
	}

	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return nil, nil, false
	}
	for key := range body {
		if !containsRequestMember(allowedMembers, key) {
			writeJSONError(w, http.StatusBadRequest, "invalid request body")
			return nil, nil, false
		}
	}

	return raw, body, true
}

func requireStringMember(w http.ResponseWriter, members map[string]json.RawMessage, name string) bool {
	var value string
	if raw, exists := members[name]; exists {
		if err := json.Unmarshal(raw, &value); err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid request body")
			return false
		}
	}
	if value == "" {
		writeJSONError(w, http.StatusBadRequest, name+" is required")
		return false
	}
	return true
}

func requireJSONMediaType(w http.ResponseWriter, r *http.Request) bool {
	values := r.Header.Values("Content-Type")
	if len(values) != 1 {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	mediaType, _, err := mime.ParseMediaType(values[0])
	if err != nil || !strings.EqualFold(mediaType, "application/json") {
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	return true
}

func containsRequestMember(allowedMembers []string, member string) bool {
	for _, allowed := range allowedMembers {
		if member == allowed {
			return true
		}
	}
	return false
}

// validateJSONObjectJSON validates JSON structure without unmarshaling or rewriting the input.
// It rejects duplicate names after JSON string decoding at every object nesting level.
func validateJSONObjectJSON(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != json.Delim('{') {
		return errors.New("request envelope must be an object")
	}
	if err := validateJSONObjectMembers(decoder, 1); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return errors.New("multiple top-level JSON values")
		}
		return err
	}
	return nil
}

func validateJSONObjectMembers(decoder *json.Decoder, depth int) error {
	seen := make(map[string]struct{})
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		name, ok := token.(string)
		if !ok {
			return errors.New("object member name is not a string")
		}
		if _, exists := seen[name]; exists {
			return errors.New("duplicate object member")
		}
		seen[name] = struct{}{}
		if err := validateJSONValue(decoder, depth); err != nil {
			return err
		}
	}
	closing, err := decoder.Token()
	if err != nil {
		return err
	}
	if closing != json.Delim('}') {
		return errors.New("object is not closed")
	}
	return nil
}

func validateJSONArrayItems(decoder *json.Decoder, depth int) error {
	for decoder.More() {
		if err := validateJSONValue(decoder, depth); err != nil {
			return err
		}
	}
	closing, err := decoder.Token()
	if err != nil {
		return err
	}
	if closing != json.Delim(']') {
		return errors.New("array is not closed")
	}
	return nil
}

func validateJSONValue(decoder *json.Decoder, depth int) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case json.Delim('{'):
		if depth >= maxJSONNestingDepth {
			return errors.New("JSON nesting limit exceeded")
		}
		return validateJSONObjectMembers(decoder, depth+1)
	case json.Delim('['):
		if depth >= maxJSONNestingDepth {
			return errors.New("JSON nesting limit exceeded")
		}
		return validateJSONArrayItems(decoder, depth+1)
	default:
		return errors.New("unexpected JSON delimiter")
	}
}

func requireMethod(w http.ResponseWriter, r *http.Request, allowed string) bool {
	if r.Method == allowed {
		return true
	}
	w.Header().Set("Allow", allowed)
	writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
	return false
}
