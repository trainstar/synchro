package synchroapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultSSEHeartbeatInterval      = 15 * time.Second
	defaultSSERoutingRefreshInterval = 60 * time.Second
	defaultMaxSSESessionDuration     = time.Hour
	sseWriteTimeout                  = 5 * time.Second
	sseRoutingQueryTimeout           = 10 * time.Second
	sseReauthLeadTime                = 30 * time.Second
	maxSSEClientIDBytes              = 256

	sseReadyFrame      = "event: ready\ndata: {}\n\n"
	sseInvalidateFrame = "event: invalidate\ndata: {}\n\n"
	sseReauthFrame     = "event: reauth\ndata: {}\n\n"
	sseHeartbeatFrame  = ": heartbeat\n\n"

	sseRoutingKeysSQL = "SELECT synchro.synchro_wakeup_routing_keys($1, $2)"
)

type eventRoutingState struct {
	StreamGeneration string          `json:"stream_generation"`
	ClientGeneration int64           `json:"client_generation"`
	ScopeSetVersion  int64           `json:"scope_set_version"`
	RoutingKeys      []string        `json:"routing_keys"`
	Error            json.RawMessage `json:"error"`
}

func (state eventRoutingState) hasPGError() bool {
	value := bytes.TrimSpace(state.Error)
	return len(value) != 0 && !bytes.Equal(value, []byte("null"))
}

// validEventQuery rejects malformed query strings and credential parameters
// so bearer tokens are never accepted in URLs.
func validEventQuery(rawQuery string) bool {
	if rawQuery == "" {
		return true
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return false
	}
	for key := range values {
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "token", "access_token", "authorization", "jwt", "bearer":
			return false
		}
	}
	return true
}

// rejectCredentialQueryMiddleware blocks credential query parameters before
// authentication so neither JWT parsing nor upstream resolvers ever process URL tokens.
func rejectCredentialQueryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !validEventQuery(r.URL.RawQuery) {
			writeJSONError(w, http.StatusBadRequest, "credentials must not be passed in query parameters")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func eventClientBinding(r *http.Request) (string, int64, bool) {
	clientIDs := r.Header.Values("X-Synchro-Client-ID")
	generations := r.Header.Values("X-Synchro-Client-Generation")
	if len(clientIDs) != 1 || len(generations) != 1 {
		return "", 0, false
	}
	clientID := strings.TrimSpace(clientIDs[0])
	if clientID == "" || len(clientID) > maxSSEClientIDBytes {
		return "", 0, false
	}
	genStr := strings.TrimSpace(generations[0])
	if genStr == "" || genStr[0] < '1' || genStr[0] > '9' {
		return "", 0, false
	}
	for i := 1; i < len(genStr); i++ {
		if genStr[i] < '0' || genStr[i] > '9' {
			return "", 0, false
		}
	}
	generation, err := strconv.ParseInt(genStr, 10, 64)
	if err != nil || generation <= 0 {
		return "", 0, false
	}
	return clientID, generation, true
}

func isValidRoutingKey(key string) bool {
	if len(key) != 32 {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	var decoded [16]byte
	_, err := hex.Decode(decoded[:], []byte(key))
	return err == nil
}

type sseRoutingFailure struct {
	sqlErr         error
	pgErrorRaw     []byte
	expiredGen     int64
	overloaded     bool
	integrityError bool
}

func (f *sseRoutingFailure) writeTo(ctx context.Context, w http.ResponseWriter) {
	switch {
	case f.overloaded:
		writeRetryAfterError(w, http.StatusServiceUnavailable, "temporary_unavailable", "live events temporarily unavailable", 2)
	case f.sqlErr != nil:
		mapSQLErrorWithContext(ctx, w, f.sqlErr)
	case len(f.pgErrorRaw) > 0:
		mapPGError(w, f.pgErrorRaw)
	case f.expiredGen > 0:
		writeClientGenerationExpiredError(w, f.expiredGen)
	default:
		writeProtocolError(w, http.StatusInternalServerError, "sync_integrity_failure", "sync operation failed", false)
	}
}

func (h *Handler) acquireRoutingQuerySlot(ctx context.Context) (func(), bool) {
	if h.routingSem == nil {
		return func() {}, true
	}
	select {
	case h.routingSem <- struct{}{}:
		return func() { <-h.routingSem }, true
	case <-ctx.Done():
		return nil, false
	default:
		return nil, false
	}
}

// loadEventRouting validates client binding and routing keys without writing to w,
// guaranteeing at most one HTTP response is ever written by serveEvents.
func (h *Handler) loadEventRouting(
	ctx context.Context,
	userID, clientID string,
	presentedClientGen int64,
) (eventRoutingState, *sseRoutingFailure) {
	releaseSlot, acquired := h.acquireRoutingQuerySlot(ctx)
	if !acquired {
		return eventRoutingState{}, &sseRoutingFailure{overloaded: true}
	}
	defer releaseSlot()

	resp, err := h.queryJSONB(ctx, sseRoutingKeysSQL, userID, clientID)
	if err != nil {
		return eventRoutingState{}, &sseRoutingFailure{sqlErr: err}
	}
	var state eventRoutingState
	if err := json.Unmarshal(resp, &state); err != nil {
		return eventRoutingState{}, &sseRoutingFailure{integrityError: true}
	}
	if state.hasPGError() {
		return eventRoutingState{}, &sseRoutingFailure{pgErrorRaw: resp}
	}
	if state.StreamGeneration == "" || state.ClientGeneration <= 0 || state.ScopeSetVersion < 1 || state.RoutingKeys == nil {
		return eventRoutingState{}, &sseRoutingFailure{integrityError: true}
	}
	if state.ClientGeneration != presentedClientGen {
		return eventRoutingState{}, &sseRoutingFailure{expiredGen: state.ClientGeneration}
	}
	for _, key := range state.RoutingKeys {
		if !isValidRoutingKey(key) {
			return eventRoutingState{}, &sseRoutingFailure{integrityError: true}
		}
	}
	return state, nil
}

func setSSEWriteDeadline(rc *http.ResponseController, deadline time.Time) error {
	err := rc.SetWriteDeadline(deadline)
	if errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}

func writeSSEFrame(
	w http.ResponseWriter,
	rc *http.ResponseController,
	frame string,
	timeout time.Duration,
) (err error) {
	if timeout <= 0 {
		return context.DeadlineExceeded
	}
	if err = setSSEWriteDeadline(rc, time.Now().Add(timeout)); err != nil {
		return err
	}
	defer func() {
		clearErr := setSSEWriteDeadline(rc, time.Time{})
		if err == nil {
			err = clearErr
		}
	}()
	n, err := io.WriteString(w, frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	return rc.Flush()
}

type eventRoutingRefreshResult struct {
	state eventRoutingState
	ok    bool
}

func (h *Handler) refreshEventRouting(
	ctx context.Context,
	userID, clientID string,
	clientGen int64,
	results chan<- eventRoutingRefreshResult,
) {
	queryCtx, cancel := context.WithTimeout(ctx, sseRoutingQueryTimeout)
	defer cancel()

	state, failure := h.loadEventRouting(queryCtx, userID, clientID, clientGen)
	results <- eventRoutingRefreshResult{
		state: state,
		ok:    failure == nil && queryCtx.Err() == nil,
	}
}

func jitterDuration(base time.Duration) time.Duration {
	span := base / 10
	if span <= 0 {
		return base
	}
	return base - span + time.Duration(rand.Int64N(int64(span*2)+1))
}

// serveEvents handles GET /sync/events without response compression or buffering.
func (h *Handler) serveEvents(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if !validEventQuery(r.URL.RawQuery) {
		writeJSONError(w, http.StatusBadRequest, "credentials must not be passed in query parameters")
		return
	}
	userID := UserIDFromContext(r.Context())
	if strings.TrimSpace(userID) == "" {
		writeJSONError(w, http.StatusUnauthorized, "missing user identity")
		return
	}
	clientID, clientGen, valid := eventClientBinding(r)
	if !valid {
		writeJSONError(w, http.StatusBadRequest, "invalid client binding headers")
		return
	}
	hub := h.eventHub
	if hub == nil || h.draining.Load() {
		writeRetryAfterError(w, http.StatusServiceUnavailable, "temporary_unavailable", "live events temporarily unavailable", 5)
		return
	}

	expiry, hasExpiry := AuthExpiryFromContext(r.Context())
	if hasExpiry {
		if !time.Now().Before(expiry) {
			writeJSONError(w, http.StatusUnauthorized, "token expired")
			return
		}
	} else {
		// Bound upstream-resolver streams that carry no explicit token expiry.
		expiry = time.Now().Add(defaultMaxSSESessionDuration)
	}

	// Reserve subscriber capacity BEFORE hitting PostgreSQL so subscriber caps
	// bound pending database admission work as well as active streams.
	sub, err := hub.Register(userID, clientID, clientGen, nil)
	if err != nil {
		writeRetryAfterError(w, http.StatusServiceUnavailable, "temporary_unavailable", "live events temporarily unavailable", 5)
		return
	}
	defer hub.Unregister(sub.ID)

	ctx, cancel := context.WithDeadline(r.Context(), expiry)
	defer cancel()

	initial, failure := h.loadEventRouting(ctx, userID, clientID, clientGen)
	if failure != nil {
		if r.Context().Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			writeJSONError(w, http.StatusUnauthorized, "token expired")
			return
		}
		failure.writeTo(r.Context(), w)
		return
	}
	if ctx.Err() != nil {
		if r.Context().Err() == nil {
			writeJSONError(w, http.StatusUnauthorized, "token expired")
		}
		return
	}

	rc := http.NewResponseController(w)
	if err := setSSEWriteDeadline(rc, time.Time{}); err != nil {
		writeProtocolError(w, http.StatusInternalServerError, "sync_integrity_failure", "streaming deadlines unsupported", false)
		return
	}

	// Install verified routing keys now that binding is confirmed.
	hub.UpdateRoutingKeys(sub.ID, initial.RoutingKeys)

	header := w.Header()
	header.Set("Content-Type", "text/event-stream")
	header.Set("Cache-Control", "no-cache, no-store, no-transform")
	header.Set("X-Accel-Buffering", "no")
	header.Del("Content-Encoding")
	header.Del("Content-Length")
	w.WriteHeader(http.StatusOK)

	writeFrame := func(frame string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-sub.DoneCh:
			return ErrHubClosed
		default:
		}
		timeout := sseWriteTimeout
		if deadline, exists := ctx.Deadline(); exists {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return context.DeadlineExceeded
			}
			timeout = min(timeout, remaining)
		}
		return writeSSEFrame(w, rc, frame, timeout)
	}

	if err := writeFrame(sseReadyFrame); err != nil {
		return
	}

	var reauthCh <-chan time.Time
	remaining := time.Until(expiry)
	if remaining <= 0 {
		return
	}
	if remaining <= sseReauthLeadTime {
		if err := writeFrame(sseReauthFrame); err != nil {
			return
		}
	} else {
		reauthTimer := time.NewTimer(remaining - sseReauthLeadTime)
		defer reauthTimer.Stop()
		reauthCh = reauthTimer.C
	}

	heartbeatInterval := h.sseHeartbeatInterval
	if heartbeatInterval <= 0 {
		heartbeatInterval = defaultSSEHeartbeatInterval
	}
	refreshInterval := h.sseRoutingRefreshInterval
	if refreshInterval <= 0 {
		refreshInterval = defaultSSERoutingRefreshInterval
	}

	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()
	refreshTimer := time.NewTimer(jitterDuration(refreshInterval))
	defer refreshTimer.Stop()

	refreshResults := make(chan eventRoutingRefreshResult, 1)
	refreshing := false
	current := initial

	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.DoneCh:
			return
		case <-sub.NotifyCh:
			if err := writeFrame(sseInvalidateFrame); err != nil {
				return
			}
		case <-heartbeat.C:
			if err := writeFrame(sseHeartbeatFrame); err != nil {
				return
			}
		case <-reauthCh:
			reauthCh = nil
			if err := writeFrame(sseReauthFrame); err != nil {
				return
			}
		case <-refreshTimer.C:
			refreshTimer.Reset(jitterDuration(refreshInterval))
			if refreshing || ctx.Err() != nil {
				continue
			}
			refreshing = true
			go h.refreshEventRouting(ctx, userID, clientID, clientGen, refreshResults)
		case result := <-refreshResults:
			refreshing = false
			if !result.ok || ctx.Err() != nil {
				return
			}
			next := result.state
			if current.StreamGeneration != next.StreamGeneration {
				return
			}
			hub.UpdateRoutingKeys(sub.ID, next.RoutingKeys)
			scopeChanged := next.ScopeSetVersion != current.ScopeSetVersion
			current = next
			if scopeChanged {
				if err := writeFrame(sseInvalidateFrame); err != nil {
					return
				}
			}
		}
	}
}
