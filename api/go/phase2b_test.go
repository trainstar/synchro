package synchroapi

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestRoutesIsolatesAdminMetadataByDefault(t *testing.T) {
	db, _ := newReadinessTestDB(t, []byte(`{"schema_version":1}`), nil)
	cfg := Config{
		DB:        db,
		JWTSecret: []byte("test-secret-for-isolation"),
	}

	publicHandler := Routes(cfg)
	for _, path := range []string{"/sync/schema", "/sync/tables"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		publicHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("public %s status = %d, want 404", path, rec.Code)
		}
	}

	adminHandler := AdminRoutes(cfg)
	for _, path := range []string{"/sync/schema", "/sync/tables"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		adminHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("admin %s status = %d, want 200", path, rec.Code)
		}
	}
}

func TestStrictJWTValidationAndStartupChecks(t *testing.T) {
	secret := []byte("strict-jwt-secret-key-0123456789")
	db, _ := newReadinessTestDB(t, []byte(`{"ready":true}`), nil)

	protected := jwtMiddleware(Config{
		DB:          db,
		JWTSecret:   secret,
		JWTIssuer:   "https://auth.synchro.test",
		JWTAudience: "synchro-api",
		JWTLeeway:   5 * time.Second,
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := AuthExpiryFromContext(r.Context()); !ok {
			t.Error("expected AuthExpiryFromContext to be populated")
		}
		w.WriteHeader(http.StatusOK)
	}))

	sign := func(claims jwt.MapClaims) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
		s, err := tok.SignedString(secret)
		if err != nil {
			t.Fatalf("sign token: %v", err)
		}
		return s
	}

	now := time.Now()
	cases := []struct {
		name   string
		claims jwt.MapClaims
		want   int
	}{
		{
			name:   "missing exp rejected",
			claims: jwt.MapClaims{"sub": "u1", "iss": "https://auth.synchro.test", "aud": "synchro-api"},
			want:   http.StatusUnauthorized,
		},
		{
			name:   "wrong issuer rejected",
			claims: jwt.MapClaims{"sub": "u1", "iss": "https://evil.test", "aud": "synchro-api", "exp": now.Add(time.Minute).Unix()},
			want:   http.StatusUnauthorized,
		},
		{
			name:   "wrong audience rejected",
			claims: jwt.MapClaims{"sub": "u1", "iss": "https://auth.synchro.test", "aud": "other-api", "exp": now.Add(time.Minute).Unix()},
			want:   http.StatusUnauthorized,
		},
		{
			name:   "expired beyond leeway rejected",
			claims: jwt.MapClaims{"sub": "u1", "iss": "https://auth.synchro.test", "aud": "synchro-api", "exp": now.Add(-30 * time.Second).Unix()},
			want:   http.StatusUnauthorized,
		},
		{
			name:   "expired within leeway accepted",
			claims: jwt.MapClaims{"sub": "u1", "iss": "https://auth.synchro.test", "aud": "synchro-api", "exp": now.Add(-2 * time.Second).Unix()},
			want:   http.StatusOK,
		},
		{
			name:   "valid token accepted",
			claims: jwt.MapClaims{"sub": "u1", "iss": "https://auth.synchro.test", "aud": "synchro-api", "exp": now.Add(time.Hour).Unix()},
			want:   http.StatusOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/sync/pull", nil)
			req.Header.Set("Authorization", "Bearer "+sign(tc.claims))
			rec := httptest.NewRecorder()
			protected.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.want, rec.Body.String())
			}
		})
	}

	// Upstream auth service outage returns 503 temporary_unavailable with Retry-After.
	outageHandler := resolverMiddleware(func(*http.Request) (string, error) {
		return "", ErrAuthServiceUnavailable
	}, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("handler should not run on auth outage")
	}))
	rec := httptest.NewRecorder()
	outageHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/sync/pull", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("outage status=%d retry-after=%q, want 503 + Retry-After", rec.Code, rec.Header().Get("Retry-After"))
	}

	// Non-loopback plaintext HTTP JWKS URL panics at startup.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic for non-loopback http JWKSURL")
			}
		}()
		_ = Routes(Config{DB: db, JWKSURL: "http://auth.example.com/.well-known/jwks.json", JWKSContext: context.Background()})
	}()

	// Invalid MinClientVersion panics at startup.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic for invalid MinClientVersion")
			}
		}()
		_ = Routes(Config{DB: db, JWTSecret: secret, MinClientVersion: "not-a-semver"})
	}()
}

func TestDefaultAdmissionConcurrentDevices(t *testing.T) {
	ac := NewAdmissionController(AdmissionConfig{})
	defer ac.Close()
	if ac.cfg.MaxActiveSync != 32 || ac.cfg.MaxActiveRebuilds != 4 {
		t.Fatalf("default sync and rebuild limits = %d and %d, want 32 and 4", ac.cfg.MaxActiveSync, ac.cfg.MaxActiveRebuilds)
	}

	// Keep each device's request in flight until the ninth is checked.
	for i := 1; i <= 8; i++ {
		release, _, status, code, ok := ac.Acquire(t.Context(), "u1", fmt.Sprintf("device-%d", i), false)
		if !ok {
			t.Fatalf("device %d rejected with %d %s", i, status, code)
		}
		defer release()
	}
	_, retry, status, code, ok := ac.Acquire(t.Context(), "u1", "device-9", false)
	if ok || status != http.StatusTooManyRequests || code != "retry_later" || retry <= 0 {
		t.Fatalf("ninth device got ok=%v status=%d code=%q retry=%d", ok, status, code, retry)
	}
}

func TestHandlerRoutingConcurrency(t *testing.T) {
	db, _ := newReadinessTestDB(t, nil, nil)
	for _, tc := range []struct{ configured, want int }{{0, 32}, {-1, 32}, {1, 1}, {12, 12}} {
		h := NewHandler(Config{DB: db, MaxRoutingConcurrency: tc.configured})
		for i := 0; i < tc.want; i++ {
			release, ok := h.acquireRoutingQuerySlot(t.Context())
			if !ok {
				t.Fatalf("configured %d, rejected routing query %d", tc.configured, i+1)
			}
			defer release()
		}
		if _, ok := h.acquireRoutingQuerySlot(t.Context()); ok {
			t.Fatalf("configured %d, admitted more than %d routing queries", tc.configured, tc.want)
		}
	}
}

func TestAdmissionControllerBoundsAndConcurrency(t *testing.T) {
	ac := NewAdmissionController(AdmissionConfig{
		MaxActiveSync:             3,
		MaxActiveRebuilds:         1,
		MaxConcurrentPerPrincipal: 2,
		ClientRatePerSecond:       1,
		ClientBurst:               2,
		IdleLimiterTTL:            time.Minute,
		MaxTrackedClients:         4,
	})

	// Rebuild semaphore cap (1) returns 503 temporary_unavailable.
	relR1, _, _, _, ok := ac.Acquire(context.Background(), "u1", "c1", true)
	if !ok {
		t.Fatal("expected first rebuild to succeed")
	}
	_, retrySec, status, code, ok := ac.Acquire(context.Background(), "u2", "c2", true)
	if ok || status != http.StatusServiceUnavailable || code != "temporary_unavailable" || retrySec <= 0 {
		t.Fatalf("second rebuild got ok=%v status=%d code=%q retry=%d", ok, status, code, retrySec)
	}

	// Per-principal cap (2) returns 429 retry_later.
	relU1, _, _, _, ok := ac.Acquire(context.Background(), "u1", "c1", false)
	if !ok {
		t.Fatal("expected second concurrent request for u1 to succeed")
	}
	_, retrySec, status, code, ok = ac.Acquire(context.Background(), "u1", "c1b", false)
	if ok || status != http.StatusTooManyRequests || code != "retry_later" || retrySec <= 0 {
		t.Fatalf("third concurrent for u1 got ok=%v status=%d code=%q retry=%d", ok, status, code, retrySec)
	}

	// Release u1's two slots; c1's burst of 2 tokens is now exhausted -> 429 retry_later.
	relR1()
	relR1() // idempotent release
	relU1()
	_, retrySec, status, code, ok = ac.Acquire(context.Background(), "u1", "c1", false)
	if ok || status != http.StatusTooManyRequests || code != "retry_later" || retrySec < 1 {
		t.Fatalf("burst exhaustion got ok=%v status=%d code=%q retry=%d", ok, status, code, retrySec)
	}

	// Reserved rebuild capacity: saturating all ordinary non-rebuild sync slots
	// (MaxActiveSync - MaxActiveRebuilds = 2) must NOT starve a rebuild request.
	relNorm1, _, _, _, ok := ac.Acquire(context.Background(), "u3", "c3", false)
	if !ok {
		t.Fatal("expected first non-rebuild sync slot")
	}
	relNorm2, _, _, _, ok := ac.Acquire(context.Background(), "u4", "c4", false)
	if !ok {
		t.Fatal("expected second non-rebuild sync slot")
	}
	_, _, status, code, ok = ac.Acquire(context.Background(), "u5", "c5", false)
	if ok || status != http.StatusServiceUnavailable || code != "temporary_unavailable" {
		t.Fatalf("ordinary request beyond reserved cap got ok=%v status=%d code=%q", ok, status, code)
	}
	relReservedRebuild, _, _, _, ok := ac.Acquire(context.Background(), "u6", "c6", true)
	if !ok {
		t.Fatal("expected rebuild to acquire its reserved slot even when ordinary slots are saturated")
	}
	relReservedRebuild()
	relNorm2()
	relNorm1()

	// Equal/inverted capacity configs clamp MaxActiveRebuilds < MaxActiveSync (for MaxActiveSync >= 2)
	// so ordinary requests still cannot starve the reserved rebuild slot.
	eqAC := NewAdmissionController(AdmissionConfig{
		MaxActiveSync:             2,
		MaxActiveRebuilds:         2,
		MaxConcurrentPerPrincipal: 2,
		ClientRatePerSecond:       10,
		ClientBurst:               10,
	})
	relEqNorm, _, _, _, ok := eqAC.Acquire(context.Background(), "u1", "c1", false)
	if !ok {
		t.Fatal("expected ordinary slot on clamped equal-capacity controller")
	}
	if _, _, status, _, ok := eqAC.Acquire(context.Background(), "u2", "c2", false); ok || status != http.StatusServiceUnavailable {
		t.Fatalf("second ordinary request on clamped controller got ok=%v status=%d, want 503", ok, status)
	}
	relEqRebuild, _, _, _, ok := eqAC.Acquire(context.Background(), "u3", "c3", true)
	if !ok {
		t.Fatal("expected reserved rebuild slot on clamped equal-capacity controller")
	}
	relEqRebuild()
	relEqNorm()

	// Concurrent race hammer.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rel, _, _, _, admitted := ac.Acquire(context.Background(), "u-race", "c-race", id%2 == 0)
			if admitted {
				time.Sleep(time.Millisecond)
				rel()
			}
		}(i)
	}
	wg.Wait()

	ac.Close()
	_, _, status, code, ok = ac.Acquire(context.Background(), "u-after", "c-after", false)
	if ok || status != http.StatusServiceUnavailable || code != "temporary_unavailable" {
		t.Fatalf("after Close got ok=%v status=%d code=%q", ok, status, code)
	}
}

func TestResponseCompressionNegotiation(t *testing.T) {
	largePayload := []byte(`{"records":[` + strings.Repeat(`{"id":"item-001","body":"aaaaaaaaaaaaaaaaaaaa"},`, 200) + `{"id":"end"}]}`)
	smallPayload := []byte(`{"ok":true}`)

	// Accepts gzip on >4 KiB compresses losslessly.
	req := httptest.NewRequest(http.MethodPost, "/sync/pull", nil)
	req.Header.Set("Accept-Encoding", "br, gzip;q=0.8")
	rec := httptest.NewRecorder()
	writeNegotiatedJSON(rec, req, http.StatusOK, largePayload)
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", rec.Header().Get("Content-Encoding"))
	}
	if !strings.Contains(rec.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("Vary = %q, want Accept-Encoding", rec.Header().Get("Vary"))
	}
	gr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	decoded, err := io.ReadAll(gr)
	_ = gr.Close()
	if err != nil || !bytes.Equal(decoded, largePayload) {
		t.Fatalf("round-trip decompressed bytes mismatch (err=%v)", err)
	}

	// Explicit gzip;q=0 overrides wildcard *.
	reqRefuse := httptest.NewRequest(http.MethodPost, "/sync/pull", nil)
	reqRefuse.Header.Set("Accept-Encoding", "*, gzip;q=0")
	recRefuse := httptest.NewRecorder()
	writeNegotiatedJSON(recRefuse, reqRefuse, http.StatusOK, largePayload)
	if recRefuse.Header().Get("Content-Encoding") != "" {
		t.Fatalf("Content-Encoding = %q, want empty on gzip;q=0", recRefuse.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(recRefuse.Body.Bytes(), largePayload) {
		t.Fatal("uncompressed body mismatch")
	}

	// Small payloads <= 4 KiB are not compressed.
	reqSmall := httptest.NewRequest(http.MethodPost, "/sync/pull", nil)
	reqSmall.Header.Set("Accept-Encoding", "gzip")
	recSmall := httptest.NewRecorder()
	writeNegotiatedJSON(recSmall, reqSmall, http.StatusOK, smallPayload)
	if recSmall.Header().Get("Content-Encoding") != "" {
		t.Fatalf("small payload should not be compressed, got %q", recSmall.Header().Get("Content-Encoding"))
	}
}

func TestWakeupPayloadParserAndEventHub(t *testing.T) {
	k1 := "0123456789abcdef0123456789abcdef"
	k2 := "fedcba9876543210fedcba9876543210"

	all, keys, ok := ParseWakeupPayload(`{"v":1,"keys":["` + k1 + `","` + k2 + `"]}`)
	if !ok || all || len(keys) != 2 || keys[0] != k1 {
		t.Fatalf("valid keys payload failed: all=%v keys=%v ok=%v", all, keys, ok)
	}
	all, keys, ok = ParseWakeupPayload(`{"v":1,"all":true}`)
	if !ok || !all || len(keys) != 0 {
		t.Fatalf("valid all payload failed: all=%v keys=%v ok=%v", all, keys, ok)
	}
	for _, bad := range []string{
		`{"v":2,"keys":["` + k1 + `"]}`,
		`{"v":1,"keys":[]}`,
		`{"v":1,"keys":["not-hex"]}`,
		`{"v":1,"all":false}`,
		`{"v":1,"all":true,"keys":["` + k1 + `"]}`,
		`{"v":1,"extra":1,"all":true}`,
		`{"v":1,"all":true}{"v":1,"all":true}`,
	} {
		if _, _, valid := ParseWakeupPayload(bad); valid {
			t.Fatalf("expected invalid wakeup payload %q to be rejected", bad)
		}
	}

	hub := NewEventHub(2, 1)
	s1, err := hub.Register("u1", "c1", 1, []string{k1})
	if err != nil {
		t.Fatalf("register s1: %v", err)
	}
	if _, err := hub.Register("u1", "c2", 1, []string{k1}); err != ErrTooManySubscribers {
		t.Fatalf("per-principal cap expected ErrTooManySubscribers, got %v", err)
	}
	s2, err := hub.Register("u2", "c2", 1, []string{k2})
	if err != nil {
		t.Fatalf("register s2: %v", err)
	}
	if _, err := hub.Register("u3", "c3", 1, []string{k1}); err != ErrTooManySubscribers {
		t.Fatalf("global cap expected ErrTooManySubscribers, got %v", err)
	}

	// Notify k1 wakes s1 only (coalesced on repeat).
	hub.NotifyKeys([]string{k1})
	hub.NotifyKeys([]string{k1})
	select {
	case <-s1.NotifyCh:
	default:
		t.Fatal("expected s1 to be notified")
	}
	select {
	case <-s2.NotifyCh:
		t.Fatal("did not expect s2 to be notified for k1")
	default:
	}

	// UpdateRoutingKeys moves s1 from k1 to k2.
	hub.UpdateRoutingKeys(s1.ID, []string{k2})
	hub.NotifyKeys([]string{k1})
	select {
	case <-s1.NotifyCh:
		t.Fatal("s1 should no longer receive k1")
	default:
	}
	hub.NotifyKeys([]string{k2})
	select {
	case <-s1.NotifyCh:
	default:
		t.Fatal("s1 should receive k2 after update")
	}
	select {
	case <-s2.NotifyCh:
	default:
		t.Fatal("s2 should receive k2")
	}

	hub.Close()
	select {
	case <-s1.DoneCh:
	default:
		t.Fatal("s1.DoneCh must be closed on hub.Close")
	}
	if hub.ActiveCount() != 0 {
		t.Fatalf("ActiveCount = %d, want 0 after Close", hub.ActiveCount())
	}
}

func TestServeEventsSSEAndLiveCapabilities(t *testing.T) {
	k1 := "0123456789abcdef0123456789abcdef"
	routingResp := []byte(`{"stream_generation":"gen-1","client_generation":3,"scope_set_version":1,"routing_keys":["` + k1 + `"]}`)
	db, _ := newReadinessTestDB(t, routingResp, nil)
	hub := NewEventHub(16, 4)
	t.Cleanup(hub.Close)

	secret := []byte("sse-test-secret-key-0123456789ab")
	handler := NewHandler(Config{
		DB:                   db,
		JWTSecret:            secret,
		EventHub:             hub,
		SSEHeartbeatInterval: 30 * time.Millisecond,
	})
	srv := httptest.NewServer(handler.Routes())
	t.Cleanup(srv.Close)

	// Advertises live_events_v1 when EventHub is configured.
	if !strings.Contains(handler.capabilitiesHeader, "live_events_v1") {
		t.Fatalf("capabilitiesHeader = %q, want live_events_v1", handler.capabilitiesHeader)
	}

	sign := func(exp time.Time) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"sub": "u1",
			"exp": exp.Unix(),
		})
		s, err := tok.SignedString(secret)
		if err != nil {
			t.Fatalf("sign: %v", err)
		}
		return s
	}

	// Rejects bearer token in query string.
	reqBadQuery, _ := http.NewRequest(http.MethodGet, srv.URL+"/sync/events?token=secret", nil)
	reqBadQuery.Header.Set("Authorization", "Bearer "+sign(time.Now().Add(time.Hour)))
	reqBadQuery.Header.Set("X-Synchro-Client-ID", "c1")
	reqBadQuery.Header.Set("X-Synchro-Client-Generation", "3")
	respBadQuery, err := srv.Client().Do(reqBadQuery)
	if err != nil {
		t.Fatalf("do bad query: %v", err)
	}
	_ = respBadQuery.Body.Close()
	if respBadQuery.StatusCode != http.StatusBadRequest {
		t.Fatalf("query token status = %d, want 400", respBadQuery.StatusCode)
	}

	// Rejects mismatched client_generation with 409 client_generation_expired.
	reqStaleGen, _ := http.NewRequest(http.MethodGet, srv.URL+"/sync/events", nil)
	reqStaleGen.Header.Set("Authorization", "Bearer "+sign(time.Now().Add(time.Hour)))
	reqStaleGen.Header.Set("X-Synchro-Client-ID", "c1")
	reqStaleGen.Header.Set("X-Synchro-Client-Generation", "2")
	respStaleGen, err := srv.Client().Do(reqStaleGen)
	if err != nil {
		t.Fatalf("do stale gen: %v", err)
	}
	bodyStale, _ := io.ReadAll(respStaleGen.Body)
	_ = respStaleGen.Body.Close()
	if respStaleGen.StatusCode != http.StatusConflict {
		t.Fatalf("stale gen status = %d, want 409 (body=%s)", respStaleGen.StatusCode, string(bodyStale))
	}
	var env protocolErrorEnvelope
	if err := json.Unmarshal(bodyStale, &env); err != nil || env.Error.Code != "client_generation_expired" || env.Error.CurrentClientGeneration == nil || *env.Error.CurrentClientGeneration != 3 {
		t.Fatalf("unexpected stale gen body: %s", string(bodyStale))
	}

	// Establishes uncompressed SSE stream, emits ready, invalidate, and heartbeat.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reqSSE, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/sync/events", nil)
	reqSSE.Header.Set("Authorization", "Bearer "+sign(time.Now().Add(time.Hour)))
	reqSSE.Header.Set("Accept", "text/event-stream")
	reqSSE.Header.Set("Accept-Encoding", "gzip")
	reqSSE.Header.Set("X-Synchro-Client-ID", "c1")
	reqSSE.Header.Set("X-Synchro-Client-Generation", "3")

	respSSE, err := srv.Client().Do(reqSSE)
	if err != nil {
		t.Fatalf("do sse: %v", err)
	}
	defer func() { _ = respSSE.Body.Close() }()
	if respSSE.StatusCode != http.StatusOK {
		t.Fatalf("sse status = %d, want 200", respSSE.StatusCode)
	}
	if respSSE.Header.Get("Content-Encoding") != "" {
		t.Fatalf("SSE must never be compressed, got Content-Encoding=%q", respSSE.Header.Get("Content-Encoding"))
	}
	if !strings.HasPrefix(respSSE.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", respSSE.Header.Get("Content-Type"))
	}

	reader := bufio.NewReader(respSSE.Body)
	readLine := func() string {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read sse line: %v", err)
		}
		return line
	}

	if got := readLine(); got != "event: ready\n" {
		t.Fatalf("first line = %q, want event: ready", got)
	}
	if got := readLine(); got != "data: {}\n" {
		t.Fatalf("second line = %q, want data: {}", got)
	}
	_ = readLine() // blank separator

	hub.NotifyKeys([]string{k1})
	sawInvalidate := false
	sawHeartbeat := false
	deadline := time.Now().Add(2 * time.Second)
	for !(sawInvalidate && sawHeartbeat) && time.Now().Before(deadline) {
		line := readLine()
		if line == "event: invalidate\n" {
			sawInvalidate = true
		}
		if line == ": heartbeat\n" {
			sawHeartbeat = true
		}
	}
	if !sawInvalidate || !sawHeartbeat {
		t.Fatalf("sawInvalidate=%v sawHeartbeat=%v, want both true", sawInvalidate, sawHeartbeat)
	}

	// StartDraining marks readiness false and closes active SSE stream cleanly.
	handler.StartDraining()
	recReady := httptest.NewRecorder()
	handler.Routes().ServeHTTP(recReady, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if recReady.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining /ready status = %d, want 503", recReady.Code)
	}
}

func TestAdmissionLongClientIDsHaveIndependentBudgets(t *testing.T) {
	ac := NewAdmissionController(AdmissionConfig{ClientBurst: 1, ClientRatePerSecond: 0.01})
	defer ac.Close()
	prefix := strings.Repeat("x", 256)
	for _, suffix := range []string{"a", "b"} {
		clientID := prefix + suffix
		release, _, _, _, ok := ac.Acquire(context.Background(), "user", clientID, false)
		if !ok {
			t.Fatal("first request for a distinct long client ID was rejected")
		}
		release()
		if _, _, status, _, ok := ac.Acquire(context.Background(), "user", clientID, false); ok || status != http.StatusTooManyRequests {
			t.Fatal("repeated long client ID did not exhaust its burst")
		}
	}
}

func TestAdmissionPerPrincipalIsolationAndReauthLeadWindow(t *testing.T) {
	ac := NewAdmissionController(AdmissionConfig{
		MaxActiveSync:                 32,
		MaxActiveRebuilds:             4,
		MaxConcurrentPerPrincipal:     8,
		ClientRatePerSecond:           1,
		ClientBurst:                   2,
		IdleLimiterTTL:                time.Minute,
		MaxTrackedClients:             16,
		MaxTrackedClientsPerPrincipal: 8,
		PrincipalBurst:                2,
		PrincipalRatePerSecond:        0.01,
	})
	defer ac.Close()

	// Victim principal u-victim uses 1 token on c-v1.
	rel, _, _, _, ok := ac.Acquire(context.Background(), "u-victim", "c-v1", false)
	if !ok {
		t.Fatal("victim first acquire failed")
	}
	rel()

	// Rotate IDs below the tracking cap to isolate the principal rate budget.
	for i, cid := range []string{"c-a1", "c-a2", "c-a3", "c-a4"} {
		r, _, status, code, admitted := ac.Acquire(context.Background(), "u-attacker", cid, false)
		if i < 2 {
			if !admitted {
				t.Fatal("attacker was rejected before exhausting the principal burst")
			}
			r()
		} else if admitted || status != http.StatusTooManyRequests || code != "retry_later" {
			t.Fatal("rotating client IDs bypassed the principal rate limit")
		}
	}

	// Victim still has remaining burst available.
	rel2, _, _, _, ok := ac.Acquire(context.Background(), "u-victim", "c-v1", false)
	if !ok {
		t.Fatal("victim should remain isolated from attacker churn")
	}
	rel2()

	// Credential query parameters are rejected before auth runs (even without Authorization header).
	db, _ := newReadinessTestDB(t, []byte(`{"ready":true}`), nil)
	secret := []byte("reauth-test-secret-key-012345678")
	routes := Routes(Config{DB: db, JWTSecret: secret})
	recQuery := httptest.NewRecorder()
	routes.ServeHTTP(recQuery, httptest.NewRequest(http.MethodPost, "/sync/pull?access_token=leaked", nil))
	if recQuery.Code != http.StatusBadRequest {
		t.Fatalf("query credential before auth status = %d, want 400", recQuery.Code)
	}

	// Token expiring within 30s lead window immediately emits event: reauth after event: ready.
	k1 := "0123456789abcdef0123456789abcdef"
	routingResp := []byte(`{"stream_generation":"gen-1","client_generation":1,"scope_set_version":1,"routing_keys":["` + k1 + `"]}`)
	dbSSE, _ := newReadinessTestDB(t, routingResp, nil)
	hub := NewEventHub(8, 4)
	t.Cleanup(hub.Close)
	h := NewHandler(Config{
		DB:                   dbSSE,
		JWTSecret:            secret,
		EventHub:             hub,
		SSEHeartbeatInterval: time.Second,
	})
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	shortTok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": "u-reauth",
		"exp": time.Now().Add(15 * time.Second).Unix(),
	})
	signed, err := shortTok.SignedString(secret)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/sync/events", nil)
	req.Header.Set("Authorization", "Bearer "+signed)
	req.Header.Set("X-Synchro-Client-ID", "c1")
	req.Header.Set("X-Synchro-Client-Generation", "1")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("do sse: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	reader := bufio.NewReader(resp.Body)
	lines := make([]string, 0, 6)
	for i := 0; i < 6; i++ {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read line %d: %v", i, err)
		}
		lines = append(lines, line)
	}
	if lines[0] != "event: ready\n" || lines[3] != "event: reauth\n" {
		t.Fatalf("expected ready then immediate reauth, got %q", lines)
	}

	// Malformed routing state from PG returns 500 before SSE headers are written.
	badDB, _ := newReadinessTestDB(t, []byte(`{"stream_generation":"gen-1","client_generation":1,"scope_set_version":1,"routing_keys":["not-hex"]}`), nil)
	badHandler := NewHandler(Config{DB: badDB, JWTSecret: secret, EventHub: hub})
	recBad := httptest.NewRecorder()
	reqBad := httptest.NewRequest(http.MethodGet, "/sync/events", nil)
	reqBad.Header.Set("Authorization", "Bearer "+signed)
	reqBad.Header.Set("X-Synchro-Client-ID", "c1")
	reqBad.Header.Set("X-Synchro-Client-Generation", "1")
	badHandler.Routes().ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusInternalServerError {
		t.Fatalf("malformed routing state status = %d, want 500", recBad.Code)
	}
	if strings.Contains(recBad.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("expected JSON error, not SSE stream")
	}
}
