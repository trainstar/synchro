package synchroapi

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/trainstar/synchro/api/go/internal/testsupport"
)

func TestLiveEventsEndToEndWithPostgresListenNotify(t *testing.T) {
	db := testsupport.OpenPostgres(t)
	if err := RequireCompatibleExtension(context.Background(), db); err != nil {
		t.Fatalf("verifying compatible synchro_pg extension: %v", err)
	}
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Fatal("TEST_DATABASE_URL is required")
	}

	hub := NewEventHub(16, 4)
	t.Cleanup(hub.Close)

	listenerCtx, cancelListener := context.WithCancel(context.Background())
	t.Cleanup(cancelListener)
	listener := NewEventListener(dbURL, hub, nil)
	go listener.Run(listenerCtx)

	select {
	case <-listener.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for EventListener LISTEN readiness")
	}

	secret := []byte("test-secret-for-integration-tests")
	handler := NewHandler(Config{
		DB:                   db,
		JWTSecret:            secret,
		MinClientVersion:     "1.0.0",
		EventHub:             hub,
		ExposeMetadataRoutes: true,
		SSEHeartbeatInterval: 2 * time.Second,
	})
	srv := httptest.NewServer(handler.Routes())
	t.Cleanup(srv.Close)

	userA := testsupport.UniqueName(t, "sse_live_user_a")
	userB := testsupport.UniqueName(t, "sse_live_user_b")
	clientA := testClientID(t, "sse-live-client-a")
	clientB := testClientID(t, "sse-live-client-b")
	tokenA := testToken(userA)
	tokenB := testToken(userB)
	connA := connectClient(t, srv, tokenA, clientA)
	connB := connectClient(t, srv, tokenB, clientB)

	openStream := func(token, clientID string, gen int64) <-chan string {
		streamCtx, cancelStream := context.WithCancel(context.Background())
		t.Cleanup(cancelStream)
		req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, srv.URL+"/sync/events", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-App-Version", "1.0.0")
		req.Header.Set("X-Synchro-Client-ID", clientID)
		req.Header.Set("X-Synchro-Client-Generation", strconv.FormatInt(gen, 10))
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("connect /sync/events: %v", err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("/sync/events status = %d, want 200", resp.StatusCode)
		}
		lines := make(chan string, 32)
		go func() {
			reader := bufio.NewReader(resp.Body)
			for {
				line, readErr := reader.ReadString('\n')
				if readErr != nil {
					close(lines)
					return
				}
				lines <- line
			}
		}()
		return lines
	}

	waitForLine := func(lines <-chan string, want string, timeout time.Duration) {
		t.Helper()
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		for {
			select {
			case line, ok := <-lines:
				if !ok {
					t.Fatalf("SSE stream closed before receiving %q", want)
				}
				if line == want {
					return
				}
			case <-timer.C:
				t.Fatalf("timed out waiting for SSE line %q", want)
			}
		}
	}

	linesA := openStream(tokenA, clientA, connA.Generation)
	linesB := openStream(tokenB, clientB, connB.Generation)
	waitForLine(linesA, "event: ready\n", 3*time.Second)
	waitForLine(linesB, "event: ready\n", 3*time.Second)

	// Drain any notifications emitted by the background WAL worker for writes
	// committed by earlier tests in this package until both streams are quiet.
	quietDeadline := time.After(5 * time.Second)
	quietTimer := time.NewTimer(350 * time.Millisecond)
drainLoop:
	for {
		select {
		case _, ok := <-linesA:
			if !ok {
				t.Fatal("SSE stream A closed while waiting for WAL quiescence")
			}
			if !quietTimer.Stop() {
				select {
				case <-quietTimer.C:
				default:
				}
			}
			quietTimer.Reset(350 * time.Millisecond)
		case _, ok := <-linesB:
			if !ok {
				t.Fatal("SSE stream B closed while waiting for WAL quiescence")
			}
			if !quietTimer.Stop() {
				select {
				case <-quietTimer.C:
				default:
				}
			}
			quietTimer.Reset(350 * time.Millisecond)
		case <-quietTimer.C:
			break drainLoop
		case <-quietDeadline:
			quietTimer.Stop()
			t.Fatal("timed out waiting for background WAL notifications to settle")
		}
	}

	// Query userA's and userB's opaque routing keys from PostgreSQL and pick a
	// routing key belonging exclusively to userA (excluding any shared scopes
	// such as global scopes assigned to every user).
	queryRoutingKeys := func(userID, clientID string) []string {
		t.Helper()
		var routingRaw []byte
		if err := db.QueryRowContext(
			context.Background(),
			"SELECT synchro.synchro_wakeup_routing_keys($1, $2)",
			userID,
			clientID,
		).Scan(&routingRaw); err != nil {
			t.Fatalf("query synchro_wakeup_routing_keys(%s): %v", userID, err)
		}
		var parsed struct {
			RoutingKeys []string `json:"routing_keys"`
		}
		if err := json.Unmarshal(routingRaw, &parsed); err != nil || len(parsed.RoutingKeys) == 0 {
			t.Fatalf("unexpected routing keys payload for %s: %s (err=%v)", userID, string(routingRaw), err)
		}
		return parsed.RoutingKeys
	}
	keysA := queryRoutingKeys(userA, clientA)
	keysB := queryRoutingKeys(userB, clientB)
	keysBSet := make(map[string]struct{}, len(keysB))
	for _, k := range keysB {
		keysBSet[k] = struct{}{}
	}
	var exclusiveKeyA string
	for _, k := range keysA {
		if _, shared := keysBSet[k]; !shared {
			exclusiveKeyA = k
			break
		}
	}
	if exclusiveKeyA == "" {
		t.Fatalf("no userA-exclusive routing key found (keysA=%v, keysB=%v)", keysA, keysB)
	}

	// Emit a keyed PG NOTIFY targeting ONLY userA's exclusive routing key.
	payload := fmt.Sprintf(`{"v":1,"keys":[%q]}`, exclusiveKeyA)
	if _, err := db.ExecContext(
		context.Background(),
		`SELECT pg_catalog.pg_notify('synchro_wakeup_v1', $1)`,
		payload,
	); err != nil {
		t.Fatalf("emit pg_notify: %v", err)
	}

	// userA receives event: invalidate; userB must NOT receive it.
	waitForLine(linesA, "event: invalidate\n", 5*time.Second)

	isolationTimer := time.NewTimer(250 * time.Millisecond)
	defer isolationTimer.Stop()
	for {
		select {
		case line, ok := <-linesB:
			if !ok {
				t.Fatal("SSE stream B closed during isolation assertion")
			}
			if line == "event: invalidate\n" {
				t.Fatal("userB received keyed invalidation belonging to userA")
			}
		case <-isolationTimer.C:
			return
		}
	}
}
