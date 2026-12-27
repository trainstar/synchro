package kotlin

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/trainstar/synchro/conformance/invariants"
	"github.com/trainstar/synchro/conformance/scenarios"
)

func TestPlatformConfigDefaultsAndBoundsPushBatchSize(t *testing.T) {
	config := Config{
		ADBPath:                  os.Args[0],
		DeviceSerial:             "emulator-5554",
		ApplicationAPKPath:       writeFixture(t, "application.apk"),
		InstrumentationAPKPath:   writeFixture(t, "instrumentation.apk"),
		ApplicationID:            "com.trainstar.synchro.conformance",
		InstrumentationComponent: "com.trainstar.test/androidx.test.runner.AndroidJUnitRunner",
		ServerURL:                "http://127.0.0.1:8090",
		AuthToken:                func(context.Context, Client) (string, error) { return "token", nil },
		Platform:                 "android",
		AppVersion:               "0.3.0",
	}
	normalized, err := normalizePlatformConfig(config)
	if err != nil {
		t.Fatalf("normalize default push batch size: %v", err)
	}
	if normalized.PushBatchSize != 100 {
		t.Fatalf("default push batch size = %d, want 100", normalized.PushBatchSize)
	}
	config.PushBatchSize = 1000
	if normalized, err = normalizePlatformConfig(config); err != nil || normalized.PushBatchSize != 1000 {
		t.Fatalf("normalize maximum push batch size: %d, %v", normalized.PushBatchSize, err)
	}
	config.PushBatchSize = 1001
	if _, err := normalizePlatformConfig(config); err == nil {
		t.Fatal("oversized push batch size passed platform validation")
	}
}

func TestDecodeResultRejectsInvalidRetainedDeleteProof(t *testing.T) {
	for _, fields := range []string{
		`"rows_affected":0,"retained_delete_captured":false`,
		`"rows_affected":1,"retained_delete_captured":true`,
		`"retained_delete_captured":true`,
	} {
		data := `{` + fields + `,"process_id":"1234","database_identity_fingerprint":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","transport_observations":{"observations":[],"overflowed":false,"sequence_checkpoint":0}}`
		if _, err := decodeResult([]byte(data)); err == nil {
			t.Fatalf("accepted invalid retained delete proof: %s", fields)
		}
	}
}

func TestAdapterReversePortSelectsOnlyLoopbackServers(t *testing.T) {
	tests := []struct {
		serverURL string
		port      int
		required  bool
	}{
		{serverURL: "http://127.0.0.1:8090", port: 8090, required: true},
		{serverURL: "http://localhost", port: 80, required: true},
		{serverURL: "https://[::1]", port: 443, required: true},
		{serverURL: "https://adapter.example.test:8443", required: false},
	}
	for _, test := range tests {
		port, required, err := adapterReversePort(test.serverURL)
		if err != nil {
			t.Fatalf("select adapter reverse for %q: %v", test.serverURL, err)
		}
		if port != test.port || required != test.required {
			t.Errorf("adapter reverse for %q = %d, %t", test.serverURL, port, required)
		}
	}
}

func TestRestartInvariantCheckRejectsUnreplacedProcess(t *testing.T) {
	before := restartInvariantCaptureFixture("process-a", testDigest)
	after := restartInvariantCaptureFixture("process-a", testDigest)
	err := checkRestartInvariants(Client{UserID: "user-a", ClientID: "client-a"}, before, after)
	if err == nil || !strings.Contains(err.Error(), string(invariants.RuleStateForkProcessNotReplaced)) {
		t.Fatalf("unreplaced process invariant result = %v", err)
	}
}

func TestRestartInvariantCheckRejectsChangedDatabaseFingerprint(t *testing.T) {
	before := restartInvariantCaptureFixture("process-a", testDigest)
	after := restartInvariantCaptureFixture("process-b", strings.Repeat("b", 64))
	err := checkRestartInvariants(Client{UserID: "user-a", ClientID: "client-a"}, before, after)
	if err == nil || !strings.Contains(err.Error(), string(invariants.RuleStateForkDatabaseIdentityChanged)) {
		t.Fatalf("changed fingerprint invariant result = %v", err)
	}
}

func TestRestartInvariantCheckRejectsChangedDurableStateFingerprintWithinDetailBounds(t *testing.T) {
	before := restartInvariantCaptureFixture("process-a", testDigest)
	after := restartInvariantCaptureFixture("process-b", testDigest)
	after.DurableStateFingerprint = strings.Repeat("b", 64)
	if err := checkRestartInvariants(Client{UserID: "user-a", ClientID: "client-a"}, before, after); err == nil || !strings.Contains(err.Error(), string(invariants.RuleStateForkDurableStateChanged)) {
		t.Fatalf("changed durable fingerprint invariant result = %v", err)
	}
}

func TestRestartInvariantCheckUsesAggregateEvidenceAboveDetailBounds(t *testing.T) {
	before := restartInvariantCaptureFixture("process-a", testDigest)
	after := restartInvariantCaptureFixture("process-b", testDigest)
	rowCount := maximumRows + 1
	before.ApplicationRowCount = &rowCount
	before.ApplicationRows = nil
	after.ApplicationRowCount = &rowCount
	after.ApplicationRows = nil

	if err := checkRestartInvariants(Client{UserID: "user-a", ClientID: "client-a"}, before, after); err != nil {
		t.Fatalf("aggregate restart evidence failed: %v", err)
	}
	after.DurableStateFingerprint = strings.Repeat("b", 64)
	err := checkRestartInvariants(Client{UserID: "user-a", ClientID: "client-a"}, before, after)
	if err == nil || !strings.Contains(err.Error(), string(invariants.RuleStateForkDurableStateChanged)) {
		t.Fatalf("changed aggregate fingerprint invariant result = %v", err)
	}
}

func TestDiscardRelaunchedClientInvalidatesEveryClientOnClosedHost(t *testing.T) {
	host := &Session{}
	otherHost := &Session{}
	target := &platformClient{client: Client{Key: "target"}, session: &clientSession{host: host}, started: true}
	peer := &platformClient{client: Client{Key: "peer"}, session: &clientSession{host: host}, started: true}
	other := &platformClient{client: Client{Key: "other"}, session: &clientSession{host: otherHost}, started: true}
	platform := &Platform{
		host: host,
		clients: map[string]*platformClient{
			"target": target,
			"peer":   peer,
			"other":  other,
		},
	}

	platform.discardRelaunchedClient(target)

	if platform.host != nil || target.session != nil || !target.terminated || target.started {
		t.Fatalf("target was not invalidated: host %#v target %#v", platform.host, target)
	}
	if peer.session != nil || !peer.terminated || peer.started {
		t.Fatalf("peer on closed host was not invalidated: %#v", peer)
	}
	if other.session == nil || other.terminated || !other.started {
		t.Fatalf("client on another host changed: %#v", other)
	}
}

func TestProcessReplacementRejectsActivePeerBeforeHostTermination(t *testing.T) {
	host := &Session{}
	target := &platformClient{client: Client{Key: "target"}, session: &clientSession{host: host}}
	peer := &platformClient{
		client:     Client{Key: "peer"},
		session:    &clientSession{host: host},
		activeCall: &pausedCall{id: "active"},
	}
	platform := &Platform{
		host: host,
		clients: map[string]*platformClient{
			"target": target,
			"peer":   peer,
		},
	}

	platform.installMu.Lock()
	defer platform.installMu.Unlock()
	target.mu.Lock()
	defer target.mu.Unlock()
	if _, err := platform.lockPeerClientsForProcessReplacement(target); err == nil {
		t.Fatal("process replacement accepted an active peer")
	}
	if platform.host != host || target.session == nil || peer.session == nil {
		t.Fatal("active peer rejection changed the shared host")
	}
}

func TestProcessReplacementRetainsPeerLocksUntilHostReplacementFinishes(t *testing.T) {
	target := &platformClient{client: Client{Key: "target"}, session: &clientSession{host: &Session{}}}
	peer := &platformClient{client: Client{Key: "peer"}, session: &clientSession{host: &Session{}}}
	platform := &Platform{clients: map[string]*platformClient{"target": target, "peer": peer}}

	platform.installMu.Lock()
	target.mu.Lock()
	peers, err := platform.lockPeerClientsForProcessReplacement(target)
	if err != nil {
		t.Fatalf("lock replacement peers: %v", err)
	}
	acquired := make(chan struct{})
	go func() {
		peer.mu.Lock()
		close(acquired)
		peer.mu.Unlock()
	}()
	select {
	case <-acquired:
		t.Fatal("peer operation lock was released during host replacement")
	case <-time.After(20 * time.Millisecond):
	}
	unlockPlatformClients(peers)
	target.mu.Unlock()
	platform.installMu.Unlock()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("peer operation lock did not release after host replacement")
	}
}

func TestResponseLossGapMarksHostPeersUnavailable(t *testing.T) {
	host := &Session{}
	otherHost := &Session{}
	target := &platformClient{client: Client{Key: "target"}, session: &clientSession{host: host}, started: true}
	peer := &platformClient{client: Client{Key: "peer"}, session: &clientSession{host: host}, started: true}
	other := &platformClient{client: Client{Key: "other"}, session: &clientSession{host: otherHost}, started: true}
	platform := &Platform{
		host:                   host,
		pendingHostReplacement: target,
		clients: map[string]*platformClient{
			"target": target,
			"peer":   peer,
			"other":  other,
		},
	}

	platform.markHostUnavailable(host)

	if platform.pendingHostReplacement != target {
		t.Fatal("response-loss host replacement was cleared before relaunch")
	}
	if target.session != nil || !target.terminated || target.started {
		t.Fatalf("response-loss target remained available: %#v", target)
	}
	if peer.session != nil || !peer.terminated || peer.started {
		t.Fatalf("response-loss peer remained available: %#v", peer)
	}
	if err := peer.available("synchronization"); err == nil {
		t.Fatal("response-loss peer accepted synchronization during the replacement gap")
	}
	if other.session == nil || other.terminated || !other.started {
		t.Fatalf("client on another host changed: %#v", other)
	}
}

func TestPlatformClientAvailabilityAllowsOnlyPausedApply(t *testing.T) {
	for _, test := range []struct {
		name          string
		operation     string
		session       bool
		terminated    bool
		pendingLoss   bool
		activeCall    *pausedCall
		wantAvailable bool
	}{
		{name: "idle apply", operation: "apply", session: true, wantAvailable: true},
		{name: "idle synchronization", operation: "synchronization", session: true, wantAvailable: true},
		{name: "paused apply", operation: "apply", session: true, activeCall: &pausedCall{id: "recovery", paused: true}, wantAvailable: true},
		{name: "running apply", operation: "apply", session: true, activeCall: &pausedCall{id: "running"}},
		{name: "paused synchronization", operation: "synchronization", session: true, activeCall: &pausedCall{paused: true}},
		{name: "paused lifecycle", operation: "lifecycle", session: true, activeCall: &pausedCall{paused: true}},
		{name: "paused begin-call", operation: "begin-call", session: true, activeCall: &pausedCall{paused: true}},
		{name: "terminated paused apply", operation: "apply", session: true, terminated: true, activeCall: &pausedCall{paused: true}},
		{name: "no session paused apply", operation: "apply", activeCall: &pausedCall{paused: true}},
		{name: "pending loss paused apply", operation: "apply", session: true, pendingLoss: true, activeCall: &pausedCall{paused: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := &platformClient{terminated: test.terminated, activeCall: test.activeCall}
			if test.session {
				state.session = &clientSession{}
			}
			if test.pendingLoss {
				state.pendingLoss = &pendingResponseLoss{}
			}
			paused := state.activeCall != nil && state.activeCall.paused
			if err := state.available(test.operation); (err == nil) != test.wantAvailable {
				t.Fatalf("availability for %s = %v, want available=%t", test.operation, err, test.wantAvailable)
			}
			if state.activeCall != test.activeCall || state.activeCall != nil && state.activeCall.paused != paused {
				t.Fatal("availability check changed the active call or its pause")
			}
		})
	}
}

func TestInstallRejectsPendingHostReplacement(t *testing.T) {
	pending := &platformClient{client: Client{Key: "pending"}}
	platform := &Platform{
		pendingHostReplacement: pending,
		clients:                make(map[string]*platformClient),
	}
	err := platform.Install(context.Background(), InstallRequest{
		Client:         Client{Key: "new", UserID: "user", ClientID: "client", DatabaseKey: "new.sqlite"},
		Initialization: "empty",
	})
	if err == nil || !strings.Contains(err.Error(), "host replacement is pending") {
		t.Fatalf("install during host replacement = %v", err)
	}
}

func TestRestartPeerInvariantComparison(t *testing.T) {
	peer := restartPeerCapture{
		client: &platformClient{client: Client{Key: "peer", UserID: "user-a", ClientID: "client-peer"}},
		before: restartInvariantCaptureFixture("process-a", testDigest),
	}
	after := restartInvariantCaptureFixture("process-b", testDigest)
	if err := checkRestartPeerInvariant(peer, after); err != nil {
		t.Fatalf("matching peer restart invariant failed: %v", err)
	}
	after.DurableStateFingerprint = strings.Repeat("b", 64)
	err := checkRestartPeerInvariant(peer, after)
	if err == nil || !strings.Contains(err.Error(), string(invariants.RuleStateForkDurableStateChanged)) {
		t.Fatalf("changed peer restart invariant result = %v", err)
	}
}

func TestEffectivePublicMethodStartsReopenedClientForSyncNow(t *testing.T) {
	if got := effectivePublicMethod("sync-now", false); got != "start" {
		t.Fatalf("reopened sync-now method = %q, want start", got)
	}
	if got := effectivePublicMethod("sync-now", true); got != "sync-now" {
		t.Fatalf("started sync-now method = %q", got)
	}
}

func restartInvariantCaptureFixture(processID, fingerprint string) Result {
	status := "stopped"
	zero := 0
	maintenanceCursor := int64(0)
	empty := json.RawMessage(`[]`)
	return Result{
		Status:                          &status,
		ApplicationRowCount:             &zero,
		MutationLedgerCount:             &zero,
		RetainedMutationCount:           &zero,
		MutationOutcomeCount:            &zero,
		SealedBatchCount:                &zero,
		RejectedMutationCount:           &zero,
		ScopeStateCount:                 &zero,
		ScopeRowCount:                   &zero,
		ProvenanceCount:                 &zero,
		RowMetadataCount:                &zero,
		RebuildAttemptCount:             &zero,
		RebuildReceiptCount:             &zero,
		DurableStateFingerprint:         testDigest,
		Schema:                          json.RawMessage(`null`),
		ApplicationRows:                 empty,
		RetainedMutations:               empty,
		RejectedMutations:               empty,
		ScopeStates:                     empty,
		ScopeRows:                       empty,
		RowMetadata:                     empty,
		Checkpoints:                     empty,
		Provenance:                      empty,
		RebuildAttempts:                 empty,
		RebuildReceipts:                 empty,
		RebuildReceiptProofs:            empty,
		ProvenanceMaintenanceWorkCursor: &maintenanceCursor,
		ProcessID:                       processID,
		DatabaseIdentityFingerprint:     fingerprint,
	}
}

func TestPlatformTemporaryUnavailablePushFaultIsTargetedAndHeldUntilRelease(t *testing.T) {
	upstreamCalls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		upstreamCalls++
		response.Header().Set("Content-Type", "application/json")
		_, _ = response.Write([]byte(`{"upstream":true}`))
	}))
	defer upstream.Close()
	platform, err := NewPlatform(Config{
		ADBPath:                  os.Args[0],
		DeviceSerial:             "emulator-5554",
		ApplicationAPKPath:       writeFixture(t, "application.apk"),
		InstrumentationAPKPath:   writeFixture(t, "instrumentation.apk"),
		ApplicationID:            "com.trainstar.synchro.conformance",
		InstrumentationComponent: "com.trainstar.test/androidx.test.runner.AndroidJUnitRunner",
		ServerURL:                upstream.URL,
		AuthToken:                func(context.Context, Client) (string, error) { return "token", nil },
		Platform:                 "android",
		AppVersion:               "0.3.0",
	})
	if err != nil {
		t.Fatalf("create Kotlin Android platform: %v", err)
	}
	defer func() {
		if err := platform.Close(context.Background()); err != nil {
			t.Fatalf("close Kotlin Android platform: %v", err)
		}
	}()
	operation := scenarios.Operation{
		ContractOperation: "push",
		Name:              "submit",
		Payload:           temporaryUnavailablePushDispatchPayload(),
		WireFault:         &scenarios.WireFaultControl{Mode: "temporary_unavailable"},
	}
	release, armed, err := platform.armTemporaryUnavailablePush([]scenarios.Operation{operation})
	if err != nil || !armed {
		t.Fatalf("arm temporary unavailable push fault: armed %t, error %v", armed, err)
	}
	defer release()

	postRaw := func(payload string) (*http.Response, []byte) {
		t.Helper()
		response, err := http.Post(platform.config.ServerURL+"/sync/push", "application/json", strings.NewReader(payload))
		if err != nil {
			t.Fatalf("post proxied push: %v", err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil {
			t.Fatalf("read proxied push response: %v", err)
		}
		return response, body
	}
	post := func(clientID, batchID string) (*http.Response, []byte) {
		t.Helper()
		return postRaw(`{"client_id":"` + clientID + `","batch_id":"` + batchID + `"}`)
	}

	response, _ := postRaw(`{"client_id":"client-a"}`)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("malformed non-targeted push status = %d, want 200", response.StatusCode)
	}
	response, _ = post("client-b", "batch-a")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("non-targeted push status = %d, want 200", response.StatusCode)
	}
	response, body := post("client-a", "runtime-batch-a")
	if response.StatusCode != http.StatusServiceUnavailable || response.Header.Get("Retry-After") != "5" || !strings.Contains(string(body), `"temporary_unavailable"`) {
		t.Fatalf("temporary unavailable response = status %d, retry-after %q, body %q", response.StatusCode, response.Header.Get("Retry-After"), body)
	}
	response, body = post("client-a", "runtime-batch-a")
	if response.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), `"temporary_unavailable"`) {
		t.Fatalf("retried push result = status %d, body %q", response.StatusCode, body)
	}
	if upstreamCalls != 2 {
		t.Fatalf("armed fault forwarded a targeted push upstream, calls = %d", upstreamCalls)
	}
	release()
	response, _ = post("client-a", "runtime-batch-a")
	if response.StatusCode != http.StatusOK || upstreamCalls != 3 {
		t.Fatalf("released push result = status %d, upstream calls %d", response.StatusCode, upstreamCalls)
	}
}

func TestPlatformSealedRetryPushInjects429Then503AndRejectsChangedBytes(t *testing.T) {
	operation := scenarios.Operation{
		ContractOperation: "push",
		Name:              "submit",
		Payload: json.RawMessage(`{
			"authenticated_user_id":"user-a",
			"request":{"client_id":"client-a","client_generation":1,"batch_id":"authored-batch","schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"mutations":[{"mutation_id":"authored-mutation","table":"items","pk":{"id":"row"},"authored_schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"op":"insert","client_version":"2032-01-02T03:04:05.000000Z","columns":{"value":"value"}}]},
			"delivery":"apply","commit_lsn":"1","end_lsn":"2"
		}`),
		WireFault: &scenarios.WireFaultControl{Mode: "sealed_retry"},
	}
	requestBody := `{"client_id":"client-a","client_generation":7,"batch_id":"runtime-batch","schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"mutations":[{"mutation_id":"runtime-mutation"}]}`

	t.Run("canonical sequence", func(t *testing.T) {
		platform := &Platform{}
		release, armed, err := platform.armSealedRetryPush(operation)
		if err != nil || !armed {
			t.Fatalf("arm sealed retry: %t, %v", armed, err)
		}
		defer release()
		for index, status := range []int{0, http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusConflict} {
			request := httptest.NewRequest(http.MethodPost, "/sync/push", strings.NewReader(requestBody))
			response := httptest.NewRecorder()
			intercepted := platform.serveSealedRetryPush(response, request)
			if status == 0 && intercepted {
				t.Fatalf("attempt %d was intercepted, want upstream forwarding", index+1)
			}
			wantRetryAfter := "5"
			if status == http.StatusConflict {
				wantRetryAfter = ""
			}
			if status != 0 && (!intercepted || response.Code != status || response.Header().Get("Retry-After") != wantRetryAfter) {
				t.Fatalf("attempt %d = intercepted %t, status %d, retry-after %q", index+1, intercepted, response.Code, response.Header().Get("Retry-After"))
			}
		}
		if err := platform.validateSealedRetryPush(1); err != nil {
			t.Fatalf("validate sealed retry sequence: %v", err)
		}
	})

	// A new batch of the same size is not a replay, whether it renews the
	// mutation identities or reseals the same mutations under a new batch.
	for name, replacement := range map[string][2]string{
		"changed mutation identity": {`"runtime-mutation"`, `"changed-mutation"`},
		"changed batch identity":    {`"runtime-batch"`, `"renewed-batch"`},
	} {
		t.Run(name, func(t *testing.T) {
			platform := &Platform{}
			release, armed, err := platform.armSealedRetryPush(operation)
			if err != nil || !armed {
				t.Fatalf("arm sealed retry: %t, %v", armed, err)
			}
			defer release()
			platform.serveSealedRetryPush(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/sync/push", strings.NewReader(requestBody)))
			changed := strings.Replace(requestBody, replacement[0], replacement[1], 1)
			response := httptest.NewRecorder()
			if !platform.serveSealedRetryPush(response, httptest.NewRequest(http.MethodPost, "/sync/push", strings.NewReader(changed))) || response.Code != http.StatusBadGateway {
				t.Fatalf("changed retry = intercepted status %d, want 502", response.Code)
			}
			if err := platform.validateSealedRetryPush(1); err == nil {
				t.Fatal("changed sealed request bytes passed validation")
			}
		})
	}
}

func TestPlatformRecordsProxiedRebuildContinuationFingerprint(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		request.Body.Close()
		if err != nil || string(body) != `{"client_id":"client-a"}` {
			t.Errorf("proxied rebuild request body = %q, %v", body, err)
		}
		response.Header().Set("Content-Type", "application/json")
		response.Header().Set("Content-Encoding", "gzip")
		compressed := gzip.NewWriter(response)
		defer compressed.Close()
		_, _ = compressed.Write([]byte(`{"cursor":"continuation-a","has_more":true}`))
	}))
	defer upstream.Close()
	platform, err := NewPlatform(Config{
		ADBPath:                  os.Args[0],
		DeviceSerial:             "emulator-5554",
		ApplicationAPKPath:       writeFixture(t, "application.apk"),
		InstrumentationAPKPath:   writeFixture(t, "instrumentation.apk"),
		ApplicationID:            "com.trainstar.synchro.conformance",
		InstrumentationComponent: "com.trainstar.test/androidx.test.runner.AndroidJUnitRunner",
		ServerURL:                upstream.URL,
		AuthToken:                func(context.Context, Client) (string, error) { return "token", nil },
		Platform:                 "android",
		AppVersion:               "0.3.0",
	})
	if err != nil {
		t.Fatalf("create Kotlin Android platform: %v", err)
	}
	defer func() {
		if err := platform.Close(context.Background()); err != nil {
			t.Fatalf("close Kotlin Android platform: %v", err)
		}
	}()
	response, err := http.Post(platform.config.ServerURL+"/sync/rebuild", "application/json", strings.NewReader(`{"client_id":"client-a"}`))
	if err != nil {
		t.Fatalf("post proxied rebuild: %v", err)
	}
	body, readErr := io.ReadAll(response.Body)
	response.Body.Close()
	if readErr != nil || response.StatusCode != http.StatusOK || string(body) != `{"cursor":"continuation-a","has_more":true}` {
		t.Fatalf("proxied rebuild response = status %d, body %q, error %v", response.StatusCode, body, readErr)
	}
	platform.mu.Lock()
	observed := platform.rebuildResponseCursors["client-a"]
	platform.mu.Unlock()
	if observed != cursorFingerprint("continuation-a") {
		t.Fatalf("proxied rebuild cursor fingerprint = %q", observed)
	}
}

func TestClientOperationClassesRouteToDirectHandlers(t *testing.T) {
	tests := []struct {
		operation scenarios.Operation
		want      string
	}{
		{operation: scenarios.Operation{ContractOperation: "local", Name: "write"}, want: "apply"},
		{operation: scenarios.Operation{ContractOperation: "connect", Name: "send"}, want: "request"},
		{operation: scenarios.Operation{ContractOperation: "pull", Name: "request-page"}, want: "request"},
		{operation: scenarios.Operation{ContractOperation: "process", Name: "restart-client"}, want: "process"},
		{operation: scenarios.Operation{ContractOperation: "model", Name: "publish-schema"}, want: ""},
	}
	for _, test := range tests {
		if got := dispatchOperation(test.operation); got != test.want {
			t.Errorf("dispatch for %s/%s = %q, want %q", test.operation.ContractOperation, test.operation.Name, got, test.want)
		}
	}
}

func TestDurableFactsRejectUnknownMembers(t *testing.T) {
	facts := []byte(`[{"scope_id":"scope-a","cursor":null,"checksum":null,"generation":1,"local_checksum":"","unknown":true}]`)
	if _, err := androidCheckpointFacts(facts); err == nil {
		t.Fatal("unknown durable fact member passed strict parsing")
	}
}

func TestAggregateCountsProduceFactsWithoutDetailedRecords(t *testing.T) {
	thousand := 1000
	result := Result{ApplicationRowCount: &thousand, ProvenanceCount: &thousand}
	client := &platformClient{client: Client{UserID: "user-a", ClientID: "client-a"}}
	application, err := androidClientFactsForSource("application-rows", client, result)
	if err != nil || application.RowCount == nil || *application.RowCount != 1000 {
		t.Fatalf("aggregate application facts = %+v, %v", application, err)
	}
	provenance, err := androidClientFactsForSource("provenance", client, result)
	if err != nil || provenance.ProvenanceCount == nil || *provenance.ProvenanceCount != 1000 || len(provenance.Provenance) != 0 {
		t.Fatalf("aggregate provenance facts = %+v, %v", provenance, err)
	}
}

func TestPendingMutationFactsUseLedgerCountWithRetainedDetail(t *testing.T) {
	ledgerCount := 3
	retainedCount := 1
	result := restartInvariantCaptureFixture("process-a", testDigest)
	result.MutationLedgerCount = &ledgerCount
	result.RetainedMutationCount = &retainedCount
	result.RetainedMutations = json.RawMessage(`[{
		"mutation_id":"mutation-a",
		"local_order":0,
		"table_id":"items",
		"table_name":"items",
		"record_id":"record-a",
		"primary_key_field_id":"id",
		"primary_key_logical_type":"string",
		"operation":"insert",
		"authored_schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		"base_version":null,
		"client_version":"client-version",
		"status":"pending",
		"sealed_batch_id":null,
		"authored_fields":[]
	}]`)
	if err := validateCapturedClientState(result); err != nil {
		t.Fatalf("validate retained mutation detail against retained count: %v", err)
	}
	client := &platformClient{client: Client{UserID: "user-a", ClientID: "client-a"}}

	facts, err := androidClientFactsForSource("pending-mutations", client, result)
	if err != nil {
		t.Fatalf("map pending mutation facts: %v", err)
	}
	if facts.QueueCount == nil || *facts.QueueCount != 3 {
		t.Fatalf("queue count = %v, want ledger count 3", facts.QueueCount)
	}
	if len(facts.Queue) != 1 {
		t.Fatalf("retained queue detail count = %d, want 1", len(facts.Queue))
	}
}

func TestOperationWindowReportsMaintenanceCursorDelta(t *testing.T) {
	beforeCursor := int64(3)
	afterCursor := int64(5)
	client := platformClient{maintenanceCursor: beforeCursor}
	before := Result{ProvenanceMaintenanceWorkCursor: &beforeCursor}
	after := Result{ProvenanceMaintenanceWorkCursor: &afterCursor}
	work, err := client.maintenanceWorkDelta(before, after)
	if err != nil {
		t.Fatalf("maintenance delta failed: %v", err)
	}
	if work != 2 {
		t.Fatalf("maintenance delta = %d, want 2", work)
	}
	if _, err := client.maintenanceWorkDelta(after, before); err == nil {
		t.Fatal("backward maintenance cursor passed validation")
	}
}

func TestOperationWindowDurationReachesPublicResults(t *testing.T) {
	window := operationWindow{duration: 3 * time.Nanosecond}
	if got := synchronizationResult("idle", nil, window).DurationNanoseconds; got != 3 {
		t.Fatalf("synchronization duration = %d, want 3", got)
	}
	if got := clientCallResultWithWindow(ClientCallResult{}, window).DurationNanoseconds; got != 3 {
		t.Fatalf("client call duration = %d, want 3", got)
	}
	if got := observationWithWindow(StepObservation{}, window).DurationNanoseconds; got != 3 {
		t.Fatalf("step duration = %d, want 3", got)
	}
}

func TestTypedValuesRequireMatchingJSONPrimitiveTypes(t *testing.T) {
	valid := []TypedValue{
		{Type: "null", Value: nil},
		{Type: "string", Value: "value"},
		{Type: "bytes", Value: "AQI"},
		{Type: "boolean", Value: true},
		{Type: "integer", Value: json.Number("42")},
		{Type: "double", Value: json.Number("4.2")},
	}
	for _, value := range valid {
		if !validTypedValue(value, true) {
			t.Errorf("valid typed value %q was rejected", value.Type)
		}
	}

	invalid := []TypedValue{
		{Type: "string", Value: true},
		{Type: "boolean", Value: "true"},
		{Type: "integer", Value: "42"},
		{Type: "double", Value: "4.2"},
		{Type: "bytes", Value: true},
	}
	for _, value := range invalid {
		if validTypedValue(value, true) {
			t.Errorf("mismatched typed value %q passed validation", value.Type)
		}
	}
}

func TestTransportObservationsRequireCompleteOperationFacts(t *testing.T) {
	generation := int64(1)
	mutationCount := 1
	valid := TransportObservation{
		Sequence:            1,
		OperationClass:      "push",
		StatusCode:          200,
		DurationNanoseconds: 1,
		RequestFacts: &TransportRequestFacts{
			ClientGeneration: &generation,
			SchemaVersion:    1,
			SchemaHash:       "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			MutationCount:    &mutationCount,
		},
	}
	if err := validateTransportObservation(valid); err != nil {
		t.Fatalf("valid push observation failed: %v", err)
	}

	terminal := false
	invalid := valid
	invalid.Retryable = &terminal
	if err := validateTransportObservation(invalid); err == nil {
		t.Fatal("push success with retryability the server did not send passed")
	}
	invalid = valid
	invalid.RequestFacts = nil
	if err := validateTransportObservation(invalid); err == nil {
		t.Fatal("push observation without request facts passed")
	}
	invalid = valid
	invalid.StatusCode = 503
	retryable := true
	invalid.Retryable = &retryable
	if err := validateTransportObservation(invalid); err == nil {
		t.Fatal("HTTP failure without canonical error code passed")
	}
	errorCode := "temporary_unavailable"
	invalid.ErrorCode = &errorCode
	if err := validateTransportObservation(invalid); err != nil {
		t.Fatalf("canonical retryable failure failed: %v", err)
	}
}

func TestTransportObservationAcceptsEmptyScopePull(t *testing.T) {
	encoded := func(scopeCount string) []byte {
		return []byte(`{"sequence":1,"operation_class":"pull","status_code":200,"error_code":null,"retryable":null,"duration_nanoseconds":1,"cursor_fingerprints":[],"cursor_fingerprints_complete":true,"request_facts":{"client_generation":1,"schema_version":1,"schema_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","scope_set_version":1,"scope_count":` + scopeCount + `,"limit":1},"pull_response_facts":{"change_count":0,"has_more":false,"rebuild_scope_count":1,"checksum_count":1,"scope_cursor_fingerprints":[],"scope_cursor_fingerprints_complete":true}}`)
	}
	var valid TransportObservation
	if err := json.Unmarshal(encoded("0"), &valid); err != nil {
		t.Fatalf("decode empty-scope pull observation: %v", err)
	}
	if err := validateTransportObservation(valid); err != nil {
		t.Fatalf("empty-scope pull observation failed: %v", err)
	}
	if err := validateTransportObservation(cloneObservation(valid)); err != nil {
		t.Fatalf("cloned empty-scope pull observation failed: %v", err)
	}
	var invalid TransportObservation
	if err := json.Unmarshal(encoded("-1"), &invalid); err != nil {
		t.Fatalf("decode negative-scope pull observation: %v", err)
	}
	if err := validateTransportObservation(invalid); err == nil {
		t.Fatal("negative pull scope count passed")
	}
}

func TestMappedTransportObservationPreservesServerReportedErrorCode(t *testing.T) {
	retryable := true
	generation := int64(1)
	mutationCount := 1
	errorCode := "temporary_unavailable"
	observation := TransportObservation{
		Sequence:            1,
		OperationClass:      "push",
		StatusCode:          503,
		ErrorCode:           &errorCode,
		Retryable:           &retryable,
		DurationNanoseconds: 1,
		RequestFacts: &TransportRequestFacts{
			ClientGeneration: &generation,
			SchemaVersion:    1,
			SchemaHash:       "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			MutationCount:    &mutationCount,
		},
	}

	mapped, err := mapTransportObservation(observation)
	if err != nil {
		t.Fatalf("map transport observation: %v", err)
	}
	if mapped.Wire == nil || mapped.Wire.ErrorCode == nil || *mapped.Wire.ErrorCode != errorCode {
		t.Fatalf("mapped transport error code = %#v", mapped.Wire)
	}
}

func TestMapTransportOperationsExcludesLeadingImplicitConnect(t *testing.T) {
	protocolVersion := 3
	scopeSetVersion := int64(0)
	clientGeneration := int64(1)
	scopeCount := 1
	limit := 100
	complete := true
	operations := []scenarios.Operation{{
		ContractOperation: "pull",
		Name:              "request-page",
		Payload:           json.RawMessage(`{"scopes":[{"scope_id":"scope-a","cursor_source":"none"}],"limit":100}`),
	}}
	observations := []TransportObservation{
		{
			Sequence:            1,
			OperationClass:      "connect",
			StatusCode:          http.StatusOK,
			DurationNanoseconds: 1,
			RequestFacts: &TransportRequestFacts{
				SchemaVersion:   1,
				SchemaHash:      testDigest,
				ProtocolVersion: &protocolVersion,
				ScopeSetVersion: &scopeSetVersion,
				ScopeCount:      &scopeCount,
			},
		},
		{
			Sequence:                   2,
			OperationClass:             "pull",
			StatusCode:                 http.StatusOK,
			DurationNanoseconds:        1,
			CursorFingerprints:         []string{},
			CursorFingerprintsComplete: &complete,
			RequestFacts: &TransportRequestFacts{
				ClientGeneration: &clientGeneration,
				SchemaVersion:    1,
				SchemaHash:       testDigest,
				ScopeSetVersion:  &scopeSetVersion,
				ScopeCount:       &scopeCount,
				Limit:            &limit,
			},
			PullResponseFacts: &TransportPullResponseFacts{
				ScopeCursorFingerprints:         []string{},
				ScopeCursorFingerprintsComplete: true,
			},
		},
	}

	mapped, err := mapTransportOperations(operations, observations, Result{})
	if err != nil {
		t.Fatalf("map pull after implicit connect: %v", err)
	}
	if len(mapped) != 1 || mapped[0].Wire == nil || mapped[0].Wire.HTTPStatus != http.StatusOK {
		t.Fatalf("mapped pull = %#v", mapped)
	}
	observations[0].StatusCode = http.StatusUnauthorized
	if _, err := mapTransportOperations(operations, observations, Result{}); err == nil {
		t.Fatal("failed implicit connect passed transport mapping")
	}
	observations[0].StatusCode = http.StatusOK
	limit = 50
	if _, err := mapTransportOperations(operations, observations, Result{}); err == nil {
		t.Fatal("pull with a limit other than the authored limit passed transport mapping")
	}
}

func TestResponseLossInitialMappingValidatesImplicitConnect(t *testing.T) {
	protocolVersion := 3
	scopeSetVersion := int64(0)
	scopeCount := 0
	clientGeneration := int64(1)
	mutationCount := 1
	operations := []scenarios.Operation{{
		ContractOperation: "push",
		Name:              "submit",
		Payload: json.RawMessage(`{
			"authenticated_user_id":"user-a",
			"request":{"client_id":"client-a","client_generation":1,"batch_id":"batch-a","schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"mutations":[{"mutation_id":"mutation-a","table":"items","pk":{"id":"row-a"},"authored_schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"op":"insert","client_version":"2032-01-02T03:04:05.000000Z","columns":{"value":"value-a"}}]},
			"delivery":"apply","commit_lsn":"1","end_lsn":"2"
		}`),
	}}
	observations := []TransportObservation{
		{
			Sequence:            1,
			OperationClass:      "connect",
			StatusCode:          http.StatusOK,
			DurationNanoseconds: 1,
			RequestFacts: &TransportRequestFacts{
				SchemaVersion:   1,
				SchemaHash:      testDigest,
				ProtocolVersion: &protocolVersion,
				ScopeSetVersion: &scopeSetVersion,
				ScopeCount:      &scopeCount,
			},
		},
		{
			Sequence:            2,
			OperationClass:      "push",
			StatusCode:          http.StatusOK,
			DurationNanoseconds: 1,
			RequestFacts: &TransportRequestFacts{
				ClientGeneration: &clientGeneration,
				SchemaVersion:    1,
				SchemaHash:       testDigest,
				MutationCount:    &mutationCount,
			},
		},
	}
	if _, err := mapTransportOperations(operations, observations, Result{}); err != nil {
		t.Fatalf("map response-loss push after implicit connect: %v", err)
	}
	observations[0].StatusCode = http.StatusUnauthorized
	if _, err := mapTransportOperations(operations, observations, Result{}); err == nil {
		t.Fatal("response-loss mapping accepted a failed implicit connect")
	}
}

func TestRetainedMutationDecodesSealedBatchID(t *testing.T) {
	raw := json.RawMessage(`[{"mutation_id":"mutation-a","local_order":0,"table_id":"items","table_name":"items","record_id":"record-a","primary_key_field_id":"id","primary_key_logical_type":"string","operation":"insert","authored_schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"base_version":null,"client_version":"client-version","status":"sealed","sealed_batch_id":"batch-a","authored_fields":[]}]`)
	var values []retainedMutation
	if err := decodeFactArray(raw, &values, maximumRecords); err != nil {
		t.Fatalf("decode retained mutation: %v", err)
	}
	if len(values) != 1 || values[0].SealedBatchID == nil || *values[0].SealedBatchID != "batch-a" {
		t.Fatalf("decoded sealed batch ID = %#v", values)
	}
}

func TestAuthoredRequestFactsMustMatchObservedRequest(t *testing.T) {
	protocolVersion := 3
	scopeSetVersion := int64(0)
	scopeCount := 0
	operation := scenarios.Operation{
		ContractOperation: "connect",
		Name:              "send",
		Payload:           json.RawMessage(`{"protocol_version":3,"client_generation":null,"schema":{"version":0,"hash":""},"scope_set_version":0,"known_scopes":[]}`),
	}
	observation := TransportObservation{
		Sequence:            1,
		OperationClass:      "connect",
		StatusCode:          200,
		DurationNanoseconds: 1,
		RequestFacts: &TransportRequestFacts{
			ProtocolVersion: &protocolVersion,
			ScopeSetVersion: &scopeSetVersion,
			ScopeCount:      &scopeCount,
		},
	}
	if err := validateOperationTransportFacts(operation, observation); err != nil {
		t.Fatalf("matching connect facts failed: %v", err)
	}
	protocolVersion = 2
	if err := validateOperationTransportFacts(operation, observation); err == nil {
		t.Fatal("mismatched connect protocol version passed")
	}
}

func TestCursorSourcesBindToExactDurableFingerprints(t *testing.T) {
	checkpoint := "checkpoint-a"
	pull := scenarios.Operation{
		ContractOperation: "pull",
		Name:              "request-page",
		Payload:           json.RawMessage(`{"scopes":[{"scope_id":"scope-a","cursor_source":"local_checkpoint"}]}`),
	}
	complete := true
	pullObservation := TransportObservation{
		CursorFingerprints:         []string{cursorFingerprint(checkpoint)},
		CursorFingerprintsComplete: &complete,
	}
	source := Result{ScopeStates: json.RawMessage(`[{"scope_id":"user:user-a","cursor":"` + checkpoint + `","checksum":null,"generation":1,"local_checksum":""}]`)}
	if err := validateCursorSourceBinding(pull, pullObservation, source, nil); err != nil {
		t.Fatalf("bind pull checkpoint cursor: %v", err)
	}
	pullObservation.CursorFingerprints[0] = cursorFingerprint("different")
	if err := validateCursorSourceBinding(pull, pullObservation, source, nil); err == nil {
		t.Fatal("mismatched pull checkpoint cursor passed")
	}

	continuation := "continuation-a"
	rebuildID := "00000000-0000-4000-8000-000000000001"
	rebuild := scenarios.Operation{
		ContractOperation: "rebuild",
		Name:              "request-page",
		Payload:           json.RawMessage(`{"rebuild_id":"` + rebuildID + `","cursor_source":"local_rebuild_continuation"}`),
	}
	present := true
	rebuildObservation := TransportObservation{RequestFacts: &TransportRequestFacts{CursorPresent: &present, CursorFingerprint: pointer(cursorFingerprint(continuation))}}
	source = Result{RebuildAttempts: json.RawMessage(`[{"scope_id":"user:user-a","rebuild_id":"` + rebuildID + `","client_generation":1,"schema_version":1,"schema_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","generation":1,"cursor":"` + continuation + `","page_limit":1}]`)}
	if err := validateCursorSourceBinding(rebuild, rebuildObservation, source, nil); err != nil {
		t.Fatalf("bind rebuild continuation cursor: %v", err)
	}
	rebuildObservation.RequestFacts.CursorFingerprint = pointer(cursorFingerprint("different"))
	if err := validateCursorSourceBinding(rebuild, rebuildObservation, source, nil); err == nil {
		t.Fatal("mismatched rebuild continuation cursor passed")
	}

	runtimeRebuildID := "00000000-0000-4000-8000-000000000002"
	rebuildObservation.RequestFacts.CursorFingerprint = pointer(cursorFingerprint(continuation))
	rebuildObservation.RequestFacts.RebuildIDFingerprint = pointer(cursorFingerprint(runtimeRebuildID))
	source = Result{RebuildAttempts: json.RawMessage(`[{"scope_id":"user:user-a","rebuild_id":"` + runtimeRebuildID + `","client_generation":1,"schema_version":1,"schema_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","generation":1,"cursor":"` + continuation + `","page_limit":1}]`)}
	if err := validateCursorSourceBinding(rebuild, rebuildObservation, source, nil); err != nil {
		t.Fatalf("bind runtime rebuild continuation cursor: %v", err)
	}
	source = Result{RebuildAttempts: json.RawMessage(`[{"scope_id":"user:user-a","rebuild_id":"` + runtimeRebuildID + `","client_generation":1,"schema_version":1,"schema_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","generation":1,"cursor":"` + continuation + `","page_limit":1},{"scope_id":"user:user-b","rebuild_id":"` + runtimeRebuildID + `","client_generation":1,"schema_version":1,"schema_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","generation":1,"cursor":"` + continuation + `","page_limit":1}]`)}
	if err := validateCursorSourceBinding(rebuild, rebuildObservation, source, nil); err == nil {
		t.Fatal("duplicate runtime rebuild attempts passed continuation validation")
	}
}

func TestEmptyScopePullBindsToNoCursor(t *testing.T) {
	pull := scenarios.Operation{
		ContractOperation: "pull",
		Name:              "request-page",
		Payload:           json.RawMessage(`{"scopes":[]}`),
	}
	complete := true
	observation := TransportObservation{CursorFingerprints: []string{}, CursorFingerprintsComplete: &complete}
	if err := validateCursorSourceBinding(pull, observation, Result{}, nil); err != nil {
		t.Fatalf("bind empty-scope pull: %v", err)
	}
	observation.CursorFingerprints = []string{cursorFingerprint("checkpoint-a")}
	if err := validateCursorSourceBinding(pull, observation, Result{}, nil); err == nil {
		t.Fatal("empty-scope pull with a cursor passed")
	}
	pull.Payload = json.RawMessage(`{}`)
	observation.CursorFingerprints = []string{}
	if err := validateCursorSourceBinding(pull, observation, Result{}, nil); err == nil {
		t.Fatal("pull without an authored scope set passed")
	}
}

func TestKotlinSteadyPullTransportPullSelectsOnlySuccessfulCoveredPull(t *testing.T) {
	for name, observations := range map[string][]TransportObservation{
		"pull":         {{OperationClass: "pull", StatusCode: http.StatusOK}},
		"connect pull": {{OperationClass: "connect", StatusCode: http.StatusOK}, {OperationClass: "pull", StatusCode: http.StatusOK}},
	} {
		t.Run(name, func(t *testing.T) {
			pull, err := kotlinSteadyPullTransportPull(observations)
			if err != nil || pull.OperationClass != "pull" || pull.StatusCode != http.StatusOK {
				t.Fatalf("extract steady pull = %#v, %v", pull, err)
			}
		})
	}
	for name, observations := range map[string][]TransportObservation{
		"failed pull":            {{OperationClass: "pull", StatusCode: http.StatusServiceUnavailable}},
		"unexpected observation": {{OperationClass: "connect", StatusCode: http.StatusOK}, {OperationClass: "rebuild", StatusCode: http.StatusOK}, {OperationClass: "pull", StatusCode: http.StatusOK}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := kotlinSteadyPullTransportPull(observations); err == nil {
				t.Fatal("invalid steady-pull transport sequence passed")
			}
		})
	}
}

func TestGroupedPullBindsToPrecedingTerminalRebuildCursor(t *testing.T) {
	scopeCursor := "rebuilt-checkpoint"
	complete := true
	generation := int64(1)
	scopeSetVersion := int64(1)
	scopeCount := 1
	limit := 100
	schemaHash := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	rebuildID := "00000000-0000-4000-8000-000000000001"
	operations := []scenarios.Operation{
		{
			ContractOperation: "rebuild",
			Name:              "request-page",
			Payload:           json.RawMessage(`{"client_generation":1,"schema":{"version":1,"hash":"` + schemaHash + `"},"scope_id":"scope-a","rebuild_id":"` + rebuildID + `","cursor_source":"none","limit":100}`),
		},
		{
			ContractOperation: "pull",
			Name:              "request-page",
			Payload:           json.RawMessage(`{"client_generation":1,"schema":{"version":1,"hash":"` + schemaHash + `"},"scope_set_version":1,"scopes":[{"scope_id":"scope-a","cursor_source":"local_checkpoint"}],"limit":100}`),
		},
	}
	rebuildFingerprint := cursorFingerprint("00000000-0000-4000-8000-000000000002")
	terminalFingerprint := cursorFingerprint(scopeCursor)
	scopeFingerprint := cursorFingerprint("scope-a")
	present := false
	observations := []TransportObservation{
		{
			Sequence:            1,
			OperationClass:      "rebuild",
			StatusCode:          200,
			DurationNanoseconds: 1,
			RequestFacts: &TransportRequestFacts{
				ClientGeneration:     &generation,
				SchemaVersion:        1,
				SchemaHash:           schemaHash,
				Limit:                &limit,
				ScopeFingerprint:     &scopeFingerprint,
				RebuildIDFingerprint: &rebuildFingerprint,
				CursorPresent:        &present,
			},
			RebuildResponseFacts: &TransportRebuildResponseFacts{
				HasFinalScopeCursor:         true,
				HasChecksum:                 true,
				ScopeFingerprint:            scopeFingerprint,
				FinalScopeCursorFingerprint: &terminalFingerprint,
			},
		},
		{
			Sequence:                   2,
			OperationClass:             "pull",
			StatusCode:                 200,
			DurationNanoseconds:        1,
			CursorFingerprints:         []string{terminalFingerprint},
			CursorFingerprintsComplete: &complete,
			RequestFacts: &TransportRequestFacts{
				ClientGeneration: &generation,
				SchemaVersion:    1,
				SchemaHash:       schemaHash,
				ScopeSetVersion:  &scopeSetVersion,
				ScopeCount:       &scopeCount,
				Limit:            &limit,
			},
			PullResponseFacts: &TransportPullResponseFacts{
				ChecksumCount:                   1,
				ScopeCursorFingerprints:         []string{cursorFingerprint("next")},
				ScopeCursorFingerprintsComplete: true,
			},
		},
	}
	if _, err := mapTransportOperations(operations, observations, Result{}); err != nil {
		t.Fatalf("bind grouped rebuild checkpoint: %v", err)
	}

	observations[1].CursorFingerprints[0] = cursorFingerprint("different")
	if _, err := mapTransportOperations(operations, observations, Result{}); err == nil {
		t.Fatal("pull cursor unrelated to preceding rebuild passed")
	}
}

func TestTerminalRebuildResponseRequiresValidCursorFingerprint(t *testing.T) {
	fingerprint := cursorFingerprint("terminal-cursor")
	generation := int64(1)
	limit := 1
	present := false
	rebuildIDFingerprint := cursorFingerprint("rebuild-id")
	scopeFingerprint := cursorFingerprint("scope-a")
	observation := TransportObservation{
		Sequence:            1,
		OperationClass:      "rebuild",
		StatusCode:          200,
		DurationNanoseconds: 1,
		RequestFacts: &TransportRequestFacts{
			ClientGeneration:     &generation,
			SchemaVersion:        1,
			SchemaHash:           "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Limit:                &limit,
			ScopeFingerprint:     &scopeFingerprint,
			RebuildIDFingerprint: &rebuildIDFingerprint,
			CursorPresent:        &present,
		},
		RebuildResponseFacts: &TransportRebuildResponseFacts{
			HasFinalScopeCursor:         true,
			ScopeFingerprint:            scopeFingerprint,
			FinalScopeCursorFingerprint: &fingerprint,
		},
	}
	if err := validateTransportObservation(observation); err != nil {
		t.Fatalf("valid terminal rebuild observation failed: %v", err)
	}
	observation.RebuildResponseFacts.FinalScopeCursorFingerprint = nil
	if err := validateTransportObservation(observation); err == nil {
		t.Fatal("terminal rebuild without cursor fingerprint passed")
	}
	observation.RebuildResponseFacts.FinalScopeCursorFingerprint = pointer("invalid")
	if err := validateTransportObservation(observation); err == nil {
		t.Fatal("terminal rebuild with invalid cursor fingerprint passed")
	}
}

func TestTransportRebuildResponseFactsDecodesResponseBodySHA256(t *testing.T) {
	const responseBodySHA256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	var facts TransportRebuildResponseFacts
	data := []byte(`{"record_count":1,"has_more":false,"has_cursor":false,"has_final_scope_cursor":true,"has_checksum":true,"scope_fingerprint":"scope-fingerprint","final_scope_cursor_fingerprint":"cursor-fingerprint","response_body_sha256":"` + responseBodySHA256 + `"}`)
	if err := json.Unmarshal(data, &facts); err != nil {
		t.Fatalf("decode rebuild response facts: %v", err)
	}
	if facts.ResponseBodySHA256 == nil || *facts.ResponseBodySHA256 != responseBodySHA256 {
		t.Fatalf("response body SHA-256 = %v, want %q", facts.ResponseBodySHA256, responseBodySHA256)
	}

	if err := json.Unmarshal(append(data[:len(data)-1], []byte(`,"unexpected":true}`)...), &facts); err == nil {
		t.Fatal("rebuild response facts accepted an unknown field")
	}
}

func TestForgedCursorBindsToDeterministicTransportOverride(t *testing.T) {
	present := true
	operation := scenarios.Operation{
		ContractOperation: "rebuild",
		Name:              "request-page",
		Payload:           json.RawMessage(`{"rebuild_id":"00000000-0000-4000-8000-000000000001","cursor_source":"forged"}`),
	}
	observation := TransportObservation{RequestFacts: &TransportRequestFacts{CursorPresent: &present, CursorFingerprint: pointer(cursorFingerprint(forgedRebuildCursor))}}
	if err := validateCursorSourceBinding(operation, observation, Result{}, nil); err != nil {
		t.Fatalf("bind deterministic forged rebuild cursor: %v", err)
	}
	observation.RequestFacts.CursorFingerprint = pointer(cursorFingerprint("different"))
	if err := validateCursorSourceBinding(operation, observation, Result{}, nil); err == nil {
		t.Fatal("mismatched forged rebuild cursor passed")
	}
}

func pointer[T any](value T) *T {
	return &value
}

func temporaryUnavailablePushDispatchPayload() json.RawMessage {
	return json.RawMessage(`{
		"authenticated_user_id":"user-a",
		"request":{"client_id":"client-a","client_generation":1,"batch_id":"batch-a","schema":{"version":1,"hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"mutations":[]},
		"delivery":"transport_failure","commit_lsn":"1","end_lsn":"2"
	}`)
}

func TestCaptureBoundsRebuildReceiptsByGroupNotPage(t *testing.T) {
	pages := maximumRecords + 1
	proofs := json.RawMessage(fmt.Sprintf(`[{"rebuild_id_fingerprint":%q,"page_count":%d,"returned_record_count":3,"request_chain_valid":true,"records_in_canonical_order":true,"row_checksums_valid":true,"scope_checksum_valid":true,"final_checksum_matches_local":true}]`, testDigest, pages))
	oneLargeGroup := restartInvariantCaptureFixture("process-a", testDigest)
	oneLargeGroup.RebuildReceiptCount = &pages
	oneLargeGroup.RebuildReceiptProofs = proofs
	if err := validateCapturedClientState(oneLargeGroup); err != nil {
		t.Fatalf("one complete receipt group with many pages was rejected: %v", err)
	}
	if restartCaptureExceedsDetailBounds(oneLargeGroup) {
		t.Fatal("one complete receipt group was treated as bounded detail")
	}

	truncated := oneLargeGroup
	truncated.RebuildReceipts = nil
	truncated.RebuildReceiptProofs = nil
	if err := validateCapturedClientState(truncated); err != nil {
		t.Fatalf("truncated receipt groups beyond the page bound were rejected: %v", err)
	}
	if !restartCaptureExceedsDetailBounds(truncated) {
		t.Fatal("truncated receipt groups were treated as complete detail")
	}

	smallTruncated := restartInvariantCaptureFixture("process-a", testDigest)
	smallTruncated.RebuildReceipts = nil
	smallTruncated.RebuildReceiptProofs = nil
	if err := validateCapturedClientState(smallTruncated); err == nil {
		t.Fatal("receipt group truncation within the page bound was accepted")
	}

	mixedPresence := oneLargeGroup
	mixedPresence.RebuildReceipts = nil
	if err := validateCapturedClientState(mixedPresence); err == nil {
		t.Fatal("receipt facts without matching proofs were accepted")
	}

	bound := maximumRecords
	mismatchedPages := oneLargeGroup
	mismatchedPages.RebuildReceiptCount = &bound
	if err := validateCapturedClientState(mismatchedPages); err == nil {
		t.Fatal("receipt page-count mismatch was accepted")
	}
}
