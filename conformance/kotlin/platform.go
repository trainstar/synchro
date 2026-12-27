package kotlin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/trainstar/synchro/conformance/faults"
	"github.com/trainstar/synchro/conformance/internal/jsonstrict"
	"github.com/trainstar/synchro/conformance/invariants"
	"github.com/trainstar/synchro/conformance/scenarios"
	"github.com/trainstar/synchro/conformance/vectors"
)

const (
	forgedRebuildCursor            = "native-forged-rebuild-cursor"
	maximumProxiedRebuildBytes     = 16 << 20
	maximumProxiedPushRequestBytes = 16 << 20
)

type rebuildProxyClientIDKey struct{}

// Client identifies one durable Android database and its authenticated owner.
type Client struct {
	Key         string
	UserID      string
	ClientID    string
	DatabaseKey string
}

// AuthTokenResolver returns the current token for one client.
type AuthTokenResolver func(context.Context, Client) (string, error)

// StepObservation records one client operation result.
type StepObservation struct {
	Disposition               string     `json:"disposition"`
	ErrorCode                 *string    `json:"error_code,omitempty"`
	Wire                      *WireFacts `json:"wire,omitempty"`
	Completion                string     `json:"completion,omitempty"`
	DurationNanoseconds       uint64     `json:"duration_nanoseconds,omitempty"`
	ProvenanceMaintenanceWork uint64     `json:"provenance_maintenance_work,omitempty"`
	ReplayedMutationCount     int        `json:"replayed_mutation_count,omitempty"`
}

// WireFacts records bounded facts from one transport request.
type WireFacts struct {
	HTTPStatus            int     `json:"http_status"`
	ErrorCode             *string `json:"error_code,omitempty"`
	Retryable             bool    `json:"retryable"`
	MutationCount         *int    `json:"mutation_count,omitempty"`
	ReplayedMutationCount *int    `json:"replayed_mutation_count,omitempty"`
}

// CaptureFacts binds one requested source to durable client facts.
type CaptureFacts struct {
	Source                    string               `json:"source"`
	StateFacts                scenarios.StateFacts `json:"state_facts"`
	ProvenanceMaintenanceWork uint64               `json:"provenance_maintenance_work,omitempty"`
	ReplayedMutationCount     int                  `json:"replayed_mutation_count,omitempty"`
}

// InstallRequest selects one direct client initialization mode.
type InstallRequest struct {
	Client         Client
	Initialization string
	SeedPath       string
	LocalFixture   *scenarios.NativeLocalFixture
}

// SynchronizeRequest groups authored request operations in one client call.
type SynchronizeRequest struct {
	Client     Client
	Method     string
	Operations []scenarios.Operation
}

// CallRequest starts or completes one paused public client call.
type CallRequest struct {
	Client     Client
	CallID     string
	Method     string
	Operations []scenarios.Operation
}

// AwaitRequest advances one paused public client call.
type AwaitRequest struct {
	Client    Client
	CallID    string
	Operation scenarios.Operation
}

// LifecycleRequest invokes one public client lifecycle operation.
type LifecycleRequest struct {
	Client    Client
	Operation string
}

// ClientCallResult describes one direct client call lifecycle state.
type ClientCallResult struct {
	CallID                    string            `json:"call_id"`
	State                     string            `json:"state"`
	Completion                string            `json:"completion,omitempty"`
	Steps                     []StepObservation `json:"steps,omitempty"`
	DurationNanoseconds       uint64            `json:"duration_nanoseconds,omitempty"`
	ProvenanceMaintenanceWork uint64            `json:"provenance_maintenance_work,omitempty"`
	ReplayedMutationCount     int               `json:"replayed_mutation_count,omitempty"`
}

// SynchronizationResult describes one grouped synchronization call.
type SynchronizationResult struct {
	Completion                string            `json:"completion"`
	Steps                     []StepObservation `json:"steps"`
	DurationNanoseconds       uint64            `json:"duration_nanoseconds,omitempty"`
	ProvenanceMaintenanceWork uint64            `json:"provenance_maintenance_work,omitempty"`
	ReplayedMutationCount     int               `json:"replayed_mutation_count,omitempty"`
	transportObservations     []TransportObservation
	before                    *Result
	after                     *Result
}

// Platform drives one or more real Android clients through Kotlin instrumentation.
type Platform struct {
	config Config

	mu        sync.Mutex
	installMu sync.Mutex
	closed    bool
	installed bool
	host      *Session
	clients   map[string]*platformClient
	// pendingHostReplacement prevents a new client from joining between a host
	// termination and the invariant-checked relaunch of every former member.
	pendingHostReplacement *platformClient

	responseProxy            *httptest.Server
	schemaProofRequests      uint64
	schemaProofPushes        []schemaProofPush
	sealedRetryPush          *sealedRetryPushFault
	temporaryUnavailablePush *scenarios.PushWireFaultTarget
	rebuildResponseCursors   map[string]string
}

type sealedRetryPushFault struct {
	target      scenarios.PushWireFaultTarget
	attempts    int
	digest      [sha256.Size]byte
	batchID     string
	mutationIDs []string
	failure     error
}

type platformClient struct {
	mu sync.Mutex

	client                      Client
	session                     *clientSession
	processID                   string
	databaseIdentityFingerprint string
	terminated                  bool
	started                     bool
	restarted                   bool
	nextCall                    uint64
	selectors                   map[string]RowSelector
	maintenanceCursor           int64
	activeCall                  *pausedCall
	pendingLoss                 *pendingResponseLoss
}

// clientSession binds one logical Android database to the shared instrumentation process.
type clientSession struct {
	host      *Session
	platform  *Platform
	sessionID string
	tracker   *Session
}

// releaseHost forgets an instrumentation process so a later install starts a
// new one. A killed process cannot serve the clients it held.
func (p *Platform) releaseHost(session *Session) {
	if p == nil || session == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.host == session {
		p.host = nil
	}
}

func (s *clientSession) Execute(ctx context.Context, request Request) (Result, error) {
	if s == nil || s.host == nil {
		return Result{}, errors.New("Kotlin Android client session is unavailable")
	}
	request.SessionID = s.sessionID
	result, err := s.host.Execute(ctx, request)
	if err != nil {
		return Result{}, err
	}
	if err := s.tracker.acceptResult(result); err != nil {
		return Result{}, err
	}
	return result, nil
}

func (s *clientSession) Checkpoint() uint64 {
	if s == nil || s.host == nil {
		return 0
	}
	return s.tracker.Checkpoint()
}

func (s *clientSession) ObservationsAfter(checkpoint uint64) ([]TransportObservation, error) {
	if s == nil || s.host == nil {
		return nil, errors.New("Kotlin Android client session is unavailable")
	}
	return s.tracker.ObservationsAfter(checkpoint)
}

// Kill ends the instrumentation process. One process serves every client, so a
// caller that kills it ends every client the process held. The platform clears
// the process so a later install starts a new one.
func (s *clientSession) Kill(ctx context.Context) error {
	if s == nil || s.host == nil {
		return errors.New("Kotlin Android client session is unavailable")
	}
	if s.platform != nil {
		s.platform.releaseHost(s.host)
	}
	return s.host.Kill(ctx)
}

func (s *clientSession) WaitForExit(ctx context.Context) error {
	if s == nil || s.host == nil {
		return errors.New("Kotlin Android client session is unavailable")
	}
	return s.host.WaitForExit(ctx)
}

// Close releases one client. One instrumentation process serves every client,
// so closing the process here would end the other clients a scenario still
// holds. The process closes when the platform closes.
func (s *clientSession) Close(ctx context.Context) error {
	if s == nil || s.host == nil || !s.host.Available() {
		// A killed process released every client it served, so a client it held
		// needs no further release.
		return nil
	}
	_, err := s.Execute(ctx, Request{Operation: "close"})
	return err
}

type operationWindow struct {
	observations              []TransportObservation
	before                    *Result
	after                     *Result
	duration                  time.Duration
	provenanceMaintenanceWork uint64
	replayedMutations         int
}

type schemaProofRequestKey struct{}
type schemaProofPush struct {
	ClientID          string
	Request, Response []byte
	Status            int
}

type pausedCall struct {
	id                 string
	checkpoint         uint64
	observedCheckpoint uint64
	started            time.Time
	before             Result
	paused             bool
}

type pendingResponseLoss struct {
	batchID        string
	before         Result
	restartCapture Result
	peers          []restartPeerCapture
	observations   []TransportObservation
	started        time.Time
}

type restartPeerCapture struct {
	client *platformClient
	before Result
}

// NewPlatform creates a direct Android client platform.
func NewPlatform(config Config) (*Platform, error) {
	normalized, err := normalizePlatformConfig(config)
	if err != nil {
		return nil, err
	}
	platform := &Platform{
		config:                 normalized,
		clients:                make(map[string]*platformClient),
		rebuildResponseCursors: make(map[string]string),
	}
	if err := platform.startResponseProxy(); err != nil {
		return nil, err
	}
	return platform, nil
}

func (p *Platform) startResponseProxy() error {
	upstream, err := url.Parse(p.config.ServerURL)
	if err != nil {
		return errors.New("Kotlin Android response proxy upstream is invalid")
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	proxy.ModifyResponse = p.observeProxiedResponse
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		p.mu.Lock()
		p.schemaProofRequests++
		p.mu.Unlock()
		if strings.HasSuffix(request.URL.Path, "/sync/push") && request.Body != nil {
			body, err := io.ReadAll(io.LimitReader(request.Body, maximumProxiedRebuildBytes+1))
			request.Body.Close()
			if err != nil || len(body) > maximumProxiedRebuildBytes {
				http.Error(response, "bounded push required", http.StatusBadRequest)
				return
			}
			request.Body = io.NopCloser(bytes.NewReader(body))
			request = request.WithContext(context.WithValue(request.Context(), schemaProofRequestKey{}, body))
		}
		if p.serveSealedRetryPush(response, request) {
			return
		}
		if p.serveTemporaryUnavailablePush(response, request) {
			return
		}
		if strings.HasSuffix(request.URL.Path, "/sync/rebuild") && request.Body != nil {
			// Let Go negotiate and transparently decode gzip before cursor inspection.
			request.Header.Del("Accept-Encoding")
			clientID, readErr := proxiedRebuildClientID(request)
			if readErr != nil {
				http.Error(response, "bounded rebuild request required", http.StatusBadRequest)
				return
			}
			if clientID != "" {
				request = request.WithContext(context.WithValue(request.Context(), rebuildProxyClientIDKey{}, clientID))
			}
		}
		proxy.ServeHTTP(response, request)
	}))
	p.responseProxy = server
	p.config.ServerURL = server.URL
	return nil
}

func proxiedRebuildClientID(request *http.Request) (string, error) {
	body, err := io.ReadAll(io.LimitReader(request.Body, maximumProxiedRebuildBytes+1))
	request.Body.Close()
	if err != nil || len(body) > maximumProxiedRebuildBytes {
		return "", errors.New("Kotlin Android proxied rebuild body is invalid")
	}
	request.Body = io.NopCloser(bytes.NewReader(body))
	request.ContentLength = int64(len(body))
	if request.Header != nil {
		request.Header.Set("Content-Length", strconv.Itoa(len(body)))
	}
	var payload struct {
		ClientID string `json:"client_id"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", nil
	}
	return payload.ClientID, nil
}

func (p *Platform) observeProxiedResponse(response *http.Response) error {
	if strings.HasSuffix(response.Request.URL.Path, "/sync/push") {
		request, _ := response.Request.Context().Value(schemaProofRequestKey{}).([]byte)
		var identity struct {
			ClientID string `json:"client_id"`
		}
		if json.Unmarshal(request, &identity) == nil && (identity.ClientID == "client-schema-proof-prepared" || identity.ClientID == "client-schema-proof-committed") {
			body, err := io.ReadAll(io.LimitReader(response.Body, maximumProxiedRebuildBytes+1))
			response.Body.Close()
			if err != nil || len(body) > maximumProxiedRebuildBytes {
				return errors.New("bounded proof push response required")
			}
			response.Body = io.NopCloser(bytes.NewReader(body))
			p.mu.Lock()
			defer p.mu.Unlock()
			if len(p.schemaProofPushes) >= 8 {
				return errors.New("proof push observation overflow")
			}
			p.schemaProofPushes = append(p.schemaProofPushes, schemaProofPush{ClientID: identity.ClientID, Request: append([]byte(nil), request...), Response: body, Status: response.StatusCode})
		}
		return nil
	}
	if response.StatusCode != http.StatusOK || !strings.HasSuffix(response.Request.URL.Path, "/sync/rebuild") {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maximumProxiedRebuildBytes+1))
	response.Body.Close()
	if err != nil || len(body) > maximumProxiedRebuildBytes {
		return errors.New("read Kotlin Android rebuild response failed")
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	response.ContentLength = int64(len(body))
	response.Header.Set("Content-Length", strconv.Itoa(len(body)))
	var value map[string]json.RawMessage
	if err := json.Unmarshal(body, &value); err != nil {
		return errors.New("decode Kotlin Android rebuild response failed")
	}
	rawCursor, found := value["cursor"]
	if !found || string(rawCursor) == "null" {
		return nil
	}
	var cursor string
	if err := json.Unmarshal(rawCursor, &cursor); err != nil || cursor == "" {
		return errors.New("Kotlin Android rebuild response cursor is invalid")
	}
	clientID, _ := response.Request.Context().Value(rebuildProxyClientIDKey{}).(string)
	if clientID != "" {
		p.mu.Lock()
		p.rebuildResponseCursors[clientID] = cursorFingerprint(cursor)
		p.mu.Unlock()
	}
	return nil
}

func (p *Platform) serveTemporaryUnavailablePush(response http.ResponseWriter, request *http.Request) bool {
	if !strings.HasSuffix(request.URL.Path, "/sync/push") || !p.hasTemporaryUnavailablePush() {
		return false
	}
	target, _, _, err := proxiedPushTarget(request)
	if err != nil {
		return false
	}
	if !p.claimTemporaryUnavailablePush(target) {
		return false
	}
	injected := faults.NewTemporaryUnavailableResponse(request)
	defer injected.Body.Close()
	copyInjectedResponse(response, injected)
	return true
}

func (p *Platform) serveSealedRetryPush(response http.ResponseWriter, request *http.Request) bool {
	if !strings.HasSuffix(request.URL.Path, "/sync/push") || !p.hasSealedRetryPush() {
		return false
	}
	target, mutationIDs, digest, err := proxiedPushTarget(request)
	if err != nil {
		p.recordSealedRetryFailure(err)
		http.Error(response, "bounded push request required", http.StatusBadGateway)
		return true
	}
	status, claimed, err := p.claimSealedRetryPush(target, mutationIDs, digest)
	if !claimed {
		return false
	}
	if err != nil {
		http.Error(response, "sealed retry request changed", http.StatusBadGateway)
		return true
	}
	var injected *http.Response
	switch status {
	case http.StatusTooManyRequests:
		injected = faults.NewRetryLaterResponse(request)
	case http.StatusServiceUnavailable:
		injected = faults.NewTemporaryUnavailableResponse(request)
	case http.StatusConflict:
		injected = faults.NewIdempotencyConflictResponse(request)
	default:
		return false
	}
	defer injected.Body.Close()
	copyInjectedResponse(response, injected)
	return true
}

func proxiedPushTarget(request *http.Request) (scenarios.PushWireFaultTarget, []string, [sha256.Size]byte, error) {
	if request.Body == nil {
		return scenarios.PushWireFaultTarget{}, nil, [sha256.Size]byte{}, errors.New("Kotlin Android proxied push body is absent")
	}
	body, err := io.ReadAll(io.LimitReader(request.Body, maximumProxiedPushRequestBytes+1))
	request.Body.Close()
	if err != nil || len(body) > maximumProxiedPushRequestBytes {
		return scenarios.PushWireFaultTarget{}, nil, [sha256.Size]byte{}, errors.New("Kotlin Android proxied push body is invalid")
	}
	request.Body = io.NopCloser(bytes.NewReader(body))
	request.ContentLength = int64(len(body))
	if request.Header != nil {
		request.Header.Set("Content-Length", strconv.Itoa(len(body)))
	}
	var payload struct {
		ClientID  string `json:"client_id"`
		BatchID   string `json:"batch_id"`
		Mutations []struct {
			MutationID string `json:"mutation_id"`
		} `json:"mutations"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.ClientID == "" || payload.BatchID == "" {
		return scenarios.PushWireFaultTarget{}, nil, [sha256.Size]byte{}, errors.New("Kotlin Android proxied push target is invalid")
	}
	mutationIDs := make([]string, 0, len(payload.Mutations))
	for _, mutation := range payload.Mutations {
		if mutation.MutationID == "" {
			return scenarios.PushWireFaultTarget{}, nil, [sha256.Size]byte{}, errors.New("Kotlin Android proxied push mutation identity is absent")
		}
		mutationIDs = append(mutationIDs, mutation.MutationID)
	}
	return scenarios.PushWireFaultTarget{ClientID: payload.ClientID, BatchID: payload.BatchID}, mutationIDs, sha256.Sum256(body), nil
}

func copyInjectedResponse(writer http.ResponseWriter, response *http.Response) {
	for name, values := range response.Header {
		for _, value := range values {
			writer.Header().Add(name, value)
		}
	}
	writer.WriteHeader(response.StatusCode)
	_, _ = io.Copy(writer, response.Body)
}

func (p *Platform) hasTemporaryUnavailablePush() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.temporaryUnavailablePush != nil
}

func (p *Platform) hasSealedRetryPush() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sealedRetryPush != nil
}

func (p *Platform) claimSealedRetryPush(target scenarios.PushWireFaultTarget, mutationIDs []string, digest [sha256.Size]byte) (int, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fault := p.sealedRetryPush
	if fault == nil || fault.target.ClientID != target.ClientID {
		return 0, false, nil
	}
	fault.attempts++
	if fault.attempts == 1 {
		fault.digest = digest
		fault.batchID = target.BatchID
		fault.mutationIDs = append([]string(nil), mutationIDs...)
	} else if fault.digest != digest || fault.batchID != target.BatchID || !reflect.DeepEqual(fault.mutationIDs, mutationIDs) {
		fault.failure = errors.New("Kotlin Android sealed retry changed batch identity, mutation order, or canonical request bytes")
		return 0, true, fault.failure
	}
	switch fault.attempts {
	case 1:
		return 0, true, nil
	case 2:
		return http.StatusTooManyRequests, true, nil
	case 3:
		return http.StatusServiceUnavailable, true, nil
	case 4:
		return http.StatusConflict, true, nil
	default:
		fault.failure = errors.New("Kotlin Android sealed retry sent more than four push attempts")
		return 0, true, fault.failure
	}
}

func (p *Platform) recordSealedRetryFailure(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sealedRetryPush != nil && p.sealedRetryPush.failure == nil {
		p.sealedRetryPush.failure = err
	}
}

func (p *Platform) armSealedRetryPush(operation scenarios.Operation) (func(), bool, error) {
	target, enabled, err := scenarios.SealedRetryPushTarget(operation)
	if err != nil || !enabled {
		return nil, enabled, err
	}
	p.mu.Lock()
	if p.closed || p.sealedRetryPush != nil || p.temporaryUnavailablePush != nil {
		p.mu.Unlock()
		return nil, false, errors.New("Kotlin Android sealed-retry push fault is unavailable")
	}
	fault := &sealedRetryPushFault{target: target}
	p.sealedRetryPush = fault
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		if p.sealedRetryPush == fault {
			p.sealedRetryPush = nil
		}
		p.mu.Unlock()
	}, true, nil
}

func (p *Platform) validateSealedRetryPush(expectedMutations int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	fault := p.sealedRetryPush
	if fault == nil {
		return errors.New("Kotlin Android sealed-retry push evidence is absent")
	}
	if fault.failure != nil {
		return fault.failure
	}
	if fault.attempts != 4 || fault.batchID == "" || len(fault.mutationIDs) != expectedMutations {
		return fmt.Errorf("Kotlin Android sealed-retry evidence = %d attempts, %d mutations, want 4 attempts and %d mutations", fault.attempts, len(fault.mutationIDs), expectedMutations)
	}
	return nil
}

func (p *Platform) claimTemporaryUnavailablePush(target scenarios.PushWireFaultTarget) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	armed := p.temporaryUnavailablePush
	// The authored batch identity is an alias. The client mints its own batch
	// identity, so the armed identity never equals the observed one. The fault
	// is armed for one client across one call, so the client identity selects
	// the intended push.
	if armed == nil || armed.ClientID != target.ClientID {
		return false
	}
	// The armed fault describes a server that cannot accept this batch. The
	// client retries the same sealed batch through durable backoff, so every
	// retry meets the same response until the scenario releases the fault.
	return true
}

func (p *Platform) armTemporaryUnavailablePush(operations []scenarios.Operation) (func(), bool, error) {
	target, enabled, err := temporaryUnavailablePushTargetForOperations(operations)
	if err != nil || !enabled {
		return nil, enabled, err
	}
	p.mu.Lock()
	if p.closed || p.temporaryUnavailablePush != nil {
		p.mu.Unlock()
		return nil, false, errors.New("Kotlin Android temporary-unavailable push fault is unavailable")
	}
	p.temporaryUnavailablePush = &target
	p.mu.Unlock()
	return func() { p.clearTemporaryUnavailablePush(target) }, true, nil
}

func (p *Platform) clearTemporaryUnavailablePush(target scenarios.PushWireFaultTarget) {
	p.mu.Lock()
	if armed := p.temporaryUnavailablePush; armed != nil && armed.ClientID == target.ClientID && armed.BatchID == target.BatchID {
		p.temporaryUnavailablePush = nil
	}
	p.mu.Unlock()
}

func temporaryUnavailablePushTargetForOperations(operations []scenarios.Operation) (scenarios.PushWireFaultTarget, bool, error) {
	var target scenarios.PushWireFaultTarget
	for _, operation := range operations {
		candidate, enabled, err := scenarios.TemporaryUnavailablePushTarget(operation)
		if err != nil {
			return scenarios.PushWireFaultTarget{}, false, err
		}
		if !enabled {
			continue
		}
		if target.ClientID != "" {
			return scenarios.PushWireFaultTarget{}, false, errors.New("Kotlin Android synchronization has multiple temporary-unavailable push faults")
		}
		target = candidate
	}
	return target, target.ClientID != "", nil
}

func normalizePlatformConfig(config Config) (Config, error) {
	if config.ApplicationAPKPath == "" || config.InstrumentationAPKPath == "" || config.ServerURL == "" || config.AuthToken == nil || config.Platform == "" || config.AppVersion == "" {
		return Config{}, errors.New("Kotlin Android platform configuration is incomplete")
	}
	if config.Platform != "android" || len(config.AppVersion) > 128 {
		return Config{}, errors.New("Kotlin Android platform configuration is invalid")
	}
	parsed, err := url.Parse(config.ServerURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return Config{}, errors.New("Kotlin Android platform server URL is invalid")
	}
	normalized, err := normalizeConfig(config)
	if err != nil {
		return Config{}, err
	}
	if normalized.PullPageSize == 0 {
		normalized.PullPageSize = 100
	}
	if normalized.PullPageSize < 1 || normalized.PullPageSize > 1000 {
		return Config{}, errors.New("Kotlin Android pull page size is invalid")
	}
	if normalized.PushBatchSize == 0 {
		normalized.PushBatchSize = 100
	}
	if normalized.PushBatchSize < 1 || normalized.PushBatchSize > 1000 {
		return Config{}, errors.New("Kotlin Android push batch size is invalid")
	}
	if normalized.TransportCapacity == 0 {
		normalized.TransportCapacity = 512
	}
	if normalized.TransportCapacity < 1 || normalized.TransportCapacity > 512 {
		return Config{}, errors.New("Kotlin Android transport capacity is invalid")
	}
	return normalized, nil
}

// Install starts one client with empty, current, or finalized seed initialization.
func (p *Platform) Install(ctx context.Context, request InstallRequest) error {
	if err := platformContext(ctx); err != nil {
		return err
	}
	if err := validateInstallRequest(request); err != nil {
		return err
	}
	client := request.Client
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return errors.New("Kotlin Android platform is closed")
	}
	if p.pendingHostReplacement != nil {
		p.mu.Unlock()
		return errors.New("Kotlin Android host replacement is pending")
	}
	if _, found := p.clients[client.Key]; found {
		p.mu.Unlock()
		return errors.New("Kotlin Android client is already installed")
	}
	p.mu.Unlock()

	p.installMu.Lock()
	defer p.installMu.Unlock()
	p.mu.Lock()
	if p.pendingHostReplacement != nil {
		p.mu.Unlock()
		return errors.New("Kotlin Android host replacement is pending")
	}
	session := p.host
	p.mu.Unlock()
	started := false
	if session == nil {
		var err error
		session, err = StartSession(ctx, p.config)
		if err != nil {
			return err
		}
		started = true
		if err := configureAdapterReverse(ctx, session, p.config.ServerURL); err != nil {
			closeKotlinSession(session)
			return err
		}
		p.mu.Lock()
		p.host = session
		p.installed = true
		p.mu.Unlock()
	}
	closeStartedSession := func() {
		if !started {
			return
		}
		closeKotlinSession(session)
		p.mu.Lock()
		if p.host == session {
			p.host = nil
		}
		p.mu.Unlock()
	}
	seedName := ""
	if request.Initialization == "seed" {
		var err error
		seedName, err = session.StageSeed(ctx, client.DatabaseKey, request.SeedPath)
		if err != nil {
			closeStartedSession()
			return err
		}
	}
	state := &platformClient{
		client:    client,
		session:   &clientSession{host: session, platform: p, sessionID: androidSessionID(client), tracker: &Session{}},
		selectors: make(map[string]RowSelector),
	}
	databaseMode, err := databaseModeForInitialization(request.Initialization)
	if err != nil {
		closeStartedSession()
		return err
	}
	if _, err := p.openClient(ctx, state, seedName, databaseMode, request.LocalFixture); err != nil {
		closeStartedSession()
		return err
	}
	if request.Initialization == "current" {
		if err := p.initializeCurrent(ctx, state); err != nil {
			closeStartedSession()
			return err
		}
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		closeStartedSession()
		return errors.New("Kotlin Android platform is closed")
	}
	if _, found := p.clients[client.Key]; found {
		p.mu.Unlock()
		closeStartedSession()
		return errors.New("Kotlin Android client is already installed")
	}
	p.clients[client.Key] = state
	p.installed = true
	p.mu.Unlock()
	return nil
}

// DatabaseFamily lists the files in application-private database storage that
// belong to client: the destination, its SQLite sidecars, and any seed
// installation candidate with its sidecars. It reads the device through adb,
// so it needs no instrumentation session and changes no file.
func (p *Platform) DatabaseFamily(ctx context.Context, client Client) ([]string, error) {
	if err := validateClient(client); err != nil {
		return nil, err
	}
	// Session.adb reads only the adb configuration.
	output, err := (&Session{config: p.config}).adb(ctx, "shell", "run-as", p.config.ApplicationID,
		"sh", "-c", "'if [ -d databases ]; then ls -a databases; fi'")
	if err != nil {
		return nil, fmt.Errorf("list Kotlin Android database storage: %w", err)
	}
	return databaseFamily(output, androidDatabaseName(client.DatabaseKey)), nil
}

// databaseFamily selects the names in one database directory listing that the
// Kotlin SDK creates for key during open or seed installation.
func databaseFamily(listing, key string) []string {
	family := make([]string, 0)
	for _, name := range strings.Split(listing, "\n") {
		name = strings.TrimSpace(name)
		switch {
		case name == key, name == key+"-journal", name == key+"-wal", name == key+"-shm",
			strings.HasPrefix(name, "."+key+".seed-"):
			family = append(family, name)
		}
	}
	return family
}

func (p *Platform) isInstalled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.installed
}

func validateInstallRequest(request InstallRequest) error {
	if err := scenarios.ValidateNativeLocalFixture(request.LocalFixture); err != nil {
		return err
	}
	if request.LocalFixture != nil && request.Initialization != "empty" {
		return errors.New("local fixture requires an empty installation")
	}
	if err := validateClient(request.Client); err != nil {
		return err
	}
	switch request.Initialization {
	case "empty", "current":
		if request.SeedPath != "" {
			return errors.New("Kotlin Android empty initialization cannot use a seed")
		}
	case "seed":
		if request.SeedPath == "" {
			return errors.New("Kotlin Android seed initialization requires a seed")
		}
	default:
		return errors.New("Kotlin Android initialization is unsupported")
	}
	return nil
}

func databaseModeForInitialization(initialization string) (string, error) {
	switch initialization {
	case "empty", "current":
		return "create", nil
	case "seed":
		return "reuse", nil
	default:
		return "", errors.New("Kotlin Android initialization is unsupported")
	}
}

func (p *Platform) openClient(ctx context.Context, client *platformClient, seedName, databaseMode string, fixtures ...*scenarios.NativeLocalFixture) (Result, error) {
	var fixture *scenarios.NativeLocalFixture
	if len(fixtures) == 1 {
		fixture = fixtures[0]
	}
	token, err := p.config.AuthToken(ctx, client.client)
	if err != nil || token == "" || len(token) > 16384 {
		return Result{}, errors.New("resolve Kotlin Android client authentication failed")
	}
	databaseKey := androidDatabaseName(client.client.DatabaseKey)
	result, err := client.session.Execute(ctx, Request{
		Operation:         "open",
		DatabaseKey:       databaseKey,
		DatabaseMode:      databaseMode,
		ServerURL:         p.config.ServerURL,
		AuthToken:         token,
		ClientID:          client.client.ClientID,
		SeedDatabaseName:  seedName,
		LocalFixture:      fixture,
		Platform:          p.config.Platform,
		AppVersion:        p.config.AppVersion,
		PullPageSize:      p.config.PullPageSize,
		PushBatchSize:     p.config.PushBatchSize,
		TransportCapacity: p.config.TransportCapacity,
	})
	if err != nil {
		return Result{}, fmt.Errorf("open Kotlin Android client: %w", err)
	}
	if result.Status == nil || *result.Status == "" {
		return Result{}, errors.New("Kotlin Android client open did not return status")
	}
	if result.ProvenanceMaintenanceWorkCursor == nil || *result.ProvenanceMaintenanceWorkCursor < 0 {
		return Result{}, errors.New("Kotlin Android open did not return a valid maintenance cursor")
	}
	// The cursor counts maintenance work for one open database instance, so a
	// relaunch starts it again. Compare it only inside one process, where a
	// backward move is a real defect.
	if client.processID != "" && result.ProcessID == client.processID &&
		*result.ProvenanceMaintenanceWorkCursor < client.maintenanceCursor {
		return Result{}, errors.New("Kotlin Android open moved the maintenance cursor backward")
	}
	client.processID = result.ProcessID
	client.databaseIdentityFingerprint = result.DatabaseIdentityFingerprint
	client.maintenanceCursor = *result.ProvenanceMaintenanceWorkCursor
	client.terminated = false
	client.started = false
	return result, nil
}

func (p *Platform) initializeCurrent(ctx context.Context, client *platformClient) error {
	completed, _, err := p.runPublicCall(ctx, client, "start")
	if err != nil {
		return fmt.Errorf("initialize current Kotlin Android database: %w", err)
	}
	if completed.Completion != "idle" {
		return errors.New("current Kotlin Android database initialization did not reach idle")
	}
	result, err := captureClientState(ctx, client)
	if err != nil {
		return err
	}
	if err := client.advanceMaintenanceCursor(result); err != nil {
		return err
	}
	stopped, err := client.session.Execute(ctx, Request{Operation: "lifecycle", LifecycleOperation: "stop"})
	if err != nil || stopped.Status == nil || *stopped.Status == "" {
		return errors.New("stop current Kotlin Android database initialization failed")
	}
	if err := client.advanceMaintenanceCursor(stopped); err != nil {
		return err
	}
	client.started = false
	return nil
}

func androidDatabaseName(databaseKey string) string {
	digest := sha256.Sum256([]byte("synchro:android:application-database:v1\x00" + databaseKey))
	return hex.EncodeToString(digest[:]) + ".sqlite"
}

func androidSessionID(client Client) string {
	digest := sha256.Sum256([]byte("synchro:android:instrumentation-session:v1\x00" + client.Key + "\x00" + client.UserID + "\x00" + client.ClientID + "\x00" + client.DatabaseKey))
	return "s" + hex.EncodeToString(digest[:])
}

// ApplyStep executes one direct local client operation.
func (p *Platform) ApplyStep(ctx context.Context, client Client, operation scenarios.Operation) (StepObservation, error) {
	if err := platformContext(ctx); err != nil {
		return StepObservation{}, err
	}
	if err := scenarios.ValidateOperation(operation); err != nil {
		return StepObservation{}, fmt.Errorf("Kotlin Android apply operation is invalid: %w", err)
	}
	if scenarios.OperationKey(operation) != "local/write" {
		return StepObservation{}, fmt.Errorf("Kotlin Android apply operation %s is unsupported", scenarios.OperationKey(operation))
	}
	state, err := p.clientFor(client)
	if err != nil {
		return StepObservation{}, err
	}
	action, selector, err := decodeLocalWrite(operation, client)
	if err != nil {
		return StepObservation{}, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := state.available("apply"); err != nil {
		return StepObservation{}, err
	}
	beforeCursor := state.maintenanceCursor
	before := Result{ProvenanceMaintenanceWorkCursor: &beforeCursor}
	checkpoint := state.session.Checkpoint()
	started := time.Now()
	result, err := state.session.Execute(ctx, Request{Operation: "local-action", LocalAction: &action})
	if err != nil {
		return StepObservation{}, fmt.Errorf("execute Kotlin Android local action: %w", err)
	}
	validRetainedDelete := action.Operation == "delete" && result.RowsAffected != nil && *result.RowsAffected == 0 && result.RetainedDeleteCaptured != nil && *result.RetainedDeleteCaptured
	if result.RowsAffected == nil || (*result.RowsAffected != 1 && !validRetainedDelete) {
		return StepObservation{}, errors.New("Kotlin Android local action did not affect one row")
	}
	state.selectors[selectorKey(selector)] = selector
	observations, err := state.session.ObservationsAfter(checkpoint)
	if err != nil {
		return StepObservation{}, err
	}
	window, err := state.windowFromResults(started, before, result, observations)
	if err != nil {
		return StepObservation{}, err
	}
	return observationWithWindow(StepObservation{Disposition: "success"}, window), nil
}

// RequestStep runs one public client synchronization and returns its matching request fact.
func (p *Platform) RequestStep(ctx context.Context, client Client, operation scenarios.Operation) (StepObservation, error) {
	if err := platformContext(ctx); err != nil {
		return StepObservation{}, err
	}
	if err := scenarios.ValidateOperation(operation); err != nil {
		return StepObservation{}, fmt.Errorf("Kotlin Android request operation is invalid: %w", err)
	}
	class, _, _, err := requestDispatch(operation)
	if err != nil {
		return StepObservation{}, err
	}
	method := "sync-now"
	if class == "connect" {
		method = "start"
	}
	completed, err := p.Synchronize(ctx, SynchronizeRequest{
		Client:     client,
		Method:     method,
		Operations: []scenarios.Operation{operation},
	})
	if err != nil {
		return StepObservation{}, err
	}
	if len(completed.Steps) != 1 {
		return StepObservation{}, errors.New("Kotlin Android request did not produce one transport observation")
	}
	observation := completed.Steps[0]
	observation.Completion = completed.Completion
	observation.DurationNanoseconds = completed.DurationNanoseconds
	observation.ProvenanceMaintenanceWork = completed.ProvenanceMaintenanceWork
	observation.ReplayedMutationCount = completed.ReplayedMutationCount
	return observation, nil
}

// Synchronize runs grouped transport operations through one public client call.
func (p *Platform) Synchronize(ctx context.Context, request SynchronizeRequest) (SynchronizationResult, error) {
	if err := platformContext(ctx); err != nil {
		return SynchronizationResult{}, err
	}
	if !validMethod(request.Method) {
		return SynchronizationResult{}, errors.New("Kotlin Android synchronization method is invalid")
	}
	dropBatchID, err := validateRequestOperations(request.Client, request.Operations)
	if err != nil {
		return SynchronizationResult{}, err
	}
	state, err := p.clientFor(request.Client)
	if err != nil {
		return SynchronizationResult{}, err
	}
	if dropBatchID != "" {
		if _, enabled, faultErr := temporaryUnavailablePushTargetForOperations(request.Operations); faultErr != nil {
			return SynchronizationResult{}, faultErr
		} else if enabled {
			return SynchronizationResult{}, errors.New("Kotlin Android response loss cannot combine with a temporary-unavailable push fault")
		}
		p.installMu.Lock()
		defer p.installMu.Unlock()
		state.mu.Lock()
		defer state.mu.Unlock()
		if err := state.available("synchronization"); err != nil {
			return SynchronizationResult{}, err
		}
		if _, dropLast, _, dispatchErr := requestDispatch(request.Operations[len(request.Operations)-1]); dispatchErr != nil || !dropLast {
			return SynchronizationResult{}, errors.New("Kotlin Android response-loss request must end its public call")
		}
		peers, err := p.lockPeerClientsForProcessReplacement(state)
		if err != nil {
			return SynchronizationResult{}, err
		}
		defer unlockPlatformClients(peers)
		return p.synchronizeWithResponseLoss(ctx, state, request.Method, request.Operations, dropBatchID)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := state.available("synchronization"); err != nil {
		return SynchronizationResult{}, err
	}
	releaseFault, faultArmed, err := p.armTemporaryUnavailablePush(request.Operations)
	if err != nil {
		return SynchronizationResult{}, err
	}
	if faultArmed {
		defer releaseFault()
	}
	before, err := captureClientState(ctx, state)
	if err != nil {
		return SynchronizationResult{}, err
	}
	checkpoint := state.session.Checkpoint()
	started := time.Now()
	completed, observations, err := p.runPublicCall(ctx, state, request.Method)
	if err != nil {
		return SynchronizationResult{}, err
	}
	mapped, err := mapTransportOperations(request.Operations, observations, before)
	if err != nil {
		return SynchronizationResult{}, fmt.Errorf("Kotlin public call state=%s completion=%s: %w", completed.State, completed.Completion, err)
	}
	window, err := p.completeWindow(ctx, state, checkpoint, started, before)
	if err != nil {
		return SynchronizationResult{}, err
	}
	if state.restarted {
		window.replayedMutations = replayedMutationCount(window.observations)
		state.restarted = false
	}
	state.started = true
	return synchronizationResult(completed.Completion, mapped, window), nil
}

func (p *Platform) synchronizeWithResponseLoss(ctx context.Context, state *platformClient, method string, operations []scenarios.Operation, batchID string) (SynchronizationResult, error) {
	before, err := captureClientState(ctx, state)
	if err != nil {
		return SynchronizationResult{}, err
	}
	checkpoint := state.session.Checkpoint()
	started := time.Now()
	callID := p.nextCallID(state)
	operationClass, _, _, err := requestDispatch(operations[0])
	if err != nil {
		return SynchronizationResult{}, err
	}
	if _, err := state.session.Execute(ctx, Request{Operation: "arm-transport-pause", TransportOperation: operationClass}); err != nil {
		return SynchronizationResult{}, fmt.Errorf("arm Kotlin Android transport pause: %w", err)
	}
	begin, err := state.session.Execute(ctx, Request{Operation: "begin-call", CallID: callID, Method: effectivePublicMethod(method, state.started)})
	if err != nil {
		return SynchronizationResult{}, fmt.Errorf("start Kotlin Android response-loss call: %w", err)
	}
	inFlight, err := clientCallResult(begin)
	if err != nil || inFlight.CallID != callID || inFlight.State != "in_flight" || inFlight.Completion != "" {
		return SynchronizationResult{}, errors.New("Kotlin Android response-loss call did not enter flight")
	}
	if err := waitForTransportObservation(ctx, state, checkpoint, operationClass); err != nil {
		return SynchronizationResult{}, err
	}
	if _, err := state.session.Execute(ctx, Request{Operation: "await-transport-pause", TransportOperation: operationClass}); err != nil {
		return SynchronizationResult{}, fmt.Errorf("await Kotlin Android transport pause: %w", err)
	}
	lastState, err := captureClientState(ctx, state)
	if err != nil {
		return SynchronizationResult{}, err
	}
	observations, err := state.session.ObservationsAfter(checkpoint)
	if err != nil {
		return SynchronizationResult{}, err
	}
	if len(observations) == 0 || observations[len(observations)-1].OperationClass != operationClass {
		return SynchronizationResult{}, errors.New("Kotlin Android response-loss transport observation is not the covered request")
	}
	mapped, err := mapTransportOperations(operations[:1], observations, before)
	if err != nil {
		return SynchronizationResult{}, err
	}
	for index := 1; index < len(operations); index++ {
		stepCheckpoint := state.session.Checkpoint()
		operationClass, _, _, err = requestDispatch(operations[index])
		if err != nil {
			return SynchronizationResult{}, err
		}
		if _, err := state.session.Execute(ctx, Request{Operation: "arm-transport-pause", TransportOperation: operationClass}); err != nil {
			return SynchronizationResult{}, fmt.Errorf("arm next Kotlin Android transport pause: %w", err)
		}
		if _, err := state.session.Execute(ctx, Request{Operation: "resume-transport-pause"}); err != nil {
			return SynchronizationResult{}, fmt.Errorf("resume Kotlin Android transport pause: %w", err)
		}
		if err := waitForTransportObservation(ctx, state, stepCheckpoint, operationClass); err != nil {
			return SynchronizationResult{}, err
		}
		if _, err := state.session.Execute(ctx, Request{Operation: "await-transport-pause", TransportOperation: operationClass}); err != nil {
			return SynchronizationResult{}, fmt.Errorf("await next Kotlin Android transport pause: %w", err)
		}
		stepObservations, err := state.session.ObservationsAfter(stepCheckpoint)
		if err != nil {
			return SynchronizationResult{}, err
		}
		source, err := captureClientState(ctx, state)
		if err != nil {
			return SynchronizationResult{}, err
		}
		lastState = source
		step, err := mapTransportOperations(operations[index:index+1], stepObservations, source)
		if err != nil {
			return SynchronizationResult{}, err
		}
		mapped = append(mapped, step[0])
	}
	observations, err = state.session.ObservationsAfter(checkpoint)
	if err != nil {
		return SynchronizationResult{}, err
	}
	if len(observations) == 0 {
		return SynchronizationResult{}, errors.New("Kotlin Android response-loss call did not record a response")
	}
	last := observations[len(observations)-1]
	if last.StatusCode < 200 || last.StatusCode >= 300 {
		return SynchronizationResult{}, errors.New("Kotlin Android response loss requires a committed server response")
	}
	if method == "reset-schema-and-start" {
		state.selectors = make(map[string]RowSelector)
	}
	lostStep := &mapped[len(mapped)-1]
	if lostStep.Wire == nil {
		return SynchronizationResult{}, errors.New("Kotlin Android response loss has no wire observation")
	}
	lostStep.Wire.HTTPStatus = 0
	lostStep.Wire.ErrorCode = nil
	lostStep.Wire.Retryable = true
	window, err := state.windowFromResults(started, before, lastState, observations)
	if err != nil {
		return SynchronizationResult{}, err
	}
	peers, err := p.captureRestartPeers(ctx, state)
	if err != nil {
		return SynchronizationResult{}, err
	}
	oldSession := state.session
	loss := &pendingResponseLoss{
		batchID: batchID,
		before:  before,
		// The last paused capture is the complete pre-kill state for restart comparison.
		restartCapture: lastState,
		peers:          peers,
		observations:   cloneObservations(observations),
		started:        started,
	}
	if err := p.beginHostReplacement(state); err != nil {
		return SynchronizationResult{}, err
	}
	state.pendingLoss = loss
	if err := oldSession.Kill(ctx); err != nil {
		p.markHostUnavailable(oldSession.host)
		return SynchronizationResult{}, fmt.Errorf("terminate Kotlin Android client after server response: %w", err)
	}
	p.markHostUnavailable(oldSession.host)
	// The engine compares identities but does not confirm that the killed process exited.
	if err := oldSession.WaitForExit(ctx); err != nil {
		return SynchronizationResult{}, errors.New("Kotlin Android response-loss termination is not confirmed")
	}
	if err := oldSession.Close(ctx); err != nil {
		return SynchronizationResult{}, err
	}
	return synchronizationResult("blocked", mapped, window), nil
}

func waitForTransportObservation(ctx context.Context, state *platformClient, checkpoint uint64, operationClass string) error {
	for {
		if _, err := state.session.Execute(ctx, Request{Operation: "transport-snapshot"}); err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("wait for Kotlin Android transport observation %q: %w", operationClass, ctx.Err())
			}
			return fmt.Errorf("poll Kotlin Android transport observation: %w", err)
		}
		observations, err := state.session.ObservationsAfter(checkpoint)
		if err != nil {
			return err
		}
		for _, observation := range observations {
			if observation.OperationClass == operationClass {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for Kotlin Android transport observation %q: %w", operationClass, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// BeginCall starts one public call and pauses after its first upstream response.
func (p *Platform) BeginCall(ctx context.Context, request CallRequest) (ClientCallResult, error) {
	if err := platformContext(ctx); err != nil {
		return ClientCallResult{}, err
	}
	if len(request.Operations) != 1 || !validCallID(request.CallID) || !validMethod(request.Method) {
		return ClientCallResult{}, errors.New("Kotlin Android begin-call request is invalid")
	}
	dropBatchID, err := validateRequestOperations(request.Client, request.Operations)
	if err != nil {
		return ClientCallResult{}, err
	}
	if dropBatchID != "" {
		return ClientCallResult{}, errors.New("Kotlin Android response loss requires grouped synchronization")
	}
	if _, enabled, err := temporaryUnavailablePushTargetForOperations(request.Operations); err != nil {
		return ClientCallResult{}, err
	} else if enabled {
		return ClientCallResult{}, errors.New("Kotlin Android temporary-unavailable push fault requires synchronous synchronization")
	}
	operationClass, _, _, err := requestDispatch(request.Operations[0])
	if err != nil {
		return ClientCallResult{}, err
	}
	state, err := p.clientFor(request.Client)
	if err != nil {
		return ClientCallResult{}, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := state.available("begin-call"); err != nil {
		return ClientCallResult{}, err
	}
	before, err := captureClientState(ctx, state)
	if err != nil {
		return ClientCallResult{}, err
	}
	checkpoint := state.session.Checkpoint()
	started := time.Now()
	pauseAfterConnect := !state.started && operationClass != "connect"
	firstPauseClass := operationClass
	if pauseAfterConnect {
		firstPauseClass = "connect"
	}
	if _, err := state.session.Execute(ctx, Request{Operation: "arm-transport-pause", TransportOperation: firstPauseClass}); err != nil {
		return ClientCallResult{}, fmt.Errorf("arm Kotlin Android transport pause: %w", err)
	}
	begin, err := state.session.Execute(ctx, Request{Operation: "begin-call", CallID: request.CallID, Method: effectivePublicMethod(request.Method, state.started)})
	if err != nil {
		return ClientCallResult{}, fmt.Errorf("start paused Kotlin Android call: %w", err)
	}
	inFlight, err := clientCallResult(begin)
	if err != nil || inFlight.CallID != request.CallID || inFlight.State != "in_flight" || inFlight.Completion != "" {
		return ClientCallResult{}, errors.New("Kotlin Android paused call did not enter flight")
	}
	if err := waitForTransportObservation(ctx, state, checkpoint, firstPauseClass); err != nil {
		return ClientCallResult{}, err
	}
	if _, err := state.session.Execute(ctx, Request{Operation: "await-transport-pause", TransportOperation: firstPauseClass}); err != nil {
		return ClientCallResult{}, fmt.Errorf("await Kotlin Android transport pause: %w", err)
	}
	if pauseAfterConnect {
		connect, err := state.session.ObservationsAfter(checkpoint)
		if err != nil {
			return ClientCallResult{}, err
		}
		if len(connect) != 1 || connect[0].OperationClass != "connect" || connect[0].StatusCode != http.StatusOK || connect[0].ErrorCode != nil || connect[0].Retryable != nil {
			return ClientCallResult{}, errors.New("Kotlin Android staged call setup connect did not succeed")
		}
		if _, err := state.session.Execute(ctx, Request{Operation: "arm-transport-pause", TransportOperation: operationClass}); err != nil {
			return ClientCallResult{}, fmt.Errorf("arm covered Kotlin Android transport pause: %w", err)
		}
		if _, err := state.session.Execute(ctx, Request{Operation: "resume-transport-pause"}); err != nil {
			return ClientCallResult{}, fmt.Errorf("resume Kotlin Android staged call setup connect: %w", err)
		}
		if err := waitForTransportObservation(ctx, state, checkpoint, operationClass); err != nil {
			return ClientCallResult{}, err
		}
		if _, err := state.session.Execute(ctx, Request{Operation: "await-transport-pause", TransportOperation: operationClass}); err != nil {
			return ClientCallResult{}, fmt.Errorf("await covered Kotlin Android transport pause: %w", err)
		}
	}
	observations, err := state.session.ObservationsAfter(checkpoint)
	if err != nil {
		return ClientCallResult{}, err
	}
	covered := observations
	if pauseAfterConnect {
		if len(observations) != 2 {
			return ClientCallResult{}, errors.New("Kotlin Android staged call setup produced unexpected transport")
		}
		covered = observations[1:]
	}
	mapped, err := mapTransportOperations(request.Operations, covered, before)
	if err != nil {
		return ClientCallResult{}, err
	}
	state.activeCall = &pausedCall{
		id:                 request.CallID,
		checkpoint:         checkpoint,
		observedCheckpoint: state.session.Checkpoint(),
		started:            started,
		before:             before,
		paused:             true,
	}
	inFlight.Steps = mapped
	return inFlight, nil
}

// AwaitStep resumes one paused call and pauses after its next upstream response.
func (p *Platform) AwaitStep(ctx context.Context, request AwaitRequest) (StepObservation, error) {
	if err := platformContext(ctx); err != nil {
		return StepObservation{}, err
	}
	if !validCallID(request.CallID) {
		return StepObservation{}, errors.New("Kotlin Android await-step call ID is invalid")
	}
	dropBatchID, err := validateRequestOperations(request.Client, []scenarios.Operation{request.Operation})
	if err != nil {
		return StepObservation{}, err
	}
	if dropBatchID != "" {
		return StepObservation{}, errors.New("Kotlin Android response loss requires grouped synchronization")
	}
	if _, enabled, err := temporaryUnavailablePushTargetForOperations([]scenarios.Operation{request.Operation}); err != nil {
		return StepObservation{}, err
	} else if enabled {
		return StepObservation{}, errors.New("Kotlin Android temporary-unavailable push fault requires synchronous synchronization")
	}
	operationClass, _, _, err := requestDispatch(request.Operation)
	if err != nil {
		return StepObservation{}, err
	}
	var rebuildCursorSource, expectedRebuildCursor string
	if operationClass == "rebuild" {
		var payload struct {
			CursorSource string `json:"cursor_source"`
		}
		if err := json.Unmarshal(request.Operation.Payload, &payload); err != nil {
			return StepObservation{}, errors.New("decode paused Kotlin Android rebuild cursor source failed")
		}
		rebuildCursorSource = payload.CursorSource
		if rebuildCursorSource == "local_rebuild_continuation" {
			p.mu.Lock()
			expectedRebuildCursor = p.rebuildResponseCursors[request.Client.ClientID]
			p.mu.Unlock()
			if expectedRebuildCursor == "" {
				return StepObservation{}, errors.New("Kotlin Android paused rebuild continuation has no preceding response cursor")
			}
		}
	}
	state, err := p.clientFor(request.Client)
	if err != nil {
		return StepObservation{}, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	active := state.activeCall
	if state.terminated || state.session == nil || active == nil || active.id != request.CallID || !active.paused {
		return StepObservation{}, errors.New("Kotlin Android await-step has no matching paused call")
	}
	checkpoint := state.session.Checkpoint()
	if _, err := state.session.Execute(ctx, Request{Operation: "arm-transport-pause", TransportOperation: operationClass}); err != nil {
		return StepObservation{}, fmt.Errorf("arm next Kotlin Android transport pause: %w", err)
	}
	if operationUsesForgedRebuildCursor(request.Operation) {
		if _, err := state.session.Execute(ctx, Request{Operation: "override-rebuild-cursor", RebuildCursorOverride: forgedRebuildCursor}); err != nil {
			return StepObservation{}, fmt.Errorf("override paused Kotlin Android rebuild cursor: %w", err)
		}
	}
	if _, err := state.session.Execute(ctx, Request{Operation: "resume-transport-pause"}); err != nil {
		return StepObservation{}, fmt.Errorf("resume Kotlin Android transport pause: %w", err)
	}
	active.paused = false
	if err := waitForTransportObservation(ctx, state, checkpoint, operationClass); err != nil {
		return StepObservation{}, err
	}
	if _, err := state.session.Execute(ctx, Request{Operation: "await-transport-pause", TransportOperation: operationClass}); err != nil {
		return StepObservation{}, fmt.Errorf("await next Kotlin Android transport pause: %w", err)
	}
	observations, err := state.session.ObservationsAfter(checkpoint)
	if err != nil {
		return StepObservation{}, err
	}
	var mapped []StepObservation
	if operationClass == "rebuild" && rebuildCursorSource == "local_rebuild_continuation" {
		if len(observations) != 1 || observations[0].RequestFacts == nil || observations[0].RequestFacts.CursorFingerprint == nil || *observations[0].RequestFacts.CursorFingerprint != expectedRebuildCursor {
			return StepObservation{}, errors.New("Kotlin Android paused rebuild request did not use the preceding response cursor")
		}
		if err := validateOperationTransportFacts(request.Operation, observations[0]); err != nil {
			return StepObservation{}, err
		}
		observation, err := mapTransportObservation(observations[0])
		if err != nil {
			return StepObservation{}, err
		}
		mapped = []StepObservation{observation}
		p.mu.Lock()
		if p.rebuildResponseCursors[request.Client.ClientID] == expectedRebuildCursor {
			delete(p.rebuildResponseCursors, request.Client.ClientID)
		}
		p.mu.Unlock()
	} else {
		source := Result{}
		if operationClass != "rebuild" {
			source, err = captureClientState(ctx, state)
			if err != nil {
				return StepObservation{}, err
			}
		}
		mapped, err = mapTransportOperations([]scenarios.Operation{request.Operation}, observations, source)
		if err != nil {
			return StepObservation{}, err
		}
	}
	active.observedCheckpoint = state.session.Checkpoint()
	active.paused = true
	return mapped[0], nil
}

// AwaitCall resumes the final pause and waits for call completion.
func (p *Platform) AwaitCall(ctx context.Context, request CallRequest) (ClientCallResult, error) {
	if err := platformContext(ctx); err != nil {
		return ClientCallResult{}, err
	}
	if !validCallID(request.CallID) || request.Method != "" || len(request.Operations) != 0 {
		return ClientCallResult{}, errors.New("Kotlin Android await-call request is invalid")
	}
	state, err := p.clientFor(request.Client)
	if err != nil {
		return ClientCallResult{}, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	active := state.activeCall
	if state.terminated || state.session == nil || active == nil || active.id != request.CallID {
		return ClientCallResult{}, errors.New("Kotlin Android await-call has no matching active call")
	}
	if active.paused {
		if _, err := state.session.Execute(ctx, Request{Operation: "resume-transport-pause"}); err != nil {
			return ClientCallResult{}, fmt.Errorf("resume final Kotlin Android transport pause: %w", err)
		}
		active.paused = false
	}
	result, err := state.session.Execute(ctx, Request{Operation: "await-call", CallID: request.CallID})
	if err != nil {
		return ClientCallResult{}, fmt.Errorf("await paused Kotlin Android call: %w", err)
	}
	completed, err := clientCallResult(result)
	if err != nil || completed.CallID != request.CallID || completed.State != "completed" || !validCompletion(completed.Completion) {
		return ClientCallResult{}, errors.New("Kotlin Android paused call did not complete")
	}
	uncovered, err := state.session.ObservationsAfter(active.observedCheckpoint)
	if err != nil {
		return ClientCallResult{}, err
	}
	if len(uncovered) != 0 {
		return ClientCallResult{}, errors.New("Kotlin Android paused call produced an uncovered transport request")
	}
	observations, err := state.session.ObservationsAfter(active.checkpoint)
	if err != nil {
		return ClientCallResult{}, err
	}
	var window operationWindow
	if completed.Completion == "error" {
		window = operationWindow{observations: cloneObservations(observations), duration: time.Since(active.started)}
	} else {
		window, err = p.completeWindow(ctx, state, active.checkpoint, active.started, active.before)
		if err != nil {
			return ClientCallResult{}, err
		}
	}
	if state.restarted {
		window.replayedMutations = replayedMutationCount(observations)
		state.restarted = false
	}
	state.activeCall = nil
	state.started = true
	return clientCallResultWithWindow(completed, window), nil
}

// AbortCall replaces a client process that still owns a staged call.
func (p *Platform) AbortCall(ctx context.Context, request CallRequest) error {
	if err := platformContext(ctx); err != nil {
		return err
	}
	if !validCallID(request.CallID) || request.Method != "" || len(request.Operations) != 0 {
		return errors.New("Kotlin Android abort-call request is invalid")
	}
	state, err := p.clientFor(request.Client)
	if err != nil {
		return err
	}
	p.installMu.Lock()
	defer p.installMu.Unlock()
	state.mu.Lock()
	defer state.mu.Unlock()
	peers, err := p.lockPeerClientsForProcessReplacement(state)
	if err != nil {
		return err
	}
	defer unlockPlatformClients(peers)
	if state.terminated || state.session == nil || state.activeCall == nil || state.activeCall.id != request.CallID {
		return errors.New("Kotlin Android abort-call has no matching active call")
	}
	if _, err := p.restartClient(ctx, state); err != nil {
		return err
	}
	state.activeCall = nil
	return nil
}

// Lifecycle invokes one public client lifecycle operation.
func (p *Platform) Lifecycle(ctx context.Context, request LifecycleRequest) (StepObservation, error) {
	if err := platformContext(ctx); err != nil {
		return StepObservation{}, err
	}
	if !validLifecycle(request.Operation) {
		return StepObservation{}, errors.New("Kotlin Android lifecycle operation is unsupported")
	}
	state, err := p.clientFor(request.Client)
	if err != nil {
		return StepObservation{}, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if err := state.available("lifecycle"); err != nil {
		return StepObservation{}, err
	}
	before, err := captureClientState(ctx, state)
	if err != nil {
		return StepObservation{}, err
	}
	checkpoint := state.session.Checkpoint()
	started := time.Now()
	result, err := state.session.Execute(ctx, Request{Operation: "lifecycle", LifecycleOperation: request.Operation})
	if err != nil {
		return StepObservation{}, fmt.Errorf("run Kotlin Android lifecycle operation: %w", err)
	}
	if result.Status == nil || *result.Status == "" {
		return StepObservation{}, errors.New("Kotlin Android lifecycle operation did not return status")
	}
	window, err := p.completeWindow(ctx, state, checkpoint, started, before)
	if err != nil {
		return StepObservation{}, err
	}
	if request.Operation == "stop" {
		state.started = false
	}
	return observationWithWindow(StepObservation{Disposition: "success"}, window), nil
}

// ProcessStep executes a supported client process operation.
func (p *Platform) ProcessStep(ctx context.Context, client Client, operation scenarios.Operation) (StepObservation, error) {
	if err := platformContext(ctx); err != nil {
		return StepObservation{}, err
	}
	if err := scenarios.ValidateOperation(operation); err != nil {
		return StepObservation{}, fmt.Errorf("Kotlin Android process operation is invalid: %w", err)
	}
	if err := operationIdentityMatches(operation, client); err != nil {
		return StepObservation{}, err
	}
	state, err := p.clientFor(client)
	if err != nil {
		return StepObservation{}, err
	}
	switch scenarios.OperationKey(operation) {
	case "process/restart-client":
		p.installMu.Lock()
		defer p.installMu.Unlock()
		state.mu.Lock()
		defer state.mu.Unlock()
		peers, err := p.lockPeerClientsForProcessReplacement(state)
		if err != nil {
			return StepObservation{}, err
		}
		defer unlockPlatformClients(peers)
		if state.pendingLoss != nil {
			return p.relaunchPendingResponseLoss(ctx, state, state.pendingLoss)
		}
		if state.terminated || state.session == nil || state.activeCall != nil && !state.activeCall.paused {
			return StepObservation{}, errors.New("Kotlin Android client is unavailable for restart")
		}
		// A staged call is paused before its next local transition. Killing it here
		// models process loss at that durable boundary, not a completed call restart.
		state.activeCall = nil
		started := time.Now()
		opened, err := p.restartClient(ctx, state)
		if err != nil {
			return StepObservation{}, err
		}
		window, err := state.windowFromResults(started, opened, opened, nil)
		if err != nil {
			return StepObservation{}, err
		}
		return observationWithWindow(StepObservation{Disposition: "success"}, window), nil
	case "process/response-loss":
		batchID, err := responseLossBatch(operation, client)
		if err != nil {
			return StepObservation{}, err
		}
		p.installMu.Lock()
		defer p.installMu.Unlock()
		state.mu.Lock()
		defer state.mu.Unlock()
		peers, err := p.lockPeerClientsForProcessReplacement(state)
		if err != nil {
			return StepObservation{}, err
		}
		defer unlockPlatformClients(peers)
		loss := state.pendingLoss
		if !state.terminated || state.session != nil || loss == nil || loss.batchID != batchID {
			return StepObservation{}, errors.New("Kotlin Android response loss has no matching interrupted request")
		}
		return p.relaunchPendingResponseLoss(ctx, state, loss)
	default:
		return StepObservation{}, fmt.Errorf("Kotlin Android process operation %s is unsupported", scenarios.OperationKey(operation))
	}
}

func (p *Platform) relaunchPendingResponseLoss(ctx context.Context, state *platformClient, loss *pendingResponseLoss) (StepObservation, error) {
	if !state.terminated || state.session != nil || loss == nil {
		return StepObservation{}, errors.New("Kotlin Android response loss has no interrupted process")
	}
	started := time.Now()
	opened, err := p.relaunchExistingClient(ctx, state, loss.peers)
	if err != nil {
		return StepObservation{}, fmt.Errorf("relaunch Kotlin Android client after response loss: %w", err)
	}
	after, err := captureClientState(ctx, state)
	if err != nil {
		p.discardRelaunchedClient(state)
		return StepObservation{}, fmt.Errorf("capture Kotlin Android client after response loss: %w", err)
	}
	if err := checkRestartInvariants(state.client, loss.restartCapture, after); err != nil {
		p.discardRelaunchedClient(state)
		return StepObservation{}, err
	}
	if err := p.checkRestartPeerInvariants(ctx, loss.peers); err != nil {
		p.discardRelaunchedClient(state)
		return StepObservation{}, err
	}
	state.pendingLoss = nil
	p.completeHostReplacement(state)
	state.restarted = true
	window, err := state.windowFromResults(started, opened, opened, nil)
	if err != nil {
		return StepObservation{}, err
	}
	return observationWithWindow(StepObservation{Disposition: "success"}, window), nil
}

func durableClientState(result Result) Result {
	result.Status = nil
	result.RowsAffected = nil
	result.ProvenanceMaintenanceWorkCursor = nil
	result.Events = nil
	result.EventsOverflowed = false
	result.Failure = nil
	result.TransportMilestone = nil
	result.TransportObservations = nil
	result.CallID = nil
	result.State = nil
	result.Completion = nil
	result.CallErrorCategory = nil
	result.ProcessID = ""
	result.DatabaseIdentityFingerprint = ""
	result.DurableStateFingerprint = ""
	return result
}

func (p *Platform) restartClient(ctx context.Context, client *platformClient) (Result, error) {
	before, err := captureClientState(ctx, client)
	if err != nil {
		return Result{}, fmt.Errorf("capture Kotlin Android client before restart: %w", err)
	}
	peers, err := p.captureRestartPeers(ctx, client)
	if err != nil {
		return Result{}, err
	}
	oldSession := client.session
	if err := oldSession.Kill(ctx); err != nil {
		p.markHostUnavailable(oldSession.host)
		return Result{}, err
	}
	p.markHostUnavailable(oldSession.host)
	// The engine compares identities but does not confirm that the killed process exited.
	if err := oldSession.WaitForExit(ctx); err != nil {
		return Result{}, errors.New("Kotlin Android client termination is not confirmed")
	}
	if err := oldSession.Close(ctx); err != nil {
		return Result{}, err
	}
	opened, err := p.relaunchExistingClient(ctx, client, peers)
	if err != nil {
		return Result{}, fmt.Errorf("relaunch Kotlin Android client: %w", err)
	}
	after, err := captureClientState(ctx, client)
	if err != nil {
		p.discardRelaunchedClient(client)
		return Result{}, fmt.Errorf("capture Kotlin Android client after restart: %w", err)
	}
	if err := checkRestartInvariants(client.client, before, after); err != nil {
		p.discardRelaunchedClient(client)
		return Result{}, err
	}
	if err := p.checkRestartPeerInvariants(ctx, peers); err != nil {
		p.discardRelaunchedClient(client)
		return Result{}, err
	}
	client.restarted = true
	return opened, nil
}

func (p *Platform) relaunchExistingClient(ctx context.Context, client *platformClient, peers []restartPeerCapture) (Result, error) {
	clients := make([]*platformClient, 0, len(peers)+1)
	clients = append(clients, client)
	for _, peer := range peers {
		clients = append(clients, peer.client)
	}
	sort.Slice(clients, func(left, right int) bool {
		return clients[left].client.Key < clients[right].client.Key
	})
	config := p.config
	config.ApplicationAPKPath = ""
	config.InstrumentationAPKPath = ""
	session, err := StartSession(ctx, config)
	if err != nil {
		return Result{}, err
	}
	if err := configureAdapterReverse(ctx, session, p.config.ServerURL); err != nil {
		closeKotlinSession(session)
		return Result{}, err
	}
	p.mu.Lock()
	p.host = session
	p.mu.Unlock()
	var opened Result
	for _, candidate := range clients {
		candidate.session = &clientSession{host: session, platform: p, sessionID: androidSessionID(candidate.client), tracker: &Session{}}
		result, openErr := p.openClient(ctx, candidate, "", "existing")
		if openErr == nil && candidate != client {
			candidate.restarted = true
		}
		if openErr != nil {
			err = openErr
			break
		}
		if candidate == client {
			opened = result
		}
	}
	if err != nil {
		closeKotlinSession(session)
		p.mu.Lock()
		if p.host == session {
			p.host = nil
		}
		p.mu.Unlock()
		for _, candidate := range clients {
			candidate.session = nil
			candidate.terminated = true
			candidate.started = false
		}
		return Result{}, err
	}
	return opened, nil
}

// captureRestartPeers requires the target and all peer locks. It captures only
// clients served by the target host before that host is terminated.
func (p *Platform) captureRestartPeers(ctx context.Context, client *platformClient) ([]restartPeerCapture, error) {
	if client.session == nil || client.session.host == nil {
		return nil, errors.New("Kotlin Android client host is unavailable for replacement")
	}
	host := client.session.host
	p.mu.Lock()
	candidates := make([]*platformClient, 0, len(p.clients))
	for _, candidate := range p.clients {
		if candidate != client && candidate.session != nil && candidate.session.host == host && !candidate.terminated {
			candidates = append(candidates, candidate)
		}
	}
	p.mu.Unlock()
	sort.Slice(candidates, func(left, right int) bool {
		return candidates[left].client.Key < candidates[right].client.Key
	})
	peers := make([]restartPeerCapture, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.started {
			stopped, err := candidate.session.Execute(ctx, Request{Operation: "lifecycle", LifecycleOperation: "stop"})
			if err != nil {
				return nil, fmt.Errorf("stop Kotlin Android peer %q before restart: %w", candidate.client.Key, err)
			}
			if stopped.Status == nil || *stopped.Status == "" {
				return nil, fmt.Errorf("stop Kotlin Android peer %q before restart failed", candidate.client.Key)
			}
			if err := candidate.advanceMaintenanceCursor(stopped); err != nil {
				return nil, fmt.Errorf("record Kotlin Android peer %q stop before restart: %w", candidate.client.Key, err)
			}
			candidate.started = false
		}
		before, err := captureClientState(ctx, candidate)
		if err != nil {
			return nil, fmt.Errorf("capture Kotlin Android peer %q before restart: %w", candidate.client.Key, err)
		}
		peers = append(peers, restartPeerCapture{client: candidate, before: before})
	}
	return peers, nil
}

func (p *Platform) checkRestartPeerInvariants(ctx context.Context, peers []restartPeerCapture) error {
	for _, peer := range peers {
		after, err := captureClientState(ctx, peer.client)
		if err != nil {
			return fmt.Errorf("capture Kotlin Android peer %q after restart: %w", peer.client.client.Key, err)
		}
		if err := checkRestartPeerInvariant(peer, after); err != nil {
			return err
		}
	}
	return nil
}

func checkRestartPeerInvariant(peer restartPeerCapture, after Result) error {
	if err := checkRestartInvariants(peer.client.client, peer.before, after); err != nil {
		return fmt.Errorf("Kotlin Android peer %q restart invariant failed: %w", peer.client.client.Key, err)
	}
	return nil
}

func (p *Platform) beginHostReplacement(client *platformClient) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pendingHostReplacement != nil {
		return errors.New("Kotlin Android host replacement is already pending")
	}
	p.pendingHostReplacement = client
	return nil
}

func (p *Platform) completeHostReplacement(client *platformClient) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pendingHostReplacement == client {
		p.pendingHostReplacement = nil
	}
}

// markHostUnavailable requires the target and all peer locks. Membership stays
// in Platform.clients so replacement can reopen each former host member.
func (p *Platform) markHostUnavailable(host *Session) {
	if host == nil {
		return
	}
	p.mu.Lock()
	clients := make([]*platformClient, 0, len(p.clients))
	for _, candidate := range p.clients {
		if candidate.session != nil && candidate.session.host == host {
			clients = append(clients, candidate)
		}
	}
	p.mu.Unlock()
	for _, candidate := range clients {
		candidate.session = nil
		candidate.terminated = true
		candidate.started = false
	}
}

// lockPeerClientsForProcessReplacement requires installMu and client.mu.
// It retains every peer lock until replacement finishes.
func (p *Platform) lockPeerClientsForProcessReplacement(client *platformClient) ([]*platformClient, error) {
	p.mu.Lock()
	clients := make([]*platformClient, 0, len(p.clients))
	for _, candidate := range p.clients {
		clients = append(clients, candidate)
	}
	p.mu.Unlock()
	sort.Slice(clients, func(left, right int) bool {
		return clients[left].client.Key < clients[right].client.Key
	})
	locked := make([]*platformClient, 0, len(clients))
	for _, candidate := range clients {
		if candidate == client {
			continue
		}
		candidate.mu.Lock()
		locked = append(locked, candidate)
		if candidate.activeCall != nil || candidate.pendingLoss != nil {
			unlockPlatformClients(locked)
			return nil, errors.New("Kotlin Android peer client has active work during process replacement")
		}
	}
	return locked, nil
}

func unlockPlatformClients(clients []*platformClient) {
	for index := len(clients) - 1; index >= 0; index-- {
		clients[index].mu.Unlock()
	}
}

func (p *Platform) discardRelaunchedClient(client *platformClient) {
	var session *Session
	if client.session != nil {
		session = client.session.host
	}
	closeKotlinSession(session)
	p.mu.Lock()
	if p.host == session {
		p.host = nil
	}
	clients := make([]*platformClient, 0, len(p.clients))
	for _, candidate := range p.clients {
		clients = append(clients, candidate)
	}
	p.mu.Unlock()
	for _, candidate := range clients {
		if candidate.session != nil && candidate.session.host == session {
			candidate.session = nil
			candidate.terminated = true
			candidate.started = false
		}
	}
}

func checkRestartInvariants(client Client, before, after Result) error {
	if err := validateCapturedClientState(before); err != nil {
		return fmt.Errorf("assemble Kotlin Android restart invariant observation 1: %w", err)
	}
	if err := validateCapturedClientState(after); err != nil {
		return fmt.Errorf("assemble Kotlin Android restart invariant observation 2: %w", err)
	}
	if restartCaptureExceedsDetailBounds(before) || restartCaptureExceedsDetailBounds(after) {
		observations := []invariants.Observation{
			{
				Sequence: 1,
				Clients: []invariants.ClientObservation{{
					State:   scenarios.ClientDurabilityFact{UserID: client.UserID, ClientID: client.ClientID},
					Process: &invariants.ProcessIdentityObservation{ProcessID: before.ProcessID, DatabaseIdentityFingerprint: before.DatabaseIdentityFingerprint},
				}},
			},
			{
				Sequence: 2,
				Clients: []invariants.ClientObservation{{
					State:           scenarios.ClientDurabilityFact{UserID: client.UserID, ClientID: client.ClientID},
					Process:         &invariants.ProcessIdentityObservation{ProcessID: after.ProcessID, DatabaseIdentityFingerprint: after.DatabaseIdentityFingerprint},
					RestartBoundary: true,
				}},
			},
		}
		violations, err := invariants.CheckNoStateForks(observations)
		if err != nil {
			return fmt.Errorf("check Kotlin Android restart invariant: %w", err)
		}
		rules := make([]string, 0, len(violations)+1)
		for _, violation := range violations {
			// The aggregate fingerprint replaces detail that exceeds the capture bounds.
			if violation.RuleID != invariants.RuleStateForkCaptureIncomplete {
				rules = append(rules, string(violation.RuleID))
			}
		}
		if before.DurableStateFingerprint != after.DurableStateFingerprint {
			rules = append(rules, string(invariants.RuleStateForkDurableStateChanged))
		}
		if len(rules) != 0 {
			return fmt.Errorf("Kotlin Android restart violated invariant rules %s", strings.Join(rules, ","))
		}
		return nil
	}
	observations := make([]invariants.Observation, 0, 2)
	for index, capture := range []Result{before, after} {
		observedClient, err := restartInvariantClientObservation(client, capture, index == 1)
		if err != nil {
			return fmt.Errorf("assemble Kotlin Android restart invariant observation %d: %w", index+1, err)
		}
		observations = append(observations, invariants.Observation{
			Sequence: uint64(index + 1),
			Clients:  []invariants.ClientObservation{observedClient},
		})
	}
	violations, err := invariants.CheckNoStateForks(observations)
	if err != nil {
		return fmt.Errorf("check Kotlin Android restart invariant: %w", err)
	}
	rules := make([]string, 0, len(violations)+1)
	durableStateChanged := false
	for _, violation := range violations {
		rules = append(rules, string(violation.RuleID))
		durableStateChanged = durableStateChanged || violation.RuleID == invariants.RuleStateForkDurableStateChanged
	}
	if before.DurableStateFingerprint != after.DurableStateFingerprint && !durableStateChanged {
		rules = append(rules, string(invariants.RuleStateForkDurableStateChanged))
	}
	if len(rules) != 0 {
		return fmt.Errorf("Kotlin Android restart violated invariant rules %s", strings.Join(rules, ","))
	}
	return nil
}

func restartCaptureExceedsDetailBounds(capture Result) bool {
	return *capture.ApplicationRowCount > maximumRows ||
		*capture.RetainedMutationCount > maximumRecords ||
		*capture.RejectedMutationCount > maximumRecords ||
		*capture.ScopeStateCount > maximumRecords ||
		*capture.ScopeRowCount > maximumRecords ||
		*capture.ProvenanceCount > maximumRecords ||
		*capture.RowMetadataCount > maximumRecords ||
		*capture.RebuildAttemptCount > maximumRecords ||
		!presentJSON(capture.RebuildReceiptProofs)
}

func restartInvariantClientObservation(client Client, capture Result, restartBoundary bool) (invariants.ClientObservation, error) {
	// CheckNoStateForks trusts Complete. Reject captures that omit any bounded durable detail.
	if err := validateCapturedClientState(capture); err != nil {
		return invariants.ClientObservation{}, err
	}
	if restartCaptureExceedsDetailBounds(capture) {
		return invariants.ClientObservation{}, errors.New("Kotlin Android restart invariant capture exceeds complete bounds")
	}

	stateParts := make([]scenarios.StateFacts, 0, 6)
	stateClient := &platformClient{client: client}
	for _, source := range []string{"application-rows", "pending-mutations", "rejected-mutations", "scope-state", "provenance", "rebuild-state"} {
		facts, err := androidClientFactsForSource(source, stateClient, capture)
		if err != nil {
			return invariants.ClientObservation{}, err
		}
		stateParts = append(stateParts, scenarios.StateFacts{Clients: []scenarios.ClientDurabilityFact{*facts}})
	}
	merged, err := mergeKotlinStateFacts(stateParts...)
	if err != nil {
		return invariants.ClientObservation{}, err
	}
	if len(merged.Clients) != 1 ||
		len(merged.Clients[0].Queue) != *capture.RetainedMutationCount ||
		len(merged.Clients[0].Outcomes) != *capture.RejectedMutationCount ||
		len(merged.Clients[0].Checkpoints) != *capture.ScopeStateCount ||
		len(merged.Clients[0].Provenance) != *capture.ProvenanceCount {
		return invariants.ClientObservation{}, errors.New("Kotlin Android restart invariant durable facts are incomplete")
	}

	rows, err := restartInvariantRows(capture)
	if err != nil {
		return invariants.ClientObservation{}, err
	}
	scopes, err := restartInvariantScopes(capture)
	if err != nil {
		return invariants.ClientObservation{}, err
	}
	scopeRows, err := restartInvariantScopeRows(capture)
	if err != nil {
		return invariants.ClientObservation{}, err
	}
	return invariants.ClientObservation{
		State:     merged.Clients[0],
		Rows:      rows,
		Scopes:    scopes,
		ScopeRows: scopeRows,
		Process: &invariants.ProcessIdentityObservation{
			ProcessID:                   capture.ProcessID,
			DatabaseIdentityFingerprint: capture.DatabaseIdentityFingerprint,
		},
		RestartBoundary: restartBoundary,
		Complete:        true,
	}, nil
}

func restartInvariantRows(capture Result) ([]invariants.ClientRowObservation, error) {
	values, err := androidApplicationRows(capture.ApplicationRows)
	if err != nil {
		return nil, err
	}
	if len(values) != *capture.ApplicationRowCount {
		return nil, errors.New("Kotlin Android restart invariant application rows are incomplete")
	}
	var metadata []rowMetadataRecord
	if err := decodeFactArray(capture.RowMetadata, &metadata, maximumRecords); err != nil {
		return nil, errors.New("Kotlin Android restart invariant row metadata is invalid")
	}
	if len(metadata) != *capture.RowMetadataCount {
		return nil, errors.New("Kotlin Android restart invariant row metadata is incomplete")
	}
	seenMetadata := make(map[string]struct{}, len(metadata))
	for _, value := range metadata {
		key := value.TableName + "\x00" + value.RecordID
		if value.TableName == "" || value.RecordID == "" || value.ServerVersion == "" {
			return nil, errors.New("Kotlin Android restart invariant row metadata is invalid")
		}
		if _, duplicate := seenMetadata[key]; duplicate {
			return nil, errors.New("Kotlin Android restart invariant row metadata is duplicated")
		}
		seenMetadata[key] = struct{}{}
	}
	rows := make([]invariants.ClientRowObservation, 0, len(values)+len(metadata))
	for _, value := range values {
		canonical, err := json.Marshal(value)
		if err != nil {
			return nil, errors.New("encode Kotlin Android restart invariant application row failed")
		}
		rows = append(rows, invariants.ClientRowObservation{
			TableID: "kotlin-application-row",
			Row:     vectors.Row{PK: canonical},
		})
	}
	for _, value := range metadata {
		primaryKey, err := json.Marshal(value.RecordID)
		if err != nil {
			return nil, errors.New("encode Kotlin Android restart invariant row metadata identity failed")
		}
		var storedDigest *[sha256.Size]byte
		if value.RowChecksum != nil {
			storedDigest, err = restartInvariantChecksum(value.RowChecksum)
			if err != nil {
				return nil, err
			}
		}
		rows = append(rows, invariants.ClientRowObservation{
			TableID:       value.TableName,
			Row:           vectors.Row{PK: primaryKey},
			ServerVersion: value.ServerVersion,
			StoredDigest:  storedDigest,
		})
	}
	return rows, nil
}

func restartInvariantScopes(capture Result) ([]invariants.ClientScopeObservation, error) {
	values, err := androidCursorScopeStates(capture.ScopeStates)
	if err != nil {
		return nil, err
	}
	if len(values) != *capture.ScopeStateCount {
		return nil, errors.New("Kotlin Android restart invariant scopes are incomplete")
	}
	scopes := make([]invariants.ClientScopeObservation, 0, len(values))
	for _, value := range values {
		authoritative, err := restartInvariantChecksum(value.Checksum)
		if err != nil {
			return nil, err
		}
		var local *[sha256.Size]byte
		if value.LocalChecksum != "" {
			local, err = restartInvariantChecksum(&value.LocalChecksum)
			if err != nil {
				return nil, err
			}
		}
		scopes = append(scopes, invariants.ClientScopeObservation{
			ScopeID:             value.ScopeID,
			RawCursor:           clonePointer(value.Cursor),
			AuthoritativeDigest: authoritative,
			LocalDigest:         local,
			Generation:          uint64(value.Generation),
		})
	}
	return scopes, nil
}

func restartInvariantScopeRows(capture Result) ([]invariants.ClientScopeRowObservation, error) {
	values, err := androidScopeRows(capture.ScopeRows)
	if err != nil {
		return nil, err
	}
	if len(values) != *capture.ScopeRowCount {
		return nil, errors.New("Kotlin Android restart invariant scope rows are incomplete")
	}
	rows := make([]invariants.ClientScopeRowObservation, 0, len(values))
	for _, value := range values {
		digest, err := restartInvariantHexDigest(value.Checksum)
		if err != nil {
			return nil, err
		}
		identity, err := json.Marshal([]string{value.TableName, value.RecordID})
		if err != nil {
			return nil, errors.New("encode Kotlin Android restart invariant scope row identity failed")
		}
		rows = append(rows, invariants.ClientScopeRowObservation{
			ScopeID: value.ScopeID,
			Entry: vectors.DigestEntry{
				RowIdentity: identity,
				RowDigest:   digest,
			},
			Generation: uint64(value.Generation),
		})
	}
	return rows, nil
}

func restartInvariantChecksum(value *string) (*[sha256.Size]byte, error) {
	digest, err := androidChecksumDigest(value)
	if err != nil || digest == nil {
		return nil, err
	}
	decoded, err := restartInvariantHexDigest(*digest)
	if err != nil {
		return nil, err
	}
	return &decoded, nil
}

func restartInvariantHexDigest(value string) ([sha256.Size]byte, error) {
	if !validLowerHexDigest(value) {
		return [sha256.Size]byte{}, errors.New("Kotlin Android restart invariant digest is invalid")
	}
	decoded, err := hex.DecodeString(value)
	if err != nil {
		return [sha256.Size]byte{}, errors.New("decode Kotlin Android restart invariant digest failed")
	}
	var digest [sha256.Size]byte
	copy(digest[:], decoded)
	return digest, nil
}

func configureAdapterReverse(ctx context.Context, session *Session, serverURL string) error {
	port, required, err := adapterReversePort(serverURL)
	if err != nil {
		return err
	}
	if !required {
		return nil
	}
	if err := session.ReverseHostPort(ctx, port, port); err != nil {
		return fmt.Errorf("configure Kotlin Android adapter reverse: %w", err)
	}
	return nil
}

func adapterReversePort(serverURL string) (int, bool, error) {
	parsed, err := url.Parse(serverURL)
	if err != nil || parsed.Hostname() == "" {
		return 0, false, errors.New("Kotlin Android platform server URL is invalid")
	}
	host := strings.ToLower(parsed.Hostname())
	if host != "localhost" && host != "127.0.0.1" && host != "::1" {
		return 0, false, nil
	}
	port := 0
	if parsed.Port() != "" {
		port, err = strconv.Atoi(parsed.Port())
		if err != nil || !validPort(port) {
			return 0, false, errors.New("Kotlin Android platform server port is invalid")
		}
	} else if parsed.Scheme == "http" {
		port = 80
	} else if parsed.Scheme == "https" {
		port = 443
	} else {
		return 0, false, errors.New("Kotlin Android platform server URL is invalid")
	}
	return port, true, nil
}

func closeKotlinSession(session *Session) {
	if session == nil {
		return
	}
	cleanup, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	_ = session.Close(cleanup)
}

func closeClientSession(session *clientSession) {
	if session == nil {
		return
	}
	cleanup, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	_ = session.Close(cleanup)
}

func (p *Platform) runPublicCall(ctx context.Context, client *platformClient, method string) (ClientCallResult, []TransportObservation, error) {
	callID := p.nextCallID(client)
	checkpoint := client.session.Checkpoint()
	inFlight, err := client.session.Execute(ctx, Request{Operation: "begin-call", CallID: callID, Method: effectivePublicMethod(method, client.started)})
	if err != nil {
		return ClientCallResult{}, nil, fmt.Errorf("start Kotlin Android public call: %w", err)
	}
	inFlightResult, err := clientCallResult(inFlight)
	if err != nil || inFlightResult.CallID != callID || inFlightResult.State != "in_flight" || inFlightResult.Completion != "" {
		return ClientCallResult{}, nil, errors.New("Kotlin Android public call did not enter flight")
	}
	completed, err := client.session.Execute(ctx, Request{Operation: "await-call", CallID: callID})
	if err != nil {
		return ClientCallResult{}, nil, fmt.Errorf("await Kotlin Android public call: %w", err)
	}
	completedResult, err := clientCallResult(completed)
	if err != nil || completedResult.CallID != callID || completedResult.State != "completed" || !validCompletion(completedResult.Completion) {
		return ClientCallResult{}, nil, errors.New("Kotlin Android public call did not complete")
	}
	observations, err := client.session.ObservationsAfter(checkpoint)
	if err != nil {
		return ClientCallResult{}, nil, err
	}
	return completedResult, observations, nil
}

func effectivePublicMethod(method string, started bool) string {
	if method == "sync-now" && !started {
		return "start"
	}
	return method
}

func (p *Platform) nextCallID(client *platformClient) string {
	client.nextCall++
	return "kotlin_call_" + strconv.FormatUint(client.nextCall, 10)
}

func mapTransportObservation(observation TransportObservation) (StepObservation, error) {
	if err := validateTransportObservation(observation); err != nil {
		return StepObservation{}, err
	}
	facts := &WireFacts{HTTPStatus: observation.StatusCode}
	if observation.ErrorCode != nil {
		facts.ErrorCode = clonePointer(observation.ErrorCode)
	}
	facts.Retryable = wireRetryable(observation)
	if observation.RequestFacts != nil && observation.RequestFacts.MutationCount != nil {
		value := *observation.RequestFacts.MutationCount
		facts.MutationCount = &value
		facts.ReplayedMutationCount = &value
	}
	return StepObservation{Disposition: "success", Wire: facts}, nil
}

func mapTransportOperations(operations []scenarios.Operation, observations []TransportObservation, source Result) ([]StepObservation, error) {
	if len(observations) == len(operations)+1 && len(operations) != 0 && observations[0].OperationClass == "connect" {
		operationClass, _, _, err := requestDispatch(operations[0])
		if err != nil {
			return nil, err
		}
		implicitConnect := observations[0]
		if operationClass == "connect" || validateTransportObservation(implicitConnect) != nil || implicitConnect.StatusCode != http.StatusOK || implicitConnect.ErrorCode != nil || implicitConnect.Retryable != nil {
			return nil, errors.New("Kotlin Android implicit connect observation is invalid")
		}
		observations = observations[1:]
	}
	if len(operations) != len(observations) {
		metadata := make([]string, 0, min(len(observations), 8))
		for _, observation := range observations[:min(len(observations), 8)] {
			if validateTransportObservation(observation) != nil {
				metadata = append(metadata, "invalid")
				continue
			}
			metadata = append(metadata, fmt.Sprintf("%s:%d", observation.OperationClass, observation.StatusCode))
		}
		return nil, fmt.Errorf("Kotlin Android transport observations do not close covered requests: expected=%d observed=%d metadata=%v", len(operations), len(observations), metadata)
	}
	mapped := make([]StepObservation, len(operations))
	withinCallCheckpoints := make(map[string]string)
	for index := range operations {
		if err := validateOperationTransportFacts(operations[index], observations[index]); err != nil {
			return nil, err
		}
		if err := validateCursorSourceBinding(operations[index], observations[index], source, withinCallCheckpoints); err != nil {
			return nil, err
		}
		if observations[index].RebuildResponseFacts != nil && observations[index].RebuildResponseFacts.FinalScopeCursorFingerprint != nil {
			var payload struct {
				ScopeID string `json:"scope_id"`
			}
			if err := json.Unmarshal(operations[index].Payload, &payload); err != nil || payload.ScopeID == "" {
				return nil, errors.New("decode Kotlin Android authored rebuild scope failed")
			}
			if _, exists := withinCallCheckpoints[payload.ScopeID]; exists {
				return nil, errors.New("Kotlin Android public call produced multiple terminal rebuild cursors for one scope")
			}
			withinCallCheckpoints[payload.ScopeID] = *observations[index].RebuildResponseFacts.FinalScopeCursorFingerprint
		}
		observation, err := mapTransportObservation(observations[index])
		if err != nil {
			return nil, err
		}
		mapped[index] = observation
	}
	return mapped, nil
}

func validateOperationTransportFacts(operation scenarios.Operation, observation TransportObservation) error {
	if err := validateTransportObservation(observation); err != nil {
		return err
	}
	operationClass, _, _, err := requestDispatch(operation)
	if err != nil || observation.OperationClass != operationClass {
		return errors.New("Kotlin Android transport observation does not match the requested operation")
	}
	facts := observation.RequestFacts
	switch operationClass {
	case "connect":
		var payload struct {
			ProtocolVersion int               `json:"protocol_version"`
			KnownScopes     []json.RawMessage `json:"known_scopes"`
		}
		if err := json.Unmarshal(operation.Payload, &payload); err != nil || facts == nil || facts.ProtocolVersion == nil || *facts.ProtocolVersion != payload.ProtocolVersion || facts.ScopeCount == nil || *facts.ScopeCount != len(payload.KnownScopes) {
			return errors.New("Kotlin Android connect request facts do not match the authored operation")
		}
	case "pull":
		var payload struct {
			Scopes []struct {
				CursorSource string `json:"cursor_source"`
			} `json:"scopes"`
			Limit int `json:"limit"`
		}
		if err := json.Unmarshal(operation.Payload, &payload); err != nil {
			return errors.New("decode Kotlin Android authored pull request facts failed")
		}
		expectedCursors := 0
		for _, scope := range payload.Scopes {
			if scope.CursorSource != "none" {
				expectedCursors++
			}
		}
		if facts == nil || facts.ScopeCount == nil || *facts.ScopeCount != len(payload.Scopes) || facts.Limit == nil || *facts.Limit != payload.Limit || len(observation.CursorFingerprints) != expectedCursors {
			return errors.New("Kotlin Android pull request facts do not match the authored operation")
		}
	case "push":
		var payload struct {
			Request struct {
				Mutations []json.RawMessage `json:"mutations"`
			} `json:"request"`
		}
		if err := json.Unmarshal(operation.Payload, &payload); err != nil || facts == nil || facts.MutationCount == nil || *facts.MutationCount != len(payload.Request.Mutations) {
			return errors.New("Kotlin Android push request facts do not match the authored operation")
		}
	case "rebuild":
		var payload struct {
			RebuildID    string `json:"rebuild_id"`
			CursorSource string `json:"cursor_source"`
			Limit        int    `json:"limit"`
		}
		if err := json.Unmarshal(operation.Payload, &payload); err != nil {
			return errors.New("decode Kotlin Android authored rebuild request facts failed")
		}
		cursorPresent := payload.CursorSource != "none"
		if payload.RebuildID == "" || facts == nil || facts.RebuildIDFingerprint == nil {
			return errors.New("Kotlin Android rebuild identity facts are incomplete")
		}
		if facts.Limit == nil || *facts.Limit != payload.Limit {
			return errors.New("Kotlin Android rebuild limit does not match the authored operation")
		}
		if facts.CursorPresent == nil || *facts.CursorPresent != cursorPresent {
			return errors.New("Kotlin Android rebuild cursor presence does not match the authored operation")
		}
	}
	return nil
}

func validateCursorSourceBinding(operation scenarios.Operation, observation TransportObservation, source Result, withinCallCheckpoints map[string]string) error {
	switch operation.ContractOperation {
	case "pull":
		var payload struct {
			Scopes []struct {
				ScopeID      string `json:"scope_id"`
				CursorSource string `json:"cursor_source"`
			} `json:"scopes"`
		}
		if err := json.Unmarshal(operation.Payload, &payload); err != nil || payload.Scopes == nil {
			return errors.New("decode Kotlin Android authored pull cursor sources failed")
		}
		// A pull with no known scope reconciles assignment and carries no cursor.
		sourceKind := "none"
		if len(payload.Scopes) != 0 {
			sourceKind = payload.Scopes[0].CursorSource
		}
		for _, scope := range payload.Scopes {
			if scope.CursorSource != sourceKind {
				return errors.New("Kotlin Android authored pull cursor sources are mixed")
			}
		}
		expected := make([]string, 0)
		switch sourceKind {
		case "none":
		case "local_checkpoint":
			for _, scope := range payload.Scopes {
				if checkpoint, ok := withinCallCheckpoints[scope.ScopeID]; ok {
					expected = append(expected, checkpoint)
				}
			}
			if len(expected) != 0 {
				if len(expected) != len(payload.Scopes) {
					return errors.New("Kotlin Android within-call rebuild checkpoints do not cover authored pull scopes")
				}
			} else {
				states, err := androidCursorScopeStates(source.ScopeStates)
				if err != nil || len(states) != len(payload.Scopes) {
					return errors.New("Kotlin Android local checkpoint sources do not match authored pull scopes")
				}
				expected = make([]string, 0, len(states))
				for _, state := range states {
					if state.Cursor == nil || *state.Cursor == "" {
						return errors.New("Kotlin Android local checkpoint cursor is absent")
					}
					expected = append(expected, cursorFingerprint(*state.Cursor))
				}
			}
			sort.Strings(expected)
		default:
			return errors.New("Kotlin Android authored pull cursor source is unsupported")
		}
		if !reflect.DeepEqual(expected, observation.CursorFingerprints) {
			return errors.New("Kotlin Android pull cursor fingerprints do not match durable checkpoints")
		}
	case "rebuild":
		var payload struct {
			RebuildID    string `json:"rebuild_id"`
			CursorSource string `json:"cursor_source"`
		}
		if err := json.Unmarshal(operation.Payload, &payload); err != nil || payload.RebuildID == "" {
			return errors.New("decode Kotlin Android authored rebuild cursor source failed")
		}
		facts := observation.RequestFacts
		if facts == nil || facts.CursorPresent == nil {
			return errors.New("Kotlin Android rebuild cursor facts are absent")
		}
		switch payload.CursorSource {
		case "none":
			if *facts.CursorPresent || facts.CursorFingerprint != nil {
				return errors.New("Kotlin Android rebuild request used an unexpected cursor")
			}
		case "local_rebuild_continuation":
			attempts, err := androidRebuildAttempts(source.RebuildAttempts)
			if err != nil {
				return err
			}
			var cursor string
			matches := 0
			rebuildFingerprint := cursorFingerprint(payload.RebuildID)
			if facts.RebuildIDFingerprint != nil {
				rebuildFingerprint = *facts.RebuildIDFingerprint
			}
			for _, attempt := range attempts {
				if cursorFingerprint(attempt.RebuildID) == rebuildFingerprint {
					matches++
					if attempt.Cursor != nil {
						cursor = *attempt.Cursor
					}
				}
			}
			if matches != 1 || cursor == "" || !*facts.CursorPresent || facts.CursorFingerprint == nil || *facts.CursorFingerprint != cursorFingerprint(cursor) {
				return errors.New("Kotlin Android rebuild cursor fingerprint does not match the durable continuation")
			}
		case "forged":
			if !*facts.CursorPresent || facts.CursorFingerprint == nil || *facts.CursorFingerprint != cursorFingerprint(forgedRebuildCursor) {
				return errors.New("Kotlin Android forged rebuild cursor fingerprint does not match the deterministic override")
			}
		default:
			return errors.New("Kotlin Android authored rebuild cursor source is unsupported")
		}
	}
	return nil
}

func cursorFingerprint(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

func operationUsesForgedRebuildCursor(operation scenarios.Operation) bool {
	if operation.ContractOperation != "rebuild" {
		return false
	}
	var payload struct {
		CursorSource string `json:"cursor_source"`
	}
	return json.Unmarshal(operation.Payload, &payload) == nil && payload.CursorSource == "forged"
}

func clientCallResult(result Result) (ClientCallResult, error) {
	if result.CallID == nil || result.State == nil || *result.CallID == "" || *result.State == "" {
		return ClientCallResult{}, errors.New("Kotlin Android client call result is incomplete")
	}
	completion := ""
	if result.Completion != nil {
		completion = *result.Completion
	}
	return ClientCallResult{CallID: *result.CallID, State: *result.State, Completion: completion}, nil
}

func validCompletion(value string) bool {
	switch value {
	case "idle", "blocked", "error":
		return true
	default:
		return false
	}
}

func synchronizationResult(completion string, steps []StepObservation, window operationWindow) SynchronizationResult {
	result := SynchronizationResult{
		Completion:                completion,
		Steps:                     steps,
		ProvenanceMaintenanceWork: window.provenanceMaintenanceWork,
		ReplayedMutationCount:     window.replayedMutations,
		transportObservations:     cloneObservations(window.observations),
		before:                    window.before,
		after:                     window.after,
	}
	if window.duration > 0 {
		result.DurationNanoseconds = uint64(window.duration)
	}
	return result
}

func clientCallResultWithWindow(result ClientCallResult, window operationWindow) ClientCallResult {
	if window.duration > 0 {
		result.DurationNanoseconds = uint64(window.duration)
	}
	result.ProvenanceMaintenanceWork = window.provenanceMaintenanceWork
	result.ReplayedMutationCount = window.replayedMutations
	return result
}

func observationWithWindow(observation StepObservation, window operationWindow) StepObservation {
	if window.duration > 0 {
		observation.DurationNanoseconds = uint64(window.duration)
	}
	observation.ProvenanceMaintenanceWork = window.provenanceMaintenanceWork
	observation.ReplayedMutationCount = window.replayedMutations
	return observation
}

func (p *Platform) completeWindow(ctx context.Context, client *platformClient, checkpoint uint64, started time.Time, before Result) (operationWindow, error) {
	after, err := captureClientState(ctx, client)
	if err != nil {
		return operationWindow{}, err
	}
	observations, err := client.session.ObservationsAfter(checkpoint)
	if err != nil {
		return operationWindow{}, err
	}
	return client.windowFromResults(started, before, after, observations)
}

func (c *platformClient) windowFromResults(started time.Time, before, after Result, observations []TransportObservation) (operationWindow, error) {
	work, err := c.maintenanceWorkDelta(before, after)
	if err != nil {
		return operationWindow{}, err
	}
	return operationWindow{
		observations:              cloneObservations(observations),
		before:                    &before,
		after:                     &after,
		duration:                  time.Since(started),
		provenanceMaintenanceWork: work,
	}, nil
}

func (c *platformClient) maintenanceWorkDelta(before, after Result) (uint64, error) {
	beforeCursor, err := maintenanceCursor(before)
	if err != nil {
		return 0, err
	}
	afterCursor, err := maintenanceCursor(after)
	if err != nil {
		return 0, err
	}
	if beforeCursor < c.maintenanceCursor || afterCursor < beforeCursor {
		return 0, errors.New("Kotlin Android provenance maintenance cursor moved backward")
	}
	c.maintenanceCursor = afterCursor
	return uint64(afterCursor - beforeCursor), nil
}

func (c *platformClient) advanceMaintenanceCursor(result Result) error {
	cursor, err := maintenanceCursor(result)
	if err != nil {
		return err
	}
	if cursor < c.maintenanceCursor {
		return errors.New("Kotlin Android provenance maintenance cursor moved backward")
	}
	c.maintenanceCursor = cursor
	return nil
}

func maintenanceCursor(result Result) (int64, error) {
	if result.ProvenanceMaintenanceWorkCursor == nil || *result.ProvenanceMaintenanceWorkCursor < 0 {
		return 0, errors.New("Kotlin Android provenance maintenance cursor is unavailable")
	}
	return *result.ProvenanceMaintenanceWorkCursor, nil
}

func replayedMutationCount(observations []TransportObservation) int {
	count := 0
	for _, observation := range observations {
		if observation.OperationClass != "push" || observation.RequestFacts == nil || observation.RequestFacts.MutationCount == nil {
			continue
		}
		if *observation.RequestFacts.MutationCount > 0 {
			count += *observation.RequestFacts.MutationCount
		}
	}
	return count
}

// Capture reads strict durable facts from every requested client.
func (p *Platform) Capture(ctx context.Context, clients []Client, sources []string) ([]CaptureFacts, error) {
	if err := platformContext(ctx); err != nil {
		return nil, err
	}
	if len(sources) == 0 {
		return nil, errors.New("Kotlin Android capture has no sources")
	}
	if len(clients) == 0 {
		return nil, errors.New("Kotlin Android capture has no clients")
	}
	if err := validateCaptureSources(sources); err != nil {
		return nil, err
	}
	results := make([]captureResult, 0, len(clients))
	seen := make(map[string]struct{}, len(clients))
	for _, client := range clients {
		if _, duplicate := seen[client.Key]; duplicate {
			return nil, fmt.Errorf("Kotlin Android capture client %q is duplicated", client.Key)
		}
		seen[client.Key] = struct{}{}
		state, err := p.clientFor(client)
		if err != nil {
			return nil, err
		}
		state.mu.Lock()
		if err := state.available("capture"); err != nil {
			state.mu.Unlock()
			return nil, err
		}
		result, err := captureClientState(ctx, state)
		if err == nil {
			results = append(results, captureResult{state: state, result: result})
		}
		state.mu.Unlock()
		if err != nil {
			return nil, fmt.Errorf("capture Kotlin Android state: %w", err)
		}
	}

	observations := make([]CaptureFacts, 0, len(sources))
	for _, source := range sources {
		facts, err := captureFactsForSource(source, results)
		if err != nil {
			return nil, err
		}
		replayed := 0
		var maintenanceWork uint64
		for _, value := range results {
			replayed += replayedMutationCountFromResult(value.result)
			if value.result.ProvenanceMaintenanceWorkCursor == nil || *value.result.ProvenanceMaintenanceWorkCursor < 0 {
				return nil, errors.New("Kotlin Android capture maintenance cursor is invalid")
			}
			maintenanceWork += uint64(*value.result.ProvenanceMaintenanceWorkCursor)
		}
		observations = append(observations, CaptureFacts{
			Source:                    source,
			StateFacts:                facts,
			ProvenanceMaintenanceWork: maintenanceWork,
			ReplayedMutationCount:     replayed,
		})
	}
	return observations, nil
}

type captureResult struct {
	state  *platformClient
	result Result
}

func captureClientState(ctx context.Context, client *platformClient) (Result, error) {
	selectors, err := androidSelectors(client)
	if err != nil {
		return Result{}, err
	}
	if len(selectors) <= maximumSelectors {
		return captureClientStateBatch(ctx, client, selectors)
	}
	baseline, err := captureClientStateBatch(ctx, client, nil)
	if err != nil {
		return Result{}, err
	}
	if *baseline.ApplicationRowCount > maximumRows {
		return baseline, nil
	}
	rows, err := androidApplicationRows(baseline.ApplicationRows)
	if err != nil {
		return Result{}, err
	}
	if len(rows) == *baseline.ApplicationRowCount {
		return baseline, nil
	}
	baselineRows := append([]map[string]json.RawMessage(nil), rows...)
	for start := 0; start < len(selectors); start += maximumSelectors {
		end := min(start+maximumSelectors, len(selectors))
		captured, err := captureClientStateBatch(ctx, client, selectors[start:end])
		if err != nil {
			return Result{}, err
		}
		if !equalAndroidCaptureState(baseline, captured) {
			return Result{}, errors.New("Kotlin Android capture changed between selector batches")
		}
		extra, err := applicationRowsBeyondBaseline(baselineRows, captured.ApplicationRows)
		if err != nil {
			return Result{}, err
		}
		rows = append(rows, extra...)
	}
	if len(rows) != *baseline.ApplicationRowCount {
		return Result{}, errors.New("Kotlin Android selector batches did not cover application rows")
	}
	encoded, err := json.Marshal(rows)
	if err != nil {
		return Result{}, errors.New("encode Kotlin Android captured application rows failed")
	}
	baseline.ApplicationRows = encoded
	// The merge does not align storage classes with the added rows.
	baseline.ApplicationRowStorageClasses = nil
	return baseline, nil
}

func captureClientStateBatch(ctx context.Context, client *platformClient, selectors []RowSelector) (Result, error) {
	result, err := client.session.Execute(ctx, Request{Operation: "capture", RowSelectors: &selectors})
	if err != nil {
		return Result{}, err
	}
	if err := validateCapturedClientState(result); err != nil {
		return Result{}, err
	}
	return result, nil
}

func validateCapturedClientState(result Result) error {
	if result.Status == nil || *result.Status == "" || result.ApplicationRowCount == nil || result.MutationLedgerCount == nil || result.RetainedMutationCount == nil || result.MutationOutcomeCount == nil || result.SealedBatchCount == nil || result.RejectedMutationCount == nil || result.ScopeStateCount == nil || result.ScopeRowCount == nil || result.ProvenanceCount == nil || result.RowMetadataCount == nil || result.RebuildAttemptCount == nil || result.RebuildReceiptCount == nil || result.ProvenanceMaintenanceWorkCursor == nil || *result.ProvenanceMaintenanceWorkCursor < 0 || !validLowerHexDigest(result.DurableStateFingerprint) {
		return errors.New("Kotlin Android capture facts are incomplete")
	}
	if (*result.ApplicationRowCount <= maximumRows) != presentJSON(result.ApplicationRows) ||
		(*result.RetainedMutationCount <= maximumRecords) != presentJSON(result.RetainedMutations) ||
		(*result.RejectedMutationCount <= maximumRecords) != presentJSON(result.RejectedMutations) ||
		(*result.ScopeStateCount <= maximumRecords) != presentJSON(result.ScopeStates) ||
		(*result.ScopeRowCount <= maximumRecords) != presentJSON(result.ScopeRows) ||
		(*result.RowMetadataCount <= maximumRecords) != presentJSON(result.RowMetadata) ||
		(*result.RebuildAttemptCount <= maximumRecords) != presentJSON(result.RebuildAttempts) ||
		// Receipt details are bounded by (scope, rebuild) group. The count is in pages.
		presentJSON(result.RebuildReceipts) != presentJSON(result.RebuildReceiptProofs) ||
		(!presentJSON(result.RebuildReceiptProofs) && *result.RebuildReceiptCount <= maximumRecords) {
		return errors.New("Kotlin Android capture detail bounds are inconsistent")
	}
	if *result.ScopeRowCount <= maximumRecords {
		rows, err := androidScopeRows(result.ScopeRows)
		if err != nil {
			return err
		}
		if len(rows) != *result.ScopeRowCount {
			return errors.New("Kotlin Android scope-row count does not match detail")
		}
	}
	if *result.RejectedMutationCount <= maximumRecords {
		values, err := androidOutcomeFacts(result.RejectedMutations)
		if err != nil {
			return err
		}
		if len(values) != *result.RejectedMutationCount {
			return errors.New("Kotlin Android rejected-mutation count does not match detail")
		}
	}
	if *result.RetainedMutationCount <= maximumRecords {
		values, err := androidQueuedMutationFacts(result.RetainedMutations)
		if err != nil {
			return err
		}
		if len(values) != *result.RetainedMutationCount {
			return errors.New("Kotlin Android retained-mutation count does not match detail")
		}
	}
	if *result.ScopeStateCount <= maximumRecords {
		values, err := androidCheckpointFacts(result.ScopeStates)
		if err != nil {
			return err
		}
		if len(values) != *result.ScopeStateCount {
			return errors.New("Kotlin Android scope-state count does not match detail")
		}
	}
	if *result.RebuildAttemptCount <= maximumRecords {
		values, err := androidRebuildAttempts(result.RebuildAttempts)
		if err != nil {
			return err
		}
		if len(values) != *result.RebuildAttemptCount {
			return errors.New("Kotlin Android rebuild-attempt count does not match detail")
		}
	}
	if presentJSON(result.RebuildReceiptProofs) {
		proofs, err := androidRebuildReceiptProofs(result.RebuildReceiptProofs)
		if err != nil {
			return err
		}
		pageCount := 0
		seen := make(map[string]struct{}, len(proofs))
		for _, proof := range proofs {
			if proof.PageCount > *result.RebuildReceiptCount-pageCount {
				return errors.New("Kotlin Android rebuild receipt proof is invalid")
			}
			if _, duplicate := seen[proof.RebuildIDFingerprint]; duplicate {
				return errors.New("Kotlin Android rebuild receipt proof is duplicated")
			}
			seen[proof.RebuildIDFingerprint] = struct{}{}
			pageCount += proof.PageCount
		}
		if pageCount != *result.RebuildReceiptCount {
			return errors.New("Kotlin Android rebuild receipt count does not match proof detail")
		}
	}
	return nil
}

func androidApplicationRows(raw json.RawMessage) ([]map[string]json.RawMessage, error) {
	var rows []map[string]json.RawMessage
	if err := decodeFactArray(raw, &rows, maximumRows); err != nil {
		return nil, errors.New("Kotlin Android application-row inspection is invalid")
	}
	return rows, nil
}

func equalAndroidCaptureState(left, right Result) bool {
	left.ApplicationRows, left.ApplicationRowStorageClasses = nil, nil
	right.ApplicationRows, right.ApplicationRowStorageClasses = nil, nil
	return reflect.DeepEqual(left, right)
}

func applicationRowsBeyondBaseline(baseline []map[string]json.RawMessage, raw json.RawMessage) ([]map[string]json.RawMessage, error) {
	captured, err := androidApplicationRows(raw)
	if err != nil {
		return nil, err
	}
	remaining := make(map[string]int, len(baseline))
	for _, row := range baseline {
		key, err := applicationRowKey(row)
		if err != nil {
			return nil, err
		}
		remaining[key]++
	}
	extra := make([]map[string]json.RawMessage, 0, len(captured))
	for _, row := range captured {
		key, err := applicationRowKey(row)
		if err != nil {
			return nil, err
		}
		if remaining[key] > 0 {
			remaining[key]--
			continue
		}
		extra = append(extra, row)
	}
	for _, count := range remaining {
		if count != 0 {
			return nil, errors.New("Kotlin Android selector batch omitted a baseline application row")
		}
	}
	return extra, nil
}

func applicationRowKey(row map[string]json.RawMessage) (string, error) {
	encoded, err := json.Marshal(row)
	if err != nil {
		return "", errors.New("encode Kotlin Android application row identity failed")
	}
	return string(encoded), nil
}

func presentJSON(raw json.RawMessage) bool {
	return !absentJSON(raw) && !bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func androidCount(value *int) uint64 {
	return uint64(*value)
}

func androidSelectors(client *platformClient) ([]RowSelector, error) {
	values := make([]RowSelector, 0, len(client.selectors))
	for _, value := range client.selectors {
		values = append(values, value)
	}
	sort.Slice(values, func(left, right int) bool { return selectorKey(values[left]) < selectorKey(values[right]) })
	return values, nil
}

func selectorKey(value RowSelector) string {
	encoded, _ := json.Marshal(value.PrimaryKey)
	return value.TableName + "\x00" + value.PrimaryKeyField + "\x00" + string(encoded)
}

func captureFactsForSource(source string, values []captureResult) (scenarios.StateFacts, error) {
	var facts scenarios.StateFacts
	for _, value := range values {
		clientFacts, err := androidClientFactsForSource(source, value.state, value.result)
		if err != nil {
			return scenarios.StateFacts{}, err
		}
		if clientFacts != nil {
			facts.Clients = append(facts.Clients, *clientFacts)
		}
	}
	return facts, nil
}

func androidClientFactsForSource(source string, client *platformClient, result Result) (*scenarios.ClientDurabilityFact, error) {
	facts := scenarios.ClientDurabilityFact{UserID: client.client.UserID, ClientID: client.client.ClientID}
	if schema, err := androidSchemaFact(result.Schema); err != nil {
		return nil, err
	} else if schema != nil {
		facts.CurrentSchema = schema
	}
	switch source {
	case "application-rows":
		count := androidCount(result.ApplicationRowCount)
		facts.RowCount = &count
	case "pending-mutations":
		var queue []scenarios.QueuedMutationFact
		if presentJSON(result.RetainedMutations) {
			var err error
			queue, err = androidQueuedMutationFacts(result.RetainedMutations)
			if err != nil {
				return nil, err
			}
		}
		count := androidCount(result.MutationLedgerCount)
		facts.QueueCount = &count
		facts.Queue = queue
		sealedBatchCount := androidCount(result.SealedBatchCount)
		facts.SealedBatchCount = &sealedBatchCount
	case "rejected-mutations":
		var outcomes []scenarios.MutationOutcomeFact
		if presentJSON(result.RejectedMutations) {
			var err error
			outcomes, err = androidOutcomeFacts(result.RejectedMutations)
			if err != nil {
				return nil, err
			}
		}
		count := androidCount(result.MutationOutcomeCount)
		facts.OutcomeCount = &count
		facts.Outcomes = outcomes
	case "scope-state", "checkpoints":
		var checkpoints []scenarios.CheckpointFact
		if presentJSON(result.Checkpoints) {
			var err error
			checkpoints, err = androidCheckpointFacts(result.Checkpoints)
			if err != nil {
				return nil, err
			}
		}
		count := androidCount(result.ScopeStateCount)
		facts.CheckpointCount = &count
		facts.Checkpoints = checkpoints
	case "provenance":
		var provenance []scenarios.ProvenanceFact
		if presentJSON(result.Provenance) {
			var err error
			provenance, err = androidProvenanceFacts(result.Provenance)
			if err != nil {
				return nil, err
			}
		}
		count := androidCount(result.ProvenanceCount)
		facts.ProvenanceCount = &count
		facts.Provenance = provenance
	case "rebuild-state":
		count, err := androidRebuildAttemptFactCount(result)
		if err != nil {
			return nil, err
		}
		facts.RebuildAttemptCount = &count
	case "sync-status", "sync-events", "request-trace", "process-trace":
		return nil, nil
	default:
		return nil, fmt.Errorf("Kotlin Android capture source %q is unsupported", source)
	}
	return &facts, nil
}

func validateCaptureSources(sources []string) error {
	seen := make(map[string]struct{}, len(sources))
	for _, source := range sources {
		if _, duplicate := seen[source]; duplicate {
			return fmt.Errorf("Kotlin Android capture source %q is duplicated", source)
		}
		seen[source] = struct{}{}
		switch source {
		case "application-rows", "pending-mutations", "rejected-mutations", "sync-status", "sync-events", "scope-state", "checkpoints", "provenance", "rebuild-state", "request-trace", "process-trace":
		default:
			return fmt.Errorf("Kotlin Android capture source %q is unsupported", source)
		}
	}
	return nil
}

func androidSchemaFact(raw json.RawMessage) (*scenarios.SchemaFact, error) {
	if absentJSON(raw) || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	var value struct {
		Version int64  `json:"version"`
		Hash    string `json:"hash"`
	}
	if err := decodeStrictFact(raw, &value); err != nil || value.Version <= 0 || !validLowerHexDigest(value.Hash) {
		return nil, errors.New("Kotlin Android schema inspection is invalid")
	}
	version := uint64(value.Version)
	return &scenarios.SchemaFact{Version: version, Hash: value.Hash}, nil
}

type scopeStateRecord struct {
	ScopeID       string  `json:"scope_id"`
	Cursor        *string `json:"cursor"`
	Checksum      *string `json:"checksum"`
	Generation    int64   `json:"generation"`
	LocalChecksum string  `json:"local_checksum"`
}

func androidCursorScopeStates(raw json.RawMessage) ([]scopeStateRecord, error) {
	var values []scopeStateRecord
	if err := decodeFactArray(raw, &values, 512); err != nil {
		return nil, errors.New("Kotlin Android scope-state cursor inspection is invalid")
	}
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value.ScopeID == "" || value.Generation < 0 || value.Cursor != nil && *value.Cursor == "" {
			return nil, errors.New("Kotlin Android scope-state cursor inspection is invalid")
		}
		if _, duplicate := seen[value.ScopeID]; duplicate {
			return nil, errors.New("Kotlin Android scope-state cursor inspection is duplicated")
		}
		seen[value.ScopeID] = struct{}{}
	}
	return values, nil
}

type scopeRowRecord struct {
	ScopeID    string `json:"scope_id"`
	TableName  string `json:"table_name"`
	RecordID   string `json:"record_id"`
	Checksum   string `json:"checksum"`
	Generation int64  `json:"generation"`
}

type retainedMutation struct {
	MutationID            string          `json:"mutation_id"`
	LocalOrder            int64           `json:"local_order"`
	TableID               string          `json:"table_id"`
	TableName             string          `json:"table_name"`
	RecordID              string          `json:"record_id"`
	PrimaryKeyFieldID     string          `json:"primary_key_field_id"`
	PrimaryKeyLogicalType string          `json:"primary_key_logical_type"`
	Operation             string          `json:"operation"`
	AuthoredSchema        schemaRef       `json:"authored_schema"`
	BaseVersion           *string         `json:"base_version"`
	ClientVersion         string          `json:"client_version"`
	Status                string          `json:"status"`
	SourceKind            string          `json:"source_kind"`
	DependsOnMutationID   *string         `json:"depends_on_mutation_id"`
	NormalizedMutationID  *string         `json:"normalized_mutation_id"`
	SealedBatchID         *string         `json:"sealed_batch_id"`
	SealedOrdinal         *int64          `json:"sealed_ordinal"`
	AuthoredFields        []retainedField `json:"authored_fields"`
}

type retainedField struct {
	FieldID     string          `json:"field_id"`
	LogicalType string          `json:"logical_type"`
	Value       json.RawMessage `json:"value"`
}

type schemaRef struct {
	Version int64  `json:"version"`
	Hash    string `json:"hash"`
}

type rejectedMutation struct {
	MutationID    string          `json:"mutation_id"`
	TableName     string          `json:"table_name"`
	RecordID      string          `json:"record_id"`
	Status        string          `json:"status"`
	Code          string          `json:"code"`
	Message       json.RawMessage `json:"message"`
	ServerRow     json.RawMessage `json:"server_row"`
	ServerVersion json.RawMessage `json:"server_version"`
	Mutation      json.RawMessage `json:"mutation"`
	Rejection     json.RawMessage `json:"rejection"`
	CreatedAt     string          `json:"created_at"`
	UpdatedAt     string          `json:"updated_at"`
}

type provenanceRecord struct {
	TableName     string   `json:"table_name"`
	RecordID      string   `json:"record_id"`
	ScopeIDs      []string `json:"scope_ids"`
	ServerVersion *string  `json:"server_version"`
}

type rebuildAttemptRecord struct {
	ScopeID          string  `json:"scope_id"`
	RebuildID        string  `json:"rebuild_id"`
	ClientGeneration int64   `json:"client_generation"`
	SchemaVersion    int64   `json:"schema_version"`
	SchemaHash       string  `json:"schema_hash"`
	Generation       int64   `json:"generation"`
	Cursor           *string `json:"cursor"`
	PageLimit        int     `json:"page_limit"`
}

func androidScopeRows(raw json.RawMessage) ([]scopeRowRecord, error) {
	var values []scopeRowRecord
	if err := decodeFactArray(raw, &values, 512); err != nil {
		return nil, errors.New("Kotlin Android scope row inspection is invalid")
	}
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value.ScopeID == "" || value.TableName == "" || value.RecordID == "" || value.Checksum == "" || value.Generation < 0 {
			return nil, errors.New("Kotlin Android scope row inspection is invalid")
		}
		key := value.ScopeID + "\x00" + value.TableName + "\x00" + value.RecordID
		if _, duplicate := seen[key]; duplicate {
			return nil, errors.New("Kotlin Android scope row inspection is duplicated")
		}
		seen[key] = struct{}{}
	}
	return values, nil
}

func androidCheckpointFacts(raw json.RawMessage) ([]scenarios.CheckpointFact, error) {
	var values []scopeStateRecord
	if err := decodeFactArray(raw, &values, 512); err != nil {
		return nil, errors.New("Kotlin Android checkpoint inspection is invalid")
	}
	result := make([]scenarios.CheckpointFact, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value.ScopeID == "" || value.Generation < 0 {
			return nil, errors.New("Kotlin Android checkpoint inspection is invalid")
		}
		if _, duplicate := seen[value.ScopeID]; duplicate {
			return nil, errors.New("Kotlin Android checkpoint inspection is duplicated")
		}
		seen[value.ScopeID] = struct{}{}
		checksum, err := androidChecksumDigest(value.Checksum)
		if err != nil {
			return nil, err
		}
		var localChecksum *string
		if value.LocalChecksum != "" {
			localChecksum, err = androidChecksumDigest(&value.LocalChecksum)
			if err != nil {
				return nil, err
			}
		}
		result = append(result, scenarios.CheckpointFact{
			ScopeID:     value.ScopeID,
			HasCursor:   value.Cursor != nil,
			HasChecksum: checksum != nil,
			Checksum:    checksum,
			Verified:    checksum != nil && localChecksum != nil && *checksum == *localChecksum,
		})
	}
	sort.Slice(result, func(left, right int) bool { return result[left].ScopeID < result[right].ScopeID })
	return result, nil
}

func androidChecksumDigest(value *string) (*string, error) {
	if value == nil {
		return nil, nil
	}
	var object struct {
		Algorithm string `json:"algorithm"`
		Version   int    `json:"version"`
		Encoding  string `json:"encoding"`
		Digest    string `json:"digest"`
	}
	if err := decodeStrictFact([]byte(*value), &object); err != nil || object.Algorithm != "sha256" || object.Version != 1 || object.Encoding != "hex" || !validLowerHexDigest(object.Digest) {
		return nil, errors.New("Kotlin Android checksum inspection is invalid")
	}
	digest := object.Digest
	return &digest, nil
}

func androidQueuedMutationFacts(raw json.RawMessage) ([]scenarios.QueuedMutationFact, error) {
	var values []retainedMutation
	if err := decodeFactArray(raw, &values, 512); err != nil {
		return nil, errors.New("Kotlin Android queued mutation inspection is invalid")
	}
	result := make([]scenarios.QueuedMutationFact, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value.MutationID == "" || value.LocalOrder < 0 || value.TableID == "" || value.RecordID == "" || value.AuthoredSchema.Version <= 0 || !validLowerHexDigest(value.AuthoredSchema.Hash) {
			return nil, errors.New("Kotlin Android queued mutation inspection is invalid")
		}
		if _, duplicate := seen[value.MutationID]; duplicate {
			return nil, errors.New("Kotlin Android queued mutation inspection is duplicated")
		}
		seen[value.MutationID] = struct{}{}
		identity, err := androidRecordIDWireJSON(value.RecordID, value.PrimaryKeyLogicalType)
		if err != nil {
			return nil, err
		}
		columns := make([]scenarios.FieldFact, 0, len(value.AuthoredFields))
		for _, field := range value.AuthoredFields {
			if field.FieldID == "" || field.LogicalType == "" || !strictJSONValue(field.Value) {
				return nil, errors.New("Kotlin Android queued mutation field is invalid")
			}
			columns = append(columns, scenarios.FieldFact{FieldID: field.FieldID, Type: field.LogicalType, WireJSON: string(field.Value)})
		}
		sort.Slice(columns, func(left, right int) bool { return columns[left].FieldID < columns[right].FieldID })
		result = append(result, scenarios.QueuedMutationFact{
			MutationID:        value.MutationID,
			TableID:           value.TableID,
			CanonicalWireJSON: identity,
			AuthoredSchema:    scenarios.SchemaFact{Version: uint64(value.AuthoredSchema.Version), Hash: value.AuthoredSchema.Hash},
			Operation:         value.Operation,
			BaseVersion:       clonePointer(value.BaseVersion),
			ClientVersion:     value.ClientVersion,
			AuthoredColumns:   columns,
			LocalOrder:        uint64(value.LocalOrder),
			Status:            value.Status,
		})
	}
	sort.Slice(result, func(left, right int) bool {
		if result[left].LocalOrder != result[right].LocalOrder {
			return result[left].LocalOrder < result[right].LocalOrder
		}
		return result[left].MutationID < result[right].MutationID
	})
	return result, nil
}

func androidOutcomeFacts(raw json.RawMessage) ([]scenarios.MutationOutcomeFact, error) {
	var values []rejectedMutation
	if err := decodeFactArray(raw, &values, 512); err != nil {
		return nil, errors.New("Kotlin Android rejected mutation inspection is invalid")
	}
	result := make([]scenarios.MutationOutcomeFact, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value.MutationID == "" || value.Status == "" || value.Code == "" {
			return nil, errors.New("Kotlin Android rejected mutation inspection is invalid")
		}
		if _, duplicate := seen[value.MutationID]; duplicate {
			return nil, errors.New("Kotlin Android rejected mutation inspection is duplicated")
		}
		seen[value.MutationID] = struct{}{}
		result = append(result, scenarios.MutationOutcomeFact{MutationID: value.MutationID, State: value.Status, Reason: value.Code})
	}
	sort.Slice(result, func(left, right int) bool { return result[left].MutationID < result[right].MutationID })
	return result, nil
}

func androidProvenanceFacts(raw json.RawMessage) ([]scenarios.ProvenanceFact, error) {
	var values []provenanceRecord
	if err := decodeFactArray(raw, &values, 512); err != nil {
		return nil, errors.New("Kotlin Android provenance inspection is invalid")
	}
	result := make([]scenarios.ProvenanceFact, 0, len(values))
	seenRecords := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value.TableName == "" || value.RecordID == "" || value.ServerVersion == nil || *value.ServerVersion == "" || len(value.ScopeIDs) == 0 || len(value.ScopeIDs) > 128 {
			return nil, errors.New("Kotlin Android provenance inspection is invalid")
		}
		key := value.TableName + "\x00" + value.RecordID
		if _, duplicate := seenRecords[key]; duplicate {
			return nil, errors.New("Kotlin Android provenance inspection is duplicated")
		}
		seenRecords[key] = struct{}{}
		scopes := append([]string(nil), value.ScopeIDs...)
		seenScopes := make(map[string]struct{}, len(scopes))
		for _, scope := range scopes {
			if scope == "" {
				return nil, errors.New("Kotlin Android provenance scope is invalid")
			}
			if _, duplicate := seenScopes[scope]; duplicate {
				return nil, errors.New("Kotlin Android provenance scope is duplicated")
			}
			seenScopes[scope] = struct{}{}
		}
		canonical, err := json.Marshal(value.RecordID)
		if err != nil {
			return nil, errors.New("encode Kotlin Android provenance identity failed")
		}
		sort.Strings(scopes)
		result = append(result, scenarios.ProvenanceFact{
			TableID:           value.TableName,
			CanonicalWireJSON: string(canonical),
			Scopes:            scopes,
			Version:           *value.ServerVersion,
		})
	}
	sort.Slice(result, func(left, right int) bool {
		return result[left].TableID+"\x00"+result[left].CanonicalWireJSON < result[right].TableID+"\x00"+result[right].CanonicalWireJSON
	})
	return result, nil
}

func androidRebuildAttempts(raw json.RawMessage) ([]rebuildAttemptRecord, error) {
	var values []rebuildAttemptRecord
	if err := decodeFactArray(raw, &values, 512); err != nil {
		return nil, errors.New("Kotlin Android rebuild inspection is invalid")
	}
	for _, value := range values {
		if value.ScopeID == "" || value.RebuildID == "" || value.ClientGeneration < 0 || value.SchemaVersion <= 0 || !validLowerHexDigest(value.SchemaHash) || value.Generation < 0 || value.PageLimit < 1 || value.PageLimit > 1000 {
			return nil, errors.New("Kotlin Android rebuild inspection is invalid")
		}
	}
	return values, nil
}

func androidRebuildReceiptProofs(raw json.RawMessage) ([]rebuildReceiptProofRecord, error) {
	var values []rebuildReceiptProofRecord
	if err := decodeFactArray(raw, &values, maximumRecords); err != nil {
		return nil, errors.New("Kotlin Android rebuild receipt proof inspection is invalid")
	}
	for _, value := range values {
		if !validLowerHexDigest(value.RebuildIDFingerprint) || value.PageCount <= 0 || value.ReturnedRecordCount < 0 {
			return nil, errors.New("Kotlin Android rebuild receipt proof inspection is invalid")
		}
	}
	return values, nil
}

func androidRebuildAttemptFactCount(result Result) (uint64, error) {
	attempts, err := androidRebuildAttempts(result.RebuildAttempts)
	if err != nil {
		return 0, err
	}
	proofs, err := androidRebuildReceiptProofs(result.RebuildReceiptProofs)
	if err != nil {
		return 0, err
	}
	identities := make(map[string]struct{}, len(attempts)+len(proofs))
	for _, attempt := range attempts {
		identities[cursorFingerprint(attempt.RebuildID)] = struct{}{}
	}
	for _, proof := range proofs {
		identities[proof.RebuildIDFingerprint] = struct{}{}
	}
	return uint64(len(identities)), nil
}

func androidRecordIDWireJSON(recordID, logicalType string) (string, error) {
	switch logicalType {
	case "string", "decimal", "datetime", "date", "time", "json":
		value, err := json.Marshal(recordID)
		if err != nil {
			return "", errors.New("encode Kotlin Android record identity failed")
		}
		return string(value), nil
	case "int", "int64":
		parsed, err := strconv.ParseInt(recordID, 10, 64)
		if err != nil || strconv.FormatInt(parsed, 10) != recordID {
			return "", errors.New("Kotlin Android integer record identity is invalid")
		}
		return recordID, nil
	default:
		return "", errors.New("Kotlin Android primary-key type has no conformance identity mapping")
	}
}

func replayedMutationCountFromResult(result Result) int {
	if result.TransportObservations == nil {
		return 0
	}
	return replayedMutationCount(result.TransportObservations.Observations)
}

func decodeFactArray(raw json.RawMessage, target any, maximum int) error {
	if absentJSON(raw) || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return errors.New("fact array is absent")
	}
	if !strictJSONValue(raw) || bytes.TrimSpace(raw)[0] != '[' {
		return errors.New("fact array is invalid")
	}
	if err := decodeStrictFact(raw, target); err != nil {
		return err
	}
	value := reflectSliceLength(target)
	if value > maximum {
		return errors.New("fact array is out of bounds")
	}
	return nil
}

func reflectSliceLength(target any) int {
	value := reflect.ValueOf(target)
	if value.IsValid() && value.Kind() == reflect.Pointer && !value.IsNil() {
		value = value.Elem()
		if value.Kind() == reflect.Slice {
			return value.Len()
		}
	}
	return 0
}

func decodeStrictFact(raw []byte, target any) error {
	if !strictJSONValue(raw) {
		return errors.New("strict fact JSON is invalid")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("strict fact JSON has trailing data")
	}
	return nil
}

func strictJSONValue(raw []byte) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false
	}
	wrapped := make([]byte, 0, len(trimmed)+10)
	wrapped = append(wrapped, `{"value":`...)
	wrapped = append(wrapped, trimmed...)
	wrapped = append(wrapped, '}')
	return jsonstrict.ValidateValue(wrapped) == nil
}

func absentJSON(raw json.RawMessage) bool { return len(bytes.TrimSpace(raw)) == 0 }

func operationIdentityMatches(operation scenarios.Operation, client Client) error {
	var payload map[string]json.RawMessage
	if err := jsonstrict.Decode(operation.Payload, &payload); err != nil {
		return errors.New("Kotlin Android operation identity is invalid")
	}
	userField, clientField := "user_id", "client_id"
	if operation.ContractOperation == "local" || operation.ContractOperation == "process" {
		userField = "authenticated_user_id"
	}
	if operation.ContractOperation == "process" && operation.Name == "restart-client" {
		userField = "user_id"
	}
	if operation.ContractOperation == "push" {
		var authenticatedUser string
		if err := json.Unmarshal(payload["authenticated_user_id"], &authenticatedUser); err != nil || authenticatedUser != client.UserID {
			return errors.New("Kotlin Android operation identity does not match client")
		}
		var request map[string]json.RawMessage
		if err := jsonstrict.Decode(payload["request"], &request); err != nil {
			return errors.New("Kotlin Android push identity is invalid")
		}
		payload = request
		userField = ""
	}
	var userID, clientID string
	if userField != "" {
		if err := json.Unmarshal(payload[userField], &userID); err != nil || userID != client.UserID {
			return errors.New("Kotlin Android operation identity does not match client")
		}
	}
	if err := json.Unmarshal(payload[clientField], &clientID); err != nil || clientID != client.ClientID {
		return errors.New("Kotlin Android operation identity does not match client")
	}
	return nil
}

func requestDispatch(operation scenarios.Operation) (string, bool, string, error) {
	switch scenarios.OperationKey(operation) {
	case "connect/send":
		return "connect", false, "", nil
	case "pull/request-page":
		return "pull", false, "", nil
	case "rebuild/request-page":
		return "rebuild", false, "", nil
	case "push/submit":
		var payload struct {
			Request struct {
				BatchID string `json:"batch_id"`
			} `json:"request"`
			Delivery string `json:"delivery"`
		}
		if err := jsonstrict.Decode(operation.Payload, &payload); err != nil || payload.Request.BatchID == "" {
			return "", false, "", errors.New("decode Kotlin Android push request failed")
		}
		switch payload.Delivery {
		case "apply", "transport_failure":
			return "push", false, payload.Request.BatchID, nil
		case "drop_after_server":
			return "push", true, payload.Request.BatchID, nil
		default:
			return "", false, "", errors.New("Kotlin Android push delivery is unsupported")
		}
	default:
		return "", false, "", fmt.Errorf("Kotlin Android request operation %s is unsupported", scenarios.OperationKey(operation))
	}
}

func requestOperationClass(operation scenarios.Operation) (string, bool) {
	operationClass, _, _, err := requestDispatch(operation)
	return operationClass, err == nil
}

func validateRequestOperations(client Client, operations []scenarios.Operation) (string, error) {
	if len(operations) == 0 {
		return "", errors.New("Kotlin Android synchronization has no covered requests")
	}
	var dropBatchID string
	for _, operation := range operations {
		if err := scenarios.ValidateOperation(operation); err != nil {
			return "", fmt.Errorf("Kotlin Android request operation is invalid: %w", err)
		}
		if err := operationIdentityMatches(operation, client); err != nil {
			return "", err
		}
		_, drop, batchID, err := requestDispatch(operation)
		if err != nil {
			return "", err
		}
		if drop {
			if dropBatchID != "" {
				return "", errors.New("Kotlin Android synchronization has multiple response-loss requests")
			}
			dropBatchID = batchID
		}
	}
	return dropBatchID, nil
}

func responseLossBatch(operation scenarios.Operation, client Client) (string, error) {
	var payload struct {
		AuthenticatedUserID string `json:"authenticated_user_id"`
		ClientID            string `json:"client_id"`
		BatchID             string `json:"batch_id"`
	}
	if err := jsonstrict.Decode(operation.Payload, &payload); err != nil || payload.AuthenticatedUserID != client.UserID || payload.ClientID != client.ClientID || payload.BatchID == "" {
		return "", errors.New("Kotlin Android response-loss identity is invalid")
	}
	return payload.BatchID, nil
}

func dispatchOperation(operation scenarios.Operation) string {
	switch {
	case scenarios.OperationKey(operation) == "local/write":
		return "apply"
	case func() bool { _, ok := requestOperationClass(operation); return ok }():
		return "request"
	case operation.ContractOperation == "process":
		return "process"
	default:
		return ""
	}
}

func validateClient(client Client) error {
	if client.Key == "" || client.UserID == "" || client.ClientID == "" || client.DatabaseKey == "" || len(client.DatabaseKey) > 128 || strings.ContainsAny(client.DatabaseKey, "/\\\x00\r\n") {
		return errors.New("Kotlin Android client identity is invalid")
	}
	return nil
}

func (p *Platform) clientFor(client Client) (*platformClient, error) {
	if err := validateClient(client); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errors.New("Kotlin Android platform is closed")
	}
	state, found := p.clients[client.Key]
	if !found || state.client.UserID != client.UserID || state.client.ClientID != client.ClientID || state.client.DatabaseKey != client.DatabaseKey {
		return nil, errors.New("Kotlin Android client is unavailable")
	}
	return state, nil
}

func (c *platformClient) available(operation string) error {
	if c.terminated || c.session == nil || c.pendingLoss != nil || c.activeCall != nil && (operation != "apply" || !c.activeCall.paused) {
		return fmt.Errorf("Kotlin Android client is unavailable for %s", operation)
	}
	return nil
}

func selectorFromValues(table, field string, primary TypedValue) RowSelector {
	return RowSelector{TableName: table, PrimaryKeyField: field, PrimaryKey: primary}
}

func selectorKeyForValues(table, field string, primary TypedValue) string {
	return selectorKey(selectorFromValues(table, field, primary))
}

func selectorKeyFromRaw(table, field string, raw json.RawMessage) string {
	return table + "\x00" + field + "\x00" + string(raw)
}

func decodeLocalWrite(operation scenarios.Operation, client Client) (LocalAction, RowSelector, error) {
	var payload map[string]json.RawMessage
	if err := jsonstrict.Decode(operation.Payload, &payload); err != nil {
		return LocalAction{}, RowSelector{}, errors.New("decode Kotlin Android local write failed")
	}
	var userID, clientID, table, name string
	if json.Unmarshal(payload["authenticated_user_id"], &userID) != nil || json.Unmarshal(payload["client_id"], &clientID) != nil || userID != client.UserID || clientID != client.ClientID {
		return LocalAction{}, RowSelector{}, errors.New("Kotlin Android local write identity does not match client")
	}
	if json.Unmarshal(payload["table_id"], &table) != nil || table == "" || json.Unmarshal(payload["operation"], &name) != nil {
		return LocalAction{}, RowSelector{}, errors.New("Kotlin Android local write fields are invalid")
	}
	primaryField, primaryRaw, err := decodePrimaryKey(payload["pk"])
	if err != nil {
		return LocalAction{}, RowSelector{}, err
	}
	primary, err := typedValue(primaryRaw, false)
	if err != nil {
		return LocalAction{}, RowSelector{}, err
	}
	fields, authoredColumns, err := decodeColumns(payload["columns"])
	if err != nil {
		return LocalAction{}, RowSelector{}, err
	}
	action := LocalAction{Operation: name, TableName: table, PrimaryKeyField: primaryField, PrimaryKey: primary, Fields: fields, AuthoredColumns: authoredColumns}
	if !validLocalAction(action) {
		return LocalAction{}, RowSelector{}, errors.New("Kotlin Android local write operation is invalid")
	}
	return action, selectorFromValues(table, primaryField, primary), nil
}

func decodePrimaryKey(raw json.RawMessage) (string, json.RawMessage, error) {
	var object map[string]json.RawMessage
	if err := jsonstrict.Decode(raw, &object); err != nil || len(object) == 0 {
		return "", nil, errors.New("Kotlin Android local write primary key is invalid")
	}
	if len(object) == 2 {
		fieldRaw, hasField := object["field_id"]
		value, hasValue := object["value"]
		var field string
		if hasField && hasValue && json.Unmarshal(fieldRaw, &field) == nil && validAndroidName(field) == nil && strictJSONValue(value) {
			return field, append(json.RawMessage(nil), value...), nil
		}
	}
	if len(object) != 1 {
		return "", nil, errors.New("Kotlin Android local write primary key shape is unsupported")
	}
	for field, value := range object {
		if validAndroidName(field) != nil || !strictJSONValue(value) {
			return "", nil, errors.New("Kotlin Android local write primary key is invalid")
		}
		return field, append(json.RawMessage(nil), value...), nil
	}
	return "", nil, errors.New("Kotlin Android local write primary key is invalid")
}

func decodeColumns(raw json.RawMessage) (map[string]TypedValue, []string, error) {
	if absentJSON(raw) || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return map[string]TypedValue{}, []string{}, nil
	}
	trimmed := bytes.TrimSpace(raw)
	if trimmed[0] == '{' {
		var object map[string]json.RawMessage
		if err := jsonstrict.Decode(raw, &object); err != nil {
			return nil, nil, errors.New("Kotlin Android local write columns are invalid")
		}
		result := make(map[string]TypedValue, len(object))
		authored := make([]string, 0, len(object))
		for field, value := range object {
			if validAndroidName(field) != nil {
				return nil, nil, errors.New("Kotlin Android local write column name is invalid")
			}
			decoded, err := typedValue(value, true)
			if err != nil {
				return nil, nil, err
			}
			result[field] = decoded
			authored = append(authored, field)
		}
		sort.Strings(authored)
		return result, authored, nil
	}
	var values []json.RawMessage
	if err := decodeStrictFact(raw, &values); err != nil {
		return nil, nil, errors.New("Kotlin Android local write columns are invalid")
	}
	result := make(map[string]TypedValue, len(values))
	authored := make([]string, 0, len(values))
	for _, value := range values {
		var object map[string]json.RawMessage
		if err := jsonstrict.Decode(value, &object); err != nil || len(object) < 2 || len(object) > 3 {
			return nil, nil, errors.New("Kotlin Android local write column shape is invalid")
		}
		fieldRaw, hasField := object["field_id"]
		fieldValue, hasValue := object["value"]
		var field string
		if !hasField || !hasValue || json.Unmarshal(fieldRaw, &field) != nil || validAndroidName(field) != nil {
			return nil, nil, errors.New("Kotlin Android local write column is invalid")
		}
		// The controller marks an injected runtime support value, so it stays
		// out of the authored capture context while the statement writes it.
		support := false
		if supportRaw, hasSupport := object["support"]; hasSupport {
			if json.Unmarshal(supportRaw, &support) != nil || !support {
				return nil, nil, errors.New("Kotlin Android local write support marker is invalid")
			}
		} else if len(object) != 2 {
			return nil, nil, errors.New("Kotlin Android local write column shape is invalid")
		}
		if _, duplicate := result[field]; duplicate {
			return nil, nil, errors.New("Kotlin Android local write column is duplicated")
		}
		decoded, err := typedValue(fieldValue, true)
		if err != nil {
			return nil, nil, err
		}
		result[field] = decoded
		if !support {
			authored = append(authored, field)
		}
	}
	sort.Strings(authored)
	return result, authored, nil
}

func typedValue(raw json.RawMessage, allowNull bool) (TypedValue, error) {
	if !strictJSONValue(raw) {
		return TypedValue{}, errors.New("Kotlin Android typed value is invalid")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return TypedValue{}, errors.New("Kotlin Android typed value is invalid")
	}
	if object, ok := value.(map[string]any); ok {
		if len(object) != 2 {
			return TypedValue{}, errors.New("Kotlin Android typed object is invalid")
		}
		kind, ok := object["type"].(string)
		if !ok {
			return TypedValue{}, errors.New("Kotlin Android typed object type is invalid")
		}
		fieldValue, found := object["value"]
		if !found {
			return TypedValue{}, errors.New("Kotlin Android typed object value is missing")
		}
		decoded := TypedValue{Type: kind, Value: fieldValue}
		if !validTypedValue(decoded, allowNull) {
			return TypedValue{}, errors.New("Kotlin Android typed value is invalid")
		}
		return decoded, nil
	}
	var decoded TypedValue
	switch value := value.(type) {
	case nil:
		if !allowNull {
			return TypedValue{}, errors.New("Kotlin Android primary key is null")
		}
		decoded = TypedValue{Type: "null", Value: nil}
	case string:
		decoded = TypedValue{Type: "string", Value: value}
	case bool:
		decoded = TypedValue{Type: "boolean", Value: value}
	case json.Number:
		if strings.ContainsAny(string(value), ".eE") {
			parsed, err := strconv.ParseFloat(string(value), 64)
			if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
				return TypedValue{}, errors.New("Kotlin Android double value is invalid")
			}
			decoded = TypedValue{Type: "double", Value: parsed}
			break
		}
		parsed, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return TypedValue{}, errors.New("Kotlin Android integer value is invalid")
		}
		decoded = TypedValue{Type: "integer", Value: parsed}
	default:
		return TypedValue{}, errors.New("Kotlin Android typed value is unsupported")
	}
	if !validTypedValue(decoded, allowNull) {
		return TypedValue{}, errors.New("Kotlin Android typed value is invalid")
	}
	return decoded, nil
}

func validAndroidName(value string) error {
	if !validName(value) {
		return errors.New("name is invalid")
	}
	return nil
}

func platformContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("Kotlin Android platform context is required")
	}
	return ctx.Err()
}

func (p *Platform) Close(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("Kotlin Android platform close context is required")
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	proxy := p.responseProxy
	p.responseProxy = nil
	host := p.host
	p.host = nil
	clients := make([]*platformClient, 0, len(p.clients))
	for _, client := range p.clients {
		clients = append(clients, client)
	}
	p.mu.Unlock()

	var failures []error
	for _, client := range clients {
		client.mu.Lock()
		session := client.session
		client.session = nil
		client.terminated = true
		client.mu.Unlock()
		_ = session
	}
	if host != nil {
		if err := host.Close(ctx); err != nil {
			failures = append(failures, err)
		}
	}
	if proxy != nil {
		proxy.Close()
	}
	return errors.Join(failures...)
}
