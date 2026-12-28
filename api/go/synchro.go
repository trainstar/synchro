// Package synchroapi provides a standalone HTTP adapter for the synchro PostgreSQL
// extension. It is a thin passthrough layer: parse HTTP request, call
// SELECT synchro.synchro_*() via database/sql, forward the JSONB response.
//
// This package has zero dependency on the synchro engine module. Users bring
// their own *sql.DB (pgx/v5 stdlib recommended) and auth integration.
//
// Usage:
//
//	handler := synchroapi.Routes(synchroapi.Config{
//	    DB:               db,
//	    JWTSecret:        []byte("my-secret"),
//	    MinClientVersion: "1.0.0",
//	})
//
// Or, when the main API router already authenticated the request:
//
//	handler := synchroapi.Routes(synchroapi.Config{
//	    DB:             db,
//	    UserIDResolver: synchroapi.RequestContextUserIDResolver,
//	})
//	http.ListenAndServe(":8080", handler)
package synchroapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

// Negotiate the optional function once per handler. Only trust an executable
// bytea function installed by the extension in its fixed schema.
const rebuildWireProbe = `SELECT EXISTS (
    SELECT FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_proc'::regclass
        AND d.objid = p.oid AND d.deptype = 'e'
    JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid
        AND d.refclassid = 'pg_catalog.pg_extension'::regclass
    WHERE e.extname = 'synchro_pg'
      AND p.oid = pg_catalog.to_regprocedure('synchro.synchro_rebuild_wire(pg_catalog.text,pg_catalog.jsonb)')
      AND p.prorettype = 'pg_catalog.bytea'::regtype
      AND pg_catalog.has_function_privilege(p.oid, 'EXECUTE')
)`

const defaultServerCapabilitiesHeader = "atomic_push,connect_attempt_id,empty_column_insert"

var supportedAdapterCapabilities = map[string]struct{}{
	"atomic_push":         {},
	"connect_attempt_id":  {},
	"empty_column_insert": {},
	"live_events_v1":      {},
}

func formatAdvertisedCapabilities(requested []string, liveEventsEnabled bool) string {
	seen := make(map[string]struct{}, len(requested)+1)
	filtered := make([]string, 0, len(requested)+1)
	for _, raw := range requested {
		capName := strings.TrimSpace(raw)
		if capName == "live_events_v1" && !liveEventsEnabled {
			continue
		}
		if _, ok := supportedAdapterCapabilities[capName]; !ok {
			continue
		}
		if _, dup := seen[capName]; dup {
			continue
		}
		seen[capName] = struct{}{}
		filtered = append(filtered, capName)
	}
	if liveEventsEnabled {
		if _, ok := seen["live_events_v1"]; !ok {
			filtered = append(filtered, "live_events_v1")
		}
	}
	sort.Strings(filtered)
	return strings.Join(filtered, ",")
}

const (
	maxReadinessResultBytes = 64

	// DefaultDatabaseQueryTimeout bounds preparation and the canonical extension call.
	// It remains below the standalone server write timeout.
	DefaultDatabaseQueryTimeout = 25 * time.Second

	// DefaultRequestTimeout bounds the total ordinary HTTP request budget.
	DefaultRequestTimeout = 40 * time.Second

	// DefaultMaxRoutingConcurrency bounds concurrent SSE routing queries.
	DefaultMaxRoutingConcurrency = 32

	// The standalone server accepts routing limits in this inclusive range.
	MinRoutingConcurrency      = 4
	MaxRoutingConcurrencyLimit = 128
)

// RequestMetrics summarizes one completed adapter request for optional observability hooks.
type RequestMetrics struct {
	Route      string
	Status     int
	Duration   time.Duration
	Compressed bool
	RejectedBy string
}

// RequestObserver receives bounded request lifecycle events without row data or secrets.
type RequestObserver interface {
	ObserveRequest(metrics RequestMetrics)
}

// Config configures the sync HTTP handler.
type Config struct {
	// DB is the database connection pool (required). Must be connected to a
	// PostgreSQL database with the synchro_pg extension installed.
	DB *sql.DB

	// UserIDResolver resolves the canonical internal user ID from a trusted
	// upstream-authenticated request. Mutually exclusive with JWTSecret and
	// JWKSURL.
	UserIDResolver UserIDResolver

	// JWTSecret is the HS256 shared secret for token validation.
	// Mutually exclusive with JWKSURL and UserIDResolver.
	JWTSecret []byte

	// JWKSURL is the RS256/ES256 JWKS endpoint for token validation.
	// Mutually exclusive with JWTSecret and UserIDResolver.
	JWKSURL string

	// JWKSContext controls the JWKS refresh lifecycle. It is required when
	// JWKSURL is set. Cancel it when the handler is no longer in use.
	JWKSContext context.Context

	// JWTUserClaim is the JWT claim containing the user ID (default: "sub").
	JWTUserClaim string

	// JWTIssuer enforces the JWT iss claim when non-empty.
	JWTIssuer string

	// JWTAudience enforces the JWT aud claim when non-empty.
	JWTAudience string

	// JWTLeeway allows bounded clock skew (0 to 5 minutes) for exp/nbf checks.
	JWTLeeway time.Duration

	// MinClientVersion is the minimum client version allowed (semver).
	// When set, authenticated sync requests must send exactly one
	// X-Client-Version or X-App-Version header at or above this version.
	// Leave empty to skip version checking.
	MinClientVersion string

	// DatabaseQueryTimeout bounds preparation and the canonical extension call.
	// A zero value uses DefaultDatabaseQueryTimeout. A negative value is invalid.
	DatabaseQueryTimeout time.Duration

	// RequestTimeout bounds total ordinary request execution before DB calls.
	// A zero value uses DefaultRequestTimeout. A negative value is invalid.
	RequestTimeout time.Duration

	// PreparePush sets transaction-local host context before canonical push.
	// It must honor ctx and must not perform application DML, commit, rollback,
	// or change transaction isolation. Synchro does not interpret its settings.
	// A nil callback preserves the direct query path. Other routes do not call it.
	PreparePush func(ctx context.Context, tx *sql.Tx) error

	// ServerCapabilities overrides the X-Synchro-Capabilities header advertised on
	// POST /sync/connect. A nil slice uses the adapter's verified default set.
	ServerCapabilities []string

	// Admission optionally enforces bounded concurrency and per-client rate limits.
	Admission *AdmissionController

	// EventHub enables GET /sync/events SSE live invalidation and advertises live_events_v1.
	EventHub *EventHub

	// MaxRoutingConcurrency limits concurrent SSE routing queries.
	// Non-positive values use DefaultMaxRoutingConcurrency.
	MaxRoutingConcurrency int

	// ExposeMetadataRoutes mounts GET /sync/schema and GET /sync/tables on the
	// public Routes handler. Leave false in production and mount AdminRoutes on
	// a private listener instead.
	ExposeMetadataRoutes bool

	// Logger optionally overrides the structured slog.Logger used by the handler.
	Logger *slog.Logger

	// Observer optionally receives request lifecycle metrics.
	Observer RequestObserver

	// SSEHeartbeatInterval overrides the 15s SSE heartbeat cadence (primarily for tests).
	SSEHeartbeatInterval time.Duration

	// SSERoutingRefreshInterval overrides the 60s SSE routing refresh cadence (primarily for tests).
	SSERoutingRefreshInterval time.Duration
}

// Handler holds the database connection and serves sync endpoints.
type Handler struct {
	cfg                       Config
	db                        *sql.DB
	rebuildWire               bool
	queryTimeout              time.Duration
	requestTimeout            time.Duration
	preparePush               func(context.Context, *sql.Tx) error
	capabilitiesHeader        string
	admission                 *AdmissionController
	eventHub                  *EventHub
	routingSem                chan struct{}
	logger                    *slog.Logger
	observer                  RequestObserver
	sseHeartbeatInterval      time.Duration
	sseRoutingRefreshInterval time.Duration
	draining                  atomic.Bool
}

// NewHandler validates cfg and creates a reusable sync Handler supporting both
// public Routes() and private AdminRoutes().
func NewHandler(cfg Config) *Handler {
	if cfg.DB == nil {
		panic("synchroapi: Config.DB is required")
	}
	if cfg.DatabaseQueryTimeout < 0 {
		panic("synchroapi: Config.DatabaseQueryTimeout must not be negative")
	}
	if cfg.RequestTimeout < 0 {
		panic("synchroapi: Config.RequestTimeout must not be negative")
	}
	queryTimeout := cfg.DatabaseQueryTimeout
	if queryTimeout == 0 {
		queryTimeout = DefaultDatabaseQueryTimeout
	}
	if queryTimeout <= 0 {
		panic("synchroapi: effective database query timeout must be positive")
	}
	requestTimeout := cfg.RequestTimeout
	if requestTimeout == 0 {
		requestTimeout = DefaultRequestTimeout
	}
	maxRouting := cfg.MaxRoutingConcurrency
	if maxRouting <= 0 {
		maxRouting = DefaultMaxRoutingConcurrency
	}

	liveEventsEnabled := cfg.EventHub != nil
	var capsHeader string
	if cfg.ServerCapabilities != nil {
		capsHeader = formatAdvertisedCapabilities(cfg.ServerCapabilities, liveEventsEnabled)
	} else {
		baseCaps := strings.Split(defaultServerCapabilitiesHeader, ",")
		capsHeader = formatAdvertisedCapabilities(baseCaps, liveEventsEnabled)
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()
	var wire bool
	if err := cfg.DB.QueryRowContext(ctx, rebuildWireProbe).Scan(&wire); err != nil {
		logger.WarnContext(ctx, "Could not determine rebuild wire support, using JSONB")
	}

	return &Handler{
		rebuildWire:               wire,
		cfg:                       cfg,
		db:                        cfg.DB,
		queryTimeout:              queryTimeout,
		requestTimeout:            requestTimeout,
		preparePush:               cfg.PreparePush,
		capabilitiesHeader:        capsHeader,
		admission:                 cfg.Admission,
		eventHub:                  cfg.EventHub,
		routingSem:                make(chan struct{}, maxRouting),
		logger:                    logger,
		observer:                  cfg.Observer,
		sseHeartbeatInterval:      cfg.SSEHeartbeatInterval,
		sseRoutingRefreshInterval: cfg.SSERoutingRefreshInterval,
	}
}

// StartDraining marks readiness false, stops new admission, and disconnects active SSE streams.
func (h *Handler) StartDraining() {
	h.draining.Store(true)
	if h.admission != nil {
		h.admission.Close()
	}
	if h.eventHub != nil {
		h.eventHub.Close()
	}
}

// Routes returns the public sync http.Handler.
//
// Endpoints:
//
//	POST /sync/connect  (auth required)
//	POST /sync/pull     (auth required)
//	POST /sync/push     (auth required)
//	POST /sync/rebuild  (auth required)
//	GET  /sync/events   (auth required)
//	GET  /ready         (no auth)
//
// GET /sync/schema and GET /sync/tables are served on AdminRoutes by default
// and return 404 here unless Config.ExposeMetadataRoutes is true.
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ready", h.serveReadiness)

	if h.cfg.ExposeMetadataRoutes {
		mux.HandleFunc("/sync/schema", h.serveSchema)
		mux.HandleFunc("/sync/tables", h.serveTables)
	}

	authMux := http.NewServeMux()
	authMux.HandleFunc("/sync/connect", h.serveConnect)
	authMux.HandleFunc("/sync/pull", h.servePull)
	authMux.HandleFunc("/sync/push", h.servePush)
	authMux.HandleFunc("/sync/rebuild", h.serveRebuild)
	authMux.HandleFunc("/sync/events", h.serveEvents)

	authed := rejectCredentialQueryMiddleware(
		authMiddleware(h.cfg, versionCheckMiddleware(h.cfg.MinClientVersion, authMux)),
	)
	mux.Handle("/sync/connect", authed)
	mux.Handle("/sync/pull", authed)
	mux.Handle("/sync/push", authed)
	mux.Handle("/sync/rebuild", authed)
	mux.Handle("/sync/events", authed)

	return mux
}

// AdminRoutes returns the private operator metadata http.Handler serving
// GET /sync/schema, GET /sync/tables, and GET /ready.
func (h *Handler) AdminRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/sync/schema", h.serveSchema)
	mux.HandleFunc("/sync/tables", h.serveTables)
	mux.HandleFunc("/ready", h.serveReadiness)
	return mux
}

// Routes returns an http.Handler with public sync endpoints mounted.
func Routes(cfg Config) http.Handler {
	return NewHandler(cfg).Routes()
}

// AdminRoutes returns an http.Handler with private metadata endpoints mounted.
func AdminRoutes(cfg Config) http.Handler {
	return NewHandler(cfg).AdminRoutes()
}

func (h *Handler) serveReadiness(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if h.draining.Load() {
		writeRawJSON(w, http.StatusServiceUnavailable, []byte(`{"ready":false}`))
		return
	}

	raw, err := h.queryJSONB(r.Context(), "SELECT synchro.synchro_readiness()")
	if err != nil || !strictReadiness(raw) {
		writeRawJSON(w, http.StatusServiceUnavailable, []byte(`{"ready":false}`))
		return
	}
	writeRawJSON(w, http.StatusOK, []byte(`{"ready":true}`))
}

func strictReadiness(raw []byte) bool {
	if len(raw) == 0 || len(raw) > maxReadinessResultBytes || validateJSONObjectJSON(raw) != nil {
		return false
	}
	var result map[string]json.RawMessage
	if err := json.Unmarshal(raw, &result); err != nil || len(result) != 1 {
		return false
	}
	encodedReady, ok := result["ready"]
	if !ok {
		return false
	}
	var ready bool
	return json.Unmarshal(encodedReady, &ready) == nil && ready
}
