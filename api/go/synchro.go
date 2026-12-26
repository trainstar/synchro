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
	"net/http"
	"sort"
	"strings"
	"time"
)

const defaultServerCapabilitiesHeader = "atomic_push,connect_attempt_id,empty_column_insert"

var supportedAdapterCapabilities = map[string]struct{}{
	"atomic_push":         {},
	"connect_attempt_id":  {},
	"empty_column_insert": {},
}

func formatAdvertisedCapabilities(requested []string) string {
	seen := make(map[string]struct{}, len(requested))
	filtered := make([]string, 0, len(requested))
	for _, raw := range requested {
		capName := strings.TrimSpace(raw)
		if _, ok := supportedAdapterCapabilities[capName]; !ok {
			continue
		}
		if _, dup := seen[capName]; dup {
			continue
		}
		seen[capName] = struct{}{}
		filtered = append(filtered, capName)
	}
	sort.Strings(filtered)
	return strings.Join(filtered, ",")
}

const (
	maxReadinessResultBytes = 64

	// DefaultDatabaseQueryTimeout bounds preparation and the canonical extension call.
	// It remains below the standalone server write timeout.
	DefaultDatabaseQueryTimeout = 25 * time.Second
)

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

	// MinClientVersion is the minimum client version allowed (semver).
	// When set, authenticated sync requests must send exactly one
	// X-Client-Version or X-App-Version header at or above this version.
	// Leave empty to skip version checking.
	MinClientVersion string

	// DatabaseQueryTimeout bounds preparation and the canonical extension call.
	// A zero value uses DefaultDatabaseQueryTimeout. A negative value is invalid.
	DatabaseQueryTimeout time.Duration

	// PreparePush sets transaction-local host context before canonical push.
	// It must honor ctx and must not perform application DML, commit, rollback,
	// or change transaction isolation. Synchro does not interpret its settings.
	// A nil callback preserves the direct query path. Other routes do not call it.
	PreparePush func(ctx context.Context, tx *sql.Tx) error

	// ServerCapabilities overrides the X-Synchro-Capabilities header advertised on
	// POST /sync/connect. A nil slice uses the adapter's verified default set.
	ServerCapabilities []string
}

// Handler holds the database connection and serves sync endpoints.
type Handler struct {
	db                 *sql.DB
	queryTimeout       time.Duration
	preparePush        func(context.Context, *sql.Tx) error
	capabilitiesHeader string
}

// Routes returns an http.Handler with all sync endpoints mounted.
// The returned handler applies version check and one auth mode:
//
// - trusted upstream auth via UserIDResolver
// - JWT validation via JWTSecret or JWKSURL
//
// Endpoints:
//
//	POST /sync/connect  (auth required)
//	POST /sync/pull     (auth required)
//	POST /sync/push     (auth required)
//	POST /sync/rebuild  (auth required)
//	GET  /sync/schema   (no auth)
//	GET  /sync/tables   (no auth)
//	GET  /ready         (no auth)
func Routes(cfg Config) http.Handler {
	if cfg.DB == nil {
		panic("synchroapi: Config.DB is required")
	}
	if cfg.DatabaseQueryTimeout < 0 {
		panic("synchroapi: Config.DatabaseQueryTimeout must not be negative")
	}
	queryTimeout := cfg.DatabaseQueryTimeout
	if queryTimeout == 0 {
		queryTimeout = DefaultDatabaseQueryTimeout
	}
	if queryTimeout <= 0 {
		panic("synchroapi: effective database query timeout must be positive")
	}

	capsHeader := defaultServerCapabilitiesHeader
	if cfg.ServerCapabilities != nil {
		capsHeader = formatAdvertisedCapabilities(cfg.ServerCapabilities)
	}
	h := &Handler{
		db:                 cfg.DB,
		queryTimeout:       queryTimeout,
		preparePush:        cfg.PreparePush,
		capabilitiesHeader: capsHeader,
	}

	mux := http.NewServeMux()

	// Unauthenticated endpoints.
	mux.HandleFunc("/sync/schema", h.serveSchema)
	mux.HandleFunc("/sync/tables", h.serveTables)
	mux.HandleFunc("/ready", h.serveReadiness)

	// Authenticated endpoints wrapped in JWT middleware.
	authMux := http.NewServeMux()
	authMux.HandleFunc("/sync/connect", h.serveConnect)
	authMux.HandleFunc("/sync/pull", h.servePull)
	authMux.HandleFunc("/sync/push", h.servePush)
	authMux.HandleFunc("/sync/rebuild", h.serveRebuild)

	authed := authMiddleware(cfg, versionCheckMiddleware(cfg.MinClientVersion, authMux))
	mux.Handle("/sync/connect", authed)
	mux.Handle("/sync/pull", authed)
	mux.Handle("/sync/push", authed)
	mux.Handle("/sync/rebuild", authed)

	return mux
}

func (h *Handler) serveReadiness(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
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
