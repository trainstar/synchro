// synchrod-pg is the sync HTTP server backed by the synchro_pg PostgreSQL
// extension. It is a thin adapter: JWT auth, version check, and passthrough
// to SELECT synchro.synchro_*() functions. No Go-side sync engine, no WAL consumer,
// no migrations. The extension handles everything.
//
// Required: PostgreSQL with synchro_pg extension installed.
//
// Environment variables:
//
//	DATABASE_URL         PostgreSQL connection string (required)
//	WORKER_DATABASE_URL  Worker connection string (required for projection-bootstrap)
//	LISTEN_ADDR          HTTP listen address (default: :8080)
//	JWT_SECRET           HS256 shared secret (mutually exclusive with JWKS_URL)
//	JWKS_URL             RS256/ES256 JWKS endpoint (mutually exclusive with JWT_SECRET)
//	JWT_USER_CLAIM       JWT claim for user ID (default: sub)
//	MIN_CLIENT_VERSION   Minimum client semver (optional)
//	LOG_LEVEL            Log level: debug, info, warn, error (default: info)
//	SYNCHRO_MAX_ROUTING_CONCURRENCY  Concurrent SSE routing queries (4 to 128, default 32)
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"

	synchroapi "github.com/trainstar/synchro/api/go"
	"github.com/trainstar/synchro/api/go/operator"
)

const (
	serverReadHeaderTimeout = 5 * time.Second
	serverReadTimeout       = 10 * time.Second
	serverWriteTimeout      = 40 * time.Second
	serverIdleTimeout       = 60 * time.Second
	serverShutdownTimeout   = 45 * time.Second
)

type databasePoolLimits struct {
	maxOpenConns int
	maxIdleConns int
}

var (
	serverDatabasePoolLimits   = databasePoolLimits{maxOpenConns: 32, maxIdleConns: 16}
	operatorDatabasePoolLimits = databasePoolLimits{maxOpenConns: 4, maxIdleConns: 2}
	workerDatabasePoolLimits   = databasePoolLimits{maxOpenConns: 2, maxIdleConns: 2}
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "synchrod-pg: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return runWithContext(ctx, os.Args[1:], os.Stdout)
}

func runWithContext(ctx context.Context, arguments []string, stdout io.Writer) error {
	if ctx == nil {
		return errors.New("context is required")
	}
	if len(arguments) == 0 {
		return runHTTPServer(ctx)
	}
	if arguments[0] != "projection-bootstrap" {
		return errors.New("unknown command")
	}
	registryGeneration, err := parseProjectionBootstrapArguments(arguments[1:])
	if err != nil {
		return err
	}
	return runProjectionBootstrap(ctx, registryGeneration, stdout)
}

func runHTTPServer(ctx context.Context) error {

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseLogLevel(envOr("LOG_LEVEL", "info")),
	}))

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}

	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		return fmt.Errorf("opening database: %w", err)
	}
	applyDatabasePoolLimits(db, serverDatabasePoolLimits)
	defer func() { _ = db.Close() }()

	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("pinging database: %w", err)
	}

	contractInfo, err := synchroapi.VerifyCompatibleExtension(ctx, db)
	if err != nil {
		return fmt.Errorf("verifying synchro_pg compatibility: %w", err)
	}

	var jwtLeeway time.Duration
	if rawLeeway := os.Getenv("JWT_LEEWAY_SECONDS"); rawLeeway != "" {
		seconds, parseErr := strconv.Atoi(rawLeeway)
		if parseErr != nil || seconds < 0 || seconds > 300 {
			return fmt.Errorf("JWT_LEEWAY_SECONDS must be an integer between 0 and 300")
		}
		jwtLeeway = time.Duration(seconds) * time.Second
	}
	maxRouting, err := maxRoutingConcurrencyFromEnv()
	if err != nil {
		return err
	}

	// Background workers (LISTEN, JWKS) use an independent context so ordered
	// shutdown can mark readiness false and close SSE streams before teardown.
	bgCtx, cancelBg := context.WithCancel(context.Background())
	defer cancelBg()

	var eventHub *synchroapi.EventHub
	var listenerWG sync.WaitGroup
	if os.Getenv("DISABLE_LIVE_EVENTS") != "true" {
		eventHub = synchroapi.NewEventHub(
			synchroapi.DefaultMaxSubscribers,
			synchroapi.DefaultMaxSubscribersPerPrincipal,
		)
		listener := synchroapi.NewEventListener(dbURL, eventHub, logger)
		listenerWG.Add(1)
		go func() {
			defer listenerWG.Done()
			listener.Run(bgCtx)
		}()
	}

	admission := synchroapi.NewAdmissionController(synchroapi.AdmissionConfig{})

	handler := synchroapi.NewHandler(synchroapi.Config{
		DB:                    db,
		JWTSecret:             []byte(os.Getenv("JWT_SECRET")),
		JWKSURL:               os.Getenv("JWKS_URL"),
		JWKSContext:           bgCtx,
		JWTUserClaim:          os.Getenv("JWT_USER_CLAIM"),
		JWTIssuer:             os.Getenv("JWT_ISSUER"),
		JWTAudience:           os.Getenv("JWT_AUDIENCE"),
		JWTLeeway:             jwtLeeway,
		MinClientVersion:      os.Getenv("MIN_CLIENT_VERSION"),
		ServerCapabilities:    contractInfo.Capabilities,
		Admission:             admission,
		EventHub:              eventHub,
		MaxRoutingConcurrency: maxRouting,
		ExposeMetadataRoutes:  os.Getenv("SYNCHRO_EXPOSE_METADATA_ROUTES") == "true",
		Logger:                logger,
	})

	listenAddr := envOr("LISTEN_ADDR", ":8080")
	server := newHTTPServer(listenAddr, handler.Routes())

	var adminServer *http.Server
	if adminAddr := os.Getenv("ADMIN_LISTEN_ADDR"); adminAddr != "" {
		adminServer = newHTTPServer(adminAddr, handler.AdminRoutes())
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("listening", "addr", listenAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("serve: %w", err)
		}
	}()
	if adminServer != nil {
		go func() {
			logger.Info("admin listening", "addr", adminServer.Addr)
			if err := adminServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("admin serve: %w", err)
			}
		}()
	}

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-errCh:
		runErr = err
	}

	// Unified ordered shutdown:
	// 1. Mark readiness false, stop admission, close SSE streams.
	// 2. Cancel background listener and JWKS refresh loops.
	// 3. Shut down public and admin HTTP servers concurrently within 45s, forcing Close on timeout.
	// 4. Wait for background listener goroutine to release its dedicated PG connection.
	handler.StartDraining()
	cancelBg()

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), serverShutdownTimeout)
	defer cancelShutdown()

	var shutdownWG sync.WaitGroup
	var shutdownMu sync.Mutex
	var shutdownErr error
	shutdownOne := func(name string, srv *http.Server) {
		if srv == nil {
			return
		}
		shutdownWG.Add(1)
		go func() {
			defer shutdownWG.Done()
			if err := srv.Shutdown(shutdownCtx); err != nil {
				_ = srv.Close()
				shutdownMu.Lock()
				if shutdownErr == nil {
					shutdownErr = fmt.Errorf("%s shutdown: %w", name, err)
				}
				shutdownMu.Unlock()
			}
		}()
	}
	shutdownOne("public", server)
	shutdownOne("admin", adminServer)
	shutdownWG.Wait()
	listenerWG.Wait()

	if runErr != nil {
		return runErr
	}
	if shutdownErr != nil {
		return shutdownErr
	}
	logger.Info("server stopped")
	return nil
}

func newHTTPServer(address string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadHeaderTimeout: serverReadHeaderTimeout,
		ReadTimeout:       serverReadTimeout,
		WriteTimeout:      serverWriteTimeout,
		IdleTimeout:       serverIdleTimeout,
	}
}

func parseProjectionBootstrapArguments(arguments []string) (int64, error) {
	if len(arguments) != 2 || arguments[0] != "--registry-generation" || arguments[1] == "" {
		return 0, errors.New("projection-bootstrap arguments are invalid")
	}
	for _, character := range []byte(arguments[1]) {
		if character < '0' || character > '9' {
			return 0, errors.New("projection-bootstrap arguments are invalid")
		}
	}
	generation, err := strconv.ParseInt(arguments[1], 10, 64)
	if err != nil || generation <= 0 {
		return 0, errors.New("projection-bootstrap arguments are invalid")
	}
	return generation, nil
}

func runProjectionBootstrap(ctx context.Context, registryGeneration int64, stdout io.Writer) error {
	operatorURL := os.Getenv("DATABASE_URL")
	if operatorURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	workerURL := os.Getenv("WORKER_DATABASE_URL")
	if workerURL == "" {
		return errors.New("WORKER_DATABASE_URL is required")
	}
	replicationConfig, err := pgconn.ParseConfig(workerURL)
	if err != nil {
		return errors.New("worker database configuration is invalid")
	}
	if replicationConfig.RuntimeParams == nil {
		replicationConfig.RuntimeParams = make(map[string]string)
	}
	replicationConfig.RuntimeParams["replication"] = "database"

	operatorDB, err := sql.Open("pgx", operatorURL)
	if err != nil {
		return errors.New("open operator database failed")
	}
	applyDatabasePoolLimits(operatorDB, operatorDatabasePoolLimits)
	defer func() { _ = operatorDB.Close() }()
	workerDB, err := sql.Open("pgx", workerURL)
	if err != nil {
		return errors.New("open worker database failed")
	}
	applyDatabasePoolLimits(workerDB, workerDatabasePoolLimits)
	defer func() { _ = workerDB.Close() }()
	if err := operatorDB.PingContext(ctx); err != nil {
		return errors.New("ping operator database failed")
	}
	if err := workerDB.PingContext(ctx); err != nil {
		return errors.New("ping worker database failed")
	}

	coordinator, err := operator.New(operator.Config{
		OperatorDB:        operatorDB,
		WorkerDB:          workerDB,
		ReplicationConfig: replicationConfig,
	})
	if err != nil {
		return errors.New("create projection bootstrap coordinator failed")
	}
	result, err := coordinator.RunProjectionBootstrap(ctx, registryGeneration)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(stdout).Encode(result); err != nil {
		return errors.New("write projection bootstrap result failed")
	}
	return nil
}

func maxRoutingConcurrencyFromEnv() (int, error) {
	raw := os.Getenv("SYNCHRO_MAX_ROUTING_CONCURRENCY")
	if raw == "" {
		return synchroapi.DefaultMaxRoutingConcurrency, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < synchroapi.MinRoutingConcurrency || limit > synchroapi.MaxRoutingConcurrencyLimit {
		return 0, fmt.Errorf("SYNCHRO_MAX_ROUTING_CONCURRENCY must be an integer between %d and %d",
			synchroapi.MinRoutingConcurrency, synchroapi.MaxRoutingConcurrencyLimit)
	}
	return limit, nil
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func applyDatabasePoolLimits(db *sql.DB, limits databasePoolLimits) {
	db.SetMaxOpenConns(limits.maxOpenConns)
	db.SetMaxIdleConns(limits.maxIdleConns)
}

func parseLogLevel(value string) slog.Level {
	switch value {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
