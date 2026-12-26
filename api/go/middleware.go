package synchroapi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/time/rate"
)

type contextKey string

const (
	userIDKey     contextKey = "synchroapi.user_id"
	authExpiryKey contextKey = "synchroapi.auth_expiry"

	maxJWTLeeway = 5 * time.Minute
)

// ErrAuthRequired indicates the request does not carry an authenticated user.
var ErrAuthRequired = errors.New("auth required")

// ErrAuthServiceUnavailable indicates an operational failure in an upstream
// authentication service or JWKS endpoint.
var ErrAuthServiceUnavailable = errors.New("auth service unavailable")

// UserIDResolver resolves the canonical internal user ID for a request.
// It is intended for trusted upstream auth integration, for example when the
// main API router has already validated WorkOS or another identity provider.
//
// Return ErrAuthRequired when the request is unauthenticated.
// Return ErrAuthServiceUnavailable when an upstream auth provider is temporarily unavailable.
// Return any other error only for internal resolver failures.
type UserIDResolver func(*http.Request) (string, error)

// UserIDFromContext extracts the user ID set by the JWT middleware.
func UserIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(userIDKey).(string); ok {
		return v
	}
	return ""
}

// WithUserID returns a new context with the resolved canonical user ID set.
func WithUserID(ctx context.Context, userID string) context.Context {
	return context.WithValue(ctx, userIDKey, userID)
}

// AuthExpiryFromContext extracts the authenticated credential expiration time, if known.
func AuthExpiryFromContext(ctx context.Context) (time.Time, bool) {
	if v, ok := ctx.Value(authExpiryKey).(time.Time); ok && !v.IsZero() {
		return v, true
	}
	return time.Time{}, false
}

// WithAuthExpiry stores the authenticated credential expiration time on ctx.
func WithAuthExpiry(ctx context.Context, expiry time.Time) context.Context {
	return context.WithValue(ctx, authExpiryKey, expiry)
}

// RequestContextUserIDResolver resolves a user ID previously stored in the
// request context with WithUserID.
func RequestContextUserIDResolver(r *http.Request) (string, error) {
	userID := UserIDFromContext(r.Context())
	if userID == "" {
		return "", ErrAuthRequired
	}
	return userID, nil
}

func authMiddleware(cfg Config, next http.Handler) http.Handler {
	authModes := 0
	if cfg.UserIDResolver != nil {
		authModes++
	}
	if len(cfg.JWTSecret) > 0 {
		authModes++
	}
	if cfg.JWKSURL != "" {
		authModes++
	}
	if authModes > 1 {
		panic("synchroapi: UserIDResolver, JWTSecret, and JWKSURL are mutually exclusive")
	}

	switch {
	case cfg.UserIDResolver != nil:
		return resolverMiddleware(cfg.UserIDResolver, next)
	case len(cfg.JWTSecret) > 0 || cfg.JWKSURL != "":
		return jwtMiddleware(cfg, next)
	default:
		panic("synchroapi: auth configuration requires UserIDResolver, JWTSecret, or JWKSURL")
	}
}

func resolverMiddleware(resolve UserIDResolver, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		userID, err := resolve(r)
		switch {
		case err == nil && userID == "":
			writeJSONError(w, http.StatusUnauthorized, "missing user identity")
			return
		case err != nil && errors.Is(err, ErrAuthRequired):
			writeJSONError(w, http.StatusUnauthorized, "missing user identity")
			return
		case err != nil && errors.Is(err, ErrAuthServiceUnavailable):
			writeRetryAfterError(w, http.StatusServiceUnavailable, "temporary_unavailable", "authentication service temporarily unavailable", 5)
			return
		case err != nil:
			writeJSONError(w, http.StatusInternalServerError, "auth resolution failed")
			return
		}

		ctx := WithUserID(r.Context(), userID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// jwtMiddleware validates a Bearer token and extracts the user ID.
func jwtMiddleware(cfg Config, next http.Handler) http.Handler {
	userClaim := "sub"
	if cfg.JWTUserClaim != "" {
		userClaim = cfg.JWTUserClaim
	}
	if cfg.JWTLeeway < 0 || cfg.JWTLeeway > maxJWTLeeway {
		panic(fmt.Sprintf("synchroapi: JWTLeeway must be between 0 and %s", maxJWTLeeway))
	}

	keyFuncForContext, err := buildKeyFunc(cfg)
	if err != nil {
		panic(fmt.Sprintf("synchroapi: jwt config: %v", err))
	}

	parserOptions := []jwt.ParserOption{
		jwt.WithValidMethods(validMethods(cfg)),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(cfg.JWTLeeway),
	}
	if cfg.JWTIssuer != "" {
		parserOptions = append(parserOptions, jwt.WithIssuer(cfg.JWTIssuer))
	}
	if cfg.JWTAudience != "" {
		parserOptions = append(parserOptions, jwt.WithAudience(cfg.JWTAudience))
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorizationValues := r.Header.Values("Authorization")
		if len(authorizationValues) != 1 {
			writeJSONError(w, http.StatusUnauthorized, "missing or malformed authorization header")
			return
		}
		authHeader := authorizationValues[0]
		if !strings.HasPrefix(authHeader, "Bearer ") {
			writeJSONError(w, http.StatusUnauthorized, "missing or malformed authorization header")
			return
		}
		tokenStr := strings.TrimPrefix(authHeader, "Bearer ")
		if tokenStr == "" {
			writeJSONError(w, http.StatusUnauthorized, "missing or malformed authorization header")
			return
		}

		token, err := jwt.Parse(tokenStr, keyFuncForContext(r.Context()), parserOptions...)
		if err != nil || !token.Valid {
			var netErr net.Error
			if cfg.JWKSURL != "" && (errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr)) {
				writeRetryAfterError(w, http.StatusServiceUnavailable, "temporary_unavailable", "authentication service temporarily unavailable", 5)
				return
			}
			writeJSONError(w, http.StatusUnauthorized, "invalid token")
			return
		}

		claims, ok := token.Claims.(jwt.MapClaims)
		if !ok {
			writeJSONError(w, http.StatusUnauthorized, "invalid token claims")
			return
		}

		userID, _ := claims[userClaim].(string)
		if userID == "" {
			writeJSONError(w, http.StatusUnauthorized, "token missing user claim")
			return
		}

		ctx := WithUserID(r.Context(), userID)
		if exp, expErr := claims.GetExpirationTime(); expErr == nil && exp != nil {
			ctx = WithAuthExpiry(ctx, exp.Time)
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func validateJWKSURL(rawURL string) error {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" {
		return fmt.Errorf("JWKSURL must be a valid URL")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return nil
	case "http":
		host := parsed.Hostname()
		if host == "localhost" || host == "127.0.0.1" || host == "::1" {
			return nil
		}
		return fmt.Errorf("JWKSURL must use https for non-loopback hosts")
	default:
		return fmt.Errorf("JWKSURL must use https")
	}
}

func jwksHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("too many redirects")
			}
			return validateJWKSURL(req.URL.String())
		},
	}
}

func buildKeyFunc(cfg Config) (func(context.Context) jwt.Keyfunc, error) {
	switch {
	case len(cfg.JWTSecret) > 0:
		return func(context.Context) jwt.Keyfunc {
			return func(token *jwt.Token) (any, error) {
				if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
					return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
				}
				return cfg.JWTSecret, nil
			}
		}, nil
	case cfg.JWKSURL != "":
		if err := validateJWKSURL(cfg.JWKSURL); err != nil {
			return nil, err
		}
		if cfg.JWKSContext == nil {
			return nil, fmt.Errorf("JWKSContext is required when JWKSURL is set")
		}
		remoteStorage, err := jwkset.NewStorageFromHTTP(cfg.JWKSURL, jwkset.HTTPClientStorageOptions{
			Client:                    jwksHTTPClient(),
			Ctx:                       cfg.JWKSContext,
			HTTPTimeout:               10 * time.Second,
			NoErrorReturnFirstHTTPReq: true,
			RefreshInterval:           time.Hour,
		})
		if err != nil {
			return nil, fmt.Errorf("fetching JWKS: %w", err)
		}
		storage, err := jwkset.NewHTTPClient(jwkset.HTTPClientOptions{
			HTTPURLs:          map[string]jwkset.Storage{cfg.JWKSURL: remoteStorage},
			RateLimitWaitMax:  10 * time.Second,
			RefreshUnknownKID: rate.NewLimiter(rate.Every(5*time.Minute), 1),
		})
		if err != nil {
			return nil, fmt.Errorf("initializing JWKS client: %w", err)
		}
		jwks, err := keyfunc.New(keyfunc.Options{
			Ctx:     cfg.JWKSContext,
			Storage: storage,
		})
		if err != nil {
			return nil, fmt.Errorf("initializing JWKS keyfunc: %w", err)
		}
		return jwks.KeyfuncCtx, nil
	default:
		return nil, fmt.Errorf("JWTSecret or JWKSURL is required")
	}
}

func validMethods(cfg Config) []string {
	if len(cfg.JWTSecret) > 0 {
		return []string{"HS256"}
	}
	return []string{"RS256", "ES256"}
}

// versionCheckMiddleware rejects requests with a client version below the minimum.
func versionCheckMiddleware(minVersion string, next http.Handler) http.Handler {
	if minVersion == "" {
		return next
	}
	if _, err := parseSemver(minVersion); err != nil {
		panic(fmt.Sprintf("synchroapi: MinClientVersion is invalid: %v", err))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		versions := append([]string(nil), r.Header.Values("X-Client-Version")...)
		versions = append(versions, r.Header.Values("X-App-Version")...)
		if len(versions) != 1 {
			writeClientUpgradeRequiredError(w, minVersion, "")
			return
		}
		if err := checkVersion(versions[0], minVersion); err != nil {
			writeClientUpgradeRequiredError(w, minVersion, versions[0])
			return
		}
		next.ServeHTTP(w, r)
	})
}
