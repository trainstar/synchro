package synchroapi

import (
	"container/list"
	"context"
	"math"
	"net/http"
	"sync"
	"time"
)

// AdmissionConfig bounds active sync concurrency and per-principal / per-client request rates.
type AdmissionConfig struct {
	MaxActiveSync                 int
	MaxActiveRebuilds             int
	MaxConcurrentPerPrincipal     int
	ClientRatePerSecond           float64
	ClientBurst                   int
	PrincipalRatePerSecond        float64
	PrincipalBurst                int
	IdleLimiterTTL                time.Duration
	MaxTrackedClients             int
	MaxTrackedClientsPerPrincipal int
}

const maxAdmissionClientIDBytes = 256

func (cfg AdmissionConfig) withDefaults() AdmissionConfig {
	if cfg.MaxActiveSync <= 0 {
		cfg.MaxActiveSync = 12
	}
	if cfg.MaxActiveRebuilds <= 0 {
		cfg.MaxActiveRebuilds = 2
	}
	if cfg.MaxActiveSync >= 2 && cfg.MaxActiveRebuilds >= cfg.MaxActiveSync {
		cfg.MaxActiveRebuilds = cfg.MaxActiveSync - 1
	} else if cfg.MaxActiveRebuilds > cfg.MaxActiveSync {
		cfg.MaxActiveRebuilds = cfg.MaxActiveSync
	}
	if cfg.MaxConcurrentPerPrincipal <= 0 {
		cfg.MaxConcurrentPerPrincipal = 4
	}
	if cfg.ClientRatePerSecond <= 0 ||
		math.IsNaN(cfg.ClientRatePerSecond) ||
		math.IsInf(cfg.ClientRatePerSecond, 0) {
		cfg.ClientRatePerSecond = 25
	}
	if cfg.ClientBurst <= 0 {
		cfg.ClientBurst = 50
	}
	if cfg.PrincipalRatePerSecond <= 0 ||
		math.IsNaN(cfg.PrincipalRatePerSecond) ||
		math.IsInf(cfg.PrincipalRatePerSecond, 0) {
		cfg.PrincipalRatePerSecond = cfg.ClientRatePerSecond * 4
	}
	if cfg.PrincipalBurst <= 0 {
		cfg.PrincipalBurst = cfg.ClientBurst * 4
	}
	if cfg.IdleLimiterTTL <= 0 {
		cfg.IdleLimiterTTL = 10 * time.Minute
	}
	if cfg.MaxTrackedClients <= 0 {
		cfg.MaxTrackedClients = 16384
	}
	if cfg.MaxTrackedClientsPerPrincipal <= 0 {
		cfg.MaxTrackedClientsPerPrincipal = 64
	}
	return cfg
}

type admissionClientKey struct {
	userID   string
	clientID string
}

type admissionBucket struct {
	key      admissionClientKey
	tokens   float64
	lastUsed time.Time
}

type principalRateBucket struct {
	userID   string
	tokens   float64
	lastUsed time.Time
}

// AdmissionController performs bounded concurrency and per-principal / per-client
// rate limiting under one mutex so a rejected request never consumes a slot or token,
// and one principal churning client IDs cannot starve unrelated principals.
type AdmissionController struct {
	mu sync.Mutex

	cfg AdmissionConfig

	active         int
	activeRebuilds int
	perPrincipal   map[string]int

	// Per-principal tracked client counts prevent one user from exhausting global state.
	clientsPerPrincipal map[string]int
	clients             map[admissionClientKey]*list.Element
	idle                list.List

	principalRates map[string]*list.Element
	principalIdle  list.List

	closed bool
}

// NewAdmissionController creates a bounded AdmissionController with defaults
// applied for any non-positive configuration fields.
func NewAdmissionController(cfg AdmissionConfig) *AdmissionController {
	return &AdmissionController{
		cfg:                 cfg.withDefaults(),
		perPrincipal:        make(map[string]int),
		clientsPerPrincipal: make(map[string]int),
		clients:             make(map[admissionClientKey]*list.Element),
		principalRates:      make(map[string]*list.Element),
	}
}

// Acquire is non-blocking. Successful callers must call release when their
// request finishes. The returned release function is idempotent.
func (a *AdmissionController) Acquire(
	ctx context.Context,
	userID, clientID string,
	isRebuild bool,
) (release func(), retryAfterSec int, status int, code string, ok bool) {
	if len(clientID) > maxAdmissionClientIDBytes {
		return nil, 1, http.StatusTooManyRequests, "retry_later", false
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	nonRebuildLimit := a.cfg.MaxActiveSync
	if a.cfg.MaxActiveSync > a.cfg.MaxActiveRebuilds {
		nonRebuildLimit = a.cfg.MaxActiveSync - a.cfg.MaxActiveRebuilds
	}
	nonRebuildActive := a.active - a.activeRebuilds

	if a.closed || (ctx != nil && ctx.Err() != nil) ||
		a.active >= a.cfg.MaxActiveSync ||
		(isRebuild && a.activeRebuilds >= a.cfg.MaxActiveRebuilds) ||
		(!isRebuild && nonRebuildActive >= nonRebuildLimit) {
		return nil, 2, http.StatusServiceUnavailable, "temporary_unavailable", false
	}

	if a.perPrincipal[userID] >= a.cfg.MaxConcurrentPerPrincipal {
		return nil, 1, http.StatusTooManyRequests, "retry_later", false
	}

	now := time.Now()
	a.evictIdleLocked(now)

	// Enforce principal-level rate budget independent of client_id rotation.
	pElem := a.principalRates[userID]
	var pBucket *principalRateBucket
	if pElem == nil {
		if len(a.principalRates) >= a.cfg.MaxTrackedClients {
			return nil, 2, http.StatusServiceUnavailable, "temporary_unavailable", false
		}
		pBucket = &principalRateBucket{
			userID:   userID,
			tokens:   float64(a.cfg.PrincipalBurst),
			lastUsed: now,
		}
		a.principalRates[userID] = a.principalIdle.PushBack(pBucket)
	} else {
		pBucket = pElem.Value.(*principalRateBucket)
		elapsed := now.Sub(pBucket.lastUsed).Seconds()
		if elapsed > 0 {
			pBucket.tokens = math.Min(
				float64(a.cfg.PrincipalBurst),
				pBucket.tokens+elapsed*a.cfg.PrincipalRatePerSecond,
			)
		}
		pBucket.lastUsed = now
		a.principalIdle.MoveToBack(pElem)
	}
	if pBucket.tokens < 1 {
		return nil, retrySecondsForDeficit(1-pBucket.tokens, a.cfg.PrincipalRatePerSecond), http.StatusTooManyRequests, "retry_later", false
	}

	key := admissionClientKey{
		userID:   userID,
		clientID: clientID,
	}

	elem := a.clients[key]
	var bucket *admissionBucket
	if elem == nil {
		if a.clientsPerPrincipal[userID] >= a.cfg.MaxTrackedClientsPerPrincipal {
			return nil, 2, http.StatusTooManyRequests, "retry_later", false
		}
		if len(a.clients) >= a.cfg.MaxTrackedClients {
			return nil, 2, http.StatusServiceUnavailable, "temporary_unavailable", false
		}
		bucket = &admissionBucket{
			key:      key,
			tokens:   float64(a.cfg.ClientBurst),
			lastUsed: now,
		}
		a.clients[key] = a.idle.PushBack(bucket)
		a.clientsPerPrincipal[userID]++
	} else {
		bucket = elem.Value.(*admissionBucket)
		elapsed := now.Sub(bucket.lastUsed).Seconds()
		if elapsed > 0 {
			bucket.tokens = math.Min(
				float64(a.cfg.ClientBurst),
				bucket.tokens+elapsed*a.cfg.ClientRatePerSecond,
			)
		}
		bucket.lastUsed = now
		a.idle.MoveToBack(elem)
	}

	if bucket.tokens < 1 {
		return nil, retrySecondsForDeficit(1-bucket.tokens, a.cfg.ClientRatePerSecond), http.StatusTooManyRequests, "retry_later", false
	}

	pBucket.tokens--
	bucket.tokens--
	a.active++
	a.perPrincipal[userID]++
	if isRebuild {
		a.activeRebuilds++
	}

	var once sync.Once
	release = func() {
		once.Do(func() {
			a.mu.Lock()
			defer a.mu.Unlock()

			a.active--
			if isRebuild {
				a.activeRebuilds--
			}
			if a.perPrincipal[userID] <= 1 {
				delete(a.perPrincipal, userID)
			} else {
				a.perPrincipal[userID]--
			}
		})
	}

	return release, 0, 0, "", true
}

func retrySecondsForDeficit(deficit, rate float64) int {
	seconds := math.Ceil(deficit / rate)
	maxInt := int(^uint(0) >> 1)
	if seconds >= float64(maxInt) {
		return maxInt
	}
	return max(1, int(seconds))
}

func (a *AdmissionController) evictIdleLocked(now time.Time) {
	for {
		elem := a.idle.Front()
		if elem == nil {
			break
		}
		bucket := elem.Value.(*admissionBucket)
		if now.Sub(bucket.lastUsed) < a.cfg.IdleLimiterTTL {
			break
		}
		delete(a.clients, bucket.key)
		if a.clientsPerPrincipal[bucket.key.userID] <= 1 {
			delete(a.clientsPerPrincipal, bucket.key.userID)
		} else {
			a.clientsPerPrincipal[bucket.key.userID]--
		}
		a.idle.Remove(elem)
	}
	for {
		elem := a.principalIdle.Front()
		if elem == nil {
			break
		}
		bucket := elem.Value.(*principalRateBucket)
		if now.Sub(bucket.lastUsed) < a.cfg.IdleLimiterTTL {
			break
		}
		delete(a.principalRates, bucket.userID)
		a.principalIdle.Remove(elem)
	}
}

// Close rejects new admissions without interrupting active requests.
func (a *AdmissionController) Close() {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed {
		return
	}
	a.closed = true
	clear(a.clients)
	clear(a.clientsPerPrincipal)
	clear(a.principalRates)
	a.idle.Init()
	a.principalIdle.Init()
}

// Stop aliases Close for shutdown hooks.
func (a *AdmissionController) Stop() {
	a.Close()
}
