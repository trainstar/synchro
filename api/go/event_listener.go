package synchroapi

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	wakeupChannel = "synchro_wakeup_v1"

	wakeupMinBackoff   = 250 * time.Millisecond
	wakeupMaxBackoff   = 5 * time.Second
	wakeupSetupTimeout = 10 * time.Second
	wakeupCloseTimeout = 5 * time.Second
)

// EventListener owns one dedicated session-mode PostgreSQL connection listening
// on synchro_wakeup_v1 and fans wakeups out to an EventHub.
type EventListener struct {
	databaseURL string
	hub         *EventHub
	logger      *slog.Logger
	running     atomic.Bool
	readyOnce   sync.Once
	readyCh     chan struct{}
}

// NewEventListener creates an EventListener backed by one dedicated PG connection.
func NewEventListener(databaseURL string, hub *EventHub, logger *slog.Logger) *EventListener {
	if logger == nil {
		logger = slog.Default()
	}
	return &EventListener{
		databaseURL: databaseURL,
		hub:         hub,
		logger:      logger,
		readyCh:     make(chan struct{}),
	}
}

// Ready returns a channel closed once the listener has executed its initial LISTEN.
func (l *EventListener) Ready() <-chan struct{} {
	return l.readyCh
}

// ParseWakeupPayload strictly validates a versioned wakeup JSON payload
// containing either a non-empty list of 32-char hex routing keys or all:true.
func ParseWakeupPayload(payload string) (all bool, keys []string, ok bool) {
	decoder := json.NewDecoder(strings.NewReader(payload))

	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return false, nil, false
	}

	var seenVersion, seenKeys, seenAll bool
	for decoder.More() {
		token, err = decoder.Token()
		if err != nil {
			return false, nil, false
		}
		name, valid := token.(string)
		if !valid {
			return false, nil, false
		}
		switch name {
		case "v":
			if seenVersion {
				return false, nil, false
			}
			seenVersion = true
			var version int
			if err := decoder.Decode(&version); err != nil || version != 1 {
				return false, nil, false
			}
		case "keys":
			if seenKeys || seenAll {
				return false, nil, false
			}
			seenKeys = true
			if err := decoder.Decode(&keys); err != nil || len(keys) == 0 {
				return false, nil, false
			}
			var decoded [16]byte
			for _, key := range keys {
				if len(key) != 32 {
					return false, nil, false
				}
				if _, err := hex.Decode(decoded[:], []byte(key)); err != nil {
					return false, nil, false
				}
			}
		case "all":
			if seenAll || seenKeys {
				return false, nil, false
			}
			seenAll = true
			if err := decoder.Decode(&all); err != nil || !all {
				return false, nil, false
			}
		default:
			return false, nil, false
		}
	}

	token, err = decoder.Token()
	if err != nil || token != json.Delim('}') {
		return false, nil, false
	}
	if _, err := decoder.Token(); err != io.EOF {
		return false, nil, false
	}
	if !seenVersion || (!seenKeys && !seenAll) {
		return false, nil, false
	}
	return all, keys, true
}

// Run maintains one dedicated session-mode LISTEN connection until ctx cancels.
func (l *EventListener) Run(ctx context.Context) {
	if !l.running.CompareAndSwap(false, true) {
		return
	}
	defer l.running.Store(false)

	if l.hub == nil {
		l.logger.Warn("synchro wakeup listener has no event hub")
		return
	}

	backoff := wakeupMinBackoff
	for ctx.Err() == nil {
		connectedDuration, err := l.runSession(ctx)
		if ctx.Err() != nil {
			return
		}
		if connectedDuration >= wakeupMaxBackoff {
			backoff = wakeupMinBackoff
		}
		delay := wakeupJitter(backoff)
		l.logger.Warn(
			"synchro wakeup listener disconnected",
			"channel", wakeupChannel,
			"error", err,
			"retry_after", delay,
		)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, wakeupMaxBackoff)
	}
}

func (l *EventListener) runSession(ctx context.Context) (time.Duration, error) {
	setupCtx, cancelSetup := context.WithTimeout(ctx, wakeupSetupTimeout)
	defer cancelSetup()

	conn, err := pgx.Connect(setupCtx, l.databaseURL)
	if err != nil {
		return 0, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), wakeupCloseTimeout)
		defer cancel()
		if err := conn.Close(closeCtx); err != nil && ctx.Err() == nil {
			l.logger.Warn("synchro wakeup connection close failed", "channel", wakeupChannel, "error", err)
		}
	}()

	if _, err := conn.Exec(setupCtx, "LISTEN "+wakeupChannel); err != nil {
		return 0, fmt.Errorf("listen on %s: %w", wakeupChannel, err)
	}
	cancelSetup()

	connectedAt := time.Now()
	// LISTEN is active before signaling readiness and notifying subscribers so
	// concurrent changes stay queued on this dedicated connection.
	l.readyOnce.Do(func() { close(l.readyCh) })
	l.hub.NotifyAll()

	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return time.Since(connectedAt), fmt.Errorf("wait for PostgreSQL notification: %w", err)
		}
		if notification == nil {
			return time.Since(connectedAt), errors.New("PostgreSQL returned an empty notification")
		}
		if notification.Channel != wakeupChannel {
			continue
		}
		all, keys, ok := ParseWakeupPayload(notification.Payload)
		if !ok {
			continue
		}
		if all {
			l.hub.NotifyAll()
			continue
		}
		l.hub.NotifyKeys(keys)
	}
}

func wakeupJitter(base time.Duration) time.Duration {
	lower := max(wakeupMinBackoff, base-base/5)
	upper := min(wakeupMaxBackoff, base+base/5)
	if upper <= lower {
		return lower
	}
	return lower + time.Duration(rand.Int64N(int64(upper-lower)+1))
}
