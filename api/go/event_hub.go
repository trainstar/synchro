package synchroapi

import (
	"errors"
	"sync"
)

const (
	DefaultMaxSubscribers             = 4096
	DefaultMaxSubscribersPerPrincipal = 16
)

var (
	ErrTooManySubscribers = errors.New("synchro: too many event subscribers")
	ErrHubClosed          = errors.New("synchro: event hub is closed")
)

// EventSubscriber holds registration metadata and hub-owned wakeup channels.
type EventSubscriber struct {
	ID               uint64
	UserID           string
	ClientID         string
	ClientGeneration int64

	// NotifyCh coalesces multiple pending invalidations into one wakeup.
	NotifyCh chan struct{}

	// DoneCh is closed exactly once when the subscriber is removed or the hub closes.
	DoneCh chan struct{}
}

// EventHub routes opaque wakeup keys to active SSE subscribers.
type EventHub struct {
	mu sync.RWMutex

	routing        map[string]map[uint64]*EventSubscriber
	subscribers    map[uint64]*EventSubscriber
	perPrincipal   map[string]int
	subscriberKeys map[uint64]map[string]struct{}

	nextID          uint64
	maxSubscribers  int
	maxPerPrincipal int
	closed          bool
}

// NewEventHub constructs a bounded in-memory EventHub.
func NewEventHub(maxSubscribers, maxPerPrincipal int) *EventHub {
	if maxSubscribers <= 0 {
		maxSubscribers = DefaultMaxSubscribers
	}
	if maxPerPrincipal <= 0 {
		maxPerPrincipal = DefaultMaxSubscribersPerPrincipal
	}
	return &EventHub{
		routing:         make(map[string]map[uint64]*EventSubscriber),
		subscribers:     make(map[uint64]*EventSubscriber),
		perPrincipal:    make(map[string]int),
		subscriberKeys:  make(map[uint64]map[string]struct{}),
		maxSubscribers:  maxSubscribers,
		maxPerPrincipal: maxPerPrincipal,
	}
}

// Register checks global and per-principal caps and installs routing keys.
func (h *EventHub) Register(
	userID, clientID string,
	clientGen int64,
	routingKeys []string,
) (*EventSubscriber, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil, ErrHubClosed
	}
	if len(h.subscribers) >= h.maxSubscribers || h.perPrincipal[userID] >= h.maxPerPrincipal {
		return nil, ErrTooManySubscribers
	}

	for {
		h.nextID++
		if h.nextID != 0 && h.subscribers[h.nextID] == nil {
			break
		}
	}

	sub := &EventSubscriber{
		ID:               h.nextID,
		UserID:           userID,
		ClientID:         clientID,
		ClientGeneration: clientGen,
		NotifyCh:         make(chan struct{}, 1),
		DoneCh:           make(chan struct{}),
	}
	h.subscribers[sub.ID] = sub
	h.perPrincipal[userID]++
	h.updateRoutingKeysLocked(sub, routingKeys)
	return sub, nil
}

// UpdateRoutingKeys atomically replaces a subscriber's routing keys.
func (h *EventHub) UpdateRoutingKeys(subID uint64, routingKeys []string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	sub := h.subscribers[subID]
	if sub == nil {
		return
	}
	h.updateRoutingKeysLocked(sub, routingKeys)
}

func (h *EventHub) updateRoutingKeysLocked(sub *EventSubscriber, routingKeys []string) {
	oldKeys := h.subscriberKeys[sub.ID]
	newKeys := make(map[string]struct{}, len(routingKeys))
	for _, key := range routingKeys {
		if key == "" {
			continue
		}
		newKeys[key] = struct{}{}
	}
	for key := range oldKeys {
		if _, retained := newKeys[key]; !retained {
			h.removeRoutingKeyLocked(key, sub.ID)
		}
	}
	for key := range newKeys {
		if _, exists := oldKeys[key]; exists {
			continue
		}
		members := h.routing[key]
		if members == nil {
			members = make(map[uint64]*EventSubscriber)
			h.routing[key] = members
		}
		members[sub.ID] = sub
	}
	h.subscriberKeys[sub.ID] = newKeys
}

func (h *EventHub) removeRoutingKeyLocked(key string, subID uint64) {
	members := h.routing[key]
	delete(members, subID)
	if len(members) == 0 {
		delete(h.routing, key)
	}
}

// Unregister removes a subscriber idempotently and closes its DoneCh.
func (h *EventHub) Unregister(subID uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	sub := h.subscribers[subID]
	if sub == nil {
		return
	}
	for key := range h.subscriberKeys[subID] {
		h.removeRoutingKeyLocked(key, subID)
	}
	delete(h.subscriberKeys, subID)
	delete(h.subscribers, subID)
	if h.perPrincipal[sub.UserID] <= 1 {
		delete(h.perPrincipal, sub.UserID)
	} else {
		h.perPrincipal[sub.UserID]--
	}
	close(sub.DoneCh)
}

func notifyEventSubscriber(sub *EventSubscriber) {
	select {
	case sub.NotifyCh <- struct{}{}:
	default:
	}
}

// NotifyKeys wakes each matching subscriber at most once per call.
func (h *EventHub) NotifyKeys(keys []string) {
	if len(keys) == 0 {
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.closed || len(h.subscribers) == 0 {
		return
	}
	if len(keys) == 1 {
		for _, sub := range h.routing[keys[0]] {
			notifyEventSubscriber(sub)
		}
		return
	}
	seen := make(map[uint64]struct{})
	for _, key := range keys {
		for id, sub := range h.routing[key] {
			if _, exists := seen[id]; exists {
				continue
			}
			seen[id] = struct{}{}
			notifyEventSubscriber(sub)
		}
	}
}

// NotifyAll wakes every active subscriber without blocking.
func (h *EventHub) NotifyAll() {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.closed {
		return
	}
	for _, sub := range h.subscribers {
		notifyEventSubscriber(sub)
	}
}

// ActiveCount returns the current number of registered subscribers.
func (h *EventHub) ActiveCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subscribers)
}

// Close disables new registrations and disconnects all active subscribers.
func (h *EventHub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return
	}
	h.closed = true
	for _, sub := range h.subscribers {
		close(sub.DoneCh)
	}
	clear(h.routing)
	clear(h.subscribers)
	clear(h.subscriberKeys)
	clear(h.perPrincipal)
}
