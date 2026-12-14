package stats

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/features/stats"
)

const (
	localhostIPv4 = "127.0.0.1"
	localhostIPv6 = "[::1]"
)

type ipEntry struct {
	refCount int
	lastSeen int64
}

// OnlineMap is a refcount-based implementation of stats.OnlineMap.
// IPs are tracked by reference counting: AddIP increments, RemoveIP decrements.
// An IP is removed from the map when its reference count reaches zero.
type OnlineMap struct {
	sessions map[uint64]*stats.Session
	entries  map[string]ipEntry
	access   sync.Mutex
	count    atomic.Int64
}

// NewOnlineMap creates a new OnlineMap instance.
func NewOnlineMap() *OnlineMap {
	return &OnlineMap{
		entries: make(map[string]ipEntry),
	}
}

// AddIP implements stats.OnlineMap.
func (om *OnlineMap) AddIP(ip string) {
	if ip == localhostIPv4 || ip == localhostIPv6 {
		return
	}
	now := time.Now().Unix()
	om.access.Lock()
	defer om.access.Unlock()
	om.addLocked(ip, now)
}

func (om *OnlineMap) addLocked(ip string, now int64) {
	if e, ok := om.entries[ip]; ok {
		e.refCount++
		e.lastSeen = now
		om.entries[ip] = e
	} else {
		om.entries[ip] = ipEntry{
			refCount: 1,
			lastSeen: now,
		}
		om.count.Add(1)
	}
}

// RemoveIP implements stats.OnlineMap.
func (om *OnlineMap) RemoveIP(ip string) {
	om.access.Lock()
	defer om.access.Unlock()
	om.removeLocked(ip)
}

func (om *OnlineMap) removeLocked(ip string) {
	e, ok := om.entries[ip]
	if !ok {
		return
	}
	e.refCount--
	if e.refCount <= 0 {
		delete(om.entries, ip)
		om.count.Add(-1)
	} else {
		om.entries[ip] = e
	}
}

// Count implements stats.OnlineMap.
func (om *OnlineMap) Count() int {
	return int(om.count.Load())
}

// ForEach calls fn for each online IP. If fn returns false, iteration stops.
func (om *OnlineMap) ForEach(fn func(string, int64) bool) {
	om.access.Lock()
	defer om.access.Unlock()
	for ip, e := range om.entries {
		if !fn(ip, e.lastSeen) {
			break
		}
	}
}

var nextSession atomic.Uint64

// BeginSession updates both views under the same lock. No per-flow polling.
func (om *OnlineMap) BeginSession(ctx context.Context, ip string) *stats.Session {
	if ip == localhostIPv4 || ip == localhostIPv6 || ip == "::1" {
		return nil
	}
	s := &stats.Session{ID: nextSession.Add(1), IP: ip, ConnectedAt: time.Now().Unix()}
	om.access.Lock()
	if om.sessions == nil {
		om.sessions = make(map[uint64]*stats.Session)
	}
	om.sessions[s.ID] = s
	om.addLocked(ip, s.ConnectedAt)
	om.access.Unlock()
	context.AfterFunc(ctx, func() {
		om.access.Lock()
		delete(om.sessions, s.ID)
		om.removeLocked(ip)
		om.access.Unlock()
	})
	return s
}

func (om *OnlineMap) Sessions() []*stats.Session {
	om.access.Lock()
	defer om.access.Unlock()
	out := make([]*stats.Session, 0, len(om.sessions))
	for _, s := range om.sessions {
		out = append(out, s)
	}
	return out
}
