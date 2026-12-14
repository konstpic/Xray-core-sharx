package stats

import (
	"context"
	"sync/atomic"
	"time"
)

// SessionMap is an optional extension. Standard OnlineMap implementations still work.
type SessionMap interface {
	BeginSession(context.Context, string) *Session
	Sessions() []*Session
}

// Session represents one authenticated dispatch, not a physical device.
type Session struct {
	ID              uint64
	IP              string
	ConnectedAt     int64
	LastActivity    atomic.Int64
	Up, Down        atomic.Int64
	DownlinkPending atomic.Bool
}

// Meter keeps the standard user counter, including zero-copy accounting.
func (s *Session) Meter(base Counter, uplink bool) Counter {
	bytes := &s.Down
	if uplink {
		bytes = &s.Up
	}
	return &sessionMeter{Counter: base, bytes: bytes, activity: &s.LastActivity, session: s, uplink: uplink}
}

type sessionMeter struct {
	Counter
	bytes, activity *atomic.Int64
	session         *Session
	uplink          bool
}

// SetSplicing marks a pending downlink count until TCPConn.ReadFrom returns.
func (m *sessionMeter) SetSplicing(active bool) {
	if !m.uplink {
		m.session.DownlinkPending.Store(active)
	}
}

func (m *sessionMeter) Add(n int64) int64 {
	v := m.bytes.Add(n)
	if n > 0 {
		now := time.Now().Unix()
		for old := m.activity.Load(); now > old; old = m.activity.Load() {
			if m.activity.CompareAndSwap(old, now) {
				break
			}
		}
	}
	if m.Counter != nil {
		return m.Counter.Add(n)
	}
	return v
}

func (m *sessionMeter) Value() int64 {
	if m.Counter != nil {
		return m.Counter.Value()
	}
	return m.bytes.Load()
}

func (m *sessionMeter) Set(n int64) int64 {
	if m.Counter != nil {
		return m.Counter.Set(n)
	}
	return m.bytes.Swap(n)
}
