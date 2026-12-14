package command

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/app/stats/command/sharx"
	feature "github.com/xtls/xray-core/features/stats"
)

func TestSessionIsolationAndCleanup(t *testing.T) {
	m, err := stats.NewManager(context.Background(), &stats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	api := sessionServer{manager: m}
	get := func(user string) []*sharx.Session {
		r, err := api.ListSessions(context.Background(), &sharx.ListRequest{Email: user})
		if err != nil {
			t.Fatal(err)
		}
		return r.Sessions
	}
	om, err := m.GetOrRegisterOnlineMap("user>>>a>>>online")
	if err != nil {
		t.Fatal(err)
	}
	sessions := om.(feature.SessionMap)
	c1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	c2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	first := sessions.BeginSession(c1, "192.0.2.1")
	second := sessions.BeginSession(c2, "192.0.2.1")
	if first.ID == second.ID || om.Count() != 1 || len(get("a")) != 2 || len(get("b")) != 0 {
		t.Fatal("incorrect user or IP scope")
	}
	total := new(stats.Counter)
	up := second.Meter(total, true)
	down := second.Meter(nil, false)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				up.Add(3)
				down.Add(2)
			}
		}()
	}
	for i := 0; i < 10; i++ {
		get("a")
	}
	wg.Wait()
	wait := func(n int) {
		t.Helper()
		until := time.Now().Add(2 * time.Second)
		for len(get("a")) != n {
			if time.Now().After(until) {
				t.Fatal("session cleanup")
			}
			time.Sleep(time.Millisecond)
		}
	}
	cancel1()
	wait(1)
	row := get("a")[0]
	if row.Id != second.ID || row.Uplink != 1200 || row.Downlink != 800 || row.LastActivity < row.ConnectedAt || total.Value() != 1200 || om.Count() != 1 {
		t.Fatal(row)
	}
	cancel2()
	wait(0)
	if om.Count() != 0 {
		t.Fatal("leaked IP")
	}
}
