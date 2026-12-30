package rpc

import (
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
)

type pushProbe struct{ n int }

func (p *pushProbe) Encode(*bin.Buffer) error { return nil }
func (p *pushProbe) Decode(*bin.Buffer) error { return nil }

func TestAsyncPushPerUserFIFO(t *testing.T) {
	var mu sync.Mutex
	var got []int
	d := &Dispatcher{log: slog.Default()}
	d.push = func(userID int64, obj bin.Object) int {
		mu.Lock()
		if probe, ok := obj.(*pushProbe); ok {
			got = append(got, probe.n)
		}
		mu.Unlock()
		return 1
	}
	d.SetAsyncPush(true)

	const total = 200
	for i := 0; i < total; i++ {
		d.pushToUserAsync(42, &pushProbe{n: i})
	}
	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == total
	})
	mu.Lock()
	defer mu.Unlock()
	for i, n := range got {
		if n != i {
			t.Fatalf("push order[%d] = %d, want %d", i, n, i)
		}
	}
}

func TestAsyncPushDisabledIsSynchronous(t *testing.T) {
	d := &Dispatcher{log: slog.Default()}
	called := false
	d.push = func(userID int64, obj bin.Object) int {
		called = true
		return 1
	}
	d.pushToUserAsync(1, &pushProbe{})
	if !called {
		t.Fatal("disabled async push must call synchronously")
	}
}
