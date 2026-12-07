package gateway

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestRPCSchedulerSerialPerConnFIFO(t *testing.T) {
	var mu sync.Mutex
	var order []int64
	active := 0
	maxActive := 0
	run := func(ctx context.Context, c *Conn, job rpcJob) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		order = append(order, job.msgID)
		active--
		mu.Unlock()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := newRPCScheduler(ctx, 4, 1<<20, nil, run)
	c := createConnectionState(ctx, 1, stubWire{}, 8)
	c.setScheduler(s)
	defer c.Close()

	for i := int64(0); i < 8; i++ {
		job := rpcJob{sess: &mtp.Session{}, env: &mtp.Envelope{}, msgID: i, body: []byte{byte(i)}}
		schedule, ok, closed := c.pushRPC(job, 1)
		if !ok || closed {
			t.Fatalf("pushRPC(%d) = ok=%v closed=%v", i, ok, closed)
		}
		if schedule {
			s.ensureStarted()
			s.enqueue(c)
		}
	}

	waitFor(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(order) == 8
	})
	mu.Lock()
	defer mu.Unlock()
	if maxActive != 1 {
		t.Fatalf("max active = %d, want 1", maxActive)
	}
	for i, id := range order {
		if id != int64(i) {
			t.Fatalf("order = %v, want FIFO", order)
		}
	}
}

func TestRPCSchedulerCloseDropsQueued(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var mu sync.Mutex
	var ran []int64
	run := func(ctx context.Context, c *Conn, job rpcJob) {
		mu.Lock()
		ran = append(ran, job.msgID)
		mu.Unlock()
		if job.msgID == 0 {
			started <- struct{}{}
			<-release
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := newRPCScheduler(ctx, 1, 1<<20, nil, run)
	c := createConnectionState(ctx, 2, stubWire{}, 8)
	c.setScheduler(s)

	for i := int64(0); i < 2; i++ {
		job := rpcJob{sess: &mtp.Session{}, env: &mtp.Envelope{}, msgID: i, body: []byte{byte(i)}}
		schedule, ok, closed := c.pushRPC(job, 1)
		if !ok || closed {
			t.Fatalf("pushRPC(%d) = ok=%v closed=%v", i, ok, closed)
		}
		if schedule {
			s.ensureStarted()
			s.enqueue(c)
		}
	}

	<-started
	c.Close()
	close(release)
	time.Sleep(20 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(ran) != 1 || ran[0] != 0 {
		t.Fatalf("ran = %v, want only the in-flight job", ran)
	}
}

func TestRPCSchedulerGlobalByteBudget(t *testing.T) {
	s := newRPCScheduler(context.Background(), 1, 10, nil, func(context.Context, *Conn, rpcJob) {})
	if !s.reserveBytes(8) {
		t.Fatal("first reserve should succeed")
	}
	if s.reserveBytes(8) {
		t.Fatal("second reserve should exceed the budget")
	}
	s.releaseBytes(8)
	if !s.reserveBytes(8) {
		t.Fatal("reserve after release should succeed")
	}
}
