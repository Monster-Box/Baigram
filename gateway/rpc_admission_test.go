package gateway

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestRPCBusyRejectionUsesOfficialError(t *testing.T) {
	key := make([]byte, 256)
	for i := range key {
		key[i] = byte(i)
	}
	info := &mtp.AuthKeyInfo{AuthKey: key, AuthKeyID: 4242}
	sess := mtp.NewSession(info)
	c := createConnectionState(context.Background(), 1, stubWire{}, 4)
	c.setCodec(stubCodec{})
	defer c.Close()

	d := &v1Dispatch{
		metrics:     NewMetrics(),
		log:         slog.Default(),
		authPending: make(map[int64]int),
	}
	job := rpcJob{sess: sess, env: &mtp.Envelope{SessionID: 7}, msgID: 99, ctor: 0x1234}
	d.rejectRPC(c, job)

	select {
	case it := <-c.q:
		defer it.release()
		plain, err := mtp.DecryptData(key, it.payload, mtp.SideServer)
		if err != nil {
			t.Fatalf("decrypt rejection: %v", err)
		}
		if !bytes.Contains(plain, []byte("WORKER_BUSY_TOO_LONG_RETRY")) {
			t.Fatalf("rejection body does not carry WORKER_BUSY_TOO_LONG_RETRY: %x", plain)
		}
	case <-time.After(time.Second):
		t.Fatal("no rejection frame queued")
	}
}

func TestPerAuthPendingCap(t *testing.T) {
	d := &v1Dispatch{authPending: make(map[int64]int)}
	for i := 0; i < maxPendingPerAuth; i++ {
		if !d.reserveAuthPending(7) {
			t.Fatalf("reserve %d rejected before cap", i)
		}
	}
	if d.reserveAuthPending(7) {
		t.Fatal("reserve above cap must be rejected")
	}
	d.releaseAuthPending(7)
	if !d.reserveAuthPending(7) {
		t.Fatal("reserve after release must succeed")
	}
}

func TestBulkSchedulerIsolationAndSharedBudget(t *testing.T) {
	d := newV1Dispatch(nil, mtp.NewSessionManager(), nil, nil, context.Background(), slog.Default())
	if d.bulkSched == nil {
		t.Fatal("bulk scheduler not initialized")
	}
	if d.bulkSched.workers != defaultRPCBulkWorkers {
		t.Fatalf("bulk workers = %d, want %d", d.bulkSched.workers, defaultRPCBulkWorkers)
	}
	if d.sched.workers != defaultRPCWorkers {
		t.Fatalf("normal workers = %d, want %d", d.sched.workers, defaultRPCWorkers)
	}
	if d.sched.budget != d.bulkSched.budget {
		t.Fatal("normal and bulk schedulers must share one global byte budget")
	}
	if !d.sched.reserveBytes(defaultRPCGlobalBytes) {
		t.Fatal("reserving full budget should succeed")
	}
	if d.bulkSched.reserveBytes(1) {
		t.Fatal("bulk scheduler must see the same exhausted global budget")
	}
	d.sched.releaseBytes(defaultRPCGlobalBytes)
}

func TestCloseRPCReleasesDroppedAuthPending(t *testing.T) {
	d := &v1Dispatch{metrics: NewMetrics(), log: slog.Default(), authPending: make(map[int64]int)}
	s := newRPCScheduler(context.Background(), 1, 1<<20, nil, func(context.Context, *Conn, rpcJob) {})
	c := createConnectionState(context.Background(), 3, stubWire{}, 8)
	c.setCodec(stubCodec{})
	c.setSchedulers(s, nil, d.dropRPCJob)
	defer c.Close()

	key := make([]byte, 256)
	sess := mtp.NewSession(&mtp.AuthKeyInfo{AuthKey: key, AuthKeyID: 77})
	for i := int64(0); i < 2; i++ {
		if !d.reserveAuthPending(77) {
			t.Fatalf("reserve %d rejected", i)
		}
		job := rpcJob{
			sess: sess, env: &mtp.Envelope{SessionID: 1}, msgID: i + 1,
			authKey: 77, counted: true, sched: s, body: []byte{1},
		}
		if _, ok, closed := c.pushRPC(job, 1); !ok || closed {
			t.Fatalf("pushRPC(%d) = ok=%v closed=%v", i, ok, closed)
		}
	}
	c.closeRPC()

	d.authPendingMu.Lock()
	defer d.authPendingMu.Unlock()
	if n := d.authPending[77]; n != 0 {
		t.Fatalf("authPending[77] = %d, want 0 after closeRPC dropped queued jobs", n)
	}
}
