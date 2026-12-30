package gateway

import (
	"container/list"
	"context"
	"log/slog"
	"sync"
)

const (
	defaultRPCWorkers     = 256
	defaultRPCBulkWorkers = 128
	defaultRPCGlobalBytes = 512 << 20
	maxQueuedRPCJobs      = 64
)

// rpcBudget is the shared inbound request-byte budget across the ordinary and
// bulk schedulers (reference: one global 512MB ceiling).
type rpcBudget struct {
	mu    sync.Mutex
	bytes int64
	max   int64
}

func newRPCBudget(max int64) *rpcBudget {
	if max <= 0 {
		max = defaultRPCGlobalBytes
	}
	return &rpcBudget{max: max}
}

func (b *rpcBudget) reserve(n int64) bool {
	if b == nil || n <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.bytes+n > b.max {
		return false
	}
	b.bytes += n
	return true
}

func (b *rpcBudget) release(n int64) {
	if b == nil || n <= 0 {
		return
	}
	b.mu.Lock()
	b.bytes -= n
	if b.bytes < 0 {
		b.bytes = 0
	}
	b.mu.Unlock()
}

type rpcScheduler struct {
	ctx     context.Context
	log     *slog.Logger
	workers int
	budget  *rpcBudget
	run     func(context.Context, *Conn, rpcJob)

	once sync.Once

	readyMu    sync.Mutex
	ready      *list.List
	readyIndex map[*Conn]*list.Element
	wake       chan struct{}
}

func newRPCScheduler(ctx context.Context, workers int, maxBytes int64, log *slog.Logger, run func(context.Context, *Conn, rpcJob)) *rpcScheduler {
	return newRPCSchedulerWithBudget(ctx, workers, newRPCBudget(maxBytes), log, run)
}

func newRPCSchedulerWithBudget(ctx context.Context, workers int, budget *rpcBudget, log *slog.Logger, run func(context.Context, *Conn, rpcJob)) *rpcScheduler {
	if ctx == nil {
		ctx = context.Background()
	}
	if workers <= 0 {
		workers = defaultRPCWorkers
	}
	if log == nil {
		log = slog.Default()
	}
	return &rpcScheduler{
		ctx:        ctx,
		log:        log,
		workers:    workers,
		budget:     budget,
		run:        run,
		ready:      list.New(),
		readyIndex: make(map[*Conn]*list.Element),
		wake:       make(chan struct{}, 1),
	}
}

func (s *rpcScheduler) ensureStarted() {
	s.once.Do(func() {
		for i := 0; i < s.workers; i++ {
			go s.worker()
		}
	})
}

func (s *rpcScheduler) enqueue(c *Conn) {
	s.readyMu.Lock()
	if _, ok := s.readyIndex[c]; !ok {
		s.readyIndex[c] = s.ready.PushBack(c)
	}
	s.readyMu.Unlock()
	s.signal()
}

func (s *rpcScheduler) remove(c *Conn) {
	s.readyMu.Lock()
	if el, ok := s.readyIndex[c]; ok {
		s.ready.Remove(el)
		delete(s.readyIndex, c)
	}
	s.readyMu.Unlock()
}

func (s *rpcScheduler) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *rpcScheduler) next() *Conn {
	for {
		s.readyMu.Lock()
		el := s.ready.Front()
		if el != nil {
			c := el.Value.(*Conn)
			s.ready.Remove(el)
			delete(s.readyIndex, c)
			s.readyMu.Unlock()
			return c
		}
		s.readyMu.Unlock()

		select {
		case <-s.wake:
		case <-s.ctx.Done():
			return nil
		}
	}
}

func (s *rpcScheduler) worker() {
	for {
		c := s.next()
		if c == nil {
			return
		}
		job, ok := c.takeJob()
		if !ok {
			continue
		}
		s.runJob(c, job)
	}
}

func (s *rpcScheduler) runJob(c *Conn, job rpcJob) {
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("rpc: scheduler panic", "conn", c.ID(), "panic", r)
		}
		s.releaseBytes(int64(len(job.body)))
		c.finishJob()
	}()
	ctx := c.rpcCtx
	if ctx == nil {
		ctx = s.ctx
	}
	s.run(ctx, c, job)
}

func (s *rpcScheduler) reserveBytes(n int64) bool { return s.budget.reserve(n) }

func (s *rpcScheduler) releaseBytes(n int64) { s.budget.release(n) }

func (c *Conn) setScheduler(s *rpcScheduler) {
	c.rpcMu.Lock()
	c.rpcSched = s
	c.rpcMu.Unlock()
}

func (c *Conn) setSchedulers(normal, bulk *rpcScheduler, dropJob func(rpcJob)) {
	c.rpcMu.Lock()
	c.rpcSched = normal
	c.bulkSched = bulk
	c.rpcDropJob = dropJob
	c.rpcMu.Unlock()
}

func (c *Conn) pushRPC(job rpcJob, n int64) (schedule, ok, closed bool) {
	c.rpcMu.Lock()
	defer c.rpcMu.Unlock()
	if c.rpcClosed {
		return false, false, true
	}
	if c.rpcQueued+n > maxQueuedRPCBytes || len(c.rpcQueue) >= maxQueuedRPCJobs {
		return false, false, false
	}
	if job.sched == nil {
		job.sched = c.rpcSched
	}
	c.rpcQueue = append(c.rpcQueue, job)
	c.rpcQueued += n
	return !c.rpcRunning, true, false
}

func (c *Conn) takeJob() (rpcJob, bool) {
	c.rpcMu.Lock()
	defer c.rpcMu.Unlock()
	if c.rpcClosed || c.rpcRunning || len(c.rpcQueue) == 0 {
		return rpcJob{}, false
	}
	job := c.rpcQueue[0]
	c.rpcQueue = c.rpcQueue[1:]
	if len(c.rpcQueue) == 0 {
		c.rpcQueue = nil
	}
	c.rpcQueued -= int64(len(job.body))
	c.rpcRunning = true
	return job, true
}

func (c *Conn) finishJob() {
	c.rpcMu.Lock()
	c.rpcRunning = false
	var next *rpcScheduler
	if !c.rpcClosed && len(c.rpcQueue) > 0 {
		next = c.rpcQueue[0].sched
	}
	c.rpcMu.Unlock()
	if next != nil {
		next.enqueue(c)
	}
}

func (c *Conn) closeRPC() {
	c.rpcMu.Lock()
	if c.rpcClosed {
		c.rpcMu.Unlock()
		return
	}
	c.rpcClosed = true
	queued := c.rpcQueue
	c.rpcQueue = nil
	c.rpcQueued = 0
	s := c.rpcSched
	bulk := c.bulkSched
	dropJob := c.rpcDropJob
	c.rpcMu.Unlock()

	for _, job := range queued {
		job.sess.AbortRPC(job.env.SessionID, job.msgID)
		if job.sched != nil {
			job.sched.releaseBytes(int64(len(job.body)))
		} else if s != nil {
			s.releaseBytes(int64(len(job.body)))
		}
		if dropJob != nil && job.counted {
			dropJob(job)
		}
	}
	if s != nil {
		s.remove(c)
	}
	if bulk != nil {
		bulk.remove(c)
	}
}
