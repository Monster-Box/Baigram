package gateway

import (
	"container/list"
	"context"
	"errors"
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/Monster-Box/Baigram/mtp"
)

const (
	defaultControlQueue  = 32
	defaultBulkFileQueue = 16

	defaultOutboundBulkBytes    = 512 << 20
	defaultOutboundControlBytes = 64 << 20
	maxConnBulkBytes            = 32 << 20
	maxConnControlBytes         = 4 << 20
)

type outLane uint8

const (
	// laneBulk is ordinary traffic (rpc results, updates, acks).
	laneBulk outLane = iota
	laneControl
	// laneFile is upload.getFile payloads; isolated so large chunks never
	// delay ordinary/control frames behind them.
	laneFile
)

type outboundBudget struct {
	mu         sync.Mutex
	bulk       int64
	control    int64
	maxBulk    int64
	maxControl int64
}

func newOutboundBudget(bulk, control int64) *outboundBudget {
	if bulk <= 0 {
		bulk = defaultOutboundBulkBytes
	}
	if control <= 0 {
		control = defaultOutboundControlBytes
	}
	return &outboundBudget{maxBulk: bulk, maxControl: control}
}

func (b *outboundBudget) reserve(lane outLane, n int64) bool {
	if b == nil || n <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if lane == laneControl {
		if b.control+n > b.maxControl {
			return false
		}
		b.control += n
		return true
	}
	if b.bulk+n > b.maxBulk {
		return false
	}
	b.bulk += n
	return true
}

func (b *outboundBudget) release(lane outLane, n int64) {
	if b == nil || n <= 0 {
		return
	}
	b.mu.Lock()
	if lane == laneControl {
		b.control -= n
		if b.control < 0 {
			b.control = 0
		}
	} else {
		b.bulk -= n
		if b.bulk < 0 {
			b.bulk = 0
		}
	}
	b.mu.Unlock()
}

// outItem is one unit of writer work. Items are pooled and queued by pointer,
// so an idle connection only pays for pointer slots (reference: 128+32+16).
type outItem struct {
	payload []byte //plain tl body or an already encrypted frame
	ack     bool
	token   uint32
	conn    *Conn
	budget  *outboundBudget
	lane    outLane
	size    int64
	once    sync.Once
}

var outItemPool = sync.Pool{New: func() any { return new(outItem) }}

func acquireOutItem() *outItem {
	it := outItemPool.Get().(*outItem)
	*it = outItem{}
	return it
}

func (it *outItem) release() {
	if it == nil {
		return
	}
	it.once.Do(func() {
		if it.budget != nil {
			it.budget.release(it.lane, it.size)
		}
		if it.conn != nil {
			it.conn.releaseOutBytes(it.lane, it.size)
		}
	})
	*it = outItem{}
	outItemPool.Put(it)
}

// wire hides the tcp/ws
type wire interface {
	Reader() mtp.CodecReader
	//WaitMore
	WaitMore() error
	//write commits
	Write(b []byte) error
	Close() error
	RemoteAddr() net.Addr
	Kind() string
}

var (
	//ErrConnectionClosed send after close
	ErrConnectionClosed = errors.New("gateway: connection closed")
	//ErrSendQueueFull slow client
	ErrSendQueueFull = errors.New("gateway: outbound queue full")

	errWSBinaryOnly = errors.New("gateway: websocket expects binary messages")
	errWSBufferFull = errors.New("gateway: websocket buffered bytes limit exceeded")
)

type Conn struct {
	id    uint64
	w     wire
	codec mtp.TransportCodec

	//标记本连接已收到过加密帧
	encryptedFrame atomic.Bool

	// proto is set once after transport detection, read by logs.
	proto atomic.Value //string

	q     chan *outItem
	ctrlQ chan *outItem
	bulkQ chan *outItem
	done  chan struct{}
	once  sync.Once
	wDone chan struct{}
	//writeMu serializes codec state
	writeMu sync.Mutex
	// plainBuf is reused by inbound decryption on the single reader goroutine.
	plainBuf []byte

	outMu     sync.Mutex
	outClosed bool
	outBudget *outboundBudget
	outBulk   atomic.Int64
	outCtrl   atomic.Int64
	metrics   *Metrics

	sentMu    sync.Mutex
	sent      map[int64]*sentFrame
	sentOrder *list.List
	sentBytes int64

	rpcMu      sync.Mutex
	rpcQueue   []rpcJob
	rpcQueued  int64
	rpcRunning bool
	rpcClosed  bool
	rpcSched   *rpcScheduler
	bulkSched  *rpcScheduler
	// rpcDropJob releases per-job admission resources when closeRPC discards
	// queued jobs without running them.
	rpcDropJob func(rpcJob)

	rpcCtx    context.Context
	rpcCancel context.CancelFunc

	limitIP        string
	limitToken     string
	lastLimitRenew atomic.Int64

	// handshake abuse counters, only the reader goroutine touches them
	hsStart atomic.Int64
	hsPQ    atomic.Int32
	hsDH    atomic.Int32
	//fix: set_client_DH_params also spends CPU
	hsDHFin atomic.Int32
	//bounded client compat handshake frame
	hsCompat atomic.Int32
	//cap successful handshakes per connection
	hsDone atomic.Int32

	sessionCreated atomic.Bool
	ownerKey       sessionKey
	ownerSessionID atomic.Int64
	ownerSet       atomic.Bool
	indexedUser    atomic.Int64
	serveDone      chan struct{}
}

func createConnectionState(ctx context.Context, id uint64, w wire, queueSize int) *Conn {
	if queueSize <= 0 {
		queueSize = defaultOutboundQueue
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rpcCtx, rpcCancel := context.WithCancel(ctx)
	c := &Conn{
		id:        id,
		w:         w,
		q:         make(chan *outItem, queueSize),
		ctrlQ:     make(chan *outItem, defaultControlQueue),
		bulkQ:     make(chan *outItem, defaultBulkFileQueue),
		rpcCtx:    rpcCtx,
		rpcCancel: rpcCancel,
		metrics:   NewMetrics(),
		done:      make(chan struct{}),
		wDone:     make(chan struct{}),
		serveDone: make(chan struct{}),
	}
	c.proto.Store("")
	return c
}

// setCodec must happen before any Send, on the reader goroutine
func (c *Conn) setCodec(codec mtp.TransportCodec) {
	c.codec = codec
	c.proto.Store(codec.Protocol())
}

// markNewSessionSent is one-shot per connection
func (c *Conn) markNewSessionSent() bool {
	return c.sessionCreated.CompareAndSwap(false, true)
}

func (c *Conn) ID() uint64           { return c.id }
func (c *Conn) RemoteAddr() net.Addr { return c.w.RemoteAddr() }
func (c *Conn) Kind() string         { return c.w.Kind() }

func (c *Conn) Protocol() string {
	s, _ := c.proto.Load().(string)
	return s
}

// queues a payload on the ordinary lane
func (c *Conn) Send(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	it := acquireOutItem()
	it.payload = payload
	return c.enqueue(c.q, laneBulk, it, int64(len(payload)))
}

func (c *Conn) SendControl(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	it := acquireOutItem()
	it.payload = payload
	return c.enqueue(c.ctrlQ, laneControl, it, int64(len(payload)))
}

// SendBulk queues a large file chunk on the isolated bulk lane.
func (c *Conn) SendBulk(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	it := acquireOutItem()
	it.payload = payload
	return c.enqueue(c.bulkQ, laneFile, it, int64(len(payload)))
}

// queue a transport level quick ack.
func (c *Conn) QueueQuickAck(token uint32) error {
	it := acquireOutItem()
	it.ack = true
	it.token = token
	return c.enqueue(c.ctrlQ, laneControl, it, 4)
}

func (c *Conn) enqueue(q chan *outItem, lane outLane, it *outItem, size int64) error {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	if c.outClosed {
		it.release()
		return ErrConnectionClosed
	}
	if !c.reserveOutBytes(lane, size) {
		c.metrics.OutboundBudget.Add(1)
		it.release()
		return ErrSendQueueFull
	}
	if !c.outBudget.reserve(lane, size) {
		c.metrics.OutboundBudget.Add(1)
		c.releaseOutBytes(lane, size)
		it.release()
		return ErrSendQueueFull
	}
	it.conn = c
	it.budget = c.outBudget
	it.lane = lane
	it.size = size
	select {
	case q <- it:
		return nil
	default:
		c.metrics.OutboundQueueFull.Add(1)
		it.release()
		return ErrSendQueueFull
	}
}

func (c *Conn) reserveOutBytes(lane outLane, n int64) bool {
	if n <= 0 {
		return true
	}
	if lane == laneControl {
		if c.outCtrl.Add(n) > maxConnControlBytes {
			c.outCtrl.Add(-n)
			return false
		}
		return true
	}
	if c.outBulk.Add(n) > maxConnBulkBytes {
		c.outBulk.Add(-n)
		return false
	}
	return true
}

func (c *Conn) releaseOutBytes(lane outLane, n int64) {
	if n <= 0 {
		return
	}
	if lane == laneControl {
		c.outCtrl.Add(-n)
		return
	}
	c.outBulk.Add(-n)
}

// outboundScratchPool bounds reusable encode buffers server-wide instead of
// pinning one large buffer per connection (reference: shared scratch pool with
// a 256 idle ceiling and large-frame drop on release).
const (
	maxIdleOutboundScratch     = 256
	maxRetainedOutboundScratch = 2 << 20
)

var outboundScratchPool = make(chan []byte, maxIdleOutboundScratch)

func acquireOutboundScratch() []byte {
	select {
	case b := <-outboundScratchPool:
		return b[:0]
	default:
		return nil
	}
}

func releaseOutboundScratch(b []byte) {
	if cap(b) == 0 || cap(b) > maxRetainedOutboundScratch {
		return
	}
	select {
	case outboundScratchPool <- b[:0]:
	default:
	}
}

// popReady drains higher-priority lanes without blocking:
// control > ordinary > bulk file chunks.
func (c *Conn) popReady() *outItem {
	select {
	case it := <-c.ctrlQ:
		return it
	default:
	}
	select {
	case it := <-c.q:
		return it
	default:
	}
	select {
	case it := <-c.bulkQ:
		return it
	default:
	}
	return nil
}

func (c *Conn) writeLoop() {
	defer close(c.wDone)
	defer func() {
		if r := recover(); r != nil {
			slog.Error("gateway: writer panic",
				"conn", c.id, "panic", r, "stack", string(debug.Stack()))
			_ = c.Close()
		}
	}()
	for {
		if it := c.popReady(); it != nil {
			if err := c.writeItem(it); err != nil {
				_ = c.Close()
				return
			}
			continue
		}
		select {
		case <-c.done:
			return
		case it := <-c.ctrlQ:
			if err := c.writeItem(it); err != nil {
				_ = c.Close()
				return
			}
		case it := <-c.q:
			if err := c.writeItem(it); err != nil {
				_ = c.Close()
				return
			}
		case it := <-c.bulkQ:
			if err := c.writeItem(it); err != nil {
				_ = c.Close()
				return
			}
		}
	}
}

func (c *Conn) writeItem(it *outItem) error {
	defer it.release()
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	var b []byte
	if it.ack {
		qa, ok := c.codec.(mtp.QuickAcker)
		if !ok {
			return nil
		}
		raw := qa.QuickAckResponse(it.token)
		b = raw[:]
	} else {
		if c.codec == nil {
			return ErrConnectionClosed
		}
		var enc []byte
		var err error
		if ei, ok := c.codec.(interface {
			EncodeInto([]byte, []byte) ([]byte, error)
		}); ok {
			scratch := acquireOutboundScratch()
			enc, err = ei.EncodeInto(it.payload, scratch)
			if err == nil {
				defer releaseOutboundScratch(enc)
			} else if scratch != nil {
				releaseOutboundScratch(scratch)
			}
		} else {
			enc, err = c.codec.Encode(it.payload)
		}
		if err != nil {
			return err
		}
		b = enc
	}
	if len(b) == 0 {
		return nil
	}
	err := c.w.Write(b)
	slog.Debug("gateway: write", "conn", c.id, "ack", it.ack, "bytes", len(b), "err", err)
	return err
}

// writes a bare protocol error synchronously
func (c *Conn) SendTerminal(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	if c.codec == nil {
		_ = c.Close()
		return ErrConnectionClosed
	}
	c.writeMu.Lock()
	enc, err := c.codec.Encode(payload)
	if err == nil {
		err = c.w.Write(enc)
	}
	c.writeMu.Unlock()
	_ = c.Close()
	return err
}

// idempotent and unblocks both loop
func (c *Conn) Close() error {
	var err error
	c.once.Do(func() {
		if c.rpcCancel != nil {
			c.rpcCancel()
		}
		c.closeRPC()
		c.outMu.Lock()
		c.outClosed = true
		close(c.done)
		c.drainOutLocked(c.q)
		c.drainOutLocked(c.ctrlQ)
		c.drainOutLocked(c.bulkQ)
		c.outMu.Unlock()
		c.sentMu.Lock()
		c.sent = nil
		c.sentOrder = nil
		c.sentBytes = 0
		c.sentMu.Unlock()
		err = c.w.Close()
	})
	return err
}

func (c *Conn) drainOutLocked(q chan *outItem) {
	for {
		select {
		case it := <-q:
			it.release()
		default:
			return
		}
	}
}
