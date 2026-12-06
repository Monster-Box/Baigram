package gateway

import (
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
	defaultControlQueue = 64
	defaultRPCQueue = 32
)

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

// outItem is one unit of writer work.
type outItem struct {
	payload []byte //plain tl body or an already encrypted frame
	ack     bool
	token   uint32
}

type Conn struct {
	id    uint64
	w     wire
	codec mtp.TransportCodec

	// proto is set once after transport detection, read by logs.
	proto atomic.Value //string

	q     chan outItem
	ctrlQ chan outItem
	done  chan struct{}
	once  sync.Once
	wDone chan struct{}
	//writeMu serializes codec state
	writeMu sync.Mutex

	rpcCh     chan rpcJob
	rpcCtx    context.Context
	rpcCancel context.CancelFunc
	rpcOnce   sync.Once
	rpcQueued atomic.Int64

	limitIP        string
	limitToken     string
	lastLimitRenew atomic.Int64

	// handshake abuse counters, only the reader goroutine touches them
	hsStart atomic.Int64
	hsPQ    atomic.Int32
	hsDH    atomic.Int32
	//fix: set_client_DH_params also spends CPU
	hsDHFin atomic.Int32

	sessionCreated atomic.Bool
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
		q:         make(chan outItem, queueSize),
		ctrlQ:     make(chan outItem, defaultControlQueue),
		rpcCh:     make(chan rpcJob, defaultRPCQueue),
		rpcCtx:    rpcCtx,
		rpcCancel: rpcCancel,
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

// queues a payload
func (c *Conn) Send(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	return c.enqueue(c.q, outItem{payload: payload})
}

func (c *Conn) SendControl(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	return c.enqueue(c.ctrlQ, outItem{payload: payload})
}

// queue a transport level quick ack.
func (c *Conn) QueueQuickAck(token uint32) error {
	return c.enqueue(c.ctrlQ, outItem{ack: true, token: token})
}

func (c *Conn) enqueue(q chan outItem, it outItem) error {
	select {
	case <-c.done:
		return ErrConnectionClosed
	default:
	}
	select {
	case q <- it:
		return nil
	default:
		return ErrSendQueueFull
	}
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
		select {
		case <-c.done:
			return
		case it := <-c.ctrlQ:
			if err := c.writeItem(it); err != nil {
				_ = c.Close()
				return
			}
			continue
		default:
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
		}
	}
}

func (c *Conn) writeItem(it outItem) error {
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
		enc, err := c.codec.Encode(it.payload)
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

//writes a bare protocol error synchronously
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
		close(c.done)
		err = c.w.Close()
	})
	return err
}
