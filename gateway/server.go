// THIS FILE IS WRITE BY hy4-Flash
// WorkBuddy Free Model

package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/redis/go-redis/v9"

	"github.com/Monster-Box/Baigram/clientcompat"
	"github.com/Monster-Box/Baigram/mtp"
)

const (
	defaultIdleTimeout               = 60 * time.Second
	defaultWriteTimeout              = 10 * time.Second
	defaultInboundBudget             = 512 << 20
	defaultWSReadLimit               = 4 << 20
	defaultOutboundQueue             = 128
	defaultMaxConnsPerIP             = 4096
	defaultMaxTotalConns             = 200000
	defaultHandshakeConcurrencyLimit = 256
	limitRenewInterval               = 10 * time.Minute
	maxRetainedConnBuffer            = 2 << 20
)

// Config gateway knobs. zero values fall back to sane defaults.
type Config struct {
	TCPAddr                 string        // empty = no tcp listener
	WSSAddr                 string        // empty = no wss listener
	MetricsAddr             string        // empty = no metrics listener
	IdleTimeout             time.Duration // 60s
	WriteTimeout            time.Duration // 10s
	MaxConnsPerIP           int
	MaxTotalConns           int
	MaxConcurrentHandshakes int   //default 256
	InboundBudget           int64 // bytes in flight, 512mb default
	WSReadLimit             int64 // single ws message cap, 4mb default
	WSOrigins               []string
	WSAllowAllOrigins       bool
	TrustProxy              bool
	TLSCertFile             string
	TLSKeyFile              string
	OutboundQueue           int
	Logger                  *slog.Logger
	RPC                     RPCDispatcher        //optional layerx-backed rpc layer
	Compat                  *clientcompat.Engine //optional shared client compatibility engine
	Redis                   *redis.Client        //optional shared connection limiter
	RedisLimitPrefix        string
}

// Server owns listeners, connection table and the shared mtp state.
type Server struct {
	cfg     Config
	log     *slog.Logger
	keyring *mtp.Keyring

	handshake  *mtp.Handshake
	sessions   *mtp.SessionManager
	binding    *mtp.ConnectionBinding
	budget     *mtp.Budget
	outBudget  *outboundBudget
	metrics    *Metrics
	limiter    *limiter
	handshakes chan struct{}
	dispatch   Dispatch
	v1         *v1Dispatch

	ctx             context.Context
	cancel          context.CancelFunc
	serverWaitGroup sync.WaitGroup

	mu       sync.Mutex
	conns    map[uint64]*Conn
	started  bool
	shutdown bool

	tcpLn       net.Listener
	wssLn       net.Listener
	httpServer  *http.Server
	metricsLn   net.Listener
	metricsHTTP *http.Server

	nextConnID atomic.Uint64
}

// New builds a server, no listener is opened yet.
func New(cfg Config, keyring *mtp.Keyring) *Server {
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultIdleTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = defaultWriteTimeout
	}
	if cfg.InboundBudget <= 0 {
		cfg.InboundBudget = defaultInboundBudget
	}
	if cfg.WSReadLimit <= 0 {
		cfg.WSReadLimit = defaultWSReadLimit
	}
	if cfg.OutboundQueue <= 0 {
		cfg.OutboundQueue = defaultOutboundQueue
	}
	//fix: never silently allow every origin, opt in explicitly
	if cfg.MaxConcurrentHandshakes <= 0 {
		cfg.MaxConcurrentHandshakes = defaultHandshakeConcurrencyLimit
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:        cfg,
		log:        logger,
		keyring:    keyring,
		handshake:  mtp.NewHandshake(keyring),
		sessions:   mtp.NewSessionManager(),
		binding:    mtp.NewConnectionBinding(),
		budget:     mtp.NewBudget(cfg.InboundBudget),
		outBudget:  newOutboundBudget(defaultOutboundBulkBytes, defaultOutboundControlBytes),
		metrics:    NewMetrics(),
		limiter:    newLimiter(cfg.MaxConnsPerIP, cfg.MaxTotalConns, logger),
		handshakes: make(chan struct{}, cfg.MaxConcurrentHandshakes),
		ctx:        ctx,
		cancel:     cancel,
		conns:      make(map[uint64]*Conn),
	}
	s.limiter.useRedis(cfg.Redis, cfg.RedisLimitPrefix)
	s.dispatch = newV1Dispatch(s.handshake, s.sessions, s.binding, cfg.RPC, ctx, logger)
	if vd, ok := s.dispatch.(*v1Dispatch); ok {
		s.v1 = vd
		vd.metrics = s.metrics
		if cfg.Compat != nil {
			vd.compat = cfg.Compat
		}
	}
	return s
}

// encrypts body for every live session of userID and enqueues it
func (s *Server) PushToUser(userID int64, obj bin.Object) int {
	if s.v1 == nil {
		return 0
	}
	return s.v1.pushToUser(userID, obj)
}

// PushToUserKeys encrypts body only for the given auth keys of userID.
func (s *Server) PushToUserKeys(userID int64, keys []string, obj bin.Object) int {
	if s.v1 == nil {
		return 0
	}
	return s.v1.pushToUserKeys(userID, keys, obj)
}

func (s *Server) PushToSession(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int {
	if s.v1 == nil {
		return 0
	}
	return s.v1.pushToSession(userID, authKeyIDHex, sessionID, obj)
}

// PushToSessionKey targets one session by auth key/session id without checking
// the session's user binding (pending QR login notifications).
func (s *Server) PushToSessionKey(authKeyIDHex string, sessionID int64, obj bin.Object) int {
	if s.v1 == nil {
		return 0
	}
	return s.v1.pushToSessionKey(authKeyIDHex, sessionID, obj)
}

func (s *Server) PushToUserExceptSession(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int {
	if s.v1 == nil {
		return 0
	}
	return s.v1.pushToUserExceptSession(userID, authKeyIDHex, sessionID, obj)
}

func (s *Server) BindSessionUser(userID int64, authKeyIDHex string, sessionID int64) int {
	if s.v1 == nil {
		return 0
	}
	return s.v1.bindSessionUser(userID, authKeyIDHex, sessionID)
}

func (s *Server) OnlineUserIDsForCandidates(ids []int64, limit int) []int64 {
	if s.v1 == nil {
		return nil
	}
	return s.v1.onlineUserIDsForCandidates(ids, limit)
}

// RegisterStoredAuthKey restores a persisted permanent key before Start.
func (s *Server) RegisterStoredAuthKey(k mtp.StoredAuthKey) (*mtp.Session, error) {
	return s.sessions.RegisterStored(k)
}

// SessionManager exposes the shared session manager for rpc handlers.
func (s *Server) SessionManager() *mtp.SessionManager { return s.sessions }

// exposes the server metrics registry for extra collectors.
func (s *Server) Metrics() *Metrics { return s.metrics }

func (s *Server) HasUserConn(userID int64) bool {
	if s.v1 == nil {
		return false
	}
	return s.v1.hasUserConn(userID)
}

// close every live connection whose session uses
func (s *Server) CloseConnsForKeyIDs(keys []string) int {
	if len(keys) == 0 {
		return 0
	}
	set := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		set[strings.ToLower(strings.TrimSpace(k))] = struct{}{}
	}

	s.mu.Lock()
	conns := make([]*Conn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	closed := 0
	for _, c := range conns {
		sess := s.binding.Session(c.ID())
		if sess == nil || sess.AuthKey == nil {
			continue
		}
		if _, ok := set[strings.ToLower(sess.AuthKey.AuthKeyIDHex())]; !ok {
			continue
		}
		if err := c.Close(); err == nil {
			closed++
		}
	}
	return closed
}

func (s *Server) SetPresenceHooks(onConn func(userID int64), offSession func(userID int64, rawAuthKeyID [8]byte, sessionID int64, lastForUser bool)) {
	if s.v1 == nil {
		return
	}
	s.v1.onUserOnline = onConn
	s.v1.onSessionOffline = offSession
}

// Start binds both listeners and launches the loops. Non blocking.
func (s *Server) Start() error {
	if s.keyring == nil {
		return errors.New("gateway: nil keyring")
	}

	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		return errors.New("gateway: server is shut down")
	}
	if s.started {
		s.mu.Unlock()
		return errors.New("gateway: already started")
	}
	s.mu.Unlock()

	var tcpLn net.Listener
	if s.cfg.TCPAddr != "" {
		ln, err := net.Listen("tcp", s.cfg.TCPAddr)
		if err != nil {
			return fmt.Errorf("gateway: listen tcp %s: %w", s.cfg.TCPAddr, err)
		}
		tcpLn = ln
	}

	var (
		wssLn      net.Listener
		httpServer *http.Server
	)
	if s.cfg.WSSAddr != "" {
		ln, err := net.Listen("tcp", s.cfg.WSSAddr)
		if err != nil {
			if tcpLn != nil {
				_ = tcpLn.Close()
			}
			return fmt.Errorf("gateway: listen wss %s: %w", s.cfg.WSSAddr, err)
		}
		if s.cfg.TLSCertFile != "" && s.cfg.TLSKeyFile != "" {
			cert, err := tls.LoadX509KeyPair(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
			if err != nil {
				_ = ln.Close()
				if tcpLn != nil {
					_ = tcpLn.Close()
				}
				return fmt.Errorf("gateway: load tls: %w", err)
			}
			wssLn = tls.NewListener(ln, &tls.Config{
				Certificates: []tls.Certificate{cert},
				MinVersion:   tls.VersionTLS12,
				NextProtos:   []string{"http/1.1"},
			})
		} else {
			wssLn = ln
		}

		mux := http.NewServeMux()
		// exact match only, no prefix swallowing
		for _, p := range wsPaths {
			mux.HandleFunc(p, s.handleWS)
		}
		for _, p := range httpPaths {
			mux.HandleFunc(p, s.handleHTTPTransport)
		}
		httpServer = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
	}

	var (
		metricsLn   net.Listener
		metricsHTTP *http.Server
	)
	if s.cfg.MetricsAddr != "" {
		ln, err := net.Listen("tcp", s.cfg.MetricsAddr)
		if err != nil {
			if tcpLn != nil {
				_ = tcpLn.Close()
			}
			if wssLn != nil {
				_ = wssLn.Close()
			}
			return fmt.Errorf("gateway: listen metrics %s: %w", s.cfg.MetricsAddr, err)
		}
		metricsLn = ln
		mux := http.NewServeMux()
		mux.Handle("/metrics", s.metrics)
		metricsHTTP = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
	}

	s.mu.Lock()
	s.tcpLn = tcpLn
	s.wssLn = wssLn
	s.httpServer = httpServer
	s.metricsLn = metricsLn
	s.metricsHTTP = metricsHTTP
	s.started = true
	s.mu.Unlock()

	if tcpLn != nil {
		s.serverWaitGroup.Add(1)
		go s.acceptTCP(tcpLn)
	}
	if wssLn != nil {
		s.serverWaitGroup.Add(1)
		go s.serveWSS(httpServer, wssLn)
	}
	if metricsLn != nil {
		s.serverWaitGroup.Add(1)
		go s.serveMetrics(metricsHTTP, metricsLn)
	}

	s.log.Info("gateway: started",
		"tcp", addrString(tcpLn),
		"wss", addrString(wssLn),
		"metrics", addrString(metricsLn),
	)
	return nil
}

// Shutdown stops listeners, drops every connection and waits for the loops.
func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		return nil
	}
	s.shutdown = true
	tcpLn, wssLn, httpServer := s.tcpLn, s.wssLn, s.httpServer
	metricsLn, metricsHTTP := s.metricsLn, s.metricsHTTP
	s.mu.Unlock()

	if tcpLn != nil {
		_ = tcpLn.Close()
	}
	if wssLn != nil {
		_ = wssLn.Close()
	}
	if metricsLn != nil {
		_ = metricsLn.Close()
	}
	s.cancel()
	s.serverWaitGroup.Wait()

	s.closeAllConns()

	if httpServer != nil {
		_ = httpServer.Shutdown(ctx)
	}
	if metricsHTTP != nil {
		_ = metricsHTTP.Shutdown(ctx)
	}

	if err := s.waitConns(ctx); err != nil {
		return err
	}
	s.log.Info("gateway: stopped")
	return nil
}

// TCPAddr actual bound address, nil when tcp is off.
func (s *Server) TCPAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tcpLn == nil {
		return nil
	}
	return s.tcpLn.Addr()
}

// WSSAddr actual bound address, nil when wss is off.
func (s *Server) WSSAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wssLn == nil {
		return nil
	}
	return s.wssLn.Addr()
}

func (s *Server) closeAllConns() {
	s.mu.Lock()
	conns := make([]*Conn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// waitConns waits for serve loops to unregister, tolerating late arrivals.
func (s *Server) waitConns(ctx context.Context) error {
	for {
		s.mu.Lock()
		conns := make([]*Conn, 0, len(s.conns))
		for _, c := range s.conns {
			conns = append(conns, c)
		}
		s.mu.Unlock()
		if len(conns) == 0 {
			return nil
		}
		for _, c := range conns {
			select {
			case <-c.serveDone:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

// createAndRegisterConnection tracks a connection before its serve goroutine runs,
// so Shutdown can always find and close it.
func (s *Server) createAndRegisterConnection(w wire) *Conn {
	c := createConnectionState(s.ctx, s.nextConnID.Add(1), w, s.cfg.OutboundQueue)
	c.outBudget = s.outBudget
	c.metrics = s.metrics
	s.registerConn(c)
	return c
}

func (s *Server) touchLimit(c *Conn) {
	if c.limitToken == "" {
		return
	}
	now := time.Now().Unix()
	last := c.lastLimitRenew.Load()
	if now-last < int64(limitRenewInterval/time.Second) {
		return
	}
	if !c.lastLimitRenew.CompareAndSwap(last, now) {
		return
	}
	s.limiter.Touch(c.limitIP, c.limitToken)
}

// serveConnection is the shared read loop for tcp and wss.
func (s *Server) serveConnection(c *Conn) {
	// one bad frame must not take the whole process down
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("gateway: connection panic",
				"conn", c.id, "panic", r, "stack", string(debug.Stack()))
		}
	}()

	connID := c.id
	w := c.w
	go c.writeLoop()

	defer func() {
		_ = c.Close()
		<-c.wDone
		s.unregisterConn(c)
	}()

	var codec mtp.TransportCodec
	for {
		cdc, err := mtp.NewCodec(w.Reader())
		if err == nil {
			codec = cdc
			break
		}
		if errors.Is(err, mtp.ErrUnexpectedEOF) {
			if werr := w.WaitMore(); werr != nil {
				s.log.Debug("gateway: read during transport detect", "conn", connID, "err", werr)
				return
			}
			continue
		}
		s.log.Debug("gateway: transport detect failed", "conn", connID, "err", err)
		s.metrics.DecodeErrors.Add(1)
		return
	}
	c.setCodec(codec)
	if bc, ok := codec.(mtp.BudgetedCodec); ok {
		bc.SetInboundBudget(s.budget)
		defer func() {
			if n := bc.TakeReservedBytes(); n > 0 {
				s.budget.Release(n)
			}
		}()
	}
	s.log.Debug("gateway: connection accepted",
		"conn", connID, "kind", w.Kind(), "transport", codec.Protocol(), "addr", w.RemoteAddr())

	for {
		needAck, payload, err := codec.Decode(w.Reader())
		if errors.Is(err, mtp.ErrUnexpectedEOF) {
			if werr := w.WaitMore(); werr != nil {
				s.log.Debug("gateway: read", "conn", connID, "err", werr)
				return
			}
			continue
		}
		if err != nil {
			s.log.Debug("gateway: decode", "conn", connID, "err", err)
			s.metrics.DecodeErrors.Add(1)
			return
		}
		if len(payload) == 0 {
			if bc, ok := codec.(mtp.BudgetedCodec); ok {
				if n := bc.TakeReservedBytes(); n > 0 {
					s.budget.Release(n)
				}
			}
			// no data yet, must block instead of spinning
			if werr := w.WaitMore(); werr != nil {
				s.log.Debug("gateway: read", "conn", connID, "err", werr)
				return
			}
			continue
		}
		s.touchLimit(c)

		unencrypted := isUnencryptedPayload(payload)
		if unencrypted {
			select {
			case s.handshakes <- struct{}{}:
			default:
				s.log.Warn("gateway: handshake gate full", "conn", connID)
				_ = c.SendTerminal(mtp.ProtoError(429))
				return
			}
		}
		reserved := int64(0)
		if bc, ok := codec.(mtp.BudgetedCodec); ok {
			reserved = bc.TakeReservedBytes()
		}
		if reserved == 0 {
			n := int64(len(payload))
			if !s.budget.Reserve(n) {
				if unencrypted {
					<-s.handshakes
				}
				s.log.Warn("gateway: inbound budget exceeded", "conn", connID, "bytes", n)
				s.metrics.InboundBudget.Add(1)
				return
			}
			reserved = n
		}
		func() {
			if unencrypted {
				defer func() { <-s.handshakes }()
			}
			if reserved > 0 {
				defer s.budget.Release(reserved)
			}
			err = s.handlePayload(c, payload, needAck)
		}()
		if t, ok := w.(interface{ Trim() }); ok {
			t.Trim()
		}
		if cap(c.plainBuf) > maxRetainedConnBuffer {
			c.plainBuf = nil
		}
		if err != nil {
			if unencrypted {
				s.metrics.HandshakesFail.Add(1)
			}
			if !errors.Is(err, ErrConnectionClosed) && !errors.Is(err, net.ErrClosed) {
				s.log.Debug("gateway: dispatch", "conn", connID, "err", err)
			}
			return
		}
	}
}

// isUnencryptedPayload checks auth_key_id == 0, same rule as mtp.ReadFrame.
func isUnencryptedPayload(payload []byte) bool {
	if len(payload) < 8 {
		return false
	}
	for _, b := range payload[:8] {
		if b != 0 {
			return false
		}
	}
	return true
}

func (s *Server) handlePayload(c *Conn, payload []byte, needAck bool) error {
	frame, err := mtp.ReadFrame(payload)
	if err != nil {
		return err
	}
	switch frame.Type {
	case mtp.FrameTypeUnencrypted:
		return s.dispatch.OnUnencrypted(c, frame.MsgID, frame.Body)
	case mtp.FrameTypeEncrypted:
		return s.dispatch.OnEncrypted(c, frame.AuthKeyID, frame.Body, needAck)
	default:
		return fmt.Errorf("gateway: unknown frame type %d", frame.Type)
	}
}

func (s *Server) registerConn(c *Conn) {
	s.mu.Lock()
	s.conns[c.id] = c
	s.mu.Unlock()
	s.metrics.ConnsActive.Add(1)
	s.metrics.ConnsTotal.Add(1)
}

func (s *Server) unregisterConn(c *Conn) {
	s.dispatch.OnClose(c)
	s.mu.Lock()
	delete(s.conns, c.id)
	s.mu.Unlock()
	s.metrics.ConnsActive.Add(-1)
	close(c.serveDone)
}

func addrString(ln net.Listener) string {
	if ln == nil {
		return ""
	}
	return ln.Addr().String()
}
