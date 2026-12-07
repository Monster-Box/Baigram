package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/Monster-Box/Baigram/mtp"
)

// telegram wss rt
var wsPaths = []string{
	//dc
	"/apiws",         //no premium api
	"/apiws_premium", //premium api

	//test dc
	"/apiws_test",         //no premium api
	"/apiws_test_premium", //premium api
}

// upgrades and serves one ws client
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	ip := s.resolveClientIP(r)
	token, ok := s.limiter.Acquire(ip)
	if !ok {
		http.Error(w, "too many connections", http.StatusTooManyRequests)
		return
	}
	defer s.limiter.Release(ip, token)

	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{"binary"},
		InsecureSkipVerify: s.cfg.WSAllowAllOrigins,
		OriginPatterns:     s.cfg.WSOrigins,
	})
	if err != nil {
		s.log.Debug("gateway: ws upgrade failed", "ip", ip, "err", err)
		return
	}
	c.SetReadLimit(s.cfg.WSReadLimit)
	defer c.CloseNow()

	//do not use r.Context()

	conn := s.createAndRegisterConnection(newWSWire(c, s.ctx, r.RemoteAddr, s.cfg.IdleTimeout, s.cfg.WriteTimeout, s.cfg.WSReadLimit))
	conn.limitIP = ip
	conn.limitToken = token
	s.serveConnection(conn)
}

// resolveClientIP respects proxy headers only when explicitly trusted.
func (s *Server) resolveClientIP(r *http.Request) string {
	if s.cfg.TrustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			if i := strings.IndexByte(xff, ','); i >= 0 {
				xff = xff[:i]
			}
			if ip := parseClientIP(xff); ip != "" {
				return ip
			}
		}
		if ip := parseClientIP(r.Header.Get("X-Real-IP")); ip != "" {
			return ip
		}
	}
	return remoteIP(&textAddr{r.RemoteAddr})
}

func parseClientIP(s string) string {
	ip := net.ParseIP(strings.TrimSpace(s))
	if ip == nil {
		return ""
	}
	return ip.String()
}

// serveWSS runs the http server until the listener closes.
func (s *Server) serveWSS(httpServer *http.Server, ln net.Listener) {
	defer s.serverWaitGroup.Done()
	err := httpServer.Serve(ln)
	if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
		s.log.Warn("gateway: wss serve", "err", err)
	}
}

func (s *Server) serveMetrics(httpServer *http.Server, ln net.Listener) {
	defer s.serverWaitGroup.Done()
	err := httpServer.Serve(ln)
	if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
		s.log.Warn("gateway: metrics serve", "err", err)
	}
}

// textAddr keeps the remote address string without resolving it.
type textAddr struct{ s string }

func (a *textAddr) Network() string { return "wss" }
func (a *textAddr) String() string  { return a.s }

// wsWire wraps one websocket connection. One binary message = one frame.
type wsWire struct {
	c            *websocket.Conn
	ctx          context.Context
	addr         net.Addr
	idle         time.Duration
	writeTimeout time.Duration
	limit        int64
	buf          []byte
}

func newWSWire(c *websocket.Conn, ctx context.Context, remote string, idle, writeTimeout time.Duration, limit int64) *wsWire {
	return &wsWire{
		c:            c,
		ctx:          ctx,
		addr:         &textAddr{s: remote},
		idle:         idle,
		writeTimeout: writeTimeout,
		limit:        limit,
	}
}

func (w *wsWire) Reader() mtp.CodecReader { return &wsReader{w: w} }
func (w *wsWire) Kind() string            { return "wss" }
func (w *wsWire) RemoteAddr() net.Addr    { return w.addr }
func (w *wsWire) Close() error {
	w.c.CloseNow()
	return nil
}

// WaitMore pulls the next websocket message and appends it to the buffer.
// A frame may span several messages, never treat one message as one frame.
func (w *wsWire) WaitMore() error {
	ctx, cancel := context.WithTimeout(w.ctx, w.idle)
	defer cancel()

	typ, data, err := w.c.Read(ctx)
	if err != nil {
		return err
	}
	if typ != websocket.MessageBinary {
		_ = w.c.Close(websocket.StatusUnsupportedData, "binary only")
		return errWSBinaryOnly
	}
	if int64(len(w.buf))+int64(len(data)) > w.limit {
		return errWSBufferFull
	}
	w.buf = append(w.buf, data...)
	return nil
}

func (w *wsWire) Write(b []byte) error {
	ctx, cancel := context.WithTimeout(w.ctx, w.writeTimeout)
	defer cancel()
	return w.c.Write(ctx, websocket.MessageBinary, b)
}

func (w *wsWire) Trim() {
	if cap(w.buf) <= maxRetainedConnBuffer || len(w.buf) > maxRetainedConnBuffer {
		return
	}
	w.buf = append([]byte(nil), w.buf...)
}

// mtp.CodecReader
type wsReader struct{ w *wsWire }

func (r *wsReader) Peek(n int) ([]byte, error) {
	b := r.w.buf
	if n < 0 || n > len(b) {
		return b, nil
	}
	return b[:n], nil
}

func (r *wsReader) Discard(n int) (int, error) {
	if n < 0 || n > len(r.w.buf) {
		return 0, fmt.Errorf("gateway: ws discard %d of %d", n, len(r.w.buf))
	}
	r.w.buf = r.w.buf[n:]
	return n, nil
}
