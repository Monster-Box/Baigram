package gateway

import (
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/Monster-Box/Baigram/mtp"
)

// const
const tcpReadChunkSize = 64 << 10
const tcpMaxBuffered = 16 << 20

type tcpWire struct {
	nc           net.Conn
	idle         time.Duration
	writeTimeout time.Duration
	buf          []byte
}

func newTCPWire(nc net.Conn, idle, writeTimeout time.Duration) *tcpWire {
	return &tcpWire{nc: nc, idle: idle, writeTimeout: writeTimeout}
}

func (w *tcpWire) Reader() mtp.CodecReader { return &tcpReader{w: w} }
func (w *tcpWire) Kind() string            { return "tcp" }
func (w *tcpWire) RemoteAddr() net.Addr    { return w.nc.RemoteAddr() }
func (w *tcpWire) Close() error            { return w.nc.Close() }

// appends one chunk from the socket
func (w *tcpWire) WaitMore() error {
	if err := w.nc.SetReadDeadline(time.Now().Add(w.idle)); err != nil {
		return err
	}
	chunk := make([]byte, tcpReadChunkSize)
	n, err := w.nc.Read(chunk)
	if n > 0 {
		if int64(len(w.buf))+int64(n) > tcpMaxBuffered {
			return fmt.Errorf("gateway: tcp frame exceeds %d byte buffer", tcpMaxBuffered)
		}
		w.buf = append(w.buf, chunk[:n]...)
	}
	return err
}

// mtp.CodecReader
type tcpReader struct{ w *tcpWire }

func (r *tcpReader) Peek(n int) ([]byte, error) {
	b := r.w.buf
	if n < 0 || n > len(b) {
		return b, nil
	}
	return b[:n], nil
}

func (r *tcpReader) Discard(n int) (int, error) {
	if n < 0 || n > len(r.w.buf) {
		return 0, fmt.Errorf("gateway: tcp discard %d of %d", n, len(r.w.buf))
	}
	r.w.buf = r.w.buf[n:]
	return n, nil
}

func (w *tcpWire) Write(b []byte) error {
	if err := w.nc.SetWriteDeadline(time.Now().Add(w.writeTimeout)); err != nil {
		return err
	}
	for len(b) > 0 {
		n, err := w.nc.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func (w *tcpWire) Trim() {
	if cap(w.buf) <= maxRetainedConnBuffer || len(w.buf) > maxRetainedConnBuffer {
		return
	}
	w.buf = append([]byte(nil), w.buf...)
}

// runs the accept loop until the listen close
func (s *Server) acceptTCP(ln net.Listener) {
	defer s.serverWaitGroup.Done()
	for {
		nc, err := ln.Accept()
		if err != nil {
			if s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			s.log.Warn("gateway: tcp accept", "err", err)
			select {
			case <-time.After(20 * time.Millisecond):
			case <-s.ctx.Done():
				return
			}
			continue
		}

		ip := remoteIP(nc.RemoteAddr())
		token, ok := s.limiter.Acquire(ip)
		if !ok {
			s.log.Warn("gateway: tcp connection rejected", "ip", ip)
			_ = nc.Close()
			continue
		}

		c := s.createAndRegisterConnection(newTCPWire(nc, s.cfg.IdleTimeout, s.cfg.WriteTimeout))
		c.limitIP = ip
		c.limitToken = token
		go func() {
			defer s.limiter.Release(ip, token)
			s.serveConnection(c)
		}()
	}
}
