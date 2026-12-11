// THIS TEST FILE IS WRITE BY hy4-Flash
// WorkBuddy Free Model

package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Monster-Box/Baigram/mtp"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestServer(t *testing.T, cfg Config) (*Server, *mtp.Keyring) {
	t.Helper()
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatalf("gen keyring: %v", err)
	}
	if cfg.Logger == nil {
		cfg.Logger = discardLogger()
	}
	s := New(cfg, kr)
	if err := s.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	return s, kr
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func TestLimiterMaxTotalConns(t *testing.T) {
	s, _ := newTestServer(t, Config{
		TCPAddr:       "127.0.0.1:0",
		MaxTotalConns: 1,
	})

	c1, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatalf("dial first: %v", err)
	}
	defer c1.Close()

	waitFor(t, 2*time.Second, func() bool { return s.limiter.Total() == 1 })

	c2, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		// acceptable, kernel may reject before accept
		return
	}
	defer c2.Close()

	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c2.Read(make([]byte, 1)); err == nil {
		t.Fatal("second connection should have been closed by the limiter")
	}
}

func TestWSPathsRouting(t *testing.T) {
	s, _ := newTestServer(t, Config{
		WSSAddr:           "127.0.0.1:0",
		WSAllowAllOrigins: true,
	})

	base := "ws://" + s.WSSAddr().String()
	httpClient := &http.Client{Transport: &http.Transport{Proxy: nil}}

	for _, p := range wsPaths {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		c, resp, err := websocket.Dial(ctx, base+p, &websocket.DialOptions{
			Subprotocols: []string{"binary"},
			HTTPClient:   httpClient,
		})
		cancel()
		if err != nil {
			t.Fatalf("dial %s: %v", p, err)
		}
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("%s status = %d", p, resp.StatusCode)
		}
		_ = c.Close(websocket.StatusNormalClosure, "")
	}

	resp, err := httpClient.Get("http://" + s.WSSAddr().String() + "/nope")
	if err != nil {
		t.Fatalf("get /nope: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("/nope status = %d, want 404", resp.StatusCode)
	}
}

func TestIdleTimeoutClosesConn(t *testing.T) {
	s, _ := newTestServer(t, Config{
		TCPAddr:     "127.0.0.1:0",
		IdleTimeout: 100 * time.Millisecond,
	})

	c, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	start := time.Now()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("silent connection should be closed by idle timeout")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("idle close took %v", elapsed)
	}
}

func TestInboundBudgetClosesConn(t *testing.T) {
	s, _ := newTestServer(t, Config{
		TCPAddr:       "127.0.0.1:0",
		InboundBudget: 16,
	})

	c, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	// intermediate magic + one 20 byte frame, over the 16 byte budget
	wire := make([]byte, 4+4+20)
	binary.LittleEndian.PutUint32(wire[0:4], 0xeeeeeeee)
	binary.LittleEndian.PutUint32(wire[4:8], 20)
	if _, err := c.Write(wire); err != nil {
		t.Fatalf("write: %v", err)
	}

	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection should be closed after budget rejection")
	}
}

// ---- queue overflow unit test ----

type stubReader struct{}

func (stubReader) Peek(int) ([]byte, error) { return nil, nil }
func (stubReader) Discard(int) (int, error) { return 0, nil }

type stubWire struct{}

func (stubWire) Reader() mtp.CodecReader { return stubReader{} }
func (stubWire) WaitMore() error         { return nil }
func (stubWire) Write([]byte) error      { return nil }
func (stubWire) Close() error            { return nil }
func (stubWire) RemoteAddr() net.Addr    { return nil }
func (stubWire) Kind() string            { return "stub" }

type stubCodec struct{}

func (stubCodec) Decode(mtp.CodecReader) (bool, []byte, error) { return false, nil, nil }
func (stubCodec) Encode(p []byte) ([]byte, error)              { return p, nil }
func (stubCodec) Protocol() string                             { return "stub" }

func TestOutboundQueueFull(t *testing.T) {
	c := createConnectionState(context.Background(), 1, stubWire{}, 1)
	c.setCodec(stubCodec{})
	defer c.Close()

	if err := c.Send([]byte{0x01}); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if err := c.Send([]byte{0x02}); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("second send err = %v, want ErrSendQueueFull", err)
	}
}
