package gateway

import (
	"bytes"
	"testing"
)

func TestTCPWireTrim(t *testing.T) {
	w := &tcpWire{buf: make([]byte, 3, 16<<20)}
	copy(w.buf, []byte{1, 2, 3})
	w.Trim()
	if cap(w.buf) > maxRetainedConnBuffer {
		t.Fatalf("cap = %d, want <= %d", cap(w.buf), maxRetainedConnBuffer)
	}
	if !bytes.Equal(w.buf, []byte{1, 2, 3}) {
		t.Fatalf("buf = %v, want [1 2 3]", w.buf)
	}
}
