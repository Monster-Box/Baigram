package gateway

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

type countingRPC struct {
	calls atomic.Int32
}

func (r *countingRPC) Handle(ctx context.Context, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error) {
	r.calls.Add(1)
	return mtp.RPCResult(msgID, mtp.RPCError(400, "TEST_REPLAY")), nil
}

func readRPCResult(t *testing.T, c *testClient) int64 {
	t.Helper()
	for i := 0; i < 16; i++ {
		env := c.readEnvelope(t)
		if len(env.Body) < 20 || binary.LittleEndian.Uint32(env.Body) != mt.RPCResultTypeID {
			continue
		}
		if binary.LittleEndian.Uint32(env.Body[12:16]) != mt.RPCErrorTypeID {
			t.Fatalf("inner ctor = 0x%08x, want rpc_error", binary.LittleEndian.Uint32(env.Body[12:16]))
		}
		if code := int32(binary.LittleEndian.Uint32(env.Body[16:20])); code != 400 {
			t.Fatalf("error code = %d, want 400", code)
		}
		return int64(binary.LittleEndian.Uint64(env.Body[4:12]))
	}
	t.Fatal("rpc_result not received")
	return 0
}

func TestDuplicateRPCReturnsCachedResultWithoutReexecution(t *testing.T) {
	rpc := &countingRPC{}
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0", RPC: rpc})

	var b bin.Buffer
	if err := (&tg.HelpGetConfigRequest{}).Encode(&b); err != nil {
		t.Fatalf("encode: %v", err)
	}
	msgID := c.nextMsgID()
	c.writeEncrypted(t, b.Buf, msgID)

	if got := readRPCResult(t, c); got != msgID {
		t.Fatalf("first result req_msg_id = %d, want %d", got, msgID)
	}

	c.writeEncrypted(t, b.Buf, msgID)
	if got := readRPCResult(t, c); got != msgID {
		t.Fatalf("replayed result req_msg_id = %d, want %d", got, msgID)
	}
	if got := rpc.calls.Load(); got != 1 {
		t.Fatalf("handler calls = %d, want 1", got)
	}
}
