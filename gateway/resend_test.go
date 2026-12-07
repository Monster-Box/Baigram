package gateway

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func readRPCResultEnvelope(t *testing.T, c *testClient) *mtp.Envelope {
	t.Helper()
	for i := 0; i < 16; i++ {
		env := c.readEnvelope(t)
		if len(env.Body) >= 4 && binary.LittleEndian.Uint32(env.Body) == mt.RPCResultTypeID {
			return env
		}
	}
	t.Fatal("rpc_result not received")
	return nil
}

func TestMsgsResendReqResendsTrackedFrame(t *testing.T) {
	rpc := &countingRPC{}
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0", RPC: rpc})

	var b bin.Buffer
	if err := (&tg.HelpGetConfigRequest{}).Encode(&b); err != nil {
		t.Fatalf("encode: %v", err)
	}
	c.writeEncrypted(t, b.Buf, c.nextMsgID())
	first := readRPCResultEnvelope(t, c)

	var rb bin.Buffer
	if err := (&mt.MsgResendReq{MsgIDs: []int64{first.MsgID}}).Encode(&rb); err != nil {
		t.Fatalf("encode resend: %v", err)
	}
	c.writeEncrypted(t, rb.Buf, c.nextMsgID())
	resent := readRPCResultEnvelope(t, c)

	if resent.MsgID != first.MsgID {
		t.Fatalf("resent msg_id = %d, want %d", resent.MsgID, first.MsgID)
	}
	if !bytes.Equal(resent.Body, first.Body) {
		t.Fatal("resent body differs from the original")
	}
}
