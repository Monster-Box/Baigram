package gateway

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/proto"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestHTTPUnencryptedReqPQ(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	d := newV1Dispatch(mtp.NewHandshake(kr), mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), nil)

	var b bin.Buffer
	if err := (&mt.ReqPqMultiRequest{Nonce: bin.Int128{1}}).Encode(&b); err != nil {
		t.Fatal(err)
	}
	frame := mtp.WritePlainFrame(int64(proto.NewMessageID(time.Now(), proto.MessageFromClient)), b.Buf)
	resp, err := d.HTTPTransport(frame)
	if err != nil {
		t.Fatal(err)
	}
	f, err := mtp.ReadFrame(resp)
	if err != nil {
		t.Fatal(err)
	}
	if f.Type != mtp.FrameTypeUnencrypted {
		t.Fatalf("frame type = %v, want unencrypted", f.Type)
	}
	if len(f.Body) < 4 || binary.LittleEndian.Uint32(f.Body) != mt.ResPQTypeID {
		t.Fatalf("body ctor = 0x%08x, want resPQ", binary.LittleEndian.Uint32(f.Body))
	}
}

func TestHTTPEncryptedRPC(t *testing.T) {
	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	id, _ := mtp.AuthKeyIDFromKey(key)
	info := mtp.NewAuthKeyInfo(id, key, mtp.AuthKeyTypePerm)
	sm := mtp.NewSessionManager()
	sess, err := sm.RegisterAuthKey(info)
	if err != nil {
		t.Fatal(err)
	}
	rpc := &countingRPC{}
	d := newV1Dispatch(nil, sm, mtp.NewConnectionBinding(), rpc, context.Background(), nil)

	var b bin.Buffer
	if err := (&tg.HelpGetConfigRequest{}).Encode(&b); err != nil {
		t.Fatal(err)
	}
	sessionID := int64(777)
	msgID := int64(proto.NewMessageID(time.Now(), proto.MessageFromClient))
	plain := mtp.WriteEnvelope(sess.ServerSalt(), sessionID, msgID, 1, b.Buf)
	frame, err := mtp.EncryptData(key, info.AuthKeyIDBytes(), plain, mtp.SideClient)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := d.HTTPTransport(frame)
	if err != nil {
		t.Fatal(err)
	}
	padded, err := mtp.DecryptData(key, resp, mtp.SideServer)
	if err != nil {
		t.Fatal(err)
	}
	env, err := mtp.ReadEnvelope(padded)
	if err != nil {
		t.Fatal(err)
	}
	if len(env.Body) < 4 || binary.LittleEndian.Uint32(env.Body) != mt.MsgContainerTypeID {
		t.Fatalf("outer ctor = 0x%08x, want container", binary.LittleEndian.Uint32(env.Body))
	}
	if env.SeqNo%2 != 0 {
		t.Fatalf("container seq = %d, want even", env.SeqNo)
	}
	outerID := env.MsgID
	r := mtp.NewTLReader(env.Body[4:])
	count, err := r.ReadInt32()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	sawSession := false
	sawAck := false
	for i := int32(0); i < count; i++ {
		id, err := r.ReadInt64()
		if err != nil {
			t.Fatal(err)
		}
		seq, err := r.ReadInt32()
		if err != nil {
			t.Fatal(err)
		}
		n, err := r.ReadInt32()
		if err != nil || n < 0 {
			t.Fatalf("inner len: %v", err)
		}
		inner, err := r.ReadNBytes(int(n))
		if err != nil {
			t.Fatal(err)
		}
		if id >= outerID {
			t.Fatalf("inner msg_id %d >= container %d", id, outerID)
		}
		if len(inner) < 4 {
			continue
		}
		switch binary.LittleEndian.Uint32(inner) {
		case mtp.CtorNewSessionCreated:
			sawSession = true
			if seq%2 != 1 {
				t.Fatalf("new_session_created seq = %d, want odd", seq)
			}
		case mt.MsgsAckTypeID:
			sawAck = true
			if seq%2 != 0 {
				t.Fatalf("msgs_ack seq = %d, want even", seq)
			}
		case mt.RPCResultTypeID:
			if seq%2 != 1 {
				t.Fatalf("rpc_result seq = %d, want odd", seq)
			}
			if len(inner) < 20 {
				continue
			}
			if got := int64(binary.LittleEndian.Uint64(inner[4:12])); got != msgID {
				t.Fatalf("rpc_result req_msg_id = %d, want %d", got, msgID)
			}
			if binary.LittleEndian.Uint32(inner[12:16]) != mt.RPCErrorTypeID {
				t.Fatalf("inner ctor = 0x%08x, want rpc_error", binary.LittleEndian.Uint32(inner[12:16]))
			}
			if code := int32(binary.LittleEndian.Uint32(inner[16:20])); code != 400 {
				t.Fatalf("error code = %d, want 400", code)
			}
			found = true
		}
	}
	if !sawSession || !sawAck {
		t.Fatalf("missing new_session_created/msgs_ack: session=%v ack=%v", sawSession, sawAck)
	}
	if !found {
		t.Fatal("rpc_result not found in container")
	}
	if got := rpc.calls.Load(); got != 1 {
		t.Fatalf("handler calls = %d, want 1", got)
	}
}
