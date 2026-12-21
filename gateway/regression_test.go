// THIS TEST FILE IS WRITE BY hy4-Flash
// WorkBuddy Free Model

package gateway

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/proto/codec"

	"github.com/Monster-Box/Baigram/mtp"
)

func (c *testClient) writeEncrypted(t *testing.T, body []byte, msgID int64) {
	c.writeEncryptedSeq(t, body, msgID, 1)
}

func (c *testClient) writeEncryptedSeq(t *testing.T, body []byte, msgID int64, seq int32) {
	t.Helper()
	plain := mtp.WriteEnvelope(c.salt, c.session, msgID, seq, body)
	enc, err := mtp.EncryptData(c.authKey, c.authID[:], plain, mtp.SideClient)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	if c.tr.dc != nil {
		_ = c.tr.dc.SetWriteDeadline(time.Now().Add(10 * time.Second))
	}
	var b bin.Buffer
	b.ResetTo(enc)
	if err := c.tr.c.Write(c.tr.rw, &b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func (c *testClient) readEnvelope(t *testing.T) *mtp.Envelope {
	t.Helper()
	if c.tr.dc != nil {
		_ = c.tr.dc.SetReadDeadline(time.Now().Add(10 * time.Second))
	}
	var b bin.Buffer
	if err := c.tr.c.Read(c.tr.rw, &b); err != nil {
		t.Fatalf("read: %v", err)
	}
	plain, err := mtp.DecryptData(c.authKey, b.Buf, mtp.SideServer)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	env, err := mtp.ReadEnvelope(plain)
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	return env
}

// tryReadEnvelope returns the error instead of failing, for close assertions.
func (c *testClient) tryReadEnvelope() (*mtp.Envelope, error) {
	if c.tr.dc != nil {
		_ = c.tr.dc.SetReadDeadline(time.Now().Add(3 * time.Second))
	}
	var b bin.Buffer
	if err := c.tr.c.Read(c.tr.rw, &b); err != nil {
		return nil, err
	}
	plain, err := mtp.DecryptData(c.authKey, b.Buf, mtp.SideServer)
	if err != nil {
		return nil, err
	}
	return mtp.ReadEnvelope(plain)
}

func (c *testClient) waitForCtor(t *testing.T, want uint32) *mtp.Envelope {
	t.Helper()
	for i := 0; i < 16; i++ {
		env := c.readEnvelope(t)
		if len(env.Body) >= 4 && binary.LittleEndian.Uint32(env.Body) == want {
			return env
		}
	}
	t.Fatalf("ctor 0x%08x never arrived", want)
	return nil
}

func encodeTL(t *testing.T, v bin.Encoder) []byte {
	t.Helper()
	var b bin.Buffer
	if err := v.Encode(&b); err != nil {
		t.Fatalf("encode: %v", err)
	}
	return b.Buf
}

func newE2EClient(t *testing.T, cfg Config) (*testClient, *Server) {
	t.Helper()
	s, kr := newTestServer(t, cfg)
	nc, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	if err := (codec.Intermediate{}).WriteHeader(nc); err != nil {
		t.Fatalf("header: %v", err)
	}
	c := &testClient{rw: nc}
	c.tr = &testTransport{rw: nc, dc: nc}
	c.handshake(t, &kr.Private.PublicKey, kr.Fingerprint)
	return c, s
}

// TestRPCErrorWrappedInRPCResult catches the naked rpc_error regression.
func TestRPCErrorWrappedInRPCResult(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	msgID := c.nextMsgID()
	// unknown method, v1 has no rpc for it
	c.writeEncrypted(t, encodeTL(t, &mt.ReqPqMultiRequest{Nonce: bin.Int128{1, 2, 3}}), msgID)

	env := c.waitForCtor(t, mt.RPCResultTypeID)
	if len(env.Body) < 12 {
		t.Fatalf("rpc_result too short: %d", len(env.Body))
	}
	if got := int64(binary.LittleEndian.Uint64(env.Body[4:12])); got != msgID {
		t.Fatalf("rpc_result req_msg_id = %d, want %d", got, msgID)
	}
	if got := binary.LittleEndian.Uint32(env.Body[12:]); got != mt.RPCErrorTypeID {
		t.Fatalf("rpc_result result ctor = 0x%08x, want rpc_error", got)
	}
}

// TestNewSessionCreatedAndFutureSalts covers the two handshake follow-ups.
func TestNewSessionCreatedAndFutureSalts(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	// first encrypted frame must announce the session
	msgID := c.nextMsgID()
	c.writeEncrypted(t, encodeTL(t, &mt.PingRequest{PingID: 7}), msgID)
	env := c.waitForCtor(t, mt.NewSessionCreatedTypeID)
	if len(env.Body) < 28 {
		t.Fatalf("new_session_created too short: %d", len(env.Body))
	}
	if got := int64(binary.LittleEndian.Uint64(env.Body[20:28])); got == 0 {
		t.Fatal("new_session_created server_salt must be non-zero")
	}

	// gotd asks this right after the exchange
	saltMsgID := c.nextMsgID()
	c.writeEncrypted(t, encodeTL(t, &mt.GetFutureSaltsRequest{Num: 2}), saltMsgID)
	env = c.waitForCtor(t, mt.RPCResultTypeID)
	if got := int64(binary.LittleEndian.Uint64(env.Body[4:12])); got != saltMsgID {
		t.Fatalf("future_salts req_msg_id = %d, want %d", got, saltMsgID)
	}
	if got := binary.LittleEndian.Uint32(env.Body[12:]); got != mt.FutureSaltsTypeID {
		t.Fatalf("future_salts ctor = 0x%08x", got)
	}
	var fs mt.FutureSalts
	if err := fs.Decode(&bin.Buffer{Buf: env.Body[12:]}); err != nil {
		t.Fatalf("decode future_salts: %v", err)
	}
	if len(fs.Salts) != 1 || fs.Salts[0].Salt != c.salt {
		t.Fatalf("future_salts = %+v, want 1 salt echoing %d", fs.Salts, c.salt)
	}
	if fs.Salts[0].ValidUntil-fs.Salts[0].ValidSince < 24*60*60 {
		t.Fatalf("future_salt window too short: %+v", fs.Salts[0])
	}
}

// TestContainerAcksInnerIDs catches the outer-container ack regression.
func TestContainerAcksInnerIDs(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	outerID := c.nextMsgID()
	innerID := c.nextMsgID()
	const pingID = int64(0x5566778899aabbcc)

	inner := encodeTL(t, &mt.PingRequest{PingID: pingID})
	w := mtp.NewTLWriter(32 + len(inner))
	w.WriteUint32(mt.MsgContainerTypeID)
	w.WriteInt32(1)
	w.WriteInt64(innerID)
	w.WriteInt32(1)
	w.WriteInt32(int32(len(inner)))
	w.WriteRaw(inner)
	c.writeEncryptedSeq(t, w.Bytes(), outerID, 2)

	// wire order is new_session_created -> pong -> msgs_ack, read them all
	var sawAck, sawPong bool
	for i := 0; i < 16 && !(sawAck && sawPong); i++ {
		env := c.readEnvelope(t)
		if len(env.Body) < 4 {
			continue
		}
		ctor := binary.LittleEndian.Uint32(env.Body)
		switch ctor {
		case mt.MsgsAckTypeID:
			var ack mt.MsgsAck
			if err := ack.Decode(&bin.Buffer{Buf: env.Body}); err != nil {
				t.Fatalf("decode msgs_ack: %v", err)
			}
			for _, id := range ack.MsgIDs {
				if id == outerID {
					t.Fatalf("container outer msg_id %d must not be acked", outerID)
				}
			}
			if len(ack.MsgIDs) != 1 || ack.MsgIDs[0] != innerID {
				t.Fatalf("ack ids = %v, want [%d]", ack.MsgIDs, innerID)
			}
			sawAck = true
		case mt.PongTypeID:
			var pong mt.Pong
			if err := pong.Decode(&bin.Buffer{Buf: env.Body}); err != nil {
				t.Fatalf("decode pong: %v", err)
			}
			if pong.MsgID != innerID || pong.PingID != pingID {
				t.Fatalf("pong = %+v, want inner msg id %d", pong, innerID)
			}
			sawPong = true
		}
	}
	if !sawAck || !sawPong {
		t.Fatalf("container ack seen=%v pong seen=%v", sawAck, sawPong)
	}
}

// TestPingDelayAndMsgsState covers the two service messages desktop sends.
func TestPingDelayAndMsgsState(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	pingID := c.nextMsgID()
	c.writeEncrypted(t, encodeTL(t, &mt.PingDelayDisconnectRequest{PingID: pingID, DisconnectDelay: 60}), c.nextMsgID())
	env := c.waitForCtor(t, mt.PongTypeID)
	var pong mt.Pong
	if err := pong.Decode(&bin.Buffer{Buf: env.Body}); err != nil {
		t.Fatalf("decode pong: %v", err)
	}
	if pong.PingID != pingID {
		t.Fatalf("pong ping_id = %d, want %d", pong.PingID, pingID)
	}

	stateID := c.nextMsgID()
	c.writeEncrypted(t, encodeTL(t, &mt.MsgsStateReq{MsgIDs: []int64{pingID, stateID}}), stateID)
	env = c.waitForCtor(t, mt.MsgsStateInfoTypeID)
	var info mt.MsgsStateInfo
	if err := info.Decode(&bin.Buffer{Buf: env.Body}); err != nil {
		t.Fatalf("decode msgs_state_info: %v", err)
	}
	if info.ReqMsgID != stateID {
		t.Fatalf("msgs_state_info req_msg_id = %d, want %d", info.ReqMsgID, stateID)
	}
	if !bytes.Equal(info.Info, []byte{4, 4}) {
		t.Fatalf("msgs_state_info info = %x, want 0404", info.Info)
	}
}

// TestHandshakeFloodLimit checks req_pq count and the handshake deadline.
func TestHandshakeFloodLimit(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	hs := mtp.NewHandshake(kr)
	d := newV1Dispatch(hs, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), nil)
	c := createConnectionState(context.Background(), 1, stubWire{}, 64)
	c.setCodec(stubCodec{})

	body := encodeTL(t, &mt.ReqPqMultiRequest{Nonce: bin.Int128{9}})
	for i := 0; i < maxPqRequestsPerHandshake; i++ {
		if err := d.OnUnencrypted(c, int64(i+1), body); err != nil {
			t.Fatalf("req_pq %d: %v", i+1, err)
		}
	}
	if err := d.OnUnencrypted(c, 100, body); !errors.Is(err, errHandshakeExceeded) {
		t.Fatalf("req_pq overflow err = %v, want errHandshakeExceeded", err)
	}

	c2 := createConnectionState(context.Background(), 2, stubWire{}, 4)
	c2.setCodec(stubCodec{})
	c2.hsStart.Store(time.Now().Add(-maxHandshakeDuration - time.Second).UnixNano())
	if err := d.OnUnencrypted(c2, 1, body); !errors.Is(err, errHandshakeExpired) {
		t.Fatalf("slow handshake err = %v, want errHandshakeExpired", err)
	}

	c3 := createConnectionState(context.Background(), 3, stubWire{}, 4)
	c3.setCodec(stubCodec{})
	c3.hsDone.Store(maxHandshakesPerConnection)
	if err := d.OnUnencrypted(c3, 1, body); !errors.Is(err, errHandshakeExceeded) {
		t.Fatalf("handshake count limit err = %v, want errHandshakeExceeded", err)
	}
}

// TestHandshakeIgnoresPlaintextMsgsAck ensures Android clients can ack resPQ /
// server_DH_params_ok with an unencrypted msgs_ack mid-handshake.
func TestHandshakeIgnoresPlaintextMsgsAck(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	hs := mtp.NewHandshake(kr)
	d := newV1Dispatch(hs, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), nil)
	c := createConnectionState(context.Background(), 1, stubWire{}, 64)
	c.setCodec(stubCodec{})

	pqBody := encodeTL(t, &mt.ReqPqMultiRequest{Nonce: bin.Int128{4}})
	if err := d.OnUnencrypted(c, 1, pqBody); err != nil {
		t.Fatalf("req_pq: %v", err)
	}
	ackBody := encodeTL(t, &mt.MsgsAck{MsgIDs: []int64{1}})
	if err := d.OnUnencrypted(c, 2, ackBody); err != nil {
		t.Fatalf("plaintext msgs_ack: %v", err)
	}
	if _, ok := hs.State(c.ID()); !ok {
		t.Fatal("handshake state dropped after plaintext msgs_ack")
	}
	// msgs_ack must not consume the req_pq budget.
	for i := 0; i < maxPqRequestsPerHandshake-1; i++ {
		if err := d.OnUnencrypted(c, int64(i+3), pqBody); err != nil {
			t.Fatalf("req_pq %d after msgs_ack: %v", i+2, err)
		}
	}
}


func TestPlaintextMsgsAckAfterDHGenOkIgnored(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	hs := mtp.NewHandshake(kr)
	mgr := mtp.NewSessionManager()
	binding := mtp.NewConnectionBinding()
	d := newV1Dispatch(hs, mgr, binding, nil, context.Background(), nil)
	c := createConnectionState(context.Background(), 9, stubWire{}, 64)
	c.setCodec(stubCodec{})
	sess := mtp.NewSession(&mtp.AuthKeyInfo{
		AuthKeyID: 9, AuthKey: make([]byte, 256), AuthKeyType: mtp.AuthKeyTypeTemp,
	})
	binding.Bind(9, sess)
	if _, ok := hs.State(c.ID()); ok {
		t.Fatal("handshake state should be gone after dh_gen_ok")
	}

	ackBody := encodeTL(t, &mt.MsgsAck{MsgIDs: []int64{1}})
	for i := 0; i < maxHandshakeCompatFrames; i++ {
		if err := d.OnUnencrypted(c, int64(i+1), ackBody); err != nil {
			t.Fatalf("plaintext msgs_ack %d: %v", i+1, err)
		}
	}
	if err := d.OnUnencrypted(c, int64(maxHandshakeCompatFrames+1), ackBody); !errors.Is(err, errHandshakeExceeded) {
		t.Fatalf("ack flood err = %v, want errHandshakeExceeded", err)
	}

	c.encryptedFrame.Store(true)
	if err := d.OnUnencrypted(c, int64(maxHandshakeCompatFrames+2), ackBody); !errors.Is(err, errPlaintextAfterSession) {
		t.Fatalf("ack after encrypted frame err = %v, want errPlaintextAfterSession", err)
	}
}

// TestPlaintextAfterHandshakeRejected rejects plaintext once an encrypted frame owns the conn.
func TestPlaintextAfterHandshakeRejected(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	hs := mtp.NewHandshake(kr)
	mgr := mtp.NewSessionManager()
	binding := mtp.NewConnectionBinding()
	d := newV1Dispatch(hs, mgr, binding, nil, context.Background(), nil)
	c := createConnectionState(context.Background(), 7, stubWire{}, 64)
	c.setCodec(stubCodec{})
	sess := mtp.NewSession(&mtp.AuthKeyInfo{
		AuthKeyID: 7, AuthKey: make([]byte, 256), AuthKeyType: mtp.AuthKeyTypePerm,
	})
	binding.Bind(7, sess)

	body := encodeTL(t, &mt.ReqPqMultiRequest{Nonce: bin.Int128{3}})
	//加密帧之前允许再次握手 tdesktop登录时会二次req_pq
	if err := d.OnUnencrypted(c, 1, body); err != nil {
		t.Fatalf("plaintext before encrypted frame: %v", err)
	}
	c.encryptedFrame.Store(true)
	if err := d.OnUnencrypted(c, 2, body); !errors.Is(err, errPlaintextAfterSession) {
		t.Fatalf("err = %v, want errPlaintextAfterSession", err)
	}
}

// TestDispatchDepthLimit rejects deeply nested containers.
func TestDispatchDepthLimit(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	// real nested containers, not a hand-fed depth argument
	body := encodeTL(t, &mt.PingRequest{PingID: 1})
	innerSeq := int32(1)
	for i := 0; i <= maxMessageNestingDepth; i++ {
		w := mtp.NewTLWriter(32 + len(body))
		w.WriteUint32(mt.MsgContainerTypeID)
		w.WriteInt32(1)
		w.WriteInt64(c.nextMsgID())
		w.WriteInt32(innerSeq)
		w.WriteInt32(int32(len(body)))
		w.WriteRaw(body)
		body = w.Bytes()
		innerSeq = 2
	}
	c.writeEncryptedSeq(t, body, c.nextMsgID(), 2)

	// new_session_created may arrive first, then the server must drop the conn
	for i := 0; i < 12; i++ {
		_, err := c.tryReadEnvelope()
		if err == nil {
			continue
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatalf("connection stayed open: %v", err)
		}
		if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
			return
		}
		t.Fatalf("unexpected read error: %v", err)
	}
	t.Fatal("deeply nested container did not close the connection")
}

func TestGzipExpansionBudgetShared(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	d := newV1Dispatch(mtp.NewHandshake(kr), mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), nil)
	c := createConnectionState(context.Background(), 4, stubWire{}, 64)
	c.setCodec(stubCodec{})

	key := make([]byte, 256)
	_, _ = rand.Read(key)
	sess := mtp.NewSession(mtp.NewAuthKeyInfo(9, key, mtp.AuthKeyTypePerm))
	env := &mtp.Envelope{SessionID: 1, MsgID: 1}

	ping := encodeTL(t, &mt.PingRequest{PingID: 42})
	big := append(append([]byte(nil), ping...), make([]byte, 60000)...)
	var z bytes.Buffer
	zw := gzip.NewWriter(&z)
	if _, err := zw.Write(big); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	inner := mtp.NewTLWriter(8 + len(z.Bytes()))
	inner.WriteUint32(mt.GzipPackedTypeID)
	inner.WriteRaw(mtp.PutBytes(nil, z.Bytes()))

	w := mtp.NewTLWriter(32 + 2*len(inner.Bytes()))
	w.WriteUint32(mt.MsgContainerTypeID)
	w.WriteInt32(2)
	now := time.Now().Unix() << 32
	for i, id := range []int64{now + 4, now + 8} {
		w.WriteInt64(id)
		w.WriteInt32(int32(1 + i%2))
		w.WriteInt32(int32(len(inner.Bytes())))
		w.WriteRaw(inner.Bytes())
	}

	// less than two expansions of 60000 bytes: the second sibling must fail
	budget := int64(100000)
	msgBudget := maxMessagesPerFrame
	if err := d.handleContainer(c, sess, env, w.Bytes()[4:], 0, &budget, &msgBudget); err == nil {
		t.Fatal("sibling gzip bodies must share the expansion budget")
	}
}

// TestDuplicateContainerAcksInner covers a resent container: re-ack inner ids,
// never run the body twice.
func TestDuplicateContainerAcksInner(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	outerID := c.nextMsgID()
	innerID := c.nextMsgID()
	inner := encodeTL(t, &mt.PingRequest{PingID: 99})
	w := mtp.NewTLWriter(32 + len(inner))
	w.WriteUint32(mt.MsgContainerTypeID)
	w.WriteInt32(1)
	w.WriteInt64(innerID)
	w.WriteInt32(1)
	w.WriteInt32(int32(len(inner)))
	w.WriteRaw(inner)
	container := w.Bytes()

	c.writeEncryptedSeq(t, container, outerID, 2)
	seenAck := false
	for i := 0; i < 8 && !seenAck; i++ {
		env := c.readEnvelope(t)
		if len(env.Body) >= 4 && binary.LittleEndian.Uint32(env.Body) == mt.MsgsAckTypeID {
			seenAck = true
		}
	}
	if !seenAck {
		t.Fatal("first container ack missing")
	}

	// identical outer msg_id, must be a duplicate
	c.writeEncryptedSeq(t, container, outerID, 2)
	env := c.readEnvelope(t)
	if len(env.Body) < 4 || binary.LittleEndian.Uint32(env.Body) != mt.MsgsAckTypeID {
		t.Fatalf("duplicate reply ctor = 0x%08x, want msgs_ack", binary.LittleEndian.Uint32(env.Body))
	}
	var ack mt.MsgsAck
	if err := ack.Decode(&bin.Buffer{Buf: env.Body}); err != nil {
		t.Fatalf("decode ack: %v", err)
	}
	if len(ack.MsgIDs) != 1 || ack.MsgIDs[0] != innerID {
		t.Fatalf("duplicate ack ids = %v, want [%d]", ack.MsgIDs, innerID)
	}
}

// TestBadMsgKeepsConnection sends an out-of-window msg_id and checks that
// bad_msg_notification comes back instead of a silent close.
func TestBadMsgKeepsConnection(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	oldID := (time.Now().Add(-10*time.Minute).Unix() << 32) | 4
	c.writeEncrypted(t, encodeTL(t, &mt.PingRequest{PingID: 1}), oldID)

	env := c.waitForCtor(t, mtp.CtorBadMsgNotification)
	if len(env.Body) < 20 {
		t.Fatalf("bad_msg too short: %d", len(env.Body))
	}
	if code := int32(binary.LittleEndian.Uint32(env.Body[16:20])); code != errorCodeMessageIdTooLow {
		t.Fatalf("bad_msg code = %d, want %d", code, errorCodeMessageIdTooLow)
	}
	// same connection must still work
	assertPong(t, c)
}

// TestNewSessionCreatedLogicalMin checks first_msg_id is the smallest inner id.
func TestNewSessionCreatedLogicalMin(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})

	outer := c.nextMsgID()
	inner1 := c.nextMsgID()
	inner2 := c.nextMsgID()
	want := inner1
	if inner2 < want {
		want = inner2
	}
	w := mtp.NewTLWriter(64)
	w.WriteUint32(mt.MsgContainerTypeID)
	w.WriteInt32(2)
	for _, id := range []int64{inner1, inner2} {
		in := encodeTL(t, &mt.PingRequest{PingID: id})
		w.WriteInt64(id)
		w.WriteInt32(1)
		w.WriteInt32(int32(len(in)))
		w.WriteRaw(in)
	}
	c.writeEncryptedSeq(t, w.Bytes(), outer, 2)

	env := c.readEnvelope(t)
	if len(env.Body) < 12 || binary.LittleEndian.Uint32(env.Body) != mt.NewSessionCreatedTypeID {
		t.Fatalf("first frame ctor = 0x%08x, want new_session_created", binary.LittleEndian.Uint32(env.Body))
	}
	if got := int64(binary.LittleEndian.Uint64(env.Body[4:12])); got != want {
		t.Fatalf("first_msg_id = %d, want logical min %d", got, want)
	}
}

// TestHandshakeGateRejects fills the global gate and expects a new conn to die.
func TestHandshakeGateRejects(t *testing.T) {
	s, _ := newTestServer(t, Config{TCPAddr: "127.0.0.1:0", MaxConcurrentHandshakes: 1})
	s.handshakes <- struct{}{}

	nc, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	if err := (codec.Intermediate{}).WriteHeader(nc); err != nil {
		t.Fatal(err)
	}
	// server needs at least one frame to reach the gate
	var b bin.Buffer
	if err := (&mt.ReqPqMultiRequest{Nonce: bin.Int128{1}}).Encode(&b); err != nil {
		t.Fatal(err)
	}
	msg := mtp.WritePlainFrame(4, b.Buf)
	var framed bin.Buffer
	framed.ResetTo(msg)
	if err := (codec.Intermediate{}).Write(nc, &framed); err != nil {
		t.Fatal(err)
	}
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	var got []byte
	tmp := make([]byte, 64)
	for {
		n, err := nc.Read(tmp)
		if n > 0 {
			got = append(got, tmp[:n]...)
		}
		if err != nil {
			break
		}
	}
	if !bytes.HasSuffix(got, mtp.ProtoError(429)) {
		t.Fatalf("reply = %x, want transport 429 suffix", got)
	}
}

// TestDHFinalFloodCap covers set_client_DH_params abuse.
func TestDHFinalFloodCap(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	d := newV1Dispatch(mtp.NewHandshake(kr), mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), nil)
	c := createConnectionState(context.Background(), 7, stubWire{}, 4)
	c.setCodec(stubCodec{})
	body := encodeTL(t, &mt.SetClientDHParamsRequest{})
	for i := 0; i < maxDhRequestsPerHandshake; i++ {
		if err := d.OnUnencrypted(c, int64(i+1), body); err == nil {
			t.Fatalf("set_client_DH_params %d unexpectedly accepted", i+1)
		}
	}
	if err := d.OnUnencrypted(c, 100, body); !errors.Is(err, errHandshakeExceeded) {
		t.Fatalf("overflow err = %v, want errHandshakeExceeded", err)
	}
}

// TestTCPGrowableBuffer proves a frame larger than 4MB can be assembled.
func TestTCPGrowableBuffer(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	w := newTCPWire(a, time.Second, time.Second)

	const size = 5 << 20
	go func() {
		_, _ = b.Write(make([]byte, size))
	}()
	for i := 0; i < 100; i++ {
		if err := w.WaitMore(); err != nil {
			t.Fatalf("wait: %v", err)
		}
		if len(w.buf) >= size {
			return
		}
	}
	t.Fatalf("only buffered %d bytes", len(w.buf))
}

// TestWSOriginDefault checks that a browser origin is rejected unless allowed.
func TestWSOriginDefault(t *testing.T) {
	s, _ := newTestServer(t, Config{WSSAddr: "127.0.0.1:0"})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, _, err := websocket.Dial(ctx, "ws://"+s.WSSAddr().String()+"/apiws", &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": []string{"https://evil.example"}},
	})
	if err == nil {
		t.Fatal("cross-origin websocket should be rejected by default")
	}
}
