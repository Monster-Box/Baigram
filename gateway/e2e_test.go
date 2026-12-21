// THIS TEST FILE IS WRITE BY hy4-Flash
// WorkBuddy Free Model

package gateway

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/binary"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/crypto"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/mtproxy"
	"github.com/gotd/td/mtproxy/obfuscator"
	"github.com/gotd/td/proto"
	"github.com/gotd/td/proto/codec"
	"github.com/gotd/td/wsutil"

	"github.com/Monster-Box/Baigram/mtp"
)

// testTransport adapts a net.Conn to the gobd exchange transport shape.
type testTransport struct {
	rw io.ReadWriter
	dc net.Conn
	c  codec.Intermediate
}

func (t *testTransport) Send(ctx context.Context, b *bin.Buffer) error {
	if t.dc != nil {
		if dl, ok := ctx.Deadline(); ok {
			_ = t.dc.SetWriteDeadline(dl)
		}
	}
	return t.c.Write(t.rw, b)
}

func (t *testTransport) Recv(ctx context.Context, b *bin.Buffer) error {
	if t.dc != nil {
		if dl, ok := ctx.Deadline(); ok {
			_ = t.dc.SetReadDeadline(dl)
		}
	}
	return t.c.Read(t.rw, b)
}

func (t *testTransport) Close() error {
	if c, ok := t.rw.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

type testClient struct {
	rw      io.ReadWriter
	tr      *testTransport
	authKey []byte
	authID  [8]byte
	session int64
	salt    int64
	counter atomic.Int64
}

func (c *testClient) sendPlain(t *testing.T, body []byte) {
	t.Helper()
	msg := proto.UnencryptedMessage{
		MessageID:   int64(proto.NewMessageID(time.Now(), proto.MessageFromClient)),
		MessageData: body,
	}
	var b bin.Buffer
	if err := msg.Encode(&b); err != nil {
		t.Fatalf("encode plain message: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.tr.Send(ctx, &b); err != nil {
		t.Fatalf("send plain message: %v", err)
	}
}

func (c *testClient) recvPlain(t *testing.T) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var b bin.Buffer
	if err := c.tr.Recv(ctx, &b); err != nil {
		t.Fatalf("recv plain message: %v", err)
	}
	var msg proto.UnencryptedMessage
	if err := msg.Decode(&b); err != nil {
		t.Fatalf("decode plain message: %v", err)
	}
	return msg.MessageData
}

// handshake is the client side of mtp/protocol_test.go's gotd crypto flow.
func (c *testClient) handshake(t *testing.T, pub *rsa.PublicKey, fingerprint int64) {
	t.Helper()

	// 1. req_pq_multi
	var nonce bin.Int128
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatalf("nonce: %v", err)
	}
	var b bin.Buffer
	if err := (&mt.ReqPqMultiRequest{Nonce: nonce}).Encode(&b); err != nil {
		t.Fatalf("encode req_pq_multi: %v", err)
	}
	c.sendPlain(t, b.Buf)

	// 2. resPQ
	var res mt.ResPQ
	if err := res.Decode(&bin.Buffer{Buf: c.recvPlain(t)}); err != nil {
		t.Fatalf("decode resPQ: %v", err)
	}
	if res.Nonce != nonce {
		t.Fatal("resPQ nonce mismatch")
	}

	// 3. factor pq, build p_q_inner_data_dc
	p, q, err := crypto.DecomposePQ(new(big.Int).SetBytes(res.Pq), rand.Reader)
	if err != nil {
		t.Fatalf("decompose pq: %v", err)
	}
	var newNonce bin.Int256
	if _, err := rand.Read(newNonce[:]); err != nil {
		t.Fatalf("new nonce: %v", err)
	}

	inner := &mt.PQInnerDataDC{
		Pq:          res.Pq,
		P:           p.Bytes(),
		Q:           q.Bytes(),
		Nonce:       res.Nonce,
		ServerNonce: res.ServerNonce,
		NewNonce:    newNonce,
		DC:          2,
	}
	b.Reset()
	if err := inner.Encode(&b); err != nil {
		t.Fatalf("encode p_q_inner_data_dc: %v", err)
	}
	encData, err := crypto.RSAPad(b.Buf, pub, rand.Reader)
	if err != nil {
		t.Fatalf("rsa pad: %v", err)
	}

	// 4. req_DH_params
	b.Reset()
	if err := (&mt.ReqDHParamsRequest{
		Nonce:                res.Nonce,
		ServerNonce:          res.ServerNonce,
		P:                    p.Bytes(),
		Q:                    q.Bytes(),
		PublicKeyFingerprint: fingerprint,
		EncryptedData:        encData,
	}).Encode(&b); err != nil {
		t.Fatalf("encode req_DH_params: %v", err)
	}
	c.sendPlain(t, b.Buf)

	// 5. server_DH_params_ok
	dhClass, err := mt.DecodeServerDHParams(&bin.Buffer{Buf: c.recvPlain(t)})
	if err != nil {
		t.Fatalf("decode server_DH_params: %v", err)
	}
	ok, isOK := dhClass.(*mt.ServerDHParamsOk)
	if !isOK {
		t.Fatalf("unexpected DH params %T", dhClass)
	}

	key, iv := crypto.TempAESKeys(newNonce.BigInt(), res.ServerNonce.BigInt())
	plain, err := crypto.DecryptExchangeAnswer(ok.EncryptedAnswer, key, iv)
	if err != nil {
		t.Fatalf("decrypt exchange answer: %v", err)
	}
	var sd mt.ServerDHInnerData
	if err := sd.Decode(&bin.Buffer{Buf: plain}); err != nil {
		t.Fatalf("decode server_DH_inner_data: %v", err)
	}

	prime := new(big.Int).SetBytes(sd.DhPrime)
	g := big.NewInt(int64(sd.G))
	gA := new(big.Int).SetBytes(sd.GA)
	bParam, err := rand.Int(rand.Reader, new(big.Int).SetBit(big.NewInt(0), 2048, 1))
	if err != nil {
		t.Fatalf("b param: %v", err)
	}
	gB := new(big.Int).Exp(g, bParam, prime)
	authKey := new(big.Int).Exp(gA, bParam, prime)

	// 6. client_DH_inner_data
	b.Reset()
	if err := (&mt.ClientDHInnerData{
		Nonce:       res.Nonce,
		ServerNonce: res.ServerNonce,
		RetryID:     0,
		GB:          gB.Bytes(),
	}).Encode(&b); err != nil {
		t.Fatalf("encode client_DH_inner_data: %v", err)
	}
	answer, err := crypto.EncryptExchangeAnswer(rand.Reader, b.Buf, key, iv)
	if err != nil {
		t.Fatalf("encrypt exchange answer: %v", err)
	}

	// 7. set_client_DH_params
	b.Reset()
	if err := (&mt.SetClientDHParamsRequest{
		Nonce:         res.Nonce,
		ServerNonce:   res.ServerNonce,
		EncryptedData: answer,
	}).Encode(&b); err != nil {
		t.Fatalf("encode set_client_DH_params: %v", err)
	}
	c.sendPlain(t, b.Buf)

	// 8. dh_gen_ok
	ansClass, err := mt.DecodeSetClientDHParamsAnswer(&bin.Buffer{Buf: c.recvPlain(t)})
	if err != nil {
		t.Fatalf("decode dh_gen answer: %v", err)
	}
	genOK, isOK := ansClass.(*mt.DhGenOk)
	if !isOK {
		t.Fatalf("unexpected dh_gen answer %T", ansClass)
	}

	var ak crypto.Key
	authKey.FillBytes(ak[:])
	if crypto.NonceHash1(newNonce, ak) != genOK.NewNonceHash1 {
		t.Fatal("new_nonce_hash1 mismatch")
	}

	sid, err := crypto.NewSessionID(rand.Reader)
	if err != nil {
		t.Fatalf("session id: %v", err)
	}

	c.authKey = append([]byte(nil), ak[:]...)
	c.authID = ak.ID()
	c.session = sid
	c.salt = crypto.ServerSalt(newNonce, res.ServerNonce)
}

func (c *testClient) nextMsgID() int64 {
	n := c.counter.Add(1)
	return (time.Now().Unix() << 32) | (n*4)&0xffffffff
}

type pingResult struct {
	reqMsgID int64
	msgID    int64
	pingID   int64
}

// ping sends an encrypted ping and waits for the pong, skipping acks.
func (c *testClient) ping(t *testing.T, pingID int64) pingResult {
	t.Helper()

	var pb bin.Buffer
	if err := (&mt.PingRequest{PingID: pingID}).Encode(&pb); err != nil {
		t.Fatalf("encode ping: %v", err)
	}

	reqMsgID := c.nextMsgID()
	plain := mtp.WriteEnvelope(c.salt, c.session, reqMsgID, 1, pb.Buf)
	enc, err := mtp.EncryptData(c.authKey, c.authID[:], plain, mtp.SideClient)
	if err != nil {
		t.Fatalf("encrypt ping: %v", err)
	}

	if c.tr.dc != nil {
		_ = c.tr.dc.SetWriteDeadline(time.Now().Add(10 * time.Second))
	}
	var wb bin.Buffer
	wb.ResetTo(enc)
	if err := c.tr.c.Write(c.tr.rw, &wb); err != nil {
		t.Fatalf("write ping: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		if c.tr.dc != nil {
			_ = c.tr.dc.SetReadDeadline(deadline)
		}
		var rb bin.Buffer
		if err := c.tr.c.Read(c.tr.rw, &rb); err != nil {
			t.Fatalf("read pong: %v", err)
		}
		body, err := mtp.DecryptData(c.authKey, rb.Buf, mtp.SideServer)
		if err != nil {
			t.Fatalf("decrypt server frame: %v", err)
		}
		env, err := mtp.ReadEnvelope(body)
		if err != nil {
			t.Fatalf("read envelope: %v", err)
		}
		if len(env.Body) < 4 {
			continue
		}
		if binary.LittleEndian.Uint32(env.Body) != mt.PongTypeID {
			continue
		}
		var pong mt.Pong
		if err := pong.Decode(&bin.Buffer{Buf: env.Body}); err != nil {
			t.Fatalf("decode pong: %v", err)
		}
		return pingResult{reqMsgID: reqMsgID, msgID: pong.MsgID, pingID: pong.PingID}
	}
}

func assertPong(t *testing.T, c *testClient) {
	t.Helper()
	const pingID = int64(0x1122334455667788)
	res := c.ping(t, pingID)
	if res.pingID != pingID {
		t.Fatalf("pong ping_id = %x, want %x", res.pingID, pingID)
	}
	if res.msgID != res.reqMsgID {
		t.Fatalf("pong msg_id = %d, want request msg_id %d", res.msgID, res.reqMsgID)
	}
}

func TestE2ETCPIntermediate(t *testing.T) {
	s, kr := newTestServer(t, Config{TCPAddr: "127.0.0.1:0"})

	nc, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer nc.Close()

	if err := (codec.Intermediate{}).WriteHeader(nc); err != nil {
		t.Fatalf("write header: %v", err)
	}

	c := &testClient{rw: nc}
	c.tr = &testTransport{rw: nc, dc: nc}
	c.handshake(t, &kr.Private.PublicKey, kr.Fingerprint)
	assertPong(t, c)
}

//plaintext msgs_ack after handshake is ignored
func TestE2EPlaintextMsgsAckAfterHandshake(t *testing.T) {
	c, _ := newE2EClient(t, Config{TCPAddr: "127.0.0.1:0"})
	c.sendPlain(t, encodeTL(t, &mt.MsgsAck{MsgIDs: []int64{1}}))
	assertPong(t, c)
}

func TestE2ETCPObfuscated2(t *testing.T) {
	s, kr := newTestServer(t, Config{TCPAddr: "127.0.0.1:0"})

	nc, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer nc.Close()

	obs := obfuscator.Obfuscated2(rand.Reader, nc)
	if err := obs.Handshake(codec.Intermediate{}.ObfuscatedTag(), 2, mtproxy.Secret{Type: mtproxy.Simple}); err != nil {
		t.Fatalf("obfuscated handshake: %v", err)
	}

	// no WriteHeader here, the tag lives inside the obfuscated header
	c := &testClient{rw: obs}
	c.tr = &testTransport{rw: obs, dc: nc}
	c.handshake(t, &kr.Private.PublicKey, kr.Fingerprint)
	assertPong(t, c)
}

func TestE2EWSSAllPaths(t *testing.T) {
	s, kr := newTestServer(t, Config{
		WSSAddr:           "127.0.0.1:0",
		WSAllowAllOrigins: true,
	})
	httpClient := &http.Client{Transport: &http.Transport{Proxy: nil}}

	for _, path := range wsPaths {
		t.Run(strings.TrimPrefix(path, "/"), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			ws, resp, err := websocket.Dial(ctx, "ws://"+s.WSSAddr().String()+path, &websocket.DialOptions{
				Subprotocols: []string{"binary"},
				HTTPClient:   httpClient,
			})
			cancel()
			if err != nil {
				t.Fatalf("dial %s: %v", path, err)
			}
			if resp.StatusCode != http.StatusSwitchingProtocols {
				t.Fatalf("status = %d", resp.StatusCode)
			}
			defer ws.CloseNow()

			nc := wsutil.NetConn(ws)
			if err := (codec.Intermediate{}).WriteHeader(nc); err != nil {
				t.Fatalf("write header: %v", err)
			}

			c := &testClient{rw: nc}
			c.tr = &testTransport{rw: nc, dc: nc}
			c.handshake(t, &kr.Private.PublicKey, kr.Fingerprint)
			assertPong(t, c)
		})
	}
}
