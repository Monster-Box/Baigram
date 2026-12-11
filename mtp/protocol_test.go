// THIS TEST FILE IS WRITE BY DeepSeek-V4.1-FLASH
// WorkBuddy Free Model

package mtp

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math/big"
	mrand "math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/crypto"
	"github.com/gotd/td/mt"
)

// ---- frame budget ----

func TestInboundBudgetReserveRelease(t *testing.T) {
	b := NewBudget(100)
	if !b.Reserve(60) {
		t.Fatal("reserve 60 failed")
	}
	if b.Used() != 60 {
		t.Fatalf("used = %d, want 60", b.Used())
	}
	if b.Reserve(50) {
		t.Fatal("reserve past cap should fail")
	}
	if b.Used() != 60 {
		t.Fatalf("failed reserve changed used: %d", b.Used())
	}
	b.Release(60)
	if b.Used() != 0 {
		t.Fatalf("used = %d after release, want 0", b.Used())
	}
	if !b.Reserve(100) {
		t.Fatal("reserve exactly cap failed")
	}
	if b.Reserve(1) {
		t.Fatal("reserve over cap should fail")
	}
	b.Release(100)
}

func TestInboundBudgetRejectsOversizedFrame(t *testing.T) {
	b := NewBudget(10)
	if b.Reserve(11) {
		t.Fatal("single frame larger than cap should fail")
	}
	if b.Used() != 0 {
		t.Fatalf("used = %d, want 0", b.Used())
	}
}

func TestInboundBudgetDefault(t *testing.T) {
	b := NewBudget(0)
	if b.Max() != defaultInboundFrameBudget {
		t.Fatalf("max = %d, want %d", b.Max(), defaultInboundFrameBudget)
	}
	var nilBudget *Budget
	if !nilBudget.Reserve(1 << 30) {
		t.Fatal("nil budget should admit")
	}
	if nilBudget.Used() != 0 {
		t.Fatal("nil budget should stay at 0")
	}
}

func TestInboundBudgetConcurrent(t *testing.T) {
	b := NewBudget(1000)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				if b.Reserve(10) {
					b.Release(10)
				}
			}
		}()
	}
	wg.Wait()
	if b.Used() != 0 {
		t.Fatalf("used = %d after concurrent reserve/release, want 0", b.Used())
	}
}

// ---- gzip wrapper ----

func gzipTestBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

// nested gzip layers share one cumulative expansion cap
func TestUnwrapGzipCumulativeLimit(t *testing.T) {
	payload := make([]byte, 11<<20)
	rnd := mrand.New(mrand.NewSource(1))
	if _, err := rnd.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	body := GzipPack(gzipTestBytes(t, payload))
	body = GzipPack(gzipTestBytes(t, body))
	body = GzipPack(gzipTestBytes(t, body))

	if _, _, err := Unwrap(body); !errors.Is(err, ErrGzipExpandTooLarge) {
		t.Fatalf("err = %v, want ErrGzipExpandTooLarge", err)
	}
}

func TestUnwrapGzipSmallOK(t *testing.T) {
	inner := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
	ctor, out, err := Unwrap(GzipPack(gzipTestBytes(t, inner)))
	if err != nil {
		t.Fatalf("unwrap: %v", err)
	}
	if ctor != 0x04030201 {
		t.Fatalf("ctor = %#x", ctor)
	}
	if !bytes.Equal(out, inner) {
		t.Fatalf("out = %x, want %x", out, inner)
	}
}

// ---- p_q_inner_data_temp_dc field order ----

func appendTLBytes(b, v []byte) []byte {
	b = append(b, byte(len(v)))
	b = append(b, v...)
	for len(b)%4 != 0 {
		b = append(b, 0)
	}
	return b
}

func buildPQInnerTempDc(dc, expiresIn int32) []byte {
	b := binary.LittleEndian.AppendUint32(nil, CtorPQInnerDataTempDc)
	b = appendTLBytes(b, []byte{0x0f}) // pq
	b = appendTLBytes(b, []byte{0x03}) // p
	b = appendTLBytes(b, []byte{0x05}) // q
	b = append(b, make([]byte, 16)...) // nonce
	b = append(b, make([]byte, 16)...) // server_nonce
	b = append(b, make([]byte, 32)...) // new_nonce
	b = binary.LittleEndian.AppendUint32(b, uint32(dc))
	b = binary.LittleEndian.AppendUint32(b, uint32(expiresIn))
	return b
}

func TestDecodePQInnerDataTempDcFieldOrder(t *testing.T) {
	_, _, _, _, _, _, expiresIn, keyType, err := decodePQInnerData(buildPQInnerTempDc(2, 86400))
	if err != nil {
		t.Fatal(err)
	}
	if expiresIn != 86400 {
		t.Fatalf("expiresIn = %d, want 86400 (dc read as expires_in?)", expiresIn)
	}
	if keyType != AuthKeyTypeTemp {
		t.Fatalf("keyType = %d, want %d", keyType, AuthKeyTypeTemp)
	}
}

func TestDecodePQInnerDataTempDcMedia(t *testing.T) {
	_, _, _, _, _, _, expiresIn, keyType, err := decodePQInnerData(buildPQInnerTempDc(-2, 3600))
	if err != nil {
		t.Fatal(err)
	}
	if expiresIn != 3600 {
		t.Fatalf("expiresIn = %d, want 3600", expiresIn)
	}
	if keyType != AuthKeyTypeMediaTemp {
		t.Fatalf("keyType = %d, want %d", keyType, AuthKeyTypeMediaTemp)
	}
}

// ---- initConnection device info ----

func TestDeviceInfo(t *testing.T) {
	tests := []struct {
		api      int32
		typ      string
		platform string
		app      string
	}{
		{2040, "desktop", "Desktop", "Telegram Desktop"},
		{4, "android", "Android", "Telegram Android"},
		{8, "ios", "iOS", "Telegram iOS"},
		{10840, "macos", "macOS", "Telegram macOS"},
		{2496, "web", "Web", "Telegram Web"},
		{9999, "desktop", "Desktop", "Telegram Desktop"},
	}
	for _, tt := range tests {
		d := DeviceInfo{APID: tt.api}
		if got := d.ClientType(); got != tt.typ {
			t.Fatalf("api=%d ClientType=%q want %q", tt.api, got, tt.typ)
		}
		if got := d.ClientPlatform(); got != tt.platform {
			t.Fatalf("api=%d ClientPlatform=%q want %q", tt.api, got, tt.platform)
		}
		if got := d.ClientAppName(); got != tt.app {
			t.Fatalf("api=%d ClientAppName=%q want %q", tt.api, got, tt.app)
		}
	}
}

func TestCtorName(t *testing.T) {
	if got := CtorName(CtorPing); got != "ping" {
		t.Fatalf("CtorName(ping) = %q", got)
	}
	if got := CtorNameAt(228, CtorPing); got != "ping" {
		t.Fatalf("CtorNameAt(228, ping) = %q", got)
	}
	if got := CtorName(0xdeadbeef); got != "0xdeadbeef" {
		t.Fatalf("unknown ctor = %q", got)
	}
}

// ---- server salt ----

func TestServerSaltMatchesGotd(t *testing.T) {
	nn := bytes.Repeat([]byte{0x11}, 32)
	sn := bytes.Repeat([]byte{0x22}, 16)
	var gnn bin.Int256
	copy(gnn[:], nn)
	var gsn bin.Int128
	copy(gsn[:], sn)

	got := serverSaltFromNonces(nn, sn)
	want := crypto.ServerSalt(gnn, gsn)
	if got != want {
		t.Fatalf("salt=%x want %x", got, want)
	}
}

func TestGuessDataWithHash(t *testing.T) {
	data := bytes.Repeat([]byte{0x01}, 37)
	sum := sha1.Sum(data)
	blob := append(append([]byte(nil), sum[:]...), data...)
	blob = append(blob, 0, 0, 0)

	if got := guessDataWithHash(blob); !bytes.Equal(got, data) {
		t.Fatalf("got %d bytes want %d", len(got), len(data))
	}
	blob[20] ^= 0xff
	if got := guessDataWithHash(blob); got != nil {
		t.Fatal("corrupted blob must be rejected")
	}
	if got := guessDataWithHash(make([]byte, 10)); got != nil {
		t.Fatal("short blob must be rejected")
	}
}

// full DH handshake against gotd client crypto
func TestHandshakeAgainstGotdClient(t *testing.T) {
	kr, err := GenKeyring()
	if err != nil {
		t.Fatal(err)
	}
	hs := NewHandshake(kr)
	st := hs.Begin(1)

	nonce := RandBytes(16)
	resPQ, err := hs.ReqPQ(st, nonce)
	if err != nil {
		t.Fatal(err)
	}
	p, q := st.P, st.Q // test shortcut, a real client factors pq

	newNonce := RandBytes(32)
	inner := NewTLWriter(192)
	inner.WriteUint32(mt.PQInnerDataTypeID)
	inner.WriteBytesTL(resPQ.Pq)
	inner.WriteBytesTL(p)
	inner.WriteBytesTL(q)
	inner.WriteBytes(nonce)
	inner.WriteBytes(resPQ.ServerNonce)
	inner.WriteBytes(newNonce)

	encData, err := crypto.RSAPad(inner.Bytes(), &kr.Private.PublicKey, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ok, _, err := hs.ReqDHParams(st, &ReqDHInput{
		Nonce: nonce, ServerNonce: resPQ.ServerNonce,
		P: p, Q: q, PublicKeyFingerprint: kr.Fingerprint, EncryptedData: encData,
	})
	if err != nil {
		t.Fatalf("ReqDHParams: %v", err)
	}

	key, iv := crypto.TempAESKeys(new(big.Int).SetBytes(newNonce), new(big.Int).SetBytes(resPQ.ServerNonce))
	plain, err := crypto.DecryptExchangeAnswer(ok.EncryptedAnswer, key, iv)
	if err != nil {
		t.Fatalf("client decrypt server_DH_inner_data: %v", err)
	}
	var sd mt.ServerDHInnerData
	var b bin.Buffer
	b.ResetTo(plain)
	if err := sd.Decode(&b); err != nil {
		t.Fatal(err)
	}

	prime := new(big.Int).SetBytes(sd.DhPrime)
	bPriv := RandBytes(256)
	gB := new(big.Int).Exp(big.NewInt(3), new(big.Int).SetBytes(bPriv), prime)
	authKeyInt := new(big.Int).Exp(new(big.Int).SetBytes(sd.GA), new(big.Int).SetBytes(bPriv), prime)
	var authKey crypto.Key
	authKeyInt.FillBytes(authKey[:])

	cdh := NewTLWriter(128)
	cdh.WriteUint32(mt.ClientDHInnerDataTypeID)
	cdh.WriteBytes(nonce)
	cdh.WriteBytes(resPQ.ServerNonce)
	cdh.WriteInt64(0)
	cdh.WriteBytesTL(gB.Bytes())

	answer, err := crypto.EncryptExchangeAnswer(rand.Reader, cdh.Bytes(), key, iv)
	if err != nil {
		t.Fatal(err)
	}
	dhOk, err := hs.SetClientDHParams(st, &SetDHInput{
		Nonce: nonce, ServerNonce: resPQ.ServerNonce, EncryptedData: answer,
	})
	if err != nil {
		t.Fatalf("SetClientDHParams: %v", err)
	}

	var nn bin.Int256
	copy(nn[:], newNonce)
	want := crypto.NonceHash1(nn, authKey)
	if !bytes.Equal(dhOk.NewNonceHash1, want[:]) {
		t.Fatal("new_nonce_hash1 mismatch")
	}
	if !bytes.Equal(st.AuthKey, authKey[:]) {
		t.Fatal("auth key mismatch")
	}
	if st.ServerSalt != serverSaltFromNonces(newNonce, resPQ.ServerNonce) {
		t.Fatal("server salt not derived on handshake state")
	}
}

// ---- session salt / bad salt ----

func newSaltTestSession(t *testing.T, serverSalt int64) (*Session, []byte, int64) {
	t.Helper()
	authKey := make([]byte, 256)
	for i := range authKey {
		authKey[i] = byte(i * 5)
	}
	var k crypto.Key
	copy(k[:], authKey)
	idb := k.ID()
	id := int64(binary.LittleEndian.Uint64(idb[:]))
	info := NewAuthKeyInfoWithSalt(id, authKey, AuthKeyTypePerm, serverSalt)
	if info == nil {
		t.Fatal("nil auth key info")
	}
	return NewSession(info), authKey, id
}

func TestSessionUsesServerSalt(t *testing.T) {
	const wantSalt = int64(0x1122334455667788)
	sess, authKey, id := newSaltTestSession(t, wantSalt)
	if sess.ServerSalt() != wantSalt {
		t.Fatalf("session salt=%x want %x", sess.ServerSalt(), wantSalt)
	}

	//new_session_created path: before any inbound frame
	raw, err := sess.EncryptOutgoingFromScratch([]byte{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	p, err := DecryptData(authKey, raw, SideServer)
	if err != nil {
		t.Fatal(err)
	}
	e, err := ReadEnvelope(p)
	if err != nil {
		t.Fatal(err)
	}
	if e.Salt != wantSalt {
		t.Fatalf("from-scratch salt=%x want %x", e.Salt, wantSalt)
	}

	sessionID := int64(0x0102030405060708)
	body := []byte{1, 2, 3, 4}
	envPlain := WriteEnvelope(wantSalt, sessionID, 1024, 1, body)
	msg, err := EncryptData(authKey, (&AuthKeyInfo{AuthKeyID: id}).AuthKeyIDBytes(), envPlain, SideClient)
	if err != nil {
		t.Fatal(err)
	}
	env, err := sess.DecryptIncoming(msg)
	if err != nil {
		t.Fatalf("DecryptIncoming: %v", err)
	}

	resp, err := sess.EncryptResponse(env, []byte{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := DecryptData(authKey, resp, SideServer)
	if err != nil {
		t.Fatal(err)
	}
	re, err := ReadEnvelope(plain)
	if err != nil {
		t.Fatal(err)
	}
	if re.Salt != wantSalt {
		t.Fatalf("response salt=%x want %x", re.Salt, wantSalt)
	}
	if re.SeqNo != 1 {
		t.Fatalf("response seqno=%d want 1", re.SeqNo)
	}

	//wrong salt: keep envelope for bad_server_salt
	badPlain := WriteEnvelope(wantSalt+1, sessionID, 2048, 3, body)
	badMsg, err := EncryptData(authKey, (&AuthKeyInfo{AuthKeyID: id}).AuthKeyIDBytes(), badPlain, SideClient)
	if err != nil {
		t.Fatal(err)
	}
	badEnv, err := sess.DecryptIncoming(badMsg)
	if !errors.Is(err, ErrBadServerSalt) {
		t.Fatalf("err=%v want ErrBadServerSalt", err)
	}
	var bs *BadSaltError
	if !errors.As(err, &bs) || bs.Want != wantSalt || bs.Got != wantSalt+1 {
		t.Fatalf("bad salt error=%+v", bs)
	}
	if badEnv == nil || badEnv.MsgID != 2048 {
		t.Fatal("bad salt must return envelope")
	}
}

func TestDecryptIncomingFramePadded(t *testing.T) {
	const salt = int64(0x12345678)
	sess, authKey, id := newSaltTestSession(t, salt)
	body := []byte{1, 2, 3, 4}
	envPlain := WriteEnvelope(salt, 0x99, 1024, 1, body)
	msg, err := EncryptData(authKey, (&AuthKeyInfo{AuthKeyID: id}).AuthKeyIDBytes(), envPlain, SideClient)
	if err != nil {
		t.Fatal(err)
	}
	env, padded, err := sess.DecryptIncomingFrame(msg)
	if err != nil {
		t.Fatal(err)
	}
	if env == nil || len(padded) < 32+len(body) {
		t.Fatalf("env=%v padded=%d", env, len(padded))
	}

	//quick ack token must hash the padded plaintext, not the ciphertext
	h := sha256.New()
	h.Write(authKey[88:120])
	h.Write(padded)
	want := binary.LittleEndian.Uint32(h.Sum(nil)[:4])
	if got := QuickAckToken(authKey, padded); got != want {
		t.Fatalf("token=%x want %x", got, want)
	}
}

// ---- auth key registration / keyring ----

func TestRegisterRawAuthKeyRejectsInvalid(t *testing.T) {
	m := NewSessionManager()
	key := make([]byte, 256)

	if s := m.RegisterRawAuthKey("abcd", key); s != nil {
		t.Fatal("short hex must return nil")
	}
	if s := m.RegisterRawAuthKey("zzzz", key); s != nil {
		t.Fatal("bad hex must return nil")
	}
	if s := m.RegisterRawAuthKey("0000000000000000", make([]byte, 32)); s != nil {
		t.Fatal("short key must return nil")
	}

	_, hexID := AuthKeyIDFromKey(key)
	s := m.RegisterRawAuthKeyWithSalt(hexID, key, 42)
	if s == nil || s.ServerSalt() != 42 {
		t.Fatalf("valid register failed: %v", s)
	}
	if again := m.RegisterRawAuthKey(hexID, key); again != s {
		t.Fatal("existing session must be reused")
	}
	if bad := m.RegisterRawAuthKey("0101010101010101", key); bad != nil {
		t.Fatal("mismatched auth_key_id must be rejected")
	}
}

func TestLoadKeyringAutoGenerate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "server.key.pem")
	kr, err := LoadKeyring(path)
	if err != nil {
		t.Fatalf("auto generate: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("key not persisted: %v", err)
	}
	again, err := LoadKeyring(path)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fingerprint != kr.Fingerprint {
		t.Fatal("reloaded key fingerprint mismatch")
	}
}

func TestDuplicateRingKeepsOldMsgID(t *testing.T) {
	const salt = int64(0x55667788)
	sess, authKey, id := newSaltTestSession(t, salt)
	authID := (&AuthKeyInfo{AuthKeyID: id}).AuthKeyIDBytes()
	body := []byte{1, 2, 3, 4}
	for i := 0; i < maxTrackedClientMsgIDs+20; i++ {
		mid := int64(4 + i*4)
		plain := WriteEnvelope(salt, 0x99, mid, 1, body)
		msg, err := EncryptData(authKey, authID, plain, SideClient)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := sess.DecryptIncomingFrame(msg); err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
	}
	replayID := int64(4 + (maxTrackedClientMsgIDs+20-10)*4)
	replayPlain := WriteEnvelope(salt, 0x99, replayID, 1, body)
	replay, err := EncryptData(authKey, authID, replayPlain, SideClient)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sess.DecryptIncomingFrame(replay); !errors.Is(err, ErrDuplicateMsgID) {
		t.Fatalf("recent msg_id %d err = %v, want ErrDuplicateMsgID", replayID, err)
	}
}

func TestReadEnvelopeRejectsBadLengths(t *testing.T) {
	//msg_len must be 4
	bad := make([]byte, 36)
	binary.LittleEndian.PutUint32(bad[28:32], 3)
	if _, err := ReadEnvelope(bad); !errors.Is(err, ErrBadLength) {
		t.Fatalf("unaligned err = %v, want ErrBadLength", err)
	}
	//padding cap
	bad = make([]byte, 32+4+1025)
	binary.LittleEndian.PutUint32(bad[28:32], 4)
	if _, err := ReadEnvelope(bad); !errors.Is(err, ErrBadLength) {
		t.Fatalf("padding err = %v, want ErrBadLength", err)
	}
}

func TestRegisterStoredAuthKey(t *testing.T) {
	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	id, hexID := AuthKeyIDFromKey(key)
	m := NewSessionManager()
	sess, err := m.RegisterStored(StoredAuthKey{
		AuthKeyIDHex: hexID, AuthKey: key, UserID: 42,
		KeyType: AuthKeyTypePerm, ServerSalt: 7, CreatedAt: time.Now(),
	})
	if err != nil {
		t.Fatalf("register stored: %v", err)
	}
	if sess.AuthKeyID() != id || sess.UserID() != 42 || sess.ServerSalt() != 7 {
		t.Fatalf("stored key state lost: id=%d user=%d salt=%d", sess.AuthKeyID(), sess.UserID(), sess.ServerSalt())
	}
	tempKey := make([]byte, 256)
	if _, err := rand.Read(tempKey); err != nil {
		t.Fatal(err)
	}
	tempID, tempHex := AuthKeyIDFromKey(tempKey)
	tempSess, err := m.RegisterStored(StoredAuthKey{
		AuthKeyIDHex: tempHex, AuthKey: tempKey, KeyType: AuthKeyTypeTemp,
		ServerSalt: 9, ExpiresIn: 3600, ExpiresAt: time.Now().Add(time.Hour).Unix(),
		CreatedAt: time.Now(),
	})
	if err != nil {
		t.Fatalf("register stored temp: %v", err)
	}
	if tempSess.AuthKeyID() != tempID || tempSess.ServerSalt() != 9 {
		t.Fatalf("stored temp key state lost: id=%d salt=%d", tempSess.AuthKeyID(), tempSess.ServerSalt())
	}
	expiredKey := make([]byte, 256)
	if _, err := rand.Read(expiredKey); err != nil {
		t.Fatal(err)
	}
	_, expiredHex := AuthKeyIDFromKey(expiredKey)
	if _, err := m.RegisterStored(StoredAuthKey{
		AuthKeyIDHex: expiredHex, AuthKey: expiredKey, KeyType: AuthKeyTypeTemp,
		ExpiresAt: time.Now().Add(-time.Minute).Unix(), CreatedAt: time.Now().Add(-time.Hour),
	}); err == nil {
		t.Fatal("expired temp key must be rejected")
	}
	if _, err := m.RegisterStored(StoredAuthKey{
		AuthKeyIDHex: "0101010101010101", AuthKey: key,
		KeyType: AuthKeyTypePerm, CreatedAt: time.Now(),
	}); err == nil {
		t.Fatal("mismatched auth_key_id must be rejected")
	}
}

func TestUnwrapReportsDeclaredLayer(t *testing.T) {
	query := []byte{0x01, 0x02, 0x03, 0x04}
	body := make([]byte, 12)
	binary.LittleEndian.PutUint32(body[0:], CtorInvokeWithLayer)
	binary.LittleEndian.PutUint32(body[4:], 233)
	copy(body[8:], query)

	ctor, layer, out, err := UnwrapWithBudgetLayer(body, nil)
	if err != nil {
		t.Fatalf("unwrap: %v", err)
	}
	if ctor != 0x04030201 || layer != 233 || !bytes.Equal(out, query) {
		t.Fatalf("ctor=%#x layer=%d out=%x", ctor, layer, out)
	}

	if _, layer, _, err := UnwrapWithBudgetLayer(query, nil); err != nil || layer != 0 {
		t.Fatalf("plain body layer=%d err=%v", layer, err)
	}
}
