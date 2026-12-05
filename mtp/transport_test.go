// THIS TEST FILE IS WRITE BY DeepSeek-V4.1-FLASH
// WorkBuddy Free Model

package mtp

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/proto/codec"
)

// fake buffered conn, Peek(-1) returns all buffered bytes
type testReader struct{ b []byte }

func (r *testReader) Peek(n int) ([]byte, error) {
	if n < 0 || n > len(r.b) {
		n = len(r.b)
	}
	return r.b[:n], nil
}

func (r *testReader) Discard(n int) (int, error) {
	if n > len(r.b) {
		n = len(r.b)
	}
	r.b = r.b[n:]
	return n, nil
}

type errReader struct{ err error }

func (e errReader) Peek(int) ([]byte, error) { return nil, e.err }
func (e errReader) Discard(int) (int, error) { return 0, e.err }

// client padded intermediate -> server decode, all 0-3 pad values
func TestPaddedIntermediateDecodeClientFrame(t *testing.T) {
	for _, size := range []int{4, 40, 256, 1024} {
		payload := bytes.Repeat([]byte{0xA5}, size)
		for i := 0; i < 16; i++ {
			var w bytes.Buffer
			var b bin.Buffer
			b.Put(payload)
			if err := (codec.PaddedIntermediate{}).Write(&w, &b); err != nil {
				t.Fatalf("client write: %v", err)
			}
			wire := append([]byte(nil), w.Bytes()...)
			dec := newPaddedIntermediateCodec(nil)
			_, frame, err := dec.Decode(&testReader{b: wire})
			if err != nil {
				t.Fatalf("size=%d frame rejected: %v", size, err)
			}
			if !bytes.Equal(frame, payload) {
				t.Fatalf("size=%d payload mismatch: got %d", size, len(frame))
			}
		}
	}
}

// server encode -> client read, back to back must not desync
func TestPaddedIntermediateEncodeServerFrames(t *testing.T) {
	payload := bytes.Repeat([]byte{0x5C}, 64)
	enc := newPaddedIntermediateCodec(nil)
	var wire []byte
	const frames = 32
	for i := 0; i < frames; i++ {
		f, err := enc.Encode(payload)
		if err != nil {
			t.Fatal(err)
		}
		wire = append(wire, f...)
	}
	rd := bytes.NewReader(wire)
	var b bin.Buffer
	for i := 0; i < frames; i++ {
		if err := (codec.PaddedIntermediate{}).Read(rd, &b); err != nil {
			t.Fatalf("client read frame %d: %v", i, err)
		}
		if !bytes.Equal(b.Buf, payload) {
			t.Fatalf("frame %d payload mismatch", i)
		}
	}
	if rd.Len() != 0 {
		t.Fatalf("leftover %d bytes after %d frames", rd.Len(), frames)
	}
}

// extended 0x7f header split byte by byte must not lose the length byte
func TestAbridgedExtendedHeaderSplit(t *testing.T) {
	payload := bytes.Repeat([]byte{0x22}, 800)
	enc := newAbridgedCodec(nil)
	wire, err := enc.Encode(payload)
	if err != nil {
		t.Fatal(err)
	}

	r := &testReader{}
	dec := newAbridgedCodec(nil)
	var got []byte
	for i := 0; i < len(wire); i++ {
		r.b = append(r.b, wire[i])
		_, frame, err := dec.Decode(r)
		if err != nil && err != ErrUnexpectedEOF {
			t.Fatalf("byte %d: %v", i, err)
		}
		if frame != nil {
			if got != nil {
				t.Fatal("more than one frame")
			}
			got = append([]byte(nil), frame...)
		}
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("frame mismatch: got %d want %d", len(got), len(payload))
	}
}

// short header split at every boundary
func TestAbridgedShortHeaderSplit(t *testing.T) {
	payload := bytes.Repeat([]byte{0x33}, 120)
	enc := newAbridgedCodec(nil)
	wire, _ := enc.Encode(payload)

	for cut := 1; cut < len(wire); cut++ {
		r := &testReader{b: append([]byte(nil), wire[:cut]...)}
		dec := newAbridgedCodec(nil)
		_, _, err := dec.Decode(r)
		if err != nil && err != ErrUnexpectedEOF {
			t.Fatalf("cut %d first: %v", cut, err)
		}
		r.b = append(r.b, wire[cut:]...)
		_, frame, err := dec.Decode(r)
		if err != nil {
			t.Fatalf("cut %d second: %v", cut, err)
		}
		if !bytes.Equal(frame, payload) {
			t.Fatalf("cut %d frame mismatch: %d", cut, len(frame))
		}
	}
}

func TestIntermediateRoundTrip(t *testing.T) {
	payload := bytes.Repeat([]byte{0x44}, 200)
	wire, _ := newIntermediateCodec(nil).Encode(payload)
	_, frame, err := newIntermediateCodec(nil).Decode(&testReader{b: wire})
	if err != nil || !bytes.Equal(frame, payload) {
		t.Fatalf("intermediate: %v len=%d", err, len(frame))
	}
}

// client builds the 64-byte obfuscated2 header, dc_id little endian at [60:62]
func obfuscatedClientHeader(dc uint16, protocol [4]byte) []byte {
	init := make([]byte, 64)
	for i := range init {
		init[i] = byte(i*7 + 3)
	}
	block, _ := aes.NewCipher(init[8:40])
	enc := cipher.NewCTR(block, init[40:56])
	copy(init[56:60], protocol[:])
	binary.LittleEndian.PutUint16(init[60:62], dc)

	var full [64]byte
	enc.XORKeyStream(full[:], init)
	out := make([]byte, 64)
	copy(out, init[:56])
	copy(out[56:], full[56:64])
	return out
}

func TestObfuscatedDCLittleEndian(t *testing.T) {
	h := obfuscatedClientHeader(2, [4]byte{0xef, 0xef, 0xef, 0xef})
	codecX, dc, err := newObfuscatedFromHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	if dc != 2 {
		t.Fatalf("dc=%d want 2", dc)
	}
	if codecX.Protocol() != "obfuscated+abridged" {
		t.Fatalf("protocol=%s", codecX.Protocol())
	}
}

func TestObfuscatedRoundTrip(t *testing.T) {
	h := obfuscatedClientHeader(4, [4]byte{0xee, 0xee, 0xee, 0xee})
	srv, _, err := newObfuscatedFromHeader(h)
	if err != nil {
		t.Fatal(err)
	}

	block, _ := aes.NewCipher(h[8:40])
	clientEnc := cipher.NewCTR(block, h[40:56])
	rev := make([]byte, 48)
	for i := 0; i < 48; i++ {
		rev[i] = h[55-i]
	}
	block2, _ := aes.NewCipher(rev[:32])
	clientDec := cipher.NewCTR(block2, rev[32:48])

	//client encrypt stream already ate the 64-byte header
	var hdrAdvance [64]byte
	clientEnc.XORKeyStream(hdrAdvance[:], hdrAdvance[:])

	payload := bytes.Repeat([]byte{0x33}, 32)
	frame := make([]byte, 4+len(payload))
	frame[0] = byte(len(payload))
	copy(frame[4:], payload)
	clientEnc.XORKeyStream(frame, frame)

	_, got, err := srv.Decode(&testReader{b: append([]byte(nil), frame...)})
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("server decode: %v", err)
	}

	reply, err := srv.Encode(payload)
	if err != nil {
		t.Fatal(err)
	}
	clientDec.XORKeyStream(reply, reply)
	var b bin.Buffer
	if err := (codec.Intermediate{}).Read(bytes.NewReader(reply), &b); err != nil {
		t.Fatalf("client read: %v", err)
	}
	if !bytes.Equal(b.Buf, payload) {
		t.Fatal("reply mismatch")
	}
}

// full transport concurrent encode: seqno must be unique
func TestFullCodecConcurrentEncode(t *testing.T) {
	c := newFullCodec()
	const n = 200
	seqs := make([]int32, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			f, err := c.Encode([]byte{1, 2, 3, 4})
			if err != nil {
				t.Error(err)
				return
			}
			seqs[i] = int32(binary.LittleEndian.Uint32(f[4:8]))
		}(i)
	}
	wg.Wait()

	seen := make(map[int32]struct{}, n)
	for _, s := range seqs {
		if _, ok := seen[s]; ok {
			t.Fatalf("duplicate seqno %d", s)
		}
		seen[s] = struct{}{}
	}
	if len(seen) != n {
		t.Fatalf("unique seqno %d want %d", len(seen), n)
	}
}

// quick ack token hashes the decrypted plaintext, response order differs per transport
func TestQuickAckTokenAndResponse(t *testing.T) {
	authKey := make([]byte, 256)
	for i := range authKey {
		authKey[i] = byte(i)
	}
	plain := bytes.Repeat([]byte{0x42}, 48)

	h := sha256.New()
	h.Write(authKey[88:120])
	h.Write(plain)
	want := binary.LittleEndian.Uint32(h.Sum(nil)[:4])
	if got := QuickAckToken(authKey, plain); got != want {
		t.Fatalf("token=%x want %x", got, want)
	}
	if got := QuickAckToken(make([]byte, 8), plain); got != 0 {
		t.Fatalf("short key must return 0, got %x", got)
	}

	ab := newAbridgedCodec(nil).QuickAckResponse(want)
	if got := binary.BigEndian.Uint32(ab[:]); got != want|(1<<31) {
		t.Fatalf("abridged ack=%x want %x", got, want|(1<<31))
	}
	it := newIntermediateCodec(nil).QuickAckResponse(want)
	if got := binary.LittleEndian.Uint32(it[:]); got != want|(1<<31) {
		t.Fatalf("intermediate ack=%x want %x", got, want|(1<<31))
	}
	pi := newPaddedIntermediateCodec(nil).QuickAckResponse(want)
	if got := binary.LittleEndian.Uint32(pi[:]); got != want|(1<<31) {
		t.Fatalf("padded ack=%x want %x", got, want|(1<<31))
	}
}

// peek error must surface, not look like "no data"
func TestFrameReaderPropagatesPeekError(t *testing.T) {
	for _, dec := range []func(CodecReader) (bool, []byte, error){
		newAbridgedCodec(nil).Decode,
		newIntermediateCodec(nil).Decode,
		newPaddedIntermediateCodec(nil).Decode,
		newFullCodec().Decode,
	} {
		if _, _, err := dec(errReader{err: io.EOF}); !errors.Is(err, io.EOF) {
			t.Fatalf("err=%v want io.EOF", err)
		}
	}
}

// bufio.Reader adapter: Peek(-1) means currently buffered
func TestBufioReaderAdapter(t *testing.T) {
	payload := bytes.Repeat([]byte{0x66}, 64)
	wire, err := newAbridgedCodec(nil).Encode(payload)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReaderSize(bytes.NewReader(wire), 4096)
	if _, err := br.Peek(len(wire)); err != nil {
		t.Fatal(err)
	}
	_, frame, err := newAbridgedCodec(nil).Decode(NewBufioReader(br))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(frame, payload) {
		t.Fatalf("frame len=%d", len(frame))
	}
}

// encrypted frame must not fake MsgID from msg_key
func TestReadFrameEncryptedNoMsgID(t *testing.T) {
	payload := make([]byte, 24)
	payload[0] = 0xAA
	for i := 8; i < 24; i++ {
		payload[i] = 0x77
	}
	f, err := ReadFrame(payload)
	if err != nil {
		t.Fatal(err)
	}
	if f.Type != FrameTypeEncrypted {
		t.Fatalf("type=%v", f.Type)
	}
	if f.MsgID != 0 {
		t.Fatalf("encrypted MsgID=%d want 0", f.MsgID)
	}
}
