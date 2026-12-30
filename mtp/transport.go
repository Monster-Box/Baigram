package mtp

import (
	"bufio"
	cr "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync/atomic"
)

//transport 魔法字节
//客户端连上来前 1-64 字节选 transport

const (
	//abridged 1 字节魔法
	abridgedFlag = 0xef
	//obfuscated 头里的 abridged 魔法
	obfuscatedAbridgedFlag = 0xefefefef
	//intermediate 4 字节魔法
	intermediateFlag = 0xeeeeeeee
	//padded intermediate 4 字节魔法
	paddedIntermediateFlag = 0xdddddddd
	//full 没魔法 看 bytes[4:8] 大端 seqno 是不是 0
	fullFlag = 0x00000000
)

// codec 状态机
const (
	stateWaitLength     = 0 //intermediate/padded 等 4 字节长度
	stateWaitPacket     = 1 //长度有了 等 payload
	stateWaitLength1    = 2 //abridged 等 1 字节长度
	stateWaitLength1Pak = 3 //短长度有了 等 payload
	stateWaitLength3    = 4 //0x7f 分支 等 3 字节扩展长度
	stateWaitLength3Pak = 5 //扩展长度有了 等 payload
)

// 单帧最大 16mb
// 超了直接拒 防止内存打爆
const maxFrameSize = 16 * 1024 * 1024

//codec 读连接
//用 peek/discard 不复制 直接看网络 buffer

// 只读视图
// 实现必须复用 buffer 调用方不能留 slice
type CodecReader interface {
	//看 n 字节不消费 n<0 表示当前已缓冲的全部
	//下一次 peek/discard 后失效
	//没数据时返回空slice, nil
	Peek(n int) (buf []byte, err error)

	//丢掉 n 字节
	Discard(n int) (discarded int, err error)
}

// 把 *bufio.Reader适配成CodecReader
type bufioReader struct{ r *bufio.Reader }

func NewBufioReader(r *bufio.Reader) CodecReader { return bufioReader{r: r} }

func (b bufioReader) Peek(n int) ([]byte, error) {
	if n < 0 {
		n = b.r.Buffered()
	}
	return b.r.Peek(n)
}

func (b bufioReader) Discard(n int) (int, error) { return b.r.Discard(n) }

//一条连接一个 codec

// 一种 mtproto transport
// 握手时建一次 后面所有帧复用
type TransportCodec interface {
	//读并解一帧
	//needAck 客户端要 quick ack
	//frame 原始 payload 明文或加密
	//ErrUnexpectedEOF 表示还要更多数据
	Decode(conn CodecReader) (needAck bool, frame []byte, err error)

	//加帧头并加密
	Encode(payload []byte) ([]byte, error)

	//名字 给日志
	Protocol() string
}

// reserves inbound bytes
type BudgetedCodec interface {
	SetInboundBudget(*Budget)
	TakeReservedBytes() int64
}

type inboundBudget struct {
	budget   *Budget
	reserved int64
}

func (b *inboundBudget) SetInboundBudget(budget *Budget) { b.budget = budget }

func (b *inboundBudget) TakeReservedBytes() int64 {
	n := b.reserved
	b.reserved = 0
	return n
}

func (b *inboundBudget) reserve(n int) error {
	if b == nil || b.budget == nil || b.reserved > 0 {
		return nil
	}
	if n <= 0 || n > maxFrameSize {
		return ErrBadLength
	}
	want := int64(n) * 2
	if !b.budget.Reserve(want) {
		return ErrInboundBudget
	}
	b.reserved = want
	return nil
}

//单次 decode 内的零拷贝读
//每次 decode 先 peek 快照 用 readN/peekN 往前走
//readN 立刻 discard 出错时连接状态停在最后一个完整字节
//dec 是 obfuscated 的解密回调

type frameReader struct {
	conn CodecReader
	buf  []byte
	pos  int
	dec  func([]byte) []byte //解密回调 nil 就直通
}

// 拿快照
func newFrameReader(conn CodecReader, dec func([]byte) []byte) (*frameReader, error) {
	buf, err := conn.Peek(-1)
	if err != nil && len(buf) == 0 {
		return nil, err
	}
	return &frameReader{conn: conn, buf: buf, dec: dec}, nil
}

// 还剩多少
func (r *frameReader) remaining() int { return len(r.buf) - r.pos }

// 读 n 字节 discard 并解密
func (r *frameReader) readN(n int) ([]byte, bool) {
	if n < 0 || len(r.buf)-r.pos < n {
		return nil, false
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n
	_, _ = r.conn.Discard(n)
	if r.dec != nil {
		b = r.dec(b)
	}
	return b, true
}

// 读 n 字节不 discard full codec 校验 crc 用
func (r *frameReader) peekN(n int) ([]byte, bool) {
	if n < 0 || len(r.buf)-r.pos < n {
		return nil, false
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n
	return b, true
}

//abridged transport
//短包 len/4<127 1 字节长度 最高位是 quick ack
//长包 1 字节 0x7f 再 3 字节小端长度

type AbridgedCodec struct {
	inboundBudget
	state     int
	packetLen [4]byte
	needAck   bool
	crypto    *obfuscatedCrypto
}

func newAbridgedCodec(crypto *obfuscatedCrypto) *AbridgedCodec {
	return &AbridgedCodec{state: stateWaitLength1, crypto: crypto}
}

func (c *AbridgedCodec) Protocol() string {
	if c.crypto != nil {
		return "obfuscated+abridged"
	}
	return "abridged"
}

func (c *AbridgedCodec) Encode(payload []byte) ([]byte, error) {
	return c.EncodeInto(payload, nil)
}

// EncodeInto encodes into dst's capacity when it is large enough.
func (c *AbridgedCodec) EncodeInto(payload, dst []byte) ([]byte, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	size := len(payload) / 4
	need := 1 + len(payload)
	if size >= 127 {
		need = 4 + len(payload)
	}
	var buf []byte
	if cap(dst) >= need {
		buf = dst[:need]
	} else {
		buf = make([]byte, need)
	}
	if size < 127 {
		buf[0] = byte(size)
		copy(buf[1:], payload)
	} else {
		binary.LittleEndian.PutUint32(buf, uint32(size<<8|127))
		copy(buf[4:], payload)
	}
	return c.crypto.encryptBlock(buf), nil
}

func (c *AbridgedCodec) Decode(conn CodecReader) (bool, []byte, error) {
	in, err := newFrameReader(conn, c.crypto.decryptBlock)
	if err != nil {
		return false, nil, err
	}
	if in.remaining() == 0 {
		return false, nil, nil
	}

	var n int
	switch c.state {
	case stateWaitLength1:
		b, ok := in.readN(1)
		if !ok {
			return false, nil, ErrUnexpectedEOF
		}
		c.packetLen[0] = b[0]
		c.needAck = c.packetLen[0]>>7 == 1

		if c.packetLen[0]&0x7f < 0x7f {
			c.state = stateWaitLength1Pak
			n = int(c.packetLen[0]&0x7f) << 2
			if !validPayloadLen(n) {
				return false, nil, ErrBadLength
			}
		} else {
			c.state = stateWaitLength3
			b, ok = in.readN(3)
			if !ok {
				return false, nil, ErrUnexpectedEOF
			}
			c.packetLen[1], c.packetLen[2], c.packetLen[3] = b[0], b[1], b[2]
			c.state = stateWaitLength3Pak
			n = c.extPayloadLen()
			if n < 0 {
				return false, nil, ErrBadLength
			}
		}
		return c.finishPayload(in, n)

	case stateWaitLength1Pak:
		n = int(c.packetLen[0]&0x7f) << 2
		if !validPayloadLen(n) {
			return false, nil, ErrBadLength
		}
		return c.finishPayload(in, n)

	case stateWaitLength3:
		b, ok := in.readN(3)
		if !ok {
			return false, nil, ErrUnexpectedEOF
		}
		c.packetLen[1], c.packetLen[2], c.packetLen[3] = b[0], b[1], b[2]
		c.state = stateWaitLength3Pak
		n = c.extPayloadLen()
		if n < 0 {
			return false, nil, ErrBadLength
		}
		return c.finishPayload(in, n)

	case stateWaitLength3Pak:
		n = c.extPayloadLen()
		if n < 0 {
			return false, nil, ErrBadLength
		}
		return c.finishPayload(in, n)
	}

	return false, nil, fmt.Errorf("abridged: unknown state %d", c.state)
}

func (c *AbridgedCodec) extPayloadLen() int {
	n := (int(c.packetLen[1]) | int(c.packetLen[2])<<8 | int(c.packetLen[3])<<16) << 2
	if n <= 0 || n%4 != 0 {
		return -1
	}
	if n > maxFrameSize {
		return -1
	}
	return n
}

func (c *AbridgedCodec) finishPayload(in *frameReader, n int) (bool, []byte, error) {
	if err := c.reserve(n); err != nil {
		return false, nil, err
	}
	b, ok := in.readN(n)
	if !ok {
		return false, nil, ErrUnexpectedEOF
	}
	if len(b) <= 8 {
		return false, nil, ErrUnexpectedEOF
	}
	c.state = stateWaitLength1
	return c.needAck, b, nil
}

//intermediate transport
//4 字节小端长度 最高位是 quick ack

// intermediate 和 padded 共用
type intermediateDecoder struct {
	inboundBudget
	state     int
	packetLen uint32
	needAck   bool
	padding   bool //padded intermediate
	crypto    *obfuscatedCrypto
}

func (c *intermediateDecoder) decode(conn CodecReader) (bool, []byte, error) {
	in, err := newFrameReader(conn, c.crypto.decryptBlock)
	if err != nil {
		return false, nil, err
	}
	if in.remaining() == 0 {
		return false, nil, nil
	}

	if c.state == stateWaitLength {
		b, ok := in.readN(4)
		if !ok {
			return false, nil, ErrUnexpectedEOF
		}
		c.packetLen = binary.LittleEndian.Uint32(b)
		c.needAck = c.packetLen>>31 == 1
		c.state = stateWaitPacket
	}

	n := int(c.packetLen & 0x7fffffff)
	if c.padding {
		//padded length includes pad
		if n <= 0 || n > maxFrameSize {
			return false, nil, ErrBadLength
		}
	} else {
		if !validPayloadLen(n) || n > maxFrameSize {
			return false, nil, ErrBadLength
		}
	}

	if err := c.reserve(n); err != nil {
		return false, nil, err
	}
	b, ok := in.readN(n)
	if !ok {
		return false, nil, ErrUnexpectedEOF
	}
	if c.padding {
		pad := n % 4
		if n-pad <= 0 {
			return false, nil, ErrBadLength
		}
		b = b[:n-pad]
	}
	c.state = stateWaitLength
	return c.needAck, b, nil
}

func (c *intermediateDecoder) encode(payload []byte) ([]byte, error) {
	return c.encodeInto(payload, nil)
}

func (c *intermediateDecoder) encodeInto(payload, dst []byte) ([]byte, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	need := 4 + len(payload)
	var buf []byte
	if cap(dst) >= need {
		buf = dst[:need]
	} else {
		buf = make([]byte, need)
	}
	binary.LittleEndian.PutUint32(buf, uint32(len(payload)))
	copy(buf[4:], payload)
	return c.crypto.encryptBlock(buf), nil
}

type IntermediateCodec struct {
	dec intermediateDecoder
}

func (c *IntermediateCodec) SetInboundBudget(b *Budget) { c.dec.SetInboundBudget(b) }
func (c *IntermediateCodec) TakeReservedBytes() int64   { return c.dec.TakeReservedBytes() }

func newIntermediateCodec(crypto *obfuscatedCrypto) *IntermediateCodec {
	return &IntermediateCodec{dec: intermediateDecoder{state: stateWaitLength, crypto: crypto}}
}

func (c *IntermediateCodec) Protocol() string {
	if c.dec.crypto != nil {
		return "obfuscated+intermediate"
	}
	return "intermediate"
}

func (c *IntermediateCodec) Encode(payload []byte) ([]byte, error) {
	return c.dec.encode(payload)
}

func (c *IntermediateCodec) EncodeInto(payload, dst []byte) ([]byte, error) {
	return c.dec.encodeInto(payload, dst)
}

func (c *IntermediateCodec) Decode(conn CodecReader) (bool, []byte, error) {
	return c.dec.decode(conn)
}

//padded intermediate
//格式同 intermediate，但长度字段包含 0-3 字节随机 padding

type PaddedIntermediateCodec struct {
	dec intermediateDecoder
}

func (c *PaddedIntermediateCodec) SetInboundBudget(b *Budget) { c.dec.SetInboundBudget(b) }
func (c *PaddedIntermediateCodec) TakeReservedBytes() int64   { return c.dec.TakeReservedBytes() }

func newPaddedIntermediateCodec(crypto *obfuscatedCrypto) *PaddedIntermediateCodec {
	return &PaddedIntermediateCodec{dec: intermediateDecoder{state: stateWaitLength, padding: true, crypto: crypto}}
}

func (c *PaddedIntermediateCodec) Protocol() string {
	if c.dec.crypto != nil {
		return "obfuscated+padded_intermediate"
	}
	return "padded_intermediate"
}

func (c *PaddedIntermediateCodec) Encode(payload []byte) ([]byte, error) {
	return c.EncodeInto(payload, nil)
}

func (c *PaddedIntermediateCodec) EncodeInto(payload, dst []byte) ([]byte, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	if len(payload)%4 != 0 {
		return nil, fmt.Errorf("%w: padded payload %d not 4-aligned", ErrBadLength, len(payload))
	}
	//fix: pad 0-3 bytes, length counts padding
	var rb [1]byte
	pad := 0
	if _, err := cr.Read(rb[:]); err == nil {
		pad = int(rb[0] % 4)
	}
	need := 4 + len(payload) + pad
	var buf []byte
	if cap(dst) >= need {
		buf = dst[:need]
	} else {
		buf = make([]byte, need)
	}
	binary.LittleEndian.PutUint32(buf, uint32(len(payload)+pad))
	copy(buf[4:], payload)
	if pad > 0 {
		_, _ = cr.Read(buf[4+len(payload):])
	}
	return c.dec.crypto.encryptBlock(buf), nil
}

func (c *PaddedIntermediateCodec) Decode(conn CodecReader) (bool, []byte, error) {
	return c.dec.decode(conn)
}

//full transport
//4 字节总长度 + 4 字节 seqno + payload + 4 字节 crc32
//第一包 seqno=0 用来探测
//不支持 quick ack

type FullCodec struct {
	inboundBudget
	recvSeqNo int32
	sendSeqNo atomic.Int32 //concurrent ec writers race
}

func newFullCodec() *FullCodec { return new(FullCodec) }

func (c *FullCodec) Protocol() string { return "full" }

func (c *FullCodec) Encode(payload []byte) ([]byte, error) {
	return c.EncodeInto(payload, nil)
}

func (c *FullCodec) EncodeInto(payload, dst []byte) ([]byte, error) {
	totalLen := 4 + 4 + len(payload) + 4 //长度+seqno+payload+crc32
	var buf []byte
	if cap(dst) >= totalLen {
		buf = dst[:totalLen]
	} else {
		buf = make([]byte, totalLen)
	}
	binary.LittleEndian.PutUint32(buf, uint32(totalLen))
	//seqno 0,1,2...
	binary.LittleEndian.PutUint32(buf[4:], uint32(c.sendSeqNo.Add(1)-1))
	copy(buf[8:], payload)
	checksum := crc32.ChecksumIEEE(buf[:8+len(payload)])
	binary.LittleEndian.PutUint32(buf[8+len(payload):], checksum)
	return buf, nil
}

func (c *FullCodec) Decode(conn CodecReader) (bool, []byte, error) {
	in, err := newFrameReader(conn, nil)
	if err != nil {
		return false, nil, err
	}
	if in.remaining() == 0 {
		return false, nil, nil
	}

	//full 没有持续长度状态 整帧必须在 buffer 里
	//先 peek 校验 crc 再一次性 discard
	b, ok := in.peekN(4)
	if !ok {
		return false, nil, ErrUnexpectedEOF
	}
	totalLen := int(binary.LittleEndian.Uint32(b))
	if totalLen < 12 {
		return false, nil, fmt.Errorf("%w: full: totalLen %d < 12", ErrBadLength, totalLen)
	}
	if totalLen > maxFrameSize {
		return false, nil, fmt.Errorf("%w: full: totalLen %d > max", ErrBadLength, totalLen)
	}

	remainLen := totalLen - 4
	if err := c.reserve(totalLen); err != nil {
		return false, nil, err
	}
	b, ok = in.peekN(remainLen)
	if !ok {
		return false, nil, ErrUnexpectedEOF
	}
	_, _ = conn.Discard(totalLen)

	//crc32
	payloadEnd := len(b) - 4
	recvCRC := binary.LittleEndian.Uint32(b[payloadEnd:])
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(totalLen))
	h := crc32.NewIEEE()
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(b[:payloadEnd])
	if recvCRC != h.Sum32() {
		return false, nil, fmt.Errorf("%w: full: crc32 mismatch", ErrBadCRC)
	}

	//seqno 必须连续
	seq := int32(binary.LittleEndian.Uint32(b[:4]))
	if seq != c.recvSeqNo {
		return false, nil, fmt.Errorf("%w: full: seq got %d want %d", ErrBadSeq, seq, c.recvSeqNo)
	}
	c.recvSeqNo++

	return false, b[4:payloadEnd], nil
}

//外面套一层 aes-ctr

// decode/encode 直接委托 inner
// inner 的 frameReader 会逐块解密
type ObfuscatedCodec struct {
	TransportCodec
	dcID int16
}

func (c *ObfuscatedCodec) SetInboundBudget(b *Budget) {
	if bc, ok := c.TransportCodec.(BudgetedCodec); ok {
		bc.SetInboundBudget(b)
	}
}

// EncodeInto delegates to the inner codec's scratch-aware encoder.
func (c *ObfuscatedCodec) EncodeInto(payload, dst []byte) ([]byte, error) {
	if ei, ok := c.TransportCodec.(interface {
		EncodeInto([]byte, []byte) ([]byte, error)
	}); ok {
		return ei.EncodeInto(payload, dst)
	}
	return c.TransportCodec.Encode(payload)
}

func (c *ObfuscatedCodec) TakeReservedBytes() int64 {
	if bc, ok := c.TransportCodec.(BudgetedCodec); ok {
		return bc.TakeReservedBytes()
	}
	return 0
}

// obfuscated 头里的 dc id
func (c *ObfuscatedCodec) DcID() int16 { return c.dcID }

//探测 transport 的主入口
//看开头几个字节 选 codec
//obfuscated 还要做 64 字节握手派生 ctr key
//顺序 abridged intermediate padded full obfuscated

func NewCodec(conn CodecReader) (TransportCodec, error) {
	rData, err := conn.Peek(-1)
	if err != nil && len(rData) == 0 {
		return nil, err
	}
	if len(rData) == 0 {
		return nil, ErrUnexpectedEOF
	}

	//1 abridged 0xef
	if rData[0] == abridgedFlag {
		_, _ = conn.Discard(1)
		return newAbridgedCodec(nil), nil
	}

	if len(rData) < 4 {
		return nil, ErrUnexpectedEOF
	}
	firstInt := binary.LittleEndian.Uint32(rData)

	//2 intermediate
	if firstInt == intermediateFlag {
		_, _ = conn.Discard(4)
		return newIntermediateCodec(nil), nil
	}

	//3 padded intermediate
	if firstInt == paddedIntermediateFlag {
		_, _ = conn.Discard(4)
		return newPaddedIntermediateCodec(nil), nil
	}

	//4 full 没魔法 看 offset 4 的大端 seqno
	if len(rData) >= 12 && binary.BigEndian.Uint32(rData[4:8]) == fullFlag {
		return newFullCodec(), nil
	}

	//5 obfuscated 64 字节加密头
	if len(rData) < 64 {
		return nil, ErrUnexpectedEOF
	}

	codec, _, err := newObfuscatedFromHeader(rData)
	if err != nil {
		return nil, err
	}
	_, _ = conn.Discard(64)
	return codec, nil
}

// 从 64 字节头派生 aes-ctr key 建 inner codec
// [0:8] 随机 丢掉
// [8:40] encrypt_key
// [40:56] encrypt_iv
// [56:60] protocol type 大端
// [60:62] dc_id 小端 (gobd obfuscated2 同款)
// decrypt_key = reverse(bytes[8:56])[0:32]
// decrypt_iv = reverse(bytes[8:56])[32:48]
func newObfuscatedFromHeader(rData []byte) (TransportCodec, int16, error) {
	//反向 buffer
	var tmp [48]byte
	for i := 0; i < 48; i++ {
		tmp[i] = rData[55-i]
	}

	//服务端 decrypt 用客户端的 encrypt 流
	//服务端 encrypt 用反推出来的流
	enc, err := newAESCTR(tmp[:32], tmp[32:48])
	if err != nil {
		return nil, 0, fmt.Errorf("%w: create encrypt CTR: %v", ErrBadCrypto, err)
	}
	dec, err := newAESCTR(rData[8:40], rData[40:56])
	if err != nil {
		return nil, 0, fmt.Errorf("%w: create decrypt CTR: %v", ErrBadCrypto, err)
	}

	//原地解 header 拿 protocol 和 dc id
	//ctr 要从 0 开始走 所以 64 字节全 xor 一遍
	headerCopy := make([]byte, 64)
	copy(headerCopy, rData[:64])
	dec.XORKeyStream(headerCopy, headerCopy)

	protocolType := binary.BigEndian.Uint32(headerCopy[56:60])
	dcID := int16(binary.LittleEndian.Uint16(headerCopy[60:62])) //fix: dc_id is little endian, 2 bytes
	if dcID == 0 {
		return nil, 0, fmt.Errorf("%w: invalid dc_id=0", ErrBadMagic)
	}

	crypto := newObfuscatedCrypto(dec, enc)

	var inner TransportCodec
	switch protocolType {
	case obfuscatedAbridgedFlag:
		inner = newAbridgedCodec(crypto)
	case intermediateFlag:
		inner = newIntermediateCodec(crypto)
	case paddedIntermediateFlag:
		inner = newPaddedIntermediateCodec(crypto)
	default:
		return nil, 0, fmt.Errorf("%w: unsupported protocol 0x%08x in obfuscated header", ErrBadMagic, protocolType)
	}

	return &ObfuscatedCodec{TransportCodec: inner, dcID: dcID}, dcID, nil
}

//transport 错误

var (
	//数据不够 等更多
	ErrUnexpectedEOF = errors.New("mtp: incomplete packet, need more data")

	//头不认识
	ErrBadMagic = errors.New("mtp: bad transport magic")

	//长度非法
	ErrBadLength = errors.New("mtp: bad frame length")

	//入站预算不足
	ErrInboundBudget = errors.New("mtp: inbound frame budget exceeded")

	//full crc32挂了
	ErrBadCRC = errors.New("mtp: bad crc32")

	//fullseqno不连续
	ErrBadSeq = errors.New("mtp: bad sequence number")

	//aes-ctr 初始化失败
	ErrBadCrypto = errors.New("mtp: crypto init failed")

	//transport没实现回
	ErrTransportNotSupported = errors.New("mtp: transport not supported")
)

//小工具

func validPayloadLen(n int) bool {
	return n > 0 && n%4 == 0
}

// quick ack token
// sha256(auth_key[88:120] + 解密后的完整明文)[0:4]
// 明文用 Session.DecryptIncomingFrame 返回的 padded，不是加密 payload
func QuickAckToken(authKey, plaintext []byte) uint32 {
	if len(authKey) < 120 {
		return 0
	}
	h := sha256.New()
	h.Write(authKey[88:120])
	h.Write(plaintext)
	sum := h.Sum(nil)
	return binary.LittleEndian.Uint32(sum[0:4])
}

// quick ack 的 4 字节响应
// 直接裸写连接，不要走 Encode，写操作要和 Encode 串行
type QuickAcker interface {
	QuickAckResponse(token uint32) [4]byte
}

const quickAckFlag = uint32(1 << 31)

func ackBytes(token uint32, order binary.ByteOrder) [4]byte {
	var raw [4]byte
	order.PutUint32(raw[:], (token&^quickAckFlag)|quickAckFlag)
	return raw
}

// quick ack 响应 abridged
func (c *AbridgedCodec) QuickAckResponse(token uint32) [4]byte {
	raw := ackBytes(token, binary.BigEndian)
	if c.crypto != nil {
		b := c.crypto.encryptBlock(raw[:])
		copy(raw[:], b)
	}
	return raw
}

// quick ack 响应 intermediate
func (c *IntermediateCodec) QuickAckResponse(token uint32) [4]byte {
	raw := ackBytes(token, binary.LittleEndian)
	if c.dec.crypto != nil {
		b := c.dec.crypto.encryptBlock(raw[:])
		copy(raw[:], b)
	}
	return raw
}

// quick ack 响应 padded intermediate
func (c *PaddedIntermediateCodec) QuickAckResponse(token uint32) [4]byte {
	raw := ackBytes(token, binary.LittleEndian)
	if c.dec.crypto != nil {
		b := c.dec.crypto.encryptBlock(raw[:])
		copy(raw[:], b)
	}
	return raw
}

// obfuscated 套壳直接委托 inner
func (c *ObfuscatedCodec) QuickAckResponse(token uint32) [4]byte {
	if q, ok := c.TransportCodec.(QuickAcker); ok {
		return q.QuickAckResponse(token)
	}
	return [4]byte{}
}
