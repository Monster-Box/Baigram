package mtp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/mt"
)

// 从字节切片读 tl
type TLReader struct {
	b   []byte
	off int
}

// 包一层 b
func NewTLReader(b []byte) *TLReader {
	return &TLReader{b: b, off: 0}
}

// 剩余字节
func (r *TLReader) Remaining() int { return len(r.b) - r.off }

// 当前读位置
func (r *TLReader) Offset() int { return r.off }

// 底层buffer
func (r *TLReader) Bytes() []byte { return r.b }

// 跳过n字节
func (r *TLReader) Skip(n int) error {
	if r.Remaining() < n {
		return ErrShortBuffer
	}
	r.off += n
	return nil
}

// uint32 tl int
func (r *TLReader) ReadUint32() (uint32, error) {
	if r.Remaining() < 4 {
		return 0, ErrShortBuffer
	}
	v := binary.LittleEndian.Uint32(r.b[r.off : r.off+4])
	r.off += 4
	return v, nil
}

// int32
func (r *TLReader) ReadInt32() (int32, error) {
	v, err := r.ReadUint32()
	return int32(v), err
}

// int64 tl long
func (r *TLReader) ReadInt64() (int64, error) {
	if r.Remaining() < 8 {
		return 0, ErrShortBuffer
	}
	v := int64(binary.LittleEndian.Uint64(r.b[r.off : r.off+8]))
	r.off += 8
	return v, nil
}

// uint64
func (r *TLReader) ReadUint64() (uint64, error) {
	if r.Remaining() < 8 {
		return 0, ErrShortBuffer
	}
	v := binary.LittleEndian.Uint64(r.b[r.off : r.off+8])
	r.off += 8
	return v, nil
}

// float64 tl double
func (r *TLReader) ReadDouble() (float64, error) {
	if r.Remaining() < 8 {
		return 0, ErrShortBuffer
	}
	v := binary.LittleEndian.Uint64(r.b[r.off : r.off+8])
	r.off += 8
	return math.Float64frombits(v), nil //double 就是裸 uint64 bits
}

// 16 字节 int128
func (r *TLReader) ReadInt128() ([]byte, error) {
	return r.ReadNBytes(16)
}

// 32 字节 int256
func (r *TLReader) ReadInt256() ([]byte, error) {
	return r.ReadNBytes(32)
}

// 读 n 字节
func (r *TLReader) ReadNBytes(n int) ([]byte, error) {
	if r.Remaining() < n {
		return nil, ErrShortBuffer
	}
	v := make([]byte, n)
	copy(v, r.b[r.off:r.off+n])
	r.off += n
	return v, nil
}

// 读 mtproto bytes or string
// 短格式 len<=253 1 字节长度 + data + 0-3 padding
// 长格式 len>253 0xfe + 3 字节小端长度 + data + 0-3 padding
func (r *TLReader) ReadBytes() ([]byte, error) {
	if r.Remaining() == 0 {
		return nil, ErrShortBuffer
	}

	first := r.b[r.off]

	if first < 254 {
		//短格式
		l := int(first)
		r.off++
		if r.Remaining() < l {
			return nil, fmt.Errorf("%w: short bytes need %d, have %d", ErrShortBuffer, l, r.Remaining())
		}
		v := make([]byte, l)
		copy(v, r.b[r.off:r.off+l])
		r.off += l
		//跳过 padding
		pad := (4 - ((1 + l) % 4)) % 4
		if r.Remaining() < pad {
			return nil, ErrShortBuffer
		}
		r.off += pad
		return v, nil
	}

	//长格式 0xfe
	if r.Remaining() < 4 {
		return nil, ErrShortBuffer
	}
	l := int(uint32(r.b[r.off+1]) | uint32(r.b[r.off+2])<<8 | uint32(r.b[r.off+3])<<16)
	r.off += 4
	if r.Remaining() < l {
		return nil, fmt.Errorf("%w: long bytes need %d, have %d", ErrShortBuffer, l, r.Remaining())
	}
	v := make([]byte, l)
	copy(v, r.b[r.off:r.off+l])
	r.off += l
	pad := (4 - (l % 4)) % 4
	if r.Remaining() < pad {
		return nil, ErrShortBuffer
	}
	r.off += pad
	return v, nil
}

// string 跟 bytes 一样
func (r *TLReader) ReadString() (string, error) {
	b, err := r.ReadBytes()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// 读 vector 头 ctor + count 返回 count
// 不是 vector 返回 -1
func (r *TLReader) ReadVector() (int, error) {
	if r.Remaining() < 8 {
		return 0, ErrShortBuffer
	}
	ctor := binary.LittleEndian.Uint32(r.b[r.off : r.off+4])
	if ctor != bin.TypeVector {
		return -1, fmt.Errorf("not a vector: ctor=0x%08x", ctor)
	}
	count := int(binary.LittleEndian.Uint32(r.b[r.off+4 : r.off+8]))
	r.off += 8
	return count, nil
}

// 看下一个 ctor 不消费
func (r *TLReader) PeekCtor() (uint32, error) {
	if r.Remaining() < 4 {
		return 0, ErrShortBuffer
	}
	return binary.LittleEndian.Uint32(r.b[r.off : r.off+4]), nil
}

//tl writer

// 往字节切片写 tl
type TLWriter struct {
	b []byte
}

// 预分配 cap
func NewTLWriter(cap int) *TLWriter {
	return &TLWriter{b: make([]byte, 0, cap)}
}

// 写好的字节
func (w *TLWriter) Bytes() []byte { return w.b }

// 已写长度
func (w *TLWriter) Len() int { return len(w.b) }

// 写 uint32
func (w *TLWriter) WriteUint32(v uint32) {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, v)
	w.b = append(w.b, b...)
}

// 写 int32
func (w *TLWriter) WriteInt32(v int32) { w.WriteUint32(uint32(v)) }

// 写 int64
func (w *TLWriter) WriteInt64(v int64) {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(v))
	w.b = append(w.b, b...)
}

// 写 uint64
func (w *TLWriter) WriteUint64(v uint64) {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, v)
	w.b = append(w.b, b...)
}

// 写 double 裸 bits
func (w *TLWriter) WriteDouble(v float64) {
	w.WriteUint64(math.Float64bits(v))
}

// 写原始字节
func (w *TLWriter) WriteBytes(b []byte) {
	w.b = append(w.b, b...)
}

// 写 mtproto bytes
func (w *TLWriter) WriteBytesTL(v []byte) {
	w.b = PutBytes(w.b, v)
}

// 写 mtproto string
func (w *TLWriter) WriteStringTL(s string) {
	w.b = PutBytes(w.b, []byte(s))
}

// 写 int128
func (w *TLWriter) WriteInt128(v [16]byte) {
	w.b = append(w.b, v[:]...)
}

// 写 int256
func (w *TLWriter) WriteInt256(v [32]byte) {
	w.b = append(w.b, v[:]...)
}

// 写 vector 头
func (w *TLWriter) WriteVectorHeader(count int) {
	w.WriteUint32(bin.TypeVector)
	w.WriteInt32(int32(count))
}

// 写原始字节
func (w *TLWriter) WriteRaw(b []byte) {
	w.b = append(w.b, b...)
}

//frame 解析
//codec 吐出一帧后 看 auth_key_id 是不是 0
//0 是握手明文 非 0 是加密消息

// frame 类型
type FrameType int

const (
	FrameTypeUnencrypted FrameType = iota //auth_key_id == 0 握手明文
	FrameTypeEncrypted                    //auth_key_id != 0 加密 rpc
)

// 解出来的 frame 还没解密
type Frame struct {
	Type      FrameType
	AuthKeyID []byte //8 字节 明文帧为 nil
	MsgID     int64  //明文帧的 msg_id，加密帧为0 真值在解密后的envelope
	Body      []byte //明文帧是 tl body 加密帧是整帧
}

// 把 transport payload 拆成 frame
// 明文 auth_key_id(8 个 0)+msg_id(8)+msg_len(4)+body
// 加密 auth_key_id(8)+msg_key(16)+encrypted_data
// 加密帧 body 存整帧 session 解密时自己切
func ReadFrame(payload []byte) (*Frame, error) {
	if len(payload) < 8 {
		return nil, fmt.Errorf("%w: frame too short (%d bytes)", ErrShortBuffer, len(payload))
	}

	//全 0 就是明文
	if isAllZero(payload[:8]) {
		if len(payload) < 20 {
			return nil, fmt.Errorf("%w: unencrypted frame too short (%d bytes)", ErrShortBuffer, len(payload))
		}
		msgID := int64(binary.LittleEndian.Uint64(payload[8:16]))
		msgLen := int(binary.LittleEndian.Uint32(payload[16:20]))
		if len(payload) < 20+msgLen {
			return nil, fmt.Errorf("%w: body truncated (need %d, have %d)", ErrShortBuffer, msgLen, len(payload)-20)
		}
		//body 必须拷出来
		//payload 可能还指着 bufio 的 buffer
		//下一帧 fill 会把这块冲掉 加密回包还没写完就出问题
		bodyCopy := make([]byte, msgLen)
		copy(bodyCopy, payload[20:20+msgLen])
		return &Frame{
			Type:      FrameTypeUnencrypted,
			AuthKeyID: nil,
			MsgID:     msgID,
			Body:      bodyCopy,
		}, nil
	}

	//加密帧
	//fix: payload[8:16] 是 msg_key 前 8 字节，不是 msg_id
	//真 msg_id 在解密后的 envelope 里，这里填 0 防止上层误用
	return &Frame{
		Type:      FrameTypeEncrypted,
		AuthKeyID: payload[:8],
		MsgID:     0,
		Body:      payload,
	}, nil
}

// 拼明文帧 auth_key_id(0)+msg_id(8)+msg_len(4)+body
func WritePlainFrame(msgID int64, body []byte) []byte {
	buf := make([]byte, 20+len(body))
	//auth_key_id 本来就是 0
	binary.LittleEndian.PutUint64(buf[8:16], uint64(msgID))
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(body)))
	copy(buf[20:], body)
	return buf
}

//加密消息里的明文信封

// salt(8)+session_id(8)+msg_id(8)+seq_no(4)+msg_len(4)+body
type Envelope struct {
	Salt      int64
	SessionID int64
	MsgID     int64
	SeqNo     int32
	Body      []byte //tl rpc body
}

// 从解密后的明文里读信封
func ReadEnvelope(plaintext []byte) (*Envelope, error) {
	if len(plaintext) < 32 {
		return nil, fmt.Errorf("%w: envelope too short (%d)", ErrShortBuffer, len(plaintext))
	}
	msgLen := int(binary.LittleEndian.Uint32(plaintext[28:32]))
	if msgLen < 0 || msgLen%4 != 0 {
		return nil, fmt.Errorf("%w: envelope msg_len %d", ErrBadLength, msgLen)
	}
	if len(plaintext) < 32+msgLen {
		return nil, fmt.Errorf("%w: envelope body truncated", ErrShortBuffer)
	}
	if pad := len(plaintext) - 32 - msgLen; pad > 1024 {
		return nil, fmt.Errorf("%w: envelope padding %d", ErrBadLength, pad)
	}
	return &Envelope{
		Salt:      int64(binary.LittleEndian.Uint64(plaintext[0:8])),
		SessionID: int64(binary.LittleEndian.Uint64(plaintext[8:16])),
		MsgID:     int64(binary.LittleEndian.Uint64(plaintext[16:24])),
		SeqNo:     int32(binary.LittleEndian.Uint32(plaintext[24:28])),
		Body:      plaintext[32 : 32+msgLen],
	}, nil
}

// 拼服务端回包信封
func WriteEnvelope(salt, sessionID, msgID int64, seqNo int32, body []byte) []byte {
	buf := make([]byte, 32+len(body))
	binary.LittleEndian.PutUint64(buf[0:8], uint64(salt))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(sessionID))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(msgID))
	binary.LittleEndian.PutUint32(buf[24:28], uint32(seqNo))
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(body)))
	copy(buf[32:], body)
	return buf
}

//rpc_result rpc_error

//rpc_result#f35c6d01 req_msg_id:long result:Object = RpcResult
//rpc_error#2144ca19 error_code:int error_message:string = RpcError

// 包 rpc_result
func RPCResult(reqMsgID int64, result []byte) []byte {
	out := make([]byte, 4+8+len(result))
	binary.LittleEndian.PutUint32(out[0:4], mt.RPCResultTypeID)
	binary.LittleEndian.PutUint64(out[4:12], uint64(reqMsgID))
	copy(out[12:], result)
	return out
}

// 拼 rpc_error
func RPCError(code int32, msg string) []byte {
	w := NewTLWriter(8 + len(msg) + 4)
	w.WriteUint32(mt.RPCErrorTypeID)
	w.WriteInt32(code)
	w.b = PutString(w.b, msg)
	return w.Bytes()
}

// bare tl error payload
func ProtoError(code int32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, uint32(-code))
	return b
}

//ctor 表 给日志用

// by layerx
const (
	CtorResPQ              = mt.ResPQTypeID
	CtorServerDHParamsOk   = mt.ServerDHParamsOkTypeID
	CtorDhGenOk            = mt.DhGenOkTypeID
	CtorDhGenRetry         = mt.DhGenRetryTypeID
	CtorMsgsAck            = mt.MsgsAckTypeID
	CtorPing               = mt.PingRequestTypeID
	CtorPong               = mt.PongTypeID
	CtorMsgContainer       = mt.MsgContainerTypeID
	CtorGzipPacked         = mt.GzipPackedTypeID
	CtorNewSessionCreated  = mt.NewSessionCreatedTypeID
	CtorBadMsgNotification = mt.BadMsgNotificationTypeID
	CtorBadServerSalt      = mt.BadServerSaltTypeID
	//p_q_inner_data 变体
	CtorPQInnerData       = mt.PQInnerDataTypeID
	CtorPQInnerDataDc     = mt.PQInnerDataDCTypeID
	CtorPQInnerDataTempDc = mt.PQInnerDataTempDCTypeID
	//server_DH_inner_data
	CtorServerDHInnerData = mt.ServerDHInnerDataTypeID
	//client_DH_inner_data
	CtorClientDHInnerData = mt.ClientDHInnerDataTypeID
)

// gobd 的 schema 没收录这个变体 只能本地写
const CtorPQInnerDataTemp = 0x3c6a84d4 //p_q_inner_data_temp

// CtorName 查 ctor 名字
// 先按 layer 查 layerx 再查 mt 传输层表
func CtorName(ctor uint32) string {
	for _, l := range layerx.Layers() {
		if s, ok := layerx.SymOf(l, ctor); ok {
			return layerx.SymName(s)
		}
	}
	if name, ok := mtCtorNames[ctor]; ok {
		return name
	}
	return fmt.Sprintf("0x%08x", ctor)
}

// mt 传输层 ctor 名字表 启动建一次
// gobd 给的名字带 #hash 切掉
var mtCtorNames = func() map[uint32]string {
	m := mt.TypesMap()
	for id, name := range m {
		if i := strings.IndexByte(name, '#'); i > 0 {
			m[id] = name[:i]
		}
	}
	m[CtorPQInnerDataTemp] = "p_q_inner_data_temp"
	return m
}()

// CtorNameAt 按客户端声明的 layer 查
// 查不到回退 CtorName
func CtorNameAt(layer int, ctor uint32) string {
	if layer > 0 && int64(layer) <= int64(layerx.Canon) {
		l := layerx.Layer(layer)
		if layerx.Known(l) {
			if s, ok := layerx.SymOf(l, ctor); ok {
				return layerx.SymName(s)
			}
		}
	}
	return CtorName(ctor)
}

//小工具

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// msg_id 校验
var (
	ErrMsgIDParity    = errors.New("mtp: invalid msg_id parity")
	ErrMsgIDMonotonic = errors.New("mtp: msg_id not monotonic")
	//客户端重传已经收过 通常是 ack 丢了
	//要再 ack一次 但不能重复执行
	ErrDuplicateMsgID = errors.New("mtp: duplicate msg_id")
)

// msg_id 必须 %4==0 且递增
func CheckMsgID(msgID, lastMsgID int64) error {
	if msgID%4 != 0 {
		return fmt.Errorf("%w: %d", ErrMsgIDParity, msgID)
	}
	if msgID <= lastMsgID {
		return fmt.Errorf("%w: %d <= %d", ErrMsgIDMonotonic, msgID, lastMsgID)
	}
	return nil
}

// seq_no 奇数就是内容消息
func IsContent(seqNo int32) bool { return seqNo%2 == 1 }
