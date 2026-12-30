package mtp

import (
	"bytes"
	"compress/gzip"
	"crypto/aes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"sync"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

var msgKeyHashPool = sync.Pool{New: func() any { return sha256.New() }}

// 一次请求里所有 gzip 层解压后总量上限
// 单层已经有 maxFrameSize 但嵌套 gzip 能把 16mb 撑到 100mb+
const maxGzipExpandedTotal int64 = 32 << 20

// gzip 炸弹
var ErrGzipExpandTooLarge = errors.New("mtp: gzip expansion limit exceeded")

//消息方向 决定 aes key 从 auth_key 哪一段取
//客户端到服务端 x=0 auth_key[88:120]
//服务端到客户端 x=8 auth_key[96:128]

// 消息方向
type MessageSide int

const (
	SideClient MessageSide = 0 //客户端到服务端 服务端解密
	SideServer MessageSide = 1 //服务端到客户端 服务端加密
)

// 取 x
func getX(side MessageSide) int {
	if side == SideServer {
		return 8
	}
	return 0
}

//msg_key = sha256(auth_key[88+x:120+x]+plaintext)[8:24]

// 算 16 字节 msg_key
func MsgKey(authKey, plaintext []byte, side MessageSide) [16]byte {
	x := getX(side)
	h := msgKeyHashPool.Get().(hash.Hash)
	h.Reset()
	_, _ = h.Write(authKey[88+x : 120+x])
	_, _ = h.Write(plaintext)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	msgKeyHashPool.Put(h)
	var out [16]byte
	copy(out[:], sum[8:24])
	return out
}

// 从 msg_key 派生 aes key or iv，全部写进调用方栈上数组，不产生堆分配。
// sha256_a = sha256(msg_key+auth_key[x:x+36])
// sha256_b = sha256(auth_key[40+x:76+x]+msg_key)
// key = a[0:8]+b[8:24]+a[24:32]
// iv = b[0:8]+a[8:24]+b[24:32]
func deriveAESKeyIVInto(authKey, msgKey []byte, side MessageSide, key, iv *[32]byte) {
	x := getX(side)
	var buf [52]byte
	copy(buf[:16], msgKey)
	copy(buf[16:52], authKey[x:x+36])
	sha256A := sha256.Sum256(buf[:])
	copy(buf[:36], authKey[40+x:76+x])
	copy(buf[36:52], msgKey)
	sha256B := sha256.Sum256(buf[:])

	copy(key[0:8], sha256A[0:8])
	copy(key[8:24], sha256B[8:24])
	copy(key[24:32], sha256A[24:32])

	copy(iv[0:8], sha256B[0:8])
	copy(iv[8:24], sha256A[8:24])
	copy(iv[24:32], sha256B[24:32])
}

//mtproto padding
//补 12-1023 字节随机 让明文对齐 16
//pad = 16 + (16 - len%16)

func encryptedPaddingLen(n int) int {
	return 16 + (16 - n%16)
}

func padPlaintext(plaintext []byte) []byte {
	pad := encryptedPaddingLen(len(plaintext))
	out := make([]byte, len(plaintext)+pad)
	copy(out, plaintext)
	_, _ = rand.Read(out[len(plaintext):])
	return out
}

// 去掉 padding
// mtproto 不存 padding 长度 用 envelope 的 msg_len
func unpadPlaintext(padded []byte, msgLen int) []byte {
	if msgLen > len(padded) {
		return padded
	}
	return padded[:msgLen]
}

//消息加解密

// 用 auth_key 加密明文 服务端到客户端
// 返回 auth_key_id(8)+msg_key(16)+encrypted
// plaintext 应该是完整 envelope
func EncryptData(authKey, authKeyID, plaintext []byte, side MessageSide) ([]byte, error) {
	return encryptDataWithRand(authKey, authKeyID, plaintext, side, rand.Reader)
}

// encryptDataWithRand encrypts into a single allocation: the wire buffer itself
// holds header(24)+plaintext+padding, encrypted in place. rng may be a buffered
// reader to amortize getrandom syscalls.
func encryptDataWithRand(authKey, authKeyID, plaintext []byte, side MessageSide, rng io.Reader) ([]byte, error) {
	if len(authKey) != 256 {
		return nil, fmt.Errorf("auth_key must be 256 bytes, got %d", len(authKey))
	}
	if len(authKeyID) != 8 {
		return nil, fmt.Errorf("auth_key_id must be 8 bytes, got %d", len(authKeyID))
	}
	if rng == nil {
		rng = rand.Reader
	}

	pad := encryptedPaddingLen(len(plaintext))
	out := make([]byte, 24+len(plaintext)+pad)
	plain := out[24:]
	copy(plain, plaintext)
	if _, err := io.ReadFull(rng, plain[len(plaintext):]); err != nil {
		return nil, fmt.Errorf("encrypt padding: %w", err)
	}

	msgKey := MsgKey(authKey, plain, side)
	var key, iv [32]byte
	deriveAESKeyIVInto(authKey, msgKey[:], side, &key, &iv)
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, fmt.Errorf("encrypt: %w", err)
	}
	copy(out[:8], authKeyID)
	copy(out[8:24], msgKey[:])
	ige := IGE{block: block}
	if err := ige.EncryptIGEInPlace(plain, iv[:]); err != nil {
		return nil, fmt.Errorf("encrypt ige: %w", err)
	}
	return out, nil
}

// 解 auth_key_id(8)+msg_key(16)+encrypted
// 返回 padded 明文 顺手校验 msg_key
func DecryptData(authKey, data []byte, side MessageSide) ([]byte, error) {
	padded := make([]byte, 0, len(data))
	return decryptDataInto(authKey, data, side, padded)
}

// decryptDataInto decrypts into dst (reusing its capacity when possible).
func decryptDataInto(authKey, data []byte, side MessageSide, dst []byte) ([]byte, error) {
	if len(data) < 24 {
		return nil, fmt.Errorf("%w: encrypted message too short (%d)", ErrShortBuffer, len(data))
	}
	if len(authKey) != 256 {
		return nil, fmt.Errorf("auth_key must be 256 bytes, got %d", len(authKey))
	}
	n := len(data) - 24
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	copy(dst, data[24:])

	msgKey := data[8:24]
	var key, iv [32]byte
	deriveAESKeyIVInto(authKey, msgKey, side, &key, &iv)
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, fmt.Errorf("decrypt: %w", err)
	}
	ige := IGE{block: block}
	if err := ige.DecryptIGEInPlace(dst, iv[:]); err != nil {
		return nil, fmt.Errorf("decrypt ige: %w", err)
	}

	//校验 msg_key
	calc := MsgKey(authKey, dst, side)
	if !bytes.Equal(calc[:], msgKey) {
		return nil, fmt.Errorf("%w: msg_key mismatch", ErrBadMsgKey)
	}
	return dst, nil
}

//session 级 信封+消息

// 拼服务端回包
// 1 建 envelope
// 2 用 auth_key 加密
func SealMessage(authKey, authKeyID []byte, salt, sessionID, msgID int64, seqNo int32, body []byte) ([]byte, error) {
	plain := WriteEnvelope(salt, sessionID, msgID, seqNo, body)
	return EncryptData(authKey, authKeyID, plain, SideServer)
}

// 解客户端消息
// 1 解密
// 2 拆 envelope
func OpenMessage(authKey, encryptedData []byte) (*Envelope, []byte, error) {
	padded, err := DecryptData(authKey, encryptedData, SideClient)
	if err != nil {
		return nil, nil, err
	}
	env, err := ReadEnvelope(padded)
	if err != nil {
		return nil, nil, err
	}
	return env, padded, nil
}

//new_session_created 建 key 之后发
//new_session_created#9ec20908 first_msg_id:long unique_id:long server_salt:long

// 拼 new_session_created
func SessionCreated(firstMsgID, uniqueID, serverSalt int64) []byte {
	w := NewTLWriter(32)
	w.WriteUint32(CtorNewSessionCreated)
	w.WriteInt64(firstMsgID)
	w.WriteInt64(uniqueID)
	w.WriteInt64(serverSalt)
	return w.Bytes()
}

//bad_msg_notification
//bad_msg_notification#a7eff811 bad_msg_id:long bad_msg_seqno:int error_code:int

// 拼 bad_msg_notification
func BadMsg(badMsgID int64, badMsgSeqNo, errorCode int32) []byte {
	w := NewTLWriter(24)
	w.WriteUint32(CtorBadMsgNotification)
	w.WriteInt64(badMsgID)
	w.WriteInt32(badMsgSeqNo)
	w.WriteInt32(errorCode)
	return w.Bytes()
}

// bad_msg 错误码
const (
	BadMsgCodeMsgIDTooLow      = 16
	BadMsgCodeMsgIDTooHigh     = 17
	BadMsgCodeMsgIDParity      = 18
	BadMsgCodeIncorrectMsgID   = 19
	BadMsgCodeContainerTooLong = 32
	BadMsgCodeSeqNoTooLow      = 33
	BadMsgCodeSeqNoTooHigh     = 34
	BadMsgCodeIncorrectSeqNo   = 35
	BadMsgCodeInvalidContainer = 48
)

//bad_server_salt
//bad_server_salt#edab447b bad_msg_id:long bad_msg_seqno:int error_code:int new_server_salt:long

// 拼 bad_server_salt
func BadSalt(badMsgID int64, badMsgSeqNo, errorCode int32, newSalt int64) []byte {
	w := NewTLWriter(32)
	w.WriteUint32(CtorBadServerSalt)
	w.WriteInt64(badMsgID)
	w.WriteInt32(badMsgSeqNo)
	w.WriteInt32(errorCode)
	w.WriteInt64(newSalt)
	return w.Bytes()
}

//msgs_ack
//msgs_ack#62d6b459 msg_ids:Vector<long> = Ack

// 拼 msgs_ack
func Ack(msgIDs []int64) []byte {
	w := NewTLWriter(8 + 8*len(msgIDs))
	w.WriteUint32(CtorMsgsAck)
	w.WriteVectorHeader(len(msgIDs))
	for _, id := range msgIDs {
		w.WriteInt64(id)
	}
	return w.Bytes()
}

//pong
//pong#347773c5 msg_id:long ping_id:long = Pong

// 拼 pong
func Pong(msgID, pingID int64) []byte {
	w := NewTLWriter(20)
	w.WriteUint32(CtorPong)
	w.WriteInt64(msgID)
	w.WriteInt64(pingID)
	return w.Bytes()
}

//msg_container 批量消息
//每个 body 是完整的内层消息帧

// 把多条消息打进 msg_container
func PackContainer(messages []ContainerMessage) []byte {
	w := NewTLWriter(8 + 20*len(messages))
	w.WriteUint32(CtorMsgContainer)
	w.WriteInt32(int32(len(messages)))
	for _, m := range messages {
		w.WriteInt64(m.MsgID)
		w.WriteInt32(m.SeqNo)
		w.WriteInt32(int32(len(m.Body)))
		w.WriteBytes(m.Body)
	}
	return w.Bytes()
}

// msg_container 里的一条
type ContainerMessage struct {
	MsgID int64
	SeqNo int32
	Body  []byte
}

//gzip_packed
//gzip_packed packed_data:string = Object

// 包 gzip_packed
func GzipPack(data []byte) []byte {
	w := NewTLWriter(4 + 4 + len(data))
	w.WriteUint32(CtorGzipPacked)
	w.WriteBytesTL(data)
	return w.Bytes()
}

//invokeWithLayer 层协商
//invokeWithLayer {X:Type} layer:int query:!X = X

const CtorInvokeWithLayer = tg.InvokeWithLayerRequestTypeID

// body 开头是不是 invokeWithLayer
func UnwrapLayer(body []byte) (bool, int32, []byte) {
	if len(body) < 12 {
		return false, 0, nil
	}
	ctor := binary.LittleEndian.Uint32(body)
	if ctor != CtorInvokeWithLayer {
		return false, 0, nil
	}
	layer := int32(binary.LittleEndian.Uint32(body[4:8]))
	//内层从第 8 字节开始
	return true, layer, body[8:]
}

//initConnection
//initConnection {X:Type} flags:# api_id:int ...
//只要跳过它找内层 query

const CtorInitConnection = tg.InitConnectionRequestTypeID

// invokeAfterMsg 强制顺序 内层在 msg_id 之后跑
const CtorInvokeAfterMsg = tg.InvokeAfterMsgRequestTypeID

// invokeWithoutUpdates gotd 启动时包 help.getConfig
const CtorInvokeWithoutUpdates = tg.InvokeWithoutUpdatesRequestTypeID

// invokeWithTakeout 导出数据时包 不关心 takeout_id
const CtorInvokeWithTakeout = tg.InvokeWithTakeoutRequestTypeID

// invokeWithBusinessConnection 内层在 connection_id string 之后
const CtorInvokeWithBusinessConnection = tg.InvokeWithBusinessConnectionRequestTypeID

// invokeWithMessagesRange 导出选中消息范围 MessageRange 固定 16 字节
const CtorInvokeWithMessagesRange = tg.InvokeWithMessagesRangeRequestTypeID

// 去掉 initConnection 返回内层 query
// flags api_id device_model system_version app_version
// system_lang_code lang_pack lang_code 都固定存在
// proxy 和 params 看 flags
// params 是 JSONValue 要小心跳 跳错内层 ctor 就乱了
func StripInit(body []byte) []byte {
	if len(body) < 4 {
		return body
	}
	ctor := binary.LittleEndian.Uint32(body)
	if ctor != CtorInitConnection {
		return body
	}
	r := NewTLReader(body)
	if _, err := r.ReadUint32(); err != nil { //ctor
		return nil
	}
	flags, err := r.ReadUint32()
	if err != nil {
		return nil
	}
	if _, err := r.ReadInt32(); err != nil { //api_id
		return nil
	}
	//固定字段 不看 flags
	for i := 0; i < 6; i++ { // device_model, system_version, app_version, system_lang_code, lang_pack, lang_code
		if _, err := r.ReadString(); err != nil {
			return nil
		}
	}
	//bit0 proxy bit1 params
	if flags&(1<<0) != 0 {
		proxyCtor, err := r.ReadUint32()
		if err != nil || proxyCtor != tg.InputClientProxyTypeID {
			return nil
		}
		if _, err := r.ReadString(); err != nil { //proxy.addr
			return nil
		}
		if _, err := r.ReadInt32(); err != nil { //proxy.port
			return nil
		}
	}
	if flags&(1<<1) != 0 {
		if err := SkipJSON(r); err != nil { //params
			return nil
		}
	}
	off := r.Offset()
	if off < 0 || off > len(body) {
		return nil
	}
	//后面就是 query
	return body[off:]
}

// initConnection 带的设备信息
type DeviceInfo struct {
	APID           int32
	DeviceModel    string
	SystemVersion  string
	AppVersion     string
	SystemLangCode string
	LangPack       string
	LangCode       string
}

// 按 api_id 猜客户端类型
// 4,5,6,24,1026,1083,2458,2521,21724 android
// 2040,17349,611335 desktop
// 8 ios
// 2496,1025907 web
// 10840 macos
// 不认识当 desktop
func (d DeviceInfo) ClientType() string {
	switch d.APID {
	case 4, 5, 6, 24, 1026, 1083, 2458, 2521, 21724:
		return "android"
	case 8:
		return "ios"
	case 2496, 1025907:
		return "web"
	case 10840:
		return "macos"
	default:
		return "desktop"
	}
}

// 给人看的平台名
func (d DeviceInfo) ClientPlatform() string {
	switch d.APID {
	case 4, 5, 6, 24, 1026, 1083, 2458, 2521, 21724:
		return "Android"
	case 8:
		return "iOS"
	case 2496, 1025907:
		return "Web"
	case 10840:
		return "macOS"
	default:
		return "Desktop"
	}
}

// 应用名
func (d DeviceInfo) ClientAppName() string {
	switch d.APID {
	case 4, 5, 6, 24, 1026, 1083, 2458, 2521, 21724:
		return "Telegram Android"
	case 8:
		return "Telegram iOS"
	case 2496, 1025907:
		return "Telegram Web"
	case 10840:
		return "Telegram macOS"
	default:
		return "Telegram Desktop"
	}
}

// app ids
func IsOfficialAppID(apiID int32) bool {
	switch apiID {
	case 4, 5, 6, 24, 1026, 1083, 2458, 2521, 21724,
		8, 2496, 1025907, 10840:
		return true
	default:
		return false
	}
}

// 从 initConnection 取设备信息
// 客户端不会裸发 外面通常套 invokeWithLayer
// 有时还有 invokeAfterMsg 先剥掉
// 不然设备信息全是空
func ParseInit(body []byte) (DeviceInfo, bool) {
	const maxWrapperDepth = 4
	for depth := 0; depth < maxWrapperDepth && len(body) >= 4; depth++ {
		switch binary.LittleEndian.Uint32(body) {
		case CtorInvokeWithLayer:
			ok, _, inner := UnwrapLayer(body)
			if !ok {
				return DeviceInfo{}, false
			}
			body = inner
			continue
		case CtorInvokeAfterMsg:
			r := NewTLReader(body[4:])
			_, _ = r.ReadInt64() //msg_id
			body = r.Bytes()[r.Offset():]
			continue
		case CtorInvokeWithoutUpdates:
			body = body[4:]
			continue
		}
		break
	}
	if len(body) < 4 {
		return DeviceInfo{}, false
	}
	ctor := binary.LittleEndian.Uint32(body)
	if ctor != CtorInitConnection {
		return DeviceInfo{}, false
	}
	r := NewTLReader(body)
	_, _ = r.ReadUint32() //ctor
	flags, _ := r.ReadUint32()
	apiID, _ := r.ReadInt32()
	deviceModel, _ := r.ReadString()
	systemVersion, _ := r.ReadString()
	appVersion, _ := r.ReadString()
	systemLangCode, _ := r.ReadString()
	langPack, _ := r.ReadString()
	langCode, _ := r.ReadString()
	if flags&(1<<0) != 0 {
		proxyCtor, err := r.ReadUint32() // InputClientProxy boxed constructor
		if err != nil || proxyCtor != tg.InputClientProxyTypeID {
			return DeviceInfo{}, false
		}
		_, _ = r.ReadString() //proxy.addr
		_, _ = r.ReadInt32()  //proxy.port
	}
	if flags&(1<<1) != 0 {
		_ = SkipJSON(r) //params
	}
	return DeviceInfo{
		APID:           apiID,
		DeviceModel:    deviceModel,
		SystemVersion:  systemVersion,
		AppVersion:     appVersion,
		SystemLangCode: systemLangCode,
		LangPack:       langPack,
		LangCode:       langCode,
	}, true
}

// 跳一个 JSONValue 递归处理 object array
const maxJSONDepth = 16

func SkipJSON(r *TLReader) error { return skipJSON(r, 0) }

func skipJSON(r *TLReader, depth int) error {
	if depth > maxJSONDepth {
		return fmt.Errorf("JSONValue nesting too deep (>%d)", maxJSONDepth)
	}
	if r.Remaining() < 4 {
		return ErrShortBuffer
	}
	ctor, _ := r.PeekCtor()
	sym, ok := layerx.SymOf(layerx.L228, ctor)
	if !ok {
		return fmt.Errorf("unknown JSONValue ctor: 0x%08x", ctor)
	}
	switch sym {
	case layerx.SymJSONNull:
		_, _ = r.ReadUint32()
	case layerx.SymJSONBool:
		_, _ = r.ReadUint32() //ctor
		_, _ = r.ReadUint32() //value bool
	case layerx.SymJSONNumber:
		_, _ = r.ReadUint32() //ctor
		_, _ = r.ReadUint64() //value double
	case layerx.SymJSONString:
		_, _ = r.ReadUint32() //ctor
		_, _ = r.ReadString() //value string
	case layerx.SymJSONArray:
		_, _ = r.ReadUint32() //ctor
		return skipJSONVec(r, depth+1)
	case layerx.SymJSONObjectValue:
		_, _ = r.ReadUint32() //ctor
		_, _ = r.ReadString() //key
		return skipJSON(r, depth+1)
	case layerx.SymJSONObject:
		_, _ = r.ReadUint32() //ctor
		return skipJSONVec(r, depth+1)
	default:
		return fmt.Errorf("unknown JSONValue ctor: 0x%08x", ctor)
	}
	return nil
}

// 跳 boxed vector<JSONValue>
func SkipJSONVec(r *TLReader) error { return skipJSONVec(r, 0) }

func skipJSONVec(r *TLReader, depth int) error {
	if depth > maxJSONDepth {
		return fmt.Errorf("JSONValue nesting too deep (>%d)", maxJSONDepth)
	}
	count, err := r.ReadVector()
	if err != nil || count < 0 {
		return err
	}
	for i := 0; i < count; i++ {
		if err := skipJSON(r, depth+1); err != nil {
			return err
		}
	}
	return nil
}

//消息分发

// 解明文握手 body
// 返回 ctor 和 ctor 之后的 reader
func ParsePlain(body []byte) (ctor uint32, r *TLReader, err error) {
	if len(body) < 4 {
		return 0, nil, ErrShortBuffer
	}
	ctor = binary.LittleEndian.Uint32(body)
	return ctor, NewTLReader(body[4:]), nil
}

// 解出来的消息类型
type MsgType int

const (
	MsgTypeRPCRequest MsgType = iota //用户 rpc
	MsgTypeRPCDrop                   //msgs_ack
	MsgTypePing                      //ping
	MsgTypeContainer                 //msg_container
	MsgTypeUnknown                   //不认识
)

// 判断消息类型
func Classify(body []byte) MsgType {
	if len(body) < 4 {
		return MsgTypeUnknown
	}
	switch binary.LittleEndian.Uint32(body) {
	case CtorMsgContainer:
		return MsgTypeContainer
	case CtorMsgsAck:
		return MsgTypeRPCDrop
	case CtorPing:
		return MsgTypePing
	default:
		return MsgTypeRPCRequest
	}
}

//剥掉所有 wrapper

// 剥 gzip invokeWithLayer initConnection 等
// 最多 8 层 防止嵌套 gzip 把循环拖死
func Unwrap(body []byte) (uint32, []byte, error) {
	budget := int64(maxGzipExpandedTotal)
	return UnwrapWithBudget(body, &budget)
}

// maxgzip
func UnwrapWithBudget(body []byte, budget *int64) (uint32, []byte, error) {
	ctor, _, rest, err := UnwrapWithBudgetLayer(body, budget)
	return ctor, rest, err
}

// also reports the declared invokeWithLayer layer
func UnwrapWithBudgetLayer(body []byte, budget *int64) (uint32, int32, []byte, error) {
	ctor, layer, rest, _, _, err := unwrapBody(body, budget, false)
	return ctor, layer, rest, err
}

// gzip 只解一次
func UnwrapWithBudgetLayerInit(body []byte, budget *int64) (uint32, int32, []byte, DeviceInfo, bool, error) {
	return unwrapBody(body, budget, true)
}

func unwrapBody(body []byte, budget *int64, wantInit bool) (uint32, int32, []byte, DeviceInfo, bool, error) {
	if budget == nil {
		local := int64(maxGzipExpandedTotal)
		budget = &local
	}
	declared := int32(0)
	var info DeviceInfo
	haveInfo := false
	const maxWrapperDepth = 8
	for depth := 0; ; depth++ {
		if depth >= maxWrapperDepth {
			return 0, 0, nil, DeviceInfo{}, false, fmt.Errorf("wrapper nesting too deep (>%d)", maxWrapperDepth)
		}
		if len(body) < 4 {
			return 0, 0, nil, DeviceInfo{}, false, ErrShortBuffer
		}
		ctor := binary.LittleEndian.Uint32(body)

		switch ctor {
		case CtorGzipPacked:
			//gzip_packed 里是压缩流 不是 tl
			//先解压再解析 不然 1f 8b 08 会被当成 ctor
			r := NewTLReader(body[4:])
			packed, err := r.ReadBytes()
			if err != nil {
				return 0, 0, nil, DeviceInfo{}, false, err
			}
			unpacked, err := gunzipLimited(packed, *budget)
			if err != nil {
				return 0, 0, nil, DeviceInfo{}, false, err
			}
			*budget -= int64(len(unpacked))
			body = unpacked
		case CtorInvokeWithLayer:
			ok, layer, next := UnwrapLayer(body)
			if !ok {
				return 0, 0, nil, DeviceInfo{}, false, ErrShortBuffer
			}
			if layer > 0 {
				declared = layer
			}
			body = next
		case CtorInitConnection:
			if wantInit && !haveInfo {
				if parsed, ok := ParseInit(body); ok {
					info, haveInfo = parsed, true
				}
			}
			body = StripInit(body)
		case CtorInvokeWithoutUpdates:
			//invokeWithoutUpdates 内层紧跟 ctor
			if len(body) < 8 {
				return 0, 0, nil, DeviceInfo{}, false, ErrShortBuffer
			}
			body = body[4:]
		case CtorInvokeAfterMsg:
			//invokeAfterMsg 跳过 msg_id
			r := NewTLReader(body[4:])
			_, _ = r.ReadInt64() //msg_id
			body = r.Bytes()[r.Offset():]
		case CtorInvokeWithTakeout:
			//invokeWithTakeout 跳过 takeout_id
			if len(body) < 12 {
				return 0, 0, nil, DeviceInfo{}, false, ErrShortBuffer
			}
			body = body[12:]
		case CtorInvokeWithMessagesRange:
			//invokeWithMessagesRange MessageRange 固定 16 字节
			if len(body) < 16 {
				return 0, 0, nil, DeviceInfo{}, false, ErrShortBuffer
			}
			body = body[16:]
		case CtorInvokeWithBusinessConnection:
			//invokeWithBusinessConnection 跳过 connection_id
			if len(body) < 8 {
				return 0, 0, nil, DeviceInfo{}, false, ErrShortBuffer
			}
			r := NewTLReader(body[4:])
			if _, err := r.ReadString(); err != nil {
				return 0, 0, nil, DeviceInfo{}, false, err
			}
			body = r.Bytes()[r.Offset():]
		default:
			return ctor, declared, body, info, haveInfo, nil
		}
	}
}

// salt
// oom 是 sigkill recover抓不住
// 嵌套总量由调用方卡
func gunzipLimited(data []byte, limit int64) ([]byte, error) {
	if limit <= 0 {
		return nil, ErrGzipExpandTooLarge
	}
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(out)) > limit {
		return nil, ErrGzipExpandTooLarge
	}
	return out, nil
}

// rdm 64bit salt
func NewSalt() int64 {
	var salt int64
	_ = binary.Read(rand.Reader, binary.LittleEndian, &salt)
	return salt
}
