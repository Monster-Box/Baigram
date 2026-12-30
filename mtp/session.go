package mtp

import (
	"bufio"
	"container/list"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// salt 不匹配 客户端要收到 bad_server_salt
var ErrBadServerSalt = errors.New("mtp: bad server salt")

// 带上期望值.上层直接 BadSalt(env.MsgID, env.SeqNo, 48, e.Want)
type BadSaltError struct {
	Got  int64
	Want int64
}

func (e *BadSaltError) Error() string {
	return fmt.Sprintf("%v: got %d want %d", ErrBadServerSalt, e.Got, e.Want)
}

func (e *BadSaltError) Is(target error) bool { return target == ErrBadServerSalt }

const maxTrackedClientMsgIDs = 400

const (
	maxSessionIDsPerAuthKey = 32
	defaultMaxSessions      = 100000
)

//一个已认证的 session

// 一个客户端 session
// 一个 auth key 可以有多条 session 不同 session_id
type Session struct {
	ID        int64 //session_id 随机
	AuthKey   *AuthKeyInfo
	CreatedAt time.Time
	LastUsed  time.Time

	mu sync.Mutex

	//服务端 seq_no 按 session_id 分开
	//内容消息是奇数 从 1 开始 每次 +2
	//mtproto 要求 (auth_key,session_id) 内单调
	//共用计数器会出空洞 客户端以为丢消息 把 push 挂着
	//按 session_id 隔离 跟 lastMsgIDBySession 一致
	seqNoBySession map[int64]int32

	//每个 session_id 见过的最大客户端 msg_id
	//desktop 同一 auth key 会开多条连接 main media download
	//各自 msg_id 独立 只看全局会把上传帧判成不单调
	//所以按 session_id 分开
	lastMsgIDBySession map[int64]int64

	//每个 session_id 最近收过的 msg_id
	//没 ack 客户端会重传同一个 这是重复不是违规
	//要再 ack 但不能重复执行
	seenMsgIDsBySession map[int64]map[int64]struct{}
	//ring order for duplicate window
	seenOrderBySession map[int64][]int64
	seenHeadBySession  map[int64]int

	//最近一次客户端请求的 salt 回包要带上
	lastSalt int64

	//最近一次客户端的 session_id push 要按这个发
	lastSessionID int64

	//客户端 invokeWithLayer 声明的层 0 表示没声明
	layer int32

	//服务端 salt 定期换
	serverSalt int64

	//new_session_created 发过没有
	ready bool

	//initConnection 带的语言 给服务端渲染用
	langPack string
	langCode string

	//登录后的 user_id, 0 表示未登录
	userID int64

	//initConnection上报的客户端信息
	deviceModel    string
	systemVersion  string
	appVersion     string
	apiID          int32
	systemLangCode string

	//授权行所属的 perm auth_key hex，temp session 指向绑定的 perm key
	identityKeyHex string

	//最近一条加密帧的客户端 ip, 给应用层限流用
	lastIP string

	rpcResults  map[rpcResultKey]*rpcResultEntry
	rpcOrder    *list.List
	rpcBytes    int64
	rpcInflight map[rpcResultKey]struct{}

	httpSessionCreated atomic.Bool

	// randMu guards randReader, a buffered CSPRNG used to fill MTProto
	// padding: one getrandom syscall per ~1KiB instead of one per frame.
	randMu     sync.Mutex
	randReader *bufio.Reader
}

// 新建 session 随机 id 和 salt
func NewSession(authKey *AuthKeyInfo) *Session {
	var id int64
	_ = binary.Read(rand.Reader, binary.LittleEndian, &id)

	//fix: handshake-derived salt wins, random only for legacy callers
	salt := authKey.ServerSalt
	if salt == 0 {
		_ = binary.Read(rand.Reader, binary.LittleEndian, &salt)
	}

	return &Session{
		ID:                 id,
		AuthKey:            authKey,
		CreatedAt:          time.Now(),
		LastUsed:           time.Now(),
		seqNoBySession:     make(map[int64]int32),
		serverSalt:         salt,
		lastMsgIDBySession: make(map[int64]int64),
	}
}

// session_id
func (s *Session) SessionID() int64 { return s.ID }

// auth_key_id 字节
func (s *Session) AuthKeyIDBytes() []byte { return s.AuthKey.AuthKeyIDBytes() }

// auth_key_id
func (s *Session) AuthKeyID() int64 { return s.AuthKey.AuthKeyID }

// SetLastIP remembers where the latest encrypted frame came from.
func (s *Session) SetLastIP(ip string) {
	s.mu.Lock()
	s.lastIP = ip
	s.mu.Unlock()
}

// LastIP returns the client ip of the latest encrypted frame.
func (s *Session) LastIP() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastIP
}

// SetUserID binds a logged-in user to this session.
func (s *Session) SetUserID(id int64) {
	s.mu.Lock()
	s.userID = id
	s.mu.Unlock()
}

// UserID returns the logged-in user id, zero when anonymous.
func (s *Session) UserID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.userID
}

// 最近 salt
func (s *Session) LastSalt() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSalt
}

// 当前 salt
func (s *Session) ServerSalt() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serverSalt
}

// 换新 salt
func (s *Session) RenewServerSalt() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var newSalt int64
	_ = binary.Read(rand.Reader, binary.LittleEndian, &newSalt)
	s.serverSalt = newSalt
	return newSalt
}

// ready 了没
func (s *Session) IsReady() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ready
}

// 记 initConnection 的 lang_pack lang_code
func (s *Session) SetLanguage(langPack, langCode string) {
	if langPack == "" && langCode == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.langPack = langPack
	s.langCode = langCode
}

// 取语言
func (s *Session) Language() (langPack, langCode string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.langPack, s.langCode
}

// 记 initConnection 的设备信息 空字段不覆盖已有值
func (s *Session) SetDeviceInfo(info DeviceInfo) {
	if info.DeviceModel == "" && info.SystemVersion == "" && info.AppVersion == "" &&
		info.APID == 0 && info.SystemLangCode == "" && info.LangPack == "" && info.LangCode == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if info.DeviceModel != "" {
		s.deviceModel = info.DeviceModel
	}
	if info.SystemVersion != "" {
		s.systemVersion = info.SystemVersion
	}
	if info.AppVersion != "" {
		s.appVersion = info.AppVersion
	}
	if info.APID != 0 {
		s.apiID = info.APID
	}
	if info.SystemLangCode != "" {
		s.systemLangCode = info.SystemLangCode
	}
	if info.LangPack != "" {
		s.langPack = info.LangPack
	}
	if info.LangCode != "" {
		s.langCode = info.LangCode
	}
}

func (s *Session) DeviceInfo() (deviceModel, systemVersion, appVersion string, apiID int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deviceModel, s.systemVersion, s.appVersion, s.apiID
}

// ClientDeviceInfo returns all initConnection metadata captured for the session.
func (s *Session) ClientDeviceInfo() DeviceInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return DeviceInfo{
		APID:           s.apiID,
		DeviceModel:    s.deviceModel,
		SystemVersion:  s.systemVersion,
		AppVersion:     s.appVersion,
		SystemLangCode: s.systemLangCode,
		LangPack:       s.langPack,
		LangCode:       s.langCode,
	}
}

// 绑定授权所属的 perm key
func (s *Session) SetIdentityKeyHex(keyHex string) {
	s.mu.Lock()
	s.identityKeyHex = keyHex
	s.mu.Unlock()
}

func (s *Session) IdentityKeyHex() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.identityKeyHex
}

// 记 invokeWithLayer 的层
func (s *Session) SetLayer(layer int32) {
	if layer <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.layer = layer
}

// 取层 没声明返回 0
func (s *Session) Layer() int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.layer
}

// 标记 ready
func (s *Session) MarkReady() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ready = true
}

// 取内容消息 seq_no 并 +2
// 按 session_id 分开 保证每条连接连续
func (s *Session) NextSeqNo(sessionID int64) int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()
	seq := s.seqNoBySession[sessionID]
	if seq == 0 {
		seq = 1 //第一条从 1 开始
	}
	s.seqNoBySession[sessionID] = seq + 2
	return seq
}

// 非内容消息 seq_no 偶数
// 值等于当前 seq_no-1 不推进计数器
func (s *Session) NextSeqNoNonContent(sessionID int64) int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()
	seq := s.seqNoBySession[sessionID]
	if seq == 0 {
		seq = 1
	}
	return seq - 1
}

//session 级加解密

// 解客户端来的加密消息 顺手更新 session 状态
// encryptedData 是整帧 auth_key_id(8)+msg_key(16)+encrypted
func (s *Session) DecryptIncoming(encryptedData []byte) (*Envelope, error) {
	env, _, err := s.DecryptIncomingFrame(encryptedData)
	return env, err
}

// 同 DecryptIncoming 多返回解密后的完整明文 padded
// quick ack 用 QuickAckToken(authKey, padded)
func (s *Session) DecryptIncomingFrame(encryptedData []byte) (*Envelope, []byte, error) {
	env, padded, _, err := s.DecryptIncomingFrameInto(encryptedData, nil)
	return env, padded, err
}

// DecryptIncomingFrameInto decrypts into scratch, reusing its capacity across
// frames on one connection. The returned plaintext is only valid until the
// next call on the same scratch; callers that queue a body must copy it.
func (s *Session) DecryptIncomingFrameInto(encryptedData, scratch []byte) (*Envelope, []byte, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()

	padded, err := decryptDataInto(s.AuthKey.AuthKey, encryptedData, SideClient, scratch)
	if err != nil {
		return nil, nil, scratch, err
	}
	env, err := ReadEnvelope(padded)
	if err != nil {
		return nil, nil, padded, err
	}

	//salt must match hd server salt
	//caller answers BadSalt
	if env.Salt != s.serverSalt {
		return env, padded, padded, &BadSaltError{Got: env.Salt, Want: s.serverSalt}
	}

	//记 salt 和 session_id push 要用
	s.lastSalt = env.Salt
	s.lastSessionID = env.SessionID

	//msg_id 按 session_id 校验 不是按 auth_key
	//desktop 的 main media download 各自一套 msg_id
	if env.MsgID%4 != 0 {
		//keep env so caller can answer bad_msg_notification
		return env, padded, padded, fmt.Errorf("%w: client msg_id %d", ErrMsgIDParity, env.MsgID)
	}
	if s.lastMsgIDBySession == nil {
		s.lastMsgIDBySession = make(map[int64]int64)
	}
	if s.seenMsgIDsBySession == nil {
		s.seenMsgIDsBySession = make(map[int64]map[int64]struct{})
	}
	if s.seenOrderBySession == nil {
		s.seenOrderBySession = make(map[int64][]int64)
	}
	if s.seenHeadBySession == nil {
		s.seenHeadBySession = make(map[int64]int)
	}
	if _, known := s.lastMsgIDBySession[env.SessionID]; !known &&
		len(s.lastMsgIDBySession) >= maxSessionIDsPerAuthKey {
		s.evictOldestSessionIDLocked()
	}
	seen := s.seenMsgIDsBySession[env.SessionID]
	if seen == nil {
		seen = make(map[int64]struct{})
		s.seenMsgIDsBySession[env.SessionID] = seen
	}
	if _, dup := seen[env.MsgID]; dup {
		//重传 再 ack 一次 不重复执行
		return env, padded, padded, ErrDuplicateMsgID
	}
	last := s.lastMsgIDBySession[env.SessionID]
	if env.MsgID <= last {
		return env, padded, padded, fmt.Errorf("%w: session=%d %d <= %d", ErrMsgIDMonotonic, env.SessionID, env.MsgID, last)
	}
	s.lastMsgIDBySession[env.SessionID] = env.MsgID

	//ring
	order := s.seenOrderBySession[env.SessionID]
	head := s.seenHeadBySession[env.SessionID]
	if len(order) < maxTrackedClientMsgIDs {
		order = append(order, env.MsgID)
	} else {
		oldest := order[head]
		delete(seen, oldest)
		order[head] = env.MsgID
		head = (head + 1) % len(order)
	}
	s.seenOrderBySession[env.SessionID] = order
	s.seenHeadBySession[env.SessionID] = head
	seen[env.MsgID] = struct{}{}

	return env, padded, padded, nil
}

func (s *Session) evictOldestSessionIDLocked() {
	var oldest int64
	var oldestMsg int64
	found := false
	for id, msg := range s.lastMsgIDBySession {
		if !found || msg < oldestMsg {
			oldest, oldestMsg, found = id, msg, true
		}
	}
	if !found {
		for id := range s.seqNoBySession {
			oldest = id
			found = true
			break
		}
	}
	if !found {
		return
	}
	delete(s.seqNoBySession, oldest)
	delete(s.lastMsgIDBySession, oldest)
	delete(s.seenMsgIDsBySession, oldest)
	delete(s.seenOrderBySession, oldest)
	delete(s.seenHeadBySession, oldest)
}

// encryptData encrypts one server-side message using the session's buffered
// CSPRNG for padding.
func (s *Session) encryptData(plaintext []byte) ([]byte, error) {
	s.randMu.Lock()
	if s.randReader == nil {
		s.randReader = bufio.NewReaderSize(rand.Reader, 1024)
	}
	enc, err := encryptDataWithRand(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plaintext, SideServer, s.randReader)
	s.randMu.Unlock()
	return enc, err
}

func (s *Session) EncryptOutgoing(env *Envelope, body []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()

	msgID := NewMsgID()
	seqNo := s.seqNoBySession[env.SessionID]
	if seqNo == 0 {
		seqNo = 1
	}
	s.seqNoBySession[env.SessionID] = seqNo + 2

	//server always uses its own salt
	plain := WriteEnvelope(s.serverSalt, env.SessionID, msgID, seqNo, body)
	return s.encryptData(plain)
}

// 没有客户端信封 用 server salt 新建
func (s *Session) EncryptOutgoingFromScratch(body []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()

	msgID := NewMsgID()
	seqNo := s.seqNoBySession[s.ID]
	if seqNo == 0 {
		seqNo = 1
	}
	s.seqNoBySession[s.ID] = seqNo + 2

	plain := WriteEnvelope(s.serverSalt, s.ID, msgID, seqNo, body)
	return s.encryptData(plain)
}

// 回客户端请求 用 server salt 和请求的 session_id
// msg_id seq_no 服务端新生成
func (s *Session) EncryptResponse(env *Envelope, body []byte) ([]byte, error) {
	enc, _, err := s.EncryptResponseWithID(env, body)
	return enc, err //enc
}

func (s *Session) EncryptResponseWithID(env *Envelope, body []byte) ([]byte, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()

	msgID := NewMsgID()
	seqNo := s.seqNoBySession[env.SessionID]
	if seqNo == 0 {
		seqNo = 1
	}
	s.seqNoBySession[env.SessionID] = seqNo + 2

	plain := WriteEnvelope(s.serverSalt, env.SessionID, msgID, seqNo, body)
	enc, err := s.encryptData(plain)
	return enc, msgID, err
}

// 按指定 salt 发 push
func (s *Session) EncryptPush(salt, sessionID, msgID int64, seqNo int32, body []byte) ([]byte, error) {
	plain := WriteEnvelope(salt, sessionID, msgID, seqNo, body)
	return s.encryptData(plain)
}

// 所有连接里最大的客户端 msg_id
// 只做全局水位 校验还是按连接走
func (s *Session) LastMsgID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var max int64
	for _, v := range s.lastMsgIDBySession {
		if v > max {
			max = v
		}
	}
	return max
}

// 最近一次请求的 session_id push 用这个
func (s *Session) LastSessionID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSessionID
}
