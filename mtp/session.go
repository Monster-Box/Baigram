package mtp

import (
	"container/list"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

//auth key type

const (
	AuthKeyTypePerm      = 1 //永久
	AuthKeyTypeTemp      = 2 //临时
	AuthKeyTypeMediaTemp = 3 //媒体临时
)

// authkey
type AuthKeyInfo struct {
	AuthKeyID   int64
	AuthKey     []byte //256 字节
	AuthKeyType int
	ExpiresIn   int32 //临时 key 用
	ExpiresAt   int64 //临时 key的unix
	ServerSalt  int64 //握手派生，落库时要一起存
	CreatedAt   time.Time
}

//不可用
func (k *AuthKeyInfo) Unavailable(now time.Time) bool {
	if k == nil {
		return true
	}
	if k.AuthKeyType == AuthKeyTypePerm {
		return false
	}
	if k.ExpiresAt > 0 {
		return now.Unix() >= k.ExpiresAt
	}
	if k.ExpiresIn > 0 {
		return now.Sub(k.CreatedAt) >= time.Duration(k.ExpiresIn)*time.Second
	}
	return false
}

// auth_key_id 转 hex 当 map key
func (k *AuthKeyInfo) AuthKeyIDHex() string {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(k.AuthKeyID))
	return hex.EncodeToString(b)
}

// auth_key_id 转 8 字节小端
func (k *AuthKeyInfo) AuthKeyIDBytes() []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(k.AuthKeyID))
	return b
}

// 从原始 auth key 建 info 不是 256 字节返回 nil
func NewAuthKeyInfo(authKeyID int64, authKey []byte, authKeyType int) *AuthKeyInfo {
	if len(authKey) != 256 {
		return nil
	}
	return &AuthKeyInfo{
		AuthKeyID:   authKeyID,
		AuthKey:     authKey,
		AuthKeyType: authKeyType,
		CreatedAt:   time.Now(),
	}
}

//握手完成建 info 用这个，把 st.ServerSalt 一起带上
func NewAuthKeyInfoWithSalt(authKeyID int64, authKey []byte, authKeyType int, serverSalt int64) *AuthKeyInfo {
	info := NewAuthKeyInfo(authKeyID, authKey, authKeyType)
	if info == nil {
		return nil
	}
	info.ServerSalt = serverSalt
	return info
}

//salt 不匹配 客户端要收到 bad_server_salt
var ErrBadServerSalt = errors.New("mtp: bad server salt")

//带上期望值.上层直接 BadSalt(env.MsgID, env.SeqNo, 48, e.Want)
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
	rpcResultTTL      = 10 * time.Minute
	maxRPCResults     = 512
	maxRPCResultBytes = 4 << 20
)

type rpcResultKey struct {
	SessionID int64
	MsgID     int64
}

type rpcResultEntry struct {
	payload []byte
	expires time.Time
	size    int64
	elem    *list.Element
}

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

	//最近一条加密帧的客户端 ip, 给应用层限流用
	lastIP string

	rpcResults  map[rpcResultKey]*rpcResultEntry
	rpcOrder    *list.List
	rpcBytes    int64
	rpcInflight map[rpcResultKey]struct{}

	httpSessionCreated atomic.Bool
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

//SetLastIP remembers where the latest encrypted frame came from.
func (s *Session) SetLastIP(ip string) {
	s.mu.Lock()
	s.lastIP = ip
	s.mu.Unlock()
}

//LastIP returns the client ip of the latest encrypted frame.
func (s *Session) LastIP() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastIP
}

//SetUserID binds a logged-in user to this session.
func (s *Session) SetUserID(id int64) {
	s.mu.Lock()
	s.userID = id
	s.mu.Unlock()
}

//UserID returns the logged-in user id, zero when anonymous.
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

//同 DecryptIncoming 多返回解密后的完整明文 padded
// quick ack 用 QuickAckToken(authKey, padded)
func (s *Session) DecryptIncomingFrame(encryptedData []byte) (*Envelope, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()

	padded, err := DecryptData(s.AuthKey.AuthKey, encryptedData, SideClient)
	if err != nil {
		return nil, nil, err
	}
	env, err := ReadEnvelope(padded)
	if err != nil {
		return nil, nil, err
	}

	//salt must match hd server salt
	//caller answers BadSalt
	if env.Salt != s.serverSalt {
		return env, padded, &BadSaltError{Got: env.Salt, Want: s.serverSalt}
	}

	//记 salt 和 session_id push 要用
	s.lastSalt = env.Salt
	s.lastSessionID = env.SessionID

	//msg_id 按 session_id 校验 不是按 auth_key
	//desktop 的 main media download 各自一套 msg_id
	if env.MsgID%4 != 0 {
		//keep env so caller can answer bad_msg_notification
		return env, padded, fmt.Errorf("%w: client msg_id %d", ErrMsgIDParity, env.MsgID)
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
		return env, padded, ErrDuplicateMsgID
	}
	last := s.lastMsgIDBySession[env.SessionID]
	if env.MsgID <= last {
		return env, padded, fmt.Errorf("%w: session=%d %d <= %d", ErrMsgIDMonotonic, env.SessionID, env.MsgID, last)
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

	return env, padded, nil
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

func (s *Session) BeginRPC(sessionID, msgID int64) (cached []byte, inflight bool, owner bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := rpcResultKey{SessionID: sessionID, MsgID: msgID}
	if cached := s.lookupRPCResultLocked(key); cached != nil {
		return cached, false, false
	}
	if s.rpcInflight == nil {
		s.rpcInflight = make(map[rpcResultKey]struct{})
	}
	if _, ok := s.rpcInflight[key]; ok {
		return nil, true, false
	}
	s.rpcInflight[key] = struct{}{}
	return nil, false, true
}
//完成rpc
func (s *Session) FinishRPC(sessionID, msgID int64, result []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := rpcResultKey{SessionID: sessionID, MsgID: msgID}
	delete(s.rpcInflight, key)
	if len(result) > 0 {
		s.storeRPCResultLocked(key, result)
	}
}

func (s *Session) AbortRPC(sessionID, msgID int64) {
	s.mu.Lock()
	delete(s.rpcInflight, rpcResultKey{SessionID: sessionID, MsgID: msgID})
	s.mu.Unlock()
}

func (s *Session) LookupRPCResult(sessionID, msgID int64) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookupRPCResultLocked(rpcResultKey{SessionID: sessionID, MsgID: msgID})
}

func (s *Session) MarkHTTPSessionCreated() bool {
	return s.httpSessionCreated.CompareAndSwap(false, true)
}

func (s *Session) lookupRPCResultLocked(key rpcResultKey) []byte {
	e, ok := s.rpcResults[key]
	if !ok {
		return nil
	}
	if !time.Now().Before(e.expires) {
		delete(s.rpcResults, key)
		if e.elem != nil {
			s.rpcOrder.Remove(e.elem)
		}
		s.rpcBytes -= e.size
		return nil
	}
	return e.payload
}

func (s *Session) storeRPCResultLocked(key rpcResultKey, result []byte) {
	size := int64(len(result))
	if size <= 0 || size > maxRPCResultBytes {
		return
	}
	if s.rpcResults == nil {
		s.rpcResults = make(map[rpcResultKey]*rpcResultEntry)
	}
	if s.rpcOrder == nil {
		s.rpcOrder = list.New()
	}
	if old, ok := s.rpcResults[key]; ok {
		s.rpcOrder.Remove(old.elem)
		s.rpcBytes -= old.size
		delete(s.rpcResults, key)
	}
	for len(s.rpcResults) >= maxRPCResults || s.rpcBytes+size > maxRPCResultBytes {
		front := s.rpcOrder.Front()
		if front == nil {
			break
		}
		k := front.Value.(rpcResultKey)
		s.rpcOrder.Remove(front)
		if e, ok := s.rpcResults[k]; ok {
			s.rpcBytes -= e.size
			delete(s.rpcResults, k)
		}
	}
	e := &rpcResultEntry{payload: result, expires: time.Now().Add(rpcResultTTL), size: size}
	e.elem = s.rpcOrder.PushBack(key)
	s.rpcResults[key] = e
	s.rpcBytes += size
}

// 服务端回包 自己生成 msg_id 和 seq_no
// seq_no 按 envelope 的 session_id 走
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
	return EncryptData(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plain, SideServer)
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
	return EncryptData(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plain, SideServer)
}

// 回客户端请求 用 server salt 和请求的 session_id
// msg_id seq_no 服务端新生成
func (s *Session) EncryptResponse(env *Envelope, body []byte) ([]byte, error) {
	enc, _, err := s.EncryptResponseWithID(env, body)
	return enc, err//enc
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
	enc, err := EncryptData(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plain, SideServer)
	return enc, msgID, err
}

// 按指定 salt 发 push
func (s *Session) EncryptPush(salt, sessionID, msgID int64, seqNo int32, body []byte) ([]byte, error) {
	plain := WriteEnvelope(salt, sessionID, msgID, seqNo, body)
	return EncryptData(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plain, SideServer)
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

//session 管理

// 管所有 auth key 和 session
// key 是 auth_key_id hex
type SessionManager struct {
	mu       sync.RWMutex
	sessions map[string]*Session //auth_key_id hex
	max      int
	persist  AuthKeyPersister
}

//call for new
type AuthKeyPersister func(*AuthKeyInfo) error

// 新建
func NewSessionManager() *SessionManager {
	return &SessionManager{
		sessions: make(map[string]*Session),
		max:      defaultMaxSessions,
	}
}

//install the durable sink
func (m *SessionManager) SetPersister(p AuthKeyPersister) {
	m.mu.Lock()
	m.persist = p
	m.mu.Unlock()
}

// 新协商的 auth key 建 session 已存在报错
func (m *SessionManager) RegisterAuthKey(authKey *AuthKeyInfo) (*Session, error) {
	m.mu.Lock()

	keyHex := authKey.AuthKeyIDHex()
	if _, exists := m.sessions[keyHex]; exists {
		m.mu.Unlock()
		return nil, fmt.Errorf("auth_key already exists: %s", keyHex)
	}
	if m.max > 0 && len(m.sessions) >= m.max {
		m.expireTempKeysLocked()
		if len(m.sessions) >= m.max && !m.evictOldestTempLocked() {
			m.mu.Unlock()
			return nil, fmt.Errorf("mtp: session capacity reached (%d)", m.max)
		}
	}
	sess := NewSession(authKey)
	m.sessions[keyHex] = sess
	persist := m.persist
	m.mu.Unlock()

	if persist != nil && authKey.AuthKeyType != AuthKeyTypePerm {
		_ = persist(authKey)
	}
	return sess, nil
}

//StoredAuthKey is one validated row restored from the database.
type StoredAuthKey struct {
	AuthKeyIDHex string
	AuthKey      []byte
	UserID       int64
	KeyType      int
	ServerSalt   int64
	ExpiresIn    int
	ExpiresAt    int64
	CreatedAt    time.Time
}

//RegisterStored restores a persisted auth key with its salt and user.
func (m *SessionManager) RegisterStored(k StoredAuthKey) (*Session, error) {
	if k.KeyType != AuthKeyTypePerm && k.KeyType != AuthKeyTypeTemp && k.KeyType != AuthKeyTypeMediaTemp {
		return nil, fmt.Errorf("mtp: refuse stored key type=%d", k.KeyType)
	}
	id, derived := AuthKeyIDFromKey(k.AuthKey)
	if derived == "" || derived != k.AuthKeyIDHex {
		return nil, fmt.Errorf("mtp: stored auth_key_id mismatch")
	}
	if k.KeyType == AuthKeyTypePerm {
		if k.ExpiresIn > 0 && time.Since(k.CreatedAt) > time.Duration(k.ExpiresIn)*time.Second {
			return nil, fmt.Errorf("mtp: stored auth key expired")
		}
	} else {
		if k.ExpiresAt > 0 && time.Now().Unix() >= k.ExpiresAt {
			return nil, fmt.Errorf("mtp: stored temp auth key expired")
		}
		if k.ExpiresAt == 0 && k.ExpiresIn > 0 && time.Since(k.CreatedAt) > time.Duration(k.ExpiresIn)*time.Second {
			return nil, fmt.Errorf("mtp: stored temp auth key expired")
		}
	}
	info := NewAuthKeyInfoWithSalt(id, k.AuthKey, k.KeyType, k.ServerSalt)
	if info == nil {
		return nil, fmt.Errorf("mtp: bad stored auth key")
	}
	info.CreatedAt = k.CreatedAt
	info.ExpiresIn = int32(k.ExpiresIn)
	info.ExpiresAt = k.ExpiresAt
	sess := NewSession(info)
	sess.SetUserID(k.UserID)

	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.sessions[k.AuthKeyIDHex]; ok {
		return old, nil
	}
	m.sessions[k.AuthKeyIDHex] = sess
	return sess, nil
}

// 从 db 来的原始 auth key 有就返回 没有就建
// 旧salt 随机
func (m *SessionManager) RegisterRawAuthKey(authKeyIDHex string, key []byte) *Session {
	return m.RegisterRawAuthKeyWithSalt(authKeyIDHex, key, 0)
}

// 带持久化 server salt 的版本
//validate hex/len
func (m *SessionManager) RegisterRawAuthKeyWithSalt(authKeyIDHex string, key []byte, serverSalt int64) *Session {
	if len(key) != 256 {
		return nil
	}
	raw, err := hex.DecodeString(authKeyIDHex)
	if err != nil || len(raw) != 8 {
		return nil
	}
	id, derived := AuthKeyIDFromKey(key)
	//fix: reject mismatched auth_key_id from a tampered store
	if derived == "" || derived != authKeyIDHex {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if sess, ok := m.sessions[authKeyIDHex]; ok {
		return sess
	}
	info := &AuthKeyInfo{
		AuthKeyID:   id,
		AuthKey:     key,
		AuthKeyType: AuthKeyTypePerm,
		ServerSalt:  serverSalt,
		CreatedAt:   time.Now(),
	}
	sess := NewSession(info)
	m.sessions[authKeyIDHex] = sess
	return sess
}

// 按 8 字节 auth_key_id 查
func (m *SessionManager) GetSessionByAuthKeyID(authKeyID []byte) (*Session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	keyHex := hex.EncodeToString(authKeyID)
	sess, ok := m.sessions[keyHex]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrBadAuthKeyID, keyHex)
	}
	return sess, nil
}

// 按 int64 查
func (m *SessionManager) GetSessionByAuthKeyIDInt(authKeyID int64) (*Session, error) {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(authKeyID))
	return m.GetSessionByAuthKeyID(b)
}

// 有没有
func (m *SessionManager) HasAuthKey(authKeyID []byte) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.sessions[hex.EncodeToString(authKeyID)]
	return ok
}

// 删 连接关了
func (m *SessionManager) RemoveSession(authKeyID []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, hex.EncodeToString(authKeyID))
}

// auth key 数量
func (m *SessionManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.sessions)
}

// 全部 session 给 fanout 用
func (m *SessionManager) AllSessions() []*Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		out = append(out, s)
	}
	return out
}

//清过期临时key
func (m *SessionManager) ExpireTempKeys() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.expireTempKeysLocked()
}

func (m *SessionManager) expireTempKeysLocked() int {
	count := 0
	now := time.Now()
	for key, sess := range m.sessions {
		if sess.AuthKey.Unavailable(now) {
			delete(m.sessions, key)
			count++
		}
	}
	return count
}

func (m *SessionManager) evictOldestTempLocked() bool {
	var oldestKey string
	var oldestAt time.Time
	found := false
	for key, sess := range m.sessions {
		if sess.AuthKey.AuthKeyType == AuthKeyTypePerm {
			continue
		}
		if !found || sess.CreatedAt.Before(oldestAt) {
			oldestKey, oldestAt, found = key, sess.CreatedAt, true
		}
	}
	if !found {
		return false
	}
	delete(m.sessions, oldestKey)
	return true
}

//连接和 session 的绑定

//一条连接max 1session
//一个 auth key 可以有多条连接
type ConnectionBinding struct {
	mu          sync.RWMutex
	connSession map[uint64]*Session //connID 到 session
}

// 新建
func NewConnectionBinding() *ConnectionBinding {
	return &ConnectionBinding{
		connSession: make(map[uint64]*Session),
	}
}

// 绑定
func (b *ConnectionBinding) Bind(connID uint64, sess *Session) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.connSession[connID] = sess
}

//解绑
func (b *ConnectionBinding) Unbind(connID uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.connSession, connID)
}

//查连接对应的session没有返回 nil
func (b *ConnectionBinding) Session(connID uint64) *Session {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.connSession[connID]
}
