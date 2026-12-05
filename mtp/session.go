package mtp

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync"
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
	CreatedAt   time.Time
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
}

// 新建 session 随机 id 和 salt
func NewSession(authKey *AuthKeyInfo) *Session {
	var id int64
	_ = binary.Read(rand.Reader, binary.LittleEndian, &id)

	var salt int64
	_ = binary.Read(rand.Reader, binary.LittleEndian, &salt)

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
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()

	padded, err := DecryptData(s.AuthKey.AuthKey, encryptedData, SideClient)
	if err != nil {
		return nil, err
	}
	env, err := ReadEnvelope(padded)
	if err != nil {
		return nil, err
	}

	//记 salt 和 session_id push 要用
	s.lastSalt = env.Salt
	s.lastSessionID = env.SessionID

	//msg_id 按 session_id 校验 不是按 auth_key
	//desktop 的 main media download 各自一套 msg_id
	if env.MsgID%4 != 0 {
		return nil, fmt.Errorf("%w: client msg_id %d", ErrMsgIDParity, env.MsgID)
	}
	if s.lastMsgIDBySession == nil {
		s.lastMsgIDBySession = make(map[int64]int64)
	}
	if s.seenMsgIDsBySession == nil {
		s.seenMsgIDsBySession = make(map[int64]map[int64]struct{})
	}
	seen := s.seenMsgIDsBySession[env.SessionID]
	if seen == nil {
		seen = make(map[int64]struct{})
		s.seenMsgIDsBySession[env.SessionID] = seen
	}
	if _, dup := seen[env.MsgID]; dup {
		//重传 再 ack 一次 不重复执行
		return env, ErrDuplicateMsgID
	}
	last := s.lastMsgIDBySession[env.SessionID]
	if env.MsgID <= last {
		return nil, fmt.Errorf("%w: session=%d %d <= %d", ErrMsgIDMonotonic, env.SessionID, env.MsgID, last)
	}
	s.lastMsgIDBySession[env.SessionID] = env.MsgID
	if len(seen) >= 256 {
		seen = make(map[int64]struct{})
		s.seenMsgIDsBySession[env.SessionID] = seen
	}
	seen[env.MsgID] = struct{}{}

	return env, nil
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

	plain := WriteEnvelope(s.lastSalt, env.SessionID, msgID, seqNo, body)
	return EncryptData(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plain, SideServer)
}

// 没有客户端信封 直接用最近 salt 新建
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

	plain := WriteEnvelope(s.lastSalt, s.ID, msgID, seqNo, body)
	return EncryptData(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plain, SideServer)
}

// 回客户端请求 原样带回 salt 和 session_id
// msg_id seq_no 服务端新生成
func (s *Session) EncryptResponse(env *Envelope, body []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastUsed = time.Now()

	msgID := NewMsgID()
	seqNo := s.seqNoBySession[env.SessionID]
	if seqNo == 0 {
		seqNo = 1
	}
	s.seqNoBySession[env.SessionID] = seqNo + 2

	plain := WriteEnvelope(env.Salt, env.SessionID, msgID, seqNo, body)
	return EncryptData(s.AuthKey.AuthKey, s.AuthKey.AuthKeyIDBytes(), plain, SideServer)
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
}

// 新建
func NewSessionManager() *SessionManager {
	return &SessionManager{
		sessions: make(map[string]*Session),
	}
}

// 新协商的 auth key 建 session 已存在报错
func (m *SessionManager) RegisterAuthKey(authKey *AuthKeyInfo) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	keyHex := authKey.AuthKeyIDHex()
	if _, exists := m.sessions[keyHex]; exists {
		return nil, fmt.Errorf("auth_key already exists: %s", keyHex)
	}
	sess := NewSession(authKey)
	m.sessions[keyHex] = sess
	return sess, nil
}

// 从 db 来的原始 auth key 有就返回 没有就建
func (m *SessionManager) RegisterRawAuthKey(authKeyIDHex string, key []byte) *Session {
	m.mu.Lock()
	defer m.mu.Unlock()

	if sess, ok := m.sessions[authKeyIDHex]; ok {
		return sess
	}
	authKeyID := int64(binary.LittleEndian.Uint64(hexDecode(authKeyIDHex)))
	info := &AuthKeyInfo{
		AuthKeyID:   authKeyID,
		AuthKey:     key,
		AuthKeyType: AuthKeyTypePerm,
		CreatedAt:   time.Now(),
	}
	sess := NewSession(info)
	m.sessions[authKeyIDHex] = sess
	return sess
}

// hex 解码 失败给 8 个 0
func hexDecode(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		return make([]byte, 8)
	}
	return b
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
	count := 0
	for key, sess := range m.sessions {
		if sess.AuthKey.AuthKeyType != AuthKeyTypePerm &&
			sess.AuthKey.ExpiresIn > 0 &&
			time.Since(sess.AuthKey.CreatedAt) > time.Duration(sess.AuthKey.ExpiresIn)*time.Second {
			delete(m.sessions, key)
			count++
		}
	}
	return count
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
