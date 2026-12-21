package mtp

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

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

    // persist the auth key info if a persister is set
	if persist != nil {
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
	if k.KeyType == AuthKeyTypePerm {
		sess.SetIdentityKeyHex(k.AuthKeyIDHex)
	}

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
