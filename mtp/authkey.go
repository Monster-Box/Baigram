package mtp

import (
	"encoding/binary"
	"encoding/hex"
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
