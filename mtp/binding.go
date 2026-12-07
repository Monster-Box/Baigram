package mtp

import (
	"sync"
)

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
