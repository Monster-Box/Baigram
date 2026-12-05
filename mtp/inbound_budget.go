package mtp

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// 进程级上限 已解码但还没处理的帧
// wire bytes + 解密后的 plaintext
// 不是每连接 防止 N 个慢连接各占几 MB
const defaultInboundFrameBudget int64 = 512 << 20

// 预算不够 帧进不来 直接关连接
var ErrInboundFrameBudgetExceeded = errors.New("mtp: inbound frame byte budget exceeded")

// 进程级 in-flight 帧预留计数器
type Budget struct {
	max  int64
	used atomic.Int64
}

// maxBytes <=0 用默认 512mb
func NewBudget(maxBytes int64) *Budget {
	if maxBytes <= 0 {
		maxBytes = defaultInboundFrameBudget
	}
	return &Budget{max: maxBytes}
}

// 占n 超了返回false不动计数器
func (b *Budget) Reserve(n int64) bool {
	if b == nil {
		return true
	}
	if n <= 0 {
		return true
	}
	if n > b.max {
		return false
	}
	for {
		used := b.used.Load()
		if used > b.max-n {
			return false
		}
		if b.used.CompareAndSwap(used, used+n) {
			return true
		}
	}
}

// 归还n字节,多还会panic 说明所有权有 bug
func (b *Budget) Release(n int64) {
	if b == nil || n <= 0 {
		return
	}
	if used := b.used.Add(-n); used < 0 {
		panic(fmt.Sprintf("mtp: inbound budget released %d more bytes than reserved", -used))
	}
}

//当前占用
func (b *Budget) Used() int64 {
	if b == nil {
		return 0
	}
	return b.used.Load()
}

//上限
func (b *Budget) Max() int64 {
	if b == nil {
		return 0
	}
	return b.max
}
