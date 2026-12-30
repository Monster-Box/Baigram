package mtp

import (
	"container/list"
	"time"
)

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

// 完成rpc
func (s *Session) FinishRPC(sessionID, msgID int64, result []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := rpcResultKey{SessionID: sessionID, MsgID: msgID}
	delete(s.rpcInflight, key)
	if len(result) > 0 {
		s.storeRPCResultLocked(key, result)
	}
}

// FinishRPCNoCache clears the inflight marker without retaining the result.
func (s *Session) FinishRPCNoCache(sessionID, msgID int64) {
	s.mu.Lock()
	delete(s.rpcInflight, rpcResultKey{SessionID: sessionID, MsgID: msgID})
	s.mu.Unlock()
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
