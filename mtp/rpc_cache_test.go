package mtp

import "testing"

func TestSessionRPCResultReplay(t *testing.T) {
	s := &Session{}
	cached, inflight, owner := s.BeginRPC(1, 2)
	if !owner || inflight || cached != nil {
		t.Fatalf("first BeginRPC = (%v, %v, %v), want owner", cached, inflight, owner)
	}
	s.FinishRPC(1, 2, []byte("ok"))
	if got := s.LookupRPCResult(1, 2); string(got) != "ok" {
		t.Fatalf("LookupRPCResult = %q, want ok", got)
	}
	cached, inflight, owner = s.BeginRPC(1, 2)
	if owner || inflight || string(cached) != "ok" {
		t.Fatalf("replay BeginRPC = (%q, %v, %v), want cached", cached, inflight, owner)
	}
}

func TestSessionRPCInflightDedup(t *testing.T) {
	s := &Session{}
	if _, _, owner := s.BeginRPC(1, 2); !owner {
		t.Fatal("first BeginRPC must own execution")
	}
	cached, inflight, owner := s.BeginRPC(1, 2)
	if owner || !inflight || cached != nil {
		t.Fatalf("duplicate BeginRPC = (%v, %v, %v), want inflight", cached, inflight, owner)
	}
	s.AbortRPC(1, 2)
	if _, _, owner := s.BeginRPC(1, 2); !owner {
		t.Fatal("abort must allow retry")
	}
}

func TestSessionRPCResultEviction(t *testing.T) {
	s := &Session{}
	for i := 0; i < maxRPCResults+8; i++ {
		s.BeginRPC(1, int64(i))
		s.FinishRPC(1, int64(i), []byte{byte(i)})
	}
	if s.LookupRPCResult(1, 0) != nil {
		t.Fatal("oldest result must be evicted")
	}
	if s.LookupRPCResult(1, int64(maxRPCResults+7)) == nil {
		t.Fatal("newest result must remain")
	}
}

func TestSessionRPCResultByteCap(t *testing.T) {
	s := &Session{}
	big := make([]byte, maxRPCResultBytes/2+1)
	s.BeginRPC(1, 1)
	s.FinishRPC(1, 1, big)
	s.BeginRPC(1, 2)
	s.FinishRPC(1, 2, big)
	if s.LookupRPCResult(1, 1) != nil {
		t.Fatal("oldest big result must be evicted")
	}
	if s.LookupRPCResult(1, 2) == nil {
		t.Fatal("newest big result must remain")
	}
}
