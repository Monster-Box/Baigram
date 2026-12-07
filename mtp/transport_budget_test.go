package mtp

import (
	"encoding/binary"
	"errors"
	"testing"
)

func TestAbridgedCodecReservesInboundBudget(t *testing.T) {
	budget := NewBudget(1024)
	c := newAbridgedCodec(nil)
	c.SetInboundBudget(budget)
	conn := &testReader{b: []byte{2}}
	if _, _, err := c.Decode(conn); !errors.Is(err, ErrUnexpectedEOF) {
		t.Fatalf("decode err = %v, want ErrUnexpectedEOF", err)
	}
	if got := c.TakeReservedBytes(); got != 16 {
		t.Fatalf("reserved = %d, want 16", got)
	}
	if got := budget.Used(); got != 16 {
		t.Fatalf("budget used = %d, want 16", got)
	}
	budget.Release(16)
}

func TestAbridgedCodecRejectsOverBudget(t *testing.T) {
	budget := NewBudget(8)
	c := newAbridgedCodec(nil)
	c.SetInboundBudget(budget)
	conn := &testReader{b: []byte{2}}
	if _, _, err := c.Decode(conn); !errors.Is(err, ErrInboundBudget) {
		t.Fatalf("decode err = %v, want ErrInboundBudget", err)
	}
	if got := budget.Used(); got != 0 {
		t.Fatalf("budget used = %d, want 0", got)
	}
}

func TestIntermediateCodecReservesInboundBudget(t *testing.T) {
	budget := NewBudget(1024)
	c := newIntermediateCodec(nil)
	c.SetInboundBudget(budget)
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], 8)
	conn := &testReader{b: hdr[:]}
	if _, _, err := c.Decode(conn); !errors.Is(err, ErrUnexpectedEOF) {
		t.Fatalf("decode err = %v, want ErrUnexpectedEOF", err)
	}
	if got := c.TakeReservedBytes(); got != 16 {
		t.Fatalf("reserved = %d, want 16", got)
	}
	budget.Release(16)
}
