package media

import (
	"bytes"
	"testing"
)

func TestLocalReadReusesOpenFile(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLocal(dir)
	if err != nil {
		t.Fatalf("new local: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	data := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	if err := l.Write("doc:1", data); err != nil {
		t.Fatalf("write: %v", err)
	}
	for i := 0; i < 3; i++ {
		got, ok := l.Read("doc:1", int64(i*4), 8)
		if !ok || !bytes.Equal(got, data[i*4:i*4+8]) {
			t.Fatalf("read %d = %q ok=%v", i, got, ok)
		}
	}
	l.mu.Lock()
	open := len(l.open)
	l.mu.Unlock()
	if open != 1 {
		t.Fatalf("open handles = %d, want 1 shared handle", open)
	}

	if err := l.Delete("doc:1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	l.mu.Lock()
	open = len(l.open)
	l.mu.Unlock()
	if open != 0 {
		t.Fatalf("open handles after delete = %d, want 0", open)
	}
	if _, ok := l.Read("doc:1", 0, 4); ok {
		t.Fatal("read after delete must fail")
	}
}

func TestLocalWriteReplacesSharedHandle(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLocal(dir)
	if err != nil {
		t.Fatalf("new local: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if err := l.Write("k", []byte("aaaa")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got, ok := l.Read("k", 0, 4); !ok || string(got) != "aaaa" {
		t.Fatalf("read = %q ok=%v", got, ok)
	}
	if err := l.Write("k", []byte("bbbbbb")); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	if got, ok := l.Read("k", 0, 6); !ok || string(got) != "bbbbbb" {
		t.Fatalf("read after rewrite = %q ok=%v", got, ok)
	}
}
