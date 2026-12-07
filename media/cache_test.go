package media

import (
	"bytes"
	"io"
	"sync"
	"testing"
)

type countingStorage struct {
	mu    sync.Mutex
	data  map[string][]byte
	reads int
}

func (s *countingStorage) Read(key string, offset int64, limit int) ([]byte, bool) {
	s.mu.Lock()
	s.reads++
	s.mu.Unlock()
	data, ok := s.data[key]
	if !ok {
		return nil, false
	}
	if offset >= int64(len(data)) {
		return []byte{}, true
	}
	end := offset + int64(limit)
	if end > int64(len(data)) {
		end = int64(len(data))
	}
	out := make([]byte, end-offset)
	copy(out, data[offset:end])
	return out, true
}

func (s *countingStorage) Size(key string) (int64, bool) {
	data, ok := s.data[key]
	return int64(len(data)), ok
}

func (s *countingStorage) Write(key string, data []byte) error {
	s.mu.Lock()
	s.data[key] = append([]byte(nil), data...)
	s.mu.Unlock()
	return nil
}

func (s *countingStorage) WriteReader(key string, r io.Reader, size int64) error {
	buf := new(bytes.Buffer)
	if _, err := io.Copy(buf, r); err != nil {
		return err
	}
	return s.Write(key, buf.Bytes())
}

func (s *countingStorage) Delete(key string) error {
	s.mu.Lock()
	delete(s.data, key)
	s.mu.Unlock()
	return nil
}

func (s *countingStorage) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

func TestCacheSingleflight(t *testing.T) {
	inner := &countingStorage{data: map[string][]byte{"k": bytes.Repeat([]byte{7}, 256)}}
	cache := NewCache(inner, 1<<20, 1<<20)
	if cache == nil {
		t.Fatal("nil cache")
	}
	const goroutines = 64
	var wg sync.WaitGroup
	var failures int
	var mu sync.Mutex
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			data, ok := cache.Read("k", 0, 256)
			if !ok || len(data) != 256 {
				mu.Lock()
				failures++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if failures != 0 {
		t.Fatalf("%d concurrent reads failed", failures)
	}
	if n := inner.readCount(); n != 1 {
		t.Fatalf("backend reads = %d, want 1", n)
	}
}
