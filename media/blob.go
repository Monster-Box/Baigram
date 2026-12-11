package media

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
)

//partStream opens one upload part at a time so a 20k-part file holds one fd
type partStream struct {
	dir   string
	parts int
	idx   int
	cur   *os.File
}

func (p *partStream) Read(b []byte) (int, error) {
	for {
		if p.cur == nil {
			if p.idx >= p.parts {
				return 0, io.EOF
			}
			f, err := os.Open(filepath.Join(p.dir, strconv.Itoa(p.idx)))
			if err != nil {
				return 0, ErrParts
			}
			p.cur = f
			p.idx++
		}
		n, err := p.cur.Read(b)
		if n > 0 {
			return n, nil
		}
		if errors.Is(err, io.EOF) {
			_ = p.cur.Close()
			p.cur = nil
			continue
		}
		return n, err
	}
}

func (p *partStream) Close() error {
	if p.cur == nil {
		return nil
	}
	err := p.cur.Close()
	p.cur = nil
	return err
}

// Assemble never holds the write semaphore: callers stream into WriteBlob, which takes it.
func (s *Store) Assemble(ctx context.Context, ownerID, clientID int64, parts int) (io.ReadCloser, int64, error) {
	if parts <= 0 || parts > maxParts {
		return nil, 0, ErrParts
	}
	dir := s.partDir(ownerID, clientID)
	var total int64
	for i := 0; i < parts; i++ {
		info, err := os.Stat(filepath.Join(dir, strconv.Itoa(i)))
		if err != nil {
			return nil, 0, ErrParts
		}
		total += info.Size()
	}
	if total == 0 {
		return nil, 0, ErrParts
	}
	return &partStream{dir: dir, parts: parts}, total, nil
}

func (s *Store) BackendName() string {
	return s.backendName
}

func (s *Store) WriteBlob(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := s.checkSpace(size); err != nil {
		return err
	}
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.release()
	return s.blobs.WriteReader(key, r, size)
}

func (s *Store) ReadBlob(ctx context.Context, key string, offset int64, limit int) ([]byte, bool) {
	return s.blobs.Read(key, offset, limit)
}

func (s *Store) StatBlob(ctx context.Context, key string) (int64, bool) {
	return s.blobs.Size(key)
}

func (s *Store) DeleteBlob(ctx context.Context, key string) error {
	return s.blobs.Delete(key)
}
