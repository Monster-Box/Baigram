package media

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type Storage interface {
	Read(key string, offset int64, limit int) ([]byte, bool)
	Size(key string) (int64, bool)
	Write(key string, data []byte) error
	WriteReader(key string, r io.Reader, size int64) error
	Delete(key string) error
}

type Local struct {
	dir string
}

func NewLocal(dir string) (*Local, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Local{dir: dir}, nil
}

func (l *Local) path(key string) string {
	return filepath.Join(l.dir, escapeKey(key))
}

func (l *Local) Read(key string, offset int64, limit int) ([]byte, bool) {
	f, err := os.Open(l.path(key))
	if err != nil {
		return nil, false
	}
	defer f.Close()
	if offset < 0 || limit <= 0 {
		return []byte{}, true
	}
	buf := make([]byte, limit)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, false
	}
	return buf[:n], true
}

func (l *Local) Size(key string) (int64, bool) {
	fi, err := os.Stat(l.path(key))
	if err != nil {
		return 0, false
	}
	return fi.Size(), true
}

func (l *Local) Write(key string, data []byte) error {
	return l.WriteReader(key, bytes.NewReader(data), int64(len(data)))
}

func (l *Local) WriteReader(key string, r io.Reader, size int64) error {
	tmp, err := os.CreateTemp(l.dir, ".tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	if _, err := io.Copy(tmp, r); err != nil {
		_ = tmp.Close()
		_ = os.Remove(name)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	if err := os.Rename(name, l.path(key)); err != nil {
		_ = os.Remove(name)
		return err
	}
	return nil
}

func (l *Local) Delete(key string) error {
	if err := os.Remove(l.path(key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

const hexDigits = "0123456789ABCDEF"

func escapeKey(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for i := 0; i < len(key); i++ {
		c := key[i]
		if c < 0x20 || c == 0x7f || strings.ContainsRune(`%:*?"<>|\/`, rune(c)) {
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}
