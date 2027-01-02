package media

import (
	"bytes"
	"container/list"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

type Storage interface {
	Read(key string, offset int64, limit int) ([]byte, bool)
	Size(key string) (int64, bool)
	Write(key string, data []byte) error
	WriteReader(key string, r io.Reader, size int64) error
	Delete(key string) error
}

const defaultMaxOpenBlobFiles = 256

type localOpenFile struct {
	path  string
	f     *os.File
	refs  int
	stale bool
	elem  *list.Element
}

// Local reads blobs from disk, keeping a bounded LRU of open file handles so
// per-chunk downloads do not open/close the file on every request. Handles are
// reference counted: eviction closes only files no reader is using.
type Local struct {
	dir string

	mu      sync.Mutex
	open    map[string]*localOpenFile
	order   *list.List
	maxOpen int
}

func NewLocal(dir string) (*Local, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Local{
		dir:     dir,
		open:    make(map[string]*localOpenFile),
		order:   list.New(),
		maxOpen: defaultMaxOpenBlobFiles,
	}, nil
}

func (l *Local) path(key string) string {
	return filepath.Join(l.dir, escapeKey(key))
}

func (l *Local) acquire(path string) (*os.File, *localOpenFile, error) {
	l.mu.Lock()
	if lf, ok := l.open[path]; ok {
		lf.refs++
		l.order.MoveToFront(lf.elem)
		l.mu.Unlock()
		return lf.f, lf, nil
	}
	l.mu.Unlock()

	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	l.mu.Lock()
	if lf, ok := l.open[path]; ok {
		lf.refs++
		l.order.MoveToFront(lf.elem)
		l.mu.Unlock()
		_ = f.Close()
		return lf.f, lf, nil
	}
	lf := &localOpenFile{path: path, f: f, refs: 1}
	lf.elem = l.order.PushFront(lf)
	l.open[path] = lf
	l.evictLocked()
	l.mu.Unlock()
	return f, lf, nil
}

func (l *Local) release(lf *localOpenFile) {
	if lf == nil {
		return
	}
	l.mu.Lock()
	lf.refs--
	if lf.refs <= 0 && lf.stale {
		lf.refs = 0
		if lf.f != nil {
			_ = lf.f.Close()
			lf.f = nil
		}
	}
	l.mu.Unlock()
}

func (l *Local) evictLocked() {
	for len(l.open) > l.maxOpen {
		evicted := false
		for el := l.order.Back(); el != nil; el = el.Prev() {
			lf := el.Value.(*localOpenFile)
			if lf.refs > 0 {
				continue
			}
			l.order.Remove(el)
			delete(l.open, lf.path)
			lf.stale = true
			if lf.f != nil {
				_ = lf.f.Close()
				lf.f = nil
			}
			evicted = true
			break
		}
		if !evicted {
			return
		}
	}
}

// dropLocked invalidates an entry after the file was replaced or deleted.
func (l *Local) drop(path string) {
	l.mu.Lock()
	lf, ok := l.open[path]
	if !ok {
		l.mu.Unlock()
		return
	}
	delete(l.open, path)
	if lf.elem != nil {
		l.order.Remove(lf.elem)
		lf.elem = nil
	}
	lf.stale = true
	if lf.refs <= 0 && lf.f != nil {
		_ = lf.f.Close()
		lf.f = nil
	}
	l.mu.Unlock()
}

func (l *Local) Read(key string, offset int64, limit int) ([]byte, bool) {
	path := l.path(key)
	f, lf, err := l.acquire(path)
	if err != nil {
		return nil, false
	}
	defer l.release(lf)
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
	dst := l.path(key)
	l.drop(dst)
	if err := os.Rename(name, dst); err != nil {
		_ = os.Remove(name)
		return err
	}
	l.drop(dst)
	return nil
}

func (l *Local) Delete(key string) error {
	dst := l.path(key)
	l.drop(dst)
	if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	l.drop(dst)
	return nil
}

const hexDigits = "0123456789ABCDEF"

func (l *Local) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, lf := range l.open {
		lf.stale = true
		lf.refs = 0
		if lf.f != nil {
			_ = lf.f.Close()
			lf.f = nil
		}
	}
	clear(l.open)
	l.order.Init()
	return nil
}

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
