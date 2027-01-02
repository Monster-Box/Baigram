package media

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
)

var (
	ErrParts    = errors.New("media: missing parts")
	ErrTooLarge = errors.New("media: file too large")
	ErrPhoto    = errors.New("media: invalid photo")
)

const maxParts = 20000

const (
	SizeKindVideo              = "video"
	SizeKindVideoEmojiMarkup   = "video_emoji_markup"
	SizeKindVideoStickerMarkup = "video_sticker_markup"
)

type Size struct {
	Type string `json:"t"`
	W    int    `json:"w"`
	H    int    `json:"h"`
	Size int    `json:"s"`

	Kind                 string  `json:"k,omitempty"`
	VideoStartTs         float64 `json:"vts,omitempty"`
	EmojiID              int64   `json:"eid,omitempty"`
	BackgroundColors     []int   `json:"bg,omitempty"`
	StickerID            int64   `json:"sid,omitempty"`
	StickerSetID         int64   `json:"ssid,omitempty"`
	StickerSetAccessHash int64   `json:"ssh,omitempty"`
	StickerSetShortName  string  `json:"ssn,omitempty"`
	StickerSetSystemKey  string  `json:"ssk,omitempty"`
}

type Config struct {
	MediaDir  string
	UploadDir string
	Driver    string
	S3        S3Config
	CacheMB   int
}

type Store struct {
	partsDir    string
	blobs       Storage
	backendName string
	guard       SpaceGuard
	sem         chan struct{}
}

func New(cfg Config) (*Store, error) {
	if cfg.MediaDir == "" {
		cfg.MediaDir = filepath.Join("data", "media")
	}
	if cfg.UploadDir == "" {
		cfg.UploadDir = filepath.Join("data", "uploads")
	}
	if cfg.Driver == "" {
		cfg.Driver = "local"
	}
	if err := os.MkdirAll(cfg.UploadDir, 0o755); err != nil {
		return nil, err
	}
	var backend Storage
	switch cfg.Driver {
	case "local":
		local, err := NewLocal(cfg.MediaDir)
		if err != nil {
			return nil, err
		}
		backend = local
	case "s3":
		cfg.S3.FallbackDir = cfg.MediaDir
		s3, err := NewS3(cfg.S3)
		if err != nil {
			return nil, err
		}
		backend = s3
	default:
		return nil, errors.New("media: unknown storage driver " + cfg.Driver)
	}
	if cfg.CacheMB > 0 {
		if cached := NewCache(backend, int64(cfg.CacheMB)<<20, 0); cached != nil {
			backend = cached
		}
	}
	workers := runtime.NumCPU()
	if workers < 2 {
		workers = 2
	}
	if workers > 16 {
		workers = 16
	}
	return &Store{partsDir: cfg.UploadDir, blobs: backend, backendName: cfg.Driver, sem: make(chan struct{}, workers)}, nil
}

func (s *Store) Close() error {
	if closer, ok := s.blobs.(interface{ Close() error }); ok {
		return closer.Close()
	}
	return nil
}

func (s *Store) SavePart(ownerID, clientID int64, part int, data []byte) error {
	if part < 0 || part >= maxParts {
		return ErrParts
	}
	if err := s.checkSpace(int64(len(data))); err != nil {
		return err
	}
	dir := s.partDir(ownerID, clientID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := filepath.Join(dir, strconv.Itoa(part)+".tmp")
	dst := filepath.Join(dir, strconv.Itoa(part))
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func (s *Store) Commit(ctx context.Context, ownerID, clientID int64, parts int, maxSize int64) ([]byte, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	if parts <= 0 || parts > maxParts {
		return nil, ErrParts
	}
	dir := s.partDir(ownerID, clientID)
	var out bytes.Buffer
	for i := 0; i < parts; i++ {
		b, err := os.ReadFile(filepath.Join(dir, strconv.Itoa(i)))
		if err != nil {
			return nil, ErrParts
		}
		out.Write(b)
		if int64(out.Len()) > maxSize {
			_ = os.RemoveAll(dir)
			return nil, ErrTooLarge
		}
	}
	if out.Len() == 0 {
		return nil, ErrParts
	}
	_ = os.RemoveAll(dir)
	return out.Bytes(), nil
}

func (s *Store) RemoveUpload(ownerID, clientID int64) error {
	return os.RemoveAll(s.partDir(ownerID, clientID))
}

func (s *Store) partDir(ownerID, clientID int64) string {
	return filepath.Join(s.partsDir, strconv.FormatInt(ownerID, 10), strconv.FormatUint(uint64(clientID), 16))
}

func PhotoKey(photoID int64, sizeType string) string {
	return "photo:" + strconv.FormatInt(photoID, 10) + ":" + sizeType
}

func (s *Store) WritePhoto(ctx context.Context, photoID int64, data []byte) ([]Size, []byte, error) {
	if photoID == 0 || len(data) == 0 {
		return nil, nil, ErrPhoto
	}
	if err := s.checkSpace(int64(len(data))); err != nil {
		return nil, nil, err
	}
	if err := s.acquire(ctx); err != nil {
		return nil, nil, err
	}
	defer s.release()
	sizes, blobs := renderPhoto(data)
	for i := range sizes {
		if err := s.blobs.Write(PhotoKey(photoID, sizes[i].Type), blobs[i]); err != nil {
			for j := 0; j < i; j++ {
				_ = s.blobs.Delete(PhotoKey(photoID, sizes[j].Type))
			}
			return nil, nil, err
		}
	}
	return sizes, blobs[0], nil
}

func (s *Store) WritePhotoPart(ctx context.Context, photoID int64, sizeType string, data []byte) error {
	if photoID == 0 || sizeType == "" || len(data) == 0 {
		return ErrPhoto
	}
	if err := s.checkSpace(int64(len(data))); err != nil {
		return err
	}
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.release()
	return s.blobs.Write(PhotoKey(photoID, sizeType), data)
}

func (s *Store) ReadPhoto(photoID int64, sizeType string, offset int64, limit int) ([]byte, bool) {
	return s.blobs.Read(PhotoKey(photoID, sizeType), offset, limit)
}

func (s *Store) acquire(ctx context.Context) error {
	select {
	case s.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) release() { <-s.sem }

func (s *Store) DeletePhoto(photoID int64, sizesJSON []byte) {
	var sizes []Size
	if len(sizesJSON) > 0 {
		_ = json.Unmarshal(sizesJSON, &sizes)
	}
	if len(sizes) == 0 {
		sizes = []Size{{Type: "s"}, {Type: "a"}, {Type: "c"}}
	}
	for _, size := range sizes {
		if size.Type == "" {
			continue
		}
		_ = s.blobs.Delete(PhotoKey(photoID, size.Type))
	}
}
