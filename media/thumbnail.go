package media

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const (
	ThumbnailTimeout       = 5 * time.Second
	ThumbnailMaxInputBytes = 200 << 20
	thumbnailMaxSide       = 320
	maxThumbFrameBytes     = 8 << 20
	maxThumbSourceSide     = 8192
	maxThumbSourcePixels   = 33_000_000
)

type Thumbnailer interface {
	Extract(ctx context.Context, data []byte, mimeType string) ([]byte, error)
}

type FFmpegThumbnailer struct {
	path    string
	timeout time.Duration
	slots   chan struct{}
}

func NewFFmpegThumbnailer(path string, timeout time.Duration, concurrency int) (*FFmpegThumbnailer, error) {
	if path == "" {
		found, err := exec.LookPath("ffmpeg")
		if err != nil {
			return nil, err
		}
		path = found
	}
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = ThumbnailTimeout
	}
	if concurrency <= 0 {
		concurrency = 2
	}
	return &FFmpegThumbnailer{path: path, timeout: timeout, slots: make(chan struct{}, concurrency)}, nil
}

func NewFFmpegThumbnailerFromPATH(concurrency int) (*FFmpegThumbnailer, error) {
	return NewFFmpegThumbnailer("", 0, concurrency)
}

func (t *FFmpegThumbnailer) Extract(ctx context.Context, data []byte, mimeType string) ([]byte, error) {
	if t == nil || t.path == "" {
		return nil, errors.New("media: thumbnailer unavailable")
	}
	if len(data) == 0 {
		return nil, errors.New("media: empty video")
	}
	if len(data) > ThumbnailMaxInputBytes {
		return nil, fmt.Errorf("media: video too large for thumbnail: %d", len(data))
	}
	select {
	case t.slots <- struct{}{}:
		defer func() { <-t.slots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	runCtx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()

	dir, err := os.MkdirTemp("", "baigram-thumb-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)

	input := filepath.Join(dir, "input"+videoExtension(mimeType))
	if err := os.WriteFile(input, data, 0o600); err != nil {
		return nil, err
	}
	output := filepath.Join(dir, "thumb.jpg")
	cmd := exec.CommandContext(runCtx, t.path,
		"-hide_banner", "-loglevel", "error", "-y",
		"-i", input, "-frames:v", "1",
		"-vf", "scale='min(1600,iw)':-2",
		"-f", "image2", "-vcodec", "mjpeg", output)
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("media: ffmpeg thumbnail: %w: %s", err, trimOutput(out))
	}
	if st, err := os.Stat(output); err != nil {
		return nil, err
	} else if st.Size() > maxThumbFrameBytes {
		return nil, fmt.Errorf("media: thumbnail frame too large (%d)", st.Size())
	}
	frame, err := os.ReadFile(output)
	if err != nil {
		return nil, err
	}
	if len(frame) == 0 {
		return nil, errors.New("media: empty thumbnail")
	}
	return normalizeThumbnail(frame), nil
}

func normalizeThumbnail(frame []byte) []byte {
	cfg, _, err := image.DecodeConfig(bytes.NewReader(frame))
	if err != nil {
		return frame
	}
	if cfg.Width > maxThumbSourceSide || cfg.Height > maxThumbSourceSide ||
		int64(cfg.Width)*int64(cfg.Height) > maxThumbSourcePixels {
		return nil
	}
	src, _, err := image.Decode(bytes.NewReader(frame))
	if err != nil {
		return frame
	}
	w, h := fitWithin(src.Bounds().Dx(), src.Bounds().Dy(), thumbnailMaxSide)
	buf, err := encodeImage(scaleImage(src, w, h), "jpeg")
	if err != nil {
		return frame
	}
	return buf
}

func videoExtension(mimeType string) string {
	switch strings.ToLower(strings.TrimSpace(mimeType)) {
	case "video/quicktime":
		return ".mov"
	case "video/x-m4v":
		return ".m4v"
	case "video/webm":
		return ".webm"
	default:
		return ".mp4"
	}
}

func trimOutput(out []byte) string {
	msg := strings.TrimSpace(string(out))
	if len(msg) > 256 {
		msg = msg[:256]
	}
	return msg
}
