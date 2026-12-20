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
	probe   string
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
	probeName := "ffprobe"
	if ext := filepath.Ext(path); ext != "" {
		probeName += ext
	}
	probe := filepath.Join(filepath.Dir(path), probeName)
	if _, err := os.Stat(probe); err != nil {
		if found, lookErr := exec.LookPath("ffprobe"); lookErr == nil {
			probe = found
		} else {
			probe = ""
		}
	}
	if timeout <= 0 {
		timeout = ThumbnailTimeout
	}
	if concurrency <= 0 {
		concurrency = 2
	}
	return &FFmpegThumbnailer{path: path, probe: probe, timeout: timeout, slots: make(chan struct{}, concurrency)}, nil
}

func NewFFmpegThumbnailerFromPATH(concurrency int) (*FFmpegThumbnailer, error) {
	return NewFFmpegThumbnailer("", 0, concurrency)
}

func (t *FFmpegThumbnailer) Extract(ctx context.Context, data []byte, mimeType string) ([]byte, error) {
	return t.extract(ctx, data, mimeType, thumbnailMaxSide)
}

func (t *FFmpegThumbnailer) ExtractAvatar(ctx context.Context, data []byte, mimeType string) ([]byte, error) {
	return t.extract(ctx, data, mimeType, avatarStillSize)
}

func (t *FFmpegThumbnailer) extract(ctx context.Context, data []byte, mimeType string, maxSide int) ([]byte, error) {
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
	return normalizeThumbnail(frame, maxSide), nil
}

// Probe returns the video stream dimensions when ffprobe is available.
func (t *FFmpegThumbnailer) Probe(ctx context.Context, data []byte, mimeType string) (int, int, bool) {
	if t == nil || t.probe == "" || len(data) == 0 || len(data) > ThumbnailMaxInputBytes {
		return 0, 0, false
	}
	select {
	case t.slots <- struct{}{}:
		defer func() { <-t.slots }()
	case <-ctx.Done():
		return 0, 0, false
	}
	runCtx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()
	dir, err := os.MkdirTemp("", "baigram-probe-*")
	if err != nil {
		return 0, 0, false
	}
	defer os.RemoveAll(dir)
	input := filepath.Join(dir, "input"+videoExtension(mimeType))
	if err := os.WriteFile(input, data, 0o600); err != nil {
		return 0, 0, false
	}
	cmd := exec.CommandContext(runCtx, t.probe,
		"-v", "error", "-select_streams", "v:0",
		"-show_entries", "stream=width,height", "-of", "csv=s=x:p=0", input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return 0, 0, false
	}
	parts := strings.Split(strings.TrimSpace(string(out)), "x")
	if len(parts) != 2 {
		return 0, 0, false
	}
	var w, h int
	if _, err := fmt.Sscanf(parts[0], "%d", &w); err != nil {
		return 0, 0, false
	}
	if _, err := fmt.Sscanf(parts[1], "%d", &h); err != nil {
		return 0, 0, false
	}
	if w <= 0 || h <= 0 {
		return 0, 0, false
	}
	return w, h, true
}

func normalizeThumbnail(frame []byte, maxSide int) []byte {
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
	if maxSide <= 0 {
		maxSide = thumbnailMaxSide
	}
	w, h := fitWithin(src.Bounds().Dx(), src.Bounds().Dy(), maxSide)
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
