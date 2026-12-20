package media

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	GIFTranscodeTimeout       = 20 * time.Second
	GIFTranscodeMaxInputBytes = 50 << 20
	GIFTranscodeMaxOutputSize = 200 << 20
)

type GIFVideo struct {
	Data     []byte
	Width    int
	Height   int
	Duration float64
}

type GIFTranscoder interface {
	Transcode(ctx context.Context, data []byte) (GIFVideo, error)
}

type FFmpegGIFTranscoder struct {
	ffmpeg  string
	ffprobe string
	timeout time.Duration
	slots   chan struct{}
}

func NewFFmpegGIFTranscoder() (*FFmpegGIFTranscoder, error) {
	return NewFFmpegGIFTranscoderAt("")
}


func NewFFmpegGIFTranscoderAt(path string) (*FFmpegGIFTranscoder, error) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if path != "" {
		ffmpeg, err = path, nil
	}
	if err != nil {
		return nil, err
	}
	probe := "ffprobe"
	if ext := filepath.Ext(ffmpeg); ext != "" {
		probe += ext
	}
	probe = filepath.Join(filepath.Dir(ffmpeg), probe)
	if _, err := os.Stat(probe); err != nil {
		probe, err = exec.LookPath("ffprobe")
		if err != nil {
			return nil, err
		}
	}
	return &FFmpegGIFTranscoder{
		ffmpeg: ffmpeg, ffprobe: probe, timeout: GIFTranscodeTimeout,
		slots: make(chan struct{}, 2),
	}, nil
}

func (t *FFmpegGIFTranscoder) Transcode(ctx context.Context, data []byte) (GIFVideo, error) {
	if t == nil || t.ffmpeg == "" || t.ffprobe == "" {
		return GIFVideo{}, errors.New("media: gif transcoder unavailable")
	}
	if len(data) == 0 || len(data) > GIFTranscodeMaxInputBytes {
		return GIFVideo{}, fmt.Errorf("media: gif size out of range: %d", len(data))
	}
	select {
	case t.slots <- struct{}{}:
		defer func() { <-t.slots }()
	case <-ctx.Done():
		return GIFVideo{}, ctx.Err()
	}
	runCtx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()

	dir, err := os.MkdirTemp("", "baigram-gif-*")
	if err != nil {
		return GIFVideo{}, err
	}
	defer os.RemoveAll(dir)

	input := filepath.Join(dir, "input.gif")
	if err := os.WriteFile(input, data, 0o600); err != nil {
		return GIFVideo{}, err
	}
	output := filepath.Join(dir, "output.mp4")
	cmd := exec.CommandContext(runCtx, t.ffmpeg,
		"-hide_banner", "-loglevel", "error", "-y",
		"-i", input, "-map", "0:v:0", "-an",
		"-vf", "scale=ceil(iw/2)*2:ceil(ih/2)*2:flags=lanczos",
		"-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
		"-pix_fmt", "yuv420p", "-movflags", "+faststart", output)
	if out, err := cmd.CombinedOutput(); err != nil {
		if runCtx.Err() != nil {
			return GIFVideo{}, runCtx.Err()
		}
		return GIFVideo{}, fmt.Errorf("media: ffmpeg gif transcode: %w: %s", err, trimOutput(out))
	}
	info, err := os.Stat(output)
	if err != nil || info.Size() <= 0 || info.Size() > GIFTranscodeMaxOutputSize {
		return GIFVideo{}, errors.New("media: gif output size invalid")
	}
	meta, err := t.probe(runCtx, output)
	if err != nil {
		return GIFVideo{}, err
	}
	video, err := os.ReadFile(output)
	if err != nil {
		return GIFVideo{}, err
	}
	meta.Data = video
	return meta, nil
}

func (t *FFmpegGIFTranscoder) probe(ctx context.Context, path string) (GIFVideo, error) {
	cmd := exec.CommandContext(ctx, t.ffprobe, "-v", "error", "-select_streams", "v:0",
		"-show_entries", "stream=width,height,duration:format=duration", "-of", "json", path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return GIFVideo{}, fmt.Errorf("media: ffprobe gif output: %w: %s", err, trimOutput(out))
	}
	var result struct {
		Streams []struct {
			Width    int    `json:"width"`
			Height   int    `json:"height"`
			Duration string `json:"duration"`
		} `json:"streams"`
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if err := json.Unmarshal(out, &result); err != nil || len(result.Streams) != 1 {
		return GIFVideo{}, errors.New("media: invalid gif probe metadata")
	}
	stream := result.Streams[0]
	duration := parsePositiveFloat(stream.Duration)
	if duration == 0 {
		duration = parsePositiveFloat(result.Format.Duration)
	}
	if stream.Width <= 0 || stream.Height <= 0 || duration <= 0 {
		return GIFVideo{}, errors.New("media: incomplete gif video metadata")
	}
	return GIFVideo{Width: stream.Width, Height: stream.Height, Duration: duration}, nil
}

func parsePositiveFloat(value string) float64 {
	v, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil || v <= 0 {
		return 0
	}
	return v
}
