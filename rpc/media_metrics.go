package rpc

import (
	"fmt"
	"io"
	"sync/atomic"
)

type mediaMetrics struct {
	uploadBytes      atomic.Int64
	photosCreated    atomic.Uint64
	documentsCreated atomic.Uint64
	thumbnailFails   atomic.Uint64
	faststartApplied atomic.Uint64
	gifsTranscoded   atomic.Uint64
	albumsSent       atomic.Uint64
	downloadsDenied  atomic.Uint64
}

var mediaStats mediaMetrics

func (d *Dispatcher) WriteMediaMetrics(w io.Writer) {
	lines := []struct {
		name  string
		value int64
	}{
		{"baigram_media_upload_bytes_total", mediaStats.uploadBytes.Load()},
		{"baigram_media_photos_created_total", int64(mediaStats.photosCreated.Load())},
		{"baigram_media_documents_created_total", int64(mediaStats.documentsCreated.Load())},
		{"baigram_media_thumbnail_failures_total", int64(mediaStats.thumbnailFails.Load())},
		{"baigram_media_faststart_applied_total", int64(mediaStats.faststartApplied.Load())},
		{"baigram_media_gifs_transcoded_total", int64(mediaStats.gifsTranscoded.Load())},
		{"baigram_media_albums_sent_total", int64(mediaStats.albumsSent.Load())},
		{"baigram_media_downloads_denied_total", int64(mediaStats.downloadsDenied.Load())},
	}
	for _, line := range lines {
		_, _ = fmt.Fprintf(w, "%s %d\n", line.name, line.value)
	}
}
