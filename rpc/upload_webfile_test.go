package rpc

import (
	"bytes"
	"io"
	"log/slog"
	"math"
	"strings"
	"testing"

	"github.com/gotd/td/tg"
)

func newWebFileDispatcher() *Dispatcher {
	return NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestUploadGetWebFileGeoTile(t *testing.T) {
	d := newWebFileDispatcher()
	sess := testSession(1001)
	req := func(offset, limit int) *tg.UploadGetWebFileRequest {
		return &tg.UploadGetWebFileRequest{
			Location: &tg.InputWebFileGeoPointLocation{
				GeoPoint:   &tg.InputGeoPoint{Lat: 39.9, Long: 116.4},
				AccessHash: 12345,
				W:          100, H: 100, Zoom: 15, Scale: 1,
			},
			Offset: offset,
			Limit:  limit,
		}
	}
	out, err := callRPCAsErr(t, d, sess, req(0, 1<<20))
	if err != nil {
		t.Fatalf("getWebFile: %v", err)
	}
	file, ok := out.(*tg.UploadWebFile)
	if !ok {
		t.Fatalf("response %T, want *tg.UploadWebFile", out)
	}
	if file.MimeType != "image/png" {
		t.Fatalf("mime = %q, want image/png", file.MimeType)
	}
	if _, ok := file.FileType.(*tg.StorageFilePng); !ok {
		t.Fatalf("file type %T, want *tg.StorageFilePng", file.FileType)
	}
	if file.Size != len(file.Bytes) || file.Size == 0 {
		t.Fatalf("size=%d bytes=%d", file.Size, len(file.Bytes))
	}
	if !bytes.HasPrefix(file.Bytes, []byte{0x89, 'P', 'N', 'G'}) {
		t.Fatalf("bytes are not a PNG")
	}
	if file.Mtime == 0 {
		t.Fatal("mtime is zero")
	}

	// 分片续传：offset/limit 按字节切片，Size 始终是完整大小。
	chunk, err := callRPCAsErr(t, d, sess, req(4, 8))
	if err != nil {
		t.Fatalf("getWebFile offset: %v", err)
	}
	chunkFile := chunk.(*tg.UploadWebFile)
	if chunkFile.Size != file.Size {
		t.Fatalf("chunk size=%d, want %d", chunkFile.Size, file.Size)
	}
	if !bytes.Equal(chunkFile.Bytes, file.Bytes[4:12]) {
		t.Fatalf("chunk bytes mismatch")
	}

	// offset 超过文件大小返回空 bytes，但 Size 仍为完整大小。
	tail, err := callRPCAsErr(t, d, sess, req(file.Size+10, 16))
	if err != nil {
		t.Fatalf("getWebFile tail: %v", err)
	}
	tailFile := tail.(*tg.UploadWebFile)
	if tailFile.Size != file.Size || len(tailFile.Bytes) != 0 {
		t.Fatalf("tail size=%d bytes=%d", tailFile.Size, len(tailFile.Bytes))
	}
}

func TestUploadGetWebFileValidation(t *testing.T) {
	d := newWebFileDispatcher()
	sess := testSession(1001)
	geo := func(lat, long float64) *tg.InputWebFileGeoPointLocation {
		return &tg.InputWebFileGeoPointLocation{
			GeoPoint: &tg.InputGeoPoint{Lat: lat, Long: long},
			W:        100, H: 100, Zoom: 15, Scale: 1,
		}
	}
	cases := []struct {
		name string
		req  *tg.UploadGetWebFileRequest
		want string
	}{
		{
			name: "url location rejected",
			req: &tg.UploadGetWebFileRequest{
				Location: &tg.InputWebFileLocation{URL: "https://example.com/a.png", AccessHash: 1},
				Limit:    4096,
			},
			want: "LOCATION_INVALID",
		},
		{
			name: "empty geo point rejected",
			req: &tg.UploadGetWebFileRequest{
				Location: &tg.InputWebFileGeoPointLocation{GeoPoint: &tg.InputGeoPointEmpty{}, W: 100, H: 100, Zoom: 15, Scale: 1},
				Limit:    4096,
			},
			want: "LOCATION_INVALID",
		},
		{
			name: "lat out of range",
			req:  &tg.UploadGetWebFileRequest{Location: geo(91, 0), Limit: 4096},
			want: "LOCATION_INVALID",
		},
		{
			name: "long out of range",
			req:  &tg.UploadGetWebFileRequest{Location: geo(0, -181), Limit: 4096},
			want: "LOCATION_INVALID",
		},
		{
			name: "nan coordinate",
			req:  &tg.UploadGetWebFileRequest{Location: geo(math.NaN(), 0), Limit: 4096},
			want: "LOCATION_INVALID",
		},
		{
			name: "inf coordinate",
			req:  &tg.UploadGetWebFileRequest{Location: geo(0, math.Inf(1)), Limit: 4096},
			want: "LOCATION_INVALID",
		},
		{
			name: "negative offset",
			req: &tg.UploadGetWebFileRequest{
				Location: geo(1, 2), Offset: -1, Limit: 4096,
			},
			want: "OFFSET_INVALID",
		},
		{
			name: "zero limit",
			req: &tg.UploadGetWebFileRequest{
				Location: geo(1, 2), Limit: 0,
			},
			want: "LIMIT_INVALID",
		},
	}
	for _, tc := range cases {
		_, err := callRPCAsErr(t, d, sess, tc.req)
		if err == nil {
			t.Fatalf("%s: expected %s, got nil", tc.name, tc.want)
		}
		requireRPCError(t, err, tc.want)
	}

	if _, err := callRPCAsErr(t, d, testSession(0), &tg.UploadGetWebFileRequest{
		Location: geo(1, 2), Limit: 4096,
	}); err == nil {
		t.Fatal("unauthenticated call must fail")
	} else {
		requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	}
}

func TestUploadGetWebFileStableMtimeAcrossChunks(t *testing.T) {
	d := newWebFileDispatcher()
	sess := testSession(1001)
	req := func(offset int) *tg.UploadGetWebFileRequest {
		return &tg.UploadGetWebFileRequest{
			Location: &tg.InputWebFileGeoPointLocation{
				GeoPoint: &tg.InputGeoPoint{Lat: 39.9, Long: 116.4},
				W:        100, H: 100, Zoom: 15, Scale: 1,
			},
			Offset: offset,
			Limit:  8,
		}
	}
	first, err := callRPCAsErr(t, d, sess, req(0))
	if err != nil {
		t.Fatalf("chunk 0: %v", err)
	}
	second, err := callRPCAsErr(t, d, sess, req(8))
	if err != nil {
		t.Fatalf("chunk 1: %v", err)
	}
	f1, f2 := first.(*tg.UploadWebFile), second.(*tg.UploadWebFile)
	if f1.Mtime == 0 || f1.Mtime != f2.Mtime {
		t.Fatalf("mtime must be stable across chunks: %d vs %d", f1.Mtime, f2.Mtime)
	}
	if f1.Size != f2.Size {
		t.Fatalf("size unstable: %d vs %d", f1.Size, f2.Size)
	}
}

func TestUploadGetWebFileRateLimited(t *testing.T) {
	d := newWebFileDispatcher()
	sess := testSession(1001)
	req := &tg.UploadGetWebFileRequest{
		Location: &tg.InputWebFileGeoPointLocation{
			GeoPoint: &tg.InputGeoPoint{Lat: 39.9, Long: 116.4},
			W:        64, H: 64, Zoom: 15, Scale: 1,
		},
		Offset: 0,
		Limit:  1024,
	}
	for i := 0; i < webFileUserRateMax; i++ {
		if _, err := callRPCAsErr(t, d, sess, req); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	if _, err := callRPCAsErr(t, d, sess, req); err == nil {
		t.Fatal("request over per-user rate must fail")
	} else if !strings.HasPrefix(err.Error(), "rpc error FLOOD_WAIT") && !strings.Contains(err.Error(), "FLOOD_WAIT") {
		t.Fatalf("error=%v, want FLOOD_WAIT", err)
	}
}
