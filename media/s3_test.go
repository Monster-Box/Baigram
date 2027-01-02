package media

import (
	"bytes"
	"context"
	"image"
	"image/jpeg"
	"os"
	"strconv"
	"testing"
)

func TestS3RoundTrip(t *testing.T) {
	endpoint := os.Getenv("MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("MINIO_ENDPOINT not set")
	}
	useSSL, _ := strconv.ParseBool(os.Getenv("MINIO_USE_SSL"))
	s3, err := NewS3(S3Config{
		Endpoint:  endpoint,
		AccessKey: os.Getenv("MINIO_ACCESS_KEY"),
		SecretKey: os.Getenv("MINIO_SECRET_KEY"),
		Bucket:    os.Getenv("MINIO_BUCKET"),
		UseSSL:    useSSL,
	})
	if err != nil {
		t.Skipf("minio unavailable: %v", err)
	}
	data := []byte("baigram-minio-roundtrip")
	if err := s3.Write("test:roundtrip", data); err != nil {
		t.Fatalf("write: %v", err)
	}
	got, ok := s3.Read("test:roundtrip", 0, len(data))
	if !ok || !bytes.Equal(got, data) {
		t.Fatalf("read: %q %v", got, ok)
	}
	if size, ok := s3.Size("test:roundtrip"); !ok || size != int64(len(data)) {
		t.Fatalf("size: %d %v", size, ok)
	}
	if part, ok := s3.Read("test:roundtrip", 5, 4); !ok || !bytes.Equal(part, data[5:9]) {
		t.Fatalf("range read: %q %v", part, ok)
	}
	if err := s3.Delete("test:roundtrip"); err != nil {
		t.Fatalf("delete: %v", err)
	}

	store, err := New(Config{
		MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "s3",
		S3: S3Config{
			Endpoint: endpoint, AccessKey: os.Getenv("MINIO_ACCESS_KEY"),
			SecretKey: os.Getenv("MINIO_SECRET_KEY"), Bucket: os.Getenv("MINIO_BUCKET"), UseSSL: useSSL,
		},
	})
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var raw bytes.Buffer
	if err := jpeg.Encode(&raw, image.NewRGBA(image.Rect(0, 0, 400, 300)), &jpeg.Options{Quality: 80}); err != nil {
		t.Fatalf("encode: %v", err)
	}
	sizes, _, err := store.WritePhoto(context.Background(), 99001, raw.Bytes())
	if err != nil {
		t.Fatalf("write photo: %v", err)
	}
	if len(sizes) != 3 {
		t.Fatalf("sizes: %#v", sizes)
	}
	if data, ok := store.ReadPhoto(99001, "s", 0, 1<<20); !ok || len(data) == 0 {
		t.Fatal("read s")
	}
	if data, ok := store.ReadPhoto(99001, "c", 0, 1<<20); !ok || !bytes.Equal(data, raw.Bytes()) {
		t.Fatal("read c")
	}
	store.DeletePhoto(99001, nil)
	if _, ok := store.ReadPhoto(99001, "s", 0, 10); ok {
		t.Fatal("photo not deleted")
	}
}
