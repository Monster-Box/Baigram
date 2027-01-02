package media

import (
	"bytes"
	"context"
	"image"
	"image/jpeg"
	"testing"
)

func TestStorePartsAndPhoto(t *testing.T) {
	store, err := New(Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	img := image.NewRGBA(image.Rect(0, 0, 400, 300))
	var raw bytes.Buffer
	if err := jpeg.Encode(&raw, img, &jpeg.Options{Quality: 80}); err != nil {
		t.Fatalf("encode jpeg: %v", err)
	}
	data := raw.Bytes()
	half := len(data) / 2
	if err := store.SavePart(1, 2, 0, data[:half]); err != nil {
		t.Fatalf("save part 0: %v", err)
	}
	if err := store.SavePart(1, 2, 1, data[half:]); err != nil {
		t.Fatalf("save part 1: %v", err)
	}
	assembled, err := store.Commit(context.Background(), 1, 2, 2, 10<<20)
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if !bytes.Equal(assembled, data) {
		t.Fatalf("assembled %d bytes, want %d", len(assembled), len(data))
	}

	sizes, _, err := store.WritePhoto(context.Background(), 42, assembled)
	if err != nil {
		t.Fatalf("write photo: %v", err)
	}
	if len(sizes) != 3 || sizes[0].Type != "s" || sizes[1].Type != "a" || sizes[2].Type != "c" {
		t.Fatalf("sizes: %#v", sizes)
	}
	if sizes[0].W != 150 || sizes[0].H != 150 || sizes[1].W != 160 || sizes[1].H != 160 {
		t.Fatalf("avatar renditions: %#v", sizes)
	}
	if sizes[2].W != 400 || sizes[2].H != 300 {
		t.Fatalf("original size: %#v", sizes[2])
	}

	small, ok := store.ReadPhoto(42, "s", 0, 1<<20)
	if !ok {
		t.Fatal("read s")
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(small))
	if err != nil || cfg.Width != 150 || cfg.Height != 150 {
		t.Fatalf("decoded s = %#v %v", cfg, err)
	}
	orig, ok := store.ReadPhoto(42, "c", 0, 1<<20)
	if !ok || !bytes.Equal(orig, data) {
		t.Fatalf("read c mismatch: %d", len(orig))
	}
	part, ok := store.ReadPhoto(42, "c", 10, 20)
	if !ok || !bytes.Equal(part, data[10:30]) {
		t.Fatalf("range read: %d", len(part))
	}

	store.DeletePhoto(42, nil)
	if _, ok := store.ReadPhoto(42, "s", 0, 10); ok {
		t.Fatal("photo not deleted")
	}
}

func TestCacheRoundTrip(t *testing.T) {
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatalf("local: %v", err)
	}
	t.Cleanup(func() { _ = local.Close() })
	cache := NewCache(local, 1<<20, 0)
	if cache == nil {
		t.Fatal("nil cache")
	}
	data := []byte("0123456789")
	if err := cache.Write("k", data); err != nil {
		t.Fatalf("write: %v", err)
	}
	got, ok := cache.Read("k", 2, 4)
	if !ok || !bytes.Equal(got, data[2:6]) {
		t.Fatalf("read: %q %v", got, ok)
	}
	if err := cache.Delete("k"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok := cache.Read("k", 0, 4); ok {
		t.Fatal("stale cache after delete")
	}
}
