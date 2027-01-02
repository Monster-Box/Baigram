package media

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

type fixedSpaceGuard struct {
	allow bool
}

func (g fixedSpaceGuard) Allow(int64) (bool, error) { return g.allow, nil }

func TestSpaceGuardBlocksWrites(t *testing.T) {
	ctx := context.Background()
	ms, err := New(Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	ms.SetSpaceGuard(fixedSpaceGuard{allow: false})
	if err := ms.WriteBlob(ctx, "k", bytes.NewReader([]byte("x")), 1); !errors.Is(err, ErrStorageFull) {
		t.Fatalf("write blob: %v", err)
	}
	if err := ms.SavePart(1, 2, 0, []byte("x")); !errors.Is(err, ErrStorageFull) {
		t.Fatalf("save part: %v", err)
	}
	if _, _, err := ms.WriteMessagePhoto(ctx, 42, []byte("not-an-image")); !errors.Is(err, ErrStorageFull) {
		t.Fatalf("write photo: %v", err)
	}

	ms.SetSpaceGuard(fixedSpaceGuard{allow: true})
	if err := ms.WriteBlob(ctx, "k", bytes.NewReader([]byte("x")), 1); err != nil {
		t.Fatalf("allowed write: %v", err)
	}
}
