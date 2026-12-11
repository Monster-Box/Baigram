package rpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/gotd/td/tg"
)

func TestFileReferenceRotation(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()
	alice := newTestUser(t, st, "RefA")
	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, alice.ID, fileID, testPNG(t, 200, 150), 1<<20)
	photo, err := d.createPhotoFromUpload(ctx, st, alice.ID, fileID, parts)
	if err != nil {
		t.Fatalf("create photo: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE id=?`, photo.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, alice.ID)
	})

	SetFileReferenceSecret([]byte("unit-test-secret"))
	t.Cleanup(func() { SetFileReferenceSecret(nil) })

	current := currentFileReference(photo.FileReference)
	if bytes.Equal(current, photo.FileReference) {
		t.Fatal("rotation must derive a new reference")
	}
	if !validFileReference(photo.FileReference, current) {
		t.Fatal("current reference must validate")
	}
	previous := deriveFileReference(photo.FileReference, time.Now().Unix()/fileReferenceWindowSeconds-1)
	if !validFileReference(photo.FileReference, previous) {
		t.Fatal("previous window reference must validate")
	}

	loc := &tg.InputPhotoFileLocation{
		ID: photo.ID, AccessHash: photo.AccessHash, FileReference: current, ThumbSize: "x",
	}
	if _, err := callGetFile(t, d, testSession(alice.ID), loc); err != nil {
		t.Fatalf("download with rotated reference: %v", err)
	}

	bad := *loc
	bad.FileReference = bytes.Repeat([]byte{0xAB}, sha256.Size)
	if _, err := callGetFile(t, d, testSession(alice.ID), &bad); err == nil {
		t.Fatal("bogus reference must fail")
	} else {
		assertRPCError(t, err, "FILE_REFERENCE_EXPIRED")
	}
}
