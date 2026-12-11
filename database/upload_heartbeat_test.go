package database

import (
	"context"
	"testing"
	"time"
)

func TestUploadPartHeartbeatAndSlot(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	fileID := int64(7101)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_parts WHERE owner_id=?`, owner)
	})

	size, exists, fileParts, err := st.UploadPartSlot(ctx, owner, fileID, 0)
	if err != nil || exists || fileParts != 0 || size != 0 {
		t.Fatalf("slot before save: %v %v %d %d", err, exists, fileParts, size)
	}

	if err := st.SaveUploadPartIndex(ctx, owner, fileID, 0, 1024, []byte("aa")); err != nil {
		t.Fatalf("save part: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE upload_parts SET created_at=NOW() - INTERVAL 48 HOUR WHERE owner_id=?`, owner); err != nil {
		t.Fatalf("age part: %v", err)
	}
	if _, err := st.DeleteExpiredUploadParts(ctx, time.Now().Add(-24*time.Hour), 100); err != nil {
		t.Fatalf("expire stale: %v", err)
	}
	var left int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM upload_parts WHERE owner_id=?`, owner).Scan(&left); err != nil {
		t.Fatalf("count: %v", err)
	}
	if left != 0 {
		t.Fatalf("stale part not expired: %d", left)
	}

	if err := st.SaveUploadPartIndex(ctx, owner, fileID, 0, 1024, []byte("aa")); err != nil {
		t.Fatalf("save part again: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE upload_parts SET created_at=NOW() - INTERVAL 30 HOUR WHERE owner_id=?`, owner); err != nil {
		t.Fatalf("age part: %v", err)
	}
	if err := st.SaveUploadPartIndex(ctx, owner, fileID, 0, 2048, []byte("bb")); err != nil {
		t.Fatalf("refresh part: %v", err)
	}
	if _, err := st.DeleteExpiredUploadParts(ctx, time.Now().Add(-24*time.Hour), 100); err != nil {
		t.Fatalf("expire after refresh: %v", err)
	}
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM upload_parts WHERE owner_id=?`, owner).Scan(&left); err != nil {
		t.Fatalf("count: %v", err)
	}
	if left != 1 {
		t.Fatalf("refreshed part was expired: %d", left)
	}

	size, exists, fileParts, err = st.UploadPartSlot(ctx, owner, fileID, 0)
	if err != nil || !exists || fileParts != 1 || size != 2048 {
		t.Fatalf("slot after refresh: %v %v %d %d", err, exists, fileParts, size)
	}
}
