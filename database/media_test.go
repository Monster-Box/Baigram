package database

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

func openMediaTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestDocumentRoundTrip(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	id := time.Now().UnixNano() & 0x7fffffffffffffff
	if id == 0 {
		id = 1
	}
	t.Cleanup(func() { _, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE id=?`, id) })

	doc := &Document{
		ID: id, OwnerID: 7001, AccessHash: id ^ 0x1234, FileReference: []byte("ref-doc"),
		Date: int(time.Now().Unix()), DCID: 2, MimeType: "video/mp4", Size: 4096,
		Attributes: []DocumentAttribute{
			{Kind: DocAttrVideo, W: 1280, H: 720, Duration: 12.5, SupportsStreaming: true, VideoCodec: "h264"},
			{Kind: DocAttrFilename, FileName: "clip.mp4"},
		},
		Thumbs: []PhotoSize{{Kind: PhotoSizeKindDefault, Type: "m", W: 320, H: 180, Size: 900}},
	}
	if err := st.CreateDocument(ctx, doc); err != nil {
		t.Fatalf("create document: %v", err)
	}
	got, err := st.GetDocument(ctx, id)
	if err != nil {
		t.Fatalf("get document: %v", err)
	}
	if got.MimeType != "video/mp4" || len(got.Attributes) != 2 || len(got.Thumbs) != 1 {
		t.Fatalf("document roundtrip mismatch: %#v", got)
	}
	if got.Attributes[0].VideoCodec != "h264" || !got.Attributes[0].SupportsStreaming {
		t.Fatalf("video attribute mismatch: %#v", got.Attributes[0])
	}
	if !bytes.Equal(got.FileReference, doc.FileReference) {
		t.Fatalf("file reference mismatch: %x", got.FileReference)
	}

	docs, err := st.GetDocuments(ctx, []int64{id, 0, id})
	if err != nil || len(docs) != 1 || docs[0].ID != id {
		t.Fatalf("get documents: %v %#v", err, docs)
	}

	if err := st.DeleteDocument(ctx, id); err != nil {
		t.Fatalf("delete document: %v", err)
	}
	if _, err := st.GetDocument(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("deleted document still visible: %v", err)
	}
}

func TestFileBlobUpsert(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	key := fmt.Sprintf("test:blob:%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = st.DB.ExecContext(ctx, `DELETE FROM file_blobs WHERE location_key=?`, key) })

	first := FileBlob{LocationKey: key, Backend: "local", ObjectKey: "obj-1", Size: 10, MimeType: "image/jpeg"}
	if err := st.PutFileBlob(ctx, first); err != nil {
		t.Fatalf("put blob: %v", err)
	}
	second := first
	second.ObjectKey = "obj-2"
	second.Size = 20
	if err := st.PutFileBlob(ctx, second); err != nil {
		t.Fatalf("upsert blob: %v", err)
	}
	got, err := st.GetFileBlob(ctx, key)
	if err != nil {
		t.Fatalf("get blob: %v", err)
	}
	if got.ObjectKey != "obj-2" || got.Size != 20 {
		t.Fatalf("blob upsert mismatch: %#v", got)
	}
	if err := st.DeleteFileBlob(ctx, key); err != nil {
		t.Fatalf("delete blob: %v", err)
	}
	if _, err := st.GetFileBlob(ctx, key); err == nil {
		t.Fatal("deleted blob still readable")
	}
}

func TestUploadPartIndex(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	fileID := int64(4242)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_parts WHERE owner_id=?`, owner)
	})

	if err := st.SaveUploadPartIndex(ctx, owner, fileID, 0, 1024, []byte("aa")); err != nil {
		t.Fatalf("save part 0: %v", err)
	}
	if err := st.SaveUploadPartIndex(ctx, owner, fileID, 1, 512, []byte("bb")); err != nil {
		t.Fatalf("save part 1: %v", err)
	}
	if err := st.SaveUploadPartIndex(ctx, owner, fileID, 1, 600, []byte("cc")); err != nil {
		t.Fatalf("overwrite part 1: %v", err)
	}
	parts, err := st.ListUploadParts(ctx, owner, fileID)
	if err != nil || len(parts) != 2 {
		t.Fatalf("list parts: %v %#v", err, parts)
	}
	if parts[1].Size != 600 {
		t.Fatalf("part overwrite mismatch: %#v", parts[1])
	}
	size, err := st.UploadFileSize(ctx, owner, fileID)
	if err != nil || size != 1624 {
		t.Fatalf("file size: %v %d", err, size)
	}
	usage, count, files, err := st.UploadUsage(ctx, owner)
	if err != nil || usage != 1624 || count != 2 || files != 1 {
		t.Fatalf("usage: %v %d %d %d", err, usage, count, files)
	}
	if err := st.DeleteUploadPartIndex(ctx, owner, fileID); err != nil {
		t.Fatalf("delete parts: %v", err)
	}
	if parts, _ := st.ListUploadParts(ctx, owner, fileID); len(parts) != 0 {
		t.Fatalf("parts not deleted: %#v", parts)
	}
}

func TestUploadReceiptDedupe(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	fileID := int64(9001)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, owner)
	})

	intent := []byte("intent-hash")
	winner, created, err := st.PutUploadReceipt(ctx, UploadReceipt{
		OwnerID: owner, FileID: fileID, Kind: MediaKindPhoto, IntentHash: intent, MediaID: 111,
	})
	if err != nil || !created || winner.MediaID != 111 {
		t.Fatalf("first receipt: %v created=%v %#v", err, created, winner)
	}
	winner, created, err = st.PutUploadReceipt(ctx, UploadReceipt{
		OwnerID: owner, FileID: fileID, Kind: MediaKindPhoto, IntentHash: intent, MediaID: 222,
	})
	if err != nil || created || winner.MediaID != 111 {
		t.Fatalf("duplicate receipt must keep winner: %v created=%v %#v", err, created, winner)
	}
	got, found, err := st.GetUploadReceipt(ctx, owner, fileID, MediaKindPhoto)
	if err != nil || !found || got.MediaID != 111 || !bytes.Equal(got.IntentHash, intent) {
		t.Fatalf("get receipt: %v found=%v %#v", err, found, got)
	}
}

func TestMediaUsageBytesQuery(t *testing.T) {
	st := openMediaTestStore(t)
	n, err := st.MediaUsageBytes(context.Background())
	if err != nil {
		t.Fatalf("media usage: %v", err)
	}
	if n < 0 {
		t.Fatalf("media usage negative: %d", n)
	}
}

func testEnv(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func testEnvInt(name string, fallback int) int {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func testStoreConfig() Config {
	return Config{
		MySQLHost:     testEnv("MYSQL_HOST", "127.0.0.1"),
		MySQLPort:     testEnvInt("MYSQL_PORT", 3306),
		MySQLUser:     testEnv("MYSQL_USER", "root"),
		MySQLPassword: os.Getenv("MYSQL_PASSWORD"),
		MySQLDatabase: testEnv("MYSQL_TEST_DATABASE", testEnv("MYSQL_DATABASE", "baigram_test")),
		RedisHost:     testEnv("REDIS_HOST", "127.0.0.1"),
		RedisPort:     testEnvInt("REDIS_PORT", 6380),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RedisDB:       testEnvInt("REDIS_DB", 9),
	}
}
