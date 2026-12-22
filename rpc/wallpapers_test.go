package rpc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func writeWallPaperTestFixture(t *testing.T) (string, []byte, []byte) {
	t.Helper()
	dir := t.TempDir()
	docBytes := append([]byte{0xff, 0xd8, 0xff, 0xe0}, bytes.Repeat([]byte("wp"), 80)...)
	thumbBytes := append([]byte{0xff, 0xd8, 0xff, 0xe0}, bytes.Repeat([]byte("th"), 24)...)

	if err := os.MkdirAll(filepath.Join(dir, "documents"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "thumbs", "m"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "documents", "5001.jpg"), docBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "thumbs", "m", "5001.jpg"), thumbBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	bg := 0x112233
	bg2 := 0x445566
	intensity := 50
	rawRef := base64.StdEncoding.EncodeToString([]byte("wp-ref-5001"))
	stripped := base64.StdEncoding.EncodeToString([]byte{0x01, 0x08, 0x08})
	manifest := wallPaperManifestJSON{
		Hash:  123456789,
		Count: 3,
		Wallpapers: []wallPaperJSON{
			{
				ID:      1001,
				Type:    "wallPaperNoFile",
				Default: true,
				Settings: &wallPaperSettingsJSON{
					BackgroundColor:       &bg,
					SecondBackgroundColor: &bg2,
				},
			},
			{
				ID:         2001,
				Type:       "wallPaper",
				Pattern:    true,
				AccessHash: 9001,
				Slug:       "test-slug",
				Settings: &wallPaperSettingsJSON{
					Blur:            true,
					BackgroundColor: &bg,
					Intensity:       &intensity,
				},
				Document: &wallPaperDocJSON{
					ID:            5001,
					AccessHash:    7001,
					FileReference: wallPaperJSONBytes{Base64: rawRef},
					Date:          1700000000,
					MimeType:      "image/jpeg",
					Size:          int64(len(docBytes)),
					DCID:          4,
					File:          "documents/5001.jpg",
					Attributes: []wallPaperAttrJSON{
						{Kind: "DocumentAttributeImageSize", W: 1080, H: 1920},
						{Kind: "DocumentAttributeFilename", FileName: "wall.jpg"},
					},
					Thumbs: []wallPaperThumbJSON{
						{Kind: "PhotoStrippedSize", Type: "i", Bytes: &wallPaperJSONBytes{Base64: stripped}},
						{Kind: "PhotoSize", Type: "m", W: 180, H: 320, Size: len(thumbBytes), File: "thumbs/m/5001.jpg"},
					},
				},
			},
			{
				ID:         2002,
				Type:       "wallPaper",
				Dark:       true,
				Pattern:    true,
				AccessHash: 9002,
				Slug:       "test-slug", // intentionally shared slug
				Document: &wallPaperDocJSON{
					ID:            5001, // intentionally shared doc
					AccessHash:    7001,
					FileReference: wallPaperJSONBytes{Base64: rawRef},
					Date:          1700000000,
					MimeType:      "image/jpeg",
					Size:          int64(len(docBytes)),
					DCID:          4,
					File:          "documents/5001.jpg",
				},
			},
		},
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "wallpapers.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, docBytes, thumbBytes
}

func saveAndRestoreWallPapers(t *testing.T) {
	t.Helper()
	wallPapersMu.RLock()
	prev := wallPapers
	wallPapersMu.RUnlock()
	t.Cleanup(func() {
		wallPapersMu.Lock()
		wallPapers = prev
		wallPapersMu.Unlock()
	})
}

func newWallPaperTestDispatcher() *Dispatcher {
	return NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestWallPapersRPC(t *testing.T) {
	saveAndRestoreWallPapers(t)
	dir, docBytes, thumbBytes := writeWallPaperTestFixture(t)
	if err := LoadWallPapers(dir); err != nil {
		t.Fatalf("LoadWallPapers: %v", err)
	}

	prevSecret := fileReferenceSecret
	SetFileReferenceSecret(nil)
	t.Cleanup(func() { SetFileReferenceSecret(prevSecret) })

	d := newWallPaperTestDispatcher()
	d.SetStore(&database.Store{})

	// Unauthenticated requests must be rejected.
	_, err := callRPCAsErr(t, d, testSession(0), &tg.AccountGetWallPapersRequest{})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.AccountGetWallPaperRequest{Wallpaper: &tg.InputWallPaperNoFile{ID: 1001}})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.AccountGetMultiWallPapersRequest{Wallpapers: []tg.InputWallPaperClass{&tg.InputWallPaperNoFile{ID: 1001}}})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// account.getWallPapers returns all entries on wire.
	out, wire := callRPCAsWire(t, d, testSession(101), &tg.AccountGetWallPapersRequest{})
	if len(wire) == 0 {
		t.Fatal("getWallPapers wire empty")
	}
	list, ok := out.(*tg.AccountWallPapers)
	if !ok {
		t.Fatalf("getWallPapers returned %T", out)
	}
	if list.Hash != 123456789 || len(list.Wallpapers) != 3 {
		t.Fatalf("getWallPapers hash=%d len=%d", list.Hash, len(list.Wallpapers))
	}
	wp, ok := list.Wallpapers[1].(*tg.WallPaper)
	if !ok {
		t.Fatalf("entry[1] = %T, want *tg.WallPaper", list.Wallpapers[1])
	}
	doc, ok := wp.Document.(*tg.Document)
	if !ok || doc.DCID != serverDC {
		t.Fatalf("doc=%T dc=%d want serverDC=%d", wp.Document, doc.DCID, serverDC)
	}

	// Matching hash returns AccountWallPapersNotModified.
	notMod := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPapersRequest{Hash: 123456789})
	if _, ok := notMod.(*tg.AccountWallPapersNotModified); !ok {
		t.Fatalf("matching hash returned %T", notMod)
	}

	// account.getWallPaper resolves by ID+AccessHash, Slug (first wins), and NoFile ID.
	gotByID := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 2002, AccessHash: 9002},
	})
	if g, ok := gotByID.(*tg.WallPaper); !ok || g.ID != 2002 {
		t.Fatalf("getWallPaper by id returned %#v", gotByID)
	}
	gotBySlug := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaperSlug{Slug: "test-slug"},
	})
	if g, ok := gotBySlug.(*tg.WallPaper); !ok || g.ID != 2001 {
		t.Fatalf("getWallPaper by slug returned %#v, want id=2001", gotBySlug)
	}
	gotNoFile := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 1001},
	})
	if g, ok := gotNoFile.(*tg.WallPaperNoFile); !ok || g.ID != 1001 {
		t.Fatalf("getWallPaper nofile returned %#v", gotNoFile)
	}
	// Any InputWallPaperNoFile ID is accepted (solid/gradient wallpapers).
	gotArbitraryNoFile := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaperNoFile{ID: 424242},
	})
	if g, ok := gotArbitraryNoFile.(*tg.WallPaperNoFile); !ok || g.ID != 424242 {
		t.Fatalf("getWallPaper arbitrary nofile returned %#v", gotArbitraryNoFile)
	}

	// Wrong access hash or missing wallpaper -> WALLPAPER_INVALID.
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 2001, AccessHash: 9001 ^ 1},
	})
	requireRPCError(t, err, "WALLPAPER_INVALID")
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaperSlug{Slug: "nope"},
	})
	requireRPCError(t, err, "WALLPAPER_INVALID")

	// account.getMultiWallPapers encodes wire vector and skips unknown entries.
	var mreq bin.Buffer
	if err := (&tg.AccountGetMultiWallPapersRequest{
		Wallpapers: []tg.InputWallPaperClass{
			&tg.InputWallPaperNoFile{ID: 1001},
			&tg.InputWallPaperSlug{Slug: "missing"},
			&tg.InputWallPaper{ID: 2001, AccessHash: 9001},
		},
	}).Encode(&mreq); err != nil {
		t.Fatalf("encode getMultiWallPapers: %v", err)
	}
	mtaken, err := d.table.TakeOpt(layerx.L228, &mreq, layerx.Opts{})
	if err != nil {
		t.Fatalf("take getMultiWallPapers: %v", err)
	}
	multiOut, err := d.table.Serve(withRPCSession(context.Background(), testSession(101)), mtaken)
	if err != nil {
		t.Fatalf("serve getMultiWallPapers: %v", err)
	}
	vec, ok := multiOut.(wallPaperVector)
	if !ok || len(vec) != 2 {
		t.Fatalf("getMultiWallPapers returned %#v, want 2 items", multiOut)
	}
	if err := vec.ValidateResult(mtaken.Mark()); err != nil {
		t.Fatalf("validate multi wallpaper vector: %v", err)
	}
	var vb bin.Buffer
	if err := vec.EncodeVectorAt(&vb, layerx.L228); err != nil {
		t.Fatalf("encode multi wallpaper vector: %v", err)
	}
	ctor, err := vb.Int()
	if err != nil || ctor != 0x1cb5c415 {
		t.Fatalf("vector ctor=%08x err=%v", ctor, err)
	}
	count, err := vb.Int()
	if err != nil || count != 2 {
		t.Fatalf("vector count=%d err=%v", count, err)
	}
	tooMany := make([]tg.InputWallPaperClass, maxMultiWallPapers+1)
	for i := range tooMany {
		tooMany[i] = &tg.InputWallPaperNoFile{ID: 1001}
	}
	_, err = callRPCAsErr(t, d, testSession(101), &tg.AccountGetMultiWallPapersRequest{Wallpapers: tooMany})
	requireRPCError(t, err, "WALLPAPER_INVALID")

	// upload.getFile serves full wallpaper document, chunks, and m thumbnail.
	getFile := func(sess *mtp.Session, offset int64, limit int, accessHash int64, ref []byte, thumb string) (layerx.Out, error) {
		return callRPCAsErr(t, d, sess, &tg.UploadGetFileRequest{
			Location: &tg.InputDocumentFileLocation{
				ID:            doc.ID,
				AccessHash:    accessHash,
				FileReference: ref,
				ThumbSize:     thumb,
			},
			Offset: offset,
			Limit:  limit,
		})
	}
	fileOut, err := getFile(testSession(7), 0, 32, doc.AccessHash, doc.FileReference, "")
	if err != nil {
		t.Fatalf("wallpaper doc prefix: %v", err)
	}
	file := fileOut.(*tg.UploadFile)
	if !bytes.Equal(file.Bytes, docBytes[:32]) {
		t.Fatalf("prefix mismatch: got %d bytes", len(file.Bytes))
	}
	if _, ok := file.Type.(*tg.StorageFileJpeg); !ok {
		t.Fatalf("storage type=%T, want StorageFileJpeg", file.Type)
	}
	fileOut, err = getFile(testSession(7), 32, 1<<20, doc.AccessHash, doc.FileReference, "")
	if err != nil {
		t.Fatalf("wallpaper doc tail: %v", err)
	}
	if !bytes.Equal(fileOut.(*tg.UploadFile).Bytes, docBytes[32:]) {
		t.Fatal("tail mismatch")
	}

	thumbOut, err := getFile(testSession(7), 0, 1<<20, doc.AccessHash, doc.FileReference, "m")
	if err != nil {
		t.Fatalf("wallpaper thumb: %v", err)
	}
	if !bytes.Equal(thumbOut.(*tg.UploadFile).Bytes, thumbBytes) {
		t.Fatal("thumb bytes mismatch")
	}

	_, err = getFile(testSession(7), 0, 32, doc.AccessHash^1, doc.FileReference, "")
	requireRPCError(t, err, "FILE_ID_INVALID")
	_, err = getFile(testSession(7), 0, 32, doc.AccessHash, []byte("bad-ref"), "")
	requireRPCError(t, err, "FILE_REFERENCE_INVALID")
	_, err = getFile(testSession(7), 0, 32, doc.AccessHash, doc.FileReference, "x")
	requireRPCError(t, err, "LOCATION_INVALID")
	_, err = getFile(testSession(7), int64(len(docBytes))+1, 32, doc.AccessHash, doc.FileReference, "")
	requireRPCError(t, err, "OFFSET_INVALID")
	_, err = getFile(testSession(0), 0, 32, doc.AccessHash, doc.FileReference, "")
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// Rotated file references must validate too.
	SetFileReferenceSecret([]byte("wallpaper-test-secret"))
	wpReloaded := callRPCAs(t, d, testSession(101), &tg.AccountGetWallPaperRequest{
		Wallpaper: &tg.InputWallPaper{ID: 2001, AccessHash: 9001},
	}).(*tg.WallPaper)
	rotatedRef := wpReloaded.Document.(*tg.Document).FileReference
	fileOut, err = getFile(testSession(7), 0, 16, doc.AccessHash, rotatedRef, "")
	if err != nil {
		t.Fatalf("rotated wallpaper doc: %v", err)
	}
	if !bytes.Equal(fileOut.(*tg.UploadFile).Bytes, docBytes[:16]) {
		t.Fatal("rotated prefix mismatch")
	}
}

func TestLoadWallPapersRejectsTraversal(t *testing.T) {
	saveAndRestoreWallPapers(t)
	dir := t.TempDir()
	manifest := `{"hash":1,"count":1,"wallpapers":[{"id":1,"type":"wallPaper","access_hash":1,"document":{"id":2,"access_hash":3,"file_reference":{"__bytes__":""},"date":1,"mime_type":"image/jpeg","size":1,"file":"../secret.jpg"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "wallpapers.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := LoadWallPapers(dir); err == nil {
		t.Fatal("expected traversal path error")
	}
}

func TestLoadRealWallPapers(t *testing.T) {
	saveAndRestoreWallPapers(t)
	const realDir = "../data/wallps"
	if _, err := os.Stat(filepath.Join(realDir, "wallpapers.json")); err != nil {
		t.Skip("data/wallps not present")
	}
	if err := LoadWallPapers(realDir); err != nil {
		t.Fatalf("LoadWallPapers(%s): %v", realDir, err)
	}
	col := snapshotWallPapers()
	if len(col.items) == 0 || len(col.docs) == 0 {
		t.Fatalf("loaded empty catalog: items=%d docs=%d", len(col.items), len(col.docs))
	}
	t.Logf("loaded real wallpapers: items=%d unique_docs=%d hash=%d", len(col.items), len(col.docs), col.hash)
}
