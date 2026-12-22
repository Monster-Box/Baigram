package admin

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"image"
	"image/png"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/rpc"
)

func writeWallPaperAdminFixture(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := M{
		"fetched_at": "2026-01-01T00:00:00Z",
		"hash":       123,
		"count":      1,
		"wallpapers": []any{
			M{
				"id":      11,
				"type":    "wallPaperNoFile",
				"default": true,
				"settings": M{
					"background_color": 0x112233,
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
}

func newWallPaperAdminTestServer(t *testing.T, dir string, reload func() error) *Server {
	t.Helper()
	webDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(webDir, "index.html"), []byte("admin-index"), 0o644); err != nil {
		t.Fatal(err)
	}
	ms := newMemStore()
	s, err := New(Config{
		Username: "admin", Password: "secret-pass",
		WebDir: webDir, WallpapersDir: dir, ReloadWallPapers: reload,
		Store: ms,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func testWallPaperPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for i := 0; i < len(img.Pix); i += 4 {
		img.Pix[i] = 0x20
		img.Pix[i+1] = 0x60
		img.Pix[i+2] = 0xa0
		img.Pix[i+3] = 0xff
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func postWallPaperMultipart(t *testing.T, s *Server, token string, fileBytes []byte, filename string, fields map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	if fileBytes != nil {
		fw, err := mw.CreateFormFile("file", filename)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fw.Write(fileBytes); err != nil {
			t.Fatal(err)
		}
	}
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/admin/api/v1/wallpapers", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func TestDefaultWallPaperAdminCRUD(t *testing.T) {
	dir := t.TempDir()
	writeWallPaperAdminFixture(t, dir)
	reloads := 0
	reload := func() error {
		reloads++
		return rpc.LoadWallPapers(dir)
	}
	s := newWallPaperAdminTestServer(t, dir, reload)
	super := login(t, s, "admin", "secret-pass")

	rec := getJSON(t, s, "/admin/api/v1/wallpapers", super)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d body = %s", rec.Code, rec.Body.String())
	}
	var list struct {
		Items []adminWallPaperItem `json:"items"`
		Hash  string               `json:"hash"`
		Count int                  `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("list json: %v", err)
	}
	if len(list.Items) != 1 || list.Items[0].ID != 11 || list.Items[0].Type != "wallPaperNoFile" || !list.Items[0].Default {
		t.Fatalf("list items = %+v", list.Items)
	}
	if list.Items[0].Settings == nil || intPtrVal(list.Items[0].Settings.BackgroundColor) != 0x112233 {
		t.Fatalf("list settings = %+v", list.Items[0].Settings)
	}

	pngBytes := testWallPaperPNG(t, 120, 80)
	fields := map[string]string{
		"slug":                    "my-bg",
		"dark":                    "true",
		"pattern":                 "true",
		"blur":                    "true",
		"background_color":        "#112233",
		"second_background_color": "#445566",
		"intensity":               "40",
		"rotation":                "90",
	}
	rec = postWallPaperMultipart(t, s, super, pngBytes, "mybg.png", fields)
	if rec.Code != http.StatusOK {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	var created adminWallPaperItem
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("create json: %v body=%s", err, rec.Body.String())
	}
	var rawCreated map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &rawCreated); err != nil || len(rawCreated["id"]) == 0 || rawCreated["id"][0] != '"' {
		t.Fatalf("created id must be encoded as JSON string to avoid JS precision loss: %s", rec.Body.String())
	}
	if len(rawCreated["access_hash"]) == 0 || rawCreated["access_hash"][0] != '"' {
		t.Fatalf("created access_hash must be encoded as JSON string: %s", rec.Body.String())
	}
	if created.ID == 0 || created.Slug != "my-bg" || !created.Default || !created.Dark || !created.Pattern {
		t.Fatalf("created item = %+v", created)
	}
	if created.MimeType != "image/png" || created.Size != int64(len(pngBytes)) || created.Width != 120 || created.Height != 80 || !created.HasPreview {
		t.Fatalf("created file metadata = %+v", created)
	}
	if created.Settings == nil || !created.Settings.Blur ||
		intPtrVal(created.Settings.BackgroundColor) != 0x112233 ||
		intPtrVal(created.Settings.SecondBackgroundColor) != 0x445566 ||
		intPtrVal(created.Settings.Intensity) != 40 ||
		intPtrVal(created.Settings.Rotation) != 90 {
		t.Fatalf("created settings = %+v", created.Settings)
	}
	if reloads != 1 {
		t.Fatalf("reloads = %d, want 1", reloads)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "wallpapers.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest wpManifestJSON
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Count != 2 || len(manifest.Wallpapers) != 2 || manifest.Hash == 123 {
		t.Fatalf("manifest count=%d len=%d hash=%d, want 2 entries with new hash", manifest.Count, len(manifest.Wallpapers), manifest.Hash)
	}
	var entry *wpJSON
	for i := range manifest.Wallpapers {
		if manifest.Wallpapers[i].ID == created.ID {
			entry = &manifest.Wallpapers[i]
		}
	}
	if entry == nil || entry.Document == nil {
		t.Fatalf("manifest missing created wallpaper: %+v", manifest.Wallpapers)
	}
	if _, err := base64.StdEncoding.DecodeString(entry.Document.FileReference.Base64); err != nil {
		t.Fatalf("file_reference not base64: %v", err)
	}
	docBytes, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(entry.Document.File)))
	if err != nil || !bytes.Equal(docBytes, pngBytes) {
		t.Fatalf("stored document mismatch: err=%v len=%d", err, len(docBytes))
	}
	if len(entry.Document.Thumbs) != 1 || entry.Document.Thumbs[0].File == "" || entry.Document.Thumbs[0].W != 120 || entry.Document.Thumbs[0].H != 80 {
		t.Fatalf("thumbs = %+v", entry.Document.Thumbs)
	}
	thumbBytes, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(entry.Document.Thumbs[0].File)))
	if err != nil || len(thumbBytes) != entry.Document.Thumbs[0].Size || len(thumbBytes) == 0 {
		t.Fatalf("stored thumb mismatch: err=%v len=%d want=%d", err, len(thumbBytes), entry.Document.Thumbs[0].Size)
	}
	foundFilename := false
	for _, attr := range entry.Document.Attributes {
		if attr.Kind == "DocumentAttributeFilename" && attr.FileName == "mybg.png" {
			foundFilename = true
		}
	}
	if !foundFilename {
		t.Fatalf("document attributes = %+v, want filename mybg.png", entry.Document.Attributes)
	}

	// Preview serves the uploaded bytes.
	prevRec := getJSON(t, s, "/admin/api/v1/wallpapers/"+jsonNumber(created.ID)+"/file", super)
	if prevRec.Code != http.StatusOK {
		t.Fatalf("preview status = %d body = %s", prevRec.Code, prevRec.Body.String())
	}
	if prevRec.Header().Get("Content-Type") != "image/png" {
		t.Fatalf("preview content-type = %q", prevRec.Header().Get("Content-Type"))
	}
	if !bytes.Equal(prevRec.Body.Bytes(), pngBytes) {
		t.Fatal("preview bytes mismatch")
	}

	// Invalid inputs.
	if rec = postWallPaperMultipart(t, s, super, pngBytes, "dup.png", map[string]string{"slug": "my-bg"}); rec.Code != http.StatusConflict {
		t.Fatalf("duplicate slug status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec = postWallPaperMultipart(t, s, super, pngBytes, "x.png", map[string]string{"slug": "bad slug"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad slug status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec = postWallPaperMultipart(t, s, super, nil, "", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing file status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec = postWallPaperMultipart(t, s, super, []byte("not an image"), "x.png", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid image status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec = postWallPaperMultipart(t, s, super, pngBytes, "x.png", map[string]string{"background_color": "#1234567"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid color status = %d body = %s", rec.Code, rec.Body.String())
	}

	// Failed catalog reload rolls back the manifest and removes new files.
	failNext := true
	reloads = 0
	s.cfg.ReloadWallPapers = func() error {
		reloads++
		if failNext {
			failNext = false
			return os.ErrInvalid
		}
		return rpc.LoadWallPapers(dir)
	}
	beforeManifest, err := os.ReadFile(filepath.Join(dir, "wallpapers.json"))
	if err != nil {
		t.Fatal(err)
	}
	beforeDocs, _ := os.ReadDir(filepath.Join(dir, "documents"))
	beforeThumbs, _ := os.ReadDir(filepath.Join(dir, "thumbs", "m"))
	rec = postWallPaperMultipart(t, s, super, pngBytes, "rollback.png", map[string]string{"slug": "rollback"})
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("reload failure status = %d body = %s", rec.Code, rec.Body.String())
	}
	afterManifest, err := os.ReadFile(filepath.Join(dir, "wallpapers.json"))
	if err != nil || !bytes.Equal(beforeManifest, afterManifest) {
		t.Fatalf("manifest not rolled back: err=%v", err)
	}
	afterDocs, _ := os.ReadDir(filepath.Join(dir, "documents"))
	afterThumbs, _ := os.ReadDir(filepath.Join(dir, "thumbs", "m"))
	if len(afterDocs) != len(beforeDocs) || len(afterThumbs) != len(beforeThumbs) {
		t.Fatalf("failed create left files: docs %d->%d thumbs %d->%d", len(beforeDocs), len(afterDocs), len(beforeThumbs), len(afterThumbs))
	}
	if reloads < 2 {
		t.Fatalf("reload calls after rollback = %d, want >= 2", reloads)
	}

	// Delete the created wallpaper and its files.
	delRec := requestJSON(t, s, http.MethodDelete, "/admin/api/v1/wallpapers/"+jsonNumber(created.ID), nil, super)
	if delRec.Code != http.StatusOK {
		t.Fatalf("delete status = %d body = %s", delRec.Code, delRec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(entry.Document.File))); !os.IsNotExist(err) {
		t.Fatalf("document file still exists after delete: err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(entry.Document.Thumbs[0].File))); !os.IsNotExist(err) {
		t.Fatalf("thumb file still exists after delete: err=%v", err)
	}
	raw, err = os.ReadFile(filepath.Join(dir, "wallpapers.json"))
	if err != nil {
		t.Fatal(err)
	}
	manifest = wpManifestJSON{}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Count != 1 || len(manifest.Wallpapers) != 1 || manifest.Wallpapers[0].ID != 11 {
		t.Fatalf("manifest after delete = %+v", manifest)
	}
	if rec = requestJSON(t, s, http.MethodDelete, "/admin/api/v1/wallpapers/"+jsonNumber(created.ID), nil, super); rec.Code != http.StatusNotFound {
		t.Fatalf("delete missing status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec = getJSON(t, s, "/admin/api/v1/wallpapers/"+jsonNumber(created.ID)+"/file", super); rec.Code != http.StatusNotFound {
		t.Fatalf("preview missing status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func TestDefaultWallPaperAdminPermissions(t *testing.T) {
	dir := t.TempDir()
	writeWallPaperAdminFixture(t, dir)
	s := newWallPaperAdminTestServer(t, dir, func() error { return rpc.LoadWallPapers(dir) })
	super := login(t, s, "admin", "secret-pass")
	ctx := context.Background()

	hash, err := bcrypt.GenerateFromPassword([]byte("mod-pass-1"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	for _, acct := range []*Account{
		{Username: "wpnone", PasswordHash: string(hash), Role: "admin", Permissions: "{}"},
		{Username: "wpread", PasswordHash: string(hash), Role: "admin",
			Permissions: `{"wallpapers":{"read":true,"write":false}}`},
		{Username: "wpwrite", PasswordHash: string(hash), Role: "admin",
			Permissions: `{"wallpapers":{"read":true,"write":true}}`},
	} {
		if err := s.store.CreateAdmin(ctx, acct); err != nil {
			t.Fatalf("create admin %s: %v", acct.Username, err)
		}
	}

	noPerm := login(t, s, "wpnone", "mod-pass-1")
	if rec := getJSON(t, s, "/admin/api/v1/wallpapers", noPerm); rec.Code != http.StatusForbidden {
		t.Fatalf("no-permission list status = %d body = %s", rec.Code, rec.Body.String())
	}
	readOnly := login(t, s, "wpread", "mod-pass-1")
	if rec := getJSON(t, s, "/admin/api/v1/wallpapers", readOnly); rec.Code != http.StatusOK {
		t.Fatalf("read-only list status = %d body = %s", rec.Code, rec.Body.String())
	}
	pngBytes := testWallPaperPNG(t, 32, 32)
	if rec := postWallPaperMultipart(t, s, readOnly, pngBytes, "ro.png", map[string]string{"slug": "ro"}); rec.Code != http.StatusForbidden {
		t.Fatalf("read-only create status = %d body = %s", rec.Code, rec.Body.String())
	}
	writer := login(t, s, "wpwrite", "mod-pass-1")
	rec := postWallPaperMultipart(t, s, writer, pngBytes, "pw.png", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("writer create status = %d body = %s", rec.Code, rec.Body.String())
	}
	var created adminWallPaperItem
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Slug == "" || !strings.HasPrefix(created.Slug, "admin-") {
		t.Fatalf("auto slug = %q, want admin- prefix", created.Slug)
	}
	if delRec := requestJSON(t, s, http.MethodDelete, "/admin/api/v1/wallpapers/"+jsonNumber(created.ID), nil, super); delRec.Code != http.StatusOK {
		t.Fatalf("super delete status = %d body = %s", delRec.Code, delRec.Body.String())
	}
}

func TestDefaultWallPaperPatternPreview(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "documents"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "thumbs", "m"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "documents", "77.tgv"), []byte("tgv-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	thumb := []byte("jpeg-thumb-bytes")
	if err := os.WriteFile(filepath.Join(dir, "thumbs", "m", "77.jpg"), thumb, 0o644); err != nil {
		t.Fatal(err)
	}
	manifest := M{
		"hash": 555, "count": 1,
		"wallpapers": []any{
			M{
				"id": 77, "type": "wallPaper", "default": true, "slug": "pattern", "access_hash": 88,
				"document": M{
					"id": 99, "access_hash": 100, "file_reference": M{"__bytes__": ""}, "date": 1,
					"mime_type": "application/x-tgwallpattern", "size": 8, "dc_id": 2, "file": "documents/77.tgv",
					"thumbs": []any{
						M{"_": "PhotoSize", "type": "m", "w": 10, "h": 20, "size": len(thumb), "file": "thumbs/m/77.jpg"},
					},
				},
			},
		},
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "wallpapers.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	s := newWallPaperAdminTestServer(t, dir, nil)
	token := login(t, s, "admin", "secret-pass")
	listRec := getJSON(t, s, "/admin/api/v1/wallpapers", token)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list status = %d body = %s", listRec.Code, listRec.Body.String())
	}
	var list struct {
		Items []adminWallPaperItem `json:"items"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &list); err != nil || len(list.Items) != 1 || !list.Items[0].HasPreview {
		t.Fatalf("list = %s, want pattern wallpaper with preview", listRec.Body.String())
	}
	rec := getJSON(t, s, "/admin/api/v1/wallpapers/77/file", token)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "image/jpeg" || !bytes.Equal(rec.Body.Bytes(), thumb) {
		t.Fatalf("pattern preview status=%d ct=%q body=%q", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
}

func TestValidateWallPaperPixelCap(t *testing.T) {
	// Minimal PNG header declaring 100000x100000 pixels (10^10 > cap). The cap
	// is checked from DecodeConfig before any pixel buffer is allocated.
	var buf bytes.Buffer
	buf.Write([]byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
	ihdr := make([]byte, 13)
	binary.BigEndian.PutUint32(ihdr[0:4], 100000)
	binary.BigEndian.PutUint32(ihdr[4:8], 100000)
	ihdr[8] = 8 // bit depth
	ihdr[9] = 2 // RGB
	buf.Write([]byte{0, 0, 0, 13})
	buf.WriteString("IHDR")
	buf.Write(ihdr)
	crc := crc32.ChecksumIEEE(append([]byte("IHDR"), ihdr...))
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], crc)
	buf.Write(crcBuf[:])
	if _, _, _, _, _, _, err := validateWallPaperImage(buf.Bytes()); err == nil || !strings.Contains(err.Error(), "图片尺寸过大") {
		t.Fatalf("validateWallPaperImage huge dimensions err = %v, want 图片尺寸过大", err)
	}
}

func intPtrVal(p *int) int {
	if p == nil {
		return -1
	}
	return *p
}

func jsonNumber(v int64) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}

func TestDefaultWallPaperAdminHardening(t *testing.T) {
	// Creating against a directory without a manifest initializes an empty
	// catalog instead of failing.
	dir := t.TempDir()
	s := newWallPaperAdminTestServer(t, dir, nil)
	super := login(t, s, "admin", "secret-pass")
	pngBytes := testWallPaperPNG(t, 64, 64)
	rec := postWallPaperMultipart(t, s, super, pngBytes, "first.png", map[string]string{"slug": "first"})
	if rec.Code != http.StatusOK {
		t.Fatalf("create without manifest status = %d body = %s", rec.Code, rec.Body.String())
	}
	var created adminWallPaperItem
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil || created.ID == 0 {
		t.Fatalf("create without manifest json: %v body=%s", err, rec.Body.String())
	}
	var rawCreated map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &rawCreated); err != nil || len(rawCreated["id"]) == 0 || rawCreated["id"][0] != '"' {
		t.Fatalf("created id must be a JSON string: %s", rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "wallpapers.json")); err != nil {
		t.Fatalf("manifest not initialized: %v", err)
	}

	// Delete response id is also encoded as a string.
	delRec := requestJSON(t, s, http.MethodDelete, "/admin/api/v1/wallpapers/"+jsonNumber(created.ID), nil, super)
	if delRec.Code != http.StatusOK {
		t.Fatalf("delete status = %d body = %s", delRec.Code, delRec.Body.String())
	}
	var delResp map[string]json.RawMessage
	if err := json.Unmarshal(delRec.Body.Bytes(), &delResp); err != nil || len(delResp["id"]) == 0 || delResp["id"][0] != '"' {
		t.Fatalf("delete id must be a JSON string: %s", delRec.Body.String())
	}

	// List hash is encoded as a string as well.
	listRec := getJSON(t, s, "/admin/api/v1/wallpapers", super)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list status = %d", listRec.Code)
	}
	var listRaw map[string]json.RawMessage
	if err := json.Unmarshal(listRec.Body.Bytes(), &listRaw); err != nil || len(listRaw["hash"]) == 0 || listRaw["hash"][0] != '"' {
		t.Fatalf("list hash must be a JSON string: %s", listRec.Body.String())
	}

	// Preview must reject symlinks escaping the wallpapers directory and
	// non-raster mime types.
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.png")
	if err := os.WriteFile(secret, pngBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "documents"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(dir, "documents", "88.png")); err != nil {
		t.Fatal(err)
	}
	manifest := M{
		"hash": 1, "count": 2,
		"wallpapers": []any{
			M{
				"id": 88, "type": "wallPaper", "slug": "escape", "access_hash": 1,
				"document": M{
					"id": 188, "access_hash": 2, "file_reference": M{"__bytes__": ""}, "date": 1,
					"mime_type": "image/png", "size": len(pngBytes), "dc_id": 2, "file": "documents/88.png",
				},
			},
			M{
				"id": 89, "type": "wallPaper", "slug": "svg", "access_hash": 3,
				"document": M{
					"id": 189, "access_hash": 4, "file_reference": M{"__bytes__": ""}, "date": 1,
					"mime_type": "image/svg+xml", "size": 1, "dc_id": 2, "file": "documents/89.svg",
				},
			},
		},
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "wallpapers.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	if rec := getJSON(t, s, "/admin/api/v1/wallpapers/88/file", super); rec.Code != http.StatusNotFound {
		t.Fatalf("symlink preview status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec := getJSON(t, s, "/admin/api/v1/wallpapers/89/file", super); rec.Code != http.StatusNotFound {
		t.Fatalf("svg preview status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func adminTestEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func adminTestEnvInt(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func TestDefaultWallPaperDeleteReferencesConflict(t *testing.T) {
	st, err := database.Open(database.Config{
		MySQLHost:     adminTestEnv("MYSQL_HOST", "127.0.0.1"),
		MySQLPort:     adminTestEnvInt("MYSQL_PORT", 3306),
		MySQLUser:     adminTestEnv("MYSQL_USER", "root"),
		MySQLPassword: os.Getenv("MYSQL_PASSWORD"),
		MySQLDatabase: adminTestEnv("MYSQL_TEST_DATABASE", adminTestEnv("MYSQL_DATABASE", "baigram_test")),
		RedisHost:     adminTestEnv("REDIS_HOST", "127.0.0.1"),
		RedisPort:     adminTestEnvInt("REDIS_PORT", 6380),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RedisDB:       adminTestEnvInt("REDIS_DB", 9),
	})
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	ctx := context.Background()

	dir := t.TempDir()
	writeWallPaperAdminFixture(t, dir) // contains wallpaper id 11
	s := newWallPaperAdminTestServer(t, dir, nil)
	s.cfg.Data = st
	s.data = st
	super := login(t, s, "admin", "secret-pass")

	owner := time.Now().UnixNano() & 0x3fffffffffff
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_saved_wallpapers WHERE owner_id=?`, owner)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM cloud_themes WHERE slug LIKE ?`, "admin-ref-test-%")
	})
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO user_saved_wallpapers (owner_id, ref_kind, wallpaper_id, access_hash, slug, settings, installed, sort_order)
		 VALUES (?, 'nofile', 11, 0, '', '{}', 0, 1)`, owner); err != nil {
		t.Fatalf("seed saved wallpaper: %v", err)
	}
	if rec := requestJSON(t, s, http.MethodDelete, "/admin/api/v1/wallpapers/11", nil, super); rec.Code != http.StatusConflict {
		t.Fatalf("delete referenced wallpaper status = %d body = %s, want 409", rec.Code, rec.Body.String())
	}
	_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_saved_wallpapers WHERE owner_id=?`, owner)

	// A cloud theme whose settings reference the wallpaper also blocks delete.
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO cloud_themes (id, creator_user_id, access_hash, slug, title, document_id, settings, created_at)
		 VALUES (?, ?, 1, ?, 'ref', 0, '{"id":11,"type":"wallPaperNoFile"}', 1)`,
		owner+1, owner, "admin-ref-test-"+strconv.FormatInt(owner, 10)); err != nil {
		t.Fatalf("seed cloud theme: %v", err)
	}
	if rec := requestJSON(t, s, http.MethodDelete, "/admin/api/v1/wallpapers/11", nil, super); rec.Code != http.StatusConflict {
		t.Fatalf("delete cloud-theme-referenced wallpaper status = %d body = %s, want 409", rec.Code, rec.Body.String())
	}
	_, _ = st.DB.ExecContext(ctx, `DELETE FROM cloud_themes WHERE slug LIKE ?`, "admin-ref-test-%")
	if rec := requestJSON(t, s, http.MethodDelete, "/admin/api/v1/wallpapers/11", nil, super); rec.Code != http.StatusOK {
		t.Fatalf("delete unreferenced wallpaper status = %d body = %s", rec.Code, rec.Body.String())
	}
}
