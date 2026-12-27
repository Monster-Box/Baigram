package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/gotd/td/tg"
)

func TestWebPreviewCacheDatabaseRoundTrip(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	normalized := "https://example.com/db-roundtrip?a=1"
	hash := previewDBHash(normalized)
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM web_preview_cache WHERE url_hash=?`, hash)
	})
	now := time.Now().Unix()
	want := database.WebPreview{
		URL:         normalized,
		Title:       "DB Title",
		Description: "DB Description",
		SiteName:    "Example",
		DisplayURL:  "example.com",
		Type:        "article",
		Author:      "Alice",
		ContentHash: 4242,
		State:       webPreviewStateDone,
		RefreshedAt: now,
		ExpiresAt:   now + int64(webPageRefreshTTL/time.Second),
	}
	if err := st.PutWebPreview(ctx, hash, want); err != nil {
		t.Fatalf("PutWebPreview: %v", err)
	}
	got, err := st.GetWebPreview(ctx, hash)
	if err != nil || got == nil {
		t.Fatalf("GetWebPreview: got=%+v err=%v", got, err)
	}
	if got.Title != want.Title || got.State != want.State || got.ContentHash != want.ContentHash ||
		got.DisplayURL != want.DisplayURL || got.Type != want.Type || got.Author != want.Author ||
		got.RefreshedAt != now {
		t.Fatalf("DB round-trip mismatch: got=%+v want=%+v", got, want)
	}

	// L3 lookup via the resolver must project a done card without fetching.
	r := newTestWebPreviewResolver(t, false, 0)
	card, found := r.lookup(ctx, previewBackend{store: st}, normalized)
	if !found || card.State != webPreviewStateDone || card.Title != "DB Title" {
		t.Fatalf("resolver L3 lookup = %+v, %v", card, found)
	}
	p, ok := card.webPage().(*tg.WebPage)
	if !ok || p.Hash != 4242 || p.DisplayURL != "example.com" || p.SiteName != "Example" || p.Author != "Alice" {
		t.Fatalf("projected webpage = %#v", card.webPage())
	}
}

func TestWebPreviewPhotoAuthorization(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	userA := newTestUser(t, st, "PreviewA")
	userB := newTestUser(t, st, "PreviewB")
	d := NewDispatcher(nil)

	previewPhotoID, err := randomPhotoID()
	if err != nil {
		t.Fatalf("randomPhotoID: %v", err)
	}
	previewPhoto := &database.Photo{
		ID: previewPhotoID, OwnerID: OfficialUserID, AccessHash: 12,
		FileReference: []byte{1, 2, 3, 4}, Date: int(time.Now().Unix()), DCID: 2,
		Width: 8, Height: 6, Size: 16, Sizes: []byte("[]"),
	}
	if err := st.CreateWebPreviewPhoto(ctx, previewPhoto); err != nil {
		t.Fatalf("CreateWebPreviewPhoto: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM web_preview_photos WHERE photo_id=?`, previewPhotoID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE id=?`, previewPhotoID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM files WHERE owner_id=? AND client_id=?`, OfficialUserID, previewPhotoID)
	})
	// A stored link preview is attached to messages for every recipient, so any
	// authenticated user may view the minted preview photo.
	for _, viewer := range []int64{userA.ID, userB.ID} {
		ok, err := d.canViewPhoto(ctx, st, viewer, previewPhoto)
		if err != nil || !ok {
			t.Fatalf("preview photo should be viewable by user %d: ok=%v err=%v", viewer, ok, err)
		}
	}

	// A regular private photo owned by A must remain denied to B.
	privateID, err := randomPhotoID()
	if err != nil {
		t.Fatalf("randomPhotoID: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO photos(id,owner_id,file_id,access_hash,file_reference,date,dc_id,width,height,size,sizes,thumb) VALUES(?,?,0,?,?,?,2,8,6,16,'[]',NULL)`,
		privateID, userA.ID, 99, []byte{1, 2, 3, 4}, time.Now().Unix()); err != nil {
		t.Fatalf("insert private photo: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE id=?`, privateID)
	})
	private := &database.Photo{ID: privateID, OwnerID: userA.ID, FileID: 0}
	if ok, err := d.canViewPhoto(ctx, st, userA.ID, private); err != nil || !ok {
		t.Fatalf("owner should view own photo: ok=%v err=%v", ok, err)
	}
	if ok, err := d.canViewPhoto(ctx, st, userB.ID, private); err != nil {
		t.Fatalf("canViewPhoto cross-user error: %v", err)
	} else if ok {
		t.Fatal("user B must not view user A's private photo")
	}
	isPreview, err := st.IsWebPreviewPhoto(ctx, privateID)
	if err != nil || isPreview {
		t.Fatalf("private photo misclassified as preview: %v %v", isPreview, err)
	}
}
