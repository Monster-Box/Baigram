package database

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestOrphanMediaCleanup(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	docOrphan := owner
	docUsed := owner + 1
	docCustomWallPaper := owner + 4
	docCloudTheme := owner + 5
	photoOrphan := owner + 2
	photoUsed := owner + 3
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM custom_wallpapers WHERE document_id=?`, docCustomWallPaper)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM cloud_themes WHERE document_id=?`, docCloudTheme)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE id IN (?,?,?,?)`, docOrphan, docUsed, docCustomWallPaper, docCloudTheme)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE id IN (?,?)`, photoOrphan, photoUsed)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=?`, owner)
	})

	if err := st.CreateDocument(ctx, &Document{
		ID: docOrphan, OwnerID: owner, AccessHash: 1, FileReference: []byte("r1"),
		Date: int(time.Now().Unix()), DCID: 2, MimeType: "application/octet-stream", Size: 4,
	}); err != nil {
		t.Fatalf("create orphan document: %v", err)
	}
	if err := st.CreateDocument(ctx, &Document{
		ID: docUsed, OwnerID: owner, AccessHash: 2, FileReference: []byte("r2"),
		Date: int(time.Now().Unix()), DCID: 2, MimeType: "application/octet-stream", Size: 4,
	}); err != nil {
		t.Fatalf("create used document: %v", err)
	}
	if err := st.CreateMessagePhoto(ctx, &Photo{
		ID: photoOrphan, OwnerID: owner, AccessHash: 3, FileReference: []byte("r3"),
		Date: int(time.Now().Unix()), DCID: 2, Size: 4, Sizes: []byte(`[]`),
	}); err != nil {
		t.Fatalf("create orphan photo: %v", err)
	}
	if err := st.CreateMessagePhoto(ctx, &Photo{
		ID: photoUsed, OwnerID: owner, AccessHash: 4, FileReference: []byte("r4"),
		Date: int(time.Now().Unix()), DCID: 2, Size: 4, Sizes: []byte(`[]`),
	}); err != nil {
		t.Fatalf("create used photo: %v", err)
	}
	if _, _, err := st.SendMessageEx(ctx, SendMessageRequest{
		FromID: owner, ToID: owner, Date: int(time.Now().Unix()),
		MediaKind: MediaKindDocument, MediaID: docUsed,
	}); err != nil {
		t.Fatalf("send document message: %v", err)
	}
	if err := st.CreateDocument(ctx, &Document{
		ID: docCustomWallPaper, OwnerID: owner, AccessHash: 5, FileReference: []byte("r5"),
		Date: int(time.Now().Unix()), DCID: 2, MimeType: "image/jpeg", Size: 4,
	}); err != nil {
		t.Fatalf("create custom wallpaper document: %v", err)
	}
	if err := st.CreateCustomWallPaper(ctx, CustomWallPaper{
		ID: owner + 100, CreatorUserID: owner, AccessHash: 6, Slug: fmt.Sprintf("orphan-test-%d", owner),
		DocumentID: docCustomWallPaper, ForChat: true, SettingsJSON: "{}", CreatedAt: int(time.Now().Unix()),
	}); err != nil {
		t.Fatalf("create custom wallpaper: %v", err)
	}
	if err := st.CreateDocument(ctx, &Document{
		ID: docCloudTheme, OwnerID: owner, AccessHash: 7, FileReference: []byte("r7"),
		Date: int(time.Now().Unix()), DCID: 2, MimeType: "application/x-tgtheme-android", Size: 4,
	}); err != nil {
		t.Fatalf("create cloud theme document: %v", err)
	}
	if err := st.CreateCloudTheme(ctx, CloudTheme{
		ID: owner + 101, CreatorUserID: owner, AccessHash: 8, Slug: fmt.Sprintf("orphan-theme-%d", owner),
		Title: "Orphan Theme", DocumentID: docCloudTheme, SettingsJSON: "[]", CreatedAt: int(time.Now().Unix()),
	}); err != nil {
		t.Fatalf("create cloud theme: %v", err)
	}
	if _, _, err := st.SendMessageEx(ctx, SendMessageRequest{
		FromID: owner, ToID: owner, Date: int(time.Now().Unix()),
		MediaKind: MediaKindPhoto, MediaID: photoUsed,
	}); err != nil {
		t.Fatalf("send photo message: %v", err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE documents SET created_at=? WHERE id IN (?,?,?,?)`, old, docOrphan, docUsed, docCustomWallPaper, docCloudTheme); err != nil {
		t.Fatalf("age documents: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE photos SET created_at=? WHERE id IN (?,?)`, old, photoOrphan, photoUsed); err != nil {
		t.Fatalf("age photos: %v", err)
	}

	docs, err := st.DeleteOrphanDocuments(ctx, time.Now().Add(-24*time.Hour), 100)
	if err != nil {
		t.Fatalf("orphan documents: %v", err)
	}
	found := false
	for _, doc := range docs {
		if doc.ID == docUsed {
			t.Fatal("referenced document must not be deleted")
		}
		if doc.ID == docCustomWallPaper {
			t.Fatal("custom wallpaper document must not be deleted")
		}
		if doc.ID == docCloudTheme {
			t.Fatal("cloud theme document must not be deleted")
		}
		if doc.ID == docOrphan {
			found = true
		}
	}
	if !found {
		t.Fatal("orphan document not collected")
	}
	if _, err := st.GetDocument(ctx, docOrphan); err == nil {
		t.Fatal("orphan document still live")
	}
	if _, err := st.GetDocument(ctx, docUsed); err != nil {
		t.Fatalf("referenced document disappeared: %v", err)
	}
	if _, err := st.GetDocument(ctx, docCustomWallPaper); err != nil {
		t.Fatalf("custom wallpaper document disappeared: %v", err)
	}
	if _, err := st.GetDocument(ctx, docCloudTheme); err != nil {
		t.Fatalf("cloud theme document disappeared: %v", err)
	}

	photos, err := st.DeleteOrphanPhotos(ctx, time.Now().Add(-24*time.Hour), 100)
	if err != nil {
		t.Fatalf("orphan photos: %v", err)
	}
	found = false
	for _, photo := range photos {
		if photo.ID == photoUsed {
			t.Fatal("referenced photo must not be deleted")
		}
		if photo.ID == photoOrphan {
			found = true
		}
	}
	if !found {
		t.Fatal("orphan photo not collected")
	}
	if _, err := st.GetLivePhoto(ctx, photoUsed); err != nil {
		t.Fatalf("referenced photo disappeared: %v", err)
	}
}

func TestDeleteOrphanContactCards(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	orphan := owner
	used := owner + 1
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_cards WHERE id IN (?,?)`, orphan, used)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=?`, owner)
	})

	for _, id := range []int64{orphan, used} {
		if err := st.CreateContactCard(ctx, &ContactCard{
			ID: id, OwnerID: owner, Phone: "+15550000001", FirstName: "Card",
		}); err != nil {
			t.Fatalf("create card %d: %v", id, err)
		}
	}
	if _, _, err := st.SendMessageEx(ctx, SendMessageRequest{
		FromID: owner, ToID: owner, Date: int(time.Now().Unix()),
		MediaKind: MediaKindContact, MediaID: used,
	}); err != nil {
		t.Fatalf("send contact message: %v", err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE contact_cards SET created_at=? WHERE id IN (?,?)`, old, orphan, used); err != nil {
		t.Fatalf("age cards: %v", err)
	}

	n, err := st.DeleteOrphanContactCards(ctx, time.Now().Add(-24*time.Hour), 10)
	if err != nil {
		t.Fatalf("orphan contact cards: %v", err)
	}
	if n < 1 {
		t.Fatalf("deleted %d cards, want at least 1", n)
	}
	if _, err := st.GetContactCard(ctx, orphan); err == nil {
		t.Fatal("orphan contact card still present")
	}
	if _, err := st.GetContactCard(ctx, used); err != nil {
		t.Fatalf("referenced contact card disappeared: %v", err)
	}
}

func TestDeleteOrphanGeoPoints(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	orphan := owner
	used := owner + 1
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM geo_points WHERE id IN (?,?)`, orphan, used)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=?`, owner)
	})

	for _, id := range []int64{orphan, used} {
		if err := st.CreateGeoPoint(ctx, &GeoPoint{
			ID: id, OwnerID: owner, AccessHash: id ^ 0x55, Lat: 12.5, Lng: 34.5, AccuracyRadius: 10,
		}); err != nil {
			t.Fatalf("create geo %d: %v", id, err)
		}
	}
	if _, _, err := st.SendMessageEx(ctx, SendMessageRequest{
		FromID: owner, ToID: owner, Date: int(time.Now().Unix()),
		MediaKind: MediaKindGeo, MediaID: used,
	}); err != nil {
		t.Fatalf("send geo message: %v", err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE geo_points SET created_at=? WHERE id IN (?,?)`, old, orphan, used); err != nil {
		t.Fatalf("age geo points: %v", err)
	}

	n, err := st.DeleteOrphanGeoPoints(ctx, time.Now().Add(-24*time.Hour), 10)
	if err != nil {
		t.Fatalf("orphan geo points: %v", err)
	}
	if n < 1 {
		t.Fatalf("deleted %d geo points, want at least 1", n)
	}
	if _, err := st.GetGeoPoint(ctx, orphan); err == nil {
		t.Fatal("orphan geo point still present")
	}
	if _, err := st.GetGeoPoint(ctx, used); err != nil {
		t.Fatalf("referenced geo point disappeared: %v", err)
	}
}

func TestDeleteOrphanVenues(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	orphan := owner
	used := owner + 1
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM venues WHERE id IN (?,?)`, orphan, used)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=?`, owner)
	})

	for _, id := range []int64{orphan, used} {
		if err := st.CreateVenue(ctx, &Venue{
			ID: id, OwnerID: owner, AccessHash: id ^ 0x33, Lat: 12.5, Lng: 34.5,
			Title: "Cafe", Address: "1 Main St", Provider: "osm", VenueID: "osm-node-1", VenueType: "food/default",
		}); err != nil {
			t.Fatalf("create venue %d: %v", id, err)
		}
	}
	if _, _, err := st.SendMessageEx(ctx, SendMessageRequest{
		FromID: owner, ToID: owner, Date: int(time.Now().Unix()),
		MediaKind: MediaKindVenue, MediaID: used,
	}); err != nil {
		t.Fatalf("send venue message: %v", err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE venues SET created_at=? WHERE id IN (?,?)`, old, orphan, used); err != nil {
		t.Fatalf("age venues: %v", err)
	}

	n, err := st.DeleteOrphanVenues(ctx, time.Now().Add(-24*time.Hour), 10)
	if err != nil {
		t.Fatalf("orphan venues: %v", err)
	}
	if n < 1 {
		t.Fatalf("deleted %d venues, want at least 1", n)
	}
	if _, err := st.GetVenue(ctx, orphan); err == nil {
		t.Fatal("orphan venue still present")
	}
	if _, err := st.GetVenue(ctx, used); err != nil {
		t.Fatalf("referenced venue disappeared: %v", err)
	}
}
func TestDeleteOrphanDiceMedia(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	orphan, used := owner, owner+1
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, "DELETE FROM messages WHERE from_id=?", owner)
		_, _ = st.DB.ExecContext(ctx, "DELETE FROM dice_media WHERE id IN (?,?)", orphan, used)
	})
	for _, id := range []int64{orphan, used} {
		if err := st.CreateDiceMedia(ctx, id, []byte{1}); err != nil {
			t.Fatalf("create dice %d: %v", id, err)
		}
	}
	if _, _, err := st.SendMessageEx(ctx, SendMessageRequest{FromID: owner, ToID: owner, Date: int(time.Now().Unix()), MediaKind: MediaKindDice, MediaID: used}); err != nil {
		t.Fatalf("send dice message: %v", err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if _, err := st.DB.ExecContext(ctx, "UPDATE dice_media SET created_at=? WHERE id IN (?,?)", old, orphan, used); err != nil {
		t.Fatalf("age dice: %v", err)
	}
	if _, err := st.DeleteOrphanDiceMedia(ctx, time.Now().Add(-24*time.Hour), 100); err != nil {
		t.Fatalf("delete orphan dice: %v", err)
	}
	if _, err := st.GetDiceMedia(ctx, orphan); err == nil {
		t.Fatal("orphan dice still present")
	}
	if _, err := st.GetDiceMedia(ctx, used); err != nil {
		t.Fatalf("referenced dice disappeared: %v", err)
	}
}
func TestDeleteUnreferencedDiceMedia(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	orphan, used := owner, owner+1
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, "DELETE FROM messages WHERE from_id=?", owner)
		_, _ = st.DB.ExecContext(ctx, "DELETE FROM dice_media WHERE id IN (?,?)", orphan, used)
	})
	for _, id := range []int64{orphan, used} {
		if err := st.CreateDiceMedia(ctx, id, []byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := st.SendMessageEx(ctx, SendMessageRequest{FromID: owner, ToID: owner, Date: int(time.Now().Unix()), MediaKind: MediaKindDice, MediaID: used}); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteUnreferencedDiceMedia(ctx, used); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetDiceMedia(ctx, used); err != nil {
		t.Fatalf("referenced dice disappeared: %v", err)
	}
	if err := st.DeleteUnreferencedDiceMedia(ctx, orphan); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetDiceMedia(ctx, orphan); err == nil {
		t.Fatal("unreferenced dice still present")
	}
}
