package rpc

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

func TestSeedOfficialAccount(t *testing.T) {
	st, err := database.Open(database.Config{
		MySQLHost: "127.0.0.1", MySQLPort: 3306, MySQLUser: "root",
		MySQLDatabase: "baigram_test", RedisHost: "127.0.0.1", RedisPort: 6380, RedisDB: 9,
	})
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	ctx := context.Background()
	cleanup := func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE id=?`, officialAvatarPhotoID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=? OR phone=? OR phone='777000'`, OfficialUserID, officialPhone)
	}
	t.Cleanup(cleanup)
	cleanup()

	ms, err := media.New(media.Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("media: %v", err)
	}
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetMedia(ms)

	avatar := filepath.Join("..", "view", "baigram.png")
	if err := d.SeedOfficialAccount(ctx, avatar); err != nil {
		t.Fatalf("seed official: %v", err)
	}
	u, err := st.GetUserByID(ctx, OfficialUserID)
	if err != nil {
		t.Fatalf("get official user: %v", err)
	}
	if u.Phone != officialPhone || u.FirstName != officialFirstName {
		t.Fatalf("official user fields: %#v", u)
	}
	if u.ProfilePhotoID != officialAvatarPhotoID || len(u.ProfilePhotoThumb) == 0 {
		t.Fatalf("official avatar not set: %#v", u)
	}
	p, err := st.GetLivePhoto(ctx, officialAvatarPhotoID)
	if err != nil {
		t.Fatalf("official photo: %v", err)
	}
	if p.OwnerID != OfficialUserID || p.FileID == 0 || p.AccessHash == 0 {
		t.Fatalf("official photo fields: %#v", p)
	}
	for _, sizeType := range []string{"s", "a", "c"} {
		if _, ok := ms.ReadPhoto(officialAvatarPhotoID, sizeType, 0, 1); !ok {
			t.Fatalf("missing avatar blob %s", sizeType)
		}
	}

	// idempotent rerun must keep same photo
	if err := d.SeedOfficialAccount(ctx, avatar); err != nil {
		t.Fatalf("reseed official: %v", err)
	}
	p2, err := st.GetLivePhoto(ctx, officialAvatarPhotoID)
	if err != nil || p2.AccessHash != p.AccessHash {
		t.Fatalf("reseed changed photo: %v %#v", err, p2)
	}

	// badge flags on the wire user
	tl := userTLVisible(u, false, true, nil)
	if !tl.Verified || !tl.Support || tl.Phone != officialPhone {
		t.Fatalf("official wire flags/phone wrong: verified=%v support=%v phone=%q", tl.Verified, tl.Support, tl.Phone)
	}
}
