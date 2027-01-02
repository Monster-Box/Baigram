package rpc

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"

	"github.com/gotd/td/tg"
)

func cleanupVenueBot(t *testing.T, st *database.Store) {
	t.Helper()
	ctx := context.Background()
	_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE id=?`, venueBotAvatarPhotoID)
	_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=? OR phone=?`, venueSearchBotID, venueSearchBotPhone)
}

func TestSeedVenueBotAccount(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	cleanupVenueBot(t, st)
	t.Cleanup(func() { cleanupVenueBot(t, st) })

	ms, err := media.New(media.Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("media: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetMedia(ms)

	avatar := filepath.Join("..", "view", "foursquare.jpg")
	if err := d.SeedVenueBotAccount(ctx, avatar); err != nil {
		t.Fatalf("seed venue bot: %v", err)
	}
	u, err := st.GetUserByID(ctx, venueSearchBotID)
	if err != nil {
		t.Fatalf("get venue bot: %v", err)
	}
	if u.Username != venueSearchBotUsername || u.FirstName != venueSearchBotFirstName ||
		u.AccessHash != venueSearchBotAccessHash || u.Bio != venueSearchBotBio {
		t.Fatalf("venue bot fields: %#v", u)
	}
	if u.ProfilePhotoID != venueBotAvatarPhotoID || len(u.ProfilePhotoThumb) == 0 {
		t.Fatalf("venue bot avatar not set: %#v", u)
	}
	p, err := st.GetLivePhoto(ctx, venueBotAvatarPhotoID)
	if err != nil {
		t.Fatalf("venue bot photo: %v", err)
	}
	if p.OwnerID != venueSearchBotID || p.FileID == 0 || p.AccessHash == 0 {
		t.Fatalf("venue bot photo fields: %#v", p)
	}
	for _, sizeType := range []string{"s", "a", "c"} {
		if _, ok := ms.ReadPhoto(venueBotAvatarPhotoID, sizeType, 0, 1); !ok {
			t.Fatalf("missing avatar blob %s", sizeType)
		}
	}

	// 幂等重跑保留同一张头像
	if err := d.SeedVenueBotAccount(ctx, avatar); err != nil {
		t.Fatalf("reseed venue bot: %v", err)
	}
	p2, err := st.GetLivePhoto(ctx, venueBotAvatarPhotoID)
	if err != nil || p2.AccessHash != p.AccessHash {
		t.Fatalf("reseed changed photo: %v %#v", err, p2)
	}

	// 线上 user 带 bot / bot_inline_geo / bot_info_version
	tl := userTLVisible(u, false, true, nil)
	if !tl.Bot || !tl.BotInlineGeo {
		t.Fatalf("wire bot flags: bot=%v inlineGeo=%v", tl.Bot, tl.BotInlineGeo)
	}
	if v, ok := tl.GetBotInfoVersion(); !ok || v < 0 {
		t.Fatalf("bot_info_version=%d ok=%v", v, ok)
	}
}

func TestVenueBotFullUserProfile(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	cleanupVenueBot(t, st)
	t.Cleanup(func() { cleanupVenueBot(t, st) })
	t.Cleanup(func() { SetBotPrivacyPolicyURL("") })
	SetBotPrivacyPolicyURL("https://example.com/privacy")

	alice := newTestUser(t, st, "BotView")
	ms, err := media.New(media.Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("media: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetMedia(ms)
	if err := d.SeedVenueBotAccount(ctx, filepath.Join("..", "view", "foursquare.jpg")); err != nil {
		t.Fatalf("seed venue bot: %v", err)
	}

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash},
	})
	if err != nil {
		t.Fatalf("getFullUser: %v", err)
	}
	res, ok := out.(*tg.UsersUserFull)
	if !ok {
		t.Fatalf("response %T", out)
	}
	full := res.FullUser
	if about, ok := full.GetAbout(); !ok || about != venueSearchBotBio {
		t.Fatalf("about=%q ok=%v", about, ok)
	}
	info, ok := full.GetBotInfo()
	if !ok {
		t.Fatal("bot_info missing")
	}
	if desc, ok := info.GetDescription(); !ok || desc != venueSearchBotBio {
		t.Fatalf("bot description=%q ok=%v", desc, ok)
	}
	if policy, ok := info.GetPrivacyPolicyURL(); !ok || policy != "https://example.com/privacy" {
		t.Fatalf("privacy policy=%q ok=%v", policy, ok)
	}
	if photo, ok := info.GetDescriptionPhoto(); ok || photo != nil {
		t.Fatal("bot description photo must not be set (avatar only)")
	}
	// 机器人不可通话：不设置 phone_calls_available / video_calls_available（TDesktop 据此隐藏呼叫按钮）
	if full.GetPhoneCallsAvailable() || full.GetVideoCallsAvailable() || full.GetPhoneCallsPrivate() {
		t.Fatalf("call flags must stay unset: available=%v video=%v private=%v",
			full.GetPhoneCallsAvailable(), full.GetVideoCallsAvailable(), full.GetPhoneCallsPrivate())
	}
	wire := res.Users[0].(*tg.User)
	if !wire.Bot || !wire.BotInlineGeo || wire.Username != venueSearchBotUsername {
		t.Fatalf("wire user: bot=%v inlineGeo=%v username=%q", wire.Bot, wire.BotInlineGeo, wire.Username)
	}
}

func TestPhoneCallToVenueBotRejected(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()
	if _, err := env.st.DB.ExecContext(ctx,
		`INSERT INTO users (id, phone, username, access_hash, first_name, bio) VALUES (?,?,?,?,?,?)
		 ON DUPLICATE KEY UPDATE access_hash=VALUES(access_hash)`,
		venueSearchBotID, venueSearchBotPhone, venueSearchBotUsername, venueSearchBotAccessHash,
		venueSearchBotFirstName, venueSearchBotBio); err != nil {
		t.Fatalf("seed venue bot user: %v", err)
	}
	t.Cleanup(func() {
		_, _ = env.st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, venueSearchBotID)
	})
	_, gaHash := phoneTestGA(21)
	_, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash},
		RandomID: 77,
		GAHash:   gaHash,
		Protocol: phoneTestProtocol(),
	})
	requirePhoneRPCError(t, err, 403, "USER_PRIVACY_RESTRICTED")
}

func TestSeedVenueBotRefusesToOverwriteRealUser(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	cleanupVenueBot(t, st)
	t.Cleanup(func() { cleanupVenueBot(t, st) })
	// 模拟旧库里 id=7891 已被真实用户占用。
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO users (id, phone, username, access_hash, first_name, bio) VALUES (?,?,?,?,?,?)`,
		venueSearchBotID, "19900001234", "realuser7891", 123456789, "Real", "hi"); err != nil {
		t.Fatalf("seed real user: %v", err)
	}
	ms, err := media.New(media.Config{MediaDir: t.TempDir(), UploadDir: t.TempDir(), Driver: "local"})
	if err != nil {
		t.Fatalf("media: %v", err)
	}
	t.Cleanup(func() { _ = ms.Close() })
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetMedia(ms)
	if err := d.SeedVenueBotAccount(ctx, filepath.Join("..", "view", "foursquare.jpg")); err == nil {
		t.Fatal("seed must refuse to overwrite a real user at the bot id")
	}
	u, err := st.GetUserByID(ctx, venueSearchBotID)
	if err != nil {
		t.Fatalf("reload real user: %v", err)
	}
	if u.Username != "realuser7891" || u.Phone != "19900001234" || u.FirstName != "Real" {
		t.Fatalf("real user was modified: %#v", u)
	}
	if u.ProfilePhotoID == venueBotAvatarPhotoID {
		t.Fatal("real user avatar was overwritten")
	}
}

func TestBotPrivacyPolicyRejectsNonHTTP(t *testing.T) {
	t.Cleanup(func() { SetBotPrivacyPolicyURL("") })
	SetBotPrivacyPolicyURL("javascript:alert(1)")
	if got := botPrivacyPolicy(); got != "" {
		t.Fatalf("javascript scheme must be rejected, got %q", got)
	}
	SetBotPrivacyPolicyURL("  https://example.com/privacy ")
	if got := botPrivacyPolicy(); got != "https://example.com/privacy" {
		t.Fatalf("https policy = %q", got)
	}
	SetBotPrivacyPolicyURL("ftp://example.com/p")
	if got := botPrivacyPolicy(); got != "" {
		t.Fatalf("ftp scheme must be rejected, got %q", got)
	}
}

func TestReservedVenueBotUsername(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "Squat")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), `UPDATE users SET username='' WHERE id=?`, alice.ID)
	})
	if reservedUsername("FOURSQUARE") != true || reservedUsername("foursquare") != true || reservedUsername("other") {
		t.Fatal("reservedUsername mismatch")
	}
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.AccountUpdateUsernameRequest{Username: "Foursquare"})
	if err == nil {
		t.Fatal("taking reserved username must fail")
	}
	requireRPCError(t, err, "USERNAME_OCCUPIED")
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.AccountCheckUsernameRequest{Username: "foursquare"})
	if err != nil {
		t.Fatalf("checkUsername: %v", err)
	}
	if _, ok := out.(*tg.BoolFalse); !ok {
		t.Fatalf("checkUsername reserved = %T, want BoolFalse", out)
	}
}

func TestGeoRateLimiterCountsCostPerMedia(t *testing.T) {
	var l geoRateLimiter
	now := time.Now()
	// 一次消耗 10 个配额；剩余额度不足 10 时整批拒绝且不扣减。
	if ok, _ := l.takeN("geowrite", 42, 12, 10, now); !ok {
		t.Fatal("first takeN(10) should succeed")
	}
	if ok, retry := l.takeN("geowrite", 42, 12, 10, now); ok || retry <= 0 {
		t.Fatalf("second takeN(10) should fail with retry, ok=%v retry=%d", ok, retry)
	}
	if ok, _ := l.takeN("geowrite", 42, 12, 2, now); !ok {
		t.Fatal("takeN(2) should fit remaining quota")
	}
	if ok, _ := l.takeN("geowrite", 42, 12, 1, now); ok {
		t.Fatal("quota should be exhausted")
	}
}
