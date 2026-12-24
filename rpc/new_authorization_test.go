package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func decodeUpdateNewAuthorization(t *testing.T, upd *tg.UpdateNewAuthorization) *tg.UpdateNewAuthorization {
	t.Helper()
	var b bin.Buffer
	if err := upd.Encode(&b); err != nil {
		t.Fatalf("encode updateNewAuthorization: %v", err)
	}
	var out tg.UpdateNewAuthorization
	if err := out.Decode(&b); err != nil {
		t.Fatalf("decode updateNewAuthorization: %v", err)
	}
	return &out
}

func seedAuthorization(t *testing.T, st *database.Store, userID int64, keyHex, device string, ageHours int, unconfirmed bool) database.Authorization {
	t.Helper()
	ctx := context.Background()
	if _, err := st.UpsertAuthorization(ctx, database.Authorization{
		AuthKeyID: keyHex, UserID: userID, DeviceModel: device,
	}); err != nil {
		t.Fatalf("upsert authorization %s: %v", device, err)
	}
	if ageHours > 0 {
		if _, err := st.DB.ExecContext(ctx,
			`UPDATE authorizations SET created_at=NOW()-INTERVAL ? HOUR WHERE auth_key_id=?`,
			ageHours, keyHex); err != nil {
			t.Fatalf("age authorization: %v", err)
		}
	}
	if unconfirmed {
		if err := st.SetAuthorizationUnconfirmed(ctx, keyHex, true); err != nil {
			t.Fatalf("mark unconfirmed: %v", err)
		}
	}
	row, found, err := st.AuthorizationByKey(ctx, keyHex)
	if err != nil || !found {
		t.Fatalf("reload authorization: found=%v err=%v", found, err)
	}
	return row
}

func TestNewLoginRequestsConfirmation(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	user := newTestUser(t, st, "AuthN")
	ctx := context.Background()

	oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	newKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, user.ID, oldKey, "Old Phone", 25, false)
	newRow := seedAuthorization(t, st, user.ID, newKey, "New Phone", 0, false)

	var gotKeys []string
	var gotUpdate *tg.UpdateNewAuthorization
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		gotKeys = append([]string(nil), keys...)
		if upd, ok := obj.(*tg.Updates); ok && len(upd.Updates) == 1 {
			gotUpdate, _ = upd.Updates[0].(*tg.UpdateNewAuthorization)
		}
		return 1
	})

	d.registerNewAuthorization(ctx, st, user.ID, newKey)

	row, found, err := st.AuthorizationByKey(ctx, newKey)
	if err != nil || !found {
		t.Fatalf("reload new authorization: found=%v err=%v", found, err)
	}
	if !row.Unconfirmed {
		t.Fatal("new authorization not marked unconfirmed")
	}
	if len(gotKeys) != 1 || gotKeys[0] != oldKey {
		t.Fatalf("notified keys %v, want [%s]", gotKeys, oldKey)
	}
	if gotUpdate == nil {
		t.Fatal("no updateNewAuthorization pushed")
	}
	if !gotUpdate.Unconfirmed {
		t.Fatal("update should carry unconfirmed=true")
	}
	if gotUpdate.Hash != newRow.Hash {
		t.Fatalf("update hash %d, want %d", gotUpdate.Hash, newRow.Hash)
	}
	decoded := decodeUpdateNewAuthorization(t, gotUpdate)
	if !decoded.Unconfirmed || decoded.Date == 0 || decoded.Device == "" || decoded.Location == "" {
		t.Fatalf("decoded unconfirmed update %#v, want unconfirmed with details", decoded)
	}
}

func TestChangeAuthorizationSettingsConfirms(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	user := newTestUser(t, st, "AuthC")
	ctx := context.Background()

	oldSess := newAuthTestSession(t)
	oldSess.SetUserID(user.ID)
	oldKey := normalizeKeyHex(oldSess.AuthKey.AuthKeyIDHex())
	newKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, user.ID, oldKey, "Old Phone", 25, false)
	newRow := seedAuthorization(t, st, user.ID, newKey, "New Phone", 0, true)

	var gotKeys []string
	var gotUpdate *tg.UpdateNewAuthorization
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		if gotUpdate == nil {
			gotKeys = append([]string(nil), keys...)
			if upd, ok := obj.(*tg.Updates); ok && len(upd.Updates) == 1 {
				gotUpdate, _ = upd.Updates[0].(*tg.UpdateNewAuthorization)
			}
		}
		return 1
	})

	out, err := callRPCAsErr(t, d, oldSess, &tg.AccountChangeAuthorizationSettingsRequest{
		Hash: newRow.Hash, Confirmed: true,
	})
	if err != nil {
		t.Fatalf("changeAuthorizationSettings: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("result %T", out)
	}
	row, _, _ := st.AuthorizationByKey(ctx, newKey)
	if row.Unconfirmed {
		t.Fatal("authorization still unconfirmed after confirm")
	}
	if gotUpdate == nil || gotUpdate.Unconfirmed {
		t.Fatalf("broadcast update %#v, want unconfirmed=false", gotUpdate)
	}
	for _, key := range gotKeys {
		if key == newKey {
			t.Fatalf("confirm broadcast included new session key: %v", gotKeys)
		}
	}
	if len(gotKeys) != 1 || gotKeys[0] != oldKey {
		t.Fatalf("confirm broadcast keys %v, want [%s]", gotKeys, oldKey)
	}
	if gotUpdate.Flags.Has(0) || gotUpdate.Date != 0 || gotUpdate.Device != "" || gotUpdate.Location != "" {
		t.Fatalf("confirmed update carries unconfirmed-only fields: %#v", gotUpdate)
	}
	decoded := decodeUpdateNewAuthorization(t, gotUpdate)
	if decoded.Unconfirmed || decoded.Date != 0 || decoded.Device != "" || decoded.Location != "" {
		t.Fatalf("decoded confirmed update %#v, want hash only", decoded)
	}
	if decoded.Hash != newRow.Hash {
		t.Fatalf("decoded hash %d, want %d", decoded.Hash, newRow.Hash)
	}

	freshSess := newAuthTestSession(t)
	freshSess.SetUserID(user.ID)
	seedAuthorization(t, st, user.ID, normalizeKeyHex(freshSess.AuthKey.AuthKeyIDHex()), "Fresh", 0, false)
	freshTarget := seedAuthorization(t, st, user.ID, normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex()), "Fresh Target", 0, true)
	if _, err := callRPCAsErr(t, d, freshSess, &tg.AccountChangeAuthorizationSettingsRequest{
		Hash: freshTarget.Hash, Confirmed: true,
	}); err != nil {
		t.Fatalf("confirmed fresh session should be allowed to confirm: %v", err)
	}

	pendingSess := newAuthTestSession(t)
	pendingSess.SetUserID(user.ID)
	seedAuthorization(t, st, user.ID, normalizeKeyHex(pendingSess.AuthKey.AuthKeyIDHex()), "Pending", 0, true)
	otherRow := seedAuthorization(t, st, user.ID, normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex()), "Other", 0, true)

	_, err = callRPCAsErr(t, d, pendingSess, &tg.AccountChangeAuthorizationSettingsRequest{
		Hash: otherRow.Hash, Confirmed: true,
	})
	requireRPCError(t, err, "SESSION_TOO_FRESH")

	oldPending := newAuthTestSession(t)
	oldPending.SetUserID(user.ID)
	seedAuthorization(t, st, user.ID, normalizeKeyHex(oldPending.AuthKey.AuthKeyIDHex()), "Old Pending", 25, true)
	lateTarget := seedAuthorization(t, st, user.ID, normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex()), "Late Target", 0, true)
	if _, err := callRPCAsErr(t, d, oldPending, &tg.AccountChangeAuthorizationSettingsRequest{
		Hash: lateTarget.Hash, Confirmed: true,
	}); err != nil {
		t.Fatalf("session older than 24h should be allowed to confirm: %v", err)
	}
}

func TestFreshResetAuthorizationRules(t *testing.T) {
	setup := func(t *testing.T, newAgeHours int, newUnconfirmed bool, otherConfirmed *bool, otherAgeHours int) (*Dispatcher, *database.Store, *mtp.Session, *database.User, *database.Authorization) {
		t.Helper()
		st := openTestStore(t)
		d := newMediaDispatcher(t, st)
		d.SetAuthorizationLimits(0, 0, 0, 24*time.Hour)
		user := newTestUser(t, st, "AuthR")
		sess := newAuthTestSession(t)
		sess.SetUserID(user.ID)
		keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
		seedAuthorization(t, st, user.ID, keyHex, "New Phone", newAgeHours, newUnconfirmed)
		var other database.Authorization
		if otherConfirmed != nil {
			other = seedAuthorization(t, st, user.ID,
				normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex()), "Old Phone", otherAgeHours, !*otherConfirmed)
		}
		return d, st, sess, user, &other
	}
	confirmed := true
	unconfirmed := false

	t.Run("unconfirmed fresh device is forbidden even with a confirmed other device", func(t *testing.T) {
		d, _, sess, _, other := setup(t, 0, true, &confirmed, 25)
		_, err := callRPCAsErr(t, d, sess, &tg.AccountResetAuthorizationRequest{Hash: other.Hash})
		requireRPCError(t, err, "FRESH_RESET_AUTHORISATION_FORBIDDEN")
		d, _, sess, _, _ = setup(t, 0, true, &confirmed, 25)
		_, err = callRPCAsErr(t, d, sess, &tg.AuthResetAuthorizationsRequest{})
		requireRPCError(t, err, "FRESH_RESET_AUTHORISATION_FORBIDDEN")
	})

	t.Run("no confirmed other and fresh is forbidden", func(t *testing.T) {
		d, _, sess, _, other := setup(t, 0, true, &unconfirmed, 0)
		_, err := callRPCAsErr(t, d, sess, &tg.AuthResetAuthorizationsRequest{})
		requireRPCError(t, err, "FRESH_RESET_AUTHORISATION_FORBIDDEN")
		_, err = callRPCAsErr(t, d, sess, &tg.AccountResetAuthorizationRequest{Hash: other.Hash})
		requireRPCError(t, err, "FRESH_RESET_AUTHORISATION_FORBIDDEN")

		// Confirmed fresh device with no other confirmed device is still blocked.
		d, _, sess, _, other = setup(t, 0, false, &unconfirmed, 0)
		_, err = callRPCAsErr(t, d, sess, &tg.AccountResetAuthorizationRequest{Hash: other.Hash})
		requireRPCError(t, err, "FRESH_RESET_AUTHORISATION_FORBIDDEN")
	})

	t.Run("login older than window allows operation without confirmation", func(t *testing.T) {
		d, _, sess, _, other := setup(t, 25, true, &unconfirmed, 0)
		if _, err := callRPCAsErr(t, d, sess, &tg.AccountResetAuthorizationRequest{Hash: other.Hash}); err != nil {
			t.Fatalf("reset after window: %v", err)
		}
		d, _, sess, _, _ = setup(t, 25, true, &unconfirmed, 0)
		if _, err := callRPCAsErr(t, d, sess, &tg.AuthResetAuthorizationsRequest{}); err != nil {
			t.Fatalf("resetAll after window: %v", err)
		}
	})
}

func TestConfirmWindowFromConfig(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	user := newTestUser(t, st, "AuthW")
	ctx := context.Background()

	oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, user.ID, oldKey, "Old Phone", 30, true)
	newKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, user.ID, newKey, "New Phone", 0, false)

	pushed := 0
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		pushed++
		return 1
	})

	d.SetAuthorizationLimits(0, 0, 0, 48*time.Hour)
	d.registerNewAuthorization(ctx, st, user.ID, newKey)
	if row, _, _ := st.AuthorizationByKey(ctx, newKey); row.Unconfirmed {
		t.Fatal("unconfirmed 30h-old device must not count with a 48h window")
	}
	if pushed != 0 {
		t.Fatalf("pushed %d times with 48h window", pushed)
	}

	d.SetAuthorizationLimits(0, 0, 0, 0)
	d.registerNewAuthorization(ctx, st, user.ID, newKey)
	if row, _, _ := st.AuthorizationByKey(ctx, newKey); row.Unconfirmed {
		t.Fatal("confirmation flow must be off when the window is 0")
	}
	if pushed != 0 {
		t.Fatalf("pushed %d times with the flow disabled", pushed)
	}

	d.SetAuthorizationLimits(0, 0, 0, 24*time.Hour)
	d.registerNewAuthorization(ctx, st, user.ID, newKey)
	if row, _, _ := st.AuthorizationByKey(ctx, newKey); !row.Unconfirmed {
		t.Fatal("new device should be unconfirmed with a 24h window")
	}
	if pushed != 1 {
		t.Fatalf("pushed %d times, want 1", pushed)
	}

	// Confirmed device counts even when younger than the window.
	if err := st.SetAuthorizationUnconfirmed(ctx, newKey, false); err != nil {
		t.Fatalf("reset unconfirmed: %v", err)
	}
	if err := st.SetAuthorizationUnconfirmed(ctx, oldKey, false); err != nil {
		t.Fatalf("confirm old: %v", err)
	}
	pushed = 0
	d.SetAuthorizationLimits(0, 0, 0, 48*time.Hour)
	d.registerNewAuthorization(ctx, st, user.ID, newKey)
	if row, _, _ := st.AuthorizationByKey(ctx, newKey); !row.Unconfirmed {
		t.Fatal("confirmed other device must trigger prompt outside the window")
	}
	if pushed != 1 {
		t.Fatalf("pushed %d times for confirmed device, want 1", pushed)
	}
}

func TestPromptRecipientsConfirmedOrOld(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()
	d.SetAuthorizationLimits(0, 0, 0, 24*time.Hour)
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int { return len(keys) })

	t.Run("recent confirmed device receives prompt", func(t *testing.T) {
		user := newTestUser(t, st, "AuthPC")
		otherKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
		seedAuthorization(t, st, user.ID, otherKey, "Recent Confirmed", 0, false)
		newKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
		seedAuthorization(t, st, user.ID, newKey, "New Phone", 0, false)
		d.registerNewAuthorization(ctx, st, user.ID, newKey)
		if row, _, _ := st.AuthorizationByKey(ctx, newKey); !row.Unconfirmed {
			t.Fatal("new device not marked unconfirmed")
		}
	})

	t.Run("recent unconfirmed device ignored", func(t *testing.T) {
		user := newTestUser(t, st, "AuthPU")
		otherKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
		seedAuthorization(t, st, user.ID, otherKey, "Recent Pending", 0, true)
		newKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
		seedAuthorization(t, st, user.ID, newKey, "New Phone", 0, false)
		pushed := 0
		d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
			pushed++
			return len(keys)
		})
		defer d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int { return len(keys) })
		d.registerNewAuthorization(ctx, st, user.ID, newKey)
		if row, _, _ := st.AuthorizationByKey(ctx, newKey); row.Unconfirmed {
			t.Fatal("recent unconfirmed device must not trigger prompt")
		}
		if pushed != 0 {
			t.Fatalf("pushed %d times, want 0", pushed)
		}
	})
}
