package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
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

func TestResetAuthorizationsBlockedUnconfirmed(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	user := newTestUser(t, st, "AuthR")
	ctx := context.Background()

	sess := newAuthTestSession(t)
	sess.SetUserID(user.ID)
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, user.ID, keyHex, "New Phone", 0, true)
	other := seedAuthorization(t, st, user.ID, normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex()), "Old Phone", 25, false)

	_, err := callRPCAsErr(t, d, sess, &tg.AuthResetAuthorizationsRequest{})
	requireRPCError(t, err, "FRESH_RESET_AUTHORISATION_FORBIDDEN")

	_, err = callRPCAsErr(t, d, sess, &tg.AccountResetAuthorizationRequest{Hash: other.Hash})
	requireRPCError(t, err, "FRESH_RESET_AUTHORISATION_FORBIDDEN")

	if err := st.SetAuthorizationUnconfirmed(ctx, keyHex, false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if _, err := callRPCAsErr(t, d, sess, &tg.AccountResetAuthorizationRequest{Hash: other.Hash}); err != nil {
		t.Fatalf("reset after confirm: %v", err)
	}
}

func TestConfirmWindowFromConfig(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	user := newTestUser(t, st, "AuthW")
	ctx := context.Background()

	oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, user.ID, oldKey, "Old Phone", 30, false)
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
		t.Fatal("30h-old device must not count with a 48h window")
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
}
