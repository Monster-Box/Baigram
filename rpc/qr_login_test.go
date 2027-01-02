package rpc

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func newQRTestDispatcher(t *testing.T, st *database.Store) *Dispatcher {
	t.Helper()
	d := newMediaDispatcher(t, st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	return d
}

func TestQRLoginFlow(t *testing.T) {
	if !isPreLogin(layerx.SymAuthExportLoginToken) || !isPreLogin(layerx.SymAuthImportLoginToken) {
		t.Fatal("exportLoginToken and importLoginToken must be pre-login methods")
	}
	st := openTestStore(t)
	d := newQRTestDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "QRA")
	oldSess := newAuthTestSession(t)
	oldKey := normalizeKeyHex(oldSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)

	requester := newAuthTestSession(t)
	requester.ID = 7001
	requester.SetDeviceInfo(mtp.DeviceInfo{
		APID: 2040, DeviceModel: "X99-BD3", SystemVersion: "Windows 11 x64", AppVersion: "7.4.3 x64",
	})
	requester.SetLastIP("8.8.8.8")
	targetKey := normalizeKeyHex(requester.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() {
		_ = st.Redis.Del(ctx, "auth:export_login_token:"+targetKey).Err()
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM message_auth_key_hidden WHERE auth_key_id=?`, targetKey)
	})

	exported, err := callRPCAsErr(t, d, requester, &tg.AuthExportLoginTokenRequest{
		APIID: 2040, APIHash: "test",
	})
	if err != nil {
		t.Fatalf("exportLoginToken: %v", err)
	}
	tok, ok := exported.(*tg.AuthLoginToken)
	if !ok {
		t.Fatalf("exportLoginToken returned %T", exported)
	}
	if len(tok.Token) != loginTokenBytes {
		t.Fatalf("token len = %d, want %d", len(tok.Token), loginTokenBytes)
	}
	if tok.Expires < int(time.Now().Add(25*time.Second).Unix()) {
		t.Fatalf("token expires too early: %d", tok.Expires)
	}

	// Exporting again before acceptance reuses the same pending token.
	again, err := callRPCAsErr(t, d, requester, &tg.AuthExportLoginTokenRequest{
		APIID: 2040, APIHash: "test",
	})
	if err != nil {
		t.Fatalf("second exportLoginToken: %v", err)
	}
	if tok2, ok := again.(*tg.AuthLoginToken); !ok || string(tok2.Token) != string(tok.Token) {
		t.Fatalf("second export = %#v, want same token", again)
	}

	// Import on another pre-login session resolves the pending token.
	importer := newAuthTestSession(t)
	imported, err := callRPCAsErr(t, d, importer, &tg.AuthImportLoginTokenRequest{Token: tok.Token})
	if err != nil {
		t.Fatalf("importLoginToken: %v", err)
	}
	if imp, ok := imported.(*tg.AuthLoginToken); !ok || string(imp.Token) != string(tok.Token) {
		t.Fatalf("importLoginToken = %#v", imported)
	}

	scanner := newAuthTestSession(t)
	scanner.ID = 7002
	scanner.SetUserID(u.ID)
	scannerKey := normalizeKeyHex(scanner.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, scannerKey, "Scanner Device", 0, false)

	var pushUser int64
	var pushKey string
	var pushSessionID int64
	var pushedUpdate bin.Object
	type pushRec struct {
		userID int64
		keys   []string
		obj    bin.Object
	}
	var keyPushes []pushRec
	d.SetSessionPusher(func(userID int64, authKeyIDHex string, sessionID int64, obj bin.Object) int {
		pushUser, pushKey, pushSessionID, pushedUpdate = userID, authKeyIDHex, sessionID, obj
		return 1
	})
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		keyPushes = append(keyPushes, pushRec{userID: userID, keys: append([]string(nil), keys...), obj: obj})
		return len(keys)
	})

	accepted, err := callRPCAsErr(t, d, scanner, &tg.AuthAcceptLoginTokenRequest{Token: tok.Token})
	if err != nil {
		t.Fatalf("acceptLoginToken: %v", err)
	}
	authz, ok := accepted.(*tg.Authorization)
	if !ok {
		t.Fatalf("acceptLoginToken returned %T", accepted)
	}
	if authz.DeviceModel != "X99-BD3" || authz.APIID != 2040 ||
		authz.AppVersion != "7.4.3 x64" || authz.SystemVersion != "Windows 11 x64" ||
		authz.IP != "8.8.8.8" || authz.Current {
		t.Fatalf("unexpected authorization: %#v", authz)
	}

	if pushUser != u.ID || pushKey != targetKey || pushSessionID != 7001 {
		t.Fatalf("session push = user %d key %s session %d, want %d/%s/7001", pushUser, pushKey, pushSessionID, u.ID, targetKey)
	}
	short, ok := pushedUpdate.(*tg.UpdateShort)
	if !ok {
		t.Fatalf("pushed update = %T, want *tg.UpdateShort", pushedUpdate)
	}
	if _, ok := short.Update.(*tg.UpdateLoginToken); !ok {
		t.Fatalf("pushed update payload = %T, want *tg.UpdateLoginToken", short.Update)
	}

	row, found, err := st.AuthorizationByKey(ctx, targetKey)
	if err != nil || !found {
		t.Fatalf("authorization not stored: found=%v err=%v", found, err)
	}
	if row.UserID != u.ID {
		t.Fatalf("stored authorization user = %d, want %d", row.UserID, u.ID)
	}

	// New login notice goes to existing devices, never to the QR-logged-in one.
	history, err := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10)
	if err != nil || len(history) != 1 {
		t.Fatalf("notice history len=%d err=%v, want 1", len(history), err)
	}
	if !strings.HasPrefix(history[0].Text, "New login. Dear ") {
		t.Fatalf("notice text = %q", history[0].Text)
	}
	noticePushed := false
	for _, rec := range keyPushes {
		if upd, ok := rec.obj.(*tg.Updates); ok {
			for _, item := range upd.Updates {
				if _, ok := item.(*tg.UpdateNewMessage); !ok {
					continue
				}
				for _, k := range rec.keys {
					if k == targetKey {
						t.Fatalf("new login notice pushed to QR device key %s", targetKey)
					}
				}
				hasOld := false
				for _, k := range rec.keys {
					if k == oldKey {
						hasOld = true
					}
				}
				if hasOld {
					noticePushed = true
				}
			}
		}
	}
	if !noticePushed {
		t.Fatalf("new login notice not pushed to old device %s", oldKey)
	}
	if got, err := st.GetHistoryPage(database.WithMessageAuthKey(ctx, targetKey), u.ID, OfficialUserID, 0, 0, 0, 10); err != nil || len(got) != 0 {
		t.Fatalf("QR device notice history len=%d err=%v, want 0", len(got), err)
	}
	if got, err := st.GetHistoryPage(database.WithMessageAuthKey(ctx, oldKey), u.ID, OfficialUserID, 0, 0, 0, 10); err != nil || len(got) != 1 {
		t.Fatalf("old device notice history len=%d err=%v, want 1", len(got), err)
	}

	// Requester learns about acceptance via exportLoginToken / importLoginToken.
	success, err := callRPCAsErr(t, d, requester, &tg.AuthExportLoginTokenRequest{
		APIID: 2040, APIHash: "test",
	})
	if err != nil {
		t.Fatalf("exportLoginToken after accept: %v", err)
	}
	authSuccess, ok := success.(*tg.AuthLoginTokenSuccess)
	if !ok {
		t.Fatalf("export after accept = %T, want *tg.AuthLoginTokenSuccess", success)
	}
	authObj, ok := authSuccess.Authorization.(*tg.AuthAuthorization)
	if !ok {
		t.Fatalf("authLoginTokenSuccess authorization = %T", authSuccess.Authorization)
	}
	if uTL, ok := authObj.User.(*tg.User); !ok || uTL.ID != u.ID {
		t.Fatalf("authorization user = %#v, want user %d", authObj.User, u.ID)
	}
	importSuccess, err := callRPCAsErr(t, d, importer, &tg.AuthImportLoginTokenRequest{Token: tok.Token})
	if err != nil {
		t.Fatalf("importLoginToken after accept: %v", err)
	}
	if _, ok := importSuccess.(*tg.AuthLoginTokenSuccess); !ok {
		t.Fatalf("import after accept = %T, want *tg.AuthLoginTokenSuccess", importSuccess)
	}

	// A token can only be accepted once.
	_, err = callRPCAsErr(t, d, scanner, &tg.AuthAcceptLoginTokenRequest{Token: tok.Token})
	requireRPCError(t, err, "AUTH_TOKEN_ALREADY_ACCEPTED")
}

func TestQRLoginErrors(t *testing.T) {
	st := openTestStore(t)
	d := newQRTestDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "QRE")
	anonymous := newAuthTestSession(t)
	anonymous.ID = 7101

	_, err := callRPCAsErr(t, d, anonymous, &tg.AuthAcceptLoginTokenRequest{Token: []byte("nope")})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	if !isPreLogin(layerx.SymAuthExportLoginToken) {
		t.Fatal("exportLoginToken must be pre-login")
	}
	_, err = callRPCAsErr(t, d, anonymous, &tg.AuthImportLoginTokenRequest{Token: []byte("missing")})
	requireRPCError(t, err, "AUTH_TOKEN_INVALID")

	// API validation failure is rejected before issuing a token.
	d.SetAPIValidator(nil, func(int32, string) bool { return false })
	_, err = callRPCAsErr(t, d, anonymous, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "bad"})
	requireRPCError(t, err, "API_ID_INVALID")
	d.SetAPIValidator(nil, func(int32, string) bool { return true })

	// A logged-in device cannot export a QR login token.
	self := newAuthTestSession(t)
	self.ID = 7102
	self.SetUserID(u.ID)
	selfKey := normalizeKeyHex(self.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, selfKey, "Self Device", 0, false)
	t.Cleanup(func() { _ = st.Redis.Del(ctx, "auth:export_login_token:"+selfKey).Err() })

	_, err = callRPCAsErr(t, d, self, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	requireRPCError(t, err, "AUTH_TOKEN_ALREADY_ACCEPTED")

	// ExceptIDs denies the listed user without consuming the token.
	other := newAuthTestSession(t)
	other.ID = 7103
	otherKey := normalizeKeyHex(other.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() { _ = st.Redis.Del(ctx, "auth:export_login_token:"+otherKey).Err() })
	out, err := callRPCAsErr(t, d, other, &tg.AuthExportLoginTokenRequest{
		APIID: 2040, APIHash: "test", ExceptIDs: []int64{u.ID},
	})
	if err != nil {
		t.Fatalf("except exportLoginToken: %v", err)
	}
	exceptToken, ok := out.(*tg.AuthLoginToken)
	if !ok {
		t.Fatalf("except export returned %T", out)
	}
	_, err = callRPCAsErr(t, d, self, &tg.AuthAcceptLoginTokenRequest{Token: exceptToken.Token})
	requireRPCError(t, err, "AUTH_TOKEN_ALREADY_ACCEPTED")

	// Export rate limit only counts new token creation; idempotent polls are free.
	rateSess := newAuthTestSession(t)
	rateSess.ID = 7104
	rateKey := normalizeKeyHex(rateSess.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() { _ = st.Redis.Del(ctx, "auth:export_login_token:"+rateKey).Err() })
	if _, err := callRPCAsErr(t, d, rateSess, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"}); err != nil {
		t.Fatalf("first export: %v", err)
	}
	for i := 0; i < 70; i++ {
		if _, err := callRPCAsErr(t, d, rateSess, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"}); err != nil {
			t.Fatalf("idempotent poll %d: %v", i, err)
		}
	}
	for i := 1; i < loginTokenExportPerKeyPerMinute; i++ {
		d.loginTokens.reset()
		if _, err := callRPCAsErr(t, d, rateSess, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"}); err != nil {
			t.Fatalf("export %d: %v", i, err)
		}
	}
	d.loginTokens.reset()
	_, err = callRPCAsErr(t, d, rateSess, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	requireRPCError(t, err, "FLOOD_WAIT_60")
}

func TestLoginTokenRegistrySharesKeyAcrossSessions(t *testing.T) {
	reg := newLoginTokenRegistry()
	now := time.Unix(1_700_000_000, 0)
	auth := loginTokenAuth{key: make([]byte, 256), keyType: mtp.AuthKeyTypePerm}
	t1 := loginTokenTarget{rawKeyHex: "aa", identityKeyHex: "aa", sessionID: 1}
	t2 := loginTokenTarget{rawKeyHex: "aa", identityKeyHex: "aa", sessionID: 2}
	e1, err := reg.export(now, t1, auth, nil)
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	e2, err := reg.export(now, t2, auth, nil)
	if err != nil || string(e2.token) != string(e1.token) {
		t.Fatalf("second session export = %#v err=%v, want same token", e2, err)
	}
	if _, err := reg.beginAccept(now, e1.token, 9); err != nil {
		t.Fatalf("beginAccept: %v", err)
	}
	reg.finishAccept(now, e1.token, 9)
	got, ok := reg.existing(now, t2)
	if !ok || !got.accepted || got.acceptedUserID != 9 {
		t.Fatalf("existing from other session = %#v ok=%v, want accepted by 9", got, ok)
	}
}

func TestLoginTokenRegistryEvictsOldestWhenFull(t *testing.T) {
	reg := newLoginTokenRegistry()
	now := time.Unix(1_700_000_000, 0)
	auth := loginTokenAuth{key: make([]byte, 256), keyType: mtp.AuthKeyTypePerm}
	var first []byte
	for i := 0; i < loginTokenMaxRecords; i++ {
		key := fmt.Sprintf("%016x", i)
		tok, err := reg.export(now, loginTokenTarget{rawKeyHex: key, identityKeyHex: key, sessionID: int64(i)}, auth, nil)
		if err != nil {
			t.Fatalf("export %d: %v", i, err)
		}
		if i == 0 {
			first = tok.token
		}
	}
	// Full registry evicts the oldest record instead of failing legitimate exports.
	extra, err := reg.export(now.Add(time.Second),
		loginTokenTarget{rawKeyHex: "ffffffffffffffff", identityKeyHex: "ffffffffffffffff", sessionID: 9999}, auth, nil)
	if err != nil || len(extra.token) != loginTokenBytes {
		t.Fatalf("export when full = %#v err=%v", extra, err)
	}
	if _, err := reg.lookup(now.Add(time.Second), first); err == nil {
		t.Fatal("oldest token still present after eviction")
	} else {
		requireRPCError(t, err, "AUTH_TOKEN_INVALID")
	}
	reg.mu.Lock()
	size := len(reg.byToken)
	reg.mu.Unlock()
	if size != loginTokenMaxRecords {
		t.Fatalf("registry size = %d, want %d", size, loginTokenMaxRecords)
	}
}

func TestQRLoginCrossUserDenied(t *testing.T) {
	st := openTestStore(t)
	d := newQRTestDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "QRA1")
	bob := newTestUser(t, st, "QRA2")

	aliceSess := newAuthTestSession(t)
	aliceSess.ID = 7201
	aliceSess.SetUserID(alice.ID)
	aliceKey := normalizeKeyHex(aliceSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, alice.ID, aliceKey, "Alice Phone", 0, false)
	if err := st.SaveAuthKey(ctx, aliceKey, aliceSess.AuthKey.AuthKey, alice.ID, mtp.AuthKeyTypePerm,
		aliceSess.ServerSalt(), 0, 0); err != nil {
		t.Fatalf("save alice auth key: %v", err)
	}

	bobSess := newAuthTestSession(t)
	bobSess.ID = 7202
	bobSess.SetUserID(bob.ID)
	bobKey := normalizeKeyHex(bobSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, bob.ID, bobKey, "Bob Phone", 0, false)
	t.Cleanup(func() {
		_ = st.Redis.Del(ctx, "auth:export_login_token:"+aliceKey).Err()
		_ = st.Redis.Del(ctx, "auth:export_login_token:"+bobKey).Err()
	})

	// 1. 已登录会话不能导出 QR 登录 token。
	_, err := callRPCAsErr(t, d, aliceSess, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	requireRPCError(t, err, "AUTH_TOKEN_ALREADY_ACCEPTED")

	// 2. 指向 alice 已授权 key 的 token, 被 bob 的已登录设备 accept 也不能把 alice 的 key 改绑给 bob。
	target := loginTokenTarget{rawKeyHex: aliceKey, identityKeyHex: aliceKey, sessionID: 7201}
	auth := loginTokenAuth{
		key: append([]byte(nil), aliceSess.AuthKey.AuthKey...), keyType: mtp.AuthKeyTypePerm,
		deviceModel: "Alice Device", salt: aliceSess.ServerSalt(),
	}
	exp, err := d.loginTokens.export(time.Now(), target, auth, nil)
	if err != nil {
		t.Fatalf("inject token: %v", err)
	}
	_, err = callRPCAsErr(t, d, bobSess, &tg.AuthAcceptLoginTokenRequest{Token: exp.token})
	requireRPCError(t, err, "AUTH_TOKEN_ALREADY_ACCEPTED")

	if row, found, err := st.AuthorizationByKey(ctx, aliceKey); err != nil || !found || row.UserID != alice.ID {
		t.Fatalf("alice authorization changed: found=%v err=%v row=%#v", found, err, row)
	}
	if rec, found, err := st.AuthKeyByID(ctx, aliceKey); err != nil || !found || rec.UserID != alice.ID {
		t.Fatalf("alice auth key owner changed: found=%v err=%v rec=%#v", found, err, rec)
	}
	if aliceSess.UserID() != alice.ID {
		t.Fatalf("alice session user = %d, want %d", aliceSess.UserID(), alice.ID)
	}

	// 3. 导出后 key 被吊销(墓碑), accept 不能复活它。
	anon := newAuthTestSession(t)
	anon.ID = 7203
	anonKey := normalizeKeyHex(anon.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() {
		_ = st.Redis.Del(context.Background(), "auth:export_login_token:"+anonKey).Err()
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM revoked_auth_keys WHERE auth_key_id=?`, anonKey)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM auth_keys WHERE auth_key_id=?`, anonKey)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM authorizations WHERE auth_key_id=?`, anonKey)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM message_auth_key_hidden WHERE auth_key_id=?`, anonKey)
	})
	out, err := callRPCAsErr(t, d, anon, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	if err != nil {
		t.Fatalf("anon export: %v", err)
	}
	anonToken, ok := out.(*tg.AuthLoginToken)
	if !ok {
		t.Fatalf("anon export returned %T", out)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO revoked_auth_keys (auth_key_id, user_id, revoked_at) VALUES (?,?,NOW())`,
		anonKey, bob.ID); err != nil {
		t.Fatalf("insert tombstone: %v", err)
	}
	_, err = callRPCAsErr(t, d, bobSess, &tg.AuthAcceptLoginTokenRequest{Token: anonToken.Token})
	requireRPCError(t, err, "AUTH_TOKEN_EXPIRED")
	if _, found, err := st.AuthorizationByKey(ctx, anonKey); err != nil || found {
		t.Fatalf("revoked key got authorization: found=%v err=%v", found, err)
	}
	var tomb int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, anonKey).Scan(&tomb); err != nil || tomb != 1 {
		t.Fatalf("tombstone count = %d err=%v, want 1", tomb, err)
	}
}

func TestLoginTokenRegistryEvictionSkipsAcceptingAndAccepted(t *testing.T) {
	reg := newLoginTokenRegistry()
	now := time.Unix(1_700_000_000, 0)
	auth := loginTokenAuth{key: make([]byte, 256), keyType: mtp.AuthKeyTypePerm}
	target := func(i int) loginTokenTarget {
		key := fmt.Sprintf("%016x", i)
		return loginTokenTarget{rawKeyHex: key, identityKeyHex: key, sessionID: int64(i)}
	}

	first, err := reg.export(now, target(0), auth, nil)
	if err != nil {
		t.Fatalf("export 0: %v", err)
	}
	if _, err := reg.beginAccept(now, first.token, 7); err != nil {
		t.Fatalf("beginAccept 0: %v", err)
	}
	reg.finishAccept(now, first.token, 7)

	second, err := reg.export(now, target(1), auth, nil)
	if err != nil {
		t.Fatalf("export 1: %v", err)
	}
	if _, err := reg.beginAccept(now, second.token, 8); err != nil {
		t.Fatalf("beginAccept 1: %v", err)
	}
	for i := 2; i < loginTokenMaxRecords; i++ {
		if _, err := reg.export(now, target(i), auth, nil); err != nil {
			t.Fatalf("export %d: %v", i, err)
		}
	}
	// Full: the next export must evict the oldest evictable record (2), not the
	// accepted/accepting ones at the front.
	if _, err := reg.export(now.Add(time.Second), target(100000), auth, nil); err != nil {
		t.Fatalf("export when full: %v", err)
	}
	if got, ok := reg.existing(now.Add(time.Second), target(0)); !ok || !got.accepted {
		t.Fatalf("accepted record evicted or lost: %#v ok=%v", got, ok)
	}
	if _, err := reg.lookup(now.Add(time.Second), second.token); err != nil {
		t.Fatalf("accepting record evicted: %v", err)
	}
	if _, ok := reg.existing(now.Add(time.Second), target(2)); ok {
		t.Fatal("oldest evictable record (2) survived eviction")
	}
	reg.mu.Lock()
	size := len(reg.byToken)
	reg.mu.Unlock()
	if size != loginTokenMaxRecords {
		t.Fatalf("registry size = %d, want %d", size, loginTokenMaxRecords)
	}
}

func TestLoginTokenRegistryExpiry(t *testing.T) {
	reg := newLoginTokenRegistry()
	now := time.Unix(1_700_000_000, 0)
	target := loginTokenTarget{rawKeyHex: "aa", identityKeyHex: "aa", sessionID: 1}
	auth := loginTokenAuth{key: make([]byte, 256), keyType: mtp.AuthKeyTypePerm}
	exp, err := reg.export(now, target, auth, nil)
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if exp.accepted || len(exp.token) != loginTokenBytes {
		t.Fatalf("export = %#v", exp)
	}
	if _, err := reg.lookup(now.Add(loginTokenTTL-time.Second), exp.token); err != nil {
		t.Fatalf("lookup before expiry: %v", err)
	}
	_, err = reg.lookup(now.Add(loginTokenTTL), exp.token)
	requireRPCError(t, err, "AUTH_TOKEN_EXPIRED")
	if _, err := reg.lookup(now.Add(loginTokenTTL+time.Second), exp.token); err == nil {
		t.Fatal("lookup after delete should fail")
	} else {
		requireRPCError(t, err, "AUTH_TOKEN_INVALID")
	}

	exp2, err := reg.export(now, target, auth, nil)
	if err != nil {
		t.Fatalf("export 2: %v", err)
	}
	if _, err := reg.beginAccept(now, exp2.token, 7); err != nil {
		t.Fatalf("beginAccept: %v", err)
	}
	_, err = reg.beginAccept(now, exp2.token, 8)
	requireRPCError(t, err, "AUTH_TOKEN_ALREADY_ACCEPTED")
	reg.failAccept(exp2.token)
	start, err := reg.beginAccept(now, exp2.token, 8)
	if err != nil || start.target != target {
		t.Fatalf("beginAccept after fail = %#v, err=%v", start, err)
	}
	reg.finishAccept(now, exp2.token, 8)
	res, err := reg.lookup(now, exp2.token)
	if err != nil || !res.accepted || res.acceptedUserID != 8 {
		t.Fatalf("lookup accepted = %#v, err=%v", res, err)
	}
}

// A QR login into a 2FA-protected account must stop at SESSION_PASSWORD_NEEDED:
// the target session stays pending and unauthenticated until auth.checkPassword
// succeeds with the 2FA password.
func TestQRLoginRequiresPassword(t *testing.T) {
	st := openTestStore(t)
	d := newQRTestDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "QR2FA")
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_passwords WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	seedPasswordDirectly(t, st, u.ID, "secret", time.Now().Add(-30*24*time.Hour).Unix())

	oldSess := newAuthTestSession(t)
	oldKey := normalizeKeyHex(oldSess.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)

	requester := newAuthTestSession(t)
	requester.ID = 7101
	requester.SetDeviceInfo(mtp.DeviceInfo{
		APID: 2040, DeviceModel: "X99-BD3", SystemVersion: "Windows 11 x64", AppVersion: "7.4.3 x64",
	})
	requester.SetLastIP("8.8.8.8")
	targetKey := normalizeKeyHex(requester.AuthKey.AuthKeyIDHex())
	t.Cleanup(func() {
		_ = st.Redis.Del(ctx, "auth:export_login_token:"+targetKey).Err()
	})

	exported, err := callRPCAsErr(t, d, requester, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	if err != nil {
		t.Fatalf("exportLoginToken: %v", err)
	}
	tok, ok := exported.(*tg.AuthLoginToken)
	if !ok {
		t.Fatalf("exportLoginToken = %T", exported)
	}

	scanner := newAuthTestSession(t)
	scanner.ID = 7102
	scanner.SetUserID(u.ID)
	scannerKey := normalizeKeyHex(scanner.AuthKey.AuthKeyIDHex())
	seedAuthorization(t, st, u.ID, scannerKey, "Scanner Device", 0, false)

	accepted, err := callRPCAsErr(t, d, scanner, &tg.AuthAcceptLoginTokenRequest{Token: tok.Token})
	if err != nil {
		t.Fatalf("acceptLoginToken: %v", err)
	}
	if _, ok := accepted.(*tg.Authorization); !ok {
		t.Fatalf("acceptLoginToken = %T, want *tg.Authorization", accepted)
	}
	row, found, err := st.AuthorizationByKey(ctx, targetKey)
	if err != nil || !found || !row.PasswordPending || row.UserID != u.ID {
		t.Fatalf("target authorization found=%v pending=%v user=%d err=%v", found, row.PasswordPending, row.UserID, err)
	}
	if got := requester.UserID(); got != 0 {
		t.Fatalf("pending QR session userID = %d, want 0", got)
	}

	// The requester cannot get a login success without the 2FA password.
	_, err = callRPCAsErr(t, d, requester, &tg.AuthExportLoginTokenRequest{APIID: 2040, APIHash: "test"})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")
	importer := newAuthTestSession(t)
	_, err = callRPCAsErr(t, d, importer, &tg.AuthImportLoginTokenRequest{Token: tok.Token})
	requireAuthRPCError(t, err, 401, "SESSION_PASSWORD_NEEDED")
	// Business RPCs stay blocked while pending.
	_, err = rawAuthCall(t, d, requester, &tg.AccountGetAuthorizationsRequest{})
	requireAuthRPCError(t, err, 401, "AUTH_KEY_UNREGISTERED")
	if history, herr := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10); herr != nil || len(history) != 0 {
		t.Fatalf("new login notice sent before 2FA: len=%d err=%v", len(history), herr)
	}

	pwdOut, err := rawAuthCall(t, d, requester, &tg.AccountGetPasswordRequest{})
	if err != nil {
		t.Fatalf("account.getPassword on pending QR session: %v", err)
	}
	pwd, ok := pwdOut.(*tg.AccountPassword)
	if !ok {
		t.Fatalf("account.getPassword = %T", pwdOut)
	}
	authOut, err := rawAuthCall(t, d, requester, &tg.AuthCheckPasswordRequest{
		Password: testSRPClientCheck(t, pwd, "secret"),
	})
	if err != nil {
		t.Fatalf("auth.checkPassword: %v", err)
	}
	if _, ok := authOut.(*tg.AuthAuthorization); !ok {
		t.Fatalf("auth.checkPassword = %T, want *tg.AuthAuthorization", authOut)
	}
	if got := requester.UserID(); got != u.ID {
		t.Fatalf("session userID after checkPassword = %d, want %d", got, u.ID)
	}
	row, found, err = st.AuthorizationByKey(ctx, targetKey)
	if err != nil || !found || row.PasswordPending {
		t.Fatalf("target authorization after 2FA found=%v pending=%v err=%v", found, row.PasswordPending, err)
	}
	importSuccess, err := callRPCAsErr(t, d, importer, &tg.AuthImportLoginTokenRequest{Token: tok.Token})
	if err != nil {
		t.Fatalf("importLoginToken after 2FA: %v", err)
	}
	if _, ok := importSuccess.(*tg.AuthLoginTokenSuccess); !ok {
		t.Fatalf("import after 2FA = %T, want *tg.AuthLoginTokenSuccess", importSuccess)
	}
	if history, herr := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10); herr != nil || len(history) != 1 {
		t.Fatalf("new login notice after 2FA len=%d err=%v, want 1", len(history), herr)
	}
}
