package rpc

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func authTestKeyedSession(t *testing.T, userID int64) (*mtp.Session, string) {
	t.Helper()
	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand key: %v", err)
	}
	id, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	info := mtp.NewAuthKeyInfoWithSalt(id, key, mtp.AuthKeyTypePerm, 1)
	if info == nil {
		t.Fatal("auth key info")
	}
	sess := mtp.NewSession(info)
	sess.SetUserID(userID)
	sess.SetIdentityKeyHex(keyHex)
	return sess, keyHex
}

func newAuthzDispatcher(t *testing.T) (*Dispatcher, *database.Store) {
	t.Helper()
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	return d, st
}

func serveRPCErr(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) error {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	_, err = d.table.Serve(withRPCSession(context.Background(), sess), taken)
	return err
}

func assertBoolTrue(t *testing.T, out layerx.Out) {
	t.Helper()
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("out = %T, want BoolTrue", out)
	}
}

func assertBoolFalse(t *testing.T, out layerx.Out) {
	t.Helper()
	if _, ok := out.(*tg.BoolFalse); !ok {
		t.Fatalf("out = %T, want BoolFalse", out)
	}
}

func assertAuthRPCError(t *testing.T, err error, want string) {
	t.Helper()
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) || rpcErr.Message != want {
		t.Fatalf("err = %v, want %s", err, want)
	}
}

func TestGetAuthorizationsOnlyOwnRows(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "AuthA")
	bob := newTestUser(t, st, "AuthB")
	sessA, keyA := authTestKeyedSession(t, alice.ID)
	sessB, keyB := authTestKeyedSession(t, bob.ID)

	hashA, err := st.UpsertAuthorization(ctx, database.Authorization{
		AuthKeyID: keyA, UserID: alice.ID, DeviceModel: "Pixel 9", APID: 4, Platform: "Android",
	})
	if err != nil {
		t.Fatalf("upsert a: %v", err)
	}
	if _, err := st.UpsertAuthorization(ctx, database.Authorization{
		AuthKeyID: keyB, UserID: bob.ID, DeviceModel: "BobPhone",
	}); err != nil {
		t.Fatalf("upsert b: %v", err)
	}

	out, ok := callRPCAs(t, d, sessA, &tg.AccountGetAuthorizationsRequest{}).(*tg.AccountAuthorizations)
	if !ok {
		t.Fatalf("getAuthorizations returned wrong type")
	}
	if len(out.Authorizations) != 1 {
		t.Fatalf("alice sees %d authorizations, want 1", len(out.Authorizations))
	}
	a := out.Authorizations[0]
	if !a.Current || a.Hash != hashA || a.DeviceModel != "Pixel 9" {
		t.Fatalf("authorization = %#v", a)
	}
	if a.Country != "Unknown" || a.Region != "Unknown" {
		t.Fatalf("geo placeholder = %q/%q", a.Country, a.Region)
	}
	if !a.OfficialApp || a.Platform != "Android" || a.AppName != "Telegram Android" {
		t.Fatalf("app fields = %#v", a)
	}

	outB, ok := callRPCAs(t, d, sessB, &tg.AccountGetAuthorizationsRequest{}).(*tg.AccountAuthorizations)
	if !ok || len(outB.Authorizations) != 1 || outB.Authorizations[0].DeviceModel != "BobPhone" {
		t.Fatalf("bob list = %#v", outB)
	}
}

func TestResetAuthorizationRemovesTargetKeyTree(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "AuthA")
	curSess, curKey := authTestKeyedSession(t, alice.ID)
	targetSess, targetKey := authTestKeyedSession(t, alice.ID)

	if _, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: curKey, UserID: alice.ID}); err != nil {
		t.Fatalf("upsert current: %v", err)
	}
	targetHash, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: targetKey, UserID: alice.ID})
	if err != nil {
		t.Fatalf("upsert target: %v", err)
	}
	insertAuthKeyRow(t, st, targetKey, alice.ID)
	tmpSess, tmpKey := authTestKeyedSession(t, alice.ID)
	if err := st.SaveAuthKey(ctx, tmpKey, tmpSess.AuthKey.AuthKey, 0, mtp.AuthKeyTypeTemp, 0, 0, time.Now().Add(time.Hour).Unix()); err != nil {
		t.Fatalf("save temp key: %v", err)
	}
	if err := st.SaveTempBinding(ctx, tmpKey, targetKey, time.Now().Add(time.Hour).Unix()); err != nil {
		t.Fatalf("save temp binding: %v", err)
	}
	d.putAuthz(curKey, authzEntry{userID: alice.ID})
	d.putAuthz(targetKey, authzEntry{userID: alice.ID, hash: targetHash})
	d.authzReady.Store(true)

	out := callRPCAs(t, d, curSess, &tg.AccountResetAuthorizationRequest{Hash: targetHash})
	assertBoolTrue(t, out)

	if _, found, err := st.AuthorizationByKey(ctx, targetKey); err != nil || found {
		t.Fatalf("target authorization still present: found=%v err=%v", found, err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, curKey); err != nil || !found {
		t.Fatalf("current authorization gone: found=%v err=%v", found, err)
	}
	var keys int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, targetKey).Scan(&keys); err != nil {
		t.Fatalf("count key: %v", err)
	}
	if keys != 0 {
		t.Fatalf("auth_keys rows = %d, want 0 (key tree must be removed)", keys)
	}
	for _, key := range []string{targetKey, tmpKey} {
		if revoked, err := st.IsAuthKeyRevoked(ctx, key); err != nil || !revoked {
			t.Fatalf("%s tombstone = %v, err=%v; want revoked", key, revoked, err)
		}
		var tempRows int
		if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, key).Scan(&tempRows); err != nil {
			t.Fatalf("count temp key: %v", err)
		}
		if tempRows != 0 {
			t.Fatalf("auth_keys rows for %s = %d, want 0", key, tempRows)
		}
	}
	var binds int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM temp_key_bindings WHERE perm_auth_key_id=? OR temp_auth_key_id=?`, targetKey, tmpKey).Scan(&binds); err != nil {
		t.Fatalf("count temp bindings: %v", err)
	}
	if binds != 0 {
		t.Fatalf("temp bindings survived revoke: %d", binds)
	}
	if d.authorizedSession(targetSess) {
		t.Fatal("revoked session still authorized")
	}
	if !d.authorizedSession(curSess) {
		t.Fatal("current session lost authorization")
	}
}

func TestResetAuthorizationCrossUserDenied(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "AuthA")
	bob := newTestUser(t, st, "AuthB")
	sessA, _ := authTestKeyedSession(t, alice.ID)
	_, bobKey := authTestKeyedSession(t, bob.ID)

	if _, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: bobKey, UserID: bob.ID}); err != nil {
		t.Fatalf("upsert bob: %v", err)
	}
	bobHash := database.AuthorizationHash(bobKey)

	out := callRPCAs(t, d, sessA, &tg.AccountResetAuthorizationRequest{Hash: bobHash})
	assertBoolTrue(t, out)
	if _, found, err := st.AuthorizationByKey(ctx, bobKey); err != nil || !found {
		t.Fatalf("bob authorization deleted by alice: found=%v err=%v", found, err)
	}
}

func TestResetAuthorizationsKeepsCurrent(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "AuthA")
	curSess, curKey := authTestKeyedSession(t, alice.ID)
	_, otherKey := authTestKeyedSession(t, alice.ID)

	if _, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: curKey, UserID: alice.ID}); err != nil {
		t.Fatalf("upsert current: %v", err)
	}
	if _, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: otherKey, UserID: alice.ID}); err != nil {
		t.Fatalf("upsert other: %v", err)
	}

	out := callRPCAs(t, d, curSess, &tg.AuthResetAuthorizationsRequest{})
	assertBoolTrue(t, out)

	list, err := st.ListAuthorizations(ctx, alice.ID, 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 || list[0].AuthKeyID != curKey {
		t.Fatalf("remaining authorizations = %#v", list)
	}
}

func TestLogOutWithoutAuthorization(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "AuthA")
	sess, keyHex := authTestKeyedSession(t, alice.ID)
	insertAuthKeyRow(t, st, keyHex, alice.ID)

	out, ok := callRPCAs(t, d, sess, &tg.AuthLogOutRequest{}).(*tg.AuthLoggedOut)
	if !ok || out == nil {
		t.Fatal("auth.logOut without authorization failed")
	}
	var keys int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, keyHex).Scan(&keys); err != nil {
		t.Fatalf("count key: %v", err)
	}
	if keys != 0 {
		t.Fatalf("auth_keys rows after logout = %d, want 0", keys)
	}
}

func TestSetAuthorizationTTL(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "AuthA")
	sess, keyHex := authTestKeyedSession(t, alice.ID)
	if _, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: keyHex, UserID: alice.ID}); err != nil {
		t.Fatalf("upsert: %v", err)
	}

	assertBoolTrue(t, callRPCAs(t, d, sess, &tg.AccountSetAuthorizationTTLRequest{AuthorizationTTLDays: 7}))

	out, ok := callRPCAs(t, d, sess, &tg.AccountGetAuthorizationsRequest{}).(*tg.AccountAuthorizations)
	if !ok || out.AuthorizationTTLDays != 7 {
		t.Fatalf("ttl = %d, want 7", out.GetAuthorizationTTLDays())
	}

	err := serveRPCErr(t, d, sess, &tg.AccountSetAuthorizationTTLRequest{AuthorizationTTLDays: 400})
	assertAuthRPCError(t, err, "TTL_DAYS_INVALID")
}

func TestResetAuthorizationHashInvalid(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	alice := newTestUser(t, st, "AuthA")
	sess, _ := authTestKeyedSession(t, alice.ID)

	err := serveRPCErr(t, d, sess, &tg.AccountResetAuthorizationRequest{Hash: 0})
	assertAuthRPCError(t, err, "HASH_INVALID")
}

func TestChangeAuthorizationSettingsScoped(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "AuthA")
	bob := newTestUser(t, st, "AuthB")
	sessA, keyA := authTestKeyedSession(t, alice.ID)
	_, keyB := authTestKeyedSession(t, bob.ID)

	hashA, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: keyA, UserID: alice.ID})
	if err != nil {
		t.Fatalf("upsert a: %v", err)
	}
	hashB, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: keyB, UserID: bob.ID})
	if err != nil {
		t.Fatalf("upsert b: %v", err)
	}

	reqB := &tg.AccountChangeAuthorizationSettingsRequest{Hash: hashB}
	reqB.SetEncryptedRequestsDisabled(true)
	assertBoolFalse(t, callRPCAs(t, d, sessA, reqB))
	rowB, _, err := st.AuthorizationByKey(ctx, keyB)
	if err != nil {
		t.Fatalf("read b: %v", err)
	}
	if rowB.EncryptedRequestsOff {
		t.Fatal("alice changed bob's settings")
	}

	reqA := &tg.AccountChangeAuthorizationSettingsRequest{Hash: hashA}
	reqA.SetEncryptedRequestsDisabled(true)
	reqA.SetCallRequestsDisabled(true)
	assertBoolTrue(t, callRPCAs(t, d, sessA, reqA))
	rowA, _, err := st.AuthorizationByKey(ctx, keyA)
	if err != nil {
		t.Fatalf("read a: %v", err)
	}
	if !rowA.EncryptedRequestsOff || !rowA.CallRequestsOff {
		t.Fatalf("alice settings = %#v", rowA)
	}

	err = serveRPCErr(t, d, sessA, &tg.AccountChangeAuthorizationSettingsRequest{Hash: 0})
	assertAuthRPCError(t, err, "HASH_INVALID")
}

func TestGetWebAuthorizationsEmpty(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	alice := newTestUser(t, st, "AuthA")
	sess, _ := authTestKeyedSession(t, alice.ID)

	out, ok := callRPCAs(t, d, sess, &tg.AccountGetWebAuthorizationsRequest{}).(*tg.AccountWebAuthorizations)
	if !ok {
		t.Fatalf("web authorizations returned wrong type")
	}
	if len(out.Authorizations) != 0 || len(out.Users) != 0 {
		t.Fatalf("web authorizations = %#v", out)
	}
}

func insertAuthKeyRow(t *testing.T, st *database.Store, keyHex string, userID int64) {
	t.Helper()
	_, err := st.DB.ExecContext(context.Background(),
		`INSERT INTO auth_keys (auth_key_id, auth_key, user_id, key_type) VALUES (?,?,?,1)`,
		keyHex, make([]byte, 256), userID)
	if err != nil {
		t.Fatalf("insert auth key: %v", err)
	}
}

type staticGeoResolver struct {
	country string
	region  string
}

func (r staticGeoResolver) Lookup(ip string) (string, string) {
	return r.country, r.region
}

func TestGetAuthorizationsUsesGeoResolver(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "GeoA")
	sess, keyHex := authTestKeyedSession(t, alice.ID)
	if _, err := st.UpsertAuthorization(ctx, database.Authorization{
		AuthKeyID: keyHex, UserID: alice.ID, IP: "8.8.8.8",
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	d.SetGeoResolver(staticGeoResolver{country: "United States", region: "California"})

	out, ok := callRPCAs(t, d, sess, &tg.AccountGetAuthorizationsRequest{}).(*tg.AccountAuthorizations)
	if !ok || len(out.Authorizations) != 1 {
		t.Fatalf("getAuthorizations = %#v", out)
	}
	a := out.Authorizations[0]
	if a.Country != "United States" || a.Region != "California" || a.IP != "8.8.8.8" {
		t.Fatalf("geo fields = %q/%q ip=%q", a.Country, a.Region, a.IP)
	}
}

func TestRestartDoesNotResurrectRevokedSession(t *testing.T) {
	d, st := newAuthzDispatcher(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "RestartA")
	curSess, curKey := authTestKeyedSession(t, alice.ID)
	targetSess, targetKey := authTestKeyedSession(t, alice.ID)

	if _, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: curKey, UserID: alice.ID}); err != nil {
		t.Fatalf("upsert current: %v", err)
	}
	targetHash, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: targetKey, UserID: alice.ID})
	if err != nil {
		t.Fatalf("upsert target: %v", err)
	}
	insertAuthKeyRow(t, st, targetKey, alice.ID)
	d.putAuthz(curKey, authzEntry{userID: alice.ID})
	d.putAuthz(targetKey, authzEntry{userID: alice.ID})
	d.authzReady.Store(true)

	assertBoolTrue(t, callRPCAs(t, d, curSess, &tg.AccountResetAuthorizationRequest{Hash: targetHash}))

	restarted := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	restarted.SetStore(st)
	if err := restarted.LoadAuthorizations(ctx); err != nil {
		t.Fatalf("reload authorizations: %v", err)
	}
	if restarted.authorizedSession(targetSess) {
		t.Fatal("revoked session was resurrected by cache reload")
	}
	if !restarted.authorizedSession(curSess) {
		t.Fatal("current session lost authorization after reload")
	}
	if _, err := st.BackfillAuthorizations(ctx); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, targetKey); err != nil || found {
		t.Fatalf("backfill resurrected revoked key: found=%v err=%v", found, err)
	}
}
