package rpc

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func TestOnAuthorizationRevokedClosesConnsAndSessions(t *testing.T) {
	d := NewDispatcher(nil)
	mgr := mtp.NewSessionManager()
	d.SetSessions(mgr)

	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand key: %v", err)
	}
	_, permHex := mtp.AuthKeyIDFromKey(key)
	if permHex == "" {
		t.Fatal("derive auth key id")
	}
	sess := mgr.RegisterRawAuthKeyWithSalt(permHex, key, 1)
	if sess == nil {
		t.Fatal("register perm key")
	}
	sess.SetUserID(9)
	sess.SetIdentityKeyHex(permHex)

	tmpHex := "0011223344556677"
	d.bindTempKey(context.Background(), tmpHex, permHex, 0)
	d.putAuthz(permHex, authzEntry{userID: 9})

	var closed []string
	d.SetConnCloser(func(keys []string) int {
		closed = append(closed, keys...)
		return len(keys)
	})

	d.onAuthorizationRevoked(context.Background(), database.Authorization{AuthKeyID: permHex, UserID: 9}, true)

	if _, ok := d.authzFor(permHex); ok {
		t.Fatal("authorization cache entry survived revoke")
	}
	if len(closed) != 2 {
		t.Fatalf("closed keys = %v, want perm key and bound temp key", closed)
	}
	seen := map[string]bool{}
	for _, k := range closed {
		seen[k] = true
	}
	if !seen[permHex] || !seen[tmpHex] {
		t.Fatalf("closed keys = %v, want %s and %s", closed, permHex, tmpHex)
	}
	if sess.UserID() != 0 || sess.IdentityKeyHex() != "" {
		t.Fatalf("revoked session still bound: user=%d identity=%q", sess.UserID(), sess.IdentityKeyHex())
	}
	if _, err := mgr.GetSessionByAuthKeyID(sess.AuthKeyIDBytes()); err == nil {
		t.Fatal("revoked session must be removed from session manager immediately")
	}
}

// 撤销后同一会话走 Handle 必须是 401, 不是静默放行
func TestRevokedSessionGetsUnauthorized(t *testing.T) {
	d := NewDispatcher(nil)
	d.authzReady.Store(true)
	mgr := mtp.NewSessionManager()
	d.SetSessions(mgr)

	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand key: %v", err)
	}
	_, hexKey := mtp.AuthKeyIDFromKey(key)
	sess := mgr.RegisterRawAuthKeyWithSalt(hexKey, key, 1)
	if sess == nil {
		t.Fatal("register perm key")
	}
	sess.SetUserID(9)
	sess.SetIdentityKeyHex(hexKey)
	d.putAuthz(hexKey, authzEntry{userID: 9})

	out := callHandle(t, d, sess, layerx.SymUpdatesGetState, &tg.UpdatesGetStateRequest{})
	if rpcErrorCode(out) == 401 {
		t.Fatal("authorized session rejected before revoke")
	}

	d.onAuthorizationRevoked(context.Background(), database.Authorization{AuthKeyID: hexKey, UserID: 9}, true)

	out = callHandle(t, d, sess, layerx.SymUpdatesGetState, &tg.UpdatesGetStateRequest{})
	if got := rpcErrorCode(out); got != 401 {
		t.Fatalf("revoked session code = %d, want 401", got)
	}
	if msg := rpcErrorMessage(out); msg != "AUTH_KEY_UNREGISTERED" {
		t.Fatalf("revoked session message = %q, want AUTH_KEY_UNREGISTERED", msg)
	}
}

func newTempTestSession(t *testing.T) *mtp.Session {
	t.Helper()
	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand temp key: %v", err)
	}
	id, _ := mtp.AuthKeyIDFromKey(key)
	info := mtp.NewAuthKeyInfoWithSalt(id, key, mtp.AuthKeyTypeTemp, 1)
	if info == nil {
		t.Fatal("temp auth key info")
	}
	info.ExpiresAt = time.Now().Add(time.Hour).Unix()
	return mtp.NewSession(info)
}

func TestLoginFallbackRejectsStaleOrRevokedKeys(t *testing.T) {
	st := openTestStore(t)
	d := newAuthFlowDispatcher(t, st)
	d.SetSessions(mtp.NewSessionManager())
	ctx := context.Background()
	u := newTestUser(t, st, "RevF")
	t.Cleanup(func() {
		canonical, _ := normalizePhone(u.Phone)
		_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
	})

	// Temp key without a valid perm binding must get 401, not INTERNAL.
	code, hash, err := st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}
	tmpSess := newTempTestSession(t)
	_, err = callRPCAsErr(t, d, tmpSess, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: code,
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// A tombstoned permanent key must not be resurrected by login.
	permSess := newAuthTestSession(t)
	permKey := normalizeKeyHex(permSess.AuthKey.AuthKeyIDHex())
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO revoked_auth_keys (auth_key_id, user_id, revoked_at) VALUES (?,?,NOW())`, permKey, u.ID); err != nil {
		t.Fatalf("insert tombstone: %v", err)
	}
	code, hash, err = st.SaveCode(ctx, u.Phone, true)
	if err != nil {
		t.Fatalf("save code 2: %v", err)
	}
	_, err = callRPCAsErr(t, d, permSess, &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: code,
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	if _, found, err := st.AuthorizationByKey(ctx, permKey); err != nil || found {
		t.Fatalf("revoked key login created authorization: found=%v err=%v", found, err)
	}
}
