package rpc

import (
	"context"
	"crypto/rand"
	"testing"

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
	//会话保留, 重连吃401; 回收由延迟定时器负责
	if _, err := mgr.GetSessionByAuthKeyID(sess.AuthKeyIDBytes()); err != nil {
		t.Fatal("revoked session should stay until delayed cleanup")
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
