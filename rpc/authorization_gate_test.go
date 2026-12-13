package rpc

import (
	"crypto/rand"
	"testing"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestAuthorizedSessionFailClosed(t *testing.T) {
	d := NewDispatcher(nil)
	sess := newAuthTestSession(t)
	keyHex := sess.AuthKey.AuthKeyIDHex()
	sess.SetUserID(1)
	sess.SetIdentityKeyHex(keyHex)
	d.putAuthz(keyHex, authzEntry{userID: 1})

	if d.authorizedSession(sess) {
		t.Fatal("session accepted before the cache finished loading")
	}

	d.authzReady.Store(true)
	if !d.authorizedSession(sess) {
		t.Fatal("authorized session rejected")
	}

	d.removeAuthz(keyHex)
	if d.authorizedSession(sess) {
		t.Fatal("revoked session accepted")
	}
}

func TestAuthorizedSessionOwnerMismatch(t *testing.T) {
	d := NewDispatcher(nil)
	d.authzReady.Store(true)
	sess := newAuthTestSession(t)
	keyHex := sess.AuthKey.AuthKeyIDHex()
	sess.SetUserID(1)
	sess.SetIdentityKeyHex(keyHex)
	d.putAuthz(keyHex, authzEntry{userID: 2})

	if d.authorizedSession(sess) {
		t.Fatal("session bound to another user accepted")
	}
}

func TestAuthorizedSessionNeedsUser(t *testing.T) {
	d := NewDispatcher(nil)
	d.authzReady.Store(true)
	sess := newAuthTestSession(t)
	keyHex := sess.AuthKey.AuthKeyIDHex()
	sess.SetIdentityKeyHex(keyHex)
	d.putAuthz(keyHex, authzEntry{userID: 1})

	if d.authorizedSession(sess) {
		t.Fatal("anonymous session accepted")
	}
}

func TestAuthorizedSessionPasswordPending(t *testing.T) {
	d := NewDispatcher(nil)
	d.authzReady.Store(true)
	sess := newAuthTestSession(t)
	keyHex := sess.AuthKey.AuthKeyIDHex()
	sess.SetUserID(1)
	sess.SetIdentityKeyHex(keyHex)
	d.putAuthz(keyHex, authzEntry{userID: 1, passwordPending: true})

	if d.authorizedSession(sess) {
		t.Fatal("password-pending session accepted")
	}
}

func TestAuthorizedSessionTempUsesPermIdentity(t *testing.T) {
	d := NewDispatcher(nil)
	d.authzReady.Store(true)

	key := make([]byte, 256)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand key: %v", err)
	}
	id, _ := mtp.AuthKeyIDFromKey(key)
	info := mtp.NewAuthKeyInfoWithSalt(id, key, mtp.AuthKeyTypeTemp, 1)
	if info == nil {
		t.Fatal("temp auth key info")
	}
	sess := mtp.NewSession(info)
	sess.SetUserID(7)
	sess.SetIdentityKeyHex("0011223344556677")
	d.putAuthz("0011223344556677", authzEntry{userID: 7})

	if !d.authorizedSession(sess) {
		t.Fatal("temp session with perm identity rejected")
	}
}

func TestHandleRejectsSessionWithoutAuthorization(t *testing.T) {
	d := NewDispatcher(nil)
	d.authzReady.Store(true)
	sess := newAuthTestSession(t)
	sess.SetUserID(5)
	sess.SetIdentityKeyHex(sess.AuthKey.AuthKeyIDHex())

	out := callHandle(t, d, sess, layerx.SymUpdatesGetState, &tg.UpdatesGetStateRequest{})
	if got := rpcErrorCode(out); got != 401 {
		t.Fatalf("business rpc without authorization = %d, want 401", got)
	}
	if msg := rpcErrorMessage(out); msg != "AUTH_KEY_UNREGISTERED" {
		t.Fatalf("business rpc without authorization message = %q, want AUTH_KEY_UNREGISTERED", msg)
	}
}
