package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func newPresenceTestSessions(t *testing.T, fill byte) (*mtp.Session, [8]byte, string) {
	t.Helper()
	key := bytes.Repeat([]byte{fill}, 256)
	id, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	info := mtp.NewAuthKeyInfoWithSalt(id, key, mtp.AuthKeyTypePerm, 1)
	if info == nil {
		t.Fatal("auth key info")
	}
	sess := mtp.NewSession(info)
	sess.SetUserID(42)
	var raw [8]byte
	binary.LittleEndian.PutUint64(raw[:], uint64(id))
	return sess, raw, keyHex
}

func newPresenceTestDispatch(t *testing.T) (*v1Dispatch, *mtp.Keyring) {
	t.Helper()
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatalf("keyring: %v", err)
	}
	d := newV1Dispatch(mtp.NewHandshake(kr), mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), discardLogger())
	return d, kr
}

func TestOnCloseReportsSessionOffline(t *testing.T) {
	d, _ := newPresenceTestDispatch(t)
	sess, raw, keyHex := newPresenceTestSessions(t, 0x61)
	conn := createConnectionState(context.Background(), 1, stubWire{}, 8)
	d.claimSession(conn, sess, 99)

	type event struct {
		userID     int64
		raw        [8]byte
		sessionID  int64
		lastForUse bool
	}
	var events []event
	d.onSessionOffline = func(userID int64, rawAuthKeyID [8]byte, sessionID int64, lastForUser bool) {
		events = append(events, event{userID: userID, raw: rawAuthKeyID, sessionID: sessionID, lastForUse: lastForUser})
	}
	d.OnClose(conn)
	if len(events) != 1 {
		t.Fatalf("offline events=%d, want 1", len(events))
	}
	got := events[0]
	if got.userID != 42 || got.raw != raw || got.sessionID != 99 || !got.lastForUse {
		t.Fatalf("event=%+v raw=%x key=%s", got, raw, keyHex)
	}
}

func TestOnCloseTakeoverDoesNotReportOffline(t *testing.T) {
	d, _ := newPresenceTestDispatch(t)
	sess, _, _ := newPresenceTestSessions(t, 0x62)
	c1 := createConnectionState(context.Background(), 1, stubWire{}, 8)
	c2 := createConnectionState(context.Background(), 2, stubWire{}, 8)
	d.claimSession(c1, sess, 7)
	d.claimSession(c2, sess, 7)

	var calls int
	var lastForUser bool
	d.onSessionOffline = func(userID int64, rawAuthKeyID [8]byte, sessionID int64, last bool) {
		calls++
		lastForUser = last
	}
	d.OnClose(c1)
	if calls != 0 {
		t.Fatalf("takeover close reported offline %d times", calls)
	}
	d.OnClose(c2)
	if calls != 1 || !lastForUser {
		t.Fatalf("final close calls=%d lastForUser=%v", calls, lastForUser)
	}
}

func TestPushToSessionAndOnlineCandidates(t *testing.T) {
	d, _ := newPresenceTestDispatch(t)
	key := bytes.Repeat([]byte{0x63}, 256)
	_, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: keyHex, AuthKey: key, UserID: 42, KeyType: mtp.AuthKeyTypePerm})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	c1 := createConnectionState(context.Background(), 1, stubWire{}, 8)
	c2 := createConnectionState(context.Background(), 2, stubWire{}, 8)
	d.claimSession(c1, sess, 11)
	d.claimSession(c2, sess, 12)

	got := d.onlineUserIDsForCandidates([]int64{42, 43, 0}, 0)
	if len(got) != 1 || got[0] != 42 {
		t.Fatalf("online candidates=%v, want [42]", got)
	}
	if n := d.pushToSession(42, keyHex, 11, &tg.UpdateNewAuthorization{Hash: 1}); n != 1 {
		t.Fatalf("pushToSession sent %d, want 1", n)
	}
	if n := d.pushToSession(42, keyHex, 13, &tg.UpdateNewAuthorization{Hash: 1}); n != 0 {
		t.Fatalf("pushToSession unknown session sent %d, want 0", n)
	}
}

func TestBindSessionUserIndexesConnection(t *testing.T) {
	d, _ := newPresenceTestDispatch(t)
	key := bytes.Repeat([]byte{0x64}, 256)
	_, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: keyHex, AuthKey: key, UserID: 0, KeyType: mtp.AuthKeyTypePerm})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	conn := createConnectionState(context.Background(), 1, stubWire{}, 8)
	d.claimSession(conn, sess, 5)

	var gotUser int64
	var gotLast bool
	calls := 0
	d.onSessionOffline = func(userID int64, rawAuthKeyID [8]byte, sessionID int64, lastForUser bool) {
		calls++
		gotUser, gotLast = userID, lastForUser
	}
	if n := d.bindSessionUser(42, keyHex, 5); n != 1 {
		t.Fatalf("bindSessionUser bound %d conns", n)
	}
	got := d.onlineUserIDsForCandidates([]int64{42}, 0)
	if len(got) != 1 || got[0] != 42 {
		t.Fatalf("online candidates=%v", got)
	}
	d.OnClose(conn)
	if calls != 1 || gotUser != 42 || !gotLast {
		t.Fatalf("offline calls=%d user=%d last=%v", calls, gotUser, gotLast)
	}
}

func TestBindSessionUserZeroUnbinds(t *testing.T) {
	d, _ := newPresenceTestDispatch(t)
	key := bytes.Repeat([]byte{0x65}, 256)
	_, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: keyHex, AuthKey: key, UserID: 42, KeyType: mtp.AuthKeyTypePerm})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	conn := createConnectionState(context.Background(), 1, stubWire{}, 8)
	d.claimSession(conn, sess, 6)
	calls := 0
	d.onSessionOffline = func(int64, [8]byte, int64, bool) { calls++ }
	if n := d.bindSessionUser(0, keyHex, 6); n != 1 {
		t.Fatalf("unbind bound %d conns", n)
	}
	if got := d.onlineUserIDsForCandidates([]int64{42}, 0); len(got) != 0 {
		t.Fatalf("unbound conn still indexed: %v", got)
	}
	d.OnClose(conn)
	if calls != 0 {
		t.Fatalf("unbound close reported offline %d times", calls)
	}
}

func TestBindSessionUserWildcardUnbindsAllSessions(t *testing.T) {
	d, _ := newPresenceTestDispatch(t)
	key := bytes.Repeat([]byte{0x66}, 256)
	_, keyHex := mtp.AuthKeyIDFromKey(key)
	if keyHex == "" {
		t.Fatal("derive auth key id")
	}
	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{AuthKeyIDHex: keyHex, AuthKey: key, UserID: 42, KeyType: mtp.AuthKeyTypePerm})
	if err != nil {
		t.Fatalf("register session: %v", err)
	}
	c1 := createConnectionState(context.Background(), 1, stubWire{}, 8)
	c2 := createConnectionState(context.Background(), 2, stubWire{}, 8)
	d.claimSession(c1, sess, 21)
	d.claimSession(c2, sess, 22)
	calls := 0
	d.onSessionOffline = func(int64, [8]byte, int64, bool) { calls++ }
	if n := d.bindSessionUser(0, keyHex, -1); n != 2 {
		t.Fatalf("unbind all bound %d conns, want 2", n)
	}
	if got := d.onlineUserIDsForCandidates([]int64{42}, 0); len(got) != 0 {
		t.Fatalf("conns still indexed after wildcard unbind: %v", got)
	}
	d.OnClose(c1)
	d.OnClose(c2)
	if calls != 0 {
		t.Fatalf("unbound closes reported offline %d times", calls)
	}
}
