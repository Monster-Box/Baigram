package rpc

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func newPresenceDispatcher(t *testing.T, st *database.Store) *Dispatcher {
	t.Helper()
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetOnlineUsers(func(ids []int64, _ int) []int64 { return ids })
	ctx, cancel := context.WithCancel(context.Background())
	d.StartPresenceWorkers(ctx)
	t.Cleanup(func() {
		cancel()
		d.Close()
	})
	return d
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func onlineStatusPushes(objects []bin.Object) int {
	n := 0
	for _, obj := range objects {
		updates, ok := obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, u := range updates.Updates {
			if st, ok := u.(*tg.UpdateUserStatus); ok {
				if _, online := st.Status.(*tg.UserStatusOnline); online {
					n++
				}
			}
		}
	}
	return n
}

func TestPresenceMultiSessionAggregation(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PA")
	bob := newTestUser(t, st, "PB")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	d.SetPusher(func(int64, bin.Object) int { return 1 })

	sessA := authorizedTestSession(t, d, alice.ID)
	sessB := authorizedTestSession(t, d, alice.ID)
	callRPCAs(t, d, sessA, &tg.AccountUpdateStatusRequest{Offline: false})
	callRPCAs(t, d, sessB, &tg.AccountUpdateStatusRequest{Offline: false})
	if _, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusOnline); !ok {
		t.Fatalf("two online sessions render %T", userStatusOf(t, d, bob, alice))
	}

	callRPCAs(t, d, sessA, &tg.AccountUpdateStatusRequest{Offline: true})
	if _, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusOnline); !ok {
		t.Fatalf("one device offline must keep other session online, got %T", userStatusOf(t, d, bob, alice))
	}

	callRPCAs(t, d, sessB, &tg.AccountUpdateStatusRequest{Offline: true})
	off, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusOffline)
	if !ok || off.WasOnline <= 0 {
		t.Fatalf("all sessions offline render %T", userStatusOf(t, d, bob, alice))
	}
}

func TestPresenceSessionOfflineGraceAndLastSeen(t *testing.T) {
	oldGrace := offlineAnnounceGrace
	offlineAnnounceGrace = 30 * time.Millisecond
	t.Cleanup(func() { offlineAnnounceGrace = oldGrace })

	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PGA")
	bob := newTestUser(t, st, "PGB")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	var mu sync.Mutex
	var peerPushes []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID == bob.ID {
			mu.Lock()
			peerPushes = append(peerPushes, obj)
			mu.Unlock()
		}
		return 1
	})

	disconnectedAt := int(time.Now().Unix()) - 10
	d.sessionOfflineAt(alice.ID, [8]byte{1}, 7, true, disconnectedAt)

	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		if len(peerPushes) == 0 {
			return false
		}
		updates, ok := peerPushes[len(peerPushes)-1].(*tg.Updates)
		if !ok || len(updates.Updates) == 0 {
			return false
		}
		upd, ok := updates.Updates[0].(*tg.UpdateUserStatus)
		if !ok {
			return false
		}
		off, ok := upd.Status.(*tg.UserStatusOffline)
		return ok && off.WasOnline == disconnectedAt
	})

	waitForCondition(t, 2*time.Second, func() bool {
		var lastSeen int64
		if err := st.DB.QueryRowContext(context.Background(), `SELECT last_seen_at FROM users WHERE id=?`, alice.ID).Scan(&lastSeen); err != nil {
			return false
		}
		return lastSeen == int64(disconnectedAt)
	})
}

func TestPresenceReconnectCancelsOfflineAnnounce(t *testing.T) {
	oldGrace := offlineAnnounceGrace
	offlineAnnounceGrace = 50 * time.Millisecond
	t.Cleanup(func() { offlineAnnounceGrace = oldGrace })

	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PRC")
	bob := newTestUser(t, st, "PRD")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	var mu sync.Mutex
	pushed := 0
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID != bob.ID {
			return 1
		}
		if updates, ok := obj.(*tg.Updates); ok {
			for _, u := range updates.Updates {
				if st, ok := u.(*tg.UpdateUserStatus); ok {
					if _, offline := st.Status.(*tg.UserStatusOffline); offline {
						mu.Lock()
						pushed++
						mu.Unlock()
					}
				}
			}
		}
		return 1
	})

	d.SessionOffline(alice.ID, [8]byte{2}, 8, true)
	d.UserConnected(alice.ID)
	time.Sleep(120 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if pushed != 0 {
		t.Fatalf("offline pushed %d times after reconnect within grace", pushed)
	}
}

func TestPresenceSweeperExpiresOnline(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PSW")
	bob := newTestUser(t, st, "PSX")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	var mu sync.Mutex
	var peerPushes []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID == bob.ID {
			mu.Lock()
			peerPushes = append(peerPushes, obj)
			mu.Unlock()
		}
		return 1
	})

	expiredKey := presenceSessionKey{rawAuthKeyID: [8]byte{9}, sessionID: 5}
	d.presence.setSessionStatus(expiredKey, alice.ID, userStatus{Kind: presenceOnline, Expires: 100, WasOnline: 100})
	d.sweepExpiredPresence(context.Background())
	if _, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusOffline); !ok {
		t.Fatalf("expired session status %T, want offline", userStatusOf(t, d, bob, alice))
	}
	mu.Lock()
	if len(peerPushes) == 0 {
		mu.Unlock()
		t.Fatal("expired online status was not pushed to peer")
	}
	before := len(peerPushes)
	mu.Unlock()

	activeKey := presenceSessionKey{rawAuthKeyID: [8]byte{10}, sessionID: 6}
	d.presence.setSessionStatus(activeKey, alice.ID, userStatus{Kind: presenceOnline, Expires: int(time.Now().Unix()) + 300, WasOnline: int(time.Now().Unix())})
	d.presence.setSessionStatus(expiredKey, alice.ID, userStatus{Kind: presenceOnline, Expires: 100, WasOnline: 100})
	d.sweepExpiredPresence(context.Background())
	if _, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusOnline); !ok {
		t.Fatalf("unexpired session should keep user online, got %T", userStatusOf(t, d, bob, alice))
	}
	mu.Lock()
	after := len(peerPushes)
	mu.Unlock()
	if after != before {
		t.Fatalf("offline pushed %d times while another session stayed online", after-before)
	}
}

func TestOrdinaryRPCDoesNotAnnounceOnline(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PAA")
	bob := newTestUser(t, st, "PAB")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	callRPCAs(t, d, authorizedTestSession(t, d, bob.ID), &tg.AccountUpdateStatusRequest{Offline: false})

	var mu sync.Mutex
	var pushesToBob []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID == bob.ID {
			mu.Lock()
			pushesToBob = append(pushesToBob, obj)
			mu.Unlock()
		}
		return 1
	})

	sess := authorizedTestSession(t, d, alice.ID)
	callHandle(t, d, sess, layerx.SymUsersGetUsers, &tg.UsersGetUsersRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash}},
	})
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	online := onlineStatusPushes(pushesToBob)
	mu.Unlock()
	if online != 0 {
		t.Fatalf("ordinary RPC announced online %d times", online)
	}
	if status, ok := d.presence.statusFor(alice.ID, int(time.Now().Unix())); ok {
		t.Fatalf("ordinary RPC created presence entry: %+v", status)
	}
}

func TestConnectedSessionWithoutPresenceNotOnline(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PCA")
	bob := newTestUser(t, st, "PCB")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	d.SetLiveConn(func(userID int64) bool { return userID == bob.ID })
	if _, ok := userStatusOf(t, d, alice, bob).(*tg.UserStatusOnline); ok {
		t.Fatal("live connection without explicit status rendered online")
	}

	var sessMu sync.Mutex
	var sessionPushes []bin.Object
	d.SetSessionPusher(func(userID int64, authKeyHex string, sessionID int64, obj bin.Object) int {
		sessMu.Lock()
		sessionPushes = append(sessionPushes, obj)
		sessMu.Unlock()
		return 1
	})
	aliceSess := authorizedTestSession(t, d, alice.ID)
	ctx := withRPCSession(withPresenceSession(context.Background(), aliceSess, &mtp.Envelope{SessionID: 21}), aliceSess)
	d.pushOnlinePeerStatusesToCurrentSession(ctx, alice.ID)
	sessMu.Lock()
	defer sessMu.Unlock()
	for _, obj := range sessionPushes {
		ups, ok := obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, u := range ups.Updates {
			st, ok := u.(*tg.UpdateUserStatus)
			if !ok || st.UserID != bob.ID {
				continue
			}
			if _, online := st.Status.(*tg.UserStatusOnline); online {
				t.Fatalf("connected session without presence pushed as online: %#v", ups)
			}
		}
	}
}

func TestPresenceLoginBindsConnUser(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	user := newTestUser(t, st, "PLB")
	sess := authorizedTestSession(t, d, user.ID)
	keyHex := normalizeKeyHex(sess.AuthKey.AuthKeyIDHex())

	var gotUser int64
	var gotKey string
	var gotSession int64
	calls := 0
	d.SetSessionUserBinder(func(userID int64, authKeyHex string, sessionID int64) int {
		calls++
		gotUser, gotKey, gotSession = userID, authKeyHex, sessionID
		return 1
	})

	ctx := withRPCSession(context.Background(), sess)
	ctx = withPresenceSession(ctx, sess, &mtp.Envelope{SessionID: 55})
	if err := d.bindSessionUser(ctx, st, user, false); err != nil {
		t.Fatalf("bindSessionUser: %v", err)
	}
	if calls == 0 || gotUser != user.ID || gotKey != keyHex || gotSession != 55 {
		t.Fatalf("binder calls=%d user=%d key=%q session=%d, want %d %q 55", calls, gotUser, gotKey, gotSession, user.ID, keyHex)
	}
}

func TestPresenceSameAuthKeyDifferentSessions(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	user := newTestUser(t, st, "PSD")
	sess := authorizedTestSession(t, d, user.ID)
	ctx1 := withRPCSession(withPresenceSession(context.Background(), sess, &mtp.Envelope{SessionID: 1}), sess)
	ctx2 := withRPCSession(withPresenceSession(context.Background(), sess, &mtp.Envelope{SessionID: 2}), sess)

	d.setPresenceFromContext(ctx1, st, user.ID, false, presencePersistAsync)
	d.setPresenceFromContext(ctx2, st, user.ID, false, presencePersistAsync)
	status, ok := d.presence.statusFor(user.ID, int(time.Now().Unix()))
	if !ok || status.Kind != presenceOnline {
		t.Fatalf("two sessions status=%+v ok=%v", status, ok)
	}
	d.setPresenceFromContext(ctx1, st, user.ID, true, presencePersistAsync)
	status, ok = d.presence.statusFor(user.ID, int(time.Now().Unix()))
	if !ok || status.Kind != presenceOnline {
		t.Fatalf("session1 offline affected session2: %+v ok=%v", status, ok)
	}
	d.setPresenceFromContext(ctx2, st, user.ID, true, presencePersistAsync)
	status, ok = d.presence.statusFor(user.ID, int(time.Now().Unix()))
	if !ok || status.Kind != presenceOffline {
		t.Fatalf("both sessions offline status=%+v ok=%v", status, ok)
	}
}

func TestPresenceOnlineUsersFilter(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "POF")
	bob := newTestUser(t, st, "POG")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	var mu sync.Mutex
	pushes := 0
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID == bob.ID {
			mu.Lock()
			pushes++
			mu.Unlock()
		}
		return 1
	})
	d.SetOnlineUsers(func([]int64, int) []int64 { return nil })
	callRPCAs(t, d, authorizedTestSession(t, d, alice.ID), &tg.AccountUpdateStatusRequest{Offline: false})
	mu.Lock()
	got := pushes
	mu.Unlock()
	if got != 0 {
		t.Fatalf("offline peer received %d presence pushes", got)
	}
}

func TestPresencePrivacyRefreshUsesExactWasOnline(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PPU")
	bob := newTestUser(t, st, "PPV")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	var mu sync.Mutex
	var bobPushes []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID == bob.ID {
			mu.Lock()
			bobPushes = append(bobPushes, obj)
			mu.Unlock()
		}
		return 1
	})
	oldLastSeen := time.Now().Unix() - 20*24*3600
	if _, err := st.DB.ExecContext(context.Background(), `UPDATE users SET last_seen_at=? WHERE id=?`, oldLastSeen, alice.ID); err != nil {
		t.Fatalf("seed old last seen: %v", err)
	}
	sess := authorizedTestSession(t, d, alice.ID)
	ctx := withRPCSession(withPresenceSession(context.Background(), sess, &mtp.Envelope{SessionID: 3}), sess)
	d.setPresenceFromContext(ctx, st, alice.ID, false, presencePersistAsync)
	if err := st.SetPrivacyRules(context.Background(), alice.ID, database.PrivacyKeyStatusTimestamp, []database.PrivacyRule{{Kind: database.PrivacyDisallowAll}}); err != nil {
		t.Fatalf("set privacy: %v", err)
	}
	d.invalidatePrivacy(alice.ID)
	d.pushStatusPrivacyRefresh(context.Background(), st, alice.ID)
	mu.Lock()
	defer mu.Unlock()
	if len(bobPushes) == 0 {
		t.Fatal("no privacy refresh push")
	}
	upd, ok := bobPushes[len(bobPushes)-1].(*tg.Updates)
	if !ok || len(upd.Updates) == 0 {
		t.Fatalf("push %#v", bobPushes[len(bobPushes)-1])
	}
	stUpd, ok := upd.Updates[0].(*tg.UpdateUserStatus)
	if !ok {
		t.Fatalf("update %T", upd.Updates[0])
	}
	if _, ok := stUpd.Status.(*tg.UserStatusRecently); !ok {
		t.Fatalf("hidden coarse status %T, want recently", stUpd.Status)
	}
}

func TestPresenceTrackerBoundsSessions(t *testing.T) {
	p := newPresenceTracker()
	for i := 0; i < presenceMaxSessionsPerUser+10; i++ {
		p.setSessionStatus(presenceSessionKey{sessionID: int64(i + 1)}, 7, userStatus{Kind: presenceOffline, WasOnline: 1})
	}
	p.mu.RLock()
	count := len(p.byUser[7])
	p.mu.RUnlock()
	if count > presenceMaxSessionsPerUser {
		t.Fatalf("tracker kept %d sessions, cap %d", count, presenceMaxSessionsPerUser)
	}
	onlineKey := presenceSessionKey{sessionID: 999}
	p.setSessionStatus(onlineKey, 7, userStatus{Kind: presenceOnline, Expires: int(time.Now().Unix()) + 300, WasOnline: int(time.Now().Unix())})
	p.mu.RLock()
	_, kept := p.bySession[onlineKey]
	p.mu.RUnlock()
	if !kept {
		t.Fatal("online session evicted")
	}
}

func TestUpdateLastSeenMonotonic(t *testing.T) {
	st := openTestStore(t)
	user := newTestUser(t, st, "PMS")
	ctx := context.Background()
	if err := st.UpdateLastSeen(ctx, user.ID, 2000); err != nil {
		t.Fatalf("update last seen: %v", err)
	}
	if err := st.UpdateLastSeen(ctx, user.ID, 1000); err != nil {
		t.Fatalf("update older last seen: %v", err)
	}
	if err := st.UpdateLastSeenBatch(ctx, []database.LastSeenUpdate{{UserID: user.ID, LastSeenAt: 1500}}); err != nil {
		t.Fatalf("batch update last seen: %v", err)
	}
	var got int64
	if err := st.DB.QueryRowContext(ctx, `SELECT last_seen_at FROM users WHERE id=?`, user.ID).Scan(&got); err != nil {
		t.Fatalf("query last_seen: %v", err)
	}
	if got != 2000 {
		t.Fatalf("last_seen=%d, want 2000", got)
	}
}

func TestPrivacyCacheRejectsStaleWrite(t *testing.T) {
	c := newPrivacyRulesCache()
	c.mu.Lock()
	gen := c.version[11]
	c.mu.Unlock()
	c.invalidate(11)
	c.storeIfCurrent(11, gen, map[string][]database.PrivacyRule{
		database.PrivacyKeyStatusTimestamp: {{Kind: database.PrivacyDisallowAll}},
	})
	c.mu.Lock()
	_, exists := c.items[11]
	c.mu.Unlock()
	if exists {
		t.Fatal("stale privacy rules were written after invalidation")
	}
}

func TestLogoutClearsPresenceAndBroadcastsOffline(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	mgr := mtp.NewSessionManager()
	d.SetSessions(mgr)
	alice := newTestUser(t, st, "PLO")
	bob := newTestUser(t, st, "PLP")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	sess, _ := testAuthSession(t, st, mgr, alice.ID, 0x71)
	var mu sync.Mutex
	var bobPushes []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID == bob.ID {
			mu.Lock()
			bobPushes = append(bobPushes, obj)
			mu.Unlock()
		}
		return 1
	})
	var unbindCalls int
	d.SetSessionUserBinder(func(userID int64, authKeyHex string, sessionID int64) int {
		if userID == 0 {
			unbindCalls++
		}
		return 1
	})

	callRPCAs(t, d, sess, &tg.AccountUpdateStatusRequest{Offline: false})
	if _, err := callRPCAsErr(t, d, sess, &tg.AuthLogOutRequest{}); err != nil {
		t.Fatalf("auth.logOut: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bobPushes) == 0 {
		t.Fatal("logout did not push status to peer")
	}
	upd, ok := bobPushes[len(bobPushes)-1].(*tg.Updates)
	if !ok || len(upd.Updates) == 0 {
		t.Fatalf("last push %#v", bobPushes[len(bobPushes)-1])
	}
	status, ok := upd.Updates[0].(*tg.UpdateUserStatus)
	if !ok {
		t.Fatalf("update %T", upd.Updates[0])
	}
	if _, ok := status.Status.(*tg.UserStatusOffline); !ok {
		t.Fatalf("logout status %T, want offline", status.Status)
	}
	if unbindCalls == 0 {
		t.Fatal("logout did not unbind connection user")
	}
	var lastSeen int64
	if err := st.DB.QueryRowContext(context.Background(), `SELECT last_seen_at FROM users WHERE id=?`, alice.ID).Scan(&lastSeen); err != nil {
		t.Fatalf("query last_seen: %v", err)
	}
	if lastSeen <= 0 {
		t.Fatal("logout did not persist last_seen_at")
	}
}

func TestAfterTempKeyBoundSyncsPresence(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	user := newTestUser(t, st, "PTK")
	sess := authorizedTestSession(t, d, user.ID)

	var gotUser int64
	var gotKey string
	var gotSession int64
	d.SetSessionUserBinder(func(userID int64, authKeyHex string, sessionID int64) int {
		gotUser, gotKey, gotSession = userID, authKeyHex, sessionID
		return 1
	})
	d.SetSessionPusher(func(int64, string, int64, bin.Object) int { return 1 })
	ctx := withRPCSession(withPresenceSession(context.Background(), sess, &mtp.Envelope{SessionID: 9}), sess)
	d.afterTempKeyBound(ctx, sess)
	if gotUser != user.ID || gotKey != normalizeKeyHex(sess.AuthKey.AuthKeyIDHex()) || gotSession != 9 {
		t.Fatalf("binder user=%d key=%q session=%d", gotUser, gotKey, gotSession)
	}
	status, ok := d.presence.statusFor(user.ID, int(time.Now().Unix()))
	if !ok || status.Kind != presenceOnline {
		t.Fatalf("temp bound session not announced online: %+v ok=%v", status, ok)
	}
}

func TestFlushLastSeenFailureRequeuesWithBackoff(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	badDB, err := sql.Open("mysql", "root@tcp(127.0.0.1:1)/baigram_test?timeout=100ms")
	if err != nil {
		t.Fatalf("open bad db: %v", err)
	}
	_ = badDB.Close()
	d.store = &database.Store{DB: badDB}

	d.lastSeenMu.Lock()
	d.lastSeenPending[5] = 1234
	d.lastSeenMu.Unlock()
	d.flushLastSeen()

	d.lastSeenMu.Lock()
	defer d.lastSeenMu.Unlock()
	if d.lastSeenPending[5] != 1234 {
		t.Fatalf("after failure pending=%v, want 1234 requeued", d.lastSeenPending)
	}
	if !time.Now().Before(d.lastSeenFailUntil) {
		t.Fatalf("failUntil=%v, want future backoff", d.lastSeenFailUntil)
	}
}

func TestHandleUpdateStatusOfflineNotOverriddenByRPC(t *testing.T) {
	st := openTestStore(t)
	d := newPresenceDispatcher(t, st)
	alice := newTestUser(t, st, "PUO")
	bob := newTestUser(t, st, "PUP")
	if _, err := st.SendMessage(context.Background(), alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}
	var mu sync.Mutex
	var bobPushes []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		if userID == bob.ID {
			mu.Lock()
			bobPushes = append(bobPushes, obj)
			mu.Unlock()
		}
		return 1
	})
	sess := authorizedTestSession(t, d, alice.ID)
	callWithSession := func(sym layerx.Sym, req bin.Object, msgID int64) {
		t.Helper()
		ctor, ok := layerx.Ctor(layerx.L228, sym)
		if !ok {
			t.Fatalf("no ctor for %s", layerx.SymName(sym))
		}
		var b bin.Buffer
		if err := req.Encode(&b); err != nil {
			t.Fatalf("encode: %v", err)
		}
		if _, err := d.Handle(context.Background(), sess, &mtp.Envelope{SessionID: 8}, msgID, ctor, b.Buf); err != nil {
			t.Fatalf("handle: %v", err)
		}
	}
	callWithSession(layerx.SymAccountUpdateStatus, &tg.AccountUpdateStatusRequest{Offline: true}, 1)
	callWithSession(layerx.SymUsersGetUsers, &tg.UsersGetUsersRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash}},
	}, 2)
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(bobPushes) == 0 {
		t.Fatal("no offline push")
	}
	for _, obj := range bobPushes {
		updates, ok := obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, u := range updates.Updates {
			if st, ok := u.(*tg.UpdateUserStatus); ok {
				if _, online := st.Status.(*tg.UserStatusOnline); online {
					t.Fatalf("offline user flipped online after ordinary RPC: %#v", updates)
				}
			}
		}
	}
	if status, ok := d.presence.statusFor(alice.ID, int(time.Now().Unix())); !ok || status.Kind != presenceOffline {
		t.Fatalf("presence after ordinary RPC = %+v ok=%v, want offline", status, ok)
	}
}

func TestPresenceTrackerBoundsOnlineSessions(t *testing.T) {
	p := newPresenceTracker()
	now := int(time.Now().Unix())
	for i := 0; i < presenceMaxSessionsPerUser+5; i++ {
		p.setSessionStatus(presenceSessionKey{sessionID: int64(i + 1)}, 8, userStatus{Kind: presenceOnline, Expires: now + 300, WasOnline: now})
	}
	p.mu.RLock()
	count := len(p.byUser[8])
	p.mu.RUnlock()
	if count > presenceMaxSessionsPerUser {
		t.Fatalf("tracker kept %d online sessions, cap %d", count, presenceMaxSessionsPerUser)
	}
	if count == 0 {
		t.Fatal("all online sessions evicted")
	}
}

func TestFlushLastSeenFinalBypassesBackoff(t *testing.T) {
	st := openTestStore(t)
	user := newTestUser(t, st, "PFB")
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.lastSeenMu.Lock()
	d.lastSeenPending[user.ID] = 4321
	d.lastSeenFailUntil = time.Now().Add(time.Hour)
	d.lastSeenMu.Unlock()
	d.flushLastSeen()
	var got int64
	if err := st.DB.QueryRowContext(context.Background(), `SELECT last_seen_at FROM users WHERE id=?`, user.ID).Scan(&got); err != nil {
		t.Fatalf("query: %v", err)
	}
	if got != 0 {
		t.Fatalf("backoff ignored: last_seen=%d", got)
	}
	d.flushLastSeenFinal()
	if err := st.DB.QueryRowContext(context.Background(), `SELECT last_seen_at FROM users WHERE id=?`, user.ID).Scan(&got); err != nil {
		t.Fatalf("query: %v", err)
	}
	if got != 4321 {
		t.Fatalf("final flush last_seen=%d, want 4321", got)
	}
}
