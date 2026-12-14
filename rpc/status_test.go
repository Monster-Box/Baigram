package rpc

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func userStatusOf(t *testing.T, d *Dispatcher, viewer, owner *database.User) tg.UserStatusClass {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewer.ID), &tg.UsersGetUsersRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: owner.ID, AccessHash: owner.AccessHash}},
	})
	vec, ok := out.(userVector)
	if !ok || len(vec) == 0 {
		t.Fatalf("getUsers returned %#v", out)
	}
	u, ok := vec[0].(*tg.User)
	if !ok {
		t.Fatalf("getUsers user is %T", vec[0])
	}
	return u.Status
}

func lastPushedStatus(t *testing.T, pushes map[int64][]bin.Object, userID int64) tg.UserStatusClass {
	t.Helper()
	objs := pushes[userID]
	if len(objs) == 0 {
		t.Fatalf("no push for user %d", userID)
	}
	upd, ok := objs[len(objs)-1].(*tg.Updates)
	if !ok {
		t.Fatalf("push is %T", objs[len(objs)-1])
	}
	for _, u := range upd.Updates {
		if v, ok := u.(*tg.UpdateUserStatus); ok {
			return v.Status
		}
	}
	t.Fatalf("push has no updateUserStatus: %#v", upd.Updates)
	return nil
}

func TestOnlineStatusPrivacy(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetOnlineUsers(func(ids []int64, _ int) []int64 { return ids })
	t.Cleanup(d.Close)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("send message: %v", err)
	}

	var mu sync.Mutex
	pushes := make(map[int64][]bin.Object)
	d.SetPusher(func(userID int64, obj bin.Object) int {
		mu.Lock()
		pushes[userID] = append(pushes[userID], obj)
		mu.Unlock()
		return 1
	})

	callRPCAs(t, d, testSession(alice.ID), &tg.AccountUpdateStatusRequest{Offline: false})
	if _, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusOnline); !ok {
		t.Fatalf("bob sees alice as %T, want online", userStatusOf(t, d, bob, alice))
	}

	callRPCAs(t, d, testSession(alice.ID), &tg.AccountUpdateStatusRequest{Offline: true})
	off, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusOffline)
	if !ok || off.WasOnline <= 0 {
		t.Fatalf("bob sees alice as %#v, want offline with timestamp", userStatusOf(t, d, bob, alice))
	}
	if pushed, ok := lastPushedStatus(t, pushes, bob.ID).(*tg.UserStatusOffline); !ok || pushed.WasOnline != off.WasOnline {
		t.Fatalf("bob push status=%#v, want offline %d", lastPushedStatus(t, pushes, bob.ID), off.WasOnline)
	}

	callRPCAs(t, d, testSession(alice.ID), &tg.AccountSetPrivacyRequest{
		Key:   &tg.InputPrivacyKeyStatusTimestamp{},
		Rules: []tg.InputPrivacyRuleClass{&tg.InputPrivacyValueDisallowAll{}},
	})
	if _, ok := lastPushedStatus(t, pushes, bob.ID).(*tg.UserStatusRecently); !ok {
		t.Fatalf("privacy refresh push=%#v, want recently", lastPushedStatus(t, pushes, bob.ID))
	}
	mu.Lock()
	pushes[bob.ID] = nil
	mu.Unlock()
	callRPCAs(t, d, testSession(alice.ID), &tg.AccountUpdateStatusRequest{Offline: true})

	if _, ok := userStatusOf(t, d, bob, alice).(*tg.UserStatusRecently); !ok {
		t.Fatalf("bob sees hidden status as %T, want recently", userStatusOf(t, d, bob, alice))
	}
	if _, ok := userStatusOf(t, d, alice, alice).(*tg.UserStatusOnline); !ok {
		t.Fatalf("self status is %T, want online", userStatusOf(t, d, alice, alice))
	}

	d.UserDisconnected(alice.ID)
	mu.Lock()
	hiddenPushes := append([]bin.Object(nil), pushes[bob.ID]...)
	mu.Unlock()
	if len(hiddenPushes) != 0 {
		t.Fatalf("hidden peer received %d exact status pushes: %#v", len(hiddenPushes), hiddenPushes)
	}
}

func TestUsersGetUsersVectorLayer(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)

	alice := newTestUser(t, st, "A")
	sess := authorizedTestSession(t, d, alice.ID)
	out := callHandle(t, d, sess, layerx.SymUsersGetUsers, &tg.UsersGetUsersRequest{
		ID: []tg.InputUserClass{&tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash}},
	})
	if len(out) <= 12 {
		t.Fatalf("short rpc result: %d bytes", len(out))
	}
	var b bin.Buffer
	b.Buf = out[12:]
	n, err := b.VectorHeader()
	if err != nil || n != 1 {
		t.Fatalf("vector header n=%d err=%v", n, err)
	}
	obj, err := layerx.Get(&b, layerx.L228)
	if err != nil {
		t.Fatalf("decode user at L228: %v", err)
	}
	u, ok := obj.(*tg.User)
	if !ok || u.ID != alice.ID {
		t.Fatalf("decoded user %#v, want id %d", obj, alice.ID)
	}
	if _, ok := u.Status.(*tg.UserStatusOnline); !ok {
		t.Fatalf("self status %T, want online", u.Status)
	}
}
