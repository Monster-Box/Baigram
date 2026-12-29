package rpc

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

// randomPhoneSuffix 测试手机号后缀, 避免并发撞号
func randomPhoneSuffix(t *testing.T) int64 {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return int64(binary.LittleEndian.Uint32(b[:]) % 100000000)
}

func openTestStore(t *testing.T) *database.Store {
	t.Helper()
	st, err := database.Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func newTestUser(t *testing.T, st *database.Store, tag string) *database.User {
	t.Helper()
	ctx := context.Background()
	phone := fmt.Sprintf("+86188%08d", randomPhoneSuffix(t))
	u, err := st.CreateUser(ctx, phone, "Pin"+tag, "")
	if err != nil {
		t.Fatalf("create user %s: %v", tag, err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE owner_id=? OR peer_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM message_pins WHERE owner_id=? OR peer_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_contacts WHERE owner_id=? OR contact_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_avatars WHERE owner_id=? OR target_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM birthday_suggestions WHERE owner_id=? OR target_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM photos WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_cards WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM geo_points WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM venues WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_state WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_privacy WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_updates WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM dialog_read WHERE owner_id=? OR peer_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM dialog_meta WHERE owner_id=? OR peer_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM chat_history_ttl WHERE user_a=? OR user_b=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_dialog_filters WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_global_privacy WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_dialog_settings WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM message_hidden WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM call_ratings WHERE user_id=? OR peer_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM call_records WHERE caller_id=? OR callee_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_saved_wallpapers WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM custom_wallpapers WHERE creator_user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM chat_wallpapers WHERE owner_id=? OR peer_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	return u
}

func testSession(userID int64) *mtp.Session {
	sess := &mtp.Session{}
	sess.SetUserID(userID)
	return sess
}

func callRPCAsWire(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, []byte) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	out, err := d.table.Serve(withRPCSession(context.Background(), sess), taken)
	if err != nil {
		t.Fatalf("serve: %v", err)
	}
	var wire bin.Buffer
	if err := taken.Mark().PutRes(&wire, out); err != nil {
		t.Fatalf("encode response: %v", err)
	}
	return out, wire.Buf
}

func callRPCAsErr(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, error) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	return d.table.Serve(withRPCSession(context.Background(), sess), taken)
}

func requireRPCError(t *testing.T, err error, want string) {
	t.Helper()
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) {
		t.Fatalf("error=%v, want rpc error %s", err, want)
	}
	if rpcErr.Message != want {
		t.Fatalf("error=%s, want %s", rpcErr.Message, want)
	}
}

func findPinUpdates(t *testing.T, updates []tg.UpdateClass) (*tg.UpdatePinnedMessages, *tg.MessageService) {
	t.Helper()
	var pin *tg.UpdatePinnedMessages
	var svc *tg.MessageService
	for _, u := range updates {
		switch v := u.(type) {
		case *tg.UpdatePinnedMessages:
			pin = v
		case *tg.UpdateNewMessage:
			if s, ok := v.Message.(*tg.MessageService); ok {
				svc = s
			}
		}
	}
	return pin, svc
}

func TestPinMessageShared(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	msg, err := st.SendMessage(ctx, alice.ID, bob.ID, "pin target", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}

	var pushes []bin.Object
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, obj)
		return 1
	})

	out, wire := callRPCAsWire(t, d, testSession(alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(msg.ID),
	})
	obj, err := layerx.Get(&bin.Buffer{Buf: wire}, layerx.L228)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	decoded, ok := obj.(*tg.Updates)
	if !ok {
		t.Fatalf("decoded response is %T", obj)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("updatePinnedMessage returned %T", out)
	}
	pin, svc := findPinUpdates(t, updates.Updates)
	if pin == nil || !pin.Pinned {
		t.Fatalf("missing pinned update: %+v", updates.Updates)
	}
	if svc == nil {
		t.Fatalf("missing pin service message: %+v", updates.Updates)
	}
	if _, ok := svc.Action.(*tg.MessageActionPinMessage); !ok {
		t.Fatalf("service action=%T", svc.Action)
	}
	reply, ok := svc.GetReplyTo()
	if !ok {
		t.Fatal("service message missing reply_to")
	}
	if rh, ok := reply.(*tg.MessageReplyHeader); !ok || rh.ReplyToMsgID != int(msg.ID) {
		t.Fatalf("service reply_to=%+v, want %d", reply, msg.ID)
	}
	if !svc.Out {
		t.Fatal("pinner's service message should be outgoing")
	}
	if _, wireSvc := findPinUpdates(t, decoded.Updates); wireSvc == nil {
		t.Fatalf("service message missing after wire round trip: %+v", decoded.Updates)
	}
	if len(pushes) == 0 {
		t.Fatal("peer received no push")
	}
	var pushWire bin.Buffer
	if err := layerx.Put(&pushWire, layerx.L228, pushes[0]); err != nil {
		t.Fatalf("encode peer push: %v", err)
	}
	pushObj, err := layerx.Get(&bin.Buffer{Buf: pushWire.Buf}, layerx.L228)
	if err != nil {
		t.Fatalf("decode peer push: %v", err)
	}
	pushUpd, ok := pushObj.(*tg.Updates)
	if !ok {
		t.Fatalf("peer push decoded as %T", pushObj)
	}
	pushPin, pushSvc := findPinUpdates(t, pushUpd.Updates)
	if pushPin == nil || !pushPin.Pinned || pushSvc == nil {
		t.Fatalf("peer push missing pin/service: %+v", pushUpd.Updates)
	}
	if pushSvc.Out {
		t.Fatal("peer push service message should be incoming")
	}
	var wire232 bin.Buffer
	if err := layerx.Put(&wire232, layerx.L232, pushes[0]); err != nil {
		t.Fatalf("encode peer push at L232: %v", err)
	}
	obj232, err := layerx.Get(&bin.Buffer{Buf: wire232.Buf}, layerx.L232)
	if err != nil {
		t.Fatalf("decode peer push at L232: %v", err)
	}
	upd232, ok := obj232.(*tg.Updates)
	if !ok {
		t.Fatalf("L232 push decoded as %T", obj232)
	}
	if pin232, svc232 := findPinUpdates(t, upd232.Updates); pin232 == nil || svc232 == nil {
		t.Fatalf("L232 push missing pin/service: %+v", upd232.Updates)
	}

	if top, err := st.TopPinnedMessageID(ctx, alice.ID, bob.ID); err != nil || top != msg.ID {
		t.Fatalf("alice pin=%d err=%v, want %d", top, err, msg.ID)
	}
	if top, err := st.TopPinnedMessageID(ctx, bob.ID, alice.ID); err != nil || top != msg.ID {
		t.Fatalf("bob pin=%d err=%v, want %d", top, err, msg.ID)
	}
	fullOut := callRPCAs(t, d, testSession(bob.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash},
	})
	full, ok := fullOut.(*tg.UsersUserFull)
	if !ok {
		t.Fatalf("getFullUser returned %T", fullOut)
	}
	if full.FullUser.PinnedMsgID != int(msg.ID) {
		t.Fatalf("userFull.pinned_msg_id=%d, want %d", full.FullUser.PinnedMsgID, msg.ID)
	}

	unpin := &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(msg.ID),
	}
	unpin.SetUnpin(true)
	out = callRPCAs(t, d, testSession(alice.ID), unpin)
	updates, ok = out.(*tg.Updates)
	if !ok {
		t.Fatalf("unpin returned %T", out)
	}
	pin, _ = findPinUpdates(t, updates.Updates)
	if pin == nil || pin.Pinned {
		t.Fatalf("missing unpinned update: %+v", updates.Updates)
	}
	if top, _ := st.TopPinnedMessageID(ctx, alice.ID, bob.ID); top != 0 {
		t.Fatalf("alice still pinned %d", top)
	}
	if top, _ := st.TopPinnedMessageID(ctx, bob.ID, alice.ID); top != 0 {
		t.Fatalf("bob still pinned %d", top)
	}
}

func TestPinMessageOneside(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	msg, err := st.SendMessage(ctx, alice.ID, bob.ID, "local pin", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}

	req := &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(msg.ID),
	}
	req.SetPmOneside(true)
	out := callRPCAs(t, d, testSession(alice.ID), req)
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("updatePinnedMessage returned %T", out)
	}
	pin, svc := findPinUpdates(t, updates.Updates)
	if pin == nil || !pin.Pinned {
		t.Fatalf("missing pinned update: %+v", updates.Updates)
	}
	if svc != nil {
		t.Fatal("one-sided pin must not create a service message")
	}

	if top, _ := st.TopPinnedMessageID(ctx, alice.ID, bob.ID); top != msg.ID {
		t.Fatalf("alice pin=%d, want %d", top, msg.ID)
	}
	if top, _ := st.TopPinnedMessageID(ctx, bob.ID, alice.ID); top != 0 {
		t.Fatalf("bob saw one-sided pin %d", top)
	}
	fullOut := callRPCAs(t, d, testSession(bob.ID), &tg.UsersGetFullUserRequest{
		ID: &tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash},
	})
	if full, ok := fullOut.(*tg.UsersUserFull); !ok || full.FullUser.PinnedMsgID != 0 {
		t.Fatalf("bob userFull leaked one-sided pin: %#v", fullOut)
	}
	var count int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE from_id IN (?,?) AND to_id IN (?,?)`,
		alice.ID, bob.ID, alice.ID, bob.ID).Scan(&count); err != nil {
		t.Fatalf("count messages: %v", err)
	}
	if count != 1 {
		t.Fatalf("messages=%d, want 1 (no service bubble)", count)
	}
}

func TestPinMessageCrossUserDenied(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	msg, err := st.SendMessage(ctx, alice.ID, bob.ID, "private", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}

	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(msg.ID),
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1},
		ID:   int(msg.ID),
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	out := callRPCAs(t, d, testSession(carol.ID), &tg.MessagesGetMessagesRequest{
		ID: []tg.InputMessageClass{&tg.InputMessageID{ID: int(msg.ID)}},
	})
	fetched, ok := out.(*tg.MessagesMessages)
	if !ok {
		t.Fatalf("getMessages returned %T", out)
	}
	if len(fetched.Messages) != 1 {
		t.Fatalf("cross-user getMessages returned %d messages", len(fetched.Messages))
	}
	if _, ok := fetched.Messages[0].(*tg.MessageEmpty); !ok {
		t.Fatalf("cross-user getMessages leaked real message: %T", fetched.Messages[0])
	}
}

func TestUnpinAllMessages(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	first, err := st.SendMessage(ctx, alice.ID, bob.ID, "one", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	second, err := st.SendMessage(ctx, alice.ID, bob.ID, "two", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	for _, id := range []int64{first.ID, second.ID} {
		callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
			Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
			ID:   int(id),
		})
	}

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUnpinAllMessagesRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
	})
	if _, ok := out.(*tg.MessagesAffectedHistory); !ok {
		t.Fatalf("unpinAllMessages returned %T", out)
	}
	if top, _ := st.TopPinnedMessageID(ctx, alice.ID, bob.ID); top != 0 {
		t.Fatalf("alice still pinned %d", top)
	}
	if top, _ := st.TopPinnedMessageID(ctx, bob.ID, alice.ID); top != second.ID {
		t.Fatalf("bob's own pins changed to %d", top)
	}
}

func searchMessages(t *testing.T, out layerx.Out) []tg.MessageClass {
	t.Helper()
	switch v := out.(type) {
	case *tg.MessagesMessages:
		return v.Messages
	case *tg.MessagesMessagesSlice:
		return v.Messages
	default:
		t.Fatalf("search returned %T", out)
		return nil
	}
}

func TestSearchPinnedFilter(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	carol := newTestUser(t, st, "C")
	first, err := st.SendMessage(ctx, alice.ID, bob.ID, "first", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}
	second, err := st.SendMessage(ctx, alice.ID, bob.ID, "second", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}

	searchPinned := func(userID int64, peer *database.User) []tg.MessageClass {
		return searchMessages(t, callRPCAs(t, d, testSession(userID), &tg.MessagesSearchRequest{
			Peer:   &tg.InputPeerUser{UserID: peer.ID, AccessHash: peer.AccessHash},
			Filter: &tg.InputMessagesFilterPinned{},
			Limit:  20,
		}))
	}

	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(second.ID),
	})
	for _, tc := range []struct {
		name   string
		userID int64
		peer   *database.User
	}{{"alice", alice.ID, bob}, {"bob", bob.ID, alice}} {
		got := searchPinned(tc.userID, tc.peer)
		if len(got) != 1 {
			t.Fatalf("%s pinned search returned %d messages", tc.name, len(got))
		}
		if msg, ok := got[0].(*tg.Message); !ok || msg.ID != int(second.ID) || !msg.Pinned {
			t.Fatalf("%s pinned search returned %#v", tc.name, got[0])
		}
	}

	unpin := &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(second.ID),
	}
	unpin.SetUnpin(true)
	callRPCAs(t, d, testSession(alice.ID), unpin)
	oneside := &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(first.ID),
	}
	oneside.SetPmOneside(true)
	callRPCAs(t, d, testSession(alice.ID), oneside)

	if got := searchPinned(bob.ID, alice); len(got) != 0 {
		t.Fatalf("bob sees one-sided pin in search: %#v", got)
	}
	got := searchPinned(alice.ID, bob)
	if len(got) != 1 {
		t.Fatalf("alice pinned search returned %d messages", len(got))
	}
	if msg, ok := got[0].(*tg.Message); !ok || msg.ID != int(first.ID) {
		t.Fatalf("alice pinned search returned %#v", got[0])
	}

	if got := searchPinned(carol.ID, bob); len(got) != 0 {
		t.Fatalf("carol pinned search leaked %d messages", len(got))
	}
}

func TestPinServiceMessagePts(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	ctx := context.Background()

	alice := newTestUser(t, st, "A")
	bob := newTestUser(t, st, "B")
	msg, err := st.SendMessage(ctx, alice.ID, bob.ID, "target", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("send message: %v", err)
	}

	pushedPts := map[int64]int{}
	pushedSvc := map[int64]*tg.MessageService{}
	d.SetPusher(func(userID int64, obj bin.Object) int {
		u, ok := obj.(*tg.Updates)
		if !ok {
			return 1
		}
		for _, x := range u.Updates {
			nm, ok := x.(*tg.UpdateNewMessage)
			if !ok {
				continue
			}
			if svc, ok := nm.Message.(*tg.MessageService); ok {
				pushedPts[userID] = nm.Pts
				pushedSvc[userID] = svc
			}
		}
		return 1
	})

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash},
		ID:   int(msg.ID),
	})
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("updatePinnedMessage returned %T", out)
	}
	alicePts, _, _, err := st.GetUserState(ctx, alice.ID)
	if err != nil {
		t.Fatalf("alice state: %v", err)
	}
	bobPts, _, _, err := st.GetUserState(ctx, bob.ID)
	if err != nil {
		t.Fatalf("bob state: %v", err)
	}

	var respPts int
	for _, x := range updates.Updates {
		if nm, ok := x.(*tg.UpdateNewMessage); ok {
			respPts = nm.Pts
		}
	}
	if respPts != alicePts {
		t.Fatalf("pinner service pts=%d, user_state pts=%d", respPts, alicePts)
	}
	if pushedPts[alice.ID] != alicePts {
		t.Fatalf("pinner push pts=%d, user_state pts=%d", pushedPts[alice.ID], alicePts)
	}
	if pushedPts[bob.ID] != bobPts {
		t.Fatalf("peer push pts=%d, user_state pts=%d", pushedPts[bob.ID], bobPts)
	}
	if pushedSvc[bob.ID] == nil || pushedSvc[bob.ID].Out {
		t.Fatalf("peer push service message missing or outgoing: %+v", pushedSvc[bob.ID])
	}

	diffOut := callRPCAs(t, d, testSession(bob.ID), &tg.UpdatesGetDifferenceRequest{
		Pts: bobPts - 1, Date: 0, Qts: 0,
	})
	diff, ok := diffOut.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", diffOut)
	}
	if len(diff.NewMessages) != 1 {
		t.Fatalf("difference new messages=%d, want 1", len(diff.NewMessages))
	}
	if _, ok := diff.NewMessages[0].(*tg.MessageService); !ok {
		t.Fatalf("difference returned %T, want MessageService", diff.NewMessages[0])
	}
}

func testEnv(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func testEnvInt(name string, fallback int) int {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func testStoreConfig() database.Config {
	return database.Config{
		MySQLHost:     testEnv("MYSQL_HOST", "127.0.0.1"),
		MySQLPort:     testEnvInt("MYSQL_PORT", 3306),
		MySQLUser:     testEnv("MYSQL_USER", "root"),
		MySQLPassword: os.Getenv("MYSQL_PASSWORD"),
		MySQLDatabase: testEnv("MYSQL_TEST_DATABASE", testEnv("MYSQL_DATABASE", "baigram_test")),
		RedisHost:     testEnv("REDIS_HOST", "127.0.0.1"),
		RedisPort:     testEnvInt("REDIS_PORT", 6380),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RedisDB:       testEnvInt("REDIS_DB", 9),
	}
}
