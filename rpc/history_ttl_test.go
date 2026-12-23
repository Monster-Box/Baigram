package rpc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

type capturedPush struct {
	userID int64
	obj    bin.Object
}

func ttlPeerUpdate(t *testing.T, updates []tg.UpdateClass) *tg.UpdatePeerHistoryTTL {
	t.Helper()
	var found *tg.UpdatePeerHistoryTTL
	for _, u := range updates {
		if v, ok := u.(*tg.UpdatePeerHistoryTTL); ok {
			found = v
		}
	}
	return found
}

func ttlServiceAction(t *testing.T, updates []tg.UpdateClass) *tg.MessageActionSetMessagesTTL {
	t.Helper()
	for _, u := range updates {
		nm, ok := u.(*tg.UpdateNewMessage)
		if !ok {
			continue
		}
		svc, ok := nm.Message.(*tg.MessageService)
		if !ok {
			continue
		}
		if action, ok := svc.Action.(*tg.MessageActionSetMessagesTTL); ok {
			return action
		}
	}
	return nil
}

func dialogTTLFor(t *testing.T, d *Dispatcher, viewerID int64, peer tg.InputPeerClass) (int, bool) {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewerID), &tg.MessagesGetPeerDialogsRequest{
		Peers: []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: peer}},
	})
	pd, ok := out.(*tg.MessagesPeerDialogs)
	if !ok {
		t.Fatalf("getPeerDialogs returned %T", out)
	}
	if len(pd.Dialogs) != 1 {
		t.Fatalf("dialogs=%d, want 1", len(pd.Dialogs))
	}
	dlg, ok := pd.Dialogs[0].(*tg.Dialog)
	if !ok {
		t.Fatalf("dialog is %T", pd.Dialogs[0])
	}
	return dlg.GetTTLPeriod()
}

func sendMsgAs(t *testing.T, d *Dispatcher, viewerID int64, peer tg.InputPeerClass, text string, randomID int64) *tg.Message {
	t.Helper()
	out := callRPCAs(t, d, testSession(viewerID), &tg.MessagesSendMessageRequest{
		Peer:     peer,
		Message:  text,
		RandomID: randomID,
	})
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("sent messages=%d, want 1", len(msgs))
	}
	return msgs[0]
}

func TestSetHistoryTTLSharedBetweenParticipants(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "TtlA")
	bob := newTestUser(t, st, "TtlB")
	ctx := context.Background()

	seed, err := st.SendMessage(ctx, alice.ID, bob.ID, "before ttl", int(time.Now().Unix()))
	if err != nil {
		t.Fatalf("seed message: %v", err)
	}

	// default conversation has no ttl
	if ttl, ok := dialogTTLFor(t, d, alice.ID, inputPeerOf(bob)); ok || ttl != 0 {
		t.Fatalf("initial alice dialog ttl=%d ok=%v, want unset", ttl, ok)
	}

	var pushes []capturedPush
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})

	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer:   inputPeerOf(bob),
		Period: 86400,
	})
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("setHistoryTTL returned %T", out)
	}
	if len(updates.Updates) != 2 {
		t.Fatalf("setHistoryTTL updates=%+v, want updatePeerHistoryTTL + service message", updates.Updates)
	}
	if len(updates.Users) == 0 {
		t.Fatal("setHistoryTTL users empty, want participants for service message")
	}
	peerUpd := ttlPeerUpdate(t, updates.Updates)
	if peerUpd == nil {
		t.Fatalf("missing updatePeerHistoryTTL: %+v", updates.Updates)
	}
	svcAction := ttlServiceAction(t, updates.Updates)
	if svcAction == nil || svcAction.Period != 86400 {
		t.Fatalf("missing messageActionSetMessagesTTL period=86400: %+v", updates.Updates)
	}
	if _, ok := svcAction.GetAutoSettingFrom(); ok {
		t.Fatalf("manual change must not set auto_setting_from: %+v", svcAction)
	}
	if pu, ok := peerUpd.Peer.(*tg.PeerUser); !ok || pu.UserID != bob.ID {
		t.Fatalf("updatePeerHistoryTTL peer=%#v, want bob", peerUpd.Peer)
	}
	if period, ok := peerUpd.GetTTLPeriod(); !ok || period != 86400 {
		t.Fatalf("updatePeerHistoryTTL period=%d ok=%v, want 86400", period, ok)
	}

	// both participants are pushed the update (caller sees peer=bob, bob sees peer=alice)
	pushed := map[int64]*tg.UpdatePeerHistoryTTL{}
	for _, p := range pushes {
		u, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		if upd := ttlPeerUpdate(t, u.Updates); upd != nil {
			pushed[p.userID] = upd
		}
	}
	if pushed[alice.ID] == nil || pushed[bob.ID] == nil {
		t.Fatalf("missing ttl pushes: %+v", pushed)
	}
	for _, p := range pushes {
		u, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		if act := ttlServiceAction(t, u.Updates); act == nil || act.Period != 86400 {
			t.Fatalf("push to user %d missing setMessagesTTL service message: %+v", p.userID, u.Updates)
		}
	}
	if pu, ok := pushed[bob.ID].Peer.(*tg.PeerUser); !ok || pu.UserID != alice.ID {
		t.Fatalf("bob push peer=%#v, want alice", pushed[bob.ID].Peer)
	}
	if period, ok := pushed[bob.ID].GetTTLPeriod(); !ok || period != 86400 {
		t.Fatalf("bob push period=%d ok=%v, want 86400", period, ok)
	}

	// both participants see the shared dialog ttl
	if ttl, ok := dialogTTLFor(t, d, alice.ID, inputPeerOf(bob)); !ok || ttl != 86400 {
		t.Fatalf("alice dialog ttl=%d ok=%v, want 86400", ttl, ok)
	}
	if ttl, ok := dialogTTLFor(t, d, bob.ID, inputPeerOf(alice)); !ok || ttl != 86400 {
		t.Fatalf("bob dialog ttl=%d ok=%v, want 86400", ttl, ok)
	}

	// getDialogs list also carries the shared ttl
	dlgOut := callRPCAs(t, d, testSession(bob.ID), &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{},
		Limit:      50,
	})
	dlgs, ok := dlgOut.(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned %T", dlgOut)
	}
	var listedTTL int
	for _, dc := range dlgs.Dialogs {
		dlg, ok := dc.(*tg.Dialog)
		if !ok {
			continue
		}
		if pu, ok := dlg.Peer.(*tg.PeerUser); ok && pu.UserID == alice.ID {
			if v, ok := dlg.GetTTLPeriod(); ok {
				listedTTL = v
			}
		}
	}
	if listedTTL != 86400 {
		t.Fatalf("getDialogs ttl=%d, want 86400", listedTTL)
	}

	// new messages carry the chat ttl
	sent := sendMsgAs(t, d, bob.ID, inputPeerOf(alice), "after ttl", 88001)
	if ttl, ok := sent.GetTTLPeriod(); !ok || ttl != 86400 {
		t.Fatalf("new message ttl=%d ok=%v, want 86400", ttl, ok)
	}

	// old messages sent before enabling the timer stay without ttl
	histOut := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(bob), Limit: 50,
	})
	hist, ok := histOut.(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned %T", histOut)
	}
	var seedSeen bool
	for _, m := range hist.Messages {
		msg, ok := m.(*tg.Message)
		if !ok {
			continue
		}
		if int64(msg.ID) == seed.ID {
			seedSeen = true
			if _, has := msg.GetTTLPeriod(); has {
				t.Fatalf("pre-existing message unexpectedly carries ttl: %+v", msg)
			}
		}
	}
	if !seedSeen {
		t.Fatal("seed message missing from history")
	}

	// setting the same period again is rejected as CHAT_NOT_MODIFIED and does
	// not emit another service message
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer:   inputPeerOf(bob),
		Period: 86400,
	})
	requireRPCError(t, err, tg.ErrChatNotModified)

	// turning the timer off clears it
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer:   inputPeerOf(bob),
		Period: 0,
	})
	updates = out.(*tg.Updates)
	peerUpd = ttlPeerUpdate(t, updates.Updates)
	if peerUpd == nil {
		t.Fatalf("missing updatePeerHistoryTTL on disable: %+v", updates.Updates)
	}
	if _, ok := peerUpd.GetTTLPeriod(); ok {
		t.Fatal("disabled updatePeerHistoryTTL must leave ttl_period unset")
	}
	if act := ttlServiceAction(t, updates.Updates); act == nil || act.Period != 0 {
		t.Fatalf("disable must emit setMessagesTTL period=0 service message: %+v", updates.Updates)
	}
	if ttl, ok := dialogTTLFor(t, d, alice.ID, inputPeerOf(bob)); ok || ttl != 0 {
		t.Fatalf("dialog ttl after disable=%d ok=%v", ttl, ok)
	}
	off := sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "after disable", 88002)
	if _, ok := off.GetTTLPeriod(); ok {
		t.Fatal("message after disabling ttl must not carry ttl_period")
	}

	// 366-day period is accepted
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer:   inputPeerOf(bob),
		Period: 366 * 24 * 3600,
	})
	if ttl, ok := dialogTTLFor(t, d, alice.ID, inputPeerOf(bob)); !ok || ttl != 366*24*3600 {
		t.Fatalf("366d dialog ttl=%d ok=%v", ttl, ok)
	}
}

func TestSetHistoryTTLAuthorizationAndValidation(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "TtlAuthA")
	bob := newTestUser(t, st, "TtlAuthB")
	carol := newTestUser(t, st, "TtlAuthC")
	ctx := context.Background()
	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "hi", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed message: %v", err)
	}
	if err := st.SetChatHistoryTTL(ctx, alice.ID, bob.ID, 86400); err != nil {
		t.Fatalf("seed ttl: %v", err)
	}

	// unauthenticated
	_, err := callRPCAsErr(t, d, testSession(0), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 86400,
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	// invalid periods
	for _, period := range []int{-1, maxHistoryTTLSeconds + 1} {
		_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
			Peer: inputPeerOf(bob), Period: period,
		})
		requireRPCError(t, err, tg.ErrTTLPeriodInvalid)
	}

	// forged access hash
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer:   &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1},
		Period: 604800,
	})
	requireRPCError(t, err, "PEER_ID_INVALID")

	// alice-bob ttl untouched by failed calls above
	if period, found, err := st.ChatHistoryTTL(ctx, alice.ID, bob.ID); err != nil || !found || period != 86400 {
		t.Fatalf("alice-bob ttl=%d found=%v err=%v, want 86400", period, found, err)
	}

	// strangers with neither contact relation nor conversation are rejected
	_, err = callRPCAsErr(t, d, testSession(carol.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 604800,
	})
	requireRPCError(t, err, tg.ErrPeerIDInvalid)

	// carol may only configure her own conversation with bob once they are contacts
	addContactAs(t, d, carol, bob, "Bob", "", "")
	callRPCAs(t, d, testSession(carol.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 604800,
	})
	if period, found, err := st.ChatHistoryTTL(ctx, alice.ID, bob.ID); err != nil || !found || period != 86400 {
		t.Fatalf("alice-bob ttl changed by carol: %d found=%v err=%v", period, found, err)
	}
	if period, found, err := st.ChatHistoryTTL(ctx, carol.ID, bob.ID); err != nil || !found || period != 604800 {
		t.Fatalf("carol-bob ttl=%d found=%v err=%v, want 604800", period, found, err)
	}
	// carol's ttl does not affect how bob's messages to alice are stamped
	if ttl, ok := sendMsgAs(t, d, bob.ID, inputPeerOf(alice), "bob to alice", 88101).GetTTLPeriod(); !ok || ttl != 86400 {
		t.Fatalf("bob->alice ttl=%d ok=%v, want 86400", ttl, ok)
	}

	// Saved Messages can configure a ttl; empty stranger conversations cannot
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: &tg.InputPeerSelf{}, Period: 604800,
	})
	if u, ok := out.(*tg.Updates); !ok || ttlPeerUpdate(t, u.Updates) == nil {
		t.Fatalf("self setHistoryTTL returned %#v", out)
	}
	if ttl, ok := sendMsgAs(t, d, alice.ID, &tg.InputPeerSelf{}, "saved", 88102).GetTTLPeriod(); !ok || ttl != 604800 {
		t.Fatalf("self message ttl=%d ok=%v, want 604800", ttl, ok)
	}
	dave := newTestUser(t, st, "TtlAuthD")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(dave), Period: 86400,
	})
	requireRPCError(t, err, tg.ErrPeerIDInvalid)
	if period, found, err := st.ChatHistoryTTL(ctx, alice.ID, dave.ID); err != nil || found || period != 0 {
		t.Fatalf("alice-dave ttl=%d found=%v err=%v, want none", period, found, err)
	}
	// contact relation is enough to configure an empty chat
	addContactAs(t, d, alice, dave, "Dave", "", "")
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(dave), Period: 86400,
	})
	if u, ok := out.(*tg.Updates); !ok || ttlPeerUpdate(t, u.Updates) == nil {
		t.Fatalf("contact empty-conversation setHistoryTTL returned %#v", out)
	}
	if period, found, err := st.ChatHistoryTTL(ctx, alice.ID, dave.ID); err != nil || !found || period != 86400 {
		t.Fatalf("alice-dave ttl=%d found=%v err=%v, want 86400", period, found, err)
	}
}

func TestDefaultHistoryTTLAppliesOnSend(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "DefA")
	bob := newTestUser(t, st, "DefB")
	ctx := context.Background()

	getDefault := func(userID int64) int {
		t.Helper()
		out := callRPCAs(t, d, testSession(userID), &tg.MessagesGetDefaultHistoryTTLRequest{})
		dt, ok := out.(*tg.DefaultHistoryTTL)
		if !ok {
			t.Fatalf("getDefaultHistoryTTL returned %T", out)
		}
		return dt.Period
	}
	if got := getDefault(alice.ID); got != 0 {
		t.Fatalf("default ttl=%d, want 0", got)
	}
	if out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 604800}); out == nil {
		t.Fatal("setDefaultHistoryTTL returned nil")
	} else if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("setDefaultHistoryTTL returned %T, want *tg.BoolTrue", out)
	}
	if got := getDefault(alice.ID); got != 604800 {
		t.Fatalf("alice default ttl=%d, want 604800", got)
	}
	if got := getDefault(bob.ID); got != 0 {
		t.Fatalf("bob default ttl=%d, want 0", got)
	}

	// bob (no default) opens a new chat with alice (default 604800): the chat
	// inherits alice's default, attributed to alice via auto_setting_from.
	first := sendMsgAs(t, d, bob.ID, inputPeerOf(alice), "first contact", 90001)
	if ttl, ok := first.GetTTLPeriod(); !ok || ttl != 604800 {
		t.Fatalf("new chat message ttl=%d ok=%v, want recipient default 604800", ttl, ok)
	}
	if period, found, err := st.ChatHistoryTTL(ctx, alice.ID, bob.ID); err != nil || !found || period != 604800 {
		t.Fatalf("frozen chat ttl=%d found=%v err=%v, want 604800", period, found, err)
	}
	// the auto service message precedes the first message
	histOut := callRPCAs(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 50,
	})
	hist := histOut.(*tg.MessagesMessagesSlice)
	var autoActions []*tg.MessageActionSetMessagesTTL
	for _, m := range hist.Messages {
		svc, ok := m.(*tg.MessageService)
		if !ok {
			continue
		}
		if act, ok := svc.Action.(*tg.MessageActionSetMessagesTTL); ok {
			autoActions = append(autoActions, act)
			if ttl, ok := svc.GetTTLPeriod(); ok || ttl != 0 {
				t.Fatalf("auto ttl service message must not carry ttl_period: %d ok=%v", ttl, ok)
			}
		}
	}
	if len(autoActions) != 1 || autoActions[0].Period != 604800 {
		t.Fatalf("auto ttl service messages=%+v, want one with period 604800", autoActions)
	}
	if from, ok := autoActions[0].GetAutoSettingFrom(); !ok || from != alice.ID {
		t.Fatalf("auto_setting_from=%d ok=%v, want alice %d", from, ok, alice.ID)
	}

	// the frozen chat ttl is shared and no second auto service message appears
	if ttl, ok := sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "from alice", 90002).GetTTLPeriod(); !ok || ttl != 604800 {
		t.Fatalf("alice reply ttl=%d ok=%v, want 604800", ttl, ok)
	}
	// explicit chat ttl wins and is shared
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 86400,
	})
	if ttl, ok := sendMsgAs(t, d, bob.ID, inputPeerOf(alice), "bob after set", 90003).GetTTLPeriod(); !ok || ttl != 86400 {
		t.Fatalf("bob message after set ttl=%d ok=%v, want 86400", ttl, ok)
	}
	if ttl, ok := sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "alice after set", 90004).GetTTLPeriod(); !ok || ttl != 86400 {
		t.Fatalf("alice message after set ttl=%d ok=%v, want 86400", ttl, ok)
	}
	// explicit 0 disables auto-delete even though alice still has a default:
	// the default only applies to new chats.
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 0,
	})
	if _, ok := sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "alice after off", 90005).GetTTLPeriod(); ok {
		t.Fatal("existing chat message after disabling ttl must have no ttl")
	}
	if _, ok := sendMsgAs(t, d, bob.ID, inputPeerOf(alice), "bob after off", 90006).GetTTLPeriod(); ok {
		t.Fatal("bob has no default so message after off must have no ttl")
	}

	// sender's own default applies to new chats, attributed to the sender
	dave := newTestUser(t, st, "DefD")
	aliceFirst := sendMsgAs(t, d, alice.ID, inputPeerOf(dave), "hello dave", 90007)
	if ttl, ok := aliceFirst.GetTTLPeriod(); !ok || ttl != 604800 {
		t.Fatalf("sender-default new chat ttl=%d ok=%v, want 604800", ttl, ok)
	}
	daveHistOut := callRPCAs(t, d, testSession(dave.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 50,
	})
	daveActions := 0
	for _, m := range daveHistOut.(*tg.MessagesMessagesSlice).Messages {
		svc, ok := m.(*tg.MessageService)
		if !ok {
			continue
		}
		if act, ok := svc.Action.(*tg.MessageActionSetMessagesTTL); ok {
			daveActions++
			if from, ok := act.GetAutoSettingFrom(); !ok || from != alice.ID {
				t.Fatalf("sender auto_setting_from=%d ok=%v, want alice %d", from, ok, alice.ID)
			}
		}
	}
	if daveActions != 1 {
		t.Fatalf("dave auto ttl service messages=%d, want 1", daveActions)
	}

	// default does not apply to pre-existing chats
	carol := newTestUser(t, st, "DefC")
	sendMsgAs(t, d, carol.ID, inputPeerOf(dave), "old chat", 90008)
	if out := callRPCAs(t, d, testSession(carol.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 86400}); out == nil {
		t.Fatal("setDefaultHistoryTTL returned nil")
	}
	if _, ok := sendMsgAs(t, d, carol.ID, inputPeerOf(dave), "existing chat message", 90009).GetTTLPeriod(); ok {
		t.Fatal("default must not apply to pre-existing chats")
	}

	// clearing the default stops new chats from inheriting it
	callRPCAs(t, d, testSession(carol.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 0})
	erin := newTestUser(t, st, "DefE")
	if _, ok := sendMsgAs(t, d, carol.ID, inputPeerOf(erin), "new chat no default", 90010).GetTTLPeriod(); ok {
		t.Fatal("new chat after clearing default must have no ttl")
	}

	// authorization and validation
	_, err := callRPCAsErr(t, d, testSession(0), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 86400})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(0), &tg.MessagesGetDefaultHistoryTTLRequest{})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: -5})
	requireRPCError(t, err, tg.ErrTTLPeriodInvalid)
	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: maxHistoryTTLSeconds + 1})
	requireRPCError(t, err, tg.ErrTTLPeriodInvalid)
	// 366-day default accepted
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 366 * 24 * 3600}); err != nil {
		t.Fatalf("366d default rejected: %v", err)
	}
}

func TestSweepExpiredMessages(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "ExpA")
	bob := newTestUser(t, st, "ExpB")
	ctx := context.Background()

	if _, err := st.SendMessage(ctx, alice.ID, bob.ID, "seed", int(time.Now().Unix())); err != nil {
		t.Fatalf("seed message: %v", err)
	}
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 86400,
	})

	expiring := sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "expiring", 91001)
	expiringID := int64(expiring.ID)
	if ttl, ok := expiring.GetTTLPeriod(); !ok || ttl != 86400 {
		t.Fatalf("expiring message ttl=%d ok=%v", ttl, ok)
	}
	var storedExpires int64
	if err := st.DB.QueryRowContext(ctx, `SELECT expires_at FROM messages WHERE id=?`, expiringID).Scan(&storedExpires); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	if storedExpires != int64(expiring.Date)+86400 {
		t.Fatalf("expires_at=%d, want %d", storedExpires, int64(expiring.Date)+86400)
	}

	survivorID := int64(sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "still alive", 91002).ID)

	// attach pin/hidden rows to verify cleanup
	if _, err := st.DB.ExecContext(ctx, `INSERT INTO message_pins (owner_id, peer_id, msg_id) VALUES (?,?,?)`, alice.ID, bob.ID, expiringID); err != nil {
		t.Fatalf("seed pin: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx, `INSERT INTO message_hidden (user_id, message_id) VALUES (?,?)`, bob.ID, expiringID); err != nil {
		t.Fatalf("seed hidden: %v", err)
	}

	// backdate only the first message past its ttl
	oldExpires := int64(time.Now().Unix()) - 10
	if _, err := st.DB.ExecContext(ctx, `UPDATE messages SET expires_at=? WHERE id=?`, oldExpires, expiringID); err != nil {
		t.Fatalf("backdate message: %v", err)
	}

	var pushes []capturedPush
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})

	n, err := d.SweepExpiredMessages(ctx)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if n != 1 {
		t.Fatalf("swept=%d, want 1", n)
	}

	var gone int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE id=?`, expiringID).Scan(&gone); err != nil {
		t.Fatalf("count expired: %v", err)
	}
	if gone != 0 {
		t.Fatal("expired message was not deleted")
	}
	var pinsLeft, hiddenLeft int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM message_pins WHERE msg_id=?`, expiringID).Scan(&pinsLeft); err != nil {
		t.Fatalf("count pins: %v", err)
	}
	if pinsLeft != 0 {
		t.Fatalf("pin rows left=%d", pinsLeft)
	}
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM message_hidden WHERE message_id=?`, expiringID).Scan(&hiddenLeft); err != nil {
		t.Fatalf("count hidden: %v", err)
	}
	if hiddenLeft != 0 {
		t.Fatalf("hidden rows left=%d", hiddenLeft)
	}
	var alive int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE id=?`, survivorID).Scan(&alive); err != nil {
		t.Fatalf("count survivor: %v", err)
	}
	if alive != 1 {
		t.Fatal("unexpired message was deleted")
	}

	notified := map[int64]int{}
	for _, p := range pushes {
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, u := range upd.Updates {
			dm, ok := u.(*tg.UpdateDeleteMessages)
			if !ok {
				continue
			}
			for _, id := range dm.Messages {
				if int64(id) == expiringID {
					notified[p.userID]++
				}
			}
		}
	}
	if notified[alice.ID] != 1 || notified[bob.ID] != 1 {
		t.Fatalf("delete notifications=%+v, want one for alice and one for bob", notified)
	}

	// second sweep is a no-op
	if n, err := d.SweepExpiredMessages(ctx); err != nil || n != 0 {
		t.Fatalf("second sweep n=%d err=%v, want 0", n, err)
	}

	// history no longer returns the expired message
	histOut := callRPCAs(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 50,
	})
	hist, ok := histOut.(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned %T", histOut)
	}
	for _, m := range hist.Messages {
		if msg, ok := m.(*tg.Message); ok && int64(msg.ID) == expiringID {
			t.Fatal("expired message still returned by getHistory")
		}
	}
}

// ensure Message.TTLPeriod round trips through the messages table and that the
// store send path resolves the conversation TTL itself.
func TestMessageTTLPeriodPersisted(t *testing.T) {
	st := openTestStore(t)
	alice := newTestUser(t, st, "PersA")
	bob := newTestUser(t, st, "PersB")
	ctx := context.Background()

	date := int(time.Now().Unix())
	msg, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "ttl", Date: date, TTLPeriod: 3600,
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	got, err := st.GetMessageInConv(ctx, alice.ID, bob.ID, msg.ID)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got.TTLPeriod != 3600 {
		t.Fatalf("stored ttl_period=%d, want 3600", got.TTLPeriod)
	}
	var expires int64
	if err := st.DB.QueryRowContext(ctx, `SELECT expires_at FROM messages WHERE id=?`, msg.ID).Scan(&expires); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	if expires != int64(date)+3600 {
		t.Fatalf("expires_at=%d, want %d", expires, int64(date)+3600)
	}

	// conversation ttl resolved inside the send transaction
	if err := st.SetChatHistoryTTL(ctx, alice.ID, bob.ID, 86400); err != nil {
		t.Fatalf("set chat ttl: %v", err)
	}
	resolved, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "resolved", Date: date,
	})
	if err != nil {
		t.Fatalf("send resolved: %v", err)
	}
	if resolved.TTLPeriod != 86400 {
		t.Fatalf("resolved ttl_period=%d, want 86400", resolved.TTLPeriod)
	}
	reloaded, err := st.GetMessageInConv(ctx, alice.ID, bob.ID, resolved.ID)
	if err != nil {
		t.Fatalf("reload resolved: %v", err)
	}
	if reloaded.TTLPeriod != 86400 {
		t.Fatalf("reloaded ttl_period=%d, want 86400", reloaded.TTLPeriod)
	}
}

func TestFullUserCarriesDialogTTL(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "FtA")
	bob := newTestUser(t, st, "FtB")
	carol := newTestUser(t, st, "FtC")
	ctx := context.Background()

	if err := st.SetChatHistoryTTL(ctx, alice.ID, bob.ID, 86400); err != nil {
		t.Fatalf("seed ttl: %v", err)
	}
	if err := st.SetChatHistoryTTL(ctx, carol.ID, bob.ID, 3600); err != nil {
		t.Fatalf("seed carol ttl: %v", err)
	}

	getTTL := func(viewer, target *database.User) (int, bool) {
		t.Helper()
		out := callRPCAs(t, d, testSession(viewer.ID), &tg.UsersGetFullUserRequest{
			ID: &tg.InputUser{UserID: target.ID, AccessHash: target.AccessHash},
		})
		uf, ok := out.(*tg.UsersUserFull)
		if !ok {
			t.Fatalf("getFullUser returned %T", out)
		}
		return uf.FullUser.GetTTLPeriod()
	}

	if ttl, ok := getTTL(alice, bob); !ok || ttl != 86400 {
		t.Fatalf("alice->bob full user ttl=%d ok=%v, want 86400", ttl, ok)
	}
	// carol only sees her own conversation ttl with bob
	if ttl, ok := getTTL(carol, bob); !ok || ttl != 3600 {
		t.Fatalf("carol->bob full user ttl=%d ok=%v, want 3600", ttl, ok)
	}
	// self full user does not expose a peer conversation ttl
	if ttl, ok := getTTL(bob, bob); ok || ttl != 0 {
		t.Fatalf("bob->bob full user ttl=%d ok=%v, want unset", ttl, ok)
	}
}

func TestServiceMessageAppliesHistoryTTL(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "SvcA")
	bob := newTestUser(t, st, "SvcB")
	ctx := context.Background()

	if err := st.SetChatHistoryTTL(ctx, alice.ID, bob.ID, 86400); err != nil {
		t.Fatalf("seed ttl: %v", err)
	}
	date := int(time.Now().Unix())
	msg, _, _, err := st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Action: 1, Date: date,
	})
	if err != nil {
		t.Fatalf("add service message: %v", err)
	}
	if msg.TTLPeriod != 86400 {
		t.Fatalf("service message ttl_period=%d, want 86400", msg.TTLPeriod)
	}
	var storedTTL int
	var expires int64
	if err := st.DB.QueryRowContext(ctx, `SELECT ttl_period, expires_at FROM messages WHERE id=?`, msg.ID).
		Scan(&storedTTL, &expires); err != nil {
		t.Fatalf("read service message: %v", err)
	}
	if storedTTL != 86400 || expires != int64(date)+86400 {
		t.Fatalf("stored service ttl=%d expires_at=%d, want 86400/%d", storedTTL, expires, int64(date)+86400)
	}

	if _, err := st.DB.ExecContext(ctx, `UPDATE messages SET expires_at=? WHERE id=?`, int64(time.Now().Unix())-10, msg.ID); err != nil {
		t.Fatalf("backdate service message: %v", err)
	}
	n, err := d.SweepExpiredMessages(ctx)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if n != 1 {
		t.Fatalf("swept=%d, want 1", n)
	}
	var left int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE id=?`, msg.ID).Scan(&left); err != nil {
		t.Fatalf("count service message: %v", err)
	}
	if left != 0 {
		t.Fatal("expired service message was not deleted")
	}
}

func TestSetHistoryTTLServiceMessageInHistory(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "TtlSvcA")
	bob := newTestUser(t, st, "TtlSvcB")
	addContactAs(t, d, alice, bob, "Bob", "", "")

	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 86400,
	})
	// changing to another value appends a second service message
	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 172800,
	})
	// unchanged value is rejected with CHAT_NOT_MODIFIED and adds nothing
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 172800,
	})
	requireRPCError(t, err, tg.ErrChatNotModified)

	// ttl-change service messages stay outside the auto-delete timer
	var ttlSvcWithTTL int
	if err := st.DB.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM messages WHERE service_action=? AND (ttl_period<>0 OR expires_at<>0)`,
		int(layerx.SymMessageActionSetMessagesTTL)).Scan(&ttlSvcWithTTL); err != nil {
		t.Fatalf("count ttl service messages with ttl: %v", err)
	}
	if ttlSvcWithTTL != 0 {
		t.Fatalf("ttl-change service messages carrying ttl=%d, want 0", ttlSvcWithTTL)
	}

	for _, viewer := range []*database.User{alice, bob} {
		peer := bob
		if viewer.ID == bob.ID {
			peer = alice
		}
		out := callRPCAs(t, d, testSession(viewer.ID), &tg.MessagesGetHistoryRequest{
			Peer: inputPeerOf(peer), Limit: 50,
		})
		hist, ok := out.(*tg.MessagesMessagesSlice)
		if !ok {
			t.Fatalf("getHistory returned %T", out)
		}
		var periods []int
		for _, m := range hist.Messages {
			svc, ok := m.(*tg.MessageService)
			if !ok {
				continue
			}
			action, ok := svc.Action.(*tg.MessageActionSetMessagesTTL)
			if !ok {
				continue
			}
			periods = append(periods, action.Period)
			if svc.Out != (viewer.ID == alice.ID) {
				t.Fatalf("viewer %d service out=%v", viewer.ID, svc.Out)
			}
			if ttl, ok := svc.GetTTLPeriod(); ok || ttl != 0 {
				t.Fatalf("ttl-change service message must not carry ttl_period: %d ok=%v", ttl, ok)
			}
		}
		if len(periods) != 2 || periods[0] != 172800 || periods[1] != 86400 {
			t.Fatalf("viewer %d ttl service periods=%v, want [172800 86400]", viewer.ID, periods)
		}
	}
}

func TestSweepExpiredMessagesReadCorrection(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "RcA")
	bob := newTestUser(t, st, "RcB")
	ctx := context.Background()

	if err := st.SetChatHistoryTTL(ctx, alice.ID, bob.ID, 86400); err != nil {
		t.Fatalf("seed ttl: %v", err)
	}
	m1 := int64(sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "m1", 93001).ID)
	m2 := int64(sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "m2", 93002).ID)
	m3 := int64(sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "m3", 93003).ID)

	expire := func(id int64) {
		t.Helper()
		if _, err := st.DB.ExecContext(ctx,
			`UPDATE messages SET expires_at=? WHERE id=?`, int64(time.Now().Unix())-10, id); err != nil {
			t.Fatalf("backdate %d: %v", id, err)
		}
	}

	var pushes []capturedPush
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})
	readUpdatesFor := func(userID int64) []*tg.UpdateReadHistoryInbox {
		t.Helper()
		var out []*tg.UpdateReadHistoryInbox
		for _, p := range pushes {
			if p.userID != userID {
				continue
			}
			u, ok := p.obj.(*tg.Updates)
			if !ok {
				continue
			}
			for _, upd := range u.Updates {
				if r, ok := upd.(*tg.UpdateReadHistoryInbox); ok {
					out = append(out, r)
				}
			}
		}
		return out
	}

	// expiring the unread prefix message advances bob's read boundary onto m1
	expire(m1)
	if n, err := d.SweepExpiredMessages(ctx); err != nil || n != 1 {
		t.Fatalf("sweep m1 n=%d err=%v", n, err)
	}
	ru := readUpdatesFor(bob.ID)
	if len(ru) != 1 {
		t.Fatalf("bob read corrections=%d, want 1", len(ru))
	}
	if pu, ok := ru[0].Peer.(*tg.PeerUser); !ok || pu.UserID != alice.ID {
		t.Fatalf("correction peer=%#v, want alice", ru[0].Peer)
	}
	if ru[0].MaxID != int(m1) || ru[0].StillUnreadCount != 2 || ru[0].PtsCount != 1 {
		t.Fatalf("correction=%+v, want MaxID=%d StillUnread=2", ru[0], m1)
	}
	if got := readUpdatesFor(alice.ID); len(got) != 0 {
		t.Fatalf("sender must not get read correction: %+v", got)
	}
	inbox, _, err := st.ReadState(ctx, bob.ID, alice.ID)
	if err != nil || inbox != m1 {
		t.Fatalf("bob read_inbox_max_id=%d err=%v, want %d", inbox, err, m1)
	}

	// expiring m3 while m2 is still live and unread must not cross m2
	pushes = nil
	expire(m3)
	if n, err := d.SweepExpiredMessages(ctx); err != nil || n != 1 {
		t.Fatalf("sweep m3 n=%d err=%v", n, err)
	}
	if got := readUpdatesFor(bob.ID); len(got) != 0 {
		t.Fatalf("non-prefix expiry must not emit read correction: %+v", got)
	}
	if inbox, _, _ := st.ReadState(ctx, bob.ID, alice.ID); inbox != m1 {
		t.Fatalf("bob read_inbox_max_id moved to %d, want %d", inbox, m1)
	}

	// expiring the last live unread message now advances the boundary over m2
	pushes = nil
	expire(m2)
	if n, err := d.SweepExpiredMessages(ctx); err != nil || n != 1 {
		t.Fatalf("sweep m2 n=%d err=%v", n, err)
	}
	ru = readUpdatesFor(bob.ID)
	if len(ru) != 1 || ru[0].MaxID != int(m2) || ru[0].StillUnreadCount != 0 {
		t.Fatalf("final correction=%+v, want MaxID=%d StillUnread=0", ru, m2)
	}
}

func TestDeleteMessagesReadCorrection(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "DcA")
	bob := newTestUser(t, st, "DcB")
	ctx := context.Background()

	m1 := int64(sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "m1", 94001).ID)
	m2 := int64(sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "m2", 94002).ID)

	var pushes []capturedPush
	d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})
	readUpdatesFor := func(userID int64) []*tg.UpdateReadHistoryInbox {
		t.Helper()
		var out []*tg.UpdateReadHistoryInbox
		for _, p := range pushes {
			if p.userID != userID {
				continue
			}
			u, ok := p.obj.(*tg.Updates)
			if !ok {
				continue
			}
			for _, upd := range u.Updates {
				if r, ok := upd.(*tg.UpdateReadHistoryInbox); ok {
					out = append(out, r)
				}
			}
		}
		return out
	}

	// sender deleting one-way does not affect bob's unread state
	out := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesDeleteMessagesRequest{ID: []int{int(m1)}})
	affected, ok := out.(*tg.MessagesAffectedMessages)
	if !ok || affected.PtsCount != 1 {
		t.Fatalf("sender one-way delete affected=%#v, want PtsCount=1", out)
	}
	if got := readUpdatesFor(bob.ID); len(got) != 0 {
		t.Fatalf("sender delete must not emit bob read correction: %+v", got)
	}

	// bob hides the unread incoming m1 one-way: unread correction for bob
	pushes = nil
	out = callRPCAs(t, d, testSession(bob.ID), &tg.MessagesDeleteMessagesRequest{ID: []int{int(m1)}})
	affected, ok = out.(*tg.MessagesAffectedMessages)
	if !ok || affected.PtsCount != 2 {
		t.Fatalf("receiver hide affected=%#v, want PtsCount=2 (delete+correction)", out)
	}
	ru := readUpdatesFor(bob.ID)
	if len(ru) != 1 || ru[0].MaxID != int(m1) || ru[0].StillUnreadCount != 1 {
		t.Fatalf("bob hide corrections=%+v, want MaxID=%d StillUnread=1", ru, m1)
	}
	if inbox, _, _ := st.ReadState(ctx, bob.ID, alice.ID); inbox != m1 {
		t.Fatalf("bob read_inbox_max_id=%d, want %d", inbox, m1)
	}

	// sender revokes the remaining unread message m2: bob gets the correction
	pushes = nil
	out = callRPCAs(t, d, testSession(alice.ID), &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(m2)}, Revoke: true,
	})
	affected, ok = out.(*tg.MessagesAffectedMessages)
	if !ok || affected.PtsCount != 1 {
		t.Fatalf("sender revoke affected=%#v, want PtsCount=1", out)
	}
	ru = readUpdatesFor(bob.ID)
	if len(ru) != 1 || ru[0].MaxID != int(m2) || ru[0].StillUnreadCount != 0 {
		t.Fatalf("revoke corrections=%+v, want MaxID=%d StillUnread=0", ru, m2)
	}
	if inbox, _, _ := st.ReadState(ctx, bob.ID, alice.ID); inbox != m2 {
		t.Fatalf("bob read_inbox_max_id=%d, want %d", inbox, m2)
	}
}

func TestNewChatAutoTTLUpdateOrder(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "OrdA")
	bob := newTestUser(t, st, "OrdB")

	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 604800})
	out := callRPCAs(t, d, testSession(bob.ID), &tg.MessagesSendMessageRequest{
		Peer: inputPeerOf(alice), Message: "1", RandomID: 950001,
	})
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("sendMessage returned %T", out)
	}
	if len(updates.Updates) != 3 {
		t.Fatalf("updates=%+v, want 3 (messageID + service + message)", updates.Updates)
	}
	if _, ok := updates.Updates[0].(*tg.UpdateMessageID); !ok {
		t.Fatalf("updates[0]=%T, want *tg.UpdateMessageID first", updates.Updates[0])
	}
	svc, ok := updates.Updates[1].(*tg.UpdateNewMessage)
	if !ok {
		t.Fatalf("updates[1]=%T, want service UpdateNewMessage", updates.Updates[1])
	}
	svcMsg, ok := svc.Message.(*tg.MessageService)
	if !ok {
		t.Fatalf("updates[1] message=%T, want *tg.MessageService", svc.Message)
	}
	if act, ok := svcMsg.Action.(*tg.MessageActionSetMessagesTTL); !ok || act.Period != 604800 {
		t.Fatalf("service action=%#v, want setMessagesTTL 604800", svcMsg.Action)
	}
	msg, ok := updates.Updates[2].(*tg.UpdateNewMessage)
	if !ok {
		t.Fatalf("updates[2]=%T, want message UpdateNewMessage", updates.Updates[2])
	}
	realMsg, ok := msg.Message.(*tg.Message)
	if !ok || realMsg.Message != "1" {
		t.Fatalf("updates[2] message=%#v, want text 1", msg.Message)
	}
	if svc.Pts >= msg.Pts {
		t.Fatalf("service pts=%d msg pts=%d, want ascending", svc.Pts, msg.Pts)
	}
}

func TestGetDifferenceReadCorrectionStillUnread(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "DiffA")
	bob := newTestUser(t, st, "DiffB")
	ctx := context.Background()

	if err := st.SetChatHistoryTTL(ctx, alice.ID, bob.ID, 86400); err != nil {
		t.Fatalf("seed ttl: %v", err)
	}
	m1 := int64(sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "m1", 97001).ID)
	_ = sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "m2", 97002)
	bobPts, _, _, err := st.GetUserState(ctx, bob.ID)
	if err != nil {
		t.Fatalf("bob state: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE messages SET expires_at=? WHERE id=?`, int64(time.Now().Unix())-10, m1); err != nil {
		t.Fatalf("backdate: %v", err)
	}
	if n, err := d.SweepExpiredMessages(ctx); err != nil || n != 1 {
		t.Fatalf("sweep n=%d err=%v", n, err)
	}

	out := callRPCAs(t, d, testSession(bob.ID), &tg.UpdatesGetDifferenceRequest{Pts: int(bobPts)})
	diff, ok := out.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", out)
	}
	var found *tg.UpdateReadHistoryInbox
	for _, u := range diff.OtherUpdates {
		if r, ok := u.(*tg.UpdateReadHistoryInbox); ok {
			found = r
		}
	}
	if found == nil {
		t.Fatalf("getDifference missing updateReadHistoryInbox: %+v", diff.OtherUpdates)
	}
	if found.MaxID != int(m1) || found.StillUnreadCount != 1 {
		t.Fatalf("diff correction=%+v, want MaxID=%d StillUnread=1", found, m1)
	}
}

func TestConcurrentFirstSendSingleAutoTTL(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "RaceA")
	bob := newTestUser(t, st, "RaceB")
	ctx := context.Background()

	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 604800})
	req := database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "race", Date: int(time.Now().Unix()),
		RandomID: 980001, AutoTTLAction: int(layerx.SymMessageActionSetMessagesTTL),
	}
	type result struct {
		res *database.SendMessageResult
		err error
	}
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			res, err := st.SendMessageExPts(ctx, req)
			results <- result{res, err}
		}()
	}
	dups := 0
	for i := 0; i < 2; i++ {
		got := <-results
		if got.err != nil {
			t.Fatalf("concurrent send err=%v", got.err)
		}
		if got.res.Dup {
			dups++
		}
	}
	if dups != 1 {
		t.Fatalf("dups=%d, want exactly one duplicate", dups)
	}
	var svcCount, msgCount int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE service_action=? AND action_int=604800`,
		int(layerx.SymMessageActionSetMessagesTTL)).Scan(&svcCount); err != nil {
		t.Fatalf("count service: %v", err)
	}
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=? AND service_action=0`,
		bob.ID, alice.ID).Scan(&msgCount); err != nil {
		t.Fatalf("count message: %v", err)
	}
	if svcCount != 1 || msgCount != 1 {
		t.Fatalf("service=%d message=%d, want 1 and 1", svcCount, msgCount)
	}
}

func TestExplicitDisableOverridesDefaultHistoryTTL(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "ExpDisA")
	bob := newTestUser(t, st, "ExpDisB")
	addContactAs(t, d, alice, bob, "Bob", "", "")

	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 604800})
	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSetHistoryTTLRequest{
		Peer: inputPeerOf(bob), Period: 0,
	})
	requireRPCError(t, err, tg.ErrChatNotModified)

	msg := sendMsgAs(t, d, alice.ID, inputPeerOf(bob), "first", 960001)
	if _, ok := msg.GetTTLPeriod(); ok {
		t.Fatal("message after explicit disable must not carry auto default ttl")
	}
	hist := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(bob), Limit: 50,
	}).(*tg.MessagesMessagesSlice)
	if len(hist.Messages) != 1 {
		t.Fatalf("conversation messages=%d, want 1 (no auto ttl service message)", len(hist.Messages))
	}
}

func TestReplayIncludesAutoTTLServiceMessage(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "RepA")
	bob := newTestUser(t, st, "RepB")

	callRPCAs(t, d, testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 604800})
	req := &tg.MessagesSendMessageRequest{Peer: inputPeerOf(alice), Message: "1", RandomID: 960002}
	callRPCAs(t, d, testSession(bob.ID), req)
	out := callRPCAs(t, d, testSession(bob.ID), req)
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("replay returned %T", out)
	}
	if len(updates.Updates) != 3 {
		t.Fatalf("replay updates=%d, want 3 (messageID + service + message)", len(updates.Updates))
	}
	if _, ok := updates.Updates[0].(*tg.UpdateMessageID); !ok {
		t.Fatalf("replay updates[0]=%T, want *tg.UpdateMessageID first", updates.Updates[0])
	}
	svc, ok := updates.Updates[1].(*tg.UpdateNewMessage)
	if !ok {
		t.Fatalf("replay updates[1]=%T, want service UpdateNewMessage", updates.Updates[1])
	}
	svcMsg, ok := svc.Message.(*tg.MessageService)
	if !ok {
		t.Fatalf("replay updates[1] message=%T, want *tg.MessageService", svc.Message)
	}
	if act, ok := svcMsg.Action.(*tg.MessageActionSetMessagesTTL); !ok || act.Period != 604800 {
		t.Fatalf("replay service action=%#v, want setMessagesTTL 604800", svcMsg.Action)
	}
	msg, ok := updates.Updates[2].(*tg.UpdateNewMessage)
	if !ok {
		t.Fatalf("replay updates[2]=%T, want message UpdateNewMessage", updates.Updates[2])
	}
	if realMsg, ok := msg.Message.(*tg.Message); !ok || realMsg.Message != "1" {
		t.Fatalf("replay updates[2] message=%#v, want text 1", msg.Message)
	}
	if svc.Pts >= msg.Pts {
		t.Fatalf("replay service pts=%d msg pts=%d, want ascending", svc.Pts, msg.Pts)
	}
}

func TestConcurrentFirstSendDistinctRandomIDsGetTTL(t *testing.T) {
	st := openTestStore(t)
	alice := newTestUser(t, st, "RaceDupA")
	bob := newTestUser(t, st, "RaceDupB")
	ctx := context.Background()

	callRPCAs(t, newContactsDispatcher(t, st), testSession(alice.ID), &tg.MessagesSetDefaultHistoryTTLRequest{Period: 604800})
	date := int(time.Now().Unix())
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		randomID := int64(980010 + i)
		go func() {
			_, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
				FromID: bob.ID, ToID: alice.ID, Text: fmt.Sprintf("race %d", randomID), Date: date,
				RandomID: randomID, AutoTTLAction: int(layerx.SymMessageActionSetMessagesTTL),
			})
			errs <- err
		}()
	}
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent send err=%v", err)
		}
	}
	var svcCount, missingTTL int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE service_action=? AND action_int=604800`,
		int(layerx.SymMessageActionSetMessagesTTL)).Scan(&svcCount); err != nil {
		t.Fatalf("count service: %v", err)
	}
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=? AND service_action=0 AND ttl_period<>604800`,
		bob.ID, alice.ID).Scan(&missingTTL); err != nil {
		t.Fatalf("count missing ttl: %v", err)
	}
	if svcCount != 1 || missingTTL != 0 {
		t.Fatalf("service=%d missingTTL=%d, want 1 and 0", svcCount, missingTTL)
	}
}
