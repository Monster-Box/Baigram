package rpc

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func forwardMessages(t *testing.T, d *Dispatcher, viewer *database.User, req *tg.MessagesForwardMessagesRequest) *tg.Updates {
	t.Helper()
	out := replyRPC(t, d, testSession(viewer.ID), req)
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("forwardMessages returned %T", out)
	}
	return upd
}

func TestForwardMessagesBasicAndReplay(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "FwdA")
	bob := newTestUser(t, st, "FwdB")
	carol := newTestUser(t, st, "FwdC")

	src := sendText(t, d, alice, bob, "forward me", nil)
	randomID := nextReplyRandom()
	req := &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{randomID},
		ToPeer:   peerOf(carol),
	}
	upd := forwardMessages(t, d, alice, req)
	msgs := updatesMessages(t, upd)
	if len(msgs) != 1 {
		t.Fatalf("forwarded messages = %d, want 1", len(msgs))
	}
	msg := msgs[0]
	if msg.Message != "forward me" {
		t.Fatalf("forwarded text = %q", msg.Message)
	}
	fwd, ok := msg.GetFwdFrom()
	if !ok {
		t.Fatal("forwarded message has no fwd_from")
	}
	if fwd.Date != src.Date {
		t.Fatalf("fwd date = %d, want %d", fwd.Date, src.Date)
	}
	fromID, ok := fwd.GetFromID()
	if !ok {
		t.Fatal("fwd_from has no from_id")
	}
	peer, ok := fromID.(*tg.PeerUser)
	if !ok || peer.UserID != alice.ID {
		t.Fatalf("fwd from = %#v, want alice %d", fromID, alice.ID)
	}

	history := historyMessage(t, d, carol, alice, msg.ID)
	if history.Out {
		t.Fatal("forwarded message is out for recipient")
	}
	if history.Message != "forward me" {
		t.Fatalf("recipient text = %q", history.Message)
	}
	if _, ok := history.GetFwdFrom(); !ok {
		t.Fatal("recipient message has no fwd_from")
	}

	replay := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{randomID},
		ToPeer:   peerOf(carol),
	})
	replayMsgs := updatesMessages(t, replay)
	if len(replayMsgs) != 1 || replayMsgs[0].ID != msg.ID {
		t.Fatalf("replay messages = %+v, want id %d", replayMsgs, msg.ID)
	}
	var count int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=?`, alice.ID, carol.ID).Scan(&count); err != nil {
		t.Fatalf("count forwarded: %v", err)
	}
	if count != 1 {
		t.Fatalf("forwarded rows = %d, want 1", count)
	}

	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{randomID},
		ToPeer:   peerOf(alice),
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")

	if _, err := st.DB.Exec(`INSERT INTO message_hidden (user_id, message_id) VALUES (?,?)`, alice.ID, msg.ID); err != nil {
		t.Fatalf("hide forwarded message: %v", err)
	}
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{randomID},
		ToPeer:   peerOf(carol),
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}

func TestForwardMessagesDeniesForeignConversation(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "DenyA")
	bob := newTestUser(t, st, "DenyB")
	carol := newTestUser(t, st, "DenyC")

	src := sendText(t, d, alice, bob, "private", nil)
	_, err := replyRPCErr(t, d, testSession(carol.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(alice),
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	_, err = replyRPCErr(t, d, testSession(0), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(alice),
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")

	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1},
		ID:       []int{int(src.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	})
	requireRPCError(t, err, "PEER_ID_INVALID")
}

func TestForwardMessagesRestrictionsAndPrivacy(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "RestrA")
	bob := newTestUser(t, st, "RestrB")
	carol := newTestUser(t, st, "RestrC")
	ctx := context.Background()

	protected, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "protected", Date: int(time.Now().Unix()),
		MediaFlags: database.MediaFlagNoForwards,
	})
	if err != nil {
		t.Fatalf("send protected: %v", err)
	}
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(protected.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	})
	requireRPCError(t, err, "CHAT_FORWARDS_RESTRICTED")

	normal := sendText(t, d, bob, alice, "hide author", nil)
	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyForwards, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set forwards privacy: %v", err)
	}
	d.invalidatePrivacy(bob.ID)
	upd := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(normal.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	})
	msgs := updatesMessages(t, upd)
	if len(msgs) != 1 {
		t.Fatalf("forwarded = %d", len(msgs))
	}
	fwd, ok := msgs[0].GetFwdFrom()
	if !ok {
		t.Fatal("missing fwd_from")
	}
	if _, hasFrom := fwd.GetFromID(); hasFrom {
		t.Fatal("fwd_from leaked from_id despite privacy")
	}
	name, ok := fwd.GetFromName()
	if !ok || name != bob.FirstName {
		t.Fatalf("fwd_from name = %q, want %q", name, bob.FirstName)
	}
	if fwd.Date != normal.Date {
		t.Fatalf("fwd date = %d, want %d", fwd.Date, normal.Date)
	}
}

func TestForwardMessagesDropAuthorReforwardAndSaved(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "DropA")
	bob := newTestUser(t, st, "DropB")
	carol := newTestUser(t, st, "DropC")
	dave := newTestUser(t, st, "DropD")

	original := sendText(t, d, bob, alice, "origin", nil)
	upd := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:   peerOf(bob),
		ID:         []int{int(original.ID)},
		RandomID:   []int64{nextReplyRandom()},
		ToPeer:     peerOf(carol),
		DropAuthor: true,
	})
	msgs := updatesMessages(t, upd)
	if len(msgs) != 1 {
		t.Fatalf("forwarded = %d", len(msgs))
	}
	if _, ok := msgs[0].GetFwdFrom(); ok {
		t.Fatal("drop_author forwarded message still has fwd_from")
	}

	upd = forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(original.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	})
	first := updatesMessages(t, upd)[0]
	firstFwd, ok := first.GetFwdFrom()
	if !ok {
		t.Fatal("first forward missing fwd_from")
	}
	upd = forwardMessages(t, d, carol, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(alice),
		ID:       []int{first.ID},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(dave),
	})
	second := updatesMessages(t, upd)[0]
	secondFwd, ok := second.GetFwdFrom()
	if !ok {
		t.Fatal("re-forward missing fwd_from")
	}
	fromID, _ := secondFwd.GetFromID()
	peer, ok := fromID.(*tg.PeerUser)
	if !ok || peer.UserID != bob.ID {
		t.Fatalf("re-forward from = %#v, want bob %d", fromID, bob.ID)
	}
	if secondFwd.Date != firstFwd.Date {
		t.Fatalf("re-forward date = %d, want %d", secondFwd.Date, firstFwd.Date)
	}

	upd = forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(original.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   &tg.InputPeerSelf{},
	})
	saved := updatesMessages(t, upd)[0]
	savedFwd, ok := saved.GetFwdFrom()
	if !ok {
		t.Fatal("saved forward missing fwd_from")
	}
	savedPeer, ok := savedFwd.GetSavedFromPeer()
	if !ok {
		t.Fatal("saved forward missing saved_from_peer")
	}
	if p, ok := savedPeer.(*tg.PeerUser); !ok || p.UserID != bob.ID {
		t.Fatalf("saved_from_peer = %#v, want bob", savedPeer)
	}
	if id, ok := savedFwd.GetSavedFromMsgID(); !ok || id != int(original.ID) {
		t.Fatalf("saved_from_msg_id = %d ok=%v, want %d", id, ok, original.ID)
	}
}

func TestForwardMessagesEmptyFromPeerAndReply(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "EmptyA")
	bob := newTestUser(t, st, "EmptyB")
	carol := newTestUser(t, st, "EmptyC")

	src := sendText(t, d, bob, alice, "infer me", nil)
	anchor := sendText(t, d, alice, carol, "anchor", nil)
	upd := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerEmpty{},
		ID:       []int{int(src.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: int(anchor.ID)},
	})
	msgs := updatesMessages(t, upd)
	if len(msgs) != 1 {
		t.Fatalf("forwarded = %d", len(msgs))
	}
	msg := msgs[0]
	if msg.Message != "infer me" {
		t.Fatalf("text = %q", msg.Message)
	}
	header, ok := msg.ReplyTo.(*tg.MessageReplyHeader)
	if !ok || header.ReplyToMsgID != int(anchor.ID) {
		t.Fatalf("reply header = %#v, want reply to %d", msg.ReplyTo, anchor.ID)
	}
	fwd, ok := msg.GetFwdFrom()
	if !ok {
		t.Fatal("missing fwd_from")
	}
	fromID, _ := fwd.GetFromID()
	if p, ok := fromID.(*tg.PeerUser); !ok || p.UserID != bob.ID {
		t.Fatalf("fwd from = %#v, want bob", fromID)
	}
}

func TestForwardMessagesOptionsAndMedia(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "OptA")
	bob := newTestUser(t, st, "OptB")
	carol := newTestUser(t, st, "OptC")
	ctx := context.Background()

	src, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "caption", Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindDocument, MediaID: 424242,
		MediaFlags: database.MediaFlagSpoiler | database.MediaFlagVideo,
	})
	if err != nil {
		t.Fatalf("send media: %v", err)
	}
	upd := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:          peerOf(bob),
		ID:                []int{int(src.ID)},
		RandomID:          []int64{nextReplyRandom()},
		ToPeer:            peerOf(carol),
		Silent:            true,
		Noforwards:        true,
		DropMediaCaptions: true,
	})
	msgs := updatesMessages(t, upd)
	if len(msgs) != 1 {
		t.Fatalf("forwarded = %d", len(msgs))
	}
	msg := msgs[0]
	if msg.Message != "" {
		t.Fatalf("drop captions text = %q, want empty", msg.Message)
	}
	var text, mediaKind string
	var mediaID int64
	var mediaFlags int
	var silent int
	if err := st.DB.QueryRow(`SELECT text, media_kind, media_id, media_flags, silent FROM messages WHERE id=?`, msg.ID).
		Scan(&text, &mediaKind, &mediaID, &mediaFlags, &silent); err != nil {
		t.Fatalf("read forwarded row: %v", err)
	}
	if text != "" || mediaKind != database.MediaKindDocument || mediaID != 424242 {
		t.Fatalf("forwarded row text=%q kind=%q id=%d", text, mediaKind, mediaID)
	}
	wantFlags := database.MediaFlagSpoiler | database.MediaFlagVideo | database.MediaFlagNoForwards
	if mediaFlags != wantFlags {
		t.Fatalf("forwarded flags = %d, want %d", mediaFlags, wantFlags)
	}
	if silent != 1 {
		t.Fatalf("silent = %d, want 1", silent)
	}
	if !msg.GetNoforwards() {
		t.Fatal("noforwards flag missing on forwarded message")
	}
}

func TestForwardMessagesScheduled(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "SchFwdA")
	bob := newTestUser(t, st, "SchFwdB")
	carol := newTestUser(t, st, "SchFwdC")

	src := sendText(t, d, bob, alice, "later", nil)
	scheduleDate := int(time.Now().Unix()) + 3600
	upd := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:     peerOf(bob),
		ID:           []int{int(src.ID)},
		RandomID:     []int64{nextReplyRandom()},
		ToPeer:       peerOf(carol),
		ScheduleDate: scheduleDate,
	})
	msgs := updatesMessages(t, upd)
	if len(msgs) != 1 {
		t.Fatalf("scheduled forward messages = %d", len(msgs))
	}
	sched := msgs[0]
	if !sched.GetFromScheduled() {
		t.Fatal("scheduled forward missing from_scheduled")
	}
	fwd, ok := sched.GetFwdFrom()
	if !ok {
		t.Fatal("scheduled forward missing fwd_from")
	}
	if p, ok := mustPeerUser(t, fwd); !ok || p != bob.ID {
		t.Fatalf("scheduled fwd from = %d, want %d", p, bob.ID)
	}

	sentOut := replyRPC(t, d, testSession(alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: peerOf(carol),
		ID:   []int{sched.ID},
	})
	sentMsgs := updatesMessages(t, sentOut)
	if len(sentMsgs) != 1 {
		t.Fatalf("sent scheduled messages = %d", len(sentMsgs))
	}
	history := historyMessage(t, d, carol, alice, sentMsgs[0].ID)
	if _, ok := history.GetFwdFrom(); !ok {
		t.Fatal("delivered scheduled forward missing fwd_from")
	}
}

func mustPeerUser(t *testing.T, fwd tg.MessageFwdHeader) (int64, bool) {
	t.Helper()
	fromID, ok := fwd.GetFromID()
	if !ok {
		return 0, false
	}
	p, ok := fromID.(*tg.PeerUser)
	if !ok {
		return 0, false
	}
	return p.UserID, true
}

func TestForwardMessagesValidation(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "ValA")
	bob := newTestUser(t, st, "ValB")
	carol := newTestUser(t, st, "ValC")

	src := sendText(t, d, bob, alice, "validate", nil)
	cases := []struct {
		name string
		req  *tg.MessagesForwardMessagesRequest
		want string
	}{
		{
			name: "empty",
			req:  &tg.MessagesForwardMessagesRequest{FromPeer: peerOf(bob), ToPeer: peerOf(carol)},
			want: "MESSAGE_IDS_EMPTY",
		},
		{
			name: "vector mismatch",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom(), nextReplyRandom()},
			},
			want: "BAD_REQUEST",
		},
		{
			name: "too many",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID:       make([]int, 101),
				RandomID: make([]int64, 101),
			},
			want: "LIMIT_INVALID",
		},
		{
			name: "bad message id",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{0}, RandomID: []int64{nextReplyRandom()},
			},
			want: "MESSAGE_ID_INVALID",
		},
		{
			name: "zero random id",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)}, RandomID: []int64{0},
			},
			want: "MESSAGE_ID_INVALID",
		},
		{
			name: "duplicate random ids",
			req: func() *tg.MessagesForwardMessagesRequest {
				rid := nextReplyRandom()
				return &tg.MessagesForwardMessagesRequest{
					FromPeer: peerOf(bob), ToPeer: peerOf(carol),
					ID: []int{int(src.ID), int(src.ID)}, RandomID: []int64{rid, rid},
				}
			}(),
			want: "RANDOM_ID_DUPLICATE",
		},
		{
			name: "repeat period",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
				ScheduleRepeatPeriod: 60,
			},
			want: "SCHEDULE_DATE_INVALID",
		},
		{
			name: "missing source",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{999999999}, RandomID: []int64{nextReplyRandom()},
			},
			want: "MESSAGE_ID_INVALID",
		},
		{
			name: "top msg id",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
				TopMsgID: 5,
			},
			want: "REPLY_MESSAGE_ID_INVALID",
		},
		{
			name: "random id empty",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)},
			},
			want: "RANDOM_ID_EMPTY",
		},
		{
			name: "suggested post",
			req: func() *tg.MessagesForwardMessagesRequest {
				r := &tg.MessagesForwardMessagesRequest{
					FromPeer: peerOf(bob), ToPeer: peerOf(carol),
					ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
				}
				r.SetSuggestedPost(tg.SuggestedPost{})
				return r
			}(),
			want: "SUGGESTED_POST_PEER_INVALID",
		},
		{
			name: "negative paid stars",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
				AllowPaidStars: -1,
			},
			want: "STARS_AMOUNT_INVALID",
		},
		{
			name: "positive paid stars",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
				AllowPaidStars: 5,
			},
			want: "PAYMENT_UNSUPPORTED",
		},
		{
			name: "paid floodskip",
			req: &tg.MessagesForwardMessagesRequest{
				FromPeer: peerOf(bob), ToPeer: peerOf(carol),
				ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
				AllowPaidFloodskip: true,
			},
			want: "PAYMENT_UNSUPPORTED",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := replyRPCErr(t, d, testSession(alice.ID), tc.req)
			requireRPCError(t, err, tc.want)
		})
	}
	var count int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=?`, alice.ID, carol.ID).Scan(&count); err != nil && err != sql.ErrNoRows {
		t.Fatalf("count: %v", err)
	}
	if count != 0 {
		t.Fatalf("invalid forwards created %d rows", count)
	}
}

func TestForwardMessagesPrivacyHidesSelfAndReforward(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "SelfPrivA")
	bob := newTestUser(t, st, "SelfPrivB")
	carol := newTestUser(t, st, "SelfPrivC")
	dave := newTestUser(t, st, "SelfPrivD")
	ctx := context.Background()

	own := sendText(t, d, bob, alice, "own message", nil)
	before := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(own.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	})
	alreadyForwarded := updatesMessages(t, before)[0]

	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyForwards, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set forwards privacy: %v", err)
	}
	d.invalidatePrivacy(bob.ID)

	selfUpd := forwardMessages(t, d, bob, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(alice),
		ID:       []int{int(own.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	})
	selfMsg := updatesMessages(t, selfUpd)[0]
	selfFwd, ok := selfMsg.GetFwdFrom()
	if !ok {
		t.Fatal("self forward missing fwd_from")
	}
	fromID, _ := selfFwd.GetFromID()
	if p, ok := fromID.(*tg.PeerUser); !ok || p.UserID != bob.ID {
		t.Fatalf("self forward from = %#v, want bob %d", fromID, bob.ID)
	}
	if _, ok := selfFwd.GetFromName(); ok {
		t.Fatal("self forward should keep from_id link, not from_name")
	}

	reUpd := forwardMessages(t, d, carol, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(alice),
		ID:       []int{alreadyForwarded.ID},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(dave),
	})
	reMsg := updatesMessages(t, reUpd)[0]
	reFwd, ok := reMsg.GetFwdFrom()
	if !ok {
		t.Fatal("re-forward missing fwd_from")
	}
	if _, hasFrom := reFwd.GetFromID(); hasFrom {
		t.Fatal("re-forward leaked from_id despite privacy")
	}
	if name, ok := reFwd.GetFromName(); !ok || name != bob.FirstName {
		t.Fatalf("re-forward from_name = %q, want %q", name, bob.FirstName)
	}
	if reFwd.Date != own.Date {
		t.Fatalf("re-forward date = %d, want %d", reFwd.Date, own.Date)
	}
}

func TestForwardMessagesScheduledBackgroundDeliveryKeepsForward(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "BgSchA")
	bob := newTestUser(t, st, "BgSchB")
	carol := newTestUser(t, st, "BgSchC")
	ctx := context.Background()

	src := sendText(t, d, bob, alice, "background later", nil)
	scheduleDate := int(time.Now().Unix()) + 3600
	forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:     peerOf(bob),
		ID:           []int{int(src.ID)},
		RandomID:     []int64{nextReplyRandom()},
		ToPeer:       peerOf(carol),
		ScheduleDate: scheduleDate,
	})
	items, err := st.ListScheduledMessages(ctx, alice.ID, carol.ID, nil, 100)
	if err != nil || len(items) != 1 {
		t.Fatalf("scheduled items = %d err=%v", len(items), err)
	}
	d.deliverScheduled(ctx, st, items[0], scheduleDate)
	var msgID int64
	if err := st.DB.QueryRow(`SELECT id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`, alice.ID, carol.ID).Scan(&msgID); err != nil {
		t.Fatalf("delivered message missing: %v", err)
	}
	history := historyMessage(t, d, carol, alice, int(msgID))
	fwd, ok := history.GetFwdFrom()
	if !ok {
		t.Fatal("background scheduled forward lost fwd_from")
	}
	if p, ok := mustPeerUser(t, fwd); !ok || p != bob.ID {
		t.Fatalf("background scheduled fwd from = %d, want %d", p, bob.ID)
	}
}

func TestForwardMessagesAlbumRetryKeepsGroupedID(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "AlbA")
	bob := newTestUser(t, st, "AlbB")
	carol := newTestUser(t, st, "AlbC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	originalGroup := nextReplyRandom()
	first, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "album 1", Date: now, GroupedID: originalGroup,
	})
	if err != nil {
		t.Fatalf("seed album 1: %v", err)
	}
	second, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "album 2", Date: now, GroupedID: originalGroup,
	})
	if err != nil {
		t.Fatalf("seed album 2: %v", err)
	}
	r1, r2 := nextReplyRandom(), nextReplyRandom()
	req := &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(first.ID), int(second.ID)},
		RandomID: []int64{r1, r2},
		ToPeer:   peerOf(carol),
	}
	msgs := updatesMessages(t, forwardMessages(t, d, alice, req))
	if len(msgs) != 2 {
		t.Fatalf("forwarded album = %d", len(msgs))
	}
	g1, ok1 := msgs[0].GetGroupedID()
	g2, ok2 := msgs[1].GetGroupedID()
	if !ok1 || !ok2 || g1 == 0 || g1 != g2 {
		t.Fatalf("grouped ids = %d/%v, %d/%v", g1, ok1, g2, ok2)
	}
	replay := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(first.ID), int(second.ID)},
		RandomID: []int64{r1, r2},
		ToPeer:   peerOf(carol),
	}))
	if len(replay) != 2 || replay[0].ID != msgs[0].ID || replay[1].ID != msgs[1].ID {
		t.Fatalf("album replay = %+v, want ids %d/%d", replay, msgs[0].ID, msgs[1].ID)
	}
}

func TestForwardMessagesSavedFromDoesNotLeakHiddenAuthor(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "SavPrivA")
	bob := newTestUser(t, st, "SavPrivB")
	carol := newTestUser(t, st, "SavPrivC")
	ctx := context.Background()

	src := sendText(t, d, bob, alice, "hidden author", nil)
	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyForwards, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set forwards privacy: %v", err)
	}
	d.invalidatePrivacy(bob.ID)
	savedMsg := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   &tg.InputPeerSelf{},
	}))[0]
	savedFwd, ok := savedMsg.GetFwdFrom()
	if !ok {
		t.Fatal("saved forward missing fwd_from")
	}
	if _, hasFrom := savedFwd.GetFromID(); hasFrom {
		t.Fatal("saved forward leaked hidden author from_id")
	}
	if name, ok := savedFwd.GetFromName(); !ok || name != bob.FirstName {
		t.Fatalf("saved forward from_name = %q", name)
	}

	reforward := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerSelf{},
		ID:       []int{savedMsg.ID},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	}))[0]
	reFwd, ok := reforward.GetFwdFrom()
	if !ok {
		t.Fatal("re-forward missing fwd_from")
	}
	if _, hasFrom := reFwd.GetFromID(); hasFrom {
		t.Fatal("re-forward from saved messages leaked hidden author from_id")
	}
	if _, hasSaved := reFwd.GetSavedFromPeer(); hasSaved {
		t.Fatal("re-forward from saved messages leaked saved_from_peer")
	}
	if name, ok := reFwd.GetFromName(); !ok || name != bob.FirstName {
		t.Fatalf("re-forward from_name = %q", name)
	}
}

func TestForwardMessagesBatchPreflightAndReplayAfterSourceDelete(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "PreA")
	bob := newTestUser(t, st, "PreB")
	carol := newTestUser(t, st, "PreC")
	ctx := context.Background()

	text := sendText(t, d, bob, alice, "plain", nil)
	voice, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "voice", Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindDocument, MediaID: 5555, MediaFlags: database.MediaFlagVoice,
	})
	if err != nil {
		t.Fatalf("seed voice: %v", err)
	}
	if err := st.SetPrivacyRules(ctx, carol.ID, database.PrivacyKeyVoiceMessages, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set voice privacy: %v", err)
	}
	d.invalidatePrivacy(carol.ID)
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(text.ID), int(voice.ID)},
		RandomID: []int64{nextReplyRandom(), nextReplyRandom()},
		ToPeer:   peerOf(carol),
	})
	requireRPCError(t, err, "VOICE_MESSAGES_FORBIDDEN")
	var count int
	if err := st.DB.QueryRow(`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=?`, alice.ID, carol.ID).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 0 {
		t.Fatalf("partial batch inserted %d rows before voice privacy failure", count)
	}

	rid := nextReplyRandom()
	req := &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(text.ID)},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
	}
	first := updatesMessages(t, forwardMessages(t, d, alice, req))[0]
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, text.ID); err != nil {
		t.Fatalf("delete source: %v", err)
	}
	replay := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(text.ID)},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
	}))
	if len(replay) != 1 || replay[0].ID != first.ID {
		t.Fatalf("replay after source delete = %+v, want id %d", replay, first.ID)
	}
}

func TestForwardMessagesBatchUpdatesAndGetDifferenceUsers(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "DiffA")
	bob := newTestUser(t, st, "DiffB")
	carol := newTestUser(t, st, "DiffC")

	first := sendText(t, d, bob, alice, "batch 1", nil)
	second := sendText(t, d, bob, alice, "batch 2", nil)
	r1, r2 := nextReplyRandom(), nextReplyRandom()
	upd := forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(first.ID), int(second.ID)},
		RandomID: []int64{r1, r2},
		ToPeer:   peerOf(carol),
	})
	var ids []int64
	var pts []int
	for _, item := range upd.Updates {
		switch v := item.(type) {
		case *tg.UpdateMessageID:
			ids = append(ids, v.RandomID)
		case *tg.UpdateNewMessage:
			pts = append(pts, v.Pts)
		}
	}
	if len(ids) != 2 || ids[0] != r1 || ids[1] != r2 {
		t.Fatalf("update message ids = %v, want %d/%d", ids, r1, r2)
	}
	if len(pts) != 2 || pts[1] <= pts[0] {
		t.Fatalf("update new message pts = %v, want increasing", pts)
	}

	diffOut := callRPCAs(t, d, testSession(carol.ID), &tg.UpdatesGetDifferenceRequest{Pts: 0, Date: 0, Qts: 0})
	diff, ok := diffOut.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", diffOut)
	}
	found := false
	for _, u := range diff.Users {
		if user, ok := u.(*tg.User); ok && user.ID == bob.ID {
			found = true
		}
	}
	if !found {
		t.Fatal("getDifference users missing forward author")
	}
}

func TestForwardMessagesPendingScheduledRandomIDConflict(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "PendA")
	bob := newTestUser(t, st, "PendB")
	carol := newTestUser(t, st, "PendC")

	src := sendText(t, d, bob, alice, "pending conflict", nil)
	rid := nextReplyRandom()
	forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:     peerOf(bob),
		ID:           []int{int(src.ID)},
		RandomID:     []int64{rid},
		ToPeer:       peerOf(carol),
		ScheduleDate: int(time.Now().Unix()) + 3600,
	})
	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}

func TestForwardMessagesDeliveredScheduledReplay(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "DelRepA")
	bob := newTestUser(t, st, "DelRepB")
	carol := newTestUser(t, st, "DelRepC")
	ctx := context.Background()

	src := sendText(t, d, bob, alice, "deliver replay", nil)
	scheduleDate := int(time.Now().Unix()) + 3600
	rid := nextReplyRandom()
	req := &tg.MessagesForwardMessagesRequest{
		FromPeer:     peerOf(bob),
		ID:           []int{int(src.ID)},
		RandomID:     []int64{rid},
		ToPeer:       peerOf(carol),
		ScheduleDate: scheduleDate,
	}
	sched := updatesMessages(t, forwardMessages(t, d, alice, req))[0]
	items, err := st.ListScheduledMessages(ctx, alice.ID, carol.ID, nil, 100)
	if err != nil || len(items) != 1 {
		t.Fatalf("scheduled items = %d err=%v", len(items), err)
	}
	d.deliverScheduled(ctx, st, items[0], scheduleDate)
	var deliveredID int64
	if err := st.DB.QueryRow(`SELECT id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`, alice.ID, carol.ID).Scan(&deliveredID); err != nil {
		t.Fatalf("delivered missing: %v", err)
	}
	replay := updatesMessages(t, forwardMessages(t, d, alice, req))
	if len(replay) != 1 || int64(replay[0].ID) != deliveredID {
		t.Fatalf("scheduled replay = %+v, want id %d (scheduled %d)", replay, deliveredID, sched.ID)
	}
}

func TestForwardMessagesAlbumPartialRetryKeepsGroupedID(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "PartA")
	bob := newTestUser(t, st, "PartB")
	carol := newTestUser(t, st, "PartC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	group := nextReplyRandom()
	first, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "part 1", Date: now, GroupedID: group,
	})
	if err != nil {
		t.Fatalf("seed 1: %v", err)
	}
	second, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "part 2", Date: now, GroupedID: group,
	})
	if err != nil {
		t.Fatalf("seed 2: %v", err)
	}
	r1, r2 := nextReplyRandom(), nextReplyRandom()
	req := &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(first.ID), int(second.ID)},
		RandomID: []int64{r1, r2},
		ToPeer:   peerOf(carol),
	}
	msgs := updatesMessages(t, forwardMessages(t, d, alice, req))
	if len(msgs) != 2 {
		t.Fatalf("forwarded = %d", len(msgs))
	}
	groupID, ok := msgs[0].GetGroupedID()
	if !ok || groupID == 0 {
		t.Fatal("first album message missing grouped_id")
	}
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, msgs[1].ID); err != nil {
		t.Fatalf("simulate partial failure: %v", err)
	}
	retry := updatesMessages(t, forwardMessages(t, d, alice, req))
	if len(retry) != 2 {
		t.Fatalf("partial retry returned %d messages", len(retry))
	}
	retryGroup, ok := retry[1].GetGroupedID()
	if !ok || retryGroup != groupID {
		t.Fatalf("partial retry grouped_id = %d/%v, want %d", retryGroup, ok, groupID)
	}
}

func TestForwardMessagesSavedFieldsAndStripOnForward(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "SavA")
	bob := newTestUser(t, st, "SavB")
	carol := newTestUser(t, st, "SavC")
	dave := newTestUser(t, st, "SavD")

	original := sendText(t, d, bob, alice, "saved fields", nil)
	forwarded := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(original.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	}))[0]
	saved := updatesMessages(t, forwardMessages(t, d, carol, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(alice),
		ID:       []int{forwarded.ID},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   &tg.InputPeerSelf{},
	}))[0]
	fwd, ok := saved.GetFwdFrom()
	if !ok {
		t.Fatal("saved message missing fwd_from")
	}
	if id, ok := fwd.GetSavedFromID(); !ok {
		t.Fatal("saved_from_id missing")
	} else if p, ok := id.(*tg.PeerUser); !ok || p.UserID != alice.ID {
		t.Fatalf("saved_from_id = %#v, want alice", id)
	}
	if name, ok := fwd.GetSavedFromName(); !ok || name != alice.FirstName {
		t.Fatalf("saved_from_name = %q", name)
	}
	if date, ok := fwd.GetSavedDate(); !ok || date != forwarded.Date {
		t.Fatalf("saved_date = %d ok=%v, want %d", date, ok, forwarded.Date)
	}
	if peer, ok := fwd.GetSavedFromPeer(); !ok {
		t.Fatal("saved_from_peer missing")
	} else if p, ok := peer.(*tg.PeerUser); !ok || p.UserID != alice.ID {
		t.Fatalf("saved_from_peer = %#v", peer)
	}
	if msgID, ok := fwd.GetSavedFromMsgID(); !ok || msgID != forwarded.ID {
		t.Fatalf("saved_from_msg_id = %d ok=%v", msgID, ok)
	}

	plain := updatesMessages(t, forwardMessages(t, d, carol, &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerSelf{},
		ID:       []int{saved.ID},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(dave),
	}))[0]
	plainFwd, ok := plain.GetFwdFrom()
	if !ok {
		t.Fatal("forward from saved missing fwd_from")
	}
	if _, ok := plainFwd.GetSavedFromPeer(); ok {
		t.Fatal("non-self forward leaked saved_from_peer")
	}
	if _, ok := plainFwd.GetSavedFromID(); ok {
		t.Fatal("non-self forward leaked saved_from_id")
	}
	if _, ok := plainFwd.GetSavedFromName(); ok {
		t.Fatal("non-self forward leaked saved_from_name")
	}
	if _, ok := plainFwd.GetSavedDate(); ok {
		t.Fatal("non-self forward leaked saved_date")
	}
	if plainFwd.GetSavedOut() {
		t.Fatal("non-self forward leaked saved_out")
	}
}

func TestForwardMessagesScheduledLimitPreflightZeroWrite(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "LimA")
	bob := newTestUser(t, st, "LimB")
	carol := newTestUser(t, st, "LimC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	for i := 0; i < maxScheduledPerPeer-1; i++ {
		if _, _, err := st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
			OwnerID: alice.ID, PeerID: carol.ID, RandomID: nextReplyRandom(),
			Text: "queued", ScheduleDate: now + 7200, Date: now,
		}); err != nil {
			t.Fatalf("seed scheduled %d: %v", i, err)
		}
	}
	first := sendText(t, d, bob, alice, "limit 1", nil)
	second := sendText(t, d, bob, alice, "limit 2", nil)
	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer:     peerOf(bob),
		ID:           []int{int(first.ID), int(second.ID)},
		RandomID:     []int64{nextReplyRandom(), nextReplyRandom()},
		ToPeer:       peerOf(carol),
		ScheduleDate: now + 3600,
	})
	requireRPCError(t, err, "SCHEDULE_TOO_MUCH")
	items, err := st.ListScheduledMessages(ctx, alice.ID, carol.ID, nil, 100)
	if err != nil {
		t.Fatalf("list scheduled: %v", err)
	}
	if len(items) != maxScheduledPerPeer-1 {
		t.Fatalf("scheduled count = %d, want %d", len(items), maxScheduledPerPeer-1)
	}
}

func TestForwardMessagesScheduledRecheckPrivacyAndVoiceDrop(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "RechkA")
	bob := newTestUser(t, st, "RechkB")
	carol := newTestUser(t, st, "RechkC")
	ctx := context.Background()
	now := int(time.Now().Unix())

	src := sendText(t, d, bob, alice, "recheck privacy", nil)
	scheduleDate := now + 3600
	forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:     peerOf(bob),
		ID:           []int{int(src.ID)},
		RandomID:     []int64{nextReplyRandom()},
		ToPeer:       peerOf(carol),
		ScheduleDate: scheduleDate,
	})
	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyForwards, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set forwards privacy: %v", err)
	}
	d.invalidatePrivacy(bob.ID)
	items, err := st.ListScheduledMessages(ctx, alice.ID, carol.ID, nil, 100)
	if err != nil || len(items) != 1 {
		t.Fatalf("scheduled items = %d err=%v", len(items), err)
	}
	schedOut := callRPCAs(t, d, testSession(alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: peerOf(carol)})
	schedList, ok := schedOut.(*tg.MessagesMessages)
	if !ok || len(schedList.Messages) != 1 {
		t.Fatalf("scheduled history = %#v", schedOut)
	}
	if schedMsg, ok := schedList.Messages[0].(*tg.Message); ok {
		if sfwd, ok := schedMsg.GetFwdFrom(); ok {
			if _, hasFrom := sfwd.GetFromID(); hasFrom {
				t.Fatal("scheduled history leaked from_id after privacy change")
			}
		} else {
			t.Fatal("scheduled history missing fwd_from")
		}
	}
	d.deliverScheduled(ctx, st, items[0], scheduleDate)
	var msgID int64
	if err := st.DB.QueryRow(`SELECT id FROM messages WHERE from_id=? AND to_id=? ORDER BY id DESC LIMIT 1`, alice.ID, carol.ID).Scan(&msgID); err != nil {
		t.Fatalf("delivered missing: %v", err)
	}
	hist := historyMessage(t, d, carol, alice, int(msgID))
	fwd, ok := hist.GetFwdFrom()
	if !ok {
		t.Fatal("delivered scheduled missing fwd_from")
	}
	if _, ok := fwd.GetFromID(); ok {
		t.Fatal("delivered scheduled leaked from_id after privacy change")
	}
	if name, ok := fwd.GetFromName(); !ok || name != bob.FirstName {
		t.Fatalf("delivered scheduled from_name = %q", name)
	}

	voice, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "voice", Date: now,
		MediaKind: database.MediaKindDocument, MediaID: 7777, MediaFlags: database.MediaFlagVoice,
	})
	if err != nil {
		t.Fatalf("seed voice: %v", err)
	}
	forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:     peerOf(bob),
		ID:           []int{int(voice.ID)},
		RandomID:     []int64{nextReplyRandom()},
		ToPeer:       peerOf(carol),
		ScheduleDate: scheduleDate,
	})
	if err := st.SetPrivacyRules(ctx, carol.ID, database.PrivacyKeyVoiceMessages, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set voice privacy: %v", err)
	}
	d.invalidatePrivacy(carol.ID)
	items, err = st.ListScheduledMessages(ctx, alice.ID, carol.ID, nil, 100)
	if err != nil {
		t.Fatalf("list scheduled: %v", err)
	}
	var voiceItem *database.ScheduledMessage
	for i := range items {
		if items[i].MediaKind == database.MediaKindDocument {
			voiceItem = &items[i]
		}
	}
	if voiceItem == nil {
		t.Fatal("voice scheduled forward missing")
	}
	d.deliverScheduled(ctx, st, *voiceItem, scheduleDate)
	var state string
	if err := st.DB.QueryRow(`SELECT state FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`, alice.ID, voiceItem.ID).Scan(&state); err != nil {
		t.Fatalf("read scheduled state: %v", err)
	}
	if state != database.ScheduledStateDeleted {
		t.Fatalf("voice scheduled state = %q, want deleted", state)
	}
}

func TestForwardMessagesSendMessageRandomIDCollision(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "ColA")
	bob := newTestUser(t, st, "ColB")
	carol := newTestUser(t, st, "ColC")

	src := sendText(t, d, bob, alice, "collide", nil)
	rid := nextReplyRandom()
	forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
	})
	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer:     peerOf(carol),
		Message:  "collide",
		RandomID: rid,
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}

func TestForwardMessagesDropAuthorSavedKeepsMetadata(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "DASavA")
	bob := newTestUser(t, st, "DASavB")

	src := sendText(t, d, bob, alice, "drop author saved", nil)
	saved := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:   peerOf(bob),
		ID:         []int{int(src.ID)},
		RandomID:   []int64{nextReplyRandom()},
		ToPeer:     &tg.InputPeerSelf{},
		DropAuthor: true,
	}))[0]
	fwd, ok := saved.GetFwdFrom()
	if !ok {
		t.Fatal("drop_author saved message missing fwd_from")
	}
	if _, ok := fwd.GetFromID(); ok {
		t.Fatal("drop_author saved leaked from_id")
	}
	if _, ok := fwd.GetFromName(); ok {
		t.Fatal("drop_author saved leaked from_name")
	}
	if peer, ok := fwd.GetSavedFromPeer(); !ok {
		t.Fatal("drop_author saved missing saved_from_peer")
	} else if p, ok := peer.(*tg.PeerUser); !ok || p.UserID != bob.ID {
		t.Fatalf("saved_from_peer = %#v", peer)
	}
	if id, ok := fwd.GetSavedFromMsgID(); !ok || id != int(src.ID) {
		t.Fatalf("saved_from_msg_id = %d ok=%v", id, ok)
	}
}

func TestForwardMessagesAlbumSingleAndReorderedRetry(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "ReordA")
	bob := newTestUser(t, st, "ReordB")
	carol := newTestUser(t, st, "ReordC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	group := nextReplyRandom()
	first, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "reord 1", Date: now, GroupedID: group,
	})
	if err != nil {
		t.Fatalf("seed 1: %v", err)
	}
	second, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "reord 2", Date: now, GroupedID: group,
	})
	if err != nil {
		t.Fatalf("seed 2: %v", err)
	}
	r1, r2 := nextReplyRandom(), nextReplyRandom()
	msgs := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(first.ID), int(second.ID)},
		RandomID: []int64{r1, r2},
		ToPeer:   peerOf(carol),
	}))
	groupID, ok := msgs[0].GetGroupedID()
	if !ok || groupID == 0 {
		t.Fatal("first album grouped_id missing")
	}
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, msgs[1].ID); err != nil {
		t.Fatalf("delete second: %v", err)
	}
	reordered := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(second.ID), int(first.ID)},
		RandomID: []int64{r2, r1},
		ToPeer:   peerOf(carol),
	}))
	if len(reordered) != 2 {
		t.Fatalf("reordered retry = %d messages", len(reordered))
	}
	rg, ok := reordered[0].GetGroupedID()
	if !ok || rg != groupID {
		t.Fatalf("reordered retry grouped_id = %d/%v, want %d", rg, ok, groupID)
	}
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, reordered[0].ID); err != nil {
		t.Fatalf("delete reordered: %v", err)
	}
	single := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(second.ID)},
		RandomID: []int64{r2},
		ToPeer:   peerOf(carol),
	}))
	if sg, ok := single[0].GetGroupedID(); ok || sg != 0 {
		t.Fatalf("single forward grouped_id = %d/%v, want absent", sg, ok)
	}
}

func TestForwardMessagesAlbumFreshCopyGetsNewGroupedID(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "FreshA")
	bob := newTestUser(t, st, "FreshB")
	carol := newTestUser(t, st, "FreshC")
	ctx := context.Background()
	now := int(time.Now().Unix())
	group := nextReplyRandom()
	first, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "fresh 1", Date: now, GroupedID: group,
	})
	if err != nil {
		t.Fatalf("seed 1: %v", err)
	}
	second, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "fresh 2", Date: now, GroupedID: group,
	})
	if err != nil {
		t.Fatalf("seed 2: %v", err)
	}
	forwardAlbum := func() []*tg.Message {
		return updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
			FromPeer: peerOf(bob),
			ID:       []int{int(first.ID), int(second.ID)},
			RandomID: []int64{nextReplyRandom(), nextReplyRandom()},
			ToPeer:   peerOf(carol),
		}))
	}
	firstCopy := forwardAlbum()
	secondCopy := forwardAlbum()
	if len(firstCopy) != 2 || len(secondCopy) != 2 {
		t.Fatalf("album copies = %d/%d", len(firstCopy), len(secondCopy))
	}
	g1, ok1 := firstCopy[0].GetGroupedID()
	g2, ok2 := firstCopy[1].GetGroupedID()
	if !ok1 || !ok2 || g1 == 0 || g1 != g2 {
		t.Fatalf("first copy grouped ids = %d/%v, %d/%v", g1, ok1, g2, ok2)
	}
	h1, ok3 := secondCopy[0].GetGroupedID()
	h2, ok4 := secondCopy[1].GetGroupedID()
	if !ok3 || !ok4 || h1 == 0 || h1 != h2 {
		t.Fatalf("second copy grouped ids = %d/%v, %d/%v", h1, ok3, h2, ok4)
	}
	if g1 == h1 {
		t.Fatalf("fresh album copy reused grouped_id %d", g1)
	}

	single := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(first.ID)},
		RandomID: []int64{nextReplyRandom()},
		ToPeer:   peerOf(carol),
	}))
	if sg, ok := single[0].GetGroupedID(); ok || sg != 0 {
		t.Fatalf("fresh single forward grouped_id = %d/%v, want absent", sg, ok)
	}
}

func TestForwardMessagesDropAuthorSavedReplayOut(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "DASRA")
	bob := newTestUser(t, st, "DASRB")
	carol := newTestUser(t, st, "DASRC")

	src := sendText(t, d, bob, alice, "drop saved replay", nil)
	saved := updatesMessages(t, forwardMessages(t, d, alice, &tg.MessagesForwardMessagesRequest{
		FromPeer:   peerOf(bob),
		ID:         []int{int(src.ID)},
		RandomID:   []int64{nextReplyRandom()},
		ToPeer:     &tg.InputPeerSelf{},
		DropAuthor: true,
	}))[0]
	rid := nextReplyRandom()
	req := &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerSelf{},
		ID:       []int{saved.ID},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
	}
	first := updatesMessages(t, forwardMessages(t, d, alice, req))[0]
	replay := updatesMessages(t, forwardMessages(t, d, alice, req))
	if len(replay) != 1 || replay[0].ID != first.ID {
		t.Fatalf("replay after drop_author saved = %+v, want id %d", replay, first.ID)
	}
}

func TestForwardMessagesReplayRejectsInvalidReplyAndPeer(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "InvRepA")
	bob := newTestUser(t, st, "InvRepB")
	carol := newTestUser(t, st, "InvRepC")

	src := sendText(t, d, bob, alice, "replay validate", nil)
	rid := nextReplyRandom()
	base := &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
	}
	forwardMessages(t, d, alice, base)
	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: peerOf(bob),
		ID:       []int{int(src.ID)},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: 1, TopMsgID: 2},
	})
	requireRPCError(t, err, "REPLY_MESSAGE_ID_INVALID")
	_, err = replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerUser{UserID: 0},
		ID:       []int{int(src.ID)},
		RandomID: []int64{rid},
		ToPeer:   peerOf(carol),
	})
	requireRPCError(t, err, "PEER_ID_INVALID")
}

func TestSendMessageReplayRejectsHiddenMessage(t *testing.T) {
	st := openTestStore(t)
	d := newReplyDispatcher(t, st)
	alice := newTestUser(t, st, "HidSendA")
	bob := newTestUser(t, st, "HidSendB")

	rid := nextReplyRandom()
	req := &tg.MessagesSendMessageRequest{Peer: peerOf(bob), Message: "hidden send", RandomID: rid}
	msg := sentMessageFromUpdates(t, replyRPC(t, d, testSession(alice.ID), req))
	if _, err := st.DB.Exec(`INSERT INTO message_hidden (user_id, message_id) VALUES (?,?)`, alice.ID, msg.ID); err != nil {
		t.Fatalf("hide message: %v", err)
	}
	_, err := replyRPCErr(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer: peerOf(bob), Message: "hidden send", RandomID: rid,
	})
	requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
}
