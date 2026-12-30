package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

func hasPushWithSilentText(pushes []capturedPush, userID int64, text string, silent bool) bool {
	for _, p := range pushes {
		if p.userID != userID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, item := range upd.Updates {
			nm, ok := item.(*tg.UpdateNewMessage)
			if !ok {
				continue
			}
			msg, ok := nm.Message.(*tg.Message)
			if !ok || msg.Message != text {
				continue
			}
			if got := msg.GetSilent(); got == silent {
				return true
			}
		}
	}
	return false
}

func TestBasicGroupSilentSend(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE peer_id=?`, f.groupID)
	})
	var pushes []capturedPush
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushes = append(pushes, capturedPush{userID: userID, obj: obj})
		return 1
	})

	// Text message.
	out, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "silent text", RandomID: nextReplyRandom(), Silent: true,
	})
	if err != nil {
		t.Fatalf("silent sendMessage: %v", err)
	}
	textMsg := updatesMessages(t, out)[0]
	if got := textMsg.GetSilent(); !got {
		t.Fatalf("sent message missing silent flag: %+v", textMsg)
	}
	var silent int
	if err := f.st.DB.QueryRow(`SELECT silent FROM messages WHERE id=?`, textMsg.ID).Scan(&silent); err != nil {
		t.Fatalf("read silent column: %v", err)
	}
	if silent != 1 {
		t.Fatalf("stored silent=%d, want 1", silent)
	}
	if !hasPushWithSilentText(pushes, f.bob.ID, "silent text", true) {
		t.Fatalf("recipient push missing silent flag: %#v", pushes)
	}
	histOut, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: f.peer(), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	var histMsgs []tg.MessageClass
	switch v := histOut.(type) {
	case *tg.MessagesMessages:
		histMsgs = v.Messages
	case *tg.MessagesMessagesSlice:
		histMsgs = v.Messages
	case *tg.MessagesChannelMessages:
		histMsgs = v.Messages
	default:
		t.Fatalf("getHistory returned %T", histOut)
	}
	found := false
	for _, mc := range histMsgs {
		if m, ok := mc.(*tg.Message); ok && m.ID == textMsg.ID {
			got := m.GetSilent()
			found = got
		}
	}
	if !found {
		t.Fatalf("history message %d missing silent flag", textMsg.ID)
	}

	// Media message.
	pushes = nil
	mediaOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.alice, "silent.bin"), Message: "silent media",
		RandomID: nextReplyRandom(), Silent: true,
	})
	if err != nil {
		t.Fatalf("silent sendMedia: %v", err)
	}
	mediaMsg := updatesMessages(t, mediaOut)[0]
	if got := mediaMsg.GetSilent(); !got {
		t.Fatalf("sent media missing silent flag: %+v", mediaMsg)
	}
	if !hasPushWithSilentText(pushes, f.bob.ID, "silent media", true) {
		t.Fatalf("recipient media push missing silent flag: %#v", pushes)
	}

	// Album.
	pushes = nil
	albOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: f.peer(), Silent: true,
		MultiMedia: []tg.InputSingleMedia{
			{Media: f.uploadedDoc(t, f.alice, "silent1.bin"), RandomID: nextReplyRandom()},
			{Media: f.uploadedDoc(t, f.alice, "silent2.bin"), RandomID: nextReplyRandom()},
		},
	})
	if err != nil {
		t.Fatalf("silent sendMultiMedia: %v", err)
	}
	albMsgs := updatesMessages(t, albOut)
	if len(albMsgs) != 2 {
		t.Fatalf("album messages=%d, want 2", len(albMsgs))
	}
	for _, m := range albMsgs {
		if got := m.GetSilent(); !got {
			t.Fatalf("album message %d missing silent flag", m.ID)
		}
		var rowSilent int
		if err := f.st.DB.QueryRow(`SELECT silent FROM messages WHERE id=?`, m.ID).Scan(&rowSilent); err != nil {
			t.Fatalf("read album silent: %v", err)
		}
		if rowSilent != 1 {
			t.Fatalf("album message %d stored silent=%d", m.ID, rowSilent)
		}
	}

	// Forward.
	pushes = nil
	src := f.sendText(t, f.alice, "forward source")
	fwdOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: f.peer(), ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
		ToPeer: f.peer(), Silent: true,
	})
	if err != nil {
		t.Fatalf("silent forwardMessages: %v", err)
	}
	fwdMsg := updatesMessages(t, fwdOut)[0]
	if got := fwdMsg.GetSilent(); !got {
		t.Fatalf("forwarded message missing silent flag: %+v", fwdMsg)
	}
	if !hasPushWithSilentText(pushes, f.bob.ID, "forward source", true) {
		t.Fatalf("recipient forward push missing silent flag: %#v", pushes)
	}

	// Scheduled message keeps silent through storage and immediate send.
	pushes = nil
	date := int(time.Now().Unix()) + 3600
	schedOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "silent scheduled", RandomID: nextReplyRandom(),
		ScheduleDate: date, Silent: true,
	})
	if err != nil {
		t.Fatalf("silent schedule: %v", err)
	}
	schedMsg := scheduledUpdateOf(t, schedOut).Message.(*tg.Message)
	if got := schedMsg.GetSilent(); !got {
		t.Fatalf("scheduled message missing silent flag: %+v", schedMsg)
	}
	sendOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{schedMsg.ID},
	})
	if err != nil {
		t.Fatalf("send silent scheduled: %v", err)
	}
	delivered := findNewMessageWithText(sendOut.(*tg.Updates).Updates, "silent scheduled")
	if delivered == nil {
		t.Fatalf("silent scheduled message not delivered: %#v", sendOut)
	}
	if got := delivered.GetSilent(); !got {
		t.Fatalf("delivered scheduled message missing silent flag: %+v", delivered)
	}
	if !hasPushWithSilentText(pushes, f.bob.ID, "silent scheduled", true) {
		t.Fatalf("recipient scheduled push missing silent flag: %#v", pushes)
	}
	var deliveredSilent int
	if err := f.st.DB.QueryRow(`SELECT silent FROM messages WHERE id=?`, delivered.ID).Scan(&deliveredSilent); err != nil {
		t.Fatalf("read delivered silent: %v", err)
	}
	if deliveredSilent != 1 {
		t.Fatalf("delivered scheduled stored silent=%d, want 1", deliveredSilent)
	}

	// Non-silent messages must not be marked silent.
	normal := f.sendText(t, f.alice, "normal text")
	if got := normal.GetSilent(); got {
		t.Fatalf("normal message marked silent: %+v", normal)
	}
	var normalSilent int
	if err := f.st.DB.QueryRow(`SELECT silent FROM messages WHERE id=?`, normal.ID).Scan(&normalSilent); err != nil {
		t.Fatalf("read normal silent: %v", err)
	}
	if normalSilent != 0 {
		t.Fatalf("normal message stored silent=%d, want 0", normalSilent)
	}
}
