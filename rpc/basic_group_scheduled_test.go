package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func scheduledUpdateOf(t *testing.T, out interface{}) *tg.UpdateNewScheduledMessage {
	t.Helper()
	upd, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("response is %T, want *tg.Updates", out)
	}
	for _, item := range upd.Updates {
		if v, ok := item.(*tg.UpdateNewScheduledMessage); ok {
			return v
		}
	}
	t.Fatalf("no updateNewScheduledMessage in %#v", upd.Updates)
	return nil
}

func findDeleteScheduled(updates []tg.UpdateClass) *tg.UpdateDeleteScheduledMessages {
	for _, item := range updates {
		if v, ok := item.(*tg.UpdateDeleteScheduledMessages); ok {
			return v
		}
	}
	return nil
}

func findNewMessageWithText(updates []tg.UpdateClass, text string) *tg.Message {
	for _, item := range updates {
		if v, ok := item.(*tg.UpdateNewMessage); ok {
			if msg, ok := v.Message.(*tg.Message); ok && msg.Message == text {
				return msg
			}
		}
	}
	return nil
}

func hasPushWithMessageText(pushes []capturedPush, userID int64, text string) bool {
	for _, p := range pushes {
		if p.userID != userID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		if findNewMessageWithText(upd.Updates, text) != nil {
			return true
		}
	}
	return false
}

func hasPushDeleteScheduled(pushes []capturedPush, userID, chatID int64, scheduledID int) bool {
	for _, p := range pushes {
		if p.userID != userID {
			continue
		}
		upd, ok := p.obj.(*tg.Updates)
		if !ok {
			continue
		}
		del := findDeleteScheduled(upd.Updates)
		if del == nil {
			continue
		}
		pc, ok := del.Peer.(*tg.PeerChat)
		if !ok || pc.ChatID != chatID {
			continue
		}
		for _, id := range del.Messages {
			if id == scheduledID {
				return true
			}
		}
	}
	return false
}

func TestBasicGroupScheduledLifecycle(t *testing.T) {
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

	date := int(time.Now().Unix()) + 3600
	out, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "later group", RandomID: nextReplyRandom(),
		ScheduleDate: date, Silent: true,
	})
	if err != nil {
		t.Fatalf("schedule group message: %v", err)
	}
	schedUpd := scheduledUpdateOf(t, out)
	msg, ok := schedUpd.Message.(*tg.Message)
	if !ok {
		t.Fatalf("scheduled message is %T", schedUpd.Message)
	}
	if pc, ok := msg.PeerID.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("scheduled peer=%#v, want chat %d", msg.PeerID, f.chatID)
	}
	if !msg.FromScheduled || !msg.Silent || msg.Date != date || msg.Message != "later group" {
		t.Fatalf("scheduled message %#v", msg)
	}
	if !hasChat(out, f.chatID) {
		t.Fatal("schedule response missing group chat")
	}
	if state, _, silent, online := scheduledRow(t, f.st, f.alice.ID, msg.ID); state != database.ScheduledStatePending || !silent || online {
		t.Fatalf("row state=%s silent=%v online=%v", state, silent, online)
	}
	var peerID int64
	if err := f.st.DB.QueryRow(`SELECT peer_id FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`,
		f.alice.ID, msg.ID).Scan(&peerID); err != nil {
		t.Fatalf("read scheduled peer: %v", err)
	}
	if peerID != f.groupID {
		t.Fatalf("stored peer_id=%d, want %d", peerID, f.groupID)
	}

	// History and single lookup return the group peer and chat.
	histOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: f.peer()})
	if err != nil {
		t.Fatalf("getScheduledHistory: %v", err)
	}
	hist, ok := histOut.(*tg.MessagesMessages)
	if !ok {
		t.Fatalf("getScheduledHistory returned %T", histOut)
	}
	if len(hist.Messages) != 1 || hist.Messages[0].(*tg.Message).ID != msg.ID {
		t.Fatalf("scheduled history %#v", hist.Messages)
	}
	if len(hist.Chats) != 1 || hist.Chats[0].(*tg.Chat).ID != f.chatID {
		t.Fatalf("scheduled history chats %#v", hist.Chats)
	}
	oneOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesGetScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{msg.ID},
	})
	if err != nil {
		t.Fatalf("getScheduledMessages: %v", err)
	}
	one, ok := oneOut.(*tg.MessagesMessages)
	if !ok || len(one.Messages) != 1 || len(one.Chats) != 1 {
		t.Fatalf("getScheduledMessages %T messages=%d chats=%d", oneOut, len(one.Messages), len(one.Chats))
	}

	// Another member does not see the owner's scheduled messages.
	bobOut, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesGetScheduledHistoryRequest{Peer: f.peer()})
	if err != nil {
		t.Fatalf("bob getScheduledHistory: %v", err)
	}
	bobHist, ok := bobOut.(*tg.MessagesMessages)
	if !ok || len(bobHist.Messages) != 0 {
		t.Fatalf("bob scheduled history %#v", bobOut)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendScheduledMessagesRequest{Peer: f.peer(), ID: []int{msg.ID}})
	if err != nil {
		t.Fatalf("bob send alice scheduled: %v", err)
	}
	if state, _, _, _ := scheduledRow(t, f.st, f.alice.ID, msg.ID); state != database.ScheduledStatePending {
		t.Fatalf("bob send changed alice row state=%s", state)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesDeleteScheduledMessagesRequest{Peer: f.peer(), ID: []int{msg.ID}})
	if err != nil {
		t.Fatalf("bob delete alice scheduled: %v", err)
	}
	if state, _, _, _ := scheduledRow(t, f.st, f.alice.ID, msg.ID); state != database.ScheduledStatePending {
		t.Fatalf("bob delete changed alice row state=%s", state)
	}

	// Edit the scheduled message.
	newDate := date + 3600
	editOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesEditMessageRequest{
		Peer: f.peer(), ID: msg.ID, Message: "edited group scheduled", ScheduleDate: newDate,
	})
	if err != nil {
		t.Fatalf("edit group scheduled: %v", err)
	}
	editUpd := scheduledUpdateOf(t, editOut)
	edited, ok := editUpd.Message.(*tg.Message)
	if !ok || edited.Message != "edited group scheduled" || edited.Date != newDate {
		t.Fatalf("edited scheduled message %#v", editUpd.Message)
	}
	if pc, ok := edited.PeerID.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("edited peer %#v", edited.PeerID)
	}
	if !hasChat(editOut, f.chatID) {
		t.Fatal("edit response missing group chat")
	}

	// Send it now.
	sendOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{msg.ID},
	})
	if err != nil {
		t.Fatalf("sendScheduledMessages group: %v", err)
	}
	sendUpd, ok := sendOut.(*tg.Updates)
	if !ok {
		t.Fatalf("sendScheduledMessages returned %T", sendOut)
	}
	sentMsg := findNewMessageWithText(sendUpd.Updates, "edited group scheduled")
	if sentMsg == nil {
		t.Fatalf("sent scheduled message missing from response: %#v", sendUpd.Updates)
	}
	if pc, ok := sentMsg.PeerID.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("sent peer %#v", sentMsg.PeerID)
	}
	del := findDeleteScheduled(sendUpd.Updates)
	if del == nil {
		t.Fatalf("missing deleteScheduledMessages update: %#v", sendUpd.Updates)
	}
	if pc, ok := del.Peer.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("delete scheduled peer %#v", del.Peer)
	}
	sentMessages, _ := del.GetSentMessages()
	if len(del.Messages) != 1 || del.Messages[0] != msg.ID || len(sentMessages) != 1 || sentMessages[0] != sentMsg.ID {
		t.Fatalf("delete scheduled payload %#v", del)
	}
	if state, sentID, _, _ := scheduledRow(t, f.st, f.alice.ID, msg.ID); state != database.ScheduledStateSent || sentID != int64(sentMsg.ID) {
		t.Fatalf("row state=%s sent=%d, want sent %d", state, sentID, sentMsg.ID)
	}
	var toID int64
	var text string
	if err := f.st.DB.QueryRow(`SELECT to_id, text FROM messages WHERE id=?`, sentMsg.ID).Scan(&toID, &text); err != nil {
		t.Fatalf("read delivered group message: %v", err)
	}
	if toID != f.groupID || text != "edited group scheduled" {
		t.Fatalf("delivered to_id=%d text=%q", toID, text)
	}
	if !hasPushWithMessageText(pushes, f.bob.ID, "edited group scheduled") {
		t.Fatalf("member did not receive scheduled group message push: %#v", pushes)
	}

	// Delete a pending scheduled message.
	secondOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "to delete", RandomID: nextReplyRandom(), ScheduleDate: date,
	})
	if err != nil {
		t.Fatalf("schedule second: %v", err)
	}
	second := scheduledUpdateOf(t, secondOut).Message.(*tg.Message)
	delOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesDeleteScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{second.ID},
	})
	if err != nil {
		t.Fatalf("deleteScheduledMessages: %v", err)
	}
	delUpd, ok := delOut.(*tg.Updates)
	if !ok {
		t.Fatalf("deleteScheduledMessages returned %T", delOut)
	}
	del = findDeleteScheduled(delUpd.Updates)
	if del == nil {
		t.Fatalf("missing delete update: %#v", delUpd.Updates)
	}
	if pc, ok := del.Peer.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("delete peer %#v", del.Peer)
	}
	if state, _, _, _ := scheduledRow(t, f.st, f.alice.ID, second.ID); state != database.ScheduledStateDeleted {
		t.Fatalf("deleted row state=%s", state)
	}

	// Group scheduling rejects "when online" and repeat periods.
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "online", RandomID: nextReplyRandom(), ScheduleDate: scheduleUntilOnline,
	})
	requireRPCError(t, err, "SCHEDULE_DATE_INVALID")
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "repeat", RandomID: nextReplyRandom(), ScheduleDate: date, ScheduleRepeatPeriod: 60,
	})
	requireRPCError(t, err, "SCHEDULE_DATE_INVALID")

	// Basic group replies can be scheduled and keep the reply header.
	existing := f.sendText(t, f.alice, "reply target")
	replyOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "reply scheduled", RandomID: nextReplyRandom(), ScheduleDate: date,
		ReplyTo: &tg.InputReplyToMessage{ReplyToMsgID: int(existing.ID)},
	})
	if err != nil {
		t.Fatalf("scheduled group reply: %v", err)
	}
	replyUpdates := replyOut.(*tg.Updates)
	replyHeader := findScheduledReplyHeader(replyUpdates)
	if replyHeader == nil || replyHeader.ReplyToMsgID != int(existing.ID) {
		t.Fatalf("scheduled group reply header = %#v", replyHeader)
	}

	// Non-members are denied across all scheduled RPCs.
	_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "intruder", RandomID: nextReplyRandom(), ScheduleDate: date,
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")
	for _, req := range []bin.Object{
		&tg.MessagesGetScheduledHistoryRequest{Peer: f.peer()},
		&tg.MessagesGetScheduledMessagesRequest{Peer: f.peer(), ID: []int{1}},
		&tg.MessagesSendScheduledMessagesRequest{Peer: f.peer(), ID: []int{1}},
		&tg.MessagesDeleteScheduledMessagesRequest{Peer: f.peer(), ID: []int{1}},
	} {
		_, err = callRPCAsErr(t, f.d, testSession(f.carol.ID), req)
		requireRPCError(t, err, "CHAT_ID_INVALID")
	}
}

func TestBasicGroupScheduledMediaAlbumAndForward(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE peer_id=?`, f.groupID)
	})
	date := int(time.Now().Unix()) + 3600

	// Scheduled media.
	mediaOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.alice, "sched.bin"), Message: "scheduled doc",
		RandomID: nextReplyRandom(), ScheduleDate: date,
	})
	if err != nil {
		t.Fatalf("schedule group media: %v", err)
	}
	schedMedia := scheduledUpdateOf(t, mediaOut).Message.(*tg.Message)
	if pc, ok := schedMedia.PeerID.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("scheduled media peer %#v", schedMedia.PeerID)
	}
	if _, ok := schedMedia.Media.(*tg.MessageMediaDocument); !ok {
		t.Fatalf("scheduled media type %T", schedMedia.Media)
	}
	if !hasChat(mediaOut, f.chatID) {
		t.Fatal("scheduled media response missing group chat")
	}
	var mediaKind string
	if err := f.st.DB.QueryRow(`SELECT media_kind FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`,
		f.alice.ID, schedMedia.ID).Scan(&mediaKind); err != nil {
		t.Fatalf("read scheduled media row: %v", err)
	}
	if mediaKind != database.MediaKindDocument {
		t.Fatalf("scheduled media kind %q", mediaKind)
	}
	mediaSendOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{schedMedia.ID},
	})
	if err != nil {
		t.Fatalf("send scheduled group media: %v", err)
	}
	mediaSendUpd, ok := mediaSendOut.(*tg.Updates)
	if !ok {
		t.Fatalf("send scheduled media returned %T", mediaSendOut)
	}
	if sent := findNewMessageWithText(mediaSendUpd.Updates, "scheduled doc"); sent == nil {
		t.Fatalf("scheduled media not delivered: %#v", mediaSendUpd.Updates)
	}

	// Scheduled album.
	albOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMultiMediaRequest{
		Peer: f.peer(), ScheduleDate: date,
		MultiMedia: []tg.InputSingleMedia{
			{Media: f.uploadedDoc(t, f.alice, "alb1.bin"), RandomID: nextReplyRandom()},
			{Media: f.uploadedDoc(t, f.alice, "alb2.bin"), RandomID: nextReplyRandom()},
		},
	})
	if err != nil {
		t.Fatalf("schedule group album: %v", err)
	}
	albUpd, ok := albOut.(*tg.Updates)
	if !ok {
		t.Fatalf("schedule album returned %T", albOut)
	}
	var albumIDs []int
	var groupedID int64
	for _, item := range albUpd.Updates {
		v, ok := item.(*tg.UpdateNewScheduledMessage)
		if !ok {
			continue
		}
		msg := v.Message.(*tg.Message)
		if pc, ok := msg.PeerID.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
			t.Fatalf("album scheduled peer %#v", msg.PeerID)
		}
		if groupedID == 0 {
			groupedID = msg.GroupedID
		}
		if msg.GroupedID == 0 || msg.GroupedID != groupedID {
			t.Fatalf("album grouped ids %d %d", msg.GroupedID, groupedID)
		}
		albumIDs = append(albumIDs, msg.ID)
	}
	if len(albumIDs) != 2 {
		t.Fatalf("scheduled album ids %v", albumIDs)
	}
	if !hasChat(albOut, f.chatID) {
		t.Fatal("scheduled album response missing group chat")
	}
	albSendOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: albumIDs,
	})
	if err != nil {
		t.Fatalf("send scheduled album: %v", err)
	}
	albSendUpd, ok := albSendOut.(*tg.Updates)
	if !ok {
		t.Fatalf("send scheduled album returned %T", albSendOut)
	}
	sentAlbum := 0
	for _, item := range albSendUpd.Updates {
		v, ok := item.(*tg.UpdateNewMessage)
		if !ok {
			continue
		}
		msg, ok := v.Message.(*tg.Message)
		if !ok || msg.GroupedID != groupedID {
			continue
		}
		if pc, ok := msg.PeerID.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
			t.Fatalf("delivered album peer %#v", msg.PeerID)
		}
		sentAlbum++
	}
	if sentAlbum != 2 {
		t.Fatalf("delivered album messages=%d, want 2: %#v", sentAlbum, albSendUpd.Updates)
	}
	var groupedRows int
	if err := f.st.DB.QueryRow(`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=? AND grouped_id=?`,
		f.alice.ID, f.groupID, groupedID).Scan(&groupedRows); err != nil {
		t.Fatalf("count album rows: %v", err)
	}
	if groupedRows != 2 {
		t.Fatalf("stored album rows=%d, want 2", groupedRows)
	}

	// Scheduled forward.
	src := f.sendText(t, f.alice, "forward source")
	fwdOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesForwardMessagesRequest{
		FromPeer: f.peer(), ID: []int{int(src.ID)}, RandomID: []int64{nextReplyRandom()},
		ToPeer: f.peer(), ScheduleDate: date,
	})
	if err != nil {
		t.Fatalf("schedule group forward: %v", err)
	}
	fwdSched := scheduledUpdateOf(t, fwdOut).Message.(*tg.Message)
	if pc, ok := fwdSched.PeerID.(*tg.PeerChat); !ok || pc.ChatID != f.chatID {
		t.Fatalf("scheduled forward peer %#v", fwdSched.PeerID)
	}
	if fwdSched.Message != "forward source" {
		t.Fatalf("scheduled forward text %q", fwdSched.Message)
	}
	if !hasChat(fwdOut, f.chatID) {
		t.Fatal("scheduled forward response missing group chat")
	}
	fwdSendOut, err := callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{fwdSched.ID},
	})
	if err != nil {
		t.Fatalf("send scheduled forward: %v", err)
	}
	fwdSendUpd, ok := fwdSendOut.(*tg.Updates)
	if !ok {
		t.Fatalf("send scheduled forward returned %T", fwdSendOut)
	}
	sentFwd := findNewMessageWithText(fwdSendUpd.Updates, "forward source")
	if sentFwd == nil {
		t.Fatalf("scheduled forward not delivered: %#v", fwdSendUpd.Updates)
	}
	var fwdSource int64
	if err := f.st.DB.QueryRow(`SELECT fwd_source_id FROM messages WHERE id=?`, sentFwd.ID).Scan(&fwdSource); err != nil {
		t.Fatalf("read forwarded source: %v", err)
	}
	if fwdSource != int64(src.ID) {
		t.Fatalf("forwarded source id=%d, want %d", fwdSource, src.ID)
	}

	// Scheduling "when online" media to a group is rejected.
	_, err = callRPCAsErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.alice, "online.bin"),
		RandomID: nextReplyRandom(), ScheduleDate: scheduleUntilOnline,
	})
	requireRPCError(t, err, "SCHEDULE_DATE_INVALID")
}

func TestBasicGroupScheduledPermissions(t *testing.T) {
	f := newBasicGroupFixture(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.st.DB.ExecContext(ctx, `DELETE FROM scheduled_messages WHERE peer_id=?`, f.groupID)
	})
	date := int(time.Now().Unix()) + 3600

	// Bob (regular member) can schedule while allowed.
	bobOut, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "bob scheduled", RandomID: nextReplyRandom(), ScheduleDate: date,
	})
	if err != nil {
		t.Fatalf("bob schedule: %v", err)
	}
	bobSched := scheduledUpdateOf(t, bobOut).Message.(*tg.Message)

	// Once plain messages are banned, sending the scheduled message is denied
	// and the row remains pending.
	if _, err := f.st.DB.Exec(`UPDATE basic_groups SET default_banned_rights=default_banned_rights|?, default_rights_until=0 WHERE id=?`,
		database.BasicGroupBanSendPlain, f.groupID); err != nil {
		t.Fatalf("ban plain: %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{bobSched.ID},
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
	if state, _, _, _ := scheduledRow(t, f.st, f.bob.ID, bobSched.ID); state != database.ScheduledStatePending {
		t.Fatalf("denied send changed row state=%s", state)
	}

	// New scheduling is also denied while banned.
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMessageRequest{
		Peer: f.peer(), Message: "banned", RandomID: nextReplyRandom(), ScheduleDate: date,
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")

	// Lifting the ban lets bob send it.
	if _, err := f.st.DB.Exec(`UPDATE basic_groups SET default_banned_rights=0, default_rights_until=0 WHERE id=?`, f.groupID); err != nil {
		t.Fatalf("clear ban: %v", err)
	}
	sendOut, err := callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendScheduledMessagesRequest{
		Peer: f.peer(), ID: []int{bobSched.ID},
	})
	if err != nil {
		t.Fatalf("bob send scheduled after unban: %v", err)
	}
	sendUpd, ok := sendOut.(*tg.Updates)
	if !ok || findNewMessageWithText(sendUpd.Updates, "bob scheduled") == nil {
		t.Fatalf("bob scheduled message not delivered: %#v", sendOut)
	}

	// Media scheduling requires the media permission.
	if _, err := f.st.DB.Exec(`UPDATE basic_groups SET default_banned_rights=default_banned_rights|?, default_rights_until=0 WHERE id=?`,
		database.BasicGroupBanSendMedia, f.groupID); err != nil {
		t.Fatalf("ban media: %v", err)
	}
	_, err = callRPCAsErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMediaRequest{
		Peer: f.peer(), Media: f.uploadedDoc(t, f.bob, "denied.bin"),
		RandomID: nextReplyRandom(), ScheduleDate: date,
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")
}

func TestBasicGroupScheduledDispatcher(t *testing.T) {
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

	// Due scheduled message is delivered in the background.
	now := int(time.Now().Unix())
	due, _, err := f.st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: f.alice.ID, PeerID: f.groupID, RandomID: nextReplyRandom(), Text: "due group",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create due scheduled: %v", err)
	}
	if !f.d.dispatchScheduledOnce(ctx) {
		t.Fatal("dispatcher did not process due group message")
	}
	state, sentID, _, _ := scheduledRow(t, f.st, f.alice.ID, due.ID)
	if state != database.ScheduledStateSent || sentID == 0 {
		t.Fatalf("due row state=%s sent=%d", state, sentID)
	}
	var toID int64
	var text string
	if err := f.st.DB.QueryRow(`SELECT to_id, text FROM messages WHERE id=?`, sentID).Scan(&toID, &text); err != nil {
		t.Fatalf("read delivered due message: %v", err)
	}
	if toID != f.groupID || text != "due group" {
		t.Fatalf("delivered to_id=%d text=%q", toID, text)
	}
	if !hasPushWithMessageText(pushes, f.bob.ID, "due group") {
		t.Fatalf("member did not receive background group message: %#v", pushes)
	}
	if !hasPushDeleteScheduled(pushes, f.alice.ID, f.chatID, due.ID) {
		t.Fatalf("owner did not receive delete-scheduled push: %#v", pushes)
	}

	// Permission denied at delivery keeps the row pending for retry.
	pushes = nil
	denied, _, err := f.st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: f.bob.ID, PeerID: f.groupID, RandomID: nextReplyRandom(), Text: "denied due",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create denied scheduled: %v", err)
	}
	if _, err := f.st.DB.Exec(`UPDATE basic_groups SET default_banned_rights=default_banned_rights|?, default_rights_until=0 WHERE id=?`,
		database.BasicGroupBanSendMessages, f.groupID); err != nil {
		t.Fatalf("ban send: %v", err)
	}
	f.d.dispatchScheduledOnce(ctx)
	state, _, _, _ = scheduledRow(t, f.st, f.bob.ID, denied.ID)
	if state != database.ScheduledStatePending {
		t.Fatalf("denied delivery row state=%s, want pending", state)
	}
	var lastErr string
	if err := f.st.DB.QueryRow(`SELECT last_error FROM scheduled_messages WHERE owner_id=? AND scheduled_id=?`,
		f.bob.ID, denied.ID).Scan(&lastErr); err != nil {
		t.Fatalf("read last_error: %v", err)
	}
	if lastErr != "CHAT_WRITE_FORBIDDEN" {
		t.Fatalf("last_error=%q, want CHAT_WRITE_FORBIDDEN", lastErr)
	}

	// After the ban expires the retry delivers it.
	if _, err := f.st.DB.Exec(`UPDATE basic_groups SET default_banned_rights=0, default_rights_until=0 WHERE id=?`, f.groupID); err != nil {
		t.Fatalf("clear ban: %v", err)
	}
	if _, err := f.st.DB.Exec(`UPDATE scheduled_messages SET updated_at=? WHERE owner_id=? AND scheduled_id=?`,
		now-120, f.bob.ID, denied.ID); err != nil {
		t.Fatalf("age retry row: %v", err)
	}
	f.d.dispatchScheduledOnce(ctx)
	if state, sentID, _, _ := scheduledRow(t, f.st, f.bob.ID, denied.ID); state != database.ScheduledStateSent || sentID == 0 {
		t.Fatalf("retried row state=%s sent=%d", state, sentID)
	}

	// Removing the owner from the group drops the scheduled message.
	pushes = nil
	removed, _, err := f.st.CreateScheduledMessage(ctx, database.CreateScheduledMessageRequest{
		OwnerID: f.bob.ID, PeerID: f.groupID, RandomID: nextReplyRandom(), Text: "owner removed",
		ScheduleDate: now - 1, Date: now - 10,
	})
	if err != nil {
		t.Fatalf("create removed scheduled: %v", err)
	}
	if _, err := f.st.DB.Exec(`DELETE FROM basic_group_members WHERE chat_id=? AND user_id=?`, f.groupID, f.bob.ID); err != nil {
		t.Fatalf("remove member: %v", err)
	}
	f.d.dispatchScheduledOnce(ctx)
	if state, _, _, _ := scheduledRow(t, f.st, f.bob.ID, removed.ID); state != database.ScheduledStateDeleted {
		t.Fatalf("removed owner row state=%s, want deleted", state)
	}
	if !hasPushDeleteScheduled(pushes, f.bob.ID, f.chatID, removed.ID) {
		t.Fatalf("removed owner did not receive delete-scheduled push: %#v", pushes)
	}
}

func findScheduledReplyHeader(updates *tg.Updates) *tg.MessageReplyHeader {
	if updates == nil {
		return nil
	}
	for _, update := range updates.Updates {
		if u, ok := update.(*tg.UpdateNewScheduledMessage); ok {
			if msg, ok := u.Message.(*tg.Message); ok {
				header, _ := msg.ReplyTo.(*tg.MessageReplyHeader)
				return header
			}
		}
	}
	return nil
}
