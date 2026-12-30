package rpc

import (
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

func TestBasicGroupCallMessagesFlow(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{
		Peer: f.peer(), RandomID: int(nextReplyRandom()),
	})
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}

	// The in-call chat is enabled by default and admins can change it.
	if !call.MessagesEnabled || !call.CanChangeMessagesEnabled {
		t.Fatalf("created call messages_enabled=%v can_change=%v", call.MessagesEnabled, call.CanChangeMessagesEnabled)
	}

	// Only participants that joined the call can send in-call messages.
	_, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: nextReplyRandom(), Message: tg.TextWithEntities{Text: "not joined"},
	})
	requireRPCError(t, err, "GROUPCALL_JOIN_MISSING")

	joinBasicGroupCall(t, f, f.alice, call, 1001)
	joinBasicGroupCall(t, f, f.bob, call, 1002)

	var pushed []*tg.Updates
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		if u, ok := obj.(*tg.Updates); ok {
			pushed = append(pushed, u)
		}
		return 1
	})
	defer f.d.SetPusher(nil)

	randomID := nextReplyRandom()
	sendReq := &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: randomID, Message: tg.TextWithEntities{Text: "hello call"},
	}
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), sendReq)
	if err != nil {
		t.Fatalf("sendGroupCallMessage: %v", err)
	}
	updates := out.(*tg.Updates)
	upd := findCallUpdateOrFail[*tg.UpdateGroupCallMessage](t, updates)
	if upd.Message.ID == 0 || upd.Message.Message.Text != "hello call" || upd.Message.FromAdmin {
		t.Fatalf("group call message = %+v", upd.Message)
	}
	// The sender's response must acknowledge random_id via updateMessageID
	// before the message update, otherwise clients keep a pending bubble
	// spinning next to the delivered one.
	if len(updates.Updates) < 2 {
		t.Fatalf("sendGroupCallMessage response updates = %#v", updates.Updates)
	}
	idUpd, ok := updates.Updates[0].(*tg.UpdateMessageID)
	if !ok {
		t.Fatalf("first update = %T, want *tg.UpdateMessageID", updates.Updates[0])
	}
	if idUpd.ID != upd.Message.ID || idUpd.RandomID != randomID {
		t.Fatalf("updateMessageID = %+v, want id=%d random_id=%d", idUpd, upd.Message.ID, randomID)
	}
	if _, ok := updates.Updates[1].(*tg.UpdateGroupCallMessage); !ok {
		t.Fatalf("second update = %T, want *tg.UpdateGroupCallMessage", updates.Updates[1])
	}
	if peer, ok := upd.Message.FromID.(*tg.PeerUser); !ok || peer.UserID != f.bob.ID {
		t.Fatalf("message from = %#v", upd.Message.FromID)
	}
	if len(updates.Users) == 0 {
		t.Fatal("sendGroupCallMessage missing sender user entity")
	}

	// Same random_id is idempotent.
	dupOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), sendReq)
	if err != nil {
		t.Fatalf("duplicate sendGroupCallMessage: %v", err)
	}
	dupUpd := findCallUpdateOrFail[*tg.UpdateGroupCallMessage](t, dupOut.(*tg.Updates))
	if dupUpd.Message.ID != upd.Message.ID {
		t.Fatalf("duplicate message id = %d, want %d", dupUpd.Message.ID, upd.Message.ID)
	}

	// The message is pushed to call members.
	pushedFound := false
	for _, u := range pushed {
		if p, ok := findCallUpdate[*tg.UpdateGroupCallMessage](u); ok && p.Message.ID == upd.Message.ID {
			pushedFound = true
		}
	}
	if !pushedFound {
		t.Fatal("sent message was not pushed to members")
	}

	// Empty message rejected.
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: nextReplyRandom(), Message: tg.TextWithEntities{Text: "   "},
	})
	requireRPCError(t, err, "MESSAGE_EMPTY")

	// Admin message carries from_admin; regular members cannot delete it.
	adminOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: nextReplyRandom(), Message: tg.TextWithEntities{Text: "admin"},
	})
	if err != nil {
		t.Fatalf("admin sendGroupCallMessage: %v", err)
	}
	adminMsg := findCallUpdateOrFail[*tg.UpdateGroupCallMessage](t, adminOut.(*tg.Updates)).Message
	if !adminMsg.FromAdmin {
		t.Fatal("admin message missing from_admin")
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneDeleteGroupCallMessagesRequest{
		Call: input, Messages: []int{adminMsg.ID},
	})
	requireRPCError(t, err, "MESSAGE_DELETE_FORBIDDEN")

	// Senders can delete their own messages.
	delOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneDeleteGroupCallMessagesRequest{
		Call: input, Messages: []int{upd.Message.ID},
	})
	if err != nil {
		t.Fatalf("delete own message: %v", err)
	}
	delUpd := findCallUpdateOrFail[*tg.UpdateDeleteGroupCallMessages](t, delOut.(*tg.Updates))
	if len(delUpd.Messages) != 1 || delUpd.Messages[0] != upd.Message.ID {
		t.Fatalf("deleted messages = %+v", delUpd.Messages)
	}

	// Admins can delete all messages of a participant.
	bobOut, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: nextReplyRandom(), Message: tg.TextWithEntities{Text: "second"},
	})
	if err != nil {
		t.Fatalf("bob second send: %v", err)
	}
	bobMsg := findCallUpdateOrFail[*tg.UpdateGroupCallMessage](t, bobOut.(*tg.Updates)).Message
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneDeleteGroupCallParticipantMessagesRequest{
		Call: input, Participant: &tg.InputPeerUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
	})
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
	partOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneDeleteGroupCallParticipantMessagesRequest{
		Call: input, Participant: &tg.InputPeerUser{UserID: f.bob.ID, AccessHash: f.bob.AccessHash},
	})
	if err != nil {
		t.Fatalf("delete participant messages: %v", err)
	}
	partUpd := findCallUpdateOrFail[*tg.UpdateDeleteGroupCallMessages](t, partOut.(*tg.Updates))
	if len(partUpd.Messages) != 1 || partUpd.Messages[0] != bobMsg.ID {
		t.Fatalf("participant deleted messages = %+v", partUpd.Messages)
	}

	// Admins may send as the group; regular members may not.
	groupReq := &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: nextReplyRandom(), Message: tg.TextWithEntities{Text: "from group"},
	}
	groupReq.SetSendAs(&tg.InputPeerChat{ChatID: f.chatID})
	groupOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), groupReq)
	if err != nil {
		t.Fatalf("send as group: %v", err)
	}
	groupMsg := findCallUpdateOrFail[*tg.UpdateGroupCallMessage](t, groupOut.(*tg.Updates)).Message
	if peer, ok := groupMsg.FromID.(*tg.PeerChat); !ok || peer.ChatID != f.chatID || !groupMsg.FromAdmin {
		t.Fatalf("send-as-group message from = %#v admin=%v", groupMsg.FromID, groupMsg.FromAdmin)
	}
	bobGroupReq := &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: nextReplyRandom(), Message: tg.TextWithEntities{Text: "fake group"},
	}
	bobGroupReq.SetSendAs(&tg.InputPeerChat{ChatID: f.chatID})
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), bobGroupReq)
	requireRPCError(t, err, "SEND_AS_PEER_INVALID")

	// Disabling in-call messages blocks sending and is reflected on the call.
	settings := &tg.PhoneToggleGroupCallSettingsRequest{Call: input}
	settings.SetMessagesEnabled(false)
	settingsOut, err := replyRPCErr(t, f.d, testSession(f.alice.ID), settings)
	if err != nil {
		t.Fatalf("toggle messages_enabled: %v", err)
	}
	gc := findCallUpdateOrFail[*tg.UpdateGroupCall](t, settingsOut.(*tg.Updates)).Call.(*tg.GroupCall)
	if gc.MessagesEnabled {
		t.Fatalf("messages_enabled still true: %+v", gc)
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: nextReplyRandom(), Message: tg.TextWithEntities{Text: "blocked"},
	})
	requireRPCError(t, err, "CHAT_WRITE_FORBIDDEN")

	// Non-admin cannot toggle the setting.
	memberSettings := &tg.PhoneToggleGroupCallSettingsRequest{Call: input}
	memberSettings.SetMessagesEnabled(true)
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), memberSettings)
	requireRPCError(t, err, "CHAT_ADMIN_REQUIRED")
}

func TestConferenceCallMessages(t *testing.T) {
	env := newPhoneTestEnv(t)
	cleanupConferenceFixture(t, env.st, env.caller, env.callee, env.other)
	call, _ := createConferenceForTest(t, env.d, env.callerSess, 201, true)
	input := &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}
	if !call.MessagesEnabled || !call.CanChangeMessagesEnabled {
		t.Fatalf("conference messages_enabled=%v can_change=%v", call.MessagesEnabled, call.CanChangeMessagesEnabled)
	}

	// Outsider cannot send in-call messages.
	_, err := replyRPCErr(t, env.d, env.otherSess, &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: 1, Message: tg.TextWithEntities{Text: "outsider"},
	})
	requireRPCError(t, err, "GROUPCALL_FORBIDDEN")

	// The joined creator can send an in-call message.
	out, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneSendGroupCallMessageRequest{
		Call: input, RandomID: 2, Message: tg.TextWithEntities{Text: "conference hi"},
	})
	if err != nil {
		t.Fatalf("conference sendGroupCallMessage: %v", err)
	}
	msg := findCallUpdateOrFail[*tg.UpdateGroupCallMessage](t, out.(*tg.Updates)).Message
	if msg.Message.Text != "conference hi" || !msg.FromAdmin {
		t.Fatalf("conference message = %+v", msg)
	}

	// E2E encrypted messages are relayed to conference recipients.
	var pushed []*tg.Updates
	env.d.SetPusher(func(userID int64, obj bin.Object) int {
		if u, ok := obj.(*tg.Updates); ok {
			pushed = append(pushed, u)
		}
		return 1
	})
	defer env.d.SetPusher(nil)
	encOut, err := replyRPCErr(t, env.d, env.callerSess, &tg.PhoneSendGroupCallEncryptedMessageRequest{
		Call: input, EncryptedMessage: []byte("ciphertext"),
	})
	if err != nil {
		t.Fatalf("sendGroupCallEncryptedMessage: %v", err)
	}
	if _, ok := encOut.(*tg.BoolTrue); !ok {
		t.Fatalf("encrypted result = %T, want *tg.BoolTrue", encOut)
	}
	foundEnc := false
	for _, u := range pushed {
		if upd, ok := findCallUpdate[*tg.UpdateGroupCallEncryptedMessage](u); ok && string(upd.EncryptedMessage) == "ciphertext" {
			if peer, ok := upd.FromID.(*tg.PeerUser); ok && peer.UserID == env.caller.ID {
				foundEnc = true
			}
		}
	}
	if !foundEnc {
		t.Fatal("encrypted message was not pushed")
	}
	_, err = replyRPCErr(t, env.d, env.callerSess, &tg.PhoneSendGroupCallEncryptedMessageRequest{
		Call: input, EncryptedMessage: nil,
	})
	requireRPCError(t, err, "ENCRYPTED_MESSAGE_INVALID")
}

func TestBasicGroupCallEncryptedMessageRejected(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{
		Peer: f.peer(), RandomID: int(nextReplyRandom()),
	})
	joinBasicGroupCall(t, f, f.alice, call, 1003)
	_, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.PhoneSendGroupCallEncryptedMessageRequest{
		Call: &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash}, EncryptedMessage: []byte("x"),
	})
	requireRPCError(t, err, "GROUPCALL_INVALID")
}

func TestGroupCallMessageSenderSessionPushExcluded(t *testing.T) {
	f := newBasicGroupFixture(t)
	cleanupGroupCallFixture(t, f.st, f.groupID)
	call, _ := createBasicGroupCall(t, f, f.alice, &tg.PhoneCreateGroupCallRequest{
		Peer: f.peer(), RandomID: int(nextReplyRandom()),
	})
	joinBasicGroupCall(t, f, f.alice, call, 1011)
	joinBasicGroupCall(t, f, f.bob, call, 1012)

	var pushedUsers []int64
	var excludedUsers []int64
	f.d.SetPusher(func(userID int64, obj bin.Object) int {
		pushedUsers = append(pushedUsers, userID)
		return 1
	})
	f.d.SetSessionExcluder(func(userID int64, authKeyHex string, sessionID int64, obj bin.Object) int {
		excludedUsers = append(excludedUsers, userID)
		if u, ok := obj.(*tg.Updates); ok {
			if _, has := findCallUpdate[*tg.UpdateMessageID](u); has {
				t.Errorf("excluded current-session push carries updateMessageID")
			}
		}
		return 1
	})
	defer f.d.SetPusher(nil)
	defer f.d.SetSessionExcluder(nil)

	bobSess := authorizedTestSession(t, f.d, f.bob.ID)
	out, err := callPhotoRPCWithSession(t, f.d, bobSess, 777, &tg.PhoneSendGroupCallMessageRequest{
		Call:     &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
		RandomID: nextReplyRandom(),
		Message:  tg.TextWithEntities{Text: "once"},
	})
	if err != nil {
		t.Fatalf("sendGroupCallMessage: %v", err)
	}
	if _, ok := findCallUpdate[*tg.UpdateMessageID](out.(*tg.Updates)); !ok {
		t.Fatal("sender response missing updateMessageID")
	}
	if len(excludedUsers) != 1 || excludedUsers[0] != f.bob.ID {
		t.Fatalf("excluded pushes = %v, want [%d]", excludedUsers, f.bob.ID)
	}
	for _, uid := range pushedUsers {
		if uid == f.bob.ID {
			t.Fatalf("sender current session received a plain push: %v", pushedUsers)
		}
	}
}
